//! Memory for what Bitswap peers send: the messages being read or handled, over all streams
//! together.
//!
//! A peer says how long a message is before it sends it. That much room is taken first, so that
//! every message begun can end. A message that finds none waits for its turn, within the time it
//! has. Turns go in order of arrival, but a peer that is being asked for something goes before
//! one that was not, and all those that were not have no more together than one peer has.
//!
//! What waits holds what its stream's flow control let the peer send, and no more.
//!
//! It also knows when each peer last sent something, which says whether a peer that is late with one
//! block is silent or busy sending others.

use super::*;

/// Sixteen of the largest messages.
const MAX_MESSAGE_BYTES: usize = 64 * 1024 * 1024;
/// The most that one peer has: a Kubo server sends eight messages side by side, of about a
/// block each.
const MAX_PEER_BYTES: usize = MAX_MESSAGE_BYTES / 4;
/// How long it is kept when a peer last sent something: longer than anyone waits for a silent one.
const HEARD_KEPT: Duration = Duration::from_secs(60);

#[derive(Clone, Default)]
pub(crate) struct MessageRoom(Arc<std::sync::Mutex<State>>);

#[derive(Default)]
struct State {
    arrivals: u64,
    /// How many times each peer is being asked.
    asked: HashMap<PeerId, usize>,
    taken: HashMap<u64, Part>,
    waiting: BTreeMap<u64, (Part, oneshot::Sender<()>)>,
    /// When each peer last sent a byte of a message.
    heard: HashMap<PeerId, Instant>,
}

struct Part {
    peer: PeerId,
    bytes: usize,
    asked: bool,
}

/// The room as one peer finds it.
#[derive(Clone)]
pub(crate) struct PeerRoom {
    room: MessageRoom,
    peer: PeerId,
}

/// A peer being asked, for as long as this lives.
pub(crate) struct Asked(pub(crate) PeerRoom);

/// The room of one message, or its place among those that wait.
pub(crate) struct Taken {
    room: MessageRoom,
    arrival: u64,
}

impl MessageRoom {
    fn state(&self) -> std::sync::MutexGuard<'_, State> {
        self.0
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    pub(crate) fn ask(&self, peer: PeerId) -> Asked {
        let mut state = self.state();
        *state.asked.entry(peer).or_default() += 1;
        state.give();
        Asked(self.of(peer))
    }

    fn heard_from(&self, peers: &[PeerId]) -> Option<Instant> {
        let state = self.state();
        peers
            .iter()
            .filter_map(|peer| state.heard.get(peer))
            .max()
            .copied()
    }

    /// Resolves once `peers` have sent nothing for `silence`, counted from the call at the earliest, and
    /// after `at_most` whatever they send. A block a peer was asked for stands behind what it is sending,
    /// so while it sends it is not late.
    pub(crate) async fn quiet(&self, peers: &[PeerId], silence: Duration, at_most: Duration) {
        let began = Instant::now();
        loop {
            let heard = self.heard_from(peers).unwrap_or(began);
            let until = (heard.max(began) + silence).min(began + at_most);
            if Instant::now() >= until {
                return;
            }
            tokio::time::sleep_until(until.into()).await;
        }
    }

    pub(crate) fn of(&self, peer: PeerId) -> PeerRoom {
        PeerRoom {
            room: self.clone(),
            peer,
        }
    }
}

impl PeerRoom {
    /// `MessageRoom::quiet` for this one peer.
    pub(crate) async fn quiet(&self, silence: Duration, at_most: Duration) {
        self.room.quiet(&[self.peer], silence, at_most).await;
    }

    /// The peer has sent something now.
    pub(crate) fn heard(&self) {
        let now = Instant::now();
        let mut state = self.room.state();
        if state.heard.insert(self.peer, now).is_none() {
            state
                .heard
                .retain(|_, at| now.duration_since(*at) < HEARD_KEPT);
        }
    }

    /// Room for a message of `bytes`, once it is its turn.
    pub(crate) async fn take(&self, bytes: usize) -> Taken {
        let (give, given) = oneshot::channel();
        let part = Part {
            peer: self.peer,
            bytes,
            asked: false,
        };
        let taken = {
            let mut state = self.room.state();
            state.arrivals += 1;
            let arrival = state.arrivals;
            state.waiting.insert(arrival, (part, give));
            state.give();
            Taken {
                room: self.room.clone(),
                arrival,
            }
        };
        let _ = given.await;
        taken
    }
}

impl State {
    fn held(&self, by: impl Fn(&Part) -> bool) -> usize {
        let parts = self.taken.values().filter(|part| by(part));
        parts.map(|part| part.bytes).sum()
    }

    /// Gives room to those whose turn it is.
    fn give(&mut self) {
        let mut turns: Vec<(bool, u64)> = self
            .waiting
            .iter()
            .map(|(arrival, (part, _))| (!self.asked.contains_key(&part.peer), *arrival))
            .collect();
        turns.sort_unstable();
        for (unasked, arrival) in turns {
            let (peer, bytes) = {
                let (part, _) = &self.waiting[&arrival];
                (part.peer, part.bytes)
            };
            // The next in turn is not overtaken, or many small messages would keep it out.
            if self.held(|_| true) + bytes > MAX_MESSAGE_BYTES {
                break;
            }
            let share = self.held(|part| part.peer == peer);
            let strangers = self.held(|part| !part.asked);
            if share + bytes > MAX_PEER_BYTES || (unasked && strangers + bytes > MAX_PEER_BYTES) {
                continue;
            }
            if let Some((part, give)) = self.waiting.remove(&arrival) {
                let asked = !unasked;
                self.taken.insert(arrival, Part { asked, ..part });
                let _ = give.send(());
            }
        }
    }
}

impl Drop for Asked {
    fn drop(&mut self) {
        let Self(PeerRoom { room, peer }) = self;
        let mut state = room.state();
        if let Some(times) = state.asked.get_mut(peer) {
            *times -= 1;
            if *times == 0 {
                state.asked.remove(peer);
            }
        }
    }
}

impl Drop for Taken {
    fn drop(&mut self) {
        let mut state = self.room.state();
        state.waiting.remove(&self.arrival);
        state.taken.remove(&self.arrival);
        state.give();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use futures::FutureExt;

    const LARGEST: usize = MAX_BITSWAP_MESSAGE;

    type Taking = BoxFuture<'static, Taken>;

    /// A message of the largest size from `peer`: its room, or its place among those that wait.
    fn message(room: &MessageRoom, peer: PeerId) -> std::result::Result<Taken, Taking> {
        let room = room.of(peer);
        let mut taking = async move { room.take(LARGEST).await }.boxed();
        match (&mut taking).now_or_never() {
            Some(taken) => Ok(taken),
            None => Err(taking),
        }
    }

    fn has_room(taking: &mut Taking) -> Option<Taken> {
        taking.now_or_never()
    }

    /// Every byte of the room, by peers that are asked, four messages each.
    fn full(room: &MessageRoom) -> (Vec<Asked>, Vec<Taken>) {
        let peers: Vec<_> = (0..4).map(|_| PeerId::random()).collect();
        let asked = peers.iter().map(|peer| room.ask(*peer)).collect();
        let sixteen = peers.iter().cycle().take(16);
        let taken = sixteen.map(|peer| message(room, *peer).ok().unwrap());
        (asked, taken.collect())
    }

    #[test]
    fn no_more_is_read_at_once_than_there_is_room_for() {
        let room = MessageRoom::default();
        let (_asked, mut taken) = full(&room);
        assert_eq!(room.state().held(|_| true), MAX_MESSAGE_BYTES);
        let late: Vec<_> = (0..2).map(|_| PeerId::random()).collect();
        let _late_asked: Vec<_> = late.iter().map(|peer| room.ask(*peer)).collect();
        let mut first = message(&room, late[0]).err().unwrap();
        let mut second = message(&room, late[1]).err().unwrap();

        taken.pop();

        assert!(has_room(&mut second).is_none(), "in order of arrival");
        let _first = has_room(&mut first).unwrap();
        assert_eq!(room.state().held(|_| true), MAX_MESSAGE_BYTES);
    }

    #[test]
    fn one_peer_leaves_room_for_the_others() {
        let room = MessageRoom::default();
        let (greedy, other) = (PeerId::random(), PeerId::random());
        let _asked = [room.ask(greedy), room.ask(other)];
        let _taken: Vec<_> = (0..4)
            .map(|_| message(&room, greedy).ok().unwrap())
            .collect();

        let one_more = message(&room, greedy);

        assert!(one_more.is_err());
        assert!(message(&room, other).is_ok());
    }

    #[test]
    fn a_peer_that_is_asked_goes_before_those_that_are_not() {
        let room = MessageRoom::default();
        let (_asked, mut taken) = full(&room);
        let (stranger, answering) = (PeerId::random(), PeerId::random());
        let mut unasked = message(&room, stranger).err().unwrap();
        let mut answer = message(&room, answering).err().unwrap();
        let _asking = room.ask(answering);

        taken.pop();

        assert!(has_room(&mut unasked).is_none());
        assert!(has_room(&mut answer).is_some());
    }

    #[test]
    fn strangers_together_have_no_more_than_one_peer() {
        let room = MessageRoom::default();
        let taken: Vec<_> = (0..100)
            .filter_map(|_| message(&room, PeerId::random()).ok())
            .collect();

        assert_eq!(taken.len() * LARGEST, MAX_PEER_BYTES);
        let answering = PeerId::random();
        let _asking = room.ask(answering);
        assert!(message(&room, answering).is_ok());
    }

    #[test]
    fn a_message_given_up_leaves_nothing_behind() {
        let room = MessageRoom::default();
        let (asked, taken) = full(&room);
        let waits = message(&room, PeerId::random()).err().unwrap();

        drop((waits, taken, asked));

        let state = room.state();
        assert!(state.waiting.is_empty() && state.taken.is_empty() && state.asked.is_empty());
    }
}
