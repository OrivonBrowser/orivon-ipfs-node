// The pool: what each (tls, host, port) holds, and how a request gets a connection from it.

use std::collections::HashMap;
use std::sync::{Arc, Mutex, MutexGuard, Weak};
use std::time::{Duration, Instant, SystemTime};

use tokio::sync::watch;

use super::arriving::{Arriving, Line};
use super::connect::{establish, Fresh};
use super::{clone_error, PoolKey, Sender1, Sender2, Target, WasiHttpError};
use crate::extra_roots;

/// Idle HTTP/1.1 connections kept per (tls, host, port). A host that answered this many requests at
/// once gets its connections back for the next burst; one connection more is closed when released
/// and opened again (a TLS handshake) when the burst after it comes. The retrieval crate's limit
/// on provider fetches may not exceed it.
pub const MAX_IDLE_PER_KEY: usize = 16;
/// Kept connections over every key together: the idle HTTP/1.1 connections and the shared HTTP/2
/// connections that carry no request. The host the node runs under allows it a fixed number of
/// sockets and the rest of the node needs most of them; three hosts at their own
/// `MAX_IDLE_PER_KEY` fit. A connection kept past it makes the one unused the longest, of any key,
/// go: provider hosts come from the network, and no list of them may hold more sockets than this.
pub(super) const MAX_KEPT_TOTAL: usize = 48;
const _: () = assert!(MAX_KEPT_TOTAL >= 3 * MAX_IDLE_PER_KEY);
/// A kept connection unused for longer than this is dropped: most servers and middleboxes have
/// closed it by then. A checkout drops one it meets, and the sweep drops the rest, of any key.
pub(super) const IDLE_LIMIT: Duration = Duration::from_secs(60);
/// How often the sweep runs while anything is kept.
const SWEEP_EVERY: Duration = Duration::from_secs(IDLE_LIMIT.as_secs() / 4);

/// A key is created when a request first asks for it, before anything is kept on it, and the sweep
/// runs only while something is kept. So the pool also forgets the keys that hold nothing, at the
/// request that would make it pass this many: hosts that never answer cannot pile up.
pub(super) const SWEEP_ABOVE_KEYS: usize = 64;

/// A point in time read from both clocks. `Instant` can stand still while the computer sleeps, so a
/// connection that slept an hour looks young by it; the wall clock moves through a sleep and can be
/// set back. The age of a connection is the longer of what the two say, and a clock that went
/// backwards says nothing: its age is none.
#[derive(Clone, Copy)]
pub(super) struct Moment {
    mono: Instant,
    wall: SystemTime,
}

impl Moment {
    pub(super) fn now() -> Self {
        Self {
            mono: Instant::now(),
            wall: SystemTime::now(),
        }
    }

    /// How long before `self` the moment `then` was.
    fn age_of(self, then: Moment) -> Duration {
        let mono = self.mono.saturating_duration_since(then.mono);
        let wall = self.wall.duration_since(then.wall).unwrap_or_default();
        mono.max(wall)
    }

    /// The moment `by` after this one, on both clocks.
    #[cfg(test)]
    pub(super) fn later_by(self, by: Duration) -> Self {
        Self {
            mono: self.mono + by,
            wall: self.wall + by,
        }
    }
}

/// What one key holds. Everything here changes under `Entry::state`, which is
/// only ever locked for a few plain statements.
#[derive(Default)]
struct State {
    /// The live HTTP/2 connection, shared by every request on the key.
    h2: Option<H2Slot>,
    /// Idle HTTP/1.1 connections, the most recently used last.
    idle: Vec<IdleH1>,
    /// The handshake in progress, which a request without a connection waits for.
    connecting: Option<watch::Receiver<Progress>>,
    /// The last handshake chose HTTP/1.1: requests open their own connections
    /// instead of waiting for one to share. Every new connection offers `h2`
    /// again, so a host that learns it is noticed at the next one.
    h1_only: bool,
    next_id: u64,
}

struct H2Slot {
    id: u64,
    sender: Sender2,
    line: Line,
    /// Requests running on it now.
    active: usize,
    last_used: Moment,
}

struct IdleH1 {
    sender: Sender1,
    line: Line,
    since: Moment,
}

impl H2Slot {
    /// Whether a request may still go on it: it is open, was made under the roots in force, and was
    /// not left unused for too long.
    fn usable(&self, now: Moment) -> bool {
        !self.sender.is_closed()
            && self.line.roots() == extra_roots::in_force()
            && (self.active > 0 || now.age_of(self.last_used) <= IDLE_LIMIT)
    }
}

impl IdleH1 {
    /// As `H2Slot::usable`.
    fn usable(&self, now: Moment) -> bool {
        !self.sender.is_closed()
            && self.line.roots() == extra_roots::in_force()
            && now.age_of(self.since) <= IDLE_LIMIT
    }
}

/// What one key holds, and the pool it belongs to.
pub(super) struct Entry {
    state: Mutex<State>,
    pool: &'static Pool,
}

impl Entry {
    fn new(pool: &'static Pool) -> Self {
        Self {
            state: Mutex::default(),
            pool,
        }
    }
}

/// Every key and what it holds. The lock order is the pool's, then a key's, and nothing holding a
/// key's lock takes the pool's: a function that changes a key and then needs the pool (`settle`)
/// lets go of the key first.
pub(super) struct Pool {
    inner: Mutex<PoolInner>,
}

struct PoolInner {
    entries: HashMap<PoolKey, Arc<Entry>>,
    /// Alive for as long as the sweeper task is: the task holds the one strong reference, so a task
    /// that is dropped without ending (its runtime shut down) leaves no sweeper behind in the pool.
    sweeper: Weak<()>,
    sweep_every: Duration,
}

impl Pool {
    fn new() -> Self {
        Self {
            inner: Mutex::new(PoolInner {
                entries: HashMap::new(),
                sweeper: Weak::new(),
                sweep_every: SWEEP_EVERY,
            }),
        }
    }
}

/// The pool of the process.
#[cfg(not(test))]
fn the_pool() -> &'static Pool {
    static POOL: std::sync::OnceLock<Pool> = std::sync::OnceLock::new();
    POOL.get_or_init(Pool::new)
}

/// Each test thread has a pool of its own, so that the cap of one test never takes the connections
/// of another running beside it.
#[cfg(test)]
pub(super) fn the_pool() -> &'static Pool {
    thread_local! {
        static POOL: &'static Pool = Box::leak(Box::new(Pool::new()));
    }
    POOL.with(|pool| *pool)
}

pub(super) fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
}

pub(super) fn pool_entry(key: &PoolKey) -> Arc<Entry> {
    let pool = the_pool();
    let mut inner = lock(&pool.inner);
    if inner.entries.len() >= SWEEP_ABOVE_KEYS && !inner.entries.contains_key(key) {
        inner.sweep(Moment::now());
    }
    inner
        .entries
        .entry(key.clone())
        .or_insert_with(|| Arc::new(Entry::new(pool)))
        .clone()
}

impl PoolInner {
    /// Drops every kept connection that is closed or unused for too long, whatever its key, and
    /// forgets the keys that then hold nothing and that no request holds. Sends nothing on any
    /// connection. Returns how many connections are kept after it.
    fn sweep(&mut self, now: Moment) -> usize {
        for entry in self.entries.values() {
            lock(&entry.state).drop_unusable(now);
        }
        self.entries
            .retain(|_, entry| Arc::strong_count(entry) > 1 || entry.holds_something(now));
        self.entries
            .values()
            .map(|entry| lock(&entry.state).kept())
            .sum()
    }

    /// Drops the kept connection unused the longest, of any key, until no more than `cap` are kept.
    fn evict_above(&mut self, cap: usize) {
        loop {
            let mut total = 0;
            let mut oldest: Option<(Instant, &Arc<Entry>)> = None;
            for entry in self.entries.values() {
                let state = lock(&entry.state);
                total += state.kept();
                if let Some(since) = state.oldest_kept() {
                    if oldest.is_none_or(|(best, _)| since < best) {
                        oldest = Some((since, entry));
                    }
                }
            }
            let Some((_, entry)) = oldest.filter(|_| total > cap) else {
                return;
            };
            lock(&entry.state).drop_oldest();
        }
    }
}

/// The sweep the sweeper task runs, under the pool's lock, at a time a test chooses.
#[cfg(test)]
pub(super) fn sweep(pool: &Pool, now: Moment) -> usize {
    lock(&pool.inner).sweep(now)
}

/// A connection was just kept. Drops what no request could use, keeps no more than
/// `MAX_KEPT_TOTAL`, and starts the sweeper when none runs.
fn settle(pool: &'static Pool) {
    let mut inner = lock(&pool.inner);
    let kept = inner.sweep(Moment::now());
    inner.evict_above(MAX_KEPT_TOTAL);
    if kept > 0 && inner.sweeper.strong_count() == 0 {
        // Outside a runtime (a request dropped while one shuts down) nothing starts: the next
        // connection kept starts it.
        if let Ok(runtime) = tokio::runtime::Handle::try_current() {
            let alive = Arc::new(());
            inner.sweeper = Arc::downgrade(&alive);
            runtime.spawn(run_sweeper(pool, alive));
        }
    }
}

/// Sweeps every `sweep_every` and ends, in the same step as the sweep that finds nothing kept, so
/// that a connection kept a moment later starts another.
async fn run_sweeper(pool: &'static Pool, _alive: Arc<()>) {
    let mut every = lock(&pool.inner).sweep_every;
    loop {
        tokio::time::sleep(every).await;
        let mut inner = lock(&pool.inner);
        if inner.sweep(Moment::now()) == 0 {
            inner.sweeper = Weak::new();
            return;
        }
        every = inner.sweep_every;
    }
}

impl State {
    /// Whether a request could use something here now, or is about to be able to: a handshake in
    /// progress, or a connection that is usable.
    fn holds_something(&self, now: Moment) -> bool {
        self.connecting.is_some()
            || self.h2.as_ref().is_some_and(|slot| slot.usable(now))
            || self.idle.iter().any(|idle| idle.usable(now))
    }

    /// Drops the connections that are closed, that other roots vouched for, and the idle ones
    /// unused for too long.
    fn drop_unusable(&mut self, now: Moment) {
        if self.h2.as_ref().is_some_and(|slot| !slot.usable(now)) {
            self.h2 = None;
        }
        self.idle.retain(|idle| idle.usable(now));
    }

    /// The connections kept here: the idle ones, and the shared HTTP/2 connection when no request
    /// runs on it.
    fn kept(&self) -> usize {
        self.idle.len() + usize::from(self.h2.as_ref().is_some_and(|slot| slot.active == 0))
    }

    /// When the kept connection unused the longest here was last used, by `Instant`.
    fn oldest_kept(&self) -> Option<Instant> {
        let idle = self.idle.iter().map(|idle| idle.since.mono).min();
        let h2 = self
            .h2
            .as_ref()
            .filter(|slot| slot.active == 0)
            .map(|slot| slot.last_used.mono);
        idle.into_iter().chain(h2).min()
    }

    fn drop_oldest(&mut self) {
        let idle = self
            .idle
            .iter()
            .enumerate()
            .map(|(index, idle)| (idle.since.mono, index))
            .min();
        let h2 = self
            .h2
            .as_ref()
            .filter(|slot| slot.active == 0)
            .map(|slot| slot.last_used.mono);
        match (idle, h2) {
            (Some((since, index)), Some(h2_since)) => {
                if since <= h2_since {
                    self.idle.remove(index);
                } else {
                    self.h2 = None;
                }
            }
            (Some((_, index)), None) => {
                self.idle.remove(index);
            }
            (None, Some(_)) => self.h2 = None,
            (None, None) => {}
        }
    }
}

impl Entry {
    fn holds_something(&self, now: Moment) -> bool {
        lock(&self.state).holds_something(now)
    }

    /// A request that ran on a kept connection of this key gave no response head within its time: the
    /// connection is not trusted again. The shared HTTP/2 connection is forgotten (the requests
    /// already on it go on), and the idle HTTP/1.1 connections are dropped, as old and as likely to
    /// be dead as the one the request ran on.
    fn distrust(&self, kept: KeptConn) {
        let mut state = lock(&self.state);
        match kept {
            KeptConn::H1 => state.idle.clear(),
            KeptConn::H2 { id } => {
                if state.h2.as_ref().is_some_and(|slot| slot.id == id) {
                    state.h2 = None;
                }
            }
        }
    }
}

/// Drops every connection kept for `key`: the one a request ran on carried part of its answer and no
/// more while a new connection was answered, and those beside it are as old and on the same line. The
/// requests running on the shared HTTP/2 connection go on.
pub(super) fn drop_kept(key: &PoolKey) {
    let entry = lock(&the_pool().inner).entries.get(key).cloned();
    if let Some(entry) = entry {
        let mut state = lock(&entry.state);
        state.h2 = None;
        state.idle.clear();
    }
}

/// The kept connection a request runs on.
#[derive(Clone, Copy)]
enum KeptConn {
    /// An idle HTTP/1.1 connection the request took.
    H1,
    /// The key's shared HTTP/2 connection, by the id it has in its slot.
    H2 { id: u64 },
}

/// Which kept connection a request waits on for its response head, so that a request that ends
/// without one, by its own time, can say so. Held by the caller of the request and not by the request,
/// which is dropped when its time ends.
#[derive(Default)]
pub(super) struct Attempt(Mutex<Option<(Arc<Entry>, KeptConn)>>);

impl Attempt {
    /// The request is about to send on `acquired`. A connection opened for this request is not one
    /// that was kept, and an HTTP/1.1 one is only noted when it came from the idle set; the shared
    /// HTTP/2 connection is noted even when this request opened it, for the next request would use it.
    pub(super) fn running_on(&self, entry: &Arc<Entry>, acquired: &Acquired) {
        let kept = match &acquired.conn {
            Conn::H1(..) if acquired.reused => KeptConn::H1,
            Conn::H2 {
                claim: Some(claim), ..
            } => KeptConn::H2 { id: claim.id },
            _ => return,
        };
        *lock(&self.0) = Some((entry.clone(), kept));
    }

    /// The request waits on no kept connection: its response head arrived, or it takes another.
    pub(super) fn clear(&self) {
        *lock(&self.0) = None;
    }

    /// The request ended by its own time before its response head arrived. A request its caller
    /// dropped never reaches this: another source winning a race is the ordinary end of a request,
    /// and says nothing about the connection.
    pub(super) fn timed_out(&self) {
        let waiting = lock(&self.0).take();
        if let Some((entry, kept)) = waiting {
            entry.distrust(kept);
        }
    }
}

/// How a handshake that other requests wait on ended.
#[derive(Clone)]
enum Progress {
    Pending,
    /// The addresses of the server's name are known, and it is being connected to.
    Connecting,
    /// A connection is installed, or the host is known to speak HTTP/1.1.
    Ready,
    Failed(Arc<WasiHttpError>),
    /// The request leading it gave up (its timeout): another leads instead.
    Abandoned,
}

/// The request that performs the handshake for a key with no connection.
struct Leader {
    entry: Arc<Entry>,
    tx: Option<watch::Sender<Progress>>,
}

impl Leader {
    /// Tells the requests that wait for the handshake that it is the server they wait for now.
    fn addresses_known(&self) {
        if let Some(tx) = &self.tx {
            tx.send_replace(Progress::Connecting);
        }
    }

    fn finish(mut self, state: &mut State, progress: Progress) {
        state.connecting = None;
        if let Some(tx) = self.tx.take() {
            tx.send_replace(progress);
        }
    }
}

impl Drop for Leader {
    fn drop(&mut self) {
        // Reached when the leading request is cancelled mid-handshake.
        if let Some(tx) = self.tx.take() {
            lock(&self.entry.state).connecting = None;
            tx.send_replace(Progress::Abandoned);
        }
    }
}

/// A request running on the key's HTTP/2 connection; while any is, the
/// connection is not idle.
pub(super) struct H2Use {
    entry: Arc<Entry>,
    id: u64,
}

impl H2Use {
    /// The connection failed: later requests open a new one.
    pub(super) fn forget(&self) {
        let mut state = lock(&self.entry.state);
        if state.h2.as_ref().is_some_and(|slot| slot.id == self.id) {
            state.h2 = None;
        }
    }
}

impl Drop for H2Use {
    fn drop(&mut self) {
        let kept = {
            let mut state = lock(&self.entry.state);
            match state.h2.as_mut().filter(|slot| slot.id == self.id) {
                Some(slot) => {
                    slot.active = slot.active.saturating_sub(1);
                    slot.last_used = Moment::now();
                    slot.active == 0
                }
                None => false,
            }
        };
        // The connection with no request left on it is kept now.
        if kept {
            settle(self.entry.pool);
        }
    }
}

/// A connection a request runs on.
pub(super) enum Conn {
    H1(Sender1, Line),
    H2 {
        sender: Sender2,
        line: Line,
        /// None for a connection that is not the key's shared one.
        claim: Option<H2Use>,
        /// A connection opened for one request beside the shared one: it becomes
        /// the shared one when its response head arrives (`take_over_h2`).
        replaces_shared: bool,
    },
}

pub(super) struct Acquired {
    pub(super) conn: Conn,
    pub(super) reused: bool,
}

enum Checkout {
    H2 {
        sender: Sender2,
        line: Line,
        claim: H2Use,
    },
    H1(Sender1, Line),
    Wait(watch::Receiver<Progress>),
    Lead(Leader),
    Open,
}

/// Decides, under the key's lock and without waiting, what a request does.
fn checkout(entry: &Arc<Entry>, tls: bool, use_idle: bool) -> Checkout {
    let now = Moment::now();
    let mut guard = lock(&entry.state);
    let state = &mut *guard;

    if let Some(slot) = state.h2.as_mut() {
        if slot.usable(now) {
            slot.active += 1;
            slot.last_used = now;
            return Checkout::H2 {
                sender: slot.sender.clone(),
                line: slot.line.clone(),
                claim: H2Use {
                    entry: entry.clone(),
                    id: slot.id,
                },
            };
        }
        state.h2 = None;
    }

    if use_idle {
        while let Some(idle) = state.idle.pop() {
            if idle.usable(now) {
                return Checkout::H1(idle.sender, idle.line);
            }
        }
    }

    if let Some(progress) = &state.connecting {
        return Checkout::Wait(progress.clone());
    }
    if tls && !state.h1_only {
        let (tx, rx) = watch::channel(Progress::Pending);
        state.connecting = Some(rx);
        return Checkout::Lead(Leader {
            entry: entry.clone(),
            tx: Some(tx),
        });
    }
    Checkout::Open
}

/// A connection for one request: the key's shared HTTP/2 connection, an idle
/// HTTP/1.1 one, or a new one. A new one, whoever leads its handshake, moves
/// `arriving` when the addresses of the server's name are known.
pub(super) async fn acquire(
    entry: &Arc<Entry>,
    target: &Target,
    use_idle: bool,
    arriving: &Arriving,
) -> Result<Acquired, WasiHttpError> {
    loop {
        match checkout(entry, target.key.tls, use_idle) {
            Checkout::H2 {
                sender,
                line,
                claim,
            } => {
                return Ok(Acquired {
                    conn: Conn::H2 {
                        sender,
                        line,
                        claim: Some(claim),
                        replaces_shared: false,
                    },
                    reused: true,
                })
            }
            Checkout::H1(mut sender, line) => {
                // An idle connection the server closed fails here, not in a
                // request: try the next one.
                if sender.ready().await.is_ok() {
                    return Ok(Acquired {
                        conn: Conn::H1(sender, line),
                        reused: true,
                    });
                }
            }
            Checkout::Wait(mut progress) => {
                let connecting = progress
                    .wait_for(|progress| !matches!(progress, Progress::Pending))
                    .await
                    .is_ok_and(|progress| matches!(*progress, Progress::Connecting));
                if connecting {
                    arriving.addresses_known();
                }
                let outcome = progress
                    .wait_for(|progress| {
                        !matches!(progress, Progress::Pending | Progress::Connecting)
                    })
                    .await
                    .map(|progress| progress.clone());
                if let Ok(Progress::Failed(err)) = outcome {
                    return Err(clone_error(&err));
                }
            }
            Checkout::Lead(leader) => {
                let fresh = establish(target, &|| {
                    leader.addresses_known();
                    arriving.addresses_known();
                })
                .await;
                let mut guard = lock(&entry.state);
                return match fresh {
                    Ok(fresh) => {
                        let conn = install(&mut guard, fresh, entry);
                        leader.finish(&mut guard, Progress::Ready);
                        Ok(Acquired {
                            conn,
                            reused: false,
                        })
                    }
                    Err(err) => {
                        let err = Arc::new(err);
                        leader.finish(&mut guard, Progress::Failed(err.clone()));
                        Err(clone_error(&err))
                    }
                };
            }
            Checkout::Open => {
                let fresh = establish(target, &|| arriving.addresses_known()).await?;
                let conn = install(&mut lock(&entry.state), fresh, entry);
                return Ok(Acquired {
                    conn,
                    reused: false,
                });
            }
        }
    }
}

/// Opens the connection a request on this key would take, ahead of any request, and leaves it where a
/// finished request leaves one: the key's shared HTTP/2 connection, or an idle HTTP/1.1 connection. It
/// does nothing when the key holds a connection a request could use, or a handshake is under way (a
/// request that arrives meanwhile joins it, as it joins a request's). Otherwise it leads the handshake,
/// and a failure reaches whoever waits for it and leaves the key as a request's failed handshake does.
pub(super) async fn warm(entry: &Arc<Entry>, target: &Target) -> Result<(), WasiHttpError> {
    let Some(leader) = begin_warming(entry) else {
        return Ok(());
    };
    let fresh = establish(target, &|| leader.addresses_known()).await;
    let result = {
        let mut guard = lock(&entry.state);
        match fresh {
            Ok(fresh) => {
                keep(&mut guard, fresh);
                leader.finish(&mut guard, Progress::Ready);
                Ok(())
            }
            Err(err) => {
                let err = Arc::new(err);
                leader.finish(&mut guard, Progress::Failed(err.clone()));
                Err(clone_error(&err))
            }
        }
    };
    if result.is_ok() {
        settle(entry.pool);
    }
    result
}

/// Under the key's lock: `None` when it holds something already, else the leader of the handshake. What
/// it holds that no request could use (a closed connection, one idle for too long) is dropped, as a
/// checkout drops it.
fn begin_warming(entry: &Arc<Entry>) -> Option<Leader> {
    let mut guard = lock(&entry.state);
    let state = &mut *guard;
    if state.holds_something(Moment::now()) {
        return None;
    }
    state.h2 = None;
    state.idle.clear();
    let (tx, rx) = watch::channel(Progress::Pending);
    state.connecting = Some(rx);
    Some(Leader {
        entry: entry.clone(),
        tx: Some(tx),
    })
}

/// A connection opened ahead of a request is recorded as `install` records one a request opened, and
/// is not in use: the key's shared connection with no request on it, or an idle one.
fn keep(state: &mut State, fresh: Fresh) {
    let now = Moment::now();
    match fresh {
        Fresh::H1(sender, line) => {
            state.h1_only = true;
            if state.idle.len() < MAX_IDLE_PER_KEY {
                state.idle.push(IdleH1 {
                    sender,
                    line,
                    since: now,
                });
            }
        }
        Fresh::H2(sender, line) => {
            state.h1_only = false;
            if state.h2.as_ref().is_some_and(|slot| slot.usable(now)) {
                return;
            }
            let id = state.next_id;
            state.next_id += 1;
            state.h2 = Some(H2Slot {
                id,
                sender,
                line,
                active: 0,
                last_used: now,
            });
        }
    }
}

/// A connection of its own for one request, whatever the key holds: nothing is
/// taken from the pool, shared or waited for. An HTTP/1.1 connection is noted as
/// a handshake's would be and goes to the idle set after its request; an HTTP/2
/// one replaces the shared connection only once its request is answered.
pub(super) async fn acquire_new(
    entry: &Arc<Entry>,
    target: &Target,
    arriving: &Arriving,
) -> Result<Acquired, WasiHttpError> {
    let conn = match establish(target, &|| arriving.addresses_known()).await? {
        fresh @ Fresh::H1(..) => install(&mut lock(&entry.state), fresh, entry),
        Fresh::H2(sender, line) => Conn::H2 {
            sender,
            line,
            claim: None,
            replaces_shared: true,
        },
    };
    Ok(Acquired {
        conn,
        reused: false,
    })
}

/// A connection opened for one request answered: it is the key's shared
/// connection from now on. The one it replaces is left to finish the requests
/// running on it, which hold their own handles, and closes with the last of
/// them.
pub(super) fn take_over_h2(entry: &Arc<Entry>, sender: &Sender2, line: &Line) -> H2Use {
    let mut state = lock(&entry.state);
    let id = state.next_id;
    state.next_id += 1;
    state.h1_only = false;
    state.h2 = Some(H2Slot {
        id,
        sender: sender.clone(),
        line: line.clone(),
        active: 1,
        last_used: Moment::now(),
    });
    H2Use {
        entry: entry.clone(),
        id,
    }
}

/// Records what a new connection turned out to be.
fn install(state: &mut State, fresh: Fresh, entry: &Arc<Entry>) -> Conn {
    match fresh {
        Fresh::H1(sender, line) => {
            state.h1_only = true;
            Conn::H1(sender, line)
        }
        Fresh::H2(sender, line) => {
            state.h1_only = false;
            let now = Moment::now();
            if state.h2.as_ref().is_some_and(|slot| slot.usable(now)) {
                // The key already has its shared connection (two requests
                // opened one each): this one serves its request alone.
                return Conn::H2 {
                    sender,
                    line,
                    claim: None,
                    replaces_shared: false,
                };
            }
            let id = state.next_id;
            state.next_id += 1;
            state.h2 = Some(H2Slot {
                id,
                sender: sender.clone(),
                line: line.clone(),
                active: 1,
                last_used: now,
            });
            Conn::H2 {
                sender,
                line,
                claim: Some(H2Use {
                    entry: entry.clone(),
                    id,
                }),
                replaces_shared: false,
            }
        }
    }
}

/// Puts a connection whose response was read to the end back, unless the
/// server is closing it or the key already holds enough. The pool as a whole
/// holds at most `MAX_KEPT_TOTAL`: the connection unused the longest goes.
pub(super) fn release_h1(entry: &Arc<Entry>, sender: Sender1, line: Line) {
    if sender.is_closed() || line.roots() != extra_roots::in_force() {
        return;
    }
    let kept = {
        let mut state = lock(&entry.state);
        let room = state.idle.len() < MAX_IDLE_PER_KEY;
        if room {
            state.idle.push(IdleH1 {
                sender,
                line,
                since: Moment::now(),
            });
        }
        room
    };
    if kept {
        settle(entry.pool);
    }
}

/// What the tests look at in a key.
#[cfg(test)]
pub(super) struct KeyState {
    pub(super) connecting: bool,
    pub(super) h1_only: bool,
    pub(super) holds_a_connection: bool,
}

#[cfg(test)]
pub(super) fn key_state(entry: &Arc<Entry>) -> KeyState {
    let state = lock(&entry.state);
    KeyState {
        connecting: state.connecting.is_some(),
        h1_only: state.h1_only,
        holds_a_connection: state.h2.is_some() || !state.idle.is_empty(),
    }
}

#[cfg(test)]
pub(super) fn mark_h1_only(entry: &Arc<Entry>, h1_only: bool) {
    lock(&entry.state).h1_only = h1_only;
}

/// Makes every kept connection `by` older by `Instant`, the wall clock left as it is, so that a test
/// sees what the idle limit does without waiting for it.
#[cfg(test)]
pub(super) fn age_kept_connections(entry: &Arc<Entry>, by: Duration) {
    move_kept_connections(entry, |moment| Moment {
        mono: moment
            .mono
            .checked_sub(by)
            .expect("a clock that has run for that long"),
        ..moment
    });
}

/// Makes every kept connection `by` older by the wall clock, `Instant` left as it is.
#[cfg(test)]
pub(super) fn age_kept_connections_by_wall_clock(entry: &Arc<Entry>, by: Duration) {
    move_kept_connections(entry, |moment| Moment {
        wall: moment.wall - by,
        ..moment
    });
}

/// Makes the wall clock of every kept connection `by` ahead of the wall clock now, as if the clock
/// had been set back since the connection was kept.
#[cfg(test)]
pub(super) fn set_wall_clock_back(entry: &Arc<Entry>, by: Duration) {
    move_kept_connections(entry, |moment| Moment {
        wall: SystemTime::now() + by,
        ..moment
    });
}

#[cfg(test)]
fn move_kept_connections(entry: &Arc<Entry>, change: impl Fn(Moment) -> Moment) {
    let mut state = lock(&entry.state);
    if let Some(slot) = state.h2.as_mut() {
        slot.last_used = change(slot.last_used);
    }
    for idle in &mut state.idle {
        idle.since = change(idle.since);
    }
}

/// The connections kept for `key`, none when the pool has no entry for it.
#[cfg(test)]
pub(super) fn kept_in(key: &PoolKey) -> usize {
    let entry = lock(&the_pool().inner).entries.get(key).cloned();
    entry.map_or(0, |entry| lock(&entry.state).kept())
}

/// The connections kept for every key of this test's pool together.
#[cfg(test)]
pub(super) fn kept_total() -> usize {
    lock(&the_pool().inner)
        .entries
        .values()
        .map(|entry| lock(&entry.state).kept())
        .sum()
}

/// How many keys this test's pool has.
#[cfg(test)]
pub(super) fn key_count() -> usize {
    lock(&the_pool().inner).entries.len()
}

/// Whether this test's pool has an entry for `key`.
#[cfg(test)]
pub(super) fn has_key(key: &PoolKey) -> bool {
    lock(&the_pool().inner).entries.contains_key(key)
}

/// Whether the sweeper task is running for this test's pool.
#[cfg(test)]
pub(super) fn sweeper_running() -> bool {
    lock(&the_pool().inner).sweeper.strong_count() > 0
}

/// A sweeper that wakes every `every`, for a test that waits for one.
#[cfg(test)]
pub(super) fn set_sweep_every(every: Duration) {
    lock(&the_pool().inner).sweep_every = every;
}
