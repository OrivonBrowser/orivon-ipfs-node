//! A body fetched past a network that cuts connections short.
//!
//! Some networks let a connection to a hosting company begin and then pass
//! nothing more once some 16 kB have come in: a short answer arrives and a
//! longer one never ends. A new connection has its own 16 kB, so the rest can
//! be asked for as byte ranges, each on a connection of its own.
//!
//! Silence alone does not tell such a network from a slow server or a poor
//! line. So when an answer has said nothing for `Limits::cut_after`, only its
//! next piece is asked for, beside it. The rest is fetched in pieces when that
//! one arrives and the first connection is still silent.
//!
//! The plain request goes through the kept connections of `wasi_http`. A piece
//! never does: its connection is opened for it and closed after it, since what
//! a connection still carries on such a line is unknown once it was used. For
//! the same reason a silent connection that was used before says less than a
//! new one: it may have died, and then the server is not read in pieces the
//! next time.
//!
//! Only for a body the caller checks itself (a block against its CID): pieces
//! of two different answers would otherwise pass as one.

use std::collections::{HashMap, VecDeque};
use std::net::SocketAddr;
use std::ops::Range;
use std::sync::{Mutex, MutexGuard, OnceLock};
use std::time::Duration;

use futures::future::BoxFuture;
use futures::stream::{FuturesUnordered, StreamExt};
use http_body_util::BodyExt;
use hyper::header::{ACCEPT_RANGES, CONTENT_ENCODING, CONTENT_LENGTH, CONTENT_RANGE};
use hyper::HeaderMap;
use tokio::sync::{OnceCell, Semaphore};
use tokio::time::{timeout, Instant};

use crate::wasi_http::{
    receive, Arriving, GetOptions, ProgressMark, Target, WasiHttpError, WasiHttpResponse,
};

/// The piece asked for when nothing of a body has come in to judge by: with
/// a TLS handshake and headers before it, inside 16 kB.
const FIRST_PIECE: usize = 8 * 1024;
const SMALLEST_PIECE: usize = 2 * 1024;
const LARGEST_PIECE: usize = 256 * 1024;

/// Pieces of one body under way at once.
const AT_ONCE: usize = 8;

/// Pieces of every body under way at once, each with a connection of its own: the host the node
/// runs under allows it a fixed number of sockets.
static PIECES: Semaphore = Semaphore::const_new(64);

/// The most a connection used for earlier answers may have carried for its silence to be read as a
/// line that cuts: the ones known stop below 20 kB.
const CUT_BELOW: usize = 64 * 1024;

/// How long a server is asked for pieces from the start, once one had to be.
const REMEMBERED_FOR: Duration = Duration::from_secs(10 * 60);
const MOST_REMEMBERED: usize = 64;

#[derive(Debug, Clone, Copy)]
pub(crate) struct Limits {
    /// How long the status, or the next bytes, may take before the ask fails.
    pub silence: Duration,
    /// How long nothing may arrive before the next piece is asked for beside.
    pub cut_after: Duration,
    /// How long one piece may keep its status back.
    pub piece_silence: Duration,
    pub max_body_bytes: usize,
}

impl Limits {
    fn new(options: &GetOptions, max_body_bytes: usize) -> Self {
        let silence = options.max_silence.unwrap_or(options.timeout);
        Self {
            silence,
            cut_after: Duration::from_secs(3).min(silence),
            piece_silence: Duration::from_secs(8).min(silence),
            max_body_bytes,
        }
    }
}

/// One GET of `url`, `http://` accepted too, whose body may be fetched in
/// pieces: see the module's own words. It runs as `options` say, as
/// `wasi_http::get_allow_plaintext_with` does: `max_silence` limits the status
/// and then each gap in the body, `timeout` the whole, and `progress` moves
/// with the pieces too. `on_head` sees the status once it is in, a piece's as 200.
pub async fn get_past_cuts(
    url: &str,
    headers: &[(&str, &str)],
    max_body_bytes: usize,
    options: GetOptions,
    on_head: impl FnOnce(u16),
) -> Result<WasiHttpResponse, WasiHttpError> {
    let limits = Limits::new(&options, max_body_bytes);
    timeout(
        options.timeout,
        get_within(url, headers, limits, &options, on_head),
    )
    .await
    .unwrap_or(Err(WasiHttpError::TooSlow))
}

pub(crate) async fn get_within(
    url: &str,
    headers: &[(&str, &str)],
    limits: Limits,
    options: &GetOptions,
    on_head: impl FnOnce(u16),
) -> Result<WasiHttpResponse, WasiHttpError> {
    let server = Target::parse(url, true)?;
    let ask = Ask {
        server: &server,
        addresses: OnceCell::new(),
        headers,
        limits,
        on_new_connection: options.on_new_connection,
        progress: options.progress.as_ref(),
    };
    if let Some(piece) = remembered(server.authority()) {
        match ask.piece(0..piece).await? {
            Piece::Part(part) => {
                on_head(200);
                return ask.rest(Vec::new(), part, piece).await;
            }
            // The server gives no ranges, or not of this.
            Piece::None => forget(server.authority()),
            Piece::Status(response) => {
                on_head(response.status);
                return Ok(response);
            }
        }
    }
    ask.whole(Some(on_head)).await
}

struct Ask<'a> {
    server: &'a Target,
    /// The server's addresses, looked up once for every piece.
    addresses: OnceCell<Vec<SocketAddr>>,
    headers: &'a [(&'a str, &'a str)],
    limits: Limits,
    on_new_connection: bool,
    progress: Option<&'a ProgressMark>,
}

/// The piece asked for beside a silent connection: when that last moved, how
/// long the piece is, and the ask itself.
type Beside<'a> = (Duration, usize, BoxFuture<'a, Result<Piece, WasiHttpError>>);

/// Part of a body, from `start`.
struct Part {
    headers: HeaderMap,
    start: usize,
    bytes: Vec<u8>,
    total: usize,
}

enum Piece {
    Part(Part),
    /// Answered with the whole, or with nothing that says which part it is.
    None,
    /// An error status, as the server gave it.
    Status(WasiHttpResponse),
}

impl Ask<'_> {
    /// The plain request, and the pieces when it goes silent and they do not.
    async fn whole(
        &self,
        mut on_head: Option<impl FnOnce(u16)>,
    ) -> Result<WasiHttpResponse, WasiHttpError> {
        let arriving = Arriving::new(self.progress.cloned());
        let mut head_rx = arriving.head_signal();
        // The limit on the whole is around all of this.
        let options = GetOptions {
            max_silence: Some(self.limits.silence),
            on_new_connection: self.on_new_connection,
            ..GetOptions::new(Duration::MAX)
        };
        let first = receive(
            self.server,
            self.headers,
            self.limits.max_body_bytes,
            &options,
            &arriving,
        );
        let mut first = Box::pin(first);
        let mut head_awaited = true;
        let mut beside: Option<Beside<'_>> = None;
        // One piece is asked for at each silence; a server that gave none is not asked again.
        let mut may_ask = true;
        loop {
            tokio::select! {
                biased;
                status = &mut head_rx, if head_awaited => {
                    head_awaited = false;
                    if let Ok(status) = status {
                        if let Some(heard) = on_head.take() {
                            heard(status);
                        }
                    }
                }
                ended = &mut first => {
                    ended?;
                    drop(first);
                    let response = arriving.into_response()?;
                    if let Some(heard) = on_head.take() {
                        heard(response.status);
                    }
                    return Ok(response);
                }
                _ = arriving.silence(self.limits.cut_after), if may_ask && beside.is_none() => {
                    match arriving.so_far(resumable) {
                        Some(from) => {
                            // What the connection carried before counts: a new one carries as much.
                            let piece = piece_after(arriving.carried());
                            let ask = self.piece(from..from + piece);
                            beside = Some((arriving.last_moved(), piece, Box::pin(ask)));
                        }
                        None => may_ask = false,
                    }
                }
                got = async { beside.as_mut().expect("guarded").2.as_mut().await }, if beside.is_some() => {
                    let (silent_since, piece, _) = beside.take().expect("guarded");
                    if arriving.last_moved() != silent_since {
                        // The first connection moved again: it is slow, not cut.
                        continue;
                    }
                    let part = match got {
                        Ok(Piece::Part(part)) => part,
                        Err(err @ WasiHttpError::TooLarge(_)) => return Err(err),
                        _ => {
                            may_ask = false;
                            continue;
                        }
                    };
                    // A server that was slow to begin answers both at once: that is no cut, and the
                    // plain answer may be a moment behind.
                    if let Ok(ended) = timeout(self.limits.cut_after / 6, &mut first).await {
                        ended?;
                        drop(first);
                        let response = arriving.into_response()?;
                        if let Some(heard) = on_head.take() {
                            heard(response.status);
                        }
                        return Ok(response);
                    }
                    if arriving.last_moved() != silent_since {
                        continue;
                    }
                    let carried = arriving.carried();
                    let begun = arriving.take_body();
                    drop(first);
                    self.server.drop_kept_connections();
                    if is_a_cut(begun.len(), carried) {
                        remember(self.server.authority(), piece, begun.len());
                    }
                    if let Some(heard) = on_head.take() {
                        heard(200);
                    }
                    return self.rest(begun, part, piece).await;
                }
            }
        }
    }

    /// One range on a connection of its own. What came in before it went
    /// silent is a part too, shorter than was asked for.
    async fn piece(&self, range: Range<usize>) -> Result<Piece, WasiHttpError> {
        let wanted = format!("bytes={}-{}", range.start, range.end - 1);
        let mut headers = self.headers.to_vec();
        headers.push(("range", &wanted));
        let _place = PIECES
            .acquire()
            .await
            .map_err(|err| WasiHttpError::Http(err.to_string()))?;
        let addresses = timeout(
            self.limits.silence,
            self.addresses.get_or_try_init(|| self.server.addresses()),
        )
        .await
        .map_err(|_| WasiHttpError::Timeout)??;
        let apart = timeout(
            self.limits.piece_silence,
            self.server.send_apart(addresses, &headers),
        )
        .await
        .map_err(|_| WasiHttpError::Timeout)??;
        self.moved();
        let mut response = apart.response;
        let status = response.status().as_u16();
        let headers = response.headers().clone();
        if status != 206 {
            // 416: nothing at this range, as for an empty body.
            if (200..300).contains(&status) || status == 416 {
                return Ok(Piece::None);
            }
            return Ok(Piece::Status(WasiHttpResponse {
                status,
                headers,
                body: Vec::new(),
            }));
        }
        let Some((start, total)) = content_range(&headers) else {
            return Ok(Piece::None);
        };
        if start != range.start || total <= start {
            return Ok(Piece::None);
        }
        if total > self.limits.max_body_bytes {
            return Err(WasiHttpError::TooLarge(self.limits.max_body_bytes));
        }
        let length = range.len().min(total - start);
        let body = response.body_mut();
        let mut bytes = Vec::new();
        while bytes.len() < length {
            let Ok(Some(Ok(frame))) = timeout(self.limits.cut_after, body.frame()).await else {
                break;
            };
            if let Some(chunk) = frame.data_ref() {
                bytes.extend_from_slice(chunk);
                self.moved();
            }
        }
        if bytes.is_empty() {
            return Err(WasiHttpError::Timeout);
        }
        bytes.truncate(length);
        Ok(Piece::Part(Part {
            headers,
            start,
            bytes,
            total,
        }))
    }

    /// A piece's status or bytes came in: the caller's request moves.
    fn moved(&self) {
        if let Some(progress) = self.progress {
            progress.touch();
        }
    }

    /// The whole body, from what the first connection brought and the first
    /// piece: every other piece is asked for, `AT_ONCE` at a time.
    async fn rest(
        &self,
        mut body: Vec<u8>,
        first: Part,
        mut piece: usize,
    ) -> Result<WasiHttpResponse, WasiHttpError> {
        let Part {
            headers,
            start,
            bytes,
            total,
        } = first;
        body.truncate(start);
        let begun = start + bytes.len();
        body.extend_from_slice(&bytes);
        body.resize(total, 0);
        let mut left = VecDeque::from([begun..total]);
        let mut asked = FuturesUnordered::new();
        let mut failed_in_a_row = 0;
        loop {
            while asked.len() < AT_ONCE {
                let Some(range) = left.pop_front().filter(|range| !range.is_empty()) else {
                    break;
                };
                let end = range.end.min(range.start + piece);
                if end < range.end {
                    left.push_front(end..range.end);
                }
                let range = range.start..end;
                asked.push(async move { (range.clone(), self.piece(range).await) });
            }
            let Some((range, got)) = asked.next().await else {
                break;
            };
            match got {
                Ok(Piece::Part(part)) if part.total == total => {
                    let end = part.start + part.bytes.len();
                    body[part.start..end].copy_from_slice(&part.bytes);
                    if end < range.end {
                        // This connection was cut sooner than those before it.
                        piece = piece.min(range.len() / 2).max(SMALLEST_PIECE);
                        left.push_back(end..range.end);
                    }
                    failed_in_a_row = 0;
                }
                Ok(Piece::Status(response)) => return Ok(response),
                Ok(_) => return Err(WasiHttpError::Http("the ranges do not agree".into())),
                Err(err @ WasiHttpError::TooLarge(_)) => return Err(err),
                Err(err) => {
                    failed_in_a_row += 1;
                    if failed_in_a_row >= AT_ONCE {
                        return Err(err);
                    }
                    left.push_back(range);
                }
            }
        }
        Ok(WasiHttpResponse {
            status: 200,
            headers,
            body,
        })
    }
}

/// Where the next piece starts, unless the answer is one pieces cannot continue.
fn resumable(head: Option<&(u16, HeaderMap)>, body: &[u8]) -> Option<usize> {
    let from = body.len();
    let Some((status, headers)) = head else {
        return Some(from);
    };
    let text = |name| headers.get(name).and_then(|value| value.to_str().ok());
    let total = text(CONTENT_LENGTH).and_then(|length| length.parse::<usize>().ok());
    let refused = *status != 200
        || headers.contains_key(CONTENT_ENCODING)
        || text(ACCEPT_RANGES) == Some("none")
        || total.is_some_and(|total| total <= from);
    (!refused).then_some(from)
}

/// The piece to ask for where a connection went silent after it carried `carried`
/// bytes of bodies: a little less.
fn piece_after(carried: usize) -> usize {
    match carried {
        0 => FIRST_PIECE,
        carried => (carried / 4 * 3).clamp(SMALLEST_PIECE, LARGEST_PIECE),
    }
}

/// Whether a connection that went silent `arrived` bytes into an answer, `carried` in all, while a
/// new one was answered, says that this network cuts connections. One used only for this answer
/// does. One used before may as well have died, unless it brought part of this answer and stopped
/// where such networks stop.
fn is_a_cut(arrived: usize, carried: usize) -> bool {
    carried == arrived || (arrived > 0 && carried <= CUT_BELOW)
}

/// `bytes <start>-<end>/<total>`.
fn content_range(headers: &HeaderMap) -> Option<(usize, usize)> {
    let value = headers.get(CONTENT_RANGE)?.to_str().ok()?;
    let (range, total) = value.strip_prefix("bytes ")?.split_once('/')?;
    let (start, _) = range.split_once('-')?;
    Some((start.trim().parse().ok()?, total.trim().parse().ok()?))
}

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
}

/// The servers whose answers were cut, with the piece that fits and how long that stands.
fn cut() -> &'static Mutex<HashMap<String, (usize, Instant)>> {
    static CUT: OnceLock<Mutex<HashMap<String, (usize, Instant)>>> = OnceLock::new();
    CUT.get_or_init(Mutex::default)
}

fn remembered(authority: &str) -> Option<usize> {
    let cut = lock(cut());
    let (piece, until) = cut.get(authority)?;
    (*until > Instant::now()).then_some(*piece)
}

fn remember(authority: &str, piece: usize, arrived: usize) {
    tracing::warn!(
        phase = "connection_cut_short",
        server = authority,
        arrived,
        piece,
        "this network stopped a connection part way: asking for the rest in pieces"
    );
    let mut cut = lock(cut());
    let now = Instant::now();
    if cut.len() >= MOST_REMEMBERED {
        cut.retain(|_, (_, until)| *until > now);
    }
    if cut.len() < MOST_REMEMBERED {
        cut.insert(authority.to_string(), (piece, now + REMEMBERED_FOR));
    }
}

fn forget(authority: &str) {
    lock(cut()).remove(authority);
}

#[cfg(test)]
#[path = "pieces_tests.rs"]
mod tests;
