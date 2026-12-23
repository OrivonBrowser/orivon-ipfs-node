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
//! Only for a body the caller checks itself (a block against its CID): pieces
//! of two different answers would otherwise pass as one.

use std::collections::{HashMap, VecDeque};
use std::ops::Range;
use std::sync::{Mutex, MutexGuard, OnceLock};
use std::time::Duration;

use futures::future::BoxFuture;
use futures::stream::{FuturesUnordered, StreamExt};
use http_body_util::BodyExt;
use hyper::header::{ACCEPT_RANGES, CONTENT_ENCODING, CONTENT_LENGTH, CONTENT_RANGE};
use hyper::HeaderMap;
use tokio::time::{timeout, Instant};

use crate::wasi_http::{Server, WasiHttpError, WasiHttpResponse};

/// The piece asked for when nothing of a body has come in to judge by: with
/// a TLS handshake and headers before it, inside 16 kB.
const FIRST_PIECE: usize = 8 * 1024;
const SMALLEST_PIECE: usize = 2 * 1024;
const LARGEST_PIECE: usize = 256 * 1024;

/// Pieces of one body under way at once.
const AT_ONCE: usize = 8;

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
    fn new(silence: Duration, max_body_bytes: usize) -> Self {
        Self {
            silence,
            cut_after: Duration::from_secs(3).min(silence),
            piece_silence: Duration::from_secs(8).min(silence),
            max_body_bytes,
        }
    }
}

/// One GET of `url`, `http://` accepted too, whose body may be fetched in
/// pieces: see the module's own words. `silence` limits the status and then
/// each gap in the body; a caller that wants a limit on the whole puts one
/// around this. `on_head` sees the status once it is in, a piece's as 200.
pub async fn get_past_cuts(
    url: &str,
    headers: &[(&str, &str)],
    silence: Duration,
    max_body_bytes: usize,
    on_head: impl FnOnce(u16),
) -> Result<WasiHttpResponse, WasiHttpError> {
    get_within(url, headers, Limits::new(silence, max_body_bytes), on_head).await
}

pub(crate) async fn get_within(
    url: &str,
    headers: &[(&str, &str)],
    limits: Limits,
    on_head: impl FnOnce(u16),
) -> Result<WasiHttpResponse, WasiHttpError> {
    let server = timeout(limits.silence, Server::of(url, true))
        .await
        .map_err(|_| WasiHttpError::Timeout)??;
    let ask = Ask {
        server: &server,
        headers,
        limits,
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

/// What a connection has brought in so far.
struct Arrived {
    head: Option<(u16, HeaderMap)>,
    body: Vec<u8>,
    at: Instant,
}

struct Ask<'a> {
    server: &'a Server,
    headers: &'a [(&'a str, &'a str)],
    limits: Limits,
}

/// The piece asked for beside a silent connection: since when that is silent,
/// how long the piece is, and the ask itself.
type Beside<'a> = (Instant, usize, BoxFuture<'a, Result<Piece, WasiHttpError>>);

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
        let arrived = Mutex::new(Arrived {
            head: None,
            body: Vec::new(),
            at: Instant::now(),
        });
        let (head_tx, mut head_rx) = tokio::sync::oneshot::channel();
        let first = self.read_into(&arrived, head_tx);
        tokio::pin!(first);
        let mut head_awaited = true;
        let mut beside: Option<Beside<'_>> = None;
        // One piece is asked for at each silence; a server that gave none is not asked again.
        let mut may_ask = true;
        loop {
            let silent_since = lock(&arrived).at;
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
                    let (head, body) = {
                        let mut arrived = lock(&arrived);
                        (arrived.head.take(), std::mem::take(&mut arrived.body))
                    };
                    let (status, headers) = head.ok_or(WasiHttpError::Timeout)?;
                    if let Some(heard) = on_head.take() {
                        heard(status);
                    }
                    return Ok(WasiHttpResponse { status, headers, body });
                }
                _ = tokio::time::sleep_until(silent_since + self.limits.cut_after), if may_ask && beside.is_none() => {
                    let (at, from) = {
                        let arrived = lock(&arrived);
                        (arrived.at, resumable(&arrived))
                    };
                    if at != silent_since {
                        continue;
                    }
                    match from {
                        Some(from) => {
                            let piece = piece_after(from);
                            beside = Some((at, piece, Box::pin(self.piece(from..from + piece))));
                        }
                        None => may_ask = false,
                    }
                }
                got = async { beside.as_mut().expect("guarded").2.as_mut().await }, if beside.is_some() => {
                    let (asked_at, piece, _) = beside.take().expect("guarded");
                    if lock(&arrived).at != asked_at {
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
                    let begun = std::mem::take(&mut lock(&arrived).body);
                    remember(self.server.authority(), piece, begun.len());
                    if let Some(heard) = on_head.take() {
                        heard(200);
                    }
                    return self.rest(begun, part, piece).await;
                }
            }
        }
    }

    /// Reads one connection to its end into `arrived`.
    async fn read_into(
        &self,
        arrived: &Mutex<Arrived>,
        on_head: tokio::sync::oneshot::Sender<u16>,
    ) -> Result<(), WasiHttpError> {
        let response = timeout(self.limits.silence, self.server.send(self.headers))
            .await
            .map_err(|_| WasiHttpError::Timeout)??;
        let status = response.status().as_u16();
        {
            let mut arrived = lock(arrived);
            arrived.head = Some((status, response.headers().clone()));
            arrived.at = Instant::now();
        }
        let _ = on_head.send(status);
        let mut body = response.into_body();
        loop {
            let next = timeout(self.limits.silence, body.frame())
                .await
                .map_err(|_| WasiHttpError::Timeout)?;
            let Some(frame) = next else { return Ok(()) };
            let frame = frame.map_err(|err| WasiHttpError::Http(err.to_string()))?;
            if let Some(chunk) = frame.data_ref() {
                let mut arrived = lock(arrived);
                if arrived.body.len().saturating_add(chunk.len()) > self.limits.max_body_bytes {
                    return Err(WasiHttpError::TooLarge(self.limits.max_body_bytes));
                }
                arrived.body.extend_from_slice(chunk);
                arrived.at = Instant::now();
            }
        }
    }

    /// One range on a connection of its own. What came in before it went
    /// silent is a part too, shorter than was asked for.
    async fn piece(&self, range: Range<usize>) -> Result<Piece, WasiHttpError> {
        let wanted = format!("bytes={}-{}", range.start, range.end - 1);
        let mut headers = self.headers.to_vec();
        headers.push(("range", &wanted));
        let response = timeout(self.limits.piece_silence, self.server.send(&headers))
            .await
            .map_err(|_| WasiHttpError::Timeout)??;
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
        let mut body = response.into_body();
        let mut bytes = Vec::new();
        while bytes.len() < length {
            let Ok(Some(Ok(frame))) = timeout(self.limits.cut_after, body.frame()).await else {
                break;
            };
            if let Some(chunk) = frame.data_ref() {
                bytes.extend_from_slice(chunk);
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
fn resumable(arrived: &Arrived) -> Option<usize> {
    let from = arrived.body.len();
    let Some((status, headers)) = &arrived.head else {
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

/// The piece to ask for where a connection went silent after `arrived` bytes of
/// a body: a little less than it carried.
fn piece_after(arrived: usize) -> usize {
    match arrived {
        0 => FIRST_PIECE,
        arrived => (arrived / 4 * 3).clamp(SMALLEST_PIECE, LARGEST_PIECE),
    }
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
