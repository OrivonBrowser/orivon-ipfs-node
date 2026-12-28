// One answer as it comes in. The request writes it, and whoever runs the request may look at it in
// the meantime: how far it is, for how long nothing moved, and what its connection has carried.

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use hyper::HeaderMap;
use tokio::sync::oneshot;

use super::pool::lock;
use super::{ProgressMark, WasiHttpError, WasiHttpResponse};
use crate::extra_roots::Generation;

/// What is known of a connection for as long as anybody holds it.
#[derive(Clone, Debug)]
pub(crate) struct Line(Arc<LineInner>);

#[derive(Debug)]
struct LineInner {
    roots: Generation,
    /// Bytes of answers' bodies it has brought, of every request on it.
    carried: AtomicUsize,
}

impl Line {
    pub(super) fn new(roots: Generation) -> Self {
        Self(Arc::new(LineInner {
            roots,
            carried: AtomicUsize::new(0),
        }))
    }

    /// The roots its certificate was checked against.
    pub(super) fn roots(&self) -> Generation {
        self.0.roots
    }

    fn carried(&self) -> usize {
        self.0.carried.load(Ordering::Relaxed)
    }
}

#[derive(Default)]
struct Answer {
    head: Option<(u16, HeaderMap)>,
    body: Vec<u8>,
    line: Option<Line>,
    longest_gap: Duration,
    on_head: Option<oneshot::Sender<u16>>,
}

/// See the top of the file.
pub(crate) struct Arriving {
    answer: Mutex<Answer>,
    /// Moves when the server's addresses are known, at the head, and at each piece of the body.
    moved: ProgressMark,
    /// The caller's own mark, which the head and the pieces of the body move and nothing else.
    watched: Option<ProgressMark>,
}

impl Arriving {
    /// An answer whose silence counts from now.
    pub(crate) fn new(watched: Option<ProgressMark>) -> Self {
        Self {
            answer: Mutex::default(),
            moved: ProgressMark::new(),
            watched,
        }
    }

    /// The status, once it is in.
    pub(crate) fn head_signal(&self) -> oneshot::Receiver<u16> {
        let (on_head, heard) = oneshot::channel();
        lock(&self.answer).on_head = Some(on_head);
        heard
    }

    /// Completes when nothing has moved for `limit`.
    pub(crate) async fn silence(&self, limit: Duration) {
        self.moved.silence(limit).await;
    }

    /// When it last moved, to compare with a later look.
    pub(crate) fn last_moved(&self) -> Duration {
        self.moved.last_moved()
    }

    /// `look` at the status and headers, when they are in, and at the body so far.
    pub(crate) fn so_far<T>(&self, look: impl FnOnce(Option<&(u16, HeaderMap)>, &[u8]) -> T) -> T {
        let answer = lock(&self.answer);
        look(answer.head.as_ref(), &answer.body)
    }

    /// What the connection has carried in all, this answer included.
    pub(crate) fn carried(&self) -> usize {
        lock(&self.answer).line.as_ref().map_or(0, Line::carried)
    }

    pub(crate) fn take_body(&self) -> Vec<u8> {
        std::mem::take(&mut lock(&self.answer).body)
    }

    pub(crate) fn into_response(self) -> Result<WasiHttpResponse, WasiHttpError> {
        let answer = self
            .answer
            .into_inner()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let (status, headers) = answer.head.ok_or(WasiHttpError::Timeout)?;
        Ok(WasiHttpResponse {
            status,
            headers,
            body: answer.body,
        })
    }

    pub(super) fn longest_gap(&self) -> Duration {
        lock(&self.answer).longest_gap
    }

    /// The addresses of the server's name are known: what is awaited now is the server.
    pub(super) fn addresses_known(&self) {
        self.moved.touch();
    }

    pub(super) fn sent_on(&self, line: &Line) {
        lock(&self.answer).line = Some(line.clone());
    }

    pub(super) fn head(&self, status: u16, headers: &HeaderMap) {
        let on_head = {
            let mut answer = lock(&self.answer);
            answer.head = Some((status, headers.clone()));
            answer.on_head.take()
        };
        self.touch();
        if let Some(on_head) = on_head {
            let _ = on_head.send(status);
        }
    }

    pub(super) fn piece(&self, bytes: &[u8], max_bytes: usize) -> Result<(), WasiHttpError> {
        if bytes.is_empty() {
            return Ok(());
        }
        {
            let mut answer = lock(&self.answer);
            if answer.body.len().saturating_add(bytes.len()) > max_bytes {
                return Err(WasiHttpError::TooLarge(max_bytes));
            }
            answer.body.extend_from_slice(bytes);
            answer.longest_gap = answer.longest_gap.max(self.moved.still_for());
            if let Some(line) = &answer.line {
                line.0.carried.fetch_add(bytes.len(), Ordering::Relaxed);
            }
        }
        self.touch();
        Ok(())
    }

    fn touch(&self) {
        self.moved.touch();
        if let Some(watched) = &self.watched {
            watched.touch();
        }
    }
}
