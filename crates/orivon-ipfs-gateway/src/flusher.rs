//! When the store's batch of fetched blocks commits: when nobody is waiting for the node.
//!
//! The node has one thread and a commit syncs the disk, so while one runs every request stands
//! still, and a sync that finds the disk busy can take half a second. The store keeps what a fetch
//! writes in one open transaction (a batch); this module decides when to end it. The gateway counts
//! the requests in flight, over the whole router: a request counts from its arrival until its
//! response body has ended or been dropped (a block answer is one write, a streamed file is not).
//! Once a batch has opened, the flusher commits it
//!
//! - `BATCH_QUIET` after the count last fell to zero, so that a page load makes no sync while its
//!   requests are in flight: a request that arrives during that wait starts it again, and
//! - `BATCH_MAX_AGE` after the batch opened, when requests never stop.
//!
//! The store commits by itself at a join when the batch is old or holds `BATCH_MAX_BYTES`, so a
//! large file's stream syncs once per ceiling and not once per quiet. Just before a commit that
//! waited for quiet, the flusher has the store sweep a bounded number of expired cache rows, which
//! joins the batch: it costs no sync of its own.

use axum::body::{Body, Bytes, HttpBody};
use axum::extract::{Request, State};
use axum::middleware::{self, Next};
use axum::response::Response;
use axum::Router;
use http_body::{Frame, SizeHint};
use orivon_ipfs_store::{SqliteBlockStore, BATCH_MAX_AGE, BATCH_QUIET};
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::Duration;
use tokio::sync::{watch, Notify};
use tokio::time::Instant;

/// How many expired rows of each cache table one sweep deletes at most.
pub const SWEEP_LIMIT: usize = 256;
/// The least time between two sweeps.
pub const SWEEP_EVERY: Duration = Duration::from_secs(10 * 60);

/// The number of requests in flight. Clones share the count.
#[derive(Clone)]
pub struct InFlight {
    count: Arc<watch::Sender<usize>>,
}

impl Default for InFlight {
    fn default() -> Self {
        Self {
            count: Arc::new(watch::channel(0).0),
        }
    }
}

impl InFlight {
    /// A request arrives: it is counted until the returned guard is dropped.
    pub fn enter(&self) -> Entered {
        self.count.send_modify(|count| *count += 1);
        Entered {
            count: self.count.clone(),
        }
    }

    /// How many requests are in flight now.
    pub fn count(&self) -> usize {
        *self.count.borrow()
    }

    fn watch(&self) -> watch::Receiver<usize> {
        self.count.subscribe()
    }
}

/// A request in flight; dropping it counts the request out.
pub struct Entered {
    count: Arc<watch::Sender<usize>>,
}

impl Drop for Entered {
    fn drop(&mut self) {
        self.count
            .send_modify(|count| *count = count.saturating_sub(1));
    }
}

/// A response body that counts its request out when it has ended, failed or is dropped (the client
/// went away). Everything else about the body passes through, its length hint included.
struct Counted {
    body: Body,
    entered: Option<Entered>,
}

impl HttpBody for Counted {
    type Data = Bytes;
    type Error = axum::Error;

    fn poll_frame(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Bytes>, Self::Error>>> {
        let this = self.get_mut();
        let polled = Pin::new(&mut this.body).poll_frame(cx);
        let over = match &polled {
            Poll::Ready(None) | Poll::Ready(Some(Err(_))) => true,
            // The frame that is handed over is the last: nothing of this request is left to do.
            Poll::Ready(Some(Ok(_))) => this.body.is_end_stream(),
            Poll::Pending => false,
        };
        if over {
            this.entered = None;
        }
        polled
    }

    fn is_end_stream(&self) -> bool {
        self.body.is_end_stream()
    }

    fn size_hint(&self) -> SizeHint {
        self.body.size_hint()
    }
}

async fn count_request(
    State(in_flight): State<InFlight>,
    request: Request,
    next: Next,
) -> Response {
    // Held by this future until the response is made, then by its body: a client that goes away
    // before either drops the one that holds it.
    let entered = in_flight.enter();
    let (parts, body) = next.run(request).await.into_parts();
    Response::from_parts(
        parts,
        Body::new(Counted {
            body,
            entered: Some(entered),
        }),
    )
}

/// `router` with every request it answers, whichever route, counted in `in_flight`.
pub fn track(router: Router, in_flight: InFlight) -> Router {
    router.layer(middleware::from_fn_with_state(in_flight, count_request))
}

/// What ended a wait for a quiet node.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Waited {
    /// No request was in flight for `quiet`.
    Quiet,
    /// The deadline came first.
    Old,
}

/// Waits until no request has been in flight for `quiet`, or until `deadline`, whichever comes
/// first. A request that arrives while the node is quiet starts the quiet wait again, also when it
/// arrives in the very turn the wait ends: the quiet branch is polled first, so it looks at the
/// count once more before it answers.
pub async fn wait_for_quiet(in_flight: &InFlight, quiet: Duration, deadline: Instant) -> Waited {
    let mut count = in_flight.watch();
    loop {
        let idle = *count.borrow_and_update() == 0;
        let quiet_for = async {
            if idle {
                tokio::time::sleep(quiet).await;
            } else {
                std::future::pending::<()>().await;
            }
        };
        tokio::select! {
            biased;
            _ = quiet_for => {
                // A request that came in since the wait began, whether or not it is already
                // answered, means the node was not quiet for the whole of `quiet`: wait again.
                if count.has_changed().unwrap_or(false) || *count.borrow() != 0 {
                    continue;
                }
                return Waited::Quiet;
            }
            _ = tokio::time::sleep_until(deadline) => return Waited::Old,
            changed = count.changed() => {
                if changed.is_err() {
                    return Waited::Old;
                }
            }
        }
    }
}

/// What the flusher needs of the store: `SqliteBlockStore` is one, a test has its own.
pub trait BatchedStore: Send + Sync + 'static {
    /// Calls `opened` each time a batch opens, and now when one is open.
    fn on_batch_opened(&self, opened: Arc<dyn Fn() + Send + Sync>);
    /// How long the open batch has been open; `None` when none is.
    fn batch_age(&self) -> Option<Duration>;
    /// Deletes at most `limit` expired rows of each cache table, inside the batch.
    fn sweep_expired(&self, limit: usize);
    /// Commits the batch.
    fn flush(&self);
}

impl BatchedStore for SqliteBlockStore {
    fn on_batch_opened(&self, opened: Arc<dyn Fn() + Send + Sync>) {
        SqliteBlockStore::on_batch_opened(self, opened);
    }

    fn batch_age(&self) -> Option<Duration> {
        SqliteBlockStore::batch_age(self)
    }

    fn sweep_expired(&self, limit: usize) {
        match SqliteBlockStore::sweep_expired(self, limit) {
            Ok(gone) => tracing::debug!(phase = "cache_sweep", gone, "expired cache rows deleted"),
            Err(err) => tracing::warn!(phase = "cache_sweep", %err, "the cache sweep failed"),
        }
    }

    fn flush(&self) {
        // A commit that fails says so itself, once, with the number of blocks it lost.
        let _ = SqliteBlockStore::flush(self);
    }
}

/// When the flusher commits, and how often it sweeps.
#[derive(Debug, Clone, Copy)]
pub struct Rules {
    pub quiet: Duration,
    pub max_age: Duration,
    pub sweep_every: Duration,
    pub sweep_limit: usize,
}

impl Default for Rules {
    fn default() -> Self {
        Self {
            quiet: BATCH_QUIET,
            max_age: BATCH_MAX_AGE,
            sweep_every: SWEEP_EVERY,
            sweep_limit: SWEEP_LIMIT,
        }
    }
}

/// Commits the store's batch when `rules` say so, for as long as the task lives. It sleeps until a
/// batch opens, so an idle node has no timer running.
pub async fn run_flusher<S: BatchedStore>(store: Arc<S>, in_flight: InFlight, rules: Rules) {
    let opened = Arc::new(Notify::new());
    let wake = opened.clone();
    store.on_batch_opened(Arc::new(move || wake.notify_one()));
    let mut last_sweep: Option<Instant> = None;
    loop {
        opened.notified().await;
        // The batch that woke this may be committed already (a join did, or an earlier wake did), and a
        // younger one may stand in its place: its age is the batch's own, never the age of the wake.
        while let Some(age) = store.batch_age() {
            let left = rules.max_age.saturating_sub(age);
            if left.is_zero() {
                store.flush();
                break;
            }
            if wait_for_quiet(&in_flight, rules.quiet, Instant::now() + left).await == Waited::Quiet
            {
                if last_sweep.is_none_or(|at| at.elapsed() >= rules.sweep_every) {
                    last_sweep = Some(Instant::now());
                    store.sweep_expired(rules.sweep_limit);
                }
                store.flush();
                break;
            }
        }
    }
}

/// Starts the flusher for `store` with the store's own rules. Needs a running tokio runtime.
pub fn spawn_flusher(store: &SqliteBlockStore, in_flight: InFlight) {
    tokio::spawn(run_flusher(
        Arc::new(store.clone()),
        in_flight,
        Rules::default(),
    ));
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Mutex;
    use tokio::time::sleep;

    const QUIET: Duration = BATCH_QUIET;
    const MAX_AGE: Duration = BATCH_MAX_AGE;

    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    enum Done {
        Sweep(usize),
        Flush,
    }

    /// A store with a batch to open and commit, which notes what the flusher does to it and when.
    #[derive(Default)]
    struct Fake {
        opened_at: Mutex<Option<Instant>>,
        callback: Mutex<Option<Arc<dyn Fn() + Send + Sync>>>,
        log: Mutex<Vec<(Duration, Done)>>,
        started: Mutex<Option<Instant>>,
    }

    impl Fake {
        fn new() -> Arc<Self> {
            let fake = Arc::new(Self::default());
            *fake.started.lock().unwrap() = Some(Instant::now());
            fake
        }

        fn since_start(&self) -> Duration {
            self.started.lock().unwrap().unwrap().elapsed()
        }

        /// A write joins the batch, and opens one when none is.
        fn join(&self) {
            let mut opened_at = self.opened_at.lock().unwrap();
            if opened_at.is_none() {
                *opened_at = Some(Instant::now());
                if let Some(callback) = &*self.callback.lock().unwrap() {
                    callback();
                }
            }
        }

        /// The store commits a batch by itself, as it does at its ceiling.
        fn commit_by_itself(&self) {
            *self.opened_at.lock().unwrap() = None;
        }

        fn done(&self) -> Vec<(Duration, Done)> {
            self.log.lock().unwrap().clone()
        }
    }

    impl BatchedStore for Fake {
        fn on_batch_opened(&self, opened: Arc<dyn Fn() + Send + Sync>) {
            *self.callback.lock().unwrap() = Some(opened);
        }

        fn batch_age(&self) -> Option<Duration> {
            self.opened_at.lock().unwrap().map(|at| at.elapsed())
        }

        fn sweep_expired(&self, limit: usize) {
            self.log
                .lock()
                .unwrap()
                .push((self.since_start(), Done::Sweep(limit)));
        }

        fn flush(&self) {
            self.log
                .lock()
                .unwrap()
                .push((self.since_start(), Done::Flush));
            *self.opened_at.lock().unwrap() = None;
        }
    }

    /// The flusher with the real rules, started on `fake`, and the count its requests are held in.
    async fn running(fake: &Arc<Fake>) -> InFlight {
        let in_flight = InFlight::default();
        tokio::spawn(run_flusher(
            fake.clone(),
            in_flight.clone(),
            Rules::default(),
        ));
        // Let it reach its first wait, so that a batch opened next is heard.
        tokio::task::yield_now().await;
        in_flight
    }

    #[tokio::test(start_paused = true)]
    async fn a_request_in_flight_holds_the_commit_and_it_comes_a_quiet_wait_after_the_answer() {
        let fake = Fake::new();
        let in_flight = running(&fake).await;
        let request = in_flight.enter();
        fake.join();
        // A slow provider: ten quiet waits go by (2.5 s, inside the age) with a request inside it.
        sleep(QUIET * 10).await;
        assert!(
            fake.done().is_empty(),
            "no commit while a request is in flight"
        );
        assert!(fake.batch_age().is_some());

        let answered = fake.since_start();
        drop(request);
        sleep(QUIET - Duration::from_millis(1)).await;
        assert!(fake.done().is_empty(), "not before the quiet wait is over");
        sleep(Duration::from_millis(1)).await;
        sleep(Duration::from_millis(1)).await;
        let done = fake.done();
        assert_eq!(done.len(), 2, "a sweep and a commit: {done:?}");
        assert_eq!(
            done[1],
            (answered + QUIET, Done::Flush),
            "the commit is a quiet wait after the answer"
        );
        assert!(fake.batch_age().is_none());
    }

    #[tokio::test(start_paused = true)]
    async fn a_request_that_arrives_in_the_quiet_wait_puts_the_commit_off() {
        let fake = Fake::new();
        let in_flight = running(&fake).await;
        fake.join();
        sleep(QUIET / 2).await;
        // Arrives half way through the wait, and is answered a hundred milliseconds later.
        let request = in_flight.enter();
        sleep(Duration::from_millis(100)).await;
        drop(request);
        let answered = fake.since_start();
        assert_eq!(answered, QUIET / 2 + Duration::from_millis(100));
        sleep(QUIET * 4).await;
        let flushes: Vec<_> = fake
            .done()
            .into_iter()
            .filter(|(_, done)| *done == Done::Flush)
            .collect();
        assert_eq!(
            flushes,
            vec![(answered + QUIET, Done::Flush)],
            "the wait began again when it was answered"
        );

        // A request that arrives and is answered between two looks counts as well.
        fake.join();
        let begun = fake.since_start();
        sleep(Duration::from_millis(200)).await;
        drop(in_flight.enter());
        sleep(QUIET * 4).await;
        let flushes: Vec<_> = fake
            .done()
            .into_iter()
            .filter(|(_, done)| *done == Done::Flush)
            .collect();
        assert_eq!(flushes[1].0, begun + Duration::from_millis(200) + QUIET);
    }

    #[tokio::test(start_paused = true)]
    async fn requests_that_never_stop_commit_at_the_max_age() {
        let fake = Fake::new();
        let in_flight = running(&fake).await;
        // Always at least one request in flight: each is held for a second and the next arrives before it ends.
        let load = in_flight.clone();
        tokio::spawn(async move {
            let mut held = load.enter();
            loop {
                let next = load.enter();
                sleep(Duration::from_secs(1)).await;
                drop(std::mem::replace(&mut held, next));
            }
        });
        fake.join();
        sleep(MAX_AGE - Duration::from_millis(1)).await;
        assert!(fake.done().is_empty(), "not before the age");
        sleep(Duration::from_millis(2)).await;
        assert_eq!(
            fake.done(),
            vec![(MAX_AGE, Done::Flush)],
            "at the age, with no sweep: the node was never quiet"
        );
        assert!(fake.batch_age().is_none());
    }

    #[tokio::test(start_paused = true)]
    async fn the_age_is_the_open_batchs_own() {
        let fake = Fake::new();
        let in_flight = running(&fake).await;
        let request = in_flight.enter();
        fake.join();
        // The store commits that batch at its ceiling, and a younger one opens.
        sleep(Duration::from_secs(4)).await;
        fake.commit_by_itself();
        sleep(Duration::from_millis(500)).await;
        fake.join();
        // The first batch's age is up at 5 s: the flusher must not commit the younger one then.
        sleep(Duration::from_millis(1500)).await;
        assert!(
            fake.done().is_empty(),
            "a batch half a second old is not committed at another's age"
        );
        drop(request);
        sleep(QUIET * 2).await;
        let flushes: Vec<_> = fake
            .done()
            .into_iter()
            .filter(|(_, done)| *done == Done::Flush)
            .collect();
        assert_eq!(flushes, vec![(Duration::from_secs(6) + QUIET, Done::Flush)]);
    }

    #[tokio::test(start_paused = true)]
    async fn the_sweep_runs_before_a_quiet_commit_and_not_again_within_ten_minutes() {
        let fake = Fake::new();
        running(&fake).await;
        fake.join();
        sleep(QUIET * 2).await;
        assert_eq!(
            fake.done(),
            vec![(QUIET, Done::Sweep(SWEEP_LIMIT)), (QUIET, Done::Flush)],
            "the sweep comes just before the commit, in the same instant"
        );

        // Quiet commits within the ten minutes sweep nothing.
        for _ in 0..3 {
            sleep(Duration::from_secs(60)).await;
            fake.join();
            sleep(QUIET * 2).await;
        }
        assert_eq!(
            fake.done()
                .iter()
                .filter(|(_, done)| matches!(done, Done::Sweep(_)))
                .count(),
            1
        );
        assert_eq!(
            fake.done()
                .iter()
                .filter(|(_, done)| *done == Done::Flush)
                .count(),
            4
        );

        // Ten minutes after the sweep, the next quiet commit sweeps again.
        sleep(SWEEP_EVERY).await;
        fake.join();
        sleep(QUIET * 2).await;
        let sweeps: Vec<_> = fake
            .done()
            .into_iter()
            .filter(|(_, done)| matches!(done, Done::Sweep(_)))
            .collect();
        assert_eq!(sweeps.len(), 2);
        assert!(sweeps[1].0 - sweeps[0].0 >= SWEEP_EVERY);
        assert_eq!(fake.done().last().unwrap().1, Done::Flush);
    }

    #[tokio::test(start_paused = true)]
    async fn a_commit_at_the_max_age_sweeps_nothing_and_the_next_quiet_one_does() {
        let fake = Fake::new();
        let in_flight = running(&fake).await;
        let request = in_flight.enter();
        fake.join();
        sleep(MAX_AGE + Duration::from_millis(1)).await;
        assert_eq!(fake.done(), vec![(MAX_AGE, Done::Flush)]);
        drop(request);
        fake.join();
        sleep(QUIET * 2).await;
        assert_eq!(
            fake.done()[1].1,
            Done::Sweep(SWEEP_LIMIT),
            "the first quiet commit sweeps"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn waiting_for_quiet_says_what_ended_it() {
        let in_flight = InFlight::default();
        let began = Instant::now();
        assert_eq!(
            wait_for_quiet(&in_flight, QUIET, began + MAX_AGE).await,
            Waited::Quiet
        );
        assert_eq!(began.elapsed(), QUIET);
        let request = in_flight.enter();
        let began = Instant::now();
        assert_eq!(
            wait_for_quiet(&in_flight, QUIET, began + Duration::from_secs(1)).await,
            Waited::Old
        );
        assert_eq!(began.elapsed(), Duration::from_secs(1));
        drop(request);
        assert_eq!(in_flight.count(), 0);
    }

    /// Lets `by` pass on the paused clock and the timers that are due fire, without polling anyone.
    async fn pass(by: Duration) {
        tokio::time::advance(by).await;
        tokio::task::yield_now().await;
    }

    /// A request that arrives in the turn the quiet wait ends, before the waiter is polled again:
    /// the timer has fired and the count has moved when the one poll that follows looks at both.
    #[tokio::test(start_paused = true)]
    async fn a_request_that_arrives_in_the_turn_the_quiet_wait_ends_is_not_quiet() {
        let in_flight = InFlight::default();
        let began = Instant::now();
        let wait = wait_for_quiet(&in_flight, QUIET, began + MAX_AGE);
        tokio::pin!(wait);
        assert!(futures::poll!(wait.as_mut()).is_pending());

        pass(QUIET).await;
        let request = in_flight.enter();
        assert!(
            futures::poll!(wait.as_mut()).is_pending(),
            "the quiet time is over and a request is being answered: not quiet"
        );
        pass(QUIET * 4).await;
        assert!(
            futures::poll!(wait.as_mut()).is_pending(),
            "nor while it is being answered"
        );

        // Answered: a quiet time passes again, and only then is the node quiet.
        drop(request);
        let answered = Instant::now();
        assert!(futures::poll!(wait.as_mut()).is_pending());
        pass(QUIET - Duration::from_millis(1)).await;
        assert!(futures::poll!(wait.as_mut()).is_pending(), "not before");
        pass(Duration::from_millis(1)).await;
        assert_eq!(futures::poll!(wait.as_mut()), Poll::Ready(Waited::Quiet));
        assert_eq!(answered.elapsed(), QUIET);
        assert!(began.elapsed() < MAX_AGE);
    }

    /// The same turn, but the request has come and gone by the time the waiter is polled: the count
    /// reads none, and the quiet wait still begins again, because the node was not quiet for it.
    #[tokio::test(start_paused = true)]
    async fn a_request_answered_in_the_turn_the_quiet_wait_ends_begins_it_again() {
        let in_flight = InFlight::default();
        let wait = wait_for_quiet(&in_flight, QUIET, Instant::now() + MAX_AGE);
        tokio::pin!(wait);
        assert!(futures::poll!(wait.as_mut()).is_pending());

        pass(QUIET).await;
        drop(in_flight.enter());
        let seen = Instant::now();
        assert!(futures::poll!(wait.as_mut()).is_pending());
        pass(QUIET - Duration::from_millis(1)).await;
        assert!(futures::poll!(wait.as_mut()).is_pending());
        pass(Duration::from_millis(1)).await;
        assert_eq!(futures::poll!(wait.as_mut()), Poll::Ready(Waited::Quiet));
        assert_eq!(seen.elapsed(), QUIET);
    }

    // The count over the whole router, through a real connection.

    use crate::serve_conn::serve_connections;
    use axum::routing::get;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::{TcpListener, TcpStream};

    async fn app(release: Arc<Notify>) -> (Router, InFlight) {
        let in_flight = InFlight::default();
        let router = Router::new()
            .route("/block", get(|| async { "one write" }))
            .route(
                "/slow",
                get(move || {
                    let release = release.clone();
                    async move {
                        release.notified().await;
                        "answered late"
                    }
                }),
            )
            .route(
                "/stream",
                get(|| async {
                    // A file that is still being read: a chunk, then a wait for the next one.
                    let chunks = futures::stream::unfold(0u32, |n| async move {
                        if n > 0 {
                            tokio::time::sleep(Duration::from_secs(3600)).await;
                        }
                        Some((
                            Ok::<_, std::io::Error>(Bytes::from_static(b"a chunk;")),
                            n + 1,
                        ))
                    });
                    Body::from_stream(chunks)
                }),
            );
        (track(router, in_flight.clone()), in_flight)
    }

    async fn serve(router: Router) -> std::net::SocketAddr {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        tokio::spawn(serve_connections(listener, router));
        address
    }

    async fn send(address: std::net::SocketAddr, path: &str) -> TcpStream {
        let mut stream = TcpStream::connect(address).await.unwrap();
        stream
            .write_all(format!("GET {path} HTTP/1.1\r\nhost: localhost\r\n\r\n").as_bytes())
            .await
            .unwrap();
        stream
    }

    /// Reads until `text` has arrived.
    async fn read_until(stream: &mut TcpStream, text: &str) -> String {
        let mut got = Vec::new();
        let mut buffer = [0u8; 1024];
        while !String::from_utf8_lossy(&got).contains(text) {
            let read = tokio::time::timeout(Duration::from_secs(10), stream.read(&mut buffer))
                .await
                .expect("the answer arrives")
                .unwrap();
            assert!(
                read > 0,
                "the connection ended before {text:?}: {}",
                String::from_utf8_lossy(&got)
            );
            got.extend_from_slice(&buffer[..read]);
        }
        String::from_utf8_lossy(&got).into_owned()
    }

    async fn count_becomes(in_flight: &InFlight, wanted: usize) {
        for _ in 0..500 {
            if in_flight.count() == wanted {
                return;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        panic!("{} requests in flight, wanted {wanted}", in_flight.count());
    }

    #[tokio::test(flavor = "current_thread")]
    async fn a_request_counts_from_its_arrival_to_the_end_of_its_answer() {
        let release = Arc::new(Notify::new());
        let (router, in_flight) = app(release.clone()).await;
        let address = serve(router).await;

        let mut slow = send(address, "/slow").await;
        count_becomes(&in_flight, 1).await;
        let mut block = send(address, "/block").await;
        let answer = read_until(&mut block, "one write").await;
        assert!(answer.starts_with("HTTP/1.1 200"), "{answer}");
        count_becomes(&in_flight, 1).await;
        assert_eq!(
            in_flight.count(),
            1,
            "the block's answer is over, the slow request is still inside"
        );
        release.notify_one();
        read_until(&mut slow, "answered late").await;
        count_becomes(&in_flight, 0).await;
    }

    #[tokio::test(flavor = "current_thread")]
    async fn a_client_that_goes_away_in_the_middle_of_a_response_body_is_counted_out() {
        let (router, in_flight) = app(Arc::new(Notify::new())).await;
        let address = serve(router).await;
        let mut streaming = send(address, "/stream").await;
        read_until(&mut streaming, "a chunk;").await;
        assert_eq!(
            in_flight.count(),
            1,
            "a streamed answer that has not ended is in flight"
        );
        drop(streaming);
        count_becomes(&in_flight, 0).await;

        // So is a request still inside its handler.
        let waiting = send(address, "/slow").await;
        count_becomes(&in_flight, 1).await;
        drop(waiting);
        count_becomes(&in_flight, 0).await;
    }

    #[test]
    fn dropping_a_body_that_has_not_ended_counts_its_request_out() {
        let in_flight = InFlight::default();
        let body = Body::from_stream(futures::stream::pending::<Result<Bytes, std::io::Error>>());
        let counted = Counted {
            body,
            entered: Some(in_flight.enter()),
        };
        assert_eq!(in_flight.count(), 1);
        drop(counted);
        assert_eq!(in_flight.count(), 0);
    }

    #[tokio::test(flavor = "current_thread")]
    async fn counting_changes_nothing_a_client_can_see() {
        let release = Arc::new(Notify::new());
        let (tracked, _) = app(release.clone()).await;
        let plain = Router::new().route("/block", get(|| async { "one write" }));
        let (tracked_at, plain_at) = (serve(tracked).await, serve(plain).await);
        let mut heads = Vec::new();
        for address in [tracked_at, plain_at] {
            let mut stream = send(address, "/block").await;
            let answer = read_until(&mut stream, "one write").await;
            let mut head: Vec<_> = answer
                .lines()
                .filter(|line| !line.to_ascii_lowercase().starts_with("date:"))
                .map(str::to_string)
                .collect();
            head.sort();
            heads.push(head);
        }
        assert_eq!(
            heads[0], heads[1],
            "the same status, headers (a content-length among them) and body"
        );
        assert!(
            heads[0]
                .iter()
                .any(|line| line.eq_ignore_ascii_case("content-length: 9")),
            "{:?}",
            heads[0]
        );
    }
}
