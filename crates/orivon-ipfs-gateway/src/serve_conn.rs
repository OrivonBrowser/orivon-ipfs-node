//! The gateway's accept loop.
//!
//! It does what `axum::serve` does: HTTP/1.1 kept connections, upgrades, an accept error logged
//! and survived, a connection error ended quietly, and no shutdown of its own. The one difference
//! is how hyper writes a response (see `serve_connection`).

use axum::Router;
use hyper_util::rt::{TokioExecutor, TokioIo};
use hyper_util::server::conn::auto::Builder;
use hyper_util::service::TowerToHyperService;
use std::io;
use std::time::Duration;
use tokio::io::{AsyncRead, AsyncWrite};
use tokio::net::TcpListener;

/// How long the loop waits after an accept error that is not about one peer, such as the process
/// being out of file descriptors, so the next accept finds one freed.
const ACCEPT_ERROR_PAUSE: Duration = Duration::from_secs(1);

/// Serves `router` on `listener`, each connection on its own task. It never returns: the loop ends
/// when the task running it is dropped, as `axum::serve`'s does.
pub async fn serve_connections(listener: TcpListener, router: Router) -> io::Result<()> {
    loop {
        match listener.accept().await {
            Ok((stream, _peer)) => {
                tokio::spawn(serve_connection(stream, router.clone()));
            }
            Err(error) => pause_after_accept_error(&error).await,
        }
    }
}

async fn serve_connection<S>(stream: S, router: Router)
where
    S: AsyncRead + AsyncWrite + Unpin + Send + 'static,
{
    let mut builder = Builder::new(TokioExecutor::new());
    // Under WASI a vectored write sends its first slice only, so a response head and a body that
    // hyper queues apart leave as two writes, and the kernel holds the second small one until the
    // first is acknowledged (about 40 ms with a reader that delays its acknowledgement). Without
    // vectored writes hyper copies the head and the body into one buffer and writes it once. That
    // buffer stays with the connection at the size of the largest piece of a body it wrote, up to
    // 2 MiB, for as long as the connection lives.
    builder.http1().writev(false);
    let connection = builder
        .serve_connection_with_upgrades(TokioIo::new(stream), TowerToHyperService::new(router));
    if let Err(error) = connection.await {
        tracing::trace!("failed to serve connection: {error:#}");
    }
}

/// A peer that refused, aborted or reset before the accept finished is not a fault of the
/// listener: the next accept follows at once. Any other error is logged, then the loop waits.
async fn pause_after_accept_error(error: &io::Error) {
    if matches!(
        error.kind(),
        io::ErrorKind::ConnectionRefused
            | io::ErrorKind::ConnectionAborted
            | io::ErrorKind::ConnectionReset
    ) {
        return;
    }
    tracing::error!("accept error: {error}");
    tokio::time::sleep(ACCEPT_ERROR_PAUSE).await;
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::gated_provider::GatedProvider;
    use crate::{router, router_with_provider_config, GatewayConfig};
    use orivon_ipfs_core::{cid_from_data, CODEC_RAW};
    use orivon_ipfs_store::{BlockPartition, SqliteBlockStore};
    use std::io::{Read, Write};
    use std::time::Instant;

    const PARTITION: &str = "serve-conn-test";

    struct Answer {
        status: String,
        headers: Vec<(String, String)>,
        body: Vec<u8>,
    }

    impl Answer {
        fn header(&self, name: &str) -> Option<&str> {
            self.headers
                .iter()
                .find(|(key, _)| key == name)
                .map(|(_, value)| value.as_str())
        }
    }

    fn router_holding(blocks: &[&[u8]]) -> (Router, Vec<String>) {
        let store = SqliteBlockStore::in_memory(1024 * 1024).unwrap();
        let partition = BlockPartition::keyed(PARTITION).unwrap();
        let mut cids = Vec::new();
        for data in blocks {
            let cid = cid_from_data(CODEC_RAW, data);
            store.put_block(&cid, data).unwrap();
            store
                .scoped(partition.clone())
                .put_block(&cid, data)
                .unwrap();
            cids.push(cid.to_string());
        }
        (router(store), cids)
    }

    fn request(cid: &str) -> String {
        format!(
            "GET /ipfs/{cid}?format=raw HTTP/1.1\r\nhost: localhost\r\n\
             x-orivon-partition: {PARTITION}\r\n\r\n"
        )
    }

    /// Reads one response that carries a content-length, leaving the connection open after it.
    fn read_answer(stream: &mut std::net::TcpStream) -> Answer {
        let mut buffer = Vec::new();
        let mut byte = [0u8; 1];
        while !buffer.ends_with(b"\r\n\r\n") {
            let read = stream.read(&mut byte).expect("the answer's head arrives");
            assert_eq!(read, 1, "the connection stayed open until the head ended");
            buffer.push(byte[0]);
        }
        let head = String::from_utf8(buffer).unwrap();
        let mut lines = head.trim_end().split("\r\n");
        let status = lines.next().unwrap().to_string();
        let headers: Vec<(String, String)> = lines
            .map(|line| {
                let (name, value) = line.split_once(':').unwrap();
                (name.trim().to_ascii_lowercase(), value.trim().to_string())
            })
            .collect();
        let length: usize = headers
            .iter()
            .find(|(name, _)| name == "content-length")
            .expect("a raw block answers with a content-length")
            .1
            .parse()
            .unwrap();
        let mut body = vec![0u8; length];
        stream
            .read_exact(&mut body)
            .expect("the answer's body arrives");
        Answer {
            status,
            headers,
            body,
        }
    }

    fn connect(address: std::net::SocketAddr) -> std::net::TcpStream {
        let stream = std::net::TcpStream::connect(address).unwrap();
        stream
            .set_read_timeout(Some(Duration::from_secs(10)))
            .unwrap();
        stream
    }

    async fn ask(address: std::net::SocketAddr, cid: String) -> Answer {
        tokio::task::spawn_blocking(move || {
            let mut stream = connect(address);
            stream.write_all(request(&cid).as_bytes()).unwrap();
            read_answer(&mut stream)
        })
        .await
        .unwrap()
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_second_request_is_answered_on_the_connection_that_carried_the_first() {
        let first = b"the first block".as_slice();
        let second = b"another, longer second block".as_slice();
        let (app, cids) = router_holding(&[first, second]);
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let server = tokio::spawn(serve_connections(listener, app));

        let (one, two) = tokio::task::spawn_blocking(move || {
            let mut stream = connect(address);
            stream.write_all(request(&cids[0]).as_bytes()).unwrap();
            let one = read_answer(&mut stream);
            stream.write_all(request(&cids[1]).as_bytes()).unwrap();
            let two = read_answer(&mut stream);
            (one, two)
        })
        .await
        .unwrap();
        server.abort();

        assert_eq!(one.status, "HTTP/1.1 200 OK");
        assert_eq!(one.body, first);
        assert_ne!(one.header("connection"), Some("close"));
        assert_eq!(two.status, "HTTP/1.1 200 OK");
        assert_eq!(two.body, second);
    }

    /// A request waits for a place of the gateway; the client that sent it closes its connection
    /// meanwhile. The request is dropped there, so the place goes to the next one at once and the
    /// block the closed request asked for is never read.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_request_waiting_for_a_place_whose_client_has_gone_gives_up_its_turn() {
        let slow = b"the block that holds the only place".as_slice();
        let gone = b"the block of the client that closed".as_slice();
        let next = b"the block of the client that came last".as_slice();
        let provider = GatedProvider::new(&[slow, gone, next], &[slow]);
        let _release = provider.release_on_drop();
        let app = router_with_provider_config(provider.clone(), GatewayConfig::new(1));
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let server = tokio::spawn(serve_connections(listener, app));
        let cid_of = |data: &[u8]| cid_from_data(CODEC_RAW, data).to_string();

        let first = tokio::spawn(ask(address, cid_of(slow)));
        wait_until(|| provider.reads_of(slow) == 1).await;

        let mut leaving = connect(address);
        leaving
            .write_all(request(&cid_of(gone)).as_bytes())
            .unwrap();
        // Long enough for the request to reach the gateway and wait there, and for the server to
        // see the connection close.
        tokio::time::sleep(Duration::from_millis(300)).await;
        drop(leaving);
        tokio::time::sleep(Duration::from_millis(300)).await;

        provider.let_through(1);
        let released = Instant::now();
        let third = ask(address, cid_of(next)).await;
        let waited = released.elapsed();
        let first = first.await.unwrap();
        server.abort();

        assert_eq!(first.status, "HTTP/1.1 200 OK");
        assert_eq!(first.body, slow);
        assert_eq!(third.status, "HTTP/1.1 200 OK");
        assert_eq!(third.body, next);
        assert!(
            waited < Duration::from_secs(5),
            "the last client was served {waited:?} after the place came free"
        );
        assert_eq!(
            provider.reads_of(gone),
            0,
            "the block of a client that had closed was read"
        );
    }

    /// A stream as WASI's: it says it writes vectored, and a vectored write sends its first slice
    /// only. It records the length of every write that reaches it.
    struct FirstSliceOnly {
        inner: tokio::io::DuplexStream,
        writes: std::sync::Arc<std::sync::Mutex<Vec<usize>>>,
    }

    impl tokio::io::AsyncRead for FirstSliceOnly {
        fn poll_read(
            self: std::pin::Pin<&mut Self>,
            cx: &mut std::task::Context<'_>,
            buf: &mut tokio::io::ReadBuf<'_>,
        ) -> std::task::Poll<io::Result<()>> {
            std::pin::Pin::new(&mut self.get_mut().inner).poll_read(cx, buf)
        }
    }

    impl tokio::io::AsyncWrite for FirstSliceOnly {
        fn poll_write(
            self: std::pin::Pin<&mut Self>,
            cx: &mut std::task::Context<'_>,
            buf: &[u8],
        ) -> std::task::Poll<io::Result<usize>> {
            let this = self.get_mut();
            let written =
                std::task::ready!(std::pin::Pin::new(&mut this.inner).poll_write(cx, buf))?;
            this.writes.lock().unwrap().push(written);
            std::task::Poll::Ready(Ok(written))
        }

        fn poll_write_vectored(
            self: std::pin::Pin<&mut Self>,
            cx: &mut std::task::Context<'_>,
            bufs: &[io::IoSlice<'_>],
        ) -> std::task::Poll<io::Result<usize>> {
            let first = bufs
                .iter()
                .find(|slice| !slice.is_empty())
                .map_or(&[][..], |slice| &**slice);
            self.poll_write(cx, first)
        }

        fn is_write_vectored(&self) -> bool {
            true
        }

        fn poll_flush(
            self: std::pin::Pin<&mut Self>,
            cx: &mut std::task::Context<'_>,
        ) -> std::task::Poll<io::Result<()>> {
            std::pin::Pin::new(&mut self.get_mut().inner).poll_flush(cx)
        }

        fn poll_shutdown(
            self: std::pin::Pin<&mut Self>,
            cx: &mut std::task::Context<'_>,
        ) -> std::task::Poll<io::Result<()>> {
            std::pin::Pin::new(&mut self.get_mut().inner).poll_shutdown(cx)
        }
    }

    /// An answer's head and body reach the stream in one write: `writev(false)` is what makes it so.
    #[tokio::test]
    async fn an_answers_head_and_body_reach_a_vectored_stream_in_one_write() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let data = b"a block that is answered with its head in one write".as_slice();
        let (app, cids) = router_holding(&[data]);
        let (mut client, server) = tokio::io::duplex(64 * 1024);
        let writes = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
        let served = tokio::spawn(serve_connection(
            FirstSliceOnly {
                inner: server,
                writes: writes.clone(),
            },
            app,
        ));

        client
            .write_all(request(&cids[0]).as_bytes())
            .await
            .unwrap();
        let mut answer = Vec::new();
        let (head_end, length) = loop {
            let mut chunk = [0u8; 4096];
            let read = tokio::time::timeout(Duration::from_secs(10), client.read(&mut chunk))
                .await
                .expect("the answer arrives")
                .unwrap();
            assert!(read > 0, "the connection ended inside the answer");
            answer.extend_from_slice(&chunk[..read]);
            let Some(head_end) = answer.windows(4).position(|window| window == b"\r\n\r\n") else {
                continue;
            };
            let head = String::from_utf8_lossy(&answer[..head_end]).to_ascii_lowercase();
            let length: usize = head
                .lines()
                .find_map(|line| line.strip_prefix("content-length:"))
                .expect("a raw block answers with a content-length")
                .trim()
                .parse()
                .unwrap();
            if answer.len() >= head_end + 4 + length {
                break (head_end + 4, length);
            }
        };
        assert_eq!(&answer[head_end..], data, "the body of the answer");
        assert_eq!(length, data.len());
        let writes = writes.lock().unwrap().clone();
        served.abort();
        assert_eq!(
            writes,
            [answer.len()],
            "the head and the body left as one write; the stream took these writes"
        );
    }

    async fn wait_until(mut condition: impl FnMut() -> bool) {
        for _ in 0..1000 {
            if condition() {
                return;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        panic!("the condition never held");
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_raw_block_answers_as_axum_serve_answers_it() {
        let data = b"raw leaf bytes".as_slice();
        let (app, cids) = router_holding(&[data]);
        let ours = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let ours_address = ours.local_addr().unwrap();
        let ours_server = tokio::spawn(serve_connections(ours, app.clone()));
        let theirs = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let theirs_address = theirs.local_addr().unwrap();
        let theirs_server = tokio::spawn(async move { axum::serve(theirs, app).await.unwrap() });

        let ours = ask(ours_address, cids[0].clone()).await;
        let theirs = ask(theirs_address, cids[0].clone()).await;
        ours_server.abort();
        theirs_server.abort();

        assert_eq!(ours.status, "HTTP/1.1 200 OK");
        assert_eq!(ours.body, data);
        assert_eq!(ours.status, theirs.status);
        assert_eq!(ours.body, theirs.body);
        // The date differs by the clock; every other header matches by name and value.
        let comparable = |answer: &Answer| {
            let mut headers: Vec<_> = answer
                .headers
                .iter()
                .filter(|(name, _)| name != "date")
                .cloned()
                .collect();
            headers.sort();
            headers
        };
        assert_eq!(comparable(&ours), comparable(&theirs));
        assert_eq!(
            ours.header("content-type"),
            Some("application/vnd.ipld.raw")
        );
        assert_eq!(
            ours.header("content-length"),
            Some(data.len().to_string().as_str())
        );
    }
}
