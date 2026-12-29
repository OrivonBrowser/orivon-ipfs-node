// The roots every TLS client of the node trusts: the compiled-in list, plus
// those one optional PEM file names. Where an antivirus or a company proxy
// inspects HTTPS, every certificate chains to a root that only the operating
// system knows; whoever starts the node writes those roots into the file.
// Verification itself is the same with or without them.

use std::error::Error;
use std::io::Read;
use std::path::Path;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, OnceLock, RwLock};

use tokio_rustls::rustls::pki_types::pem::PemObject;
use tokio_rustls::rustls::pki_types::CertificateDer;
use tokio_rustls::rustls::{ClientConfig, RootCertStore};

/// The file's name, in the folder that holds the node's database.
pub const FILE_NAME: &str = "extra-roots.pem";

const MAX_FILE_BYTES: u64 = 4 * 1024 * 1024;
const MAX_CERTIFICATES: usize = 2000;
const BEGIN: &str = "-----BEGIN CERTIFICATE-----";
const END: &str = "-----END CERTIFICATE-----";

/// What the file gave: usable roots, and entries that were not one.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Loaded {
    pub used: usize,
    pub skipped: usize,
}

struct State {
    roots: Arc<Vec<CertificateDer<'static>>>,
    loaded: Loaded,
    #[cfg_attr(test, allow(dead_code))]
    config: Arc<ClientConfig>,
}

/// Which set of roots a connection was made under: another one from every `install_from` on.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Generation(u64);

#[cfg(not(test))]
static GENERATION: AtomicU64 = AtomicU64::new(0);

// In this crate's own tests a thread has a pool of kept connections of its own, so the roots one
// test installs never cost another its connections.
#[cfg(test)]
thread_local! {
    static GENERATION: AtomicU64 = const { AtomicU64::new(0) };
}

static REFUSALS: AtomicU64 = AtomicU64::new(0);

fn state() -> &'static RwLock<State> {
    static STATE: OnceLock<RwLock<State>> = OnceLock::new();
    STATE.get_or_init(|| {
        RwLock::new(State {
            roots: Arc::default(),
            loaded: Loaded::default(),
            config: client_config_with(&[]),
        })
    })
}

fn built_in() -> RootCertStore {
    let mut roots = RootCertStore::empty();
    roots.extend(webpki_roots::TLS_SERVER_ROOTS.iter().cloned());
    roots
}

fn client_config_with(extra: &[CertificateDer<'static>]) -> Arc<ClientConfig> {
    // Only the "ring" crypto provider is in this dependency graph; installing
    // it explicitly keeps a later added one from making the builder panic.
    let _ = tokio_rustls::rustls::crypto::ring::default_provider().install_default();
    let mut roots = built_in();
    for root in extra {
        // Every entry was accepted by a store when the file was read.
        let _ = roots.add(root.clone());
    }
    let mut config = ClientConfig::builder()
        .with_root_certificates(roots)
        .with_no_client_auth();
    config.alpn_protocols = vec![b"h2".to_vec(), b"http/1.1".to_vec()];
    Arc::new(config)
}

/// The usable certificates of a PEM text, and how many entries were not one.
fn parse(text: &str) -> (Vec<CertificateDer<'static>>, usize) {
    let mut store = RootCertStore::empty();
    let mut roots = Vec::new();
    let mut skipped = 0;
    for after_begin in text.split(BEGIN).skip(1).take(MAX_CERTIFICATES) {
        let usable = after_begin.find(END).and_then(|end| {
            let block = format!("{BEGIN}{}{END}\n", &after_begin[..end]);
            let certificate = CertificateDer::from_pem_slice(block.as_bytes()).ok()?;
            store.add(certificate.clone()).ok()?;
            Some(certificate)
        });
        match usable {
            Some(certificate) => roots.push(certificate),
            None => skipped += 1,
        }
    }
    (roots, skipped)
}

/// Reads the roots of `path` and trusts them from here on, in every client
/// built afterwards; a connection kept from before is not used again. A file that is absent, empty or partly unreadable is
/// never a failure: what can be read is used.
pub fn install_from(path: &Path) -> Loaded {
    let mut bytes = Vec::new();
    let read = std::fs::File::open(path)
        .and_then(|file| file.take(MAX_FILE_BYTES).read_to_end(&mut bytes));
    if let Err(err) = read {
        if err.kind() != std::io::ErrorKind::NotFound {
            tracing::warn!(error = %err, path = %path.display(), "extra roots file not readable");
        }
    }
    let (roots, skipped) = parse(&String::from_utf8_lossy(&bytes));
    let loaded = Loaded {
        used: roots.len(),
        skipped,
    };
    if skipped > 0 {
        tracing::warn!(used = loaded.used, skipped, "extra roots: entries skipped");
    } else {
        tracing::info!(used = loaded.used, "extra roots");
    }
    let config = client_config_with(&roots);
    *state()
        .write()
        .unwrap_or_else(|poisoned| poisoned.into_inner()) = State {
        roots: Arc::new(roots),
        loaded,
        config,
    };
    #[cfg(not(test))]
    GENERATION.fetch_add(1, Ordering::SeqCst);
    #[cfg(test)]
    GENERATION.with(|generation| generation.fetch_add(1, Ordering::SeqCst));
    loaded
}

/// The set of roots in force now.
pub(crate) fn in_force() -> Generation {
    #[cfg(not(test))]
    return Generation(GENERATION.load(Ordering::SeqCst));
    #[cfg(test)]
    GENERATION.with(|generation| Generation(generation.load(Ordering::SeqCst)))
}

fn read() -> std::sync::RwLockReadGuard<'static, State> {
    state()
        .read()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
}

pub fn loaded() -> Loaded {
    read().loaded
}

/// The extra roots alone, for a TLS library that keeps its own list.
pub fn certificates() -> Arc<Vec<CertificateDer<'static>>> {
    read().roots.clone()
}

#[cfg(not(test))]
pub(crate) fn client_config() -> Arc<ClientConfig> {
    read().config.clone()
}

/// The certificates this crate's own test servers present, trusted beside the roots.
#[cfg(test)]
pub(crate) static TEST_ROOTS: std::sync::Mutex<Vec<CertificateDer<'static>>> =
    std::sync::Mutex::new(Vec::new());

// Tests add certificates between calls, so the configuration is made at each one.
#[cfg(test)]
pub(crate) fn client_config() -> Arc<ClientConfig> {
    let mut roots = certificates().to_vec();
    roots.extend(
        TEST_ROOTS
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .iter()
            .cloned(),
    );
    client_config_with(&roots)
}

/// A `reqwest` client builder that trusts the extra roots too.
#[cfg(not(target_os = "wasi"))]
pub fn reqwest_builder() -> reqwest::ClientBuilder {
    certificates()
        .iter()
        .filter_map(|root| reqwest::Certificate::from_der(root).ok())
        .fold(reqwest::Client::builder(), |builder, root| {
            builder.add_root_certificate(root)
        })
}

/// Connections refused because the server's certificate was not accepted.
pub fn refusals() -> u64 {
    REFUSALS.load(Ordering::Relaxed)
}

pub(crate) fn note_refusal() {
    REFUSALS.fetch_add(1, Ordering::Relaxed);
}

/// Whether `error`, or anything under it, is a certificate that was not
/// accepted, as opposed to a server that did not answer.
pub fn is_certificate_refusal(error: &(dyn Error + 'static)) -> bool {
    if let Some(tls) = error.downcast_ref::<tokio_rustls::rustls::Error>() {
        return matches!(tls, tokio_rustls::rustls::Error::InvalidCertificate(_));
    }
    // An `io::Error` hands out its inner error's source, not the inner error.
    let inner = error
        .downcast_ref::<std::io::Error>()
        .and_then(|io| io.get_ref())
        .map(|inner| inner as &(dyn Error + 'static));
    inner
        .or_else(|| error.source())
        .is_some_and(is_certificate_refusal)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_tls::TestServer;

    #[test]
    fn an_entry_that_is_no_certificate_is_skipped_and_counted() {
        let server = TestServer::start_blocking();
        let ca = &server.ca_pem;
        let text = format!(
            "note\n{BEGIN}\nnot base64 !!\n{END}\n{ca}{BEGIN}\naGVsbG8=\n{END}\n{BEGIN}\ncut off\n{ca}{BEGIN}\n"
        );
        let (roots, skipped) = parse(&text);
        assert_eq!(roots.len(), 2);
        assert_eq!(skipped, 4);
        assert_eq!(parse(""), (Vec::new(), 0));
    }

    /// One test, because installing changes what every client of this process trusts.
    #[tokio::test]
    async fn each_client_refuses_the_test_root_without_the_file_and_accepts_it_with_it() {
        let server = TestServer::start().await;
        let url = server.url("/");
        let wait = std::time::Duration::from_secs(10);
        let directory = std::env::temp_dir().join(format!("extra-roots-{}", std::process::id()));
        std::fs::create_dir_all(&directory).unwrap();
        let file = directory.join(FILE_NAME);

        assert_eq!(install_from(&file), Loaded::default(), "no file");
        let before = refusals();
        let err = crate::wasi_http::get(&url, &[], wait, 1024)
            .await
            .unwrap_err();
        assert!(
            matches!(err, crate::wasi_http::WasiHttpError::Certificate(_)),
            "{err}"
        );
        assert!(refusals() > before);
        let err = crate::timeout_http_client(wait)
            .get(&url)
            .send()
            .await
            .unwrap_err();
        assert!(is_certificate_refusal(&err), "{err:?}");

        std::fs::write(&file, format!("{BEGIN}\nbroken\n{END}\n{}", server.ca_pem)).unwrap();
        assert_eq!(
            install_from(&file),
            Loaded {
                used: 1,
                skipped: 1
            }
        );
        let response = crate::wasi_http::get(&url, &[], wait, 1024).await.unwrap();
        assert_eq!(response.body, b"ok");
        let response = crate::timeout_http_client(wait)
            .get(&url)
            .send()
            .await
            .unwrap();
        assert_eq!(response.text().await.unwrap(), "ok");
        std::fs::remove_dir_all(&directory).unwrap();
    }

    #[tokio::test]
    async fn a_server_that_is_not_there_is_no_certificate_refusal() {
        let port = std::net::TcpListener::bind("127.0.0.1:0")
            .unwrap()
            .local_addr()
            .unwrap()
            .port();
        let url = format!("https://127.0.0.1:{port}/");
        let err = crate::wasi_http::get(&url, &[], std::time::Duration::from_secs(10), 1024)
            .await
            .unwrap_err();
        assert!(!is_certificate_refusal(&err), "{err:?}");
    }
}
