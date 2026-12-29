//! The node's connections to its lookup services, opened at start.
//!
//! A node that looks providers and names up through services (`auto` and `delegated` routing, online)
//! sends its first lookup to each of them over a connection it does not have yet: DNS, TCP and TLS
//! come before the request. So an online node of those modes contacts each service at every start,
//! whether or not anything is ever looked up: it resolves the service's host name, opens TCP and
//! completes the TLS handshake, which names the host, and keeps the connection for the first lookup.
//! It sends no request: no CID and no name leaves the node.
//!
//! One task for each service does this beside listening. All of it is awaited, the name lookup too
//! (`orivon_ipfs_namesys::host_lookup`), so the node serves while it runs.
//!
//! A service that cannot be reached is a line at `warn`, which a bug report carries. A lookup that
//! arrives while the handshake is under way waits for it and takes its failure; one that arrives
//! after opens its own connection.

use crate::RoutingMode;
use orivon_ipfs_routing::DEFAULT_DELEGATED_ROUTER;

/// A lookup service whose connection the node opens at start.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Service {
    /// The service's address as it was given, which a lookup also uses.
    pub(crate) url: String,
    /// Its host, with the port when it is not the one for `https`.
    pub(crate) host: String,
}

/// The services to open a connection to: one for each distinct host among `endpoints` (the lookup
/// services named by `--delegated-router`) when the node is `online` with a routing mode that asks
/// them, and none otherwise. Only an `https` address has a connection to open ahead: the client that
/// answers a lookup takes no other.
pub(crate) fn services(online: bool, mode: RoutingMode, endpoints: &[String]) -> Vec<Service> {
    if !online || !matches!(mode, RoutingMode::Auto | RoutingMode::Delegated) {
        return Vec::new();
    }
    // With none named, the lookups go to the default service.
    let default = [DEFAULT_DELEGATED_ROUTER.to_string()];
    let endpoints = if endpoints.is_empty() {
        &default[..]
    } else {
        endpoints
    };
    let mut found: Vec<(String, u16, Service)> = Vec::new();
    for endpoint in endpoints {
        let endpoint = endpoint.trim().trim_end_matches('/');
        let Ok(uri) = endpoint.parse::<http::Uri>() else {
            continue;
        };
        let (Some("https"), Some(host)) = (uri.scheme_str(), uri.host()) else {
            continue;
        };
        let host = host.to_ascii_lowercase();
        let port = uri.port_u16().unwrap_or(443);
        if found
            .iter()
            .any(|(known, known_port, _)| *known == host && *known_port == port)
        {
            continue;
        }
        let shown = if port == 443 {
            host.clone()
        } else {
            format!("{host}:{port}")
        };
        found.push((
            host,
            port,
            Service {
                url: endpoint.to_string(),
                host: shown,
            },
        ));
    }
    found.into_iter().map(|(_, _, service)| service).collect()
}

/// Spawns one task for each of `services(..)`, and returns at once: the tasks run when the caller
/// next yields, which is after the node has bound its address.
pub(crate) fn spawn(online: bool, mode: RoutingMode, endpoints: &[String]) {
    let services = services(online, mode, endpoints);
    if services.is_empty() {
        return;
    }
    // Only the build for WASI has its own client with connections to keep (`wasi_http`); the other
    // builds' client opens and keeps its connections itself.
    #[cfg(target_os = "wasi")]
    for service in services {
        tokio::spawn(open(service));
    }
    #[cfg(not(target_os = "wasi"))]
    drop(services);
}

/// How long a connection may take to open, its name lookup included, before it is given up.
#[cfg(any(target_os = "wasi", test))]
const OPEN_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(10);

/// Opens the connection of one service and says how it went.
#[cfg(any(target_os = "wasi", test))]
async fn open(service: Service) {
    let started = std::time::Instant::now();
    let result = orivon_ipfs_namesys::wasi_http::preconnect(&service.url, OPEN_TIMEOUT).await;
    report(&service, started.elapsed().as_millis() as u64, result);
}

/// The line for a connection that opened (`info`) or did not (`warn`: that is what a person's bug
/// report must show).
#[cfg(any(target_os = "wasi", test))]
fn report(
    service: &Service,
    ms: u64,
    result: Result<(), orivon_ipfs_namesys::wasi_http::WasiHttpError>,
) {
    match result {
        Ok(()) => tracing::info!(
            phase = "routing_preconnect",
            host = %service.host,
            ms,
            ok = true,
            "a connection to a lookup service is open"
        ),
        Err(err) => tracing::warn!(
            phase = "routing_preconnect",
            host = %service.host,
            ms,
            ok = false,
            error = %failure_text(&err),
            "a connection to a lookup service did not open at start: a lookup that arrives while it is opening takes its failure, and a later one opens its own"
        ),
    }
}

/// What a failure of the connection says in the line: what the failed step reports about the host the
/// node was started with (the resolver's answer, the connect error, the TLS error, which names the
/// certificate the service presented, the HTTP error). A bad address is the one failure whose text
/// is the address itself, which may carry a user or a query, so it is not repeated.
#[cfg(any(target_os = "wasi", test))]
fn failure_text(err: &orivon_ipfs_namesys::wasi_http::WasiHttpError) -> String {
    use orivon_ipfs_namesys::wasi_http::WasiHttpError;
    match err {
        WasiHttpError::InvalidUrl(_) => {
            "the service's address is not one this node can connect to".to_string()
        }
        other => other.to_string(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const MODES: [RoutingMode; 4] = [
        RoutingMode::Auto,
        RoutingMode::Delegated,
        RoutingMode::LightDht,
        RoutingMode::Offline,
    ];

    fn urls(services: &[Service]) -> Vec<&str> {
        services
            .iter()
            .map(|service| service.url.as_str())
            .collect()
    }

    fn named(endpoints: &[&str]) -> Vec<String> {
        endpoints
            .iter()
            .map(|endpoint| endpoint.to_string())
            .collect()
    }

    #[test]
    fn the_modes_that_ask_the_services_name_one_service_for_one_endpoint() {
        let endpoints = named(&["https://delegated-ipfs.dev/routing/v1"]);
        for mode in [RoutingMode::Auto, RoutingMode::Delegated] {
            let found = services(true, mode, &endpoints);
            assert_eq!(
                urls(&found),
                ["https://delegated-ipfs.dev/routing/v1"],
                "{mode:?}"
            );
            assert_eq!(found[0].host, "delegated-ipfs.dev");
        }
    }

    #[test]
    fn the_modes_that_do_not_ask_the_services_name_none() {
        let endpoints = named(&[
            "https://delegated-ipfs.dev/routing/v1",
            "https://cid.contact/routing/v1",
        ]);
        for mode in [RoutingMode::LightDht, RoutingMode::Offline] {
            assert!(services(true, mode, &endpoints).is_empty(), "{mode:?}");
        }
    }

    #[test]
    fn a_node_that_is_not_online_names_none_in_any_mode() {
        let endpoints = named(&["https://delegated-ipfs.dev/routing/v1"]);
        for mode in MODES {
            assert!(services(false, mode, &endpoints).is_empty(), "{mode:?}");
        }
    }

    #[test]
    fn two_services_on_one_host_name_it_once() {
        let endpoints = named(&[
            "https://cid.contact/routing/v1",
            "https://CID.contact/other/",
            "https://cid.contact:443/routing/v1",
        ]);

        let found = services(true, RoutingMode::Auto, &endpoints);

        assert_eq!(urls(&found), ["https://cid.contact/routing/v1"]);
    }

    #[test]
    fn two_services_on_two_hosts_name_both_in_the_order_given() {
        let endpoints = named(&[
            "https://delegated-ipfs.dev/routing/v1",
            "https://cid.contact/routing/v1",
        ]);

        let found = services(true, RoutingMode::Delegated, &endpoints);

        assert_eq!(
            urls(&found),
            [
                "https://delegated-ipfs.dev/routing/v1",
                "https://cid.contact/routing/v1"
            ]
        );
        assert_eq!(found[1].host, "cid.contact");
    }

    #[test]
    fn a_port_other_than_the_one_for_https_is_another_host_and_is_shown() {
        let endpoints = named(&[
            "https://router.example/routing/v1",
            "https://router.example:8443/routing/v1",
        ]);

        let found = services(true, RoutingMode::Auto, &endpoints);

        assert_eq!(found.len(), 2);
        assert_eq!(found[1].host, "router.example:8443");
    }

    #[test]
    fn an_address_that_is_not_https_or_not_an_address_is_left_out() {
        let endpoints = named(&[
            "http://plain.example/routing/v1",
            "not an address",
            "",
            "https://ok.example/",
        ]);

        let found = services(true, RoutingMode::Auto, &endpoints);

        assert_eq!(urls(&found), ["https://ok.example"]);
    }

    #[test]
    fn no_service_named_means_the_default_service() {
        let found = services(true, RoutingMode::Auto, &[]);

        assert_eq!(urls(&found), [DEFAULT_DELEGATED_ROUTER]);
    }

    // The tasks and the lines run natively through the same functions as on WASI.

    use orivon_ipfs_namesys::wasi_http::WasiHttpError;
    use std::sync::{Arc, Mutex};

    fn service(host: &str) -> Service {
        Service {
            url: format!("https://{host}/routing/v1"),
            host: host.to_string(),
        }
    }

    /// What a subscriber wrote.
    #[derive(Clone, Default)]
    struct Captured(Arc<Mutex<Vec<u8>>>);

    impl std::io::Write for Captured {
        fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
            self.0.lock().unwrap().extend_from_slice(bytes);
            Ok(bytes.len())
        }

        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }

    impl<'a> tracing_subscriber::fmt::MakeWriter<'a> for Captured {
        type Writer = Captured;

        fn make_writer(&'a self) -> Captured {
            self.clone()
        }
    }

    impl Captured {
        fn subscriber(&self) -> impl tracing::Subscriber + Send + Sync + 'static {
            tracing_subscriber::fmt()
                .with_writer(self.clone())
                .with_ansi(false)
                .without_time()
                .with_max_level(tracing::Level::TRACE)
                .finish()
        }

        fn text(&self) -> String {
            String::from_utf8(self.0.lock().unwrap().clone()).unwrap()
        }
    }

    /// The lines `run` writes.
    fn lines_of(run: impl FnOnce()) -> String {
        let captured = Captured::default();
        tracing::subscriber::with_default(captured.subscriber(), run);
        captured.text()
    }

    #[test]
    fn a_connection_that_opened_is_an_info_line_and_one_that_did_not_is_a_warn_line() {
        let host = service("delegated-ipfs.dev");
        let opened = lines_of(|| report(&host, 41, Ok(())));
        assert!(opened.contains(" INFO "), "{opened}");
        assert!(
            opened.contains("host=delegated-ipfs.dev") && opened.contains("ok=true"),
            "{opened}"
        );

        let refused = std::io::Error::new(std::io::ErrorKind::ConnectionRefused, "refused");
        let failed = lines_of(|| report(&host, 1500, Err(WasiHttpError::Connect(refused))));
        assert!(failed.contains(" WARN "), "{failed}");
        for field in [
            "host=delegated-ipfs.dev",
            "ms=1500",
            "ok=false",
            "tcp connect failed: refused",
        ] {
            assert!(failed.contains(field), "{field} in {failed}");
        }
        let missing = WasiHttpError::Dns {
            host: "cid.contact".into(),
            source: std::io::Error::other("no such name"),
        };
        let dns = lines_of(|| report(&service("cid.contact"), 9, Err(missing)));
        assert!(
            dns.contains(" WARN ") && dns.contains("dns lookup failed for cid.contact"),
            "{dns}"
        );
    }

    #[test]
    fn a_bad_address_is_not_repeated_in_the_line() {
        let given = "https://user:key@bad_host.example/routing/v1?token=abc";
        let line = lines_of(|| {
            report(
                &service("bad_host.example"),
                1,
                Err(WasiHttpError::InvalidUrl(given.to_string())),
            )
        });
        assert!(line.contains(" WARN "), "{line}");
        assert!(!line.contains("key@") && !line.contains("token"), "{line}");
        assert!(line.contains("not one this node can connect to"), "{line}");
    }

    #[tokio::test]
    async fn a_service_that_cannot_be_reached_is_a_warn_line_through_the_connection_code() {
        // A loopback port nothing listens on: the connection is refused at once, and nothing leaves
        // this machine.
        let port = {
            let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
            listener.local_addr().unwrap().port()
        };
        let host = format!("127.0.0.1:{port}");
        let unreachable = Service {
            url: format!("https://{host}/routing/v1"),
            host: host.clone(),
        };
        let captured = Captured::default();
        let _guard = tracing::subscriber::set_default(captured.subscriber());
        open(unreachable).await;
        let text = captured.text();
        let ours: Vec<_> = text
            .lines()
            .filter(|line| line.contains("routing_preconnect"))
            .collect();
        assert_eq!(ours.len(), 1, "{text}");
        assert!(ours[0].contains(" WARN "), "{text}");
        assert!(ours[0].contains(&format!("host={host}")), "{text}");
        assert!(ours[0].contains("ok=false"), "{text}");
    }
}
