//! The addresses of a name, asked of the host the program runs on: the operating system for a
//! native build, the WASI host (Orivon, which asks DNS-over-HTTPS and then the computer's own DNS)
//! for the WebAssembly one.

use std::io;
use std::net::IpAddr;

/// Every address the host has for `host`, which may be a literal address.
pub async fn addresses(host: &str) -> io::Result<Vec<IpAddr>> {
    if let Ok(address) = host.parse() {
        return Ok(vec![address]);
    }
    ask(host).await
}

#[cfg(not(target_os = "wasi"))]
async fn ask(host: &str) -> io::Result<Vec<IpAddr>> {
    Ok(tokio::net::lookup_host((host, 0))
        .await?
        .map(|address| address.ip())
        .collect())
}

/// `tokio::net::lookup_host` runs on a WASI build's only thread until the host has answered, so
/// every connection stands still behind one slow name. The host answers `would-block` in the
/// meantime, and this asks it again at a pace that leaves the thread to the rest.
#[cfg(target_os = "wasi")]
async fn ask(host: &str) -> io::Result<Vec<IpAddr>> {
    use wasip2::sockets::instance_network::instance_network;
    use wasip2::sockets::ip_name_lookup::{resolve_addresses, IpAddress};
    use wasip2::sockets::network::ErrorCode;

    /// Short beside any lookup, long enough that waiting costs nothing.
    const ASK_AGAIN: std::time::Duration = std::time::Duration::from_millis(10);

    let failed = |code: ErrorCode| io::Error::other(format!("{host}: {}", code.name()));
    let answers = resolve_addresses(&instance_network(), host).map_err(failed)?;
    let mut found = Vec::new();
    loop {
        match answers.resolve_next_address() {
            Ok(Some(IpAddress::Ipv4(ip))) => found.push(IpAddr::from(<[u8; 4]>::from(ip))),
            Ok(Some(IpAddress::Ipv6(ip))) => found.push(IpAddr::from(<[u16; 8]>::from(ip))),
            Ok(None) => return Ok(found),
            Err(ErrorCode::WouldBlock) => tokio::time::sleep(ASK_AGAIN).await,
            Err(code) => return Err(failed(code)),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn a_literal_address_is_its_own_answer() {
        for literal in ["192.0.2.7", "2001:db8::7"] {
            assert_eq!(
                addresses(literal).await.unwrap(),
                [literal.parse::<IpAddr>().unwrap()]
            );
        }
    }

    #[tokio::test]
    async fn a_name_has_the_addresses_the_host_gives() {
        let found = addresses("localhost").await.unwrap();
        assert!(
            !found.is_empty() && found.iter().all(IpAddr::is_loopback),
            "{found:?}"
        );
    }
}
