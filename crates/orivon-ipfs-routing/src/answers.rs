//! What the answers of a provider lookup are worth to this build, and how the
//! answers of several directories are joined.

use cid::Cid;
use libp2p::{multiaddr::Protocol, Multiaddr};
use tokio::sync::mpsc;
use tracing::Instrument as _;

use super::*;

/// The transports a build's swarm dials besides plain TCP.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Transports {
    pub websocket: bool,
    pub quic: bool,
}

impl Transports {
    pub const TCP_ONLY: Self = Self {
        websocket: false,
        quic: false,
    };

    /// Neither libp2p's WebSocket nor its QUIC transport builds for WASI.
    pub const BUILD: Self = Self {
        websocket: cfg!(not(target_os = "wasi")),
        quic: cfg!(not(target_os = "wasi")),
    };

    /// Whether `addr` needs a transport this build does not have. No build's swarm speaks HTTP, or TLS
    /// with nothing said to be inside it.
    pub fn lacks(&self, addr: &Multiaddr) -> bool {
        let (mut websocket, mut quic, mut tcp, mut tls) = (false, false, false, false);
        for protocol in addr.iter() {
            match protocol {
                Protocol::Http | Protocol::Https => return true,
                Protocol::Tls => tls = true,
                Protocol::Ws(_) | Protocol::Wss(_) => websocket = true,
                Protocol::Quic | Protocol::QuicV1 => quic = true,
                Protocol::Tcp(_) => tcp = true,
                _ => {}
            }
        }
        (tls && !websocket) || (websocket && !self.websocket) || (quic && !tcp && !self.quic)
    }

    fn dials(&self, addr: &str) -> bool {
        let Ok(addr) = Multiaddr::from_str(addr) else {
            return false;
        };
        let (mut tcp, mut quic, mut dnsaddr) = (false, false, false);
        for protocol in addr.iter() {
            match protocol {
                Protocol::Tcp(_) => tcp = true,
                Protocol::Quic | Protocol::QuicV1 => quic = true,
                Protocol::Dnsaddr(_) => dnsaddr = true,
                Protocol::WebTransport
                | Protocol::WebRTC
                | Protocol::WebRTCDirect
                | Protocol::P2pWebRtcDirect
                | Protocol::Certhash(_) => return false,
                _ => {}
            }
        }
        // What a dnsaddr name stands for is only known once it is expanded.
        dnsaddr || ((tcp || quic) && !self.lacks(&addr))
    }

    /// An HTTP server, or a peer with an address this build can dial.
    pub fn usable(&self, provider: &Provider) -> bool {
        !provider.http_urls.is_empty()
            || provider
                .addrs
                .iter()
                .any(|addr| (provider.id.is_some() || addr.contains("/p2p/")) && self.dials(addr))
    }

    pub fn any_usable(&self, providers: &[Provider]) -> bool {
        providers.iter().any(|provider| self.usable(provider))
    }
}

/// The directories' answers that arrive after a lookup has returned.
pub type LaterAnswers = mpsc::UnboundedReceiver<Result<Vec<Provider>>>;

#[derive(Debug, Default)]
pub struct Lookup {
    pub providers: Vec<Provider>,
    pub later: Option<LaterAnswers>,
}

impl From<Vec<Provider>> for Lookup {
    fn from(providers: Vec<Provider>) -> Self {
        Self {
            providers,
            later: None,
        }
    }
}

/// Everything asked for said, and why something may be missing from it.
#[derive(Debug, Default)]
pub struct Answers {
    pub providers: Vec<Provider>,
    pub cut_short: Option<String>,
}

impl Answers {
    pub(super) fn cut_short(why: String) -> Self {
        Self {
            providers: Vec::new(),
            cut_short: Some(why),
        }
    }

    pub(super) fn map(mut self, change: impl FnOnce(Vec<Provider>) -> Vec<Provider>) -> Self {
        self.providers = change(self.providers);
        self
    }
}

impl From<Vec<Provider>> for Answers {
    fn from(providers: Vec<Provider>) -> Self {
        Self {
            providers,
            cut_short: None,
        }
    }
}

/// One question put to every directory, and what has been heard so far.
pub(super) struct Gathering {
    answers: LaterAnswers,
    transports: Transports,
    merged: Vec<Provider>,
    saw_empty: bool,
    unfinished: Option<RoutingError>,
    failed: Option<RoutingError>,
    merge_by: Option<tokio::time::Instant>,
}

impl Gathering {
    /// Each query runs on its own, so it is heard after a lookup has returned,
    /// for as long as the answers are listened to.
    pub(super) fn start(client: &DelegatedRoutingClient, cid: &Cid) -> Self {
        let (heard, answers) = mpsc::unbounded_channel();
        for endpoint in client.endpoints.clone() {
            let (client, heard, cid) = (client.clone(), heard.clone(), *cid);
            tokio::spawn(
                async move {
                    tokio::select! {
                        answer = client.providers_from_endpoint(&endpoint, &cid) => {
                            let _ = heard.send(answer);
                        }
                        _ = heard.closed() => {}
                    }
                }
                .in_current_span(),
            );
        }
        Self {
            answers,
            transports: client.transports,
            merged: Vec::new(),
            saw_empty: false,
            unfinished: None,
            failed: None,
            merge_by: None,
        }
    }

    fn take(&mut self, answer: Result<Vec<Provider>>) -> Result<()> {
        match answer {
            Ok(providers) if !providers.is_empty() => {
                self.merged = merge_provider_lists(std::mem::take(&mut self.merged), providers)?;
            }
            Ok(_) => self.saw_empty = true,
            Err(err) if err.unfinished() => {
                self.unfinished.get_or_insert(err);
            }
            Err(err) => {
                self.failed.get_or_insert(err);
            }
        }
        Ok(())
    }

    /// Waits for two peers, one of them an HTTP server or both ones this build
    /// can dial; or for one provider it can use and a short while for more; or
    /// else for every answer. Safe to drop: what was heard stays.
    pub(super) async fn enough(&mut self) -> Result<()> {
        loop {
            let answer = match self.merge_by {
                Some(by) => tokio::time::timeout_at(by, self.answers.recv())
                    .await
                    .unwrap_or(None),
                None => self.answers.recv().await,
            };
            let Some(answer) = answer else {
                return Ok(());
            };
            self.take(answer)?;
            let transports = self.transports;
            let usable: Vec<Provider> = self
                .merged
                .iter()
                .filter(|provider| transports.usable(provider))
                .cloned()
                .collect();
            // A server needs no dialling: with one, what else is named is enough.
            let server = usable.iter().any(|provider| !provider.http_urls.is_empty());
            let peers = if server { &self.merged } else { &usable };
            if bitswap_provider_diversity(peers) >= MIN_DELEGATED_BITSWAP_PROVIDER_DIVERSITY {
                return Ok(());
            }
            if !usable.is_empty() && self.merge_by.is_none() {
                self.merge_by =
                    Some(tokio::time::Instant::now() + LOW_DIVERSITY_DELEGATED_MERGE_TIMEOUT);
            }
        }
    }

    pub(super) fn heard(&self) -> Vec<Provider> {
        self.merged.clone()
    }

    pub(super) fn outcome(&mut self) -> Result<Vec<Provider>> {
        if !self.merged.is_empty() {
            Ok(self.heard())
        } else if let Some(err) = self.unfinished.take() {
            Err(err)
        } else if self.saw_empty {
            Ok(Vec::new())
        } else {
            Err(self.failed.take().unwrap_or_else(|| {
                RoutingError::InvalidResponse("no delegated routing endpoints configured".into())
            }))
        }
    }

    pub(super) fn lookup(self, providers: Vec<Provider>) -> Lookup {
        Lookup {
            providers,
            later: Some(self.answers),
        }
    }

    pub(super) async fn all(mut self, until: Instant) -> Answers {
        let until = tokio::time::Instant::from_std(until);
        let mut cut_short = None;
        loop {
            match tokio::time::timeout_at(until, self.answers.recv()).await {
                Ok(Some(answer)) => {
                    if let Err(err) = self.take(answer) {
                        cut_short = Some(err.to_string());
                    }
                }
                Ok(None) => break,
                Err(_) => {
                    cut_short = Some("a delegated routing service had not answered".into());
                    break;
                }
            }
        }
        Answers {
            providers: self.merged,
            cut_short: cut_short.or_else(|| self.unfinished.map(|err| err.to_string())),
        }
    }
}
