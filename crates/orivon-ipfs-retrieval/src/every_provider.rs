//! What is asked for a block beyond the providers a lookup first named: what
//! the directories say after it, and, once all have failed, everybody.

use std::collections::HashSet;

use orivon_ipfs_routing::{merge_provider_lists, Answers, RoutingError};

use super::*;

/// How long nothing may come from the peers being asked before one named later is asked beside them.
/// Longer than the 16 KiB take after which a peer is heard again, on a line of half a megabit.
const PEERS_QUIET: Duration = Duration::from_millis(250);

/// How long nothing may come from the first providers of the block that opens a site before others are
/// asked beside them: the network, and the peers that were waiting for a server. Measured on a home
/// line, the first brought it within 0.8 s for 12 sites of 14, and a walk takes one to ten seconds.
const LATE_FOR_A_SITE: Duration = Duration::from_secs(1);

/// The same where the lookup took `lookup`: on a line slow enough for that, a tunnel, nobody is late after
/// a second, and a walk there takes the line from the block.
fn late_for_a_site(lookup: Option<Duration>) -> Duration {
    LATE_FOR_A_SITE.max(lookup.unwrap_or_default() * 2)
}

/// `providers` with those the directories of this ask have named since.
pub(super) fn with_later_providers(providers: &[Provider]) -> Vec<Provider> {
    let later = NETWORK_ASK
        .try_with(|ask| ask.later.borrow().clone())
        .unwrap_or_default();
    joined(providers.to_vec(), later)
}

fn joined(known: Vec<Provider>, more: Vec<Provider>) -> Vec<Provider> {
    merge_provider_lists(known.clone(), more).unwrap_or(known)
}

/// The part of `providers` this build can dial and `tried` did not name.
fn untried(providers: &[Provider], tried: &[Provider]) -> Vec<Provider> {
    let urls: HashSet<&Url> = tried.iter().flat_map(|p| &p.http_urls).collect();
    let addrs: HashSet<(&Option<String>, &String)> = tried
        .iter()
        .flat_map(|p| p.addrs.iter().map(move |addr| (&p.id, addr)))
        .collect();
    providers
        .iter()
        .filter_map(|provider| {
            let new = provider
                .addrs
                .iter()
                .filter(|addr| !addrs.contains(&(&provider.id, *addr)))
                .cloned()
                .collect();
            let mut new = Provider::from_parts(provider.id.clone(), new).ok()?;
            new.http_urls.retain(|url| !urls.contains(url));
            Transports::BUILD.usable(&new).then_some(new)
        })
        .collect()
}

fn peer_ids(providers: &[Provider]) -> Vec<PeerId> {
    providers
        .iter()
        .filter_map(|provider| provider.id.as_deref().and_then(parse_peer_id))
        .collect()
}

/// `providers` as the servers among them, and as the peers this build can dial.
fn servers_and_peers(providers: &[Provider]) -> (Vec<Provider>, Vec<Provider>) {
    let servers = providers.iter().map(|provider| Provider {
        addrs: Vec::new(),
        ..provider.clone()
    });
    let peers = providers.iter().map(|provider| Provider {
        http_urls: Vec::new(),
        ..provider.clone()
    });
    let usable = |provider: &Provider| Transports::BUILD.usable(provider);
    (
        servers.filter(usable).collect(),
        peers.filter(usable).collect(),
    )
}

/// `providers` without the peers `asked`: another address of a peer that is being asked is of use once
/// those it was first named at have failed.
fn strangers(providers: Vec<Provider>, asked: &[PeerId]) -> Vec<Provider> {
    let serves_http = |addr: &String| addr.split('/').any(|part| matches!(part, "http" | "https"));
    providers
        .into_iter()
        .filter_map(|mut provider| {
            let peer = provider.id.as_deref().and_then(parse_peer_id);
            if peer.is_some_and(|peer| asked.contains(&peer)) {
                provider.addrs.retain(serves_http);
            }
            Transports::BUILD.usable(&provider).then_some(provider)
        })
        .collect()
}

/// Who was named while others were being asked.
enum Named {
    /// By a directory whose answer came after the lookup had returned. The ask holds it.
    Later,
    /// By everybody of one `stage`, asked again.
    Again {
        stage: &'static str,
        answers: Answers,
    },
}

tokio::task_local! {
    /// Set while providers are asked beside others for the same block, who are asked with the peers of the
    /// session.
    static BESIDE_OTHERS: ();
}

pub(super) fn asking_beside_others() -> bool {
    BESIDE_OTHERS.try_with(|()| ()).is_ok()
}

/// Ends the task it holds when it goes.
pub(super) struct AbortOnDrop<T>(tokio::task::JoinHandle<T>);

impl<T> Drop for AbortOnDrop<T> {
    fn drop(&mut self) {
        self.0.abort();
    }
}

impl HttpRetriever {
    /// The routing's answer for `cid`, or a lookup left unfinished at the
    /// request's deadline for one. When it names only peers, or the block opens
    /// a site, what the other directories say afterwards joins the providers
    /// known for the block.
    pub(super) async fn lookup(
        &self,
        cid: &Cid,
    ) -> std::result::Result<Vec<Provider>, RoutingError> {
        let started = Instant::now();
        let lookup = self.routing.lookup(cid);
        let Ok(ask) = NETWORK_ASK.try_with(Arc::clone) else {
            return Ok(lookup.await?.providers);
        };
        let found = timeout(
            ask.lookup_by.saturating_duration_since(Instant::now()),
            lookup,
        )
        .await
        .unwrap_or(Err(RoutingError::WalkUnfinished))?;
        let _ = ask.lookup_took.set(started.elapsed());
        // For the many blocks of an open site, an answer naming a server is not
        // listened past: reading the others beside its fetch slows the fetch,
        // and they are asked again if it fails or stays silent.
        let server = found.providers.iter().any(|p| !p.http_urls.is_empty());
        if let Some(mut later) = found.later.filter(|_| ask.opening || !server) {
            let (retriever, cid) = (self.clone(), *cid);
            let heard = ask.later.clone();
            let listening = tokio::spawn(
                async move {
                    while let Some(answer) = later.recv().await {
                        let Ok(more) = answer else { continue };
                        if let Ok(Some(known)) = retriever.cached_providers(&cid) {
                            let _ = retriever.cache_providers(&cid, &joined(known, more.clone()));
                        }
                        heard.send_modify(|all| *all = joined(std::mem::take(all), more));
                    }
                }
                .in_current_span(),
            );
            *ask.listening
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner()) = Some(AbortOnDrop(listening));
        }
        Ok(found.providers)
    }

    /// Fetches from `providers`, and beside them from whoever is named meanwhile, as they are named: by a
    /// directory whose answer comes after the lookup's, by every directory asked again and by the
    /// network, which are asked once `providers` have all failed or are late.
    pub(super) async fn fetch_from_known_providers(
        &self,
        cid: &Cid,
        providers: &[Provider],
        context: Option<RetrievalRequestContext>,
    ) -> Result<(Block, RetrievalSource)> {
        let Ok(ask) = NETWORK_ASK.try_with(Arc::clone) else {
            return self
                .fetch_from_providers_with_source(cid, providers, context)
                .await;
        };
        let started = Instant::now();
        let (has_failed, first_failed) = tokio::sync::watch::channel(false);
        let mut known = providers.to_vec();
        let mut asked = providers.to_vec();
        // The peers named with a server wait for it, but for a moment where the block opens a site.
        let served = provider_http_url_count(providers) > 0;
        let mut peers = if served && !ask.opening {
            Vec::new()
        } else {
            peer_ids(providers)
        };
        let mut attempts = FuturesUnordered::new();
        attempts.push(self.attempt(cid, asked.clone(), context.clone(), true));
        let mut names = FuturesUnordered::new();
        names.push(
            self.named_since(cid, ask.clone(), asked.clone(), peers.clone())
                .boxed(),
        );
        names.push(
            self.named_by_directories_again(cid, ask.lookup_by, first_failed.clone())
                .boxed(),
        );
        names.push(
            self.named_by_the_network(cid, &ask, peers.clone(), first_failed)
                .boxed(),
        );
        let mut stages_left = 2;
        let mut heard = false;
        let mut first_failure = None;
        let mut failures = Vec::new();
        while !attempts.is_empty() || stages_left > 0 {
            let mut answered = None;
            let mut listen_on = false;
            tokio::select! {
                biased;
                Some((first, result)) = attempts.next() => match result {
                    Ok(fetched) => return Ok(fetched),
                    // This node's own failure is the same for every provider.
                    Err(err) if err.kind() == FetchFailureKind::Final => return Err(err),
                    Err(err) if first => {
                        if everybody_is_asked_after(cid, &err, providers) {
                            has_failed.send_replace(true);
                        } else {
                            stages_left = 0;
                        }
                        first_failure = Some(err);
                    }
                    Err(err) => failures.push(err.to_string()),
                },
                Some(named) = names.next() => match named {
                    Named::Later => listen_on = true,
                    Named::Again { stage, answers } => {
                        stages_left -= 1;
                        if answers.cut_short.is_some() {
                            ask.cut_short.store(true, Ordering::Relaxed);
                        }
                        heard |= !answers.providers.is_empty();
                        known = joined(known, answers.providers);
                        answered = Some((stage, answers.cut_short.unwrap_or_default()));
                    }
                },
            }
            let mut new = untried(&with_later_providers(&known), &asked);
            if first_failure.is_none() {
                new = strangers(new, &peers);
            }
            if let Some((stage, cut_short)) = answered {
                tracing::info!(
                    phase = "untried_providers",
                    cid = %cid,
                    stage,
                    provider_count = new.len(),
                    cut_short,
                    elapsed_ms = started.elapsed().as_millis()
                );
            }
            if !new.is_empty() {
                tracing::info!(phase = "later_providers_asked", cid = %cid, provider_count = new.len());
                asked = joined(asked, new.clone());
                peers.extend(peer_ids(&new));
                self.cache_providers(cid, &asked)?;
                attempts.push(self.attempt(cid, new, context.clone(), false));
            }
            if listen_on {
                names.push(
                    self.named_since(cid, ask.clone(), asked.clone(), peers.clone())
                        .boxed(),
                );
            }
        }
        let Some(err) = first_failure else {
            return Err(RetrievalError::NoHttpProviders);
        };
        if !*has_failed.borrow() {
            return Err(err);
        }
        if !failures.is_empty() {
            return Err(RetrievalError::Bitswap(format!(
                "initial provider retrieval failed ({err}); untried provider retrieval failed ({})",
                failures.join("; ")
            )));
        }
        self.once_more(cid, providers, context, err, heard).await
    }

    /// One attempt at `providers`, and whether it is the `first` for its block.
    fn attempt<'a>(
        &'a self,
        cid: &'a Cid,
        providers: Vec<Provider>,
        context: Option<RetrievalRequestContext>,
        first: bool,
    ) -> BoxFuture<'a, (bool, Result<(Block, RetrievalSource)>)> {
        if first {
            self.first_attempt(cid, providers, context)
                .map(|result| (true, result))
                .boxed()
        } else {
            let fetch = async move {
                self.fetch_from_providers_with_source(cid, &providers, context)
                    .await
            };
            BESIDE_OTHERS
                .scope((), fetch)
                .map(|result| (false, result))
                .boxed()
        }
    }

    /// The servers among `providers` are asked before the peers. For the block that opens a site the peers
    /// wait for no more than a server's answer: once nothing comes, they are asked beside it.
    async fn first_attempt(
        &self,
        cid: &Cid,
        providers: Vec<Provider>,
        context: Option<RetrievalRequestContext>,
    ) -> Result<(Block, RetrievalSource)> {
        let (opening, lookup_took) = NETWORK_ASK
            .try_with(|ask| (ask.opening, ask.lookup_took.get().copied()))
            .unwrap_or_default();
        let (servers, peers) = servers_and_peers(&providers);
        if !opening || servers.is_empty() || peers.is_empty() {
            return self
                .fetch_from_providers_with_source(cid, &providers, context)
                .await;
        }
        // The peers of the session are asked with the peers, not between the two.
        let from_servers = BESIDE_OTHERS.scope(
            (),
            self.fetch_from_providers_with_source(cid, &servers, context.clone()),
        );
        let from_peers = self.fetch_from_providers_with_source(cid, &peers, context);
        tokio::pin!(from_servers, from_peers);
        tokio::select! {
            biased;
            result = &mut from_servers => return match result {
                Err(err) if err.kind() != FetchFailureKind::Final => from_peers.await,
                done => done,
            },
            () = self.nothing_comes_from(cid, &[], late_for_a_site(lookup_took)) => {
                tracing::info!(phase = "peers_asked_beside_late_servers", cid = %cid);
            }
        }
        tokio::select! {
            biased;
            result = &mut from_servers => match result {
                Err(err) if err.kind() != FetchFailureKind::Final => from_peers.await,
                done => done,
            },
            result = &mut from_peers => match result {
                Err(err) if err.kind() != FetchFailureKind::Final => match from_servers.await {
                    Err(last) if last.kind() != FetchFailureKind::Final => Err(err),
                    done => done,
                },
                done => done,
            },
        }
    }

    /// Resolves once `asked` have sent nothing for `silence`.
    async fn nothing_comes_from(&self, cid: &Cid, asked: &[PeerId], silence: Duration) {
        loop {
            self.messages
                .quiet(asked, silence, BITSWAP_SENDING_PEER_TIMEOUT)
                .await;
            if !self.receiving.is_moving(cid) {
                return;
            }
        }
    }

    /// Resolves when the directories have named somebody since the lookup, beyond `asked`: for a server at
    /// once, for a peer once nothing comes from the `peers` being asked, since it would send what is on its
    /// way again.
    async fn named_since(
        &self,
        cid: &Cid,
        ask: Arc<NetworkAsk>,
        asked: Vec<Provider>,
        peers: Vec<PeerId>,
    ) -> Named {
        let mut heard = ask.later.subscribe();
        loop {
            let new = strangers(untried(&heard.borrow_and_update(), &asked), &peers);
            let server = new.iter().any(|provider| !provider.http_urls.is_empty());
            let their_turn = async {
                if new.is_empty() {
                    std::future::pending().await
                } else if !server {
                    self.nothing_comes_from(cid, &peers, PEERS_QUIET).await
                }
            };
            tokio::select! {
                biased;
                () = their_turn => return Named::Later,
                Ok(()) = heard.changed() => {}
            }
        }
    }

    /// What every directory answers when asked again: once the first providers have failed, or have
    /// been silent for as long as a shared fetch is waited for before being made again. A server that
    /// is only slow is not doubled.
    async fn named_by_directories_again(
        &self,
        cid: &Cid,
        until: Instant,
        mut first_failed: tokio::sync::watch::Receiver<bool>,
    ) -> Named {
        let silent = async {
            tokio::time::sleep(BLOCK_FETCH_COALESCE_HEDGE_AFTER).await;
            while self.receiving.is_moving(cid) {
                tokio::time::sleep(Duration::from_secs(1)).await;
            }
        };
        tokio::select! {
            () = silent => {}
            _ = first_failed.wait_for(|failed| *failed) => {}
        }
        Named::Again {
            stage: "directories",
            answers: self.routing.directories(cid, until).await,
        }
    }

    /// Whom the network itself names, asked once the first providers have failed; or once nothing comes
    /// from them, for the block that opens a site. A walk for each of its other blocks would take the
    /// line from the blocks.
    async fn named_by_the_network(
        &self,
        cid: &Cid,
        ask: &NetworkAsk,
        first: Vec<PeerId>,
        mut first_failed: tokio::sync::watch::Receiver<bool>,
    ) -> Named {
        let late = async {
            if !ask.opening {
                std::future::pending().await
            }
            let late = late_for_a_site(ask.lookup_took.get().copied());
            self.nothing_comes_from(cid, &first, late).await
        };
        tokio::select! {
            () = late => tracing::info!(phase = "network_asked_beside_late_providers", cid = %cid),
            _ = first_failed.wait_for(|failed| *failed) => {}
        }
        Named::Again {
            stage: "network",
            answers: self.routing.network(cid, ask.lookup_by).await,
        }
    }

    /// Everybody was asked and named nobody new: the first `providers` get one more go if they timed out
    /// or never connected, and somebody still names them.
    async fn once_more(
        &self,
        cid: &Cid,
        providers: &[Provider],
        context: Option<RetrievalRequestContext>,
        err: RetrievalError,
        heard: bool,
    ) -> Result<(Block, RetrievalSource)> {
        let request_timeout = is_bitswap_request_timeout(&err);
        let timed_out = !bitswap_timeout_peers(&err).is_empty() || request_timeout;
        if !heard || !(timed_out || is_bitswap_connection_ready_failure(&err)) {
            return Err(err);
        }
        tracing::info!(
            phase = if request_timeout {
                "provider_retry_after_request_timeout"
            } else if timed_out {
                "provider_retry_after_timeout"
            } else {
                "provider_retry_after_connection_timeout"
            },
            cid = %cid,
            provider_count = providers.len(),
            initial_error = %err
        );
        self.fetch_from_providers_with_source(cid, providers, context)
            .await
            .map_err(|retry| failure_after_retry(&err, retry, "same-provider retry"))
    }
}

/// Whether every directory and the network are asked once `providers` have failed with `err`.
fn everybody_is_asked_after(cid: &Cid, err: &RetrievalError, providers: &[Provider]) -> bool {
    if providers.is_empty() && is_no_provider_error(err) {
        tracing::info!(
            phase = "provider_refresh_skipped_empty_provider_set",
            cid = %cid,
            error = %err
        );
        return false;
    }
    // An ask made again after an outage pause does not repeat the lookup.
    if asking_resting_servers() || !should_refresh_providers_after_failure(err) {
        return false;
    }
    let timeout_peer_count = bitswap_timeout_peers(err).len();
    let request_timeout = is_bitswap_request_timeout(err);
    tracing::info!(
        phase = if timeout_peer_count > 0 || request_timeout {
            "provider_refresh_after_timeout"
        } else {
            "provider_refresh_after_failure"
        },
        cid = %cid,
        timeout_peer_count,
        connection_timeout_peer_count = bitswap_connection_timeout_peers(err).len(),
        request_timeout,
        initial_error = %err
    );
    true
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn who_is_late_is_judged_by_the_line() {
        let ms = Duration::from_millis;
        assert_eq!(late_for_a_site(None), ms(1000));
        assert_eq!(late_for_a_site(Some(ms(300))), ms(1000));
        assert_eq!(late_for_a_site(Some(ms(3000))), ms(6000));
    }
}
