//! What is asked for a block beyond the providers a lookup first named: what
//! the directories say after it, and, once all have failed, everybody.

use std::collections::HashSet;

use orivon_ipfs_routing::{merge_provider_lists, Answers, RoutingError};

use super::*;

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

/// What the directories have named since the lookup, beyond `known`, once a
/// server is among it.
async fn servers_named_since(known: &[Provider]) -> Vec<Provider> {
    if let Ok(mut heard) = NETWORK_ASK.try_with(|ask| ask.later.subscribe()) {
        loop {
            let new = untried(&heard.borrow_and_update(), known);
            if new.iter().any(|provider| !provider.http_urls.is_empty()) {
                return new;
            }
            if heard.changed().await.is_err() {
                break;
            }
        }
    }
    std::future::pending().await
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
    /// request's deadline for one. When it names only peers, what the other
    /// directories say afterwards joins the providers known for the block.
    pub(super) async fn lookup(
        &self,
        cid: &Cid,
    ) -> std::result::Result<Vec<Provider>, RoutingError> {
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
        // An answer naming a server is not listened past: reading the others
        // beside its fetch slows the fetch, and they are asked again if it
        // fails or stays silent.
        let server = found.providers.iter().any(|p| !p.http_urls.is_empty());
        if let Some(mut later) = found.later.filter(|_| !server) {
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

    /// Fetches from `providers`; should they be silent, whoever else the
    /// directories name is asked beside them. A server they name while only
    /// peers are being asked is not waited with: the network's first answer is
    /// often one peer that has gone, and a dial to it takes seconds to end.
    pub(super) async fn fetch_from_known_providers(
        &self,
        cid: &Cid,
        providers: &[Provider],
        context: Option<RetrievalRequestContext>,
    ) -> Result<(Block, RetrievalSource)> {
        let first = self.fetch_from_providers_with_source(cid, providers, context.clone());
        let Ok(until) = NETWORK_ASK.try_with(|ask| ask.lookup_by) else {
            return first.await;
        };
        let silent = async {
            // As long as a shared fetch is waited for before being made again: a
            // server that is only slow is not doubled.
            tokio::time::sleep(BLOCK_FETCH_COALESCE_HEDGE_AFTER).await;
            while self.receiving.contains(cid) {
                tokio::time::sleep(Duration::from_secs(1)).await;
            }
            let named = self.routing.directories(cid, until).await.providers;
            untried(&with_later_providers(&named), providers)
        };
        let beside = async {
            let new = tokio::select! {
                new = silent => new,
                new = servers_named_since(providers) => new,
            };
            if new.is_empty() {
                std::future::pending::<()>().await;
            }
            tracing::info!(phase = "later_providers_asked", cid = %cid, provider_count = new.len());
            self.fetch_from_providers_with_source(cid, &new, context.clone())
                .await
        };
        tokio::pin!(first, beside);
        tokio::select! {
            result = &mut first => result,
            result = &mut beside => match result {
                Ok(fetched) => Ok(fetched),
                Err(_) => first.await,
            },
        }
    }

    /// Every provider of `providers` failed with `err`: asks every directory
    /// and the network, and tries what was not tried. The directories' answers
    /// are not held back for the walk.
    pub(super) async fn fetch_after_every_provider_failed(
        &self,
        cid: &Cid,
        providers: Vec<Provider>,
        context: Option<RetrievalRequestContext>,
        err: RetrievalError,
    ) -> Result<(Block, RetrievalSource)> {
        let timeout_peer_count = bitswap_timeout_peers(&err).len();
        let connection_timeout_peer_count = bitswap_connection_timeout_peers(&err).len();
        let request_timeout = is_bitswap_request_timeout(&err);
        tracing::info!(
            phase = if timeout_peer_count > 0 || request_timeout {
                "provider_refresh_after_timeout"
            } else {
                "provider_refresh_after_failure"
            },
            cid = %cid,
            timeout_peer_count,
            connection_timeout_peer_count,
            request_timeout,
            initial_error = %err
        );
        let started = Instant::now();
        let until = NETWORK_ASK
            .try_with(|ask| ask.lookup_by)
            .unwrap_or_else(|_| started + LOOKUPS_WITHIN);
        let routing = self.routing.clone();
        let wanted = *cid;
        let mut walk = AbortOnDrop(tokio::spawn(
            async move { routing.network(&wanted, until).await }.in_current_span(),
        ));
        let mut tried = providers.clone();
        let mut heard = false;
        let mut failures = Vec::new();
        for stage in ["directories", "network"] {
            let answers = if stage == "directories" {
                self.routing.directories(cid, until).await
            } else {
                (&mut walk.0).await.unwrap_or_else(|err| Answers {
                    providers: Vec::new(),
                    cut_short: Some(err.to_string()),
                })
            };
            if answers.cut_short.is_some() {
                let _ = NETWORK_ASK.try_with(|ask| ask.cut_short.store(true, Ordering::Relaxed));
            }
            heard |= !answers.providers.is_empty();
            let known = with_later_providers(&joined(tried.clone(), answers.providers));
            let new = untried(&known, &tried);
            tracing::info!(
                phase = "untried_providers",
                cid = %cid,
                stage,
                provider_count = new.len(),
                cut_short = answers.cut_short.as_deref().unwrap_or(""),
                elapsed_ms = started.elapsed().as_millis()
            );
            if new.is_empty() {
                continue;
            }
            self.cache_providers(cid, &known)?;
            match self
                .fetch_from_providers_with_source(cid, &new, context.clone())
                .await
            {
                Ok(fetched) => return Ok(fetched),
                Err(failure) => failures.push(failure.to_string()),
            }
            tried = known;
        }
        if !failures.is_empty() {
            return Err(RetrievalError::Bitswap(format!(
                "initial provider retrieval failed ({err}); untried provider retrieval failed ({})",
                failures.join("; ")
            )));
        }
        // Nobody new: those that timed out or never connected get one more go.
        let timed_out = timeout_peer_count > 0 || request_timeout;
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
        self.fetch_from_providers_with_source(cid, &providers, context)
            .await
            .map_err(|retry| {
                RetrievalError::Bitswap(format!(
                    "initial provider retrieval failed ({err}); same-provider retry failed ({retry})"
                ))
            })
    }
}
