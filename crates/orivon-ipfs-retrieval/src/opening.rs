//! Which block opens a site.
//!
//! A person who opens a site waits for one block first, its root, and nothing else is asked for until it has
//! come. It may cost the network what the hundreds of blocks behind it may not.

use super::*;

#[derive(Clone, Default)]
pub(crate) struct Openings(Arc<std::sync::Mutex<HashMap<Arc<str>, Site>>>);

#[derive(Default)]
struct Site {
    opening: bool,
    last_block: Option<Instant>,
}

impl Site {
    fn is_open(&self) -> bool {
        self.last_block
            .is_some_and(|at| at.elapsed() < SITE_SESSION_IDLE_TTL)
    }
}

/// The site is being opened, for as long as this lives.
pub(crate) struct Opening {
    openings: Openings,
    key: Arc<str>,
}

impl Openings {
    fn sites(&self) -> std::sync::MutexGuard<'_, HashMap<Arc<str>, Site>> {
        self.0
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    /// Says that a block of `partition` is asked of the network. `None` when it does not open a site: one
    /// that has had a block lately is open, one block at a time opens a site, and a partition with no key
    /// is of no site.
    pub(crate) fn begin(&self, partition: &BlockPartition) -> Option<Opening> {
        let BlockPartition::Keyed(key) = partition else {
            return None;
        };
        let mut sites = self.sites();
        let site = sites.entry(key.clone()).or_default();
        if site.opening || site.is_open() {
            return None;
        }
        site.opening = true;
        Some(Opening {
            openings: self.clone(),
            key: key.clone(),
        })
    }

    /// A block of `partition` has come, from wherever.
    pub(crate) fn block_came(&self, partition: &BlockPartition) {
        let BlockPartition::Keyed(key) = partition else {
            return;
        };
        let mut sites = self.sites();
        if !sites.contains_key(key) && sites.len() >= MAX_SITE_SESSIONS {
            let oldest = sites
                .iter()
                .filter(|(_, site)| !site.opening)
                .min_by_key(|(_, site)| site.last_block)
                .map(|(key, _)| key.clone());
            if let Some(oldest) = oldest {
                sites.remove(&oldest);
            }
        }
        sites.entry(key.clone()).or_default().last_block = Some(Instant::now());
    }
}

impl Drop for Opening {
    fn drop(&mut self) {
        let mut sites = self.openings.sites();
        if let Some(site) = sites.get_mut(&self.key) {
            site.opening = false;
            if !site.is_open() {
                sites.remove(&self.key);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn site(key: &str) -> BlockPartition {
        BlockPartition::keyed(key).unwrap()
    }

    #[test]
    fn one_block_at_a_time_opens_a_site_and_none_once_a_block_has_come() {
        let openings = Openings::default();
        let first = openings.begin(&site("a"));
        assert!(first.is_some());
        assert!(openings.begin(&site("a")).is_none(), "beside the first");
        assert!(openings.begin(&site("b")).is_some(), "another site");

        drop(first);
        let second = openings.begin(&site("a"));
        assert!(second.is_some(), "the first brought nothing");

        openings.block_came(&site("a"));
        drop(second);
        assert!(openings.begin(&site("a")).is_none(), "it is open");
    }

    #[test]
    fn a_partition_without_a_key_is_no_site() {
        let openings = Openings::default();
        for partition in [BlockPartition::Shared, BlockPartition::Discard] {
            openings.block_came(&partition);
            assert!(openings.begin(&partition).is_none());
        }
    }

    #[test]
    fn a_bounded_number_of_sites_is_kept_and_none_being_opened_is_let_go() {
        let openings = Openings::default();
        let _opening = openings.begin(&site("first")).unwrap();
        for n in 0..MAX_SITE_SESSIONS * 2 {
            openings.block_came(&site(&format!("s{n}")));
        }
        assert_eq!(openings.sites().len(), MAX_SITE_SESSIONS);
        assert!(openings.begin(&site("first")).is_none());
    }
}
