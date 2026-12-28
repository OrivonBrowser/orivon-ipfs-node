//! A block provider for tests whose reads of some blocks wait, on the thread that asked, until the
//! test lets them go: a request is then inside the provider for as long as the test says. Its reads
//! run on a multi-threaded runtime.

use cid::Cid;
use orivon_ipfs_core::{cid_from_data, Block, BlockProvider, CoreError, Result, CODEC_RAW};
use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Condvar, Mutex};

pub(crate) struct GatedProvider {
    blocks: HashMap<Cid, Vec<u8>>,
    gated: HashSet<Cid>,
    /// Every read that started, in order.
    reads: Mutex<Vec<Cid>>,
    /// How many waiting reads may still end.
    open: Mutex<usize>,
    gate: Condvar,
}

impl GatedProvider {
    /// Holds every block of `blocks` as a raw block; a read of one of `gated` (which `blocks`
    /// holds too) waits for `let_through`, a read of any other answers at once.
    pub(crate) fn new(blocks: &[&[u8]], gated: &[&[u8]]) -> Arc<Self> {
        let cid_of = |data: &[u8]| cid_from_data(CODEC_RAW, data);
        Arc::new(Self {
            blocks: blocks
                .iter()
                .map(|data| (cid_of(data), data.to_vec()))
                .collect(),
            gated: gated.iter().map(|data| cid_of(data)).collect(),
            reads: Mutex::new(Vec::new()),
            open: Mutex::new(0),
            gate: Condvar::new(),
        })
    }

    /// Lets this many waiting reads end, those that wait now or any that come to.
    pub(crate) fn let_through(&self, reads: usize) {
        *self.open.lock().unwrap() += reads;
        self.gate.notify_all();
    }

    /// Lets every read through once the guard is dropped, so a test that fails with reads waiting
    /// does not leave their threads waiting for the runtime to end.
    pub(crate) fn release_on_drop(self: &Arc<Self>) -> ReleaseOnDrop {
        ReleaseOnDrop(self.clone())
    }

    /// How many reads of `data`'s block started.
    pub(crate) fn reads_of(&self, data: &[u8]) -> usize {
        let cid = cid_from_data(CODEC_RAW, data);
        self.reads
            .lock()
            .unwrap()
            .iter()
            .filter(|read| **read == cid)
            .count()
    }
}

pub(crate) struct ReleaseOnDrop(Arc<GatedProvider>);

impl Drop for ReleaseOnDrop {
    fn drop(&mut self) {
        self.0.let_through(usize::MAX / 2);
    }
}

impl BlockProvider for GatedProvider {
    fn get_block(&self, cid: &Cid) -> Result<Option<Block>> {
        let Some(data) = self.blocks.get(cid) else {
            return Err(CoreError::Storage("unexpected cid".into()));
        };
        self.reads.lock().unwrap().push(*cid);
        if self.gated.contains(cid) {
            // The read waits on the thread of a request. `block_in_place` hands the runtime's work
            // of that thread (its timers and sockets too) to another one meanwhile; a worker
            // blocked outright holds it up, and a test that waits on a timer waits for the gate.
            tokio::task::block_in_place(|| {
                let mut open = self.open.lock().unwrap();
                while *open == 0 {
                    open = self.gate.wait(open).unwrap();
                }
                *open -= 1;
            });
        }
        Ok(Some(Block::unchecked(*cid, data.clone())))
    }

    fn as_any(&self) -> &dyn std::any::Any {
        self
    }
}
