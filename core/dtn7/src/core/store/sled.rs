use super::BundleStore;
use crate::core::bundlepack::{BundlePack, Constraint};
use crate::CONFIG;
use anyhow::{bail, Result};
use bp7::Bundle;
use log::{debug, error};
use std::collections::HashSet;
use std::convert::TryFrom;
use std::fmt::Debug;

#[derive(Debug, Clone)]
pub struct SledBundleStore {
    bundles: sled::Tree,
    metadata: sled::Tree,
    //bundles: HashMap<String, BundlePack>,
}

impl BundleStore for SledBundleStore {
    fn push(&mut self, bndl: &Bundle) -> Result<()> {
        // TODO: check for duplicates, update, remove etc
        let is_new = !self.metadata.contains_key(bndl.id())?;
        if self.bundles.contains_key(bndl.id())? {
            debug!("Bundle {} already in store, updating it!", bndl.id());
        } else if !is_new {
            bail!("Bundle metadata already in store!");
        }
        // The metadata makes the bundle known, so it is written last: after a crash in
        // between, the bundle is unknown and gets stored when it is offered again.
        // TODO: eliminate double clone (here and in BundlePack::from)
        self.bundles.insert(bndl.id(), bndl.clone().to_cbor())?;
        self.bundles.flush()?;
        if is_new {
            let bp = BundlePack::from(bndl);
            self.metadata.insert(bp.id(), bp.to_cbor())?;
            self.metadata.flush()?;
        }

        Ok(())
    }
    fn update_metadata(&mut self, bp: &BundlePack) -> Result<()> {
        // TODO: check for duplicates, update, remove etc
        if !self.metadata.contains_key(bp.id())? {
            bail!("Bundle not in store!");
        }
        self.metadata.insert(bp.id(), bp.to_cbor())?;
        self.metadata.flush()?;
        Ok(())
    }
    fn remove(&mut self, bid: &str) -> Result<()> {
        if let Some(mut meta) = self.get_metadata(bid) {
            meta.clear_constraints();
            meta.add_constraint(Constraint::Deleted);
            self.update_metadata(&meta)?;
        }
        let _res = self.bundles.remove(bid)?;
        if let Err(err) = self.bundles.flush() {
            error!("Could not flush database: {}", err);
        }

        Ok(())
    }
    /*fn get(&self, bpid: &str) -> Option<BundlePack> {
        self.bundles
            .get(bpid)
            .map(|b| b.unwrap().as_ref().into())
            .ok()
    }*/
    fn count(&self) -> u64 {
        self.bundles.len() as u64
    }
    fn all_ids(&self) -> Vec<String> {
        self.bundles
            .iter()
            .keys()
            .filter_map(Result::ok)
            .map(|k| std::str::from_utf8(k.as_ref()).unwrap().into())
            .collect()
    }
    fn has_item(&self, bid: &str) -> bool {
        let res = self.bundles.contains_key(bid);
        if let Ok(contains) = res {
            contains
        } else {
            error!("could not query sled database: {:?}", res.err());
            false
        }
    }
    fn is_known(&self, bid: &str) -> bool {
        // metadata is kept with a Deleted constraint after removal
        match self.metadata.contains_key(bid) {
            Ok(known) => known,
            Err(err) => {
                error!("could not query sled database: {:?}", err);
                false
            }
        }
    }
    fn filter(&self, criteria: &HashSet<Constraint>) -> Vec<String> {
        self.metadata
            .iter()
            .values()
            .filter_map(Result::ok)
            .map(|k| BundlePack::from(k.as_ref()))
            .filter(|e| {
                for c in criteria {
                    if !e.has_constraint(*c) {
                        return false;
                    }
                }
                true
            })
            .map(|k| k.id().into())
            .collect()
    }

    fn pending(&self) -> Vec<String> {
        self.metadata
            .iter()
            .values()
            .filter_map(Result::ok)
            .map(|k| BundlePack::from(k.as_ref()))
            .filter(|e| {
                !e.has_constraint(Constraint::ReassemblyPending)
                    && (e.has_constraint(Constraint::ForwardPending)
                        || e.has_constraint(Constraint::Contraindicated))
            })
            .map(|k| k.id().into())
            .collect()
    }

    fn bundles(&self) -> Vec<BundlePack> {
        self.metadata
            .iter()
            .values()
            .filter_map(Result::ok)
            .map(|k| BundlePack::from(k.as_ref()))
            .collect()
    }

    fn get_bundle(&self, bpid: &str) -> Option<bp7::Bundle> {
        self.bundles
            .get(bpid)
            .ok()
            .flatten()
            .map(|b| Bundle::try_from(b.as_ref().to_vec()).unwrap())
    }

    fn get_metadata(&self, bpid: &str) -> Option<BundlePack> {
        self.metadata
            .get(bpid)
            .ok()
            .flatten()
            .map(|b| b.as_ref().into())
    }
}

impl SledBundleStore {
    pub fn new() -> SledBundleStore {
        let mut wd = CONFIG.lock().workdir.clone();
        wd.push("store.db");
        let db = sled::open(wd).expect("open sled bundle store");
        SledBundleStore {
            bundles: db.open_tree("bundles").expect("cannot open bundles tree"),
            metadata: db.open_tree("metadata").expect("cannot open bundles tree"),
        }
    }
}

impl Default for SledBundleStore {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn open(dir: &std::path::Path) -> SledBundleStore {
        let db = sled::open(dir).unwrap();
        SledBundleStore {
            bundles: db.open_tree("bundles").unwrap(),
            metadata: db.open_tree("metadata").unwrap(),
        }
    }

    #[test]
    fn push_after_a_crash_or_a_removal() {
        let dir = tempfile::tempdir().unwrap();
        let bndl = bp7::helpers::rnd_bundle(bp7::CreationTimestamp::now());
        let id = bndl.id();
        let store = open(dir.path());
        // a crash after the first of push's two writes
        store.bundles.insert(&id, bndl.clone().to_cbor()).unwrap();
        drop(store);

        let mut store = open(dir.path());
        assert!(!store.is_known(&id) && store.get_metadata(&id).is_none());
        store.push(&bndl).unwrap();
        assert!(store.is_known(&id));
        store.update_metadata(&BundlePack::from(&bndl)).unwrap();
        drop(store);

        let mut store = open(dir.path());
        assert!(store.is_known(&id));
        assert_eq!(store.get_bundle(&id).unwrap().id(), id);

        store.remove(&id).unwrap();
        assert!(store.push(&bndl).is_err());
        assert!(store.is_known(&id) && !store.has_item(&id));
        assert!(store.get_bundle(&id).is_none());
    }
}
