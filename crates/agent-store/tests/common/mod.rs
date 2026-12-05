#![allow(dead_code)]

use std::path::PathBuf;

use agent_store::Store;

pub fn temp_dir() -> tempfile::TempDir {
    tempfile::Builder::new()
        .prefix("agent-store-test-")
        .tempdir()
        .unwrap()
}

/// A fresh store; the store is closed and its directory removed when the
/// returned guard drops (fields drop in order: store first).
pub struct TestDb {
    pub store: Store,
    pub path: PathBuf,
    _dir: tempfile::TempDir,
}

impl std::ops::Deref for TestDb {
    type Target = Store;
    fn deref(&self) -> &Store {
        &self.store
    }
}

pub fn setup_test_db() -> TestDb {
    let dir = temp_dir();
    let path = dir.path().join("rmuxai-test.db");
    let store = Store::open(&path).unwrap_or_else(|e| panic!("creating storage: {e:#}"));
    TestDb {
        store,
        path,
        _dir: dir,
    }
}
