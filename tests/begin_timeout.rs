//! Tests for the bounded read-write begin (`DatabaseOptions::rw_begin_timeout`)

use libmdbx::*;
use std::{
    sync::mpsc::channel,
    thread,
    time::{Duration, Instant},
};
use tempfile::tempdir;

type Database = libmdbx::Database<NoWriteMap>;

/// Normal begin/commit behavior is unaffected by the default (30s) timeout
#[test]
fn test_begin_rw_normal_operation_unaffected() {
    let dir = tempdir().unwrap();
    let db = Database::open(&dir).unwrap();

    let txn = db.begin_rw_txn().unwrap();
    let table = txn.open_table(None).unwrap();
    txn.put(&table, b"key", b"val", WriteFlags::empty())
        .unwrap();
    txn.commit().unwrap();

    let txn = db.begin_rw_txn().unwrap();
    let table = txn.open_table(None).unwrap();
    assert_eq!(txn.get(&table, b"key").unwrap(), Some(*b"val"));
    txn.commit().unwrap();
}

/// While another read-write transaction is held open past the timeout, a
/// second begin returns `Error::BeginTimeout` instead of parking forever; once
/// the held transaction is released, begins succeed again (the transaction
/// manager survives the timed-out begin)
#[test]
fn test_begin_rw_times_out_then_recovers() {
    const BEGIN_TIMEOUT: Duration = Duration::from_millis(250);

    let dir = tempdir().unwrap();
    let options = DatabaseOptions {
        rw_begin_timeout: Some(BEGIN_TIMEOUT),
        ..Default::default()
    };
    let db = Database::open_with_options(&dir, options).unwrap();

    let (held_tx, held_rx) = channel();
    let (release_tx, release_rx) = channel();
    thread::scope(|s| {
        // Hold a read-write transaction open on another thread
        let db_ref = &db;
        s.spawn(move || {
            let txn = db_ref.begin_rw_txn().unwrap();
            held_tx.send(()).unwrap();
            release_rx.recv().unwrap();
            drop(txn);
        });
        held_rx.recv().unwrap();

        // Attempt a second begin on a guarded thread so a regression fails the
        // test instead of hanging it
        let (res_tx, res_rx) = channel();
        s.spawn(move || {
            let start = Instant::now();
            let res = db_ref.begin_rw_txn().map(|_| ());
            res_tx.send((res, start.elapsed())).unwrap();
        });
        let (res, elapsed) = res_rx
            .recv_timeout(Duration::from_secs(30))
            .expect("begin_rw_txn hung: the begin timeout did not fire");
        assert!(
            matches!(res, Err(Error::BeginTimeout)),
            "expected Err(BeginTimeout), got {res:?}"
        );
        assert!(elapsed >= BEGIN_TIMEOUT);

        release_tx.send(()).unwrap();
    });

    // The manager must still serve begins after the timed-out request
    let txn = db.begin_rw_txn().unwrap();
    let table = txn.open_table(None).unwrap();
    txn.put(&table, b"key", b"val", WriteFlags::empty())
        .unwrap();
    txn.commit().unwrap();
}

/// A begin abandoned mid-flight (reply arrives after the deadline) must not
/// leak the transaction the manager created: the manager aborts it when its
/// reply send fails. Verified by hammering a zero timeout, then checking that
/// a fresh handle on the same database can still begin a write transaction
#[test]
fn test_begin_rw_timeout_leaks_nothing() {
    let dir = tempdir().unwrap();
    let options = DatabaseOptions {
        rw_begin_timeout: Some(Duration::ZERO),
        ..Default::default()
    };
    let db = Database::open_with_options(&dir, options).unwrap();

    // Each attempt either times out (usually after the manager already created
    // the transaction, exercising the orphan-abort path) or, rarely, wins the
    // race and succeeds; both are fine as long as nothing leaks
    for _ in 0..20 {
        match db.begin_rw_txn() {
            Err(Error::BeginTimeout) => {}
            Ok(txn) => drop(txn),
            Err(e) => panic!("unexpected error: {e:?}"),
        }
    }
    drop(db);

    // A leaked read-write transaction would hold the MDBX writer lock and make
    // this begin time out (loudly) instead of succeeding
    let options = DatabaseOptions {
        rw_begin_timeout: Some(Duration::from_secs(2)),
        ..Default::default()
    };
    let db = Database::open_with_options(&dir, options).unwrap();
    let txn = db
        .begin_rw_txn()
        .expect("a timed-out begin leaked a write transaction");
    let table = txn.open_table(None).unwrap();
    txn.put(&table, b"key", b"val", WriteFlags::empty())
        .unwrap();
    txn.commit().unwrap();
}
