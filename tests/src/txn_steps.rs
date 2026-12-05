// Copyright 2015-2026 Aerospike, Inc.
//
// Portions may be licensed to Aerospike, Inc. under one or more contributor
// license agreements.
//
// Licensed under the Apache License, Version 2.0 (the "License"); you may not
// use this file except in compliance with the License. You may obtain a copy of
// the License at http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS, WITHOUT
// WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied. See the
// License for the specific language governing permissions and limitations under
// the License.

//! The steps of a transaction, against nodes that answer each step the way
//! a test scripted.
//!
//! The fake nodes are the ones of `retry_steps`. A fake tells the steps of a
//! transaction apart by their headers (the write that registers a key, the
//! verify of a read, the mark, the roll of a write, the close), keeps the
//! order they came in, and answers each with a result code, with a record
//! version, or not at all. No Aerospike server is needed, and no
//! strong-consistency namespace.

use std::sync::Arc;

use aerospike::operations;
use aerospike::{
    as_bin, as_key, AbortStatus, BatchPolicy, Bins, Client, ClientPolicy, CommitErrorType,
    CommitStatus, Error, ErrorKind, Key, ReadPolicy, RecordExistsAction, Txn, TxnRollPolicy,
    TxnState, TxnVerifyPolicy, WritePolicy,
};

use super::retry_steps::{budget, client, client_policy, client_with, put, split, Act, Fake, DEVICE_OVERLOAD};

const KEY_NOT_FOUND: u8 = 2;
const KEY_EXISTS: u8 = 5;
const FILTERED_OUT: u8 = 27;

/// A transaction and the policies that carry it.
fn begin() -> (Arc<Txn>, ReadPolicy, WritePolicy) {
    let txn = Arc::new(Txn::new());
    let mut read = ReadPolicy::default();
    read.base_policy.txn = Some(txn.clone());
    let mut write = budget(0, 0, 0, 0);
    write.base_policy.txn = Some(txn.clone());
    (txn, read, write)
}

fn key(id: i64) -> Key {
    as_key!("test", "txn", id)
}

/// A policy for the verify and one for the roll, with no retry.
fn once() -> (TxnVerifyPolicy, TxnRollPolicy) {
    let mut batch = BatchPolicy::default();
    batch.base_policy.max_retries = 0;
    batch.base_policy.total_timeout = 1000;
    batch.base_policy.socket_timeout = 300;
    (TxnVerifyPolicy { batch_policy: batch.clone() }, TxnRollPolicy { batch_policy: batch })
}

async fn commit(client: &Client, txn: &Arc<Txn>) -> Result<CommitStatus, Error> {
    let (verify, roll) = once();
    client.commit_with_policies(&verify, &roll, txn).await
}

async fn abort(client: &Client, txn: &Arc<Txn>) -> Result<AbortStatus, Error> {
    client.abort_with_policy(&once().1, txn).await
}

/// The step a commit failed at, and the rows of its roll.
fn commit_error(error: &Error) -> (CommitErrorType, Vec<bool>) {
    match error.kind() {
        ErrorKind::Commit { error_type, roll_records, .. } => {
            (error_type.clone(), roll_records.iter().map(aerospike::BatchRecord::in_doubt).collect())
        }
        other => panic!("not the error of a commit: {other:?}"),
    }
}

/// One write in a transaction: the key is registered, the deadline comes
/// back, the write is answered.
async fn one_write(client: &Client, node: &Fake) -> Arc<Txn> {
    let (txn, _, write) = begin();
    node.next(&[Act::Deadline, Act::Code(0)]);
    client.put(&write, &key(1), &[as_bin!("a", 1)]).await.expect("the write is answered");
    node.forget();
    txn
}

// ---------------------------------------------------------------------------
// The steps and their order
// ---------------------------------------------------------------------------

/// A commit verifies what was read, marks the transaction, rolls its writes
/// forward and closes it, in that order; an abort rolls them back and closes
/// it. A transaction that wrote nothing has no mark, no roll and no close.
#[aerospike_macro::test]
async fn a_commit_and_an_abort_send_their_steps_in_order() {
    let node = Fake::start("A1", Act::Code(0)).await;
    let client = client(&[&node]).await;

    let (txn, read, write) = begin();
    node.next(&[Act::Versioned(0, 7), Act::Deadline, Act::Code(0)]);
    client.get(&read, &key(2), Bins::None).await.expect("the read is answered");
    client.put(&write, &key(1), &[as_bin!("a", 1)]).await.expect("the write is answered");
    assert_eq!(node.kinds(), ["read", "add-keys", "write"]);
    node.forget();
    assert_eq!(commit(&client, &txn).await.expect("every step is answered"), CommitStatus::Ok);
    assert_eq!(node.kinds(), ["verify", "mark", "roll-forward", "close"]);
    assert_eq!(txn.state(), TxnState::Committed);

    let txn = one_write(&client, &node).await;
    assert_eq!(abort(&client, &txn).await.expect("every step is answered"), AbortStatus::Ok);
    assert_eq!(node.kinds(), ["roll-back", "close"]);
    assert_eq!(txn.state(), TxnState::Aborted);

    // Reads only: the commit verifies them, the abort sends nothing.
    for committed in [true, false] {
        let (txn, read, _) = begin();
        node.forget();
        node.next(&[Act::Versioned(0, 7)]);
        client.get(&read, &key(2), Bins::None).await.expect("the read is answered");
        node.forget();
        if committed {
            assert_eq!(commit(&client, &txn).await.expect("the verify is answered"), CommitStatus::Ok);
            assert_eq!(node.kinds(), ["verify"]);
        } else {
            assert_eq!(abort(&client, &txn).await.expect("nothing to do"), AbortStatus::Ok);
            assert!(node.kinds().is_empty(), "{:?}", node.kinds());
        }
    }
}

/// Two writes on one node are rolled in one batch.
#[aerospike_macro::test]
async fn the_writes_of_one_node_are_rolled_in_one_batch() {
    let node = Fake::start("A1", Act::Code(0)).await;
    let client = client(&[&node]).await;
    let (txn, _, write) = begin();
    node.next(&[Act::Deadline]);
    for id in [1, 2] {
        client.put(&write, &key(id), &[as_bin!("a", 1)]).await.expect("the write is answered");
    }
    node.forget();
    node.next(&[Act::Code(0), Act::Refused(2, 0), Act::Code(0)]);
    assert_eq!(commit(&client, &txn).await.expect("every step is answered"), CommitStatus::Ok);
    assert_eq!(node.kinds(), ["mark", "batch", "close"]);
}

// ---------------------------------------------------------------------------
// What a transaction read
// ---------------------------------------------------------------------------

/// In a transaction the server answers "not found" and "filtered out" with
/// the version of the record, and a write it refused for what the record is
/// too. Each is something the transaction read: the key is among its reads
/// with that version, and the commit verifies it. For every command of one
/// record.
#[aerospike_macro::test]
async fn a_version_that_comes_with_a_refusal_is_a_read_of_the_transaction() {
    let node = Fake::start("A1", Act::Code(0)).await;
    let client = client(&[&node]).await;
    let bin = as_bin!("a", 1);

    for command in ["get", "exists", "exists-found", "header", "operate-read", "filtered"] {
        let (txn, read, write) = begin();
        let code = match command {
            "exists-found" => 0,
            "filtered" => FILTERED_OUT,
            _ => KEY_NOT_FOUND,
        };
        node.forget();
        node.next(&[Act::Versioned(code, 9)]);
        let k = key(3);
        match command {
            "get" | "filtered" => drop(client.get(&read, &k, Bins::All).await),
            "header" => drop(client.get(&read, &k, Bins::None).await),
            "exists" | "exists-found" => drop(client.exists(&read, &k).await.expect("an answer")),
            _ => drop(client.operate(&write, &k, &[operations::get()]).await),
        }
        assert_eq!(node.tries(), 1, "{command}");
        assert_eq!(txn.get_read_version(&k), Some(9), "{command}: the version was dropped");
        node.forget();
        assert_eq!(commit(&client, &txn).await.expect("the verify is answered"), CommitStatus::Ok);
        assert_eq!(node.kinds(), ["verify"], "{command}");
    }

    for command in ["put", "delete", "touch", "operate", "udf"] {
        let (txn, _, mut write) = begin();
        node.forget();
        node.next(&[Act::Deadline, Act::Versioned(KEY_EXISTS, 9)]);
        let k = key(3);
        match command {
            "put" => {
                write.record_exists_action = RecordExistsAction::CreateOnly;
                drop(client.put(&write, &k, std::slice::from_ref(&bin)).await);
            }
            "delete" => drop(client.delete(&write, &k).await),
            "touch" => drop(client.touch(&write, &k).await),
            "operate" => drop(client.operate(&write, &k, &[operations::put(&bin)]).await),
            _ => drop(client.execute_udf(&write, &k, "pkg", "f", &[]).await),
        }
        assert_eq!(node.kinds(), ["add-keys", "write"], "{command}");
        assert_eq!(txn.get_read_version(&k), Some(9), "{command}: the version was dropped");
        assert!(!txn.write_exists_for_key(&k), "{command}: a refused write is no write");
    }
}

// ---------------------------------------------------------------------------
// A step the server refuses
// ---------------------------------------------------------------------------

/// A verify passes on `OK` and on nothing else: a read the server no longer
/// finds, or filters out, fails the commit, and the transaction is rolled
/// back.
#[aerospike_macro::test]
async fn a_verify_answered_with_anything_but_ok_fails_the_commit() {
    let node = Fake::start("A1", Act::Code(0)).await;
    let client = client(&[&node]).await;
    for code in [KEY_NOT_FOUND, FILTERED_OUT, 120] {
        let (txn, read, _) = begin();
        node.forget();
        node.next(&[Act::Versioned(0, 7)]);
        client.get(&read, &key(2), Bins::None).await.expect("the read is answered");
        node.next(&[Act::Code(code)]);
        let error = commit(&client, &txn).await.expect_err("the verify fails");
        assert_eq!(commit_error(&error).0, CommitErrorType::VerifyFail, "code {code}");
        assert_eq!(txn.state(), TxnState::Aborted, "code {code}");
    }
}

/// A roll is done on `OK` and on nothing else, for one record as for the
/// rows of a batch of rolls: a commit whose roll the server refused says so
/// and does not close the transaction, and so does an abort.
#[aerospike_macro::test]
async fn a_roll_answered_with_anything_but_ok_is_not_done() {
    let node = Fake::start("A1", Act::Code(0)).await;
    let client = client(&[&node]).await;
    for code in [KEY_NOT_FOUND, 120] {
        let txn = one_write(&client, &node).await;
        node.next(&[Act::Code(0), Act::Code(code)]);
        let error = commit(&client, &txn).await.expect_err("the roll fails");
        assert_eq!(commit_error(&error).0, CommitErrorType::RollForwardAbandoned, "code {code}");
        assert_eq!(node.kinds(), ["mark", "roll-forward"], "code {code}");
        assert_eq!(txn.state(), TxnState::Committed, "code {code}");

        let txn = one_write(&client, &node).await;
        node.next(&[Act::Code(code)]);
        assert_eq!(abort(&client, &txn).await.expect("a status"), AbortStatus::RollBackAbandoned);
        assert_eq!(node.kinds(), ["roll-back"], "code {code}");
    }
}

// ---------------------------------------------------------------------------
// Whether a roll may have been applied
// ---------------------------------------------------------------------------

/// A roll the server refused with a result code was not applied: its row is
/// not in doubt and the transaction has no write in doubt. A roll that was
/// sent and not answered may have been applied.
#[aerospike_macro::test]
async fn a_roll_is_in_doubt_when_it_was_sent_and_not_answered() {
    let node = Fake::start("A1", Act::Code(0)).await;
    let client = client(&[&node]).await;
    for (answer, in_doubt) in [(Act::Code(DEVICE_OVERLOAD), false), (Act::Code(120), false), (Act::Close, true)] {
        let txn = one_write(&client, &node).await;
        node.next(&[Act::Code(0), answer]);
        let error = commit(&client, &txn).await.expect_err("the roll fails");
        let (step, rows) = commit_error(&error);
        assert_eq!(step, CommitErrorType::RollForwardAbandoned);
        assert_eq!(rows, [in_doubt], "{answer:?}: {error:?}");
        assert_eq!(error.in_doubt(), in_doubt, "{answer:?}: {error:?}");
        assert_eq!(txn.write_in_doubt(), in_doubt, "{answer:?}");

        let txn = one_write(&client, &node).await;
        node.next(&[answer]);
        assert_eq!(abort(&client, &txn).await.expect("a status"), AbortStatus::RollBackAbandoned);
        assert_eq!(txn.write_in_doubt(), in_doubt, "{answer:?}");
    }
}

/// The rolls of a node that is sent nothing were not applied: no row is in
/// doubt. For one record and for a batch of rolls, against a node that is
/// refused for its errors.
#[aerospike_macro::test]
async fn a_roll_that_was_never_sent_is_not_in_doubt() {
    for writes in [1i64, 2] {
        let node = Fake::start("A1", Act::Code(0)).await;
        let policy = ClientPolicy { max_error_rate: 2, error_rate_window: 1, ..client_policy() };
        let client = client_with(&policy, &[&node]).await;
        let (txn, _, write) = begin();
        node.next(&[Act::Deadline]);
        for id in 1..=writes {
            client.put(&write, &key(id), &[as_bin!("a", 1)]).await.expect("the write is answered");
        }
        // Three failures take the node over its limit.
        node.then(Act::Close);
        for _ in 0..3 {
            put(&client, &budget(0, 0, 0, 0)).await.0.expect_err("the node closes");
        }
        node.forget();
        node.then(Act::Code(0));

        assert_eq!(abort(&client, &txn).await.expect("a status"), AbortStatus::RollBackAbandoned);
        assert_eq!(node.tries(), 0, "the roll was sent");
        assert!(!txn.write_in_doubt(), "{writes} write(s): a roll that was not sent is in doubt");
    }
}

// ---------------------------------------------------------------------------
// A mark that failed
// ---------------------------------------------------------------------------

/// The mark is the point of a commit: once the server took it, the
/// transaction is committed. A mark that was sent and not answered may have
/// been taken, so the commit is in doubt and no abort is sent after it: only
/// a commit goes on, and it sends the mark again without a new verify. The
/// server settles it: "already committed" finishes the commit, "aborted"
/// ends the transaction as aborted. A mark the server refused was not
/// taken: the transaction is as it was, and it can be aborted.
#[aerospike_macro::test]
async fn a_mark_that_may_have_been_taken_leaves_only_the_commit() {
    const MRT_COMMITTED: u8 = 124;
    const MRT_ABORTED: u8 = 125;
    let node = Fake::start("A1", Act::Code(0)).await;
    let client = client(&[&node]).await;

    // Refused: not in doubt, and the abort rolls back.
    let txn = one_write(&client, &node).await;
    node.next(&[Act::Code(DEVICE_OVERLOAD)]);
    let error = commit(&client, &txn).await.expect_err("the mark is refused");
    assert_eq!(commit_error(&error).0, CommitErrorType::MarkRollForwardAbandoned);
    assert!(!error.in_doubt() && !txn.in_doubt(), "{error:?}");
    assert_eq!(txn.state(), TxnState::Verified);
    node.forget();
    assert_eq!(abort(&client, &txn).await.expect("every step is answered"), AbortStatus::Ok);
    assert_eq!(node.kinds(), ["roll-back", "close"]);

    // Not answered: in doubt, and no abort.
    for settled in [0, MRT_COMMITTED, MRT_ABORTED] {
        let txn = one_write(&client, &node).await;
        node.next(&[Act::Close]);
        let error = commit(&client, &txn).await.expect_err("the mark is not answered");
        assert_eq!(commit_error(&error).0, CommitErrorType::MarkRollForwardAbandoned);
        assert!(error.in_doubt() && txn.in_doubt(), "{error:?}");
        assert_eq!(txn.state(), TxnState::CommitFailed);
        node.forget();
        let refused = abort(&client, &txn).await.expect_err("the commit may have been applied");
        assert!(refused.to_string().contains("a commit already failed"), "{refused}");
        assert!(node.kinds().is_empty(), "{:?}", node.kinds());
        let error = client.put(&budget(0, 0, 0, 0), &key(9), &[as_bin!("a", 1)]).await;
        assert!(error.is_ok(), "a write outside the transaction");
        node.forget();

        // A refusal that is not in doubt does not take the doubt away.
        node.next(&[Act::Code(DEVICE_OVERLOAD)]);
        let error = commit(&client, &txn).await.expect_err("the mark is refused");
        assert!(error.in_doubt() && txn.in_doubt(), "{error:?}");
        assert_eq!(txn.state(), TxnState::CommitFailed);
        node.forget();

        node.next(&[Act::Code(settled)]);
        let again = commit(&client, &txn).await;
        match settled {
            0 => assert_eq!(again.expect("the mark is taken"), CommitStatus::Ok),
            MRT_COMMITTED => assert_eq!(again.expect("the mark was taken"), CommitStatus::AlreadyCommitted),
            _ => {
                let error = again.expect_err("the server aborted");
                assert!(!error.in_doubt() && !txn.in_doubt(), "{error:?}");
                assert_eq!(txn.state(), TxnState::Aborted);
                assert_eq!(node.kinds(), ["mark"]);
                continue;
            }
        }
        assert_eq!(node.kinds(), ["mark", "roll-forward", "close"]);
        assert_eq!(txn.state(), TxnState::Committed);
        assert!(!txn.in_doubt());
    }
}

/// A commit whose mark was taken and whose roll forward was never sent: the
/// transaction is committed, and neither the error of the commit nor a row
/// of it is in doubt. The record of the transaction is on one node, the
/// written record on another that is refused for its errors.
#[aerospike_macro::test]
async fn a_commit_whose_roll_was_never_sent_is_not_in_doubt() {
    let (txn, _, write) = begin();
    let written = key(1);
    let monitor = as_key!("test", "<ERO~MRT", txn.id());
    assert_ne!(written.partition_id(), monitor.partition_id(), "pick another key");
    let (most, one) = split(written.partition_id()).await;
    let policy = ClientPolicy { max_error_rate: 2, error_rate_window: 1, ..client_policy() };
    let client = client_with(&policy, &[&most, &one]).await;

    most.next(&[Act::Deadline]);
    client.put(&write, &written, &[as_bin!("a", 1)]).await.expect("the write is answered");
    assert_eq!((most.kinds(), one.kinds()), (vec!["add-keys"], vec!["write"]));

    // Three failures take the node of the written record over its limit.
    one.then(Act::Close);
    for _ in 0..3 {
        client.put(&budget(0, 0, 0, 0), &written, &[as_bin!("a", 1)]).await.expect_err("the node closes");
    }
    most.forget();
    one.forget();
    one.then(Act::Code(0));

    let error = commit(&client, &txn).await.expect_err("the roll is not sent");
    let (step, rows) = commit_error(&error);
    assert_eq!(step, CommitErrorType::RollForwardAbandoned);
    assert_eq!((most.kinds(), one.tries()), (vec!["mark"], 0), "the roll was sent");
    assert_eq!(txn.state(), TxnState::Committed);
    assert_eq!(rows, [false]);
    assert!(!error.in_doubt(), "a roll that was not sent is in doubt: {error:?}");
    assert!(!txn.in_doubt() && !txn.write_in_doubt());
}

// ---------------------------------------------------------------------------
// A commit or an abort beside a command
// ---------------------------------------------------------------------------

/// A write of the transaction that is still waiting for its answer when the
/// commit is called. Had the commit gone on, it would have rolled the writes
/// it knew of and closed the transaction, and the write that lands after it
/// would be left as it is: never rolled, and locked until the server gives
/// the transaction up. The commit is refused, nothing of it is sent, the
/// transaction stays open, and once the write is answered the commit rolls
/// both writes. The same for an abort.
#[aerospike_macro::test]
async fn a_commit_or_an_abort_waits_for_the_commands_that_are_running() {
    for committing in [true, false] {
        let node = Fake::start("A1", Act::Code(0)).await;
        let client = client(&[&node]).await;
        let txn = one_write(&client, &node).await;

        // The key is registered at once; the write is answered after 300 ms.
        node.next(&[Act::Code(0), Act::Late(300, 0)]);
        let late = {
            let (client, mut write) = (client.clone(), budget(0, 0, 0, 0));
            write.base_policy.txn = Some(txn.clone());
            tokio::spawn(async move { client.put(&write, &key(2), &[as_bin!("a", 1)]).await })
        };
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        assert_eq!(node.kinds(), ["add-keys", "write"]);

        let refused = if committing {
            commit(&client, &txn).await.map(|_| ())
        } else {
            abort(&client, &txn).await.map(|_| ())
        };
        let refused = refused.expect_err("a command of the transaction is running");
        assert!(refused.to_string().contains("still running"), "{refused}");
        assert_eq!(txn.state(), TxnState::Open);
        assert_eq!(node.kinds(), ["add-keys", "write"], "a step was sent");

        late.await.expect("the task ends").expect("the write is answered");
        node.forget();
        if committing {
            node.next(&[Act::Code(0), Act::Refused(2, 0), Act::Code(0)]);
            assert_eq!(commit(&client, &txn).await.expect("every step is answered"), CommitStatus::Ok);
            assert_eq!(node.kinds(), ["mark", "batch", "close"]);
        } else {
            node.next(&[Act::Refused(2, 0), Act::Code(0)]);
            assert_eq!(abort(&client, &txn).await.expect("every step is answered"), AbortStatus::Ok);
            assert_eq!(node.kinds(), ["batch", "close"]);
        }
    }
}

/// While a commit is running, a command of the transaction is refused, and
/// so are a second commit and an abort: the verify of the first is waiting
/// for its answer, and the transaction is still open then. Once the commit
/// is over, a second commit finds the transaction committed.
#[aerospike_macro::test]
async fn nothing_starts_in_a_transaction_that_is_being_committed() {
    let node = Fake::start("A1", Act::Code(0)).await;
    let client = client(&[&node]).await;
    let (txn, read, write) = begin();
    node.next(&[Act::Versioned(0, 7), Act::Deadline, Act::Code(0)]);
    client.get(&read, &key(2), Bins::None).await.expect("the read is answered");
    client.put(&write, &key(1), &[as_bin!("a", 1)]).await.expect("the write is answered");
    node.forget();

    // The verify is answered after 200 ms.
    node.next(&[Act::Late(200, 0)]);
    let first = {
        let (client, txn) = (client.clone(), txn.clone());
        tokio::spawn(async move { commit(&client, &txn).await })
    };
    tokio::time::sleep(std::time::Duration::from_millis(80)).await;
    assert_eq!(node.kinds(), ["verify"]);
    assert_eq!(txn.state(), TxnState::Open);

    let error = client.put(&write, &key(3), &[as_bin!("a", 1)]).await.expect_err("a commit is running");
    assert!(error.to_string().contains("being committed or aborted"), "{error}");
    let error = client.get(&read, &key(4), Bins::None).await.expect_err("a commit is running");
    assert!(error.to_string().contains("being committed or aborted"), "{error}");
    let error = commit(&client, &txn).await.expect_err("a commit is running");
    assert!(error.to_string().contains("already running"), "{error}");
    let error = abort(&client, &txn).await.expect_err("a commit is running");
    assert!(error.to_string().contains("already running"), "{error}");
    assert_eq!(node.kinds(), ["verify"], "a step was sent");

    assert_eq!(first.await.expect("the task ends").expect("every step is answered"), CommitStatus::Ok);
    assert_eq!(node.kinds(), ["verify", "mark", "roll-forward", "close"]);
    assert_eq!(commit(&client, &txn).await.expect("nothing to do"), CommitStatus::AlreadyCommitted);
}

/// A command that was given up (its future dropped) no longer holds the
/// commit back.
#[aerospike_macro::test]
async fn a_command_that_was_dropped_does_not_hold_the_commit_back() {
    let node = Fake::start("A1", Act::Code(0)).await;
    let client = client(&[&node]).await;
    let (txn, read, _) = begin();
    node.next(&[Act::Late(300, 0)]);
    let given_up = tokio::time::timeout(std::time::Duration::from_millis(50), client.get(&read, &key(2), Bins::None)).await;
    assert!(given_up.is_err(), "the read was answered");
    node.forget();
    assert_eq!(commit(&client, &txn).await.expect("nothing to verify"), CommitStatus::Ok);
}
