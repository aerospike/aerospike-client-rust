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

//! What the client says about a failure, against nodes that fail on purpose:
//! whether a write may have been applied, and what happens to the connection
//! the failure was read on.
//!
//! The fake nodes are the ones of `retry_steps`. A fake closes a connection
//! before it answers, answers with a result code, answers late or never
//! answers, so a test knows what the server did with every try and checks
//! what the error claims about it. No Aerospike server is needed.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;

use aerospike::operations;
use aerospike::{
    as_bin, as_key, AdminPolicy, BatchDeletePolicy, BatchOperation, BatchReadPolicy, Bins, Client, Error,
    ErrorKind, ReadPolicy, Txn, TxnRollPolicy, TxnVerifyPolicy, WritePolicy,
};

use super::retry_steps::{
    batch_budget, budget, client, cold, key, put, Act, Fake, DEVICE_OVERLOAD,
};

const KEY_EXISTS: u8 = 5;
const KEY_BUSY: u8 = 14;

async fn get(client: &Client, policy: &WritePolicy) -> Error {
    let mut read = ReadPolicy::default();
    read.base_policy = policy.base_policy.clone();
    client.get(&read, &key(), Bins::All).await.expect_err("the read fails")
}

/// Two rows that write.
fn deletes() -> Vec<BatchOperation> {
    (0..2i64)
        .map(|i| BatchOperation::delete(&BatchDeletePolicy::default(), as_key!("test", "retry", i)))
        .collect()
}

/// Two rows that read.
fn reads() -> Vec<BatchOperation> {
    (0..2i64)
        .map(|i| BatchOperation::read(&BatchReadPolicy::default(), as_key!("test", "retry", i), Bins::All))
        .collect()
}

// ---------------------------------------------------------------------------
// In doubt
// ---------------------------------------------------------------------------

/// A write the server answered with a result code was not applied, and the
/// error does not say it may have been: with no retry left, and when the
/// server gave the same answer to one try and the call then ran out of time.
#[aerospike_macro::test]
async fn a_write_the_server_refused_once_is_not_in_doubt() {
    let node = Fake::start("A1", Act::Code(0)).await;
    let client = client(&[&node]).await;
    for code in [KEY_BUSY, DEVICE_OVERLOAD, KEY_EXISTS] {
        node.forget();
        node.then(Act::Code(code));
        let error = put(&client, &budget(0, 0, 0, 0)).await.0.expect_err("the server refuses");
        assert_eq!(node.tries(), 1);
        assert!(!error.in_doubt(), "code {code}: {error:?}");
    }
    // One try, answered; the sleep before the next does not fit the time left.
    node.forget();
    node.then(Act::Code(KEY_BUSY));
    let error = put(&client, &budget(5, 300, 0, 1000)).await.0.expect_err("the server refuses");
    assert_eq!(node.tries(), 1);
    assert!(!error.in_doubt(), "{error:?}");
}

/// A write that was sent and got no answer may have been applied.
#[aerospike_macro::test]
async fn a_write_that_was_sent_and_not_answered_is_in_doubt() {
    let node = Fake::start("A1", Act::Close).await;
    let client = client(&[&node]).await;
    let error = put(&client, &budget(0, 0, 0, 0)).await.0.expect_err("the node closes");
    assert!(error.in_doubt(), "closed: {error:?}");

    node.then(Act::Stall);
    let error = put(&client, &budget(0, 200, 200, 0)).await.0.expect_err("the node stalls");
    assert!(error.in_doubt(), "stalled: {error:?}");
}

/// After two tries were sent, the first may have been applied whatever the
/// second was answered.
#[aerospike_macro::test]
async fn a_write_sent_twice_is_in_doubt_whatever_the_last_answer() {
    let node = Fake::start("A1", Act::Code(0)).await;
    let client = client(&[&node]).await;
    node.next(&[Act::Close, Act::Code(KEY_EXISTS)]);
    let error = put(&client, &budget(1, 0, 0, 0)).await.0.expect_err("the server refuses");
    assert_eq!(node.tries(), 2);
    assert!(error.in_doubt(), "{error:?}");
}

/// A read is never in doubt, and neither is a write that never left the client.
#[aerospike_macro::test]
async fn a_read_and_a_write_that_was_never_sent_are_not_in_doubt() {
    let node = Fake::start("A1", Act::Close).await;
    let client = client(&[&node]).await;
    let error = get(&client, &budget(2, 0, 0, 0)).await;
    assert_eq!(node.tries(), 3);
    assert!(!error.in_doubt(), "a read: {error:?}");
    assert!(error.sub_errors().iter().all(|e| !e.in_doubt()), "a read: {error:?}");

    // The node is gone: no connection opens, nothing is sent.
    cold(&client, &node).await;
    drop(node);
    tokio::time::sleep(Duration::from_millis(20)).await;
    let error = put(&client, &budget(1, 500, 0, 0)).await.0.expect_err("no node answers");
    assert!(!error.in_doubt(), "never sent: {error:?}");
}

/// The failure of each earlier try says what was known when it happened: a
/// write that was sent and cut off is in doubt from the first try on.
#[aerospike_macro::test]
async fn the_failure_of_an_earlier_try_is_in_doubt_when_the_write_was_sent() {
    let node = Fake::start("A1", Act::Close).await;
    let client = client(&[&node]).await;
    let error = put(&client, &budget(2, 0, 0, 0)).await.0.expect_err("the node closes");
    assert_eq!(node.tries(), 3);
    assert_eq!(error.sub_errors().len(), 2, "{error:?}");
    for earlier in error.sub_errors() {
        assert!(earlier.in_doubt(), "{earlier:?}");
    }

    // The same for a batch, whose earlier failures are causes.
    let mut ops = deletes();
    let error = match client.batch(&batch_budget(2, 0, 0, 0), &mut ops).await {
        Err(error) => error,
        Ok(()) => ops[0].error().cloned().expect("the row failed"),
    };
    let (mut earlier, mut causes) = (error.cause(), 0);
    while let Some(cause) = earlier {
        assert!(cause.in_doubt(), "{cause:?}");
        (earlier, causes) = (cause.cause(), causes + 1);
    }
    assert_eq!(causes, 3, "{error:?}");
}

/// A write in a transaction that may have been applied is one of the
/// transaction's writes: the commit or the abort has to settle it. For every
/// command that writes one record.
#[aerospike_macro::test]
async fn a_transaction_is_told_of_a_write_in_doubt() {
    let node = Fake::start("A1", Act::Code(0)).await;
    let client = client(&[&node]).await;
    for command in ["put", "delete", "touch", "operate", "udf"] {
        let txn = Arc::new(Txn::new());
        let mut policy = budget(0, 300, 300, 0);
        policy.base_policy.txn = Some(txn.clone());
        // The monitor record is written, then the write is sent and not answered.
        node.forget();
        node.next(&[Act::Code(0), Act::Stall]);
        let key = key();
        let error = match command {
            "put" => client.put(&policy, &key, &[as_bin!("a", 1)]).await.err(),
            "delete" => client.delete(&policy, &key).await.err(),
            "touch" => client.touch(&policy, &key).await.err(),
            "operate" => {
                let bin = as_bin!("a", 1);
                client.operate(&policy, &key, &[operations::put(&bin)]).await.err()
            }
            _ => client.execute_udf(&policy, &key, "pkg", "f", &[]).await.err(),
        }
        .expect("the node stalls");
        assert_eq!(node.tries(), 2, "{command}: {error:?}");
        assert!(error.in_doubt(), "{command}: {error:?}");
        assert!(txn.write_in_doubt(), "{command}: the transaction was not told");
        assert!(txn.write_exists_for_key(&key), "{command}: the key is not among the writes");
    }

    // A read in a transaction that is not answered is no write.
    let txn = Arc::new(Txn::new());
    let mut policy = budget(0, 300, 300, 0);
    policy.base_policy.txn = Some(txn.clone());
    node.next(&[Act::Stall]);
    let error = get(&client, &policy).await;
    assert!(!error.in_doubt() && !txn.write_in_doubt(), "{error:?}");
    assert!(!txn.write_exists_for_key(&key()));
}

/// The same for the rows of a batch that were sent twice and then answered
/// with a result code.
#[aerospike_macro::test]
async fn a_transaction_is_told_of_a_row_in_doubt() {
    let node = Fake::start("A1", Act::Code(0)).await;
    let client = client(&[&node]).await;
    for refusal in [Act::Rows(2), Act::Refused(2, KEY_EXISTS)] {
        let txn = Arc::new(Txn::new());
        let mut policy = batch_budget(1, 0, 0, 0);
        policy.base_policy.txn = Some(txn.clone());
        let mut ops = deletes();
        node.next(&[Act::Code(0), Act::Close, refusal]);
        client.batch(&policy, &mut ops).await.expect("the rows are answered");
        for (row, op) in ops.iter().enumerate() {
            assert!(op.in_doubt(), "{refusal:?}: {:?}", op.error());
            let key = as_key!("test", "retry", row as i64);
            assert!(txn.write_exists_for_key(&key), "{refusal:?}: the transaction was not told");
        }
        assert!(txn.write_in_doubt());
    }
}

/// A write to the monitor record of a transaction that was sent and not
/// answered is in doubt like any other write.
#[aerospike_macro::test]
async fn the_first_write_of_a_transaction_that_was_cut_off_is_in_doubt() {
    let node = Fake::start("A1", Act::Code(0)).await;
    let client = client(&[&node]).await;
    let txn = Arc::new(Txn::new());
    let mut policy = budget(0, 0, 0, 0);
    policy.base_policy.txn = Some(txn.clone());
    node.next(&[Act::Close]);
    let error = put(&client, &policy).await.0.expect_err("the node closes");
    assert_eq!(node.tries(), 1, "{error:?}");
    assert!(error.in_doubt(), "{error:?}");
}

/// A commit whose mark was sent and not answered may have been applied: the
/// error says so, and the transaction can no longer be aborted.
#[aerospike_macro::test]
async fn a_commit_that_was_sent_and_not_answered_is_in_doubt() {
    let node = Fake::start("A1", Act::Code(0)).await;
    let client = client(&[&node]).await;
    let txn = Arc::new(Txn::new());
    let mut policy = budget(0, 0, 0, 0);
    policy.base_policy.txn = Some(txn.clone());
    node.next(&[Act::Deadline, Act::Code(0)]);
    put(&client, &policy).await.0.expect("the write is answered");
    assert!(txn.monitor_exists() && txn.write_exists_for_key(&key()));

    // The mark is read by the node, which closes the connection on it.
    node.then(Act::Close);
    let error = client.commit(&txn).await.expect_err("the node closes");
    assert!(error.in_doubt(), "{error:?}");
    assert!(txn.in_doubt(), "the transaction is not in doubt");
    node.then(Act::Code(0));
    client.abort(&txn).await.expect_err("a commit in doubt was aborted");
}

/// A commit whose mark the server refused was not applied: the error is not
/// in doubt, and the transaction can be aborted.
#[aerospike_macro::test]
async fn a_commit_the_server_refused_once_is_not_in_doubt() {
    let node = Fake::start("A1", Act::Code(0)).await;
    let client = client(&[&node]).await;
    let txn = Arc::new(Txn::new());
    let mut policy = budget(0, 0, 0, 0);
    policy.base_policy.txn = Some(txn.clone());
    node.next(&[Act::Deadline, Act::Code(0)]);
    put(&client, &policy).await.0.expect("the write is answered");

    let mut roll = TxnRollPolicy::default();
    roll.batch_policy.base_policy.max_retries = 0;
    node.next(&[Act::Code(DEVICE_OVERLOAD)]);
    let error = client
        .commit_with_policies(&TxnVerifyPolicy::default(), &roll, &txn)
        .await
        .expect_err("the server refuses the mark");
    assert!(!error.in_doubt(), "{error:?}");
    assert!(!txn.in_doubt(), "the transaction is in doubt");
}

/// A row of a batch that is answered with a result code on the second try
/// may have been applied by the first. Answered at the first try, it was not.
#[aerospike_macro::test]
async fn a_row_of_a_batch_sent_twice_is_in_doubt_whatever_its_answer() {
    let node = Fake::start("A1", Act::Code(0)).await;
    let client = client(&[&node]).await;
    // "Not found" and "key exists" come back in two forms of row.
    for refusal in [Act::Rows(2), Act::Refused(2, KEY_EXISTS)] {
        let mut ops = deletes();
        node.forget();
        node.next(&[Act::Close, refusal]);
        client.batch(&batch_budget(1, 0, 0, 0), &mut ops).await.expect("the rows are answered");
        assert_eq!(node.tries(), 2);
        for op in &ops {
            assert!(op.error().is_some(), "the row did not fail");
            assert!(op.in_doubt(), "{refusal:?}: {:?}", op.error());
        }

        node.next(&[refusal]);
        client.batch(&batch_budget(1, 0, 0, 0), &mut ops).await.expect("the rows are answered");
        for op in &ops {
            assert!(op.error().is_some() && !op.in_doubt(), "{refusal:?}: {:?}", op.error());
        }

        // Rows that read are not in doubt after any number of tries.
        let mut reads = reads();
        node.next(&[Act::Close, refusal]);
        client.batch(&batch_budget(1, 0, 0, 0), &mut reads).await.expect("the rows are answered");
        for op in &reads {
            assert!(op.error().is_some() && !op.in_doubt(), "{refusal:?}: {:?}", op.error());
        }
    }
}

/// The rows of a batch that was sent and not answered: the ones that write
/// may have been applied, the ones that read are not in doubt.
#[aerospike_macro::test]
async fn the_rows_of_a_batch_that_was_not_answered_are_in_doubt_when_they_write() {
    let node = Fake::start("A1", Act::Code(0)).await;
    let client = client(&[&node]).await;
    for (silence, policy) in
        [(Act::Close, batch_budget(0, 0, 0, 0)), (Act::Stall, batch_budget(0, 200, 0, 0))]
    {
        let mut ops = deletes();
        ops.extend(reads());
        node.next(&[silence]);
        let _ = client.batch(&policy, &mut ops).await;
        for (row, op) in ops.iter().enumerate() {
            assert!(op.error().is_some(), "{silence:?}: row {row} did not fail");
            assert_eq!(op.in_doubt(), row < 2, "{silence:?}: row {row}: {:?}", op.error());
            if row >= 2 {
                assert!(!op.error().unwrap().in_doubt(), "{silence:?}: row {row}");
            }
        }
    }
}

/// The same when the answer cannot be read as one, and when the batch runs
/// out of time in the middle of an answer: a row that was sent and whose
/// answer was not read is in doubt, a row that was answered is not.
#[aerospike_macro::test]
async fn the_rows_of_a_batch_whose_answer_was_not_read_to_its_end_are_in_doubt() {
    let node = Fake::start("A1", Act::Code(0)).await;
    let client = client(&[&node]).await;
    let mut ops = deletes();
    node.next(&[Act::Stray]);
    let _ = client.batch(&batch_budget(3, 0, 0, 0), &mut ops).await;
    assert_eq!(node.tries(), 1, "an answer that cannot be read is not retried");
    for op in &ops {
        assert!(op.in_doubt(), "{:?}", op.error());
    }

    // The caller's own code holds the first row past the total timeout.
    let mut ops = deletes();
    let held = Arc::new(AtomicBool::new(false));
    let hold = held.clone();
    node.next(&[Act::Rows(2)]);
    let _ = client
        .batch_foreach(&batch_budget(0, 200, 0, 0), &mut ops, move |_, _| {
            let first = !hold.swap(true, Ordering::SeqCst);
            async move {
                if first {
                    tokio::time::sleep(Duration::from_millis(600)).await;
                }
                true
            }
        })
        .await;
    let in_doubt = ops.iter().filter(|op| op.in_doubt()).count();
    assert_eq!(in_doubt, 1, "{:?}", ops.iter().map(BatchOperation::error).collect::<Vec<_>>());
}

// ---------------------------------------------------------------------------
// The connection of a failed try
// ---------------------------------------------------------------------------

/// A result code is a whole answer: the connection it came on is used again.
#[aerospike_macro::test]
async fn a_connection_that_carried_a_result_code_is_used_again() {
    let node = Fake::start("A1", Act::Code(KEY_EXISTS)).await;
    let client = client(&[&node]).await;
    put(&client, &budget(0, 0, 0, 0)).await.0.expect_err("the server refuses");
    let accepted = node.accepted();
    for _ in 0..5 {
        put(&client, &budget(0, 0, 0, 0)).await.0.expect_err("the server refuses");
    }
    assert_eq!(node.accepted(), accepted, "a new connection was opened");
}

/// An answer that comes after the client stopped waiting is never read as
/// the answer to a later command.
#[aerospike_macro::test]
async fn a_late_answer_is_not_read_by_the_next_command() {
    let node = Fake::start("A1", Act::Code(0)).await;
    let client = client(&[&node]).await;
    for _ in 0..4 {
        // Answered with "key exists" 150 ms after the client gave up at 100.
        node.next(&[Act::Late(250, KEY_EXISTS)]);
        let error = put(&client, &budget(0, 100, 100, 0)).await.0.expect_err("the answer is late");
        assert!(error.is_client_timeout(), "{error:?}");
        tokio::time::sleep(Duration::from_millis(200)).await;
        // The node answers this one with success.
        put(&client, &budget(0, 1000, 1000, 0)).await.0.expect("the late answer was read");
    }
}

// ---------------------------------------------------------------------------
// Info commands that change something
// ---------------------------------------------------------------------------

/// A truncate, an index or a UDF command is done when the node says `ok` to
/// it. A reply that does not hold the command says nothing: the call fails,
/// it is not taken for done.
#[aerospike_macro::test]
async fn an_info_reply_that_does_not_hold_the_command_is_not_a_success() {
    let node = Fake::start("A1", Act::Code(0)).await;
    let client = client(&[&node]).await;
    let policy = AdminPolicy::default();

    // The fake has no answer for a command with arguments: its reply is empty.
    let err = client.truncate(&policy, "test", "s", 0).await.expect_err("nothing was answered");
    assert!(matches!(err.kind(), ErrorKind::BadResponse), "{err}");
    let err = client.drop_index(&policy, "test", "s", "idx").await.expect_err("nothing was answered");
    assert!(matches!(err.kind(), ErrorKind::BadResponse), "{err}");
    assert_eq!(node.asked("truncate:").len() + node.asked("sindex-delete:").len(), 2);

    node.set("*", "ok");
    client.truncate(&policy, "test", "s", 0).await.expect("the node said ok");
    node.set("*", "ERROR:4:bad parameter");
    let err = client.truncate(&policy, "test", "s", 0).await.expect_err("the node refused");
    assert_eq!(err.result_code(), 4, "{err}");
}
