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

//! The rows of a batch, against nodes that answer each request row by row
//! the way a test scripted.
//!
//! The fake nodes are the ones of `retry_steps`. A fake answers a batch with
//! the rows a test gives it: a row that is found, a row with a result code,
//! a last message with a result code; or it closes the connection in the
//! middle, or stops sending. It keeps the number of rows of every batch it
//! received. No Aerospike server is needed.

use std::sync::{Arc, Mutex};

use aerospike::{
    as_bin, as_key, operations, BatchOperation, BatchPolicy, BatchReadPolicy, BatchWritePolicy,
    Bins, ClientPolicy, ClientResultCode, Concurrency, Key, Replica, ResultCode,
};

use super::retry_steps::{
    batch_budget, client, client_policy, client_with, halves, pair, Act, Fake, Reply,
};

const PARAMETER_ERROR: u8 = 4;
const KEY_NOT_FOUND: u8 = 2;
const KEY_EXISTS: u8 = 5;
const DEVICE_OVERLOAD: u8 = 18;
const BATCH_DISABLED: u8 = 150;

/// Keys of `test`, as many as asked for.
fn keys(count: usize) -> Vec<Key> {
    (0..count as i64).map(|i| as_key!("test", "batch", i)).collect()
}

/// Keys of `test` whose partition has an odd number, or an even one.
fn keys_of_half(odd: bool, count: usize) -> Vec<Key> {
    (0i64..)
        .map(|i| as_key!("test", "batch", i))
        .filter(|key| {
            let digest = key.digest();
            (u16::from_le_bytes([digest[0], digest[1]]) & 4095) % 2 == u16::from(odd)
        })
        .take(count)
        .collect()
}

fn reads(keys: &[Key]) -> Vec<BatchOperation> {
    keys.iter().map(|key| BatchOperation::read(&BatchReadPolicy::default(), key.clone(), Bins::All)).collect()
}

fn writes(keys: &[Key]) -> Vec<BatchOperation> {
    keys.iter()
        .map(|key| {
            let ops = vec![operations::put(&as_bin!("a", 1))];
            BatchOperation::write(&BatchWritePolicy::default(), key.clone(), ops)
        })
        .collect()
}

/// A hook that keeps the rows it was given: the place of each row and
/// whether the row failed.
type Given = Arc<Mutex<Vec<(usize, bool)>>>;

async fn foreach(client: &aerospike::Client, policy: &BatchPolicy, ops: &mut [BatchOperation]) -> (Result<(), aerospike::Error>, Vec<(usize, bool)>) {
    let given: Given = Arc::default();
    let keep = given.clone();
    let result = client
        .batch_foreach(policy, ops, move |index, row| {
            keep.lock().unwrap().push((index, row.error().is_some()));
            async { true }
        })
        .await;
    let mut given = given.lock().unwrap().clone();
    given.sort_unstable();
    (result, given)
}

// ---------------------------------------------------------------------------
// The fake
// ---------------------------------------------------------------------------

/// A fake answers a batch with the rows it was given, and keeps the number
/// of rows of the batch.
#[aerospike_macro::test]
async fn a_fake_answers_a_batch_row_by_row() {
    let node = Fake::start("A1", Act::Code(0)).await;
    let client = client(&[&node]).await;
    let mut ops = reads(&keys(3));
    node.batch(&[Reply::Found(0), Reply::Code(1, KEY_NOT_FOUND), Reply::Cut]);
    client.batch(&batch_budget(0, 0, 0, 0), &mut ops).await.expect_err("the node closed the connection");
    assert!(ops[0].record().is_some());
    assert_eq!(ops[1].result_code(), Some(ResultCode::KeyNotFoundError));
    assert!(ops[2].record().is_none() && ops[2].error().is_some());
    assert_eq!(node.batch_rows(), [3]);
    node.forget_batches();
    assert!(node.batch_rows().is_empty());
}

// ---------------------------------------------------------------------------
// The rows come back
// ---------------------------------------------------------------------------

/// A batch no key of which has a node fails, and the caller still has the
/// rows it gave: each with its key and with the reason it was not sent.
#[aerospike_macro::test]
async fn a_batch_that_no_node_can_take_keeps_its_rows() {
    let node = Fake::start("A1", Act::Code(0)).await;
    let client = client(&[&node]).await;
    let nowhere = || -> Vec<BatchOperation> {
        (0..2i64)
            .map(|i| BatchOperation::read(&BatchReadPolicy::default(), as_key!("nowhere", "batch", i), Bins::All))
            .collect()
    };

    let mut ops = nowhere();
    client.batch(&batch_budget(0, 0, 0, 0), &mut ops).await.expect_err("no key has a node");
    for (row, op) in ops.iter().enumerate() {
        assert_eq!(op.batch_record().key.namespace(), "nowhere", "row {row} lost its key");
        assert_eq!(op.result_code(), Some(ResultCode::InvalidNamespace), "row {row}");
    }

    let mut ops = nowhere();
    let (result, given) = foreach(&client, &batch_budget(0, 0, 0, 0), &mut ops).await;
    result.expect_err("no key has a node");
    assert_eq!(given, [(0, true), (1, true)], "the hook is given every row");
    for (row, op) in ops.iter().enumerate() {
        assert_eq!(op.batch_record().key.namespace(), "nowhere", "row {row} lost its key");
    }

    // With one key that has a node the batch is sent, and it does not fail
    // for the others.
    let mut ops = nowhere();
    ops.extend(reads(&keys(2)));
    node.batch(&[Reply::Found(0), Reply::Found(1), Reply::End(0)]);
    client.batch(&batch_budget(0, 0, 0, 0), &mut ops).await.expect("two keys have a node");
    assert_eq!(ops[1].result_code(), Some(ResultCode::InvalidNamespace));
    assert!(ops[2].record().is_some() && ops[3].record().is_some());
}

/// A batch whose request cannot be built is not sent: the call fails with
/// the reason, every row carries it, and no write of it is in doubt. The
/// connection that was taken for it carried nothing and goes back to the
/// pool. Here the rows write a vector and the node is of a server that
/// takes none, which the client finds when the request is built.
#[aerospike_macro::test]
async fn a_batch_whose_request_cannot_be_built_is_not_sent() {
    let node = Fake::start("A1", Act::Code(0)).await;
    let client = client(&[&node]).await;
    let mut ops: Vec<BatchOperation> = keys(3)
        .iter()
        .map(|key| {
            let vector = aerospike::Value::Vector(aerospike::Vector::float32(vec![1.0, 2.0]));
            let ops = vec![operations::put(&aerospike::Bin::new("v", vector))];
            BatchOperation::write(&BatchWritePolicy::default(), key.clone(), ops)
        })
        .collect();
    // Retries would change nothing: the request is the same each time.
    let err = client.batch(&batch_budget(3, 0, 0, 0), &mut ops).await.expect_err("the request is not built");
    assert!(err.to_string().contains("Vector is not supported"), "{err}");
    assert!(!err.in_doubt(), "nothing was sent: {err}");
    for (row, op) in ops.iter().enumerate() {
        let of_row = op.error().unwrap_or_else(|| panic!("row {row} has no error"));
        assert!(of_row.to_string().contains("Vector is not supported"), "row {row}: {of_row}");
        assert!(!op.in_doubt(), "row {row} was not sent and is in doubt");
    }
    assert_eq!(node.batch_rows(), Vec::<usize>::new(), "a batch was sent");
    let gauges = client.nodes()[0].pool_gauges();
    assert_eq!((gauges.total, gauges.in_pool), (1, 1), "the connection is not back in the pool");
}

/// A batch under a policy that compresses: the node is sent a compressed
/// request that holds every row, and its compressed answer is read row by
/// row, also when the answer stops before its end.
#[aerospike_macro::test]
async fn a_compressed_batch_and_its_compressed_answer_are_read() {
    let node = Fake::start("A1", Act::Code(0)).await;
    let client = client(&[&node]).await;
    node.compress(true);
    let mut policy = batch_budget(0, 0, 0, 0);
    policy.base_policy.use_compression = true;
    let keys = keys(4);
    let rows = || -> Vec<BatchOperation> {
        keys.iter()
            .enumerate()
            .map(|(row, key)| {
                // Long enough to be worth compressing, and not the same in
                // two rows.
                let text = format!("{row}{}", "a long value ".repeat(40));
                let ops = vec![operations::put(&as_bin!("a", text))];
                BatchOperation::write(&BatchWritePolicy::default(), key.clone(), ops)
            })
            .collect()
    };

    let mut ops = rows();
    node.batch(&[Reply::Found(0), Reply::Code(1, KEY_EXISTS), Reply::Found(2), Reply::Found(3), Reply::End(0)]);
    client.batch(&policy, &mut ops).await.expect("the answer is read");
    assert_eq!((node.batch_rows(), node.came_compressed()), (vec![4], 1), "(rows, compressed requests)");
    for (row, op) in ops.iter().enumerate() {
        if row == 1 {
            assert_eq!(op.result_code(), Some(ResultCode::KeyExistsError), "row {row}");
        } else {
            assert!(op.record().is_some() && op.error().is_none(), "row {row}: {:?}", op.error());
        }
    }

    // A compressed answer that holds two rows and no end.
    let mut ops = rows();
    node.forget_batches();
    node.batch(&[Reply::Found(0), Reply::Found(1), Reply::Cut]);
    client.batch(&policy, &mut ops).await.expect_err("the answer has no end");
    assert!(ops[0].record().is_some() && ops[1].record().is_some(), "the rows that were answered");
    assert!(ops[2].in_doubt() && ops[3].in_doubt(), "the rows that were sent and not answered");
}

// ---------------------------------------------------------------------------
// The end of an answer
// ---------------------------------------------------------------------------

/// A node that refuses a whole batch says so in the last message of its
/// answer. The call fails with that result code, and so does every row the
/// node had not answered; a row answered before keeps its result.
#[aerospike_macro::test]
async fn a_batch_that_a_node_refused_fails_with_the_code_of_the_node() {
    let node = Fake::start("A1", Act::Code(0)).await;
    let client = client(&[&node]).await;
    // Whatever the code: a last message is not the answer for a row, also
    // with a code that a row may have.
    for (code, expected) in [
        (BATCH_DISABLED, ResultCode::BatchDisabled),
        (PARAMETER_ERROR, ResultCode::ParameterError),
        (KEY_NOT_FOUND, ResultCode::KeyNotFoundError),
    ] {
        let mut ops = writes(&keys(3));
        node.forget();
        node.batch(&[Reply::End(code)]);
        let err = client.batch(&batch_budget(2, 0, 0, 0), &mut ops).await.expect_err("the node refused");
        assert!(err.matches(&[expected]), "{err:?}");
        assert!(!err.in_doubt(), "the node said that it did not run the batch");
        assert_eq!(node.tries(), 1, "{expected:?} is not tried again");
        for (row, op) in ops.iter().enumerate() {
            assert_eq!(op.result_code(), Some(expected), "row {row}: {:?}", op.error());
            assert!(!op.in_doubt(), "row {row}");
        }

        let mut ops = writes(&keys(3));
        node.batch(&[Reply::Found(1), Reply::End(code)]);
        let (result, given) = foreach(&client, &batch_budget(2, 0, 0, 0), &mut ops).await;
        assert!(result.expect_err("the node refused").matches(&[expected]));
        assert_eq!(given, [(0, true), (1, false), (2, true)]);
        assert!(ops[1].record().is_some() && ops[1].error().is_none(), "{:?}", ops[1].error());
        assert_eq!(ops[0].result_code(), Some(expected));
        assert_eq!(ops[2].result_code(), Some(expected));
    }
}

/// A node that is overloaded says so the same way, and the batch is tried
/// again like any command.
#[aerospike_macro::test]
async fn a_batch_that_an_overloaded_node_refused_is_tried_again() {
    let node = Fake::start("A1", Act::Code(0)).await;
    let client = client(&[&node]).await;
    let mut ops = reads(&keys(2));
    node.batch(&[Reply::End(DEVICE_OVERLOAD)]).batch(&[Reply::Found(0), Reply::Found(1), Reply::End(0)]);
    client.batch(&batch_budget(2, 0, 0, 0), &mut ops).await.expect("the second try is answered");
    assert_eq!(node.tries(), 2);
    assert!(ops.iter().all(|op| op.record().is_some()));

    let mut ops = reads(&keys(2));
    node.batch(&[Reply::End(DEVICE_OVERLOAD)]);
    let err = client.batch(&batch_budget(0, 0, 0, 0), &mut ops).await.expect_err("no try is left");
    assert!(err.matches(&[ResultCode::DeviceOverload]), "{err:?}");
    for op in &ops {
        assert!(op.error().is_some_and(|e| e.matches(&[ResultCode::DeviceOverload])), "{:?}", op.error());
    }
}

/// An answer that ends well and has no row for a row of the batch: that row
/// is not a success. It says that the node gave no answer for it.
#[aerospike_macro::test]
async fn a_row_that_a_node_left_out_of_its_answer_says_so() {
    let node = Fake::start("A1", Act::Code(0)).await;
    let client = client(&[&node]).await;
    let mut ops = writes(&keys(3));
    node.batch(&[Reply::Found(1), Reply::End(0)]);
    client.batch(&batch_budget(0, 0, 0, 0), &mut ops).await.expect("the answer ended well");
    assert!(ops[1].record().is_some() && ops[1].error().is_none());
    for row in [0, 2] {
        let err = ops[row].error().unwrap_or_else(|| panic!("row {row} has no answer and no error"));
        assert_eq!(err.client_result_code(), Some(ClientResultCode::NoResponse), "{err:?}");
        assert_eq!(ops[row].result_code(), None);
        assert!(err.node().is_some_and(|node| node.starts_with("A1")), "{err:?}");
        assert!(!ops[row].in_doubt(), "the answer was whole: the node did not run row {row}");
    }

    // A request before this one carried the rows too, and had no answer:
    // that one may have applied them.
    let mut ops = writes(&keys(3));
    node.batch(&[Reply::Cut]).batch(&[Reply::Found(1), Reply::End(0)]);
    client.batch(&batch_budget(1, 0, 0, 0), &mut ops).await.expect("the answer ended well");
    assert!(ops[1].record().is_some() && !ops[1].in_doubt());
    for row in [0, 2] {
        let err = ops[row].error().unwrap_or_else(|| panic!("row {row} has no answer and no error"));
        assert_eq!(err.client_result_code(), Some(ClientResultCode::NoResponse), "{err:?}");
        assert!(ops[row].in_doubt(), "row {row} was sent twice");
    }

    let mut ops = reads(&keys(3));
    node.batch(&[Reply::Found(1), Reply::End(0)]);
    let (result, given) = foreach(&client, &batch_budget(0, 0, 0, 0), &mut ops).await;
    result.expect("the answer ended well");
    assert_eq!(given, [(0, true), (1, false), (2, true)]);
}

/// A row that a node answers twice in one answer: the answer cannot be
/// trusted. The call fails, and the row keeps the first of the two.
#[aerospike_macro::test]
async fn a_row_answered_twice_fails_the_batch() {
    let node = Fake::start("A1", Act::Code(0)).await;
    let client = client(&[&node]).await;
    let mut ops = writes(&keys(2));
    node.batch(&[Reply::Found(0), Reply::Code(0, KEY_EXISTS), Reply::Found(1), Reply::End(0)]);
    let err = client.batch(&batch_budget(2, 0, 0, 0), &mut ops).await.expect_err("the answer is damaged");
    assert_eq!(err.client_result_code(), Some(ClientResultCode::ParseError), "{err:?}");
    assert_eq!(node.tries(), 1, "an answer that cannot be read is not retried");
    assert!(ops[0].record().is_some() && ops[0].error().is_none(), "{:?}", ops[0].error());
    assert!(ops[1].in_doubt(), "row 1 was sent and its answer was not read: {:?}", ops[1].error());
}

// ---------------------------------------------------------------------------
// The tries of a batch
// ---------------------------------------------------------------------------

/// A row that a node answered is not sent again when the batch is tried
/// again for the rows that had no answer: a write is not applied twice, and
/// the answer the caller was given is not replaced by another.
#[aerospike_macro::test]
async fn a_row_that_was_answered_is_not_sent_again() {
    let node = Fake::start("A1", Act::Code(0)).await;
    let client = client(&[&node]).await;
    for replica in [Replica::Master, Replica::Sequence] {
        let mut policy = batch_budget(2, 0, 0, 0);
        policy.base_policy.replica = replica;
        let mut ops = writes(&keys(3));
        node.forget_batches();
        // The second answer is for the two rows that are left: the node
        // refuses the first of them.
        node.batch(&[Reply::Found(1), Reply::Cut]).batch(&[Reply::Code(0, KEY_EXISTS), Reply::Found(1), Reply::End(0)]);
        let (result, given) = foreach(&client, &policy, &mut ops).await;
        result.expect("the second try is answered");
        assert_eq!(node.batch_rows(), [3, 2], "{replica:?}: the rows of each try");
        assert_eq!(given, [(0, true), (1, false), (2, false)], "{replica:?}");
        assert!(ops[1].record().is_some() && ops[1].error().is_none(), "{replica:?}: {:?}", ops[1].error());
        assert_eq!(ops[0].result_code(), Some(ResultCode::KeyExistsError), "{replica:?}");
        assert!(ops[2].record().is_some(), "{replica:?}");
    }
}

/// The same with a replica: the rows that had no answer go to the replica,
/// and the row the master answered does not.
#[aerospike_macro::test]
async fn a_row_that_was_answered_is_not_sent_to_another_node() {
    let (master, replica) = pair().await;
    let client = client(&[&master, &replica]).await;
    replica.then(Act::Found);
    let mut policy = batch_budget(2, 0, 0, 0);
    policy.base_policy.replica = Replica::Sequence;
    let mut ops = writes(&keys(3));
    master.batch(&[Reply::Found(1), Reply::Cut]);
    client.batch(&policy, &mut ops).await.expect("the replica answers");
    assert_eq!(master.batch_rows(), [3]);
    assert_eq!(replica.batch_rows(), [2]);
    assert!(ops.iter().all(|op| op.record().is_some() && op.error().is_none()));

    // With no row answered, every row goes to the replica.
    master.forget_batches();
    replica.forget_batches();
    let mut ops = writes(&keys(3));
    master.batch(&[Reply::Cut]);
    client.batch(&policy, &mut ops).await.expect("the replica answers");
    assert_eq!(master.batch_rows(), [3]);
    assert_eq!(replica.batch_rows(), [3]);
}

// ---------------------------------------------------------------------------
// The connection of a batch that ran out of time
// ---------------------------------------------------------------------------

/// A batch that runs out of time in the middle of an answer leaves its
/// connection with half an answer on it: the next batch does not read that.
#[aerospike_macro::test]
async fn a_batch_cut_off_by_its_deadline_does_not_leave_its_connection() {
    let node = Fake::start("A1", Act::Code(0)).await;
    let client = client(&[&node]).await;
    let mut ops = reads(&keys(2));
    node.batch(&[Reply::Found(0), Reply::Stall]);
    let err = client.batch(&batch_budget(0, 200, 0, 0), &mut ops).await.expect_err("the node stalls");
    assert!(err.is_client_timeout(), "{err:?}");
    assert!(ops[0].record().is_some(), "row 0 was answered");
    assert!(ops[1].error().is_some(), "row 1 was not");

    for _ in 0..3 {
        let mut ops = reads(&keys(2));
        node.batch(&[Reply::Found(0), Reply::Found(1), Reply::End(0)]);
        client.batch(&batch_budget(0, 1000, 0, 0), &mut ops).await.expect("the node answers");
        assert!(ops.iter().all(|op| op.record().is_some()));
    }
}

// ---------------------------------------------------------------------------
// A node that fails beside one that answers
// ---------------------------------------------------------------------------

/// A node that fails does not stop the batch for the other nodes, in either
/// `Concurrency` and whatever `respond_all_keys` says: that setting is for
/// the server and its rows. The call fails, and the rows of the node that
/// answered have their records.
#[aerospike_macro::test]
async fn a_node_that_fails_does_not_stop_the_batch_for_the_others() {
    let (even, odd) = halves().await;
    let client = client(&[&even, &odd]).await;
    for concurrency in [Concurrency::Sequential, Concurrency::Parallel] {
        for respond_all_keys in [true, false] {
            let case = format!("{concurrency:?}, respond_all_keys {respond_all_keys}");
            let mut policy = batch_budget(0, 1000, 0, 0);
            policy.concurrency = concurrency;
            policy.respond_all_keys = respond_all_keys;
            let mut keys = keys_of_half(false, 2);
            keys.extend(keys_of_half(true, 2));
            let mut ops = reads(&keys);
            even.forget();
            odd.forget();
            even.then(Act::Close);
            odd.then(Act::Found);
            client.batch(&policy, &mut ops).await.expect_err(&case);
            assert_eq!((even.tries(), odd.tries()), (1, 1), "{case}");
            assert!(ops[..2].iter().all(|op| op.error().is_some()), "{case}");
            assert!(ops[2..].iter().all(|op| op.record().is_some()), "{case}");
        }
    }
}

// ---------------------------------------------------------------------------
// A hook that panics
// ---------------------------------------------------------------------------

/// A hook that panics takes its caller with it, also when the nodes of the
/// batch are asked at the same time: the batch does not turn the panic into
/// an error and hand back rows that are not the caller's.
#[aerospike_macro::test]
async fn a_hook_that_panics_panics_its_caller() {
    let (even, odd) = halves().await;
    let client = Arc::new(client(&[&even, &odd]).await);
    even.then(Act::Found);
    odd.then(Act::Found);
    for concurrency in [Concurrency::Sequential, Concurrency::Parallel] {
        let mut policy = batch_budget(0, 0, 0, 0);
        policy.concurrency = concurrency;
        let mut keys = keys_of_half(false, 2);
        keys.extend(keys_of_half(true, 2));
        let mut ops = reads(&keys);
        let client = client.clone();
        let call = tokio::spawn(async move {
            client
                .batch_foreach(&policy, &mut ops, |index, _| async move {
                    assert!(index > 3, "the hook of a test panics");
                    true
                })
                .await
        });
        match call.await {
            Err(join) => assert!(join.is_panic(), "{concurrency:?}"),
            Ok(result) => panic!("{concurrency:?}: the batch went on after its hook panicked: {result:?}"),
        }
    }
}

// ---------------------------------------------------------------------------
// Every answer a node can give, on two nodes
// ---------------------------------------------------------------------------

/// What a node does with its two rows of a batch at the first try. At the
/// second try it answers every row it is sent.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Trouble {
    None,
    CutAtOnce,
    CutAfterOne,
    CutBeforeTheEnd,
    RowRefused,
    Refused,
    RefusedAfterOne,
    Overloaded,
    OverloadedAfterOne,
    LeftOut,
    Twice,
    Stray,
}

const TROUBLES: [Trouble; 12] = [
    Trouble::None,
    Trouble::CutAtOnce,
    Trouble::CutAfterOne,
    Trouble::CutBeforeTheEnd,
    Trouble::RowRefused,
    Trouble::Refused,
    Trouble::RefusedAfterOne,
    Trouble::Overloaded,
    Trouble::OverloadedAfterOne,
    Trouble::LeftOut,
    Trouble::Twice,
    Trouble::Stray,
];

/// What a row has after the first answer.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Has {
    Nothing,
    Record,
    Code(ResultCode),
}

/// How the first try ended.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Ended {
    Well,
    /// The batch is tried again.
    Again,
    /// The node refused the batch for good.
    Refused,
    /// The answer could not be read.
    Unreadable,
}

impl Trouble {
    fn answer(self) -> Vec<Reply> {
        match self {
            Trouble::None => vec![Reply::Found(0), Reply::Found(1), Reply::End(0)],
            Trouble::CutAtOnce => vec![Reply::Cut],
            Trouble::CutAfterOne => vec![Reply::Found(0), Reply::Cut],
            Trouble::CutBeforeTheEnd => vec![Reply::Found(0), Reply::Found(1), Reply::Cut],
            Trouble::RowRefused => vec![Reply::Code(0, KEY_EXISTS), Reply::Found(1), Reply::End(0)],
            Trouble::Refused => vec![Reply::End(PARAMETER_ERROR)],
            Trouble::RefusedAfterOne => vec![Reply::Found(1), Reply::End(PARAMETER_ERROR)],
            Trouble::Overloaded => vec![Reply::End(DEVICE_OVERLOAD)],
            Trouble::OverloadedAfterOne => vec![Reply::Found(0), Reply::End(DEVICE_OVERLOAD)],
            Trouble::LeftOut => vec![Reply::Found(1), Reply::End(0)],
            Trouble::Twice => vec![Reply::Found(0), Reply::Found(0), Reply::End(0)],
            Trouble::Stray => vec![Reply::Found(7), Reply::End(0)],
        }
    }

    /// What the two rows have after the first answer, and how it ended.
    fn first_try(self) -> ([Has; 2], Ended) {
        use Has::{Code, Nothing, Record};
        match self {
            Trouble::None => ([Record, Record], Ended::Well),
            Trouble::CutAtOnce | Trouble::Overloaded => ([Nothing, Nothing], Ended::Again),
            Trouble::CutAfterOne | Trouble::OverloadedAfterOne => ([Record, Nothing], Ended::Again),
            Trouble::CutBeforeTheEnd => ([Record, Record], Ended::Again),
            Trouble::RowRefused => ([Code(ResultCode::KeyExistsError), Record], Ended::Well),
            Trouble::Refused => ([Nothing, Nothing], Ended::Refused),
            Trouble::RefusedAfterOne => ([Nothing, Record], Ended::Refused),
            Trouble::LeftOut => ([Nothing, Record], Ended::Well),
            Trouble::Twice => ([Record, Nothing], Ended::Unreadable),
            Trouble::Stray => ([Nothing, Nothing], Ended::Unreadable),
        }
    }

    /// The number of rows of each request the node receives.
    fn requests(self) -> Vec<usize> {
        let (rows, ended) = self.first_try();
        let left = rows.iter().filter(|has| **has == Has::Nothing).count();
        if ended == Ended::Again && left > 0 {
            vec![2, left]
        } else {
            vec![2]
        }
    }
}

/// Checks a row of a node against what the node did.
fn check_row(op: &BatchOperation, trouble: Trouble, row: usize, case: &str) {
    let (rows, ended) = trouble.first_try();
    let error = op.error();
    match (rows[row], ended) {
        (Has::Record, _) | (Has::Nothing, Ended::Again) => {
            assert!(op.record().is_some() && error.is_none(), "{case}: row {row}: {error:?}");
        }
        (Has::Code(code), _) => {
            assert_eq!(op.result_code(), Some(code), "{case}: row {row}: {error:?}");
            assert!(!op.in_doubt(), "{case}: row {row} was answered at the first try");
        }
        (Has::Nothing, Ended::Well) => {
            let code = error.and_then(aerospike::Error::client_result_code);
            assert_eq!(code, Some(ClientResultCode::NoResponse), "{case}: row {row}: {error:?}");
            assert!(!op.in_doubt(), "{case}: row {row}");
        }
        (Has::Nothing, Ended::Refused) => {
            assert_eq!(op.result_code(), Some(ResultCode::ParameterError), "{case}: row {row}: {error:?}");
            assert!(!op.in_doubt(), "{case}: row {row}: the node said that it did not run it");
        }
        (Has::Nothing, Ended::Unreadable) => {
            let code = error.and_then(aerospike::Error::client_result_code);
            assert_eq!(code, Some(ClientResultCode::ParseError), "{case}: row {row}: {error:?}");
            assert!(op.in_doubt(), "{case}: row {row} was sent and its answer was not read");
        }
    }
}

/// Two nodes with two rows each, and every pair of things a node can do
/// with its rows: with a replica policy that tries the same node again and
/// one that walks the replicas, the nodes asked in turn and at once, with a
/// hook and without. Whatever the nodes do, every row comes back at its
/// place with its key and one outcome, the outcome is the one the node
/// gave, no row that was answered is sent again, the hook is given every
/// row once with the outcome the row keeps, and the call fails exactly
/// when a node failed for good.
#[aerospike_macro::test]
async fn every_row_comes_back_with_one_outcome_whatever_the_nodes_do() {
    let (even, odd) = halves().await;
    // One client runs every case, and most of them fail a node: the limit
    // on the errors of a node in a window would shut the nodes out.
    let policy = ClientPolicy { max_error_rate: 0, ..client_policy() };
    let client = client_with(&policy, &[&even, &odd]).await;
    even.then(Act::Found);
    odd.then(Act::Found);
    let mut keys = keys_of_half(false, 2);
    keys.extend(keys_of_half(true, 2));

    // Each case twice: with the answers as they are, and with the answers
    // of the first try compressed.
    for (compress, replica) in [false, true].into_iter().flat_map(|c| [(c, Replica::Master), (c, Replica::Sequence)]) {
        even.compress(compress);
        odd.compress(compress);
        for concurrency in [Concurrency::Sequential, Concurrency::Parallel] {
            for with_hook in [false, true] {
                for on_even in TROUBLES {
                    for on_odd in TROUBLES {
                        let case = format!(
                            "{replica:?} {concurrency:?} hook {with_hook} compressed {compress}: {on_even:?} and {on_odd:?}"
                        );
                        let mut policy = batch_budget(2, 5000, 0, 0);
                        policy.base_policy.use_compression = compress;
                        policy.base_policy.replica = replica;
                        policy.concurrency = concurrency;
                        even.forget_batches();
                        odd.forget_batches();
                        even.batch(&on_even.answer());
                        odd.batch(&on_odd.answer());

                        let mut ops = writes(&keys);
                        let (result, given) = if with_hook {
                            let (result, given) = foreach(&client, &policy, &mut ops).await;
                            (result, Some(given))
                        } else {
                            (client.batch(&policy, &mut ops).await, None)
                        };

                        for (row, op) in ops.iter().enumerate() {
                            assert_eq!(op.batch_record().key, keys[row], "{case}: row {row} is not at its place");
                            check_row(op, if row < 2 { on_even } else { on_odd }, row % 2, &case);
                        }
                        if let Some(given) = given {
                            let kept: Vec<(usize, bool)> =
                                ops.iter().enumerate().map(|(row, op)| (row, op.error().is_some())).collect();
                            assert_eq!(given, kept, "{case}: what the hook was given");
                        }
                        assert_eq!(even.batch_rows(), on_even.requests(), "{case}: the requests of the first node");
                        assert_eq!(odd.batch_rows(), on_odd.requests(), "{case}: the requests of the second node");
                        let failed = [on_even, on_odd]
                            .iter()
                            .any(|t| matches!(t.first_try().1, Ended::Refused | Ended::Unreadable));
                        assert_eq!(result.is_err(), failed, "{case}: {result:?}");
                    }
                }
            }
        }
    }
}
