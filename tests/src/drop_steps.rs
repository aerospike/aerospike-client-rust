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

//! What a call leaves behind when its future is dropped before it is over:
//! a caller that puts a timeout of its own around a call, or that selects
//! between a call and something else, drops the future of the call.
//!
//! The fake nodes are the ones of `retry_steps`. No Aerospike server is
//! needed.

use std::future::Future;
use std::sync::Arc;
use std::time::Duration;

use aerospike::operations;
use aerospike::{
    as_bin, as_key, BatchOperation, BatchPolicy, BatchWritePolicy, Client, ClientResultCode,
    Concurrency, Key, Txn, TxnRollPolicy, TxnState, TxnVerifyPolicy, WritePolicy,
};

use super::retry_steps::{batch_budget, budget, client, client_policy, halves, is, Act, Fake, Reply};

/// Runs `call` for this long and drops it. Panics when the call ends first.
async fn dropped_after<T>(millis: u64, call: impl Future<Output = T>) {
    assert!(
        tokio::time::timeout(Duration::from_millis(millis), call).await.is_err(),
        "the call ended before it was dropped"
    );
}

fn key(id: i64) -> Key {
    as_key!("test", "drop", id)
}

/// A transaction and a write policy that carries it, with no retry and a
/// long timeout: the call is dropped long before it gives up.
fn begin() -> (Arc<Txn>, WritePolicy) {
    let txn = Arc::new(Txn::new());
    let mut write = budget(0, 5000, 5000, 0);
    write.base_policy.txn = Some(txn.clone());
    (txn, write)
}

fn once() -> (TxnVerifyPolicy, TxnRollPolicy) {
    let mut batch = BatchPolicy::default();
    batch.base_policy.max_retries = 0;
    batch.base_policy.total_timeout = 5000;
    batch.base_policy.socket_timeout = 5000;
    (TxnVerifyPolicy { batch_policy: batch.clone() }, TxnRollPolicy { batch_policy: batch })
}

/// A write of a transaction that was sent and whose future is dropped before
/// the answer may have been made: the commit rolls it forward and the abort
/// rolls it back, as they do for a write that timed out, and the transaction
/// is not closed over it.
#[aerospike_macro::test]
async fn a_write_dropped_before_its_answer_is_settled_with_its_transaction() {
    for committed in [true, false] {
        let node = Fake::start("A1", Act::Code(0)).await;
        let client = client(&[&node]).await;
        let (txn, write) = begin();

        // The key is registered, the write is sent and never answered.
        node.next(&[Act::Deadline, Act::Stall]);
        dropped_after(300, client.put(&write, &key(1), &[as_bin!("a", 1)])).await;
        assert_eq!(node.kinds(), ["add-keys", "write"]);
        assert!(txn.write_in_doubt(), "the transaction was not told of the write");
        assert!(txn.write_exists_for_key(&key(1)), "the write is not one of the transaction");

        node.forget();
        let (verify, roll) = once();
        if committed {
            client.commit_with_policies(&verify, &roll, &txn).await.expect("the steps are answered");
            assert_eq!(node.kinds(), ["mark", "roll-forward"]);
        } else {
            client.abort_with_policy(&roll, &txn).await.expect("the steps are answered");
            assert_eq!(node.kinds(), ["roll-back"]);
        }
    }
}

/// A commit whose future is dropped while the mark is on its way: the server
/// may have the mark, so the transaction can only be committed again. An
/// abort is refused.
#[aerospike_macro::test]
async fn a_commit_dropped_at_its_mark_can_only_be_committed_again() {
    let node = Fake::start("A1", Act::Code(0)).await;
    let client = client(&[&node]).await;
    let (txn, write) = begin();
    node.next(&[Act::Deadline, Act::Code(0)]);
    client.put(&write, &key(1), &[as_bin!("a", 1)]).await.expect("the write is answered");
    node.forget();

    let (verify, roll) = once();
    node.next(&[Act::Stall]);
    dropped_after(300, client.commit_with_policies(&verify, &roll, &txn)).await;
    assert_eq!(node.kinds(), ["mark"]);
    assert_eq!(txn.state(), TxnState::CommitFailed);
    assert!(txn.in_doubt());

    node.forget();
    let refused = client.abort_with_policy(&roll, &txn).await.expect_err("an abort after a mark in doubt");
    assert!(is(&refused, ClientResultCode::TxnFailed), "{refused:?}");
    assert!(node.kinds().is_empty(), "{:?}", node.kinds());

    client.commit_with_policies(&verify, &roll, &txn).await.expect("the commit is tried again");
    assert_eq!(node.kinds(), ["mark", "roll-forward", "close"]);
    assert_eq!(txn.state(), TxnState::Committed);
}

/// Drops a batch of writes of a transaction before its nodes answered, and
/// commits the transaction: every write that was sent is settled with it,
/// and nothing of the batch is still running.
async fn settled_after_its_drop(concurrency: Concurrency) {
    let (even, odd) = halves().await;
    let client = client(&[&even, &odd]).await;
    let txn = Arc::new(Txn::new());
    let mut policy = batch_budget(0, 5000, 5000, 0);
    policy.concurrency = concurrency;
    policy.base_policy.txn = Some(txn.clone());

    // The keys are registered, the batch is sent and never answered.
    for node in [&even, &odd] {
        node.then(Act::Deadline);
        node.batch(&[Reply::Stall]);
    }
    let write = BatchWritePolicy::default();
    let bin = as_bin!("a", 1);
    let keys: Vec<Key> = (1..=8).map(key).collect();
    let mut ops: Vec<BatchOperation> = keys
        .iter()
        .map(|key| BatchOperation::write(&write, key.clone(), vec![operations::put(&bin)]))
        .collect();
    dropped_after(300, client.batch(&policy, &mut ops)).await;
    assert!(even.batch_rows().len() == 1 && odd.batch_rows().len() == 1, "{concurrency:?}");

    // Nothing of the batch is left to run beside a commit.
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert_eq!(client.metrics().connections_in_use, 0, "{concurrency:?}: the batch is still running");
    assert!(txn.write_in_doubt(), "{concurrency:?}: the transaction was not told of the writes");
    for key in &keys {
        assert!(txn.write_exists_for_key(key), "{concurrency:?}: {key:?} is not a write of the transaction");
    }

    for node in [&even, &odd] {
        node.forget();
        node.then(Act::Found);
    }
    let (verify, roll) = once();
    client.commit_with_policies(&verify, &roll, &txn).await.expect("the steps are answered");
    let mut kinds = [even.kinds(), odd.kinds()].concat();
    kinds.sort_unstable();
    assert_eq!(kinds, ["batch", "batch", "mark"], "{concurrency:?}");
}

/// A batch of writes in a transaction whose future is dropped before its
/// nodes answered: the transaction is told of every write that was sent,
/// and its commit rolls them forward.
#[aerospike_macro::test]
async fn a_batch_dropped_before_its_answers_is_settled_with_its_transaction() {
    settled_after_its_drop(Concurrency::Sequential).await;
}

/// The same with the nodes asked at once, each from a task of its own: the
/// tasks stop with the batch, and no connection is left in use.
#[aerospike_macro::test]
async fn a_batch_asked_at_once_stops_when_it_is_dropped() {
    settled_after_its_drop(Concurrency::Parallel).await;
}

/// A client that is dropped without `close` leaves nothing running: its
/// tend stops asking the nodes.
#[aerospike_macro::test]
async fn a_client_that_is_dropped_stops_tending() {
    let node = Fake::start("A1", Act::Code(0)).await;
    let client = Client::new(&client_policy(), &vec![node.host()]).await.expect("the node answers");
    tokio::time::sleep(Duration::from_millis(600)).await;
    let while_alive = node.asked("").len();
    tokio::time::sleep(Duration::from_millis(600)).await;
    assert!(node.asked("").len() > while_alive, "the client does not tend");

    drop(client);
    // A tend that was running ends; no other one starts.
    tokio::time::sleep(Duration::from_millis(300)).await;
    let after_the_drop = node.asked("").len();
    tokio::time::sleep(Duration::from_millis(1000)).await;
    assert_eq!(node.asked("").len(), after_the_drop, "the tend of a dropped client goes on");
}

/// A call whose future is dropped where no runtime runs (kept after its
/// runtime was left, dropped by a plain thread) does not panic: its
/// connection is closed.
#[test]
fn a_call_dropped_outside_a_runtime_does_not_panic() {
    let runtime = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
    let (node, client) = runtime.block_on(async {
        let node = Fake::start("A1", Act::Stall).await;
        let client = client(&[&node]).await;
        (node, client)
    });
    // A connection that is not answered in time is given a second for its
    // late answer: the client reads that in a task of its own.
    let mut policy = budget(0, 5000, 5000, 0);
    policy.base_policy.timeout_delay = 1000;
    let key = key(1);
    let bins = [as_bin!("a", 1)];
    let mut call = Box::pin(client.put(&policy, &key, &bins));
    runtime.block_on(async {
        dropped_after(300, &mut call).await;
    });
    assert_eq!(node.kinds(), ["write"]);
    drop(call);
    runtime.block_on(async {
        assert_eq!(client.metrics().connections_in_use, 0, "the connection is not closed");
    });
}
