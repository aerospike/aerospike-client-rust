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
    as_bin, as_key, AbortStatus, BatchPolicy, Bins, Client, CommitErrorType, CommitStatus,
    Error, ErrorKind, Key, ReadPolicy, RecordExistsAction, Txn, TxnRollPolicy, TxnState,
    TxnVerifyPolicy, WritePolicy,
};

use super::retry_steps::{budget, client, Act, Fake};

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
