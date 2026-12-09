// Copyright 2015-2026 Aerospike, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! Integration tests for Multi-Record Transactions (MRT).
//! Requires Aerospike Server version >= 8.0 with strong-consistency enabled.

use std::sync::Arc;

use crate::common;
use aerospike::{
    as_bin, as_key, operations, AbortStatus, AdminPolicy, Bins, ClientResultCode, CommitErrorType,
    CommitStatus, ReadPolicy, ResultCode, Task, Txn, TxnState, UdfLang, Value, WritePolicy,
    COMMIT_FAILED_ABORT_MESSAGE,
};

/// Check if the server supports MRT (version >= 8.0).
async fn server_supports_mrt(client: &aerospike::Client) -> bool {
    match client.random_node() {
        Ok(node) => node.version().supports_mrt(),
        Err(_) => false,
    }
}

/// Skip test if MRT is not supported.
macro_rules! skip_if_no_mrt {
    ($client:expr) => {
        if !server_supports_mrt($client).await {
            eprintln!("Skipping MRT test: server version < 8.0");
            return;
        }
        if !common::namespace_is_sc($client, common::namespace()).await {
            eprintln!("Skipping MRT test: namespace not configured with strong-consistency");
            return;
        }
    };
}

// =============================================================================
// Empty transaction tests
// =============================================================================

#[aerospike_macro::test]
async fn txn_commit_empty() {
    let client = common::client().await;
    skip_if_no_mrt!(&client);

    let txn = Arc::new(Txn::new());
    let status = client.commit(&txn).await.unwrap();
    assert_eq!(status, CommitStatus::Ok);
}

#[aerospike_macro::test]
async fn txn_abort_empty() {
    let client = common::client().await;
    skip_if_no_mrt!(&client);

    let txn = Arc::new(Txn::new());
    let status = client.abort(&txn).await.unwrap();
    assert_eq!(status, AbortStatus::Ok);
}

// =============================================================================
// Write and commit
// =============================================================================

/// A commit or an abort whose future is dropped somewhere in its roll is
/// finished by the same call made again, and the server takes a roll of
/// records that the dropped call had rolled already. The calls are dropped
/// after a time that grows from one transaction to the next, so that some
/// are cut before the roll, some in it and some after it.
#[aerospike_macro::test]
async fn txn_end_dropped_in_its_roll_is_finished_by_the_next() {
    let client = common::client().await;
    skip_if_no_mrt!(&client);
    if !namespace_sc!(&client) {
        eprintln!("Skipping: the namespace is not strong-consistency");
        return;
    }

    let ns = common::namespace();
    let set = &common::rand_str(10);
    // How many calls were cut at all, and how many of them past the point
    // where the transaction was committed or aborted.
    let (mut cut_calls, mut cut_in_the_end) = (0, 0);
    for round in 0..120i64 {
        let committed = round % 2 == 0;
        let keys: Vec<_> = (0..5i64).map(|k| as_key!(ns, set, round * 10 + k)).collect();
        for key in &keys {
            client.put(&WritePolicy::default(), key, &[as_bin!("bin", 1)]).await.unwrap();
        }
        let txn = Arc::new(Txn::new());
        let mut wp = WritePolicy::default();
        wp.base_policy.txn = Some(txn.clone());
        for key in &keys {
            client.put(&wp, key, &[as_bin!("bin", 2)]).await.unwrap();
        }

        let cut = std::time::Duration::from_micros(10 * (round as u64 / 2 + 1));
        let expected = if committed {
            let was_cut = aerospike_rt::timeout(cut, client.commit(&txn)).await.is_err();
            cut_calls += u32::from(was_cut);
            cut_in_the_end += u32::from(was_cut && txn.state() == TxnState::Committed);
            // Cut before the mark was answered, the commit is made again;
            // cut after it, the commit is finished.
            let status = client.commit(&txn).await.unwrap_or_else(|e| panic!("round {round}: {e}"));
            assert!(
                matches!(status, CommitStatus::Ok | CommitStatus::AlreadyCommitted),
                "round {round}: {status:?}"
            );
            2
        } else {
            let was_cut = aerospike_rt::timeout(cut, client.abort(&txn)).await.is_err();
            cut_calls += u32::from(was_cut);
            cut_in_the_end += u32::from(was_cut);
            let status = client.abort(&txn).await.unwrap_or_else(|e| panic!("round {round}: {e}"));
            assert!(
                matches!(status, AbortStatus::Ok | AbortStatus::AlreadyAborted),
                "round {round}: {status:?}"
            );
            1
        };

        // Every record has the value of the end, and none is left locked.
        for key in &keys {
            let record = client.get(&ReadPolicy::default(), key, Bins::All).await.unwrap();
            assert_eq!(record.bins.get("bin"), Some(&Value::from(expected)), "round {round}");
            client
                .put(&WritePolicy::default(), key, &[as_bin!("bin", 3)])
                .await
                .unwrap_or_else(|e| panic!("round {round}: the record is still locked: {e}"));
        }
    }
    eprintln!("{cut_calls} of 120 calls were cut, {cut_in_the_end} of them in their roll or their close");
}

#[aerospike_macro::test]
async fn txn_write_and_commit() {
    let client = common::client().await;
    skip_if_no_mrt!(&client);

    let ns = common::namespace();
    let set = &common::rand_str(10);
    let key = as_key!(ns, set, &common::rand_str(50));

    // Pre-populate
    client
        .put(&WritePolicy::default(), &key, &[as_bin!("bin", "val1")])
        .await
        .unwrap();

    // Write inside txn
    let txn = Arc::new(Txn::new());
    let mut wp = WritePolicy::default();
    wp.base_policy.txn = Some(txn.clone());

    client
        .put(&wp, &key, &[as_bin!("bin", "val2")])
        .await
        .unwrap();

    let status = client.commit(&txn).await.unwrap();
    assert_eq!(status, CommitStatus::Ok);

    // Verify committed value
    let record = client
        .get(&ReadPolicy::default(), &key, Bins::All)
        .await
        .unwrap();
    assert_eq!(record.bins.get("bin"), Some(&Value::from("val2")));
}

// =============================================================================
// A transaction whose commands ask for compression
// =============================================================================

// The commands a transaction sends for itself (add keys to the monitor,
// verify, roll forward, close) take `use_compression` from the policy of
// the command that needs them, so each is written after the room a
// compressed request keeps at its start. One written at a fixed place
// instead is malformed, and the write fails.
#[aerospike_macro::test]
async fn txn_write_read_and_commit_with_compression() {
    let client = common::client().await;
    skip_if_no_mrt!(&client);

    let ns = common::namespace();
    let set = &common::rand_str(10);
    let written = as_key!(ns, set, &common::rand_str(50));
    let read = as_key!(ns, set, &common::rand_str(50));
    client
        .put(&WritePolicy::default(), &read, &[as_bin!("bin", "before")])
        .await
        .unwrap();

    // With a threshold of 0 every request is compressed; with a large one
    // the room is kept and then given back. Both must be well-formed.
    for threshold in [0, 1 << 20] {
        let txn = Arc::new(Txn::new());
        let mut wp = WritePolicy::default();
        wp.base_policy.txn = Some(txn.clone());
        wp.base_policy.use_compression = true;
        wp.base_policy.compression_threshold = threshold;
        let rp = ReadPolicy {
            base_policy: wp.base_policy.clone(),
        };

        // The read gives the commit a version to verify.
        client.get(&rp, &read, Bins::All).await.unwrap();
        let value = format!("threshold {threshold}");
        client
            .put(&wp, &written, &[as_bin!("bin", value.as_str())])
            .await
            .unwrap();
        assert_eq!(client.commit(&txn).await.unwrap(), CommitStatus::Ok);

        let record = client
            .get(&ReadPolicy::default(), &written, Bins::All)
            .await
            .unwrap();
        assert_eq!(record.bins.get("bin"), Some(&Value::from(value)));
    }
}

// =============================================================================
// A UDF call is a write in the transaction
// =============================================================================

// The key joins the transaction's write set before the call, the reply
// records it, an abort rolls the UDF's write back and a commit keeps it.
#[aerospike_macro::test]
async fn txn_execute_udf_is_a_transactional_write() {
    let client = common::client().await;
    skip_if_no_mrt!(&client);

    let module = r#"
function set_bin(rec, val)
  rec['bin'] = val
  aerospike:update(rec)
  return val
end
"#;
    client
        .register_udf(
            &AdminPolicy::default(),
            module.as_bytes(),
            "txn_udf.lua",
            UdfLang::Lua,
        )
        .await
        .unwrap()
        .wait_till_complete(None)
        .await
        .unwrap();

    let ns = common::namespace();
    let set = &common::rand_str(10);
    let key = as_key!(ns, set, &common::rand_str(50));
    client
        .put(&WritePolicy::default(), &key, &[as_bin!("bin", "before")])
        .await
        .unwrap();

    let txn = Arc::new(Txn::new());
    let mut wp = WritePolicy::default();
    wp.base_policy.txn = Some(txn.clone());
    let returned = client
        .execute_udf(&wp, &key, "txn_udf", "set_bin", &[Value::from("aborted")])
        .await
        .unwrap();
    assert_eq!(returned, Some(Value::from("aborted")));
    let digest = key.digest();
    assert!(
        txn.get_writes().iter().any(|k| k.digest() == digest),
        "the UDF's key must be in the transaction's write set"
    );
    assert_eq!(client.abort(&txn).await.unwrap(), AbortStatus::Ok);
    let record = client.get(&ReadPolicy::default(), &key, Bins::All).await.unwrap();
    assert_eq!(record.bins.get("bin"), Some(&Value::from("before")), "abort must undo the UDF write");

    let txn = Arc::new(Txn::new());
    let mut wp = WritePolicy::default();
    wp.base_policy.txn = Some(txn.clone());
    client
        .execute_udf(&wp, &key, "txn_udf", "set_bin", &[Value::from("committed")])
        .await
        .unwrap();
    // Uncommitted inside the transaction, invisible outside it.
    let record = client.get(&ReadPolicy::default(), &key, Bins::All).await.unwrap();
    assert_eq!(record.bins.get("bin"), Some(&Value::from("before")));
    assert_eq!(client.commit(&txn).await.unwrap(), CommitStatus::Ok);
    let record = client.get(&ReadPolicy::default(), &key, Bins::All).await.unwrap();
    assert_eq!(record.bins.get("bin"), Some(&Value::from("committed")));
}

// =============================================================================
// Write twice in same txn
// =============================================================================

#[aerospike_macro::test]
async fn txn_write_twice() {
    let client = common::client().await;
    skip_if_no_mrt!(&client);

    let ns = common::namespace();
    let set = &common::rand_str(10);
    let key = as_key!(ns, set, &common::rand_str(50));

    let txn = Arc::new(Txn::new());
    let mut wp = WritePolicy::default();
    wp.base_policy.txn = Some(txn.clone());

    // Pre-populate without txn
    client
        .put(&WritePolicy::default(), &key, &[as_bin!("bin", "val1")])
        .await
        .unwrap();

    // Write twice in txn
    client
        .put(&wp, &key, &[as_bin!("bin", "val2")])
        .await
        .unwrap();

    let status = client.commit(&txn).await.unwrap();
    assert_eq!(status, CommitStatus::Ok);

    let record = client
        .get(&ReadPolicy::default(), &key, Bins::All)
        .await
        .unwrap();
    assert_eq!(record.bins.get("bin"), Some(&Value::from("val2")));
}

// =============================================================================
// Write conflict between two transactions
// =============================================================================

#[aerospike_macro::test]
async fn txn_write_conflict() {
    let client = common::client().await;
    skip_if_no_mrt!(&client);

    let ns = common::namespace();
    let set = &common::rand_str(10);
    let key = as_key!(ns, set, &common::rand_str(50));

    let txn1 = Arc::new(Txn::new());
    let mut wp1 = WritePolicy::default();
    wp1.base_policy.txn = Some(txn1.clone());

    let txn2 = Arc::new(Txn::new());
    let mut wp2 = WritePolicy::default();
    wp2.base_policy.txn = Some(txn2.clone());

    // txn1 writes first
    client
        .put(&wp1, &key, &[as_bin!("bin", "val1")])
        .await
        .unwrap();

    // txn2 should be blocked
    let err = client
        .put(&wp2, &key, &[as_bin!("bin", "val2")])
        .await
        .unwrap_err();

    match err {
        e if e.server_result_code() == Some(ResultCode::MrtBlocked) => {}
        other => panic!("Expected MrtBlocked, got: {:?}", other),
    }

    // Commit txn1
    let status = client.commit(&txn1).await.unwrap();
    assert_eq!(status, CommitStatus::Ok);

    // Commit txn2 (empty, no writes succeeded)
    let status = client.commit(&txn2).await.unwrap();
    assert_eq!(status, CommitStatus::Ok);

    // Verify txn1's value won
    let record = client
        .get(&ReadPolicy::default(), &key, Bins::All)
        .await
        .unwrap();
    assert_eq!(record.bins.get("bin"), Some(&Value::from("val1")));
}

// =============================================================================
// Blocked before other transaction is committed
// =============================================================================

#[aerospike_macro::test]
async fn txn_blocked_before_commit() {
    let client = common::client().await;
    skip_if_no_mrt!(&client);

    let ns = common::namespace();
    let set = &common::rand_str(10);
    let key = as_key!(ns, set, &common::rand_str(50));

    // Pre-populate
    client
        .put(&WritePolicy::default(), &key, &[as_bin!("bin", "val1")])
        .await
        .unwrap();

    let txn = Arc::new(Txn::new());
    let mut wp = WritePolicy::default();
    wp.base_policy.txn = Some(txn.clone());

    // Write inside txn
    client
        .put(&wp, &key, &[as_bin!("bin", "val2")])
        .await
        .unwrap();

    // Non-txn write to the same key should be blocked
    let err = client
        .put(&WritePolicy::default(), &key, &[as_bin!("bin", "val3")])
        .await
        .unwrap_err();

    match err {
        e if e.server_result_code() == Some(ResultCode::MrtBlocked) => {}
        other => panic!("Expected MrtBlocked, got: {:?}", other),
    }

    // Clean up: commit the txn
    client.commit(&txn).await.unwrap();
}

// =============================================================================
// Write and read within txn
// =============================================================================

#[aerospike_macro::test]
async fn txn_write_and_read() {
    let client = common::client().await;
    skip_if_no_mrt!(&client);

    let ns = common::namespace();
    let set = &common::rand_str(10);
    let key = as_key!(ns, set, &common::rand_str(50));

    // Pre-populate
    client
        .put(&WritePolicy::default(), &key, &[as_bin!("bin", "val1")])
        .await
        .unwrap();

    let txn = Arc::new(Txn::new());
    let mut wp = WritePolicy::default();
    wp.base_policy.txn = Some(txn.clone());

    client
        .put(&wp, &key, &[as_bin!("bin", "val2")])
        .await
        .unwrap();

    let status = client.commit(&txn).await.unwrap();
    assert_eq!(status, CommitStatus::Ok);

    let record = client
        .get(&ReadPolicy::default(), &key, Bins::All)
        .await
        .unwrap();
    assert_eq!(record.bins.get("bin"), Some(&Value::from("val2")));
}

// =============================================================================
// Write and abort
// =============================================================================

#[aerospike_macro::test]
async fn txn_write_and_abort() {
    let client = common::client().await;
    skip_if_no_mrt!(&client);

    let ns = common::namespace();
    let set = &common::rand_str(10);
    let key = as_key!(ns, set, &common::rand_str(50));

    // Pre-populate
    client
        .put(&WritePolicy::default(), &key, &[as_bin!("bin", "val1")])
        .await
        .unwrap();

    let txn = Arc::new(Txn::new());
    let mut wp = WritePolicy::default();
    wp.base_policy.txn = Some(txn.clone());

    client
        .put(&wp, &key, &[as_bin!("bin", "val2")])
        .await
        .unwrap();

    // Read inside txn should see val2
    let mut rp = ReadPolicy::default();
    rp.base_policy.txn = Some(txn.clone());

    let record = client.get(&rp, &key, Bins::All).await.unwrap();
    assert_eq!(record.bins.get("bin"), Some(&Value::from("val2")));

    // Abort
    let status = client.abort(&txn).await.unwrap();
    assert_eq!(status, AbortStatus::Ok);

    // After abort, should see original value
    let record = client
        .get(&ReadPolicy::default(), &key, Bins::All)
        .await
        .unwrap();
    assert_eq!(record.bins.get("bin"), Some(&Value::from("val1")));
}

// =============================================================================
// Delete and commit
// =============================================================================

#[aerospike_macro::test]
async fn txn_delete_and_commit() {
    let client = common::client().await;
    skip_if_no_mrt!(&client);

    let ns = common::namespace();
    let set = &common::rand_str(10);
    let key = as_key!(ns, set, &common::rand_str(50));

    // Pre-populate
    client
        .put(&WritePolicy::default(), &key, &[as_bin!("bin", "val1")])
        .await
        .unwrap();

    let txn = Arc::new(Txn::new());
    let mut wp = WritePolicy::default();
    wp.durable_delete = true;
    wp.base_policy.txn = Some(txn.clone());

    let existed = common::delete_durably(&client, &wp, &key).await.unwrap();
    assert!(existed);

    let status = client.commit(&txn).await.unwrap();
    assert_eq!(status, CommitStatus::Ok);

    // Key should be gone
    let result = client.get(&ReadPolicy::default(), &key, Bins::All).await;
    match result {
        Err(e) if e.server_result_code() == Some(ResultCode::KeyNotFoundError) => {}
        other => panic!("Expected KeyNotFoundError, got: {:?}", other),
    }
}

// =============================================================================
// Delete and abort
// =============================================================================

#[aerospike_macro::test]
async fn txn_delete_and_abort() {
    let client = common::client().await;
    skip_if_no_mrt!(&client);

    let ns = common::namespace();
    let set = &common::rand_str(10);
    let key = as_key!(ns, set, &common::rand_str(50));

    // Pre-populate
    client
        .put(&WritePolicy::default(), &key, &[as_bin!("bin", "val1")])
        .await
        .unwrap();

    let txn = Arc::new(Txn::new());
    let mut wp = WritePolicy::default();
    wp.durable_delete = true;
    wp.base_policy.txn = Some(txn.clone());

    let existed = common::delete_durably(&client, &wp, &key).await.unwrap();
    assert!(existed);

    let status = client.abort(&txn).await.unwrap();
    assert_eq!(status, AbortStatus::Ok);

    // After abort, record should still exist
    let record = client
        .get(&ReadPolicy::default(), &key, Bins::All)
        .await
        .unwrap();
    assert_eq!(record.bins.get("bin"), Some(&Value::from("val1")));
}

// =============================================================================
// Delete twice in same txn
// =============================================================================

#[aerospike_macro::test]
async fn txn_delete_twice() {
    let client = common::client().await;
    skip_if_no_mrt!(&client);

    let ns = common::namespace();
    let set = &common::rand_str(10);
    let key = as_key!(ns, set, &common::rand_str(50));

    // Pre-populate
    client
        .put(&WritePolicy::default(), &key, &[as_bin!("bin", "val1")])
        .await
        .unwrap();

    let txn = Arc::new(Txn::new());
    let mut wp = WritePolicy::default();
    wp.durable_delete = true;
    wp.base_policy.txn = Some(txn.clone());

    let existed = common::delete_durably(&client, &wp, &key).await.unwrap();
    assert!(existed);

    let existed = common::delete_durably(&client, &wp, &key).await.unwrap();
    assert!(!existed);

    let status = client.commit(&txn).await.unwrap();
    assert_eq!(status, CommitStatus::Ok);

    // Key should be gone
    let result = client.get(&ReadPolicy::default(), &key, Bins::All).await;
    match result {
        Err(e) if e.server_result_code() == Some(ResultCode::KeyNotFoundError) => {}
        other => panic!("Expected KeyNotFoundError, got: {:?}", other),
    }
}

// =============================================================================
// Touch and commit
// =============================================================================

#[aerospike_macro::test]
async fn txn_touch_and_commit() {
    let client = common::client().await;
    skip_if_no_mrt!(&client);

    let ns = common::namespace();
    let set = &common::rand_str(10);
    let key = as_key!(ns, set, &common::rand_str(50));

    // Pre-populate
    client
        .put(&WritePolicy::default(), &key, &[as_bin!("bin", "val1")])
        .await
        .unwrap();

    let txn = Arc::new(Txn::new());
    let mut wp = WritePolicy::default();
    wp.base_policy.txn = Some(txn.clone());

    client.touch(&wp, &key).await.unwrap();

    let status = client.commit(&txn).await.unwrap();
    assert_eq!(status, CommitStatus::Ok);

    let record = client
        .get(&ReadPolicy::default(), &key, Bins::All)
        .await
        .unwrap();
    assert_eq!(record.bins.get("bin"), Some(&Value::from("val1")));
    assert!(record.generation > 1);
}

// =============================================================================
// Touch and abort
// =============================================================================

#[aerospike_macro::test]
async fn txn_touch_and_abort() {
    let client = common::client().await;
    skip_if_no_mrt!(&client);

    let ns = common::namespace();
    let set = &common::rand_str(10);
    let key = as_key!(ns, set, &common::rand_str(50));

    // Pre-populate
    client
        .put(&WritePolicy::default(), &key, &[as_bin!("bin", "val1")])
        .await
        .unwrap();

    let txn = Arc::new(Txn::new());
    let mut wp = WritePolicy::default();
    wp.base_policy.txn = Some(txn.clone());

    client.touch(&wp, &key).await.unwrap();

    let status = client.abort(&txn).await.unwrap();
    assert_eq!(status, AbortStatus::Ok);

    let record = client
        .get(&ReadPolicy::default(), &key, Bins::All)
        .await
        .unwrap();
    assert_eq!(record.bins.get("bin"), Some(&Value::from("val1")));
}

// =============================================================================
// Operate write and commit
// =============================================================================

#[aerospike_macro::test]
async fn txn_operate_write_and_commit() {
    let client = common::client().await;
    skip_if_no_mrt!(&client);

    let ns = common::namespace();
    let set = &common::rand_str(10);
    let key = as_key!(ns, set, &common::rand_str(50));

    // Pre-populate with two bins
    client
        .put(
            &WritePolicy::default(),
            &key,
            &[as_bin!("bin", "val1"), as_bin!("bin2", "bal1")],
        )
        .await
        .unwrap();

    let txn = Arc::new(Txn::new());
    let mut wp = WritePolicy::default();
    wp.base_policy.txn = Some(txn.clone());

    let bin = as_bin!("bin", "val2");
    let record = client
        .operate(
            &wp,
            &key,
            &[operations::put(&bin), operations::get_bin("bin2")],
        )
        .await
        .unwrap();
    assert_eq!(record.bins.get("bin2"), Some(&Value::from("bal1")));

    let status = client.commit(&txn).await.unwrap();
    assert_eq!(status, CommitStatus::Ok);

    let record = client
        .get(&ReadPolicy::default(), &key, Bins::All)
        .await
        .unwrap();
    assert_eq!(record.bins.get("bin"), Some(&Value::from("val2")));
}

// =============================================================================
// Operate write and abort
// =============================================================================

#[aerospike_macro::test]
async fn txn_operate_write_and_abort() {
    let client = common::client().await;
    skip_if_no_mrt!(&client);

    let ns = common::namespace();
    let set = &common::rand_str(10);
    let key = as_key!(ns, set, &common::rand_str(50));

    // Pre-populate with two bins
    client
        .put(
            &WritePolicy::default(),
            &key,
            &[as_bin!("bin", "val1"), as_bin!("bin2", "bal1")],
        )
        .await
        .unwrap();

    let txn = Arc::new(Txn::new());
    let mut wp = WritePolicy::default();
    wp.base_policy.txn = Some(txn.clone());

    let bin = as_bin!("bin", "val2");
    let record = client
        .operate(
            &wp,
            &key,
            &[operations::put(&bin), operations::get_bin("bin2")],
        )
        .await
        .unwrap();
    assert_eq!(record.bins.get("bin2"), Some(&Value::from("bal1")));

    let status = client.abort(&txn).await.unwrap();
    assert_eq!(status, AbortStatus::Ok);

    let record = client
        .get(&ReadPolicy::default(), &key, Bins::All)
        .await
        .unwrap();
    assert_eq!(record.bins.get("bin"), Some(&Value::from("val1")));
}

// =============================================================================
// Version mismatch on commit (read then external write then commit)
// =============================================================================

#[aerospike_macro::test]
async fn txn_version_mismatch_on_commit() {
    let client = common::client().await;
    skip_if_no_mrt!(&client);

    let ns = common::namespace();
    let set = &common::rand_str(10);

    for count in [1, 10] {
        let mut keys = Vec::with_capacity(count);
        for i in 0..count {
            let key = as_key!(ns, set, i as i64);
            client
                .put(&WritePolicy::default(), &key, &[as_bin!("bin", 1000)])
                .await
                .unwrap();
            keys.push(key);
        }

        let txn = Arc::new(Txn::new());
        let mut rp = ReadPolicy::default();
        rp.base_policy.txn = Some(txn.clone());

        // Read all keys in txn (records versions)
        for key in &keys {
            let rec = client.get(&rp, key, Bins::All).await.unwrap();
            assert!(rec.bins.contains_key("bin"));
        }

        // Modify key[0] outside txn to cause version mismatch
        let key0 = as_key!(ns, set, 0i64);
        client
            .put(&WritePolicy::default(), &key0, &[as_bin!("bin", 999)])
            .await
            .unwrap();

        // Commit should fail with a structured CommitFailed error carrying
        // per-key verify records.
        let err = client.commit(&txn).await.unwrap_err();
        assert!(!err.in_doubt(), "verify-fail commits are never in_doubt");
        match err.kind() {
            aerospike::ErrorKind::Commit {
                error_type,
                verify_records,
                roll_records,
            } => {
                assert_eq!(*error_type, CommitErrorType::VerifyFail);
                assert_eq!(
                    verify_records.len(),
                    count,
                    "verify_records should have one entry per tracked read",
                );
                // The externally-modified key must have a non-Ok result_code.
                let key0_digest = as_key!(ns, set, 0i64).digest();
                let failed = verify_records
                    .iter()
                    .find(|r| r.key.digest() == key0_digest)
                    .expect("verify_records missing the conflicting key");
                assert_ne!(
                    failed.result_code(),
                    Some(ResultCode::Ok),
                    "conflicting key should have a non-Ok verify result",
                );
                // roll_records exists because the transaction had to be
                // rolled back (abort-on-verify-fail). With only reads in
                // this txn, the writes set is empty so roll_records may be
                // empty too — just ensure it's accessible, not null.
                let _ = roll_records.len();
            }
            other => panic!("Expected ErrorKind::Commit, got: {:?}", other),
        }
    }
}

// =============================================================================
// Verify fails when a read-tracked key is deleted outside the transaction
// =============================================================================

#[aerospike_macro::test]
async fn txn_verify_deleted_key_fails() {
    let client = common::client().await;
    skip_if_no_mrt!(&client);

    let ns = common::namespace();
    let set = &common::rand_str(10);
    let key = as_key!(ns, set, &common::rand_str(50));

    // Pre-populate.
    client
        .put(&WritePolicy::default(), &key, &[as_bin!("bin", 1)])
        .await
        .unwrap();

    // Read inside txn (records the version).
    let txn = Arc::new(Txn::new());
    let mut rp = ReadPolicy::default();
    rp.base_policy.txn = Some(txn.clone());
    let rec = client.get(&rp, &key, Bins::All).await.unwrap();
    assert!(rec.bins.contains_key("bin"));

    // Durable-delete the key outside the transaction so the verify
    // command sees KeyNotFoundError. Previously the client accepted
    // KeyNotFoundError as verify success; commit must now fail.
    let mut wp = WritePolicy::default();
    wp.durable_delete = true;
    let existed = common::delete_durably(&client, &wp, &key).await.unwrap();
    assert!(existed);

    let err = client.commit(&txn).await.unwrap_err();
    assert!(!err.in_doubt());
    match err.kind() {
        aerospike::ErrorKind::Commit {
            error_type,
            verify_records,
            ..
        } => {
            assert_eq!(*error_type, CommitErrorType::VerifyFail);
            assert_eq!(verify_records.len(), 1);
            assert_ne!(verify_records[0].result_code(), Some(ResultCode::Ok));
        }
        other => panic!("Expected ErrorKind::Commit, got: {:?}", other),
    }
}

// =============================================================================
// Txn is cleared (reads/writes/namespace wiped) after successful commit/abort
// =============================================================================

#[aerospike_macro::test]
async fn txn_cleared_after_commit() {
    let client = common::client().await;
    skip_if_no_mrt!(&client);

    let ns = common::namespace();
    let set = &common::rand_str(10);
    let key = as_key!(ns, set, &common::rand_str(50));

    client
        .put(&WritePolicy::default(), &key, &[as_bin!("bin", "val1")])
        .await
        .unwrap();

    let txn = Arc::new(Txn::new());
    let mut wp = WritePolicy::default();
    wp.base_policy.txn = Some(txn.clone());
    client
        .put(&wp, &key, &[as_bin!("bin", "val2")])
        .await
        .unwrap();

    // Txn should have the write and the namespace tracked before commit.
    assert_eq!(txn.get_writes().len(), 1);
    assert_eq!(txn.namespace().as_deref(), Some(ns));

    let status = client.commit(&txn).await.unwrap();
    assert_eq!(status, CommitStatus::Ok);

    // After successful close(), client-side state must be wiped.
    assert!(txn.get_reads().is_empty());
    assert!(txn.get_writes().is_empty());
    assert!(txn.namespace().is_none());
    assert!(!txn.monitor_exists());
    assert!(!txn.in_doubt());
    assert!(!txn.write_in_doubt());
}

#[aerospike_macro::test]
async fn txn_cleared_after_abort() {
    let client = common::client().await;
    skip_if_no_mrt!(&client);

    let ns = common::namespace();
    let set = &common::rand_str(10);
    let key = as_key!(ns, set, &common::rand_str(50));

    client
        .put(&WritePolicy::default(), &key, &[as_bin!("bin", "val1")])
        .await
        .unwrap();

    let txn = Arc::new(Txn::new());
    let mut wp = WritePolicy::default();
    wp.base_policy.txn = Some(txn.clone());
    client
        .put(&wp, &key, &[as_bin!("bin", "val2")])
        .await
        .unwrap();

    assert_eq!(txn.get_writes().len(), 1);

    let status = client.abort(&txn).await.unwrap();
    assert_eq!(status, AbortStatus::Ok);

    assert!(txn.get_reads().is_empty());
    assert!(txn.get_writes().is_empty());
    assert!(txn.namespace().is_none());
    assert!(!txn.monitor_exists());
}

// =============================================================================
// Abort-after-failed-commit safeguard
//
// Ported from the C client's transaction tests and legacy Java's TestTxn
// (txnAbortBlockedAfterCommitFailed, txnAbortAllowedAfterCleanMarkFailure,
// txnAbortAllowedAfterVerifyFailure). The failing mark-roll-forward is
// induced without fault injection: the transaction monitor record
// (`<ERO~MRT`, key = txn id) is durable-deleted so the server rejects the
// mark. Whether that failure is in doubt is the transaction's `in_doubt`
// flag — the discriminator the safeguard keys on.
// =============================================================================

/// Writes one record inside `txn` so the server creates the transaction
/// monitor, and returns the key.
async fn write_in_txn(
    client: &aerospike::Client,
    txn: &Arc<Txn>,
    ns: &str,
    set: &str,
) -> aerospike::Key {
    let key = as_key!(ns, set, &common::rand_str(20));
    let mut wp = WritePolicy::default();
    wp.base_policy.txn = Some(txn.clone());
    client
        .put(&wp, &key, &[as_bin!("bin", 1)])
        .await
        .expect("put inside the transaction");
    assert!(
        txn.monitor_exists(),
        "the write must have created the monitor"
    );
    key
}

/// Durable-deletes the transaction monitor record so the next
/// mark-roll-forward fails at the server.
async fn delete_txn_monitor(client: &aerospike::Client, ns: &str, txn: &Txn) {
    let monitor = as_key!(ns, "<ERO~MRT", txn.id());
    let mut wp = WritePolicy::default();
    wp.durable_delete = true;
    let existed = client
        .delete(&wp, &monitor)
        .await
        .expect("delete the transaction monitor record");
    assert!(
        existed,
        "the monitor record must exist before it is deleted"
    );
}

/// An in-doubt commit failure locks the transaction into `CommitFailed`:
/// abort is refused with `TxnFailed`, the state does not move, and commit
/// stays retryable from that state.
#[aerospike_macro::test]
async fn txn_abort_blocked_after_commit_failed() {
    let client = common::client().await;
    skip_if_no_mrt!(&client);

    let ns = common::namespace();
    let set = &common::rand_str(10);
    let txn = Arc::new(Txn::new());
    write_in_txn(&client, &txn, ns, set).await;

    // An earlier attempt with an unknown outcome.
    txn.set_in_doubt(true);
    delete_txn_monitor(&client, ns, &txn).await;

    let err = client.commit(&txn).await.unwrap_err();
    assert!(
        err.in_doubt(),
        "the commit failure must carry in_doubt: {err}"
    );
    match err.kind() {
        aerospike::ErrorKind::Commit { error_type, .. } => {
            assert_eq!(*error_type, CommitErrorType::MarkRollForwardAbandoned);
        }
        other => panic!("expected ErrorKind::Commit, got {other:?}"),
    }
    assert_eq!(txn.state(), TxnState::CommitFailed);

    // Abort is refused, with the sibling clients' message, and changes nothing.
    let abort_err = client.abort(&txn).await.unwrap_err();
    assert_eq!(
        abort_err.client_result_code(),
        Some(ClientResultCode::TxnFailed),
        "abort after an in-doubt commit failure must be TxnFailed: {abort_err}"
    );
    assert!(
        abort_err.to_string().contains(COMMIT_FAILED_ABORT_MESSAGE),
        "unexpected abort error text: {abort_err}"
    );
    assert_eq!(txn.state(), TxnState::CommitFailed);

    // Commit remains the recovery path: it is dispatched straight to the
    // roll-forward mark again. The monitor is still gone, so it fails again
    // — but the state must stay CommitFailed rather than sliding anywhere
    // else, and abort must stay refused.
    let retry_err = client.commit(&txn).await.unwrap_err();
    assert!(retry_err.in_doubt());
    assert_eq!(txn.state(), TxnState::CommitFailed);
    assert!(client.abort(&txn).await.is_err());

    // New commands are rejected as on any ended transaction.
    assert!(txn.verify_command().is_err());
}

/// The negative case: a clean, not-in-doubt mark failure must NOT lock the
/// transaction. It stays `Verified`, so abort is allowed and releases the
/// record locks immediately.
#[aerospike_macro::test]
async fn txn_abort_allowed_after_clean_mark_failure() {
    let client = common::client().await;
    skip_if_no_mrt!(&client);

    let ns = common::namespace();
    let set = &common::rand_str(10);
    let txn = Arc::new(Txn::new());
    let key = write_in_txn(&client, &txn, ns, set).await;
    assert!(!txn.in_doubt());
    delete_txn_monitor(&client, ns, &txn).await;

    let err = client.commit(&txn).await.unwrap_err();
    assert!(
        !err.in_doubt(),
        "a server-rejected mark is a clean failure, not in doubt: {err}"
    );
    match err.kind() {
        aerospike::ErrorKind::Commit { error_type, .. } => {
            assert_eq!(*error_type, CommitErrorType::MarkRollForwardAbandoned);
        }
        other => panic!("expected ErrorKind::Commit, got {other:?}"),
    }
    assert_eq!(
        txn.state(),
        TxnState::Verified,
        "a clean failure must leave the transaction abortable"
    );

    let status = client
        .abort(&txn)
        .await
        .expect("abort must be allowed after a clean mark failure");
    assert!(
        matches!(
            status,
            AbortStatus::Ok | AbortStatus::RollBackAbandoned | AbortStatus::CloseAbandoned
        ),
        "unexpected abort status {status:?}"
    );
    assert_eq!(txn.state(), TxnState::Aborted);

    // The provisional write was rolled back: the key never becomes visible.
    let outside = client.get(&ReadPolicy::default(), &key, Bins::All).await;
    assert!(outside.is_err(), "rolled-back write must not be visible");
}

/// A verify failure aborts the transaction itself; a following abort is
/// simply "already aborted", never refused.
#[aerospike_macro::test]
async fn txn_abort_allowed_after_verify_failure() {
    let client = common::client().await;
    skip_if_no_mrt!(&client);

    let ns = common::namespace();
    let set = &common::rand_str(10);
    let key = as_key!(ns, set, &common::rand_str(20));
    client
        .put(&WritePolicy::default(), &key, &[as_bin!("bin", 1)])
        .await
        .unwrap();

    let txn = Arc::new(Txn::new());
    let mut rp = ReadPolicy::default();
    rp.base_policy.txn = Some(txn.clone());
    client.get(&rp, &key, Bins::All).await.unwrap();

    // Conflicting write outside the transaction.
    client
        .put(&WritePolicy::default(), &key, &[as_bin!("bin", 2)])
        .await
        .unwrap();

    let err = client.commit(&txn).await.unwrap_err();
    assert!(!err.in_doubt());
    match err.kind() {
        aerospike::ErrorKind::Commit { error_type, .. } => {
            assert_eq!(*error_type, CommitErrorType::VerifyFail);
        }
        other => panic!("expected ErrorKind::Commit, got {other:?}"),
    }
    assert_eq!(txn.state(), TxnState::Aborted);

    let status = client
        .abort(&txn)
        .await
        .expect("abort after a verify failure is allowed");
    assert_eq!(status, AbortStatus::AlreadyAborted);
}

// =============================================================================
// Read-only operate inside a transaction
// =============================================================================

/// An operate whose operations are all reads is a read of the key: the
/// transaction records its version and does not list it as a write.
#[aerospike_macro::test]
async fn txn_read_only_operate_is_recorded_as_a_read() {
    let client = common::client().await;
    skip_if_no_mrt!(&client);

    let ns = common::namespace();
    let set = &common::rand_str(10);
    let key = as_key!(ns, set, &common::rand_str(50));
    client
        .put(&WritePolicy::default(), &key, &[as_bin!("bin", 1i64)])
        .await
        .unwrap();

    let txn = Arc::new(Txn::new());
    let mut policy = WritePolicy::default();
    policy.base_policy.txn = Some(txn.clone());
    client
        .operate(&policy, &key, &[operations::get_bin("bin")])
        .await
        .unwrap();

    let digest = key.digest();
    assert!(txn.get_reads().iter().any(|(k, _)| k.digest() == digest));
    assert!(!txn.get_writes().iter().any(|k| k.digest() == digest));
    assert!(
        !txn.monitor_exists(),
        "a read-only operate must not create the transaction monitor"
    );

    client
        .operate(&policy, &key, &[operations::add(&as_bin!("bin", 1i64))])
        .await
        .unwrap();
    assert!(txn.get_writes().iter().any(|k| k.digest() == digest));
    assert!(txn.monitor_exists(), "a writing operate registers its key");

    client.abort(&txn).await.unwrap();
}

// =============================================================================
// What a transaction learned about a record is checked when it commits
// =============================================================================

/// The commit of `txn` fails at the verify step.
async fn assert_commit_fails_to_verify(client: &aerospike::Client, txn: &Arc<Txn>, what: &str) {
    match client.commit(txn).await {
        Ok(status) => panic!("{what}: the commit went through ({status:?})"),
        Err(err) => match err.kind() {
            aerospike::ErrorKind::Commit { error_type, .. } => {
                assert_eq!(*error_type, CommitErrorType::VerifyFail, "{what}");
            }
            other => panic!("{what}: expected a commit error, got {other:?}"),
        },
    }
}

/// A transaction that read a record and found none has learned that the
/// record is not there. When another client creates the record before the
/// commit, the commit fails: with `get`, `exists`, an `operate` that reads, a
/// `touch` and a batch read.
#[aerospike_macro::test]
async fn txn_that_found_no_record_does_not_commit_once_the_record_is_there() {
    let client = common::client().await;
    skip_if_no_mrt!(&client);
    let ns = common::namespace();
    let set = &common::rand_str(10);

    for what in ["get", "exists", "operate", "touch", "batch"] {
        let key = as_key!(ns, set, &common::rand_str(50));
        let txn = Arc::new(Txn::new());
        let mut rp = ReadPolicy::default();
        rp.base_policy.txn = Some(txn.clone());
        let mut wp = WritePolicy::default();
        wp.base_policy.txn = Some(txn.clone());

        match what {
            "get" => {
                let err = client.get(&rp, &key, Bins::All).await.unwrap_err();
                assert!(err.matches(&[ResultCode::KeyNotFoundError]), "{err}");
            }
            "exists" => assert!(!client.exists(&rp, &key).await.unwrap()),
            "operate" => {
                let err = client.operate(&wp, &key, &[operations::get()]).await.unwrap_err();
                assert!(err.matches(&[ResultCode::KeyNotFoundError]), "{err}");
            }
            "touch" => {
                let err = client.touch(&wp, &key).await.unwrap_err();
                assert!(err.matches(&[ResultCode::KeyNotFoundError]), "{err}");
            }
            _ => {
                // Two keys, so that the batch is not sent as one command.
                let other = as_key!(ns, set, &common::rand_str(50));
                let mut bp = aerospike::BatchPolicy::default();
                bp.base_policy.txn = Some(txn.clone());
                let read = aerospike::BatchReadPolicy::default();
                let mut ops = vec![
                    aerospike::BatchOperation::read(&read, key.clone(), Bins::All),
                    aerospike::BatchOperation::read(&read, other, Bins::All),
                ];
                client.batch(&bp, &mut ops).await.unwrap();
                assert_eq!(ops[0].result_code(), Some(ResultCode::KeyNotFoundError));
            }
        }

        client.put(&WritePolicy::default(), &key, &[as_bin!("bin", 1)]).await.unwrap();

        assert_commit_fails_to_verify(&client, &txn, what).await;
        common::delete_durably(&client, &WritePolicy::default(), &key).await.unwrap();
    }
}

/// A transaction that saw a record with `exists` has read it. When another
/// client changes the record before the commit, the commit fails.
#[aerospike_macro::test]
async fn txn_that_saw_a_record_exists_does_not_commit_once_the_record_changed() {
    let client = common::client().await;
    skip_if_no_mrt!(&client);
    let key = as_key!(common::namespace(), &common::rand_str(10), &common::rand_str(50));
    client.put(&WritePolicy::default(), &key, &[as_bin!("bin", 1)]).await.unwrap();

    let txn = Arc::new(Txn::new());
    let mut rp = ReadPolicy::default();
    rp.base_policy.txn = Some(txn.clone());
    assert!(client.exists(&rp, &key).await.unwrap());

    client.put(&WritePolicy::default(), &key, &[as_bin!("bin", 2)]).await.unwrap();
    assert_commit_fails_to_verify(&client, &txn, "exists").await;
    common::delete_durably(&client, &WritePolicy::default(), &key).await.unwrap();
}

/// A write the server refused because of what the record is has told the
/// transaction what the record is: a create that found the record, an update
/// that found none. When another client changes that before the commit, the
/// commit fails.
#[aerospike_macro::test]
async fn txn_whose_write_was_refused_does_not_commit_once_the_record_changed() {
    let client = common::client().await;
    skip_if_no_mrt!(&client);
    let ns = common::namespace();
    let set = &common::rand_str(10);

    // A create that found the record; the record is then removed.
    let key = as_key!(ns, set, &common::rand_str(50));
    client.put(&WritePolicy::default(), &key, &[as_bin!("bin", 1)]).await.unwrap();
    let txn = Arc::new(Txn::new());
    let mut wp = WritePolicy::default();
    wp.base_policy.txn = Some(txn.clone());
    wp.record_exists_action = aerospike::RecordExistsAction::CreateOnly;
    let err = client.put(&wp, &key, &[as_bin!("bin", 2)]).await.unwrap_err();
    assert!(err.matches(&[ResultCode::KeyExistsError]), "{err}");
    common::delete_durably(&client, &WritePolicy::default(), &key).await.unwrap();
    assert_commit_fails_to_verify(&client, &txn, "a create that found the record").await;

    // An update that found no record; the record is then created.
    let key = as_key!(ns, set, &common::rand_str(50));
    let txn = Arc::new(Txn::new());
    let mut wp = WritePolicy::default();
    wp.base_policy.txn = Some(txn.clone());
    wp.record_exists_action = aerospike::RecordExistsAction::UpdateOnly;
    let err = client.put(&wp, &key, &[as_bin!("bin", 2)]).await.unwrap_err();
    assert!(err.matches(&[ResultCode::KeyNotFoundError]), "{err}");
    client.put(&WritePolicy::default(), &key, &[as_bin!("bin", 1)]).await.unwrap();
    assert_commit_fails_to_verify(&client, &txn, "an update that found no record").await;
    common::delete_durably(&client, &WritePolicy::default(), &key).await.unwrap();
}

/// What a transaction learned still holds at the commit: a record it did not
/// find is still not there, a record that refused its create is unchanged.
/// The commit goes through, and the write it made beside them is kept.
#[aerospike_macro::test]
async fn txn_that_found_no_record_commits_while_nothing_changed() {
    let client = common::client().await;
    skip_if_no_mrt!(&client);
    let ns = common::namespace();
    let set = &common::rand_str(10);
    let missing = as_key!(ns, set, &common::rand_str(50));
    let there = as_key!(ns, set, &common::rand_str(50));
    let written = as_key!(ns, set, &common::rand_str(50));
    client.put(&WritePolicy::default(), &there, &[as_bin!("bin", 1)]).await.unwrap();

    let txn = Arc::new(Txn::new());
    let mut rp = ReadPolicy::default();
    rp.base_policy.txn = Some(txn.clone());
    let mut wp = WritePolicy::default();
    wp.base_policy.txn = Some(txn.clone());

    client.get(&rp, &missing, Bins::All).await.unwrap_err();
    assert!(!client.exists(&rp, &missing).await.unwrap());
    assert!(client.exists(&rp, &there).await.unwrap());
    client.touch(&wp, &missing).await.unwrap_err();
    let mut create = wp.clone();
    create.record_exists_action = aerospike::RecordExistsAction::CreateOnly;
    client.put(&create, &there, &[as_bin!("bin", 2)]).await.unwrap_err();
    client.put(&wp, &written, &[as_bin!("bin", 3)]).await.unwrap();

    assert!(txn.read_exists_for_key(&missing));
    assert!(txn.read_exists_for_key(&there));
    assert_eq!(client.commit(&txn).await.unwrap(), CommitStatus::Ok);
    let record = client.get(&ReadPolicy::default(), &written, Bins::All).await.unwrap();
    assert_eq!(record.bins.get("bin"), Some(&Value::from(3)));
    for key in [&there, &written] {
        common::delete_durably(&client, &WritePolicy::default(), key).await.unwrap();
    }
}
