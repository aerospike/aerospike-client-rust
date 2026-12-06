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

//! Live integration tests for the blocking (sync) client.
//!
//! These are ordinary `#[test]` functions — no async runtime is set up
//! anywhere, which is exactly the point: the sync client must work from
//! plain threaded code (it owns a small fallback runtime internally).
//!
//! A reachable server is required; configure it with `AEROSPIKE_HOSTS`
//! (default `127.0.0.1:3000`) and `AEROSPIKE_USE_SERVICES_ALTERNATE=true`
//! where needed, e.g.:
//!
//! ```text
//! AEROSPIKE_USE_SERVICES_ALTERNATE=true AEROSPIKE_HOSTS=localhost:3100 \
//!     cargo test -p aerospike-sync --test sync_client
//! ```

use std::sync::OnceLock;
use std::time::{SystemTime, UNIX_EPOCH};

use aerospike_sync::{
    as_bin, as_key, as_val, BatchOperation, BatchPolicy, BatchReadPolicy, Bins, Client,
    ClientPolicy, ReadPolicy, ResultCode, Value, WritePolicy,
};

fn namespace() -> String {
    std::env::var("AEROSPIKE_NAMESPACE").unwrap_or_else(|_| "test".to_string())
}

/// Unique set name per test run so parallel/repeated runs don't collide.
fn unique_set(prefix: &str) -> String {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    format!("{prefix}_{nanos:x}")
}

/// One shared client for all tests (the client is thread-safe and the
/// tests run on multiple test threads — exactly the usage pattern the
/// sync facade is for).
fn client() -> &'static Client {
    static CLIENT: OnceLock<Client> = OnceLock::new();
    CLIENT.get_or_init(|| {
        let hosts =
            std::env::var("AEROSPIKE_HOSTS").unwrap_or_else(|_| "127.0.0.1:3000".to_string());
        let policy = ClientPolicy {
            use_services_alternate: std::env::var("AEROSPIKE_USE_SERVICES_ALTERNATE")
                .map(|v| v.eq_ignore_ascii_case("true") || v == "1")
                .unwrap_or(false),
            ..ClientPolicy::default()
        };
        Client::new(&policy, &hosts).unwrap_or_else(|e| {
            panic!("sync tests: could not connect to AEROSPIKE_HOSTS={hosts}: {e}")
        })
    })
}

#[test]
fn connects_and_sees_the_cluster() {
    let client = client();
    assert!(client.is_connected());
    let names = client.node_names();
    assert!(!names.is_empty(), "expected at least one node");
}

#[test]
fn kv_roundtrip() {
    let client = client();
    let ns = namespace();
    let set = unique_set("sync_kv");
    let wpolicy = WritePolicy::default();
    let rpolicy = ReadPolicy::default();
    let key = as_key!(&ns, &set, 1);

    // put + get
    client
        .put(
            &wpolicy,
            &key,
            &[as_bin!("int", 42), as_bin!("str", "hello")],
        )
        .unwrap();
    let record = client.get(&rpolicy, &key, Bins::All).unwrap();
    assert_eq!(record.bins.get("int"), Some(&as_val!(42)));
    assert_eq!(record.bins.get("str"), Some(&as_val!("hello")));

    // single-bin projection
    let record = client.get(&rpolicy, &key, Bins::from(["str"])).unwrap();
    assert_eq!(record.bins.len(), 1);
    assert_eq!(record.bins.get("str"), Some(&as_val!("hello")));

    // exists / touch / add / append
    assert!(client.exists(&rpolicy, &key).unwrap());
    client.touch(&wpolicy, &key).unwrap();
    client.add(&wpolicy, &key, &[as_bin!("int", 8)]).unwrap();
    client
        .append(&wpolicy, &key, &[as_bin!("str", " world")])
        .unwrap();
    let record = client.get(&rpolicy, &key, Bins::All).unwrap();
    assert_eq!(record.bins.get("int"), Some(&as_val!(50)));
    assert_eq!(record.bins.get("str"), Some(&as_val!("hello world")));

    // delete: true (existed), then a get returns KeyNotFoundError
    assert!(client.delete(&wpolicy, &key).unwrap());
    assert!(!client.exists(&rpolicy, &key).unwrap());
    let err = client.get(&rpolicy, &key, Bins::All).unwrap_err();
    assert_eq!(
        err.server_result_code(),
        Some(ResultCode::KeyNotFoundError),
        "unexpected error: {err}"
    );
}

#[test]
fn operate_combines_write_and_read() {
    use aerospike_sync::operations;

    let client = client();
    let ns = namespace();
    let set = unique_set("sync_ops");
    let key = as_key!(&ns, &set, "op-key");
    let wpolicy = WritePolicy::default();

    let counter = as_bin!("counter", 5);
    let ops = [operations::add(&counter), operations::get_bin("counter")];
    client
        .put(&wpolicy, &key, &[as_bin!("counter", 10)])
        .unwrap();
    let record = client.operate(&wpolicy, &key, &ops).unwrap();
    assert_eq!(record.results, Some(vec![Value::Nil, as_val!(15)]));
    assert_eq!(
        record.bins.get("counter"),
        Some(&Value::MultiResult(vec![Value::Nil, as_val!(15)]))
    );
}

#[test]
fn batch_reads_return_all_records_in_order() {
    let client = client();
    let ns = namespace();
    let set = unique_set("sync_batch");
    let wpolicy = WritePolicy::default();
    const COUNT: i64 = 25;

    for i in 0..COUNT {
        let key = as_key!(&ns, &set, i);
        client.put(&wpolicy, &key, &[as_bin!("i", i)]).unwrap();
    }

    let brp = BatchReadPolicy::default();
    // Every existing key plus one that doesn't exist.
    let mut ops: Vec<BatchOperation> = (0..COUNT)
        .map(|i| BatchOperation::read(&brp, as_key!(&ns, &set, i), Bins::All))
        .collect();
    ops.push(BatchOperation::read(
        &brp,
        as_key!(&ns, &set, "missing"),
        Bins::All,
    ));

    client.batch(&BatchPolicy::default(), &mut ops).unwrap();
    assert_eq!(ops.len(), COUNT as usize + 1);
    for (i, op) in ops.iter().take(COUNT as usize).enumerate() {
        let record = op
            .record()
            .unwrap_or_else(|| panic!("batch record {i} missing"));
        assert_eq!(record.bins.get("i"), Some(&as_val!(i as i64)));
    }
    assert!(
        ops[COUNT as usize].record().is_none(),
        "missing key must have no record"
    );
}

#[test]
fn batch_foreach_reports_all_rows() {
    let client = client();
    let ns = namespace();
    let set = unique_set("sync_bforeach");
    let wpolicy = WritePolicy::default();
    const COUNT: usize = 20;
    for i in 0..COUNT {
        let key = as_key!(&ns, &set, i as i64);
        client
            .put(&wpolicy, &key, &[as_bin!("i", i as i64)])
            .unwrap();
    }
    let brp = BatchReadPolicy::default();
    let mut ops: Vec<BatchOperation> = (0..COUNT)
        .map(|i| BatchOperation::read(&brp, as_key!(&ns, &set, i as i64), Bins::All))
        .collect();
    ops.push(BatchOperation::read(
        &brp,
        as_key!(&ns, &set, "missing"),
        Bins::All,
    ));

    let seen = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
    let s = seen.clone();
    client
        .batch_foreach(&BatchPolicy::default(), &mut ops, move |idx, row| {
            s.lock().unwrap().push((idx, row.record.is_some()));
            true
        })
        .unwrap();
    let mut seen = seen.lock().unwrap().clone();
    seen.sort();
    assert_eq!(seen.len(), COUNT + 1);
    assert!(seen[..COUNT]
        .iter()
        .enumerate()
        .all(|(i, (idx, found))| *idx == i && *found));
    assert_eq!(seen[COUNT], (COUNT, false));
}

#[test]
fn query_streams_all_records() {
    use aerospike_sync::{PartitionFilter, QueryPolicy, Statement};

    let client = client();
    let ns = namespace();
    let set = unique_set("sync_query");
    let wpolicy = WritePolicy::default();
    const COUNT: i64 = 1000;

    for i in 0..COUNT {
        let key = as_key!(&ns, &set, i);
        client.put(&wpolicy, &key, &[as_bin!("i", i)]).unwrap();
    }

    // Filterless query (scan) over the set, consumed through the
    // blocking Recordset iterator — the sync client's query API.
    let stmt = Statement::new(&ns, &set, Bins::All);
    let recordset = client
        .query(&QueryPolicy::default(), PartitionFilter::all(), stmt)
        .unwrap();

    let mut total = 0i64;
    let mut count = 0usize;
    for result in &*recordset {
        let record = result.unwrap();
        if let Some(Value::Int(i)) = record.bins.get("i") {
            total += i;
        }
        count += 1;
    }
    assert_eq!(count, COUNT as usize);
    assert_eq!(total, COUNT * (COUNT - 1) / 2);
}

#[test]
fn dropping_recordset_mid_iteration_is_safe() {
    use aerospike_sync::{PartitionFilter, QueryPolicy, Statement};

    // Abandoning a query early: with a small record queue the workers
    // are still pushing when the consumer walks away; the closed channel
    // must fail their sends fast (previously they could await forever on
    // a full queue). The client must remain usable afterwards.
    let client = client();
    let ns = namespace();
    let set = unique_set("sync_qdrop");
    let wpolicy = WritePolicy::default();
    const COUNT: i64 = 200;

    for i in 0..COUNT {
        let key = as_key!(&ns, &set, i);
        client.put(&wpolicy, &key, &[as_bin!("i", i)]).unwrap();
    }

    let qp = QueryPolicy {
        record_queue_size: 4, // keep workers blocked on a full queue
        ..QueryPolicy::default()
    };
    let stmt = Statement::new(&ns, &set, Bins::All);
    let recordset = client.query(&qp, PartitionFilter::all(), stmt).unwrap();

    let mut taken = 0;
    for result in &*recordset {
        result.unwrap();
        taken += 1;
        if taken == 2 {
            break; // abandon mid-stream
        }
    }
    drop(recordset);

    // Follow-up op proves nothing wedged.
    let key = as_key!(&ns, &set, 0);
    let record = client.get(&ReadPolicy::default(), &key, Bins::All).unwrap();
    assert_eq!(record.bins.get("i"), Some(&as_val!(0)));
}

#[test]
fn path_select_loop_survives_repeated_server_rejections() {
    // Regression repro turned test: looping `operate(select_by_path
    // VALUE, all_children)` through the blocking client — alternating a
    // select the server REJECTS every time (path select on a scalar bin)
    // with one it accepts (same select on a map bin) — must complete all
    // iterations. The original report was a wedge where not even the
    // policy timeouts fired, because the timers lived on the same starved
    // executor as the command. A watchdog thread turns a wedge into a
    // test failure instead of a hung test run.
    use std::collections::HashMap;

    use aerospike_sync::operations::cdt_context::ctx_all_children;
    use aerospike_sync::operations::path::{select_by_path, SelectFlag};

    const ITERATIONS: usize = 200;

    let (done_tx, done_rx) = std::sync::mpsc::channel();
    std::thread::spawn(move || {
        let client = client();
        let ns = namespace();
        let set = unique_set("sync_path_neg");
        let key = as_key!(&ns, &set, "hang_probe_neg");

        // Same policy shape as the repro: generous request timeouts that
        // must never be what saves us.
        let wp = {
            let mut wp = WritePolicy::default();
            wp.base_policy.total_timeout = 10_000;
            wp.base_policy.socket_timeout = 10_000;
            wp
        };

        // Seed a scalar bin "s" (the negative target) and a small string
        // map bin "m" (the positive target).
        let mut map: HashMap<Value, Value> = HashMap::new();
        map.insert(as_val!("a"), as_val!("open"));
        map.insert(as_val!("b"), as_val!("close"));
        map.insert(as_val!("c"), as_val!("open"));
        client
            .put(&wp, &key, &[as_bin!("s", 1), as_bin!("m", map)])
            .expect("seed put failed");

        for i in 0..ITERATIONS {
            // Negative path: a select on a scalar bin is rejected by the
            // server — every iteration must return an error, not wedge.
            let ctx = vec![ctx_all_children()];
            let op = select_by_path("s", SelectFlag::VALUE, &ctx);
            let err = client
                .operate(&wp, &key, &[op])
                .expect_err("select on a scalar bin must be rejected");
            assert!(
                err.server_result_code().is_some(),
                "iter {i}: expected a server rejection, got: {err}"
            );

            // Positive path: the same select on the map bin succeeds.
            let ctx = vec![ctx_all_children()];
            let op = select_by_path("m", SelectFlag::VALUE, &ctx);
            let record = client
                .operate(&wp, &key, &[op])
                .unwrap_or_else(|e| panic!("iter {i}: map select failed: {e}"));
            assert!(record.bins.contains_key("m"), "iter {i}: missing bin");
        }
        let _ = done_tx.send(());
    });

    // Wedge guard: the loop is a few hundred fast round trips; if it
    // hasn't finished well within this window, the hang reproduced.
    done_rx
        .recv_timeout(std::time::Duration::from_secs(120))
        .expect("path-select loop wedged: no completion within 120s");
}

#[cfg(feature = "rt-tokio")]
#[test]
fn works_from_inside_a_tokio_runtime_too() {
    // Regression guard for the `block_on` shim: calling the blocking
    // client from within a multi-thread tokio runtime must not panic
    // ("cannot block the current thread from within a runtime") and must
    // not bind the client's background tasks to the caller's runtime —
    // the client futures run on the crate's dedicated runtime via
    // `block_in_place`.
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap();
    rt.block_on(async {
        tokio::task::spawn(async {
            let client = client();
            let ns = namespace();
            let set = unique_set("sync_in_rt");
            let key = as_key!(&ns, &set, 1);
            client
                .put(&WritePolicy::default(), &key, &[as_bin!("x", 1)])
                .unwrap();
            let record = client.get(&ReadPolicy::default(), &key, Bins::All).unwrap();
            assert_eq!(record.bins.get("x"), Some(&as_val!(1)));
        })
        .await
        .unwrap();
    });
}

/// One write and one read of it, from wherever the caller stands.
#[cfg(feature = "rt-tokio")]
fn write_and_read(prefix: &str) {
    let client = client();
    let ns = namespace();
    let set = unique_set(prefix);
    let key = as_key!(&ns, &set, 1);
    client.put(&WritePolicy::default(), &key, &[as_bin!("x", 1)]).unwrap();
    let record = client.get(&ReadPolicy::default(), &key, Bins::All).unwrap();
    assert_eq!(record.bins.get("x"), Some(&as_val!(1)));
}

/// The thread of a blocking task has the handle of its runtime and is not
/// one of its workers.
#[cfg(feature = "rt-tokio")]
#[test]
fn works_from_a_blocking_task_of_either_runtime() {
    let rt = tokio::runtime::Builder::new_multi_thread().worker_threads(2).enable_all().build().unwrap();
    rt.block_on(async {
        tokio::task::spawn_blocking(|| write_and_read("sync_in_blocking")).await.unwrap();
    });
    let rt = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
    rt.block_on(async {
        write_and_read("sync_in_current");
        tokio::task::spawn_blocking(|| write_and_read("sync_in_blocking")).await.unwrap();
    });
}

/// The hook of a batch runs on the runtime of the client: a call made from
/// it is made from inside that runtime.
#[cfg(feature = "rt-tokio")]
#[test]
fn works_from_the_hook_of_a_batch() {
    let client = client();
    let ns = namespace();
    let set = unique_set("sync_in_hook");
    let read = BatchReadPolicy::default();
    let mut ops: Vec<BatchOperation> =
        (0..4).map(|id| BatchOperation::read(&read, as_key!(&ns, &set, id), Bins::All)).collect();
    let seen = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let count = seen.clone();
    client
        .batch_foreach(&BatchPolicy::default(), &mut ops, move |_, _| {
            write_and_read("sync_in_hook");
            count.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            true
        })
        .unwrap();
    assert_eq!(seen.load(std::sync::atomic::Ordering::SeqCst), 4);
}

#[cfg(feature = "rt-async-std")]
#[test]
fn works_from_inside_an_async_std_task_too() {
    // async-std counterpart: calling the blocking client from within an
    // async-std context must work; `spawn_blocking` is the sanctioned
    // way to run blocking code from an async-std task.
    async_std::task::block_on(async {
        async_std::task::spawn_blocking(|| {
            let client = client();
            let ns = namespace();
            let set = unique_set("sync_in_astd");
            let key = as_key!(&ns, &set, 1);
            client
                .put(&WritePolicy::default(), &key, &[as_bin!("x", 1)])
                .unwrap();
            let record = client.get(&ReadPolicy::default(), &key, Bins::All).unwrap();
            assert_eq!(record.bins.get("x"), Some(&as_val!(1)));
        })
        .await;
    });
}

#[test]
fn background_task_waits_blocking() {
    use aerospike_sync::task::Status;
    use aerospike_sync::{operations, Bins, Statement};
    use std::time::Duration;

    let client = client();
    let ns = namespace();
    let set = unique_set("sync_task");
    let wpolicy = WritePolicy::default();
    for i in 0..5i64 {
        client
            .put(&wpolicy, &as_key!(&ns, &set, i), &[as_bin!("i", i)])
            .unwrap();
    }

    let mut stmt = Statement::new(&ns, &set, Bins::All);
    stmt.set_operations([operations::put(&as_bin!("tag", 1))]);
    let task = client.query_operate(&wpolicy, stmt).unwrap();
    let status = task
        .wait_till_complete(Some(Duration::from_secs(30)))
        .unwrap();
    assert_eq!(status, Status::Complete);
    assert_eq!(task.query_status().unwrap(), Status::Complete);

    let record = client
        .get(&aerospike_sync::ReadPolicy::default(), &as_key!(&ns, &set, 0i64), Bins::All)
        .unwrap();
    assert_eq!(record.bins.get("tag"), Some(&aerospike_sync::Value::Int(1)));
}

#[test]
fn query_foreach_handle_waits_blocking() {
    use aerospike_sync::{Bins, PartitionFilter, QueryPolicy, Statement};
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Arc;

    let client = client();
    let ns = namespace();
    let set = unique_set("sync_qforeach");
    let wpolicy = WritePolicy::default();
    const COUNT: usize = 200;
    for i in 0..COUNT as i64 {
        client
            .put(&wpolicy, &as_key!(&ns, &set, i), &[as_bin!("i", i)])
            .unwrap();
    }

    let seen = Arc::new(AtomicUsize::new(0));
    let counter = seen.clone();
    let stmt = Statement::new(&ns, &set, Bins::All);
    let mut handle = client
        .query_foreach(&QueryPolicy::default(), PartitionFilter::all(), stmt, move |record| {
            record.unwrap();
            counter.fetch_add(1, Ordering::SeqCst);
            true
        })
        .unwrap();
    handle.wait().unwrap();
    assert!(!handle.is_active());
    assert_eq!(seen.load(Ordering::SeqCst), COUNT);
    assert!(handle.partition_filter().is_some());
}
