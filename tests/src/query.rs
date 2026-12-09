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

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

use futures::stream::StreamExt;

use crate::common;

use aerospike::query::{Filter, PartitionFilter};
use aerospike::Task;
use aerospike::*;
use aerospike_rt::time::{Duration, Instant};

const EXPECTED: usize = 1000;

async fn create_test_set(client: &Client, no_records: usize) -> String {
    let namespace = common::namespace();
    let set_name = common::rand_str(10);

    let wpolicy = WritePolicy::default();
    let apolicy = AdminPolicy::default();
    for i in 0..no_records as i64 {
        let key = as_key!(namespace, &set_name, i);
        let wbin1 = as_bin!("bin", i);
        let wbin2 = as_bin!("bin2", "hello");
        let wbin3 = as_bin!("extra", "extra");
        let bins = vec![wbin1, wbin2, wbin3];
        common::delete_durably(client, &wpolicy, &key)
            .await
            .unwrap();
        client.put(&wpolicy, &key, &bins).await.unwrap();
    }

    let index_name = format!("{}_{}_{}", namespace, set_name, "bin");
    let _index_guard = common::lock_index_ops().await;
    let task = client
        .create_index_on_bin(
            &apolicy,
            namespace,
            &set_name,
            "bin",
            &index_name,
            IndexType::Numeric,
            CollectionIndexType::Default,
            None,
        )
        .await
        .expect("Failed to create index");
    task.wait_till_complete(None).await.unwrap();

    set_name
}

/// Whether every node of the cluster serves Top-K (server 8.2.1).
fn cluster_supports_top_k(client: &Client) -> bool {
    client
        .nodes()
        .iter()
        .all(|node| node.version().supports_query_top_k())
}

/// A client for a Top-K test, or `None` when a node lacks Top-K support,
/// which makes the test a no-op.
async fn top_k_client() -> Option<Client> {
    let client = common::client().await;
    if cluster_supports_top_k(&client) {
        Some(client)
    } else {
        client.close().await.unwrap();
        None
    }
}

/// Runs a Top-K statement and returns the `id` bin of each record, in the
/// order the client delivered them.
async fn ranked_ids(client: &Client, statement: Statement) -> Vec<i64> {
    client
        .query(&QueryPolicy::default(), PartitionFilter::all(), statement)
        .await
        .unwrap()
        .into_stream()
        .map(|result| match result.unwrap().bins["id"] {
            Value::Int(id) => id,
            ref value => panic!("expected integer id, got {value:?}"),
        })
        .collect()
        .await
}

#[aerospike_macro::test]
async fn query_top_k_pushdown_returns_ordered_results() {
    let _jobs = common::top_k_jobs().await;
    let Some(client) = top_k_client().await else {
        return;
    };
    let namespace = common::namespace();
    let set_name = common::rand_str(10);
    let write_policy = WritePolicy::default();

    const COUNT: i64 = 100;
    for score in 1..=COUNT {
        let key = as_key!(namespace, &set_name, score);
        client
            .put(&write_policy, &key, &[as_bin!("score", score)])
            .await
            .unwrap();
    }

    async fn query_scores(
        client: &Client,
        namespace: &str,
        set_name: &str,
        direction: Order,
        k: u32,
    ) -> Vec<i64> {
        let mut statement = Statement::new(namespace, set_name, Bins::from(["score"]));
        statement.set_order_by("score", OrderByType::Integer, direction);
        statement.set_top_k(k);

        client
            .query(&QueryPolicy::default(), PartitionFilter::all(), statement)
            .await
            .unwrap()
            .into_stream()
            .map(|result| match result.unwrap().bins["score"] {
                Value::Int(score) => score,
                ref value => panic!("expected integer score, got {value:?}"),
            })
            .collect()
            .await
    }

    for direction in [Order::Asc, Order::Desc] {
        for k in [1u32, 5, 25] {
            let scores = query_scores(&client, namespace, &set_name, direction, k).await;

            let expected: Vec<i64> = match direction {
                Order::Asc => (1..=k as i64).collect(),
                Order::Desc => (COUNT - k as i64 + 1..=COUNT).rev().collect(),
            };

            assert_eq!(scores, expected, "pushdown {direction:?} k={k}");
            assert_eq!(scores.len(), k as usize);
        }
    }
    client.close().await.unwrap();
}

#[aerospike_macro::test]
async fn query_top_k_pushdown_handles_nan_and_nil_double_keys() {
    let _jobs = common::top_k_jobs().await;
    let Some(client) = top_k_client().await else {
        return;
    };
    let namespace = common::namespace();
    let set_name = common::rand_str(10);
    let write_policy = WritePolicy::default();

    for (id, score) in [
        (0i64, Some(1.0f64)),
        (1, Some(2.0)),
        (2, Some(3.0)),
        (3, Some(f64::NAN)),
    ] {
        let key = as_key!(namespace, &set_name, id);
        client
            .put(
                &write_policy,
                &key,
                &[as_bin!("id", id), as_bin!("score", score.unwrap())],
            )
            .await
            .unwrap();
    }
    let key = as_key!(namespace, &set_name, 4i64);
    client
        .put(&write_policy, &key, &[as_bin!("id", 4i64)])
        .await
        .unwrap();

    async fn query_ids(client: &Client, namespace: &str, set_name: &str) -> Vec<i64> {
        let mut statement = Statement::new(namespace, set_name, Bins::from(["id", "score"]));
        statement.set_order_by("score", OrderByType::Double, Order::Asc);
        statement.set_top_k(5);

        client
            .query(&QueryPolicy::default(), PartitionFilter::all(), statement)
            .await
            .unwrap()
            .into_stream()
            .map(|result| match result.unwrap().bins["id"] {
                Value::Int(id) => id,
                ref value => panic!("expected integer id, got {value:?}"),
            })
            .collect()
            .await
    }

    let ids = query_ids(&client, namespace, &set_name).await;

    assert_eq!(ids, vec![0, 1, 2, 3, 4]);
    client.close().await.unwrap();
}

#[aerospike_macro::test]
async fn query_timeout() {
    let client = common::client().await;
    let namespace = common::namespace();
    let set_name = create_test_set(&client, EXPECTED).await;
    let mut qpolicy = QueryPolicy::default();
    qpolicy.base_policy.total_timeout = 5;
    qpolicy.base_policy.socket_timeout = 5;
    // The server paces the query at one record a second, so it cannot
    // finish inside the timeout however little the namespace holds. Left to
    // run at full speed, a query over this set can complete in under 5 ms
    // on a freshly truncated namespace, and then nothing times out.
    qpolicy.records_per_second = 1;

    // Filter Query
    let statement = Statement::new(namespace, &set_name, Bins::All);
    let pf = PartitionFilter::all();

    let start = Instant::now();
    let rs = client.query(&qpolicy, pf, statement).await.unwrap();
    let mut rs = rs.into_stream();
    let mut timed_out = false;
    while let Some(res) = rs.next().await {
        match res {
            Ok(_) => (),
            Err(e) if matches!(e.kind(), aerospike::ErrorKind::Timeout) => timed_out = true,
            Err(err) => panic!("{:?}", err),
        }
    }
    let duration = start.elapsed();

    // The real assertion is that the query timed out. The duration bound only
    // guards against the client ignoring the timeout and running to completion;
    // keep it generous so it holds on slow/loaded CI runners and coarser-timer
    // runtimes (a 2x-of-5ms bound is below the timing floor there).
    let expected_duration = Duration::from_secs(5);
    assert!(duration < expected_duration);
    assert!(timed_out);

    client.close().await.unwrap();
}

#[aerospike_macro::test]
async fn query_single_consumer_no_setname() {
    let client = common::client().await;
    let namespace = common::namespace();
    let set_name = "";
    let mut qpolicy = QueryPolicy::default();
    qpolicy.expected_duration = QueryDuration::Long;

    // Filter Query
    let statement = Statement::new(namespace, set_name, Bins::All);
    let pf = PartitionFilter::all();
    let rs = client.query(&qpolicy, pf, statement).await.unwrap();
    let mut count = 0;
    let mut rs = rs.into_stream();
    while let Some(res) = rs.next().await {
        match res {
            Ok(_) => {
                count += 1;
            }
            Err(err) => panic!("{:?}", err),
        }
    }
    assert!(count > 0);

    client.close().await.unwrap();
}

/// A query whose client is dropped before its records are read: the records
/// are the caller's still. The cluster is not closed under the query while
/// the query holds it, for as many tend cycles as the reading takes.
#[aerospike_macro::test]
async fn query_is_read_to_its_end_after_its_client_is_dropped() {
    common::ensure_clean_namespace();
    let mut policy = common::client_policy().clone();
    policy.tend_interval = 250;
    let client = Client::new(&policy, &common::hosts()).await.unwrap();
    let namespace = common::namespace();
    let set_name = common::rand_str(10);
    let blob = "x".repeat(4000);
    let total = 3000;
    for id in 0..total {
        let key = as_key!(namespace, &set_name, id);
        client.put(&WritePolicy::default(), &key, &[as_bin!("blob", blob.as_str())]).await.unwrap();
    }

    let mut qpolicy = QueryPolicy::default();
    qpolicy.record_queue_size = 8;
    let statement = Statement::new(namespace, &set_name, Bins::All);
    let rs = client.query(&qpolicy, PartitionFilter::all(), statement).await.unwrap();
    drop(client);
    aerospike_rt::sleep(Duration::from_millis(1000)).await;

    let mut count = 0;
    let mut rs = rs.into_stream();
    while let Some(res) = rs.next().await {
        res.expect("the query is cut by the drop of its client");
        count += 1;
    }
    assert_eq!(count, total);
}

#[aerospike_macro::test]
async fn query_single_consumer() {
    let client = common::client().await;
    let namespace = common::namespace();
    let set_name = create_test_set(&client, EXPECTED).await;
    let mut qpolicy = QueryPolicy::default();
    qpolicy.expected_duration = QueryDuration::Short;

    // Filter Query
    let mut statement = Statement::new(namespace, &set_name, Bins::All);
    statement.set_filter(Filter::equal("bin", 1));
    let pf = PartitionFilter::all();
    let rs = client.query(&qpolicy, pf, statement).await.unwrap();
    let mut count = 0;
    let mut rs = rs.into_stream();
    while let Some(res) = rs.next().await {
        match res {
            Ok(rec) => {
                assert_eq!(rec.bins["bin"], as_val!(1));
                count += 1;
            }
            Err(err) => panic!("{:?}", err),
        }
    }
    assert_eq!(count, 1);

    // Range Query
    let mut statement = Statement::new(namespace, &set_name, Bins::All);
    statement.set_filter(Filter::range("bin", 0, 9));
    let pf = PartitionFilter::all();
    let rs = client.query(&qpolicy, pf, statement).await.unwrap();
    let mut count = 0;
    let mut rs = rs.into_stream();
    while let Some(res) = rs.next().await {
        match res {
            Ok(rec) => {
                count += 1;
                let v = i64::try_from(&rec.bins["bin"]).unwrap();
                assert!(v >= 0);
                assert!(v < 10);
            }
            Err(err) => panic!("{:?}", err),
        }
    }
    assert_eq!(count, 10);

    client.close().await.unwrap();
}

#[aerospike_macro::test]
async fn query_single_consumer_with_cursor() {
    let client = common::client().await;
    let namespace = common::namespace();
    let set_name = create_test_set(&client, EXPECTED).await;
    let mut qpolicy = QueryPolicy::default();
    qpolicy.expected_duration = QueryDuration::Short;

    let mut pf = PartitionFilter::all();
    let mut count = 0;
    while !pf.done() {
        // Filter Query
        let mut statement = Statement::new(namespace, &set_name, Bins::All);
        statement.set_filter(Filter::equal("bin", 1));
        let rs = client.query(&qpolicy, pf, statement).await.unwrap();
        let mut rs = rs.into_stream();
        while let Some(res) = rs.next().await {
            match res {
                Ok(rec) => {
                    assert_eq!(rec.bins["bin"], as_val!(1));
                    count += 1;
                }
                Err(err) => panic!("{:?}", err),
            }
        }
        pf = rs.partition_filter().unwrap();
    }
    assert_eq!(count, 1);

    let mut pf = PartitionFilter::all();
    let mut iter = 0;
    count = 0;
    qpolicy.max_records = 1;
    while !pf.done() {
        iter += 1;
        // Range Query
        let mut statement = Statement::new(namespace, &set_name, Bins::Some(vec!["bin".into()]));
        statement.set_filter(Filter::range("bin", 0, 9));
        let rs = client.query(&qpolicy, pf, statement).await.unwrap();
        let mut rs = rs.into_stream();
        while let Some(res) = rs.next().await {
            match res {
                Ok(rec) => {
                    count += 1;
                    let v = i64::try_from(&rec.bins["bin"]).unwrap();
                    assert!(v >= 0);
                    assert!(v < 10);
                }
                Err(err) => panic!("{:?}", err),
            }
        }
        pf = rs.partition_filter().unwrap();
    }
    assert_eq!(count, 10);
    assert_eq!(iter, 11);

    let mut pf = PartitionFilter::all();
    qpolicy.max_records = (EXPECTED / 3) as u64;
    iter = 0;
    count = 0;
    while !pf.done() {
        iter += 1;
        // Range Query
        let statement = Statement::new(namespace, &set_name, Bins::Some(vec!["bin".into()]));
        let rs = client.query(&qpolicy, pf, statement).await.unwrap();
        let mut rs = rs.into_stream();
        while let Some(res) = rs.next().await {
            match res {
                Ok(rec) => {
                    count += 1;
                    rec.bins.get("bin").unwrap(); // must exists
                }
                Err(err) => panic!("{:?}", err),
            }
        }
        pf = rs.partition_filter().unwrap();
    }
    assert_eq!(count, EXPECTED);
    assert_eq!(iter, 4);

    client.close().await.unwrap();
}

/// The callback API delivers every record exactly once and `wait()` observes
/// completion: no channel, no buffering, commit-as-invoked.
#[aerospike_macro::test]
async fn query_foreach_delivers_all_exactly_once() {
    let client = common::singleton_client().await;
    let namespace = common::namespace();
    let set_name = create_test_set(client, EXPECTED).await;

    let count = Arc::new(AtomicUsize::new(0));
    let seen = Arc::new(std::sync::Mutex::new(std::collections::HashSet::new()));
    let (c, s) = (count.clone(), seen.clone());

    let stmt = Statement::new(namespace, &set_name, Bins::All);
    let mut handle = client
        .query_foreach(
            &QueryPolicy::default(),
            PartitionFilter::all(),
            stmt,
            move |res| {
                let (s, c) = (s.clone(), c.clone());
                async move {
                    let rec = res.unwrap();
                    s.lock().unwrap().insert(rec.key.as_ref().unwrap().digest());
                    c.fetch_add(1, Ordering::Relaxed);
                    true
                }
            },
        )
        .await
        .unwrap();

    handle.wait().await.unwrap();
    // Exactly-once is unconditional for the callback API: delivery and
    // cursor-commit are atomic on the node task.
    assert_eq!(count.load(Ordering::Relaxed), EXPECTED);
    assert_eq!(seen.lock().unwrap().len(), EXPECTED);
}

/// Aborting from inside the callback (returning `false`), then resuming from
/// the handle's cursor, is exactly-once end to end: the cursor points at the
/// last invoked record, so nothing is lost and nothing is re-delivered.
#[aerospike_macro::test]
async fn query_foreach_abort_and_resume_exactly_once() {
    let client = common::singleton_client().await;
    let namespace = common::namespace();
    let set_name = create_test_set(client, EXPECTED).await;

    let count = Arc::new(AtomicUsize::new(0));
    let seen = Arc::new(std::sync::Mutex::new(std::collections::HashSet::new()));

    let mut pf = PartitionFilter::all();
    let mut rounds = 0usize;
    loop {
        rounds += 1;
        assert!(rounds <= 50, "resume loop did not converge");

        let (c, s) = (count.clone(), seen.clone());
        let stmt = Statement::new(namespace, &set_name, Bins::All);
        let mut handle = client
            .query_foreach(&QueryPolicy::default(), pf, stmt, move |res| {
                let (s, c) = (s.clone(), c.clone());
                async move {
                    let rec = res.unwrap();
                    s.lock().unwrap().insert(rec.key.as_ref().unwrap().digest());
                    // Yield once so the callback really does suspend the
                    // node stream mid-record before the commit.
                    aerospike_rt::task::yield_now().await;
                    // Abort after every 100th record of this attempt.
                    c.fetch_add(1, Ordering::Relaxed) % 100 != 99
                }
            })
            .await
            .unwrap();
        handle.wait().await.unwrap();

        pf = handle.partition_filter().unwrap();
        if pf.done() {
            break;
        }
    }

    assert_eq!(
        seen.lock().unwrap().len(),
        EXPECTED,
        "records lost across abort/resume"
    );
    assert_eq!(
        count.load(Ordering::Relaxed),
        EXPECTED,
        "duplicate deliveries"
    );
}

/// External cancellation through the handle, then resume: same exactly-once
/// contract as the in-callback abort.
#[aerospike_macro::test]
async fn query_foreach_cancel_and_resume_exactly_once() {
    let client = common::singleton_client().await;
    let namespace = common::namespace();
    let set_name = create_test_set(client, EXPECTED).await;

    let count = Arc::new(AtomicUsize::new(0));
    let seen = Arc::new(std::sync::Mutex::new(std::collections::HashSet::new()));

    // First pass: cancel from outside as soon as some records arrived.
    let (c, s) = (count.clone(), seen.clone());
    let stmt = Statement::new(namespace, &set_name, Bins::All);
    let mut handle = client
        .query_foreach(
            &QueryPolicy::default(),
            PartitionFilter::all(),
            stmt,
            move |res| {
                let (s, c) = (s.clone(), c.clone());
                async move {
                    let rec = res.unwrap();
                    s.lock().unwrap().insert(rec.key.as_ref().unwrap().digest());
                    c.fetch_add(1, Ordering::Relaxed);
                    true
                }
            },
        )
        .await
        .unwrap();
    while count.load(Ordering::Relaxed) == 0 && handle.is_active() {
        aerospike_rt::sleep(Duration::from_millis(1)).await;
    }
    handle.cancel();
    assert!(!handle.is_active());
    handle.wait().await.unwrap();
    let mut pf = handle.partition_filter().unwrap();

    // Resume to completion.
    let mut rounds = 0usize;
    while !pf.done() {
        rounds += 1;
        assert!(rounds <= 50, "resume loop did not converge");
        let (c, s) = (count.clone(), seen.clone());
        let stmt = Statement::new(namespace, &set_name, Bins::All);
        let mut handle = client
            .query_foreach(&QueryPolicy::default(), pf, stmt, move |res| {
                let (s, c) = (s.clone(), c.clone());
                async move {
                    let rec = res.unwrap();
                    s.lock().unwrap().insert(rec.key.as_ref().unwrap().digest());
                    c.fetch_add(1, Ordering::Relaxed);
                    true
                }
            })
            .await
            .unwrap();
        handle.wait().await.unwrap();
        pf = handle.partition_filter().unwrap();
    }

    assert_eq!(
        seen.lock().unwrap().len(),
        EXPECTED,
        "records lost across cancel/resume"
    );
    assert_eq!(
        count.load(Ordering::Relaxed),
        EXPECTED,
        "duplicate deliveries"
    );
}

/// The secondary-index flavour of the mid-stream-cancel no-loss contract:
/// an si-query resume needs the bval alongside the digest, and both must
/// reflect the last record the consumer *took*, not the last one fetched.
#[aerospike_macro::test]
async fn query_si_cancel_midway_resumes_without_loss() {
    let client = common::client().await;
    let namespace = common::namespace();
    let set_name = create_test_set(&client, EXPECTED).await;

    let mut qpolicy = QueryPolicy::default();
    qpolicy.max_records = 200;

    let mut pf = PartitionFilter::all();
    let mut seen = std::collections::HashSet::new();
    let mut rounds = 0usize;
    while !pf.done() {
        rounds += 1;
        assert!(rounds <= 100, "resume loop did not converge");

        let mut stmt = Statement::new(namespace, &set_name, Bins::Some(vec!["bin".into()]));
        stmt.set_filter(Filter::range("bin", 0, EXPECTED as i64));
        let rs = client.query(&qpolicy, pf, stmt).await.unwrap();
        let mut stream = rs.clone().into_stream();
        let mut got = 0usize;
        while got < 100 {
            match stream.next().await {
                Some(Ok(rec)) => {
                    seen.insert(rec.key.as_ref().unwrap().digest());
                    got += 1;
                }
                Some(Err(err)) => panic!("{err:?}"),
                None => break,
            }
        }
        drop(stream);
        rs.close();
        pf = rs.partition_filter().unwrap();
    }

    assert_eq!(seen.len(), EXPECTED, "records lost across si cancel/resume");
    client.close().await.unwrap();
}

#[aerospike_macro::test]
async fn query_single_consumer_rps() {
    let client = common::client().await;

    // only run on single node clusters
    if client.nodes().len() != 1 {
        return;
    }

    let namespace = common::namespace();
    let set_name = create_test_set(&client, EXPECTED).await;
    let mut qpolicy = QueryPolicy::default();

    // Range Query
    let mut statement = Statement::new(namespace, &set_name, Bins::All);
    statement.set_filter(Filter::range("bin", 0, (EXPECTED / 3) as i64));

    qpolicy.records_per_second = 3;
    let start_time = Instant::now();
    let pf = PartitionFilter::all();
    let rs = client.query(&qpolicy, pf, statement).await.unwrap();
    let mut count = 0;
    let mut rs = rs.into_stream();
    while let Some(res) = rs.next().await {
        match res {
            Ok(rec) => {
                count += 1;
                let v = i64::try_from(&rec.bins["bin"]).unwrap();
                assert!(v >= 0);
                assert!(v <= (EXPECTED / 3) as i64);
            }
            Err(err) => panic!("{:?}", err),
        }
    }
    assert_eq!(count, EXPECTED / 3 + 1);

    // Should take at least 3 seconds due to rps
    let duration = Instant::now() - start_time;
    assert!(duration.as_millis() > 3000);

    client.close().await.unwrap();
}

#[aerospike_macro::test]
async fn query_nobins() {
    let client = common::client().await;
    let namespace = common::namespace();
    let set_name = create_test_set(&client, EXPECTED).await;
    let qpolicy = QueryPolicy::default();

    let mut statement = Statement::new(namespace, &set_name, Bins::None);
    statement.set_filter(Filter::range("bin", 0, 9));
    let pf = PartitionFilter::all();
    let rs = client.query(&qpolicy, pf, statement).await.unwrap();
    let mut count = 0;
    let mut rs = rs.into_stream();
    while let Some(res) = rs.next().await {
        match res {
            Ok(rec) => {
                count += 1;
                assert!(rec.generation > 0);
                assert_eq!(0, rec.bins.len());
            }
            Err(err) => panic!("{:?}", err),
        }
    }
    assert_eq!(count, 10);

    client.close().await.unwrap();
}

#[aerospike_macro::test]
async fn query_some_bins() {
    let client = common::client().await;
    let namespace = common::namespace();
    let set_name = create_test_set(&client, EXPECTED).await;
    let qpolicy = QueryPolicy::default();

    let mut statement = Statement::new(namespace, &set_name, Bins::Some(vec!["bin".into()]));
    statement.set_filter(Filter::range("bin", 0, 9));
    let pf = PartitionFilter::all();
    let rs = client.query(&qpolicy, pf, statement).await.unwrap();
    let mut count = 0;
    let mut rs = rs.into_stream();
    while let Some(res) = rs.next().await {
        match res {
            Ok(rec) => {
                count += 1;
                assert!(rec.generation > 0);
                assert_eq!(1, rec.bins.len());
            }
            Err(err) => panic!("{:?}", err),
        }
    }
    assert_eq!(count, 10);

    client.close().await.unwrap();
}

#[aerospike_macro::test]
async fn query_multi_consumer() {
    let client = common::client().await;
    let namespace = common::namespace();
    let set_name = create_test_set(&client, EXPECTED).await;
    let qpolicy = QueryPolicy::default();

    // Range Query
    let mut statement = Statement::new(namespace, &set_name, Bins::All);
    let f = Filter::range("bin", 0, 9);
    statement.set_filter(f);

    let pf = PartitionFilter::all();
    let rs = client.query(&qpolicy, pf, statement).await.unwrap();

    let count = Arc::new(AtomicUsize::new(0));
    let mut threads = vec![];

    for _ in 0..8 {
        let count = count.clone();
        let rs = rs.clone();
        threads.push(aerospike_rt::spawn(async move {
            let mut rs = rs.into_stream();
            while let Some(res) = rs.next().await {
                match res {
                    Ok(rec) => {
                        count.fetch_add(1, Ordering::Relaxed);
                        let v = i64::try_from(&rec.bins["bin"]).unwrap();
                        assert!(v >= 0);
                        assert!(v < 10);
                    }
                    Err(err) => panic!("{:?}", err),
                }
            }
        }));
    }

    futures::future::join_all(threads).await;

    assert_eq!(count.load(Ordering::Relaxed), 10);

    client.close().await.unwrap();
}

// https://github.com/aerospike/aerospike-client-rust/issues/115
#[aerospike_macro::test]
async fn query_large_i64() {
    const SET: &str = "large_i64";
    const BIN: &str = "val";

    let client = Arc::new(common::client().await);
    let value = Value::from(i64::MAX);
    let key = Key::new(common::namespace(), SET, value.clone()).unwrap();
    let wpolicy = WritePolicy::default();
    let apolicy = AdminPolicy::default();

    let res = client
        .put(&wpolicy, &key, &[aerospike::Bin::new(BIN, value)])
        .await;

    assert!(res.is_ok());

    let mut qpolicy = aerospike::QueryPolicy::new();
    let bin_name = aerospike::expressions::int_bin(BIN);
    let bin_val = aerospike::expressions::int_val(i64::MAX);
    qpolicy
        .base_policy
        .filter_expression
        .replace(aerospike::expressions::eq(bin_name, bin_val));
    let stmt = aerospike::Statement::new(common::namespace(), SET, aerospike::Bins::All);
    let pf = PartitionFilter::all();
    let recordset = client.query(&qpolicy, pf, stmt).await.unwrap();

    let mut recordset = recordset.into_stream();
    while let Some(r) = recordset.next().await {
        assert!(r.is_ok());
        let int = r.unwrap().bins.swap_remove(BIN).unwrap();
        assert_eq!(int, Value::Int(i64::MAX));
    }

    let _ = client.truncate(&apolicy, common::namespace(), SET, 0).await;
}

#[aerospike_macro::test]
async fn test_query_geo_within_geojson_region() {
    let namespace: &str = common::namespace();
    let set_name = &common::rand_str(10);
    let bin_name = "geo_bin";

    let client = Arc::new(common::client().await);
    let apolicy = AdminPolicy::default();

    let _index_guard = common::lock_index_ops().await;
    let task = client
        .create_index_on_bin(
            &apolicy,
            namespace,
            set_name,
            bin_name,
            &format!("{}_{}_{}", namespace, set_name, bin_name),
            IndexType::Geo2DSphere,
            CollectionIndexType::Default,
            None,
        )
        .await
        .expect("Failed to create index");
    task.wait_till_complete(None).await.unwrap();

    let wp = WritePolicy::default();

    // Records inside the polygon
    let key1 = as_key!(namespace, set_name, "point1");
    client
        .put(
            &wp,
            &key1,
            &[as_bin!(
                bin_name,
                as_geo!(r#"{"type": "Point", "coordinates": [-122.0, 37.5]}"#)
            )],
        )
        .await
        .unwrap();

    let key2 = as_key!(namespace, set_name, "point2");
    client
        .put(
            &wp,
            &key2,
            &[as_bin!(
                bin_name,
                as_geo!(r#"{"type": "Point", "coordinates": [-121.5, 37.5]}"#)
            )],
        )
        .await
        .unwrap();

    // Record outside the polygon
    let key3 = as_key!(namespace, set_name, "point3");
    client
        .put(
            &wp,
            &key3,
            &[as_bin!(
                bin_name,
                as_geo!(r#"{"type": "Point", "coordinates": [-120.0, 37.5]}"#)
            )],
        )
        .await
        .unwrap();

    let region_str = r#"{
            "type": "Polygon",
            "coordinates": [[[-122.500000, 37.000000],
                             [-121.000000, 37.000000],
                             [-121.000000, 38.080000],
                             [-122.500000, 38.080000],
                             [-122.500000, 37.000000]]]
        }"#;

    let predicate = Filter::geo_within_region(bin_name, region_str);

    let qpolicy = QueryPolicy::default();
    let mut stmt = aerospike::Statement::new(namespace, set_name, aerospike::Bins::All);
    stmt.set_filter(predicate);
    let pf = PartitionFilter::all();
    let mut rs = client
        .query(&qpolicy, pf, stmt)
        .await
        .unwrap()
        .into_stream();

    let mut count = 0;
    while let Some(r) = rs.next().await {
        assert!(r.is_ok());
        count += 1;
    }

    assert!(count == 2);

    let _ = client.truncate(&apolicy, namespace, set_name, 0).await;
}

/// Query with a secondary index filter and specific bin selection.
/// This exercises the QUERY_BINLIST wire-protocol field: when a filter is
/// present, bin names are sent as a compact QUERY_BINLIST field rather than
/// individual READ operations.
#[aerospike_macro::test]
async fn query_filter_with_specific_bins() {
    let client = common::client().await;
    let namespace = common::namespace();
    let set_name = create_test_set(&client, EXPECTED).await;
    let qpolicy = QueryPolicy::default();

    // Request only "bin" and "bin2" out of three bins (bin, bin2, extra)
    let mut statement = Statement::new(
        namespace,
        &set_name,
        Bins::Some(vec!["bin".into(), "bin2".into()]),
    );
    statement.set_filter(Filter::range("bin", 0, 9));

    let pf = PartitionFilter::all();
    let rs = client.query(&qpolicy, pf, statement).await.unwrap();
    let mut count = 0;
    let mut rs = rs.into_stream();
    while let Some(res) = rs.next().await {
        match res {
            Ok(rec) => {
                count += 1;
                // Exactly the two requested bins should be present
                assert_eq!(rec.bins.len(), 2, "expected 2 bins, got {:?}", rec.bins);
                assert!(rec.bins.contains_key("bin"), "missing 'bin'");
                assert!(rec.bins.contains_key("bin2"), "missing 'bin2'");
                assert!(
                    !rec.bins.contains_key("extra"),
                    "'extra' should not be returned"
                );
                let v = i64::try_from(&rec.bins["bin"]).unwrap();
                assert!((0..10).contains(&v));
                assert_eq!(rec.bins["bin2"], as_val!("hello"));
            }
            Err(err) => panic!("{:?}", err),
        }
    }
    assert_eq!(count, 10);

    client.close().await.unwrap();
}

/// CLIENT-4865: duplicate bin projection in a query should return a scalar, not MultiResult.
#[aerospike_macro::test]
async fn query_duplicate_bin_projection_returns_scalar() {
    let client = common::client().await;
    let namespace = common::namespace();
    let set_name = "dup_qsel";
    let idx = "idx_dup_qsel_a_fr";
    let wpolicy = WritePolicy::default();
    let apolicy = AdminPolicy::default();

    for i in 0..5i64 {
        let key = as_key!(namespace, set_name, i);
        client
            .put(&wpolicy, &key, &[as_bin!("a_fr", i), as_bin!("ts", i)])
            .await
            .unwrap();
    }

    let task = client
        .create_index_on_bin(
            &apolicy,
            namespace,
            set_name,
            "a_fr",
            idx,
            IndexType::Numeric,
            CollectionIndexType::Default,
            None,
        )
        .await
        .unwrap();
    task.wait_till_complete(None).await.unwrap();

    let mut statement = Statement::new(
        namespace,
        set_name,
        Bins::Some(vec!["a_fr".into(), "a_fr".into()]),
    );
    statement.set_filter(Filter::range("a_fr", 0, 4));

    let qpolicy = QueryPolicy::default();
    let rs = client
        .query(&qpolicy, PartitionFilter::all(), statement)
        .await
        .unwrap();

    let rec = rs.into_stream().next().await.unwrap().unwrap();
    let val = rec.bins.get("a_fr").unwrap();
    assert!(
        matches!(val, Value::Int(_)),
        "expected scalar Int, got {:?}",
        val
    );

    let _ = client.truncate(&apolicy, namespace, set_name, 0).await;
    client.close().await.unwrap();
}

/// Query using `Filter::new_by_index` to target a specific secondary index by name.
/// The server should use the named index instead of performing an index lookup by bin name.
#[aerospike_macro::test]
async fn query_filter_with_index_name() {
    let client = common::client().await;
    let namespace = common::namespace();
    let set_name = create_test_set(&client, EXPECTED).await;
    let qpolicy = QueryPolicy::default();

    // The index name created by create_test_set
    let index_name = format!("{}_{}_{}", namespace, set_name, "bin");

    let mut statement = Statement::new(
        namespace,
        &set_name,
        Bins::Some(vec!["bin".into(), "bin2".into()]),
    );
    // Use Filter::range_by_index to target the index by name
    let filter = Filter::range_by_index(&index_name, 0, 9);
    statement.set_filter(filter);

    let pf = PartitionFilter::all();
    let rs = client.query(&qpolicy, pf, statement).await.unwrap();
    let mut count = 0;
    let mut rs = rs.into_stream();
    while let Some(res) = rs.next().await {
        match res {
            Ok(rec) => {
                count += 1;
                assert_eq!(rec.bins.len(), 2, "expected 2 bins, got {:?}", rec.bins);
                assert!(rec.bins.contains_key("bin"), "missing 'bin'");
                assert!(rec.bins.contains_key("bin2"), "missing 'bin2'");
                let v = i64::try_from(&rec.bins["bin"]).unwrap();
                assert!((0..10).contains(&v));
            }
            Err(err) => panic!("{:?}", err),
        }
    }
    assert_eq!(count, 10);

    client.close().await.unwrap();
}

/// Query with `include_bin_data` set to false.
/// This exercises the `NOBINDATA` flag via the `QueryPolicy.include_bin_data` field.
/// Records should be returned with metadata but no bin data.
#[aerospike_macro::test]
async fn query_include_bin_data_false() {
    let client = common::client().await;
    let namespace = common::namespace();
    let set_name = create_test_set(&client, EXPECTED).await;
    let mut qpolicy = QueryPolicy::default();
    qpolicy.include_bin_data = false;

    let mut statement = Statement::new(namespace, &set_name, Bins::All);
    statement.set_filter(Filter::range("bin", 0, 9));

    let pf = PartitionFilter::all();
    let rs = client.query(&qpolicy, pf, statement).await.unwrap();
    let mut count = 0;
    let mut rs = rs.into_stream();
    while let Some(res) = rs.next().await {
        match res {
            Ok(rec) => {
                count += 1;
                assert!(rec.generation > 0);
                assert_eq!(rec.bins.len(), 0, "expected no bins, got {:?}", rec.bins);
            }
            Err(err) => panic!("{:?}", err),
        }
    }
    assert_eq!(count, 10);

    client.close().await.unwrap();
}

/// Scan (no filter) with specific bin selection.
/// Without a filter, bin names are encoded as READ operations rather than
/// QUERY_BINLIST. This verifies that path still works correctly.
#[aerospike_macro::test]
async fn query_scan_with_specific_bins() {
    let client = common::client().await;
    let namespace = common::namespace();
    let set_name = create_test_set(&client, 50).await;
    let qpolicy = QueryPolicy::default();

    // Scan (no filter) requesting only "bin" and "bin2"
    let statement = Statement::new(
        namespace,
        &set_name,
        Bins::Some(vec!["bin".into(), "bin2".into()]),
    );

    let pf = PartitionFilter::all();
    let rs = client.query(&qpolicy, pf, statement).await.unwrap();
    let mut count = 0;
    let mut rs = rs.into_stream();
    while let Some(res) = rs.next().await {
        match res {
            Ok(rec) => {
                count += 1;
                assert_eq!(rec.bins.len(), 2, "expected 2 bins, got {:?}", rec.bins);
                assert!(rec.bins.contains_key("bin"), "missing 'bin'");
                assert!(rec.bins.contains_key("bin2"), "missing 'bin2'");
                assert!(
                    !rec.bins.contains_key("extra"),
                    "'extra' should not be returned"
                );
            }
            Err(err) => panic!("{:?}", err),
        }
    }
    assert_eq!(count, 50);

    client.close().await.unwrap();
}

/// Query using `QueryDuration::LongRelaxAp`.
/// This exercises the fix where `INFO2_RELAX_AP_LONG_QUERY` is correctly
/// written into the info2 byte instead of info1.
///
/// `LongRelaxAp` relaxes AP-only read consistency during long queries; the
/// server rejects it on strong-consistency namespaces with `ParameterError`,
/// so skip there.
#[aerospike_macro::test]
async fn query_long_relax_ap_duration() {
    let client = common::client().await;
    let namespace = common::namespace();
    if common::namespace_is_sc(&client, namespace).await {
        eprintln!("Skipping query_long_relax_ap_duration: AP-only feature on SC namespace");
        return;
    }
    let set_name = create_test_set(&client, EXPECTED).await;
    let mut qpolicy = QueryPolicy::default();
    qpolicy.expected_duration = QueryDuration::LongRelaxAp;

    let mut statement = Statement::new(namespace, &set_name, Bins::All);
    statement.set_filter(Filter::range("bin", 0, 9));

    let pf = PartitionFilter::all();
    let rs = client.query(&qpolicy, pf, statement).await.unwrap();
    let mut count = 0;
    let mut rs = rs.into_stream();
    while let Some(res) = rs.next().await {
        match res {
            Ok(rec) => {
                count += 1;
                let v = i64::try_from(&rec.bins["bin"]).unwrap();
                assert!((0..10).contains(&v));
            }
            Err(err) => panic!("{:?}", err),
        }
    }
    assert_eq!(count, 10);

    client.close().await.unwrap();
}

#[aerospike_macro::test]
async fn query_operate_write() {
    let client = common::client().await;
    let namespace = common::namespace();
    let set_name = create_test_set(&client, EXPECTED).await;

    let wpolicy = WritePolicy::default();

    // Use query_operate to add 100 to every record's "bin" value in range [0, 99]
    let mut statement = Statement::new(namespace, &set_name, Bins::All);
    statement.set_filter(Filter::range("bin", 0, 99));
    statement.set_operations([operations::add(&as_bin!("bin", 100))]);
    let task = client
        .query_operate(&wpolicy, statement)
        .await
        .expect("query_operate failed");
    task.wait_till_complete(Some(Duration::from_secs(30)))
        .await
        .expect("task did not complete");

    // Verify the records were updated
    let rpolicy = ReadPolicy::default();
    for i in 0..100_i64 {
        let key = as_key!(namespace, &set_name, i);
        let rec = client.get(&rpolicy, &key, Bins::All).await.unwrap();
        let val = i64::try_from(&rec.bins["bin"]).unwrap();
        assert_eq!(val, i + 100, "record {i} was not updated correctly");
    }

    client.close().await.unwrap();
}

#[aerospike_macro::test]
async fn query_operate_scan_all() {
    let client = common::client().await;
    let namespace = common::namespace();
    let set_name = create_test_set(&client, 50).await;

    let wpolicy = WritePolicy::default();

    // Use query_operate without filter (scan mode) to set a new bin on all records
    let mut statement = Statement::new(namespace, &set_name, Bins::All);
    statement.set_operations([operations::put(&as_bin!("new_bin", 999))]);
    let task = client
        .query_operate(&wpolicy, statement)
        .await
        .expect("query_operate scan failed");
    task.wait_till_complete(Some(Duration::from_secs(30)))
        .await
        .expect("task did not complete");

    // Verify all records have the new bin
    let rpolicy = ReadPolicy::default();
    for i in 0..50_i64 {
        let key = as_key!(namespace, &set_name, i);
        let rec = client.get(&rpolicy, &key, Bins::All).await.unwrap();
        let val = i64::try_from(&rec.bins["new_bin"]).unwrap();
        assert_eq!(val, 999, "record {i} missing new_bin");
    }

    client.close().await.unwrap();
}

#[aerospike_macro::test]
async fn query_operate_empty_set() {
    // A background operate on a set that has never been written. On a
    // multi-node cluster the server answers KEY_NOT_FOUND (result code 2)
    // from each node that does not hold the set. That is "set absent",
    // the same reading as the Java client's ServerCommand, and must not
    // fail the job. The reported case is a 3-node strong-consistency
    // cluster.
    let client = common::client().await;
    let nodes = client.nodes().len();
    if nodes < 3 {
        eprintln!("Skipping query_operate_empty_set: needs a 3-node cluster (have {nodes})");
        client.close().await.unwrap();
        return;
    }

    let namespace = common::namespace();
    let set_name = common::rand_str(10);
    let mut statement = Statement::new(namespace, &set_name, Bins::All);
    let wpolicy = WritePolicy::default();
    statement.set_operations([operations::put(&as_bin!("bin", 1))]);

    let task = client
        .query_operate(&wpolicy, statement)
        .await
        .expect("background operate on an empty set should succeed");
    task.wait_till_complete(Some(Duration::from_secs(30)))
        .await
        .expect("background operate on an empty set should complete");

    client.close().await.unwrap();
}

#[aerospike_macro::test]
async fn query_operate_empty_ops_returns_parameter_error() {
    let client = common::client().await;
    let namespace = common::namespace();
    let set_name = &common::rand_str(10);

    let wpolicy = WritePolicy::default();
    let statement = Statement::new(namespace, set_name, Bins::All);

    // Calling query_operate with no operations must be rejected client-side
    // with a ParameterError before any server fan-out. We verify the message
    // contains "no operations" so the assertion would not be satisfied by an
    // accidental server-returned ParameterError (server fills the node addr
    // in that field instead).
    let result = client.query_operate(&wpolicy, statement).await;

    match result {
        Err(ref e)
            if e.server_result_code() == Some(ResultCode::ParameterError)
                && e.to_string().contains("no operations") => {}
        Err(other) => panic!(
            "expected client-side ParameterError ('query_operate called with no \
             operations'); got {:?}",
            other
        ),
        Ok(_) => panic!("expected ParameterError, got Ok"),
    }

    client.close().await.unwrap();
}

// ============================================================================
// Filter::equal_by_index — equality filter targeting a named secondary index
// ============================================================================

#[aerospike_macro::test]
async fn query_filter_equal_by_index() {
    let client = common::client().await;
    let namespace = common::namespace();
    let set_name = create_test_set(&client, EXPECTED).await;
    let qpolicy = QueryPolicy::default();

    let index_name = format!("{}_{}_{}", namespace, set_name, "bin");

    let mut statement = Statement::new(namespace, &set_name, Bins::All);
    statement.set_filter(Filter::equal_by_index(&index_name, 5_i64));

    let pf = PartitionFilter::all();
    let rs = client.query(&qpolicy, pf, statement).await.unwrap();
    let mut count = 0;
    let mut rs = rs.into_stream();
    while let Some(res) = rs.next().await {
        match res {
            Ok(rec) => {
                count += 1;
                let v = i64::try_from(&rec.bins["bin"]).unwrap();
                assert_eq!(v, 5);
            }
            Err(err) => panic!("{:?}", err),
        }
    }
    assert_eq!(count, 1);

    client.close().await.unwrap();
}

// ============================================================================
// Filter::contains — list collection index
// ============================================================================

async fn create_list_test_set(client: &Client) -> String {
    let namespace = common::namespace();
    let set_name = common::rand_str(10);

    let wpolicy = WritePolicy::default();
    let apolicy = AdminPolicy::default();

    // Each record has a "list_bin" containing a list of integers [i, i+1, i+2],
    // built via list_append_items so the server stores native CDT lists.
    let list_policy = aerospike::operations::lists::ListPolicy::default();
    for i in 0..20_i64 {
        let key = as_key!(namespace, &set_name, i);
        let ops = vec![operations::lists::append_items(
            &list_policy,
            "list_bin",
            vec![as_val!(i), as_val!(i + 1), as_val!(i + 2)],
        )];
        client.operate(&wpolicy, &key, &ops).await.unwrap();
    }

    // Create a secondary index on list elements
    let idx_name = format!("{}_{}_list_bin", namespace, set_name);
    let _index_guard = common::lock_index_ops().await;
    let task = client
        .create_index_on_bin(
            &apolicy,
            namespace,
            &set_name,
            "list_bin",
            &idx_name,
            IndexType::Numeric,
            CollectionIndexType::List,
            None,
        )
        .await
        .expect("Failed to create list index");
    task.wait_till_complete(None).await.unwrap();

    set_name
}

#[aerospike_macro::test]
async fn query_filter_contains_list() {
    let client = common::client().await;
    let namespace = common::namespace();
    let set_name = create_list_test_set(&client).await;
    let qpolicy = QueryPolicy::default();

    // Value 1 is in record 0's list [0,1,2] and record 1's list [1,2,3]
    let mut statement = Statement::new(namespace, &set_name, Bins::All);
    statement.set_filter(Filter::contains(
        "list_bin",
        1_i64,
        CollectionIndexType::List,
    ));

    let pf = PartitionFilter::all();
    let rs = client.query(&qpolicy, pf, statement).await.unwrap();
    let mut count = 0;
    let mut rs = rs.into_stream();
    while let Some(res) = rs.next().await {
        match res {
            Ok(_) => count += 1,
            Err(err) => panic!("{:?}", err),
        }
    }
    assert_eq!(count, 2);

    client.close().await.unwrap();
}

// ============================================================================
// Filter::contains_range — list collection index with range
// ============================================================================

#[aerospike_macro::test]
async fn query_filter_contains_range_list() {
    let client = common::client().await;
    let namespace = common::namespace();
    let set_name = create_list_test_set(&client).await;
    let qpolicy = QueryPolicy::default();

    // Range [0, 1]: matches any record whose list contains a value in [0, 1]
    // record 0: [0,1,2] has 0 and 1 => match
    // record 1: [1,2,3] has 1 => match
    // record 2: [2,3,4] has neither 0 nor 1 => no match
    let mut statement = Statement::new(namespace, &set_name, Bins::All);
    statement.set_filter(Filter::contains_range(
        "list_bin",
        0_i64,
        1_i64,
        CollectionIndexType::List,
    ));

    let pf = PartitionFilter::all();
    let rs = client.query(&qpolicy, pf, statement).await.unwrap();
    let mut count = 0;
    let mut rs = rs.into_stream();
    while let Some(res) = rs.next().await {
        match res {
            Ok(_) => count += 1,
            Err(err) => panic!("{:?}", err),
        }
    }
    assert_eq!(count, 2);

    client.close().await.unwrap();
}

// ============================================================================
// Filter::geo_within_radius — points within a radius
// ============================================================================

async fn create_geo_test_set(client: &Client) -> String {
    let namespace = common::namespace();
    let set_name = common::rand_str(10);
    let bin_name = "geo_bin";

    let apolicy = AdminPolicy::default();
    let wp = WritePolicy::default();

    let _index_guard = common::lock_index_ops().await;
    let task = client
        .create_index_on_bin(
            &apolicy,
            namespace,
            &set_name,
            bin_name,
            &format!("{}_{}_{}", namespace, set_name, bin_name),
            IndexType::Geo2DSphere,
            CollectionIndexType::Default,
            None,
        )
        .await
        .expect("Failed to create geo index");
    task.wait_till_complete(None).await.unwrap();

    // Points near San Francisco
    let key1 = as_key!(namespace, &set_name, "close1");
    client
        .put(
            &wp,
            &key1,
            &[as_bin!(
                bin_name,
                as_geo!(r#"{"type": "Point", "coordinates": [-122.0, 37.5]}"#)
            )],
        )
        .await
        .unwrap();

    let key2 = as_key!(namespace, &set_name, "close2");
    client
        .put(
            &wp,
            &key2,
            &[as_bin!(
                bin_name,
                as_geo!(r#"{"type": "Point", "coordinates": [-122.1, 37.5]}"#)
            )],
        )
        .await
        .unwrap();

    // Point far away (New York)
    let key3 = as_key!(namespace, &set_name, "far");
    client
        .put(
            &wp,
            &key3,
            &[as_bin!(
                bin_name,
                as_geo!(r#"{"type": "Point", "coordinates": [-73.9, 40.7]}"#)
            )],
        )
        .await
        .unwrap();

    set_name
}

#[aerospike_macro::test]
async fn query_filter_geo_within_radius() {
    let client = Arc::new(common::client().await);
    let namespace = common::namespace();
    let set_name = create_geo_test_set(&client).await;
    let qpolicy = QueryPolicy::default();

    // 50km radius around [-122.0, 37.5] should include close1 and close2 but not far
    let mut stmt = Statement::new(namespace, &set_name, Bins::All);
    stmt.set_filter(Filter::geo_within_radius("geo_bin", -122.0, 37.5, 50000.0));

    let pf = PartitionFilter::all();
    let mut rs = client
        .query(&qpolicy, pf, stmt)
        .await
        .unwrap()
        .into_stream();

    let mut count = 0;
    while let Some(r) = rs.next().await {
        assert!(r.is_ok());
        count += 1;
    }
    assert_eq!(count, 2);

    let apolicy = AdminPolicy::default();
    let _ = client.truncate(&apolicy, namespace, &set_name, 0).await;
}

// ============================================================================
// Filter::geo_contains — regions containing a point
// ============================================================================

#[aerospike_macro::test]
async fn query_filter_geo_contains() {
    let namespace = common::namespace();
    let set_name = &common::rand_str(10);
    let bin_name = "region_bin";

    let client = Arc::new(common::client().await);
    let apolicy = AdminPolicy::default();
    let wp = WritePolicy::default();

    let _index_guard = common::lock_index_ops().await;
    let task = client
        .create_index_on_bin(
            &apolicy,
            namespace,
            set_name,
            bin_name,
            &format!("{}_{}_{}", namespace, set_name, bin_name),
            IndexType::Geo2DSphere,
            CollectionIndexType::Default,
            None,
        )
        .await
        .expect("Failed to create geo index");
    task.wait_till_complete(None).await.unwrap();

    // Region that contains the test point [-122.0, 37.5]
    let key1 = as_key!(namespace, set_name, "region1");
    client
        .put(
            &wp,
            &key1,
            &[as_bin!(
                bin_name,
                as_geo!(
                    r#"{
                    "type": "Polygon",
                    "coordinates": [[[-123.0, 37.0], [-121.0, 37.0],
                                     [-121.0, 38.0], [-123.0, 38.0],
                                     [-123.0, 37.0]]]
                }"#
                )
            )],
        )
        .await
        .unwrap();

    // Region that does NOT contain the test point
    let key2 = as_key!(namespace, set_name, "region2");
    client
        .put(
            &wp,
            &key2,
            &[as_bin!(
                bin_name,
                as_geo!(
                    r#"{
                    "type": "Polygon",
                    "coordinates": [[[-74.0, 40.0], [-73.0, 40.0],
                                     [-73.0, 41.0], [-74.0, 41.0],
                                     [-74.0, 40.0]]]
                }"#
                )
            )],
        )
        .await
        .unwrap();

    // Query: which regions contain the point [-122.0, 37.5]?
    let point = r#"{"type": "Point", "coordinates": [-122.0, 37.5]}"#;
    let mut stmt = Statement::new(namespace, set_name, Bins::All);
    stmt.set_filter(Filter::geo_contains(bin_name, point));

    let pf = PartitionFilter::all();
    let mut rs = client
        .query(&QueryPolicy::default(), pf, stmt)
        .await
        .unwrap()
        .into_stream();

    let mut count = 0;
    while let Some(r) = rs.next().await {
        assert!(r.is_ok());
        count += 1;
    }
    assert_eq!(count, 1);

    let _ = client.truncate(&apolicy, namespace, set_name, 0).await;
}

// ============================================================================
// Filter::expression() builder — expression-based secondary index on filter
// ============================================================================

#[aerospike_macro::test]
async fn query_filter_with_expression_builder() {
    let client = common::client().await;
    let namespace = common::namespace();
    let set_name = common::rand_str(10);
    let apolicy = AdminPolicy::default();
    let wpolicy = WritePolicy::default();

    for i in 0..50_i64 {
        let key = as_key!(namespace, &set_name, i);
        let bins = vec![as_bin!("a", i)];
        client.put(&wpolicy, &key, &bins).await.unwrap();
    }

    // Create an expression-based secondary index: int_bin("a")
    let exp = aerospike::expressions::int_bin("a".to_string());
    let idx_name = format!("{}_{}_exp_a", namespace, set_name);
    let _index_guard = common::lock_index_ops().await;
    let task = client
        .create_index_using_expression(
            &apolicy,
            namespace,
            &set_name,
            &idx_name,
            IndexType::Numeric,
            CollectionIndexType::Default,
            &exp,
        )
        .await
        .expect("Failed to create expression index");
    task.wait_till_complete(None).await.unwrap();

    // Query using Filter::range().expression() builder
    let mut stmt = Statement::new(namespace, &set_name, Bins::All);
    stmt.set_filter(Filter::range("a", 0_i64, 9_i64).expression(exp));

    let qpolicy = QueryPolicy::default();
    let pf = PartitionFilter::all();
    let rs = client.query(&qpolicy, pf, stmt).await.unwrap();
    let mut count = 0;
    let mut rs = rs.into_stream();
    while let Some(res) = rs.next().await {
        match res {
            Ok(rec) => {
                count += 1;
                let v = i64::try_from(&rec.bins["a"]).unwrap();
                assert!((0..=9).contains(&v));
            }
            Err(err) => panic!("{:?}", err),
        }
    }
    assert_eq!(count, 10);

    client.close().await.unwrap();
}

// ============================================================================
// Filter::context() builder — CDT context on secondary index filter
// ============================================================================

#[aerospike_macro::test]
async fn query_filter_with_context_builder() {
    let client = common::client().await;
    let namespace = common::namespace();
    let set_name = common::rand_str(10);
    let apolicy = AdminPolicy::default();
    let wpolicy = WritePolicy::default();

    let bin_name = "nested";

    // Each record has a "nested" bin containing a list with a single integer: [i]
    for i in 0..20_i64 {
        let key = as_key!(namespace, &set_name, i);
        let list_val = as_list!(i);
        let bins = vec![as_bin!(bin_name, list_val)];
        client.put(&wpolicy, &key, &bins).await.unwrap();
    }

    // Create a secondary index on list element at index 0 using CDT context
    use aerospike::operations::cdt_context::ctx_list_index;
    let ctx = vec![ctx_list_index(0)];
    let idx_name = format!("{}_{}_nested_ctx", namespace, set_name);
    let _index_guard = common::lock_index_ops().await;
    let task = client
        .create_index_on_bin(
            &apolicy,
            namespace,
            &set_name,
            bin_name,
            &idx_name,
            IndexType::Numeric,
            CollectionIndexType::Default,
            Some(&ctx),
        )
        .await
        .expect("Failed to create context index");
    task.wait_till_complete(None).await.unwrap();

    // Query using Filter::range().context() builder
    let mut stmt = Statement::new(namespace, &set_name, Bins::All);
    stmt.set_filter(Filter::range(bin_name, 0_i64, 4_i64).context(vec![ctx_list_index(0)]));

    let qpolicy = QueryPolicy::default();
    let pf = PartitionFilter::all();
    let rs = client.query(&qpolicy, pf, stmt).await.unwrap();
    let mut count = 0;
    let mut rs = rs.into_stream();
    while let Some(res) = rs.next().await {
        match res {
            Ok(_) => count += 1,
            Err(err) => panic!("{:?}", err),
        }
    }
    // Records 0..=4 have list [0]..[4], all in range [0,4]
    assert_eq!(count, 5);

    client.close().await.unwrap();
}

// ============================================================================
// Filter::expression() + QueryPolicy.filter_expression combined
// ============================================================================

/// Tests that Filter.expression (index selection) and QueryPolicy.filter_expression
/// (post-filter) work correctly together in the same query.
///
/// Filter.expression selects the expression-based secondary index for the lookup.
/// QueryPolicy.filter_expression further narrows down the returned records.
#[aerospike_macro::test]
async fn query_filter_expression_with_policy_filter() {
    let client = common::client().await;
    let namespace = common::namespace();
    let set_name = common::rand_str(10);
    let apolicy = AdminPolicy::default();
    let wpolicy = WritePolicy::default();

    // Write 50 records: bin "a" = i, bin "b" = i % 2 (0 or 1)
    for i in 0..50_i64 {
        let key = as_key!(namespace, &set_name, i);
        let bins = vec![as_bin!("a", i), as_bin!("b", i % 2)];
        client.put(&wpolicy, &key, &bins).await.unwrap();
    }

    // Create an expression-based secondary index on int_bin("a")
    let idx_exp = aerospike::expressions::int_bin("a".to_string());
    let idx_name = format!("{}_{}_exp_ab", namespace, set_name);
    let _index_guard = common::lock_index_ops().await;
    let task = client
        .create_index_using_expression(
            &apolicy,
            namespace,
            &set_name,
            &idx_name,
            IndexType::Numeric,
            CollectionIndexType::Default,
            &idx_exp,
        )
        .await
        .expect("Failed to create expression index");
    task.wait_till_complete(None).await.unwrap();

    // Filter.expression: use the expression-based index to find records with a in [0, 9]
    // QueryPolicy.filter_expression: post-filter to only return records where b == 0 (even a)
    let mut qpolicy = QueryPolicy::default();
    qpolicy
        .base_policy
        .filter_expression
        .replace(aerospike::expressions::eq(
            aerospike::expressions::int_bin("b".to_string()),
            aerospike::expressions::int_val(0),
        ));

    let mut stmt = Statement::new(namespace, &set_name, Bins::All);
    stmt.set_filter(Filter::range("a", 0_i64, 9_i64).expression(idx_exp));

    let pf = PartitionFilter::all();
    let rs = client.query(&qpolicy, pf, stmt).await.unwrap();
    let mut count = 0;
    let mut rs = rs.into_stream();
    while let Some(res) = rs.next().await {
        match res {
            Ok(rec) => {
                count += 1;
                let a = i64::try_from(&rec.bins["a"]).unwrap();
                let b = i64::try_from(&rec.bins["b"]).unwrap();
                assert!((0..=9).contains(&a), "a={} out of index range", a);
                assert_eq!(b, 0, "post-filter should exclude odd records, a={}", a);
            }
            Err(err) => panic!("{:?}", err),
        }
    }
    // a in [0,9] => 10 records, but only even a values have b==0: {0,2,4,6,8} => 5
    assert_eq!(count, 5);

    client.close().await.unwrap();
}

#[aerospike_macro::test]
async fn test_short_query_not_tracked() {
    let client = common::client().await;
    let ns = common::namespace();
    // Use a unique per-run set name so we can filter `query-show` to only
    // entries from this test, and avoid clashing with concurrent tests.
    let set_owned = format!("short_q_bug_{}", common::rand_str(10));
    let set: &str = &set_owned;
    let bin_name = "val";
    let num_records: i64 = 100;

    let wp = WritePolicy::default();
    let ap = AdminPolicy::default();

    // Load test data
    // println!(
    //     "\n[SETUP] Loading {} records into {}.{}",
    //     num_records, ns, set
    // );
    for i in 0..num_records {
        let key = as_key!(ns, set, i);
        let bins = vec![as_bin!(bin_name, i)];
        client.put(&wp, &key, &bins).await.unwrap();
    }

    // Set query-max-done to 100 so completed queries are tracked
    // println!("[SETUP] Setting query-max-done=100 on all nodes");
    let nodes = client.nodes();
    for node in &nodes {
        let set_cfg_cmd: &str = "set-config:context=service;query-max-done=100";
        let _ = node.info(&ap, &[set_cfg_cmd]).await;
    }
    aerospike_rt::sleep(Duration::from_secs(1)).await;

    // Clear any stale tracked queries: set to 0, wait, set back to 100
    for node in &nodes {
        let reset_cmd: &str = "set-config:context=service;query-max-done=0";
        let _ = node.info(&ap, &[reset_cmd]).await;
    }
    aerospike_rt::sleep(Duration::from_millis(500)).await;
    for node in &nodes {
        let set_cmd: &str = "set-config:context=service;query-max-done=100";
        let _ = node.info(&ap, &[set_cmd]).await;
    }
    aerospike_rt::sleep(Duration::from_millis(500)).await;

    // ──────────────────────────────────────────────────────────────
    // Test: PI query (no filter) with QueryDuration::Short
    //         Server should NOT track this in query-show
    // ──────────────────────────────────────────────────────────────
    // println!("\n[TEST 1] PI query with QueryDuration::Short (Rust partition-based)");
    {
        let mut qpolicy = QueryPolicy::default();
        qpolicy.expected_duration = QueryDuration::Short;

        let stmt = Statement::new(ns, set, Bins::All);
        let pf = PartitionFilter::all();

        let rs = client.query(&qpolicy, pf, stmt).await.unwrap();
        let mut rs = rs.into_stream();
        let mut count = 0;
        while let Some(res) = rs.next().await {
            match res {
                Ok(_) => count += 1,
                Err(err) => panic!("  Error: {:?}", err),
            }
        }
        // println!("  Returned {} records", count);
        assert_eq!(
            count, num_records,
            "Expected {} records, but got {}",
            num_records, count
        );
    }
    aerospike_rt::sleep(Duration::from_millis(500)).await;

    // Check query-show for tracked queries belonging to *this* test only.
    // `query-show` returns server-wide tracked queries; concurrent tests
    // running long queries (the default duration) would otherwise pollute
    // this count and make the assertion flaky in parallel runs.
    let set_marker = format!(":set={}", set);
    let mut total_tracked = 0;
    for node in &nodes {
        let result = node.info(&ap, &["query-show"]).await;
        match result {
            Ok(info_map) => {
                for (_, value) in &info_map {
                    if !value.is_empty() && value != "ok" {
                        for entry in value.split(';').filter(|s| !s.is_empty()) {
                            if entry.contains(&set_marker) {
                                total_tracked += 1;
                            }
                        }
                    }
                }
            }
            Err(e) => panic!("  Info error: {:?}", e),
        }
    }

    // println!(
    //     "\n[RESULT 1] Total tracked queries after SHORT pi_query: {}",
    //     total_tracked
    // );

    client.close().await.unwrap();

    assert_eq!(
        total_tracked, 0,
        "QueryDuration::Short should not be tracked by the server's query monitor; \
         got {total_tracked} tracked entries — set_scan likely failed to set INFO1_SHORT_QUERY"
    );
}

// ===== Foreground ops projection (CLIENT-3998 / Go commit 8cbed7e) =====
//
// `Statement::operations` lets a foreground query return only the result
// of an explicit ops list per matching record, in place of the bin set.
// The basic `Read` op works on any server; CDT / expression / bit / HLL
// reads require server >= 8.1.2.

async fn server_supports_query_ops_projection_ext(client: &aerospike::Client) -> bool {
    match client.random_node() {
        Ok(node) => node.version().supports_query_ops_projection_ext(),
        Err(_) => false,
    }
}

#[aerospike_macro::test]
async fn query_ops_projection_basic_read() {
    // Basic `Read` op projection works on every server version that
    // supports query ops projection at all (pre- and post-8.1.2).
    // Uses a secondary-index filter so it routes through the
    // partition-query path (set_query) regardless of any future
    // dispatch refactor.
    let client = common::client().await;
    let namespace = common::namespace();
    let set_name = create_test_set(&client, 50).await;

    let mut statement = Statement::new(namespace, &set_name, Bins::All);
    statement.set_filter(Filter::range("bin", 0, 49));
    statement.set_operations(vec![operations::get_bin("bin2")]);

    let qpolicy = QueryPolicy::default();
    let pf = PartitionFilter::all();
    let rs = client.query(&qpolicy, pf, statement).await.unwrap();
    let mut rs = rs.into_stream();

    let mut count = 0;
    while let Some(res) = rs.next().await {
        let rec = res.expect("query record");
        // Only the projected bin is returned; `bin` and `extra` should
        // be absent because the projection narrowed the result.
        assert!(
            rec.bins.contains_key("bin2"),
            "projected bin2 missing from record: {:?}",
            rec.bins
        );
        assert!(
            !rec.bins.contains_key("bin"),
            "non-projected bin leaked: {:?}",
            rec.bins
        );
        assert!(
            !rec.bins.contains_key("extra"),
            "non-projected extra leaked: {:?}",
            rec.bins
        );
        count += 1;
    }
    assert_eq!(count, 50);

    client.close().await.unwrap();
}

#[aerospike_macro::test]
async fn query_ops_projection_rejects_write_op() {
    // Foreground ops projection rejects write ops up front — caller is
    // pointed at `query_operate` for the background equivalent.
    let client = common::client().await;
    let namespace = common::namespace();
    let set_name = create_test_set(&client, 1).await;

    let mut statement = Statement::new(namespace, &set_name, Bins::All);
    statement.set_operations(vec![operations::put(&as_bin!("bin", 99))]);

    let qpolicy = QueryPolicy::default();
    let pf = PartitionFilter::all();
    let rs = client.query(&qpolicy, pf, statement).await.unwrap();
    let mut rs = rs.into_stream();

    let mut got_invalid = false;
    while let Some(res) = rs.next().await {
        match res {
            Ok(_) => {}
            Err(err) => {
                // The buffer-build error surfaces wrapped in a Chain;
                // walk the chain looking for our InvalidArgument.
                let chain_text = format!("{err:?}");
                assert!(
                    chain_text.contains("read-only"),
                    "expected read-only error somewhere in the chain, got: {chain_text}"
                );
                got_invalid = true;
            }
        }
    }
    assert!(got_invalid, "write op in foreground query should fail");

    client.close().await.unwrap();
}

#[aerospike_macro::test]
async fn query_ops_projection_extended_cdt_read() {
    // Extended ops projection (CDT/expression/bit/HLL reads) only
    // works on 8.1.2+. We use a CDT list size op as the smoke test.
    let client = common::client().await;
    if !server_supports_query_ops_projection_ext(&client).await {
        eprintln!(
            "Skipping: server does not support extended query ops projection (requires >= 8.1.2)"
        );
        return;
    }

    let namespace = common::namespace();
    let set_name = common::rand_str(10);
    let wpolicy = WritePolicy::default();

    // Seed 10 records with a list bin of varying lengths.
    for i in 0..10_i64 {
        let key = as_key!(namespace, &set_name, i);
        let list: Vec<Value> = (0..=i).map(Value::from).collect();
        common::delete_durably(&client, &wpolicy, &key)
            .await
            .unwrap();
        client
            .put(&wpolicy, &key, &[as_bin!("nums", Value::List(list))])
            .await
            .unwrap();
    }

    let mut statement = Statement::new(namespace, &set_name, Bins::All);
    statement.set_operations(vec![aerospike::operations::lists::size("nums")]);

    let qpolicy = QueryPolicy::default();
    let pf = PartitionFilter::all();
    let rs = client.query(&qpolicy, pf, statement).await.unwrap();
    let mut rs = rs.into_stream();

    let mut count = 0;
    while let Some(res) = rs.next().await {
        let rec = res.expect("query record");
        // The CDT-size op returns under the same bin name with an int
        // particle — assert presence; lengths should be in [1, 10].
        let size = match rec.bins.get("nums") {
            Some(Value::Int(n)) => *n,
            other => panic!("expected Int size for 'nums', got {:?}", other),
        };
        assert!(
            (1..=10).contains(&size),
            "list size out of expected range: {size}"
        );
        count += 1;
    }
    assert_eq!(count, 10);

    client.close().await.unwrap();
}

// ===== Additional ops-projection rejection tests (Go parity) =====
//
// Mirrors `query_operations_test.go` from the Go client: every shape of
// "wrong-direction op" must be rejected client-side before the
// statement is sent. Each test asserts the error surfaces, regardless
// of whether it's wrapped by the buffer-prepare chain.

fn assert_chain_contains(err: &Error, needle: &str) {
    let text = format!("{err:?}");
    assert!(
        text.contains(needle),
        "expected '{needle}' somewhere in the error chain, got: {text}"
    );
}

#[aerospike_macro::test]
async fn query_ops_projection_rejects_touch_op() {
    let client = common::client().await;
    let namespace = common::namespace();
    let set_name = create_test_set(&client, 1).await;

    let mut statement = Statement::new(namespace, &set_name, Bins::All);
    statement.set_operations(vec![operations::touch()]);

    let qpolicy = QueryPolicy::default();
    let rs = client
        .query(&qpolicy, PartitionFilter::all(), statement)
        .await
        .unwrap();
    let mut rs = rs.into_stream();
    let mut got_err = false;
    while let Some(res) = rs.next().await {
        if let Err(err) = res {
            assert_chain_contains(&err, "read-only");
            got_err = true;
        }
    }
    assert!(got_err, "touch op in foreground query should fail");

    client.close().await.unwrap();
}

#[aerospike_macro::test]
async fn query_ops_projection_rejects_delete_op() {
    let client = common::client().await;
    let namespace = common::namespace();
    let set_name = create_test_set(&client, 1).await;

    let mut statement = Statement::new(namespace, &set_name, Bins::All);
    statement.set_operations(vec![operations::delete()]);

    let qpolicy = QueryPolicy::default();
    let rs = client
        .query(&qpolicy, PartitionFilter::all(), statement)
        .await
        .unwrap();
    let mut rs = rs.into_stream();
    let mut got_err = false;
    while let Some(res) = rs.next().await {
        if let Err(err) = res {
            assert_chain_contains(&err, "read-only");
            got_err = true;
        }
    }
    assert!(got_err, "delete op in foreground query should fail");

    client.close().await.unwrap();
}

#[aerospike_macro::test]
async fn query_ops_projection_rejects_mixed_ops() {
    // A read op alongside a write op must fail with the same
    // read-only validation as a single write — the validator scans
    // the whole list.
    let client = common::client().await;
    let namespace = common::namespace();
    let set_name = create_test_set(&client, 1).await;

    let mut statement = Statement::new(namespace, &set_name, Bins::All);
    statement.set_operations(vec![
        operations::get_bin("bin"),
        operations::put(&as_bin!("foo", "bar")),
    ]);

    let qpolicy = QueryPolicy::default();
    let rs = client
        .query(&qpolicy, PartitionFilter::all(), statement)
        .await
        .unwrap();
    let mut rs = rs.into_stream();
    let mut got_err = false;
    while let Some(res) = rs.next().await {
        if let Err(err) = res {
            assert_chain_contains(&err, "read-only");
            got_err = true;
        }
    }
    assert!(
        got_err,
        "mixed read+write ops in foreground query should fail"
    );

    client.close().await.unwrap();
}

#[aerospike_macro::test]
async fn query_operate_rejects_read_op() {
    // Background ops projection (`query_operate`) is the inverse: it
    // accepts only write ops. A pure read op must be rejected.
    let client = common::client().await;
    let namespace = common::namespace();
    let set_name = create_test_set(&client, 1).await;

    let mut statement = Statement::new(namespace, &set_name, Bins::All);
    statement.set_operations([operations::get_bin("bin")]);
    let wpolicy = WritePolicy::default();
    let result = client.query_operate(&wpolicy, statement).await;

    match result {
        Err(err) => assert_chain_contains(&err, "write-only"),
        Ok(_) => panic!("read op in background query should fail before submit"),
    }

    client.close().await.unwrap();
}

#[aerospike_macro::test]
async fn query_operate_rejects_get_op() {
    let client = common::client().await;
    let namespace = common::namespace();
    let set_name = create_test_set(&client, 1).await;

    let mut statement = Statement::new(namespace, &set_name, Bins::All);
    statement.set_operations([operations::get()]);
    let wpolicy = WritePolicy::default();
    let result = client.query_operate(&wpolicy, statement).await;

    match result {
        Err(err) => assert_chain_contains(&err, "write-only"),
        Ok(_) => panic!("get op in background query should fail before submit"),
    }

    client.close().await.unwrap();
}

#[aerospike_macro::test]
async fn query_operate_rejects_mixed_ops() {
    let client = common::client().await;
    let namespace = common::namespace();
    let set_name = create_test_set(&client, 1).await;

    let mut statement = Statement::new(namespace, &set_name, Bins::All);
    statement.set_operations([
        operations::get_bin("bin"),
        operations::put(&as_bin!("tag", "mixed")),
    ]);
    let wpolicy = WritePolicy::default();
    let result = client.query_operate(&wpolicy, statement).await;

    match result {
        Err(err) => assert_chain_contains(&err, "write-only"),
        Ok(_) => panic!("mixed read+write in background query should fail before submit"),
    }

    client.close().await.unwrap();
}

#[aerospike_macro::test]
async fn query_returns_user_key_when_send_key_set() {
    // Java TestQueryKey: when records are written with send_key=true,
    // the server stores the user key alongside each record and a
    // secondary-index query returns it on the matching records.
    let client = common::client().await;
    let namespace = common::namespace();
    let set_name = common::rand_str(10);
    let apolicy = AdminPolicy::default();

    let mut wpolicy = WritePolicy::default();
    wpolicy.send_key = true;
    let bin_name = "qkbin";
    for i in 1..=5_i64 {
        let key = as_key!(namespace, &set_name, i);
        let bin = as_bin!(bin_name, i);
        common::delete_durably(&client, &wpolicy, &key)
            .await
            .unwrap();
        client.put(&wpolicy, &key, &[bin]).await.unwrap();
    }

    let _index_guard = common::lock_index_ops().await;
    let task = client
        .create_index_on_bin(
            &apolicy,
            namespace,
            &set_name,
            bin_name,
            &format!("{}_{}_qk", namespace, set_name),
            IndexType::Numeric,
            CollectionIndexType::Default,
            None,
        )
        .await
        .expect("create_index");
    task.wait_till_complete(None).await.unwrap();

    let mut statement = Statement::new(namespace, &set_name, Bins::from([bin_name]));
    statement.set_filter(Filter::range(bin_name, 2, 5));

    let qpolicy = QueryPolicy::default();
    let rs = client
        .query(&qpolicy, PartitionFilter::all(), statement)
        .await
        .unwrap();
    let mut rs = rs.into_stream();

    let mut count = 0;
    while let Some(res) = rs.next().await {
        let rec = res.expect("query record");
        // Each returned record should carry the user-key set by the
        // original put (send_key=true).
        let key = rec.key.as_ref().expect("record key present");
        assert!(
            key.user_key().is_some(),
            "expected user_key on returned record, got: {:?}",
            key
        );
        count += 1;
    }
    assert_eq!(count, 4, "expected 4 records in [2,5] range");

    client.close().await.unwrap();
}

#[aerospike_macro::test]
async fn query_ops_projection_multiple_bins() {
    // Project multiple specific bins via several `get_bin` ops on a
    // foreground query — verifies the trailing READ-op writer handles
    // > 1 op correctly.
    let client = common::client().await;
    let namespace = common::namespace();
    let set_name = create_test_set(&client, 20).await;

    let mut statement = Statement::new(namespace, &set_name, Bins::All);
    statement.set_filter(Filter::range("bin", 0, 19));
    statement.set_operations(vec![
        operations::get_bin("bin"),
        operations::get_bin("bin2"),
    ]);

    let qpolicy = QueryPolicy::default();
    let rs = client
        .query(&qpolicy, PartitionFilter::all(), statement)
        .await
        .unwrap();
    let mut rs = rs.into_stream();

    let mut count = 0;
    while let Some(res) = rs.next().await {
        let rec = res.expect("query record");
        assert!(rec.bins.contains_key("bin"));
        assert!(rec.bins.contains_key("bin2"));
        assert!(
            !rec.bins.contains_key("extra"),
            "non-projected 'extra' leaked: {:?}",
            rec.bins
        );
        count += 1;
    }
    assert_eq!(count, 20);

    client.close().await.unwrap();
}

// ---- Top-K: the Java client's TestTopKQuery, TestTopKRejections ----

#[aerospike_macro::test]
async fn top_k_second_order_key_breaks_ties() {
    let _jobs = common::top_k_jobs().await;
    let Some(client) = top_k_client().await else {
        return;
    };
    let namespace = common::namespace();
    let set_name = common::rand_str(10);
    let write_policy = WritePolicy::default();

    for (id, score, name) in [(0, 1, "c"), (1, 1, "a"), (2, 0, "b"), (3, 1, "b"), (4, 0, "a")] {
        let key = as_key!(namespace, &set_name, id);
        let name = Value::Blob(name.as_bytes().to_vec());
        client
            .put(
                &write_policy,
                &key,
                &[as_bin!("id", id), as_bin!("score", score), as_bin!("name", name)],
            )
            .await
            .unwrap();
    }

    let mut statement = Statement::new(namespace, &set_name, Bins::All);
    statement.set_order_by("score", OrderByType::Integer, Order::Desc);
    statement.then_order_by("name", OrderByType::Bytes, Order::Asc);
    statement.set_top_k(3);
    assert_eq!(ranked_ids(&client, statement).await, vec![1, 3, 0]);

    // The second key's own direction.
    let mut statement = Statement::new(namespace, &set_name, Bins::All);
    statement.set_order_by("score", OrderByType::Integer, Order::Asc);
    statement.then_order_by("name", OrderByType::Bytes, Order::Desc);
    statement.set_top_k(2);
    assert_eq!(ranked_ids(&client, statement).await, vec![2, 4]);

    client.close().await.unwrap();
}

// With an operations projection the server answers every op, so a record
// without the order-by bin still comes back and ranks last.
#[aerospike_macro::test]
async fn top_k_missing_order_key_ranks_last_with_an_operations_projection() {
    let _jobs = common::top_k_jobs().await;
    let Some(client) = top_k_client().await else {
        return;
    };
    let namespace = common::namespace();
    let set_name = common::rand_str(10);
    let write_policy = WritePolicy::default();

    for (id, score) in [(0, Some(3)), (1, Some(1)), (2, Some(2)), (3, None), (4, None)] {
        let key = as_key!(namespace, &set_name, id);
        let mut bins = vec![as_bin!("id", id)];
        if let Some(score) = score {
            bins.push(as_bin!("score", score));
        }
        client.put(&write_policy, &key, &bins).await.unwrap();
    }

    let mut statement = Statement::new(namespace, &set_name, Bins::All);
    statement.set_operations(vec![
        aerospike::operations::get_bin("id"),
        aerospike::operations::get_bin("score"),
    ]);
    statement.set_order_by("score", OrderByType::Integer, Order::Desc);
    statement.set_top_k(10);

    let ids = ranked_ids(&client, statement).await;
    assert_eq!(ids.len(), 5, "{ids:?}");
    assert_eq!(&ids[..3], &[0, 2, 1]);
    let mut tail = ids[3..].to_vec();
    tail.sort_unstable();
    assert_eq!(tail, vec![3, 4], "records without the key rank last");

    client.close().await.unwrap();
}

#[aerospike_macro::test]
async fn top_k_bytes_key_compares_unsigned() {
    let _jobs = common::top_k_jobs().await;
    let Some(client) = top_k_client().await else {
        return;
    };
    let namespace = common::namespace();
    let set_name = common::rand_str(10);
    let write_policy = WritePolicy::default();

    for (id, bytes) in [(0, vec![0x80u8]), (1, vec![0x7f]), (2, vec![0x01, 0xff])] {
        let key = as_key!(namespace, &set_name, id);
        client
            .put(
                &write_policy,
                &key,
                &[as_bin!("id", id), as_bin!("b", Value::Blob(bytes))],
            )
            .await
            .unwrap();
    }

    let mut statement = Statement::new(namespace, &set_name, Bins::All);
    statement.set_order_by("b", OrderByType::Bytes, Order::Asc);
    statement.set_top_k(3);
    assert_eq!(ranked_ids(&client, statement).await, vec![2, 1, 0]);

    client.close().await.unwrap();
}

#[aerospike_macro::test]
async fn top_k_k_above_match_count_returns_every_match_and_an_empty_set_nothing() {
    let _jobs = common::top_k_jobs().await;
    let Some(client) = top_k_client().await else {
        return;
    };
    let namespace = common::namespace();
    let set_name = common::rand_str(10);
    let write_policy = WritePolicy::default();

    let mut statement = Statement::new(namespace, &set_name, Bins::All);
    statement.set_order_by("id", OrderByType::Integer, Order::Desc);
    statement.set_top_k(10);
    assert!(ranked_ids(&client, statement).await.is_empty());

    for id in 0..3 {
        let key = as_key!(namespace, &set_name, id);
        client
            .put(&write_policy, &key, &[as_bin!("id", id)])
            .await
            .unwrap();
    }

    let mut statement = Statement::new(namespace, &set_name, Bins::All);
    statement.set_order_by("id", OrderByType::Integer, Order::Desc);
    statement.set_top_k(10);
    assert_eq!(ranked_ids(&client, statement).await, vec![2, 1, 0]);

    client.close().await.unwrap();
}

// An order key without k is sent as it is; the server, not the client,
// refuses it.
#[aerospike_macro::test]
async fn an_order_key_without_k_is_rejected_by_the_server() {
    let _jobs = common::top_k_jobs().await;
    let Some(client) = top_k_client().await else {
        return;
    };
    let namespace = common::namespace();
    let set_name = common::rand_str(10);
    let key = as_key!(namespace, &set_name, 1);
    client
        .put(&WritePolicy::default(), &key, &[as_bin!("id", 1)])
        .await
        .unwrap();

    let mut statement = Statement::new(namespace, &set_name, Bins::All);
    statement.set_order_by("id", OrderByType::Integer, Order::Desc);

    let results: Vec<_> = client
        .query(&QueryPolicy::default(), PartitionFilter::all(), statement)
        .await
        .expect("the client forwards the statement")
        .into_stream()
        .collect()
        .await;
    assert!(
        results.iter().any(Result::is_err),
        "the server must refuse an order key without k: {results:?}"
    );

    client.close().await.unwrap();
}

#[aerospike_macro::test]
async fn top_k_rejects_a_resumed_partition_filter() {
    let _jobs = common::top_k_jobs().await;
    let Some(client) = top_k_client().await else {
        return;
    };
    let namespace = common::namespace();
    let set_name = common::rand_str(10);

    let mut statement = Statement::new(namespace, &set_name, Bins::All);
    statement.set_order_by("id", OrderByType::Integer, Order::Desc);
    statement.set_top_k(3);

    let key = as_key!(namespace, &set_name, 1);
    let err = client
        .query(&QueryPolicy::default(), PartitionFilter::by_key(&key), statement)
        .await
        .expect_err("a filter with a resume digest must be refused");
    assert!(err.to_string().contains("can't resume a partition filter"), "{err}");

    client.close().await.unwrap();
}

// Client-side: no server round trip, so no gate.
#[aerospike_macro::test]
async fn top_k_rejects_an_order_key_produced_by_two_projection_operations() {
    let client = common::client().await;
    let namespace = common::namespace();

    let mut statement = Statement::new(namespace, "topk", Bins::All);
    statement.set_operations(vec![
        aerospike::operations::get_bin("score"),
        aerospike::operations::get_bin("score"),
    ]);
    statement.set_order_by("score", OrderByType::Integer, Order::Desc);
    statement.set_top_k(3);

    let err = client
        .query(&QueryPolicy::default(), PartitionFilter::all(), statement)
        .await
        .expect_err("a duplicate projection must be refused");
    assert!(err.to_string().contains("'score' is produced by more than one operation"), "{err}");

    let mut statement = Statement::new(namespace, "topk", Bins::All);
    statement.set_top_k(3);
    let err = client
        .query(&QueryPolicy::default(), PartitionFilter::all(), statement)
        .await
        .expect_err("k without an order key must be refused");
    assert!(err.to_string().contains("requires an order key"), "{err}");

    client.close().await.unwrap();
}

// On a cluster where a node predates Top-K the query fails up front instead
// of running unranked; on a capable cluster it runs.
#[aerospike_macro::test]
async fn top_k_fails_when_any_node_lacks_support() {
    let client = common::client().await;
    let namespace = common::namespace();
    let set_name = common::rand_str(10);

    for with_k in [true, false] {
        let mut statement = Statement::new(namespace, &set_name, Bins::All);
        statement.set_order_by("id", OrderByType::Integer, Order::Desc);
        if with_k {
            statement.set_top_k(3);
        }
        let result = client
            .query(&QueryPolicy::default(), PartitionFilter::all(), statement)
            .await;
        if cluster_supports_top_k(&client) {
            assert!(result.is_ok(), "{result:?}");
        } else {
            let err = result.expect_err("an older node must fail the query up front");
            assert!(err.to_string().contains("not supported by all nodes"), "{err}");
        }
    }

    client.close().await.unwrap();
}

/// A query resumes from a cursor that crossed a serde boundary into a fresh
/// `PartitionFilter` — pagination handed from one process to another.
/// Every record arrives exactly once across the pages.
#[aerospike_macro::test]
async fn query_resumes_from_a_serialized_cursor() {
    let client = common::client().await;
    let namespace = common::namespace();
    let set_name = common::rand_str(10);
    let wpolicy = WritePolicy::default();
    const RECORDS: i64 = 60;
    for i in 0..RECORDS {
        let key = as_key!(namespace, &set_name, i);
        client
            .put(&wpolicy, &key, &[as_bin!("bin", i)])
            .await
            .unwrap();
    }

    let mut qpolicy = QueryPolicy::default();
    qpolicy.max_records = 17;

    let mut seen = std::collections::HashSet::new();
    let mut pages = 0;
    let mut stored = serde_json::to_string(&PartitionFilter::all()).unwrap();
    loop {
        let pf: PartitionFilter = serde_json::from_str(&stored).unwrap();
        if pf.done() {
            break;
        }
        pages += 1;
        let statement = Statement::new(namespace, &set_name, Bins::All);
        let rs = client.query(&qpolicy, pf, statement).await.unwrap();
        let mut rs = rs.into_stream();
        while let Some(res) = rs.next().await {
            let rec = res.unwrap();
            let v = i64::try_from(&rec.bins["bin"]).unwrap();
            assert!(seen.insert(v), "record {v} delivered twice");
        }
        let pf = rs.partition_filter().unwrap();
        stored = serde_json::to_string(&pf).unwrap();
    }
    assert_eq!(seen.len(), RECORDS as usize, "every record exactly once");
    assert!(
        pages >= 4,
        "{pages} pages for {RECORDS} records at 17 per page"
    );
}

/// CLIENT-5998: the guardrail (212), the Top-K job limit (22) and Top-K no-retry,
/// checked from what the app sees. Tests needing server 8.2.2 skip on older ones.
mod guardrails_and_top_k_retries {
    use super::*;
    use aerospike::query::{CollectionIndexType, IndexType, Order, OrderByType};
    use std::collections::HashSet;

    const RECORDS: i64 = 400;
    const K: u32 = 10;
    /// How long a throttled run takes on every node.
    const RUN: Duration = Duration::from_secs(4);
    /// The guardrail or total timeout the tests set.
    const DEADLINE: Duration = Duration::from_secs(1);
    /// How late a stopped run may end; still well short of an unstopped `RUN`.
    const MARGIN: Duration = Duration::from_millis(1500);
    const _: () = assert!(DEADLINE.as_millis() + MARGIN.as_millis() < RUN.as_millis());

    /// Scores are distinct and not in key order, so a wrong merge shows up.
    fn score(id: i64) -> i64 {
        (id * 7919) % 100_003
    }

    /// Server 8.2.2 adds the query guardrail and the Top-K job limit.
    fn supports_guardrails(client: &Client) -> bool {
        client.nodes().iter().all(|n| *n.version() >= Version::new(8, 2, 2, 0))
    }

    /// The server stopped or refused the query with `rc`.
    fn is_server(e: &Error, rc: ResultCode) -> bool {
        matches!(e.kind(), ErrorKind::Server { rc: r, .. } if *r == rc)
    }

    /// The client gave up waiting (socket or total timeout).
    fn is_client_timeout(e: &Error) -> bool {
        matches!(e.kind(), ErrorKind::Timeout)
    }

    #[derive(Clone, Copy, Debug, PartialEq)]
    enum Kind {
        Scan,
        Query,
        TopK,
    }

    struct Fixture {
        client: Client,
        set: String,
        records: i64,
    }

    impl Fixture {
        async fn new(client: Client) -> Self {
            Self::with_records(client, RECORDS).await
        }

        /// Writes `records` records and an index on `score` into a new set.
        async fn with_records(client: Client, records: i64) -> Self {
            let set = format!("guardrail_{}", common::rand_str(8));
            let wp = WritePolicy::default();
            for id in 0..records {
                let key = Key::new(common::namespace(), set.as_str(), Value::from(id)).unwrap();
                client
                    .put(&wp, &key, &[as_bin!("id", id), as_bin!("score", score(id))])
                    .await
                    .unwrap();
            }
            client
                .create_index_on_bin(
                    &AdminPolicy::default(),
                    common::namespace(),
                    &set,
                    "score",
                    &format!("{set}_score"),
                    IndexType::Numeric,
                    CollectionIndexType::Default,
                    None,
                )
                .await
                .unwrap()
                .wait_till_complete(None)
                .await
                .unwrap();
            Fixture { client, set, records }
        }

        /// Drops the index and the records, as the other query tests do.
        async fn cleanup(self) {
            let apolicy = AdminPolicy::default();
            let index = format!("{}_score", self.set);
            let _ = self.client.drop_index(&apolicy, common::namespace(), &self.set, &index).await;
            let _ = self.client.truncate(&apolicy, common::namespace(), &self.set, 0).await;
        }

        fn statement(&self, kind: Kind) -> Statement {
            let mut stmt = Statement::new(common::namespace(), self.set.as_str(), Bins::from(["id", "score"]));
            match kind {
                Kind::Scan => (),
                Kind::Query => stmt.set_filter(Filter::range("score", 0, 1_000_000)),
                Kind::TopK => {
                    stmt.set_order_by("score", OrderByType::Integer, Order::Desc);
                    stmt.set_top_k(K);
                }
            }
            stmt
        }

        /// A policy whose run takes about `RUN` on every node.
        fn throttled(&self) -> QueryPolicy {
            let nodes = self.client.nodes().len() as u64;
            let mut policy = QueryPolicy::default();
            policy.records_per_second = (RECORDS as u64 / nodes / RUN.as_secs()).max(1) as u32;
            policy.base_policy.max_retries = 3;
            policy
        }

        /// Turns this set's guardrail on for `nodes` (0 turns it off).
        async fn set_guardrail(&self, nodes: &[Arc<Node>], ms: u64) {
            let ns = common::namespace();
            let command = format!("set-config:context=namespace;id={ns};set={};query-max-run-time-ms={ms}", self.set);
            set_config(nodes, &command).await;
        }

        /// Runs the query and returns what the app saw.
        async fn run(&self, policy: &QueryPolicy, kind: Kind) -> Outcome {
            let start = Instant::now();
            let mut ids = Vec::new();
            let mut errors = Vec::new();
            let mut stream = self
                .client
                .query(policy, PartitionFilter::all(), self.statement(kind))
                .await
                .unwrap()
                .into_stream();
            while let Some(item) = stream.next().await {
                match item {
                    Ok(record) => ids.push(match record.bins["id"] {
                        Value::Int(id) => id,
                        ref other => panic!("id bin: {other:?}"),
                    }),
                    Err(e) => errors.push(e),
                }
            }
            let nodes = self.client.nodes().len();
            Outcome { kind, records: self.records, nodes, ids, errors, elapsed: start.elapsed() }
        }
    }

    /// Applies a `set-config` command on every node in `nodes`.
    async fn set_config(nodes: &[Arc<Node>], command: &str) {
        for node in nodes {
            let reply = node.info(&AdminPolicy::default(), &[command]).await.unwrap();
            assert_eq!(reply.get(command).map(String::as_str), Some("ok"), "{command} on {}", node.name());
        }
    }

    /// Sets the Top-K job limit (`order-by-jobs-limit`) on `nodes`; 0 is no limit.
    async fn set_jobs_limit(nodes: &[Arc<Node>], limit: u32) {
        set_config(nodes, &format!("set-config:context=service;order-by-jobs-limit={limit}")).await;
    }

    /// The best `K` ids, best first, from the data the fixture wrote.
    fn expected_top_k(records: i64) -> Vec<i64> {
        let mut all: Vec<(i64, i64)> = (0..records).map(|id| (score(id), id)).collect();
        all.sort_unstable_by(|a, b| b.cmp(a));
        all.into_iter().take(K as usize).map(|(_, id)| id).collect()
    }

    struct Outcome {
        kind: Kind,
        records: i64,
        nodes: usize,
        ids: Vec<i64>,
        errors: Vec<Error>,
        elapsed: Duration,
    }

    impl Outcome {
        /// No error, and every record (or the exact top `K`) once.
        fn assert_complete(&self) {
            assert!(self.errors.is_empty(), "{:?}: unexpected errors {:?}", self.kind, self.errors);
            match self.kind {
                Kind::TopK => assert_eq!(self.ids, expected_top_k(self.records), "top-k is not the expected list"),
                Kind::Scan | Kind::Query => {
                    let unique: HashSet<_> = self.ids.iter().collect();
                    assert_eq!(self.ids.len(), unique.len(), "{:?}: duplicate records", self.kind);
                    assert_eq!(unique.len(), self.records as usize, "{:?}: missing records", self.kind);
                }
            }
        }

        /// Failed with errors that are all `expected`: a Top-K with one error and
        /// no rows, a scan or query with at most one error per node.
        fn assert_failed(&self, expected: &str, check: impl Fn(&Error) -> bool) {
            if self.kind == Kind::TopK {
                assert_eq!(self.errors.len(), 1, "TopK: expected one error, got {:?}", self.errors);
                assert!(self.ids.is_empty(), "partial top-k: {} rows with {}", self.ids.len(), self.errors[0]);
            } else {
                assert!((1..=self.nodes).contains(&self.errors.len()), "{:?}: errors {:?}", self.kind, self.errors);
                let unique: HashSet<_> = self.ids.iter().collect();
                assert_eq!(self.ids.len(), unique.len(), "{:?}: duplicate records", self.kind);
            }
            for e in &self.errors {
                assert!(check(e), "{:?}: expected {expected}, got {e}", self.kind);
            }
        }

        /// Every error came from the first attempt: the query was not retried.
        fn assert_not_retried(&self) {
            for e in &self.errors {
                assert_eq!(e.iteration(), Some(1), "{:?}: retried before failing: {e}", self.kind);
            }
        }

        /// Ended within `MARGIN` after `deadline`.
        fn assert_ended_at(&self, deadline: Duration) {
            assert!(
                self.elapsed >= deadline && self.elapsed < deadline + MARGIN,
                "{:?}: ended after {:?}, expected about {:?}",
                self.kind,
                self.elapsed,
                deadline
            );
        }
    }

    async fn fixture(kind: Kind) -> Option<Fixture> {
        let client = if kind == Kind::TopK { top_k_client().await? } else { common::client().await };
        if !supports_guardrails(&client) {
            println!("skipped: needs server 8.2.2");
            return None;
        }
        Some(Fixture::new(client).await)
    }

    /// The same table for a scan, a query and a Top-K: guardrail on or off,
    /// before or after the client's total timeout.
    async fn guardrail_and_total_timeout(kind: Kind) {
        let _jobs = common::top_k_jobs().await;
        let Some(f) = fixture(kind).await else { return };
        let nodes = f.client.nodes();
        let with_total = |ms: u32| {
            let mut policy = f.throttled();
            policy.base_policy.total_timeout = ms;
            policy
        };

        // Guardrail off, no total timeout: runs to the end.
        f.run(&with_total(0), kind).await.assert_complete();

        // Guardrail off, total timeout: the client times out, as before.
        let o = f.run(&with_total(1000), kind).await;
        o.assert_failed("a client timeout", is_client_timeout);
        o.assert_ended_at(DEADLINE);

        // Guardrail, no total timeout: the server stops it with 212, not retried.
        f.set_guardrail(&nodes, 1000).await;
        let o = f.run(&with_total(0), kind).await;
        o.assert_failed("QUERY_TIMEOUT (212)", |e| is_server(e, ResultCode::QueryTimeout));
        o.assert_not_retried();
        o.assert_ended_at(DEADLINE);

        // Guardrail before the total timeout: 212.
        let o = f.run(&with_total(3000), kind).await;
        o.assert_failed("QUERY_TIMEOUT (212)", |e| is_server(e, ResultCode::QueryTimeout));
        o.assert_not_retried();
        o.assert_ended_at(DEADLINE);

        // Total timeout before the guardrail: the request carries the client's
        // deadline too, so either side may end it.
        f.set_guardrail(&nodes, 3000).await;
        let o = f.run(&with_total(1000), kind).await;
        o.assert_failed("a client timeout or 212", |e| is_client_timeout(e) || is_server(e, ResultCode::QueryTimeout));
        o.assert_ended_at(DEADLINE);

        // Guardrail off again: runs to the end.
        f.set_guardrail(&nodes, 0).await;
        f.run(&with_total(0), kind).await.assert_complete();
        f.cleanup().await;
    }

    #[aerospike_macro::test]
    async fn a_scan_stops_at_the_guardrail_or_the_total_timeout_without_retrying() {
        guardrail_and_total_timeout(Kind::Scan).await;
    }

    #[aerospike_macro::test]
    async fn a_query_stops_at_the_guardrail_or_the_total_timeout_without_retrying() {
        guardrail_and_total_timeout(Kind::Query).await;
    }

    #[aerospike_macro::test]
    async fn a_top_k_stops_at_the_guardrail_or_the_total_timeout_without_retrying() {
        guardrail_and_total_timeout(Kind::TopK).await;
    }

    /// A socket timeout: a Top-K fails once with no rows; a scan or query
    /// keeps retrying until its retries run out, as before.
    #[aerospike_macro::test]
    async fn a_socket_timeout_ends_a_top_k_but_a_scan_or_query_retries() {
        let _jobs = common::top_k_jobs().await;
        let Some(f) = fixture(Kind::TopK).await else { return };
        let mut policy = f.throttled();
        policy.base_policy.socket_timeout = 500;

        let o = f.run(&policy, Kind::TopK).await;
        o.assert_failed("a client timeout", is_client_timeout);
        o.assert_not_retried();
        o.assert_ended_at(Duration::from_millis(500));

        // With no retries the error is the same: a timeout (9) with the socket
        // timeout as its cause. The one attempt of a stream is not counted
        // against `max_retries`, and a Top-K that was not retried does not say
        // that its retries ran out (-11).
        let mut no_retries = policy.clone();
        no_retries.base_policy.max_retries = 0;
        let o = f.run(&no_retries, Kind::TopK).await;
        o.assert_failed("a timeout over a socket timeout, and no -11", |e| {
            is_client_timeout(e)
                && e.cause().is_some_and(is_client_timeout)
                && !e.matches_client(&[ClientResultCode::MaxRetriesExceeded])
        });
        o.assert_not_retried();

        for kind in [Kind::Scan, Kind::Query] {
            let o = f.run(&policy, kind).await;
            let retried = o.errors.iter().any(|e| e.to_string().contains("Max retries exceeded"));
            assert!(retried, "{kind:?}: expected the retries to run out, got {:?}", o.errors);
        }
        f.cleanup().await;
    }

    /// A Top-K with socket and total 0 fails with a client timeout after 10 s,
    /// once, no rows. With its own socket timeout, or as a plain query, it completes.
    #[aerospike_macro::test]
    async fn a_top_k_with_no_timeouts_waits_at_most_10_seconds_for_its_reply() {
        const TOP_K_READ_TIMEOUT: Duration = Duration::from_secs(10);
        let _jobs = common::top_k_jobs().await;
        let Some(client) = top_k_client().await else { return };
        // The server's throttle bottoms out near 4 s for 400 records, so use
        // 1 600 per node at 100/s (~16 s) to run past 10 s.
        let nodes = client.nodes().len() as i64;
        let f = Fixture::with_records(client, 1_600 * nodes).await;
        let mut policy = QueryPolicy::default();
        policy.records_per_second = 100;
        policy.base_policy.max_retries = 3;
        // The default socket timeout is 30 s; this rule is for 0/0 (the Python SDK default).
        policy.base_policy.socket_timeout = 0;
        policy.base_policy.total_timeout = 0;

        let o = f.run(&policy, Kind::TopK).await;
        o.assert_failed("a client timeout", is_client_timeout);
        o.assert_not_retried();
        o.assert_ended_at(TOP_K_READ_TIMEOUT);

        let mut own_timeout = policy.clone();
        own_timeout.base_policy.socket_timeout = 30_000;
        f.run(&own_timeout, Kind::TopK).await.assert_complete();
        f.run(&policy, Kind::Query).await.assert_complete();
        f.cleanup().await;
    }

    /// A client whose per-node error-rate breaker opens after one error and
    /// closes again every two tends.
    async fn breaker_client() -> Option<Client> {
        let mut policy = common::client_policy().clone();
        policy.max_error_rate = 1;
        policy.error_rate_window = 2;
        let client = Client::new(&policy, &common::hosts().to_string()).await.unwrap();
        if cluster_supports_top_k(&client) {
            Some(client)
        } else {
            client.close().await.unwrap();
            None
        }
    }

    /// Opens `node`'s breaker: its next command fails before anything is sent.
    fn open_breaker(node: &Node) {
        for _ in 0..3 {
            node.incr_error_rate();
        }
    }

    /// Waits for the client's tend to close `node`'s breaker again.
    async fn wait_for_breaker_to_close(node: &Node) {
        let start = Instant::now();
        while node.error_rate_count() > 0 {
            assert!(start.elapsed() < Duration::from_secs(10), "{}: breaker never closed", node.name());
            aerospike_rt::sleep(Duration::from_millis(50)).await;
        }
    }

    /// One node fails before the request reaches it: the next round retries it,
    /// and the query returns its full, exact result.
    #[aerospike_macro::test]
    async fn a_node_that_failed_before_sending_is_retried_and_the_result_is_complete() {
        let _jobs = common::top_k_jobs().await;
        let Some(client) = breaker_client().await else { return };
        let f = Fixture::new(client).await;
        let victim = f.client.nodes().pop().unwrap();
        let mut policy = QueryPolicy::default();
        policy.base_policy.max_retries = 5;
        policy.base_policy.sleep_between_retries = 1000;

        for kind in [Kind::TopK, Kind::Query, Kind::Scan] {
            wait_for_breaker_to_close(&victim).await;
            open_breaker(&victim);
            let o = f.run(&policy, kind).await;
            o.assert_complete();
            assert!(o.elapsed >= Duration::from_millis(900), "{kind:?}: no retry round ({:?})", o.elapsed);
        }
        f.cleanup().await;
    }

    /// Whether each partition of the namespace has a second copy on another
    /// node, which a query goes to when the first node keeps failing.
    async fn has_a_second_copy(client: &Client) -> bool {
        let key = format!("namespace/{}", common::namespace());
        let nodes = client.nodes();
        let reply = nodes[0].info(&AdminPolicy::default(), &[&key]).await.unwrap();
        let copies: usize = reply[&key]
            .split(';')
            .find_map(|kv| kv.strip_prefix("effective_replication_factor="))
            .and_then(|v| v.parse().ok())
            .expect("the namespace reports its replication factor");
        nodes.len() > 1 && copies > 1
    }

    /// One node keeps failing before the request reaches it: a Top-K ends with
    /// one error and no rows, though the other nodes answered. Where another
    /// node holds a copy of its partitions, the retry goes there and the
    /// Top-K is complete.
    #[aerospike_macro::test]
    async fn a_top_k_whose_node_never_recovers_returns_no_rows() {
        let _jobs = common::top_k_jobs().await;
        let Some(client) = breaker_client().await else { return };
        let f = Fixture::new(client).await;
        let victim = f.client.nodes().pop().unwrap();
        let second_copy = has_a_second_copy(&f.client).await;
        let mut policy = QueryPolicy::default();
        policy.base_policy.max_retries = 2;
        policy.base_policy.sleep_between_retries = 300;

        let keep_open = {
            let victim = victim.clone();
            aerospike_rt::spawn(async move {
                loop {
                    open_breaker(&victim);
                    aerospike_rt::sleep(Duration::from_millis(50)).await;
                }
            })
        };
        let o = f.run(&policy, Kind::TopK).await;
        aerospike_rt::abort(keep_open);
        if second_copy {
            o.assert_complete();
        } else {
            assert_eq!(o.errors.len(), 1, "{:?}", o.errors);
            assert!(o.ids.is_empty(), "partial top-k: {} rows", o.ids.len());
        }
        f.cleanup().await;
    }

    /// Over the job limit a Top-K gets FORBIDDEN (22) at once, with the server's
    /// "retry later" text, no rows and no retry; queries already running complete.
    #[aerospike_macro::test]
    async fn a_top_k_over_the_job_limit_is_refused_with_22_and_not_retried() {
        let _jobs = common::top_k_jobs_limited().await;
        let Some(f) = fixture(Kind::TopK).await else { return };
        let nodes = f.client.nodes();
        let mut policy = f.throttled();
        // The server's "retry later" text is opt-in.
        policy.base_policy.error_detail_verbosity = 2;

        set_jobs_limit(&nodes, 1).await;
        let first = f.run(&policy, Kind::TopK);
        let second_and_query = async {
            aerospike_rt::sleep(RUN / 4).await; // the first Top-K is running
            (f.run(&policy, Kind::TopK).await, f.run(&policy, Kind::Query).await)
        };
        let (first, (second, query)) = futures::future::join(first, second_and_query).await;
        set_jobs_limit(&nodes, 0).await;

        second.assert_failed("FORBIDDEN (22)", |e| is_server(e, ResultCode::FailForbidden));
        second.assert_not_retried();
        assert!(second.elapsed < DEADLINE, "refused Top-K should fail at once: {:?}", second.elapsed);
        let message = second.errors[0].server_message().unwrap_or_default().to_string();
        assert!(
            message.contains("order-by-jobs-limit") && message.contains("retry later"),
            "the server's detail should reach the app: {}",
            second.errors[0]
        );
        first.assert_complete();
        query.assert_complete();
        f.cleanup().await;
    }

    /// With the job limit at 1, a Top-K stopped by the guardrail (212) frees its
    /// slot, so the next Top-K is admitted and completes.
    #[aerospike_macro::test]
    async fn a_top_k_stopped_by_the_guardrail_frees_its_job_slot() {
        let _jobs = common::top_k_jobs_limited().await;
        let Some(f) = fixture(Kind::TopK).await else { return };
        let nodes = f.client.nodes();
        let policy = f.throttled();

        set_jobs_limit(&nodes, 1).await;
        f.set_guardrail(&nodes, 1000).await;
        let stopped = f.run(&policy, Kind::TopK).await;
        f.set_guardrail(&nodes, 0).await;
        let next = f.run(&policy, Kind::TopK).await;
        set_jobs_limit(&nodes, 0).await;

        stopped.assert_failed("QUERY_TIMEOUT (212)", |e| is_server(e, ResultCode::QueryTimeout));
        stopped.assert_not_retried();
        next.assert_complete();
        f.cleanup().await;
    }

    /// A node closes a Top-K's connection: one error, no rows, no re-run. Needs
    /// 2+ nodes, `--ignored` and `AEROSPIKE_KILL_NODE_CMD` (restarts one node).
    #[aerospike_macro::test]
    #[ignore = "kills a node; needs AEROSPIKE_KILL_NODE_CMD"]
    async fn a_top_k_whose_connection_the_server_closes_is_not_retried() {
        let Ok(kill) = std::env::var("AEROSPIKE_KILL_NODE_CMD") else {
            println!("skipped: AEROSPIKE_KILL_NODE_CMD not set");
            return;
        };
        let _jobs = common::top_k_jobs().await;
        let Some(f) = fixture(Kind::TopK).await else { return };
        let size = f.client.nodes().len();
        if size < 2 {
            println!("skipped: needs two or more nodes");
            return;
        }
        let policy = f.throttled();
        let killer = async {
            aerospike_rt::sleep(RUN / 4).await; // the Top-K is running on every node
            let status = std::process::Command::new("sh").arg("-c").arg(&kill).status().unwrap();
            assert!(status.success(), "{kill}: {status}");
        };

        let (o, ()) = futures::future::join(f.run(&policy, Kind::TopK), killer).await;
        o.assert_failed("a client timeout", is_client_timeout);
        o.assert_not_retried();
        wait_for_cluster(&f.client, size).await;
        f.cleanup().await;
    }

    /// Waits until the client sees `size` nodes again and writes succeed.
    async fn wait_for_cluster(client: &Client, size: usize) {
        let start = Instant::now();
        let wp = WritePolicy::default();
        loop {
            let mut ready = client.nodes().len() == size;
            for id in 0..200 {
                if !ready {
                    break;
                }
                let key = Key::new(common::namespace(), "guardrail_probe", Value::from(id)).unwrap();
                ready = client.put(&wp, &key, &[as_bin!("p", 1)]).await.is_ok();
            }
            if ready {
                let _ = client.truncate(&AdminPolicy::default(), common::namespace(), "guardrail_probe", 0).await;
                return;
            }
            assert!(start.elapsed() < Duration::from_secs(60), "cluster did not recover to {size} nodes");
            aerospike_rt::sleep(Duration::from_millis(500)).await;
        }
    }

    /// One node rejects the query: a Top-K returns the error and no rows; a plain
    /// query keeps the rows it streamed. Needs 2+ nodes.
    #[aerospike_macro::test]
    async fn a_top_k_rejected_by_one_node_returns_no_partial_result() {
        let _jobs = common::top_k_jobs().await;
        let Some(f) = fixture(Kind::TopK).await else { return };
        let nodes = f.client.nodes();
        if nodes.len() < 2 {
            println!("skipped: needs two or more nodes");
            f.cleanup().await;
            return;
        }
        let victim = std::slice::from_ref(nodes.last().unwrap());
        f.set_guardrail(victim, 500).await;
        let policy = f.throttled();

        let o = f.run(&policy, Kind::TopK).await;
        o.assert_failed("QUERY_TIMEOUT (212)", |e| is_server(e, ResultCode::QueryTimeout));
        o.assert_not_retried();

        let o = f.run(&policy, Kind::Query).await;
        o.assert_failed("QUERY_TIMEOUT (212)", |e| is_server(e, ResultCode::QueryTimeout));
        assert!(!o.ids.is_empty(), "the query should keep the rows the other nodes streamed");
        f.set_guardrail(victim, 0).await;
        f.cleanup().await;
    }
}
