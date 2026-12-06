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

use crate::common;

use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;
use std::sync::Arc;

use futures::stream::StreamExt;

use aerospike::query::PartitionFilter;

use aerospike::*;
use aerospike_rt::time::Instant;

const EXPECTED: usize = 1000;

async fn create_test_set(client: &Client, no_records: usize) -> String {
    let namespace = common::namespace();
    let set_name = common::rand_str(10);

    let wpolicy = WritePolicy::default();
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

    set_name
}

#[aerospike_macro::test]
async fn scan_single_consumer() {
    let client = common::singleton_client().await;
    let namespace = common::namespace();
    let set_name = create_test_set(client, EXPECTED).await;

    let pf = PartitionFilter::all();
    let qpolicy = QueryPolicy::default();

    let stmt = Statement::new(namespace, &set_name, Bins::All);
    let rs = client.query(&qpolicy, pf, stmt).await.unwrap();

    let count = rs
        .into_stream()
        .filter(|res| futures::future::ready(res.is_ok()))
        .count()
        .await;
    assert_eq!(count, EXPECTED);

    // ================================ Select bins ====================

    let pf = PartitionFilter::all();
    let stmt = Statement::new(
        namespace,
        &set_name,
        Bins::Some(vec!["bin".into(), "bin2".into()]),
    );
    let rs = client.query(&qpolicy, pf, stmt).await.unwrap();
    let count = rs
        .into_stream()
        .filter(|res| futures::future::ready(res.is_ok() && res.as_ref().unwrap().bins.len() == 2))
        .count()
        .await;
    assert_eq!(count, EXPECTED);
}

#[aerospike_macro::test]
async fn scan_single_consumer_no_setname() {
    let client = common::singleton_client().await;
    let namespace = common::namespace();
    let set_name = "";

    let pf = PartitionFilter::all();
    let qpolicy = QueryPolicy::default();

    let stmt = Statement::new(namespace, set_name, Bins::All);
    let rs = client.query(&qpolicy, pf, stmt).await.unwrap();

    let count = rs
        .into_stream()
        .map(|res| futures::future::ready(res.unwrap()))
        .count()
        .await;

    // no need to check anything;
    assert!(count > 0);
}

#[aerospike_macro::test]
async fn scan_single_consumer_with_cancel() {
    let client = common::singleton_client().await;
    let namespace = common::namespace();
    let set_name = create_test_set(client, EXPECTED).await;

    let mut pf = PartitionFilter::all();
    let mut qpolicy = QueryPolicy::default();
    qpolicy.max_records = (EXPECTED / 3) as u64;
    // qpolicy.records_per_second = (EXPECTED / 4) as u32;
    // qpolicy.record_queue_size = 1;

    let mut count = 0;
    while !pf.done() {
        let stmt = Statement::new(namespace, &set_name, Bins::All);
        let rs = client.query(&qpolicy, pf, stmt).await.unwrap();

        count += rs
            .clone()
            .into_stream()
            .take(EXPECTED / 3)
            .filter(|res| futures::future::ready(res.is_ok()))
            .count()
            .await;

        // close the stream
        rs.close();

        assert!(!rs.is_active());
        pf = rs.partition_filter().unwrap();
        if count == 1000 {
            assert!(pf.done());
        }
    }
    assert_eq!(count, EXPECTED);
}

/// The no-loss contract under a genuine mid-stream cancel: unlike
/// `scan_single_consumer_with_cancel` (whose `take()` equals `max_records`,
/// so its channel buffer is empty when it closes), this consumes only half of
/// each round and closes with records still buffered. The resume cursor must
/// point at the last record *consumed*, not the last one fetched, so the
/// union of all rounds is every record exactly once — buffered-but-unseen
/// records are re-fetched, never skipped.
#[aerospike_macro::test]
async fn scan_cancel_midway_resumes_without_loss() {
    let client = common::singleton_client().await;
    let namespace = common::namespace();
    let set_name = create_test_set(client, EXPECTED).await;

    let mut qpolicy = QueryPolicy::default();
    qpolicy.max_records = 200;

    let mut pf = PartitionFilter::all();
    let mut seen = std::collections::HashSet::new();
    let mut consumed = 0usize;
    let mut rounds = 0usize;
    while !pf.done() {
        rounds += 1;
        assert!(rounds <= 100, "resume loop did not converge");

        let stmt = Statement::new(namespace, &set_name, Bins::None);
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
        consumed += got;
        drop(stream);
        rs.close();
        pf = rs.partition_filter().unwrap();
    }

    // The contract is at-least-once: every record seen, duplicates
    // permitted. A quiet run delivers exactly once, but under load a
    // mid-query retry can re-deliver records whose cursor commit went
    // stale with the retry's new delivery round.
    assert_eq!(seen.len(), EXPECTED, "records lost across cancel/resume");
    assert!(consumed >= seen.len());
}

/// A round that fails with records still queued must not deliver them
/// twice. The trigger is the one QE used: the consumer stops reading past
/// the server's query timeout, the server aborts the job with the client's
/// queue full, and the client retries the round. The retry resumes after the
/// last record queued, not the last one consumed, so the queued tail is
/// delivered once. Before the fix the extras equalled the queue size.
#[aerospike_macro::test]
async fn scan_retry_after_a_stalled_consumer_delivers_no_record_twice() {
    use std::collections::HashSet;
    use std::time::Duration;

    let client = common::singleton_client().await;
    let namespace = common::namespace();
    let set_name = common::rand_str(10);

    // More data than the socket buffers hold, so the server cannot finish
    // the scan while the consumer sleeps: 20,000 records of a kilobyte.
    const RECORDS: i64 = 20_000;
    let pad = as_bin!("pad", "x".repeat(1024));
    let ops: Arc<[aerospike::operations::Operation]> = vec![operations::put(&pad)].into();
    let bwp = BatchWritePolicy::default();
    let ids: Vec<i64> = (0..RECORDS).collect();
    for chunk in ids.chunks(1000) {
        let mut rows: Vec<BatchOperation> = chunk
            .iter()
            .map(|i| BatchOperation::write(&bwp, as_key!(namespace, &set_name, *i), Arc::clone(&ops)))
            .collect();
        client
            .batch(&BatchPolicy::write_default(), &mut rows)
            .await
            .unwrap();
        assert!(rows.iter().all(|r| r.error().is_none()), "seed write failed");
    }

    let mut qpolicy = QueryPolicy::default();
    qpolicy.record_queue_size = 256;
    // The socket timeout is also the job timeout the server is told.
    qpolicy.base_policy.total_timeout = 60_000;
    qpolicy.base_policy.socket_timeout = 1_000;
    qpolicy.base_policy.max_retries = 5;
    qpolicy.base_policy.sleep_between_retries = 0;

    let stmt = Statement::new(namespace, &set_name, Bins::All);
    let rs = client
        .query(&qpolicy, PartitionFilter::all(), stmt)
        .await
        .unwrap();
    let mut stream = rs.into_stream();
    let mut delivered = 0usize;
    let mut seen = HashSet::new();
    while let Some(item) = stream.next().await {
        let rec = item.expect("scan record");
        delivered += 1;
        seen.insert(rec.key.as_ref().unwrap().digest());
        if delivered == 1 {
            // Stop reading past the server's timeout: the job is aborted
            // while the queue is full, and the client retries the round.
            aerospike_rt::sleep(Duration::from_millis(2_500)).await;
        } else if delivered % 8 == 0 {
            // Slower than the stream, so the queue is still full when the
            // failed round's tail reaches the retry.
            aerospike_rt::sleep(Duration::from_micros(200)).await;
        }
    }

    assert_eq!(seen.len(), RECORDS as usize, "records lost");
    assert_eq!(
        delivered,
        seen.len(),
        "{} records delivered twice",
        delivered - seen.len()
    );
}

/// A scan that runs out of retry rounds says what happened in them, the way
/// a single-record command does: `MAX_RETRIES_EXCEEDED` on top, the last
/// node's failure as its cause, the earlier rounds' failures as sub-errors,
/// and the failing node and the number of rounds. The server paces the scan
/// at one record a second, so every round's socket goes quiet for longer
/// than the socket timeout. (The error was a bare "Max retries exceeded: 2",
/// code -1, with no node and no cause.)
#[aerospike_macro::test]
async fn scan_out_of_retries_reports_the_node_failures() {
    let client = common::singleton_client().await;
    let namespace = common::namespace();
    let set_name = create_test_set(client, 200).await;

    let mut qpolicy = QueryPolicy::default();
    qpolicy.records_per_second = 1;
    qpolicy.base_policy.total_timeout = 0;
    qpolicy.base_policy.socket_timeout = 150;
    qpolicy.base_policy.max_retries = 2;
    qpolicy.base_policy.sleep_between_retries = 0;

    let started = Instant::now();
    let stmt = Statement::new(namespace, &set_name, Bins::All);
    let rs = client
        .query(&qpolicy, PartitionFilter::all(), stmt)
        .await
        .unwrap();
    let mut stream = rs.into_stream();
    let mut failure = None;
    while let Some(item) = stream.next().await {
        if let Err(e) = item {
            failure = Some(e);
        }
    }
    let err = failure.expect("a scan paced past its socket timeout fails");

    assert_eq!(
        err.client_result_code(),
        Some(ClientResultCode::MaxRetriesExceeded),
        "{err}"
    );
    assert_eq!(err.result_code(), -11, "{err}");
    assert_eq!(err.iteration(), Some(3), "max_retries = 2 is three rounds: {err}");
    assert!(err.node().is_some(), "the node that failed last: {err}");
    // Every node fails in every round: the last failure is the cause, and
    // the others are the sub-errors.
    let nodes = client.nodes().len();
    assert_eq!(
        err.sub_errors().len(),
        3 * nodes - 1,
        "three rounds on {nodes} node(s), less the cause: {err}"
    );

    let cause = err.cause().expect("the last round's failure");
    assert!(matches!(cause.kind(), ErrorKind::Timeout), "{cause}");
    assert_eq!(cause.result_code(), 9, "a socket timeout: {cause}");
    assert!(
        started.elapsed() < std::time::Duration::from_secs(10),
        "three rounds of 150 ms, not a run to some other limit"
    );

    // No retries is one round, as for a single-record command, and with no
    // total timeout it still ends. (At 0 the budget was not checked at all:
    // this scan retried until its total timeout, or for ever without one.)
    qpolicy.base_policy.max_retries = 0;
    let started = Instant::now();
    let stmt = Statement::new(namespace, &set_name, Bins::All);
    let rs = client
        .query(&qpolicy, PartitionFilter::all(), stmt)
        .await
        .unwrap();
    let mut stream = rs.into_stream();
    let mut failure = None;
    while let Some(item) = stream.next().await {
        if let Err(e) = item {
            failure = Some(e);
        }
    }
    let err = failure.expect("one round, and it fails");

    assert_eq!(
        err.client_result_code(),
        Some(ClientResultCode::MaxRetriesExceeded),
        "{err}"
    );
    assert_eq!(err.iteration(), Some(1), "max_retries = 0 is one round: {err}");
    assert_eq!(
        err.sub_errors().len(),
        nodes - 1,
        "one round on {nodes} node(s), less the cause: {err}"
    );
    assert!(
        started.elapsed() < std::time::Duration::from_secs(5),
        "one round of 150 ms"
    );
}

/// A node that stops answering while the partition map still names it: the
/// round that times out on it is followed by one that asks the next replica
/// for its partitions, so the scan completes on the nodes that are left.
/// (Every round asked the first replica again, so the scan spent its whole
/// retry budget on the frozen node and failed, unless the tender dropped the
/// node first.)
///
/// Needs a cluster of several nodes with a replication factor above 1, and a
/// way to freeze one of them: `AEROSPIKE_FREEZE_HOSTS` (a seed),
/// `AEROSPIKE_FREEZE_NAMESPACE`, and `AEROSPIKE_FREEZE_CMD` and
/// `AEROSPIKE_THAW_CMD`, shell commands that stop and resume one node's
/// process (`podman pause <container>`, `kill -STOP <pid>`).
#[aerospike_macro::test]
async fn scan_moves_off_a_frozen_node_to_the_next_replica() {
    use std::collections::HashSet;
    use std::env;

    let (Ok(hosts), Ok(namespace), Ok(freeze), Ok(thaw)) = (
        env::var("AEROSPIKE_FREEZE_HOSTS"),
        env::var("AEROSPIKE_FREEZE_NAMESPACE"),
        env::var("AEROSPIKE_FREEZE_CMD"),
        env::var("AEROSPIKE_THAW_CMD"),
    ) else {
        eprintln!("  skipped: needs AEROSPIKE_FREEZE_HOSTS, _NAMESPACE, _CMD and AEROSPIKE_THAW_CMD");
        return;
    };
    let shell = |command: &str| {
        let status = std::process::Command::new("sh").arg("-c").arg(command).status().unwrap();
        assert!(status.success(), "{command}: {status}");
    };

    let client = Client::new(&ClientPolicy::default(), &hosts).await.unwrap();
    assert!(client.nodes().len() > 1, "one node has no next replica");

    const RECORDS: i64 = 2_000;
    let set_name = common::rand_str(10);
    let wpolicy = WritePolicy::default();
    for i in 0..RECORDS {
        let key = as_key!(namespace.as_str(), &set_name, i);
        client.put(&wpolicy, &key, &[as_bin!("i", i)]).await.unwrap();
    }

    let mut qpolicy = QueryPolicy::default();
    qpolicy.base_policy.total_timeout = 0;
    qpolicy.base_policy.socket_timeout = 1_000;
    qpolicy.base_policy.max_retries = 2;
    qpolicy.base_policy.sleep_between_retries = 0;

    shell(&freeze);
    let started = Instant::now();
    let stmt = Statement::new(namespace.as_str(), &set_name, Bins::All);
    let rs = client.query(&qpolicy, PartitionFilter::all(), stmt).await;
    let mut seen = HashSet::new();
    let mut failure = None;
    if let Ok(rs) = rs {
        let mut stream = rs.into_stream();
        while let Some(item) = stream.next().await {
            match item {
                Ok(rec) => {
                    seen.insert(rec.key.as_ref().unwrap().digest());
                }
                Err(e) => failure = Some(e),
            }
        }
    }
    let took = started.elapsed();
    shell(&thaw);

    assert!(failure.is_none(), "the scan failed after {took:?}: {}", failure.unwrap());
    assert_eq!(seen.len(), RECORDS as usize, "after {took:?}");
    println!("  every record from the nodes left, in {took:?}");
    client.close().await.unwrap();
}

/// A query with `Replica::Random` is refused on the first call with a
/// parameter error, as the Java and C clients do, instead of sending each
/// partition to an arbitrary node and failing after the retry budget. Every
/// query entry point builds the same tracker, so the stream, the callback
/// and the planned paths all reject it.
#[aerospike_macro::test]
async fn scan_with_a_random_replica_is_refused_up_front() {
    let client = common::singleton_client().await;
    let namespace = common::namespace();

    let mut qpolicy = QueryPolicy::default();
    qpolicy.base_policy.replica = aerospike::policy::Replica::Random;

    let started = Instant::now();
    let stmt = Statement::new(namespace, "any", Bins::None);
    let err = client
        .query(&qpolicy, PartitionFilter::all(), stmt)
        .await
        .expect_err("a random replica must be refused");
    assert!(matches!(err.kind(), ErrorKind::InvalidArgument), "{err:?}");
    assert!(err.to_string().contains("Invalid replica: Random"), "{err}");
    assert!(
        started.elapsed() < std::time::Duration::from_secs(1),
        "refused before any round trip, not after the retry budget"
    );

    let stmt = Statement::new(namespace, "any", Bins::None);
    let seen = Arc::new(AtomicUsize::new(0));
    let counter = Arc::clone(&seen);
    let err = client
        .query_foreach(&qpolicy, PartitionFilter::all(), stmt, move |_| {
            let counter = Arc::clone(&counter);
            async move {
                counter.fetch_add(1, Ordering::Relaxed);
                true
            }
        })
        .await
        .expect_err("the callback path refuses it too");
    assert!(err.to_string().contains("Invalid replica: Random"), "{err}");
    assert_eq!(seen.load(Ordering::Relaxed), 0);
}

/// The multi-consumer flavour of the no-loss contract: two concurrent
/// streams drain one recordset, so a partition's records are consumed out of
/// order across them. The delivery-sequence watermark must keep the cursor on
/// the contiguously consumed prefix — cancelling and resuming may re-deliver
/// (at-least-once) but must never skip a record a consumer left unconsumed.
#[aerospike_macro::test]
async fn scan_multi_consumer_cancel_resumes_without_loss() {
    let client = common::singleton_client().await;
    let namespace = common::namespace();
    let set_name = create_test_set(client, EXPECTED).await;

    let mut qpolicy = QueryPolicy::default();
    qpolicy.max_records = 200;

    let mut pf = PartitionFilter::all();
    let seen = Arc::new(std::sync::Mutex::new(std::collections::HashSet::new()));
    let mut consumed = 0usize;
    let mut rounds = 0usize;
    while !pf.done() {
        rounds += 1;
        assert!(rounds <= 300, "resume loop did not converge");

        let stmt = Statement::new(namespace, &set_name, Bins::None);
        let rs = client.query(&qpolicy, pf, stmt).await.unwrap();

        let consume = |n: usize| {
            let rs = rs.clone();
            let seen = seen.clone();
            async move {
                let mut stream = rs.into_stream();
                let mut got = 0usize;
                while got < n {
                    match stream.next().await {
                        Some(Ok(rec)) => {
                            seen.lock()
                                .unwrap()
                                .insert(rec.key.as_ref().unwrap().digest());
                            got += 1;
                        }
                        Some(Err(err)) => panic!("{err:?}"),
                        None => break,
                    }
                }
                got
            }
        };
        let (a, b) = futures::join!(consume(50), consume(50));
        consumed += a + b;
        rs.close();
        pf = rs.partition_filter().unwrap();
    }

    let distinct = seen.lock().unwrap().len();
    assert_eq!(
        distinct, EXPECTED,
        "records lost across multi-consumer cancel/resume"
    );
    // At-least-once: duplicates are permitted (a resume may re-deliver
    // records consumed beyond the contiguous prefix), never required.
    assert!(consumed >= distinct);
}

/// Cleanup contract: dropping the stream and recordset mid-scan — no explicit
/// close, no cursor read — must wind the query down (`Drop` closes, node
/// tasks unblock and end, half-read connections are invalidated rather than
/// pooled) and leave the client fully usable.
#[aerospike_macro::test]
async fn scan_drop_midway_leaves_client_usable() {
    let client = common::singleton_client().await;
    let namespace = common::namespace();
    let set_name = create_test_set(client, EXPECTED).await;

    for _ in 0..3 {
        let stmt = Statement::new(namespace, &set_name, Bins::All);
        let rs = client
            .query(&QueryPolicy::default(), PartitionFilter::all(), stmt)
            .await
            .unwrap();
        let mut stream = rs.into_stream();
        for _ in 0..50 {
            if stream.next().await.is_none() {
                break;
            }
        }
        // Drop stream and recordset mid-flight.
    }

    // The same client must still serve single commands and a full scan.
    let key = as_key!(namespace, &set_name, 0);
    client
        .get(&ReadPolicy::default(), &key, Bins::All)
        .await
        .unwrap();

    let stmt = Statement::new(namespace, &set_name, Bins::None);
    let rs = client
        .query(&QueryPolicy::default(), PartitionFilter::all(), stmt)
        .await
        .unwrap();
    let count = rs
        .into_stream()
        .filter(|res| futures::future::ready(res.is_ok()))
        .count()
        .await;
    assert_eq!(count, EXPECTED);
}

#[aerospike_macro::test]
async fn scan_single_consumer_with_cursor() {
    let client = common::singleton_client().await;
    let namespace = common::namespace();
    let set_name = create_test_set(client, EXPECTED).await;

    let mut pf = PartitionFilter::all();
    let mut qpolicy = QueryPolicy::default();
    qpolicy.max_records = (EXPECTED / 3) as u64;

    let mut count = 0;
    while !pf.done() {
        let stmt = Statement::new(namespace, &set_name, Bins::All);
        let rs = client.query(&qpolicy, pf, stmt).await.unwrap();

        count += rs
            .clone()
            .into_stream()
            .filter(|res| futures::future::ready(res.is_ok()))
            .count()
            .await;
        assert!(!rs.is_active());
        pf = rs.partition_filter().unwrap();
        if count == 1000 {
            assert!(pf.done());
        }
    }
    assert_eq!(count, EXPECTED);
}

#[aerospike_macro::test]
async fn scan_single_consumer_rps() {
    let client = common::singleton_client().await;

    // only run on single node clusters
    if client.nodes().len() != 1 {
        return;
    }

    let node_count = client.nodes().len();
    let namespace = common::namespace();
    let set_name = create_test_set(client, EXPECTED).await;

    let mut qpolicy = QueryPolicy::default();
    qpolicy.records_per_second = (EXPECTED / 3 / node_count) as u32;

    let start_time = Instant::now();
    let pf = PartitionFilter::all();
    let stmt = Statement::new(namespace, &set_name, Bins::All);
    let rs = client.query(&qpolicy, pf, stmt).await.unwrap();

    let count = rs
        .into_stream()
        .filter(|res| futures::future::ready(res.is_ok()))
        .count()
        .await;
    let duration = start_time.elapsed();
    assert_eq!(count, EXPECTED);

    // Should take at least 3 seconds due to rps
    assert!(duration.as_millis() > 3000);
}

#[aerospike_macro::test]
async fn scan_multi_consumer() {
    let client = common::singleton_client().await;
    let namespace = common::namespace();
    let set_name = create_test_set(client, EXPECTED).await;

    let mut qpolicy = QueryPolicy::default();
    qpolicy.record_queue_size = 4096;
    let pf = PartitionFilter::all();
    let stmt = Statement::new(namespace, &set_name, Bins::All);
    let rs = client.query(&qpolicy, pf, stmt).await.unwrap();

    let count = Arc::new(AtomicUsize::new(0));
    let mut threads = vec![];

    for _ in 0..8 {
        let count = count.clone();
        let rs = rs.clone();
        threads.push(aerospike_rt::spawn(async move {
            let ok = rs
                .into_stream()
                .filter(|res| futures::future::ready(res.is_ok()))
                .count()
                .await;
            count.fetch_add(ok, Ordering::Relaxed);
        }));
    }

    futures::future::join_all(threads).await;

    assert_eq!(count.load(Ordering::Relaxed), EXPECTED);
}

#[aerospike_macro::test]
async fn scan_single_consumer_stream() {
    let client = common::singleton_client().await;
    let namespace = common::namespace();
    let set_name = create_test_set(client, EXPECTED).await;

    let mut qpolicy = QueryPolicy::default();
    qpolicy.record_queue_size = 4096;
    let pf = PartitionFilter::all();
    let stmt = Statement::new(namespace, &set_name, Bins::All);
    let rs = client.query(&qpolicy, pf, stmt).await.unwrap();

    let count = Arc::new(AtomicUsize::new(0));
    let rs = rs.into_stream();
    tokio::pin!(rs);
    while let Some(res) = rs.next().await {
        if res.is_ok() {
            count.fetch_add(1, Ordering::Relaxed);
        }
    }

    assert_eq!(count.load(Ordering::Relaxed), EXPECTED);
}

#[aerospike_macro::test]
async fn scan_multi_consumer_stream() {
    let client = common::singleton_client().await;
    let namespace = common::namespace();
    let set_name = create_test_set(client, EXPECTED).await;

    let mut qpolicy = QueryPolicy::default();
    qpolicy.record_queue_size = 4096;
    let pf = PartitionFilter::all();
    let stmt = Statement::new(namespace, &set_name, Bins::All);
    let rs = client.query(&qpolicy, pf, stmt).await.unwrap();

    let count = Arc::new(AtomicUsize::new(0));
    let mut threads = vec![];

    for _ in 0..8 {
        let count = count.clone();
        let rs = rs.clone().into_stream();
        threads.push(aerospike_rt::spawn(async move {
            tokio::pin!(rs);
            while let Some(res) = rs.next().await {
                if res.is_ok() {
                    count.fetch_add(1, Ordering::Relaxed);
                }
            }
        }));
    }

    for t in threads {
        #[cfg(all(feature = "rt-tokio", not(feature = "rt-async-std")))]
        t.await.expect("Cannot join thread");
        #[cfg(all(feature = "rt-async-std", not(feature = "rt-tokio")))]
        t.await;
    }

    assert_eq!(count.load(Ordering::Relaxed), EXPECTED);
}
