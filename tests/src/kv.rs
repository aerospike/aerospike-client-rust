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
use aerospike::{
    as_bin, as_blob, as_geo, as_key, as_list, as_map, as_val, Bins, ReadPolicy, Value, WritePolicy,
};
use aerospike::{
    operations, ErrorKind, Expiration, GenerationPolicy, Key, ReadTouchTtl, RecordExistsAction,
    ResultCode,
};
use aerospike::{BatchOperation, BatchPolicy, BatchWritePolicy};
use aerospike_rt::sleep;
use aerospike_rt::time::Duration;

use crate::common::{self};

#[aerospike_macro::test]
async fn read_touch_ttl() {
    let client = common::client().await;
    let caps = common::ServerCapabilities::detect(&client).await;
    if !caps.explicit_record_ttl_allowed {
        eprintln!("read_touch_ttl: skipped — explicit client TTL not allowed on this namespace");
        return;
    }
    let namespace: &str = common::namespace();
    let set_name = &common::rand_str(10);
    let key = as_key!(namespace, set_name, -1);
    let bin = as_bin!("expireBinName", "expirevalue");

    // The server keeps the end of a record's life in whole seconds, and this
    // node may be busy with other tests: the test reads how long the record
    // has left instead of waiting for it to be gone, and leaves seconds of
    // room around every reading.
    let left = |record: &aerospike::Record| record.time_to_live().expect("the record expires").as_secs();
    let write_policy = WritePolicy::new(0, Expiration::Seconds(20));
    let bins = [bin.clone()];
    client.put(&write_policy, &key, &bins).await.unwrap();

    // A quarter of its life later, a read that resets the time to live
    // within the last 80% of it.
    sleep(Duration::from_secs(5)).await;
    let mut read_policy = ReadPolicy::default();
    read_policy.base_policy.read_touch_ttl = ReadTouchTtl::Percent(80);
    let record = client.get(&read_policy, &key, Bins::All).await.unwrap();
    assert!(record.bins.get(&bin.name) == Some(&bin.value));

    // The record has its whole life again: without the reset it would have
    // 15 seconds left at most.
    read_policy.base_policy.read_touch_ttl = ReadTouchTtl::DontReset;
    let record = client.get(&read_policy, &key, Bins::All).await.unwrap();
    assert!(record.bins.get(&bin.name) == Some(&bin.value));
    let after_reset = left(&record);
    assert!(after_reset > 15, "the read did not reset the time to live: {after_reset} s left");

    // A read that does not reset it leaves it running down.
    sleep(Duration::from_secs(2)).await;
    let record = client.get(&read_policy, &key, Bins::All).await.unwrap();
    let later = left(&record);
    assert!(later < after_reset, "a read that does not reset did: {after_reset} s left, then {later} s");
}

#[aerospike_macro::test]
async fn unknown_namespace_fails_with_invalid_namespace() {
    // A namespace missing from the partition map cannot appear by retrying,
    // so every single-key command must fail with the routing error itself,
    // not retry until the budget is spent and report MaxRetriesExceeded.
    let client = common::client().await;
    let rpolicy = ReadPolicy::default();
    let wpolicy = WritePolicy::default();
    let key = as_key!(common::rand_str(14), common::rand_str(10), -1);
    let bin = as_bin!("a", 1);

    let results = [
        ("get", client.get(&rpolicy, &key, Bins::All).await.map(drop)),
        ("exists", client.exists(&rpolicy, &key).await.map(drop)),
        ("put", client.put(&wpolicy, &key, std::slice::from_ref(&bin)).await),
        ("delete", client.delete(&wpolicy, &key).await.map(drop)),
        (
            "operate",
            client
                .operate(&wpolicy, &key, &[operations::put(&bin)])
                .await
                .map(drop),
        ),
    ];

    for (command, result) in results {
        let err = result.expect_err(command);
        assert!(
            matches!(err.kind(), ErrorKind::InvalidNamespace),
            "{command}: expected InvalidNamespace, got {err:?}"
        );
    }

    client.close().await.unwrap();
}

#[aerospike_macro::test]
async fn connect() {
    let client = common::client().await;
    let namespace: &str = common::namespace();
    let set_name = &common::rand_str(10);
    let policy = ReadPolicy::default();
    let wpolicy = WritePolicy::default();
    let key = as_key!(namespace, set_name, -1);

    common::delete_durably(&client, &wpolicy, &key)
        .await
        .unwrap();

    let bins = [
        as_bin!("bin999", "test string"),
        as_bin!("bin bool", true),
        as_bin!("bin vec![int]", as_list![1u32, 2u32, 3u32]),
        as_bin!("bin vec![u8]", as_blob!(vec![1u8, 2u8, 3u8])),
        as_bin!("bin map", as_map!(1 => 1, 2 => 2, 3 => "hi!", 4 => false)),
        as_bin!("bin f64", 1.64f64),
        as_bin!("bin Nil", None), // Writing None erases the bin!
        as_bin!(
            "bin Geo",
            as_geo!(format!(
                r#"{{ "type": "Point", "coordinates": [{}, {}] }}"#,
                17.119_381, 19.45612
            ))
        ),
        as_bin!("bin-name-len-15", "max. bin name length is 15 chars"),
    ];
    client.put(&wpolicy, &key, &bins).await.unwrap();

    let record = client.get(&policy, &key, Bins::All).await.unwrap();
    let bins = record.bins;
    assert_eq!(bins.len(), 8);
    assert_eq!(bins.get("bin bool"), Some(&Value::Bool(true)));
    assert_eq!(bins.get("bin999"), Some(&Value::from("test string")));
    assert_eq!(bins.get("bin vec![int]"), Some(&as_list![1u32, 2u32, 3u32]));
    assert_eq!(
        bins.get("bin vec![u8]"),
        Some(&as_blob!(vec![1u8, 2u8, 3u8]))
    );
    assert_eq!(
        bins.get("bin map"),
        Some(&as_map!(1 => 1, 2 => 2, 3 => "hi!", 4 => false))
    );
    assert_eq!(bins.get("bin f64"), Some(&Value::from(1.64f64)));
    assert_eq!(
        bins.get("bin Geo"),
        Some(&as_geo!(
            r#"{ "type": "Point", "coordinates": [17.119381, 19.45612] }"#
        ))
    );
    assert_eq!(
        bins.get("bin-name-len-15"),
        Some(&Value::from("max. bin name length is 15 chars"))
    );

    client.touch(&wpolicy, &key).await.unwrap();

    let bins = Bins::from(["bin999", "bin f64"]);
    let record = client.get(&policy, &key, bins).await.unwrap();
    assert_eq!(record.bins.len(), 2);

    let record = client.get(&policy, &key, Bins::None).await.unwrap();
    assert_eq!(record.bins.len(), 0);

    let exists = client.exists(&policy, &key).await.unwrap();
    assert!(exists);

    let bin = as_bin!("bin999", "test string");
    let ops = &[operations::put(&bin), operations::get()];
    client.operate(&wpolicy, &key, ops).await.unwrap();

    let existed = common::delete_durably(&client, &wpolicy, &key)
        .await
        .unwrap();
    assert!(existed);

    let existed = common::delete_durably(&client, &wpolicy, &key)
        .await
        .unwrap();
    assert!(!existed);

    client.close().await.unwrap();
}

/// A reply op with no bin name (the server's answer to `touch` / `get_header`
/// in one operate) is an op result, not a bin: it reaches `results` and never
/// creates a `""` entry in `bins`, on the single-key and the batch path alike.
#[aerospike_macro::test]
async fn operate_header_ops_do_not_create_a_nameless_bin() {
    let client = common::client().await;
    let namespace = common::namespace();
    let set_name = &common::rand_str(10);
    let key = as_key!(namespace, set_name, "touch");
    let wpolicy = WritePolicy::default();
    client
        .put(&wpolicy, &key, &[as_bin!("touchbin", "v")])
        .await
        .unwrap();

    let ops = [operations::touch(), operations::get_header()];
    let rec = client.operate(&wpolicy, &key, &ops).await.unwrap();
    assert!(
        rec.bins.is_empty(),
        "nameless op answer landed in bins: {:?}",
        rec.bins
    );
    assert_eq!(rec.results, Some(vec![Value::Nil]));

    let bin = as_bin!("touchbin", "w");
    let ops = [operations::put(&bin), operations::touch(), operations::get()];
    let rec = client.operate(&wpolicy, &key, &ops).await.unwrap();
    assert_eq!(rec.bins.get("touchbin"), Some(&as_val!("w")));
    assert!(!rec.bins.contains_key(""));

    // The batch path parses the same reply shape.
    let mut batch = vec![BatchOperation::write(
        &BatchWritePolicy::default(),
        key.clone(),
        vec![operations::touch(), operations::get_header()],
    )];
    client
        .batch(&BatchPolicy::write_default(), &mut batch)
        .await
        .unwrap();
    let record = batch[0].record().expect("the row succeeded");
    assert!(
        record.bins.is_empty(),
        "nameless op answer landed in batch bins: {:?}",
        record.bins
    );
    assert!(record
        .results
        .as_deref()
        .unwrap_or(&[])
        .iter()
        .all(|v| matches!(v, Value::Nil)));

    common::delete_durably(&client, &wpolicy, &key)
        .await
        .unwrap();
    client.close().await.unwrap();
}

/// Multiple operate results for the same scalar bin merge into MultiResult (read_command path).
#[aerospike_macro::test]
async fn operate_multi_op_same_bin_returns_multi_result() {
    let client = common::client().await;
    let namespace = common::namespace();
    let set_name = &common::rand_str(10);
    let key = as_key!(namespace, set_name, 1);
    let wpolicy = WritePolicy::default();

    client
        .put(&wpolicy, &key, &[as_bin!("count", 10i64)])
        .await
        .unwrap();

    let ops = &[operations::get_bin("count"), operations::get_bin("count")];
    let rec = client.operate(&wpolicy, &key, ops).await.unwrap();
    assert_eq!(
        rec.bins.get("count"),
        Some(&Value::MultiResult(vec![
            Value::from(10i64),
            Value::from(10i64)
        ]))
    );

    client.close().await.unwrap();
}

/// A silent write between two reads must still occupy its own result slot.
#[aerospike_macro::test]
async fn operate_mixed_read_write_keeps_results_aligned() {
    // get/add/get on one bin came back with two results for three ops, so
    // everything after the write was shifted a slot. Simple writes return
    // nothing of their own; the command has to ask for a slot per op.
    let client = common::client().await;
    let namespace = common::namespace();
    let set_name = &common::rand_str(10);
    let key = as_key!(namespace, set_name, 1);
    let wpolicy = WritePolicy::default();

    client
        .put(&wpolicy, &key, &[as_bin!("count", 10i64)])
        .await
        .unwrap();

    let ops = &[
        operations::get_bin("count"),
        operations::add(&as_bin!("count", 5i64)),
        operations::get_bin("count"),
    ];
    let rec = client.operate(&wpolicy, &key, ops).await.unwrap();

    // One slot per op, in op order: read 10, the write (no value), read 15.
    let results = rec.results.as_ref().expect("positional op results");
    assert_eq!(
        results.len(),
        ops.len(),
        "expected one result per op, got {results:?}"
    );
    assert_eq!(results[0], Value::from(10i64), "first read");
    assert!(
        results[1].is_nil(),
        "the write occupies a slot with no value, got {:?}",
        results[1]
    );
    assert_eq!(results[2], Value::from(15i64), "read after the add");

    // The bin view keeps the write's nil too, so it lines up with the ops.
    assert_eq!(
        rec.bins.get("count"),
        Some(&Value::MultiResult(vec![
            Value::from(10i64),
            Value::Nil,
            Value::from(15i64)
        ]))
    );

    client.close().await.unwrap();
}

/// The same shape through a mix of simple and CDT ops.
#[aerospike_macro::test]
async fn operate_simple_write_between_cdt_ops_keeps_results_aligned() {
    use aerospike::operations::lists;

    let client = common::client().await;
    let namespace = common::namespace();
    let set_name = &common::rand_str(10);
    let key = as_key!(namespace, set_name, 1);
    let wpolicy = WritePolicy::default();

    client
        .put(
            &wpolicy,
            &key,
            &[as_bin!("count", 1i64), as_bin!("l", as_list!(1i64, 2i64))],
        )
        .await
        .unwrap();

    let lpolicy = lists::ListPolicy::default();
    let ops = &[
        lists::append(&lpolicy, "l", Value::from(3i64)),
        operations::add(&as_bin!("count", 1i64)),
        lists::size("l"),
    ];
    let rec = client.operate(&wpolicy, &key, ops).await.unwrap();

    let results = rec.results.as_ref().expect("positional op results");
    assert_eq!(results.len(), ops.len(), "one result per op: {results:?}");
    assert_eq!(results[0], Value::from(3i64), "list size after append");
    assert!(results[1].is_nil(), "the add occupies its own slot");
    assert_eq!(results[2], Value::from(3i64), "list size read");

    client.close().await.unwrap();
}

/// A write-only operate reports each written bin, with the write's nil.
#[aerospike_macro::test]
async fn operate_write_only_reports_nil_bins() {
    let client = common::client().await;
    let namespace = common::namespace();
    let set_name = &common::rand_str(10);
    let key = as_key!(namespace, set_name, 1);
    let wpolicy = WritePolicy::default();

    let ops = &[
        operations::put(&as_bin!("name", "J. Smith")),
        operations::put(&as_bin!("visits", 1i64)),
    ];
    let rec = client.operate(&wpolicy, &key, ops).await.unwrap();

    assert_eq!(rec.bins.get("name"), Some(&Value::Nil));
    assert_eq!(rec.bins.get("visits"), Some(&Value::Nil));
    assert_eq!(rec.bins.len(), 2);

    client.close().await.unwrap();
}

#[aerospike_macro::test]
async fn operate_empty_ops_returns_parameter_error() {
    let client = common::client().await;
    let namespace = common::namespace();
    let set_name = &common::rand_str(10);
    let key = as_key!(namespace, set_name, 1);

    let wpolicy = WritePolicy::default();

    // Calling operate with an empty operations slice must be rejected
    // client-side with a ParameterError, instead of being forwarded to the
    // server (which would either reject it with an opaque error or perform
    // a meaningless round-trip). The server happens to also reject empty
    // ops with ParameterError, so we additionally verify that the error
    // message identifies the client-side guard — a server response would
    // carry the node address in that field instead.
    let result = client.operate(&wpolicy, &key, &[]).await;

    match result {
        Err(ref e)
            if e.server_result_code() == Some(ResultCode::ParameterError)
                && e.to_string().contains("no operations") => {}
        Err(other) => panic!(
            "expected client-side ParameterError ('operate called with no \
             operations'); got {:?}",
            other
        ),
        Ok(_) => panic!("expected ParameterError, got Ok"),
    }

    client.close().await.unwrap();
}

// ===== Java-parity write-policy tests =====
//
// Mirrors `TestReplace`, `TestGeneration`, and the basic `TestExpire`
// behaviors from the Java client's `sync/basic` suite. These exercise
// `RecordExistsAction` and `GenerationPolicy` shapes that weren't
// covered by the existing kv tests.

#[aerospike_macro::test]
async fn replace_drops_unreferenced_bins() {
    // RecordExistsAction::Replace deletes bins not referenced by the
    // new write — matching Java's TestReplace.replace().
    let client = common::client().await;
    let namespace = common::namespace();
    let set_name = &common::rand_str(10);
    let key = as_key!(namespace, set_name, "replacekey");

    let wpolicy = WritePolicy::default();
    let bin1 = as_bin!("bin1", "value1");
    let bin2 = as_bin!("bin2", "value2");
    let bin3 = as_bin!("bin3", "value3");

    common::delete_durably(&client, &wpolicy, &key)
        .await
        .unwrap();
    client.put(&wpolicy, &key, &[bin1, bin2]).await.unwrap();

    let mut replace_policy = WritePolicy::default();
    replace_policy.record_exists_action = RecordExistsAction::Replace;
    client.put(&replace_policy, &key, &[bin3]).await.unwrap();

    let policy = ReadPolicy::default();
    let record = client.get(&policy, &key, Bins::All).await.unwrap();
    assert!(
        !record.bins.contains_key("bin1"),
        "bin1 should have been dropped, found: {:?}",
        record.bins
    );
    assert!(
        !record.bins.contains_key("bin2"),
        "bin2 should have been dropped, found: {:?}",
        record.bins
    );
    assert_eq!(record.bins.get("bin3"), Some(&Value::from("value3")));

    client.close().await.unwrap();
}

#[aerospike_macro::test]
async fn replace_only_fails_when_record_missing() {
    // RecordExistsAction::ReplaceOnly must fail with KeyNotFound on a
    // non-existent record — matching Java's TestReplace.replaceOnly().
    let client = common::client().await;
    let namespace = common::namespace();
    let set_name = &common::rand_str(10);
    let key = as_key!(namespace, set_name, "replaceonlykey");

    let wpolicy = WritePolicy::default();
    common::delete_durably(&client, &wpolicy, &key)
        .await
        .unwrap();

    let mut replace_only = WritePolicy::default();
    replace_only.record_exists_action = RecordExistsAction::ReplaceOnly;
    let bin = as_bin!("bin", "value");

    match client.put(&replace_only, &key, &[bin]).await {
        Err(e) if e.server_result_code() == Some(ResultCode::KeyNotFoundError) => {}
        Err(other) => panic!("expected KeyNotFoundError, got: {:?}", other),
        Ok(_) => panic!("expected error, got Ok"),
    }

    client.close().await.unwrap();
}

#[aerospike_macro::test]
async fn generation_policy_expect_gen_equal() {
    // After two puts the record's generation is 2; a third put with
    // EXPECT_GEN_EQUAL=2 must succeed and a follow-up with the wrong
    // generation must fail with GenerationError. Matches Java
    // TestGeneration.generation().
    let client = common::client().await;
    let namespace = common::namespace();
    let set_name = &common::rand_str(10);
    let key = as_key!(namespace, set_name, "genkey");

    let wpolicy = WritePolicy::default();
    let policy = ReadPolicy::default();
    common::delete_durably(&client, &wpolicy, &key)
        .await
        .unwrap();

    client
        .put(&wpolicy, &key, &[as_bin!("genbin", "genvalue1")])
        .await
        .unwrap();
    client
        .put(&wpolicy, &key, &[as_bin!("genbin", "genvalue2")])
        .await
        .unwrap();

    let record = client.get(&policy, &key, Bins::All).await.unwrap();
    assert_eq!(record.bins.get("genbin"), Some(&Value::from("genvalue2")));
    let actual_gen = record.generation;

    // Same-generation write should succeed.
    let mut gen_match = WritePolicy::default();
    gen_match.generation_policy = GenerationPolicy::ExpectGenEqual;
    gen_match.generation = actual_gen;
    client
        .put(&gen_match, &key, &[as_bin!("genbin", "genvalue3")])
        .await
        .unwrap();

    // Mismatched-generation write must error.
    let mut gen_wrong = WritePolicy::default();
    gen_wrong.generation_policy = GenerationPolicy::ExpectGenEqual;
    gen_wrong.generation = 9999;
    match client
        .put(&gen_wrong, &key, &[as_bin!("genbin", "genvalue4")])
        .await
    {
        Err(e) if e.server_result_code() == Some(ResultCode::GenerationError) => {}
        Err(other) => panic!("expected GenerationError, got: {:?}", other),
        Ok(_) => panic!("expected GenerationError, got Ok"),
    }

    // The successful put left genvalue3; the failed one didn't apply.
    let record = client.get(&policy, &key, Bins::All).await.unwrap();
    assert_eq!(record.bins.get("genbin"), Some(&Value::from("genvalue3")));

    client.close().await.unwrap();
}

#[aerospike_macro::test]
async fn create_only_fails_when_record_exists() {
    // RecordExistsAction::CreateOnly must fail with KeyExistsError when
    // the record already exists — completes the Java-parity matrix
    // (Replace / ReplaceOnly / Generation already covered above).
    let client = common::client().await;
    let namespace = common::namespace();
    let set_name = &common::rand_str(10);
    let key = as_key!(namespace, set_name, "createonlykey");

    let wpolicy = WritePolicy::default();
    common::delete_durably(&client, &wpolicy, &key)
        .await
        .unwrap();
    client
        .put(&wpolicy, &key, &[as_bin!("bin", "first")])
        .await
        .unwrap();

    let mut create_only = WritePolicy::default();
    create_only.record_exists_action = RecordExistsAction::CreateOnly;
    match client
        .put(&create_only, &key, &[as_bin!("bin", "second")])
        .await
    {
        Err(e) if e.server_result_code() == Some(ResultCode::KeyExistsError) => {}
        Err(other) => panic!("expected KeyExistsError, got: {:?}", other),
        Ok(_) => panic!("expected KeyExistsError, got Ok"),
    }

    client.close().await.unwrap();
}

#[aerospike_macro::test]
async fn infinity_and_wildcard_are_rejected_not_fatal() {
    // INF and wildcard exist only as bounds inside msgpack payloads (CDT
    // arguments, expressions). Handing one to the client as an ordinary bin
    // value used to abort the whole process from `Value::particle_type`;
    // Java answers PARAMETER_ERROR. A client-side mistake in one command must
    // not take down the caller.
    let client = common::client().await;
    let namespace: &str = common::namespace();
    let set_name = &common::rand_str(10);
    let wpolicy = WritePolicy::default();
    let key = as_key!(namespace, set_name, "inf_wildcard");

    for value in [Value::Infinity, Value::Wildcard] {
        let bin = as_bin!("b", value.clone());
        let err = client
            .put(&wpolicy, &key, &[bin])
            .await
            .expect_err("storing INF/wildcard as a bin value must be an error");
        assert_eq!(
            err.result_code(),
            i32::from(u8::from(ResultCode::ParameterError)),
            "expected PARAMETER_ERROR for {value:?}, got {err:?}"
        );
    }

    // Same for a record key built from one.
    for value in [Value::Infinity, Value::Wildcard] {
        let bad_key = Key::new(namespace, set_name.as_str(), value.clone());
        assert!(
            bad_key.is_err(),
            "a key made from {value:?} must be rejected"
        );
    }

    // The connection is still usable: the failures above were per-command.
    client
        .put(&wpolicy, &key, &[as_bin!("b", 1)])
        .await
        .expect("client still works after a rejected value");
    let record = client
        .get(&ReadPolicy::default(), &key, Bins::All)
        .await
        .unwrap();
    assert_eq!(record.bins.get("b"), Some(&as_val!(1)));

    client.close().await.unwrap();
}

/// A foreign particle (`Value::Unknown`) round-trips through a whole-bin
/// write: the payload comes back byte-for-byte under the same particle-type
/// code, so a record copied through this client keeps bins it cannot
/// interpret. Anywhere other than a whole bin value it is still refused
/// client-side.
#[aerospike_macro::test]
async fn unknown_value_round_trips_as_a_bin_value() {
    let client = common::client().await;
    let namespace = common::namespace();
    let set_name = &common::rand_str(10);
    let key = as_key!(namespace, set_name, "unknown-particle");

    // 7 = JBLOB, a particle type the server knows and this client does not
    // interpret. Any payload is opaque to both sides.
    const JBLOB: u8 = 7;
    let payload: Vec<u8> = (0..64u8).map(|i| i.wrapping_mul(37)).collect();
    let bins = [
        as_bin!("foreign", Value::Unknown(JBLOB, payload.clone())),
        as_bin!("plain", 42),
    ];
    client
        .put(&WritePolicy::default(), &key, &bins)
        .await
        .unwrap();

    let record = client
        .get(&ReadPolicy::default(), &key, Bins::All)
        .await
        .unwrap();
    assert_eq!(record.bins["plain"], Value::Int(42));
    match &record.bins["foreign"] {
        Value::Unknown(code, bytes) => {
            assert_eq!(*code, JBLOB, "particle-type code must round-trip");
            assert_eq!(*bytes, payload, "payload must round-trip verbatim");
        }
        other => panic!("expected the foreign bin to decode as Value::Unknown, got {other:?}"),
    }

    // Also through an operate() bin write, and an empty payload.
    let ops = [operations::put(&as_bin!(
        "foreign",
        Value::Unknown(JBLOB, Vec::new())
    ))];
    client
        .operate(&WritePolicy::default(), &key, &ops)
        .await
        .unwrap();
    let record = client
        .get(&ReadPolicy::default(), &key, Bins::All)
        .await
        .unwrap();
    assert_eq!(record.bins["foreign"], Value::Unknown(JBLOB, Vec::new()));

    // Not inside a collection bin: refused before anything is sent.
    let nested = as_bin!("list", as_list![Value::Unknown(JBLOB, payload.clone())]);
    let err = client
        .put(&WritePolicy::default(), &key, &[nested])
        .await
        .unwrap_err();
    assert!(
        matches!(err.kind(), aerospike::ErrorKind::InvalidArgument),
        "nested Unknown must be a client-side argument error: {err}"
    );
    // Not as a key.
    assert!(Key::new(namespace, set_name, Value::Unknown(JBLOB, payload)).is_err());

    // Durable: a plain delete of an existing record is forbidden on an SC
    // namespace.
    common::delete_durably(&client, &WritePolicy::default(), &key)
        .await
        .unwrap();
}

/// `Record::time_to_live` must agree with the Java/Go/C clients: the server
/// keeps void times in whole seconds and the clients floor "now" to whole
/// seconds before subtracting, so a record written with a 500 s TTL and read
/// back within the same wall-clock second reports exactly 500 — never 499
/// from a fractional "now", and never 498.
///
/// The one thing the client cannot control is the server's clock. When it
/// runs ahead of the client's, a read in the last `skew` of each client
/// second sees a void time stamped in the *next* server second and reports
/// 501; when it runs behind, a read in the first `skew` of each second
/// reports 499 (the podman VM here has drifted both ways, by tens of
/// milliseconds). Neither is a client defect, so both are tolerated — but
/// only as a small minority of the same-second reads: a client that rounded
/// "now" instead of flooring it would push about half of them off 500. The
/// samples are spread over more than two seconds so that fraction means
/// something; packed into a few milliseconds, the whole loop lands in the
/// skew tail or misses it, which is what made this test flake under load.
#[aerospike_macro::test]
async fn ttl_read_back_matches_other_clients() {
    let client = common::client().await;
    if !common::ServerCapabilities::detect(&client)
        .await
        .explicit_record_ttl_allowed
    {
        eprintln!("skipped: this namespace does not allow an explicit record TTL");
        return;
    }
    let namespace = common::namespace();
    let set_name = common::rand_str(10);
    let write_policy = WritePolicy::new(0, Expiration::Seconds(500));
    let read_policy = ReadPolicy::default();
    let unix_now = || {
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_secs()
    };

    let mut same_second_reads = 0;
    let mut same_second_skewed = 0;
    for i in 0..200_i64 {
        let key = as_key!(namespace, &set_name, i);
        let before = unix_now();
        client
            .put(&write_policy, &key, &[as_bin!("v", i)])
            .await
            .unwrap();
        let record = client.get(&read_policy, &key, Bins::All).await.unwrap();
        let ttl = record.time_to_live().expect("record has a TTL");
        let after = unix_now();

        assert_eq!(ttl.subsec_nanos(), 0, "TTL is reported in whole seconds");
        let secs = ttl.as_secs();
        // A second ticking over between write and read lowers it by exactly
        // that many seconds; server clock skew moves it by at most one in
        // either direction.
        let elapsed = after - before;
        assert!(
            secs <= 501 && 500u64.saturating_sub(secs) <= elapsed + 1,
            "record {i}: reported {secs}s for a 500s TTL with {elapsed}s elapsed"
        );
        if elapsed == 0 {
            assert!(
                (499..=501).contains(&secs),
                "record {i}: same-second read must report the full TTL, got {secs}"
            );
            same_second_reads += 1;
            if secs != 500 {
                same_second_skewed += 1;
            }
        }
        aerospike_rt::sleep(Duration::from_millis(12)).await;
    }
    assert!(
        same_second_reads > 0,
        "at least one write/read pair should land in the same second"
    );
    assert!(
        same_second_skewed * 3 < same_second_reads,
        "{same_second_skewed} of {same_second_reads} same-second reads were off 500: \
         more than server clock skew explains, so \"now\" is not being floored"
    );
}
