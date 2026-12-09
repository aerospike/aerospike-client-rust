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

//! VECTOR particle and vector-distance expression integration tests.

use crate::common;

use std::collections::HashMap;

use futures::stream::StreamExt;

use aerospike::expressions::vector::{cosine_similarity, dot_product, euclidean_squared_distance};
use aerospike::expressions::{bin_exists, vector_bin};
use aerospike::operations::exp::{read_exp, ExpReadFlags};
use aerospike::query::{Order, OrderByType, PartitionFilter};
use aerospike::{
    as_bin, as_key, BatchOperation, BatchPolicy, BatchReadPolicy, BatchUdfPolicy, Bins, Client,
    QueryPolicy, ReadPolicy, Statement, Value, Vector, VectorElementType, WritePolicy,
};

/// Whether every node of the cluster serves vectors (server 8.2.1).
fn cluster_supports_vector(client: &Client) -> bool {
    client
        .nodes()
        .iter()
        .all(|node| node.version().supports_vector())
}

/// A client for a test that stores vectors, or `None` when a node lacks
/// vector support, which makes the test a no-op.
async fn vector_client() -> Option<Client> {
    let client = common::client().await;
    if cluster_supports_vector(&client) {
        Some(client)
    } else {
        client.close().await.unwrap();
        None
    }
}

async fn write_query_vector(client: &aerospike::Client, key: &aerospike::Key, v: &Vector) {
    let wpolicy = WritePolicy::default();
    common::delete_durably(client, &wpolicy, key).await.unwrap();
    let bins = vec![as_bin!("embedding", v.clone())];
    client.put(&wpolicy, key, &bins).await.unwrap();
}

fn float_bin(rec: &aerospike::Record, name: &str) -> f64 {
    match rec.bins.get(name) {
        Some(aerospike::Value::Float(f)) => f64::from(f.clone()),
        other => panic!("expected float bin {name:?}, got {other:?}"),
    }
}

#[aerospike_macro::test]
async fn vectors_round_trip_through_server() {
    let Some(client) = vector_client().await else {
        return;
    };
    let namespace = common::namespace();
    let set_name = common::rand_str(10);
    let key = as_key!(namespace, &set_name, "round-trip");
    let write_policy = WritePolicy::default();
    let expected = vec![
        ("f16", Vector::float16(vec![0x3c00, 0x4000])),
        ("i32", Vector::int32(vec![-1, 0, 1])),
        ("f32", Vector::float32(vec![0.5, -1.5, 2.0])),
        ("f64", Vector::float64(vec![0.25, -0.5, 1.0])),
        (
            "f32-extremes",
            Vector::float32(vec![f32::MAX, f32::MIN, f32::MIN_POSITIVE, -0.0]),
        ),
        (
            "f64-extremes",
            Vector::float64(vec![f64::MAX, f64::MIN, f64::MIN_POSITIVE, -0.0]),
        ),
        ("f16-extremes", Vector::float16(vec![0x7bff, 0xfbff, 0x0001, 0x8000])),
    ];

    common::delete_durably(&client, &write_policy, &key)
        .await
        .unwrap();
    let bins = expected
        .iter()
        .map(|(name, vector)| as_bin!(*name, vector.clone()))
        .collect::<Vec<_>>();
    client.put(&write_policy, &key, &bins).await.unwrap();

    let record = client
        .get(&Default::default(), &key, Bins::All)
        .await
        .unwrap();
    for (name, vector) in expected {
        assert_eq!(
            record.bins.get(name),
            Some(&Value::Vector(vector)),
            "vector bin {name} should round-trip through the server"
        );
    }

    client.close().await.unwrap();
}

#[aerospike_macro::test]
async fn vector_bin_can_be_absent_without_being_an_empty_vector() {
    let Some(client) = vector_client().await else {
        return;
    };
    let namespace = common::namespace();
    let set_name = common::rand_str(10);
    let key = as_key!(namespace, &set_name, "missing-vector");
    let write_policy = WritePolicy::default();

    common::delete_durably(&client, &write_policy, &key)
        .await
        .unwrap();
    client
        .put(&write_policy, &key, &[as_bin!("scalar", 42)])
        .await
        .unwrap();

    let record = client
        .get(&Default::default(), &key, Bins::All)
        .await
        .unwrap();
    assert!(
        !record.bins.contains_key("vector"),
        "an absent vector bin must not be materialized as an empty vector"
    );
    assert_eq!(record.bins.get("scalar"), Some(&Value::Int(42)));

    client.close().await.unwrap();
}

#[aerospike_macro::test]
async fn multiple_vector_and_scalar_bins_in_one_record() {
    let Some(client) = vector_client().await else {
        return;
    };
    let namespace = common::namespace();
    let set_name = common::rand_str(10);
    let key = as_key!(namespace, &set_name, "multi-bin");
    let write_policy = WritePolicy::default();

    common::delete_durably(&client, &write_policy, &key)
        .await
        .unwrap();

    let f32v = Vector::float32(vec![1.0, 2.0, 3.0]);
    let f64v = Vector::float64(vec![-1.5, 0.0, 2.5, 9.0]);
    let i32v = Vector::int32(vec![i32::MIN, 0, i32::MAX]);
    let bins = vec![
        as_bin!("v_f32", f32v.clone()),
        as_bin!("v_f64", f64v.clone()),
        as_bin!("v_i32", i32v.clone()),
        as_bin!("scalar", 7),
        as_bin!("label", "embedding"),
    ];
    client.put(&write_policy, &key, &bins).await.unwrap();

    let record = client
        .get(&Default::default(), &key, Bins::All)
        .await
        .unwrap();
    assert_eq!(record.bins.get("v_f32"), Some(&Value::Vector(f32v)));
    assert_eq!(record.bins.get("v_f64"), Some(&Value::Vector(f64v)));
    assert_eq!(record.bins.get("v_i32"), Some(&Value::Vector(i32v)));
    assert_eq!(record.bins.get("scalar"), Some(&Value::Int(7)));
    assert_eq!(
        record.bins.get("label"),
        Some(&Value::String("embedding".to_string()))
    );

    client.close().await.unwrap();
}

#[aerospike_macro::test]
async fn overwriting_a_vector_bin_replaces_element_type_and_dimensions() {
    let Some(client) = vector_client().await else {
        return;
    };
    let namespace = common::namespace();
    let set_name = common::rand_str(10);
    let key = as_key!(namespace, &set_name, "overwrite");
    let write_policy = WritePolicy::default();

    common::delete_durably(&client, &write_policy, &key)
        .await
        .unwrap();

    let first = Vector::float32(vec![1.0, 2.0, 3.0, 4.0]);
    client
        .put(&write_policy, &key, &[as_bin!("embedding", first)])
        .await
        .unwrap();

    let replacement = Vector::int32(vec![9, -9]);
    client
        .put(
            &write_policy,
            &key,
            &[as_bin!("embedding", replacement.clone())],
        )
        .await
        .unwrap();

    let record = client
        .get(&Default::default(), &key, Bins::All)
        .await
        .unwrap();
    assert_eq!(
        record.bins.get("embedding"),
        Some(&Value::Vector(replacement)),
        "the second write must fully replace the first (type and dimensions)"
    );

    client.close().await.unwrap();
}

#[aerospike_macro::test]
async fn a_vector_bin_can_be_replaced_by_a_scalar_and_back() {
    let Some(client) = vector_client().await else {
        return;
    };
    let namespace = common::namespace();
    let set_name = common::rand_str(10);
    let key = as_key!(namespace, &set_name, "type-churn");
    let write_policy = WritePolicy::default();

    common::delete_durably(&client, &write_policy, &key)
        .await
        .unwrap();

    let v = Vector::float32(vec![0.1, 0.2]);
    client
        .put(&write_policy, &key, &[as_bin!("b", v.clone())])
        .await
        .unwrap();

    client
        .put(&write_policy, &key, &[as_bin!("b", 123)])
        .await
        .unwrap();
    let record = client
        .get(&Default::default(), &key, Bins::All)
        .await
        .unwrap();
    assert_eq!(record.bins.get("b"), Some(&Value::Int(123)));

    let v2 = Vector::float64(vec![9.0, 8.0, 7.0]);
    client
        .put(&write_policy, &key, &[as_bin!("b", v2.clone())])
        .await
        .unwrap();
    let record = client
        .get(&Default::default(), &key, Bins::All)
        .await
        .unwrap();
    assert_eq!(record.bins.get("b"), Some(&Value::Vector(v2)));

    client.close().await.unwrap();
}

#[aerospike_macro::test]
async fn reading_selected_bins_returns_only_the_requested_vector() {
    let Some(client) = vector_client().await else {
        return;
    };
    let namespace = common::namespace();
    let set_name = common::rand_str(10);
    let key = as_key!(namespace, &set_name, "select");
    let write_policy = WritePolicy::default();

    common::delete_durably(&client, &write_policy, &key)
        .await
        .unwrap();

    let wanted = Vector::float32(vec![1.0, 2.0]);
    let bins = vec![
        as_bin!("wanted", wanted.clone()),
        as_bin!("other", Vector::int32(vec![5, 6, 7])),
    ];
    client.put(&write_policy, &key, &bins).await.unwrap();

    let record = client
        .get(&Default::default(), &key, Bins::Some(vec!["wanted".into()]))
        .await
        .unwrap();
    assert_eq!(record.bins.get("wanted"), Some(&Value::Vector(wanted)));
    assert!(
        !record.bins.contains_key("other"),
        "a selective read must not return unrequested bins"
    );

    client.close().await.unwrap();
}

#[aerospike_macro::test]
async fn single_dimension_vector_round_trips_through_server() {
    let Some(client) = vector_client().await else {
        return;
    };
    let namespace = common::namespace();
    let set_name = common::rand_str(10);
    let key = as_key!(namespace, &set_name, "one-dim");
    let write_policy = WritePolicy::default();

    common::delete_durably(&client, &write_policy, &key)
        .await
        .unwrap();

    let v = Vector::float32(vec![42.5]);
    client
        .put(&write_policy, &key, &[as_bin!("embedding", v.clone())])
        .await
        .unwrap();

    let record = client
        .get(&Default::default(), &key, Bins::All)
        .await
        .unwrap();
    assert_eq!(record.bins.get("embedding"), Some(&Value::Vector(v)));

    client.close().await.unwrap();
}

#[aerospike_macro::test]
async fn element_type_is_preserved_distinctly_through_the_server() {
    let Some(client) = vector_client().await else {
        return;
    };
    let namespace = common::namespace();
    let set_name = common::rand_str(10);
    let key = as_key!(namespace, &set_name, "types");
    let write_policy = WritePolicy::default();

    common::delete_durably(&client, &write_policy, &key)
        .await
        .unwrap();

    let f16 = Vector::float16(vec![0x3c00]);
    let i32v = Vector::int32(vec![1]);
    let f32v = Vector::float32(vec![1.0]);
    let f64v = Vector::float64(vec![1.0]);
    let bins = vec![
        as_bin!("f16", f16.clone()),
        as_bin!("i32", i32v.clone()),
        as_bin!("f32", f32v.clone()),
        as_bin!("f64", f64v.clone()),
    ];
    client.put(&write_policy, &key, &bins).await.unwrap();

    let record = client
        .get(&Default::default(), &key, Bins::All)
        .await
        .unwrap();

    let element_type = |name: &str| match record.bins.get(name) {
        Some(Value::Vector(v)) => v.element_type(),
        other => panic!("expected vector bin {name:?}, got {other:?}"),
    };
    assert_eq!(element_type("f16"), VectorElementType::Float16);
    assert_eq!(element_type("i32"), VectorElementType::Int32);
    assert_eq!(element_type("f32"), VectorElementType::Float32);
    assert_eq!(element_type("f64"), VectorElementType::Float64);

    assert_eq!(record.bins.get("f32"), Some(&Value::Vector(f32v.clone())));
    assert_eq!(record.bins.get("f64"), Some(&Value::Vector(f64v.clone())));
    assert_ne!(Value::Vector(f32v), Value::Vector(f64v));

    client.close().await.unwrap();
}

#[aerospike_macro::test]
async fn signed_zeros_survive_the_server_bit_exact() {
    let Some(client) = vector_client().await else {
        return;
    };
    let namespace = common::namespace();
    let set_name = common::rand_str(10);
    let key = as_key!(namespace, &set_name, "bits");
    let write_policy = WritePolicy::default();

    common::delete_durably(&client, &write_policy, &key)
        .await
        .unwrap();

    let f32v = Vector::float32(vec![-0.0, 0.0]);
    let f64v = Vector::float64(vec![-0.0, 0.0]);
    let f16v = Vector::float16(vec![0x8000, 0x0000]);
    client
        .put(
            &write_policy,
            &key,
            &[
                as_bin!("f32", f32v.clone()),
                as_bin!("f64", f64v.clone()),
                as_bin!("f16", f16v.clone()),
            ],
        )
        .await
        .unwrap();

    let record = client
        .get(&Default::default(), &key, Bins::All)
        .await
        .unwrap();
    assert_eq!(record.bins.get("f32"), Some(&Value::Vector(f32v)));
    assert_eq!(record.bins.get("f64"), Some(&Value::Vector(f64v)));
    assert_eq!(record.bins.get("f16"), Some(&Value::Vector(f16v)));

    assert_ne!(
        Value::Vector(Vector::float32(vec![-0.0])),
        Value::Vector(Vector::float32(vec![0.0]))
    );

    client.close().await.unwrap();
}

// An empty vector has no meaning on the server, so the client refuses it
// before anything is sent.
#[aerospike_macro::test]
async fn empty_vectors_are_rejected_client_side() {
    for result in [
        Vector::try_float16(vec![]),
        Vector::try_int32(vec![]),
        Vector::try_float32(vec![]),
        Vector::try_float64(vec![]),
    ] {
        let err = result.expect_err("an empty vector must be refused");
        assert!(err.to_string().contains("at least 1 dimension"), "{err}");
    }
}

// NaN and the infinities are refused at construction, for every float width.
#[aerospike_macro::test]
async fn non_finite_elements_are_rejected_client_side() {
    assert!(Vector::try_float32(vec![1.0, f32::NAN]).is_err());
    assert!(Vector::try_float32(vec![f32::INFINITY]).is_err());
    assert!(Vector::try_float32(vec![f32::NEG_INFINITY]).is_err());
    assert!(Vector::try_float64(vec![f64::NAN]).is_err());
    assert!(Vector::try_float64(vec![f64::INFINITY]).is_err());
    assert!(Vector::try_float64(vec![0.0, f64::NEG_INFINITY]).is_err());
    // float16 +inf, -inf and a NaN, as bit patterns.
    for pattern in [0x7c00u16, 0xfc00, 0x7e00] {
        assert!(Vector::try_float16(vec![pattern]).is_err(), "{pattern:#06x}");
    }
    // The finite extremes are fine.
    assert!(Vector::try_float32(vec![f32::MAX, f32::MIN]).is_ok());
    assert!(Vector::try_float64(vec![f64::MAX, f64::MIN]).is_ok());
    assert!(Vector::try_float16(vec![0x7bff, 0xfbff]).is_ok());
}

// A vector nested anywhere in a UDF's arguments is subject to the same
// cluster check as a vector bin: on a cluster with a node that predates
// vectors the call fails before anything is sent. The positive path is the
// round-trip tests above.
#[aerospike_macro::test]
async fn vector_udf_arguments_are_checked_against_the_cluster() {
    let client = common::client().await;
    if cluster_supports_vector(&client) {
        client.close().await.unwrap();
        return;
    }
    let namespace = common::namespace();
    let set_name = common::rand_str(10);
    let key = as_key!(namespace, &set_name, "udf-args");
    let vector = Value::Vector(Vector::float32(vec![1.0, 2.0]));

    for args in [
        vec![vector.clone()],
        vec![Value::from(1), Value::List(vec![vector.clone()])],
    ] {
        let err = client
            .execute_udf(
                &WritePolicy::default(),
                &key,
                "vector_example",
                "echo",
                &args,
            )
            .await
            .expect_err("a vector argument must be refused on an unsupported cluster");
        assert!(err.to_string().contains("not supported by all nodes"), "{err}");
    }

    let mut ops = vec![BatchOperation::udf(
        &BatchUdfPolicy::default(),
        key.clone(),
        "vector_example",
        "echo",
        vec![vector],
    )];
    let refused = match client.batch(&BatchPolicy::default(), &mut ops).await {
        Err(err) => err.to_string(),
        Ok(()) => ops[0]
            .error()
            .map(ToString::to_string)
            .unwrap_or_default(),
    };
    assert!(refused.contains("not supported by all nodes"), "{refused}");

    client.close().await.unwrap();
}

#[aerospike_macro::test]
async fn int32_vector_preserves_full_signed_range() {
    let Some(client) = vector_client().await else {
        return;
    };
    let namespace = common::namespace();
    let set_name = common::rand_str(10);
    let key = as_key!(namespace, &set_name, "i32-range");
    let write_policy = WritePolicy::default();

    common::delete_durably(&client, &write_policy, &key)
        .await
        .unwrap();

    let v = Vector::int32(vec![i32::MIN, -1, 0, 1, i32::MAX]);
    client
        .put(&write_policy, &key, &[as_bin!("embedding", v.clone())])
        .await
        .unwrap();

    let record = client
        .get(&Default::default(), &key, Bins::All)
        .await
        .unwrap();
    assert_eq!(record.bins.get("embedding"), Some(&Value::Vector(v)));

    client.close().await.unwrap();
}

#[aerospike_macro::test]
async fn large_vector_crossing_16bit_length_boundary_round_trips() {
    let Some(client) = vector_client().await else {
        return;
    };
    let namespace = common::namespace();
    let set_name = common::rand_str(10);
    let key = as_key!(namespace, &set_name, "large");
    let write_policy = WritePolicy::default();

    common::delete_durably(&client, &write_policy, &key)
        .await
        .unwrap();

    let data: Vec<f64> = (0..9000).map(|i| i as f64 * 0.5).collect();
    let v = Vector::float64(data);
    client
        .put(&write_policy, &key, &[as_bin!("embedding", v.clone())])
        .await
        .unwrap();

    let record = client
        .get(&Default::default(), &key, Bins::All)
        .await
        .unwrap();
    assert_eq!(record.bins.get("embedding"), Some(&Value::Vector(v)));

    client.close().await.unwrap();
}

/// A refused write: the server answers `PARAMETER_ERROR` and nothing is stored.
async fn assert_refused_as_parameter_error(
    client: &Client,
    key: &aerospike::Key,
    result: Result<(), aerospike::Error>,
    what: &str,
) {
    let err = result.expect_err(&format!("{what} must be refused by the server"));
    assert_eq!(
        err.server_result_code(),
        Some(aerospike::ResultCode::ParameterError),
        "{what}: {err}"
    );
    assert!(
        !client.exists(&Default::default(), key).await.unwrap(),
        "{what}: nothing must be stored"
    );
}

// A vector is a bin of its own, never a list or map element: the server
// refuses it in any list or map walk, as a client value, a CDT operation value
// or a context key.
#[aerospike_macro::test]
async fn vector_nested_in_a_list_bin_is_refused_by_the_server() {
    let Some(client) = vector_client().await else {
        return;
    };
    let namespace = common::namespace();
    let set_name = common::rand_str(10);
    let key = as_key!(namespace, &set_name, "list-nest");
    let write_policy = WritePolicy::default();

    common::delete_durably(&client, &write_policy, &key)
        .await
        .unwrap();

    let list = Value::List(vec![
        Value::Int(1),
        Value::Vector(Vector::float32(vec![0.5, -1.5, 2.0])),
        Value::String("tail".to_string()),
    ]);
    let result = client
        .put(&write_policy, &key, &[as_bin!("items", list)])
        .await;
    assert_refused_as_parameter_error(&client, &key, result, "a vector in a list bin").await;

    client.close().await.unwrap();
}

#[aerospike_macro::test]
async fn vector_nested_in_a_map_bin_is_refused_by_the_server() {
    let Some(client) = vector_client().await else {
        return;
    };
    let namespace = common::namespace();
    let set_name = common::rand_str(10);
    let key = as_key!(namespace, &set_name, "map-nest");
    let write_policy = WritePolicy::default();

    common::delete_durably(&client, &write_policy, &key)
        .await
        .unwrap();

    let mut map = HashMap::new();
    map.insert(
        Value::from("a"),
        Value::Vector(Vector::float64(vec![1.5, 2.5])),
    );
    let result = client
        .put(&write_policy, &key, &[as_bin!("by_key", Value::HashMap(map))])
        .await;
    assert_refused_as_parameter_error(&client, &key, result, "a vector in a map bin").await;

    client.close().await.unwrap();
}

#[aerospike_macro::test]
async fn batch_read_returns_records_with_vector_bins() {
    let Some(client) = vector_client().await else {
        return;
    };
    let namespace = common::namespace();
    let set_name = common::rand_str(10);
    let write_policy = WritePolicy::default();

    let key1 = as_key!(namespace, &set_name, "batch-1");
    let key2 = as_key!(namespace, &set_name, "batch-2");
    let v1 = Vector::float32(vec![1.0, 2.0, 3.0]);
    let v2 = Vector::int32(vec![10, 20]);

    common::delete_durably(&client, &write_policy, &key1)
        .await
        .unwrap();
    common::delete_durably(&client, &write_policy, &key2)
        .await
        .unwrap();
    client
        .put(&write_policy, &key1, &[as_bin!("embedding", v1.clone())])
        .await
        .unwrap();
    client
        .put(&write_policy, &key2, &[as_bin!("embedding", v2.clone())])
        .await
        .unwrap();

    let bpr = BatchReadPolicy::default();
    let mut batch = vec![
        BatchOperation::read(&bpr, key1.clone(), Bins::All),
        BatchOperation::read(&bpr, key2.clone(), Bins::All),
    ];
    client
        .batch(&BatchPolicy::default(), &mut batch)
        .await
        .unwrap();

    for (op, vector) in batch.iter().zip([v1, v2]) {
        assert_eq!(
            op.record().expect("a batch read row").bins.get("embedding"),
            Some(&Value::Vector(vector))
        );
    }

    client.close().await.unwrap();
}

#[aerospike_macro::test]
async fn filter_expression_referencing_a_vector_bin_matches_the_record() {
    let Some(client) = vector_client().await else {
        return;
    };
    let namespace = common::namespace();
    let set_name = common::rand_str(10);
    let key = as_key!(namespace, &set_name, "vector-filter");

    let v = Vector::float32(vec![0.5, -1.5, 2.0]);
    write_query_vector(&client, &key, &v).await;

    let mut read_policy = ReadPolicy::default();
    read_policy.base_policy.filter_expression = Some(bin_exists("embedding".to_string()));

    let record = client
        .get(&read_policy, &key, Bins::All)
        .await
        .expect("a filter over a vector bin must succeed");
    assert_eq!(record.bins.get("embedding"), Some(&Value::Vector(v)));

    client.close().await.unwrap();
}

#[aerospike_macro::test]
async fn euclidean_squared_distance_to_self_is_zero() {
    let Some(client) = vector_client().await else {
        return;
    };
    let namespace = common::namespace();
    let set_name = common::rand_str(10);
    let key = as_key!(namespace, &set_name, "v1");

    let v = Vector::float32(vec![0.1, 0.2, 0.3, 0.4]);
    write_query_vector(&client, &key, &v).await;

    let ops = vec![read_exp(
        "dist",
        euclidean_squared_distance(&v, vector_bin("embedding".to_string())),
        ExpReadFlags::DEFAULT,
    )];
    let rec = client
        .operate(&WritePolicy::default(), &key, &ops)
        .await
        .unwrap();

    assert!(
        (float_bin(&rec, "dist") - 0.0).abs() < 1e-6,
        "distance from a vector to itself should be 0"
    );

    client.close().await.unwrap();
}

#[aerospike_macro::test]
async fn dot_product_matches_sum_of_squares_for_self() {
    let Some(client) = vector_client().await else {
        return;
    };
    let namespace = common::namespace();
    let set_name = common::rand_str(10);
    let key = as_key!(namespace, &set_name, "v2");

    let elements = vec![1.0_f32, 2.0, 3.0];
    let expected: f64 = elements.iter().map(|x| (*x as f64) * (*x as f64)).sum();
    let v = Vector::float32(elements);
    write_query_vector(&client, &key, &v).await;

    let ops = vec![read_exp(
        "dist",
        dot_product(&v, vector_bin("embedding".to_string())),
        ExpReadFlags::DEFAULT,
    )];
    let rec = client
        .operate(&WritePolicy::default(), &key, &ops)
        .await
        .unwrap();

    assert!(
        (float_bin(&rec, "dist") - expected).abs() < 1e-3,
        "dot product of a vector with itself should equal the sum of its squares"
    );

    client.close().await.unwrap();
}

#[aerospike_macro::test]
async fn cosine_similarity_to_self_is_one() {
    let Some(client) = vector_client().await else {
        return;
    };
    let namespace = common::namespace();
    let set_name = common::rand_str(10);
    let key = as_key!(namespace, &set_name, "v3");

    let v = Vector::float32(vec![0.5, -1.5, 2.0]);
    write_query_vector(&client, &key, &v).await;

    let ops = vec![read_exp(
        "dist",
        cosine_similarity(&v, vector_bin("embedding".to_string())),
        ExpReadFlags::DEFAULT,
    )];
    let rec = client
        .operate(&WritePolicy::default(), &key, &ops)
        .await
        .unwrap();

    assert!(
        (float_bin(&rec, "dist") - 1.0).abs() < 1e-6,
        "cosine similarity of a vector with itself should be 1"
    );

    client.close().await.unwrap();
}

#[aerospike_macro::test]
async fn euclidean_squared_distance_is_sum_of_squared_differences() {
    let Some(client) = vector_client().await else {
        return;
    };
    let namespace = common::namespace();
    let set_name = common::rand_str(10);
    let key = as_key!(namespace, &set_name, "v4");
    let stored = Vector::float32(vec![0.0, 0.0]);
    let query = Vector::float32(vec![3.0, 4.0]);
    write_query_vector(&client, &key, &stored).await;

    let ops = vec![read_exp(
        "dist",
        euclidean_squared_distance(&query, vector_bin("embedding".to_string())),
        ExpReadFlags::DEFAULT,
    )];
    let rec = client
        .operate(&WritePolicy::default(), &key, &ops)
        .await
        .unwrap();

    assert!(
        (float_bin(&rec, "dist") - 25.0).abs() < 1e-6,
        "squared Euclidean distance between [0, 0] and [3, 4] should be 25"
    );

    client.close().await.unwrap();
}

#[aerospike_macro::test]
async fn vector_distance_is_unknown_for_incomparable_values() {
    let Some(client) = vector_client().await else {
        return;
    };
    let namespace = common::namespace();
    let set_name = common::rand_str(10);
    let query = Vector::float32(vec![1.0, 2.0]);
    let write_policy = WritePolicy::default();

    for (name, value) in [
        ("scalar", Value::Int(1)),
        ("wrong-type", Value::Vector(Vector::int32(vec![1, 2]))),
        (
            "wrong-dims",
            Value::Vector(Vector::float32(vec![1.0, 2.0, 3.0])),
        ),
    ] {
        let key = as_key!(namespace, &set_name, name);
        common::delete_durably(&client, &write_policy, &key)
            .await
            .unwrap();
        client
            .put(&write_policy, &key, &[as_bin!("embedding", value)])
            .await
            .unwrap();

        let rec = client
            .operate(
                &write_policy,
                &key,
                &[read_exp(
                    "dist",
                    euclidean_squared_distance(&query, vector_bin("embedding".into())),
                    ExpReadFlags::EVAL_NO_FAIL,
                )],
            )
            .await
            .unwrap();
        assert!(
            matches!(rec.bins.get("dist"), None | Some(Value::Nil)),
            "{name}: incomparable vectors must produce an unknown expression result, got {:?}",
            rec.bins.get("dist")
        );
    }

    client.close().await.unwrap();
}

#[aerospike_macro::test]
async fn vector_distance_projection_supports_top_k_nearest_query() {
    let _jobs = common::top_k_jobs().await;
    let Some(client) = vector_client().await else {
        return;
    };
    let namespace = common::namespace();
    let set_name = common::rand_str(10);
    let write_policy = WritePolicy::default();

    for id in 0..6_i64 {
        let key = as_key!(namespace, &set_name, id);
        client
            .put(
                &write_policy,
                &key,
                &[
                    as_bin!("id", id),
                    as_bin!("embedding", Vector::float32(vec![id as f32, 0.0])),
                ],
            )
            .await
            .unwrap();
    }

    let query = Vector::float32(vec![0.0, 0.0]);
    let mut statement = Statement::new(namespace, &set_name, Bins::All);
    statement.set_operations(vec![
        aerospike::operations::get_bin("id"),
        read_exp(
            "dist",
            euclidean_squared_distance(&query, vector_bin("embedding".into())),
            ExpReadFlags::DEFAULT,
        ),
    ]);
    statement.set_order_by("dist", OrderByType::Double, Order::Asc);
    statement.set_top_k(3);

    let recordset = client
        .query(&QueryPolicy::default(), PartitionFilter::all(), statement)
        .await
        .unwrap();
    let results = recordset
        .into_stream()
        .map(|result| {
            let record = result.expect("Top-K query record");
            (
                record.bins["id"].clone().try_into().unwrap(),
                float_bin(&record, "dist"),
            )
        })
        .collect::<Vec<(i64, f64)>>()
        .await;

    assert_eq!(results, vec![(0, 0.0), (1, 1.0), (2, 4.0)]);
    client.close().await.unwrap();
}

// The server-planned path (`query_explain` + `query_with_plan`) refuses the
// same Top-K misuse `query` refuses, before anything is sent, and ranks a
// valid Top-K statement the same way.
#[aerospike_macro::test]
async fn top_k_checks_apply_to_a_query_with_a_server_plan() {
    let _jobs = common::top_k_jobs().await;
    let Some(client) = vector_client().await else {
        return;
    };
    if !client
        .nodes()
        .iter()
        .all(|node| node.version().supports_query_selection())
    {
        client.close().await.unwrap();
        return;
    }
    let namespace = common::namespace();
    let set_name = common::rand_str(10);
    let write_policy = WritePolicy::default();

    for id in 0..6_i64 {
        let key = as_key!(namespace, &set_name, id);
        client
            .put(
                &write_policy,
                &key,
                &[
                    as_bin!("id", id),
                    as_bin!("embedding", Vector::float32(vec![id as f32, 0.0])),
                ],
            )
            .await
            .unwrap();
    }

    let query = Vector::float32(vec![0.0, 0.0]);
    let ranked = || {
        let mut statement = Statement::new(namespace, &set_name, Bins::All);
        statement.set_operations(vec![
            aerospike::operations::get_bin("id"),
            read_exp(
                "dist",
                euclidean_squared_distance(&query, vector_bin("embedding".into())),
                ExpReadFlags::DEFAULT,
            ),
        ]);
        statement.set_order_by("dist", OrderByType::Double, Order::Asc);
        statement.set_top_k(3);
        statement
    };
    let plan = || async {
        client
            .query_explain(&QueryPolicy::default(), namespace, Some(&set_name), "$.id >= 0", None, None)
            .await
            .expect("explain")
    };

    let max_records = QueryPolicy {
        max_records: 2,
        ..QueryPolicy::default()
    };
    let err = client
        .query_with_plan(&max_records, PartitionFilter::all(), ranked(), plan().await)
        .await
        .expect_err("Top-K with max_records must be refused on the planned path");
    assert!(err.to_string().contains("max_records"), "{err}");

    let no_bins = QueryPolicy {
        include_bin_data: false,
        ..QueryPolicy::default()
    };
    let err = client
        .query_with_plan(&no_bins, PartitionFilter::all(), ranked(), plan().await)
        .await
        .expect_err("Top-K without bin data must be refused on the planned path");
    assert!(err.to_string().contains("include_bin_data=false"), "{err}");

    let resumed = PartitionFilter::by_key(&as_key!(namespace, &set_name, 0_i64));
    let err = client
        .query_with_plan(&QueryPolicy::default(), resumed, ranked(), plan().await)
        .await
        .expect_err("Top-K with a resumed filter must be refused on the planned path");
    assert!(err.to_string().contains("can't resume a partition filter"), "{err}");

    let recordset = client
        .query_with_plan(&QueryPolicy::default(), PartitionFilter::all(), ranked(), plan().await)
        .await
        .unwrap();
    let results = recordset
        .into_stream()
        .map(|result| {
            let record = result.expect("planned Top-K query record");
            (
                record.bins["id"].clone().try_into().unwrap(),
                float_bin(&record, "dist"),
            )
        })
        .collect::<Vec<(i64, f64)>>()
        .await;
    assert_eq!(results, vec![(0, 0.0), (1, 1.0), (2, 4.0)]);
    client.close().await.unwrap();
}

// A vector reaches the wire nested inside a CDT operation too. The client's
// cluster check lets it through on a supporting cluster, and the server then
// refuses it the way it refuses any vector element.
#[aerospike_macro::test]
async fn vector_written_through_a_cdt_list_operation_is_refused_by_the_server() {
    let Some(client) = vector_client().await else {
        return;
    };
    let namespace = common::namespace();
    let set_name = common::rand_str(10);
    let key = as_key!(namespace, &set_name, "cdt-list-vector");
    let write_policy = WritePolicy::default();

    common::delete_durably(&client, &write_policy, &key)
        .await
        .unwrap();

    let list_policy = aerospike::operations::lists::ListPolicy::default();
    let result = client
        .operate(
            &write_policy,
            &key,
            &[aerospike::operations::lists::append(
                &list_policy,
                "items",
                Value::Vector(Vector::float32(vec![1.0, 2.0, 3.0])),
            )],
        )
        .await
        .map(|_| ());
    assert_refused_as_parameter_error(&client, &key, result, "a vector appended to a list")
        .await;

    client.close().await.unwrap();
}
