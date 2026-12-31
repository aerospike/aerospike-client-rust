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

use crate::src::count_results;

use aerospike::expressions::lists::*;
use aerospike::expressions::*;
use aerospike::operations::cdt_context::{ctx_list_index_create, ctx_map_key};
use aerospike::operations::exp::{read_exp, write_exp, ExpReadFlags, ExpWriteFlags};
use aerospike::operations::lists::{ListOrderType, ListPolicy, ListReturnType};
use aerospike::query::PartitionFilter;
use aerospike::*;
use std::sync::Arc;

const EXPECTED: usize = 100;

async fn create_test_set(client: &Client, no_records: usize) -> String {
    let namespace = common::namespace();
    let set_name = common::rand_str(10);

    let wpolicy = WritePolicy::default();
    for i in 0..no_records as i64 {
        let key = as_key!(namespace, &set_name, i);
        let ibin = as_bin!("bin", as_list!(1, 2, 3, i));
        let bins = vec![ibin];
        common::delete_durably(client, &wpolicy, &key)
            .await
            .unwrap();
        client.put(&wpolicy, &key, &bins).await.unwrap();
    }

    set_name
}

#[aerospike_macro::test]
async fn expression_list() {
    let client = common::client().await;

    let set_name = create_test_set(&client, EXPECTED).await;

    // EQ
    let rs = test_filter(
        &client,
        eq(
            size(
                append(
                    ListPolicy::default(),
                    int_val(999),
                    list_bin("bin".to_string()),
                    &[],
                ),
                &[],
            ),
            int_val(5),
        ),
        &set_name,
    )
    .await;
    let count = count_results(rs).await;
    assert_eq!(count, 100, "SIZE AND APPEND Test Failed");

    let rs = test_filter(
        &client,
        eq(
            size(
                append_items(
                    ListPolicy::default(),
                    list_val(vec![Value::from(555), Value::from("asd")]),
                    list_bin("bin".to_string()),
                    &[],
                ),
                &[],
            ),
            int_val(6),
        ),
        &set_name,
    )
    .await;
    let count = count_results(rs).await;
    assert_eq!(count, 100, "SIZE AND APPEND ITEMS Test Failed");

    let rs = test_filter(
        &client,
        eq(
            size(clear(list_bin("bin".to_string()), &[]), &[]),
            int_val(0),
        ),
        &set_name,
    )
    .await;
    let count = count_results(rs).await;
    assert_eq!(count, 100, "CLEAR Test Failed");

    let rs = test_filter(
        &client,
        eq(
            get_by_value(
                ListReturnType::COUNT,
                int_val(234),
                insert(
                    ListPolicy::default(),
                    int_val(1),
                    int_val(234),
                    list_bin("bin".to_string()),
                    &[],
                ),
                &[],
            ),
            int_val(1),
        ),
        &set_name,
    )
    .await;
    let count = count_results(rs).await;
    assert_eq!(count, 100, "GET BY VALUE AND INSERT Test Failed");

    let rs = test_filter(
        &client,
        eq(
            get_by_value_list(
                ListReturnType::COUNT,
                list_val(vec![Value::from(51), Value::from(52)]),
                list_bin("bin".to_string()),
                &[],
            ),
            int_val(1),
        ),
        &set_name,
    )
    .await;
    let count = count_results(rs).await;
    assert_eq!(count, 2, "GET BY VALUE LIST Test Failed");

    let rs = test_filter(
        &client,
        eq(
            size(
                insert_items(
                    ListPolicy::default(),
                    int_val(4),
                    list_val(vec![Value::from(222), Value::from(223)]),
                    list_bin("bin".to_string()),
                    &[],
                ),
                &[],
            ),
            int_val(6),
        ),
        &set_name,
    )
    .await;
    let count = count_results(rs).await;
    assert_eq!(count, 100, "INSERT LIST Test Failed");

    let rs = test_filter(
        &client,
        eq(
            get_by_index(
                ListReturnType::VALUES,
                ExpType::Int,
                int_val(3),
                increment(
                    ListPolicy::default(),
                    int_val(3),
                    int_val(100),
                    list_bin("bin".to_string()),
                    &[],
                ),
                &[],
            ),
            int_val(102),
        ),
        &set_name,
    )
    .await;
    let count = count_results(rs).await;
    assert_eq!(count, 1, "GET BY INDEX AND INCREMENT Test Failed");

    let rs = test_filter(
        &client,
        eq(
            get_by_index(
                ListReturnType::VALUES,
                ExpType::Int,
                int_val(3),
                set(
                    ListPolicy::default(),
                    int_val(3),
                    int_val(100),
                    list_bin("bin".to_string()),
                    &[],
                ),
                &[],
            ),
            int_val(100),
        ),
        &set_name,
    )
    .await;
    let count = count_results(rs).await;
    assert_eq!(count, 100, "GET BY INDEX AND SET Test Failed");

    let rs = test_filter(
        &client,
        eq(
            get_by_index_range_count(
                ListReturnType::VALUES,
                int_val(2),
                int_val(2),
                list_bin("bin".to_string()),
                &[],
            ),
            list_val(vec![Value::from(3), Value::from(15)]),
        ),
        &set_name,
    )
    .await;
    let count = count_results(rs).await;
    assert_eq!(count, 1, "GET BY INDEX RANGE COUNT Test Failed");

    let rs = test_filter(
        &client,
        eq(
            get_by_index_range(
                ListReturnType::VALUES,
                int_val(2),
                list_bin("bin".to_string()),
                &[],
            ),
            list_val(vec![Value::from(3), Value::from(15)]),
        ),
        &set_name,
    )
    .await;
    let count = count_results(rs).await;
    assert_eq!(count, 1, "GET BY INDEX RANGE Test Failed");

    let rs = test_filter(
        &client,
        eq(
            get_by_rank(
                ListReturnType::VALUES,
                ExpType::Int,
                int_val(3),
                list_bin("bin".to_string()),
                &[],
            ),
            int_val(25),
        ),
        &set_name,
    )
    .await;
    let count = count_results(rs).await;
    assert_eq!(count, 1, "GET BY RANK Test Failed");

    let rs = test_filter(
        &client,
        eq(
            get_by_rank_range(
                ListReturnType::VALUES,
                int_val(2),
                list_bin("bin".to_string()),
                &[],
            ),
            list_val(vec![Value::from(3), Value::from(25)]),
        ),
        &set_name,
    )
    .await;
    let count = count_results(rs).await;
    assert_eq!(count, 1, "GET BY RANK RANGE Test Failed");

    let rs = test_filter(
        &client,
        eq(
            get_by_rank_range_count(
                ListReturnType::VALUES,
                int_val(2),
                int_val(2),
                list_bin("bin".to_string()),
                &[],
            ),
            list_val(vec![Value::from(3), Value::from(3)]),
        ),
        &set_name,
    )
    .await;
    let count = count_results(rs).await;
    assert_eq!(count, 1, "GET BY RANK RANGE COUNT Test Failed");

    let rs = test_filter(
        &client,
        eq(
            get_by_value_range(
                ListReturnType::VALUES,
                Some(int_val(1)),
                Some(int_val(3)),
                list_bin("bin".to_string()),
                &[],
            ),
            list_val(vec![Value::from(1), Value::from(2)]),
        ),
        &set_name,
    )
    .await;
    let count = count_results(rs).await;
    assert_eq!(count, 98, "GET BY VALUE RANGE Test Failed");

    let rs = test_filter(
        &client,
        eq(
            get_by_value_relative_rank_range(
                ListReturnType::COUNT,
                int_val(2),
                int_val(0),
                list_bin("bin".to_string()),
                &[],
            ),
            int_val(3),
        ),
        &set_name,
    )
    .await;
    let count = count_results(rs).await;
    assert_eq!(count, 98, "GET BY VAL REL RANK RANGE Test Failed");

    let rs = test_filter(
        &client,
        eq(
            get_by_value_relative_rank_range_count(
                ListReturnType::VALUES,
                int_val(2),
                int_val(1),
                int_val(1),
                list_bin("bin".to_string()),
                &[],
            ),
            list_val(vec![Value::from(3)]),
        ),
        &set_name,
    )
    .await;
    let count = count_results(rs).await;
    assert_eq!(count, 99, "GET BY VAL REL RANK RANGE COUNT Test Failed");

    let rs = test_filter(
        &client,
        eq(
            size(
                remove_by_value(
                    ListReturnType::NONE,
                    int_val(3),
                    list_bin("bin".to_string()),
                    &[],
                ),
                &[],
            ),
            int_val(3),
        ),
        &set_name,
    )
    .await;
    let count = count_results(rs).await;
    assert_eq!(count, 99, "REMOVE BY VALUE Test Failed");

    let rs = test_filter(
        &client,
        eq(
            size(
                remove_by_value_list(
                    ListReturnType::NONE,
                    list_val(vec![Value::from(1), Value::from(2)]),
                    list_bin("bin".to_string()),
                    &[],
                ),
                &[],
            ),
            int_val(2),
        ),
        &set_name,
    )
    .await;
    let count = count_results(rs).await;
    assert_eq!(count, 98, "REMOVE BY VALUE LIST Test Failed");

    let rs = test_filter(
        &client,
        eq(
            size(
                remove_by_value_range(
                    ListReturnType::NONE,
                    Some(int_val(1)),
                    Some(int_val(3)),
                    list_bin("bin".to_string()),
                    &[],
                ),
                &[],
            ),
            int_val(2),
        ),
        &set_name,
    )
    .await;
    let count = count_results(rs).await;
    assert_eq!(count, 98, "REMOVE BY VALUE RANGE Test Failed");

    let rs = test_filter(
        &client,
        eq(
            size(
                remove_by_value_relative_rank_range(
                    ListReturnType::NONE,
                    int_val(3),
                    int_val(1),
                    list_bin("bin".to_string()),
                    &[],
                ),
                &[],
            ),
            int_val(3),
        ),
        &set_name,
    )
    .await;
    let count = count_results(rs).await;
    assert_eq!(count, 97, "REMOVE BY VALUE REL RANK RANGE Test Failed");

    let rs = test_filter(
        &client,
        eq(
            size(
                remove_by_value_relative_rank_range_count(
                    ListReturnType::NONE,
                    int_val(2),
                    int_val(1),
                    int_val(1),
                    list_bin("bin".to_string()),
                    &[],
                ),
                &[],
            ),
            int_val(3),
        ),
        &set_name,
    )
    .await;
    let count = count_results(rs).await;
    assert_eq!(
        count, 100,
        "REMOVE BY VALUE REL RANK RANGE LIST Test Failed"
    );

    let rs = test_filter(
        &client,
        eq(
            size(
                remove_by_index(
                    ListReturnType::NONE,
                    int_val(0),
                    list_bin("bin".to_string()),
                    &[],
                ),
                &[],
            ),
            int_val(3),
        ),
        &set_name,
    )
    .await;
    let count = count_results(rs).await;
    assert_eq!(count, 100, "REMOVE BY INDEX Test Failed");

    let rs = test_filter(
        &client,
        eq(
            size(
                remove_by_index_range(
                    ListReturnType::NONE,
                    int_val(2),
                    list_bin("bin".to_string()),
                    &[],
                ),
                &[],
            ),
            int_val(2),
        ),
        &set_name,
    )
    .await;
    let count = count_results(rs).await;
    assert_eq!(count, 100, "REMOVE BY INDEX RANGE Test Failed");

    let rs = test_filter(
        &client,
        eq(
            size(
                remove_by_index_range_count(
                    ListReturnType::NONE,
                    int_val(2),
                    int_val(1),
                    list_bin("bin".to_string()),
                    &[],
                ),
                &[],
            ),
            int_val(3),
        ),
        &set_name,
    )
    .await;
    let count = count_results(rs).await;
    assert_eq!(count, 100, "REMOVE BY INDEX RANGE COUNT Test Failed");

    let rs = test_filter(
        &client,
        eq(
            size(
                remove_by_index_range_count(
                    ListReturnType::NONE,
                    int_val(2),
                    int_val(1),
                    list_bin("bin".to_string()),
                    &[],
                ),
                &[],
            ),
            int_val(3),
        ),
        &set_name,
    )
    .await;
    let count = count_results(rs).await;
    assert_eq!(count, 100, "REMOVE BY INDEX RANGE COUNT Test Failed");

    let rs = test_filter(
        &client,
        eq(
            size(
                remove_by_rank(
                    ListReturnType::NONE,
                    int_val(2),
                    list_bin("bin".to_string()),
                    &[],
                ),
                &[],
            ),
            int_val(3),
        ),
        &set_name,
    )
    .await;
    let count = count_results(rs).await;
    assert_eq!(count, 100, "REMOVE BY RANK Test Failed");

    let rs = test_filter(
        &client,
        eq(
            size(
                remove_by_rank_range(
                    ListReturnType::NONE,
                    int_val(2),
                    list_bin("bin".to_string()),
                    &[],
                ),
                &[],
            ),
            int_val(2),
        ),
        &set_name,
    )
    .await;
    let count = count_results(rs).await;
    assert_eq!(count, 100, "REMOVE BY RANK RANGE Test Failed");

    let rs = test_filter(
        &client,
        eq(
            size(
                remove_by_rank_range_count(
                    ListReturnType::NONE,
                    int_val(2),
                    int_val(1),
                    list_bin("bin".to_string()),
                    &[],
                ),
                &[],
            ),
            int_val(3),
        ),
        &set_name,
    )
    .await;
    let count = count_results(rs).await;
    assert_eq!(count, 100, "REMOVE BY RANK RANGE COUNT Test Failed");

    client.close().await.unwrap();
}

async fn test_filter(client: &Client, filter: Expression, set_name: &str) -> Arc<Recordset> {
    let namespace = common::namespace();

    let mut qpolicy = QueryPolicy::default();
    qpolicy.base_policy.filter_expression = Some(filter);

    let statement = Statement::new(namespace, set_name, Bins::All);
    let pf = PartitionFilter::all();
    client.query(&qpolicy, pf, statement).await.unwrap()
}

// ============================================================
// string_list_join as an expression — CDT list read op 28
// ============================================================

/// Same gate as the operation form: it arrived with the string operations.
async fn server_supports_list_join(client: &Client) -> bool {
    let supported = match client.random_node() {
        Ok(node) => node.version().supports_string_operations(),
        Err(_) => false,
    };

    if !supported {
        eprintln!("Skipping: server does not support string_list_join (requires >= 8.2.0)");
    }

    supported
}

/// Evaluate an expression against one record and hand back what it produced.
async fn eval(client: &Client, key: &Key, exp: Expression) -> Value {
    let ops = vec![read_exp("v", exp, ExpReadFlags::DEFAULT)];
    let rec = client
        .operate(&WritePolicy::default(), key, &ops)
        .await
        .unwrap();

    rec.bins.get("v").unwrap().clone()
}

#[aerospike_macro::test]
async fn expression_list_join() {
    let client = common::client().await;
    if !server_supports_list_join(&client).await {
        return;
    }

    let namespace = common::namespace();
    let set_name = common::rand_str(10);
    let wpolicy = WritePolicy::default();
    let key = as_key!(namespace, &set_name, "join");
    common::delete_durably(&client, &wpolicy, &key)
        .await
        .unwrap();
    client
        .put(
            &wpolicy,
            &key,
            &[as_bin!("sbin", as_list!("one", "two", "three"))],
        )
        .await
        .unwrap();

    assert_eq!(
        eval(
            &client,
            &key,
            join_by_separator(
                string_val("|".to_string()),
                list_bin("sbin".to_string()),
                &[],
            ),
        )
        .await,
        as_val!("one|two|three"),
        "JOIN BY SEPARATOR Test Failed"
    );

    assert_eq!(
        eval(&client, &key, join(list_bin("sbin".to_string()), &[])).await,
        as_val!("onetwothree"),
        "JOIN Test Failed"
    );

    // A list nested in a map, reached through a context.
    let map = as_map!("k" => as_list!("a", "b"));
    client
        .put(&wpolicy, &key, &[as_bin!("mbin", map)])
        .await
        .unwrap();

    assert_eq!(
        eval(
            &client,
            &key,
            join_by_separator(
                string_val("-".to_string()),
                map_bin("mbin".to_string()),
                &[ctx_map_key(as_val!("k"))],
            ),
        )
        .await,
        as_val!("a-b"),
        "JOIN UNDER CTX Test Failed"
    );

    client.close().await.unwrap();
}

/// The join is usable where any read expression is: as a query filter.
#[aerospike_macro::test]
async fn expression_list_join_as_a_filter() {
    let client = common::client().await;
    if !server_supports_list_join(&client).await {
        return;
    }

    let namespace = common::namespace();
    let set_name = common::rand_str(10);
    let wpolicy = WritePolicy::default();

    for (i, items) in [as_list!("one", "two", "three"), as_list!("four", "five")]
        .into_iter()
        .enumerate()
    {
        let key = as_key!(namespace, &set_name, i as i64);
        common::delete_durably(&client, &wpolicy, &key)
            .await
            .unwrap();
        client
            .put(&wpolicy, &key, &[as_bin!("sbin", items)])
            .await
            .unwrap();
    }

    let rs = test_filter(
        &client,
        eq(
            join_by_separator(
                string_val(",".to_string()),
                list_bin("sbin".to_string()),
                &[],
            ),
            string_val("one,two,three".to_string()),
        ),
        &set_name,
    )
    .await;
    assert_eq!(count_results(rs).await, 1, "JOIN AS FILTER Test Failed");

    client.close().await.unwrap();
}

/// A create context inside an expression creates the list that is missing, as it does in an
/// operation, and pads up to its index when asked to.
#[aerospike_macro::test]
async fn expression_list_append_creates_missing_list() {
    let client = common::client().await;
    let namespace = common::namespace();
    let set_name = common::rand_str(10);
    let wpolicy = WritePolicy::default();
    let key = as_key!(namespace, &set_name, "create");

    for (index, pad, expected) in [
        (0, false, as_list!(as_list!(7))),
        (2, true, as_list!(Value::Nil, Value::Nil, as_list!(7))),
    ] {
        common::delete_durably(&client, &wpolicy, &key)
            .await
            .unwrap();
        client
            .put(&wpolicy, &key, &[as_bin!("l", Value::List(vec![]))])
            .await
            .unwrap();

        let exp = append(
            ListPolicy::default(),
            int_val(7),
            list_bin("l"),
            &[ctx_list_index_create(index, ListOrderType::Unordered, pad)],
        );
        client
            .operate(
                &wpolicy,
                &key,
                &[write_exp("l", exp, ExpWriteFlags::DEFAULT)],
            )
            .await
            .unwrap();

        let rec = client
            .get(&ReadPolicy::default(), &key, Bins::All)
            .await
            .unwrap();
        assert_eq!(rec.bins["l"], expected, "index {index}, pad {pad}");
    }

    client.close().await.unwrap();
}
