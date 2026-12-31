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

use std::sync::Arc;

use futures::stream::StreamExt;

use aerospike_core::Recordset;

mod admin;
mod backoff;
mod batch;
mod batch_in_doubt;
mod batch_random;
mod cdt_bitwise;
mod cdt_list;
mod cdt_map;
mod cluster;
mod compression;
mod connection_seed;
// The fake nodes these tests drive are tokio listeners and tasks.
#[cfg(feature = "rt-tokio")]
mod discovery;
#[cfg(feature = "dynamic-config")]
mod dynamic_config;
mod examples;
mod exp;
mod exp_bitwise;
mod exp_hll;
mod exp_list;
mod exp_map;
mod exp_op;
mod exp_string;
mod hll;
mod index;
mod kv;
mod metrics;
mod path_expressions;
mod perf_e2e;
mod query;
#[cfg(feature = "lua")]
mod query_aggregate;
mod query_selection;
mod scan;
#[cfg(feature = "serialization")]
mod serialization;
mod server_error;
mod string;
mod task;
// The fake nodes these tests drive are tokio listeners and tasks.
#[cfg(feature = "rt-tokio")]
mod fake_node;
#[cfg(feature = "rt-tokio")]
mod retry_steps;
#[cfg(feature = "rt-tokio")]
mod error_steps;
#[cfg(feature = "rt-tokio")]
mod login_test;
#[cfg(feature = "rt-tokio")]
mod version_steps;
#[cfg(feature = "rt-tokio")]
mod txn_steps;
#[cfg(feature = "rt-tokio")]
mod query_steps;
#[cfg(feature = "rt-tokio")]
mod top_k_steps;
#[cfg(feature = "rt-tokio")]
mod batch_steps;
#[cfg(feature = "rt-tokio")]
mod drop_steps;
// The fake nodes these tests drive are tokio listeners and tasks.
#[cfg(feature = "rt-tokio")]
mod tend_steps;
mod truncate;
mod txn;
mod udf;
mod vector;
mod value_order;

pub(crate) async fn count_results(rs: Arc<Recordset>) -> usize {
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

    count
}
