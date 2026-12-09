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

use aerospike::{as_bin, as_key, as_val};

use aerospike::operations;
use aerospike::{BatchPolicy, BatchRecord, Bins, Client, ClientPolicy, UdfLang};
use aerospike_core::{
    AdminPolicy, BatchDeletePolicy, BatchOperation, BatchReadPolicy, BatchUdfPolicy,
    BatchWritePolicy, Task,
};
use rand::distr::Alphanumeric;
use rand::RngExt;
use std::env;
use std::sync::Arc;

#[tokio::main]
async fn main() {
    run().await;
}

/// Example body. Standalone via `cargo run --example`, and also driven by
/// the integration test suite (`tests/src/examples.rs`) so the examples
/// stay working and compiling as the API evolves.
pub async fn run() {
    let mut cpolicy = ClientPolicy::default();
    cpolicy.use_services_alternate = std::env::var("AEROSPIKE_USE_SERVICES_ALTERNATE")
        .map(|v| v.eq_ignore_ascii_case("true") || v == "1")
        .unwrap_or(false);
    if let Ok(user) = std::env::var("AEROSPIKE_USER") {
        let password = std::env::var("AEROSPIKE_PASSWORD").unwrap_or_default();
        cpolicy.set_auth_mode(aerospike::AuthMode::Internal(user, password));
    }
    let hosts = env::var("AEROSPIKE_HOSTS").unwrap_or(String::from("127.0.0.1:3000"));
    let client = Client::new(&cpolicy, &hosts)
        .await
        .expect("Failed to connect to cluster");

    println!("Connected to Aerospike!");

    let namespace = "test";
    let set_name = generate_random_set_name();

    println!("Using set: {}", set_name);

    // Register UDF
    let udf_body = r#"
function echo(rec, val)
    return val
end
"#;

    println!("Registering UDF...");
    let apolicy = AdminPolicy::default();
    let task = client
        .register_udf(&apolicy, udf_body.as_bytes(), "test_udf.lua", UdfLang::Lua)
        .await
        .unwrap();
    task.wait_till_complete(None).await.unwrap();
    println!("UDF registered successfully!");

    // Reads take the default parent policy; batches that write take the
    // write default, which does not retry.
    let bpolicy = BatchPolicy::default();
    let bpolicy_w = BatchPolicy::write_default();

    let bin1 = as_bin!("a", "a value");
    let bin2 = as_bin!("b", "another value");
    let bin3 = as_bin!("c", 42);

    let key1 = as_key!(namespace, &set_name, 1);
    let key2 = as_key!(namespace, &set_name, 2);
    let key3 = as_key!(namespace, &set_name, 3);
    let key4 = as_key!(namespace, &set_name, -1); // key does not exist

    let selected = Bins::from(["a"]);
    let all = Bins::All;
    let none = Bins::None;

    let wops = vec![
        operations::put(&bin1),
        operations::put(&bin2),
        operations::put(&bin3),
    ];

    let rops = vec![
        operations::get_bin(&bin1.name),
        operations::get_bin(&bin2.name),
        operations::get_header(),
    ];

    let bpr = BatchReadPolicy::default();
    let bpw = BatchWritePolicy::default();
    let bpd = BatchDeletePolicy::default();
    let bpu = BatchUdfPolicy::default();

    // WRITE Operations: the same operations at every key. Build the list
    // once as an `Arc<[Operation]>` and share it; each row then holds a
    // pointer, not a copy, and the request repeats the list on the wire.
    println!("\n--- Batch WRITE operations ---");
    let wops: Arc<[_]> = wops.into();
    let mut batch = vec![
        BatchOperation::write(&bpw, key1.clone(), Arc::clone(&wops)),
        BatchOperation::write(&bpw, key2.clone(), Arc::clone(&wops)),
        BatchOperation::write(&bpw, key3.clone(), Arc::clone(&wops)),
    ];
    client.batch(&bpolicy_w, &mut batch).await.unwrap();
    let results: Vec<&BatchRecord> = batch.iter().map(BatchOperation::batch_record).collect();
    println!("Write results:");
    dbg!(&results);

    // READ Operations
    println!("\n--- Batch READ operations ---");
    let mut batch = vec![
        BatchOperation::read(&bpr, key1.clone(), selected),
        BatchOperation::read(&bpr, key2.clone(), all),
        BatchOperation::read(&bpr, key3.clone(), none.clone()),
        BatchOperation::read_ops(&bpr, key3.clone(), rops),
        BatchOperation::read(&bpr, key4.clone(), none.clone()),
    ];
    client.batch(&bpolicy, &mut batch).await.unwrap();
    let results: Vec<&BatchRecord> = batch.iter().map(BatchOperation::batch_record).collect();
    println!("Read results:");
    dbg!(&results);

    // UDF Operations
    println!("\n--- Batch UDF operations ---");
    let args1 = vec![as_val!(1)];
    let args2 = vec![as_val!(2)];
    let args3 = vec![as_val!(3)];
    let args4 = vec![as_val!(4)];
    let mut batch = vec![
        BatchOperation::udf(&bpu, key1.clone(), "test_udf", "echo", args1),
        BatchOperation::udf(&bpu, key2.clone(), "test_udf", "echo", args2),
        BatchOperation::udf(&bpu, key3.clone(), "test_udf", "echo", args3),
        BatchOperation::udf(&bpu, key4.clone(), "test_udf", "echo", args4),
    ];
    client.batch(&bpolicy_w, &mut batch).await.unwrap();
    let results: Vec<&BatchRecord> = batch.iter().map(BatchOperation::batch_record).collect();
    println!("UDF results:");
    dbg!(&results);

    // DELETE Operations
    println!("\n--- Batch DELETE operations ---");
    let mut batch = vec![
        BatchOperation::delete(&bpd, key1.clone()),
        BatchOperation::delete(&bpd, key2.clone()),
        BatchOperation::delete(&bpd, key3.clone()),
        BatchOperation::delete(&bpd, key4.clone()),
    ];
    client.batch(&bpolicy_w, &mut batch).await.unwrap();
    let results: Vec<&BatchRecord> = batch.iter().map(BatchOperation::batch_record).collect();
    println!("Delete results:");
    dbg!(&results);

    println!("\n✓ All batch operations completed!");
    client.close().await.unwrap();
}

fn generate_random_set_name() -> String {
    rand::rng()
        .sample_iter(&Alphanumeric)
        .take(10)
        .map(char::from)
        .collect()
}
