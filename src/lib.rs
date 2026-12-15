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

//! The Aerospike client for Rust.
//!
//! This crate is a thin facade. It re-exports one of two client
//! implementations, which a feature selects. Application code therefore
//! names one dependency and one set of types.
//!
//! | feature | client | methods |
//! |---|---|---|
//! | `async` (default) | `aerospike-core` | `async fn`, awaited on your runtime |
//! | `sync` | `aerospike-sync` | blocking, on a runtime the client owns |
//!
//! The two features are mutually exclusive. A build with both, or with
//! neither, is a compile error. A runtime feature is also required:
//! `rt-tokio` (which `tls` needs) or `rt-async-std`.
//!
//! ```no_run
//! use aerospike::{as_bin, as_key, Bins, Client, ClientPolicy, ReadPolicy, WritePolicy};
//!
//! # async fn example() -> aerospike::Result<()> {
//! let client = Client::new(&ClientPolicy::default(), &"127.0.0.1:3000".to_string()).await?;
//! let key = as_key!("test", "demo", "key");
//!
//! client.put(&WritePolicy::default(), &key, &[as_bin!("n", 1)]).await?;
//! let record = client.get(&ReadPolicy::default(), &key, Bins::All).await?;
//! println!("{:?}", record.bins);
//! # Ok(())
//! # }
//! ```
//!
//! Start at [`Client`] for the commands and at [`ClientPolicy`] for the
//! cluster and connection settings. The `operations` and `expressions`
//! modules build the work that the server does on a record.
#![warn(missing_docs)]

#[cfg(all(not(feature = "async"), not(feature = "sync")))]
compile_error!("Please select a client version: [async, sync]");

#[cfg(all(feature = "async", feature = "sync"))]
compile_error!("Please select only one client version");

#[cfg(all(feature = "async", not(feature = "sync")))]
pub use aerospike_core::*;

#[cfg(all(not(feature = "async"), feature = "sync"))]
pub use aerospike_sync::*;
