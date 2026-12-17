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

//! A blocking Aerospike client.
//!
//! This crate has the same API as [`aerospike_core`], without the `async`.
//! Every method runs the asynchronous client to completion, so the caller
//! needs no runtime and no `.await`.
//!
//! The `rt-tokio` or `rt-async-std` feature selects the runtime that the
//! crate uses.
//!
//! - With Tokio, this crate owns a dedicated runtime. Call it from a plain
//!   thread or from inside a Tokio runtime of the caller. Do not call it
//!   from a `LocalSet` on a multi-thread runtime: Tokio cannot block that
//!   thread in place, and the call panics. Make the call from
//!   `tokio::task::spawn_blocking` there.
//! - With async-std, the crate blocks on the global executor of async-std.
//!   Do not call it from inside an async-std task.
//!
//! TLS requires `rt-tokio`.
//!
//! ```no_run
//! use aerospike_sync::{as_bin, as_key, Bins, Client, ClientPolicy, ReadPolicy, WritePolicy};
//!
//! # fn main() -> aerospike_sync::Result<()> {
//! let client = Client::new(&ClientPolicy::default(), &"127.0.0.1:3000".to_string())?;
//! let key = as_key!("test", "demo", "key");
//!
//! client.put(&WritePolicy::default(), &key, &[as_bin!("n", 1)])?;
//! let record = client.get(&ReadPolicy::default(), &key, Bins::All)?;
//! println!("{:?}", record.bins);
//! # Ok(())
//! # }
//! ```
//!
//! This crate defines [`Client`], [`Task`] and [`QueryHandle`]. It
//! re-exports everything else (policies, values, operations, expressions,
//! errors) from [`aerospike_core`] unchanged. The two clients therefore share
//! one set of types and one set of docs.
//!
//! Select this client with the `sync` feature of the `aerospike` facade
//! crate. The `async` and `sync` features are mutually exclusive there.
#![warn(missing_docs)]
// The blocking wrappers mirror the async client's signatures argument for argument.
#![allow(clippy::too_many_arguments)]
// `docsrs` activates the nightly `doc_cfg` feature during docs.rs builds,
// configured via `[package.metadata.docs.rs]` in `Cargo.toml`.
// This automatically adds feature badges to all `#[cfg(feature = "...")]` items,
// so manual `#[doc(cfg(...))]` attributes aren't needed (see `aerospike-core/src/lib.rs`).
#![cfg_attr(docsrs, feature(doc_cfg))]

mod client;
mod query_handle;
mod blocking_task;

pub use crate::client::Client;
pub use crate::query_handle::QueryHandle;
pub use crate::blocking_task::Task;
pub use aerospike_core::*;
