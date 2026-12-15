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

use std::future::Future;
use std::str;
use std::sync::Arc;
#[cfg(feature = "rt-tokio")]
use std::sync::LazyLock;
use std::vec::Vec;

use crate::expressions::Expression;
use aerospike_core::errors::Result;
use aerospike_core::operations::{CdtContext, Operation};
use aerospike_core::query::PartitionFilter;
use aerospike_core::txn::{AbortStatus, CommitStatus, Txn};
use crate::query_handle::QueryHandle;
use crate::blocking_task::Task;
use aerospike_core::DropIndexTask;
use aerospike_core::UdfRemoveTask;
use aerospike_core::{
    AdminPolicy, BatchOperation, BatchPolicy, BatchRecord, Bin, Bins, ClientPolicy,
    CollectionIndexType, ExecuteTask, IndexTask, IndexType, Key, Node, Privilege, QueryPolicy,
    ReadPolicy, Record, Recordset, RegisterTask, Role, Statement, ToHosts, TxnRollPolicy,
    TxnVerifyPolicy, UdfLang, User, Value, WritePolicy,
};

#[cfg(feature = "rt-tokio")]
static SYNC_RT: LazyLock<tokio::runtime::Runtime> = LazyLock::new(|| {
    tokio::runtime::Builder::new_multi_thread()
        // Every blocking call funnels through this runtime, and the
        // client's background tasks (cluster tend, query workers) live
        // here too — give it a few workers, but don't take over the host.
        .worker_threads(
            std::thread::available_parallelism()
                .map(|n| n.get().min(4))
                .unwrap_or(1),
        )
        .enable_all()
        .thread_name("aerospike-sync-rt")
        .build()
        .expect("aerospike: failed to build sync runtime")
});

/// Drive a client future to completion from blocking code.
///
/// The future ALWAYS runs on the dedicated [`SYNC_RT`] runtime — never on
/// a caller's ambient runtime. This matters beyond style: client calls
/// spawn background tasks (cluster tend on connect, per-node query
/// workers, …), and tasks spawned while a future runs bind to the runtime
/// driving it. If that were a caller's runtime, those tasks would silently
/// die when the caller's runtime shuts down, poisoning the shared client
/// for everyone else.
#[cfg(feature = "rt-tokio")]
pub(crate) fn block_on<F>(f: F) -> F::Output
where
    F: Future + Send,
    F::Output: Send,
{
    use tokio::runtime::{Handle, RuntimeFlavor};

    match Handle::try_current() {
        // Inside a multi-thread runtime: blocking this worker thread is
        // permitted once marked with `block_in_place`; the future itself
        // still runs on SYNC_RT.
        // Tokio refuses this inside a `LocalSet` and panics: there is no
        // way to ask it first. The crate docs say so.
        Ok(h) if h.runtime_flavor() == RuntimeFlavor::MultiThread => {
            tokio::task::block_in_place(|| SYNC_RT.block_on(f))
        }
        // Inside a current-thread runtime: this thread may not block at
        // all (it IS the runtime), so hop to a scoped helper thread.
        Ok(_) => std::thread::scope(|s| {
            s.spawn(|| SYNC_RT.block_on(f))
                .join()
                .expect("aerospike sync bridge thread panicked")
        }),
        // Plain thread, no ambient runtime: block right here.
        Err(_) => SYNC_RT.block_on(f),
    }
}

/// Drive a client future to completion from blocking code.
///
/// Uses async-std's own `block_on` so the future runs on async-std's
/// global executor — the same one `aerospike_rt::spawn` targets. A
/// foreign executor (e.g. `futures::executor`) must not be used here: it
/// cannot drive async-std's IO and timers, so waiting on them would
/// deadlock or busy-spin.
#[cfg(feature = "rt-async-std")]
pub(crate) fn block_on<F: Future>(f: F) -> F::Output {
    async_std::task::block_on(f)
}

/// A blocking client for an Aerospike database cluster.
///
/// The client is thread-safe, and a clone is cheap. Every clone shares the
/// same cluster, connection pools and background tasks. Give a clone to each
/// thread, and do not open a second client to the same cluster.
/// [`close`](Self::close) shuts that shared cluster down for every clone.
///
/// Each method wraps the method of the same name on
/// [`aerospike_core::Client`] and blocks until it returns. The methods read
/// and write records, run batches, queries and transactions, and manage
/// indexes, UDF modules, users and roles. A command can read or write a
/// subset of the bins of a record.
#[derive(Clone)]
pub struct Client {
    async_client: aerospike_core::Client,
}

// Thread safety comes from the wrapped client, checked rather than asserted.
const _: () = {
    const fn assert_send_sync<T: Send + Sync>() {}
    assert_send_sync::<Client>();
};

impl Client {
    /// Creates a client and connects it to the cluster that the seed hosts
    /// belong to.
    ///
    /// For each seed host that answers, the client adds the node to the
    /// cluster map, asks the node for its peers, and adds those nodes too. One
    /// seed is usually enough. The client keeps the other hosts as seeds for
    /// the case that it loses every node.
    ///
    /// With `fail_if_not_connected` set in the policy (the default), `new`
    /// fails when the client cannot connect to the cluster. With it off, `new`
    /// fails only for a policy that is not valid, and the commands of the
    /// client fail until the tend connects the cluster. See
    /// [`aerospike_core::Client::new`] for the full list of failures.
    ///
    /// The seed hosts are a comma-separated list of host names or IP
    /// addresses, each with an optional port:
    ///
    /// ```text
    /// 10.0.0.1:3000,10.0.0.2:3000,10.0.0.3:3000
    /// ```
    ///
    /// A host without a port uses port 3000.
    ///
    /// # Examples
    ///
    /// Using an environment variable to set the list of seed hosts.
    ///
    /// ```rust,edition2021
    /// use aerospike_sync::{Client, ClientPolicy};
    ///
    /// let hosts = std::env::var("AEROSPIKE_HOSTS").unwrap_or_else(|_| "127.0.0.1:3000".to_string());
    /// let client = Client::new(&ClientPolicy::default(), &hosts).unwrap();
    /// ```
    pub fn new(policy: &ClientPolicy, hosts: &(dyn ToHosts + Send + Sync)) -> Result<Self> {
        let client = block_on(aerospike_core::Client::new(policy, hosts))?;
        Ok(Client {
            async_client: client,
        })
    }

    /// Creates the client like [`new`](Self::new), with a dynamic
    /// configuration provider such as
    /// [`YamlFileProvider`](aerospike_core::config::YamlFileProvider). The
    /// client reads the configuration before it seeds the cluster, and applies
    /// the policy overrides of the provider while it runs.
    #[cfg(feature = "dynamic-config")]
    pub fn new_with_config(
        policy: &ClientPolicy,
        hosts: &(dyn ToHosts + Send + Sync),
        provider: Arc<dyn aerospike_core::config::ConfigProvider>,
    ) -> Result<Self> {
        let client = block_on(aerospike_core::Client::new_with_config(
            policy, hosts, provider,
        ))?;
        Ok(Client {
            async_client: client,
        })
    }

    /// Closes the connection to the Aerospike cluster, for this client and
    /// every clone of it. It returns when the tend task has ended.
    pub fn close(&self) -> Result<()> {
        block_on(self.async_client.close())?;
        Ok(())
    }

    /// Returns `true` if the client is connected to a cluster node.
    pub fn is_connected(&self) -> bool {
        self.async_client.is_connected()
    }

    /// Returns the version of this client library, for example `"3.1.0"`.
    #[must_use]
    pub const fn client_version() -> &'static str {
        aerospike_core::Client::client_version()
    }

    /// Returns the names of the active server nodes in the cluster.
    pub fn node_names(&self) -> Vec<String> {
        self.async_client.node_names()
    }

    /// Returns the node with the given name. Fails when the cluster has no
    /// node of that name.
    pub fn get_node(&self, name: &str) -> Result<Arc<Node>> {
        self.async_client.get_node(name)
    }

    /// Sends info commands to a random node and returns the parsed answer.
    /// The map has one entry for each command, in the order of the request.
    pub fn info(
        &self,
        policy: &AdminPolicy,
        commands: &[&str],
    ) -> Result<aerospike_core::IndexMap<String, String>> {
        block_on(self.async_client.info(policy, commands))
    }

    /// Returns the active server nodes in the cluster.
    pub fn nodes(&self) -> Vec<Arc<Node>> {
        self.async_client.nodes()
    }

    /// Reads the record for the specified key. The `bins` value selects what
    /// the call returns: all bins, the named bins, or only the record header.
    /// The policy sets the timeouts.
    ///
    /// # Examples
    ///
    /// Fetch specified bins for a record with the given key.
    ///
    /// ```rust,edition2021
    /// # use aerospike_sync::*;
    ///
    /// # let hosts = std::env::var("AEROSPIKE_HOSTS").unwrap_or_else(|_| "127.0.0.1:3000".to_string());
    /// # let client = Client::new(&ClientPolicy::default(), &hosts).unwrap();
    /// let key = as_key!("test", "test", "mykey");
    /// match client.get(&ReadPolicy::default(), &key, ["a", "b"]) {
    ///     Ok(record)
    ///         => println!("a={:?}", record.bins.get("a")),
    ///     Err(e) if e.server_result_code() == Some(ResultCode::KeyNotFoundError)
    ///         => println!("No such record: {}", key),
    ///     Err(err)
    ///         => println!("Error fetching record: {}", err),
    /// }
    /// ```
    ///
    /// Determine the remaining time-to-live of a record.
    ///
    /// ```rust,edition2021
    /// # use aerospike_sync::*;
    ///
    /// # let hosts = std::env::var("AEROSPIKE_HOSTS").unwrap_or_else(|_| "127.0.0.1:3000".to_string());
    /// # let client = Client::new(&ClientPolicy::default(), &hosts).unwrap();
    /// let key = as_key!("test", "test", "mykey");
    /// match client.get(&ReadPolicy::default(), &key, Bins::None) {
    ///     Ok(record) => {
    ///         match record.time_to_live() {
    ///             None => println!("record never expires"),
    ///             Some(duration) => println!("ttl: {} secs", duration.as_secs()),
    ///         }
    ///     },
    ///     Err(e) if e.server_result_code() == Some(ResultCode::KeyNotFoundError)
    ///         => println!("No such record: {}", key),
    ///     Err(err)
    ///         => println!("Error fetching record: {}", err),
    /// }
    /// ```
    pub fn get(&self, policy: &ReadPolicy, key: &Key, bins: impl Into<Bins>) -> Result<Record> {
        // The async future holds its arguments until first polled, so convert
        // here: `block_on` needs a `Send` future and `Bins` is `Send`.
        block_on(self.async_client.get(policy, key, bins.into()))
    }

    /// Runs a batch of operations (read, write, delete or UDF, one for each
    /// key) in one call. Each row can name its own namespace and bins. The
    /// client writes the result of each operation into the operation itself.
    /// A row whose key is not found has a `record()` of `None`, and the call
    /// still succeeds. The policy sets the timeouts and the concurrency.
    ///
    /// # Examples
    ///
    /// Fetch multiple records in a single client request.
    ///
    /// ```rust,edition2021
    /// # use aerospike_sync::*;
    ///
    /// # let hosts = std::env::var("AEROSPIKE_HOSTS").unwrap_or_else(|_| "127.0.0.1:3000".to_string());
    /// # let client = Client::new(&ClientPolicy::default(), &hosts).unwrap();
    /// let bins = Bins::from(["name", "age"]);
    /// let bpr = BatchReadPolicy::default();
    /// let mut batch_ops = vec![];
    /// for i in 0..10 {
    ///   let key = as_key!("test", "test", i);
    ///   batch_ops.push(BatchOperation::read(&bpr, key, bins.clone()));
    /// }
    /// match client.batch(&BatchPolicy::default(), &mut batch_ops) {
    ///     Ok(()) => {
    ///       for op in &batch_ops {
    ///         match op.record() {
    ///           Some(record) => println!("{:?} => {:?}", op.batch_record().key, record.bins),
    ///           None => println!("No such record: {:?}", op.batch_record().key),
    ///         }
    ///       }
    ///     }
    ///     Err(err)
    ///         => println!("Error executing batch request: {}", err),
    /// }
    /// ```
    ///
    /// See [`aerospike_core::Client::batch`] for the full contract.
    pub fn batch(&self, policy: &BatchPolicy, batch_records: &mut [BatchOperation]) -> Result<()> {
        block_on(self.async_client.batch(policy, batch_records))
    }

    /// Runs a batch and reports each row to `on_row` when its result
    /// arrives. This is the blocking form of
    /// [`aerospike_core::Client::batch_foreach`]: the client calls the hook
    /// once for each row, and the hook returns `false` to stop the remaining
    /// work. Here the hook is a plain closure, not an async one. A panic in
    /// the hook reaches the caller.
    pub fn batch_foreach<F>(
        &self,
        policy: &BatchPolicy,
        ops: &mut [BatchOperation],
        on_row: F,
    ) -> Result<()>
    where
        F: Fn(usize, &BatchRecord) -> bool + Send + Sync + 'static,
    {
        block_on(self.async_client.batch_foreach(
            policy,
            ops,
            move |idx: usize, row: &BatchRecord| std::future::ready(on_row(idx, row)),
        ))
    }

    /// Writes the bins of a record. The policy sets the timeouts, the record
    /// expiration and what the write does when the record already exists.
    ///
    /// # Examples
    ///
    /// Write a record with a single integer bin.
    ///
    /// ```rust,edition2021
    /// # use aerospike_sync::*;
    ///
    /// # let hosts = std::env::var("AEROSPIKE_HOSTS").unwrap_or_else(|_| "127.0.0.1:3000".to_string());
    /// # let client = Client::new(&ClientPolicy::default(), &hosts).unwrap();
    /// let key = as_key!("test", "test", "mykey");
    /// let bin = as_bin!("i", 42);
    /// match client.put(&WritePolicy::default(), &key, &vec![bin]) {
    ///     Ok(()) => println!("Record written"),
    ///     Err(err) => println!("Error writing record: {}", err),
    /// }
    /// ```
    ///
    /// Write a record with an expiration of 10 seconds.
    ///
    /// ```rust,edition2021
    /// # use aerospike_sync::*;
    ///
    /// # let hosts = std::env::var("AEROSPIKE_HOSTS").unwrap_or_else(|_| "127.0.0.1:3000".to_string());
    /// # let client = Client::new(&ClientPolicy::default(), &hosts).unwrap();
    /// let key = as_key!("test", "test", "mykey");
    /// let bin = as_bin!("i", 42);
    /// let mut policy = WritePolicy::default();
    /// policy.expiration = policy::Expiration::Seconds(10);
    /// match client.put(&policy, &key, &vec![bin]) {
    ///     Ok(()) => println!("Record written"),
    ///     Err(err) => println!("Error writing record: {}", err),
    /// }
    /// ```
    pub fn put<'a>(&self, policy: &'a WritePolicy, key: &'a Key, bins: &'a [Bin]) -> Result<()> {
        block_on(self.async_client.put(policy, key, bins))
    }

    /// Adds integer bin values to the bin values of a record. The policy sets
    /// the timeouts, the record expiration and what the write does when the
    /// record already exists. This call works only for integer values.
    ///
    /// # Examples
    ///
    /// Add two integer values to two existing bin values.
    ///
    /// ```rust,edition2021
    /// # use aerospike_sync::*;
    ///
    /// # let hosts = std::env::var("AEROSPIKE_HOSTS").unwrap_or_else(|_| "127.0.0.1:3000".to_string());
    /// # let client = Client::new(&ClientPolicy::default(), &hosts).unwrap();
    /// let key = as_key!("test", "test", "mykey");
    /// let bina = as_bin!("a", 1);
    /// let binb = as_bin!("b", 2);
    /// let bins = vec![bina, binb];
    /// match client.add(&WritePolicy::default(), &key, &bins) {
    ///     Ok(()) => println!("Record updated"),
    ///     Err(err) => println!("Error writing record: {}", err),
    /// }
    /// ```
    pub fn add<'a>(&self, policy: &'a WritePolicy, key: &'a Key, bins: &'a [Bin]) -> Result<()> {
        block_on(self.async_client.add(policy, key, bins))
    }

    /// Appends bin string values to the bin values of a record. The policy
    /// sets the timeouts, the record expiration and what the write does when
    /// the record already exists. This call works only for string values.
    pub fn append<'a>(&self, policy: &'a WritePolicy, key: &'a Key, bins: &'a [Bin]) -> Result<()> {
        block_on(self.async_client.append(policy, key, bins))
    }

    /// Prepends bin string values to the bin values of a record. The policy
    /// sets the timeouts, the record expiration and what the write does when
    /// the record already exists. This call works only for string values.
    pub fn prepend<'a>(
        &self,
        policy: &'a WritePolicy,
        key: &'a Key,
        bins: &'a [Bin],
    ) -> Result<()> {
        block_on(self.async_client.prepend(policy, key, bins))
    }

    /// Deletes the record for the specified key. The policy sets the timeouts.
    /// The call returns `true` if the record existed on the server before the
    /// delete.
    ///
    /// # Examples
    ///
    /// Delete a record.
    ///
    /// ```rust,edition2021
    /// # use aerospike_sync::*;
    ///
    /// # let hosts = std::env::var("AEROSPIKE_HOSTS").unwrap_or_else(|_| "127.0.0.1:3000".to_string());
    /// # let client = Client::new(&ClientPolicy::default(), &hosts).unwrap();
    /// let key = as_key!("test", "test", "mykey");
    /// match client.delete(&WritePolicy::default(), &key) {
    ///     Ok(true) => println!("Record deleted"),
    ///     Ok(false) => println!("Record did not exist"),
    ///     Err(err) => println!("Error deleting record: {}", err),
    /// }
    /// ```
    pub fn delete(&self, policy: &WritePolicy, key: &Key) -> Result<bool> {
        block_on(self.async_client.delete(policy, key))
    }

    /// Resets the time to expiration of a record to the expiration of the
    /// policy. Fails if the record does not exist.
    ///
    /// # Examples
    ///
    /// Reset the time to expiration of a record to the default TTL of the
    /// namespace.
    ///
    /// ```rust,edition2021
    /// # use aerospike_sync::*;
    ///
    /// # let hosts = std::env::var("AEROSPIKE_HOSTS").unwrap_or_else(|_| "127.0.0.1:3000".to_string());
    /// # let client = Client::new(&ClientPolicy::default(), &hosts).unwrap();
    /// let key = as_key!("test", "test", "mykey");
    /// let mut policy = WritePolicy::default();
    /// policy.expiration = policy::Expiration::NamespaceDefault;
    /// match client.touch(&policy, &key) {
    ///     Ok(()) => println!("Record expiration updated"),
    ///     Err(err) => println!("Error writing record: {}", err),
    /// }
    /// ```
    pub fn touch(&self, policy: &WritePolicy, key: &Key) -> Result<()> {
        block_on(self.async_client.touch(policy, key))
    }

    /// Returns whether a record exists for the key. The policy sets the timeouts.
    pub fn exists(&self, policy: &ReadPolicy, key: &Key) -> Result<bool> {
        block_on(self.async_client.exists(policy, key))
    }

    /// Runs several read and write operations on one record in one call.
    ///
    /// One call can mix operations on scalar values, lists and maps. The
    /// server runs the operations in the order of `ops`. The record that the
    /// call returns holds the results of the operations.
    ///
    /// # Examples
    ///
    /// Add an integer value to an existing record and then read the result, all in one database
    /// call.
    ///
    /// ```rust,edition2021
    /// # use aerospike_sync::*;
    ///
    /// # let hosts = std::env::var("AEROSPIKE_HOSTS").unwrap_or_else(|_| "127.0.0.1:3000".to_string());
    /// # let client = Client::new(&ClientPolicy::default(), &hosts).unwrap();
    /// let key = as_key!("test", "test", "mykey");
    /// let bin = as_bin!("a", 42);
    /// let ops = vec![
    ///     operations::add(&bin),
    ///     operations::get_bin("a"),
    /// ];
    /// match client.operate(&WritePolicy::default(), &key, &ops) {
    ///     // One answer per op, in op order; the add answers nil.
    ///     Ok(record) => println!("The new value is {}", record.results.unwrap()[1]),
    ///     Err(err) => println!("Error writing record: {}", err),
    /// }
    /// ```
    pub fn operate(&self, policy: &WritePolicy, key: &Key, ops: &[Operation]) -> Result<Record> {
        block_on(self.async_client.operate(policy, key, ops))
    }

    /// Registers a package of user-defined functions (UDF) with the cluster.
    /// The call returns before the registration is complete: wait on the
    /// returned task. The client registers the package with one random node,
    /// and the cluster copies it to the other nodes.
    ///
    /// Lua is the only supported UDF language.
    ///
    /// # Examples
    ///
    /// ```rust,edition2021
    /// # use aerospike_sync::*;
    ///
    /// # let hosts = std::env::var("AEROSPIKE_HOSTS").unwrap_or_else(|_| "127.0.0.1:3000".to_string());
    /// # let client = Client::new(&ClientPolicy::default(), &hosts).unwrap();
    /// let code = r#"
    /// -- Validate value before writing.
    /// function writeWithValidation(r,name,value)
    ///   if (value >= 1 and value <= 10) then
    ///     if not aerospike:exists(r) then
    ///       aerospike:create(r)
    ///     end
    ///     r[name] = value
    ///     aerospike:update(r)
    ///   else
    ///       error("1000:Invalid value")
    ///   end
    /// end
    ///
    /// -- Set a particular bin only if record does not already exist.
    /// function writeUnique(r,name,value)
    ///   if not aerospike:exists(r) then
    ///     aerospike:create(r)
    ///     r[name] = value
    ///     aerospike:update(r)
    ///   end
    /// end
    /// "#;
    ///
    /// client.register_udf(&AdminPolicy::default(), code.as_bytes(),
    ///                     "example.lua", UdfLang::Lua).unwrap();
    /// ```
    pub fn register_udf(
        &self,
        policy: &AdminPolicy,
        udf_body: &[u8],
        server_path: &str,
        language: UdfLang,
    ) -> Result<Task<RegisterTask>> {
        block_on(
            self.async_client
                .register_udf(policy, udf_body, server_path, language),
        ).map(Task::new)
    }

    /// Registers a package of user-defined functions (UDF) from a file on the
    /// client with the cluster. The call returns before the registration is
    /// complete: wait on the returned task. The client registers the package
    /// with one random node, and the cluster copies it to the other nodes.
    ///
    /// Lua is the only supported UDF language.
    pub fn register_udf_from_file(
        &self,
        policy: &AdminPolicy,
        client_path: &str,
        server_path: &str,
        language: UdfLang,
    ) -> Result<Task<RegisterTask>> {
        block_on(self.async_client.register_udf_from_file(
            policy,
            client_path,
            server_path,
            language,
        )).map(Task::new)
    }

    /// Removes a user-defined function (UDF) module from the server. The call
    /// returns before the removal is complete: wait on the returned task.
    pub fn remove_udf(&self, policy: &AdminPolicy, server_path: &str) -> Result<Task<UdfRemoveTask>> {
        block_on(self.async_client.remove_udf(policy, server_path)).map(Task::new)
    }

    /// Runs a user-defined function on one record on the server and returns
    /// its result. `package_name` names the UDF package that holds the
    /// function.
    pub fn execute_udf(
        &self,
        policy: &WritePolicy,
        key: &Key,
        package_name: &str,
        function_name: &str,
        args: &[Value],
    ) -> Result<Option<Value>> {
        block_on(
            self.async_client
                .execute_udf(policy, key, package_name, function_name, args),
        )
    }

    /// Runs a query on the server nodes and returns a record iterator.
    /// Background tasks of the client put the records on a queue, and the
    /// calling thread takes them off the queue through the iterator.
    ///
    /// # Examples
    ///
    /// ```rust,edition2021
    /// # use aerospike_sync::*;
    ///
    /// # let hosts = std::env::var("AEROSPIKE_HOSTS").unwrap_or_else(|_| "127.0.0.1:3000".to_string());
    /// # let client = Client::new(&ClientPolicy::default(), &hosts).unwrap();
    /// let stmt = Statement::new("test", "test", Bins::All);
    /// let pf = PartitionFilter::all();
    /// match client.query(&QueryPolicy::default(), pf, stmt) {
    ///     Ok(records) => {
    ///         for record in &*records {
    ///             // .. process record
    ///         }
    ///     },
    ///     Err(err) => println!("Error fetching record: {}", err),
    /// }
    /// ```
    pub fn query(
        &self,
        policy: &QueryPolicy,
        partition_filter: PartitionFilter,
        statement: Statement,
    ) -> Result<Arc<Recordset>> {
        block_on(self.async_client.query(policy, partition_filter, statement))
    }

    /// Runs a query and gives every record to `callback` when it arrives,
    /// with no [`Recordset`] between. The callback returns `false` to stop
    /// the query. The client then does not call it again, with a record or
    /// with an error. Calls run in parallel across nodes. A call that runs
    /// for another node at that moment runs to its end, and a call that
    /// starts in the same instant can still occur. A callback that panics
    /// stops the query the same way, and the client does not call it again.
    ///
    /// Returns a [`QueryHandle`]. Use [`wait`](QueryHandle::wait) to block
    /// until the query ends, or [`cancel`](QueryHandle::cancel) to stop it.
    /// A dropped handle leaves the query running.
    pub fn query_foreach<F>(
        &self,
        policy: &QueryPolicy,
        partition_filter: PartitionFilter,
        statement: Statement,
        callback: F,
    ) -> Result<QueryHandle>
    where
        F: Fn(Result<Record>) -> bool + Send + Sync + 'static,
    {
        block_on(self.async_client.query_foreach(
            policy,
            partition_filter,
            statement,
            move |record: Result<Record>| std::future::ready(callback(record)),
        ))
        .map(QueryHandle::new)
    }

    /// Runs a stream UDF aggregation query and returns a
    /// [`aerospike_core::query::ResultSet`] with the aggregated values.
    /// Requires the `lua` feature.
    ///
    /// The client part of the UDF runs in an embedded Lua interpreter, so
    /// the client needs the UDF source: see
    /// [`aerospike_core::lua::set_lua_path`] and
    /// [`aerospike_core::lua::register_package`]. The returned set is a
    /// blocking `Iterator` (`for value in rs.as_ref() { … }`).
    #[cfg(feature = "lua")]
    pub fn query_aggregate(
        &self,
        policy: &QueryPolicy,
        statement: Statement,
        package_name: &str,
        function_name: &str,
        function_args: &[Value],
    ) -> Result<Arc<aerospike_core::query::ResultSet>> {
        block_on(self.async_client.query_aggregate(
            policy,
            statement,
            package_name,
            function_name,
            function_args,
        ))
    }

    /// Applies the operations of the statement
    /// ([`Statement::set_operations`]) to every matching record, as a
    /// background job on the server. Returns an `ExecuteTask` that reports the
    /// progress of the job. An error that is in doubt means that the job may
    /// run on a node.
    pub fn query_operate(
        &self,
        write_policy: &WritePolicy,
        statement: Statement,
    ) -> Result<Task<ExecuteTask>> {
        block_on(self.async_client.query_operate(write_policy, statement)).map(Task::new)
    }

    /// Applies a user-defined function to every record that matches the
    /// statement, as a background job on the server. Returns an `ExecuteTask`
    /// that reports the progress of the job. An error that is in doubt means
    /// that the job may run on a node.
    pub fn query_execute_udf(
        &self,
        write_policy: &WritePolicy,
        statement: Statement,
        package_name: &str,
        function_name: &str,
        args: &[Value],
    ) -> Result<Task<ExecuteTask>> {
        block_on(self.async_client.query_execute_udf(
            write_policy,
            statement,
            package_name,
            function_name,
            args,
        )).map(Task::new)
    }

    /// Sets the XDR filter for the given datacenter and namespace. The filter
    /// expression selects the records that XDR ships to the datacenter.
    /// Pass `None` to remove the current filter from the server.
    pub fn set_xdr_filter(
        &self,
        policy: &AdminPolicy,
        datacenter: &str,
        namespace: &str,
        filter_expression: Option<&Expression>,
    ) -> Result<()> {
        block_on(
            self.async_client
                .set_xdr_filter(policy, datacenter, namespace, filter_expression),
        )
    }

    /// Removes all records in the specified namespace or set.
    ///
    /// This is much faster than a delete of each record. See
    /// <https://www.aerospike.com/docs/reference/info#truncate>.
    ///
    /// Pass `""` as `set_name` to remove the records of every set in
    /// `namespace`.
    ///
    /// `before_nanos` is a last update time (LUT), in nanoseconds since the
    /// Unix epoch. When it is greater than zero, the server removes only the
    /// records with a LUT before it. Pass zero to remove all records.
    pub fn truncate(
        &self,
        policy: &AdminPolicy,
        namespace: &str,
        set_name: &str,
        before_nanos: i64,
    ) -> Result<()> {
        block_on(
            self.async_client
                .truncate(policy, namespace, set_name, before_nanos),
        )
    }

    /// Creates a set index: an index on the presence of records in a set,
    /// with no bin, type, context or expression. The call returns before the
    /// server has built the index: wait on the returned task. Requires server
    /// 8.1.2 or later. See [`aerospike_core::Client::create_set_index`].
    pub fn create_set_index(
        &self,
        policy: &AdminPolicy,
        namespace: &str,
        set_name: &str,
        index_name: &str,
    ) -> Result<Task<IndexTask>> {
        block_on(
            self.async_client
                .create_set_index(policy, namespace, set_name, index_name),
        ).map(Task::new)
    }

    /// Creates a secondary index on a bin, or on a value inside the bin that
    /// `ctx` selects. The call returns before the server has built the index:
    /// wait on the returned task.
    ///
    /// # Examples
    ///
    /// The following example creates an index `idx_foo_bar_baz`. The index is in namespace `foo`
    /// within set `bar` and bin `baz`:
    ///
    /// ```rust,edition2021
    /// # use aerospike_sync::*;
    ///
    /// # let hosts = std::env::var("AEROSPIKE_HOSTS").unwrap_or_else(|_| "127.0.0.1:3000".to_string());
    /// # let client = Client::new(&ClientPolicy::default(), &hosts).unwrap();
    /// let _ = client.create_index_on_bin(&AdminPolicy::default(), "foo", "bar", "baz",
    ///     "idx_foo_bar_baz", IndexType::Numeric, CollectionIndexType::Default, None);
    /// ```
    pub fn create_index_on_bin(
        &self,
        policy: &AdminPolicy,
        namespace: &str,
        set_name: &str,
        bin_name: &str,
        index_name: &str,
        index_type: IndexType,
        collection_index_type: CollectionIndexType,
        ctx: Option<&[CdtContext]>,
    ) -> Result<Task<IndexTask>> {
        block_on(self.async_client.create_index_on_bin(
            policy,
            namespace,
            set_name,
            bin_name,
            index_name,
            index_type,
            collection_index_type,
            ctx,
        )).map(Task::new)
    }

    /// Creates a secondary index on the value of an expression. The call
    /// returns before the server has built the index: wait on the returned
    /// task.
    ///
    /// # Examples
    ///
    /// The following example creates an index `idx_foo_bar_baz`. The index is in namespace `foo`
    /// within set `bar` with the expression `int_bin("a") == 500`:
    ///
    /// ```rust,edition2021
    /// # use aerospike_sync::*;
    /// # use aerospike_sync::expressions::{Expression, eq, int_bin, int_val};
    ///
    /// # let hosts = std::env::var("AEROSPIKE_HOSTS").unwrap_or_else(|_| "127.0.0.1:3000".to_string());
    /// # let client = Client::new(&ClientPolicy::default(), &hosts).unwrap();
    /// let fe: Expression = eq(int_bin("a".to_string()), int_val(500));
    /// let _ = client.create_index_using_expression(&AdminPolicy::default(), "foo", "bar",
    ///     "idx_foo_bar_baz", IndexType::Numeric, CollectionIndexType::Default, &fe);
    /// ```
    pub fn create_index_using_expression(
        &self,
        policy: &AdminPolicy,
        namespace: &str,
        set_name: &str,
        index_name: &str,
        index_type: IndexType,
        collection_index_type: CollectionIndexType,
        expression: &Expression,
    ) -> Result<Task<IndexTask>> {
        block_on(self.async_client.create_index_using_expression(
            policy,
            namespace,
            set_name,
            index_name,
            index_type,
            collection_index_type,
            expression,
        )).map(Task::new)
    }

    /// Deletes a secondary index. The call returns before the server has
    /// removed the index: wait on the returned task.
    pub fn drop_index(
        &self,
        policy: &AdminPolicy,
        namespace: &str,
        set_name: &str,
        index_name: &str,
    ) -> Result<Task<DropIndexTask>> {
        block_on(
            self.async_client
                .drop_index(policy, namespace, set_name, index_name),
        ).map(Task::new)
    }

    /// Creates a user with a password and roles. The client hashes the
    /// clear-text password with bcrypt before it sends it to the server.
    pub fn create_user(
        &self,
        policy: &AdminPolicy,
        user: &str,
        password: &str,
        roles: &[&str],
    ) -> Result<()> {
        block_on(self.async_client.create_user(policy, user, password, roles))
    }

    /// Removes a user from the cluster.
    pub fn drop_user(&self, policy: &AdminPolicy, user: &str) -> Result<()> {
        block_on(self.async_client.drop_user(policy, user))
    }

    /// Changes the password of a user. The client hashes the clear-text
    /// password with bcrypt before it sends it to the server.
    pub fn change_password(&self, policy: &AdminPolicy, user: &str, password: &str) -> Result<()> {
        block_on(self.async_client.change_password(policy, user, password))
    }

    /// Adds roles to the roles of a user.
    pub fn grant_roles(&self, policy: &AdminPolicy, user: &str, roles: &[&str]) -> Result<()> {
        block_on(self.async_client.grant_roles(policy, user, roles))
    }

    /// Removes roles from the roles of a user.
    pub fn revoke_roles(&self, policy: &AdminPolicy, user: &str, roles: &[&str]) -> Result<()> {
        block_on(self.async_client.revoke_roles(policy, user, roles))
    }

    /// Returns users and their roles. Pass `None` as `user` to get all
    /// users.
    pub fn query_users(&self, policy: &AdminPolicy, user: Option<&str>) -> Result<Vec<User>> {
        block_on(self.async_client.query_users(policy, user))
    }

    /// Creates a user-defined role. Pass an empty `allowlist` for no
    /// allowlist, and 0 as a quota for no limit. Quotas need `enable-quotas`
    /// set to true in the security configuration of the server.
    pub fn create_role(
        &self,
        policy: &AdminPolicy,
        role_name: &str,
        privileges: &[Privilege],
        allowlist: &[&str],
        read_quota: u32,
        write_quota: u32,
    ) -> Result<()> {
        block_on(self.async_client.create_role(
            policy,
            role_name,
            privileges,
            allowlist,
            read_quota,
            write_quota,
        ))
    }

    /// Returns roles and their privileges. Pass `None` as `role` to get all
    /// roles.
    pub fn query_roles(&self, policy: &AdminPolicy, role: Option<&str>) -> Result<Vec<Role>> {
        block_on(self.async_client.query_roles(policy, role))
    }

    /// Removes a user-defined role.
    pub fn drop_role(&self, policy: &AdminPolicy, role_name: &str) -> Result<()> {
        block_on(self.async_client.drop_role(policy, role_name))
    }

    /// Grants privileges to a user-defined role.
    pub fn grant_privileges(
        &self,
        policy: &AdminPolicy,
        role_name: &str,
        privileges: &[Privilege],
    ) -> Result<()> {
        block_on(
            self.async_client
                .grant_privileges(policy, role_name, privileges),
        )
    }

    /// Revokes privileges from a user-defined role.
    pub fn revoke_privileges(
        &self,
        policy: &AdminPolicy,
        role_name: &str,
        privileges: &[Privilege],
    ) -> Result<()> {
        block_on(
            self.async_client
                .revoke_privileges(policy, role_name, privileges),
        )
    }

    /// Sets the IP address allowlist of a role. An empty `allowlist` removes
    /// the current allowlist from the role.
    pub fn set_allowlist(
        &self,
        policy: &AdminPolicy,
        role_name: &str,
        allowlist: &[&str],
    ) -> Result<()> {
        block_on(
            self.async_client
                .set_allowlist(policy, role_name, allowlist),
        )
    }

    /// Sets the limits of a role on reads and writes for each second. A quota
    /// of zero removes the limit. Quotas need `enable-quotas` set to true in
    /// the security configuration of the server.
    pub fn set_quotas(
        &self,
        policy: &AdminPolicy,
        role_name: &str,
        read_quota: u32,
        write_quota: u32,
    ) -> Result<()> {
        block_on(
            self.async_client
                .set_quotas(policy, role_name, read_quota, write_quota),
        )
    }

    /// Creates a PKI user on the cluster. The user authenticates with a
    /// client certificate, so the server stores no password for the user.
    pub fn create_pki_user(&self, policy: &AdminPolicy, user: &str, roles: &[&str]) -> Result<()> {
        block_on(self.async_client.create_pki_user(policy, user, roles))
    }

    /// Commits a transaction with the default verify and roll policies.
    /// See [`aerospike_core::Client::commit`].
    pub fn commit(&self, txn: &Arc<Txn>) -> Result<CommitStatus> {
        block_on(self.async_client.commit(txn))
    }

    /// Commits a transaction with the given verify and roll policies.
    pub fn commit_with_policies(
        &self,
        verify_policy: &TxnVerifyPolicy,
        roll_policy: &TxnRollPolicy,
        txn: &Arc<Txn>,
    ) -> Result<CommitStatus> {
        block_on(
            self.async_client
                .commit_with_policies(verify_policy, roll_policy, txn),
        )
    }

    /// Aborts a transaction with the default roll policy.
    /// See [`aerospike_core::Client::abort`].
    pub fn abort(&self, txn: &Arc<Txn>) -> Result<AbortStatus> {
        block_on(self.async_client.abort(txn))
    }

    /// Aborts a transaction with the given roll policy.
    pub fn abort_with_policy(
        &self,
        roll_policy: &TxnRollPolicy,
        txn: &Arc<Txn>,
    ) -> Result<AbortStatus> {
        block_on(self.async_client.abort_with_policy(roll_policy, txn))
    }

    /// Turns on metrics collection with the given policy.
    /// See [`aerospike_core::Client::enable_metrics`].
    pub fn enable_metrics(&self, policy: aerospike_core::MetricsPolicy) {
        self.async_client.enable_metrics(policy);
    }

    /// Turns off metrics collection.
    pub fn disable_metrics(&self) {
        self.async_client.disable_metrics();
    }

    /// Whether metrics collection is on.
    pub fn metrics_enabled(&self) -> bool {
        self.async_client.metrics_enabled()
    }

    /// A snapshot of the metrics of the cluster.
    pub fn metrics(&self) -> aerospike_core::ClusterMetrics {
        self.async_client.metrics()
    }

    /// The cluster name that the servers report. The tend reads it.
    /// See [`aerospike_core::Client::server_cluster_name`].
    pub fn server_cluster_name(&self) -> Option<String> {
        self.async_client.server_cluster_name()
    }

    /// The seed list the client re-seeds from. See
    /// [`aerospike_core::Client::seeds`].
    pub fn seeds(&self) -> Vec<aerospike_core::Host> {
        self.async_client.seeds()
    }
}
