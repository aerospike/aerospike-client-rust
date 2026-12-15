# Migration guide

This file describes the changes an application has to make when moving
between versions of the `aerospike` crate. New features that need no
change are listed in [CHANGELOG.md](CHANGELOG.md).

## 3.0 to 3.1

3.1 breaks no API: code that builds against 3.0 builds against 3.1. Some
calls that used to go through are now refused, and some errors changed.
Each entry names its changelog ticket, where the detail is.

### Requirements and Cargo features

- Rust 1.87 or later and Aerospike Database 6.4 or later, unchanged.
- `default` adds `discovery-aws` (the `aws-tags` seed provider). A crate
  that uses `default-features = false` is not affected.

### Queries and scans

| What | 3.0 | 3.1 |
|---|---|---|
| `max_retries = 0` (CLIENT-5862) | no retry limit: retried until the total timeout, for ever without one | one attempt and no retry, as for every other command. For many retries set a large `max_retries` with a `total_timeout` |
| A page asked from a cursor that is `done()` (CLIENT-6173) | an empty page | an error: `ErrorKind::InvalidNode`, result code -3. Page with `while !cursor.done()` |
| A query that finds no node (CLIENT-6173) | result code -1 | result code -3 |
| A callback that returns `false` (CLIENT-6169) | could be called once more, and `QueryHandle::wait` could return an error | the query ends without an error and without another call |
| A `Recordset` or `ResultSet` that is dropped (CLIENT-6210) | the query kept running | the query is closed |
| `query_operate` / `query_execute_udf` that a node did not answer (CLIENT-6171) | `in_doubt()` false | `in_doubt()` true: the job may be running |

### Requests the client now refuses

Each of these used to be sent cut short or left to the server, and now
fails with `ErrorKind::InvalidArgument` before a byte is sent.

- A bin name longer than 15 bytes, in an operation, a batch read's bin
  list or a query filter as well as in a put and a get (CLIENT-6128).
- A batch row with more than 65535 operations or bin names (CLIENT-6129),
  and a `generation` above 65535 in `BatchWritePolicy` or
  `BatchDeletePolicy` (CLIENT-6130).
- More than 255 roles or privileges in one admin command, and a role
  name, namespace or set name longer than 255 bytes (CLIENT-6133).
- `PartitionFilter::by_range` with a count that overflows (CLIENT-6170).

### Reads on strong-consistency namespaces

`BasePolicy::read_mode_sc` is now sent with a get, an exists and an
operate that only reads (CLIENT-6127); 3.0 ran them as `Session` reads
whatever the policy said. A `Linearize` read on an AP namespace is now
refused by the server with `UnsupportedFeature`, where it used to succeed.

### Batch

| What | 3.0 | 3.1 |
|---|---|---|
| A node refuses the whole batch (`BATCH_DISABLED`, `BATCH_QUEUES_FULL`) (CLIENT-6177) | `Ok(())`, rows without record or error | the call fails with the node's result code, and so do the rows it had not answered |
| A row the node left out of its answer (CLIENT-6178) | no record and no error | an error with `ClientResultCode::NoResponse`. Every row has a record or an error |
| No key a node could take (CLIENT-6176) | the call failed and the rows came back empty | the rows come back, each with the reason it was not sent |

`BatchOperation::write` and `read_ops` take `impl Into<Arc<[Operation]>>`
(CLIENT-5919). A `Vec`, an array or a slice still compiles; pass one
`Arc<[Operation]>` to every row that runs the same operations to save the
copy.

### Errors

- `sub_errors()` and the cause chain of a batch keep the failures of the
  last 32 tries, not of every try; `iteration()` is still the number of
  tries (CLIENT-6147).
- A write sent once and answered `KEY_BUSY` or `DEVICE_OVERLOAD` is no
  longer in doubt when no retry is left (CLIENT-6151). The failures of
  earlier tries in `sub_errors()` now carry their own in-doubt flag
  (CLIENT-6152).
- A client without credentials on a cluster with security on fails with
  the server's code 80, "not authenticated", where it said "Missing node
  name" (CLIENT-6228).
- New `ClientResultCode` values: `TranslationMiss` (-25),
  `TranslationCollision` (-26), `SeedDiscoveryFailed` (-27),
  `AlternateAddressMissing` (-28, was -1; also an `ErrorKind`). Both enums
  are non-exhaustive, so a `match` with a `_` arm is unaffected.

### Connecting

- `use_services_alternate` expects every node to advertise an alternate
  address. A seed without one that names peers fails `Client::new` with
  `ErrorKind::AlternateAddressMissing`; a peer without one is not
  connected.
- `Client::new` with `fail_if_not_connected` fails with `Peers not
  reachable: ...` when the seeds left one node and a host it tried could
  not be reached, where it returned a one node cluster.
- A TLS handshake ends by the connect timeout, which it shares with the
  TCP connect. It had no bound of its own on a seed or tend connection.
- Over TLS 1.3, a client that presents a certificate and does not log in
  sends one info request on each new connection before a command uses it
  (CLIENT-6096).
- `ClientPolicy` gained fields for seed discovery and address
  translation. Code that builds it from `Default` by mutation or
  struct-update syntax is unaffected.

### Timeouts

The total timeout of a single-record command now bounds every read of a
try (CLIENT-6146): a try that starts shortly before the deadline no longer
waits a whole socket timeout past it. With `sleep_multiplier` above 1, a
`sleep_between_retries` longer than 60 s is no longer cut to 60 s
(CLIENT-6149).

## 2.x to 3.0

### Requirements

- Rust 1.87 or later, unchanged.
- Aerospike Database 6.4 or later for the client as a whole. Individual
  features have their own minimum server version, stated in their
  documentation (`Version::supports_*` reports what a connected cluster
  offers).

### Cargo features

| Feature | 2.x | 3.0 |
|---|---|---|
| `default` | `async`, `serialization`, `rt-tokio`, `tls` | adds `dynamic-config` |
| `dynamic-config` | not present | runtime configuration from a YAML file (`Client::new_with_config`); on by default |
| `lua` | not present | client-side Lua for `query_aggregate` and stream UDFs; off by default, compiles a vendored Lua 5.4 |
| `sync` | Tokio or async-std | unchanged: the blocking client follows the `rt-tokio` / `rt-async-std` feature enabled at the root |

`rt-tokio` and `rt-async-std` remain mutually exclusive, and `tls` still needs
`rt-tokio`; that combination now fails with one clear compile error rather than
trait-bound errors. A crate that already uses `default-features = false` keeps
building without changes; add `dynamic-config` or `lua` only if you use them.

`rt-async-std` is maintenance only in 3.0: async-std is discontinued upstream,
so the runtime stays for existing users and may be removed in a later major
release. New code should pick `rt-tokio`.

`tls` builds rustls with the `ring` crypto provider (2.x used rustls's default
`aws-lc-rs`), so no cmake or C toolchain is needed. If your crate enables
rustls's `aws-lc-rs` feature as well, two providers are compiled in and rustls
requires `CryptoProvider::install_default` before a `ClientConfig` is built;
with only the client's `tls` feature nothing changes.

### Errors

`Error` is no longer an enum. It is an opaque struct; the variant moved to
`ErrorKind`, reached through `Error::kind()`, and the data that used to sit in
tuple payloads is read through accessors.

| 2.x | 3.0 |
|---|---|
| `Error::ServerError(rc, in_doubt, msg)` | `ErrorKind::Server { rc, detail }`; `err.in_doubt()`, `err.base_message()`, `err.server_error_detail()` |
| `Error::BatchError(idx, rc, in_doubt, msg)`, `Error::BatchLastError(..)` | `ErrorKind::BatchRow { index, rc, .. }` for a row-level failure; per-row outcomes live on the `BatchOperation` (see Batch) |
| `Error::Timeout(msg)` | `ErrorKind::Timeout`; `err.is_client_timeout()`, `err.in_doubt()` |
| `Error::Connection(msg)`, `Error::ClientError(msg)`, `Error::InvalidArgument(msg)`, ... | the same names as unit variants of `ErrorKind`; the text is `err.base_message()` |
| `Error::Chain(outer, inner)` | the chain is a cause list: `err.cause()` or `std::error::Error::source` |
| `Error::StreamTerminatedError()` | `ErrorKind::StreamTerminated` |
| `Error::ParsePeersError(msg)` | `ErrorKind::ParsePeers` |

Code matching no longer needs a pattern on the variant:

```rust
// 2.x
match client.get(&policy, &key, Bins::All).await {
    Err(Error::ServerError(ResultCode::KeyNotFoundError, _, _)) => None,
    Err(e) => return Err(e),
    Ok(r) => Some(r),
}

// 3.0
match client.get(&policy, &key, Bins::All).await {
    Err(e) if e.matches(&[ResultCode::KeyNotFoundError]) => None,
    Err(e) => return Err(e),
    Ok(r) => Some(r),
}
```

- `err.server_result_code()` returns the first server code in the chain,
  `err.matches(&[..])` searches the whole chain.
- `err.result_code()` returns an `i32` in the Java numbering: server codes as
  they are, client-side conditions as negative `ClientResultCode` values.
- Retry exhaustion on a single-record command is reported as
  `ClientResultCode::MaxRetriesExceeded` (-11) instead of the server timeout
  code 9. Its kind is still `Timeout`.
- `Error` is `Clone`, and serializes as a structured record under
  `serialization`.
- The server's extended error detail (subcode, message, expression trace) is
  available through `err.sub_code()`, `err.server_message()` and
  `err.server_error_detail()` when `BasePolicy::error_detail_verbosity` is set.
  `ErrorKind`, `ClientResultCode`, `ServerErrorDetail` and `ExpressionTrace`
  are exported at the crate root.
- `ErrorKind` no longer wraps third-party error types. `Base64`, `PwHash` and
  `Async` are gone; those failures arrive as `BadResponse` and `Client` with the
  cause in the message. The internal `BatchRow` variant is gone too. The
  std-type variants (`Io`, `InvalidUtf8`, `ParseAddr`, `ParseInt`) remain.
- User code constructs errors with `Error::client_error`,
  `Error::invalid_argument` and `Error::chain_error`. The kind-specific
  constructors and the retry bookkeeping (`set_in_doubt`, `with_retry_context`,
  `wrap`, `chain_cause`, `keep_connection`, `is_pool_empty`) are crate-private.
  The accessors are unchanged.

### Batch

`Client::batch` writes each row's outcome into the caller's operations
instead of returning a new vector.

| 2.x | 3.0 |
|---|---|
| `batch(&self, &BatchPolicy, &[BatchOperation]) -> Result<Vec<BatchRecord>>` | `batch(&self, &BatchPolicy, &mut [BatchOperation]) -> Result<()>` |
| one `BatchPolicy::default()` for every batch | `BatchPolicy::default()` for reads, `BatchPolicy::write_default()` (`max_retries` 0) for batches with writes, deletes or UDF calls |
| `BatchOperation::batch_record(&self) -> BatchRecord` | `batch_record(&self) -> &BatchRecord`, plus `record()`, `take_record()`, `result_code()`, `in_doubt()`, `error()`, `node()` on the operation itself |
| `BatchRecord { key, record, result_code, in_doubt }`, all public fields | `key` and `record` stay fields; `result_code()`, `in_doubt()`, `node()`, `error()`, `error_detail()`, `sub_code()`, `server_message()` are methods |
| `match op { BatchOperation::Read { br, .. } => .. }` on the (hidden) enum variants | `BatchOperation` is a struct; the kind of operation is not inspectable after construction. Read the outcome through `batch_record()` (or `into_batch_record()` to take it by value), `record()`, `result_code()`, and keep your own index if you need to know which row was a read, write, delete or UDF |

```rust
// 2.x
let ops = vec![BatchOperation::read(&brp, key, Bins::All)];
let rows = client.batch(&bp, &ops).await?;
if rows[0].result_code == Some(ResultCode::Ok) { /* rows[0].record */ }

// 3.0
let mut ops = vec![BatchOperation::read(&brp, key, Bins::All)];
client.batch(&bp, &mut ops).await?;
if let Some(record) = ops[0].record() { /* .. */ }
```

A row the server answered `KeyNotFound` or `FilteredOut` is a failed row
(`result_code()` reports the code, `error()` is set, `record()` is `None`),
and the batch call itself still succeeds. An `Err` from `batch` is the first
whole-node failure; every row that was not answered carries that failure.
`batch_foreach` delivers rows to a callback as they arrive.

The sync client's `batch` has the same new signature.

### Client internals that were reachable

- `Client::cluster` is private. Use `Client::nodes()`, `node_names()`,
  `get_node(name)`, `random_node()` and `cluster_name()`; the cluster's own
  methods (`add_seeds`, `update_partitions`, `close`, ...) are not available.
- The `Node` methods that drive the tend loop (`refresh`, `update_partitions`,
  `get_connection`, `close`, ...) and the `Txn` state mutators (`on_write`,
  `clear`, ...) are crate-private. The getters stay. Set the timeout at
  construction with `Txn::with_timeout(self, d)`. `Txn::set_state` (a test
  hook) and `Txn::set_timeout(&mut self, d)` remain public but hidden from the
  documentation, for language bindings.
- `Client::is_strong_consistency(namespace)` is a documented API: whether the
  namespace is strong-consistency (`None` when it is not in the partition map).
- `PartitionFilter`'s `done` and `retry` fields are private; use `done()` and
  the constructors. `partitions` and `query::PartitionStatus` stay reachable
  but hidden from the documentation: they exist for language bindings that
  rebuild a cursor, and are not part of the supported API.
- `BatchPolicy.filter_expression` is gone. Set `base_policy.filter_expression`,
  as on every other policy; that is the field the batch encoder reads.
- `EqFilterValue`, `RangeFilterValue`, `MapLike` and `Task` are sealed. Your
  code can use them, but it cannot implement them for its own types.
- The static `CITRUSLEAF_EPOCH` is the function `citrusleaf_epoch()`. The
  constant `CITRUSLEAF_EPOCH_UNIX_SECS` gives the same instant in Unix seconds.
- Every expression and operation builder is `#[must_use]`. A builder whose
  result is dropped now gives a compiler warning.

### Server-defined enums are non-exhaustive

`ResultCode`, `ClientResultCode`, `ErrorKind`, `PrivilegeCode` and `Value`
carry `#[non_exhaustive]`: the server defines these sets and they grow with
server releases, so a `match` on one of them needs a `_` arm, and the arm has a
true meaning (an unknown result code, a privilege this client has no name for,
an error of a kind it does not classify). `ResultCode`, `ClientResultCode`,
`PrivilegeCode` and `Value` also carry an explicit `Unknown` variant with the
raw value; a role listing from a newer server reports a privilege this client
has no name for as `PrivilegeCode::Unknown(code)` instead of failing.

The client-side sets stay exhaustive on purpose: `AuthMode`, `Replica`,
`QueryDuration`, `ReadTouchTtl`, `IndexType`, `CollectionIndexType`, `UdfLang`,
`CommandType`, `TxnState`, `CommitStatus`, `AbortStatus`, `CommitErrorType` and
`task::Status`. A new variant in one of these changes what every caller must
handle, so it is a breaking change that fails your build rather than a case a
`_` arm can guess at.

### Policies

`ClientPolicy`:

| 2.x | 3.0 |
|---|---|
| `tls_config: Option<rustls::ClientConfig>` | `tls_policy: Option<TlsPolicy>`; `TlsPolicy::new(config)` or `config.into()`, where `config` is a `rustls::ClientConfig` or an `Arc` of one; `TlsPolicy.config` is the `Arc` |
| `rack_ids: Option<HashSet<usize>>` | `rack_ids: Option<Vec<usize>>`, in order of preference |
| `timeout` default 30 000 ms | default 1 000 ms; also the fallback for the new `connect_timeout` (default 0) |
| `idle_timeout` default 30 000 ms | default 0, which disables the idle check |
| — | `login_timeout` (default 5 000 ms), `connect_timeout`, `config_interval`, `seed_only_cluster`, `custom_client_id`, buffer-pool settings |

`BasePolicy`:

| 2.x | 3.0 |
|---|---|
| `consistency_level: ConsistencyLevel` (`ConsistencyOne`, `ConsistencyAll`) | `read_mode_ap: ReadModeAp` (`One`, `All`) for AP namespaces, plus `read_mode_sc: ReadModeSc` (`Session`, `Linearize`, `AllowReplica`) for strong-consistency namespaces |
| — | `txn`, `use_compression`, `compression_threshold`, `sleep_multiplier`, `error_detail_verbosity`, `populate_positional_results` |
| `replica` on `ReadPolicy`, `QueryPolicy`, `BatchPolicy` | `base_policy.replica` on every policy, writes included; a write with `Sequence` or `PreferRack` fails over to the next replica on retry |

`ConsistencyLevel` is removed from the crate root; `ReadModeAp`, `ReadModeSc`,
`TlsPolicy`, `TxnVerifyPolicy` and `TxnRollPolicy` are exported there. The
`Policy` trait is not: read the fields on `BasePolicy` instead of calling its
getters.

Policies remain plain structs with public fields and no `#[non_exhaustive]`.
Build them from `Default`, by mutation or with struct-update syntax
(`WritePolicy { expiration: Expiration::Seconds(60), ..WritePolicy::default() }`).
Fields are added in minor releases, so a literal that names every field is not
a supported way to build a policy.

### Queries

| 2.x | 3.0 |
|---|---|
| `Statement.filters: Option<Vec<Filter>>`, `set_filter(f)` | `Statement.filter: Option<Filter>`, `set_filter(f)`; the server accepts one filter per query, which is all the old list ever allowed |
| `Statement.aggregation` public field | private; `set_aggregate_function` is unchanged |
| `filter_expression()` on `BasePolicy`, `WritePolicy`, `QueryPolicy`, `BatchPolicy` returned `&Option<Expression>` | returns `Option<&Expression>` |
| `int_bin("a".to_string())`, `string_val(s.to_string())`, `Bin::new("a".to_string(), v)` | the name parameters are `impl Into<String>`: `int_bin("a")`, `Bin::new("a", v)`; the old spelling still compiles, but `int_bin("a".into())` no longer infers and becomes `int_bin("a")` |
| operation builders, `Filter` constructors and `Statement::new` took `&str` | `impl Into<String>`; a `String` can now be passed without borrowing |
| `Key::new<S>(ns: S, set: S, key)`, one string type for both | `Key::new(ns: impl Into<String>, set: impl Into<String>, key)`; still returns `Result` because unsupported user-key types are rejected |
| `Key::key_with_digest::<S>(ns: String, set: Option<String>, key: Option<Value>, digest) -> Result<Key>` | `Key::with_digest(ns, set, key, digest) -> Key`; an empty set name means no set |
| `Client::get<T: Into<Bins> + Send + Sync + 'static>` | `bins: impl Into<Bins>`; a borrowed slice of names no longer needs `Bins::from(..)` first |
| `execute_udf(.., server_path, function_name, args: Option<&[Value]>)`, `query_aggregate(.., function_args: Option<&[Value]>)`, `query_execute_udf(.., args: Option<&[Value]>)`, `Statement::set_aggregate_function(.., Option<&[Value]>)` | `args: &[Value]`; pass `&[]` for no arguments. The single-record parameter is `package_name` |
| `BatchOperation::udf(policy, key, udf_name, function_name, args: Option<Vec<Value>>)` | `BatchOperation::udf(policy, key, package_name, function_name, args: impl Into<Vec<Value>>)`; a `Vec`, an array or `[]` |
| `BatchOperation::write(.., ops: Vec<Operation>)`, `read_ops`, `Statement::set_operations(Vec<..>)`, `Operation::context(Vec<CdtContext>)`, `Filter::context(Vec<..>)` | `impl Into<Vec<_>>`: a `Vec`, an array or a slice of clonable items |
| `Client::batch_foreach(policy, ops: Vec<BatchOperation>, hook)` | `ops: &mut [BatchOperation]`, like `batch`; the rows carry their results after the call as well as being handed to the hook |
| path and expression builders took `ctx: impl AsRef<[CdtContext]>` | `ctx: &[CdtContext]`, like every other builder; `&path` still works because `Path` derefs to the slice |
| `query_operate(policy, statement, ops: &[Operation])` | `query_operate(policy, statement)` after `statement.set_operations(ops)`; a statement without operations is `ParameterError` |
| `Statement::set_aggregate_function(..)` | hidden from the documentation and takes `&[Value]`; Rust code passes the package, function and arguments to `query_aggregate` / `query_execute_udf` instead |
| `key.namespace`, `key.set_name`, `key.user_key`, `key.digest` (public fields) | `key.namespace()`, `key.set_name()`, `key.user_key()` (`Option<&Value>`), `key.digest()` (`[u8; 20]`); keys are built only through `Key::new` and `Key::with_digest` |
| `Sampler { range, threshold }` public fields | `range()` / `threshold()`; build with `Sampler::new`, `all`, `never`, `probability` |
| `CdtContext { id, flags, value }` public fields, `LoopVarPart(pub i64)` | private; use the `ctx_*` builders, and `LoopVarPart::{MAP_KEY, VALUE, INDEX}` or `from_bits` |
| `recordset.partition_filter().await`, `handle.partition_filter().await` | plain methods, no `.await` |
| `Value::particle_type()` | crate-private; it was the wire code, never meaningful to callers |
| `ClientPolicy::set_auth_mode(..) -> Result<()>` | returns nothing; it cannot fail. A password bcrypt refuses is reported by `Client::new` |
| `RecordMapper::id(&self) -> Value` (the derive panicked on an unconvertible key) | `-> Result<Value>` |
| `i64::try_from(value)` and the other `TryFrom<Value>` impls erred with a `String` | they err with the crate `Error` (`InvalidArgument`) |
| `as_eq!`, `as_range!`, `as_contains!`, `as_contains_range!`, `as_within_region!`, `as_within_radius!`, `as_regions_containing_point!` | removed (they could not compile outside the crate); `Filter::equal`, `range`, `contains`, `contains_range`, `geo_within_region`, `geo_within_radius`, `geo_contains` |
| `expressions::device_size()`, `expressions::memory_size()` | removed; `expressions::record_size()` (server 7.0+) |
| `MapPolicy::new(order, MapWriteMode::Update)`, `MapPolicy::new_with_flags(order, flags)`, `MapWriteMode::{UpdateOnly, CreateOnly}` | `MapPolicy::new(order, MapWriteFlags::DEFAULT)`, `MapPolicy::new(order, flags)`, `MapWriteFlags::{UPDATE_ONLY, CREATE_ONLY}`; `new_with_flags_and_persisted_index` is `with_persisted_index`. `MapWriteMode` is removed |
| `Filter::geo_within_region_cit(bin, region, cit)` and the other five `geo_*_cit` constructors | `Filter::geo_within_region(bin, region).collection_type(cit)`; `collection_type` chains on any filter |

### Acronyms in identifiers

Acronyms are `UpperCamelCase` words. Names that existed in 2.x or in the 3.0
alphas:

| before | 3.0 |
|---|---|
| `BatchUDFPolicy` | `BatchUdfPolicy` |
| `UDFLang` | `UdfLang` |
| `ReadModeAP`, `ReadModeSC` | `ReadModeAp`, `ReadModeSc` |
| `ReadTouchTTL` | `ReadTouchTtl` |
| `HLLPolicy`, `HLLWriteFlags`, `ToHLLWriteFlagsBitmask` | `HllPolicy`, `HllWriteFlags`, `ToHllWriteFlagsBitmask` |
| `Value::GeoJSON`, `Value::HLL` | `Value::GeoJson`, `Value::Hll` |
| `AuthMode::PKI` | `AuthMode::Pki` |
| `PrivilegeCode::UDFAdmin`, `SIndexAdmin`, `ReadWriteUDF` | `UdfAdmin`, `SindexAdmin`, `ReadWriteUdf` |
| `ResultCode::XDRKeyBusy` | `ResultCode::XdrKeyBusy` |
| `QueryDuration::LongRelaxAP` | `QueryDuration::LongRelaxAp` |
| `ExpType::{NIL, BOOL, INT, STRING, LIST, MAP, BLOB, FLOAT, GEO, HLL}` | `ExpType::{Nil, Bool, Int, String, List, Map, Blob, Float, Geo, Hll}` |
| `RegexFlag::{NONE, EXTENDED, ICASE, NOSUB, NEWLINE}` enum, `regex_compare(regex, flags: i64, bin)` with `RegexFlag::ICASE as i64` | `RegexFlags` with the same constants, combined with `\|`; `regex_compare(regex, flags: RegexFlags, bin)` |

### Flags and return types

Every flag set in the operation and expression builders is one shape: a
newtype with SCREAMING constants, combined with `|`. `bits()` gives the raw
value and `from_bits(raw)` accepts one, so a flag the server supports before
this client names it can still be sent.

| 2.x / 3.0 alphas | 3.0 |
|---|---|
| `ListPolicy::new_with_flags(order, vec![ListWriteFlags::AddUnique, ListWriteFlags::NoFail])` | `ListPolicy::new(order, ListWriteFlags::ADD_UNIQUE \| ListWriteFlags::NO_FAIL)` |
| `HllPolicy::new_with_flags([HllWriteFlags::CreateOnly, HllWriteFlags::NoFail])` | `HllPolicy::new(HllWriteFlags::CREATE_ONLY \| HllWriteFlags::NO_FAIL)` |
| `BitPolicy::new(BitwiseWriteFlags::CreateOnly as u8 \| BitwiseWriteFlags::NoFail as u8)` | `BitPolicy::new(BitwiseWriteFlags::CREATE_ONLY \| BitwiseWriteFlags::NO_FAIL)` |
| `MapPolicy::new_with_flags(order, flags: u8)`, `MapWriteFlags` a module of `u8` constants | same call, `flags: MapWriteFlags` |
| `write_exp(bin, exp, vec![ExpWriteFlags::AllowDelete, ExpWriteFlags::PolicyNoFail])` | `write_exp(bin, exp, ExpWriteFlags::ALLOW_DELETE \| ExpWriteFlags::POLICY_NO_FAIL)` |
| `read_exp(bin, exp, ExpReadFlags::EvalNoFail)` | `read_exp(bin, exp, ExpReadFlags::EVAL_NO_FAIL)` |
| `bitwise::resize(bin, size, Some(BitwiseResizeFlags::FromFront), &policy)` | `bitwise::resize(bin, size, BitwiseResizeFlags::FROM_FRONT, &policy)`; `None` is `DEFAULT` |
| `lists::sort(bin, ListSortFlags::DropDuplicates)` | `lists::sort(bin, ListSortFlags::DESCENDING \| ListSortFlags::DROP_DUPLICATES)` |
| `ListPolicy.flags: u8`, `HllPolicy.flags: i64`, `BitPolicy.flags: u8`, `MapPolicy.flags: u8` | the typed flag set |
| `StringWriteFlags(raw)`, `SelectFlag(raw)` (public field) | `StringWriteFlags::from_bits(raw)`; the field is private |
| `ToListWriteFlagsBitmask`, `ToHllWriteFlagsBitmask`, `ToExpWriteFlagBitmask`, `ToExpReadFlagBitmask` | removed |

`ListReturnType` and `MapReturnType` are newtypes with selector constants and
an `inverted()` method; the `Inverted` variant, the `InvertedListReturn` /
`InvertedMapReturn` wrappers and the `ToListReturnTypeBitmask` /
`ToMapReturnTypeBitmask` traits are gone, and the builders take the return
type by value. Selectors are numbers, not bits, so there is no `|` on them.

| 2.x / 3.0 alphas | 3.0 |
|---|---|
| `ListReturnType::Values`, `MapReturnType::KeyValue`, … | `ListReturnType::VALUES`, `MapReturnType::KEY_VALUE`, … |
| `InvertedListReturn(ListReturnType::Values)` | `ListReturnType::VALUES.inverted()` |
| `InvertedMapReturn(MapReturnType::KeyValue)` | `MapReturnType::KEY_VALUE.inverted()` |

### Values and records

- `Value::OrderedMap` holds an `IndexMap` (insertion order) instead of a
  `BTreeMap`. The `BTreeMap` variant is `Value::SortedMap`. `From<BTreeMap>`
  produces `SortedMap`, `From<IndexMap>` produces `OrderedMap`. `as_ord_map!`
  builds an `IndexMap`; use `as_sorted_map!` for key order. Every map-taking
  API accepts all three through `MapCollection`. `IndexMap` is re-exported at
  the crate root.
- `Value::Unknown(particle_type, bytes)` carries a particle type the client
  does not interpret. Exhaustive matches on `Value` need an arm for it and for
  `SortedMap`.
- `From<Value> for i64` is `TryFrom<Value>` and `TryFrom<&Value>`, and both
  fail with the crate `Error` (`InvalidArgument`): `let n: i64 = value.into()`
  becomes `let n = i64::try_from(&value)?`.
- `From<u64> for Value` panics on a value above `i64::MAX`; 2.x cast it to
  `i64` silently. Serializing `Value::Infinity`, `Value::Wildcard` or
  `Value::MultiResult` is a serde error instead of a panic.
- `Record::bins` is an `IndexMap<String, Value>` in the server's return order,
  not a `HashMap`. `Record` has a new `results: Option<Vec<Value>>` field:
  the per-operation results of an `operate` call in request order, `None`
  on every other path.
- An `operate` keeps a write's `Value::Nil` answer in `Record::bins`, on the
  single-key path as on the batch path. A bin written and then read in one
  call holds `Value::MultiResult([Nil, …, value])` in op order, not the bare
  value: `[put, add, get_bin]` on `count` gives `[Nil, Nil, 42]` where 2.x
  gave `42`. A write-only operate reports each written bin as `Nil` where 2.x
  returned no bins. Read the op's answer at its index in `Record::results`,
  or take the last element of the bin's `MultiResult`. An op that names no
  bin (`touch`, `get_header`) answers in `results` only and never creates a
  nameless bin.

### Sync client

- Sixteen methods that were declared `pub async fn` in 2.x are blocking
  `pub fn` in 3.0 and no longer take `.await`: `set_xdr_filter`,
  `create_index_on_bin`, `create_index_using_expression`, `create_user`,
  `drop_user`, `change_password`, `grant_roles`, `revoke_roles`,
  `query_users`, `create_role`, `query_roles`, `drop_role`,
  `grant_privileges`, `revoke_privileges`, `set_allowlist`, `set_quotas`.
- The wrapper now mirrors the async client method for method, including
  transactions, metrics and `new_with_config`.
- `tls` needs `rt-tokio` with the blocking client too; the async-std flavour
  has no TLS.

- The task-returning methods (`create_index*`, `drop_index`, `register_udf*`,
  `remove_udf`, `query_operate`, `query_execute_udf`) return
  `aerospike_sync::Task<T>`, whose `wait_till_complete(timeout)` and
  `query_status()` block; `into_inner()` gives the asynchronous task back.
- `batch_foreach` takes a plain `Fn(usize, &BatchRecord) -> bool` instead of a
  future-returning closure.
- `query_foreach` exists and returns `aerospike_sync::QueryHandle`, whose
  `wait()` blocks; `cancel`, `is_active` and `partition_filter` are as on the
  asynchronous handle.


### Behaviour changes without an API change

- `Client::new` returns once the cluster has converged and the partition map
  is populated; `close()` stops the tend loop immediately.
- `Client::query_operate` and `query_execute_udf` treat `KEY_NOT_FOUND` from
  a node as "set absent on this node" and succeed.
- A batch that times out before anything reached the wire no longer marks its
  rows in doubt; in-doubt follows the failure's own flag.
- `ClientPolicy.rack_ids = Some(vec![])` is rejected at validation instead of
  enabling rack awareness with no rack to prefer.
- Default policy values are aligned with the Java client (see the tables
  above for the ones that changed), with four deliberate exceptions:
  `max_conns_per_node` 256 (Java 100); `idle_timeout` 0 disables idle reaping
  (Java trims to `min_conns_per_node` after 55 s); `AdminPolicy.timeout` 0
  falls back to 3 s (Java: no timeout); `QueryPolicy.record_queue_size` 1024
  (Java 5000).
- A write command that fails on the client after its request was sent is
  always in doubt. 2.x marked only timeouts and connection failures.
- An `operate` whose operations are all reads now routes like a read: the
  policy's `replica` and `read_mode_sc` select the node, as for `get`. 2.x sent
  every `operate` to the master.

### New in 3.0

No migration is needed for these; see the changelog for details.

- `Value` always hashes, so any value can go in a `HashSet` or key a client-side
  map; a map with a key the server does not accept (anything but an integer, a
  string or a blob) fails with `InvalidArgument` when encoded, where 2.x panicked
  while hashing. `Value::is_valid_map_key` tells in advance.
- `Replica` is exported at the crate root; `Record::expiration()` returns the
  raw server stamp; under `dynamic-config` the section types
  (`config::ReadPolicyConfig`, `WritePolicyConfig`, …) are public, so a custom
  `ConfigProvider` can build a `ConfigDocument` itself.
- Derives: `Key: Hash`; `PartitionFilter: Clone` (an independent cursor);
  `Copy` on `GenerationPolicy`, `CommitLevel`, `RecordExistsAction`,
  `QueryDuration`; `PartialEq` on every policy (`TlsPolicy` compares its
  config by identity) and on `Record`, `Statement`, `Filter`; `UdfLang` is
  `Copy + Eq + Hash`; `Bins` converts from `Vec<String>`, `Vec<&str>` and
  `&[String]`.
- `Client` (and the blocking `aerospike_sync::Client`) implements `Clone`.
  A clone shares the cluster, its connection pools and its background tasks,
  so pass clones to tasks instead of wrapping the client in an `Arc`;
  `close()` shuts the shared cluster down for every clone.

- Multi-record transactions (`Txn`, `Client::commit`, `Client::abort`) and
  strong-consistency read modes.
- Metrics (`Client::enable_metrics`, `MetricsPolicy`), dynamic configuration,
  `Client::info`, `Client::server_cluster_name`.
- Object mapping (`RecordMapper` derive, `ToValue`/`FromValue`, serde to
  `Value`).
- CDT path expressions, string operations and expressions, AEL filter
  expressions, `query_explain`, `query_foreach`, `query_aggregate` (behind
  `lua`), set indexes, integer indexes.
- `TlsPolicy::for_login_only`, `PartitionFilter` serialization, extended
  server error detail.
