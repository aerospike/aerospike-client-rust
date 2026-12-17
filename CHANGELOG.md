# Changelog

## [3.1.0]

To upgrade from 3.0, see the [migration guide](https://github.com/aerospike/aerospike-client-rust/blob/v3/MIGRATION.md#30-to-31).

* **New Features**
  * [CLIENT-6006] `PrivilegeCode::BackupAdmin` (`backup-admin`, code 5) and
    `PrivilegeCode::RestoreAdmin` (`restore-admin`, code 6): the global backup and restore
    administration privileges of server 8.2.1. Until backup and restore are generally available, a
    server reports them only when it starts with `--preview backup-restore`.
  * `Vector`: vector bins with `float16`, `int32`, `float32` or `float64` elements, and the
    vector-distance expressions `euclidean_squared_distance`, `dot_product` and
    `cosine_similarity`. Server 8.2.1 on every node. `Vector::wire_bytes` and
    `Vector::from_wire_bytes` convert to and from the stored form. `Vector::float16_from_f32` and
    `Vector::float16_as_f32` convert `float16` elements to and from `f32`.
  * `Error::message` returns the bare text that the error was built with. It does not add the
    result code, node, cause chain and kind prefix that `base_message` and `Display` add. Use it to
    embed the text in another message.
  * Top-K queries: `Statement::set_order_by`, `then_order_by` and `set_top_k` return the best `k`
    records by one or two bins. Every node ranks its own records, and the client merges them.
    Server 8.2.1 on every node. Example `query_vector_top_k`.
  * [CLIENT-5737] Pluggable seed discovery. Set `ClientPolicy::seed_candidate_provider` to a
    `discovery::SeedCandidateProvider`, and the client merges its hosts with the static seeds as
    `discovery_merge_policy` sets. The built-in providers are `static` (the default), `dns` (A,
    AAAA or SRV records) and `aws-tags` (EC2 instances by tag, with the new `discovery-aws`
    feature, on by default). `Client::seeds` reports the current seed list. See the `discovery`
    module.
  * [CLIENT-5737] Pluggable address translation. Set `ClientPolicy::address_translator` to a
    `discovery::AddressTranslator`, and the client applies it to every address that a server
    advertises. The built-in translators are `static-map` (the default, over `ip_map`),
    `port-map` and `pass-through`. `translation_on_miss` decides what a miss does: `PassThrough`
    (the default) connects the advertised address, and `Strict` refuses it. New client result
    codes: `TranslationMiss` (-25), `TranslationCollision` (-26) and `SeedDiscoveryFailed` (-27).
  * [CLIENT-5737] YAML configuration (`dynamic-config`) for discovery and translation: the keys
    `static.client.ip_map` and `static.client.use_services_alternate`, and the blocks
    `static.client.discovery` and `static.client.translation` (schema version `1.2.0`). A name
    registered with `ClientPolicy::register_seed_candidate_provider` or
    `register_address_translator` selects a custom provider or translator. The client now reads
    the file before it seeds the cluster, so these keys control the first connection.
  * [CLIENT-5976] Discovery execution modes, as in the Java client (CLIENT-5871):
    `ClientPolicy::discovery_execution_mode` and `ClientPolicy::discovery_refresh_timeout`
    (10000 ms). In `Thread` mode, the default, a background task of the client refreshes the
    provider, so a slow provider does not stop the tend. In `Tend` mode, the tend task refreshes
    it, as before. The client used to refuse the YAML keys `execution_mode` and
    `refresh_timeout_ms`. A file that sets them now loads.
  * [CLIENT-5737] Discovery test tiers and CI workflows, as in the Java client: the shared
    conformance fixtures (`tests/conformance.rs`), the L2 topology rows behind Toxiproxy
    (`tests/discovery_l2.rs`) and TLS certificate name matching (`tests/tls_matching.rs`). Each
    tier skips itself without its environment. See `tests/discovery/README.md`.

* **Improvements**
  * [CLIENT-5963] A seed or peer hostname that resolves to several addresses (a PrivateLink
    endpoint has one per zone) no longer costs a full connect timeout for each unreachable address.
    The client connects the addresses a step apart and validates the first one that connects. See
    `ClientPolicy::connect_timeout`.
  * [CLIENT-6068] A peer that accepted a connection and then stalled held the tend for the login
    timeout. For a peer hostname with five addresses or more, the client connected the last
    addresses too late, or never. The validation of a peer in the tend now ends within the tend
    interval, and the client spaces the addresses over that interval. A peer that needs more time
    still joins, because a retry outside the tend keeps the full connect and login timeouts.
  * A seed or a node that accepted a TLS connection and never answered the handshake held the
    tend, and `Client::close`, while the connection stayed open. The TLS handshake now ends by the
    connect timeout, which it shares with the TCP connect.
  * [CLIENT-5963] When a node reached through a hostname fails three tends in a row, the client now
    tries the node on another address of that name, one address per tend. This replaces the earlier
    move, which waited for five failures and needed a peer list to name the node.
  * [CLIENT-5922] A scan or query no longer sets up a status entry for every partition before it
    reads a record. A query over all 4,096 partitions that returns few records now uses much less
    memory. The serialized cursor is unchanged.
  * [CLIENT-5919] Batch rows can share one operation list. `BatchOperation::write` and
    `read_ops` take `impl Into<Arc<[Operation]>>`: pass a clone of one `Arc<[Operation]>` for
    every key that runs the same operations. A `Vec`, an array or a slice still works, with one
    copy per row.

* **Changes**
  * [CLIENT-6049] Pluggable discovery now follows PRD v35 and tech spec v25, as the Java client
    does since CLIENT-6033:
    * The client reads `static.client.discovery.dns.record_type` in any case. It used to accept
      only `a` and `srv`.
    * Under `use_services_alternate`, a node with no alternate address now gives code -28
      (`ClientResultCode::AlternateAddressMissing`), not -1.
    * A provider other than `static` whose first answer is empty, or an error, now fails
      construction with `SeedDiscoveryFailed` (-27) when the merge policy leaves no seed. The
      client used to start with no node.
    * `TranslationMissMode::Strict` now applies to the seeds too. A strict configuration must map
      its seeds, or construction fails with `TranslationMiss` (-25).
    * In tend mode, the client no longer cancels a refresh that runs past
      `discovery_tend_refresh_deadline`. The refresh holds the tend until it returns, and the
      client publishes its answer. After three overruns in a row, the client disables the
      provider and now keeps the list that the provider published last.
  * [CLIENT-5975] Under `SeedMergePolicy::Replace`, an empty answer from a periodic refresh now
    empties the seed list, as the tech spec requires. The client used to keep the previous list.
    `Merge` and `DiscoveryOnly` still leave the static seeds.
  * [CLIENT-5976] A provider that needs periodic refresh now runs in thread mode by default. For
    the earlier behavior, set `discovery_execution_mode` to `DiscoveryExecutionMode::Tend`. The
    `aws-tags` provider runs in thread mode only, and its default `timeout` is now 5000 ms (was
    80 ms). `Builder::init_timeout`, `init_timeout()` and the YAML key `init_timeout_ms` are gone.
    The default `dns` timeout is 2000 ms in thread mode and 80 ms in tend mode.
  * [CLIENT-5975] `SeedCandidateProvider::supports_deadline` is optional and defaults to `false`.
    Only a provider in tend mode must return `true`.
  * [CLIENT-5975] A host with an empty name or port 0 in the answer of a provider now fails the
    whole refresh, and the client keeps the previous list. A translator answer with port 0 counts
    as a miss.
  * [CLIENT-5862] `max_retries = 0` on a query or scan now means one attempt and no retry, as for
    the other commands and in the Java and Go clients. It used to mean unlimited retries. For that
    behavior, set a large `max_retries` with a `total_timeout`. The default, 5, is unchanged.
  * `Client::new` with `fail_if_not_connected` now fails with `Peers not reachable: <host> <port>, ...`
    when the seeds left exactly one node and the client could not reach another host it tried, as
    the Java client does. Before, a seed reached through an endpoint that does not front its peers
    gave a one-node cluster.
  * `use_services_alternate` now expects every node to advertise an alternate address. A seed
    without one that names peers fails construction (with `fail_if_not_connected`) with
    `ErrorKind::AlternateAddressMissing`. Otherwise the client would see a one-node cluster that
    looks healthy. The client still connects a lone seed without one, with a warning.
  * A seed name that resolves to several addresses now keeps the address that answered as the
    primary host of the node. Before, the client used the first resolved address, also when that
    address had refused the connection.
  * `ClientPolicy` gained `seed_candidate_provider`, `address_translator`, `translation_on_miss`,
    `discovery_execution_mode`, `discovery_refresh_interval`, `discovery_refresh_timeout`,
    `discovery_tend_refresh_deadline`, `discovery_merge_policy` and,
    under `dynamic-config`, `discovery_registry`. `config::StaticConfig` gained `client_discovery`.
    This does not affect code that builds either with struct-update syntax from `Default`.

* **Bug Fixes**
  * [CLIENT-6096] Over TLS 1.3, the client reported a write in doubt when the server had refused the
    client certificate (for example, a certificate on its `cert-blacklist`). The server never read
    the write. When the client presents a certificate over TLS 1.3 and no login follows, it now
    confirms each new connection with one info request, so the refusal fails the open. See
    `TlsPolicy`. `tests/tls/run_tls13.sh` runs the TLS 1.3 checks.
  * [CLIENT-6075] `Client::new` panicked when `ClientPolicy::buffer_pool_max_size` was above
    `1 << 62`.
  * [CLIENT-6076] A compressed reply made the connection give up its pooled buffer, and the client
    never returned that allocation to the pool. The inflated reply now uses a pooled buffer.
  * [CLIENT-6077] With the buffer pool on, a command just under
    `ClientPolicy::buffer_reclaim_threshold` could grow the connection's own buffer past the
    threshold, and the connection then reallocated it on later commands. With the default of 64 KiB,
    this affected commands of 32 KiB to 64 KiB.
  * [CLIENT-6078] With the buffer pool on and `buffer_reclaim_threshold` under 1024, a connection
    reallocated its buffer on every command.
  * [CLIENT-6079] `Client::new` panicked when `ClientPolicy::conn_pools_per_node` was 0. The client
    now takes zero as one pool.
  * [CLIENT-6080] `Client::new` panicked when `ClientPolicy::max_conns_per_node` was very large,
    such as `usize::MAX`. At the other end, `max_conns_per_node = 0` built a client whose every
    command waited for its full timeout. `Client::new` now refuses 0 with an `InvalidArgument`
    error.
  * [CLIENT-6081] A background open that never finished (its task panicked, or the runtime dropped
    it) kept its place under `ClientPolicy::opening_connection_threshold` for good. Enough of them
    stopped every node from opening connections in the background.
  * [CLIENT-6100] Every tend read the peers list of every node, also when no peers generation had
    changed. A tend now reads the peers lists only when they can have changed. On a stable cluster,
    this saves one info request per node on each tend.
  * [CLIENT-6101] Under `ClientPolicy::seed_only_cluster`, with one seed unreachable, every tend
    emptied the alias map and left the connected seeds without aliases. On any cluster, the client
    also gave aliases to a node that the cluster did not take, which kept that node and its tend
    connection alive.
  * [CLIENT-6102] Under `ClientPolicy::seed_only_cluster`, a seed whose address started to answer as
    another node (a server replaced behind the address) stayed as an inactive node for the life of
    the client, and the client never connected the new node.
  * [CLIENT-6103] A `seed_only_cluster` could hold more nodes than it has seeds when one seeding
    pass found several new nodes at once.
  * [CLIENT-6104] A node removed from the cluster stayed in the partition map until another node
    claimed each of its partitions. So `Client::new` could take the map for complete while some
    partitions had no node, and the map kept the removed node alive.
  * [CLIENT-6105] The client accepted a `replicas` reply that declared more replicas than it carried
    bitmaps for. It now refuses such a reply and reads the map again on the next tend.
  * [CLIENT-6106] `Cluster::aliases` could lose the address of a node in the cluster when a server
    restarted under a new node id on the same address.
  * [CLIENT-6109] With `timeout_delay`, a connection whose background drain never finished (its task
    panicked, or the runtime dropped it) kept its place in the pool. The node could then open one
    connection less for the life of the client.
  * [CLIENT-6110] A pooled connection could stay open past `ClientPolicy::idle_timeout` behind a
    fresher one. The idle deadline now counts from the return of the connection to the pool.
  * [CLIENT-6111] A node removed from the cluster closed only its idle connections. A connection that
    was in use, or that opened in the background, went back into the pool of the removed node and
    stayed open. The client now closes such a connection when it comes back.
  * [CLIENT-6112] A `seed_only_cluster` that was short of one seed validated all of its seeds on every
    tend, with a new connection to each. It now validates only the seeds that it is short of. It
    still validates a seed given by hostname on every tend.
  * [CLIENT-6113] The client did not call `AddressTranslator::on_cluster_view_changed` for a node
    that joined from the seeds after construction. Examples are a seed of a `seed_only_cluster` that
    started late, and the nodes of a cluster that had lost every node and was seeded again. The
    client now calls it for every tend that changes the node list, once per tend.
  * [CLIENT-6119] A reply that declared a value shorter than its type (an integer of fewer than 8
    bytes, for example) made the client panic. The client now checks every read of a reply. A
    reply cut short, or with a wrong length, fails its command with `BadResponse`.
  * [CLIENT-6120] A reply with lists or maps nested very deep ended the process with a stack
    overflow. Nesting deeper than 128 levels is now a `BadResponse`.
  * [CLIENT-6121] A query, scan or batch row whose digest field was not 20 bytes made the client
    panic. It is now a `BadResponse`.
  * [CLIENT-6122] A field of length 0 in a reply to `query_users`, `query_roles` or the command that
    adds keys to a transaction made a debug build panic. A release build read the wrong bytes. It
    is now a `BadResponse`.
  * [CLIENT-6123] A single-record reply that declared a size smaller than its header made a debug
    build panic, and a release build returned a misleading error. It is now a `BadResponse`.
  * [CLIENT-6124] A read, operate or UDF reply with a corrupt field section could return a record
    made of the wrong bytes. It is now a `BadResponse`.
  * [CLIENT-6127] A get, an exists and a read-only operate never sent `BasePolicy::read_mode_sc`.
    On a strong-consistency namespace, they ran as `Session` reads whatever the policy asked. The
    client now sends the read mode. On an AP namespace, the server now refuses a `Linearize` get
    with `UnsupportedFeature`. Such a get used to succeed there.
  * [CLIENT-6128] The client checked the 15-byte limit on bin names only in a put and a get. In
    other commands, a name past 255 bytes went out with its length cut to one byte. The client now
    refuses every bin name longer than 15 bytes with `InvalidArgument` before it sends anything.
  * [CLIENT-6129] A batch row with more than 65535 operations or bin names went out with its count
    cut to 16 bits, and the server misread the rows after it. The client now refuses such a row
    with `InvalidArgument`.
  * [CLIENT-6130] `BatchWritePolicy::generation` and `BatchDeletePolicy::generation` above 65535
    went out cut to 16 bits, so a row could apply to a record of the wrong generation. The client
    now refuses such a value with `InvalidArgument`.
  * [CLIENT-6131] With `use_compression` set, the commands that verify, roll and close a
    transaction, and that add keys to its monitor, were malformed. They are now correct.
  * [CLIENT-6132] An admin command larger than 1024 bytes (a long password, token, user or role
    name, or a role with many privileges) made the client panic. Such a command now works.
  * [CLIENT-6133] An admin command with more than 255 roles or privileges, or with a role,
    namespace or set name longer than 255 bytes, went out with its count or length cut to one
    byte. The client now refuses it with `InvalidArgument`.
  * [CLIENT-6139] A read with `Replica::MasterProles` could fail with an invalid-node error while
    an active replica was in the map. In a test with one of two replicas closed, about one read in
    eight failed. A read now tries the replicas in turn.
  * [CLIENT-6140] A call that goes to any node (an info command, a UDF or index call, a read with
    `Replica::Random`) could fail with "No active node" while the cluster had one. The call now
    asks each node once.
  * [CLIENT-6142] A single-record command with `max_retries` set to `usize::MAX` failed before its
    first try. That value now means retries until the total timeout.
  * [CLIENT-6143] The first retry after a wait for a connection (an empty pool) did not sleep and
    did not move to the next replica. So a write that a node refused went to the same node again
    at once. It is now a retry like any other.
  * [CLIENT-6144] A batch whose `sleep_between_retries` was longer than its remaining time slept
    until its total timeout. It now returns a timeout at once, as a single-record command does.
  * [CLIENT-6145] The error of a batch that reached its total timeout during a try had no cause and
    no try count. It now has `iteration()` and the failures of its tries in the cause chain.
  * [CLIENT-6146] A try that started shortly before the deadline of a single-record command waited
    a full socket timeout past it. Each read of an answer in several parts also got the full time
    again. The total timeout now bounds every read of the answer.
  * [CLIENT-6147] An error kept the failure of every try, so a batch retried many times could
    overflow the stack when its error was dropped. An error now keeps the failures of the last 32
    tries. `iteration()` still counts every try.
  * [CLIENT-6148] A call retried with no `sleep_between_retries`, whose tries failed without I/O,
    kept its runtime thread until it ended. Such a retry now yields to the runtime first.
  * [CLIENT-6149] With `sleep_multiplier` above 1, the client cut a `sleep_between_retries` longer
    than 60 s to 60 s after the first retry. A sleep is now never shorter than the sleep before
    it.
  * [CLIENT-6151] A write sent once and answered `KEY_BUSY` or `DEVICE_OVERLOAD`, with no retry
    left, was reported in doubt, although the server had refused it. The in-doubt rule is now the
    Java client's, as `Error::in_doubt` describes.
  * [CLIENT-6152] The errors of earlier tries (`sub_errors()` and the causes of a batch error) were
    never in doubt. They now follow the same rule as the final error.
  * [CLIENT-6153] A put, delete, touch, operate or UDF call in a transaction that ended in doubt
    did not add its key to the transaction. So neither `commit` nor `abort` settled that record.
    The call now adds the key, as batch rows already did.
  * [CLIENT-6154] A batch write row sent twice and then answered `KEY_NOT_FOUND`, `FILTERED_OUT` or
    a UDF failure was not in doubt, although the first request may have applied it. It is now in
    doubt, and a batch in a transaction adds it to the writes of the transaction.
  * [CLIENT-6155] Two transaction errors did not follow the in-doubt rule. A first write whose key
    registration got no answer was not in doubt. A `commit` whose mark the server refused with
    `DEVICE_OVERLOAD` or `KEY_BUSY` was in doubt, so the caller could no longer abort. Both now
    follow the rule.
  * [CLIENT-6158] A node whose first answer held no `build` joined the cluster as version
    0.0.0.0, and the client skipped its version checks. The client now refuses such a node.
  * [CLIENT-6160] A transaction committed after another client created or changed a record that
    the transaction had read. This happened when the record was missing, or when the server
    refused a write of the transaction for what the record is. The commit now verifies these
    records too, as in the Java client.
  * [CLIENT-6161] A commit accepted a verify that the server answered with `KEY_NOT_FOUND` or
    `FILTERED_OUT`. Now only `OK` counts as a verified read, as in the Java client.
  * [CLIENT-6162] The client reported a roll whose connection closed after the send as not in
    doubt, and a roll that timed out before the send as in doubt. A roll is now in doubt when the
    client sent it and got no answer.
  * [CLIENT-6163] A commit or an abort called while a command of the transaction still ran did
    not roll a write answered after it. That write stayed locked until the transaction expired.
    Two commits, or a commit and an abort, could also run at the same time. `Client::commit` and
    `Client::abort` now fail with `ClientResultCode::TxnFailed` in these cases and send nothing.
  * [CLIENT-6165] A query or a scan whose node answered with an error that no retry fixes (a
    parameter error, for example) left a cursor that said done. A query resumed from it skipped
    the partitions of that node. The query now ends with that error, and its cursor is not done.
  * [CLIENT-6166] `QueryHandle::wait` returned `Ok` for a `query_foreach` that a node had refused.
    It now returns the error of that node.
  * [CLIENT-6167] A query whose task for one node died (a callback panic, for example) continued.
    It called the callback again with the record that had caused the panic, and it could end well
    with a cursor that said done. The query now ends with that error, and its cursor is not done.
  * [CLIENT-6168] The client took an answer of a node that ended in `PARTITION_UNAVAILABLE` for a
    complete answer. It lost the records that the node had not sent, and the cursor said done.
    Another round now asks the next replica for those partitions.
  * [CLIENT-6169] A callback of `query_foreach` that stopped its query by returning `false`, or
    that panicked, could get more calls: with "Max retries exceeded", with a record or an error
    of another node, or with the error of its own panic. A callback that returns `false` now
    gets no more calls, except one that starts in the same instant (see `query_foreach`), and
    `QueryHandle::wait` returns `Ok`. A panic stops the query at once, and `wait` returns the
    error.
  * [CLIENT-6170] `PartitionFilter::by_range(begin, count)` with a count near `usize::MAX`
    panicked in a build with overflow checks and passed the range check without them. A cursor
    read with `serde` had the same fault. Both are now an invalid-argument error.
  * [CLIENT-6171] The error of `Client::query_operate` and `Client::query_execute_udf` was never in
    doubt, also when the job could be running on a node. It is now in doubt when a node got the
    request and did not answer, or when another node had taken the job.
  * [CLIENT-6172] A query or a scan could give a record twice: once in a page, or in a query that
    then failed, and once more from the cursor it left. This occurred when a round was cut short
    and the caller took a record of that round after the next round had started. The cursor now
    counts every record that the caller takes.
  * [CLIENT-6173] Every page of a query with `max_records` asked every node for every partition
    again, also a node that had returned all its records. The client now leaves such a node out
    of the pages that follow, as the Java client does.

    A page from a cursor that is `done()` now fails with `ErrorKind::InvalidNode` (-3) before it
    asks a node, as in the Java client. It used to return an empty page. Page with
    `while !cursor.done()`.
  * [CLIENT-6174] A query or a scan retried a node that answered `DEVICE_OVERLOAD` or `KEY_BUSY`,
    and stopped at once on `INDEX_NOTFOUND` and `INDEX_NOTREADABLE`, which a node answers while it
    builds the index. The client now does the opposite, as the Java client does. See the retry
    rules in the `QueryPolicy` documentation.
  * [CLIENT-6176] `Client::batch` with no key that a node could take failed, and left rows with no
    key, no policy and no error. `batch_foreach` did not call its hook. The client now returns
    each row with the reason it did not send it, and gives every row to the hook.
  * [CLIENT-6177] When a node refused a whole batch (`BATCH_DISABLED`, `BATCH_QUEUES_FULL`),
    `Client::batch` returned `Ok(())`, and the other rows had no record and no error. The call
    now fails with the result code of the node, and so do the rows the node did not answer. The
    client tries the batch again when the code is one a command retries after
    (`DEVICE_OVERLOAD`, a server timeout).
  * [CLIENT-6178] A row that a node left out of a good answer had no record and no error, so it
    looked like a success. It now has an error with `ClientResultCode::NoResponse`.
  * [CLIENT-6179] A batch tried again on the same node (`Replica::Master`, `MasterProles`,
    `Random`) sent the rows that the node had already answered. The server applied those writes
    twice, so a create-only write that had succeeded came back as `KEY_EXISTS`. The client now
    sends again only the rows with no answer.
  * [CLIENT-6180] A batch answer that named the same row twice replaced the first answer of the
    row. The client now fails the batch, and the row keeps its first answer.
  * [CLIENT-6181] A hook of `Client::batch_foreach` that panicked under `Concurrency::Parallel`
    made the call return a client error and left rows with no key. The panic now reaches the
    caller.
  * [CLIENT-6183] A write of a transaction whose future the caller dropped after the send was
    unknown to the transaction. The commit and the abort did not roll it, and the record stayed
    locked until the transaction expired. The client now counts such a write as in doubt.
  * [CLIENT-6184] A `commit` whose future the caller dropped while its mark was on the way let a
    later `abort` roll back writes that the server was rolling forward. The transaction now goes
    to `TxnState::CommitFailed`: the client refuses the abort, and another `commit` settles the
    transaction.
  * [CLIENT-6185] The writes of a transactional batch whose future the caller dropped after the
    send were unknown to the transaction. The client now counts them as in doubt.
  * [CLIENT-6186] When the caller dropped the future of a `Concurrency::Parallel` batch, the
    request of each node continued in a task of its own, and a `commit` or an `abort` could run
    beside it. The client now stops these tasks. A `commit` or `abort` made right after the drop
    waits for them, for at most the total timeout of its roll policy.
  * [CLIENT-6187] A `Client` that the caller dropped without `close`, or a `close` whose future the
    caller dropped, kept its tend task, nodes and connections until the process ended. The client
    now shuts down within one tend interval after the last `Client`, and the last query that reads
    from it, goes away.
  * [CLIENT-6188] With `timeout_delay` set, a call panicked when its future dropped where no Tokio
    runtime runs. The client now closes the connection there.
  * [CLIENT-6189] With `timeout_delay` set, a read dropped in the middle of its answer could put
    its connection back in the pool in the middle of that answer. The next command on it could
    then return the record of another key. The client now keeps track of the bytes left.
  * [CLIENT-6190] With `timeout_delay` set, a batch stopped in the middle of a message header could
    put its connection back in the pool in the middle of the answer. The next command on it could
    then return a batch row as its answer. The client now closes such a connection.
  * [CLIENT-6191] A connection kept the `timeout_delay` of the last command that set one. An info
    or admin command on it could then read a late answer wrongly. The setting now applies only to
    the command that set it.
  * [CLIENT-6192] `timeout_delay` bounded each read of a late answer, not the whole answer. The
    whole late answer now gets `timeout_delay`, as the policy says.
  * [CLIENT-6194] `Client::enable_metrics` with another `latency_unit`, called while the client
    read the metrics, could leave times of the old unit in the new histograms for the life of
    the client. A change of policy and a read of the metrics no longer overlap.
  * [CLIENT-6195] A node that joined while `Client::enable_metrics` ran had metrics off and the
    old policy until the next `enable_metrics`. A node now takes the metrics policy of the moment
    it joins.
  * [CLIENT-6249] A command that found the pool of a node empty failed at once whenever the last
    background open to the node had failed, also on a healthy node with many connections. Under a
    burst, this tripped the circuit breaker and locked the node out. The command now fails at once
    only when the node holds no open connection. See `ClientPolicy::opening_connection_threshold`.
  * [CLIENT-6197] A background open that started while a node was down, and failed after the node
    recovered, made the next command on an empty pool fail with "Could not open network
    connection". The client now drops such a failure.
  * [CLIENT-6198] `truncate`, `register_udf`, `remove_udf`, `set_xdr_filter` and the index commands
    took a node reply that did not mention the command as success. Such a reply now fails with
    `BadResponse`, as in the Java client.
  * [CLIENT-6199] When the command that makes the monitor record of a transaction got no answer,
    neither `commit` nor `abort` closed the record. It stayed on the server until the transaction
    expired. Both now close a monitor that may exist.
  * [CLIENT-6200] `Client::close` returned at once, with the tend task still running, when another
    `close` was at work or the caller had dropped an earlier `close`. Every `close` now returns when
    the tend has ended.
  * [CLIENT-6201] A partition that gave more than 4,294,967,295 records to one query or scan
    overflowed the record count. A debug build panicked. In a release build, the cursor stopped
    moving, and a resumed query delivered records again.
  * [CLIENT-6202] `Txn::with_timeout` cut a timeout of more than `u32::MAX` seconds to its low 32
    bits. The client now sends such a timeout as `u32::MAX` seconds.
  * [CLIENT-6203] The documentation of `BatchPolicy::respond_all_keys` and
    `Concurrency::Sequential` did not match the client. It does now. No behavior changes.
  * [CLIENT-6204] The client sent its name (`user-agent-set`) to every node it validated, also to a
    node it then dropped, and twice to a node it found twice. It now sends it once, when the node
    joins the cluster.
  * [CLIENT-6205] The command that registers the keys of a transactional write in the monitor did
    not take `sleep_multiplier` from the write policy. It does now.
  * [CLIENT-6206] While the metrics policy changed, the client could sample a command at a rate
    that neither the old nor the new policy asked for. It now uses one policy or the other.
  * [CLIENT-6207] The documentation of `LatencyUnit::Milliseconds` now says that the client records
    whole milliseconds, rounded down, so commands under 1 ms read 0. No behavior changes.
  * [CLIENT-6208] A `commit` or an `abort` dropped in the middle of its roll, or whose roll failed,
    stayed unfinished. The same call made again sent nothing, and the writes that the roll had
    not reached stayed locked until the transaction expired. The call made again now finishes the
    roll and returns `AlreadyCommitted` or `AlreadyAborted`.
  * [CLIENT-6209] The client read the deadline of a transaction, and the resume position of each
    query partition, once to size a request and again to write it. A change between the two reads
    could make the encoder panic or send a bad header. The client now reads them once. Testing
    found no call of the client that reaches this case.
  * [CLIENT-6210] A query or a scan whose `Recordset` dropped before its end, or an aggregation
    whose `ResultSet` dropped, kept its tasks and their connections for the life of the process.
    The client now closes the query when its last handle drops.
  * [CLIENT-6228] A client with no credentials on a cluster with security on got "Invalid cluster
    node: Missing node name". It now reports the refusal of the server: code 80, "The node refused
    the client: not authenticated". A node that refuses the client during a tend gives the same
    error.
  * [CLIENT-6227] Adding a node hashed the password once for each connection queue, at tens of
    milliseconds each on a runtime worker. A password changed with `change_password` reached only
    the cluster: nodes kept the old password for later logins, and a second `change_password` of
    the client's own user failed. The client now keeps one password hash, which every node uses
    from its next login on. With external authentication, later logins also send the changed
    password.

    `ResultCode` now names the LDAP login codes: `LdapNotEnabled` (90), `LdapSetup` (91),
    `LdapTlsSetup` (92), `LdapAuthentication` (93) and `LdapQuery` (94). Before, a wrong directory
    password read "Unknown server error code: 93". The `Debug` output of a node no longer prints the
    password hash.
  * [CLIENT-6006] `query_roles` panicked, or returned garbled roles or a false server error, when a
    role held a privilege code below 10 that this client has no name for (for example
    `backup-admin` from a server in preview). A code below 10 is now global and a code from 10 up is
    scoped, named or not, as on the server.
  * [CLIENT-5989] On Windows, a `dns` seed candidate provider built without `servers` failed with
    "failed to read system DNS servers from /etc/resolv.conf". The client read the system DNS
    servers from that file only. On Windows they are now the DNS servers of the network adapters
    that are up. The client reads them with `GetAdaptersAddresses` through the `ipconfig` crate (a
    Windows-only dependency, default features off). `servers` still overrides them, and a host
    with none still fails with "no system DNS server found. Set servers".
  * [CLIENT-5992] A node that had just joined the cluster could have its partitions unowned in the
    client for a tend or more. The tend that adds such a node now also installs its partition
    map.
  * [CLIENT-5990] `Client::new` failed with "Connected to N node(s) but the partition table never
    formed" when a node had joined the cluster moments before. Construction now fails only when no
    node produced a partition map. See `ClientPolicy::fail_if_not_connected`.
  * [CLIENT-5859] A single-record write retried after a client timeout could go to another replica
    instead of the master, and its retry sleep grew each time. This happened when the retry had to
    wait for a new connection. A read retry could also skip a replica, or leave the replica that
    `ReadModeSc::Linearize` requires. A wait for a connection now resumes the try it interrupted.
  * [CLIENT-5862] A query or scan that used all its retry rounds failed with a bare "Max retries
    exceeded: N" (code -1). It now fails as a single-record command does:
    `ClientResultCode::MaxRetriesExceeded` (-11), the failure of the last node as `cause`, the
    earlier rounds in `sub_errors`, and `node` and `iteration` set. A query that runs out of total
    timeout carries the same detail. Code that matched the message, or `ErrorKind::Client` with
    code -1, should match `ClientResultCode::MaxRetriesExceeded`.
  * [CLIENT-5862] A query or scan round that failed on a node asked the same node again in every
    later round, so one node that did not answer used the whole retry budget. The partitions of a
    failed node now go to the next replica in the next round. `Replica::PreferRack` avoids that
    node.
  * [CLIENT-5862] A query or scan retry round ran every partition again on every node, not only the
    ones that failed. The result was correct, but the work was repeated. A later round now asks
    only for the partitions that failed.
  * [CLIENT-5861] A query or scan with `Replica::Random` failed with "Max retries exceeded" after
    its whole retry budget. The client now refuses it at once with "Invalid replica: Random", as
    the Java and C clients do.
  * A query or scan retry delivered again the records still in the queue when the round failed.
    A retry now continues after the last record in the queue. A stream closed early and resumed
    from its cursor still loses nothing.
  * `Client::execute_udf` with a transaction in the write policy ran outside the transaction, so
    `commit` and `abort` did not cover its write. It is now a transactional write like `put`, as
    in the Java client.
  * `Client::execute_udf`, `query_operate` and `query_execute_udf` now apply the dynamic
    configuration overrides to their write policy. They used to ignore them.

## [3.0.0]

Upgrading from 2.x: see the [migration guide](https://github.com/aerospike/aerospike-client-rust/blob/v3/MIGRATION.md).

* **New Features**
  * [CLIENT-5387] `TlsPolicy`, as in the Java client: `ClientPolicy::tls_policy` replaces
    `ClientPolicy::tls_config`. It wraps the `rustls::ClientConfig` and holds the settings that
    decide when the client uses TLS. **Breaking**: see MIGRATION.md.
  * [CLIENT-5387] `TlsPolicy::for_login_only`, as in the Java client: the login uses TLS, and the
    data plane runs in cleartext. Credentials never cross a cleartext connection. It needs an
    `auth_mode` other than `AuthMode::None`. **This removes data-plane encryption**, and it is off
    by default.
  * `PartitionFilter` implements `Serialize` and `Deserialize` under the `serialization` feature,
    so another process can continue a paginated query from its cursor.
  * [CLIENT-5626] `BatchRecord` keeps the outcome of a row in one `Error`. A row has failed when
    `error()` is set, and has succeeded when `record` is set. A row that the server answered
    `KeyNotFound` or `FilteredOut` is a failed row, and the batch call still succeeds. `Error` is
    now `Clone`. **Breaking**: the fields `result_code` and `in_doubt` are now methods. See
    MIGRATION.md.
  * [CLIENT-5626] `Error` serializes (under `serialization`) as a structured record with its kind,
    result code, message, node, in-doubt flag, server detail and causes. A serialized
    `BatchRecord` therefore carries the whole failure.
  * [CLIENT-5626] `BatchRecord::node()` and `BatchOperation::node()` name the node that answered a
    batch row, or the node whose failure marked it.
  * [CLIENT-5626] `Error::matches(&[ResultCode])` and `Error::matches_client(&[ClientResultCode])`
    search the whole cause chain for any of the given codes, as `Matches` does in the Go client.
  * [CLIENT-5626] `server_error::sub_code::name(rc, sub_code)` gives the constant name of a
    subcode, and `Display` of an `Error` shows it next to the number. New subcode:
    `sub_code::UNAVAIL_NODE_SHUTTING_DOWN` (3, server 8.2.1+). It means that the node is leaving
    the cluster: use another node, and do not retry this one.
  * The client now decodes `ResultCode::InvalidEncoding` (29, server 8.2.0+) and the subcode
    `OPNOT_STRING_REGEX_LIMIT_EXCEEDED` (12). Before, both decoded as `Unknown`.
  * [CLIENT-4586] `Client::create_set_index` and `CollectionIndexType::Set` create a set index, as
    `CreateSetIndex` does in the Go client. It needs server 8.1.2+ and only the `sindex-admin`
    role. The sync client has it too.
  * [CLIENT-4390] `IndexType::Integer` for secondary indexes on server 8.2.0+. Use
    `IndexType::Numeric` for older servers.
  * [CLIENT-5462] `Client::query_foreach` delivers each record to a callback exactly once: a query
    that stops and continues from its cursor neither loses nor repeats a record. The record stream
    also changed. Before, a stream closed early lost the records still in its buffer, and a resume
    from `partition_filter()` skipped them. Scan throughput rose by 35% with bin data and 56%
    without.
  * [CLIENT-5461] The `query_foreach` callback is async (`Fn(Result<Record>) -> Fut`), like the row
    hook of `batch_foreach`. A slow callback slows only the stream of its own node. It must not
    block the thread.
  * [CLIENT-5527] Metrics follow the metrics specification, in two tiers. The base tier counts
    connections, tends and node changes. `MetricsPolicy.operational` (default off) adds the
    per-command instruments and the operational counters. **Breaking** for readers of the snapshot
    JSON: every field is now `snake_case`, and the node label `app-id` is `app_id`.
    `HistogramType`, `Linear` and `latency_base` are gone.
  * [CLIENT-5498] `Client::server_cluster_name()` and `Node::cluster_name()` report the cluster name
    that the servers announce. The metrics `cluster` label uses it when `ClientPolicy.cluster_name`
    is not set.
  * [CLIENT-4963] A commit that fails in doubt leaves the transaction in `TxnState::CommitFailed`,
    and the client then refuses `abort`. The server may still commit the transaction, so retry the
    commit instead.

* **Improvements**
  * A scan or query assigns its partitions to nodes at a fraction of the earlier CPU cost. A
    secondary-index query over all 4096 partitions went from 0.22 ms to 0.11 ms of client CPU, and
    from 5.1 ms to 0.13 ms with sixteen queries in flight.
  * `AuthMode` no longer prints the password in `{:?}`. `task::Status` compares with `==`. Every
    expression and operation builder is `#[must_use]`.
  * The workspace builds clean under `clippy::pedantic` and `clippy::nursery`. `ToValue` and
    `FromValue` for `HashMap` now accept any hasher. A secondary-index query plan without its index
    name or range is an error instead of a panic. `Value::Unknown` reaches Lua as bytes.
  * Packaging: `rt-async-std` with `tls` now fails with one clear compile error. `aerospike-rt`
    builds on its own. The published crates carry only the sources, examples, benches, tests and
    the Apache 2.0 license text. Unused dependencies are gone.
  * Dependencies: `tls` builds rustls with the `ring` provider instead of `aws-lc-rs`, so the build
    needs no cmake or C toolchain. A crate that also enables rustls's `aws-lc-rs` must install a
    process-level `CryptoProvider`. `bcrypt` replaces `pwhash` with the same hashes, and the YAML
    provider uses `serde_norway`. `rt-async-std` is maintenance only, because async-std is
    discontinued.
  * Repository: new `CONTRIBUTING.md` and `SECURITY.md`. The README describes the blocking client,
    which needs no Tokio runtime.
  * Four internals stay reachable for language bindings, hidden from the documentation:
    `query::PartitionStatus` with `PartitionFilter::partitions`,
    `Statement::set_aggregate_function`, `Txn::set_state` and `Txn::set_timeout`. They are not
    API.
  * `Client::is_strong_consistency(namespace)` is a documented API. It reads the cached partition
    map, with no I/O.
  * `BatchOperation::into_batch_record(self)` moves the `BatchRecord` of a finished row out without
    a clone of the key.
  * `PrivilegeCode::Unknown(u8)` keeps a privilege code that this client has no name for. Before,
    the role query failed with a bad response.
  * [CLIENT-5351] Batch requests now spread across `conn_pools_per_node`, as single-key commands
    do. They used to take every connection from queue 0.
  * [CLIENT-5409] Record streams wait for the producer instead of a busy poll of an empty channel.
    A full queue of one node no longer stalls the streams of the other nodes. The read buffer grows
    from 4 KB to 64 KB.
  * [CLIENT-5414] The client sets `TCP_NODELAY` on every connection.
  * [CLIENT-4581] README: a section for AI coding agents. `AGENTS.md` refers to it.
  * [CLIENT-5291] Revised API documentation for the client, expressions, path operations, record
    sets and result sets, and docs.rs metadata for the crates.
  * [CLIENT-5292] CI: a line-coverage gate for `aerospike-core` over the community, enterprise AP
    and enterprise security test legs, and a reusable nightly workflow.
  * CI: a pull request must pass clippy and rustdoc with warnings denied on every documented
    feature set. It must also pass a docs.rs-style build, a packaging dry run, `cargo hack` per
    feature and a build on current stable. The server legs use server 8.2.0.0, and CI pins every
    action to a commit.

* **Bug Fixes**
  * `#[derive(RecordMapper)]` did not compile outside `aerospike-core` ("field `user_key` of struct
    `Key` is private"). It now uses the public `Key::user_key()`.
  * An `operate` whose operations are all reads now routes like a read: `replica` and
    `read_mode_sc` select the node, as for `get`. It used to go to the master. An `operate` with
    any write is unchanged.
  * A single-key command on a namespace that is not in the partition map now fails at once with
    `InvalidNamespace` (20), as a batch and the Java client do. It used to retry until it spent its
    budget.
  * `query_operate` and `query_execute_udf` now succeed when a node answers `KEY_NOT_FOUND` (2), as
    the Java client does. A node that does not hold the set answers with that code.
  * A batch whose `total_timeout` passed outside the deadline checks of its retry loop dropped
    every row of that node group. It now fails like any other timeout: the client marks each
    unanswered write row `TIMEOUT` and in doubt, with its key.
  * A single-key command that spends all its retries now reports `MaxRetriesExceeded` (-11), as a
    batch and the Go client do. It used to report the timeout code 9. Its kind is still
    `ErrorKind::Timeout`.
  * [CLIENT-5626] A batch row that the server answered `KeyNotFound` or `FilteredOut` lost the
    extended error detail of the server. The row now keeps it.
  * [CLIENT-5624] A batch row that the single-key path serves (its key alone on its node) now keeps
    the error detail of the server, as a row of the multi-record path does.
  * [CLIENT-5474] One batch could report the same client-side failure in three ways, by how its
    keys hashed across nodes. A row that the single-key path serves now gets the same result code
    and in-doubt flag as a grouped row.
  * [CLIENT-5533] A batch delete whose key is alone on its node returns a bin-less `Record` with
    the generation and expiration, as a grouped row and the Java client do. Rows without key
    fields no longer echo an all-zero key, and rows without operations report `results: None`.
  * The `batch_operations`, `query` and `timeout_configuration` examples used port 3100 when
    `AEROSPIKE_HOSTS` was not set. They now use 3000, as every other example does.
  * **Breaking**: `ErrorKind::BatchFailed` and `Error::batch_failed` are removed. The results of a
    batch land in the caller's own operations, so the error no longer carries a copy of the rows.
    `ClientResultCode::BatchFailed` (-16) stays reserved, and the client never produces it.
  * Nine server errors passed the message text as the node. `Display` printed `node=<message>`, and
    `base_message()` lost the text.
  * `ResultCode` descriptions now use the server and Java strings: `AlwaysForbidden` ("Operation
    not allowed"), `PartitionUnavailable` ("Partition unavailable"), `FilteredOut` ("Command
    filtered out") and `LostConflict`. The allowlist codes no longer say "whitelist".
  * Serializing `Value::Infinity`, `Value::Wildcard` or a `Value::MultiResult` now gives a serde
    error instead of a panic. **Breaking**: `From<Value> for i64` is now `TryFrom<Value>` and
    `TryFrom<&Value>`. See MIGRATION.md.
  * [CLIENT-5492] `Error::base_message` for a server failure is now the description of the result
    code (`Key already exists`), not the variant name. An info-command failure keeps the text and
    the code of the server. An out-of-range code no longer panics. `BinNameTooLong` and
    `FailForbidden` have corrected texts.
  * `Error::base_message` for a UDF failure (`ErrorKind::UdfBadResponse`) is now the bare `FAILURE`
    text of the UDF, without the `UDF Bad Response: ` prefix.
  * Some failures reported only a bare result code. These were a query or scan that failed at
    start, a background job that failed, and a failed transaction step. The error now carries the
    extended error detail of the server, as for single-record and batch commands.
  * **Breaking**: `sub_code::FILTERED_META` and `sub_code::FILTERED_BINS` are removed. The server
    defines no subcodes under `FilteredOut`.
  * The client now reports a malformed or truncated reply as a `BadResponse` error, not a panic. It
    checks every length that the server declares, and a hostile element count no longer drives a
    huge allocation. A panic in one tend cycle no longer freezes the cluster view.
  * A query whose producer task failed could leave `Recordset` consumers waiting forever. The
    client now closes the stream, however the task ends.
  * `Client::close` now stops the dynamic-config watcher and waits for the tend task. A parse error
    in the middle of a partition map no longer leaves the shared map half updated.
  * The client resolves host names through the async runtime during tend and seeding. It no longer
    blocks a worker thread on the system resolver.
  * The retry backoff ignores a multiplier that is not finite and caps the sleep at 60 s. An empty
    `exp_let` or `def` is an `InvalidArgument` instead of an underflow. More than 65535 operations
    or bins in one request is an `InvalidArgument` instead of a corrupt request.
  * Per-attempt parse and node-error log lines are now `debug!`, not `warn!`, so an outage no
    longer floods the log. The YAML provider warns once for each distinct problem.
  * Lua `bytes` values grow to at most 128 MiB. Past that, every mutator reports failure instead of
    exhausting memory.
  * [CLIENT-5386] The `iteration` of the retry context counted one attempt too many:
    `max_retries = 0` reported two tries. It now counts the attempts that the client made, as the
    Java client does.
  * [CLIENT-5425] The per-namespace `bytes_received` metric always recorded 0.
  * [CLIENT-5457] `Client::commit` now reports an abandoned roll-forward as an `ErrorKind::Commit`
    error with `CommitErrorType::RollForwardAbandoned`. It used to return
    `Ok(CommitStatus::RollForwardAbandoned)`, which lost the cause.
  * [CLIENT-5529] `Record::time_to_live` reported one or two seconds less than the Java, Go and C
    clients. It now rounds "now" down to whole seconds, as they do.
  * [CLIENT-5581] A batch row whose key is alone on its node now carries the same bins as a row
    grouped with other keys on one node.
  * [CLIENT-5562] A batch UDF row whose UDF returns nil carries `SUCCESS: Nil` when its key is
    alone on its node, as a grouped row does. `Client::execute_udf` still returns `Ok(None)` for a
    nil return.

* **Breaking Change**
  * **Breaking**: 3.0.0 locks down the public API. MIGRATION.md lists every change and its
    replacement. In short:
    * `Client::cluster` and the mutators of `Node`, `NodeMetrics` and `Txn` are private.
    * `ResultCode`, `ClientResultCode`, `ErrorKind`, `PrivilegeCode` and `Value` are
      `#[non_exhaustive]`.
    * `BatchOperation` is an opaque struct, and most error constructors are private.
    * Names and lists have one shape: `impl Into<String>` for a stored name, `impl Into<Vec<_>>`
      for a stored list and `&[_]` for a borrowed list.
    * Acronyms are `UpperCamelCase` (`UdfLang`, `ReadModeAp`, `AuthMode::Pki`).
    * Every flag set is a newtype combined with `|`. `ListReturnType` and `MapReturnType` have
      `.inverted()`.
    * `Key`, `Sampler`, `CdtContext` and `LoopVarPart` keep their fields private.
    * The blocking client returns `aerospike_sync::Task<T>` and has `query_foreach`.
  * **Breaking**: `replica` moved from `ReadPolicy`, `QueryPolicy` and `BatchPolicy` to
    `BasePolicy`. A write with `Sequence` or `PreferRack` now moves to the next replica on retry,
    as in the Java and Go clients. Use `BatchPolicy::write_default()` for a batch with writes. A
    write that fails on the client after the client sent it is always in doubt.
  * [CLIENT-5582] A single-key `operate` keeps the answer of every op in `Record::bins`, a write's
    `Value::Nil` included, as a batch does. A bin that one call writes and then reads holds a
    `Value::MultiResult`. See MIGRATION.md.

## [3.0.0-alpha.2]

* **New Features**
  * [CLIENT-4201] Dynamic configuration from YAML, with live reload. On by default.
  * [CLIENT-4851][CLIENT-5032][CLIENT-5164] String operations, including `append` and `prepend`.
  * [CLIENT-5120] `query_aggregate` for Lua stream aggregations (`lua` feature).
  * [CLIENT-5119] Error system reworked for Java parity: `ErrorKind`, `result_code()`, `ClientResultCode`.
  * [CLIENT-5115][CLIENT-5174] Detailed server errors, with subcodes on batch records.
  * [CLIENT-5398] Error detail completed against the server contract: `ExpressionTrace` gains `outcome` and
    `operands` (wire keys 7 and 13), the `OPNOT_STRING_B64_INVALID` subcode, and the server message is
    now kept **verbatim** — the subcode is rendered beside the result code by `Display` instead of being
    folded into the message.
  * [CLIENT-5125] Tiered buffer pool.
  * [CLIENT-5202] Liveness check before a connection leaves the pool.
  * [CLIENT-5114] Connections opened outside the command life cycle.
  * [CLIENT-5079] Concurrent tend.
  * [CLIENT-4751] `ClientPolicy::connect_timeout` and `login_timeout`.
  * [CLIENT-4973] Positional `Record::results` for op-ordered access.
  * [CLIENT-5176] Blob secondary index type.
  * [CLIENT-5340] `lists::join` / `join_by_separator` and their expression forms (CDT list read op 28).
  * [CLIENT-5391] `StringWriteFlags::CREATE_ONLY` and `UPDATE_ONLY`.
  * [CLIENT-5392] `string::snip_from` and its expression form, restored without the flags element.
  * [CLIENT-5349] `bitwise::b64_encode` / `b64_encode_range` and their expression forms (BITS read op 55).
  * [CLIENT-5395] `expressions::from_ael(text)`: AEL source text as a standalone filter expression.
  * [CLIENT-5243] `string::regex_replace` and its expression form now send the write flags (`NO_FAIL`,
    `UPDATE_ONLY`) alongside the regex flags; needs the server-side slot from SERVER-1365.
  * [CLIENT-5128] `Value::Unknown` for uninterpreted particle types.
  * [CLIENT-4878][CLIENT-5011] AEL expression parsing and two-phase index selection.
  * [CLIENT-5228] Error detail on the query plan: the parser message and expression trace at explain,
    under `error_detail_verbosity`.
  * [CLIENT-5242] Configurable metrics resolution; microseconds by default.
  * [CLIENT-5121] `asbench` parity with the Java benchmark app.
  * Object mapping: `RecordMapper` derive, `ToValue`/`FromValue`, serde to `Value`.
  * `Client::info()`, `Expressions::exclusive`, `AuthMode::ExternalInsecure`, `WritePolicy::xdr`.
  * `WritePolicy::records_per_second` throttles background queries.

* **Improvements**
  * [CLIENT-5392] **Breaking:** string expression builders take `src` first, then the operands.
  * [CLIENT-5393] Document that the `is_numeric` FLOAT filter needs a fractional digit, and cover it.
  * [CLIENT-5394] Document canonical-equivalence matching on `starts_with`/`ends_with`; reference tests
    for canonical `find`/`contains`/`replace` and the modify result-size cap.
  * [CLIENT-4990] One reusable timer per connection, removing timer-wheel contention.
  * [CLIENT-5129][CLIENT-5131] Batch REPEAT for write/UDF rows, and compression parity.
  * [CLIENT-5130] Rack-aware routing improvements, plus `client_version()`.
  * [CLIENT-5126] `Record::bins` keeps the server's return order.
  * [CLIENT-4624][CLIENT-2185][CLIENT-2089] Ordered and sorted map variants.
  * [CLIENT-5118] Admin commands pace on an empty connection pool instead of failing.
  * `Client::new` returns on cluster convergence; `close()` stops tend at once.
  * [CLIENT-5081] `ClientPolicy` and `MetricsPolicy` defaults aligned with the Java client, with
    four deliberate exceptions: `max_conns_per_node` is 256 (Java 100); `idle_timeout` 0 disables
    idle reaping (Java trims to `min_conns_per_node` after 55 s); `AdminPolicy.timeout` 0 falls back
    to 3 s (Java: no timeout); `QueryPolicy.record_queue_size` is 1024 (Java 5000, Go 50).
  * [CLIENT-5265] `Concurrency::Sequential` no longer claims to be the default, which it is not.
  * Fewer per-query allocations in scan and query partition tracking.
  * TLS is required for External and PKI auth modes.
  * Wider field visibility, so other crates can build on the core.
  * [CLIENT-4979] CI workflows, [CLIENT-3858] more examples, `AEROSPIKE_CLEANUP` for tests.

* **Bug Fixes**
  * [CLIENT-4966] Connection churn with `min_conn_per_node` > 0.
  * [CLIENT-4989] Socket I/O errors are Connection errors, so commands retry.
  * [CLIENT-5268] TLS writes are flushed, not left in the session buffer.
  * [CLIENT-5033] Sync client hangs.
  * [CLIENT-5132][CLIENT-5172] Batch retries, and one bad namespace failing a whole batch.
  * [CLIENT-5251][CLIENT-4884] In-doubt on batch terminal errors and on client Timeout/Connection errors.
  * [CLIENT-5266] Wrong batch index field size when a filter is set.
  * [CLIENT-5329] Nest the inner op in the string CTX wire shape.
  * [CLIENT-4881] Per-record result codes on `BatchRecord` instead of failing the batch.
  * [CLIENT-4865] Duplicate query bin projections returned a list.
  * [CLIENT-5175] Every `operate` op gets its own result slot.
  * [CLIENT-5173] `PARAMETER_ERROR` for INF and wildcard values instead of aborting.
  * [CLIENT-5195] `ClientPolicy.rack_ids: Some(vec![])` enabled rack awareness with no rack to prefer, so
    every `Replica::PreferRack` read failed node selection and was reported as a client timeout. Rejected at
    validation now, and an empty list reaching node selection degrades to "not configured".
  * [CLIENT-5147] Wait for a populated partition map before declaring the cluster stable.
  * [CLIENT-5059] `tls_name` parsing.
  * [CLIENT-5005] Bogus final metrics report at shutdown.
  * MessagePack `str8` encoding, and other wire divergences from the Java client.
  * `sleep_multiplier` was ignored by scan and query.
  * Role allowlists in admin commands.

## [3.0.0-alpha.1]

* **New Features**
  * [CLIENT-3779] Distributed ACID transactions (multi-record transactions): `Txn`, `commit`, `abort`,
    and the per-command `txn` policy field.
  * [CLIENT-3780] Strong Consistency mode support: `ReadModeSC`, `SCMode`, and linearizable reads.
  * [CLIENT-3815] CDT path expressions: `select_by_path` / `modify_by_path`, expression-filtered
    contexts, and the loop-variable expressions they need.
  * [CLIENT-4857] Allow setting `custom-client-id` in `the user-agent-id`.
  * [CLIENT-4858] Expose `SCMode`.
  * [CLIENT-4821] Support `batch_stream` API.
  * [CLIENT-3609] Support `seed_only` rust client configuration for testing.
  * [CLIENT-2403] Convert batch calls with just a one key per node in sub-batches to equivalent single requests.
  * [CLIENT-3999] Ops Projection.
  * [CLIENT-4437] Implement the enhanced expression API of server 8.1.2.
  * [CLIENT-3621] Support `compression_threshold`.
  * [CLIENT-2127][CLIENT-2388] Add a circuit breaker (`max_error_rate`, `error_rate_window`)
  * [CLIENT-4716] Use a dedicated connection for tend.

* **Improvements**
  * Ported missing tests from other clients
  * Consolidate the query command wire protocol with scan in one buffer encoder.

## [2.1.0]

* **Bug Fixes**
  * [CLIENT-4711] `close()` does not stop the `tend_thread`.
  * [CLIENT-4685] Reject `operate` calls with empty ops list.
  * [CLIENT-4686] Fix unexpected behavior for partition-based query with `QueryDuration::Short`.
  * [CLIENT-4405] Execute query failing during node churn (#195)
    * Check node active status before selecting node for partition.
    * State to remember last tried node for a partition retry.
    * added drop trait for node, to close node eventually and removed all weak ref to Arc node for last tried node
    * Check for node active status before returning a connection. Drain the conn pool on Node drop.
    * Removed deprecated `try_next`.
    * Change default policy for `max-retries` to `0` for writes, honoring `max-retries=0` as no retries.
    * Change policy to sequence for write/delete commands.

* **Improvements**
  * Update all dependencies to the latest, and adapt the code to the deprecation and removals.
  * Adds a cleanup test that is ignored by default.
    Can be manually invoked to remove indexes and then truncate of the tested namespace

## [2.0.0]

* **Bug Fixes**
  * [CLIENT-4530] `lists::get_by_value_range` and `lists::remove_by_value_range` return empty results when end is `Value::Nil`.

## [2.0.0-alpha.11]

* **New Features**
  * [CLIENT-4413] Support background Execute UDF.
  * [CLIENT-4412] Support background query operations.
  * [Client-4113] Rust performance testing `asbench`.
  * [CLIENT-4342] `MapPolicy` missing `MapWriteFlags` support.
  * [CLIENT-2023] Add `to_base64` encoding methods to `operations::cdt_context`
  * [CLIENT-2128][CLIENT-3956] Add missing APIs for importing/exporting compiled expressions.
  * Adds new filters to the `Filter`, deprecates the old macros for filter instantiation.
  * Add a few missing map and list operations:
    `cdt_list_create_with_index`,
    `cdt_list_set_order_with_index`,
    `cdt_list_set_with_policy`,
    `cdt_list_increment_by_one`,
    `cdt_list_increment_by_one_with_policy`,
    `map_create_op`,
    `map_create_with_index_op`,
    `map_set_policy_op`,
    `set_policy`

* **Improvements**
  * Chain all errors in `command.execute`
  * [CLIENT-3815] Avoid preallocations, remove Result in path constructors.
  * [CLIENT-4156] Fix rust-doc examples at remaining places in client, errors, and expressions.
  * [CLIENT-4102] Update readme.
  * [CLIENT-4023] Adds tests for `exp_remove_results()`.
  * [CLIENT-4222] Update `map_remove_by_*` expression functions to accept a caller-specified `MapReturnType`.
  * [CLIENT-4222] Update `list_remove_by*` calls to handle `ListReturnType` params.
  * Add rust docs for enums.
  * Update rust docs for client APIs.
  * Updated the `IndexTask` with the latest logic.
  * Address linter issues.

* **Bug Fixes**
  * [CLIENT-4227] `expressions::geo_val()` creates `Value::String` instead of `Value::GeoJSON`
  * [CLIENT-4411] Fix sindex Query with Bin selection.

## [2.0.0-alpha.10]

* **New Features**
  * Support recovering connections in batch command errors.
  * Added `bool_bin()` function returning `ExpType::BOOL` expression. (#179).

* **Improvements**
  * [CLIENT-4200] Performance fix (#185). Replaces `RwLock` with `ArcLock`.

* **Bug Fixes**
  * [CLIENT-4177] Query during migration hangs for full `socket_timeout` after scale-down cluster.
  * Allow truncating the whole namespace.
  * Fix an issue where `max_retries` were not respected in Scan/Queries.

## [2.0.0-alpha.9]

* **Bug Fixes**
  * [CLIENT-4140] SIGSEGV/Panic with parallel batch operations and short timeouts
  * [CLIENT-4131] Dix an issue where `Client.create_pki_user` hashes the predefined password twice.

* **Breaking Change**
  * [CLIENT-4148] Convert `BasePolicy.sleep_between_retries` and `ClientPolicy.tend_interval` to u32. Also sync default policy values with other clients.

* **Improvements**
  * Turn some panics into errors.

## [2.0.0-alpha.8]

* **New Features**
  * [CLIENT-4050] Support Privilege / Permission Code Expansion Due to DataMasking Feature.

* **Bug Fixes**
  * [CLIENT-4099] Enforce `policy.total_timeout` on all commands.
  * Remove `PrivilegeCode` related panics from the codebase.
  * Fix an issue where batch commands were not retried.
  * Handle the UDF error cases in batch commands.

## [2.0.0-alpha.7]

* **New Features**
  * [CLIENT-2088][CLIENT-2089][CLIENT-2175][CLIENT-2390] Support Ordered maps.
  * [CLIENT-3963] Support `ClientPolicy.timeout_delay` to allow recovering timed out connections.
  * [CLIENT-3948] Support `ClientPolicy.min_conns_per_node`.
  * [CLIENT-3946] Add support for user agent-id. Supported by server `v8.1+`.
  * [CLIENT-3945] Add `UdfRemove` and `DropIndex` tasks to the relevant API.
  * [CLIENT-3130] Support new server 7.1 info command error response strings. Server 7.1 now returns error strings with "ERROR" instead of "FAIL".
  * [CLIENT-2151] Support `set_xdr_filter`.
  * [CLIENT-3597] Support `socket_timeout` on all policies.
  * [CLIENT-3580] Support creating a PKI user without a password.
  * [CLIENT-3593] Support secondary index on an expression.
  * [CLIENT-3781][CLIENT-3851] Add full TLS support + property testing.
  * [CLIENT-3832] Add support for Async Streams.
  * Add `MapLike` trait to support passing both `HashMap` and `BTreeMap` to some functions.
  * Adds new privileges from server `v8.1.1`.

* **Improvements**
  * [CLIENT-3627] Deprecation warning changes.
  * [CLIENT-3849] Improve connection churn issue.
  * Make all `PartitionStatus` and `PartitionFilter` fields public.
  * Fix logging in tests.
  * Fixed and updated documentation.
  * Support peers protocol and fix minor bug in TLS.
  * Remove `Iterator` and `next_record` for Recordset in the async build.
  * Brings v2 branch up to rustc v1.90.x language expectations.
  * Close the connection in Multi-part commands (batch, scan, query) on error.
  * Added "examples".

* **Bug Fixes**
  * [CLIENT-4015] Allow empty set names in Scan/Queries.
  * [CLIENT-4007] Fix create_role field calc & correct privilege serializations.
  * [CLIENT-3892] Geo queries w/ filters are broken.
  * [CLIENT-3795] Dropping tokio tasks returns stale data from other commands.
  * Fix map operations due to MultiResult changes.
  * Fix an issue where only the last operation results were returned in multi operation commands.
  * Fix reading the AEROSPIKE_USE_SERVICES_ALTERNATE in tests.
  * Fix feature selection issue.
  * Fix an issue with Query encoding.
  * Fix Batch encoding issue.
  * Log nodes after tend, change info command results at trace level to prevent noise in debug level.
  * Fixes an issue with clustering and a faulty test case.
  * Fix `NOSUB` `RegexFlag` enum value.

* **Breaking Change**
  * [CLIENT-4068] Remove the Scan API due to deprecation.
  * Remove `Value::Uint` due to lack of native support on the server.
  * Move hashed password out of the client policy.
  * Fix an issue where signed integers were unpacked as unsigned.
  * Rename `FilterExpression` to `Expression`.

## [2.0.0-alpha.6]

* **Bug Fixes**
  * Fixes an issue where the client could not connect to single node clusters.

## [2.0.0-alpha.5]

* **Bug Fixes**
  * [CLIENT-3776] Fix an issue where load balancers are not supported.
  * Increase `MAX_BUFFER_SIZE` to 120MiB.

## [2.0.0-alpha.4]

* **New Features**
  * [CLIENT-2446] Only string, integer, bytes map-key types.
  * [CLIENT-3559] Missing API to initialize Key from namespace, digest, optional set name and optional user key.
  * [CLIENT-2408] Support partition queries.
  * [CLIENT-2407] Support `QueryPolicy.max_records` in queries.
  * [CLIENT-2401] Support partition scans.
  * [CLIENT-2399] Support `ScanPolicy.max_records` in scans.
  * [CLIENT-2105] Support scan/query pagination with `PartitionFilter`.
  * [CLIENT-2396] Remove legacy client code for old servers.
  * [CLIENT-2101] Remove `Policy.priority`, `ScanPolicy.scan_percent` and `ScanPolicy.fail_on_cluster_change`.

## [2.0.0-alpha.3]

* **New Features**
  * [CLIENT-3105] Add newer error codes to the client.
  * [CLIENT-2052] Support new 6.0 `truncate`, `udf-admin`, and `sindex-admin` privileges.
  * [CLIENT-2100] Support user quotas and statistics and newer API.

## [2.0.0-alpha.2]

* **New Features**
  * [CLIENT-2046] Add `Exists`, `OrderedMap` and `UnorderedMap` return types for CDT read operations.
  * [CLIENT-2385] Add support for `Infinity` and `Wildcard` values.
  * [CLIENT-2309] Add support for `expressions::infinity()` and `expressions::wildcard()`.
  * [CLIENT-2576] Support `expressions::record_size()` and `expressions::memory_size()`.
  * [CLIENT-3491] Add `allow_inline_ssd`, `respond_all_keys` to `BatchPolicy`.
  * [CLIENT-2832] Add `read_touch_ttl` to policies.
  * [CLIENT-2825] Support `QueryDuration` enum in `QueryPolicy`.
  * [CLIENT-3488] Support `records_per_second` for Scan/Query.

* **Bug Fixes**
  * Fix build issue on crates.io

## [2.0.0-alpha.1]
We are pleased to release the first alpha version of the next gen v2 for the Rust client.
This version of the client comes with a major feature: `async`! This feature was started by [Jonas Breuer](https://github.com/jonas32), in his epic PR and fixed and extended by Aerospike. We would like to thank him for his amazing contribution. Others also opened PRs which we have accepted and merged into this release.

Please keep in mind that the API is still unstable and we *WILL* break it to enhance ergonomics, feature-set and the performance of the library. We invite the community to test drive the library and file tickets for bug reports or enhancement either on `Github` or with Aerospike support.

* **New Features**
  * Support `async` rust. You can use both `tokio` and `async-std` as features to enable the respective runtimes. `tokio` is the default.
  * Support `sync` through blocking in the `sync` sub-crate.
  * [CLIENT-2051] Support new batch protocol, allowing `read`, `write`, `delete` and `udf` operations. Use `BatchOperation` constructors.
  * [CLIENT-2321] Support queries and scans not sending a fresh message header per partition in server v6+.
  * [CLIENT-2320] Implement `std::convert::TryFrom<aerospike::Value>` for each variant.
  * [CLIENT-2099] Support `boolean` particle type.
  * Support New Scan/Query wire protocol.
  * Replace `error-chain` with a custom implementation. We still use `thiserror`'s macros internally (To be removed in the future.)
  * Support for `Replica` policies, including `PreferRack` policy.
  * Removes lifetimes that were due to `&str`, replacing most of them with `String`.

* **Bug Fixes**
  * Fixed various bugs in `messagepack` encoding.
  * Fixed large integers packing when encoding to `messagepack`.
  * Fixed `Float` serialization.

## [1.2.0] - 2021-10-22

* **New Features**
  * Support Aerospike server v5.6+ expressions in Operate API. Thanks to [Jonas Breuer](https://github.com/jonas32)

* **Bug Fixes**
  * Fix for buffer size when using CDT contexts. Thanks to [Jonas Breuer](https://github.com/jonas32)

## [1.1.0] - 2021-10-12
This version of the client drops support for the older server versions without changing the API. `ScanPolicy.fail_on_cluster_change`, `ScanPolicy.scan_percent` and `BasePolicy.priority` are deprecated for the Scan operations and will not be sent to the server. They remain in the API to avoid breaking the API.

* **New Features**
  * Support Aerospike server v5.6+ server authentication.
  * Support Aerospike server v5.6+ Scan protocol for simple cases.

## [1.0.0] - 2020-10-29

* **Bug Fixes**
  * Client.is_connected() returns true even after client.close() is called. [(#87)](https://github.com/aerospike/aerospike-client-rust/pull/87)

* **New Features**
  * BREAKING CHANGE: Replace predicate expressions with new Aerospike Expression filters. Aerospike Expression filters give access to the full data type APIs (List, Map, Bit, HyperLogLog, Geospatial) and expanded metadata based filtering, to increase the power of filters in selecting records. This feature requires server version 5.2.0.4 or later. See [API Changes](https://www.aerospike.com/docs/client/rust/usage/incompatible.html#version-1-0-0) for details. [(#80)](https://github.com/aerospike/aerospike-client-rust/issues/80) Thanks to [@jonas32](https://github.com/jonas32)!
  * Support operations for the HyperLogLog (HLL) data type. [(#89)](https://github.com/aerospike/aerospike-client-rust/issues/89) Thanks to [@jonas32](https://github.com/jonas32)!
  * Serde Serializers for Record and Value objects. [(#85)](https://github.com/aerospike/aerospike-client-rust/pull/85) Thanks to [@jonas32](https://github.com/jonas32)!

## [0.6.0] - 2020-09-11

* **Bug Fixes**
  * Shrink connection buffers to avoid unbounded memory allocation. [(#83)](https://github.com/aerospike/aerospike-client-rust/pull/83) Thanks to [@soro](https://github.com/soro)!

* **New Features**

  * Big update for operations: [(#79)](https://github.com/aerospike/aerospike-client-rust/pull/79) Thanks to [@jonas32](https://github.com/jonas32)!
    * Added operation contexts for nested operations.
    * Added missing list operations, list policies, and ordered lists.
    * Added missing map operations.
    * Added bitwise operations.
    * BREAKING CHANGE: The policy and return types for Lists require additional parameters for the cdt op functions.

* **Updates**
  * Restrict Travis CI tests to stable/beta/nightly. [(#84)](https://github.com/aerospike/aerospike-client-rust/pull/84)

## [0.5.0] - 2020-07-30

* **Bug Fixes**
  * Clear connection buffer on server error. [(#76)](https://github.com/aerospike/aerospike-client-rust/pull/76)

* **New Features**
  * Accept batch read response without key digest. [(#67)](https://github.com/aerospike/aerospike-client-rust/pull/67) Thanks to [@jlr52](https://github.com/jlr52)!
  * Add new Task interface to wait for long-running index & UDF tasks to complete. [(#69)](https://github.com/aerospike/aerospike-client-rust/pull/69) Thanks to [@jlr52](https://github.com/jlr52)!
  * Support for Predicate Filters for Queries. Requires server version v3.12 or later. [(#71)](https://github.com/aerospike/aerospike-client-rust/pull/71) Thanks to [@jonas32](https://github.com/jonas32)!

* **Updates**
  * Move to rust edition 2018. [(#65)](https://github.com/aerospike/aerospike-client-rust/pull/65) Thanks to [@nassor](https://github.com/nassor)!
  * Min. required Rust version is now v1.38.

## [0.4.0] - 2019-12-03

* **Bug Fixes**
  * CDT lists/maps size operation fails with ParameterError. [#57](https://github.com/aerospike/aerospike-client-rust/issues/57)

* **Updates**
  * Update all dependencies and remove multi-versions. [#55](https://github.com/aerospike/aerospike-client-rust/pull/55) Thanks to [@dnaka91](https://github.com/dnaka91)!
  * Fix warnings and errors [#61](https://github.com/aerospike/aerospike-client-rust/pull/61) Thanks to [@dnaka91](https://github.com/dnaka91)!
  * Client benchmark now measures latencies in whole microseconds rather than fractional milliseconds. [#62](https://github.com/aerospike/aerospike-client-rust/pull/62)
  * Min. required Rust version is now v1.34.

## [0.3.0] - 2018-09-11

* **New Features**
  * Use generics to make Client#put API more flexible. [#47](https://github.com/aerospike/aerospike-client-rust/issues/47) [#49](https://github.com/aerospike/aerospike-client-rust/pull/49)

* **Bug Fixes**
  * GeoJSON bins are returned as Value::String instead of Value::GeoJSON. [#48](https://github.com/aerospike/aerospike-client-rust/issues/48)
  * Fix client panic when reading ordered list/map from server. [#51](https://github.com/aerospike/aerospike-client-rust/issues/51)

* **Updates**
  * Min. required Rust version is now v1.26.
  * Update several package dependencies to latest version.
  * Update to rustfmt-preview and re-apply cargo fmt.

## [0.2.1] - 2018-01-16

* **Bug Fixes**
  * Secondary index queries fail with parameter error on Aerospike Server 3.15.1.x #44

## [0.2.0] - 2017-10-12

* **New Features**
  * Support configurable scan socket timeout #40
  * Support returning keys/digests without bins in query #39
  * Add list increment operation #38
  * Implement truncate command #37

* **Bug Fixes**
  * Make value::FloatValue public #36 - Thanks to tpukep!

* **Updates**
  * Replace rustc_serialize::base64 with base64 crate #42
  * Switch to bencher crate for benchmarks #41

## [0.1.0] - 2017-04-04

* **New Features**
  * Support batch read requests (#7)
  * Support durable delete write policy (#14)
  * Support cluster name verification (#11)
  * [Performance] (Optionally) split connection pool into multiple smaller pools to reduce lock contention on machines with high core counts (#19)
  * Add benchmark suite (#16)

* **Bug Fixes**
  * Add missing ElementNotFound and ElementExists result codes

* **Updates**
  * Combine client's get and get_header command into updated get command
  * as_geo! now accepts both String and &str
  * Use rustfmt to enforce consistent code formatting
  * [Performance] Replace std::sync::{Mutex, RwLock} primitives with equivalent constructs from parking_lot crate
  * Replace threadpool with scoped-pool library to support both scoped and unscoped task execution
## [0.0.1] - 2017-02-08

Initial release
