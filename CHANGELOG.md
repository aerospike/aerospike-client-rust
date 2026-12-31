# Changelog

## [Unreleased]

* **Bug Fixes**
  * [CLIENT-6370] A create context (`ctx_map_key_create`, `ctx_list_index_create`) inside a list or
    map expression was sent without its create flags, so the expression looked the container up
    instead of creating it, and failed with `OpNotApplicable` when it was missing. An operation with
    the same context was not affected.

## [3.1.0]

Upgrading from 3.0: see the [migration guide](https://github.com/aerospike/aerospike-client-rust/blob/v3/MIGRATION.md#30-to-31).

* **New Features**
  * [CLIENT-6006] `PrivilegeCode::BackupAdmin` (`backup-admin`, code 5) and
    `PrivilegeCode::RestoreAdmin` (`restore-admin`, code 6): the global backup and restore
    administration privileges of server 8.2.1. Until backup and restore are generally available, a
    server reports them in `query_roles` only when started with `--preview backup-restore`.
  * `Vector`: the `VECTOR` particle (`float16`, `int32`, `float32`, `float64`), vector bins and
    vector-distance expressions (`euclidean_squared_distance`, `dot_product`, `cosine_similarity`).
    Server 8.2.1. The client refuses an empty vector, a NaN or infinite element, and any vector on a
    cluster with a node that predates vectors; it decodes only format version 1 with an exact length.
    `Vector::wire_bytes` and `Vector::from_wire_bytes` convert to and from the wire form; a malformed
    input is an `ErrorKind::InvalidArgument`. `Vector::float16_from_f32` builds a `float16` vector
    from `f32` elements, rounded to nearest with ties to even, and `Vector::float16_as_f32` reads one
    back exactly; an element that rounds to an infinity (a magnitude of 65520 or more) is refused.
  * `Error::message` returns the bare text an error was built with, without the result code, node,
    cause chain and kind prefix that `base_message` and `Display` add, for embedding in another
    message.
  * Top-K queries: `Statement::set_order_by`, `then_order_by` (a second key on another bin) and
    `set_top_k`. Every node ranks its own rows and the client merges them, keeping the later-updated
    copy of a record two nodes both returned. Server 8.2.1 on every node, or the query fails up front;
    an order key without `k` is refused by the server. Example `query_vector_top_k`.
  * [CLIENT-5737] Pluggable seed discovery: `ClientPolicy::seed_candidate_provider` takes a
    `discovery::SeedCandidateProvider` whose hosts are merged with the static seeds per
    `discovery_merge_policy` (`Merge`, `Replace`, `DiscoveryOnly`). Built in: `static` (the default),
    `dns` (`discovery::dns::DnsSeedCandidateProvider`: A/AAAA or SRV records, bounded by its timeout)
    and, with the new `discovery-aws` feature (on by default), `aws-tags`
    (`discovery::aws::AwsEc2TagSeedCandidateProvider`: running EC2 instances by filter, SigV4 signed,
    with the standard credential chain and a credentials hook; the log names the source of the
    credentials only, and neither it nor `Debug` of `Credentials` prints the access key id or the
    secret). A provider that needs periodic refresh
    is refreshed every `discovery_refresh_interval`, on a background task of the client or on the
    tend task (`discovery_execution_mode`, see CLIENT-5976 below). A provider
    that fails at construction with no seed left fails `Client::new` with
    `ClientResultCode::SeedDiscoveryFailed` (-27). `Client::seeds` reports the current seed list.
  * [CLIENT-5737] Pluggable address translation: `ClientPolicy::address_translator` takes a
    `discovery::AddressTranslator` applied to every advertised address (`Endpoint`: node name, TLS
    name, host, port and the standard or alternate source list). Built in: `static-map` (the default,
    over `ip_map`), `port-map` (`host:port` or node name to `host:port`) and `pass-through`.
    A translator's `close` is called once when its client is closed, and once when the client
    could not be constructed, also when its policy or its seed hosts are refused before anything
    is connected. It is not called while an attempt at a peer off the tend is still in
    `translate`: those attempts are stopped and waited for first. A translator that panics costs
    the address it was asked about, which is left out with a warning, and not the tend; a panic
    in `on_cluster_view_changed` or `close` is a warning.
    `translation_on_miss` decides a miss: `PassThrough` (the default: the advertised address is
    connected, with one warning for each node and address when the translator is one the policy
    sets; the client remembers 4096 of them and then starts again, so that a cluster whose nodes
    change address does not grow the list for good) or `Strict`
    (`ClientResultCode::TranslationMiss`, -25: the endpoint is not connected). An address that two
    nodes have after translation is used by neither: each goes on to its next address, and a live
    node is kept. Two addresses are one when the port is the same and the host name is, whatever
    its case; names are not resolved. An address that answers under the name of a node the client
    already has is skipped the same way, and one that is the socket of another live node stops the
    peer there. A node left with no address of its own is reported as a warning
    (`ClientResultCode::TranslationCollision`, -26) that lists its shared addresses with the node
    that has each, the first three, and the addresses it did not try. Each skipped address is
    logged: a warning when the translator produced it, information when the server advertised it.
    The translator is told about cluster view changes.
  * [CLIENT-5737] YAML configuration (`dynamic-config`): `static.client.ip_map`,
    `static.client.use_services_alternate`, `static.client.discovery` (`provider`, `merge_policy`,
    `execution_mode`, `refresh_interval_ms`, `refresh_timeout_ms`, `tend_refresh_deadline_ms`, `dns`,
    `aws`) and `static.client.translation`
    (`provider`, `on_miss`, `static_map`, `port_map`), schema version `1.2.0`. A custom provider or
    translator is selected by a name registered with `ClientPolicy::register_seed_candidate_provider`
    / `register_address_translator`; the factory receives the block's other keys. An invalid setting
    makes the whole file invalid: nothing from it is applied. The file is now read before the cluster
    is seeded, so these keys shape the first connection; the `static.client` section is merged into the
    policy at the same point.
  * [CLIENT-5976] Discovery execution modes, as in the Java client (CLIENT-5871):
    `ClientPolicy::discovery_execution_mode` (`discovery::DiscoveryExecutionMode::Thread`, the
    default, or `Tend`; YAML `static.client.discovery.execution_mode`: `thread` | `tend`) and
    `ClientPolicy::discovery_refresh_timeout` (10000 ms; YAML `refresh_timeout_ms`). In thread mode
    one background task of the client makes every refresh of a provider that needs periodic
    refresh, the first included, and the tend only reads the list it publishes, so a slow provider
    holds no tend. The refresh timeout is measured, not enforced: an overrun is logged and its
    result applied, and no number of overruns disables the provider. Construction waits for the
    first refresh for at most the refresh timeout, then goes on with the seeds the merge policy
    leaves or fails with `SeedDiscoveryFailed` when none are left; a first refresh that returns
    later is used by later re-seeds. A tend that finds no active node asks the task for a refresh at
    once, without waiting for it: at most once per refresh interval, never while a refresh is
    running, and never in tend mode. `Client::close` waits for a refresh in flight for at most the
    refresh timeout, then cancels it, and the provider is closed once. A client that could not be
    constructed closes its provider too, once, before the error is returned, also when its policy
    or its seed hosts are refused before anything is connected. A provider that panics
    has failed that refresh, as one that returned an error has, and the next refresh is made. Construction fails when the
    refresh timeout is 0 in thread mode, and when a built-in provider's timeout exceeds the refresh
    timeout (thread mode) or the tend refresh deadline (tend mode). The YAML keys `execution_mode`
    and `refresh_timeout_ms` used to be refused, so a file written for another client did not load.
  * [CLIENT-5737] Discovery test tiers and workflows, as in the Java client: `tests/conformance.rs`
    runs the shared `aerospike-client-conformance` fixture set (translation, merge policy, the dns
    and aws-tags providers against the set's fixture server, certificate name matching) against
    `tests/conformance/rust-declared.yaml` (`discovery-conformance.yml`); `tests/discovery_l2.rs` runs
    the L2 rows against a three node cluster behind Toxiproxy in nine profiles, built by the
    conformance repository's `discovery-l2-topology` action in CI and by `tests/discovery/run_l2.sh`
    locally (`discovery-integration.yml`, `discovery-l2.yml`); `tests/tls/run_tls_matching.sh` drives
    `tests/tls_matching.rs` against one Enterprise container per certificate shape
    (`tls-matching.yml`). Every tier skips itself without its environment. See
    `tests/discovery/README.md`.

* **Improvements**
  * [CLIENT-5963] A seed or peer hostname that resolves to several addresses (a PrivateLink endpoint
    resolves to one per zone) is no longer validated one address after another with a full connect
    timeout each, which let one unreachable address hold a new node back, and the tend with it. The
    addresses are connected a step apart: the one that last validated first, the next a step later
    (250 ms for a seed, 100 to 250 ms for a peer) or at once when one fails, and the first to
    connect is validated. A peer's connects in the tend end by the tend interval; a seed's are
    bounded by the connect timeout only.
  * [CLIENT-6068] A peer hostname with several addresses has them connected the peer's time over
    their number apart, no less than 100 ms and no more than 250 ms, where the time is the tend
    interval, or the connect timeout when one is set and is shorter: with five addresses or more
    the last ones used to be started too late, or never. The node is validated on the connection
    that completed first, where it used to be closed and a second one opened. A peer's whole
    validation in the tend (TLS, login and the info request) now ends by the tend interval, as
    its connects do, so a peer that takes the connection and then stalls no longer holds the tend
    for the login timeout. That holds for a peer listed by one address as well. A peer retried
    off the tend, or found through a seed while the cluster is seeded, keeps the connect and login
    timeouts, so a peer that needs longer than the tend interval still joins. A seed's addresses
    stay 250 ms apart.
  * A TLS handshake now ends by the connect timeout, which the TCP connect and the handshake
    share: the handshake has what the connect left. It had no bound of its own: a seed, or a node
    on its tend connection, that took the connection and never answered the hello held the tend,
    and `Client::close` with it, for as long as the connection stayed open. A connection opened
    for the pool was bounded already.
  * [CLIENT-5963] A node reached through a hostname that fails three tends running is tried on
    another address of that name: one address per tend, within the smaller of the connect timeout
    and half the tend interval, and only an address that answers with the node's own name and
    collides with no other node. The node at the new address takes the old one's place in the same
    tend, so the client never holds two nodes of one name. This replaces the earlier move, which
    waited five failures, needed a peer list to name the node, and validated afresh with a full
    connect timeout per address; a node no peer names can now move too.
  * [CLIENT-5922] A scan or query no longer builds, walks and frees a status entry for every partition in its
    range before it reads a record. A partition's status is created when the partition first needs
    one, so a query over all 4,096 partitions that returns few records sets up 4,096 empty slots
    instead of 600 KB of entries. The hidden `PartitionFilter::partitions` field now holds
    `PartitionSlot`s, each `get()`-able when filled; the serialized cursor is unchanged.
  * [CLIENT-5919] A batch row shares its operation list instead of owning a copy:
    `BatchOperation::write` and `read_ops` take `impl Into<Arc<[Operation]>>`, so one
    `Arc<[Operation]>` serves every key that runs the same operations, and the wire encoder tells
    the rows repeat by comparing pointers. A `Vec`, an array or a slice is still accepted, at the
    cost of one copy per row. Applying one expression read holding a 3 KB query vector to 500 keys
    used to copy and compare the expression 500 times per request.

* **Changes**
  * [CLIENT-6049] Pluggable discovery follows PRD v35 and tech spec v25, as the Java client does
    since CLIENT-6033:
    * `static.client.discovery.dns.record_type` is read in any case. `A` and `SRV` were refused,
      and only `a` and `srv` taken.
    * A node with no alternate access address under `use_services_alternate` is an error with
      code -28 (`ClientResultCode::AlternateAddressMissing`, Java's `ALTERNATE_ADDRESS_MISSING`),
      where it had the code of any client error (-1). `ErrorKind::AlternateAddressMissing` is the
      same. A peer that is left out for it is logged as a warning, not as an error.
    * A seed candidate provider whose first answer has no host, when the merge policy leaves no
      seed either, fails construction with `SeedDiscoveryFailed` (-27), as one that failed does.
      The client used to be made with no node. The message of both says what the merge had:
      "Merge policy: replace, configured seeds: 0". The static provider is not concerned.
    * Under `TranslationMissMode::Strict` a seed is refused like a peer when the translator has a
      mapping for none of the addresses the seed advertises for itself; with one mapped address it
      is used. The seed used to be connected on the address it was configured with. When no seed
      is left, construction fails with the `TranslationMiss` error itself (-25), which names the
      node, the address, the list and the translator, where a refused seed with no alternate
      address was the only error reported so. A strict configuration must now map its seeds too.
    * In tend mode `discovery_tend_refresh_deadline` is measured, not enforced. A refresh that
      runs past it was cancelled and its answer lost; it now holds the tend until it returns, and
      its answer is published. After three consecutive overruns the provider is disabled as
      before, and the seed list it published last is kept, where the list of initialization was
      put back.
  * [CLIENT-5975] An empty answer from a seed candidate provider's periodic refresh is now published
    like any other, as the tech spec requires: the merge policy is applied to it, so under
    `SeedMergePolicy::Replace` an empty refresh leaves an empty seed list. It used to be dropped and
    the previous list kept. `Merge` and `DiscoveryOnly` still leave the static seeds, and an empty
    answer at construction still leaves them under every policy.
  * [CLIENT-5976] A seed candidate provider that needs periodic refresh now runs in thread mode by
    default: on a background task of the client, no longer on the tend task. Set
    `discovery_execution_mode` to `DiscoveryExecutionMode::Tend` (YAML `execution_mode: tend`) for
    the earlier behaviour, where `discovery_tend_refresh_deadline` applies; it is not looked at in
    thread mode. The `aws-tags` provider runs in thread mode only: `supports_deadline` is `false`,
    its default `timeout` is 5000 ms (was 80 ms) and bounds every refresh, the first in the client
    constructor included (`Builder::init_timeout`, `init_timeout()` and the YAML key
    `init_timeout_ms` are gone; the key is passed over like any unknown one), and client
    construction fails with an invalid argument error in tend mode. The `dns` provider runs in either mode, and a `timeout` that is not
    set is 2000 ms in thread mode and 80 ms in tend mode (`dns::DEFAULT_TIMEOUT_MS` is now 2000,
    `dns::DEFAULT_TEND_TIMEOUT_MS` 80).
  * [CLIENT-5975] `SeedCandidateProvider::supports_deadline` is optional and defaults to `false`.
    Only a provider that is refreshed on the tend task (tend mode) must return `true`.
  * [CLIENT-5975] A host with an empty name or with port 0 from a seed candidate provider fails
    the whole refresh, as an error from the provider does: the list before it is kept, and the
    error names the provider and the host's place in the answer. A host that is a configured seed
    is taken as it is. An address translator's answer with port 0 counts as a miss, so
    `translation_on_miss` decides what follows. A port is 1 to 65535. The built-in `dns` and
    `aws-tags` providers already refused port 0 when built.
  * [CLIENT-5862] `max_retries = 0` on a query or scan now means one attempt and no retry, as it
    does for a single-record command and a batch, and in the Java and Go clients. It used to switch
    the retry limit off: such a query retried until its total timeout, and without one (the query
    default) for ever. A query or scan that relied on 0 for unlimited retries should set a large
    `max_retries` with a `total_timeout`. The default, 5, is unchanged.
  * `Client::new` with `fail_if_not_connected` now fails with `Peers not reachable: <host> <port>, ...`
    when the seed pass left exactly one node and at least one host it tried could not be reached, as
    the Java client does: a seed reached through an endpoint that does not front its peers is an
    error naming the peers, not a one node cluster.
  * `use_services_alternate` now expects every node to advertise an alternate address. A seed
    without one that names peers in its standard peers list fails construction with
    `ErrorKind::AlternateAddressMissing` (`Client::new` with `fail_if_not_connected`): the client
    would otherwise see a one-node cluster that looks healthy. A seed without one and without peers
    is connected with a warning, since nothing is lost on a lone node, and an error is logged once
    if peers appear later. A peer without an alternate address, or missing from the alternate peers
    list, is logged at error level and not connected. The Java client refuses every node without an
    alternate address; this client admits the lone node.
  * A seed name that resolves to several addresses now keeps the address that answered as the
    node's primary host; before, the first resolved address was used even when it had refused the
    connection.
  * `ClientPolicy` gained `seed_candidate_provider`, `address_translator`, `translation_on_miss`,
    `discovery_execution_mode`, `discovery_refresh_interval`, `discovery_refresh_timeout`,
    `discovery_tend_refresh_deadline`, `discovery_merge_policy` and,
    under `dynamic-config`, `discovery_registry`; `config::StaticConfig` gained `client_discovery`.
    Code that builds either with struct-update syntax from `Default` is unaffected.
* **Bug Fixes**
  * [CLIENT-6096] Over TLS 1.3, a write on a connection whose client certificate the server refused
    (one on its `cert-blacklist`, say) was reported in doubt though the server never read it. A TLS
    1.3 server checks the certificate after the client's handshake is over, so the client took the
    connection for open, wrote the request, and met the refusal as a failed read. When the client
    presents a certificate over TLS 1.3 and no login follows, it now confirms each new connection
    with one info request before a command uses it: the refusal fails the open, as under TLS 1.2.
    A command that still reads a fatal TLS alert as the first thing on a TLS 1.3 connection counts
    its request as never sent, waits for another connection without spending a retry, and is not
    in doubt. `tests/tls/run_tls13.sh` runs the TLS 1.3 checks against an Enterprise server whose
    `protocols` is `TLSv1.3`, `TLSv1.2` and both.
  * [CLIENT-6075] `Client::new` panicked with a division by zero when
    `ClientPolicy::buffer_pool_max_size` was above `1 << 62`: the size classes were counted by
    doubling past the top of `usize`. The largest class is now built without the overflow.
  * [CLIENT-6076] A compressed reply made the connection give up its pooled buffer: the inflated
    reply went into a fresh allocation that replaced the lease, so the next large command leased
    again and the allocation was never returned to the pool. The inflated reply now goes into a
    pooled buffer and the one it replaces returns to the pool.
  * [CLIENT-6077] With the buffer pool on, a command just under
    `ClientPolicy::buffer_pool_threshold` could grow the connection's own buffer to twice its size,
    past the threshold. The buffer was then given up and reallocated on the following commands.
    With the default threshold of 64 KiB this affected commands of 32 KiB to 64 KiB. Growth in
    place now stops at the threshold.
  * [CLIENT-6078] With the buffer pool on and `buffer_pool_threshold` under 1024, a connection
    reallocated its buffer on every command, because the 1024 bytes it starts with counted as
    oversized. The connection keeps its own buffer up to 1024 bytes whatever the threshold.
  * [CLIENT-6079] `Client::new` panicked with a division by zero when
    `ClientPolicy::conn_pools_per_node` was 0. Zero is now taken as one pool.
  * [CLIENT-6080] `Client::new` panicked with a capacity overflow when
    `ClientPolicy::max_conns_per_node` was very large, such as `usize::MAX` for "no limit": each
    pool set room aside for every connection it was allowed. A pool now sets aside room for at most
    256 and grows as connections arrive. The idle sweep's bound overflowed for the same value and
    no longer does. At the other end, `max_conns_per_node = 0` built a client that could run no
    command: every one waited out its timeout on an empty pool. `Client::new` now refuses it with
    an `InvalidArgument` error that names the field.
  * [CLIENT-6081] A background open that never finished, because its task panicked or was dropped
    with the runtime, kept its place in the count behind
    `ClientPolicy::opening_connection_threshold` for good. With a threshold set, enough of them
    stopped every node of the cluster from opening connections in the background. The place is now
    given back however the open ends.
  * [CLIENT-6100] Every tend read the peers list of every node, whether or not a peers generation
    had changed: the flag that says "a generation changed" started raised and nothing lowered it. A
    tend now reads the peers lists only when a node reports a new peers generation, a node's refresh
    failed, or a listed peer has not joined yet. On a cluster that is not changing this is one info
    request less for each node on each tend, and nodes are weighed for removal only on those tends.
  * [CLIENT-6101] Under `ClientPolicy::seed_only_cluster`, with one seed unreachable, every tend
    emptied the alias map and left the seeds that were connected without their aliases. Behind it,
    on any cluster: a node the cluster did not take (a second node of a name it has, or a seed past
    the count of a `seed_only_cluster`) was given aliases all the same, which kept the node and its
    tend connection alive. Aliases now go only to the nodes the cluster takes.
  * [CLIENT-6102] Under `ClientPolicy::seed_only_cluster`, a seed whose address started answering
    as another node (a server replaced behind the address) stayed in the cluster as an inactive node
    for the life of the client, and the node now behind the address was never connected. The
    inactive node is now removed and its seed address is validated again on the next tend. A seed
    that only fails is still kept.
  * [CLIENT-6103] A `seed_only_cluster` could hold more nodes than it has seeds when one seeding
    pass found several new nodes at once.
  * [CLIENT-6104] A node removed from the cluster stayed in the partition map until another node
    claimed each of its partitions. The map counted those partitions as owned, so `Client::new`
    could take a map for complete while some partitions had no node to route to, and the map kept
    the removed node alive: on a strong-consistency namespace with unavailable partitions, until the
    node came back. A removed node is now taken out of the map in the tend that removes it.
  * [CLIENT-6105] A `replicas` reply that declared more replicas than it carried bitmaps for was
    accepted, and the rows without a bitmap kept their earlier owners. A reply whose bitmaps do not
    match the replica count it declares is now refused and read again on the next tend.
  * [CLIENT-6106] `Cluster::aliases` could lose the address of a node that is in the cluster.
    Removing a node deleted its addresses from the alias map even when a newer node had taken one
    over, as when a server restarts under a new node id on the same address.
  * [CLIENT-6109] A connection that timed out in the middle of a reply is handed to a background
    task that reads the rest of the reply (`timeout_delay`). When that task never finished, because
    it panicked or was dropped with the runtime, the connection's place in the pool was never given
    back, and the node could open one connection less for the life of the client. The place is now
    given back however the task ends.
  * [CLIENT-6110] The idle sweep looks only at the pooled connection that was returned first and
    takes every other for fresher. A connection's idle deadline was set at its last read, not at
    its return, so a connection could expire behind a fresher one and stay in the pool past
    `ClientPolicy::idle_timeout` until the one in front of it expired too. The deadline is now set
    as the connection is returned to the pool, so the pool is in the order of its deadlines.
  * [CLIENT-6111] A node removed from the cluster closed only the connections that were idle at
    that moment. A connection out with a command, and one being opened in the background, went back
    into the removed node's pool afterwards and stayed open there until the last reference to the
    node was gone. A removed node's pool now keeps nothing: such a connection is closed as it comes
    back, and no new one is opened.
  * [CLIENT-6112] A `seed_only_cluster` that was short of one seed validated all of its seeds on
    every tend: it opened a connection to each seed it already held, built a node for it and threw
    the node away. Only the seeds it is short of are validated now. A seed given by hostname is
    still validated each time.
  * [CLIENT-6113] `AddressTranslator::on_cluster_view_changed` was not called for a node that
    joined from the seeds after construction: a seed of a `seed_only_cluster` that came up late,
    and the nodes of a cluster that had lost every node and was seeded again. It is now called for
    every tend that changes the node list, once per tend.
  * [CLIENT-6119] A reply that declared a value shorter than its type takes made the client
    panic with an out-of-bounds read: an integer or a float of fewer than 8 bytes, a GeoJSON value
    shorter than its header. Every read of a reply is now checked, and a reply that is cut short
    or declares a wrong length fails its command with `BadResponse`. A value is also held to the
    length the reply declares for it, so one bad length no longer shifts the values after it.
  * [CLIENT-6120] A reply with lists or maps nested a few hundred thousand deep ended the
    process with a stack overflow, which no caller can catch: the value decoder and the parser of
    the server's error detail call themselves once a level. Nesting deeper than 128
    (`MAX_DEPTH`; the server allows 64) is now a `BadResponse`, and an error detail nested deeper
    is read up to that point.
  * [CLIENT-6121] A row of a query, a scan or a batch whose digest field was not 20 bytes made
    the client panic. It is now a `BadResponse`. A Top-K row with such a field was ranked under an
    all-zero digest; it is refused the same way.
  * [CLIENT-6122] A reply field of length 0 made a debug build panic and a release build read the
    rest of the reply from the wrong place, in the replies to `query_users`, `query_roles` and to
    the command that adds keys to a transaction. A field of no length, or longer than the reply, is
    now a `BadResponse`. A field of a user or a role is also held to the length the reply declares
    for it, so a value that is read wrong cannot shift the fields after it.
  * [CLIENT-6123] A reply to a single-record command (read, write, delete, touch, exists, the
    transaction commands) whose declared size was smaller than its header made a debug build
    panic; a release build failed the command with an invalid-argument error about a buffer size.
    It is now a `BadResponse`.
  * [CLIENT-6124] A reply to a read, an operate or a UDF call whose field section was corrupt (a
    field of no length, or longer than the reply) was not refused: the bins were read from where
    the walk of the fields had stopped, and the command could return a record made of the wrong
    bytes. Such a reply is now a `BadResponse`. Where nothing follows the fields (a write, a
    delete, a failed command) they stay optional, and what was read before the bad field is kept.
  * [CLIENT-6127] A get, an exists and an operate that only reads never sent
    `BasePolicy::read_mode_sc`: the header writer cleared the byte right after setting it. On a
    strong-consistency namespace a read asked for as `Linearize`, `AllowReplica` or
    `AllowUnavailable` ran as a `Session` read. Batch reads, queries and an operate that also writes
    were not affected. The read mode is now sent. On an AP namespace the server refuses a
    `Linearize` read with `UnsupportedFeature`: such a get used to succeed there, because the
    mode never reached the server.
  * [CLIENT-6128] A bin name longer than 15 bytes was refused by the client only in a put and
    a get. In an operation (single-record, batch or query), in the bin list of a batch read and in
    a query filter it was sent: the server refused one of 16 to 255 bytes, and one past 255 bytes
    went out with its length cut to one byte, so the server read the rest of the name as the
    operation's value. All of them are now refused with `InvalidArgument` before a byte is sent.
  * [CLIENT-6129] A batch row with more than 65535 operations or bin names was sent with its
    count cut to 16 bits, and the server read the operations past the count as the next row. It is
    now refused with `InvalidArgument`, as a single-record command already was.
  * [CLIENT-6130] `BatchWritePolicy::generation` and `BatchDeletePolicy::generation` above 65535
    were sent cut to 16 bits, so a row that expected generation 65537 was applied to a record at
    generation 1. A batch row carries its generation in 16 bits; a larger one is now refused with
    `InvalidArgument`.
  * [CLIENT-6131] With `use_compression` set on the policy a transaction command ran with, the
    commands that verify, roll forward, roll back and close a transaction and that add keys to its
    monitor were malformed: their header was written at a fixed place and not after the room kept
    for compression. They are now written like every other command.
  * [CLIENT-6132] An admin command larger than 1024 bytes made the client panic with an
    out-of-bounds write: a login with a long external password or token, a role with many
    privileges or a long allowlist, a long user or role name. The command is now given the room
    it needs.
  * [CLIENT-6133] More than 255 roles or privileges in one admin command, and a role name, a
    privilege's namespace or a privilege's set name longer than 255 bytes, were sent with the count
    or the length cut to one byte. They are now refused with `InvalidArgument`.
  * [CLIENT-6139] A read with `Replica::MasterProles` could fail with an invalid-node error while
    an active replica of its partition was in the map. The read drew its replica from a counter
    that all such reads share, once for each try, so with another read in between it could try the
    same closed node every time and never the active one. It now draws once and walks the
    replicas from there. In a test with two readers and one of two replicas closed, about one
    read in eight failed.
  * [CLIENT-6140] A call that goes to any node (an info command, a UDF or index call, a read with
    `Replica::Random`) could fail with "No active node" while the cluster had one, for the same
    reason: a draw of a shared counter for each try. It now draws once and asks each node once.
  * [CLIENT-6142] A single-record command whose policy sets `max_retries` to `usize::MAX` failed
    before its first try: a debug build panicked on `max_retries + 1`, and a release build returned
    `MaxRetriesExceeded` after 0 tries. The largest count now means retries until the deadline.
  * [CLIENT-6143] The first retry of a command that had waited for a connection on its first try
    (an empty pool) did not sleep for `sleep_between_retries` and did not move to the next
    replica: a write that a node refused was sent to the same node again at once. It is now a
    retry like any other.
  * [CLIENT-6144] A batch whose `sleep_between_retries` was longer than the time it had left
    slept until its total timeout ended it. It now returns at once with a timeout, as a
    single-record command does.
  * [CLIENT-6145] The error of a batch that reached its total timeout while a try was running had
    no cause and no try count. It now carries both: `iteration()` and the failures of its tries in
    the cause chain.
  * [CLIENT-6146] The total timeout of a single-record command did not bound the reads of a try:
    a try that started shortly before the deadline waited a whole socket timeout past it. Each
    try now runs with the socket timeout or the time the call has left, whichever is less. And
    an answer that came in more than one read, its head and then its body, gave each read that
    time anew: a read with a total timeout of 400 ms whose head came after 300 ms waited until
    700 ms for the body. The deadline of the call now bounds every read of the answer. The
    stream of a query or a scan is not held to it, as before.
  * [CLIENT-6147] An error kept the failure of every try of its call: `sub_errors()` of a
    single-record command and the cause chain of a batch grew with the number of tries, and
    a batch tried many times could overflow the stack when its error was dropped. A call now
    keeps the failures of its last 32 tries; `iteration()` is still the number of tries made.
  * [CLIENT-6148] A call that is retried with no `sleep_between_retries` and whose tries fail
    without I/O (its node is refused for its error rate) kept its runtime thread until the call
    ended. A retry with no sleep now yields to the runtime first.
  * [CLIENT-6149] With a `sleep_multiplier` above 1, a `sleep_between_retries` longer than 60 s
    was cut to 60 s after the first retry. The sleep is now never shorter than the one before.
  * [CLIENT-6151] A write that was sent once and answered with `KEY_BUSY` or `DEVICE_OVERLOAD`
    returned an error with `in_doubt()` true when no retry was left, although the server had
    refused it. A write sent once is now in doubt only when that request got no answer or the
    server's own timeout.
  * [CLIENT-6152] The errors of the earlier tries of a call (`sub_errors()`, and the causes of a
    batch error) were never in doubt. Each is now marked when its try ends: the failure of a
    write that was sent and cut off is in doubt.
  * [CLIENT-6153] A put, delete, touch, operate or UDF in a transaction that ended in doubt did
    not add its key to the transaction's writes, so neither `commit` nor `abort` settled a
    record the server may have written. The transaction is now told, as it is for batch rows.
  * [CLIENT-6154] A write row of a batch that was sent twice and then answered with
    `KEY_NOT_FOUND`, `FILTERED_OUT` or a UDF failure was not in doubt, although the first request
    may have applied it. It is now, like rows answered with any other code, and a row in doubt
    is added to the writes of the batch's transaction.
  * [CLIENT-6155] The first write of a transaction, when the request that registers its key was
    sent and not answered, returned an error that was not in doubt. And a `commit` whose mark
    the server refused with `DEVICE_OVERLOAD` or `KEY_BUSY`, with no retry left, was reported in
    doubt and the transaction could no longer be aborted. Both follow the in-doubt rule now.
  * [CLIENT-6158] A node whose answer to the client's first questions held no `build` was let
    into the cluster with version 0.0.0.0: the check for the oldest supported server (4.9.0.3)
    was skipped, and the node was sent the info commands of servers before 8.1. Such a node is
    now refused, like a node whose build cannot be read.
  * [CLIENT-6160] A transaction that read a record that was not there (`get`, `exists`, a
    reading `operate`, `touch`), or had a write refused for what the record is (create-only on a
    record that exists, update-only on one that does not, a generation that does not match),
    committed after another client had created or changed that record. The server sends the
    record's version with such an answer; the single-record commands dropped it, and `exists`
    recorded no version at all, found or not. The version is now a read of the transaction and the
    commit verifies it, as for a row of a batch and as in the Java client.
  * [CLIENT-6161] A commit took a verify answered `KEY_NOT_FOUND` or `FILTERED_OUT` for a read
    that still held, and committed. Only `OK` is a read that verified, as in the Java client.
  * [CLIENT-6162] The roll of a transaction's write whose connection was closed after the
    request went out was reported as not in doubt: on its row, in `Txn::write_in_doubt` and on the
    error of the commit (`RollForwardAbandoned`). A roll that timed out before anything was sent
    was reported in doubt. A roll is now in doubt when it was sent and not answered, and the
    error of a commit whose roll forward failed is in doubt when a row of the roll is.
  * [CLIENT-6163] A commit or an abort called while a command of the transaction was still
    running rolled the writes it knew of and closed the transaction; a write answered after that
    was never rolled and stayed locked until the server gave the transaction up. Two commits, or
    a commit and an abort, could also run side by side. `Client::commit` and `Client::abort` now
    fail with `ClientResultCode::TxnFailed` and send nothing while a command of the transaction
    is running or another commit or abort is; a command fails while a commit or an abort is
    running. Call them once the commands of the transaction are over.
  * [CLIENT-6165] A query or a scan that one node answered with an error no other round gets
    past (a parameter error, for one) left a cursor that said done. `PartitionFilter::done()` was
    true, and a query resumed from that cursor skipped the partitions of that node. The query now
    ends with that error when the round is over, as in the Java client, and its cursor is not
    done.
  * [CLIENT-6166] `QueryHandle::wait` returned `Ok` for a query with a callback
    (`query_foreach`) that a node had refused. The error went to the callback only. `wait` now
    returns it.
  * [CLIENT-6167] A query whose task for one node died, which a callback that panics does to
    it, went on: it reported the panic as one error among the records, ran another round, gave
    the callback the record it had panicked on a second time, and could end well with a cursor
    that said done. Such a query now ends with that error, as in the Java client when a callback
    throws: `QueryHandle::wait` returns it, a record stream ends with it, and the cursor is not
    done.
  * [CLIENT-6168] A node's answer to a query or a scan whose last message carried
    `PARTITION_UNAVAILABLE` was taken for a complete answer: the records the node had not sent
    were never asked for again, and the cursor said done. It is now the failure of that request,
    and another round asks the next replica.
  * [CLIENT-6169] A callback that stopped its query by returning `false` was called once more,
    with "Max retries exceeded" or a timeout, and `QueryHandle::wait` returned that error, when
    the policy allowed no other round (`max_retries` of 0) or the total timeout had passed. It
    was also called again from the task of another node: with a record, when that node had not
    given one yet (it waited for its turn under `max_concurrent_nodes`), and with the error of a
    node that refused the query. A query its caller stopped now ends without an error and
    without another call, and a node whose turn comes after the stop is not asked. A call that
    was already running for another node when the callback returned `false` ends as before,
    and one that starts in the same instant can still be made: the documentation of
    `query_foreach` says so. A callback that panicked was called again as well, with records of
    other nodes until their tasks ended and then with the error of its own panic. A panic now
    stops the query at once and the callback is not called again; `QueryHandle::wait` returns
    the error, as before.
  * [CLIENT-6170] `PartitionFilter::by_range(begin, count)` with a count near `usize::MAX`
    panicked on an overflow when the query started, in a build with overflow checks, and passed
    the range check without them. A cursor read with `serde` had the same check. Both are now an
    invalid-argument error.
  * [CLIENT-6171] The error of `Client::query_operate` and `Client::query_execute_udf` never
    said that the job might be running: `Error::in_doubt()` was false when a node was sent the
    request and did not answer, and when one node refused a job that another node had taken.
    Both are in doubt now. An error is not in doubt only when no node can be running the job.
  * [CLIENT-6172] A query or a scan could give a record twice: once in a page, or in a query
    that then failed, and once more from the cursor it left. It took a round that a node cut
    short, another round after it, and a caller that took a record of the first after the second
    had begun: the cursor did not count that record. The cursor now follows every record the
    caller takes, whichever round delivered it.
  * [CLIENT-6173] Every page of a query with `max_records` asked every node for every
    partition again, the nodes that had already returned all their records among them. Each
    such request came back empty, so the records were right and the work was not. A node that
    returns fewer records than its share is now left out of the pages that follow, as in the
    Java client. With that, a page asked from a cursor that says `done()` has no partition left
    to ask, and it ends with the error the Java client throws there, where it was an empty page:
    `ErrorKind::InvalidNode`, result code -3, "No nodes were assigned: the cursor is done, every
    partition was read to its end". A query with no `max_records` from such a cursor is refused
    the same way, before a node is asked; it asked every partition again and gave an empty
    result (the Java client still does). The same error without that reason, for a query that
    finds no node for another cause, had the code -1. Page with `while !cursor.done()`.
  * [CLIENT-6174] A query or a scan asked a node again, round after round, when the node had
    answered `DEVICE_OVERLOAD` or `KEY_BUSY`, and gave up at once on `INDEX_NOTFOUND` and
    `INDEX_NOTREADABLE`, which an index that is still being built answers. It is now the other
    way round, as in the Java client: another round follows a timeout, a node that cannot be
    reached, `INDEX_NOTFOUND`, `INDEX_NOTREADABLE` and a partition the node does not serve; any
    other answer ends the query with the node's own error, and its cursor is not done. A Top-K
    query ends with any answer of a node that is an error, as before.
  * [CLIENT-6176] `Client::batch` with no key that a node could take (every key in a namespace
    the cluster does not have, or in partitions no node serves) failed and left `ops` holding
    rows with no key, no policy and no error; `batch_foreach` did not call its hook. The rows now
    come back, each with the reason it was not sent, and the hook is given every one.
  * [CLIENT-6177] A node that refused a whole batch (`BATCH_DISABLED`, `BATCH_QUEUES_FULL`, a
    request it could not read) says so in the last message of its answer. `Client::batch` took
    that for the answer of the first row and returned `Ok(())`, with every other row left without
    a record and without an error. The call now fails with the node's result code, and so do the
    rows the node had not answered, as in the Java and Go clients. A batch refused with a code a
    command is retried after (`DEVICE_OVERLOAD`, the server's timeout) is tried again.
  * [CLIENT-6178] A row that a node left out of an answer that ended well had no record and no
    error, like nothing a caller could tell from a success by its `error()`. It now has an error
    with `ClientResultCode::NoResponse`. After `Client::batch` returns, every row has a record or
    an error.
  * [CLIENT-6179] A batch that was tried again on the same node (`Replica::Master`,
    `MasterProles`, `Random`) sent every row again, the ones the node had answered among them:
    a write was applied twice, and its second answer replaced the first, so a create-only write
    that had succeeded came back as `KEY_EXISTS`. Only the rows that have no answer are sent
    again now, as was already the case for `Sequence` and `PreferRack`. The Java client sends
    them all again.
  * [CLIENT-6180] A batch answer that named the same row twice replaced the first answer of
    that row with the second. It now fails the batch like any answer that cannot be read; the
    row keeps its first answer.
  * [CLIENT-6181] A hook of `Client::batch_foreach` that panicked while the nodes were asked
    at once (`Concurrency::Parallel`, the default) made the call return a client error and left
    `ops` holding rows with no key. The panic now reaches the caller, as it did with
    `Concurrency::Sequential`.
  * [CLIENT-6183] A write of a transaction whose future was dropped after its request was sent
    (a `tokio::time::timeout` or a `select!` around the call) was unknown to the transaction: the
    commit did not roll it forward and the abort did not roll it back, and the record kept its
    lock until the transaction expired on the server. The transaction is now told when the
    future is dropped, as it is told of a write that timed out.
  * [CLIENT-6184] A `commit` whose future was dropped while its mark was on the way to the
    server left the transaction as it was before the mark, so an `abort` was accepted and could
    roll back writes the server was rolling forward. The transaction is now left in
    `TxnState::CommitFailed` and in doubt, as after a mark that timed out: the abort is refused
    and another `commit` settles it.
  * [CLIENT-6185] The writes of a batch of a transaction whose future was dropped after they
    were sent were unknown to the transaction, like the single write above. They are now told
    to it when the future is dropped.
  * [CLIENT-6186] Dropping the future of a batch whose nodes are asked at once
    (`Concurrency::Parallel`, the default, on Tokio) left the request of each node running in a
    task of its own: the writes were still sent and answered, their connections stayed in use,
    and inside a transaction a `commit` or an `abort` could start beside them. The tasks are now
    stopped when the future is dropped, and none of them is left running beside a `commit` or an
    `abort`: one made right after the drop waits until the tasks have stopped, for the total
    timeout of the roll policy at most (a second when it is 0), and is refused after that.
  * [CLIENT-6187] A `Client` that was dropped without `close` kept its tend task, and with the
    task its nodes and their connections, until the process ended; a `close` whose future was
    dropped at the wrong moment did the same. The tend task and the watcher of the configuration
    file no longer keep the cluster alive: they end, and the connections are closed, within one
    tend interval of the last `Client` (and the last query that reads from it) going away.
  * [CLIENT-6188] With `timeout_delay` set, dropping the future of a call where no Tokio runtime
    runs (a future kept after `block_on` returned, or dropped by a plain thread) panicked: the
    connection was handed to a task that could not be started. The connection is closed there.
  * [CLIENT-6189] With `timeout_delay` set, a read whose future was dropped in the middle of
    its answer lost count of the bytes it had taken. The connection was read on from the wrong
    place, went back to the pool in the middle of the answer, and the next command on it could
    return the record of another key. The count is kept now.
  * [CLIENT-6190] With `timeout_delay` set, a batch that gave up in the middle of the head of
    a message left a connection whose late answer was read with a wrong length. The connection
    could go back to the pool in the middle of the answer, and the next command on it could
    return a row of the batch as its own answer; an answer that did not add up panicked the task
    that read it. Such a connection is closed now, and so is one whose late answer cannot be
    read.
  * [CLIENT-6191] A connection kept the `timeout_delay` of the last command that set one. An
    info or an admin command that took the connection later and whose future was dropped left it
    to be read as the answer to a record command, and it could go back to the pool with a part
    of the info answer unread. The setting is now cleared when a connection is taken from the
    pool.
  * [CLIENT-6192] `timeout_delay` bounded each read of a late answer, not the whole of it. An
    answer that kept coming in pieces held its connection, and the place of that connection in
    the pool, for as long as it came. The whole late answer now has `timeout_delay`, as the
    policy says; after that the connection is closed.
  * [CLIENT-6194] `Client::enable_metrics` with a policy of another `latency_unit`, called while
    the metrics were read (`Client::metrics`, or the tend, every cycle), could leave times of the
    old unit in the histograms of the new one: 5 milliseconds reported as 5 microseconds, for the
    life of the client. With a policy of other buckets the same race lost the times. A change of
    policy and a read of the metrics now exclude each other.
  * [CLIENT-6195] A node that was being validated while `Client::enable_metrics` ran joined the
    cluster with metrics off and with the policy of before, and nothing of it was counted until
    the next `enable_metrics`; one that joined across a `disable_metrics` went on recording. A
    node now takes the metrics policy of the moment it joins.
  * [CLIENT-6249] A command that found a node's pool empty failed at once whenever the node's last
    background open of a connection had failed, also on a healthy node that held many connections:
    an open that fails on the client's own limit of open files says nothing of the node. Under a
    burst every command that missed the pool then failed, the node's error rate tripped the
    circuit breaker, and the node was locked out. Such a command now fails at once only when the
    node holds no open connection; while it holds any, the command waits for one to come back to
    the pool. A node that refuses connections still fails its commands at once.
  * [CLIENT-6197] A background open of a connection that began while a node was down and failed
    after the node had answered again left its failure with the node. The next command that found
    the pool empty then failed at once with "Could not open network connection", although the node
    was up; with `max_retries` of 0 the call was lost. Such a failure is now dropped: only an open
    that began after the node last answered speaks for the node.
  * [CLIENT-6198] `truncate`, `register_udf`, `remove_udf`, `set_xdr_filter` and the commands that
    create or drop an index took a reply of the node that did not hold the command for success. A
    reply that says nothing of the command now fails the call with `ErrorKind::BadResponse`, as the
    Java client does.
  * [CLIENT-6199] The first write of a transaction makes the monitor record when it registers its
    key. When that command was sent and not answered, because the call timed out or was dropped, the
    client did not know whether the record was there, and neither `commit` nor `abort` closed it:
    the record stayed on the server until the transaction expired. Both now close a monitor that may
    have been made.
  * [CLIENT-6200] `Client::close` called while another `close` was at work returned at once, with
    the tend task of the client still running; so did a `close` that followed one whose future had
    been dropped. Every `close` now returns when the tend has ended.
  * [CLIENT-6201] A query or a scan numbered the records of each partition in 32 bits. A partition
    that gave more than 4,294,967,295 records in one run overflowed the number: a panic in a debug
    build, and in a release build a cursor that stopped moving, so that a query resumed from it
    delivered records again. The number has 64 bits now.
  * [CLIENT-6202] `Txn::with_timeout` cut a timeout of more than `u32::MAX` seconds to its low 32
    bits: `u32::MAX` + 6 seconds became 5 seconds. Such a timeout is now sent as `u32::MAX` seconds.
  * [CLIENT-6203] The documentation of `BatchPolicy::respond_all_keys` said that the client stops
    a batch at the first node that fails when the nodes are asked in sequence, and that of
    `Concurrency::Sequential` said the nodes are asked one at a time. Neither was so: a failing node
    never stops the batch for the others, and `Sequential` asks the nodes from the task of the
    caller, those that hold several keys at the same time. The documentation now says what the
    client does. No behaviour changes.
  * [CLIENT-6204] The client named itself (`user-agent-set`) to every node it validated, also to
    one it then dropped: a node found a second time, as a seed and as the peer of another seed, was
    told twice at every start. A node is now told once, when it joins the cluster.
  * [CLIENT-6205] The command that registers the keys of a write in the monitor record of a
    transaction did not take `sleep_multiplier` from the policy of the write: its retries slept a
    constant time where the caller had asked for a growing one. It takes it now, as the commands of
    `commit` and `abort` already did.
  * [CLIENT-6206] While the metrics policy changed, a command could be sampled by the range of the
    old sampler and the threshold of the new one, a fraction that neither policy asked for: from 1
    in 10 to 500 in 1000, such a command was always recorded. A command is now sampled by one
    sampler or the other.
  * [CLIENT-6207] The documentation of `LatencyUnit::Milliseconds` now says that a time is
    recorded in whole milliseconds, rounded down: the sum and the average of commands that take less
    than 1 ms read 0. No behaviour changes.
  * [CLIENT-6208] A `commit` or an `abort` whose future was dropped in the middle of its roll, or
    whose roll failed, could not be finished: the same call made again returned `AlreadyCommitted`
    or `AlreadyAborted` and sent nothing, and the writes the roll had not reached stayed locked
    until the transaction expired on the server. The call made again now finishes the roll and
    closes the monitor, then returns the same status. A call on a transaction that was finished
    still sends nothing.
  * [CLIENT-6209] A request is built from one reading of the deadline of its transaction and of
    the position each partition of a query resumes from. The pass that adds up the size of a request
    and the pass that writes it each read them, so a deadline set by another command of the
    transaction between the two gave a panic in the encoder or a request whose header did not count
    a field, and a partition listed to resume with no position gave a request that did not add up;
    such a partition is refused now. No call of the client was found that reaches either.
  * [CLIENT-6210] A query or a scan whose `Recordset` is dropped before its end is closed, and so
    is an aggregation whose `ResultSet` is dropped. The tasks of the query held the record set,
    which holds both ends of its queue, so a stream dropped without `close` left them waiting for
    room in the queue for the life of the process, each with a connection to its node.
    `Recordset::close` and `ResultSet::close` are unchanged.
  * [CLIENT-6228] A client with no credentials that connects to a cluster with security on was
    told "Invalid cluster node: Missing node name". The server refuses such a client with one line,
    `ERROR:80:not authenticated`, in place of every answer, and the client now reports that line:
    the error is the server's code 80 with its text, "The node refused the client: not
    authenticated". A node that refuses the client during a tend is reported the same way.
  * [CLIENT-6227] With a password, adding a node hashed the password once for each of its connection
    queues and once more for its tend connection, tens of milliseconds each on a runtime worker,
    before the node could be used. And only the cluster learned of a password changed with
    `change_password`: a node added afterwards logged in with the old password on its own
    connections, and the nodes already there kept the old one for their later logins. The client now
    has one password hash that every node and queue reads when it logs in: adding a node hashes
    nothing, and a changed password is used by all of them from the next login on. A second
    `change_password` of the client's own user also failed, because it gave the server the password
    the client was made with as the old one; it now gives the current one. With external
    authentication a login also sends the password itself, and that one stayed the password the
    client was made with after a change, so every later login was sent the new hash beside the old
    password; it is now the changed one too. Server 8.2 keeps no password of a directory user
    and refuses the change, so this last case cannot happen there: the change keeps the client in
    step with the Java client. The codes a server with LDAP answers a login with had no name, and
    a wrong directory password read "Unknown server error code: 93"; `ResultCode` now has
    `LdapNotEnabled` (90), `LdapSetup` (91), `LdapTlsSetup` (92), `LdapAuthentication` (93) and
    `LdapQuery` (94). `change_password` of the client's own user hashed the new password twice,
    once for the server and once to keep it; it hashes it once. The hash is no longer printed in
    the `Debug` output of a node.
  * [CLIENT-6006] `query_roles` panicked, or returned garbled roles or a bogus server error, when a
    role held a privilege code this client has no name for that is below 10, such as backup-admin
    (5) or restore-admin (6) from a server started with `--preview backup-restore`. An unnamed code
    was taken for a scoped one, so the parser read a namespace and set the server had not sent. A
    code's scope now follows the server's rule (below 10 global, 10 and up scoped, named or not),
    and the privileges field is read within its declared length: a reply that does not match it is a
    `BadResponse` error, never a read past the end of the reply.
  * [CLIENT-5989] On Windows, a `dns` seed candidate provider built without `servers` failed with
    "failed to read system DNS servers from /etc/resolv.conf": the system DNS servers were read from
    that file only. On Windows they are now the DNS servers of the network adapters that are up, read
    with `GetAdaptersAddresses` through the `ipconfig` crate (a Windows-only dependency, default
    features off). `servers` still overrides them, and a host with none still fails with "no system
    DNS server found. Set servers".
  * [CLIENT-5992] A node that joined the cluster could have its partitions unowned in the client for
    a tend or more after the old owners gave them up. A node that has just joined lists no peers until
    the server has delivered its peers' service lists, and the split-cluster guard skips the
    partition map of a node with no peers; the map came in only once the node listed a peer. A node
    added by the current tend is now exempt from the guard, since another node listed it as a peer,
    so the tend that adds it also installs its map. The Java client applies the guard to such a node
    too.
  * [CLIENT-5990] `Client::new` failed with "Connected to N node(s) but the partition table never
    formed" when a node had joined the cluster moments before. Such a node answers before it
    reports its own partition map (and, until the server has exchanged peer lists, lists no peers,
    so its map is skipped as a possible split node), and construction required every node's map.
    It now fails only when no node produced a partition map; the client starts with the maps it
    has, logs how many nodes have not reported one, and picks those up on later tends.
  * [CLIENT-5859] A single-record write retried after a client timeout could go to another replica
    instead of the master. The timeout closed the connection; when the retry then found the node's
    pool empty and waited for a new connection, the wait passed through the retry step a second
    time, which read the timeout as a non-timeout failure and moved the write to the next replica
    (and repeated the retry sleep, growing it each time). Under a node that stopped answering, writes
    were then proxied through another node and succeeded, so the first command to run out of retries
    on that node could start long after it stopped answering. A read retry was moved twice, which
    with two replicas sent it back to the node that had just failed, and a read under
    `ReadModeSc::Linearize` left the replica it must stay on. A pool-empty wait now resumes the
    attempt it interrupted.
  * [CLIENT-5862] A query or scan that ran out of retry rounds failed with a bare "Max retries
    exceeded: N" (code -1) that named no node and no cause. It now reports what a single-record
    command does: `ClientResultCode::MaxRetriesExceeded` (-11) on top, the last node's failure as
    its `cause` (a socket timeout, a refused connection, a server `TIMEOUT`), the earlier rounds'
    failures as `sub_errors`, and `node` and `iteration` (the rounds made). A query that ran out of
    its total timeout carries the same detail under its `TIMEOUT`. Code that matched the message, or
    `ErrorKind::Client` with code -1, should match `ClientResultCode::MaxRetriesExceeded`.
  * [CLIENT-5862] A query or scan round that failed on a node asked the same node again in the next
    round: every round routed every partition from the first replica, and the per-partition sequence
    that should have moved it on was never set. A node that had stopped answering while the partition
    map still named it took the whole retry budget, however many replicas could have answered. The
    partitions of a node whose stream fails, and a partition a node reports unavailable, now go to
    the next replica in the next round, and `Replica::PreferRack` avoids the node that failed. With
    one node frozen in a three-node cluster, a scan with a 1 s socket timeout that used to fail after
    its three rounds now completes after one.
  * [CLIENT-5862] A query or scan retry round ran every partition again on every node, not only the
    ones that failed: one node timing out, or one partition unavailable during a migration, repeated
    the whole query, and for a Top-K query a full rank on every node. A round after the first now
    asks only for the partitions of a node whose stream failed and the partitions a node could not
    serve. Nothing was delivered twice before either (a repeated partition resumed after its last
    record); the work was wasted, not the result wrong. A saved cursor is unchanged.
  * [CLIENT-5861] A query or scan with `Replica::Random` sent each partition to an arbitrary node, which answered
    with the partition unavailable, and failed after the retry budget with "Max retries exceeded". It
    is refused on the first call with an invalid-argument error, "Invalid replica: Random", as the
    Java and C clients do; a random replica only has meaning for single-record and batch reads, which
    the server proxies to the owning node.
  * A query or scan retry re-delivered the records still queued when the round failed: the retry
    resumed from the last record the application had taken, so the queued tail was fetched and
    delivered again, as many duplicates as the queue held. A retry now resumes after the last record
    queued. The cursor from `Recordset::partition_filter` still points at the last record consumed,
    so closing a stream early and resuming loses nothing, as before.
  * `Client::execute_udf` with a transaction in the write policy ran outside the transaction: the key
    was not added to the transaction monitor and the command carried no transaction fields, so the
    UDF's write was neither rolled back by `abort` nor covered by `commit`. It is now a transactional
    write like `put`, as in the Java client.
  * `Client::execute_udf`, `query_operate` and `query_execute_udf` did not resolve their write policy
    against the dynamic configuration, so file overrides did not apply to them.

## [3.0.0]

Upgrading from 2.x: see the [migration guide](https://github.com/aerospike/aerospike-client-rust/blob/v3/MIGRATION.md).

* **New Features**
  * [CLIENT-5387] `TlsPolicy` (Java parity): `ClientPolicy::tls_config: Option<rustls::ClientConfig>`
    is replaced by `ClientPolicy::tls_policy: Option<TlsPolicy>`, which wraps the `rustls::ClientConfig`
    (`TlsPolicy::new(config)`, or `config.into()`) and carries the settings that govern *when* TLS is
    used rather than how. **Breaking**: `policy.tls_config = Some(cfg)` becomes
    `policy.tls_policy = Some(TlsPolicy::new(cfg))`.
  * [CLIENT-5387] `TlsPolicy::for_login_only` (Java `TlsPolicy.forLoginOnly`): encrypt the
    authentication exchange and run the data plane in cleartext. The login rides TLS; the client then
    reads the node's non-TLS address (`service-clear-*`), closes the TLS connection and reconnects
    there, and every pooled/tend connection afterwards is plain TCP authenticated with the session
    token. Credentials never cross a cleartext socket: a missing, expired or rejected token is renewed
    over a short-lived TLS connection, and a cleartext `LOGIN` is refused outright. Peers are still
    discovered and validated by their TLS addresses (as in Java) and switched to cleartext one by
    one. Requires an `auth_mode` other than `AuthMode::None`. **This trades away data-plane
    encryption** and is off by default.
  * `PartitionFilter` implements `Serialize`/`Deserialize` under the `serialization` feature: the
    partition range and each partition's resume point (id, retry, bval, digest — the same fields the Go
    client persists) round-trip, so a paginated query can hand its cursor to another process and
    continue there. Deserialization rejects a cursor whose range or entries are inconsistent.
  * [CLIENT-5626] `BatchRecord` is built around one `Error`. A row is failed when `error()` is set, succeeded when
    `record` is (every answered row has one, bin-less for an operation that returns nothing), pending
    when neither is; everything about a failure — result code, in-doubt, node, server detail, cause
    chain — is read off that error: `result_code()`, `in_doubt()`, `node()`, `error_detail()`,
    `sub_code()`, `server_message()`, and `error()` itself (so `matches()` and the rest of `Error`
    apply per row). A row the server answered `KeyNotFound` or `FilteredOut` is a failed row in this
    sense, as the single-key `get` would be; the batch call still succeeds. `Error` is now
    `Clone`. **Breaking**: the public
    fields `result_code` and `in_doubt` are methods — `row.result_code` becomes `row.result_code()`.
    A client-side failure with no server code (a connection loss) reads as `result_code() == None`
    with the failure on `error()`; a client timeout reads as `Timeout`, as before. An unanswered
    row's in-doubt now follows the failure's own flag, so a timeout before anything reached the
    wire no longer marks rows in doubt.
  * [CLIENT-5626] `Error` serializes (under `serialization`) as a structured record — `kind` (the variant name,
    also `ErrorKind::name()`), `result_code`, `message`, `node`, `iteration`, `in_doubt`,
    `server_error_detail`, `sub_errors` and `source`, the last two recursively — so a serialized
    `BatchRecord` (`key`, `record`, `error`, `has_write`) carries the whole failure, not a projection.
  * [CLIENT-5626] `BatchRecord::node()` (and `BatchOperation::node()`): the node that answered, or whose failure
    stamped, a batch row, in the same `"<name>: <host:port>"` form as `Error::node()`.
  * [CLIENT-5626] `Error::matches(&[ResultCode])` and `Error::matches_client(&[ClientResultCode])` search the whole
    cause chain for any of the given codes (Go `Matches` parity); `server_result_code()` still reports
    only the first server code it meets.
  * [CLIENT-5626] `server_error::sub_code::name(rc, sub_code)` gives a subcode's constant name, scoped by its parent
    result code; `Error`'s `Display` shows it beside the number (`SubCode: 1 (OPNOT_CDT_INDEX_OUT_OF_BOUNDS)`).
    `sub_code::UNAVAIL_NODE_SHUTTING_DOWN` (3, server 8.2.1+) joins the table: the node is leaving the
    cluster, so fail over rather than retry it.
  * `ResultCode::InvalidEncoding` (29, "Invalid UTF-8 encoding", server 8.2.0+) and the
    `OpNotApplicable` subcode `OPNOT_STRING_REGEX_LIMIT_EXCEEDED` (12) are decoded instead of
    falling into `Unknown`.
  * [CLIENT-4586] `Client::create_set_index(policy, namespace, set, name)` and `CollectionIndexType::Set`: a set
    index (record presence per set) created through the sindex framework with no bin, type, context
    or expression, so the `sindex-admin` role suffices. Server 8.1.2+, reported by
    `Version::supports_set_index`. Parity with Go `CreateSetIndex` (CLIENT-4315) and Java's
    four-argument `createIndex` (CLIENT-4316). Also on the sync client.
  * [CLIENT-4390] `IndexType::Integer` (`INTEGER`) for secondary indexes on server 8.2.0+, reported by
    `Version::supports_integer_index`; `IndexType::Numeric` remains for older servers.
  * [CLIENT-5462] Query delivery reworked and an exactly-once callback API added. Records cross the
    channel in batches of up to 64 and the resume cursor now commits when a record reaches the
    consumer, not when it is parsed: a stream closed early no longer loses the records still in
    the channel buffer, and a resume from `partition_filter()` no longer skips them (measured
    before: 7.9% of a 200k scan lost on a consume-half-then-cancel loop). Scan throughput +35%
    with bin data, +56% without; paged queries -10% wall / -26% CPU. The new
    `Client::query_foreach(policy, partition_filter, statement, callback)` has the C client's
    `aerospike_query_foreach` shape: the callback runs inline on the node streams (serially per
    node, concurrently across nodes), returning `false` aborts, and the cursor commits as each
    invocation returns, so abort, cancel and resume neither lose nor repeat a record. The returned
    `QueryHandle` can `wait()`, `cancel()` and hand back a `partition_filter()` usable with
    `query()`.
  * [CLIENT-5461] The `query_foreach` callback is async: `Fn(Result<Record>) -> Fut` with
    `Fut: Future<Output = bool>`, the shape of the `batch_foreach` row hook. A pending callback
    stalls only its own node's stream; it may await freely but must not block the thread.
  * [CLIENT-5527] Metrics aligned with the metrics specification. Two tiers: `MetricsPolicy.operational`
    (default off, `with_operational`) gates every per-command instrument and the operational
    counters (connection failures by phase, close reasons, pool empty/overflow, circuit-breaker
    hits, transaction retry/error); the base tier keeps opened/closed, tend, node add/remove and the
    pool gauges. One sampler draw per call, so retries never re-roll. Histogram buckets are
    `(2^(i-1), 2^i]` spaced by `latency_shift` (default 1); `HistogramType`, `Linear` and
    `latency_base` are gone and the default policy is `millis()` (ms × 7). Connection opens tag a
    failure with its TCP/TLS/auth phase, closes carry a `CloseReason`, and the pool gauges
    (`open_connections`, `connections_in_use`, `connections_in_pool`, `connections_recovering`)
    are readable even while collection is disabled. Per-namespace `latency` spans connection
    acquire to response parsed; `bytes_sent` / `bytes_received` count exactly what crossed the
    wire on every attempt, whatever the outcome. **Breaking** for consumers of the snapshot JSON:
    every field is `snake_case` (`cluster_aggregated_metrics`, `detailed_metrics`,
    `connections_error_tls`, …) and the node label `app-id` is `app_id`.
  * [CLIENT-5498] `Client::server_cluster_name()` and `Node::cluster_name()` report the name the
    server announces, captured on every tend. The metrics `cluster` label falls back to it when
    `ClientPolicy.cluster_name` is unset, which stays a validation-only setting.
  * [CLIENT-4963] A commit that fails in doubt leaves the transaction in `TxnState::CommitFailed`,
    and `abort` is refused from there (`TxnFailed`): the server may still be rolling the
    transaction forward, so an abort could discard writes it is committing. Retry the commit.

* **Improvements**
  * Assigning a scan or query's partitions to nodes costs a fraction of what it did. The loop took
    each partition's status lock four times and cloned and dropped the node twice, four atomics on a
    counter every in-flight query shares; it now takes the lock once, looks the namespace up once per
    round and selects each node borrowed from that table, so the per-partition cost is an index and a
    push. A 10-record secondary-index query over all 4096 partitions went from 0.22 ms to 0.11 ms of
    client CPU at one in flight and from 5.1 ms to 0.13 ms at sixteen. Two `Node` objects that share
    a name during a map transition now keep separate `NodePartitions`, as the Java client does. The
    point-operation selectors (`Sequence`, `Master`, `MasterProles`, `PreferRack`, `Random`) lose a
    clone each, and `PreferRack` no longer copies the rack list per call.
  * `AuthMode` no longer prints the password in `{:?}`; `task::Status` compares with `==`; every
    expression and operation builder is `#[must_use]`, so a built-and-dropped expression warns.
  * The workspace builds clean under `clippy::pedantic` + `clippy::nursery` (core) and default clippy
    (every other crate, the examples, the benchmark tool and the integration tests) for every feature
    set, including `rt-async-std`. Visible side effects: `ToValue`/`FromValue` for `HashMap` accept
    any hasher; a secondary-index query plan missing its index name or range is an error instead of
    a panic; `Value::Unknown` reaches Lua as bytes through the same arm as a blob.
  * Packaging: `rt-async-std` together with `tls` fails with the one-line "TLS support is only
    available for the tokio runtime" guard instead of trait-bound errors in the connection layer.
    `aerospike-rt` defaults to `rt-tokio` so it builds, documents and publishes on its own; the
    client crates depend on it without default features and still choose the runtime through
    their `rt-*` feature. The published `aerospike` tarball carries only the sources, examples,
    benches, tests and the four documents (no CI, registers or agent notes); every crate ships the
    full Apache 2.0 licence text; the in-tree crate versions are spelled once in
    `[workspace.dependencies]`; unused dependencies (`lazy_static`, `bencher`, `ripemd`) and
    core's direct `tokio` dependency are gone.
  * Dependencies: `tls` builds rustls with the `ring` crypto provider instead of `aws-lc-rs`, so
    building the client needs no cmake or C toolchain and exactly one provider is compiled in (a
    crate that also enables rustls's `aws-lc-rs` must install a process-level `CryptoProvider`,
    as rustls requires). Password hashing uses the `bcrypt` crate instead of `pwhash`; the hashes
    are byte-for-byte the same (`$2a$`, cost 10, the fixed Aerospike salt). The YAML provider
    reads with `serde_norway` (serde_yaml's maintained continuation) instead of `serde_yml`.
    `rt-async-std` is maintenance only: async-std is discontinued upstream, so the runtime stays
    for existing users and may be removed in a later major release.
  * Repository: `CONTRIBUTING.md` and `SECURITY.md`; the README's sync section describes the
    self-driving blocking client (no Tokio runtime to set up).
  * Four internals stay reachable for language bindings, hidden from the documentation:
    `query::PartitionStatus` with `PartitionFilter::partitions` (rebuilding a cursor),
    `Statement::set_aggregate_function`, the `Txn::set_state` test hook and `Txn::set_timeout`
    (a settable timeout attribute on a transaction the binding already built).
  * `Client::is_strong_consistency(namespace)` is a documented API: a synchronous lookup in the
    cached partition map that bindings call per command to pick the AP or SC policy.
  * `BatchOperation::into_batch_record(self)` moves a finished row's `BatchRecord` out without
    cloning the key, for callers that hand rows on by value.
  * `PrivilegeCode::Unknown(u8)`: a privilege code the server reports that this client has no
    name for is kept with its raw value instead of failing the role query as a bad response.
  * [CLIENT-5351] Batch sub-requests check their connection out of the pool queue chosen by the
    group's first digest byte, as single-key commands do, instead of always queue 0, so batch load
    spreads across `conn_pools_per_node` (ported from 2.2.0).
  * [CLIENT-5409] Record streams park until the producer wakes them instead of busy-polling an
    empty channel; the per-node partition state is locked once per stream body rather than once
    per record, the shared tracker is released before a record is pushed (a full queue no longer
    stalls every other node's stream), and the buffered read cache grows from 4 KB to 64 KB.
  * [CLIENT-5414] `TCP_NODELAY` is set on every connection.
  * [CLIENT-4581] README: an "AI coding agent entry point" section (where the API lives, how to
    select features, how to verify generated code), referenced from `AGENTS.md`.
  * [CLIENT-5291] API documentation pass over the client, expressions, path operations, record
    sets and result sets, plus docs.rs metadata for the crates.
  * [CLIENT-5292] CI: a line-coverage gate for `aerospike-core` merged across the community,
    enterprise AP and enterprise security test legs, and a reusable nightly workflow.
  * CI: pull requests now gate on clippy with warnings denied across every documented feature
    set, rustdoc with warnings denied, a docs.rs-style nightly build, a packaging dry run, each
    feature compiled on its own (`cargo hack`), and a build on current stable beside the MSRV;
    the server legs test the default feature set (`tls`, `dynamic-config`) and `lua` on Tokio,
    `dynamic-config` on async-std, and the blocking client's own suite; one server version
    (8.2.0.0) everywhere; every action pinned to a commit; the legacy Travis/AppVeyor-era
    `build.yml` and `.appveyor.yml` removed. The tag-push release workflow runs the same gate
    before it packages anything.

* **Bug Fixes**
  * `#[derive(RecordMapper)]` compiles again outside `aerospike-core`: the generated `from_record`
    read the private `Key::user_key` field directly and failed with "field `user_key` of struct
    `Key` is private" in any crate using the derive. It now goes through the public
    `Key::user_key()` accessor. The new `object_mapping` example exercises the derive.
  * An `operate` whose operations are all reads routes like a read: the policy's `replica` and
    `read_mode_sc` pick the node, as they do for `get`. It used to take the write routing, so
    `PreferRack`, `MasterProles` and `Random` were ignored and the SC read-mode rules never applied.
    A lone read-with-ops row in a batch, which runs as a single-key `operate`, now routes the same
    way it would inside a larger batch. An operate containing any write is unchanged.
  * A single-key command on a namespace missing from the partition map (or before the map is
    populated) now fails at once with `InvalidNamespace` (20), matching the batch path and the Java
    client. It used to retry the routing failure until the budget ran out and report
    `MaxRetriesExceeded` (-11), with the real cause buried in `source` and `sub_errors`.
  * Background queries (`query_operate`, `query_execute_udf`) treat `KEY_NOT_FOUND`
    (result code 2) as "set absent on this node" and succeed, matching the Java
    client. A 3-node cluster returns that code from nodes that do not hold a
    fresh, empty set.
  * A batch whose `total_timeout` elapsed outside the retry loop's own deadline checks returned a
    bare timeout and **dropped every row of that node group**: the caller's `BatchOperation`s came
    back as placeholders. The whole-command deadline is now a terminal failure like any other — the
    error is a client timeout and in doubt, and every unanswered write row is stamped TIMEOUT and
    in doubt with its key intact.
  * Single-key retry exhaustion now reports `MaxRetriesExceeded` (-11) like the batch path and the Go
    client; it used to report the timeout code 9 (which Java keeps behind its `Timeout` exception type,
    mirrored here by `ErrorKind::Timeout`).
  * [CLIENT-5626] Batch rows the server answered `KeyNotFound` or `FilteredOut` lost the server's extended error
    detail (the server's "filtered out by ..." message): the multi-key parser read it and discarded it.
  * [CLIENT-5624] A batch row served by the single-key path (its key alone on its node) keeps the
    server's error detail (subcode, message) on the row, as the multi-record path does.
  * [CLIENT-5474] A batch row served by the single-key path is stamped on a client-side failure the
    way the multi-key path stamps unanswered rows: `TIMEOUT` for a client timeout, otherwise the
    server code when there is one, and in doubt when the failure is. The same failure used to be
    reported three ways in one batch depending on how the keys hashed across nodes.
  * [CLIENT-5533] A batch delete whose key is alone on its node returns a bin-less `Record` with the
    generation and expiration, as the grouped path and the Java client do; `None` means not found
    or failed on both paths. Rows that carry no key fields no longer echo an all-zero placeholder
    key, and rows without operations report `results: None`.
  * The `batch_operations`, `query` and `timeout_configuration` examples defaulted to port 3100 when
    `AEROSPIKE_HOSTS` is unset; every other example and the test harness use 3000.
  * **Breaking**: `ErrorKind::BatchFailed` and `Error::batch_failed` are removed. They carried a copy
    of the batch rows inside the error, which was needed when `Client::batch` returned results by
    value; since results land in the caller's own operations, a failed batch returns the failure that
    ended it and nothing had produced the variant. `ClientResultCode::BatchFailed` (-16) stays as a
    reserved, never-produced value.
  * Nine client-built server errors passed message text (or nothing) as the *node*, so `Display`
    printed `node=<message>` and `base_message()` lost the text.
  * `ResultCode` descriptions corrected from the server/Java strings: `AlwaysForbidden` ("Operation not
    allowed"), `PartitionUnavailable` ("Partition unavailable"), `FilteredOut` ("Command filtered
    out"), `LostConflict`, and the allowlist codes no longer say "whitelist".
  * Serializing `Value::Infinity`, `Value::Wildcard` or a `Value::MultiResult` is a serde error
    instead of a panic. **Breaking**: `From<Value> for i64` is now `TryFrom<Value>` (and
    `TryFrom<&Value>`) with the crate `Error`, like every other `Value` conversion —
    `let n: i64 = value.into()` becomes `let n = i64::try_from(&value)?`.
  * [CLIENT-5492] `Error::base_message` for a server failure is the result code's descriptive string (`Key already exists`),
    not the variant name. Info-command failures (`FAIL:<code>:<message>`) keep the server's text as the base
    message under the server's code (`Error::info_command_failure`) instead of filing the text as the node and
    wrapping the code in a client error; an out-of-range code no longer panics. `BinNameTooLong` reads
    "greater than 15 characters", the server's actual limit, and `FailForbidden` reads "Operation not
    allowed at this time" (a stray rename had produced "OperationType").
  * `Error::base_message` for a UDF failure (`ErrorKind::UdfBadResponse`) is the UDF's `FAILURE` text, bare,
    as for a server failure; it no longer carries a `UDF Bad Response: ` prefix. `Display` and the serialized
    `message` follow.
  * A query or scan that fails at start-up (a filter expression the server cannot build, say), a
    background query or UDF job that fails, and a failed transaction verify, roll, close,
    mark-roll-forward or add-keys reply all reported a bare result code. The server's extended error
    detail (subcode, message, expression trace) rides in those replies too and is now surfaced on the
    error, as it already was for single-record and batch commands.
  * **Breaking**: `sub_code::FILTERED_META` and `sub_code::FILTERED_BINS` are removed. The server
    defines no subcodes under `FilteredOut` and never sent them; a filtered-out row explains itself in
    its message only.
  * Malformed or truncated server replies are reported as `BadResponse` errors instead of
    panicking the calling task: every length the server declares (field, operation, particle,
    msgpack element and ext sizes, batch row index, compressed and decompressed sizes, the
    partition bitmap) is checked before it is trusted, a hostile element count no longer drives a
    multi-gigabyte allocation, a map key of a type the server never sends is rejected before it
    reaches `Hash`, and a non-numeric version string no longer panics the tend task. The tend loop
    also survives a panic in one cycle and logs it rather than silently freezing the cluster view.
  * A query whose producer task failed could leave `Recordset` consumers waiting forever; the sink
    is now closed from a drop guard however the task ends.
  * `Client::close` cancels the dynamic-config watcher and waits for the tend task, so cleanup is
    complete when it returns. A node's partition map is merged on a scratch copy, so a parse error
    part-way through no longer leaves the shared map half updated.
  * Host names are resolved through the async runtime instead of blocking a worker thread on the
    system resolver during tend and seeding; the YAML config provider reads its file the same way.
  * The retry backoff ignores non-finite multipliers and caps the sleep at 60 s; an empty `exp_let`
    or `def` is an `InvalidArgument` instead of an underflow; more than 65535 operations or bins in
    one request is an `InvalidArgument` instead of a corrupt request.
  * Per-attempt "Parse result error" and node-error log lines are `debug!` (they were `warn!` at
    full request rate during an outage); the YAML provider warns once per distinct problem instead
    of once per poll.
  * Lua `bytes` values grow to at most 128 MiB; every mutator reports failure past that instead
    of exhausting memory.
  * [CLIENT-5386] The retry context's `iteration` counts the attempts actually made: `max_retries = 0`
    reports one try, not two. The counter was bumped before the budget check, so the pass that only
    discovered the budget was spent counted as an attempt, one more than Java reports.
  * [CLIENT-5425] The per-namespace `bytes_received` metric always recorded 0: it read a counter the
    timeout-recovery code resets at every read-phase transition. Received bytes are now accumulated
    separately across a command's read phases.
  * [CLIENT-5457] `Client::commit` reports an abandoned roll-forward as an `ErrorKind::Commit` error
    with `CommitErrorType::RollForwardAbandoned`, so the cause is not dropped; it used to return
    `Ok(CommitStatus::RollForwardAbandoned)`. The `CommitStatus` variant stays so existing matches
    compile.
  * [CLIENT-5529] `Record::time_to_live` floors "now" to whole seconds before subtracting, as the
    Java, Go and C clients do. It reported one second less than them at every instant but the top
    of the second, and two seconds less when a second ticked between write and read.
  * [CLIENT-5581] A batch row whose key is alone on its node now carries the same bins as a row
    grouped with other keys on one node.
  * [CLIENT-5562] A batch UDF row whose UDF returns nil carries `SUCCESS: Nil` when its key is alone
    on its node, as a grouped row does, instead of no bins. `Client::execute_udf` still returns
    `Ok(None)` for a nil return.

* **Breaking Change**
  * **Breaking**, API lockdown before 3.0.0 (see `MIGRATION.md`):
    `Client::cluster` is private; use `Client::nodes`, `node_names`, `get_node`, the new
    `random_node` and `cluster_name`. The `Node`, `NodeMetrics` and `Txn` mutators that drove the
    tend loop and the transaction state machine are crate-private (Rust code sets the timeout
    at construction with `Txn::with_timeout(self, d)`); `PartitionFilter`'s `done` and `retry` fields
    are private, and `partitions` and `PartitionStatus` are hidden from the documentation (see
    *Improvements*). `BatchPolicy::filter_expression` the field is gone: the batch-wide filter
    is `base_policy.filter_expression`, which is what the encoder always read. The server-defined
    enums `ResultCode`, `ClientResultCode`, `ErrorKind`, `PrivilegeCode` and `Value` are
    `#[non_exhaustive]`, so matches on them need a `_` arm; the client-side sets (`AuthMode`,
    `Replica`, `QueryDuration`, `ReadTouchTtl`, the index, UDF-language, command-type, transaction
    and task status enums) stay exhaustive, so adding a variant to one is a breaking change. `EqFilterValue`,
    `RangeFilterValue`, `MapLike` and `Task` are sealed. The wire-level
    query-plan types, `ParticleType` and the AEL packing helpers are hidden from the documentation;
    `CITRUSLEAF_EPOCH` is `citrusleaf_epoch()` and `CITRUSLEAF_EPOCH_UNIX_SECS`. `BatchOperation`
    is an opaque struct: its variants (`Read`, `Write`, `Delete`, `UDF` and the hidden transaction
    rows) can no longer be matched or built by hand; use the constructors and the result accessors.
    `ErrorKind` drops the `Base64`, `PwHash`, `Async` and `BatchRow` variants, and the error
    constructors other than `client_error`, `invalid_argument` and `chain_error`, plus the retry
    bookkeeping (`set_in_doubt`, `with_retry_context`, `wrap`, `chain_cause`, `keep_connection`,
    `is_pool_empty`), are crate-private. `Statement.filters`/`add_filter` are `filter`/`set_filter`
    and `Statement.aggregation` is private. The six `Filter::geo_*_cit` constructors are replaced by
    `Filter::collection_type(cit)`, which chains on any filter. The policies' `filter_expression()`
    getters return `Option<&Expression>`. Every builder that stores a name or string value takes
    `impl Into<String>` (the expression bin builders, `Bin::new`, the operation builders, `Filter`,
    `Statement::new`), so `int_bin("a")` and `Bin::new("a", v)` work; an argument spelled
    `"a".into()` no longer infers. `Key::new` takes its two strings independently and
    `Key::key_with_digest` is the infallible `Key::with_digest`.
    `Client::get` takes `bins: impl Into<Bins>` without the `Send + Sync + 'static` bounds. Lists
    have one shape: stored lists (`BatchOperation::write/read_ops/udf`, `Statement::set_operations`,
    `Operation::context`, `Filter::context`) take `impl Into<Vec<_>>`, borrowed lists (`operate`,
    the UDF `args`, every builder `ctx`) take `&[_]`, and no list is wrapped in `Option`;
    `batch_foreach` takes `&mut [BatchOperation]` like `batch`; the UDF module parameter is
    `package_name` on `execute_udf` and `BatchOperation::udf`. `query_operate` applies the
    statement's own operations (`Statement::set_operations`) instead of a second list;
    `Statement::set_aggregate_function` is hidden from the documentation (see *Improvements*), the
    client's aggregate methods take the UDF; `MapWriteMode` is removed in favour of `MapWriteFlags`
    (`MapPolicy::new(order, flags)`,
    `with_persisted_index`), and the expression `put`/`put_items` now send the policy's flags. The
    deprecated filter macros (`as_eq!` and friends) and the server-deprecated `device_size()` /
    `memory_size()` expressions are removed. `Key`, `Sampler`, `CdtContext` and `LoopVarPart` keep
    their invariants behind private fields and accessors (`key.digest()` and friends).
    `ClientPolicy::set_auth_mode` no longer returns a `Result`, `RecordMapper::id` returns one,
    the `TryFrom<Value>` impls fail with the crate `Error`, and a password bcrypt refuses fails
    `Client::new` instead of panicking on the first connection. `Recordset::partition_filter` and
    `QueryHandle::partition_filter` are plain methods. The blocking client returns
    `aerospike_sync::Task<T>` with blocking waits, takes a plain `bool` closure in `batch_foreach`,
    and gains `query_foreach` with a blocking `aerospike_sync::QueryHandle`. Both clients
    implement `Clone` (a clone shares the cluster) and no longer carry hand-written `unsafe impl
    Send/Sync`: a compile-time assertion checks the property from the fields instead. Derives filled
    in: `Key: Hash`, `PartitionFilter: Clone`, `Copy` on the small policy enums, `PartialEq` on every
    policy, `Record`, `Statement` and `Filter`, `UdfLang: Copy + Eq + Hash`, `Bins` from
    `Vec<String>`; `TlsPolicy.config` is an `Arc<rustls::ClientConfig>`, shared with the
    connector instead of cloned per connection. `Hash for Value` is total (a map with an invalid
    key type errors when encoded instead of panicking when hashed), `Replica` is exported at the
    root, `Record::expiration()` is new, the dynamic-config section types are public and
    documented, and `Value::particle_type` is crate-private. The `Policy` trait is no longer
    exported. Acronyms in identifiers are `UpperCamelCase`: `BatchUdfPolicy`, `UdfLang`, `ReadModeAp`/`ReadModeSc`,
    `ReadTouchTtl`, `HllPolicy`/`HllWriteFlags`, `Value::GeoJson`/`Value::Hll`, `AuthMode::Pki`,
    `PrivilegeCode::{UdfAdmin, SindexAdmin, ReadWriteUdf}`, `ResultCode::XdrKeyBusy`,
    `QueryDuration::LongRelaxAp`; enum variants are too: `ExpType::{Nil, Bool, Int, String, List,
    Map, Blob, Float, Geo, Hll}`. Every flag set is one shape, a newtype with SCREAMING constants
    combined with `|` (`ListWriteFlags::ADD_UNIQUE | ListWriteFlags::NO_FAIL`), `bits()` and an
    unchecked `from_bits()` for flags the server knows before the client does: `ListWriteFlags`,
    `ListSortFlags`, `MapWriteFlags`, `BitwiseWriteFlags`, `BitwiseResizeFlags`, `HllWriteFlags`,
    `ExpWriteFlags`, `ExpReadFlags`, `RegexFlags` (was `RegexFlag`, and `regex_compare` takes it),
    plus the existing string and path flags with a private field. Policy `flags` fields are typed,
    the `To*FlagsBitmask` traits and the flag-combining `new_with_flags` constructors are gone,
    and `bitwise::resize` takes `BitwiseResizeFlags` instead of an `Option`. `ListReturnType` and
    `MapReturnType` are newtypes with selector constants and `.inverted()`; the `Inverted`
    variant, the `Inverted*Return` wrappers and the `To*ReturnTypeBitmask` traits are gone. Policies
    stay plain structs with public fields, built from `Default` by mutation or struct-update
    syntax (see the `policy` module docs).
  * **Breaking**: `replica` moved from `ReadPolicy`, `QueryPolicy` and `BatchPolicy` to
    `BasePolicy`, so write policies carry it too. A write with `Sequence` or `PreferRack` now
    moves to the next replica when retried, as in the Java and Go clients, instead of always
    targeting the master. `BatchPolicy::write_default()` (`max_retries` 0) is the parent policy
    for batches with writes. A write command's client-side failure after the request was sent is
    always in doubt, not only on timeout and connection errors.
  * [CLIENT-5582] A single-key `operate` keeps every op's answer in `Record::bins`, a write's
    `Value::Nil` included, as the batch path already does. A bin written and then read in one call
    holds `Value::MultiResult([Nil, …, value])` in op order instead of the bare value, and a
    write-only operate reports each written bin as `Nil` instead of returning no bins. Read an op's
    answer at its index in `Record::results`, or take the last element of the bin's `MultiResult`.
    An op that names no bin (`touch`, `get_header`) answers in `results` only; it never creates a
    `""` bin, on either path.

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
