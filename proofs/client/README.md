# Proofs of the client

Machine-checked properties of the Rust client. The proofs live next to the code they are about, in
modules compiled only for the tool that runs them, so a normal build never sees them:

| Tool | What it checks | Where | Compiled under |
| --- | --- | --- | --- |
| [Kani](https://model-checking.github.io/kani/) (bounded model checker) | a property for every input of a function, panics and overflow included | `#[cfg(kani)] mod proofs` | `cargo kani` |
| [loom](https://docs.rs/loom) | a property under every interleaving of a few threads | `#[cfg(all(test, aerospike_loom))] mod loom_tests` | `--cfg aerospike_loom` |

```bash
proofs/client/kani.sh                 # every Kani harness, about five minutes
proofs/client/kani.sh age_keeps_the_invariant
proofs/client/loom.sh                 # every loom test, about one minute
```

Kani is installed with `cargo install --locked kani-verifier && cargo kani setup`. The proofs were
written against Kani 0.68. `kani.sh` stops a solver that passes `KANI_MEM_GB` (default 10) or
`KANI_TIMEOUT` seconds (default 600): Kani itself has no memory limit, and a harness that does not
fit takes the machine with it.

CI runs both (`.github/workflows/proofs.yml`): every night on `v3` with the nightly workflow, and
on a pull request that touches a file with a proof or the code around it. Under
`aerospike-core/src/` those are `net/`, `cluster/`, `msgpack/`, `metrics/`, `commands/buffer.rs`,
`commands/retry_rules.rs`, `commands/error_rules.rs`, `query/round_rules.rs`,
`query/top_k_merge.rs`, `batch/row_rules.rs`, `txn_rules.rs`, `vector.rs`, `sampler.rs` and
`key.rs`; beside them `aerospike-core/Cargo.toml`, this directory and the workflow itself. The
list in the workflow is the one that counts: a file that gets its first proof is added there. The
callers of the rules (`client.rs`, `txn.rs` and the commands) are not in it, so a change of a
caller alone is checked by the nightly run. It is not a required check, and the pull-request gate does
not run it: the proofs take minutes, and a harness that stops fitting must not block other work.
The Kani version is pinned there.

The cfg is `aerospike_loom` and not `loom`, because `--cfg loom` also switches tokio to its own loom
build, which does not compile here.

## What is proved

### Buffer pool (`aerospike-core/src/net/buffer_pool.rs`)

The pool is generic over what it holds. The client holds `Vec<u8>`; the proofs hold a token with a
capacity and no memory, which is what keeps them small. The invariant, for every class: no more
buffers in a generation than the class has slots, and every buffer held is empty and has exactly
the capacity of its class.

| Property | Harness |
| --- | --- |
| The classes are the powers of two from the minimum to the maximum, for every maximum up to `1 << 63`, with no overflow | `new_builds_*` |
| A size maps to the smallest class that fits it, or to none | `tier_index_is_the_smallest_class_that_fits` |
| `get` returns at least the room asked for, empty, and keeps the invariant | `get_gives_room_and_keeps_the_invariant` |
| `put` keeps a buffer of a class's capacity while a slot is free, keeps that very buffer, and keeps the invariant | `put_of_the_*` |
| `put` of any other capacity keeps nothing | `put_of_any_other_capacity_keeps_nothing` |
| `age` keeps the invariant; `get` and `age` never add to what is retained | `age_keeps_the_invariant`, `get_and_age_only_take_away` |
| Two aging passes with no traffic free everything | `two_idle_passes_free_everything` |
| A buffer taken and returned between two passes survives the second | `a_buffer_in_use_survives_aging` |
| `get` takes from the current generation before the previous one | `get_prefers_the_current_generation` |
| One aging pass per interval, for every clock value | `the_throttle_lets_one_pass_through_an_interval` |
| The same with two and three threads racing, and a class within its slots under concurrent `put` | `loom_*` |

### Buffer lease (`aerospike-core/src/commands/buffer.rs`)

| Property | Harness |
| --- | --- |
| A size that fits never leases; a size above the threshold that does not fit always leases | `a_size_that_fits_*`, `a_size_above_the_threshold_*` |
| A buffer larger than the connection may own is given up at the first size under the threshold | `a_lease_is_given_up_for_a_small_size` |
| After one resize the same size never leases or gives up again | `the_plan_settles` |
| Growth in place never passes the limit of what the connection may own | `growth_in_place_stays_under_the_limit` |
| Dropping a buffer returns a lease of either class and returns nothing else | `drop_*` |

### Connection pool (`aerospike-core/src/net/connection_pool.rs`)

A queue counts its slots: a slot is in use from the moment it is reserved until it is released,
whether its connection is idle in the queue, out with a command, being opened, being probed by tend
or being recovered. The accounting (`Slots`) is generic; the proofs hold a token in place of a
connection. The invariant: `idle connections <= reserved slots <= capacity`. It holds while each
caller keeps two rules: only the holder of a reserved slot parks a connection, and a slot is
released once, by its holder. The `Slot` guard keeps the rules for the code that opens connections:
dropping it releases the slot, putting a connection on it hands the slot on.

| Property | Harness |
| --- | --- |
| A slot is reserved exactly when one is free | `a_slot_is_reserved_exactly_when_one_is_free` |
| A release by the holder keeps the invariant; the count never goes below zero | `a_slot_released_by_its_holder_*`, `a_release_never_takes_the_count_below_zero` |
| A connection parked on a held slot is always kept, and is the next one taken | `an_item_parked_on_a_held_slot_*` |
| A connection parked on a full queue is given back, not dropped silently | `an_item_parked_on_a_full_queue_is_given_back` |
| Taking a connection leaves its slot reserved | `taking_an_item_leaves_its_slot_reserved` |
| A connection is marked with the time of its return as it is parked, with the queue held: the idle items are in the order of their deadlines, so when the oldest has time left each has | `the_item_parked_first_expires_first_in_a_queue_of_*`, `an_item_given_back_is_not_marked`, `loom_the_marks_follow_the_order_of_parking`; on real connections, test `the_connection_returned_first_has_the_earliest_deadline` |
| Commands take the newest connection, the idle sweep the oldest | `the_newest_is_taken_first_and_the_oldest_is_the_tail` |
| The sweep takes the oldest only when it is wanted, and skips a queue in use instead of waiting | `the_oldest_is_taken_only_when_wanted`, `a_queue_in_use_is_skipped` |
| Closing takes every idle connection, and releasing each slot keeps the invariant | `closing_takes_every_idle_item` |
| A closed queue stays empty and gives out no slot: a connection parked on a slot taken before the close is given back | `a_closed_queue_keeps_nothing_and_gives_out_no_slot`; on a real node, tests `a_connection_returned_to_a_closed_node_is_closed`, `an_open_that_ends_after_the_node_closed_is_not_kept` |
| The limit is shared out whole among the queues, no two shares more than one apart | `the_capacity_is_shared_out_whole`, `the_shares_of_up_to_four_queues_add_up` |
| Going round the queues stays in bounds and looks at each queue once, from any hint | `the_next_queue_is_one_on_going_round`, `a_round_looks_at_every_queue_once` |
| The sweep never closes the floor (`min_conns_per_node`), never touches a fresh connection, never keeps alive one it is waiting to retire | `the_idle_sweep_keeps_the_floor_and_leaves_the_fresh_alone` |
| The sweep goes round the queues one connection at a time and ends by itself. On every pool of up to three queues of three idle connections, with every floor: it closes the expired that the floor allows and nothing else, keeps alive only what the floor needs, and leaves every queue settled | test `the_idle_sweep_settles_every_small_pool` (on `sweep_queues`, the order the node's sweep runs) |
| The idle status of a connection is where its deadline is: expired at or past it, expiring inside the horizon, fresh beyond; as time passes it only moves towards expired | `the_idle_status_is_where_the_deadline_is`, `the_idle_status_only_moves_towards_expired` (`net/connection.rs`) |
| Only a connection in the ready state is kept idle: every other state is closed on return and its slot released | test `only_a_ready_connection_is_kept_idle` |
| A queue with no slots holds nothing and gives out nothing; a pool with such queues serves from the others | `a_queue_of_no_slots_holds_nothing`, test `a_pool_with_queues_of_no_slots_works_round_them` |
| The cluster-wide count of background opens never passes its threshold and every place is given back; a threshold of zero counts nothing | `a_place_is_taken_under_the_threshold_and_given_back`, `loom_background_opens_never_pass_the_threshold` (`cluster/node.rs`) |
| Filling to `min_conns_per_node` opens no more than is missing, counting the connections in use and being opened: each open holds a slot first, so the capacity proof bounds it | test `fill_min_conns_does_not_overshoot_when_connections_in_flight` |
| With threads racing: reservations never pass the capacity; a held slot always has room; opening, taking and closing together lose no slot, release none twice and leave the closed queue empty, and so does a return during the close; the same for a return during the sweep; a `Slot` dropped unused goes back once | `loom_*` in `connection_pool.rs` |

### Wire decoding (`commands/buffer.rs`, `value.rs`, `msgpack/decoder.rs`, the reply parsers in `commands/`)

A reply is bytes the server sent. Whatever they are, decoding gives a value or an error: no panic,
no read outside the reply, no stack that grows with the reply, no allocation that grows with a
count the reply declares. Three functions carry it, each proved for every input: every fixed-width
read goes through `bytes_at`, every field header through `field_at`, and the size of a body through
`body_size_of`. The readers of `Buffer` return a `Result`, so a parser cannot index past the reply
whatever it checked before.

The proofs cover those three functions. The parsers above them were not tried under Kani: each
builds its values on the heap and loops over the reply, the two things that made harnesses not fit
in the pools. They are held by tests: one for each fault that was found, and a sweep (`any_*`). The sweep gives a parser a reply it is known to read and then that reply damaged
in every small way (`mangle.rs`: cut at every length, each bit flipped, each byte set to 0, 0x7f,
0x80 and 0xff, random runs, random bytes; about 1,300 replies a sample, the same on every run).
The parsers of a stream and of a batch read from a connection; `BufferedConn::over` gives them a
reply the test wrote, with no socket.

| Property | Harness or test |
| --- | --- |
| A read of 1, 2, 4 or 8 bytes at any place of any reply of up to 8 bytes gives the bytes that are there exactly when all of them are, and nothing otherwise; no place overflows. The length is the bound of the harness: the read looks at no more than its own bytes and the length of the reply | `a_read_of_*_gives_the_byte*_that_*_there` |
| A number shorter than its width and a GeoJSON value shorter than its header are errors | tests `a_number_shorter_than_its_width_is_an_error`, `a_geojson_particle_shorter_than_its_header_is_an_error` |
| A value ends where the reply says it does: the cursor is moved by the declared length whatever the value took, and a value that took more is refused | test `a_particle_ends_where_its_length_says` |
| Lists and maps nest to 128 and no deeper, in a value and in the server's error detail: one level more is an error, and four million levels do not touch the stack | tests `nesting_deeper_than_the_limit_is_an_error`, `a_value_nested_deeper_than_the_limit_ends_the_walk` |
| A row's digest is 20 bytes: a digest field of another length is an error, for a plain row and for a Top-K row | test `a_digest_of_another_length_is_an_error` |
| The body of a reply is its size less its header, and a reply smaller than its header has none: no header underflows | `the_body_of_a_reply_is_its_size_less_its_header`, test `a_reply_smaller_than_its_header_has_no_body` |
| A field that is read is all in the reply and is the field the bytes say, for any reply of up to 12 bytes: no length, 0 and `u32::MAX` included, reads outside the reply or overflows | `a_field_that_is_read_is_all_in_the_reply` |
| The bins of a record are read from where its fields end: after a field that is not all in the reply no record is made | test `a_record_after_a_field_that_is_not_all_there_is_refused` |
| A field of no length, or longer than the reply, is an error in every parser that walks fields; a field of a user or a role ends where its length says | tests `a_field_of_no_length_is_refused`, `a_field_is_held_to_its_length`, `a_field_that_is_not_all_there_is_an_error`, `a_field_shorter_than_its_header_is_an_error` |
| Any damaged reply is a value or an error, and a value that is read ends inside the reply: a particle of every type (read as its own type and as every other, with its length, one less and one more), a msgpack value, the body of a record, the fields of a row, a batch row, a user and a role record, the server's error detail, the fields of a transaction reply, a field section walked each of the three ways, a compressed reply (inflated to its size, to less and to more), a vector | tests `any_particle_is_a_value_or_an_error`, `any_bytes_are_a_value_or_an_error`, `any_body_is_a_record_or_an_error`, `any_fields_are_read_or_refused`, `any_row_is_parsed_or_refused`, `any_record_is_read_or_refused`, `any_detail_is_read_or_dropped`, `any_fields_give_a_deadline_or_an_error`, `any_field_section_is_walked_or_refused`, `any_compressed_reply_is_inflated_or_refused`, `any_vector_is_read_or_refused` |

| A skip past the reply is an error and moves nothing; the room asked for a list or a map is held to the bytes left, whatever count the reply declares | tests `a_skip_past_the_reply_is_an_error_and_moves_nothing`, `the_room_for_a_list_is_held_to_the_bytes_left` |

The tests were checked against 21 mutants, each a fault that was fixed or a bound that was already
there, taken out again. Two survived and got the two tests of the last row: an unchecked `skip`
is caught by the next read, and a capacity of four billion elements is granted on a system that
lends memory before it is used, so neither showed. One is equivalent: with the walk of the fields
made quiet again before the bins of a record, no record is made of the wrong bytes any more,
because the header reader now leaves the cursor at a bad field, and bytes that are a bad field are
never a good operation. The walk stays strict there for the error it gives. Three subtractions
that are now checked (`field_len - 1` and `data_size - 1` in the row parser, the length of a
blob's type byte) have no mutant: a checked read before each fails first.

### Wire encoding (`commands/buffer.rs`, `msgpack/encoder.rs`, `commands/admin_command.rs`, the `estimate_size` and `write_to` of values, operations and filters)

A request is built in two passes: the first adds up its size, the second writes it into a buffer
of that size, with writes that index the buffer. Nothing in the writer checks one pass against the
other. A size counted too small is a panic; one counted too large sends stale bytes after the
request, which the server reads as the start of the next one. Every length and count in a request
is also a number the writer computed apart from the bytes it then wrote, and many are narrower
than the `usize` they come from.

The tests build requests and read them back the way the server does (`request_tests.rs`:
`request_of`, and `rows_of` for the rows of a batch). The reader takes nothing on trust: the first
word must be the version, the type and the size of what follows, the fields and the operations
must be as many as the header counts, each of the length it declares, and the request must end
where its buffer ends. The requests come from a generator with a fixed seed (`Gen`): keys, values
of every type nested three deep with lengths on the edges of the msgpack headers, operations of
every family with and without a context, filter expressions, policies with every field drawn, and
a transaction in each state a command meets it in. A request the client refuses is fine; one it
builds must add up.

The msgpack numbers and headers, the header of a field and the first word of a request are small
enough for Kani and are proved for every input. A harness writes into a buffer made without a
resize (`Buffer::for_proof`) and reads the bytes back by the msgpack specification, which it
spells out for itself.

| Property | Harness or test |
| --- | --- |
| The size counted is the size written, and every length and count is the length and count of what follows: put, delete, touch, exists, get (all bins, named bins, header only), operate, UDF | test `every_single_record_request_adds_up` |
| The same for a batch, and for its rows: reads, writes, deletes and UDF calls, rows that repeat the one before, with a filter on the batch, on a row or on neither, in and out of a transaction | test `every_batch_request_adds_up` |
| The same for a query, foreground and background, with each kind of filter, with operations or bin names; the partitions a node is asked for are sent as two bytes for a whole one, a digest for one under way, and an index value beside the digest when a filter is set | tests `every_query_request_adds_up`, `a_query_carries_its_partitions` |
| The same for the five commands of the transaction machinery, with and without the room kept for compression | test `every_transaction_command_adds_up` |
| A read carries its strong-consistency read mode, its AP read mode and its request for a compressed reply; a batch carries the read mode in its rows and not in its header | tests `a_read_carries_its_strong_consistency_read_mode`, `a_read_carries_its_ap_read_mode_and_its_compression`, `a_batch_carries_its_read_mode_in_its_rows` |
| The header of a write is what its policy says, bit by bit, with its generation and its time to live: checked against a table written apart from the writer. A command that only writes carries no read mode and asks for no compressed reply | test `a_write_carries_what_its_policy_says` |
| A bin name of up to 15 bytes is sent whole and a longer one is refused, past 255 bytes too, where its length does not fit the byte it is sent in: in an operation, in the bin list of a batch read, in a query filter | tests `a_bin_name_over_15_bytes_is_refused`, `a_bin_name_of_15_bytes_is_sent_whole`, `a_filter_on_a_bin_name_over_15_bytes_is_refused` |
| 65535 operations or bins are sent and counted; one more is refused, in a single-record command and in a batch row | tests `more_rows_operations_or_bins_than_a_count_holds_are_refused`, `the_most_operations_a_count_holds_are_sent` |
| The generation a batch row expects is sent whole or refused | test `a_batch_generation_that_does_not_fit_16_bits_is_refused` |
| A value that is no bin value (`Infinity`, `Wildcard`, a multi-result, a key-value list, an unknown particle inside a list) is refused, not written | test `a_value_that_is_no_bin_value_is_refused` |
| An admin command of any size is written whole; a count or a length past one byte is refused | tests `an_admin_command_larger_than_its_first_buffer_is_written`, `a_login_with_a_long_password_is_written`, `a_count_or_a_length_past_one_byte_is_refused` |
| Any integer is packed as that integer, in the bytes counted for it | `an_integer_is_packed_as_itself_in_the_bytes_counted`, test `every_integer_at_an_edge_of_a_width_unpacks_to_itself` |
| The header of a list, a map, a string or a blob carries its count or length, for any that 32 bits hold | `a_list_header_carries_its_count`, `a_map_header_carries_its_count`, `a_string_header_carries_its_length`, test `a_string_a_blob_a_list_and_a_map_at_an_edge_of_a_header_unpack_to_themselves` |
| The header of a field declares its data and its type byte, for data of any size a buffer holds, and the first word of a request is its version, its type and its size, with and without the room kept for compression | `a_field_header_declares_its_data_and_its_type_byte`, `the_first_word_of_a_request_is_its_version_type_and_size` |
| What is packed unpacks to the same value, and a bin value is read back as itself, with the decoders of the replies: 4000 generated values each way | tests `a_packed_value_unpacks_to_itself`, `a_bin_value_is_read_back_as_itself` |

The tests were checked against 45 mutants and none survived. Sixteen are the faults that were
fixed, taken out again one check at a time: the read mode of a read, the length of a bin name in
an operation, in the bins of a batch row and in a query filter, the three counts of a batch row,
the generation of a batch write, the place of a transaction header, the room made for an admin
field and the five counts and lengths of the admin commands. Twenty-nine are properties broken on
purpose: an estimate one byte short or long, the limit of a bin name moved by one each way, a field or an operation count one off, a field of a
header written at the wrong place, the edge of a msgpack width moved by one. The seven mutants of
the properties that Kani states (the field header, the first word, the two edges of an integer,
the three headers) were also run against their harnesses, and each harness fails on its own.

Two things a request depends on can change while it is built, and each is read once for both
passes: whether a transaction has a monitor record (the deadline field of 9 bytes, set by the answer
to another command of the transaction), and where a partition of a query resumes (a digest of 20
bytes). They were read in each pass. A deadline set between the two gave a write past the bytes
sized for the request, a panic, or a field the header did not count
(`a_request_is_of_one_reading_of_the_deadline_of_its_transaction` changes it from another thread).
A partition listed as under way with no digest gave a request that said 20 bytes for a digest that
was not there; it is refused now (`a_partition_under_way_with_no_digest_is_refused`). No flow of the
client was found that reaches either: a write registers with the monitor before it is encoded, and a
partition belongs to one command at a time.

The builders of operations that panic say so in their documentation (`lists::append_items` on an
empty list, and three more): they are not counted here.

### Partition and replica routing (`aerospike-core/src/cluster/partition.rs`, `key.rs`)

A command is sent to a node chosen from the partition map: the key's digest gives a partition,
the policy and the kind of the namespace give a way to choose among its replicas, and a retry
moves on. The choices are small functions over places, with no node and no map in them
(`first_usable`, `start_of`, `rack_choice`, `read_route`, `partition_of`), so that they can be
proved for every input; the code that reads the map calls them.

| Property | Harness |
| --- | --- |
| A digest has one partition, under 4096: the low 12 bits of its first two bytes, the low byte first | `a_digest_has_one_partition_under_4096`, test `a_digest_has_the_partition_of_its_first_two_bytes` (all 65536 values) |
| A walk of the replicas takes the first usable one in its order, asks each once, and gives none only when none is usable, for any start | `a_walk_takes_the_first_usable_place_and_gives_none_only_when_there_is_none`, `a_walk_of_no_places_gives_none` |
| Any value of a counter that callers share starts a walk at one of its places, and values in a row start at places in a row | `any_draw_starts_a_walk_at_one_of_its_places`, `draws_in_a_row_start_at_places_in_a_row`, tests `the_replica_counter_at_its_last_value_still_gives_a_node`, `the_node_counter_at_its_last_value_still_gives_a_node` |
| The rack-aware choice is the first active replica on the most preferred rack that has one, the node of the last try left out; else the first active replica that is not that node; else that node if it is active: for every map of up to three replicas and two racks, against a statement that shares no walk with the code | `the_rack_choice_is_the_stated_order`, test `a_rack_read_prefers_its_racks_in_order_and_avoids_the_node_that_failed` |
| A master-proles read, and a call for any node, is served by an active one while another caller draws from the same counter | tests `master_proles_finds_the_active_replica_while_others_read`, `a_random_node_is_found_while_others_ask`, `master_proles_goes_round_the_active_replicas` |
| The replica a read goes by and whether it is linearized, for every replica, every read mode and both kinds of namespace; the kind is the one the map has for the key's namespace | tests `a_read_goes_by_what_its_policy_and_its_namespace_say` (all 40 cases), `a_read_takes_the_kind_of_its_namespace_from_the_map` |
| A write goes to the master by `Master`, `MasterProles` and `Random` and walks the replicas by `Sequence` and `PreferRack`; the master is the first replica and no other | tests `a_write_goes_to_the_master_or_walks_the_replicas`, `the_master_is_the_first_replica_and_no_other` |
| A sequence read starts where its sequence stands, at any value, and leaves it on the replica taken; a retry moves on, except after a client timeout for a write and for a linearized read | tests `a_sequence_walks_the_replicas_from_where_it_stands`, `a_retry_moves_on_unless_the_client_timed_out_on_a_write_or_a_linearized_read` (all 8 cases) |
| A node that is given is in the column of its partition in the table of its namespace and is active: a partition past the last has no node, nor has a row past the replicas a table declares; a namespace the map lacks is an error that names it | tests `a_partition_past_the_last_has_no_node`, `a_table_with_rows_missing_gives_what_it_has`, `a_node_from_the_map_is_the_node_from_its_table`, `a_random_read_gets_an_active_node_of_the_cluster`, `a_rack_read_needs_a_rack_set_on_the_client` |

The proofs and the tests were checked against 43 mutants and none survived. Four are the faults
that were fixed, put back: a draw of the shared counter for each try, in the master-proles choice
and in the choice of any node, and the draw that added to the counter's last value. The others
break a property: a step of a walk, an order of the rack choice, a row of the read modes, a
replica mode sent the wrong way, a retry rule, a bit of the partition. Thirteen are of the
properties that Kani states and each fails its harness; four of those passed the unit tests at
first and have a unit case each now.

A partition past the last cannot be asked for today: a key's partition is masked and a query's
range is checked before it is routed. The lookup refuses it all the same, since the id plus a
replica's row would land in the row of another replica.

### Retry and timeout budget (`aerospike-core/src/commands/retry_rules.rs`)

A call is tried, and tried again after a failure a retry can get past, until it succeeds, its
retries are spent or its total timeout ends it. What a pass of the retry loop does is decided by
`Budget` and the functions next to it, over plain values: the counts, the sleep, the time left.
The single-record loop (`commands/single_command.rs`) and the batch loop
(`commands/batch_operate_command.rs`) read the clock, do the work and ask. The tests named
`retry_steps::` are in `tests/src/retry_steps.rs`: fake nodes on the loopback that answer each
command from a script (a result code, a closed connection, no answer) and record when every
command arrived and the timeout it carried. They need no server.

| Property | Harness or test |
| --- | --- |
| A call makes one try and at most `max_retries` more, for every count up to the largest, which means no limit | `a_call_makes_at_most_one_try_more_than_its_retries`, tests `a_call_whose_tries_all_fail_makes_one_more_than_its_retries`, `the_largest_retry_count_is_no_limit_on_the_tries`, `retry_steps::a_command_is_tried_once_more_than_its_retries`, `retry_steps::a_batch_is_tried_once_more_than_its_retries`, `retry_steps::the_largest_retry_count_retries_until_the_deadline` |
| The first try is always made; a command the loop does not retry (a query stream) gets no other; a try that succeeds ends the call | `the_first_try_is_always_made_and_a_command_that_is_not_retried_gets_no_other`, tests `a_command_that_is_not_retried_is_tried_once`, `a_try_that_succeeds_ends_the_call`, `retry_steps::a_try_that_succeeds_ends_the_call` |
| A wait for a connection spends no try and is no retry: the try starts again, without a sleep and without moving to another replica; after 5000 waits the try stands | `a_wait_for_a_connection_spends_no_try_and_the_try_starts_again`, tests `a_wait_for_a_connection_spends_no_retry`, `a_call_stops_waiting_for_a_connection_after_the_most_waits`, `retry_steps::a_wait_for_a_connection_spends_no_retry` |
| A try that failed is followed by a retry with the policy's sleep, whatever came before the try | `a_try_that_failed_is_followed_by_a_retry`, tests `a_retry_after_a_wait_for_a_connection_is_prepared_and_sleeps`, `retry_steps::the_first_retry_after_a_wait_for_a_connection_sleeps`, `retry_steps::the_first_retry_after_a_wait_for_a_connection_moves_to_the_next_replica` |
| No sleep is started that would end after the deadline, and no try starts after it | `no_sleep_ends_after_the_deadline_and_no_try_starts_after_it`, tests `a_call_makes_no_try_and_starts_no_sleep_past_its_deadline`, `the_time_left_is_measured_to_the_deadline`, `retry_steps::no_sleep_is_started_that_would_end_after_the_deadline` |
| A call with no deadline ends: every pass that does not stop leaves less of its budget, whether its try ran or waited for a connection | `every_pass_of_a_call_with_no_deadline_leaves_less_of_its_budget`, test `retry_steps::a_call_with_no_deadline_ends_with_its_retries` |
| The next sleep is the last one times the multiplier, never shorter than the last and never grown past 60 s; a multiplier that is not a finite number above 1 leaves it as it is | `the_next_sleep_is_never_shorter_and_never_past_the_cap`, tests `the_sleeps_grow_by_the_multiplier_up_to_the_cap`, `a_sleep_never_gets_shorter`, `retry_steps::the_sleep_between_tries_grows_by_the_multiplier` |
| A command runs with the smaller of the socket and total timeouts that are set, and tells the server that timeout when the call has a total timeout and none when it has not | `the_server_is_told_the_timeout_the_command_runs_with`, tests `a_command_runs_with_the_smaller_timeout_and_tells_the_server`, `retry_steps::every_try_carries_the_timeout_of_the_policy` |
| A try runs with the socket timeout or the time the call has left, whichever is less, in whole milliseconds rounded up and never 0 | `a_try_runs_with_the_socket_timeout_or_the_time_left`, tests `a_try_runs_with_the_socket_timeout_or_the_time_left`, `retry_steps::a_read_of_a_late_try_ends_at_the_deadline` |
| The reads of one answer of a single-record command, its head and its body, end at the deadline of the call together, with any socket timeout | test `retry_steps::the_reads_of_one_answer_end_at_the_deadline_together` |
| One read or write waits no longer than the socket timeout (30 s when there is none) or the time to the deadline the connection holds | `a_read_waits_no_longer_than_the_socket_timeout_or_the_time_left`, tests `a_read_waits_for_the_socket_timeout_or_the_time_left`, `an_io_waits_for_the_socket_timeout_or_the_time_to_the_deadline` (`net/connection.rs`) |
| A call returns by its total timeout whatever the node does, and says how many tries it made and what they failed with | tests `retry_steps::a_call_returns_by_its_total_timeout`, `retry_steps::a_call_that_runs_out_of_time_says_what_its_tries_failed_with` |
| A call keeps the failures of its last 32 tries, not of every try | tests `a_chain_keeps_its_first_causes_and_drops_the_rest` (`errors.rs`), `retry_steps::a_call_with_many_tries_keeps_the_failures_of_the_last_ones` |
| Tries that fail at once, with no sleep between them, leave the thread to other tasks | test `retry_steps::tries_that_fail_at_once_leave_the_thread_to_other_tasks` (a runtime of one thread) |
| A node is refused only over an error limit that is set; a refusal is not one more error; the node is asked again after the window; its own ceiling stays between 1 and the limit | `a_node_is_refused_only_over_a_limit_that_is_set_and_its_ceiling_stays_within_it`, tests `a_node_is_refused_over_its_limit_and_its_ceiling_follows_its_windows`, `retry_steps::a_node_over_its_error_limit_is_sent_nothing_until_the_window_ends` |

The proofs and the tests were checked against 71 mutants and none survived. Eleven are the
faults that were fixed, put back: the try count computed as `max_retries + 1`, the mark of a
wait for a connection read one try late, a batch sleep with no look at the deadline, a batch
timeout with no cause and one with no try count, a try's socket timeout not cut to the time
left, the failures of every try kept and a retry that does not yield (each in both loops), and a
sleep cut to the cap. The others break a rule of this file, the cut of a cause chain, or what a
loop does with an answer. Thirty-five are of the properties that Kani states and each fails its
harness. Four survived the first tests and have a case each now: a try count past `u32::MAX`,
a batch that waits for a connection, a stop for the deadline told from a stop for the retries,
and the deadline on a connection.

Two things are as they were, on purpose. A retry carries the same timeout to the server as the
first try, although the call has less time left: Java does the same. And a connection drops the
call's deadline once a request is written (`Connection::refresh`), so a reply read in several
reads can pass the deadline by the time that was left when its try began, and a query stream is
not cut at its total timeout between two reads.

### Errors in doubt (`aerospike-core/src/commands/error_rules.rs`)

A write that failed may have been applied all the same: the request left the client and no
answer came back. `Error::in_doubt()` says so, a batch row carries the same flag, and a
transaction keeps the key of such a write so that its commit or abort settles the record. The
rule is the Java client's and it is two functions over plain values: the number of requests that
were written to a connection in full, and what the server said to the last try (`Answer`: a
result code, or nothing the client can rely on, the server's own `TIMEOUT` included). The two
retry loops count and pass the answer. The tests named `error_steps::` are in
`tests/src/error_steps.rs`, on the fake nodes of `retry_steps`: a node answers with a code, closes
a connection it read a request on, never answers, answers late, or answers a batch with rows of
either form. They need no server.

| Property | Harness or test |
| --- | --- |
| A read is never in doubt, and neither is a command that was never sent; the same for a row | `a_read_and_a_command_that_was_never_sent_are_never_in_doubt`, tests `the_rule_is_the_java_clients`, `error_steps::a_read_and_a_write_that_was_never_sent_are_not_in_doubt` |
| A write that was sent is in doubt unless it was sent once and that request was answered with a result code | `a_write_that_was_sent_is_in_doubt_unless_its_one_request_was_answered`, tests `error_steps::a_write_the_server_refused_once_is_not_in_doubt`, `error_steps::a_write_that_was_sent_and_not_answered_is_in_doubt`, `error_steps::a_write_sent_twice_is_in_doubt_whatever_the_last_answer` |
| A call in doubt stays in doubt: no later try takes the doubt away, so the failure of an earlier try is never in doubt when the call's is not | `a_call_in_doubt_stays_in_doubt`, test `error_steps::the_failure_of_an_earlier_try_is_in_doubt_when_the_write_was_sent` |
| A row the server answered with a result code is in doubt exactly when it writes and the batch was sent more than once, in both forms of row | `an_answered_row_is_in_doubt_only_after_a_second_request`, test `error_steps::a_row_of_a_batch_sent_twice_is_in_doubt_whatever_its_answer` |
| A row that was sent and whose answer was not read is in doubt when it writes: the node closed, never answered, answered what cannot be read, or the batch ran out of time in the middle of the answer | tests `error_steps::the_rows_of_a_batch_that_was_not_answered_are_in_doubt_when_they_write`, `error_steps::the_rows_of_a_batch_whose_answer_was_not_read_to_its_end_are_in_doubt` |
| A transaction is told of every write in doubt, of one record or of a row, and of no read | tests `error_steps::a_transaction_is_told_of_a_write_in_doubt` (put, delete, touch, operate, UDF), `error_steps::a_transaction_is_told_of_a_row_in_doubt` |
| The writes of a transaction's monitor record follow the rule: a first write that was cut off is in doubt, a commit that was cut off is in doubt and cannot be aborted, a commit the server refused once is not in doubt | tests `error_steps::the_first_write_of_a_transaction_that_was_cut_off_is_in_doubt`, `error_steps::a_commit_that_was_sent_and_not_answered_is_in_doubt`, `error_steps::a_commit_the_server_refused_once_is_not_in_doubt` |
| A command is tried again after `TIMEOUT`, `DEVICE_OVERLOAD`, `KEY_BUSY` and `PARTITION_UNAVAILABLE` and after no other result code; a connection is kept after every result code but an aborted scan or query | test `every_server_code_is_retried_and_keeps_its_connection_by_the_lists` (`commands/mod.rs`, all 256 codes) |
| A try that cannot be made (no node can be chosen, the request cannot be built for a reason of the client or of the caller, it carries a vector a node does not take, its timeout cannot be written, it cannot be compressed) ends the call; after a request that was sent and not answered the write is in doubt and the command is told once, on the first try nothing is, and the connection of that try goes back to the pool | tests `a_try_that_cannot_be_made_after_a_request_was_sent_is_in_doubt`, `a_try_that_cannot_be_made_before_any_request_is_not_in_doubt` (`commands/single_command.rs`, a scripted command on a test node) |
| A connection that carried a result code is used again, and an answer that comes after the client stopped waiting is never read as the answer to a later command | tests `error_steps::a_connection_that_carried_a_result_code_is_used_again`, `error_steps::a_late_answer_is_not_read_by_the_next_command` |

The proofs and the tests were checked against 42 mutants and none survived. Among them are the
faults that were fixed, put back: the answer of the last try taken from the error that ends the call,
an earlier failure filed unmarked (in both loops), a command that does not tell its transaction,
a row of the one form left unmarked, the monitor commands not counted as writes, and the commit
that takes every timeout for in doubt. The others break the rule, the answer an error stands
for, the count of requests sent, or one of the two lists. Nine are of the properties that Kani
states and each fails its harness. Two survived the first tests and have a case now: a batch
answered with a row it does not have, and a batch that runs out of time while the caller's code
holds a row. Two more were dropped as changes no caller can see: a guard on a hook that only
writes reach, and the answer passed where a batch's retries end, which the marks on its causes
already decide.

Three things are as they were, on purpose. `PARTITION_UNAVAILABLE` is retried, which the Java
client does not do. When the retries of a call are spent, the error is this client's own, with
the server's answer as its cause; Java throws the server's answer. And a write that was answered
with a result code and whose next try never left the client is in doubt, as in Java, although
the one request sent was refused.

### Server versions and feature gates (`aerospike-core/src/cluster/version_parser.rs`)

A node says which build it runs when the client lets it in, and the client keeps the four
numbers the build begins with as the node's `Version`. Everything that depends on the server's
age is decided from it: whether the node is let in at all, how the info commands for indexes and
background jobs are spelled, whether the client names itself to the node, and whether a vector
or an ordered query may be sent to the cluster. Each feature has a gate, `Version::supports_*`,
that compares with the release the feature came with. The reader of the build is written by hand
over bytes, so that Kani can check it; it takes exactly what the pattern it replaced took. The
tests named `version_steps::` are in `tests/src/version_steps.rs`, on the fake nodes of
`retry_steps`: a node reports the build a test gives it, or none, and keeps every info command
it was sent. They need no server.

| Property | Harness or test |
| --- | --- |
| Two versions compare number by number from the major down, as the Java client compares them, and are equal only when their four numbers are | `versions_are_ordered_number_by_number_from_the_major_down` |
| The order is transitive, for every three versions | `the_order_of_versions_is_transitive` |
| A feature a server has, every later server has: no gate shuts again | `a_newer_server_passes_every_gate_an_older_one_passes` (all 19 gates) |
| A server that has a feature has every feature of an earlier release | `a_server_with_a_feature_has_every_feature_of_an_earlier_release` |
| Each gate opens at the release its feature came with and is shut on the version just before | test `every_gate_opens_at_the_release_the_feature_came_with` |
| No build of up to nine bytes makes the reader fail; a build that does not begin with four numbers and three dots between them has no version | `a_build_that_does_not_begin_with_four_numbers_has_no_version`, tests `parse`, `oversized_components_are_errors_not_panics` |
| The four numbers a build begins with are its version, whatever follows the fourth | `the_four_numbers_a_build_begins_with_are_its_version`, test `version_steps::the_version_of_a_node_is_the_four_numbers_its_build_begins_with` |
| The reader takes what the pattern it replaced took, and reads the same numbers | test `the_reader_takes_what_the_pattern_it_replaced_took` (every string of up to seven of six characters, and the largest numbers) |
| A node is let in only when it reports a build that can be read and is 4.9.0.3 or later | tests `version_steps::a_node_that_does_not_report_its_build_is_not_let_in`, `version_steps::a_node_too_old_or_with_no_readable_build_is_not_let_in` |
| An info command is spelled for the node it is sent to, in a cluster of servers before and after 8.1: index creation, index removal, index status, job status | tests `version_steps::an_index_command_has_the_form_of_the_node_it_is_sent_to`, `the_status_command_has_the_form_the_node_knows`, `the_exists_command_has_the_form_the_node_knows`, `the_job_status_command_has_the_form_the_node_knows` (`task/`) |
| The client names itself only to a node from 8.1 on | test `version_steps::the_client_names_itself_only_to_a_node_that_knows_the_command` |
| A vector and an ordered query are refused before any request when one node of the cluster predates them | test `version_steps::a_vector_and_a_query_in_order_need_every_node_to_know_them` |

The proofs and the tests were checked against 68 mutants and none survived. Among them is the
fault that was fixed, put back: a node with no build let in. Thirty-eight are of the gates, each opened
one version late and one release early. The others break the order of the fields, a gate that
shuts again, the reader (an empty number, a missing dot, the base, the count of numbers), the
spelling of each info command, and the three checks made of every node.

Four things are as they were, on purpose, and are listed in `PROOFS_TODO.md`. The version of a
node is read once, when the node is let in, as in the Java client: a server upgraded in place
keeps its old version in the client until the node leaves the cluster and comes back. The client
lets in servers from 4.9.0.3 on, as the Java client does, although it is documented for 6.4 and
later and speaks the batch and query protocols of 6.0 to every node; the Java client falls back
to the older protocols there. `IndexType::Numeric` and `IndexType::Integer` are sent as the
caller gave them, where the Java client turns one into the other by the server's version; the
server takes both names. And most gates are not asked inside the client at all: they are there
for the caller, and an operation a server does not know is refused by that server.

### Transactions (`aerospike-core/src/txn_rules.rs`, `txn.rs`, `txn_roll.rs`)

A transaction is open until it is committed or aborted. A commit verifies what the transaction
read, marks the transaction on the server, rolls its writes forward and closes it; an abort
rolls them back and closes it. What each call does in each state, which state follows each
outcome of a step, and when a command, a commit or an abort may start are functions of plain
values in `txn_rules.rs`. `Client::commit`, `Client::abort`, `TxnRoll` and `Txn` call them and
do the I/O. The Java client's `TxnRoll` is the reference, with one rule on top that it has too:
no abort after a commit that failed in doubt. The tests named `txn_steps::` are in
`tests/src/txn_steps.rs`, on the fake nodes of `retry_steps`: a fake tells the steps of a
transaction apart by their headers, keeps their order, and answers each with a result code, with
a record version, or not at all. They need no server and no strong-consistency namespace. The
tests named `txn::` are in `tests/src/txn.rs` and run against a server
(`AEROSPIKE_NAMESPACE=testsc`).

| Property | Harness or test |
| --- | --- |
| A transaction that was committed stays committed, one that was aborted stays aborted, and no mark is sent for either, whatever is called and however its steps end. A call on it goes on with a roll that did not finish, the way the transaction ended and never the other (a commit rolls a committed one forward, an abort rolls an aborted one back); for an end that finished nothing is sent | `a_transaction_that_ended_stays_as_it_ended`, tests `the_plans_are_the_java_clients`, `an_end_that_did_not_finish_is_finished_by_the_same_call` |
| No roll back follows a mark that may have been taken: over any four calls of commit and abort, with any outcome of every step and any call leaving its roll for the next to finish, nothing is rolled back until the server answers that it aborted, and the transaction is never both committed and rolled back, nor rolled forward after it was rolled back | `no_roll_back_follows_a_commit_that_may_have_been_applied` |
| After a commit in doubt only a commit goes on, it sends the mark again without a new verify, and the doubt stays until the server answers that it committed or aborted | `a_commit_in_doubt_is_settled_only_by_the_server`, test `txn_steps::a_mark_that_may_have_been_taken_leaves_only_the_commit` |
| A mark that failed with no doubt leaves the transaction as it was, so that it can be aborted | `a_mark_that_failed_in_doubt_closes_the_way_to_an_abort`, the same test |
| A command starts only in an open transaction that no commit and no abort is working on; a commit or an abort starts only when none is running, no command is, and no task of a dropped batch is still stopping; the one refusal it waits out is for such tasks, with nothing else in its way | `a_command_and_an_end_start_only_when_they_may` |
| Commands, commits and aborts that start and end in any order never overlap, also when a batch is dropped with any number of its tasks alive | `no_end_runs_beside_a_command` (any six steps) |
| A dropped batch moves its tasks from the commands that run to the tasks that are stopping and loses none | `a_dropped_batch_loses_none_of_its_tasks`, test `a_task_told_to_stop_holds_an_end_back_until_it_has_stopped` |
| A commit or an abort made right after a batch asked at once was dropped, with no wait between the two, waits for the tasks of the batch and is not refused; a task that ended before the drop is not counted twice; a task that does not stop is waited for no longer than the total timeout of the roll | tests `drop_steps::a_transaction_is_ended_at_once_after_its_batch_was_dropped`, `an_end_waits_for_the_tasks_of_a_dropped_batch` |
| What a commit and an abort do in each state, and what a failed mark leaves, as the Java client | tests `the_plans_are_the_java_clients`, `a_failed_mark_leaves_the_state_the_java_client_leaves`, `a_command_and_an_end_keep_each_other_out` |
| A commit or an abort called while a command of the transaction is running is refused and sends nothing; so is a command, a second commit or an abort while a commit is running; a command whose future was dropped holds nothing back | tests `txn_steps::a_commit_or_an_abort_waits_for_the_commands_that_are_running`, `nothing_starts_in_a_transaction_that_is_being_committed`, `a_command_that_was_dropped_does_not_hold_the_commit_back`, `the_guards_give_back_what_they_took` |
| The steps of a commit and of an abort and their order; the writes of one node are rolled in one batch | tests `txn_steps::a_commit_and_an_abort_send_their_steps_in_order`, `the_writes_of_one_node_are_rolled_in_one_batch` |
| A record version that comes with "not found", "filtered out" or a refused write is a read of the transaction, for every command of one record, and the commit verifies it | tests `txn_steps::a_version_that_comes_with_a_refusal_is_a_read_of_the_transaction`, `txn::txn_that_found_no_record_does_not_commit_once_the_record_is_there`, `txn_that_saw_a_record_exists_does_not_commit_once_the_record_changed`, `txn_whose_write_was_refused_does_not_commit_once_the_record_changed`, `txn_that_found_no_record_commits_while_nothing_changed` |
| Only `OK` is a read that verified and a write that was rolled | tests `txn_steps::a_verify_answered_with_anything_but_ok_fails_the_commit`, `a_roll_answered_with_anything_but_ok_is_not_done` |
| A roll is in doubt when it was sent and not answered, and only then; the error of a commit whose roll forward failed is in doubt when a row of the roll is | tests `txn_steps::a_roll_is_in_doubt_when_it_was_sent_and_not_answered`, `a_roll_that_was_never_sent_is_not_in_doubt`, `a_commit_whose_roll_was_never_sent_is_not_in_doubt` |

The proofs and the tests were checked against 41 mutants and none survived. Among them are
the faults that were fixed, put back: a version dropped with a refusal (one mutant for each of
the five commands), "not found" taken for a read that verified, a roll in doubt by the kind of
its error, and a commit and an abort that start beside a command. The others break each plan,
each rule of a failed mark, each condition of the guard, and the two guards that give back what
they took. The 19 mutants of what Kani states each fail their harness.

Three things are as they were, on purpose, and are listed in `PROOFS_TODO.md`. A commit or an
abort is refused beside a running command, it does not wait for it: the caller decides whether
to wait or to give the command up. (The tasks of a batch the caller dropped are not such a
command: the caller has nothing to wait for them with, so the commit and the abort do.) A command whose future was dropped after its request was
sent is no longer counted, and its write is not among the writes of the transaction, as before:
the server holds that record until the transaction's deadline. And a transaction whose roll
forward failed is committed. A second commit goes on with the roll and closes the monitor
(`CommitPlan::FinishRoll`, as an abort does with `AbortPlan::FinishRollBack`), where the Java
client sends nothing and leaves the roll to the server; once the roll is finished a further call
sends nothing.

### Query and scan (`aerospike-core/src/query/round_rules.rs`, `partition_tracker.rs`, the executor in `client.rs`)

A query or a scan asks every node for its partitions, and asks again, in another round, for the
partitions a node failed on or did not serve. Its cursor (`PartitionFilter`) says where each
partition stands and whether everything was read. What follows a round, how many records each
node may return, whether a range of partitions exists and how far the cursor of a partition may
move are functions of plain values in `round_rules.rs`. `PartitionTracker` holds the state and
calls them. The Java client's `PartitionTracker` is the reference for the rounds. The cursor is
this client's own: it moves as the caller takes records, not as they arrive. The tests named
`query_steps::` are in `tests/src/query_steps.rs`, on the fake nodes of `retry_steps`: a fake
holds records by partition and answers a query with the ones asked for, each partition from
where the request resumes it, or it closes the connection in the middle, says that it does not
serve a partition, or ends its answer with an error. It keeps what every request asked for. No
server is needed.

| Property | Harness or test |
| --- | --- |
| A range of partitions is taken when it has a partition and ends within the namespace, and the check wraps for no input | `a_range_fits_when_its_end_is_a_partition`, tests `a_range_is_refused_when_it_passes_the_last_partition`, `query_steps::a_range_past_the_last_partition_is_refused` |
| The shares of the nodes add up to the records the query may return, and no node is asked for none | `the_shares_add_up_to_the_limit` (one to four nodes, any limit), test `the_shares_of_the_nodes_add_up_to_the_limit` |
| The cursor says a query is over only after a round in which no node failed and every partition was served, and that everything was read only for a query with no limit | `only_a_clean_round_ends_a_query_for_good` |
| A query makes at most `max_retries` rounds after the first | `the_rounds_of_a_query_are_bounded`, test `query_steps::the_rounds_of_a_query_are_bounded` |
| The records left for the next round are the limit less what the rounds returned, and a query with a limit never runs a round without one | `a_limit_is_never_lost_between_rounds` |
| The cursor of a partition is at the end of the records taken without a gap, in whatever order they are taken, and passes each once | test `the_cursor_follows_the_records_taken_without_a_gap` (every order of six records), `a_record_the_cursor_has_passed_is_ignored` |
| Every record comes once and the query fails for nothing, whatever two nodes do to their first two requests each (answer, close after 0, 1 or 4 records, not serve a partition, time out) | tests `query_steps::every_record_comes_once_whatever_the_nodes_do` (1296 queries), `a_callback_gets_every_record_once_whatever_the_nodes_do` (216) |
| A query that ran out of rounds leaves a cursor that is not done, and queries from it give every record once; a cursor says done only when all came | test `query_steps::a_query_that_ran_out_of_rounds_goes_on_from_its_cursor` (432 cases) |
| No page gives more than its limit, also when a node sends more, and the pages give every record once | tests `query_steps::pages_give_every_record_once`, `pages_give_every_record_once_whatever_the_nodes_do` (648 cases), `a_page_never_gives_more_than_its_limit` |
| A record the caller takes after another round began still moves the cursor, so a later page does not give it again | test `query_steps::a_record_taken_after_another_round_began_is_not_given_again` |
| A page asks only the nodes that may have more records | test `query_steps::a_page_asks_only_the_nodes_that_may_have_more` |
| A page asked from a cursor that says done is refused as in the Java client ("No nodes were assigned", the code of an invalid node), every time, with no node asked and the cursor left done; the same with no limit of records, where the Java client asks every partition again; a cursor that is not done goes on with or without a limit | tests `query_steps::a_page_from_a_cursor_that_is_done_is_refused_every_time`, `a_query_from_a_cursor_that_is_done_is_refused_with_or_without_a_limit` |
| Another round follows the server's timeout, an index that is not there or not readable and a partition that is not served; any other code ends the query with the node's own error; a Top-K goes on after none of them, the timeout included | tests `a_query_goes_on_after_the_codes_the_java_client_goes_on_after`, `the_codes_another_round_follows`, `query_steps::a_query_goes_on_after_some_codes_and_ends_with_the_others`, `top_k_steps::a_top_k_ends_with_any_code_of_a_node` |
| A round after a cut asks for each partition after the last record that came; a partition a node does not serve is asked of the next replica, and only that partition | tests `query_steps::a_round_after_a_cut_resumes_after_the_last_record`, `a_partition_a_node_does_not_serve_is_asked_of_the_next` |
| The cursor of a query that a node refused, whose node task died, or whose answer ended with an error is not done, and a query from it reads the rest; a query whose node task died asks no node again | tests `query_steps::a_query_a_node_refused_is_not_done`, `a_query_whose_node_task_died_ends_and_is_not_done`, `an_answer_that_ends_with_an_error_is_not_complete` |
| A callback query that a node refused ends with that error; a callback that stopped its query is not called again and the query did not fail | tests `query_steps::a_callback_query_a_node_refused_ends_with_the_error`, `a_callback_that_stops_the_query_is_not_called_again` |
| A callback that panicked is not called again, where it was called or where it was awaited: not with the error, which `wait` gives, and not with a record of another node, which is not asked | tests `query_steps::a_callback_that_panicked_is_not_called_again`, `a_callback_that_panicked_in_its_future_is_not_called_again` |
| A callback that stopped its query from the task of one node is not called from the task of another, with a record or with an error, and a node whose turn comes after the stop is not asked | tests `query_steps::a_callback_that_stopped_the_query_is_given_no_record_of_another_node`, `a_callback_that_stopped_the_query_is_given_no_error_of_another_node` |
| A caller that stops reading loses no record: the cursor is behind what had come from the nodes and was not taken | test `query_steps::a_caller_that_stops_reading_loses_no_record` |
| A background query that failed is in doubt when a request was sent and not answered, or when another node took the job | test `query_steps::a_background_query_that_may_have_started_is_in_doubt` |

The proofs and the tests were checked against 41 mutants. Among them are the faults that were
fixed, put back, one mutant or more each. The others break each rule of `round_rules.rs`, the
three conditions of a clean round, the position a round resumes from, the mark of a cursor that
is behind its caller, the limit of a page, and each code another round follows. The 10 mutants
of what Kani states each fail their harness. One survives and is equal to the code: after a page
that needed a second round the cursor is told to ask every partition again, and every partition
that was not read to its end is marked for that on its own already.

### Batch (`aerospike-core/src/batch/row_rules.rs`, `batch_executor.rs`, `commands/batch_operate_command.rs`)

A batch is split by node. Each node is sent its rows in one request and answers them one by
one, in any order, then ends its answer; the rows of a node that failed are sent again, to the
same node or to the next replica. The caller's rows travel through all of that and come back,
each with a record or an error. What a message of an answer is, when a row has its outcome,
whether an answer for a row is taken, which rows a try carries and when a batch sent nothing are
functions of plain values in `row_rules.rs`. The executor and the batch command hold the rows
and call them. The Java client's `BatchCommand` is the reference, but for the rows a try
carries: that client sends an answered row again when a try goes back to the same node, and
this one never does. The tests named `batch_steps::` are in `tests/src/batch_steps.rs`, on the
fake nodes of `retry_steps`: a fake answers a batch with the rows a test gives it (a row that is
found, a row with a result code, a last message with a result code), closes the connection in
the middle, or stops sending. It keeps the number of rows of every batch it received. No server
is needed.

| Property | Harness or test |
| --- | --- |
| Whatever a node answers, in three tries of three rows: a row that has its outcome is not sent again, no outcome is replaced, an answer is taken only for a row the try carried, and every row ends with one outcome | `every_row_gets_one_outcome_and_is_not_sent_after_it` |
| A last message is never the answer for a row, and it refuses the batch exactly when its code is not OK | `a_last_message_names_no_row`, test `the_kinds_of_message` |
| The first try carries every row; a later one carries them all only when it goes to the same node and none was answered | `a_try_carries_every_row_only_when_none_is_settled`, test `the_rows_of_a_try` |
| Every row comes back at its place with its key and the outcome its node gave, no answered row is sent again, the hook is given every row once with the outcome the row keeps, and the call fails exactly when a node failed for good: two nodes with two rows each, every pair of twelve things a node can do with them (answer, close after 0, 1 or 2 rows, refuse a row, refuse the batch for good or for now, before or after a row, leave a row out, answer a row twice, answer a row it was not sent), two replica policies, the nodes in turn and at once, with a hook and without, with the answers as they are and compressed | test `batch_steps::every_row_comes_back_with_one_outcome_whatever_the_nodes_do` (2304 batches) |
| Under a policy that compresses, the node is sent a compressed request that holds every row, and its compressed answer is read row by row, also when it stops before its end | test `batch_steps::a_compressed_batch_and_its_compressed_answer_are_read` |
| A batch no key of which has a node fails and gives its rows back, each with the reason; with one key that has a node it is sent and does not fail for the others | test `batch_steps::a_batch_that_no_node_can_take_keeps_its_rows`, `a_batch_with_no_group_sent_nothing` |
| A batch whose request cannot be built is not sent: the call and every row carry the reason, no write of it is in doubt, and the connection taken for it goes back to the pool | test `batch_steps::a_batch_whose_request_cannot_be_built_is_not_sent` |
| A batch that a node refused fails with the node's code, and so do the rows not yet answered, whatever the code; one refused by an overloaded node is tried again | tests `batch_steps::a_batch_that_a_node_refused_fails_with_the_code_of_the_node`, `a_batch_that_an_overloaded_node_refused_is_tried_again` |
| A row left out of an answer that ended well has an error that says so and names the node, in doubt only when an earlier request carried it | test `batch_steps::a_row_that_a_node_left_out_of_its_answer_says_so` |
| A row that was answered is not sent again, to the same node or to a replica | tests `batch_steps::a_row_that_was_answered_is_not_sent_again`, `a_row_that_was_answered_is_not_sent_to_another_node` |
| A row answered twice fails the batch and keeps its first answer | test `batch_steps::a_row_answered_twice_fails_the_batch` |
| A hook that panics takes its caller with it, the nodes asked in turn or at once | test `batch_steps::a_hook_that_panics_panics_its_caller` |
| A batch cut off by its deadline in the middle of an answer does not leave that connection to the next batch | test `batch_steps::a_batch_cut_off_by_its_deadline_does_not_leave_its_connection` |
| The rows of a retry are grouped by node, each row in one group, the rows not sent after them | tests `regroup_random_assignments_keep_every_invariant` and the other `regroup_` tests |
| On a strong-consistency namespace the next try goes to the next replica, but under linearized reads only when the node could not be reached | test `the_next_replica_of_a_strong_consistency_namespace` |

The proofs and the tests were checked against 30 mutants. Among them are the six faults that
were fixed, put back, one mutant or more each. The others break each rule of `row_rules.rs` and
each place the batch command asks one. The 7 mutants of what Kani states each fail their
harness. Two survive. One sends the rows of a retry under `Replica::Master` to the node the
partition map names now, where the code sends them to the node of the first try: the two are
the same node while the map does not change, and no fake changes it between two tries. The
other turns the rule of the next replica of a strong-consistency namespace around where the
batch command asks it: the rule has its unit test, and the fakes have no such namespace.

### Dropped calls and connection recovery (`commands/single_command.rs`, `txn_roll.rs`, `batch/batch_executor.rs`, `cluster/mod.rs`, `net/recovery_rules.rs`, `net/connection.rs`)

A caller that puts a timeout of its own around a call, or that selects between a call and
something else, drops the future of the call. Nothing after the last `await` the future
reached runs, so whatever the call owes somebody else is owed by a guard that is dropped with
it: the doubt of a write of a transaction, the doubt of a commit whose mark is on its way, the
tasks of a batch, the connection. Whether a dropped call leaves doubt is `dropped_in_doubt` in
`error_rules.rs`: a request on the wire counts as one more request with no answer.

With `timeout_delay` set, the connection of a call that gave up in the middle of an answer is
not closed: a task reads the rest of the late answer and puts the connection back in the pool.
That is right only when the task ends exactly at the end of the answer. Where the task may go
on from, and how far it may read for the head of a row, are functions of plain values in
`recovery_rules.rs`. The tests named `drop_steps::` are in `tests/src/drop_steps.rs`, on the
fake nodes of `retry_steps`: a fake sends an answer in the pieces a test gives it, with waits
in between. No server is needed.

| Property | Harness or test |
| --- | --- |
| A dropped call is in doubt as the same call would be, had it timed out where it was dropped; a write dropped with its request on the wire is in doubt, a read never is, and the drop takes no doubt away | `a_dropped_call_is_in_doubt_as_one_that_timed_out_there`, `a_write_dropped_on_the_wire_is_in_doubt`, test `a_dropped_call_is_in_doubt_when_a_write_may_have_been_made` |
| A TLS 1.3 server that refuses the client's certificate reads nothing from the connection: only an alert on the first read of a TLS 1.3 connection shows it, the try is taken back and adds no doubt, and a connection that was confirmed when it was opened is never found refused | `a_refused_connection_adds_no_doubt`, tests `tls_flush_tests::a_tls13_alert_on_the_first_read_says_the_request_was_never_read`, `tls_flush_tests::the_confirmation_of_a_refused_connection_fails`, `give_up_tests::a_write_on_connections_the_server_refused_is_not_in_doubt`, `give_up_tests::a_refused_connection_spends_no_try_and_the_next_request_counts`; against a server, `tests/tls/run_tls13.sh` |
| A write of a transaction that is dropped before its answer is rolled forward by the commit and back by the abort | test `drop_steps::a_write_dropped_before_its_answer_is_settled_with_its_transaction` |
| A commit dropped while its mark is on the way leaves the transaction in doubt: the abort is refused, another commit goes on | test `drop_steps::a_commit_dropped_at_its_mark_can_only_be_committed_again` |
| A batch of a transaction that is dropped before its answers has its writes settled with the transaction; asked of its nodes at once, its tasks stop with it and no connection is left in use; one that was answered leaves no doubt | tests `drop_steps::a_batch_dropped_before_its_answers_is_settled_with_its_transaction`, `a_batch_asked_at_once_stops_when_it_is_dropped`, `a_batch_that_was_answered_leaves_no_doubt` |
| A client that is dropped stops tending; one closed from two places at once is closed once, and a command after that fails at once and asks no node | tests `drop_steps::a_client_that_is_dropped_stops_tending`, `a_client_closed_twice_at_once_is_closed_once` |
| Whenever a `close` returns, the tend has ended: alone, two at once, after a dropped one, at many moments of the tend cycle and with the tend held in a question | test `drop_steps::a_close_returns_when_the_tend_has_ended_whenever_it_comes` |
| A query whose client is dropped is read to its end (live) | test `query::query_is_read_to_its_end_after_its_client_is_dropped` |
| A query whose stream is dropped before its end ends: its tasks stop and no connection is left in use; the same for the result set of an aggregation | tests `drop_steps::a_query_whose_stream_is_dropped_ends`, `a_push_that_waits_for_room_ends_when_the_result_set_is_dropped` |
| `Client::new` dropped while it waits for its seed leaves nothing behind: once the tends that look for the cluster have ended, which the client's timeout bounds, the node is not asked again | test `drop_steps::a_client_dropped_while_it_connects_leaves_nothing_behind` |
| A call dropped where no runtime runs does not panic | test `drop_steps::a_call_dropped_outside_a_runtime_does_not_panic` |
| A recovery goes on only when it needs no byte the reader took with it: from the first byte of the head of a message, and in a body from its first byte or from behind the head of its first row | `a_recovery_goes_on_only_with_all_the_bytes_it_reads`, test `a_head_read_in_part_is_not_completed` |
| The head of the first row is read to its end or to the end of its message, not one byte further | `the_head_of_a_row_ends_with_its_message`, test `the_head_of_a_row_is_not_read_past_its_message` |
| A read dropped at any byte of the head of its answer: the next command on the client gets its own answer | test `drop_steps::a_read_dropped_in_the_head_of_its_answer_does_not_leave_its_connection` |
| A batch that gave up at any byte of the head of a message, by its socket timeout or by its deadline: the next command gets its own answer | test `drop_steps::a_batch_cut_in_the_head_of_a_message_does_not_leave_its_connection` |
| An info command dropped in its answer on a connection an earlier command gave a delay: the next command gets its own answer | test `drop_steps::an_info_command_that_is_dropped_does_not_leave_its_connection` |
| A late answer is waited for no longer than the delay, and one that comes whole within it gives the connection back, with no new connection for the next command | tests `drop_steps::a_late_answer_is_waited_for_no_longer_than_the_delay`, `a_late_answer_that_comes_whole_gives_the_connection_back` |
| The blocking client is called from a plain thread, a worker and a blocking task of a multi-thread runtime, a current-thread runtime and the hook of a batch (live) | tests `works_from_inside_a_tokio_runtime_too`, `works_from_a_blocking_task_of_either_runtime`, `works_from_the_hook_of_a_batch` in `aerospike-sync/tests/sync_client.rs` |

The proofs and the tests were checked against 25 mutants: each fault that was fixed, put
back, and each rule of `dropped_in_doubt`, `can_resume` and `head_left` broken. The 9 mutants
of what Kani states each fail their harness. Three survive. Two take away one of the two
checks that keep the recovery from going on after a head read in part (`can_resume`, and the
check of the head of a message as the reader checks it): either check alone stops the cut
answer of the test, and with both away the next command is given a record of the batch. The
third takes away the count of a task of a dropped batch as a running command of its
transaction. It holds a commit back only until the runtime has dropped the stopped task, a
moment no fake can time.

### Metrics (`aerospike-core/src/metrics/histogram.rs`, `sampler.rs`, the metrics of `cluster/mod.rs`)

A command records its time in a histogram of its node, when the sampler takes it. Every tend,
and every `Client::metrics`, drains the nodes into the metrics the cluster keeps for each
host, and a change of policy (`enable_metrics`) reshapes both. Which bucket a value lands in,
what a merge keeps and which draws a sampler takes are functions of plain values. The change
of policy is the one place where the nodes and the kept metrics must be seen together: it
holds the lock of the kept metrics from the store of the policy to the last node, a drain
holds the same lock, and a node takes the policy of the moment it joins the list under it.

| Property | Harness or test |
| --- | --- |
| Whatever shape is asked for, a value lands in a bucket the histogram has, and a larger value never in a lower one | `a_value_lands_in_a_bucket_and_a_larger_one_not_below_it` |
| A bucket is closed at its upper bound: the bound is in it and the next value in the next, up to the last bucket, which takes everything above | `a_bucket_is_closed_at_its_upper_bound`, test `default_layout_is_upper_closed_powers_of_two` |
| A sample is in exactly one bucket; a merge of two histograms of a shape loses none and keeps the smallest and the largest | `no_sample_is_lost_or_counted_twice`, tests `merge_combines_counts`, `merge_of_empty_histogram_keeps_min` |
| A sampler is a fraction between none and all, whatever it is built from | `a_sampler_is_a_fraction_between_none_and_all` |
| Any two numbers and any draw give an answer, and of `range` draws in a row exactly `threshold` are taken (ranges up to 4) | `a_sampler_records_its_fraction_of_the_draws` |
| After a change of unit, no time taken in the unit of before is reported, while another thread reads the metrics: 20000 changes | test `a_change_of_unit_leaves_no_time_in_the_unit_of_before` |
| A node that joins after the metrics were enabled records under the policy of now, and one that joins after they were disabled does not | test `a_node_that_joins_after_the_metrics_were_enabled_records` |
| Metrics turned on by one thread and off by another at the same moment leave the nodes all recording or all not, as the cluster says: 64 nodes, 2000 rounds | test `metrics_turned_on_and_off_at_once_leave_the_nodes_of_one_mind` |

The proofs and the tests were checked against 18 mutants: the two faults that were fixed, put
back, and each line of the bucket rule, of the merge and of the sampler broken. Each fails a
harness or a test; four fail only their harness (a smallest value not kept by a sample or by a
merge into an empty histogram, a sampler with a range of 0, a bucket past the last one, whose
test run was stopped by its time limit). A nineteenth, `disable_metrics` without the lock,
survived them and fails the test of the two changes at once in its first round.

### Top-K merge (`aerospike-core/src/query/top_k_merge.rs`)

Every node answers a Top-K query with its own best rows, and the client keeps the best `k` of
them all: a map of the rows held, by digest, and a heap that names the row to evict next. Both
the heap and the final sort trust one comparison (`key_cmp` for a key, `rank_cmp` for the keys
of a statement, `best_cmp` with the digest last) to be a total order. A comparison that
disagrees with itself evicts the wrong row and raises no error.

| Property | Harness or test |
| --- | --- |
| The values of a key are in one order in both directions, NIL among them: a value ranks with itself, two values rank one way, and ranks follow one another. Integers, doubles (NaN, the infinities and the two zeros among them) and bytes up to two long | `the_integers_of_a_key_are_in_one_order`, `the_doubles_of_a_key_are_in_one_order`, `the_bytes_of_a_key_are_in_one_order` |
| NIL ranks after every value in both directions, and the direction turns the order of two values around and nothing else | `nil_is_last_and_the_direction_turns_the_values_around` |
| A double ranks as its number: the smaller first, the two zeros together, NaN after every number | `a_double_ranks_as_its_number` |
| With two keys the second decides only between ranks the first holds equal, and two records never rank the same: the digest decides last | `two_records_never_rank_the_same` |
| Every sequence of up to four rows over three records, three scores and two last-update times, both directions, limits 1 to 3 (about 640 000 runs): the answer has as many rows as the limit allows, no record twice, the rows in order, each one a row that arrived; the heap names the worst row held after every arrival. With no record sent twice the answer is the best rows. With a limit that holds every record it is the latest copy of each, the better ranked of two copies of one time | test `every_short_run_of_rows_ends_in_a_well_formed_answer` |

What the client does with the nodes of a Top-K is tested on fake nodes that answer ranked
rows (`tests/src/top_k_steps.rs`), with no server:

| Property | Test |
| --- | --- |
| Each node is asked once, with the order keys and the limit of the statement; the caller gets the best rows of all the nodes, best first, the smaller digest first of two of one score | `a_top_k_is_the_best_rows_of_all_the_nodes_best_first` |
| No more rows than the limit, and every row when the limit holds them all | `a_top_k_gives_no_more_rows_than_its_limit_and_no_fewer_than_there_are` |
| A record two nodes send comes once: the copy of the later update, the better ranked of two of one time, whichever node sent which | `a_record_two_nodes_send_comes_once_as_its_later_copy` |
| An answer cut after none, one or two rows: one error, no row, and no node asked again | `a_top_k_whose_answer_is_cut_gives_no_row_and_is_not_asked_again` |
| A result code at the end of a node's answer (the timeout of a server and the codes a command tries again among them): one error, no row, no other round | `a_top_k_ends_with_any_code_of_a_node` |
| A partition a node does not serve is asked of the next node, and only that partition, with the same order and limit; the rows of the first round are kept | `a_partition_a_node_does_not_serve_is_ranked_from_the_next` |
| A partition no node serves ends the rounds: the error, and no row of the partitions that were ranked | `a_top_k_out_of_rounds_gives_no_row` |

Four mutants of the client each fail one of them: a stopped Top-K that still gives its rows,
a lost answer that is not marked as one, the update time of a row not read, another limit
sent.

The harnesses carry a loop bound (`kani::unwind`): the comparison of two byte strings is a
loop the solver cannot see the end of, although no harness but the one of bytes reaches it.
Five mutants of the comparison each fail a harness (the zeros told apart, NaN equal to every
number, NIL first when descending, the digest left out of the last comparison). Four mutants
of the accumulator each fail the walk: the heap left as it was when a copy replaces another
(no test caught this one before), the first copy kept of two of one time, the earlier copy
kept, and the best row evicted.

One thing the walk does not claim. A row that was evicted is forgotten, so an older copy of
its record that arrives later is taken as a new record. With duplicates and a limit smaller
than the number of records, the answer can then depend on the order the nodes answer in. The
Java client keeps the same two tables and has the same answer; it is listed under what is
not proved.

### Vectors of `float16` (`aerospike-core/src/vector.rs`)

A vector of `float16` elements can be built from `f32` elements and read back as `f32`
(`Vector::float16_from_f32`, `float16_as_f32`). Rust has no `f16` to lean on, so the two
conversions are bit arithmetic written in the client, with a branch each for the zeros, the
subnormals, the normals, the infinities and the NaNs. The proofs take every input: all 65 536
`float16` and all `f32`.

| Property | Harness |
| --- | --- |
| A `float16` reads as the `f32` of its value, bit for bit, the value built from its definition (a significand times a power of two); an infinity reads as the infinity of its sign and a NaN as a NaN | `a_float16_reads_as_its_value` |
| An `f32` becomes the nearest `float16`, of two that are as near the one with an even last bit, with its sign, a zero included. 65520 or more becomes the infinity and nothing smaller does; no number becomes a NaN | `an_f32_becomes_the_nearest_float16` |
| A `float16` read and written again is the same bits; a NaN stays a NaN of its sign | `a_float16_read_and_written_again_is_the_same` |

Nearest is stated without a subtraction: the magnitude lies between the two points half way
to the neighbours of the result, and on one of them only when the result is even. Both points
are exact in `f32`. Six mutants each fail a harness: a tie rounded up among the normals, a
tie rounded down among the subnormals, the smallest values cut to zero one step early, the
infinity one exponent late, and a subnormal and a normal read one bit off.

### Cluster tend (`aerospike-core/src/cluster/tend_rules.rs`)

The tend gathers facts over the network and acts on a decision. The decisions are functions of
plain values in `tend_rules.rs`, each proved for every input. The tests named are in
`cluster/mod.rs` (`tend_tests`) and `cluster/peers_parser.rs`; they run the tend's own steps on a
cluster that never connects.

| Property | Harness or test |
| --- | --- |
| An inactive node is removed | `an_inactive_node_is_removed` |
| A node that answers is never removed outright; a node another node lists is kept | `a_node_that_answers_is_never_removed_outright`, `a_node_another_node_lists_is_kept` |
| The only node is kept until it has failed five times with no answer, and the next tend then seeds | `the_only_node_is_kept_until_it_has_failed_five_times` |
| Failing alone removes no node while another answers; with no node answering, only the fifth failure does | `a_failing_node_is_not_removed_outright_while_another_answers`, `a_tend_no_node_answered_removes_only_after_five_failures` |
| A tend seeds with no node, and a `seed_only_cluster` below its seed count | `a_tend_seeds_with_no_node_and_a_seed_only_cluster_below_its_seeds` |
| A node is moved to another address only after three failed tends, and only while active | `a_node_is_moved_only_after_three_failed_tends_and_while_active` |
| A peers generation that differs is read again; only one that went backwards from a real value is a restart | `a_peers_generation_that_differs_is_read_again`, `only_a_generation_that_went_backwards_is_a_restart` |
| The split-cluster guard holds back only a node with no peer among several refreshed, never one added in this tend | `the_split_guard_holds_back_only_a_lone_node_among_several` |
| Every partition has a bit of its own in a bitmap; a short bitmap gives no answer and no panic | `every_partition_has_its_own_bit`, `a_bitmap_too_short_has_no_answer_and_no_panic` |
| A slot is taken only by a claim of a regime not older | `a_slot_is_taken_only_by_a_claim_of_a_regime_not_older`; on a real map, test `a_slot_changes_hands_only_by_a_claim_of_a_regime_not_older` |
| The error-rate window ends every `error_rate_window` tends, never for a window of 0 | `the_error_window_ends_every_window_tends_and_never_for_no_window` |
| The view agrees only when every node that reported counts the same nodes, and one has reported | `the_view_agrees_only_when_*`, `a_view_no_node_reported_on_does_not_agree` |
| The first stabilization ends by the sixtieth tend, at once on a converged view, and after three tends without progress | `the_wait_ends_by_the_tend_limit`, `a_converged_view_ends_the_wait_at_once`, `three_tends_without_progress_end_the_wait`, `an_unchanged_view_*`, `a_changed_view_*` |
| A reply that fails to parse changes nothing in the map and commits no generation; merges cannot interleave (the merge is not `async` and holds the lock) | test `a_reply_that_fails_to_parse_changes_nothing` |
| A node that loses a slot is asked for its map again | test `a_slot_changes_hands_only_by_a_claim_of_a_regime_not_older` |
| A removed node is in no slot of the map, and the map then reports its partitions unowned | test `a_removed_node_is_scrubbed_from_the_partition_map` |
| Every alias names a node of the node list | tests `removing_a_node_keeps_an_alias_another_node_took_over`, `a_node_that_is_not_added_gets_no_alias` |
| A damaged `replicas` reply and any peers reply over the grammar's characters is an error or a result, never a panic | tests `a_damaged_replicas_reply_is_an_error_not_a_panic`, `a_reply_with_fewer_bitmaps_than_it_declares_is_refused`, `any_reply_is_parsed_or_refused` |

#### Whole tends (`tests/src/tend_steps.rs`)

The rules say what to decide; these tests check that a tend asks them the right question and does
what they answer. A client is built with no tend task (`Client::new_untended`, hidden) and pointed
at fake nodes on the loopback. The test runs each tend itself (`Client::tend_once`) and changes what
a node answers between two tends, so nothing depends on timing. After every tend the same checks
run: no two nodes share a name, every alias names a node of the list and every node is reached by
its aliases, and the partition map names no node outside the list. No server is needed.

| Property | Test |
| --- | --- |
| A healthy cluster is whole after one tend from one seed: every node, every map. Once nothing changes on the servers, a tend asks for no peers list and no map | `a_healthy_cluster_is_whole_after_one_tend` |
| A node reached through a peer of a peer joins in the same tend, with its map | `a_peer_of_a_peer_joins_in_the_same_tend` |
| Construction returns for a cluster that never becomes whole: no node, no readable map, a peer that never answers | `construction_ends_for_a_cluster_that_never_becomes_whole` |
| Under `fail_if_not_connected` construction fails only when no node answered or none produced a map | `construction_fails_only_when_no_node_produced_a_map` |
| Nodes that answer and list each other are never removed or replaced; a node is counted once per node that lists it, from zero every tend, and only for a peer that is a node | `nodes_that_answer_and_list_each_other_are_never_removed`, `a_listed_peer_that_is_no_node_is_not_counted` |
| A node added by a tend is not removed by it | `a_node_added_by_a_tend_is_not_removed_by_it` |
| The last node stays while it answers, goes at its fifth failed tend with its aliases and partitions, and the empty list is seeded again | `the_last_node_stays_while_it_answers_and_the_empty_list_is_seeded_again` |
| A failing node stays while a node lists it, and goes when none does; its partitions are unowned until claimed | `a_failing_node_goes_when_no_node_lists_it_and_its_partitions_wait_for_a_claim` |
| A node that answers and that no node lists stays while it owns a partition, and goes once it owns none | `an_unlisted_node_that_answers_stays_while_it_owns_a_partition` |
| A node that answers under another name leaves the list in that tend | `a_node_that_answers_under_another_name_is_removed` |
| A `seed_only_cluster` asks for no peers list and adds no peer, tries a missing seed on every tend, never removes a failing seed, and replaces a seed whose address answers as another node | `a_seed_only_cluster_keeps_to_its_seeds`, `a_seed_only_cluster_takes_the_node_that_replaced_a_seed` |
| A `seed_only_cluster` short of a seed validates only the seed it is short of: a seed it holds is asked nothing but the tend's refresh | `a_seed_only_cluster_does_not_validate_a_seed_it_holds` |
| A node that joins from the seeds after construction is a view change, told to the translator once: a late seed of a `seed_only_cluster`, and a cluster seeded again after losing every node | `a_seed_that_joins_late_is_a_view_change`, `a_cluster_seeded_again_is_a_view_change` |
| A peers generation is taken only in a tend in which every listed peer is a node; until then the list is read every tend | `a_peers_generation_is_taken_only_when_every_listed_peer_is_a_node` |
| Each way a refresh fails counts one failure and one failed tend and forgets the generations; the next good refresh reads peers and map again and clears both counts | `a_failed_refresh_forgets_the_generations_and_the_next_good_one_reads_all_again` |
| A map that cannot be read leaves the published map alone, takes no generation and is asked for again, while another node's claim of the same tend lands | `a_map_that_cannot_be_read_is_asked_for_again` |
| A tend that panics part-way publishes nothing, and the next one runs; the tend task outlives it | `a_tend_that_panics_publishes_nothing_and_the_next_one_runs`, `the_tend_task_outlives_a_tend_that_panics` |
| Every sequence of two events from a whole cluster of three nodes, a tend after each (225 histories; 3375 with three events, run on purpose). The events: a node stops or starts answering, starts or stops listing another, claims every partition, answers under another name. After every tend: the checks above; a node that answers and that an answering node lists is neither removed nor replaced; no listed node is inactive or known by a name its address does not answer to | `every_sequence_of_two_events_leaves_a_sound_view`, `every_sequence_of_three_events_leaves_a_sound_view` (ignored: three minutes) |
| A tend after `close` does nothing; `close` does not wait out the tend interval and leaves an empty view | `a_tend_after_close_does_nothing`, `close_ends_the_tend_task_at_once_and_nothing_tends_after_it` |

In `cluster/mod.rs` (`tend_tests`), on the list and the map alone:

| Property | Test |
| --- | --- |
| The list takes one node of a name, in any order of offers | `the_list_takes_one_node_of_a_name` |
| The list of a `seed_only_cluster` never passes its seed count | `a_seed_only_cluster_takes_no_more_nodes_than_it_has_seeds` |
| Only the master row decides whether a partition is owned; a short row is unowned throughout | `only_the_master_row_decides_whether_a_partition_is_owned` |
| The node list, the aliases and the partition map have one writer at a time: a write outside a tend, and a second tend while one runs, stop a debug build. A tend that ends, fails or is dropped part-way gives its turn up | `a_write_of_the_view_outside_a_tend_is_caught`, `two_tends_at_once_are_caught`, `a_turn_ends_when_it_is_dropped`; `tests/src/tend_steps.rs`: `a_tend_that_is_dropped_leaves_the_next_one_free`; every test that tends runs under the check |

Checked by tests that were there before this work, against fake nodes or a scripted connect:

| Property | Where |
| --- | --- |
| A peer several nodes list is validated once. Collisions create neither node. A peer that never answers holds back no other peer and no tend | `tests/src/discovery.rs`: `*_collision_*`, `pass_through_peers_reaching_one_node_create_neither`, `a_newcomer_colliding_with_a_live_node_is_refused_on_tend`, `a_peer_that_never_answers_does_not_hold_back_another_peer`, `a_pending_peer_joins_once_its_address_answers` |
| Alternate addresses: a peer without one is never connected, a lone seed without one is admitted, a seed with peers is refused | `tests/src/discovery.rs`: `a_seed_without_an_alternate_address_*`, `a_lone_seed_*`, `a_peer_*_alternate_*` |
| The translator is told of view changes after construction | `translator_is_told_about_node_additions_and_address_changes` |
| Address moves: after three failed tends, one node per name, never onto an address that answers as another node | `a_failing_node_moves_to_another_address_of_its_name`, `a_move_waits_three_tends_and_leaves_one_node_per_name`, `a_lone_node_moves_*`, `a_node_does_not_move_to_an_address_that_answers_as_another_node` |
| Staggered connect and the order of aliases | `cluster/node_validator.rs` tests |
| Peer retries: one attempt per interval, counted from the last attempt, a bound on attempts in flight, a result taken once and only at an address the peer is still listed at, a pruned peer stops | `cluster/peer_retries.rs` tests, `tests/src/tend_steps.rs`: `a_peer_found_at_an_address_it_is_no_longer_listed_at_is_not_taken` |
| A node with no map yet does not fail construction; a node owns its partitions on the tend that adds it | `a_node_without_a_partition_map_yet_does_not_fail_construction`, `a_node_owns_its_partitions_on_the_tend_that_adds_it` |
| A node that answers a tend clears its stored open failure | `a_command_to_a_node_refusing_connections_fails_without_waiting_out_its_timeout` |
| The seed refresher: urgent refresh pacing, empty against failed refresh, overruns, the provider closed once | `cluster/seed_refresher.rs` tests, `tests/src/discovery.rs` |

## What is not proved

- The pooled resize against real bytes. The solver does not finish it for symbolic sizes. The
  decision is proved (`LeasePlan`) and the bytes are compared with the plain resize at every
  boundary by the test `pooled_and_plain_resize_agree_at_every_boundary`.
- The pool with more than two classes and two slots. The proofs are by induction from any state
  within the invariant, on a pool of that shape; the code does not depend on the counts.
- That every caller of the queue keeps the two rules of a slot. The code that opens connections,
  the return of a connection (`PooledConnection`) and the recovery task do so by construction
  (`Slot`), and so does `Node::put_connection`. Only tests still call `put_back` themselves.
- The idle sweep on pools larger than the enumerated ones. Its single decision is proved for
  every input; its order is checked on every small pool, not proved.
- Connections returned while a sweep runs. The sweep then still ends, by the limit on looks
  (`max_looks`), which no proof covers beyond the loom test of one return during one sweep.
- The node choice against a map that changes under it. A choice reads one snapshot of the map;
  whether a node is active is read as the walk goes, and a node closed after it was asked is
  still given. The command then fails on it and the retry moves on.
- The rack-aware choice for more than three replicas and two racks. It is proved on every map of
  that size; the code does not depend on the counts.
- The retry loops themselves. The rules are proved for every input; that the two loops ask them
  the right questions is tested on fake nodes, for the budgets named above. The rounds of a query
  or a scan (`PartitionTracker`) spend their retries by their own count: see "Query and scan".
  That a query stream gets one try in the single-record loop is proved as a rule and has no
  fake-node test: the integration suite runs it against a server.
- Timings beyond a margin. The fake-node tests allow 250 ms for a loaded machine, so they show
  that a call ends by its deadline and a sleep is taken, not how exactly.
- A call with the largest retry count and no total timeout. It is tried until it succeeds, which
  is what its policy asks for.
- The tend for every cluster. The rules are proved for every input. The whole tend is tested on
  the sequences named above and on every sequence of two events (three, on purpose) from a whole
  cluster of three fake nodes. Longer sequences, more nodes, a `seed_only_cluster` and anything
  that depends on time between two tends (a peer retried in the background) are not enumerated.
- That only a tend writes the node list, the aliases and the partition map, in a release build.
  Debug builds check it at every write (`Cluster::begin_turn`, `in_turn`), and so every test
  suite does; a release build takes the turn and checks nothing.
- Peer validation, collisions, address moves, peer retries and the seed refresher have tests and
  no proof. The tests were checked against 27 mutants; those that survived got a test
  (`the_interval_runs_from_the_last_attempt`, `a_refresher_closed_twice_closes_the_provider_once`,
  `a_peer_found_at_an_address_it_is_no_longer_listed_at_is_not_taken`, and a stronger
  `a_node_does_not_move_to_an_address_that_answers_as_another_node`). Three guards have no test,
  because fake nodes on the loopback cannot reach them: a failing node replaced by a peer listed
  at another address (a node on the loopback is never replaced), and the two checks that keep a
  moving node off an address another live node is on (they need one address to answer as two
  nodes).
- The request encoder for every request. The numbers and the headers are proved for every input;
  whole requests are checked on the ones the generator draws, a few thousand of each kind.
  Requests the generator does not draw are not checked: an aggregation query, a Top-K query (its
  own tests check its two fields), a query that resumes with a `WHERE` clause compiled by the
  server, the vector expressions, and an expression deeper than the filters drawn.
- The rounds of a query against every cluster. The rules are proved for every input; that the
  tracker asks them the right questions is tested on two fake nodes, for two requests of
  trouble each. More nodes, more rounds, a partition map that changes between two rounds, a
  query on a secondary index (its cursor also carries the value a record was found by) and a
  Top-K query are not enumerated; the integration suite runs them against a server. The rule of
  the cursor has an exhaustive test and no proof: the solver does not finish it on a `Vec`.
  Several callers that take the records of one query side by side are tested by the unit tests
  of the tracker, not on fake nodes.
- The rows of a batch against every cluster. The rules are proved for every input, and a model
  of one command for every answer of three rows in three tries; that the batch command follows
  the model is tested on two fake nodes with two rows each. More rows, more nodes, a partition
  map that changes between two tries and the batch commands of a transaction (verify and
  roll) are not enumerated; the integration suite runs them against a server.
- A batch whose future is dropped. The rows travel through the client while the call runs, so
  the caller's operations are left without them; the documentation says so. With the nodes
  asked at once, the requests already sent go on in their tasks and their writes are applied.
- That the server takes a request the reader here takes. The reader is the wire format as the
  client and the protocol documents state it; the integration suite is what runs the requests.
- What the server does with a write in doubt. The fake nodes say what the client claims; whether a
  record is then rolled forward or back is the server's part and the transaction tests'.
- The steps of a transaction against a server. The rules are proved for every state and outcome;
  that the client asks them the right questions is tested on fake nodes, and on a server for the
  reads a commit verifies. A batch of rolls that cannot be built has no test of its own: its
  request holds no value of the caller, so it fails to build only past the largest buffer, with
  some five million writes of one node. It ends as every batch that cannot be built does, which
  `batch_steps::a_batch_whose_request_cannot_be_built_is_not_sent` holds: rows that are not in
  doubt.
- A command of a transaction whose future is dropped after its request was sent. It is no longer
  counted as running, and what it wrote is not among the writes the commit rolls.
- Anything that needs a socket or a runtime: opening, login, recovery, the keep-alive probe.
- The mutex and the clock. Under Kani they are replaced by `net/sync.rs`: a single-thread cell and
  an arbitrary clock value. Locking is checked by loom, not Kani.
- That the recovery of a connection ends exactly at the end of the late answer, for every
  answer. Kani proves the two rules it asks; the reading itself is a loop over a socket. The
  fake-node tests cut an answer at every byte of the head of a single answer and of a batch
  message, and a live server's late batch answer was read to its end and its connection kept.
- Every place a future can be dropped. The tests drop a call at the waits that owe something to
  somebody else: a request on the wire, the mark of a commit, the answers of a batch, a read in
  the middle of an answer. A call dropped while it waits for a connection or sleeps between two
  tries owes nothing but what the guards of the pool and of the transaction already give back.
- That a Top-K answer is the same whatever the order the nodes answer in, when a record is
  sent twice (a partition that moves is read on two nodes) and the limit is smaller than the
  number of records. A row that was evicted is forgotten; an older copy of its record that
  arrives later is taken as a new record. With a limit of 1: the copy of A ranked 5 at time 1,
  then B ranked 3, then the copy of A ranked 1 at time 0, ends with the old copy of A; the old
  copy first ends with B. The Java client does the same. To remember every digest seen would
  cost the memory the limit is there to save.

## Adding a proof

Each property was checked against mutants: break the code the property is about and see the harness
fail. A harness no mutant can fail proves nothing. What made harnesses fit: no memory behind the
pooled values, literal shapes instead of pushes in a loop, one step from an arbitrary state instead
of a sequence of steps, one harness per case.
