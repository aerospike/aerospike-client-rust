# Proofs of the client

Machine-checked properties of the Rust client. The proofs live next to the code they are about, in
modules compiled only for the tool that runs them, so a normal build never sees them:

| Tool | What it checks | Where | Compiled under |
| --- | --- | --- | --- |
| [Kani](https://model-checking.github.io/kani/) (bounded model checker) | a property for every input of a function, panics and overflow included | `#[cfg(kani)] mod proofs` | `cargo kani` |
| [loom](https://docs.rs/loom) | a property under every interleaving of a few threads | `#[cfg(all(test, aerospike_loom))] mod loom_tests` | `--cfg aerospike_loom` |

```bash
proofs/client/kani.sh                 # every Kani harness, about four minutes
proofs/client/kani.sh age_keeps_the_invariant
proofs/client/loom.sh                 # every loom test, about one minute
```

Kani is installed with `cargo install --locked kani-verifier && cargo kani setup`. The proofs were
written against Kani 0.68. `kani.sh` stops a solver that passes `KANI_MEM_GB` (default 10) or
`KANI_TIMEOUT` seconds (default 600): Kani itself has no memory limit, and a harness that does not
fit takes the machine with it.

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
| Commands take the newest connection, the idle sweep the oldest | `the_newest_is_taken_first_and_the_oldest_is_the_tail` |
| The sweep takes the oldest only when it is wanted, and skips a queue in use instead of waiting | `the_oldest_is_taken_only_when_wanted`, `a_queue_in_use_is_skipped` |
| Clearing takes every idle connection, and releasing each slot keeps the invariant | `clearing_takes_every_idle_item` |
| The limit is shared out whole among the queues, no two shares more than one apart | `the_capacity_is_shared_out_whole`, `the_shares_of_up_to_four_queues_add_up` |
| Going round the queues stays in bounds and looks at each queue once, from any hint | `the_next_queue_is_one_on_going_round`, `a_round_looks_at_every_queue_once` |
| The sweep never closes the floor (`min_conns_per_node`), never touches a fresh connection, never keeps alive one it is waiting to retire | `the_idle_sweep_keeps_the_floor_and_leaves_the_fresh_alone` |
| With threads racing: reservations never pass the capacity; a held slot always has room; opening, taking and clearing together lose no slot and release none twice; the same for a return during the sweep; a `Slot` dropped unused goes back once | `loom_*` in `connection_pool.rs` |

## What is not proved

- The pooled resize against real bytes. The solver does not finish it for symbolic sizes. The
  decision is proved (`LeasePlan`) and the bytes are compared with the plain resize at every
  boundary by the test `pooled_and_plain_resize_agree_at_every_boundary`.
- The pool with more than two classes and two slots. The proofs are by induction from any state
  within the invariant, on a pool of that shape; the code does not depend on the counts.
- That every caller of the queue keeps the two rules of a slot. The code that opens connections
  does so by construction (`Slot`). `PooledConnection`, the recovery task and the tests still call
  `put_back` and `reduce_capacity` themselves; they are covered by tests, not proofs.
- The order of the idle queue by deadline. The sweep looks only at the oldest connection. A
  deadline is set at a connection's last read and the order at its return, so a connection can
  expire behind a fresher one; it is then retired late, or taken by a command first.
- The cluster-wide count of background opens (`OpeningPlace` in `cluster/node.rs`): a test, no
  proof.
- Anything that needs a socket or a runtime: opening, login, recovery, the keep-alive probe.
- The mutex and the clock. Under Kani they are replaced by `net/sync.rs`: a single-thread cell and
  an arbitrary clock value. Locking is checked by loom, not Kani.

## Adding a proof

Each property was checked against mutants: break the code the property is about and see the harness
fail. A harness no mutant can fail proves nothing. What made harnesses fit: no memory behind the
pooled values, literal shapes instead of pushes in a loop, one step from an arbitrary state instead
of a sequence of steps, one harness per case.
