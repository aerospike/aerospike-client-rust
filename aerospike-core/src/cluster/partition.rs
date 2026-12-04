// Copyright 2015-2026 Aerospike, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

use std::fmt;
use std::sync::Arc;

use crate::cluster::node;
use crate::cluster::{Cluster, Node, PartitionTable, Partitions};
use crate::errors::{Error, Result};
use crate::policy::{ReadModeSc, Replica};
use crate::Key;

/// Partition encapsulates partition information used for node selection.
/// Carries `replica`, `sequence`, and `linearize` fields for managing
/// retry behavior and strong-consistency mode.
#[derive(Debug, Clone)]
pub struct Partition<'a> {
    pub namespace: &'a str,
    pub partition_id: usize,
    pub replica: Replica,
    pub sequence: usize,
    pub linearize: bool,
    pub is_write: bool,
    /// Node the previous attempt of this command selected. `PreferRack`
    /// routing deprioritizes it on retry — a same-rack node that just
    /// failed is worse than a different-rack node (Java `Partition.prevNode`).
    pub prev_node: Option<Arc<Node>>,
}

impl<'a> Partition<'a> {
    pub const fn new(namespace: &'a str, partition_id: usize) -> Self {
        Partition {
            namespace,
            partition_id,
            replica: Replica::Master,
            sequence: 0,
            linearize: false,
            is_write: false,
            prev_node: None,
        }
    }

    fn new_by_key(key: &'a Key) -> Self {
        Self::new(&key.namespace, key.partition_id())
    }

    /// Create a partition for write operations. `Sequence` and `PreferRack`
    /// walk the replicas on retry; the other modes always target the master.
    pub fn for_write(key: &'a Key, replica: Replica) -> Self {
        let mut p = Self::new_by_key(key);
        p.replica = replica;
        p.is_write = true;
        p
    }

    /// Create a partition for read operations, applying SC mode overrides
    /// based on the namespace's SC mode and the policy's `ReadModeSc` setting.
    pub fn for_read(
        cluster: &Cluster,
        key: &'a Key,
        replica: Replica,
        read_mode_sc: ReadModeSc,
    ) -> Self {
        let mut p = Self::new_by_key(key);
        let sc_mode = cluster
            .partition_map
            .load()
            .get(&key.namespace)
            .is_some_and(|partitions| partitions.sc_mode);
        (p.replica, p.linearize) = read_route(sc_mode, replica, read_mode_sc);
        p
    }

    /// The node for this partition, from the cluster's partition map as it
    /// is now.
    pub fn get_node(&mut self, cluster: &Cluster) -> Result<Arc<Node>> {
        // A read sent to any node asks nothing of the map.
        if !self.is_write && self.replica == Replica::Random {
            return cluster.get_random_node();
        }
        let pmap = cluster.partition_map.load();
        let table = self.table(&pmap)?;
        self.get_node_in(cluster, table)
            .map(|node| Arc::clone(node.as_arc()))
    }

    /// The node for this partition, selected from an already looked-up
    /// namespace table. For a scan or query that assigns all 4096 partitions
    /// in one loop, this is what makes the loop cheap: the map is loaded and
    /// the namespace hashed once by the caller, and the node comes back
    /// borrowed from the table rather than cloned, so the per-partition cost
    /// is an index and an `is_active` load, with no atomic on a counter every
    /// in-flight query shares. `Replica::Random` has no table to borrow from
    /// and returns an owned node.
    pub(crate) fn get_node_in<'t>(
        &mut self,
        cluster: &Cluster,
        table: &'t Partitions,
    ) -> Result<NodeRef<'t>> {
        let node = if self.is_write {
            match self.replica {
                Replica::Sequence | Replica::PreferRack => self.sequence_node_in(table)?,
                Replica::Master | Replica::MasterProles | Replica::Random => {
                    self.master_node_in(table)?
                }
            }
        } else {
            match self.replica {
                Replica::Sequence => self.sequence_node_in(table)?,
                Replica::PreferRack => self.rack_node_in(cluster, table)?,
                Replica::Master => self.master_node_in(table)?,
                Replica::MasterProles => self.master_proles_node_in(cluster, table)?,
                Replica::Random => return cluster.get_random_node().map(NodeRef::Owned),
            }
        };

        Ok(NodeRef::Borrowed(node))
    }

    /// This partition's namespace in a partition-map snapshot.
    pub(crate) fn table<'p>(&self, pmap: &'p PartitionTable) -> Result<&'p Partitions> {
        pmap.get(self.namespace)
            .ok_or_else(|| invalid_namespace_error(self.namespace, pmap.len()))
    }

    /// Prepare the partition for a retry attempt by advancing the sequence number.
    /// Dispatches to read or write retry logic based on `is_write`.
    pub const fn prepare_retry(&mut self, is_client_timeout: bool) {
        if self.is_write {
            // Write retries: advance sequence unless client timeout
            if !is_client_timeout {
                self.sequence += 1;
            }
        } else {
            // Read retries: advance sequence unless client timeout AND linearize
            if !is_client_timeout || !self.linearize {
                self.sequence += 1;
            }
        }
    }

    pub(crate) fn sequence_node_in<'t>(
        &mut self,
        partitions: &'t Partitions,
    ) -> Result<&'t Arc<Node>> {
        let found = first_usable(self.sequence, partitions.replicas, |place| {
            self.replica_at(partitions, place).is_some_and(|node| node.is_active())
        });
        match found.and_then(|place| Some((place, self.replica_at(partitions, place)?))) {
            Some((place, node)) => {
                self.sequence = place;
                Ok(node)
            }
            None => Err(invalid_node_error(self)),
        }
    }

    /// The node that holds this partition as its replica number `place`, if
    /// the map has one. A partition id past the last partition has none: it
    /// would otherwise be read from the row of another replica.
    fn replica_at<'t>(&self, partitions: &'t Partitions, place: usize) -> Option<&'t Arc<Node>> {
        if self.partition_id >= node::PARTITIONS || place >= partitions.replicas {
            return None;
        }
        partitions
            .nodes
            .get(place * node::PARTITIONS + self.partition_id)?
            .1
            .as_ref()
    }

    fn rack_node_in<'t>(
        &mut self,
        cluster: &Cluster,
        partitions: &'t Partitions,
    ) -> Result<&'t Arc<Node>> {
        let replica_count = partitions.replicas;
        if replica_count == 0 {
            return Err(invalid_node_error(self));
        }

        // An empty list is treated as "not configured" rather than as a rack
        // set that matches nothing: the loop below would run zero times, record
        // no fallback, and fail node selection with an error the retry loop
        // reports as a timeout. `ClientPolicy::validate` refuses `Some([])`, so
        // this only catches a live policy that a dynamic-config reload emptied.
        let policy = cluster.client_policy.load();
        let rack_ids = if policy.rack_aware() {
            policy.rack_ids.as_deref()
        } else {
            None
        };
        let rack_ids = rack_ids.ok_or_else(|| {
            Error::invalid_argument(
                "Attempted to use Replica::PreferRack without configuring racks in client policy"
                    .to_string(),
            )
        })?;

        // Java Partition.getRackNode: racks are tried in preference order,
        // and the node the previous attempt failed on is deprioritized:
        // preferred-rack match first, then any other active node, and the
        // previous node only as a last resort. `rack_choice` is that order.
        let seat = |place: usize| {
            self.replica_at(partitions, place).map(|node| Seat {
                active: node.is_active(),
                previous: self
                    .prev_node
                    .as_ref()
                    .is_some_and(|prev| Arc::ptr_eq(prev, node)),
            })
        };
        let on_rack = |place: usize, rack: usize| {
            self.replica_at(partitions, place)
                .is_some_and(|node| node.has_rack(self.namespace, rack_ids[rack]))
        };
        let found = rack_choice(self.sequence, replica_count, rack_ids.len(), seat, on_rack);

        match found.and_then(|place| Some((place, self.replica_at(partitions, place)?))) {
            Some((place, node)) => {
                self.prev_node = Some(Arc::clone(node));
                self.sequence = place;
                Ok(node)
            }
            None => Err(invalid_node_error(self)),
        }
    }

    fn master_proles_node_in<'t>(
        &self,
        cluster: &Cluster,
        partitions: &'t Partitions,
    ) -> Result<&'t Arc<Node>> {
        // One draw of the counter all readers share says where this read
        // starts, and the read walks the replicas from there. A draw for each
        // try let another reader's draw in between send the read to the same
        // replica every time.
        let count = partitions.replicas;
        let draw = cluster
            .replica_index
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed)
            .wrapping_add(1);
        first_usable(start_of(draw, count), count, |place| {
            self.replica_at(partitions, place).is_some_and(|node| node.is_active())
        })
        .and_then(|place| self.replica_at(partitions, place))
        .ok_or_else(|| invalid_node_error(self))
    }

    fn master_node_in<'t>(&self, partitions: &'t Partitions) -> Result<&'t Arc<Node>> {
        self.replica_at(partitions, 0)
            .filter(|node| node.is_active())
            .ok_or_else(|| invalid_node_error(self))
    }
}

/// The replica a read goes by, and whether it is linearized, for the
/// replica and the read mode its policy asks for. A namespace that is not
/// strong-consistency has no read mode. In one that is, a `Session` read
/// goes to the master, and a `Linearize` read does not go by rack.
const fn read_route(
    sc_mode: bool,
    replica: Replica,
    read_mode_sc: ReadModeSc,
) -> (Replica, bool) {
    if !sc_mode {
        return (replica, false);
    }
    match read_mode_sc {
        ReadModeSc::Session => (Replica::Master, false),
        ReadModeSc::Linearize => match replica {
            Replica::PreferRack => (Replica::Sequence, true),
            _ => (replica, true),
        },
        ReadModeSc::AllowReplica | ReadModeSc::AllowUnavailable => (replica, false),
    }
}

/// The place a walk of `count` places starts at for a draw of a counter
/// that every caller shares. A counter that has wrapped still gives one.
pub const fn start_of(draw: isize, count: usize) -> usize {
    if count == 0 {
        return 0;
    }
    draw.unsigned_abs() % count
}

/// The first of `count` places that `usable` takes, walking from `first`
/// and wrapping. Each place is asked once, in the order of the walk, so
/// the answer is `None` only when no place is usable.
pub fn first_usable(
    first: usize,
    count: usize,
    mut usable: impl FnMut(usize) -> bool,
) -> Option<usize> {
    if count == 0 {
        return None;
    }
    let first = first % count;
    let mut step = 0;
    while step < count {
        let place = (first + step) % count;
        if usable(place) {
            return Some(place);
        }
        step += 1;
    }
    None
}

/// What the rack-aware choice asks of the replica at a place.
#[derive(Debug, Clone, Copy)]
struct Seat {
    /// The node is active.
    active: bool,
    /// The node is the one the last try of this command went to.
    previous: bool,
}

/// The replica a rack-aware read goes to, of `count` replicas walked from
/// `first`, with `racks` preferred racks in order of preference. `seat`
/// tells of the replica at a place, or `None` where the map has no node;
/// `on_rack` tells whether the replica at a place is on a preferred rack.
///
/// The choice is the first active replica on the most preferred rack that
/// has one, the node of the last try left out. With none, the first active
/// replica that is not the node of the last try. With none, that node if it
/// is active.
fn rack_choice(
    first: usize,
    count: usize,
    racks: usize,
    seat: impl Fn(usize) -> Option<Seat>,
    on_rack: impl Fn(usize, usize) -> bool,
) -> Option<usize> {
    if count == 0 {
        return None;
    }
    let first = first % count;
    let mut other = None;
    let mut previous = None;

    // With no rack to prefer there is still one walk, which no replica is
    // on the rack of.
    let passes = if racks == 0 { 1 } else { racks };
    let mut rack = 0;
    while rack < passes {
        let mut step = 0;
        while step < count {
            let place = (first + step) % count;
            if let Some(seat) = seat(place) {
                if seat.previous {
                    if previous.is_none() && seat.active {
                        previous = Some(place);
                    }
                } else if rack < racks && on_rack(place, rack) {
                    if seat.active {
                        return Some(place);
                    }
                } else if other.is_none() && seat.active {
                    other = Some(place);
                }
            }
            step += 1;
        }
        rack += 1;
    }

    other.or(previous)
}

/// A selected node: borrowed from the partition table the caller holds, or
/// owned where there is no table to borrow from (`Replica::Random`).
pub enum NodeRef<'t> {
    Borrowed(&'t Arc<Node>),
    Owned(Arc<Node>),
}

impl NodeRef<'_> {
    pub const fn as_arc(&self) -> &Arc<Node> {
        match self {
            NodeRef::Borrowed(node) => node,
            NodeRef::Owned(node) => node,
        }
    }
}

impl PartialEq for Partition<'_> {
    fn eq(&self, other: &Partition) -> bool {
        self.namespace == other.namespace && self.partition_id == other.partition_id
    }
}

impl fmt::Display for Partition<'_> {
    fn fmt(&self, f: &mut fmt::Formatter) -> std::result::Result<(), fmt::Error> {
        write!(f, "Partition ({}: {})", self.namespace, self.partition_id)
    }
}

fn invalid_namespace_error(namespace: &str, map_size: usize) -> Error {
    if map_size == 0 {
        Error::invalid_namespace("Partition map empty".to_string())
    } else {
        Error::invalid_namespace(format!("Namespace not found in partition map: {namespace}"))
    }
}

fn invalid_node_error(partition: &Partition) -> Error {
    Error::invalid_node(format!(
        "Cannot get appropriate node for namespace: {} partition: {}",
        partition.namespace, partition.partition_id
    ))
}

#[cfg(kani)]
mod proofs {
    use super::*;

    /// The most replicas the proofs walk. The walk has no case that needs
    /// more: a start, a wrap and a place in between.
    const REPLICAS: usize = 4;

    /// The place `step` places after `first` in a walk of `count`.
    fn at(first: usize, step: usize, count: usize) -> usize {
        (first % count + step) % count
    }

    /// A walk gives a usable place, the first one in its order, and gives
    /// none only when no place is usable: for any start, a counter's last
    /// value included.
    #[kani::proof]
    #[kani::unwind(6)]
    fn a_walk_takes_the_first_usable_place_and_gives_none_only_when_there_is_none() {
        let count: usize = kani::any();
        kani::assume(count >= 1 && count <= REPLICAS);
        let first: usize = kani::any();
        let usable: [bool; REPLICAS] = kani::any();

        let mut asked = [0u8; REPLICAS];
        let found = first_usable(first, count, |place| {
            asked[place] += 1;
            usable[place]
        });

        let mut step = 0;
        let mut expected = None;
        while step < count {
            let place = at(first, step, count);
            if expected.is_none() && usable[place] {
                expected = Some(place);
            }
            assert!(asked[place] <= 1, "a place asked twice");
            step += 1;
        }
        assert_eq!(found, expected);
        if let Some(place) = found {
            assert!(place < count && usable[place]);
        }
    }

    /// No count of places makes a walk fail: with none there is no place.
    #[kani::proof]
    fn a_walk_of_no_places_gives_none() {
        let first: usize = kani::any();
        assert!(first_usable(first, 0, |_| true).is_none());
        assert_eq!(start_of(kani::any(), 0), 0);
    }

    /// Any value of the shared counter, the most negative included, starts
    /// a walk at one of its places.
    #[kani::proof]
    fn any_draw_starts_a_walk_at_one_of_its_places() {
        let count: usize = kani::any();
        kani::assume(count >= 1 && count <= REPLICAS);
        let draw: isize = kani::any();
        assert!(start_of(draw, count) < count);
    }

    /// Two draws one after the other start at neighbouring places, so the
    /// reads are spread: the round robin. (Not across the counter's wrap.)
    #[kani::proof]
    fn draws_in_a_row_start_at_places_in_a_row() {
        let count: usize = kani::any();
        kani::assume(count >= 1 && count <= REPLICAS);
        let draw: isize = kani::any();
        kani::assume(draw >= 0 && draw < isize::MAX);
        assert_eq!(start_of(draw + 1, count), (start_of(draw, count) + 1) % count);
    }

    /// The rack-aware choice is the stated order, for every map of up to
    /// three replicas and two preferred racks: the first active replica on
    /// the most preferred rack that has one, the node of the last try left
    /// out; else the first active replica that is not that node; else that
    /// node if it is active; else none.
    #[kani::proof]
    #[kani::unwind(5)]
    fn the_rack_choice_is_the_stated_order() {
        const COUNT: usize = 3;
        const RACKS: usize = 2;
        let count: usize = kani::any();
        kani::assume(count >= 1 && count <= COUNT);
        let racks: usize = kani::any();
        kani::assume(racks <= RACKS);
        let first: usize = kani::any();
        let there: [bool; COUNT] = kani::any();
        let active: [bool; COUNT] = kani::any();
        let previous: [bool; COUNT] = kani::any();
        let on: [[bool; RACKS]; COUNT] = kani::any();

        let found = rack_choice(
            first,
            count,
            racks,
            |place| {
                there[place].then_some(Seat {
                    active: active[place],
                    previous: previous[place],
                })
            },
            |place, rack| on[place][rack],
        );

        // The statement, with no walk shared with the code: for each
        // order of preference, the first place of the walk that fits.
        let fits = |place: usize, rack: Option<usize>, last: bool| {
            there[place]
                && active[place]
                && previous[place] == last
                && rack.is_none_or(|rack| on[place][rack])
        };
        let first_that = |rack: Option<usize>, last: bool| {
            let mut step = 0;
            while step < count {
                let place = at(first, step, count);
                if fits(place, rack, last) {
                    return Some(place);
                }
                step += 1;
            }
            None
        };
        let mut expected = None;
        let mut rack = 0;
        while rack < racks {
            if expected.is_none() {
                expected = first_that(Some(rack), false);
            }
            rack += 1;
        }
        let expected = expected
            .or_else(|| first_that(None, false))
            .or_else(|| first_that(None, true));

        assert_eq!(found, expected);
    }

    /// A digest has one partition, under 4096, whatever its bytes: the low
    /// 12 bits of its first two bytes read as a little-endian number, which
    /// is what its first four bytes read that way give too.
    #[kani::proof]
    fn a_digest_has_one_partition_under_4096() {
        let digest: [u8; 20] = kani::any();
        let id = crate::key::partition_of(&digest);
        assert!(id < node::PARTITIONS);
        let word = u32::from_le_bytes([digest[0], digest[1], digest[2], digest[3]]);
        assert_eq!(id, (word & 0xfff) as usize);
        assert_eq!(id, digest[0] as usize | ((digest[1] as usize & 0x0f) << 8));
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicBool, Ordering};

    use super::*;
    use crate::net::Host;
    use crate::policy::ClientPolicy;

    fn cluster() -> Arc<Cluster> {
        Cluster::new_unconnected(ClientPolicy::default())
    }

    fn node(name: &str, port: u16) -> Arc<Node> {
        Arc::new(Node::test_node_on(name, &Host::new("10.0.0.1", port)))
    }

    /// A node that was closed: in the map until a tend takes it out.
    fn closed(name: &str, port: u16) -> Arc<Node> {
        let node = node(name, port);
        node.close();
        node
    }

    /// A table in which every partition has the same replicas, row by row.
    fn table_of(rows: &[Option<&Arc<Node>>], sc_mode: bool) -> Partitions {
        let mut nodes = Vec::with_capacity(rows.len() * node::PARTITIONS);
        for row in rows {
            nodes.extend(vec![(0, row.cloned()); node::PARTITIONS]);
        }
        Partitions {
            nodes,
            replicas: rows.len(),
            sc_mode,
        }
    }

    /// Stops the other reader of a test when the test is over, however it
    /// ends: a reader left running would keep a failed test from returning.
    struct Stop<'a>(&'a AtomicBool);

    impl Drop for Stop<'_> {
        fn drop(&mut self) {
            self.0.store(true, Ordering::Relaxed);
        }
    }

    fn read(replica: Replica) -> Partition<'static> {
        let mut partition = Partition::new("test", 7);
        partition.replica = replica;
        partition
    }

    fn chosen(partition: &mut Partition<'_>, cluster: &Cluster, table: &Partitions) -> Arc<Node> {
        Arc::clone(partition.get_node_in(cluster, table).unwrap().as_arc())
    }

    /// A master-proles read is served by an active replica, any of them,
    /// and reads in a row go round the replicas.
    #[test]
    fn master_proles_goes_round_the_active_replicas() {
        let cluster = cluster();
        let nodes = [node("a", 3000), node("b", 3001), node("c", 3002)];
        let rows: Vec<Option<&Arc<Node>>> = nodes.iter().map(Some).collect();
        let table = table_of(&rows, false);

        let mut served = [0; 3];
        for _ in 0..30 {
            let node = chosen(&mut read(Replica::MasterProles), &cluster, &table);
            let place = nodes.iter().position(|n| Arc::ptr_eq(n, &node)).unwrap();
            served[place] += 1;
        }
        assert_eq!(served, [10, 10, 10]);

        let down = closed("d", 3003);
        let table = table_of(&[Some(&down), None, Some(&nodes[2])], false);
        for _ in 0..7 {
            let node = chosen(&mut read(Replica::MasterProles), &cluster, &table);
            assert!(Arc::ptr_eq(&node, &nodes[2]));
        }
        let table = table_of(&[Some(&down), None], false);
        assert!(refused(&mut read(Replica::MasterProles), &cluster, &table));
    }

    /// The counter that master-proles reads share is at home at any value:
    /// the last one before it wraps, and the first one after. A draw used
    /// to add one to the value it had fetched, which a debug build stops on.
    #[test]
    fn the_replica_counter_at_its_last_value_still_gives_a_node() {
        let (a, b) = (node("a", 3000), node("b", 3001));
        let table = table_of(&[Some(&a), Some(&b)], false);
        for value in [isize::MAX - 1, isize::MAX, isize::MIN, isize::MIN + 1, -1, 0] {
            let cluster = cluster();
            cluster.replica_index.store(value, Ordering::Relaxed);
            let mut seen = [false; 2];
            for _ in 0..2 {
                let node = chosen(&mut read(Replica::MasterProles), &cluster, &table);
                seen[usize::from(Arc::ptr_eq(&node, &b))] = true;
            }
            assert_eq!(seen, [true, true], "two reads in a row at {value}");
        }
    }

    /// Two readers at once, one replica of two closed: each read is served
    /// by the replica that is left. A reader draws its replica from a
    /// counter all readers share, and used to draw again for each try, so
    /// with another reader's draw in between it tried the closed replica
    /// twice and gave up.
    #[test]
    fn master_proles_finds_the_active_replica_while_others_read() {
        let cluster = cluster();
        let (dead, live) = (closed("a", 3000), node("b", 3001));
        let table = table_of(&[Some(&dead), Some(&live)], false);
        let stop = AtomicBool::new(false);

        std::thread::scope(|scope| {
            scope.spawn(|| {
                while !stop.load(Ordering::Relaxed) {
                    let _ = read(Replica::MasterProles).get_node_in(&cluster, &table);
                }
            });
            let _stop = Stop(&stop);
            let mut refused = 0;
            for _ in 0..200_000 {
                match read(Replica::MasterProles).get_node_in(&cluster, &table) {
                    Ok(chosen) => assert!(Arc::ptr_eq(chosen.as_arc(), &live)),
                    Err(_) => refused += 1,
                }
            }
            assert_eq!(refused, 0, "reads refused with an active replica in the map");
        });
    }

    fn refused(partition: &mut Partition<'_>, cluster: &Cluster, table: &Partitions) -> bool {
        matches!(
            partition.get_node_in(cluster, table),
            Err(err) if matches!(err.kind(), crate::ErrorKind::InvalidNode)
        )
    }

    /// The same for the counter that the calls for any node share.
    #[test]
    fn the_node_counter_at_its_last_value_still_gives_a_node() {
        let (a, b) = (node("a", 3000), node("b", 3001));
        for value in [isize::MAX - 1, isize::MAX, isize::MIN, isize::MIN + 1, -1, 0] {
            let cluster = cluster();
            cluster.node_index.store(value, Ordering::Relaxed);
            {
                let _turn = cluster.begin_turn();
                cluster.set_nodes(vec![a.clone(), b.clone()]);
            }
            let mut seen = [false; 2];
            for _ in 0..2 {
                let node = cluster.get_random_node().unwrap();
                seen[usize::from(Arc::ptr_eq(&node, &b))] = true;
            }
            assert_eq!(seen, [true, true], "two calls in a row at {value}");
        }
    }
    /// A read sent to any node gets an active node of the cluster, whatever
    /// the map says of its partition, and none when no node is active.
    #[test]
    fn a_random_read_gets_an_active_node_of_the_cluster() {
        let cluster = cluster();
        let table = table_of(&[None], false);
        assert!(read(Replica::Random).get_node_in(&cluster, &table).is_err());
        assert!(read(Replica::Random).get_node(&cluster).is_err());

        let (dead, live) = (closed("a", 3000), node("b", 3001));
        {
            let _turn = cluster.begin_turn();
            cluster.set_nodes(vec![dead, live.clone()]);
        }
        for _ in 0..5 {
            assert!(Arc::ptr_eq(&chosen(&mut read(Replica::Random), &cluster, &table), &live));
            // From the cluster too, whose map has no such namespace.
            let node = read(Replica::Random).get_node(&cluster).unwrap();
            assert!(Arc::ptr_eq(&node, &live));
        }
        live.close();
        let err = read(Replica::Random).get_node_in(&cluster, &table).err().unwrap();
        assert!(matches!(err.kind(), crate::ErrorKind::Connection), "{err}");
    }

    /// The same for a read sent to any node: one node of two closed.
    #[test]
    fn a_random_node_is_found_while_others_ask() {
        let cluster = cluster();
        let (dead, live) = (closed("a", 3000), node("b", 3001));
        {
            let _turn = cluster.begin_turn();
            cluster.set_nodes(vec![dead, live.clone()]);
        }
        let stop = AtomicBool::new(false);

        std::thread::scope(|scope| {
            scope.spawn(|| {
                while !stop.load(Ordering::Relaxed) {
                    let _ = cluster.get_random_node();
                }
            });
            let _stop = Stop(&stop);
            let mut refused = 0;
            for _ in 0..200_000 {
                match cluster.get_random_node() {
                    Ok(chosen) => assert!(Arc::ptr_eq(&chosen, &live)),
                    Err(_) => refused += 1,
                }
            }
            assert_eq!(refused, 0, "no node given with an active node in the cluster");
        });
    }

    fn write(replica: Replica) -> Partition<'static> {
        let mut partition = read(replica);
        partition.is_write = true;
        partition
    }

    /// A cluster whose client prefers `racks`, in that order.
    fn cluster_on(racks: &[usize]) -> Arc<Cluster> {
        Cluster::new_unconnected(ClientPolicy {
            rack_ids: Some(racks.to_vec()),
            ..ClientPolicy::default()
        })
    }

    /// A node of namespace `test` on `rack`.
    fn on_rack(name: &str, port: u16, rack: usize) -> Arc<Node> {
        let node = node(name, port);
        node.parse_rack(&format!("test:{rack}")).unwrap();
        node
    }

    const REPLICAS: [Replica; 5] = [
        Replica::Master,
        Replica::MasterProles,
        Replica::Sequence,
        Replica::PreferRack,
        Replica::Random,
    ];

    /// A key's partition is under 4096 and is the low 12 bits of the first
    /// two bytes of its digest, the low byte first; no other byte counts.
    #[test]
    fn a_digest_has_the_partition_of_its_first_two_bytes() {
        for word in 0..=u16::MAX {
            let mut digest = [0xa5; 20];
            digest[..2].copy_from_slice(&word.to_le_bytes());
            let id = crate::key::partition_of(&digest);
            assert_eq!(id, usize::from(word & 0x0fff));
            let mut other = [0x5a; 20];
            other[..2].copy_from_slice(&word.to_le_bytes());
            assert_eq!(crate::key::partition_of(&other), id);
        }
        let key = Key::new("test", "set", crate::Value::from(1)).unwrap();
        let partition = Partition::for_write(&key, Replica::Master);
        assert_eq!(partition.partition_id, key.partition_id());
        assert_eq!(partition.namespace, "test");
        assert!(partition.is_write && partition.sequence == 0 && partition.prev_node.is_none());
    }

    /// The replica and the linearize flag a read goes by, for every replica,
    /// every read mode, in a namespace of either kind.
    #[test]
    fn a_read_goes_by_what_its_policy_and_its_namespace_say() {
        const MODES: [ReadModeSc; 4] = [
            ReadModeSc::Session,
            ReadModeSc::Linearize,
            ReadModeSc::AllowReplica,
            ReadModeSc::AllowUnavailable,
        ];
        for replica in REPLICAS {
            for mode in MODES {
                // Not strong-consistency: the policy's replica, as it is.
                assert_eq!(read_route(false, replica, mode), (replica, false));

                let expected = match (mode, replica) {
                    (ReadModeSc::Session, _) => (Replica::Master, false),
                    (ReadModeSc::Linearize, Replica::PreferRack) => (Replica::Sequence, true),
                    (ReadModeSc::Linearize, _) => (replica, true),
                    (ReadModeSc::AllowReplica | ReadModeSc::AllowUnavailable, _) => {
                        (replica, false)
                    }
                };
                assert_eq!(read_route(true, replica, mode), expected, "{replica:?} {mode:?}");
            }
        }
    }

    /// `for_read` takes the kind of the namespace from the map: the one of
    /// the key, and no other. A namespace the map does not have is read as
    /// the policy says.
    #[test]
    fn a_read_takes_the_kind_of_its_namespace_from_the_map() {
        let cluster = cluster();
        let owner = node("a", 3000);
        let mut map = PartitionTable::default();
        map.insert("sc".to_string(), table_of(&[Some(&owner)], true));
        map.insert("ap".to_string(), table_of(&[Some(&owner)], false));
        cluster.partition_map.store(Arc::new(map));

        let route = |namespace: &str, replica, mode| {
            let key = Key::new(namespace, "set", crate::Value::from(1)).unwrap();
            let partition = Partition::for_read(&cluster, &key, replica, mode);
            assert!(!partition.is_write);
            (partition.replica, partition.linearize)
        };
        assert_eq!(
            route("sc", Replica::PreferRack, ReadModeSc::Linearize),
            (Replica::Sequence, true)
        );
        assert_eq!(
            route("sc", Replica::Sequence, ReadModeSc::Session),
            (Replica::Master, false)
        );
        assert_eq!(
            route("ap", Replica::PreferRack, ReadModeSc::Linearize),
            (Replica::PreferRack, false)
        );
        assert_eq!(
            route("none", Replica::Sequence, ReadModeSc::Linearize),
            (Replica::Sequence, false)
        );
    }

    /// A master read or write goes to the master while it is active, and to
    /// no other replica when it is not.
    #[test]
    fn the_master_is_the_first_replica_and_no_other() {
        let cluster = cluster();
        let (master, prole) = (node("a", 3000), node("b", 3001));
        let both = table_of(&[Some(&master), Some(&prole)], false);
        assert!(Arc::ptr_eq(&chosen(&mut read(Replica::Master), &cluster, &both), &master));
        assert!(Arc::ptr_eq(&chosen(&mut write(Replica::Master), &cluster, &both), &master));

        let down = closed("c", 3002);
        for rows in [[Some(&down), Some(&prole)], [None, Some(&prole)]] {
            let table = table_of(&rows, false);
            assert!(refused(&mut read(Replica::Master), &cluster, &table));
            assert!(refused(&mut write(Replica::Master), &cluster, &table));
        }
    }

    /// A write goes to the master by `Master`, `MasterProles` and `Random`,
    /// and walks the replicas by `Sequence` and `PreferRack`, with no rack
    /// asked of the client.
    #[test]
    fn a_write_goes_to_the_master_or_walks_the_replicas() {
        let cluster = cluster();
        let (master, prole) = (node("a", 3000), node("b", 3001));
        let down = closed("c", 3002);
        let up = table_of(&[Some(&master), Some(&prole)], false);
        let failed = table_of(&[Some(&down), Some(&prole)], false);

        for replica in REPLICAS {
            // Whatever the shared counters hold: a write draws none.
            for _ in 0..3 {
                assert!(Arc::ptr_eq(&chosen(&mut write(replica), &cluster, &up), &master));
            }
            let walks = matches!(replica, Replica::Sequence | Replica::PreferRack);
            let mut partition = write(replica);
            if walks {
                assert!(Arc::ptr_eq(&chosen(&mut partition, &cluster, &failed), &prole));
                assert_eq!(partition.sequence, 1);
            } else {
                assert!(refused(&mut partition, &cluster, &failed), "{replica:?}");
            }
        }
    }

    /// A sequence read starts at the replica its sequence says, takes the
    /// first active one from there, wrapping, and leaves its sequence on
    /// the one it took: the retry after it starts at the next.
    #[test]
    fn a_sequence_walks_the_replicas_from_where_it_stands() {
        let cluster = cluster();
        let nodes = [node("a", 3000), node("b", 3001), node("c", 3002)];
        let down = closed("d", 3003);

        // Which replicas are up, and for each start the replica taken.
        let cases: [([bool; 3], [Option<usize>; 3]); 5] = [
            ([true, true, true], [Some(0), Some(1), Some(2)]),
            ([false, true, true], [Some(1), Some(1), Some(2)]),
            ([true, false, false], [Some(0), Some(0), Some(0)]),
            ([false, false, true], [Some(2), Some(2), Some(2)]),
            ([false, false, false], [None, None, None]),
        ];
        for (up, expected) in cases {
            let rows: Vec<Option<&Arc<Node>>> = (0..3)
                .map(|place| Some(if up[place] { &nodes[place] } else { &down }))
                .collect();
            let table = table_of(&rows, false);
            for (start, taken) in expected.into_iter().enumerate() {
                // A sequence past the replicas stands on the same place.
                for sequence in [start, start + 3, start + 3 * 1000] {
                    let mut partition = read(Replica::Sequence);
                    partition.sequence = sequence;
                    if let Some(place) = taken {
                        let node = chosen(&mut partition, &cluster, &table);
                        assert!(Arc::ptr_eq(&node, &nodes[place]), "{up:?} from {sequence}");
                        assert_eq!(partition.sequence, place);
                    } else {
                        assert!(refused(&mut partition, &cluster, &table));
                        assert_eq!(partition.sequence % 3, start);
                    }
                }
            }
        }

        // The largest sequence there is stands on a place like any other,
        // and the walk goes on from it: here from a closed replica.
        let mut rows: Vec<Option<&Arc<Node>>> = nodes.iter().map(Some).collect();
        rows[usize::MAX % 3] = Some(&down);
        let table = table_of(&rows, false);
        let mut partition = read(Replica::Sequence);
        partition.sequence = usize::MAX;
        let node = chosen(&mut partition, &cluster, &table);
        assert!(Arc::ptr_eq(&node, &nodes[(usize::MAX % 3 + 1) % 3]));

        // A replica the map has no node for is walked past like a closed one.
        let table = table_of(&[None, Some(&nodes[1])], false);
        let mut partition = read(Replica::Sequence);
        assert!(Arc::ptr_eq(&chosen(&mut partition, &cluster, &table), &nodes[1]));

        // A retry moves on, and comes round.
        let table = table_of(&[Some(&nodes[0]), Some(&nodes[1])], false);
        let mut partition = read(Replica::Sequence);
        let mut taken = Vec::new();
        for _ in 0..4 {
            let node = chosen(&mut partition, &cluster, &table);
            taken.push(usize::from(Arc::ptr_eq(&node, &nodes[1])));
            partition.prepare_retry(false);
        }
        assert_eq!(taken, [0, 1, 0, 1]);
    }

    /// A retry moves to the next replica, except after a client timeout: a
    /// write then stays, and so does a linearized read.
    #[test]
    fn a_retry_moves_on_unless_the_client_timed_out_on_a_write_or_a_linearized_read() {
        for is_write in [false, true] {
            for linearize in [false, true] {
                for timeout in [false, true] {
                    let mut partition = read(Replica::Sequence);
                    partition.is_write = is_write;
                    partition.linearize = linearize;
                    partition.sequence = 5;
                    partition.prepare_retry(timeout);
                    let stays = timeout && (is_write || linearize);
                    assert_eq!(
                        partition.sequence,
                        if stays { 5 } else { 6 },
                        "write {is_write} linearize {linearize} timeout {timeout}"
                    );
                }
            }
        }
    }

    /// A rack-aware read goes to an active replica on the rack the client
    /// prefers most, then to any other active replica, and to the node its
    /// last try failed on only when no other is left.
    #[test]
    fn a_rack_read_prefers_its_racks_in_order_and_avoids_the_node_that_failed() {
        let cluster = cluster_on(&[2, 1]);
        let far = on_rack("a", 3000, 9);
        let near = on_rack("b", 3001, 1);
        let nearest = on_rack("c", 3002, 2);
        let rows = [Some(&far), Some(&near), Some(&nearest)];
        let all = table_of(&rows, false);

        // The most preferred rack, wherever the walk starts.
        for sequence in 0..6 {
            let mut partition = read(Replica::PreferRack);
            partition.sequence = sequence;
            let node = chosen(&mut partition, &cluster, &all);
            assert!(Arc::ptr_eq(&node, &nearest));
            assert_eq!(partition.sequence, 2);
            assert!(partition.prev_node.as_ref().is_some_and(|prev| Arc::ptr_eq(prev, &nearest)));

            // The retry leaves that node out: the next rack in order.
            partition.prepare_retry(false);
            let node = chosen(&mut partition, &cluster, &all);
            assert!(Arc::ptr_eq(&node, &near));
            assert_eq!(partition.sequence, 1);

            // And the one after leaves the second out, not the first.
            partition.prepare_retry(false);
            assert!(Arc::ptr_eq(&chosen(&mut partition, &cluster, &all), &nearest));
        }

        // A closed replica on the preferred rack is passed over.
        let gone = on_rack("d", 3003, 2);
        gone.close();
        let table = table_of(&[Some(&far), Some(&near), Some(&gone)], false);
        assert!(Arc::ptr_eq(&chosen(&mut read(Replica::PreferRack), &cluster, &table), &near));

        // No replica on a preferred rack: the first active one of the walk.
        let other = on_rack("e", 3004, 8);
        let table = table_of(&[Some(&far), Some(&other)], false);
        for (sequence, taken) in [(0, &far), (1, &other), (2, &far)] {
            let mut partition = read(Replica::PreferRack);
            partition.sequence = sequence;
            assert!(Arc::ptr_eq(&chosen(&mut partition, &cluster, &table), taken));
        }

        // The node that failed is the only one left: it is tried again.
        let table = table_of(&[Some(&nearest)], false);
        let mut partition = read(Replica::PreferRack);
        partition.prev_node = Some(Arc::clone(&nearest));
        assert!(Arc::ptr_eq(&chosen(&mut partition, &cluster, &table), &nearest));

        // The node that failed is on the preferred rack and another replica
        // is not: the other one is taken.
        let table = table_of(&[Some(&nearest), Some(&far)], false);
        let mut partition = read(Replica::PreferRack);
        partition.prev_node = Some(Arc::clone(&nearest));
        assert!(Arc::ptr_eq(&chosen(&mut partition, &cluster, &table), &far));

        // Nothing active: no node. Not the node that failed either, once it
        // is closed.
        let table = table_of(&[Some(&gone), None], false);
        assert!(refused(&mut read(Replica::PreferRack), &cluster, &table));
        let mut partition = read(Replica::PreferRack);
        partition.prev_node = Some(Arc::clone(&gone));
        assert!(refused(&mut partition, &cluster, &table));
    }

    /// A rack-aware read with no rack set on the client is refused: there
    /// is nothing to prefer. With no list and with an empty one.
    #[test]
    fn a_rack_read_needs_a_rack_set_on_the_client() {
        let owner = node("a", 3000);
        let table = table_of(&[Some(&owner)], false);
        for cluster in [cluster(), cluster_on(&[])] {
            let err = read(Replica::PreferRack).get_node_in(&cluster, &table).err().unwrap();
            assert!(matches!(err.kind(), crate::ErrorKind::InvalidArgument), "{err}");
        }
    }

    /// A partition past the last one has no node, by any replica. Its id
    /// plus a replica's row would otherwise land in the row of another
    /// replica, and a prole of some other partition be taken for its master.
    #[test]
    fn a_partition_past_the_last_has_no_node() {
        let cluster = cluster_on(&[1]);
        let (master, prole) = (on_rack("a", 3000, 1), on_rack("b", 3001, 1));
        let table = table_of(&[Some(&master), Some(&prole)], false);
        for id in [node::PARTITIONS, node::PARTITIONS + 7, 2 * node::PARTITIONS, usize::MAX] {
            for replica in [
                Replica::Master,
                Replica::MasterProles,
                Replica::Sequence,
                Replica::PreferRack,
            ] {
                let mut partition = Partition::new("test", id);
                partition.replica = replica;
                assert!(refused(&mut partition, &cluster, &table), "{replica:?} {id}");
                partition.is_write = true;
                assert!(refused(&mut partition, &cluster, &table), "{replica:?} {id}");
            }
        }
    }

    /// A table that declares more replicas than it has rows for, or fewer,
    /// gives the nodes it has and no panic.
    #[test]
    fn a_table_with_rows_missing_gives_what_it_has() {
        let cluster = cluster();
        let (master, prole) = (node("a", 3000), node("b", 3001));
        let mut short = table_of(&[Some(&master)], false);
        short.replicas = 3;
        let mut partition = read(Replica::Sequence);
        partition.sequence = 1;
        assert!(Arc::ptr_eq(&chosen(&mut partition, &cluster, &short), &master));

        let mut narrow = table_of(&[Some(&master), Some(&prole)], false);
        narrow.replicas = 1;
        for sequence in 0..3 {
            let mut partition = read(Replica::Sequence);
            partition.sequence = sequence;
            assert!(Arc::ptr_eq(&chosen(&mut partition, &cluster, &narrow), &master));
        }

        // Rows of a table that declares no replica are not its replicas.
        let mut none = table_of(&[Some(&master)], false);
        none.replicas = 0;
        for replica in [Replica::Master, Replica::MasterProles, Replica::Sequence] {
            assert!(refused(&mut read(replica), &cluster, &none), "{replica:?}");
        }

        let empty = Partitions::default();
        for replica in [Replica::Master, Replica::MasterProles, Replica::Sequence] {
            assert!(refused(&mut read(replica), &cluster, &empty));
        }
    }

    /// The choice from the cluster's own map is the choice from the table,
    /// and a namespace the map does not have is an error that says so.
    #[test]
    fn a_node_from_the_map_is_the_node_from_its_table() {
        let cluster = cluster_on(&[1]);
        let (master, prole) = (on_rack("a", 3000, 5), on_rack("b", 3001, 1));

        let err = read(Replica::Master).get_node(&cluster).err().unwrap();
        assert!(matches!(err.kind(), crate::ErrorKind::InvalidNamespace), "{err}");
        assert!(err.to_string().contains("Partition map empty"), "{err}");

        let mut map = PartitionTable::default();
        map.insert("other".to_string(), table_of(&[Some(&master), Some(&prole)], false));
        cluster.partition_map.store(Arc::new(map.clone()));
        let err = read(Replica::Sequence).get_node(&cluster).err().unwrap();
        assert!(matches!(err.kind(), crate::ErrorKind::InvalidNamespace), "{err}");
        assert!(err.to_string().contains("test"), "{err}");

        map.insert("test".to_string(), table_of(&[Some(&master), Some(&prole)], false));
        cluster.partition_map.store(Arc::new(map));
        for (replica, taken) in [
            (Replica::Master, &master),
            (Replica::Sequence, &master),
            (Replica::PreferRack, &prole),
        ] {
            assert!(Arc::ptr_eq(&read(replica).get_node(&cluster).unwrap(), taken));
            assert!(Arc::ptr_eq(&write(replica).get_node(&cluster).unwrap(), &master));
        }
        let node = read(Replica::MasterProles).get_node(&cluster).unwrap();
        assert!(Arc::ptr_eq(&node, &master) || Arc::ptr_eq(&node, &prole));
    }
}
