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

//! The tend, one step at a time.
//!
//! Each test builds a client that has no tend task, points it at fake nodes
//! on the loopback, and runs each tend itself. What a node answers is
//! changed between two tends, so every test says exactly which tend saw
//! what, and the node list, the aliases, the partition map and the nodes'
//! counters are checked after each one. No Aerospike server is needed.
//!
//! `aerospike-core/src/cluster/tend_rules.rs` proves the tend's decisions;
//! these tests check that the tend asks them the right questions and does
//! what they answer.

use std::collections::HashMap;
use std::net::SocketAddr;
use std::ops::Range;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use base64::{engine::general_purpose::STANDARD as BASE64, Engine as _};
use futures::FutureExt;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;

use aerospike::discovery::{AddressTranslator, Endpoint};
use aerospike::{Client, ClientPolicy, Host, Node};

const PARTITIONS: usize = 4096;
/// The tend's `REMOVE_AFTER_FAILURES`: the failures after which a node no
/// node vouches for is removed.
const REMOVE_AFTER_FAILURES: usize = 5;
/// The tend's `MOVE_FAILED_TENDS`: the failed tends after which a node is
/// tried at another address.
const MOVE_FAILED_TENDS: usize = 3;

// ---------------------------------------------------------------------------
// A fake node
// ---------------------------------------------------------------------------

/// A server on the loopback that answers info requests from a table.
struct Fake {
    name: String,
    addr: SocketAddr,
    table: Arc<Mutex<HashMap<String, String>>>,
    up: Arc<AtomicBool>,
    asked: Arc<Mutex<Vec<String>>>,
    /// The task that accepts connections; it ends with the fake.
    accepting: Option<tokio::task::JoinHandle<()>>,
}

impl Drop for Fake {
    fn drop(&mut self) {
        if let Some(accepting) = self.accepting.take() {
            accepting.abort();
        }
    }
}

/// The table entry that holds a node's refusal. No command is empty, so no
/// request asks for it.
const REFUSAL: &str = "";

fn bitmap(owned: Range<usize>) -> String {
    let mut bitmap = vec![0u8; PARTITIONS / 8];
    for id in owned {
        bitmap[id >> 3] |= 0x80 >> (id & 7);
    }
    BASE64.encode(&bitmap)
}

impl Fake {
    /// A node that lists no peer and owns every partition of `test`.
    async fn start(name: &str) -> Fake {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let mut table = HashMap::new();
        for (command, value) in [
            ("node", name.to_string()),
            ("build", "8.1.0.0".to_string()),
            ("cluster-name", "null".to_string()),
            ("partition-generation", "1".to_string()),
            ("peers-generation", "5".to_string()),
            ("rebalance-generation", "0".to_string()),
            ("peers-clear-std", "5,3000,[]".to_string()),
            ("service-clear-std", format!("127.0.0.1:{}", addr.port())),
            ("replicas", format!("test:0,1,{}", bitmap(0..PARTITIONS))),
        ] {
            table.insert(command.to_string(), value);
        }
        let mut fake = Fake {
            accepting: None,
            name: name.to_string(),
            addr,
            table: Arc::new(Mutex::new(table)),
            up: Arc::new(AtomicBool::new(true)),
            asked: Arc::new(Mutex::new(Vec::new())),
        };
        let (table, up, asked) = (fake.table.clone(), fake.up.clone(), fake.asked.clone());
        fake.accepting = Some(tokio::spawn(async move {
            loop {
                let Ok((mut sock, _)) = listener.accept().await else {
                    break;
                };
                let (table, up, asked) = (table.clone(), up.clone(), asked.clone());
                tokio::spawn(async move {
                    loop {
                        let mut header = [0u8; 8];
                        if sock.read_exact(&mut header).await.is_err() {
                            return;
                        }
                        let mut len8 = [0u8; 8];
                        len8[2..8].copy_from_slice(&header[2..8]);
                        let mut payload = vec![0u8; u64::from_be_bytes(len8) as usize];
                        if sock.read_exact(&mut payload).await.is_err() {
                            return;
                        }
                        // A node that is down closes the connection on the
                        // request, so the client fails at once.
                        if !up.load(Ordering::SeqCst) {
                            return;
                        }
                        let text = String::from_utf8_lossy(&payload).into_owned();
                        let mut body = String::new();
                        for command in text.lines().filter(|l| !l.is_empty()) {
                            asked.lock().unwrap().push(command.to_string());
                            if let Some(value) = table.lock().unwrap().get(command) {
                                body.push_str(command);
                                body.push('\t');
                                body.push_str(value);
                                body.push('\n');
                            }
                        }
                        // A node that refuses the client answers the whole
                        // request with one line, whatever was asked.
                        if let Some(refusal) = table.lock().unwrap().get(REFUSAL) {
                            body = format!("{refusal}\n");
                        }
                        let mut out = vec![2, 1];
                        out.extend_from_slice(&(body.len() as u64).to_be_bytes()[2..8]);
                        out.extend_from_slice(body.as_bytes());
                        if sock.write_all(&out).await.is_err() {
                            return;
                        }
                    }
                });
            }
        }));
        fake
    }

    fn host(&self) -> Host {
        Host::new("127.0.0.1", self.addr.port())
    }

    fn set(&self, command: &str, value: &str) -> &Self {
        self.table
            .lock()
            .unwrap()
            .insert(command.to_string(), value.to_string());
        self
    }

    fn unset(&self, command: &str) -> Option<String> {
        self.table.lock().unwrap().remove(command)
    }

    /// Lists `peers` under a peers generation.
    fn lists(&self, generation: u32, peers: &[&Fake]) -> &Self {
        let list: Vec<String> = peers
            .iter()
            .map(|p| format!("[{},,[127.0.0.1:{}]]", p.name, p.addr.port()))
            .collect();
        self.set("peers-clear-std", &format!("{generation},3000,[{}]", list.join(",")));
        self.set("peers-generation", &generation.to_string())
    }

    /// Owns `owned` and nothing else, under a partition generation.
    fn owns(&self, generation: u32, owned: Range<usize>) -> &Self {
        self.set("replicas", &format!("test:0,1,{}", bitmap(owned)));
        self.set("partition-generation", &generation.to_string())
    }

    fn down(&self) {
        self.up.store(false, Ordering::SeqCst);
    }

    fn up(&self) {
        self.up.store(true, Ordering::SeqCst);
    }

    /// The node answers every request with `line` and nothing else, as a
    /// server with security on answers a client that has not logged in.
    fn refuses(&self, line: &str) -> &Self {
        self.set(REFUSAL, line)
    }

    fn accepts(&self) {
        self.unset(REFUSAL);
    }

    /// How many times `command` was asked since the last [`forget`](Self::forget).
    fn asked(&self, command: &str) -> usize {
        self.asked.lock().unwrap().iter().filter(|c| *c == command).count()
    }

    fn asked_anything(&self) -> usize {
        self.asked.lock().unwrap().len()
    }

    fn forget(&self) {
        self.asked.lock().unwrap().clear();
    }
}

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------

fn policy() -> ClientPolicy {
    ClientPolicy {
        fail_if_not_connected: false,
        timeout: 1000,
        tend_interval: 250,
        ..ClientPolicy::default()
    }
}

/// A client with `seeds` and no tend task: nothing tends but the test.
fn cluster_with(policy: &ClientPolicy, seeds: &[&Fake]) -> Client {
    let hosts: Vec<Host> = seeds.iter().map(|s| s.host()).collect();
    Client::new_untended(policy, &hosts).expect("the policy validates")
}

fn cluster(seeds: &[&Fake]) -> Client {
    cluster_with(&policy(), seeds)
}

fn names(cluster: &Client) -> Vec<String> {
    let mut names: Vec<String> = cluster.nodes().iter().map(|n| n.name().to_string()).collect();
    names.sort();
    names
}

fn node_of(cluster: &Client, fake: &Fake) -> Arc<Node> {
    cluster.get_node(&fake.name).expect("the node is in the list")
}

/// The master of every partition of `test`; empty when it is not mapped.
fn masters(cluster: &Client) -> Vec<Option<Arc<Node>>> {
    cluster.partition_masters("test").unwrap_or_default()
}

fn owner(cluster: &Client, slot: usize) -> Arc<Node> {
    masters(cluster)[slot].clone().expect("the slot has an owner")
}

/// Partitions of `test` with no master.
fn unowned(cluster: &Client) -> usize {
    masters(cluster).iter().filter(|owner| owner.is_none()).count()
}

fn same_owners(a: &[Option<Arc<Node>>], b: &[Option<Arc<Node>>]) -> bool {
    a.len() == b.len()
        && a.iter().zip(b).all(|pair| match pair {
            (Some(a), Some(b)) => Arc::ptr_eq(a, b),
            (None, None) => true,
            _ => false,
        })
}

/// What holds after every tend, whatever the nodes answered: no two nodes
/// of one name, every alias names a node of the list and every node is
/// reached by its aliases, and the map names no node outside the list.
fn check(cluster: &Client) {
    let nodes = cluster.nodes();
    let listed = |node: &Arc<Node>| nodes.iter().any(|n| Arc::ptr_eq(n, node));
    let mut seen = names(cluster);
    let all = seen.clone();
    seen.dedup();
    assert_eq!(seen, all, "two nodes share a name");

    let aliases = cluster.aliases();
    for (host, node) in &aliases {
        assert!(listed(node), "alias {host} names {node}, which is not in the node list");
    }
    for node in &nodes {
        for alias in node.aliases() {
            assert!(
                aliases.get(&alias).is_some_and(|n| Arc::ptr_eq(n, node)),
                "node {node} is not reached by its alias {alias}"
            );
        }
    }
    for (slot, owner) in masters(cluster).iter().enumerate() {
        if let Some(owner) = owner {
            assert!(listed(owner), "slot {slot} is owned by {owner}, which is not in the node list");
        }
    }
}

/// One tend, then the checks every tend must leave true.
async fn tend(cluster: &Client) {
    cluster.tend_once().await.expect("the tend returns");
    check(cluster);
}

/// Long enough for a background attempt at a peer to be due again.
async fn next_interval() {
    tokio::time::sleep(Duration::from_millis(260)).await;
}

// ---------------------------------------------------------------------------
// Convergence
// ---------------------------------------------------------------------------

/// Three nodes that list each other and own a third of the partitions each:
/// one tend from a single seed finds them all, reads every map, and leaves
/// a view that needs no second tend.
#[aerospike_macro::test]
async fn a_healthy_cluster_is_whole_after_one_tend() {
    let (a, b, c) = (Fake::start("A").await, Fake::start("B").await, Fake::start("C").await);
    a.lists(5, &[&b, &c]).owns(1, 0..1400);
    b.lists(5, &[&a, &c]).owns(1, 1400..2800);
    c.lists(5, &[&a, &b]).owns(1, 2800..4096);
    let cluster = cluster(&[&a]);

    tend(&cluster).await;

    assert_eq!(names(&cluster), ["A", "B", "C"]);
    assert!(cluster.partition_map_ready());
    assert!(cluster.partition_map_complete());
    for (fake, slot) in [(&a, 0), (&b, 1400), (&c, 4095)] {
        assert!(Arc::ptr_eq(&owner(&cluster, slot), &node_of(&cluster, fake)), "slot {slot}");
    }

    // The second tend reads the lists of the nodes the seed brought in,
    // which were not asked for theirs yet. After it nothing has changed on
    // the servers: a tend asks for no list and no map, and changes nothing.
    tend(&cluster).await;
    assert_eq!(names(&cluster), ["A", "B", "C"]);
    for fake in [&a, &b, &c] {
        fake.forget();
    }
    let before = masters(&cluster);
    tend(&cluster).await;
    assert!(same_owners(&before, &masters(&cluster)));
    for fake in [&a, &b, &c] {
        assert_eq!(fake.asked("peers-clear-std"), 0, "{}", fake.name);
        assert_eq!(fake.asked("replicas"), 0, "{}", fake.name);
    }
}

/// A node reached only through a peer of a peer joins in the tend that
/// finds the first of them, and has its map read in that tend.
#[aerospike_macro::test]
async fn a_peer_of_a_peer_joins_in_the_same_tend() {
    let (a, b, c) = (Fake::start("A").await, Fake::start("B").await, Fake::start("C").await);
    a.owns(1, 0..1400);
    b.lists(5, &[&a, &c]).owns(1, 1400..2800);
    c.lists(5, &[&a, &b]).owns(1, 2800..4096);
    let cluster = cluster(&[&a]);
    tend(&cluster).await;
    assert_eq!(names(&cluster), ["A"]);

    // A learns of B only. B lists C.
    a.lists(6, &[&b]);
    tend(&cluster).await;

    assert_eq!(names(&cluster), ["A", "B", "C"]);
    assert!(cluster.partition_map_complete(), "the maps of B and C were read as they joined");
}

/// Construction returns for clusters that never become whole: no node at
/// all, a node whose map cannot be read, and a node listing a peer that
/// never answers.
#[aerospike_macro::test]
async fn construction_ends_for_a_cluster_that_never_becomes_whole() {
    async fn construct(seed: &Fake, what: &str) -> Client {
        tokio::time::timeout(Duration::from_secs(20), Client::new(&policy(), &vec![seed.host()]))
            .await
            .unwrap_or_else(|_| panic!("construction does not end with {what}"))
            .expect("fail_if_not_connected is off")
    }

    let nobody = Fake::start("A").await;
    nobody.down();
    let client = construct(&nobody, "no node").await;
    assert!(client.nodes().is_empty());
    client.close().await.unwrap();

    let no_map = Fake::start("A").await;
    no_map.set("replicas", "test:0,1,AAAA");
    let client = construct(&no_map, "no map").await;
    assert_eq!(names(&client), ["A"]);
    assert!(masters(&client).is_empty());
    client.close().await.unwrap();

    let (a, ghost) = (Fake::start("A").await, Fake::start("G").await);
    ghost.down();
    a.lists(5, &[&ghost]).owns(1, 0..2048);
    let client = construct(&a, "a peer that never answers").await;
    assert_eq!(names(&client), ["A"]);
    assert!(!client.partition_map_complete());
    check(&client);
    client.close().await.unwrap();
}

// ---------------------------------------------------------------------------
// The node list
// ---------------------------------------------------------------------------

/// Two nodes that answer and list each other stay, and stay the same two
/// nodes, on tends that weigh removal and on tends that do not. A node is
/// counted once for each node that lists it in the tend, starting from
/// zero every tend.
#[aerospike_macro::test]
async fn nodes_that_answer_and_list_each_other_are_never_removed() {
    let (a, b) = (Fake::start("A").await, Fake::start("B").await);
    a.lists(5, &[&b]).owns(1, 0..2048);
    b.lists(5, &[&a]).owns(1, 2048..4096);
    let cluster = cluster(&[&a]);
    tend(&cluster).await;
    let (node_a, node_b) = (node_of(&cluster, &a), node_of(&cluster, &b));

    for generation in 6..14 {
        // A new peers generation makes the tend read the lists and weigh
        // every node for removal.
        a.lists(generation, &[&b]);
        b.lists(generation, &[&a]);
        tend(&cluster).await;
        assert!(Arc::ptr_eq(&node_a, &node_of(&cluster, &a)));
        assert!(Arc::ptr_eq(&node_b, &node_of(&cluster, &b)));
        assert_eq!(cluster.nodes().len(), 2);
        assert_eq!(node_a.reference_count(), 1, "generation {generation}");
        assert_eq!(node_b.reference_count(), 1, "generation {generation}");
        assert_eq!(node_a.peers_generation(), generation as isize);
    }

    // No list is read: nobody is counted, and nobody is removed for it.
    tend(&cluster).await;
    assert_eq!(node_a.reference_count(), 0);
    assert_eq!(node_b.reference_count(), 0);
    assert_eq!(names(&cluster), ["A", "B"]);
    assert!(cluster.partition_map_complete());
}

/// A peer that is listed but is no node is counted for nobody.
#[aerospike_macro::test]
async fn a_listed_peer_that_is_no_node_is_not_counted() {
    let (a, b, ghost) = (Fake::start("A").await, Fake::start("B").await, Fake::start("G").await);
    ghost.down();
    a.lists(5, &[&b, &ghost]).owns(1, 0..2048);
    b.lists(5, &[&a, &ghost]).owns(1, 2048..4096);
    let cluster = cluster(&[&a]);
    tend(&cluster).await;
    let (node_a, node_b) = (node_of(&cluster, &a), node_of(&cluster, &b));

    // The ghost keeps both generations pending, so every tend reads both
    // lists again.
    for _ in 0..4 {
        tend(&cluster).await;
        assert_eq!(names(&cluster), ["A", "B"]);
        assert_eq!(node_a.reference_count(), 1);
        assert_eq!(node_b.reference_count(), 1);
    }
}

/// A node a tend adds is in the list when that tend ends and on the tends
/// after, before it has answered a refresh of its own, listed anyone or
/// claimed a partition.
#[aerospike_macro::test]
async fn a_node_added_by_a_tend_is_not_removed_by_it() {
    let (a, b) = (Fake::start("A").await, Fake::start("B").await);
    b.owns(1, 0..0);
    let cluster = cluster(&[&a]);
    tend(&cluster).await;
    assert_eq!(names(&cluster), ["A"]);

    a.lists(6, &[&b]);
    tend(&cluster).await;
    assert_eq!(names(&cluster), ["A", "B"]);
    let node_b = node_of(&cluster, &b);

    for generation in 7..10 {
        a.lists(generation, &[&b]);
        tend(&cluster).await;
        assert!(Arc::ptr_eq(&node_b, &node_of(&cluster, &b)), "generation {generation}");
    }
}

/// The only node stays while it answers. Once it has failed
/// `REMOVE_AFTER_FAILURES` tends it is removed with its aliases and its
/// partitions, and the next tend seeds again.
#[aerospike_macro::test]
async fn the_last_node_stays_while_it_answers_and_the_empty_list_is_seeded_again() {
    let a = Fake::start("A").await;
    let cluster = cluster(&[&a]);
    tend(&cluster).await;
    let first = node_of(&cluster, &a);

    for generation in 6..10 {
        a.lists(generation, &[]);
        tend(&cluster).await;
        assert!(Arc::ptr_eq(&first, &node_of(&cluster, &a)));
    }

    a.down();
    for failed in 1..REMOVE_AFTER_FAILURES {
        tend(&cluster).await;
        assert_eq!(names(&cluster), ["A"], "after {failed} failed tend(s)");
        assert_eq!(first.failures(), failed);
        assert!(cluster.partition_map_complete(), "a failing node keeps its partitions");
    }
    tend(&cluster).await;
    assert!(cluster.nodes().is_empty());
    assert!(cluster.aliases().is_empty());
    assert_eq!(unowned(&cluster), PARTITIONS);
    assert!(!first.is_active());

    // Still down: the tend seeds and finds nobody.
    tend(&cluster).await;
    assert!(cluster.nodes().is_empty());

    a.up();
    tend(&cluster).await;
    assert_eq!(names(&cluster), ["A"]);
    assert!(!Arc::ptr_eq(&first, &node_of(&cluster, &a)));
    assert!(cluster.partition_map_complete());
}

/// A failing node stays for as long as an answering node lists it. Once no
/// node lists it, it is removed: its partitions have no owner until the
/// node that took them over says so.
#[aerospike_macro::test]
async fn a_failing_node_goes_when_no_node_lists_it_and_its_partitions_wait_for_a_claim() {
    let (a, b) = (Fake::start("A").await, Fake::start("B").await);
    a.lists(5, &[&b]).owns(1, 0..2048);
    b.lists(5, &[&a]).owns(1, 2048..4096);
    let cluster = cluster(&[&a]);
    tend(&cluster).await;
    let (node_a, node_b) = (node_of(&cluster, &a), node_of(&cluster, &b));

    b.down();
    for _ in 0..REMOVE_AFTER_FAILURES + 2 {
        tend(&cluster).await;
        assert_eq!(names(&cluster), ["A", "B"], "A still lists B");
        assert!(cluster.partition_map_complete());
    }

    a.lists(6, &[]);
    tend(&cluster).await;
    assert_eq!(names(&cluster), ["A"]);
    assert!(!node_b.is_active());
    assert_eq!(unowned(&cluster), 2048);
    assert!(!cluster.partition_map_complete());
    drop(node_b);

    a.owns(2, 0..4096);
    tend(&cluster).await;
    assert!(cluster.partition_map_complete());
    assert!(Arc::ptr_eq(&node_a, &node_of(&cluster, &a)));
}

/// A node that answers and that no node lists stays for as long as it owns
/// a partition, and goes once it owns none: a node taken out of the cluster
/// in good order.
#[aerospike_macro::test]
async fn an_unlisted_node_that_answers_stays_while_it_owns_a_partition() {
    let (a, b, c) = (Fake::start("A").await, Fake::start("B").await, Fake::start("C").await);
    a.lists(5, &[&b, &c]).owns(1, 0..1400);
    b.lists(5, &[&a, &c]).owns(1, 1400..2800);
    c.lists(5, &[&a, &b]).owns(1, 2800..4096);
    let cluster = cluster(&[&a]);
    tend(&cluster).await;
    tend(&cluster).await;
    let node_a = node_of(&cluster, &a);

    // B and C drop A from their lists. A still holds its partitions.
    for generation in 6..9 {
        b.lists(generation, &[&c]);
        c.lists(generation, &[&b]);
        tend(&cluster).await;
        assert_eq!(names(&cluster), ["A", "B", "C"], "generation {generation}");
        assert_eq!(node_a.reference_count(), 0);
    }

    // The partitions migrate to B. The tend that reads the two maps leaves
    // A with none, and the next one that weighs removal lets it go.
    a.owns(2, 0..0);
    b.owns(2, 0..2800);
    tend(&cluster).await;
    assert_eq!(names(&cluster), ["A", "B", "C"], "no list was read");
    b.lists(9, &[&c]);
    tend(&cluster).await;
    assert_eq!(names(&cluster), ["B", "C"]);
    assert!(!node_a.is_active());
    assert!(cluster.partition_map_complete());
}

/// A node that answers under another name is not that node any more: it is
/// made inactive and leaves the list in that tend.
#[aerospike_macro::test]
async fn a_node_that_answers_under_another_name_is_removed() {
    let (a, b) = (Fake::start("A").await, Fake::start("B").await);
    a.lists(5, &[&b]).owns(1, 0..2048);
    b.lists(5, &[&a]).owns(1, 2048..4096);
    let cluster = cluster(&[&a]);
    tend(&cluster).await;
    let node_b = node_of(&cluster, &b);

    b.set("node", "Z");
    a.lists(6, &[]);
    tend(&cluster).await;

    assert!(!node_b.is_active());
    assert!(!cluster.nodes().iter().any(|n| Arc::ptr_eq(n, &node_b)));
    assert_eq!(unowned(&cluster), 2048);
}

// ---------------------------------------------------------------------------
// seed_only_cluster
// ---------------------------------------------------------------------------

/// A seed-only cluster holds its seeds and nothing else: a peer a seed
/// lists is never asked for and never added, a seed that is down is tried
/// again on every tend, and a seed that fails is never removed.
#[aerospike_macro::test]
async fn a_seed_only_cluster_keeps_to_its_seeds() {
    let (a, s, peer) = (Fake::start("A").await, Fake::start("S").await, Fake::start("P").await);
    a.lists(5, &[&peer]);
    s.down();
    let policy = ClientPolicy {
        seed_only_cluster: true,
        ..policy()
    };
    let cluster = cluster_with(&policy, &[&a, &s]);

    tend(&cluster).await;
    assert_eq!(names(&cluster), ["A"]);
    let node_a = node_of(&cluster, &a);
    for generation in 6..9 {
        a.lists(generation, &[&peer]);
        tend(&cluster).await;
        assert_eq!(names(&cluster), ["A"]);
        assert!(Arc::ptr_eq(&node_a, &node_of(&cluster, &a)), "the seed that answers is kept");
    }
    assert_eq!(a.asked("peers-clear-std"), 0);
    assert_eq!(peer.asked_anything(), 0);

    s.up();
    tend(&cluster).await;
    assert_eq!(names(&cluster), ["A", "S"]);

    a.down();
    for _ in 0..REMOVE_AFTER_FAILURES + 2 {
        tend(&cluster).await;
        assert_eq!(names(&cluster), ["A", "S"], "a failing seed is not removed");
    }
    assert!(Arc::ptr_eq(&node_a, &node_of(&cluster, &a)));
    assert!(node_a.failures() > REMOVE_AFTER_FAILURES);
}

/// A seed address that starts answering as another node, a server replaced
/// behind it: the old node is no node any more, and the node that answers
/// there now takes the seed's place.
#[aerospike_macro::test]
async fn a_seed_only_cluster_takes_the_node_that_replaced_a_seed() {
    let (a, s) = (Fake::start("A").await, Fake::start("S").await);
    let policy = ClientPolicy {
        seed_only_cluster: true,
        ..policy()
    };
    let cluster = cluster_with(&policy, &[&a, &s]);
    tend(&cluster).await;
    assert_eq!(names(&cluster), ["A", "S"]);
    let old = node_of(&cluster, &a);

    a.set("node", "Z");
    for _ in 0..3 {
        tend(&cluster).await;
    }
    assert!(!old.is_active());
    assert_eq!(names(&cluster), ["S", "Z"]);
    assert!(cluster.nodes().iter().all(|n| n.is_active()));
}

/// A seed-only cluster short of a seed seeds again on every tend. It does
/// so for the seed it is short of: a seed whose node is in the list and
/// active is not validated again.
#[aerospike_macro::test]
async fn a_seed_only_cluster_does_not_validate_a_seed_it_holds() {
    let (a, s) = (Fake::start("A").await, Fake::start("S").await);
    s.down();
    let policy = ClientPolicy {
        seed_only_cluster: true,
        ..policy()
    };
    let cluster = cluster_with(&policy, &[&a, &s]);
    tend(&cluster).await;
    assert_eq!(names(&cluster), ["A"]);

    a.forget();
    for _ in 0..3 {
        tend(&cluster).await;
        assert_eq!(names(&cluster), ["A"]);
    }
    assert_eq!(a.asked("build"), 0, "the seed that is a node was validated again");

    // The seed it is short of is still tried, and joins when it answers.
    let node_a = node_of(&cluster, &a);
    s.up();
    tend(&cluster).await;
    assert_eq!(names(&cluster), ["A", "S"]);
    assert!(Arc::ptr_eq(&node_a, &node_of(&cluster, &a)));
    assert_eq!(a.asked("build"), 0);
}

/// A translator that records the view changes it is told of.
struct Views(Mutex<Vec<u32>>);

impl AddressTranslator for Views {
    fn translate(&self, advertised: &Endpoint) -> Option<Host> {
        Some(advertised.to_host())
    }

    fn on_cluster_view_changed(&self, view_change: u32) {
        self.0.lock().unwrap().push(view_change);
    }
}

/// A node that a seeding pass adds after construction is a change of the
/// view, and the translator is told once: a seed of a seed-only cluster
/// that comes up late.
#[aerospike_macro::test]
async fn a_seed_that_joins_late_is_a_view_change() {
    let (a, s) = (Fake::start("A").await, Fake::start("S").await);
    s.down();
    let views = Arc::new(Views(Mutex::new(Vec::new())));
    let policy = ClientPolicy {
        seed_only_cluster: true,
        address_translator: Some(views.clone()),
        ..policy()
    };
    let client = Client::new(&policy, &vec![a.host(), s.host()]).await.unwrap();
    assert_eq!(names(&client), ["A"]);
    assert!(views.0.lock().unwrap().is_empty(), "the first view is no change");

    s.up();
    wait_for("S to join", || names(&client) == ["A", "S"]).await;
    wait_for("the view change", || !views.0.lock().unwrap().is_empty()).await;
    tokio::time::sleep(Duration::from_millis(600)).await;
    assert_eq!(*views.0.lock().unwrap(), [1]);
    client.close().await.unwrap();
}

/// The same for a cluster that lost every node and is seeded again: the
/// nodes going is one change, the nodes coming back another.
#[aerospike_macro::test]
async fn a_cluster_seeded_again_is_a_view_change() {
    let a = Fake::start("A").await;
    let views = Arc::new(Views(Mutex::new(Vec::new())));
    let policy = ClientPolicy {
        address_translator: Some(views.clone()),
        ..policy()
    };
    let client = Client::new(&policy, &vec![a.host()]).await.unwrap();
    assert_eq!(names(&client), ["A"]);

    a.down();
    wait_for("A to go", || names(&client).is_empty()).await;
    wait_for("the first change", || !views.0.lock().unwrap().is_empty()).await;
    a.up();
    wait_for("A to come back", || names(&client) == ["A"]).await;
    wait_for("the second change", || views.0.lock().unwrap().len() >= 2).await;
    tokio::time::sleep(Duration::from_millis(600)).await;
    assert_eq!(*views.0.lock().unwrap(), [1, 2]);
    client.close().await.unwrap();
}

/// A peer that failed is validated again off the tend, and what that finds
/// is used on a later tend. Not when the peer is listed at another address
/// by then: the node found at the old address is not taken.
#[aerospike_macro::test]
async fn a_peer_found_at_an_address_it_is_no_longer_listed_at_is_not_taken() {
    let (a, old, new) = (Fake::start("A").await, Fake::start("B").await, Fake::start("B").await);
    old.down();
    new.down();
    a.lists(5, &[&old]);
    let cluster = cluster(&[&a]);
    // The seeding tend tries B itself; the tend after it is the one that
    // fails at B and hands it to the background.
    tend(&cluster).await;
    tend(&cluster).await;
    assert_eq!(names(&cluster), ["A"]);

    // The old address answers again: the next tend starts an attempt in
    // the background, and the attempt finds the node.
    old.up();
    old.forget();
    next_interval().await;
    tend(&cluster).await;
    assert_eq!(names(&cluster), ["A"], "the attempt runs off the tend");
    wait_for("the old address to be validated", || old.asked("node") > 0).await;
    tokio::time::sleep(Duration::from_millis(100)).await;

    // B is listed at another address now, one that does not answer.
    a.lists(6, &[&new]);
    tend(&cluster).await;
    assert_eq!(names(&cluster), ["A"], "B was taken at an address no node lists");

    // It joins where it is listed, once that address answers.
    new.up();
    let mut joined = false;
    for _ in 0..20 {
        next_interval().await;
        tend(&cluster).await;
        if names(&cluster) == ["A", "B"] {
            joined = true;
            break;
        }
    }
    assert!(joined, "B never joined at its new address");
    assert_eq!(node_of(&cluster, &new).host(), new.host());
}

// ---------------------------------------------------------------------------
// Generations and failures
// ---------------------------------------------------------------------------

/// A peers generation is taken only in a tend in which every peer of the
/// list is a node. Until then the list is read again on every tend.
#[aerospike_macro::test]
async fn a_peers_generation_is_taken_only_when_every_listed_peer_is_a_node() {
    let (a, b) = (Fake::start("A").await, Fake::start("B").await);
    b.lists(5, &[&a]).owns(1, 0..0);
    b.down();
    a.lists(7, &[&b]);
    let cluster = cluster(&[&a]);

    for _ in 0..4 {
        a.forget();
        tend(&cluster).await;
        assert_eq!(names(&cluster), ["A"]);
        assert_ne!(node_of(&cluster, &a).peers_generation(), 7);
        assert_eq!(a.asked("peers-clear-std"), 1, "the list is read again");
        next_interval().await;
    }

    b.up();
    let mut joined = false;
    for _ in 0..20 {
        tend(&cluster).await;
        joined = names(&cluster) == ["A", "B"];
        assert!(
            joined || node_of(&cluster, &a).peers_generation() != 7,
            "the generation was taken before B joined"
        );
        if joined {
            break;
        }
        next_interval().await;
    }
    assert!(joined, "B answers and never joined");

    // Every peer is a node: the generation is taken and the list is left alone.
    tend(&cluster).await;
    assert_eq!(node_of(&cluster, &a).peers_generation(), 7);
    a.forget();
    tend(&cluster).await;
    assert_eq!(a.asked("peers-clear-std"), 0);
}

/// Each way a refresh can fail counts one failure and one failed tend,
/// forgets the node's generations, and has the peers and the map read
/// again by the tend in which the node answers. That tend clears both
/// counts.
#[aerospike_macro::test]
async fn a_failed_refresh_forgets_the_generations_and_the_next_good_one_reads_all_again() {
    let a = Fake::start("A").await;
    let cluster = cluster(&[&a]);
    tend(&cluster).await;
    let node = node_of(&cluster, &a);

    type Damage = (&'static str, fn(&Fake) -> Option<String>, fn(&Fake, Option<String>));
    let restore: fn(&Fake, Option<String>) = |fake, saved| {
        let (command, value) = saved.unwrap().split_once('\t').map(|(c, v)| (c.to_string(), v.to_string())).unwrap();
        fake.set(&command, &value);
    };
    let spoil = |command: &'static str| -> fn(&Fake) -> Option<String> {
        match command {
            "node" => |fake| fake.unset("node").map(|v| format!("node\t{v}")),
            "peers-generation" => |fake| {
                let saved = fake.unset("peers-generation").map(|v| format!("peers-generation\t{v}"));
                fake.set("peers-generation", "x");
                saved
            },
            "partition-generation" => |fake| {
                let saved = fake
                    .unset("partition-generation")
                    .map(|v| format!("partition-generation\t{v}"));
                fake.set("partition-generation", "x");
                saved
            },
            _ => unreachable!(),
        }
    };
    let damages: [Damage; 4] = [
        ("no node name", spoil("node"), restore),
        ("a peers generation that is no number", spoil("peers-generation"), restore),
        ("a partition generation that is no number", spoil("partition-generation"), restore),
        (
            "no answer",
            |fake| {
                fake.down();
                None
            },
            |fake, _| fake.up(),
        ),
    ];

    for (what, damage, heal) in damages {
        tend(&cluster).await;
        assert_eq!(node.peers_generation(), 5, "{what}: the node starts whole");
        assert_eq!(node.partition_generation(), 1, "{what}");

        let saved = damage(&a);
        for failed in 1..MOVE_FAILED_TENDS {
            tend(&cluster).await;
            assert_eq!(node.failures(), failed, "{what}");
            assert_eq!(node.failed_tends(), failed, "{what}");
            assert_eq!(node.peers_generation(), -1, "{what}");
            assert_eq!(node.partition_generation(), -1, "{what}");
            assert_eq!(names(&cluster), ["A"], "{what}");
        }

        heal(&a, saved);
        a.forget();
        tend(&cluster).await;
        assert_eq!(node.failures(), 0, "{what}");
        assert_eq!(node.failed_tends(), 0, "{what}: the count starts over");
        assert_eq!(a.asked("peers-clear-std"), 1, "{what}: the peers are read again");
        assert_eq!(a.asked("replicas"), 1, "{what}: the map is read again");
        assert_eq!(node.partition_generation(), 1, "{what}");
        assert!(cluster.partition_map_complete(), "{what}");
    }
}

/// A map that cannot be read leaves the published map alone and takes no
/// generation, so the map is asked for again until it reads.
#[aerospike_macro::test]
async fn a_map_that_cannot_be_read_is_asked_for_again() {
    let (a, b) = (Fake::start("A").await, Fake::start("B").await);
    a.lists(5, &[&b]).owns(1, 0..2048);
    b.lists(5, &[&a]).owns(1, 2048..4096);
    let cluster = cluster(&[&a]);
    tend(&cluster).await;
    let (node_a, node_b) = (node_of(&cluster, &a), node_of(&cluster, &b));

    // B gives up half of its partitions to A in the same tend in which A's
    // reply is damaged: B's claim lands, A's does not.
    a.set("replicas", "test:0,1,AAAA").set("partition-generation", "2");
    b.owns(2, 3000..4096);
    for _ in 0..3 {
        a.forget();
        tend(&cluster).await;
        assert_eq!(a.asked("replicas"), 1);
        assert_eq!(node_a.partition_generation(), 1, "no generation without its map");
        assert_eq!(node_b.partition_generation(), 2);
        assert!(Arc::ptr_eq(&owner(&cluster, 0), &node_a));
        assert!(Arc::ptr_eq(&owner(&cluster, 2500), &node_b), "a slot waits for its claim");
        assert!(Arc::ptr_eq(&owner(&cluster, 4000), &node_b));
    }

    a.owns(2, 0..3000);
    tend(&cluster).await;
    assert_eq!(node_a.partition_generation(), 2);
    assert!(Arc::ptr_eq(&owner(&cluster, 2500), &node_a));
}

// ---------------------------------------------------------------------------
// A tend that does not finish, and a tend after close
// ---------------------------------------------------------------------------

/// A translator that makes the tend panic while its flag is up. A panic in
/// `translate` is caught where it is called and costs one address, so this
/// one misses instead, and panics when the tend asks its name to warn of
/// the miss: a call the client does not guard.
struct Panicking(AtomicBool);

impl AddressTranslator for Panicking {
    fn translate(&self, advertised: &Endpoint) -> Option<Host> {
        (!self.0.load(Ordering::SeqCst)).then(|| advertised.to_host())
    }
    fn name(&self) -> String {
        assert!(!self.0.load(Ordering::SeqCst), "the translator panics");
        "panicking".to_string()
    }
}

/// A tend that panics part-way publishes nothing: the node list, the
/// aliases and the map are the ones the tend before left. The tend after
/// runs as if it had not happened.
#[aerospike_macro::test]
async fn a_tend_that_panics_publishes_nothing_and_the_next_one_runs() {
    let (a, b) = (Fake::start("A").await, Fake::start("B").await);
    a.owns(1, 0..2048);
    b.lists(5, &[&a]).owns(1, 2048..4096);
    let translator = Arc::new(Panicking(AtomicBool::new(false)));
    let policy = ClientPolicy {
        address_translator: Some(translator.clone()),
        ..policy()
    };
    let cluster = cluster_with(&policy, &[&a]);
    tend(&cluster).await;
    let node_a = node_of(&cluster, &a);
    let map = masters(&cluster);

    // A lists B, and gives away half of what it owns: the tend reads the
    // list first and panics on the translator's name.
    a.lists(6, &[&b]).owns(2, 0..1000);
    translator.0.store(true, Ordering::SeqCst);
    let outcome = std::panic::AssertUnwindSafe(cluster.tend_once()).catch_unwind().await;
    assert!(outcome.is_err(), "the tend panicked");
    check(&cluster);
    assert_eq!(names(&cluster), ["A"]);
    assert!(Arc::ptr_eq(&node_a, &node_of(&cluster, &a)));
    assert!(same_owners(&map, &masters(&cluster)));
    assert_ne!(node_a.peers_generation(), 6);
    assert_ne!(node_a.partition_generation(), 2);

    translator.0.store(false, Ordering::SeqCst);
    tend(&cluster).await;
    assert_eq!(names(&cluster), ["A", "B"]);
    assert_eq!(node_a.partition_generation(), 2);
    assert!(Arc::ptr_eq(&owner(&cluster, 3000), &node_of(&cluster, &b)));
}

/// A tend that is dropped part-way, while it waits for a seed that accepts
/// the connection and never answers, leaves nothing held: the next tend
/// runs, and takes the node that answers.
#[aerospike_macro::test]
async fn a_tend_that_is_dropped_leaves_the_next_one_free() {
    let silent = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let a = Fake::start("A").await;
    let hosts = vec![Host::new("127.0.0.1", silent.local_addr().unwrap().port()), a.host()];
    let cluster = Client::new_untended(&policy(), &hosts).unwrap();
    {
        let tend = cluster.tend_once();
        futures::pin_mut!(tend);
        assert!(futures::poll!(tend).is_pending());
    }
    assert!(names(&cluster).is_empty());

    tend(&cluster).await;
    assert_eq!(names(&cluster), ["A"]);
}

/// A tend that starts after `close` asks no node anything and adds none.
#[aerospike_macro::test]
async fn a_tend_after_close_does_nothing() {
    let a = Fake::start("A").await;
    let cluster = cluster(&[&a]);
    cluster.close().await.unwrap();

    tend(&cluster).await;

    assert!(cluster.nodes().is_empty());
    assert!(masters(&cluster).is_empty());
    assert_eq!(a.asked_anything(), 0);
}

// ---------------------------------------------------------------------------
// The tend task
// ---------------------------------------------------------------------------

async fn wait_for(what: &str, mut condition: impl FnMut() -> bool) {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(8);
    while !condition() {
        assert!(tokio::time::Instant::now() < deadline, "timed out waiting for {what}");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

/// As [`Panicking`], counting its panics.
struct CountingPanics(AtomicBool, AtomicUsize);

impl AddressTranslator for CountingPanics {
    fn translate(&self, advertised: &Endpoint) -> Option<Host> {
        (!self.0.load(Ordering::SeqCst)).then(|| advertised.to_host())
    }
    fn name(&self) -> String {
        if self.0.load(Ordering::SeqCst) {
            self.1.fetch_add(1, Ordering::SeqCst);
            panic!("the translator panics");
        }
        "counting-panics".to_string()
    }
}

/// The tend task outlives a tend that panics: it tends again an interval
/// later, and goes on from the view it had.
#[aerospike_macro::test]
async fn the_tend_task_outlives_a_tend_that_panics() {
    let (a, b) = (Fake::start("A").await, Fake::start("B").await);
    b.lists(5, &[&a]).owns(1, 0..0);
    let translator = Arc::new(CountingPanics(AtomicBool::new(false), AtomicUsize::new(0)));
    let policy = ClientPolicy {
        address_translator: Some(translator.clone()),
        ..policy()
    };
    let client = Client::new(&policy, &vec![a.host()]).await.unwrap();
    assert_eq!(names(&client), ["A"]);

    translator.0.store(true, Ordering::SeqCst);
    a.lists(6, &[&b]);
    wait_for("three tends to panic", || translator.1.load(Ordering::SeqCst) >= 3).await;
    assert_eq!(names(&client), ["A"]);
    assert!(client.partition_map_complete());
    check(&client);

    translator.0.store(false, Ordering::SeqCst);
    wait_for("B to join", || names(&client) == ["A", "B"]).await;
    check(&client);
    client.close().await.unwrap();
}

/// `close` wakes the tend task instead of waiting out its interval. When it
/// returns the view is empty, and no node is asked anything afterwards.
#[aerospike_macro::test]
async fn close_ends_the_tend_task_at_once_and_nothing_tends_after_it() {
    let (a, b) = (Fake::start("A").await, Fake::start("B").await);
    a.lists(5, &[&b]).owns(1, 0..2048);
    b.lists(5, &[&a]).owns(1, 2048..4096);
    let policy = ClientPolicy {
        tend_interval: 30_000,
        ..policy()
    };
    let client = Client::new(&policy, &vec![a.host()]).await.unwrap();
    assert_eq!(names(&client), ["A", "B"]);
    let held = client.nodes();
    // The tend task is in its first tend, or asleep for 30 s after it.
    tokio::time::sleep(Duration::from_millis(300)).await;

    let started = tokio::time::Instant::now();
    tokio::time::timeout(Duration::from_secs(5), client.close())
        .await
        .expect("close does not wait for the tend interval")
        .unwrap();
    assert!(started.elapsed() < Duration::from_secs(2), "{:?}", started.elapsed());
    assert!(client.nodes().is_empty());
    assert!(client.aliases().is_empty());
    assert!(masters(&client).is_empty());
    assert!(!client.is_connected());
    drop(held);

    a.forget();
    b.forget();
    // A second close is nothing, and a tend that starts now does nothing.
    client.close().await.unwrap();
    client.tend_once().await.unwrap();
    tokio::time::sleep(Duration::from_millis(400)).await;
    assert_eq!(a.asked_anything() + b.asked_anything(), 0);
    assert!(client.nodes().is_empty());
}

/// Under `fail_if_not_connected`, construction fails when no node answers
/// and when no node produced a partition map, and for nothing less: one
/// node with a map is enough.
#[aerospike_macro::test]
async fn construction_fails_only_when_no_node_produced_a_map() {
    let strict = ClientPolicy {
        fail_if_not_connected: true,
        ..policy()
    };
    let failure = |result: aerospike::Result<Client>| match result {
        Ok(_) => panic!("construction should have failed"),
        Err(err) => err.to_string(),
    };

    let nobody = Fake::start("A").await;
    nobody.down();
    failure(Client::new(&strict, &vec![nobody.host()]).await);

    let no_map = Fake::start("A").await;
    no_map.set("replicas", "test:0,1,AAAA");
    let message = failure(Client::new(&strict, &vec![no_map.host()]).await);
    assert!(message.contains("partition table never formed"), "{message}");

    // B has no map to give; A's is enough.
    let (a, b) = (Fake::start("A").await, Fake::start("B").await);
    a.lists(5, &[&b]);
    b.lists(5, &[&a]).set("replicas", "test:0,1,AAAA");
    let client = Client::new(&strict, &vec![a.host()]).await.expect("A has a map");
    assert_eq!(names(&client), ["A", "B"]);
    assert!(client.partition_map_complete());
    assert_eq!(node_of(&client, &b).partition_generation(), -1);
    client.close().await.unwrap();
}

/// A server with security on answers a client that has not logged in with
/// `ERROR:80:not authenticated` in place of every answer. The client says
/// that when it cannot be constructed.
/// (It said "Missing node name", which names no cause.)
#[aerospike_macro::test]
async fn a_node_that_refuses_the_client_is_reported_with_the_servers_reason() {
    // The failures of the seeds are gathered in the text of one error.
    let refused = |err: &aerospike::Error| {
        let text = err.to_string();
        assert!(text.contains("Error 80"), "the server's code: {text}");
        assert!(text.contains("not authenticated"), "the server's text: {text}");
        assert!(!text.contains("Missing node name"), "{text}");
    };

    let strict = ClientPolicy {
        fail_if_not_connected: true,
        ..policy()
    };
    let secured = Fake::start("A").await;
    secured.refuses("ERROR:80:not authenticated");
    match Client::new(&strict, &vec![secured.host()]).await {
        Ok(_) => panic!("construction should have failed"),
        Err(err) => refused(&err),
    }

    // The same node lets the client in once it stops refusing.
    secured.accepts();
    let client = Client::new(&strict, &vec![secured.host()]).await.expect("A answers");
    assert_eq!(names(&client), ["A"]);
    client.close().await.unwrap();

}

// ---------------------------------------------------------------------------
// Every short sequence of events
// ---------------------------------------------------------------------------

/// Something that happens to a cluster of three nodes between two tends.
#[derive(Debug, Clone, Copy, PartialEq)]
enum Event {
    /// The node stops answering, or answers again.
    Flip(usize),
    /// The first node starts or stops listing the second as a peer.
    List(usize, usize),
    /// The node claims every partition.
    Claim(usize),
    /// The node answers under another name, or under its own again: a
    /// server replaced behind the address.
    Rename(usize),
}

fn every_event() -> Vec<Event> {
    let mut all = Vec::new();
    for node in 0..3 {
        all.push(Event::Flip(node));
        all.push(Event::Claim(node));
        all.push(Event::Rename(node));
        for peer in (0..3).filter(|peer| *peer != node) {
            all.push(Event::List(node, peer));
        }
    }
    all
}

/// Three fake nodes and what the test made of them.
struct World {
    fakes: Vec<Fake>,
    up: [bool; 3],
    renamed: [bool; 3],
    lists: [[bool; 3]; 3],
    generation: u32,
}

impl World {
    /// A whole cluster: every node lists the other two and owns a third.
    async fn whole() -> World {
        let mut fakes = Vec::new();
        for name in ["A", "B", "C"] {
            fakes.push(Fake::start(name).await);
        }
        let world = World {
            fakes,
            up: [true; 3],
            renamed: [false; 3],
            lists: [[false, true, true], [true, false, true], [true, true, false]],
            generation: 5,
        };
        for node in 0..3 {
            world.publish_list(node);
            world.fakes[node].owns(1, node * 1400..((node + 1) * 1400).min(PARTITIONS));
        }
        world.fakes[2].owns(1, 2800..PARTITIONS);
        world
    }

    fn publish_list(&self, node: usize) {
        let peers: Vec<&Fake> = (0..3)
            .filter(|peer| self.lists[node][*peer])
            .map(|peer| &self.fakes[peer])
            .collect();
        self.fakes[node].lists(self.generation, &peers);
    }

    /// The name the node answers under now.
    fn answers_as(&self, node: usize) -> String {
        let name = &self.fakes[node].name;
        if self.renamed[node] {
            format!("{name}2")
        } else {
            name.clone()
        }
    }

    fn apply(&mut self, event: Event) {
        self.generation += 1;
        match event {
            Event::Flip(node) => {
                self.up[node] = !self.up[node];
                if self.up[node] {
                    self.fakes[node].up();
                } else {
                    self.fakes[node].down();
                }
            }
            Event::List(node, peer) => {
                self.lists[node][peer] = !self.lists[node][peer];
                self.publish_list(node);
            }
            Event::Claim(node) => {
                self.fakes[node].owns(self.generation, 0..PARTITIONS);
            }
            Event::Rename(node) => {
                self.renamed[node] = !self.renamed[node];
                self.fakes[node].set("node", &self.answers_as(node));
            }
        }
    }

    /// The fake a node of the client stands for, by its address.
    fn fake_of(&self, node: &Node) -> usize {
        let host = node.host();
        (0..3)
            .find(|fake| self.fakes[*fake].host() == host)
            .expect("every node is at the address of a fake")
    }

    /// The node answers, and under the name the client knows it by.
    fn answers(&self, node: &Node) -> bool {
        let fake = self.fake_of(node);
        self.up[fake] && self.answers_as(fake) == node.name()
    }
}

/// One tend of `cluster` in `world`, and what must hold after any tend.
async fn tend_in(world: &World, cluster: &Client) {
    let before = cluster.nodes();
    tend(cluster).await;
    let after = cluster.nodes();
    let listed = |node: &Arc<Node>| after.iter().any(|n| Arc::ptr_eq(n, node));

    // A node that answers, and that another node that answers lists under
    // its name, is not removed and not replaced.
    for node in &before {
        let fake = world.fake_of(node);
        let vouched = world.fakes[fake].name == node.name()
            && before.iter().any(|other| {
                !Arc::ptr_eq(other, node)
                    && world.answers(other)
                    && world.lists[world.fake_of(other)][fake]
            });
        if world.answers(node) && vouched {
            assert!(listed(node), "{node} answers and is listed, and was removed");
        }
    }
    // No node is inactive, and none is known by a name its address does
    // not answer to.
    for node in &after {
        assert!(node.is_active(), "{node} is in the list and inactive");
        let fake = world.fake_of(node);
        assert!(
            !world.up[fake] || world.answers_as(fake) == node.name(),
            "{node} is in the list, and its address answers as {}",
            world.answers_as(fake)
        );
    }
}

/// A whole cluster of three nodes, then `events` with a tend after each.
async fn history(events: Vec<Event>) {
    let mut world = World::whole().await;
    let cluster = cluster(&[&world.fakes[0]]);
    tend_in(&world, &cluster).await;
    assert_eq!(names(&cluster), ["A", "B", "C"]);
    assert!(cluster.partition_map_complete());
    for event in events {
        world.apply(event);
        tend_in(&world, &cluster).await;
    }
}

/// Runs every sequence of `length` events, `at_once` at a time and
/// `per_second` of them a second at most: each history opens some twenty
/// connections, and a machine has only so many local ports to give in half
/// a minute. The tests beside this one have deadlines, so the run in the
/// suite keeps `at_once` low.
async fn every_history(length: usize, at_once: usize, per_second: usize) {
    let all = every_event();
    let mut histories: Vec<Vec<Event>> = vec![Vec::new()];
    for _ in 0..length {
        histories = histories
            .iter()
            .flat_map(|history| {
                all.iter().map(move |event| {
                    let mut longer = history.clone();
                    longer.push(*event);
                    longer
                })
            })
            .collect();
    }
    let mut failed: Vec<String> = Vec::new();
    for batch in histories.chunks(at_once) {
        let started = tokio::time::Instant::now();
        let running: Vec<_> = batch
            .iter()
            .map(|events| (events, tokio::spawn(history(events.clone()))))
            .collect();
        for (events, run) in running {
            if let Err(err) = run.await {
                let why = err
                    .try_into_panic()
                    .ok()
                    .and_then(|panic| panic.downcast_ref::<String>().cloned())
                    .unwrap_or_else(|| "the history did not finish".to_string());
                failed.push(format!("{events:?}: {why}"));
            }
        }
        let pause = Duration::from_millis((1000 * at_once / per_second) as u64);
        tokio::time::sleep_until(started + pause).await;
    }
    assert!(
        failed.is_empty(),
        "{} of {} histories failed, the first of them:\n{}",
        failed.len(),
        histories.len(),
        failed.iter().take(12).cloned().collect::<Vec<_>>().join("\n")
    );
}

/// Every sequence of two events on a whole cluster of three nodes, a tend
/// after each event: 225 histories. After every tend the checks of
/// [`check`] and of [`tend_in`] hold, and no tend fails or panics. Debug
/// builds also stop on any write of the view outside a tend.
#[aerospike_macro::test]
async fn every_sequence_of_two_events_leaves_a_sound_view() {
    every_history(2, 2, 100).await;
}

/// The same for every sequence of three events: 3375 histories, some three
/// minutes. Run on purpose:
/// `cargo test ... --test lib -- --ignored src::tend_steps::every_sequence_of_three`.
#[aerospike_macro::test]
#[ignore = "three minutes: run on purpose"]
async fn every_sequence_of_three_events_leaves_a_sound_view() {
    every_history(3, 8, 20).await;
}
