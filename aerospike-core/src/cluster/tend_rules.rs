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

//! The decisions of the cluster tend, as functions of plain values: which
//! node to remove, which partition slot a reply may take, when to seed, when
//! the first tends have done what they can. The tend gathers the values over
//! the network and acts on the answer; the rule itself is here, where it can
//! be read in one place and checked for every input. See
//! `proofs/client/README.md` at the workspace root.

/// Failures in a row after which a node is removed when no node of the
/// cluster answered the tend.
pub(super) const REMOVE_AFTER_FAILURES: usize = 5;

/// Failed tends in a row after which a node reached through a hostname is
/// tried on another address of that name. Three tends tell a node that is
/// gone from one that missed a beat; what keeps a move from disturbing an
/// ordinary cluster is its bounds, one address a tend within half the tend
/// interval, not a longer wait.
pub(super) const MOVE_FAILED_TENDS: usize = 3;

/// Tends in a row with an unchanged view and no partition map after which
/// the first tends stop waiting for one.
pub(super) const STABILIZATION_NO_PROGRESS_LIMIT: u32 = 3;

/// The most tends the first stabilization runs. A count and not a duration:
/// the size of a cluster changes how long a tend takes, not how many are
/// needed.
pub(super) const STABILIZATION_MAX_TENDS: u32 = 60;

/// Partitions of a namespace.
const PARTITIONS: usize = 4096;

/// What a tend that read the peers lists does with a node of the cluster.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Removal {
    Keep,
    Remove,
    /// No node lists it and it answers: remove it unless it owns a
    /// partition.
    RemoveUnlessOwner,
    /// No node lists it and it is failing: remove it unless its hostname
    /// has another address to move it to.
    RemoveUnlessMovable,
}

/// The rule for removing a node (Java's `findNodesToRemove`).
///
/// - `active`, `failures`, `references`: the node's own state, the last
///   being how many nodes listed it as a peer in this tend.
/// - `node_count`: nodes in the cluster.
/// - `refreshed`: nodes whose peers list was read in this tend.
pub(super) const fn removal(
    active: bool,
    failures: usize,
    references: usize,
    node_count: usize,
    refreshed: usize,
) -> Removal {
    if !active {
        return Removal::Remove;
    }
    // No node answered and this one has failed long enough. With no node
    // left, the next tend seeds.
    if refreshed == 0 && failures >= REMOVE_AFTER_FAILURES {
        return Removal::Remove;
    }
    if node_count > 1 && refreshed >= 1 && references == 0 {
        return if failures == 0 {
            Removal::RemoveUnlessOwner
        } else {
            Removal::RemoveUnlessMovable
        };
    }
    Removal::Keep
}

/// Whether a tend seeds: with no node, or, for a `seed_only_cluster`, with
/// fewer nodes than seeds.
pub(super) const fn need_seed(node_count: usize, seed_only: bool, seed_count: usize) -> bool {
    node_count == 0 || (seed_only && node_count < seed_count)
}

/// Whether a failing node is tried on another address of its hostname.
pub(super) const fn should_move(active: bool, failed_tends: usize) -> bool {
    active && failed_tends >= MOVE_FAILED_TENDS
}

/// What a node's reported peers generation says against the one stored.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum PeersGeneration {
    Same,
    /// Read the peers list again.
    Changed,
    /// It went backwards: the node restarted and forgot its peers. Read the
    /// list again and forget the failures counted before the restart.
    Restarted,
}

/// `stored` is -1 for a node that was never asked, or whose last refresh
/// failed: going on from there is no restart.
pub(super) const fn peers_generation(stored: isize, reported: isize) -> PeersGeneration {
    if stored == reported {
        PeersGeneration::Same
    } else if stored > reported && stored != -1 {
        PeersGeneration::Restarted
    } else {
        PeersGeneration::Changed
    }
}

/// The split-cluster guard (Java's `Node.refreshPartitions`): whether the
/// partition map of a node whose generation changed is left unread in this
/// tend. A node that lists no peer, while two or more nodes had their peers
/// read, may be cut off from the cluster, and its view must not overwrite
/// theirs.
///
/// Except for a node this tend added: another node listed it as a peer, so
/// it is in that node's cluster, and a node that has just joined lists no
/// peer until the server has delivered their service lists. Holding it back
/// would leave its partitions unowned for a tend or more after the old
/// owners gave them up.
pub(super) const fn hold_back_partitions(
    seed_only: bool,
    peers_count: usize,
    peers_refreshed: usize,
    added_this_tend: bool,
) -> bool {
    !seed_only && peers_count == 0 && peers_refreshed > 1 && !added_this_tend
}

/// Whether partition `id` is set in a `replicas` bitmap: one bit for each
/// partition, the first partition in the high bit of the first byte. `None`
/// for a bitmap too short to hold the partition.
pub(super) fn bitmap_bit(bitmap: &[u8], id: usize) -> Option<bool> {
    bitmap.get(id >> 3).map(|byte| byte & (0x80 >> (id & 7)) != 0)
}

/// The length a bitmap must have for [`bitmap_bit`] to answer for every
/// partition.
pub(super) const BITMAP_BYTES: usize = PARTITIONS / 8;

/// Whether a node takes a partition slot: it claims the partition, and its
/// regime is not older than the one the slot was last taken at. A node of an
/// older regime is behind a cluster change the slot's owner has seen.
pub(super) const fn takes_slot(claims: bool, regime: u32, slot_regime: u32) -> bool {
    claims && regime >= slot_regime
}

/// Whether the tend that brings the count to `tend_count` ends an
/// error-rate window (Java's `tendCount % errorRateWindow == 0`). A window
/// of zero never ends: the error rate is not kept.
pub(super) const fn error_window_ends(tend_count: usize, window: usize) -> bool {
    window > 0 && tend_count.is_multiple_of(window)
}

/// Whether the cluster view agrees with itself: every node that has
/// reported how many peers it has (`peers_generation`, `peers_count`)
/// counts as many nodes as the client does, and at least one has reported.
/// A node whose peers generation is still -1 was not asked yet, which is not
/// the same as having no peer.
pub(super) fn view_agrees(reports: impl Iterator<Item = (isize, usize)>, node_count: usize) -> bool {
    let mut informed = 0usize;
    for (peers_generation, peers_count) in reports {
        if peers_generation == -1 {
            continue;
        }
        informed += 1;
        if peers_count.checked_add(1) != Some(node_count) {
            return false;
        }
    }
    informed > 0
}

/// Why the first stabilization stopped.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Stabilized {
    /// The view agrees with itself and every partition has a master.
    Converged,
    /// Two tends in a row found no node.
    NoNodes,
    /// The view stopped changing with a partition map, though not a
    /// complete one.
    Settled,
    /// The view stopped changing and no partition map came.
    Stalled,
    /// The view kept changing for [`STABILIZATION_MAX_TENDS`] tends.
    GaveUp,
}

/// What one tend of the first stabilization found: four observations, each
/// made on its own.
#[allow(clippy::struct_excessive_bools)]
#[derive(Debug, Clone, Copy)]
pub(super) struct TendView {
    /// The view agrees with itself and the partition map is complete.
    pub converged: bool,
    /// The view is the one the tend before left.
    pub unchanged: bool,
    pub no_nodes: bool,
    /// Every node has reported a partition map.
    pub map_ready: bool,
}

/// The count of the first stabilization: tends run, and tends in a row that
/// changed nothing and brought no partition map.
#[derive(Debug, Default)]
pub(super) struct Stabilization {
    pub tends: u32,
    no_progress: u32,
}

impl Stabilization {
    /// Counts a tend. `Some` when the wait is over.
    ///
    /// Progress decides, never a clock: every tend does a bounded amount of
    /// I/O, so bounding the tends bounds the wait.
    pub(super) const fn after_tend(&mut self, view: TendView) -> Option<Stabilized> {
        self.tends = self.tends.saturating_add(1);
        if view.converged {
            return Some(Stabilized::Converged);
        }
        if view.unchanged {
            if view.no_nodes {
                return Some(Stabilized::NoNodes);
            }
            if view.map_ready {
                return Some(Stabilized::Settled);
            }
            self.no_progress += 1;
            if self.no_progress >= STABILIZATION_NO_PROGRESS_LIMIT {
                return Some(Stabilized::Stalled);
            }
        } else {
            self.no_progress = 0;
        }
        if self.tends >= STABILIZATION_MAX_TENDS {
            return Some(Stabilized::GaveUp);
        }
        None
    }
}

/// Proofs by the Kani model checker, each for every input of the rule it is
/// about: see `proofs/client/README.md` at the workspace root.
#[cfg(kani)]
mod proofs {
    use super::*;

    #[kani::proof]
    fn an_inactive_node_is_removed() {
        let verdict = removal(false, kani::any(), kani::any(), kani::any(), kani::any());
        assert_eq!(verdict, Removal::Remove);
    }

    /// A node that answers is never removed outright: at most it goes for
    /// owning nothing while no node lists it.
    #[kani::proof]
    fn a_node_that_answers_is_never_removed_outright() {
        let verdict = removal(true, 0, kani::any(), kani::any(), kani::any());
        assert!(verdict == Removal::Keep || verdict == Removal::RemoveUnlessOwner);
    }

    /// Whatever its failures, while some node's peers were read and one of
    /// them lists it.
    #[kani::proof]
    fn a_node_another_node_lists_is_kept() {
        let references: usize = kani::any();
        let refreshed: usize = kani::any();
        kani::assume(references > 0 && refreshed > 0);
        let verdict = removal(true, kani::any(), references, kani::any(), refreshed);
        assert_eq!(verdict, Removal::Keep);
    }

    /// The last node goes only when it did not answer this tend and has
    /// failed five times running; the next tend then seeds.
    #[kani::proof]
    fn the_only_node_is_kept_until_it_has_failed_five_times() {
        let failures: usize = kani::any();
        let refreshed: usize = kani::any();
        let verdict = removal(true, failures, kani::any(), 1, refreshed);
        if refreshed == 0 && failures >= REMOVE_AFTER_FAILURES {
            assert_eq!(verdict, Removal::Remove);
            assert!(need_seed(0, kani::any(), kani::any()));
        } else {
            assert_eq!(verdict, Removal::Keep);
        }
    }

    /// While any node answers, failing alone removes no node: it must also
    /// be listed by none and have no other address to move to.
    #[kani::proof]
    fn a_failing_node_is_not_removed_outright_while_another_answers() {
        let failures: usize = kani::any();
        let references: usize = kani::any();
        let node_count: usize = kani::any();
        let refreshed: usize = kani::any();
        kani::assume(refreshed > 0 && failures > 0);
        let verdict = removal(true, failures, references, node_count, refreshed);
        if verdict != Removal::Keep {
            assert_eq!(verdict, Removal::RemoveUnlessMovable);
            assert!(references == 0 && node_count > 1);
        }
    }

    /// With no node answering, a node is kept until its fifth failure
    /// whatever the peers lists said before.
    #[kani::proof]
    fn a_tend_no_node_answered_removes_only_after_five_failures() {
        let failures: usize = kani::any();
        let verdict = removal(true, failures, kani::any(), kani::any(), 0);
        if failures >= REMOVE_AFTER_FAILURES {
            assert_eq!(verdict, Removal::Remove);
        } else {
            assert_eq!(verdict, Removal::Keep);
        }
    }

    #[kani::proof]
    fn a_tend_seeds_with_no_node_and_a_seed_only_cluster_below_its_seeds() {
        let node_count: usize = kani::any();
        let seed_only: bool = kani::any();
        let seed_count: usize = kani::any();
        let seeds = need_seed(node_count, seed_only, seed_count);
        if node_count == 0 {
            assert!(seeds);
        } else if seed_only {
            assert_eq!(seeds, node_count < seed_count);
        } else {
            assert!(!seeds);
        }
    }

    #[kani::proof]
    fn a_node_is_moved_only_after_three_failed_tends_and_while_active() {
        let active: bool = kani::any();
        let failed_tends: usize = kani::any();
        assert_eq!(should_move(active, failed_tends), active && failed_tends >= 3);
        // The count is cleared by the first refresh that succeeds.
        assert!(!should_move(active, 0));
    }

    #[kani::proof]
    fn a_peers_generation_that_differs_is_read_again() {
        let stored: isize = kani::any();
        let reported: isize = kani::any();
        let verdict = peers_generation(stored, reported);
        assert_eq!(verdict == PeersGeneration::Same, stored == reported);
    }

    #[kani::proof]
    fn only_a_generation_that_went_backwards_is_a_restart() {
        let stored: isize = kani::any();
        let reported: isize = kani::any();
        let restarted = peers_generation(stored, reported) == PeersGeneration::Restarted;
        assert_eq!(restarted, reported < stored && stored != -1);
        // A node never asked, or whose last refresh failed, has not
        // restarted, whatever it reports.
        assert!(peers_generation(-1, reported) != PeersGeneration::Restarted);
    }

    #[kani::proof]
    fn the_split_guard_holds_back_only_a_lone_node_among_several() {
        let seed_only: bool = kani::any();
        let peers_count: usize = kani::any();
        let peers_refreshed: usize = kani::any();
        let added: bool = kani::any();
        let held = hold_back_partitions(seed_only, peers_count, peers_refreshed, added);
        if added || seed_only || peers_count > 0 || peers_refreshed <= 1 {
            assert!(!held);
        } else {
            assert!(held);
        }
    }

    /// A bitmap of the right length answers for every partition, and each
    /// partition has a bit of its own.
    #[kani::proof]
    fn every_partition_has_its_own_bit() {
        let id: usize = kani::any();
        let other: usize = kani::any();
        kani::assume(id < PARTITIONS && other < PARTITIONS);
        let mut bitmap = [0u8; BITMAP_BYTES];
        assert_eq!(bitmap_bit(&bitmap, id), Some(false));
        bitmap[id >> 3] |= 0x80 >> (id & 7);
        assert_eq!(bitmap_bit(&bitmap, id), Some(true));
        assert_eq!(bitmap_bit(&bitmap, other), Some(other == id));
        // The first partition is the high bit of the first byte.
        assert_eq!(bitmap_bit(&[0x80], 0), Some(true));
        assert_eq!(bitmap_bit(&[0x80], 1), Some(false));
    }

    #[kani::proof]
    fn a_bitmap_too_short_has_no_answer_and_no_panic() {
        let bitmap = [0u8; 8];
        let len: usize = kani::any();
        kani::assume(len <= 8);
        let id: usize = kani::any();
        assert_eq!(bitmap_bit(&bitmap[..len], id).is_some(), id >> 3 < len);
    }

    #[kani::proof]
    fn a_slot_is_taken_only_by_a_claim_of_a_regime_not_older() {
        let claims: bool = kani::any();
        let regime: u32 = kani::any();
        let slot_regime: u32 = kani::any();
        assert_eq!(
            takes_slot(claims, regime, slot_regime),
            claims && regime >= slot_regime
        );
        assert!(!takes_slot(false, regime, slot_regime));
        if regime < slot_regime {
            assert!(!takes_slot(claims, regime, slot_regime));
        }
    }

    /// Over counts of 16 bits, where the solver can follow the division.
    #[kani::proof]
    #[kani::solver(kissat)]
    fn the_error_window_ends_every_window_tends_and_never_for_no_window() {
        let tend_count = usize::from(kani::any::<u16>());
        let window = usize::from(kani::any::<u8>());
        assert!(!error_window_ends(kani::any(), 0));
        if window > 0 {
            assert_eq!(error_window_ends(tend_count, window), tend_count % window == 0);
        }
    }

    #[kani::proof]
    #[kani::unwind(4)]
    fn the_view_agrees_only_when_every_node_that_reported_counts_the_same() {
        let reports: [(isize, usize); 3] = kani::any();
        let node_count: usize = kani::any();
        let agrees = view_agrees(reports.iter().copied(), node_count);
        let mut informed = false;
        let mut all_agree = true;
        let mut i = 0;
        while i < 3 {
            let (generation, peers) = reports[i];
            if generation != -1 {
                informed = true;
                // One more than its peers: itself. A count that cannot be
                // one less than any node count agrees with none.
                if peers == usize::MAX || peers + 1 != node_count {
                    all_agree = false;
                }
            }
            i += 1;
        }
        assert_eq!(agrees, informed && all_agree);
    }

    #[kani::proof]
    fn a_view_no_node_reported_on_does_not_agree() {
        assert!(!view_agrees(core::iter::empty(), kani::any()));
        assert!(!view_agrees([(-1, kani::any())].into_iter(), kani::any()));
    }

    fn any_view() -> TendView {
        TendView {
            converged: kani::any(),
            unchanged: kani::any(),
            no_nodes: kani::any(),
            map_ready: kani::any(),
        }
    }

    fn any_wait() -> Stabilization {
        let wait = Stabilization {
            tends: kani::any(),
            no_progress: kani::any(),
        };
        kani::assume(wait.tends < STABILIZATION_MAX_TENDS);
        kani::assume(wait.no_progress < STABILIZATION_NO_PROGRESS_LIMIT);
        kani::assume(wait.no_progress <= wait.tends);
        wait
    }

    /// One step from any count the wait can be at: it either ends, or the
    /// count is still under both limits. So the wait ends by the sixtieth
    /// tend whatever the tends find.
    #[kani::proof]
    fn the_wait_ends_by_the_tend_limit() {
        let mut wait = any_wait();
        let before = wait.tends;
        let outcome = wait.after_tend(any_view());
        assert_eq!(wait.tends, before + 1);
        if outcome.is_none() {
            assert!(wait.tends < STABILIZATION_MAX_TENDS);
            assert!(wait.no_progress < STABILIZATION_NO_PROGRESS_LIMIT);
            assert!(wait.no_progress <= wait.tends);
        }
    }

    #[kani::proof]
    fn a_converged_view_ends_the_wait_at_once() {
        let mut wait = any_wait();
        let mut view = any_view();
        view.converged = true;
        assert_eq!(wait.after_tend(view), Some(Stabilized::Converged));
        // A healthy cluster: the first tend.
        let mut first = Stabilization::default();
        assert_eq!(first.after_tend(view), Some(Stabilized::Converged));
        assert_eq!(first.tends, 1);
    }

    #[kani::proof]
    fn an_unchanged_view_ends_the_wait_unless_a_map_may_still_come() {
        let mut wait = any_wait();
        let mut view = any_view();
        view.converged = false;
        view.unchanged = true;
        let outcome = wait.after_tend(view);
        if view.no_nodes {
            assert_eq!(outcome, Some(Stabilized::NoNodes));
        } else if view.map_ready {
            assert_eq!(outcome, Some(Stabilized::Settled));
        } else {
            assert!(outcome != Some(Stabilized::NoNodes) && outcome != Some(Stabilized::Settled));
        }
    }

    /// Three tends in a row that change nothing and bring no map.
    #[kani::proof]
    fn three_tends_without_progress_end_the_wait() {
        let mut wait = any_wait();
        let stuck = TendView {
            converged: false,
            unchanged: true,
            no_nodes: false,
            map_ready: false,
        };
        let ended = wait.after_tend(stuck).is_some()
            || wait.after_tend(stuck).is_some()
            || wait.after_tend(stuck).is_some();
        assert!(ended);
    }

    /// A view that changed starts the count of tends without progress
    /// again, and by itself ends the wait only at the tend limit.
    #[kani::proof]
    fn a_changed_view_keeps_the_wait_going_up_to_the_limit() {
        let mut wait = any_wait();
        let mut view = any_view();
        view.converged = false;
        view.unchanged = false;
        let outcome = wait.after_tend(view);
        assert_eq!(wait.no_progress, 0);
        if wait.tends >= STABILIZATION_MAX_TENDS {
            assert_eq!(outcome, Some(Stabilized::GaveUp));
        } else {
            assert_eq!(outcome, None);
        }
    }
}
