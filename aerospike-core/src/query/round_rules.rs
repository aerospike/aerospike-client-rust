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

//! The decisions of a query or a scan between two rounds, as functions of
//! plain values: whether a range of partitions exists, how many records each
//! node may return, what follows a round, and how far the cursor of a
//! partition may move. The tracker holds the state and calls them, so each
//! rule can be read in one place and checked for every input. They are the
//! Java client's `PartitionTracker`, but for the cursor, which that client
//! moves as records arrive and this one moves as the caller takes them. See
//! `proofs/client/README.md` at the workspace root.

/// Whether the `count` partitions from `begin` are partitions of a namespace
/// that has `partitions` of them. Written so that no input wraps: `begin`
/// plus `count` would, for a count near the largest number.
pub const fn range_fits(begin: usize, count: usize, partitions: usize) -> bool {
    begin < partitions && count > 0 && count <= partitions - begin
}

/// The records node `index` of the `nodes` of a round may return, out of the
/// `max_records` the query may still return. The shares add up to
/// `max_records`. With fewer records than nodes every node is asked for one,
/// and the client drops what comes past the limit.
pub const fn share(max_records: u64, nodes: u64, index: u64) -> u64 {
    if max_records < nodes {
        return 1;
    }
    let each = max_records / nodes;
    if index < max_records % nodes {
        each + 1
    } else {
        each
    }
}

/// A round of a query, when every node has answered or failed.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Round {
    /// No node failed, none was cut off, and every partition was served.
    pub clean: bool,
    /// The records the query might still return before this round; 0 is no
    /// limit.
    pub max_records: u64,
    /// The records this round returned.
    pub records: u64,
    /// The number of this round, from 1.
    pub iteration: usize,
    /// The rounds the policy allows after the first.
    pub max_retries: usize,
}

/// What the cursor says after a query that ended.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Cursor {
    /// Every partition was read to its end.
    Done,
    /// A query with a limit, in its first round: the partitions of a node
    /// that returned its whole share may hold more, the others are read.
    ByNode,
    /// A query with a limit, in a later round: that round asked only the
    /// partitions an earlier one failed on, so nothing is known of the rest
    /// and the next page asks every partition again.
    AskAll,
}

/// What follows a round.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Verdict {
    /// The query is over, and this is what its cursor says.
    Over(Cursor),
    /// The query is over because it returned the records it might; the
    /// cursor stays as the records left it.
    Filled,
    /// The policy allows no other round.
    OutOfRounds,
    /// Another round, for the partitions that were not read, with this many
    /// records left to return.
    Another { max_records: u64 },
}

impl Round {
    pub const fn verdict(self) -> Verdict {
        if self.clean {
            return Verdict::Over(if self.max_records == 0 {
                Cursor::Done
            } else if self.iteration > 1 {
                Cursor::AskAll
            } else {
                Cursor::ByNode
            });
        }
        if self.max_records > 0 && self.records >= self.max_records {
            return Verdict::Filled;
        }
        // `max_retries` rounds follow the first, so 0 is one round: what it
        // means to a single-record command and a batch, and to the Java and
        // Go trackers.
        if self.iteration > self.max_retries {
            return Verdict::OutOfRounds;
        }
        Verdict::Another {
            max_records: if self.max_records > 0 {
                self.max_records - self.records
            } else {
                0
            },
        }
    }
}

/// Takes record `seq` of a partition as consumed. `consumed` is the number
/// of the last record the cursor of the partition has passed, and `parked`
/// holds the records taken ahead of it, by number. The cursor moves only
/// along the records taken without a gap: `commit` is called for each record
/// it passes, in order, and a record taken ahead of a gap waits in `parked`
/// until the gap closes. A number at or below `consumed` is ignored.
pub fn consume<T>(
    consumed: &mut u32,
    parked: &mut Vec<(u32, T)>,
    seq: u32,
    item: T,
    mut commit: impl FnMut(T),
) {
    if seq <= *consumed {
        return;
    }
    if seq - *consumed > 1 {
        let at = parked.partition_point(|&(s, _)| s < seq);
        parked.insert(at, (seq, item));
        return;
    }
    *consumed = seq;
    commit(item);
    while parked.first().is_some_and(|&(s, _)| s - *consumed == 1) {
        let (s, item) = parked.remove(0);
        *consumed = s;
        commit(item);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_range_is_refused_when_it_passes_the_last_partition() {
        assert!(range_fits(0, 4096, 4096));
        assert!(range_fits(4095, 1, 4096));
        assert!(!range_fits(4095, 2, 4096));
        assert!(!range_fits(4096, 1, 4096));
        assert!(!range_fits(0, 0, 4096));
        assert!(!range_fits(1, usize::MAX, 4096));
    }

    #[test]
    fn the_shares_of_the_nodes_add_up_to_the_limit() {
        for (max, nodes) in [(10u64, 3u64), (3, 3), (7, 1), (100, 7), (u64::MAX, 5)] {
            let sum: u128 = (0..nodes).map(|i| u128::from(share(max, nodes, i))).sum();
            assert_eq!(sum, u128::from(max), "{max} over {nodes}");
        }
        // Fewer records than nodes: one each, the client drops the rest.
        assert_eq!((0..5).map(|i| share(2, 5, i)).collect::<Vec<_>>(), [1; 5]);
    }

    #[test]
    fn the_verdicts_of_a_round() {
        let round = Round { clean: true, max_records: 0, records: 5, iteration: 1, max_retries: 0 };
        assert_eq!(round.verdict(), Verdict::Over(Cursor::Done));
        assert_eq!(Round { max_records: 9, ..round }.verdict(), Verdict::Over(Cursor::ByNode));
        assert_eq!(
            Round { max_records: 9, iteration: 2, ..round }.verdict(),
            Verdict::Over(Cursor::AskAll)
        );
        let failed = Round { clean: false, ..round };
        assert_eq!(failed.verdict(), Verdict::OutOfRounds);
        assert_eq!(
            Round { max_retries: 1, ..failed }.verdict(),
            Verdict::Another { max_records: 0 }
        );
        assert_eq!(
            Round { max_retries: 1, max_records: 9, ..failed }.verdict(),
            Verdict::Another { max_records: 4 }
        );
        assert_eq!(Round { max_records: 5, ..failed }.verdict(), Verdict::Filled);
    }

    /// Every order in which the records of a partition can be taken: the
    /// cursor is always at the end of the records taken without a gap, and
    /// it passes each record once, in order.
    #[test]
    fn the_cursor_follows_the_records_taken_without_a_gap() {
        fn orders(left: &mut Vec<u32>, order: &mut Vec<u32>, all: &mut Vec<Vec<u32>>) {
            if left.is_empty() {
                all.push(order.clone());
            }
            for i in 0..left.len() {
                let seq = left.remove(i);
                order.push(seq);
                orders(left, order, all);
                order.pop();
                left.insert(i, seq);
            }
        }
        let mut all = Vec::new();
        orders(&mut (1..=6).collect(), &mut Vec::new(), &mut all);
        assert_eq!(all.len(), 720);
        for order in all {
            let (mut consumed, mut parked, mut passed) = (0, Vec::new(), Vec::new());
            let mut taken = [false; 8];
            for seq in order {
                consume(&mut consumed, &mut parked, seq, seq, |s| passed.push(s));
                taken[seq as usize] = true;
                let prefix = (1..=6).take_while(|s| taken[*s as usize]).count() as u32;
                assert_eq!(consumed, prefix);
                assert_eq!(passed, (1..=prefix).collect::<Vec<_>>());
            }
            assert!(parked.is_empty());
        }
    }

    #[test]
    fn a_record_the_cursor_has_passed_is_ignored() {
        let (mut consumed, mut parked, mut passed) = (0, Vec::new(), Vec::new());
        for seq in [1, 1, 3, 2, 2, 3] {
            consume(&mut consumed, &mut parked, seq, seq, |s| passed.push(s));
        }
        assert_eq!((consumed, passed), (3, vec![1, 2, 3]));
    }
}

#[cfg(kani)]
mod proofs {
    use super::*;

    /// The range check is the plain one, on numbers too wide to wrap, and it
    /// never wraps itself.
    #[kani::proof]
    fn a_range_fits_when_its_end_is_a_partition() {
        let (begin, count, partitions): (usize, usize, usize) = (kani::any(), kani::any(), kani::any());
        let end = begin as u128 + count as u128;
        assert_eq!(
            range_fits(begin, count, partitions),
            count > 0 && end <= partitions as u128
        );
    }

    /// The shares of one to four nodes add up to the records the query may
    /// return, whatever that number, and no node is asked for none.
    fn shares_add_up(nodes: u64) {
        let max_records: u64 = kani::any();
        kani::assume(max_records > 0);
        let mut sum = 0u128;
        let mut index = 0;
        while index < nodes {
            let one = share(max_records, nodes, index);
            assert!(one >= 1);
            sum += one as u128;
            index += 1;
        }
        if max_records >= nodes {
            assert_eq!(sum, max_records as u128);
        } else {
            assert_eq!(sum, nodes as u128);
        }
    }

    #[kani::proof]
    #[kani::unwind(6)]
    fn the_shares_add_up_to_the_limit() {
        shares_add_up(1);
        shares_add_up(2);
        shares_add_up(3);
        shares_add_up(4);
    }

    fn any_round() -> Round {
        Round {
            clean: kani::any(),
            max_records: kani::any(),
            records: kani::any(),
            iteration: kani::any(),
            max_retries: kani::any(),
        }
    }

    /// The cursor says a query is over only after a round in which no node
    /// failed and every partition was served, and it says that everything
    /// was read only for a query with no limit.
    #[kani::proof]
    fn only_a_clean_round_ends_a_query_for_good() {
        let round = any_round();
        match round.verdict() {
            Verdict::Over(cursor) => {
                assert!(round.clean);
                assert_eq!(cursor == Cursor::Done, round.max_records == 0);
            }
            _ => assert!(!round.clean),
        }
    }

    /// A round that failed is followed by another only while the policy
    /// allows one: a query makes at most `max_retries` rounds after the
    /// first.
    #[kani::proof]
    fn the_rounds_of_a_query_are_bounded() {
        let round = any_round();
        kani::assume(round.iteration >= 1);
        if let Verdict::Another { .. } = round.verdict() {
            assert!(round.iteration <= round.max_retries);
        }
        if round.iteration > round.max_retries {
            assert!(!matches!(round.verdict(), Verdict::Another { .. }));
        }
    }

    /// The records left for the next round are the limit less what the
    /// rounds returned. A query with a limit never runs a round without
    /// one: 0 records left is the end of the query, not "no limit".
    #[kani::proof]
    fn a_limit_is_never_lost_between_rounds() {
        let round = any_round();
        if let Verdict::Another { max_records } = round.verdict() {
            assert_eq!(max_records == 0, round.max_records == 0);
            assert!(max_records <= round.max_records);
            if round.max_records > 0 {
                assert_eq!(max_records + round.records, round.max_records);
            }
        }
    }
}
