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

//! Internal bounded Top-K reducer.
//!
//! One accumulator is shared by every node command of a Top-K query. It keeps
//! the best `k` records by the statement's order keys, deduplicates a record
//! that two nodes both returned (a partition that moved mid-query) by keeping
//! the later-updated copy, and hands the survivors out best-first.

use std::cmp::Ordering;
use std::collections::{BinaryHeap, HashMap};
use std::hash::{BuildHasherDefault, Hasher};
use std::sync::Arc;

use crate::errors::Result;

use crate::query::order_by::{Order, OrderBy, OrderByType};
use crate::Record;
use crate::Value;

/// Comparable form of one order key's value in a record.
#[derive(Debug, Clone, PartialEq)]
pub enum RankValue {
    Integer(i64),
    Double(f64),
    Bytes(Vec<u8>),
    Nil,
}

impl RankValue {
    #[cfg(test)]
    fn extract(record: &Record, order_by: &OrderBy) -> Self {
        record
            .bins
            .get(&order_by.bin_name)
            .map_or(RankValue::Nil, |value| Self::from_value(order_by.order_type, value))
    }

    /// The comparable form of an order key's bin value.
    pub(crate) fn from_value(order_type: OrderByType, value: &Value) -> Self {
        match (order_type, value) {
            (OrderByType::Integer, Value::Int(i)) => RankValue::Integer(*i),
            (OrderByType::Double, Value::Float(f)) => RankValue::Double(f64::from(f)),
            (OrderByType::Bytes, Value::Blob(b)) => RankValue::Bytes(b.clone()),
            // Missing or mismatched values rank as NIL.
            _ => RankValue::Nil,
        }
    }

    /// Compares two non-NIL values in natural order.
    // The exact comparison is the point: it is what makes -0.0 equal to 0.0.
    #[allow(clippy::float_cmp)]
    fn cmp_non_nil(&self, other: &Self) -> Ordering {
        match (self, other) {
            (RankValue::Integer(a), RankValue::Integer(b)) => a.cmp(b),
            // NaN sorts after every other double; -0.0 and 0.0 are equal, so
            // the digest decides between them, as it does for any tie.
            (RankValue::Double(a), RankValue::Double(b)) => match (a.is_nan(), b.is_nan()) {
                (true, true) => Ordering::Equal,
                (true, false) => Ordering::Greater,
                (false, true) => Ordering::Less,
                (false, false) => {
                    if a == b {
                        Ordering::Equal
                    } else {
                        a.total_cmp(b)
                    }
                }
            },
            (RankValue::Bytes(a), RankValue::Bytes(b)) => a.cmp(b),
            _ => Ordering::Equal,
        }
    }
}

/// Compares one key. `Less` means the first value ranks better. NIL ranks last
/// whatever the direction.
fn key_cmp(a: &RankValue, b: &RankValue, direction: Order) -> Ordering {
    match (a, b) {
        (RankValue::Nil, RankValue::Nil) => Ordering::Equal,
        (RankValue::Nil, _) => Ordering::Greater,
        (_, RankValue::Nil) => Ordering::Less,
        (a, b) => {
            let cmp = a.cmp_non_nil(b);
            match direction {
                Order::Asc => cmp,
                Order::Desc => cmp.reverse(),
            }
        }
    }
}

/// A record's order key: one rank per order-by clause, compared in order.
#[derive(Debug, Clone)]
struct Rank(Vec<RankValue>);

impl Rank {
    #[cfg(test)]
    fn extract(record: &Record, keys: &[OrderBy]) -> Self {
        Rank(keys.iter().map(|key| RankValue::extract(record, key)).collect())
    }
}

/// Compares two ranks key by key. `Less` means the first rank is better.
fn rank_cmp(a: &[RankValue], b: &[RankValue], keys: &[OrderBy]) -> Ordering {
    keys.iter()
        .zip(a.iter().zip(b.iter()))
        .map(|(key, (x, y))| key_cmp(x, y, key.direction))
        .find(|cmp| *cmp != Ordering::Equal)
        .unwrap_or(Ordering::Equal)
}

/// Best-first order: the rank, then the digest ascending.
fn best_cmp(
    a: (&[RankValue], &[u8; 20]),
    b: (&[RankValue], &[u8; 20]),
    keys: &[OrderBy],
) -> Ordering {
    rank_cmp(a.0, b.0, keys).then_with(|| a.1.cmp(b.1))
}

/// Hashes a digest to its own leading bytes: a digest is already a uniform
/// hash, so mixing it again buys nothing.
#[derive(Default)]
struct DigestHasher(u64);

impl Hasher for DigestHasher {
    fn finish(&self) -> u64 {
        self.0
    }

    fn write(&mut self, bytes: &[u8]) {
        let mut head = [0u8; 8];
        let len = bytes.len().min(8);
        head[..len].copy_from_slice(&bytes[..len]);
        self.0 = u64::from_le_bytes(head);
    }

    // The length prefix of a fixed-size key carries no information.
    fn write_usize(&mut self, _: usize) {}
}

/// Rows a node sends before the retained set stops growing; a larger `k`
/// grows its tables as it fills.
const PREALLOCATED_ROWS: usize = 1024;

/// Bounded Top-K accumulator.
pub struct TopKAccumulator {
    keys: Arc<[OrderBy]>,
    limit: usize,
    by_digest: HashMap<[u8; 20], Candidate, BuildHasherDefault<DigestHasher>>,
    /// The heap's greatest element is the next record to evict.
    worst_first: BinaryHeap<HeapKey>,
}

impl TopKAccumulator {
    pub fn new(keys: Vec<OrderBy>, limit: usize) -> Self {
        TopKAccumulator {
            keys: keys.into(),
            limit,
            by_digest: HashMap::with_capacity_and_hasher(
                limit.saturating_add(1).min(PREALLOCATED_ROWS),
                BuildHasherDefault::default(),
            ),
            worst_first: BinaryHeap::with_capacity(limit.saturating_add(1).min(PREALLOCATED_ROWS)),
        }
    }

    /// The statement's order keys.
    pub(crate) fn keys(&self) -> Arc<[OrderBy]> {
        self.keys.clone()
    }

    /// Offers one query response record with the last-update time its row
    /// carried (0 when the server sent none), retaining only the best `k`.
    #[cfg(test)]
    pub fn accept(&mut self, record: Record, last_update_time: u64) {
        let digest = record
            .key
            .as_ref()
            .map_or_else(|| fallback_key(&record), |key| key.digest);
        let rank = Rank::extract(&record, &self.keys);
        // A record in hand cannot fail to build.
        let _ = self.offer(digest, &rank.0, last_update_time, || Ok(record));
    }

    /// Offers one row by its digest, order key and last-update time, and
    /// calls `build` for its record only if the row is retained: most rows of
    /// a wide query are not, and a record is the expensive part of a row.
    pub(crate) fn offer(
        &mut self,
        digest: [u8; 20],
        rank: &[RankValue],
        last_update_time: u64,
        build: impl FnOnce() -> Result<Record>,
    ) -> Result<()> {
        if let Some(existing) = self.by_digest.get(&digest) {
            if !self.replaces(rank, last_update_time, existing) {
                return Ok(());
            }
            let candidate = Candidate {
                rank: Rank(rank.to_vec()),
                record: build()?,
                last_update_time,
            };
            self.by_digest.insert(digest, candidate);
            self.rebuild_heap();
            return Ok(());
        }

        if self.by_digest.len() >= self.limit {
            // Would be evicted at once.
            if let Some(worst) = self.worst_first.peek() {
                if best_cmp((rank, &digest), (&worst.rank.0, &worst.digest), &self.keys)
                    != Ordering::Less
                {
                    return Ok(());
                }
            }
        }

        let candidate = Candidate {
            rank: Rank(rank.to_vec()),
            record: build()?,
            last_update_time,
        };
        self.worst_first.push(HeapKey {
            rank: candidate.rank.clone(),
            digest,
            keys: self.keys.clone(),
        });
        self.by_digest.insert(digest, candidate);

        if self.by_digest.len() > self.limit {
            let worst = self
                .worst_first
                .pop()
                .expect("Top-K heap is non-empty when its map exceeds its limit");
            self.by_digest.remove(&worst.digest);
        }
        Ok(())
    }

    /// Drains retained records in best-first order.
    pub fn take_results(&mut self) -> Vec<Record> {
        self.worst_first.clear();
        let keys = self.keys.clone();
        let mut entries: Vec<(Rank, [u8; 20], Record)> = std::mem::take(&mut self.by_digest)
            .into_iter()
            .map(|(digest, candidate)| (candidate.rank, digest, candidate.record))
            .collect();
        entries.sort_by(|a, b| best_cmp((&a.0 .0, &a.1), (&b.0 .0, &b.1), &keys));
        entries.into_iter().map(|(_, _, record)| record).collect()
    }

    /// A duplicate digest keeps the later-updated copy; with the same
    /// last-update time, the better-ranked one.
    fn replaces(&self, rank: &[RankValue], last_update_time: u64, existing: &Candidate) -> bool {
        if last_update_time != existing.last_update_time {
            return last_update_time > existing.last_update_time;
        }
        rank_cmp(rank, &existing.rank.0, &self.keys) == Ordering::Less
    }

    fn rebuild_heap(&mut self) {
        let keys = self.keys.clone();
        self.worst_first = self
            .by_digest
            .iter()
            .map(|(digest, candidate)| HeapKey {
                rank: candidate.rank.clone(),
                digest: *digest,
                keys: keys.clone(),
            })
            .collect();
    }
}

/// A retained record, its pre-extracted order key and its last-update time.
struct Candidate {
    record: Record,
    rank: Rank,
    last_update_time: u64,
}

/// Heap element used to select the next record to evict.
struct HeapKey {
    rank: Rank,
    digest: [u8; 20],
    keys: Arc<[OrderBy]>,
}

impl HeapKey {
    /// Compares candidates in best-first order.
    fn best_cmp(&self, other: &Self) -> Ordering {
        best_cmp(
            (&self.rank.0, &self.digest),
            (&other.rank.0, &other.digest),
            &self.keys,
        )
    }
}

impl PartialEq for HeapKey {
    fn eq(&self, other: &Self) -> bool {
        self.best_cmp(other) == Ordering::Equal
    }
}

impl Eq for HeapKey {}

impl PartialOrd for HeapKey {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for HeapKey {
    fn cmp(&self, other: &Self) -> Ordering {
        self.best_cmp(other)
    }
}

/// The order the accumulator ranks by. The heap that picks the next record
/// to evict and the final sort both need it to be a total order: a
/// comparison that disagrees with itself evicts the wrong record, with no
/// error. The values of one key are of the type the statement declares for
/// it, or NIL (`RankValue::from_value`), which is what the proofs draw.
#[cfg(kani)]
mod proofs {
    use super::*;

    fn any_direction() -> Order {
        if kani::any() {
            Order::Asc
        } else {
            Order::Desc
        }
    }

    /// A value of a key of this type: NIL, or a value of the type. Bytes are
    /// drawn up to two bytes long.
    fn any_rank(order_type: OrderByType) -> RankValue {
        if kani::any() {
            return RankValue::Nil;
        }
        match order_type {
            OrderByType::Integer => RankValue::Integer(kani::any()),
            OrderByType::Double => RankValue::Double(kani::any()),
            OrderByType::Bytes => {
                let bytes: [u8; 2] = kani::any();
                let len: usize = kani::any();
                kani::assume(len <= 2);
                RankValue::Bytes(bytes[..len].to_vec())
            }
        }
    }

    fn total(order_type: OrderByType) {
        let direction = any_direction();
        let (a, b, c) = (any_rank(order_type), any_rank(order_type), any_rank(order_type));
        let cmp = |x: &RankValue, y: &RankValue| key_cmp(x, y, direction);
        // A value ranks with itself, and two values rank one way.
        assert_eq!(cmp(&a, &a), Ordering::Equal);
        assert_eq!(cmp(&a, &b), cmp(&b, &a).reverse());
        // Ranks follow one another.
        if cmp(&a, &b) != Ordering::Greater && cmp(&b, &c) != Ordering::Greater {
            assert!(cmp(&a, &c) != Ordering::Greater);
            if cmp(&a, &b) == Ordering::Less || cmp(&b, &c) == Ordering::Less {
                assert_eq!(cmp(&a, &c), Ordering::Less);
            }
        }
    }

    /// The integers of a key are in one order, in both directions, NIL
    /// among them.
    #[kani::proof]
    #[kani::unwind(4)]
    fn the_integers_of_a_key_are_in_one_order() {
        total(OrderByType::Integer);
    }

    /// The same for doubles: NaN, the infinities and the two zeros among
    /// them.
    #[kani::proof]
    #[kani::unwind(4)]
    fn the_doubles_of_a_key_are_in_one_order() {
        total(OrderByType::Double);
    }

    /// The same for bytes.
    #[kani::proof]
    #[kani::unwind(4)]
    fn the_bytes_of_a_key_are_in_one_order() {
        total(OrderByType::Bytes);
    }

    /// NIL ranks after every value in both directions, and the direction
    /// turns the order of two values around and nothing else.
    #[kani::proof]
    #[kani::unwind(4)]
    fn nil_is_last_and_the_direction_turns_the_values_around() {
        let order_type = if kani::any() { OrderByType::Integer } else { OrderByType::Double };
        let (a, b) = (any_rank(order_type), any_rank(order_type));
        kani::assume(a != RankValue::Nil);
        assert_eq!(key_cmp(&RankValue::Nil, &a, Order::Asc), Ordering::Greater);
        assert_eq!(key_cmp(&RankValue::Nil, &a, Order::Desc), Ordering::Greater);
        assert_eq!(key_cmp(&a, &RankValue::Nil, Order::Asc), Ordering::Less);
        assert_eq!(key_cmp(&a, &RankValue::Nil, Order::Desc), Ordering::Less);
        if b != RankValue::Nil {
            assert_eq!(key_cmp(&a, &b, Order::Asc), key_cmp(&a, &b, Order::Desc).reverse());
        }
    }

    /// A double ranks as its number: smaller first when ascending, the two
    /// zeros together, NaN after every number.
    #[kani::proof]
    #[kani::unwind(4)]
    fn a_double_ranks_as_its_number() {
        let (x, y): (f64, f64) = (kani::any(), kani::any());
        let cmp = key_cmp(&RankValue::Double(x), &RankValue::Double(y), Order::Asc);
        if x < y {
            assert_eq!(cmp, Ordering::Less);
        }
        if x == y {
            assert_eq!(cmp, Ordering::Equal);
        }
        if y.is_nan() && !x.is_nan() {
            assert_eq!(cmp, Ordering::Less);
        }
    }

    /// With two keys the second decides only between ranks the first holds
    /// equal, and two records never rank the same: the digest decides last.
    #[kani::proof]
    #[kani::unwind(22)]
    fn two_records_never_rank_the_same() {
        let keys = [
            OrderBy { bin_name: String::new(), order_type: OrderByType::Integer, direction: any_direction() },
            OrderBy { bin_name: String::new(), order_type: OrderByType::Double, direction: any_direction() },
        ];
        let a = [any_rank(OrderByType::Integer), any_rank(OrderByType::Double)];
        let b = [any_rank(OrderByType::Integer), any_rank(OrderByType::Double)];
        let first = key_cmp(&a[0], &b[0], keys[0].direction);
        let ranks = rank_cmp(&a, &b, &keys);
        if first == Ordering::Equal {
            assert_eq!(ranks, key_cmp(&a[1], &b[1], keys[1].direction));
        } else {
            assert_eq!(ranks, first);
        }
        assert_eq!(ranks, rank_cmp(&b, &a, &keys).reverse());

        let (da, db): ([u8; 20], [u8; 20]) = (kani::any(), kani::any());
        let best = best_cmp((&a, &da), (&b, &db), &keys);
        assert_eq!(best, best_cmp((&b, &db), (&a, &da), &keys).reverse());
        assert_eq!(best == Ordering::Equal, ranks == Ordering::Equal && da == db);
    }
}

/// Synthesizes a map key for a record without a digest.
#[cfg(test)]
fn fallback_key(record: &Record) -> [u8; 20] {
    use std::hash::{Hash, Hasher};
    let mut hasher = std::collections::hash_map::DefaultHasher::new();
    record.generation.hash(&mut hasher);
    for (k, v) in &record.bins {
        k.hash(&mut hasher);
        format!("{v}").hash(&mut hasher);
    }
    let h = hasher.finish().to_le_bytes();
    let mut digest = [0xffu8; 20];
    digest[..8].copy_from_slice(&h);
    digest
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{IndexMap, Key};

    fn key_with_digest(byte: u8) -> Key {
        Key {
            namespace: "ns".to_string(),
            set_name: "set".to_string(),
            user_key: None,
            digest: [byte; 20],
        }
    }

    fn record(digest_byte: u8, bins: &[(&str, Value)]) -> Record {
        let mut map = IndexMap::new();
        for (name, value) in bins {
            map.insert((*name).to_string(), value.clone());
        }
        Record::new(Some(key_with_digest(digest_byte)), map, None, 1, 0)
    }

    fn score(digest_byte: u8, score: i64) -> Record {
        record(digest_byte, &[("score", Value::Int(score))])
    }

    fn key(bin: &str, order_type: OrderByType, direction: Order) -> OrderBy {
        OrderBy {
            bin_name: bin.to_string(),
            order_type,
            direction,
        }
    }

    fn by_score(direction: Order) -> Vec<OrderBy> {
        vec![key("score", OrderByType::Integer, direction)]
    }

    /// Merges records that all carry the same last-update time.
    fn merge(keys: Vec<OrderBy>, limit: usize, records: Vec<Record>) -> Vec<Record> {
        merge_with_lut(keys, limit, records.into_iter().map(|r| (r, 0)).collect())
    }

    fn merge_with_lut(keys: Vec<OrderBy>, limit: usize, records: Vec<(Record, u64)>) -> Vec<Record> {
        let mut accumulator = TopKAccumulator::new(keys, limit);
        for (record, lut) in records {
            accumulator.accept(record, lut);
        }
        accumulator.take_results()
    }

    fn digest_of(record: &Record) -> u8 {
        record.key.as_ref().unwrap().digest[0]
    }

    fn digests(records: &[Record]) -> Vec<u8> {
        records.iter().map(digest_of).collect()
    }

    #[test]
    fn a_row_that_is_not_retained_never_has_its_record_built() {
        let keys = by_score(Order::Desc);
        let mut accumulator = TopKAccumulator::new(keys.clone(), 1);
        accumulator.accept(score(1, 9), 0);

        let worse = score(2, 3);
        let rank = Rank::extract(&worse, &keys);
        let mut built = false;
        accumulator
            .offer([2; 20], &rank.0, 0, || {
                built = true;
                Ok(worse)
            })
            .unwrap();
        assert!(!built, "a row ranked below the retained set is dropped unbuilt");

        let better = score(3, 12);
        let rank = Rank::extract(&better, &keys);
        let mut built = false;
        accumulator
            .offer([3; 20], &rank.0, 0, || {
                built = true;
                Ok(better)
            })
            .unwrap();
        assert!(built);
        assert_eq!(digests(&accumulator.take_results()), vec![3]);
    }

    #[test]
    fn digests_that_share_leading_bytes_stay_distinct() {
        let mut first = key_with_digest(7);
        let mut second = key_with_digest(7);
        first.digest[19] = 1;
        second.digest[19] = 2;
        let row = |key: Key, value: i64| {
            let mut bins = IndexMap::new();
            bins.insert("score".to_string(), Value::Int(value));
            Record::new(Some(key), bins, None, 0, 0)
        };

        let merged = merge(by_score(Order::Desc), 10, vec![row(first, 1), row(second, 2)]);
        assert_eq!(merged.len(), 2);
    }

    #[test]
    fn nil_ranks_last_in_both_directions() {
        for direction in [Order::Asc, Order::Desc] {
            let with_value = score(1, 5);
            let missing_bin = record(2, &[]);
            let wrong_type = record(3, &[("score", Value::String("oops".into()))]);

            let merged = merge(by_score(direction), 10, vec![missing_bin, wrong_type, with_value]);
            assert_eq!(merged.len(), 3);
            assert_eq!(
                digest_of(&merged[0]),
                1,
                "non-NIL must sort before NIL for direction {direction:?}"
            );
        }
    }

    #[test]
    fn descending_orders_largest_first() {
        let merged = merge(by_score(Order::Desc), 10, vec![score(1, 1), score(2, 9), score(3, 5)]);
        assert_eq!(digests(&merged), vec![2, 3, 1]);
    }

    #[test]
    fn ascending_orders_smallest_first() {
        let merged = merge(by_score(Order::Asc), 10, vec![score(2, 9), score(1, 1)]);
        assert_eq!(digests(&merged), vec![1, 2]);
    }

    #[test]
    fn ties_break_by_digest_ascending() {
        let merged = merge(by_score(Order::Desc), 10, vec![score(9, 5), score(1, 5)]);
        assert_eq!(digests(&merged), vec![1, 9]);
    }

    #[test]
    fn dedup_keeps_the_later_updated_copy_even_if_worse_ranked() {
        let merged = merge_with_lut(
            by_score(Order::Desc),
            10,
            vec![(score(1, 9), 100), (score(1, 1), 200)],
        );
        assert_eq!(merged.len(), 1);
        assert_eq!(merged[0].bins["score"], Value::Int(1));
    }

    #[test]
    fn dedup_ignores_an_earlier_updated_copy() {
        let merged = merge_with_lut(
            by_score(Order::Desc),
            10,
            vec![(score(1, 1), 200), (score(1, 9), 100)],
        );
        assert_eq!(merged.len(), 1);
        assert_eq!(merged[0].bins["score"], Value::Int(1));
    }

    #[test]
    fn dedup_falls_back_to_rank_when_last_update_time_ties() {
        let merged = merge(by_score(Order::Desc), 10, vec![score(1, 1), score(1, 9)]);
        assert_eq!(merged.len(), 1);
        assert_eq!(merged[0].bins["score"], Value::Int(9));

        let merged = merge(by_score(Order::Desc), 10, vec![score(1, 9), score(1, 1)]);
        assert_eq!(merged[0].bins["score"], Value::Int(9));
    }

    #[test]
    fn dedup_is_order_independent_for_racing_duplicate_digests() {
        let candidates = [
            (score(7, 100), 1), // oldest, best rank
            (score(7, 1), 3),   // newest, worst rank -> must win
            (score(7, 50), 2),
        ];
        for perm in permutations(&candidates) {
            let merged = merge_with_lut(by_score(Order::Desc), 10, perm);
            assert_eq!(merged.len(), 1);
            assert_eq!(
                merged[0].bins["score"],
                Value::Int(1),
                "the latest copy must win whatever the arrival order"
            );
        }
    }

    #[test]
    fn a_candidate_that_cannot_place_is_skipped_without_disturbing_the_heap() {
        let mut accumulator = TopKAccumulator::new(by_score(Order::Desc), 2);
        accumulator.accept(score(1, 10), 0);
        accumulator.accept(score(2, 20), 0);
        accumulator.accept(score(3, 5), 0); // worse than both: skipped
        assert_eq!(accumulator.by_digest.len(), 2);
        assert!(!accumulator.by_digest.contains_key(&[3; 20]));
        accumulator.accept(score(4, 15), 0); // displaces 10
        assert_eq!(digests(&accumulator.take_results()), vec![2, 4]);
    }

    #[test]
    fn second_key_breaks_ties_in_its_own_direction() {
        let keys = vec![
            key("score", OrderByType::Integer, Order::Desc),
            key("name", OrderByType::Bytes, Order::Asc),
        ];
        let rec = |d: u8, s: i64, n: &str| {
            record(d, &[("score", Value::Int(s)), ("name", Value::Blob(n.as_bytes().to_vec()))])
        };
        let merged = merge(
            keys,
            10,
            vec![rec(1, 5, "zed"), rec(2, 5, "amy"), rec(3, 7, "zed"), rec(4, 5, "amy")],
        );
        // 7 first; then the 5s by name ascending, then digest.
        assert_eq!(digests(&merged), vec![3, 2, 4, 1]);
    }

    #[test]
    fn second_key_nil_ranks_last_among_equal_first_keys() {
        let keys = vec![
            key("score", OrderByType::Integer, Order::Asc),
            key("name", OrderByType::Bytes, Order::Desc),
        ];
        let merged = merge(
            keys,
            10,
            vec![
                score(1, 5),
                record(2, &[("score", Value::Int(5)), ("name", Value::Blob(b"a".to_vec()))]),
            ],
        );
        assert_eq!(digests(&merged), vec![2, 1]);
    }

    #[test]
    fn nan_sorts_after_every_finite_double_in_natural_order() {
        let keys = |direction| vec![key("score", OrderByType::Double, direction)];
        let finite = || record(1, &[("score", Value::from(5.0))]);
        let negative_nan = || {
            record(
                2,
                &[("score", Value::from(f64::from_bits(0xfff8_0000_0000_0000)))],
            )
        };

        let merged = merge(keys(Order::Asc), 10, vec![negative_nan(), finite()]);
        assert_eq!(digests(&merged), vec![1, 2]);
        // NaN is the natural maximum, so descending puts it first.
        let merged = merge(keys(Order::Desc), 10, vec![finite(), negative_nan()]);
        assert_eq!(digests(&merged), vec![2, 1]);
    }

    #[test]
    fn negative_zero_equals_zero_and_the_digest_decides() {
        let keys = vec![key("score", OrderByType::Double, Order::Asc)];
        let positive = record(9, &[("score", Value::from(0.0))]);
        let negative = record(1, &[("score", Value::from(-0.0))]);
        let merged = merge(keys.clone(), 10, vec![positive, negative]);
        assert_eq!(digests(&merged), vec![1, 9]);

        let positive = record(1, &[("score", Value::from(0.0))]);
        let negative = record(9, &[("score", Value::from(-0.0))]);
        let merged = merge(keys, 10, vec![negative, positive]);
        assert_eq!(digests(&merged), vec![1, 9]);
    }

    #[test]
    fn bytes_compare_lexicographically() {
        let keys = vec![key("b", OrderByType::Bytes, Order::Asc)];
        let a = record(1, &[("b", Value::Blob(vec![2, 0]))]);
        let b = record(2, &[("b", Value::Blob(vec![1, 0, 0]))]);
        let merged = merge(keys, 10, vec![a, b]);
        assert_eq!(digests(&merged), vec![2, 1]);
    }

    #[test]
    fn truncates_to_limit_across_arrivals() {
        let records: Vec<Record> = (0..5).map(|i| score(i, i64::from(i))).collect();
        let merged = merge(by_score(Order::Desc), 2, records);
        assert_eq!(merged.len(), 2);
        assert_eq!(merged[0].bins["score"], Value::Int(4));
        assert_eq!(merged[1].bins["score"], Value::Int(3));
    }

    #[test]
    fn heap_eviction_boundary_k_minus_1_k_k_plus_1() {
        for (n, k) in [(4usize, 5usize), (5, 5), (6, 5)] {
            let records: Vec<Record> = (0..n).map(|i| score(i as u8, i as i64)).collect();
            let merged = merge(by_score(Order::Desc), k, records);
            assert_eq!(merged.len(), n.min(k));
            for pair in merged.windows(2) {
                assert!(pair[0].bins["score"] >= pair[1].bins["score"]);
            }
        }
    }

    /// One arrival of the walk below: the digest, the score and the
    /// last-update time of a row.
    type Arrival = (u8, i64, u64);

    /// What the accumulator holds after these arrivals, best first, with the
    /// heap checked against the map after every one of them: the heap picks
    /// the record to evict, so a heap that has fallen behind the map evicts
    /// the wrong one.
    fn walk(direction: Order, limit: usize, arrivals: &[Arrival]) -> Vec<(u8, i64)> {
        let keys = by_score(direction);
        let mut accumulator = TopKAccumulator::new(keys.clone(), limit);
        for &(digest, value, lut) in arrivals {
            accumulator.accept(score(digest, value), lut);
            assert_eq!(accumulator.worst_first.len(), accumulator.by_digest.len(), "{arrivals:?}");
            let worst = accumulator
                .by_digest
                .iter()
                .max_by(|a, b| best_cmp((&a.1.rank.0, a.0), (&b.1.rank.0, b.0), &keys))
                .map(|(digest, _)| *digest);
            assert_eq!(accumulator.worst_first.peek().map(|key| key.digest), worst, "{arrivals:?}");
        }
        accumulator
            .take_results()
            .iter()
            .map(|record| match record.bins["score"] {
                Value::Int(value) => (digest_of(record), value),
                ref other => panic!("a score is an integer: {other:?}"),
            })
            .collect()
    }

    /// The rows in the order of the statement: the score in its direction,
    /// then the digest.
    fn in_order(direction: Order, rows: &mut [(u8, i64)]) {
        rows.sort_by(|a, b| {
            let by_score = match direction {
                Order::Asc => a.1.cmp(&b.1),
                Order::Desc => b.1.cmp(&a.1),
            };
            by_score.then(a.0.cmp(&b.0))
        });
    }

    /// Every sequence of up to four rows over three records, three scores and
    /// two last-update times, in both directions, for every limit up to three.
    ///
    /// Whatever arrives, the answer has as many rows as the limit allows, no
    /// record twice, the rows in order, and every row is one that arrived.
    /// Two cases have one right answer, and the accumulator gives it:
    /// with no record sent twice, the best rows; and with a limit that holds
    /// every record, the latest copy of each (the better ranked of two copies
    /// of the same time).
    #[test]
    fn every_short_run_of_rows_ends_in_a_well_formed_answer() {
        let rows: Vec<Arrival> = (1..=3u8)
            .flat_map(|digest| (0..3i64).flat_map(move |value| (0..2u64).map(move |lut| (digest, value, lut))))
            .collect();
        let mut runs: Vec<Vec<Arrival>> = vec![Vec::new()];
        let mut last = runs.clone();
        for _ in 0..4 {
            last = last
                .iter()
                .flat_map(|run| rows.iter().map(move |row| [run.as_slice(), &[*row]].concat()))
                .collect();
            runs.extend(last.iter().cloned());
        }

        for direction in [Order::Asc, Order::Desc] {
            for limit in 1..=3usize {
                for run in &runs {
                    let answer = walk(direction, limit, run);

                    let mut records: Vec<u8> = run.iter().map(|row| row.0).collect();
                    records.sort_unstable();
                    records.dedup();
                    assert_eq!(answer.len(), limit.min(records.len()), "{direction:?} {limit} {run:?}");
                    let mut answered: Vec<u8> = answer.iter().map(|row| row.0).collect();
                    answered.sort_unstable();
                    answered.dedup();
                    assert_eq!(answered.len(), answer.len(), "a record twice: {direction:?} {limit} {run:?}");
                    let mut sorted = answer.clone();
                    in_order(direction, &mut sorted);
                    assert_eq!(answer, sorted, "out of order: {direction:?} {limit} {run:?}");
                    for row in &answer {
                        assert!(
                            run.iter().any(|arrived| (arrived.0, arrived.1) == *row),
                            "a row that never arrived: {direction:?} {limit} {run:?}"
                        );
                    }

                    if records.len() == run.len() {
                        let mut best: Vec<(u8, i64)> = run.iter().map(|row| (row.0, row.1)).collect();
                        in_order(direction, &mut best);
                        best.truncate(limit);
                        assert_eq!(answer, best, "not the best rows: {direction:?} {limit} {run:?}");
                    }
                    if records.len() <= limit {
                        let mut latest: Vec<(u8, i64)> = records
                            .iter()
                            .map(|digest| {
                                let copies = run.iter().filter(|row| row.0 == *digest);
                                let newest = copies.clone().map(|row| row.2).max().unwrap();
                                let mut of_that_time: Vec<(u8, i64)> =
                                    copies.filter(|row| row.2 == newest).map(|row| (row.0, row.1)).collect();
                                in_order(direction, &mut of_that_time);
                                of_that_time[0]
                            })
                            .collect();
                        in_order(direction, &mut latest);
                        assert_eq!(answer, latest, "not the latest copies: {direction:?} {limit} {run:?}");
                    }
                }
            }
        }
    }

    fn permutations(items: &[(Record, u64)]) -> Vec<Vec<(Record, u64)>> {
        fn helper(
            remaining: Vec<(Record, u64)>,
            acc: &mut Vec<(Record, u64)>,
            out: &mut Vec<Vec<(Record, u64)>>,
        ) {
            if remaining.is_empty() {
                out.push(acc.clone());
                return;
            }
            for i in 0..remaining.len() {
                let mut rest = remaining.clone();
                let item = rest.remove(i);
                acc.push(item);
                helper(rest, acc, out);
                acc.pop();
            }
        }
        let mut out = Vec::new();
        helper(items.to_vec(), &mut Vec::new(), &mut out);
        out
    }
}
