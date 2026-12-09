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

//! Per-cluster tiered buffer pool for large command buffers.
//!
//! Port of the Go client's `types/pool.TieredBufferPool`: buffers are kept
//! in power-of-two size classes between [`DEFAULT_MIN_POOLED_SIZE`] and
//! [`DEFAULT_MAX_POOLED_SIZE`] (sizing configurable per client through
//! `ClientPolicy::buffer_pool_*`); requests above the maximum are freshly
//! allocated and never retained, and only exact power-of-two capacities
//! are accepted back. Each `Cluster` owns its own pool (shared by all of
//! that client's connections), so clients are fully isolated from each
//! other.
//!
//! Go gets eviction for free: `sync.Pool` contents age out across garbage
//! collector cycles, so big idle buffers are reclaimed automatically. Rust
//! has no GC, so this pool replicates the same *victim cache* mechanism
//! explicitly: each tier holds a `current` and a `victim` generation, and
//! [`age_if_due`] — driven by the cluster tend loop — periodically drops
//! the victim generation and demotes `current` into it. A buffer that
//! keeps being reused migrates back into `current` and lives on; a buffer
//! from a one-off burst survives at most one aging interval after its last
//! use. Unlike `sync.Pool`, retention is strictly bounded: each tier caps
//! its slot count, giving a hard worst-case footprint regardless of load.
//! When the owning cluster is dropped, its pool (and everything retained
//! in it) is freed with it.

use std::sync::Arc;
use std::time::Duration;

use crate::net::sync::{self, AtomicU64, Mutex, Ordering};

use crate::policy::ClientPolicy;

/// Default smallest pooled buffer (the Go client's `MinBufferSize`).
/// Configurable via `ClientPolicy::buffer_pool_min_size`.
pub const DEFAULT_MIN_POOLED_SIZE: usize = 8 * 1024;

/// Default largest pooled buffer (the Go client's `PoolCutOffBufferSize`);
/// larger buffers are allocated fresh and dropped on return. Configurable
/// via `ClientPolicy::buffer_pool_max_size`.
pub const DEFAULT_MAX_POOLED_SIZE: usize = 1024 * 1024;

/// Default per-tier retention budget in bytes; each tier keeps at most
/// `tier_bytes / tier_size` buffers (clamped to [2, 64]). Configurable via
/// `ClientPolicy::buffer_pool_tier_bytes`.
pub const DEFAULT_PER_TIER_BYTES: usize = 4 * 1024 * 1024;

/// How often the victim generation is dropped. Two intervals of disuse
/// therefore reclaim a buffer completely.
const AGE_INTERVAL: Duration = Duration::from_secs(30);

/// What the pool keeps: a buffer with a capacity, that can be emptied.
/// `Vec<u8>` everywhere but in the proofs, which keep a buffer that owns no
/// memory (Kani does not finish on vectors of vectors).
trait Pooled {
    fn with_capacity(capacity: usize) -> Self;
    fn capacity(&self) -> usize;
    fn clear(&mut self);
}

impl Pooled for Vec<u8> {
    fn with_capacity(capacity: usize) -> Self {
        Self::with_capacity(capacity)
    }

    fn capacity(&self) -> usize {
        self.capacity()
    }

    fn clear(&mut self) {
        self.clear();
    }
}

/// One power-of-two size class with its two generations.
struct Tier<B> {
    size: usize,
    max_slots: usize,
    generations: Mutex<Generations<B>>,
}

struct Generations<B> {
    /// Buffers used (or returned) since the last aging pass.
    current: Vec<B>,
    /// Buffers that were `current` one aging pass ago; freed on the next.
    victim: Vec<B>,
}

impl<B> Generations<B> {
    /// Room for a class's slots in either generation, taken once: nothing
    /// is allocated or freed for the lists themselves after this.
    fn with_slots(slots: usize) -> Self {
        Self {
            current: Vec::with_capacity(slots),
            victim: Vec::with_capacity(slots),
        }
    }
}

impl std::fmt::Debug for TieredBufferPool {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("TieredBufferPool")
            .field("min", &self.tiers.min)
            .field("max", &self.tiers.max)
            .field("tiers", &self.tiers.tiers.len())
            .field("retained_bytes", &self.retained_bytes())
            .finish_non_exhaustive()
    }
}

/// The size classes and what they retain: everything about the pool but
/// the clock. Kept apart so that it can be checked without one
/// (`proofs` below).
struct Tiers<B = Vec<u8>> {
    min: usize,
    max: usize,
    tiers: Vec<Tier<B>>,
}

impl<B: Pooled> Tiers<B> {
    fn new(min: usize, max: usize, tier_bytes: usize) -> Self {
        assert!(min.is_power_of_two() && max.is_power_of_two() && min <= max && tier_bytes > 0);
        let classes = (max.ilog2() - min.ilog2() + 1) as usize;
        let mut tiers = Vec::with_capacity(classes);
        let mut size = min;
        loop {
            let max_slots = (tier_bytes / size).clamp(2, 64);
            tiers.push(Tier {
                size,
                max_slots,
                generations: Mutex::new(Generations::with_slots(max_slots)),
            });
            // Stop on the last class, not past it: doubling the largest
            // power of two wraps to zero.
            if size >= max {
                break;
            }
            size <<= 1;
        }
        Self { min, max, tiers }
    }

    /// Tier index for a buffer of `size` bytes, or None outside the range.
    fn tier_index(&self, size: usize) -> Option<usize> {
        if size > self.max {
            return None;
        }
        let class = size.max(self.min).next_power_of_two();
        Some((class.ilog2() - self.min.ilog2()) as usize)
    }

    fn get(&self, size: usize) -> B {
        let Some(idx) = self.tier_index(size) else {
            return B::with_capacity(size);
        };
        let tier = &self.tiers[idx];
        let reused = {
            let mut generations = sync::lock(&tier.generations);
            generations
                .current
                .pop()
                .or_else(|| generations.victim.pop())
        };
        reused.unwrap_or_else(|| B::with_capacity(tier.size))
    }

    fn put(&self, mut buf: B) {
        let capacity = buf.capacity();
        if !capacity.is_power_of_two() || capacity < self.min || capacity > self.max {
            return;
        }
        let Some(idx) = self.tier_index(capacity) else {
            return;
        };
        buf.clear();
        let tier = &self.tiers[idx];
        let mut generations = sync::lock(&tier.generations);
        if generations.current.len() + generations.victim.len() < tier.max_slots {
            generations.current.push(buf);
        }
    }

    fn age(&self) {
        for tier in &self.tiers {
            let mut generations = sync::lock(&tier.generations);
            let generations = &mut *generations;
            generations.victim.clear();
            std::mem::swap(&mut generations.current, &mut generations.victim);
        }
    }

    fn retained_bytes(&self) -> usize {
        self.tiers
            .iter()
            .map(|t| {
                let generations = sync::lock(&t.generations);
                (generations.current.len() + generations.victim.len()) * t.size
            })
            .sum()
    }
}

/// Lets one aging pass through per [`AGE_INTERVAL`], whoever asks and
/// however often. Times are [`sync::now_ms`]'s.
struct AgeThrottle {
    last_age_ms: AtomicU64,
}

impl AgeThrottle {
    /// The first pass is due an interval after `now_ms`.
    // Not `const`: loom's atomics are not made in a `const fn`.
    #[allow(clippy::missing_const_for_fn)]
    fn new(now_ms: u64) -> Self {
        Self {
            last_age_ms: AtomicU64::new(now_ms),
        }
    }

    /// Whether the caller is to run an aging pass now. Of the callers that
    /// find a pass due at once, one is told yes.
    fn due(&self, now_ms: u64) -> bool {
        let last = self.last_age_ms.load(Ordering::Relaxed);
        if now_ms.saturating_sub(last) < AGE_INTERVAL.as_millis() as u64 {
            return false;
        }
        self.last_age_ms
            .compare_exchange(last, now_ms, Ordering::Relaxed, Ordering::Relaxed)
            .is_ok()
    }
}

pub struct TieredBufferPool {
    tiers: Tiers,
    throttle: AgeThrottle,
}

impl TieredBufferPool {
    /// The owning cluster's pool, sized from its client policy; `None`
    /// when pooling is disabled.
    pub fn from_policy(policy: &ClientPolicy) -> Option<Arc<Self>> {
        policy.use_buffer_pool.then(|| {
            Arc::new(Self::new(
                policy.buffer_pool_min_size,
                policy.buffer_pool_max_size,
                policy.buffer_pool_tier_bytes,
            ))
        })
    }

    fn new(min: usize, max: usize, tier_bytes: usize) -> Self {
        TieredBufferPool {
            tiers: Tiers::new(min, max, tier_bytes),
            throttle: AgeThrottle::new(sync::now_ms()),
        }
    }

    /// Return a buffer with `len == 0` and `capacity >= size`. Pooled
    /// buffers always have exact power-of-two capacities; requests above
    /// the pooled maximum get a fresh, never-retained allocation.
    pub(crate) fn get(&self, size: usize) -> Vec<u8> {
        self.tiers.get(size)
    }

    /// Give a buffer back. Only exact power-of-two capacities within the
    /// pooled range are retained (and only while the tier has free slots);
    /// everything else is simply dropped, like the Go implementation.
    pub(crate) fn put(&self, buf: Vec<u8>) {
        self.tiers.put(buf);
    }

    /// Run an aging pass if [`AGE_INTERVAL`] has elapsed since the last
    /// one. Called from the owning cluster's tend loop; the CAS throttle
    /// keeps the cadence independent of the tend frequency.
    pub fn age_if_due(&self) {
        if self.throttle.due(sync::now_ms()) {
            self.age();
        }
    }

    /// One aging pass: free the victim generation, demote `current`.
    pub(crate) fn age(&self) {
        self.tiers.age();
    }

    /// Bytes currently retained across all tiers (diagnostics/tests).
    #[allow(dead_code)]
    pub(crate) fn retained_bytes(&self) -> usize {
        self.tiers.retained_bytes()
    }
}

#[cfg(all(test, not(aerospike_loom)))]
mod tests {
    use super::*;

    fn pool() -> TieredBufferPool {
        TieredBufferPool::new(8 * 1024, 1024 * 1024, DEFAULT_PER_TIER_BYTES)
    }

    #[test]
    fn size_classes() {
        let p = pool();
        assert_eq!(p.get(1).capacity(), 8 * 1024); // clamped up to min
        assert_eq!(p.get(8 * 1024).capacity(), 8 * 1024);
        assert_eq!(p.get(8 * 1024 + 1).capacity(), 16 * 1024);
        assert_eq!(p.get(9_000).capacity(), 16 * 1024);
        assert_eq!(p.get(1024 * 1024).capacity(), 1024 * 1024);
        // Above the cutoff: exact-size fresh allocation.
        assert_eq!(p.get(2 * 1024 * 1024).capacity(), 2 * 1024 * 1024);
    }

    #[test]
    fn reuses_returned_buffers() {
        let p = pool();
        let buf = p.get(100_000);
        assert_eq!(buf.capacity(), 128 * 1024);
        let ptr = buf.as_ptr();
        p.put(buf);
        let again = p.get(100_000);
        assert_eq!(again.as_ptr(), ptr, "expected the same allocation back");
        assert_eq!(again.len(), 0, "pooled buffers come back empty");
    }

    #[test]
    fn oversized_and_odd_capacities_are_dropped() {
        let p = pool();
        // Over the cutoff: never retained. (No pointer check — the
        // allocator may legitimately hand the same block back for the
        // fresh allocation.)
        let big = p.get(2 * 1024 * 1024);
        p.put(big);
        assert_eq!(p.retained_bytes(), 0);

        // Non-power-of-two capacity: dropped.
        p.put(Vec::with_capacity(10_000));
        assert_eq!(p.retained_bytes(), 0);

        // Below the minimum: dropped.
        p.put(Vec::with_capacity(1024));
        assert_eq!(p.retained_bytes(), 0);
    }

    #[test]
    fn tier_capacity_is_bounded() {
        let p = pool();
        // 1 MiB tier keeps at most PER_TIER_BYTES / 1 MiB = 4 buffers.
        for _ in 0..10 {
            p.put(Vec::with_capacity(1024 * 1024));
        }
        assert_eq!(p.retained_bytes(), 4 * 1024 * 1024);
    }

    #[test]
    fn aging_uses_a_victim_generation() {
        let p = pool();
        let buf = p.get(64 * 1024);
        let ptr = buf.as_ptr();
        p.put(buf);

        // One aging pass: buffer moves to the victim generation but is
        // still reusable.
        p.age();
        let survivor = p.get(64 * 1024);
        assert_eq!(survivor.as_ptr(), ptr);
        p.put(survivor);

        // Two consecutive passes without use: freed.
        p.age();
        p.age();
        assert_eq!(p.retained_bytes(), 0);
    }

    #[test]
    fn custom_tier_budget_bounds_slots() {
        // 64 KiB budget per tier.
        let p = TieredBufferPool::new(8 * 1024, 64 * 1024, 64 * 1024);
        // 64K tier: budget/size = 1, clamped up to 2 slots.
        for _ in 0..5 {
            p.put(Vec::with_capacity(64 * 1024));
        }
        assert_eq!(p.retained_bytes(), 2 * 64 * 1024);
        // 8K tier: budget/size = 8 slots.
        for _ in 0..20 {
            p.put(Vec::with_capacity(8 * 1024));
        }
        assert_eq!(p.retained_bytes(), 2 * 64 * 1024 + 8 * 8 * 1024);
    }

    #[test]
    fn age_if_due_is_throttled() {
        // A fresh pool ages at most once within the interval: repeated
        // calls must not run additional passes.
        let p = pool();
        let buf = p.get(64 * 1024);
        p.put(buf);
        p.age_if_due(); // may or may not run a pass, depending on timing
        let retained_after_first = p.retained_bytes();
        for _ in 0..100 {
            p.age_if_due();
        }
        // Without the throttle, 100 passes would have freed everything
        // through the victim generation.
        assert_eq!(p.retained_bytes(), retained_after_first);
    }

    /// The largest power of two is a size the policy accepts. Building the
    /// tiers must stop there: doubling the size past it wraps to zero, which
    /// the next tier's slot count then divided by.
    #[test]
    fn the_largest_size_class_builds() {
        let (done, built) = std::sync::mpsc::channel();
        std::thread::spawn(move || {
            let top = 1usize << (usize::BITS - 1);
            let p = TieredBufferPool::new(top >> 1, top, DEFAULT_PER_TIER_BYTES);
            let _ = done.send(p.tiers.tiers.len());
        });
        let tiers = built
            .recv_timeout(Duration::from_millis(250))
            .expect("building the tiers of the largest size class does not end");
        assert_eq!(tiers, 2);
    }

    /// What a pool of the default sizes can hold while idle: the bound the
    /// slots give, 64 buffers in each of the four classes up to 64 KiB and
    /// 4 MiB in each of the four above.
    #[test]
    fn the_default_pool_retains_at_most_23_and_a_half_mib() {
        let p = pool();
        let mut size = DEFAULT_MIN_POOLED_SIZE;
        while size <= DEFAULT_MAX_POOLED_SIZE {
            for _ in 0..100 {
                p.put(Vec::with_capacity(size));
            }
            size <<= 1;
        }
        let bound: usize = p.tiers.tiers.iter().map(|t| t.max_slots * t.size).sum();
        assert_eq!(p.retained_bytes(), bound);
        assert_eq!(bound, 23 * 1024 * 1024 + 512 * 1024);
    }

    #[test]
    fn from_policy_respects_the_toggle() {
        let mut policy = ClientPolicy::default();
        assert!(TieredBufferPool::from_policy(&policy).is_some());
        policy.use_buffer_pool = false;
        assert!(TieredBufferPool::from_policy(&policy).is_none());
    }
}

/// Every interleaving of a few threads, by loom: see `proofs/client/README.md` at
/// the workspace root. Run with `--cfg aerospike_loom`.
#[cfg(all(test, aerospike_loom))]
mod loom_tests {
    use super::*;
    use loom::sync::Arc;
    use loom::thread;

    const INTERVAL: u64 = AGE_INTERVAL.as_millis() as u64;

    /// B7. Callers that find a pass due at the same time: one of them is
    /// told to run it, whatever the order of their steps.
    fn one_pass_for(callers: usize) {
        loom::model(move || {
            let throttle = Arc::new(AgeThrottle::new(0));
            let handles: Vec<_> = (0..callers)
                .map(|_| {
                    let throttle = throttle.clone();
                    thread::spawn(move || throttle.due(INTERVAL))
                })
                .collect();
            let passes = handles
                .into_iter()
                .map(|h| usize::from(h.join().unwrap()))
                .sum::<usize>();
            assert_eq!(passes, 1);
        });
    }

    #[test]
    fn loom_two_callers_run_one_aging_pass() {
        one_pass_for(2);
    }

    #[test]
    fn loom_three_callers_run_one_aging_pass() {
        one_pass_for(3);
    }

    /// B7. Two callers a little apart in time, inside one interval: still
    /// one pass, whichever reads the clock first.
    #[test]
    fn loom_callers_at_different_times_run_one_aging_pass() {
        loom::model(|| {
            let throttle = Arc::new(AgeThrottle::new(0));
            let early = {
                let throttle = throttle.clone();
                thread::spawn(move || throttle.due(INTERVAL))
            };
            let late = {
                let throttle = throttle.clone();
                thread::spawn(move || throttle.due(INTERVAL + 1))
            };
            let passes = usize::from(early.join().unwrap()) + usize::from(late.join().unwrap());
            assert_eq!(passes, 1);
        });
    }

    /// B8. Buffers given back from several threads while another ages the
    /// pool and another takes from it: a class never holds more than its
    /// slots, at any point one can look.
    #[test]
    fn loom_a_class_stays_within_its_slots() {
        loom::model(|| {
            // One class of two slots.
            let tiers: Arc<Tiers> = Arc::new(Tiers::new(8, 8, 1));
            assert_eq!(tiers.tiers[0].max_slots, 2);
            // One slot is taken already, so the two givers race for the last.
            tiers.put(Vec::with_capacity(8));
            let givers: Vec<_> = (0..2)
                .map(|_| {
                    let tiers = tiers.clone();
                    thread::spawn(move || tiers.put(Vec::with_capacity(8)))
                })
                .collect();
            let ager = {
                let tiers = tiers.clone();
                thread::spawn(move || {
                    tiers.age();
                    assert!(tiers.retained_bytes() <= 16);
                    let taken = tiers.get(8);
                    assert!(taken.capacity() == 8 && taken.is_empty());
                })
            };
            assert!(tiers.retained_bytes() <= 16);
            for giver in givers {
                giver.join().unwrap();
            }
            ager.join().unwrap();
            assert!(tiers.retained_bytes() <= 16);
        });
    }
}

/// A pool of real buffers for the proofs of what leases from one
/// (`commands::buffer`): two size classes, 2 and 4 bytes, of two slots.
/// Kani does not finish on buffers of more bytes than a few.
#[cfg(kani)]
impl TieredBufferPool {
    pub(crate) fn for_proofs() -> Arc<Self> {
        let class = |size| Tier {
            size,
            max_slots: 2,
            generations: Mutex::new(Generations::with_slots(2)),
        };
        Arc::new(Self {
            tiers: Tiers {
                min: 2,
                max: 4,
                tiers: vec![class(2), class(4)],
            },
            throttle: AgeThrottle::new(0),
        })
    }

    /// Buffers held in the class of `size`, both generations.
    pub(crate) fn held(&self, size: usize) -> usize {
        let class = self.tiers.tier_index(size).unwrap();
        let generations = sync::lock(&self.tiers.tiers[class].generations);
        generations.current.len() + generations.victim.len()
    }
}

/// Proofs by Kani (`cargo kani`): see `proofs/client/README.md` at the workspace root.
///
/// The pool's own code runs, on a buffer that owns no memory ([`Token`]): a
/// capacity, a length, and a mark to know it by. A pool here is of two size
/// classes, 8 and 16 bytes, written out as a literal, since Kani does not
/// finish on tiers built by pushes; `Tiers::new` is proved apart to build
/// that shape (`new_builds_every_class`).
#[cfg(kani)]
mod proofs {
    use super::*;

    const SMALL: usize = 8;
    const LARGE: usize = 16;
    const SLOTS: usize = 2;
    /// The mark of a buffer the pool made.
    const FRESH: u8 = 0;

    #[derive(Clone, Copy, PartialEq, Eq)]
    struct Token {
        capacity: usize,
        len: usize,
        mark: u8,
    }

    impl Pooled for Token {
        fn with_capacity(capacity: usize) -> Self {
            Self {
                capacity,
                len: 0,
                mark: FRESH,
            }
        }

        fn capacity(&self) -> usize {
            self.capacity
        }

        fn clear(&mut self) {
            self.len = 0;
        }
    }

    /// A buffer a caller gives back: any bytes in it, known by `mark`.
    fn used(capacity: usize, mark: u8) -> Token {
        let len: usize = kani::any();
        kani::assume(len <= capacity);
        Token {
            capacity,
            len,
            mark,
        }
    }

    fn tier(size: usize, max_slots: usize) -> Tier<Token> {
        Tier {
            size,
            max_slots,
            generations: Mutex::new(Generations::with_slots(4)),
        }
    }

    /// Two classes of SLOTS slots each.
    fn two_classes() -> Tiers<Token> {
        Tiers {
            min: SMALL,
            max: LARGE,
            tiers: vec![tier(SMALL, SLOTS), tier(LARGE, SLOTS)],
        }
    }

    /// (buffers in the current generation, in the victim one) of a class.
    fn retained(t: &Tiers<Token>, class: usize) -> (usize, usize) {
        let generations = sync::lock(&t.tiers[class].generations);
        (generations.current.len(), generations.victim.len())
    }

    /// What holds of a pool between any two calls: a class holds no more
    /// buffers than its slots, and each one (any one asked about) is empty
    /// and of exactly the class's size.
    fn check_invariant(t: &Tiers<Token>) {
        for class in 0..2 {
            let tier = &t.tiers[class];
            let generations = sync::lock(&tier.generations);
            assert!(generations.current.len() + generations.victim.len() <= tier.max_slots);
            let i: usize = kani::any();
            if i < generations.current.len() {
                assert!(generations.current[i].capacity == tier.size);
                assert!(generations.current[i].len == 0);
            }
            if i < generations.victim.len() {
                assert!(generations.victim[i].capacity == tier.size);
                assert!(generations.victim[i].len == 0);
            }
        }
    }

    /// The states the proofs start from are states the invariant allows.
    #[kani::proof]
    #[kani::unwind(6)]
    fn any_pool_is_within_the_invariant() {
        check_invariant(&any_pool());
    }

    /// A pool in any state the invariant allows: each class holds any
    /// number of buffers in either generation, within its slots, each of
    /// the class's size and empty.
    fn any_class(size: usize) -> Tier<Token> {
        let mut generations = Generations::with_slots(4);
        for _ in 0..SLOTS {
            generations.current.push(Token { capacity: size, len: 0, mark: kani::any() });
            generations.victim.push(Token { capacity: size, len: 0, mark: kani::any() });
        }
        let current: usize = kani::any();
        let victim: usize = kani::any();
        kani::assume(current <= SLOTS && victim <= SLOTS - current);
        // SAFETY: shorter than what was pushed, of a type with nothing to drop.
        unsafe {
            generations.current.set_len(current);
            generations.victim.set_len(victim);
        }
        Tier {
            size,
            max_slots: SLOTS,
            generations: Mutex::new(generations),
        }
    }

    fn any_pool() -> Tiers<Token> {
        Tiers {
            min: SMALL,
            max: LARGE,
            tiers: vec![any_class(SMALL), any_class(LARGE)],
        }
    }

    /// B6. The constructor builds a class for every power of two from
    /// `1 << LOW` to `1 << HIGH`, each with the slots its budget gives it,
    /// whatever the budget, and nothing in it. The range is fixed in a
    /// harness (Kani does not finish on a symbolic one); the harnesses
    /// below take the default range, a single class, and ranges that end
    /// at the largest power of two, where doubling the size would wrap.
    fn new_builds<const LOW: u32, const HIGH: u32>() {
        let tier_bytes: usize = kani::any();
        kani::assume(tier_bytes > 0);
        let min = 1usize << LOW;
        let max = 1usize << HIGH;

        let t: Tiers<Token> = Tiers::new(min, max, tier_bytes);

        assert!(t.min == min && t.max == max);
        assert!(t.tiers.len() == (HIGH - LOW) as usize + 1);
        let i: usize = kani::any();
        kani::assume(i < t.tiers.len());
        assert!(t.tiers[i].size == min << i);
        assert!(t.tiers[i].max_slots == (tier_bytes / (min << i)).clamp(2, 64));
        assert!(retained(&t, i) == (0, 0));
    }

    #[kani::proof]
    #[kani::unwind(10)]
    fn new_builds_the_default_classes() {
        // 8 KiB to 1 MiB.
        new_builds::<13, 20>();
    }

    #[kani::proof]
    #[kani::unwind(10)]
    fn new_builds_one_class() {
        new_builds::<10, 10>();
    }

    #[kani::proof]
    #[kani::unwind(10)]
    fn new_builds_the_largest_class_alone() {
        new_builds::<63, 63>();
    }

    #[kani::proof]
    #[kani::unwind(10)]
    fn new_builds_up_to_the_largest_class() {
        new_builds::<60, 63>();
    }

    /// B1. For any range of classes and any size: no class for a size above
    /// the largest, and otherwise the smallest class that holds the size,
    /// which is one the constructor built.
    #[kani::proof]
    fn tier_index_is_the_smallest_class_that_fits() {
        let low: u32 = kani::any();
        let high: u32 = kani::any();
        kani::assume(low <= high && high < usize::BITS);
        let t: Tiers<Token> = Tiers {
            min: 1 << low,
            max: 1 << high,
            tiers: Vec::new(),
        };
        let size: usize = kani::any();

        match t.tier_index(size) {
            None => assert!(size > t.max),
            Some(i) => {
                assert!(size <= t.max);
                assert!(i <= (high - low) as usize);
                assert!(t.min << i >= size);
                assert!(i == 0 || t.min << (i - 1) < size);
            }
        }
    }

    // B2 to B4, by induction: from any state the invariant allows, any one
    // call leaves a state the invariant allows. A new pool holds nothing,
    // which the invariant allows (`new_builds_*`), so it holds after any
    // calls, and what a pool retains is bounded by its slots. One harness
    // a call, and `put` by the capacity given: Kani does not finish with
    // the class of a `put` left open.

    /// B2. `get`, for any size: an empty buffer with room for the size, of
    /// exactly the class's size where the size has a class, and of exactly
    /// the size asked, newly made, where it has none.
    #[kani::proof]
    #[kani::unwind(6)]
    fn get_gives_room_and_keeps_the_invariant() {
        let t = any_pool();
        let size: usize = kani::any();

        let buf = t.get(size);

        assert!(buf.len == 0 && buf.capacity >= size);
        if size <= SMALL {
            assert!(buf.capacity == SMALL);
        } else if size <= LARGE {
            assert!(buf.capacity == LARGE);
        } else {
            assert!(buf.capacity == size && buf.mark == FRESH);
        }
        check_invariant(&t);
    }

    #[kani::proof]
    #[kani::unwind(6)]
    fn age_keeps_the_invariant() {
        let t = any_pool();
        t.age();
        check_invariant(&t);
    }

    // B3. `put` of a buffer of a class's size, holding any bytes, from any
    // state. In three harnesses a class: Kani does not finish on the three
    // statements at once.

    /// Kept exactly when the class has a free slot, in that class's current
    /// generation; no other count changes.
    fn put_counts(class: usize, size: usize) {
        let t = any_pool();
        let before = [retained(&t, 0), retained(&t, 1)];
        let free = before[class].0 + before[class].1 < SLOTS;

        t.put(used(size, 2));

        let after = [retained(&t, 0), retained(&t, 1)];
        assert!(after[1 - class] == before[1 - class]);
        assert!(after[class].1 == before[class].1);
        assert!(after[class].0 == before[class].0 + usize::from(free));
    }

    /// What is kept is the buffer given, emptied, on top of the current
    /// generation: the next `get` of the class takes it.
    fn put_keeps_the_buffer_given(class: usize, size: usize) {
        let t = any_pool();
        let before = retained(&t, class);
        kani::assume(before.0 + before.1 < SLOTS);

        t.put(used(size, 2));

        let generations = sync::lock(&t.tiers[class].generations);
        let last = generations.current.last().unwrap();
        assert!(last.mark == 2 && last.len == 0 && last.capacity == size);
    }

    /// The invariant holds after it, for the class given to.
    fn put_keeps_the_invariant(class: usize, size: usize) {
        let t = any_pool();

        t.put(used(size, 2));

        let generations = sync::lock(&t.tiers[class].generations);
        assert!(generations.current.len() + generations.victim.len() <= SLOTS);
        let i: usize = kani::any();
        kani::assume(i < generations.current.len());
        assert!(generations.current[i].len == 0 && generations.current[i].capacity == size);
    }

    #[kani::proof]
    #[kani::unwind(6)]
    fn put_of_the_small_size_is_kept_while_there_is_a_slot() {
        put_counts(0, SMALL);
    }

    #[kani::proof]
    #[kani::unwind(6)]
    fn put_of_the_large_size_is_kept_while_there_is_a_slot() {
        put_counts(1, LARGE);
    }

    #[kani::proof]
    #[kani::unwind(6)]
    fn put_of_the_small_size_keeps_the_buffer_given() {
        put_keeps_the_buffer_given(0, SMALL);
    }

    #[kani::proof]
    #[kani::unwind(6)]
    fn put_of_the_large_size_keeps_the_buffer_given() {
        put_keeps_the_buffer_given(1, LARGE);
    }

    #[kani::proof]
    #[kani::unwind(6)]
    fn put_of_the_small_size_keeps_the_invariant() {
        put_keeps_the_invariant(0, SMALL);
    }

    #[kani::proof]
    #[kani::unwind(6)]
    fn put_of_the_large_size_keeps_the_invariant() {
        put_keeps_the_invariant(1, LARGE);
    }

    /// B3. `put` of a buffer of any other capacity, a power of two or not,
    /// below the classes, between them or above: nothing is kept.
    #[kani::proof]
    #[kani::unwind(6)]
    fn put_of_any_other_capacity_keeps_nothing() {
        let t = any_pool();
        let before = [retained(&t, 0), retained(&t, 1)];
        let capacity: usize = kani::any();
        kani::assume(capacity != SMALL && capacity != LARGE);

        t.put(used(capacity, 2));

        // The same counts: with nothing pushed, the same buffers.
        assert!(before == [retained(&t, 0), retained(&t, 1)]);
    }

    /// B4. From any state: `get` takes at most one buffer, from the class of
    /// the size asked, and `age` leaves each class with what its current
    /// generation held, as its victim generation.
    #[kani::proof]
    #[kani::unwind(6)]
    fn get_and_age_only_take_away() {
        let t = any_pool();
        let before = [retained(&t, 0), retained(&t, 1)];

        if kani::any() {
            let size: usize = kani::any();
            let buf = t.get(size);
            let after = [retained(&t, 0), retained(&t, 1)];
            let class = if size <= SMALL { 0 } else { 1 };
            let other = 1 - class;
            assert!(after[other] == before[other]);
            if size > LARGE {
                assert!(after[class] == before[class]);
            } else if before[class].0 > 0 {
                assert!(after[class] == (before[class].0 - 1, before[class].1));
            } else if before[class].1 > 0 {
                assert!(after[class] == (0, before[class].1 - 1));
            } else {
                assert!(after[class] == (0, 0) && buf.mark == FRESH);
            }
        } else {
            t.age();
            for class in 0..2 {
                assert!(retained(&t, class) == (0, before[class].0));
            }
        }
    }

    /// B5. Whatever a pool holds, two aging passes with no use between them
    /// leave it holding nothing.
    #[kani::proof]
    #[kani::unwind(6)]
    fn two_idle_passes_free_everything() {
        let t = any_pool();

        t.age();
        t.age();

        assert!(retained(&t, 0) == (0, 0) && retained(&t, 1) == (0, 0));
        assert!(t.retained_bytes() == 0);
    }

    /// B13. A buffer that is used between two passes lives on: it comes
    /// back from the victim generation, returns to the current one, and is
    /// still there after the next pass.
    #[kani::proof]
    #[kani::unwind(6)]
    fn a_buffer_in_use_survives_aging() {
        let t = two_classes();
        t.put(used(SMALL, 7));
        t.age();
        assert!(retained(&t, 0) == (0, 1));

        let again = t.get(kani::any_where(|size: &usize| *size <= SMALL));
        assert!(again.mark == 7);
        t.put(again);
        assert!(retained(&t, 0) == (1, 0));

        t.age();
        assert!(t.get(SMALL).mark == 7);
    }

    /// B13. `get` takes from the current generation before the victim one,
    /// so the buffers used least are the ones left to age out; and it makes
    /// a buffer only when the class holds none.
    #[kani::proof]
    #[kani::unwind(6)]
    fn get_prefers_the_current_generation() {
        let t = two_classes();
        t.put(used(SMALL, 7));
        t.age();
        t.put(used(SMALL, 8));
        assert!(retained(&t, 0) == (1, 1));

        assert!(t.get(SMALL).mark == 8);
        assert!(retained(&t, 0) == (0, 1));
        assert!(t.get(SMALL).mark == 7);
        assert!(t.get(SMALL).mark == FRESH);
        // A class's buffers serve that class only.
        assert!(t.get(LARGE).mark == FRESH);
    }

    /// B7, one caller. For any clock readings, going back included: a pass
    /// is let through exactly when an interval has gone by since the last
    /// one let through, and then not again within the interval.
    #[kani::proof]
    fn the_throttle_lets_one_pass_through_an_interval() {
        let interval = AGE_INTERVAL.as_millis() as u64;
        let start: u64 = kani::any();
        let throttle = AgeThrottle::new(start);
        let first: u64 = kani::any();
        let second: u64 = kani::any();

        let ran = throttle.due(first);
        assert!(ran == (first >= start && first - start >= interval));
        let last = if ran { first } else { start };

        let ran_again = throttle.due(second);
        assert!(ran_again == (second >= last && second - last >= interval));
    }
}
