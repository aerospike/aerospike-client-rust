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

//! Probability sampling for the metrics subsystem.
//!
//! A [`Sampler`] is a small `Copy` value that decides, for each command,
//! whether the metrics record the command. It draws a value from the
//! generator of the node and samples when the value, modulo `range`, is
//! below `threshold`:
//!
//! - `range == threshold`: the sampler samples every command.
//! - `threshold == 0`: the sampler samples no command.
//! - otherwise: the sampler samples with probability `threshold / range`.
//!
//! The default sampler in [`MetricsPolicy`](crate::metrics::MetricsPolicy) is
//! [`Sampler::all`], so the metrics record every command when enabled.

#[cfg(test)]
use crate::xor_shift::XorShift;
use std::sync::atomic::{AtomicU64, Ordering};

/// A probability sampler.
///
/// Samples when `rng.next_u64() % range < threshold`. Build one with
/// [`Sampler::new`], [`Sampler::all`], [`Sampler::never`] or
/// [`Sampler::probability`]. The constructors keep `range >= 1` and
/// `threshold <= range`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Sampler {
    /// Denominator of the sampling fraction. Always `>= 1`.
    pub(crate) range: u64,
    /// Numerator of the sampling fraction. A drawn value reduced modulo `range`
    /// that is `< threshold` is sampled. Always `<= range`.
    pub(crate) threshold: u64,
}

impl Sampler {
    /// Denominator of the sampling fraction, at least 1.
    #[must_use]
    pub const fn range(self) -> u64 {
        self.range
    }

    /// Numerator of the sampling fraction, at most [`range`](Self::range).
    #[must_use]
    pub const fn threshold(self) -> u64 {
        self.threshold
    }

    /// Creates a sampler that keeps `threshold` out of every `range` events.
    ///
    /// A `range` of 0 becomes 1, and a `threshold` above `range` becomes
    /// `range`, which samples every event.
    #[must_use]
    pub fn new(range: u64, threshold: u64) -> Self {
        let range = range.max(1);
        Sampler {
            range,
            threshold: threshold.min(range),
        }
    }

    /// A sampler that always samples (`range == threshold`).
    #[must_use]
    pub const fn all() -> Self {
        Sampler {
            range: 1,
            threshold: 1,
        }
    }

    /// A sampler that never samples (`threshold == 0`). With this sampler,
    /// the per-command metrics record nothing. The connection and tend
    /// counters still record, because they depend only on enabled metrics.
    #[must_use]
    pub const fn never() -> Self {
        Sampler {
            range: 1,
            threshold: 0,
        }
    }

    /// Creates a sampler from a probability. A value outside `[0.0, 1.0]`
    /// becomes the nearest limit. The granularity is one in a million.
    #[must_use]
    #[allow(clippy::cast_precision_loss)] // RANGE = 1e6 is exact in f64
    pub fn probability(p: f64) -> Self {
        const RANGE: u64 = 1_000_000;
        let p = p.clamp(0.0, 1.0);
        Sampler::new(RANGE, (p * RANGE as f64) as u64)
    }

    /// Whether a command with this draw is recorded by a sampler of
    /// `threshold` in `range`. The one place the decision is made.
    ///
    /// A `range` of 0 records nothing. No constructor gives one.
    #[must_use]
    pub(crate) const fn takes(range: u64, threshold: u64, draw: u64) -> bool {
        range != 0 && draw % range < threshold
    }

    /// Returns `true` if the event should be sampled, drawing from `rand`.
    #[must_use]
    #[cfg(test)]
    pub(crate) const fn should_sample(&self, rand: &mut XorShift) -> bool {
        Self::takes(self.range, self.threshold, rand.next_u64())
    }
}

/// The sampler of a node: read by every command, replaced when the metrics
/// policy changes. A reader gets the two numbers of one sampler, never the
/// range of one and the threshold of another.
///
/// The count is odd while the numbers are being written. A reader that saw
/// an odd count, or another count after the numbers than before them, reads
/// again; a change of policy is rare, so it almost never does.
#[derive(Debug)]
pub(crate) struct SharedSampler {
    writes: AtomicU64,
    range: AtomicU64,
    threshold: AtomicU64,
    /// One writer at a time.
    writer: std::sync::Mutex<()>,
}

impl SharedSampler {
    pub(crate) const fn new(sampler: Sampler) -> Self {
        SharedSampler {
            writes: AtomicU64::new(0),
            range: AtomicU64::new(sampler.range),
            threshold: AtomicU64::new(sampler.threshold),
            writer: std::sync::Mutex::new(()),
        }
    }

    pub(crate) fn set(&self, sampler: Sampler) {
        let _one = self
            .writer
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        self.writes.fetch_add(1, Ordering::SeqCst);
        self.range.store(sampler.range, Ordering::SeqCst);
        self.threshold.store(sampler.threshold, Ordering::SeqCst);
        self.writes.fetch_add(1, Ordering::SeqCst);
    }

    pub(crate) fn get(&self) -> Sampler {
        loop {
            let before = self.writes.load(Ordering::SeqCst);
            let range = self.range.load(Ordering::SeqCst);
            let threshold = self.threshold.load(Ordering::SeqCst);
            if before % 2 == 0 && self.writes.load(Ordering::SeqCst) == before {
                return Sampler { range, threshold };
            }
            std::hint::spin_loop();
        }
    }
}

#[cfg(kani)]
mod proofs {
    use super::*;

    /// Whatever it is built from, a sampler has a range of 1 or more and a
    /// threshold that is not above it; one of all records every draw and one
    /// of none records no draw.
    #[kani::proof]
    fn a_sampler_is_a_fraction_between_none_and_all() {
        let s = Sampler::new(kani::any(), kani::any());
        assert!(s.range >= 1 && s.threshold <= s.range);
        let draw: u64 = kani::any();
        assert!(Sampler::takes(Sampler::all().range, Sampler::all().threshold, draw));
        assert!(!Sampler::takes(Sampler::never().range, Sampler::never().threshold, draw));
        if s.threshold == s.range {
            assert!(Sampler::takes(s.range, s.threshold, draw));
        }
        if s.threshold == 0 {
            assert!(!Sampler::takes(s.range, s.threshold, draw));
        }
    }

    /// Any two numbers and any draw give an answer: the pair a node reads
    /// in the middle of a change of policy does not stop the command. And
    /// of `range` draws in a row, exactly `threshold` are recorded: here for
    /// every sampler of a range up to 4.
    #[kani::proof]
    #[kani::unwind(6)]
    fn a_sampler_records_its_fraction_of_the_draws() {
        let _ = Sampler::takes(kani::any(), kani::any(), kani::any());
        let s = Sampler::new(kani::any(), kani::any());
        kani::assume(s.range <= 4);
        let first: u64 = kani::any();
        kani::assume(first <= u64::MAX - 4);
        let mut taken = 0;
        let mut k = 0;
        while k < s.range {
            if Sampler::takes(s.range, s.threshold, first + k) {
                taken += 1;
            }
            k += 1;
        }
        assert_eq!(taken, s.threshold);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn equal_range_and_threshold_always_samples() {
        let mut rng = XorShift::with_seed(1, 2);
        let s = Sampler::all();
        assert_eq!(
            s,
            Sampler {
                range: 1,
                threshold: 1
            }
        );
        for _ in 0..1000 {
            assert!(s.should_sample(&mut rng));
        }
        // An explicit equal range/threshold behaves the same.
        let s2 = Sampler::new(7, 7);
        for _ in 0..1000 {
            assert!(s2.should_sample(&mut rng));
        }
    }

    #[test]
    fn zero_threshold_never_samples() {
        let mut rng = XorShift::with_seed(3, 4);
        let s = Sampler::new(100, 0);
        for _ in 0..1000 {
            assert!(!s.should_sample(&mut rng));
        }
    }

    #[test]
    fn never_ctor_never_samples() {
        let mut rng = XorShift::with_seed(3, 4);
        let s = Sampler::never();
        for _ in 0..1000 {
            assert!(!s.should_sample(&mut rng));
        }
    }

    #[test]
    fn new_clamps_inputs() {
        assert_eq!(
            Sampler::new(0, 5),
            Sampler {
                range: 1,
                threshold: 1
            }
        );
        assert_eq!(
            Sampler::new(10, 99),
            Sampler {
                range: 10,
                threshold: 10
            }
        );
    }

    #[test]
    fn probability_bounds() {
        assert_eq!(
            Sampler::probability(1.0).range,
            Sampler::probability(1.0).threshold
        );
        assert_eq!(
            Sampler::probability(2.0).range,
            Sampler::probability(2.0).threshold
        );
        assert_eq!(Sampler::probability(0.0).threshold, 0);
        assert_eq!(Sampler::probability(-1.0).threshold, 0);
    }

    #[test]
    fn probability_half_is_roughly_balanced() {
        let mut rng = XorShift::with_seed(0x1234_5678, 0x9abc_def0);
        let s = Sampler::probability(0.5);
        let n = 100_000;
        let hits = (0..n).filter(|_| s.should_sample(&mut rng)).count();
        let ratio = hits as f64 / f64::from(n);
        assert!(
            (0.47..0.53).contains(&ratio),
            "sampling ratio {ratio} far from 0.5"
        );
    }

    #[test]
    fn deterministic_for_same_seed() {
        let s = Sampler::new(10, 3);
        let mut a = XorShift::with_seed(7, 11);
        let mut b = XorShift::with_seed(7, 11);
        for _ in 0..500 {
            assert_eq!(s.should_sample(&mut a), s.should_sample(&mut b));
        }
    }
}
