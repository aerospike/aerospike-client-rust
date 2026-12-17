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

//! The latency and size histograms of the metrics subsystem.
//!
//! All values are `u64`. A [`SyncHistogram`] is a thread-safe histogram.
//!
//! # Bucket layout
//!
//! Every histogram uses the Aerospike **range layout** (the one `asadm` and
//! `asloglatency` use). With `columns` buckets and a `shift` of *s*
//! (multiplier `m = 2^s`):
//!
//! | bucket        | values recorded                       |
//! | ------------- | ------------------------------------- |
//! | 0             | `v <= 1`                              |
//! | 1             | `1 < v <= m`                          |
//! | *i*           | `m^(i-1) < v <= m^i`                  |
//! | `columns - 1` | `v > m^(columns-2)` (overflow bucket) |
//!
//! Ranges are **upper-closed**: a value equal to a boundary goes in the
//! lower bucket. With the default `shift = 1` and 7 columns, the buckets are
//! `<=1, >1, >2, >4, >8, >16, >32`, which is bucket `ceil(log2 v)`. A larger
//! shift leaves out powers of two (`shift = 3`: `<=1, >1, >8, >64, ...`).

use crate::locks::lock;
use std::sync::Mutex;

#[cfg(feature = "serialization")]
use serde::ser::SerializeStruct;
#[cfg(feature = "serialization")]
use serde::{Serialize, Serializer};

/// Largest usable shift: `2^63` is the biggest power-of-two boundary a `u64`
/// value can exceed, so anything above is clamped here.
const MAX_SHIFT: u32 = 63;

/// Inner, non-synchronized histogram state.
#[derive(Debug, Clone)]
struct HistogramInner {
    shift: u32,
    buckets: Vec<u64>,
    min: u64,
    max: u64,
    sum: f64,
    count: u64,
}

/// Normalizes a `(shift, columns)` pair so bucket arithmetic is always
/// defined: at least one column, a shift between 1 and [`MAX_SHIFT`].
fn normalize(shift: u32, columns: usize) -> (u32, usize) {
    (shift.clamp(1, MAX_SHIFT), columns.max(1))
}

/// Bucket index for value `v` in the range layout described in the module
/// docs. `shift` and `columns` must already be normalized.
fn bucket_index(v: u64, shift: u32, columns: usize) -> usize {
    if v <= 1 {
        return 0;
    }
    // `ceil(log2 v)` for v >= 2: the bit length of `v - 1`.
    let log2 = 64 - (v - 1).leading_zeros();
    // Each bucket spans `shift` powers of two; round up so a value equal to a
    // boundary stays in the lower bucket (upper-closed ranges).
    let bucket = log2.div_ceil(shift) as usize;
    bucket.min(columns - 1)
}

impl HistogramInner {
    fn new(shift: u32, columns: usize) -> Self {
        let (shift, columns) = normalize(shift, columns);
        HistogramInner {
            shift,
            buckets: vec![0; columns],
            min: 0,
            max: 0,
            sum: 0.0,
            count: 0,
        }
    }

    fn reset(&mut self) {
        for b in &mut self.buckets {
            *b = 0;
        }
        self.min = 0;
        self.max = 0;
        self.sum = 0.0;
        self.count = 0;
    }

    fn reshape(&mut self, shift: u32, columns: usize) {
        let (shift, columns) = normalize(shift, columns);
        if self.shift == shift && self.buckets.len() == columns {
            return;
        }
        self.shift = shift;
        self.buckets = vec![0; columns];
        self.min = 0;
        self.max = 0;
        self.sum = 0.0;
        self.count = 0;
    }

    fn add(&mut self, v: u64) {
        if self.count == 0 {
            self.max = v;
            self.min = v;
        } else if v > self.max {
            self.max = v;
        } else if v < self.min {
            self.min = v;
        }

        self.sum += v as f64;
        self.count += 1;

        let idx = bucket_index(v, self.shift, self.buckets.len());
        self.buckets[idx] += 1;
    }

    fn merge(&mut self, other: &HistogramInner) {
        // Mismatched histograms are silently skipped.
        if self.shift != other.shift || self.buckets.len() != other.buckets.len() {
            return;
        }

        // An empty histogram contributes nothing — in particular not its
        // zero `min`, which used to clobber a real minimum every time a
        // per-tend drain with no new samples was merged in.
        if other.count == 0 {
            return;
        }
        if self.count == 0 || other.min < self.min {
            self.min = other.min;
        }
        if other.max > self.max {
            self.max = other.max;
        }

        self.sum += other.sum;
        self.count += other.count;

        for (dst, src) in self.buckets.iter_mut().zip(other.buckets.iter()) {
            *dst += *src;
        }
    }
}

/// A thread-safe histogram of `u64` values.
#[derive(Debug)]
pub struct SyncHistogram {
    inner: Mutex<HistogramInner>,
}

impl SyncHistogram {
    /// Creates an empty histogram with `columns` buckets whose boundaries
    /// multiply by `2^shift`. See the module docs for the layout. A `shift`
    /// of 0 counts as 1, and `columns` of 0 counts as 1.
    #[must_use]
    pub fn new(shift: u32, columns: usize) -> Self {
        SyncHistogram {
            inner: Mutex::new(HistogramInner::new(shift, columns)),
        }
    }

    /// Records one value in its bucket.
    pub fn add(&self, v: u64) {
        lock(&self.inner).add(v);
    }

    /// Merges the contents of `other` into `self`. A histogram with a
    /// different shape is ignored.
    pub fn merge(&self, other: &SyncHistogram) {
        let snapshot = lock(&other.inner).clone();
        lock(&self.inner).merge(&snapshot);
    }

    /// Returns a deep copy of this histogram.
    #[must_use]
    pub fn clone_histogram(&self) -> SyncHistogram {
        SyncHistogram {
            inner: Mutex::new(lock(&self.inner).clone()),
        }
    }

    /// Returns a deep copy of this histogram and empties the original.
    #[must_use]
    pub fn clone_and_reset(&self) -> SyncHistogram {
        let mut guard = lock(&self.inner);
        let copy = guard.clone();
        guard.reset();
        SyncHistogram {
            inner: Mutex::new(copy),
        }
    }

    /// Changes the layout of the histogram. A layout that differs from the
    /// current one empties the histogram.
    pub fn reshape(&self, shift: u32, columns: usize) {
        lock(&self.inner).reshape(shift, columns);
    }

    /// Discards everything recorded so far and keeps the layout.
    ///
    /// Use it when new values cannot be compared with the values already in
    /// the buckets. A change of
    /// [`LatencyUnit`](crate::metrics::LatencyUnit) keeps the layout but
    /// makes every existing sample meaningless.
    pub(crate) fn reset(&self) {
        lock(&self.inner).reset();
    }

    /// The number of values recorded.
    #[must_use]
    pub fn count(&self) -> u64 {
        lock(&self.inner).count
    }

    /// The smallest value recorded (0 if empty).
    #[must_use]
    pub fn min(&self) -> u64 {
        lock(&self.inner).min
    }

    /// The largest value recorded (0 if empty).
    #[must_use]
    pub fn max(&self) -> u64 {
        lock(&self.inner).max
    }

    /// The sum of all recorded values.
    #[must_use]
    pub fn sum(&self) -> f64 {
        lock(&self.inner).sum
    }

    /// A snapshot of the bucket counts.
    #[must_use]
    pub fn buckets(&self) -> Vec<u64> {
        lock(&self.inner).buckets.clone()
    }

    /// The exponent of the boundary spacing of this histogram.
    #[must_use]
    pub fn shift(&self) -> u32 {
        lock(&self.inner).shift
    }

    /// The mean of all recorded values (0 if empty).
    #[must_use]
    pub fn average(&self) -> f64 {
        let g = lock(&self.inner);
        if g.count > 0 {
            g.sum / g.count as f64
        } else {
            0.0
        }
    }
}

impl Clone for SyncHistogram {
    fn clone(&self) -> Self {
        self.clone_histogram()
    }
}

#[cfg(feature = "serialization")]
impl Serialize for SyncHistogram {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        // Only the data fields are serialized; the layout field (`shift`) is
        // intentionally omitted — it is reported once per snapshot.
        let g = lock(&self.inner);
        let mut state = serializer.serialize_struct("histogram", 5)?;
        state.serialize_field("buckets", &g.buckets)?;
        state.serialize_field("min", &g.min)?;
        state.serialize_field("max", &g.max)?;
        state.serialize_field("sum", &g.sum)?;
        state.serialize_field("count", &g.count)?;
        state.end()
    }
}

#[cfg(kani)]
mod proofs {
    use super::*;

    /// Whatever the shape asked for, every value lands in a bucket the
    /// histogram has, and a larger value never lands in a lower bucket.
    #[kani::proof]
    fn a_value_lands_in_a_bucket_and_a_larger_one_not_below_it() {
        let (shift, columns) = normalize(kani::any(), kani::any());
        let (v, w): (u64, u64) = (kani::any(), kani::any());
        let bucket = bucket_index(v, shift, columns);
        assert!(bucket < columns);
        if w <= v {
            assert!(bucket_index(w, shift, columns) <= bucket);
        }
    }

    /// A bucket is closed at its upper bound: the bound itself is in the
    /// bucket, and the next value is in the next one, up to the last bucket,
    /// which takes everything above.
    #[kani::proof]
    fn a_bucket_is_closed_at_its_upper_bound() {
        let (shift, columns) = normalize(kani::any(), kani::any());
        let bucket: u32 = kani::any();
        kani::assume(bucket <= MAX_SHIFT / shift);
        let last = columns - 1;
        let bound = 1u64 << (shift * bucket);
        assert_eq!(bucket_index(bound, shift, columns), (bucket as usize).min(last));
        assert_eq!(bucket_index(bound + 1, shift, columns), (bucket as usize + 1).min(last));
        // And what is under the bound and above the bound before it.
        if bucket > 0 && bound - 1 > 1u64 << (shift * (bucket - 1)) {
            assert_eq!(bucket_index(bound - 1, shift, columns), (bucket as usize).min(last));
        }
    }

    /// A histogram of three buckets with no sample or one.
    fn any_histogram(shift: u32) -> HistogramInner {
        let mut h = HistogramInner::new(shift, 3);
        if kani::any() {
            h.add(kani::any());
        }
        h
    }

    fn holds(h: &HistogramInner) -> bool {
        h.count == h.buckets[0] + h.buckets[1] + h.buckets[2] && h.min <= h.max
    }

    /// Every sample is in one bucket, and the smallest is not above the
    /// largest: after a sample, and after a merge with a histogram of the
    /// same shape, which loses none.
    #[kani::proof]
    fn no_sample_is_lost_or_counted_twice() {
        let shift: u32 = kani::any();
        let mut a = any_histogram(shift);
        let b = any_histogram(shift);
        assert!(holds(&a) && holds(&b));
        let (count, min, max) = (a.count, a.min, a.max);
        a.merge(&b);
        assert!(holds(&a));
        assert_eq!(a.count, count + b.count);
        if count > 0 && b.count > 0 {
            assert!(a.min == min.min(b.min) && a.max == max.max(b.max));
        } else if b.count > 0 {
            assert!(a.min == b.min && a.max == b.max);
        } else {
            assert!(a.min == min && a.max == max);
        }
        let (merged, low, high) = (a.count, a.min, a.max);
        let v: u64 = kani::any();
        a.add(v);
        assert!(holds(&a) && a.count == merged + 1);
        if merged > 0 {
            assert!(a.min == low.min(v) && a.max == high.max(v));
        } else {
            assert!(a.min == v && a.max == v);
        }
    }
}

#[cfg(test)]
mod tests {
    #![allow(clippy::float_cmp)] // averages of small integers are exact
    use super::*;

    /// The spec's default layout (`metrics.md` §5.3): 7 columns, shift 1 —
    /// `<=1, >1, >2, >4, >8, >16, >32`, every range closed at the top.
    #[test]
    fn default_layout_is_upper_closed_powers_of_two() {
        let h = SyncHistogram::new(1, 7);
        let expect = [
            (0u64, 0usize),
            (1, 0),
            (2, 1),
            (3, 2),
            (4, 2),
            (5, 3),
            (8, 3),
            (9, 4),
            (16, 4),
            (17, 5),
            (32, 5),
            (33, 6),
            (1_000_000, 6),
            (u64::MAX, 6),
        ];
        for (v, bucket) in expect {
            assert_eq!(
                bucket_index(v, 1, 7),
                bucket,
                "value {v} should land in bucket {bucket}"
            );
            h.add(v);
        }
        assert_eq!(h.buckets(), vec![2, 1, 2, 2, 2, 2, 3]);
        assert_eq!(h.count(), 14);
        assert_eq!(h.min(), 0);
        assert_eq!(h.max(), u64::MAX);
    }

    /// `shift = 3` multiplies each boundary by 8: `<=1, >1, >8, >64, >512`.
    #[test]
    fn shift_skips_powers_of_two() {
        let h = SyncHistogram::new(3, 5);
        for v in [1u64, 2, 8, 9, 64, 65, 512, 513, 100_000] {
            h.add(v);
        }
        // 1 -> 0; 2,8 -> 1; 9,64 -> 2; 65,512 -> 3; 513,100000 -> 4
        assert_eq!(h.buckets(), vec![1, 2, 2, 2, 2]);
        assert_eq!(h.shift(), 3);
    }

    #[test]
    fn degenerate_shapes_are_normalized() {
        // shift 0 behaves as shift 1; zero columns become one.
        let h = SyncHistogram::new(0, 7);
        h.add(3);
        assert_eq!(h.buckets()[2], 1);
        assert_eq!(h.shift(), 1);

        let one = SyncHistogram::new(1, 0);
        one.add(1_000);
        assert_eq!(one.buckets(), vec![1]);

        // An absurd shift is clamped rather than overflowing the boundary math:
        // bucket 1 is then `(1, 2^63]` and anything above overflows.
        let wide = SyncHistogram::new(500, 3);
        wide.add(1 << 63);
        wide.add(u64::MAX);
        assert_eq!(wide.shift(), MAX_SHIFT);
        assert_eq!(wide.buckets(), vec![0, 1, 1]);
    }

    #[test]
    fn merge_combines_counts() {
        let a = SyncHistogram::new(1, 4);
        let b = SyncHistogram::new(1, 4);
        a.add(1);
        a.add(5);
        b.add(5);
        b.add(100);
        a.merge(&b);
        assert_eq!(a.count(), 4);
        assert_eq!(a.min(), 1);
        assert_eq!(a.max(), 100);
        let total: u64 = a.buckets().iter().sum();
        assert_eq!(total, 4);
    }

    /// Merging an empty histogram must be a no-op: a per-tend drain that
    /// recorded nothing used to reset `min` to 0 on the accumulator.
    #[test]
    fn merge_of_empty_histogram_keeps_min() {
        let a = SyncHistogram::new(1, 4);
        a.add(40);
        a.add(90);
        let empty = SyncHistogram::new(1, 4);
        a.merge(&empty);
        assert_eq!(a.min(), 40);
        assert_eq!(a.max(), 90);
        assert_eq!(a.count(), 2);

        // And an empty accumulator takes the other side's min verbatim,
        // including a genuine 0 sample.
        let acc = SyncHistogram::new(1, 4);
        let zero = SyncHistogram::new(1, 4);
        zero.add(0);
        zero.add(5);
        acc.merge(&zero);
        assert_eq!(acc.min(), 0);
        assert_eq!(acc.count(), 2);
    }

    #[test]
    fn clone_and_reset_empties_original() {
        let h = SyncHistogram::new(1, 4);
        h.add(10);
        h.add(20);
        let snap = h.clone_and_reset();
        assert_eq!(snap.count(), 2);
        assert_eq!(h.count(), 0);
        assert_eq!(h.buckets().iter().sum::<u64>(), 0);
    }

    #[test]
    fn reshape_resets_only_on_change() {
        let h = SyncHistogram::new(1, 4);
        h.add(10);
        // identical layout -> no reset
        h.reshape(1, 4);
        assert_eq!(h.count(), 1);
        // different layout -> reset
        h.reshape(2, 6);
        assert_eq!(h.count(), 0);
        assert_eq!(h.buckets().len(), 6);
        assert_eq!(h.shift(), 2);
    }

    #[test]
    fn zero_value_and_average() {
        let h = SyncHistogram::new(1, 4);
        h.add(0);
        h.add(0);
        assert_eq!(h.count(), 2);
        assert_eq!(h.min(), 0);
        assert_eq!(h.max(), 0);
        assert_eq!(h.buckets()[0], 2); // zero values land in bucket 0
        assert_eq!(h.average(), 0.0);

        let h2 = SyncHistogram::new(1, 4);
        h2.add(10);
        h2.add(30);
        assert_eq!(h2.average(), 20.0);
        // empty histogram average is 0, not NaN
        assert_eq!(SyncHistogram::new(1, 4).average(), 0.0);
    }

    #[test]
    fn merge_rejects_mismatched_shape() {
        let a = SyncHistogram::new(1, 4);
        let b = SyncHistogram::new(2, 4); // different shift
        a.add(5);
        b.add(5);
        a.merge(&b); // silently ignored — counts unchanged
        assert_eq!(a.count(), 1);
        let c = SyncHistogram::new(1, 5); // different column count
        c.add(5);
        a.merge(&c);
        assert_eq!(a.count(), 1);
    }

    #[cfg(feature = "serialization")]
    #[test]
    fn serializes_only_data_fields() {
        let h = SyncHistogram::new(1, 4);
        h.add(3);
        let v = serde_json::to_value(&h).unwrap();
        // The layout field (shift) is intentionally omitted.
        assert!(v.get("buckets").unwrap().is_array());
        assert_eq!(v["count"], 1);
        assert_eq!(v["min"], 3);
        assert_eq!(v["max"], 3);
        assert_eq!(v["sum"], 3.0);
        assert!(v.get("shift").is_none());
        assert!(v.get("base").is_none());
    }
}
