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

//! The locks, atomics and clock of the two pools (`buffer_pool`,
//! `connection_pool`), named here so that the proof tools can stand in for
//! them. See `proofs/client/README.md` at the workspace root.
//!
//! - A normal build: `std`'s, with a lock that outlives a panic of its holder
//!   (as [`crate::locks`]).
//! - Under Kani (`cfg(kani)`), which runs one thread and models neither the
//!   platform's mutex nor its clock: a lock that is a `RefCell`, so that
//!   taking it twice fails the proof, and a clock that reads any time.
//! - Under loom (`cfg(aerospike_loom)`), which runs every interleaving of a
//!   few threads: loom's.

#[cfg(not(aerospike_loom))]
#[allow(unused_imports)]
pub use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};

#[cfg(aerospike_loom)]
#[allow(unused_imports)]
pub use loom::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};

#[cfg(not(any(kani, aerospike_loom)))]
mod imp {
    use std::sync::PoisonError;
    pub use std::sync::{Mutex, MutexGuard};

    pub fn lock<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
        m.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// `None` when another thread holds the lock at this moment.
    pub fn try_lock<T>(m: &Mutex<T>) -> Option<MutexGuard<'_, T>> {
        match m.try_lock() {
            Ok(guard) => Some(guard),
            Err(std::sync::TryLockError::Poisoned(poisoned)) => Some(poisoned.into_inner()),
            Err(std::sync::TryLockError::WouldBlock) => None,
        }
    }

    /// Milliseconds on a clock that never goes back.
    pub fn now_ms() -> u64 {
        static ANCHOR: std::sync::OnceLock<std::time::Instant> = std::sync::OnceLock::new();
        ANCHOR.get_or_init(std::time::Instant::now).elapsed().as_millis() as u64
    }
}

#[cfg(aerospike_loom)]
mod imp {
    pub use loom::sync::{Mutex, MutexGuard};
    use std::sync::PoisonError;

    pub fn lock<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
        m.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// `None` when another thread holds the lock at this moment.
    pub fn try_lock<T>(m: &Mutex<T>) -> Option<MutexGuard<'_, T>> {
        match m.try_lock() {
            Ok(guard) => Some(guard),
            Err(std::sync::TryLockError::Poisoned(poisoned)) => Some(poisoned.into_inner()),
            Err(std::sync::TryLockError::WouldBlock) => None,
        }
    }

    /// A model has no clock: its tests pass the times they mean.
    pub fn now_ms() -> u64 {
        0
    }
}

#[cfg(kani)]
mod imp {
    use std::cell::{RefCell, RefMut};

    #[derive(Debug, Default)]
    pub struct Mutex<T>(RefCell<T>);

    // One thread runs under Kani.
    unsafe impl<T: Send> Sync for Mutex<T> {}

    pub type MutexGuard<'a, T> = RefMut<'a, T>;

    impl<T> Mutex<T> {
        pub const fn new(value: T) -> Self {
            Self(RefCell::new(value))
        }
    }

    pub fn lock<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
        m.0.borrow_mut()
    }

    pub fn try_lock<T>(m: &Mutex<T>) -> Option<MutexGuard<'_, T>> {
        m.0.try_borrow_mut().ok()
    }

    /// Any time at all, so that a proof holds whatever the clock reads.
    pub fn now_ms() -> u64 {
        kani::any()
    }
}

#[allow(unused_imports)]
pub use imp::{lock, now_ms, try_lock, Mutex, MutexGuard};
