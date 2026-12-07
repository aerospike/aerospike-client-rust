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

//! The retry and timeout budget of a command, as functions of plain values:
//! how many tries a call makes, when it sleeps and for how long, when it
//! stops, how long one read waits, what timeout the server is told, and when
//! a node is refused for its errors. The single-record loop and the batch
//! loop read the clock and do the work; what they do next is decided here,
//! where it can be read in one place and checked for every input. See
//! `proofs/client/README.md` at the workspace root.

use aerospike_rt::time::{Duration, Instant};

use super::POOL_EMPTY_MAX_WAITS;

/// The longest a retry sleep grows to, whatever the multiplier.
const MAX_RETRY_INTERVAL: Duration = Duration::from_secs(60);

/// The failed tries a call keeps the errors of: the last ones. A call that
/// is tried until its deadline can fail thousands of times, and an error
/// that held every failure would grow with them.
pub const MOST_FAILURES: usize = 32;

/// How long a read waits, in milliseconds, when the policy sets no socket
/// timeout.
pub const DEFAULT_SOCKET_TIMEOUT: u32 = 30_000;

/// The time a call has left.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Left {
    /// The call has no deadline.
    Unbounded,
    /// This long. At the deadline itself it is no time, and not yet late.
    For(Duration),
    /// The deadline has passed.
    Nothing,
}

impl Left {
    pub fn at(deadline: Option<Instant>, now: Instant) -> Self {
        deadline.map_or(Self::Unbounded, |deadline| {
            deadline
                .checked_duration_since(now)
                .map_or(Self::Nothing, Self::For)
        })
    }

    /// The time left to `deadline` now. A call with no deadline does not
    /// read the clock: this runs for every read and write of a connection.
    pub fn now(deadline: Option<Instant>) -> Self {
        if deadline.is_none() {
            return Self::Unbounded;
        }
        Self::at(deadline, Instant::now())
    }
}

/// Why a call stops trying.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Stop {
    /// The command is not one this loop tries again (a stream of a query).
    NotRetried,
    /// Every retry has been made.
    Retries,
    /// The deadline has passed, or would pass during the sleep before the
    /// next try.
    Deadline,
}

/// What a retry loop does at the top of a pass.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Next {
    /// Start a try: the first one, or one that waited for a connection.
    Try,
    /// The last try failed and there is another: prepare it, and sleep
    /// first for `sleep` if it is set.
    Retry { sleep: Option<Duration> },
    Stop(Stop),
}

/// The tries and sleeps of one call.
///
/// A pass of the loop asks [`next`](Self::next), sleeps if told to, and
/// starts a try with [`begin`](Self::begin). A try that found no connection
/// in the pool is given back with
/// [`wait_for_connection`](Self::wait_for_connection).
#[derive(Debug, Clone)]
pub struct Budget {
    max_retries: usize,
    /// Tries begun and not given back.
    tries: usize,
    /// The sleep before the next retry.
    sleep: Option<Duration>,
    multiplier: f64,
    /// Waits for a connection so far.
    waits: usize,
    /// The last pass gave its try back: the next pass starts that try
    /// again, and is no retry.
    resumed: bool,
}

impl Budget {
    pub const fn new(max_retries: usize, sleep: Option<Duration>, multiplier: f64) -> Self {
        Self {
            max_retries,
            tries: 0,
            sleep,
            multiplier,
            waits: 0,
            resumed: false,
        }
    }

    /// The tries made.
    pub const fn tries(&self) -> usize {
        self.tries
    }

    /// The tries made, as an error reports them.
    pub fn tries_u32(&self) -> u32 {
        u32::try_from(self.tries).unwrap_or(u32::MAX)
    }

    /// What the loop does now. `retried` is whether the command may be
    /// tried again after a failed try; `left` is the time left now.
    ///
    /// A call makes one try and then at most `max_retries` more. A sleep
    /// that would end after the deadline is not started: the call would
    /// time out anyway.
    pub fn next(&mut self, retried: bool, left: Left) -> Next {
        let resumed = std::mem::take(&mut self.resumed);
        if self.tries == 0 {
            return Next::Try;
        }
        if !retried {
            return Next::Stop(Stop::NotRetried);
        }
        if self.tries > self.max_retries {
            return Next::Stop(Stop::Retries);
        }
        if resumed {
            return Next::Try;
        }
        let Some(interval) = self.sleep else {
            return Next::Retry { sleep: None };
        };
        match left {
            Left::Nothing => return Next::Stop(Stop::Deadline),
            Left::For(left) if interval > left => return Next::Stop(Stop::Deadline),
            Left::For(_) | Left::Unbounded => (),
        }
        self.sleep = Some(next_retry_interval(interval, self.multiplier));
        Next::Retry { sleep: Some(interval) }
    }

    /// Starts a try, unless the deadline has passed: `left` is the time
    /// left now, after any sleep. A try that starts is counted.
    pub const fn begin(&mut self, left: Left) -> bool {
        if matches!(left, Left::Nothing) {
            return false;
        }
        self.tries = self.tries.saturating_add(1);
        true
    }

    /// The try just begun found no connection in the pool while one is
    /// being opened. Whether the loop waits and starts the same try again:
    /// then the try is given back, so the wait spends no retry. After
    /// [`POOL_EMPTY_MAX_WAITS`] waits the try stands and has failed.
    pub const fn wait_for_connection(&mut self) -> bool {
        if self.waits >= POOL_EMPTY_MAX_WAITS {
            return false;
        }
        self.waits += 1;
        self.tries = self.tries.saturating_sub(1);
        self.resumed = true;
        true
    }
}

/// The sleep after a sleep of `current`: `current` times `multiplier` when
/// that is a finite number above 1, and `current` otherwise. It grows up to
/// [`MAX_RETRY_INTERVAL`], so a large multiplier and no total timeout cannot
/// stall a call for hours, and it never gets shorter: a policy whose first
/// sleep is longer than that keeps it.
#[must_use]
pub fn next_retry_interval(current: Duration, multiplier: f64) -> Duration {
    if multiplier <= 1.0 || !multiplier.is_finite() {
        return current;
    }
    grown(
        current,
        Duration::try_from_secs_f64(current.as_secs_f64() * multiplier).ok(),
    )
}

/// `product`, or the longest sleep when it is `None` (too long to count),
/// held between `current` and the longest sleep.
fn grown(current: Duration, product: Option<Duration>) -> Duration {
    product
        .map_or(MAX_RETRY_INTERVAL, |product| product.min(MAX_RETRY_INTERVAL))
        .max(current)
}

/// The socket timeout a command runs with, in milliseconds, 0 for none:
/// the smaller of the policy's socket and total timeouts, of those that are
/// set.
pub const fn socket_timeout(socket: u32, total: u32) -> u32 {
    match (socket, total) {
        (0, set) | (set, 0) => set,
        (socket, total) => {
            if socket < total {
                socket
            } else {
                total
            }
        }
    }
}

/// The timeout a command carries to the server, in milliseconds, 0 for the
/// server's own: the socket timeout the command runs with when the call has
/// a total timeout, and none when it has not.
pub const fn server_timeout(socket: u32, total: u32) -> u32 {
    if total > 0 {
        socket_timeout(socket, total)
    } else {
        0
    }
}

/// The socket timeout of one try, in milliseconds, 0 for none: the socket
/// timeout the command runs with, or the time the call has left when that
/// is less (as Java's `SyncCommand` shortens it before a retry). A
/// connection drops the call's deadline once the request is written, so
/// this is what keeps the reads of a late try from waiting a whole socket
/// timeout past the deadline.
///
/// The time left is counted in whole milliseconds, rounded up, and is never
/// 0: 0 would mean no timeout.
pub fn try_timeout(socket_timeout: u32, left: Left) -> u32 {
    let left = match left {
        Left::Unbounded => return socket_timeout,
        Left::For(left) => {
            let millis = left.as_millis() + u128::from(left.subsec_nanos() % 1_000_000 != 0);
            u32::try_from(millis).unwrap_or(u32::MAX).max(1)
        }
        Left::Nothing => 1,
    };
    if socket_timeout == 0 || left < socket_timeout {
        left
    } else {
        socket_timeout
    }
}

/// The socket timeout of a read, in milliseconds: the one the command runs
/// with, or [`DEFAULT_SOCKET_TIMEOUT`] when it has none.
pub const fn read_timeout(socket_timeout: u32) -> u32 {
    if socket_timeout > 0 {
        socket_timeout
    } else {
        DEFAULT_SOCKET_TIMEOUT
    }
}

/// How long one read or write on a connection waits: the socket timeout
/// of the read or the time the call has left, whichever is less. No time
/// once the deadline has passed: the read then fails at once.
pub fn io_wait(socket: Duration, left: Left) -> Duration {
    match left {
        Left::Unbounded => socket,
        Left::For(left) => left.min(socket),
        Left::Nothing => Duration::ZERO,
    }
}

/// Whether a node with `errors` in the current window is sent a command.
/// A limit of 0 is no limit.
pub const fn breaker_admits(max_error_rate: usize, errors: usize) -> bool {
    max_error_rate == 0 || errors <= max_error_rate
}

/// A node's own error ceiling for the next window: twice the last one after
/// a window within it, up to the cluster's limit, and half of it after a
/// window over it, down to 1.
pub const fn next_ceiling(max_error_rate: usize, ceiling: usize, errors: usize) -> usize {
    if errors <= ceiling {
        let doubled = ceiling.saturating_mul(2);
        if doubled < max_error_rate {
            doubled
        } else {
            max_error_rate
        }
    } else if ceiling >= 2 {
        ceiling / 2
    } else {
        1
    }
}

#[cfg(kani)]
mod proofs {
    use super::*;

    /// Any budget a call can be in. The multiplier is 1: the sleep it gives
    /// is proved apart, in `the_next_sleep_is_never_shorter_and_never_past_the_cap`.
    fn any_budget() -> Budget {
        let budget = Budget {
            max_retries: kani::any(),
            tries: kani::any(),
            sleep: if kani::any() { Some(any_millis()) } else { None },
            multiplier: 1.0,
            waits: kani::any(),
            resumed: kani::any(),
        };
        kani::assume(budget.waits <= POOL_EMPTY_MAX_WAITS);
        budget
    }

    fn any_millis() -> Duration {
        Duration::from_millis(u64::from(kani::any::<u32>()))
    }

    fn any_duration() -> Duration {
        let nanos: u32 = kani::any();
        kani::assume(nanos < 1_000_000_000);
        Duration::new(kani::any(), nanos)
    }

    fn any_left() -> Left {
        match kani::any::<u8>() % 3 {
            0 => Left::Unbounded,
            1 => Left::For(any_millis()),
            _ => Left::Nothing,
        }
    }

    /// What is left of the budget, as a number that every pass makes
    /// smaller: the tries not yet made, and two for each wait not yet made
    /// (a wait gives one try back).
    fn measure(budget: &Budget) -> u128 {
        (budget.max_retries as u128 + 1 - budget.tries as u128)
            + 2 * (POOL_EMPTY_MAX_WAITS - budget.waits) as u128
    }

    #[kani::proof]
    fn a_call_makes_at_most_one_try_more_than_its_retries() {
        let mut budget = any_budget();
        let before = budget.tries;
        kani::assume(before < usize::MAX);
        if matches!(budget.next(kani::any(), any_left()), Next::Stop(_)) {
            assert_eq!(budget.tries, before);
            return;
        }
        if budget.begin(any_left()) {
            assert_eq!(budget.tries, before + 1);
            assert!(budget.tries as u128 <= budget.max_retries as u128 + 1);
        } else {
            assert_eq!(budget.tries, before);
        }
    }

    #[kani::proof]
    fn the_first_try_is_always_made_and_a_command_that_is_not_retried_gets_no_other() {
        let mut budget = any_budget();
        let (tries, retried) = (budget.tries, kani::any());
        let next = budget.next(retried, any_left());
        if tries == 0 {
            assert_eq!(next, Next::Try);
        } else if !retried {
            assert_eq!(next, Next::Stop(Stop::NotRetried));
        } else if tries > budget.max_retries {
            assert_eq!(next, Next::Stop(Stop::Retries));
        } else {
            assert_ne!(next, Next::Stop(Stop::NotRetried));
            assert_ne!(next, Next::Stop(Stop::Retries));
        }
    }

    /// A pass that waited for a connection has spent no try, and the pass
    /// after it starts that try again: it is no retry and does not sleep.
    #[kani::proof]
    fn a_wait_for_a_connection_spends_no_try_and_the_try_starts_again() {
        let mut budget = any_budget();
        let (tries, waits, retried) = (budget.tries, budget.waits, kani::any());
        kani::assume(tries < usize::MAX);
        if matches!(budget.next(retried, any_left()), Next::Stop(_)) || !budget.begin(any_left()) {
            return;
        }
        let sleep = budget.sleep;
        if budget.wait_for_connection() {
            assert!(waits < POOL_EMPTY_MAX_WAITS);
            assert_eq!((budget.tries, budget.waits), (tries, waits + 1));
            assert_eq!(budget.next(retried, any_left()), Next::Try);
            assert_eq!(budget.sleep, sleep);
        } else {
            assert_eq!(waits, POOL_EMPTY_MAX_WAITS);
            assert_eq!((budget.tries, budget.waits), (tries + 1, waits));
        }
    }

    /// After a try that failed, the next pass is a retry with the sleep of
    /// the policy, whatever happened before that try: a wait for a
    /// connection before it does not make it a first try again.
    #[kani::proof]
    fn a_try_that_failed_is_followed_by_a_retry() {
        let mut budget = any_budget();
        kani::assume(budget.tries < usize::MAX);
        if matches!(budget.next(true, any_left()), Next::Stop(_)) || !budget.begin(any_left()) {
            return;
        }
        // The try ran and failed.
        let sleep = budget.sleep;
        let next = budget.next(true, Left::Unbounded);
        if budget.tries > budget.max_retries {
            assert_eq!(next, Next::Stop(Stop::Retries));
        } else {
            assert_eq!(next, Next::Retry { sleep });
        }
    }

    #[kani::proof]
    fn no_sleep_ends_after_the_deadline_and_no_try_starts_after_it() {
        let mut budget = any_budget();
        let left = any_left();
        let asked = budget.sleep;
        if let Next::Retry { sleep: Some(sleep) } = budget.next(kani::any(), left) {
            assert_eq!(Some(sleep), asked);
            match left {
                Left::Unbounded => (),
                Left::For(left) => assert!(sleep <= left),
                Left::Nothing => unreachable!("a sleep was started after the deadline"),
            }
        }

        let mut budget = any_budget();
        let (tries, left) = (budget.tries, any_left());
        if budget.begin(left) {
            assert_ne!(left, Left::Nothing);
        } else {
            assert_eq!(left, Left::Nothing);
            assert_eq!(budget.tries, tries);
        }
    }

    /// A call with no deadline ends: every pass that does not stop leaves
    /// less of the budget, whether its try ran or waited for a connection.
    #[kani::proof]
    fn every_pass_of_a_call_with_no_deadline_leaves_less_of_its_budget() {
        let mut budget = any_budget();
        // A count of tries that is at the end of its type counts no more:
        // no call makes that many.
        kani::assume(budget.tries < usize::MAX);
        kani::assume(budget.tries as u128 <= budget.max_retries as u128 + 1);
        let before = measure(&budget);
        if matches!(budget.next(true, Left::Unbounded), Next::Stop(_)) {
            return;
        }
        assert!(budget.begin(Left::Unbounded));
        if kani::any() {
            budget.wait_for_connection();
        }
        assert!(budget.tries as u128 <= budget.max_retries as u128 + 1);
        assert!(measure(&budget) < before);
    }

    #[kani::proof]
    fn the_next_sleep_is_never_shorter_and_never_past_the_cap() {
        let current = any_duration();
        let product = if kani::any() { Some(any_duration()) } else { None };
        let next = grown(current, product);
        assert!(next >= current);
        assert!(next <= current.max(MAX_RETRY_INTERVAL));
        match product {
            Some(product) if product >= current && product <= MAX_RETRY_INTERVAL => assert_eq!(next, product),
            Some(_) => (),
            None => assert_eq!(next, current.max(MAX_RETRY_INTERVAL)),
        }
    }

    #[kani::proof]
    fn the_server_is_told_the_timeout_the_command_runs_with() {
        let (socket, total): (u32, u32) = (kani::any(), kani::any());
        let runs_with = socket_timeout(socket, total);
        assert!(socket == 0 || runs_with <= socket);
        assert!(total == 0 || runs_with <= total);
        assert!(runs_with == socket || runs_with == total);
        assert_eq!(runs_with == 0, socket == 0 && total == 0);

        let told = server_timeout(socket, total);
        assert_eq!(told == 0, total == 0);
        if total > 0 {
            assert_eq!(told, runs_with);
            assert!(told <= total);
        }
    }

    #[kani::proof]
    fn a_read_waits_no_longer_than_the_socket_timeout_or_the_time_left() {
        let millis: u32 = kani::any();
        assert!(read_timeout(millis) > 0);
        assert!(read_timeout(millis) == millis || (millis == 0 && read_timeout(millis) == DEFAULT_SOCKET_TIMEOUT));

        let socket = any_duration();
        let left = match kani::any::<u8>() % 3 {
            0 => Left::Unbounded,
            1 => Left::For(any_duration()),
            _ => Left::Nothing,
        };
        let wait = io_wait(socket, left);
        assert!(wait <= socket);
        match left {
            Left::Unbounded => assert_eq!(wait, socket),
            Left::For(left) => assert!(wait <= left && (wait == left || wait == socket)),
            Left::Nothing => assert_eq!(wait, Duration::ZERO),
        }
    }

    #[kani::proof]
    fn a_try_runs_with_the_socket_timeout_or_the_time_left() {
        let socket: u32 = kani::any();
        assert_eq!(try_timeout(socket, Left::Unbounded), socket);
        assert_eq!(try_timeout(socket, Left::Nothing), 1);

        // Whole seconds and a part: enough for every rounding.
        let (secs, nanos): (u16, u32) = (kani::any(), kani::any());
        kani::assume(nanos < 1_000_000_000);
        let left = Duration::new(u64::from(secs), nanos);
        let timeout = try_timeout(socket, Left::For(left));
        assert!(timeout >= 1);
        assert!(socket == 0 || timeout <= socket);
        let whole = u64::from(secs) * 1000 + u64::from(nanos / 1_000_000);
        let up = whole + u64::from(nanos % 1_000_000 != 0);
        assert!(u64::from(timeout) <= up.max(1));
        if socket == 0 || u64::from(socket) > up.max(1) {
            assert_eq!(u64::from(timeout), up.max(1));
        }
    }

    #[kani::proof]
    fn a_node_is_refused_only_over_a_limit_that_is_set_and_its_ceiling_stays_within_it() {
        let (max, errors, ceiling): (usize, usize, usize) = (kani::any(), kani::any(), kani::any());
        assert_eq!(breaker_admits(max, errors), max == 0 || errors <= max);
        assert!(breaker_admits(max, 0));

        kani::assume(max > 0 && ceiling >= 1 && ceiling <= max);
        let next = next_ceiling(max, ceiling, errors);
        assert!(next >= 1 && next <= max);
        if errors <= ceiling {
            assert!(next >= ceiling);
        } else {
            assert!(next <= ceiling);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// What a try of a simulated call does.
    #[derive(Clone, Copy, PartialEq, Eq, Debug)]
    enum Try {
        Fails,
        /// Finds no connection in the pool.
        Waits,
        Succeeds,
    }

    /// A call as the loops run it, on a clock that only sleeps move.
    #[derive(Debug, Default, PartialEq, Eq)]
    struct Call {
        /// The tries that ran: not the ones given back for a wait.
        tries: usize,
        /// Passes that prepared a retry.
        retries: usize,
        sleeps: Vec<Duration>,
        stop: Option<Stop>,
        reported: u32,
        /// The time the call took.
        took: Duration,
    }

    const WAIT: Duration = Duration::from_millis(1);

    /// Runs a call whose tries do what `script` says, then `rest` for ever.
    fn run(mut budget: Budget, deadline: Option<Duration>, retried: bool, script: &[Try], rest: Try) -> Call {
        let mut call = Call::default();
        let mut script = script.iter().copied();
        let left = |now: Duration| match deadline {
            None => Left::Unbounded,
            Some(deadline) => deadline.checked_sub(now).map_or(Left::Nothing, Left::For),
        };
        for _pass in 0..100_000 {
            match budget.next(retried, left(call.took)) {
                Next::Try => (),
                Next::Retry { sleep } => {
                    call.retries += 1;
                    if let Some(sleep) = sleep {
                        call.sleeps.push(sleep);
                        call.took += sleep;
                    }
                }
                Next::Stop(stop) => {
                    call.stop = Some(stop);
                    break;
                }
            }
            if !budget.begin(left(call.took)) {
                call.stop = Some(Stop::Deadline);
                break;
            }
            match script.next().unwrap_or(rest) {
                Try::Succeeds => {
                    call.tries += 1;
                    break;
                }
                Try::Fails => call.tries += 1,
                Try::Waits => {
                    if budget.wait_for_connection() {
                        call.took += WAIT;
                    } else {
                        call.tries += 1;
                    }
                }
            }
        }
        call.reported = budget.tries_u32();
        call
    }

    fn plain(max_retries: usize) -> Budget {
        Budget::new(max_retries, None, 1.0)
    }

    fn sleeping(max_retries: usize, millis: u64, multiplier: f64) -> Budget {
        Budget::new(max_retries, Some(Duration::from_millis(millis)), multiplier)
    }

    const fn ms(millis: u64) -> Duration {
        Duration::from_millis(millis)
    }

    #[test]
    fn a_call_whose_tries_all_fail_makes_one_more_than_its_retries() {
        for max_retries in 0..20 {
            let call = run(plain(max_retries), None, true, &[], Try::Fails);
            assert_eq!(call.tries, max_retries + 1);
            assert_eq!(call.retries, max_retries);
            assert_eq!(call.reported as usize, max_retries + 1);
            assert_eq!(call.stop, Some(Stop::Retries));
        }
    }

    #[test]
    fn a_try_that_succeeds_ends_the_call() {
        let call = run(plain(5), None, true, &[Try::Fails, Try::Fails, Try::Succeeds], Try::Fails);
        assert_eq!((call.tries, call.retries, call.stop), (3, 2, None));
    }

    #[test]
    fn a_command_that_is_not_retried_is_tried_once() {
        for max_retries in [0, 1, 5] {
            let call = run(plain(max_retries), None, false, &[], Try::Fails);
            assert_eq!((call.tries, call.retries), (1, 0));
            assert_eq!(call.stop, Some(Stop::NotRetried));
        }
        // A wait for a connection is not its one try.
        let call = run(plain(0), None, false, &[Try::Waits, Try::Waits], Try::Fails);
        assert_eq!((call.tries, call.stop), (1, Some(Stop::NotRetried)));
    }

    #[test]
    fn the_largest_retry_count_is_no_limit_on_the_tries() {
        let call = run(sleeping(usize::MAX, 10, 1.0), Some(ms(1000)), true, &[], Try::Fails);
        assert_eq!(call.stop, Some(Stop::Deadline));
        assert_eq!(call.tries, 101);

        let mut budget = plain(usize::MAX);
        budget.tries = usize::MAX;
        assert!(budget.begin(Left::Unbounded));
        assert_eq!(budget.tries(), usize::MAX);
        assert_eq!(budget.tries_u32(), u32::MAX);
        // More tries than an error can count are reported as the most it can.
        #[cfg(target_pointer_width = "64")]
        {
            budget.tries = 1 << 32;
            assert_eq!(budget.tries_u32(), u32::MAX);
        }
        budget.tries = 7;
        assert_eq!(budget.tries_u32(), 7);
        budget.tries = usize::MAX;
        assert_eq!(budget.next(true, Left::Unbounded), Next::Retry { sleep: None });
    }

    #[test]
    fn a_wait_for_a_connection_spends_no_retry() {
        // With no retry at all, a call still waits for its connection.
        let call = run(plain(0), None, true, &[Try::Waits, Try::Waits, Try::Waits, Try::Succeeds], Try::Fails);
        assert_eq!((call.tries, call.retries, call.stop, call.reported), (1, 0, None, 1));

        let script = [Try::Waits, Try::Fails, Try::Waits, Try::Waits, Try::Fails, Try::Waits];
        let call = run(sleeping(2, 50, 1.0), None, true, &script, Try::Fails);
        assert_eq!((call.tries, call.retries, call.reported), (3, 2, 3));
        assert_eq!(call.sleeps, [ms(50), ms(50)]);
        assert_eq!(call.took, ms(100) + 4 * WAIT);
    }

    /// The try after a wait is not a retry, and the pass after that try is.
    #[test]
    fn a_retry_after_a_wait_for_a_connection_is_prepared_and_sleeps() {
        for waits in 1..4 {
            let mut script = vec![Try::Waits; waits];
            script.extend([Try::Fails, Try::Succeeds]);
            let call = run(sleeping(3, 50, 1.0), None, true, &script, Try::Fails);
            assert_eq!((call.tries, call.retries), (2, 1), "{waits} waits");
            assert_eq!(call.sleeps, [ms(50)], "{waits} waits");
        }
        // A wait in the middle of a retry does not prepare it twice.
        let script = [Try::Fails, Try::Waits, Try::Waits, Try::Fails, Try::Succeeds];
        let call = run(sleeping(3, 50, 1.0), None, true, &script, Try::Fails);
        assert_eq!((call.tries, call.retries), (3, 2));
        assert_eq!(call.sleeps, [ms(50), ms(50)]);
    }

    #[test]
    fn a_call_stops_waiting_for_a_connection_after_the_most_waits() {
        let call = run(plain(0), None, true, &[], Try::Waits);
        assert_eq!((call.tries, call.stop), (1, Some(Stop::Retries)));
        assert_eq!(call.took, WAIT * POOL_EMPTY_MAX_WAITS as u32);

        let call = run(plain(3), None, true, &[], Try::Waits);
        assert_eq!((call.tries, call.retries, call.stop), (4, 3, Some(Stop::Retries)));

        // With a deadline the waits end with it.
        let call = run(plain(3), Some(ms(20)), true, &[], Try::Waits);
        assert_eq!((call.tries, call.stop), (0, Some(Stop::Deadline)));
        assert_eq!(call.took, ms(21));
    }

    #[test]
    fn the_sleeps_grow_by_the_multiplier_up_to_the_cap() {
        let call = run(sleeping(4, 500, 2.0), None, true, &[], Try::Fails);
        assert_eq!(call.sleeps, [ms(500), ms(1000), ms(2000), ms(4000)]);

        let call = run(sleeping(4, 10_000, 3.0), None, true, &[], Try::Fails);
        assert_eq!(call.sleeps, [ms(10_000), ms(30_000), ms(60_000), ms(60_000)]);

        for multiplier in [1.0, 0.5, 0.0, -2.0, f64::NAN, f64::INFINITY, f64::NEG_INFINITY] {
            let call = run(sleeping(3, 500, multiplier), None, true, &[], Try::Fails);
            assert_eq!(call.sleeps, [ms(500); 3], "multiplier {multiplier}");
        }

        let call = run(plain(3), None, true, &[], Try::Fails);
        assert_eq!(call.sleeps, []);
    }

    /// A first sleep above the cap is the policy's own: growing it must not
    /// make it shorter.
    #[test]
    fn a_sleep_never_gets_shorter() {
        let call = run(sleeping(3, 120_000, 2.0), None, true, &[], Try::Fails);
        assert_eq!(call.sleeps, [ms(120_000); 3]);

        let mut multipliers = vec![1.000_000_1, 1.5, 2.0, 10.0, 1e9, 1e300, f64::MAX];
        multipliers.extend([f64::MIN_POSITIVE, 1.0 + f64::EPSILON]);
        for multiplier in multipliers {
            for millis in [0u64, 1, 999, 59_999, 60_000, 60_001, u64::from(u32::MAX)] {
                let current = ms(millis);
                let next = next_retry_interval(current, multiplier);
                assert!(next >= current, "{current:?} x {multiplier} gave {next:?}");
                assert!(next <= current.max(MAX_RETRY_INTERVAL), "{current:?} x {multiplier} gave {next:?}");
            }
        }
        assert_eq!(next_retry_interval(Duration::MAX, 2.0), Duration::MAX);
        assert_eq!(next_retry_interval(ms(1), f64::MAX), MAX_RETRY_INTERVAL);
    }

    #[test]
    fn a_call_makes_no_try_and_starts_no_sleep_past_its_deadline() {
        // Tries at 0, 100, 200 and 300 ms; the sleep to 400 would end on the
        // deadline and is taken, the one after it is not.
        let call = run(sleeping(100, 100, 1.0), Some(ms(400)), true, &[], Try::Fails);
        assert_eq!((call.tries, call.stop), (5, Some(Stop::Deadline)));
        assert_eq!(call.took, ms(400));

        let call = run(sleeping(100, 100, 1.0), Some(ms(399)), true, &[], Try::Fails);
        assert_eq!((call.tries, call.took), (4, ms(300)));

        // A sleep longer than the whole timeout: one try.
        let call = run(sleeping(5, 5000, 1.0), Some(ms(800)), true, &[], Try::Fails);
        assert_eq!((call.tries, call.sleeps.len(), call.stop), (1, 0, Some(Stop::Deadline)));

        let mut budget = plain(5);
        assert!(budget.begin(Left::For(Duration::ZERO)));
        assert!(!budget.begin(Left::Nothing));
        assert_eq!(budget.tries(), 1);
        // With no sleep, the deadline is the try's to find.
        assert_eq!(budget.next(true, Left::Nothing), Next::Retry { sleep: None });
        // With one, no sleep starts after the deadline.
        let mut budget = sleeping(5, 1, 1.0);
        assert!(budget.begin(Left::Unbounded));
        assert_eq!(budget.next(true, Left::Nothing), Next::Stop(Stop::Deadline));
    }

    #[test]
    fn the_time_left_is_measured_to_the_deadline() {
        let now = Instant::now();
        assert_eq!(Left::at(None, now), Left::Unbounded);
        assert_eq!(Left::at(Some(now), now), Left::For(Duration::ZERO));
        assert_eq!(Left::at(Some(now + ms(7)), now), Left::For(ms(7)));
        assert_eq!(Left::at(Some(now), now + Duration::from_nanos(1)), Left::Nothing);
        assert_eq!(Left::now(None), Left::Unbounded);
        assert!(matches!(Left::now(Some(now + ms(60_000))), Left::For(left) if left > ms(59_000)));
    }

    #[test]
    fn a_command_runs_with_the_smaller_timeout_and_tells_the_server() {
        for (socket, total, runs_with, told) in [
            (0, 0, 0, 0),
            (100, 0, 100, 0),
            (0, 700, 700, 700),
            (200, 700, 200, 200),
            (900, 700, 700, 700),
            (700, 700, 700, 700),
            (u32::MAX, 1, 1, 1),
            (1, u32::MAX, 1, 1),
        ] {
            assert_eq!(socket_timeout(socket, total), runs_with, "socket {socket}, total {total}");
            assert_eq!(server_timeout(socket, total), told, "socket {socket}, total {total}");
        }
    }

    #[test]
    fn a_try_runs_with_the_socket_timeout_or_the_time_left() {
        assert_eq!(try_timeout(350, Left::Unbounded), 350);
        assert_eq!(try_timeout(0, Left::Unbounded), 0);
        assert_eq!(try_timeout(350, Left::For(ms(400))), 350);
        assert_eq!(try_timeout(350, Left::For(ms(350))), 350);
        assert_eq!(try_timeout(350, Left::For(ms(46))), 46);
        assert_eq!(try_timeout(0, Left::For(ms(46))), 46);
        // Rounded up, and never no timeout.
        assert_eq!(try_timeout(350, Left::For(Duration::from_micros(46_001))), 47);
        assert_eq!(try_timeout(350, Left::For(Duration::from_nanos(1))), 1);
        assert_eq!(try_timeout(350, Left::For(Duration::ZERO)), 1);
        assert_eq!(try_timeout(350, Left::Nothing), 1);
        assert_eq!(try_timeout(0, Left::Nothing), 1);
        assert_eq!(try_timeout(0, Left::For(Duration::MAX)), u32::MAX);
        assert_eq!(try_timeout(9, Left::For(Duration::MAX)), 9);
    }

    #[test]
    fn a_read_waits_for_the_socket_timeout_or_the_time_left() {
        assert_eq!((read_timeout(100), read_timeout(0), read_timeout(u32::MAX)), (100, 30_000, u32::MAX));
        assert_eq!(io_wait(ms(100), Left::Unbounded), ms(100));
        assert_eq!(io_wait(ms(100), Left::For(ms(40))), ms(40));
        assert_eq!(io_wait(ms(100), Left::For(ms(400))), ms(100));
        assert_eq!(io_wait(ms(100), Left::For(ms(100))), ms(100));
        assert_eq!(io_wait(ms(100), Left::For(Duration::ZERO)), Duration::ZERO);
        assert_eq!(io_wait(ms(100), Left::Nothing), Duration::ZERO);
    }

    #[test]
    fn a_node_is_refused_over_its_limit_and_its_ceiling_follows_its_windows() {
        assert!(breaker_admits(0, usize::MAX));
        assert!(breaker_admits(2, 0) && breaker_admits(2, 2));
        assert!(!breaker_admits(2, 3) && !breaker_admits(1, usize::MAX));

        // A window over the ceiling halves it, down to 1.
        assert_eq!(next_ceiling(100, 100, 101), 50);
        assert_eq!(next_ceiling(100, 3, 4), 1);
        assert_eq!(next_ceiling(100, 2, 3), 1);
        assert_eq!(next_ceiling(100, 1, 2), 1);
        // A window within it doubles it, up to the limit.
        assert_eq!(next_ceiling(100, 1, 1), 2);
        assert_eq!(next_ceiling(100, 30, 0), 60);
        assert_eq!(next_ceiling(100, 60, 60), 100);
        assert_eq!(next_ceiling(100, 100, 0), 100);
        assert_eq!(next_ceiling(usize::MAX, usize::MAX - 1, 0), usize::MAX);
    }
}
