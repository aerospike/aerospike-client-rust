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

//! Periodic seed candidate refresh, on a discovery task of its own or on the
//! tend task.

#![allow(clippy::redundant_pub_crate)]

use std::sync::atomic::{AtomicBool, AtomicU32, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::panic::AssertUnwindSafe;
use std::time::Duration;

use aerospike_rt::time::Instant;
use futures::channel::{mpsc, oneshot};
use futures::future::{select, Either};
use futures::{FutureExt, StreamExt};

use crate::discovery::{
    panic_text, DiscoveryExecutionMode, SeedCandidateContext, SeedCandidateProvider,
    SeedMergePolicy,
};
use crate::errors::{Error, Result};
use crate::locks::lock;
use crate::net::Host;
use crate::policy::ClientPolicy;

/// Consecutive overruns after which the provider is disabled, in tend mode.
pub(crate) const MAX_OVERRUNS: u32 = 3;

/// Calls the seed candidate provider and merges each result into the seed
/// list per the merge policy.
///
/// A provider that needs no periodic refresh is called once, at
/// construction. One that does is refreshed in one of two modes
/// ([`DiscoveryExecutionMode`]):
///
/// * thread: a discovery task started at construction makes every refresh,
///   the first included, and publishes each merged list; the tend picks the
///   published list up and never calls the provider. A refresh is measured
///   against the refresh timeout, not cut short by it.
/// * tend: the first refresh runs in the constructor and later ones on the
///   tend task, each measured against the tend refresh deadline and not cut
///   short by it either; three consecutive overruns disable the provider.
pub(crate) struct SeedRefresher {
    shared: Arc<Shared>,
    periodic: bool,
    threaded: bool,
    /// The provider is the built-in static one.
    is_static: bool,
    tend_refresh_deadline: u32,
    tripped: AtomicBool,
    /// Wakes the discovery task: an urgent refresh, a stop, a cancel.
    /// Dropping it stops the task, so a refresher that is dropped without
    /// being closed leaves no task behind.
    wake: mpsc::UnboundedSender<()>,
    /// The other end, until the discovery task takes it.
    wake_rx: Mutex<Option<mpsc::UnboundedReceiver<()>>>,
    /// Resolves when the discovery task has closed the provider and exited.
    done: Mutex<Option<oneshot::Receiver<()>>>,
}

/// What the refresher and its discovery task both use.
struct Shared {
    provider: Arc<dyn SeedCandidateProvider>,
    cluster_name: Option<String>,
    static_seeds: Vec<Host>,
    merge_policy: SeedMergePolicy,
    refresh_interval: u32,
    refresh_timeout: u32,
    overrun_count: AtomicU32,
    /// The tend count the next refresh of the discovery task reports.
    last_tend_count: AtomicU64,
    provider_closed: AtomicBool,
    state: Mutex<State>,
}

/// The discovery task's state.
#[derive(Default)]
struct State {
    /// The first refresh, for the constructor that waits for it.
    first: Option<(Vec<Host>, Option<Error>)>,
    /// The constructor stopped waiting: the first refresh is published like
    /// a later one when it returns.
    first_abandoned: bool,
    /// A refresh is running.
    refreshing: bool,
    /// A refresh was asked for ahead of the interval.
    urgent: bool,
    /// When the last urgent refresh was accepted.
    last_urgent: Option<Instant>,
    /// Whether the task is to exit, and how.
    stop: Stop,
    /// The latest merged list, until the tend takes it.
    published: Option<Vec<Host>>,
}

/// What the discovery task has been told about exiting.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
enum Stop {
    /// Keep refreshing.
    #[default]
    No,
    /// Exit after the refresh in flight, if any.
    AfterRefresh,
    /// Drop the refresh in flight and exit.
    Now,
}

impl std::fmt::Debug for SeedRefresher {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SeedRefresher")
            .field("provider", &self.shared.provider.name())
            .field("merge_policy", &self.shared.merge_policy)
            .field("periodic", &self.periodic)
            .field("threaded", &self.threaded)
            .field("tripped", &self.is_tripped())
            .finish_non_exhaustive()
    }
}

/// What one tend decided about the seed list.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum Refresh {
    /// Nothing new: not due, disabled, failed or overran. Keep the list.
    Keep,
    /// Publish this list. It may be empty: an empty answer is an answer, and
    /// under `Replace` it leaves the client with no seed.
    Publish(Vec<Host>),
}

impl SeedRefresher {
    pub(crate) fn new(
        provider: Arc<dyn SeedCandidateProvider>,
        policy: &ClientPolicy,
        static_seeds: Vec<Host>,
    ) -> Self {
        let periodic = provider.needs_periodic_refresh();
        let is_static = provider.name() == crate::discovery::STATIC_PROVIDER;
        let threaded =
            periodic && policy.discovery_execution_mode == DiscoveryExecutionMode::Thread;
        // A built-in provider's default can depend on the mode.
        let mode = if threaded {
            DiscoveryExecutionMode::Thread
        } else {
            DiscoveryExecutionMode::Tend
        };
        let provider = provider.for_execution_mode(mode).unwrap_or(provider);
        let (wake, wake_rx) = mpsc::unbounded();
        SeedRefresher {
            shared: Arc::new(Shared {
                provider,
                cluster_name: policy.cluster_name.clone(),
                static_seeds,
                merge_policy: policy.discovery_merge_policy,
                refresh_interval: policy.discovery_refresh_interval,
                refresh_timeout: policy.discovery_refresh_timeout,
                overrun_count: AtomicU32::new(0),
                last_tend_count: AtomicU64::new(0),
                provider_closed: AtomicBool::new(false),
                state: Mutex::new(State::default()),
            }),
            periodic,
            threaded,
            is_static,
            tend_refresh_deadline: policy.discovery_tend_refresh_deadline,
            tripped: AtomicBool::new(false),
            wake,
            wake_rx: Mutex::new(Some(wake_rx)),
            done: Mutex::new(None),
        }
    }

    pub(crate) fn provider_name(&self) -> String {
        self.shared.provider.name()
    }

    /// Whether the provider is the built-in one that answers with the
    /// configured seeds.
    pub(crate) const fn is_static(&self) -> bool {
        self.is_static
    }

    /// Whether a discovery task makes the refreshes.
    pub(crate) const fn is_threaded(&self) -> bool {
        self.threaded
    }

    /// Combines the static seeds with `discovered` per the merge policy.
    pub(crate) fn merge(&self, discovered: &[Host], init: bool) -> Vec<Host> {
        self.shared.merge(discovered, init)
    }

    /// The provider's answer at construction: its hosts, or an empty list
    /// and the error when it failed (logged at warning level).
    ///
    /// In thread mode this starts the discovery task, which makes the first
    /// refresh, and waits for it for at most the refresh timeout. A first
    /// refresh that takes longer is an error here, and is published for the
    /// tend when it returns.
    pub(crate) async fn initial(&self) -> (Vec<Host>, Option<Error>) {
        let wake_rx = if self.threaded {
            lock(&self.wake_rx).take()
        } else {
            None
        };
        let (hosts, error) = match wake_rx {
            Some(wake_rx) => self.first_from_task(wake_rx).await,
            None => match self.shared.candidates(0).await {
                Ok(hosts) => (hosts, None),
                Err(e) => (Vec::new(), Some(e)),
            },
        };
        if let Some(e) = &error {
            warn!(
                "Seed candidate provider {} failed: {e}",
                self.shared.provider.name()
            );
        }
        (hosts, error)
    }

    /// Starts the discovery task and waits for its first refresh.
    async fn first_from_task(
        &self,
        wake_rx: mpsc::UnboundedReceiver<()>,
    ) -> (Vec<Host>, Option<Error>) {
        let (first_tx, first_rx) = oneshot::channel();
        let (done_tx, done_rx) = oneshot::channel();
        lock(&self.shared.state).refreshing = true;
        *lock(&self.done) = Some(done_rx);
        drop(aerospike_rt::spawn(Shared::run(
            Arc::clone(&self.shared),
            wake_rx,
            first_tx,
            done_tx,
        )));

        let limit = Duration::from_millis(u64::from(self.shared.refresh_timeout));
        // An elapsed wait and a task that ended early both show as no first
        // result below.
        let _ = aerospike_rt::timeout(limit, first_rx).await;
        let mut state = lock(&self.shared.state);
        let first = state.first.take();
        if first.is_none() {
            state.first_abandoned = true;
        }
        drop(state);
        first.unwrap_or_else(|| {
            (
                Vec::new(),
                Some(Error::timeout(format!(
                    "First refresh did not complete within the discovery refresh timeout {}ms",
                    self.shared.refresh_timeout
                ))),
            )
        })
    }

    /// Asks the discovery task to refresh now, without waiting for it.
    /// Called by a tend that finds no active node. Honoured at most once per
    /// refresh interval; does nothing in tend mode or while a refresh is
    /// running.
    pub(crate) fn request_refresh(&self) {
        if !self.threaded {
            return;
        }
        let interval = Duration::from_millis(u64::from(self.shared.refresh_interval));
        let mut state = lock(&self.shared.state);
        let recent = state.last_urgent.is_some_and(|at| at.elapsed() < interval);
        if recent || state.refreshing || state.stop != Stop::No {
            return;
        }
        state.urgent = true;
        state.last_urgent = Some(Instant::now());
        drop(state);
        let _ = self.wake.unbounded_send(());
    }

    /// One tend iteration. In thread mode, takes the list the discovery
    /// task published since the last tend, if any. In tend mode, refreshes
    /// when due and merges the result.
    ///
    /// The tend refresh deadline is measured, not enforced: a refresh that
    /// runs past it holds the tend until it returns, and its answer is
    /// published like one in time. Only a provider that promised to honour
    /// a deadline is refreshed here, and the third overrun running is the
    /// last call it gets.
    pub(crate) async fn tend(&self, tend_count: u64, tend_interval: u32) -> Refresh {
        if self.threaded {
            self.shared
                .last_tend_count
                .store(tend_count, Ordering::Relaxed);
            let published = lock(&self.shared.state).published.take();
            return published.map_or(Refresh::Keep, Refresh::Publish);
        }
        if !self.periodic || self.is_tripped() {
            return Refresh::Keep;
        }
        let every = u64::from((self.shared.refresh_interval / tend_interval.max(1)).max(1));
        if tend_count % every != 0 {
            return Refresh::Keep;
        }

        let deadline = Duration::from_millis(u64::from(self.tend_refresh_deadline));
        let begin = Instant::now();
        let result = self.shared.candidates(tend_count).await;
        let elapsed = begin.elapsed();

        let refresh = match result {
            // Whatever the merge leaves is published, an empty list too. An
            // empty answer says there is no candidate now, which is not the
            // same as no answer; keeping the previous list in its place
            // would have the client re-seed from hosts the provider has
            // withdrawn.
            Ok(hosts) => Refresh::Publish(self.merge(&hosts, false)),
            Err(e) => {
                warn!("Seed candidate refresh failed: {e}");
                Refresh::Keep
            }
        };

        if elapsed <= deadline {
            self.shared.overrun_count.store(0, Ordering::Relaxed);
            return refresh;
        }
        let count = self.shared.overrun_count.fetch_add(1, Ordering::Relaxed) + 1;
        warn!(
            "Seed candidate refresh took {}ms, exceeding tend deadline {}ms. Consecutive overruns: {count}",
            elapsed.as_millis(),
            self.tend_refresh_deadline
        );
        if count >= MAX_OVERRUNS {
            self.tripped.store(true, Ordering::Relaxed);
            error!(
                "Seed candidate provider exceeded tend deadline {count} consecutive times. \
                 Provider disabled for this client and the last published seeds kept"
            );
        }
        refresh
    }

    /// Closes the provider, once. Call after the last `tend` has returned.
    ///
    /// In thread mode the discovery task closes it as it exits: this stops
    /// the task and waits for a refresh in flight for at most the refresh
    /// timeout. A refresh still running then is cancelled, and the task
    /// closes the provider as soon as the refresh lets go.
    pub(crate) async fn close(&self) {
        if self.threaded {
            let done = lock(&self.done).take();
            {
                let mut state = lock(&self.shared.state);
                if state.stop != Stop::No {
                    return;
                }
                state.stop = Stop::AfterRefresh;
            }
            if let Some(done) = done {
                let _ = self.wake.unbounded_send(());
                let limit = Duration::from_millis(u64::from(self.shared.refresh_timeout));
                if aerospike_rt::timeout(limit, done).await.is_err() {
                    lock(&self.shared.state).stop = Stop::Now;
                    let _ = self.wake.unbounded_send(());
                }
                return;
            }
        }
        self.shared.close_provider().await;
    }

    /// Refreshes that took longer than their limit: consecutive ones in tend
    /// mode, all of them in thread mode.
    #[cfg(test)]
    pub(crate) fn overrun_count(&self) -> u32 {
        self.shared.overrun_count.load(Ordering::Relaxed)
    }

    pub(crate) fn is_tripped(&self) -> bool {
        self.tripped.load(Ordering::Relaxed)
    }
}

impl Shared {
    fn merge(&self, discovered: &[Host], init: bool) -> Vec<Host> {
        self.merge_policy.merge(&self.static_seeds, discovered, init)
    }

    /// One call of the provider, and the hosts of its answer that can be
    /// connected to.
    async fn candidates(&self, tend_count: u64) -> Result<Vec<Host>> {
        let ctx = SeedCandidateContext::new(
            self.cluster_name.clone(),
            self.static_seeds.clone(),
            tend_count,
        );
        // A provider is the application's code. One that panics has failed
        // this refresh, as one that returned an error has: the task or the
        // tend that called it goes on to the next.
        let answer = AssertUnwindSafe(self.provider.refresh_seed_candidates(&ctx))
            .catch_unwind()
            .await
            .map_err(|panic| {
                Error::client_error(format!(
                    "Seed candidate provider {} panicked: {}",
                    self.provider.name(),
                    panic_text(&*panic)
                ))
            })?;
        self.checked(answer?)
    }

    /// A provider's answer, refused whole when one of its hosts cannot be
    /// connected to: an empty name, or port 0 (a port is 1 to 65535, and a
    /// `Host` holds any `u16`). The error names the host by its place in
    /// the answer. A host that is a configured seed is taken as it is.
    fn checked(&self, hosts: Vec<Host>) -> Result<Vec<Host>> {
        for (index, host) in hosts.iter().enumerate() {
            let configured = self
                .static_seeds
                .iter()
                .any(|seed| seed.name == host.name && seed.port == host.port);
            if configured {
                continue;
            }
            let reason = if host.name.is_empty() {
                "an empty name".to_string()
            } else if host.port == 0 {
                "port 0 outside 1-65535".to_string()
            } else {
                continue;
            };
            return Err(Error::client_error(format!(
                "Seed candidate provider {} returned invalid host at index {index}: host {}:{} \
                 has {reason}",
                self.provider.name(),
                host.name,
                host.port
            )));
        }
        Ok(hosts)
    }

    /// The discovery task: the first refresh, then one per refresh interval
    /// or sooner when asked, until stopped. Closes the provider as it
    /// exits, so the close never runs beside a refresh.
    async fn run(
        self: Arc<Self>,
        mut wake: mpsc::UnboundedReceiver<()>,
        first_tx: oneshot::Sender<()>,
        done_tx: oneshot::Sender<()>,
    ) {
        let interval = Duration::from_millis(u64::from(self.refresh_interval));
        let mut begin = Instant::now();

        if let Some(result) = self.refresh(&mut wake, 0).await {
            let mut late_error = None;
            {
                let mut state = lock(&self.state);
                state.refreshing = false;
                match (state.first_abandoned, result) {
                    (false, Ok(hosts)) => state.first = Some((hosts, None)),
                    (false, Err(e)) => state.first = Some((Vec::new(), Some(e))),
                    (true, Ok(hosts)) => state.published = Some(self.merge(&hosts, true)),
                    (true, Err(e)) => late_error = Some(e),
                }
            }
            self.check_overrun(begin);
            if let Some(e) = late_error {
                warn!("Seed candidate refresh failed: {e}");
            }
            // The constructor may have stopped waiting.
            let _ = first_tx.send(());

            let mut next = begin + interval;
            while self.wait(&mut wake, next).await {
                begin = Instant::now();
                next = begin + interval;
                let tend_count = self.last_tend_count.load(Ordering::Relaxed);
                let Some(result) = self.refresh(&mut wake, tend_count).await else {
                    break;
                };
                self.check_overrun(begin);
                match result {
                    Ok(hosts) => {
                        let merged = self.merge(&hosts, false);
                        lock(&self.state).published = Some(merged);
                    }
                    Err(e) => warn!("Seed candidate refresh failed: {e}"),
                }
            }
        }

        self.close_provider().await;
        // Nobody may be waiting.
        let _ = done_tx.send(());
    }

    /// One refresh on the discovery task. `None` when it was cancelled: the
    /// close stopped waiting for it, or the refresher was dropped.
    async fn refresh(
        &self,
        wake: &mut mpsc::UnboundedReceiver<()>,
        tend_count: u64,
    ) -> Option<Result<Vec<Host>>> {
        let mut refresh = Box::pin(self.candidates(tend_count));
        loop {
            match select(&mut refresh, wake.next()).await {
                Either::Left((result, _)) => return Some(result),
                Either::Right((None, _)) => return None,
                Either::Right((Some(()), _)) => {
                    if lock(&self.state).stop == Stop::Now {
                        return None;
                    }
                }
            }
        }
    }

    /// Waits for the next refresh: until `next`, or an urgent request.
    /// `false` when the task is to stop.
    async fn wait(&self, wake: &mut mpsc::UnboundedReceiver<()>, next: Instant) -> bool {
        lock(&self.state).refreshing = false;
        loop {
            let remaining = next.saturating_duration_since(Instant::now());
            {
                let mut state = lock(&self.state);
                if state.stop != Stop::No {
                    return false;
                }
                if state.urgent || remaining.is_zero() {
                    state.urgent = false;
                    state.refreshing = true;
                    return true;
                }
            }
            let sleep = Box::pin(aerospike_rt::sleep(remaining));
            if let Either::Left((None, _)) = select(wake.next(), sleep).await {
                // The refresher is gone.
                return false;
            }
        }
    }

    /// Counts and logs a refresh that took longer than the refresh timeout.
    /// Its result is applied all the same.
    fn check_overrun(&self, begin: Instant) {
        let elapsed = begin.elapsed().as_millis();
        if elapsed > u128::from(self.refresh_timeout) {
            let count = self.overrun_count.fetch_add(1, Ordering::Relaxed) + 1;
            warn!(
                "Seed candidate refresh took {elapsed}ms, exceeding refresh timeout {}ms. Overruns: {count}",
                self.refresh_timeout
            );
        }
    }

    async fn close_provider(&self) {
        if self.provider_closed.swap(true, Ordering::SeqCst) {
            return;
        }
        close_provider_guarded(&*self.provider).await;
    }
}

/// A provider's `close`. Its error and its panic are warnings: the client
/// closes, or fails its construction, all the same.
pub(crate) async fn close_provider_guarded(provider: &dyn SeedCandidateProvider) {
    match AssertUnwindSafe(provider.close()).catch_unwind().await {
        Ok(Ok(())) => {}
        Ok(Err(e)) => warn!("Seed candidate provider {} close failed: {e}", provider.name()),
        Err(panic) => warn!(
            "Seed candidate provider {} close panicked: {}",
            provider.name(),
            panic_text(&*panic)
        ),
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::AtomicUsize;

    use super::*;

    fn h(name: &str) -> Host {
        Host::new(name, 3000)
    }

    /// A provider whose every call is scripted: hosts, an error, or a sleep
    /// past the deadline.
    struct Scripted {
        calls: AtomicUsize,
        script: Vec<Step>,
        closed: AtomicUsize,
        contexts: Mutex<Vec<SeedCandidateContext>>,
        /// Calls that returned: one that was cancelled never does.
        returned: AtomicUsize,
        /// Lets a `Block` step return.
        released: AtomicBool,
        deadline: bool,
    }

    #[derive(Clone)]
    enum Step {
        Hosts(Vec<Host>),
        Fail,
        /// These hosts, after so many milliseconds.
        SlowHosts(u64, Vec<Host>),
        /// A failure, after so many milliseconds.
        SlowFail(u64),
        /// These hosts, once the test releases the provider.
        Block(Vec<Host>),
    }

    #[async_trait::async_trait]
    impl SeedCandidateProvider for Scripted {
        async fn refresh_seed_candidates(&self, ctx: &SeedCandidateContext) -> Result<Vec<Host>> {
            lock(&self.contexts).push(ctx.clone());
            let n = self.calls.fetch_add(1, Ordering::SeqCst);
            let result = match self.script.get(n).cloned().unwrap_or(Step::Hosts(vec![])) {
                Step::Hosts(hosts) => Ok(hosts),
                Step::Fail => Err(Error::client_error("scripted failure")),
                Step::SlowHosts(ms, hosts) => {
                    aerospike_rt::sleep(Duration::from_millis(ms)).await;
                    Ok(hosts)
                }
                Step::SlowFail(ms) => {
                    aerospike_rt::sleep(Duration::from_millis(ms)).await;
                    Err(Error::client_error("scripted failure"))
                }
                Step::Block(hosts) => {
                    while !self.released.load(Ordering::SeqCst) {
                        aerospike_rt::sleep(Duration::from_millis(5)).await;
                    }
                    Ok(hosts)
                }
            };
            self.returned.fetch_add(1, Ordering::SeqCst);
            result
        }
        fn needs_periodic_refresh(&self) -> bool {
            true
        }
        fn supports_deadline(&self) -> bool {
            self.deadline
        }
        async fn close(&self) -> Result<()> {
            self.closed.fetch_add(1, Ordering::SeqCst);
            Ok(())
        }
    }

    fn scripted(script: Vec<Step>) -> Arc<Scripted> {
        Arc::new(Scripted {
            calls: AtomicUsize::new(0),
            script,
            closed: AtomicUsize::new(0),
            contexts: Mutex::new(Vec::new()),
            returned: AtomicUsize::new(0),
            released: AtomicBool::new(false),
            deadline: true,
        })
    }

    fn policy(interval: u32, deadline: u32) -> ClientPolicy {
        ClientPolicy {
            tend_interval: 1000,
            discovery_execution_mode: DiscoveryExecutionMode::Tend,
            discovery_refresh_interval: interval,
            discovery_tend_refresh_deadline: deadline,
            ..ClientPolicy::default()
        }
    }

    #[aerospike_macro::test]
    async fn calls_provider_once_per_refresh_interval_in_tends() {
        let provider = scripted(vec![Step::Hosts(vec![h("d1")]), Step::Hosts(vec![h("d2")]), Step::Hosts(vec![h("d3")])]);
        let r = SeedRefresher::new(provider.clone(), &policy(30_000, 100), vec![h("s1")]);
        for tend in 1..30 {
            assert_eq!(r.tend(tend, 1000).await, Refresh::Keep, "tend {tend}");
        }
        assert_eq!(provider.calls.load(Ordering::SeqCst), 0);
        assert_eq!(r.tend(30, 1000).await, Refresh::Publish(vec![h("s1"), h("d1")]));
        assert_eq!(r.tend(60, 1000).await, Refresh::Publish(vec![h("s1"), h("d2")]));
        assert_eq!(provider.calls.load(Ordering::SeqCst), 2);
        let contexts = lock(&provider.contexts);
        assert_eq!(contexts[0].tend_iteration, 30);
        assert_eq!(contexts[0].configured_seeds, vec![h("s1")]);
        assert_eq!(contexts[1].tend_iteration, 60);
    }

    #[aerospike_macro::test]
    async fn a_failing_refresh_keeps_the_list_and_an_empty_one_is_published() {
        let provider = scripted(vec![Step::Fail, Step::Hosts(vec![])]);
        let p = ClientPolicy {
            discovery_merge_policy: SeedMergePolicy::Replace,
            ..policy(1000, 100)
        };
        let r = SeedRefresher::new(provider.clone(), &p, vec![h("s1")]);
        assert_eq!(r.tend(1, 1000).await, Refresh::Keep);
        assert_eq!(r.overrun_count(), 0);
        // REPLACE after init with an empty result: an empty list is a valid
        // answer, and it is the seed list from here on.
        assert_eq!(r.tend(2, 1000).await, Refresh::Publish(vec![]));
    }

    /// What an empty refresh leaves under each merge policy: the static
    /// seeds where the policy still uses them, nothing under `Replace`.
    #[aerospike_macro::test]
    async fn an_empty_refresh_publishes_what_the_merge_policy_leaves() {
        for (merge, left) in [
            (SeedMergePolicy::Merge, vec![h("s1")]),
            (SeedMergePolicy::DiscoveryOnly, vec![h("s1")]),
            (SeedMergePolicy::Replace, vec![]),
        ] {
            let provider = scripted(vec![Step::Hosts(vec![])]);
            let p = ClientPolicy {
                discovery_merge_policy: merge,
                ..policy(1000, 100)
            };
            let r = SeedRefresher::new(provider, &p, vec![h("s1")]);
            assert_eq!(r.tend(1, 1000).await, Refresh::Publish(left), "{merge:?}");
        }
    }

    /// A host that cannot be connected to, with an empty name or port 0,
    /// fails the whole answer and is named by its place in it, at
    /// construction and on a refresh. A host that is a configured seed is
    /// taken as it is.
    #[aerospike_macro::test]
    async fn an_invalid_host_fails_the_refresh() {
        let seed = Host::new("s0", 0);
        let provider = scripted(vec![
            Step::Hosts(vec![h("d1"), Host::new("d0", 0)]),
            Step::Hosts(vec![Host::new("", 3000), h("d2")]),
            Step::Hosts(vec![seed.clone(), h("d3")]),
        ]);
        let r = SeedRefresher::new(provider, &policy(1000, 100), vec![h("s1"), seed.clone()]);

        let (hosts, error) = r.initial().await;
        assert!(hosts.is_empty(), "{hosts:?}");
        let message = error.expect("the first answer is refused").to_string();
        for part in ["returned invalid host at index 1", "d0", "port 0 outside 1-65535"] {
            assert!(message.contains(part), "{part} not in: {message}");
        }
        // A refused refresh publishes nothing: the list before it is kept.
        assert_eq!(r.tend(1, 1000).await, Refresh::Keep);
        assert_eq!(r.tend(2, 1000).await, Refresh::Publish(vec![h("s1"), seed, h("d3")]));
        r.close().await;
    }

    /// The tend deadline is measured, not enforced: the tend waits for a
    /// late answer and publishes it, a late failure keeps the list, and the
    /// third overrun running disables the provider on the list it published
    /// last.
    #[aerospike_macro::test]
    async fn a_late_refresh_is_published_and_three_overruns_keep_the_last_list() {
        let provider = scripted(vec![
            Step::SlowHosts(150, vec![h("d1")]),
            Step::Hosts(vec![h("d2")]),
            Step::SlowFail(150),
            Step::SlowHosts(150, vec![h("d3")]),
            Step::SlowHosts(150, vec![h("d4")]),
            Step::Hosts(vec![h("never")]),
        ]);
        let r = SeedRefresher::new(provider.clone(), &policy(1000, 100), vec![h("s1")]);
        let started = Instant::now();
        assert_eq!(r.tend(1, 1000).await, Refresh::Publish(vec![h("s1"), h("d1")]));
        // The refresh is waited out, not cancelled at the deadline.
        assert!(started.elapsed() >= Duration::from_millis(150), "{:?}", started.elapsed());
        assert_eq!(returned(&provider), 1);
        assert_eq!(r.overrun_count(), 1);
        // A refresh in time resets the count.
        assert_eq!(r.tend(2, 1000).await, Refresh::Publish(vec![h("s1"), h("d2")]));
        assert_eq!(r.overrun_count(), 0);
        // A late failure is an overrun that publishes nothing.
        assert_eq!(r.tend(3, 1000).await, Refresh::Keep);
        assert_eq!(r.overrun_count(), 1);
        assert_eq!(r.tend(4, 1000).await, Refresh::Publish(vec![h("s1"), h("d3")]));
        assert!(!r.is_tripped());
        // The third consecutive overrun trips, and its answer is published
        // like the others: the list is the last one the provider gave.
        assert_eq!(r.tend(5, 1000).await, Refresh::Publish(vec![h("s1"), h("d4")]));
        assert_eq!(r.overrun_count(), 3);
        assert!(r.is_tripped());
        // Disabled for good: the provider is not called again.
        for tend_count in 6..20 {
            assert_eq!(r.tend(tend_count, 1000).await, Refresh::Keep);
        }
        assert_eq!(provider.calls.load(Ordering::SeqCst), 5);
        r.close().await;
        assert_eq!(provider.closed.load(Ordering::SeqCst), 1);
    }

    #[aerospike_macro::test]
    async fn merge_policies_apply_on_refresh() {
        for (policy_kind, expected) in [
            (SeedMergePolicy::Merge, vec![h("s1"), h("d1")]),
            (SeedMergePolicy::Replace, vec![h("d1")]),
            (SeedMergePolicy::DiscoveryOnly, vec![h("d1")]),
        ] {
            let provider = scripted(vec![Step::Hosts(vec![h("d1")])]);
            let p = ClientPolicy {
                discovery_merge_policy: policy_kind,
                ..policy(1000, 100)
            };
            let r = SeedRefresher::new(provider, &p, vec![h("s1")]);
            assert_eq!(r.tend(1, 1000).await, Refresh::Publish(expected), "{policy_kind:?}");
        }
    }

    #[aerospike_macro::test]
    async fn initial_failure_is_an_empty_result_with_the_error() {
        let provider = scripted(vec![Step::Fail]);
        let r = SeedRefresher::new(provider.clone(), &policy(1000, 100), vec![h("s1")]);
        let (hosts, err) = r.initial().await;
        assert!(hosts.is_empty());
        assert!(err.is_some());
        assert_eq!(lock(&provider.contexts)[0].tend_iteration, 0);
        assert_eq!(r.merge(&hosts, true), vec![h("s1")]);
        assert_eq!(r.provider_name(), provider.name());
    }

    #[aerospike_macro::test]
    async fn non_periodic_provider_does_no_tend_work() {
        let r = SeedRefresher::new(
            Arc::new(crate::discovery::StaticSeedCandidateProvider::new(vec![h("x")])),
            &policy(1000, 100),
            vec![h("s1")],
        );
        assert_eq!(r.tend(1, 1000).await, Refresh::Keep);
        assert_eq!(r.tend(1000, 1000).await, Refresh::Keep);
        // Thread mode is the default, and starts no task for it.
        assert!(!r.is_threaded());
    }

    // ----------------------------------------------------------------
    // Thread mode
    // ----------------------------------------------------------------

    /// A thread-mode policy: refresh every `interval` ms, each expected
    /// within `timeout` ms.
    fn threaded(interval: u32, timeout: u32) -> ClientPolicy {
        ClientPolicy {
            tend_interval: interval.min(1000),
            discovery_refresh_interval: interval,
            discovery_refresh_timeout: timeout,
            ..ClientPolicy::default()
        }
    }

    /// The constructor's part: the first refresh and the list it leaves.
    async fn start(r: &SeedRefresher) -> Vec<Host> {
        let (hosts, _) = r.initial().await;
        r.merge(&hosts, true)
    }

    async fn until(what: &str, condition: impl Fn() -> bool) {
        let deadline = Instant::now() + Duration::from_secs(8);
        while !condition() {
            assert!(Instant::now() < deadline, "timed out waiting for {what}");
            aerospike_rt::sleep(Duration::from_millis(5)).await;
        }
    }

    /// Tends until the discovery task has published a list.
    async fn next_published(r: &SeedRefresher) -> Vec<Host> {
        let deadline = Instant::now() + Duration::from_secs(8);
        loop {
            if let Refresh::Publish(seeds) = r.tend(1, 1000).await {
                return seeds;
            }
            assert!(Instant::now() < deadline, "timed out waiting for a published list");
            aerospike_rt::sleep(Duration::from_millis(5)).await;
        }
    }

    /// Tends until the discovery task has published `expected`. A list an
    /// earlier refresh published and no tend has taken yet comes first: a
    /// refresh counts as returned before its list is published.
    async fn published(r: &SeedRefresher, expected: &[Host]) {
        let deadline = Instant::now() + Duration::from_secs(8);
        loop {
            if next_published(r).await == expected {
                return;
            }
            assert!(Instant::now() < deadline, "timed out waiting for {expected:?}");
        }
    }

    fn calls(provider: &Scripted) -> usize {
        provider.calls.load(Ordering::SeqCst)
    }

    fn returned(provider: &Scripted) -> usize {
        provider.returned.load(Ordering::SeqCst)
    }

    fn closed(provider: &Scripted) -> usize {
        provider.closed.load(Ordering::SeqCst)
    }

    #[aerospike_macro::test]
    async fn the_discovery_task_makes_every_refresh_and_the_tend_only_reads() {
        let provider = scripted(vec![
            Step::Hosts(vec![h("d1")]),
            Step::Hosts(vec![h("d2")]),
            Step::Block(vec![]),
        ]);
        let r = SeedRefresher::new(provider.clone(), &threaded(60, 1000), vec![h("s1")]);
        assert!(r.is_threaded());
        assert_eq!(start(&r).await, vec![h("s1"), h("d1")]);
        // The tend never calls the provider: it hands its count over and
        // takes what was published.
        assert_eq!(r.tend(7, 1000).await, Refresh::Keep);
        assert_eq!(calls(&provider), 1);
        until("the third refresh", || calls(&provider) == 3).await;
        assert_eq!(r.tend(8, 1000).await, Refresh::Publish(vec![h("s1"), h("d2")]));
        // A list is published once.
        assert_eq!(r.tend(9, 1000).await, Refresh::Keep);
        assert_eq!(calls(&provider), 3);
        {
            let contexts = lock(&provider.contexts);
            assert_eq!(contexts[0].tend_iteration, 0);
            assert_eq!(contexts[1].tend_iteration, 7);
            assert_eq!(contexts[1].configured_seeds, vec![h("s1")]);
        }
        assert_eq!(r.overrun_count(), 0);
        provider.released.store(true, Ordering::SeqCst);
        r.close().await;
    }

    /// The first refresh is waited for at most the refresh timeout. The
    /// client goes on with what the merge policy leaves, and the refresh is
    /// published when it returns.
    #[aerospike_macro::test]
    async fn a_slow_first_refresh_falls_back_and_is_published_when_it_returns() {
        let provider = scripted(vec![Step::SlowHosts(400, vec![h("d1")]), Step::Block(vec![])]);
        let r = SeedRefresher::new(provider.clone(), &threaded(60_000, 100), vec![h("s1")]);
        let begin = Instant::now();
        let (hosts, error) = r.initial().await;
        let elapsed = begin.elapsed();
        assert!(
            elapsed >= Duration::from_millis(100) && elapsed < Duration::from_millis(300),
            "{elapsed:?}"
        );
        assert!(hosts.is_empty());
        let error = error.expect("a first refresh that is late is an error").to_string();
        assert!(
            error.contains("First refresh did not complete within the discovery refresh timeout 100ms"),
            "{error}"
        );
        let seeds = r.merge(&hosts, true);
        assert_eq!(seeds, vec![h("s1")]);

        assert_eq!(next_published(&r).await, vec![h("s1"), h("d1")]);
        assert_eq!(r.overrun_count(), 1);
        assert_eq!(calls(&provider), 1);
        r.close().await;
    }

    /// With no static seed, a late first refresh leaves no seed at all: the
    /// error is what the constructor fails with.
    #[aerospike_macro::test]
    async fn a_slow_first_refresh_without_a_fallback_leaves_no_seed() {
        let provider = scripted(vec![Step::SlowHosts(300, vec![h("d1")])]);
        let r = SeedRefresher::new(provider.clone(), &threaded(60_000, 100), vec![]);
        let (hosts, error) = r.initial().await;
        assert!(error.is_some());
        assert!(r.merge(&hosts, true).is_empty());
        // The constructor fails and drops the refresher: the task ends and
        // closes the provider, with nobody waiting for it.
        drop(r);
        until("the provider to be closed", || closed(&provider) == 1).await;
        assert_eq!(calls(&provider), 1);
    }

    #[aerospike_macro::test]
    async fn a_first_refresh_that_fails_late_publishes_nothing() {
        let provider = scripted(vec![Step::SlowFail(250), Step::Block(vec![])]);
        let r = SeedRefresher::new(provider.clone(), &threaded(60_000, 100), vec![h("s1")]);
        assert_eq!(start(&r).await, vec![h("s1")]);
        until("the first refresh to return", || returned(&provider) == 1).await;
        aerospike_rt::sleep(Duration::from_millis(30)).await;
        assert_eq!(r.tend(1, 1000).await, Refresh::Keep);
        assert_eq!(r.overrun_count(), 1);
        r.close().await;
    }

    /// An urgent request wakes the task ahead of the interval. It is dropped
    /// while a refresh runs, and honoured once per refresh interval.
    #[aerospike_macro::test]
    async fn an_urgent_refresh_is_dropped_during_a_refresh_and_paced_by_the_interval() {
        let provider = scripted(vec![
            Step::Hosts(vec![h("a")]),
            Step::Block(vec![h("b")]),
            Step::Hosts(vec![h("c")]),
            Step::Block(vec![]),
        ]);
        let r = SeedRefresher::new(provider.clone(), &threaded(500, 5000), vec![]);
        assert_eq!(start(&r).await, vec![h("a")]);

        // Dropped: the second refresh is running.
        until("the second refresh", || calls(&provider) == 2).await;
        r.request_refresh();
        provider.released.store(true, Ordering::SeqCst);
        until("the second refresh to return", || returned(&provider) == 2).await;
        provider.released.store(false, Ordering::SeqCst);
        aerospike_rt::sleep(Duration::from_millis(150)).await;
        assert_eq!(calls(&provider), 2, "a request made during a refresh starts none");

        // Honoured: the task is idle, and a refresh starts at once.
        let begin = Instant::now();
        r.request_refresh();
        until("the urgent refresh", || calls(&provider) == 3).await;
        assert!(begin.elapsed() < Duration::from_millis(200), "{:?}", begin.elapsed());
        until("the urgent refresh to return", || returned(&provider) == 3).await;
        published(&r, &[h("c")]).await;

        // Paced: a second request within the refresh interval starts none.
        aerospike_rt::sleep(Duration::from_millis(20)).await;
        r.request_refresh();
        aerospike_rt::sleep(Duration::from_millis(150)).await;
        assert_eq!(calls(&provider), 3, "one urgent refresh per refresh interval");

        provider.released.store(true, Ordering::SeqCst);
        r.close().await;
    }

    #[aerospike_macro::test]
    async fn an_urgent_request_does_nothing_in_tend_mode() {
        let provider = scripted(vec![Step::Hosts(vec![h("a")])]);
        let r = SeedRefresher::new(provider.clone(), &policy(1000, 100), vec![]);
        assert!(!r.is_threaded());
        assert_eq!(start(&r).await, vec![h("a")]);
        r.request_refresh();
        aerospike_rt::sleep(Duration::from_millis(100)).await;
        assert_eq!(calls(&provider), 1);
        r.close().await;
        assert_eq!(closed(&provider), 1);
    }

    /// The refresh timeout is measured, not enforced: a late answer is
    /// applied, a late failure keeps the list, and no number of overruns
    /// disables the provider.
    #[aerospike_macro::test]
    async fn an_overrun_is_counted_and_applied_and_overruns_never_trip() {
        let provider = scripted(vec![
            Step::Hosts(vec![h("a")]),
            Step::SlowHosts(160, vec![h("b")]),
            Step::SlowHosts(160, vec![h("c")]),
            Step::SlowHosts(160, vec![]),
            Step::SlowFail(160),
            Step::Block(vec![]),
        ]);
        let p = ClientPolicy {
            discovery_merge_policy: SeedMergePolicy::Replace,
            ..threaded(50, 100)
        };
        let r = SeedRefresher::new(provider.clone(), &p, vec![h("s1")]);
        assert_eq!(start(&r).await, vec![h("s1"), h("a")]);

        until("the second refresh to return", || returned(&provider) == 2).await;
        assert_eq!(next_published(&r).await, vec![h("b")]);
        assert_eq!(r.overrun_count(), 1);
        // A late empty answer is an answer too: under replace, no seed.
        until("the fourth refresh to return", || returned(&provider) == 4).await;
        published(&r, &[]).await;
        // A late failure publishes nothing.
        until("the sixth refresh", || calls(&provider) == 6).await;
        assert_eq!(r.tend(1, 1000).await, Refresh::Keep);
        assert_eq!(r.overrun_count(), 4);
        assert!(!r.is_tripped());
        r.close().await;
    }

    #[aerospike_macro::test]
    async fn close_waits_for_a_refresh_in_flight() {
        let provider = scripted(vec![
            Step::Hosts(vec![h("a")]),
            Step::SlowHosts(300, vec![h("b")]),
        ]);
        let r = SeedRefresher::new(provider.clone(), &threaded(50, 3000), vec![]);
        start(&r).await;
        until("the second refresh", || calls(&provider) == 2).await;
        let begin = Instant::now();
        r.close().await;
        let elapsed = begin.elapsed();
        assert_eq!(returned(&provider), 2, "the refresh in flight was waited for");
        assert_eq!(closed(&provider), 1, "the provider is closed when close returns");
        assert!(elapsed < Duration::from_millis(2000), "{elapsed:?}");
        assert_eq!(calls(&provider), 2);
        // A second close does nothing.
        r.close().await;
        assert_eq!(closed(&provider), 1);
    }

    /// Close gives a refresh in flight the refresh timeout and no more: the
    /// refresh is then cancelled, and the provider closed once, after it.
    #[aerospike_macro::test]
    async fn close_waits_at_most_the_refresh_timeout() {
        let provider = scripted(vec![Step::Hosts(vec![h("a")]), Step::Block(vec![h("b")])]);
        let r = SeedRefresher::new(provider.clone(), &threaded(50, 200), vec![]);
        start(&r).await;
        until("the second refresh", || calls(&provider) == 2).await;
        let begin = Instant::now();
        r.close().await;
        let elapsed = begin.elapsed();
        assert!(
            elapsed >= Duration::from_millis(200) && elapsed < Duration::from_millis(400),
            "{elapsed:?}"
        );
        until("the provider to be closed", || closed(&provider) == 1).await;
        assert_eq!(returned(&provider), 1, "the blocked refresh was cancelled");
        aerospike_rt::sleep(Duration::from_millis(100)).await;
        assert_eq!(calls(&provider), 2);
        assert_eq!(closed(&provider), 1);
    }

    #[aerospike_macro::test]
    async fn close_stops_an_idle_discovery_task() {
        let provider = scripted(vec![Step::Hosts(vec![h("a")])]);
        let r = SeedRefresher::new(provider.clone(), &threaded(60_000, 10_000), vec![]);
        start(&r).await;
        let begin = Instant::now();
        r.close().await;
        assert!(begin.elapsed() < Duration::from_millis(1000), "{:?}", begin.elapsed());
        assert_eq!(closed(&provider), 1);
        assert_eq!(calls(&provider), 1);
    }

    /// A refresher that was never started closes the provider itself.
    #[aerospike_macro::test]
    async fn a_refresher_closed_twice_closes_the_provider_once() {
        let provider = scripted(vec![]);
        let r = SeedRefresher::new(provider.clone(), &policy(1000, 100), vec![]);
        r.close().await;
        r.close().await;
        assert_eq!(closed(&provider), 1);
    }

    #[aerospike_macro::test]
    async fn close_without_a_first_refresh_closes_the_provider() {
        let provider = scripted(vec![]);
        let r = SeedRefresher::new(provider.clone(), &threaded(60_000, 10_000), vec![]);
        r.close().await;
        assert_eq!(closed(&provider), 1);
        assert_eq!(calls(&provider), 0);
    }

    /// The mode and range checks of client construction.
    #[test]
    fn mode_and_range_checks() {
        let periodic = |deadline: bool| -> Option<Arc<dyn SeedCandidateProvider>> {
            let mut provider = scripted(vec![]);
            Arc::get_mut(&mut provider).unwrap().deadline = deadline;
            Some(provider)
        };
        let base = || ClientPolicy {
            tend_interval: 250,
            ..ClientPolicy::default()
        };
        let tend = DiscoveryExecutionMode::Tend;
        let cases: Vec<(ClientPolicy, Option<&str>)> = vec![
            // Thread mode, the default: no deadline support is asked for.
            (ClientPolicy { seed_candidate_provider: periodic(false), ..base() }, None),
            (
                ClientPolicy {
                    seed_candidate_provider: periodic(false),
                    discovery_refresh_interval: 100,
                    ..base()
                },
                Some("Discovery refresh interval 100 must be greater or equal to the tend interval 250"),
            ),
            (
                ClientPolicy {
                    seed_candidate_provider: periodic(false),
                    discovery_refresh_timeout: 0,
                    ..base()
                },
                Some("Invalid discovery refresh timeout: 0. Must be > 0"),
            ),
            // The tend deadline is not looked at in thread mode.
            (
                ClientPolicy {
                    seed_candidate_provider: periodic(false),
                    discovery_tend_refresh_deadline: 0,
                    ..base()
                },
                None,
            ),
            // Tend mode.
            (
                ClientPolicy {
                    seed_candidate_provider: periodic(true),
                    discovery_execution_mode: tend,
                    ..base()
                },
                None,
            ),
            (
                ClientPolicy {
                    seed_candidate_provider: periodic(false),
                    discovery_execution_mode: tend,
                    ..base()
                },
                Some(
                    "A seed candidate provider that needs periodic refresh must support a \
                     deadline in discovery execution mode tend",
                ),
            ),
            (
                ClientPolicy {
                    seed_candidate_provider: periodic(true),
                    discovery_execution_mode: tend,
                    discovery_refresh_interval: 100,
                    ..base()
                },
                Some("Discovery refresh interval 100 must be greater or equal to the tend interval 250"),
            ),
            (
                ClientPolicy {
                    seed_candidate_provider: periodic(true),
                    discovery_execution_mode: tend,
                    discovery_tend_refresh_deadline: 126,
                    ..base()
                },
                Some("Invalid discovery tend refresh deadline: 126. Must be > 0 and <= tend interval / 2 (125)"),
            ),
            // The refresh timeout is not looked at in tend mode.
            (
                ClientPolicy {
                    seed_candidate_provider: periodic(true),
                    discovery_execution_mode: tend,
                    discovery_refresh_timeout: 0,
                    ..base()
                },
                None,
            ),
            // A provider that is called once imposes nothing in either mode.
            (
                ClientPolicy {
                    seed_candidate_provider: Some(Arc::new(
                        crate::discovery::StaticSeedCandidateProvider::new(vec![h("x")]),
                    )),
                    discovery_refresh_interval: 1,
                    discovery_refresh_timeout: 0,
                    discovery_tend_refresh_deadline: 0,
                    ..base()
                },
                None,
            ),
        ];
        for (n, (policy, expected)) in cases.into_iter().enumerate() {
            let result = policy.validate();
            match expected {
                None => assert!(result.is_ok(), "case {n}: {:?}", result.err()),
                Some(message) => {
                    let error = result.expect_err("an invalid policy").to_string();
                    assert!(error.contains(message), "case {n}: {error}");
                }
            }
        }
    }

    /// The timeout of a built-in provider must fit the limit of the mode,
    /// and a `dns` timeout that was not set follows the mode.
    #[test]
    fn a_built_in_provider_timeout_must_fit_the_mode() {
        let dns = |timeout: Option<u32>| -> Option<Arc<dyn SeedCandidateProvider>> {
            let mut builder = crate::discovery::dns::DnsSeedCandidateProvider::builder()
                .names(["seeds.example.com"])
                .servers(["127.0.0.1:1"]);
            if let Some(timeout) = timeout {
                builder = builder.timeout(timeout);
            }
            Some(Arc::new(builder.build().unwrap()))
        };
        let tend = DiscoveryExecutionMode::Tend;
        let cases: Vec<(ClientPolicy, Option<&str>)> = vec![
            (ClientPolicy { seed_candidate_provider: dns(None), ..ClientPolicy::default() }, None),
            (
                ClientPolicy {
                    seed_candidate_provider: dns(None),
                    discovery_execution_mode: tend,
                    ..ClientPolicy::default()
                },
                None,
            ),
            (
                ClientPolicy {
                    seed_candidate_provider: dns(Some(300)),
                    discovery_refresh_timeout: 200,
                    ..ClientPolicy::default()
                },
                Some("DNS seed provider timeout 300 must be less or equal to the discovery refresh timeout 200"),
            ),
            // The thread-mode default of 2000 ms is checked like a set one.
            (
                ClientPolicy {
                    seed_candidate_provider: dns(None),
                    discovery_refresh_timeout: 1500,
                    ..ClientPolicy::default()
                },
                Some("DNS seed provider timeout 2000 must be less or equal to the discovery refresh timeout 1500"),
            ),
            (
                ClientPolicy {
                    seed_candidate_provider: dns(Some(150)),
                    discovery_execution_mode: tend,
                    ..ClientPolicy::default()
                },
                Some("DNS seed provider timeout 150 must be less or equal to the discovery tend refresh deadline 100"),
            ),
        ];
        for (n, (policy, expected)) in cases.into_iter().enumerate() {
            let result = policy.validate();
            match expected {
                None => assert!(result.is_ok(), "case {n}: {:?}", result.err()),
                Some(message) => {
                    let error = result.expect_err("an invalid policy").to_string();
                    assert!(error.contains(message), "case {n}: {error}");
                }
            }
        }
    }
}
