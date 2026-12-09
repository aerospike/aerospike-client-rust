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

//! The decisions of a transaction, as functions of plain values: what a
//! commit and an abort do in each state, which state follows each outcome of
//! a step, and when a command, a commit or an abort may start.
//!
//! `Client::commit`, `Client::abort`, `TxnRoll` and `Txn` call these and do
//! the I/O. The Kani harnesses at the end prove the rules for every state
//! and every outcome; `proofs/client/README.md` lists them.

use crate::txn::TxnState;

/// What `Client::commit` does with a transaction in a state.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CommitPlan {
    /// Verify the reads, then mark, roll forward and close.
    Verify,
    /// The reads were verified by an earlier commit: mark, roll forward and
    /// close. Also the one way on after a commit in doubt.
    Mark,
    /// The transaction is committed and the commit that marked it did not
    /// finish (its roll failed, or its future was dropped): roll forward
    /// what is left and close. No mark is sent.
    FinishRoll,
    /// Nothing is sent: the transaction is committed and its commit finished.
    AlreadyCommitted,
    /// Nothing is sent: the transaction was aborted.
    RefuseAborted,
}

/// What `Client::abort` does with a transaction in a state.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AbortPlan {
    /// Roll back and close.
    RollBack,
    /// The transaction is aborted and the abort did not finish (its roll
    /// failed, or its future was dropped): roll back what is left and close.
    FinishRollBack,
    /// Nothing is sent: the transaction is aborted and its abort finished.
    AlreadyAborted,
    /// Nothing is sent: the transaction was committed.
    RefuseCommitted,
    /// Nothing is sent: a commit failed in doubt, the server may be rolling
    /// the transaction forward, and a roll back could undo writes it keeps.
    RefuseCommitFailed,
}

/// `end_finished`: the commit or the abort that ended the transaction did
/// all of its work, every write rolled and the monitor closed. It says
/// nothing of a transaction that has not ended.
pub const fn commit_plan(state: TxnState, end_finished: bool) -> CommitPlan {
    match state {
        TxnState::Open => CommitPlan::Verify,
        TxnState::Verified | TxnState::CommitFailed => CommitPlan::Mark,
        TxnState::Committed if end_finished => CommitPlan::AlreadyCommitted,
        TxnState::Committed => CommitPlan::FinishRoll,
        TxnState::Aborted => CommitPlan::RefuseAborted,
    }
}

/// `end_finished` as for [`commit_plan`].
pub const fn abort_plan(state: TxnState, end_finished: bool) -> AbortPlan {
    match state {
        TxnState::Open | TxnState::Verified => AbortPlan::RollBack,
        TxnState::CommitFailed => AbortPlan::RefuseCommitFailed,
        TxnState::Committed => AbortPlan::RefuseCommitted,
        TxnState::Aborted if end_finished => AbortPlan::AlreadyAborted,
        TxnState::Aborted => AbortPlan::FinishRollBack,
    }
}

/// The state after a verify: verified, or aborted when a read did not hold.
pub const fn after_verify(passed: bool) -> TxnState {
    if passed {
        TxnState::Verified
    } else {
        TxnState::Aborted
    }
}

/// The state once a commit failed in doubt. A transaction that ended stays
/// as it ended.
pub const fn commit_failed(state: TxnState) -> TxnState {
    match state {
        TxnState::Committed | TxnState::Aborted => state,
        TxnState::Open | TxnState::Verified | TxnState::CommitFailed => TxnState::CommitFailed,
    }
}

/// What the mark of a commit left behind when it failed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct MarkFailure {
    /// The state of the transaction.
    pub state: TxnState,
    /// Whether the transaction, and the error of this commit, are in doubt.
    pub in_doubt: bool,
}

/// The mark failed. `server_aborted`: the server answered that it has
/// aborted the transaction, which settles it. Otherwise the commit is in
/// doubt when this failure is, or when an earlier one was: the mark of that
/// try may have landed, so the transaction can only be committed again. A
/// failure that is not in doubt leaves the transaction as it was, and it
/// can be aborted.
pub const fn after_mark_failure(
    state: TxnState,
    server_aborted: bool,
    was_in_doubt: bool,
    error_in_doubt: bool,
) -> MarkFailure {
    if server_aborted {
        MarkFailure { state: TxnState::Aborted, in_doubt: false }
    } else if was_in_doubt || error_in_doubt {
        MarkFailure { state: commit_failed(state), in_doubt: true }
    } else {
        MarkFailure { state, in_doubt: false }
    }
}

/// Where a transaction stands: its state, whether a commit or an abort of it
/// is running, and how many of its commands are.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Phase {
    pub state: TxnState,
    /// A commit or an abort is running.
    pub ending: bool,
    /// The commands that are running, each held by a caller.
    pub running: u32,
    /// The tasks of batches their callers dropped, told to stop and not
    /// stopped yet. No caller holds them, so no caller can wait for them:
    /// a commit or an abort does.
    pub stopping: u32,
}

/// Why a command, a commit or an abort may not start.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Refusal {
    /// The transaction was committed or aborted, or a commit of it failed.
    Ended,
    /// A commit or an abort of the transaction is running.
    Ending,
    /// Commands of the transaction are running.
    Running,
    /// Tasks of a batch its caller dropped have not stopped yet. They stop
    /// on their own: the commit or the abort waits for them.
    Stopping,
}

impl Phase {
    pub const fn new() -> Self {
        Self { state: TxnState::Open, ending: false, running: 0, stopping: 0 }
    }

    /// A command starts: only in an open transaction that no commit and no
    /// abort is working on. The command is counted until it leaves.
    pub const fn enter_command(self) -> Result<Self, Refusal> {
        if !matches!(self.state, TxnState::Open) {
            return Err(Refusal::Ended);
        }
        if self.ending {
            return Err(Refusal::Ending);
        }
        match self.running.checked_add(1) {
            Some(running) => Ok(Self { running, ..self }),
            None => Err(Refusal::Running),
        }
    }

    /// A command that entered is over, however it ended.
    pub const fn leave_command(self) -> Self {
        Self { running: self.running.saturating_sub(1), ..self }
    }

    /// The caller of a batch dropped it while `alive` of its tasks were
    /// still counted as commands: they are told to stop, and are counted as
    /// stopping from here on.
    // Only the batches of Tokio have tasks of their own.
    #[cfg_attr(not(feature = "rt-tokio"), allow(dead_code))]
    pub const fn abandon(self, alive: u32) -> Self {
        let given_up = if alive > self.running { self.running } else { alive };
        Self {
            running: self.running - given_up,
            stopping: self.stopping.saturating_add(given_up),
            ..self
        }
    }

    /// A task that was told to stop has stopped.
    #[cfg_attr(not(feature = "rt-tokio"), allow(dead_code))]
    pub const fn leave_stopping(self) -> Self {
        Self { stopping: self.stopping.saturating_sub(1), ..self }
    }

    /// A commit or an abort starts: one at a time, and with no command
    /// running. A command that is still running may register a write after
    /// the writes were rolled, and that write would be left as it is. The
    /// same holds for a task that was told to stop and has not: the end
    /// starts when the last of them has stopped.
    pub const fn enter_end(self) -> Result<Self, Refusal> {
        if self.ending {
            return Err(Refusal::Ending);
        }
        if self.running > 0 {
            return Err(Refusal::Running);
        }
        if self.stopping > 0 {
            return Err(Refusal::Stopping);
        }
        Ok(Self { ending: true, ..self })
    }

    /// The commit or the abort that entered is over, however it ended.
    pub const fn leave_end(self) -> Self {
        Self { ending: false, ..self }
    }
}

#[cfg(test)]
mod tests {
    use super::{abort_plan, after_mark_failure, commit_failed, commit_plan, AbortPlan, CommitPlan};
    use super::{Phase, Refusal};
    use crate::txn::TxnState::{self, Aborted, CommitFailed, Committed, Open, Verified};

    /// What a commit and an abort do in each state, as the Java client does
    /// (`AerospikeClient.commit`, `abort`), with the one state the abort is
    /// refused in that Java has too (`COMMIT_FAILED`).
    #[test]
    fn the_plans_are_the_java_clients() {
        let table: [(TxnState, CommitPlan, AbortPlan); 5] = [
            (Open, CommitPlan::Verify, AbortPlan::RollBack),
            (Verified, CommitPlan::Mark, AbortPlan::RollBack),
            (CommitFailed, CommitPlan::Mark, AbortPlan::RefuseCommitFailed),
            (Committed, CommitPlan::AlreadyCommitted, AbortPlan::RefuseCommitted),
            (Aborted, CommitPlan::RefuseAborted, AbortPlan::AlreadyAborted),
        ];
        for (state, commit, abort) in table {
            assert_eq!(commit_plan(state, true), commit, "{state:?}");
            assert_eq!(abort_plan(state, true), abort, "{state:?}");
        }
    }

    /// Where the Java client stops, this one goes on: the call that ended a
    /// transaction and did not finish its roll, made again, finishes it. In
    /// every other state the plan is the same whether the end finished.
    #[test]
    fn an_end_that_did_not_finish_is_finished_by_the_same_call() {
        assert_eq!(commit_plan(Committed, false), CommitPlan::FinishRoll);
        assert_eq!(abort_plan(Aborted, false), AbortPlan::FinishRollBack);
        // The other call is refused as it is for an end that finished.
        assert_eq!(abort_plan(Committed, false), AbortPlan::RefuseCommitted);
        assert_eq!(commit_plan(Aborted, false), CommitPlan::RefuseAborted);
        for state in [Open, Verified, CommitFailed] {
            assert_eq!(commit_plan(state, false), commit_plan(state, true), "{state:?}");
            assert_eq!(abort_plan(state, false), abort_plan(state, true), "{state:?}");
        }
    }

    #[test]
    fn a_failed_mark_leaves_the_state_the_java_client_leaves() {
        // (state, server aborted, was in doubt, error in doubt) -> (state, in doubt)
        let table = [
            ((Verified, false, false, false), (Verified, false)),
            ((Verified, false, false, true), (CommitFailed, true)),
            ((Verified, false, true, false), (CommitFailed, true)),
            ((CommitFailed, false, true, false), (CommitFailed, true)),
            ((CommitFailed, false, true, true), (CommitFailed, true)),
            ((Verified, true, false, false), (Aborted, false)),
            ((Verified, true, true, true), (Aborted, false)),
            ((CommitFailed, true, true, true), (Aborted, false)),
        ];
        for ((state, aborted, was, error), (after, in_doubt)) in table {
            let left = after_mark_failure(state, aborted, was, error);
            assert_eq!((left.state, left.in_doubt), (after, in_doubt), "{state:?} {aborted} {was} {error}");
        }
        for state in [Committed, Aborted] {
            assert_eq!(commit_failed(state), state);
        }
    }

    #[test]
    fn a_command_and_an_end_keep_each_other_out() {
        let open = Phase::new();
        let one = open.enter_command().unwrap();
        assert_eq!(one.running, 1);
        assert_eq!(one.enter_end(), Err(Refusal::Running));
        assert_eq!(one.leave_command(), open);

        let ending = open.enter_end().unwrap();
        assert_eq!(ending.enter_command(), Err(Refusal::Ending));
        assert_eq!(ending.enter_end(), Err(Refusal::Ending));
        assert_eq!(ending.leave_end(), open);

        for state in [Verified, CommitFailed, Committed, Aborted] {
            assert_eq!(Phase { state, ..open }.enter_command(), Err(Refusal::Ended), "{state:?}");
        }
        let full = Phase { running: u32::MAX, ..open };
        assert_eq!(full.enter_command(), Err(Refusal::Running));
        assert_eq!(open.leave_command(), open);
    }

    /// The tasks of a dropped batch hold an end back until the last has
    /// stopped, and are told apart from the commands a caller still has.
    #[test]
    fn a_task_told_to_stop_holds_an_end_back_until_it_has_stopped() {
        let open = Phase::new();
        let three = open.enter_command().unwrap().enter_command().unwrap().enter_command().unwrap();
        // Two tasks of a dropped batch, beside a command that goes on.
        let dropped = three.abandon(2);
        assert_eq!((dropped.running, dropped.stopping), (1, 2));
        assert_eq!(dropped.enter_end(), Err(Refusal::Running));
        let stopping = dropped.leave_command();
        assert_eq!(stopping.enter_end(), Err(Refusal::Stopping));
        assert_eq!(stopping.leave_stopping().enter_end(), Err(Refusal::Stopping));
        let stopped = stopping.leave_stopping().leave_stopping();
        assert_eq!(stopped, open);
        assert!(stopped.enter_end().is_ok());

        // A command starts beside tasks that are stopping: the transaction is open.
        assert!(stopping.enter_command().is_ok());
        // No more is given up than is running, and nothing stops twice.
        assert_eq!(open.abandon(3), open);
        assert_eq!(open.leave_stopping(), open);
    }
}

#[cfg(kani)]
mod proofs {
    use super::{abort_plan, after_mark_failure, after_verify, commit_plan, AbortPlan, CommitPlan};
    use super::{Phase, Refusal};
    use crate::txn::TxnState;

    fn any_state() -> TxnState {
        match kani::any::<u8>() % 5 {
            0 => TxnState::Open,
            1 => TxnState::Verified,
            2 => TxnState::Committed,
            3 => TxnState::Aborted,
            _ => TxnState::CommitFailed,
        }
    }

    /// What became of the mark of one commit.
    #[derive(Clone, Copy, PartialEq, Eq)]
    enum Mark {
        /// No mark was sent.
        NotSent,
        /// The server took it, or answered that it had aborted.
        Settled,
        /// It failed, and it was not applied.
        NotApplied,
        /// It failed, and this try or an earlier one may have been applied.
        MayBeApplied,
    }

    /// What one call rolled.
    #[derive(Clone, Copy, PartialEq, Eq)]
    enum Rolled {
        Nothing,
        Forward,
        Back,
    }

    /// One call of `commit` with any outcome of its steps, as `Client::commit`
    /// and `TxnRoll` compose the rules: the state it leaves, what became of
    /// its mark, and what it rolled. `was_in_doubt` is the flag an earlier
    /// commit left, and `finished` whether the call that ended the
    /// transaction did all of its work.
    fn commit(state: TxnState, finished: bool, was_in_doubt: bool) -> (TxnState, Mark, Rolled) {
        let state = match commit_plan(state, finished) {
            CommitPlan::AlreadyCommitted | CommitPlan::RefuseAborted => {
                return (state, Mark::NotSent, Rolled::Nothing)
            }
            // The mark is behind: the roll goes on, and no mark is sent.
            CommitPlan::FinishRoll => return (state, Mark::NotSent, Rolled::Forward),
            CommitPlan::Verify => {
                let verified = after_verify(kani::any());
                if matches!(verified, TxnState::Aborted) {
                    // A verify that fails rolls back.
                    return (verified, Mark::NotSent, Rolled::Back);
                }
                verified
            }
            CommitPlan::Mark => state,
        };
        // A transaction that wrote nothing has no mark to send.
        if kani::any() {
            return (TxnState::Committed, Mark::NotSent, Rolled::Nothing);
        }
        if kani::any() {
            return (TxnState::Committed, Mark::Settled, Rolled::Forward);
        }
        let (server_aborted, error_in_doubt): (bool, bool) = (kani::any(), kani::any());
        let left = after_mark_failure(state, server_aborted, was_in_doubt, error_in_doubt);
        let mark = if server_aborted {
            Mark::Settled
        } else if was_in_doubt || error_in_doubt {
            Mark::MayBeApplied
        } else {
            Mark::NotApplied
        };
        // A server that aborted has rolled back itself: this call rolls
        // what it knows of back too.
        let rolled = if server_aborted { Rolled::Back } else { Rolled::Nothing };
        (left.state, mark, rolled)
    }

    /// One call of `abort`: the state it leaves, and whether it rolled back.
    fn abort(state: TxnState, finished: bool) -> (TxnState, bool) {
        match abort_plan(state, finished) {
            AbortPlan::RollBack => (TxnState::Aborted, true),
            // The roll back goes on.
            AbortPlan::FinishRollBack => (state, true),
            _ => (state, false),
        }
    }

    /// A transaction that was committed stays committed and one that was
    /// aborted stays aborted, whatever is called on it and however its steps
    /// end, and no mark is sent for either. The one thing a call does on it
    /// is to go on with a roll that did not finish, the way the transaction
    /// ended and never the other: a commit rolls a committed transaction
    /// forward, an abort rolls an aborted one back. For an end that
    /// finished nothing is sent.
    #[kani::proof]
    fn a_transaction_that_ended_stays_as_it_ended() {
        let state = any_state();
        kani::assume(matches!(state, TxnState::Committed | TxnState::Aborted));
        let finished: bool = kani::any();
        let committed = matches!(state, TxnState::Committed);

        let (after, mark, rolled) = commit(state, finished, kani::any());
        assert!(after == state && mark == Mark::NotSent);
        assert!((rolled == Rolled::Forward) == (committed && !finished));
        assert!(rolled != Rolled::Back);

        let (after, rolled_back) = abort(state, finished);
        assert!(after == state);
        assert!(rolled_back == (!committed && !finished));
    }

    /// No roll back follows a mark that may have landed. Over any four calls
    /// of commit and abort on a new transaction, with any outcome of every
    /// step, and with any call leaving its roll unfinished for the next to
    /// go on with: once a mark failed in doubt, nothing is rolled back
    /// until the server has answered that it aborted the transaction, and
    /// the transaction is never both committed and rolled back, nor rolled
    /// forward after it was rolled back.
    #[kani::proof]
    #[kani::unwind(5)]
    fn no_roll_back_follows_a_commit_that_may_have_been_applied() {
        let mut state = TxnState::Open;
        let mut in_doubt = false;
        let (mut may_be_committed, mut rolled_back) = (false, false);
        // Whether the call that ended the transaction did all of its work:
        // any call that leaves it ended may finish, and none undoes that.
        let mut finished = false;
        let mut call = 0;
        while call < 4 {
            if kani::any() {
                let (after, mark, rolled) = commit(state, finished, in_doubt);
                match mark {
                    Mark::MayBeApplied => {
                        may_be_committed = true;
                        in_doubt = true;
                    }
                    Mark::Settled => {
                        in_doubt = false;
                        // The server settled it: aborted, it kept no mark.
                        if matches!(after, TxnState::Aborted) {
                            may_be_committed = false;
                        }
                    }
                    Mark::NotSent | Mark::NotApplied => (),
                }
                match rolled {
                    Rolled::Forward => assert!(!rolled_back),
                    Rolled::Back => {
                        assert!(!may_be_committed);
                        rolled_back = true;
                    }
                    Rolled::Nothing => (),
                }
                state = after;
            } else {
                let (after, rolled) = abort(state, finished);
                if rolled {
                    assert!(!may_be_committed);
                    rolled_back = true;
                }
                state = after;
            }
            if matches!(state, TxnState::Committed | TxnState::Aborted) && !finished {
                finished = kani::any();
            }
            assert!(!(matches!(state, TxnState::Committed) && rolled_back));
            call += 1;
        }
    }

    /// After a commit in doubt, the commit is the one call that goes on: it
    /// sends the mark again without a new verify, and the transaction stays
    /// in doubt until the server answers that it committed or aborted.
    #[kani::proof]
    fn a_commit_in_doubt_is_settled_only_by_the_server() {
        let state = TxnState::CommitFailed;
        let finished: bool = kani::any();
        assert!(matches!(commit_plan(state, finished), CommitPlan::Mark));
        assert!(matches!(abort_plan(state, finished), AbortPlan::RefuseCommitFailed));
        let server_aborted: bool = kani::any();
        let left = after_mark_failure(state, server_aborted, true, kani::any());
        if server_aborted {
            assert!(matches!(left.state, TxnState::Aborted) && !left.in_doubt);
        } else {
            assert!(matches!(left.state, TxnState::CommitFailed) && left.in_doubt);
        }
    }

    /// A mark that failed with no doubt leaves the transaction as it was, so
    /// that it can be aborted; one in doubt never leaves it open or verified.
    #[kani::proof]
    fn a_mark_that_failed_in_doubt_closes_the_way_to_an_abort() {
        let state = any_state();
        kani::assume(matches!(state, TxnState::Verified | TxnState::CommitFailed));
        let (was, error): (bool, bool) = (kani::any(), kani::any());
        let left = after_mark_failure(state, false, was, error);
        assert!(left.in_doubt == (was || error));
        if left.in_doubt {
            assert!(matches!(abort_plan(left.state, kani::any()), AbortPlan::RefuseCommitFailed));
        } else {
            assert!(left.state == state);
        }
    }

    fn any_phase() -> Phase {
        Phase { state: any_state(), ending: kani::any(), running: kani::any(), stopping: kani::any() }
    }

    /// A command starts only in an open transaction that no commit and no
    /// abort is working on, and a commit or an abort only when none is
    /// running, no command is, and no task is stopping. Neither changes the
    /// state.
    #[kani::proof]
    fn a_command_and_an_end_start_only_when_they_may() {
        let phase = any_phase();
        match phase.enter_command() {
            Ok(after) => {
                assert!(matches!(phase.state, TxnState::Open) && !phase.ending);
                assert!(after.running == phase.running + 1);
                assert!(after.state == phase.state && after.ending == phase.ending);
                assert!(after.stopping == phase.stopping);
            }
            Err(refusal) => {
                let full = phase.running == u32::MAX;
                assert!(!matches!(phase.state, TxnState::Open) || phase.ending || full);
                assert!(matches!(refusal, Refusal::Ended) == !matches!(phase.state, TxnState::Open));
            }
        }
        match phase.enter_end() {
            Ok(after) => {
                assert!(!phase.ending && phase.running == 0 && phase.stopping == 0);
                assert!(after.ending && after.running == 0 && after.stopping == 0);
                assert!(after.state == phase.state);
            }
            // The one refusal an end waits out is for tasks that are
            // stopping, with nothing else in its way.
            Err(refusal) => {
                assert!(phase.ending || phase.running > 0 || phase.stopping > 0);
                assert!(
                    matches!(refusal, Refusal::Stopping)
                        == (!phase.ending && phase.running == 0 && phase.stopping > 0)
                );
            }
        }
    }

    /// A dropped batch moves its tasks from the commands that run to the
    /// tasks that are stopping, and loses none: the two counts together are
    /// what they were. A task that stopped is taken from the second alone.
    #[kani::proof]
    fn a_dropped_batch_loses_none_of_its_tasks() {
        let phase = any_phase();
        let alive: u32 = kani::any();
        kani::assume(alive <= phase.running);
        kani::assume(phase.stopping <= u32::MAX - alive);
        let after = phase.abandon(alive);
        assert!(after.running == phase.running - alive);
        assert!(after.stopping == phase.stopping + alive);
        assert!(after.state == phase.state && after.ending == phase.ending);

        let stopped = phase.leave_stopping();
        assert!(stopped.running == phase.running);
        assert!(stopped.stopping == phase.stopping.saturating_sub(1));
    }

    /// Commands and ends that start and leave in any order never overlap: no
    /// commit or abort is running while a command is, or while a task of a
    /// dropped batch has not stopped. Over any six steps on a new
    /// transaction, where only what entered leaves, and where a batch that
    /// is dropped gives up any number of the commands that run.
    #[kani::proof]
    #[kani::unwind(7)]
    fn no_end_runs_beside_a_command() {
        let mut phase = Phase::new();
        let (mut commands, mut ends, mut stopping) = (0u32, 0u32, 0u32);
        let mut step = 0;
        while step < 6 {
            match kani::any::<u8>() % 6 {
                0 => {
                    if let Ok(after) = phase.enter_command() {
                        phase = after;
                        commands += 1;
                    }
                }
                1 => {
                    if commands > 0 {
                        phase = phase.leave_command();
                        commands -= 1;
                    }
                }
                2 => {
                    if let Ok(after) = phase.enter_end() {
                        phase = after;
                        ends += 1;
                    }
                }
                3 => {
                    let alive: u32 = kani::any();
                    kani::assume(alive <= commands);
                    phase = phase.abandon(alive);
                    commands -= alive;
                    stopping += alive;
                }
                4 => {
                    if stopping > 0 {
                        phase = phase.leave_stopping();
                        stopping -= 1;
                    }
                }
                _ => {
                    if ends > 0 {
                        phase = phase.leave_end();
                        ends -= 1;
                    }
                }
            }
            assert!(ends <= 1);
            assert!(!(ends == 1 && (commands > 0 || stopping > 0)));
            assert!(phase.running == commands && phase.ending == (ends == 1));
            assert!(phase.stopping == stopping);
            step += 1;
        }
    }
}
