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

//! The decisions of a batch about its rows, as functions of plain values.
//! The executor and the batch command hold the rows and call them, so each
//! rule can be read in one place and checked for every input. See
//! `proofs/client/README.md` at the workspace root.

/// Whether a row has its outcome: a record or an error. A row that has one
/// is not sent again, and its outcome is not replaced.
pub const fn settled(has_record: bool, has_error: bool) -> bool {
    has_record || has_error
}

/// Whether a batch sent nothing because no key has a node: `groups` is the
/// number of nodes that have a key of the batch. The batch fails then.
pub const fn nothing_sent(groups: usize) -> bool {
    groups == 0
}

/// What a message of a node's answer to a batch is.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Message {
    /// The answer for one row.
    Row,
    /// The end of the answer.
    End,
    /// The end of the answer, and the node refused the batch: the rows it
    /// has not answered fail with the result code of this message.
    Refused,
}

/// What a message is, from its last-message flag and from whether its
/// result code is OK. A last message names no row, whatever its code.
pub const fn message(last: bool, ok: bool) -> Message {
    match (last, ok) {
        (false, _) => Message::Row,
        (true, true) => Message::End,
        (true, false) => Message::Refused,
    }
}

/// What the client does with the answer for a row.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Place {
    /// It is the outcome of the row.
    Take,
    /// The row has its outcome already: the answer cannot be trusted, and
    /// the try ends as one whose answer cannot be read.
    Twice,
}

/// What to do with the answer for a row that is `settled` or not. Every
/// row of a request is sent without an outcome, so a row that has one was
/// answered before in the same answer.
pub const fn place(settled: bool) -> Place {
    if settled {
        Place::Twice
    } else {
        Place::Take
    }
}

/// The rows a try of a batch command carries.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Carry {
    /// Every row of the command, to the node of the command.
    Whole,
    /// The rows that have no outcome, each to the node the replica policy
    /// gives it now.
    Unsettled,
}

/// Which rows a try carries. `first`: it is the first try. `same_node`: the
/// replica policy sends every try to the same node. `any_settled`: a row of
/// the command has its outcome. The first try carries every row, and none
/// of them has an outcome. A later try carries every row only when it goes
/// to the same node and no row was answered. The Java client's
/// `BatchCommand` sends an answered row again when a try goes back to the
/// same node; this client never does.
pub const fn carry(first: bool, same_node: bool, any_settled: bool) -> Carry {
    if first || (same_node && !any_settled) {
        Carry::Whole
    } else {
        Carry::Unsettled
    }
}

/// Whether the next try of a batch on a strong-consistency namespace goes
/// to the next replica. Under `linearize` a try that timed out reads the
/// same replica again; the next one is taken only when the node could not
/// be reached.
pub const fn advance_sc(linearize: bool, node_unavailable: bool) -> bool {
    !linearize || node_unavailable
}

#[cfg(kani)]
mod proofs {
    use super::*;

    const ROWS: usize = 3;
    const TRIES: usize = 3;
    const MESSAGES: usize = 4;

    /// How a try ended.
    #[derive(Clone, Copy, PartialEq, Eq)]
    enum Ended {
        /// The answer ended well.
        Well,
        /// The try may be made again.
        Again,
        /// The command fails.
        Failed,
    }

    /// A batch command of three rows and up to three tries, against a node
    /// that answers with any messages at all. Whatever the node does: a row
    /// that has its outcome is not sent again, an outcome is never replaced,
    /// an answer is only taken for a row the try carried, and when the
    /// command ends every row has one outcome.
    #[kani::proof]
    #[kani::unwind(5)]
    fn every_row_gets_one_outcome_and_is_not_sent_after_it() {
        let same_node: bool = kani::any();
        // The try that gave a row its outcome, from 1; 0 is no outcome.
        let mut outcome = [0usize; ROWS];
        let mut sent = [0usize; ROWS];
        let mut ended = Ended::Again;
        let mut tries = 0;
        while tries < TRIES && ended == Ended::Again {
            tries += 1;
            let any_settled = outcome.iter().any(|at| *at != 0);
            let carried: [bool; ROWS] = match carry(tries == 1, same_node, any_settled) {
                Carry::Whole => [true; ROWS],
                Carry::Unsettled => [outcome[0] == 0, outcome[1] == 0, outcome[2] == 0],
            };
            for row in 0..ROWS {
                if carried[row] {
                    assert!(outcome[row] == 0, "a row that has its outcome is sent again");
                    sent[row] += 1;
                }
            }
            // The answer: any messages, cut anywhere.
            ended = Ended::Again;
            let cut: usize = kani::any();
            let mut read = 0;
            while read < MESSAGES && read < cut {
                read += 1;
                let (last, ok, index): (bool, bool, usize) = (kani::any(), kani::any(), kani::any());
                match message(last, ok) {
                    Message::End => {
                        ended = Ended::Well;
                        break;
                    }
                    Message::Refused => {
                        ended = if kani::any() { Ended::Again } else { Ended::Failed };
                        break;
                    }
                    Message::Row => {
                        // A row the try did not carry is not a row of the request.
                        if index >= ROWS || !carried[index] {
                            ended = Ended::Failed;
                            break;
                        }
                        match place(settled(outcome[index] != 0, false)) {
                            Place::Twice => {
                                ended = Ended::Failed;
                                break;
                            }
                            Place::Take => {
                                assert!(outcome[index] == 0, "an outcome is replaced");
                                outcome[index] = tries;
                            }
                        }
                    }
                }
            }
        }
        // The command ends: the rows that are left take what ended it.
        for row in 0..ROWS {
            if !settled(outcome[row] != 0, false) {
                outcome[row] = tries;
            }
            assert!(outcome[row] >= 1 && outcome[row] <= tries);
            // A row is carried by every try up to the one that settled it,
            // and by none after.
            assert!(sent[row] <= outcome[row]);
        }
    }

    /// A last message is never taken for a row, and a message that is not
    /// the last is always one.
    #[kani::proof]
    fn a_last_message_names_no_row() {
        let (last, ok): (bool, bool) = (kani::any(), kani::any());
        assert_eq!(message(last, ok) == Message::Row, !last);
        assert_eq!(message(last, ok) == Message::Refused, last && !ok);
    }

    /// The first try carries every row. A later try carries them all only
    /// when none has its outcome.
    #[kani::proof]
    fn a_try_carries_every_row_only_when_none_is_settled() {
        let (first, same_node, any_settled): (bool, bool, bool) = (kani::any(), kani::any(), kani::any());
        let whole = carry(first, same_node, any_settled) == Carry::Whole;
        if first {
            assert!(whole);
        } else if whole {
            assert!(same_node && !any_settled);
        }
        // A replica policy that walks the replicas routes every later try anew.
        if !first && !same_node {
            assert!(!whole);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_row_is_settled_by_a_record_or_an_error() {
        assert!(!settled(false, false));
        assert!(settled(true, false) && settled(false, true) && settled(true, true));
    }

    #[test]
    fn an_answer_is_taken_for_a_row_that_has_none() {
        assert_eq!(place(false), Place::Take);
        assert_eq!(place(true), Place::Twice);
    }

    #[test]
    fn a_batch_with_no_group_sent_nothing() {
        assert!(nothing_sent(0));
        assert!(!nothing_sent(1) && !nothing_sent(usize::MAX));
    }

    #[test]
    fn the_kinds_of_message() {
        assert_eq!(message(false, true), Message::Row);
        assert_eq!(message(false, false), Message::Row);
        assert_eq!(message(true, true), Message::End);
        assert_eq!(message(true, false), Message::Refused);
    }

    #[test]
    fn the_rows_of_a_try() {
        for same_node in [false, true] {
            for any_settled in [false, true] {
                assert_eq!(carry(true, same_node, any_settled), Carry::Whole);
            }
        }
        assert_eq!(carry(false, true, false), Carry::Whole);
        assert_eq!(carry(false, true, true), Carry::Unsettled);
        assert_eq!(carry(false, false, false), Carry::Unsettled);
        assert_eq!(carry(false, false, true), Carry::Unsettled);
    }

    /// Java `BatchCommand.prepareRetry`.
    #[test]
    fn the_next_replica_of_a_strong_consistency_namespace() {
        assert!(advance_sc(false, false) && advance_sc(false, true));
        assert!(advance_sc(true, true));
        assert!(!advance_sc(true, false));
    }
}
