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
}
