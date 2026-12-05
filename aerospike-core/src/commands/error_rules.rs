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

//! Whether a write that failed may have been applied, as functions of plain
//! values. The retry loops count the requests that left the client and know
//! what ended the last try; what the error then says is decided here, where
//! it can be read in one place and checked for every input. The rule is the
//! Java client's. See `proofs/client/README.md` at the workspace root.

/// What the server said to the try that ended a call.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Answer {
    /// A result code other than `TIMEOUT`: the server did not apply the
    /// request of that try.
    Code,
    /// Nothing the client could read, or the server's own timeout: the
    /// request of that try, if it was sent, may have been applied.
    Nothing,
}

/// Whether a command that failed may have been applied. `sent` counts the
/// requests that were written to a connection in full, over every try of the
/// call, and `last` is what ended the last try.
///
/// A read is never in doubt, and neither is a write that was never sent. A
/// write sent once is in doubt unless the server answered it with a result
/// code. A write sent more than once is always in doubt: the answer to the
/// last request says nothing about the ones before it.
#[must_use]
pub const fn in_doubt(is_write: bool, sent: u32, last: Answer) -> bool {
    is_write && (sent > 1 || (sent == 1 && matches!(last, Answer::Nothing)))
}

/// Whether a row of a batch that the server answered with a result code may
/// have been applied all the same: when it writes and an earlier request of
/// the batch was sent too.
#[must_use]
pub const fn row_in_doubt(has_write: bool, sent: u32) -> bool {
    in_doubt(has_write, sent, Answer::Code)
}

#[cfg(kani)]
mod proofs {
    use super::*;

    fn any_answer() -> Answer {
        if kani::any() {
            Answer::Code
        } else {
            Answer::Nothing
        }
    }

    /// A read is never in doubt, and neither is a command that was never
    /// sent, whatever ended it. The same holds for a row of a batch.
    #[kani::proof]
    fn a_read_and_a_command_that_was_never_sent_are_never_in_doubt() {
        let (is_write, sent): (bool, u32) = (kani::any(), kani::any());
        kani::assume(!is_write || sent == 0);
        assert!(!in_doubt(is_write, sent, any_answer()));
        assert!(!row_in_doubt(is_write, sent));
    }

    /// A write that was sent is in doubt unless it was sent once and the
    /// server answered that one request with a result code.
    #[kani::proof]
    fn a_write_that_was_sent_is_in_doubt_unless_its_one_request_was_answered() {
        let sent: u32 = kani::any();
        kani::assume(sent > 0);
        let last = any_answer();
        assert_eq!(in_doubt(true, sent, last), !(sent == 1 && last == Answer::Code));
    }

    /// A call never leaves doubt: once a try ended in doubt, every later end
    /// of the same call is in doubt too. A later try that the server
    /// answered was sent, so the count is larger by then.
    #[kani::proof]
    fn a_call_in_doubt_stays_in_doubt() {
        let (is_write, sent, later): (bool, u32, u32) = (kani::any(), kani::any(), kani::any());
        let (last, later_last) = (any_answer(), any_answer());
        kani::assume(in_doubt(is_write, sent, last));
        kani::assume(later >= sent);
        kani::assume(later_last == Answer::Nothing || later > sent);
        assert!(in_doubt(is_write, later, later_last));
    }

    /// An answered row is in doubt exactly when it writes and the batch was
    /// sent more than once, and never when its command is not.
    #[kani::proof]
    fn an_answered_row_is_in_doubt_only_after_a_second_request() {
        let (has_write, sent): (bool, u32) = (kani::any(), kani::any());
        assert_eq!(row_in_doubt(has_write, sent), has_write && sent > 1);
        if row_in_doubt(has_write, sent) {
            assert!(in_doubt(true, sent, any_answer()));
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The rule against the Java client's, written out: `isWrite &&
    /// (sent > 1 || (sent == 1 && (code == TIMEOUT || code <= 0)))`.
    #[test]
    fn the_rule_is_the_java_clients() {
        for is_write in [false, true] {
            for sent in [0u32, 1, 2, 3, u32::MAX] {
                for last in [Answer::Code, Answer::Nothing] {
                    let timeout_or_client = last == Answer::Nothing;
                    let java = is_write && (sent > 1 || (sent == 1 && timeout_or_client));
                    assert_eq!(in_doubt(is_write, sent, last), java, "{is_write} {sent} {last:?}");
                }
                assert_eq!(row_in_doubt(is_write, sent), is_write && sent > 1);
            }
        }
    }
}
