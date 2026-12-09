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

/// Whether a call whose future is dropped leaves doubt. `sent`: the requests
/// written in full and answered or given up. `on_the_wire`: a request is
/// being written, or was written and is not answered yet. `last`: what the
/// server said to the last request that was given an answer.
///
/// A request on the wire counts as sent and not answered: the future is gone
/// before the client can know more.
#[must_use]
pub const fn dropped_in_doubt(is_write: bool, sent: u32, on_the_wire: bool, last: Answer) -> bool {
    if on_the_wire {
        in_doubt(is_write, sent.saturating_add(1), Answer::Nothing)
    } else {
        in_doubt(is_write, sent, last)
    }
}

/// Whether a failed read shows that the server refused the connection
/// before it read anything from it. `tls13`: the connection negotiated TLS
/// 1.3. `answered`: the server sent application data on the connection
/// before, the answer to a login included. `alert`: the read ended in a
/// fatal TLS alert from the server.
///
/// Under TLS 1.3 the client has finished its handshake, and may have written
/// a request, before the server has checked the client's certificate. A
/// server that rejects it answers the first read with an alert and has read
/// no request. That holds for the first read only: once the server has
/// answered, it has accepted the client, and an alert after that says
/// nothing about the request before it. Under TLS 1.2 the handshake itself
/// fails, so an alert on a connection that is open is not this refusal.
///
/// A try that ends this way is counted as one whose request was never
/// written: it adds no doubt to the call.
// Only TLS connections ask; the proofs build without the feature.
#[cfg_attr(not(feature = "tls"), allow(dead_code))]
#[must_use]
pub const fn refused_unread(tls13: bool, answered: bool, alert: bool) -> bool {
    tls13 && alert && !answered
}

/// Whether a connection that has just been opened is confirmed with one
/// exchange before a command may use it. `tls13`: it negotiated TLS 1.3.
/// `presents`: the client presented a certificate. `answered`: the server
/// has sent application data on it, as it does to a login.
///
/// These are the connections a server may still refuse after the client's
/// handshake is over. Once one is confirmed, [`refused_unread`] can no
/// longer hold for it, so no command meets the refusal: not as an alert,
/// and not as a reset or a timeout, which say nothing of what the server
/// read and would leave a write in doubt.
// Only TLS connections ask; the proofs build without the feature.
#[cfg_attr(not(feature = "tls"), allow(dead_code))]
#[must_use]
pub const fn needs_confirmation(tls13: bool, presents: bool, answered: bool) -> bool {
    tls13 && presents && !answered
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

    /// Only the first read of a TLS 1.3 connection can show a refusal, and
    /// only by an alert. A call whose only try was refused is not in doubt,
    /// and a refused try leaves a call as much in doubt as it was.
    #[kani::proof]
    fn a_refused_connection_adds_no_doubt() {
        let (tls13, answered, alert): (bool, bool, bool) = (kani::any(), kani::any(), kani::any());
        let refused = refused_unread(tls13, answered, alert);
        assert_eq!(refused, tls13 && alert && !answered);

        // A connection that needed no confirmation, or was confirmed (the
        // server answered), is never one a command finds refused when the
        // client presents a certificate.
        let presents: bool = kani::any();
        if presents && !needs_confirmation(tls13, presents, answered) {
            assert!(!refused);
        }
        assert!(!refused_unread(tls13, true, alert));
        assert!(!needs_confirmation(tls13, presents, true));

        // What the retry loop does: the try is counted when its request is
        // written, and taken back when the connection turns out refused.
        let (is_write, sent): (bool, u32) = (kani::any(), kani::any());
        kani::assume(sent < u32::MAX);
        let last = any_answer();
        let counted = sent + 1;
        let after = if refused { counted - 1 } else { counted };
        if refused {
            assert_eq!(in_doubt(is_write, after, last), in_doubt(is_write, sent, last));
            if sent == 0 {
                assert!(!in_doubt(is_write, after, Answer::Nothing));
            }
        } else {
            assert_eq!(after, counted);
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

    /// A call that is dropped is in doubt as the same call would be, had it
    /// timed out where it was dropped: a request on the wire is one more
    /// request with no answer.
    #[kani::proof]
    fn a_dropped_call_is_in_doubt_as_one_that_timed_out_there() {
        let (is_write, sent): (bool, u32) = (kani::any(), kani::any());
        let last = any_answer();
        kani::assume(sent < u32::MAX);
        assert_eq!(dropped_in_doubt(is_write, sent, true, last), in_doubt(is_write, sent + 1, Answer::Nothing));
        assert_eq!(dropped_in_doubt(is_write, sent, false, last), in_doubt(is_write, sent, last));
    }

    /// A write that is dropped with a request on the wire is in doubt, a
    /// read never is, and the drop takes no doubt away from a call.
    #[kani::proof]
    fn a_write_dropped_on_the_wire_is_in_doubt() {
        let (is_write, sent, on_the_wire): (bool, u32, bool) = (kani::any(), kani::any(), kani::any());
        let last = any_answer();
        assert_eq!(dropped_in_doubt(is_write, sent, true, last), is_write);
        assert!(is_write || !dropped_in_doubt(is_write, sent, on_the_wire, last));
        if in_doubt(is_write, sent, last) {
            assert!(dropped_in_doubt(is_write, sent, on_the_wire, last));
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Where a call can be dropped, and what is left of it.
    #[test]
    fn a_dropped_call_is_in_doubt_when_a_write_may_have_been_made() {
        use Answer::{Code, Nothing};
        // Before anything was written.
        assert!(!dropped_in_doubt(true, 0, false, Nothing));
        // While the first request is on the wire.
        assert!(dropped_in_doubt(true, 0, true, Nothing));
        assert!(!dropped_in_doubt(false, 0, true, Nothing));
        // Between two tries, after the node refused the first.
        assert!(!dropped_in_doubt(true, 1, false, Code));
        assert!(dropped_in_doubt(true, 1, false, Nothing));
        // While the second request is on the wire.
        assert!(dropped_in_doubt(true, 1, true, Code));
        assert!(dropped_in_doubt(true, u32::MAX, true, Code));
        assert!(!dropped_in_doubt(false, u32::MAX, true, Code));
    }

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
