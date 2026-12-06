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

//! What the recovery of a connection may rely on, as functions of plain
//! values. A call that timed out with `timeout_delay` set leaves its
//! connection to a task that reads the rest of the late answer and puts the
//! connection back in the pool. That is right only when the task ends
//! exactly at the end of the answer. See `proofs/client/README.md` at the
//! workspace root.

/// The length of the head of the first row of a message: the bytes that
/// say, among other things, whether the message is the last of its answer.
pub const ROW_HEAD: usize = crate::commands::buffer::MSG_TOTAL_HEADER_SIZE as usize;

/// The length of the head of a message: the bytes that give its length.
pub const MESSAGE_HEAD: usize = 8;

/// What a connection was reading when its call gave it up.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Reading {
    /// The answer to a single-record command. Its bytes are read into the
    /// buffer of the connection, where the recovery finds them.
    Single,
    /// The head of a message of an answer made of several messages.
    MessageHead,
    /// The body of such a message.
    MessageBody,
}

/// Whether the recovery can go on from where the reader stopped.
/// `bytes_read`: the bytes of the head or of the body that the reader had.
/// `compressed`: the body is compressed, and is skipped as a whole.
///
/// The reader of an answer made of several messages keeps its bytes in a
/// buffer of its own, which is gone. So a head that was read in part cannot
/// be completed, and neither can the head of the first row of a body, which
/// says whether the message is the last one: the recovery would take a
/// length or an end mark from bytes of something else, and could put the
/// connection back in the middle of the answer.
#[must_use]
pub const fn can_resume(reading: Reading, bytes_read: usize, compressed: bool) -> bool {
    match reading {
        Reading::Single => true,
        Reading::MessageHead => bytes_read == 0,
        Reading::MessageBody => compressed || bytes_read == 0 || bytes_read > ROW_HEAD,
    }
}

/// How many more bytes of the head of the first row to read, of a body of
/// `body` bytes of which `bytes_read` are read: never past the end of the
/// body, where the next message starts.
#[must_use]
pub const fn head_left(body: usize, bytes_read: usize) -> usize {
    let of_the_head = ROW_HEAD.saturating_sub(bytes_read);
    let of_the_body = body.saturating_sub(bytes_read);
    if of_the_head < of_the_body {
        of_the_head
    } else {
        of_the_body
    }
}

#[cfg(kani)]
mod proofs {
    use super::*;

    fn any_reading() -> Reading {
        match kani::any::<u8>() % 3 {
            0 => Reading::Single,
            1 => Reading::MessageHead,
            _ => Reading::MessageBody,
        }
    }

    /// A recovery that goes on never needs a byte the reader took with it:
    /// the head of a message is read from its first byte, and so is the head
    /// of the first row, unless that head is behind and is not looked at.
    #[kani::proof]
    fn a_recovery_goes_on_only_with_all_the_bytes_it_reads() {
        let (reading, bytes_read, compressed) = (any_reading(), kani::any::<usize>(), kani::any::<bool>());
        if can_resume(reading, bytes_read, compressed) {
            match reading {
                Reading::Single => (),
                Reading::MessageHead => assert!(bytes_read == 0),
                Reading::MessageBody => assert!(compressed || bytes_read == 0 || bytes_read > ROW_HEAD),
            }
        }
        // A whole message is always gone on from.
        assert!(can_resume(reading, 0, compressed));
        // A part of a head never is.
        if bytes_read > 0 && bytes_read <= MESSAGE_HEAD {
            assert!(!can_resume(Reading::MessageHead, bytes_read, compressed));
        }
        if bytes_read > 0 && bytes_read <= ROW_HEAD {
            assert!(!can_resume(Reading::MessageBody, bytes_read, false));
        }
    }

    /// The head of the first row is read to its end or to the end of its
    /// message, whichever comes first, and not one byte further.
    #[kani::proof]
    fn the_head_of_a_row_ends_with_its_message() {
        let (body, bytes_read): (usize, usize) = (kani::any(), kani::any());
        let left = head_left(body, bytes_read);
        if bytes_read >= body || bytes_read >= ROW_HEAD {
            assert!(left == 0);
        } else {
            let end = bytes_read + left;
            assert!(end <= body && end <= ROW_HEAD);
            assert!(end == body || end == ROW_HEAD);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_head_read_in_part_is_not_completed() {
        assert!(can_resume(Reading::MessageHead, 0, false));
        for bytes_read in 1..=MESSAGE_HEAD {
            assert!(!can_resume(Reading::MessageHead, bytes_read, false), "{bytes_read}");
        }
        assert!(can_resume(Reading::MessageBody, 0, false));
        for bytes_read in 1..=ROW_HEAD {
            assert!(!can_resume(Reading::MessageBody, bytes_read, false), "{bytes_read}");
            assert!(can_resume(Reading::MessageBody, bytes_read, true), "{bytes_read}");
        }
        assert!(can_resume(Reading::MessageBody, ROW_HEAD + 1, false));
    }

    #[test]
    fn the_answer_to_a_single_record_command_is_always_resumed() {
        for bytes_read in [0, 1, 7, 8, 29, 30, 31, 1000] {
            assert!(can_resume(Reading::Single, bytes_read, false));
        }
    }

    #[test]
    fn the_head_of_a_row_is_not_read_past_its_message() {
        assert_eq!(head_left(22, 0), 22);
        assert_eq!(head_left(30, 0), 30);
        assert_eq!(head_left(300, 0), 30);
        assert_eq!(head_left(22, 10), 12);
        assert_eq!(head_left(300, 10), 20);
        assert_eq!(head_left(22, 22), 0);
        assert_eq!(head_left(10, 22), 0);
        assert_eq!(head_left(300, 30), 0);
    }
}
