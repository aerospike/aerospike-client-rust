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

//! Replies no server should send, for the tests of the parsers.
//!
//! A parser reads bytes the server sent. Its tests give it a reply it is
//! known to read, and then that reply damaged in every small way: a parser
//! that trusts a length or a count shows it on one of them.

/// The replies a step away from `sample`: cut short at every length, each
/// bit flipped, each byte set to the values a length or a count breaks on,
/// and then some with random bytes. The same replies on every run.
pub fn mangled(sample: &[u8]) -> Vec<Vec<u8>> {
    let mut replies = Vec::new();
    for len in 0..sample.len() {
        replies.push(sample[..len].to_vec());
    }
    for at in 0..sample.len() {
        for bit in 0..8 {
            let mut reply = sample.to_vec();
            reply[at] ^= 1 << bit;
            replies.push(reply);
        }
        for byte in [0x00, 0x7f, 0x80, 0xff] {
            let mut reply = sample.to_vec();
            reply[at] = byte;
            replies.push(reply);
        }
    }
    let mut random = Random(0x9E37_79B9_7F4A_7C15 ^ sample.len() as u64);
    for _ in 0..256 {
        // The sample with a run of four random bytes somewhere in it.
        let mut reply = sample.to_vec();
        if !reply.is_empty() {
            let at = random.below(reply.len());
            for byte in reply.iter_mut().skip(at).take(4) {
                *byte = random.byte();
            }
        }
        replies.push(reply);
        // Random bytes of the sample's length.
        replies.push((0..sample.len()).map(|_| random.byte()).collect());
    }
    replies
}

/// A xorshift generator with a fixed seed: a test that fails must fail
/// again on the next run.
pub struct Random(pub u64);

impl Random {
    pub fn word(&mut self) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0
    }

    pub fn byte(&mut self) -> u8 {
        self.word().to_le_bytes()[3]
    }

    /// A number under `limit`, which is not 0.
    pub fn below(&mut self, limit: usize) -> usize {
        usize::try_from(self.word() % limit as u64).expect("under a usize")
    }
}

#[cfg(test)]
mod tests {
    use super::mangled;

    #[test]
    fn the_damaged_replies_are_the_same_on_every_run() {
        let sample = [1, 2, 3, 4, 5, 6, 7, 8];
        assert_eq!(mangled(&sample), mangled(&sample));
        // Every cut, every bit, four values a byte, and the random ones.
        assert_eq!(mangled(&sample).len(), 8 + 8 * 12 + 512);
        assert!(mangled(&[]).iter().all(Vec::is_empty));
    }
}
