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

/// Whether a batch sent nothing because no key has a node: `groups` is the
/// number of nodes that have a key of the batch. The batch fails then.
pub const fn nothing_sent(groups: usize) -> bool {
    groups == 0
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_batch_with_no_group_sent_nothing() {
        assert!(nothing_sent(0));
        assert!(!nothing_sent(1) && !nothing_sent(usize::MAX));
    }
}
