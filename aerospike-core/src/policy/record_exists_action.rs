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
//

/// `RecordExistsAction` says what a write does when the record exists
/// already, and when it does not.
#[derive(Debug, PartialEq, Eq, Clone, Default, Copy)]
pub enum RecordExistsAction {
    /// Create or update the record. The server merges the bins of the write
    /// with the bins that exist.
    #[default]
    Update = 0,

    /// Update the record only. The write fails if the record does not exist.
    /// The server merges the bins of the write with the bins that exist.
    UpdateOnly,

    /// Create or replace the record. The server deletes the bins that the
    /// write does not name. Aerospike 2 server 2.7.5 or later, and
    /// Aerospike 3 server 3.1.6 or later.
    Replace,

    /// Replace the record only. The write fails if the record does not
    /// exist. The server deletes the bins that the write does not name.
    /// Aerospike 2 server 2.7.5 or later, and Aerospike 3 server 3.1.6 or
    /// later.
    ReplaceOnly,

    /// Create the record only. The write fails if the record exists.
    CreateOnly,
}
