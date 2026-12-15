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

/// `GenerationPolicy` says how a write uses the generation of the record.
#[derive(Debug, PartialEq, Eq, Clone, Default, Copy)]
pub enum GenerationPolicy {
    /// The generation does not restrict the write.
    #[default]
    None = 0,

    /// Update or delete the record if the expected generation is equal to
    /// the generation on the server. Otherwise the write fails.
    ExpectGenEqual = 1,

    /// Update or delete the record if the expected generation is greater
    /// than the generation on the server. Otherwise the write fails. Use it
    /// to restore records after a backup.
    ExpectGenGreater = 2,
}
