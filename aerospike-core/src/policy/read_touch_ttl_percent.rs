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

const SERVER_DEFAULT: u32 = 0x0000_0000;
const DONT_RESET: u32 = 0xFFFF_FFFF; // -1 as i32

/// `ReadTouchTtl` says how a read changes the TTL (time to live) of a record.
///
/// With this setting, the server can operate as a read-based LRU cache, in
/// which the records that were read least recently expire first. The value
/// is a percentage of the TTL of the most recent write. A read in that last
/// part of the life of the record touches the record.
///
/// For example, the most recent write had a TTL of 10 hours and the value is
/// `Percent(80)`. The next read in the last 8 hours of the record (2 hours or
/// more after the write) touches the record. The touch sets the TTL to 10
/// hours again.
///
/// Supported in server v8+.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReadTouchTtl {
    /// 1 to 100: a read resets the TTL of the record when the record is in
    /// this last percentage of the TTL of the most recent write. The client
    /// sends the number as it is, so `Percent(0)` is the same as
    /// `ServerDefault`.
    Percent(u8),

    /// Use the server configuration `default-read-touch-ttl-pct` of the
    /// namespace or set of the record.
    ServerDefault,

    /// A read does not reset the TTL of the record.
    DontReset,
}

impl From<ReadTouchTtl> for u32 {
    fn from(exp: ReadTouchTtl) -> u32 {
        match exp {
            ReadTouchTtl::Percent(pct) => u32::from(pct),
            ReadTouchTtl::ServerDefault => SERVER_DEFAULT,
            ReadTouchTtl::DontReset => DONT_RESET,
        }
    }
}
