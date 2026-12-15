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

//! `HyperLogLog` (HLL) operations for the client's `operate()` method.
//!
//! The server does not support HLL operations on HLL items nested in lists or
//! maps.

use std::sync::Arc;

use crate::msgpack::encoder::pack_hll_op;
use crate::operations::cdt::{CdtArgument, CdtOperation};
use crate::operations::cdt_context::DEFAULT_CTX;
use crate::operations::{Operation, OperationBin, OperationData, OperationType};
use crate::Value;

crate::flags::bit_flags! {
    /// Write flags for HLL operations, carried by [`HllPolicy`]. Combine with `|`.
    pub struct HllWriteFlags(u8);
    /// Default. Create the bin or update it.
    const DEFAULT = 0;
    /// Create the bin only when it does not exist.
    /// When the bin exists, the server denies the operation.
    const CREATE_ONLY = 1;
    /// Overwrite the bin only when it exists.
    /// When the bin does not exist, the server denies the operation.
    const UPDATE_ONLY = 2;
    /// Do not raise an error when the server denies the operation.
    const NO_FAIL = 4;
    /// Allow the result to use the smallest index bit count of the given sets.
    /// Also allow a less precise HLL algorithm when the min hash bits of the
    /// sets do not match.
    const ALLOW_FOLD = 8;
}

/// Policy for HLL write operations.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct HllPolicy {
    /// The write flags.
    pub flags: HllWriteFlags,
}

impl HllPolicy {
    /// Creates a policy with the given [`HllWriteFlags`]. Combine flags with `|`.
    pub const fn new(write_flags: HllWriteFlags) -> Self {
        HllPolicy { flags: write_flags }
    }
}

impl Default for HllPolicy {
    /// Returns the default policy for HLL operations.
    fn default() -> Self {
        HllPolicy::new(HllWriteFlags::DEFAULT)
    }
}

#[derive(Debug, Clone, Copy)]
pub(crate) enum HLLOpType {
    Init = 0,
    Add = 1,
    SetUnion = 2,
    SetCount = 3,
    Fold = 4,
    Count = 50,
    Union = 51,
    UnionCount = 52,
    IntersectCount = 53,
    Similarity = 54,
    Describe = 55,
}

/// Creates an HLL init operation.
/// The server creates a new HLL or resets an existing HLL.
/// The server does not return a value.
#[must_use]
pub fn init(policy: &HllPolicy, bin: impl Into<String>, index_bit_count: i64) -> Operation {
    init_with_min_hash(policy, bin, index_bit_count, -1)
}

/// Creates an HLL init operation with min hash bits.
/// The server creates a new HLL or resets an existing HLL.
/// The server does not return a value.
#[must_use]
pub fn init_with_min_hash(
    policy: &HllPolicy,
    bin: impl Into<String>,
    index_bit_count: i64,
    min_hash_bit_count: i64,
) -> Operation {
    let cdt_op = CdtOperation {
        op: HLLOpType::Init as u8,
        encoder: Arc::new(pack_hll_op),
        args: vec![
            CdtArgument::Int(index_bit_count),
            CdtArgument::Int(min_hash_bit_count),
            CdtArgument::Byte(policy.flags.bits()),
        ],
    };
    Operation {
        op: OperationType::HllWrite,
        ctx: DEFAULT_CTX,
        bin: OperationBin::Name(bin.into()),
        data: OperationData::HLLOp(cdt_op),
    }
}

/// Creates an HLL add operation. The HLL bin must already exist.
/// The server adds the values to the HLL set.
/// The server returns the number of entries that caused the HLL to update a register.
#[must_use]
pub fn add(policy: &HllPolicy, bin: impl Into<String>, list: Vec<Value>) -> Operation {
    add_with_index_and_min_hash(policy, bin, list, -1, -1)
}

/// Creates an HLL add operation.
///
/// The server adds the values to the HLL set. If the HLL bin does not exist, the server
/// creates it with `index_bit_count`. The server returns the number of entries that
/// caused the HLL to update a register.
#[must_use]
pub fn add_with_index(
    policy: &HllPolicy,
    bin: impl Into<String>,
    list: Vec<Value>,
    index_bit_count: i64,
) -> Operation {
    add_with_index_and_min_hash(policy, bin, list, index_bit_count, -1)
}

/// Creates an HLL add operation with min hash bits.
///
/// The server adds the values to the HLL set. If the HLL bin does not exist, the server
/// creates it with `index_bit_count` and `min_hash_bit_count`.
/// The server returns the number of entries that caused the HLL to update a register.
#[must_use]
pub fn add_with_index_and_min_hash(
    policy: &HllPolicy,
    bin: impl Into<String>,
    list: Vec<Value>,
    index_bit_count: i64,
    min_hash_bit_count: i64,
) -> Operation {
    let cdt_op = CdtOperation {
        op: HLLOpType::Add as u8,
        encoder: Arc::new(pack_hll_op),
        args: vec![
            CdtArgument::List(list),
            CdtArgument::Int(index_bit_count),
            CdtArgument::Int(min_hash_bit_count),
            CdtArgument::Byte(policy.flags.bits()),
        ],
    };
    Operation {
        op: OperationType::HllWrite,
        ctx: DEFAULT_CTX,
        bin: OperationBin::Name(bin.into()),
        data: OperationData::HLLOp(cdt_op),
    }
}

/// Creates an HLL set union operation.
/// The server sets the HLL bin to the union of the given HLL objects and the bin.
/// The server does not return a value.
#[must_use]
pub fn set_union(policy: &HllPolicy, bin: impl Into<String>, list: Vec<Value>) -> Operation {
    let cdt_op = CdtOperation {
        op: HLLOpType::SetUnion as u8,
        encoder: Arc::new(pack_hll_op),
        args: vec![
            CdtArgument::List(list),
            CdtArgument::Byte(policy.flags.bits()),
        ],
    };
    Operation {
        op: OperationType::HllWrite,
        ctx: DEFAULT_CTX,
        bin: OperationBin::Name(bin.into()),
        data: OperationData::HLLOp(cdt_op),
    }
}

/// Creates an HLL refresh operation.
/// The server updates the cached count, if it is stale, and returns the count.
#[must_use]
pub fn refresh_count(bin: impl Into<String>) -> Operation {
    let cdt_op = CdtOperation {
        op: HLLOpType::SetCount as u8,
        encoder: Arc::new(pack_hll_op),
        args: vec![],
    };
    Operation {
        op: OperationType::HllWrite,
        ctx: DEFAULT_CTX,
        bin: OperationBin::Name(bin.into()),
        data: OperationData::HLLOp(cdt_op),
    }
}

/// Creates an HLL fold operation.
///
/// The server folds the index bit count of the HLL bin to `index_bit_count`.
/// This is possible only when the min hash bit count of the HLL bin is 0.
/// The server does not return a value.
#[must_use]
pub fn fold(bin: impl Into<String>, index_bit_count: i64) -> Operation {
    let cdt_op = CdtOperation {
        op: HLLOpType::Fold as u8,
        encoder: Arc::new(pack_hll_op),
        args: vec![CdtArgument::Int(index_bit_count)],
    };
    Operation {
        op: OperationType::HllWrite,
        ctx: DEFAULT_CTX,
        bin: OperationBin::Name(bin.into()),
        data: OperationData::HLLOp(cdt_op),
    }
}

/// Creates an HLL count operation.
/// The server returns the estimated number of elements in the HLL bin.
#[must_use]
pub fn get_count(bin: impl Into<String>) -> Operation {
    let cdt_op = CdtOperation {
        op: HLLOpType::Count as u8,
        encoder: Arc::new(pack_hll_op),
        args: vec![],
    };
    Operation {
        op: OperationType::HllRead,
        ctx: DEFAULT_CTX,
        bin: OperationBin::Name(bin.into()),
        data: OperationData::HLLOp(cdt_op),
    }
}

/// Creates an HLL union operation.
/// The server returns an HLL object that is the union of the HLL objects in `list`
/// and the HLL bin.
#[must_use]
pub fn get_union(bin: impl Into<String>, list: Vec<Value>) -> Operation {
    let cdt_op = CdtOperation {
        op: HLLOpType::Union as u8,
        encoder: Arc::new(pack_hll_op),
        args: vec![CdtArgument::List(list)],
    };
    Operation {
        op: OperationType::HllRead,
        ctx: DEFAULT_CTX,
        bin: OperationBin::Name(bin.into()),
        data: OperationData::HLLOp(cdt_op),
    }
}

/// Creates an HLL union count operation.
/// The server returns the estimated number of elements in the union of the HLL objects in
/// `list` and the HLL bin.
#[must_use]
pub fn get_union_count(bin: impl Into<String>, list: Vec<Value>) -> Operation {
    let cdt_op = CdtOperation {
        op: HLLOpType::UnionCount as u8,
        encoder: Arc::new(pack_hll_op),
        args: vec![CdtArgument::List(list)],
    };
    Operation {
        op: OperationType::HllRead,
        ctx: DEFAULT_CTX,
        bin: OperationBin::Name(bin.into()),
        data: OperationData::HLLOp(cdt_op),
    }
}

/// Creates an HLL intersect count operation.
/// The server returns the estimated number of elements in the intersection of the HLL objects
/// in `list` and the HLL bin.
#[must_use]
pub fn get_intersect_count(bin: impl Into<String>, list: Vec<Value>) -> Operation {
    let cdt_op = CdtOperation {
        op: HLLOpType::IntersectCount as u8,
        encoder: Arc::new(pack_hll_op),
        args: vec![CdtArgument::List(list)],
    };
    Operation {
        op: OperationType::HllRead,
        ctx: DEFAULT_CTX,
        bin: OperationBin::Name(bin.into()),
        data: OperationData::HLLOp(cdt_op),
    }
}

/// Creates an HLL similarity operation.
/// The server returns the estimated similarity of the HLL objects in `list` and the HLL bin,
/// as a float.
#[must_use]
pub fn get_similarity(bin: impl Into<String>, list: Vec<Value>) -> Operation {
    let cdt_op = CdtOperation {
        op: HLLOpType::Similarity as u8,
        encoder: Arc::new(pack_hll_op),
        args: vec![CdtArgument::List(list)],
    };
    Operation {
        op: OperationType::HllRead,
        ctx: DEFAULT_CTX,
        bin: OperationBin::Name(bin.into()),
        data: OperationData::HLLOp(cdt_op),
    }
}

/// Creates an HLL describe operation.
/// The server returns a list of two integers: the index bit count and the min hash bit count
/// of the HLL bin.
#[must_use]
pub fn describe(bin: impl Into<String>) -> Operation {
    let cdt_op = CdtOperation {
        op: HLLOpType::Describe as u8,
        encoder: Arc::new(pack_hll_op),
        args: vec![],
    };
    Operation {
        op: OperationType::HllRead,
        ctx: DEFAULT_CTX,
        bin: OperationBin::Name(bin.into()),
        data: OperationData::HLLOp(cdt_op),
    }
}
