// Copyright 2015-2026 Aerospike, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! Bit operations on bytes bins, for the client's `operate()` method.
//!
//! Offsets count from left to right. A negative offset counts backwards from
//! the end of the bitmap. An offset or a range that is out of bounds fails with
//! [`ResultCode::OpNotApplicable`](crate::ResultCode::OpNotApplicable).
//!
//! Example:
//!
//! ```
//! use aerospike::operations::bitwise::{resize, BitwiseResizeFlags, BitPolicy};
//! // bin = [0b00000001, 0b01000010]
//! // Resize the bitmap to 3 bytes.
//! let _ = resize("bin", 3, BitwiseResizeFlags::DEFAULT, &BitPolicy::default());
//! // bin result = [0b00000001, 0b01000010, 0b00000000]
//! ```

use std::sync::Arc;

use crate::msgpack::encoder::pack_cdt_bit_op;
use crate::operations::cdt::{CdtArgument, CdtOperation};
use crate::operations::cdt_context::DEFAULT_CTX;
use crate::operations::{Operation, OperationBin, OperationData, OperationType};
use crate::Value;

#[derive(Debug, Clone, Copy)]
pub(crate) enum CdtBitwiseOpType {
    Resize = 0,
    Insert = 1,
    Remove = 2,
    Set = 3,
    Or = 4,
    Xor = 5,
    And = 6,
    Not = 7,
    LShift = 8,
    RShift = 9,
    Add = 10,
    Subtract = 11,
    SetInt = 12,
    Get = 50,
    Count = 51,
    LScan = 52,
    RScan = 53,
    GetInt = 54,
    B64Encode = 55,
}

crate::flags::bit_flags! {
    /// Flags for the bitwise [`resize`] operation. Combine with `|`.
    pub struct BitwiseResizeFlags(u8);
    /// Resize at the end, in either direction.
    const DEFAULT = 0;
    /// Add or remove bytes at the beginning, not at the end.
    const FROM_FRONT = 1;
    /// Allow the size of the bytes bin to increase only.
    const GROW_ONLY = 2;
    /// Allow the size of the bytes bin to decrease only.
    const SHRINK_ONLY = 4;
}

crate::flags::bit_flags! {
    /// Write flags for bitwise operations, carried by [`BitPolicy`]. Combine with `|`.
    pub struct BitwiseWriteFlags(u8);
    /// Create the bin or update it.
    const DEFAULT = 0;
    /// Create the bin only when it does not exist.
    /// When the bin exists, the server denies the operation.
    const CREATE_ONLY = 1;
    /// Overwrite the bin only when it exists.
    /// When the bin does not exist, the server denies the operation.
    const UPDATE_ONLY = 2;
    /// Do not raise an error when the server denies the operation.
    const NO_FAIL = 4;
    /// Let the server commit the other valid operations when it denies this
    /// operation because of a flag.
    const PARTIAL = 8;
}

/// The action that the server takes when a bitwise add or subtract overflows
/// or underflows.
#[derive(Debug, Clone)]
pub enum BitwiseOverflowActions {
    /// Fail the operation with an error.
    Fail = 0,
    /// On an overflow, set the maximum value. On an underflow, set the minimum value.
    /// Example: MAXINT + 1 = MAXINT
    Saturate = 2,
    /// On an overflow or underflow, wrap the value.
    /// Example: for a signed number, MAXINT + 1 = MININT. For an unsigned
    /// number, the maximum value + 1 = 0.
    Wrap = 4,
}
/// Policy for bit write operations.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct BitPolicy {
    /// The write flags.
    pub flags: BitwiseWriteFlags,
}

impl BitPolicy {
    /// Creates a new `BitPolicy` with the given [`BitwiseWriteFlags`].
    pub const fn new(flags: BitwiseWriteFlags) -> Self {
        BitPolicy { flags }
    }
}

impl Default for BitPolicy {
    /// Returns the default `BitPolicy`.
    fn default() -> Self {
        BitPolicy::new(BitwiseWriteFlags::DEFAULT)
    }
}

/// Creates a byte "resize" operation.
/// The server resizes the bytes bin to `byte_size`, as `resize_flags` sets.
/// The server does not return a value.
///
/// Example:
/// ```text
/// bin = [0b00000001, 0b01000010]
/// byteSize = 4
/// resizeFlags = 0
/// bin result = [0b00000001, 0b01000010, 0b00000000, 0b00000000]
/// ```
#[must_use]
pub fn resize(
    bin: impl Into<String>,
    byte_size: i64,
    resize_flags: BitwiseResizeFlags,
    policy: &BitPolicy,
) -> Operation {
    let args = vec![
        CdtArgument::Int(byte_size),
        CdtArgument::Byte(policy.flags.bits()),
        CdtArgument::Byte(resize_flags.bits()),
    ];
    let cdt_op = CdtOperation {
        op: CdtBitwiseOpType::Resize as u8,
        encoder: Arc::new(pack_cdt_bit_op),
        args,
    };
    Operation {
        op: OperationType::BitWrite,
        ctx: DEFAULT_CTX,
        bin: OperationBin::Name(bin.into()),
        data: OperationData::CdtBitOp(cdt_op),
    }
}

/// Creates a byte "insert" operation.
/// The server inserts the bytes of `value` into the bytes bin at `byte_offset`.
/// The server does not return a value.
///
/// Example:
/// ```text
/// bin = [0b00000001, 0b01000010, 0b00000011, 0b00000100, 0b00000101]
/// byteOffset = 1
/// value = [0b11111111, 0b11000111]
/// bin result = [0b00000001, 0b11111111, 0b11000111, 0b01000010, 0b00000011, 0b00000100, 0b00000101]
/// ```
#[must_use]
pub fn insert(bin: impl Into<String>, byte_offset: i64, value: Value, policy: &BitPolicy) -> Operation {
    let cdt_op = CdtOperation {
        op: CdtBitwiseOpType::Insert as u8,
        encoder: Arc::new(pack_cdt_bit_op),
        args: vec![
            CdtArgument::Int(byte_offset),
            CdtArgument::Value(value),
            CdtArgument::Byte(policy.flags.bits()),
        ],
    };

    Operation {
        op: OperationType::BitWrite,
        ctx: DEFAULT_CTX,
        bin: OperationBin::Name(bin.into()),
        data: OperationData::CdtBitOp(cdt_op),
    }
}

/// Creates a byte "remove" operation.
/// The server removes `byte_size` bytes from the bytes bin at `byte_offset`.
/// The server does not return a value.
///
/// Example:
/// ```text
/// bin = [0b00000001, 0b01000010, 0b00000011, 0b00000100, 0b00000101]
/// byteOffset = 2
/// byteSize = 3
/// bin result = [0b00000001, 0b01000010]
/// ```
#[must_use]
pub fn remove(bin: impl Into<String>, byte_offset: i64, byte_size: i64, policy: &BitPolicy) -> Operation {
    let cdt_op = CdtOperation {
        op: CdtBitwiseOpType::Remove as u8,
        encoder: Arc::new(pack_cdt_bit_op),
        args: vec![
            CdtArgument::Int(byte_offset),
            CdtArgument::Int(byte_size),
            CdtArgument::Byte(policy.flags.bits()),
        ],
    };

    Operation {
        op: OperationType::BitWrite,
        ctx: DEFAULT_CTX,
        bin: OperationBin::Name(bin.into()),
        data: OperationData::CdtBitOp(cdt_op),
    }
}

/// Creates a bit "set" operation.
/// The server sets `value` on the bytes bin at `bit_offset` for `bit_size`.
/// The server does not return a value.
///
/// Example:
/// ```text
/// bin = [0b00000001, 0b01000010, 0b00000011, 0b00000100, 0b00000101]
/// bitOffset = 13
/// bitSize = 3
/// value = [0b11100000]
/// bin result = [0b00000001, 0b01000111, 0b00000011, 0b00000100, 0b00000101]
/// ```
#[must_use]
pub fn set(
    bin: impl Into<String>,
    bit_offset: i64,
    bit_size: i64,
    value: Value,
    policy: &BitPolicy,
) -> Operation {
    let cdt_op = CdtOperation {
        op: CdtBitwiseOpType::Set as u8,
        encoder: Arc::new(pack_cdt_bit_op),
        args: vec![
            CdtArgument::Int(bit_offset),
            CdtArgument::Int(bit_size),
            CdtArgument::Value(value),
            CdtArgument::Byte(policy.flags.bits()),
        ],
    };

    Operation {
        op: OperationType::BitWrite,
        ctx: DEFAULT_CTX,
        bin: OperationBin::Name(bin.into()),
        data: OperationData::CdtBitOp(cdt_op),
    }
}

/// Creates a bit "or" operation.
/// The server does a bitwise "or" of `value` and the bytes bin at `bit_offset` for `bit_size`.
/// The server does not return a value.
///
/// Example:
/// ```text
/// bin = [0b00000001, 0b01000010, 0b00000011, 0b00000100, 0b00000101]
/// bitOffset = 17
/// bitSize = 6
/// value = [0b10101000]
/// bin result = [0b00000001, 0b01000010, 0b01010111, 0b00000100, 0b00000101]
/// ```
#[must_use]
pub fn or(
    bin: impl Into<String>,
    bit_offset: i64,
    bit_size: i64,
    value: Value,
    policy: &BitPolicy,
) -> Operation {
    let cdt_op = CdtOperation {
        op: CdtBitwiseOpType::Or as u8,
        encoder: Arc::new(pack_cdt_bit_op),
        args: vec![
            CdtArgument::Int(bit_offset),
            CdtArgument::Int(bit_size),
            CdtArgument::Value(value),
            CdtArgument::Byte(policy.flags.bits()),
        ],
    };

    Operation {
        op: OperationType::BitWrite,
        ctx: DEFAULT_CTX,
        bin: OperationBin::Name(bin.into()),
        data: OperationData::CdtBitOp(cdt_op),
    }
}

/// Creates a bit "exclusive or" operation.
/// The server does a bitwise "xor" of `value` and the bytes bin at `bit_offset` for `bit_size`.
/// The server does not return a value.
///
/// Example:
/// ```text
/// bin = [0b00000001, 0b01000010, 0b00000011, 0b00000100, 0b00000101]
/// bitOffset = 17
/// bitSize = 6
/// value = [0b10101100]
/// bin result = [0b00000001, 0b01000010, 0b01010101, 0b00000100, 0b00000101]
/// ```
#[must_use]
pub fn xor(
    bin: impl Into<String>,
    bit_offset: i64,
    bit_size: i64,
    value: Value,
    policy: &BitPolicy,
) -> Operation {
    let cdt_op = CdtOperation {
        op: CdtBitwiseOpType::Xor as u8,
        encoder: Arc::new(pack_cdt_bit_op),
        args: vec![
            CdtArgument::Int(bit_offset),
            CdtArgument::Int(bit_size),
            CdtArgument::Value(value),
            CdtArgument::Byte(policy.flags.bits()),
        ],
    };

    Operation {
        op: OperationType::BitWrite,
        ctx: DEFAULT_CTX,
        bin: OperationBin::Name(bin.into()),
        data: OperationData::CdtBitOp(cdt_op),
    }
}

/// Creates a bit "and" operation.
/// The server does a bitwise "and" of `value` and the bytes bin at `bit_offset` for `bit_size`.
/// The server does not return a value.
///
/// Example:
/// ```text
/// bin = [0b00000001, 0b01000010, 0b00000011, 0b00000100, 0b00000101]
/// bitOffset = 23
/// bitSize = 9
/// value = [0b00111100, 0b10000000]
/// bin result = [0b00000001, 0b01000010, 0b00000010, 0b00000000, 0b00000101]
/// ```
#[must_use]
pub fn and(
    bin: impl Into<String>,
    bit_offset: i64,
    bit_size: i64,
    value: Value,
    policy: &BitPolicy,
) -> Operation {
    let cdt_op = CdtOperation {
        op: CdtBitwiseOpType::And as u8,
        encoder: Arc::new(pack_cdt_bit_op),
        args: vec![
            CdtArgument::Int(bit_offset),
            CdtArgument::Int(bit_size),
            CdtArgument::Value(value),
            CdtArgument::Byte(policy.flags.bits()),
        ],
    };

    Operation {
        op: OperationType::BitWrite,
        ctx: DEFAULT_CTX,
        bin: OperationBin::Name(bin.into()),
        data: OperationData::CdtBitOp(cdt_op),
    }
}

/// Creates a bit "not" operation.
/// The server negates the bytes bin starting at `bit_offset` for `bit_size`.
/// The server does not return a value.
///
/// Example:
/// ```text
/// bin = [0b00000001, 0b01000010, 0b00000011, 0b00000100, 0b00000101]
/// bitOffset = 25
/// bitSize = 6
/// bin result = [0b00000001, 0b01000010, 0b00000011, 0b01111010, 0b00000101]
/// ```
#[must_use]
pub fn not(bin: impl Into<String>, bit_offset: i64, bit_size: i64, policy: &BitPolicy) -> Operation {
    let cdt_op = CdtOperation {
        op: CdtBitwiseOpType::Not as u8,
        encoder: Arc::new(pack_cdt_bit_op),
        args: vec![
            CdtArgument::Int(bit_offset),
            CdtArgument::Int(bit_size),
            CdtArgument::Byte(policy.flags.bits()),
        ],
    };

    Operation {
        op: OperationType::BitWrite,
        ctx: DEFAULT_CTX,
        bin: OperationBin::Name(bin.into()),
        data: OperationData::CdtBitOp(cdt_op),
    }
}

/// Creates a bit "left shift" operation.
/// The server shifts the bytes bin left by `shift` bits, starting at `bit_offset` for `bit_size`.
/// The server does not return a value.
///
/// Example:
/// ```text
/// bin = [0b00000001, 0b01000010, 0b00000011, 0b00000100, 0b00000101]
/// bitOffset = 32
/// bitSize = 8
/// shift = 3
/// bin result = [0b00000001, 0b01000010, 0b00000011, 0b00000100, 0b00101000]
/// ```
#[must_use]
pub fn lshift(
    bin: impl Into<String>,
    bit_offset: i64,
    bit_size: i64,
    shift: i64,
    policy: &BitPolicy,
) -> Operation {
    let cdt_op = CdtOperation {
        op: CdtBitwiseOpType::LShift as u8,
        encoder: Arc::new(pack_cdt_bit_op),
        args: vec![
            CdtArgument::Int(bit_offset),
            CdtArgument::Int(bit_size),
            CdtArgument::Int(shift),
            CdtArgument::Byte(policy.flags.bits()),
        ],
    };

    Operation {
        op: OperationType::BitWrite,
        ctx: DEFAULT_CTX,
        bin: OperationBin::Name(bin.into()),
        data: OperationData::CdtBitOp(cdt_op),
    }
}

/// Creates a bit "right shift" operation.
/// The server shifts the bytes bin right by `shift` bits, starting at `bit_offset` for `bit_size`.
/// The server does not return a value.
///
/// Example:
/// ```text
/// bin = [0b00000001, 0b01000010, 0b00000011, 0b00000100, 0b00000101]
/// bitOffset = 0
/// bitSize = 9
/// shift = 1
/// bin result = [0b00000000, 0b11000010, 0b00000011, 0b00000100, 0b00000101]
/// ```
#[must_use]
pub fn rshift(
    bin: impl Into<String>,
    bit_offset: i64,
    bit_size: i64,
    shift: i64,
    policy: &BitPolicy,
) -> Operation {
    let cdt_op = CdtOperation {
        encoder: Arc::new(pack_cdt_bit_op),
        op: CdtBitwiseOpType::RShift as u8,
        args: vec![
            CdtArgument::Int(bit_offset),
            CdtArgument::Int(bit_size),
            CdtArgument::Int(shift),
            CdtArgument::Byte(policy.flags.bits()),
        ],
    };

    Operation {
        op: OperationType::BitWrite,
        ctx: DEFAULT_CTX,
        bin: OperationBin::Name(bin.into()),
        data: OperationData::CdtBitOp(cdt_op),
    }
}

/// Creates a bit "add" operation.
///
/// The server adds `value` to the bytes bin starting at `bit_offset` for `bit_size`.
/// `bit_size` must be 64 or less. `signed` says whether the bits are a signed number.
/// When the add overflows or underflows, the server takes the given `action`.
/// The server does not return a value.
///
/// Example:
/// ```text
/// bin = [0b00000001, 0b01000010, 0b00000011, 0b00000100, 0b00000101]
/// bitOffset = 24
/// bitSize = 16
/// value = 128
/// signed = false
/// bin result = [0b00000001, 0b01000010, 0b00000011, 0b00000100, 0b10000101]
/// ```
#[must_use]
pub fn add(
    bin: impl Into<String>,
    bit_offset: i64,
    bit_size: i64,
    value: i64,
    signed: bool,
    action: BitwiseOverflowActions,
    policy: &BitPolicy,
) -> Operation {
    let mut action_flags = action as u8;
    if signed {
        action_flags |= 1;
    }

    let cdt_op = CdtOperation {
        op: CdtBitwiseOpType::Add as u8,
        encoder: Arc::new(pack_cdt_bit_op),
        args: vec![
            CdtArgument::Int(bit_offset),
            CdtArgument::Int(bit_size),
            CdtArgument::Int(value),
            CdtArgument::Byte(policy.flags.bits()),
            CdtArgument::Byte(action_flags),
        ],
    };

    Operation {
        op: OperationType::BitWrite,
        ctx: DEFAULT_CTX,
        bin: OperationBin::Name(bin.into()),
        data: OperationData::CdtBitOp(cdt_op),
    }
}

/// Creates a bit "subtract" operation.
///
/// The server subtracts `value` from the bytes bin starting at `bit_offset` for `bit_size`.
/// `bit_size` must be 64 or less. `signed` says whether the bits are a signed number.
/// When the subtract overflows or underflows, the server takes the given `action`.
/// The server does not return a value.
///
/// Example:
/// ```text
/// bin = [0b00000001, 0b01000010, 0b00000011, 0b00000100, 0b00000101]
/// bitOffset = 24
/// bitSize = 16
/// value = 128
/// signed = false
/// bin result = [0b00000001, 0b01000010, 0b00000011, 0b00000011, 0b10000101]
/// ```
#[must_use]
pub fn subtract(
    bin: impl Into<String>,
    bit_offset: i64,
    bit_size: i64,
    value: i64,
    signed: bool,
    action: BitwiseOverflowActions,
    policy: &BitPolicy,
) -> Operation {
    let mut action_flags = action as u8;
    if signed {
        action_flags |= 1;
    }

    let cdt_op = CdtOperation {
        op: CdtBitwiseOpType::Subtract as u8,
        encoder: Arc::new(pack_cdt_bit_op),
        args: vec![
            CdtArgument::Int(bit_offset),
            CdtArgument::Int(bit_size),
            CdtArgument::Int(value),
            CdtArgument::Byte(policy.flags.bits()),
            CdtArgument::Byte(action_flags),
        ],
    };

    Operation {
        op: OperationType::BitWrite,
        ctx: DEFAULT_CTX,
        bin: OperationBin::Name(bin.into()),
        data: OperationData::CdtBitOp(cdt_op),
    }
}

/// Creates a bit "set integer" operation. The server sets the integer `value` on the bytes
/// bin starting at `bit_offset` for `bit_size`. `bit_size` must be 64 or less. The server
/// does not return a value.
///
/// Example:
/// ```text
/// bin = [0b00000001, 0b01000010, 0b00000011, 0b00000100, 0b00000101]
/// bitOffset = 1
/// bitSize = 8
/// value = 127
/// bin result = [0b00111111, 0b11000010, 0b00000011, 0b00000100, 0b00000101]
/// ```
#[must_use]
pub fn set_int(
    bin: impl Into<String>,
    bit_offset: i64,
    bit_size: i64,
    value: i64,
    policy: &BitPolicy,
) -> Operation {
    let cdt_op = CdtOperation {
        op: CdtBitwiseOpType::SetInt as u8,
        encoder: Arc::new(pack_cdt_bit_op),
        args: vec![
            CdtArgument::Int(bit_offset),
            CdtArgument::Int(bit_size),
            CdtArgument::Int(value),
            CdtArgument::Byte(policy.flags.bits()),
        ],
    };

    Operation {
        op: OperationType::BitWrite,
        ctx: DEFAULT_CTX,
        bin: OperationBin::Name(bin.into()),
        data: OperationData::CdtBitOp(cdt_op),
    }
}

/// Creates a bit "get" operation.
/// The server returns the bits of the bytes bin starting at `bit_offset` for `bit_size`.
///
/// Example:
/// ```text
/// bin = [0b00000001, 0b01000010, 0b00000011, 0b00000100, 0b00000101]
/// bitOffset = 9
/// bitSize = 5
/// returns [0b1000000]
/// ```
#[must_use]
pub fn get(bin: impl Into<String>, bit_offset: i64, bit_size: i64) -> Operation {
    let cdt_op = CdtOperation {
        op: CdtBitwiseOpType::Get as u8,
        encoder: Arc::new(pack_cdt_bit_op),
        args: vec![CdtArgument::Int(bit_offset), CdtArgument::Int(bit_size)],
    };

    Operation {
        op: OperationType::BitRead,
        ctx: DEFAULT_CTX,
        bin: OperationBin::Name(bin.into()),
        data: OperationData::CdtBitOp(cdt_op),
    }
}

/// Creates a bit "count" operation. The server returns the number of set bits in the bytes
/// bin starting at `bit_offset` for `bit_size`.
///
/// Example:
/// ```text
/// bin = [0b00000001, 0b01000010, 0b00000011, 0b00000100, 0b00000101]
/// bitOffset = 20
/// bitSize = 4
/// returns 2
/// ```
#[must_use]
pub fn count(bin: impl Into<String>, bit_offset: i64, bit_size: i64) -> Operation {
    let cdt_op = CdtOperation {
        op: CdtBitwiseOpType::Count as u8,
        encoder: Arc::new(pack_cdt_bit_op),
        args: vec![CdtArgument::Int(bit_offset), CdtArgument::Int(bit_size)],
    };

    Operation {
        op: OperationType::BitRead,
        ctx: DEFAULT_CTX,
        bin: OperationBin::Name(bin.into()),
        data: OperationData::CdtBitOp(cdt_op),
    }
}

/// Creates a bit "left scan" operation.
/// The server returns the bit offset of the first bit equal to `value` in the bytes bin,
/// starting at `bit_offset` for `bit_size`.
///
/// Example:
/// ```text
/// bin = [0b00000001, 0b01000010, 0b00000011, 0b00000100, 0b00000101]
/// bitOffset = 24
/// bitSize = 8
/// value = true
/// returns 5
/// ```
#[must_use]
pub fn lscan(bin: impl Into<String>, bit_offset: i64, bit_size: i64, value: bool) -> Operation {
    let cdt_op = CdtOperation {
        op: CdtBitwiseOpType::LScan as u8,
        encoder: Arc::new(pack_cdt_bit_op),
        args: vec![
            CdtArgument::Int(bit_offset),
            CdtArgument::Int(bit_size),
            CdtArgument::Bool(value),
        ],
    };

    Operation {
        op: OperationType::BitRead,
        ctx: DEFAULT_CTX,
        bin: OperationBin::Name(bin.into()),
        data: OperationData::CdtBitOp(cdt_op),
    }
}

/// Creates a bit "right scan" operation.
/// The server returns the bit offset of the last bit equal to `value` in the bytes bin,
/// starting at `bit_offset` for `bit_size`.
///
/// Example:
/// ```text
/// bin = [0b00000001, 0b01000010, 0b00000011, 0b00000100, 0b00000101]
/// bitOffset = 32
/// bitSize = 8
/// value = true
/// returns 7
/// ```
#[must_use]
pub fn rscan(bin: impl Into<String>, bit_offset: i64, bit_size: i64, value: bool) -> Operation {
    let cdt_op = CdtOperation {
        op: CdtBitwiseOpType::RScan as u8,
        encoder: Arc::new(pack_cdt_bit_op),
        args: vec![
            CdtArgument::Int(bit_offset),
            CdtArgument::Int(bit_size),
            CdtArgument::Bool(value),
        ],
    };

    Operation {
        op: OperationType::BitRead,
        ctx: DEFAULT_CTX,
        bin: OperationBin::Name(bin.into()),
        data: OperationData::CdtBitOp(cdt_op),
    }
}

/// Creates a bit "get integer" operation.
/// The server returns the integer in the bytes bin starting at `bit_offset` for `bit_size`.
/// `signed` says whether the bits are a signed number.
///
/// Example:
/// ```text
/// bin = [0b00000001, 0b01000010, 0b00000011, 0b00000100, 0b00000101]
/// bitOffset = 8
/// bitSize = 16
/// signed = false
/// returns 16899
/// ```
#[must_use]
pub fn get_int(bin: impl Into<String>, bit_offset: i64, bit_size: i64, signed: bool) -> Operation {
    let mut args = vec![CdtArgument::Int(bit_offset), CdtArgument::Int(bit_size)];
    if signed {
        args.push(CdtArgument::Byte(1));
    }
    let cdt_op = CdtOperation {
        op: CdtBitwiseOpType::GetInt as u8,
        encoder: Arc::new(pack_cdt_bit_op),
        args,
    };

    Operation {
        op: OperationType::BitRead,
        ctx: DEFAULT_CTX,
        bin: OperationBin::Name(bin.into()),
        data: OperationData::CdtBitOp(cdt_op),
    }
}

/// The `invert_size` flag for a "base64 encode" range: `byte_size` counts back
/// from the end of the bitmap rather than forward from `byte_offset`.
const B64_FLAGS_INVERT_SIZE: u8 = 1;

/// Creates a bit "base64 encode" operation.
///
/// The server returns the base64 text of the whole bytes bin.
///
/// # Example
/// ```text
/// bin = [0b00000001, 0b01000010]
/// returns "AUI="
/// ```
///
/// Needs Aerospike server 8.2.0 or later.
#[must_use]
pub fn b64_encode(bin: impl Into<String>) -> Operation {
    let cdt_op = CdtOperation {
        op: CdtBitwiseOpType::B64Encode as u8,
        encoder: Arc::new(pack_cdt_bit_op),
        args: vec![],
    };

    Operation {
        op: OperationType::BitRead,
        ctx: DEFAULT_CTX,
        bin: OperationBin::Name(bin.into()),
        data: OperationData::CdtBitOp(cdt_op),
    }
}

/// Creates a bit "base64 encode" operation on a byte range.
///
/// The server returns the base64 text of the bytes bin starting at `byte_offset` for
/// `byte_size`. A negative `byte_offset` counts backwards from the end of the
/// bitmap. When `invert_size` is true, `byte_size` counts back from the end of
/// the bitmap. An inverted `byte_size` of 0 therefore encodes to the end.
///
/// # Example
/// ```text
/// bin = [0b00000001, 0b01000010, 0b00000011]
/// byte_offset = 1
/// byte_size = 2
/// invert_size = false
/// returns "QgM="
/// ```
///
/// Needs Aerospike server 8.2.0 or later.
#[must_use]
pub fn b64_encode_range(
    bin: impl Into<String>,
    byte_offset: i64,
    byte_size: i64,
    invert_size: bool,
) -> Operation {
    let mut args = vec![CdtArgument::Int(byte_offset), CdtArgument::Int(byte_size)];
    if invert_size {
        args.push(CdtArgument::Byte(B64_FLAGS_INVERT_SIZE));
    }

    let cdt_op = CdtOperation {
        op: CdtBitwiseOpType::B64Encode as u8,
        encoder: Arc::new(pack_cdt_bit_op),
        args,
    };

    Operation {
        op: OperationType::BitRead,
        ctx: DEFAULT_CTX,
        bin: OperationBin::Name(bin.into()),
        data: OperationData::CdtBitOp(cdt_op),
    }
}
