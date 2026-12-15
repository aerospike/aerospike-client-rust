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

//! List bin operations, for the client's `operate()` method.
//!
//! A list operation takes a negative index. A negative index counts backwards from the end of
//! the list.
//!
//! Index/Count examples:
//!
//! * Index 0: First item in list.
//! * Index 4: Fifth item in list.
//! * Index -1: Last item in list.
//! * Index -3: Third to last item in list.
//! * Index 1, Count 2: Second and third item in list.
//! * Index -3, Count 3: Last three items in list.
//! * Index -5, Count 4: Range between fifth to last item to second to last item inclusive.
//!
//! An index that is out of bounds fails with
//! [`ResultCode::OpNotApplicable`](crate::ResultCode::OpNotApplicable).
//! When a range is partly or fully out of bounds, the server returns the valid part of the
//! range, which can be empty.
//!
//! [`sort`], ordered lists, and rank and value-range operations use the
//! value order of the server. Types rank
//! `Nil < Bool < Int < String < List < Map < Bytes < Float < GeoJSON`.
//! Inside a type, numbers order by value, strings and blobs by byte, lists
//! by element, and maps by length and then by entry.
//! The `Ord` implementation of [`Value`] matches this order, so a
//! `Vec<Value>::sort()` on the client gives the order of the server.

use std::sync::Arc;

use crate::msgpack::encoder::{pack_cdt_create_op, pack_cdt_op};
use crate::operations::cdt::{CdtArgument, CdtOperation};
use crate::operations::cdt_context::DEFAULT_CTX;
use crate::operations::{Operation, OperationBin, OperationData, OperationType};
use crate::Value;

#[derive(Debug, Clone, Copy)]
pub(crate) enum CdtListOpType {
    SetType = 0,
    Append = 1,
    AppendItems = 2,
    Insert = 3,
    InsertItems = 4,
    Pop = 5,
    PopRange = 6,
    Remove = 7,
    RemoveRange = 8,
    Set = 9,
    Trim = 10,
    Clear = 11,
    Increment = 12,
    Sort = 13,
    Size = 16,
    Get = 17,
    GetRange = 18,
    GetByIndex = 19,
    GetByRank = 21,
    GetByValue = 22,
    GetByValueList = 23,
    GetByIndexRange = 24,
    GetByValueInterval = 25,
    GetByRankRange = 26,
    GetByValueRelRankRange = 27,
    StringJoin = 28,
    RemoveByIndex = 32,
    RemoveByRank = 34,
    RemoveByValue = 35,
    RemoveByValueList = 36,
    RemoveByIndexRange = 37,
    RemoveByValueInterval = 38,
    RemoveByRankRange = 39,
    RemoveByValueRelRankRange = 40,
}

/// List storage order.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ListOrderType {
    /// List is not ordered. This is the default.
    Unordered = 0,
    /// List is ordered.
    Ordered = 1,
}

crate::flags::return_type! {
    /// What a list operation returns: one selector, optionally
    /// [`inverted`](Self::inverted).
    ///
    /// ```
    /// use aerospike::ListReturnType;
    ///
    /// let outside = ListReturnType::VALUES.inverted();
    /// assert!(outside.is_inverted());
    /// ```
    pub struct ListReturnType;
    /// Do not return a result.
    const NONE = 0;
    /// Return index offset order.
    /// 0 = first item
    /// N = Nth item
    /// -1 = last item
    const INDEX = 1;
    /// Return reverse index offset order.
    /// 0 = last item
    /// -1 = first item
    const REVERSE_INDEX = 2;
    /// Return value order.
    /// 0 = smallest value
    /// N = Nth smallest value
    /// -1 = largest value
    const RANK = 3;
    /// Return reverse value order.
    /// 0 = largest value
    /// N = Nth largest value
    /// -1 = smallest value
    const REVERSE_RANK = 4;
    /// Return the number of items selected.
    const COUNT = 5;
    /// Return the value for a single-item read, and a list of values for a range read.
    const VALUES = 7;
    /// Return true when the count is more than 0.
    const EXISTS = 13;
}

crate::flags::bit_flags! {
    /// Sort flags for [`sort`]. Combine with `|`.
    pub struct ListSortFlags(u8);
    /// Ascending order, duplicates kept.
    const DEFAULT = 0;
    /// Sort the list in descending order.
    const DESCENDING = 1;
    /// Drop duplicate values.
    const DROP_DUPLICATES = 2;
}

crate::flags::bit_flags! {
    /// Write flags for CDT list operations. Combine with `|`.
    pub struct ListWriteFlags(u8);
    /// Allow duplicate values and insertions at any index.
    const DEFAULT = 0;
    /// Add a value only when the list does not hold it. Reject duplicates.
    const ADD_UNIQUE = 1;
    /// Enforce the list boundaries on an insert. Do not allow an insert at an index outside the
    /// current list.
    const INSERT_BOUNDED = 2;
    /// Do not raise an error when a write flag denies a list item.
    const NO_FAIL = 4;
    /// When a write flag denies one list item, commit the other valid list items.
    const PARTIAL = 8;
}

/// Policy for list write operations: the order of a new list and the write flags.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ListPolicy {
    /// The order of the list when the operation creates it.
    pub attributes: ListOrderType,
    /// The write flags.
    pub flags: ListWriteFlags,
}

impl ListPolicy {
    /// Creates a policy. `order` applies when the operation creates the list.
    /// `write_flags` apply to each write of list items. Combine flags with `|`.
    pub const fn new(order: ListOrderType, write_flags: ListWriteFlags) -> Self {
        ListPolicy {
            attributes: order,
            flags: write_flags,
        }
    }
}

impl Default for ListPolicy {
    /// Returns the default policy for CDT list operations.
    fn default() -> Self {
        ListPolicy::new(ListOrderType::Unordered, ListWriteFlags::DEFAULT)
    }
}

pub(crate) const fn list_order_flag(order: ListOrderType, pad: bool) -> u8 {
    if matches!(order, ListOrderType::Ordered) {
        return 0xc0;
    }
    if pad {
        return 0x80;
    }
    0x40
}

/// Creates a list create operation with both `pad` and `persist_index`.
///
/// - **Top level** (the operation has no
///   [context](crate::operations::Operation::context)): the client sends
///   `persist_index`. `pad` has no use without a context.
/// - **Nested** (the operation has a context): the client sends `pad` and
///   drops `persist_index`. A persisted index applies to a top-level list
///   only. `pad` has no effect on an ordered list.
///
/// [`create`] and [`create_with_index`] call this function with one of the
/// two flags fixed.
#[must_use]
pub fn create_persistent(
    bin: impl Into<String>,
    list_order: ListOrderType,
    pad: bool,
    persist_index: bool,
) -> Operation {
    // Since the CTX is attached after construction, `pack_cdt_create_op`
    // picks the wire shape at pack time, matching Java:
    //   * empty ctx → `[SET_TYPE, attributes]` (top-level set-order form;
    //     `persist_index` is honored via bit 0x10, `pad` is irrelevant)
    //   * non-empty ctx → order flag OR'd into the last ctx element, with
    //     `[SET_TYPE, attributes]` as the op (the persist bit is stripped;
    //     persisted indexes only apply to top-level lists)
    let attributes = if persist_index {
        list_order as u8 | 0x10
    } else {
        list_order as u8
    };
    let cdt_op = CdtOperation {
        op: CdtListOpType::SetType as u8,
        encoder: Arc::new(pack_cdt_create_op),
        args: vec![
            CdtArgument::Byte(list_order_flag(list_order, pad)),
            CdtArgument::Byte(attributes),
        ],
    };
    Operation {
        op: OperationType::CdtWrite,
        ctx: DEFAULT_CTX,
        bin: OperationBin::Name(bin.into()),
        data: OperationData::CdtListOp(cdt_op),
    }
}

/// Creates a list create operation.
///
/// The server creates a list at the given context level. The context can
/// be beyond the list boundaries only when `pad` is true. The server then
/// inserts nil list entries up to the context position.
///
/// Same as [`create_persistent`] without a persisted index.
#[must_use]
pub fn create(bin: impl Into<String>, list_order: ListOrderType, pad: bool) -> Operation {
    create_persistent(bin, list_order, pad, false)
}

/// Creates a list create operation with a persisted index.
///
/// The server creates a list and keeps a separate index for it, which
/// makes lookups faster. With a context, the client does not send the
/// persisted index flag.
///
/// Same as [`create_persistent`] with `pad` false and `persist_index` true.
#[must_use]
pub fn create_with_index(bin: impl Into<String>, list_order: ListOrderType) -> Operation {
    create_persistent(bin, list_order, false, true)
}

/// Creates a set list order operation.
/// The server sets the list order. The server returns nil.
#[must_use]
pub fn set_order(bin: impl Into<String>, list_order: ListOrderType) -> Operation {
    let cdt_op = CdtOperation {
        op: CdtListOpType::SetType as u8,
        encoder: Arc::new(pack_cdt_op),
        args: vec![CdtArgument::Byte(list_order as u8)],
    };
    Operation {
        op: OperationType::CdtWrite,
        ctx: DEFAULT_CTX,
        bin: OperationBin::Name(bin.into()),
        data: OperationData::CdtListOp(cdt_op),
    }
}
/// Creates a set list order operation with a persisted index.
///
/// The server sets the list order and keeps a persisted index for the list.
/// The server returns nil.
#[must_use]
pub fn set_order_with_index(bin: impl Into<String>, list_order: ListOrderType) -> Operation {
    let cdt_op = CdtOperation {
        op: CdtListOpType::SetType as u8,
        encoder: Arc::new(pack_cdt_op),
        args: vec![CdtArgument::Byte(list_order as u8 | 0x10)],
    };
    Operation {
        op: OperationType::CdtWrite,
        ctx: DEFAULT_CTX,
        bin: OperationBin::Name(bin.into()),
        data: OperationData::CdtListOp(cdt_op),
    }
}

/// Creates a list append operation. The server appends `value` to the end of the list bin. The
/// server returns the list size.
#[must_use]
pub fn append(policy: &ListPolicy, bin: impl Into<String>, value: Value) -> Operation {
    let cdt_op = CdtOperation {
        op: CdtListOpType::Append as u8,
        encoder: Arc::new(pack_cdt_op),
        args: vec![
            CdtArgument::Value(value),
            CdtArgument::Byte(policy.attributes as u8),
            CdtArgument::Byte(policy.flags.bits()),
        ],
    };
    Operation {
        op: OperationType::CdtWrite,
        ctx: DEFAULT_CTX,
        bin: OperationBin::Name(bin.into()),
        data: OperationData::CdtListOp(cdt_op),
    }
}

/// Creates a list append items operation. The server appends each item of `values` to the end
/// of the list bin. The server returns the list size.
///
/// # Panics
/// Panics when `values` is empty.
#[must_use]
pub fn append_items(policy: &ListPolicy, bin: impl Into<String>, values: Vec<Value>) -> Operation {
    assert!(!values.is_empty());

    let cdt_op = CdtOperation {
        op: CdtListOpType::AppendItems as u8,
        encoder: Arc::new(pack_cdt_op),
        args: vec![
            CdtArgument::List(values),
            CdtArgument::Byte(policy.attributes as u8),
            CdtArgument::Byte(policy.flags.bits()),
        ],
    };
    Operation {
        op: OperationType::CdtWrite,
        ctx: DEFAULT_CTX,
        bin: OperationBin::Name(bin.into()),
        data: OperationData::CdtListOp(cdt_op),
    }
}

/// Creates a list insert operation. The server inserts `value` at the specified index of the
/// list bin. The server returns the list size.
#[must_use]
pub fn insert(policy: &ListPolicy, bin: impl Into<String>, index: i64, value: Value) -> Operation {
    let cdt_op = CdtOperation {
        op: CdtListOpType::Insert as u8,
        encoder: Arc::new(pack_cdt_op),
        args: vec![
            CdtArgument::Int(index),
            CdtArgument::Value(value),
            CdtArgument::Byte(policy.flags.bits()),
        ],
    };
    Operation {
        op: OperationType::CdtWrite,
        ctx: DEFAULT_CTX,
        bin: OperationBin::Name(bin.into()),
        data: OperationData::CdtListOp(cdt_op),
    }
}

/// Creates a list insert items operation. The server inserts each item of `values`, starting
/// at the specified index of the list bin. The server returns the list size.
///
/// # Panics
/// Panics when `values` is empty.
#[must_use]
pub fn insert_items(policy: &ListPolicy, bin: impl Into<String>, index: i64, values: Vec<Value>) -> Operation {
    assert!(!values.is_empty());

    let cdt_op = CdtOperation {
        op: CdtListOpType::InsertItems as u8,
        encoder: Arc::new(pack_cdt_op),
        args: vec![
            CdtArgument::Int(index),
            CdtArgument::List(values),
            CdtArgument::Byte(policy.flags.bits()),
        ],
    };
    Operation {
        op: OperationType::CdtWrite,
        ctx: DEFAULT_CTX,
        bin: OperationBin::Name(bin.into()),
        data: OperationData::CdtListOp(cdt_op),
    }
}

/// Creates a list pop operation. The server returns the item at the specified index and removes the
/// item from the list bin.
#[must_use]
pub fn pop(bin: impl Into<String>, index: i64) -> Operation {
    let cdt_op = CdtOperation {
        op: CdtListOpType::Pop as u8,
        encoder: Arc::new(pack_cdt_op),
        args: vec![CdtArgument::Int(index)],
    };
    Operation {
        op: OperationType::CdtWrite,
        ctx: DEFAULT_CTX,
        bin: OperationBin::Name(bin.into()),
        data: OperationData::CdtListOp(cdt_op),
    }
}

/// Creates a list pop range operation. The server returns `count` items starting at the specified
/// index and removes the items from the list bin.
#[must_use]
pub fn pop_range(bin: impl Into<String>, index: i64, count: i64) -> Operation {
    let cdt_op = CdtOperation {
        op: CdtListOpType::PopRange as u8,
        encoder: Arc::new(pack_cdt_op),
        args: vec![CdtArgument::Int(index), CdtArgument::Int(count)],
    };
    Operation {
        op: OperationType::CdtWrite,
        ctx: DEFAULT_CTX,
        bin: OperationBin::Name(bin.into()),
        data: OperationData::CdtListOp(cdt_op),
    }
}

/// Creates a list pop range operation. The server returns the items starting at the specified index
/// to the end of the list and removes those items from the list bin.
#[must_use]
pub fn pop_range_from(bin: impl Into<String>, index: i64) -> Operation {
    let cdt_op = CdtOperation {
        op: CdtListOpType::PopRange as u8,
        encoder: Arc::new(pack_cdt_op),
        args: vec![CdtArgument::Int(index)],
    };
    Operation {
        op: OperationType::CdtWrite,
        ctx: DEFAULT_CTX,
        bin: OperationBin::Name(bin.into()),
        data: OperationData::CdtListOp(cdt_op),
    }
}

/// Creates a list remove operation. The server removes the item at the specified index from the
/// list bin. The server returns the number of items removed.
#[must_use]
pub fn remove(bin: impl Into<String>, index: i64) -> Operation {
    let cdt_op = CdtOperation {
        op: CdtListOpType::Remove as u8,
        encoder: Arc::new(pack_cdt_op),
        args: vec![CdtArgument::Int(index)],
    };
    Operation {
        op: OperationType::CdtWrite,
        ctx: DEFAULT_CTX,
        bin: OperationBin::Name(bin.into()),
        data: OperationData::CdtListOp(cdt_op),
    }
}

/// Creates a list remove range operation. The server removes `count` items starting at the
/// specified index from the list bin. The server returns the number of items removed.
#[must_use]
pub fn remove_range(bin: impl Into<String>, index: i64, count: i64) -> Operation {
    let cdt_op = CdtOperation {
        op: CdtListOpType::RemoveRange as u8,
        encoder: Arc::new(pack_cdt_op),
        args: vec![CdtArgument::Int(index), CdtArgument::Int(count)],
    };
    Operation {
        op: OperationType::CdtWrite,
        ctx: DEFAULT_CTX,
        bin: OperationBin::Name(bin.into()),
        data: OperationData::CdtListOp(cdt_op),
    }
}

/// Creates a list remove range operation. The server removes the items starting at the specified
/// index to the end of the list. The server returns the number of items removed.
#[must_use]
pub fn remove_range_from(bin: impl Into<String>, index: i64) -> Operation {
    let cdt_op = CdtOperation {
        op: CdtListOpType::RemoveRange as u8,
        encoder: Arc::new(pack_cdt_op),
        args: vec![CdtArgument::Int(index)],
    };
    Operation {
        op: OperationType::CdtWrite,
        ctx: DEFAULT_CTX,
        bin: OperationBin::Name(bin.into()),
        data: OperationData::CdtListOp(cdt_op),
    }
}

/// Creates a list remove by value operation. The server removes all items that are equal to
/// `value`. The server returns the removed data that `return_type` selects.
#[must_use]
pub fn remove_by_value(
    bin: impl Into<String>,
    value: Value,
    return_type: ListReturnType,
) -> Operation {
    let cdt_op = CdtOperation {
        op: CdtListOpType::RemoveByValue as u8,
        encoder: Arc::new(pack_cdt_op),
        args: vec![
            CdtArgument::Int(return_type.bits()),
            CdtArgument::Value(value),
        ],
    };
    Operation {
        op: OperationType::CdtWrite,
        ctx: DEFAULT_CTX,
        bin: OperationBin::Name(bin.into()),
        data: OperationData::CdtListOp(cdt_op),
    }
}

/// Creates a list remove by value list operation. The server removes all items that are equal
/// to one of `values`. The server returns the removed data that `return_type` selects.
#[must_use]
pub fn remove_by_value_list(
    bin: impl Into<String>,
    values: Vec<Value>,
    return_type: ListReturnType,
) -> Operation {
    let cdt_op = CdtOperation {
        op: CdtListOpType::RemoveByValueList as u8,
        encoder: Arc::new(pack_cdt_op),
        args: vec![
            CdtArgument::Int(return_type.bits()),
            CdtArgument::List(values),
        ],
    };
    Operation {
        op: OperationType::CdtWrite,
        ctx: DEFAULT_CTX,
        bin: OperationBin::Name(bin.into()),
        data: OperationData::CdtListOp(cdt_op),
    }
}

/// Creates a list remove operation.
///
/// The server removes the list items in the given value range (`begin` inclusive, `end` exclusive).
/// If `begin` is nil, the range is everything less than `end`.
/// If `end` is nil, the range is everything greater than or equal to `begin`.
/// The server returns the removed data that `return_type` selects.
#[must_use]
pub fn remove_by_value_range(
    bin: impl Into<String>,
    return_type: ListReturnType,
    begin: Value,
    end: Value,
) -> Operation {
    let mut args = vec![
        CdtArgument::Int(return_type.bits()),
        CdtArgument::Value(begin),
    ];

    if !end.is_nil() {
        args.push(CdtArgument::Value(end));
    }

    let cdt_op = CdtOperation {
        op: CdtListOpType::RemoveByValueInterval as u8,
        encoder: Arc::new(pack_cdt_op),
        args,
    };
    Operation {
        op: OperationType::CdtWrite,
        ctx: DEFAULT_CTX,
        bin: OperationBin::Name(bin.into()),
        data: OperationData::CdtListOp(cdt_op),
    }
}

/// Creates a list remove by value relative to rank range operation.
///
/// The server removes the list items nearest to `value` and greater, by relative rank. The server
/// returns the removed data that `return_type` selects.
///
/// Examples for ordered list \[0, 4, 5, 9, 11, 15\]:
/// ```text
/// (value,rank) = [removed items]
/// (5,0) = [5,9,11,15]
/// (5,1) = [9,11,15]
/// (5,-1) = [4,5,9,11,15]
/// (3,0) = [4,5,9,11,15]
/// (3,3) = [11,15]
/// (3,-3) = [0,4,5,9,11,15]
/// ```
#[must_use]
pub fn remove_by_value_relative_rank_range(
    bin: impl Into<String>,
    return_type: ListReturnType,
    value: Value,
    rank: i64,
) -> Operation {
    let cdt_op = CdtOperation {
        op: CdtListOpType::RemoveByValueRelRankRange as u8,
        encoder: Arc::new(pack_cdt_op),
        args: vec![
            CdtArgument::Int(return_type.bits()),
            CdtArgument::Value(value),
            CdtArgument::Int(rank),
        ],
    };
    Operation {
        op: OperationType::CdtWrite,
        ctx: DEFAULT_CTX,
        bin: OperationBin::Name(bin.into()),
        data: OperationData::CdtListOp(cdt_op),
    }
}

/// Creates a list remove by value relative to rank range operation.
///
/// The server removes the list items nearest to `value` and greater, by relative rank, up to
/// `count` items. The server returns the removed data that `return_type` selects.
///
/// Examples for ordered list \[0, 4, 5, 9, 11, 15\]:
/// ```text
/// (value,rank,count) = [removed items]
/// (5,0,2) = [5,9]
/// (5,1,1) = [9]
/// (5,-1,2) = [4,5]
/// (3,0,1) = [4]
/// (3,3,7) = [11,15]
/// (3,-3,2) = []
/// ```
#[must_use]
pub fn remove_by_value_relative_rank_range_count(
    bin: impl Into<String>,
    return_type: ListReturnType,
    value: Value,
    rank: i64,
    count: i64,
) -> Operation {
    let cdt_op = CdtOperation {
        op: CdtListOpType::RemoveByValueRelRankRange as u8,
        encoder: Arc::new(pack_cdt_op),
        args: vec![
            CdtArgument::Int(return_type.bits()),
            CdtArgument::Value(value),
            CdtArgument::Int(rank),
            CdtArgument::Int(count),
        ],
    };
    Operation {
        op: OperationType::CdtWrite,
        ctx: DEFAULT_CTX,
        bin: OperationBin::Name(bin.into()),
        data: OperationData::CdtListOp(cdt_op),
    }
}

/// Creates a list remove operation. The server removes the list item at the given index and returns
/// the removed data that `return_type` selects.
#[must_use]
pub fn remove_by_index(
    bin: impl Into<String>,
    index: i64,
    return_type: ListReturnType,
) -> Operation {
    let cdt_op = CdtOperation {
        op: CdtListOpType::RemoveByIndex as u8,
        encoder: Arc::new(pack_cdt_op),
        args: vec![
            CdtArgument::Int(return_type.bits()),
            CdtArgument::Int(index),
        ],
    };
    Operation {
        op: OperationType::CdtWrite,
        ctx: DEFAULT_CTX,
        bin: OperationBin::Name(bin.into()),
        data: OperationData::CdtListOp(cdt_op),
    }
}

/// Creates a list remove operation. The server removes the list items from the given index to the
/// end of the list and returns the removed data that `return_type` selects.
#[must_use]
pub fn remove_by_index_range(
    bin: impl Into<String>,
    index: i64,
    return_type: ListReturnType,
) -> Operation {
    let cdt_op = CdtOperation {
        op: CdtListOpType::RemoveByIndexRange as u8,
        encoder: Arc::new(pack_cdt_op),
        args: vec![
            CdtArgument::Int(return_type.bits()),
            CdtArgument::Int(index),
        ],
    };
    Operation {
        op: OperationType::CdtWrite,
        ctx: DEFAULT_CTX,
        bin: OperationBin::Name(bin.into()),
        data: OperationData::CdtListOp(cdt_op),
    }
}

/// Creates a list remove operation. The server removes `count` list items starting at the given
/// index and returns the removed data that `return_type` selects.
#[must_use]
pub fn remove_by_index_range_count(
    bin: impl Into<String>,
    index: i64,
    count: i64,
    return_type: ListReturnType,
) -> Operation {
    let cdt_op = CdtOperation {
        op: CdtListOpType::RemoveByIndexRange as u8,
        encoder: Arc::new(pack_cdt_op),
        args: vec![
            CdtArgument::Int(return_type.bits()),
            CdtArgument::Int(index),
            CdtArgument::Int(count),
        ],
    };
    Operation {
        op: OperationType::CdtWrite,
        ctx: DEFAULT_CTX,
        bin: OperationBin::Name(bin.into()),
        data: OperationData::CdtListOp(cdt_op),
    }
}

/// Creates a list remove operation. The server removes the list item at the given rank and returns
/// the removed data that `return_type` selects.
#[must_use]
pub fn remove_by_rank(
    bin: impl Into<String>,
    rank: i64,
    return_type: ListReturnType,
) -> Operation {
    let cdt_op = CdtOperation {
        op: CdtListOpType::RemoveByRank as u8,
        encoder: Arc::new(pack_cdt_op),
        args: vec![
            CdtArgument::Int(return_type.bits()),
            CdtArgument::Int(rank),
        ],
    };
    Operation {
        op: OperationType::CdtWrite,
        ctx: DEFAULT_CTX,
        bin: OperationBin::Name(bin.into()),
        data: OperationData::CdtListOp(cdt_op),
    }
}

/// Creates a list remove operation. The server removes the list items from the given rank to the
/// last ranked item and returns the removed data that `return_type` selects.
#[must_use]
pub fn remove_by_rank_range(
    bin: impl Into<String>,
    rank: i64,
    return_type: ListReturnType,
) -> Operation {
    let cdt_op = CdtOperation {
        op: CdtListOpType::RemoveByRankRange as u8,
        encoder: Arc::new(pack_cdt_op),
        args: vec![
            CdtArgument::Int(return_type.bits()),
            CdtArgument::Int(rank),
        ],
    };
    Operation {
        op: OperationType::CdtWrite,
        ctx: DEFAULT_CTX,
        bin: OperationBin::Name(bin.into()),
        data: OperationData::CdtListOp(cdt_op),
    }
}

/// Creates a list remove operation. The server removes `count` list items starting at the given
/// rank and returns the removed data that `return_type` selects.
#[must_use]
pub fn remove_by_rank_range_count(
    bin: impl Into<String>,
    rank: i64,
    count: i64,
    return_type: ListReturnType,
) -> Operation {
    let cdt_op = CdtOperation {
        op: CdtListOpType::RemoveByRankRange as u8,
        encoder: Arc::new(pack_cdt_op),
        args: vec![
            CdtArgument::Int(return_type.bits()),
            CdtArgument::Int(rank),
            CdtArgument::Int(count),
        ],
    };
    Operation {
        op: OperationType::CdtWrite,
        ctx: DEFAULT_CTX,
        bin: OperationBin::Name(bin.into()),
        data: OperationData::CdtListOp(cdt_op),
    }
}

/// Creates a list set operation. The server sets the item value at the specified index in the list
/// bin. The server does not return a result by default.
///
/// # Panics
/// Panics when `value` is nil.
#[must_use]
pub fn set(bin: impl Into<String>, index: i64, value: Value) -> Operation {
    assert!(!value.is_nil());

    let cdt_op = CdtOperation {
        op: CdtListOpType::Set as u8,
        encoder: Arc::new(pack_cdt_op),
        args: vec![CdtArgument::Int(index), CdtArgument::Value(value)],
    };
    Operation {
        op: OperationType::CdtWrite,
        ctx: DEFAULT_CTX,
        bin: OperationBin::Name(bin.into()),
        data: OperationData::CdtListOp(cdt_op),
    }
}

/// Creates a list set operation with policy. The server sets the item value at the specified index
/// in the list bin, with the write flags of `policy`. The server does not return a result by
/// default.
///
/// # Panics
/// Panics when `value` is nil.
#[must_use]
pub fn set_with_policy(policy: &ListPolicy, bin: impl Into<String>, index: i64, value: Value) -> Operation {
    assert!(!value.is_nil());

    let cdt_op = CdtOperation {
        op: CdtListOpType::Set as u8,
        encoder: Arc::new(pack_cdt_op),
        args: vec![
            CdtArgument::Int(index),
            CdtArgument::Value(value),
            CdtArgument::Byte(policy.flags.bits()),
        ],
    };
    Operation {
        op: OperationType::CdtWrite,
        ctx: DEFAULT_CTX,
        bin: OperationBin::Name(bin.into()),
        data: OperationData::CdtListOp(cdt_op),
    }
}

/// Creates a list trim operation.
///
/// The server removes the items of the list bin that are outside the range that `index` and
/// `count` give. If the range is out of bounds, the server removes all items.
/// The server returns the list size after the trim.
#[must_use]
pub fn trim(bin: impl Into<String>, index: i64, count: i64) -> Operation {
    let cdt_op = CdtOperation {
        op: CdtListOpType::Trim as u8,
        encoder: Arc::new(pack_cdt_op),
        args: vec![CdtArgument::Int(index), CdtArgument::Int(count)],
    };
    Operation {
        op: OperationType::CdtWrite,
        ctx: DEFAULT_CTX,
        bin: OperationBin::Name(bin.into()),
        data: OperationData::CdtListOp(cdt_op),
    }
}

/// Creates a list clear operation. The server removes all items in the list bin. The server does
/// not return a result by default.
#[must_use]
pub fn clear(bin: impl Into<String>) -> Operation {
    let cdt_op = CdtOperation {
        op: CdtListOpType::Clear as u8,
        encoder: Arc::new(pack_cdt_op),
        args: vec![],
    };
    Operation {
        op: OperationType::CdtWrite,
        ctx: DEFAULT_CTX,
        bin: OperationBin::Name(bin.into()),
        data: OperationData::CdtListOp(cdt_op),
    }
}

/// Creates a list increment operation. The server increments the item value at the specified index
/// by the given amount and returns the final result.
#[must_use]
pub fn increment(policy: &ListPolicy, bin: impl Into<String>, index: i64, value: i64) -> Operation {
    let cdt_op = CdtOperation {
        op: CdtListOpType::Increment as u8,
        encoder: Arc::new(pack_cdt_op),
        args: vec![
            CdtArgument::Int(index),
            CdtArgument::Int(value),
            CdtArgument::Byte(policy.flags.bits()),
        ],
    };
    Operation {
        op: OperationType::CdtWrite,
        ctx: DEFAULT_CTX,
        bin: OperationBin::Name(bin.into()),
        data: OperationData::CdtListOp(cdt_op),
    }
}

/// Creates a list increment by one operation. The server increments the item value at the specified
/// index by 1 and returns the final result.
#[must_use]
pub fn increment_by_one(bin: impl Into<String>, index: i64) -> Operation {
    let cdt_op = CdtOperation {
        op: CdtListOpType::Increment as u8,
        encoder: Arc::new(pack_cdt_op),
        args: vec![CdtArgument::Int(index)],
    };
    Operation {
        op: OperationType::CdtWrite,
        ctx: DEFAULT_CTX,
        bin: OperationBin::Name(bin.into()),
        data: OperationData::CdtListOp(cdt_op),
    }
}

/// Creates a list increment by one operation with policy. The server increments the item value at
/// the specified index by 1 and returns the final result.
#[must_use]
pub fn increment_by_one_with_policy(policy: &ListPolicy, bin: impl Into<String>, index: i64) -> Operation {
    let cdt_op = CdtOperation {
        op: CdtListOpType::Increment as u8,
        encoder: Arc::new(pack_cdt_op),
        args: vec![
            CdtArgument::Int(index),
            CdtArgument::Int(1),
            CdtArgument::Byte(policy.attributes as u8),
            CdtArgument::Byte(policy.flags.bits()),
        ],
    };
    Operation {
        op: OperationType::CdtWrite,
        ctx: DEFAULT_CTX,
        bin: OperationBin::Name(bin.into()),
        data: OperationData::CdtListOp(cdt_op),
    }
}

/// Creates a list size operation. The server returns the size of the list.
#[must_use]
pub fn size(bin: impl Into<String>) -> Operation {
    let cdt_op = CdtOperation {
        op: CdtListOpType::Size as u8,
        encoder: Arc::new(pack_cdt_op),
        args: vec![],
    };
    Operation {
        op: OperationType::CdtRead,
        ctx: DEFAULT_CTX,
        bin: OperationBin::Name(bin.into()),
        data: OperationData::CdtListOp(cdt_op),
    }
}

/// Creates a list get operation. The server returns the item at the specified index in the list
/// bin.
#[must_use]
pub fn get(bin: impl Into<String>, index: i64) -> Operation {
    let cdt_op = CdtOperation {
        op: CdtListOpType::Get as u8,
        encoder: Arc::new(pack_cdt_op),
        args: vec![CdtArgument::Int(index)],
    };
    Operation {
        op: OperationType::CdtRead,
        ctx: DEFAULT_CTX,
        bin: OperationBin::Name(bin.into()),
        data: OperationData::CdtListOp(cdt_op),
    }
}

/// Creates a list get range operation. The server returns `count` items starting at the specified
/// index in the list bin.
#[must_use]
pub fn get_range(bin: impl Into<String>, index: i64, count: i64) -> Operation {
    let cdt_op = CdtOperation {
        op: CdtListOpType::GetRange as u8,
        encoder: Arc::new(pack_cdt_op),
        args: vec![CdtArgument::Int(index), CdtArgument::Int(count)],
    };
    Operation {
        op: OperationType::CdtRead,
        ctx: DEFAULT_CTX,
        bin: OperationBin::Name(bin.into()),
        data: OperationData::CdtListOp(cdt_op),
    }
}

/// Creates a list get range operation. The server returns items starting at the index to the end of
/// the list.
#[must_use]
pub fn get_range_from(bin: impl Into<String>, index: i64) -> Operation {
    let cdt_op = CdtOperation {
        op: CdtListOpType::GetRange as u8,
        encoder: Arc::new(pack_cdt_op),
        args: vec![CdtArgument::Int(index)],
    };
    Operation {
        op: OperationType::CdtRead,
        ctx: DEFAULT_CTX,
        bin: OperationBin::Name(bin.into()),
        data: OperationData::CdtListOp(cdt_op),
    }
}

/// Creates a list join operation.
///
/// The server concatenates the string items of the list bin and returns the result.
/// The list must hold only strings. Anything else is a `PARAMETER_ERROR`.
///
/// This is the inverse of [`operations::string::split`](crate::operations::string::split)
/// with no separator. Needs Aerospike server 8.2.0 or later.
#[must_use]
pub fn join(bin: impl Into<String>) -> Operation {
    let cdt_op = CdtOperation {
        op: CdtListOpType::StringJoin as u8,
        encoder: Arc::new(pack_cdt_op),
        args: vec![],
    };
    Operation {
        op: OperationType::CdtRead,
        ctx: DEFAULT_CTX,
        bin: OperationBin::Name(bin.into()),
        data: OperationData::CdtListOp(cdt_op),
    }
}

/// Creates a list join operation with a separator between consecutive items.
///
/// The server concatenates the string items of the list bin, inserting `separator`
/// between them, and returns the result. The list must hold only strings.
/// Anything else is a `PARAMETER_ERROR`. An empty list joins to an empty
/// string.
///
/// This is the inverse of
/// [`operations::string::split_by_separator`](crate::operations::string::split_by_separator).
/// Needs Aerospike server 8.2.0 or later.
#[must_use]
pub fn join_by_separator(bin: impl Into<String>, separator: impl Into<String>) -> Operation {
    let cdt_op = CdtOperation {
        op: CdtListOpType::StringJoin as u8,
        encoder: Arc::new(pack_cdt_op),
        args: vec![CdtArgument::Value(Value::String(separator.into()))],
    };
    Operation {
        op: OperationType::CdtRead,
        ctx: DEFAULT_CTX,
        bin: OperationBin::Name(bin.into()),
        data: OperationData::CdtListOp(cdt_op),
    }
}

/// Creates a list get by value operation. The server selects the list items with the given value
/// and returns the data that `return_type` selects.
#[must_use]
pub fn get_by_value(
    bin: impl Into<String>,
    value: Value,
    return_type: ListReturnType,
) -> Operation {
    let cdt_op = CdtOperation {
        op: CdtListOpType::GetByValue as u8,
        encoder: Arc::new(pack_cdt_op),
        args: vec![
            CdtArgument::Int(return_type.bits()),
            CdtArgument::Value(value),
        ],
    };

    Operation {
        op: OperationType::CdtRead,
        ctx: DEFAULT_CTX,
        bin: OperationBin::Name(bin.into()),
        data: OperationData::CdtListOp(cdt_op),
    }
}

/// Creates a list get by value list operation. The server selects the list items with one of the
/// given values and returns the data that `return_type` selects.
#[must_use]
pub fn get_by_value_list(
    bin: impl Into<String>,
    values: Vec<Value>,
    return_type: ListReturnType,
) -> Operation {
    let cdt_op = CdtOperation {
        op: CdtListOpType::GetByValueList as u8,
        encoder: Arc::new(pack_cdt_op),
        args: vec![
            CdtArgument::Int(return_type.bits()),
            CdtArgument::List(values),
        ],
    };
    Operation {
        op: OperationType::CdtRead,
        ctx: DEFAULT_CTX,
        bin: OperationBin::Name(bin.into()),
        data: OperationData::CdtListOp(cdt_op),
    }
}

/// Creates a list get by value range operation.
///
/// The server selects the list items in the given value range (`begin` inclusive, `end` exclusive).
/// If `begin` is nil, the range is everything less than `end`.
/// If `end` is nil, the range is everything greater than or equal to `begin`.
/// The server returns the data that `return_type` selects.
#[must_use]
pub fn get_by_value_range(
    bin: impl Into<String>,
    begin: Value,
    end: Value,
    return_type: ListReturnType,
) -> Operation {
    let mut args = vec![
        CdtArgument::Int(return_type.bits()),
        CdtArgument::Value(begin),
    ];

    if !end.is_nil() {
        args.push(CdtArgument::Value(end));
    }

    let cdt_op = CdtOperation {
        op: CdtListOpType::GetByValueInterval as u8,
        encoder: Arc::new(pack_cdt_op),
        args,
    };
    Operation {
        op: OperationType::CdtRead,
        ctx: DEFAULT_CTX,
        bin: OperationBin::Name(bin.into()),
        data: OperationData::CdtListOp(cdt_op),
    }
}

/// Creates a list get by index operation. The server selects the list item at the given index and
/// returns the data that `return_type` selects.
#[must_use]
pub fn get_by_index(
    bin: impl Into<String>,
    index: i64,
    return_type: ListReturnType,
) -> Operation {
    let cdt_op = CdtOperation {
        op: CdtListOpType::GetByIndex as u8,
        encoder: Arc::new(pack_cdt_op),
        args: vec![
            CdtArgument::Int(return_type.bits()),
            CdtArgument::Int(index),
        ],
    };

    Operation {
        op: OperationType::CdtRead,
        ctx: DEFAULT_CTX,
        bin: OperationBin::Name(bin.into()),
        data: OperationData::CdtListOp(cdt_op),
    }
}

/// Creates a list get by index range operation. The server selects the list items from the given
/// index to the end of the list and returns the data that `return_type` selects.
#[must_use]
pub fn get_by_index_range(
    bin: impl Into<String>,
    index: i64,
    return_type: ListReturnType,
) -> Operation {
    let cdt_op = CdtOperation {
        op: CdtListOpType::GetByIndexRange as u8,
        encoder: Arc::new(pack_cdt_op),
        args: vec![
            CdtArgument::Int(return_type.bits()),
            CdtArgument::Int(index),
        ],
    };

    Operation {
        op: OperationType::CdtRead,
        ctx: DEFAULT_CTX,
        bin: OperationBin::Name(bin.into()),
        data: OperationData::CdtListOp(cdt_op),
    }
}

/// Creates a list get by index range operation. The server selects `count` list items starting at
/// the given index and returns the data that `return_type` selects.
#[must_use]
pub fn get_by_index_range_count(
    bin: impl Into<String>,
    index: i64,
    count: i64,
    return_type: ListReturnType,
) -> Operation {
    let cdt_op = CdtOperation {
        op: CdtListOpType::GetByIndexRange as u8,
        encoder: Arc::new(pack_cdt_op),
        args: vec![
            CdtArgument::Int(return_type.bits()),
            CdtArgument::Int(index),
            CdtArgument::Int(count),
        ],
    };

    Operation {
        op: OperationType::CdtRead,
        ctx: DEFAULT_CTX,
        bin: OperationBin::Name(bin.into()),
        data: OperationData::CdtListOp(cdt_op),
    }
}

/// Creates a list get by rank operation. The server selects the list item at the given rank and
/// returns the data that `return_type` selects.
#[must_use]
pub fn get_by_rank(
    bin: impl Into<String>,
    rank: i64,
    return_type: ListReturnType,
) -> Operation {
    let cdt_op = CdtOperation {
        op: CdtListOpType::GetByRank as u8,
        encoder: Arc::new(pack_cdt_op),
        args: vec![
            CdtArgument::Int(return_type.bits()),
            CdtArgument::Int(rank),
        ],
    };
    Operation {
        op: OperationType::CdtRead,
        ctx: DEFAULT_CTX,
        bin: OperationBin::Name(bin.into()),
        data: OperationData::CdtListOp(cdt_op),
    }
}

/// Creates a list get by rank range operation. The server selects the list items from the given
/// rank to the last ranked item and returns the data that `return_type` selects.
#[must_use]
pub fn get_by_rank_range(
    bin: impl Into<String>,
    rank: i64,
    return_type: ListReturnType,
) -> Operation {
    let cdt_op = CdtOperation {
        op: CdtListOpType::GetByRankRange as u8,
        encoder: Arc::new(pack_cdt_op),
        args: vec![
            CdtArgument::Int(return_type.bits()),
            CdtArgument::Int(rank),
        ],
    };
    Operation {
        op: OperationType::CdtRead,
        ctx: DEFAULT_CTX,
        bin: OperationBin::Name(bin.into()),
        data: OperationData::CdtListOp(cdt_op),
    }
}

/// Creates a list get by rank range operation. The server selects `count` list items starting at
/// the given rank and returns the data that `return_type` selects.
#[must_use]
pub fn get_by_rank_range_count(
    bin: impl Into<String>,
    rank: i64,
    count: i64,
    return_type: ListReturnType,
) -> Operation {
    let cdt_op = CdtOperation {
        op: CdtListOpType::GetByRankRange as u8,
        encoder: Arc::new(pack_cdt_op),
        args: vec![
            CdtArgument::Int(return_type.bits()),
            CdtArgument::Int(rank),
            CdtArgument::Int(count),
        ],
    };
    Operation {
        op: OperationType::CdtRead,
        ctx: DEFAULT_CTX,
        bin: OperationBin::Name(bin.into()),
        data: OperationData::CdtListOp(cdt_op),
    }
}

/// Creates a list get by value relative to rank range operation.
///
/// The server selects the list items nearest to `value` and greater, by relative rank. The server
/// returns the data that `return_type` selects.
///
/// Examples for ordered list \[0, 4, 5, 9, 11, 15\]:
/// ```text
/// (value,rank) = [selected items]
/// (5,0) = [5,9,11,15]
/// (5,1) = [9,11,15]
/// (5,-1) = [4,5,9,11,15]
/// (3,0) = [4,5,9,11,15]
/// (3,3) = [11,15]
/// (3,-3) = [0,4,5,9,11,15]
/// ```
#[must_use]
pub fn get_by_value_relative_rank_range(
    bin: impl Into<String>,
    value: Value,
    rank: i64,
    return_type: ListReturnType,
) -> Operation {
    let cdt_op = CdtOperation {
        op: CdtListOpType::GetByValueRelRankRange as u8,
        encoder: Arc::new(pack_cdt_op),
        args: vec![
            CdtArgument::Int(return_type.bits()),
            CdtArgument::Value(value),
            CdtArgument::Int(rank),
        ],
    };
    Operation {
        op: OperationType::CdtRead,
        ctx: DEFAULT_CTX,
        bin: OperationBin::Name(bin.into()),
        data: OperationData::CdtListOp(cdt_op),
    }
}

/// Creates a list get by value relative to rank range operation.
///
/// The server selects the list items nearest to `value` and greater, by relative rank, up to
/// `count` items. The server returns the data that `return_type` selects.
///
/// Examples for ordered list \[0, 4, 5, 9, 11, 15\]:
/// ```text
/// (value,rank,count) = [selected items]
/// (5,0,2) = [5,9]
/// (5,1,1) = [9]
/// (5,-1,2) = [4,5]
/// (3,0,1) = [4]
/// (3,3,7) = [11,15]
/// (3,-3,2) = []
/// ```
#[must_use]
pub fn get_by_value_relative_rank_range_count(
    bin: impl Into<String>,
    value: Value,
    rank: i64,
    count: i64,
    return_type: ListReturnType,
) -> Operation {
    let cdt_op = CdtOperation {
        op: CdtListOpType::GetByValueRelRankRange as u8,
        encoder: Arc::new(pack_cdt_op),
        args: vec![
            CdtArgument::Int(return_type.bits()),
            CdtArgument::Value(value),
            CdtArgument::Int(rank),
            CdtArgument::Int(count),
        ],
    };
    Operation {
        op: OperationType::CdtRead,
        ctx: DEFAULT_CTX,
        bin: OperationBin::Name(bin.into()),
        data: OperationData::CdtListOp(cdt_op),
    }
}

/// Creates a list sort operation.
/// The server sorts the list as `sort_flags` set.
/// The server does not return a result by default.
#[must_use]
pub fn sort(bin: impl Into<String>, sort_flags: ListSortFlags) -> Operation {
    let cdt_op = CdtOperation {
        op: CdtListOpType::Sort as u8,
        encoder: Arc::new(pack_cdt_op),
        args: vec![CdtArgument::Byte(sort_flags.bits())],
    };
    Operation {
        op: OperationType::CdtWrite,
        ctx: DEFAULT_CTX,
        bin: OperationBin::Name(bin.into()),
        data: OperationData::CdtListOp(cdt_op),
    }
}
