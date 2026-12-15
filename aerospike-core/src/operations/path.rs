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

//! CDT path expression operations.
//! They need Aerospike server 8.1.1 or later.

use crate::expressions::Expression;
use crate::operations::cdt_context::{CdtContext, DEFAULT_CTX};
use crate::operations::{Operation, OperationBin, OperationData, OperationType};

crate::flags::bit_flags! {
    /// Flags for [`select_by_path`]. Combine with `|`.
    pub struct SelectFlag(i64);
    /// Return a tree from the root to the bottom that holds only the nodes that match.
    const MATCHING_TREE = 0;
    /// Return the values of the selected nodes.
    const VALUE = 1;
    /// Same as `VALUE`. Use it to show that the result holds list elements.
    const LIST_VALUE = 1;
    /// Same as `VALUE`. Use it to show that the result holds map values.
    const MAP_VALUE = 1;
    /// Return only the map keys of the selected nodes.
    const MAP_KEY = 2;
    /// Return the map key-value pairs of the selected nodes.
    const MAP_KEY_VALUE = 3;
    /// Ignore a type mismatch. Without this flag, a type mismatch fails the operation.
    const NO_FAIL = 0x10;
}

crate::flags::bit_flags! {
    /// Flags for [`modify_by_path`]. Combine with `|`.
    pub struct ModifyFlag(i64);
    /// Default. A type mismatch fails the operation.
    const DEFAULT = 0;
    /// Ignore a type mismatch.
    const NO_FAIL = 0x10;
}

/// Creates a CDT read operation that selects by a CDT path expression context.
/// Needs Aerospike server 8.1.1 or later.
///
/// `ctx` takes any value that converts to `&[CdtContext]`: a
/// `&Vec<CdtContext>`, a slice, or a
/// [`Path`](crate::operations::cdt_context::Path):
///
/// ```rust
/// use aerospike::operations::cdt_context::Path;
/// use aerospike::operations::path::{select_by_path, SelectFlag};
///
/// let path = Path::new().map_key("book").all_children().map_key("price");
/// let op = select_by_path("myBin", SelectFlag::VALUE, &path);
/// ```
#[must_use]
pub fn select_by_path(bin: impl Into<String>, flag: SelectFlag, ctx: &[CdtContext]) -> Operation {
    Operation {
        op: OperationType::CdtRead,
        ctx: DEFAULT_CTX,
        bin: OperationBin::Name(bin.into()),
        data: OperationData::CdtSelectByPath(ctx.to_vec(), flag),
    }
}

/// Creates a CDT write operation that modifies by a CDT path expression context.
/// Needs Aerospike server 8.1.1 or later.
///
/// Like [`select_by_path`], `ctx` takes any value that converts to
/// `&[CdtContext]`.
///
/// `exp` usually computes the new value of each leaf that the path selects.
/// With [`exp_remove_result`](crate::expressions::exp_remove_result) as `exp`,
/// the operation removes each of those leaves instead. The [`remove`] wrapper
/// does the same:
/// ```rust
/// use aerospike::expressions::exp_remove_result;
/// use aerospike::operations::cdt_context::Path;
/// use aerospike::operations::path::{modify_by_path, remove, ModifyFlag};
///
/// let path = Path::new().map_key("book").all_children().map_key("price");
///
/// // Remove every matching "price" entry...
/// let op = modify_by_path("myBin", ModifyFlag::DEFAULT, exp_remove_result(), &path);
/// // ...equivalently, via the ready-made wrapper:
/// let op = remove("myBin", &path);
/// ```
#[must_use]
pub fn modify_by_path(
    bin: impl Into<String>,
    flag: ModifyFlag,
    exp: Expression,
    ctx: &[CdtContext],
) -> Operation {
    Operation {
        op: OperationType::CdtWrite,
        ctx: DEFAULT_CTX,
        bin: OperationBin::Name(bin.into()),
        data: OperationData::CdtModifyByPath(ctx.to_vec(), flag, exp),
    }
}

// ===== Convenience builders on top of `select_by_path` / `modify_by_path`
//
// These don't exist in the Java client. They package the most common
// flag combinations so callers don't have to memorize the bitmask
// constants for each shape of query. All wrappers inherit the same
// server-version requirement as their underlying operation
// (Aerospike Server >= 8.1.1).

/// Selects the values of the nodes that the path selects (`SelectFlag::VALUE`).
/// Same as `select_by_path(bin, SelectFlag::VALUE, ctx)`.
/// Needs Aerospike server 8.1.1 or later.
#[must_use]
pub fn select_values(bin: impl Into<String>, ctx: &[CdtContext]) -> Operation {
    select_by_path(bin, SelectFlag::VALUE, ctx)
}

/// Selects the map keys of the nodes that the path selects (`SelectFlag::MAP_KEY`).
/// Needs Aerospike server 8.1.1 or later.
#[must_use]
pub fn select_map_keys(bin: impl Into<String>, ctx: &[CdtContext]) -> Operation {
    select_by_path(bin, SelectFlag::MAP_KEY, ctx)
}

/// Selects the map key-value pairs of the nodes that the path selects
/// (`SelectFlag::MAP_KEY_VALUE`).
/// Needs Aerospike server 8.1.1 or later.
#[must_use]
pub fn select_map_entries(bin: impl Into<String>, ctx: &[CdtContext]) -> Operation {
    select_by_path(bin, SelectFlag::MAP_KEY_VALUE, ctx)
}

/// Selects a tree of the original shape that holds only the nodes that match
/// (`SelectFlag::MATCHING_TREE`).
/// Needs Aerospike server 8.1.1 or later.
#[must_use]
pub fn select_matching_tree(bin: impl Into<String>, ctx: &[CdtContext]) -> Operation {
    select_by_path(bin, SelectFlag::MATCHING_TREE, ctx)
}

/// Modifies with the default flags (`ModifyFlag::DEFAULT`): a type mismatch
/// fails the operation.
///
/// Same as `modify_by_path(bin, ModifyFlag::DEFAULT, exp, ctx)`.
/// Needs Aerospike server 8.1.1 or later.
#[must_use]
pub fn modify(bin: impl Into<String>, exp: Expression, ctx: &[CdtContext]) -> Operation {
    modify_by_path(bin, ModifyFlag::DEFAULT, exp, ctx)
}

/// Modifies with `ModifyFlag::NO_FAIL`: the server skips a leaf with a type
/// mismatch and does not fail the operation.
/// Needs Aerospike server 8.1.1 or later.
#[must_use]
pub fn modify_no_fail(bin: impl Into<String>, exp: Expression, ctx: &[CdtContext]) -> Operation {
    modify_by_path(bin, ModifyFlag::NO_FAIL, exp, ctx)
}

/// Removes the leaves that the path selects.
///
/// Same as `modify_by_path(bin, ModifyFlag::DEFAULT, exp_remove_result(), ctx)`.
/// Needs Aerospike server 8.1.1 or later.
#[must_use]
pub fn remove(bin: impl Into<String>, ctx: &[CdtContext]) -> Operation {
    modify_by_path(
        bin,
        ModifyFlag::DEFAULT,
        crate::expressions::exp_remove_result(),
        ctx,
    )
}
