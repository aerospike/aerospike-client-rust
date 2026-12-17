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

//! Operations on a whole record, and on string and number bins, for the client's `operate()`
//! method.

use crate::operations::cdt_context::DEFAULT_CTX;
use crate::operations::{Operation, OperationBin, OperationData, OperationType};
use crate::Bin;

/// Creates an operation that reads all bins of the record.
#[must_use]
pub const fn get() -> Operation {
    Operation {
        op: OperationType::Read,
        ctx: DEFAULT_CTX,
        bin: OperationBin::All,
        data: OperationData::None,
    }
}

/// Creates an operation that reads the record header only: no bins.
#[must_use]
pub const fn get_header() -> Operation {
    Operation {
        op: OperationType::Read,
        ctx: DEFAULT_CTX,
        bin: OperationBin::None,
        data: OperationData::None,
    }
}

/// Creates an operation that reads one bin.
#[must_use]
pub fn get_bin(bin_name: impl Into<String>) -> Operation {
    Operation {
        op: OperationType::Read,
        ctx: DEFAULT_CTX,
        bin: OperationBin::Name(bin_name.into()),
        data: OperationData::None,
    }
}

/// Creates an operation that writes the bin.
#[must_use]
pub fn put(bin: &Bin) -> Operation {
    Operation {
        op: OperationType::Write,
        ctx: DEFAULT_CTX,
        bin: OperationBin::Name(bin.name.clone()),
        data: OperationData::Value(bin.value.clone()),
    }
}

/// Creates an operation that appends the value to the string in the bin.
#[must_use]
pub fn append(bin: &Bin) -> Operation {
    Operation {
        op: OperationType::Append,
        ctx: DEFAULT_CTX,
        bin: OperationBin::Name(bin.name.clone()),
        data: OperationData::Value(bin.value.clone()),
    }
}

/// Creates an operation that prepends the value to the string in the bin.
#[must_use]
pub fn prepend(bin: &Bin) -> Operation {
    Operation {
        op: OperationType::Prepend,
        ctx: DEFAULT_CTX,
        bin: OperationBin::Name(bin.name.clone()),
        data: OperationData::Value(bin.value.clone()),
    }
}

/// Creates an operation that adds the value to the number in the bin.
#[must_use]
pub fn add(bin: &Bin) -> Operation {
    Operation {
        op: OperationType::Incr,
        ctx: DEFAULT_CTX,
        bin: OperationBin::Name(bin.name.clone()),
        data: OperationData::Value(bin.value.clone()),
    }
}

/// Creates an operation that touches the record.
#[must_use]
pub const fn touch() -> Operation {
    Operation {
        op: OperationType::Touch,
        ctx: DEFAULT_CTX,
        bin: OperationBin::None,
        data: OperationData::None,
    }
}

/// Creates an operation that deletes the record.
#[must_use]
pub const fn delete() -> Operation {
    Operation {
        op: OperationType::Delete,
        ctx: DEFAULT_CTX,
        bin: OperationBin::None,
        data: OperationData::None,
    }
}
