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

//! Functions that create the database operations for the client's `operate()` method.

pub mod bitwise;
pub(crate) mod cdt;
pub mod cdt_context;
pub mod exp;
pub mod hll;
pub mod lists;
pub mod maps;
pub mod path;
pub mod scalar;
pub mod string;

use self::cdt::CdtOperation;
pub use self::lists::{ListOrderType, ListPolicy, ListReturnType, ListSortFlags, ListWriteFlags};
pub use self::maps::{MapOrder, MapPolicy, MapReturnType, MapWriteFlags};
pub use self::scalar::*;
use self::string::StringOp;

use self::path::{ModifyFlag, SelectFlag};
use crate::commands::buffer::Buffer;
use crate::commands::ParticleType;
use crate::expressions::{pack_path_modify_exp, pack_path_select, Expression};
pub use crate::operations::cdt_context::CdtContext;
use crate::operations::exp::ExpOperation;
use crate::Result;
use crate::Value;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum OperationType {
    Read = 1,
    Write = 2,
    CdtRead = 3,
    CdtWrite = 4,
    Incr = 5,
    ExpRead = 7,
    ExpWrite = 8,
    Append = 9,
    Prepend = 10,
    Touch = 11,
    BitRead = 12,
    BitWrite = 13,
    Delete = 14,
    HllRead = 15,
    HllWrite = 16,
    StringRead = 17,
    StringModify = 18,
    ToString = 19,
}

#[derive(Clone, Debug, PartialEq)]
pub(crate) enum OperationData {
    None,
    Value(Value),
    CdtListOp(CdtOperation),
    CdtMapOp(CdtOperation),
    CdtBitOp(CdtOperation),
    CdtSelectByPath(Vec<CdtContext>, SelectFlag),
    CdtModifyByPath(Vec<CdtContext>, ModifyFlag, Expression),
    HLLOp(CdtOperation),
    EXPOp(ExpOperation),
    StringOp(StringOp),
}

#[derive(Clone, Debug, PartialEq)]
pub(crate) enum OperationBin {
    None,
    All,
    Name(String),
}

/// A database operation for the client's `operate()` method.
///
/// The client uses equality to find batch rows that repeat the operations of
/// the row before. A clone of an operation is always equal to the original.
/// Two CDT, HLL, bit or expression operations that are built separately are
/// equal only when they share the same encoder instance. To let a batch send
/// the operations once, clone the operation list for each record.
#[derive(Clone, Debug, PartialEq)]
pub struct Operation {
    // OpType determines type of operation.
    pub(crate) op: OperationType,

    // CDT context for nested types
    pub(crate) ctx: Vec<CdtContext>,

    // BinName (Optional) determines the name of bin used in operation.
    pub(crate) bin: OperationBin,

    // BinData determines bin value used in operation.
    pub(crate) data: OperationData,
}

impl Operation {
    pub(crate) const fn is_write(&self) -> bool {
        matches!(
            self.op,
            OperationType::Write
                | OperationType::CdtWrite
                | OperationType::Incr
                | OperationType::ExpWrite
                | OperationType::Append
                | OperationType::Prepend
                | OperationType::Touch
                | OperationType::BitWrite
                | OperationType::Delete
                | OperationType::HllWrite
                | OperationType::StringModify
        )
    }

    /// `true` for the basic plain-bin `Read` op — the only op type the
    /// server accepts in a foreground query's ops projection on
    /// versions older than 8.1.2.
    pub(crate) const fn is_basic_read(&self) -> bool {
        matches!(self.op, OperationType::Read)
    }

    pub(crate) fn estimate_size(&self) -> Result<usize> {
        let mut size: usize = 0;
        size += match &self.bin {
            OperationBin::Name(bin) => usize::from(Buffer::bin_name_len(bin)?),
            OperationBin::None | OperationBin::All => 0,
        };
        size += match &self.data {
            OperationData::None => 0,
            OperationData::Value(value) => value.estimate_size()?,
            OperationData::EXPOp(ref exp_op) => exp_op.estimate_size()?,
            OperationData::CdtSelectByPath(ctx, flag) => pack_path_select(&mut None, ctx, flag.bits())?,
            OperationData::CdtModifyByPath(ctx, flag, exp) => {
                pack_path_modify_exp(&mut None, ctx, flag.bits(), exp)?
            }
            OperationData::CdtListOp(ref cdt_op)
            | OperationData::CdtMapOp(ref cdt_op)
            | OperationData::CdtBitOp(ref cdt_op)
            | OperationData::HLLOp(ref cdt_op) => cdt_op.estimate_size(&self.ctx)?,
            OperationData::StringOp(ref s_op) => s_op.estimate_size(&self.ctx)?,
        };

        Ok(size)
    }

    pub(crate) fn write_to(&self, buffer: &mut Buffer) -> Result<usize> {
        let mut size: usize = 0;

        // remove the header size from the estimate
        let op_size = self.estimate_size()?;

        size += buffer.write_u32(op_size as u32 + 4);
        size += buffer.write_u8(self.op as u8);

        match &self.data {
            OperationData::None => {
                size += self.write_op_header_to(buffer, ParticleType::Null as u8);
            }
            OperationData::Value(value) => {
                size += self.write_op_header_to(buffer, value.particle_type()?);
                size += value.write_to(buffer)?;
            }
            OperationData::CdtListOp(ref cdt_op)
            | OperationData::CdtMapOp(ref cdt_op)
            | OperationData::CdtBitOp(ref cdt_op)
            | OperationData::HLLOp(ref cdt_op) => {
                size += self.write_op_header_to(buffer, cdt_op.particle_type() as u8);
                size += cdt_op.write_to(buffer, &self.ctx)?;
            }
            OperationData::EXPOp(ref exp) => {
                size += self.write_op_header_to(buffer, ParticleType::Blob as u8);
                size += exp.write_to(buffer)?;
            }
            OperationData::CdtSelectByPath(ctx, flag) => {
                size += self.write_op_header_to(buffer, ParticleType::Blob as u8);
                size += pack_path_select(&mut Some(buffer), ctx, flag.bits())?;
            }
            OperationData::CdtModifyByPath(ctx, flag, exp) => {
                size += self.write_op_header_to(buffer, ParticleType::Blob as u8);
                size += pack_path_modify_exp(&mut Some(buffer), ctx, flag.bits(), exp)?;
            }
            OperationData::StringOp(ref s_op) => {
                size += self.write_op_header_to(buffer, ParticleType::String as u8);
                size += s_op.write_to(buffer, &self.ctx)?;
            }
        }

        Ok(size)
    }

    pub(crate) fn write_op_header_to(&self, buffer: &mut Buffer, particle_type: u8) -> usize {
        let mut size = buffer.write_u8(particle_type);
        size += buffer.write_u8(0);
        match &self.bin {
            OperationBin::Name(bin) => {
                size += buffer.write_u8(bin.len() as u8);
                size += buffer.write_str(bin);
            }
            OperationBin::None | OperationBin::All => {
                size += buffer.write_u8(0);
            }
        }
        size
    }

    /// Sets the context of the operation. A nested list or map needs a context.
    #[must_use]
    pub fn context(mut self, ctx: impl Into<Vec<CdtContext>>) -> Self {
        self.ctx = ctx.into();
        self
    }
}
