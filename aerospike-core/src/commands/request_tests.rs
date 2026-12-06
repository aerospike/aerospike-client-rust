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

//! Tests of the requests the client builds.
//!
//! A request is built in two passes: the first adds up its size, the second
//! writes it into a buffer of that size. Nothing in the writer checks one
//! against the other, and every length and count in the request is a number
//! the writer computed apart from the bytes it then wrote. The tests here
//! build requests and read them back the way a server does, with
//! [`request_of`]: a request that does not add up is refused.

use byteorder::{ByteOrder, NetworkEndian};

use super::{
    Buffer, AS_MSG_TYPE, BATCH_MSG_GEN, BATCH_MSG_INFO, BATCH_MSG_INFO4, BATCH_MSG_REPEAT,
    BATCH_MSG_TTL, CL_MSG_VERSION, MSG_REMAINING_HEADER_SIZE, MSG_TOTAL_HEADER_SIZE,
};
use crate::commands::field_type::FieldType;

/// A request as the server reads it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Request {
    pub info1: u8,
    pub info2: u8,
    pub info3: u8,
    pub info4: u8,
    pub generation: u32,
    pub ttl: u32,
    pub timeout: u32,
    pub fields: Vec<Field>,
    pub ops: Vec<Op>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Field {
    pub kind: u8,
    pub data: Vec<u8>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Op {
    pub kind: u8,
    pub particle: u8,
    pub name: Vec<u8>,
    pub value: Vec<u8>,
}

/// One row of a batch request. A row that repeats the one before it has
/// no header of its own.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Row {
    pub index: u32,
    pub digest: [u8; 20],
    pub header: Option<RowHeader>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RowHeader {
    pub flags: u8,
    pub info1: u8,
    pub info2: u8,
    pub info3: u8,
    pub info4: Option<u8>,
    pub generation: Option<u16>,
    pub ttl: Option<u32>,
    pub fields: Vec<Field>,
    pub ops: Vec<Op>,
}

impl Request {
    pub fn field(&self, kind: FieldType) -> Option<&[u8]> {
        let kind = kind as u8;
        self.fields
            .iter()
            .find(|field| field.kind == kind)
            .map(|field| field.data.as_slice())
    }
}

/// A cursor over the bytes of a request. Every read is checked: a request
/// that declares more than it holds is an error, with the place.
struct Walk<'a> {
    bytes: &'a [u8],
    at: usize,
}

impl<'a> Walk<'a> {
    fn take(&mut self, count: usize, what: &str) -> Result<&'a [u8], String> {
        let end = self.at.checked_add(count).filter(|end| *end <= self.bytes.len());
        let Some(end) = end else {
            return Err(format!(
                "{what}: {count} bytes at {} of {}",
                self.at,
                self.bytes.len()
            ));
        };
        let taken = &self.bytes[self.at..end];
        self.at = end;
        Ok(taken)
    }

    fn u8(&mut self, what: &str) -> Result<u8, String> {
        Ok(self.take(1, what)?[0])
    }

    fn u16(&mut self, what: &str) -> Result<u16, String> {
        Ok(NetworkEndian::read_u16(self.take(2, what)?))
    }

    fn u32(&mut self, what: &str) -> Result<u32, String> {
        Ok(NetworkEndian::read_u32(self.take(4, what)?))
    }

    fn fields(&mut self, count: u16) -> Result<Vec<Field>, String> {
        let mut fields = Vec::new();
        for _ in 0..count {
            let size = self.u32("field size")? as usize;
            if size == 0 {
                return Err(format!("a field of size 0 at {}", self.at - 4));
            }
            let kind = self.u8("field type")?;
            let data = self.take(size - 1, "field data")?.to_vec();
            fields.push(Field { kind, data });
        }
        Ok(fields)
    }

    fn ops(&mut self, count: u16) -> Result<Vec<Op>, String> {
        let mut ops = Vec::new();
        for _ in 0..count {
            let size = self.u32("operation size")? as usize;
            let start = self.at;
            let kind = self.u8("operation type")?;
            let particle = self.u8("particle type")?;
            let _version = self.u8("operation version")?;
            let name_len = self.u8("bin name length")? as usize;
            let name = self.take(name_len, "bin name")?.to_vec();
            let Some(value_len) = size.checked_sub(4 + name_len) else {
                return Err(format!(
                    "an operation of size {size} with a bin name of {name_len} bytes at {start}"
                ));
            };
            let value = self.take(value_len, "operation value")?.to_vec();
            ops.push(Op {
                kind,
                particle,
                name,
                value,
            });
        }
        Ok(ops)
    }

    fn done(&self, what: &str) -> Result<(), String> {
        if self.at == self.bytes.len() {
            Ok(())
        } else {
            Err(format!(
                "{what} ends at {} and its bytes at {}",
                self.at,
                self.bytes.len()
            ))
        }
    }
}

/// The request in `buffer`, read the way a server reads it. Every length
/// and count must be the length and count of what follows, and the request
/// must end where its buffer ends.
pub fn request_of(buffer: &Buffer) -> Result<Request, String> {
    request_in(&buffer.data_buffer[buffer.compress_offset..])
}

pub fn request_in(bytes: &[u8]) -> Result<Request, String> {
    let mut walk = Walk { bytes, at: 0 };
    let proto = NetworkEndian::read_u64(walk.take(8, "proto header")?);
    let (version, kind, size) = (proto >> 56, (proto >> 48) & 0xff, proto & 0xffff_ffff_ffff);
    if version != u64::from(CL_MSG_VERSION) || kind != u64::from(AS_MSG_TYPE) {
        return Err(format!("proto version {version}, type {kind}"));
    }
    if size != (bytes.len() - 8) as u64 {
        return Err(format!(
            "the proto size is {size} and {} bytes follow",
            bytes.len() - 8
        ));
    }
    let header_len = walk.u8("header length")?;
    if header_len != MSG_REMAINING_HEADER_SIZE {
        return Err(format!("a header length of {header_len}"));
    }
    let info1 = walk.u8("info1")?;
    let info2 = walk.u8("info2")?;
    let info3 = walk.u8("info3")?;
    let info4 = walk.u8("info4")?;
    let result = walk.u8("result code")?;
    if result != 0 {
        return Err(format!("a result code of {result} in a request"));
    }
    let generation = walk.u32("generation")?;
    let ttl = walk.u32("ttl")?;
    let timeout = walk.u32("timeout")?;
    let field_count = walk.u16("field count")?;
    let op_count = walk.u16("operation count")?;
    assert_eq!(walk.at, MSG_TOTAL_HEADER_SIZE as usize);
    let fields = walk.fields(field_count)?;
    let ops = walk.ops(op_count)?;
    walk.done("the request")?;
    Ok(Request {
        info1,
        info2,
        info3,
        info4,
        generation,
        ttl,
        timeout,
        fields,
        ops,
    })
}

/// The rows of a batch request, and the flags of the batch.
pub fn rows_of(request: &Request) -> Result<(u8, Vec<Row>), String> {
    let bytes = request
        .field(FieldType::BatchIndex)
        .ok_or("no batch field")?;
    let mut walk = Walk { bytes, at: 0 };
    let count = walk.u32("row count")?;
    let flags = walk.u8("batch flags")?;
    let mut rows = Vec::new();
    for _ in 0..count {
        let index = walk.u32("row index")?;
        let mut digest = [0; 20];
        digest.copy_from_slice(walk.take(20, "digest")?);
        let row_flags = walk.u8("row flags")?;
        if row_flags == BATCH_MSG_REPEAT {
            rows.push(Row {
                index,
                digest,
                header: None,
            });
            continue;
        }
        if row_flags & BATCH_MSG_INFO == 0 {
            return Err(format!("row flags of {row_flags:#x}"));
        }
        let info1 = walk.u8("row info1")?;
        let info2 = walk.u8("row info2")?;
        let info3 = walk.u8("row info3")?;
        let info4 = if row_flags & BATCH_MSG_INFO4 == 0 {
            None
        } else {
            Some(walk.u8("row info4")?)
        };
        let generation = if row_flags & BATCH_MSG_GEN == 0 {
            None
        } else {
            Some(walk.u16("row generation")?)
        };
        let ttl = if row_flags & BATCH_MSG_TTL == 0 {
            None
        } else {
            Some(walk.u32("row ttl")?)
        };
        let field_count = walk.u16("row field count")?;
        let op_count = walk.u16("row operation count")?;
        let fields = walk.fields(field_count)?;
        let ops = walk.ops(op_count)?;
        rows.push(Row {
            index,
            digest,
            header: Some(RowHeader {
                flags: row_flags,
                info1,
                info2,
                info3,
                info4,
                generation,
                ttl,
                fields,
                ops,
            }),
        });
    }
    walk.done("the batch field")?;
    Ok((flags, rows))
}

/// Builds one request with `set` and reads it back. A request that was
/// refused is fine; one that was built must add up.
pub fn checked(
    what: &str,
    seed: u64,
    compress: bool,
    set: impl FnOnce(&mut Buffer) -> crate::Result<()>,
) -> Option<Request> {
    let mut buffer = Buffer::new(0);
    buffer.set_compress(compress, 0);
    match set(&mut buffer) {
        Ok(()) => match request_of(&buffer) {
            Ok(request) => Some(request),
            Err(fault) => panic!("{what}, seed {seed}: {fault}"),
        },
        Err(_) => None,
    }
}

/// `checked` for a request that is not one of many.
pub fn built(
    what: &str,
    set: impl FnOnce(&mut Buffer) -> crate::Result<()>,
) -> Option<Request> {
    checked(what, 0, false, set)
}

mod header {
    use super::super::{
        BATCH_MSG_INFO, INFO1_COMPRESS_RESPONSE, INFO1_READ, INFO1_READ_MODE_AP_ALL,
        INFO3_SC_READ_RELAX, INFO3_SC_READ_TYPE,
    };
    use super::{request_of, rows_of, Buffer};
    use crate::batch::BatchOperation;
    use crate::operations::{scalar, OperationType};
    use crate::policy::{
        BasePolicy, BatchPolicy, ReadModeAp, ReadModeSc, ReadPolicy, WritePolicy,
    };
    use crate::{BatchReadPolicy, Bins, Key};

    fn key() -> Key {
        Key::new("test", "set", crate::Value::from(1)).unwrap()
    }

    const BOTH: u8 = INFO3_SC_READ_TYPE | INFO3_SC_READ_RELAX;
    const MODES: [(ReadModeSc, u8); 4] = [
        (ReadModeSc::Session, 0),
        (ReadModeSc::Linearize, INFO3_SC_READ_TYPE),
        (ReadModeSc::AllowReplica, INFO3_SC_READ_RELAX),
        (ReadModeSc::AllowUnavailable, BOTH),
    ];

    /// The requests that only read, each built with `policy`.
    fn reads(policy: &BasePolicy, compress: bool) -> Vec<(&'static str, Buffer)> {
        let mut built = Vec::new();
        let mut build = |name, set: &dyn Fn(&mut Buffer) -> crate::Result<()>| {
            let mut buffer = Buffer::new(0);
            buffer.set_compress(compress, 0);
            set(&mut buffer).unwrap();
            built.push((name, buffer));
        };
        build("get", &|b| b.set_read(policy, &key(), &Bins::All));
        build("get bins", &|b| {
            b.set_read(policy, &key(), &Bins::from(["a", "b"]))
        });
        build("get header", &|b| b.set_read(policy, &key(), &Bins::None));
        let read_policy = ReadPolicy {
            base_policy: policy.clone(),
        };
        build("exists", &|b| b.set_exists(&read_policy, &key()));
        let write_policy = WritePolicy {
            base_policy: policy.clone(),
            ..WritePolicy::default()
        };
        build("operate", &|b| {
            b.set_operate(&write_policy, &key(), &[scalar::get_bin("a")])
        });
        built
    }

    #[test]
    fn a_read_carries_its_strong_consistency_read_mode() {
        for compress in [false, true] {
            for (mode, bits) in MODES {
                let policy = BasePolicy {
                    read_mode_sc: mode,
                    ..BasePolicy::default()
                };
                for (name, buffer) in reads(&policy, compress) {
                    let request = request_of(&buffer).unwrap();
                    let what = format!("{name} with {mode:?}, compress {compress}");
                    assert_eq!(request.info3 & BOTH, bits, "{what}");
                    assert_eq!(request.info1 & INFO1_READ, INFO1_READ, "{what}");
                    assert_eq!((request.info2, request.info4), (0, 0), "{what}");
                    assert_eq!((request.generation, request.timeout), (0, 0), "{what}");
                    // A read does not touch the record's time to live.
                    assert_eq!(request.ttl, 0, "{what}");
                }
            }
        }
    }

    /// The bin names of a read are its operations.
    #[test]
    fn a_read_of_bins_names_them() {
        let policy = BasePolicy::default();
        let mut buffer = Buffer::new(0);
        buffer
            .set_read(&policy, &key(), &Bins::from(["a", "bc"]))
            .unwrap();
        let request = request_of(&buffer).unwrap();
        let names: Vec<&[u8]> = request.ops.iter().map(|op| op.name.as_slice()).collect();
        assert_eq!(names, [&b"a"[..], &b"bc"[..]]);
        for op in &request.ops {
            assert_eq!((op.kind, op.particle), (OperationType::Read as u8, 0));
            assert!(op.value.is_empty());
        }
    }

    /// The header of a batch has no read mode of its own: each row carries
    /// the mode it is read with.
    #[test]
    fn a_batch_carries_its_read_mode_in_its_rows() {
        for (mode, bits) in MODES {
            let policy = BatchPolicy {
                base_policy: BasePolicy {
                    read_mode_sc: mode,
                    ..BasePolicy::default()
                },
                ..BatchPolicy::default()
            };
            let row = BatchOperation::read(&BatchReadPolicy::default(), key(), Bins::All);
            let mut buffer = Buffer::new(0);
            buffer.set_batch_operate(&policy, &[(row, 0)]).unwrap();
            let request = request_of(&buffer).unwrap();
            assert_eq!(request.info3 & BOTH, 0, "the header with {mode:?}");

            let (_, rows) = rows_of(&request).unwrap();
            assert_eq!(rows.len(), 1);
            assert_eq!((rows[0].index, rows[0].digest), (0, key().digest()));
            let header = rows[0].header.as_ref().unwrap();
            assert_eq!(header.info3 & BOTH, bits, "the row with {mode:?}");
            assert_eq!(header.flags & BATCH_MSG_INFO, BATCH_MSG_INFO);
            assert_eq!(header.info1 & INFO1_READ, INFO1_READ);
            assert_eq!((header.info2, header.info4, header.generation), (0, None, None));
            assert!(header.ttl.is_some());
            // The namespace and the set.
            assert_eq!((header.fields.len(), header.ops.len()), (2, 0));
        }
    }

    #[test]
    fn a_read_carries_its_ap_read_mode_and_its_compression() {
        for compress in [false, true] {
            let policy = BasePolicy {
                read_mode_ap: ReadModeAp::All,
                use_compression: true,
                ..BasePolicy::default()
            };
            for (name, buffer) in reads(&policy, compress) {
                let request = request_of(&buffer).unwrap();
                let both = INFO1_READ_MODE_AP_ALL | INFO1_COMPRESS_RESPONSE;
                assert_eq!(request.info1 & both, both, "{name}, compress {compress}");
            }
        }
    }

    /// The header a write must carry for `policy`, stated apart from the
    /// writer: `reads` says whether the command also reads, which is when
    /// the read modes and the compression of the reply apply.
    fn expected(policy: &WritePolicy, reads: bool) -> (u8, u8, u8, u32, u32) {
        use super::super::{
            INFO2_CREATE_ONLY, INFO2_DURABLE_DELETE, INFO2_GENERATION, INFO2_GENERATION_GT,
            INFO3_COMMIT_MASTER, INFO3_CREATE_OR_REPLACE, INFO3_REPLACE_ONLY, INFO3_UPDATE_ONLY,
        };
        use crate::policy::{CommitLevel, Expiration, GenerationPolicy, RecordExistsAction};

        let (mut info1, mut info2, mut info3) = (0, 0, 0);
        match policy.record_exists_action {
            RecordExistsAction::Update => {}
            RecordExistsAction::UpdateOnly => info3 |= INFO3_UPDATE_ONLY,
            RecordExistsAction::Replace => info3 |= INFO3_CREATE_OR_REPLACE,
            RecordExistsAction::ReplaceOnly => info3 |= INFO3_REPLACE_ONLY,
            RecordExistsAction::CreateOnly => info2 |= INFO2_CREATE_ONLY,
        }
        let generation = match policy.generation_policy {
            GenerationPolicy::None => 0,
            GenerationPolicy::ExpectGenEqual => {
                info2 |= INFO2_GENERATION;
                policy.generation
            }
            GenerationPolicy::ExpectGenGreater => {
                info2 |= INFO2_GENERATION_GT;
                policy.generation
            }
        };
        if policy.commit_level == CommitLevel::CommitMaster {
            info3 |= INFO3_COMMIT_MASTER;
        }
        if policy.durable_delete {
            info2 |= INFO2_DURABLE_DELETE;
        }
        if reads {
            if policy.base_policy.use_compression {
                info1 |= INFO1_COMPRESS_RESPONSE;
            }
            if policy.base_policy.read_mode_ap == ReadModeAp::All {
                info1 |= INFO1_READ_MODE_AP_ALL;
            }
            info3 |= match policy.base_policy.read_mode_sc {
                ReadModeSc::Session => 0,
                ReadModeSc::Linearize => INFO3_SC_READ_TYPE,
                ReadModeSc::AllowReplica => INFO3_SC_READ_RELAX,
                ReadModeSc::AllowUnavailable => INFO3_SC_READ_TYPE | INFO3_SC_READ_RELAX,
            };
        }
        let ttl = match policy.expiration {
            Expiration::Seconds(seconds) => seconds,
            Expiration::NamespaceDefault => 0,
            Expiration::Never => u32::MAX,
            Expiration::DontUpdate => u32::MAX - 1,
        };
        (info1, info2, info3, generation, ttl)
    }

    #[test]
    fn a_write_carries_what_its_policy_says() {
        use super::super::{
            INFO1_READ, INFO2_DELETE, INFO2_RESPOND_ALL_OPS, INFO2_WRITE,
        };
        use super::checked;
        use super::generated::Gen;
        use crate::operations::OperationType;
        use crate::{Bin, Value};

        for seed in 1..=2000_u64 {
            let mut gen = Gen::new(seed.wrapping_mul(0x9E6C_63D0_676A_9A99));
            let policy = gen.write_policy();
            let compress = gen.chance(2);
            let bin = Bin::new("a", Value::from(1));
            let commands = [
                (
                    "put",
                    false,
                    0,
                    INFO2_WRITE,
                    checked("put", seed, compress, |b| {
                        b.set_write(&policy, OperationType::Write, &key(), std::slice::from_ref(&bin))
                    }),
                ),
                (
                    "delete",
                    false,
                    0,
                    INFO2_WRITE | INFO2_DELETE,
                    checked("delete", seed, compress, |b| b.set_delete(&policy, &key())),
                ),
                (
                    "touch",
                    false,
                    0,
                    INFO2_WRITE,
                    checked("touch", seed, compress, |b| b.set_touch(&policy, &key())),
                ),
                (
                    "udf",
                    false,
                    0,
                    INFO2_WRITE,
                    checked("udf", seed, compress, |b| {
                        b.set_udf(&policy, &key(), "package", "function", &[])
                    }),
                ),
                (
                    "operate",
                    true,
                    INFO1_READ,
                    INFO2_WRITE | INFO2_RESPOND_ALL_OPS,
                    checked("operate", seed, compress, |b| {
                        b.set_operate(&policy, &key(), &[scalar::put(&bin), scalar::get_bin("a")])
                    }),
                ),
            ];
            for (name, reads, info1, info2, request) in commands {
                let request = request.unwrap_or_else(|| panic!("{name}, seed {seed}: refused"));
                let (policy_info1, policy_info2, info3, generation, ttl) = expected(&policy, reads);
                let what = format!("{name}, seed {seed}, {policy:?}");
                assert_eq!(request.info1, info1 | policy_info1, "info1 of {what}");
                assert_eq!(request.info2, info2 | policy_info2, "info2 of {what}");
                assert_eq!(request.info3, info3, "info3 of {what}");
                assert_eq!(request.generation, generation, "generation of {what}");
                assert_eq!(request.ttl, ttl, "ttl of {what}");
                assert_eq!(request.timeout, 0, "timeout of {what}");
            }
        }
    }
}

/// A bin name, which is at most 15 bytes, and the byte its length is sent
/// in.
mod bin_names {
    use super::super::QueryDirection;
    use super::{built, checked};
    use crate::batch::BatchOperation;
    use crate::operations::lists::{ListPolicy, ListReturnType};
    use crate::operations::{lists, scalar, OperationType};
    use crate::policy::{BatchPolicy, QueryPolicy, WritePolicy};
    use crate::query::{Filter, Statement};
    use crate::{BatchReadPolicy, BatchWritePolicy, Bin, Bins, Key, Value};

    fn key() -> Key {
        Key::new("test", "set", Value::from(1)).unwrap()
    }

    fn name(len: usize) -> String {
        "n".repeat(len)
    }

    #[test]
    fn a_bin_name_over_15_bytes_is_refused() {
        let policy = WritePolicy::default();
        for len in [16, 17, 255, 256, 257, 300, 65536] {
            let ops = [
                ("get_bin", scalar::get_bin(name(len))),
                ("put", scalar::put(&Bin::new(name(len), Value::from(1)))),
                ("list size", lists::size(name(len))),
                (
                    "list append",
                    lists::append(&ListPolicy::default(), name(len), Value::from(1)),
                ),
                (
                    "list get",
                    lists::get_by_index(name(len), 0, ListReturnType::VALUES),
                ),
            ];
            for (what, op) in ops {
                let request = built(&format!("operate {what}, name of {len}"), |b| {
                    b.set_operate(&policy, &key(), std::slice::from_ref(&op))
                });
                // Past 15 bytes a name is no bin name. Past 255 it has no
                // length to send.
                assert!(request.is_none(), "operate {what} took a name of {len} bytes");

                let row = if op.is_write() {
                    BatchOperation::write(&BatchWritePolicy::default(), key(), vec![op.clone()])
                } else {
                    BatchOperation::read_ops(&BatchReadPolicy::default(), key(), vec![op.clone()])
                };
                let request = built(&format!("batch {what}, name of {len}"), |b| {
                    b.set_batch_operate(&BatchPolicy::default(), &[(row, 0)])
                });
                assert!(request.is_none(), "batch {what} took a name of {len} bytes");
            }

            let request = built(&format!("put, name of {len}"), |b| {
                let bins = [Bin::new(name(len), Value::from(1))];
                b.set_write(&policy, OperationType::Write, &key(), &bins)
            });
            assert!(request.is_none(), "put took a name of {len} bytes");

            let request = built(&format!("get, name of {len}"), |b| {
                b.set_read(&policy.base_policy, &key(), &Bins::Some(vec![name(len)]))
            });
            assert!(request.is_none(), "get took a name of {len} bytes");

            let row =
                BatchOperation::read(&BatchReadPolicy::default(), key(), Bins::Some(vec![name(len)]));
            let request = built(&format!("batch get, name of {len}"), |b| {
                b.set_batch_operate(&BatchPolicy::default(), &[(row, 0)])
            });
            assert!(request.is_none(), "batch get took a name of {len} bytes");
        }
    }

    #[test]
    fn a_bin_name_of_15_bytes_is_sent_whole() {
        let policy = WritePolicy::default();
        let request = built("operate", |b| {
            b.set_operate(&policy, &key(), &[scalar::get_bin(name(15))])
        })
        .unwrap();
        assert_eq!(request.ops[0].name, name(15).into_bytes());
    }

    #[test]
    fn a_filter_on_a_bin_name_over_15_bytes_is_refused() {
        let node = crate::cluster::node::test_node_with_version(crate::Version::new(8, 2, 1, 0));
        let policy = QueryPolicy::default();
        for len in [15, 16, 255, 256, 300] {
            let mut statement = Statement::new("test", "set", Bins::All);
            statement.set_filter(Filter::range("n".repeat(len), 1_i64, 2_i64));
            let request = checked("query", 0, false, |b| {
                statement.validate()?;
                b.set_query(
                    QueryDirection::Foreground(&policy),
                    &statement,
                    1,
                    &node,
                    None,
                    None,
                )
            });
            assert_eq!(request.is_none(), len > 15, "a filter on a name of {len} bytes");
        }
    }
}

/// The operations and the bins of a batch row, and the 16 bits their count
/// is sent in.
mod counts {
    use super::{built, rows_of};
    use crate::batch::BatchOperation;
    use crate::operations::{scalar, OperationType};
    use crate::policy::{BatchPolicy, WritePolicy};
    use crate::{BatchReadPolicy, BatchWritePolicy, Bin, Bins, Key, Value};

    fn key() -> Key {
        Key::new("test", "set", Value::from(1)).unwrap()
    }

    #[test]
    fn more_rows_operations_or_bins_than_a_count_holds_are_refused() {
        let policy = WritePolicy::default();
        let many = 65536;
        let ops: Vec<_> = (0..many).map(|_| scalar::get_bin("a")).collect();
        assert!(built("operate", |b| b.set_operate(&policy, &key(), &ops)).is_none());

        let bins: Vec<Bin> = (0..many).map(|_| Bin::new("a", Value::from(1))).collect();
        let request = built("put", |b| {
            b.set_write(&policy, OperationType::Write, &key(), &bins)
        });
        assert!(request.is_none());

        let names = Bins::Some((0..many).map(|_| "a".to_string()).collect());
        let request = built("get", |b| b.set_read(&policy.base_policy, &key(), &names));
        assert!(request.is_none());

        let row = BatchOperation::read_ops(&BatchReadPolicy::default(), key(), ops);
        let request = built("batch read", |b| {
            b.set_batch_operate(&BatchPolicy::default(), &[(row, 0)])
        });
        assert!(request.is_none(), "a batch row took {many} operations");

        let row = BatchOperation::read(&BatchReadPolicy::default(), key(), names);
        let request = built("batch get", |b| {
            b.set_batch_operate(&BatchPolicy::default(), &[(row, 0)])
        });
        assert!(request.is_none(), "a batch row took {many} bin names");

        let writes: Vec<_> = (0..many)
            .map(|_| scalar::put(&Bin::new("a", Value::from(1))))
            .collect();
        let row = BatchOperation::write(&BatchWritePolicy::default(), key(), writes);
        let request = built("batch write", |b| {
            b.set_batch_operate(&BatchPolicy::default(), &[(row, 0)])
        });
        assert!(request.is_none(), "a batch row took {many} writes");
    }

    #[test]
    fn the_most_operations_a_count_holds_are_sent() {
        let policy = WritePolicy::default();
        let ops: Vec<_> = (0..65535).map(|_| scalar::get_bin("a")).collect();
        let request = built("operate", |b| b.set_operate(&policy, &key(), &ops)).unwrap();
        assert_eq!(request.ops.len(), 65535);

        let row = BatchOperation::read_ops(&BatchReadPolicy::default(), key(), ops);
        let request = built("batch read", |b| {
            b.set_batch_operate(&BatchPolicy::default(), &[(row, 0)])
        })
        .unwrap();
        let (_, rows) = rows_of(&request).unwrap();
        assert_eq!(rows[0].header.as_ref().unwrap().ops.len(), 65535);
    }
}

/// The generation a batch row expects, and the 16 bits it is sent in.
mod batch_generation {
    use super::{built, rows_of};
    use crate::batch::BatchOperation;
    use crate::operations::scalar;
    use crate::policy::{BatchPolicy, GenerationPolicy};
    use crate::{BatchWritePolicy, Bin, Key, Value};

    fn key() -> Key {
        Key::new("test", "set", Value::from(1)).unwrap()
    }

    #[test]
    fn a_batch_generation_that_does_not_fit_16_bits_is_refused() {
        for (generation, fits) in [(1, true), (65535, true), (65536, false), (65537, false)] {
            let policy = BatchWritePolicy {
                generation_policy: GenerationPolicy::ExpectGenEqual,
                generation,
                ..BatchWritePolicy::default()
            };
            let ops = vec![scalar::put(&Bin::new("a", Value::from(1)))];
            let row = BatchOperation::write(&policy, key(), ops);
            let request = built("batch write", |b| {
                b.set_batch_operate(&BatchPolicy::default(), &[(row, 0)])
            });
            match request {
                Some(request) => {
                    assert!(fits, "a batch write took the generation {generation}");
                    let (_, rows) = rows_of(&request).unwrap();
                    let header = rows[0].header.as_ref().unwrap();
                    assert_eq!(u32::from(header.generation.unwrap()), generation);
                }
                None => assert!(!fits, "a batch write refused the generation {generation}"),
            }
        }
    }
}

/// The commands of the transaction machinery: verify, roll, mark for roll
/// forward, close, add keys.
mod txn {
    use std::sync::Arc;

    use super::checked;
    use crate::operations::scalar;
    use crate::policy::WritePolicy;
    use crate::txn::Txn;
    use crate::{Bin, Key, Value};

    #[test]
    fn every_transaction_command_adds_up() {
        let policy = WritePolicy::default();
        let ops = [scalar::put(&Bin::new("keys", Value::Blob(vec![1; 20])))];
        for (namespace, set) in [("test", "set"), ("test", ""), ("a-longer-namespace", "s")] {
            let key = Key::new(namespace, set, Value::from(7)).unwrap();
            let txn = Arc::new(Txn::new());
            for versioned in [false, true] {
                if versioned {
                    txn.on_read(&key, Some(0x00AB_CDEF_0123_4567));
                }
                for compress in [false, true] {
                    let all = [
                        checked("txn verify", 0, compress, |b| {
                            b.set_txn_verify(&policy.base_policy, &key, 9)
                        }),
                        checked("txn roll", 0, compress, |b| b.set_txn_roll(&key, &txn, 2)),
                        checked("txn mark roll forward", 0, compress, |b| {
                            b.set_txn_mark_roll_forward(&key)
                        }),
                        checked("txn close", 0, compress, |b| b.set_txn_close(&key)),
                        checked("txn add keys", 0, compress, |b| {
                            b.set_txn_add_keys(&policy, &key, &ops)
                        }),
                    ];
                    assert!(all.iter().all(Option::is_some), "compress {compress}");
                }
            }
        }
    }

    /// A write of a transaction carries the deadline of the transaction
    /// once it has a monitor record: one field more, counted in the size of
    /// the request and in its number of fields. The deadline is set by the
    /// answer to another command of the transaction, on another task, so
    /// it can change while a request is built. The request is of one
    /// reading of it. (The pass that adds up the size and the pass that
    /// writes each read it; a change between the two gave a request with a
    /// field its header did not count, or written past the bytes sized for
    /// it.)
    #[test]
    fn a_request_is_of_one_reading_of_the_deadline_of_its_transaction() {
        use std::sync::atomic::{AtomicBool, Ordering};

        use crate::batch::BatchOperation;
        use crate::operations::OperationType;
        use crate::policy::BatchPolicy;
        use crate::BatchWritePolicy;

        // `checked` panics on a request that does not add up; the guard
        // stops the other thread then too.
        struct Stop(Arc<AtomicBool>);
        impl Drop for Stop {
            fn drop(&mut self) {
                self.0.store(true, Ordering::Relaxed);
            }
        }

        let key = Key::new("test", "set", Value::from(7)).unwrap();
        let txn = Arc::new(Txn::new());
        let mut policy = WritePolicy::default();
        policy.base_policy.txn = Some(Arc::clone(&txn));
        let mut batch = BatchPolicy::write_default();
        batch.base_policy.txn = Some(Arc::clone(&txn));
        let bins = [Bin::new("a", Value::from(1))];
        let rows: Vec<_> = (0..8)
            .map(|at| {
                let ops = vec![scalar::put(&bins[0])];
                (BatchOperation::write(&BatchWritePolicy::default(), key.clone(), ops), at)
            })
            .collect();

        let stop = Arc::new(AtomicBool::new(false));
        let setter = {
            let (txn, stop) = (Arc::clone(&txn), Arc::clone(&stop));
            std::thread::spawn(move || {
                let mut on = false;
                while !stop.load(Ordering::Relaxed) {
                    on = !on;
                    txn.set_deadline(i32::from(on) * 7);
                }
            })
        };
        let guard = Stop(Arc::clone(&stop));
        for round in 0..40_000_u64 {
            let put = checked("put in a transaction", round, false, |b| {
                b.set_write(&policy, OperationType::Write, &key, &bins)
            });
            let many = checked("batch in a transaction", round, false, |b| {
                b.set_batch_operate(&batch, &rows)
            });
            assert!(put.is_some() && many.is_some());
        }
        drop(guard);
        setter.join().unwrap();
    }
}

/// Requests of every kind built from generated arguments.
mod generated {
    use std::collections::{BTreeMap, HashMap};
    use std::sync::Arc;

    use indexmap::IndexMap;

    use super::{checked, rows_of};
    use crate::batch::BatchOperation;
    use crate::expressions::{self as exp, Expression};
    use crate::mangle::Random;
    use crate::operations::cdt_context::{CdtContext, Path};
    use crate::operations::lists::{ListOrderType, ListPolicy, ListReturnType};
    use crate::operations::maps::{MapOrder, MapPolicy, MapReturnType};
    use crate::operations::exp::{read_exp, write_exp, ExpReadFlags, ExpWriteFlags};
    use crate::operations::string::{self, StringPolicy};
    use crate::operations::{bitwise, hll, lists, maps, path, scalar, Operation};
    use crate::vector::Vector;
    use crate::policy::{
        BasePolicy, BatchPolicy, CommitLevel, Expiration, GenerationPolicy, ReadModeAp,
        ReadModeSc, ReadPolicy, ReadTouchTtl, RecordExistsAction, WritePolicy,
    };
    use crate::txn::Txn;
    use crate::operations::OperationType;
    use crate::{
        BatchDeletePolicy, BatchReadPolicy, BatchUdfPolicy, BatchWritePolicy, Bin, Bins, Key,
        Value,
    };

    fn key() -> Key {
        Key::new("test", "set", Value::from(1)).unwrap()
    }

    pub struct Gen(pub Random);

    impl Gen {
        pub fn new(seed: u64) -> Self {
            Self(Random(seed | 1))
        }

        pub fn below(&mut self, limit: usize) -> usize {
            self.0.below(limit)
        }

        pub fn chance(&mut self, one_in: usize) -> bool {
            self.below(one_in) == 0
        }

        /// A length that sits on the edges of the msgpack headers more
        /// often than in between.
        fn len(&mut self) -> usize {
            const EDGES: [usize; 12] = [0, 1, 15, 16, 31, 32, 255, 256, 257, 1000, 65535, 65536];
            match self.below(10) {
                0 => EDGES[self.below(EDGES.len())],
                1 => self.below(300),
                _ => self.below(12),
            }
        }

        fn text(&mut self) -> String {
            let len = self.len();
            (0..len)
                .map(|_| char::from(b'a' + self.0.byte() % 26))
                .collect()
        }

        fn bytes(&mut self) -> Vec<u8> {
            let len = self.len();
            (0..len).map(|_| self.0.byte()).collect()
        }

        fn int(&mut self) -> i64 {
            const EDGES: [i64; 22] = [
                0,
                1,
                -1,
                127,
                128,
                255,
                256,
                -32,
                -33,
                -128,
                -129,
                32767,
                32768,
                65535,
                65536,
                -32768,
                -32769,
                i32::MAX as i64,
                i32::MIN as i64 - 1,
                u32::MAX as i64 + 1,
                i64::MAX,
                i64::MIN,
            ];
            if self.chance(3) {
                self.0.word() as i64
            } else {
                EDGES[self.below(EDGES.len())]
            }
        }

        /// A value that may be a map key.
        fn scalar(&mut self) -> Value {
            match self.below(4) {
                0 => Value::Int(self.int()),
                1 => Value::String(self.text()),
                2 => Value::Blob(self.bytes()),
                _ => Value::from(self.below(100) as i64),
            }
        }

        /// A value that may sit inside a list or a map.
        pub fn nested(&mut self, depth: usize) -> Value {
            let kinds = if depth == 0 { 9 } else { 13 };
            match self.below(kinds) {
                0 => Value::Nil,
                1 => Value::Bool(self.chance(2)),
                2 => Value::Int(self.int()),
                3 => Value::from(self.int() as f64 / 7.0),
                4 => Value::from(1.5_f32),
                5 => Value::String(self.text()),
                6 => Value::Blob(self.bytes()),
                7 => Value::GeoJson(self.text()),
                8 => Value::Hll(self.bytes()),
                9 => {
                    let count = self.small_count();
                    Value::List((0..count).map(|_| self.nested(depth - 1)).collect())
                }
                10 => {
                    let count = self.small_count();
                    let map: HashMap<Value, Value> = (0..count)
                        .map(|_| (self.scalar(), self.nested(depth - 1)))
                        .collect();
                    Value::HashMap(map)
                }
                11 => {
                    let count = self.small_count();
                    let map: IndexMap<Value, Value> = (0..count)
                        .map(|_| (self.scalar(), self.nested(depth - 1)))
                        .collect();
                    Value::OrderedMap(map)
                }
                _ => {
                    let count = self.small_count();
                    let map: BTreeMap<Value, Value> = (0..count)
                        .map(|_| (self.scalar(), self.nested(depth - 1)))
                        .collect();
                    Value::SortedMap(map)
                }
            }
        }

        fn small_count(&mut self) -> usize {
            const EDGES: [usize; 5] = [0, 15, 16, 17, 40];
            if self.chance(8) {
                EDGES[self.below(EDGES.len())]
            } else {
                self.below(5)
            }
        }

        /// A value for a bin.
        pub fn value(&mut self) -> Value {
            if self.chance(12) {
                let dimensions = 1 + self.below(40);
                let data = (0..dimensions).map(|i| i as f32 / 3.0).collect();
                Value::Vector(Vector::float32(data))
            } else {
                self.nested(2)
            }
        }

        fn bin_name(&mut self) -> String {
            let len = self.below(16);
            (0..len)
                .map(|_| char::from(b'a' + self.0.byte() % 26))
                .collect()
        }

        pub fn key(&mut self) -> Key {
            let namespace = if self.chance(10) {
                self.text()
            } else {
                "test".to_string()
            };
            let set = match self.below(4) {
                0 => String::new(),
                1 => self.text(),
                _ => "set".to_string(),
            };
            let user_key = match self.below(3) {
                0 => Value::Int(self.int()),
                1 => Value::String(self.text()),
                _ => Value::Blob(self.bytes()),
            };
            Key::new(namespace, set, user_key).unwrap()
        }

        pub fn expression(&mut self) -> Expression {
            match self.below(10) {
                0 => exp::eq(exp::int_bin(self.bin_name()), exp::int_val(self.int())),
                1 => exp::eq(
                    exp::string_bin(self.bin_name()),
                    exp::string_val(self.text()),
                ),
                2 => exp::eq(
                    exp::list_bin(self.bin_name()),
                    exp::list_val(vec![self.nested(1), self.nested(1)]),
                ),
                3 => exp::not(exp::eq(
                    exp::blob_bin(self.bin_name()),
                    exp::blob_val(self.bytes()),
                )),
                4 => exp::lt(exp::float_bin(self.bin_name()), exp::float_val(0.5)),
                5 => {
                    let map: HashMap<Value, Value> = (0..self.small_count())
                        .map(|_| (self.scalar(), self.nested(1)))
                        .collect();
                    exp::eq(exp::map_bin(self.bin_name()), exp::map_val(map))
                }
                6 => exp::lt(exp::ttl(), exp::int_val(self.int())),
                7 => exp::eq(exp::set_name(), exp::string_val(self.text())),
                8 => exp::eq(exp::digest_modulo(3), exp::int_val(1)),
                _ => exp::key_exists(),
            }
        }

        fn filter(&mut self) -> Option<Expression> {
            if self.chance(2) {
                Some(self.expression())
            } else {
                None
            }
        }

        pub fn base_policy(&mut self) -> BasePolicy {
            let read_mode_sc = [
                ReadModeSc::Session,
                ReadModeSc::Linearize,
                ReadModeSc::AllowReplica,
                ReadModeSc::AllowUnavailable,
            ][self.below(4)];
            let read_touch_ttl = match self.below(3) {
                0 => ReadTouchTtl::ServerDefault,
                1 => ReadTouchTtl::DontReset,
                _ => ReadTouchTtl::Percent(self.below(100) as u8 + 1),
            };
            BasePolicy {
                read_mode_sc,
                read_mode_ap: if self.chance(2) {
                    ReadModeAp::One
                } else {
                    ReadModeAp::All
                },
                use_compression: self.chance(2),
                read_touch_ttl,
                filter_expression: self.filter(),
                txn: if self.chance(4) {
                    Some(Arc::new(Txn::new()))
                } else {
                    None
                },
                ..BasePolicy::default()
            }
        }

        fn expiration(&mut self) -> Expiration {
            match self.below(4) {
                0 => Expiration::Seconds(self.0.word() as u32),
                1 => Expiration::NamespaceDefault,
                2 => Expiration::Never,
                _ => Expiration::DontUpdate,
            }
        }

        pub fn write_policy(&mut self) -> WritePolicy {
            WritePolicy {
                base_policy: self.base_policy(),
                record_exists_action: [
                    RecordExistsAction::Update,
                    RecordExistsAction::UpdateOnly,
                    RecordExistsAction::Replace,
                    RecordExistsAction::ReplaceOnly,
                    RecordExistsAction::CreateOnly,
                ][self.below(5)],
                generation_policy: [
                    GenerationPolicy::None,
                    GenerationPolicy::ExpectGenEqual,
                    GenerationPolicy::ExpectGenGreater,
                ][self.below(3)],
                commit_level: if self.chance(2) {
                    CommitLevel::CommitAll
                } else {
                    CommitLevel::CommitMaster
                },
                generation: self.0.word() as u32,
                expiration: self.expiration(),
                send_key: self.chance(2),
                respond_per_each_op: self.chance(2),
                durable_delete: self.chance(2),
                ..WritePolicy::default()
            }
        }

        fn ctx(&mut self) -> Vec<CdtContext> {
            let mut ctx = Path::new();
            for _ in 0..self.below(3) {
                ctx = match self.below(7) {
                    0 => ctx.list_index(self.int()),
                    1 => ctx.list_rank(self.int()),
                    2 => ctx.list_value(self.nested(1)),
                    3 => ctx.map_index(self.int()),
                    4 => ctx.map_rank(self.int()),
                    5 => ctx.map_key(self.scalar()),
                    _ => ctx.map_key_create(self.scalar(), MapOrder::KeyOrdered),
                };
            }
            ctx.build()
        }

        /// An operation of any family; `write` says which half of them.
        pub fn operation(&mut self, write: bool) -> Operation {
            let bin = self.bin_name();
            let list_policy = ListPolicy::default();
            let map_policy = MapPolicy::default();
            let bit_policy = bitwise::BitPolicy::default();
            let hll_policy = hll::HllPolicy::default();
            let values = |gen: &mut Self| {
                let count = gen.small_count();
                (0..count).map(|_| gen.nested(1)).collect::<Vec<Value>>()
            };
            let op = if write {
                match self.below(20) {
                    0 => scalar::put(&Bin::new(bin, self.value())),
                    1 => scalar::add(&Bin::new(bin, Value::Int(self.int()))),
                    2 => scalar::append(&Bin::new(bin, Value::String(self.text()))),
                    3 => scalar::touch(),
                    4 => scalar::delete(),
                    5 => lists::append(&list_policy, bin, self.nested(1)),
                    6 => {
                        // `append_items` panics on an empty list, as its
                        // documentation says.
                        let mut items = values(self);
                        items.push(self.nested(1));
                        lists::append_items(&list_policy, bin, items)
                    }
                    7 => lists::insert(&list_policy, bin, self.int(), self.nested(1)),
                    8 => lists::remove_by_value_list(bin, values(self), ListReturnType::COUNT),
                    9 => lists::create(bin, ListOrderType::Ordered, self.chance(2)),
                    10 => maps::put(&map_policy, bin, self.scalar(), self.nested(1)),
                    11 => maps::remove_by_key_list(bin, values(self), MapReturnType::KEY_VALUE),
                    12 => bitwise::insert(bin, self.int(), Value::Blob(self.bytes()), &bit_policy),
                    13 => bitwise::set(
                        bin,
                        self.int(),
                        self.int(),
                        Value::Blob(self.bytes()),
                        &bit_policy,
                    ),
                    14 => hll::add(&hll_policy, bin, values(self)),
                    15 => string::upper(&StringPolicy::default(), bin),
                    16 => string::insert(&StringPolicy::default(), bin, self.int(), self.text()),
                    17 => write_exp(bin, self.expression(), ExpWriteFlags::DEFAULT),
                    18 => path::remove(bin, &self.ctx()),
                    _ => hll::init(&hll_policy, bin, self.int()),
                }
            } else {
                match self.below(15) {
                    0 => scalar::get(),
                    1 => scalar::get_header(),
                    2 => scalar::get_bin(bin),
                    3 => lists::size(bin),
                    4 => lists::get_by_index(bin, self.int(), ListReturnType::VALUES),
                    5 => maps::size(bin),
                    6 => maps::get_by_key(bin, self.scalar(), MapReturnType::VALUE),
                    7 => bitwise::get(bin, self.int(), self.int()),
                    8 => hll::get_count(bin),
                    9 => string::strlen(bin),
                    10 => string::substr(bin, self.int(), self.int()),
                    11 => string::find(bin, self.text()),
                    12 => read_exp(bin, self.expression(), ExpReadFlags::DEFAULT),
                    13 => path::select_values(bin, &self.ctx()),
                    _ => hll::get_union(bin, values(self)),
                }
            };
            // A context has a meaning only for the collection operations;
            // the encoder takes one for any of them.
            if self.chance(3) {
                op.context(self.ctx())
            } else {
                op
            }
        }

        pub fn operations(&mut self, write: bool) -> Vec<Operation> {
            let count = 1 + self.below(4);
            (0..count)
                .map(|_| {
                    let write = write && self.chance(2);
                    self.operation(write)
                })
                .collect()
        }

        /// Puts a transaction in one of the states a command meets it in:
        /// with or without a version read for `key`, with or without a
        /// monitor record.
        pub fn transact(&mut self, txn: &Txn, key: &Key) {
            if self.chance(2) {
                txn.on_read(key, Some(self.0.word() >> 8));
            }
            if self.chance(2) {
                txn.set_deadline(1 + self.below(1000) as i32);
            }
        }

        fn batch_policy(&mut self) -> BatchPolicy {
            BatchPolicy {
                base_policy: self.base_policy(),
                allow_inline: self.chance(2),
                allow_inline_ssd: self.chance(2),
                respond_all_keys: self.chance(2),
                ..BatchPolicy::default()
            }
        }

        fn batch_row(&mut self, key: Key) -> BatchOperation {
            match self.below(6) {
                0 => {
                    let policy = BatchReadPolicy {
                        filter_expression: self.filter(),
                        ..BatchReadPolicy::default()
                    };
                    let bins = match self.below(3) {
                        0 => Bins::All,
                        1 => Bins::None,
                        _ => Bins::Some(vec![self.bin_name(), self.bin_name()]),
                    };
                    BatchOperation::read(&policy, key, bins)
                }
                1 => BatchOperation::read_ops(
                    &BatchReadPolicy::default(),
                    key,
                    self.operations(false),
                ),
                2 | 3 => {
                    let policy = BatchWritePolicy {
                        filter_expression: self.filter(),
                        send_key: self.chance(2),
                        generation: self.0.word() as u32,
                        expiration: self.expiration(),
                        ..BatchWritePolicy::default()
                    };
                    BatchOperation::write(&policy, key, self.operations(true))
                }
                4 => {
                    let policy = BatchDeletePolicy {
                        filter_expression: self.filter(),
                        send_key: self.chance(2),
                        ..BatchDeletePolicy::default()
                    };
                    BatchOperation::delete(&policy, key)
                }
                _ => {
                    let policy = BatchUdfPolicy {
                        filter_expression: self.filter(),
                        send_key: self.chance(2),
                        ..BatchUdfPolicy::default()
                    };
                    let args: Vec<Value> = (0..self.below(3)).map(|_| self.nested(1)).collect();
                    BatchOperation::udf(&policy, key, self.text(), self.text(), args)
                }
            }
        }
    }

    const ROUNDS: u64 = 3000;

    #[test]
    fn every_single_record_request_adds_up() {
        let mut built = 0;
        for seed in 1..=ROUNDS {
            let mut gen = Gen::new(seed.wrapping_mul(0x9E37_79B9_7F4A_7C15));
            let key = gen.key();
            let policy = gen.write_policy();
            if let Some(txn) = &policy.base_policy.txn {
                gen.transact(txn, &key);
            }
            let read_policy = ReadPolicy {
                base_policy: policy.base_policy.clone(),
            };
            let compress = gen.chance(2);
            let bins: Vec<Bin> = (0..gen.below(4))
                .map(|_| Bin::new(gen.bin_name(), gen.value()))
                .collect();
            let names: Vec<String> = (0..gen.below(4)).map(|_| gen.bin_name()).collect();
            let args: Vec<Value> = (0..gen.below(4)).map(|_| gen.nested(2)).collect();
            let (package, function) = (gen.text(), gen.text());
            let reads = gen.operations(false);
            let writes = gen.operations(true);

            let all = [
                checked("put", seed, compress, |b| {
                    b.set_write(&policy, OperationType::Write, &key, &bins)
                }),
                checked("delete", seed, compress, |b| b.set_delete(&policy, &key)),
                checked("touch", seed, compress, |b| b.set_touch(&policy, &key)),
                checked("exists", seed, compress, |b| b.set_exists(&read_policy, &key)),
                checked("get", seed, compress, |b| {
                    b.set_read(&policy.base_policy, &key, &Bins::All)
                }),
                checked("get header", seed, compress, |b| {
                    b.set_read(&policy.base_policy, &key, &Bins::None)
                }),
                checked("get bins", seed, compress, |b| {
                    b.set_read(&policy.base_policy, &key, &Bins::Some(names.clone()))
                }),
                checked("operate, reads", seed, compress, |b| {
                    b.set_operate(&policy, &key, &reads)
                }),
                checked("operate, writes", seed, compress, |b| {
                    b.set_operate(&policy, &key, &writes)
                }),
                checked("udf", seed, compress, |b| {
                    b.set_udf(&policy, &key, &package, &function, &args)
                }),
            ];
            built += all.iter().flatten().count();
        }
        // Most are built: a test that refuses everything checks nothing.
        assert!(built as u64 > ROUNDS * 8, "{built} requests built");
    }

    #[test]
    fn every_batch_request_adds_up() {
        let mut built = 0;
        for seed in 1..=ROUNDS {
            let mut gen = Gen::new(seed.wrapping_mul(0xD1B5_4A32_D192_ED03));
            let policy = gen.batch_policy();
            let compress = gen.chance(2);
            let count = gen.below(6);
            let mut rows = Vec::new();
            let mut previous: Option<BatchOperation> = None;
            for index in 0..count {
                // Some rows are the row before them under another key, which
                // the encoder writes as a repeat.
                let row = match &previous {
                    Some(row) if gen.chance(3) => row.clone(),
                    _ => {
                        let key = gen.key();
                        gen.batch_row(key)
                    }
                };
                if let Some(txn) = &policy.base_policy.txn {
                    gen.transact(txn, row.key());
                }
                previous = Some(row.clone());
                rows.push((row, index));
            }
            let request = checked("batch", seed, compress, |b| {
                b.set_batch_operate(&policy, &rows)
            });
            if let Some(request) = request {
                built += 1;
                let (_, read) = rows_of(&request)
                    .unwrap_or_else(|fault| panic!("batch rows, seed {seed}: {fault}"));
                assert_eq!(read.len(), rows.len(), "seed {seed}");
                for (at, row) in read.iter().enumerate() {
                    assert_eq!(row.index as usize, at, "seed {seed}");
                    assert_eq!(row.digest, rows[at].0.key().digest(), "seed {seed}");
                }
            }
        }
        assert!(built as u64 > ROUNDS / 2, "{built} batches built");
    }

    #[test]
    fn a_value_that_is_no_bin_value_is_refused() {
        let policy = WritePolicy::default();
        let values = [
            Value::Infinity,
            Value::Wildcard,
            Value::MultiResult(vec![Value::from(1)]),
            Value::KeyValueList(vec![(Value::from(1), Value::from(2))]),
            Value::List(vec![Value::MultiResult(vec![])]),
            Value::List(vec![Value::Unknown(99, vec![1, 2, 3])]),
        ];
        for value in values {
            let bins = [Bin::new("a", value.clone())];
            let request = checked(&format!("put {value:?}"), 0, false, |b| {
                b.set_write(&policy, OperationType::Write, &key(), &bins)
            });
            assert!(request.is_none(), "put took {value:?}");
            let request = checked(&format!("operate put {value:?}"), 0, false, |b| {
                b.set_operate(&policy, &key(), &[scalar::put(&bins[0])])
            });
            assert!(request.is_none(), "operate took {value:?}");
            let request = checked(&format!("udf {value:?}"), 0, false, |b| {
                b.set_udf(&policy, &key(), "p", "f", std::slice::from_ref(&value))
            });
            // Infinity and a wildcard are values inside a list, which the
            // arguments of a UDF are.
            if !matches!(value, Value::Infinity | Value::Wildcard) {
                assert!(request.is_none(), "udf took {value:?}");
            }
        }
    }
}

/// The requests of a query.
mod queries {
    use std::sync::Arc;

    use super::super::QueryDirection;
    use super::checked;
    use super::generated::Gen;
    use crate::policy::{QueryPolicy, WritePolicy};
    use crate::query::{Filter, Statement};
    use crate::{Bins, CollectionIndexType, Key, Value};

    fn statement(gen: &mut Gen, background: bool) -> Statement {
        let bins = match gen.below(3) {
            0 => Bins::All,
            1 => Bins::None,
            _ => Bins::Some(vec!["a".to_string(), "b".to_string()]),
        };
        let key = gen.key();
        let mut statement = Statement::new(key.namespace(), key.set_name(), bins);
        match gen.below(8) {
            0 => statement.set_filter(Filter::equal("a", 7_i64)),
            1 => statement.set_filter(Filter::equal("a", "text")),
            2 => statement.set_filter(Filter::range("a", -5_i64, 900_i64)),
            3 => statement.set_filter(Filter::contains("a", 7_i64, CollectionIndexType::List)),
            4 => statement.set_filter(Filter::geo_within_radius("a", 1.0, 2.0, 3.0)),
            5 => statement.set_filter(Filter::range_by_index("idx", 1_i64, 2_i64)),
            _ => {}
        }
        if gen.chance(3) {
            statement.set_operations(gen.operations(background));
        }
        statement
    }

    #[test]
    fn every_query_request_adds_up() {
        let node = crate::cluster::node::test_node_with_version(crate::Version::new(8, 2, 1, 0));
        let mut built = 0;
        for seed in 1..=2000_u64 {
            let mut gen = Gen::new(seed.wrapping_mul(0x9FB2_1C65_1E98_DF25));
            let background = gen.chance(3);
            let statement = statement(&mut gen, background);
            let compress = gen.chance(2);
            let query_policy = QueryPolicy {
                base_policy: gen.base_policy(),
                records_per_second: gen.below(2) as u32 * 100,
                ..QueryPolicy::default()
            };
            let write_policy: WritePolicy = gen.write_policy();
            let request = checked("query", seed, compress, |b| {
                statement.validate()?;
                let direction = if background {
                    QueryDirection::Background(&write_policy)
                } else {
                    QueryDirection::Foreground(&query_policy)
                };
                b.set_query(direction, &statement, seed, &node, None, None)
            });
            built += usize::from(request.is_some());
        }
        assert!(built > 1000, "{built} queries built");
    }

    /// A query of a node carries the partitions it asks that node for:
    /// whole ones by number, and the ones under way by the digest to
    /// resume after, with the index value beside it when a filter is set.
    #[test]
    fn a_query_carries_its_partitions() {
        use crate::commands::field_type::FieldType;
        use crate::query::{NodePartitions, PartitionTracker};

        let node = Arc::new(crate::cluster::node::test_node_with_version(crate::Version::new(
            8, 2, 1, 0,
        )));
        let policy = QueryPolicy::default();
        for seed in 1..=300_u64 {
            let mut gen = Gen::new(seed.wrapping_mul(0x8CB9_2BA7_2F3D_8DD7));
            let count = 1 + gen.below(40);
            let begin = gen.below(4096 - count);
            let parts = PartitionTracker::init_partitions(begin, count, None);
            let mut np = NodePartitions::new(Arc::clone(&node), count, Arc::clone(&parts), begin);
            let (mut full, mut partial) = (0, 0);
            for index in 0..count {
                let under_way = gen.chance(3);
                if under_way {
                    np.status(index as u16).set_digest(Some([index as u8; 20]));
                    partial += 1;
                } else {
                    full += 1;
                }
                np.add_partition(index as u16, under_way);
            }
            np.record_max = gen.below(2) as u64 * 1000;

            let mut statement = Statement::new("test", "set", Bins::All);
            let filtered = gen.chance(2);
            if filtered {
                statement.set_filter(Filter::range("a", 1_i64, 9_i64));
            }
            let request = checked("query", seed, gen.chance(2), |b| {
                b.set_query(
                    QueryDirection::Foreground(&policy),
                    &statement,
                    seed,
                    &node,
                    Some(&np),
                    None,
                )
            })
            .unwrap();
            let len = |kind| request.field(kind).map_or(0, <[u8]>::len);
            assert_eq!(len(FieldType::PIDArray), full * 2, "seed {seed}");
            assert_eq!(len(FieldType::DigestArray), partial * 20, "seed {seed}");
            let values = if filtered { partial * 8 } else { 0 };
            assert_eq!(len(FieldType::BValArray), values, "seed {seed}");
        }
    }

    /// A partition under way is sent as the digest to resume after. One
    /// that is listed as under way and has no such digest cannot be asked
    /// for: the request is refused. (The size of the digests was counted
    /// from the list and the digests written from the partitions, so the
    /// request said 20 bytes for a digest that was not there.)
    #[test]
    fn a_partition_under_way_with_no_digest_is_refused() {
        use crate::query::{NodePartitions, PartitionTracker};

        let node = Arc::new(crate::cluster::node::test_node_with_version(crate::Version::new(
            8, 2, 1, 0,
        )));
        let policy = QueryPolicy::default();
        let parts = PartitionTracker::init_partitions(0, 3, None);
        let mut np = NodePartitions::new(Arc::clone(&node), 3, Arc::clone(&parts), 0);
        np.status(0).set_digest(Some([1; 20]));
        np.add_partition(0, true);
        np.add_partition(1, true);
        np.add_partition(2, false);
        for filtered in [false, true] {
            let mut statement = Statement::new("test", "set", Bins::All);
            if filtered {
                statement.set_filter(Filter::range("a", 1_i64, 9_i64));
            }
            let request = checked("query", 0, false, |b| {
                b.set_query(QueryDirection::Foreground(&policy), &statement, 1, &node, Some(&np), None)
            });
            assert!(request.is_none(), "filtered {filtered}");
        }
    }

    #[test]
    fn a_key_is_what_names_the_record() {
        use crate::commands::field_type::FieldType;

        // The namespace, the set and the digest of a request are the key's.
        let key = Key::new("test", "set", Value::from(7)).unwrap();
        let request = checked("get", 0, false, |b| {
            b.set_read(&crate::policy::BasePolicy::default(), &key, &Bins::All)
        })
        .unwrap();
        assert_eq!(request.field(FieldType::Namespace), Some(&b"test"[..]));
        assert_eq!(request.field(FieldType::Table), Some(&b"set"[..]));
        assert_eq!(request.field(FieldType::DigestRipe), Some(&key.digest()[..]));
    }
}

/// What the client writes, it reads back as the same value.
mod round_trip {
    use super::generated::Gen;
    use super::Buffer;
    use crate::msgpack::{decoder, encoder};
    use crate::value::bytes_to_particle;
    use crate::Value;

    fn buffer_of(size: usize) -> Buffer {
        let mut buffer = Buffer::new(0);
        buffer.resize_buffer(size).unwrap();
        buffer.reset_offset();
        buffer
    }

    #[test]
    fn a_packed_value_unpacks_to_itself() {
        for seed in 1..=4000_u64 {
            let mut gen = Gen::new(seed.wrapping_mul(0xC2B2_AE3D_27D4_EB4F));
            let value = gen.nested(3);
            let size = encoder::pack_value(&mut None, &value).unwrap();
            let mut buffer = buffer_of(size);
            let written = encoder::pack_value(&mut Some(&mut buffer), &value).unwrap();
            assert_eq!(written, size, "seed {seed}: the size written and the size counted");
            assert_eq!(buffer.data_offset(), size, "seed {seed}: the cursor after the write");

            buffer.reset_offset();
            let read = decoder::unpack_value(&mut buffer)
                .unwrap_or_else(|err| panic!("seed {seed}: {value:?} does not unpack: {err}"));
            assert_eq!(buffer.data_offset(), size, "seed {seed}: the cursor after the read");
            assert_eq!(read, value, "seed {seed}");
        }
    }

    #[test]
    fn a_bin_value_is_read_back_as_itself() {
        for seed in 1..=4000_u64 {
            let mut gen = Gen::new(seed.wrapping_mul(0x1656_67B1_9E37_79F9));
            let value = gen.value();
            let size = value.estimate_size().unwrap();
            let mut buffer = buffer_of(size);
            let written = value.write_to(&mut buffer).unwrap();
            assert_eq!(written, size, "seed {seed}: the size written and the size counted");
            assert_eq!(buffer.data_offset(), size, "seed {seed}: the cursor after the write");

            buffer.reset_offset();
            let particle = value.particle_type().unwrap();
            let read = bytes_to_particle(particle, &mut buffer, size)
                .unwrap_or_else(|err| panic!("seed {seed}: {value:?} is not read back: {err}"));
            assert_eq!(buffer.data_offset(), size, "seed {seed}: the cursor after the read");
            // A bin holds a float in 64 bits whatever width it was given in.
            let expected = match value {
                Value::Float(float) => Value::from(float.as_f64()),
                other => other,
            };
            assert_eq!(read, expected, "seed {seed}");
        }
    }

    /// `Value::Infinity` and `Value::Wildcard` are bounds of a comparison:
    /// the client sends them and the server never returns one, so there is
    /// no reading them back. They are packed in the bytes counted for them.
    #[test]
    fn the_bounds_of_a_comparison_are_packed_in_the_bytes_counted() {
        for value in [Value::Infinity, Value::Wildcard] {
            let list = Value::List(vec![Value::Nil, value]);
            let size = encoder::pack_value(&mut None, &list).unwrap();
            let mut buffer = buffer_of(size);
            let written = encoder::pack_value(&mut Some(&mut buffer), &list).unwrap();
            assert_eq!((written, buffer.data_offset()), (size, size));
        }
    }

    #[test]
    fn every_integer_at_an_edge_of_a_width_unpacks_to_itself() {
        let mut edges = Vec::new();
        for bits in 0..64 {
            let power = 1_i64 << bits;
            for near in [-2, -1, 0, 1, 2] {
                edges.push(power.wrapping_add(near));
                edges.push(power.wrapping_neg().wrapping_add(near));
            }
        }
        edges.extend([i64::MIN, i64::MAX, 0, -1, -32, -33]);
        for value in edges {
            let size = encoder::pack_integer(&mut None, value);
            let mut buffer = buffer_of(size);
            let written = encoder::pack_integer(&mut Some(&mut buffer), value);
            assert_eq!((written, buffer.data_offset()), (size, size), "{value}");
            buffer.reset_offset();
            let read = decoder::unpack_value(&mut buffer).unwrap();
            assert_eq!(read, Value::Int(value), "{value}");
            assert_eq!(buffer.data_offset(), size, "{value}");
        }
    }

    #[test]
    fn a_string_a_blob_a_list_and_a_map_at_an_edge_of_a_header_unpack_to_themselves() {
        for len in [0, 1, 15, 16, 30, 31, 32, 254, 255, 256, 65534, 65535, 65536, 70000] {
            let values = [
                Value::String("s".repeat(len)),
                Value::Blob(vec![9; len]),
                Value::List(vec![Value::Nil; len]),
                Value::OrderedMap((0..len as i64).map(|i| (Value::Int(i), Value::Nil)).collect()),
                Value::SortedMap((0..len as i64).map(|i| (Value::Int(i), Value::Nil)).collect()),
            ];
            for value in values {
                let size = encoder::pack_value(&mut None, &value).unwrap();
                let mut buffer = buffer_of(size);
                let written = encoder::pack_value(&mut Some(&mut buffer), &value).unwrap();
                assert_eq!((written, buffer.data_offset()), (size, size), "length {len}");
                buffer.reset_offset();
                let read = decoder::unpack_value(&mut buffer).unwrap();
                assert_eq!(buffer.data_offset(), size, "length {len}");
                assert!(read == value, "a value of length {len} is not read back");
            }
        }
    }
}
