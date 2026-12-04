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
}
