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

use crate::IndexMap;
use indexmap::map::Entry::{Occupied, Vacant};
use std::sync::Arc;

use crate::cluster::partition::Partition;
use crate::cluster::{Cluster, Node};
use crate::commands::buffer::Buffer;
use crate::commands::{Command, SingleCommand};
use crate::errors::{Error, Result};
use crate::net::Connection;
use crate::policy::{BasePolicy, Policy, ReadPolicy};
use crate::value::bytes_to_particle;
use crate::{Bins, Key, Record, ResultCode, Value};

pub struct ReadCommand<'a> {
    pub single_command: SingleCommand<'a>,
    pub record: Option<Record>,
    policy: &'a BasePolicy,
    bins: Bins,
    /// When true, txn notifications use `on_write` instead of `on_read`.
    pub(crate) is_write: bool,
    /// Skip the per-record `results` Vec alloc on non-operate paths.
    pub(crate) wants_results: bool,
    /// Keep nil answers in `bins`, as the batch parser does. Off for a plain
    /// get or UDF call, whose nil bins carry nothing.
    pub(crate) keep_nil_bins: bool,
}

impl<'a> ReadCommand<'a> {
    /// Tells the transaction of a write in doubt. Only a command that writes
    /// (an operate with a write, a UDF) ends in doubt.
    pub(crate) fn on_in_doubt(&self) {
        if let Some(txn) = &self.policy.txn {
            txn.on_write_in_doubt(self.single_command.key);
        }
    }

    /// Tells the transaction what a reply said about the record, whatever
    /// its result code: the version it came with is verified at the commit.
    fn tell_txn(&self, version: Option<u64>, result_code: ResultCode) {
        if let Some(txn) = &self.policy.txn {
            if self.is_write {
                txn.on_write(self.single_command.key, version, result_code);
            } else {
                txn.on_read(self.single_command.key, version);
            }
        }
    }

    pub fn new(policy: &'a ReadPolicy, cluster: Arc<Cluster>, key: &'a Key, bins: Bins) -> Self {
        let partition = Partition::for_read(
            &cluster,
            key,
            policy.base_policy.replica,
            policy.base_policy.read_mode_sc,
        );
        ReadCommand {
            single_command: SingleCommand::new(cluster, key, partition),
            bins,
            policy: &policy.base_policy,
            record: None,
            is_write: false,
            wants_results: false,
            keep_nil_bins: false,
        }
    }

    pub const fn new_with_partition(
        policy: &'a BasePolicy,
        cluster: Arc<Cluster>,
        key: &'a Key,
        bins: Bins,
        partition: Partition<'a>,
    ) -> Self {
        ReadCommand {
            single_command: SingleCommand::new(cluster, key, partition),
            bins,
            policy,
            record: None,
            is_write: false,
            wants_results: false,
            keep_nil_bins: false,
        }
    }

    pub async fn execute(&mut self) -> Result<()> {
        SingleCommand::execute(self.policy, self).await
    }

    fn parse_record(
        &self,
        conn: &mut Connection,
        op_count: usize,
        field_count: usize,
        generation: u32,
        expiration: u32,
    ) -> Result<(Record, Option<u64>)> {
        let shape = RecordShape {
            op_count,
            field_count,
            generation,
            expiration,
            // Populate `Record.results` when either the calling command forces
            // it (operate paths) OR the policy opts in (`populate_positional_results`).
            // Rust-core users default to off; PAC/PSDK opt in via policy.
            wants_results: self.wants_results || self.policy.populate_positional_results,
            keep_nil_bins: self.keep_nil_bins,
        };
        record_of(&mut conn.buffer, &shape)
    }
}

/// What the header of a reply and the command say of the record in its body.
struct RecordShape {
    op_count: usize,
    field_count: usize,
    generation: u32,
    expiration: u32,
    /// Keep every op's answer by position, in `Record::results`.
    wants_results: bool,
    /// Keep nil answers in `bins`.
    keep_nil_bins: bool,
}

/// The record in the body of a reply, and its version when the server sent
/// one: the fields, then one bin for each operation.
fn record_of(buffer: &mut Buffer, shape: &RecordShape) -> Result<(Record, Option<u64>)> {
    let op_count = shape.op_count;
    {
        let mut bins: IndexMap<String, Value> = IndexMap::with_capacity(op_count);
        let mut results: Option<Vec<Value>> = shape
            .wants_results
            .then(|| Vec::with_capacity(op_count));

        // Parse fields, extracting record version if present (used by MRT).
        let version = buffer.parse_fields_for_version(shape.field_count)?;

        for _ in 0..op_count {
            buffer.ensure(8)?;
            let op_size = buffer.read_u32(None)? as usize;
            buffer.skip(1)?;
            let particle_type = buffer.read_u8(None)?;
            buffer.skip(1)?;
            let name_size = buffer.read_u8(None)? as usize;
            let name: String = buffer.read_str(name_size)?;

            let particle_bytes_size = op_size
                .checked_sub(4 + name_size)
                .ok_or_else(|| Error::bad_response("operation shorter than its header"))?;
            let value = bytes_to_particle(particle_type, buffer, particle_bytes_size)?;

            if let Some(r) = results.as_mut() {
                r.push(value.clone());
            }

            // A reply op with no bin name answers a header op (`touch`,
            // `get_header`): it is an op result, never a bin.
            if name.is_empty() {
                continue;
            }

            // An operate keeps a nil result in the bin view, as the batch parser
            // does, so a bin's MultiResult lines up with its ops; a lone-key
            // batch row (an operate or UDF here) then matches its grouped
            // siblings.
            if shape.keep_nil_bins || !value.is_nil() {
                // list/map operations may return multiple values for the same bin.
                match bins.entry(name) {
                    Vacant(entry) => {
                        entry.insert(value);
                    }
                    Occupied(entry) => match *entry.into_mut() {
                        Value::MultiResult(ref mut list) => list.push(value),
                        ref mut prev => {
                            *prev = Value::MultiResult(vec![prev.clone(), value]);
                        }
                    },
                }
            }
        }

        Ok((
            Record::new(None, bins, results, shape.generation, shape.expiration),
            version,
        ))
    }
}

#[async_trait::async_trait]
impl Command for ReadCommand<'_> {
    fn cluster(&self) -> Option<&Cluster> {
        Some(self.single_command.cluster())
    }

    async fn write_timeout(&mut self, conn: &mut Connection) -> Result<()> {
        conn.buffer.write_timeout(self.policy.server_timeout());
        Ok(())
    }

    async fn write_buffer(&mut self, conn: &mut Connection) -> Result<()> {
        conn.flush().await
    }

    async fn prepare_buffer(&mut self, conn: &mut Connection) -> Result<()> {
        conn.buffer
            .set_read(self.policy, self.single_command.key, &self.bins)
    }

    fn get_node(&mut self) -> Result<Arc<Node>> {
        self.single_command.get_node()
    }

    fn hint(&self) -> u8 {
        self.single_command.hint()
    }

    fn command_type(&self) -> crate::metrics::CommandType {
        if self.bins.is_none() {
            crate::metrics::CommandType::GetHeader
        } else {
            crate::metrics::CommandType::Get
        }
    }

    fn namespace(&self) -> Option<&str> {
        Some(&self.single_command.key.namespace)
    }

    fn can_retry(&mut self) -> bool {
        true
    }

    fn can_recover_connection(&mut self) -> bool {
        true
    }

    fn prepare_retry(&mut self, is_client_timeout: bool) {
        self.single_command.prepare_retry(is_client_timeout);
    }

    async fn parse_result(&mut self, conn: &mut Connection) -> Result<()> {
        if let Err(err) = conn.read_header().await {
            debug!("Parse result error: {err}");
            return Err(err);
        }

        conn.buffer.reset_offset();
        let result_code = conn.buffer.read_u8(Some(13))?;
        let generation = conn.buffer.read_u32(Some(14))?;
        let expiration = conn.buffer.read_u32(Some(18))?;
        let field_count = conn.buffer.read_u16(Some(26))? as usize; // almost certainly 0
        let op_count = conn.buffer.read_u16(Some(28))? as usize;
        let receive_size = conn.buffer.body_size()?;

        // Read remaining message bytes
        if receive_size > 0 {
            if let Err(err) = conn.read_body(receive_size).await {
                debug!("Parse result error: {err}");
                return Err(err);
            }
        }

        let rc = ResultCode::from(result_code);
        match rc {
            ResultCode::Ok => {
                let (record, version) = if self.bins.is_none() {
                    let version = conn.buffer.parse_fields_for_version(field_count)?;
                    (
                        Record::new(None, IndexMap::new(), None, generation, expiration),
                        version,
                    )
                } else {
                    self.parse_record(conn, op_count, field_count, generation, expiration)?
                };

                self.tell_txn(version, rc);

                self.record = Some(record);
                Ok(())
            }
            ResultCode::UdfBadResponse => {
                // record bin "FAILURE" contains details about the UDF error
                let (record, version) =
                    self.parse_record(conn, op_count, field_count, generation, expiration)?;
                self.tell_txn(version, rc);
                let reason = record
                    .bins
                    .get("FAILURE")
                    .map_or_else(|| String::from("UDF Error"), ToString::to_string);
                Err(Error::udf_bad_response(reason))
            }
            rc => {
                // Walk the response fields on the error path too, so any
                // extended server error detail is surfaced (the server may
                // attach it to KEY_NOT_FOUND / FILTERED_OUT responses).
                let parsed = conn.buffer.parse_response_fields(field_count);
                // "Not found" and "filtered out" come with the version of
                // the record in a transaction, and so does a write refused
                // for what the record is: the commit has to verify it.
                self.tell_txn(parsed.version, rc);
                Err(Error::server_error(rc, conn.addr.clone(), parsed.error_detail))
            }
        }
    }
}

#[cfg(test)]
mod record_tests {
    //! The body of a reply is bytes the server sent: whatever they are, the
    //! parser gives the record they hold or an error.
    use super::{record_of, RecordShape};
    use crate::commands::buffer::Buffer;
    use crate::errors::Result;
    use crate::{ErrorKind, Record, Value};

    /// One field as it is on the wire, with the length given, right or wrong.
    fn field(len: u32, field_type: u8, data: &[u8]) -> Vec<u8> {
        let mut bytes = len.to_be_bytes().to_vec();
        bytes.push(field_type);
        bytes.extend_from_slice(data);
        bytes
    }

    /// One operation that answers with the integer `value` in the bin `name`.
    fn int_bin(name: &str, value: i64) -> Vec<u8> {
        let size = u32::try_from(4 + name.len() + 8).unwrap();
        let mut bytes = size.to_be_bytes().to_vec();
        bytes.extend([1, 1, 0, u8::try_from(name.len()).unwrap()]);
        bytes.extend_from_slice(name.as_bytes());
        bytes.extend_from_slice(&value.to_be_bytes());
        bytes
    }

    fn parse(body: &[u8], field_count: usize, op_count: usize) -> Result<(Record, Option<u64>)> {
        let mut buffer = Buffer::new(0);
        buffer.data_buffer = body.to_vec();
        buffer.data_offset = 0;
        let shape = RecordShape {
            op_count,
            field_count,
            generation: 3,
            expiration: 0,
            wants_results: true,
            keep_nil_bins: false,
        };
        record_of(&mut buffer, &shape)
    }

    #[test]
    fn the_record_follows_its_fields() {
        // A record version of 7 bytes, then two bins.
        let mut body = field(8, 3, &[9, 0, 0, 0, 0, 0, 0]);
        body.extend(int_bin("a", 1));
        body.extend(int_bin("b", -2));
        let (record, version) = parse(&body, 1, 2).expect("a well-formed body");
        assert_eq!(version, Some(9));
        assert_eq!(record.bins.get("a"), Some(&Value::Int(1)));
        assert_eq!(record.bins.get("b"), Some(&Value::Int(-2)));
        assert_eq!(record.generation, 3);
    }

    /// One operation that answers with a particle of `ptype` in the bin `name`.
    fn bin(name: &str, ptype: u8, data: &[u8]) -> Vec<u8> {
        let size = u32::try_from(4 + name.len() + data.len()).unwrap();
        let mut bytes = size.to_be_bytes().to_vec();
        bytes.extend([1, ptype, 0, u8::try_from(name.len()).unwrap()]);
        bytes.extend_from_slice(name.as_bytes());
        bytes.extend_from_slice(data);
        bytes
    }

    /// A body of fields and bins, damaged in every small way and read with
    /// the counts it has, with fewer and with more: a record or an error.
    #[test]
    fn any_body_is_a_record_or_an_error() {
        // A record version, a field the client skips, then a number, a
        // string, the same bin again and a list.
        let mut body = field(8, 3, &[9, 0, 0, 0, 0, 0, 0]);
        body.extend(field(3, 200, &[1, 2]));
        body.extend(int_bin("a", 1));
        body.extend(bin("b", 3, b"text"));
        body.extend(int_bin("a", 2));
        body.extend(bin("c", 20, &[0x92, 0x01, 0xa2, 0x03, b'x']));
        let (record, version) = parse(&body, 2, 4).expect("the sample is read");
        assert_eq!(version, Some(9));
        assert_eq!(
            record.bins.get("a"),
            Some(&Value::MultiResult(vec![Value::Int(1), Value::Int(2)]))
        );
        assert_eq!(record.results.map(|results| results.len()), Some(4));

        for reply in crate::mangle::mangled(&body) {
            for (field_count, op_count) in [(2, 4), (0, 4), (2, 0), (3, 5), (65535, 65535)] {
                let _ = parse(&reply, field_count, op_count);
            }
        }
    }

    /// The bins are read from where the fields end. A field that is not all
    /// there leaves no such place: the reply is refused, and no record is
    /// made of whatever bytes follow.
    #[test]
    fn a_record_after_a_field_that_is_not_all_there_is_refused() {
        // A field of no length, then a well-formed bin.
        let mut no_length = field(0, 3, &[]);
        no_length.extend(int_bin("a", 1));
        // A field that says it is longer than the reply, whose data reads as
        // a bin.
        let mut too_long = field(1000, 3, &[]);
        too_long.extend(int_bin("a", 1));

        for body in [no_length, too_long] {
            let parsed = parse(&body, 1, 1);
            assert!(
                matches!(&parsed, Err(e) if matches!(e.kind(), ErrorKind::BadResponse)),
                "{parsed:?}"
            );
        }
    }
}
