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
use std::io::Read;
use std::sync::Arc;

use flate2::read::ZlibDecoder;

use crate::cluster::{Cluster, Node};
use crate::commands::buffer::{self, Buffer};
use crate::commands::field_type::FieldType;
use crate::commands::Command;
use crate::commands::ParticleType;
use crate::errors::{Error, ErrorKind, Result};
use crate::net::{BufferedConn, Connection};
use crate::query::{
    NodePartitions, OrderBy, QuerySink, RankValue, RecordQueue, StreamEntry, TopKAccumulator,
    RECORD_BATCH,
};
use crate::value::{bytes_to_particle, FloatValue};
use crate::{Key, Record, ResultCode, Value};
use byteorder::{ByteOrder, NetworkEndian};
use parking_lot::Mutex;
use std::ops::Range;

const TOP_K_DEFAULT_READ_TIMEOUT_MS: u32 = 10_000;

pub struct StreamCommand {
    node: Arc<Node>,
    /// The owning cluster, surfaced via [`Command::cluster`] so the retry loop
    /// can record cluster-wide `exceeded-*` counters for scans/queries.
    cluster: Arc<Cluster>,
    pub(crate) sink: QuerySink,
    /// This node's share of the query, owned outright for the life of the
    /// command. The executor moves it in and takes it back from the join
    /// value, so the single-writer story is checked by the compiler rather
    /// than promised by the protocol.
    node_partitions: NodePartitions,
    /// Announces this stream's end to the sink when the command goes away,
    /// however it goes away. A guard field rather than `impl Drop` on the
    /// command itself, which would forbid moving `node_partitions` back out
    /// at the end.
    _end: EndSignal,
    /// Ranking state of a Top-K query; `None` for a plain query.
    top_k: Option<TopKRows>,
}

/// What a node command needs to rank Top-K rows as they arrive.
///
/// A row is parsed into the scratch fields and offered to the accumulator by
/// its order key; its record is built only if the accumulator retains it. The
/// scratch is reused from row to row, so a row that is not retained allocates
/// nothing for its key or its scalar bins.
struct TopKRows {
    /// Bounded accumulator shared by every node command of the query.
    accumulator: Arc<Mutex<TopKAccumulator>>,
    keys: Arc<[OrderBy]>,
    /// The current row's order key, one value per order-by clause.
    rank: Vec<RankValue>,
    namespace: Vec<u8>,
    set_name: Vec<u8>,
    /// The current row's bin names, back to back.
    names: Vec<u8>,
    /// The current row's non-nil bins: each name's span in `names`, and its value.
    bins: Vec<(Range<usize>, Value)>,
}

impl TopKRows {
    fn new(accumulator: Arc<Mutex<TopKAccumulator>>) -> Self {
        let keys = accumulator.lock().keys();
        TopKRows {
            accumulator,
            rank: vec![RankValue::Nil; keys.len()],
            keys,
            namespace: Vec::new(),
            set_name: Vec::new(),
            names: Vec::new(),
            bins: Vec::new(),
        }
    }

    fn start_row(&mut self) {
        self.rank.fill(RankValue::Nil);
        self.namespace.clear();
        self.set_name.clear();
        self.names.clear();
        self.bins.clear();
    }
}

/// The fixed part of a response row.
struct RowHeader {
    result_code: ResultCode,
    info3: u8,
    generation: u32,
    expiration: u32,
    field_count: usize,
    op_count: usize,
}

/// Signals end-of-stream to the sink on drop.
struct EndSignal(QuerySink);

impl Drop for EndSignal {
    fn drop(&mut self) {
        self.0.signal_end();
    }
}

impl StreamCommand {
    pub fn new(
        node: Arc<Node>,
        sink: QuerySink,
        node_partitions: NodePartitions,
        cluster: Arc<Cluster>,
        top_k_buffer: Option<Arc<Mutex<TopKAccumulator>>>,
    ) -> Self {
        StreamCommand {
            node,
            cluster,
            _end: EndSignal(sink.clone()),
            sink,
            node_partitions,
            top_k: top_k_buffer.map(TopKRows::new),
        }
    }

    /// This node's partition set, for the request buffer.
    pub(crate) const fn node_partitions(&self) -> &NodePartitions {
        &self.node_partitions
    }

    /// Hands the partition set back to the executor once the command is done,
    /// so completion and retry planning can read what this node did. Consumes
    /// the command; the end-of-stream signal fires here.
    pub(crate) fn into_node_partitions(self) -> NodePartitions {
        self.node_partitions
    }

    /// Parses one response row into its record, the partition cursor value
    /// (`bval`) and the row's last-update time (0 when the server sent none),
    /// plus whether the stream continues.
    async fn parse_record(
        &mut self,
        conn: &mut BufferedConn<'_>,
        _size: usize,
    ) -> Result<(Option<Record>, Option<u64>, u64, bool)> {
        let result_code = ResultCode::from(conn.buffer().read_u8(Some(5))?);
        let info3 = conn.buffer().read_u8(Some(3))?;
        if result_code != ResultCode::Ok {
            match result_code {
                ResultCode::KeyNotFoundError | ResultCode::FilteredOut => {
                    return Ok((None, None, 0, false))
                }
                // The node does not serve one partition: the row that ends
                // that partition says so, and the next round asks another
                // node. On any other row, the last one included, it is the
                // failure of the whole request, as in the Java client; taken
                // for the end of the answer it left the query done with the
                // rest of the node's records unread.
                ResultCode::PartitionUnavailable
                    if info3 & buffer::INFO3_PARTITION_DONE != 0 => {}
                _ => {
                    // A start failure's explanation (field 45) rides in this
                    // same record-shaped message, so walk the field section
                    // before giving up on the stream. The caller drains what
                    // follows.
                    conn.buffer().skip(6)?;
                    let _ = conn.buffer().read_u32(None)?; // generation
                    let _ = conn.buffer().read_u32(None)?; // expiration
                    conn.buffer().skip(4)?;
                    let field_count = conn.buffer().read_u16(None)? as usize;
                    let _ = conn.buffer().read_u16(None)?; // op count
                    // A malformed field section must not mask the server's result
                    // code; the caller drains the message by size either way.
                    let error_detail = Self::parse_key_and_version(conn, field_count)
                        .await
                        .ok()
                        .and_then(|(_, _, _, detail)| detail);
                    return Err(Error::server_error(
                        result_code,
                        conn.conn.addr.clone(),
                        error_detail,
                    ));
                }
            }
        }

        // if cmd is the end marker of the response, do not proceed further
        if info3 & buffer::INFO3_LAST == buffer::INFO3_LAST {
            return Ok((None, None, 0, false));
        }

        conn.buffer().skip(6)?;
        let generation = conn.buffer().read_u32(None)?;
        let expiration = conn.buffer().read_u32(None)?;
        conn.buffer().skip(4)?;
        let field_count = conn.buffer().read_u16(None)? as usize; // almost certainly 0
        let op_count = conn.buffer().read_u16(None)? as usize;

        if self.top_k.is_some() {
            let header = RowHeader {
                result_code,
                info3,
                generation,
                expiration,
                field_count,
                op_count,
            };
            let more = self.rank_top_k_row(conn, &header).await?;
            return Ok((None, None, 0, more));
        }

        let fields = Self::parse_key_fields(conn, field_count).await?;
        let (key, bval, last_update_time) = (fields.key, fields.bval, fields.last_update_time);

        // Partition is done, don't go further
        if info3 & buffer::INFO3_PARTITION_DONE != 0 {
            // return Ok((None, true));
            if result_code != ResultCode::Ok {
                self.sink
                    .tracker()
                    .partition_unavailable(&mut self.node_partitions, generation as u16);
            }
            return Ok((None, None, 0, true));
        }

        let mut bins: IndexMap<String, Value> = IndexMap::with_capacity(op_count);

        for _ in 0..op_count {
            conn.read_buffer(8).await?;
            let op_size = conn.buffer().read_u32(None)? as usize;
            conn.buffer().skip(1)?;
            let particle_type = conn.buffer().read_u8(None)?;
            conn.buffer().skip(1)?;
            let name_size = conn.buffer().read_u8(None)? as usize;
            conn.read_buffer(name_size).await?;
            let name: String = conn.buffer().read_str(name_size)?;

            let particle_bytes_size = op_size

                .checked_sub(4 + name_size)

                .ok_or_else(|| Error::bad_response("operation shorter than its header"))?;
            conn.read_buffer(particle_bytes_size).await?;
            let value = bytes_to_particle(particle_type, conn.buffer(), particle_bytes_size)?;

            if !value.is_nil() {
                // For query/scan read with duplicate bin projections will overwrite.
                bins.insert(name, value);
            }
        }

        let record = Record::new(Some(key), bins, None, generation, expiration);
        Ok((Some(record), bval, last_update_time, true))
    }

    /// Parses the rest of a Top-K row and offers it to the accumulator.
    ///
    /// A Top-K row is ranked, not delivered: it is counted but leaves no
    /// resume cursor, so a retried partition is ranked again from the start,
    /// and the accumulator shared by every node deduplicates by digest.
    async fn rank_top_k_row(
        &mut self,
        conn: &mut BufferedConn<'_>,
        header: &RowHeader,
    ) -> Result<bool> {
        let top_k = self
            .top_k
            .as_mut()
            .expect("a Top-K row is ranked only by a Top-K command");
        top_k.start_row();

        let mut digest = [0u8; 20];
        let mut user_key: Option<Value> = None;
        let mut last_update_time = 0;

        for _ in 0..header.field_count {
            let head = conn.take(5).await?;
            let (field_len, field_type) = (NetworkEndian::read_u32(head) as usize, head[4]);
            let data_size = field_len
                .checked_sub(1)
                .ok_or_else(|| Error::bad_response("field shorter than its header"))?;

            if field_type == FieldType::Key as u8 && data_size > 0 {
                conn.read_buffer(data_size).await?;
                let particle_type = conn.buffer().read_u8(None)?;
                user_key = Some(bytes_to_particle(
                    particle_type,
                    conn.buffer(),
                    data_size - 1,
                )?);
                continue;
            }

            let data = conn.take(data_size).await?;
            match field_type {
                x if x == FieldType::DigestRipe as u8 => digest = digest_of(data)?,
                x if x == FieldType::Namespace as u8 => top_k.namespace.extend_from_slice(data),
                x if x == FieldType::Table as u8 => top_k.set_name.extend_from_slice(data),
                x if x == FieldType::Lut as u8 && data_size == 8 => {
                    last_update_time = NetworkEndian::read_u64(data);
                }
                _ => {}
            }
        }

        if header.info3 & buffer::INFO3_PARTITION_DONE != 0 {
            if header.result_code != ResultCode::Ok {
                self.sink
                    .tracker()
                    .partition_unavailable(&mut self.node_partitions, header.generation as u16);
            }
            return Ok(true);
        }

        for _ in 0..header.op_count {
            let head = conn.take(8).await?;
            let op_size = NetworkEndian::read_u32(head) as usize;
            let (particle_type, name_size) = (head[5], head[7] as usize);
            let particle_size = op_size
                .checked_sub(4 + name_size)
                .ok_or_else(|| Error::bad_response("operation shorter than its header"))?;

            let name_start = top_k.names.len();
            top_k.names.extend_from_slice(conn.take(name_size).await?);
            let name = name_start..top_k.names.len();

            let value = match ParticleType::try_from_u8(particle_type) {
                Some(ParticleType::Integer) if particle_size == 8 => {
                    Value::Int(NetworkEndian::read_i64(conn.take(8).await?))
                }
                Some(ParticleType::Float) if particle_size == 8 => {
                    Value::Float(FloatValue::from(NetworkEndian::read_f64(conn.take(8).await?)))
                }
                _ => {
                    conn.read_buffer(particle_size).await?;
                    bytes_to_particle(particle_type, conn.buffer(), particle_size)?
                }
            };

            if !value.is_nil() {
                // A bin projected twice keeps its last value.
                for (rank, key) in top_k.rank.iter_mut().zip(top_k.keys.iter()) {
                    if key.bin_name.as_bytes() == &top_k.names[name.clone()] {
                        *rank = RankValue::from_value(key.order_type, &value);
                    }
                }
                top_k.bins.push((name, value));
            }
        }

        if !self.sink.tracker().allow_record(&mut self.node_partitions) {
            return Ok(true);
        }
        self.node_partitions.record_count += 1;

        let (generation, expiration) = (header.generation, header.expiration);
        let (namespace, set_name) = (&top_k.namespace, &top_k.set_name);
        let (names, row_bins) = (&top_k.names, &mut top_k.bins);
        top_k
            .accumulator
            .lock()
            .offer(digest, &top_k.rank, last_update_time, || {
                let mut bins: IndexMap<String, Value> = IndexMap::with_capacity(row_bins.len());
                for (name, value) in row_bins.drain(..) {
                    bins.insert(std::str::from_utf8(&names[name])?.to_owned(), value);
                }
                let key = Key {
                    namespace: std::str::from_utf8(namespace)?.to_owned(),
                    set_name: std::str::from_utf8(set_name)?.to_owned(),
                    user_key,
                    digest,
                };
                Ok(Record::new(Some(key), bins, None, generation, expiration))
            })?;
        Ok(true)
    }

    /// Hands the accumulated batch to the consumer and counts it against
    /// this node's round.
    ///
    /// Only the *count* is recorded here — it drives the executor's
    /// max-records budget and page-done planning, which reason about what the
    /// server sent this round. The resume *cursor* is deliberately not
    /// touched: it is committed at the consumer edge, record by record, as
    /// the user takes them out — so a stream closed with records still
    /// buffered resumes from the last record the user saw, not the last one
    /// parsed. (A retry round of this same run resumes after the last record
    /// stamped for the channel; that is why the batch is flushed on every
    /// exit of `parse_stream`, failures included: a stamped record must reach
    /// the queue, or the retry would skip it.)
    async fn flush_batch(
        recordset: &RecordQueue,
        node_partitions: &mut NodePartitions,
        batch: &mut Vec<StreamEntry>,
    ) -> Result<()> {
        if batch.is_empty() {
            return Ok(());
        }
        let count = batch.len() as u64;
        recordset.push_batch(std::mem::take(batch)).await?;
        node_partitions.record_count += count;
        Ok(())
    }

    /// Queues what the batch holds before `parse_stream` returns `err`; a
    /// push failure means the consumer is gone, and the original error is
    /// the one worth reporting.
    async fn flush_then_fail(
        &mut self,
        batch: &mut Vec<StreamEntry>,
        err: Error,
    ) -> Result<bool> {
        if let QuerySink::Channel(rs) = &self.sink {
            let _ = Self::flush_batch(rs, &mut self.node_partitions, batch).await;
        }
        Err(err)
    }

    async fn parse_stream(&mut self, conn: &mut BufferedConn<'_>, size: usize) -> Result<bool> {
        // One channel send per RECORD_BATCH records, not per record: the
        // queue-slot handoff and consumer wakeup were the hot path's largest
        // single cost.
        let mut batch: Vec<StreamEntry> = Vec::with_capacity(RECORD_BATCH);

        'outer: while !conn.exhausted() {
            // Read header.
            if let Err(err) = conn
                .read_buffer(buffer::MSG_REMAINING_HEADER_SIZE as usize)
                .await
            {
                debug!("Parse result error: {err}");
                return self.flush_then_fail(&mut batch, err).await;
            }

            let res = self.parse_record(conn, size).await;
            match res {
                Ok((Some(rec), bval, _, _)) => {
                    // No lock on this path: the tracker's record-facing state
                    // is atomics, and the partition set has a single writer —
                    // this command.
                    if !self.sink.tracker().allow_record(&mut self.node_partitions) {
                        continue 'outer;
                    }

                    match &self.sink {
                        QuerySink::Channel(rs) => {
                            // Stamp after the allow gate: rejected records
                            // are neither delivered nor sequenced.
                            let key = rec.key.as_ref().unwrap();
                            let stamp =
                                rs.tracker
                                    .stamp_delivery(key.partition_id(), key.digest, bval);
                            batch.push(StreamEntry {
                                result: Ok(rec),
                                bval,
                                stamp,
                            });
                            if batch.len() >= RECORD_BATCH {
                                Self::flush_batch(rs, &mut self.node_partitions, &mut batch)
                                    .await?;
                            }
                        }
                        QuerySink::Callback(ctx) => {
                            // Inline, C-style: the callback runs here on the
                            // node task and the cursor commits the moment its
                            // future resolves — delivery and commit are
                            // atomic, which is what makes this mode
                            // exactly-once, cancel and resume included.
                            //
                            // The callback may have stopped the query from
                            // the task of another node since this one last
                            // looked: it is not called again. The record is
                            // not delivered and not committed, so a query
                            // from the cursor gives it.
                            if !self.sink.is_active() {
                                return Err(Error::stream_terminated(None));
                            }
                            let key = rec.key.as_ref().unwrap();
                            let (pid, digest) = (key.partition_id(), key.digest);
                            let keep_going = (ctx.callback)(Ok(rec)).await;
                            ctx.tracker.commit_direct(pid, digest, bval);
                            self.node_partitions.record_count += 1;
                            if !keep_going {
                                self.sink.close();
                            }
                            if !self.sink.is_active() {
                                return Err(Error::stream_terminated(None));
                            }
                        }
                    }
                }
                Ok((None, _, _, false)) => {
                    if let QuerySink::Channel(rs) = &self.sink {
                        Self::flush_batch(rs, &mut self.node_partitions, &mut batch).await?;
                    }
                    return Ok(false);
                }
                Ok((None, _, _, true)) => {} // handle partition done
                Err(err) => {
                    // The records parsed so far were stamped as queued, so
                    // queue them: the retry round resumes after them.
                    return self.flush_then_fail(&mut batch, err).await;
                }
            }
        }

        if let QuerySink::Channel(rs) = &self.sink {
            Self::flush_batch(rs, &mut self.node_partitions, &mut batch).await?;
        }
        Ok(true)
    }

    /// Parse key fields from batch/stream response, also extracting record version if present.
    #[allow(clippy::type_complexity)]
    pub async fn parse_key_and_version(
        conn: &mut BufferedConn<'_>,
        field_count: usize,
    ) -> Result<(
        Key,
        Option<u64>,
        Option<u64>,
        Option<Box<crate::ServerErrorDetail>>,
    )> {
        Self::parse_key_fields(conn, field_count)
            .await
            .map(|fields| (fields.key, fields.bval, fields.version, fields.error_detail))
    }

    /// Parses the fields of a batch or stream response row.
    pub async fn parse_key_fields(
        conn: &mut BufferedConn<'_>,
        field_count: usize,
    ) -> Result<RowFields> {
        let mut digest: [u8; 20] = [0; 20];
        let mut namespace: String = String::new();
        let mut set_name: String = String::new();
        let mut orig_key: Option<Value> = None;
        let mut bval = None;
        let mut version = None;
        let mut last_update_time = 0;
        // A failing row carries the server's explanation as a field; without
        // capturing it here the unknown-field arm below would skip it.
        let mut error_detail: Option<Box<crate::ServerErrorDetail>> = None;

        for _ in 0..field_count {
            conn.read_buffer(4).await?;
            let field_len = conn.buffer().read_u32(None)? as usize;
            conn.read_buffer(field_len).await?;
            let field_type = conn.buffer().read_u8(None)?;
            let data_size = field_len
                .checked_sub(1)
                .ok_or_else(|| Error::bad_response("field shorter than its header"))?;

            match field_type {
                x if x == FieldType::DigestRipe as u8 => {
                    digest = digest_of(conn.buffer().read_slice(data_size)?)?;
                }
                x if x == FieldType::Namespace as u8 => {
                    namespace = conn.buffer().read_str(data_size)?;
                }
                x if x == FieldType::Table as u8 => {
                    set_name = conn.buffer().read_str(data_size)?;
                }
                x if x == FieldType::Key as u8 => {
                    let particle_type = conn.buffer().read_u8(None)?;
                    let particle_bytes_size = data_size
                        .checked_sub(1)
                        .ok_or_else(|| Error::bad_response("key field with no type"))?;
                    orig_key = Some(bytes_to_particle(
                        particle_type,
                        conn.buffer(),
                        particle_bytes_size,
                    )?);
                }
                x if x == FieldType::BValArray as u8 => {
                    bval = Some(conn.buffer().read_le_u64(None)?);
                }
                x if x == FieldType::Lut as u8 && data_size == 8 => {
                    last_update_time = conn.buffer().read_u64(None)?;
                }
                x if x == FieldType::RecordVersion as u8 && data_size == 7 => {
                    let buf = conn.buffer();
                    version = Some(Buffer::version_bytes_to_u64(
                        &buf.data_buffer,
                        buf.data_offset(),
                    ));
                    buf.skip(data_size)?;
                }
                x if x == FieldType::ErrorMessage as u8 && data_size > 0 => {
                    let buf = conn.buffer();
                    let start = buf.data_offset();
                    if let Some(slice) = buf.data_buffer.get(start..start + data_size) {
                        error_detail = crate::server_error::parse_error_detail(slice).map(Box::new);
                    }
                    conn.buffer().skip(data_size)?;
                }
                _ => {
                    // Skip unknown field types
                    conn.buffer().skip(data_size)?;
                }
            }
        }

        Ok(RowFields {
            key: Key {
                namespace,
                set_name,
                user_key: orig_key,
                digest,
            },
            bval,
            version,
            last_update_time,
            error_detail,
        })
    }
}

/// The digest a row's digest field holds. A digest is 20 bytes: a field of
/// another length is a corrupt reply, not a digest to cut or to pad, and the
/// row it came with cannot be told from another.
fn digest_of(data: &[u8]) -> Result<[u8; 20]> {
    data.try_into().map_err(|_| {
        Error::bad_response(format!(
            "digest field of {} bytes, a digest is 20",
            data.len()
        ))
    })
}

/// The fields of one batch or stream response row.
pub struct RowFields {
    pub key: Key,
    /// The partition cursor value of a query row.
    pub bval: Option<u64>,
    /// The record version of a transaction read.
    pub version: Option<u64>,
    /// The row's last-update time (field 14), sent on Top-K query rows; 0
    /// when absent.
    pub last_update_time: u64,
    pub error_detail: Option<Box<crate::ServerErrorDetail>>,
}

#[async_trait::async_trait]
impl Command for StreamCommand {
    fn cluster(&self) -> Option<&Cluster> {
        Some(&self.cluster)
    }

    async fn write_timeout(&mut self, conn: &mut Connection) -> Result<()> {
        // Fill the header timeout bytes (22..26) from the partition
        // tracker, exactly like the query wrapper — previously this was
        // `unreachable!()` on the assumption that only `QueryCommand`
        // drives a `StreamCommand`; implementing it here keeps any direct
        // driver from panicking and from sending a zero timeout.
        let tracker = self.sink.tracker();
        conn.buffer.write_timeout(tracker.server_timeout());
        // A Top-K with no timeouts waits at most 10 s per read instead of 30 s.
        if let Some(ms) = top_k_read_timeout(self.top_k.is_some(), tracker.has_no_timeouts()) {
            conn.set_socket_timeout(None, ms);
        }
        Ok(())
    }

    async fn write_buffer(&mut self, conn: &mut Connection) -> Result<()> {
        conn.flush().await
    }

    // The stream command drives its own IO from `execute`; these `Command`
    // hooks are never reached, and answering conservatively costs nothing.
    async fn prepare_buffer(&mut self, _conn: &mut Connection) -> Result<()> {
        Err(Error::client_error(
            "StreamCommand does not use the single-command buffer path",
        ))
    }

    fn get_node(&mut self) -> Result<Arc<Node>> {
        Ok(self.node.clone())
    }

    fn hint(&self) -> u8 {
        0
    }

    fn can_retry(&mut self) -> bool {
        false
    }

    fn can_recover_connection(&mut self) -> bool {
        false
    }

    fn answer_ends_by_the_deadline(&self) -> bool {
        false
    }

    async fn parse_result(&mut self, conn: &mut Connection) -> Result<()> {
        let result = self.parse_replies(conn).await;
        if let Err(e) = &result {
            if top_k_reply_lost(self.top_k.is_some(), e) {
                self.node_partitions.top_k_reply_lost = true;
            }
        }
        result
    }
}

/// The connection read timeout for a Top-K whose socket and total timeouts are both 0.
fn top_k_read_timeout(is_top_k: bool, no_timeouts: bool) -> Option<u32> {
    (is_top_k && no_timeouts).then_some(TOP_K_DEFAULT_READ_TIMEOUT_MS)
}

/// Whether a failed Top-K reply ends the query: the node already ran its scan,
/// so a retry would run it again. Plain queries and scans keep retrying.
fn top_k_reply_lost(is_top_k: bool, err: &Error) -> bool {
    is_top_k && crate::commands::should_retry(err)
}

impl StreamCommand {
    /// Reads the node's reply messages until the last one.
    async fn parse_replies(&mut self, conn: &mut Connection) -> Result<()> {
        let mut status = true;

        while status {
            let mut conn = BufferedConn::new(conn);

            conn.set_limit_header(8)?;
            conn.read_buffer(8).await?;

            let proto = conn.buffer().read_u64(Some(0))?;
            let msg_type = ((proto >> 48) & 0xFF) as u8;
            let size = (proto & 0x0000_FFFF_FFFF_FFFF) as usize;

            if msg_type == buffer::AS_MSG_TYPE_COMPRESSED {
                // Compressed stream response: read compressed payload from the
                // network, then stream-decompress records on demand.
                conn.conn.compressed_stream_body = true;
                conn.bookmark();
                conn.set_limit_body(size)?;

                // Read the 8-byte uncompressed size
                conn.read_buffer(8).await?;
                let uncompressed_size = conn.buffer().read_u64(Some(0))? as usize;
                if uncompressed_size > crate::commands::buffer::MAX_BUFFER_SIZE {
                    return Err(Error::bad_response(format!(
                        "declared uncompressed size {uncompressed_size} exceeds the buffer limit"
                    )));
                }

                // Read all remaining compressed data
                let compressed_len = size
                    .checked_sub(8)
                    .ok_or_else(|| Error::bad_response("compressed reply shorter than its size header"))?;
                conn.read_buffer(compressed_len).await?;
                let compressed_data = conn.buffer().data_buffer[..compressed_len].to_vec();

                // Drain any remaining bytes from the network (should be 0)
                conn.drain(conn.conn.deadline()).await?;

                // All compressed data read from network; clear the flag.
                conn.conn.compressed_stream_body = false;

                // Read only the 8-byte inner proto header to get the message size.
                let mut decoder = ZlibDecoder::new(std::io::Cursor::new(compressed_data));
                let mut proto_buf = [0u8; 8];
                decoder
                    .read_exact(&mut proto_buf)
                    .map_err(|e| Error::client_error(format!("Stream decompression error: {e}")))?;
                let inner_proto = u64::from_be_bytes(proto_buf);
                let inner_size = (inner_proto & 0x0000_FFFF_FFFF_FFFF) as usize;

                status = false;
                if inner_size > 0 {
                    // Stream-decompress the rest on demand (body after the
                    // 8-byte proto header we already consumed).
                    let body_decompressed_size = uncompressed_size
                        .checked_sub(8)
                        .ok_or_else(|| Error::bad_response("uncompressed size shorter than its header"))?;
                    let mut inner_conn =
                        BufferedConn::new_with_decoder(conn.conn, decoder, body_decompressed_size);

                    match self.parse_stream(&mut inner_conn, inner_size).await {
                        Ok(stat) => status = stat,
                        Err(e) if matches!(e.kind(), ErrorKind::Server { .. }) => {
                            inner_conn.drain(inner_conn.conn.deadline()).await?;
                            return Err(e);
                        }
                        Err(e) => return Err(e),
                    }
                    inner_conn.drain(inner_conn.conn.deadline()).await?;
                }
            } else {
                conn.bookmark();

                status = false;
                if size > 0 {
                    conn.set_limit_body(size)?;
                    match self.parse_stream(&mut conn, size).await {
                        Ok(stat) => status = stat,
                        Err(e) if matches!(e.kind(), ErrorKind::Server { .. }) => {
                            conn.drain(conn.conn.deadline()).await?;
                            return Err(e);
                        }
                        Err(e) => {
                            return Err(e);
                        }
                    }
                }
                conn.drain(conn.conn.deadline()).await?;
            }
        }

        Ok(())
    }
}

#[cfg(test)]
mod row_field_tests {
    //! The fields of a row are bytes the server sent: whatever they are, the
    //! parser gives the fields or an error.
    use super::{RowFields, StreamCommand};
    use crate::commands::field_type::FieldType;
    use crate::errors::Result;
    use crate::net::{BufferedConn, Connection};
    use crate::ErrorKind;

    /// One field as it is on the wire: its length, its type, its data.
    fn field(field_type: FieldType, data: &[u8]) -> Vec<u8> {
        let mut bytes = u32::try_from(data.len() + 1).unwrap().to_be_bytes().to_vec();
        bytes.push(field_type as u8);
        bytes.extend_from_slice(data);
        bytes
    }

    async fn parse(reply: &[u8], field_count: usize) -> Result<RowFields> {
        let mut conn = Connection::new(
            &crate::Host::new("127.0.0.1", 0),
            &crate::ClientPolicy::default(),
            None,
        )
        .await?;
        let mut reader = BufferedConn::over(&mut conn, reply);
        StreamCommand::parse_key_fields(&mut reader, field_count).await
    }

    fn is_bad_response(parsed: &Result<RowFields>) -> bool {
        matches!(parsed, Err(e) if matches!(e.kind(), ErrorKind::BadResponse))
    }

    #[aerospike_macro::test]
    async fn the_fields_of_a_row_are_read() {
        let mut reply = field(FieldType::Namespace, b"test");
        reply.extend(field(FieldType::Table, b"users"));
        reply.extend(field(FieldType::DigestRipe, &[7; 20]));
        reply.extend(field(FieldType::BValArray, &5u64.to_le_bytes()));

        let fields = parse(&reply, 4).await.expect("a well-formed row");
        assert_eq!(fields.key.namespace, "test");
        assert_eq!(fields.key.set_name, "users");
        assert_eq!(fields.key.digest, [7; 20]);
        assert_eq!(fields.bval, Some(5));
    }

    /// The fields of a row, damaged in every small way and read with the
    /// count they have and with one more: the fields or an error.
    #[aerospike_macro::test]
    async fn any_fields_are_read_or_refused() {
        let mut key = vec![1];
        key.extend(7i64.to_be_bytes());
        let mut reply = field(FieldType::Namespace, b"test");
        reply.extend(field(FieldType::Table, b"users"));
        reply.extend(field(FieldType::DigestRipe, &[7; 20]));
        reply.extend(field(FieldType::Key, &key));
        reply.extend(field(FieldType::BValArray, &5u64.to_le_bytes()));
        reply.extend(field(FieldType::Lut, &6u64.to_be_bytes()));
        reply.extend(field(FieldType::RecordVersion, &[9, 0, 0, 0, 0, 0, 0]));
        // The server's explanation of a failure: {1: 7}.
        reply.extend(field(FieldType::ErrorMessage, &[0x81, 0x01, 0x07]));
        let fields = parse(&reply, 8).await.expect("the sample is read");
        assert_eq!(fields.key.user_key, Some(crate::Value::Int(7)));
        assert_eq!((fields.last_update_time, fields.version), (6, Some(9)));
        assert_eq!(fields.error_detail.map(|detail| detail.sub_code), Some(7));

        for damaged in crate::mangle::mangled(&reply) {
            for field_count in [8, 9] {
                let _ = parse(&damaged, field_count).await;
            }
        }
    }

    #[aerospike_macro::test]
    async fn a_field_shorter_than_its_header_is_an_error() {
        // A field of no length: the length counts the type byte.
        assert!(is_bad_response(&parse(&[0, 0, 0, 0, FieldType::Namespace as u8], 1).await));
        // A key field with no particle type.
        assert!(is_bad_response(&parse(&field(FieldType::Key, &[]), 1).await));
        // More fields declared than the reply holds.
        assert!(is_bad_response(&parse(&field(FieldType::Namespace, b"test"), 2).await));
    }

    #[aerospike_macro::test]
    async fn a_digest_of_another_length_is_an_error() {
        for len in [0, 1, 19, 21, 40] {
            let reply = field(FieldType::DigestRipe, &vec![7; len]);
            assert!(is_bad_response(&parse(&reply, 1).await), "a digest of {len} bytes");
            // The same rule for a Top-K row, which reads its fields itself.
            assert!(super::digest_of(&vec![7; len]).is_err(), "a digest of {len} bytes");
        }
        assert_eq!(super::digest_of(&[7; 20]).unwrap(), [7; 20]);
    }
}

#[cfg(test)]
mod top_k_reply_lost_tests {
    use super::top_k_reply_lost;
    use crate::errors::Error;
    use crate::ResultCode;

    fn server(rc: ResultCode) -> Error {
        Error::server_error(rc, "node", None)
    }

    #[test]
    fn a_top_k_reply_failure_the_command_loop_would_retry_ends_the_query() {
        for err in [
            Error::timeout("Timeout reading from the network connection"),
            Error::connection("buffered_read: failed to fill whole buffer"),
            server(ResultCode::Timeout),
            server(ResultCode::DeviceOverload),
            server(ResultCode::KeyBusy),
        ] {
            assert!(top_k_reply_lost(true, &err), "{err}");
        }
    }

    #[test]
    fn a_server_rejection_is_not_a_lost_reply() {
        // These already end the query without a retry.
        for rc in [ResultCode::QueryTimeout, ResultCode::FailForbidden, ResultCode::IndexNotFound] {
            assert!(!top_k_reply_lost(true, &server(rc)), "{rc:?}");
        }
    }

    #[test]
    fn a_top_k_with_no_timeouts_reads_for_at_most_10_seconds() {
        assert_eq!(super::top_k_read_timeout(true, true), Some(10_000));
    }

    #[test]
    fn a_top_k_with_a_timeout_or_a_plain_query_keeps_its_read_timeout() {
        assert_eq!(super::top_k_read_timeout(true, false), None, "Top-K with a socket or total timeout");
        assert_eq!(super::top_k_read_timeout(false, true), None, "plain query or scan with 0/0");
        assert_eq!(super::top_k_read_timeout(false, false), None, "plain query or scan with timeouts");
    }

    #[test]
    fn a_plain_query_or_scan_never_loses_its_reply() {
        for err in [
            Error::timeout("t"),
            Error::connection("c"),
            server(ResultCode::Timeout),
            server(ResultCode::QueryTimeout),
        ] {
            assert!(!top_k_reply_lost(false, &err), "{err}");
        }
    }
}
