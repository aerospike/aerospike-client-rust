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

use std::io::Write;
use std::str;

use byteorder::{ByteOrder, LittleEndian, NetworkEndian};
use flate2::write::ZlibEncoder;
use flate2::Compression;

use std::sync::Arc;

use crate::batch::{BatchOp, BatchOperation};
use crate::cluster::Node;
use crate::commands::field_type::FieldType;
use crate::commands::BatchAttr;
use crate::errors::{Error, Result};
use crate::expressions::Expression;
use crate::msgpack::encoder;
use crate::operations::{Operation, OperationBin, OperationData, OperationType};
use crate::policy::{
    BasePolicy, BatchPolicy, CommitLevel, GenerationPolicy, Policy, QueryDuration, QueryPolicy,
    ReadModeAp, ReadModeSc, ReadPolicy, RecordExistsAction, WritePolicy,
};
use crate::query::NodePartitions;
use crate::txn::Txn;
use crate::{Bin, Bins, CollectionIndexType, Key, Statement, Value};

/// Direction of a `set_query` call: foreground reads with a `QueryPolicy`,
/// or background writes (ops or UDF) with a `WritePolicy`.
pub enum QueryDirection<'a> {
    Foreground(&'a QueryPolicy),
    Background(&'a WritePolicy),
}

impl QueryDirection<'_> {
    const fn is_background(&self) -> bool {
        matches!(self, QueryDirection::Background(_))
    }

    const fn base_policy(&self) -> &BasePolicy {
        match self {
            QueryDirection::Foreground(p) => &p.base_policy,
            QueryDirection::Background(p) => &p.base_policy,
        }
    }

    fn socket_timeout(&self) -> u32 {
        match self {
            QueryDirection::Foreground(p) => p.socket_timeout(),
            QueryDirection::Background(p) => p.socket_timeout(),
        }
    }

    const fn filter_expression(&self) -> Option<&Expression> {
        match self {
            QueryDirection::Foreground(p) => p.filter_expression(),
            QueryDirection::Background(p) => p.filter_expression(),
        }
    }

    const fn records_per_second(&self) -> u32 {
        match self {
            QueryDirection::Foreground(p) => p.records_per_second,
            QueryDirection::Background(p) => p.records_per_second,
        }
    }
}

// Contains a read operation.
pub const INFO1_READ: u8 = 1;

// Get all bins.
pub const INFO1_GET_ALL: u8 = 1 << 1;

// Short query.
pub const INFO1_SHORT_QUERY: u8 = 1 << 2;

// Batch read or exists.
pub const INFO1_BATCH: u8 = 1 << 3;

// Operation is being performed by XDR.
pub const INFO1_XDR: u8 = 1 << 4;

// Do not read the bins
pub const INFO1_NOBINDATA: u8 = 1 << 5;

// Involve all replicas in read operation.
pub const INFO1_READ_MODE_AP_ALL: u8 = 1 << 6;

// Tell server to compress its response.
pub const INFO1_COMPRESS_RESPONSE: u8 = 1 << 7;

// Create or update record
pub const INFO2_WRITE: u8 = 1;

// Fling a record into the belly of Moloch.
pub const INFO2_DELETE: u8 = 1 << 1;

// Update if expected generation == old.
pub const INFO2_GENERATION: u8 = 1 << 2;

// Update if new generation >= old, good for restore.
pub const INFO2_GENERATION_GT: u8 = 1 << 3;

// Transaction resulting in record deletion leaves tombstone (Enterprise only).
pub const INFO2_DURABLE_DELETE: u8 = 1 << 4;

// Create only. Fail if record already exists.
pub const INFO2_CREATE_ONLY: u8 = 1 << 5;

// Create only. Fail if record already exists.
pub const INFO2_RELAX_AP_LONG_QUERY: u8 = 1 << 6;

// Return a result for every operation.
pub const INFO2_RESPOND_ALL_OPS: u8 = 1 << 7;

// This is the last of a multi-part message.
pub const INFO3_LAST: u8 = 1;

// Commit to master only before declaring success.
pub const INFO3_COMMIT_MASTER: u8 = 1 << 1;

// Partition is complete response in scan.
pub const INFO3_PARTITION_DONE: u8 = 1 << 2;

// Update only. Merge bins.
pub const INFO3_UPDATE_ONLY: u8 = 1 << 3;

// Create or completely replace record.
pub const INFO3_CREATE_OR_REPLACE: u8 = 1 << 4;

// Completely replace existing record only.
pub const INFO3_REPLACE_ONLY: u8 = 1 << 5;
// SC read type bit.
pub const INFO3_SC_READ_TYPE: u8 = 1 << 6;
// SC read relax bit.
pub const INFO3_SC_READ_RELAX: u8 = 1 << 7;

// pub(crate) const BATCH_MSG_READ: u8 = 0x0;
pub const BATCH_MSG_REPEAT: u8 = 0x1;
pub const BATCH_MSG_INFO: u8 = 0x2;
pub const BATCH_MSG_GEN: u8 = 0x4;
pub const BATCH_MSG_TTL: u8 = 0x8;
pub const BATCH_MSG_INFO4: u8 = 0x10;

// INFO4 flags for Multi-Record Transactions (MRT).
/// Verify read operation for MRT commit.
pub const INFO4_MRT_VERIFY_READ: u8 = 1;
/// Roll forward (commit) MRT.
pub const INFO4_MRT_ROLL_FORWARD: u8 = 1 << 1;
/// Roll back (abort) MRT.
pub const INFO4_MRT_ROLL_BACK: u8 = 1 << 2;
/// Apply operation on locking only (no data modification).
pub const INFO4_MRT_ON_LOCKING_ONLY: u8 = 1 << 4;

/// INFO4 bit shift for the error-detail verbosity level (bits 5-6).
pub const INFO4_ERROR_VERBOSITY_SHIFT: u8 = 5;
/// INFO4 mask for the error-detail verbosity level (bits 5-6).
pub const INFO4_ERROR_VERBOSITY_MASK: u8 = 0x60;

/// Pack the error-detail verbosity level into its INFO4 bits (5-6).
pub const fn error_verbosity_bits(verbosity: u8) -> u8 {
    (verbosity << INFO4_ERROR_VERBOSITY_SHIFT) & INFO4_ERROR_VERBOSITY_MASK
}

pub const MSG_TOTAL_HEADER_SIZE: u8 = 30;
pub const FIELD_HEADER_SIZE: u8 = 5;
pub const OPERATION_HEADER_SIZE: u8 = 8;
pub const MSG_REMAINING_HEADER_SIZE: u8 = 22;
const DIGEST_SIZE: u8 = 20;
const CL_MSG_VERSION: u8 = 2;
const AS_MSG_TYPE: u8 = 3;
pub const AS_MSG_TYPE_COMPRESSED: u8 = 4;

/// Default minimum message size to trigger compression — used when no
/// per-policy threshold has been set on a `Buffer`.
pub const DEFAULT_COMPRESS_THRESHOLD: usize = 128;

// MAX_BUFFER_SIZE protects against allocating massive memory blocks
// for buffers. Tweak this number if you are returning a lot of
// LDT elements in your queries.
pub const MAX_BUFFER_SIZE: usize = 120 * 1024 * 1024 + 8; // 120 MB + header

/// Result of walking a response's field section: the record version (for MRT
/// bookkeeping) and any extended server-supplied error detail.
#[derive(Default)]
pub struct ParsedFields {
    pub version: Option<u64>,
    pub error_detail: Option<Box<crate::ServerErrorDetail>>,
}

/// Initial capacity of a (non-pooled) command buffer.
const INITIAL_BUFFER_SIZE: usize = 1024;

/// The capacity to grow a buffer of its own to, for a size that does not
/// fit and is at or under the threshold: twice what it has, as a `Vec`
/// grows, but not past the limit of a buffer of its own. Grown past it, the
/// buffer would be taken for a lease and given up at the next resize, and
/// every command would allocate.
const fn grown_capacity(size: usize, capacity: usize, threshold: usize) -> usize {
    let limit = own_limit(threshold);
    let doubled = capacity.saturating_mul(2);
    let target = if doubled < limit { doubled } else { limit };
    if target < size {
        size
    } else {
        target
    }
}

/// What a resize does with the allocation of a buffer that leases from the
/// pool.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum LeasePlan {
    /// The size does not fit and is above the threshold: take a buffer
    /// from the pool, and give it the one held.
    Lease,
    /// A buffer above the threshold is held for a size at or under it:
    /// give it to the pool and keep a small one.
    GiveBack,
    /// Resize the buffer held.
    Keep,
}

/// The largest capacity of a buffer that is the connection's own. Above it
/// a buffer is a lease. The buffer a connection starts with is its own
/// whatever the threshold.
const fn own_limit(threshold: usize) -> usize {
    if threshold > INITIAL_BUFFER_SIZE {
        threshold
    } else {
        INITIAL_BUFFER_SIZE
    }
}

/// The plan for a resize to `size` of a buffer of `capacity` bytes.
const fn lease_plan(size: usize, capacity: usize, threshold: usize) -> LeasePlan {
    let own = own_limit(threshold);
    if size > capacity && size > threshold {
        LeasePlan::Lease
    } else if capacity > own && size <= threshold {
        LeasePlan::GiveBack
    } else {
        LeasePlan::Keep
    }
}

/// The `N` bytes of `data` that start at `at`, when they are all there.
/// Every fixed-width read of a reply goes through here.
fn bytes_at<const N: usize>(data: &[u8], at: usize) -> Option<[u8; N]> {
    let end = at.checked_add(N)?;
    data.get(at..end)?.try_into().ok()
}

/// The field of `data` that starts at `at`: its type and how many bytes of
/// data it has, when the whole field is there. A field is its length (four
/// bytes), its type and its data, and the length counts the type: a field
/// of length 0 is not a field.
fn field_at(data: &[u8], at: usize) -> Option<(u8, usize)> {
    let len = u32::from_be_bytes(bytes_at(data, at)?) as usize;
    let [field_type] = bytes_at(data, at.checked_add(4)?)?;
    let data_size = len.checked_sub(1)?;
    let end = at.checked_add(5)?.checked_add(data_size)?;
    (end <= data.len()).then_some((field_type, data_size))
}

/// How many bytes of a reply follow its header, from the two numbers the
/// header gives: the size of the message after its first eight bytes (the
/// low 48 bits of `proto`) and the length of the header in that size. A
/// reply that says it is shorter than its own header is not a reply.
fn body_size_of(proto: u64, header_length: u8) -> Option<usize> {
    let size = (proto & 0xFFFF_FFFF_FFFF).checked_sub(u64::from(header_length))?;
    usize::try_from(size).ok()
}

// Holds data buffer for the command
#[derive(Debug, Default)]
#[allow(clippy::struct_field_names)]
pub struct Buffer {
    pub data_buffer: Vec<u8>,
    pub data_offset: usize,
    pub reclaim_threshold: usize,
    /// When set, allocations larger than `reclaim_threshold` are leased
    /// from the owning cluster's [`crate::net::buffer_pool`] and returned
    /// to it when the buffer shrinks back (or is dropped), instead of
    /// being freed with `shrink_to_fit`.
    pool: Option<std::sync::Arc<crate::net::buffer_pool::TieredBufferPool>>,
    /// When compression is enabled, all command data is written starting at this
    /// offset (16), reserving space for the compressed proto header (8 bytes) and
    /// uncompressed size (8 bytes). The pre-padding lets `compress()`
    /// work in-place without copying.
    compress_offset: usize,
    /// Minimum command-buffer size before [`compress`](Self::compress)
    /// actually invokes zlib. Defaults to
    /// [`DEFAULT_COMPRESS_THRESHOLD`] but is configurable via
    /// `BasePolicy.compression_threshold`.
    compress_threshold: usize,
    /// Whether the current command contains a vector.
    has_vector: bool,
    /// The deadline of the transaction of the request being built, by the
    /// id of the transaction: read once, so the pass that adds up the size
    /// of the request and the pass that writes it agree on whether the
    /// deadline field is there.
    txn_deadline: Option<(i64, i32)>,
}

impl Drop for Buffer {
    fn drop(&mut self) {
        // A dying connection donates its leased buffer back to the pool.
        self.release_to_pool();
    }
}

/// Whether an ops projection reads every bin, in which case the server
/// refuses `RESPOND_ALL_OPS`.
fn reads_all_bins(operations: Option<&[Operation]>) -> bool {
    operations.is_some_and(|ops| {
        ops.iter()
            .any(|op| op.op == OperationType::Read && op.bin == OperationBin::All)
    })
}

impl Buffer {
    pub(crate) fn new(reclaim_threshold: usize) -> Self {
        Buffer {
            data_buffer: Vec::with_capacity(INITIAL_BUFFER_SIZE),
            data_offset: 0,
            reclaim_threshold,
            pool: None,
            compress_offset: 0,
            compress_threshold: DEFAULT_COMPRESS_THRESHOLD,
            has_vector: false,
            txn_deadline: None,
        }
    }

    /// A buffer of `len` bytes with nothing written, for a proof of a
    /// writer: built without a resize, which Kani does not finish on.
    #[cfg(kani)]
    pub(crate) fn for_proof(len: usize) -> Self {
        let mut buffer = Buffer::new(usize::MAX);
        buffer.data_buffer = vec![0; len];
        buffer
    }

    /// A buffer that leases its large allocations from the owning
    /// cluster's tiered buffer pool (used by connection buffers when
    /// `ClientPolicy::use_buffer_pool` is enabled).
    pub(crate) fn with_pool(
        reclaim_threshold: usize,
        pool: std::sync::Arc<crate::net::buffer_pool::TieredBufferPool>,
    ) -> Self {
        let mut buffer = Buffer::new(reclaim_threshold);
        buffer.pool = Some(pool);
        buffer
    }

    /// Donate a pooled buffer back when the connection goes away (the
    /// pool ignores buffers that aren't pool-eligible).
    pub(crate) fn release_to_pool(&mut self) {
        if let Some(pool) = &self.pool {
            pool.put(std::mem::take(&mut self.data_buffer));
        }
    }

    /// `size` zero bytes to fill and hand to [`replace_data`](Self::replace_data):
    /// a lease from the pool where [`resize_buffer`](Self::resize_buffer)
    /// would take one.
    pub(crate) fn zeroed(&self, size: usize) -> Vec<u8> {
        match &self.pool {
            Some(pool) if size > self.reclaim_threshold => {
                let mut data = pool.get(size);
                data.resize(size, 0);
                data
            }
            _ => vec![0u8; size],
        }
    }

    /// Makes `data` the buffer's contents. The buffer held before goes back
    /// to the pool, as it does when the buffer shrinks.
    pub(crate) fn replace_data(&mut self, data: Vec<u8>) {
        let old = std::mem::replace(&mut self.data_buffer, data);
        self.recycle(old);
    }

    /// Gives up a buffer taken with [`zeroed`](Self::zeroed) that will not
    /// be used.
    pub(crate) fn recycle(&self, data: Vec<u8>) {
        if let Some(pool) = &self.pool {
            pool.put(data);
        }
    }

    /// Enable or disable compression pre-padding and configure the size
    /// gate. Must be called before `begin()`. When enabled, reserves 16
    /// bytes at the start of the buffer for the compressed message header
    /// and remembers `threshold` so a later [`compress`](Self::compress)
    /// call can short-circuit on small payloads.
    pub(crate) const fn set_compress(&mut self, enabled: bool, threshold: usize) {
        self.compress_offset = if enabled { 16 } else { 0 };
        self.compress_threshold = threshold;
    }

    const fn begin(&mut self) {
        self.data_offset = self.compress_offset + MSG_TOTAL_HEADER_SIZE as usize;
        self.has_vector = false;
        self.txn_deadline = None;
    }

    /// The deadline of `txn` as this request sends it: the first reading
    /// since the request was begun. 0 means the transaction has no monitor
    /// record and the request carries no deadline.
    fn deadline_of(&mut self, txn: &Txn) -> i32 {
        match self.txn_deadline {
            Some((id, deadline)) if id == txn.id() => deadline,
            _ => {
                let deadline = txn.get_deadline();
                self.txn_deadline = Some((txn.id(), deadline));
                deadline
            }
        }
    }

    pub(crate) const fn contains_vector(&self) -> bool {
        self.has_vector
    }

    pub(crate) const fn mark_vector(&mut self) {
        self.has_vector = true;
    }

    pub(crate) fn size_buffer(&mut self) -> Result<()> {
        let offset = self.data_offset;
        self.resize_buffer(offset)
    }

    /// A wire count field is 16 bits wide; refuse a larger count rather than
    /// truncate it into a request the server would misparse.
    pub(crate) fn count_u16(count: usize, what: &str) -> Result<u16> {
        u16::try_from(count).map_err(|_| {
            Error::invalid_argument(format!("too many {what}: {count} (at most {})", u16::MAX))
        })
    }

    /// The length of a bin name as an operation carries it, in one byte.
    /// A bin name is at most 15 bytes, by the server's design, and a longer
    /// one is refused here. Past 255 bytes its length would be cut to that
    /// byte, and the rest of the name read as the operation's value.
    pub(crate) fn bin_name_len(name: &str) -> Result<u8> {
        match u8::try_from(name.len()) {
            Ok(len) if len <= 15 => Ok(len),
            _ => Err(Error::invalid_argument("Bin name is longer than 15 bytes")),
        }
    }

    /// The generation a batch row expects, which the row carries in 16
    /// bits.
    fn batch_generation(generation: u32) -> Result<u16> {
        u16::try_from(generation).map_err(|_| {
            Error::invalid_argument(format!(
                "A batch row carries a generation of at most {}: {generation}",
                u16::MAX
            ))
        })
    }

    /// Room for `more` bytes at the cursor, keeping what is written. For a
    /// writer that does not add up the size of its request first.
    pub(crate) fn reserve(&mut self, more: usize) -> Result<()> {
        let end = self.data_offset.saturating_add(more);
        if end > self.data_buffer.len() {
            self.resize_buffer(end)?;
        }
        Ok(())
    }

    pub(crate) fn resize_buffer(&mut self, size: usize) -> Result<()> {
        // Corrupted data streams can result in a huge length.
        // Do a sanity check here.
        if size > MAX_BUFFER_SIZE {
            return Err(Error::invalid_argument(format!(
                "Invalid size for buffer: {size}"
            )));
        }

        if self.pool.is_some() {
            self.resize_pooled(size);
            return Ok(());
        }

        let mem_size = self.data_buffer.capacity();
        self.data_buffer.resize(size, 0);
        if mem_size > self.reclaim_threshold && size < mem_size {
            self.data_buffer.shrink_to_fit();
        }

        Ok(())
    }

    /// Pool-backed resize: allocations above `reclaim_threshold` are
    /// checked out of the shared tiered pool and handed back once the
    /// buffer shrinks below the threshold again. Between those two points
    /// the capacity is intentionally kept (no `shrink_to_fit` churn while
    /// consecutive large commands run on this connection).
    fn resize_pooled(&mut self, size: usize) {
        let pool = self.pool.as_ref().expect("resize_pooled requires a pool");

        match lease_plan(size, self.data_buffer.capacity(), self.reclaim_threshold) {
            LeasePlan::Lease => {
                // Grow into a pooled buffer, preserving current contents.
                let mut fresh = pool.get(size);
                fresh.extend_from_slice(&self.data_buffer);
                fresh.resize(size, 0);
                let old = std::mem::replace(&mut self.data_buffer, fresh);
                pool.put(old);
            }
            LeasePlan::GiveBack => {
                // Shrunk back below the boundary: return the lease, keep a
                // small connection-owned buffer.
                let keep = size.min(self.data_buffer.len());
                let mut small = Vec::with_capacity(size.max(INITIAL_BUFFER_SIZE));
                small.extend_from_slice(&self.data_buffer[..keep]);
                small.resize(size, 0);
                let old = std::mem::replace(&mut self.data_buffer, small);
                pool.put(old);
            }
            LeasePlan::Keep => {
                let capacity = self.data_buffer.capacity();
                if size > capacity {
                    let target = grown_capacity(size, capacity, self.reclaim_threshold);
                    self.data_buffer
                        .reserve_exact(target - self.data_buffer.len());
                }
                self.data_buffer.resize(size, 0);
            }
        }
    }

    pub(crate) const fn reset_offset(&mut self) {
        // reset data offset
        self.data_offset = 0;
    }

    pub(crate) fn end(&mut self) {
        let proto_offset = self.compress_offset;
        let size = ((self.data_offset - proto_offset - 8) as i64)
            | (i64::from(CL_MSG_VERSION) << 56)
            | (i64::from(AS_MSG_TYPE) << 48);

        // Write proto header at the start of the command data (after any compression pad).
        self.data_offset = proto_offset;
        self.write_u64(size as u64);
    }

    /// Compress the command buffer in-place using zlib.
    ///
    /// Because `begin()` wrote command data starting at `compress_offset` (16),
    /// the first 16 bytes of `data_buffer` are already reserved for the compressed
    /// header. We split the buffer at the command-data boundary and compress from
    /// one region into the other, avoiding any copy or separate allocation.
    ///
    /// Buffer layout (when `compress_offset` == 16):
    ///   `[0 ..16]`                 → space for compressed proto header + uncompressed size
    ///   `[16 .. data_offset]`      → uncompressed command data (source)
    ///
    /// After compression:
    ///   `[0 .. 8]`                 → compressed proto header
    ///   `[8 .. 16]`               → original uncompressed size
    ///   `[16 .. 16+compressed]`   → compressed data
    pub(crate) fn compress(&mut self) -> Result<()> {
        /// zlib misbehaves on very large single writes; feed it in 64 KB chunks.
        const STEP: usize = 64 * 1024;

        let cmd_start = self.compress_offset;
        // After end() is called, data_offset no longer reflects the command length.
        // Use the buffer length instead.
        let cmd_end = self.data_buffer.len();
        let uncompressed_size = cmd_end - cmd_start;

        if uncompressed_size <= self.compress_threshold {
            // Below threshold: shift data to position 0 and skip compression.
            if cmd_start > 0 {
                self.data_buffer.copy_within(cmd_start..cmd_end, 0);
                self.data_offset = uncompressed_size;
                self.data_buffer.truncate(self.data_offset);
            }
            return Ok(());
        }

        // Extend the buffer so there's room for the compressed output after the
        // source data. zlib worst-case expansion is ~0.1% + 13 bytes.
        // Goes through resize_buffer so the growth can come from the
        // buffer pool (keeping the capacity an exact power of two).
        let extra = uncompressed_size / 100 + 64;
        let output_start = cmd_end; // right after the source data
        let output_len = uncompressed_size + extra;
        self.resize_buffer(output_start + output_len)?;

        // Split into non-overlapping source and output regions.
        let compressed_size;
        {
            let (src_region, output_region) = self.data_buffer.split_at_mut(output_start);
            let src = &src_region[cmd_start..cmd_end]; // the uncompressed command data

            let cursor = std::io::Cursor::new(&mut output_region[..output_len]);
            // BEST_SPEED, matching the Java client: request compression is
            // about shrinking large payloads cheaply, not maximum ratio.
            let mut encoder = ZlibEncoder::new(cursor, Compression::fast());

            // Write in 64KB chunks to work around zlib issues (matching Go client behavior).
            let mut pos = 0;
            while pos + STEP < uncompressed_size {
                encoder
                    .write_all(&src[pos..pos + STEP])
                    .map_err(|e| Error::client_error(format!("Compression error: {e}")))?;
                pos += STEP;
            }
            if pos < uncompressed_size {
                encoder
                    .write_all(&src[pos..uncompressed_size])
                    .map_err(|e| Error::client_error(format!("Compression error: {e}")))?;
            }

            let cursor = encoder
                .finish()
                .map_err(|e| Error::client_error(format!("Compression error: {e}")))?;
            compressed_size = cursor.position() as usize;
        }

        // If compression didn't shrink the message (16-byte compressed
        // header included), send it uncompressed — Java parity: the server
        // shouldn't pay inflation cost for zero gain.
        if 16 + compressed_size >= uncompressed_size {
            self.data_buffer.copy_within(cmd_start..cmd_end, 0);
            self.data_offset = uncompressed_size;
            self.data_buffer.truncate(self.data_offset);
            return Ok(());
        }

        // Copy compressed data from the tail into the pre-reserved space at [16..].
        self.data_buffer
            .copy_within(output_start..output_start + compressed_size, 16);

        // Write compressed proto header at [0..8].
        let proto = ((compressed_size + 8) as u64)
            | (u64::from(CL_MSG_VERSION) << 56)
            | (u64::from(AS_MSG_TYPE_COMPRESSED) << 48);
        NetworkEndian::write_u64(&mut self.data_buffer[0..8], proto);

        // Write original uncompressed size at [8..16].
        NetworkEndian::write_u64(&mut self.data_buffer[8..16], uncompressed_size as u64);

        // Truncate to actual compressed message size.
        self.data_offset = 16 + compressed_size;
        self.data_buffer.truncate(self.data_offset);

        Ok(())
    }

    // Writes the command for write operations
    pub(crate) fn set_write(
        &mut self,
        policy: &WritePolicy,
        op_type: OperationType,
        key: &Key,
        bins: &[Bin],
    ) -> Result<()> {
        self.begin();
        let mut field_count = self.estimate_key_size(key, policy.send_key)?;
        let (txn_field_count, version) = self.size_txn(key, policy.base_policy.txn.as_ref(), true);
        field_count += txn_field_count;
        let filter_size = self.estimate_filter_size(policy.filter_expression())?;
        if filter_size > 0 {
            field_count += 1;
        }

        for bin in bins {
            self.estimate_operation_size_for_bin(bin.as_ref())?;
        }

        self.size_buffer()?;
        let bin_count = Self::count_u16(bins.len(), "bins")?;
        self.write_header_write(policy, 0, INFO2_WRITE, field_count, bin_count);
        self.write_key(key, policy.send_key)?;
        self.write_txn(policy.base_policy.txn.as_ref(), version, true);

        if let Some(filter) = policy.filter_expression() {
            self.write_filter_expression(filter, filter_size)?;
        }
        for bin in bins {
            self.write_operation_for_bin(bin.as_ref(), op_type)?;
        }

        self.end();
        Ok(())
    }

    // Writes the command for delete operations
    pub(crate) fn set_delete(&mut self, policy: &WritePolicy, key: &Key) -> Result<()> {
        self.begin();
        let mut field_count = self.estimate_key_size(key, false)?;
        let (txn_field_count, version) = self.size_txn(key, policy.base_policy.txn.as_ref(), true);
        field_count += txn_field_count;
        let filter_size = self.estimate_filter_size(policy.filter_expression())?;
        if filter_size > 0 {
            field_count += 1;
        }

        self.size_buffer()?;
        self.write_header_write(policy, 0, INFO2_WRITE | INFO2_DELETE, field_count, 0);
        self.write_key(key, false)?;
        self.write_txn(policy.base_policy.txn.as_ref(), version, true);

        if let Some(filter) = policy.filter_expression() {
            self.write_filter_expression(filter, filter_size)?;
        }

        self.end();
        Ok(())
    }

    // Writes the command for touch operations
    pub(crate) fn set_touch(&mut self, policy: &WritePolicy, key: &Key) -> Result<()> {
        self.begin();
        let mut field_count = self.estimate_key_size(key, policy.send_key)?;
        let (txn_field_count, version) = self.size_txn(key, policy.base_policy.txn.as_ref(), true);
        field_count += txn_field_count;
        let filter_size = self.estimate_filter_size(policy.filter_expression())?;
        if filter_size > 0 {
            field_count += 1;
        }
        self.estimate_operation_size();
        self.size_buffer()?;
        self.write_header_write(policy, 0, INFO2_WRITE, field_count, 1);
        self.write_key(key, policy.send_key)?;
        self.write_txn(policy.base_policy.txn.as_ref(), version, true);

        if let Some(filter) = policy.filter_expression() {
            self.write_filter_expression(filter, filter_size)?;
        }

        self.write_operation_for_operation_type(OperationType::Touch);
        self.end();
        Ok(())
    }

    // Writes the command for exist operations
    pub(crate) fn set_exists(&mut self, policy: &ReadPolicy, key: &Key) -> Result<()> {
        self.begin();
        let mut field_count = self.estimate_key_size(key, false)?;
        let (txn_field_count, version) = self.size_txn(key, policy.base_policy.txn.as_ref(), false);
        field_count += txn_field_count;
        let filter_size = self.estimate_filter_size(policy.base_policy.filter_expression())?;
        if filter_size > 0 {
            field_count += 1;
        }

        self.size_buffer()?;
        self.write_header(
            &policy.base_policy,
            INFO1_READ | INFO1_NOBINDATA,
            0,
            field_count,
            0,
        );
        self.write_key(key, false)?;
        self.write_txn(policy.base_policy.txn.as_ref(), version, false);

        if let Some(filter) = policy.base_policy.filter_expression() {
            self.write_filter_expression(filter, filter_size)?;
        }

        self.end();
        Ok(())
    }

    // Writes the command for get operations
    pub(crate) fn set_read(&mut self, policy: &BasePolicy, key: &Key, bins: &Bins) -> Result<()> {
        match bins {
            Bins::None => self.set_read_header(policy, key),
            Bins::All => self.set_read_for_key_only(policy, key),
            Bins::Some(ref bin_names) => {
                self.begin();
                let mut field_count = self.estimate_key_size(key, false)?;
                let (txn_field_count, version) = self.size_txn(key, policy.txn.as_ref(), false);
                field_count += txn_field_count;
                let filter_size = self.estimate_filter_size(policy.filter_expression())?;
                if filter_size > 0 {
                    field_count += 1;
                }
                for bin_name in bin_names {
                    self.estimate_operation_size_for_bin_name(bin_name)?;
                }

                self.size_buffer()?;
                let bin_count = Self::count_u16(bin_names.len(), "bins")?;
                self.write_header(policy, INFO1_READ, 0, field_count, bin_count);
                self.write_key(key, false)?;
                self.write_txn(policy.txn.as_ref(), version, false);

                if let Some(filter) = policy.filter_expression() {
                    self.write_filter_expression(filter, filter_size)?;
                }

                for bin_name in bin_names {
                    self.write_operation_for_bin_name(bin_name, OperationType::Read);
                }

                self.end();
                Ok(())
            }
        }
    }

    // Writes the command for getting metadata operations
    pub(crate) fn set_read_header(&mut self, policy: &BasePolicy, key: &Key) -> Result<()> {
        self.begin();
        let mut field_count = self.estimate_key_size(key, false)?;
        let (txn_field_count, version) = self.size_txn(key, policy.txn.as_ref(), false);
        field_count += txn_field_count;
        let filter_size = self.estimate_filter_size(policy.filter_expression())?;
        if filter_size > 0 {
            field_count += 1;
        }

        self.estimate_operation_size_for_bin_name("")?;
        self.size_buffer()?;
        self.write_header(policy, INFO1_READ | INFO1_NOBINDATA, 0, field_count, 1);
        self.write_key(key, false)?;
        self.write_txn(policy.txn.as_ref(), version, false);

        if let Some(filter) = policy.filter_expression() {
            self.write_filter_expression(filter, filter_size)?;
        }

        self.write_operation_for_bin_name("", OperationType::Read);
        self.end();
        Ok(())
    }

    pub(crate) fn set_read_for_key_only(&mut self, policy: &BasePolicy, key: &Key) -> Result<()> {
        self.begin();

        let mut field_count = self.estimate_key_size(key, false)?;
        let (txn_field_count, version) = self.size_txn(key, policy.txn.as_ref(), false);
        field_count += txn_field_count;
        let filter_size = self.estimate_filter_size(policy.filter_expression())?;
        if filter_size > 0 {
            field_count += 1;
        }

        self.size_buffer()?;
        self.write_header(policy, INFO1_READ | INFO1_GET_ALL, 0, field_count, 0);
        self.write_key(key, false)?;
        self.write_txn(policy.txn.as_ref(), version, false);

        if let Some(filter) = policy.filter_expression() {
            self.write_filter_expression(filter, filter_size)?;
        }

        self.end();
        Ok(())
    }

    #[allow(clippy::ref_option)]
    fn write_batch_fields_with_filter(
        &mut self,
        key: &Key,
        filter: &Option<Expression>,
        field_count: usize,
        op_count: usize,
    ) -> Result<()> {
        if let Some(filter) = filter {
            let field_count = field_count + 1;
            self.write_batch_fields(key, field_count, op_count);
            let exp_size = filter.size()?;
            self.write_filter_expression(filter, exp_size)?;
        } else {
            self.write_batch_fields(key, field_count, op_count);
        }
        Ok(())
    }

    #[allow(clippy::ref_option)]
    fn write_batch_fields_reg(
        &mut self,
        key: &Key,
        attr: &BatchAttr,
        filter: &Option<Expression>,
        mut field_count: usize,
        op_count: usize,
    ) -> Result<()> {
        if filter.is_some() {
            field_count += 1;
        }

        if attr.send_key && key.has_value_to_send() {
            field_count += 1;
        }

        self.write_batch_fields(key, field_count, op_count);

        if let Some(filter) = filter {
            let exp_size = filter.size()?;
            self.write_filter_expression(filter, exp_size)?;
        }

        if attr.send_key && key.has_value_to_send() {
            self.write_field_value(key.user_key.as_ref().unwrap(), FieldType::Key)?;
        }
        Ok(())
    }

    fn write_batch_fields(&mut self, key: &Key, field_count: usize, op_count: usize) {
        let field_count = field_count + 2;
        self.write_u16(field_count as u16);
        self.write_u16(op_count as u16);
        self.write_field_string(&key.namespace, FieldType::Namespace);
        self.write_field_string(&key.set_name, FieldType::Table);
    }

    #[allow(clippy::ref_option)]
    fn write_batch_bin_names(
        &mut self,
        key: &Key,
        bin_names: &Vec<String>,
        attr: &BatchAttr,
        filter: &Option<Expression>,
        txn: Option<&Arc<Txn>>,
        ver: Option<u64>,
    ) -> Result<()> {
        self.write_batch_read(key, attr, filter, bin_names.len(), txn, ver)?;

        for bin in bin_names {
            self.write_operation_for_bin_name(bin, OperationType::Read);
        }
        Ok(())
    }

    #[allow(clippy::ref_option)]
    fn write_batch_operations(
        &mut self,
        key: &Key,
        ops: &[Operation],
        attr: &BatchAttr,
        filter: &Option<Expression>,
        txn: Option<&Arc<Txn>>,
        ver: Option<u64>,
    ) -> Result<()> {
        if attr.has_write {
            self.write_batch_write(key, attr, filter, 0, ops.len(), txn, ver)?;
        } else {
            self.write_batch_read(key, attr, filter, ops.len(), txn, ver)?;
        }

        for op in ops {
            self.write_operation_for_operation(op)?;
        }
        Ok(())
    }

    #[allow(clippy::ref_option)]
    fn write_batch_read(
        &mut self,
        key: &Key,
        attr: &BatchAttr,
        filter: &Option<Expression>,
        op_count: usize,
        txn: Option<&Arc<Txn>>,
        ver: Option<u64>,
    ) -> Result<()> {
        // The INFO4 byte carries `txn_attr`: MRT attributes and the
        // error-detail verbosity bits. Emit it whenever either has something to
        // say — gating it on the transaction alone silently dropped the
        // verbosity request, so batch rows never got error detail back.
        if txn.is_some() || attr.txn_attr != 0 {
            self.write_u8(BATCH_MSG_INFO | BATCH_MSG_INFO4 | BATCH_MSG_TTL);
            self.write_u8(attr.read_attr);
            self.write_u8(attr.write_attr);
            self.write_u8(attr.info_attr);
            self.write_u8(attr.txn_attr);
            self.write_u32(attr.expiration);
            if txn.is_some() {
                self.write_batch_fields_txn(key, txn, ver, attr, filter, 0, op_count)
            } else {
                self.write_batch_fields_with_filter(key, filter, 0, op_count)
            }
        } else {
            self.write_u8(BATCH_MSG_INFO | BATCH_MSG_TTL);
            self.write_u8(attr.read_attr);
            self.write_u8(attr.write_attr);
            self.write_u8(attr.info_attr);
            self.write_u32(attr.expiration);
            self.write_batch_fields_with_filter(key, filter, 0, op_count)
        }
    }

    #[allow(clippy::ref_option)]
    fn write_batch_write(
        &mut self,
        key: &Key,
        attr: &BatchAttr,
        filter: &Option<Expression>,
        field_count: usize,
        op_count: usize,
        txn: Option<&Arc<Txn>>,
        ver: Option<u64>,
    ) -> Result<()> {
        // See `write_batch_read`: INFO4 also carries the error-detail verbosity.
        if txn.is_some() || attr.txn_attr != 0 {
            self.write_u8(BATCH_MSG_INFO | BATCH_MSG_INFO4 | BATCH_MSG_GEN | BATCH_MSG_TTL);
            self.write_u8(attr.read_attr);
            self.write_u8(attr.write_attr);
            self.write_u8(attr.info_attr);
            self.write_u8(attr.txn_attr);
            self.write_u16(Self::batch_generation(attr.generation)?);
            self.write_u32(attr.expiration);
            if txn.is_some() {
                self.write_batch_fields_txn(key, txn, ver, attr, filter, field_count, op_count)
            } else {
                self.write_batch_fields_reg(key, attr, filter, field_count, op_count)
            }
        } else {
            self.write_u8(BATCH_MSG_INFO | BATCH_MSG_GEN | BATCH_MSG_TTL);
            self.write_u8(attr.read_attr);
            self.write_u8(attr.write_attr);
            self.write_u8(attr.info_attr);
            self.write_u16(Self::batch_generation(attr.generation)?);
            self.write_u32(attr.expiration);
            self.write_batch_fields_reg(key, attr, filter, field_count, op_count)
        }
    }

    /// Write batch fields including transaction fields (`MRT_ID`, `RECORD_VERSION`, `MRT_DEADLINE`).
    fn write_batch_fields_txn(
        &mut self,
        key: &Key,
        txn: Option<&Arc<Txn>>,
        ver: Option<u64>,
        attr: &BatchAttr,
        filter: &Option<Expression>,
        mut field_count: usize,
        op_count: usize,
    ) -> Result<()> {
        // Account for txn fields
        field_count += 1; // MRT_ID always present

        if ver.is_some() {
            field_count += 1; // RECORD_VERSION
        }

        if let Some(txn) = txn {
            if attr.has_write && self.deadline_of(txn) != 0 {
                field_count += 1; // MRT_DEADLINE
            }
        }

        if filter.is_some() {
            field_count += 1;
        }

        if attr.send_key && key.has_value_to_send() {
            field_count += 1;
        }

        self.write_batch_fields(key, field_count, op_count);

        // Write txn fields
        if let Some(txn) = txn {
            self.write_field_le64(txn.id(), FieldType::MrtId);

            if let Some(ver) = ver {
                self.write_field_version(ver);
            }

            let deadline = self.deadline_of(txn);
            if attr.has_write && deadline != 0 {
                self.write_field_le32(deadline, FieldType::MrtDeadline);
            }
        }

        // Write filter expression
        if let Some(filter) = filter {
            let exp_size = filter.size()?;
            self.write_filter_expression(filter, exp_size)?;
        }

        // Write user key
        if attr.send_key && key.has_value_to_send() {
            self.write_field_value(key.user_key.as_ref().unwrap(), FieldType::Key)?;
        }
        Ok(())
    }

    pub(crate) const fn get_batch_flags(policy: &BatchPolicy) -> u8 {
        // 0x8 instructs the server to return the key-specific error code
        // when an error stops the batch response (Java CLIENT-1720); set
        // unconditionally like the Java client.
        let mut flags: u8 = 0x8;

        if policy.allow_inline {
            flags |= 0x1;
        }

        if policy.allow_inline_ssd {
            flags |= 0x2;
        }

        if policy.respond_all_keys {
            flags |= 0x4;
        }

        flags
    }

    // Writes the command for batch read operations
    pub(crate) fn set_batch_operate(
        &mut self,
        policy: &BatchPolicy,
        batch_ops: &[(BatchOperation, usize)],
    ) -> Result<()> {
        // Multi-record-transaction verify/roll batches are homogeneous and use
        // a per-record layout that differs from read/write, so they get their
        // own encoders. The send/parse machinery is shared with this path.
        match batch_ops.first().map(|(op, _)| &op.kind) {
            Some(BatchOp::TxnVerify { .. }) => return self.set_batch_txn_verify(policy, batch_ops),
            Some(BatchOp::TxnRoll { .. }) => return self.set_batch_txn_roll(policy, batch_ops),
            _ => {}
        }

        self.begin();
        let mut field_count = 1;
        self.data_offset += FIELD_HEADER_SIZE as usize + 5;

        let filter_size = self.estimate_filter_size(policy.filter_expression())?;
        if filter_size > 0 {
            field_count += 1;
        }

        let txn = policy.base_policy.txn.as_ref();

        // Build versions array from txn reads
        let versions: Vec<Option<u64>> = if let Some(txn) = txn {
            batch_ops
                .iter()
                .map(|(batch_op, _)| txn.get_read_version(batch_op.key()))
                .collect()
        } else {
            Vec::new()
        };

        // Whether each row repeats the previous row's header, decided once here
        // and reused by the write loop below. `match_header` is a deep
        // structural comparison — namespace and set strings, the per-record
        // policy including its filter expression, the bin list, every op, and
        // the transaction version — and the two loops each called it for every
        // row, so a batch paid 2N comparisons to answer N questions.
        let mut repeats: Vec<bool> = Vec::with_capacity(batch_ops.len());

        let mut prev: Option<&BatchOperation> = None;
        let mut ver_prev: Option<u64> = None;
        for (i, (batch_op, _)) in batch_ops.iter().enumerate() {
            let ver = versions.get(i).copied().flatten();
            // The digest is always 20 bytes; `key()` would clone two Strings
            // to say so.
            self.data_offset += 20 + 4;
            let repeat = batch_op.match_header(prev, ver, ver_prev);
            repeats.push(repeat);
            if repeat {
                self.data_offset += 1;
            } else {
                // Must write full header and namespace/set/bin names.
                let key = batch_op.key();
                self.data_offset += 12; // header(4) + ttl(4) + field_count(2) + op_count(2) = 12
                self.data_offset += key.namespace.len() + FIELD_HEADER_SIZE as usize;
                self.data_offset += key.set_name.len() + FIELD_HEADER_SIZE as usize;
                self.data_offset += batch_op.size(policy.filter_expression())?; // + HEADER

                // Add txn field sizes
                self.size_txn_batch(txn, ver, batch_op.has_write());
                // ...and the INFO4 byte when verbosity alone requires it
                // (`size_txn_batch` already counts it for transactional rows).
                if txn.is_none()
                    && error_verbosity_bits(policy.base_policy.error_detail_verbosity) != 0
                {
                    self.data_offset += 1;
                }
            }
            prev = Some(batch_op);
            ver_prev = ver;
        }

        self.size_buffer()?;
        self.write_header_batch(&policy.base_policy, field_count);

        if let Some(filter) = policy.filter_expression() {
            self.write_filter_expression(filter, filter_size)?;
        }

        let field_size_offset = self.data_offset;
        let field_type = FieldType::BatchIndex;
        self.write_field_header(0, field_type);
        self.write_u32(batch_ops.len() as u32);
        self.write_u8(Buffer::get_batch_flags(policy));

        let mut attr = BatchAttr::default();
        for (idx, (batch_op, _)) in batch_ops.iter().enumerate() {
            let key = batch_op.key();
            let ver = versions.get(idx).copied().flatten();
            self.write_u32(idx as u32);
            self.write_bytes(&key.digest);
            if repeats[idx] {
                self.write_u8(BATCH_MSG_REPEAT);
            } else {
                match &batch_op.kind {
                    BatchOp::Read {
                        policy: brpolicy,
                        bins,
                        ops,
                    } => {
                        attr.set_batch_read(brpolicy, policy);
                        match (bins, ops) {
                            (Bins::Some(bin_names), Some(ops))
                                if !bin_names.is_empty() && !ops.is_empty() =>
                            {
                                return Err(Error::client_error(
                                    "Can't pass both bin names and operations to BatchReads",
                                ))
                            }
                            (Bins::Some(bin_names), _) if !bin_names.is_empty() => {
                                self.write_batch_bin_names(
                                    key,
                                    bin_names,
                                    &attr,
                                    &attr.filter_expression,
                                    txn,
                                    ver,
                                )?;
                            }
                            (_, Some(ops)) if !ops.is_empty() => {
                                attr.adjust_read(ops);
                                self.write_batch_operations(
                                    key,
                                    ops,
                                    &attr,
                                    &attr.filter_expression,
                                    txn,
                                    ver,
                                )?;
                            }
                            _ => {
                                attr.adjust_read_for_all_bins(matches!(bins, Bins::All));
                                self.write_batch_read(
                                    key,
                                    &attr,
                                    &attr.filter_expression,
                                    0,
                                    txn,
                                    ver,
                                )?;
                            }
                        }
                    }
                    BatchOp::Write {
                        policy: bwpolicy,
                        ops,
                    } => {
                        attr.set_batch_write(bwpolicy, policy);
                        attr.adjust_write(ops);
                        self.write_batch_operations(
                            key,
                            ops,
                            &attr,
                            &attr.filter_expression,
                            txn,
                            ver,
                        )?;
                    }
                    BatchOp::Delete { policy: bdpolicy } => {
                        attr.set_batch_delete(bdpolicy, policy);
                        self.write_batch_write(
                            key,
                            &attr,
                            &attr.filter_expression,
                            0,
                            0,
                            txn,
                            ver,
                        )?;
                    }
                    BatchOp::Udf {
                        policy: bupolicy,
                        package_name,
                        function_name,
                        args,
                    } => {
                        attr.set_batch_udf(bupolicy, policy);
                        self.write_batch_write(
                            key,
                            &attr,
                            &attr.filter_expression,
                            3,
                            0,
                            txn,
                            ver,
                        )?;
                        self.write_field_string(package_name, FieldType::UdfPackageName);
                        self.write_field_string(function_name, FieldType::UdfFunction);
                        self.write_args(args, FieldType::UdfArgList)?;
                    }
                    // Dispatched to dedicated encoders above; never reached here.
                    BatchOp::TxnVerify { .. } | BatchOp::TxnRoll { .. } => {
                        unreachable!("txn verify/roll use their own batch encoders")
                    }
                }
            }
        }

        let field_size = self.data_offset - field_size_offset - 4;
        NetworkEndian::write_u32(
            &mut self.data_buffer[field_size_offset..field_size_offset + 4],
            field_size as u32,
        );

        self.end();
        Ok(())
    }

    /// Encode a batch multi-record-transaction VERIFY command: one record per
    /// key, checking its version. Per-record layout mirrors the Go client's
    /// `setBatchTxnVerifyForOffsets` (`BATCH_MSG_INFO | BATCH_MSG_INFO4`, read +
    /// no-bindata, `INFO3_SC_READ_TYPE`, `INFO4_MRT_VERIFY_READ`, then the
    /// namespace/set fields and the record-version field). All `batch_ops` must
    /// be transaction verify rows ([`BatchOperation::txn_verify`]).
    pub(crate) fn set_batch_txn_verify(
        &mut self,
        policy: &BatchPolicy,
        batch_ops: &[(BatchOperation, usize)],
    ) -> Result<()> {
        self.begin();
        // BATCH_INDEX field header + num_keys(4) + flags(1)
        self.data_offset += FIELD_HEADER_SIZE as usize + 5;

        for (op, _) in batch_ops {
            if let BatchOp::TxnVerify { version } = &op.kind {
                let br = &op.br;
                self.data_offset += br.key.digest.len() + 4; // offset(4) + digest
                self.data_offset += 5; // flags + read + write + info3 + info4
                self.data_offset += 4; // field_count(2) + op_count(2)
                self.data_offset += br.key.namespace.len() + FIELD_HEADER_SIZE as usize;
                self.data_offset += br.key.set_name.len() + FIELD_HEADER_SIZE as usize;
                if version.is_some() {
                    self.data_offset += 7 + FIELD_HEADER_SIZE as usize;
                }
            }
        }

        self.size_buffer()?;
        self.write_header_batch(&policy.base_policy, 1);

        let field_size_offset = self.data_offset;
        self.write_field_header(0, FieldType::BatchIndex);
        self.write_u32(batch_ops.len() as u32);
        self.write_u8(Buffer::get_batch_flags(policy));

        for (idx, (op, _)) in batch_ops.iter().enumerate() {
            if let BatchOp::TxnVerify { version } = &op.kind {
                let key = &op.br.key;
                self.write_u32(idx as u32);
                self.write_bytes(&key.digest);
                self.write_u8(BATCH_MSG_INFO | BATCH_MSG_INFO4);
                self.write_u8(INFO1_READ | INFO1_NOBINDATA);
                self.write_u8(0);
                self.write_u8(INFO3_SC_READ_TYPE);
                self.write_u8(INFO4_MRT_VERIFY_READ);
                let field_count = usize::from(version.is_some());
                self.write_batch_fields(key, field_count, 0);
                if let Some(ver) = version {
                    self.write_field_version(*ver);
                }
            }
        }

        let field_size = self.data_offset - field_size_offset - 4;
        NetworkEndian::write_u32(
            &mut self.data_buffer[field_size_offset..field_size_offset + 4],
            field_size as u32,
        );
        self.end();
        Ok(())
    }

    /// Encode a batch multi-record-transaction ROLL command (forward on commit /
    /// back on abort): one record per written key. Reuses [`write_batch_write`],
    /// whose txn path already emits the `BATCH_MSG_INFO|INFO4|GEN|TTL` header,
    /// durable-delete write attrs, `txn_attr`, and the MRT id/version/deadline
    /// fields — matching the Go client's `setBatchTxnRollForOffsets`. All
    /// `batch_ops` must be transaction roll rows ([`BatchOperation::txn_roll`]).
    pub(crate) fn set_batch_txn_roll(
        &mut self,
        policy: &BatchPolicy,
        batch_ops: &[(BatchOperation, usize)],
    ) -> Result<()> {
        self.begin();
        self.data_offset += FIELD_HEADER_SIZE as usize + 5;

        for (op, _) in batch_ops {
            if let BatchOp::TxnRoll { txn, .. } = &op.kind {
                let key = &op.br.key;
                let ver = txn.get_read_version(key);
                self.data_offset += key.digest.len() + 4;
                self.data_offset += 12; // flags+read+write+info + expiration(4) + fc(2)+oc(2)
                self.data_offset += key.namespace.len() + FIELD_HEADER_SIZE as usize;
                self.data_offset += key.set_name.len() + FIELD_HEADER_SIZE as usize;
                self.data_offset += 2; // generation (u16)
                self.size_txn_batch(Some(txn), ver, true);
            }
        }

        self.size_buffer()?;
        self.write_header_batch(&policy.base_policy, 1);

        let field_size_offset = self.data_offset;
        self.write_field_header(0, FieldType::BatchIndex);
        self.write_u32(batch_ops.len() as u32);
        self.write_u8(Buffer::get_batch_flags(policy));

        let no_filter: Option<Expression> = None;
        for (idx, (op, _)) in batch_ops.iter().enumerate() {
            if let BatchOp::TxnRoll { txn, roll_attr } = &op.kind {
                let key = &op.br.key;
                let ver = txn.get_read_version(key);
                self.write_u32(idx as u32);
                self.write_bytes(&key.digest);
                let attr = BatchAttr {
                    write_attr: INFO2_WRITE | INFO2_RESPOND_ALL_OPS | INFO2_DURABLE_DELETE,
                    txn_attr: *roll_attr,
                    has_write: true,
                    ..BatchAttr::default()
                };
                self.write_batch_write(key, &attr, &no_filter, 0, 0, Some(txn), ver)?;
            }
        }

        let field_size = self.data_offset - field_size_offset - 4;
        NetworkEndian::write_u32(
            &mut self.data_buffer[field_size_offset..field_size_offset + 4],
            field_size as u32,
        );
        self.end();
        Ok(())
    }

    // Writes the command for getting metadata operations
    pub(crate) fn set_operate(
        &mut self,
        policy: &WritePolicy,
        key: &Key,
        operations: &[Operation],
    ) -> Result<()> {
        self.begin();

        let mut read_attr = 0;
        let mut write_attr = 0;
        let mut respond_all_ops = policy.respond_per_each_op;

        for operation in operations {
            let mut is_write = false;
            match *operation {
                Operation {
                    op: OperationType::Read,
                    bin: OperationBin::None,
                    ..
                } => read_attr |= INFO1_READ | INFO1_NOBINDATA,
                Operation {
                    op: OperationType::Read,
                    bin: OperationBin::All,
                    ..
                } => read_attr |= INFO1_READ | INFO1_GET_ALL,
                Operation {
                    op:
                        OperationType::Read
                        | OperationType::CdtRead
                        | OperationType::BitRead
                        | OperationType::HllRead
                        | OperationType::ExpRead
                        | OperationType::StringRead
                        | OperationType::ToString,
                    ..
                } => read_attr |= INFO1_READ,
                _ => {
                    write_attr |= INFO2_WRITE;
                    is_write = true;
                }
            }

            // Every op must contribute exactly one result slot, or the
            // positional index<->op mapping that `Record::ops` documents comes
            // apart. Two kinds of op need RESPOND_ALL_OPS to hold that up:
            //
            // - Any write. A simple write (put, add, append, prepend, touch,
            //   delete) returns nothing of its own, so `get`/`add`/`get` on one
            //   bin answered with two results for three ops and every result
            //   after the write landed in the wrong slot. The batch path has
            //   always asked for this on writes (`BatchAttr::set_batch_write`),
            //   which is why the same op list works there.
            // - Map/bit/HLL/expression/string *reads*, which the server does
            //   not slot individually otherwise. `to_string` carries no op
            //   data, hence the extra op-type check.
            respond_all_ops |= is_write
                || matches!(
                    operation.data,
                    OperationData::CdtMapOp(_)
                        | OperationData::CdtBitOp(_)
                        | OperationData::HLLOp(_)
                        | OperationData::EXPOp(_)
                        | OperationData::StringOp(_)
                )
                || matches!(operation.op, OperationType::ToString);

            self.data_offset += operation.estimate_size()? + OPERATION_HEADER_SIZE as usize;
        }

        // RESPOND_ALL_OPS never makes the command a write on its own; only
        // actual write operations do.
        let has_write = write_attr & INFO2_WRITE != 0;

        // When GET_ALL is specified, RESPOND_ALL_OPS must be disabled.
        if respond_all_ops && read_attr & INFO1_GET_ALL == 0 {
            write_attr |= INFO2_RESPOND_ALL_OPS;
        }
        let mut field_count = self.estimate_key_size(key, policy.send_key && has_write)?;
        let (txn_field_count, version) =
            self.size_txn(key, policy.base_policy.txn.as_ref(), has_write);
        field_count += txn_field_count;
        let filter_size = self.estimate_filter_size(policy.filter_expression())?;
        if filter_size > 0 {
            field_count += 1;
        }
        self.size_buffer()?;

        if has_write {
            self.write_header_read_write(
                policy,
                read_attr,
                write_attr,
                field_count,
                Self::count_u16(operations.len(), "operations")?,
            );
        } else {
            self.write_header(
                &policy.base_policy,
                read_attr,
                write_attr,
                field_count,
                Self::count_u16(operations.len(), "operations")?,
            );
        }
        self.write_key(key, policy.send_key && has_write)?;
        self.write_txn(policy.base_policy.txn.as_ref(), version, has_write);

        if let Some(filter) = policy.filter_expression() {
            self.write_filter_expression(filter, filter_size)?;
        }

        for operation in operations {
            operation.write_to(self)?;
        }
        self.end();
        Ok(())
    }

    pub(crate) fn set_udf(
        &mut self,
        policy: &WritePolicy,
        key: &Key,
        package_name: &str,
        function_name: &str,
        args: &[Value],
    ) -> Result<()> {
        self.begin();

        let mut field_count = self.estimate_key_size(key, policy.send_key)?;
        // A UDF call is a write: it carries the transaction fields a write
        // carries, so the record it changes belongs to the transaction.
        let (txn_field_count, version) = self.size_txn(key, policy.base_policy.txn.as_ref(), true);
        field_count += txn_field_count;
        field_count += self.estimate_udf_size(package_name, function_name, args)? as u16;
        let filter_size = self.estimate_filter_size(policy.filter_expression())?;
        if filter_size > 0 {
            field_count += 1;
        }
        self.size_buffer()?;

        self.write_header_write(policy, 0, INFO2_WRITE, field_count, 0);
        self.write_key(key, policy.send_key)?;
        self.write_txn(policy.base_policy.txn.as_ref(), version, true);

        if let Some(filter) = policy.filter_expression() {
            self.write_filter_expression(filter, filter_size)?;
        }

        self.write_field_string(package_name, FieldType::UdfPackageName);
        self.write_field_string(function_name, FieldType::UdfFunction);
        self.write_args(args, FieldType::UdfArgList)?;
        self.end();
        Ok(())
    }

    /// Build a query/scan/background-query command buffer. Single
    /// entry point for all three forms — direction selects the header
    /// shape and ops-validation rule.
    ///
    /// Requires Aerospike Server >= 6.0.0 (partition queries). Older
    /// servers, which carried query bin names in a dedicated
    /// `QUERY_BINLIST` field instead of as trailing READ ops, are
    /// not supported.
    ///
    /// A Top-K statement writes its order keys (field 46) and limit (field
    /// 47) whatever the node's version: the caller has already failed the
    /// query when a node lacks Top-K support.
    #[allow(clippy::cognitive_complexity)]
    pub(crate) fn set_query(
        &mut self,
        direction: QueryDirection<'_>,
        statement: &Statement,
        task_id: u64,
        node: &Node,
        node_partitions: Option<&NodePartitions>,
        execute_where: Option<&[u8]>,
    ) -> Result<()> {
        let filter = statement.filter();
        let is_background = direction.is_background();
        let supports_ops_ext = node.version().supports_query_ops_projection_ext();
        let records_per_second = direction.records_per_second();
        let socket_timeout = direction.socket_timeout();

        self.begin();

        let mut field_count: u16 = 0;
        let mut filter_size = 0;

        // ---------- estimation: namespace, set, RPS, socket timeout, taskId ----------
        if !statement.namespace.is_empty() {
            self.data_offset += statement.namespace.len() + FIELD_HEADER_SIZE as usize;
            field_count += 1;
        }
        if !statement.set_name.is_empty() {
            self.data_offset += statement.set_name.len() + FIELD_HEADER_SIZE as usize;
            field_count += 1;
        }

        if records_per_second > 0 {
            self.data_offset += 4 + FIELD_HEADER_SIZE as usize;
            field_count += 1;
        }

        // Socket timeout — used by new servers, harmless on old ones.
        self.data_offset += 4 + FIELD_HEADER_SIZE as usize;
        field_count += 1;

        // TaskId.
        self.data_offset += 8 + FIELD_HEADER_SIZE as usize;
        field_count += 1;

        // Top-K fields: the order keys back to back, then the limit. An order
        // key without a limit is sent as it is, for the server to refuse.
        let order_by_size: usize = statement
            .order_by
            .iter()
            .map(|key| 4 + key.bin_name.len())
            .sum();
        if order_by_size > 0 {
            self.data_offset += order_by_size + FIELD_HEADER_SIZE as usize;
            field_count += 1;
        }
        if statement.top_k.is_some() {
            self.data_offset += 4 + FIELD_HEADER_SIZE as usize;
            field_count += 1;
        }

        // ---------- estimation: filter block ----------
        if let Some(filter) = filter {
            let idx_type = filter.collection_index_type;
            if idx_type != CollectionIndexType::Default {
                self.data_offset += 1 + FIELD_HEADER_SIZE as usize;
                field_count += 1;
            }

            filter_size = filter.index_range_field_body_size()?;
            self.data_offset += filter_size + FIELD_HEADER_SIZE as usize;
            field_count += 1;

            if let Some(ref ctx) = filter.context {
                let ctx_size = encoder::pack_ctx_for_index(&mut None, ctx)?;
                self.data_offset += ctx_size + FIELD_HEADER_SIZE as usize;
                field_count += 1;
            }

            if let Some(ref index_name) = filter.index_name {
                if !index_name.is_empty() {
                    self.data_offset += index_name.len() + FIELD_HEADER_SIZE as usize;
                    field_count += 1;
                }
            }

            if let Some(ref exp) = filter.expression {
                let exp_size = exp.pack(&mut None)?;
                self.data_offset += exp_size + FIELD_HEADER_SIZE as usize;
                field_count += 1;
            }
        }

        // ---------- estimation: aggregation / UDF ----------
        if let Some(ref aggregation) = statement.aggregation {
            self.data_offset += 1 + FIELD_HEADER_SIZE as usize; // udf type
            self.data_offset += aggregation.package_name.len() + FIELD_HEADER_SIZE as usize;
            self.data_offset += aggregation.function_name.len() + FIELD_HEADER_SIZE as usize;

            self.estimate_args_size(&aggregation.function_args)?;
            field_count += 4;
        }

        // ---------- estimation: policy filter expression or plan-driven WHERE ----------
        let filter_exp_size = if execute_where.is_some() {
            0
        } else {
            self.estimate_filter_size(direction.filter_expression())?
        };
        if filter_exp_size > 0 {
            field_count += 1;
        }
        if let Some(where_bytes) = execute_where {
            self.data_offset += where_bytes.len() + FIELD_HEADER_SIZE as usize;
            field_count += 1;
        }

        // ---------- estimation: partition tracking + max records ----------
        let parts_full_size = node_partitions.map_or(0, |np| np.parts_full.len() * 2);
        // Where each partial partition resumes, read once: the sizes below
        // and the fields written further down are of the same positions.
        let partial_positions = match node_partitions {
            Some(np) => np
                .parts_partial
                .iter()
                .map(|&index| {
                    let (digest, bval) = np.status(index).resume_position();
                    digest.map(|digest| (digest, bval.unwrap_or(0))).ok_or_else(|| {
                        Error::client_error(format!(
                            "partition {} has no record to resume a query after",
                            np.partition_id(index)
                        ))
                    })
                })
                .collect::<Result<Vec<_>>>()?,
            None => Vec::new(),
        };
        let parts_partial_size = partial_positions.len() * 20;
        let parts_partial_bval_size = match (filter, node_partitions) {
            (Some(_), Some(_)) => partial_positions.len() * 8,
            _ => 0,
        };
        let max_records = node_partitions.map_or(0, |np| np.record_max);

        if parts_full_size > 0 {
            self.data_offset += parts_full_size + FIELD_HEADER_SIZE as usize;
            field_count += 1;
        }
        if parts_partial_size > 0 {
            self.data_offset += parts_partial_size + FIELD_HEADER_SIZE as usize;
            field_count += 1;
        }
        if parts_partial_bval_size > 0 {
            self.data_offset += parts_partial_bval_size + FIELD_HEADER_SIZE as usize;
            field_count += 1;
        }
        if max_records > 0 {
            self.data_offset += 8 + FIELD_HEADER_SIZE as usize;
            field_count += 1;
        }

        // ---------- estimation: operations vs bin-name READ ops ----------
        // Operations and bin names are mutually exclusive; warn (don't
        // error) when both are set, mirroring the Java client.
        let operation_count: u16 = if let Some(ref operations) = statement.operations {
            if matches!(statement.bins, Bins::Some(_)) {
                log::warn!("Operations and bin names are mutually exclusive.");
            }
            for op in operations {
                if is_background {
                    if !op.is_write() {
                        return Err(Error::invalid_argument(
                            "Background query operations must be write-only. Use query for \
                             read-only operations.",
                        ));
                    }
                } else {
                    if op.is_write() {
                        return Err(Error::invalid_argument(
                            "Query operations must be read-only. Use query_operate for \
                             write-only operations.",
                        ));
                    }
                    if !supports_ops_ext && !op.is_basic_read() {
                        return Err(Error::invalid_argument(
                            "Only basic read operations are supported for query operations \
                             projection on server versions prior to 8.1.2.",
                        ));
                    }
                }
                self.data_offset += op.estimate_size()? + OPERATION_HEADER_SIZE as usize;
            }
            Self::count_u16(operations.len(), "operations")?
        } else if let Bins::Some(ref bin_names) = statement.bins {
            for bin_name in bin_names {
                self.estimate_operation_size_for_bin_name(bin_name)?;
            }
            Self::count_u16(bin_names.len(), "bins")?
        } else {
            0
        };

        self.size_buffer()?;

        // ---------- header ----------
        match direction {
            QueryDirection::Background(wpolicy) => {
                self.write_header_write(wpolicy, 0, INFO2_WRITE, field_count, operation_count);
            }
            QueryDirection::Foreground(qpolicy) => {
                let mut info1 = INFO1_READ;
                let mut info2 = 0u8;
                if !qpolicy.include_bin_data || statement.bins.is_none() {
                    info1 |= INFO1_NOBINDATA;
                }
                match qpolicy.expected_duration {
                    QueryDuration::Short => info1 |= INFO1_SHORT_QUERY,
                    QueryDuration::LongRelaxAp => info2 |= INFO2_RELAX_AP_LONG_QUERY,
                    QueryDuration::Long => (),
                }
                // A Top-K query that projects with operations asks for an
                // answer to every op, so a record whose order-by bin is absent
                // still comes back and ranks last instead of being dropped.
                if statement.has_top_k()
                    && operation_count > 0
                    && !reads_all_bins(statement.operations.as_deref())
                {
                    info2 |= INFO2_RESPOND_ALL_OPS;
                }
                self.write_header_read(
                    direction.base_policy(),
                    info1,
                    info2,
                    INFO3_PARTITION_DONE,
                    field_count,
                    operation_count,
                );
            }
        }

        // ---------- write phase ----------
        if !statement.namespace.is_empty() {
            self.write_field_string(&statement.namespace, FieldType::Namespace);
        }
        if !statement.set_name.is_empty() {
            self.write_field_string(&statement.set_name, FieldType::Table);
        }
        if records_per_second > 0 {
            self.write_field_u32(records_per_second, FieldType::RecordsPerSecond);
        }

        self.write_field_header(4, FieldType::SocketTimeout);
        self.write_u32(socket_timeout);

        self.write_field_header(8, FieldType::QueryId);
        self.write_u64(task_id);

        if order_by_size > 0 {
            self.write_field_header(order_by_size, FieldType::OrderBy);
            for key in &statement.order_by {
                self.write_u8(key.order_type as u8);
                self.write_u8(key.direction as u8);
                self.write_u8(0); // Flags: none apply to the supported order-by types.
                self.write_u8(key.bin_name.len() as u8);
                self.write_bytes(key.bin_name.as_bytes());
            }
        }
        if let Some(limit) = statement.top_k {
            self.write_field_u32(limit, FieldType::TopK);
        }

        if let Some(filter) = filter {
            let idx_type = filter.collection_index_type;
            if idx_type != CollectionIndexType::Default {
                self.write_field_header(1, FieldType::IndexType);
                self.write_u8(idx_type as u8);
            }

            self.write_field_header(filter_size, FieldType::IndexRange);
            filter.write_index_range_field(self)?;

            if let Some(ref ctx) = filter.context {
                let ctx_size = encoder::pack_ctx_for_index(&mut None, ctx)?;
                self.write_field_header(ctx_size, FieldType::IndexContext);
                encoder::pack_ctx_for_index(&mut Some(self), ctx)?;
            }

            if let Some(ref index_name) = filter.index_name {
                if !index_name.is_empty() {
                    self.write_field_string(index_name, FieldType::IndexName);
                }
            }

            if let Some(ref exp) = filter.expression {
                let exp_size = exp.pack(&mut None)?;
                self.write_field_header(exp_size, FieldType::IndexExpression);
                exp.pack(&mut Some(self))?;
            }
        }

        // UDF block (foreground LUA aggregation OR background UDF execute).
        if let Some(ref aggregation) = statement.aggregation {
            self.write_field_header(1, FieldType::UdfOp);
            // Java uses the background flag here; foreground LUA
            // aggregation = 1, background UDF execute = 2.
            self.write_u8(if is_background { 2 } else { 1 });

            self.write_field_string(&aggregation.package_name, FieldType::UdfPackageName);
            self.write_field_string(&aggregation.function_name, FieldType::UdfFunction);
            self.write_args(&aggregation.function_args, FieldType::UdfArgList)?;
        }

        if let Some(where_bytes) = execute_where {
            self.write_field_bytes(where_bytes, FieldType::Where);
        } else if let Some(filter_exp) = direction.filter_expression() {
            self.write_filter_expression(filter_exp, filter_exp_size)?;
        }

        // Partition tracking fields — only present for foreground
        // queries (background broadcasts to all partitions).
        if let Some(np) = node_partitions {
            if parts_full_size > 0 {
                self.write_field_header(parts_full_size, FieldType::PIDArray);
                for &index in &np.parts_full {
                    let id = np.partition_id(index);
                    self.write_u16_little_endian(id);
                }
            }
            // A partial partition resumes after the last record this run
            // queued, or from the consumed cursor on the first round.
            if parts_partial_size > 0 {
                self.write_field_header(parts_partial_size, FieldType::DigestArray);
                for (digest, _) in &partial_positions {
                    self.write_bytes(digest);
                }
            }
            if parts_partial_bval_size > 0 {
                self.write_field_header(parts_partial_bval_size, FieldType::BValArray);
                for &(_, bval) in &partial_positions {
                    self.write_u64_little_endian(bval);
                }
            }
            if max_records > 0 {
                self.write_field_u64(max_records, FieldType::MaxRecords);
            }
        }

        // Operations vs bin-name READ ops are mutually exclusive.
        if let Some(ref operations) = statement.operations {
            for op in operations {
                self.write_operation_for_operation(op)?;
            }
        } else if let Bins::Some(ref bin_names) = statement.bins {
            for bin_name in bin_names {
                self.write_operation_for_bin_name(bin_name, OperationType::Read);
            }
        }

        self.end();
        Ok(())
    }

    /// Build a query explain request buffer.
    pub(crate) fn set_query_explain(
        &mut self,
        base_policy: &BasePolicy,
        namespace: &str,
        set_name: Option<&str>,
        where_bytes: &[u8],
        index_name_hint: Option<&str>,
        task_id: u64,
        socket_timeout: u32,
    ) -> Result<()> {
        self.begin();

        let set_name = set_name.filter(|s| !s.is_empty());
        let index_name_hint = index_name_hint.filter(|s| !s.is_empty());

        let mut field_count: u16 = 0;

        self.data_offset += namespace.len() + FIELD_HEADER_SIZE as usize;
        field_count += 1;

        if let Some(set) = set_name {
            self.data_offset += set.len() + FIELD_HEADER_SIZE as usize;
            field_count += 1;
        }

        self.data_offset += 4 + FIELD_HEADER_SIZE as usize;
        field_count += 1;

        self.data_offset += 8 + FIELD_HEADER_SIZE as usize;
        field_count += 1;

        if let Some(hint) = index_name_hint {
            self.data_offset += hint.len() + FIELD_HEADER_SIZE as usize;
            field_count += 1;
        }

        self.data_offset += where_bytes.len() + FIELD_HEADER_SIZE as usize;
        field_count += 1;

        self.size_buffer()?;

        self.write_header_read(base_policy, INFO1_READ, 0, 0, field_count, 0);

        self.write_field_string(namespace, FieldType::Namespace);

        if let Some(set) = set_name {
            self.write_field_string(set, FieldType::Table);
        }

        self.write_field_header(4, FieldType::SocketTimeout);
        self.write_u32(socket_timeout);

        self.write_field_header(8, FieldType::QueryId);
        self.write_u64(task_id);

        if let Some(hint) = index_name_hint {
            self.write_field_string(hint, FieldType::IndexName);
        }

        self.write_field_bytes(where_bytes, FieldType::Where);

        self.end();
        Ok(())
    }

    #[allow(clippy::ref_option)]
    fn estimate_filter_size(&mut self, filter: Option<&Expression>) -> Result<usize> {
        filter.map_or(Ok(0), |filter| {
            let filter_size = filter.pack(&mut None)?;
            self.data_offset += filter_size + FIELD_HEADER_SIZE as usize;
            // filter_size + FIELD_HEADER_SIZE as usize
            Ok(filter_size)
        })
    }

    fn estimate_key_size(&mut self, key: &Key, send_key: bool) -> Result<u16> {
        let mut field_count: u16 = 0;

        if !key.namespace.is_empty() {
            self.data_offset += key.namespace.len() + FIELD_HEADER_SIZE as usize;
            field_count += 1;
        }

        if !key.set_name.is_empty() {
            self.data_offset += key.set_name.len() + FIELD_HEADER_SIZE as usize;
            field_count += 1;
        }

        self.data_offset += (DIGEST_SIZE + FIELD_HEADER_SIZE) as usize;
        field_count += 1;

        if send_key {
            if let Some(ref user_key) = key.user_key {
                // field header size + key size
                self.data_offset += user_key.estimate_size()? + FIELD_HEADER_SIZE as usize + 1;
                field_count += 1;
            }
        }

        Ok(field_count)
    }

    fn estimate_args_size(&mut self, args: &[Value]) -> Result<()> {
        self.data_offset += encoder::pack_array(&mut None, args)? + FIELD_HEADER_SIZE as usize;
        Ok(())
    }

    fn estimate_udf_size(
        &mut self,
        package_name: &str,
        function_name: &str,
        args: &[Value],
    ) -> Result<usize> {
        self.data_offset += package_name.len() + FIELD_HEADER_SIZE as usize;
        self.data_offset += function_name.len() + FIELD_HEADER_SIZE as usize;
        self.estimate_args_size(args)?;
        Ok(3)
    }

    fn estimate_operation_size_for_bin(&mut self, bin: &Bin) -> Result<()> {
        self.estimate_operation_size_for_bin_name(&bin.name)?;
        self.data_offset += bin.value.estimate_size()?;
        Ok(())
    }

    fn estimate_operation_size_for_bin_name(&mut self, bin_name: &str) -> Result<()> {
        if bin_name.len() > 15 {
            return Err(Error::invalid_argument("Bin name is longer than 15 bytes"));
        }
        self.data_offset += bin_name.len() + OPERATION_HEADER_SIZE as usize;
        Ok(())
    }

    const fn estimate_operation_size(&mut self) {
        self.data_offset += OPERATION_HEADER_SIZE as usize;
    }

    /// The header of a command that only reads.
    fn write_header(
        &mut self,
        policy: &BasePolicy,
        read_attr: u8,
        write_attr: u8,
        field_count: u16,
        operation_count: u16,
    ) {
        self.write_header_read(policy, read_attr, write_attr, 0, field_count, operation_count);
    }

    /// The header of a batch. The read mode of a strong-consistency
    /// namespace is not in it: each row carries its own.
    fn write_header_batch(&mut self, policy: &BasePolicy, field_count: u16) {
        self.write_header_attrs(policy, INFO1_BATCH, 0, 0, field_count, 0);
    }

    fn write_header_read(
        &mut self,
        policy: &BasePolicy,
        read_attr: u8,
        write_attr: u8,
        info_attr: u8,
        field_count: u16,
        operation_count: u16,
    ) {
        let mut info_attr = info_attr;

        match policy.read_mode_sc {
            ReadModeSc::Session => {}
            ReadModeSc::Linearize => info_attr |= INFO3_SC_READ_TYPE,
            ReadModeSc::AllowReplica => info_attr |= INFO3_SC_READ_RELAX,
            ReadModeSc::AllowUnavailable => {
                info_attr |= INFO3_SC_READ_TYPE | INFO3_SC_READ_RELAX;
            }
        }

        self.write_header_attrs(
            policy,
            read_attr,
            write_attr,
            info_attr,
            field_count,
            operation_count,
        );
    }

    /// A header with `info_attr` as its third attribute byte, whatever the
    /// policy's strong-consistency read mode.
    fn write_header_attrs(
        &mut self,
        policy: &BasePolicy,
        read_attr: u8,
        write_attr: u8,
        info_attr: u8,
        field_count: u16,
        operation_count: u16,
    ) {
        let mut read_attr = read_attr;
        let b = self.compress_offset;

        if policy.read_mode_ap == ReadModeAp::All {
            read_attr |= INFO1_READ_MODE_AP_ALL;
        }

        if policy.use_compression {
            read_attr |= INFO1_COMPRESS_RESPONSE;
        }

        // Write all header data except total size which must be written last.
        self.data_buffer[b + 8] = MSG_REMAINING_HEADER_SIZE; // Message header length.
        self.data_buffer[b + 9] = read_attr;
        self.data_buffer[b + 10] = write_attr;
        self.data_buffer[b + 11] = info_attr;

        for i in 12..26 {
            self.data_buffer[b + i] = 0;
        }

        // INFO4 byte (b + 12): error-detail verbosity bits. Written after the
        // zeroing loop above.
        self.data_buffer[b + 12] = error_verbosity_bits(policy.error_detail_verbosity);

        self.data_offset = b + 18;
        self.write_u32(policy.read_touch_ttl.into());

        self.data_offset = b + 26;
        self.write_u16(field_count);
        self.write_u16(operation_count);

        self.data_offset = b + MSG_TOTAL_HEADER_SIZE as usize;
    }

    // Header write for pure write commands (put/delete/touch/UDF execute/
    // background execute). Matches Java `writeHeaderWrite`: these commands
    // carry no read part, so SC/AP read-mode and response-compression flags
    // are not applicable and must stay clear.
    fn write_header_write(
        &mut self,
        policy: &WritePolicy,
        read_attr: u8,
        write_attr: u8,
        field_count: u16,
        operation_count: u16,
    ) {
        self.write_header_with_policy(
            policy,
            read_attr,
            write_attr,
            field_count,
            operation_count,
            false,
        );
    }

    // Header write for operate commands containing a write. Matches Java
    // `writeHeaderReadWrite`: the command may also read, so SC/AP read modes
    // and response compression apply.
    fn write_header_read_write(
        &mut self,
        policy: &WritePolicy,
        read_attr: u8,
        write_attr: u8,
        field_count: u16,
        operation_count: u16,
    ) {
        self.write_header_with_policy(
            policy,
            read_attr,
            write_attr,
            field_count,
            operation_count,
            true,
        );
    }

    fn write_header_with_policy(
        &mut self,
        policy: &WritePolicy,
        read_attr: u8,
        write_attr: u8,
        field_count: u16,
        operation_count: u16,
        with_read_flags: bool,
    ) {
        // Set flags.
        let mut generation: u32 = 0;
        let mut info_attr: u8 = 0;
        let mut read_attr = read_attr;
        let mut write_attr = write_attr;

        match policy.record_exists_action {
            RecordExistsAction::Update => (),
            RecordExistsAction::UpdateOnly => info_attr |= INFO3_UPDATE_ONLY,
            RecordExistsAction::Replace => info_attr |= INFO3_CREATE_OR_REPLACE,
            RecordExistsAction::ReplaceOnly => info_attr |= INFO3_REPLACE_ONLY,
            RecordExistsAction::CreateOnly => write_attr |= INFO2_CREATE_ONLY,
        }

        match policy.generation_policy {
            GenerationPolicy::None => (),
            GenerationPolicy::ExpectGenEqual => {
                generation = policy.generation;
                write_attr |= INFO2_GENERATION;
            }
            GenerationPolicy::ExpectGenGreater => {
                generation = policy.generation;
                write_attr |= INFO2_GENERATION_GT;
            }
        }

        if policy.commit_level == CommitLevel::CommitMaster {
            info_attr |= INFO3_COMMIT_MASTER;
        }

        if policy.durable_delete {
            write_attr |= INFO2_DURABLE_DELETE;
        }

        let mut txn_attr: u8 = 0;
        if policy.on_locking_only {
            txn_attr |= INFO4_MRT_ON_LOCKING_ONLY;
        }
        txn_attr |= error_verbosity_bits(policy.base_policy.error_detail_verbosity);

        if policy.xdr {
            read_attr |= INFO1_XDR;
        }

        // Read-mode and response-compression flags only apply to commands
        // with a read part (operate containing a write). Pure writes leave
        // them clear, matching Java writeHeaderWrite vs writeHeaderReadWrite
        // and Go writeHeaderWrite vs writeHeaderReadWrite.
        if with_read_flags {
            if policy.base_policy.use_compression {
                read_attr |= INFO1_COMPRESS_RESPONSE;
            }

            match policy.base_policy.read_mode_sc {
                ReadModeSc::Session => {}
                ReadModeSc::Linearize => info_attr |= INFO3_SC_READ_TYPE,
                ReadModeSc::AllowReplica => info_attr |= INFO3_SC_READ_RELAX,
                ReadModeSc::AllowUnavailable => {
                    info_attr |= INFO3_SC_READ_TYPE | INFO3_SC_READ_RELAX;
                }
            }

            if policy.base_policy.read_mode_ap == ReadModeAp::All {
                read_attr |= INFO1_READ_MODE_AP_ALL;
            }
        }

        // Write all header data except total size which must be written last.
        let b = self.compress_offset;
        self.data_offset = b + 8;
        self.write_u8(MSG_REMAINING_HEADER_SIZE); // Message header length.
        self.write_u8(read_attr);
        self.write_u8(write_attr);
        self.write_u8(info_attr);
        self.write_u8(txn_attr); // INFO4 byte for MRT attributes
        self.write_u8(0); // clear the result code

        self.write_u32(generation);
        self.write_u32(policy.expiration.into());

        // Initialize timeout. It will be written later.
        self.write_u8(0);
        self.write_u8(0);
        self.write_u8(0);
        self.write_u8(0);

        self.write_u16(field_count);
        self.write_u16(operation_count);
        self.data_offset = b + MSG_TOTAL_HEADER_SIZE as usize;
    }

    fn write_key(&mut self, key: &Key, send_key: bool) -> Result<()> {
        // Write key into buffer.
        if !key.namespace.is_empty() {
            self.write_field_string(&key.namespace, FieldType::Namespace);
        }

        if !key.set_name.is_empty() {
            self.write_field_string(&key.set_name, FieldType::Table);
        }

        self.write_field_bytes(&key.digest, FieldType::DigestRipe);

        if send_key {
            if let Some(ref user_key) = key.user_key {
                self.write_field_value(user_key, FieldType::Key)?;
            }
        }

        Ok(())
    }

    fn write_filter_expression(&mut self, filter: &Expression, size: usize) -> Result<()> {
        self.write_field_header(size, FieldType::FilterExp);
        filter.pack(&mut Some(self))?;
        Ok(())
    }

    fn write_field_header(&mut self, size: usize, ftype: FieldType) {
        self.write_i32(size as i32 + 1);
        self.write_u8(ftype as u8);
    }

    fn write_field_u64(&mut self, field: u64, ftype: FieldType) {
        self.write_field_header(8, ftype);
        self.write_u64(field);
    }

    fn write_field_u32(&mut self, field: u32, ftype: FieldType) {
        self.write_field_header(4, ftype);
        self.write_u32(field);
    }

    fn write_field_string(&mut self, field: &str, ftype: FieldType) {
        self.write_field_header(field.len(), ftype);
        self.write_str(field);
    }

    fn write_field_bytes(&mut self, bytes: &[u8], ftype: FieldType) {
        self.write_field_header(bytes.len(), ftype);
        self.write_bytes(bytes);
    }

    fn write_field_value(&mut self, value: &Value, ftype: FieldType) -> Result<()> {
        self.write_field_header(value.estimate_size()? + 1, ftype);
        self.write_u8(value.particle_type()?);
        value.write_to(self)?;
        Ok(())
    }

    fn write_args(&mut self, args: &[Value], ftype: FieldType) -> Result<()> {
        self.write_field_header(encoder::pack_array(&mut None, args)?, ftype);
        encoder::pack_array(&mut Some(self), args)?;
        Ok(())
    }

    fn write_operation_for_bin(&mut self, bin: &Bin, op_type: OperationType) -> Result<()> {
        let name_length = bin.name.len();
        let value_length = bin.value.estimate_size()?;

        self.write_i32((name_length + value_length + 4) as i32);
        self.write_u8(op_type as u8);
        self.write_u8(bin.value.particle_type()?);
        self.write_u8(0);
        self.write_u8(name_length as u8);
        self.write_str(&bin.name);
        bin.value.write_to(self)?;
        Ok(())
    }

    fn write_operation_for_bin_name(&mut self, name: &str, op_type: OperationType) {
        self.write_i32(name.len() as i32 + 4);
        self.write_u8(op_type as u8);
        self.write_u8(0);
        self.write_u8(0);
        self.write_u8(name.len() as u8);
        self.write_str(name);
    }

    fn write_operation_for_operation(&mut self, op: &Operation) -> Result<usize> {
        op.write_to(self)
    }

    fn write_operation_for_operation_type(&mut self, op_type: OperationType) {
        self.write_i32(4);
        self.write_u8(op_type as u8);
        self.write_u8(0);
        self.write_u8(0);
        self.write_u8(0);
    }

    // Data buffer implementations

    pub(crate) const fn data_offset(&self) -> usize {
        self.data_offset
    }

    /// Moves the cursor past `count` bytes of the buffer.
    pub(crate) fn skip_bytes(&mut self, count: usize) -> Result<()> {
        self.skip(count)
    }

    /// Moves the cursor past `count` bytes of the buffer.
    pub(crate) fn skip(&mut self, count: usize) -> Result<()> {
        self.ensure(count)?;
        self.data_offset += count;
        Ok(())
    }

    /// How many bytes of the reply follow the header this buffer holds.
    pub(crate) fn body_size(&self) -> Result<usize> {
        let (Some(proto), Some([header_length])) = (
            bytes_at::<8>(&self.data_buffer, 0),
            bytes_at::<1>(&self.data_buffer, 8),
        ) else {
            return Err(Error::bad_response(format!(
                "a reply header of {} bytes",
                self.data_buffer.len()
            )));
        };
        let proto = u64::from_be_bytes(proto);
        body_size_of(proto, header_length).ok_or_else(|| {
            Error::bad_response(format!(
                "a reply of {} bytes with a header of {header_length}",
                proto & 0xFFFF_FFFF_FFFF
            ))
        })
    }

    /// The header of the field at the cursor: its type and how many bytes
    /// of data follow, all of them in the buffer. The cursor is left at the
    /// data.
    pub(crate) fn read_field_header(&mut self) -> Result<(u8, usize)> {
        let Some(field) = field_at(&self.data_buffer, self.data_offset) else {
            return Err(Error::bad_response(format!(
                "a field at {} has no length, or is longer than the reply of {} bytes",
                self.data_offset,
                self.data_buffer.len()
            )));
        };
        self.data_offset += 5;
        Ok(field)
    }

    /// Ends the read of a field of `len` bytes of data that began at
    /// `start`: what was read from it may not have taken more, and the
    /// cursor moves to its end whatever was read. One field that is read
    /// wrong then cannot shift the fields after it.
    pub(crate) fn end_field(&mut self, start: usize, len: usize) -> Result<()> {
        let end = start
            .checked_add(len)
            .filter(|end| *end <= self.data_buffer.len() && self.data_offset <= *end)
            .ok_or_else(|| {
                Error::bad_response(format!(
                    "a field of {len} bytes at {start} was read to {}",
                    self.data_offset
                ))
            })?;
        self.data_offset = end;
        Ok(())
    }

    /// Bytes between the read cursor and the end of the buffer.
    pub(crate) const fn remaining(&self) -> usize {
        self.data_buffer.len().saturating_sub(self.data_offset)
    }

    /// Fails unless `n` more bytes can be read. Every length the server
    /// declares goes through here before it is trusted, so a truncated or
    /// corrupt reply is a `BadResponse` error, not an out-of-bounds panic.
    pub(crate) fn ensure(&self, n: usize) -> Result<()> {
        if n <= self.remaining() {
            Ok(())
        } else {
            Err(Error::bad_response(format!(
                "response truncated: {n} bytes declared, {} available",
                self.remaining()
            )))
        }
    }

    // Every read below is checked: bytes that are not in the buffer are a
    // `BadResponse`, whatever the caller checked before. A reply is the
    // server's word, and one length that nobody checked must not be a
    // panic. `pos` reads at a place of the caller's choosing and leaves the
    // cursor; `None` reads at the cursor and moves it.

    /// The `N` bytes at `pos`, or at the cursor, which then moves past them.
    fn take<const N: usize>(&mut self, pos: Option<usize>) -> Result<[u8; N]> {
        let at = pos.unwrap_or(self.data_offset);
        let Some(bytes) = bytes_at::<N>(&self.data_buffer, at) else {
            return Err(Error::bad_response(format!(
                "response truncated: {N} bytes needed at {at}, the reply has {}",
                self.data_buffer.len()
            )));
        };
        if pos.is_none() {
            self.data_offset = at + N;
        }
        Ok(bytes)
    }

    /// The byte `n` places past the cursor, which stays.
    pub(crate) fn peek_n(&self, n: usize) -> Result<u8> {
        self.data_offset
            .checked_add(n)
            .and_then(|at| self.data_buffer.get(at).copied())
            .ok_or_else(|| {
                Error::bad_response(format!(
                    "response truncated: a byte needed {n} past {}, the reply has {}",
                    self.data_offset,
                    self.data_buffer.len()
                ))
            })
    }

    /// The byte at the cursor, which stays.
    pub(crate) fn peek(&self) -> Result<u8> {
        self.peek_n(0)
    }

    pub(crate) fn read_u8(&mut self, pos: Option<usize>) -> Result<u8> {
        self.take::<1>(pos).map(|bytes| bytes[0])
    }

    pub(crate) fn read_i8(&mut self, pos: Option<usize>) -> Result<i8> {
        self.take(pos).map(i8::from_be_bytes)
    }

    pub(crate) fn read_u16(&mut self, pos: Option<usize>) -> Result<u16> {
        self.take(pos).map(u16::from_be_bytes)
    }

    pub(crate) fn read_i16(&mut self, pos: Option<usize>) -> Result<i16> {
        self.take(pos).map(i16::from_be_bytes)
    }

    pub(crate) fn read_u32(&mut self, pos: Option<usize>) -> Result<u32> {
        self.take(pos).map(u32::from_be_bytes)
    }

    pub(crate) fn read_i32(&mut self, pos: Option<usize>) -> Result<i32> {
        self.take(pos).map(i32::from_be_bytes)
    }

    pub(crate) fn read_u32_little_endian(&mut self, pos: Option<usize>) -> Result<u32> {
        self.take(pos).map(u32::from_le_bytes)
    }

    pub(crate) fn read_u64(&mut self, pos: Option<usize>) -> Result<u64> {
        self.take(pos).map(u64::from_be_bytes)
    }

    /// An unsigned 64-bit number as the integer value of the same bits.
    pub(crate) fn read_u64_value(&mut self, pos: Option<usize>) -> Result<Value> {
        self.read_i64(pos).map(Value::Int)
    }

    pub(crate) fn read_le_u64(&mut self, pos: Option<usize>) -> Result<u64> {
        self.take(pos).map(u64::from_le_bytes)
    }

    pub(crate) fn read_i64(&mut self, pos: Option<usize>) -> Result<i64> {
        self.take(pos).map(i64::from_be_bytes)
    }

    pub(crate) fn read_f32(&mut self, pos: Option<usize>) -> Result<f32> {
        self.take(pos).map(f32::from_be_bytes)
    }

    pub(crate) fn read_f64(&mut self, pos: Option<usize>) -> Result<f64> {
        self.take(pos).map(f64::from_be_bytes)
    }

    pub(crate) fn read_str(&mut self, len: usize) -> Result<String> {
        let s = str::from_utf8(self.read_slice(len)?)?.to_owned();
        self.data_offset += len;
        Ok(s)
    }

    /// The `count` bytes at the cursor, which stays.
    pub(crate) fn read_slice(&self, count: usize) -> Result<&[u8]> {
        self.ensure(count)?;
        Ok(&self.data_buffer[self.data_offset..self.data_offset + count])
    }

    pub(crate) fn read_blob(&mut self, len: usize) -> Result<Vec<u8>> {
        let val = self.read_slice(len)?.to_vec();
        self.data_offset += len;
        Ok(val)
    }

    /// A boolean of `len` bytes: false when it has none, else its first
    /// byte.
    pub(crate) fn read_bool(&mut self, len: usize) -> Result<bool> {
        let val = self.read_slice(len)?.first().is_some_and(|byte| *byte != 0);
        self.data_offset += len;
        Ok(val)
    }

    pub(crate) fn write_u8(&mut self, val: u8) -> usize {
        self.data_buffer[self.data_offset] = val;
        self.data_offset += 1;
        1
    }

    pub(crate) fn write_i8(&mut self, val: i8) -> usize {
        self.data_buffer[self.data_offset] = val as u8;
        self.data_offset += 1;
        1
    }

    pub(crate) fn write_u16(&mut self, val: u16) -> usize {
        NetworkEndian::write_u16(
            &mut self.data_buffer[self.data_offset..self.data_offset + 2],
            val,
        );
        self.data_offset += 2;
        2
    }

    pub(crate) fn write_u64_little_endian(&mut self, val: u64) -> usize {
        LittleEndian::write_u64(
            &mut self.data_buffer[self.data_offset..self.data_offset + 8],
            val,
        );
        self.data_offset += 8;
        8
    }

    pub(crate) fn write_u16_little_endian(&mut self, val: u16) -> usize {
        LittleEndian::write_u16(
            &mut self.data_buffer[self.data_offset..self.data_offset + 2],
            val,
        );
        self.data_offset += 2;
        2
    }

    pub(crate) fn write_i16(&mut self, val: i16) -> usize {
        self.write_u16(val as u16)
    }

    pub(crate) fn write_u32(&mut self, val: u32) -> usize {
        NetworkEndian::write_u32(
            &mut self.data_buffer[self.data_offset..self.data_offset + 4],
            val,
        );
        self.data_offset += 4;
        4
    }

    pub(crate) fn write_i32(&mut self, val: i32) -> usize {
        self.write_u32(val as u32)
    }

    pub(crate) fn write_u64(&mut self, val: u64) -> usize {
        NetworkEndian::write_u64(
            &mut self.data_buffer[self.data_offset..self.data_offset + 8],
            val,
        );
        self.data_offset += 8;
        8
    }

    pub(crate) fn write_i64(&mut self, val: i64) -> usize {
        NetworkEndian::write_i64(
            &mut self.data_buffer[self.data_offset..self.data_offset + 8],
            val,
        );
        self.data_offset += 8;
        8
    }

    pub(crate) fn write_bool(&mut self, val: bool) -> usize {
        let val = i8::from(val);
        self.write_i8(val)
    }

    pub(crate) fn write_f32(&mut self, val: f32) -> usize {
        NetworkEndian::write_f32(
            &mut self.data_buffer[self.data_offset..self.data_offset + 4],
            val,
        );
        self.data_offset += 4;
        4
    }

    pub(crate) fn write_f64(&mut self, val: f64) -> usize {
        NetworkEndian::write_f64(
            &mut self.data_buffer[self.data_offset..self.data_offset + 8],
            val,
        );
        self.data_offset += 8;
        8
    }

    pub(crate) fn write_bytes(&mut self, bytes: &[u8]) -> usize {
        for b in bytes {
            self.write_u8(*b);
        }
        bytes.len()
    }

    pub(crate) fn write_str(&mut self, val: &str) -> usize {
        self.write_bytes(val.as_bytes())
    }

    pub(crate) fn write_geo(&mut self, value: &str) -> usize {
        self.write_u8(0);
        self.write_u8(0);
        self.write_u8(0);
        self.write_bytes(value.as_bytes());
        3 + value.len()
    }

    pub(crate) fn write_timeout(&mut self, millis: u32) {
        let b = self.compress_offset;
        NetworkEndian::write_u32(&mut self.data_buffer[b + 22..b + 22 + 4], millis);
    }

    pub(crate) fn write_u32_little_endian(&mut self, val: u32) -> usize {
        LittleEndian::write_u32(
            &mut self.data_buffer[self.data_offset..self.data_offset + 4],
            val,
        );
        self.data_offset += 4;
        4
    }

    // --- MRT (Multi-Record Transaction) helpers ---

    /// Write a little-endian 64-bit field (used for `MRT_ID`).
    fn write_field_le64(&mut self, val: i64, ftype: FieldType) {
        self.write_field_header(8, ftype);
        self.write_u64_little_endian(val as u64);
    }

    /// Write a little-endian 32-bit field (used for `MRT_DEADLINE`).
    fn write_field_le32(&mut self, val: i32, ftype: FieldType) {
        self.write_field_header(4, ftype);
        self.write_u32_little_endian(val as u32);
    }

    /// Write a 7-byte record version field (little-endian).
    fn write_field_version(&mut self, ver: u64) {
        self.write_field_header(7, FieldType::RecordVersion);
        let offset = self.data_offset;
        self.data_buffer[offset] = ver as u8;
        self.data_buffer[offset + 1] = (ver >> 8) as u8;
        self.data_buffer[offset + 2] = (ver >> 16) as u8;
        self.data_buffer[offset + 3] = (ver >> 24) as u8;
        self.data_buffer[offset + 4] = (ver >> 32) as u8;
        self.data_buffer[offset + 5] = (ver >> 40) as u8;
        self.data_buffer[offset + 6] = (ver >> 48) as u8;
        self.data_offset += 7;
    }

    /// Read a 7-byte record version from a byte slice (little-endian) into a u64.
    pub(crate) fn version_bytes_to_u64(buf: &[u8], offset: usize) -> u64 {
        (u64::from(buf[offset]))
            | (u64::from(buf[offset + 1]) << 8)
            | (u64::from(buf[offset + 2]) << 16)
            | (u64::from(buf[offset + 3]) << 24)
            | (u64::from(buf[offset + 4]) << 32)
            | (u64::from(buf[offset + 5]) << 40)
            | (u64::from(buf[offset + 6]) << 48)
    }

    /// Reads the field at the cursor into `parsed` when it is the record
    /// version or the server's error detail, and moves past it. A field that
    /// is not all in the reply is an error, and the cursor stays.
    fn take_response_field(&mut self, parsed: &mut ParsedFields) -> Result<()> {
        let (field_type, data_size) = self.read_field_header()?;
        let start = self.data_offset;

        if field_type == FieldType::RecordVersion as u8 && data_size == 7 {
            parsed.version = Some(Self::version_bytes_to_u64(&self.data_buffer, start));
        } else if field_type == FieldType::ErrorMessage as u8 && data_size > 0 {
            if let Some(slice) = self.data_buffer.get(start..start + data_size) {
                parsed.error_detail = crate::server_error::parse_error_detail(slice).map(Box::new);
            }
        }
        self.data_offset = start + data_size;
        Ok(())
    }

    /// Parse response fields, extracting the record version and any extended
    /// server-supplied error detail. Advances `data_offset` past all fields.
    ///
    /// For a reply with nothing after its fields. They are optional data
    /// there: on a field that is not all in the reply the walk stops, and
    /// what was read before it is kept.
    pub(crate) fn parse_response_fields(&mut self, field_count: usize) -> ParsedFields {
        let mut parsed = ParsedFields::default();
        for _ in 0..field_count {
            if self.take_response_field(&mut parsed).is_err() {
                break;
            }
        }
        parsed
    }

    /// The record version among the fields of a reply whose operations
    /// follow them. The operations are read from where the fields end, so
    /// here a field that is not all in the reply is an error: there is no
    /// place to read them from.
    pub(crate) fn parse_fields_for_version(&mut self, field_count: usize) -> Result<Option<u64>> {
        let mut parsed = ParsedFields::default();
        for _ in 0..field_count {
            self.take_response_field(&mut parsed)?;
        }
        Ok(parsed.version)
    }

    /// Estimate the size of transaction fields and return the number of extra fields added.
    /// `version` is the cached read version for the key, looked up from the txn.
    pub(crate) fn size_txn(
        &mut self,
        key: &Key,
        txn: Option<&Arc<Txn>>,
        has_write: bool,
    ) -> (u16, Option<u64>) {
        let mut field_count: u16 = 0;
        let mut version: Option<u64> = None;

        if let Some(txn) = txn {
            // MRT_ID field: 8 bytes + field header
            self.data_offset += 8 + FIELD_HEADER_SIZE as usize;
            field_count += 1;

            version = txn.get_read_version(key);

            if version.is_some() {
                // RECORD_VERSION field: 7 bytes + field header
                self.data_offset += 7 + FIELD_HEADER_SIZE as usize;
                field_count += 1;
            }

            if has_write && self.deadline_of(txn) != 0 {
                // MRT_DEADLINE field: 4 bytes + field header
                self.data_offset += 4 + FIELD_HEADER_SIZE as usize;
                field_count += 1;
            }
        }
        (field_count, version)
    }

    /// Estimate the size of transaction fields for batch commands.
    pub(crate) fn size_txn_batch(
        &mut self,
        txn: Option<&Arc<Txn>>,
        ver: Option<u64>,
        has_write: bool,
    ) {
        if let Some(txn) = txn {
            self.data_offset += 1; // info4 byte
            self.data_offset += 8 + FIELD_HEADER_SIZE as usize;

            if ver.is_some() {
                self.data_offset += 7 + FIELD_HEADER_SIZE as usize;
            }

            if has_write && self.deadline_of(txn) != 0 {
                self.data_offset += 4 + FIELD_HEADER_SIZE as usize;
            }
        }
    }

    /// Write transaction fields (`MRT_ID`, `RECORD_VERSION`, `MRT_DEADLINE`).
    pub(crate) fn write_txn(
        &mut self,
        txn: Option<&Arc<Txn>>,
        version: Option<u64>,
        send_deadline: bool,
    ) {
        if let Some(txn) = txn {
            self.write_field_le64(txn.id(), FieldType::MrtId);

            if let Some(ver) = version {
                self.write_field_version(ver);
            }

            let deadline = self.deadline_of(txn);
            if send_deadline && deadline != 0 {
                self.write_field_le32(deadline, FieldType::MrtDeadline);
            }
        }
    }

    /// Estimate key size without `send_key` (for txn monitor commands).
    const fn estimate_raw_key_size(&mut self, key: &Key) -> u16 {
        let mut field_count: u16 = 0;

        if !key.namespace.is_empty() {
            self.data_offset += key.namespace.len() + FIELD_HEADER_SIZE as usize;
            field_count += 1;
        }

        if !key.set_name.is_empty() {
            self.data_offset += key.set_name.len() + FIELD_HEADER_SIZE as usize;
            field_count += 1;
        }

        self.data_offset += (DIGEST_SIZE + FIELD_HEADER_SIZE) as usize;
        field_count += 1;

        field_count
    }

    /// The header of a command of the transaction machinery, which no
    /// policy shapes. Like every header it starts after the room kept for
    /// compression.
    #[allow(clippy::too_many_arguments)]
    fn write_header_txn(
        &mut self,
        read_attr: u8,
        write_attr: u8,
        info_attr: u8,
        txn_attr: u8,
        expiration: u32,
        field_count: u16,
        operation_count: u16,
    ) {
        let b = self.compress_offset;
        self.data_offset = b + 8;
        self.write_u8(MSG_REMAINING_HEADER_SIZE);
        self.write_u8(read_attr);
        self.write_u8(write_attr);
        self.write_u8(info_attr);
        self.write_u8(txn_attr);
        self.write_u8(0); // result code
        self.write_u32(0); // generation
        self.write_u32(expiration);
        self.write_u32(0); // timeout, written when the command is sent
        self.write_u16(field_count);
        self.write_u16(operation_count);
        self.data_offset = b + MSG_TOTAL_HEADER_SIZE as usize;
    }

    /// Write the txn monitor record header (simple header without policy-driven flags).
    fn write_txn_monitor(
        &mut self,
        key: &Key,
        read_attr: u8,
        write_attr: u8,
        field_count: u16,
        op_count: u16,
    ) -> Result<()> {
        self.size_buffer()?;
        self.write_header_txn(read_attr, write_attr, 0, 0, 0, field_count, op_count);
        self.write_key(key, false)?;
        Ok(())
    }

    /// Build the command to verify a record version during MRT commit.
    pub(crate) fn set_txn_verify(
        &mut self,
        _policy: &BasePolicy,
        key: &Key,
        ver: u64,
    ) -> Result<()> {
        self.begin();
        let mut field_count = self.estimate_raw_key_size(key);

        // Version field: 7 bytes + field header
        self.data_offset += 7 + FIELD_HEADER_SIZE as usize;
        field_count += 1;

        self.size_buffer()?;

        self.write_header_txn(
            INFO1_READ | INFO1_NOBINDATA,
            0,
            INFO3_SC_READ_TYPE,
            INFO4_MRT_VERIFY_READ,
            0,
            field_count,
            0,
        );

        self.write_key(key, false)?;
        self.write_field_version(ver);
        self.end();
        Ok(())
    }

    /// Build the command to roll forward or roll back a record during MRT commit/abort.
    pub(crate) fn set_txn_roll(&mut self, key: &Key, txn: &Arc<Txn>, txn_attr: u8) -> Result<()> {
        self.begin();
        let mut field_count = self.estimate_raw_key_size(key);

        let (extra_fields, version) = self.size_txn(key, Some(txn), false);
        field_count += extra_fields;

        self.size_buffer()?;

        self.write_header_txn(
            0,
            INFO2_WRITE | INFO2_DURABLE_DELETE,
            0,
            txn_attr,
            0,
            field_count,
            0,
        );

        self.write_key(key, false)?;
        self.write_txn(Some(txn), version, false);
        self.end();
        Ok(())
    }

    /// Build the command to mark a transaction monitor record as roll-forward.
    pub(crate) fn set_txn_mark_roll_forward(&mut self, key: &Key) -> Result<()> {
        let bin = Bin::new("fwd".to_string(), Value::Bool(true));

        self.begin();
        let field_count = self.estimate_raw_key_size(key);
        self.estimate_operation_size_for_bin(&bin)?;
        self.write_txn_monitor(key, 0, INFO2_WRITE, field_count, 1)?;
        self.write_operation_for_bin(&bin, OperationType::Write)?;
        self.end();
        Ok(())
    }

    /// Build the command to close (delete) a transaction monitor record.
    pub(crate) fn set_txn_close(&mut self, key: &Key) -> Result<()> {
        self.begin();
        let field_count = self.estimate_raw_key_size(key);
        self.write_txn_monitor(
            key,
            0,
            INFO2_WRITE | INFO2_DELETE | INFO2_DURABLE_DELETE,
            field_count,
            0,
        )?;
        self.end();
        Ok(())
    }

    /// Build the command to add keys to a transaction monitor record.
    pub(crate) fn set_txn_add_keys(
        &mut self,
        policy: &WritePolicy,
        key: &Key,
        operations: &[Operation],
    ) -> Result<()> {
        self.begin();
        let field_count = self.estimate_raw_key_size(key);

        for op in operations {
            self.data_offset += op.estimate_size()? + OPERATION_HEADER_SIZE as usize;
        }

        self.size_buffer()?;

        self.write_header_txn(
            0,
            INFO2_WRITE | INFO2_RESPOND_ALL_OPS,
            0,
            0,
            policy.expiration.into(),
            field_count,
            Self::count_u16(operations.len(), "operations")?,
        );

        self.write_key(key, false)?;

        for op in operations {
            self.write_operation_for_operation(op)?;
        }

        self.end();
        Ok(())
    }
}

/// Proofs by Kani (`cargo kani`) of how a buffer leases from the pool: see
/// `proofs/client/README.md` at the workspace root.
///
/// The decision of a resize ([`lease_plan`]) is proved for every size,
/// capacity and threshold. What a resize then does to the bytes is three
/// arms of a few `Vec` calls, on which Kani does not finish even for
/// buffers of five bytes: that part is tested, over every combination of
/// the sizes around each boundary
/// (`tests::pooled_and_plain_resize_agree_at_every_boundary`).
#[cfg(kani)]
mod proofs {
    use super::*;
    use crate::net::buffer_pool::TieredBufferPool;

    /// A read of `N` bytes at any place of any reply of up to eight bytes:
    /// it gives the bytes that are there exactly when all of them are, and
    /// nothing otherwise. No place and no width makes it panic or overflow.
    fn a_read_gives_the_bytes_that_are_there<const N: usize>() {
        let reply: [u8; 8] = kani::any();
        let len: usize = kani::any();
        kani::assume(len <= reply.len());
        let at: usize = kani::any();
        let read = bytes_at::<N>(&reply[..len], at);
        match read {
            Some(bytes) => {
                assert!(at <= len && N <= len - at);
                let mut i = 0;
                while i < N {
                    assert_eq!(bytes[i], reply[at + i]);
                    i += 1;
                }
            }
            None => assert!(at > len || N > len - at),
        }
    }

    /// The body of a reply is what its size leaves after its header, and a
    /// reply smaller than its header has none: no header underflows.
    #[kani::proof]
    fn the_body_of_a_reply_is_its_size_less_its_header() {
        let proto: u64 = kani::any();
        let header_length: u8 = kani::any();
        let size = proto & 0xFFFF_FFFF_FFFF;
        match body_size_of(proto, header_length) {
            Some(body) => assert!(body as u64 + header_length as u64 == size),
            None => assert!(size < header_length as u64),
        }
    }

    /// The first word of a request is its version, its type and the size
    /// of what follows the word, for a request of any size a buffer holds,
    /// with and without the room kept for compression.
    #[kani::proof]
    #[kani::unwind(9)]
    fn the_first_word_of_a_request_is_its_version_type_and_size() {
        let compress: bool = kani::any();
        let mut buffer = Buffer::for_proof(24);
        buffer.set_compress(compress, 0);
        let start = buffer.compress_offset;
        let end: usize = kani::any();
        kani::assume(end >= start + 8 && end <= MAX_BUFFER_SIZE);
        buffer.data_offset = end;
        buffer.end();
        let mut word: u64 = 0;
        let mut i = 0;
        while i < 8 {
            word = (word << 8) | buffer.data_buffer[start + i] as u64;
            i += 1;
        }
        assert_eq!(word >> 56, CL_MSG_VERSION as u64);
        assert_eq!((word >> 48) & 0xff, AS_MSG_TYPE as u64);
        assert_eq!(word & 0xFFFF_FFFF_FFFF, (end - start - 8) as u64);
    }

    /// The header of a field declares the field's data and its type byte,
    /// for data of any size a buffer holds.
    #[kani::proof]
    #[kani::unwind(6)]
    fn a_field_header_declares_its_data_and_its_type_byte() {
        let mut buffer = Buffer::for_proof(5);
        let size: usize = kani::any();
        kani::assume(size <= MAX_BUFFER_SIZE);
        buffer.write_field_header(size, FieldType::Namespace);
        assert_eq!(buffer.data_offset, 5);
        let declared = u32::from_be_bytes([
            buffer.data_buffer[0],
            buffer.data_buffer[1],
            buffer.data_buffer[2],
            buffer.data_buffer[3],
        ]);
        assert_eq!(declared as usize, size + 1);
        assert_eq!(buffer.data_buffer[4], FieldType::Namespace as u8);
        // And it is the header the reader of fields takes.
        assert_eq!(field_at(&buffer.data_buffer, 0).is_some(), size == 0);
    }

    /// A field that is read is in the reply, all of it, and it is the field
    /// the bytes say: no length, at no place, reads outside the reply or
    /// overflows.
    #[kani::proof]
    #[kani::unwind(9)]
    fn a_field_that_is_read_is_all_in_the_reply() {
        let reply: [u8; 12] = kani::any();
        let len: usize = kani::any();
        kani::assume(len <= reply.len());
        let at: usize = kani::any();
        if let Some((field_type, data_size)) = field_at(&reply[..len], at) {
            assert!(at <= len && 5 <= len - at && data_size <= len - at - 5);
            assert_eq!(field_type, reply[at + 4]);
            let declared = u32::from_be_bytes([
                reply[at],
                reply[at + 1],
                reply[at + 2],
                reply[at + 3],
            ]);
            assert_eq!(declared as usize, data_size + 1);
        }
    }

    #[kani::proof]
    #[kani::unwind(9)]
    fn a_read_of_one_byte_gives_the_byte_that_is_there() {
        a_read_gives_the_bytes_that_are_there::<1>();
    }

    #[kani::proof]
    #[kani::unwind(9)]
    fn a_read_of_two_bytes_gives_the_bytes_that_are_there() {
        a_read_gives_the_bytes_that_are_there::<2>();
    }

    #[kani::proof]
    #[kani::unwind(9)]
    fn a_read_of_four_bytes_gives_the_bytes_that_are_there() {
        a_read_gives_the_bytes_that_are_there::<4>();
    }

    #[kani::proof]
    #[kani::unwind(9)]
    fn a_read_of_eight_bytes_gives_the_bytes_that_are_there() {
        a_read_gives_the_bytes_that_are_there::<8>();
    }

    /// The capacity of the buffer a `GiveBack` leaves.
    const fn kept(size: usize) -> usize {
        if size > INITIAL_BUFFER_SIZE {
            size
        } else {
            INITIAL_BUFFER_SIZE
        }
    }

    /// B14. A size that fits never takes a buffer; the buffer is given up
    /// only for a size at or under the threshold, and only where it is
    /// above both the threshold and the size a connection starts with: the
    /// buffer of its own is never given up, whatever the threshold.
    #[kani::proof]
    fn a_size_that_fits_keeps_the_buffer_unless_a_lease_is_given_up() {
        let (size, capacity, threshold): (usize, usize, usize) = kani::any();
        let plan = lease_plan(size, capacity, threshold);

        if size <= capacity {
            assert!(plan != LeasePlan::Lease);
        }
        if plan == LeasePlan::GiveBack {
            assert!(size <= threshold && capacity > threshold);
            assert!(capacity > INITIAL_BUFFER_SIZE);
        }
        if capacity <= INITIAL_BUFFER_SIZE && size <= capacity {
            assert!(plan == LeasePlan::Keep);
        }
    }

    /// B10. A buffer is taken from the pool exactly when the size does not
    /// fit and is above the threshold; so a buffer above the threshold is
    /// never grown in place, where its capacity would stop being a class's.
    #[kani::proof]
    fn a_size_above_the_threshold_that_does_not_fit_is_leased() {
        let (size, capacity, threshold): (usize, usize, usize) = kani::any();
        let plan = lease_plan(size, capacity, threshold);

        assert!((plan == LeasePlan::Lease) == (size > capacity && size > threshold));
        // Growing in place is for sizes at or under the threshold only.
        if plan == LeasePlan::Keep && size > capacity {
            assert!(size <= threshold);
        }
    }

    /// B11. Nothing above the threshold is held for a size at or under it,
    /// but the buffer a connection starts with.
    #[kani::proof]
    fn a_lease_is_given_up_for_a_small_size() {
        let (size, capacity, threshold): (usize, usize, usize) = kani::any();
        kani::assume(size <= threshold);
        kani::assume(capacity > threshold && capacity > INITIAL_BUFFER_SIZE);

        assert!(lease_plan(size, capacity, threshold) == LeasePlan::GiveBack);
    }

    /// B14. No churn: after a lease or a give-back, the next resize to any
    /// size that fits what is then held does neither again, unless it
    /// crosses the threshold the other way.
    #[kani::proof]
    fn the_plan_settles() {
        let (size, capacity, threshold): (usize, usize, usize) = kani::any();
        let next: usize = kani::any();

        match lease_plan(size, capacity, threshold) {
            LeasePlan::GiveBack => {
                // What is kept is small: no size makes it be given up.
                assert!(lease_plan(next, kept(size), threshold) != LeasePlan::GiveBack);
            }
            LeasePlan::Lease => {
                // The pool gives at least the size asked.
                let leased: usize = kani::any();
                kani::assume(leased >= size);
                if next <= leased && next > threshold {
                    assert!(lease_plan(next, leased, threshold) == LeasePlan::Keep);
                }
            }
            LeasePlan::Keep => {
                // Grown in place where the size does not fit: still its own.
                if size > capacity {
                    let grown = grown_capacity(size, capacity, threshold);
                    assert!(lease_plan(next, grown, threshold) != LeasePlan::GiveBack);
                }
            }
        }
    }

    /// B14. Growing in place gives room for the size, at least doubles the
    /// buffer while the limit allows (so that growth stays amortized), and
    /// stays at or under the limit of a buffer of its own.
    #[kani::proof]
    fn growth_in_place_stays_under_the_limit() {
        let (size, capacity, threshold): (usize, usize, usize) = kani::any();
        kani::assume(lease_plan(size, capacity, threshold) == LeasePlan::Keep && size > capacity);

        let grown = grown_capacity(size, capacity, threshold);

        assert!(grown >= size && grown > capacity);
        assert!(grown <= own_limit(threshold));
        assert!(grown >= capacity.saturating_mul(2) || grown == own_limit(threshold));
    }

    /// B15. A buffer that is dropped gives what it holds to the pool, once:
    /// the pool keeps it where it is of a class. A pool of the classes 2
    /// and 4, any length in the buffer.
    fn drop_gives_the_buffer_back(capacity: usize) {
        let pool = TieredBufferPool::for_proofs();
        let mut buffer = Buffer::with_pool(kani::any(), pool.clone());
        let len: usize = kani::any();
        kani::assume(len <= capacity);
        let mut data = vec![0u8; capacity];
        // SAFETY: within what was allocated and written.
        unsafe { data.set_len(len) };
        buffer.data_buffer = data;

        drop(buffer);

        assert!(pool.held(2) == usize::from(capacity == 2));
        assert!(pool.held(4) == usize::from(capacity == 4));
    }

    #[kani::proof]
    #[kani::unwind(6)]
    fn drop_gives_a_small_lease_back() {
        drop_gives_the_buffer_back(2);
    }

    #[kani::proof]
    #[kani::unwind(6)]
    fn drop_gives_a_large_lease_back() {
        drop_gives_the_buffer_back(4);
    }

    #[kani::proof]
    #[kani::unwind(6)]
    fn drop_of_a_buffer_of_no_class_gives_nothing() {
        drop_gives_the_buffer_back(3);
    }
}

#[cfg(test)]
#[path = "request_tests.rs"]
mod request_tests;

#[cfg(test)]
mod tests {
    use super::*;
    use flate2::read::ZlibDecoder;
    use std::io::Read;

    fn test_pool() -> std::sync::Arc<crate::net::buffer_pool::TieredBufferPool> {
        crate::net::buffer_pool::TieredBufferPool::from_policy(
            &crate::policy::ClientPolicy::default(),
        )
        .expect("pool enabled by default")
    }

    #[test]
    fn pooled_resize_grows_shrinks_and_preserves_contents() {
        let mut buf = Buffer::with_pool(64 * 1024, test_pool());

        // Small sizes stay on the connection-owned allocation.
        buf.resize_buffer(512).unwrap();
        buf.data_buffer[..4].copy_from_slice(&[1, 2, 3, 4]);
        assert!(buf.data_buffer.capacity() <= 64 * 1024);

        // Growth beyond the threshold leases a power-of-two pooled buffer
        // and preserves existing contents.
        buf.resize_buffer(100_000).unwrap();
        assert_eq!(buf.data_buffer.len(), 100_000);
        assert_eq!(buf.data_buffer.capacity(), 128 * 1024);
        assert_eq!(&buf.data_buffer[..4], &[1, 2, 3, 4]);

        // Large-to-large shrink keeps the lease (no realloc churn).
        let leased_ptr = buf.data_buffer.as_ptr();
        buf.resize_buffer(90_000).unwrap();
        assert_eq!(buf.data_buffer.as_ptr(), leased_ptr);
        assert_eq!(buf.data_buffer.capacity(), 128 * 1024);

        // Shrinking back below the threshold returns the lease to the
        // pool and keeps a small buffer, contents preserved.
        buf.resize_buffer(256).unwrap();
        assert_eq!(&buf.data_buffer[..4], &[1, 2, 3, 4]);
        assert!(buf.data_buffer.capacity() < 128 * 1024);

        // The returned lease is reused by the next big growth.
        buf.resize_buffer(100_000).unwrap();
        assert_eq!(buf.data_buffer.as_ptr(), leased_ptr);
    }

    /// A threshold below the size of the buffer a connection starts with must
    /// not make every resize allocate: the small buffer is not a lease.
    #[test]
    fn pooled_resize_of_a_small_buffer_does_not_allocate() {
        let mut buf = Buffer::with_pool(512, test_pool());

        buf.resize_buffer(100).unwrap();
        let ptr = buf.data_buffer.as_ptr();
        for size in [200, 50, 400, 100] {
            buf.resize_buffer(size).unwrap();
            assert_eq!(
                buf.data_buffer.as_ptr(),
                ptr,
                "a resize to {size} bytes that fits the buffer must keep it"
            );
        }
    }

    /// B9, by enumeration (Kani does not finish on it). A buffer with a pool
    /// and one without, after the same three resizes, for every combination
    /// of the sizes around each boundary and every threshold below: the
    /// same length and the same bytes, what was written kept as far as
    /// every resize reached and zero where a resize added bytes. And the
    /// accounting: a buffer above the threshold is a lease of the class of
    /// its size, and nothing above the threshold is held for a size under.
    #[test]
    fn pooled_and_plain_resize_agree_at_every_boundary() {
        const SIZES: [usize; 14] = [
            0, 1, 512, 1023, 1024, 1025, 8191, 8192, 8193, 16_384, 16_385, 70_000, 1_048_576,
            1_048_577,
        ];
        const THRESHOLDS: [usize; 7] = [0, 512, 1024, 2000, 8192, 10_000, 65_536];
        let fill = |data: &mut Vec<u8>| {
            for (i, byte) in data.iter_mut().enumerate() {
                *byte = (i % 251) as u8 + 1;
            }
        };
        let class = |size: usize| {
            if size > 1_048_576 {
                size
            } else {
                size.max(8192).next_power_of_two()
            }
        };

        for threshold in THRESHOLDS {
            for first in SIZES {
                for second in SIZES {
                    for third in SIZES {
                        let pool = test_pool();
                        let mut pooled = Buffer::with_pool(threshold, pool.clone());
                        let mut plain = Buffer::new(threshold);
                        pooled.resize_buffer(first).unwrap();
                        plain.resize_buffer(first).unwrap();
                        fill(&mut pooled.data_buffer);
                        fill(&mut plain.data_buffer);

                        let mut written = first;
                        for size in [second, third] {
                            let before = pooled.data_buffer.capacity();
                            pooled.resize_buffer(size).unwrap();
                            plain.resize_buffer(size).unwrap();
                            written = written.min(size);
                            let case = (threshold, first, second, third);

                            assert_eq!(pooled.data_buffer.len(), size, "{case:?}");
                            assert!(pooled.data_buffer == plain.data_buffer, "{case:?}");
                            assert!(
                                pooled.data_buffer[..written]
                                    .iter()
                                    .enumerate()
                                    .all(|(i, byte)| *byte == (i % 251) as u8 + 1),
                                "{case:?}: bytes written are kept"
                            );
                            assert!(
                                pooled.data_buffer[written..].iter().all(|byte| *byte == 0),
                                "{case:?}: bytes added are zero"
                            );

                            let capacity = pooled.data_buffer.capacity();
                            if size > threshold && size > before {
                                assert_eq!(capacity, class(size), "{case:?}: a lease");
                            }
                            if size <= threshold {
                                assert!(
                                    capacity <= threshold.max(INITIAL_BUFFER_SIZE),
                                    "{case:?}: {capacity} bytes held for a size under the threshold"
                                );
                            }
                        }
                    }
                }
            }
        }
    }

    #[test]
    fn unpooled_resize_behaves_like_before() {
        let mut buf = Buffer::new(64 * 1024);
        buf.resize_buffer(100_000).unwrap();
        buf.resize_buffer(256).unwrap();
        // Legacy behavior: shrink_to_fit deallocates down to the size.
        assert!(buf.data_buffer.capacity() < 1024);
    }

    fn read_heavy_write_policy() -> WritePolicy {
        let mut policy = WritePolicy::default();
        policy.base_policy.read_mode_sc = ReadModeSc::Linearize;
        policy.base_policy.read_mode_ap = ReadModeAp::All;
        policy.base_policy.use_compression = true;
        policy
    }

    fn header_buffer() -> Buffer {
        let mut buf = Buffer::new(0);
        buf.begin();
        buf.size_buffer().unwrap();
        buf
    }

    // Pure writes (put/delete/touch/UDF/background execute) must not carry
    // read-mode or response-compression flags — Java writeHeaderWrite and
    // Go writeHeaderWrite leave them clear.
    #[test]
    fn pure_write_header_leaves_read_flags_clear() {
        let policy = read_heavy_write_policy();
        let mut buf = header_buffer();
        buf.write_header_write(&policy, 0, INFO2_WRITE, 1, 1);

        assert_eq!(
            buf.data_buffer[9] & (INFO1_READ_MODE_AP_ALL | INFO1_COMPRESS_RESPONSE),
            0,
            "info1 read flags must stay clear on pure writes"
        );
        assert_eq!(
            buf.data_buffer[11] & (INFO3_SC_READ_TYPE | INFO3_SC_READ_RELAX),
            0,
            "info3 SC read bits must stay clear on pure writes"
        );
    }

    // Operate commands containing a write may also read, so SC/AP read
    // modes and response compression apply — Java/Go writeHeaderReadWrite.
    #[test]
    fn operate_write_header_sets_read_flags() {
        let policy = read_heavy_write_policy();
        let mut buf = header_buffer();
        buf.write_header_read_write(&policy, INFO1_READ, INFO2_WRITE, 1, 2);

        assert_eq!(
            buf.data_buffer[9] & (INFO1_READ_MODE_AP_ALL | INFO1_COMPRESS_RESPONSE),
            INFO1_READ_MODE_AP_ALL | INFO1_COMPRESS_RESPONSE
        );
        assert_eq!(
            buf.data_buffer[11] & (INFO3_SC_READ_TYPE | INFO3_SC_READ_RELAX),
            INFO3_SC_READ_TYPE,
            "Linearize maps to SC_READ_TYPE only"
        );
    }

    // 0x8 = return key-specific error code when an error stops the batch
    // response (Java CLIENT-1720); always set, like the Java client.
    #[test]
    fn batch_flags_always_include_key_error_bit() {
        let mut policy = BatchPolicy::default();
        policy.allow_inline = false;
        policy.allow_inline_ssd = false;
        policy.respond_all_keys = false;
        assert_eq!(Buffer::get_batch_flags(&policy), 0x8);

        policy.allow_inline = true;
        policy.allow_inline_ssd = true;
        policy.respond_all_keys = true;
        assert_eq!(Buffer::get_batch_flags(&policy), 0x8 | 0x1 | 0x2 | 0x4);
    }

    // f32 bins widen losslessly to the 8-byte double particle instead of
    // panicking (Java parity: Float and Double both store as doubles).
    #[test]
    fn f32_bin_value_writes_as_double_particle() {
        let value = crate::Value::from(1.5f32);
        let mut buf = Buffer::new(0);
        buf.begin();
        buf.size_buffer().unwrap();
        buf.data_offset = 0;
        let written = value.write_to(&mut buf).unwrap();
        assert_eq!(written, 8);
        assert_eq!(buf.data_buffer[..8], 1.5f64.to_be_bytes());
    }

    /// Helper: build a Buffer that looks like a real command was written.
    /// Returns `(buffer, uncompressed_payload)` where `uncompressed_payload` is
    /// the command bytes at `[compress_offset .. data_offset]` before `end()` is called.
    fn make_command_buffer(payload_size: usize, use_compress: bool) -> Buffer {
        let mut buf = Buffer::new(0);
        buf.set_compress(use_compress, DEFAULT_COMPRESS_THRESHOLD);
        buf.begin();

        // Simulate writing a header via write_header (read-only command)
        let b = buf.compress_offset;
        buf.size_buffer().unwrap();
        // Manually fill the header area
        buf.data_buffer[b + 8] = MSG_REMAINING_HEADER_SIZE;
        buf.data_buffer[b + 9] = INFO1_READ;
        for i in 10..26 {
            buf.data_buffer[b + i] = 0;
        }
        buf.data_offset = b + MSG_TOTAL_HEADER_SIZE as usize;

        // Append payload bytes to reach the desired size
        let total = b + MSG_TOTAL_HEADER_SIZE as usize + payload_size;
        buf.data_buffer.resize(total, 0);
        for i in (b + MSG_TOTAL_HEADER_SIZE as usize)..total {
            buf.data_buffer[i] = (i % 251) as u8; // deterministic pattern
        }
        buf.data_offset = total;

        buf.end();
        buf
    }

    #[test]
    fn set_compress_sets_offset() {
        let mut buf = Buffer::new(0);
        assert_eq!(buf.compress_offset, 0);

        buf.set_compress(true, DEFAULT_COMPRESS_THRESHOLD);
        assert_eq!(buf.compress_offset, 16);
        assert_eq!(buf.compress_threshold, DEFAULT_COMPRESS_THRESHOLD);

        buf.set_compress(false, DEFAULT_COMPRESS_THRESHOLD);
        assert_eq!(buf.compress_offset, 0);
    }

    #[test]
    fn set_compress_records_threshold() {
        let mut buf = Buffer::new(0);
        buf.set_compress(true, 4096);
        assert_eq!(buf.compress_threshold, 4096);
    }

    #[test]
    fn begin_accounts_for_compress_offset() {
        let mut buf = Buffer::new(0);

        buf.set_compress(false, DEFAULT_COMPRESS_THRESHOLD);
        buf.begin();
        assert_eq!(buf.data_offset, MSG_TOTAL_HEADER_SIZE as usize);

        buf.set_compress(true, DEFAULT_COMPRESS_THRESHOLD);
        buf.begin();
        assert_eq!(buf.data_offset, 16 + MSG_TOTAL_HEADER_SIZE as usize);
    }

    #[test]
    fn end_writes_proto_at_compress_offset() {
        // Without compression: proto at [0..8]
        let buf_no = make_command_buffer(100, false);
        let proto_no = NetworkEndian::read_u64(&buf_no.data_buffer[0..8]);
        let msg_type_no = ((proto_no >> 48) & 0xFF) as u8;
        assert_eq!(msg_type_no, AS_MSG_TYPE);

        // With compression: proto at [16..24]
        let buf_yes = make_command_buffer(100, true);
        let proto_yes = NetworkEndian::read_u64(&buf_yes.data_buffer[16..24]);
        let msg_type_yes = ((proto_yes >> 48) & 0xFF) as u8;
        assert_eq!(msg_type_yes, AS_MSG_TYPE);

        // The first 16 bytes should be zeroed (reserved for compress header)
        assert!(buf_yes.data_buffer[0..16].iter().all(|&b| b == 0));
    }

    #[test]
    fn compress_below_threshold_returns_uncompressed() {
        // A small command (header + 10 bytes payload = 40 bytes total, well below 128)
        let mut buf = make_command_buffer(10, true);
        let original_buf_len = buf.data_buffer.len();

        buf.compress().unwrap();

        // Should have shifted data to position 0 (removed the 16-byte pad)
        assert_eq!(buf.data_buffer.len(), original_buf_len - 16);
        assert_eq!(buf.data_offset, buf.data_buffer.len());

        // Proto header should be at [0..8] with type AS_MSG_TYPE (3), not compressed
        let proto = NetworkEndian::read_u64(&buf.data_buffer[0..8]);
        let msg_type = ((proto >> 48) & 0xFF) as u8;
        assert_eq!(msg_type, AS_MSG_TYPE);
    }

    #[test]
    fn compress_threshold_is_configurable() {
        // Payload (=200 bytes total command) sits above the default 128
        // gate but below a custom 4096-byte gate. With the higher gate
        // configured, `compress()` must short-circuit and leave the
        // buffer uncompressed (the proto header should still be the
        // plain `AS_MSG_TYPE`, not `AS_MSG_TYPE_COMPRESSED`).
        let payload_size = 200;
        let mut buf = make_command_buffer(payload_size, true);
        // Override the default gate baked in by `make_command_buffer`
        // *after* the command was built — `compress()` only consults
        // `compress_threshold` at compress-time, so a late override is
        // sufficient (and matches how a per-policy threshold would be
        // wired through `set_compress`).
        buf.compress_threshold = 4096;

        buf.compress().unwrap();

        let proto = NetworkEndian::read_u64(&buf.data_buffer[0..8]);
        let msg_type = ((proto >> 48) & 0xFF) as u8;
        assert_eq!(
            msg_type, AS_MSG_TYPE,
            "configured gate should suppress compression below threshold"
        );
    }

    // Compress `buf` and verify the full send+receive cycle: the wire
    // message must either be a valid compressed proto that inflates back
    // to the original bytes, or the untouched original (fallback). Returns
    // true if the message went out compressed.
    fn assert_compression_cycle(mut buf: Buffer) -> bool {
        let uncompressed = buf.data_buffer[buf.compress_offset..].to_vec();
        buf.compress().unwrap();

        let proto = NetworkEndian::read_u64(&buf.data_buffer[0..8]);
        let msg_type = ((proto >> 48) & 0xFF) as u8;

        if msg_type == AS_MSG_TYPE_COMPRESSED {
            let compressed_payload_size = (proto & 0x0000_FFFF_FFFF_FFFF) as usize;
            let stored_size = NetworkEndian::read_u64(&buf.data_buffer[8..16]) as usize;
            assert_eq!(stored_size, uncompressed.len(), "stored uncompressed size");
            assert_eq!(
                buf.data_buffer.len(),
                16 + compressed_payload_size - 8,
                "buffer truncated to exact compressed message size"
            );
            // A compressed message must actually be smaller than the original.
            assert!(buf.data_buffer.len() < uncompressed.len());

            // Receive side: inflate like Connection does and compare.
            let compressed_data = &buf.data_buffer[16..];
            let mut decoder = ZlibDecoder::new(compressed_data);
            let mut decompressed = vec![0u8; stored_size];
            decoder.read_exact(&mut decompressed).unwrap();
            assert_eq!(decompressed, uncompressed, "inflate round-trip");
            true
        } else {
            assert_eq!(msg_type, AS_MSG_TYPE);
            assert_eq!(&buf.data_buffer[..], &uncompressed[..], "fallback intact");
            false
        }
    }

    fn fill_random(buf: &mut Buffer) {
        let start = buf.compress_offset + MSG_TOTAL_HEADER_SIZE as usize;
        let end = buf.data_buffer.len();
        let mut state: u32 = 0x9E37_79B9;
        for byte in &mut buf.data_buffer[start..end] {
            state ^= state << 13;
            state ^= state >> 17;
            state ^= state << 5;
            *byte = (state >> 24) as u8;
        }
    }

    // Send/receive compression across many message sizes, including the
    // edge cases: the 128-byte threshold boundary, the 64KB encoder chunk
    // boundaries, multi-chunk payloads, and a >1MiB message.
    #[test]
    fn compress_size_sweep_round_trips() {
        const STEP: usize = 64 * 1024; // encoder chunking stride
        let header = MSG_TOTAL_HEADER_SIZE as usize;
        // Target UNCOMPRESSED message sizes (header + payload).
        let targets = [
            header,                         // minimal message, far below threshold
            DEFAULT_COMPRESS_THRESHOLD,     // exactly at threshold: stays plain
            DEFAULT_COMPRESS_THRESHOLD + 1, // first compressible size
            512,
            STEP - 1, // just under one encoder chunk
            STEP,     // exactly one chunk
            STEP + 1, // chunk + 1 trailing byte
            2 * STEP,
            3 * STEP + 7,     // several chunks + remainder
            1024 * 1024 + 13, // > 1MiB
        ];

        for target in targets {
            let payload = target - header;
            let compressed = assert_compression_cycle(make_command_buffer(payload, true));
            if target <= DEFAULT_COMPRESS_THRESHOLD {
                assert!(!compressed, "size {target}: at/below threshold stays plain");
            } else if target >= 512 {
                // Comfortably-sized compressible payloads must actually
                // compress. (Just-over-threshold messages may legally take
                // the no-shrink fallback: zlib framing + the 16-byte
                // compressed header can exceed a ~130-byte message.)
                assert!(
                    compressed,
                    "size {target}: compressible payload must shrink"
                );
            }
        }
    }

    // High-entropy payloads across the same size spectrum: every size must
    // either compress-and-round-trip or fall back to the intact plain
    // message — never corrupt, never panic.
    #[test]
    fn compress_size_sweep_incompressible_never_corrupts() {
        const STEP: usize = 64 * 1024;
        let header = MSG_TOTAL_HEADER_SIZE as usize;
        for target in [
            DEFAULT_COMPRESS_THRESHOLD + 1,
            300,
            STEP,
            STEP + 1,
            2 * STEP + 3,
        ] {
            let mut buf = make_command_buffer(target - header, true);
            fill_random(&mut buf);
            // Small high-entropy payloads must take the fallback; for the
            // larger ones zlib's framing overhead amortizes, so either
            // outcome is legal — the cycle assertions are what matter.
            let compressed = assert_compression_cycle(buf);
            if target <= 300 {
                assert!(!compressed, "size {target}: random bytes must not shrink");
            }
        }
    }

    // Compression on a pool-leased buffer: the in-place compression grows
    // the buffer through the pool (power-of-two lease) and must round-trip
    // exactly like an unpooled one.
    #[test]
    fn compress_with_pooled_buffer_round_trips() {
        let payload = 300 * 1024; // forces a pooled lease and several chunks
        let mut buf = Buffer::with_pool(64 * 1024, test_pool());
        buf.set_compress(true, DEFAULT_COMPRESS_THRESHOLD);
        buf.begin();
        let b = buf.compress_offset;
        buf.size_buffer().unwrap();
        buf.data_buffer[b + 8] = MSG_REMAINING_HEADER_SIZE;
        buf.data_buffer[b + 9] = INFO1_READ;
        for i in 10..26 {
            buf.data_buffer[b + i] = 0;
        }
        let total = b + MSG_TOTAL_HEADER_SIZE as usize + payload;
        buf.resize_buffer(total).unwrap();
        for i in (b + MSG_TOTAL_HEADER_SIZE as usize)..total {
            buf.data_buffer[i] = (i % 251) as u8;
        }
        buf.data_offset = total;
        buf.end();

        assert!(assert_compression_cycle(buf));
    }

    // Incompressible (high-entropy) payloads over the threshold fall back
    // to the plain uncompressed message — Java parity: compression is only
    // used when it actually shrinks the request.
    #[test]
    fn compress_incompressible_payload_falls_back_uncompressed() {
        let payload_size = 300;
        let mut buf = make_command_buffer(payload_size, true);

        // Overwrite the compressible pattern with pseudo-random bytes.
        let start = buf.compress_offset + MSG_TOTAL_HEADER_SIZE as usize;
        let end = buf.data_buffer.len();
        let mut state: u32 = 0x9E37_79B9;
        for byte in &mut buf.data_buffer[start..end] {
            state ^= state << 13;
            state ^= state >> 17;
            state ^= state << 5;
            *byte = (state >> 24) as u8;
        }
        let uncompressed = buf.data_buffer[16..].to_vec();

        buf.compress().unwrap();

        // Fallback: plain (non-compressed) proto message shifted to offset 0.
        let proto = NetworkEndian::read_u64(&buf.data_buffer[0..8]);
        let msg_type = ((proto >> 48) & 0xFF) as u8;
        assert_eq!(msg_type, AS_MSG_TYPE, "expected uncompressed fallback");
        assert_eq!(&buf.data_buffer[..], &uncompressed[..]);
    }

    #[test]
    fn compress_round_trip() {
        // Build a command large enough to trigger compression (> 128 bytes payload)
        let payload_size = 500;
        let mut buf = make_command_buffer(payload_size, true);

        // Save the uncompressed command bytes (at [16..buf_len])
        let uncompressed = buf.data_buffer[16..].to_vec();

        buf.compress().unwrap();

        // Verify compressed message structure
        let proto = NetworkEndian::read_u64(&buf.data_buffer[0..8]);
        let msg_type = ((proto >> 48) & 0xFF) as u8;
        let compressed_payload_size = (proto & 0x0000_FFFF_FFFF_FFFF) as usize;
        assert_eq!(msg_type, AS_MSG_TYPE_COMPRESSED);

        // compressed_payload_size includes the 8-byte uncompressed size field
        assert!(compressed_payload_size >= 8);

        let stored_uncompressed_size = NetworkEndian::read_u64(&buf.data_buffer[8..16]) as usize;
        assert_eq!(stored_uncompressed_size, uncompressed.len());

        // Decompress and verify round-trip
        let compressed_data = &buf.data_buffer[16..16 + compressed_payload_size - 8];
        let mut decoder = ZlibDecoder::new(compressed_data);
        let mut decompressed = vec![0u8; stored_uncompressed_size];
        decoder.read_exact(&mut decompressed).unwrap();

        assert_eq!(decompressed, uncompressed);
    }

    #[test]
    fn compress_without_pad_is_noop() {
        // compress_offset == 0: compress() should detect nothing above threshold
        // since the command itself is only 30 + 10 = 40 bytes.
        let mut buf = make_command_buffer(10, false);
        let before = buf.data_buffer.clone();

        buf.compress().unwrap();

        assert_eq!(buf.data_buffer, before);
    }

    #[test]
    fn compress_large_payload_round_trip() {
        // Test with a payload larger than the 64KB chunk step
        let payload_size = 128 * 1024;
        let mut buf = make_command_buffer(payload_size, true);

        let uncompressed = buf.data_buffer[16..].to_vec();
        buf.compress().unwrap();

        // Verify message type
        let proto = NetworkEndian::read_u64(&buf.data_buffer[0..8]);
        let msg_type = ((proto >> 48) & 0xFF) as u8;
        assert_eq!(msg_type, AS_MSG_TYPE_COMPRESSED);

        // Compressed should be smaller than uncompressed for patterned data
        assert!(buf.data_buffer.len() < 16 + uncompressed.len());

        // Round-trip
        let compressed_payload_size = (proto & 0x0000_FFFF_FFFF_FFFF) as usize;
        let stored_uncompressed_size = NetworkEndian::read_u64(&buf.data_buffer[8..16]) as usize;
        let compressed_data = &buf.data_buffer[16..16 + compressed_payload_size - 8];

        let mut decoder = ZlibDecoder::new(compressed_data);
        let mut decompressed = vec![0u8; stored_uncompressed_size];
        decoder.read_exact(&mut decompressed).unwrap();

        assert_eq!(decompressed, uncompressed);
    }

    #[test]
    fn write_timeout_respects_compress_offset() {
        let mut buf = make_command_buffer(100, false);
        buf.write_timeout(42_000);
        let val_no_pad = NetworkEndian::read_u32(&buf.data_buffer[22..26]);
        assert_eq!(val_no_pad, 42_000);

        let mut buf = make_command_buffer(100, true);
        buf.write_timeout(42_000);
        let val_with_pad = NetworkEndian::read_u32(&buf.data_buffer[16 + 22..16 + 26]);
        assert_eq!(val_with_pad, 42_000);
    }

    #[test]
    fn connection_inflate_round_trip() {
        // Simulate what Connection::inflate does: given compressed data and
        // uncompressed size, decompress and verify the inner proto header.
        let payload_size = 300;
        let mut buf = make_command_buffer(payload_size, true);
        let uncompressed = buf.data_buffer[16..].to_vec();

        buf.compress().unwrap();

        // Extract compressed data (what the server would send)
        let proto = NetworkEndian::read_u64(&buf.data_buffer[0..8]);
        let compressed_payload_size = (proto & 0x0000_FFFF_FFFF_FFFF) as usize;
        let stored_uncompressed_size = NetworkEndian::read_u64(&buf.data_buffer[8..16]) as usize;
        let compressed_data = &buf.data_buffer[16..16 + compressed_payload_size - 8];

        // Decompress like Connection::inflate would
        let mut decoder = ZlibDecoder::new(compressed_data);
        let mut decompressed = vec![0u8; stored_uncompressed_size];
        decoder.read_exact(&mut decompressed).unwrap();

        // The decompressed data should start with a valid proto header
        let inner_proto = NetworkEndian::read_u64(&decompressed[0..8]);
        let inner_msg_type = ((inner_proto >> 48) & 0xFF) as u8;
        let inner_version = ((inner_proto >> 56) & 0xFF) as u8;
        assert_eq!(inner_version, CL_MSG_VERSION);
        assert_eq!(inner_msg_type, AS_MSG_TYPE);

        // And the body should match
        assert_eq!(decompressed, uncompressed);
    }

    // Verbosity bit math — ported from Go's error_detail_parser_test.go
    // "verbosity bit math" Context.
    #[test]
    fn verbosity_shift_and_mask_constants_are_consistent() {
        assert_eq!(INFO4_ERROR_VERBOSITY_SHIFT, 5);
        assert_eq!(INFO4_ERROR_VERBOSITY_MASK, 0x60);
        // Mask must cover exactly two bits at the shift position.
        assert_eq!(
            0x03u8 << INFO4_ERROR_VERBOSITY_SHIFT,
            INFO4_ERROR_VERBOSITY_MASK
        );
    }

    #[test]
    fn error_verbosity_bits_pack_into_bits_5_6() {
        assert_eq!(error_verbosity_bits(0), 0x00);
        assert_eq!(error_verbosity_bits(1), 0x20);
        assert_eq!(error_verbosity_bits(2), 0x40);
        assert_eq!(error_verbosity_bits(3), 0x60);
    }

    #[test]
    fn in_range_verbosity_preserved_after_masking() {
        for v in 0u8..=3 {
            let actual = (v << INFO4_ERROR_VERBOSITY_SHIFT) & INFO4_ERROR_VERBOSITY_MASK;
            assert_eq!(actual, v << INFO4_ERROR_VERBOSITY_SHIFT);
        }
    }

    #[test]
    fn out_of_range_verbosity_cannot_corrupt_other_info4_bits() {
        let other_bits = !INFO4_ERROR_VERBOSITY_MASK;
        for v in [0u8, 1, 2, 3, 4, 8, 16, 255] {
            let written = error_verbosity_bits(v);
            assert_eq!(written & other_bits, 0);
            assert_eq!(written, written & INFO4_ERROR_VERBOSITY_MASK);
        }
        // Pre-mask these set bits OUTSIDE 5-6; result is 0.
        assert_eq!(error_verbosity_bits(4), 0);
        assert_eq!(error_verbosity_bits(8), 0);
        assert_eq!(error_verbosity_bits(16), 0);
    }

    fn test_key() -> Key {
        Key::new("ns", "set", Value::from("k")).unwrap()
    }

    #[test]
    fn read_header_carries_error_verbosity() {
        for (level, want) in [(0u8, 0x00u8), (1, 0x20), (2, 0x40), (3, 0x60)] {
            let policy = BasePolicy {
                error_detail_verbosity: level,
                ..BasePolicy::default()
            };
            let key = test_key();
            let mut buf = Buffer::new(0);
            buf.set_read(&policy, &key, &Bins::All).unwrap();
            // Byte 12 is INFO4; the proto header at [0..8] leaves it untouched.
            assert_eq!(
                buf.data_buffer[12] & INFO4_ERROR_VERBOSITY_MASK,
                want,
                "read header level {level}"
            );
        }
    }

    #[test]
    fn query_explain_header_carries_error_verbosity() {
        for (level, want) in [(0u8, 0x00u8), (1, 0x20), (2, 0x40), (3, 0x60)] {
            let policy = BasePolicy {
                error_detail_verbosity: level,
                ..BasePolicy::default()
            };
            let mut buf = Buffer::new(0);
            buf.set_query_explain(
                &policy,
                "test",
                Some("users"),
                &[0x02, b'$', b'.', b'a'],
                None,
                7,
                1_000,
            )
            .unwrap();
            assert_eq!(
                buf.data_buffer[12] & INFO4_ERROR_VERBOSITY_MASK,
                want,
                "query explain header level {level}"
            );
        }
    }

    #[test]
    fn write_header_carries_error_verbosity() {
        let mut policy = WritePolicy::default();
        policy.base_policy.error_detail_verbosity = 3;
        let key = test_key();
        let bins = [crate::Bin::new("b".to_string(), Value::from(1))];
        let mut buf = Buffer::new(0);
        buf.set_write(&policy, OperationType::Write, &key, &bins)
            .unwrap();
        assert_eq!(buf.data_buffer[12] & INFO4_ERROR_VERBOSITY_MASK, 0x60);
    }

    // Encode one response field: [len:u32 BE][type:u8][data...], len = data+1.
    fn encode_field(field_type: u8, data: &[u8]) -> Vec<u8> {
        let mut out = ((data.len() + 1) as u32).to_be_bytes().to_vec();
        out.push(field_type);
        out.extend_from_slice(data);
        out
    }

    #[test]
    fn ensure_and_remaining_track_the_read_cursor() {
        let mut buf = Buffer::new(0);
        buf.data_buffer = vec![1, 2, 3, 4];
        buf.data_offset = 1;
        assert_eq!(buf.remaining(), 3);
        assert!(buf.ensure(3).is_ok());
        assert!(buf.ensure(4).is_err());
        assert!(buf.read_blob(4).is_err());
        assert!(buf.read_str(4).is_err());
        assert_eq!(buf.read_blob(3).unwrap(), vec![2, 3, 4]);
        assert_eq!(buf.remaining(), 0);
    }

    #[test]
    fn a_skip_past_the_reply_is_an_error_and_moves_nothing() {
        let mut buf = Buffer::new(0);
        buf.data_buffer = vec![1, 2, 3, 4];
        buf.data_offset = 1;
        assert!(buf.skip(4).is_err());
        assert!(buf.skip(usize::MAX).is_err());
        assert_eq!(buf.data_offset, 1);
        buf.skip(3).unwrap();
        assert_eq!(buf.data_offset, 4);
        buf.skip(0).unwrap();
        assert!(buf.skip(1).is_err());
    }

    #[test]
    fn a_reply_smaller_than_its_header_has_no_body() {
        // The first nine bytes of a reply: version 2, type 3, the size of
        // what follows the first eight bytes, then the header's length.
        let header = |size: u64, header_length: u8| {
            let mut buf = Buffer::new(0);
            buf.data_buffer = ((2 << 56) | (3 << 48) | size).to_be_bytes().to_vec();
            buf.data_buffer.push(header_length);
            buf
        };
        assert_eq!(header(22, 22).body_size().unwrap(), 0);
        assert_eq!(header(100, 22).body_size().unwrap(), 78);
        for size in [0, 21] {
            let err = header(size, 22).body_size().expect_err("smaller than its header");
            assert!(matches!(err.kind(), crate::ErrorKind::BadResponse), "{err}");
        }
        // A header that is not all there.
        let mut cut = header(100, 22);
        cut.data_buffer.truncate(8);
        assert!(cut.body_size().is_err());
    }

    /// The fields of a reply, damaged in every small way, walked the three
    /// ways the client walks them: the cursor stays in the reply.
    #[test]
    fn any_field_section_is_walked_or_refused() {
        use crate::commands::as_msg_fields::AsMsgFields;

        let fields: Vec<u8> = [
            encode_field(FieldType::RecordVersion as u8, &[9, 0, 0, 0, 0, 0, 0]),
            encode_field(99, &[1, 2, 3]),
            encode_field(FieldType::ErrorMessage as u8, &[0x81, 0x01, 0x07]),
        ]
        .concat();
        let mut buf = Buffer::new(0);
        for damaged in crate::mangle::mangled(&fields) {
            for field_count in [3, 4] {
                buf.data_buffer.clone_from(&damaged);
                buf.data_offset = 0;
                let _ = buf.parse_response_fields(field_count);
                assert!(buf.data_offset <= damaged.len(), "{damaged:?}");

                buf.data_offset = 0;
                if buf.parse_fields_for_version(field_count).is_ok() {
                    assert!(buf.data_offset <= damaged.len(), "{damaged:?}");
                }

                let _ = AsMsgFields::from_buffer(&damaged, 0, field_count);
            }
        }
    }

    #[test]
    fn a_field_length_past_the_reply_stops_the_walk() {
        let mut buf = Buffer::new(0);
        // One field claiming 1000 bytes of error detail in a 7-byte reply.
        buf.data_buffer = vec![0x00, 0x00, 0x03, 0xe9, 45, 0xaa, 0xbb];
        buf.data_offset = 0;
        let parsed = buf.parse_response_fields(1);
        assert!(parsed.error_detail.is_none());
        // And a zero field length (no room for the type byte).
        buf.data_buffer = vec![0, 0, 0, 0, 45];
        buf.data_offset = 0;
        let parsed = buf.parse_response_fields(1);
        assert!(parsed.error_detail.is_none() && parsed.version.is_none());
    }

    fn parse_fields(fields: &[Vec<u8>]) -> ParsedFields {
        let mut buf = Buffer::new(0);
        buf.data_buffer = fields.iter().flatten().copied().collect();
        buf.data_offset = 0;
        buf.parse_response_fields(fields.len())
    }

    #[test]
    fn error_detail_field_is_parsed_from_response_fields() {
        // One field: len (u32 BE), type (ERROR_MESSAGE=45), then a {1:7} map.
        let detail = [0x81u8, 0x01, 0x07];
        let parsed = parse_fields(&[encode_field(FieldType::ErrorMessage as u8, &detail)]);
        let d = parsed.error_detail.expect("detail parsed");
        assert_eq!(d.sub_code, 7);
        assert!(parsed.version.is_none());
    }

    #[test]
    fn parse_response_fields_skips_non_error_message_field() {
        // fieldCount = 2 with an unknown field type followed by ERROR_MESSAGE.
        // {1: 1, 2: "ok"}
        let detail = [0x82u8, 0x01, 0x01, 0x02, 0xA2, b'o', b'k'];
        let parsed = parse_fields(&[
            encode_field(99, &[0x01, 0x02, 0x03]),
            encode_field(FieldType::ErrorMessage as u8, &detail),
        ]);
        let d = parsed.error_detail.expect("detail parsed");
        assert_eq!(d.message, "ok");
    }

    #[test]
    fn parse_response_fields_absent_error_message_yields_none() {
        // Only a record-version field present, no ERROR_MESSAGE.
        let parsed = parse_fields(&[encode_field(FieldType::RecordVersion as u8, &[0u8; 7])]);
        assert!(parsed.error_detail.is_none());
        assert!(parsed.version.is_some());
    }

    #[test]
    fn parse_response_fields_no_fields_yields_none() {
        let parsed = parse_fields(&[]);
        assert!(parsed.error_detail.is_none());
        assert!(parsed.version.is_none());
    }

    // ---- set_operate attribute bits (CLIENT-5102: RESPOND_ALL_OPS for
    // string ops; grouping mirrors Go/Java OperateArgs) ----

    /// Build an operate command and return `(read_attr, write_attr)`.
    fn operate_attrs(ops: &[crate::operations::Operation]) -> (u8, u8) {
        let key = test_key();
        let mut buf = Buffer::new(0);
        buf.set_operate(&WritePolicy::default(), &key, ops).unwrap();
        (buf.data_buffer[9], buf.data_buffer[10])
    }

    #[test]
    fn to_string_op_auto_sets_respond_all_ops() {
        use crate::operations::string as str_op;
        let (read_attr, write_attr) = operate_attrs(&[str_op::to_string("b")]);
        assert_ne!(read_attr & INFO1_READ, 0);
        assert_ne!(write_attr & INFO2_RESPOND_ALL_OPS, 0);
        // A read-only pipeline must not turn into a write.
        assert_eq!(write_attr & INFO2_WRITE, 0);
    }

    #[test]
    fn string_read_op_auto_sets_respond_all_ops_without_write() {
        use crate::operations::string as str_op;
        let (read_attr, write_attr) = operate_attrs(&[str_op::strlen("b")]);
        assert_ne!(read_attr & INFO1_READ, 0);
        assert_ne!(write_attr & INFO2_RESPOND_ALL_OPS, 0);
        assert_eq!(write_attr & INFO2_WRITE, 0);
    }

    #[test]
    fn string_modify_op_auto_sets_respond_all_ops_and_write() {
        use crate::operations::string as str_op;
        let policy = crate::operations::string::StringPolicy::default();
        let (_, write_attr) = operate_attrs(&[str_op::append(&policy, "b", "x")]);
        assert_ne!(write_attr & INFO2_RESPOND_ALL_OPS, 0);
        assert_ne!(write_attr & INFO2_WRITE, 0);
    }

    #[test]
    fn plain_scalar_read_does_not_set_respond_all_ops() {
        use crate::operations::scalar;
        let (read_attr, write_attr) = operate_attrs(&[scalar::get_bin("b")]);
        assert_ne!(read_attr & INFO1_READ, 0);
        assert_eq!(write_attr & INFO2_RESPOND_ALL_OPS, 0);
        assert_eq!(write_attr & INFO2_WRITE, 0);
    }

    #[test]
    fn simple_write_auto_sets_respond_all_ops() {
        // A silent write needs a slot of its own, or a later read's result
        // lands in the write's position.
        use crate::operations::scalar;
        let bin = crate::Bin::new("b".to_string(), crate::Value::from(1));
        let (read_attr, write_attr) = operate_attrs(&[
            scalar::get_bin("b"),
            scalar::add(&bin),
            scalar::get_bin("b"),
        ]);
        assert_ne!(read_attr & INFO1_READ, 0);
        assert_ne!(write_attr & INFO2_WRITE, 0);
        assert_ne!(write_attr & INFO2_RESPOND_ALL_OPS, 0);
    }

    #[test]
    fn lone_simple_write_also_sets_respond_all_ops() {
        // Uniform for one op too: the positional contract should not depend on
        // how many ops the caller happened to send.
        use crate::operations::scalar;
        let bin = crate::Bin::new("b".to_string(), crate::Value::from(1));
        let (_, write_attr) = operate_attrs(&[scalar::put(&bin)]);
        assert_ne!(write_attr & INFO2_RESPOND_ALL_OPS, 0);
    }

    #[test]
    fn get_all_suppresses_respond_all_ops() {
        use crate::operations::{scalar, string as str_op};
        // get() reads all bins (GET_ALL); RESPOND_ALL_OPS must be disabled
        // even though the string op would normally request it.
        let (read_attr, write_attr) = operate_attrs(&[scalar::get(), str_op::strlen("b")]);
        assert_ne!(read_attr & INFO1_GET_ALL, 0);
        assert_eq!(write_attr & INFO2_RESPOND_ALL_OPS, 0);
    }

    /// Scans the wire fields written after the message header, returning
    /// `(FieldType as u8, payload bytes)` pairs in wire order. Only valid
    /// for buffers with no trailing operations (e.g. `Bins::All`, which
    /// emits zero ops), since fields and ops share no length-prefixed
    /// framing that would let this stop at the field/op boundary otherwise.
    fn read_wire_fields(buf: &Buffer) -> Vec<(u8, Vec<u8>)> {
        let mut fields = Vec::new();
        let mut offset = buf.compress_offset + MSG_TOTAL_HEADER_SIZE as usize;
        while offset < buf.data_buffer.len() {
            let size = NetworkEndian::read_u32(&buf.data_buffer[offset..offset + 4]) as usize;
            let ftype = buf.data_buffer[offset + 4];
            let payload = buf.data_buffer[offset + 5..offset + 4 + size].to_vec();
            fields.push((ftype, payload));
            offset += 4 + size;
        }
        fields
    }

    fn query_buffer(stmt: &Statement, policy: &QueryPolicy) -> Buffer {
        let mut buf = Buffer::new(4096);
        let node = crate::cluster::node::test_node_with_version(crate::Version::new(8, 2, 1, 0));
        buf.set_query(
            QueryDirection::Foreground(policy),
            stmt,
            1,
            &node,
            None,
            None,
        )
        .unwrap();
        buf
    }

    fn field_payload(fields: &[(u8, Vec<u8>)], field_type: FieldType) -> Option<&Vec<u8>> {
        let code = field_type as u8;
        fields
            .iter()
            .find(|(ftype, _)| *ftype == code)
            .map(|(_, payload)| payload)
    }

    /// `info2` of the message header: proto header (8 bytes), header size,
    /// info1, then info2.
    fn info2_of(buf: &Buffer) -> u8 {
        buf.data_buffer[buf.compress_offset + 10]
    }

    #[test]
    fn a_plain_query_sends_neither_top_k_field() {
        use crate::{Bins, QueryPolicy, Statement};

        let stmt = Statement::new("test", "test", Bins::All);
        let fields = read_wire_fields(&query_buffer(&stmt, &QueryPolicy::default()));
        assert!(field_payload(&fields, FieldType::OrderBy).is_none());
        assert!(field_payload(&fields, FieldType::TopK).is_none());
    }

    #[test]
    fn an_order_key_without_k_is_sent_alone_for_the_server_to_refuse() {
        use crate::query::{Order, OrderByType};
        use crate::{Bins, QueryPolicy, Statement};

        let mut stmt = Statement::new("test", "test", Bins::All);
        stmt.set_order_by("score", OrderByType::Integer, Order::Desc);

        let fields = read_wire_fields(&query_buffer(&stmt, &QueryPolicy::default()));
        assert!(field_payload(&fields, FieldType::OrderBy).is_some());
        assert!(field_payload(&fields, FieldType::TopK).is_none());
    }

    #[test]
    fn order_by_and_top_k_encode_to_the_documented_wire_format() {
        use crate::query::order_by::{Order, OrderByType};
        use crate::{Bins, QueryPolicy, Statement};

        let mut stmt = Statement::new("test", "test", Bins::All);
        stmt.set_order_by("score", OrderByType::Bytes, Order::Desc);
        stmt.set_top_k(5);

        let fields = read_wire_fields(&query_buffer(&stmt, &QueryPolicy::default()));

        assert_eq!(
            field_payload(&fields, FieldType::OrderBy),
            Some(&vec![
                OrderByType::Bytes as u8,
                Order::Desc as u8,
                0,
                5,
                b's',
                b'c',
                b'o',
                b'r',
                b'e',
            ])
        );
        assert_eq!(
            field_payload(&fields, FieldType::TopK),
            Some(&5u32.to_be_bytes().to_vec())
        );
    }

    #[test]
    fn two_order_keys_encode_back_to_back_in_one_field() {
        use crate::query::order_by::{Order, OrderByType};
        use crate::{Bins, QueryPolicy, Statement};

        let mut stmt = Statement::new("test", "test", Bins::All);
        stmt.set_order_by("score", OrderByType::Double, Order::Desc);
        stmt.then_order_by("nm", OrderByType::Bytes, Order::Asc);
        stmt.set_top_k(7);

        let fields = read_wire_fields(&query_buffer(&stmt, &QueryPolicy::default()));
        assert_eq!(
            field_payload(&fields, FieldType::OrderBy),
            Some(&vec![
                OrderByType::Double as u8,
                Order::Desc as u8,
                0,
                5,
                b's',
                b'c',
                b'o',
                b'r',
                b'e',
                OrderByType::Bytes as u8,
                Order::Asc as u8,
                0,
                2,
                b'n',
                b'm',
            ])
        );
        assert_eq!(
            field_payload(&fields, FieldType::TopK),
            Some(&7u32.to_be_bytes().to_vec())
        );
    }

    #[test]
    fn top_k_with_an_operations_projection_asks_for_every_op_answer() {
        use crate::operations;
        use crate::query::{Order, OrderByType};
        use crate::{Bins, QueryPolicy, Statement};

        let policy = QueryPolicy::default();

        // Operations that read named bins: RESPOND_ALL_OPS set.
        let mut projected = Statement::new("test", "test", Bins::All);
        projected.set_operations(vec![operations::get_bin("id"), operations::get_bin("score")]);
        projected.set_order_by("score", OrderByType::Integer, Order::Desc);
        projected.set_top_k(3);
        assert_ne!(info2_of(&query_buffer(&projected, &policy)) & INFO2_RESPOND_ALL_OPS, 0);

        // An operation that reads all bins: the flag would be refused.
        let mut whole = Statement::new("test", "test", Bins::All);
        whole.set_operations(vec![operations::get()]);
        whole.set_order_by("score", OrderByType::Integer, Order::Desc);
        whole.set_top_k(3);
        assert_eq!(info2_of(&query_buffer(&whole, &policy)) & INFO2_RESPOND_ALL_OPS, 0);

        // No limit: not a Top-K query.
        let mut unranked = Statement::new("test", "test", Bins::All);
        unranked.set_operations(vec![operations::get_bin("score")]);
        assert_eq!(info2_of(&query_buffer(&unranked, &policy)) & INFO2_RESPOND_ALL_OPS, 0);

        // No operations at all.
        let mut plain = Statement::new("test", "test", Bins::All);
        plain.set_order_by("score", OrderByType::Integer, Order::Desc);
        plain.set_top_k(3);
        assert_eq!(info2_of(&query_buffer(&plain, &policy)) & INFO2_RESPOND_ALL_OPS, 0);
    }

    /// Every `as_msg_field` declares a size that matches what follows it.
    ///
    /// A server walks fields by following each header to the next, so an
    /// overstated size on any field but the last silently swallows the ones
    /// after it — and on the last it runs off the end of the message. The C
    /// server never notices the last one, which is why this went unseen: the
    /// batch-index field is written last, and its size was computed from the
    /// end of the *message header* rather than from the field's own offset.
    /// Anything written in between — a filter expression — made it overstate
    /// by exactly that much.
    #[test]
    fn a_batch_with_a_filter_declares_the_right_field_size() {
        use crate::expressions as exp;

        let key = crate::Key::new("test", "demo", crate::Value::from(1)).unwrap();
        let ops = vec![(
            BatchOperation::read(&crate::BatchReadPolicy::default(), key, crate::Bins::All),
            0usize,
        )];

        for filter in [
            None,
            Some(exp::ge(exp::int_bin("n".to_string()), exp::int_val(0))),
        ] {
            let described = if filter.is_some() {
                "with a filter expression"
            } else {
                "without one"
            };
            let mut policy = BatchPolicy::default();
            policy.base_policy.filter_expression = filter;

            let mut buf = Buffer::with_pool(64 * 1024, test_pool());
            buf.set_batch_operate(&policy, &ops).expect("encodes");

            // `end()` rewinds `data_offset` to the proto header it just wrote,
            // so the message runs from there for as far as that header says.
            let base = buf.compress_offset;
            let proto = NetworkEndian::read_u64(&buf.data_buffer[base..base + 8]);
            let msg_len = (proto & 0x0000_ffff_ffff_ffff) as usize;
            let msg = &buf.data_buffer[base + 8..base + 8 + msg_len];

            // Walk the fields the way a server does: each header says how far
            // to the next one.
            let n_fields = NetworkEndian::read_u16(&msg[18..20]) as usize;
            let mut at = MSG_TOTAL_HEADER_SIZE as usize - 8;

            for i in 0..n_fields {
                assert!(
                    at + 4 <= msg.len(),
                    "field {i} header runs past the message, {described}"
                );
                let sz = NetworkEndian::read_u32(&msg[at..at + 4]) as usize;
                assert!(
                    sz >= 1,
                    "field {i} declares no room for its own type byte, {described}"
                );
                at += 4 + sz;
                assert!(
                    at <= msg.len(),
                    "field {i} declares {sz} bytes but only {} remain, {described}",
                    msg.len().saturating_sub(at - sz),
                );
            }

            // And the walk lands exactly on the end of the fields, which is
            // where the operations would start. Overstating leaves it past the
            // end; understating leaves it short.
            assert_eq!(
                at,
                msg.len(),
                "walking the fields did not land on the end of the message, {described}"
            );
        }
    }

    // ---- encode-pass VECTOR detection (Buffer::contains_vector) ----
    //
    // The client-side vector safeguard keys off a single bit set while the
    // write pass serializes a command. These tests drive real command
    // builders and assert the bit tracks vectors anywhere in the payload:
    // top-level bins, CDT-nested values, filter expressions, and vector
    // distance expressions.

    fn q_vector() -> crate::Vector {
        crate::Vector::float32(vec![1.0, 2.0, 3.0])
    }

    fn vector_value() -> Value {
        Value::Vector(q_vector())
    }

    fn vector_filter() -> crate::expressions::Expression {
        crate::expressions::ge(
            crate::expressions::vector::euclidean_squared_distance(
                &q_vector(),
                crate::expressions::vector_bin("embedding".to_string()),
            ),
            crate::expressions::float_val(0.0),
        )
    }

    fn vector_distance_read_op() -> crate::operations::Operation {
        crate::operations::exp::read_exp(
            "dist",
            crate::expressions::vector::euclidean_squared_distance(
                &q_vector(),
                crate::expressions::vector_bin("embedding".to_string()),
            ),
            crate::operations::exp::ExpReadFlags::DEFAULT,
        )
    }

    fn write_policy_with_filter(filter: crate::expressions::Expression) -> WritePolicy {
        let mut policy = WritePolicy::default();
        policy.base_policy.filter_expression = Some(filter);
        policy
    }

    #[test]
    fn set_write_flags_vectors_anywhere_in_the_bins() {
        let key = test_key();

        let plain = [crate::Bin::new("b".to_string(), Value::from(1))];
        let top_level = [crate::Bin::new("b".to_string(), vector_value())];
        let in_list = [crate::Bin::new(
            "b".to_string(),
            Value::List(vec![Value::from(1), vector_value()]),
        )];
        let mut map = std::collections::HashMap::new();
        map.insert(Value::from("k"), vector_value());
        let in_map = [crate::Bin::new("b".to_string(), Value::HashMap(map))];

        // (bins, expected)
        let cases: [(&[crate::Bin], bool); 4] = [
            (&plain, false),
            (&top_level, true),
            (&in_list, true),
            (&in_map, true),
        ];
        for (bins, expected) in cases {
            let mut buf = Buffer::new(0);
            buf.set_write(&WritePolicy::default(), OperationType::Write, &key, bins)
                .unwrap();
            assert_eq!(buf.contains_vector(), expected);
        }
    }

    #[test]
    fn set_write_flags_a_vector_filter_expression() {
        let key = test_key();
        let bins = [crate::Bin::new("b".to_string(), Value::from(1))];
        let mut buf = Buffer::new(0);
        buf.set_write(
            &write_policy_with_filter(vector_filter()),
            OperationType::Write,
            &key,
            &bins,
        )
        .unwrap();
        assert!(buf.contains_vector());
    }

    #[test]
    fn set_operate_flags_cdt_nested_and_distance_vectors() {
        use crate::operations::{lists, scalar};
        let key = test_key();

        let plain = vec![scalar::get_bin("b")];
        let cdt_nested = vec![lists::append(&lists::ListPolicy::default(), "b", vector_value())];
        let distance = vec![vector_distance_read_op()];

        for (ops, expected) in [(plain, false), (cdt_nested, true), (distance, true)] {
            let mut buf = Buffer::new(0);
            buf.set_operate(&WritePolicy::default(), &key, &ops).unwrap();
            assert_eq!(buf.contains_vector(), expected);
        }
    }

    #[test]
    fn set_udf_flags_a_vector_argument() {
        let key = test_key();
        for (args, expected) in [
            (vec![Value::from(1)], false),
            (vec![vector_value()], true),
        ] {
            let mut buf = Buffer::new(0);
            buf.set_udf(&WritePolicy::default(), &key, "m", "f", &args)
                .unwrap();
            assert_eq!(buf.contains_vector(), expected);
        }
    }

    // A UDF call carries the transaction fields a write carries: the
    // transaction id field joins the key fields when the policy names a
    // transaction.
    #[test]
    fn set_udf_carries_the_transaction_id() {
        let key = test_key();
        let field_count = |buf: &Buffer| u16::from_be_bytes([buf.data_buffer[26], buf.data_buffer[27]]);

        let mut plain = Buffer::new(0);
        plain
            .set_udf(&WritePolicy::default(), &key, "m", "f", &[Value::from(1)])
            .unwrap();

        let txn = Arc::new(crate::txn::Txn::new());
        let mut policy = WritePolicy::default();
        policy.base_policy.txn = Some(txn.clone());
        let mut in_txn = Buffer::new(0);
        in_txn
            .set_udf(&policy, &key, "m", "f", &[Value::from(1)])
            .unwrap();

        assert_eq!(field_count(&in_txn), field_count(&plain) + 1);
        // `end()` rewinds the offset to the proto header; scan the whole buffer.
        let id = txn.id().to_le_bytes();
        assert!(
            in_txn.data_buffer.windows(8).any(|w| w == id),
            "the transaction id must be on the wire"
        );
        assert!(!plain.data_buffer.windows(8).any(|w| w == id));
    }

    #[test]
    fn set_query_flags_projection_and_filter_vectors() {
        let node = crate::cluster::node::test_node_with_version(crate::Version::new(8, 1, 3, 0));

        let plain = Statement::new("ns", "set", Bins::All);

        let mut projection = Statement::new("ns", "set", Bins::All);
        projection.set_operations(vec![vector_distance_read_op()]);

        for (stmt, filter, expected) in [
            (&plain, None, false),
            (&projection, None, true),
            (&plain, Some(vector_filter()), true),
        ] {
            let mut policy = QueryPolicy::default();
            policy.base_policy.filter_expression = filter;
            let mut buf = Buffer::new(4096);
            buf.set_query(
                QueryDirection::Foreground(&policy),
                stmt,
                1,
                &node,
                None,
                None,
            )
            .unwrap();
            assert_eq!(buf.contains_vector(), expected);
        }
    }

    #[test]
    fn set_batch_operate_flags_vector_payload_and_filter() {
        let key = crate::Key::new("ns", "set", Value::from(1)).unwrap();

        let read_op = (
            BatchOperation::read(&crate::BatchReadPolicy::default(), key.clone(), Bins::All),
            0usize,
        );
        let write_op = (
            BatchOperation::write(
                &crate::BatchWritePolicy::default(),
                key,
                vec![crate::operations::put(&crate::Bin::new(
                    "b".to_string(),
                    vector_value(),
                ))],
            ),
            0usize,
        );

        // Plain read: no vector.
        let mut buf = Buffer::with_pool(64 * 1024, test_pool());
        buf.set_batch_operate(&BatchPolicy::default(), std::slice::from_ref(&read_op))
            .unwrap();
        assert!(!buf.contains_vector());

        // Vector in a batched write op.
        let mut buf = Buffer::with_pool(64 * 1024, test_pool());
        buf.set_batch_operate(&BatchPolicy::default(), std::slice::from_ref(&write_op))
            .unwrap();
        assert!(buf.contains_vector());

        // Vector only in the shared batch filter expression.
        let mut policy = BatchPolicy::default();
        policy.base_policy.filter_expression = Some(vector_filter());
        let mut buf = Buffer::with_pool(64 * 1024, test_pool());
        buf.set_batch_operate(&policy, std::slice::from_ref(&read_op))
            .unwrap();
        assert!(buf.contains_vector());
    }

    #[test]
    fn read_family_flags_a_vector_filter_expression() {
        let key = test_key();
        let read_policy = {
            let mut p = ReadPolicy::default();
            p.base_policy.filter_expression = Some(vector_filter());
            p
        };

        let mut buf = Buffer::new(0);
        buf.set_read(
            &read_policy.base_policy,
            &key,
            &Bins::Some(vec!["b".to_string()]),
        )
        .unwrap();
        assert!(buf.contains_vector(), "set_read");

        let mut buf = Buffer::new(0);
        buf.set_exists(&read_policy, &key).unwrap();
        assert!(buf.contains_vector(), "set_exists");

        let mut buf = Buffer::new(0);
        buf.set_delete(&write_policy_with_filter(vector_filter()), &key)
            .unwrap();
        assert!(buf.contains_vector(), "set_delete");

        let mut buf = Buffer::new(0);
        buf.set_touch(&write_policy_with_filter(vector_filter()), &key)
            .unwrap();
        assert!(buf.contains_vector(), "set_touch");
    }

    // begin() clears the bit, so reusing a buffer across (re)sent commands —
    // as batch retries do — never carries a stale vector flag either way.
    #[test]
    fn rebuilding_a_command_resets_the_vector_flag() {
        let key = test_key();
        let vector_bin = [crate::Bin::new("b".to_string(), vector_value())];
        let plain_bin = [crate::Bin::new("b".to_string(), Value::from(1))];

        let mut buf = Buffer::new(0);
        buf.set_write(&WritePolicy::default(), OperationType::Write, &key, &vector_bin)
            .unwrap();
        assert!(buf.contains_vector());

        buf.set_write(&WritePolicy::default(), OperationType::Write, &key, &plain_bin)
            .unwrap();
        assert!(!buf.contains_vector(), "a plain rebuild must clear the flag");

        buf.set_operate(
            &WritePolicy::default(),
            &key,
            &[crate::operations::lists::append(
                &crate::operations::lists::ListPolicy::default(),
                "b",
                vector_value(),
            )],
        )
        .unwrap();
        assert!(buf.contains_vector(), "a vector rebuild must set the flag");
    }
}
