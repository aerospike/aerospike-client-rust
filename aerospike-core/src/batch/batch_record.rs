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

use crate::batch::row_rules;
use crate::{Error, Key, Record, ResultCode};
#[cfg(feature = "serialization")]
use serde::Serialize;

/// The key of a batch row and the outcome of the row.
///
/// A row has three states:
///
/// - Failed: [`error`](Self::error) is set.
/// - Succeeded: no error, and [`record`](Self::record) is set. Every
///   answered row has a record. For an operation that returns nothing, the
///   record has no bins.
/// - Pending (never answered): neither is set.
///
/// The accessors here read every attribute of a failure from that one
/// error: the result code, whether a write is in doubt, the node and the
/// extended detail from the server.
///
/// A row that the server answered `KeyNotFound` or `FilteredOut` is a failed
/// row, as the single-key `get` returns `Err` for it. The batch call still
/// succeeds, because the outcome of one key does not fail the call.
///
/// Serializes field for field: `key`, `record`, `error` (see the
/// serialization of [`Error`]), `has_write`.
#[cfg_attr(feature = "serialization", derive(Serialize))]
#[derive(Debug, Clone)]
pub struct BatchRecord {
    /// Key.
    pub key: Key,

    /// The record of the row after the batch call. `Some` for every answered
    /// row that did not fail (without bins for an operation that returns
    /// nothing, such as a delete). `None` for a pending row and for most
    /// failures. A UDF failure keeps its `FAILURE` bin here.
    pub record: Option<Record>,

    /// The failure, when the row failed. Everything about it — result code,
    /// in-doubt, node, server detail, cause chain — lives here.
    error: Option<Error>,

    /// Does this command contain a write operation.
    has_write: bool,
}

impl BatchRecord {
    /// An empty row for `key`, before the server has answered for it.
    ///
    /// `has_write` says whether the command of this row writes. Only a write
    /// row can be [`in_doubt`](Self::in_doubt).
    ///
    /// A new row is pending: no record, no error, no result code. The client
    /// fills the row as the batch runs, and the caller only reads it.
    ///
    /// ```
    /// use aerospike::{BatchRecord, Key, Value};
    ///
    /// let row = BatchRecord::new(Key::new("test", "demo", Value::Int(1))?, false);
    /// assert!(row.result_code().is_none());
    /// assert!(row.record.is_none() && row.error().is_none());
    /// assert!(!row.has_write());
    /// # Ok::<(), aerospike::Error>(())
    /// ```
    #[must_use]
    pub const fn new(key: Key, has_write: bool) -> Self {
        BatchRecord {
            key,
            record: None,
            error: None,
            has_write,
        }
    }

    /// Whether the batch operation of this row contains a write. Only a
    /// write row can be [`in_doubt`](Self::in_doubt). On
    /// [`ErrorKind::Commit`](crate::ErrorKind::Commit), this tells a verify
    /// (read) row from a roll (write) row.
    #[must_use]
    pub const fn has_write(&self) -> bool {
        self.has_write
    }

    /// The result code of the row: `Some(Ok)` on success, the code of the
    /// failure otherwise. `None` while the row has no outcome (the client
    /// never sent it, or the call ended before the server answered it).
    ///
    /// A client-side timeout gives [`ResultCode::Timeout`]. Any other
    /// client-side failure has no server code and gives `None` here, but
    /// [`error`](Self::error) still has it. One example is a row that a
    /// node left out of its answer: its error has
    /// [`ClientResultCode::NoResponse`](crate::ClientResultCode::NoResponse).
    #[must_use]
    pub fn result_code(&self) -> Option<ResultCode> {
        match (&self.error, &self.record) {
            (Some(e), _) => e
                .server_result_code()
                .or_else(|| e.is_client_timeout().then_some(ResultCode::Timeout)),
            (None, Some(_)) => Some(ResultCode::Ok),
            (None, None) => None,
        }
    }

    /// Whether the server may have applied the write although the row
    /// failed. This occurs after a client error, such as a timeout, on a
    /// command that the client sent. Never true for a read row.
    #[must_use]
    pub fn in_doubt(&self) -> bool {
        self.has_write && self.error().is_some_and(Error::in_doubt)
    }

    /// The failure of this row, with everything that an [`Error`] carries:
    /// [`matches`](Error::matches), [`node`](Error::node),
    /// [`server_error_detail`](Error::server_error_detail), the cause chain.
    /// `None` for a pending or successful row.
    #[must_use]
    pub const fn error(&self) -> Option<&Error> {
        self.error.as_ref()
    }

    /// The node of a failed row: the node that answered the row, or the
    /// node whose failure ended it. The form is `"<name>: <host:port>"`, as
    /// in [`Error::node`]. `None` for a pending or successful row.
    #[must_use]
    pub fn node(&self) -> Option<&str> {
        self.error().and_then(Error::node)
    }

    /// The extended error detail from the server for this row: subcode,
    /// message and expression trace. `None` when the row succeeded or the
    /// server sent no detail.
    ///
    /// The rules are the same as for the single-key commands: the request
    /// must ask for the detail with
    /// [`BasePolicy::error_detail_verbosity`](crate::policy::BasePolicy::error_detail_verbosity),
    /// and the server must be 8.2.0+. [`sub_code`](Self::sub_code) and
    /// [`server_message`](Self::server_message) read the two fields that
    /// callers use most.
    #[must_use]
    pub fn error_detail(&self) -> Option<&crate::ServerErrorDetail> {
        self.error().and_then(Error::server_error_detail)
    }

    /// The error subcode from the server for this row, or
    /// [`sub_code::NONE`](crate::server_error::sub_code::NONE) when there is
    /// none.
    ///
    /// A subcode has a meaning only together with
    /// [`result_code`](Self::result_code). Subcode values belong to their
    /// result code and are not unique across codes, so match on the pair.
    #[must_use]
    pub fn sub_code(&self) -> u32 {
        self.error()
            .map_or(crate::server_error::sub_code::NONE, Error::sub_code)
    }

    /// The text that the server sent to explain the failure of this row,
    /// if any.
    #[must_use]
    pub fn server_message(&self) -> Option<&str> {
        self.error().and_then(Error::server_message)
    }

    /// Record a successful answer. An answered row always holds a record —
    /// `None` here stands for an operation that returns nothing and is stored
    /// as a bin-less record — so [`result_code`](Self::result_code) reads `Ok`.
    pub(crate) fn set_ok(&mut self, record: Option<Record>) {
        self.error = None;
        self.record =
            Some(record.unwrap_or_else(|| Record::new(None, crate::IndexMap::new(), None, 0, 0)));
    }

    /// Record a failure: the error is kept and any record is dropped, so a row
    /// that fails after an earlier answer does not carry stale data. The
    /// error's own in-doubt flag is honoured only for a write row. A failure
    /// that comes with a record of its own (a UDF's `FAILURE` bin) assigns
    /// [`record`](Self::record) after this call.
    pub(crate) fn set_error(&mut self, error: Error) {
        self.record = None;
        self.error = Some(error);
    }

    /// Back to pending: no record, no error. A reused operation starts a call
    /// with a clean row.
    pub(crate) fn clear(&mut self) {
        self.record = None;
        self.error = None;
    }

    /// Whether the row has its outcome: a record or an error. A row that
    /// has one is not sent again, and its outcome is not replaced.
    pub(crate) const fn has_outcome(&self) -> bool {
        row_rules::settled(self.record.is_some(), self.error.is_some())
    }

    /// Stamp a row the server never answered with the failure that ended its
    /// command. The row takes a copy of `cause`: for a write row the copy
    /// keeps the cause's in-doubt flag (the request may have been applied),
    /// and an attached transaction is told so a later commit degrades to
    /// abort correctly; a read row can never be in doubt, so its copy is
    /// cleared. A row that already has an outcome is left alone.
    pub(crate) fn stamp_unanswered(
        &mut self,
        cause: &Error,
        txn: Option<&std::sync::Arc<crate::txn::Txn>>,
    ) {
        if self.has_outcome() {
            return;
        }
        let mut row_error = cause.clone();
        if self.has_write {
            if row_error.in_doubt() {
                if let Some(txn) = txn {
                    txn.on_write_in_doubt(&self.key);
                }
            }
        } else {
            row_error.clear_in_doubt();
        }
        self.error = Some(row_error);
    }
}
