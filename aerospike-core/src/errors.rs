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

//! Error and Result types for the Aerospike client.
//!
//! [`Error`] is an opaque struct. It carries the metadata common to every
//! failure and an [`ErrorKind`] that says what failed. The metadata is a
//! numeric [`result_code`](Error::result_code), the node, the iteration
//! count, the in-doubt flag, the errors of earlier tries and an optional
//! [`source`](std::error::Error::source).
//!
//! A server failure carries the server [`ResultCode`] value. Most
//! client-side failures carry a negative [`ClientResultCode`] value. A
//! client timeout, an invalid argument, an invalid namespace and a UDF
//! failure carry the positive code that the server uses for the same
//! condition.
//!
//! # Examples
//!
//! Handling an error returned by the client.
//!
//! ```rust,edition2021
//! use aerospike::*;
//!
//! # async fn example() -> Result<()> {
//! let hosts = std::env::var("AEROSPIKE_HOSTS").unwrap_or_else(|_| "127.0.0.1:3000".to_string());
//! let policy = ClientPolicy::default();
//! let client = Client::new(&policy, &hosts).await?;
//! let key = as_key!("test", "test", "someKey");
//! match client.get(&ReadPolicy::default(), &key, Bins::None).await {
//!     Ok(record) => {
//!         match record.time_to_live() {
//!             None => println!("record never expires"),
//!             Some(duration) => println!("ttl: {} secs", duration.as_secs()),
//!         }
//!     },
//!     Err(err) if err.server_result_code() == Some(ResultCode::KeyNotFoundError) => {
//!         println!("No such record: {}", key);
//!     },
//!     Err(err) => {
//!         println!("Error fetching record: {}", err);
//!         let mut source = std::error::Error::source(&err);
//!         while let Some(e) = source {
//!             println!("Caused by: {}", e);
//!             source = e.source();
//!         }
//!     }
//! }
//! # Ok(())
//! # }
//! ```

#![allow(missing_docs)]

use std::fmt;
use std::sync::LazyLock;

use regex::Regex;

use crate::commands::error_rules::{self, Answer};
use crate::{ClientResultCode, ResultCode};

/// The specific failure carried by an [`Error`].
///
/// [`Error`] holds the metadata common to every failure (result code, node,
/// iteration, in-doubt, sub-errors, cause). The kind says what went wrong.
#[derive(Debug)]
#[non_exhaustive]
pub enum ErrorKind {
    /// The server answered with a result code other than OK. The detail
    /// holds the extended error information of the server (subcode, message,
    /// expression trace) when
    /// [`BasePolicy::error_detail_verbosity`](crate::policy::BasePolicy::error_detail_verbosity)
    /// asked for it. See [`crate::ServerErrorDetail`], [`Error::sub_code`]
    /// and [`Error::server_message`].
    Server {
        /// The server result code.
        rc: ResultCode,
        /// Extended server-supplied error detail, when attached.
        detail: Option<Box<crate::ServerErrorDetail>>,
    },
    /// Client-side timeout: the deadline passed, or the command used all
    /// its retries, before an answer arrived. A timeout that the server
    /// reports is [`ErrorKind::Server`] with [`ResultCode::Timeout`].
    Timeout,
    /// Network or connection failure in the communication with the cluster.
    Connection,
    /// The connection pool had no ready connection. The client may have
    /// started a background task to open one, so try again shortly. The
    /// retry loop of a command waits on this error and does not count it as
    /// a retry.
    ConnectionPoolEmpty,
    /// The node already has its maximum number of connections.
    NoMoreConnections,
    /// The circuit breaker of the node is open: the node had too many errors
    /// within the configured `error_rate_window`. The client did *not* send
    /// the command to the server.
    MaxErrorRate,
    /// Cluster node is invalid or not currently active.
    InvalidNode,
    /// Invalid or unknown namespace.
    InvalidNamespace,
    /// One or more of the arguments passed to the client are invalid.
    InvalidArgument,
    /// The client could not process a server response:
    /// a reply cut short, a reply that declares a wrong length or size, a
    /// field of no length, or lists and maps nested deeper than 128 levels.
    /// The client checks every read of a reply and never reads past it.
    BadResponse,
    /// Parsing a peer string failed.
    ParsePeers,
    /// Executing a User-Defined Function (UDF) resulted in an error.
    UdfBadResponse,
    /// A scan or query record stream ended early. The cause (parse error,
    /// socket error, cancellation by the consumer), when known, is on
    /// [`source`](std::error::Error::source).
    StreamTerminated,
    /// A transaction commit failed. It carries the records of each stage,
    /// so that the caller can recover selectively. The error that caused
    /// it, if any, is on [`source`](std::error::Error::source). Returned by
    /// [`Client::commit`](crate::Client::commit).
    Commit {
        /// Which stage of the commit failed.
        error_type: crate::txn::CommitErrorType,
        /// Per-key outcomes of the verify phase. Empty when verify did not run.
        verify_records: Vec<crate::BatchRecord>,
        /// Per-key outcomes of the roll phase. Empty when roll did not run.
        roll_records: Vec<crate::BatchRecord>,
    },
    /// Untyped client-side error.
    Client,
    /// The address translator has no mapping for a server-advertised
    /// endpoint and
    /// [`ClientPolicy::translation_on_miss`](crate::ClientPolicy::translation_on_miss)
    /// is [`Strict`](crate::discovery::TranslationMissMode::Strict). Carries
    /// [`ClientResultCode::TranslationMiss`].
    TranslationMiss,
    /// A node was left with no address of its own: every address it has
    /// after translation is another node's `host:port` as well, or one
    /// of them is the socket of another live node.
    /// Carries [`ClientResultCode::TranslationCollision`].
    TranslationCollision,
    /// The seed candidate provider failed at client construction and the
    /// merge policy left no seed host to try. Carries
    /// [`ClientResultCode::SeedDiscoveryFailed`].
    SeedDiscoveryFailed,
    /// A node has no alternate access address while
    /// [`ClientPolicy::use_services_alternate`](crate::ClientPolicy::use_services_alternate)
    /// is set. Carries [`ClientResultCode::AlternateAddressMissing`].
    AlternateAddressMissing,
    /// Error interpreting a byte sequence as UTF-8.
    InvalidUtf8(::std::str::Utf8Error),
    /// Error during an I/O operation.
    Io(::std::io::Error),
    /// Error parsing an IP or socket address.
    ParseAddr(::std::net::AddrParseError),
    /// Error parsing a string as an integer.
    ParseInt(::std::num::ParseIntError),
}

/// Metadata common to every error — the "base class" half of the Java
/// `AerospikeException` hierarchy.
#[derive(Debug)]
struct ErrorInner {
    kind: ErrorKind,
    /// Java-compatible numeric code: server codes non-negative, client-side
    /// codes negative (see [`ClientResultCode`]).
    result_code: i32,
    /// Human-readable message. `None` falls back to a kind-derived default.
    message: Option<String>,
    /// Last node the command was attempted on, when known.
    node: Option<String>,
    /// Number of attempts before failing, when the retry loop recorded it.
    iteration: Option<u32>,
    /// Whether a write may have been applied despite the failure.
    in_doubt: bool,
    /// Errors from prior retry attempts of the same command.
    sub_errors: Vec<Error>,
    /// Underlying cause.
    source: Option<Box<Error>>,
}

/// Aerospike client and protocol errors.
///
/// See the [module docs](self) for the overall shape. Use
/// [`kind`](Error::kind) to dispatch on the specific failure. The accessors
/// ([`result_code`](Error::result_code), [`in_doubt`](Error::in_doubt),
/// [`node`](Error::node), [`iteration`](Error::iteration),
/// [`sub_errors`](Error::sub_errors)) read the metadata that every error
/// carries.
pub struct Error(Box<ErrorInner>);

impl fmt::Debug for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt(f)
    }
}

// ---------------------------------------------------------------------------
// Constructors
// ---------------------------------------------------------------------------

impl Error {
    /// Mark this error in doubt regardless of the retry-loop rule. For rows a
    /// command-level failure never answered: the request may have reached the
    /// server, and the row's copy of the failure must say so.
    pub(crate) fn force_in_doubt(&mut self) {
        self.0.in_doubt = true;
    }

    /// Clear in-doubt on this error and every cause. For a read row's copy of
    /// a write command's failure: a read can never be in doubt.
    pub(crate) fn clear_in_doubt(&mut self) {
        self.0.in_doubt = false;
        if let Some(s) = &mut self.0.source {
            s.clear_in_doubt();
        }
    }

    fn new(kind: ErrorKind, result_code: i32, message: Option<String>) -> Error {
        Error(Box::new(ErrorInner {
            kind,
            result_code,
            message,
            node: None,
            iteration: None,
            in_doubt: false,
            sub_errors: Vec::new(),
            source: None,
        }))
    }

    /// Server failure with the given result code, reporting node, and
    /// optional extended error detail.
    #[must_use]
    pub(crate) fn server_error(
        rc: ResultCode,
        node: impl Into<String>,
        detail: Option<Box<crate::ServerErrorDetail>>,
    ) -> Error {
        let mut e = Error::new(
            ErrorKind::Server { rc, detail },
            i32::from(u8::from(rc)),
            None,
        );
        e.0.node = Some(node.into());
        e
    }

    /// Server failure whose text arrived in the response body rather than as
    /// a result code alone — an info command's `FAIL:<code>:<message>`. The
    /// message becomes the base message; no node is recorded because info
    /// commands are not retried across nodes.
    #[must_use]
    pub(crate) fn server_error_with_message(rc: ResultCode, message: impl Into<String>) -> Error {
        Error::new(
            ErrorKind::Server { rc, detail: None },
            i32::from(u8::from(rc)),
            Some(message.into()),
        )
    }

    /// Server result code with no node and no message: for outcomes the client
    /// derives itself from a response set (a verify-failure code, a missing
    /// key re-injected for a batch row, a plan filtered out before it ran).
    /// The result code's description serves as the message.
    #[must_use]
    pub(crate) fn server_error_bare(rc: ResultCode) -> Error {
        Error::new(
            ErrorKind::Server { rc, detail: None },
            i32::from(u8::from(rc)),
            None,
        )
    }

    /// Failure reported in an info command's response body,
    /// `ERROR|FAIL[:<code>][:<message>]`, prefixed with the operation that
    /// issued it. The parsed code is the primary result code; a missing or
    /// out-of-range code falls back to `ServerError`, and a response that is
    /// not in the error format is kept whole as the message.
    #[must_use]
    pub(crate) fn info_command_failure(context: &str, response: &str) -> Error {
        static RE: LazyLock<Regex> = LazyLock::new(|| {
            Regex::new(r"^(?i)(fail|error)((:|=)(?P<code>[0-9]+))?((:|=)(?P<msg>.+))?$").unwrap()
        });
        let (rc, msg) = match RE.captures(response) {
            Some(caps) => {
                let rc = caps
                    .name("code")
                    .and_then(|c| c.as_str().parse::<u8>().ok())
                    .map_or(ResultCode::ServerError, ResultCode::from);
                let msg = caps.name("msg").map_or(response, |m| m.as_str());
                (rc, msg)
            }
            None => (ResultCode::ServerError, response),
        };
        Error::server_error_with_message(rc, format!("{context}: {msg}"))
    }

    /// Client-side timeout, not (yet) in-doubt. Write retry loops mark the
    /// error in-doubt via [`set_in_doubt`](Self::set_in_doubt) when at least
    /// one attempt reached the wire. Uses the `TIMEOUT` (9)
    /// result code; use [`max_retries_exceeded`](Self::max_retries_exceeded)
    /// when the retry budget (not the clock) ran out.
    #[must_use]
    pub(crate) fn timeout(msg: impl Into<String>) -> Error {
        Error::new(
            ErrorKind::Timeout,
            i32::from(u8::from(ResultCode::Timeout)),
            Some(msg.into()),
        )
    }

    /// Retry budget exhausted before the command completed
    /// (`MAX_RETRIES_EXCEEDED`).
    #[must_use]
    pub(crate) fn max_retries_exceeded(msg: impl Into<String>) -> Error {
        Error::new(
            ErrorKind::Timeout,
            ClientResultCode::MaxRetriesExceeded.into(),
            Some(msg.into()),
        )
    }

    /// Network/connection failure, not (yet) in-doubt. Write retry loops mark
    /// the error in-doubt via [`set_in_doubt`](Self::set_in_doubt) when at
    /// least one attempt reached the wire.
    #[must_use]
    pub(crate) fn connection(msg: impl Into<String>) -> Error {
        Error::new(
            ErrorKind::Connection,
            ClientResultCode::ServerNotAvailable.into(),
            Some(msg.into()),
        )
    }

    /// The connection pool had no ready connection (pacing signal).
    #[must_use]
    pub(crate) fn pool_empty() -> Error {
        Error::new(
            ErrorKind::ConnectionPoolEmpty,
            ClientResultCode::NoMoreConnections.into(),
            None,
        )
    }

    /// Exceeded max. number of connections per node.
    #[must_use]
    pub(crate) fn no_more_connections() -> Error {
        Error::new(
            ErrorKind::NoMoreConnections,
            ClientResultCode::NoMoreConnections.into(),
            None,
        )
    }

    /// Per-node circuit breaker tripped for `node`.
    #[must_use]
    pub(crate) fn max_error_rate(node: impl Into<String>) -> Error {
        let mut e = Error::new(
            ErrorKind::MaxErrorRate,
            ClientResultCode::MaxErrorRate.into(),
            None,
        );
        e.0.node = Some(node.into());
        e
    }

    /// Cluster node is invalid or not currently active.
    #[must_use]
    pub(crate) fn invalid_node(msg: impl Into<String>) -> Error {
        Error::new(
            ErrorKind::InvalidNode,
            ClientResultCode::InvalidNodeError.into(),
            Some(msg.into()),
        )
    }

    /// Invalid or unknown namespace.
    #[must_use]
    pub(crate) fn invalid_namespace(msg: impl Into<String>) -> Error {
        Error::new(
            ErrorKind::InvalidNamespace,
            i32::from(u8::from(ResultCode::InvalidNamespace)),
            Some(msg.into()),
        )
    }

    /// An invalid argument passed to a client API. It carries the positive
    /// `PARAMETER_ERROR` code, which the server also uses for a bad parameter.
    #[must_use]
    pub fn invalid_argument(msg: impl Into<String>) -> Error {
        Error::new(
            ErrorKind::InvalidArgument,
            i32::from(u8::from(ResultCode::ParameterError)),
            Some(msg.into()),
        )
    }

    /// The client received a server response it could not process.
    #[must_use]
    pub(crate) fn bad_response(msg: impl Into<String>) -> Error {
        Error::new(
            ErrorKind::BadResponse,
            ClientResultCode::ParseError.into(),
            Some(msg.into()),
        )
    }

    /// Parsing a peer string failed.
    #[must_use]
    pub(crate) fn parse_peers(msg: impl Into<String>) -> Error {
        Error::new(
            ErrorKind::ParsePeers,
            ClientResultCode::ParseError.into(),
            Some(msg.into()),
        )
    }

    /// A UDF returned an error response.
    #[must_use]
    pub(crate) fn udf_bad_response(msg: impl Into<String>) -> Error {
        Error::new(
            ErrorKind::UdfBadResponse,
            i32::from(u8::from(ResultCode::UdfBadResponse)),
            Some(msg.into()),
        )
    }

    /// A record stream was terminated; `cause` carries the originating error
    /// when one is available.
    #[must_use]
    pub(crate) fn stream_terminated(cause: Option<Error>) -> Error {
        let mut e = Error::new(
            ErrorKind::StreamTerminated,
            ClientResultCode::ScanTerminated.into(),
            None,
        );
        e.0.source = cause.map(Box::new);
        e
    }

    /// Transaction commit failure with per-stage records.
    #[must_use]
    pub(crate) fn commit_failed(
        error_type: crate::txn::CommitErrorType,
        verify_records: Vec<crate::BatchRecord>,
        roll_records: Vec<crate::BatchRecord>,
        in_doubt: bool,
        source: Option<Error>,
    ) -> Error {
        let mut e = Error::new(
            ErrorKind::Commit {
                error_type,
                verify_records,
                roll_records,
            },
            ClientResultCode::TxnFailed.into(),
            None,
        );
        e.0.in_doubt = in_doubt;
        e.0.source = source.map(Box::new);
        e
    }

    /// A transaction-level refusal or failure that is not a commit outcome
    /// (those use [`Error::commit_failed`]), e.g. an abort refused after an
    /// in-doubt commit failure. Carries `ClientResultCode::TxnFailed`.
    #[must_use]
    pub(crate) fn txn_failed(msg: impl Into<String>) -> Error {
        Error::new(
            ErrorKind::Client,
            ClientResultCode::TxnFailed.into(),
            Some(msg.into()),
        )
    }

    /// A node ended its answer to a batch with no row for this key.
    #[must_use]
    pub(crate) fn no_response(node: Option<&String>) -> Error {
        let mut e = Error::new(
            ErrorKind::Client,
            ClientResultCode::NoResponse.into(),
            Some("The node gave no answer for this row of the batch".to_string()),
        );
        e.0.node = node.cloned();
        e
    }

    /// Untyped client-side error.
    #[must_use]
    pub fn client_error(msg: impl Into<String>) -> Error {
        Error::new(
            ErrorKind::Client,
            ClientResultCode::ClientError.into(),
            Some(msg.into()),
        )
    }

    /// The address translator has no mapping for `advertised` and the miss
    /// mode is strict (`TRANSLATION_MISS`, -25).
    #[must_use]
    pub(crate) fn translation_miss(
        advertised: &crate::discovery::Endpoint,
        translator: &str,
    ) -> Error {
        let list = match advertised.source_list {
            crate::discovery::SourceList::Alternate => "alternate",
            crate::discovery::SourceList::Standard => "standard",
        };
        Error::new(
            ErrorKind::TranslationMiss,
            ClientResultCode::TranslationMiss.into(),
            Some(format!(
                "Address translator {translator} has no mapping for node {} advertised address \
                 {}:{} in the {list} list. Add a mapping for that endpoint or node, or set \
                 translation.on_miss to pass_through",
                advertised.node_name, advertised.host, advertised.port
            )),
        )
    }

    /// A node's address is another node's as well (`TRANSLATION_COLLISION`,
    /// -26): [`translation_collisions`](Self::translation_collisions) for
    /// one shared address.
    #[must_use]
    pub(crate) fn translation_collision(
        node_name: &str,
        other_node_name: &str,
        host: &crate::Host,
        translator: &str,
    ) -> Error {
        Self::translation_collisions(
            node_name,
            &[(host.clone(), other_node_name.to_string())],
            &[],
            translator,
        )
    }

    /// A node is left with no address of its own (`TRANSLATION_COLLISION`,
    /// -26). `shared` is each address of the node that another node has as
    /// well, in the node's address order, with that other node's name: the
    /// first three are listed. `not_tried` is the addresses left untried
    /// when the node stopped on one that another node already answers at.
    #[must_use]
    pub(crate) fn translation_collisions(
        node_name: &str,
        shared: &[(crate::Host, String)],
        not_tried: &[crate::Host],
        translator: &str,
    ) -> Error {
        const MAX_LISTED: usize = 3;
        let listed: Vec<String> = shared
            .iter()
            .take(MAX_LISTED)
            .map(|(host, owner)| format!("{}:{} is used by {owner}", host.name, host.port))
            .collect();
        let more = if shared.len() > MAX_LISTED {
            format!(" and {} more", shared.len() - MAX_LISTED)
        } else {
            String::new()
        };
        let untried = if not_tried.is_empty() {
            String::new()
        } else {
            let hosts: Vec<String> = not_tried
                .iter()
                .map(|host| format!("{}:{}", host.name, host.port))
                .collect();
            format!(". Not tried: {}", hosts.join(", "))
        };
        let message = format!(
            "Address translator {translator} left node {node_name} with no address of its \
             own: {}{more}{untried}. Give each node its own reachable address or mapping",
            listed.join(", ")
        );
        Error::new(
            ErrorKind::TranslationCollision,
            ClientResultCode::TranslationCollision.into(),
            Some(message),
        )
    }

    /// The seed candidate provider failed at construction and no seed is
    /// left (`SEED_DISCOVERY_FAILED`, -27).
    #[must_use]
    pub(crate) fn seed_discovery_failed(msg: impl Into<String>) -> Error {
        Error::new(
            ErrorKind::SeedDiscoveryFailed,
            ClientResultCode::SeedDiscoveryFailed.into(),
            Some(msg.into()),
        )
    }

    /// A node advertises no alternate address while `use_services_alternate`
    /// is set: Java's `AlternateAddressMissing`, code -28.
    #[must_use]
    pub(crate) fn alternate_address_missing(node_name: &str, host: Option<&crate::Host>) -> Error {
        let host = host.map(|h| format!(" {h}")).unwrap_or_default();
        Error::new(
            ErrorKind::AlternateAddressMissing,
            ClientResultCode::AlternateAddressMissing.into(),
            Some(format!(
                "Node {node_name}{host} has no alternate-access-address and \
                 use_services_alternate is true. Configure alternate-access-address on the \
                 server or set use_services_alternate to false"
            )),
        )
    }
}

macro_rules! impl_from {
    ($ty:ty, $kind:ident, $rc:expr) => {
        impl From<$ty> for Error {
            fn from(e: $ty) -> Error {
                Error::new(ErrorKind::$kind(e), $rc, None)
            }
        }
    };
}

impl From<::base64::DecodeError> for Error {
    fn from(e: ::base64::DecodeError) -> Error {
        Error::bad_response(format!("Invalid base64: {e}"))
    }
}
impl_from!(
    ::std::str::Utf8Error,
    InvalidUtf8,
    ClientResultCode::ParseError.into()
);
impl_from!(::std::io::Error, Io, ClientResultCode::ClientError.into());
impl_from!(
    ::std::net::AddrParseError,
    ParseAddr,
    ClientResultCode::ParseError.into()
);
impl_from!(
    ::std::num::ParseIntError,
    ParseInt,
    ClientResultCode::ParseError.into()
);
impl Error {
    /// The password hasher failed; wraps its message as a client-side
    /// serialization error.
    pub(crate) fn password_hash_failed(e: impl std::fmt::Display) -> Error {
        Error::new(
            ErrorKind::Client,
            ClientResultCode::SerializeError.into(),
            Some(format!(
                "Error hashing a password for user authentication: {e}"
            )),
        )
    }
}

// ---------------------------------------------------------------------------
// Accessors (the Java "base class" getters)
// ---------------------------------------------------------------------------

impl Error {
    /// The specific failure carried by this error.
    #[must_use]
    pub fn kind(&self) -> &ErrorKind {
        &self.0.kind
    }

    /// Numeric result code. A server failure has the wire value of its
    /// [`ResultCode`]. Most client-side failures have a negative
    /// [`ClientResultCode`] value. A client timeout, an invalid argument, an
    /// invalid namespace and a UDF failure have the positive server code for
    /// the same condition.
    #[must_use]
    pub fn result_code(&self) -> i32 {
        self.0.result_code
    }

    /// Returns the typed client-side result code of this error, if it has
    /// one. This is the counterpart of
    /// [`server_result_code`](Self::server_result_code) for failures that
    /// the client generates. It also searches the cause chain.
    ///
    /// `None` when no error in the chain has a negative code: a server
    /// failure, or a client-side failure that uses a server code (a timeout
    /// with `TIMEOUT`, an invalid argument, an invalid namespace, a UDF
    /// failure). Use [`kind`](Self::kind) for those, for example
    /// [`ErrorKind::Timeout`].
    #[must_use]
    pub fn client_result_code(&self) -> Option<ClientResultCode> {
        if self.0.result_code < 0 {
            Some(ClientResultCode::from(self.0.result_code))
        } else {
            self.0.source.as_ref().and_then(|s| s.client_result_code())
        }
    }

    /// The last node that the client tried the command on, when known. It
    /// also searches the cause chain.
    #[must_use]
    pub fn node(&self) -> Option<&str> {
        self.0
            .node
            .as_deref()
            .or_else(|| self.0.source.as_ref().and_then(|s| s.node()))
    }

    /// Number of tries before the failure, when the retry loop recorded it.
    #[must_use]
    pub fn iteration(&self) -> Option<u32> {
        self.0.iteration
    }

    /// Errors of the earlier tries of the same command. Empty when the
    /// client did not retry. The client keeps the failures of the last 32 tries
    /// only. [`iteration`](Self::iteration) still counts every try.
    #[must_use]
    pub fn sub_errors(&self) -> &[Error] {
        &self.0.sub_errors
    }

    /// The failure that caused this one, as a typed [`Error`].
    ///
    /// [`std::error::Error::source`] gives the same chain as `&dyn Error`,
    /// so the [`kind`](Self::kind) or [`result_code`](Self::result_code) of
    /// the cause needs a downcast there. This accessor gives the same link,
    /// typed. For example, the error of a retried command can report
    /// `MAX_RETRIES_EXCEEDED` on top, and `cause` gives the timeout or
    /// server failure below it.
    ///
    /// It returns only the direct cause: call it again on the result for
    /// the whole chain. It returns `None` for a cause that is not an error
    /// of this crate (an `io::Error` in [`ErrorKind::Io`], for instance).
    /// `source` gives those.
    #[must_use]
    pub fn cause(&self) -> Option<&Error> {
        self.0.source.as_deref()
    }

    /// The bare text that this error was built with. It has no result code,
    /// no node, no cause chain, and no kind prefix (`Invalid argument: `,
    /// `Bad Server Response: `, …) that [`base_message`](Self::base_message)
    /// adds. `None` when the error has no text of its own, such as a server
    /// failure that only its result code describes. Use this text to put
    /// the error in another message. Use `Display` for logging.
    #[must_use]
    pub fn message(&self) -> Option<&str> {
        self.0.message.as_deref()
    }

    /// The message without the metadata that [`fmt::Display`] adds.
    #[must_use]
    pub fn base_message(&self) -> String {
        let i = &*self.0;
        match &i.kind {
            ErrorKind::Server { rc, detail } => {
                let mut s = i.message.clone().unwrap_or_else(|| rc.to_string());
                if let Some(d) = detail {
                    use std::fmt::Write as _;
                    let _ = write!(s, ", Detail: {d}");
                }
                s
            }
            ErrorKind::Timeout => format!(
                "Client Timeout: {}",
                i.message.as_deref().unwrap_or("Timeout")
            ),
            ErrorKind::Connection => format!(
                "Unable to communicate with server cluster: {}",
                i.message.as_deref().unwrap_or_default()
            ),
            ErrorKind::ConnectionPoolEmpty => {
                "Connection pool empty; a connection is being opened in the background".into()
            }
            ErrorKind::NoMoreConnections => "Too many connections".into(),
            ErrorKind::MaxErrorRate => format!(
                "Max error rate exceeded for node {}; backing off",
                i.node.as_deref().unwrap_or("<unknown>")
            ),
            ErrorKind::InvalidNode => format!(
                "Invalid cluster node: {}",
                i.message.as_deref().unwrap_or_default()
            ),
            ErrorKind::InvalidNamespace => format!(
                "Invalid namespace: {}",
                i.message.as_deref().unwrap_or_default()
            ),
            ErrorKind::InvalidArgument => format!(
                "Invalid argument: {}",
                i.message.as_deref().unwrap_or_default()
            ),
            ErrorKind::BadResponse => format!(
                "Bad Server Response: {}",
                i.message.as_deref().unwrap_or_default()
            ),
            // The FAILURE text is the server's message, shown bare like a
            // server error's; the result code already says it came from a UDF.
            ErrorKind::UdfBadResponse => i
                .message
                .clone()
                .unwrap_or_else(|| ResultCode::UdfBadResponse.to_string()),
            ErrorKind::StreamTerminated => "Record stream was terminated".into(),
            ErrorKind::Commit { error_type, .. } => {
                format!("Commit failed: {error_type}")
            }
            ErrorKind::InvalidUtf8(e) => {
                format!("Error interpreting a sequence of u8 as a UTF-8 encoded string: {e}")
            }
            ErrorKind::Io(e) => format!("Error during an I/O operation: {e}"),
            ErrorKind::ParseAddr(e) => format!("Error parsing an IP or socket address: {e}"),
            ErrorKind::ParseInt(e) => format!("Error parsing an integer: {e}"),
            // Java `getBaseMessage` contract: the explicit message, else the
            // result code's descriptive string.
            _ => i.message.clone().unwrap_or_else(|| self.code_string()),
        }
    }

    /// The result code's descriptive string, server or client side.
    fn code_string(&self) -> String {
        let code = self.0.result_code;
        if code < 0 {
            ClientResultCode::from(code).into_string()
        } else {
            ResultCode::from(code as u8).into_string()
        }
    }

    /// Returns the server result code of this error, if it has one. It also
    /// searches the cause chain, so the check works on the error of a
    /// retried command.
    #[must_use]
    pub fn server_result_code(&self) -> Option<ResultCode> {
        match &self.0.kind {
            ErrorKind::Server { rc, .. } => Some(*rc),
            _ => self.0.source.as_ref().and_then(|s| s.server_result_code()),
        }
    }

    /// True when this error, or any cause in its chain, carries one of the
    /// given server result codes.
    /// [`server_result_code`](Self::server_result_code) reports the first
    /// server code in the chain. `matches` searches the whole chain, so the
    /// error of a retried command whose root was `KeyBusy` still matches
    /// `KeyBusy`.
    #[must_use]
    pub fn matches(&self, codes: &[ResultCode]) -> bool {
        let own = match &self.0.kind {
            ErrorKind::Server { rc, .. } => codes.contains(rc),
            _ => false,
        };
        own || self.0.source.as_ref().is_some_and(|s| s.matches(codes))
    }

    /// True when this error, or any cause in its chain, carries one of the
    /// given client-side result codes. See [`matches`](Self::matches).
    #[must_use]
    pub fn matches_client(&self, codes: &[ClientResultCode]) -> bool {
        let own =
            self.0.result_code < 0 && codes.contains(&ClientResultCode::from(self.0.result_code));
        own || self
            .0
            .source
            .as_ref()
            .is_some_and(|s| s.matches_client(codes))
    }

    /// Returns the extended error detail of the server (subcode, message,
    /// expression trace), if the server attached one. It needs
    /// [`BasePolicy::error_detail_verbosity`](crate::policy::BasePolicy::error_detail_verbosity)
    /// greater than zero and server 8.2.0 or later. It also searches the
    /// cause chain.
    #[must_use]
    pub fn server_error_detail(&self) -> Option<&crate::ServerErrorDetail> {
        match &self.0.kind {
            ErrorKind::Server {
                detail: Some(d), ..
            } => Some(d),
            _ => self.0.source.as_ref().and_then(|s| s.server_error_detail()),
        }
    }

    /// Returns the error subcode of the server, or
    /// [`sub_code::NONE`](crate::server_error::sub_code::NONE) (0) when the
    /// server sent none. A subcode has a meaning only together with the
    /// result code: subcode values belong to their result code and are NOT
    /// unique across result codes. Dispatch on the pair
    /// ([`server_result_code`](Self::server_result_code), `sub_code`).
    #[must_use]
    pub fn sub_code(&self) -> u32 {
        self.server_error_detail()
            .map_or(crate::server_error::sub_code::NONE, |d| d.sub_code)
    }

    /// Returns the formatted error detail message of the server, if any.
    #[must_use]
    pub fn server_message(&self) -> Option<&str> {
        self.server_error_detail()
            .map(|d| d.message.as_str())
            .filter(|m| !m.is_empty())
    }

    /// True when the outcome of a write is uncertain: the server may have
    /// applied the command although the client returned an error. It also
    /// searches the cause chain.
    ///
    /// The rule is the Java client's. A read is never in doubt, and neither
    /// is a write that the client never sent. A write sent once is in doubt
    /// unless the server answered it with a result code other than
    /// `TIMEOUT`. A write sent more than once is always in doubt, because
    /// the answer to the last request says nothing about the earlier ones.
    /// The errors of earlier tries in [`sub_errors`](Self::sub_errors) follow
    /// the same rule.
    #[must_use]
    pub fn in_doubt(&self) -> bool {
        self.0.in_doubt || self.0.source.as_ref().is_some_and(|s| s.in_doubt())
    }

    /// Whether this error, or any cause in its chain, is a client-side
    /// timeout ([`ErrorKind::Timeout`]). A timeout that the server reports
    /// is `ErrorKind::Server` with [`ResultCode::Timeout`] and does not
    /// match.
    pub fn is_client_timeout(&self) -> bool {
        matches!(self.0.kind, ErrorKind::Timeout)
            || self
                .0
                .source
                .as_ref()
                .is_some_and(|s| s.is_client_timeout())
    }

    /// Whether the connection this error was produced on may be returned to
    /// the pool. Client-side errors and the `SCAN_ABORT` / `QUERY_ABORTED`
    /// server codes require the socket to be discarded (it may still have
    /// stream bytes pending); client timeouts keep the socket for background
    /// recovery.
    #[must_use]
    pub(crate) fn keep_connection(&self) -> bool {
        match &self.0.kind {
            ErrorKind::Server { rc, .. } => {
                !matches!(rc, ResultCode::ScanAbort | ResultCode::QueryAborted)
            }
            ErrorKind::Timeout => true,
            _ => false,
        }
    }

    /// True when this error is the connection-pool pacing signal.
    #[must_use]
    pub(crate) fn is_pool_empty(&self) -> bool {
        matches!(self.0.kind, ErrorKind::ConnectionPoolEmpty)
    }
}

// ---------------------------------------------------------------------------
// Mutators / composition (the Java "base class" setters)
// ---------------------------------------------------------------------------

impl Error {
    /// Append `cause` to the end of this error's cause chain.
    fn append_source(&mut self, cause: Error) {
        match &mut self.0.source {
            Some(s) => s.append_source(cause),
            None => self.0.source = Some(Box::new(cause)),
        }
    }

    /// Puts a client-side context message in front of this error. `self`
    /// becomes the cause.
    #[must_use]
    pub fn chain_error(self, msg: &str) -> Error {
        let mut e = Error::client_error(msg);
        e.append_source(self);
        e
    }

    /// Make `outer` the primary error with `self` as its (deepest) cause.
    #[must_use]
    pub(crate) fn wrap(self, mut outer: Error) -> Error {
        outer.append_source(self);
        outer
    }

    /// Chain `cause` as the underlying cause of this error. If `cause` is
    /// `None`, returns `self` unchanged.
    #[must_use]
    pub(crate) fn chain_cause(mut self, cause: Option<Error>) -> Error {
        if let Some(c) = cause {
            self.append_source(c);
        }
        self
    }

    /// Keeps the first `most` causes under this error and drops the ones
    /// below them. A loop that chains each failure on the one before uses
    /// it to keep the chain no longer than the failures worth reporting:
    /// a chain is walked by recursion when it is dropped or printed, so its
    /// length must not follow the number of tries.
    #[must_use]
    pub(crate) fn keep_causes(mut self, most: usize) -> Error {
        let causes = std::iter::successors(self.cause(), |cause| cause.cause()).count();
        if causes <= most {
            return self;
        }
        // Unlink the causes one at a time, keep the first `most`, and link
        // those again. The rest is dropped link by link, not as a chain.
        let mut kept = Vec::with_capacity(most);
        let mut next = self.0.source.take();
        while let Some(mut cause) = next {
            next = cause.0.source.take();
            if kept.len() < most {
                kept.push(cause);
            }
        }
        let mut chain = None;
        while let Some(mut cause) = kept.pop() {
            cause.0.source = chain;
            chain = Some(cause);
        }
        self.0.source = chain;
        self
    }

    /// Takes this error's cause out from under it, handing the cause the
    /// node this error names when it names none itself. `Err(self)` when
    /// there is no cause.
    ///
    /// For a wrapper whose only job was to say "this attempt failed": the
    /// query executor reads a node stream's failure this way, so the error it
    /// keeps is the timeout or server code itself.
    pub(crate) fn into_cause(mut self) -> std::result::Result<Error, Error> {
        match self.0.source.take() {
            Some(mut cause) => {
                if cause.0.node.is_none() {
                    cause.0.node = self.0.node.take();
                }
                Ok(*cause)
            }
            None => Err(self),
        }
    }

    /// Set the reporting node, when not already known.
    #[must_use]
    pub(crate) fn with_node(mut self, node: impl Into<String>) -> Error {
        if self.0.node.is_none() {
            self.0.node = Some(node.into());
        }
        self
    }

    /// Attach retry context: iteration count, last node attempted, and the
    /// errors of prior attempts.
    #[must_use]
    pub(crate) fn with_retry_context(
        mut self,
        iterations: u32,
        node: Option<&str>,
        history: Vec<Error>,
    ) -> Self {
        self.0.iteration = Some(iterations);
        if self.0.node.is_none() {
            self.0.node = node.map(Into::into);
        }
        self.0.sub_errors.extend(history);
        self
    }

    /// Sets the `in_doubt` flag of an error that ended a try, by the rule of
    /// [`error_rules::in_doubt`]: `commands_sent` requests of the call were
    /// written, and this error is what the last try ended with.
    #[must_use]
    pub(crate) fn set_in_doubt(self, is_write: bool, commands_sent: u32) -> Self {
        let answer = self.answer();
        self.set_in_doubt_after(is_write, commands_sent, answer)
    }

    /// The same for an error that stands for a whole call, such as "the
    /// retries are spent": `last` is what the server said to the last try,
    /// which this error does not show by itself.
    #[must_use]
    pub(crate) fn set_in_doubt_after(
        mut self,
        is_write: bool,
        commands_sent: u32,
        last: Answer,
    ) -> Self {
        if error_rules::in_doubt(is_write, commands_sent, last) {
            self.0.in_doubt = true;
        }
        self
    }

    /// What the server said to the try this error ended: a result code, or
    /// nothing the client can rely on (the server's own timeout included).
    #[must_use]
    pub(crate) const fn answer(&self) -> Answer {
        match &self.0.kind {
            ErrorKind::Server { rc, .. } if !matches!(rc, ResultCode::Timeout) => Answer::Code,
            _ => Answer::Nothing,
        }
    }
}

// ---------------------------------------------------------------------------
// Display / std::error::Error
// ---------------------------------------------------------------------------

/// Field-by-field clone. `Io` rebuilds its `std::io::Error` from the kind
/// and text, since that type is not `Clone`; everything else copies as is.
impl Clone for Error {
    fn clone(&self) -> Self {
        let i = &*self.0;
        let kind = match &i.kind {
            ErrorKind::Server { rc, detail } => ErrorKind::Server {
                rc: *rc,
                detail: detail.clone(),
            },
            ErrorKind::Commit {
                error_type,
                verify_records,
                roll_records,
            } => ErrorKind::Commit {
                error_type: error_type.clone(),
                verify_records: verify_records.clone(),
                roll_records: roll_records.clone(),
            },
            ErrorKind::Timeout => ErrorKind::Timeout,
            ErrorKind::Connection => ErrorKind::Connection,
            ErrorKind::ConnectionPoolEmpty => ErrorKind::ConnectionPoolEmpty,
            ErrorKind::NoMoreConnections => ErrorKind::NoMoreConnections,
            ErrorKind::MaxErrorRate => ErrorKind::MaxErrorRate,
            ErrorKind::InvalidNode => ErrorKind::InvalidNode,
            ErrorKind::InvalidNamespace => ErrorKind::InvalidNamespace,
            ErrorKind::InvalidArgument => ErrorKind::InvalidArgument,
            ErrorKind::BadResponse => ErrorKind::BadResponse,
            ErrorKind::ParsePeers => ErrorKind::ParsePeers,
            ErrorKind::UdfBadResponse => ErrorKind::UdfBadResponse,
            ErrorKind::StreamTerminated => ErrorKind::StreamTerminated,
            ErrorKind::Client => ErrorKind::Client,
            ErrorKind::TranslationMiss => ErrorKind::TranslationMiss,
            ErrorKind::TranslationCollision => ErrorKind::TranslationCollision,
            ErrorKind::SeedDiscoveryFailed => ErrorKind::SeedDiscoveryFailed,
            ErrorKind::AlternateAddressMissing => ErrorKind::AlternateAddressMissing,
            ErrorKind::InvalidUtf8(e) => ErrorKind::InvalidUtf8(*e),
            ErrorKind::Io(e) => ErrorKind::Io(std::io::Error::new(e.kind(), e.to_string())),
            ErrorKind::ParseAddr(e) => ErrorKind::ParseAddr(e.clone()),
            ErrorKind::ParseInt(e) => ErrorKind::ParseInt(e.clone()),
        };
        let message = i.message.clone();
        Error(Box::new(ErrorInner {
            kind,
            result_code: i.result_code,
            message,
            node: i.node.clone(),
            iteration: i.iteration,
            in_doubt: i.in_doubt,
            sub_errors: i.sub_errors.clone(),
            source: i.source.clone(),
        }))
    }
}

impl ErrorKind {
    /// The variant's name, without its payload: `"Server"`, `"Timeout"`, …
    #[must_use]
    pub const fn name(&self) -> &'static str {
        match self {
            ErrorKind::Server { .. } => "Server",
            ErrorKind::Timeout => "Timeout",
            ErrorKind::Connection => "Connection",
            ErrorKind::ConnectionPoolEmpty => "ConnectionPoolEmpty",
            ErrorKind::NoMoreConnections => "NoMoreConnections",
            ErrorKind::MaxErrorRate => "MaxErrorRate",
            ErrorKind::InvalidNode => "InvalidNode",
            ErrorKind::InvalidNamespace => "InvalidNamespace",
            ErrorKind::InvalidArgument => "InvalidArgument",
            ErrorKind::BadResponse => "BadResponse",
            ErrorKind::ParsePeers => "ParsePeers",
            ErrorKind::UdfBadResponse => "UdfBadResponse",
            ErrorKind::StreamTerminated => "StreamTerminated",
            ErrorKind::Commit { .. } => "Commit",
            ErrorKind::Client => "Client",
            ErrorKind::TranslationMiss => "TranslationMiss",
            ErrorKind::TranslationCollision => "TranslationCollision",
            ErrorKind::SeedDiscoveryFailed => "SeedDiscoveryFailed",
            ErrorKind::AlternateAddressMissing => "AlternateAddressMissing",
            ErrorKind::InvalidUtf8(_) => "InvalidUtf8",
            ErrorKind::Io(_) => "Io",
            ErrorKind::ParseAddr(_) => "ParseAddr",
            ErrorKind::ParseInt(_) => "ParseInt",
        }
    }
}

/// Serializes the error as a structured record, not as its `Display` text,
/// so that a consumer can dispatch on it. The fields are `kind` (the variant
/// name), `result_code`, `message` (the base message, no metadata), `node`,
/// `iteration`, `in_doubt`, `server_error_detail` (subcode, message, trace,
/// when the server sent any), `sub_errors` (earlier tries) and `source` (the
/// cause). The last two have the same shape, recursively.
#[cfg(feature = "serialization")]
impl serde::Serialize for Error {
    fn serialize<S: serde::Serializer>(
        &self,
        serializer: S,
    ) -> std::result::Result<S::Ok, S::Error> {
        use serde::ser::SerializeStruct;
        let i = &*self.0;
        let detail = match &i.kind {
            ErrorKind::Server { detail, .. } => detail.as_deref(),
            _ => None,
        };
        let mut e = serializer.serialize_struct("Error", 9)?;
        e.serialize_field("kind", i.kind.name())?;
        e.serialize_field("result_code", &i.result_code)?;
        e.serialize_field("message", &self.base_message())?;
        e.serialize_field("node", &i.node)?;
        e.serialize_field("iteration", &i.iteration)?;
        e.serialize_field("in_doubt", &i.in_doubt)?;
        e.serialize_field("server_error_detail", &detail)?;
        e.serialize_field("sub_errors", &i.sub_errors)?;
        e.serialize_field("source", &i.source)?;
        e.end()
    }
}

impl fmt::Display for Error {
    /// Uniform format:
    /// `Error <code>[, SubCode: N][, iter=N][, In Doubt: true][, node=X]: <base message>`
    /// followed by a `sub-errors:` block (one indented line for each earlier
    /// try) and the cause chain.
    ///
    /// The subcode is next to the result code, not inside the message of
    /// the server. The pair `(result code, subcode)` is the dispatch key.
    /// Read it with [`Error::sub_code`], not from this string.
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let i = &*self.0;
        write!(f, "Error {}", i.result_code)?;
        if self.sub_code() != crate::server_error::sub_code::NONE {
            write!(f, ", SubCode: {}", self.sub_code())?;
            if let Some(name) = self
                .server_result_code()
                .and_then(|rc| crate::server_error::sub_code::name(rc, self.sub_code()))
            {
                write!(f, " ({name})")?;
            }
        }
        if let Some(it) = i.iteration {
            write!(f, ", iter={it}")?;
        }
        if i.in_doubt {
            f.write_str(", In Doubt: true")?;
        }
        if let Some(n) = &i.node {
            write!(f, ", node={n}")?;
        }
        write!(f, ": {}", self.base_message())?;
        if !i.sub_errors.is_empty() {
            f.write_str("\nsub-errors:")?;
            for s in &i.sub_errors {
                write!(f, "\n\t{s}")?;
            }
        }
        if let Some(src) = &i.source {
            write!(f, "\ncaused by: {src}")?;
        }
        Ok(())
    }
}

impl std::error::Error for Error {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match &self.0.kind {
            ErrorKind::InvalidUtf8(e) => Some(e),
            ErrorKind::Io(e) => Some(e),
            ErrorKind::ParseAddr(e) => Some(e),
            ErrorKind::ParseInt(e) => Some(e),
            _ => self
                .0
                .source
                .as_deref()
                .map(|e| e as &(dyn std::error::Error + 'static)),
        }
    }
}

pub type Result<T> = ::std::result::Result<T, Error>;

macro_rules! log_error_chain {
    ($err:expr, $($arg:tt)*) => {
        error!($($arg)*);
        error!("Error: {}", $err);
    };
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;
    use crate::server_error::{sub_code, ServerErrorDetail};

    fn detailed() -> Error {
        Error::server_error(
            ResultCode::ParameterError,
            "node",
            Some(Box::new(ServerErrorDetail {
                sub_code: sub_code::PARAM_TTL_INVALID,
                message: "ttl too long".into(),
                exp_trace: None,
            })),
        )
    }

    // ---- uniform metadata (Java base-class parity) ----

    #[test]
    fn result_codes_are_java_compatible() {
        assert_eq!(detailed().result_code(), 4); // PARAMETER_ERROR
        assert_eq!(Error::timeout("t").result_code(), 9); // TIMEOUT
        assert_eq!(
            Error::max_retries_exceeded("t").result_code(),
            i32::from(ClientResultCode::MaxRetriesExceeded)
        );
        assert_eq!(
            Error::connection("c").result_code(),
            i32::from(ClientResultCode::ServerNotAvailable)
        );
        assert_eq!(
            Error::invalid_node("n").result_code(),
            i32::from(ClientResultCode::InvalidNodeError)
        );
        assert_eq!(
            Error::client_error("x").result_code(),
            i32::from(ClientResultCode::ClientError)
        );
    }

    #[test]
    fn client_result_code_accessor() {
        // Typed accessor, symmetric with server_result_code.
        assert_eq!(
            Error::max_retries_exceeded("t").client_result_code(),
            Some(ClientResultCode::MaxRetriesExceeded)
        );
        assert_eq!(
            Error::connection("c").client_result_code(),
            Some(ClientResultCode::ServerNotAvailable)
        );
        // Server failures and client timeouts (Java TIMEOUT=9) report None.
        assert_eq!(detailed().client_result_code(), None);
        assert_eq!(Error::timeout("t").client_result_code(), None);
        // Drills through the cause chain: a server error wrapping a client
        // parse failure still surfaces the client code.
        let wrapped =
            Error::bad_response("junk").wrap(Error::server_error(ResultCode::Ok, "n", None));
        assert_eq!(
            wrapped.client_result_code(),
            Some(ClientResultCode::ParseError)
        );
    }

    #[test]
    fn client_codes_format_like_server_codes() {
        // Display and String conversions mirror ResultCode's API.
        assert_eq!(
            ClientResultCode::MaxRetriesExceeded.to_string(),
            "Max retries exceeded"
        );
        let s: String = ClientResultCode::NoMoreConnections.into();
        assert_eq!(s, "No more available connections");
        // base_message falls back to the code's string when no explicit
        // message was attached (Java getBaseMessage contract).
        assert_eq!(
            Error::no_more_connections().base_message(),
            "Too many connections"
        );
        assert_eq!(
            Error::max_error_rate("n").base_message(),
            "Max error rate exceeded for node n; backing off"
        );
    }

    #[test]
    fn server_base_message_is_the_human_string() {
        let err = Error::server_error(ResultCode::KeyExistsError, "BB9051616AC4202", None);
        assert_eq!(err.base_message(), "Key already exists");
        assert_eq!(
            err.to_string(),
            "Error 5, node=BB9051616AC4202: Key already exists"
        );
    }

    #[test]
    fn udf_base_message_is_the_failure_text() {
        let failure = "/opt/aerospike/usr/udf/lua/example.lua:3: bad argument";
        let err = Error::udf_bad_response(failure);
        assert_eq!(err.base_message(), failure);
        assert_eq!(err.to_string(), format!("Error 100: {failure}"));
    }

    #[test]
    fn info_command_failure_keeps_the_server_code_and_text() {
        let err = Error::info_command_failure(
            "Create index failed",
            "FAIL:200:'idx' already exists with different definition",
        );
        assert!(matches!(err.kind(), ErrorKind::Server { .. }));
        assert_eq!(err.result_code(), 200);
        assert_eq!(err.server_result_code(), Some(ResultCode::IndexFound));
        assert_eq!(
            err.base_message(),
            "Create index failed: 'idx' already exists with different definition"
        );
        assert_eq!(err.node(), None);
        assert_eq!(
            err.to_string(),
            "Error 200: Create index failed: 'idx' already exists with different definition"
        );
    }

    #[test]
    fn info_command_failure_tolerates_odd_responses() {
        // No code: the text is the message under the generic server code.
        let err = Error::info_command_failure("Drop index failed", "ERROR:no such index");
        assert_eq!(err.server_result_code(), Some(ResultCode::ServerError));
        assert_eq!(err.base_message(), "Drop index failed: no such index");
        // A code outside u8 must not panic; it degrades to the generic code.
        let err = Error::info_command_failure("Truncate failed", "FAIL:300:bad");
        assert_eq!(err.server_result_code(), Some(ResultCode::ServerError));
        assert_eq!(err.base_message(), "Truncate failed: bad");
        // Not in the error format at all: kept whole.
        let err = Error::info_command_failure("Truncate failed", "unexpected");
        assert_eq!(err.base_message(), "Truncate failed: unexpected");
    }

    #[test]
    fn retry_context_is_typed() {
        let err = Error::timeout("Timeout after 2 tries").with_retry_context(
            2,
            Some("BB9051616AC4202: 172.22.22.5:3000"),
            vec![Error::connection("read: early eof")],
        );
        assert_eq!(err.iteration(), Some(2));
        assert_eq!(err.node(), Some("BB9051616AC4202: 172.22.22.5:3000"));
        assert_eq!(err.sub_errors().len(), 1);
        let s = err.to_string();
        assert!(s.contains("iter=2"), "{s}");
        assert!(s.contains("node=BB9051616AC4202"), "{s}");
        assert!(s.contains("sub-errors:"), "{s}");
    }

    #[test]
    fn display_uniform_format() {
        let s = Error::timeout("Timeout reading from the network connection")
            .set_in_doubt(true, 1)
            .to_string();
        // Error 9, In Doubt: true: Client Timeout: ...
        assert!(s.starts_with("Error 9"), "{s}");
        assert!(s.contains("In Doubt: true"), "{s}");
        assert!(s.contains("Client Timeout: Timeout reading"), "{s}");
    }

    // ---- extended server detail (CLIENT-4975) ----

    #[test]
    fn accessors_surface_detail() {
        let err = detailed();
        assert_eq!(err.server_result_code(), Some(ResultCode::ParameterError));
        assert_eq!(err.sub_code(), sub_code::PARAM_TTL_INVALID);
        assert_eq!(err.server_message(), Some("ttl too long"));
        assert!(err.server_error_detail().is_some());
    }

    #[test]
    fn accessors_drill_through_cause_chain() {
        let wrapped = detailed().chain_error("retry context");
        assert_eq!(wrapped.sub_code(), sub_code::PARAM_TTL_INVALID);
        assert_eq!(
            wrapped.server_result_code(),
            Some(ResultCode::ParameterError)
        );
        assert!(wrapped.server_error_detail().is_some());
        assert_eq!(wrapped.node(), Some("node")); // node drills too
    }

    #[test]
    fn no_detail_reports_none_and_zero() {
        let err = Error::server_error(ResultCode::KeyNotFoundError, "node", None);
        assert_eq!(err.sub_code(), sub_code::NONE);
        assert_eq!(err.server_message(), None);
        assert!(err.server_error_detail().is_none());
    }

    #[test]
    fn display_includes_detail() {
        let s = detailed().to_string();
        assert!(s.contains("Detail: ttl too long"), "{s}");
        // The subcode rides beside the result code, not inside the message.
        assert!(s.contains(", SubCode: 1"), "{s}");
    }

    #[test]
    fn kind_dispatch_works() {
        let err = Error::server_error(ResultCode::KeyNotFoundError, "node", None);
        assert!(matches!(
            err.kind(),
            ErrorKind::Server {
                rc: ResultCode::KeyNotFoundError,
                ..
            }
        ));
        assert!(!matches!(
            err.kind(),
            ErrorKind::Server {
                rc: ResultCode::FilteredOut,
                ..
            }
        ));
    }

    // ---- typed in-doubt (QE SC-migration regression tests) ----

    #[test]
    fn naked_client_timeout_write_is_in_doubt() {
        let err =
            Error::timeout("Timeout reading from the network connection").set_in_doubt(true, 1);
        assert!(err.in_doubt());
        assert!(err.to_string().contains("In Doubt: true"), "{err}");
    }

    #[test]
    fn naked_connection_error_write_is_in_doubt() {
        let err = Error::connection("read: early eof").set_in_doubt(true, 1);
        assert!(err.in_doubt());
        assert!(err.to_string().contains("In Doubt: true"), "{err}");
    }

    #[test]
    fn any_client_side_failure_after_a_send_is_in_doubt() {
        // Go's rule: once a write reached the wire, a failure the client
        // produced itself (here: an unreadable response) leaves the write in
        // doubt; before the first send nothing is.
        assert!(Error::bad_response("truncated").set_in_doubt(true, 1).in_doubt());
        assert!(Error::pool_empty().set_in_doubt(true, 2).in_doubt());
        assert!(!Error::bad_response("truncated").set_in_doubt(true, 0).in_doubt());
        // A definitive server answer is not in doubt after one send.
        assert!(!Error::server_error(ResultCode::KeyNotFoundError, "n", None)
            .set_in_doubt(true, 1)
            .in_doubt());
    }

    /// The errors of a chain, the error itself first, by their text.
    fn chain_of(error: &Error) -> Vec<String> {
        std::iter::successors(Some(error), |e| e.cause())
            .map(|e| e.message().unwrap_or_default().to_string())
            .collect()
    }

    #[test]
    fn a_chain_keeps_its_first_causes_and_drops_the_rest() {
        let chain = |length: usize| {
            (1..length).fold(Error::client_error("0"), |chain, n| {
                Error::client_error(n.to_string()).chain_cause(Some(chain))
            })
        };
        assert_eq!(chain_of(&chain(4)), ["3", "2", "1", "0"]);
        assert_eq!(chain_of(&chain(4).keep_causes(3)), ["3", "2", "1", "0"]);
        assert_eq!(chain_of(&chain(4).keep_causes(9)), ["3", "2", "1", "0"]);
        assert_eq!(chain_of(&chain(4).keep_causes(2)), ["3", "2", "1"]);
        assert_eq!(chain_of(&chain(4).keep_causes(1)), ["3", "2"]);
        assert_eq!(chain_of(&chain(4).keep_causes(0)), ["3"]);
        assert_eq!(chain_of(&chain(1).keep_causes(0)), ["0"]);

        // A loop that chains each failure on the last and keeps two causes.
        let mut last: Option<Error> = None;
        for n in 0..100_000 {
            last = Some(Error::client_error(n.to_string()).chain_cause(last.take()).keep_causes(2));
        }
        assert_eq!(chain_of(&last.unwrap()), ["99999", "99998", "99997"]);
    }

    #[test]
    fn matches_walks_the_whole_chain() {
        let root = Error::server_error(ResultCode::KeyBusy, "A1: 10.0.0.1:3000", None);
        let outer = root.wrap(Error::max_retries_exceeded("Timeout after 3 tries"));

        // The first server code in the chain is KeyBusy; a second, different
        // server code deeper down must still be found.
        assert!(outer.matches(&[ResultCode::KeyBusy]));
        assert!(outer.matches(&[ResultCode::Timeout, ResultCode::KeyBusy]));
        assert!(!outer.matches(&[ResultCode::KeyNotFoundError]));
        assert!(!outer.matches(&[]));
        assert!(outer.matches_client(&[ClientResultCode::MaxRetriesExceeded]));
        assert!(!outer.matches_client(&[ClientResultCode::ParseError]));

        let two_deep = Error::server_error(ResultCode::DeviceOverload, "A1", None)
            .wrap(Error::server_error(ResultCode::Timeout, "A1", None))
            .wrap(Error::client_error("gave up"));
        assert_eq!(two_deep.server_result_code(), Some(ResultCode::Timeout));
        assert!(
            two_deep.matches(&[ResultCode::DeviceOverload]),
            "{two_deep}"
        );
    }

    #[test]
    fn display_names_a_known_subcode() {
        let detail = crate::ServerErrorDetail {
            sub_code: crate::server_error::sub_code::OPNOT_CDT_INDEX_OUT_OF_BOUNDS,
            message: String::new(),
            exp_trace: None,
        };
        let err = Error::server_error(ResultCode::OpNotApplicable, "A1", Some(Box::new(detail)));
        let s = err.to_string();
        assert!(s.contains(", SubCode: 1 (OPNOT_CDT_INDEX_OUT_OF_BOUNDS)"), "{s}");

        let detail = crate::ServerErrorDetail {
            sub_code: 77,
            message: String::new(),
            exp_trace: None,
        };
        let err = Error::server_error(ResultCode::FilteredOut, "A1", Some(Box::new(detail)));
        let s = err.to_string();
        assert!(
            s.contains(", SubCode: 77,") || s.ends_with("SubCode: 77"),
            "unknown subcode stays bare: {s}"
        );
    }

    #[test]
    fn retry_exhaustion_chain_is_in_doubt() {
        // The exact shape single_command builds on retry exit with
        // max_retries=0: last_err.wrap(exit_err) makes the exit error primary
        // with the last network error as its cause, THEN set_in_doubt runs.
        let last_err = Error::timeout("Timeout reading from the network connection");
        let exit_err = Error::max_retries_exceeded("Timeout after 2 tries");
        let tail = last_err.wrap(exit_err);

        let out = tail.set_in_doubt(true, 1).with_retry_context(
            2,
            Some("BB9051616AC4202: 172.22.22.5:3000"),
            vec![],
        );

        assert!(out.in_doubt(), "retry-exhaustion write must be in-doubt");
        assert!(out.to_string().contains("In Doubt: true"), "{out}");
        assert_eq!(
            out.result_code(),
            i32::from(ClientResultCode::MaxRetriesExceeded)
        );
        assert_eq!(out.iteration(), Some(2));
    }

    #[test]
    fn marking_after_retry_context_still_works() {
        let err = Error::timeout("Timeout reading from the network connection")
            .with_retry_context(2, Some("node"), vec![])
            .set_in_doubt(true, 1);
        assert!(err.in_doubt());
    }

    #[test]
    fn reads_are_never_in_doubt() {
        let err =
            Error::timeout("Timeout reading from the network connection").set_in_doubt(false, 1);
        assert!(!err.in_doubt());
        assert!(!err.to_string().contains("In Doubt"), "{err}");
    }

    #[test]
    fn unsent_writes_are_not_in_doubt() {
        let err = Error::timeout("Timeout").set_in_doubt(true, 0);
        assert!(!err.in_doubt());
    }

    #[test]
    fn server_error_in_doubt_semantics_preserved() {
        let e = Error::server_error(ResultCode::Timeout, "n", None).set_in_doubt(true, 1);
        assert!(e.in_doubt());
        let e = Error::server_error(ResultCode::KeyExistsError, "n", None).set_in_doubt(true, 1);
        assert!(!e.in_doubt());
        let e = Error::server_error(ResultCode::KeyExistsError, "n", None).set_in_doubt(true, 2);
        assert!(e.in_doubt());
    }

    #[test]
    fn set_in_doubt_preserves_detail() {
        let err = Error::server_error(
            ResultCode::Timeout,
            "node",
            Some(Box::new(ServerErrorDetail {
                sub_code: 3,
                message: "timed out".into(),
                exp_trace: None,
            })),
        )
        .set_in_doubt(true, 2);
        assert_eq!(err.sub_code(), 3);
        assert_eq!(err.server_message(), Some("timed out"));
    }

    // ---- keep_connection / predicates ----

    #[test]
    fn keep_connection_contract() {
        assert!(Error::server_error(ResultCode::KeyNotFoundError, "n", None).keep_connection());
        assert!(!Error::server_error(ResultCode::ScanAbort, "n", None).keep_connection());
        assert!(!Error::server_error(ResultCode::QueryAborted, "n", None).keep_connection());
        assert!(Error::timeout("t").keep_connection());
        assert!(!Error::connection("c").keep_connection());
        assert!(!Error::from(std::io::Error::new(
            std::io::ErrorKind::UnexpectedEof,
            "eof"
        ))
        .keep_connection());
    }

    // ---- cause chain ----

    #[test]
    fn cause_reaches_the_underlying_failure_typed() {
        // What a failed command looks like after retries: MAX_RETRIES_EXCEEDED
        // on top, the real cause one link down.
        let inner = Error::timeout("Timeout reading from the network connection");
        let err = Error::max_retries_exceeded("Timeout after 1 tries")
            .chain_cause(Some(inner))
            .set_in_doubt(true, 1);

        assert_eq!(
            err.result_code(),
            i32::from(ClientResultCode::MaxRetriesExceeded)
        );
        assert!(err.in_doubt());

        // The timeout is reachable without parsing the message.
        let timeout_code = i32::from(u8::from(ResultCode::Timeout));
        let mut link = err.cause();
        let mut codes = Vec::new();
        while let Some(e) = link {
            codes.push(e.result_code());
            link = e.cause();
        }
        assert_eq!(codes, vec![timeout_code]);

        // A leaf error has no cause.
        assert!(Error::timeout("t").cause().is_none());
    }

    #[test]
    fn batch_read_timeout_is_not_in_doubt() {
        // is_write == false: nothing could have been applied.
        let err = Error::timeout("Timeout").set_in_doubt(false, 3);
        assert!(!err.in_doubt());
    }
}
