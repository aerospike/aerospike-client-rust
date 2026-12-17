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

use std::fmt;
use std::result::Result as StdResult;

#[cfg(feature = "serialization")]
use serde::Serialize;

/// Database operation error codes. The server defines them in its file `proto.h`.
#[cfg_attr(feature = "serialization", derive(Serialize))]
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum ResultCode {
    /// The operation was successful.
    Ok,

    /// Unknown server failure.
    ServerError,

    /// A read, a touch or a replace of a record that does not exist.
    KeyNotFoundError,

    /// A write to a record whose generation is not the expected one.
    GenerationError,

    /// The call of a database operation had one or more bad parameters.
    ParameterError,

    /// A create-only (write unique) operation on a record that already exists.
    KeyExistsError,

    /// A create-only (write unique) operation on a bin that already exists.
    BinExistsError,

    /// The server did not get the cluster id that it expected.
    ClusterKeyMismatch,

    /// The server has no memory left.
    ServerMemError,

    /// The client or the server timed out.
    Timeout,

    /// The current configuration does not allow the operation.
    AlwaysForbidden,

    /// The partition is unavailable.
    PartitionUnavailable,

    /// The configured bin type (single-bin or multi-bin) does not support the operation type.
    BinTypeError,

    /// The record size exceeds the limit.
    RecordTooBig,

    /// Too many concurrent operations on the same record.
    KeyBusy,

    /// The server aborted the scan.
    ScanAbort,

    /// The server does not support the feature (for example a scan with a UDF).
    UnsupportedFeature,

    /// The record has no bin of the given name.
    BinNotFound,

    /// The storage device is overloaded, and the server rejected the
    /// command. The client retries it like a timeout.
    DeviceOverload,

    /// Key type mismatch.
    KeyMismatch,

    /// Invalid namespace.
    InvalidNamespace,

    /// The bin name is longer than 15 characters, or there are too many unique bin names.
    BinNameTooLong,

    /// The operation is not allowed at this time.
    FailForbidden,

    /// A map put or `put_items` operation with a REPLACE policy did not find the key.
    ElementNotFound,

    /// A map put or `put_items` operation with a `CREATE_ONLY` policy found that the key
    /// already exists.
    ElementExists,

    /// The community edition does not support this enterprise-only feature.
    EnterpriseOnly,

    /// The server cannot apply the operation to the current bin value.
    OpNotApplicable,

    /// The server did not run the command, because the filter was false.
    FilteredOut,

    /// The write command lost a conflict to XDR.
    LostConflict,

    /// A string in the request is not valid UTF-8. Server 8.2.0+.
    InvalidEncoding,

    /// The write cannot complete until XDR finishes shipping.
    XdrKeyBusy,

    /// Another transaction blocks the record.
    MrtBlocked,

    /// The record version is not the one that the transaction expected.
    MrtVersionMismatch,

    /// The transaction expired.
    MrtExpired,

    /// The transaction exceeded its limit of 4096 write commands.
    MrtTooManyWrites,

    /// The transaction was already committed.
    MrtCommitted,

    /// The transaction was already aborted.
    MrtAborted,

    /// This transaction already locked the record.
    MrtAlreadyLocked,

    /// The transaction monitor record already exists.
    MrtMonitorExists,

    /// The query has no more records.
    QueryEnd,

    /// The connected server does not support security.
    SecurityNotSupported,

    /// Security is not enabled on the connected server.
    SecurityNotEnabled,

    /// The connected server does not support the security scheme.
    SecuritySchemeNotSupported,

    /// The administration command is invalid.
    InvalidCommand,

    /// The administration field is invalid.
    InvalidField,

    /// The security protocol was not followed.
    IllegalState,

    /// The user name is invalid.
    InvalidUser,

    /// The user already exists.
    UserAlreadyExists,

    /// The password is invalid.
    InvalidPassword,

    /// The password has expired.
    ExpiredPassword,

    /// The password is forbidden (for example, it was used recently).
    ForbiddenPassword,

    /// The security credential is invalid.
    InvalidCredential,

    /// The login session expired.
    ExpiredSession,

    /// The role name is invalid.
    InvalidRole,

    /// The role already exists.
    RoleAlreadyExists,

    /// The privilege is invalid.
    InvalidPrivilege,

    /// The IP address allowlist is invalid (`INVALID_WHITELIST` in the server
    /// and the Java/Go clients).
    InvalidAllowlist,

    /// Quotas are not enabled on the server.
    QuotasNotEnabled,

    /// The quota value is invalid.
    InvalidQuota,

    /// The user must authenticate before a database operation.
    NotAuthenticated,

    /// The user does not have the role that the database operation requires.
    RoleViolation,

    /// The command is not allowed, because the IP address of the sender is
    /// not on the allowlist (`NOT_WHITELISTED` in the server and the Java/Go
    /// clients).
    NotAllowlisted,

    /// The quota is exceeded.
    QuotaExceeded,

    /// An external login was sent to a server that has no LDAP configured.
    LdapNotEnabled,

    /// The server could not set up its connection to the LDAP server.
    LdapSetup,

    /// The server could not set up TLS to the LDAP server.
    LdapTlsSetup,

    /// The LDAP server refused the user or the password of an external
    /// login.
    LdapAuthentication,

    /// The query of the server to the LDAP server failed.
    LdapQuery,

    /// A user-defined function (UDF) returned an error code.
    UdfBadResponse,

    /// Batch functionality is disabled.
    BatchDisabled,

    /// The batch exceeded the maximum number of requests.
    BatchMaxRequestsExceeded,

    /// All batch queues are full.
    BatchQueuesFull,

    /// The `GeoJSON` of an insert or update is invalid.
    InvalidGeojson,

    /// The secondary index already exists (`INDEX_FOUND` in the server and Go,
    /// `INDEX_ALREADY_EXISTS` in Java).
    IndexFound,

    /// The requested secondary index does not exist.
    IndexNotFound,

    /// The secondary index exceeded its memory space.
    IndexOom,

    /// The secondary index is not available.
    IndexNotReadable,

    /// Generic secondary index error.
    IndexGeneric,

    /// The index name exceeds the maximum length.
    IndexNameMaxLen,

    /// The maximum number of indexes is exceeded.
    IndexMaxCount,

    /// The secondary index query was aborted.
    QueryAborted,

    /// The secondary index query queue is full.
    QueryQueueFull,

    /// The secondary index query timed out on the server.
    QueryTimeout,

    /// Generic query error.
    QueryGeneric,

    /// A query `NetIo` error on the server.
    QueryNetioErr,

    /// The statement was sent with a duplicate `TaskId`.
    QueryDuplicate,

    /// A server result code that this client does not know.
    Unknown(u8),
}

impl ResultCode {
    /// Convert the result code from the server response.
    pub(crate) const fn from_u8(n: u8) -> ResultCode {
        match n {
            0 => ResultCode::Ok,
            1 => ResultCode::ServerError,
            2 => ResultCode::KeyNotFoundError,
            3 => ResultCode::GenerationError,
            4 => ResultCode::ParameterError,
            5 => ResultCode::KeyExistsError,
            6 => ResultCode::BinExistsError,
            7 => ResultCode::ClusterKeyMismatch,
            8 => ResultCode::ServerMemError,
            9 => ResultCode::Timeout,
            10 => ResultCode::AlwaysForbidden,
            11 => ResultCode::PartitionUnavailable,
            12 => ResultCode::BinTypeError,
            13 => ResultCode::RecordTooBig,
            14 => ResultCode::KeyBusy,
            15 => ResultCode::ScanAbort,
            16 => ResultCode::UnsupportedFeature,
            17 => ResultCode::BinNotFound,
            18 => ResultCode::DeviceOverload,
            19 => ResultCode::KeyMismatch,
            20 => ResultCode::InvalidNamespace,
            21 => ResultCode::BinNameTooLong,
            22 => ResultCode::FailForbidden,
            23 => ResultCode::ElementNotFound,
            24 => ResultCode::ElementExists,
            26 => ResultCode::OpNotApplicable,
            27 => ResultCode::FilteredOut,
            28 => ResultCode::LostConflict,
            29 => ResultCode::InvalidEncoding,
            32 => ResultCode::XdrKeyBusy,
            120 => ResultCode::MrtBlocked,
            121 => ResultCode::MrtVersionMismatch,
            122 => ResultCode::MrtExpired,
            123 => ResultCode::MrtTooManyWrites,
            124 => ResultCode::MrtCommitted,
            125 => ResultCode::MrtAborted,
            126 => ResultCode::MrtAlreadyLocked,
            127 => ResultCode::MrtMonitorExists,
            25 => ResultCode::EnterpriseOnly,
            50 => ResultCode::QueryEnd,
            51 => ResultCode::SecurityNotSupported,
            52 => ResultCode::SecurityNotEnabled,
            53 => ResultCode::SecuritySchemeNotSupported,
            54 => ResultCode::InvalidCommand,
            55 => ResultCode::InvalidField,
            56 => ResultCode::IllegalState,
            60 => ResultCode::InvalidUser,
            61 => ResultCode::UserAlreadyExists,
            62 => ResultCode::InvalidPassword,
            63 => ResultCode::ExpiredPassword,
            64 => ResultCode::ForbiddenPassword,
            65 => ResultCode::InvalidCredential,
            66 => ResultCode::ExpiredSession,
            70 => ResultCode::InvalidRole,
            71 => ResultCode::RoleAlreadyExists,
            72 => ResultCode::InvalidPrivilege,
            73 => ResultCode::InvalidAllowlist,
            74 => ResultCode::QuotasNotEnabled,
            75 => ResultCode::InvalidQuota,
            80 => ResultCode::NotAuthenticated,
            81 => ResultCode::RoleViolation,
            82 => ResultCode::NotAllowlisted,
            83 => ResultCode::QuotaExceeded,
            90 => ResultCode::LdapNotEnabled,
            91 => ResultCode::LdapSetup,
            92 => ResultCode::LdapTlsSetup,
            93 => ResultCode::LdapAuthentication,
            94 => ResultCode::LdapQuery,
            100 => ResultCode::UdfBadResponse,
            150 => ResultCode::BatchDisabled,
            151 => ResultCode::BatchMaxRequestsExceeded,
            152 => ResultCode::BatchQueuesFull,
            160 => ResultCode::InvalidGeojson,
            200 => ResultCode::IndexFound,
            201 => ResultCode::IndexNotFound,
            202 => ResultCode::IndexOom,
            203 => ResultCode::IndexNotReadable,
            204 => ResultCode::IndexGeneric,
            205 => ResultCode::IndexNameMaxLen,
            206 => ResultCode::IndexMaxCount,
            210 => ResultCode::QueryAborted,
            211 => ResultCode::QueryQueueFull,
            212 => ResultCode::QueryTimeout,
            213 => ResultCode::QueryGeneric,
            214 => ResultCode::QueryNetioErr,
            215 => ResultCode::QueryDuplicate,
            code => ResultCode::Unknown(code),
        }
    }

    /// Converts a result code into a string.
    pub fn into_string(self) -> String {
        match self {
            ResultCode::Ok => String::from("ok"),
            ResultCode::ServerError => String::from("Server error"),
            ResultCode::KeyNotFoundError => String::from("Key not found"),
            ResultCode::GenerationError => String::from("Generation error"),
            ResultCode::ParameterError => String::from("Parameter error"),
            ResultCode::KeyExistsError => String::from("Key already exists"),
            ResultCode::BinExistsError => String::from("Bin already exists"),
            ResultCode::ClusterKeyMismatch => String::from("Cluster key mismatch"),
            ResultCode::ServerMemError => String::from("Server memory error"),
            ResultCode::Timeout => String::from("Timeout"),
            ResultCode::AlwaysForbidden => String::from("Operation not allowed"),
            ResultCode::PartitionUnavailable => String::from("Partition unavailable"),
            ResultCode::BinTypeError => String::from("Bin type error"),
            ResultCode::RecordTooBig => String::from("Record too big"),
            ResultCode::KeyBusy => String::from("Hot key"),
            ResultCode::ScanAbort => String::from("Scan aborted"),
            ResultCode::UnsupportedFeature => String::from("Unsupported Server Feature"),
            ResultCode::BinNotFound => String::from("Bin not found"),
            ResultCode::DeviceOverload => String::from("Device overload"),
            ResultCode::KeyMismatch => String::from("Key mismatch"),
            ResultCode::InvalidNamespace => String::from("Namespace not found"),
            ResultCode::BinNameTooLong => {
                String::from("Bin name length greater than 15 characters or maximum bins exceeded")
            }
            ResultCode::FailForbidden => String::from("Operation not allowed at this time"),
            ResultCode::ElementNotFound => String::from("Element not found"),
            ResultCode::ElementExists => String::from("Element already exists"),
            ResultCode::OpNotApplicable => String::from("Operation not applicable"),
            ResultCode::FilteredOut => String::from("Command filtered out"),
            ResultCode::LostConflict => String::from("Command failed due to conflict with XDR"),
            ResultCode::InvalidEncoding => String::from("Invalid UTF-8 encoding"),
            ResultCode::XdrKeyBusy => {
                String::from("Write can't complete until XDR finishes shipping")
            }
            ResultCode::MrtBlocked => {
                String::from("Transaction record blocked by another transaction")
            }
            ResultCode::MrtVersionMismatch => String::from("Expected transaction version mismatch"),
            ResultCode::MrtExpired => String::from("Transaction expired"),
            ResultCode::MrtTooManyWrites => {
                String::from("Transaction write command limit (4096) exceeded")
            }
            ResultCode::MrtCommitted => String::from("Transaction was already committed"),
            ResultCode::MrtAborted => String::from("Transaction was already aborted"),
            ResultCode::MrtAlreadyLocked => {
                String::from("Record already locked by this transaction")
            }
            ResultCode::MrtMonitorExists => {
                String::from("Transaction monitor record already exists")
            }
            ResultCode::EnterpriseOnly => {
                String::from("Enterprise-only feature not supported by community edition")
            }
            ResultCode::QueryEnd => String::from("Query end"),
            ResultCode::SecurityNotSupported => String::from("Security not supported"),
            ResultCode::SecurityNotEnabled => String::from("Security not enabled"),
            ResultCode::SecuritySchemeNotSupported => String::from("Security scheme not supported"),
            ResultCode::InvalidCommand => String::from("Invalid command"),
            ResultCode::InvalidField => String::from("Invalid field"),
            ResultCode::IllegalState => String::from("Illegal state"),
            ResultCode::InvalidUser => String::from("Invalid user"),
            ResultCode::UserAlreadyExists => String::from("User already exists"),
            ResultCode::InvalidPassword => String::from("Invalid password"),
            ResultCode::ExpiredPassword => String::from("Expired password"),
            ResultCode::ForbiddenPassword => String::from("Forbidden password"),
            ResultCode::InvalidCredential => String::from("Invalid credential"),
            ResultCode::ExpiredSession => String::from("Login session expired"),
            ResultCode::InvalidRole => String::from("Invalid role"),
            ResultCode::RoleAlreadyExists => String::from("Role already exists"),
            ResultCode::InvalidPrivilege => String::from("Invalid privilege"),
            ResultCode::InvalidAllowlist => String::from("Invalid allowlist"),
            ResultCode::QuotasNotEnabled => String::from("Quotas not enabled"),
            ResultCode::InvalidQuota => String::from("Invalid quota"),
            ResultCode::NotAuthenticated => String::from("Not authenticated"),
            ResultCode::RoleViolation => String::from("Role violation"),
            ResultCode::NotAllowlisted => String::from("Command not allowlisted"),
            ResultCode::QuotaExceeded => String::from("Quota exceeded"),
            ResultCode::LdapNotEnabled => String::from("LDAP not enabled"),
            ResultCode::LdapSetup => String::from("LDAP setup error"),
            ResultCode::LdapTlsSetup => String::from("LDAP TLS setup error"),
            ResultCode::LdapAuthentication => String::from("LDAP authentication error"),
            ResultCode::LdapQuery => String::from("LDAP query error"),
            ResultCode::UdfBadResponse => String::from("Udf returned error"),
            ResultCode::BatchDisabled => String::from("Batch functionality has been disabled"),
            ResultCode::BatchMaxRequestsExceeded => {
                String::from("Batch max requests have been exceeded")
            }
            ResultCode::BatchQueuesFull => String::from("All batch queues are full"),
            ResultCode::InvalidGeojson => String::from("Invalid GeoJSON on insert/update"),
            ResultCode::IndexFound => String::from("Index already exists"),
            ResultCode::IndexNotFound => String::from("Index not found"),
            ResultCode::IndexOom => String::from("Index out of memory"),
            ResultCode::IndexNotReadable => String::from("Index not readable"),
            ResultCode::IndexGeneric => String::from("Index error"),
            ResultCode::IndexNameMaxLen => String::from("Index name max length exceeded"),
            ResultCode::IndexMaxCount => String::from("Index count exceeds max"),
            ResultCode::QueryAborted => String::from("Query aborted"),
            ResultCode::QueryQueueFull => String::from("Query queue full"),
            ResultCode::QueryTimeout => String::from("Query timeout"),
            ResultCode::QueryGeneric => String::from("Query error"),
            ResultCode::QueryNetioErr => String::from("Query NetIo error on server"),
            ResultCode::QueryDuplicate => String::from("Duplicate TaskId sent for the statement"),
            ResultCode::Unknown(code) => format!("Unknown server error code: {code}"),
        }
    }
}

impl From<ResultCode> for u8 {
    /// The wire value of the result code (the inverse of `ResultCode::from(u8)`).
    fn from(rc: ResultCode) -> u8 {
        match rc {
            ResultCode::Ok => 0,
            ResultCode::ServerError => 1,
            ResultCode::KeyNotFoundError => 2,
            ResultCode::GenerationError => 3,
            ResultCode::ParameterError => 4,
            ResultCode::KeyExistsError => 5,
            ResultCode::BinExistsError => 6,
            ResultCode::ClusterKeyMismatch => 7,
            ResultCode::ServerMemError => 8,
            ResultCode::Timeout => 9,
            ResultCode::AlwaysForbidden => 10,
            ResultCode::PartitionUnavailable => 11,
            ResultCode::BinTypeError => 12,
            ResultCode::RecordTooBig => 13,
            ResultCode::KeyBusy => 14,
            ResultCode::ScanAbort => 15,
            ResultCode::UnsupportedFeature => 16,
            ResultCode::BinNotFound => 17,
            ResultCode::DeviceOverload => 18,
            ResultCode::KeyMismatch => 19,
            ResultCode::InvalidNamespace => 20,
            ResultCode::BinNameTooLong => 21,
            ResultCode::FailForbidden => 22,
            ResultCode::ElementNotFound => 23,
            ResultCode::ElementExists => 24,
            ResultCode::OpNotApplicable => 26,
            ResultCode::FilteredOut => 27,
            ResultCode::LostConflict => 28,
            ResultCode::InvalidEncoding => 29,
            ResultCode::XdrKeyBusy => 32,
            ResultCode::MrtBlocked => 120,
            ResultCode::MrtVersionMismatch => 121,
            ResultCode::MrtExpired => 122,
            ResultCode::MrtTooManyWrites => 123,
            ResultCode::MrtCommitted => 124,
            ResultCode::MrtAborted => 125,
            ResultCode::MrtAlreadyLocked => 126,
            ResultCode::MrtMonitorExists => 127,
            ResultCode::EnterpriseOnly => 25,
            ResultCode::QueryEnd => 50,
            ResultCode::SecurityNotSupported => 51,
            ResultCode::SecurityNotEnabled => 52,
            ResultCode::SecuritySchemeNotSupported => 53,
            ResultCode::InvalidCommand => 54,
            ResultCode::InvalidField => 55,
            ResultCode::IllegalState => 56,
            ResultCode::InvalidUser => 60,
            ResultCode::UserAlreadyExists => 61,
            ResultCode::InvalidPassword => 62,
            ResultCode::ExpiredPassword => 63,
            ResultCode::ForbiddenPassword => 64,
            ResultCode::InvalidCredential => 65,
            ResultCode::ExpiredSession => 66,
            ResultCode::InvalidRole => 70,
            ResultCode::RoleAlreadyExists => 71,
            ResultCode::InvalidPrivilege => 72,
            ResultCode::InvalidAllowlist => 73,
            ResultCode::QuotasNotEnabled => 74,
            ResultCode::InvalidQuota => 75,
            ResultCode::NotAuthenticated => 80,
            ResultCode::RoleViolation => 81,
            ResultCode::NotAllowlisted => 82,
            ResultCode::QuotaExceeded => 83,
            ResultCode::LdapNotEnabled => 90,
            ResultCode::LdapSetup => 91,
            ResultCode::LdapTlsSetup => 92,
            ResultCode::LdapAuthentication => 93,
            ResultCode::LdapQuery => 94,
            ResultCode::UdfBadResponse => 100,
            ResultCode::BatchDisabled => 150,
            ResultCode::BatchMaxRequestsExceeded => 151,
            ResultCode::BatchQueuesFull => 152,
            ResultCode::InvalidGeojson => 160,
            ResultCode::IndexFound => 200,
            ResultCode::IndexNotFound => 201,
            ResultCode::IndexOom => 202,
            ResultCode::IndexNotReadable => 203,
            ResultCode::IndexGeneric => 204,
            ResultCode::IndexNameMaxLen => 205,
            ResultCode::IndexMaxCount => 206,
            ResultCode::QueryAborted => 210,
            ResultCode::QueryQueueFull => 211,
            ResultCode::QueryTimeout => 212,
            ResultCode::QueryGeneric => 213,
            ResultCode::QueryNetioErr => 214,
            ResultCode::QueryDuplicate => 215,
            ResultCode::Unknown(code) => code,
        }
    }
}

impl From<u8> for ResultCode {
    fn from(val: u8) -> ResultCode {
        ResultCode::from_u8(val)
    }
}

impl From<ResultCode> for String {
    fn from(code: ResultCode) -> String {
        code.into_string()
    }
}

impl fmt::Display for ResultCode {
    fn fmt(&self, f: &mut fmt::Formatter) -> StdResult<(), fmt::Error> {
        write!(f, "{}", self.into_string())
    }
}

/// Client-side error codes: the negative values that a failure generated on
/// the client reports through
/// [`Error::result_code`](crate::errors::Error::result_code).
///
/// A server failure carries a [`ResultCode`] (a wire value of 0 or more). A
/// failure that the client generates carries one of these codes. A language
/// binding can thus map every [`Error`](crate::errors::Error) to a number
/// with [`Error::result_code`](crate::errors::Error::result_code), and to a
/// typed code with
/// [`Error::client_result_code`](crate::errors::Error::client_result_code).
///
/// Four client-side failures use a server code and are not in this list: a
/// timeout at the deadline (`TIMEOUT`, 9), an invalid argument
/// (`PARAMETER_ERROR`, 4), an invalid namespace (20) and a UDF failure (100).
#[cfg_attr(feature = "serialization", derive(Serialize))]
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum ClientResultCode {
    /// `use_services_alternate` is set and a node has no alternate access
    /// address.
    AlternateAddressMissing,

    /// The seed candidate provider failed at client construction and the
    /// merge policy left no seed host to try.
    SeedDiscoveryFailed,

    /// A node was left with no address of its own: every address it has
    /// after translation is another node's `host:port` as well, or one
    /// of them is the socket of another live node.
    TranslationCollision,

    /// The address translator has no mapping for an advertised endpoint and
    /// `translation_on_miss` is `Strict`.
    TranslationMiss,

    /// The transaction was already aborted. Reserved: this client does not
    /// produce it.
    TxnAlreadyAborted,

    /// The transaction was already committed. Reserved: this client does
    /// not produce it.
    TxnAlreadyCommitted,

    /// The transaction failed.
    TxnFailed,

    /// One or more keys failed in a batch. Reserved: this client does not
    /// produce it. The outcome of each key is on the rows of the
    /// [`BatchOperation`](crate::BatchOperation)s of the caller, and a batch
    /// that fails returns the failure that ended it.
    BatchFailed,

    /// A node ended its answer to a batch with no row for a key.
    NoResponse,

    /// The node reached its maximum error rate (the circuit breaker of the node).
    MaxErrorRate,

    /// The command used all its retries.
    MaxRetriesExceeded,

    /// Client serialization error.
    SerializeError,

    /// The asynchronous delay queue is full. Reserved: this client does not produce it.
    AsyncQueueFull,

    /// The server does not accept requests (a connection failure).
    ServerNotAvailable,

    /// The node has no ready connection, or it already has its maximum number of connections.
    NoMoreConnections,

    /// A query ended early. Reserved: this client does not produce it. A
    /// query that ends early has `ScanTerminated`.
    QueryTerminated,

    /// A scan or query record stream ended early.
    ScanTerminated,

    /// The chosen node is not active.
    InvalidNodeError,

    /// Client parse error.
    ParseError,

    /// Generic client error.
    ClientError,

    /// A client error code that this client does not know.
    Unknown(i32),
}

impl ClientResultCode {
    /// Convert a Java-compatible numeric client code into the enum.
    pub(crate) const fn from_i32(n: i32) -> ClientResultCode {
        match n {
            -28 => ClientResultCode::AlternateAddressMissing,
            -27 => ClientResultCode::SeedDiscoveryFailed,
            -26 => ClientResultCode::TranslationCollision,
            -25 => ClientResultCode::TranslationMiss,
            -19 => ClientResultCode::TxnAlreadyAborted,
            -18 => ClientResultCode::TxnAlreadyCommitted,
            -17 => ClientResultCode::TxnFailed,
            -16 => ClientResultCode::BatchFailed,
            -15 => ClientResultCode::NoResponse,
            -12 => ClientResultCode::MaxErrorRate,
            -11 => ClientResultCode::MaxRetriesExceeded,
            -10 => ClientResultCode::SerializeError,
            -9 => ClientResultCode::AsyncQueueFull,
            -8 => ClientResultCode::ServerNotAvailable,
            -7 => ClientResultCode::NoMoreConnections,
            -5 => ClientResultCode::QueryTerminated,
            -4 => ClientResultCode::ScanTerminated,
            -3 => ClientResultCode::InvalidNodeError,
            -2 => ClientResultCode::ParseError,
            -1 => ClientResultCode::ClientError,
            code => ClientResultCode::Unknown(code),
        }
    }

    /// Converts a client result code into a string.
    pub fn into_string(self) -> String {
        match self {
            ClientResultCode::AlternateAddressMissing => String::from("Alternate address missing"),
            ClientResultCode::SeedDiscoveryFailed => String::from("Seed discovery failed"),
            ClientResultCode::TranslationCollision => {
                String::from("Address translation collision")
            }
            ClientResultCode::TranslationMiss => String::from("Address translation miss"),
            ClientResultCode::TxnAlreadyAborted => String::from("Transaction already aborted"),
            ClientResultCode::TxnAlreadyCommitted => String::from("Transaction already committed"),
            ClientResultCode::TxnFailed => String::from("Transaction failed"),
            ClientResultCode::BatchFailed => String::from("One or more keys failed in a batch"),
            ClientResultCode::NoResponse => String::from("No response received from server"),
            ClientResultCode::MaxErrorRate => String::from("Max errors limit reached"),
            ClientResultCode::MaxRetriesExceeded => String::from("Max retries exceeded"),
            ClientResultCode::SerializeError => String::from("Serialize error"),
            ClientResultCode::AsyncQueueFull => String::from("Async delay queue is full"),
            ClientResultCode::ServerNotAvailable => {
                String::from("Server is not accepting requests")
            }
            ClientResultCode::NoMoreConnections => String::from("No more available connections"),
            ClientResultCode::QueryTerminated => String::from("Query was terminated"),
            ClientResultCode::ScanTerminated => String::from("Scan was terminated"),
            ClientResultCode::InvalidNodeError => String::from("Invalid node"),
            ClientResultCode::ParseError => String::from("Parse error"),
            ClientResultCode::ClientError => String::from("Client error"),
            ClientResultCode::Unknown(code) => {
                format!("Unknown client error code: {code}")
            }
        }
    }
}

impl From<i32> for ClientResultCode {
    fn from(val: i32) -> ClientResultCode {
        ClientResultCode::from_i32(val)
    }
}

impl From<ClientResultCode> for i32 {
    /// The numeric value (the inverse of `ClientResultCode::from(i32)`).
    fn from(rc: ClientResultCode) -> i32 {
        match rc {
            ClientResultCode::AlternateAddressMissing => -28,
            ClientResultCode::SeedDiscoveryFailed => -27,
            ClientResultCode::TranslationCollision => -26,
            ClientResultCode::TranslationMiss => -25,
            ClientResultCode::TxnAlreadyAborted => -19,
            ClientResultCode::TxnAlreadyCommitted => -18,
            ClientResultCode::TxnFailed => -17,
            ClientResultCode::BatchFailed => -16,
            ClientResultCode::NoResponse => -15,
            ClientResultCode::MaxErrorRate => -12,
            ClientResultCode::MaxRetriesExceeded => -11,
            ClientResultCode::SerializeError => -10,
            ClientResultCode::AsyncQueueFull => -9,
            ClientResultCode::ServerNotAvailable => -8,
            ClientResultCode::NoMoreConnections => -7,
            ClientResultCode::QueryTerminated => -5,
            ClientResultCode::ScanTerminated => -4,
            ClientResultCode::InvalidNodeError => -3,
            ClientResultCode::ParseError => -2,
            ClientResultCode::ClientError => -1,
            ClientResultCode::Unknown(code) => code,
        }
    }
}

impl From<ClientResultCode> for String {
    fn from(code: ClientResultCode) -> String {
        code.into_string()
    }
}

impl fmt::Display for ClientResultCode {
    fn fmt(&self, f: &mut fmt::Formatter) -> StdResult<(), fmt::Error> {
        write!(f, "{}", self.into_string())
    }
}

#[cfg(test)]
mod tests {
    use super::{ClientResultCode, ResultCode};

    #[test]
    fn client_code_i32_round_trip() {
        // Every known negative code maps back to itself; gaps and positives
        // fall through to Unknown but still round-trip numerically.
        for n in -30i32..=0 {
            let rc = ClientResultCode::from(n);
            assert_eq!(i32::from(rc), n, "round trip failed for {n}");
        }
        // The discovery codes share Java's numbering.
        assert_eq!(ClientResultCode::from(-25), ClientResultCode::TranslationMiss);
        assert_eq!(
            ClientResultCode::from(-26),
            ClientResultCode::TranslationCollision
        );
        assert_eq!(
            ClientResultCode::from(-27),
            ClientResultCode::SeedDiscoveryFailed
        );
        assert_eq!(
            ClientResultCode::from(-28),
            ClientResultCode::AlternateAddressMissing
        );
    }

    #[test]
    fn client_code_into_string() {
        let result: String = ClientResultCode::MaxRetriesExceeded.into();
        assert_eq!("Max retries exceeded", result);
        assert_eq!(
            "Unknown client error code: -42",
            ClientResultCode::Unknown(-42).to_string()
        );
        assert_eq!("Client error", format!("{}", ClientResultCode::ClientError));
    }

    #[test]
    fn u8_round_trip() {
        // Every wire value maps back to itself through the inverse impl.
        for n in 0u8..=255 {
            let rc = ResultCode::from(n);
            assert_eq!(u8::from(rc), n, "round trip failed for {n}");
        }
    }

    #[test]
    fn from_result_code() {
        assert_eq!(ResultCode::KeyNotFoundError, ResultCode::from(2u8));
        assert_eq!(ResultCode::InvalidEncoding, ResultCode::from(29u8));
        assert_eq!(
            ResultCode::InvalidEncoding.to_string(),
            "Invalid UTF-8 encoding"
        );
    }

    /// The codes a server with LDAP answers a login with have names, and
    /// keep their numbers.
    #[test]
    fn the_ldap_codes_have_names() {
        for code in 90u8..=94 {
            let name: String = ResultCode::from(code).into();
            assert!(name.starts_with("LDAP"), "{code}: {name}");
            assert_eq!(u8::from(ResultCode::from(code)), code);
        }
    }

    #[test]
    fn from_unknown_result_code() {
        assert_eq!(ResultCode::Unknown(234), ResultCode::from(234u8));
    }

    #[test]
    fn into_string() {
        let result: String = ResultCode::KeyNotFoundError.into();
        assert_eq!("Key not found", result);
    }

    #[test]
    fn unknown_into_string() {
        let result: String = ResultCode::Unknown(234).into();
        assert_eq!("Unknown server error code: 234", result);
    }
}
