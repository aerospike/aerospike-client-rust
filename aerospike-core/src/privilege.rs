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

use std::convert::TryFrom;
use std::fmt;

use crate::errors::Error;

/// The privileges that the server defines.
///
/// The server extends this set over time. A code that this client has no
/// name for becomes [`Unknown`](Self::Unknown) with the raw value, so a role
/// listing from a newer server still succeeds.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd)]
#[non_exhaustive]
pub enum PrivilegeCode {
    /// The user can edit and remove other users. Global scope only.
    UserAdmin,

    /// The user can administer the system, except for user administration.
    /// An example is server configuration. Global scope only.
    SysAdmin,

    /// The user can administer UDFs and secondary indexes. Global scope only.
    DataAdmin,

    /// The user can administer user-defined functions (UDFs), for example
    /// create and drop a UDF. Global scope only. Requires server version 6+.
    UdfAdmin,

    /// The user can administer secondary indexes, for example create and
    /// drop an index. Global scope only. Requires server version 6+.
    SindexAdmin,

    /// The user can administer backups, for example start and abort a
    /// backup. Global scope only. Requires server version 8.2.1+. Until
    /// backup and restore are generally available, a server reports it in
    /// roles only when it starts with `--preview backup-restore`. Role name:
    /// `backup-admin`.
    BackupAdmin,

    /// The user can administer restores, for example start and abort a
    /// restore. Global scope only. The server version and preview
    /// requirements are those of [`BackupAdmin`](Self::BackupAdmin). Role
    /// name: `restore-admin`.
    RestoreAdmin,

    /// The user can read data only.
    Read,

    /// The user can read and write data.
    ReadWrite,

    /// The user can read and write data, also through user-defined
    /// functions.
    ReadWriteUdf,

    /// The user can write data only.
    Write,

    /// The user can truncate data only. Requires server version 6+.
    Truncate,

    /// The user can administer data masking.
    MaskingAdmin,

    /// The user can read masked data only.
    ReadMasked,

    /// The user can write masked data only.
    WriteMasked,

    /// A privilege code from the server that this client has no name for,
    /// with the raw value. The scope follows the server rule: a code below
    /// 10 is global, and a code from 10 up carries a namespace and a set.
    /// The client never sends it to the server by name.
    Unknown(u8),
}

/// The first privilege code that can be scoped to a namespace and set. The
/// server keeps the codes below it for global privileges and writes no
/// namespace or set for them in a role; from it up, every privilege carries
/// both. A code this client has no name for follows the same rule, so a
/// role listing from a newer server parses.
const FIRST_SCOPED_CODE: u8 = 10;

impl PrivilegeCode {
    /// Whether the privilege can be scoped to a namespace and set: decided by
    /// the code, as the server decides it.
    pub(crate) fn can_scope(&self) -> bool {
        u8::from(self) >= FIRST_SCOPED_CODE
    }
}

impl fmt::Display for PrivilegeCode {
    fn fmt(&self, f: &mut fmt::Formatter) -> Result<(), fmt::Error> {
        write!(f, "{}", String::from(self))
    }
}

/// One privilege of a role: a code and its scope.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Privilege {
    /// The privilege code.
    pub code: PrivilegeCode,

    /// The namespace that the privilege applies to. `None` applies it to
    /// all namespaces. A data privilege that the server returns holds an
    /// empty string here when it applies to all namespaces.
    pub namespace: Option<String>,

    /// The set that the privilege applies to, within the namespace. `None`
    /// applies it to all sets of the namespace. A data privilege that the
    /// server returns holds an empty string here when it applies to all sets.
    pub set_name: Option<String>,
}

impl Privilege {
    /// Creates a privilege.
    pub const fn new(
        code: PrivilegeCode,
        namespace: Option<String>,
        set_name: Option<String>,
    ) -> Self {
        Privilege {
            code,
            namespace,
            set_name,
        }
    }
}

/// Every code converts. A code that this client has no name for becomes
/// [`PrivilegeCode::Unknown`], so this conversion never fails.
impl TryFrom<u8> for PrivilegeCode {
    type Error = Error;
    fn try_from(pc: u8) -> std::result::Result<Self, Self::Error> {
        match pc {
            0 => Ok(PrivilegeCode::UserAdmin),
            1 => Ok(PrivilegeCode::SysAdmin),
            2 => Ok(PrivilegeCode::DataAdmin),
            3 => Ok(PrivilegeCode::UdfAdmin),
            4 => Ok(PrivilegeCode::SindexAdmin),
            5 => Ok(PrivilegeCode::BackupAdmin),
            6 => Ok(PrivilegeCode::RestoreAdmin),
            10 => Ok(PrivilegeCode::Read),
            11 => Ok(PrivilegeCode::ReadWrite),
            12 => Ok(PrivilegeCode::ReadWriteUdf),
            13 => Ok(PrivilegeCode::Write),
            14 => Ok(PrivilegeCode::Truncate),
            15 => Ok(PrivilegeCode::MaskingAdmin),
            16 => Ok(PrivilegeCode::ReadMasked),
            17 => Ok(PrivilegeCode::WriteMasked),
            _ => Ok(PrivilegeCode::Unknown(pc)),
        }
    }
}

impl From<&PrivilegeCode> for u8 {
    fn from(pc: &PrivilegeCode) -> u8 {
        match pc {
            PrivilegeCode::UserAdmin => 0,
            PrivilegeCode::SysAdmin => 1,
            PrivilegeCode::DataAdmin => 2,
            PrivilegeCode::UdfAdmin => 3,
            PrivilegeCode::SindexAdmin => 4,
            PrivilegeCode::BackupAdmin => 5,
            PrivilegeCode::RestoreAdmin => 6,
            PrivilegeCode::Read => 10,
            PrivilegeCode::ReadWrite => 11,
            PrivilegeCode::ReadWriteUdf => 12,
            PrivilegeCode::Write => 13,
            PrivilegeCode::Truncate => 14,
            PrivilegeCode::MaskingAdmin => 15,
            PrivilegeCode::ReadMasked => 16,
            PrivilegeCode::WriteMasked => 17,
            PrivilegeCode::Unknown(code) => *code,
        }
    }
}

impl From<&PrivilegeCode> for String {
    fn from(pc: &PrivilegeCode) -> String {
        match *pc {
            PrivilegeCode::UserAdmin => "user-admin".into(),
            PrivilegeCode::SysAdmin => "sys-admin".into(),
            PrivilegeCode::DataAdmin => "data-admin".into(),
            PrivilegeCode::UdfAdmin => "udf-admin".into(),
            PrivilegeCode::SindexAdmin => "sindex-admin".into(),
            PrivilegeCode::BackupAdmin => "backup-admin".into(),
            PrivilegeCode::RestoreAdmin => "restore-admin".into(),
            PrivilegeCode::Read => "read".into(),
            PrivilegeCode::ReadWrite => "read-write".into(),
            PrivilegeCode::ReadWriteUdf => "read-write-udf".into(),
            PrivilegeCode::Write => "write".into(),
            PrivilegeCode::Truncate => "truncate".into(),
            PrivilegeCode::MaskingAdmin => "masking-admin".into(),
            PrivilegeCode::ReadMasked => "read-masked".into(),
            PrivilegeCode::WriteMasked => "write-masked".into(),
            PrivilegeCode::Unknown(code) => format!("unknown-{code}"),
        }
    }
}

impl TryFrom<&str> for PrivilegeCode {
    type Error = Error;
    fn try_from(pc: &str) -> std::result::Result<Self, Self::Error> {
        match pc {
            "user-admin" => Ok(PrivilegeCode::UserAdmin),
            "sys-admin" => Ok(PrivilegeCode::SysAdmin),
            "data-admin" => Ok(PrivilegeCode::DataAdmin),
            "udf-admin" => Ok(PrivilegeCode::UdfAdmin),
            "sindex-admin" => Ok(PrivilegeCode::SindexAdmin),
            "backup-admin" => Ok(PrivilegeCode::BackupAdmin),
            "restore-admin" => Ok(PrivilegeCode::RestoreAdmin),
            "read" => Ok(PrivilegeCode::Read),
            "read-write" => Ok(PrivilegeCode::ReadWrite),
            "read-write-udf" => Ok(PrivilegeCode::ReadWriteUdf),
            "write" => Ok(PrivilegeCode::Write),
            "truncate" => Ok(PrivilegeCode::Truncate),
            "masking-admin" => Ok(PrivilegeCode::MaskingAdmin),
            "read-masked" => Ok(PrivilegeCode::ReadMasked),
            "write-masked" => Ok(PrivilegeCode::WriteMasked),
            _ => Err(Error::bad_response(format!("invalid privilege code {pc}"))),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn unknown_code_round_trips_and_scopes() {
        let code = PrivilegeCode::try_from(200u8).expect("unknown codes are kept, not rejected");
        assert_eq!(code, PrivilegeCode::Unknown(200));
        assert_eq!(u8::from(&code), 200);
        assert_eq!(String::from(&code), "unknown-200");
        assert!(code.can_scope());
        assert_eq!(
            PrivilegeCode::try_from(11u8).expect("named code"),
            PrivilegeCode::ReadWrite
        );
        assert!(PrivilegeCode::try_from("no-such-privilege").is_err());
    }

    /// Server 8.2.1 backup and restore privileges: codes 5 and 6, global.
    #[test]
    fn backup_and_restore_admin_codes_names_and_scope() {
        for (code, name, privilege) in [
            (5u8, "backup-admin", PrivilegeCode::BackupAdmin),
            (6u8, "restore-admin", PrivilegeCode::RestoreAdmin),
        ] {
            assert_eq!(PrivilegeCode::try_from(code).unwrap(), privilege);
            assert_eq!(u8::from(&privilege), code);
            assert_eq!(String::from(&privilege), name);
            assert_eq!(privilege.to_string(), name);
            assert_eq!(PrivilegeCode::try_from(name).unwrap(), privilege);
            assert!(!privilege.can_scope(), "{name} is global");
        }
    }

    /// Scope follows the code, named or not: below 10 global, 10 and up
    /// scoped. Every named code is listed, so a new one has to be placed.
    #[test]
    fn scope_follows_the_server_code_ranges() {
        let named = [
            (PrivilegeCode::UserAdmin, false),
            (PrivilegeCode::SysAdmin, false),
            (PrivilegeCode::DataAdmin, false),
            (PrivilegeCode::UdfAdmin, false),
            (PrivilegeCode::SindexAdmin, false),
            (PrivilegeCode::BackupAdmin, false),
            (PrivilegeCode::RestoreAdmin, false),
            (PrivilegeCode::Read, true),
            (PrivilegeCode::ReadWrite, true),
            (PrivilegeCode::ReadWriteUdf, true),
            (PrivilegeCode::Write, true),
            (PrivilegeCode::Truncate, true),
            (PrivilegeCode::MaskingAdmin, true),
            (PrivilegeCode::ReadMasked, true),
            (PrivilegeCode::WriteMasked, true),
        ];
        for (code, scoped) in named {
            assert_eq!(code.can_scope(), scoped, "{code}");
            let wire = u8::from(&code);
            assert_eq!(PrivilegeCode::try_from(wire).unwrap(), code);
            assert_eq!(PrivilegeCode::try_from(String::from(&code).as_str()).unwrap(), code);
        }
        for (wire, scoped) in [(7u8, false), (9, false), (18, true), (200, true)] {
            let code = PrivilegeCode::try_from(wire).unwrap();
            assert_eq!(code, PrivilegeCode::Unknown(wire));
            assert_eq!(code.can_scope(), scoped, "code {wire}");
        }
    }
}
