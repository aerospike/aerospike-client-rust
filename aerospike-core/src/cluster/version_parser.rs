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

//! The version of a server node: how it is read from the node's `build`,
//! how two versions compare, and from which version on each feature is there.
//!
//! The Kani harnesses at the end prove the order, the gates and the reader
//! for every input; `proofs/client/README.md` lists them.

use crate::errors::{Error, Result};

#[derive(Debug, Default, PartialEq, Eq, PartialOrd, Clone)]
/// The version of a server node: `major.minor.patch.build`.
///
/// Versions compare number by number, the major number first. The
/// `supports_*` methods tell whether a server of this version has a feature.
pub struct Version {
    /// The major number.
    pub major: u64,
    /// The minor number.
    pub minor: u64,
    /// The patch number.
    pub patch: u64,
    /// The build number.
    pub build: u64,
}

impl Version {
    /// Builds a version from its four numbers.
    pub const fn new(major: u64, minor: u64, patch: u64, build: u64) -> Self {
        Version {
            major,
            minor,
            patch,
            build,
        }
    }
}

impl Version {
    /// Server takes the info commands as 8.1 spells them: `namespace=` for
    /// `ns=`, `bin=` and `type=` for `indexdata=`, `id=` for `trid=`, and
    /// `sindex-stat` for `sindex/`. Older servers know the old spelling only.
    pub(crate) fn takes_info_commands_of_8_1(&self) -> bool {
        self >= &Version::new(8, 1, 0, 0)
    }

    /// The server supports partition scans (4.9.0.3).
    pub fn supports_partition_scan(&self) -> bool {
        self >= &Version::new(4, 9, 0, 3)
    }

    /// The server supports the `query-show` and `scan-show` info commands
    /// (5.7).
    pub fn supports_query_show(&self) -> bool {
        self >= &Version::new(5, 7, 0, 0)
    }

    /// The server supports blob secondary indexes
    /// ([`IndexType::Blob`](crate::IndexType)) (7.0).
    pub fn supports_blob_index(&self) -> bool {
        self >= &Version::new(7, 0, 0, 0)
    }

    /// The server supports batch commands of any kind: reads, writes, deletes
    /// and UDFs (6.0).
    pub fn supports_batch_any(&self) -> bool {
        self >= &Version::new(6, 0, 0, 0)
    }

    /// The server supports partition queries (6.0).
    pub fn supports_partition_query(&self) -> bool {
        self >= &Version::new(6, 0, 0, 0)
    }

    /// The server takes the name of the client in the `user-agent-set` info
    /// command (8.1).
    pub fn supports_app_id(&self) -> bool {
        self >= &Version::new(8, 1, 0, 0)
    }

    /// The server supports CDT path expression operations: `select_by_path`
    /// and `modify_by_path` (8.1.1).
    pub fn supports_cdt_path_expressions(&self) -> bool {
        self >= &Version::new(8, 1, 1, 0)
    }

    /// The server supports the enhanced expression API: `in_list`,
    /// `map_keys`, `map_values`, `ctx_map_keys_in`, `ctx_and_filter` (8.1.2).
    pub fn supports_enhanced_expression_api(&self) -> bool {
        self >= &Version::new(8, 1, 2, 0)
    }

    /// The server supports CDT, expression, bit and HLL read operations
    /// on a foreground query (8.1.2). An earlier server accepts only plain
    /// bin reads as the operations of a query.
    pub fn supports_query_ops_projection_ext(&self) -> bool {
        self >= &Version::new(8, 1, 2, 0)
    }

    /// The server supports transactions (8.0).
    pub fn supports_mrt(&self) -> bool {
        self >= &Version::new(8, 0, 0, 0)
    }

    /// The server supports string operations and expressions (8.2).
    pub fn supports_string_operations(&self) -> bool {
        self >= &Version::new(8, 2, 0, 0)
    }

    /// The server accepts `INTEGER` as a secondary-index type
    /// ([`IndexType::Integer`](crate::IndexType::Integer)) (8.2). An older
    /// server knows only `NUMERIC`.
    pub fn supports_integer_index(&self) -> bool {
        self >= &Version::new(8, 2, 0, 0)
    }

    /// The server creates set indexes through the secondary-index commands
    /// (`sindex-create … indextype=set`) (8.1.2). See
    /// [`Client::create_set_index`](crate::Client::create_set_index).
    pub fn supports_set_index(&self) -> bool {
        self >= &Version::new(8, 1, 2, 0)
    }

    /// The server supports extended error detail: sub-code, message and
    /// expression trace (8.2). The caller asks for it with
    /// [`BasePolicy::error_detail_verbosity`](crate::policy::BasePolicy::error_detail_verbosity).
    /// An older server ignores the request.
    pub fn supports_extended_error_detail(&self) -> bool {
        self >= &Version::new(8, 2, 0, 0)
    }

    /// The server compiles a textual AEL filter itself (8.2). The client
    /// sends the text in filter field 43 (`[128, <utf-8 bin>]`).
    pub fn supports_server_compiled_ael(&self) -> bool {
        self >= &Version::new(8, 2, 0, 0)
    }

    /// The server supports `VECTOR` values and expressions (8.2.1).
    pub fn supports_vector(&self) -> bool {
        self >= &Version::new(8, 2, 1, 0)
    }

    /// The server supports Top-K queries: the order-by and Top-K query fields
    /// (8.2.1).
    pub fn supports_query_top_k(&self) -> bool {
        self >= &Version::new(8, 2, 1, 0)
    }

    /// The server supports two-phase query selection: explain, then execute
    /// (8.2). The client sends the selection in field 44.
    pub fn supports_query_selection(&self) -> bool {
        self >= &Version::new(8, 2, 0, 0)
    }
}

/// Reads the four numbers `build` begins with: `8.1.3.0` out of
/// `8.1.3.0-55-g1a2b3c4`. Each is a run of ASCII digits that fits in a
/// `u64`, and a `.` stands between two of them. What follows the fourth
/// number is not read. `None` when the build does not begin that way.
pub fn leading_version(build: &[u8]) -> Option<Version> {
    let mut numbers = [0u64; 4];
    let mut at = 0;
    let mut number = 0;
    while number < 4 {
        if number > 0 {
            if build.get(at) != Some(&b'.') {
                return None;
            }
            at += 1;
        }
        let first = at;
        let mut value: u64 = 0;
        while let Some(digit) = build.get(at).filter(|byte| byte.is_ascii_digit()) {
            value = value.checked_mul(10)?.checked_add(u64::from(digit - b'0'))?;
            at += 1;
        }
        if at == first {
            return None;
        }
        numbers[number] = value;
        number += 1;
    }
    Some(Version::new(numbers[0], numbers[1], numbers[2], numbers[3]))
}

#[derive(Debug)]
pub struct VersionParser<'a> {
    s: &'a str,
}

impl<'a> VersionParser<'a> {
    pub const fn new(s: &'a str) -> Self {
        VersionParser { s }
    }

    pub fn parse(&self) -> Result<Version> {
        leading_version(self.s.as_bytes()).ok_or_else(|| {
            Error::client_error(format!("Could not parse node version string `{}`", self.s))
        })
    }
}

#[cfg(test)]
mod tests {
    use super::{leading_version, Version, VersionParser};

    /// The version just before `v`.
    fn before(v: &Version) -> Version {
        match (v.minor, v.patch, v.build) {
            (0, 0, 0) => Version::new(v.major - 1, u64::MAX, u64::MAX, u64::MAX),
            (_, 0, 0) => Version::new(v.major, v.minor - 1, u64::MAX, u64::MAX),
            (_, _, 0) => Version::new(v.major, v.minor, v.patch - 1, u64::MAX),
            _ => Version::new(v.major, v.minor, v.patch, v.build - 1),
        }
    }

    /// Each gate opens at the version the feature came with and is shut just
    /// before it. The first six are the constants of the Java client
    /// (`util/Version.java`, `NodeValidator.setFeatures`); the others are the
    /// releases named in the documentation of each feature.
    #[test]
    fn every_gate_opens_at_the_release_the_feature_came_with() {
        type Gate = fn(&Version) -> bool;
        let gates: [(&str, Gate, Version); 19] = [
            ("partition_scan", Version::supports_partition_scan, Version::new(4, 9, 0, 3)),
            ("query_show", Version::supports_query_show, Version::new(5, 7, 0, 0)),
            ("batch_any", Version::supports_batch_any, Version::new(6, 0, 0, 0)),
            ("partition_query", Version::supports_partition_query, Version::new(6, 0, 0, 0)),
            ("app_id", Version::supports_app_id, Version::new(8, 1, 0, 0)),
            ("info_commands_of_8_1", Version::takes_info_commands_of_8_1, Version::new(8, 1, 0, 0)),
            ("blob_index", Version::supports_blob_index, Version::new(7, 0, 0, 0)),
            ("mrt", Version::supports_mrt, Version::new(8, 0, 0, 0)),
            ("cdt_path_expressions", Version::supports_cdt_path_expressions, Version::new(8, 1, 1, 0)),
            ("enhanced_expression_api", Version::supports_enhanced_expression_api, Version::new(8, 1, 2, 0)),
            ("query_ops_projection_ext", Version::supports_query_ops_projection_ext, Version::new(8, 1, 2, 0)),
            ("set_index", Version::supports_set_index, Version::new(8, 1, 2, 0)),
            ("string_operations", Version::supports_string_operations, Version::new(8, 2, 0, 0)),
            ("integer_index", Version::supports_integer_index, Version::new(8, 2, 0, 0)),
            ("extended_error_detail", Version::supports_extended_error_detail, Version::new(8, 2, 0, 0)),
            ("server_compiled_ael", Version::supports_server_compiled_ael, Version::new(8, 2, 0, 0)),
            ("query_selection", Version::supports_query_selection, Version::new(8, 2, 0, 0)),
            ("vector", Version::supports_vector, Version::new(8, 2, 1, 0)),
            ("query_top_k", Version::supports_query_top_k, Version::new(8, 2, 1, 0)),
        ];
        for (name, gate, release) in &gates {
            assert!(gate(release), "{name} is shut at its release");
            assert!(!gate(&before(release)), "{name} is open before its release");
            assert!(gate(&Version::new(u64::MAX, 0, 0, 0)), "{name} is shut on a later server");
            assert!(!gate(&Version::default()), "{name} is open on a server of no version");
        }
    }

    /// The reader takes what the pattern it replaced took,
    /// `^(\d+)\.(\d+)\.(\d+)\.(\d+)` with numbers that fit in a `u64`,
    /// and reads the same numbers: on every string of up to seven of these
    /// characters, and on longer ones around the largest number.
    #[test]
    fn the_reader_takes_what_the_pattern_it_replaced_took() {
        let pattern = regex::Regex::new(r"^(\d+)\.(\d+)\.(\d+)\.(\d+)").unwrap();
        let by_pattern = |text: &str| -> Option<Version> {
            let caps = pattern.captures(text)?;
            let number = |i: usize| caps.get(i).unwrap().as_str().parse::<u64>().ok();
            Some(Version::new(number(1)?, number(2)?, number(3)?, number(4)?))
        };

        let alphabet = b"019.-a";
        let mut checked = 0u32;
        for len in 0..=7u32 {
            for mut code in 0..alphabet.len().pow(len) {
                let mut text = String::new();
                for _ in 0..len {
                    text.push(alphabet[code % alphabet.len()] as char);
                    code /= alphabet.len();
                }
                assert_eq!(leading_version(text.as_bytes()), by_pattern(&text), "{text:?}");
                checked += 1;
            }
        }
        assert_eq!(checked, 335_923);

        let max = u64::MAX.to_string();
        for text in [
            format!("{max}.{max}.{max}.{max}"),
            format!("{max}0.1.2.3"),
            format!("1.2.3.{max}1"),
            "18446744073709551616.0.0.0".to_string(),
            "0.0.18446744073709551616.0".to_string(),
            "007.08.09.0010".to_string(),
            "8.1.0.0\n".to_string(),
            "\u{0668}.1.0.0".to_string(),
            "8.1.0.\u{0660}".to_string(),
            " 8.1.0.0".to_string(),
        ] {
            assert_eq!(leading_version(text.as_bytes()), by_pattern(&text), "{text:?}");
        }
        assert_eq!(
            leading_version(format!("{max}.0.0.{max}").as_bytes()),
            Some(Version::new(u64::MAX, 0, 0, u64::MAX))
        );
    }

    #[test]
    fn comparisons() {
        assert!(Version::new(1, 0, 0, 0) < Version::new(1, 0, 0, 1));
        assert!(Version::new(1, 0, 0, 0) <= Version::new(1, 0, 0, 1));

        assert!(Version::new(2, 1, 3, 2) > Version::new(2, 1, 3, 1));
        assert!(Version::new(2, 1, 3, 2) >= Version::new(2, 1, 3, 1));

        assert!(Version::new(4, 3, 2, 1) == Version::new(4, 3, 2, 1));
        assert!(Version::new(4, 3, 2, 1) <= Version::new(4, 3, 2, 1));
        assert!(Version::new(4, 3, 2, 1) >= Version::new(4, 3, 2, 1));
    }

    #[test]
    fn vector_and_top_k_support_require_server_8_2_1() {
        assert!(!Version::new(8, 1, 3, 0).supports_vector());
        assert!(!Version::new(8, 2, 0, 99).supports_vector());
        assert!(Version::new(8, 2, 1, 0).supports_vector());

        assert!(!Version::new(8, 2, 0, 99).supports_query_top_k());
        assert!(Version::new(8, 2, 1, 0).supports_query_top_k());
    }

    #[test]
    fn oversized_components_are_errors_not_panics() {
        // Each component is parsed as u64; a longer digit run must fail
        // the parse, not overflow inside an unwrap.
        assert!(VersionParser::new("99999999999999999999.1.2.3")
            .parse()
            .is_err());
        assert!(VersionParser::new("1.2.3.99999999999999999999")
            .parse()
            .is_err());
    }

    #[test]
    fn parse() {
        assert_eq!(
            Version::new(1, 2, 3, 4),
            VersionParser::new("1.2.3.4").parse().unwrap()
        );

        assert_eq!(
            Version::new(1, 2, 3, 4),
            VersionParser::new("1.2.3.4-asdfasdf").parse().unwrap()
        );

        assert_eq!(
            Version::new(1111, 2222, 333, 14),
            VersionParser::new("1111.2222.333.14").parse().unwrap()
        );

        assert_eq!(
            Version::new(1111, 2222, 333, 14),
            VersionParser::new("1111.2222.333.14.adtrwadfdsfk")
                .parse()
                .unwrap()
        );

        assert_eq!(
            Version::new(1111, 2222, 333, 14),
            VersionParser::new("1111.2222.333.14adtrwadfdsfk")
                .parse()
                .unwrap()
        );

        let invalid = vec![
            ".1.2.3.4",
            "1.2.3-asdfasdf",
            "1111..333.14",
            "1111.a2222.333.14-asdfasdf",
        ];

        for iv in invalid {
            assert!(VersionParser::new(iv).parse().is_err());
        }
    }
}

#[cfg(kani)]
mod proofs {
    use super::{leading_version, Version};
    use std::cmp::Ordering;

    fn any_version() -> Version {
        Version::new(kani::any(), kani::any(), kani::any(), kani::any())
    }

    /// The comparison of the Java client (`Version.compareTo`): the first
    /// number that differs decides, from the major down.
    fn number_by_number(a: &Version, b: &Version) -> Ordering {
        if a.major != b.major {
            return if a.major < b.major { Ordering::Less } else { Ordering::Greater };
        }
        if a.minor != b.minor {
            return if a.minor < b.minor { Ordering::Less } else { Ordering::Greater };
        }
        if a.patch != b.patch {
            return if a.patch < b.patch { Ordering::Less } else { Ordering::Greater };
        }
        if a.build != b.build {
            return if a.build < b.build { Ordering::Less } else { Ordering::Greater };
        }
        Ordering::Equal
    }

    /// Every gate, in the order of the releases the features came with.
    fn gates(v: &Version) -> [bool; 19] {
        [
            v.supports_partition_scan(),
            v.supports_query_show(),
            v.supports_batch_any(),
            v.supports_partition_query(),
            v.supports_blob_index(),
            v.supports_mrt(),
            v.supports_app_id(),
            v.takes_info_commands_of_8_1(),
            v.supports_cdt_path_expressions(),
            v.supports_enhanced_expression_api(),
            v.supports_query_ops_projection_ext(),
            v.supports_set_index(),
            v.supports_string_operations(),
            v.supports_integer_index(),
            v.supports_extended_error_detail(),
            v.supports_server_compiled_ael(),
            v.supports_query_selection(),
            v.supports_vector(),
            v.supports_query_top_k(),
        ]
    }

    /// Two versions compare as the Java client compares them, the operators
    /// agree with that order, and two versions are equal only when their four
    /// numbers are.
    #[kani::proof]
    fn versions_are_ordered_number_by_number_from_the_major_down() {
        let (a, b) = (any_version(), any_version());
        let order = number_by_number(&a, &b);
        assert!(a.partial_cmp(&b) == Some(order));
        assert!((a < b) == (order == Ordering::Less));
        assert!((a >= b) == (order != Ordering::Less));
        assert!((a == b) == (order == Ordering::Equal));
        assert!(b.partial_cmp(&a) == Some(order.reverse()));
    }

    /// The order has no cycle: what is at least a version that is at least a
    /// third is at least the third. A gate compares with one release, so this
    /// is what lets a newer server pass every gate an older one passes.
    #[kani::proof]
    fn the_order_of_versions_is_transitive() {
        let (a, b, c) = (any_version(), any_version(), any_version());
        if a >= b && b >= c {
            assert!(a >= c);
        }
        if a > b && b >= c {
            assert!(a > c);
        }
    }

    /// A feature a server has, every later server has: no gate shuts again.
    #[kani::proof]
    fn a_newer_server_passes_every_gate_an_older_one_passes() {
        let (older, newer) = (any_version(), any_version());
        kani::assume(newer >= older);
        let (before, after) = (gates(&older), gates(&newer));
        let mut i = 0;
        while i < before.len() {
            assert!(!before[i] || after[i]);
            i += 1;
        }
    }

    /// A server that has a feature has every feature of an earlier release:
    /// the gates open in the order of the releases, on every version.
    #[kani::proof]
    fn a_server_with_a_feature_has_every_feature_of_an_earlier_release() {
        let open = gates(&any_version());
        let mut i = 1;
        while i < open.len() {
            assert!(!open[i] || open[i - 1]);
            i += 1;
        }
    }

    const LONGEST: usize = 9;

    /// Any nine bytes, and how many of them are the build.
    fn any_build() -> ([u8; LONGEST], usize) {
        let bytes: [u8; LONGEST] = kani::any();
        let len: usize = kani::any();
        kani::assume(len <= LONGEST);
        (bytes, len)
    }

    /// No build of up to nine bytes makes the reader fail or read past its
    /// end. One that does not begin with a digit, or holds fewer than three
    /// dots, or two dots in a row before the fourth number, has no version.
    #[kani::proof]
    #[kani::unwind(11)]
    fn a_build_that_does_not_begin_with_four_numbers_has_no_version() {
        let (bytes, len) = any_build();
        let build = &bytes[..len];
        let version = leading_version(build);

        let mut dots = 0;
        let mut i = 0;
        while i < len {
            if build[i] == b'.' {
                dots += 1;
            }
            i += 1;
        }
        if len == 0 || !build[0].is_ascii_digit() || dots < 3 {
            assert!(version.is_none());
        }
        // A byte that is neither a digit nor a dot ends the reading: with
        // fewer than three dots before it, there are no four numbers.
        let mut dots_read = 0;
        let mut i = 0;
        while i < len && (build[i].is_ascii_digit() || build[i] == b'.') {
            if build[i] == b'.' {
                dots_read += 1;
                if i + 1 < len && build[i + 1] == b'.' && dots_read <= 3 {
                    assert!(version.is_none());
                }
            }
            i += 1;
        }
        if dots_read < 3 {
            assert!(version.is_none());
        }
        // Nine bytes hold at most six digits of one number.
        if let Some(v) = version {
            assert!(v.major < 1_000_000 && v.minor < 1_000_000);
            assert!(v.patch < 1_000_000 && v.build < 1_000_000);
        }
    }

    /// Four numbers with dots between them are read as they stand, whatever
    /// follows the fourth: here the first and the last of one or two digits.
    #[kani::proof]
    #[kani::unwind(11)]
    fn the_four_numbers_a_build_begins_with_are_its_version() {
        let digits: [u8; 6] = kani::any();
        let mut i = 0;
        while i < digits.len() {
            kani::assume(digits[i] < 10);
            i += 1;
        }
        let [a, a2, b, c, d, d2] = digits;
        let (two_first, two_last): (bool, bool) = (kani::any(), kani::any());
        let tail: u8 = kani::any();
        kani::assume(!tail.is_ascii_digit());

        let mut build = [0u8; 10];
        let mut len = 0;
        let mut push = |byte: u8| {
            build[len] = byte;
            len += 1;
        };
        push(b'0' + a);
        if two_first {
            push(b'0' + a2);
        }
        push(b'.');
        push(b'0' + b);
        push(b'.');
        push(b'0' + c);
        push(b'.');
        push(b'0' + d);
        if two_last {
            push(b'0' + d2);
        }
        if kani::any() {
            push(tail);
        }

        let major = if two_first { u64::from(a) * 10 + u64::from(a2) } else { u64::from(a) };
        let last = if two_last { u64::from(d) * 10 + u64::from(d2) } else { u64::from(d) };
        let read = leading_version(&build[..len]);
        assert!(read == Some(Version::new(major, u64::from(b), u64::from(c), last)));
    }
}
