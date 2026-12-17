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

use crate::value::Value;
#[cfg(feature = "serialization")]
use serde::Serialize;
use std::convert::From;

/// A record bin: a name and a value.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Bin {
    /// Bin name. At most 15 bytes: the client refuses a longer name with
    /// `InvalidArgument` before it sends the command.
    pub name: String,

    /// Bin value.
    pub value: Value,
}

impl Bin {
    /// Constructs a bin from a name and a value.
    pub fn new(name: impl Into<String>, val: Value) -> Self {
        Bin {
            name: name.into(),
            value: val,
        }
    }
}

impl AsRef<Bin> for Bin {
    fn as_ref(&self) -> &Self {
        self
    }
}

/// Constructs a bin from a name and a value. `None` gives the empty value `nil`.
#[macro_export]
macro_rules! as_bin {
    ($bin_name:expr, None) => {{
        $crate::Bin::new($bin_name, $crate::Value::Nil)
    }};
    ($bin_name:expr, $val:expr) => {{
        $crate::Bin::new($bin_name, $crate::Value::from($val))
    }};
}

/// Selects the bins that a read returns.
#[derive(Debug, Clone, PartialEq, Eq)]
#[cfg_attr(feature = "serialization", derive(Serialize))]
pub enum Bins {
    /// Read all bins.
    All,

    /// Read the record header (generation, expiration) only.
    None,

    /// Read only the bins with these names.
    Some(Vec<String>),
}

impl Bins {
    /// Returns `true` if the selector is `All`.
    pub const fn is_all(&self) -> bool {
        matches!(*self, Bins::All)
    }

    /// Returns `true` if the selector is `None`.
    pub const fn is_none(&self) -> bool {
        matches!(*self, Bins::None)
    }
}

impl From<&[&str]> for Bins {
    fn from(bins: &[&str]) -> Self {
        let bins = bins.iter().copied().map(String::from).collect();
        Bins::Some(bins)
    }
}

impl From<Vec<String>> for Bins {
    fn from(bins: Vec<String>) -> Self {
        Bins::Some(bins)
    }
}

impl From<Vec<&str>> for Bins {
    fn from(bins: Vec<&str>) -> Self {
        Bins::Some(bins.into_iter().map(String::from).collect())
    }
}

impl From<&[String]> for Bins {
    fn from(bins: &[String]) -> Self {
        Bins::Some(bins.to_vec())
    }
}

impl<const COUNT: usize> From<[&str; COUNT]> for Bins {
    fn from(bins: [&str; COUNT]) -> Self {
        let bins = bins.iter().copied().map(String::from).collect();
        Bins::Some(bins)
    }
}

#[cfg(test)]
mod tests {
    use super::{Bins, From};

    #[test]
    fn into_bins() {
        let bin_names = vec!["a".to_string(), "b".to_string(), "c".to_string()];
        let expected = Bins::Some(bin_names);

        assert_eq!(expected, Bins::from(["a", "b", "c"]));
    }
}
