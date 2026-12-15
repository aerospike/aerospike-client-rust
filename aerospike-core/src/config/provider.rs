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

use async_trait::async_trait;

use super::ConfigDocument;
use crate::errors::Result;

/// A source of dynamic configuration.
///
/// The built-in [`YamlFileProvider`](super::YamlFileProvider) reads a local
/// file. To use a different source (an HTTP endpoint or a control-plane
/// service, for example), implement this trait. Register a factory with
/// [`register_provider`](super::register_provider) to select the source by
/// its URL scheme.
///
/// A provider owns its source (path, URL or connection) and keeps the state
/// that it needs to detect a change between loads.
#[async_trait]
pub trait ConfigProvider: Send + Sync + std::fmt::Debug {
    /// Loads the latest configuration.
    ///
    /// Returns `Ok(None)` when the source has not changed since the previous
    /// load, and `Ok(Some(doc))` with a new document otherwise. Return `Err`
    /// for a temporary problem or a parse problem, so that the watcher can
    /// log it and try again at the next interval.
    async fn load(&self) -> Result<Option<ConfigDocument>>;
}
