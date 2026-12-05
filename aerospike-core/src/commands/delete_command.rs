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

use std::sync::Arc;

use crate::cluster::{Cluster, Node};
use crate::commands::{Command, SingleCommand};
use crate::errors::{Error, Result};
use crate::net::Connection;
use crate::policy::{Policy, WritePolicy};
use crate::{Key, ResultCode};

pub struct DeleteCommand<'a> {
    single_command: SingleCommand<'a>,
    policy: &'a WritePolicy,
    pub existed: bool,
    /// Generation of the deleted record, from the response header (0 when
    /// the record did not exist).
    pub generation: u32,
    /// Expiration of the deleted record, from the response header.
    pub expiration: u32,
}

impl<'a> DeleteCommand<'a> {
    pub fn new(policy: &'a WritePolicy, cluster: Arc<Cluster>, key: &'a Key) -> Self {
        let partition = crate::cluster::partition::Partition::for_write(key, policy.base_policy.replica);
        DeleteCommand {
            single_command: SingleCommand::new(cluster, key, partition),
            policy,
            existed: false,
            generation: 0,
            expiration: 0,
        }
    }

    pub async fn execute(&mut self) -> Result<()> {
        SingleCommand::execute(self.policy, self).await
    }
}

#[async_trait::async_trait]
impl Command for DeleteCommand<'_> {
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
        conn.buffer.set_delete(self.policy, self.single_command.key)
    }

    fn get_node(&mut self) -> Result<Arc<Node>> {
        self.single_command.get_node()
    }

    fn hint(&self) -> u8 {
        self.single_command.hint()
    }

    fn command_type(&self) -> crate::metrics::CommandType {
        crate::metrics::CommandType::Delete
    }

    fn namespace(&self) -> Option<&str> {
        Some(&self.single_command.key.namespace)
    }

    fn can_recover_connection(&mut self) -> bool {
        true
    }

    fn can_retry(&mut self) -> bool {
        true
    }

    fn is_write(&self) -> bool {
        true
    }

    fn on_in_doubt(&self) {
        if let Some(txn) = &self.policy.base_policy.txn {
            txn.on_write_in_doubt(self.single_command.key);
        }
    }

    fn prepare_retry(&mut self, is_client_timeout: bool) {
        self.single_command.prepare_retry(is_client_timeout);
    }

    async fn parse_result(&mut self, conn: &mut Connection) -> Result<()> {
        // Read header.
        if let Err(err) = conn.read_header().await {
            debug!("Parse result error: {err}");
            return Err(err);
        }

        conn.buffer.reset_offset();
        let result_code = ResultCode::from(conn.buffer.read_u8(Some(13))?);
        // Same header slots the read path uses; the batch single-key fast
        // path reports them on the row's `Record`, as Java's
        // `BatchSingle.Delete` does.
        self.generation = conn.buffer.read_u32(Some(14))?;
        self.expiration = conn.buffer.read_u32(Some(18))?;
        let field_count = conn.buffer.read_u16(Some(26))? as usize;
        let receive_size = conn.buffer.body_size()?;

        if receive_size > 0 {
            conn.buffer.resize_buffer(receive_size)?;
            conn.read_body(receive_size).await?;
            conn.buffer.reset_offset();
        }

        let parsed = if field_count > 0 {
            conn.buffer.parse_response_fields(field_count)
        } else {
            crate::commands::buffer::ParsedFields::default()
        };
        let version = parsed.version;

        // Before the result code is looked at: a refused delete can come with
        // the record's version, which the commit has to verify.
        if let Some(txn) = &self.policy.base_policy.txn {
            txn.on_write(self.single_command.key, version, result_code);
        }

        if result_code != ResultCode::Ok && result_code != ResultCode::KeyNotFoundError {
            return Err(Error::server_error(
                result_code,
                conn.addr.clone(),
                parsed.error_detail,
            ));
        }

        self.existed = result_code == ResultCode::Ok;

        Ok(())
    }
}
