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
use crate::commands::buffer::Buffer;
use crate::commands::field_type::FieldType;
use crate::commands::{Command, SingleCommand};
use crate::errors::{Error, Result};
use crate::net::Connection;
use crate::operations::Operation;
use crate::policy::{Policy, WritePolicy};
use crate::txn::Txn;
use crate::{Key, ResultCode};

pub struct TxnAddKeysCommand<'a> {
    single_command: SingleCommand<'a>,
    policy: &'a WritePolicy,
    operations: Vec<Operation>,
    txn: Arc<Txn>,
}

impl<'a> TxnAddKeysCommand<'a> {
    pub fn new(
        policy: &'a WritePolicy,
        cluster: Arc<Cluster>,
        key: &'a Key,
        operations: Vec<Operation>,
        txn: Arc<Txn>,
    ) -> Self {
        let partition = crate::cluster::partition::Partition::for_write(key, policy.base_policy.replica);
        TxnAddKeysCommand {
            single_command: SingleCommand::new(cluster, key, partition),
            policy,
            operations,
            txn,
        }
    }

    pub async fn execute(&mut self) -> Result<()> {
        SingleCommand::execute(self.policy, self).await
    }
}

#[async_trait::async_trait]
impl Command for TxnAddKeysCommand<'_> {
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
        conn.buffer
            .set_txn_add_keys(self.policy, self.single_command.key, &self.operations)
    }

    fn get_node(&mut self) -> Result<Arc<Node>> {
        self.single_command.get_node()
    }

    fn hint(&self) -> u8 {
        self.single_command.hint()
    }

    fn can_retry(&mut self) -> bool {
        true
    }

    fn can_recover_connection(&mut self) -> bool {
        true
    }

    /// A write of the monitor record: its failure can be in doubt.
    fn is_write(&self) -> bool {
        true
    }

    /// Sent and not answered, by a failure or by a dropped call: the monitor
    /// record may be there, and the client has no deadline to know it by.
    fn on_in_doubt(&self) {
        self.txn.on_monitor_in_doubt();
    }

    fn prepare_retry(&mut self, is_client_timeout: bool) {
        self.single_command.prepare_retry(is_client_timeout);
    }

    async fn parse_result(&mut self, conn: &mut Connection) -> Result<()> {
        if let Err(err) = conn.read_header().await {
            debug!("Parse result error: {err}");
            return Err(err);
        }

        conn.buffer.reset_offset();
        let result_code = ResultCode::from(conn.buffer.read_u8(Some(13))?);

        if result_code != ResultCode::Ok {
            let detail = SingleCommand::read_error_detail(conn).await?;
            return Err(Error::server_error(result_code, conn.addr.clone(), detail));
        }

        // Parse the deadline from the response fields.
        let receive_size = conn.buffer.body_size()?;

        conn.buffer.reset_offset();
        let field_count = conn.buffer.read_u16(Some(26))? as usize;

        if receive_size > 0 {
            conn.buffer.resize_buffer(receive_size)?;
            conn.read_body(receive_size).await?;
            conn.buffer.reset_offset();

            if let Some(deadline) = deadline_in(&mut conn.buffer, field_count)? {
                self.txn.set_deadline(deadline);
            }
        }

        Ok(())
    }
}

/// The transaction's deadline among the `field_count` fields at the cursor,
/// when the server sent one.
fn deadline_in(buffer: &mut Buffer, field_count: usize) -> Result<Option<i32>> {
    let mut deadline = None;
    for _ in 0..field_count {
        let (field_type, data_size) = buffer.read_field_header()?;
        if field_type == FieldType::MrtDeadline as u8 && data_size == 4 {
            deadline = Some(buffer.read_u32_little_endian(None)? as i32);
        } else {
            buffer.skip(data_size)?;
        }
    }
    Ok(deadline)
}

#[cfg(test)]
mod tests {
    use super::deadline_in;
    use crate::commands::buffer::Buffer;
    use crate::commands::field_type::FieldType;
    use crate::ErrorKind;

    fn reply(bytes: &[u8]) -> Buffer {
        let mut buffer = Buffer::new(0);
        buffer.data_buffer = bytes.to_vec();
        buffer.data_offset = 0;
        buffer
    }

    /// One field as it is on the wire, with the length given, right or wrong.
    fn field(len: u32, field_type: u8, data: &[u8]) -> Vec<u8> {
        let mut bytes = len.to_be_bytes().to_vec();
        bytes.push(field_type);
        bytes.extend_from_slice(data);
        bytes
    }

    #[test]
    fn the_deadline_is_read_among_the_fields() {
        let deadline = FieldType::MrtDeadline as u8;
        let mut bytes = field(3, 200, &[1, 2]);
        bytes.extend(field(5, deadline, &77i32.to_le_bytes()));
        assert_eq!(deadline_in(&mut reply(&bytes), 2).unwrap(), Some(77));
        assert_eq!(deadline_in(&mut reply(&field(3, 200, &[1, 2])), 1).unwrap(), None);
        // A deadline that is not four bytes is not a deadline.
        assert_eq!(deadline_in(&mut reply(&field(3, deadline, &[1, 2])), 1).unwrap(), None);
    }

    #[test]
    fn any_fields_give_a_deadline_or_an_error() {
        let mut bytes = field(3, 200, &[1, 2]);
        bytes.extend(field(5, FieldType::MrtDeadline as u8, &77i32.to_le_bytes()));
        for damaged in crate::mangle::mangled(&bytes) {
            for field_count in [2, 3] {
                let mut buffer = reply(&damaged);
                if deadline_in(&mut buffer, field_count).is_ok() {
                    assert!(buffer.data_offset <= damaged.len(), "{damaged:?}");
                }
            }
        }
    }

    #[test]
    fn a_field_that_is_not_all_there_is_an_error() {
        let deadline = FieldType::MrtDeadline as u8;
        for bytes in [
            // A field of no length: the length counts the type byte.
            field(0, deadline, &77i32.to_le_bytes()),
            // A field longer than the reply.
            field(9, 200, &[1, 2]),
            field(u32::MAX, 200, &[1, 2]),
            // A reply that ends in a field's header.
            vec![0, 0, 0],
        ] {
            let err = deadline_in(&mut reply(&bytes), 1).expect_err("a field cut short");
            assert!(matches!(err.kind(), ErrorKind::BadResponse), "{err}");
        }
        // More fields declared than the reply holds.
        let err = deadline_in(&mut reply(&field(3, 200, &[1, 2])), 2).expect_err("a missing field");
        assert!(matches!(err.kind(), ErrorKind::BadResponse), "{err}");
    }
}
