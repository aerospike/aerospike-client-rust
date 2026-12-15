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

use crate::cluster::{Cluster, Node};
use crate::errors::{Error, Result};
use crate::task::{Status, Task};
use crate::AdminPolicy;
use std::sync::Arc;

/// Task that reports whether the server has dropped an index.
#[derive(Debug, Clone)]
pub struct DropIndexTask {
    cluster: Arc<Cluster>,
    namespace: String,
    index_name: String,
}

static SUCCESS_PATTERN: &str = "false";

impl DropIndexTask {
    /// Initializes `DropIndexTask` from client, creation should only be expose to Client
    pub(crate) const fn new(cluster: Arc<Cluster>, namespace: String, index_name: String) -> Self {
        DropIndexTask {
            cluster,
            namespace,
            index_name,
        }
    }

    fn build_command(node: &Arc<Node>, namespace: &str, index_name: &str) -> String {
        let node_version = node.version();

        if node_version.takes_info_commands_of_8_1() {
            format!("sindex-exists:namespace={namespace};indexname={index_name}")
        } else {
            format!("sindex-exists:ns={namespace};indexname={index_name}")
        }
    }

    fn parse_response(response: &str) -> Status {
        if response.to_lowercase() == SUCCESS_PATTERN {
            Status::Complete
        } else {
            Status::InProgress
        }
    }
}

impl super::task::sealed::Sealed for DropIndexTask {}

#[async_trait::async_trait]
impl Task for DropIndexTask {
    /// Asks every node whether it has dropped the index.
    async fn query_status(&self) -> Result<Status> {
        let nodes = self.cluster.nodes();

        if nodes.is_empty() {
            return Err(Error::connection("No connected node".to_string()));
        }

        let admin_policy = AdminPolicy { timeout: 3_000 };
        for node in &nodes {
            let command = &DropIndexTask::build_command(node, &self.namespace, &self.index_name);
            let response = node.info(&admin_policy, &[&command[..]]).await?;

            if !response.contains_key(command) {
                return Ok(Status::NotFound);
            }

            match DropIndexTask::parse_response(&response[command]) {
                Status::Complete => {}
                status => return Ok(status),
            }
        }
        Ok(Status::Complete)
    }
}

#[cfg(test)]
mod tests {
    use super::DropIndexTask;
    use crate::cluster::node::test_node_with_version;
    use crate::Version;
    use std::sync::Arc;

    /// A node from 8.1 on is asked with `namespace=`, an older one with `ns=`.
    #[test]
    fn the_exists_command_has_the_form_the_node_knows() {
        let command = |version| DropIndexTask::build_command(&Arc::new(test_node_with_version(version)), "ns", "idx");
        assert_eq!(command(Version::new(8, 0, u64::MAX, u64::MAX)), "sindex-exists:ns=ns;indexname=idx");
        assert_eq!(command(Version::new(8, 1, 0, 0)), "sindex-exists:namespace=ns;indexname=idx");
    }
}
