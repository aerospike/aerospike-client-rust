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

use crate::cluster::Cluster;
use crate::errors::{Error, Result};
use crate::task::{Status, Task};
use crate::AdminPolicy;
use std::sync::Arc;

/// Task that reports whether every node has removed a UDF package.
#[derive(Debug, Clone)]
pub struct UdfRemoveTask {
    cluster: Arc<Cluster>,
    package_name: String,
}

impl UdfRemoveTask {
    /// Initializes `UdfRemoveTask` from client, creation should only be expose to Client
    pub(crate) const fn new(cluster: Arc<Cluster>, package_name: String) -> Self {
        UdfRemoveTask {
            cluster,
            package_name,
        }
    }

    fn build_command() -> String {
        String::from("udf-list")
    }

    fn parse_response(response: &str, package_name: &str) -> Status {
        let find = format!("filename={package_name}");
        if response.contains(&find) {
            Status::InProgress
        } else {
            Status::Complete
        }
    }
}

impl super::task::sealed::Sealed for UdfRemoveTask {}

#[async_trait::async_trait]
impl Task for UdfRemoveTask {
    /// Asks every node whether it has removed the UDF package.
    async fn query_status(&self) -> Result<Status> {
        let nodes = self.cluster.nodes();

        if nodes.is_empty() {
            return Err(Error::connection("No connected node".to_string()));
        }

        let admin_policy = AdminPolicy { timeout: 3_000 };
        for node in &nodes {
            let command = &UdfRemoveTask::build_command();
            let response = node.info(&admin_policy, &[&command[..]]).await?;

            if !response.contains_key(command) {
                return Ok(Status::NotFound);
            }

            match UdfRemoveTask::parse_response(&response[command], &self.package_name) {
                Status::Complete => {}
                status => return Ok(status),
            }
        }
        Ok(Status::Complete)
    }
}
