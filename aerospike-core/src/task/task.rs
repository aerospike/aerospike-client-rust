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

use crate::errors::{Error, Result};
use aerospike_rt::sleep;
use aerospike_rt::time::{Duration, Instant};

/// Status of a long-running task.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Status {
    /// The server does not know the task.
    NotFound,
    /// The task runs.
    InProgress,
    /// The task is complete on every node.
    Complete,
}

static POLL_INTERVAL: Duration = Duration::from_secs(1);

/// `Task` is sealed: the client creates every task, and the caller only
/// waits for it.
pub mod sealed {
    pub trait Sealed {}
}

/// A long-running server task that the caller can poll or wait for.
#[async_trait::async_trait]
pub trait Task: sealed::Sealed {
    /// Asks every node for the status of the task.
    ///
    /// # Errors
    ///
    /// Fails when the client has no node, or when a node does not answer.
    async fn query_status(&self) -> Result<Status>;

    /// Waits until the task is complete. It polls
    /// [`query_status`](Self::query_status) once a second, and sleeps before
    /// the first poll. `None` for `timeout` waits without limit.
    ///
    /// # Errors
    ///
    /// Fails with the error of a poll, with `BadResponse` when the status
    /// is [`Status::NotFound`], and with a timeout error when `timeout`
    /// passes first.
    async fn wait_till_complete(&self, timeout: Option<Duration>) -> Result<Status> {
        let now = Instant::now();
        let timeout_elapsed = |deadline| now.elapsed() + POLL_INTERVAL > deadline;

        loop {
            // Sleep first to give task a chance to complete and help avoid case where task hasn't
            // started yet.
            sleep(POLL_INTERVAL).await;

            match self.query_status().await {
                Ok(Status::NotFound) => {
                    return Err(Error::bad_response("task status not found".to_string()))
                }
                Ok(Status::InProgress) => {} // do nothing and wait
                error_or_complete => return error_or_complete,
            }

            if timeout.is_some_and(timeout_elapsed) {
                return Err(Error::timeout("Task timeout reached".to_string()));
            }
        }
    }
}
