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

//! A fake node on the loopback, shared by the `*_steps` tests that need no
//! Aerospike server.
//!
//! A [`Fake`] answers the tend from a table, takes the logins of a client,
//! and answers each command the way the test scripted: with a result code,
//! by closing the connection, or not at all. It keeps what it received, for
//! the test to check.

use std::collections::{HashMap, VecDeque};
use std::net::SocketAddr;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use base64::{engine::general_purpose::STANDARD as BASE64, Engine as _};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;

use aerospike::{
    as_bin, as_key, BatchOperation, BatchPolicy, BatchReadPolicy, Bins, Client, ClientPolicy,
    ClientResultCode, Error, Host, Key, WritePolicy,
};

const PARTITIONS: usize = 4096;
/// Server result codes a command is tried again after.
pub(super) const DEVICE_OVERLOAD: u8 = 18;
/// What a timing may be off by on a loaded machine.
pub(super) const SLACK: Duration = Duration::from_millis(250);

/// What a fake does with a command.
#[derive(Clone, Copy, Debug)]
pub(super) enum Act {
    /// Answers a single-record command with this result code.
    Code(u8),
    /// Answers a batch: every row is not found.
    Rows(usize),
    /// Answers a batch of any number of rows: every row is found. Any other
    /// command is answered with success.
    Found,
    /// Closes the connection without an answer.
    Close,
    /// Keeps the connection and never answers.
    Stall,
    /// Answers with this result code after this many milliseconds.
    Late(u64, u8),
    /// Answers a batch with a row the batch does not have.
    Stray,
    /// Answers a batch: every row has this result code.
    Refused(usize, u8),
    /// Answers a transaction's first write with success and a deadline.
    Deadline,
    /// Answers with this result code and this record version, as a server
    /// answers a command of a transaction.
    Versioned(u8, u8),
}

/// A row of a fake's answer to a query or a scan.
#[derive(Clone, Copy, Debug)]
pub(super) enum Row {
    /// A record of this partition. The number tells the records of a
    /// partition apart and gives their order.
    Record(u16, u8),
    /// A record of a Top-K answer: of this partition and number, with this
    /// integer in its bin `score` and this last-update time.
    Ranked(u16, u8, i64, u64),
    /// The partition is done, with this result code: 0, or 11 when the node
    /// cannot serve it.
    Done(u16, u8),
    /// The last message of the answer, with this result code.
    End(u8),
    /// The connection is closed here.
    Cut,
}

/// A row of a fake's answer to a batch.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Reply {
    /// The row at this place in the request is found: a record with no bin.
    Found(u32),
    /// The row at this place in the request has this result code.
    Code(u32, u8),
    /// The last message of the answer, with this result code.
    End(u8),
    /// The connection is closed here.
    Cut,
    /// The node sends nothing more and keeps the connection.
    Stall,
}

/// A piece of an answer that a fake sends as it is, whatever the command.
#[derive(Clone, Debug)]
pub(super) enum Piece {
    /// These bytes.
    Bytes(Vec<u8>),
    /// Nothing for this many milliseconds.
    Wait(u64),
}

/// How a fake answers one query or scan.
#[derive(Clone, Debug)]
pub(super) enum Stream {
    /// These rows.
    Rows(Vec<Row>),
    /// The records the fake holds of the partitions asked for, each
    /// partition from where the request resumes it, up to the number of
    /// records the request allows. `cut`: the connection is closed after
    /// this many records. `unavailable`: these partitions are answered as
    /// not served by this node.
    Held { cut: Option<usize>, unavailable: Vec<u16> },
}

/// The digest of record `n` of a partition.
pub(super) fn digest_of(partition: u16, n: u8) -> [u8; 20] {
    let mut digest = [0u8; 20];
    digest[..2].copy_from_slice(&partition.to_le_bytes());
    digest[2] = n;
    digest
}

/// What a query or a scan asked a node for.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct Asked {
    /// The partitions asked for from their start.
    pub(super) full: Vec<u16>,
    /// The partitions asked for after a record: the partition and the number
    /// of that record.
    pub(super) after: Vec<(u16, u8)>,
    /// The most records the node may send; 0 is no limit.
    pub(super) max: u64,
}

fn asked_of(payload: &[u8]) -> Asked {
    let mut asked = Asked { full: Vec::new(), after: Vec::new(), max: 0 };
    let fields = u16::from_be_bytes([payload[18], payload[19]]);
    let mut at = 22;
    for _ in 0..fields {
        let len = u32::from_be_bytes(payload[at..at + 4].try_into().unwrap()) as usize;
        let (kind, data) = (payload[at + 4], &payload[at + 5..at + 4 + len]);
        match kind {
            11 => asked.full = data.chunks(2).map(|id| u16::from_le_bytes([id[0], id[1]])).collect(),
            12 => {
                asked.after = data
                    .chunks(20)
                    .map(|digest| (u16::from_le_bytes([digest[0], digest[1]]) & 4095, digest[2]))
                    .collect();
            }
            13 => asked.max = u64::from_be_bytes(data.try_into().unwrap()),
            _ => {}
        }
        at += 4 + len;
    }
    asked
}

/// A record row: a header and the three fields of a key.
fn record_row(partition: u16, n: u8) -> Vec<u8> {
    let mut row = header(0, 0, 0);
    row[19] = 3;
    row.extend_from_slice(&[0, 0, 0, 21, 4]);
    row.extend_from_slice(&digest_of(partition, n));
    row.extend_from_slice(&[0, 0, 0, 5, 0]);
    row.extend_from_slice(b"test");
    row.extend_from_slice(&[0, 0, 0, 2, 1, b's']);
    row
}

/// A record row of a Top-K answer: the key, the last-update time as a fourth
/// field, and the bin `score`.
fn ranked_row(partition: u16, n: u8, score: i64, last_update_time: u64) -> Vec<u8> {
    let mut row = record_row(partition, n);
    (row[19], row[21]) = (4, 1);
    row.extend_from_slice(&[0, 0, 0, 9, 14]);
    row.extend_from_slice(&last_update_time.to_be_bytes());
    // The size of what follows it, the operation, the type (an integer), a
    // version, the length of the name.
    row.extend_from_slice(&[0, 0, 0, 17, 1, 1, 0, 5]);
    row.extend_from_slice(b"score");
    row.extend_from_slice(&score.to_be_bytes());
    row
}

/// The order keys (field 46, as sent) and the limit (field 47) a query
/// carries.
fn top_k_of(payload: &[u8]) -> (Option<Vec<u8>>, Option<u32>) {
    let (mut order, mut limit) = (None, None);
    let fields = u16::from_be_bytes([payload[18], payload[19]]);
    let mut at = 22;
    for _ in 0..fields {
        let len = u32::from_be_bytes(payload[at..at + 4].try_into().unwrap()) as usize;
        let (kind, data) = (payload[at + 4], &payload[at + 5..at + 4 + len]);
        match kind {
            46 => order = Some(data.to_vec()),
            47 => limit = Some(u32::from_be_bytes(data.try_into().unwrap())),
            _ => {}
        }
        at += 4 + len;
    }
    (order, limit)
}

/// A partition-done row: the partition travels as the generation.
fn done_row(partition: u16, code: u8) -> Vec<u8> {
    let mut row = header(code, 4, 0);
    row[6..10].copy_from_slice(&u32::from(partition).to_be_bytes());
    row
}

/// The rows of an answer from what a fake holds.
fn held_rows(held: &HashMap<u16, u8>, asked: &Asked, cut: Option<usize>, unavailable: &[u16]) -> Vec<Row> {
    let mut rows = Vec::new();
    let mut sent = 0usize;
    let parts = asked.full.iter().map(|id| (*id, 0u8)).chain(asked.after.iter().copied());
    'parts: for (id, after) in parts {
        if unavailable.contains(&id) {
            rows.push(Row::Done(id, 11));
            continue;
        }
        for n in after + 1..=held.get(&id).copied().unwrap_or(0) {
            if cut == Some(sent) {
                rows.push(Row::Cut);
                return rows;
            }
            if asked.max > 0 && sent as u64 == asked.max {
                break 'parts;
            }
            rows.push(Row::Record(id, n));
            sent += 1;
        }
        rows.push(Row::Done(id, 0));
    }
    if cut.is_some_and(|cut| cut >= sent) {
        rows.push(Row::Cut);
        return rows;
    }
    rows.push(Row::End(0));
    rows
}

/// The number of rows a batch carries: the head of its field of rows.
fn batch_rows_of(payload: &[u8]) -> usize {
    let fields = u16::from_be_bytes([payload[18], payload[19]]);
    let mut at = 22;
    for _ in 0..fields {
        let len = u32::from_be_bytes(payload[at..at + 4].try_into().unwrap()) as usize;
        if payload[at + 4] == 41 {
            return u32::from_be_bytes(payload[at + 5..at + 9].try_into().unwrap()) as usize;
        }
        at += 4 + len;
    }
    panic!("a batch has a field of rows");
}

/// A command as a fake received it.
#[derive(Clone, Copy, Debug)]
pub(super) struct Seen {
    pub(super) at: Instant,
    /// The timeout in the command's header, in milliseconds.
    pub(super) timeout: u32,
    /// What the command is, read from its header.
    pub(super) kind: &'static str,
}

/// What a command is, from its header: the steps of a transaction are told
/// apart by their flags and by the set of the monitor record.
fn kind_of(payload: &[u8]) -> &'static str {
    let (info1, info2, info4) = (payload[1], payload[2], payload[4]);
    let holds = |text: &[u8]| payload.windows(text.len()).any(|w| w == text);
    if payload[3] & 4 != 0 && info1 & 1 != 0 {
        "query"
    } else if info1 & 8 != 0 {
        "batch"
    } else if info4 & 1 != 0 {
        "verify"
    } else if info4 & 2 != 0 {
        "roll-forward"
    } else if info4 & 4 != 0 {
        "roll-back"
    } else if holds(b"<ERO~MRT") {
        if info2 & 2 != 0 {
            "close"
        } else if holds(b"fwd") {
            "mark"
        } else {
            "add-keys"
        }
    } else if info2 & 1 != 0 {
        "write"
    } else {
        "read"
    }
}

/// The admin command of a client that logs in with its password, and the one
/// of a client that gives the session token an earlier login got it.
pub(super) const LOGIN: u8 = 20;
pub(super) const AUTHENTICATE: u8 = 0;

/// An admin command as a fake received it: its id, and the id and the value
/// of each field.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct Admin {
    pub(super) command: u8,
    pub(super) fields: Vec<(u8, String)>,
}

impl Admin {
    /// Reads the message after its 8 bytes of protocol header, as the server
    /// does: as many fields as it counts, which end where it ends.
    fn read(payload: &[u8]) -> Admin {
        let mut rest = &payload[16..];
        let mut fields = Vec::new();
        for _ in 0..payload[3] {
            let size = u32::from_be_bytes(rest[..4].try_into().unwrap()) as usize;
            fields.push((
                rest[4],
                String::from_utf8_lossy(&rest[5..4 + size]).into_owned(),
            ));
            rest = &rest[4 + size..];
        }
        assert!(rest.is_empty(), "the fields end where the message ends");
        Admin {
            command: payload[2],
            fields,
        }
    }

    /// The answer of a server that takes the command, a login with a session
    /// token in it, or that refuses it with `code`.
    fn answer(&self, code: u8) -> Vec<u8> {
        let mut body = vec![0u8; 16];
        body[1] = code;
        if code == 0 && self.command == LOGIN {
            body[3] = 2;
            body.extend_from_slice(&[0, 0, 0, 6, 5]);
            body.extend_from_slice(b"token");
            body.extend_from_slice(&[0, 0, 0, 5, 6]);
            body.extend_from_slice(&3600u32.to_be_bytes());
        }
        let mut out = vec![2, 2];
        out.extend_from_slice(&(body.len() as u64).to_be_bytes()[2..8]);
        out.extend_from_slice(&body);
        out
    }
}

#[derive(Default)]
struct Script {
    /// The answers to the next commands, in order.
    next: VecDeque<Act>,
    /// The answer once `next` is empty.
    then: Option<Act>,
    /// The answers to the next queries and scans, in order. One with no
    /// answer scripted gets what the fake holds.
    streams: VecDeque<Stream>,
    /// The records the fake holds: how many, by partition.
    held: HashMap<u16, u8>,
    /// What the queries and scans asked for, in order.
    queries: Vec<Asked>,
    /// The order keys and the limit each of them carried.
    top_ks: Vec<(Option<Vec<u8>>, Option<u32>)>,
    /// The answers to the next batches, in order. One with no answer
    /// scripted is answered as a command is.
    batches: VecDeque<Vec<Reply>>,
    /// The number of rows of each batch received, in order.
    batch_rows: Vec<usize>,
    /// The answers to the next commands of any kind, piece by piece. They
    /// come before every other answer.
    pieces: VecDeque<Vec<Piece>>,
    /// The same for the next info commands.
    info_pieces: VecDeque<Vec<Piece>>,
    /// Whether the scripted answers to batches are sent compressed.
    compressed: bool,
    /// The requests that came compressed.
    came_compressed: usize,
    /// The admin commands received, in order.
    admins: Vec<Admin>,
    /// The result codes the next session tokens are refused with, in order.
    refused_sessions: VecDeque<u8>,
}

/// Sends an answer piece by piece. `false` when the client is gone.
async fn send_pieces(sock: &mut tokio::net::TcpStream, pieces: Vec<Piece>) -> bool {
    for piece in pieces {
        match piece {
            Piece::Bytes(bytes) => {
                if sock.write_all(&bytes).await.is_err() {
                    return false;
                }
            }
            Piece::Wait(millis) => tokio::time::sleep(Duration::from_millis(millis)).await,
        }
    }
    true
}

/// A server on the loopback that answers the tend from a table and every
/// command from a script.
pub(super) struct Fake {
    name: String,
    addr: SocketAddr,
    table: Arc<Mutex<HashMap<String, String>>>,
    script: Arc<Mutex<Script>>,
    seen: Arc<Mutex<Vec<Seen>>>,
    /// The info commands received, in order.
    asked: Arc<Mutex<Vec<String>>>,
    /// The connections accepted so far.
    accepted: Arc<AtomicUsize>,
    accepting: tokio::task::JoinHandle<()>,
}

impl Drop for Fake {
    fn drop(&mut self) {
        self.accepting.abort();
    }
}

fn bitmap(owned: impl IntoIterator<Item = usize>) -> String {
    let mut bitmap = vec![0u8; PARTITIONS / 8];
    for id in owned {
        bitmap[id >> 3] |= 0x80 >> (id & 7);
    }
    BASE64.encode(&bitmap)
}

/// A reply of single-record form: a header with a result code and nothing else.
pub(super) fn header(result_code: u8, info3: u8, batch_index: u32) -> Vec<u8> {
    let mut out = vec![0u8; 22];
    out[0] = 22;
    out[3] = info3;
    out[5] = result_code;
    out[14..18].copy_from_slice(&batch_index.to_be_bytes());
    out
}

pub(super) fn framed(body: &[u8]) -> Vec<u8> {
    let mut out = vec![2, 3];
    out.extend_from_slice(&(body.len() as u64).to_be_bytes()[2..8]);
    out.extend_from_slice(body);
    out
}

/// A message as a server compresses it: the head of a compressed message,
/// the size of the message it holds, and that message deflated.
fn compressed(message: &[u8]) -> Vec<u8> {
    use std::io::Write;
    let mut encoder = flate2::write::ZlibEncoder::new(Vec::new(), flate2::Compression::fast());
    encoder.write_all(message).unwrap();
    let deflated = encoder.finish().unwrap();
    let mut out = vec![2, 4];
    out.extend_from_slice(&((deflated.len() + 8) as u64).to_be_bytes()[2..8]);
    out.extend_from_slice(&(message.len() as u64).to_be_bytes());
    out.extend_from_slice(&deflated);
    out
}

/// The message a compressed request holds: its head and what follows it.
fn inflated(payload: &[u8]) -> ([u8; 8], Vec<u8>) {
    use std::io::Read;
    let size = u64::from_be_bytes(payload[..8].try_into().unwrap()) as usize;
    let mut message = Vec::new();
    flate2::read::ZlibDecoder::new(&payload[8..]).read_to_end(&mut message).expect("a request inflates");
    assert_eq!(message.len(), size, "a compressed request says its size");
    let mut len8 = [0u8; 8];
    len8[2..8].copy_from_slice(&message[2..8]);
    assert_eq!(u64::from_be_bytes(len8) as usize, size - 8, "the head of a compressed request says its size");
    (message[..8].try_into().unwrap(), message[8..].to_vec())
}

impl Fake {
    /// A node that lists no peer, owns every partition of `test` as its
    /// master, and answers every command with `then`.
    pub(super) async fn start(name: &str, then: Act) -> Fake {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let mut table = HashMap::new();
        for (command, value) in [
            ("node", name.to_string()),
            ("build", "8.1.0.0".to_string()),
            ("cluster-name", "null".to_string()),
            ("partition-generation", "1".to_string()),
            ("peers-generation", "5".to_string()),
            ("rebalance-generation", "0".to_string()),
            ("peers-clear-std", "5,3000,[]".to_string()),
            ("service-clear-std", format!("127.0.0.1:{}", addr.port())),
            ("replicas", format!("test:0,1,{}", bitmap(0..PARTITIONS))),
        ] {
            table.insert(command.to_string(), value);
        }
        let table = Arc::new(Mutex::new(table));
        let script = Arc::new(Mutex::new(Script { then: Some(then), ..Script::default() }));
        let seen = Arc::new(Mutex::new(Vec::new()));
        let asked = Arc::new(Mutex::new(Vec::new()));
        let accepted = Arc::new(AtomicUsize::new(0));
        let (tables, scripts, seens, accepts) = (table.clone(), script.clone(), seen.clone(), accepted.clone());
        let askeds = asked.clone();
        let accepting = tokio::spawn(async move {
            loop {
                let Ok((mut sock, _)) = listener.accept().await else {
                    break;
                };
                accepts.fetch_add(1, Ordering::SeqCst);
                let (table, script, seen) = (tables.clone(), scripts.clone(), seens.clone());
                let asked = askeds.clone();
                tokio::spawn(async move {
                    loop {
                        let mut proto = [0u8; 8];
                        if sock.read_exact(&mut proto).await.is_err() {
                            return;
                        }
                        let mut len8 = [0u8; 8];
                        len8[2..8].copy_from_slice(&proto[2..8]);
                        let mut payload = vec![0u8; u64::from_be_bytes(len8) as usize];
                        if sock.read_exact(&mut payload).await.is_err() {
                            return;
                        }
                        // A compressed request is read as the one it holds.
                        if proto[1] == 4 {
                            (proto, payload) = inflated(&payload);
                            script.lock().unwrap().came_compressed += 1;
                        }
                        if proto[1] == 2 {
                            let answer = {
                                let mut script = script.lock().unwrap();
                                let admin = Admin::read(&payload);
                                let refused = (admin.command == AUTHENTICATE)
                                    .then(|| script.refused_sessions.pop_front())
                                    .flatten();
                                let answer = admin.answer(refused.unwrap_or(0));
                                script.admins.push(admin);
                                answer
                            };
                            if sock.write_all(&answer).await.is_err() {
                                return;
                            }
                            continue;
                        }
                        let info_pieces = if proto[1] == 1 {
                            script.lock().unwrap().info_pieces.pop_front()
                        } else {
                            None
                        };
                        if let Some(pieces) = info_pieces {
                            if !send_pieces(&mut sock, pieces).await {
                                return;
                            }
                            continue;
                        }
                        let out = if proto[1] == 1 {
                            let text = String::from_utf8_lossy(&payload).into_owned();
                            let mut body = String::new();
                            for command in text.lines().filter(|l| !l.is_empty()) {
                                asked.lock().unwrap().push(command.to_string());
                                let table = table.lock().unwrap();
                                // A command with arguments is answered from `*`, when set.
                                let any = table.get("*").filter(|_| command.contains(':'));
                                if let Some(value) = table.get(command).or(any) {
                                    body.push_str(command);
                                    body.push('\t');
                                    body.push_str(value);
                                    body.push('\n');
                                }
                            }
                            let mut out = vec![2, 1];
                            out.extend_from_slice(&(body.len() as u64).to_be_bytes()[2..8]);
                            out.extend_from_slice(body.as_bytes());
                            out
                        } else {
                            let timeout = u32::from_be_bytes(payload[14..18].try_into().unwrap());
                            seen.lock().unwrap().push(Seen { at: Instant::now(), timeout, kind: kind_of(&payload) });
                            let pieces = script.lock().unwrap().pieces.pop_front();
                            if let Some(pieces) = pieces {
                                if !send_pieces(&mut sock, pieces).await {
                                    return;
                                }
                                continue;
                            }
                            if kind_of(&payload) == "query" {
                                let rows = {
                                    let mut script = script.lock().unwrap();
                                    let asked = asked_of(&payload);
                                    script.queries.push(asked.clone());
                                    script.top_ks.push(top_k_of(&payload));
                                    match script.streams.pop_front() {
                                        Some(Stream::Rows(rows)) => rows,
                                        Some(Stream::Held { cut, unavailable }) => {
                                            held_rows(&script.held, &asked, cut, &unavailable)
                                        }
                                        None => held_rows(&script.held, &asked, None, &[]),
                                    }
                                };
                                let mut body = Vec::new();
                                let mut cut = false;
                                for row in rows {
                                    match row {
                                        Row::Record(partition, n) => body.extend_from_slice(&record_row(partition, n)),
                                        Row::Ranked(partition, n, score, lut) => {
                                            body.extend_from_slice(&ranked_row(partition, n, score, lut));
                                        }
                                        Row::Done(partition, code) => body.extend_from_slice(&done_row(partition, code)),
                                        Row::End(code) => body.extend_from_slice(&header(code, 1, 0)),
                                        Row::Cut => {
                                            cut = true;
                                            break;
                                        }
                                    }
                                }
                                if !body.is_empty() && sock.write_all(&framed(&body)).await.is_err() || cut {
                                    return;
                                }
                                continue;
                            }
                            if kind_of(&payload) == "batch" {
                                let (rows, compress) = {
                                    let mut script = script.lock().unwrap();
                                    script.batch_rows.push(batch_rows_of(&payload));
                                    (script.batches.pop_front(), script.compressed)
                                };
                                if let Some(rows) = rows {
                                    let mut body = Vec::new();
                                    let mut end = None;
                                    for row in rows {
                                        match row {
                                            Reply::Found(index) => body.extend_from_slice(&header(0, 0, index)),
                                            Reply::Code(index, code) => body.extend_from_slice(&header(code, 0, index)),
                                            Reply::End(code) => body.extend_from_slice(&header(code, 1, 0)),
                                            Reply::Cut | Reply::Stall => {
                                                end = Some(row);
                                                break;
                                            }
                                        }
                                    }
                                    let message = if compress { compressed(&framed(&body)) } else { framed(&body) };
                                    if !body.is_empty() && sock.write_all(&message).await.is_err() {
                                        return;
                                    }
                                    match end {
                                        Some(Reply::Stall) => {
                                            // Until the client gives the connection up.
                                            let _ = sock.read(&mut [0u8; 1]).await;
                                            return;
                                        }
                                        Some(_) => return,
                                        None => continue,
                                    }
                                }
                            }
                            let act = {
                                let mut script = script.lock().unwrap();
                                script.next.pop_front().or(script.then).expect("an answer is scripted")
                            };
                            match act {
                                Act::Found if kind_of(&payload) != "batch" => framed(&header(0, 0, 0)),
                                Act::Found => {
                                    let mut body = Vec::new();
                                    for row in 0..batch_rows_of(&payload) {
                                        body.extend_from_slice(&header(0, 0, row as u32));
                                    }
                                    body.extend_from_slice(&header(0, 1, 0));
                                    framed(&body)
                                }
                                Act::Code(code) => framed(&header(code, 0, 0)),
                                Act::Rows(rows) => {
                                    let mut body = Vec::new();
                                    for row in 0..rows {
                                        body.extend_from_slice(&header(2, 0, row as u32));
                                    }
                                    body.extend_from_slice(&header(0, 1, 0));
                                    framed(&body)
                                }
                                Act::Stray => {
                                    let mut body = header(2, 0, 9);
                                    body.extend_from_slice(&header(0, 1, 0));
                                    framed(&body)
                                }
                                Act::Refused(rows, code) => {
                                    let mut body = Vec::new();
                                    for row in 0..rows {
                                        body.extend_from_slice(&header(code, 0, row as u32));
                                    }
                                    body.extend_from_slice(&header(0, 1, 0));
                                    framed(&body)
                                }
                                Act::Close => return,
                                Act::Deadline => {
                                    let mut body = header(0, 0, 0);
                                    body[19] = 1;
                                    body.extend_from_slice(&[0, 0, 0, 5, 6]);
                                    body.extend_from_slice(&60i32.to_le_bytes());
                                    framed(&body)
                                }
                                Act::Versioned(code, version) => {
                                    let mut body = header(code, 0, 0);
                                    body[19] = 1;
                                    body.extend_from_slice(&[0, 0, 0, 8, 3, version, 0, 0, 0, 0, 0, 0]);
                                    framed(&body)
                                }
                                Act::Late(millis, code) => {
                                    tokio::time::sleep(Duration::from_millis(millis)).await;
                                    framed(&header(code, 0, 0))
                                }
                                Act::Stall => {
                                    // Until the client gives the connection up.
                                    let _ = sock.read(&mut [0u8; 1]).await;
                                    return;
                                }
                            }
                        };
                        if sock.write_all(&out).await.is_err() {
                            return;
                        }
                    }
                });
            }
        });
        Fake { name: name.to_string(), addr, table, script, seen, asked, accepted, accepting }
    }

    pub(super) fn host(&self) -> Host {
        Host::new("127.0.0.1", self.addr.port())
    }

    pub(super) fn set(&self, command: &str, value: &str) -> &Self {
        self.table.lock().unwrap().insert(command.to_string(), value.to_string());
        self
    }

    /// Stops answering an info command.
    pub(super) fn unset(&self, command: &str) -> &Self {
        self.table.lock().unwrap().remove(command);
        self
    }

    /// The info commands received that begin with `prefix`.
    pub(super) fn asked(&self, prefix: &str) -> Vec<String> {
        self.asked.lock().unwrap().iter().filter(|c| c.starts_with(prefix)).cloned().collect()
    }

    /// Answers the next commands with `acts`, then goes back to its usual answer.
    pub(super) fn next(&self, acts: &[Act]) -> &Self {
        self.script.lock().unwrap().next.extend(acts.iter().copied());
        self
    }

    /// The answer to the next query or scan that has none yet.
    pub(super) fn stream(&self, stream: Stream) -> &Self {
        self.script.lock().unwrap().streams.push_back(stream);
        self
    }

    /// The fake holds `records` records of `partition`.
    pub(super) fn hold(&self, partition: u16, records: u8) -> &Self {
        self.script.lock().unwrap().held.insert(partition, records);
        self
    }

    /// What the queries and scans asked this node for, in order.
    pub(super) fn queries(&self) -> Vec<Asked> {
        self.script.lock().unwrap().queries.clone()
    }

    /// The order keys, as sent, and the limit of each query and scan
    /// received, in order.
    pub(super) fn top_ks(&self) -> Vec<(Option<Vec<u8>>, Option<u32>)> {
        self.script.lock().unwrap().top_ks.clone()
    }

    pub(super) fn then(&self, act: Act) -> &Self {
        self.script.lock().unwrap().then = Some(act);
        self
    }

    /// The commands received since the last [`forget`](Self::forget).
    pub(super) fn seen(&self) -> Vec<Seen> {
        self.seen.lock().unwrap().clone()
    }

    /// What each command received was, in order.
    pub(super) fn kinds(&self) -> Vec<&'static str> {
        self.seen.lock().unwrap().iter().map(|seen| seen.kind).collect()
    }

    pub(super) fn tries(&self) -> usize {
        self.seen.lock().unwrap().len()
    }

    /// The pauses between the commands received.
    pub(super) fn pauses(&self) -> Vec<Duration> {
        self.seen().windows(2).map(|pair| pair[1].at - pair[0].at).collect()
    }

    pub(super) fn forget(&self) {
        self.seen.lock().unwrap().clear();
    }

    /// Drops what is left of the answers scripted for queries, and what the
    /// queries asked for.
    pub(super) fn forget_queries(&self) {
        let mut script = self.script.lock().unwrap();
        script.streams.clear();
        script.queries.clear();
        script.top_ks.clear();
    }

    /// The answer to the next batch that has none yet.
    pub(super) fn batch(&self, rows: &[Reply]) -> &Self {
        self.script.lock().unwrap().batches.push_back(rows.to_vec());
        self
    }

    /// Whether the scripted answers to batches are sent compressed, from
    /// now on.
    pub(super) fn compress(&self, on: bool) -> &Self {
        self.script.lock().unwrap().compressed = on;
        self
    }

    /// The number of requests that came compressed.
    pub(super) fn came_compressed(&self) -> usize {
        self.script.lock().unwrap().came_compressed
    }

    /// Answers the next info command with these pieces.
    pub(super) fn info_pieces(&self, pieces: &[Piece]) -> &Self {
        self.script.lock().unwrap().info_pieces.push_back(pieces.to_vec());
        self
    }

    /// Answers the next command, of any kind, with these pieces.
    pub(super) fn pieces(&self, pieces: &[Piece]) -> &Self {
        self.script.lock().unwrap().pieces.push_back(pieces.to_vec());
        self
    }

    /// The number of rows of each batch received, in order.
    pub(super) fn batch_rows(&self) -> Vec<usize> {
        self.script.lock().unwrap().batch_rows.clone()
    }

    /// Drops what is left of the answers scripted for batches, and what the
    /// batches carried.
    pub(super) fn forget_batches(&self) {
        let mut script = self.script.lock().unwrap();
        script.batches.clear();
        script.batch_rows.clear();
    }

    /// The admin commands received since this was last asked, in order.
    pub(super) fn take_admins(&self) -> Vec<Admin> {
        std::mem::take(&mut self.script.lock().unwrap().admins)
    }

    /// Refuses the next session token with this result code.
    pub(super) fn refuse_session(&self, code: u8) -> &Self {
        self.script.lock().unwrap().refused_sessions.push_back(code);
        self
    }

    pub(super) fn accepted(&self) -> usize {
        self.accepted.load(Ordering::SeqCst)
    }
}

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------

pub(super) fn client_policy() -> ClientPolicy {
    ClientPolicy {
        fail_if_not_connected: false,
        timeout: 1000,
        tend_interval: 250,
        ..ClientPolicy::default()
    }
}

/// A client that has tended and has no tend task. The tend leaves its
/// connections in the pools.
pub(super) async fn client_with(policy: &ClientPolicy, seeds: &[&Fake]) -> Client {
    let hosts: Vec<Host> = seeds.iter().map(|s| s.host()).collect();
    let client = Client::new_untended(policy, &hosts).expect("the policy validates");
    client.tend_once().await.expect("the tend returns");
    client.tend_once().await.expect("the tend returns");
    client
}

/// The same, whether or not a seed lets the client in.
pub(super) async fn client_of(seeds: &[&Fake]) -> Client {
    let hosts: Vec<Host> = seeds.iter().map(|s| s.host()).collect();
    let client = Client::new_untended(&client_policy(), &hosts).expect("the policy validates");
    let _ = client.tend_once().await;
    let _ = client.tend_once().await;
    client
}

pub(super) async fn client(seeds: &[&Fake]) -> Client {
    client_with(&client_policy(), seeds).await
}

/// Leaves no connection to `node` in its pool: the next command waits while
/// one is opened. Every connection a command takes is closed under it, until
/// a command had to wait for a new one: then the pool was empty, and the one
/// connection opened since is closed too.
pub(super) async fn cold(client: &Client, node: &Fake) {
    for _ in 0..20 {
        let accepted = node.accepted();
        node.next(&[Act::Close]);
        put(client, &budget(0, 0, 0, 0)).await.0.expect_err("the node closes");
        if node.accepted() > accepted {
            break;
        }
    }
    node.script.lock().unwrap().next.clear();
    node.forget();
}

/// The same with batches.
pub(super) async fn cold_for_a_batch(client: &Client, node: &Fake) {
    for _ in 0..20 {
        let accepted = node.accepted();
        node.next(&[Act::Close]);
        batch(client, &batch_budget(0, 0, 0, 0)).await.0.expect("the node closes");
        if node.accepted() > accepted {
            break;
        }
    }
    node.script.lock().unwrap().next.clear();
    node.forget();
}

/// A master and a replica of every partition of `test`.
pub(super) async fn pair() -> (Fake, Fake) {
    let master = Fake::start("A1", Act::Code(0)).await;
    let replica = Fake::start("B2", Act::Code(0)).await;
    let (all, none) = (bitmap(0..PARTITIONS), bitmap(0..0));
    master.set("replicas", &format!("test:0,2,{all},{none}"));
    replica.set("replicas", &format!("test:0,2,{none},{all}"));
    let list = |peer: &Fake| format!("5,3000,[[{},,[127.0.0.1:{}]]]", peer.name, peer.addr.port());
    master.set("peers-clear-std", &list(&replica));
    replica.set("peers-clear-std", &list(&master));
    (master, replica)
}

/// Two nodes with one replica of `test`: the second owns the partition
/// `alone`, the first every other one.
pub(super) async fn split(alone: usize) -> (Fake, Fake) {
    let most = Fake::start("A1", Act::Code(0)).await;
    let one = Fake::start("B2", Act::Code(0)).await;
    most.set("replicas", &format!("test:0,1,{}", bitmap((0..PARTITIONS).filter(|id| *id != alone))));
    one.set("replicas", &format!("test:0,1,{}", bitmap([alone])));
    let list = |peer: &Fake| format!("5,3000,[[{},,[127.0.0.1:{}]]]", peer.name, peer.addr.port());
    most.set("peers-clear-std", &list(&one));
    one.set("peers-clear-std", &list(&most));
    (most, one)
}

/// Two nodes with one replica of `test`: the first owns the partitions with
/// an even number, the second the ones with an odd number.
pub(super) async fn halves() -> (Fake, Fake) {
    let even = Fake::start("A1", Act::Code(0)).await;
    let odd = Fake::start("B2", Act::Code(0)).await;
    even.set("replicas", &format!("test:0,1,{}", bitmap((0..PARTITIONS).filter(|id| id % 2 == 0))));
    odd.set("replicas", &format!("test:0,1,{}", bitmap((0..PARTITIONS).filter(|id| id % 2 == 1))));
    let list = |peer: &Fake| format!("5,3000,[[{},,[127.0.0.1:{}]]]", peer.name, peer.addr.port());
    even.set("peers-clear-std", &list(&odd));
    odd.set("peers-clear-std", &list(&even));
    (even, odd)
}

pub(super) fn key() -> Key {
    as_key!("test", "retry", 1)
}

/// A write policy with this budget and nothing else that could end a call.
pub(super) fn budget(max_retries: usize, total_timeout: u32, socket_timeout: u32, sleep: u32) -> WritePolicy {
    let mut policy = WritePolicy::default();
    policy.base_policy.max_retries = max_retries;
    policy.base_policy.total_timeout = total_timeout;
    policy.base_policy.socket_timeout = socket_timeout;
    policy.base_policy.sleep_between_retries = sleep;
    policy
}

pub(super) fn batch_budget(max_retries: usize, total_timeout: u32, socket_timeout: u32, sleep: u32) -> BatchPolicy {
    let mut policy = BatchPolicy::default();
    policy.base_policy.max_retries = max_retries;
    policy.base_policy.total_timeout = total_timeout;
    policy.base_policy.socket_timeout = socket_timeout;
    policy.base_policy.sleep_between_retries = sleep;
    policy
}

pub(super) async fn put(client: &Client, policy: &WritePolicy) -> (Result<(), Error>, Duration) {
    let start = Instant::now();
    let result = client.put(policy, &key(), &[as_bin!("a", 1)]).await;
    (result, start.elapsed())
}

/// A batch of two reads; its error is the call's, or else the first row's.
pub(super) async fn batch(client: &Client, policy: &BatchPolicy) -> (Option<Error>, Duration) {
    let mut ops: Vec<BatchOperation> = (0..2i64)
        .map(|i| BatchOperation::read(&BatchReadPolicy::default(), as_key!("test", "retry", i), Bins::All))
        .collect();
    let start = Instant::now();
    let result = client.batch(policy, &mut ops).await;
    let elapsed = start.elapsed();
    let error = match result {
        Err(error) => Some(error),
        Ok(()) => ops.iter_mut().find_map(|op| op.error().cloned()),
    };
    (error, elapsed)
}

pub(super) fn is(error: &Error, code: ClientResultCode) -> bool {
    error.matches_client(&[code])
}
