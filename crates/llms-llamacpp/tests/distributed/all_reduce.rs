/*
Copyright 2024-2026 The Spice.ai OSS Authors

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

     https://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

//! A rank's GPU server all-reduces only a dense F32 partial, whatever a client that reaches it
//! sends: a regression guard for the check spiceai/llama.cpp#49 added to the server's
//! `COMM_ALLREDUCE`. Two ranks of three lend this machine's GPU, each in a process of its own as
//! spiced's ranks do, and this test speaks llama.cpp's RPC protocol to them itself: it pairs them
//! with `COMM_INIT` and sends each an all-reduce. Dense F32 partials are summed, which also shows
//! the messages below are the server's. A partial whose strides span fewer bytes than its floats
//! take, a permuted one and an F16 one are refused: the server closes the connection and serves
//! the next one.

use std::io::{ErrorKind, Read, Write};
use std::net::{TcpListener, TcpStream};
use std::path::PathBuf;
use std::process::{Child, Command, ExitStatus};
use std::sync::PoisonError;
use std::time::{Duration, Instant};

use super::{HEADS, options, topology};
use crate::FILE;

/// Set in the environment of a process `lent_gpu` runs in, to the rank of three it is.
const LENT_RANK: &str = "SPICE_LLAMACPP_TEST_LENT_RANK";

/// How long a read or write may wait on a rank: far longer than any all-reduce here takes, so
/// two ranks waiting on each other time a case out instead of the run.
const STEP: Duration = Duration::from_secs(30);

/// How long a rank may take to load and serve its GPU.
const SERVED_WITHIN: Duration = Duration::from_secs(120);

/// The RPC commands this test sends: `rpc_cmd` in llama.cpp's `ggml-rpc.cpp`.
const ALLOC_BUFFER: u8 = 0;
const BUFFER_GET_BASE: u8 = 3;
const SET_TENSOR: u8 = 6;
const GET_TENSOR: u8 = 8;
const HELLO: u8 = 14;
const COMM_INIT: u8 = 20;
const COMM_ALLREDUCE: u8 = 21;

/// `ggml_type`'s F32 and F16.
const F32: u32 = 0;
const F16: u32 = 1;

/// The bytes of `rpc_tensor`, which `ggml-rpc.cpp` packs: 296 with `GGML_MAX_DIMS` 4,
/// `GGML_MAX_OP_PARAMS` 64, `GGML_MAX_SRC` 10 and `GGML_MAX_NAME` 64.
const RPC_TENSOR: usize = 296;

/// The bytes of `rpc_msg_hello_req` (`RPC_CONN_CAPS_SIZE`): zero capabilities keep the
/// connection on TCP.
const HELLO_REQ: usize = 24;

/// The bytes of `rpc_msg_hello_rsp`: the protocol version and flags, then the capabilities.
const HELLO_RSP: usize = 4 + HELLO_REQ;

/// The fields of an `rpc_tensor` this test sets; the rest are zero.
#[derive(Clone, Copy)]
struct Tensor {
    kind: u32,
    buffer: u64,
    ne: [u32; 4],
    nb: [u32; 4],
    data: u64,
}

impl Tensor {
    /// A dense F32 tensor of `n` floats at `data` in `buffer`.
    fn dense_f32(buffer: u64, data: u64, n: u32) -> Self {
        let row = n * 4;
        Self {
            kind: F32,
            buffer,
            ne: [n, 1, 1, 1],
            nb: [4, row, row, row],
            data,
        }
    }

    fn wire(&self) -> Vec<u8> {
        let mut out = Vec::with_capacity(RPC_TENSOR);
        out.extend_from_slice(&self.data.to_le_bytes()); // id
        out.extend_from_slice(&self.kind.to_le_bytes());
        out.extend_from_slice(&self.buffer.to_le_bytes());
        for ne in self.ne {
            out.extend_from_slice(&ne.to_le_bytes());
        }
        for nb in self.nb {
            out.extend_from_slice(&nb.to_le_bytes());
        }
        out.extend_from_slice(&[0; 4]); // op
        out.extend_from_slice(&[0; 64]); // op_params
        out.extend_from_slice(&[0; 4]); // flags
        out.extend_from_slice(&[0; 80]); // src
        out.extend_from_slice(&[0; 16]); // view_src, view_offs
        out.extend_from_slice(&self.data.to_le_bytes());
        out.extend_from_slice(&[0; 64]); // name
        out.extend_from_slice(&[0; 4]); // use_count
        assert_eq!(out.len(), RPC_TENSOR, "an `rpc_tensor`'s bytes");
        out
    }
}

fn send(stream: &mut TcpStream, cmd: u8, payload: &[u8]) -> std::io::Result<()> {
    let size = u64::try_from(payload.len()).expect("a payload's size fits in 64 bits");
    let mut msg = Vec::with_capacity(9 + payload.len());
    msg.push(cmd);
    msg.extend_from_slice(&size.to_le_bytes());
    msg.extend_from_slice(payload);
    stream.write_all(&msg)
}

fn receive(stream: &mut TcpStream, len: usize) -> std::io::Result<Vec<u8>> {
    let mut size = [0; 8];
    stream.read_exact(&mut size)?;
    let size = u64::from_le_bytes(size);
    if usize::try_from(size).ok() != Some(len) {
        return Err(std::io::Error::new(
            ErrorKind::InvalidData,
            format!("a response of {size} bytes where {len} were expected"),
        ));
    }
    let mut out = vec![0; len];
    stream.read_exact(&mut out)?;
    Ok(out)
}

fn call(stream: &mut TcpStream, cmd: u8, payload: &[u8], len: usize) -> std::io::Result<Vec<u8>> {
    send(stream, cmd, payload)?;
    receive(stream, len)
}

fn u64_at(bytes: &[u8], at: usize) -> u64 {
    u64::from_le_bytes(
        bytes[at..at + 8]
            .try_into()
            .expect("eight bytes of a response"),
    )
}

/// A connection to the server at `port` that has answered `HELLO`.
fn hello(port: u16) -> std::io::Result<TcpStream> {
    let mut stream = TcpStream::connect(("127.0.0.1", port))?;
    stream.set_read_timeout(Some(STEP))?;
    stream.set_write_timeout(Some(STEP))?;
    stream.set_nodelay(true)?;
    call(&mut stream, HELLO, &[0; HELLO_REQ], HELLO_RSP)?;
    Ok(stream)
}

/// A rank of three that lends this machine's GPU at port 12345 plus its rank and pends until it
/// is killed, run only by `a_rank_all_reduces_only_a_dense_f32_partial` in a process of its own,
/// as the GPU a process serves is the process's own. Without `LENT_RANK` it does nothing.
#[tokio::test]
async fn lent_gpu() {
    let Some(rank) = std::env::var_os(LENT_RANK) else {
        return;
    };
    let rank: usize = rank
        .to_str()
        .and_then(|rank| rank.parse().ok())
        .expect("`LENT_RANK` is a rank");
    let cfg = topology(rank, 3);
    // a rank never reads the weights; the head sends them
    let weights = [PathBuf::from(FILE)];
    let engine = llms::chat::engine::engine_for(&weights).expect("a .gguf goes to llama.cpp");
    let _share = (engine.load)(&weights, options(Some(&cfg)))
        .await
        .expect("the rank lends its GPU");
    std::future::pending::<()>().await;
}

/// A rank `lent_gpu` runs, killed when its case ends, whichever way it ends.
struct Lent {
    child: Child,
    port: u16,
}

impl Lent {
    fn start(rank: u16) -> Self {
        let port = 12345 + rank;
        // another server on the port would answer in the rank's place
        drop(TcpListener::bind(("127.0.0.1", port)).expect("the rank's port is free"));
        let child = Command::new(std::env::current_exe().expect("the test binary's path"))
            .args([
                "--exact",
                "distributed::all_reduce::lent_gpu",
                "--nocapture",
            ])
            .env(LENT_RANK, rank.to_string())
            .spawn()
            .expect("the rank starts");
        Self { child, port }
    }

    /// How the rank's process ended, if it has.
    fn ended(&mut self) -> Option<ExitStatus> {
        self.child.try_wait().expect("the rank's status")
    }

    /// A connection to the rank once it serves its GPU.
    fn connect(&mut self) -> TcpStream {
        let started = Instant::now();
        loop {
            if let Some(status) = self.ended() {
                panic!(
                    "the rank at port {} ended before it served its GPU: {status}",
                    self.port
                );
            }
            match hello(self.port) {
                Ok(stream) => return stream,
                Err(e) if started.elapsed() > SERVED_WITHIN => panic!(
                    "the rank at port {} did not answer within {SERVED_WITHIN:?}: {e}",
                    self.port
                ),
                Err(_) => std::thread::sleep(Duration::from_millis(200)),
            }
        }
    }
}

impl Drop for Lent {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

/// A rank's connection and a buffer of its GPU's memory.
struct Opened {
    stream: TcpStream,
    buffer: u64,
    base: u64,
}

fn open(rank: &mut Lent, size: u64) -> Opened {
    let mut stream = rank.connect();
    let mut alloc = Vec::with_capacity(12);
    alloc.extend_from_slice(&0u32.to_le_bytes()); // device
    alloc.extend_from_slice(&size.to_le_bytes());
    let buffer = u64_at(
        &call(&mut stream, ALLOC_BUFFER, &alloc, 16).expect("the rank allocates a buffer"),
        0,
    );
    assert_ne!(buffer, 0, "the rank allocated a buffer of {size} bytes");
    let base = u64_at(
        &call(&mut stream, BUFFER_GET_BASE, &buffer.to_le_bytes(), 8)
            .expect("the rank names the buffer's base"),
        0,
    );
    Opened {
        stream,
        buffer,
        base,
    }
}

/// Writes `values` at the start of the rank's buffer.
fn write_floats(rank: &mut Opened, values: &[f32]) {
    let n = u32::try_from(values.len()).expect("a partial of fewer than 2^32 floats");
    let mut msg = Tensor::dense_f32(rank.buffer, rank.base, n).wire();
    msg.push(0); // cache_flag
    msg.extend_from_slice(&0u64.to_le_bytes()); // offset
    for value in values {
        msg.extend_from_slice(&value.to_le_bytes());
    }
    send(&mut rank.stream, SET_TENSOR, &msg).expect("the partial is written");
}

/// Upstream's `rpc_msg_comm_init_req` for a pair of ranks on one device: rank 0 listens on
/// `port`, and rank 1 reaches it at `host`.
fn comm_init(rank: u32, port: u16, host: &str) -> Vec<u8> {
    let mut msg = Vec::with_capacity(80);
    msg.extend_from_slice(&0u32.to_le_bytes()); // device
    msg.extend_from_slice(&rank.to_le_bytes());
    msg.extend_from_slice(&2u32.to_le_bytes()); // world
    msg.extend_from_slice(&u32::from(port).to_le_bytes());
    let mut at = [0u8; 64];
    at[..host.len()].copy_from_slice(host.as_bytes());
    msg.extend_from_slice(&at);
    msg
}

/// Upstream's `rpc_msg_comm_allreduce_req` on device 0.
fn all_reduce(tensor: &Tensor) -> Vec<u8> {
    let mut msg = 0u32.to_le_bytes().to_vec();
    msg.extend_from_slice(&tensor.wire());
    msg
}

fn free_port() -> u16 {
    TcpListener::bind("127.0.0.1:0")
        .and_then(|listener| listener.local_addr())
        .expect("a free port")
        .port()
}

/// Rank 0's and rank 1's floats at index `i`, whose sums BF16 holds exactly.
fn partial0(i: u32) -> f32 {
    f32::from(u8::try_from(i % 64).expect("below 64"))
}

fn partial1(i: u32) -> f32 {
    2.0 * partial0(i)
}

#[derive(Debug, PartialEq)]
enum Outcome {
    /// Rank 0 holds the sum of the two partials.
    Summed,
    /// Rank 0 answered after the all-reduce with other floats than the sums.
    NotSummed(String),
    /// Rank 0's server closed the connection and answers the next one.
    Refused,
    /// Rank 0's server ended.
    Ended(String),
    /// Rank 0 answered nothing within `STEP`.
    TimedOut,
}

/// One all-reduce on a fresh pair of ranks: rank 1's partial is `n` dense floats, and rank 0's
/// is `n` floats in a buffer of `size0` bytes, sent as `tensor0` makes it from rank 0's buffer.
fn run(n: u32, size0: u64, tensor0: impl Fn(&Opened) -> Tensor) -> Outcome {
    let mut lent0 = Lent::start(1);
    let mut lent1 = Lent::start(2);
    let mut r0 = open(&mut lent0, size0);
    let mut r1 = open(&mut lent1, u64::from(n) * 4);
    let held = n.min(u32::try_from(size0 / 4).expect("a small buffer"));
    write_floats(&mut r0, &(0..held).map(partial0).collect::<Vec<_>>());
    write_floats(&mut r1, &(0..n).map(partial1).collect::<Vec<_>>());

    // rank 0 waits for rank 1 to connect before it answers, so both go out before either answer
    // is read
    let port = free_port();
    send(&mut r0.stream, COMM_INIT, &comm_init(0, port, "")).expect("COMM_INIT to rank 0");
    send(&mut r1.stream, COMM_INIT, &comm_init(1, port, "127.0.0.1")).expect("COMM_INIT to rank 1");
    for (rank, opened) in [(0, &mut r0), (1, &mut r1)] {
        let ok = receive(&mut opened.stream, 1).expect("COMM_INIT answers");
        assert_eq!(ok, [1], "rank {rank} pairs with the other");
    }

    let t0 = tensor0(&r0);
    let t1 = Tensor::dense_f32(r1.buffer, r1.base, n);
    send(&mut r0.stream, COMM_ALLREDUCE, &all_reduce(&t0)).expect("the all-reduce to rank 0");
    send(&mut r1.stream, COMM_ALLREDUCE, &all_reduce(&t1)).expect("the all-reduce to rank 1");

    // an all-reduce has no answer: rank 0 answers a read after it once it is done
    let len = usize::try_from(held).expect("a small partial") * 4;
    let mut read = Tensor::dense_f32(r0.buffer, r0.base, held).wire();
    read.extend_from_slice(&0u64.to_le_bytes()); // offset
    read.extend_from_slice(&u64::try_from(len).expect("a small read").to_le_bytes());
    match call(&mut r0.stream, GET_TENSOR, &read, len) {
        Ok(bytes) => {
            // `receive` took exactly `held` floats' bytes
            for (i, float) in (0..held).zip(bytes.as_chunks::<4>().0) {
                let got = f32::from_le_bytes(*float);
                let want = partial0(i) + partial1(i);
                if got.to_bits() != want.to_bits() {
                    return Outcome::NotSummed(format!("float {i} is {got}, not {want}"));
                }
            }
            Outcome::Summed
        }
        Err(e) if matches!(e.kind(), ErrorKind::WouldBlock | ErrorKind::TimedOut) => {
            Outcome::TimedOut
        }
        Err(_) => {
            drop(r0);
            if let Some(status) = lent0.ended() {
                return Outcome::Ended(status.to_string());
            }
            // a server that answers a new connection, from a process that is still running
            match (hello(lent0.port), lent0.ended()) {
                (Ok(_), None) => Outcome::Refused,
                (Ok(_), Some(status)) => Outcome::Ended(status.to_string()),
                (Err(e), _) => Outcome::Ended(e.to_string()),
            }
        }
    }
}

/// Dense F32 partials are summed, on the F32 wire (fewer than 32768 floats) and the BF16 one;
/// any other partial is refused before a reduction reads or writes its floats.
#[test]
fn a_rank_all_reduces_only_a_dense_f32_partial() {
    // the ranks take ports 12346 and 12347, which the heads use too
    let _ranks = HEADS.lock().unwrap_or_else(PoisonError::into_inner);
    let dense = |n: u32| move |r: &Opened| Tensor::dense_f32(r.buffer, r.base, n);
    let got = [
        ("dense partials of 64 floats", run(64, 64 * 4, dense(64))),
        (
            "dense partials of 40000 floats, over the BF16 wire",
            run(40_000, 40_000 * 4, dense(40_000)),
        ),
        (
            "a partial of 70000 floats whose strides of 0 span 4 bytes, the last of a 4 KiB buffer",
            run(70_000, 4096, |r| Tensor {
                nb: [0; 4],
                ..Tensor::dense_f32(r.buffer, r.base + 4096 - 4, 70_000)
            }),
        ),
        (
            "a permuted partial: two rows of 64 floats, interleaved",
            run(128, 128 * 4, |r| Tensor {
                ne: [64, 2, 1, 1],
                nb: [8, 4, 512, 512],
                ..Tensor::dense_f32(r.buffer, r.base, 64)
            }),
        ),
        (
            "an F16 partial",
            run(128, 128 * 4, |r| Tensor {
                kind: F16,
                nb: [2, 256, 256, 256],
                ..Tensor::dense_f32(r.buffer, r.base, 128)
            }),
        ),
    ];
    for (case, outcome) in &got {
        eprintln!("{case}: {outcome:?}");
    }
    let outcomes: Vec<&Outcome> = got.iter().map(|(_, outcome)| outcome).collect();
    assert_eq!(
        outcomes,
        [
            &Outcome::Summed,
            &Outcome::Summed,
            &Outcome::Refused,
            &Outcome::Refused,
            &Outcome::Refused,
        ],
        "each case's outcome, in order: {got:?}"
    );
}
