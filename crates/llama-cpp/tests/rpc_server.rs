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

//! Guards of the fork's patches to llama.cpp's RPC server (`docs/dev/fork_patches.md`,
//! llama.cpp): what it answers a client that speaks its protocol itself, as anything that
//! reaches a rank's port can. The server serves this machine's CPU in a process of its own, this
//! test binary run again with `SERVED_CPU` set, so a request that ends the server is told apart
//! from one it answers and serves on after.

use std::io::{ErrorKind, Read, Write};
use std::net::{TcpListener, TcpStream};
use std::process::{Child, Command, ExitStatus};
use std::time::{Duration, Instant};

use llama_cpp::{Backend, rpc, testing};

/// Set in the environment of the process `served_cpu` runs in, to the port it serves at.
const SERVED_CPU: &str = "SPICE_LLAMA_CPP_TEST_SERVED_CPU";

/// How long a read or write may wait on the server.
const STEP: Duration = Duration::from_secs(30);

/// How long the server may take to start, and to end once its connection fails.
const WITHIN: Duration = Duration::from_secs(60);

/// The RPC commands this test sends: `rpc_cmd` in llama.cpp's `ggml-rpc.cpp`.
const HELLO: u8 = 14;
const SUPPORTS_OP: u8 = 24;

/// The bytes of `rpc_tensor`, which `ggml-rpc.cpp` packs: 296 with `GGML_MAX_DIMS` 4,
/// `GGML_MAX_OP_PARAMS` 64, `GGML_MAX_SRC` 10 and `GGML_MAX_NAME` 64.
const RPC_TENSOR: usize = 296;

/// `GGML_MAX_SRC`.
const MAX_SRC: usize = 10;

/// The bytes of `rpc_msg_supports_op_req`: the device, the op, its sources, and the view source
/// of the op and of each source.
const SUPPORTS_OP_REQ: usize = 4 + (1 + MAX_SRC + 1 + MAX_SRC) * RPC_TENSOR;

/// The bytes of `rpc_msg_hello_req` (`RPC_CONN_CAPS_SIZE`): zero capabilities keep the
/// connection on TCP.
const HELLO_REQ: usize = 24;

/// The bytes of `rpc_msg_hello_rsp`: the protocol version and flags, then the capabilities.
const HELLO_RSP: usize = 4 + HELLO_REQ;

/// An address in no process's memory on the platforms Spice builds for: below 4 GiB, which
/// macOS keeps unmapped, and far from where Linux maps a program, its heap and its libraries.
const UNMAPPED: u64 = 0x4000_0000;

fn send(stream: &mut TcpStream, cmd: u8, payload: &[u8]) -> std::io::Result<()> {
    let size = u64::try_from(payload.len()).expect("a payload's size fits in 64 bits");
    let mut msg = Vec::with_capacity(9 + payload.len());
    msg.push(cmd);
    msg.extend_from_slice(&size.to_le_bytes());
    msg.extend_from_slice(payload);
    stream.write_all(&msg)
}

fn call(stream: &mut TcpStream, cmd: u8, payload: &[u8], len: usize) -> std::io::Result<Vec<u8>> {
    send(stream, cmd, payload)?;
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

/// A connection to the server at `port` that has answered `HELLO`.
fn hello(port: u16) -> std::io::Result<TcpStream> {
    let mut stream = TcpStream::connect(("127.0.0.1", port))?;
    stream.set_read_timeout(Some(STEP))?;
    stream.set_write_timeout(Some(STEP))?;
    stream.set_nodelay(true)?;
    call(&mut stream, HELLO, &[0; HELLO_REQ], HELLO_RSP)?;
    Ok(stream)
}

/// Serves this process's CPU over RPC at the port `SERVED_CPU` names until it is killed, run
/// only by `Served::start` in a process of its own. Without `SERVED_CPU` it does nothing.
#[test]
fn served_cpu() {
    let Some(port) = std::env::var_os(SERVED_CPU) else {
        return;
    };
    let port = port.to_str().expect("`SERVED_CPU` is a port");
    let backend = Backend::get();
    let stopped = rpc::serve(
        backend,
        &format!("127.0.0.1:{port}"),
        &[testing::cpu(backend)],
        None,
        2,
    );
    panic!("the server at port {port} stopped: {stopped:?}");
}

/// A server `served_cpu` runs, killed when its test ends, whichever way it ends.
struct Served {
    child: Child,
    port: u16,
}

impl Served {
    fn start() -> Self {
        let port = TcpListener::bind("127.0.0.1:0")
            .and_then(|listener| listener.local_addr())
            .expect("a free port")
            .port();
        let child = Command::new(std::env::current_exe().expect("the test binary's path"))
            .args(["--exact", "rpc_server::served_cpu", "--nocapture"])
            .env(SERVED_CPU, port.to_string())
            .spawn()
            .expect("the server's process starts");
        Self { child, port }
    }

    /// How the server's process ended, if it has.
    fn ended(&mut self) -> Option<ExitStatus> {
        self.child.try_wait().expect("the server's status")
    }

    /// How the server's process ended, if it ends within `WITHIN`.
    fn ends(&mut self) -> Option<ExitStatus> {
        let started = Instant::now();
        loop {
            if let Some(status) = self.ended() {
                return Some(status);
            }
            if started.elapsed() > WITHIN {
                return None;
            }
            std::thread::sleep(Duration::from_millis(50));
        }
    }

    /// A connection to the server once it serves.
    fn connect(&mut self) -> TcpStream {
        let started = Instant::now();
        loop {
            if let Some(status) = self.ended() {
                panic!(
                    "the server at port {} ended before it served: {status}",
                    self.port
                );
            }
            match hello(self.port) {
                Ok(stream) => return stream,
                Err(e) if started.elapsed() > WITHIN => panic!(
                    "the server at port {} did not answer within {WITHIN:?}: {e}",
                    self.port
                ),
                Err(_) => std::thread::sleep(Duration::from_millis(50)),
            }
        }
    }
}

impl Drop for Served {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

/// An `rpc_tensor` of `GGML_OP_CUSTOM` over 16 F32 values with no buffer, whose params hold no
/// function and `userdata` as their userdata pointer: llama.cpp takes such an op's userdata for
/// the name of one of its internal ops (`ggml_internal_op_id`).
fn custom_op(userdata: u64) -> Vec<u8> {
    // `ggml_custom_op_params`: the function, `n_tasks` and its padding, then the userdata
    let mut params = [0u8; 64];
    params[16..24].copy_from_slice(&userdata.to_le_bytes());
    let mut out = Vec::with_capacity(RPC_TENSOR);
    out.extend_from_slice(&1u64.to_le_bytes()); // id
    out.extend_from_slice(&0u32.to_le_bytes()); // type: F32
    out.extend_from_slice(&0u64.to_le_bytes()); // buffer
    for ne in [16u32, 1, 1, 1] {
        out.extend_from_slice(&ne.to_le_bytes());
    }
    for nb in [4u32, 64, 64, 64] {
        out.extend_from_slice(&nb.to_le_bytes());
    }
    out.extend_from_slice(&testing::GGML_OP_CUSTOM);
    out.extend_from_slice(&params);
    out.extend_from_slice(&[0; 4]); // flags
    out.extend_from_slice(&[0; 80]); // src
    out.extend_from_slice(&[0; 16]); // view_src, view_offs
    out.extend_from_slice(&0u64.to_le_bytes()); // data
    out.extend_from_slice(&[0; 64]); // name
    out.extend_from_slice(&[0; 4]); // use_count
    assert_eq!(out.len(), RPC_TENSOR, "an `rpc_tensor`'s bytes");
    out
}

/// `SUPPORTS_OP` answers "not supported" for an op whose params hold the client's pointers, as
/// `SUPPORTS_OP_BATCH` and `GRAPH_COMPUTE` already refuse it, and serves on
/// (spiceai/llama.cpp#55). Without the patch the server asks its device, and a device whose
/// answer for `GGML_OP_CUSTOM` reads the op's name reads it through the client's pointer: the
/// CPU's does, and the server ends.
#[test]
fn supports_op_is_no_for_an_op_holding_client_pointers() {
    let mut server = Served::start();
    let mut stream = server.connect();
    let mut req = 0u32.to_le_bytes().to_vec(); // device
    req.extend_from_slice(&custom_op(UNMAPPED));
    // no sources and no view sources
    req.resize(SUPPORTS_OP_REQ, 0);
    let answer = call(&mut stream, SUPPORTS_OP, &req, 1);
    drop(stream);
    let served_on = hello(server.port).is_ok();
    let ended = if served_on {
        server.ended()
    } else {
        server.ends()
    };
    assert!(
        matches!(answer.as_deref(), Ok([0])) && served_on && ended.is_none(),
        "SUPPORTS_OP of a custom op whose userdata points outside the server: answered {answer:?}; \
         a new connection {}; the server {}",
        if served_on {
            "was served"
        } else {
            "was not served"
        },
        ended.map_or_else(|| "runs".to_string(), |status| format!("ended: {status}")),
    );
}
