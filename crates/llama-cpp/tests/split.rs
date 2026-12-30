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

//! Guards of the fork's patches to llama.cpp (`docs/dev/fork_patches.md`, llama.cpp). Each test
//! builds a tiny model of random weights from metadata alone, with the hyperparameters
//! llama.cpp's architecture tests (`tests/test-llama-archs.cpp`) give it, and most split it by
//! tensor across RPC servers that serve this process's CPU, as a model splits across the GPUs
//! of several nodes. A split must compute the logits the model computes whole, within the
//! architecture tests' tolerance. A split over one server is still a tensor split, whose one
//! device holds every split tensor whole, as one device holds the only K/V head of a model with
//! fewer K/V heads than devices; some of the meta backend's rules are reached only that way on
//! models this small.

use std::num::NonZeroU32;
use std::sync::{Mutex, MutexGuard, OnceLock};

use llama_cpp::rpc::Device;
use llama_cpp::testing::{self, Metadata};
use llama_cpp::{Backend, Batch, Context, ContextParams, Model, Token};

/// The most servers a test splits across.
const MAX_SERVERS: usize = 3;

/// This many RPC servers of this process's CPU, started once per process, and held for the
/// caller alone: each serves one connection at a time.
fn servers(n: usize) -> (MutexGuard<'static, ()>, Vec<Device>) {
    static SERVERS: OnceLock<Vec<Device>> = OnceLock::new();
    static LOCK: Mutex<()> = Mutex::new(());
    let guard = LOCK
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let all = SERVERS.get_or_init(|| {
        (0..MAX_SERVERS)
            .map(|_| testing::serve_cpu(Backend::get()).expect("serves the CPU over RPC"))
            .collect()
    });
    (guard, all[..n].to_vec())
}

const SEED: u64 = 42;

/// The model on this process's CPU alone.
fn whole(metadata: &Metadata) -> Model {
    let backend = Backend::get();
    testing::random_model(backend, metadata, SEED, &[]).expect("builds the model on the CPU")
}

/// The same model split by tensor across `devices`, one or more.
fn split(metadata: &Metadata, devices: &[Device]) -> Model {
    testing::random_model(Backend::get(), metadata, SEED, devices)
        .expect("builds the model split by tensor")
}

fn context(model: &Model, params: ContextParams, n_ctx: u32) -> Context<'_> {
    model
        .new_context(Backend::get(), &params.with_n_ctx(NonZeroU32::new(n_ctx)))
        .expect("creates a context")
}

/// One token of a batch: its id, position and sequence, and whether it outputs logits.
#[derive(Clone, Copy)]
struct Entry {
    token: i32,
    pos: i32,
    seq: i32,
    output: bool,
}

/// Decodes `entries` as one batch, and returns the logits of each entry that outputs them.
fn decode(context: &mut Context<'_>, entries: &[Entry]) -> Vec<Vec<f32>> {
    let mut batch = Batch::new(entries.len());
    for e in entries {
        batch
            .add_seq(Token(e.token), e.pos, e.seq, e.output)
            .expect("the batch has room");
    }
    context.decode(&batch).expect("decodes the batch");
    entries
        .iter()
        .enumerate()
        .filter(|(_, e)| e.output)
        .map(|(i, _)| {
            testing::logits(context, i32::try_from(i).expect("a short batch"))
                .expect("the decode computed")
                .expect("the entry has logits")
        })
        .collect()
}

/// `n` tokens of sequence `seq` from position `pos`, the last one outputting logits if `output`.
fn run(seq: i32, pos: i32, n: i32, output: bool) -> Vec<Entry> {
    (0..n)
        .map(|i| Entry {
            token: token(seq * 1000 + pos + i),
            pos: pos + i,
            seq,
            output: output && i == n - 1,
        })
        .collect()
}

/// A token id of the 128-token test vocabulary, fixed for each `i`.
fn token(i: i32) -> i32 {
    (i.wrapping_mul(73).wrapping_add(19)).rem_euclid(128)
}

/// The normalized mean squared error of `b` against `a`, as llama.cpp's architecture tests
/// compare a model split across devices with the same model on one; infinite when either side
/// holds a NaN or an infinity.
fn nmse(a: &[f32], b: &[f32]) -> f64 {
    assert_eq!(a.len(), b.len(), "the logit rows differ in length");
    let (mut diff, mut norm) = (0.0_f64, 0.0_f64);
    for (&x, &y) in a.iter().zip(b) {
        if !x.is_finite() || !y.is_finite() {
            return f64::INFINITY;
        }
        diff += f64::from(x - y).powi(2);
        norm += f64::from(x).powi(2);
    }
    diff / norm
}

/// The architecture tests' bound on a split's NMSE.
const NMSE_MAX: f64 = 1e-4;

/// Decodes the same steps on the whole model and the split one, and checks each step's logits.
fn assert_split_computes_whole(
    metadata: &Metadata,
    n_devices: usize,
    n_ctx: u32,
    steps: &[Vec<Entry>],
) {
    let whole = whole(metadata);
    let (_held, devices) = servers(n_devices);
    let split = split(metadata, &devices);
    let mut a = context(&whole, ContextParams::default(), n_ctx);
    let mut b = context(&split, ContextParams::default(), n_ctx);
    for (i, step) in steps.iter().enumerate() {
        let want = decode(&mut a, step);
        let got = decode(&mut b, step);
        assert_eq!(got.len(), want.len(), "step {i}: output count");
        for (w, g) in want.iter().zip(&got) {
            let e = nmse(w, g);
            assert!(
                e <= NMSE_MAX,
                "step {i}: the split's logits differ from the whole model's: NMSE {e:e}"
            );
        }
    }
    assert_eq!(
        testing::same_size_reallocations(&b),
        0,
        "a replacement graph must fit its reservation even when the node count stays the same"
    );
}

/// A prompt of 8 tokens of sequence 0, then 4 one-token decodes.
fn prompt_then_decodes() -> Vec<Vec<Entry>> {
    let mut steps = vec![run(0, 0, 8, true)];
    steps.extend((8..12).map(|pos| run(0, pos, 1, true)));
    steps
}

/// The hyperparameters every architecture test model shares, with a 128-token vocabulary.
fn base(architecture: &str, n_embd: u32, n_ff: u32, n_layer: u32) -> Metadata {
    Metadata::new(architecture)
        .test_vocabulary(128)
        .set("context_length", 256u32)
        .set("embedding_length", n_embd)
        .set("block_count", n_layer)
        .set("feed_forward_length", n_ff)
        .set("attention.layer_norm_epsilon", 1e-5_f32)
        .set("attention.layer_norm_rms_epsilon", 1e-5_f32)
}

/// Qwen3, whose 4 query heads share one K/V head.
fn qwen3() -> Metadata {
    base("qwen3", 256, 384, 2)
        .set("attention.head_count", 4u32)
        .set("attention.head_count_kv", 1u32)
}

/// Qwen3.5: a gated delta-net layer, then a full-attention layer.
fn qwen35() -> Metadata {
    base("qwen35", 256, 384, 2)
        .set("attention.head_count", 2u32)
        .set("attention.head_count_kv", 2u32)
        .set("full_attention_interval", 2u32)
        .set("rope.dimension_sections", vec![32u32, 32, 32, 32])
        .set("ssm.conv_kernel", 4u32)
        .set("ssm.inner_size", 256u32)
        .set("ssm.state_size", 128u32)
        .set("ssm.time_step_rank", 2u32)
        .set("ssm.group_count", 2u32)
}

/// Mistral Large 4: multi-head latent attention with an indexer, rotary embeddings on its first
/// two layers, a K/V cache the last two layers share, a scaled softmax, and two experts after a
/// dense first layer.
fn mistral_large4() -> Metadata {
    base("mistral-large4", 128, 192, 4)
        .set("attention.head_count", 6u32)
        .set("attention.head_count_kv", 1u32)
        .set("attention.key_length", 576u32)
        .set("attention.value_length", 512u32)
        .set("rope.dimension_count", 64u32)
        .set("attention.key_length_mla", 192u32)
        .set("attention.value_length_mla", 128u32)
        .set("attention.q_lora_rank", 512u32)
        .set("attention.kv_lora_rank", 512u32)
        .set("attention.indexer.head_count", 64u32)
        .set("attention.indexer.key_length", 128u32)
        .set("attention.indexer.top_k", 131_072u32)
        .set("attention.indexer.types", vec![1u32, 0, 1, 1])
        .set("attention.rope_pattern", vec![1u32, 1, 0, 0])
        .set("attention.kv_source_map", vec![0u32, 1, 2, 2])
        .set("final_logit_softcapping", 30.0_f32)
        .set("leading_dense_block_count", 1u32)
        .set("expert_count", 2u32)
        .set("expert_used_count", 2u32)
        .set("expert_shared_count", 1u32)
        .set("expert_feed_forward_length", 192u32)
        .set("expert_shared_feed_forward_length", 96u32)
        .set("expert_gating_func", 2u32)
}

/// The keys of a hyper-connected model with an indexer, compressed attention and per-layer
/// n-gram embeddings that `glm5-next` and `qwen4exp` share.
fn hyper_connected(metadata: Metadata) -> Metadata {
    metadata
        .set("leading_dense_block_count", 1u32)
        .set("full_attention_interval", 2u32)
        .set("attention.sliding_window", 32u32)
        .set("attention.sliding_window_pattern", 2u32)
        .set("attention.q_lora_rank", 512u32)
        .set("attention.kv_lora_rank", 512u32)
        .set("attention.indexer.head_count", 64u32)
        .set("attention.indexer.key_length", 128u32)
        .set("attention.indexer.top_k", 131_072u32)
        .set("attention.indexer.block_size", 4u32)
        .set("attention.indexer.kpool", 4u32)
        .set("attention.indexer.kpool_select_tail", true)
        .set("attention.indexer.local_blocks", 1u32)
        .set("attention.compress_ratios", vec![4u32, 4])
        .set("hyper_connection.count", 4u32)
        .set("hyper_connection.sinkhorn_iterations", 2u32)
        .set("hyper_connection.epsilon", 1e-6_f32)
        .set("hyper_connection.low_rank", 8u32)
        .set("ple.layers", vec![0u32])
        .set("ple.ngram_size", 3u32)
        .set("ple.heads_per_ngram", 2u32)
        .set("ple.conv_kernel", 4u32)
        .set("ple.eos_token_id", 0u32)
        .set("ple.layer_multipliers", vec![1u64, 3, 5])
        .set("ple.head_offsets", vec![0u64, 128, 256, 384])
        .set("ple.head_vocab_sizes", vec![128u64, 128, 128, 128])
        .set("expert_count", 2u32)
        .set("expert_used_count", 2u32)
        .set("expert_shared_count", 1u32)
        .set("expert_gating_func", 2u32)
        .set("ssm.conv_kernel", 4u32)
        .set("ssm.inner_size", 256u32)
        .set("ssm.state_size", 128u32)
        .set("ssm.group_count", 2u32)
        .set("kda.head_dim", 128u32)
        .set("kda.gate_lower_bound", -5.0_f32)
}

/// GLM-5.3's architecture: an MLA attention layer, then a KDA recurrent layer.
fn glm5_next() -> Metadata {
    hyper_connected(base("glm5-next", 128, 192, 2))
        .set("attention.head_count", 16u32)
        .set("attention.head_count_kv", vec![1u32, 0])
        .set("attention.key_length", 512u32)
        .set("attention.value_length", 512u32)
        .set("rope.dimension_count", 0u32)
        .set("rope.dimension_sections", vec![2u32, 2, 2, 2])
        .set("attention.key_length_mla", 192u32)
        .set("attention.value_length_mla", 128u32)
        .set("embedding_length_per_layer_input", 32u32)
        .set("expert_feed_forward_length", 192u32)
        .set("expert_shared_feed_forward_length", 96u32)
        .set("ssm.time_step_rank", 16u32)
}

/// Qwen3.8's architecture: a gated delta-net layer, then a full-attention layer.
fn qwen4exp() -> Metadata {
    hyper_connected(base("qwen4exp", 256, 384, 2))
        .set("attention.head_count", 2u32)
        .set("attention.head_count_kv", 2u32)
        .set("rope.dimension_sections", vec![32u32, 32, 32, 32])
        .set("embedding_length_per_layer_input", 64u32)
        .set("expert_feed_forward_length", 384u32)
        .set("expert_shared_feed_forward_length", 192u32)
        .set("ssm.time_step_rank", 2u32)
}

/// spiceai/llama.cpp's RPC protocol numbers its ops and commands its own way, so its major
/// version stays 100 or more above upstream's, and a server of another build refuses it. A
/// version in upstream's range fails this test's build.
#[test]
fn rpc_protocol_major_is_the_forks() {
    const {
        assert!(
            testing::RPC_PROTO_MAJOR >= 100,
            "the RPC protocol's major version is in upstream's range: a head and a server of \
             another build would connect"
        );
    }
}

/// The two sockets of the connection `_model` holds to the server on `port`: the client's, then
/// the server's. The model keeps both open, so they can be borrowed for as long as it lives.
#[cfg(any(target_os = "linux", target_os = "macos"))]
fn connection_to(_model: &Model, port: u16) -> [std::os::fd::BorrowedFd<'_>; 2] {
    use nix::sys::socket::{SockaddrIn, getpeername, getsockname};

    // `getsockname` and `getpeername` fail on a number that is no connected socket.
    let find = |local: Option<u16>, peer: u16| {
        let found: Vec<_> = (3..1024)
            .filter_map(|fd| {
                let ours = getsockname::<SockaddrIn>(fd).ok()?.port();
                let theirs = getpeername::<SockaddrIn>(fd).ok()?.port();
                (theirs == peer && local.is_none_or(|port| port == ours)).then_some((fd, ours))
            })
            .collect();
        let [found] = found[..] else {
            panic!("one socket from {local:?} to {peer}: {found:?}");
        };
        found
    };
    let (client, client_port) = find(None, port);
    let (server, _) = find(Some(port), client_port);
    // SAFETY: the ports identify both ends of the model's connection. The model closes the
    // client's when it is dropped, and the server closes its own after that.
    [client, server].map(|fd| unsafe { std::os::fd::BorrowedFd::borrow_raw(fd) })
}

/// A server whose host stops answering never closes its connection, so only keepalive ends the
/// wait for its reply: after 60 s idle, and 6 probes 10 s apart.
#[cfg(any(target_os = "linux", target_os = "macos"))]
#[test]
fn both_ends_of_a_split_s_connection_probe_a_silent_peer() {
    #[cfg(target_os = "macos")]
    use nix::sys::socket::sockopt::TcpKeepAlive as Idle;
    #[cfg(target_os = "linux")]
    use nix::sys::socket::sockopt::TcpKeepIdle as Idle;
    use nix::sys::socket::{getsockopt, sockopt};

    let (_held, devices) = servers(1);
    let model = split(&qwen3(), &devices);
    let endpoint = devices[0].description();
    let (_, port) = endpoint.rsplit_once(':').expect("an endpoint has a port");
    let ends = connection_to(&model, port.parse().expect("a port number"));
    for (end, socket) in ["client", "server"].into_iter().zip(&ends) {
        let keepalive = (
            getsockopt(socket, sockopt::KeepAlive).expect("reads SO_KEEPALIVE"),
            getsockopt(socket, Idle).expect("reads the idle time"),
            getsockopt(socket, sockopt::TcpKeepInterval).expect("reads the interval"),
            getsockopt(socket, sockopt::TcpKeepCount).expect("reads the probe count"),
        );
        assert_eq!(keepalive, (true, 60, 10, 6), "the {end}'s end");
    }
}

/// A one-token decode keeps the split of a K/V head one device holds whole, as it holds the only
/// head of a model with fewer K/V heads than devices: the one-token K (`[64, 1]`) moves to the
/// singleton dimension, where its K norm runs (spiceai/llama.cpp#44). On these models a split
/// over one device reaches that rule, and a split over two or three does not.
#[test]
fn kv_head_held_whole_decodes_one_token() {
    assert_split_computes_whole(&qwen3(), 1, 256, &prompt_then_decodes());
}

/// A recurrent state one device holds whole is gathered on the dimension it is split on: a
/// prompt's state copy (`s_copy`) gathers on dim 0, as the state's split was moved off it
/// (spiceai/llama.cpp#49).
#[test]
fn recurrent_state_held_whole_gathers() {
    assert_split_computes_whole(&qwen35(), 1, 256, &[run(0, 0, 8, true)]);
}

/// GLM-5.4 reuses two layers with separate window caches. Eight heads split unevenly
/// across three ranks. Distinct query and value widths catch mismatched projection slices.
#[test]
fn glm_loop_splits_three_ways() {
    let metadata = base("glm-loop", 256, 768, 5)
        .set("context_length", 512u32)
        .set("attention.head_count", 8u32)
        .set("attention.head_count_kv", 1u32)
        .set("attention.key_length", 576u32)
        .set("attention.value_length", 512u32)
        .set("rope.dimension_count", 64u32)
        .set("attention.key_length_mla", 192u32)
        .set("attention.value_length_mla", 128u32)
        .set("attention.q_lora_rank", 384u32)
        .set("attention.kv_lora_rank", 512u32)
        .set("attention.indexer.head_count", 32u32)
        .set("attention.indexer.key_length", 128u32)
        .set("attention.indexer.top_k", 8u32)
        .set("attention.indexer.types", vec![1u32, 0, 1, 0, 0])
        .set("attention.sliding_window", 4u32)
        .set("loop.start", 2u32)
        .set("loop.end", 4u32)
        .set("loop.count", 2u32)
        .set("leading_dense_block_count", 1u32)
        .set("expert_count", 5u32)
        .set("expert_used_count", 2u32)
        .set("expert_shared_count", 1u32)
        .set("expert_feed_forward_length", 512u32)
        .set("expert_gating_func", 2u32);
    // A single-token graph must adapt when the padded KV mask grows at token 257.
    let mut steps = prompt_then_decodes();
    steps.push(run(0, 12, 242, false));
    steps.extend((254..258).map(|pos| run(0, pos, 1, true)));
    assert_split_computes_whole(&metadata, 3, 512, &steps);
}

/// Mistral Large 4 splits by tensor (spiceai/llama.cpp#20).
#[test]
fn mistral_large4_splits() {
    assert_split_computes_whole(&mistral_large4(), 2, 256, &prompt_then_decodes());
}

/// Split three ways, Mistral Large 4 reads the rope part of each query head where it is, not
/// from where no value starts (spiceai/llama.cpp#39).
#[test]
fn mistral_large4_splits_three_ways() {
    assert_split_computes_whole(&mistral_large4(), 3, 256, &prompt_then_decodes());
}

/// Graphs `steps` reused after `warmup`, on a context of `params`.
fn graphs_reused(
    model: &Model,
    params: ContextParams,
    warmup: &[Vec<Entry>],
    steps: &[Vec<Entry>],
) -> i32 {
    let mut ctx = context(model, params, 256);
    for step in warmup {
        decode(&mut ctx, step);
    }
    let before = testing::graphs_reused(&ctx);
    for step in steps {
        decode(&mut ctx, step);
    }
    testing::graphs_reused(&ctx) - before
}

/// A tensor split keeps two graphs by default, one without outputs and one with them, so
/// decodes going between a prompt chunk and a one-token decode reuse both
/// (spiceai/llama.cpp#19, #44).
#[test]
fn tensor_split_reuses_two_graph_shapes() {
    let (_held, devices) = servers(2);
    let model = split(&qwen3(), &devices);
    // a chunk without outputs, then a one-token decode with one, six times over
    let steps: Vec<Vec<Entry>> = (0..6)
        .flat_map(|i| {
            let pos = 8 + 5 * i;
            [run(0, pos, 4, false), run(0, pos + 4, 1, true)]
        })
        .collect();
    let reused = graphs_reused(
        &model,
        ContextParams::default(),
        &[run(0, 0, 8, false)],
        &steps,
    );
    // the first of each shape builds its graph, every later one reuses it
    assert_eq!(
        reused,
        i32::try_from(steps.len()).expect("few steps") - 2,
        "decodes going between two shapes reuse their graphs"
    );
}

/// A `qwen4exp` tensor split keeps four graphs by default, one without outputs and three with
/// them, so decodes going between three shapes with outputs reuse each (spiceai/llama.cpp#44).
#[test]
fn qwen4exp_tensor_split_reuses_three_graph_shapes() {
    let (_held, devices) = servers(2);
    let model = split(&qwen4exp(), &devices);
    let params = ContextParams::default()
        .with_n_seq_max(2)
        .with_kv_unified(true);
    let warmup = [run(0, 0, 8, false), run(1, 0, 8, false)];
    let (mut p0, mut p1) = (8, 8);
    let mut steps = Vec::new();
    for _ in 0..4 {
        // one token of sequence 0; one token of each sequence; two of sequence 0, both outputs
        steps.push(run(0, p0, 1, true));
        p0 += 1;
        let mut both = run(0, p0, 1, true);
        both.extend(run(1, p1, 1, true));
        steps.push(both);
        p0 += 1;
        p1 += 1;
        let mut verify = run(0, p0, 2, true);
        verify[0].output = true;
        steps.push(verify);
        p0 += 2;
    }
    let reused = graphs_reused(&model, params, &warmup, &steps);
    assert_eq!(
        reused,
        i32::try_from(steps.len()).expect("few steps") - 3,
        "decodes going between three shapes with outputs reuse their graphs"
    );
}

/// A graph whose attention mask spans the whole cache, as GLM-5.3's MLA and indexer masks do, is
/// reused while flash attention over K/V rows is on, as it is with a unified cache: one-token
/// decodes after a prompt reuse their predecessor's graph (spiceai/llama.cpp#42).
#[test]
fn whole_cache_mask_graphs_reused_with_kv_rows() {
    let model = whole(&glm5_next());
    let params = ContextParams::default()
        .with_n_seq_max(2)
        .with_kv_unified(true);
    let steps: Vec<Vec<Entry>> = (12..18).map(|pos| run(0, pos, 1, true)).collect();
    let reused = graphs_reused(&model, params, &[run(0, 0, 12, false)], &steps);
    assert_eq!(
        reused,
        i32::try_from(steps.len()).expect("few steps") - 1,
        "one-token decodes reuse their predecessor's graph"
    );
}

/// Where `bf16_narrowing_load` finds the model it loads.
const NARROWING_MODEL: &str = "LLAMA_CPP_TEST_NARROWING_MODEL";

/// F32 weights whose every value is a BF16 value load at F32 on an RPC device unless
/// `LLAMA_NARROW_F32_TO_BF16=1` narrows them to BF16 (spiceai/llama.cpp#36, opt-in since #37),
/// as `LLAMA_KEEP_F32_WEIGHTS=1` keeps them. llama.cpp reads both variables once per process,
/// so each load runs in a process of its own.
#[test]
fn bf16_narrowing_is_opt_in() {
    let backend = Backend::get();
    let dir = tempfile::tempdir().expect("creates a directory");
    let path = dir.path().join("qwen3-bf16-values.gguf");
    let model = testing::random_model_of_bf16_values(backend, &qwen3(), SEED, &[])
        .expect("builds the model on the CPU");
    testing::save(&model, &path).expect("saves the model");
    drop(model);

    let unset = loaded_bytes(&path, &[]);
    let kept = loaded_bytes(&path, &[("LLAMA_KEEP_F32_WEIGHTS", "1")]);
    let narrowed = loaded_bytes(&path, &[("LLAMA_NARROW_F32_TO_BF16", "1")]);
    assert_eq!(
        unset, kept,
        "without LLAMA_NARROW_F32_TO_BF16 the weights load at F32, as LLAMA_KEEP_F32_WEIGHTS=1 \
         loads them"
    );
    assert!(
        narrowed < kept,
        "LLAMA_NARROW_F32_TO_BF16=1 narrows the weights: {narrowed} bytes, {kept} at F32"
    );
}

/// The bytes of the model at `path` loaded on an RPC device by a process of its own, with only
/// the narrowing variables in `env` set.
fn loaded_bytes(path: &std::path::Path, env: &[(&str, &str)]) -> u64 {
    let mut command = std::process::Command::new(std::env::current_exe().expect("this test"));
    command
        .args(["--exact", "split::bf16_narrowing_load", "--nocapture"])
        .env(NARROWING_MODEL, path)
        .env_remove("LLAMA_KEEP_F32_WEIGHTS")
        .env_remove("LLAMA_NARROW_F32_TO_BF16")
        .envs(env.iter().copied());
    let output = command.output().expect("runs the load");
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(
        output.status.success(),
        "the load failed: {}\n{stdout}\n{}",
        output.status,
        String::from_utf8_lossy(&output.stderr)
    );
    stdout
        .lines()
        .find_map(|line| line.strip_prefix("model bytes: "))
        .and_then(|bytes| bytes.trim().parse().ok())
        .unwrap_or_else(|| panic!("the load printed no size:\n{stdout}"))
}

/// Loads the model `bf16_narrowing_is_opt_in` saved on an RPC device, and prints its size, run
/// only by `bf16_narrowing_is_opt_in` in a process of its own. Without `NARROWING_MODEL` it does
/// nothing.
#[test]
fn bf16_narrowing_load() {
    let Some(path) = std::env::var_os(NARROWING_MODEL) else {
        return;
    };
    let backend = Backend::get();
    let device = testing::serve_cpu(backend).expect("serves the CPU over RPC");
    let params = llama_cpp::ModelParams::default().with_devices(vec![device]);
    let path = std::path::Path::new(&path);
    let model = Model::load(backend, path, &params).expect("loads the model");
    // llama.cpp reports a model's size as its file gives it, so the weights' size as loaded is
    // read back from the model saved again: a weight narrowed to BF16 is saved at BF16
    let saved = path.with_extension("loaded.gguf");
    testing::save(&model, &saved).expect("saves the loaded model");
    let bytes = std::fs::metadata(&saved).expect("the saved model").len();
    println!("model bytes: {bytes}");
}
