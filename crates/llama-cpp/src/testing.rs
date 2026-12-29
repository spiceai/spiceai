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

//! For this crate's tests, not for Spice: tiny models of seeded random weights that llama.cpp
//! builds from GGUF metadata alone (`llama_model_init_from_user`), as its own architecture
//! tests build them, and this process's CPU served over RPC on loopback. Together they split a
//! model of any architecture llama.cpp knows across devices on any machine, with no model
//! file, which is what the tests of the fork's tensor-split patches need
//! (`docs/dev/fork_patches.md`).

use std::ffi::{CString, c_void};
use std::net::TcpListener;
use std::path::Path;
use std::ptr::NonNull;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use crate::rpc::Device;
use crate::{Backend, Context, Error, Model, Result, sys};

/// The RPC protocol's major version this build speaks; a server of another major refuses it.
pub const RPC_PROTO_MAJOR: u32 = sys::RPC_PROTO_MAJOR_VERSION;

/// `GGML_OP_CUSTOM` as an `rpc_tensor` carries it: the op whose params hold a function and a
/// userdata pointer of the process that built the graph.
pub const GGML_OP_CUSTOM: [u8; 4] = sys::ggml_op_GGML_OP_CUSTOM.to_le_bytes();

/// A GGUF metadata value.
#[derive(Debug, Clone)]
pub enum Value {
    U32(u32),
    I32(i32),
    U64(u64),
    F32(f32),
    Bool(bool),
    Str(String),
    U32s(Vec<u32>),
    I32s(Vec<i32>),
    U64s(Vec<u64>),
    F32s(Vec<f32>),
    Strs(Vec<String>),
}

impl From<u32> for Value {
    fn from(value: u32) -> Self {
        Self::U32(value)
    }
}
impl From<i32> for Value {
    fn from(value: i32) -> Self {
        Self::I32(value)
    }
}
impl From<u64> for Value {
    fn from(value: u64) -> Self {
        Self::U64(value)
    }
}
impl From<f32> for Value {
    fn from(value: f32) -> Self {
        Self::F32(value)
    }
}
impl From<bool> for Value {
    fn from(value: bool) -> Self {
        Self::Bool(value)
    }
}
impl From<&str> for Value {
    fn from(value: &str) -> Self {
        Self::Str(value.to_string())
    }
}
impl From<Vec<u32>> for Value {
    fn from(value: Vec<u32>) -> Self {
        Self::U32s(value)
    }
}
impl From<Vec<i32>> for Value {
    fn from(value: Vec<i32>) -> Self {
        Self::I32s(value)
    }
}
impl From<Vec<u64>> for Value {
    fn from(value: Vec<u64>) -> Self {
        Self::U64s(value)
    }
}
impl From<Vec<String>> for Value {
    fn from(value: Vec<String>) -> Self {
        Self::Strs(value)
    }
}
impl From<Vec<f32>> for Value {
    fn from(value: Vec<f32>) -> Self {
        Self::F32s(value)
    }
}

/// The GGUF metadata of a model: its architecture and hyperparameters, no tensors.
#[derive(Debug, Clone)]
pub struct Metadata {
    architecture: String,
    pairs: Vec<(String, Value)>,
}

impl Metadata {
    #[must_use]
    pub fn new(architecture: &str) -> Self {
        Self {
            architecture: architecture.to_string(),
            pairs: vec![(
                "general.architecture".to_string(),
                Value::Str(architecture.to_string()),
            )],
        }
    }

    /// Sets the architecture's key `key` (`block_count` sets `<architecture>.block_count`),
    /// replacing an earlier value.
    #[must_use]
    pub fn set(self, key: &str, value: impl Into<Value>) -> Self {
        let key = format!("{}.{key}", self.architecture);
        self.set_key(&key, value)
    }

    /// Sets `key` as written, such as `general.name`, replacing an earlier value.
    #[must_use]
    pub fn set_key(mut self, key: &str, value: impl Into<Value>) -> Self {
        let value = value.into();
        if let Some(pair) = self.pairs.iter_mut().find(|(k, _)| k == key) {
            pair.1 = value;
        } else {
            self.pairs.push((key.to_string(), value));
        }
        self
    }

    /// A vocabulary of `n_vocab` tokens that names token `i` `tok_i`, as llama.cpp's
    /// architecture tests give their models: the model's output rows have `n_vocab` logits.
    #[must_use]
    pub fn test_vocabulary(self, n_vocab: u32) -> Self {
        let tokens: Vec<String> = (0..n_vocab).map(|i| format!("tok_{i}")).collect();
        let scores = vec![0.0_f32; tokens.len()];
        self.set("vocab_size", n_vocab)
            .set_key("tokenizer.ggml.model", "test")
            .set_key("tokenizer.ggml.tokens", tokens)
            .set_key("tokenizer.ggml.scores", scores)
    }

    /// The value set for the architecture's key `key`.
    #[must_use]
    pub fn get(&self, key: &str) -> Option<&Value> {
        let key = format!("{}.{key}", self.architecture);
        self.pairs.iter().find(|(k, _)| *k == key).map(|(_, v)| v)
    }

    /// The metadata as llama.cpp's GGUF context, which the caller frees.
    fn to_gguf(&self) -> Result<Gguf> {
        // SAFETY: an empty context, freed by `Gguf`'s drop.
        let gguf = Gguf(
            NonNull::new(unsafe { sys::gguf_init_empty() }).ok_or_else(|| Error::LoadModel {
                path: self.architecture.clone(),
                reason: "llama.cpp could not create GGUF metadata".to_string(),
            })?,
        );
        let ctx = gguf.0.as_ptr();
        for (key, value) in &self.pairs {
            let c_key = CString::new(key.as_str()).map_err(|_| Error::LoadModel {
                path: self.architecture.clone(),
                reason: format!("the metadata key {key:?} holds a NUL"),
            })?;
            let key = c_key.as_ptr();
            // SAFETY: `ctx` is live, `key` is NUL-terminated, and each array's pointer and
            // length describe a live vector of the type named; gguf copies what it is given.
            unsafe {
                match value {
                    Value::U32(v) => sys::gguf_set_val_u32(ctx, key, *v),
                    Value::I32(v) => sys::gguf_set_val_i32(ctx, key, *v),
                    Value::U64(v) => sys::gguf_set_val_u64(ctx, key, *v),
                    Value::F32(v) => sys::gguf_set_val_f32(ctx, key, *v),
                    Value::Bool(v) => sys::gguf_set_val_bool(ctx, key, *v),
                    Value::Str(v) => {
                        let c_value = CString::new(v.as_str()).map_err(|_| Error::LoadModel {
                            path: self.architecture.clone(),
                            reason: format!("the metadata value {v:?} holds a NUL"),
                        })?;
                        sys::gguf_set_val_str(ctx, key, c_value.as_ptr());
                    }
                    Value::U32s(v) => sys::gguf_set_arr_data(
                        ctx,
                        key,
                        sys::gguf_type_GGUF_TYPE_UINT32,
                        v.as_ptr().cast(),
                        v.len(),
                    ),
                    Value::I32s(v) => sys::gguf_set_arr_data(
                        ctx,
                        key,
                        sys::gguf_type_GGUF_TYPE_INT32,
                        v.as_ptr().cast(),
                        v.len(),
                    ),
                    Value::U64s(v) => sys::gguf_set_arr_data(
                        ctx,
                        key,
                        sys::gguf_type_GGUF_TYPE_UINT64,
                        v.as_ptr().cast(),
                        v.len(),
                    ),
                    Value::F32s(v) => sys::gguf_set_arr_data(
                        ctx,
                        key,
                        sys::gguf_type_GGUF_TYPE_FLOAT32,
                        v.as_ptr().cast(),
                        v.len(),
                    ),
                    Value::Strs(v) => {
                        let owned = v
                            .iter()
                            .map(|s| CString::new(s.as_str()))
                            .collect::<Result<Vec<_>, _>>()
                            .map_err(|_| Error::LoadModel {
                                path: self.architecture.clone(),
                                reason: format!(
                                    "a value of the metadata key {c_key:?} holds a NUL"
                                ),
                            })?;
                        let mut ptrs: Vec<*const std::ffi::c_char> =
                            owned.iter().map(|s| s.as_ptr()).collect();
                        sys::gguf_set_arr_str(ctx, key, ptrs.as_mut_ptr(), ptrs.len());
                    }
                }
            }
        }
        Ok(gguf)
    }
}

/// A GGUF context this module created, freed on drop.
struct Gguf(NonNull<sys::gguf_context>);

impl Drop for Gguf {
    fn drop(&mut self) {
        // SAFETY: created by `gguf_init_empty` and freed once.
        unsafe { sys::gguf_free(self.0.as_ptr()) };
    }
}

/// What the fill callback needs, and whether it met a tensor it could not fill.
struct Fill {
    seed: u64,
    /// Round every value to a BF16 value, as a BF16 checkpoint stored at F32 holds.
    bf16_values: bool,
    unfilled: AtomicBool,
}

/// A model of `metadata`'s architecture whose every weight llama.cpp asks for is drawn from a
/// normal distribution (standard deviation 0.1) keyed on the tensor's name and `seed`, with the
/// adjustments llama.cpp's architecture tests make where a tensor's values must hold a property
/// (a negative state decay, a router bias that keeps its top-k). The same metadata and seed
/// give the same weights on any devices. Split by tensor across `devices`, even across one,
/// whose device then holds every split tensor whole; on this process's CPU alone when there are
/// none.
pub fn random_model(
    backend: &Backend,
    metadata: &Metadata,
    seed: u64,
    devices: &[Device],
) -> Result<Model> {
    build(backend, metadata, seed, false, devices)
}

/// [`random_model`], with every weight rounded to a BF16 value and kept at F32, as in a model
/// converted from a BF16 checkpoint to F32.
pub fn random_model_of_bf16_values(
    backend: &Backend,
    metadata: &Metadata,
    seed: u64,
    devices: &[Device],
) -> Result<Model> {
    build(backend, metadata, seed, true, devices)
}

fn build(
    backend: &Backend,
    metadata: &Metadata,
    seed: u64,
    bf16_values: bool,
    devices: &[Device],
) -> Result<Model> {
    let gguf = metadata.to_gguf()?;
    // SAFETY: default parameters, which the call below only reads.
    let mut params = unsafe { sys::llama_model_default_params() };
    let mut raw_devices: Vec<sys::ggml_backend_dev_t> = if devices.is_empty() {
        vec![cpu(backend).0]
    } else {
        params.split_mode = sys::llama_split_mode_LLAMA_SPLIT_MODE_TENSOR;
        devices.iter().map(|d| d.0).collect()
    };
    raw_devices.push(std::ptr::null_mut());
    params.devices = raw_devices.as_mut_ptr();
    let fill = Fill {
        seed,
        bf16_values,
        unfilled: AtomicBool::new(false),
    };
    crate::log::clear_last_error();
    // SAFETY: `gguf` and `fill` outlive the call, which reads the metadata, calls `fill_tensor`
    // with `fill` for each tensor it creates, and keeps neither; `raw_devices` is
    // null-terminated and outlives the call.
    let raw = unsafe {
        sys::llama_model_init_from_user(
            gguf.0.as_ptr(),
            Some(fill_tensor),
            std::ptr::from_ref(&fill).cast_mut().cast(),
            params,
        )
    };
    let raw = NonNull::new(raw).ok_or_else(|| Error::LoadModel {
        path: metadata.architecture.clone(),
        reason: crate::log::last_error(),
    })?;
    let model = Model::from_raw(raw);
    if fill.unfilled.load(Ordering::Relaxed) {
        return Err(Error::LoadModel {
            path: metadata.architecture.clone(),
            reason: "a tensor is of a type the test fill does not write".to_string(),
        });
    }
    Ok(model)
}

/// Fills one tensor of a model `random_model` builds. Never unwinds: llama.cpp calls it.
unsafe extern "C-unwind" fn fill_tensor(tensor: *mut sys::ggml_tensor, userdata: *mut c_void) {
    // SAFETY: `userdata` is the `Fill` `random_model` passed, alive for the call.
    let fill = unsafe { &*userdata.cast::<Fill>() };
    // SAFETY: llama.cpp passes a live tensor whose name is NUL-terminated.
    let (name, kind) = unsafe {
        (
            std::ffi::CStr::from_ptr((*tensor).name.as_ptr())
                .to_string_lossy()
                .into_owned(),
            (*tensor).type_,
        )
    };
    // SAFETY: a live tensor.
    let n = usize::try_from(unsafe { sys::ggml_nelements(tensor) }).unwrap_or(0);
    let mut values = values(&name, n, fill.seed);
    if fill.bf16_values {
        for v in &mut values {
            *v = f32::from_bits(v.to_bits() & 0xffff_0000);
        }
    }
    // SAFETY: a live tensor, whose bytes `ggml_nbytes` gives; each buffer written holds that
    // many bytes for its type.
    unsafe {
        let nbytes = sys::ggml_nbytes(tensor);
        if kind == sys::ggml_type_GGML_TYPE_F32 {
            sys::ggml_backend_tensor_set(tensor, values.as_ptr().cast(), 0, nbytes);
        } else if kind == sys::ggml_type_GGML_TYPE_F16 {
            let mut half = vec![0u16; n];
            sys::ggml_fp32_to_fp16_row(
                values.as_ptr(),
                half.as_mut_ptr(),
                i64::try_from(n).unwrap_or(0),
            );
            sys::ggml_backend_tensor_set(tensor, half.as_ptr().cast(), 0, nbytes);
        } else {
            fill.unfilled.store(true, Ordering::Relaxed);
        }
    }
}

/// `n` values for the tensor `name`, as llama.cpp's architecture tests fill it: the first
/// rule whose pattern the name holds applies.
fn values(name: &str, n: usize, seed: u64) -> Vec<f32> {
    if name.contains("ssm_a") {
        // a state decay is negative
        return normal(name, n, seed)
            .into_iter()
            .map(|v| -v.abs())
            .collect();
    }
    if let Some(at) = name.find("_resid_") {
        // a norm-preserving residual gate holds alpha^2 + beta^2 == 1, both from one draw
        let beta = name[at..].starts_with("_resid_beta");
        return normal(&name[..at], n, seed)
            .into_iter()
            .map(|v| {
                let b = 1.0 / (1.0 + (-v).exp());
                if beta { b } else { (1.0 - b * b).sqrt() }
            })
            .collect();
    }
    if name.contains("exp_probs_b") {
        // a ramp, so that noise between backends cannot reorder the router's top-k
        #[expect(clippy::cast_precision_loss, reason = "a small tensor's indices")]
        return (0..n).map(|i| 2.0 * i as f32).collect();
    }
    if name.contains("ffn.act") {
        // an activation scale divides, so it stays away from 0
        return normal(name, n, seed)
            .into_iter()
            .map(|v| (1.0 + v.abs()).copysign(v))
            .collect();
    }
    if name.contains("rope_freqs") || name.contains("rope_factors") {
        // RoPE factors divide the frequencies, so they stay at 1 or more
        return normal(name, n, seed)
            .into_iter()
            .map(|v| 1.0 + v.abs())
            .collect();
    }
    normal(name, n, seed)
}

/// `n` normal draws (standard deviation 0.1) keyed on `key` and `seed`.
fn normal(key: &str, n: usize, seed: u64) -> Vec<f32> {
    // FNV-1a of the key, mixed with the seed, starts a SplitMix64 stream
    let mut state = key.bytes().fold(0xcbf2_9ce4_8422_2325_u64, |h, b| {
        (h ^ u64::from(b)).wrapping_mul(0x0100_0000_01b3)
    }) ^ seed.wrapping_mul(0x9e37_79b9_7f4a_7c15);
    let mut next = || {
        state = state.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = state;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        z ^ (z >> 31)
    };
    let mut out = Vec::with_capacity(n + 1);
    while out.len() < n {
        // Box-Muller: two uniforms in (0, 1] give two normals
        #[expect(clippy::cast_precision_loss, reason = "53 bits of a uniform draw")]
        let (u1, u2) = (
            ((next() >> 11) as f64 + 1.0) / (1u64 << 53) as f64,
            ((next() >> 11) as f64 + 1.0) / (1u64 << 53) as f64,
        );
        let r = (-2.0 * u1.ln()).sqrt() * 0.1;
        let theta = std::f64::consts::TAU * u2;
        #[expect(clippy::cast_possible_truncation, reason = "a weight is an F32")]
        out.extend([(r * theta.cos()) as f32, (r * theta.sin()) as f32]);
    }
    out.truncate(n);
    out
}

/// This process's CPU device.
#[must_use]
pub fn cpu(_backend: &Backend) -> Device {
    // SAFETY: the registry's CPU device, which lives for the process.
    Device(unsafe {
        sys::ggml_backend_dev_by_type(sys::ggml_backend_dev_type_GGML_BACKEND_DEVICE_TYPE_CPU)
    })
}

/// Serves this process's CPU over RPC on a loopback port of its own, on a thread that lives
/// for the process, and returns the device that reaches it, as another node's device is
/// reached. Each call starts another server, so a test splits across as many of them as it
/// starts.
pub fn serve_cpu(backend: &'static Backend) -> Result<Device> {
    let port = TcpListener::bind("127.0.0.1:0")
        .and_then(|listener| listener.local_addr())
        .map_err(|e| Error::RpcServe {
            endpoint: "127.0.0.1:0".to_string(),
            reason: e.to_string(),
        })?
        .port();
    let endpoint = format!("127.0.0.1:{port}");
    let cpu = cpu(backend);
    let served = endpoint.clone();
    std::thread::Builder::new()
        .name(format!("rpc-cpu-{port}"))
        .spawn(move || crate::rpc::serve(backend, &served, &[cpu], None, 2))
        .map_err(|e| Error::RpcServe {
            endpoint: endpoint.clone(),
            reason: e.to_string(),
        })?;
    // until the server listens, a connect fails, and llama.cpp keeps no failed connection
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        match crate::rpc::connect(backend, &endpoint) {
            Ok(devices) => {
                return devices
                    .into_iter()
                    .next()
                    .ok_or(Error::RpcConnect { endpoint });
            }
            Err(e) if Instant::now() > deadline => return Err(e),
            Err(_) => std::thread::sleep(Duration::from_millis(10)),
        }
    }
}

/// The logits of output row `index` of the context's last decode.
pub fn logits(context: &Context<'_>, index: i32) -> Result<Option<Vec<f32>>> {
    Ok(context.logits(index)?.map(<[f32]>::to_vec))
}

/// How many decodes the context has run on a graph it reused rather than built.
#[must_use]
pub fn graphs_reused(context: &Context<'_>) -> i32 {
    // SAFETY: a live context.
    unsafe { sys::llama_perf_context(context.as_ptr()) }.n_reused
}

/// Number of times a graph outgrew its reservation with an unchanged node count.
#[must_use]
pub fn same_size_reallocations(context: &Context<'_>) -> i32 {
    // SAFETY: a live context.
    unsafe { sys::llama_perf_context(context.as_ptr()) }.n_reallocs_same
}

/// Writes the model, its metadata and weights, as a GGUF file at `path`.
pub fn save(model: &Model, path: &Path) -> Result<()> {
    let c_path =
        CString::new(path.as_os_str().as_encoded_bytes()).map_err(|e| Error::ModelPath {
            path: path.display().to_string(),
            source: e,
        })?;
    // SAFETY: a live model and a NUL-terminated path, both outliving the call.
    unsafe { sys::llama_model_save_to_file(model.as_ptr(), c_path.as_ptr()) };
    Ok(())
}
