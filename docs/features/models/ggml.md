# Serve a GGML Llama model

Spice can load a legacy Llama checkpoint in GGML, GGMF v1, or GGJT v1–3 format with the `.ggml` extension. Use a build of `spiced` with models enabled.

## Local files

Put the checkpoint and its matching `tokenizer_config.json` in a directory. The configuration must include the model's chat template. Include the original `config.json`, `tokenizer.json`, and `generation_config.json` when available.

```yaml
version: v1
kind: Spicepod
name: local-llama
models:
  - from: file:models/llama/
    name: llama
```

For a split checkpoint, keep the numbered parts next to the base file, for example `model.ggml`, `model.ggml.1`, and `model.ggml.2`. Spice reads the part count from the embedding dimensions. Name only the base file.

To select one checkpoint from a directory with several, name it directly and list its companion files under `files`.

```yaml
models:
  - from: file:models/llama/model-q4_0.ggml
    name: llama
    files:
      - path: models/llama/tokenizer_config.json
      - path: models/llama/tokenizer.json
      - path: models/llama/config.json
```

GGML contains vocabulary entries but no chat template. If you don't have a template file, set `params.chat_template` to the Jinja template used to train the model. Spice uses the embedded Llama vocabulary unless you supply `tokenizer.json`. Original unversioned GGML omits merge scores. Supply the matching tokenizer for these models to preserve the original merge order. If Spice reports ambiguous merge scores, add the model’s original `tokenizer.json` alongside its weights or list it under `files`.

GGML also omits the context length and RMS normalization epsilon. Supply the original `config.json` to set `max_position_embeddings`, `rms_norm_eps`, and `rope_theta`. Without them, Spice uses 2,048 tokens and `1e-6` for formats before GGJT v3, 4,096 tokens and `1e-5` for GGJT v3, and a RoPE base of 10,000. A Llama 1 model packaged in GGJT v3 may need the earlier values. For models that require `rope_scaling`, use a GGUF checkpoint that includes the scaling metadata. Spice rejects this configuration for GGML to avoid changing token positions.

## Hugging Face

Spice automatically selects a single GGML checkpoint in a repository that has no GGUF or safetensors weights. When the repository offers several formats or quantizations, select the exact path. Spice looks for numbered parts beside the base file and for companion files beside it first, then at the repository root.

```yaml
models:
  - from: huggingface:huggingface.co/organization/repository
    name: llama
    files:
      - path: legacy/model-q4_0.ggml
```

## Chat completions

Start Spice with the Spicepod, then send a request to the model by name. Set `stream` to `true` to receive server-sent events.

```sh
curl http://localhost:8090/v1/chat/completions \
  -H 'Content-Type: application/json' \
  -d '{"model":"llama","messages":[{"role":"user","content":"Hello"}],"stream":false}'
```

Each load needs temporary disk space for a GGUF copy. Compatible quantized blocks keep their original representation. Older block layouts expand to four bytes per value. Spice removes the temporary file after loading and leaves the original checkpoint unchanged.
