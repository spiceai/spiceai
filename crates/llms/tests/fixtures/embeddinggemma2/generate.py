"""Recreate the tiny CPU reference with transformers 5.27.1 and torch 2.14.1."""
import json
from pathlib import Path

import torch
from safetensors.torch import save_file
from tokenizers import Tokenizer, models, pre_tokenizers, processors
from transformers.models.embedding_gemma2.configuration_embedding_gemma2 import EmbeddingGemma2TextConfig
from transformers.models.embedding_gemma2.modeling_embedding_gemma2 import EmbeddingGemma2TextModel

torch.manual_seed(17906)
torch.set_num_threads(1)
vocab = {word: i for i, word in enumerate("<pad> <eos> <bos> <unk> red blue green yellow".split())}
tok = Tokenizer(models.WordLevel(vocab, unk_token="<unk>"))
tok.pre_tokenizer = pre_tokenizers.Whitespace()
tok.post_processor = processors.TemplateProcessing(single="<bos> $A <eos>", special_tokens=[("<bos>", 2), ("<eos>", 1)])
tok.save("tokenizer.json")
cfg = EmbeddingGemma2TextConfig(
    vocab_size=8, hidden_size=8, hidden_size_per_layer_input=6, intermediate_size=16,
    head_dim=4, num_attention_heads=4, num_key_value_heads=2, num_hidden_layers=2,
    layer_types=["sliding_attention", "full_attention"], global_head_dim=8,
    num_global_key_value_heads=1, sliding_window=2, max_position_embeddings=512,
    embedding_dim=12,
)
cfg._attn_implementation = "eager"
model = EmbeddingGemma2TextModel(cfg).eval()
with torch.no_grad():
    # Distinct norm weights expose projection and normalization mixups.
    for name, param in model.named_parameters():
        if "norm.weight" in name:
            param.uniform_(0.75, 1.25)
    model.layers[0].layer_scalar.fill_(0.85)
    model.layers[1].layer_scalar.fill_(1.2)
save_file({"language_model." + k: v for k, v in model.state_dict().items()}, "model.safetensors")
config = {"model_type": "embedding_gemma2", "architectures": ["EmbeddingGemma2Model"], "text_config": cfg.to_dict()}
Path("config.json").write_text(json.dumps(config, indent=2, sort_keys=True)+"\n")
rows = []
with torch.no_grad():
    for text in ["red blue green yellow red", "blue", "red blue green yellow"]:
        ids = torch.tensor([tok.encode(text).ids])
        hidden = model(input_ids=ids).last_hidden_state
        vector = torch.nn.functional.normalize(hidden.float().mean(1), dim=-1)
        rows.append({"text": text, "ids": ids[0].tolist(), "vector": vector[0].tolist()})
Path("reference.json").write_text(json.dumps(rows, indent=2)+"\n")
# Mix tokens across a tile boundary and clip raw IDs from either end.
with torch.no_grad():
    long_input = [2] + [4, 5, 6, 7] * 80 + [1]
    cases = [long_input, rows[0]["ids"][1:], rows[0]["ids"][:-1]]
    vectors = []
    for ids in cases:
        hidden = model(input_ids=torch.tensor([ids])).last_hidden_state
        vectors.append(torch.nn.functional.normalize(hidden.float().mean(1), dim=-1)[0].tolist())
Path("token_vectors.json").write_text(json.dumps(vectors, indent=2) + "\n")
