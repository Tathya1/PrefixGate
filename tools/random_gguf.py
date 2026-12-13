#!/usr/bin/env python3
"""Writes a llama-architecture GGUF with randomly initialised weights and a real tokenizer.

For benchmarking a gateway in front of real llama.cpp servers where downloading a trained model is not
possible (e.g. a sandbox without Hugging Face access). The weights are noise, so the text is noise, but
everything a router can observe is real: tokenization, prefill and decode cost for this model size,
llama-server's slot scheduling and its prompt (KV) cache reuse. Results from it must be labelled as such.

    pip install gguf numpy
    python3 tools/random_gguf.py --vocab llama.cpp/models/ggml-vocab-llama-spm.gguf --out rand-125m.gguf
"""
import argparse

import numpy as np
import gguf


def copy_tokenizer(src_path, w):
    reader = gguf.GGUFReader(src_path)
    copied = 0
    for name, field in reader.fields.items():
        if not name.startswith("tokenizer."):
            continue
        vtype = field.types[0]
        sub = field.types[1] if vtype == gguf.GGUFValueType.ARRAY else None
        w.add_key_value(name, field.contents(), vtype, sub)
        copied += 1
    if copied == 0:
        raise SystemExit(f"{src_path} has no tokenizer.* fields")


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--vocab", required=True, help="GGUF to take the tokenizer from (e.g. llama.cpp/models/ggml-vocab-llama-spm.gguf)")
    ap.add_argument("--out", required=True)
    ap.add_argument("--layers", type=int, default=12)
    ap.add_argument("--embd", type=int, default=768)
    ap.add_argument("--heads", type=int, default=12)
    ap.add_argument("--kv-heads", type=int, default=4)
    ap.add_argument("--ffn", type=int, default=2048)
    ap.add_argument("--ctx", type=int, default=8192)
    ap.add_argument("--seed", type=int, default=0)
    a = ap.parse_args()

    vocab_reader = gguf.GGUFReader(a.vocab)
    n_vocab = len(vocab_reader.fields["tokenizer.ggml.tokens"].contents())
    head_dim = a.embd // a.heads
    rng = np.random.default_rng(a.seed)

    def weight(rows, cols):  # numpy (rows, cols) == ggml ne[cols, rows]
        return (rng.standard_normal((rows, cols), dtype=np.float32) * 0.02).astype(np.float16)

    w = gguf.GGUFWriter(a.out, "llama")
    w.add_name("random-init llama (benchmark only, not a trained model)")
    w.add_context_length(a.ctx)
    w.add_embedding_length(a.embd)
    w.add_block_count(a.layers)
    w.add_feed_forward_length(a.ffn)
    w.add_head_count(a.heads)
    w.add_head_count_kv(a.kv_heads)
    w.add_layer_norm_rms_eps(1e-5)
    w.add_rope_dimension_count(head_dim)
    w.add_rope_freq_base(10000.0)
    w.add_vocab_size(n_vocab)
    w.add_file_type(gguf.LlamaFileType.MOSTLY_F16)
    copy_tokenizer(a.vocab, w)

    ones = np.ones(a.embd, dtype=np.float32)
    w.add_tensor("token_embd.weight", weight(n_vocab, a.embd))
    for i in range(a.layers):
        p = f"blk.{i}."
        w.add_tensor(p + "attn_norm.weight", ones)
        w.add_tensor(p + "attn_q.weight", weight(a.embd, a.embd))
        w.add_tensor(p + "attn_k.weight", weight(a.kv_heads * head_dim, a.embd))
        w.add_tensor(p + "attn_v.weight", weight(a.kv_heads * head_dim, a.embd))
        w.add_tensor(p + "attn_output.weight", weight(a.embd, a.embd))
        w.add_tensor(p + "ffn_norm.weight", ones)
        w.add_tensor(p + "ffn_gate.weight", weight(a.ffn, a.embd))
        w.add_tensor(p + "ffn_up.weight", weight(a.ffn, a.embd))
        w.add_tensor(p + "ffn_down.weight", weight(a.embd, a.ffn))
    w.add_tensor("output_norm.weight", ones)
    w.add_tensor("output.weight", weight(n_vocab, a.embd))

    w.write_header_to_file()
    w.write_kv_data_to_file()
    w.write_tensors_to_file()
    w.close()
    params = n_vocab * a.embd * 2 + a.layers * (2 * a.embd * a.embd + 2 * a.kv_heads * head_dim * a.embd + 3 * a.ffn * a.embd)
    print(f"wrote {a.out}: {params / 1e6:.0f}M parameters, vocab {n_vocab}, {a.layers} layers, d={a.embd}")


if __name__ == "__main__":
    main()
