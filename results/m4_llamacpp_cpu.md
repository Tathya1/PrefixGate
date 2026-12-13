# Benchmark: m4_llamacpp_cpu

Medians of 3 runs. 2 real replicas, each restarted (cold cache) before every run with `llama-server -m rand-125m.gguf --port {port} -c 16384 -np 4 -t 1 --chat-template chatml`. 8 concurrent users, 2 conversations x 4 turns each, 4 shared system prompts.

Real llama.cpp server (llama-server built from source at commit f5a555c, CPU, 1 thread per replica on a 2-vCPU VM shared with the gateway and load generator). Model: a 125M-parameter llama-architecture GGUF with randomly initialised weights and the real LLaMA SentencePiece tokenizer (tools/random_gguf.py), because the benchmark VM could not download trained weights. Generated text is noise; tokenization, prefill/decode cost and llama-server's slot and prompt-cache behaviour are real.

| Policy | TTFT p50 (ms) | TTFT p90 (ms) | TTFT p99 (ms) | p99 range over runs (ms) | Mean TTFT (ms) | Prompt cache hit | Req/s |
|---|---|---|---|---|---|---|---|
| round_robin | 1785.9 | 5731.0 | 7670.3 | 6242.4-8894.5 | 2634.7 | 61.7% | 1.55 |
| least_inflight | 2090.7 | 4880.4 | 6346.3 | 6060.1-7257.1 | 2617.5 | 68.5% | 1.84 |
| p2c | 1883.7 | 3819.1 | 5418.1 | 5223.8-7166.9 | 2088.6 | 69.5% | 2.21 |
| cache_aware | 1979.8 | 5129.4 | 7170.6 | 6647.0-7667.9 | 2610.4 | 71.9% | 1.59 |
| cache_aware@balance-abs=2 | 1550.2 | 3359.0 | 5971.9 | 5512.2-6389.8 | 1928.6 | 69.6% | 2.31 |
| cache_aware@balance-abs=4 | 1424.0 | 3664.3 | 5150.1 | 5076.0-6515.2 | 1796.2 | 72.3% | 2.25 |

cache_aware vs round_robin: TTFT p50 +10.9%, p99 -6.5% (negative = faster).
