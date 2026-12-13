# Benchmark: m4_llamacpp_gpu

Medians of 3 runs. 4 real replicas, each restarted (cold cache) before every run with `/home2/tathya.vaghasia/llama.cpp/build-cuda/bin/llama-server -m /scratch/tathya.vaghasia/prefixgate-models/qwen2.5-1.5b-instruct-q4_k_m.gguf --port {port} -ngl 99 -c 32768 -np 8`. 32 concurrent users, 3 conversations x 6 turns each, 4 shared system prompts.

Real llama.cpp server (b13235, commit 6790357, built from source with CUDA 12.6 for sm_75) on the IIIT Hyderabad Ada cluster: all 4 replicas share ONE NVIDIA GeForce RTX 2080 Ti (11 GB), so they contend for the same GPU and are not independent machines. Model: qwen2.5-1.5b-instruct-q4_k_m.gguf (Qwen/Qwen2.5-1.5B-Instruct-GGUF, trained weights, Q4_K_M quantisation), run with -ngl 99 (offload all layers; llama-server at default verbosity does not log the offloaded-layer count, and 4 replicas used 8.3 of 11 GB of GPU memory, see m4_llamacpp_gpu_env.txt). The gateway, replicas and load generator ran on the same node (16 CPU cores allocated). cache_aware@balance-abs=8: threshold set to the replica slot count (-np 8), chosen from -np, not swept.

| Policy | TTFT p50 (ms) | TTFT p90 (ms) | TTFT p99 (ms) | p99 range over runs (ms) | Mean TTFT (ms) | Prompt cache hit | Req/s |
|---|---|---|---|---|---|---|---|
| round_robin | 343.6 | 719.5 | 1414.0 | 1407.4-1426.1 | 414.7 | 58.7% | 18.45 |
| least_inflight | 508.1 | 1001.7 | 1461.5 | 1428.0-1466.2 | 565.9 | 63.6% | 18.45 |
| p2c | 449.4 | 984.0 | 1436.4 | 1394.8-1445.8 | 528.9 | 62.2% | 17.18 |
| cache_aware | 281.2 | 575.9 | 1412.7 | 1387.8-1618.8 | 347.5 | 81.3% | 21.86 |
| cache_aware@balance-abs=8 | 309.3 | 590.0 | 1392.7 | 1340.2-1406.9 | 366.1 | 80.3% | 21.84 |

cache_aware vs round_robin: TTFT p50 -18.2%, p99 -0.1% (negative = faster).

## Notes

- Slurm job 128816 on gnode060: 1 GPU, 16 CPU cores, 48 GB RAM. 18 min 10 s elapsed (about 0.3
  GPU-hours) for the smoke test plus 15 runs. Every run completed 576 requests with 0 errors.
- Setup record: `m4_llamacpp_gpu_env.txt` (commits, driver, model SHA-256, GPU memory with all 4
  replicas loaded). Replica log from the smoke test: `m4_llamacpp_gpu_replica1_smoke.log`. It shows
  `n_slots = 8, n_ctx_slot = 4096, kv_unified = 'false'`, so each slot has its own 4096-token context.
  It also shows that each replica started 20 CPU threads: llama.cpp counts the node's cores, not the 16
  allocated to the job.
- p99 is about 1.4 s for every policy. One likely cause is the start of each run, when all 32 users
  send their first (uncached) request at once to 4 replicas on one GPU. That is not verified:
  `tools/bench.py` does not record per-request timestamps.
- The gateway's prefix index used its default capacity (1,000 blocks x 64 chars per replica), not
  sized to the replicas' KV cache.
