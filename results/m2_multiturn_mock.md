# Benchmark: m2_multiturn_mock

Medians of 3 runs. 4 mock replicas, 32 concurrent users, 3 conversations x 6 turns each, 4 shared system prompts. Mock model: prefill 62.5 us/uncached char, TPOT 30 ms, prefix cache 1000 blocks x 64 chars per replica.

| Policy | TTFT p50 (ms) | TTFT p90 (ms) | TTFT p99 (ms) | p99 range over runs (ms) | Mean TTFT (ms) | Prompt cache hit | Req/s |
|---|---|---|---|---|---|---|---|
| round_robin | 487.9 | 1168.0 | 1560.6 | 1446.2-1892.3 | 586.5 | 61.6% | 25.44 |
| least_inflight | 506.9 | 937.8 | 1178.9 | 1160.5-1563.0 | 562.5 | 61.3% | 25.6 |
| p2c | 545.3 | 955.2 | 1366.1 | 1269.7-1419.1 | 575.3 | 61.2% | 25.2 |
| cache_aware | 122.0 | 291.0 | 445.7 | 439.3-1114.6 | 150.8 | 83.7% | 37.64 |

cache_aware vs round_robin: TTFT p50 -75.0%, p99 -71.4% (negative = faster).
