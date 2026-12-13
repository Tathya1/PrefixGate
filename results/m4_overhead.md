# Gateway overhead: m4_overhead

Fixed-latency upstream (20 ms, non-streaming, 1 token). 10 s per cell after 2 s warm-up, keep-alive clients. Overhead = target minus direct at the same concurrency.

| Concurrency | Target | p50 (ms) | p99 (ms) | p50 overhead (ms) | p99 overhead (ms) | Req/s | Errors |
|---|---|---|---|---|---|---|---|
| 1 | direct | 21.1 | 22.75 | - | - | 47.1 | 0 |
| 1 | prefixgate | 21.13 | 24.36 | +0.03 | +1.61 | 47.0 | 0 |
| 1 | prefixgate+ | 21.4 | 24.62 | +0.30 | +1.87 | 46.1 | 0 |
| 1 | litellm | 44.54 | 73.12 | +23.44 | +50.37 | 21.7 | 0 |
| 4 | direct | 22.13 | 25.06 | - | - | 179.6 | 0 |
| 4 | prefixgate | 21.59 | 24.36 | -0.54 | -0.70 | 183.6 | 0 |
| 4 | prefixgate+ | 21.97 | 25.54 | -0.16 | +0.48 | 180.0 | 0 |
| 4 | litellm | 81.9 | 114.96 | +59.77 | +89.90 | 46.4 | 0 |
| 16 | direct | 21.8 | 26.36 | - | - | 721.8 | 0 |
| 16 | prefixgate | 21.68 | 25.77 | -0.12 | -0.59 | 728.7 | 0 |
| 16 | prefixgate+ | 22.29 | 26.19 | +0.49 | -0.17 | 708.8 | 0 |
| 16 | litellm | 197.66 | 280.5 | +175.86 | +254.14 | 76.8 | 0 |
