# GPU benchmark on Ada (IIIT Hyderabad HPC)

Scripts for the real-GPU llama.cpp benchmark (`results/m4_llamacpp_gpu.*`). Settings live in
[`env.sh`](env.sh).

```bash
# on the login node (has direct internet, no proxy needed)
git clone https://github.com/Tathya1/PrefixGate ~/PrefixGate && cd ~/PrefixGate
bash bench/ada/setup_login.sh          # clone llama.cpp at the pinned tag, download + verify the model to /share1
sbatch bench/ada/build.sbatch          # build PrefixGate (ctest must pass) and llama.cpp with CUDA; no GPU used
sbatch bench/ada/bench.sbatch          # 1 GPU: smoke test, then 5 policies x 3 runs
```

What these scripts rely on. All of it was checked on the cluster on 2026-12-13. The
[wiki](https://hpc.iiit.ac.in/wiki/) still describes the old `u18` modules and partitions.

- Slurm account `irel` (QoS `normal`), partition `u22` (Ubuntu 22.04 compute nodes), RTX 2080 Ti nodes
  selected with `--constraint=2080ti`. `u22-cpu` is not open to `irel`, so the build job runs on a `u22`
  node without requesting a GPU.
- Modules `u22/cmake/3.31.7` and `u22/cuda/12.6`. The node driver (580) supports CUDA 13.0 and below. The
  login node runs Rocky Linux 9, so binaries are built on a compute node.
- `/share1` is mounted on the login node only. The benchmark job stages the model from the same pinned
  Hugging Face revision into node-local `/scratch`, which is purged after 7 days, and checks it against the
  same SHA-256. Compute nodes also have direct internet.
- The benchmark job refuses to run unless `build.sbatch` recorded a passing `ctest` (exit code 0, both
  the unit and integration suites registered) for the current code revision.

## Log

- 2026-12-13, build job 128813 (gnode011, Ubuntu 22.04, GCC 11.4, CUDA 12.6): `ctest` 2/2 passed (exit
  code 0) at code revision `57ea4dd`. llama.cpp `b13235` (commit `6790357`) built with `GGML_CUDA=ON` for
  sm_75. The first build attempt (job 128807) failed: GCC 11 raised a false `-Wmaybe-uninitialized` on
  `std::optional` in `gateway.cpp`, and `-Werror` stopped the build. CI only runs GCC 13; fixed in `57ea4dd`.
  The llama.cpp build could not download its prebuilt web-UI assets (HTTP error). The benchmark does not
  use the web UI.
- 2026-12-13, benchmark job 128816 (gnode060, RTX 2080 Ti, driver 570.211.01): smoke test passed. All 4
  replicas loaded on the GPU used 8.3 of 11 GB, and the model answered coherently. Then 5 policies x 3
  runs, 576 requests each, 0 errors. 18 min 10 s elapsed (about 0.3 GPU-hours). Results are in
  `results/m4_llamacpp_gpu.*`. llama-server's default log level does not print the offloaded-layer
  count, so GPU offload is evidenced by `-ngl 99` and the memory use, not by a log line.
