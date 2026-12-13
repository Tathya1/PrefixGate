#!/bin/bash
# GPU benchmark: 4 llama-server replicas sharing ONE GPU, behind PrefixGate, once per routing policy.
#   cd ~/PrefixGate && sbatch bench/ada/bench.sbatch
# Needs a passing build from bench/ada/build.sbatch (it refuses to run otherwise).
#SBATCH --job-name=pg-bench-gpu
#SBATCH --account=irel
#SBATCH --partition=u22
#SBATCH --gres=gpu:1
#SBATCH --constraint=2080ti
#SBATCH --ntasks=1
#SBATCH --cpus-per-task=16
#SBATCH --mem-per-cpu=3000M
#SBATCH --time=01:30:00
#SBATCH --output=pg-bench-gpu-%j.log
set -euo pipefail
source "${PG_SRC:-$HOME/PrefixGate}/bench/ada/env.sh"
module load $PG_MODULES   # llama-server links the CUDA runtime from the module at run time

NAME=${PG_BENCH_NAME:-m4_llamacpp_gpu}
REPLICAS=4
SLOTS=8                   # -np; the cache_aware imbalance threshold below is set equal to it (not swept)
SERVER="$LLAMA_BUILD/bin/llama-server"
MODEL="$MODEL_SCRATCH_DIR/$MODEL_FILE"
UPSTREAM_CMD="$SERVER -m $MODEL --port {port} -ngl 99 -c 32768 -np $SLOTS"
ENV_OUT="$PG_SRC/results/${NAME}_env.txt"

# --- Gate: only benchmark a build whose ctest passed for the current code ----------------------------
if [[ ! -f $PG_BUILD/CTEST_PASSED || $(cat "$PG_BUILD/CTEST_PASSED") != "$(pg_code_rev)" ]]; then
  echo "no passing ctest run recorded for code revision $(pg_code_rev); run build.sbatch first" >&2
  exit 1
fi
[[ -x $SERVER ]] || { echo "missing $SERVER; run build.sbatch first" >&2; exit 1; }

# --- Stage the model on the node's local disk (/share1 is not mounted on compute nodes) --------------
fetch_model "$MODEL_SCRATCH_DIR"

# --- Record the setup -----------------------------------------------------------------------------
{
  echo "date: $(date -Is)"
  echo "slurm job: ${SLURM_JOB_ID:-none}  node: $(hostname)  $(grep PRETTY_NAME /etc/os-release)"
  echo "cpus: ${SLURM_CPUS_PER_TASK:-?}  mem: $(( ${SLURM_CPUS_PER_TASK:-0} * 3000 )) MB"
  echo "gpu: $(nvidia-smi --query-gpu=name,memory.total,driver_version --format=csv,noheader)  (CUDA_VISIBLE_DEVICES=${CUDA_VISIBLE_DEVICES:-unset})"
  echo "cuda module: $PG_MODULES"
  echo "prefixgate: $(git -C "$PG_SRC" rev-parse HEAD) (ctest passed for code revision $(cat "$PG_BUILD/CTEST_PASSED"))"
  echo "llama.cpp: $(git -C "$LLAMA_SRC" rev-parse HEAD) ($LLAMA_REF)"
  echo "llama-server --version: $("$SERVER" --version 2>&1 | grep -E 'version|built' | tr '\n' ' ')"
  echo "model: $MODEL_REPO@$MODEL_REV/$MODEL_FILE sha256=$MODEL_SHA256"
  echo "upstream cmd: $UPSTREAM_CMD"
  echo "python3: $(command -v python3) $(python3 --version 2>&1)"
} | tee "$ENV_OUT"

# --- Smoke test: all replicas fit on the GPU, layers are offloaded, the model answers sensibly --------
smoke_dir=$(mktemp -d)
pids=()
cleanup() { for p in "${pids[@]:-}"; do kill "$p" 2>/dev/null || true; done; wait 2>/dev/null || true; }
trap cleanup EXIT
for i in $(seq 1 $REPLICAS); do
  port=$((18000 + i))
  ${UPSTREAM_CMD//\{port\}/$port} > "$smoke_dir/replica$i.log" 2>&1 &
  pids+=($!)
done
for i in $(seq 1 $REPLICAS); do
  port=$((18000 + i))
  for _ in $(seq 1 240); do
    curl -fs "http://127.0.0.1:$port/health" > /dev/null && break
    kill -0 "${pids[$((i-1))]}" 2>/dev/null || { echo "replica $i exited during startup:" >&2; tail -40 "$smoke_dir/replica$i.log" >&2; exit 1; }
    sleep 0.5
  done
done
{
  echo
  echo "--- smoke test (all $REPLICAS replicas loaded at once) ---"
  echo "GPU memory used with $REPLICAS replicas loaded: $(nvidia-smi --query-gpu=memory.used,memory.total --format=csv,noheader)"
  grep -hE 'offloaded [0-9]+/[0-9]+ layers|n_ctx_seq|n_ctx_slot|n_slots|CUDA0 KV buffer size|CUDA0 model buffer size|flash_attn|kv_unified|cache_ram|prompt cache' "$smoke_dir/replica1.log" | sed 's/^/replica1: /' | head -20 || true
  echo "sample completion (replica 1, temperature 0):"
  curl -s "http://127.0.0.1:18001/v1/chat/completions" -H 'Content-Type: application/json' \
    -d '{"messages":[{"role":"user","content":"In one sentence, what is a KV cache in a transformer?"}],"max_tokens":48,"temperature":0}' \
    | python3 -c 'import json,sys; print("  " + json.load(sys.stdin)["choices"][0]["message"]["content"].strip())'
} | tee -a "$ENV_OUT"
cleanup
pids=()
cp "$smoke_dir/replica1.log" "$PG_SRC/results/${NAME}_replica1_smoke.log"

# --- Benchmark ------------------------------------------------------------------------------------
GPU_NAME=$(nvidia-smi --query-gpu=name --format=csv,noheader)
NOTE="Real llama.cpp server ($LLAMA_REF, commit $(git -C "$LLAMA_SRC" rev-parse --short=7 HEAD), built from source with CUDA $(nvcc --version | sed -n 's/.*release \([0-9.]*\).*/\1/p') for sm_$PG_CUDA_ARCH) on the IIIT Hyderabad Ada cluster: all $REPLICAS replicas share ONE $GPU_NAME (11 GB), so they contend for the same GPU and are not independent machines. Model: $MODEL_FILE ($MODEL_REPO, trained weights, Q4_K_M quantisation), run with -ngl 99 (offload all layers). The gateway, replicas and load generator ran on the same node (${SLURM_CPUS_PER_TASK:-?} CPU cores allocated). cache_aware@balance-abs=$SLOTS: threshold set to the replica slot count (-np $SLOTS), chosen from -np, not swept."

cd "$PG_SRC"
python3 tools/bench_compare.py --name "$NAME" --gateway "$PG_BUILD/prefixgate" \
  --replicas $REPLICAS --users 32 --repeats 3 --model qwen --startup-timeout 240 \
  --policies round_robin least_inflight p2c cache_aware "cache_aware@balance-abs=$SLOTS" \
  --upstream-cmd "$UPSTREAM_CMD" --note "$NOTE"
echo "bench done: results/$NAME.{json,md}, $ENV_OUT"
