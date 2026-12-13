#!/bin/bash
# Builds PrefixGate (and gates on ctest) and llama.cpp with CUDA on an Ada compute node.
# No GPU is requested: nvcc compiles for sm_75 without one, so the build costs no GPU-hours.
#   cd ~/PrefixGate && sbatch bench/ada/build.sbatch
#SBATCH --job-name=pg-build
#SBATCH --account=irel
#SBATCH --partition=u22
#SBATCH --ntasks=1
#SBATCH --cpus-per-task=16
#SBATCH --mem-per-cpu=3000M
#SBATCH --time=01:00:00
#SBATCH --output=pg-build-%j.log
set -euo pipefail
source "${PG_SRC:-$HOME/PrefixGate}/bench/ada/env.sh"
module load $PG_MODULES

echo "node: $(hostname)  $(grep PRETTY_NAME /etc/os-release)"
echo "gcc: $(gcc --version | head -1)"
echo "cmake: $(cmake --version | head -1)"
echo "nvcc: $(nvcc --version | tail -2 | head -1)"
echo "python3: $(command -v python3) $(python3 --version 2>&1)"
NJ=${SLURM_CPUS_PER_TASK:-8}

# --- PrefixGate, gated on ctest's exit code ---------------------------------------------------------
PG_COMMIT=$(pg_code_rev)
echo "PrefixGate commit: $(git -C "$PG_SRC" rev-parse HEAD) (last code change: $PG_COMMIT)"
if [[ -n $(git -C "$PG_SRC" status --porcelain -- $PG_CODE_PATHS) ]]; then
  echo "uncommitted changes in $PG_CODE_PATHS; refusing to mark a dirty tree as tested" >&2
  exit 1
fi
rm -f "$PG_BUILD/CTEST_PASSED"
cmake -S "$PG_SRC" -B "$PG_BUILD" -DCMAKE_BUILD_TYPE=RelWithDebInfo
cmake --build "$PG_BUILD" -j "$NJ"
# Without a Python interpreter CMake silently skips the integration suite; require both tests.
ntests=$(cd "$PG_BUILD" && ctest -N | sed -n 's/^Total Tests: //p')
if [[ $ntests != 2 ]]; then
  echo "expected 2 ctest tests (unit, integration), found '$ntests'" >&2
  exit 1
fi
set +e
(cd "$PG_BUILD" && ctest --output-on-failure)
rc=$?
set -e
echo "ctest exit code: $rc"
if [[ $rc -ne 0 ]]; then
  echo "ctest failed; not marking the build as usable" >&2
  exit "$rc"
fi
echo "$PG_COMMIT" > "$PG_BUILD/CTEST_PASSED"

# --- llama.cpp with CUDA -------------------------------------------------------------------------------
git -C "$LLAMA_SRC" checkout -q "$LLAMA_REF"
echo "llama.cpp commit: $(git -C "$LLAMA_SRC" rev-parse HEAD) ($LLAMA_REF)"
cmake -S "$LLAMA_SRC" -B "$LLAMA_BUILD" -DCMAKE_BUILD_TYPE=Release -DGGML_CUDA=ON \
  -DCMAKE_CUDA_ARCHITECTURES="$PG_CUDA_ARCH" -DLLAMA_CURL=OFF -DLLAMA_BUILD_TESTS=OFF
cmake --build "$LLAMA_BUILD" --target llama-server -j "$NJ"
"$LLAMA_BUILD/bin/llama-server" --version 2>&1 | tail -3
echo "build OK"
