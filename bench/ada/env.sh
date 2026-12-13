# Shared settings for the Ada (IIIT Hyderabad HPC) GPU benchmark. Sourced by the other scripts.
# Everything here was checked on the live cluster on 2026-12-13 (the wiki still lists the old u18 modules
# and partitions; the cluster now has the u22 partition, Ubuntu 22.04 compute nodes and u22/* modules).

# Slurm: the IREL allocation (QoS normal). The u22-cpu partition is not open to irel, so builds run on a
# u22 GPU node without requesting a GPU.
PG_ACCOUNT=${PG_ACCOUNT:-irel}
PG_PARTITION=${PG_PARTITION:-u22}
PG_GPU_CONSTRAINT=${PG_GPU_CONSTRAINT:-2080ti}      # RTX 2080 Ti, 11 GB, sm_75
PG_CUDA_ARCH=${PG_CUDA_ARCH:-75}

# Modules (compute nodes, Ubuntu 22.04). Driver 580 supports CUDA <= 13.0.
PG_MODULES=${PG_MODULES:-"u22/cmake/3.31.7 u22/cuda/12.6"}

# Source trees and builds live in $HOME (NFS, visible on compute nodes).
PG_SRC=${PG_SRC:-$HOME/PrefixGate}
PG_BUILD=${PG_BUILD:-$PG_SRC/build-ada}
LLAMA_SRC=${LLAMA_SRC:-$HOME/llama.cpp}
LLAMA_REF=${LLAMA_REF:-b13235}                       # llama.cpp release tag (commit 6790357)
LLAMA_BUILD=${LLAMA_BUILD:-$LLAMA_SRC/build-cuda}

# The ctest gate is tied to the last commit that changed code, so doc/script-only commits keep a tested build.
PG_CODE_PATHS="CMakeLists.txt src tests third_party tools"
pg_code_rev() { (cd "$PG_SRC" && git log -1 --format=%H -- $PG_CODE_PATHS); }

# Model: a trained instruct model, pinned to a Hugging Face revision and checked by SHA-256.
MODEL_REPO=Qwen/Qwen2.5-1.5B-Instruct-GGUF
MODEL_REV=91cad51170dc346986eccefdc2dd33a9da36ead9
MODEL_FILE=qwen2.5-1.5b-instruct-q4_k_m.gguf
MODEL_SHA256=6a1a2eb6d15622bf3c96857206351ba97e1af16c30d7a74ee38970e434e9407e
MODEL_URL="https://huggingface.co/$MODEL_REPO/resolve/$MODEL_REV/$MODEL_FILE"

# Persistent copy (login node only: /share1 is not mounted on compute nodes) and the per-job copy on the
# compute node's local disk (/scratch is node-local and purged after 7 days).
MODEL_PERSIST_DIR=${MODEL_PERSIST_DIR:-/share1/$USER/models}
MODEL_SCRATCH_DIR=${MODEL_SCRATCH_DIR:-/scratch/$USER/prefixgate-models}

# Download $MODEL_URL into directory $1 unless a copy with the right hash is already there.
fetch_model() {
  local dir=$1 path=$1/$MODEL_FILE
  mkdir -p "$dir"
  if [[ -f $path ]] && echo "$MODEL_SHA256  $path" | sha256sum -c --status; then
    echo "model already present and verified: $path"
    return 0
  fi
  curl -fsSL --retry 3 -o "$path.part" "$MODEL_URL"
  echo "$MODEL_SHA256  $path.part" | sha256sum -c --quiet || { rm -f "$path.part"; echo "SHA-256 mismatch" >&2; return 1; }
  mv "$path.part" "$path"
  echo "model downloaded and verified: $path"
}
