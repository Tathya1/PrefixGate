#!/bin/bash
# Run on the Ada login node (it has direct internet; no proxy is needed). Light work only: clones and one
# download. Builds run on a compute node (build.sbatch), because the login node is Rocky Linux 9 and the
# compute nodes are Ubuntu 22.04.
set -euo pipefail
source "$(dirname "$0")/env.sh"

if [[ ! -d $LLAMA_SRC/.git ]]; then
  git clone --depth 50 https://github.com/ggml-org/llama.cpp "$LLAMA_SRC"
fi
git -C "$LLAMA_SRC" fetch --depth 50 origin tag "$LLAMA_REF"
git -C "$LLAMA_SRC" checkout -q "$LLAMA_REF"
echo "llama.cpp at $(git -C "$LLAMA_SRC" rev-parse HEAD) ($LLAMA_REF)"

fetch_model "$MODEL_PERSIST_DIR"
