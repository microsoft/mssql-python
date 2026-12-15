#!/usr/bin/env bash
# Keep hosted tools when complete; otherwise use a coherent, verified Intel toolset.
set -euo pipefail

if ! command -v cmake >/dev/null 2>&1; then
  HOMEBREW_NO_AUTO_UPDATE=1 brew install cmake
fi

if ! command -v docker >/dev/null 2>&1 ||
   ! command -v colima >/dev/null 2>&1 ||
   ! command -v limactl >/dev/null 2>&1; then
  if [ "$(uname -s)" != Darwin ] || [ "$(uname -m)" != x86_64 ]; then
    echo "The pinned fallback is for macOS Intel CI hosts only." >&2
    exit 1
  fi
  tools="${AGENT_TEMPDIRECTORY:?}/mssql-macos-tools"
  mkdir -p "$tools/bin"
  download() {
    curl --fail --location --retry 2 --max-time 180 "$1" --output "$tools/$2"
    printf '%s  %s\n' "$3" "$tools/$2" | shasum -a 256 --check
  }
  download \
    https://download.docker.com/mac/static/stable/x86_64/docker-28.5.1.tgz \
    docker.tgz a3827a07da2f3a5b0229f85f54a7d025735cb7c05d457502d8b78dc6f1dc531d
  tar -xzf "$tools/docker.tgz" -C "$tools"
  cp "$tools/docker/docker" "$tools/bin/docker"
  download \
    https://github.com/lima-vm/lima/releases/download/v2.3.1/lima-2.3.1-Darwin-x86_64.tar.gz \
    lima.tgz 56a2c9f6a78267d333ebd48da3e254898dc5dce81eb16757e8908404de909baf
  tar -xzf "$tools/lima.tgz" -C "$tools"
  download \
    https://github.com/abiosoft/colima/releases/download/v0.10.3/colima-Darwin-x86_64 \
    bin/colima 3082737fe8a98afda11cba7d9a20b6e56fe80c6153464beda04bec630758770b
  chmod +x "$tools/bin/colima"
  export PATH="$tools/bin:$PATH"
  echo "##vso[task.prependpath]$tools/bin"
fi

cmake --version
docker --version
limactl --version
colima version
