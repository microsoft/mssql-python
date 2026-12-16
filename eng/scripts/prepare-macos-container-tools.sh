#!/usr/bin/env bash
# Install only missing tools on the hosted Intel SQL jobs, outside the checkout.
set -euo pipefail

if docker --version && colima version && limactl --version; then
    exit 0
fi

if [[ $(uname -m) != x86_64 ]]; then
    echo "Expected an Intel runner for the x86_64 SQL matrix" >&2
    exit 1
fi
tools=$(mktemp -d "$AGENT_TEMPDIRECTORY/container-tools.XXXXXX")
cd "$tools"
mkdir bin
export PATH="$tools/bin:$PATH"

fetch() {
    curl --fail --location --silent --show-error --retry 3 "$1" -o "$2"
    printf '%s  %s\n' "$3" "$2" | shasum -a 256 -c -
}

if ! docker --version; then
    fetch https://download.docker.com/mac/static/stable/x86_64/docker-29.10.1.tgz docker.tgz \
        3dc940c19679e254a9d03930af5fa03aeff14b35200b0d5945e1b018eba60e7f
    tar -xzf docker.tgz docker/docker
    install -m 755 docker/docker bin/docker
fi

if ! limactl --version; then
    # The upstream 2.3.1 limactl binary targets macOS 26. Use the same native
    # build and source hash as Homebrew, without building Homebrew's Go compiler.
    fetch https://github.com/lima-vm/lima/archive/refs/tags/v2.3.1.tar.gz lima.tgz \
        5749c82356f6e6daedd1490b56ec74351df724789ba81c80eaee5b2e0e96bb99
    tar -xzf lima.tgz
    (
        if ! command -v go >/dev/null; then
            fetch https://go.dev/dl/go1.27.4.darwin-amd64.tar.gz go.tgz \
                2b799377704ef12db39bd254995d5c348c9cc8d86562ca817724390e56c38f43
            tar -xzf go.tgz
            export GOROOT="$tools/go"
            export PATH="$GOROOT/bin:$PATH"
        fi
        go version
        cd lima-2.3.1
        go mod download
        go mod verify
        make native VERSION=2.3.1
        cp -R _output/bin _output/libexec _output/share "$tools/"
    )
fi

if ! colima version; then
    fetch https://github.com/abiosoft/colima/releases/download/v0.10.3/colima-Darwin-x86_64 bin/colima \
        3082737fe8a98afda11cba7d9a20b6e56fe80c6153464beda04bec630758770b
    chmod 755 bin/colima
fi

docker --version
limactl --version
colima version
echo "##vso[task.prependpath]$tools/bin"
