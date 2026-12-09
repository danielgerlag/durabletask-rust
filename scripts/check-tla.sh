#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."

if ! command -v java >/dev/null; then
    echo "TLC requires Java 17 or newer on PATH" >&2
    exit 1
fi

version=1.8.0
checksum=28db9aefb82351b746c3d87cfab58a9c82ae704ebcc9ee7544b79e68462d6f1b
output="$(pwd)/target/tla"
jar="$output/tla2tools-$version.jar"
mkdir -p "$output"
trap 'rm -f -- "$jar.part"' EXIT

verify_checksum() {
    local file=$1
    if command -v sha256sum >/dev/null; then
        printf '%s  %s\n' "$checksum" "$file" | sha256sum --check
    else
        printf '%s  %s\n' "$checksum" "$file" | shasum --algorithm 256 --check
    fi
}

if [ ! -f "$jar" ]; then
    curl --fail --location --silent --show-error --retry 3 \
        "https://github.com/tlaplus/tlaplus/releases/download/v$version/tla2tools.jar" \
        --output "$jar.part"
    verify_checksum "$jar.part"
    mv "$jar.part" "$jar"
else
    verify_checksum "$jar"
fi

cd specs
run_tlc() {
    local module=$1 config=$2
    java -XX:+UseParallelGC -Xmx1g -cp "$jar" tlc2.TLC \
        -workers 1 -cleanup -metadir "$output/$config" \
        -teSpecOutDir "$output/$config" \
        -config "$config.cfg" "$module.tla"
}

for config in RetryCancellation RetryCancellationDepth; do
    run_tlc RetryCancellation "$config"
done
for config in WorkerCompletion WorkerCompletionRetries; do
    run_tlc WorkerCompletion "$config"
done
run_tlc RetryConformance RetryConformance | tee "$output/RetryConformance.log"
cd ..
DURABLETASK_RETRY_TRACES=target/tla/RetryConformance.log \
    cargo test --locked --lib \
    orchestration::tests::conformance::retry_model_traces_conform_to_rust_replay \
    -- --ignored --exact --nocapture
