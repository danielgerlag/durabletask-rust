#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."

tests=$(cargo test --locked --features emulator-tests --test emulator "$@" -- --list)
if ! grep -q ': test$' <<< "$tests"; then
    echo "no emulator tests match the supplied filter" >&2
    exit 1
fi

image=mcr.microsoft.com/dts/dts-emulator@sha256:361323065a608d605f9d3ae56b854eb11f1c47fcc16845a37f948f03ca9c5fac
container="durabletask-rust-e2e-$$-$RANDOM"
hub="rust-e2e"
started=false
cleanup() {
    code=$?
    trap - EXIT
    if "$started"; then
        if [ "$code" -ne 0 ]; then docker logs "$container" >&2; fi
        docker rm -f "$container" >/dev/null
    fi
    exit "$code"
}
trap cleanup EXIT
docker run --detach --name "$container" \
    --publish 127.0.0.1::8080 --publish 127.0.0.1::8082 \
    --env "DTS_TASK_HUB_NAMES=$hub" "$image" >/dev/null
started=true
export DTS_ENDPOINT="http://$(docker port "$container" 8080/tcp)"
export DTS_TASK_HUB="$hub"
dashboard="http://$(docker port "$container" 8082/tcp)"
ready=false
for attempt in $(seq 1 90); do
    if curl --silent --fail "$dashboard" >/dev/null; then
        ready=true
        break
    fi
    if [ "$(docker inspect --format '{{.State.Running}}' "$container")" != true ]; then
        echo "emulator exited during startup" >&2
        exit 1
    fi
    sleep 1
done
if ! "$ready"; then
    echo "emulator did not become ready" >&2
    exit 1
fi
# The dashboard can listen before the gRPC service accepts connections.
ready=false
deadline=$((SECONDS + 90))
while [ "$SECONDS" -lt "$deadline" ]; do
    if cargo test --locked --features emulator-tests --test emulator scheduler_handshake -- --exact; then
        ready=true
        break
    fi
    sleep 1
done
if ! "$ready"; then
    echo "emulator gRPC service did not become ready" >&2
    exit 1
fi
cargo test --locked --features emulator-tests --test emulator "$@" -- --test-threads=1
if [ "$#" -eq 0 ]; then
    cargo run --quiet --locked --example sequence | grep -Fx '42'
    cargo run --quiet --locked --example entity | grep -Fx '12'
fi
