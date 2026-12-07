#!/usr/bin/env bash
# Starts NATS, the tresle server on port 3000, two workers, and a trigger loop.
# Stop everything with Ctrl-C.
set -euo pipefail
cd "$(dirname "$0")/../.."
dir=scripts/playground
logs=$(mktemp -d -t tresle-playground)
export NODE_ENV=development

cleanup() {
  trap - EXIT INT TERM
  echo "stopping"
  kill $(jobs -p) 2>/dev/null || true
  wait 2>/dev/null || true
  docker stop tresle-playground-nats >/dev/null 2>&1 || true
}
trap cleanup EXIT INT TERM

wait_for_port() {
  for _ in $(seq 1 100); do
    nc -z 127.0.0.1 "$1" 2>/dev/null && return 0
    sleep 0.2
  done
  echo "port $1 did not open" >&2
  exit 1
}

echo "building the server, the CLI, and the native worker module"
cargo build -q -p tresle-server -p tresle-cli
bun run native:build >/dev/null

docker run -d --rm --name tresle-playground-nats -p 4222:4222 nats:2.11 -js >/dev/null
wait_for_port 4222

./target/debug/tresle-server keygen --out "$logs/server.key" >/dev/null
{ echo "signing_key = \"$logs/server.key\""; cat "$dir/server.toml"; } >"$logs/server.toml"
./target/debug/tresle-server "$logs/server.toml" >"$logs/server.log" 2>&1 &
wait_for_port 3000
admin=$(./target/debug/tresle-server admin-token --config "$logs/server.toml")

bun "$dir/worker.ts" reports,shop,billing >"$logs/worker-a.log" 2>&1 &
bun "$dir/worker.ts" reports,shop >"$logs/worker-b.log" 2>&1 &
sleep 3

echo "logs: $logs"
echo "project tokens for the CLI:"
for project in reports shop billing; do
  echo "  export TRESLE_TOKEN=$(./target/debug/tresle --token "$admin" token create "$project" --ttl 1d 2>/dev/null)  # $project"
done
bun "$dir/trigger.ts"
echo "the server and the workers still run. Press Ctrl-C to stop."
wait
