#!/usr/bin/env bash
# Packs @tresle/tasks and @tresle/worker, installs the tarballs in an empty project,
# compiles smoke.ts there with tsc, and runs it with each runtime command given. Default: node and bun.
# Needs `bun run native:build` first, and NATS on NATS_URL.
set -euo pipefail
cd "$(dirname "$0")/../.."
[ $# -gt 0 ] || set -- node bun
export NODE_ENV=test

dir=$(mktemp -d)
trap 'rm -rf "$dir"' EXIT

bun run build
for package in tasks worker; do
  (cd "packages/$package" && bun pm pack --quiet --ignore-scripts --destination "$dir" >/dev/null)
done

platform=$(basename "$(ls packages/worker/native/*.node)" .node)
platform=${platform#tresle-worker-native.}
(cd packages/worker && bunx napi create-npm-dirs)
cp "packages/worker/native/tresle-worker-native.$platform.node" "packages/worker/npm/$platform/"
(cd "packages/worker/npm/$platform" && bun pm pack --quiet --destination "$dir" >/dev/null)

mkdir "$dir/app"
cp scripts/test-packages/smoke.ts "$dir/app/"
cd "$dir/app"
echo '{ "private": true, "type": "module" }' >package.json
npm install --silent --no-audit --no-fund "$dir"/*.tgz zod@4 typescript@5.9 @types/node@22

npx tsc --strict --target ES2022 --module NodeNext --types node smoke.ts
for runtime in "$@"; do
  $runtime smoke.js
done
