#!/usr/bin/env bash
# CI runs host-only quality tools separately. SDK fixtures and both CDK
# paths have neither an external route nor a mounted AWS profile or socket.
set -euo pipefail
cd "$(dirname "$0")/.."
image='docker.io/library/node:24-bookworm@sha256:94e2ee3f505eff24c7ce2b866a6df9285f9652c42c9beefd1070ec3effc13e1f'
[[ $(uname -sm) == 'Linux x86_64' && $PWD != *,* ]]
[[ -f node_modules/vitest/vitest.mjs ]]
mounts=()
for file in .github .nvmrc .prettierignore .prettierrc.json .gitignore AGENTS.md CHANGELOG.md \
  LICENSE README.md automation bin cdk.json collector docker docs eslint.config.mjs \
  examples lib node_modules package.json package-lock.json scripts tests tools tsconfig*.json; do
  [[ -e "$file" && ! -L "$file" ]]
  mounts+=(--mount "type=bind,src=$PWD/$file,dst=/workspace/$file,readonly")
done
docker run --rm --network=none --read-only --user 65534:65534 --cap-drop=ALL \
  --security-opt=no-new-privileges --workdir /workspace \
  --tmpfs /tmp:rw,nosuid,nodev,mode=1777,size=768m \
  --tmpfs /workspace/dist:rw,nosuid,nodev,mode=1777,size=128m \
  --tmpfs /workspace/cdk.out:rw,nosuid,nodev,mode=1777,size=256m \
  -e HOME=/tmp -e AWS_EC2_METADATA_DISABLED=true \
  -e AWS_CONFIG_FILE=/dev/null -e AWS_SHARED_CREDENTIALS_FILE=/dev/null \
  -e CDK_DISABLE_CLI_TELEMETRY=true -e CDK_DISABLE_VERSION_CHECK=1 \
  -e npm_config_offline=true -e npm_config_update_notifier=false \
  "${mounts[@]}" "$image" /bin/bash -euc '
    npm run bundle
    npm run test:offline -- --no-cache --exclude tests/quality/toolchain.test.ts
    node --import tsx tools/nag-summary.ts
    npm run synth:matrix
  '
