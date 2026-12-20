#!/usr/bin/env bash
# Install test tools only inside the working tree. No privileged installation is needed.
set -euo pipefail
base=${OTEL_EMULATOR_ROOT:-.local/emulators}
[[ "$(uname -sm)" == "Linux x86_64" ]] || { echo 'Expected Linux amd64' >&2; exit 1; }
mkdir -p "$base/emulator"
deb=$base/emulator/aws.deb
curl --fail --silent --show-error --location --proto '=https' --retry 2 \
  'https://downloads.aws.com/aws-emulator/packages/aws-emulator/LTS/aws-emulator_1.0.1332-1_amd64.deb' -o "$deb"
printf '%s  %s\n' 'b6275420421a91b0978447bde4bc81b557624f1f3086df6e88fc473742e248e7' "$deb" | sha256sum --check
dpkg-deb --extract "$deb" "$base/emulator/aws"
if [[ ! -f "$base/ministack-venv/pyvenv.cfg" ]]; then
  uv venv --no-project "$base/ministack-venv"
fi
uv pip install --python "$base/ministack-venv/bin/python" --only-binary :all: -r tests/emulator/requirements.txt
