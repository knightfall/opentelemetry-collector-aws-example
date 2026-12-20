#!/usr/bin/env bash
# Optional local binaries for the T32 integration environment. Never installs a service.
set -euo pipefail
[[ "$(uname -sm)" == "Linux x86_64" ]] || { echo 'Expected Linux amd64' >&2; exit 1; }
mkdir -p .local/components
cd .local/components
download() {
  [[ -f "$1" ]] || curl --proto '=https' --fail --silent --show-error --location --retry 2 "$2" -o "$1"
  printf '%s  %s\n' "$3" "$1" | "$4" --check
}
download java.tgz \
  'https://github.com/adoptium/temurin21-binaries/releases/download/jdk-21.0.13.1%2B2/OpenJDK21U-jre_x64_linux_hotspot_21.0.13.1_2.tar.gz' \
  18f44fab9065217f3ba61d0eef8a7b5f3c3713aa7293001b0d4ac10ede3850f0 sha256sum
download clickhouse.deb \
  'https://packages.clickhouse.com/deb/pool/main/c/clickhouse/clickhouse-common-static_26.8.70.13_amd64.deb' \
  2ce14529bf930d83f99d19a4243c7b9ae304a3e0f86a426c5bd6c75caba7cbd2 sha256sum
download kafka.tgz \
  'https://archive.apache.org/dist/kafka/3.9.2/kafka_2.13-3.9.2.tgz' \
  01186a5086b5ae753811ee71808a797baec1303d4e0d4b1c0acf42c489654a7b8988136f8469d0b66f0be439f8e3e9b816171ea0b0d7a36462b07aa2d3ef0023 sha512sum
download toxiproxy-server \
  'https://github.com/Shopify/toxiproxy/releases/download/v2.13.0/toxiproxy-server-linux-amd64' \
  bf529e8bb9a05cd293f45a3f1d0aa66ff9469680dcdca7e0ebeae21f1b83de89 sha256sum
chmod u+x toxiproxy-server
mkdir -p jre kafka clickhouse
tar xzf java.tgz --strip-components=1 -C jre
tar xzf kafka.tgz --strip-components=1 -C kafka
dpkg-deb --extract clickhouse.deb clickhouse
