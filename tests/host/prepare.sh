#!/usr/bin/env bash
# Explicit network step on a Linux amd64 builder. No privileged commands or package installation.
set -euo pipefail
umask 077
[[ $EUID != 0 && $(uname -sm) == 'Linux x86_64' ]] || { echo 'Use an unprivileged Linux amd64 builder.' >&2; exit 1; }
[[ $# == 0 || ( $# == 1 && $1 == --tools ) ]] || { echo 'Usage: bash tests/host/prepare.sh [--tools]' >&2; exit 1; }
cd "$(dirname "$0")/../.."
cache=${OTEL_VM_CACHE:-.local/ubuntu/vm}
mkdir -p "$cache/assets"
cache=$(realpath "$cache")
assets=$cache/assets
ubuntu=https://cloud-images.ubuntu.com/noble/20261215
agent=https://amazoncloudwatch-agent.s3.amazonaws.com
snapshot=https://archive.ubuntu.com/ubuntu
download() {
  local url=$1 target=$2 tmp
  if [[ -f $target && ! -L $target ]]; then return; fi
  [[ ! -e $target && ! -L $target ]] || return 1
  tmp=$(mktemp "$target.part.XXXXXXXX")
  curl --proto '=https' --proto-redir '=https' --tlsv1.2 --fail --show-error --location --retry 3 --max-time 900 --output "$tmp" "$url"
  mv -T "$tmp" "$target"
}
for file in SHA256SUMS SHA256SUMS.gpg; do download "$ubuntu/$file" "$cache/$file"; done
gpgv --keyring /usr/share/keyrings/ubuntu-cloudimage-keyring.gpg "$cache/SHA256SUMS.gpg" "$cache/SHA256SUMS"
base=noble-server-cloudimg-amd64.img
image_hash=8b30889c4dd7210ebb9a875fb57ea0a678064afcbeea2c73fc921352dacf8757
grep -Fxq "$image_hash *$base" "$cache/SHA256SUMS"
download "$ubuntu/$base" "$cache/$base"
printf '%s  %s\n' "$image_hash" "$cache/$base" | sha256sum -c -
cloudwatch=amazon-cloudwatch-agent.deb
for file in "$cloudwatch" "$cloudwatch.sig"; do
  download "$agent/ubuntu/amd64/1.300075.0b2061/$file" "$assets/$file"
done
download "$agent/assets/amazon-cloudwatch-agent.gpg" "$assets/amazon-cloudwatch-agent.gpg"
if [[ ! -f $assets/cw.gpg ]]; then
  gpg --batch --dearmor -o "$assets/cw.gpg" "$assets/amazon-cloudwatch-agent.gpg"
fi
gpgv --status-fd 1 --keyring "$assets/cw.gpg" "$assets/$cloudwatch.sig" "$assets/$cloudwatch" |
  grep '^\[GNUPG:\] VALIDSIG 937616F3450B7D806CBD9725D58167303B789C72 '
download "$snapshot/dists/noble/InRelease" "$assets/InRelease"
download "$snapshot/dists/noble/main/binary-amd64/Packages.xz" "$assets/Packages.xz"
gpgv --keyring /usr/share/keyrings/ubuntu-archive-keyring.gpg "$assets/InRelease"
nvme='nvme-cli_2.8-1build2_amd64.deb'
download "$snapshot/pool/main/n/nvme-cli/$nvme" "$assets/$nvme"
printf '%s  %s\n' \
  7b22430a255ebdeae68398f83b1e36d10194c5dc8824526c0d4f26ce3b6ea696 "$assets/$cloudwatch" \
  2a6a199e1031a5c279cb346646d594993f35b1c03dd4a82aaa0323980dd92451 "$assets/Packages.xz" \
  c72508ea37764cacd14f3194ac656479106ebb665d6e373ff33eb9862c587d45 "$assets/$nvme" | sha256sum -c -

# Optional rootless runner on Ubuntu builders with current, signed apt metadata.
# Distribution package names vary. A preinstalled QEMU and genisoimage also work.
verify_tools() {
  local path=$1 tool
  [[ -d $path && ! -L $path && -f $path/usr/share/seabios/bios-256k.bin ]]
  for tool in qemu-img qemu-system-x86_64 genisoimage; do
    LD_LIBRARY_PATH="$path/usr/lib/x86_64-linux-gnu" "$path/usr/bin/$tool" --version
  done
}
if [[ ${1:-} == --tools && ! -e $cache/tools && ! -L $cache/tools ]]; then
  # Extract only files downloaded into this private directory. An earlier
  # failed attempt must never contribute stale packages to the runner.
  staging=$(mktemp -d "$cache/.packages.XXXXXXXX")
  cleanup_tools() {
    [[ $staging == "$cache"/.packages.???????? && ! -L $staging ]] && rm -rf -- "$staging"
  }
  trap cleanup_tools EXIT
  mkdir "$staging/tools"
  (
    cd "$staging"
    packages=(qemu-system-x86 qemu-system-data qemu-system-common qemu-utils seabios ipxe-qemu genisoimage)
    for name in libaio1t64 libcacard0 libdaxctl1 libfdt1 libmpathcmd0 libmpathpersist0 \
      libmultipath0 libndctl6 libpmem1 librdmacm1t64 libusbredirparser1t64; do
      if apt-cache show "$name" >/dev/null 2>&1; then packages+=("$name"); fi
    done
    apt-get -qq download "${packages[@]}"
    sha256sum ./*.deb > tools/packages.sha256
    for deb in ./*.deb; do dpkg-deb -x "$deb" tools; done
  )
  verify_tools "$staging/tools"
  mv -T "$staging/tools" "$cache/tools"
elif [[ ${1:-} == --tools ]]; then
  verify_tools "$cache/tools"
fi
echo 'Verified guest and bootstrap cache prepared.'
