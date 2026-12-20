#!/usr/bin/env bash
# A local, test-only candidate. The production bootstrap never consumes it.
# The guest has no network, shared folders, host block devices or IAM access.
set -euo pipefail
umask 077
[[ $EUID != 0 && $(uname -sm) == 'Linux x86_64' ]] || { echo 'Use an unprivileged Linux amd64 builder.' >&2; exit 1; }
[[ $# == 0 || ( $# == 1 && $1 == --download ) ]] || { echo 'Usage: bash tests/host/build-systemd.sh [--download]' >&2; exit 1; }
cd "$(dirname "$0")/../.."
lock=$PWD/tests/host/noble-build.sha256
mkdir -p .local/ubuntu/systemd-source reports/host
mirror=$(realpath .local/ubuntu/systemd-source)
[[ $mirror == "$PWD/.local/ubuntu/systemd-source" && $mirror != *,* ]]
[[ $(realpath reports/host) == "$PWD/reports/host" ]]
if [[ ${1:-} == --download ]]; then
  (
    cd "$mirror"
    while read -r hash filename; do
      [[ $hash =~ ^[a-f0-9]{64}$ && $filename =~ ^pool/[a-zA-Z0-9._~+/-]+$ && $filename != *..* ]]
      if [[ ! -e $filename ]]; then
        mkdir -p "$(dirname "$filename")"
        tmp=$(mktemp "$filename.part.XXXXXXXX")
        curl --proto '=https' --tlsv1.2 --fail --silent --show-error --retry 2 --max-time 180 \
          --output "$tmp" "https://archive.ubuntu.com/ubuntu/$filename"
        printf '%s  %s\n' "$hash" "$tmp" | sha256sum --quiet -c -
        mv -T "$tmp" "$filename"
      fi
    done < "$lock"
    sha256sum --quiet -c "$lock"
  )
  exit
fi
cache=$(realpath "${OTEL_VM_CACHE:-.local/ubuntu/vm}")
base="$cache/noble-server-cloudimg-amd64.img"
[[ -f $base && ! -L $base && $base != *,* ]]
gpgv --keyring /usr/share/keyrings/ubuntu-cloudimage-keyring.gpg "$cache/SHA256SUMS.gpg" "$cache/SHA256SUMS"
hash=8b30889c4dd7210ebb9a875fb57ea0a678064afcbeea2c73fc921352dacf8757
grep -Fxq "$hash *noble-server-cloudimg-amd64.img" "$cache/SHA256SUMS"
printf '%s  %s\n' "$hash" "$base" | sha256sum -c -
(cd "$mirror" && sha256sum --quiet -c "$lock")
tools=()
extra=()
if [[ -x $cache/tools/usr/bin/qemu-system-x86_64 ]]; then
  tools=(env "PATH=$cache/tools/usr/bin:$PATH" "LD_LIBRARY_PATH=$cache/tools/usr/lib/x86_64-linux-gnu")
  extra=(-L "$cache/tools/usr/share/qemu" -bios "$cache/tools/usr/share/seabios/bios-256k.bin")
fi
scratch=$(mktemp -d "$PWD/.local/ubuntu/builder.XXXXXXXX")
cleanup_build() {
  [[ $scratch == "$PWD"/.local/ubuntu/builder.???????? && ! -L $scratch ]] && rm -rf -- "$scratch"
}
trap cleanup_build EXIT
"${tools[@]}" qemu-img create -q -f qcow2 -F qcow2 -b "$base" "$scratch/root.qcow2" 16G
printf 'instance-id: otel-build\nlocal-hostname: otel-build\n' > "$scratch/meta-data"
printf 'version: 2\nethernets: {}\n' > "$scratch/network-config"
media=()
while read -r _ filename; do media+=("$filename=$mirror/$filename"); done < "$lock"
"${tools[@]}" genisoimage -quiet -o "$scratch/build.iso" -V cidata -J -r -iso-level 3 -graft-points \
  "user-data=tests/host/build-guest.sh" "meta-data=$scratch/meta-data" \
  "network-config=$scratch/network-config" "noble-build.sha256=$lock" "${media[@]}"
echo 'Starting a test-only offline build in the disposable Ubuntu guest.'
timeout --kill-after=10 18000 "${tools[@]}" qemu-system-x86_64 "${extra[@]}" \
  -machine q35 -cpu max -accel tcg,thread=multi -smp 2 -m 2560 -vga none -display none \
  -serial file:"$scratch/build.log" -monitor none -no-reboot -nic none \
  -smbios type=1,serial=OTEL-BUILD-VM -drive "if=virtio,file=$scratch/root.qcow2,format=qcow2" \
  -device virtio-serial-pci -chardev "file,id=deb,path=$scratch/result.tar" \
  -device virtserialport,chardev=deb,name=otel.build -cdrom "$scratch/build.iso" || \
  { tail -30 "$scratch/build.log"; exit 1; }
grep -E 'cloud-init\[.*\]:' "$scratch/build.log" | tail -75 > reports/host/noble-build.log
if ! grep -Fq 'OTEL_BUILD_DONE' "$scratch/build.log"; then
  tail -55 reports/host/noble-build.log
  exit 1
fi
sha=$(grep -Eo 'OTEL_BUILD_SHA256 [a-f0-9]{64}' "$scratch/build.log" | cut -d' ' -f2)
[[ $sha =~ ^[a-f0-9]{64}$ ]]
printf '%s  %s\n' "$sha" "$scratch/result.tar" | sha256sum -c -
mv -T "$scratch/result.tar" "$mirror/test-only-$sha.tar"
echo "Verified test-only output $sha"
