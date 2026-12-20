#!/usr/bin/env bash
# Rootless TCG only. All writable disk paths are fresh files under a private directory.
set -euo pipefail
umask 077
[[ $EUID != 0 && $(uname -sm) == 'Linux x86_64' && $# == 0 ]] || {
  echo 'Run the host harness as an unprivileged Linux amd64 user with no arguments.' >&2
  exit 1
}
cd "$(dirname "$0")/../.."
[[ -d ${OTEL_VM_CACHE:-.local/ubuntu/vm} ]] || {
  echo 'First run bash tests/host/prepare.sh to authenticate and cache the guest assets.' >&2
  exit 1
}
cache=$(realpath "${OTEL_VM_CACHE:-.local/ubuntu/vm}")
base="$cache/noble-server-cloudimg-amd64.img"
agent="$cache/assets/amazon-cloudwatch-agent.deb"
for file in "$base" "$agent"; do
  [[ -f $file && ! -L $file && $file != *,* ]] || { echo 'Missing verified guest assets' >&2; exit 1; }
done
printf '%s  %s\n' 8b30889c4dd7210ebb9a875fb57ea0a678064afcbeea2c73fc921352dacf8757 "$base" \
  7b22430a255ebdeae68398f83b1e36d10194c5dc8824526c0d4f26ce3b6ea696 "$agent" \
  a7ec1b37e6ff9d187e4198c5b6df9a4eb1c74dd31804fb3bac55cc4ceca1ac01 "$(command -v node)" | sha256sum -c -
gpgv --keyring /usr/share/keyrings/ubuntu-cloudimage-keyring.gpg "$cache/SHA256SUMS.gpg" "$cache/SHA256SUMS"
grep -Fxq '8b30889c4dd7210ebb9a875fb57ea0a678064afcbeea2c73fc921352dacf8757 *noble-server-cloudimg-amd64.img' "$cache/SHA256SUMS"
gpgv --status-fd 1 --keyring "$cache/assets/cw.gpg" "$agent.sig" "$agent" |
  grep '^\[GNUPG:\] VALIDSIG 937616F3450B7D806CBD9725D58167303B789C72 '
tools=()
extra=()
if [[ -x $cache/tools/usr/bin/qemu-system-x86_64 ]]; then
  tools=(env "PATH=$cache/tools/usr/bin:$PATH" "LD_LIBRARY_PATH=$cache/tools/usr/lib/x86_64-linux-gnu")
  extra=(-L "$cache/tools/usr/share/qemu" -bios "$cache/tools/usr/share/seabios/bios-256k.bin")
fi
mkdir -p .local/ubuntu reports/host
[[ $(realpath .local/ubuntu) == "$PWD/.local/ubuntu" && $(realpath reports/host) == "$PWD/reports/host" ]]
kind=stock
if [[ -n ${OTEL_VM_TEST_BUILD_SHA256:-} ]]; then kind=candidate; fi
report=$(mktemp -d "reports/host/$kind.XXXXXXXX")
echo "Writing bounded VM evidence to $report"
for tool in qemu-img qemu-system-x86_64 genisoimage; do
  "${tools[@]}" "$tool" --version >> "$report/toolchain.log"
done
scratch=$(mktemp -d "$PWD/.local/ubuntu/run.XXXXXXXX")
[[ $scratch != *,* && -d $scratch && ! -L $scratch ]]
cleanup_vm() {
  [[ $scratch == "$PWD"/.local/ubuntu/run.???????? && ! -L $scratch ]] && rm -rf -- "$scratch"
}
trap cleanup_vm EXIT
package=${OTEL_HOST_PACKAGE:-$scratch/host}
if [[ -z ${OTEL_HOST_PACKAGE:-} ]]; then
  node --import tsx tools/package-host.ts --assets "$cache/assets" --output "$package" > "$scratch/package.log"
fi
for file in bootstrap-lock.json bootstrap.tar.gz forwarder.mjs; do
  [[ -f $package/$file && ! -L $package/$file && $package != *,* ]]
done
node_modules/.bin/esbuild tests/host/guest.ts --bundle --platform=node --target=node24 --format=cjs --outfile="$scratch/guest.cjs"
export GOTOOLCHAIN=local CGO_ENABLED=0 GOPROXY=off
[[ $(go env GOVERSION) == go1.27.4 ]]
node --version >> "$report/toolchain.log"
go version >> "$report/toolchain.log"
go -C scripts/ubuntu/wal-reader test -count=1 -mod=readonly ./...
go -C scripts/ubuntu/wal-reader test -count=1 -mod=readonly -tags reconcile ./...
go -C scripts/ubuntu/wal-reader build -mod=readonly -trimpath -o "$scratch/reader" .
WAL_FIXTURE_DIR="$scratch/queues" go -C scripts/ubuntu/wal-reader test -count=1 -mod=readonly -tags fixture -run '^TestExportFixture$' .
{
  (cd "$cache" && sha256sum noble-server-cloudimg-amd64.img)
  (cd "$package" && sha256sum bootstrap-lock.json bootstrap.tar.gz forwarder.mjs)
  (cd "$scratch" && sha256sum guest.cjs reader queues/*)
  sha256sum tests/host/{guest.sh,seed.py,candidate.py,run.sh}
} > "$report/inputs.sha256"
"${tools[@]}" qemu-img create -q -f qcow2 -F qcow2 -b "$base" "$scratch/seed.qcow2" 8G
"${tools[@]}" qemu-img create -q -f raw "$scratch/live.raw" 512M
printf 'version: 2\nethernets: {}\n' > "$scratch/network-config"
run_guest() {
  local phase=$1 root=$2 data=$3 serial=$4
  local media=() disk=()
  if [[ $phase == candidate ]]; then
    media+=("candidate.py=tests/host/candidate.py" "test-only.tar=$candidate" "sha256=$scratch/sha256")
  elif [[ $phase == seed || $phase == replayseed ]]; then
    media+=("seed.py=tests/host/seed.py" "bootstrap.tar.gz=$package/bootstrap.tar.gz"
      "bootstrap-lock.json=$package/bootstrap-lock.json" "forwarder.mjs=$package/forwarder.mjs"
      "guest.cjs=$scratch/guest.cjs" "reader=$scratch/reader")
  else
    disk=(-drive "if=none,id=wal,file=$scratch/$data,format=raw" -device "nvme,drive=wal,serial=$serial")
    if [[ $phase == copy || $phase == reconcile ]]; then media+=("uuid=$scratch/uuid"); fi
  fi
  echo "Starting Ubuntu 24.04 guest for $phase"
  printf 'instance-id: otel-test-%s\nlocal-hostname: otel-guest\n' "$phase" > "$scratch/meta-data"
  echo "$phase" > "$scratch/phase"
  "${tools[@]}" genisoimage -quiet -o "$scratch/$phase.iso" -V cidata -J -r -iso-level 3 -graft-points \
    "user-data=tests/host/guest.sh" "meta-data=$scratch/meta-data" "phase=$scratch/phase" \
    "network-config=$scratch/network-config" "queues=$scratch/queues" "${media[@]}"
  timeout --kill-after=10 600 "${tools[@]}" qemu-system-x86_64 "${extra[@]}" \
    -machine q35 -cpu max -accel tcg,thread=multi -smp 2 -m 1536 -vga none -display none \
    -serial file:"$scratch/$phase.log" -monitor none -no-reboot -nic none \
    -smbios type=1,serial=OTEL-TEST-VM -drive "if=virtio,file=$scratch/$root.qcow2,format=qcow2" \
    "${disk[@]}" \
    -cdrom "$scratch/$phase.iso" || { tail -35 "$scratch/$phase.log"; return 1; }
  grep -E 'cloud-init\[.*\]: (OTEL_VM|.*Error:|.*error:|.*[Ff]ailed|I!|E!)' "$scratch/$phase.log" | tail -50 > "$report/$phase-diagnostics.log" || true
  if [[ $(grep -Ec "cloud-init\\[[0-9]+\\]: OTEL_VM_PASS ${phase}[[:space:]]*$" "$scratch/$phase.log") != 1 ]] || grep -Fq 'OTEL_VM_FAILED' "$scratch/$phase.log"; then
    grep -A20 -E 'OTEL_VM|cloud-final.*FAILED|scripts-user|\.sh:|Error:|error:|Traceback' "$scratch/$phase.log" | tail -55 || true
    return 1
  fi
  grep -oE 'OTEL_VM_[A-Z]+( (candidate|seed|replayseed|create|grow|copy|reconcile|interrupt|hold))?' "$scratch/$phase.log" | tee "$report/$phase.log"
}
if [[ -n ${OTEL_VM_TEST_BUILD_SHA256:-} ]]; then
  [[ $OTEL_VM_TEST_BUILD_SHA256 =~ ^[a-f0-9]{64}$ ]]
  candidate=$PWD/.local/ubuntu/systemd-source/test-only-$OTEL_VM_TEST_BUILD_SHA256.tar
  [[ -f $candidate && ! -L $candidate ]]
  echo "$OTEL_VM_TEST_BUILD_SHA256" > "$scratch/sha256"
  printf '%s  %s\n' "$OTEL_VM_TEST_BUILD_SHA256" "$candidate" | sha256sum -c -
  printf '%s  test-only.tar\n' "$OTEL_VM_TEST_BUILD_SHA256" >> "$report/inputs.sha256"
  run_guest candidate seed '' ''
fi
# Start from the same unprovisioned image. Never install the mutating helper on ingress.
cp --reflink=auto --sparse=always "$scratch/seed.qcow2" "$scratch/recovery.qcow2"
run_guest seed seed '' ''
[[ $(grep -Ecx 'OTEL_VM_(ISOLATED|BINDREFUSED)' "$report/seed.log") == 1 ]]
if [[ $kind == candidate ]]; then
  grep -Fxq OTEL_VM_ISOLATED "$report/seed.log"
  grep -Fxq OTEL_VM_REPROBED "$report/seed.log"
  [[ $(grep -Fxc OTEL_VM_LOOPBACK "$report/seed.log") == 2 ]]
elif grep -Fxq OTEL_VM_BINDREFUSED "$report/seed.log"; then
  echo 'Production start refused on this image because reserved ports are unprotected.'
fi
"${tools[@]}" qemu-img create -q -f qcow2 -F qcow2 -b "$scratch/seed.qcow2" "$scratch/live.qcow2"
run_guest replayseed recovery '' ''
run_guest create live live.raw vol0123456789abcdef0
grep -Eo 'OTEL_VM_UUID [a-f0-9-]{36}' "$scratch/create.log" | cut -d' ' -f2 > "$scratch/uuid"
[[ $(wc -l < "$scratch/uuid") == 1 ]]
sha256sum "$scratch/live.raw" > "$scratch/source.sha256"
cp --reflink=auto --sparse=always "$scratch/live.raw" "$scratch/inspection.raw"
run_guest copy recovery inspection.raw vol0123456789abcdef1
cp --reflink=auto --sparse=always "$scratch/live.raw" "$scratch/replay.raw"
run_guest reconcile recovery replay.raw vol0123456789abcdef2
grep -Fxq OTEL_VM_RECONCILED "$report/reconcile.log"
sha256sum --check "$scratch/source.sha256"
"${tools[@]}" qemu-img resize -q -f raw "$scratch/live.raw" 1G
run_guest grow live live.raw vol0123456789abcdef0
"${tools[@]}" qemu-img create -q -f qcow2 -F qcow2 -b "$scratch/seed.qcow2" "$scratch/interrupt.qcow2"
"${tools[@]}" qemu-img create -q -f raw "$scratch/blank.raw" 512M
run_guest interrupt interrupt blank.raw vol0123456789abcdef1
run_guest hold interrupt blank.raw vol0123456789abcdef1
printf 'Isolated Ubuntu guest checks passed. See %s/seed.log for the binding verdict.\n' "$report" | tee "$report/complete.log"
