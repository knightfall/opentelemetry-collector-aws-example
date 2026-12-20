#!/usr/bin/env bash
# Offline build, only inside the disposable QEMU guest created by build-systemd.sh.
set -euo pipefail
[[ $EUID == 0 && $(cat /sys/class/dmi/id/product_serial) == OTEL-BUILD-VM ]]
[[ $(systemd-detect-virt --vm) == qemu && $(findmnt -no SOURCE --mountpoint /) == /dev/vda1 ]]
[[ $(ls /sys/class/net) == lo && ! -e /dev/nvme0n1 && ! -e /dev/vdb ]]
failure() {
  echo "OTEL_BUILD_FAILED line $1"
  if [[ -f /var/tmp/build.log ]]; then tail -40 /var/tmp/build.log; fi
  systemctl poweroff --no-block
}
trap 'failure "$LINENO"' ERR
[[ -c /dev/virtio-ports/otel.build ]]
mkdir -p /media/otel
mount -o ro,nodev,nosuid,noexec /dev/sr0 /media/otel
cd /media/otel
sha256sum --quiet -c noble-build.sha256
echo OTEL_BUILD_VERIFIED
export DEBIAN_FRONTEND=noninteractive
# APT treats reading a local file as a fetch. Disable all repository sources
# and supply exactly the local archives that passed the signed-index lock.
apt-get -o Dir::Etc::sourcelist=/dev/null -o Dir::Etc::sourceparts=- \
  --no-remove --no-install-recommends --yes install /media/otel/pool/*/*/*/*.deb >/var/tmp/build.log 2>&1
echo OTEL_BUILD_DEPENDENCIES
src=/media/otel/pool/main/s/systemd
install -d -m 0750 -o ubuntu -g ubuntu /home/ubuntu/build
cd /home/ubuntu/build
runuser -u ubuntu -- dpkg-source -x "$src/systemd_255.4-1ubuntu8.19.dsc" systemd >/var/tmp/build.log 2>&1
cd systemd
[[ $(dpkg-parsechangelog -S Version) == 255.4-1ubuntu8.19 ]]
[[ -x /usr/lib/linux-tools-6.8.0-155/bpftool ]]
echo OTEL_BUILD_SOURCE
# Keep upstream code and the distribution patch set. The distribution's build
# recipe forwards CONFFLAGS_UPSTREAM to Meson. No kernel or host configuration.
runuser -u ubuntu -- env \
  PATH="/usr/lib/linux-tools-6.8.0-155:/usr/local/bin:/usr/bin:/bin:/usr/sbin:/sbin" \
  DEB_BUILD_OPTIONS='parallel=2 nocheck optimize=-lto' \
  DEB_BUILD_PROFILES='nocheck noinsttest nodoc' \
  CONFFLAGS_UPSTREAM='-Dbpf-framework=enabled -Dbpf-compiler=clang' \
  dpkg-buildpackage -b -us -uc -j2 >/var/tmp/build.log 2>&1 &
job=$!
while kill -0 "$job" 2>/dev/null; do
  echo "OTEL_BUILD_PROGRESS $(wc -l < /var/tmp/build.log)"
  sleep 45
done
wait "$job"
cd ..
deb=systemd_255.4-1ubuntu8.19_amd64.deb
shared=libsystemd-shared_255.4-1ubuntu8.19_amd64.deb
[[ -f $deb && -f $shared ]]
tar --owner=0 --group=0 --mtime=@0 --format=ustar -cf /var/tmp/test-only.tar "$deb" "$shared"
echo OTEL_BUILD_SHA256 "$(sha256sum /var/tmp/test-only.tar | cut -d' ' -f1)"
cat /var/tmp/test-only.tar > /dev/virtio-ports/otel.build
echo OTEL_BUILD_DONE
systemctl poweroff --no-block
