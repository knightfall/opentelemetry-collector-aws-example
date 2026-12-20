"""Only for the disposable VM. Production bootstrap has no such option."""
import hashlib
import os
from pathlib import Path
import shutil
import subprocess
import tarfile
import tempfile


def output(*args):
    return subprocess.check_output(args, text=True).strip()


if (os.geteuid() or Path("/sys/class/dmi/id/product_serial").read_text().strip() != "OTEL-TEST-VM"
        or output("/usr/bin/systemd-detect-virt", "--vm") != "qemu"
        or output("/usr/bin/findmnt", "-no", "SOURCE", "--mountpoint", "/") != "/dev/vda1"
        or os.listdir("/sys/class/net") != ["lo"] or Path("/dev/nvme0n1").exists()):
    raise SystemExit("Refusing non-fixture installation")
iso = Path("/media/otel")
source = iso/"test-only.tar"
packages = ["systemd", "libsystemd-shared"]
version = "255.4-1ubuntu8.19"
with source.open("rb") as data:
    if hashlib.file_digest(data, "sha256").hexdigest() != (iso/"sha256").read_text().strip():
        raise SystemExit("Candidate digest mismatch")
with tempfile.TemporaryDirectory(dir="/var/tmp") as temp, tarfile.open(source, "r:") as bundle:
    names = [name+"_"+version+"_amd64.deb" for name in packages]
    if bundle.getnames() != names:
        raise SystemExit("Unexpected build contents")
    for entry, name in zip(bundle, packages, strict=True):
        if not entry.isfile() or entry.size > 100 * 1024**2:
            raise SystemExit("Unexpected build member")
        path = Path(temp)/entry.name
        with bundle.extractfile(entry) as data, path.open("xb") as dest:
            shutil.copyfileobj(data, dest)
        for field, value in (("Architecture", "amd64"), ("Version", version), ("Package", name)):
            if output("/usr/bin/dpkg-deb", "-f", path, field) != value:
                raise SystemExit("Unexpected guest package")
    subprocess.run(["/usr/bin/dpkg", "--refuse-downgrade", "--install",
                    *(str(Path(temp)/name) for name in names)], check=True)
if "+BPF_FRAMEWORK" not in output("/usr/bin/systemctl", "--version"):
    raise SystemExit("Candidate lacks the required framework")
print("OTEL_VM_CANDIDATE")
