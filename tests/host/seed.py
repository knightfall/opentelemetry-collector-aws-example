"""Install reviewed fixture files in the isolated NoCloud guest only."""
import hashlib
import json
import os
from pathlib import Path
import re
import runpy
import shutil
import subprocess
import tarfile
import tempfile


def output(*args):
    return subprocess.check_output(args, text=True).strip()


def guard():
    if (os.geteuid() or Path("/sys/class/dmi/id/product_serial").read_text().strip() != "OTEL-TEST-VM"
            or output("/usr/bin/systemd-detect-virt", "--vm") != "qemu"
            or output("/usr/bin/findmnt", "-no", "SOURCE", "--mountpoint", "/") != "/dev/vda1"
            or os.listdir("/sys/class/net") != ["lo"] or Path("/dev/nvme0n1").exists()):
        raise SystemExit("Refusing non-fixture installation")


guard()
os.umask(0o077)
iso = Path("/media/otel")
lock = json.loads((iso/"bootstrap-lock.json").read_bytes())
with (iso/"bootstrap.tar.gz").open("rb") as archive:
    if hashlib.file_digest(archive, "sha256").hexdigest() != lock["sha256"]:
        raise SystemExit("Unexpected test archive")
with tempfile.TemporaryDirectory(dir="/var/tmp") as folder:
    os.chdir(folder)
    with tarfile.open(iso/"bootstrap.tar.gz", "r:gz") as bundle:
        for item in bundle:
            if not item.isfile() or not re.fullmatch(r"[a-zA-Z0-9_][a-zA-Z0-9._+-]*", item.name):
                raise SystemExit("Invalid fixture path")
            with bundle.extractfile(item) as src, open(item.name, "xb") as dest:
                shutil.copyfileobj(src, dest)
    role = "wal-replay" if (iso/"phase").read_text().strip() == "replayseed" else "ebs-ingress"
    Path("host.json").write_text(json.dumps({"role": role, "deploymentId": "example"}))
    installer = runpy.run_path("install.py")
    try:
        installer["install"]()
    except RuntimeError:
        pass
    else:
        raise SystemExit("Production entry point accepted emulator")
    verified = installer["verify_assets"]()
    installer["install_packages"](verified)
    for _ in range(2):
        installer["install_files"](role)
        if Path("/opt/otel/host/otel-reconcile-wal").is_file() != (role == "wal-replay"):
            raise SystemExit("Unexpected reconciliation helper installation")
    with (iso/"forwarder.mjs").open("rb") as file:
        if hashlib.file_digest(file, "sha256").hexdigest() != lock["forwarderSha256"]:
            raise SystemExit("Incorrect forwarder")
    installer["ensure_dir"]("/opt/otel/releases/r0042", 0o755)
    installer["put"](iso/"forwarder.mjs", "/opt/otel/releases/r0042/forwarder.mjs", 0o644)
    installer["put"](iso/"guest.cjs", "/opt/otel/host/guest.cjs", 0o644)
    installer["put"](iso/"reader", "/opt/otel/releases/r0042/wal-reader-linux-amd64", 0o755)
    os.chdir("/")
print("OTEL_VM_INSTALLED")
