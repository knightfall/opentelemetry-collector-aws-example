"""Install a digest-verified bootstrap archive without network package access."""
import grp
import hashlib
import json
import lzma
import os
from pathlib import Path
import platform
import pwd
import re
import shutil
import stat
import subprocess
import tempfile


PRINCIPALS = {"otelcol": 981, "otel-forwarder": 982, "otel-readiness": 983, "otel-marker": 984}


def check(condition):
    if not condition:
        raise RuntimeError("bootstrap proof failed")


def cmd(*args):
    result = subprocess.run(args, check=True, capture_output=True, timeout=180, text=True,
                            env={"PATH": "/usr/sbin:/usr/bin:/sbin:/bin", "LANG": "C",
                                 "DEBIAN_FRONTEND": "noninteractive"})
    return result.stdout.strip()


def digest(filename):
    path = Path(filename)
    check(path.is_file() and not path.is_symlink())
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def verify_assets():
    lock = json.loads(Path("packages.json").read_text())
    for filename, expected in json.loads(Path("contents.json").read_text()).items():
        check(re.fullmatch(r"[a-zA-Z0-9_][a-zA-Z0-9._+-]*", filename) and digest(filename) == expected)
    check(digest("node") == lock["node"]["sha256"])
    agent = "amazon-cloudwatch-agent.deb"
    check(digest(agent) == lock["agent"]["sha256"])
    signature = cmd("gpgv", "--status-fd", "1", "--keyring", str(Path("cw.gpg").resolve()), agent+".sig", agent)
    check("[GNUPG:] VALIDSIG "+lock["agent"]["fingerprint"]+" " in signature)
    check(cmd("dpkg-deb", "-f", agent, "Architecture") == "amd64")
    check(cmd("dpkg-deb", "-f", agent, "Version") == lock["agent"]["version"])
    cmd("gpgv", "--keyring", "/usr/share/keyrings/ubuntu-archive-keyring.gpg", "InRelease")
    release = Path("InRelease").read_text()
    snapshot = lock["snapshot"]
    index = digest("Packages.xz")
    check(snapshot["indexSha256"] == index and "\nSuite: "+snapshot["suite"]+"\n" in release)
    check(re.search(r"^ "+index+r"\s+\d+ main/binary-amd64/Packages.xz$", release, re.MULTILINE))
    packages = lzma.open("Packages.xz", "rt").read().split("\n\n")
    for filename, expected in snapshot["debs"].items():
        check(digest(filename) == expected)
        check(any(("/"+filename+"\n" in p) and ("\nSHA256: "+expected+"\n" in p) for p in packages))
    return lock


def ensure_dir(name, mode):
    path = Path(name)
    check(path.resolve() == path and not path.is_symlink())
    if not path.exists():
        path.mkdir()
        path.chmod(mode)
    attrs = path.stat()
    check(path.is_dir() and attrs.st_uid == 0 and attrs.st_gid == 0 and stat.S_IMODE(attrs.st_mode) == mode)


def put(filename, dest, mode):
    path = Path(dest)
    check(path.resolve() == path and not path.is_symlink())
    check(path.parent.stat().st_uid == 0 and not (path.parent.stat().st_mode & 0o022))
    with tempfile.NamedTemporaryFile(dir=path.parent, delete=False) as tmp, open(filename, "rb") as src:
        shutil.copyfileobj(src, tmp)
        tmp.flush()
        os.fchmod(tmp.fileno(), mode)
        os.fsync(tmp.fileno())
        os.replace(tmp.name, path)


def ensure_principals():
    users = pwd.getpwall()
    groups = grp.getgrall()
    for name, uid in PRINCIPALS.items():
        for account in users:
            if account.pw_name == name or account.pw_uid == uid:
                check(account.pw_name == name and account.pw_uid == uid and account.pw_gid == uid
                      and account.pw_shell == "/usr/sbin/nologin")
            elif account.pw_gid == uid:
                check(False)
        for group in groups:
            if group.gr_name == name or group.gr_gid == uid:
                check(group.gr_name == name and group.gr_gid == uid and not group.gr_mem)
    for name, uid in PRINCIPALS.items():
        if all(group.gr_name != name for group in groups):
            cmd("groupadd", "--system", "--gid", str(uid), name)
        if all(account.pw_name != name for account in users):
            cmd("useradd", "--system", "--uid", str(uid), "--gid", str(uid), "--no-create-home",
                "--home-dir", "/nonexistent", "--shell", "/usr/sbin/nologin", name)


def check_slice_policy(units, roots, owned, unprivileged_port_start):
    # A global slice drop-in also applies to future slices. Do not merge
    # with or reset any administrator's pre-existing bind restrictions.
    check(owned in roots and 1 < unprivileged_port_start <= 8889)
    for root in roots:
        check(root.is_absolute())
        if not root.exists():
            continue
        paths = []
        for entry in root.iterdir():
            if entry.name.endswith(".slice"):
                paths.append(entry)
            elif entry.name == "slice.d" or entry.name.endswith(".slice.d"):
                check(entry.is_dir())
                paths.extend(item for item in entry.iterdir() if item.name.endswith(".conf"))
        for path in paths:
            name = str(path.relative_to(root))
            if path.is_symlink() and path.resolve() == Path("/dev/null"):
                check(root != owned or name not in units)
                continue
            check(path.is_file() and path.stat().st_size <= 1024 * 1024)
            data = path.read_bytes()
            if root == owned and name in units:
                check(not path.is_symlink() and data == units[name].encode())
            else:
                check(b"SocketBind" not in data)


def install_files(role):
    units = json.loads(Path(role+".json").read_text())
    roots = [Path(p) for p in cmd("systemd-analyze", "unit-paths").splitlines()]
    check_slice_policy(units, roots, Path("/etc/systemd/system"),
                       int(Path("/proc/sys/net/ipv4/ip_unprivileged_port_start").read_text()))
    ensure_principals()
    for name in ["/opt/otel", "/opt/otel/node", "/opt/otel/node/bin", "/opt/otel/host", "/opt/otel/releases"]:
        ensure_dir(name, 0o755)
    for name in ["/etc/otel-control", "/var/lib/otel-control", "/var/lib/otel-control/units",
                 "/var/lib/otel-control/actions"]:
        ensure_dir(name, 0o700)
    if role in ("ebs-ingress", "wal-replay"):
        ensure_dir("/var/lib/otelcol", 0o755)
        if not os.path.ismount("/var/lib/otelcol/wal"):
            ensure_dir("/var/lib/otelcol/wal", 0)
            check(not os.listdir("/var/lib/otelcol/wal"))
    put("node", "/opt/otel/node/bin/node", 0o755)
    put("runtime.cjs", "/opt/otel/host/runtime.cjs", 0o644)
    put("native.node", "/opt/otel/host/native.node", 0o644)
    put("otel-control", "/usr/local/sbin/otel-control", 0o750)
    put("otel-check-wal", "/opt/otel/host/otel-check-wal", 0o755)
    if role == "wal-replay":
        put("otel-reconcile-wal", "/opt/otel/host/otel-reconcile-wal", 0o755)
    if role.startswith("msk-"):
        put("otel-credentials", "/usr/local/bin/otel-credentials", 0o755)
    if role != "msk-ingress":
        put("otel-writer-check", "/usr/local/bin/otel-writer-check", 0o755)
    for name in ["host.json", "contents.json", "firewall.nft"]:
        put(name, "/etc/otel-control/"+name, 0o600)
    for name, content in units.items():
        check(re.fullmatch(r"[-a-z0-9.]+(?:/[-a-z0-9.]+)?", name) and ".." not in name)
        if "/" in name:
            ensure_dir("/etc/systemd/system/"+name.split("/")[0], 0o755)
        Path("unit").write_text(content)
        put("unit", "/etc/systemd/system/"+name, 0o644)
    cmd("systemctl", "daemon-reload")
    cmd("systemctl", "enable", "--now", "otel-isolate.service")
    targets = ["otel-prepare.service"]
    if role != "wal-replay":
        targets.append("otel-launch.service")
    if role.endswith("ingress"):
        targets.append("otel-readiness.service")
    cmd("systemctl", "enable", *targets)
    cmd("systemctl", "start", "--no-block", *targets)


def install_packages(lock):
    for package, version in lock["imagePackages"].items():
        fmt = "-f=$" + "{db:Status-Abbrev}$" + "{Version}"
        check(cmd("dpkg-query", "-W", fmt, package) == "ii "+version)
    for filename in lock["snapshot"]["debs"]:
        cmd("dpkg", "--refuse-downgrade", "-i", filename)
    cmd("dpkg", "--refuse-downgrade", "-i", "amazon-cloudwatch-agent.deb")


def install():
    check(os.geteuid() == 0 and platform.machine() == "x86_64")
    check(Path("/sys/class/dmi/id/sys_vendor").read_text().strip() == "Amazon EC2")
    check('VERSION_ID="24.04"' in Path("/etc/os-release").read_text().splitlines())
    os.umask(0o077)
    lock = verify_assets()
    role = json.loads(Path("host.json").read_text())["role"]
    check(role in ("ebs-ingress", "msk-ingress", "msk-egress", "wal-replay"))
    install_packages(lock)
    install_files(role)


if __name__ == "__main__":
    try:
        install()
    except Exception:
        raise SystemExit("Bootstrap verification or installation failed")
