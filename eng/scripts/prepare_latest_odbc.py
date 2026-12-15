"""Stage pinned official ODBC releases for this temporary CI qualification branch."""

import argparse
import hashlib
import json
import os
from pathlib import Path
import re
import shutil
import subprocess
import tempfile
import urllib.request

UNIX_VERSION = "18.7.2.1"
WINDOWS_VERSION = "18.7.1.1"
ROOT = Path(__file__).resolve().parents[2]
MAC_BASE = "https://download.microsoft.com/download/e8d4ab88-5329-404e-8dfc-0b747233dd65/"
APK_BASE = "https://download.microsoft.com/download/5b705670-6f53-4df8-a084-d6c6098d95d7/"
PACKAGES = [
    (
        "debian_ubuntu",
        "x86_64",
        "https://packages.microsoft.com/debian/12/prod/pool/main/m/msodbcsql18/msodbcsql18_18.7.2.1-1_amd64.deb",
        "c739ba71614ca757ff8946d1c5723725c326720906b410daee155ce79fa816fa",
    ),
    (
        "debian_ubuntu",
        "arm64",
        "https://packages.microsoft.com/debian/12/prod/pool/main/m/msodbcsql18/msodbcsql18_18.7.2.1-1_arm64.deb",
        "d502dc52602ca351ed79eb6f807d0f454e25c6c253dcf32c6f1ff301f08ce0e0",
    ),
    (
        "rhel",
        "x86_64",
        "https://packages.microsoft.com/rhel/9/prod/Packages/m/msodbcsql18-18.7.2.1-1.x86_64.rpm",
        "d1e436ad7b4d63c527bdf3e14449887ab278c5cbbd4de7b77542185dea8ee808",
    ),
    (
        "rhel",
        "arm64",
        "https://packages.microsoft.com/rhel/9/prod/Packages/m/msodbcsql18-18.7.2.1-1.aarch64.rpm",
        "30536a18ba6d60cfc4e1d5890eabc8042c5448ac6855a31413587cb468e90ede",
    ),
    (
        "suse",
        "x86_64",
        "https://packages.microsoft.com/sles/15/prod/Packages/m/msodbcsql18-18.7.2.1-1.x86_64.rpm",
        "2e2f86d8a2539fd10b1dcc10f1b747828b193ea38a7b1ef9cbe89210ecb44234",
    ),
    (
        "alpine",
        "x86_64",
        APK_BASE + "msodbcsql18_18.7.2.1-1_amd64.apk",
        "126ebf9b9c8fcb32e0b5d02de749036816d86af983e2e86a2d30454d6fa4e5d3",
    ),
    (
        "alpine",
        "arm64",
        APK_BASE + "msodbcsql18_18.7.2.1-1_arm64.apk",
        "e312583aac4cbc7555b2e83987dbbd3bf7a81e1d82a7b294144565ff4e404dfb",
    ),
]
MAC_PACKAGES = [
    (
        "arm64",
        MAC_BASE + "msodbcsql18-18.7.2.1-arm64.tar.gz",
        "dc521c0a0a25cfd443137eeec29722d948e707802f52471e8232def7efafab77",
    ),
    (
        "x86_64",
        MAC_BASE + "msodbcsql18-18.7.2.1-amd64.tar.gz",
        "d88744cb5362d09a65dd382b8a3925df5043b9446e99e54e8202e44633091e4c",
    ),
]


def download(url, destination, expected_hash=None):
    request = urllib.request.Request(url, headers={"User-Agent": "mssql-python-odbc-ci"})
    with urllib.request.urlopen(request, timeout=120) as response:
        data = response.read(25 * 1024 * 1024 + 1)
    if len(data) > 25 * 1024 * 1024:
        raise ValueError("Driver download exceeds the expected package size limit")
    digest = hashlib.sha256(data).hexdigest()
    if expected_hash is not None and digest != expected_hash:
        raise ValueError(f"SHA256 mismatch for {url}: {digest}")
    destination.write_bytes(data)
    print(f"Downloaded {url}: SHA256={digest}", flush=True)
    return digest


def member_bytes(archive, suffix):
    tar = shutil.which("bsdtar") or shutil.which("tar")
    if tar is None:
        raise RuntimeError("libarchive bsdtar (tar.exe on Windows) is required")
    members = subprocess.check_output([tar, "-tf", str(archive)], text=True).splitlines()
    matching = [name for name in members if name.lstrip("./").endswith(suffix)]
    if len(matching) != 1:
        raise ValueError(f"Expected one {suffix} in {archive.name}, got {matching}")
    return subprocess.check_output([tar, "-xOf", str(archive), matching[0]])


def apply(provider):
    if not provider.is_dir() or not (provider / "libs").is_dir():
        raise ValueError(f"Missing prepared ODBC package: {provider}")
    receipt = provider.parent / "receipt.json"
    if receipt.is_file():
        for relative, expected_hash in json.loads(receipt.read_text(encoding="utf-8"))[
            "files"
        ].items():
            path = provider / relative.replace("\\", "/")
            if not path.resolve().is_relative_to(provider.resolve()):
                raise ValueError(f"Invalid receipt path: {relative}")
            if hashlib.sha256(path.read_bytes()).hexdigest() != expected_hash:
                raise ValueError(f"Prepared ODBC artifact hash mismatch: {relative}")
    source = ROOT / "mssql_python_odbc"
    applied = 0
    for platform in ("windows", "linux", "macos"):
        incoming = provider / "libs" / platform
        if not incoming.is_dir():
            continue
        target = source / "libs" / platform
        for old in target.rglob("libmsodbcsql-18.6.so.2.1"):
            old.unlink()
        shutil.copytree(incoming, target, dirs_exist_ok=True)
        applied += 1
    if not applied:
        raise ValueError("Prepared ODBC artifact contains no platform binaries")
    version_file = source / "__init__.py"
    content, count = re.subn(
        r'^__version__ = "[^"]+"',
        f'__version__ = "{UNIX_VERSION}"',
        version_file.read_text(encoding="utf-8"),
        flags=re.MULTILINE,
    )
    if count != 1:
        raise ValueError("Expected one ODBC package version declaration")
    version_file.write_text(content, encoding="utf-8")


def receipt_files(provider):
    return {
        path.relative_to(provider).as_posix(): hashlib.sha256(path.read_bytes()).hexdigest()
        for path in sorted((provider / "libs").rglob("*"))
        if path.is_file()
    }


def windows_runtime_files(extracted, arch):
    machines = {"x86": {0x14C}, "x64": {0x8664}}

    def machine(path):
        data = path.read_bytes()
        offset = int.from_bytes(data[0x3C:0x40], "little")
        if data[:2] != b"MZ" or data[offset : offset + 4] != b"PE\0\0":
            raise ValueError(f"Invalid PE runtime: {path.name}")
        return int.from_bytes(data[offset + 4 : offset + 6], "little")

    candidates = [
        path.parent for path in extracted.rglob("msvcp140.dll") if machine(path) in machines[arch]
    ]
    if len(candidates) != 1:
        raise ValueError(f"Expected one official VC runtime directory for {arch}")
    files = sorted(candidates[0].glob("*.dll"))
    if not any(path.name == "vcruntime140.dll" for path in files):
        raise ValueError(f"Official {arch} runtime is missing vcruntime140.dll")
    if any(machine(path) not in machines[arch] for path in files):
        raise ValueError(f"Official runtime contains the wrong architecture for {arch}")
    return files


def prepare(platform, output):
    provider = output / "mssql_python_odbc"
    provider.mkdir(parents=True, exist_ok=True)
    shutil.copy2(ROOT / "mssql_python_odbc" / "__init__.py", provider / "__init__.py")
    shutil.copytree(
        ROOT / "mssql_python_odbc" / "libs" / platform,
        provider / "libs" / platform,
        dirs_exist_ok=True,
    )
    receipts = []
    with tempfile.TemporaryDirectory(prefix="odbc-download-") as scratch:
        scratch = Path(scratch)
        if platform == "windows":
            for arch, link in (("x64", "2378279"), ("arm64", "2378647"), ("x86", "2378646")):
                installer = scratch / f"{arch}.msi"
                digest = download(
                    f"https://go.microsoft.com/fwlink/?linkid={link}&clcid=0x409", installer
                )
                command = (
                    f"$s=Get-AuthenticodeSignature -LiteralPath '{installer}'; "
                    "if ($s.Status -ne 'Valid' -or $s.SignerCertificate.Subject "
                    "-notmatch 'O=Microsoft Corporation') { throw 'Invalid Microsoft signature' }"
                )
                subprocess.run(["powershell", "-NoProfile", "-Command", command], check=True)
                extracted = scratch / arch
                subprocess.run(
                    [
                        "msiexec",
                        "/a",
                        str(installer),
                        "/qn",
                        f"TARGETDIR={extracted}",
                        "IACCEPTMSODBCSQLLICENSETERMS=YES",
                    ],
                    check=True,
                )
                system = extracted / "Windows" / "System32"
                target = provider / "libs" / "windows" / arch
                for name in ("msodbcsql18.dll", "msodbcdiag18.dll", "mssql-auth.dll"):
                    shutil.copy2(system / name, target / name)
                shutil.copy2(
                    system / "1033" / "msodbcsqlr18.rll", target / "1033" / "msodbcsqlr18.rll"
                )
                if arch in ("x64", "x86"):
                    for runtime in windows_runtime_files(extracted, arch):
                        shutil.copy2(runtime, target / "vcredist" / runtime.name)
                else:
                    # The ARM64 driver MSI embeds only x86/x64 VC runtime DLLs.
                    print(
                        "ARM64 CRT unchanged: the official driver installer supplies no ARM64 "
                        "CRT. Clean-machine ARM64 runtime qualification remains outstanding.",
                        flush=True,
                    )
                command = (
                    f"$v=(Get-Item -LiteralPath '{target / 'msodbcsql18.dll'}').VersionInfo; "
                    "if ($v.FileMajorPart -ne 2018 -or $v.FileMinorPart -ne 187 "
                    "-or $v.FileBuildPart -ne 1 -or $v.FilePrivatePart -ne 1) "
                    "{ throw 'Unexpected driver file version' }"
                )
                subprocess.run(["powershell", "-NoProfile", "-Command", command], check=True)
                receipts.append({"arch": arch, "version": WINDOWS_VERSION, "sha256": digest})
        elif platform == "linux":
            for distro, arch, url, expected_hash in PACKAGES:
                package = scratch / f"{distro}-{arch}-{url.rsplit('/', 1)[1]}"
                download(url, package, expected_hash)
                archive = package
                if package.suffix == ".deb":
                    tar = shutil.which("bsdtar") or shutil.which("tar")
                    members = subprocess.check_output(
                        [tar, "-tf", str(package)], text=True
                    ).splitlines()
                    (data_member,) = [name for name in members if name.startswith("data.tar")]
                    archive = scratch / f"{distro}-{arch}-{data_member}"
                    archive.write_bytes(
                        subprocess.check_output([tar, "-xOf", str(package), data_member])
                    )
                target = provider / "libs" / "linux" / distro / arch
                old = target / "lib" / "libmsodbcsql-18.6.so.2.1"
                old.unlink()
                driver = target / "lib" / "libmsodbcsql-18.7.so.2.1"
                driver.write_bytes(member_bytes(archive, "lib64/libmsodbcsql-18.7.so.2.1"))
                driver.chmod(0o755)
                subprocess.run(["patchelf", "--set-rpath", "$ORIGIN", str(driver)], check=True)
                (target / "share" / "resources" / "en_US" / "msodbcsqlr18.rll").write_bytes(
                    member_bytes(archive, "share/resources/en_US/msodbcsqlr18.rll")
                )
                (target / "lib" / "MICROSOFT_ODBC_DRIVER_FOR_SQL_SERVER_LICENSE.txt").write_bytes(
                    member_bytes(archive, "LICENSE.txt")
                )
                receipts.append(
                    {
                        "distro": distro,
                        "arch": arch,
                        "version": UNIX_VERSION,
                        "sha256": expected_hash,
                    }
                )
        else:
            for arch, url, expected_hash in MAC_PACKAGES:
                package = scratch / f"{arch}.tar.gz"
                download(url, package, expected_hash)
                target = provider / "libs" / "macos" / arch
                driver = target / "lib" / "libmsodbcsql.18.dylib"
                driver.chmod(0o644)
                driver.write_bytes(member_bytes(package, "lib/libmsodbcsql.18.dylib"))
                resource = (
                    target / "share" / "msodbcsql18" / "resources" / "en_US" / "msodbcsqlr18.rll"
                )
                resource.chmod(0o644)
                resource.write_bytes(
                    member_bytes(package, "share/msodbcsql18/resources/en_US/msodbcsqlr18.rll")
                )
                receipts.append({"arch": arch, "version": UNIX_VERSION, "sha256": expected_hash})
            apply(provider)
            subprocess.run(
                ["bash", str(ROOT / "mssql_python" / "pybind" / "configure_dylibs.sh")], check=True
            )
            shutil.copytree(
                ROOT / "mssql_python_odbc" / "libs" / "macos",
                provider / "libs" / "macos",
                dirs_exist_ok=True,
            )
    (output / "receipt.json").write_text(
        json.dumps(
            {"platform": platform, "packages": receipts, "files": receipt_files(provider)},
            indent=2,
        ),
        encoding="utf-8",
    )


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--platform", choices=("windows", "linux", "macos"))
    parser.add_argument("--output", type=Path)
    parser.add_argument("--apply", type=Path)
    args = parser.parse_args()
    if args.apply:
        apply(args.apply / "mssql_python_odbc")
    elif args.platform and args.output:
        prepare(args.platform, args.output)
    else:
        parser.error("Specify --apply or both --platform and --output")
