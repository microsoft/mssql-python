"""Extract pinned official SDK headers for compilation, never for redistribution."""

import argparse
import hashlib
import io
from pathlib import Path
import shutil
import subprocess
import sys
import tarfile
import tempfile
import urllib.request

SDK_PACKAGES = {
    "win32": (
        "https://go.microsoft.com/fwlink/?linkid=2378279&clcid=0x409",
        "21ef69e4b942f18aced55fa7c3a8d7263004e113a96690bac7509645e1b1a310",
        "618d50f5e3ba54c5348cebd9e4ec6fb758e59b4edf506f4c81b7ff37d31b402d",
    ),
    "linux": (
        "https://packages.microsoft.com/debian/12/prod/pool/main/m/msodbcsql18/"
        "msodbcsql18_18.7.2.1-1_amd64.deb",
        "c739ba71614ca757ff8946d1c5723725c326720906b410daee155ce79fa816fa",
        "c0152a0a2e8683ea9efcefa519ce6d07f6f8835317485eec355f4a643ef63771",
    ),
    "darwin": (
        "https://download.microsoft.com/download/e8d4ab88-5329-404e-8dfc-0b747233dd65/"
        "msodbcsql18-18.7.2.1-arm64.tar.gz",
        "dc521c0a0a25cfd443137eeec29722d948e707802f52471e8232def7efafab77",
        "c0152a0a2e8683ea9efcefa519ce6d07f6f8835317485eec355f4a643ef63771",
    ),
}


def verify(data, expected, description):
    if hashlib.sha256(data).hexdigest() != expected:
        raise ValueError(f"{description} SHA256 mismatch")
    return data


def archive_header(data):
    with tarfile.open(fileobj=io.BytesIO(data)) as archive:
        matches = [item for item in archive.getmembers() if item.name.endswith("/msodbcsql.h")]
        if len(matches) != 1 or not matches[0].isfile():
            raise ValueError("Expected exactly one regular SDK header in the official archive")
        with archive.extractfile(matches[0]) as source:
            return source.read()


def prepare(output, package=None, system=None):
    system = system or sys.platform
    url, package_hash, header_hash = SDK_PACKAGES[system]
    target = output / "msodbcsql.h"
    if target.is_file() and hashlib.sha256(target.read_bytes()).hexdigest() == header_hash:
        return target
    with tempfile.TemporaryDirectory(prefix="mssql-odbc-sdk-") as scratch:
        scratch = Path(scratch)
        if package is None:
            request = urllib.request.Request(url, headers={"User-Agent": "mssql-python-sdk"})
            with urllib.request.urlopen(request, timeout=120) as response:
                data = response.read(25 * 1024 * 1024 + 1)
        else:
            data = package.read_bytes()
        verify(data, package_hash, "Official SDK package")
        if system == "win32":
            installer = scratch / "sdk.msi"
            installer.write_bytes(data)
            extracted = scratch / "extracted"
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
                timeout=120,
            )
            headers = list(extracted.rglob("msodbcsql.h"))
            if not headers:
                raise ValueError("Official installer contains no SDK header")
            for header in headers:
                verify(header.read_bytes(), header_hash, "Official SDK header")
            content = headers[0].read_bytes()
        elif system == "linux":
            archive = scratch / "sdk.deb"
            archive.write_bytes(data)
            ar = shutil.which("ar")
            if ar is None:
                raise RuntimeError("ar (binutils) is required to extract the official SDK package")
            members = subprocess.check_output([ar, "t", str(archive)], text=True).splitlines()
            payloads = [name for name in members if name.startswith("data.tar")]
            if len(payloads) != 1:
                raise ValueError("Expected one data archive in the official SDK package")
            content = archive_header(subprocess.check_output([ar, "p", str(archive), payloads[0]]))
        else:
            content = archive_header(data)
        verify(content, header_hash, "Official SDK header")
        output.mkdir(parents=True, exist_ok=True)
        target.write_bytes(content)
    print(f"Verified official ODBC 18.7 SDK header: {target}", flush=True)
    return target


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument(
        "--package", type=Path, help="Pre-downloaded, hash-verified official package"
    )
    args = parser.parse_args()
    prepare(args.output, args.package)
