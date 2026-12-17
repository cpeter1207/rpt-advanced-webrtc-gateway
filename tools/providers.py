"""Extract signed native prerequisites in an isolated CI workspace."""

import hashlib
import subprocess
import sys
import tempfile
from pathlib import Path

ARCHIVE = "https://cpeter1207.github.io/USBRadioPlus"
# USBRadioPlus release key A0D5 A79E 0F5C 45E9 E636 7995 0951 502B AC79 5E55.
KEY_SHA256 = "5b02cd45e62d65e93541ad0ad3f55598cdd05f1a8c175f6407c018b72422524b"
CONTROLLER = "0.1.0~alpha30-1"
GATEWAY_PCM = "0.1.0~alpha2-1"
PROVIDERS = {
    "librptadv-gateway-pcm-dev": GATEWAY_PCM,
    "librptadv-gateway-pcm1": GATEWAY_PCM,
    "librptadv-jitter-adapter-dev": CONTROLLER,
    "librptadv-jitter-adapter1": CONTROLLER,
    "librptadv-codec-dev": "0.1.0~alpha2",
    "librptadv-codec-opus1": "0.1.0~alpha2",
}


def read(*args):
    return subprocess.check_output(args, text=True).strip()


def extract(packages, destination):
    """Verify the native package set and matching jitter versions together."""
    arch = read("dpkg", "--print-architecture")
    selected = {}
    for archive in packages.glob("*.deb"):
        name = read("dpkg-deb", "-f", archive, "Package")
        version = read("dpkg-deb", "-f", archive, "Version")
        if read("dpkg-deb", "-f", archive, "Architecture") != arch:
            raise ValueError("foreign SDK architecture")
        if name not in PROVIDERS or name in selected:
            raise ValueError("unexpected or duplicate SDK input")
        subprocess.run(
            ["dpkg", "--compare-versions", version, "ge", PROVIDERS[name]], check=True
        )
        selected[name] = (version, archive)
    if selected.keys() != PROVIDERS.keys():
        raise ValueError("incomplete SDK package set")
    if len({selected[n][0] for n, v in PROVIDERS.items() if v == CONTROLLER}) != 1:
        raise ValueError("mixed controller releases")
    if len({selected[n][0] for n, v in PROVIDERS.items() if v == GATEWAY_PCM}) != 1:
        raise ValueError("mixed Gateway PCM SDK releases")
    for version, archive in selected.values():
        print(archive.name, version)
        subprocess.run(["dpkg-deb", "-x", archive, destination], check=True)


def prepare(destination):
    """Use only the project's signed APT index, without installing a service."""
    destination.parent.mkdir(parents=True, exist_ok=True)
    if destination.exists():
        raise ValueError("clear incomplete SDK staging before retrying")
    with tempfile.TemporaryDirectory(dir=destination.parent) as temporary:
        root = Path(temporary).resolve()
        # APT's verifier may run under _apt even in a root-owned CI container.
        root.chmod(0o755)
        key = root / "archive.gpg"
        subprocess.run(
            ["curl", "-fsSL", f"{ARCHIVE}/usbradioplus-archive-keyring.gpg", "-o", key],
            check=True,
        )
        if hashlib.sha256(key.read_bytes()).hexdigest() != KEY_SHA256:
            raise ValueError("unexpected signing key")
        key.chmod(0o644)
        source = root / "release.list"
        source.write_text(f"deb [signed-by={key}] {ARCHIVE} trixie main\n")
        (root / "lists/partial").mkdir(parents=True)
        apt = [
            "apt-get",
            "-o",
            f"Dir::Etc::sourcelist={source}",
            "-o",
            "Dir::Etc::sourceparts=-",
            "-o",
            "Dir::State::status=/dev/null",
            "-o",
            f"Dir::State::lists={root / 'lists'}",
            "-o",
            "APT::Update::Error-Mode=any",
            "-o",
            "Dir::Cache::pkgcache=",
            "-o",
            "Dir::Cache::srcpkgcache=",
        ]
        subprocess.run([*apt, "update"], cwd=root, check=True)
        subprocess.run([*apt, "download", *PROVIDERS], cwd=root, check=True)
        sdk = root / "sdk"
        extract(root, sdk)
        (sdk / ".ready").touch()
        sdk.rename(destination)


if __name__ == "__main__":
    prepare(Path(sys.argv[1]))
