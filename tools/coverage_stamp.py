"""Bind a successful AMD64 coverage report to its source and actual fixture bytes."""

import hashlib
import json
import os
import sys
from pathlib import Path

ROOTS = (".github", "debian", "src", "tests", "tools", "systemd", "containers")
FILES = (
    "AGENTS.md",
    "QUALITY.md",
    "COPYING",
    "Cargo.toml",
    "Cargo.lock",
    "rust-toolchain.toml",
    "README.md",
    "Makefile",
    "Doxyfile",
)
FIXTURES = ("pcm", "pcm_header", "opus", "turnserver")


def sha(path):
    with path.open("rb") as handle:
        return hashlib.file_digest(handle, "sha256").hexdigest()


def digest(payload):
    return hashlib.sha256(json.dumps(payload, sort_keys=True).encode()).hexdigest()


def source(root):
    paths = [root / name for name in FILES]
    paths.extend(
        path
        for directory in ROOTS
        for path in (root / directory).rglob("*")
        if path.is_file() and "__pycache__" not in path.parts
    )
    return digest(
        [(path.relative_to(root).as_posix(), sha(path)) for path in sorted(paths)]
    )


def inputs(root, toolchain, fixtures):
    native = os.environ.get("RPT_ADVANCED_LIBDIR", "")
    return {
        "source": source(root),
        "toolchain": toolchain,
        "image": os.environ.get("RPTADV_QUALITY_IMAGE", ""),
        "rustflags": os.environ.get("RUSTFLAGS", ""),
        "native_providers": {
            str(path): sha(path)
            for path in sorted(Path(native).glob("*.so*"))
            if native and path.is_file()
        },
        "fixtures": {
            name: [str(path.resolve(strict=True)), sha(path)]
            for name, path in zip(FIXTURES, fixtures, strict=True)
        },
    }


def main():
    mode, toolchain, report, *args = sys.argv[1:]
    fixtures = [Path(arg) for arg in args[: len(FIXTURES)]]
    report = Path(report)
    stamp = report.with_name("native-evidence.json")
    try:
        before = inputs(Path.cwd(), toolchain, fixtures)
        key = digest(before)
        if mode == "inputs":
            print(key)
            return
        actual = {**before, "report": sha(report)}
        if mode == "record":
            if key != args[len(FIXTURES)]:
                raise ValueError(
                    "source or native inputs changed during the instrumented suite"
                )
            temp = stamp.with_suffix(".tmp")
            temp.write_text(json.dumps(actual, indent=2) + "\n", encoding="utf-8")
            temp.replace(stamp)
        elif mode == "verify":
            if json.loads(stamp.read_text(encoding="utf-8")) != actual:
                raise ValueError(
                    "coverage source, report, or native fixture identity changed"
                )
            print("Verified exact prior instrumented workspace report; no test rerun.")
        else:
            raise ValueError(f"unknown coverage evidence operation: {mode}")
    except (OSError, ValueError) as error:
        raise SystemExit(
            f"{error}. Run make coverage-generate to regenerate evidence."
        ) from error


if __name__ == "__main__":
    main()
