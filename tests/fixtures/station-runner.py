"""Run the station integration tests as an ordinary, uniquely named service UID."""

import os
import pwd
import shutil
import subprocess
import sys
import tempfile
from pathlib import Path


def stage_file(source: Path, destination: Path) -> Path:
    shutil.copyfile(source, destination)
    destination.chmod(0o755)
    return destination


def main() -> int:
    executable = Path(sys.argv[1]).resolve(strict=True)
    if os.geteuid() or not executable.name.startswith("station-"):
        os.execv(executable, sys.argv[1:])
    # Match the native controller reviewer. The extracted package and Cargo
    # build may live in private staging directories, so copy only the two
    # executables and their test providers to a traversable parent.
    user = pwd.getpwnam("nobody")
    name = "rpt-advanced-webrtc-gateway"
    worker = Path(
        os.environ.get("WEBRTC_WORKER_UNDER_TEST", executable.parent.parent / name)
    )
    environment = os.environ.copy()
    with tempfile.TemporaryDirectory(prefix="rptadv-browser-", dir="/tmp") as temp:
        stage = Path(temp)
        stage.chmod(0o711)
        work = stage / "work"
        work.mkdir(mode=0o700)
        os.chown(work, user.pw_uid, user.pw_gid)
        test = stage_file(executable, stage / "station")
        environment.update(
            WEBRTC_WORKER_UNDER_TEST=str(stage_file(worker, stage / name)),
            HOME=str(work),
            TMPDIR=str(work),
        )
        if sdk := environment.get("SDK"):
            arch = subprocess.check_output(
                ["dpkg-architecture", "-qDEB_HOST_MULTIARCH"], text=True
            ).strip()
            lib = Path(sdk) / "usr/lib" / arch
            for provider in [
                lib / "librptadv_gateway_pcm.so.1",
                lib / "librptadv_codec_opus.so.1",
                lib / "rpt_advanced/librptadv_jitter_adapter.so.1",
            ]:
                stage_file(provider, stage / provider.name)
            environment["LD_LIBRARY_PATH"] = str(stage)
        template = environment.get("LLVM_PROFILE_FILE")
        if template:
            environment["LLVM_PROFILE_FILE"] = str(work / Path(template).name)
        command = [
            "setpriv",
            f"--reuid={user.pw_uid}",
            f"--regid={user.pw_gid}",
            "--clear-groups",
            test,
            *sys.argv[2:],
        ]
        result = subprocess.run(
            command, env=environment, cwd=work, timeout=90, check=False
        )
        if template:
            profiles = list(work.glob("*.profraw"))
            if not profiles:
                raise RuntimeError("missing station coverage profiles")
            for profile in profiles:
                target = Path(template).parent / f"station-{os.getpid()}-{profile.name}"
                with profile.open("rb") as source, target.open("xb") as output:
                    shutil.copyfileobj(source, output)
        return result.returncode


if __name__ == "__main__":
    sys.exit(main())
