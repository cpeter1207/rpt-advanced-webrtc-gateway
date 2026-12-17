# Quality and releases

Use Debian 13 on amd64 and arm64. Rust 1.88 is pinned by rust-toolchain.toml.
Install the package build dependencies, Doxygen, Ruff, ShellCheck, Clippy,
rustfmt and the pinned nightly LLVM tools. Signed provider SDKs can be
extracted to an isolated build directory with tools/providers.py. No station
service should be started during the build.

Run make lint static-analysis before a push. Run make docs, make test,
make install-check, make debian-package-check and make coverage for a release.
The coverage gate requires all production lines and branch outcomes. The native
Opus and coturn cases run separately from the ordinary Rust suite. Keep private
network namespace support available for those tests. Always check that the
extracted package runs the same worker fixture and installs its socket inactive.

Rebase open branches on main regularly. Merge only after full required checks.
Cut a release from the verified merge, check both signed package indexes and
test upgrade, reinstall and rollback before station activation.
