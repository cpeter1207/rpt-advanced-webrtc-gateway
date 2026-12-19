# SPDX-License-Identifier: GPL-2.0-or-later
.DEFAULT_GOAL := all
PACKAGE := rpt-advanced-webrtc-gateway
TURNSERVER ?= /usr/bin/turnserver
PYTHON ?= python3
PACKAGE_VERSION ?= 0.1.0-alpha3
SOURCE := $(PACKAGE)-$(PACKAGE_VERSION)
MULTIARCH := $(shell dpkg-architecture -qDEB_HOST_MULTIARCH)
CARGO_TARGET_DIR ?= $(CURDIR)/target
export CARGO_TARGET_DIR
export RUSTFLAGS ?= -Dwarnings
export RUSTDOCFLAGS ?= -Dwarnings
export RUST_TEST_THREADS := 1
export PYTHONDONTWRITEBYTECODE := 1
COVERAGE_TOOLCHAIN ?= nightly-2025-06-24

# The service rejects a root station identity. Use the same unprivileged
# integration fixture for Cargo, the extracted package and LLVM coverage.
ifeq ($(shell id -u),0)
RUNNER_ENV := CARGO_TARGET_$(shell rustc -vV | sed -n 's/^host: //p' | tr 'a-z-' 'A-Z_')_RUNNER
export $(RUNNER_ENV) := $(PYTHON) $(CURDIR)/tests/fixtures/station-runner.py
endif

# On a normal Debian build use installed packages. Shared CI extracts the
# signed SDK into its workspace and never installs a competing controller.
ifneq ($(RPTADV_QUALITY_IMAGE),)
export SDK ?= $(CURDIR)/build/sdk
endif
ifneq ($(SDK),)
SDK_STAMP := $(SDK)/.ready
export C_INCLUDE_PATH := $(SDK)/usr/include$(if $(C_INCLUDE_PATH),:$(C_INCLUDE_PATH))
export RPTADV_CODEC_INCLUDE := $(SDK)/usr/include/rptadv-codec
export RPTADV_GATEWAY_PCM_INCLUDE := $(SDK)/usr/include
export RPTADV_TEST_WEBRTC_OPUS := $(SDK)/usr/lib/$(MULTIARCH)/librptadv_codec_opus.so.1
export RPT_ADVANCED_LIBDIR := $(SDK)/usr/lib/$(MULTIARCH)/rpt_advanced
export LD_LIBRARY_PATH := $(RPT_ADVANCED_LIBDIR):$(SDK)/usr/lib/$(MULTIARCH):$(SDK)/usr/lib$(if $(LD_LIBRARY_PATH),:$(LD_LIBRARY_PATH))
SDK_PROFILE := -Ppkg.rpt-advanced-webrtc-gateway.sdk
$(SDK_STAMP):
	python3 tools/providers.py "$(SDK)"
else
export RPT_ADVANCED_LIBDIR ?= /usr/lib/$(MULTIARCH)/rpt_advanced
export RPTADV_GATEWAY_PCM_INCLUDE ?= /usr/include
export RPTADV_TEST_WEBRTC_OPUS ?= /usr/lib/$(MULTIARCH)/librptadv_codec_opus.so.1
export LD_LIBRARY_PATH := $(RPT_ADVANCED_LIBDIR)$(if $(LD_LIBRARY_PATH),:$(LD_LIBRARY_PATH))
endif

.PHONY: all quality lint static-analysis docs test test-turn coverage coverage-generate install install-check platform-verify debian-package-check dist clean prepare-native
prepare-native: $(SDK_STAMP)
	cargo fetch --locked --target "$$(rustc -vV | sed -n "s/^host: //p")"

all: $(SDK_STAMP)
	cargo build --locked --release -p $(PACKAGE)

quality: lint static-analysis docs

lint:
	cargo fmt --all -- --check
	ruff check tests tools
	ruff format --check tests tools
	shellcheck tests/*.sh
	python3 tests/test_coverage_export.py
	python3 tests/test_coverage_stamp.py

static-analysis: $(SDK_STAMP)
	cargo clippy --workspace --locked --all-targets -- -D warnings

docs: $(SDK_STAMP)
	mkdir -p build
	doxygen Doxyfile
	cargo doc --workspace --no-deps --locked

test: $(SDK_STAMP)
	cargo test --locked --workspace --all-targets --no-fail-fast
	cargo test --locked --lib -- --ignored --exact webrtc::opus::tests::released_opus_negotiates_and_exports_frames_and_provenance
	$(MAKE) test-turn

test-turn:
	$(PYTHON) tests/fixtures/run-webrtc-turn.py "$(TURNSERVER)"

COVERAGE_INPUTS = "$(if $(SDK),$(SDK),)/usr/lib/$(MULTIARCH)/librptadv_gateway_pcm.so.1" \
	"$(RPTADV_GATEWAY_PCM_INCLUDE)/rptadv_gateway_pcm_v1.h" "$(RPTADV_TEST_WEBRTC_OPUS)" "$(TURNSERVER)"

coverage-generate: $(SDK_STAMP)
	mkdir -p build/coverage
	rm -f build/coverage/native-evidence.json
	set -eu; inputs_hash=$$(python3 tools/coverage_stamp.py inputs "$(COVERAGE_TOOLCHAIN)" build/coverage/rust.json $(COVERAGE_INPUTS)); saved_flags="$$RUSTFLAGS"; \
		export RUSTUP_TOOLCHAIN=$(COVERAGE_TOOLCHAIN); \
		export CARGO_TARGET_DIR="$(abspath $(CARGO_TARGET_DIR))/llvm-cov-target"; \
		eval "$$(cargo llvm-cov show-env --branch --export-prefix)"; \
		cargo llvm-cov clean --workspace; \
		$(MAKE) test; \
		python3 tests/export_rust_coverage.py cargo llvm-cov report \
		  --ignore-filename-regex '(/tests[/.]|_tests\.rs$$|/build\.rs$$)' \
		  --json --output-path build/coverage/rust.json; \
		python3 tests/coverage_gate.py build/coverage/rust.json; \
		RUSTFLAGS="$$saved_flags" python3 tools/coverage_stamp.py record "$(COVERAGE_TOOLCHAIN)" \
		  build/coverage/rust.json $(COVERAGE_INPUTS) "$$inputs_hash"

coverage:
	python3 tools/coverage_stamp.py verify "$(COVERAGE_TOOLCHAIN)" build/coverage/rust.json $(COVERAGE_INPUTS)
	python3 tests/coverage_gate.py build/coverage/rust.json

install: all
	install -Dm755 "$(CARGO_TARGET_DIR)/release/$(PACKAGE)" "$(DESTDIR)/usr/libexec/$(PACKAGE)"
	install -Dm644 systemd/$(PACKAGE).socket "$(DESTDIR)/usr/lib/systemd/system/$(PACKAGE).socket"
	sed 's|@MULTIARCH@|$(MULTIARCH)|g' systemd/$(PACKAGE)@.service >"$(DESTDIR)/usr/lib/systemd/system/$(PACKAGE)@.service"
	chmod 0644 "$(DESTDIR)/usr/lib/systemd/system/$(PACKAGE)@.service"

install-check: all
	+set -eu; stage=$$(mktemp -d); trap 'rm -rf "$$stage"' EXIT; \
		$(MAKE) DESTDIR="$$stage" install; sh tests/installed.sh "$$stage"

dist:
	mkdir -p build
	tar --exclude=__pycache__ --transform 's,^,$(SOURCE)/,' -czf build/$(SOURCE).tar.gz \
		AGENTS.md QUALITY.md COPYING Cargo.toml Cargo.lock rust-toolchain.toml README.md \
		Makefile Doxyfile .github containers src tests tools systemd debian

debian-package-check: dist $(SDK_STAMP)
	mkdir -p build/debian-source
	+set -eu; stage=$$(mktemp -d); trap 'rm -rf "$$stage"' EXIT; \
		tar -xzf build/$(SOURCE).tar.gz -C "$$stage"; \
		find "$$stage/$(SOURCE)/debian" -type f -exec chmod 0644 {} +; \
		chmod 0755 "$$stage/$(SOURCE)/debian/rules"; \
		(cd "$$stage/$(SOURCE)" && DEB_BUILD_OPTIONS="nocheck $(DEB_BUILD_OPTIONS)" dpkg-buildpackage -us -uc -b $(SDK_PROFILE)); \
		cp "$$stage"/*.deb build/debian-source/
	sh tests/package-check.sh build/debian-source/$(PACKAGE)_*.deb

ifeq ($(MULTIARCH),x86_64-linux-gnu)
platform-verify: coverage-generate
else
platform-verify: test
endif
	+$(MAKE) install-check debian-package-check

clean:
	cargo clean --target-dir "$(CURDIR)/target"
