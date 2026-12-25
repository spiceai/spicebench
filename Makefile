.PHONY: lint check test clippy fmt fmt-check clippy-fix fix build build-dev install install-dev

# Run all CI checks (matches .github/workflows/pr.yml)
lint: check test clippy

# Individual check targets
check:
	cargo check --locked --workspace

test:
	cargo test --locked -p spicebench

clippy:
	cargo clippy --locked -p spicebench --all-targets -- -D warnings

# Format checking
fmt-check:
	cargo fmt --all -- --check

# Fix targets
fmt:
	cargo fmt --all

clippy-fix:
	cargo clippy --locked -p spicebench --all-targets --fix --allow-dirty --allow-staged

# Run all fixes
fix: fmt clippy-fix

################################################################################
# Build targets                                                                #
################################################################################

build:
	cargo build --locked --release -p spicebench

build-dev:
	cargo build --locked -p spicebench

################################################################################
# Install targets                                                              #
################################################################################

install: build
	mkdir -p ~/.spice/bin
	install -m 755 target/release/spicebench ~/.spice/bin/spicebench

install-dev: build-dev
	mkdir -p ~/.spice/bin
	install -m 755 target/debug/spicebench ~/.spice/bin/spicebench
