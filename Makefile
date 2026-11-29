# ==============================================================================
# Robinhood Chain SeaDrop HFT Mint Bot Makefile
# High-Frequency Machine-Tuned Build & Execution Automation Suite
# ==============================================================================

# Target binary path
BINARY         := ./target/release/robinhood-mint-bot
CONFIG         ?= config.toml
SAMPLES        ?= 300
OFFSETS        ?= -30,-20,-10,0,10,20,30
PROBES         ?= 30
PRESTAGE_LEAD  ?= 25
PRESTAGE_PAIRS ?= 50
PRESTAGE_OFFSET?= 0
PROVIDER_RPC   ?= https://rpc.mainnet.chain.robinhood.com
FEED_URL       ?= wss://feed.mainnet.chain.robinhood.com
COUNT          ?= 20
CAPTURE_FILE   ?= captured_feed.jsonl

# Host-specific CPU microarchitecture tuning:
# Enables all instruction set extensions of the current CPU (AVX2, AVX-512, BMI, NEON, AES, etc.)
# and optimizes pipeline scheduling specifically for the host hardware.
RUSTFLAGS      ?= -C target-cpu=native

.DEFAULT_GOAL  := help
.PHONY: help build release setcap test check fmt lint verify verify-l1 benchmark benchmark-all az-map kernel-isolation stream probe-smoke prestage prestage-smoke calibrate calibrate-narrow recon run capture verify-feed reconcile deploy clean

help:
	@echo ""
	@echo "=============================================================================="
	@echo " 🚀 ROBINHOOD SEADROP MINT BOT - AUTOMATION CONTROL PANEL"
	@echo "=============================================================================="
	@echo " Build & Verification:"
	@echo "   make build              - Compile release binary with 'target-cpu=native' optimizations"
	@echo "   make setcap             - Grant Linux capabilities (CAP_NET_ADMIN, CAP_SYS_NICE, CAP_IPC_LOCK)"
	@echo "   make test               - Run all unit tests (crypto, timing, boundary, etc.)"
	@echo "   make check              - Fast syntax and type checking via cargo check"
	@echo "   make fmt                - Format the tree with rustfmt"
	@echo "   make lint               - Quality gate: fmt --check + clippy -D warnings"
	@echo "   make verify             - lint + test + deslop-please architectural lints"
	@echo "   make deploy HOST=...    - Rapid deployment to AWS EC2 (files sync, OS setup, native build)"
	@echo "   make clean              - Remove build artifacts and temporary files"
	@echo ""
	@echo " 10-Step Operational Workflow:"
	@echo "   make verify-l1          - Step 2: Verify Sequencer authority in Ethereum L1 Inbox"
	@echo "   make stream             - Step 3: Passive stream stability analysis (default SAMPLES=1000)"
	@echo "   make benchmark          - Step 4: Multi-route Sequencer Ingress latency benchmark (default SAMPLES=$(SAMPLES))"
	@echo "   make benchmark-all      - Step 4b: Multi-route Ingress & Provider RPC benchmark"
	@echo "   make az-map             - Step 4c: Print ZoneName <-> ZoneId map (physical AZs)"
	@echo "   make kernel-isolation   - Step 4d: Opt-in GRUB/IRQ/XPS isolation (requires reboot)"
	@echo "   make probe-smoke        - Step 5: Quick 10-probe sanity test of target-boundary classification"
	@echo "   make prestage           - Step 5b: Zero-gas A/B test of last-byte TLS pre-staging (LEAD=$(PRESTAGE_LEAD)ms, PAIRS=$(PRESTAGE_PAIRS))"
	@echo "   make prestage-smoke     - Step 5c: Quick 10-pair pre-staging sanity test"
	@echo "   make calibrate          - Step 6: Coarse calibration (7x30 RBD: OFFSETS='$(OFFSETS)' PROBES=$(PROBES))"
	@echo "   make calibrate-narrow   - Step 7: Narrow-range sweep (offsets 0..20 by 2ms, 100 probes each)"
	@echo "   make recon              - Step 9: Pre-flight SeaDrop contract inspection, fees & simulation"
	@echo "   make run                - Step 10: Launch production mint race with 5-stage verification"
	@echo ""
	@echo " Sequencer Feed Utilities:"
	@echo "   make capture            - Capture raw feed broadcast frames (COUNT=$(COUNT))"
	@echo "   make verify-feed        - Verify ECDSA signatureV2 on captured feed frames"
	@echo "   make reconcile          - Reconcile decoded feed frames against RPC blocks"
	@echo ""
	@echo " Custom Parameters:"
	@echo "   make benchmark SAMPLES=300"
	@echo "   make calibrate OFFSETS='-20,-10,0,10,20' PROBES=50"
	@echo "   make run CONFIG=custom_config.toml"
	@echo "=============================================================================="
	@echo ""

# Build with maximum machine-specific optimizations
build release:
	@echo "🔨 Building release binary with host CPU optimization (RUSTFLAGS='$(RUSTFLAGS)')..."
	RUSTFLAGS="$(RUSTFLAGS)" cargo build --release
	@echo "✅ Build complete: $(BINARY)"

setcap: $(BINARY)
	@echo "🛡️ Setting Linux capabilities (CAP_NET_ADMIN, CAP_SYS_NICE, CAP_IPC_LOCK)..."
	sudo setcap cap_net_admin,cap_sys_nice,cap_ipc_lock+ep $(BINARY)

test:
	@echo "🧪 Running unit test suite..."
	cargo test

fmt:
	@echo "🎨 Formatting the tree (rustfmt)..."
	cargo fmt --all

lint:
	@echo "🔎 Format check + clippy gate (-D warnings)..."
	cargo fmt --all -- --check
	cargo clippy --all-targets --all-features -- -D warnings

verify: lint test
	@echo "🏛️ Architectural lints (deslop-please)..."
	@if command -v deslop-please >/dev/null 2>&1; then deslop-please; else echo "deslop-please not installed — skipping"; fi

check:
	@echo "🔍 Checking codebase..."
	cargo check

verify-l1: $(BINARY)
	@echo "⛓️ Verifying Sequencer authorization on Ethereum L1 Inbox..."
	$(BINARY) verify-l1 --config $(CONFIG)

benchmark: $(BINARY)
	@echo "📡 Running multi-route Sequencer Ingress latency benchmark ($(SAMPLES) samples)..."
	$(BINARY) benchmark --config $(CONFIG) --samples $(SAMPLES)

benchmark-all: $(BINARY)
	@echo "📡 Running multi-route Ingress & Provider RPC benchmark ($(SAMPLES) samples)..."
	$(BINARY) benchmark --config $(CONFIG) --samples $(SAMPLES) --provider-rpc $(PROVIDER_RPC)

az-map:
	@chmod +x scripts/map_az.sh
	@./scripts/map_az.sh describe

kernel-isolation:
	@chmod +x scripts/apply_kernel_isolation.sh
	sudo ./scripts/apply_kernel_isolation.sh

stream calibrate-stream: $(BINARY)
	@echo "⏱️ Running passive feed stream calibration ($(if $(filter 300,$(SAMPLES)),1000,$(SAMPLES)) samples)..."
	$(BINARY) calibrate stream --config $(CONFIG) --samples $(if $(filter 300,$(SAMPLES)),1000,$(SAMPLES)) --feed-url $(FEED_URL)

probe-smoke: $(BINARY)
	@echo "🎯 Running smoke calibration test (10 probes)..."
	$(BINARY) calibrate probe --config $(CONFIG) --probes 10

prestage: $(BINARY)
	@echo "🧪 Running zero-gas TLS pre-staging A/B test (lead=$(PRESTAGE_LEAD)ms, pairs=$(PRESTAGE_PAIRS))..."
	$(BINARY) calibrate prestage --config $(CONFIG) --lead-ms $(PRESTAGE_LEAD) --pairs $(PRESTAGE_PAIRS) --offset-ms $(PRESTAGE_OFFSET)

prestage-smoke: $(BINARY)
	@echo "🧪 Running quick pre-staging A/B sanity test (10 pairs)..."
	$(BINARY) calibrate prestage --config $(CONFIG) --lead-ms $(PRESTAGE_LEAD) --pairs 10 --offset-ms $(PRESTAGE_OFFSET)

calibrate calibrate-coarse: $(BINARY)
	@echo "🎯 Running coarse timing calibration (offsets: $(OFFSETS), probes: $(PROBES))..."
	$(BINARY) calibrate --config $(CONFIG) --offsets $(OFFSETS) --probes-per-offset $(PROBES)

calibrate-narrow: $(BINARY)
	@echo "🎯 Running narrow-range timing calibration (offsets 0..20, 100 probes)..."
	$(BINARY) calibrate --config $(CONFIG) --offsets 0,2,4,6,8,10,12,14,16,18,20 --probes-per-offset 100

recon: $(BINARY)
	@echo "🔍 Running pre-flight contract reconnaissance & simulation..."
	$(BINARY) recon --config $(CONFIG)

run: $(BINARY)
	@echo "🏁 Launching production race with 5-stage verification..."
	$(BINARY) run --config $(CONFIG)

capture: $(BINARY)
	@echo "📡 Capturing $(COUNT) raw broadcast frames to $(CAPTURE_FILE)..."
	$(BINARY) capture -o $(CAPTURE_FILE) -c $(COUNT) --feed-url $(FEED_URL)

verify-feed: $(BINARY)
	@echo "🔐 Verifying ECDSA signatureV2 on $(CAPTURE_FILE)..."
	$(BINARY) verify -i $(CAPTURE_FILE)

reconcile: $(BINARY)
	@echo "🔍 Reconciling $(CAPTURE_FILE) against RPC blocks..."
	$(BINARY) reconcile -i $(CAPTURE_FILE)

# Rapid AWS EC2 Deployment
deploy:
	@chmod +x scripts/deploy.sh
	@./scripts/deploy.sh $(if $(HOST),-h $(HOST),) $(if $(KEY),-i $(KEY),) $(if $(USER),-u $(USER),) $(if $(PORT),-p $(PORT),) $(if $(DIR),-d $(DIR),) $(if $(filter false 0,$(SSH)),--no-ssh,)

clean:
	@echo "🧹 Cleaning build artifacts and logs..."
	cargo clean
	rm -f captured_feed.jsonl test_feed.jsonl
