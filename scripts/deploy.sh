#!/usr/bin/env bash
# ==============================================================================
# Robinhood Chain SeaDrop HFT Mint Bot — AWS EC2 Rapid Deployment Suite
# Transmits project files, provisions HFT OS/kernel stack, and builds release binary
# ==============================================================================

set -euo pipefail

# ANSI Color formatting
RED=$'\033[0;31m'
GREEN=$'\033[0;32m'
YELLOW=$'\033[1;33m'
BLUE=$'\033[0;34m'
CYAN=$'\033[0;36m'
BOLD=$'\033[1m'
NC=$'\033[0m'

# Default values
SSH_USER=""
SSH_HOST=""
SSH_KEY=""
SSH_PORT="22"
REMOTE_DIR="robinhood-mint-bot"
SKIP_SETUP="false"
SKIP_BUILD="false"
SKIP_SETCAP="false"
RUN_TESTS="false"
AUTO_ATTACH="true"

# Locate repo root (directory containing Cargo.toml)
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "$SCRIPT_DIR/.." && pwd)"

# Function: Display usage banner
show_help() {
  cat << EOF
${BOLD}==============================================================================${NC}
${BOLD} 🚀 ROBINHOOD SEADROP HFT BOT — AWS RAPID DEPLOYMENT SCRIPT${NC}
${BOLD}==============================================================================${NC}

${CYAN}Usage:${NC}
  ./scripts/deploy.sh [OPTIONS]
  ./scripts/deploy.sh <user@host> <ssh_key_path> [OPTIONS]

${CYAN}Options:${NC}
  -h, --host <host>          AWS Host / IP or user@host (e.g. ubuntu@3.14.15.92)
  -i, -k, --key <path>       Path to SSH private key (.pem, id_rsa, id_ed25519)
  -u, --user <user>          SSH user (default: parsed from host, or 'ubuntu')
  -p, --port <port>          SSH port (default: 22)
  -d, --dir <remote_dir>     Remote deployment directory (default: ~/robinhood-mint-bot)
  --no-ssh, --no-attach      Do NOT enter interactive SSH shell at the end (default: enters SSH)
  --ssh, --attach            Enter interactive SSH shell at the end (default: enabled)
  --skip-setup               Skip machine tuning & dependency setup (setup_aws_hft.sh)
  --skip-build               Skip Rust compilation on remote machine (files only)
  --skip-setcap              Skip assigning Linux capabilities (CAP_NET_ADMIN, etc.)
  --test                     Run 'make test' on remote machine after compilation
  --help                     Show this help message

${CYAN}Environment Variables (Alternative to flags):${NC}
  DEPLOY_HOST, DEPLOY_KEY, DEPLOY_USER, DEPLOY_PORT, DEPLOY_DIR, AUTO_ATTACH

${CYAN}Examples:${NC}
  ./scripts/deploy.sh -h ubuntu@3.14.15.92 -i ~/.ssh/aws-ohio.pem
  ./scripts/deploy.sh ubuntu@3.14.15.92 ~/.ssh/aws-ohio.pem
  ./scripts/deploy.sh -h 3.14.15.92 -i ~/.ssh/aws-ohio.pem --skip-setup
  ./scripts/deploy.sh (interactive mode — prompts for host and key)

EOF
  exit 0
}

# Parse positional and flagged arguments
POSITIONAL_ARGS=()

while [[ $# -gt 0 ]]; do
  case "$1" in
    -h|--host)
      SSH_HOST="$2"
      shift 2
      ;;
    -i|-k|--key)
      SSH_KEY="$2"
      shift 2
      ;;
    -u|--user)
      SSH_USER="$2"
      shift 2
      ;;
    -p|--port)
      SSH_PORT="$2"
      shift 2
      ;;
    -d|--dir)
      REMOTE_DIR="$2"
      shift 2
      ;;
    --no-ssh|--no-attach)
      AUTO_ATTACH="false"
      shift
      ;;
    --ssh|--attach)
      AUTO_ATTACH="true"
      shift
      ;;
    --skip-setup)
      SKIP_SETUP="true"
      shift
      ;;
    --skip-build)
      SKIP_BUILD="true"
      shift
      ;;
    --skip-setcap)
      SKIP_SETCAP="true"
      shift
      ;;
    --test)
      RUN_TESTS="true"
      shift
      ;;
    --help)
      show_help
      ;;
    -*)
      echo "${RED}[-] Unknown option: $1${NC}"
      show_help
      ;;
    *)
      POSITIONAL_ARGS+=("$1")
      shift
      ;;
  esac
done

# Fallback to positional arguments if flags were not used
if [ -z "$SSH_HOST" ] && [ ${#POSITIONAL_ARGS[@]} -ge 1 ]; then
  SSH_HOST="${POSITIONAL_ARGS[0]}"
fi
if [ -z "$SSH_KEY" ] && [ ${#POSITIONAL_ARGS[@]} -ge 2 ]; then
  SSH_KEY="${POSITIONAL_ARGS[1]}"
fi
if [ "$REMOTE_DIR" = "robinhood-mint-bot" ] && [ ${#POSITIONAL_ARGS[@]} -ge 3 ]; then
  REMOTE_DIR="${POSITIONAL_ARGS[2]}"
fi

# Fallback to environment variables
SSH_HOST="${SSH_HOST:-${DEPLOY_HOST:-}}"
SSH_KEY="${SSH_KEY:-${DEPLOY_KEY:-}}"
SSH_USER="${SSH_USER:-${DEPLOY_USER:-}}"
SSH_PORT="${SSH_PORT:-${DEPLOY_PORT:-22}}"
REMOTE_DIR="${REMOTE_DIR:-${DEPLOY_DIR:-robinhood-mint-bot}}"

echo "${BOLD}${CYAN}==============================================================================${NC}"
echo "${BOLD}${CYAN} 🚀 ROBINHOOD CHAIN SEADROP HFT BOT — AWS RAPID DEPLOYER${NC}"
echo "${BOLD}${CYAN}==============================================================================${NC}"

# Interactive prompt if Host is not set
if [ -z "$SSH_HOST" ]; then
  echo "${YELLOW}[?] AWS instance host or IP not specified.${NC}"
  read -rp "    Enter remote target (e.g. ubuntu@3.14.15.92 or 3.14.15.92): " SSH_HOST
fi

if [ -z "$SSH_HOST" ]; then
  echo "${RED}[-] Error: Remote host cannot be empty.${NC}"
  exit 1
fi

# Parse user from host if provided as user@host
if [[ "$SSH_HOST" == *"@"* ]]; then
  EXTRACTED_USER="${SSH_HOST%%@*}"
  SSH_HOST="${SSH_HOST#*@}"
  if [ -z "$SSH_USER" ]; then
    SSH_USER="$EXTRACTED_USER"
  fi
fi

# Default to 'ubuntu' if no user specified (standard for AWS Ubuntu AMIs)
if [ -z "$SSH_USER" ]; then
  SSH_USER="ubuntu"
fi

# Interactive prompt if Key is not set
if [ -z "$SSH_KEY" ]; then
  echo "${YELLOW}[?] Path to SSH private key not specified.${NC}"
  read -rp "    Enter SSH key path (e.g. ~/.ssh/aws-key.pem): " SSH_KEY
fi

if [ -z "$SSH_KEY" ]; then
  echo "${RED}[-] Error: SSH key path cannot be empty.${NC}"
  exit 1
fi

# Expand tilde ~ in key path if present
SSH_KEY="${SSH_KEY/#\~/$HOME}"

# Validate key file existence
if [ ! -f "$SSH_KEY" ]; then
  echo "${RED}[-] Error: SSH key file not found: $SSH_KEY${NC}"
  exit 1
fi

# Check and enforce strict permissions on SSH key (required by OpenSSH)
KEY_PERMS=$(stat -f "%Lp" "$SSH_KEY" 2>/dev/null || stat -c "%a" "$SSH_KEY" 2>/dev/null || echo "")
if [ -n "$KEY_PERMS" ] && [ "$KEY_PERMS" != "400" ] && [ "$KEY_PERMS" != "600" ]; then
  echo "${YELLOW}[*] Adjusting SSH key permissions to 600 (required for SSH auth)...${NC}"
  chmod 600 "$SSH_KEY" || true
fi

SSH_TARGET="${SSH_USER}@${SSH_HOST}"
SSH_OPTS=(
  -i "$SSH_KEY"
  -p "$SSH_PORT"
  -o "StrictHostKeyChecking=accept-new"
  -o "ConnectTimeout=15"
  -o "BatchMode=yes"
  -o "ServerAliveInterval=30"
  -o "ServerAliveCountMax=3"
)

# Allocate tty only if stdin is a terminal
SSH_TTY_FLAG=()
if [ -t 0 ]; then
  SSH_TTY_FLAG=(-t)
fi

# Normalize remote paths for rsync and remote bash commands
if [[ "$REMOTE_DIR" == /* ]]; then
  REMOTE_ABS_PATH="$REMOTE_DIR"
  RSYNC_DEST="${SSH_TARGET}:${REMOTE_DIR}/"
else
  REMOTE_REL_PATH="${REMOTE_DIR#\~/}"
  REMOTE_ABS_PATH="\$HOME/${REMOTE_REL_PATH}"
  RSYNC_DEST="${SSH_TARGET}:${REMOTE_REL_PATH}/"
fi

echo "${CYAN}[*] Target Server :${NC} ${BOLD}${SSH_TARGET}:${SSH_PORT}${NC}"
echo "${CYAN}[*] SSH Key       :${NC} ${SSH_KEY}"
echo "${CYAN}[*] Remote Dir    :${NC} ${REMOTE_DIR}"
echo "${CYAN}[*] Local Source  :${NC} ${REPO_ROOT}"
echo ""

# ------------------------------------------------------------------------------
# STEP 1: Verify SSH Connectivity
# ------------------------------------------------------------------------------
echo "${BOLD}[1/4] 🔌 Verifying SSH connectivity to ${SSH_TARGET}...${NC}"

if ! ssh "${SSH_OPTS[@]}" "$SSH_TARGET" "echo '[+] Connection established to host: \$(hostname)'" 2>/dev/null; then
  echo "${RED}[-] Failed to connect to $SSH_TARGET via SSH.${NC}"
  echo "${YELLOW}Common causes and troubleshooting:${NC}"
  echo "  1. AWS EC2 Security Group: verify Inbound rule allows TCP port $SSH_PORT from your IP."
  echo "  2. Wrong SSH user: Ubuntu uses 'ubuntu', Amazon Linux uses 'ec2-user', Debian uses 'admin' or 'debian'."
  echo "  3. Key mismatch: ensure '$SSH_KEY' matches the Key Pair selected during EC2 launch."
  echo "  4. Public IP / Elastic IP: ensure instance is running and has a public IPv4 address."
  exit 1
fi

echo "${GREEN}[✓] SSH connection confirmed.${NC}"
echo ""

# ------------------------------------------------------------------------------
# STEP 2: Synchronize Project Files via rsync
# ------------------------------------------------------------------------------
echo "${BOLD}[2/4] 📦 Synchronizing project files to ${SSH_TARGET}:${REMOTE_DIR}...${NC}"

# Check for local rsync
if ! command -v rsync &>/dev/null; then
  echo "${RED}[-] Local 'rsync' command not found. Please install rsync (e.g. brew install rsync / apt install rsync).${NC}"
  exit 1
fi

# Ensure remote deployment directory exists and rsync is installed on remote host
ssh "${SSH_OPTS[@]}" "$SSH_TARGET" "bash -c '
  if [[ \"$REMOTE_DIR\" == /* ]]; then
    mkdir -p \"$REMOTE_DIR\"
  else
    mkdir -p \"\$HOME/${REMOTE_DIR#\~/}\"
  fi
  if ! command -v rsync &>/dev/null; then
    echo \"[*] Installing rsync on remote server...\"
    (sudo apt-get update -y && sudo apt-get install -y rsync) 2>/dev/null || (sudo yum install -y rsync) 2>/dev/null || true
  fi
'" >/dev/null 2>&1 || true

# Construct SSH options string for rsync
RSYNC_SSH_CMD="ssh -i $SSH_KEY -p $SSH_PORT -o StrictHostKeyChecking=accept-new"

# Execute rsync excluding build targets, git history, logs and temporary artifacts
rsync -avz --delete \
  -e "$RSYNC_SSH_CMD" \
  --exclude "target/" \
  --exclude ".git/" \
  --exclude ".cargo/" \
  --exclude "*.log" \
  --exclude "captured_feed.jsonl" \
  --exclude ".DS_Store" \
  --exclude ".idea/" \
  --exclude ".vscode/" \
  "$REPO_ROOT/" "$RSYNC_DEST"

# Ensure execution rights on all remote scripts
ssh "${SSH_OPTS[@]}" "$SSH_TARGET" "bash -c '
  if [[ \"$REMOTE_DIR\" == /* ]]; then
    chmod +x \"$REMOTE_DIR\"/scripts/*.sh 2>/dev/null || true
  else
    chmod +x \"\$HOME/${REMOTE_DIR#\~/}\"/scripts/*.sh 2>/dev/null || true
  fi
'"

echo "${GREEN}[✓] Project files synchronized successfully.${NC}"
echo ""

# ------------------------------------------------------------------------------
# STEP 3: Remote Machine Tuning & Dependency Setup (setup_aws_hft.sh)
# ------------------------------------------------------------------------------
if [ "$SKIP_SETUP" = "true" ]; then
  echo "${YELLOW}[3/4] ⏩ Skipping machine setup (--skip-setup was specified).${NC}"
  echo ""
else
  echo "${BOLD}[3/4] ⚙️  Provisioning HFT OS Stack, Kernel & Toolchains on ${SSH_HOST}...${NC}"
  echo "${CYAN}    Running: sudo ./scripts/setup_aws_hft.sh${NC}"

  ssh "${SSH_TTY_FLAG[@]}" "${SSH_OPTS[@]}" "$SSH_TARGET" "bash -c '
    if [[ \"$REMOTE_DIR\" == /* ]]; then
      TARGET_DIR=\"$REMOTE_DIR\"
    else
      TARGET_DIR=\"\$HOME/${REMOTE_DIR#\~/}\"
    fi
    cd \"\$TARGET_DIR\"
    if [ ! -f ./scripts/setup_aws_hft.sh ]; then
      echo \"[-] scripts/setup_aws_hft.sh not found in \$TARGET_DIR\"
      exit 1
    fi
    sudo NEEDRESTART_MODE=a DEBIAN_FRONTEND=noninteractive ./scripts/setup_aws_hft.sh
  '"

  echo "${GREEN}[✓] Machine setup and HFT OS tuning completed.${NC}"
  echo ""
fi

# ------------------------------------------------------------------------------
# STEP 4: Build Release Binary & Linux Capabilities
# ------------------------------------------------------------------------------
if [ "$SKIP_BUILD" = "true" ]; then
  echo "${YELLOW}[4/4] ⏩ Skipping project build (--skip-build was specified).${NC}"
  echo ""
else
  echo "${BOLD}[4/4] 🔨 Compiling release binary with host-native microarchitecture optimizations...${NC}"

  ssh "${SSH_TTY_FLAG[@]}" "${SSH_OPTS[@]}" "$SSH_TARGET" "bash -l -c '
    if [[ \"$REMOTE_DIR\" == /* ]]; then
      TARGET_DIR=\"$REMOTE_DIR\"
    else
      TARGET_DIR=\"\$HOME/${REMOTE_DIR#\~/}\"
    fi
    cd \"\$TARGET_DIR\"

    # Source Rust environment across all possible installations
    [ -f /etc/profile.d/rust.sh ] && . /etc/profile.d/rust.sh
    [ -f \"\$HOME/.cargo/env\" ] && . \"\$HOME/.cargo/env\"
    export PATH=\"\$HOME/.cargo/bin:/usr/local/bin:\$PATH\"

    echo \"[*] Rust Toolchain: \$(rustc --version 2>/dev/null || echo not found)\"
    echo \"[*] Cargo:          \$(cargo --version 2>/dev/null || echo not found)\"

    echo \"[*] Executing: make build (target-cpu=native, lto=fat, panic=abort)...\"
    make build

    if [ \"$SKIP_SETCAP\" != \"true\" ]; then
      echo \"[*] Applying Linux capabilities: make setcap...\"
      make setcap || sudo setcap cap_net_admin,cap_sys_nice,cap_ipc_lock+ep ./target/release/robinhood-mint-bot
    fi

    if [ \"$RUN_TESTS\" = \"true\" ]; then
      echo \"[*] Executing test suite: make test...\"
      make test
    fi

    echo \"[*] Binary sanity check:\"
    ./target/release/robinhood-mint-bot --help | head -n 8
  '"

  echo "${GREEN}[✓] Build and capability provisioning complete.${NC}"
  echo ""
fi

# ------------------------------------------------------------------------------
# SUCCESS BANNER & OPERATIONAL CHEATSHEET
# ------------------------------------------------------------------------------
echo "${BOLD}${GREEN}==============================================================================${NC}"
echo "${BOLD}${GREEN} 🎉 DEPLOYMENT SUCCESSFUL! HOST IS READY FOR MINT OPERATIONS${NC}"
echo "${BOLD}${GREEN}==============================================================================${NC}"
echo ""
echo " ${BOLD}Remote Host:${NC}       ${SSH_TARGET}"
echo " ${BOLD}Project Directory:${NC} ${REMOTE_DIR}"
echo " ${BOLD}Binary Location:${NC}   ${REMOTE_DIR}/target/release/robinhood-mint-bot"
echo ""
echo "${BOLD}${CYAN}Quick Connect to Server:${NC}"
echo "  ssh -i \"$SSH_KEY\" -p $SSH_PORT \"$SSH_TARGET\""
echo ""
echo "${BOLD}${CYAN}Next Steps on the AWS Instance:${NC}"
echo "  1. Connect to server:"
echo "     ${BOLD}ssh -i \"$SSH_KEY\" \"$SSH_TARGET\"${NC}"
echo ""
echo "  2. Navigate to project and set your private key:"
echo "     ${BOLD}cd ${REMOTE_DIR}${NC}"
echo "     ${BOLD}export ROBINHOOD_PRIVATE_KEY=\"0xYOUR_HEX_PRIVATE_KEY\"${NC}"
echo ""
echo "  3. Execute low-latency workflow (as described in README.md):"
echo "     ${BOLD}make benchmark${NC}     # Step 4: Find lowest-jitter sequencer ingress IP"
echo "     ${BOLD}make stream${NC}        # Step 3: Verify Nitro feed stream stability"
echo "     ${BOLD}make calibrate${NC}     # Step 6: Empirical RBD offset calibration"
echo "     ${BOLD}make recon${NC}         # Step 9: Pre-flight SeaDrop contract inspection"
echo "     ${BOLD}make run${NC}           # Step 10: Launch production dual-fire mint race"
echo "${BOLD}${GREEN}==============================================================================${NC}"

# ------------------------------------------------------------------------------
# STEP 5: Interactive SSH Session (Direct Terminal Access)
# ------------------------------------------------------------------------------
if [ "$AUTO_ATTACH" = "true" ] && [ -t 0 ]; then
  echo ""
  echo "${BOLD}${CYAN}🔌 Connecting to ${SSH_TARGET} in interactive mode...${NC}"
  echo "${YELLOW}(Landing in ${REMOTE_DIR}. Type 'exit' or press Ctrl+D to return to your local terminal)${NC}"
  echo ""

  # Spawn interactive shell landing directly in the bot directory with rust environment sourced
  exec ssh -t -i "$SSH_KEY" -p "$SSH_PORT" "$SSH_TARGET" "bash -l -c '
    if [[ \"$REMOTE_DIR\" == /* ]]; then
      TARGET_DIR=\"$REMOTE_DIR\"
    else
      TARGET_DIR=\"\$HOME/${REMOTE_DIR#\~/}\"
    fi
    cd \"\$TARGET_DIR\"

    echo \"\"
    echo \"==============================================================================\"
    echo \" 🚀 CONNECTED TO ROBINHOOD HFT BOT ENVIRONMENT (\$(hostname))\"
    echo \" Working Directory: \$(pwd)\"
    echo \" Binary Ready:      ./target/release/robinhood-mint-bot\"
    echo \"\"
    echo \" Quick Start Commands:\"
    echo \"   export ROBINHOOD_PRIVATE_KEY=\\\"0x...\\\"\"
    echo \"   make benchmark\"
    echo \"   make stream\"
    echo \"   make calibrate\"
    echo \"   make recon\"
    echo \"   make run\"
    echo \"==============================================================================\"
    echo \"\"

    exec bash -i
  '"
fi
