#!/usr/bin/env bash
set -euo pipefail

echo "=========================================================="
echo " AWS EC2 us-east-2 HFT & OS Performance Tuning Setup     "
echo " Full Stack: C/C++ Toolchain, Rust, Kernel & Network     "
echo "=========================================================="

# 1. Ensure root permissions
if [ "$EUID" -ne 0 ]; then
  echo "[-] Please run as root: sudo $0"
  exit 1
fi

REAL_USER="${SUDO_USER:-$(logname 2>/dev/null || echo "root")}"
REAL_HOME=$(eval echo "~$REAL_USER")

echo "[*] Executing setup for root and user '$REAL_USER' (home: $REAL_HOME)..."

# 2. Disable Automatic Updates & Release Package Locks
echo "[+] 1. Disabling OS Auto-Updates, Periodic Timers & Waiting for Package Locks..."

# Stop unattended-upgrades immediately to release any held dpkg locks
systemctl stop unattended-upgrades 2>/dev/null || true
systemctl stop apt-daily.service 2>/dev/null || true
systemctl stop apt-daily-upgrade.service 2>/dev/null || true

# Check and wait for active background package managers (e.g. cloud-init / initial unattended-upgrades)
echo "[*] Checking for active dpkg/apt background locks..."
LOCK_WAITED=0
while true; do
  IS_LOCKED=0
  if command -v fuser &>/dev/null; then
    if fuser /var/lib/dpkg/lock /var/lib/dpkg/lock-frontend /var/lib/apt/lists/lock >/dev/null 2>&1; then
      IS_LOCKED=1
    fi
  fi
  if pgrep -f "/usr/bin/apt|/usr/bin/dpkg|unattended-upgrade" >/dev/null 2>&1; then
    IS_LOCKED=1
  fi

  if [ "$IS_LOCKED" -eq 0 ]; then
    break
  fi

  echo "  [i] Waiting for background dpkg/apt lock to release (${LOCK_WAITED}s)..."
  sleep 2
  LOCK_WAITED=$((LOCK_WAITED + 2))
  if [ "$LOCK_WAITED" -ge 40 ]; then
    echo "  [!] Package lock held too long; terminating background updater processes..."
    pkill -9 -f unattended-upgrade 2>/dev/null || true
    pkill -9 -f apt-get 2>/dev/null || true
    pkill -9 -f dpkg 2>/dev/null || true
    sleep 1
    break
  fi
done

# Permanently disable Ubuntu/Debian unattended upgrades in apt.conf.d
if [ -d /etc/apt/apt.conf.d ]; then
  cat << 'EOF' > /etc/apt/apt.conf.d/20auto-upgrades
APT::Periodic::Update-Package-Lists "0";
APT::Periodic::Download-Upgradeable-Packages "0";
APT::Periodic::AutocleanInterval "0";
APT::Periodic::Unattended-Upgrade "0";
EOF

  cat << 'EOF' > /etc/apt/apt.conf.d/10periodic
APT::Periodic::Update-Package-Lists "0";
APT::Periodic::Download-Upgradeable-Packages "0";
APT::Periodic::AutocleanInterval "0";
APT::Periodic::Unattended-Upgrade "0";
EOF
  echo "[+] Disabled APT periodic updates and unattended upgrades in /etc/apt/apt.conf.d/."
fi

# Mask update timers and services so systemd will NEVER trigger them in the background
AUTO_UPDATE_SERVICES=(
  "unattended-upgrades.service"
  "apt-daily.service"
  "apt-daily.timer"
  "apt-daily-upgrade.service"
  "apt-daily-upgrade.timer"
  "packagekit.service"
  "dnf-automatic.timer"
  "dnf-automatic.service"
)

for svc in "${AUTO_UPDATE_SERVICES[@]}"; do
  systemctl disable --now "$svc" 2>/dev/null || true
  systemctl mask "$svc" 2>/dev/null || true
done
echo "[+] Auto-update services and timers permanently masked."

# 3. Detect OS & Package Manager
echo "[+] 2. Updating OS Package Repository & Base System..."
if command -v apt-get &>/dev/null; then
  export DEBIAN_FRONTEND=noninteractive
  export NEEDRESTART_MODE=a
  apt-get update -y
  apt-get upgrade -y

  echo "[+] 3. Installing C/C++ Compiler Toolchain, Build Tools & Libraries..."
  apt-get install -y \
    build-essential \
    gcc \
    g++ \
    clang \
    lld \
    make \
    cmake \
    pkg-config \
    libssl-dev \
    libcap2-bin \
    rsync \
    git \
    curl \
    wget \
    jq \
    htop \
    tmux \
    dnsutils \
    iproute2 \
    net-tools \
    ethtool \
    ca-certificates \
    chrony \
    linux-tools-common \
    linux-tools-generic \
    cpufrequtils || true

elif command -v dnf &>/dev/null || command -v yum &>/dev/null; then
  PKG_MGR="dnf"
  command -v dnf &>/dev/null || PKG_MGR="yum"

  $PKG_MGR update -y
  echo "[+] 3. Installing C/C++ Compiler Toolchain & Development Tools..."
  $PKG_MGR groupinstall -y "Development Tools" || true
  $PKG_MGR install -y \
    gcc \
    gcc-c++ \
    clang \
    lld \
    make \
    cmake \
    pkgconf \
    openssl-devel \
    libcap \
    rsync \
    git \
    curl \
    wget \
    jq \
    htop \
    tmux \
    bind-utils \
    iproute \
    net-tools \
    ethtool \
    ca-certificates \
    chrony || true
else
  echo "[-] Unsupported package manager. Please install C toolchain and dependencies manually."
fi

# 4. Disable CPU-Stealing Background Services, Disk Indexers & Telemetry
echo "[+] 4. Disabling CPU-Stealing Background Services, Disk Indexers & Telemetry..."
echo "  [*] Masking Ubuntu maintenance timers, snapd, crash dumpers & dynamic IRQ shuffler..."

CPU_STEALING_SERVICES=(
  # 1. Heavy background disk & CPU indexers (prevent 100% CPU spikes during mint window)
  "man-db.timer"
  "man-db.service"
  "plocate-updatedb.timer"
  "plocate-updatedb.service"
  "mlocate.timer"
  "mlocate.service"
  "fstrim.timer"
  "fstrim.service"
  "e2scrub_all.timer"
  "e2scrub_all.service"
  "e2scrub_reap.service"
  "logrotate.timer"

  # 2. Telemetry, analytics, crash reporting & MOTD news network calls
  "motd-news.timer"
  "motd-news.service"
  "update-notifier-download.timer"
  "update-notifier-motd.timer"
  "apport.service"
  "apport-autoreport.service"
  "whoopsie.service"
  "whoopsie.path"
  "popularity-contest.service"
  "ubuntu-advantage.service"
  "ua-timer.timer"
  "ua-timer.service"
  "canonical-livepatch.service"

  # 3. Canonical Snap daemon & auto-refresh (stops background loop mounting & CPU bursts)
  "snapd.service"
  "snapd.socket"
  "snapd.seeded.service"
  "snapd.refresh.timer"
  "snapd.refresh.service"

  # 4. CPU governor overrides & throttling
  "ondemand.service"
  "power-profiles-daemon.service"
  "thermald.service"

  # 5. Hardware polling & aggressive userspace process killers
  "multipathd.service"
  "multipathd.socket"
  "systemd-oomd.service"
  "systemd-oomd.socket"

  # 6. Dynamic hardware interrupt shuffling (keeps IRQs off dedicated HFT execution core)
  "irqbalance.service"
)

for unit in "${CPU_STEALING_SERVICES[@]}"; do
  systemctl stop "$unit" 2>/dev/null || true
  systemctl disable "$unit" 2>/dev/null || true
  systemctl mask "$unit" 2>/dev/null || true
done

# Disable motd-news network phone-home in configuration
if [ -f /etc/default/motd-news ]; then
  sed -i 's/^ENABLED=.*/ENABLED=0/' /etc/default/motd-news 2>/dev/null || echo "ENABLED=0" >> /etc/default/motd-news
fi

# Disable apport crash interception in configuration
if [ -f /etc/default/apport ]; then
  sed -i 's/^enabled=.*/enabled=0/' /etc/default/apport 2>/dev/null || echo "enabled=0" >> /etc/default/apport
fi

# Disable popularity-contest survey participation
if [ -f /etc/popularity-contest.conf ]; then
  sed -i 's/^PARTICIPATE=.*/PARTICIPATE="no"/' /etc/popularity-contest.conf 2>/dev/null || true
fi

# Ensure irqbalance is disabled in default env if present
if [ -f /etc/default/irqbalance ]; then
  sed -i 's/^ENABLED=.*/ENABLED="0"/' /etc/default/irqbalance 2>/dev/null || echo 'ENABLED="0"' >> /etc/default/irqbalance
fi

echo "[+] 25+ background timers, services and daemons safely masked."

# 5. Install or Update Rust Toolchain
echo "[+] 5. Installing / Verifying Rust & Cargo Toolchain (stable)..."

# Function to install rust for a target user
install_rust_for_user() {
  local target_user="$1"
  local target_home="$2"

  if [ "$target_user" = "root" ]; then
    if ! command -v cargo &>/dev/null && [ ! -f "$target_home/.cargo/bin/cargo" ]; then
      echo "  [*] Installing Rustup for root..."
      curl --proto '=https' --tlsv1.2 -sSf https://sh.rustup.rs | sh -s -- -y --default-toolchain stable --profile default
    else
      echo "  [*] Rust already installed for root, updating..."
      "$target_home/.cargo/bin/rustup" update stable || true
    fi
  else
    if ! su - "$target_user" -c "command -v cargo" &>/dev/null && [ ! -f "$target_home/.cargo/bin/cargo" ]; then
      echo "  [*] Installing Rustup for $target_user..."
      su - "$target_user" -c "curl --proto '=https' --tlsv1.2 -sSf https://sh.rustup.rs | sh -s -- -y --default-toolchain stable --profile default"
    else
      echo "  [*] Rust already installed for $target_user, updating..."
      su - "$target_user" -c "$target_home/.cargo/bin/rustup update stable" || true
    fi
  fi
}

# Install for regular calling user if running under sudo
if [ "$REAL_USER" != "root" ]; then
  install_rust_for_user "$REAL_USER" "$REAL_HOME"
fi
# Also ensure root has cargo
install_rust_for_user "root" "/root"

# Symlink Cargo binaries to /usr/local/bin for global accessibility across all shells
CARGO_SRC_BIN=""
if [ -d "$REAL_HOME/.cargo/bin" ]; then
  CARGO_SRC_BIN="$REAL_HOME/.cargo/bin"
elif [ -d "/root/.cargo/bin" ]; then
  CARGO_SRC_BIN="/root/.cargo/bin"
fi

if [ -n "$CARGO_SRC_BIN" ]; then
  for b in "$CARGO_SRC_BIN"/*; do
    if [ -x "$b" ]; then
      ln -sf "$b" "/usr/local/bin/$(basename "$b")"
    fi
  done
  echo "[+] Symlinked Cargo binaries ($(ls "$CARGO_SRC_BIN" | tr '\n' ' ')) to /usr/local/bin"
fi

# Add cargo env to global profile
cat << 'EOF' > /etc/profile.d/rust.sh
if [ -d "$HOME/.cargo/bin" ]; then
  export PATH="$HOME/.cargo/bin:$PATH"
fi
EOF
chmod +x /etc/profile.d/rust.sh

# 6. Configure AWS Time Sync Service (Chrony PTP)
echo "[+] 6. Configuring AWS Time Sync Service (Chrony PTP 169.254.169.123)..."
CHRONY_CONF="/etc/chrony/chrony.conf"
if [ ! -d "/etc/chrony" ] && [ -f "/etc/chrony.conf" ]; then
  CHRONY_CONF="/etc/chrony.conf"
fi

mkdir -p "$(dirname "$CHRONY_CONF")"
cat << 'EOF' > "$CHRONY_CONF"
# AWS Time Sync Service PTP endpoint
server 169.254.169.123 prefer iburst minpoll 4 maxpoll 4
driftfile /var/lib/chrony/chrony.drift
makestep 0.1 3
rtcsync
logdir /var/log/chrony
EOF

systemctl restart chrony 2>/dev/null || systemctl restart chronyd 2>/dev/null || true
chronyc makestep 2>/dev/null || true
chronyc tracking 2>/dev/null || true

# Warn if the wall clock is far enough off to invalidate a sub-ms S* calibration.
CHRONY_OFFSET="$(chronyc tracking 2>/dev/null | awk -F: '/System time/ {gsub(/^[ \t]+|[ \t]+$/, "", $2); print $2; exit}')"
if [ -n "$CHRONY_OFFSET" ]; then
  echo "  [i] Chrony system-time offset: ${CHRONY_OFFSET}"
  echo "      Keep |offset| below ~1ms. A clock step after calibration invalidates S*."
fi

# 7. Configure CPU Scaling Governor to Performance & Prevent Throttling
echo "[+] 7. Configuring CPU Scaling Governor to Maximum Performance..."
if [ -d /sys/devices/system/cpu/cpu0/cpufreq ]; then
  for gov in /sys/devices/system/cpu/cpu*/cpufreq/scaling_governor; do
    echo "performance" > "$gov" 2>/dev/null || true
  done
  echo "[+] CPU scaling governor set to performance across all cores."
fi

if command -v cpupower &>/dev/null; then
  cpupower frequency-set -g performance 2>/dev/null || true
  # Disable deep C-states / idle power saving if supported
  cpupower idle-set -D 2 2>/dev/null || true
fi

if command -v x86_energy_perf_policy &>/dev/null; then
  x86_energy_perf_policy performance 2>/dev/null || true
fi

# Hyper-Threading / core-count sanity. With ThreadsPerCore=1 on c6in.2xlarge the
# guest sees 4 vCPUs; on a default 8-vCPU instance core 1/2 may be HT siblings.
VISIBLE_CPUS="$(nproc 2>/dev/null || echo 0)"
THREADS_PER_CORE="$(lscpu 2>/dev/null | awk -F: '/Thread\(s\) per core:/ {gsub(/ /, "", $2); print $2; exit}')"
echo "  [i] Visible vCPUs: ${VISIBLE_CPUS} | Threads per core: ${THREADS_PER_CORE:-unknown}"
if [ -n "$THREADS_PER_CORE" ] && [ "$THREADS_PER_CORE" -gt 1 ]; then
  echo "      ⚠️ HT is enabled: cores 1 and 2 can be siblings. Relaunch with"
  echo "      --cpu-options CoreCount=4,ThreadsPerCore=1 and check 'lscpu -e'."
fi
echo "  [i] Optional kernel isolation (isolcpus/nohz_full/IRQ/XPS):"
echo "      sudo ./scripts/apply_kernel_isolation.sh && sudo reboot"

# Ensure governor persists across reboots in Debian/Ubuntu
if [ -d /etc/default ]; then
  echo 'GOVERNOR="performance"' > /etc/default/cpufrequtils 2>/dev/null || true
fi

# 8. Raise System Resource & Memory Lock Limits (RLIMIT_MEMLOCK, NOFILE, RTPRIO)
echo "[+] 8. Raising System Resource Limits (RLIMIT_MEMLOCK, NOFILE, RTPRIO)..."
cat << 'EOF' > /etc/security/limits.d/99-hft.conf
# Allow locking full process memory (mlockall) without limit
* soft memlock unlimited
* hard memlock unlimited
root soft memlock unlimited
root hard memlock unlimited

# File descriptor limits for high-concurrency sockets
* soft nofile 1048576
* hard nofile 1048576
root soft nofile 1048576
root hard nofile 1048576

# Process limits
* soft nproc 524288
* hard nproc 524288
root soft nproc 524288
root hard nproc 524288

# Real-time scheduling priority
* soft rtprio 99
* hard rtprio 99
root soft rtprio 99
root hard rtprio 99
EOF

prlimit --pid=$$ --memlock=unlimited:unlimited --nofile=1048576:1048576 2>/dev/null || true

# 9. Apply Low-Latency Linux Kernel & Network Socket Tuning (sysctl)
echo "[+] 9. Applying Linux Kernel & Network Socket Low-Latency Tuning (sysctl)..."
cat << 'EOF' > /etc/sysctl.d/99-hft.conf
# 1. Disable TCP Slow Start after Idle (CRITICAL for Keep-Alive sockets!)
net.ipv4.tcp_slow_start_after_idle = 0

# 2. Maximum TCP socket buffer sizes (up to 16MB max, 64KB initial)
net.core.rmem_max = 16777216
net.core.wmem_max = 16777216
net.ipv4.tcp_rmem = 4096 87380 16777216
net.ipv4.tcp_wmem = 4096 65536 16777216

# 3. Connection backlog & listener queue depth
net.core.somaxconn = 65535
net.core.netdev_max_backlog = 100000

# 4. TCP Low-Latency & bufferbloat minimization
net.ipv4.tcp_fastopen = 3
net.ipv4.tcp_tw_reuse = 1
net.ipv4.tcp_fin_timeout = 15
net.ipv4.tcp_notsent_lowat = 16384
net.ipv4.tcp_low_latency = 1
net.ipv4.tcp_sack = 1
net.ipv4.tcp_timestamps = 1

# 5. Socket Busy-Polling (reduces hardware interrupt context-switch jitter)
net.core.busy_read = 50
net.core.busy_poll = 50

# 6. Memory & swap avoidance (prevent memory-page stalls during mint race)
vm.swappiness = 1
vm.dirty_ratio = 10
vm.dirty_background_ratio = 5

# 7. CPU Jitter & Kernel Timer Minimization (prevent scheduler steals & IPI interrupts)
# Disable periodic NMI watchdog timer ticks
kernel.nmi_watchdog = 0
# Prevent kernel timers from migrating across CPU cores (stops IPI wakeups on isolated cores)
kernel.timer_migration = 0
# Disable real-time scheduler throttling (-1 gives 100% CPU runtime to RT threads)
kernel.sched_rt_runtime_us = -1
# Reduce virtual memory stat calculation frequency (less frequent timer wakeups)
vm.stat_interval = 10
# Prevent proactive background memory compaction latency pauses
vm.compaction_proactiveness = 0
EOF

sysctl -p /etc/sysctl.d/99-hft.conf 2>/dev/null || true

# 10. Network Interface (NIC / ENA) Hardware Offload & Interrupt Tuning
echo "[+] 10. Inspecting & Tuning Primary Network Interface..."
PRIMARY_IFACE=$(ip -4 route show default 2>/dev/null | awk '{print $5; exit}' || echo "")

if [ -n "$PRIMARY_IFACE" ] && command -v ethtool &>/dev/null; then
  echo "  [+] Found default network interface: $PRIMARY_IFACE"
  # Disable adaptive interrupt coalescing to eliminate packet buffering latency
  ethtool -C "$PRIMARY_IFACE" adaptive-rx off adaptive-tx off rx-usecs 0 tx-usecs 0 2>/dev/null || true
  # Expand RX/TX hardware ring buffers to prevent packet drops under burst
  ethtool -G "$PRIMARY_IFACE" rx 4096 tx 4096 2>/dev/null || true
fi

# 11. Verify Sequencer Ingress IPs
echo "[+] 11. Inspecting Sequencer Ingress Route..."
SEQUENCER_HOST="sequencer.mainnet.chain.robinhood.com"
IPS=""
if command -v getent &>/dev/null; then
  IPS=$(getent ahostsv4 "$SEQUENCER_HOST" 2>/dev/null | awk '{print $1}' | sort -u || true)
elif command -v dig &>/dev/null; then
  IPS=$(dig +short "$SEQUENCER_HOST" A 2>/dev/null || true)
fi

if [ -n "$IPS" ]; then
  echo "  Resolved IPs for $SEQUENCER_HOST:"
  echo "$IPS" | sed 's/^/    - /'
  echo "  TIP: Run './target/release/robinhood-mint-bot benchmark' to test all routes,"
  echo "       then save the lowest-jitter IP into config.toml as 'selected_ingress_ip'."
fi

# 12. Summary & Verification
echo "=========================================================="
echo " ✅ AWS EC2 HFT System & Toolchain Setup Complete!"
echo "=========================================================="
echo " System Tuning Status:"
echo "  - CPU Governor:          $(cat /sys/devices/system/cpu/cpu0/cpufreq/scaling_governor 2>/dev/null || echo "performance")"
echo "  - Background Daemons:    Masked (unattended-upgrades, snapd, man-db, apport, systemd-oomd, irqbalance, ondemand)"
echo "  - Low-Latency Sysctl:    Applied (nmi_watchdog=0, timer_migration=0, sched_rt_runtime_us=-1, busy_poll=50)"
echo "  - AWS Chrony PTP:        Configured (169.254.169.123)"
echo "  - Limits (memlock):      unlimited (mlockall ready)"
echo " Installed Toolchain:"
if command -v gcc &>/dev/null; then
  echo "  - C Compiler:   $(gcc --version | head -n1)"
fi
if command -v clang &>/dev/null; then
  echo "  - Clang:        $(clang --version | head -n1)"
fi
if command -v make &>/dev/null; then
  echo "  - Make:         $(make --version | head -n1)"
fi
if command -v cmake &>/dev/null; then
  echo "  - CMake:        $(cmake --version | head -n1)"
fi
if command -v rustc &>/dev/null; then
  echo "  - Rustc:        $(rustc --version)"
fi
if command -v cargo &>/dev/null; then
  echo "  - Cargo:        $(cargo --version)"
fi
echo " Next Steps:"
echo "  1. Exit and re-enter shell, or run: source /etc/profile.d/rust.sh"
echo "  2. Build optimized release binary:   cargo build --release"
echo "  3. Run multi-route benchmark:        ./target/release/robinhood-mint-bot benchmark --samples 5000"
echo "  4. Run stream stability test:        ./target/release/robinhood-mint-bot calibrate stream --samples 5000"
echo "=========================================================="
