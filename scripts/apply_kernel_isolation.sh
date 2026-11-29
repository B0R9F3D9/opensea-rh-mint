#!/usr/bin/env bash
# ==============================================================================
# Robinhood Chain HFT — opt-in Linux kernel / NIC isolation
#
# This script is NOT part of setup_aws_hft.sh on purpose: it edits GRUB and
# requires a reboot, which would break the one-command deploy flow.
#
# Usage (root):
#   sudo ./scripts/apply_kernel_isolation.sh
#   sudo HFT_ISOLATED_CPUS=1,2 HFT_HOUSEKEEPING_CPUS=0 \
#        ./scripts/apply_kernel_isolation.sh
#
# After it finishes: reboot, then verify:
#   cat /proc/cmdline
#   lscpu -e
#   cat /sys/class/net/$(ip route show default | awk '{print $5; exit}')/queues/tx-*/xps_cpus
# ==============================================================================
set -euo pipefail

if [ "${EUID:-$(id -u)}" -ne 0 ]; then
  echo "Run as root: sudo $0" >&2
  exit 1
fi

ISOLATED="${HFT_ISOLATED_CPUS:-1,2}"
TOTAL_CPUS="$(nproc)"
if [ -n "${HFT_HOUSEKEEPING_CPUS:-}" ]; then
  HOUSEKEEPING="${HFT_HOUSEKEEPING_CPUS}"
elif [ "$TOTAL_CPUS" -ge 4 ]; then
  # Keep the coordinator core (0) free of NIC IRQs; use the spare core 3.
  HOUSEKEEPING="3"
else
  HOUSEKEEPING="0"
fi
IFACE="${HFT_IFACE:-$(ip -4 route show default 2>/dev/null | awk '{print $5; exit}')}"
GRUB_FILE="/etc/default/grub.d/99-hft-isolation.cfg"

echo "=============================================================="
echo " HFT kernel isolation"
echo "   visible vCPUs:       ${TOTAL_CPUS}"
echo "   isolated CPUs:       ${ISOLATED}"
echo "   housekeeping CPUs:   ${HOUSEKEEPING}"
echo "   primary interface:   ${IFACE:-<none>}"
echo "=============================================================="

if [ "$TOTAL_CPUS" -lt 3 ]; then
  echo "❌ Need at least 3 visible CPUs (1 coordinator + 2 firing workers)." >&2
  exit 1
fi

expand_cpu_list() {
  local list="$1" part a b
  echo "$list" | tr ',' '\n' | while read -r part; do
    [ -n "$part" ] || continue
    if [[ "$part" == *-* ]]; then
      a="${part%%-*}"
      b="${part##*-}"
      seq "$a" "$b"
    else
      echo "$part"
    fi
  done
}

list_intersects_isolated() {
  local cur="$1" cpu
  for cpu in $(expand_cpu_list "$cur"); do
    case ",${ISOLATED}," in
      *",${cpu},"*) return 0 ;;
    esac
  done
  return 1
}

# ------------------------------------------------------------------------------
# 1. GRUB: isolcpus / nohz_full / rcu_nocbs
#    On AWS Ubuntu the cloud image overwrites GRUB_CMDLINE_LINUX_DEFAULT from
#    /etc/default/grub.d/50-cloudimg-settings.cfg. A 99-* file sourced after it
#    is the reliable hook; /etc/default/grub would be silently overwritten.
# ------------------------------------------------------------------------------
echo
echo "[1/4] Writing ${GRUB_FILE} (backup kept if it already exists)..."
mkdir -p /etc/default/grub.d
if [ -f "$GRUB_FILE" ]; then
  cp -a "$GRUB_FILE" "${GRUB_FILE}.bak.$(date +%s)"
fi

cat > "$GRUB_FILE" <<EOF
# Managed by opensea_rh_hft_mint/scripts/apply_kernel_isolation.sh
# Keep the default cloud-image cmdline and append HFT isolation.
GRUB_CMDLINE_LINUX_DEFAULT="\${GRUB_CMDLINE_LINUX_DEFAULT} isolcpus=${ISOLATED} nohz_full=${ISOLATED} rcu_nocbs=${ISOLATED} processor.max_cstate=1 intel_idle.max_cstate=1"
EOF

if command -v update-grub >/dev/null 2>&1; then
  update-grub
elif command -v update-grub2 >/dev/null 2>&1; then
  update-grub2
elif command -v grub2-mkconfig >/dev/null 2>&1; then
  grub2-mkconfig -o /boot/grub2/grub.cfg
else
  echo "⚠️ No GRUB update tool found; edit the bootloader manually." >&2
fi

# ------------------------------------------------------------------------------
# 2. IRQ affinity: move every IRQ that intersects the isolated cores onto the
#    housekeeping CPU. irqbalance being masked is not enough — its last
#    placement survives in /proc/irq/*/smp_affinity_list across reboots.
# ------------------------------------------------------------------------------
echo
echo "[2/4] Pinning IRQs away from isolated CPUs ${ISOLATED}..."
MOVED=0
for irq_dir in /proc/irq/[0-9]*; do
  [ -f "$irq_dir/smp_affinity_list" ] || continue
  cur="$(cat "$irq_dir/smp_affinity_list" 2>/dev/null || true)"
  [ -n "$cur" ] || continue
  if list_intersects_isolated "$cur"; then
    if echo "$HOUSEKEEPING" > "$irq_dir/smp_affinity_list" 2>/dev/null; then
      MOVED=$((MOVED + 1))
    fi
  fi
done
echo "  moved ${MOVED} IRQ(s) to CPU ${HOUSEKEEPING}"

# ------------------------------------------------------------------------------
# 3. XPS: pin each TX queue to one CPU so the primary/fallback sockets do not
#    bounce through inter-processor interrupts.
# ------------------------------------------------------------------------------
echo
echo "[3/4] Configuring XPS for ${IFACE:-<none>}..."
if [ -n "$IFACE" ] && [ -d "/sys/class/net/${IFACE}/queues" ]; then
  i=0
  for q in /sys/class/net/"${IFACE}"/queues/tx-*; do
    [ -e "${q}/xps_cpus" ] || continue
    cpu=$(( i % TOTAL_CPUS ))
    mask="$(printf '%x' $((1 << cpu)))"
    if echo "$mask" > "${q}/xps_cpus" 2>/dev/null; then
      echo "  $(basename "$q") -> CPU ${cpu} (xps_cpus=${mask})"
    fi
    i=$((i + 1))
  done
  if [ "$i" -eq 0 ]; then
    echo "  no XPS-capable TX queues exposed (ENA may not support XPS on this instance)"
  fi
else
  echo "  skipped: interface not found"
fi

# ------------------------------------------------------------------------------
# 4. Optional initial congestion window (off the critical path for a <MSS
#    request; only helps the TLS handshake). Enable with HFT_INITCWND=1.
# ------------------------------------------------------------------------------
echo
echo "[4/4] Optional initcwnd..."
if [ "${HFT_INITCWND:-0}" = "1" ]; then
  GW="$(ip route show default | awk '/default/ {print $3; exit}')"
  DEV="$(ip route show default | awk '/default/ {print $5; exit}')"
  if [ -n "$GW" ] && [ -n "$DEV" ]; then
    ip route change default via "$GW" dev "$DEV" initcwnd 32 initrwnd 32 \
      && echo "  default route: initcwnd=32 initrwnd=32" \
      || echo "  ⚠️ route change failed (ignored)"
  fi
else
  echo "  skipped (set HFT_INITCWND=1 to enable)"
fi

echo
echo "=============================================================="
echo " ✅ Done. REBOOT is required for isolcpus/nohz_full/rcu_nocbs."
echo "    After reboot verify:"
echo "      cat /proc/cmdline | tr ' ' '\\n' | grep -E 'isolcpus|nohz_full|rcu_nocbs'"
echo "      lscpu -e"
echo "      sudo ./scripts/apply_kernel_isolation.sh   # re-apply IRQ/XPS (idempotent)"
echo "=============================================================="
