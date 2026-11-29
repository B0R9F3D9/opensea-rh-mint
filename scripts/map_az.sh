#!/usr/bin/env bash
# ==============================================================================
# Robinhood Chain HFT — physical AZ mapping helper
#
# Usage:
#   ./scripts/map_az.sh describe    # list ZoneName <-> ZoneId for the region
#   ./scripts/map_az.sh launch-plan # print run-instances commands for all 3 AZs
#   ./scripts/map_az.sh bench       # run ON an EC2 instance: print AZ + benchmark
#
# AZ *names* map to different physical data centers per AWS account. Always
# compare AvailabilityZoneId (use2-az1/2/3), never the trailing letter.
# ==============================================================================
set -euo pipefail

REGION="${AWS_REGION:-us-east-2}"
INSTANCE_TYPE="${INSTANCE_TYPE:-c6in.2xlarge}"
SAMPLES="${SAMPLES:-2000}"
BINARY="${BINARY:-./target/release/robinhood-mint-bot}"
MODE="${1:-describe}"

imds() {
  local path="$1" token=""
  token=$(curl -sS -m 2 -X PUT "http://169.254.169.254/latest/api/token" \
    -H "X-aws-ec2-metadata-token-ttl-seconds: 60" 2>/dev/null || true)
  if [ -n "$token" ]; then
    curl -sS -m 2 -H "X-aws-ec2-metadata-token: $token" \
      "http://169.254.169.254/latest/meta-data/${path}" 2>/dev/null || true
  else
    curl -sS -m 2 "http://169.254.169.254/latest/meta-data/${path}" 2>/dev/null || true
  fi
}

describe_azs() {
  echo "Region: ${REGION}"
  echo "AZ names are account-specific; compare ZoneId."
  echo
  aws ec2 describe-availability-zones --region "$REGION" \
    --query 'AvailabilityZones[?State==`available`].[ZoneName,ZoneId]' \
    --output table
}

launch_plan() {
  cat <<EOF
# 1) Fill in AMI / key / security group IDs (Ubuntu 22.04+ recommended).
# 2) c6in.2xlarge = 8 vCPU with HT. ThreadsPerCore=1 + CoreCount=4 exposes
#    4 clean physical cores (0=OS/feed/coordinator, 1=primary, 2=fallback, 3=spare).
# 3) Run 'map_az.sh bench' inside each instance and compare p50/p99 per ingress IP.
#    Launching without --subnet-id uses the default subnet of the requested AZ;
#    if you use a custom VPC, add the per-AZ subnet explicitly.

AMI=ami-xxxxxxxxxxxxxxxxx
KEY=my-key
SG=sg-xxxxxxxxxxxxxxxxx

aws ec2 describe-availability-zones --region ${REGION} \\
  --query 'AvailabilityZones[?State==\`available\`].ZoneName' --output text |
tr '\\t' '\\n' | while read -r az; do
  [ -n "\$az" ] || continue
  echo "=== \$az ==="
  aws ec2 run-instances \\
    --region ${REGION} \\
    --image-id "\$AMI" \\
    --instance-type ${INSTANCE_TYPE} \\
    --placement "AvailabilityZone=\$az" \\
    --cpu-options CoreCount=4,ThreadsPerCore=1 \\
    --count 1 \\
    --key-name "\$KEY" \\
    --security-group-ids "\$SG" \\
    --tag-specifications "ResourceType=instance,Tags=[{Key=Name,Value=rh-hft-az-probe}]"
done

# Spend ~10 minutes per box, then terminate:
#   aws ec2 terminate-instances --region ${REGION} --instance-ids <ids...>
EOF
}

bench() {
  local az az_id itype vcpus
  az=$(imds "placement/availability-zone")
  az_id=$(imds "placement/availability-zone-id")
  itype=$(imds "instance-type")
  vcpus=$(nproc)

  echo "=============================================================="
  echo " Local instance:     ${itype} (${vcpus} vCPU visible)"
  echo " AvailabilityZone:   ${az}"
  echo " AvailabilityZoneId: ${az_id}"
  echo "=============================================================="
  if [ "$vcpus" -lt 4 ]; then
    echo "⚠️ Fewer than 4 vCPUs: core_primary=1/core_fallback=2 may not be distinct physical cores."
  fi
  if [ -x "$BINARY" ]; then
    "$BINARY" benchmark --config "${CONFIG:-config.toml}" --samples "$SAMPLES" | tee "bench_${az_id:-az}.log"
    echo
    echo "Save the RECOMMENDED block above. Run this on all three ZoneIds, then"
    echo "compare the p50 per (AZ, ingress IP) pair — the winner is the AZ that"
    echo "owns the fastest Envoy IP, not the alphabetically first zone name."
  else
    echo "Binary not found at ${BINARY}. Build with 'make build' first."
  fi
}

case "$MODE" in
  describe) describe_azs ;;
  launch-plan) launch_plan ;;
  bench) bench ;;
  *)
    echo "Usage: $0 {describe|launch-plan|bench}" >&2
    exit 2
    ;;
esac
