//! Warm firing workers: one isolated OS thread per ingress route.
//!
//! The worker owns its socket end-to-end. It sleeps, spins and pushes the
//! pre-encrypted record on one pinned core with strictly sequential writes (no
//! fd sharing, no XPS races), then hands the socket back for response draining.

use crate::runtime;
use crate::transport::{FireTimings, Ingress, PreparedRecord};
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::{Duration, Instant};

/// Everything a firing worker needs, so the thread body takes one argument.
pub(crate) struct WorkerSpec {
    pub name: &'static str,
    pub core_id: usize,
    pub fifo_priority: Option<i32>,
    pub prepared: Option<PreparedRecord>,
    pub poisoned: bool,
    pub payload: Arc<[u8]>,
    pub prestage_lead_ms: u64,
    pub spin_lead_ms: u64,
    pub target: Arc<runtime::AlignedAtomicU64>,
    pub armed: Arc<runtime::AlignedAtomicBool>,
}

/// Outcome returned by a warm firing worker thread: the TLS stream (for the
/// post-fire response drain) plus the write timings (or the failure reason).
pub(crate) struct WorkerOutcome {
    pub ingress: Ingress,
    pub result: anyhow::Result<FireTimings>,
}

/// Result forwarded from a bridge thread. Keeps a panicking worker from
/// wedging the oneshot channel (which would hang the whole race).
pub(crate) enum FireOutcome {
    Fired(Box<WorkerOutcome>),
    Panicked(String),
}

pub(crate) fn spawn(
    spec: WorkerSpec,
    mut ingress: Ingress,
) -> anyhow::Result<std::thread::JoinHandle<WorkerOutcome>> {
    std::thread::Builder::new()
        .name(spec.name.into())
        .spawn(move || {
            let name = spec.name;
            if spec.poisoned {
                return WorkerOutcome {
                    ingress,
                    result: Err(anyhow::anyhow!(
                        "{name} TLS stream was poisoned during pre-encryption; refusing to send a desynchronized record"
                    )),
                };
            }

            runtime::pin_thread_to_core(spec.core_id);
            if let Some(prio) = spec.fifo_priority {
                runtime::set_realtime_fifo(prio);
            }

            if !wait_until_armed(&spec.armed) {
                return WorkerOutcome {
                    ingress,
                    result: Err(anyhow::anyhow!(
                        "{name} was not armed within 10s; aborting bounded realtime wait"
                    )),
                };
            }

            let target_instant = match resolve_target(&spec.target) {
                Ok(target) => target,
                Err(reason) => {
                    return WorkerOutcome {
                        ingress,
                        result: Err(anyhow::anyhow!("{name} {reason}")),
                    };
                }
            };

            let spin_precision = Duration::from_millis(spec.spin_lead_ms.max(1));

            if let Some(prepared) = spec.prepared {
                let lead = Duration::from_millis(spec.prestage_lead_ms);
                let can_prestage = spec.prestage_lead_ms > 0
                    && target_instant > Instant::now() + lead + Duration::from_millis(2);

                if can_prestage {
                    let prestage_instant = target_instant
                        .checked_sub(lead)
                        .unwrap_or(target_instant);
                    // The prefix does not need microsecond accuracy; the final
                    // byte does. Never sleep between the prefix and the last
                    // byte: a nanosleep overshoot on a virtualized core would
                    // miss T.
                    runtime::sleep_then_spin_until(prestage_instant, Duration::from_millis(2));
                    let (prefix, last_byte) = prepared.split_last_byte();
                    if let Err(e) = ingress
                        .send_raw(prefix, Instant::now() + Duration::from_millis(200))
                    {
                        return WorkerOutcome {
                            ingress,
                            result: Err(anyhow::anyhow!(
                                "{name} pre-stage prefix send failed: {e}"
                            )),
                        };
                    }
                    runtime::sleep_then_spin_until(target_instant, spin_precision);
                    let result = ingress
                        .send_raw(last_byte, Instant::now() + Duration::from_millis(500))
                        .map(|(start, complete)| (start, complete, complete));
                    return WorkerOutcome { ingress, result };
                }

                runtime::sleep_then_spin_until(target_instant, spin_precision);
                let result = ingress
                    .send_raw(&prepared.bytes, Instant::now() + Duration::from_millis(500))
                    .map(|(start, complete)| (start, complete, complete));
                return WorkerOutcome { ingress, result };
            }

            // Classic TLS state-machine path (TLS 1.2, pre-encryption refused,
            // or a socket that was reconnected after the warmup probe).
            runtime::sleep_then_spin_until(target_instant, spin_precision);
            let result = ingress.send_classic(&spec.payload, Duration::from_millis(500));
            WorkerOutcome { ingress, result }
        })
        .map_err(|e| anyhow::anyhow!("Failed to spawn {name}: {e}", name = spec.name))
}

/// Bounded wait for the coordinator's arm flag; never spins unbounded.
fn wait_until_armed(armed: &runtime::AlignedAtomicBool) -> bool {
    let deadline = Instant::now() + Duration::from_secs(10);
    while !armed.load(Ordering::Acquire) {
        if Instant::now() >= deadline {
            return false;
        }
        std::thread::sleep(Duration::from_micros(100));
    }
    true
}

/// Converts the published UNIX-ns target into a monotonic `Instant`.
fn resolve_target(target: &runtime::AlignedAtomicU64) -> Result<Instant, &'static str> {
    let target_unix_ns = target.load(Ordering::Acquire);
    if target_unix_ns == 0 {
        return Err("fire target was never published");
    }
    let now_unix_ns = runtime::unix_now_ns();
    if target_unix_ns > now_unix_ns + 120_000_000_000 {
        // More than two minutes out: the clock is wrong, do not spin forever.
        return Err("fire target is more than 120s in the future; check clock sync");
    }
    Ok(Instant::now() + Duration::from_nanos(target_unix_ns.saturating_sub(now_unix_ns)))
}
