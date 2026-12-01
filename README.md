# PhaseCompass

PhaseCompass is a PTP-style clock discipline laboratory for a closed loopback network. It pairs two-way packet timestamps, elects a primary time source, estimates offset, path delay and frequency error, then exposes a monotonic corrected clock with an explicit error bound. Binary captures retain enough identity and decision evidence to reproduce source changes and estimator results.

The product has six production responsibilities under `src/`: `wire`, `elect`, `correlate`, `servo`, `clock` and `trace`. `lab` connects them for deterministic scenarios. The UDP binary uses the same wire codec on a real non-privileged loopback socket.

## Build and test

```bash
cargo test --all-targets
cargo build --release --locked
```

The author verification runs these commands in the pinned remote Linux Docker environment. The repository has no third-party Rust dependencies.

## Deterministic scenarios

```bash
cargo run --bin phasecompass-lab -- baseline --trace /tmp/baseline.pccap
cargo run --bin phasecompass-lab -- delay-step --trace /tmp/delay-step.pccap
cargo run --bin phasecompass-lab -- source-failover --trace /tmp/failover.pccap
cargo run --bin phasecompass-lab -- sequence-wrap
cargo run --bin phasecompass-lab -- inspect /tmp/failover.pccap
cargo run --bin phasecompass-lab -- replay /tmp/failover.pccap
```

`delay-step` injects a single path-delay spike and keeps the raw sample while the servo rejects it. `source-failover` lets the primary expire, advances the election epoch and reacquires using a backup with a different phase and rate. `sequence-wrap` covers overlapping 16-bit sequence values without using the sequence alone as identity.

### Sequence rollover

The wire sequence is only 16 bits and is not a global identity. The correlator expands it into a per-source, per-election-epoch extended sequence (an `i64` in `ExchangeKey`) before using it as part of an exchange key, so `65535` and `0` can be in flight at the same time as distinct exchanges. The rules are:

- Each source and election epoch has its own expansion state (a high-water mark). A forward delta advances the cycle; a backward delta within the unwrap window (`CorrelatorConfig::unwrap_window`, default `0x4000`) is reordering inside the current cycle; a backward delta beyond the window is an older cycle and is reported as `SampleDisposition::Late` rather than being folded into a current exchange.
- Duplicate detection is scoped to the expanded key, so a re-sent frame only collides with its own exchange. A frame from an older cycle cannot deduplicate against a coincidentally equal raw value in the current cycle.
- Switching source or restarting the source (new epoch) clears expansion state, but orphan evidence recorded for incomplete exchanges is retained.
- `replay` reconstructs the expanded sequence and publication order from the capture; late frames are preserved as trace markers so they remain evidence without becoming samples.

```bash
cargo run --bin phasecompass-lab -- sequence-wrap --trace /tmp/wrap.pccap
cargo run --bin phasecompass-lab -- replay /tmp/wrap.pccap
```

The replay prints `publish_order` lines with the expanded sequence and `replay late_raw_sequences` for old-cycle frames.

## v1 stock capture and migration

The v1 format stores fixed-source timestamp samples. It intentionally has no election, decision or clock-evidence records. Generate a native v1 stock file and migrate it without changing the four raw timestamps:

```bash
cargo run --bin phasecompass-lab -- make-v1 fixtures/v1-primary.pccap
cargo run --bin phasecompass-lab -- migrate-v1 fixtures/v1-primary.pccap /tmp/v2.pccap 0102030405060708 1
cargo run --bin phasecompass-lab -- replay /tmp/v2.pccap
```

The migration assigns the supplied source and election epoch. It does not infer those values from packet arrival order.

## Real loopback UDP

In one process, bind a non-privileged master port:

```bash
cargo run --bin phasecompass-udp -- master 127.0.0.1:43190
```

Then send a probe from another process:

```bash
cargo run --bin phasecompass-udp -- probe 127.0.0.1:43190
```

The exchange prints decoded request and response frames. It does not set the host clock, open a raw socket or contact an external service.

## Trace recovery

Each capture has a versioned file header and length-delimited CRC-protected records. `inspect` reports the last valid record boundary. The library recovery API truncates only a partial tail and never silently skips a checksum failure in a complete record.

