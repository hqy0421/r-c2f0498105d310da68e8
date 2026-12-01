use crate::error::{Error, Result};
use crate::types::{ClockDomain, ExchangeKey, SampleDisposition, SourceId, Timestamp};
use crate::wire::Message;
use std::collections::{HashMap, HashSet, VecDeque};

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct CorrelatorConfig {
    pub max_inflight: usize,
    pub exchange_timeout_ns: i64,
    pub max_abs_correction_ns: i64,
    /// Largest backwards jump (in 16-bit sequence space) still interpreted as
    /// reordering within the current cycle instead of an older cycle arriving
    /// late. Values at exactly 0x8000 apart are ambiguous and treated as an
    /// older cycle.
    pub unwrap_window: u16,
}

impl Default for CorrelatorConfig {
    fn default() -> Self {
        Self { max_inflight: 1024, exchange_timeout_ns: 2_000_000_000, max_abs_correction_ns: 1_000_000_000,
            unwrap_window: 0x4000 }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct TimestampSample {
    pub key: ExchangeKey,
    pub timestamp_domain: ClockDomain,
    pub t1_master_send: i64,
    pub t2_local_receive: i64,
    pub t3_local_send: i64,
    pub t4_master_receive: i64,
    pub sync_correction_ns: i64,
    pub delay_correction_ns: i64,
    pub offset_ns: i64,
    pub mean_path_delay_ns: i64,
    pub completed_at_ns: i64,
}

impl TimestampSample {
    pub fn calculate(
        key: ExchangeKey,
        t1: Timestamp,
        t2: Timestamp,
        t3: Timestamp,
        t4: Timestamp,
        sync_correction_ns: i64,
        delay_correction_ns: i64,
        completed_at_ns: i64,
    ) -> Result<Self> {
        if !(t1.domain == t2.domain && t2.domain == t3.domain && t3.domain == t4.domain) {
            return Err(Error::DomainMismatch);
        }
        let forward = t2.nanos.saturating_sub(t1.nanos).saturating_sub(sync_correction_ns);
        let reverse = t4.nanos.saturating_sub(t3.nanos).saturating_sub(delay_correction_ns);
        let offset = forward.saturating_sub(reverse) / 2;
        let delay = forward.saturating_add(reverse) / 2;
        Ok(Self {
            key,
            timestamp_domain: t1.domain,
            t1_master_send: t1.nanos,
            t2_local_receive: t2.nanos,
            t3_local_send: t3.nanos,
            t4_master_receive: t4.nanos,
            sync_correction_ns,
            delay_correction_ns,
            offset_ns: offset,
            mean_path_delay_ns: delay,
            completed_at_ns,
        })
    }
}

#[derive(Clone, Debug)]
struct PartialExchange {
    key: ExchangeKey,
    raw_sequence: u16,
    t1: Option<Timestamp>,
    t2: Option<Timestamp>,
    t3: Option<Timestamp>,
    t4: Option<Timestamp>,
    sync_correction_ns: i64,
    delay_correction_ns: i64,
    first_seen_ns: i64,
    last_seen_ns: i64,
}

impl PartialExchange {
    fn new(key: ExchangeKey, raw_sequence: u16, now_ns: i64) -> Self {
        Self {
            key,
            raw_sequence,
            t1: None,
            t2: None,
            t3: None,
            t4: None,
            sync_correction_ns: 0,
            delay_correction_ns: 0,
            first_seen_ns: now_ns,
            last_seen_ns: now_ns,
        }
    }

    fn complete(&self) -> bool { self.t1.is_some() && self.t2.is_some() && self.t3.is_some() && self.t4.is_some() }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct OrphanReport {
    pub key: ExchangeKey,
    /// The raw 16-bit sequence as carried on the wire, retained as evidence of
    /// which frame was orphaned even if the source identity is no longer active.
    pub raw_sequence: u16,
    pub missing_t1: bool,
    pub missing_t2: bool,
    pub missing_t3: bool,
    pub missing_t4: bool,
    pub age_ns: i64,
}

#[derive(Clone, Debug)]
pub struct IngestResult {
    pub sample: Option<TimestampSample>,
    pub disposition: SampleDisposition,
}

/// Per-source, per-epoch sequence expansion state. The sequence number is not a
/// global identity: it is 16 bits and wraps. This state remembers the highest
/// extended sequence observed and maps each incoming raw sequence into an
/// extended number, so two cycles (65535 and 0) can be in flight at once.
#[derive(Clone, Debug, Default)]
struct SequenceState {
    highest_extended: Option<i64>,
}

impl SequenceState {
    /// Expand `raw` into an extended sequence, or `None` if it falls behind the
    /// unwrap window (an older cycle arriving late).
    ///
    /// The wire sequence is 16 bits, so multiple cycles can be in flight and
    /// `65535` and `0` are both legitimate at the same time. Given the
    /// high-water mark, the delta is interpreted as the shorter direction
    /// around the 16-bit ring: a forward delta starts (or advances within) a
    /// cycle, a small backward delta is reordering inside the current cycle,
    /// and a backward delta larger than `window` belongs to an older cycle and
    /// is reported late.
    fn expand(&mut self, raw: u16, window: u16) -> Option<i64> {
        let raw = raw as i64;
        let Some(highest) = self.highest_extended else {
            self.highest_extended = Some(raw);
            return Some(raw);
        };
        let forward = (raw - (highest & 0xffff)).rem_euclid(1 << 16);
        if forward == 0 {
            return Some(highest);
        }
        if forward <= 1 << 15 {
            let extended = highest + forward;
            self.highest_extended = Some(extended);
            Some(extended)
        } else {
            let backward = (1 << 16) - forward;
            if backward <= window as i64 {
                // Reordering within the current cycle keeps the same cycle.
                Some(highest - backward)
            } else {
                // Too far behind to be reordering: an older cycle.
                None
            }
        }
    }
}

pub struct Correlator {
    config: CorrelatorConfig,
    active_source: Option<SourceId>,
    active_epoch: u64,
    sequences: HashMap<SourceId, SequenceState>,
    exchanges: HashMap<ExchangeKey, PartialExchange>,
    insertion_order: VecDeque<ExchangeKey>,
    published: HashSet<ExchangeKey>,
    orphaned: Vec<OrphanReport>,
}

impl Correlator {
    pub fn new(config: CorrelatorConfig) -> Self {
        Self {
            config,
            active_source: None,
            active_epoch: 0,
            sequences: HashMap::new(),
            exchanges: HashMap::new(),
            insertion_order: VecDeque::new(),
            published: HashSet::new(),
            orphaned: Vec::new(),
        }
    }

    pub fn set_active_source(&mut self, source: Option<SourceId>, epoch: u64, now_ns: i64) {
        if epoch == self.active_epoch && source == self.active_source { return; }
        self.expire_all(now_ns);
        // A new source or a restarted source starts a fresh sequence cycle.
        // Drop expansion state, but the orphan evidence already recorded above
        // stays available.
        self.sequences.clear();
        self.active_source = source;
        self.active_epoch = epoch;
    }

    /// Clears the sequence expansion state for `source` in place, as when a
    /// source restarts its own 16-bit counter without an election change. Any
    /// exchange still in flight is orphaned first so it remains evidence; its
    /// expanded identity is not silently reused by the restarted counter.
    pub fn restart_source(&mut self, source: SourceId, now_ns: i64) {
        self.orphan_exchanges_of(source, now_ns);
        self.sequences.remove(&source);
    }

    fn orphan_exchanges_of(&mut self, source: SourceId, now_ns: i64) {
        let matching: Vec<_> = self.exchanges.iter()
            .filter(|(key, _)| key.source == source)
            .map(|(key, _)| *key).collect();
        for key in matching {
            if let Some(partial) = self.exchanges.remove(&key) { self.record_orphan(&partial, now_ns); }
            self.insertion_order.retain(|candidate| *candidate != key);
        }
    }

    pub fn ingest(&mut self, message: &Message, local_timestamp: Timestamp, now_ns: i64) -> Result<IngestResult> {
        self.expire(now_ns);
        let header = message.header();
        if self.active_source != Some(header.source) {
            return Ok(IngestResult { sample: None, disposition: SampleDisposition::StaleEpoch });
        }
        if header.correction_nanos.unsigned_abs() > self.config.max_abs_correction_ns as u64 {
            return Err(Error::InvalidData("correction exceeds configured bound".into()));
        }
        // Expand the 16-bit wire sequence into a per-source extended sequence.
        // This happens before deduplication so an old cycle that arrives after
        // the current cycle is classified as Late, not conflated with the
        // coincidentally equal raw value of a current exchange.
        let raw_sequence = header.sequence;
        let state = self.sequences.entry(header.source).or_default();
        let Some(sequence) = state.expand(raw_sequence, self.config.unwrap_window) else {
            return Ok(IngestResult { sample: None, disposition: SampleDisposition::Late });
        };
        let key = ExchangeKey { source: header.source, domain: header.domain, sequence, epoch: self.active_epoch };
        if self.published.contains(&key) {
            return Ok(IngestResult { sample: None, disposition: SampleDisposition::Duplicate });
        }
        let is_new = !self.exchanges.contains_key(&key);
        if is_new {
            self.exchanges.insert(key, PartialExchange::new(key, raw_sequence, now_ns));
            self.insertion_order.push_back(key);
        }
        let partial = self.exchanges.get_mut(&key).expect("inserted exchange");
        partial.raw_sequence = raw_sequence;
        partial.last_seen_ns = now_ns;
        match message {
            Message::Sync { origin, .. } => {
                partial.t2 = Some(local_timestamp);
                partial.sync_correction_ns = header.correction_nanos;
                if let Some(origin) = origin { partial.t1 = Some(*origin); }
            }
            Message::FollowUp { precise_origin, .. } => {
                partial.t1 = Some(*precise_origin);
                partial.sync_correction_ns = partial.sync_correction_ns.saturating_add(header.correction_nanos);
            }
            Message::DelayReq { sent_at, .. } => partial.t3 = Some(*sent_at),
            Message::DelayResp { request_received_at, .. } => {
                partial.t4 = Some(*request_received_at);
                partial.delay_correction_ns = header.correction_nanos;
            }
            _ => return Ok(IngestResult { sample: None, disposition: SampleDisposition::Accepted }),
        }
        if !partial.complete() {
            self.enforce_capacity(now_ns);
            return Ok(IngestResult { sample: None, disposition: SampleDisposition::Accepted });
        }
        let partial = self.exchanges.remove(&key).unwrap();
        self.insertion_order.retain(|candidate| *candidate != key);
        let sample = TimestampSample::calculate(
            partial.key,
            partial.t1.unwrap(), partial.t2.unwrap(), partial.t3.unwrap(), partial.t4.unwrap(),
            partial.sync_correction_ns, partial.delay_correction_ns, now_ns,
        )?;
        self.published.insert(key);
        let disposition = if sample.mean_path_delay_ns < 0 { SampleDisposition::NegativeDelay } else { SampleDisposition::Accepted };
        Ok(IngestResult { sample: Some(sample), disposition })
    }

    pub fn ingest_sample(&mut self, sample: TimestampSample) -> IngestResult {
        if sample.key.epoch != self.active_epoch || self.active_source != Some(sample.key.source) {
            return IngestResult { sample: None, disposition: SampleDisposition::StaleEpoch };
        }
        if !self.published.insert(sample.key) {
            return IngestResult { sample: None, disposition: SampleDisposition::Duplicate };
        }
        let disposition = if sample.mean_path_delay_ns < 0 { SampleDisposition::NegativeDelay } else { SampleDisposition::Accepted };
        IngestResult { sample: Some(sample), disposition }
    }

    fn enforce_capacity(&mut self, now_ns: i64) {
        while self.exchanges.len() > self.config.max_inflight {
            let Some(oldest) = self.insertion_order.pop_front() else { break; };
            if let Some(partial) = self.exchanges.remove(&oldest) { self.record_orphan(&partial, now_ns); }
        }
    }

    pub fn expire(&mut self, now_ns: i64) {
        let expired: Vec<_> = self.exchanges.iter()
            .filter(|(_, partial)| now_ns.saturating_sub(partial.first_seen_ns) > self.config.exchange_timeout_ns)
            .map(|(key, _)| *key).collect();
        for key in expired {
            if let Some(partial) = self.exchanges.remove(&key) { self.record_orphan(&partial, now_ns); }
            self.insertion_order.retain(|candidate| *candidate != key);
        }
    }

    fn expire_all(&mut self, now_ns: i64) {
        let exchanges = std::mem::take(&mut self.exchanges);
        for partial in exchanges.values() { self.record_orphan(partial, now_ns); }
        self.insertion_order.clear();
    }

    fn record_orphan(&mut self, partial: &PartialExchange, now_ns: i64) {
        self.orphaned.push(OrphanReport {
            key: partial.key,
            raw_sequence: partial.raw_sequence,
            missing_t1: partial.t1.is_none(), missing_t2: partial.t2.is_none(),
            missing_t3: partial.t3.is_none(), missing_t4: partial.t4.is_none(),
            age_ns: now_ns.saturating_sub(partial.first_seen_ns),
        });
    }

    pub fn orphans(&self) -> &[OrphanReport] { &self.orphaned }
    pub fn inflight(&self) -> usize { self.exchanges.len() }
    pub fn active_epoch(&self) -> u64 { self.active_epoch }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::wire::Header;

    fn header(sequence: u16) -> Header {
        Header { domain: 1, sequence, source: SourceId::from_u64(1), flags: Header::TWO_STEP, correction_nanos: 0 }
    }

    #[test]
    fn out_of_order_two_step_exchange_completes() {
        let mut c = Correlator::new(CorrelatorConfig::default());
        c.set_active_source(Some(SourceId::from_u64(1)), 1, 0);
        let d = ClockDomain::Simulated;
        let messages = [
            Message::FollowUp { header: header(7), precise_origin: Timestamp::new(d, 1_000) },
            Message::Sync { header: header(7), origin: None },
            Message::DelayReq { header: header(7), sent_at: Timestamp::new(d, 2_100) },
            Message::DelayResp { header: header(7), request_received_at: Timestamp::new(d, 2_180), requester: SourceId::from_u64(9) },
        ];
        c.ingest(&messages[0], Timestamp::new(d, 0), 1).unwrap();
        c.ingest(&messages[1], Timestamp::new(d, 1_120), 2).unwrap();
        c.ingest(&messages[2], Timestamp::new(d, 2_100), 3).unwrap();
        let result = c.ingest(&messages[3], Timestamp::new(d, 0), 4).unwrap();
        let sample = result.sample.unwrap();
        assert_eq!(sample.key.sequence, 7);
        assert_eq!(sample.mean_path_delay_ns, 100);
        assert_eq!(sample.offset_ns, 20);
    }

    /// Builds a fully coherent four-frame exchange so tests can focus on how
    /// the 16-bit wire sequence is mapped to identity.
    fn exchange(c: &mut Correlator, raw: u16, base: i64, now: i64) -> Result<IngestResult> {
        let d = ClockDomain::Simulated;
        let messages = [
            Message::Sync { header: header(raw), origin: None },
            Message::FollowUp { header: header(raw), precise_origin: Timestamp::new(d, base) },
            Message::DelayReq { header: header(raw), sent_at: Timestamp::new(d, base + 100) },
            Message::DelayResp { header: header(raw), request_received_at: Timestamp::new(d, base + 100), requester: SourceId::from_u64(9) },
        ];
        c.ingest(&messages[0], Timestamp::new(d, base + 1_100), now)?;
        c.ingest(&messages[1], Timestamp::new(d, base), now)?;
        c.ingest(&messages[2], Timestamp::new(d, base + 100), now)?;
        c.ingest(&messages[3], Timestamp::new(d, base), now)
    }

    #[test]
    fn wrap_expands_sequences_so_both_cycles_are_distinct() {
        let mut c = Correlator::new(CorrelatorConfig::default());
        c.set_active_source(Some(SourceId::from_u64(1)), 1, 0);
        let low = exchange(&mut c, 65534, 0, 1).unwrap().sample.unwrap();
        let high = exchange(&mut c, 65535, 10_000, 2).unwrap().sample.unwrap();
        let wrapped = exchange(&mut c, 0, 20_000, 3).unwrap().sample.unwrap();
        let next = exchange(&mut c, 1, 30_000, 4).unwrap().sample.unwrap();
        assert_eq!(low.key.sequence, 65534);
        assert_eq!(high.key.sequence, 65535);
        assert_eq!(wrapped.key.sequence, 65_536, "0 after 65535 is the next cycle, not a duplicate");
        assert_eq!(next.key.sequence, 65_537);
    }

    #[test]
    fn wrapped_cycles_can_be_in_flight_together() {
        let mut c = Correlator::new(CorrelatorConfig::default());
        c.set_active_source(Some(SourceId::from_u64(1)), 1, 0);
        let d = ClockDomain::Simulated;
        // Start the exchange for 65535, then the whole exchange for 0 arrives
        // before 65535 finishes. Both must remain in flight at once.
        c.ingest(&Message::Sync { header: header(65535), origin: None }, Timestamp::new(d, 10), 1).unwrap();
        c.ingest(&Message::Sync { header: header(0), origin: None }, Timestamp::new(d, 20), 2).unwrap();
        assert_eq!(c.inflight(), 2);
        // Finishing the newer cycle first leaves the older one intact.
        c.ingest(&Message::FollowUp { header: header(0), precise_origin: Timestamp::new(d, 0) }, Timestamp::new(d, 0), 3).unwrap();
        c.ingest(&Message::DelayReq { header: header(0), sent_at: Timestamp::new(d, 100) }, Timestamp::new(d, 100), 4).unwrap();
        let newer = c.ingest(&Message::DelayResp { header: header(0), request_received_at: Timestamp::new(d, 100), requester: SourceId::from_u64(9) }, Timestamp::new(d, 0), 5).unwrap().sample.unwrap();
        assert_eq!(newer.key.sequence, 65_536);
        assert_eq!(c.inflight(), 1);
        // The older cycle's remaining frames still complete its exchange.
        c.ingest(&Message::FollowUp { header: header(65535), precise_origin: Timestamp::new(d, 1_000) }, Timestamp::new(d, 1_000), 6).unwrap();
        c.ingest(&Message::DelayReq { header: header(65535), sent_at: Timestamp::new(d, 1_100) }, Timestamp::new(d, 1_100), 7).unwrap();
        let older = c.ingest(&Message::DelayResp { header: header(65535), request_received_at: Timestamp::new(d, 1_100), requester: SourceId::from_u64(9) }, Timestamp::new(d, 1_000), 8).unwrap().sample.unwrap();
        assert_eq!(older.key.sequence, 65_535);
    }

    #[test]
    fn frames_from_an_older_cycle_beyond_the_window_are_late() {
        let mut c = Correlator::new(CorrelatorConfig::default());
        c.set_active_source(Some(SourceId::from_u64(1)), 1, 0);
        exchange(&mut c, 65535, 0, 1).unwrap();
        exchange(&mut c, 0, 10_000, 2).unwrap();
        // High-water is 65_536 (cycle 1). Raw 40000 is 25536 behind it in
        // 16-bit space, which is outside the default 0x4000 window, so it
        // belongs to an older cycle and is late.
        let late = exchange(&mut c, 40_000, 20_000, 3).unwrap();
        assert_eq!(late.disposition, SampleDisposition::Late);
        assert!(late.sample.is_none());
        // Raw 0 is inside the window: it is the current cycle's first exchange
        // re-sent late, so it is a duplicate rather than a new cycle.
        let reordered = exchange(&mut c, 0, 30_000, 4).unwrap();
        assert_eq!(reordered.disposition, SampleDisposition::Duplicate);
    }

    #[test]
    fn duplicate_is_scoped_to_its_own_exchange_across_wrap() {
        let mut c = Correlator::new(CorrelatorConfig::default());
        c.set_active_source(Some(SourceId::from_u64(1)), 1, 0);
        exchange(&mut c, 65535, 0, 1).unwrap();
        exchange(&mut c, 0, 10_000, 2).unwrap();
        // Re-sending raw 0 after it wrapped must be a duplicate of the 0
        // exchange, not of the 65535 exchange, and not a new exchange.
        let again = exchange(&mut c, 0, 20_000, 3).unwrap();
        assert_eq!(again.disposition, SampleDisposition::Duplicate);
    }

    #[test]
    fn switching_epoch_orphans_old_exchange() {
        let mut c = Correlator::new(CorrelatorConfig::default());
        c.set_active_source(Some(SourceId::from_u64(1)), 1, 0);
        c.ingest(&Message::Sync { header: header(2), origin: None }, Timestamp::new(ClockDomain::Simulated, 10), 1).unwrap();
        c.set_active_source(Some(SourceId::from_u64(2)), 2, 2);
        assert_eq!(c.inflight(), 0);
        assert_eq!(c.orphans().len(), 1);
        assert_eq!(c.orphans()[0].raw_sequence, 2);
    }

    #[test]
    fn source_restart_clears_expansion_but_keeps_orphans() {
        let mut c = Correlator::new(CorrelatorConfig::default());
        c.set_active_source(Some(SourceId::from_u64(1)), 1, 0);
        // Advance through a wrap so the old high-water mark is in a later
        // cycle than the raw values seen afterwards.
        for (index, raw) in [65535u16, 0, 1, 2].into_iter().enumerate() {
            let result = exchange(&mut c, raw, index as i64 * 10_000, index as i64 + 1).unwrap();
            assert_eq!(result.disposition, SampleDisposition::Accepted);
        }
        assert_eq!(c.inflight(), 0);
        // A lingering partial exchange is orphaned by the restart.
        c.ingest(&Message::Sync { header: header(3), origin: None }, Timestamp::new(ClockDomain::Simulated, 10), 5).unwrap();
        assert_eq!(c.inflight(), 1);
        // Same source, new epoch: expansion state resets, so a low raw value is
        // again a fresh cycle rather than "behind" its old high-water mark.
        c.set_active_source(Some(SourceId::from_u64(1)), 2, 6);
        let restarted = exchange(&mut c, 0, 0, 7).unwrap();
        assert_eq!(restarted.disposition, SampleDisposition::Accepted);
        assert_eq!(restarted.sample.unwrap().key.sequence, 0, "restart dropped the old high-water mark");
        assert_eq!(c.orphans().len(), 1, "orphan evidence survives the restart");
        assert_eq!(c.orphans()[0].raw_sequence, 3);
    }

    #[test]
    fn in_place_restart_clears_expansion_and_orphans_inflight() {
        let mut c = Correlator::new(CorrelatorConfig::default());
        c.set_active_source(Some(SourceId::from_u64(1)), 1, 0);
        for (index, raw) in [65535u16, 0, 1, 2].into_iter().enumerate() {
            exchange(&mut c, raw, index as i64 * 10_000, index as i64 + 1).unwrap();
        }
        // Leave one exchange open, then restart the same source without an
        // election change.
        c.ingest(&Message::Sync { header: header(3), origin: None }, Timestamp::new(ClockDomain::Simulated, 10), 5).unwrap();
        c.restart_source(SourceId::from_u64(1), 6);
        assert_eq!(c.inflight(), 0, "in-flight exchange orphaned by restart");
        assert_eq!(c.orphans().len(), 1);
        assert_eq!(c.orphans()[0].raw_sequence, 3);
        // The restarted counter starts fresh: low raw values are new cycles, not
        // late frames from before the restart.
        let restarted = exchange(&mut c, 0, 0, 7).unwrap();
        assert_eq!(restarted.disposition, SampleDisposition::Accepted);
        assert_eq!(restarted.sample.unwrap().key.sequence, 0);
    }
}
