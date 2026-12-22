use super::*;

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct GcEstimate {
    pub segments: u64,
    pub source_bytes: u64,
    pub copy_bytes: u64,
    pub reclaimable_bytes: u64,
    pub required_free_bytes: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub required_index_free_bytes: Option<u64>,
    pub records: u64,
    pub planning_seconds: f64,
    pub minimum_copy_seconds: f64,
    pub estimated_seconds: f64,
    pub copy_rate_limit_bytes_per_second: u64,
    pub copy_budget_bytes: u64,
    pub force: bool,
    pub space_pressure: bool,
}

#[derive(Debug, Clone, Copy, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum GcPhase {
    #[default]
    Queued,
    CleaningRetired,
    Planning,
    Copying,
    Publishing,
    Retiring,
    Completed,
    Busy,
    Failed,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct GcProgressSnapshot {
    pub phase: GcPhase,
    pub segments_scanned: u64,
    pub records_scanned: u64,
    pub segments_processed: u64,
    pub segments_skipped: u64,
    pub records_processed: u64,
    pub copied_bytes: u64,
    pub reclaimed_bytes: u64,
    pub retired_segments: u64,
    pub relocated_objects: u64,
    pub estimate: Option<GcEstimate>,
    pub elapsed_seconds: f64,
    pub records_scanned_per_second: f64,
    pub copy_bytes_per_second: f64,
    pub segments_per_second: f64,
    pub eta_seconds: Option<f64>,
}

struct RunProgress {
    snapshot: GcProgressSnapshot,
    planning_started: Option<Instant>,
    copy_started: Option<Instant>,
    finished: Option<Instant>,
}

pub(crate) struct GcProgress {
    started: Instant,
    run: Mutex<RunProgress>,
}

impl GcProgress {
    pub(crate) fn new() -> Self {
        Self {
            started: Instant::now(),
            run: Mutex::new(RunProgress {
                snapshot: GcProgressSnapshot::default(),
                planning_started: None,
                copy_started: None,
                finished: None,
            }),
        }
    }

    pub(super) fn update(&self, update: impl FnOnce(&mut GcProgressSnapshot)) {
        update(&mut self.run.lock().snapshot);
    }

    pub(crate) fn phase(&self, phase: GcPhase) {
        let mut run = self.run.lock();
        run.snapshot.phase = phase;
        match phase {
            GcPhase::Planning => run.planning_started = Some(Instant::now()),
            GcPhase::Completed | GcPhase::Failed | GcPhase::Busy => {
                run.finished = Some(Instant::now())
            }
            _ => {}
        }
    }

    pub(super) fn begin_compaction(&self, estimate: Option<GcEstimate>) {
        let mut run = self.run.lock();
        run.snapshot.estimate = estimate;
        run.copy_started = Some(Instant::now());
    }

    pub(crate) fn snapshot(&self) -> GcProgressSnapshot {
        let run = self.run.lock();
        let end = run.finished.unwrap_or_else(Instant::now);
        let mut snapshot = run.snapshot.clone();
        snapshot.elapsed_seconds = (end - self.started).as_secs_f64();
        if let Some(start) = run.planning_started {
            let seconds = snapshot.estimate.as_ref().map_or_else(
                || (run.copy_started.unwrap_or(end) - start).as_secs_f64(),
                |plan| plan.planning_seconds,
            );
            if seconds > 0.0 {
                snapshot.records_scanned_per_second = snapshot.records_scanned as f64 / seconds;
            }
        }
        if let Some(start) = run.copy_started {
            let seconds = (end - start).as_secs_f64();
            if seconds > 0.0 {
                snapshot.copy_bytes_per_second = snapshot.copied_bytes as f64 / seconds;
                snapshot.segments_per_second = snapshot.segments_processed as f64 / seconds;
            }
        }
        if matches!(snapshot.phase, GcPhase::Completed) {
            snapshot.eta_seconds = Some(0.0);
        } else if run.finished.is_none()
            && let Some(plan) = &snapshot.estimate
        {
            let bytes_left = plan.copy_bytes.saturating_sub(snapshot.copied_bytes);
            let records_left = plan.records.saturating_sub(snapshot.records_processed);
            let segments_left = plan.segments.saturating_sub(snapshot.segments_processed);
            let rate_limit = plan.copy_rate_limit_bytes_per_second as f64;
            let copy_rate = if snapshot.copy_bytes_per_second > 0.0 {
                snapshot.copy_bytes_per_second.min(rate_limit)
            } else {
                rate_limit
            };
            let scan_rate = snapshot.records_scanned_per_second;
            if bytes_left > 0
                || records_left > 0
                || segments_left > 0 && snapshot.segments_per_second > 0.0
            {
                let read_seconds = if scan_rate > 0.0 {
                    records_left as f64 / scan_rate
                } else {
                    0.0
                };
                let segment_seconds = if snapshot.segments_per_second > 0.0 {
                    segments_left as f64 / snapshot.segments_per_second
                } else {
                    0.0
                };
                snapshot.eta_seconds = Some(
                    (bytes_left as f64 / copy_rate)
                        .max(read_seconds)
                        .max(segment_seconds),
                );
            }
        }
        snapshot
    }
}
