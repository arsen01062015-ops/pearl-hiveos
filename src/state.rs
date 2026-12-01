//! Shared worker state, difficulty-weighted share rate and the JSONL/console log.
use crate::protocol::PoolJob;
use anyhow::{bail, Result};
use crossbeam_channel::{bounded, Receiver, Sender};
use serde_json::{json, Map, Value};
use std::collections::VecDeque;
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::thread::JoinHandle;
use std::time::{Instant, SystemTime, UNIX_EPOCH};

#[derive(Clone, Debug)]
pub struct Generation {
    pub number: u64,
    session: u64,
    pub job: Arc<PoolJob>,
}

#[derive(Default)]
struct Jobs {
    current: Option<Generation>,
    next_number: u64,
    session: u64,
}

/// Rolling (max 30 min) rates of submitted and pool-accepted work.
pub struct ShareRate {
    start: Instant,
    submitted: VecDeque<(Instant, f64)>,
    accepted: VecDeque<(Instant, f64)>,
}
const WINDOW: f64 = 1800.0;
impl ShareRate {
    pub fn new() -> Self {
        ShareRate { start: Instant::now(), submitted: VecDeque::new(), accepted: VecDeque::new() }
    }
    pub fn reset(&mut self, start: Instant) {
        self.start = start;
        self.submitted.clear();
        self.accepted.clear();
    }
    fn expire(entries: &mut VecDeque<(Instant, f64)>, now: Instant) {
        while let Some((t, _)) = entries.front() {
            if now.duration_since(*t).as_secs_f64() >= WINDOW {
                entries.pop_front();
            } else {
                break;
            }
        }
    }
    pub fn record_submission(&mut self, work: f64, now: Instant) {
        self.submitted.push_back((now, work));
        Self::expire(&mut self.submitted, now);
    }
    pub fn record_acceptance(&mut self, work: f64, now: Instant) {
        self.accepted.push_back((now, work));
    }
    pub fn snapshot(&mut self) -> Value {
        self.snapshot_at(Instant::now())
    }
    fn snapshot_at(&mut self, now: Instant) -> Value {
        Self::expire(&mut self.submitted, now);
        Self::expire(&mut self.accepted, now);
        let elapsed = now.duration_since(self.start).as_secs_f64().min(WINDOW);
        let rate = |entries: &VecDeque<(Instant, f64)>| {
            if elapsed > 0.0 { entries.iter().map(|(_, work)| work).sum::<f64>() / elapsed / 1e12 } else { 0.0 }
        };
        json!({"submitted_TH_s_30m": rate(&self.submitted), "accepted_TH_s_30m": rate(&self.accepted),
               "submitted_window_s": elapsed, "submitted_shares_30m": self.submitted.len(),
               "accepted_shares_30m": self.accepted.len()})
    }
}

#[derive(Default, Clone, Copy)]
pub struct Counters {
    pub accepted: u64,
    pub rejected: u64,
    pub stale: u64,
}

pub struct State {
    jobs: Mutex<Jobs>,
    pub ready: AtomicBool,
    pub stop_mining: AtomicBool,
    pub abort: AtomicBool,
    error: Mutex<Option<String>>,
    pub counters: Mutex<Counters>,
    pub compression: Mutex<Option<String>>,
    pub share_rate: Mutex<ShareRate>,
    submit_previous: bool,
}

impl State {
    pub fn new() -> Arc<Self> {
        Arc::new(State {
            jobs: Mutex::new(Jobs::default()),
            ready: AtomicBool::new(false),
            stop_mining: AtomicBool::new(false),
            abort: AtomicBool::new(false),
            error: Mutex::new(None),
            counters: Mutex::new(Counters::default()),
            compression: Mutex::new(None),
            share_rate: Mutex::new(ShareRate::new()),
            submit_previous: std::env::var("PEARL_SUBMIT_PREVIOUS_JOB").map(|v| v != "0").unwrap_or(true),
        })
    }
    pub fn update_job(&self, job: &PoolJob) -> Generation {
        let mut jobs = self.jobs.lock().unwrap();
        if let Some(current) = &jobs.current {
            if *current.job == *job {
                return current.clone();
            }
        }
        let next = Generation { number: jobs.next_number, session: jobs.session, job: Arc::new(job.clone()) };
        jobs.next_number += 1;
        jobs.current = Some(next.clone());
        next
    }
    pub fn clear_job(&self) {
        let mut jobs = self.jobs.lock().unwrap();
        jobs.current = None;
        jobs.session += 1;
    }
    pub fn job(&self) -> Option<Generation> {
        self.jobs.lock().unwrap().current.clone()
    }
    /// A superseded job stays submittable while the pool only refreshed the merkle part
    /// (pools may refresh the job at the same height and still accept such shares).
    pub fn submittable(&self, g: &Generation) -> bool {
        self.jobs.lock().unwrap().current.as_ref().is_some_and(|current|
            current.session == g.session
                && (current.number == g.number || (self.submit_previous && g.job.same_work(&current.job)))
        )
    }
    pub fn counters(&self) -> Counters {
        *self.counters.lock().unwrap()
    }
    pub fn add_stale(&self, n: u64) {
        self.counters.lock().unwrap().stale += n;
    }
    pub fn fail(&self, msg: String) {
        let mut e = self.error.lock().unwrap();
        if e.is_none() {
            *e = Some(msg);
        }
        self.abort.store(true, Ordering::SeqCst);
        self.stop_mining.store(true, Ordering::SeqCst);
        self.ready.store(true, Ordering::SeqCst);
    }
    pub fn check(&self) -> Result<()> {
        if let Some(e) = &*self.error.lock().unwrap() {
            bail!("worker failed: {e}");
        }
        if self.abort.load(Ordering::SeqCst) {
            bail!("workers aborted");
        }
        Ok(())
    }
}

pub fn now_unix() -> f64 {
    SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_secs_f64()
}

type LogItem = Option<(Value, Option<Value>)>;

/// JSONL file + console output on its own thread; accepted proofs saved as an artifact.
#[derive(Clone)]
pub struct Log {
    tx: Sender<LogItem>,
}

pub struct LogThread {
    pub log: Log,
    handle: Option<JoinHandle<()>>,
}

impl Log {
    pub fn start(path: PathBuf, json_output: bool, state: Arc<State>) -> Result<LogThread> {
        if let Some(dir) = path.parent() {
            std::fs::create_dir_all(dir)?;
        }
        let mut file = std::fs::File::create(&path)?;
        let save_artifacts = path != Path::new("/dev/null");
        let (tx, rx): (Sender<LogItem>, Receiver<LogItem>) = bounded(1024);
        let artifact_dir = path.parent().map(|p| p.to_path_buf()).unwrap_or_default();
        let handle = std::thread::Builder::new().name("pearl-log".into()).spawn(move || {
            let mut run = || -> Result<()> {
                while let Ok(Some((row, artifact))) = rx.recv() {
                    writeln!(file, "{row}")?;
                    file.flush()?;
                    let line = if json_output { row.to_string() } else { crate::console::format_event(&row) };
                    println!("{line}");
                    if let Some(a) = artifact.filter(|_| save_artifacts) {
                        let tmp = artifact_dir.join("accepted-pool-proof.json.tmp");
                        std::fs::write(&tmp, serde_json::to_string_pretty(&a)? + "\n")?;
                        std::fs::rename(&tmp, artifact_dir.join("accepted-pool-proof.json"))?;
                    }
                }
                Ok(())
            };
            if let Err(e) = run() {
                state.fail(format!("log worker: {e}"));
            }
        })?;
        Ok(LogThread { log: Log { tx }, handle: Some(handle) })
    }
    pub fn event(&self, event: &str, fields: Value) {
        self.emit(event, fields, None)
    }
    pub fn emit(&self, event: &str, fields: Value, artifact: Option<Value>) {
        let mut row = Map::new();
        row.insert("time".into(), json!(now_unix()));
        row.insert("event".into(), json!(event));
        if let Value::Object(m) = fields {
            row.extend(m);
        }
        let _ = self.tx.send(Some((Value::Object(row), artifact)));
    }
}

impl LogThread {
    pub fn close(mut self) {
        let _ = self.log.tx.send(None);
        if let Some(h) = self.handle.take() {
            let _ = h.join();
        }
    }
}

/// Merge JSON objects (later keys win).
pub fn merge(parts: &[Value]) -> Value {
    let mut m = Map::new();
    for p in parts {
        if let Value::Object(o) = p {
            for (k, v) in o {
                m.insert(k.clone(), v.clone());
            }
        }
    }
    Value::Object(m)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn submitted_and_accepted_rates_use_only_work_inside_the_window() {
        use std::time::Duration;

        let start = Instant::now();
        let mut rate = ShareRate::new();
        rate.reset(start);
        rate.record_submission(12e12, start + Duration::from_secs(1));
        rate.record_submission(30e12, start + Duration::from_secs(2));
        rate.record_acceptance(12e12, start + Duration::from_secs(3));

        let snapshot = rate.snapshot_at(start + Duration::from_secs(6));
        assert_eq!(snapshot["submitted_TH_s_30m"], json!(7.0));
        assert_eq!(snapshot["accepted_TH_s_30m"], json!(2.0));
        assert_eq!(snapshot["submitted_shares_30m"], 2);
        assert_eq!(snapshot["accepted_shares_30m"], 1);

        let snapshot = rate.snapshot_at(start + Duration::from_secs(1803));
        assert_eq!(snapshot["submitted_window_s"], json!(1800.0));
        assert_eq!(snapshot["submitted_shares_30m"], 0);
        assert_eq!(snapshot["accepted_shares_30m"], 0);
    }

    #[test]
    fn reconnect_invalidates_the_previous_sessions_proofs() {
        let state = State::new();
        let job = PoolJob {
            job_id: "same-job-id".into(),
            header: vec![0; 76],
            raw_target: primitive_types::U256::one(),
            cert_version: 3,
        };
        let previous = state.update_job(&job);
        assert!(state.submittable(&previous));
        assert_eq!(state.update_job(&job).number, previous.number);

        state.clear_job();
        assert!(state.job().is_none());
        assert!(!state.submittable(&previous));

        let current = state.update_job(&job);
        assert_ne!(current.number, previous.number);
        assert!(!state.submittable(&previous));
        assert!(state.submittable(&current));
    }
}
