use crate::engine::{EngineStatus, GcOptions, GcReport, SyncEngine, SyncRoundReport, VaultProbe};
use crate::error::Result;
use crate::library::{is_ignored_name, normalize_rel_path};
use crate::protocol::{sha256_hex, VersionSnapshot};
use crate::webdav::ConnectionCheck;
use std::fs;
use std::io::ErrorKind;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, UNIX_EPOCH};

/// Compute a deterministic per-path manifest signature over `root` covering:
/// (NFC rel_path, kind [dir|file], size, mtime_secs, mtime_nanos).
/// Because every file AND directory path + mtime is included, moves, renames,
/// and same-size edits are ALWAYS detected immediately!
pub fn compute_local_signature(root: &Path) -> Result<String> {
    let mut rows: Vec<String> = Vec::new();
    if root.exists() && root.is_dir() {
        walk_signature(root, root, &mut rows)?;
    }
    rows.sort();
    let joined = rows.join("\n");
    Ok(sha256_hex(joined.as_bytes()))
}

fn walk_signature(root: &Path, dir: &Path, rows: &mut Vec<String>) -> Result<()> {
    let rd = match fs::read_dir(dir) {
        Ok(rd) => rd,
        Err(e) if e.kind() == ErrorKind::NotFound => return Ok(()),
        Err(e) => return Err(e.into()),
    };
    for entry in rd {
        let entry = match entry {
            Ok(e) => e,
            Err(e) if e.kind() == ErrorKind::NotFound => continue,
            Err(e) => return Err(e.into()),
        };
        let name = entry.file_name().to_string_lossy().into_owned();
        if is_ignored_name(&name) {
            continue;
        }
        let abs = entry.path();
        let meta = match fs::symlink_metadata(&abs) {
            Ok(m) => m,
            Err(e) if e.kind() == ErrorKind::NotFound => continue,
            Err(e) => return Err(e.into()),
        };
        if meta.file_type().is_symlink() {
            continue;
        }
        let rel = abs
            .strip_prefix(root)
            .map(|p| normalize_rel_path(&p.to_string_lossy()))
            .unwrap_or_default();
        let (ms, mn) = meta
            .modified()
            .ok()
            .and_then(|t| t.duration_since(UNIX_EPOCH).ok())
            .map(|d| (d.as_secs(), d.subsec_nanos()))
            .unwrap_or((0, 0));
        if meta.is_dir() {
            rows.push(format!("D|{rel}|{ms}.{mn}"));
            walk_signature(root, &abs, rows)?;
        } else if meta.is_file() {
            rows.push(format!("F|{rel}|{}|{ms}.{mn}", meta.len()));
        }
    }
    Ok(())
}

/// Configuration for the iCloud-like SyncCoordinator.
#[derive(Debug, Clone)]
pub struct CoordinatorConfig {
    pub library_root: PathBuf,
    pub base_poll_interval: Duration,
    pub max_backoff: Duration,
    /// Maximum immediate follow-up rounds when local edits arrive mid-sync.
    pub max_followup_rounds: usize,
}

impl CoordinatorConfig {
    pub fn new(library_root: impl Into<PathBuf>) -> Self {
        Self {
            library_root: library_root.into(),
            base_poll_interval: Duration::from_secs(15),
            max_backoff: Duration::from_secs(300),
            max_followup_rounds: 4,
        }
    }
}

/// Outcome of a coordinator-managed sync trigger (may include follow-up rounds if edits arrived mid-sync).
#[derive(Debug, Clone, Default)]
pub struct CoordinatorRunOutcome {
    pub rounds_executed: usize,
    pub reports: Vec<SyncRoundReport>,
    pub skipped_clean_background: bool,
}

struct CoordinatorInner {
    engine: SyncEngine,
    last_synced_sig: Option<String>,
    consecutive_errors: u32,
    current_backoff: Duration,
}

/// Responsive iCloud-like sync coordinator wrapping `SyncEngine`.
/// All engine, signature, and backoff state is serialized under a single mutex so concurrent
/// triggers never race or tear backoff state.
pub struct SyncCoordinator {
    config: CoordinatorConfig,
    inner: Mutex<CoordinatorInner>,
    pending_local_change: Arc<AtomicBool>,
}

impl SyncCoordinator {
    pub fn new(config: CoordinatorConfig, engine: SyncEngine) -> Self {
        let base = config.base_poll_interval;
        Self {
            config,
            inner: Mutex::new(CoordinatorInner {
                engine,
                last_synced_sig: None,
                consecutive_errors: 0,
                current_backoff: base,
            }),
            pending_local_change: Arc::new(AtomicBool::new(false)),
        }
    }

    /// Returns a shareable handle to set the `pending_local_change` dirty flag from FS watchers or editor hooks.
    pub fn dirty_flag(&self) -> Arc<AtomicBool> {
        Arc::clone(&self.pending_local_change)
    }

    /// Notify coordinator that a local edit/rename/move occurred (even while a sync round is in flight!).
    pub fn notify_local_change(&self) {
        self.pending_local_change.store(true, Ordering::SeqCst);
    }

    pub fn is_dirty(&self) -> bool {
        if self.pending_local_change.load(Ordering::SeqCst) {
            return true;
        }
        let Ok(cur) = compute_local_signature(&self.config.library_root) else {
            return true;
        };
        let guard = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        guard.last_synced_sig.as_deref() != Some(cur.as_str())
    }

    pub fn current_backoff(&self) -> Duration {
        self.inner
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .current_backoff
    }

    pub fn consecutive_errors(&self) -> u32 {
        self.inner
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .consecutive_errors
    }

    /// Run a sync round with pre-upload signature comparison + mid-round edit follow-up loop.
    /// Edits arriving during an in-flight round (including during WebDAV PUTs) are NEVER swallowed!
    pub fn sync_now(&self) -> Result<CoordinatorRunOutcome> {
        self.sync_now_with_hook(|_| {})
    }

    /// Same as `sync_now`, with a test/instrumentation hook invoked right after each engine round completes
    /// (before checking `pending_local_change` / post-signature) to deterministically test mid-round edits.
    pub fn sync_now_with_hook<F>(&self, mut after_round: F) -> Result<CoordinatorRunOutcome>
    where
        F: FnMut(usize),
    {
        let mut inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        self.sync_locked(&mut inner, &mut after_round)
    }

    fn sync_locked<F>(
        &self,
        inner: &mut CoordinatorInner,
        after_round: &mut F,
    ) -> Result<CoordinatorRunOutcome>
    where
        F: FnMut(usize),
    {
        let mut outcome = CoordinatorRunOutcome::default();
        let max_rounds = self.config.max_followup_rounds.max(1);

        for round_idx in 0..max_rounds {
            let was_dirty = self.pending_local_change.swap(false, Ordering::SeqCst);

            match inner.engine.sync_once() {
                Ok(report) => {
                    let baseline_sig = report.post_applied_sig.clone();
                    inner.last_synced_sig = Some(baseline_sig.clone());
                    inner.consecutive_errors = 0;
                    inner.current_backoff = self.config.base_poll_interval;

                    outcome.rounds_executed += 1;
                    outcome.reports.push(report);

                    after_round(round_idx);

                    // Compare fresh disk signature against `report.post_applied_sig` (captured
                    // right after scan + any local remote-apply writes, BEFORE WebDAV PUTs).
                    let dirty_again = self.pending_local_change.load(Ordering::SeqCst);
                    let more_siblings = outcome
                        .reports
                        .last()
                        .map(|r| r.remaining_concurrent_tips > 0 && r.deferred_by_editor == 0)
                        .unwrap_or(false);
                    let now_sig = compute_local_signature(&self.config.library_root)?;
                    if now_sig != baseline_sig {
                        // A real mid-round local edit occurred on disk! Do NOT overwrite last_synced_sig
                        // with now_sig; mark dirty and execute a follow-up round.
                        self.pending_local_change.store(true, Ordering::SeqCst);
                        continue;
                    }
                    if more_siblings {
                        continue;
                    }
                    if !dirty_again {
                        break;
                    }
                }
                Err(e) => {
                    if was_dirty {
                        self.pending_local_change.store(true, Ordering::SeqCst);
                    }
                    inner.consecutive_errors = inner.consecutive_errors.saturating_add(1);
                    let shift = inner.consecutive_errors.min(6);
                    inner.current_backoff = self
                        .config
                        .base_poll_interval
                        .saturating_mul(1u32 << shift)
                        .min(self.config.max_backoff);
                    return Err(e);
                }
            }
        }
        Ok(outcome)
    }

    /// Explicit app-background / resign-active flush:
    /// Checks `pending_local_change` AND fresh per-path signature under the serialized lock;
    /// flushes immediately if dirty.
    pub fn on_background_or_resign(&self) -> Result<CoordinatorRunOutcome> {
        let mut inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        let dirty = if self.pending_local_change.load(Ordering::SeqCst) {
            true
        } else {
            match compute_local_signature(&self.config.library_root) {
                Ok(cur) => inner.last_synced_sig.as_deref() != Some(cur.as_str()),
                Err(_) => true,
            }
        };
        if !dirty {
            return Ok(CoordinatorRunOutcome {
                rounds_executed: 0,
                reports: Vec::new(),
                skipped_clean_background: true,
            });
        }
        self.sync_locked(&mut inner, &mut |_| {})
    }

    /// Network restored hook: resets exponential backoff and syncs immediately.
    pub fn on_network_restored(&self) -> Result<CoordinatorRunOutcome> {
        let mut inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        inner.consecutive_errors = 0;
        inner.current_backoff = self.config.base_poll_interval;
        self.sync_locked(&mut inner, &mut |_| {})
    }

    /// Foreground / wake hook: resets exponential backoff and syncs immediately.
    pub fn on_wake(&self) -> Result<CoordinatorRunOutcome> {
        self.on_network_restored()
    }

    pub fn test_connection(&self) -> Result<ConnectionCheck> {
        let inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        inner.engine.test_connection()
    }

    pub fn probe_remote_vault(&self) -> Result<VaultProbe> {
        let mut inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        inner.engine.probe_remote_vault()
    }

    pub fn status(&self) -> Result<EngineStatus> {
        let inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        inner.engine.status()
    }

    pub fn clear_backoff(&self) -> Result<()> {
        let mut inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        inner.engine.client().clear_backoff()?;
        inner.consecutive_errors = 0;
        inner.current_backoff = self.config.base_poll_interval;
        Ok(())
    }

    pub fn read_version(&self, doc_id: &str, commit_id: &str) -> Result<VersionSnapshot> {
        let mut inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        inner.engine.read_version(doc_id, commit_id)
    }

    pub fn write_checkpoint(&self) -> Result<u64> {
        let mut inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        inner.engine.write_checkpoint()
    }

    pub fn run_gc(&self, min_object_age_secs: u64) -> Result<GcReport> {
        let mut inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        inner.engine.run_gc(min_object_age_secs)
    }

    pub fn run_gc_with_options(&self, opts: GcOptions) -> Result<GcReport> {
        let mut inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        inner.engine.run_gc_with_options(opts)
    }

    /// Roll back `doc_id` to `commit_id` and refresh `last_synced_sig` so `is_dirty()` stays clean.
    pub fn rollback(&self, doc_id: &str, commit_id: &str) -> Result<String> {
        let mut inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        let new_cid = inner.engine.rollback(doc_id, commit_id)?;
        inner.last_synced_sig = Some(compute_local_signature(&self.config.library_root)?);
        self.pending_local_change.store(false, Ordering::SeqCst);
        Ok(new_cid)
    }

    /// Access underlying engine under lock (for version history, rollback, checkpoint, GC).
    pub fn with_engine<R>(&self, f: impl FnOnce(&mut SyncEngine) -> R) -> R {
        let mut guard = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        f(&mut guard.engine)
    }
}
