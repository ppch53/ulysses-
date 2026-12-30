use crate::error::{Result, SyncError};
use crate::hlc::{ClockSource, HlcClock, HlcTimestamp, SystemClock};
use crate::library::{
    apply_snapshot_moving_from, normalize_rel_path, DocMergeOutcome, LibraryAdapter, ScanCache,
    ScanResult,
};
use crate::protocol::{
    checkpoint_remote_path, commit_remote_path, compute_tree_hash,
    deterministic_conflict_copy_id, format_commit_id, head_remote_path, object_remote_path,
    sha256_hex, validate_remote_segment, Checkpoint, CommitBundle, CommitEntry, CommitOp, DocKind,
    DocSnapshot, DocTip, FileEntry, Head, LibraryMeta, VersionInfo, VersionSnapshot,
    DEFAULT_INLINE_BLOB_THRESHOLD, PROTOCOL_VERSION,
};
use crate::webdav::{is_strong_etag, ConnectionCheck, QuotaSnapshot, WebDavClient};
use base64::engine::general_purpose::STANDARD as BASE64;
use base64::Engine;
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::fs;
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use uuid::Uuid;

/// Refresh events emitted to the host app / editor when sync mutates local files.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum RefreshEvent {
    Created {
        doc_id: String,
        rel_path: String,
    },
    Updated {
        doc_id: String,
        rel_path: String,
    },
    Deleted {
        doc_id: String,
        rel_path: String,
    },
    Moved {
        doc_id: String,
        from: String,
        to: String,
    },
    ConflictCopyCreated {
        original_doc_id: String,
        original_path: String,
        copy_doc_id: String,
        copy_path: String,
        parent_group: String,
    },
    Quarantined {
        doc_id: String,
        original_path: String,
        quarantine_path: PathBuf,
    },
}

/// Bridge between the sync core and an active text editor (iOS/macOS/desktop).
pub trait EditorBridge: Send + Sync {
    /// Return false if the document is currently open with unsaved edits and must not be replaced yet.
    fn may_replace(&self, _doc_id: &str, _rel_path: &str) -> bool {
        true
    }

    fn has_unsaved_changes(&self, _doc_id: &str, _rel_path: &str) -> bool {
        false
    }

    fn on_refresh(&self, _event: RefreshEvent) {}
}

#[derive(Debug, Default)]
pub struct NoopEditorBridge;

impl EditorBridge for NoopEditorBridge {}

/// Record describing a conflict copy materialized during `sync_once()`.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct ConflictCopyRecord {
    pub original_doc_id: String,
    pub original_path: String,
    pub copy_doc_id: String,
    pub copy_path: String,
    pub source_label: String,
}

/// Summary returned by `SyncEngine::probe_remote_vault()`.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct VaultProbe {
    pub root_exists: bool,
    pub library_exists: bool,
    pub library_id: Option<String>,
    pub adapter: Option<String>,
    pub protocol_version: Option<u32>,
    pub peer_count: usize,
    pub has_foreign_entries: bool,
    pub foreign_entries: Vec<String>,
}

/// Read-only status snapshot for host UIs / diagnostics.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct EngineStatus {
    pub device_id: String,
    pub library_id: Option<String>,
    pub bound_base_url: Option<String>,
    pub adapter: String,
    pub local_seq: u64,
    pub min_seq: u64,
    pub checkpoint_seq: Option<u64>,
    pub gc_epoch: u64,
    pub tracked_docs: usize,
    pub pending_editor_resolutions: usize,
    pub unresolved_concurrent_tips: usize,
    pub has_pending_journal: bool,
    pub quota: QuotaSnapshot,
}

/// Configurable options for `SyncEngine::run_gc_with_options()`.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct GcOptions {
    pub min_object_age_secs: u64,
    /// Number of most-recent history entries per doc whose blobs are protected from remote GC.
    /// Defaults to 0 (only live tips, base docs, and concurrent tips are protected).
    pub keep_history_versions: usize,
    /// When true, delete superseded `checkpoints/<device>/<seq>.json` with `seq < checkpoint_seq`.
    pub prune_old_checkpoints: bool,
    /// Optional cap (bytes) for local `state_dir/blobs/` cache (never deletes live blobs).
    pub max_local_blob_cache_bytes: Option<u64>,
}

impl Default for GcOptions {
    fn default() -> Self {
        Self {
            min_object_age_secs: 0,
            keep_history_versions: 0,
            prune_old_checkpoints: true,
            max_local_blob_cache_bytes: None,
        }
    }
}

/// Engine configuration.
#[derive(Debug, Clone)]
pub struct EngineConfig {
    pub library_root: PathBuf,
    pub state_dir: PathBuf,
    /// Inline blob threshold in bytes (default 32 KiB).
    pub inline_blob_threshold: usize,
    /// If true, run a `HEAD` check before reusing an entry from `state.uploaded_blobs`.
    pub verify_reused_blobs: bool,
    /// If true, allow inferring `Delete` for non-Trash vanished files (useful for generic folders
    /// when users delete files directly; false by default so Ulysses only deletes on Trash-empty).
    pub allow_direct_delete: bool,
    /// Human-readable device label used when tagging conflict copies.
    pub device_name: String,
    /// If true, refuse to auto-join an existing remote vault when this device has `local_seq == 0`
    /// and local non-group documents already exist (forces explicit migration confirmation).
    pub require_empty_local_on_join: bool,
    /// Maximum history entries retained per document in `state.json` (default 200).
    pub max_history_per_doc: usize,
}

impl EngineConfig {
    pub fn new(library_root: impl Into<PathBuf>, state_dir: impl Into<PathBuf>) -> Self {
        Self {
            library_root: library_root.into(),
            state_dir: state_dir.into(),
            inline_blob_threshold: DEFAULT_INLINE_BLOB_THRESHOLD,
            verify_reused_blobs: false,
            allow_direct_delete: false,
            device_name: String::new(),
            require_empty_local_on_join: false,
            max_history_per_doc: 200,
        }
    }
}

/// Summary of one `sync_once()` execution.
#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq, Eq)]
pub struct SyncRoundReport {
    pub pulled_commits: usize,
    pub published_commits: usize,
    pub applied_remote_docs: usize,
    pub auto_merged_docs: usize,
    pub conflict_copies_created: usize,
    #[serde(default)]
    pub conflict_copies: Vec<ConflictCopyRecord>,
    pub deferred_by_editor: usize,
    pub self_healed_duplicates: usize,
    pub recovered_journal: bool,
    #[serde(default)]
    pub remaining_concurrent_tips: usize,
    #[serde(default)]
    pub post_applied_sig: String,
}

/// Summary of one `run_gc()` / `run_gc_with_options()` execution.
#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq, Eq)]
pub struct GcReport {
    pub new_min_seq: u64,
    pub deleted_commits: usize,
    #[serde(default)]
    pub deleted_checkpoints: usize,
    pub deleted_objects: usize,
    #[serde(default)]
    pub pruned_local_cache_bytes: u64,
    pub skipped_recent_or_future_objects: usize,
    pub new_gc_epoch: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
struct PendingResolution {
    doc_id: String,
    remote_commit_id: String,
    remote_hlc: HlcTimestamp,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
struct HistoricalEntry {
    commit_id: String,
    device_id: String,
    seq: u64,
    entry: CommitEntry,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct EngineState {
    version: u32,
    device_id: String,
    library_id: Option<String>,
    #[serde(default)]
    bound_base_url: Option<String>,
    local_seq: u64,
    min_seq: u64,
    checkpoint_seq: Option<u64>,
    gc_epoch: u64,
    #[serde(default)]
    peer_gc_epochs: BTreeMap<String, u64>,
    last_hlc: HlcTimestamp,
    server_offset_ms: i64,
    /// Last synced base tip per doc_id.
    base_docs: BTreeMap<String, DocTip>,
    /// Latest known remote tip per doc_id (across all peers).
    remote_tips: BTreeMap<String, DocTip>,
    /// Concurrent non-ancestor sibling tips per doc_id so lower-HLC peer commits are never dropped.
    #[serde(default)]
    concurrent_tips: BTreeMap<String, Vec<DocTip>>,
    /// Per-peer last ingested sequence number.
    peer_cursors: BTreeMap<String, u64>,
    /// Per-peer cached strong ETag for `heads/<peer>.json`.
    head_etags: BTreeMap<String, String>,
    /// Blobs known to exist in remote `objects/` (invalidated whenever `gc_epoch` advances!).
    uploaded_blobs: BTreeSet<String>,
    /// Deferred conflict resolutions while an active editor vetoes replacement.
    pending_resolutions: BTreeMap<String, PendingResolution>,
    /// Deterministic conflict copy IDs already materialized (prevents duplicate storms).
    created_conflict_copies: BTreeSet<String>,
    /// Recorded commit history per doc_id for `list_versions`, `read_version`, `rollback`.
    #[serde(default)]
    history: BTreeMap<String, Vec<HistoricalEntry>>,
}

impl EngineState {
    fn new(device_id: String) -> Self {
        Self {
            version: PROTOCOL_VERSION,
            last_hlc: HlcTimestamp::zero(device_id.clone()),
            device_id,
            library_id: None,
            bound_base_url: None,
            local_seq: 0,
            min_seq: 0,
            checkpoint_seq: None,
            gc_epoch: 0,
            peer_gc_epochs: BTreeMap::new(),
            server_offset_ms: 0,
            base_docs: BTreeMap::new(),
            remote_tips: BTreeMap::new(),
            concurrent_tips: BTreeMap::new(),
            peer_cursors: BTreeMap::new(),
            head_etags: BTreeMap::new(),
            uploaded_blobs: BTreeSet::new(),
            pending_resolutions: BTreeMap::new(),
            created_conflict_copies: BTreeSet::new(),
            history: BTreeMap::new(),
        }
    }

    fn prune_history(&mut self, max_per_doc: usize) {
        if max_per_doc == 0 {
            return;
        }
        let doc_ids: Vec<String> = self.history.keys().cloned().collect();
        for doc_id in doc_ids {
            let need_prune = self
                .history
                .get(&doc_id)
                .map(|l| l.len() > max_per_doc)
                .unwrap_or(false);
            if !need_prune {
                continue;
            }
            let mut keep: HashSet<String> = HashSet::new();
            if let Some(b) = self.base_docs.get(&doc_id) {
                keep.insert(b.commit_id.clone());
                for p in &b.parents {
                    keep.insert(p.clone());
                }
            }
            if let Some(r) = self.remote_tips.get(&doc_id) {
                keep.insert(r.commit_id.clone());
                for p in &r.parents {
                    keep.insert(p.clone());
                }
            }
            if let Some(ctips) = self.concurrent_tips.get(&doc_id) {
                for t in ctips {
                    keep.insert(t.commit_id.clone());
                    for p in &t.parents {
                        keep.insert(p.clone());
                    }
                }
            }
            if let Some(list) = self.history.get_mut(&doc_id) {
                let mut indices: Vec<usize> = (0..list.len()).collect();
                indices.sort_by(|&a, &b| list[b].entry.hlc.cmp(&list[a].entry.hlc));
                for &idx in indices.iter().take(max_per_doc) {
                    keep.insert(list[idx].commit_id.clone());
                }
                // Preserve direct parents of kept tips so LCA lookup remains intact.
                let extra_parents: Vec<String> = list
                    .iter()
                    .filter(|h| keep.contains(&h.commit_id))
                    .flat_map(|h| h.entry.parents.iter().cloned())
                    .collect();
                for p in extra_parents {
                    keep.insert(p);
                }
                list.retain(|h| keep.contains(&h.commit_id));
            }
        }
    }

    fn count_unresolved_concurrent_tips(&self) -> usize {
        let mut count = 0usize;
        for (doc_id, ctips) in &self.concurrent_tips {
            let base = self.base_docs.get(doc_id);
            for t in ctips {
                let already_covered = base
                    .map(|b| {
                        t.commit_id == b.commit_id
                            || self.is_ancestor(doc_id, &t.commit_id, &b.commit_id)
                    })
                    .unwrap_or(false);
                if !already_covered {
                    count += 1;
                }
            }
        }
        count
    }

    fn record_history(&mut self, commit_id: &str, device_id: &str, seq: u64, entry: &CommitEntry) {
        let list = self.history.entry(entry.doc_id.clone()).or_default();
        if !list.iter().any(|h| h.commit_id == commit_id) {
            list.push(HistoricalEntry {
                commit_id: commit_id.to_string(),
                device_id: device_id.to_string(),
                seq,
                entry: entry.clone(),
            });
        }
    }

    /// Returns true if `ancestor_id` is equal to or a causal ancestor of `descendant_id`
    /// in the recorded commit graph for `doc_id`.
    fn is_ancestor(&self, doc_id: &str, ancestor_id: &str, descendant_id: &str) -> bool {
        if ancestor_id == descendant_id {
            return true;
        }
        let mut parent_map: HashMap<&str, Vec<&str>> = HashMap::new();
        if let Some(list) = self.history.get(doc_id) {
            for h in list {
                parent_map.insert(
                    h.commit_id.as_str(),
                    h.entry.parents.iter().map(|s| s.as_str()).collect(),
                );
            }
        }
        if let Some(b) = self.base_docs.get(doc_id) {
            parent_map
                .entry(b.commit_id.as_str())
                .or_insert_with(|| b.parents.iter().map(|s| s.as_str()).collect());
        }
        if let Some(r) = self.remote_tips.get(doc_id) {
            parent_map
                .entry(r.commit_id.as_str())
                .or_insert_with(|| r.parents.iter().map(|s| s.as_str()).collect());
        }
        if let Some(ctips) = self.concurrent_tips.get(doc_id) {
            for t in ctips {
                parent_map
                    .entry(t.commit_id.as_str())
                    .or_insert_with(|| t.parents.iter().map(|s| s.as_str()).collect());
            }
        }

        let mut visited: BTreeSet<&str> = BTreeSet::new();
        let mut stack: Vec<&str> = vec![descendant_id];
        while let Some(cur) = stack.pop() {
            if !visited.insert(cur) {
                continue;
            }
            if let Some(parents) = parent_map.get(cur) {
                for &p in parents {
                    if p == ancestor_id {
                        return true;
                    }
                    stack.push(p);
                }
            }
        }
        false
    }

    /// Find the closest common ancestor snapshot of two concurrent commit IDs in `history`.
    fn find_lca_snapshot(&self, doc_id: &str, a_id: &str, b_id: &str) -> Option<DocSnapshot> {
        let list = self.history.get(doc_id)?;
        let mut by_id: HashMap<&str, &HistoricalEntry> = HashMap::new();
        for h in list {
            by_id.insert(h.commit_id.as_str(), h);
        }

        // Collect all ancestors of a_id with their BFS distance.
        let mut a_anc: HashMap<&str, usize> = HashMap::new();
        let mut queue = std::collections::VecDeque::new();
        queue.push_back((a_id, 0usize));
        while let Some((cur, dist)) = queue.pop_front() {
            if a_anc.contains_key(cur) {
                continue;
            }
            a_anc.insert(cur, dist);
            if let Some(h) = by_id.get(cur) {
                for p in &h.entry.parents {
                    queue.push_back((p.as_str(), dist + 1));
                }
            } else if let Some(t) = self.base_docs.get(doc_id).filter(|t| t.commit_id == cur) {
                for p in &t.parents {
                    queue.push_back((p.as_str(), dist + 1));
                }
            }
        }

        // BFS from b_id to find closest common ancestor with a snapshot.
        let mut visited: BTreeSet<&str> = BTreeSet::new();
        let mut bq = std::collections::VecDeque::new();
        bq.push_back(b_id);
        let mut best: Option<(usize, DocSnapshot)> = None;
        while let Some(cur) = bq.pop_front() {
            if !visited.insert(cur) {
                continue;
            }
            if let Some(&d) = a_anc.get(cur) {
                if let Some(h) = by_id.get(cur) {
                    if let Some(ref snap) = h.entry.snapshot {
                        if best.as_ref().map(|(bd, _)| d < *bd).unwrap_or(true) {
                            best = Some((d, snap.clone()));
                        }
                    }
                }
            }
            if let Some(h) = by_id.get(cur) {
                for p in &h.entry.parents {
                    bq.push_back(p.as_str());
                }
            } else if let Some(t) = self.remote_tips.get(doc_id).filter(|t| t.commit_id == cur) {
                for p in &t.parents {
                    bq.push_back(p.as_str());
                }
            }
        }
        best.map(|(_, s)| s)
    }
}

/// Core crash-safe, GC-safe, single-writer Jianguoyun sync engine.
pub struct SyncEngine {
    config: EngineConfig,
    client: Arc<WebDavClient>,
    adapter: Arc<dyn LibraryAdapter>,
    editor: Arc<dyn EditorBridge>,
    state: EngineState,
    hlc: HlcClock,
    scan_cache: ScanCache,
}

impl SyncEngine {
    pub fn open(
        config: EngineConfig,
        client: Arc<WebDavClient>,
        adapter: Arc<dyn LibraryAdapter>,
        editor: Arc<dyn EditorBridge>,
    ) -> Result<Self> {
        Self::open_with_clock(config, client, adapter, editor, Arc::new(SystemClock))
    }

    pub fn open_with_clock(
        config: EngineConfig,
        client: Arc<WebDavClient>,
        adapter: Arc<dyn LibraryAdapter>,
        editor: Arc<dyn EditorBridge>,
        clock: Arc<dyn ClockSource>,
    ) -> Result<Self> {
        fs::create_dir_all(&config.state_dir)?;
        let device_id = load_or_create_device_id(&config.state_dir)?;
        let state_path = config.state_dir.join("state.json");
        let state = if state_path.exists() {
            let raw = fs::read_to_string(&state_path)?;
            let parsed: EngineState = serde_json::from_str(&raw).map_err(|e| {
                SyncError::CorruptLocalState(format!("corrupt state.json (fail-closed): {e}"))
            })?;
            if parsed.device_id != device_id {
                return Err(SyncError::CorruptLocalState(format!(
                    "device_id mismatch between device_id file ({device_id}) and state.json ({})",
                    parsed.device_id
                )));
            }
            parsed
        } else {
            let s = EngineState::new(device_id.clone());
            save_json_atomic(&state_path, &s)?;
            s
        };

        let hlc = HlcClock::restore(
            device_id,
            state.last_hlc.clone(),
            state.server_offset_ms,
            clock,
        );
        let _ = crate::library::recover_stranded_swaps(
            &config.library_root,
            &config.library_root.join(".jgy-staging"),
        );
        let scan_cache = ScanCache::load(&config.state_dir.join("scan-cache.json"));

        Ok(Self {
            config,
            client,
            adapter,
            editor,
            state,
            hlc,
            scan_cache,
        })
    }

    pub fn device_id(&self) -> &str {
        &self.state.device_id
    }

    pub fn library_id(&self) -> Option<&str> {
        self.state.library_id.as_deref()
    }

    pub fn local_seq(&self) -> u64 {
        self.state.local_seq
    }

    pub fn checkpoint_seq(&self) -> Option<u64> {
        self.state.checkpoint_seq
    }

    pub fn min_seq(&self) -> u64 {
        self.state.min_seq
    }

    pub fn gc_epoch(&self) -> u64 {
        self.state.gc_epoch
    }

    pub fn scan_cache_stats(&self) -> (u64, u64) {
        (self.scan_cache.cache_hits, self.scan_cache.files_read)
    }

    pub fn reset_scan_cache_stats(&mut self) {
        self.scan_cache.reset_stats();
    }

    pub fn client(&self) -> &Arc<WebDavClient> {
        &self.client
    }

    pub fn test_connection(&self) -> Result<ConnectionCheck> {
        self.client.test_connection()
    }

    pub fn status(&self) -> Result<EngineStatus> {
        Ok(EngineStatus {
            device_id: self.state.device_id.clone(),
            library_id: self.state.library_id.clone(),
            bound_base_url: self.state.bound_base_url.clone(),
            adapter: self.adapter.adapter_name().to_string(),
            local_seq: self.state.local_seq,
            min_seq: self.state.min_seq,
            checkpoint_seq: self.state.checkpoint_seq,
            gc_epoch: self.state.gc_epoch,
            tracked_docs: self
                .state
                .base_docs
                .keys()
                .chain(self.state.remote_tips.keys())
                .collect::<BTreeSet<_>>()
                .len(),
            pending_editor_resolutions: self.state.pending_resolutions.len(),
            unresolved_concurrent_tips: self.state.count_unresolved_concurrent_tips(),
            has_pending_journal: self.journal_path().exists(),
            quota: self.client.quota_snapshot()?,
        })
    }

    /// Inspect the remote WebDAV vault root without modifying anything.
    pub fn probe_remote_vault(&mut self) -> Result<VaultProbe> {
        let Some(root_entries) = self.client.propfind("")? else {
            self.calibrate_clock_from_client();
            return Ok(VaultProbe {
                root_exists: false,
                library_exists: false,
                library_id: None,
                adapter: None,
                protocol_version: None,
                peer_count: 0,
                has_foreign_entries: false,
                foreign_entries: Vec::new(),
            });
        };
        self.calibrate_clock_from_client();

        let mut foreign = Vec::new();
        let mut saw_library = false;
        let mut saw_heads = false;
        for e in &root_entries {
            match (e.is_dir, e.name.as_str()) {
                (false, "library.json") => saw_library = true,
                (true, "heads") => saw_heads = true,
                (true, "commits" | "checkpoints" | "objects") => {}
                _ => foreign.push(e.name.clone()),
            }
        }
        let mut library_id = None;
        let mut adapter = None;
        let mut protocol_version = None;
        if saw_library {
            if let Some((bytes, _)) = self.client.get("library.json")? {
                self.calibrate_clock_from_client();
                let meta: LibraryMeta = serde_json::from_slice(&bytes).map_err(|e| {
                    SyncError::Integrity(format!("corrupt remote library.json: {e}"))
                })?;
                library_id = Some(meta.library_id);
                adapter = Some(meta.adapter);
                protocol_version = Some(meta.version);
            } else {
                saw_library = false;
            }
        }
        let mut peer_count = 0usize;
        if saw_heads {
            if let Some(heads) = self.client.propfind("heads")? {
                self.calibrate_clock_from_client();
                peer_count = heads
                    .iter()
                    .filter(|e| !e.is_dir && e.name.ends_with(".json"))
                    .count();
            }
        }
        foreign.sort();
        Ok(VaultProbe {
            root_exists: true,
            library_exists: saw_library,
            library_id,
            adapter,
            protocol_version,
            peer_count,
            has_foreign_entries: !foreign.is_empty(),
            foreign_entries: foreign,
        })
    }

    fn state_path(&self) -> PathBuf {
        self.config.state_dir.join("state.json")
    }

    fn journal_path(&self) -> PathBuf {
        self.config.state_dir.join("journal").join("pending.json")
    }

    fn staging_root(&self) -> PathBuf {
        self.config.library_root.join(".jgy-staging")
    }

    fn quarantine_dir(&self) -> PathBuf {
        self.config.state_dir.join("quarantine")
    }

    fn blob_cache_path(&self, sha256: &str) -> PathBuf {
        let shard = &sha256[..2.min(sha256.len())];
        self.config
            .state_dir
            .join("blobs")
            .join(shard)
            .join(sha256)
    }

    fn save_state(&mut self) -> Result<()> {
        self.state.prune_history(self.config.max_history_per_doc);
        self.state.last_hlc = self.hlc.last().clone();
        self.state.server_offset_ms = self.hlc.server_offset_ms();
        save_json_atomic(&self.state_path(), &self.state)?;
        self.scan_cache
            .save(&self.config.state_dir.join("scan-cache.json"))?;
        Ok(())
    }

    fn calibrate_clock_from_client(&mut self) {
        if let Some(server_ms) = self.client.last_server_date_ms() {
            self.hlc.calibrate_from_server_ms(server_ms);
        }
    }

    fn cache_local_blob(&self, sha256: &str, bytes: &[u8]) -> Result<()> {
        let p = self.blob_cache_path(sha256);
        if !p.exists() {
            if let Some(parent) = p.parent() {
                fs::create_dir_all(parent)?;
            }
            let tmp = p.with_extension("tmp");
            fs::write(&tmp, bytes)?;
            fs::rename(&tmp, &p)?;
        }
        Ok(())
    }

    fn load_blob(
        &self,
        sha256: &str,
        expected_bytes: Option<usize>,
        local_blob_index: &HashMap<String, PathBuf>,
    ) -> Result<Vec<u8>> {
        // 1. Check existing local files in the library first (0 network bytes!).
        if let Some(local_path) = local_blob_index.get(sha256) {
            if let Ok(bytes) = fs::read(local_path) {
                if sha256_hex(&bytes) == sha256 {
                    return Ok(bytes);
                }
            }
        }
        // 2. Check local blob cache (populated from inline_blobs & previous downloads).
        let cached = self.blob_cache_path(sha256);
        if cached.exists() {
            if let Ok(bytes) = fs::read(&cached) {
                if sha256_hex(&bytes) == sha256 {
                    return Ok(bytes);
                }
            }
        }
        // 3. Download from remote sharded objects/<2hex>/<sha256> and verify SHA-256!
        let remote_path = object_remote_path(sha256)?;
        let (bytes, _) = self
            .client
            .get_with_size_hint(&remote_path, expected_bytes)?
            .ok_or_else(|| SyncError::Integrity(format!("missing remote object {remote_path}")))?;
        let actual = sha256_hex(&bytes);
        if actual != sha256 {
            return Err(SyncError::Integrity(format!(
                "corrupt remote object {remote_path}: expected {sha256}, got {actual}"
            )));
        }
        let _ = self.cache_local_blob(sha256, &bytes);
        Ok(bytes)
    }

    fn materialize_snapshot_files(
        &self,
        snap: &DocSnapshot,
        local_blob_index: &HashMap<String, PathBuf>,
    ) -> Result<BTreeMap<String, Vec<u8>>> {
        let mut files = BTreeMap::new();
        for f in &snap.files {
            let bytes = self.load_blob(&f.sha256, Some(f.size as usize), local_blob_index)?;
            files.insert(f.rel_path.clone(), bytes);
        }
        Ok(files)
    }

    /// Execute one complete crash-safe sync round.
    pub fn sync_once(&mut self) -> Result<SyncRoundReport> {
        let mut report = SyncRoundReport::default();

        // 0. Restore any stranded package backup from a crash mid-directory-swap.
        let _ = crate::library::recover_stranded_swaps(
            &self.config.library_root,
            &self.staging_root(),
        )?;

        // 1. Recover any unfinished journaled commit before doing anything else.
        if self.journal_path().exists() {
            self.recover_journal()?;
            report.recovered_journal = true;
        }

        // 2. Ensure bound to remote library.json (skipped completely once bound!).
        self.ensure_bound()?;

        // 3. Poll remote heads & ingest any new peer commits/checkpoints.
        report.pulled_commits = self.poll_and_ingest_peers()?;

        // 4. Scan local library incrementally (reusing scan-cache.json).
        let mut scan = self
            .adapter
            .scan(&self.config.library_root, &mut self.scan_cache)?;

        // 5. Startup self-healing for half-completed move_local duplicates.
        if !scan.duplicate_ids.is_empty() {
            let healed = self.self_heal_duplicates(&mut scan)?;
            report.self_healed_duplicates = healed;
            if healed > 0 {
                scan = self
                    .adapter
                    .scan(&self.config.library_root, &mut self.scan_cache)?;
            }
        }

        // Capture disk signature right after scan so mid-round user edits during WebDAV PUTs
        // are always detected by SyncCoordinator.
        let pre_apply_sig = crate::coordinator::compute_local_signature(&self.config.library_root)?;
        let mut modified_local_disk = report.self_healed_duplicates > 0;

        // 6. Reconcile local vs base vs remote.
        let mut outgoing_entries: Vec<CommitEntry> = Vec::new();
        let mut outgoing_blobs: BTreeMap<String, Vec<u8>> = BTreeMap::new();
        let mut extra_group_updates: BTreeSet<String> = BTreeSet::new();

        let all_doc_ids: BTreeSet<String> = scan
            .docs
            .keys()
            .chain(self.state.base_docs.keys())
            .chain(self.state.remote_tips.keys())
            .chain(self.state.concurrent_tips.keys())
            .cloned()
            .collect();

        for doc_id in all_doc_ids {
            if scan.duplicate_ids.contains_key(&doc_id) {
                continue;
            }
            let local_opt = scan.docs.get(&doc_id).cloned();
            if let Some(ref l) = local_opt {
                if scan.invalid_paths.contains(&l.rel_path) {
                    continue;
                }
            }
            let base_opt = self.state.base_docs.get(&doc_id).cloned();
            if let Some(ref b) = base_opt {
                if scan.invalid_paths.contains(&b.rel_path) {
                    continue;
                }
            }
            // Pick the active remote tip; if primary remote_tip already matches base (or is an ancestor
            // of base), check concurrent_tips for any unresolved non-ancestor sibling commit!
            let primary_remote = self.state.remote_tips.get(&doc_id).cloned();
            let remote_opt = match (&base_opt, primary_remote) {
                (Some(b), Some(rt))
                    if rt.commit_id == b.commit_id
                        || self.state.is_ancestor(&doc_id, &rt.commit_id, &b.commit_id) =>
                {
                    if let Some(sibling) = self
                        .state
                        .concurrent_tips
                        .get(&doc_id)
                        .and_then(|v| {
                            v.iter()
                                .find(|t| {
                                    t.commit_id != b.commit_id
                                        && !self.state.is_ancestor(&doc_id, &t.commit_id, &b.commit_id)
                                })
                                .cloned()
                        })
                    {
                        Some(sibling)
                    } else {
                        Some(rt)
                    }
                }
                (_, other) => other,
            };

            let remote_advanced = match (&base_opt, &remote_opt) {
                (None, Some(rt)) => rt.device_id != self.state.device_id,
                (Some(b), Some(rt)) => {
                    rt.commit_id != b.commit_id
                        && !self.state.is_ancestor(&doc_id, &rt.commit_id, &b.commit_id)
                }
                _ => false,
            };

            match (local_opt, base_opt, remote_opt) {
                // Case A: Remote-only new document.
                (None, None, Some(rt)) => {
                    if rt.op == CommitOp::Delete {
                        self.state.base_docs.insert(doc_id.clone(), rt);
                    } else if let Some(ref rs) = rt.snapshot {
                        let files = self.materialize_snapshot_files(rs, &scan.local_blob_index)?;
                        self.adapter.validate_snapshot_files(rs, &files)?;
                        self.adapter.apply_snapshot(
                            &self.config.library_root,
                            &self.staging_root(),
                            rs,
                            &files,
                        )?;
                        self.editor.on_refresh(RefreshEvent::Created {
                            doc_id: doc_id.clone(),
                            rel_path: rs.rel_path.clone(),
                        });
                        self.state.base_docs.insert(doc_id.clone(), rt);
                        report.applied_remote_docs += 1;
                    }
                }

                // Case B: Brand-new local document.
                (Some(loc), None, None) => {
                    self.collect_doc_blobs(&loc, &mut outgoing_blobs)?;
                    let hlc = self.hlc.tick();
                    outgoing_entries.push(CommitEntry {
                        doc_id: doc_id.clone(),
                        op: CommitOp::Upsert,
                        rel_path: loc.rel_path.clone(),
                        prev_path: None,
                        snapshot: Some(loc),
                        parents: Vec::new(),
                        hlc,
                        rollback_target: None,
                        note: None,
                    });
                }

                // Case C: Local vanished while base existed.
                (None, Some(b), remote_opt) => {
                    if remote_advanced {
                        if let Some(rt) = remote_opt {
                            if rt.op == CommitOp::Delete {
                                self.state.base_docs.insert(doc_id.clone(), rt);
                            } else if let Some(ref rs) = rt.snapshot {
                                // Remote restored or edited while local was deleted -> pull back cleanly!
                                let files =
                                    self.materialize_snapshot_files(rs, &scan.local_blob_index)?;
                                self.adapter.validate_snapshot_files(rs, &files)?;
                                self.adapter.apply_snapshot(
                                    &self.config.library_root,
                                    &self.staging_root(),
                                    rs,
                                    &files,
                                )?;
                                self.editor.on_refresh(RefreshEvent::Created {
                                    doc_id: doc_id.clone(),
                                    rel_path: rs.rel_path.clone(),
                                });
                                self.state.base_docs.insert(doc_id.clone(), rt);
                                report.applied_remote_docs += 1;
                            }
                        }
                    } else if b.op != CommitOp::Delete
                        && scan.clean
                        && self.config.library_root.exists()
                        && (self.adapter.is_in_trash(&b.rel_path)
                            || self.config.allow_direct_delete)
                    {
                        // Safe Trash-empty deletion sync!
                        let hlc = self.hlc.tick();
                        outgoing_entries.push(CommitEntry {
                            doc_id: doc_id.clone(),
                            op: CommitOp::Delete,
                            rel_path: b.rel_path.clone(),
                            prev_path: Some(b.rel_path.clone()),
                            snapshot: None,
                            parents: vec![b.commit_id.clone()],
                            hlc,
                            rollback_target: None,
                            note: Some("trash-emptied".into()),
                        });
                    }
                }

                // Case D: Local exists, base exists, remote did NOT advance.
                (Some(loc), Some(b), _) if !remote_advanced => {
                    let base_snap = b.snapshot.as_ref();
                    let path_changed = loc.rel_path != b.rel_path;
                    let semantic_changed = base_snap
                        .map(|bs| loc.semantic_fp != bs.semantic_fp)
                        .unwrap_or(true);
                    let tree_changed = base_snap
                        .map(|bs| loc.tree_hash != bs.tree_hash)
                        .unwrap_or(true);

                    if path_changed && !semantic_changed {
                        self.collect_doc_blobs(&loc, &mut outgoing_blobs)?;
                        let hlc = self.hlc.tick();
                        outgoing_entries.push(CommitEntry {
                            doc_id: doc_id.clone(),
                            op: CommitOp::Move,
                            rel_path: loc.rel_path.clone(),
                            prev_path: Some(b.rel_path.clone()),
                            snapshot: Some(loc),
                            parents: vec![b.commit_id.clone()],
                            hlc,
                            rollback_target: None,
                            note: None,
                        });
                    } else if semantic_changed || (loc.kind != DocKind::Sheet && tree_changed) {
                        self.collect_doc_blobs(&loc, &mut outgoing_blobs)?;
                        let hlc = self.hlc.tick();
                        outgoing_entries.push(CommitEntry {
                            doc_id: doc_id.clone(),
                            op: CommitOp::Upsert,
                            rel_path: loc.rel_path.clone(),
                            prev_path: if path_changed {
                                Some(b.rel_path.clone())
                            } else {
                                None
                            },
                            snapshot: Some(loc),
                            parents: vec![b.commit_id.clone()],
                            hlc,
                            rollback_target: None,
                            note: None,
                        });
                    }
                }

                // Case E: Local exists AND remote advanced (fast-forward, move+edit, 3-way merge, or conflict).
                (Some(loc), base_opt, Some(rt)) if remote_advanced => {
                    // Only allow fast-forward overwrite/delete when base is a genuine causal ancestor
                    // of remote tip (or same-device monotonic sequence across GC).
                    let is_causal_ff = match &base_opt {
                        Some(b) => {
                            self.state.is_ancestor(&doc_id, &b.commit_id, &rt.commit_id)
                                || (b.device_id == rt.device_id && rt.seq > b.seq)
                        }
                        None => false,
                    };
                    let lca_snap = if !is_causal_ff {
                        base_opt
                            .as_ref()
                            .and_then(|b| self.state.find_lca_snapshot(&doc_id, &b.commit_id, &rt.commit_id))
                    } else {
                        None
                    };
                    let base_snap_owned = lca_snap.or_else(|| {
                        base_opt.as_ref().and_then(|b| b.snapshot.clone())
                    });
                    let base_snap = base_snap_owned.as_ref();
                    let local_path_changed = if !is_causal_ff {
                        base_snap
                            .map(|bs| loc.rel_path != bs.rel_path)
                            .unwrap_or(true)
                    } else {
                        base_opt
                            .as_ref()
                            .map(|b| loc.rel_path != b.rel_path)
                            .unwrap_or(true)
                    };
                    let local_semantic_changed = if !is_causal_ff {
                        base_snap
                            .map(|bs| loc.semantic_fp != bs.semantic_fp)
                            .unwrap_or(true)
                    } else {
                        base_snap
                            .map(|bs| loc.semantic_fp != bs.semantic_fp)
                            .unwrap_or(true)
                    };

                    if rt.op == CommitOp::Delete {
                        if is_causal_ff && !local_semantic_changed && !local_path_changed {
                            if !self.editor.may_replace(&doc_id, &loc.rel_path) {
                                report.deferred_by_editor += 1;
                                continue;
                            }
                            self.adapter
                                .delete_local(&self.config.library_root, &loc.rel_path)?;
                            self.editor.on_refresh(RefreshEvent::Deleted {
                                doc_id: doc_id.clone(),
                                rel_path: loc.rel_path.clone(),
                            });
                            self.state.base_docs.insert(doc_id.clone(), rt);
                            report.applied_remote_docs += 1;
                        } else {
                            // Local edited vs remote deleted -> keep local edit, publish Resolve.
                            self.collect_doc_blobs(&loc, &mut outgoing_blobs)?;
                            let hlc = self.hlc.tick();
                            let mut parents = vec![rt.commit_id.clone()];
                            if let Some(ref b) = base_opt {
                                parents.push(b.commit_id.clone());
                            }
                            outgoing_entries.push(CommitEntry {
                                doc_id: doc_id.clone(),
                                op: CommitOp::Resolve,
                                rel_path: loc.rel_path.clone(),
                                prev_path: None,
                                snapshot: Some(loc),
                                parents,
                                hlc,
                                rollback_target: None,
                                note: Some("edit-vs-delete-keep-local".into()),
                            });
                        }
                        continue;
                    }

                    let Some(rs) = rt.snapshot.clone() else {
                        continue;
                    };

                    // Subcase E1: Metadata-only concurrent touch (zero ping-pong commits!).
                    if loc.semantic_fp == rs.semantic_fp && loc.rel_path == rs.rel_path {
                        self.state.pending_resolutions.remove(&doc_id);
                        self.state.base_docs.insert(doc_id.clone(), rt);
                        continue;
                    }

                    // Subcase E2: Local semantically unchanged AND causal fast-forward!
                    if is_causal_ff && base_opt.is_some() && !local_semantic_changed && !local_path_changed {
                        if !self.editor.may_replace(&doc_id, &loc.rel_path) {
                            report.deferred_by_editor += 1;
                            continue;
                        }
                        let files = self.materialize_snapshot_files(&rs, &scan.local_blob_index)?;
                        self.adapter.validate_snapshot_files(&rs, &files)?;
                        if loc.rel_path != rs.rel_path {
                            apply_snapshot_moving_from(
                                self.adapter.as_ref(),
                                &self.config.library_root,
                                &self.staging_root(),
                                &loc.rel_path,
                                &rs,
                                &files,
                            )?;
                            self.editor.on_refresh(RefreshEvent::Moved {
                                doc_id: doc_id.clone(),
                                from: loc.rel_path.clone(),
                                to: rs.rel_path.clone(),
                            });
                        } else if loc.tree_hash != rs.tree_hash {
                            self.adapter.apply_snapshot(
                                &self.config.library_root,
                                &self.staging_root(),
                                &rs,
                                &files,
                            )?;
                            self.editor.on_refresh(RefreshEvent::Updated {
                                doc_id: doc_id.clone(),
                                rel_path: rs.rel_path.clone(),
                            });
                        }
                        self.state.pending_resolutions.remove(&doc_id);
                        self.state.base_docs.insert(doc_id.clone(), rt);
                        report.applied_remote_docs += 1;
                        continue;
                    }

                    // Subcase E3: Semantic Move + Edit auto-merge (immune to Metadata.plist churn!).
                    if let (Some(ref b), Some(bs)) = (&base_opt, base_snap) {
                        let remote_path_changed = rs.rel_path != b.rel_path;
                        let remote_semantic_changed = rs.semantic_fp != bs.semantic_fp;

                        // Both only touched Metadata.plist -> zero ping-pong!
                        if !local_semantic_changed
                            && !remote_semantic_changed
                            && !local_path_changed
                            && !remote_path_changed
                        {
                            self.state.base_docs.insert(doc_id.clone(), rt);
                            continue;
                        }

                        // Local moved + Remote edited content.
                        if local_path_changed
                            && !local_semantic_changed
                            && !remote_path_changed
                            && remote_semantic_changed
                        {
                            if !self.editor.may_replace(&doc_id, &loc.rel_path) {
                                report.deferred_by_editor += 1;
                                continue;
                            }
                            let files =
                                self.materialize_snapshot_files(&rs, &scan.local_blob_index)?;
                            self.adapter.validate_snapshot_files(&rs, &files)?;
                            let mut merged_snap = rs.clone();
                            merged_snap.rel_path = loc.rel_path.clone();
                            self.adapter.apply_snapshot(
                                &self.config.library_root,
                                &self.staging_root(),
                                &merged_snap,
                                &files,
                            )?;
                            self.editor.on_refresh(RefreshEvent::Updated {
                                doc_id: doc_id.clone(),
                                rel_path: merged_snap.rel_path.clone(),
                            });
                            for (p, bytes) in &files {
                                let sha = sha256_hex(bytes);
                                let _ = p;
                                outgoing_blobs.insert(sha, bytes.clone());
                            }
                            let hlc = self.hlc.tick();
                            outgoing_entries.push(CommitEntry {
                                doc_id: doc_id.clone(),
                                op: CommitOp::Resolve,
                                rel_path: merged_snap.rel_path.clone(),
                                prev_path: Some(b.rel_path.clone()),
                                snapshot: Some(merged_snap),
                                parents: vec![b.commit_id.clone(), rt.commit_id.clone()],
                                hlc,
                                rollback_target: None,
                                note: Some("auto-merge-move-and-edit".into()),
                            });
                            report.auto_merged_docs += 1;
                            continue;
                        }

                        // Remote moved + Local edited content.
                        if !local_path_changed
                            && local_semantic_changed
                            && remote_path_changed
                            && !remote_semantic_changed
                        {
                            if !self.editor.may_replace(&doc_id, &loc.rel_path) {
                                report.deferred_by_editor += 1;
                                continue;
                            }
                            self.adapter.move_local(
                                &self.config.library_root,
                                &loc.rel_path,
                                &rs.rel_path,
                            )?;
                            let mut merged_snap = loc.clone();
                            merged_snap.rel_path = rs.rel_path.clone();
                            self.editor.on_refresh(RefreshEvent::Moved {
                                doc_id: doc_id.clone(),
                                from: loc.rel_path.clone(),
                                to: rs.rel_path.clone(),
                            });
                            self.collect_doc_blobs(&merged_snap, &mut outgoing_blobs)?;
                            let hlc = self.hlc.tick();
                            outgoing_entries.push(CommitEntry {
                                doc_id: doc_id.clone(),
                                op: CommitOp::Resolve,
                                rel_path: merged_snap.rel_path.clone(),
                                prev_path: Some(loc.rel_path.clone()),
                                snapshot: Some(merged_snap),
                                parents: vec![b.commit_id.clone(), rt.commit_id.clone()],
                                hlc,
                                rollback_target: None,
                                note: Some("auto-merge-move-and-edit".into()),
                            });
                            report.auto_merged_docs += 1;
                            continue;
                        }
                    }

                    // Subcase E4: Concurrent edits -> try 3-way merge first!
                    let local_files = self
                        .adapter
                        .read_doc_files(&self.config.library_root, &loc)?;
                    let remote_files =
                        self.materialize_snapshot_files(&rs, &scan.local_blob_index)?;
                    // Compare remote HLC against calibrated local file mtime (clamped to calibrated_now_ms)
                    // so tie-breaking reflects actual edit time rather than sync wall clock.
                    let local_edit_ms = self.calibrated_doc_mtime_ms(&loc);
                    let local_cmp_hlc =
                        HlcTimestamp::new(local_edit_ms, 0, self.state.device_id.clone());
                    let remote_wins = rt.hlc > local_cmp_hlc;

                    let base_files_opt = base_snap.and_then(|bs| {
                        self.materialize_snapshot_files(bs, &scan.local_blob_index)
                            .ok()
                    });

                    if let Some(base_files) = base_files_opt {
                        if let DocMergeOutcome::Merged(merged_files) = self.adapter.merge_doc_files(
                            loc.kind,
                            &base_files,
                            &local_files,
                            &remote_files,
                            remote_wins,
                        ) {
                            if !self.editor.may_replace(&doc_id, &loc.rel_path) {
                                report.deferred_by_editor += 1;
                                continue;
                            }
                            let base_path = base_snap.map(|bs| bs.rel_path.as_str());
                            let target_path = if Some(loc.rel_path.as_str()) == base_path {
                                rs.rel_path.clone()
                            } else if Some(rs.rel_path.as_str()) == base_path {
                                loc.rel_path.clone()
                            } else if remote_wins {
                                rs.rel_path.clone()
                            } else {
                                loc.rel_path.clone()
                            };
                            let merged_snap = build_snapshot_from_files(
                                &doc_id,
                                &target_path,
                                loc.kind,
                                &merged_files,
                            );
                            self.adapter.validate_snapshot_files(&merged_snap, &merged_files)?;
                            apply_snapshot_moving_from(
                                self.adapter.as_ref(),
                                &self.config.library_root,
                                &self.staging_root(),
                                &loc.rel_path,
                                &merged_snap,
                                &merged_files,
                            )?;
                            self.editor.on_refresh(RefreshEvent::Updated {
                                doc_id: doc_id.clone(),
                                rel_path: target_path.clone(),
                            });
                            for bytes in merged_files.values() {
                                outgoing_blobs.insert(sha256_hex(bytes), bytes.clone());
                            }
                            let mut parents = vec![rt.commit_id.clone()];
                            if let Some(ref b) = base_opt {
                                parents.push(b.commit_id.clone());
                            }
                            let hlc = self.hlc.tick();
                            outgoing_entries.push(CommitEntry {
                                doc_id: doc_id.clone(),
                                op: CommitOp::Resolve,
                                rel_path: target_path,
                                prev_path: None,
                                snapshot: Some(merged_snap),
                                parents,
                                hlc,
                                rollback_target: None,
                                note: Some("3-way-auto-merge".into()),
                            });
                            self.state.pending_resolutions.remove(&doc_id);
                            report.auto_merged_docs += 1;
                            continue;
                        }
                    }

                    // Overlapping conflict: check active-editor veto FIRST so we NEVER cause a conflict-copy storm!
                    if !self.editor.may_replace(&doc_id, &loc.rel_path) {
                        self.state.pending_resolutions.insert(
                            doc_id.clone(),
                            PendingResolution {
                                doc_id: doc_id.clone(),
                                remote_commit_id: rt.commit_id.clone(),
                                remote_hlc: rt.hlc.clone(),
                            },
                        );
                        report.deferred_by_editor += 1;
                        continue;
                    }

                    // Deterministic 1 conflict copy + HLC winner resolution.
                    let (winner_snap, winner_files, loser_snap, loser_files, loser_commit_key, loser_label) =
                        if remote_wins {
                            let fp16 = &loc.semantic_fp[..16.min(loc.semantic_fp.len())];
                            let local_key = format!(
                                "{}:{}:{fp16}",
                                self.state.device_id,
                                base_opt.as_ref().map(|b| b.commit_id.as_str()).unwrap_or("init")
                            );
                            let label = if self.config.device_name.trim().is_empty() {
                                self.state.device_id.clone()
                            } else {
                                self.config.device_name.trim().to_string()
                            };
                            (rs.clone(), remote_files, loc.clone(), local_files, local_key, label)
                        } else {
                            (
                                loc.clone(),
                                local_files,
                                rs.clone(),
                                remote_files,
                                rt.commit_id.clone(),
                                rt.device_id.clone(),
                            )
                        };

                    // Write winner locally if remote won (APFS case-only move safe!).
                    if remote_wins {
                        self.adapter.validate_snapshot_files(&winner_snap, &winner_files)?;
                        apply_snapshot_moving_from(
                            self.adapter.as_ref(),
                            &self.config.library_root,
                            &self.staging_root(),
                            &loc.rel_path,
                            &winner_snap,
                            &winner_files,
                        )?;
                        self.editor.on_refresh(RefreshEvent::Updated {
                            doc_id: doc_id.clone(),
                            rel_path: winner_snap.rel_path.clone(),
                        });
                    }

                    // Materialize conflict copy at most once (deterministic ID) — NEVER for group metadata!
                    if self.adapter.allows_conflict_copy(loc.kind) {
                        let copy_id = deterministic_conflict_copy_id(&doc_id, &loser_commit_key);
                        let copy_path = self
                            .adapter
                            .conflict_copy_path(&winner_snap.rel_path, &copy_id);

                        if !self.state.created_conflict_copies.contains(&copy_id)
                            && !scan.docs.contains_key(&copy_id)
                        {
                            let tagged_loser_files = self.adapter.prepare_conflict_copy_files(
                                loc.kind,
                                &loser_files,
                                &loser_label,
                            );
                            let copy_snap = build_snapshot_from_files(
                                &copy_id,
                                &copy_path,
                                loc.kind,
                                &tagged_loser_files,
                            );
                            let _ = loser_snap;
                            self.adapter.apply_snapshot(
                                &self.config.library_root,
                                &self.staging_root(),
                                &copy_snap,
                                &tagged_loser_files,
                            )?;

                            let parent_group = copy_path
                                .rsplit_once('/')
                                .map(|(p, _)| p.to_string())
                                .unwrap_or_default();
                            let _ = self.adapter.insert_into_group_order(
                                &self.config.library_root,
                                &parent_group,
                                &copy_path,
                            );
                            extra_group_updates.insert(parent_group.clone());

                            self.editor.on_refresh(RefreshEvent::ConflictCopyCreated {
                                original_doc_id: doc_id.clone(),
                                original_path: winner_snap.rel_path.clone(),
                                copy_doc_id: copy_id.clone(),
                                copy_path: copy_path.clone(),
                                parent_group,
                            });

                            for bytes in tagged_loser_files.values() {
                                outgoing_blobs.insert(sha256_hex(bytes), bytes.clone());
                            }
                            let copy_hlc = self.hlc.tick();
                            outgoing_entries.push(CommitEntry {
                                doc_id: copy_id.clone(),
                                op: CommitOp::Upsert,
                                rel_path: copy_path.clone(),
                                prev_path: None,
                                snapshot: Some(copy_snap),
                                parents: Vec::new(),
                                hlc: copy_hlc,
                                rollback_target: None,
                                note: Some(format!("conflict-copy-of:{doc_id}")),
                            });
                            self.state.created_conflict_copies.insert(copy_id.clone());
                            report.conflict_copies_created += 1;
                            report.conflict_copies.push(ConflictCopyRecord {
                                original_doc_id: doc_id.clone(),
                                original_path: winner_snap.rel_path.clone(),
                                copy_doc_id: copy_id,
                                copy_path,
                                source_label: loser_label,
                            });
                        }
                    }

                    for bytes in winner_files.values() {
                        outgoing_blobs.insert(sha256_hex(bytes), bytes.clone());
                    }
                    let mut parents = vec![rt.commit_id.clone()];
                    if let Some(ref b) = base_opt {
                        parents.push(b.commit_id.clone());
                    }
                    let res_hlc = self.hlc.tick();
                    outgoing_entries.push(CommitEntry {
                        doc_id: doc_id.clone(),
                        op: CommitOp::Resolve,
                        rel_path: winner_snap.rel_path.clone(),
                        prev_path: None,
                        snapshot: Some(winner_snap),
                        parents,
                        hlc: res_hlc,
                        rollback_target: None,
                        note: Some("hlc-conflict-resolution".into()),
                    });
                    self.state.pending_resolutions.remove(&doc_id);
                }

                _ => {}
            }
        }

        // If any Info.ulgroup was updated by conflict-copy insertion, include it in this commit.
        if !extra_group_updates.is_empty() {
            let rescan = self
                .adapter
                .scan(&self.config.library_root, &mut self.scan_cache)?;
            for (gid, gsnap) in rescan.docs {
                if gsnap.kind == DocKind::Group {
                    let changed = self
                        .state
                        .base_docs
                        .get(&gid)
                        .and_then(|b| b.snapshot.as_ref())
                        .map(|bs| bs.tree_hash != gsnap.tree_hash)
                        .unwrap_or(true);
                    if changed && !outgoing_entries.iter().any(|e| e.doc_id == gid) {
                        self.collect_doc_blobs(&gsnap, &mut outgoing_blobs)?;
                        let parents = self
                            .state
                            .base_docs
                            .get(&gid)
                            .map(|b| vec![b.commit_id.clone()])
                            .unwrap_or_default();
                        let hlc = self.hlc.tick();
                        outgoing_entries.push(CommitEntry {
                            doc_id: gid,
                            op: CommitOp::Upsert,
                            rel_path: gsnap.rel_path.clone(),
                            prev_path: None,
                            snapshot: Some(gsnap),
                            parents,
                            hlc,
                            rollback_target: None,
                            note: Some("group-order-updated".into()),
                        });
                    }
                }
            }
        }

        if report.applied_remote_docs > 0
            || report.auto_merged_docs > 0
            || report.conflict_copies_created > 0
            || !extra_group_updates.is_empty()
        {
            modified_local_disk = true;
        }
        report.post_applied_sig = if modified_local_disk {
            crate::coordinator::compute_local_signature(&self.config.library_root)?
        } else {
            pre_apply_sig
        };

        // 7. Publish bundled commit (journaled!) if there are outgoing entries.
        if !outgoing_entries.is_empty() {
            self.publish_commit(outgoing_entries, outgoing_blobs)?;
            report.published_commits = 1;
        }

        report.remaining_concurrent_tips = self.state.count_unresolved_concurrent_tips();
        self.save_state()?;
        self.client.flush_budget()?;
        Ok(report)
    }

    fn collect_doc_blobs(
        &self,
        snap: &DocSnapshot,
        out: &mut BTreeMap<String, Vec<u8>>,
    ) -> Result<()> {
        let files = self.adapter.read_doc_files(&self.config.library_root, snap)?;
        for bytes in files.into_values() {
            let sha = sha256_hex(&bytes);
            out.entry(sha).or_insert(bytes);
        }
        Ok(())
    }

    /// Compute calibrated max file mtime (ms) for a local document snapshot.
    fn calibrated_doc_mtime_ms(&self, snap: &DocSnapshot) -> u64 {
        let now_ms = self.hlc.calibrated_now_ms();
        let raw_max_ms = self.doc_raw_mtime_ms(&snap.rel_path);
        match raw_max_ms {
            Some(ms) => {
                let adjusted = (ms as i128 + self.hlc.server_offset_ms() as i128).max(0) as u64;
                adjusted.min(now_ms)
            }
            None => now_ms,
        }
    }

    fn doc_raw_mtime_ms(&self, rel_path: &str) -> Option<u64> {
        let abs = crate::library::safe_join(&self.config.library_root, rel_path).ok()?;
        let mut max_file_ms: Option<u64> = None;
        let mut max_any_ms: Option<u64> = None;
        let mut stack = vec![abs];
        while let Some(p) = stack.pop() {
            if let Ok(meta) = fs::metadata(&p) {
                if let Ok(modified) = meta.modified() {
                    if let Ok(d) = modified.duration_since(std::time::UNIX_EPOCH) {
                        let ms = d.as_millis() as u64;
                        max_any_ms = Some(max_any_ms.map(|m| m.max(ms)).unwrap_or(ms));
                        if meta.is_file() {
                            max_file_ms = Some(max_file_ms.map(|m| m.max(ms)).unwrap_or(ms));
                        }
                    }
                }
                if meta.is_dir() {
                    if let Ok(rd) = fs::read_dir(&p) {
                        for e in rd.flatten() {
                            stack.push(e.path());
                        }
                    }
                }
            }
        }
        max_file_ms.or(max_any_ms)
    }

    /// Startup self-healing for half-completed `move_local` (same doc_id at 2+ paths).
    /// Inspects all duplicate copies (completeness, semantic_fp vs stale base, mtime)
    /// and quarantines only the stale/incomplete copies instead of blindly quarantining `base.rel_path`.
    fn self_heal_duplicates(&mut self, scan: &mut ScanResult) -> Result<usize> {
        let mut healed = 0;
        let dups: Vec<(String, Vec<String>)> = scan
            .duplicate_ids
            .iter()
            .map(|(k, v)| (k.clone(), v.clone()))
            .collect();
        for (doc_id, paths) in dups {
            if paths.len() < 2 {
                continue;
            }
            let base = self.state.base_docs.get(&doc_id);
            let base_rel = base.map(|b| b.rel_path.as_str());
            let base_content_sha = base
                .and_then(|b| b.snapshot.as_ref())
                .and_then(|s| {
                    s.files
                        .iter()
                        .find(|f| f.rel_path == "Content.xml" || f.rel_path.is_empty())
                        .map(|f| f.sha256.as_str())
                });

            // Score each candidate copy: higher score = better keeper.
            // (is_complete, differs_from_stale_base_content, mtime_ms, is_not_old_base_path)
            let mut scored: Vec<((bool, bool, u64, bool), String)> = Vec::new();
            for p in &paths {
                let abs = crate::library::safe_join(&self.config.library_root, p).ok();
                let is_complete = abs.as_ref().map(|a| {
                    if a.is_dir() {
                        a.join("Content.xml").is_file()
                    } else {
                        a.is_file()
                    }
                }).unwrap_or(false);
                let fp_differs = if let (Some(a), Some(bsha)) = (&abs, base_content_sha) {
                    let content_path = if a.is_dir() { a.join("Content.xml") } else { a.clone() };
                    fs::read(&content_path)
                        .ok()
                        .map(|bytes| sha256_hex(&bytes) != bsha)
                        .unwrap_or(false)
                } else {
                    false
                };
                let mtime_ms = self.doc_raw_mtime_ms(p).unwrap_or(0);
                let is_not_old_base = base_rel != Some(p.as_str());
                scored.push(((is_complete, fp_differs, mtime_ms, is_not_old_base), p.clone()));
            }
            scored.sort_by_key(|a| std::cmp::Reverse(a.0));
            let keeper = scored[0].1.clone();
            for (_, p) in scored.into_iter().skip(1) {
                if p == keeper {
                    continue;
                }
                let qpath = self.adapter.quarantine_local(
                    &self.config.library_root,
                    &self.quarantine_dir(),
                    &p,
                    "duplicate-move-heal",
                )?;
                self.editor.on_refresh(RefreshEvent::Quarantined {
                    doc_id: doc_id.clone(),
                    original_path: p,
                    quarantine_path: qpath,
                });
                healed += 1;
            }
        }
        Ok(healed)
    }

    /// Bind to remote `library.json` with concurrent bind race convergence.
    /// Skipped completely once `state.library_id` is bound (0 redundant GETs!).
    fn ensure_bound(&mut self) -> Result<()> {
        let current_url = self.client.base_url_normalized();
        if let Some(expected_lib) = self.state.library_id.clone() {
            if let Some(prev_url) = self.state.bound_base_url.clone() {
                if prev_url != current_url {
                    let lib_resp = self.client.get("library.json")?;
                    self.calibrate_clock_from_client();
                    let Some((bytes, _)) = lib_resp else {
                        return Err(SyncError::LibraryMismatch {
                            expected: expected_lib,
                            found: format!("missing library.json at {current_url}"),
                        });
                    };
                    let meta: LibraryMeta = serde_json::from_slice(&bytes).map_err(|e| {
                        SyncError::Integrity(format!("corrupt remote library.json: {e}"))
                    })?;
                    if meta.library_id != expected_lib {
                        return Err(SyncError::LibraryMismatch {
                            expected: expected_lib,
                            found: meta.library_id,
                        });
                    }
                    if meta.adapter != self.adapter.adapter_name() {
                        return Err(SyncError::LibraryMismatch {
                            expected: self.adapter.adapter_name().to_string(),
                            found: meta.adapter,
                        });
                    }
                    self.state.bound_base_url = Some(current_url);
                    self.save_state()?;
                }
            } else {
                // Migrate legacy state without bound_base_url (persisted on next save_state).
                self.state.bound_base_url = Some(current_url);
            }
            return Ok(());
        }
        let lib_resp = self.client.get("library.json")?;
        self.calibrate_clock_from_client();
        if let Some((bytes, _)) = lib_resp {
            let meta: LibraryMeta = serde_json::from_slice(&bytes).map_err(|e| {
                SyncError::Integrity(format!("corrupt remote library.json: {e}"))
            })?;
            if meta.version > PROTOCOL_VERSION {
                return Err(SyncError::Integrity(format!(
                    "remote library protocol version {} is newer than supported {}",
                    meta.version, PROTOCOL_VERSION
                )));
            }
            if meta.adapter != self.adapter.adapter_name() {
                return Err(SyncError::LibraryMismatch {
                    expected: self.adapter.adapter_name().to_string(),
                    found: meta.adapter,
                });
            }
            if self.config.require_empty_local_on_join && self.state.local_seq == 0 {
                let scan = self
                    .adapter
                    .scan(&self.config.library_root, &mut self.scan_cache)?;
                if scan.docs.values().any(|d| d.kind != DocKind::Group) {
                    return Err(SyncError::Paused(
                        "local library is not empty; confirm migration before joining existing remote vault"
                            .into(),
                    ));
                }
            }
            self.state.library_id = Some(meta.library_id);
            self.state.bound_base_url = Some(current_url);
            if meta.gc_epoch > 0 {
                let prev = self.state.peer_gc_epochs.get("__library__").copied().unwrap_or(0);
                if meta.gc_epoch > prev {
                    self.state.uploaded_blobs.clear();
                    self.state.peer_gc_epochs.insert("__library__".into(), meta.gc_epoch);
                }
            }
            self.save_state()?;
            return Ok(());
        }

        // Refuse to overwrite library.json if ANY head already exists!
        if let Some(heads) = self.client.propfind("heads")? {
            let has_heads = heads
                .iter()
                .any(|e| !e.is_dir && e.name.ends_with(".json"));
            if has_heads {
                return Err(SyncError::Integrity(
                    "library.json missing on server while heads/ already exist; refusing to overwrite"
                        .into(),
                ));
            }
        }

        // Refuse to pollute a non-empty foreign remote folder (e.g. legacy V5 vault or user files).
        if let Some(root_entries) = self.client.propfind("")? {
            for e in root_entries {
                let allowed_empty_v6_dir = e.is_dir
                    && matches!(e.name.as_str(), "heads" | "commits" | "checkpoints" | "objects");
                if !allowed_empty_v6_dir {
                    return Err(SyncError::LibraryMismatch {
                        expected: "empty-or-v6-vault".into(),
                        found: format!("foreign remote entry: {}", e.name),
                    });
                }
            }
        }

        let candidate = LibraryMeta {
            version: PROTOCOL_VERSION,
            library_id: format!("lib-{}", Uuid::new_v4().simple()),
            adapter: self.adapter.adapter_name().to_string(),
            created_at: self.hlc.tick(),
            gc_epoch: 0,
        };
        let bytes = serde_json::to_vec_pretty(&candidate)?;
        self.client.put("library.json", &bytes, "application/json")?;
        self.calibrate_clock_from_client();

        // Re-read immediately to converge deterministically if another device raced!
        let (final_bytes, _) = self.client.get("library.json")?.ok_or_else(|| {
            SyncError::Integrity("library.json vanished immediately after PUT".into())
        })?;
        let winner: LibraryMeta = serde_json::from_slice(&final_bytes)
            .map_err(|e| SyncError::Integrity(format!("corrupt library.json after bind: {e}")))?;
        if winner.adapter != self.adapter.adapter_name() {
            return Err(SyncError::LibraryMismatch {
                expected: self.adapter.adapter_name().to_string(),
                found: winner.adapter,
            });
        }
        self.state.library_id = Some(winner.library_id);
        self.state.bound_base_url = Some(current_url);
        if winner.gc_epoch > 0 {
            let prev = self.state.peer_gc_epochs.get("__library__").copied().unwrap_or(0);
            if winner.gc_epoch > prev {
                self.state.uploaded_blobs.clear();
                self.state.peer_gc_epochs.insert("__library__".into(), winner.gc_epoch);
            }
        }
        self.save_state()?;
        Ok(())
    }

    /// Poll `heads/` with 1 single `PROPFIND Depth: 1` and ingest peer commits/checkpoints.
    fn poll_and_ingest_peers(&mut self) -> Result<usize> {
        let Some(entries) = self.client.propfind("heads")? else {
            self.calibrate_clock_from_client();
            return Ok(0);
        };
        self.calibrate_clock_from_client();

        let mut pulled = 0;
        for entry in entries {
            if entry.is_dir || !entry.name.ends_with(".json") {
                continue;
            }
            let peer = entry.name.trim_end_matches(".json");
            if peer == self.state.device_id || validate_remote_segment(peer).is_err() {
                continue;
            }

            // Skip GET if strong ETag matches cached ETag.
            if is_strong_etag(entry.etag.as_deref())
                && self.state.head_etags.get(peer).map(|s| s.as_str()) == entry.etag.as_deref()
            {
                continue;
            }

            let hpath = head_remote_path(peer)?;
            let Some((head_bytes, get_etag)) = self.client.get(&hpath)? else {
                continue;
            };
            self.calibrate_clock_from_client();
            let head: Head = serde_json::from_slice(&head_bytes).map_err(|e| {
                SyncError::Integrity(format!("corrupt remote head {hpath}: {e}"))
            })?;
            self.hlc.observe(&head.updated_at);

            // Per-peer cross-device GC safety: invalidate stale uploaded_blobs cache whenever
            // ANY peer's gc_epoch rises, even if this device also ran GC independently!
            let prev_peer_epoch = self.state.peer_gc_epochs.get(peer).copied().unwrap_or(0);
            if head.gc_epoch > prev_peer_epoch {
                self.state.uploaded_blobs.clear();
                self.state
                    .peer_gc_epochs
                    .insert(peer.to_string(), head.gc_epoch);
            }

            let mut cursor = self.state.peer_cursors.get(peer).copied().unwrap_or(0);
            if head.seq > cursor {
                // If peer ran checkpoint + GC while we were offline, load checkpoint first!
                if cursor < head.min_seq {
                    if let Some(cp_seq) = head.checkpoint_seq {
                        let cp_path = checkpoint_remote_path(peer, cp_seq)?;
                        let (cp_bytes, _) = self.client.get(&cp_path)?.ok_or_else(|| {
                            SyncError::Integrity(format!("missing peer checkpoint {cp_path}"))
                        })?;
                        let cp: Checkpoint = serde_json::from_slice(&cp_bytes).map_err(|e| {
                            SyncError::Integrity(format!("corrupt checkpoint {cp_path}: {e}"))
                        })?;
                        self.hlc.observe(&cp.hlc);
                        for (sha, b64) in &cp.inline_blobs {
                            if let Ok(raw) = BASE64.decode(b64) {
                                if sha256_hex(&raw) == *sha {
                                    let _ = self.cache_local_blob(sha, &raw);
                                }
                            }
                        }
                        for (doc_id, tip) in cp.docs {
                            self.apply_remote_tip(doc_id, tip);
                        }
                        cursor = cp_seq;
                        self.state.peer_cursors.insert(peer.to_string(), cp_seq);
                        pulled += 1;
                    }
                }

                for seq in (cursor + 1)..=head.seq {
                    let cpath = commit_remote_path(peer, seq)?;
                    let (cbytes, _) = self.client.get(&cpath)?.ok_or_else(|| {
                        SyncError::Integrity(format!("missing peer commit {cpath}"))
                    })?;
                    let bundle: CommitBundle = serde_json::from_slice(&cbytes).map_err(|e| {
                        SyncError::Integrity(format!("corrupt peer commit {cpath}: {e}"))
                    })?;
                    self.hlc.observe(&bundle.hlc);

                    for (sha, b64) in &bundle.inline_blobs {
                        let raw = BASE64.decode(b64).map_err(|e| {
                            SyncError::Integrity(format!("bad inline blob base64 in {cpath}: {e}"))
                        })?;
                        if sha256_hex(&raw) != *sha {
                            return Err(SyncError::Integrity(format!(
                                "inline blob sha256 mismatch in {cpath}"
                            )));
                        }
                        self.cache_local_blob(sha, &raw)?;
                    }

                    for ce in &bundle.entries {
                        self.state.record_history(&bundle.commit_id, peer, seq, ce);
                        let tip = DocTip {
                            doc_id: ce.doc_id.clone(),
                            commit_id: bundle.commit_id.clone(),
                            device_id: bundle.device_id.clone(),
                            seq: bundle.seq,
                            op: ce.op,
                            rel_path: ce.rel_path.clone(),
                            hlc: ce.hlc.clone(),
                            snapshot: ce.snapshot.clone(),
                            parents: ce.parents.clone(),
                        };
                        self.apply_remote_tip(ce.doc_id.clone(), tip);
                    }
                    self.state.peer_cursors.insert(peer.to_string(), seq);
                    pulled += 1;
                }
            }

            let effective_etag = entry.etag.or(get_etag);
            if is_strong_etag(effective_etag.as_deref()) {
                self.state
                    .head_etags
                    .insert(peer.to_string(), effective_etag.unwrap());
            }
        }
        Ok(pulled)
    }

    fn apply_remote_tip(&mut self, doc_id: String, tip: DocTip) {
        match self.state.remote_tips.get(&doc_id).cloned() {
            None => {
                self.state.remote_tips.insert(doc_id, tip);
            }
            Some(existing) => {
                if existing.commit_id == tip.commit_id {
                    return;
                }
                // Ignore if incoming tip is already an ancestor of existing tip.
                if self.state.is_ancestor(&doc_id, &tip.commit_id, &existing.commit_id) {
                    return;
                }
                // Causal successor: replace primary tip and prune subsumed concurrent tips.
                if self.state.is_ancestor(&doc_id, &existing.commit_id, &tip.commit_id)
                    || (existing.device_id == tip.device_id && tip.seq > existing.seq)
                {
                    if let Some(ctips) = self.state.concurrent_tips.get(&doc_id).cloned() {
                        let remaining: Vec<DocTip> = ctips
                            .into_iter()
                            .filter(|c| !self.state.is_ancestor(&doc_id, &c.commit_id, &tip.commit_id))
                            .collect();
                        if remaining.is_empty() {
                            self.state.concurrent_tips.remove(&doc_id);
                        } else {
                            self.state.concurrent_tips.insert(doc_id.clone(), remaining);
                        }
                    }
                    self.state.remote_tips.insert(doc_id, tip);
                    return;
                }
                // Concurrent non-ancestor siblings! Keep higher-HLC as primary AND retain the
                // other sibling in concurrent_tips so neither device ever silently drops a peer commit.
                let (primary, sibling) = if tip.hlc > existing.hlc {
                    (tip, existing)
                } else {
                    (existing, tip)
                };
                self.state.remote_tips.insert(doc_id.clone(), primary);
                let ctips = self.state.concurrent_tips.entry(doc_id).or_default();
                if !ctips.iter().any(|c| c.commit_id == sibling.commit_id) {
                    ctips.push(sibling);
                }
            }
        }
    }

    /// Journaled commit publishing:
    /// upload external blobs -> write local journal -> PUT commit -> GET verify -> PUT head -> delete journal.
    fn publish_commit(
        &mut self,
        entries: Vec<CommitEntry>,
        blobs: BTreeMap<String, Vec<u8>>,
    ) -> Result<String> {
        let seq = self.state.local_seq + 1;
        let commit_id = format_commit_id(&self.state.device_id, seq);
        let hlc = self.hlc.tick();

        let mut inline_blobs = BTreeMap::new();
        for (sha, bytes) in blobs {
            let _ = self.cache_local_blob(&sha, &bytes);
            if bytes.len() <= self.config.inline_blob_threshold {
                inline_blobs.insert(sha, BASE64.encode(&bytes));
            } else {
                let mut already_remote = self.state.uploaded_blobs.contains(&sha);
                if already_remote && self.config.verify_reused_blobs {
                    let obj_path = object_remote_path(&sha)?;
                    already_remote = self.client.head(&obj_path)?.is_some();
                }
                if !already_remote {
                    let obj_path = object_remote_path(&sha)?;
                    self.client
                        .put(&obj_path, &bytes, "application/octet-stream")?;
                    self.state.uploaded_blobs.insert(sha);
                }
            }
        }

        let bundle = CommitBundle {
            version: PROTOCOL_VERSION,
            commit_id: commit_id.clone(),
            device_id: self.state.device_id.clone(),
            seq,
            hlc: hlc.clone(),
            entries: entries.clone(),
            inline_blobs,
        };
        let bundle_bytes = serde_json::to_vec(&bundle)?;

        // Write local journal atomically before remote PUT.
        let jpath = self.journal_path();
        if let Some(p) = jpath.parent() {
            fs::create_dir_all(p)?;
        }
        let jtmp = jpath.with_extension("json.tmp");
        fs::write(&jtmp, &bundle_bytes)?;
        fs::rename(&jtmp, &jpath)?;

        // PUT commit + GET verify.
        let cpath = commit_remote_path(&self.state.device_id, seq)?;
        self.client.put(&cpath, &bundle_bytes, "application/json")?;
        let (verified, _) = self.client.get(&cpath)?.ok_or_else(|| {
            SyncError::Integrity(format!("commit {cpath} missing on GET verification"))
        })?;
        if verified != bundle_bytes {
            return Err(SyncError::Integrity(format!(
                "commit {cpath} failed GET byte verification"
            )));
        }

        // Write head preserving monotonic checkpoint_seq & min_seq invariants!
        self.write_head_monotonic(seq, Some(commit_id.clone()), hlc)?;

        // Advance local state & history, then remove journal.
        self.state.local_seq = seq;
        for ce in &entries {
            self.state
                .record_history(&commit_id, &self.state.device_id.clone(), seq, ce);
            let tip = DocTip {
                doc_id: ce.doc_id.clone(),
                commit_id: commit_id.clone(),
                device_id: self.state.device_id.clone(),
                seq,
                op: ce.op,
                rel_path: ce.rel_path.clone(),
                hlc: ce.hlc.clone(),
                snapshot: ce.snapshot.clone(),
                parents: ce.parents.clone(),
            };
            self.state.base_docs.insert(ce.doc_id.clone(), tip.clone());
            self.state.remote_tips.insert(ce.doc_id.clone(), tip.clone());
            if let Some(ctips) = self.state.concurrent_tips.get(&ce.doc_id).cloned() {
                let remaining: Vec<DocTip> = ctips
                    .into_iter()
                    .filter(|c| !self.state.is_ancestor(&ce.doc_id, &c.commit_id, &tip.commit_id))
                    .collect();
                if remaining.is_empty() {
                    self.state.concurrent_tips.remove(&ce.doc_id);
                } else {
                    self.state.concurrent_tips.insert(ce.doc_id.clone(), remaining);
                }
            }
        }
        self.save_state()?;
        let _ = fs::remove_file(&jpath);
        Ok(commit_id)
    }

    /// Recover an interrupted journaled commit.
    /// If the remote commit is missing, partial, or corrupt (single-writer path!),
    /// re-PUTs the journal bytes and re-GET verifies before pausing.
    pub fn recover_journal(&mut self) -> Result<()> {
        let jpath = self.journal_path();
        if !jpath.exists() {
            return Ok(());
        }
        let journal_bytes = fs::read(&jpath)?;
        let bundle: CommitBundle = serde_json::from_slice(&journal_bytes).map_err(|e| {
            SyncError::CorruptLocalState(format!("corrupt local journal file: {e}"))
        })?;
        let cpath = commit_remote_path(&bundle.device_id, bundle.seq)?;

        // Verify/re-upload any external blobs referenced by the journaled commit before publishing.
        for ce in &bundle.entries {
            if let Some(ref snap) = ce.snapshot {
                for f in &snap.files {
                    if bundle.inline_blobs.contains_key(&f.sha256) {
                        continue;
                    }
                    let obj_path = object_remote_path(&f.sha256)?;
                    if self.client.head(&obj_path)?.is_none() {
                        let cached = self.blob_cache_path(&f.sha256);
                        let bytes = if cached.exists() {
                            fs::read(&cached)?
                        } else {
                            let local_file = if f.rel_path.is_empty() {
                                crate::library::safe_join(&self.config.library_root, &snap.rel_path)?
                            } else {
                                crate::library::safe_join(
                                    &crate::library::safe_join(&self.config.library_root, &snap.rel_path)?,
                                    &f.rel_path,
                                )?
                            };
                            fs::read(&local_file)?
                        };
                        if sha256_hex(&bytes) != f.sha256 {
                            return Err(SyncError::Integrity(format!(
                                "journal recovery blob checksum mismatch for {}",
                                f.sha256
                            )));
                        }
                        self.client
                            .put(&obj_path, &bytes, "application/octet-stream")?;
                        self.state.uploaded_blobs.insert(f.sha256.clone());
                    }
                }
            }
        }

        let remote_matches = match self.client.get(&cpath)? {
            Some((bytes, _)) => bytes == journal_bytes,
            None => false,
        };

        if !remote_matches {
            // Self-heal partial/corrupt/missing single-writer commit by re-PUT + re-GET verify!
            self.client.put(&cpath, &journal_bytes, "application/json")?;
            let verified = self
                .client
                .get(&cpath)?
                .map(|(b, _)| b == journal_bytes)
                .unwrap_or(false);
            if !verified {
                return Err(SyncError::Paused(format!(
                    "journal recovery failed verification for {cpath}"
                )));
            }
        }

        self.write_head_monotonic(
            bundle.seq,
            Some(bundle.commit_id.clone()),
            bundle.hlc.clone(),
        )?;

        self.state.local_seq = self.state.local_seq.max(bundle.seq);
        for ce in &bundle.entries {
            self.state
                .record_history(&bundle.commit_id, &bundle.device_id, bundle.seq, ce);
            let tip = DocTip {
                doc_id: ce.doc_id.clone(),
                commit_id: bundle.commit_id.clone(),
                device_id: bundle.device_id.clone(),
                seq: bundle.seq,
                op: ce.op,
                rel_path: ce.rel_path.clone(),
                hlc: ce.hlc.clone(),
                snapshot: ce.snapshot.clone(),
                parents: ce.parents.clone(),
            };
            self.state.base_docs.insert(ce.doc_id.clone(), tip.clone());
            self.state.remote_tips.insert(ce.doc_id.clone(), tip);
        }
        self.save_state()?;
        let _ = fs::remove_file(&jpath);
        Ok(())
    }

    /// Write `heads/<device>.json` while strictly enforcing monotonic `checkpoint_seq` & `min_seq`.
    /// Even after a crash right after the first `write_checkpoint`, reads existing remote head if needed
    /// so `checkpoint_seq` NEVER regresses to `None`.
    fn write_head_monotonic(
        &mut self,
        seq: u64,
        commit_id: Option<String>,
        hlc: HlcTimestamp,
    ) -> Result<()> {
        let hpath = head_remote_path(&self.state.device_id)?;
        if let Some((existing_bytes, _)) = self.client.get(&hpath)? {
            if let Ok(existing) = serde_json::from_slice::<Head>(&existing_bytes) {
                self.state.min_seq = self.state.min_seq.max(existing.min_seq);
                self.state.checkpoint_seq = match (self.state.checkpoint_seq, existing.checkpoint_seq)
                {
                    (Some(a), Some(b)) => Some(a.max(b)),
                    (Some(a), None) => Some(a),
                    (None, Some(b)) => Some(b),
                    (None, None) => None,
                };
                self.state.gc_epoch = self.state.gc_epoch.max(existing.gc_epoch);
            }
        }

        let head = Head {
            version: PROTOCOL_VERSION,
            device_id: self.state.device_id.clone(),
            seq: seq.max(self.state.local_seq),
            min_seq: self.state.min_seq,
            checkpoint_seq: self.state.checkpoint_seq,
            gc_epoch: self.state.gc_epoch,
            updated_at: hlc,
            commit_id,
        };
        let bytes = serde_json::to_vec_pretty(&head)?;
        self.client.put(&hpath, &bytes, "application/json")?;
        self.calibrate_clock_from_client();
        Ok(())
    }

    /// Write a compaction checkpoint at `state.local_seq` and advance `checkpoint_seq` monotonically.
    pub fn write_checkpoint(&mut self) -> Result<u64> {
        let seq = self.state.local_seq;
        let hlc = self.hlc.tick();

        let mut docs = BTreeMap::new();
        for (id, tip) in &self.state.remote_tips {
            docs.insert(id.clone(), tip.clone());
        }
        for (id, tip) in &self.state.base_docs {
            docs.entry(id.clone()).or_insert_with(|| tip.clone());
        }

        // Inline small blobs from local cache so offline late joiners need minimal GETs.
        let mut inline_blobs = BTreeMap::new();
        for tip in docs.values() {
            if let Some(ref snap) = tip.snapshot {
                for f in &snap.files {
                    if (f.size as usize) <= self.config.inline_blob_threshold {
                        let p = self.blob_cache_path(&f.sha256);
                        if let Ok(bytes) = fs::read(&p) {
                            if sha256_hex(&bytes) == f.sha256 {
                                inline_blobs.insert(f.sha256.clone(), BASE64.encode(&bytes));
                            }
                        }
                    }
                }
            }
        }

        let cp = Checkpoint {
            version: PROTOCOL_VERSION,
            device_id: self.state.device_id.clone(),
            seq,
            hlc: hlc.clone(),
            gc_epoch: self.state.gc_epoch,
            docs,
            inline_blobs,
        };
        let cp_path = checkpoint_remote_path(&self.state.device_id, seq)?;
        let bytes = serde_json::to_vec(&cp)?;
        self.client.put(&cp_path, &bytes, "application/json")?;

        self.state.checkpoint_seq = Some(seq.max(self.state.checkpoint_seq.unwrap_or(0)));
        self.write_head_monotonic(
            seq,
            Some(format_commit_id(&self.state.device_id, seq)),
            hlc,
        )?;
        self.save_state()?;
        Ok(seq)
    }

    /// Clock-skew-safe bounded garbage collection with default options.
    pub fn run_gc(&mut self, min_object_age_secs: u64) -> Result<GcReport> {
        self.run_gc_with_options(GcOptions {
            min_object_age_secs,
            keep_history_versions: 0,
            prune_old_checkpoints: true,
            max_local_blob_cache_bytes: None,
        })
    }

    /// Clock-skew-safe bounded garbage collection:
    /// 1. Raises `min_seq` in `heads/<device>.json` BEFORE deleting old commits.
    /// 2. Optionally prunes superseded checkpoints (`seq < checkpoint_seq`).
    /// 3. Protects `base_docs`, `remote_tips`, `concurrent_tips`, and optional recent history blobs.
    /// 4. Never deletes objects whose server `Last-Modified` is missing, ahead of calibrated clock,
    ///    or younger than `min_object_age_secs`.
    /// 5. Increments `gc_epoch` in `heads/<device>.json` when deleting objects so peers invalidate `uploaded_blobs`.
    /// 6. Optionally caps local blob cache size (never evicting live blobs).
    pub fn run_gc_with_options(&mut self, opts: GcOptions) -> Result<GcReport> {
        let mut report = GcReport {
            new_min_seq: self.state.min_seq,
            new_gc_epoch: self.state.gc_epoch,
            ..Default::default()
        };

        let current_head_commit = if self.state.local_seq == 0 {
            None
        } else {
            Some(format_commit_id(&self.state.device_id, self.state.local_seq))
        };

        // 1. Raise min_seq before deleting old commits!
        if let Some(cp_seq) = self.state.checkpoint_seq {
            if cp_seq > self.state.min_seq {
                let old_min = self.state.min_seq;
                self.state.min_seq = cp_seq;
                let hlc = self.hlc.tick();
                self.write_head_monotonic(
                    self.state.local_seq,
                    current_head_commit.clone(),
                    hlc,
                )?;
                report.new_min_seq = cp_seq;

                for s in old_min.max(1)..cp_seq {
                    let cpath = commit_remote_path(&self.state.device_id, s)?;
                    self.client.delete(&cpath)?;
                    report.deleted_commits += 1;
                }
            }

            // 1b. Prune superseded remote checkpoints strictly older than checkpoint_seq.
            if opts.prune_old_checkpoints && cp_seq > 0 {
                let cp_dir = format!("checkpoints/{}", self.state.device_id);
                if let Some(entries) = self.client.propfind(&cp_dir)? {
                    for e in entries {
                        if e.is_dir || !e.name.ends_with(".json") {
                            continue;
                        }
                        if let Ok(seq) = e.name.trim_end_matches(".json").parse::<u64>() {
                            if seq < cp_seq {
                                let p = checkpoint_remote_path(&self.state.device_id, seq)?;
                                self.client.delete(&p)?;
                                report.deleted_checkpoints += 1;
                            }
                        }
                    }
                }
            }
        }

        // 2. Collect live blob set from current tips, base docs, concurrent sibling tips,
        //    and optional recent history versions.
        let mut live_blobs: HashSet<String> = HashSet::new();
        for tip in self
            .state
            .base_docs
            .values()
            .chain(self.state.remote_tips.values())
            .chain(self.state.concurrent_tips.values().flat_map(|v| v.iter()))
        {
            if let Some(ref snap) = tip.snapshot {
                for f in &snap.files {
                    live_blobs.insert(f.sha256.clone());
                }
            }
        }
        if opts.keep_history_versions > 0 {
            for list in self.state.history.values() {
                let mut sorted: Vec<&HistoricalEntry> = list.iter().collect();
                sorted.sort_by(|a, b| b.entry.hlc.cmp(&a.entry.hlc));
                for h in sorted.into_iter().take(opts.keep_history_versions) {
                    if let Some(ref snap) = h.entry.snapshot {
                        for f in &snap.files {
                            live_blobs.insert(f.sha256.clone());
                        }
                    }
                }
            }
        }

        // 3. Scan sharded objects/<2hex>/ and prune only safely aged unreferenced blobs.
        if let Some(shards) = self.client.propfind("objects")? {
            self.calibrate_clock_from_client();
            // Use the more conservative of raw local clock and calibrated server clock
            // so a fast local clock (+10 days) NEVER deletes a peer's recent objects!
            let now_ms = match self.client.last_server_date_ms() {
                Some(server_ms) => server_ms.min(self.hlc.calibrated_now_ms()),
                None => self.hlc.calibrated_now_ms(),
            };
            let min_age_ms = opts.min_object_age_secs.saturating_mul(1000);

            for shard in shards {
                if !shard.is_dir {
                    continue;
                }
                let shard_dir = format!("objects/{}", shard.name);
                let Some(objs) = self.client.propfind(&shard_dir)? else {
                    continue;
                };
                for obj in objs {
                    if obj.is_dir || live_blobs.contains(&obj.name) {
                        continue;
                    }
                    let Some(last_mod) = obj.last_modified_ms else {
                        report.skipped_recent_or_future_objects += 1;
                        continue;
                    };
                    // Never delete objects whose Last-Modified is ahead of clock or too young!
                    if last_mod > now_ms || now_ms.saturating_sub(last_mod) < min_age_ms {
                        report.skipped_recent_or_future_objects += 1;
                        continue;
                    }
                    let obj_path = format!("{shard_dir}/{}", obj.name);
                    self.client.delete(&obj_path)?;
                    self.state.uploaded_blobs.remove(&obj.name);
                    report.deleted_objects += 1;
                }
            }
        }

        // 4. Bump gc_epoch if any object was deleted so peers invalidate state.uploaded_blobs!
        if report.deleted_objects > 0 {
            self.state.gc_epoch += 1;
            self.state
                .peer_gc_epochs
                .insert(self.state.device_id.clone(), self.state.gc_epoch);
            report.new_gc_epoch = self.state.gc_epoch;
            let hlc = self.hlc.tick();
            self.write_head_monotonic(self.state.local_seq, current_head_commit, hlc)?;
        }

        // 5. Optional bounded local blob cache pruning (never deletes live blobs).
        if let Some(max_bytes) = opts.max_local_blob_cache_bytes {
            report.pruned_local_cache_bytes = self.prune_local_blob_cache(max_bytes, &live_blobs);
        }

        self.save_state()?;
        Ok(report)
    }

    fn prune_local_blob_cache(&self, max_bytes: u64, live_blobs: &HashSet<String>) -> u64 {
        let blobs_root = self.config.state_dir.join("blobs");
        if !blobs_root.exists() {
            return 0;
        }
        let mut total_bytes: u64 = 0;
        let mut evictable: Vec<(std::time::SystemTime, u64, PathBuf)> = Vec::new();
        if let Ok(shards) = fs::read_dir(&blobs_root) {
            for shard in shards.flatten() {
                if let Ok(files) = fs::read_dir(shard.path()) {
                    for f in files.flatten() {
                        let p = f.path();
                        let Ok(meta) = fs::metadata(&p) else {
                            continue;
                        };
                        if !meta.is_file() {
                            continue;
                        }
                        let len = meta.len();
                        total_bytes = total_bytes.saturating_add(len);
                        let sha = f.file_name().to_string_lossy().into_owned();
                        if !live_blobs.contains(&sha) {
                            let mtime = meta.modified().unwrap_or(std::time::UNIX_EPOCH);
                            evictable.push((mtime, len, p));
                        }
                    }
                }
            }
        }
        if total_bytes <= max_bytes {
            return 0;
        }
        evictable.sort_by_key(|(mtime, _, _)| *mtime);
        let mut freed = 0u64;
        for (_, len, path) in evictable {
            if total_bytes <= max_bytes {
                break;
            }
            if fs::remove_file(&path).is_ok() {
                total_bytes = total_bytes.saturating_sub(len);
                freed = freed.saturating_add(len);
            }
        }
        freed
    }

    // ========================================================================
    // Version History & Forward-Propagating Rollback API
    // ========================================================================

    /// List all known historical versions of `doc_id`, ordered newest-first by HLC.
    pub fn list_versions(&self, doc_id: &str) -> Result<Vec<VersionInfo>> {
        let mut out: Vec<VersionInfo> = self
            .state
            .history
            .get(doc_id)
            .map(|list| {
                list.iter()
                    .map(|h| VersionInfo {
                        commit_id: h.commit_id.clone(),
                        doc_id: h.entry.doc_id.clone(),
                        device_id: h.device_id.clone(),
                        seq: h.seq,
                        op: h.entry.op,
                        rel_path: h.entry.rel_path.clone(),
                        hlc: h.entry.hlc.clone(),
                        semantic_fp: h.entry.snapshot.as_ref().map(|s| s.semantic_fp.clone()),
                        rollback_target: h.entry.rollback_target.clone(),
                    })
                    .collect()
            })
            .unwrap_or_default();
        out.sort_by(|a, b| b.hlc.cmp(&a.hlc));
        Ok(out)
    }

    /// Materialize the full file contents of `doc_id` at `commit_id`.
    pub fn read_version(&mut self, doc_id: &str, commit_id: &str) -> Result<VersionSnapshot> {
        let hist = self
            .state
            .history
            .get(doc_id)
            .and_then(|list| list.iter().find(|h| h.commit_id == commit_id))
            .cloned()
            .ok_or_else(|| {
                SyncError::NotFound(format!("version {commit_id} not found for doc {doc_id}"))
            })?;

        let scan = self
            .adapter
            .scan(&self.config.library_root, &mut self.scan_cache)?;
        let files = match &hist.entry.snapshot {
            Some(snap) => self.materialize_snapshot_files(snap, &scan.local_blob_index)?,
            None => BTreeMap::new(),
        };

        let info = VersionInfo {
            commit_id: hist.commit_id,
            doc_id: hist.entry.doc_id,
            device_id: hist.device_id,
            seq: hist.seq,
            op: hist.entry.op,
            rel_path: hist.entry.rel_path,
            hlc: hist.entry.hlc,
            semantic_fp: hist.entry.snapshot.as_ref().map(|s| s.semantic_fp.clone()),
            rollback_target: hist.entry.rollback_target,
        };
        Ok(VersionSnapshot {
            info,
            snapshot: hist.entry.snapshot,
            files,
        })
    }

    /// Roll back `doc_id` to historical `commit_id` by applying it locally and publishing
    /// a NEW forward `Rollback` commit with a strictly newer HLC so all peers advance cleanly!
    pub fn rollback(&mut self, doc_id: &str, commit_id: &str) -> Result<String> {
        let ver = self.read_version(doc_id, commit_id)?;
        let target_snap = ver.snapshot.ok_or_else(|| {
            SyncError::InvalidArgument(format!(
                "cannot rollback doc {doc_id} to delete commit {commit_id}"
            ))
        })?;

        let prev_local_path = self
            .adapter
            .scan(&self.config.library_root, &mut self.scan_cache)
            .ok()
            .and_then(|s| s.docs.get(doc_id).map(|d| d.rel_path.clone()))
            .or_else(|| self.state.base_docs.get(doc_id).map(|b| b.rel_path.clone()));

        let check_path = prev_local_path
            .as_deref()
            .unwrap_or(target_snap.rel_path.as_str());
        if !self.editor.may_replace(doc_id, check_path) {
            return Err(SyncError::Paused(format!(
                "editor has unsaved changes for doc {doc_id}; rollback deferred"
            )));
        }

        self.adapter
            .validate_snapshot_files(&target_snap, &ver.files)?;

        // Apply rolled-back snapshot atomically to local library (APFS case-only move safe!).
        if let Some(old_path) = prev_local_path {
            if old_path != target_snap.rel_path {
                apply_snapshot_moving_from(
                    self.adapter.as_ref(),
                    &self.config.library_root,
                    &self.staging_root(),
                    &old_path,
                    &target_snap,
                    &ver.files,
                )?;
                self.editor.on_refresh(RefreshEvent::Moved {
                    doc_id: doc_id.to_string(),
                    from: old_path,
                    to: target_snap.rel_path.clone(),
                });
            } else {
                self.adapter.apply_snapshot(
                    &self.config.library_root,
                    &self.staging_root(),
                    &target_snap,
                    &ver.files,
                )?;
            }
        } else {
            self.adapter.apply_snapshot(
                &self.config.library_root,
                &self.staging_root(),
                &target_snap,
                &ver.files,
            )?;
        }
        self.editor.on_refresh(RefreshEvent::Updated {
            doc_id: doc_id.to_string(),
            rel_path: target_snap.rel_path.clone(),
        });

        let mut blobs = BTreeMap::new();
        for bytes in ver.files.values() {
            blobs.insert(sha256_hex(bytes), bytes.clone());
        }
        let mut parents = Vec::new();
        if let Some(cur) = self.state.remote_tips.get(doc_id) {
            parents.push(cur.commit_id.clone());
        }
        let hlc = self.hlc.tick();
        let entry = CommitEntry {
            doc_id: doc_id.to_string(),
            op: CommitOp::Rollback,
            rel_path: target_snap.rel_path.clone(),
            prev_path: None,
            snapshot: Some(target_snap),
            parents,
            hlc,
            rollback_target: Some(commit_id.to_string()),
            note: Some(format!("rollback-to:{commit_id}")),
        };
        self.publish_commit(vec![entry], blobs)
    }
}

fn load_or_create_device_id(state_dir: &Path) -> Result<String> {
    let p = state_dir.join("device_id");
    if p.exists() {
        let raw = fs::read_to_string(&p).map_err(|e| {
            SyncError::CorruptLocalState(format!("cannot read device_id file (fail-closed): {e}"))
        })?;
        let trimmed = raw.trim();
        if trimmed.is_empty() || validate_remote_segment(trimmed).is_err() {
            return Err(SyncError::CorruptLocalState(format!(
                "corrupt device_id file (fail-closed): {trimmed:?}"
            )));
        }
        return Ok(trimmed.to_string());
    }
    let id = format!("dev-{}", Uuid::new_v4().simple());
    let tmp = p.with_extension("tmp");
    fs::write(&tmp, &id)?;
    fs::rename(&tmp, &p)?;
    Ok(id)
}

fn save_json_atomic<T: Serialize>(path: &Path, val: &T) -> Result<()> {
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent)?;
    }
    let tmp = path.with_extension(format!("json.{}.tmp", Uuid::new_v4()));
    let bytes = serde_json::to_vec(val)?;
    let mut f = fs::File::create(&tmp)?;
    f.write_all(&bytes)?;
    f.sync_all()?;
    drop(f);
    fs::rename(&tmp, path)?;
    Ok(())
}

fn build_snapshot_from_files(
    doc_id: &str,
    rel_path: &str,
    kind: DocKind,
    files: &BTreeMap<String, Vec<u8>>,
) -> DocSnapshot {
    let mut entries = Vec::new();
    let mut content_entries = Vec::new();
    let mut semantic_parts = Vec::new();
    for (p, bytes) in files {
        let sha = sha256_hex(bytes);
        let fe = FileEntry {
            rel_path: p.clone(),
            sha256: sha.clone(),
            size: bytes.len() as u64,
            executable: false,
        };
        entries.push(fe.clone());
        if kind == DocKind::Sheet {
            if p != "Metadata.plist" {
                content_entries.push(fe);
                let sem = if p == "Content.xml" {
                    sha256_hex(crate::library::strip_ulysses_root_sheet_attrs(bytes).as_bytes())
                } else {
                    sha
                };
                semantic_parts.push((p.clone(), sem));
            }
        } else {
            content_entries.push(fe);
            semantic_parts.push((p.clone(), sha));
        }
    }
    entries.sort_by(|a, b| a.rel_path.cmp(&b.rel_path));
    content_entries.sort_by(|a, b| a.rel_path.cmp(&b.rel_path));
    semantic_parts.sort_by(|a, b| a.0.cmp(&b.0));

    let tree_hash = compute_tree_hash(&entries);
    let content_hash = compute_tree_hash(&content_entries);
    let semantic_fp = if kind == DocKind::Sheet {
        let mut acc = String::new();
        for (p, h) in &semantic_parts {
            acc.push_str(p);
            acc.push(':');
            acc.push_str(h);
            acc.push(';');
        }
        sha256_hex(acc.as_bytes())
    } else if files.len() == 1 {
        files.values().next().map(|b| sha256_hex(b)).unwrap_or_else(|| tree_hash.clone())
    } else {
        tree_hash.clone()
    };

    DocSnapshot {
        doc_id: doc_id.to_string(),
        rel_path: normalize_rel_path(rel_path),
        kind,
        files: entries,
        tree_hash,
        content_hash,
        semantic_fp,
    }
}
