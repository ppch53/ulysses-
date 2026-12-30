use crate::error::{Result, SyncError};
use crate::merge::{
    merge_info_plist_3way, merge_text_3way, merge_ulysses_content_xml_3way, parse_xml_plist,
    serialize_xml_plist, PlistValue, TextMergeResult,
};
use crate::protocol::{compute_tree_hash, sha256_hex, DocKind, DocSnapshot, FileEntry};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::fs;
use std::path::{Component, Path, PathBuf};
use std::sync::Mutex;
use std::io::Write;
use std::time::{SystemTime, UNIX_EPOCH};
use unicode_normalization::UnicodeNormalization;
use uuid::Uuid;

#[cfg(unix)]
use std::os::unix::fs::MetadataExt;

/// Cached file fingerprint keyed by (mtime, size, inode) so unchanged files
/// are NOT re-read into RAM on every sync round.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct CachedFileMeta {
    pub mtime_secs: u64,
    pub mtime_nanos: u32,
    pub size: u64,
    pub inode: u64,
    pub sha256: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub semantic_hash: Option<String>,
}

/// Persistent incremental scan cache (`scan-cache.json`).
#[derive(Debug, Default, Serialize, Deserialize)]
pub struct ScanCache {
    pub entries: BTreeMap<String, CachedFileMeta>,
    #[serde(default)]
    pub saved_at_secs: u64,
    #[serde(skip)]
    pub cache_hits: u64,
    #[serde(skip)]
    pub files_read: u64,
}

impl ScanCache {
    pub fn load(path: &Path) -> Self {
        if !path.exists() {
            return Self::default();
        }
        match fs::read_to_string(path).and_then(|s| {
            serde_json::from_str::<ScanCache>(&s)
                .map_err(|e| std::io::Error::new(std::io::ErrorKind::InvalidData, e))
        }) {
            Ok(c) => c,
            Err(_) => Self::default(),
        }
    }

    pub fn save(&mut self, path: &Path) -> Result<()> {
        if let Some(parent) = path.parent() {
            fs::create_dir_all(parent)?;
        }
        self.saved_at_secs = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|d| d.as_secs())
            .unwrap_or(0);
        let tmp = path.with_extension(format!("json.{}.tmp", Uuid::new_v4()));
        let bytes = serde_json::to_vec(self)?;
        fs::write(&tmp, bytes)?;
        fs::rename(&tmp, path)?;
        Ok(())
    }

    pub fn reset_stats(&mut self) {
        self.cache_hits = 0;
        self.files_read = 0;
    }

    pub fn hash_file(
        &mut self,
        abs_path: &Path,
        cache_key: &str,
        compute_ulysses_semantic: bool,
    ) -> Result<(String, u64, Option<String>)> {
        let meta = fs::metadata(abs_path)?;
        let size = meta.len();
        let (mtime_secs, mtime_nanos) = meta
            .modified()
            .ok()
            .and_then(|t| t.duration_since(UNIX_EPOCH).ok())
            .map(|d| (d.as_secs(), d.subsec_nanos()))
            .unwrap_or((0, 0));
        #[cfg(unix)]
        let inode = meta.ino();
        #[cfg(not(unix))]
        let inode = 0u64;

        let now_secs = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|d| d.as_secs())
            .unwrap_or(0);
        // Racy-git protection: bypass cache for files modified within the last 2 seconds
        // or at/after the last cache save timestamp so rapid same-second same-size overwrites
        // are never missed.
        let racy = now_secs.saturating_sub(mtime_secs) < 2
            || (self.saved_at_secs > 0 && mtime_secs >= self.saved_at_secs);
        if !racy {
            if let Some(cached) = self.entries.get(cache_key) {
                if cached.mtime_secs == mtime_secs
                    && cached.mtime_nanos == mtime_nanos
                    && cached.size == size
                    && cached.inode == inode
                    && (!compute_ulysses_semantic || cached.semantic_hash.is_some())
                {
                    self.cache_hits += 1;
                    return Ok((cached.sha256.clone(), size, cached.semantic_hash.clone()));
                }
            }
        }

        let bytes = fs::read(abs_path)?;
        self.files_read += 1;
        let sha = sha256_hex(&bytes);
        let semantic_hash = if compute_ulysses_semantic {
            Some(sha256_hex(strip_ulysses_root_sheet_attrs(&bytes).as_bytes()))
        } else {
            None
        };
        self.entries.insert(
            cache_key.to_string(),
            CachedFileMeta {
                mtime_secs,
                mtime_nanos,
                size,
                inode,
                sha256: sha.clone(),
                semantic_hash: semantic_hash.clone(),
            },
        );
        Ok((sha, size, semantic_hash))
    }
}

/// Result of scanning the local library root.
#[derive(Debug, Clone)]
pub struct ScanResult {
    pub docs: BTreeMap<String, DocSnapshot>,
    /// Index of `sha256 -> local file path` for zero-download local blob reuse.
    pub local_blob_index: HashMap<String, PathBuf>,
    pub invalid_paths: Vec<String>,
    /// Document IDs observed at more than one path (e.g. half-completed `move_local`).
    pub duplicate_ids: BTreeMap<String, Vec<String>>,
    /// True only when root exists and traversal completed without partial I/O failure.
    pub clean: bool,
}

/// Outcome of adapter-level 3-way document file merge.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DocMergeOutcome {
    Merged(BTreeMap<String, Vec<u8>>),
    Conflict,
}

/// RAII staging directory guard that always cleans up on drop (even on veto/abort/error).
pub struct StagingGuard {
    pub dir: PathBuf,
}

impl StagingGuard {
    pub fn new(staging_root: &Path) -> Result<Self> {
        fs::create_dir_all(staging_root)?;
        let dir = staging_root.join(format!("stage-{}", Uuid::new_v4()));
        fs::create_dir_all(&dir)?;
        Ok(Self { dir })
    }
}

impl Drop for StagingGuard {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.dir);
    }
}

/// Normalize a relative path to Unicode NFC with forward slashes.
pub fn normalize_rel_path(p: &str) -> String {
    let replaced = p.replace('\\', "/");
    let trimmed = replaced.trim_start_matches('/').trim_end_matches('/');
    trimmed.nfc().collect()
}

/// Returns true for OS/editor junk dotfiles that must be ignored.
pub fn is_ignored_name(name: &str) -> bool {
    name == ".DS_Store"
        || name.starts_with("._")
        || name == ".Spotlight-V100"
        || name == ".Trashes"
        || name == ".fseventsd"
        || name == ".git"
        || name.starts_with(".jgy-")
        || name.starts_with(".sync-")
}

/// Strict canonical path join under `root` that rejects `..`, absolute paths,
/// NUL bytes, and any symlink along the path or its ancestors under `root`.
pub fn safe_join(root: &Path, rel_path: &str) -> Result<PathBuf> {
    if rel_path.is_empty() || rel_path.contains('\0') {
        return Err(SyncError::Integrity(format!(
            "illegal empty or NUL path: {rel_path:?}"
        )));
    }
    let rel = Path::new(rel_path);
    let mut cur = root.to_path_buf();
    for comp in rel.components() {
        match comp {
            Component::Normal(seg) => {
                let s = seg.to_string_lossy();
                if s.is_empty() || s == "." || s == ".." {
                    return Err(SyncError::Integrity(format!(
                        "illegal path component in {rel_path:?}"
                    )));
                }
                cur.push(seg);
                if let Ok(meta) = fs::symlink_metadata(&cur) {
                    if meta.file_type().is_symlink() {
                        return Err(SyncError::Integrity(format!(
                            "symlink rejected at {}",
                            cur.display()
                        )));
                    }
                }
            }
            _ => {
                return Err(SyncError::Integrity(format!(
                    "non-normal path component in {rel_path:?}"
                )));
            }
        }
    }
    Ok(cur)
}

/// Strip attributes on the root `<sheet ...>` tag in Ulysses `Content.xml`
/// so metadata churn (version, lastModified, etc.) does not change semantic_fp.
pub fn strip_ulysses_root_sheet_attrs(bytes: &[u8]) -> String {
    let text = String::from_utf8_lossy(bytes);
    if let Some(start) = text.find("<sheet") {
        if let Some(rel_end) = text[start..].find('>') {
            let end = start + rel_end + 1;
            let mut out = String::with_capacity(text.len());
            out.push_str(&text[..start]);
            out.push_str("<sheet>");
            out.push_str(&text[end..]);
            return out;
        }
    }
    text.into_owned()
}

/// Adapter trait abstracting Ulysses bundle libraries and generic Markdown/folder libraries.
pub trait LibraryAdapter: Send + Sync {
    fn adapter_name(&self) -> &'static str;

    fn scan(&self, root: &Path, cache: &mut ScanCache) -> Result<ScanResult>;

    fn read_doc_files(&self, root: &Path, snapshot: &DocSnapshot) -> Result<BTreeMap<String, Vec<u8>>>;

    fn apply_snapshot(
        &self,
        root: &Path,
        staging_root: &Path,
        snapshot: &DocSnapshot,
        files: &BTreeMap<String, Vec<u8>>,
    ) -> Result<()>;

    fn move_local(&self, root: &Path, from_rel: &str, to_rel: &str) -> Result<()>;

    fn delete_local(&self, root: &Path, rel_path: &str) -> Result<()>;

    fn quarantine_local(
        &self,
        root: &Path,
        quarantine_dir: &Path,
        rel_path: &str,
        reason: &str,
    ) -> Result<PathBuf>;

    fn is_in_trash(&self, rel_path: &str) -> bool;

    fn conflict_copy_path(&self, original_rel_path: &str, conflict_doc_id: &str) -> String;

    fn insert_into_group_order(
        &self,
        _root: &Path,
        _parent_rel: &str,
        _child_rel: &str,
    ) -> Result<()> {
        Ok(())
    }

    fn merge_doc_files(
        &self,
        kind: DocKind,
        base: &BTreeMap<String, Vec<u8>>,
        local: &BTreeMap<String, Vec<u8>>,
        remote: &BTreeMap<String, Vec<u8>>,
        remote_wins: bool,
    ) -> DocMergeOutcome;

    fn register_doc_path(&self, _doc_id: &str, _rel_path: &str) -> Result<()> {
        Ok(())
    }
}

/// Shared helper: move a file or directory into `quarantine_dir`.
fn quarantine_entry(
    root: &Path,
    quarantine_dir: &Path,
    rel_path: &str,
    reason: &str,
) -> Result<PathBuf> {
    let src = safe_join(root, rel_path)?;
    if !src.exists() {
        return Err(SyncError::NotFound(format!(
            "cannot quarantine missing path {rel_path}"
        )));
    }
    fs::create_dir_all(quarantine_dir)?;
    let safe_reason: String = reason
        .chars()
        .map(|c| if c.is_ascii_alphanumeric() { c } else { '_' })
        .collect();
    let name = src
        .file_name()
        .map(|s| s.to_string_lossy().into_owned())
        .unwrap_or_else(|| "item".into());
    let dest = quarantine_dir.join(format!("{}-{}-{}", safe_reason, Uuid::new_v4(), name));
    if fs::rename(&src, &dest).is_err() {
        copy_recursive(&src, &dest)?;
        if src.is_dir() {
            fs::remove_dir_all(&src)?;
        } else {
            fs::remove_file(&src)?;
        }
    }
    Ok(dest)
}

fn copy_recursive(src: &Path, dst: &Path) -> Result<()> {
    if src.is_dir() {
        fs::create_dir_all(dst)?;
        for entry in fs::read_dir(src)? {
            let entry = entry?;
            copy_recursive(&entry.path(), &dst.join(entry.file_name()))?;
        }
    } else {
        if let Some(p) = dst.parent() {
            fs::create_dir_all(p)?;
        }
        fs::copy(src, dst)?;
    }
    Ok(())
}

// ============================================================================
// 1. UlyssesBundleAdapter (.ulysses sheets + Info.ulgroup + Trash-ultrash)
// ============================================================================

#[derive(Debug, Serialize, Deserialize)]
struct SwapRecoveryManifest {
    target_rel: String,
    backup_abs: String,
}

/// Restore any stranded backup directories left behind if the process crashed mid-swap
/// between moving `target -> backup` and `staged -> target`.
pub fn recover_stranded_swaps(library_root: &Path, staging_root: &Path) -> Result<usize> {
    if !staging_root.exists() {
        return Ok(0);
    }
    let mut recovered = 0usize;
    let Ok(rd) = fs::read_dir(staging_root) else {
        return Ok(0);
    };
    for entry in rd.flatten() {
        let path = entry.path();
        let name = entry.file_name().to_string_lossy().into_owned();
        if !name.starts_with("swap-") || !name.ends_with(".json") {
            continue;
        }
        if let Ok(raw) = fs::read_to_string(&path) {
            if let Ok(manifest) = serde_json::from_str::<SwapRecoveryManifest>(&raw) {
                if let Ok(target) = safe_join(library_root, &manifest.target_rel) {
                    let backup = PathBuf::from(&manifest.backup_abs);
                    if !target.exists() && backup.exists() {
                        if let Some(parent) = target.parent() {
                            let _ = fs::create_dir_all(parent);
                        }
                        if fs::rename(&backup, &target).is_ok() {
                            recovered += 1;
                        }
                    }
                    if let Some(backup_dir) = backup.parent() {
                        let _ = fs::remove_dir_all(backup_dir);
                    }
                }
            }
        }
        let _ = fs::remove_file(&path);
    }
    Ok(recovered)
}

fn same_filesystem_entry(a: &Path, b: &Path) -> bool {
    #[cfg(unix)]
    {
        if let (Ok(ma), Ok(mb)) = (fs::symlink_metadata(a), fs::symlink_metadata(b)) {
            return ma.dev() == mb.dev() && ma.ino() == mb.ino();
        }
    }
    false
}

/// Safe move/rename that never deletes the source on self-move or case-only rename
/// (macOS/iOS APFS case-insensitive filesystems).
fn safe_move_path(root: &Path, from_rel: &str, to_rel: &str) -> Result<()> {
    if from_rel == to_rel {
        return Ok(());
    }
    let src = safe_join(root, from_rel)?;
    let dst = safe_join(root, to_rel)?;
    if let Some(p) = dst.parent() {
        fs::create_dir_all(p)?;
    }

    let case_only = from_rel.to_lowercase() == to_rel.to_lowercase();
    if case_only || same_filesystem_entry(&src, &dst) {
        let parent = dst.parent().unwrap_or(root);
        let tmp = parent.join(format!(".jgy-rename-{}", Uuid::new_v4()));
        fs::rename(&src, &tmp)?;
        if let Err(e) = fs::rename(&tmp, &dst) {
            let _ = fs::rename(&tmp, &src);
            return Err(e.into());
        }
        return Ok(());
    }

    if dst.exists() {
        if dst.is_dir() {
            fs::remove_dir_all(&dst)?;
        } else {
            fs::remove_file(&dst)?;
        }
    }
    fs::rename(&src, &dst)?;
    Ok(())
}

#[derive(Debug, Default)]
pub struct UlyssesBundleAdapter;

impl UlyssesBundleAdapter {
    pub fn new() -> Self {
        Self
    }

    fn scan_ulysses_package(
        &self,
        root: &Path,
        pkg_abs: &Path,
        pkg_rel: &str,
        cache: &mut ScanCache,
        blob_index: &mut HashMap<String, PathBuf>,
    ) -> Result<Option<DocSnapshot>> {
        let stem = pkg_abs
            .file_name()
            .and_then(|s| s.to_str())
            .and_then(|s| s.strip_suffix(".ulysses"))
            .unwrap_or("");
        if stem.is_empty() {
            return Ok(None);
        }
        let doc_id: String = stem.nfc().collect();

        let mut files = Vec::new();
        let mut content_files = Vec::new();
        let mut semantic_parts: Vec<(String, String)> = Vec::new();

        self.walk_package_files(
            root,
            pkg_abs,
            pkg_abs,
            pkg_rel,
            cache,
            blob_index,
            &mut files,
            &mut content_files,
            &mut semantic_parts,
        )?;

        if files.is_empty() {
            return Ok(None);
        }

        files.sort_by(|a, b| a.rel_path.cmp(&b.rel_path));
        content_files.sort_by(|a, b| a.rel_path.cmp(&b.rel_path));
        semantic_parts.sort_by(|a, b| a.0.cmp(&b.0));

        let tree_hash = compute_tree_hash(&files);
        let content_hash = compute_tree_hash(&content_files);
        let semantic_fp = {
            let mut acc = String::new();
            for (p, h) in &semantic_parts {
                acc.push_str(p);
                acc.push(':');
                acc.push_str(h);
                acc.push(';');
            }
            sha256_hex(acc.as_bytes())
        };

        Ok(Some(DocSnapshot {
            doc_id,
            rel_path: normalize_rel_path(pkg_rel),
            kind: DocKind::Sheet,
            files,
            tree_hash,
            content_hash,
            semantic_fp,
        }))
    }

    #[allow(clippy::too_many_arguments)]
    fn walk_package_files(
        &self,
        _root: &Path,
        pkg_root: &Path,
        cur_dir: &Path,
        pkg_rel: &str,
        cache: &mut ScanCache,
        blob_index: &mut HashMap<String, PathBuf>,
        files: &mut Vec<FileEntry>,
        content_files: &mut Vec<FileEntry>,
        semantic_parts: &mut Vec<(String, String)>,
    ) -> Result<()> {
        for entry in fs::read_dir(cur_dir)? {
            let entry = entry?;
            let name = entry.file_name().to_string_lossy().into_owned();
            if is_ignored_name(&name) {
                continue;
            }
            let path = entry.path();
            let meta = fs::symlink_metadata(&path)?;
            if meta.file_type().is_symlink() {
                return Err(SyncError::Integrity(format!(
                    "symlink inside .ulysses package rejected: {}",
                    path.display()
                )));
            }
            if meta.is_dir() {
                self.walk_package_files(
                    _root,
                    pkg_root,
                    &path,
                    pkg_rel,
                    cache,
                    blob_index,
                    files,
                    content_files,
                    semantic_parts,
                )?;
            } else if meta.is_file() {
                let inner_rel = path
                    .strip_prefix(pkg_root)
                    .map_err(|e| SyncError::Integrity(e.to_string()))?;
                let inner_norm = normalize_rel_path(&inner_rel.to_string_lossy());
                let cache_key = format!("{pkg_rel}/{inner_norm}");
                let is_content_xml = inner_norm == "Content.xml";
                let (sha, size, sem_opt) = cache.hash_file(&path, &cache_key, is_content_xml)?;
                blob_index.entry(sha.clone()).or_insert_with(|| path.clone());
                let fe = FileEntry {
                    rel_path: inner_norm.clone(),
                    sha256: sha.clone(),
                    size,
                    executable: false,
                };
                files.push(fe.clone());
                if inner_norm != "Metadata.plist" {
                    content_files.push(fe);
                    let sem_h = if is_content_xml {
                        sem_opt.unwrap_or(sha)
                    } else {
                        sha
                    };
                    semantic_parts.push((inner_norm, sem_h));
                }
            }
        }
        Ok(())
    }

    fn walk_library(
        &self,
        root: &Path,
        cur_dir: &Path,
        cache: &mut ScanCache,
        docs: &mut BTreeMap<String, DocSnapshot>,
        blob_index: &mut HashMap<String, PathBuf>,
        invalid_paths: &mut Vec<String>,
        duplicate_ids: &mut BTreeMap<String, Vec<String>>,
        seen_norm_paths: &mut HashMap<String, String>,
    ) -> Result<()> {
        let mut entries: Vec<_> = fs::read_dir(cur_dir)?.collect::<std::io::Result<Vec<_>>>()?;
        entries.sort_by_key(|e| e.file_name());

        for entry in entries {
            let name = entry.file_name().to_string_lossy().into_owned();
            if is_ignored_name(&name) {
                continue;
            }
            let abs = entry.path();
            let meta = fs::symlink_metadata(&abs)?;
            let rel_raw = abs
                .strip_prefix(root)
                .map_err(|e| SyncError::Integrity(e.to_string()))?
                .to_string_lossy()
                .into_owned();
            let rel_norm = normalize_rel_path(&rel_raw);
            if let Some(prev_raw) = seen_norm_paths.insert(rel_norm.clone(), rel_raw.clone()) {
                if prev_raw != rel_raw {
                    invalid_paths.push(rel_norm);
                    continue;
                }
            }

            if meta.file_type().is_symlink() {
                invalid_paths.push(rel_norm);
                continue;
            }

            if meta.is_dir() && name.ends_with(".ulysses") {
                match self.scan_ulysses_package(root, &abs, &rel_norm, cache, blob_index) {
                    Ok(Some(snap)) => {
                        record_doc(docs, duplicate_ids, snap);
                    }
                    Ok(None) | Err(_) => {
                        invalid_paths.push(rel_norm);
                    }
                }
            } else if meta.is_file() && name == "Info.ulgroup" {
                let (sha, size, _) = cache.hash_file(&abs, &rel_norm, false)?;
                blob_index.entry(sha.clone()).or_insert_with(|| abs.clone());
                let parent_key = rel_norm
                    .rsplit_once('/')
                    .map(|(p, _)| p)
                    .unwrap_or("");
                let doc_id = format!("group:{}", sha256_hex(parent_key.as_bytes())[..16].to_string());
                let fe = FileEntry {
                    rel_path: String::new(),
                    sha256: sha.clone(),
                    size,
                    executable: false,
                };
                let tree_hash = compute_tree_hash(std::slice::from_ref(&fe));
                let snap = DocSnapshot {
                    doc_id,
                    rel_path: rel_norm,
                    kind: DocKind::Group,
                    files: vec![fe],
                    tree_hash: tree_hash.clone(),
                    content_hash: tree_hash.clone(),
                    semantic_fp: sha,
                };
                record_doc(docs, duplicate_ids, snap);
            } else if meta.is_dir() {
                self.walk_library(
                    root,
                    &abs,
                    cache,
                    docs,
                    blob_index,
                    invalid_paths,
                    duplicate_ids,
                    seen_norm_paths,
                )?;
            }
        }
        Ok(())
    }
}

fn record_doc(
    docs: &mut BTreeMap<String, DocSnapshot>,
    duplicate_ids: &mut BTreeMap<String, Vec<String>>,
    snap: DocSnapshot,
) {
    if let Some(existing) = docs.get(&snap.doc_id) {
        let paths = duplicate_ids
            .entry(snap.doc_id.clone())
            .or_insert_with(|| vec![existing.rel_path.clone()]);
        if !paths.contains(&snap.rel_path) {
            paths.push(snap.rel_path.clone());
        }
    } else {
        docs.insert(snap.doc_id.clone(), snap);
    }
}

impl LibraryAdapter for UlyssesBundleAdapter {
    fn adapter_name(&self) -> &'static str {
        "ulysses-bundle"
    }

    fn scan(&self, root: &Path, cache: &mut ScanCache) -> Result<ScanResult> {
        let mut docs = BTreeMap::new();
        let mut local_blob_index = HashMap::new();
        let mut invalid_paths = Vec::new();
        let mut duplicate_ids = BTreeMap::new();

        if !root.exists() || !root.is_dir() {
            return Ok(ScanResult {
                docs,
                local_blob_index,
                invalid_paths,
                duplicate_ids,
                clean: false,
            });
        }

        let mut seen_norm_paths = HashMap::new();
        let res = self.walk_library(
            root,
            root,
            cache,
            &mut docs,
            &mut local_blob_index,
            &mut invalid_paths,
            &mut duplicate_ids,
            &mut seen_norm_paths,
        );
        Ok(ScanResult {
            docs,
            local_blob_index,
            invalid_paths,
            duplicate_ids,
            clean: res.is_ok(),
        })
    }

    fn read_doc_files(
        &self,
        root: &Path,
        snapshot: &DocSnapshot,
    ) -> Result<BTreeMap<String, Vec<u8>>> {
        let base_path = safe_join(root, &snapshot.rel_path)?;
        let mut out = BTreeMap::new();
        for f in &snapshot.files {
            let p = if f.rel_path.is_empty() {
                base_path.clone()
            } else {
                safe_join(&base_path, &f.rel_path)?
            };
            let bytes = fs::read(&p)?;
            out.insert(f.rel_path.clone(), bytes);
        }
        Ok(out)
    }

    fn apply_snapshot(
        &self,
        root: &Path,
        staging_root: &Path,
        snapshot: &DocSnapshot,
        files: &BTreeMap<String, Vec<u8>>,
    ) -> Result<()> {
        let guard = StagingGuard::new(staging_root)?;
        let target = safe_join(root, &snapshot.rel_path)?;
        if let Some(parent) = target.parent() {
            fs::create_dir_all(parent)?;
        }

        match snapshot.kind {
            DocKind::Sheet => {
                let staged_pkg = guard.dir.join("pkg.ulysses");
                fs::create_dir_all(&staged_pkg)?;
                for (inner, bytes) in files {
                    let dst = safe_join(&staged_pkg, inner)?;
                    if let Some(p) = dst.parent() {
                        fs::create_dir_all(p)?;
                    }
                    fs::write(&dst, bytes)?;
                }
                if target.exists() {
                    let backup = guard.dir.join("old.ulysses");
                    let manifest_path =
                        staging_root.join(format!("swap-{}.json", Uuid::new_v4()));
                    let manifest = SwapRecoveryManifest {
                        target_rel: snapshot.rel_path.clone(),
                        backup_abs: backup.to_string_lossy().into_owned(),
                    };
                    if let Ok(bytes) = serde_json::to_vec(&manifest) {
                        if let Ok(mut f) = fs::File::create(&manifest_path) {
                            let _ = f.write_all(&bytes);
                            let _ = f.sync_all();
                        }
                    }
                    fs::rename(&target, &backup)?;
                    if let Err(e) = fs::rename(&staged_pkg, &target) {
                        let _ = fs::rename(&backup, &target);
                        let _ = fs::remove_file(&manifest_path);
                        return Err(e.into());
                    }
                    let _ = fs::remove_file(&manifest_path);
                } else {
                    fs::rename(&staged_pkg, &target)?;
                }
            }
            DocKind::Group | DocKind::File => {
                let staged_file = guard.dir.join("doc.tmp");
                let bytes = files
                    .get("")
                    .or_else(|| files.values().next())
                    .ok_or_else(|| SyncError::Integrity("empty file snapshot".into()))?;
                fs::write(&staged_file, bytes)?;
                fs::rename(&staged_file, &target)?;
            }
            DocKind::Folder => {
                fs::create_dir_all(&target)?;
            }
        }
        Ok(())
    }

    fn move_local(&self, root: &Path, from_rel: &str, to_rel: &str) -> Result<()> {
        safe_move_path(root, from_rel, to_rel)
    }

    fn delete_local(&self, root: &Path, rel_path: &str) -> Result<()> {
        let target = safe_join(root, rel_path)?;
        if !target.exists() {
            return Ok(());
        }
        if target.is_dir() {
            fs::remove_dir_all(&target)?;
        } else {
            fs::remove_file(&target)?;
        }
        Ok(())
    }

    fn quarantine_local(
        &self,
        root: &Path,
        quarantine_dir: &Path,
        rel_path: &str,
        reason: &str,
    ) -> Result<PathBuf> {
        quarantine_entry(root, quarantine_dir, rel_path, reason)
    }

    fn is_in_trash(&self, rel_path: &str) -> bool {
        normalize_rel_path(rel_path)
            .split('/')
            .any(|seg| seg == "Trash-ultrash" || seg.ends_with(".ultrash"))
    }

    fn conflict_copy_path(&self, original_rel_path: &str, conflict_doc_id: &str) -> String {
        let norm = normalize_rel_path(original_rel_path);
        match norm.rsplit_once('/') {
            Some((parent, _)) => format!("{parent}/{conflict_doc_id}.ulysses"),
            None => format!("{conflict_doc_id}.ulysses"),
        }
    }

    fn insert_into_group_order(
        &self,
        root: &Path,
        parent_rel: &str,
        child_rel: &str,
    ) -> Result<()> {
        let info_rel = if parent_rel.is_empty() {
            "Info.ulgroup".to_string()
        } else {
            format!("{parent_rel}/Info.ulgroup")
        };
        let info_path = safe_join(root, &info_rel)?;
        if !info_path.exists() {
            return Ok(());
        }
        let child_name = child_rel.rsplit('/').next().unwrap_or(child_rel).to_string();
        let raw = fs::read_to_string(&info_path)?;
        if let Some(mut dict) = parse_xml_plist(&raw) {
            let entry = dict
                .entry("sheetClusters".to_string())
                .or_insert_with(|| PlistValue::Array(Vec::new()));
            if let PlistValue::Array(clusters) = entry {
                let exists = clusters.iter().any(|c| match c {
                    PlistValue::Array(items) => items
                        .iter()
                        .any(|i| matches!(i, PlistValue::String(s) if s == &child_name)),
                    _ => false,
                });
                if !exists {
                    clusters.push(PlistValue::Array(vec![PlistValue::String(child_name)]));
                }
            }
            let updated = serialize_xml_plist(&dict);
            let tmp = info_path.with_extension("ulgroup.tmp");
            fs::write(&tmp, updated)?;
            fs::rename(&tmp, &info_path)?;
        }
        Ok(())
    }

    fn merge_doc_files(
        &self,
        kind: DocKind,
        base: &BTreeMap<String, Vec<u8>>,
        local: &BTreeMap<String, Vec<u8>>,
        remote: &BTreeMap<String, Vec<u8>>,
        remote_wins: bool,
    ) -> DocMergeOutcome {
        if kind == DocKind::Group {
            let b = base.get("").and_then(|v| std::str::from_utf8(v).ok());
            let l = local.get("").and_then(|v| std::str::from_utf8(v).ok());
            let r = remote.get("").and_then(|v| std::str::from_utf8(v).ok());
            if let (Some(bx), Some(lx), Some(rx)) = (b, l, r) {
                if let Some(merged_xml) = merge_info_plist_3way(bx, lx, rx, remote_wins) {
                    let mut out = BTreeMap::new();
                    out.insert(String::new(), merged_xml.into_bytes());
                    return DocMergeOutcome::Merged(out);
                }
            }
            return DocMergeOutcome::Conflict;
        }

        // Ulysses Sheet package 3-way merge.
        let mut all_paths: BTreeSet<&String> = BTreeSet::new();
        all_paths.extend(base.keys());
        all_paths.extend(local.keys());
        all_paths.extend(remote.keys());

        let mut merged = BTreeMap::new();
        for p in all_paths {
            let b = base.get(p);
            let l = local.get(p);
            let r = remote.get(p);
            if p == "Metadata.plist" {
                let chosen = if remote_wins { r.or(l) } else { l.or(r) };
                if let Some(bytes) = chosen {
                    merged.insert(p.clone(), bytes.clone());
                }
                continue;
            }
            if p == "Content.xml" {
                if l == r {
                    if let Some(bytes) = l {
                        merged.insert(p.clone(), bytes.clone());
                    }
                    continue;
                }
                if l == b {
                    if let Some(bytes) = r {
                        merged.insert(p.clone(), bytes.clone());
                    }
                    continue;
                }
                if r == b {
                    if let Some(bytes) = l {
                        merged.insert(p.clone(), bytes.clone());
                    }
                    continue;
                }
                if let (Some(bb), Some(lb), Some(rb)) = (b, l, r) {
                    if let (Ok(bs), Ok(ls), Ok(rs)) = (
                        std::str::from_utf8(bb),
                        std::str::from_utf8(lb),
                        std::str::from_utf8(rb),
                    ) {
                        match merge_ulysses_content_xml_3way(bs, ls, rs) {
                            TextMergeResult::Merged(text) => {
                                merged.insert(p.clone(), text.into_bytes());
                                continue;
                            }
                            TextMergeResult::Conflict => return DocMergeOutcome::Conflict,
                        }
                    }
                }
                return DocMergeOutcome::Conflict;
            }
            // Media/* or other attachments: 3-way by exact bytes.
            if l == r {
                if let Some(bytes) = l {
                    merged.insert(p.clone(), bytes.clone());
                }
            } else if l == b {
                if let Some(bytes) = r {
                    merged.insert(p.clone(), bytes.clone());
                }
            } else if r == b {
                if let Some(bytes) = l {
                    merged.insert(p.clone(), bytes.clone());
                }
            } else {
                return DocMergeOutcome::Conflict;
            }
        }
        DocMergeOutcome::Merged(merged)
    }
}

// ============================================================================
// 2. GenericFolderAdapter (Markdown / text / binary files & folders)
// ============================================================================

#[derive(Debug, Default, Serialize, Deserialize)]
struct GenericIdMap {
    path_to_id: BTreeMap<String, String>,
    id_to_path: BTreeMap<String, String>,
}

pub struct GenericFolderAdapter {
    map_path: PathBuf,
    ids: Mutex<GenericIdMap>,
}

impl GenericFolderAdapter {
    pub fn new(state_dir: &Path) -> Result<Self> {
        fs::create_dir_all(state_dir)?;
        let map_path = state_dir.join("generic-ids.json");
        let ids = if map_path.exists() {
            let raw = fs::read_to_string(&map_path)?;
            serde_json::from_str(&raw).map_err(|e| {
                SyncError::CorruptLocalState(format!("corrupt generic-ids.json: {e}"))
            })?
        } else {
            GenericIdMap::default()
        };
        Ok(Self {
            map_path,
            ids: Mutex::new(ids),
        })
    }

    fn save_ids(map_path: &Path, ids: &GenericIdMap) -> Result<()> {
        let tmp = map_path.with_extension("json.tmp");
        fs::write(&tmp, serde_json::to_vec_pretty(ids)?)?;
        fs::rename(&tmp, map_path)?;
        Ok(())
    }

    fn get_or_assign_id(&self, nfc_rel: &str) -> Result<String> {
        let mut guard = self.ids.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(id) = guard.path_to_id.get(nfc_rel) {
            return Ok(id.clone());
        }
        let id = format!("g-{}", &sha256_hex(nfc_rel.as_bytes())[..24]);
        guard.path_to_id.insert(nfc_rel.to_string(), id.clone());
        guard.id_to_path.insert(id.clone(), nfc_rel.to_string());
        Self::save_ids(&self.map_path, &guard)?;
        Ok(id)
    }

    fn walk_generic(
        &self,
        root: &Path,
        cur_dir: &Path,
        cache: &mut ScanCache,
        docs: &mut BTreeMap<String, DocSnapshot>,
        blob_index: &mut HashMap<String, PathBuf>,
        invalid_paths: &mut Vec<String>,
        duplicate_ids: &mut BTreeMap<String, Vec<String>>,
        seen_norm_paths: &mut HashMap<String, String>,
    ) -> Result<()> {
        let mut entries: Vec<_> = fs::read_dir(cur_dir)?.collect::<std::io::Result<Vec<_>>>()?;
        entries.sort_by_key(|e| e.file_name());

        for entry in entries {
            let name = entry.file_name().to_string_lossy().into_owned();
            if is_ignored_name(&name) {
                continue;
            }
            let abs = entry.path();
            let meta = fs::symlink_metadata(&abs)?;
            let rel_raw = abs
                .strip_prefix(root)
                .map_err(|e| SyncError::Integrity(e.to_string()))?
                .to_string_lossy()
                .into_owned();
            let rel_norm = normalize_rel_path(&rel_raw);
            if let Some(prev_raw) = seen_norm_paths.insert(rel_norm.clone(), rel_raw.clone()) {
                if prev_raw != rel_raw {
                    invalid_paths.push(rel_norm);
                    continue;
                }
            }

            if meta.file_type().is_symlink() {
                invalid_paths.push(rel_norm);
                continue;
            }

            if meta.is_dir() {
                self.walk_generic(
                    root,
                    &abs,
                    cache,
                    docs,
                    blob_index,
                    invalid_paths,
                    duplicate_ids,
                    seen_norm_paths,
                )?;
            } else if meta.is_file() {
                let (sha, size, _) = cache.hash_file(&abs, &rel_norm, false)?;
                blob_index.entry(sha.clone()).or_insert_with(|| abs.clone());
                let doc_id = self.get_or_assign_id(&rel_norm)?;
                let fe = FileEntry {
                    rel_path: String::new(),
                    sha256: sha.clone(),
                    size,
                    executable: false,
                };
                let tree_hash = compute_tree_hash(std::slice::from_ref(&fe));
                let snap = DocSnapshot {
                    doc_id,
                    rel_path: rel_norm,
                    kind: DocKind::File,
                    files: vec![fe],
                    tree_hash: tree_hash.clone(),
                    content_hash: tree_hash,
                    semantic_fp: sha,
                };
                record_doc(docs, duplicate_ids, snap);
            }
        }
        Ok(())
    }
}

impl LibraryAdapter for GenericFolderAdapter {
    fn adapter_name(&self) -> &'static str {
        "generic-folder"
    }

    fn scan(&self, root: &Path, cache: &mut ScanCache) -> Result<ScanResult> {
        let mut docs = BTreeMap::new();
        let mut local_blob_index = HashMap::new();
        let mut invalid_paths = Vec::new();
        let mut duplicate_ids = BTreeMap::new();

        if !root.exists() || !root.is_dir() {
            return Ok(ScanResult {
                docs,
                local_blob_index,
                invalid_paths,
                duplicate_ids,
                clean: false,
            });
        }

        let mut seen_norm_paths = HashMap::new();
        let res = self.walk_generic(
            root,
            root,
            cache,
            &mut docs,
            &mut local_blob_index,
            &mut invalid_paths,
            &mut duplicate_ids,
            &mut seen_norm_paths,
        );
        Ok(ScanResult {
            docs,
            local_blob_index,
            invalid_paths,
            duplicate_ids,
            clean: res.is_ok(),
        })
    }

    fn read_doc_files(
        &self,
        root: &Path,
        snapshot: &DocSnapshot,
    ) -> Result<BTreeMap<String, Vec<u8>>> {
        let p = safe_join(root, &snapshot.rel_path)?;
        let bytes = fs::read(&p)?;
        let mut out = BTreeMap::new();
        out.insert(String::new(), bytes);
        Ok(out)
    }

    fn apply_snapshot(
        &self,
        root: &Path,
        staging_root: &Path,
        snapshot: &DocSnapshot,
        files: &BTreeMap<String, Vec<u8>>,
    ) -> Result<()> {
        let guard = StagingGuard::new(staging_root)?;
        let target = safe_join(root, &snapshot.rel_path)?;
        if let Some(parent) = target.parent() {
            fs::create_dir_all(parent)?;
        }
        let staged = guard.dir.join("file.tmp");
        let bytes = files
            .get("")
            .or_else(|| files.values().next())
            .ok_or_else(|| SyncError::Integrity("empty file snapshot".into()))?;
        fs::write(&staged, bytes)?;
        fs::rename(&staged, &target)?;
        self.register_doc_path(&snapshot.doc_id, &snapshot.rel_path)?;
        Ok(())
    }

    fn move_local(&self, root: &Path, from_rel: &str, to_rel: &str) -> Result<()> {
        if from_rel == to_rel {
            return Ok(());
        }
        safe_move_path(root, from_rel, to_rel)?;
        let from_norm = normalize_rel_path(from_rel);
        let to_norm = normalize_rel_path(to_rel);
        let mut guard = self.ids.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(id) = guard.path_to_id.remove(&from_norm) {
            if let Some(prev_id) = guard.path_to_id.insert(to_norm.clone(), id.clone()) {
                if prev_id != id {
                    guard.id_to_path.remove(&prev_id);
                }
            }
            guard.id_to_path.insert(id, to_norm);
            Self::save_ids(&self.map_path, &guard)?;
        }
        Ok(())
    }

    fn delete_local(&self, root: &Path, rel_path: &str) -> Result<()> {
        let target = safe_join(root, rel_path)?;
        if target.exists() {
            if target.is_dir() {
                fs::remove_dir_all(&target)?;
            } else {
                fs::remove_file(&target)?;
            }
        }
        Ok(())
    }

    fn quarantine_local(
        &self,
        root: &Path,
        quarantine_dir: &Path,
        rel_path: &str,
        reason: &str,
    ) -> Result<PathBuf> {
        quarantine_entry(root, quarantine_dir, rel_path, reason)
    }

    fn is_in_trash(&self, rel_path: &str) -> bool {
        normalize_rel_path(rel_path)
            .split('/')
            .any(|seg| seg == "Trash" || seg == ".Trash")
    }

    fn conflict_copy_path(&self, original_rel_path: &str, conflict_doc_id: &str) -> String {
        let norm = normalize_rel_path(original_rel_path);
        let short = conflict_doc_id
            .strip_prefix("conflict-")
            .unwrap_or(conflict_doc_id);
        let tag = &short[..short.len().min(8)];
        let (dir, file) = match norm.rsplit_once('/') {
            Some((d, f)) => (Some(d), f),
            None => (None, norm.as_str()),
        };
        let new_file = match file.rsplit_once('.') {
            Some((stem, ext)) => format!("{stem}.conflict-{tag}.{ext}"),
            None => format!("{file}.conflict-{tag}"),
        };
        match dir {
            Some(d) => format!("{d}/{new_file}"),
            None => new_file,
        }
    }

    fn merge_doc_files(
        &self,
        _kind: DocKind,
        base: &BTreeMap<String, Vec<u8>>,
        local: &BTreeMap<String, Vec<u8>>,
        remote: &BTreeMap<String, Vec<u8>>,
        _remote_wins: bool,
    ) -> DocMergeOutcome {
        let (Some(b), Some(l), Some(r)) = (base.get(""), local.get(""), remote.get("")) else {
            return DocMergeOutcome::Conflict;
        };
        if let (Ok(bs), Ok(ls), Ok(rs)) = (
            std::str::from_utf8(b),
            std::str::from_utf8(l),
            std::str::from_utf8(r),
        ) {
            match merge_text_3way(bs, ls, rs) {
                TextMergeResult::Merged(text) => {
                    let mut out = BTreeMap::new();
                    out.insert(String::new(), text.into_bytes());
                    return DocMergeOutcome::Merged(out);
                }
                TextMergeResult::Conflict => return DocMergeOutcome::Conflict,
            }
        }
        DocMergeOutcome::Conflict
    }

    fn register_doc_path(&self, doc_id: &str, rel_path: &str) -> Result<()> {
        let norm = normalize_rel_path(rel_path);
        let mut guard = self.ids.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(old_path) = guard.id_to_path.insert(doc_id.to_string(), norm.clone()) {
            if old_path != norm {
                guard.path_to_id.remove(&old_path);
            }
        }
        if let Some(prev_id) = guard.path_to_id.insert(norm, doc_id.to_string()) {
            if prev_id != doc_id {
                guard.id_to_path.remove(&prev_id);
            }
        }
        Self::save_ids(&self.map_path, &guard)?;
        Ok(())
    }
}
