use crate::error::{Result, SyncError};
use crate::hlc::HlcTimestamp;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;

pub const PROTOCOL_VERSION: u32 = 6;
pub const DEFAULT_INLINE_BLOB_THRESHOLD: usize = 32 * 1024; // 32 KiB

/// Remote vault metadata (`library.json`).
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct LibraryMeta {
    pub version: u32,
    pub library_id: String,
    pub adapter: String,
    pub created_at: HlcTimestamp,
    #[serde(default)]
    pub gc_epoch: u64,
}

/// Per-device single-writer head pointer (`heads/<device>.json`).
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct Head {
    pub version: u32,
    pub device_id: String,
    pub seq: u64,
    #[serde(default)]
    pub min_seq: u64,
    #[serde(default)]
    pub checkpoint_seq: Option<u64>,
    #[serde(default)]
    pub gc_epoch: u64,
    pub updated_at: HlcTimestamp,
    pub commit_id: Option<String>,
}

/// Logical document kind.
#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq, Hash)]
#[serde(rename_all = "snake_case")]
pub enum DocKind {
    Sheet,
    Group,
    File,
    Folder,
}

/// Operation recorded in a commit entry.
#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq, Hash)]
#[serde(rename_all = "snake_case")]
pub enum CommitOp {
    Upsert,
    Move,
    Delete,
    Resolve,
    Rollback,
}

/// Single file within a document package or standalone file document.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct FileEntry {
    /// Relative path inside the document package (or `""` for single-file docs).
    pub rel_path: String,
    pub sha256: String,
    pub size: u64,
    #[serde(default)]
    pub executable: bool,
}

/// Immutable snapshot of a document at a point in time.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct DocSnapshot {
    pub doc_id: String,
    /// NFC-normalized relative path inside the library root.
    pub rel_path: String,
    pub kind: DocKind,
    /// Sorted by `rel_path`.
    pub files: Vec<FileEntry>,
    /// Hash of all files (exact byte tree).
    pub tree_hash: String,
    /// Hash of content files (may equal `tree_hash` for generic files).
    pub content_hash: String,
    /// Semantic fingerprint (for Ulysses, ignores `Metadata.plist` and root `<sheet ...>` attributes).
    pub semantic_fp: String,
}

/// Single document mutation inside a bundled commit.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct CommitEntry {
    pub doc_id: String,
    pub op: CommitOp,
    pub rel_path: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub prev_path: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub snapshot: Option<DocSnapshot>,
    #[serde(default)]
    pub parents: Vec<String>,
    pub hlc: HlcTimestamp,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub rollback_target: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub note: Option<String>,
}

/// Single-writer bundled commit (`commits/<device>/<seq>.json`).
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct CommitBundle {
    pub version: u32,
    pub commit_id: String,
    pub device_id: String,
    pub seq: u64,
    pub hlc: HlcTimestamp,
    pub entries: Vec<CommitEntry>,
    /// Small blobs (<= inline threshold) stored inline as sha256 -> base64.
    #[serde(default)]
    pub inline_blobs: BTreeMap<String, String>,
}

/// Known tip state for a single document.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct DocTip {
    pub doc_id: String,
    pub commit_id: String,
    pub device_id: String,
    pub seq: u64,
    pub op: CommitOp,
    pub rel_path: String,
    pub hlc: HlcTimestamp,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub snapshot: Option<DocSnapshot>,
    #[serde(default)]
    pub parents: Vec<String>,
}

/// Compaction checkpoint (`checkpoints/<device>/<seq>.json`).
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct Checkpoint {
    pub version: u32,
    pub device_id: String,
    pub seq: u64,
    pub hlc: HlcTimestamp,
    #[serde(default)]
    pub gc_epoch: u64,
    pub docs: BTreeMap<String, DocTip>,
    #[serde(default)]
    pub inline_blobs: BTreeMap<String, String>,
}

/// Summary metadata for a historical version of a document.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct VersionInfo {
    pub commit_id: String,
    pub doc_id: String,
    pub device_id: String,
    pub seq: u64,
    pub op: CommitOp,
    pub rel_path: String,
    pub hlc: HlcTimestamp,
    pub semantic_fp: Option<String>,
    pub rollback_target: Option<String>,
}

/// Materialized historical snapshot of a document.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct VersionSnapshot {
    pub info: VersionInfo,
    pub snapshot: Option<DocSnapshot>,
    /// Map of inner file rel_path -> raw bytes.
    pub files: BTreeMap<String, Vec<u8>>,
}

/// Compute lowercase hex SHA-256 of `bytes`.
pub fn sha256_hex(bytes: &[u8]) -> String {
    let mut hasher = Sha256::new();
    hasher.update(bytes);
    let digest = hasher.finalize();
    let mut out = String::with_capacity(64);
    for b in digest {
        out.push_str(&format!("{b:02x}"));
    }
    out
}

/// Compute deterministic tree hash from sorted `FileEntry` list.
pub fn compute_tree_hash(files: &[FileEntry]) -> String {
    let mut hasher = Sha256::new();
    for f in files {
        hasher.update(f.rel_path.as_bytes());
        hasher.update([0u8]);
        hasher.update(f.sha256.as_bytes());
        hasher.update([0u8]);
        hasher.update(f.size.to_le_bytes());
        hasher.update([u8::from(f.executable)]);
    }
    let digest = hasher.finalize();
    let mut out = String::with_capacity(64);
    for b in digest {
        out.push_str(&format!("{b:02x}"));
    }
    out
}

/// Deterministic conflict copy ID: `sha256("v6-conflict-copy:" + doc_id + ":" + loser_commit_id)`.
pub fn deterministic_conflict_copy_id(doc_id: &str, loser_commit_id: &str) -> String {
    let input = format!("v6-conflict-copy:{doc_id}:{loser_commit_id}");
    let full = sha256_hex(input.as_bytes());
    format!("conflict-{}", &full[..24])
}

/// Validate a single remote path segment against strict ASCII `[A-Za-z0-9._-]`.
/// Eliminates NFC/NFD & percent-encoding mismatches on Jianguoyun WebDAV.
pub fn validate_remote_segment(seg: &str) -> Result<()> {
    if seg.is_empty() || seg == "." || seg == ".." {
        return Err(SyncError::InvalidRemotePath(format!(
            "illegal remote segment: {seg:?}"
        )));
    }
    if !seg
        .bytes()
        .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'-'))
    {
        return Err(SyncError::InvalidRemotePath(format!(
            "non-ASCII or disallowed character in remote segment: {seg:?}"
        )));
    }
    Ok(())
}

/// Validate a slash-separated relative remote path (optional trailing slash for directories).
pub fn validate_remote_path(path: &str) -> Result<()> {
    let trimmed = path.trim_start_matches('/').trim_end_matches('/');
    if trimmed.is_empty() {
        return Ok(());
    }
    for seg in trimmed.split('/') {
        validate_remote_segment(seg)?;
    }
    Ok(())
}

/// Build sharded object path `objects/<2hex>/<sha256>`.
pub fn object_remote_path(sha256: &str) -> Result<String> {
    if sha256.len() != 64 || !sha256.bytes().all(|b| b.is_ascii_hexdigit()) {
        return Err(SyncError::InvalidRemotePath(format!(
            "invalid sha256 for object path: {sha256:?}"
        )));
    }
    let lower = sha256.to_ascii_lowercase();
    let shard = &lower[..2];
    Ok(format!("objects/{shard}/{lower}"))
}

pub fn head_remote_path(device_id: &str) -> Result<String> {
    validate_remote_segment(device_id)?;
    Ok(format!("heads/{device_id}.json"))
}

pub fn commit_remote_path(device_id: &str, seq: u64) -> Result<String> {
    validate_remote_segment(device_id)?;
    Ok(format!("commits/{device_id}/{seq}.json"))
}

pub fn checkpoint_remote_path(device_id: &str, seq: u64) -> Result<String> {
    validate_remote_segment(device_id)?;
    Ok(format!("checkpoints/{device_id}/{seq}.json"))
}

pub fn format_commit_id(device_id: &str, seq: u64) -> String {
    format!("{device_id}:{seq}")
}
