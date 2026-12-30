use crate::error::{Result, SyncError};
use crate::hlc::{ClockSource, SystemClock};
use crate::protocol::{sha256_hex, validate_remote_path};
use base64::engine::general_purpose::STANDARD as BASE64;
use base64::Engine;
use quick_xml::events::Event;
use quick_xml::Reader;
use rand::Rng;
use serde::{Deserialize, Serialize};
use std::collections::HashSet;
use std::fs::{self, OpenOptions};
use std::io::{Read, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use url::Url;

const PROPFIND_BODY: &str = r#"<?xml version="1.0" encoding="utf-8"?>
<D:propfind xmlns:D="DAV:">
  <D:prop>
    <D:resourcetype/>
    <D:getetag/>
    <D:getlastmodified/>
    <D:getcontentlength/>
  </D:prop>
</D:propfind>"#;

/// Configuration for the fail-closed Jianguoyun WebDAV client.
#[derive(Debug, Clone)]
pub struct WebDavConfig {
    /// Vault root URL, e.g. `https://dav.jianguoyun.com/dav/MySyncVault/`.
    pub base_url: String,
    pub username: String,
    pub password: String,
    /// Directory where per-account quota files are persisted (shared across vaults for the same account).
    pub quota_dir: PathBuf,
    /// Base request timeout in seconds (scaled up dynamically for large payloads).
    pub base_timeout_secs: u64,
    /// Minimum assumed upload/download throughput (bytes/sec) for dynamic timeout calculation.
    pub min_throughput_bps: u64,
    /// Max retries for transient 500/502/504/short-503 responses.
    pub max_retries: u32,
    /// Base retry delay in milliseconds (used with jitter).
    pub retry_base_ms: u64,
    /// 503 with Retry-After <= this threshold is treated as transient retry; above is persisted as backoff.
    pub short_503_threshold_secs: u64,
    /// Conservative per-account request budget per 30-minute window (Jianguoyun rate limit safeguard).
    pub max_requests_per_30m: u32,
    /// Conservative per-account byte budget per 24-hour window.
    pub max_bytes_per_day: u64,
    /// Allow `http://127.0.0.1` / `http://localhost` ONLY for local tests.
    pub allow_insecure_localhost: bool,
}

impl WebDavConfig {
    pub fn new(
        base_url: impl Into<String>,
        username: impl Into<String>,
        password: impl Into<String>,
        quota_dir: impl Into<PathBuf>,
    ) -> Self {
        Self {
            base_url: base_url.into(),
            username: username.into(),
            password: password.into(),
            quota_dir: quota_dir.into(),
            base_timeout_secs: 30,
            min_throughput_bps: 64 * 1024, // 64 KiB/s -> 128 MB gets ~2000s
            max_retries: 3,
            retry_base_ms: 150,
            short_503_threshold_secs: 15,
            max_requests_per_30m: 500,
            max_bytes_per_day: 2 * 1024 * 1024 * 1024, // 2 GiB/day
            allow_insecure_localhost: false,
        }
    }
}

/// Request counters for telemetry and strict test assertions.
#[derive(Debug, Default)]
pub struct RequestCounters {
    pub propfind: AtomicU64,
    pub get: AtomicU64,
    pub put: AtomicU64,
    pub head: AtomicU64,
    pub mkcol: AtomicU64,
    pub delete: AtomicU64,
    pub object_get: AtomicU64,
    pub object_put: AtomicU64,
    pub library_get: AtomicU64,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct RequestSnapshot {
    pub propfind: u64,
    pub get: u64,
    pub put: u64,
    pub head: u64,
    pub mkcol: u64,
    pub delete: u64,
    pub object_get: u64,
    pub object_put: u64,
    pub library_get: u64,
}

impl RequestCounters {
    pub fn snapshot(&self) -> RequestSnapshot {
        RequestSnapshot {
            propfind: self.propfind.load(Ordering::SeqCst),
            get: self.get.load(Ordering::SeqCst),
            put: self.put.load(Ordering::SeqCst),
            head: self.head.load(Ordering::SeqCst),
            mkcol: self.mkcol.load(Ordering::SeqCst),
            delete: self.delete.load(Ordering::SeqCst),
            object_get: self.object_get.load(Ordering::SeqCst),
            object_put: self.object_put.load(Ordering::SeqCst),
            library_get: self.library_get.load(Ordering::SeqCst),
        }
    }

    pub fn reset(&self) {
        self.propfind.store(0, Ordering::SeqCst);
        self.get.store(0, Ordering::SeqCst);
        self.put.store(0, Ordering::SeqCst);
        self.head.store(0, Ordering::SeqCst);
        self.mkcol.store(0, Ordering::SeqCst);
        self.delete.store(0, Ordering::SeqCst);
        self.object_get.store(0, Ordering::SeqCst);
        self.object_put.store(0, Ordering::SeqCst);
        self.library_get.store(0, Ordering::SeqCst);
    }
}

/// Entry parsed from a WebDAV `PROPFIND` Depth 1 response.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PropEntry {
    pub name: String,
    pub href: String,
    pub is_dir: bool,
    pub etag: Option<String>,
    pub last_modified_ms: Option<u64>,
    pub content_length: Option<u64>,
}

/// Persistent per-account quota state shared across vaults on the same Jianguoyun account.
#[derive(Debug, Clone, Serialize, Deserialize)]
struct QuotaState {
    account_id: String,
    window_start_s: u64,
    requests_in_window: u32,
    day_start_s: u64,
    bytes_today: u64,
    #[serde(default)]
    blocked_until_s: Option<u64>,
    #[serde(default)]
    block_reason: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct QuotaSnapshot {
    pub account_id: String,
    pub window_start_s: u64,
    pub requests_in_window: u32,
    pub max_requests_per_30m: u32,
    pub day_start_s: u64,
    pub bytes_today: u64,
    pub max_bytes_per_day: u64,
    pub blocked_until_s: Option<u64>,
    pub block_reason: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct ConnectionCheck {
    pub ok: bool,
    pub root_exists: bool,
    pub status: u16,
    pub server_date_ms: Option<u64>,
}

/// Cross-process / cross-vault advisory lockfile using atomic `create_new`.
/// Automatically clears stale locks older than 30 seconds.
struct QuotaFileLock {
    path: PathBuf,
}

impl QuotaFileLock {
    fn acquire(quota_path: &Path) -> Result<Self> {
        let lock_path = quota_path.with_extension("json.lock");
        let mut delay_ms = 5u64;
        let deadline = std::time::Instant::now() + Duration::from_secs(2);
        loop {
            match OpenOptions::new()
                .write(true)
                .create_new(true)
                .open(&lock_path)
            {
                Ok(mut f) => {
                    let _ = writeln!(f, "{}", std::process::id());
                    return Ok(Self { path: lock_path });
                }
                Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => {
                    // Recover stale lock left behind by a crashed process.
                    if let Ok(meta) = fs::metadata(&lock_path) {
                        if let Ok(modified) = meta.modified() {
                            if modified.elapsed().unwrap_or_default() > Duration::from_secs(30) {
                                let _ = fs::remove_file(&lock_path);
                                continue;
                            }
                        }
                    }
                    if std::time::Instant::now() >= deadline {
                        // Fail closed rather than silently corrupting shared quota state.
                        return Err(SyncError::QuotaExceeded {
                            account: lock_path.display().to_string(),
                            reason: "timed out acquiring shared account quota lock".into(),
                        });
                    }
                    thread::sleep(Duration::from_millis(delay_ms));
                    delay_ms = (delay_ms * 2).min(50);
                }
                Err(e) => {
                    return Err(SyncError::QuotaExceeded {
                        account: lock_path.display().to_string(),
                        reason: format!("failed to create quota lockfile: {e}"),
                    });
                }
            }
        }
    }
}

impl Drop for QuotaFileLock {
    fn drop(&mut self) {
        let _ = fs::remove_file(&self.path);
    }
}

struct AccountBudget {
    account_id: String,
    quota_path: PathBuf,
    max_requests_per_30m: u32,
    max_bytes_per_day: u64,
    state: QuotaState,
    dirty_ops: u32,
}

impl AccountBudget {
    fn fresh_state(account_id: String, now_s: u64) -> QuotaState {
        QuotaState {
            account_id,
            window_start_s: now_s,
            requests_in_window: 0,
            day_start_s: now_s,
            bytes_today: 0,
            blocked_until_s: None,
            block_reason: None,
        }
    }

    fn quarantine_corrupt_quota(quota_path: &Path, now_s: u64) {
        let corrupt = quota_path.with_extension(format!(
            "json.{}.{}.corrupt",
            now_s,
            uuid::Uuid::new_v4()
        ));
        let _ = fs::rename(quota_path, corrupt);
    }

    fn open(
        account_id: String,
        quota_dir: &Path,
        max_requests_per_30m: u32,
        max_bytes_per_day: u64,
        now_s: u64,
    ) -> Result<Self> {
        fs::create_dir_all(quota_dir)?;
        let hash = sha256_hex(account_id.as_bytes());
        let quota_path = quota_dir.join(format!("quota-{}.json", &hash[..16]));
        let _lock = QuotaFileLock::acquire(&quota_path)?;
        let mut quarantined = false;
        let state = if quota_path.exists() {
            match fs::read_to_string(&quota_path)
                .ok()
                .and_then(|raw| serde_json::from_str::<QuotaState>(&raw).ok())
            {
                Some(s) => s,
                None => {
                    Self::quarantine_corrupt_quota(&quota_path, now_s);
                    quarantined = true;
                    Self::fresh_state(account_id.clone(), now_s)
                }
            }
        } else {
            Self::fresh_state(account_id.clone(), now_s)
        };
        let mut me = Self {
            account_id,
            quota_path,
            max_requests_per_30m,
            max_bytes_per_day,
            state,
            dirty_ops: 0,
        };
        if quarantined {
            let _ = me.save_unlocked();
        }
        Ok(me)
    }

    fn snapshot(&mut self, now_s: u64) -> Result<QuotaSnapshot> {
        let _lock = QuotaFileLock::acquire(&self.quota_path)?;
        self.reload_if_newer(now_s)?;
        Ok(QuotaSnapshot {
            account_id: self.account_id.clone(),
            window_start_s: self.state.window_start_s,
            requests_in_window: self.state.requests_in_window,
            max_requests_per_30m: self.max_requests_per_30m,
            day_start_s: self.state.day_start_s,
            bytes_today: self.state.bytes_today,
            max_bytes_per_day: self.max_bytes_per_day,
            blocked_until_s: self.state.blocked_until_s,
            block_reason: self.state.block_reason.clone(),
        })
    }

    fn reload_if_newer(&mut self, now_s: u64) -> Result<()> {
        if self.quota_path.exists() {
            let disk = match fs::read_to_string(&self.quota_path)
                .ok()
                .and_then(|raw| serde_json::from_str::<QuotaState>(&raw).ok())
            {
                Some(d) => d,
                None => {
                    Self::quarantine_corrupt_quota(&self.quota_path, now_s);
                    self.save_unlocked()?;
                    return Ok(());
                }
            };
            // Merge conservatively across vaults sharing the same account.
            if disk.window_start_s == self.state.window_start_s {
                self.state.requests_in_window =
                    self.state.requests_in_window.max(disk.requests_in_window);
            } else if disk.window_start_s > self.state.window_start_s {
                self.state.window_start_s = disk.window_start_s;
                self.state.requests_in_window = disk.requests_in_window;
            }
            if disk.day_start_s == self.state.day_start_s {
                self.state.bytes_today = self.state.bytes_today.max(disk.bytes_today);
            } else if disk.day_start_s > self.state.day_start_s {
                self.state.day_start_s = disk.day_start_s;
                self.state.bytes_today = disk.bytes_today;
            }
            match (self.state.blocked_until_s, disk.blocked_until_s) {
                (Some(a), Some(b)) if b > a => {
                    self.state.blocked_until_s = Some(b);
                    self.state.block_reason = disk.block_reason;
                }
                (None, Some(b)) => {
                    self.state.blocked_until_s = Some(b);
                    self.state.block_reason = disk.block_reason;
                }
                _ => {}
            }
        }
        Ok(())
    }

    fn save_unlocked(&mut self) -> Result<()> {
        let tmp = self.quota_path.with_extension(format!(
            "json.{}.{}.tmp",
            std::process::id(),
            uuid::Uuid::new_v4()
        ));
        let bytes = serde_json::to_vec_pretty(&self.state)?;
        let mut f = fs::File::create(&tmp).map_err(|e| SyncError::QuotaExceeded {
            account: self.account_id.clone(),
            reason: format!("failed to create quota temp file (fail-closed): {e}"),
        })?;
        f.write_all(&bytes).map_err(|e| SyncError::QuotaExceeded {
            account: self.account_id.clone(),
            reason: format!("failed to write quota file (fail-closed): {e}"),
        })?;
        f.sync_all().map_err(|e| SyncError::QuotaExceeded {
            account: self.account_id.clone(),
            reason: format!("failed to fsync quota file (fail-closed): {e}"),
        })?;
        drop(f);
        fs::rename(&tmp, &self.quota_path).map_err(|e| SyncError::QuotaExceeded {
            account: self.account_id.clone(),
            reason: format!("failed to commit quota file (fail-closed): {e}"),
        })?;
        self.dirty_ops = 0;
        Ok(())
    }

    fn save(&mut self, now_s: u64) -> Result<()> {
        let _lock = QuotaFileLock::acquire(&self.quota_path)?;
        self.reload_if_newer(now_s)?;
        self.save_unlocked()
    }

    fn charge_downloaded_bytes(&mut self, now_s: u64, bytes: u64) -> Result<()> {
        if bytes == 0 {
            return Ok(());
        }
        let _lock = QuotaFileLock::acquire(&self.quota_path)?;
        self.reload_if_newer(now_s)?;
        if now_s.saturating_sub(self.state.day_start_s) >= 86400 {
            self.state.day_start_s = now_s;
            self.state.bytes_today = 0;
        }
        self.state.bytes_today = self.state.bytes_today.saturating_add(bytes);
        self.dirty_ops += 1;
        self.save_unlocked()
    }

    fn check_and_consume(&mut self, now_s: u64, bytes: u64) -> Result<()> {
        let _lock = QuotaFileLock::acquire(&self.quota_path)?;
        self.reload_if_newer(now_s)?;

        if let Some(until) = self.state.blocked_until_s {
            if now_s < until {
                let wait = until - now_s;
                return Err(SyncError::RateLimited {
                    status: 429,
                    retry_after_secs: wait,
                });
            }
            self.state.blocked_until_s = None;
            self.state.block_reason = None;
        }

        if now_s.saturating_sub(self.state.window_start_s) >= 1800 {
            self.state.window_start_s = now_s;
            self.state.requests_in_window = 0;
        }
        if now_s.saturating_sub(self.state.day_start_s) >= 86400 {
            self.state.day_start_s = now_s;
            self.state.bytes_today = 0;
        }

        if self.state.requests_in_window >= self.max_requests_per_30m {
            return Err(SyncError::QuotaExceeded {
                account: self.account_id.clone(),
                reason: format!(
                    "30m request budget exhausted ({}/{})",
                    self.state.requests_in_window, self.max_requests_per_30m
                ),
            });
        }
        if self.state.bytes_today.saturating_add(bytes) > self.max_bytes_per_day {
            return Err(SyncError::QuotaExceeded {
                account: self.account_id.clone(),
                reason: format!(
                    "daily byte budget exhausted ({} + {} > {})",
                    self.state.bytes_today, bytes, self.max_bytes_per_day
                ),
            });
        }

        self.state.requests_in_window += 1;
        self.state.bytes_today = self.state.bytes_today.saturating_add(bytes);
        self.dirty_ops += 1;
        // Persist immediately under the cross-vault lock so concurrent vaults never lose counts.
        self.save_unlocked()
    }

    fn record_backoff(&mut self, now_s: u64, retry_after_secs: u64, reason: String) -> Result<()> {
        let _lock = QuotaFileLock::acquire(&self.quota_path)?;
        self.reload_if_newer(now_s)?;
        // No artificial 900s cap: honor the server's full Retry-After!
        let until = now_s.saturating_add(retry_after_secs.max(1));
        self.state.blocked_until_s = Some(until);
        self.state.block_reason = Some(reason);
        self.save_unlocked()
    }

    fn clear_backoff(&mut self) -> Result<()> {
        let _lock = QuotaFileLock::acquire(&self.quota_path)?;
        self.state.blocked_until_s = None;
        self.state.block_reason = None;
        self.save_unlocked()
    }
}

/// Fail-closed Jianguoyun WebDAV client.
pub struct WebDavClient {
    base_url: Url,
    auth_header: String,
    agent: ureq::Agent,
    config: WebDavConfig,
    budget: Mutex<AccountBudget>,
    known_dirs: Mutex<HashSet<String>>,
    last_server_date_ms: AtomicU64,
    clock: Arc<dyn ClockSource>,
    pub counters: Arc<RequestCounters>,
}

impl WebDavClient {
    pub fn new(config: WebDavConfig) -> Result<Self> {
        Self::with_clock(config, Arc::new(SystemClock))
    }

    pub fn with_clock(config: WebDavConfig, clock: Arc<dyn ClockSource>) -> Result<Self> {
        let mut parsed = Url::parse(&config.base_url)
            .map_err(|e| SyncError::Config(format!("invalid base_url: {e}")))?;

        // Reject embedded credentials in URL.
        if !parsed.username().is_empty() || parsed.password().is_some() {
            return Err(SyncError::Config(
                "embedded credentials in WebDAV URL are forbidden".into(),
            ));
        }

        // Strict HTTPS-only unless explicitly allowed for local test loopback.
        match parsed.scheme() {
            "https" => {}
            "http" if config.allow_insecure_localhost => {
                let host = parsed.host_str().unwrap_or("");
                if host != "127.0.0.1" && host != "localhost" {
                    return Err(SyncError::Config(format!(
                        "insecure http:// only allowed for 127.0.0.1/localhost, got {host}"
                    )));
                }
            }
            other => {
                return Err(SyncError::Config(format!(
                    "WebDAV requires https://, got {other}://"
                )));
            }
        }

        // Ensure base_url ends with '/'.
        if !parsed.path().ends_with('/') {
            let p = format!("{}/", parsed.path());
            parsed.set_path(&p);
        }

        let auth_raw = format!("{}:{}", config.username, config.password);
        let auth_header = format!("Basic {}", BASE64.encode(auth_raw.as_bytes()));

        let account_id = format!(
            "{}:{}@{}",
            parsed.host_str().unwrap_or("unknown"),
            parsed.port_or_known_default().unwrap_or(443),
            config.username
        );

        let now_s = clock.now_ms() / 1000;
        let budget = AccountBudget::open(
            account_id,
            &config.quota_dir,
            config.max_requests_per_30m,
            config.max_bytes_per_day,
            now_s,
        )?;

        // Disable redirects completely (redirects(0)) so Basic Auth can NEVER leak.
        let agent = ureq::AgentBuilder::new()
            .redirects(0)
            .timeout_connect(Duration::from_secs(15))
            .build();

        Ok(Self {
            base_url: parsed,
            auth_header,
            agent,
            config,
            budget: Mutex::new(budget),
            known_dirs: Mutex::new(HashSet::new()),
            last_server_date_ms: AtomicU64::new(0),
            clock,
            counters: Arc::new(RequestCounters::default()),
        })
    }

    pub fn last_server_date_ms(&self) -> Option<u64> {
        let v = self.last_server_date_ms.load(Ordering::SeqCst);
        if v == 0 {
            None
        } else {
            Some(v)
        }
    }

    pub fn flush_budget(&self) -> Result<()> {
        let mut b = self.budget.lock().unwrap_or_else(|e| e.into_inner());
        b.save(self.now_s())
    }

    pub fn quota_snapshot(&self) -> Result<QuotaSnapshot> {
        let mut b = self.budget.lock().unwrap_or_else(|e| e.into_inner());
        b.snapshot(self.now_s())
    }

    pub fn base_url_normalized(&self) -> String {
        self.base_url.as_str().to_string()
    }

    pub fn clear_backoff(&self) -> Result<()> {
        let mut b = self.budget.lock().unwrap_or_else(|e| e.into_inner());
        b.clear_backoff()
    }

    pub fn invalidate_mkcol_cache(&self) {
        self.known_dirs.lock().unwrap_or_else(|e| e.into_inner()).clear();
    }

    fn now_s(&self) -> u64 {
        self.clock.now_ms() / 1000
    }

    fn dynamic_timeout(&self, payload_bytes: usize) -> Duration {
        let transfer_secs = if self.config.min_throughput_bps > 0 {
            (payload_bytes as u64).div_ceil(self.config.min_throughput_bps)
        } else {
            0
        };
        let total = self
            .config
            .base_timeout_secs
            .saturating_add(transfer_secs)
            .min(3600);
        Duration::from_secs(total)
    }

    fn resolve_url(&self, rel_path: &str, trailing_slash: bool) -> Result<String> {
        validate_remote_path(rel_path)?;
        let trimmed = rel_path.trim_start_matches('/').trim_end_matches('/');
        let mut u = self.base_url.clone();
        if !trimmed.is_empty() {
            let mut path = u.path().to_string();
            if !path.ends_with('/') {
                path.push('/');
            }
            path.push_str(trimmed);
            if trailing_slash {
                path.push('/');
            }
            u.set_path(&path);
        }
        Ok(u.to_string())
    }

    fn capture_server_date(&self, resp: &ureq::Response) {
        if let Some(date_str) = resp.header("Date") {
            if let Ok(st) = httpdate::parse_http_date(date_str) {
                if let Ok(dur) = st.duration_since(UNIX_EPOCH) {
                    self.last_server_date_ms
                        .store(dur.as_millis() as u64, Ordering::SeqCst);
                }
            }
        }
    }

    fn parse_retry_after(&self, resp: &ureq::Response, default_secs: u64) -> u64 {
        if let Some(val) = resp.header("Retry-After") {
            let trimmed = val.trim();
            if let Ok(secs) = trimmed.parse::<u64>() {
                return secs.max(1);
            }
            if let Ok(st) = httpdate::parse_http_date(trimmed) {
                let target_s = st
                    .duration_since(UNIX_EPOCH)
                    .map(|d| d.as_secs())
                    .unwrap_or(0);
                let now_s = self.now_s();
                return target_s.saturating_sub(now_s).max(1);
            }
        }
        default_secs
    }

    fn send_with_retries(
        &self,
        method: &str,
        url: &str,
        extra_headers: &[(&str, &str)],
        body: Option<&[u8]>,
        timeout_size_hint: Option<usize>,
    ) -> Result<ureq::Response> {
        let payload_len = body.map(|b| b.len()).unwrap_or(0);
        let timeout = self.dynamic_timeout(payload_len.max(timeout_size_hint.unwrap_or(0)));

        let mut attempt: u32 = 0;
        loop {
            {
                let mut b = self.budget.lock().unwrap_or_else(|e| e.into_inner());
                b.check_and_consume(self.now_s(), payload_len as u64)?;
            }

            let mut req = self
                .agent
                .request(method, url)
                .timeout(timeout)
                .set("Authorization", &self.auth_header);
            for (k, v) in extra_headers {
                req = req.set(k, v);
            }

            let call_res = match body {
                Some(bytes) => req.send_bytes(bytes),
                None => req.call(),
            };

            match call_res {
                Ok(resp) => {
                    self.capture_server_date(&resp);
                    let status = resp.status();
                    if (300..400).contains(&status) {
                        return Err(SyncError::RedirectBlocked {
                            status,
                            location: resp.header("Location").map(|s| s.to_string()),
                        });
                    }
                    return Ok(resp);
                }
                Err(ureq::Error::Status(status, resp)) => {
                    self.capture_server_date(&resp);
                    if (300..400).contains(&status) {
                        return Err(SyncError::RedirectBlocked {
                            status,
                            location: resp.header("Location").map(|s| s.to_string()),
                        });
                    }
                    if status == 401 || status == 403 {
                        return Err(SyncError::AuthFailed(status));
                    }
                    if status == 429 {
                        let wait = self.parse_retry_after(&resp, 60);
                        {
                            let mut b = self.budget.lock().unwrap_or_else(|e| e.into_inner());
                            b.record_backoff(self.now_s(), wait, format!("HTTP 429 ({wait}s)"))?;
                        }
                        return Err(SyncError::RateLimited {
                            status,
                            retry_after_secs: wait,
                        });
                    }
                    if status == 503 {
                        let ra = resp.header("Retry-After").map(|_| self.parse_retry_after(&resp, 30));
                        if let Some(wait) = ra {
                            if wait > self.config.short_503_threshold_secs {
                                let mut b = self.budget.lock().unwrap_or_else(|e| e.into_inner());
                                b.record_backoff(
                                    self.now_s(),
                                    wait,
                                    format!("HTTP 503 long Retry-After ({wait}s)"),
                                )?;
                                return Err(SyncError::ServerUnavailable {
                                    status,
                                    retry_after_secs: Some(wait),
                                });
                            }
                        }
                        if attempt < self.config.max_retries {
                            attempt += 1;
                            self.sleep_jitter(attempt, ra);
                            continue;
                        }
                        return Err(SyncError::ServerUnavailable {
                            status,
                            retry_after_secs: ra,
                        });
                    }
                    if matches!(status, 500 | 502 | 504) {
                        if attempt < self.config.max_retries {
                            attempt += 1;
                            self.sleep_jitter(attempt, None);
                            continue;
                        }
                        return Err(SyncError::Http {
                            status,
                            message: format!("{method} {url} failed after retries"),
                        });
                    }
                    // Non-retryable 4xx (including 404, 405, 409, 412, 507): return response for caller handling or error.
                    return Ok(resp);
                }
                Err(ureq::Error::Transport(t)) => {
                    // Fail immediately on offline / connection-refused / DNS without burning retry slots!
                    let kind = t.kind();
                    let msg = t.to_string();
                    let is_offline = matches!(
                        kind,
                        ureq::ErrorKind::Dns | ureq::ErrorKind::ConnectionFailed
                    ) || msg.contains("Connection refused")
                        || msg.contains("Network is unreachable")
                        || msg.contains("No route to host")
                        || msg.contains("Host is unreachable");
                    if is_offline {
                        return Err(SyncError::Offline(msg));
                    }
                    let is_transient = matches!(kind, ureq::ErrorKind::Io)
                        || msg.contains("Connection reset")
                        || msg.contains("Broken pipe")
                        || msg.contains("Timed out")
                        || msg.contains("timed out")
                        || msg.contains("UnexpectedEof")
                        || msg.contains("unexpected eof");
                    if is_transient && attempt < self.config.max_retries {
                        attempt += 1;
                        self.sleep_jitter(attempt, None);
                        continue;
                    }
                    return Err(SyncError::Integrity(format!("transport error: {msg}")));
                }
            }
        }
    }

    fn sleep_jitter(&self, attempt: u32, hint_secs: Option<u64>) {
        let base_ms = if let Some(s) = hint_secs {
            (s * 1000).min(2000) // keep test/short 503 waits bounded during transient retries
        } else {
            self.config
                .retry_base_ms
                .saturating_mul(1u64 << attempt.min(5))
        };
        let jitter: u64 = rand::thread_rng().gen_range(0..=(base_ms / 2).max(1));
        thread::sleep(Duration::from_millis(base_ms + jitter));
    }

    /// Ensure remote directory hierarchy exists via `MKCOL` (trailing slash, cached).
    /// Invalidates stale `known_dirs` and retries once from the root if a cached parent returns 404/409.
    pub fn ensure_dir(&self, rel_dir: &str) -> Result<()> {
        let trimmed = rel_dir.trim_start_matches('/').trim_end_matches('/');
        if trimmed.is_empty() {
            return Ok(());
        }
        validate_remote_path(trimmed)?;

        for retry in 0..2 {
            let mut acc = String::new();
            let mut skipped_cached = false;
            let mut need_retry = false;
            for seg in trimmed.split('/') {
                if !acc.is_empty() {
                    acc.push('/');
                }
                acc.push_str(seg);
                if self
                    .known_dirs
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .contains(&acc)
                {
                    skipped_cached = true;
                    continue;
                }
                let url = self.resolve_url(&acc, true)?;
                self.counters.mkcol.fetch_add(1, Ordering::SeqCst);
                let resp = self.send_with_retries("MKCOL", &url, &[], None, None)?;
                let status = resp.status();
                // 201 Created, 405 Method Not Allowed (already exists), 200/204 OK.
                if matches!(status, 200 | 201 | 204 | 405) {
                    self.known_dirs
                        .lock()
                        .unwrap_or_else(|e| e.into_inner())
                        .insert(acc.clone());
                } else if matches!(status, 404 | 409) && skipped_cached && retry == 0 {
                    // A cached parent directory disappeared remotely; clear cache and rebuild once.
                    self.known_dirs
                        .lock()
                        .unwrap_or_else(|e| e.into_inner())
                        .clear();
                    need_retry = true;
                    break;
                } else {
                    return Err(SyncError::Http {
                        status,
                        message: format!("MKCOL {acc}/ failed"),
                    });
                }
            }
            if !need_retry {
                return Ok(());
            }
        }
        Ok(())
    }

    /// `PROPFIND` Depth 0 on a remote directory (always sends trailing slash).
    /// Returns `(status, Option<Vec<PropEntry>>)` where `404` maps to `(404, None)`.
    pub fn propfind_depth_0(&self, rel_dir: &str) -> Result<(u16, Option<Vec<PropEntry>>)> {
        let url = self.resolve_url(rel_dir, true)?;
        self.counters.propfind.fetch_add(1, Ordering::SeqCst);
        let resp = self.send_with_retries(
            "PROPFIND",
            &url,
            &[
                ("Depth", "0"),
                ("Content-Type", "application/xml; charset=utf-8"),
            ],
            Some(PROPFIND_BODY.as_bytes()),
            None,
        )?;
        let status = resp.status();
        if status == 404 {
            return Ok((404, None));
        }
        if status != 207 && status != 200 {
            return Err(SyncError::Http {
                status,
                message: format!("PROPFIND Depth:0 {rel_dir} returned {status}"),
            });
        }
        let body = read_full_body(resp)?;
        let parsed_url = Url::parse(&url).map_err(|e| SyncError::Config(e.to_string()))?;
        let entries = parse_multistatus(&body, parsed_url.path())?;
        Ok((status, Some(entries)))
    }

    /// Lightweight connectivity and credential check against the configured vault root.
    pub fn test_connection(&self) -> Result<ConnectionCheck> {
        let (status, entries) = self.propfind_depth_0("")?;
        Ok(ConnectionCheck {
            ok: true,
            root_exists: entries.is_some(),
            status,
            server_date_ms: self.last_server_date_ms(),
        })
    }

    /// `PROPFIND` Depth 1 on a remote directory (always sends trailing slash).
    /// Returns `Ok(None)` if the directory does not exist (404).
    pub fn propfind(&self, rel_dir: &str) -> Result<Option<Vec<PropEntry>>> {
        let url = self.resolve_url(rel_dir, true)?;
        self.counters.propfind.fetch_add(1, Ordering::SeqCst);
        let resp = self.send_with_retries(
            "PROPFIND",
            &url,
            &[
                ("Depth", "1"),
                ("Content-Type", "application/xml; charset=utf-8"),
            ],
            Some(PROPFIND_BODY.as_bytes()),
            None,
        )?;
        let status = resp.status();
        if status == 404 {
            return Ok(None);
        }
        if status != 207 && status != 200 {
            return Err(SyncError::Http {
                status,
                message: format!("PROPFIND {rel_dir} returned {status}"),
            });
        }
        let body = read_full_body(resp)?;
        let parsed_url = Url::parse(&url).map_err(|e| SyncError::Config(e.to_string()))?;
        let entries = parse_multistatus(&body, parsed_url.path())?;
        Ok(Some(entries))
    }

    /// `GET` a remote file. Returns `Ok(None)` on 404.
    /// Fails closed on truncated body (`Content-Length` mismatch or unexpected EOF).
    pub fn get(&self, rel_path: &str) -> Result<Option<(Vec<u8>, Option<String>)>> {
        self.get_with_size_hint(rel_path, None)
    }

    /// `GET` a remote file with an optional expected byte size hint for dynamic timeout scaling,
    /// charging downloaded bytes against the per-account daily byte budget.
    pub fn get_with_size_hint(
        &self,
        rel_path: &str,
        expected_bytes: Option<usize>,
    ) -> Result<Option<(Vec<u8>, Option<String>)>> {
        let url = self.resolve_url(rel_path, false)?;
        self.counters.get.fetch_add(1, Ordering::SeqCst);
        if rel_path.starts_with("objects/") {
            self.counters.object_get.fetch_add(1, Ordering::SeqCst);
        } else if rel_path == "library.json" {
            self.counters.library_get.fetch_add(1, Ordering::SeqCst);
        }
        let resp = self.send_with_retries("GET", &url, &[], None, expected_bytes)?;
        let status = resp.status();
        if status == 404 {
            return Ok(None);
        }
        if status != 200 {
            return Err(SyncError::Http {
                status,
                message: format!("GET {rel_path} returned {status}"),
            });
        }
        let etag = resp.header("ETag").map(|s| s.to_string());
        let bytes = read_full_body(resp)?;
        {
            let mut b = self.budget.lock().unwrap_or_else(|e| e.into_inner());
            b.charge_downloaded_bytes(self.now_s(), bytes.len() as u64)?;
        }
        Ok(Some((bytes, etag)))
    }

    /// `HEAD` a remote file. Returns `Ok(None)` on 404.
    pub fn head(&self, rel_path: &str) -> Result<Option<PropEntry>> {
        let url = self.resolve_url(rel_path, false)?;
        self.counters.head.fetch_add(1, Ordering::SeqCst);
        let resp = self.send_with_retries("HEAD", &url, &[], None, None)?;
        let status = resp.status();
        if status == 404 {
            return Ok(None);
        }
        if status != 200 && status != 204 {
            return Err(SyncError::Http {
                status,
                message: format!("HEAD {rel_path} returned {status}"),
            });
        }
        let etag = resp.header("ETag").map(|s| s.to_string());
        let content_length = resp
            .header("Content-Length")
            .and_then(|s| s.trim().parse::<u64>().ok());
        let last_modified_ms = resp.header("Last-Modified").and_then(parse_http_date_ms);
        let name = rel_path.rsplit('/').next().unwrap_or(rel_path).to_string();
        Ok(Some(PropEntry {
            name,
            href: rel_path.to_string(),
            is_dir: false,
            etag,
            last_modified_ms,
            content_length,
        }))
    }

    /// `PUT` a remote file. Automatically ensures parent dirs and invalidates MKCOL cache
    /// + retries once if the server returns 404 or 409 (e.g. parent dir was deleted remotely).
    pub fn put(&self, rel_path: &str, bytes: &[u8], content_type: &str) -> Result<Option<String>> {
        let parent = rel_path
            .rsplit_once('/')
            .map(|(p, _)| p)
            .unwrap_or("");
        if !parent.is_empty() {
            self.ensure_dir(parent)?;
        }

        let url = self.resolve_url(rel_path, false)?;
        let mut retried_mkcol = false;
        loop {
            self.counters.put.fetch_add(1, Ordering::SeqCst);
            if rel_path.starts_with("objects/") {
                self.counters.object_put.fetch_add(1, Ordering::SeqCst);
            }
            let resp = self.send_with_retries(
                "PUT",
                &url,
                &[("Content-Type", content_type)],
                Some(bytes),
                None,
            )?;
            let status = resp.status();
            if matches!(status, 200 | 201 | 204) {
                return Ok(resp.header("ETag").map(|s| s.to_string()));
            }
            if matches!(status, 404 | 409) && !retried_mkcol {
                if !parent.is_empty() {
                    // Stale MKCOL cache! Invalidate, recreate parent hierarchy, and retry once.
                    self.invalidate_mkcol_cache();
                    self.ensure_dir(parent)?;
                    retried_mkcol = true;
                    continue;
                } else {
                    // Vault root itself may not exist yet: try MKCOL on base_url once.
                    let root_url = self.resolve_url("", true)?;
                    self.counters.mkcol.fetch_add(1, Ordering::SeqCst);
                    let mk_resp = self.send_with_retries("MKCOL", &root_url, &[], None, None)?;
                    if matches!(mk_resp.status(), 200 | 201 | 204 | 405) {
                        retried_mkcol = true;
                        continue;
                    }
                }
            }
            return Err(SyncError::Http {
                status,
                message: format!("PUT {rel_path} returned {status}"),
            });
        }
    }

    /// `DELETE` a remote file (treats 404 as idempotent success).
    pub fn delete(&self, rel_path: &str) -> Result<()> {
        let url = self.resolve_url(rel_path, false)?;
        self.counters.delete.fetch_add(1, Ordering::SeqCst);
        let resp = self.send_with_retries("DELETE", &url, &[], None, None)?;
        let status = resp.status();
        if matches!(status, 200 | 204 | 404) {
            Ok(())
        } else {
            Err(SyncError::Http {
                status,
                message: format!("DELETE {rel_path} returned {status}"),
            })
        }
    }
}

/// Read full response body and fail closed if `Content-Length` does not match received bytes.
fn read_full_body(resp: ureq::Response) -> Result<Vec<u8>> {
    let expected_len = resp
        .header("Content-Length")
        .and_then(|s| s.trim().parse::<usize>().ok());
    let mut reader = resp.into_reader();
    let mut buf = Vec::with_capacity(expected_len.unwrap_or(0).min(16 * 1024 * 1024));
    reader
        .read_to_end(&mut buf)
        .map_err(|e| SyncError::Integrity(format!("truncated or interrupted response body: {e}")))?;
    if let Some(expected) = expected_len {
        if buf.len() != expected {
            return Err(SyncError::Integrity(format!(
                "truncated GET body: expected {expected} bytes, got {}",
                buf.len()
            )));
        }
    }
    Ok(buf)
}

fn parse_http_date_ms(s: &str) -> Option<u64> {
    let st: SystemTime = httpdate::parse_http_date(s.trim()).ok()?;
    st.duration_since(UNIX_EPOCH).ok().map(|d| d.as_millis() as u64)
}

fn local_name(name: &[u8]) -> &[u8] {
    match name.iter().rposition(|&b| b == b':') {
        Some(idx) => &name[idx + 1..],
        None => name,
    }
}

fn parse_http_status_code(status_line: &str) -> Option<u16> {
    // e.g. "HTTP/1.1 200 OK" or "HTTP/1.1 404 Not Found"
    let mut parts = status_line.split_whitespace();
    let _proto = parts.next()?;
    parts.next()?.parse::<u16>().ok()
}

/// Namespace-aware, fail-closed WebDAV `multistatus` XML parser.
/// - Tolerates 404 inside `<propstat>` for optional properties.
/// - Rejects 403, 507, 500, etc. inside `<propstat>` or `<response>`.
/// - Rejects truncated XML, non-`multistatus` root, and empty `<href>`.
pub fn parse_multistatus(xml_bytes: &[u8], request_dir_path: &str) -> Result<Vec<PropEntry>> {
    let mut reader = Reader::from_reader(xml_bytes);
    reader.config_mut().trim_text(true);

    let mut buf = Vec::new();
    let mut saw_multistatus_start = false;
    let mut saw_multistatus_end = false;

    let mut in_response = false;
    let mut in_propstat = false;
    let mut in_prop = false;
    let mut in_resourcetype = false;

    let mut cur_href: Option<String> = None;
    let mut cur_is_dir = false;
    let mut cur_etag: Option<String> = None;
    let mut cur_last_mod: Option<u64> = None;
    let mut cur_len: Option<u64> = None;

    let mut propstat_status: Option<u16> = None;
    let mut propstat_is_dir = false;
    let mut propstat_etag: Option<String> = None;
    let mut propstat_last_mod: Option<u64> = None;
    let mut propstat_len: Option<u64> = None;

    let mut text_target: Option<&'static str> = None;
    let mut text_accum = String::new();

    let mut entries = Vec::new();
    let decoded_req_dir = percent_decode(request_dir_path)?;
    let norm_req_dir = decoded_req_dir.trim_end_matches('/');

    loop {
        match reader.read_event_into(&mut buf) {
            Ok(Event::Start(e)) => {
                let qn = e.name();
                let ln = local_name(qn.as_ref());
                match ln {
                    b"multistatus" => {
                        saw_multistatus_start = true;
                    }
                    b"response" if saw_multistatus_start => {
                        in_response = true;
                        cur_href = None;
                        cur_is_dir = false;
                        cur_etag = None;
                        cur_last_mod = None;
                        cur_len = None;
                    }
                    b"href" if in_response && !in_propstat => {
                        text_target = Some("href");
                        text_accum.clear();
                    }
                    b"propstat" if in_response => {
                        in_propstat = true;
                        propstat_status = None;
                        propstat_is_dir = false;
                        propstat_etag = None;
                        propstat_last_mod = None;
                        propstat_len = None;
                    }
                    b"prop" if in_propstat => {
                        in_prop = true;
                    }
                    b"resourcetype" if in_prop => {
                        in_resourcetype = true;
                    }
                    b"collection" if in_resourcetype => {
                        propstat_is_dir = true;
                    }
                    b"getetag" if in_prop => {
                        text_target = Some("etag");
                        text_accum.clear();
                    }
                    b"getlastmodified" if in_prop => {
                        text_target = Some("lastmod");
                        text_accum.clear();
                    }
                    b"getcontentlength" if in_prop => {
                        text_target = Some("len");
                        text_accum.clear();
                    }
                    b"status" if in_propstat || in_response => {
                        text_target = Some("status");
                        text_accum.clear();
                    }
                    _ => {}
                }
            }
            Ok(Event::Empty(e)) => {
                let qn = e.name();
                let ln = local_name(qn.as_ref());
                if ln == b"collection" && in_resourcetype {
                    propstat_is_dir = true;
                } else if ln == b"multistatus" {
                    saw_multistatus_start = true;
                    saw_multistatus_end = true;
                }
            }
            Ok(Event::Text(t)) => {
                if text_target.is_some() {
                    let s = t
                        .unescape()
                        .map_err(|e| SyncError::XmlParse(format!("XML unescape error: {e}")))?;
                    text_accum.push_str(&s);
                }
            }
            Ok(Event::CData(c)) => {
                if text_target.is_some() {
                    text_accum.push_str(&String::from_utf8_lossy(c.as_ref()));
                }
            }
            Ok(Event::End(e)) => {
                let qn = e.name();
                let ln = local_name(qn.as_ref());
                match ln {
                    b"href" if text_target == Some("href") => {
                        let href = text_accum.trim().to_string();
                        if href.is_empty() {
                            return Err(SyncError::XmlParse("empty <href> in multistatus".into()));
                        }
                        cur_href = Some(href);
                        text_target = None;
                    }
                    b"getetag" if text_target == Some("etag") => {
                        let v = text_accum.trim().to_string();
                        if !v.is_empty() {
                            propstat_etag = Some(v);
                        }
                        text_target = None;
                    }
                    b"getlastmodified" if text_target == Some("lastmod") => {
                        propstat_last_mod = parse_http_date_ms(&text_accum);
                        text_target = None;
                    }
                    b"getcontentlength" if text_target == Some("len") => {
                        propstat_len = text_accum.trim().parse::<u64>().ok();
                        text_target = None;
                    }
                    b"status" if text_target == Some("status") => {
                        let code = parse_http_status_code(&text_accum).ok_or_else(|| {
                            SyncError::XmlParse(format!("invalid <status>: {text_accum:?}"))
                        })?;
                        if in_propstat {
                            propstat_status = Some(code);
                        } else if code != 200 && code != 207 {
                            return Err(SyncError::XmlParse(format!(
                                "response-level error status {code} in multistatus"
                            )));
                        }
                        text_target = None;
                    }
                    b"resourcetype" => {
                        in_resourcetype = false;
                    }
                    b"prop" => {
                        in_prop = false;
                    }
                    b"propstat" => {
                        in_propstat = false;
                        match propstat_status {
                            Some(200) => {
                                if propstat_is_dir {
                                    cur_is_dir = true;
                                }
                                if propstat_etag.is_some() {
                                    cur_etag = propstat_etag.take();
                                }
                                if propstat_last_mod.is_some() {
                                    cur_last_mod = propstat_last_mod.take();
                                }
                                if propstat_len.is_some() {
                                    cur_len = propstat_len.take();
                                }
                            }
                            Some(404) => {
                                // Tolerate 404 on optional properties.
                            }
                            None => {
                                // Fail closed when <propstat> omits <status>.
                                return Err(SyncError::XmlParse(
                                    "<propstat> missing <status> in multistatus".into(),
                                ));
                            }
                            Some(code) => {
                                // Fail closed on 403, 507, 500, etc.!
                                return Err(SyncError::XmlParse(format!(
                                    "disallowed propstat status {code} in multistatus"
                                )));
                            }
                        }
                    }
                    b"response" => {
                        in_response = false;
                        let href = cur_href.take().ok_or_else(|| {
                            SyncError::XmlParse("<response> missing <href>".into())
                        })?;
                        let href_path = extract_href_path(&href)?;
                        let norm_href = href_path.trim_end_matches('/');
                        // Skip the queried directory itself.
                        if norm_href == norm_req_dir {
                            continue;
                        }
                        let name = norm_href
                            .rsplit('/')
                            .next()
                            .unwrap_or("")
                            .to_string();
                        if name.is_empty() {
                            return Err(SyncError::XmlParse(format!(
                                "could not extract entry name from href {href:?}"
                            )));
                        }
                        let is_dir = cur_is_dir || href_path.ends_with('/');
                        entries.push(PropEntry {
                            name,
                            href,
                            is_dir,
                            etag: cur_etag.take(),
                            last_modified_ms: cur_last_mod.take(),
                            content_length: cur_len.take(),
                        });
                    }
                    b"multistatus" => {
                        saw_multistatus_end = true;
                    }
                    _ => {}
                }
            }
            Ok(Event::Eof) => break,
            Err(e) => {
                return Err(SyncError::XmlParse(format!("malformed/truncated XML: {e}")));
            }
            _ => {}
        }
        buf.clear();
    }

    if !saw_multistatus_start || !saw_multistatus_end {
        return Err(SyncError::XmlParse(
            "incomplete or non-multistatus XML response".into(),
        ));
    }

    Ok(entries)
}

fn extract_href_path(href: &str) -> Result<String> {
    let raw_path = if href.starts_with("http://") || href.starts_with("https://") {
        let u = Url::parse(href)
            .map_err(|e| SyncError::XmlParse(format!("invalid absolute href {href:?}: {e}")))?;
        u.path().to_string()
    } else {
        let without_frag = href.split('#').next().unwrap_or(href);
        let without_query = without_frag.split('?').next().unwrap_or(without_frag);
        without_query.to_string()
    };
    // Basic percent-decoding for ASCII/UTF-8 paths.
    percent_decode(&raw_path)
}

fn percent_decode(s: &str) -> Result<String> {
    let bytes = s.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%' && i + 2 < bytes.len() {
            let h1 = (bytes[i + 1] as char).to_digit(16);
            let h2 = (bytes[i + 2] as char).to_digit(16);
            if let (Some(a), Some(b)) = (h1, h2) {
                out.push(((a << 4) | b) as u8);
                i += 3;
                continue;
            }
        }
        out.push(bytes[i]);
        i += 1;
    }
    String::from_utf8(out)
        .map_err(|e| SyncError::XmlParse(format!("invalid UTF-8 in href: {e}")))
}

/// Returns true if an ETag is strong and usable for exact equality caching.
/// Weak ETags (`W/...`) and absent ETags are NOT trusted for skipping head GETs.
pub fn is_strong_etag(etag: Option<&str>) -> bool {
    match etag {
        Some(e) => {
            let t = e.trim();
            !t.is_empty() && !t.starts_with("W/") && !t.starts_with("w/")
        }
        None => false,
    }
}
