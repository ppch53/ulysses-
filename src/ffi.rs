use crate::coordinator::{CoordinatorConfig, SyncCoordinator};
use crate::engine::{EditorBridge, EngineConfig, GcOptions, NoopEditorBridge, RefreshEvent, SyncEngine};
use crate::library::{
    is_hex32, GenericFolderAdapter, LibraryAdapter, UlyssesAdapterConfig, UlyssesBundleAdapter,
};
use crate::webdav::{WebDavClient, WebDavConfig};
use base64::engine::general_purpose::STANDARD as BASE64;
use base64::Engine;
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};
use std::ffi::{CStr, CString};
use std::os::raw::{c_char, c_int, c_void};
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::path::PathBuf;
use std::ptr;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;

/// Opaque FFI handle wrapping a `SyncCoordinator`.
pub struct JgySyncHandle {
    coordinator: SyncCoordinator,
}

/// Optional host-app editor callbacks for preventing live-edit overwrites and
/// delivering JSON-encoded `RefreshEvent` notifications.
///
/// All callbacks must be thread-safe. If `jgy_sync_create_with_callbacks` succeeds,
/// ownership of `context` transfers to the handle and `destroy_context` is called
/// when `jgy_sync_free` runs. On creation failure, `destroy_context` is NOT invoked.
#[repr(C)]
#[derive(Clone, Copy)]
pub struct JgyEditorCallbacks {
    pub context: *mut c_void,
    pub may_replace: Option<unsafe extern "C" fn(context: *mut c_void, doc_id: *const c_char, rel_path: *const c_char) -> c_int>,
    pub has_unsaved_changes: Option<unsafe extern "C" fn(context: *mut c_void, doc_id: *const c_char, rel_path: *const c_char) -> c_int>,
    pub on_refresh: Option<unsafe extern "C" fn(context: *mut c_void, event_json: *const c_char)>,
    pub destroy_context: Option<unsafe extern "C" fn(context: *mut c_void)>,
}

struct FfiEditorBridge {
    callbacks: JgyEditorCallbacks,
    armed: AtomicBool,
}

// Host guarantees callbacks and context are safe to invoke from sync worker threads.
unsafe impl Send for FfiEditorBridge {}
unsafe impl Sync for FfiEditorBridge {}

impl FfiEditorBridge {
    fn new(callbacks: JgyEditorCallbacks) -> Self {
        Self {
            callbacks,
            armed: AtomicBool::new(false),
        }
    }

    fn arm(&self) {
        self.armed.store(true, Ordering::SeqCst);
    }
}

impl Drop for FfiEditorBridge {
    fn drop(&mut self) {
        if self.armed.load(Ordering::SeqCst) {
            if let Some(destroy) = self.callbacks.destroy_context {
                unsafe {
                    destroy(self.callbacks.context);
                }
            }
        }
    }
}

impl EditorBridge for FfiEditorBridge {
    fn may_replace(&self, doc_id: &str, rel_path: &str) -> bool {
        let Some(cb) = self.callbacks.may_replace else {
            return true;
        };
        let Ok(c_doc) = CString::new(doc_id.replace('\0', " ")) else {
            return false;
        };
        let Ok(c_path) = CString::new(rel_path.replace('\0', " ")) else {
            return false;
        };
        unsafe { cb(self.callbacks.context, c_doc.as_ptr(), c_path.as_ptr()) != 0 }
    }

    fn has_unsaved_changes(&self, doc_id: &str, rel_path: &str) -> bool {
        let Some(cb) = self.callbacks.has_unsaved_changes else {
            return false;
        };
        let Ok(c_doc) = CString::new(doc_id.replace('\0', " ")) else {
            return true;
        };
        let Ok(c_path) = CString::new(rel_path.replace('\0', " ")) else {
            return true;
        };
        unsafe { cb(self.callbacks.context, c_doc.as_ptr(), c_path.as_ptr()) != 0 }
    }

    fn on_refresh(&self, event: RefreshEvent) {
        let Some(cb) = self.callbacks.on_refresh else {
            return;
        };
        if let Ok(json) = serde_json::to_string(&event) {
            if let Ok(c_json) = CString::new(json.replace('\0', " ")) {
                unsafe {
                    cb(self.callbacks.context, c_json.as_ptr());
                }
            }
        }
    }
}

#[derive(Debug, Deserialize)]
struct FfiConfig {
    base_url: String,
    username: String,
    password: String,
    library_root: String,
    state_dir: String,
    quota_dir: String,
    /// `"ulysses"` (default) or `"generic"`.
    #[serde(default = "default_adapter")]
    adapter: String,
    #[serde(default)]
    allow_insecure_localhost: bool,
    #[serde(default)]
    allow_direct_delete: bool,
    #[serde(default)]
    device_name: String,
    #[serde(default)]
    authorized_projects: Vec<String>,
    #[serde(default)]
    strict_ulysses_layout: bool,
    #[serde(default)]
    require_empty_local_on_join: bool,
    #[serde(default)]
    max_requests_per_30m: Option<u32>,
    #[serde(default)]
    max_bytes_per_day: Option<u64>,
    #[serde(default)]
    base_poll_interval_secs: Option<u64>,
    #[serde(default)]
    max_backoff_secs: Option<u64>,
}

#[derive(Debug, Serialize)]
struct FfiVersionSnapshot {
    info: crate::protocol::VersionInfo,
    snapshot: Option<crate::protocol::DocSnapshot>,
    /// Map of inner relative path -> base64-encoded raw bytes.
    files_base64: BTreeMap<String, String>,
}

fn default_adapter() -> String {
    "ulysses".into()
}

fn clear_err(err_out: *mut *mut c_char) {
    if !err_out.is_null() {
        unsafe {
            *err_out = ptr::null_mut();
        }
    }
}

fn set_err(err_out: *mut *mut c_char, msg: impl AsRef<str>) {
    if !err_out.is_null() {
        let clean = msg.as_ref().replace('\0', " ");
        if let Ok(cs) = CString::new(clean) {
            unsafe {
                *err_out = cs.into_raw();
            }
        }
    }
}

fn to_c_string(s: String) -> *mut c_char {
    let clean = s.replace('\0', " ");
    CString::new(clean)
        .map(|cs| cs.into_raw())
        .unwrap_or(ptr::null_mut())
}

fn to_json_c_string<T: Serialize>(value: &T, err_out: *mut *mut c_char) -> *mut c_char {
    match serde_json::to_string(value) {
        Ok(json) => to_c_string(json),
        Err(e) => {
            set_err(err_out, e.to_string());
            ptr::null_mut()
        }
    }
}

unsafe fn read_c_str<'a>(p: *const c_char) -> Result<&'a str, String> {
    if p.is_null() {
        return Err("null C string pointer".into());
    }
    CStr::from_ptr(p)
        .to_str()
        .map_err(|e| format!("invalid UTF-8 C string: {e}"))
}

unsafe fn create_impl(
    config_json: *const c_char,
    callbacks: *const JgyEditorCallbacks,
    err_out: *mut *mut c_char,
) -> *mut JgySyncHandle {
    let raw = match read_c_str(config_json) {
        Ok(s) => s,
        Err(e) => {
            set_err(err_out, e);
            return ptr::null_mut();
        }
    };
    let cfg: FfiConfig = match serde_json::from_str(raw) {
        Ok(c) => c,
        Err(e) => {
            set_err(err_out, format!("invalid config JSON: {e}"));
            return ptr::null_mut();
        }
    };

    let mut dav_cfg = WebDavConfig::new(
        cfg.base_url,
        cfg.username,
        cfg.password,
        PathBuf::from(&cfg.quota_dir),
    );
    dav_cfg.allow_insecure_localhost = cfg.allow_insecure_localhost;
    if let Some(max_req) = cfg.max_requests_per_30m {
        dav_cfg.max_requests_per_30m = max_req.max(1);
    }
    if let Some(max_bytes) = cfg.max_bytes_per_day {
        dav_cfg.max_bytes_per_day = max_bytes.max(1);
    }

    let client = match WebDavClient::new(dav_cfg) {
        Ok(c) => Arc::new(c),
        Err(e) => {
            set_err(err_out, e.to_string());
            return ptr::null_mut();
        }
    };

    let mut authorized_projects = BTreeSet::new();
    for pid in &cfg.authorized_projects {
        if !is_hex32(pid) {
            set_err(
                err_out,
                format!("invalid authorized_projects id {pid:?}: expected 32-char lowercase hex"),
            );
            return ptr::null_mut();
        }
        authorized_projects.insert(pid.clone());
    }

    let state_dir = PathBuf::from(&cfg.state_dir);
    let adapter: Arc<dyn LibraryAdapter> = match cfg.adapter.to_ascii_lowercase().as_str() {
        "generic" | "generic-folder" => match GenericFolderAdapter::new(&state_dir) {
            Ok(a) => Arc::new(a),
            Err(e) => {
                set_err(err_out, e.to_string());
                return ptr::null_mut();
            }
        },
        "ulysses" | "ulysses-bundle" => Arc::new(UlyssesBundleAdapter::with_config(
            UlyssesAdapterConfig {
                authorized_projects,
                strict_layout: cfg.strict_ulysses_layout,
                device_label: cfg.device_name.clone(),
                ..UlyssesAdapterConfig::default()
            },
        )),
        other => {
            set_err(
                err_out,
                format!("unknown adapter {other:?}: expected \"ulysses\" or \"generic\""),
            );
            return ptr::null_mut();
        }
    };

    let mut eng_cfg = EngineConfig::new(PathBuf::from(&cfg.library_root), state_dir);
    eng_cfg.allow_direct_delete = cfg.allow_direct_delete;
    eng_cfg.device_name = cfg.device_name;
    eng_cfg.require_empty_local_on_join = cfg.require_empty_local_on_join;

    let ffi_bridge_opt = if callbacks.is_null() {
        None
    } else {
        Some(Arc::new(FfiEditorBridge::new(*callbacks)))
    };
    let editor: Arc<dyn EditorBridge> = match &ffi_bridge_opt {
        Some(b) => Arc::clone(b) as Arc<dyn EditorBridge>,
        None => Arc::new(NoopEditorBridge),
    };

    let engine = match SyncEngine::open(eng_cfg, client, adapter, editor) {
        Ok(e) => e,
        Err(e) => {
            set_err(err_out, e.to_string());
            return ptr::null_mut();
        }
    };

    if let Some(ref b) = ffi_bridge_opt {
        b.arm();
    }

    let mut coord_cfg = CoordinatorConfig::new(PathBuf::from(&cfg.library_root));
    if let Some(secs) = cfg.base_poll_interval_secs {
        coord_cfg.base_poll_interval = Duration::from_secs(secs.max(1));
    }
    if let Some(secs) = cfg.max_backoff_secs {
        coord_cfg.max_backoff = Duration::from_secs(secs.max(1));
    }
    let coordinator = SyncCoordinator::new(coord_cfg, engine);
    Box::into_raw(Box::new(JgySyncHandle { coordinator }))
}

/// Create a new sync handle from a JSON configuration string (no editor callbacks).
/// Returns NULL on error and populates `err_out` (free with `jgy_string_free`).
///
/// # Safety
/// - `config_json` must be a valid, NUL-terminated UTF-8 C string for the duration of the call.
/// - `err_out`, if non-null, must point to writable storage for a `*mut c_char`; any non-null
///   string written there must be released with `jgy_string_free`.
/// - The returned handle must eventually be released once with `jgy_sync_free`.
#[no_mangle]
pub unsafe extern "C" fn jgy_sync_create(
    config_json: *const c_char,
    err_out: *mut *mut c_char,
) -> *mut JgySyncHandle {
    clear_err(err_out);
    match catch_unwind(AssertUnwindSafe(|| {
        create_impl(config_json, ptr::null(), err_out)
    })) {
        Ok(ptr) => ptr,
        Err(_) => {
            set_err(err_out, "internal panic in jgy_sync_create");
            ptr::null_mut()
        }
    }
}

/// Create a new sync handle with optional `JgyEditorCallbacks` for live editor protection
/// and JSON `RefreshEvent` notifications.
/// Returns NULL on error and populates `err_out` (free with `jgy_string_free`).
///
/// # Safety
/// - `config_json` must be a valid, NUL-terminated UTF-8 C string for the duration of the call.
/// - `callbacks`, if non-null, must point to a valid `JgyEditorCallbacks` whose function pointers
///   are thread-safe and whose `context` remains valid until `destroy_context` runs during
///   `jgy_sync_free` (or if creation fails, until `jgy_sync_create_with_callbacks` returns).
/// - `err_out`, if non-null, must point to writable storage for a `*mut c_char`; any non-null
///   string written there must be released with `jgy_string_free`.
/// - The returned handle must eventually be released once with `jgy_sync_free`.
#[no_mangle]
pub unsafe extern "C" fn jgy_sync_create_with_callbacks(
    config_json: *const c_char,
    callbacks: *const JgyEditorCallbacks,
    err_out: *mut *mut c_char,
) -> *mut JgySyncHandle {
    clear_err(err_out);
    match catch_unwind(AssertUnwindSafe(|| {
        create_impl(config_json, callbacks, err_out)
    })) {
        Ok(ptr) => ptr,
        Err(_) => {
            set_err(err_out, "internal panic in jgy_sync_create_with_callbacks");
            ptr::null_mut()
        }
    }
}

/// Run one sync cycle (with mid-round follow-up if local edits or extra sibling tips exist).
/// Returns JSON array of `SyncRoundReport` (free with `jgy_string_free`).
///
/// # Safety
/// - `handle` must be null or a live pointer returned by `jgy_sync_create` /
///   `jgy_sync_create_with_callbacks` that has not yet been freed.
/// - `err_out`, if non-null, must point to writable storage for a `*mut c_char`.
/// - Any non-null returned string or error string must be freed with `jgy_string_free`.
#[no_mangle]
pub unsafe extern "C" fn jgy_sync_run_once(
    handle: *mut JgySyncHandle,
    err_out: *mut *mut c_char,
) -> *mut c_char {
    clear_err(err_out);
    match catch_unwind(AssertUnwindSafe(|| {
        if handle.is_null() {
            set_err(err_out, "null JgySyncHandle");
            return ptr::null_mut();
        }
        let h = &*handle;
        match h.coordinator.sync_now() {
            Ok(outcome) => to_json_c_string(&outcome.reports, err_out),
            Err(e) => {
                set_err(err_out, e.to_string());
                ptr::null_mut()
            }
        }
    })) {
        Ok(ptr) => ptr,
        Err(_) => {
            set_err(err_out, "internal panic in jgy_sync_run_once");
            ptr::null_mut()
        }
    }
}

/// Mark that a local file change occurred (safe to call from FSEvents / editor delegate).
///
/// # Safety
/// - `handle` must be null or a live pointer returned by `jgy_sync_create` /
///   `jgy_sync_create_with_callbacks` that has not yet been freed.
#[no_mangle]
pub unsafe extern "C" fn jgy_sync_notify_local_change(handle: *mut JgySyncHandle) {
    let _ = catch_unwind(AssertUnwindSafe(|| {
        if !handle.is_null() {
            (*handle).coordinator.notify_local_change();
        }
    }));
}

/// Flush pending local changes when the app resigns active or enters background.
///
/// # Safety
/// - `handle` must be null or a live pointer returned by `jgy_sync_create` /
///   `jgy_sync_create_with_callbacks` that has not yet been freed.
/// - `err_out`, if non-null, must point to writable storage for a `*mut c_char`.
/// - Any non-null returned string or error string must be freed with `jgy_string_free`.
#[no_mangle]
pub unsafe extern "C" fn jgy_sync_on_background(
    handle: *mut JgySyncHandle,
    err_out: *mut *mut c_char,
) -> *mut c_char {
    clear_err(err_out);
    match catch_unwind(AssertUnwindSafe(|| {
        if handle.is_null() {
            set_err(err_out, "null JgySyncHandle");
            return ptr::null_mut();
        }
        let h = &*handle;
        match h.coordinator.on_background_or_resign() {
            Ok(outcome) => to_json_c_string(&outcome.reports, err_out),
            Err(e) => {
                set_err(err_out, e.to_string());
                ptr::null_mut()
            }
        }
    })) {
        Ok(ptr) => ptr,
        Err(_) => {
            set_err(err_out, "internal panic in jgy_sync_on_background");
            ptr::null_mut()
        }
    }
}

/// Reset backoff and sync immediately when network connectivity returns.
///
/// # Safety
/// - `handle` must be null or a live pointer returned by `jgy_sync_create` /
///   `jgy_sync_create_with_callbacks` that has not yet been freed.
/// - `err_out`, if non-null, must point to writable storage for a `*mut c_char`.
/// - Any non-null returned string or error string must be freed with `jgy_string_free`.
#[no_mangle]
pub unsafe extern "C" fn jgy_sync_on_network_restored(
    handle: *mut JgySyncHandle,
    err_out: *mut *mut c_char,
) -> *mut c_char {
    clear_err(err_out);
    match catch_unwind(AssertUnwindSafe(|| {
        if handle.is_null() {
            set_err(err_out, "null JgySyncHandle");
            return ptr::null_mut();
        }
        let h = &*handle;
        match h.coordinator.on_network_restored() {
            Ok(outcome) => to_json_c_string(&outcome.reports, err_out),
            Err(e) => {
                set_err(err_out, e.to_string());
                ptr::null_mut()
            }
        }
    })) {
        Ok(ptr) => ptr,
        Err(_) => {
            set_err(err_out, "internal panic in jgy_sync_on_network_restored");
            ptr::null_mut()
        }
    }
}

/// Reset backoff and sync immediately when the app returns to foreground or device wakes.
///
/// # Safety
/// - `handle` must be null or a live pointer returned by `jgy_sync_create` /
///   `jgy_sync_create_with_callbacks` that has not yet been freed.
/// - `err_out`, if non-null, must point to writable storage for a `*mut c_char`.
/// - Any non-null returned string or error string must be freed with `jgy_string_free`.
#[no_mangle]
pub unsafe extern "C" fn jgy_sync_on_wake(
    handle: *mut JgySyncHandle,
    err_out: *mut *mut c_char,
) -> *mut c_char {
    clear_err(err_out);
    match catch_unwind(AssertUnwindSafe(|| {
        if handle.is_null() {
            set_err(err_out, "null JgySyncHandle");
            return ptr::null_mut();
        }
        let h = &*handle;
        match h.coordinator.on_wake() {
            Ok(outcome) => to_json_c_string(&outcome.reports, err_out),
            Err(e) => {
                set_err(err_out, e.to_string());
                ptr::null_mut()
            }
        }
    })) {
        Ok(ptr) => ptr,
        Err(_) => {
            set_err(err_out, "internal panic in jgy_sync_on_wake");
            ptr::null_mut()
        }
    }
}

/// Test WebDAV connectivity and credentials (`PROPFIND Depth: 0`). Returns JSON `ConnectionCheck`.
///
/// # Safety
/// - `handle` must be null or a live pointer returned by `jgy_sync_create` /
///   `jgy_sync_create_with_callbacks` that has not yet been freed.
/// - `err_out`, if non-null, must point to writable storage for a `*mut c_char`.
/// - Any non-null returned string or error string must be freed with `jgy_string_free`.
#[no_mangle]
pub unsafe extern "C" fn jgy_sync_test_connection(
    handle: *mut JgySyncHandle,
    err_out: *mut *mut c_char,
) -> *mut c_char {
    clear_err(err_out);
    match catch_unwind(AssertUnwindSafe(|| {
        if handle.is_null() {
            set_err(err_out, "null JgySyncHandle");
            return ptr::null_mut();
        }
        let h = &*handle;
        match h.coordinator.test_connection() {
            Ok(check) => to_json_c_string(&check, err_out),
            Err(e) => {
                set_err(err_out, e.to_string());
                ptr::null_mut()
            }
        }
    })) {
        Ok(ptr) => ptr,
        Err(_) => {
            set_err(err_out, "internal panic in jgy_sync_test_connection");
            ptr::null_mut()
        }
    }
}

/// Inspect the remote WebDAV vault root without mutating local or remote state. Returns JSON `VaultProbe`.
///
/// # Safety
/// - `handle` must be null or a live pointer returned by `jgy_sync_create` /
///   `jgy_sync_create_with_callbacks` that has not yet been freed.
/// - `err_out`, if non-null, must point to writable storage for a `*mut c_char`.
/// - Any non-null returned string or error string must be freed with `jgy_string_free`.
#[no_mangle]
pub unsafe extern "C" fn jgy_sync_probe_remote_vault(
    handle: *mut JgySyncHandle,
    err_out: *mut *mut c_char,
) -> *mut c_char {
    clear_err(err_out);
    match catch_unwind(AssertUnwindSafe(|| {
        if handle.is_null() {
            set_err(err_out, "null JgySyncHandle");
            return ptr::null_mut();
        }
        let h = &*handle;
        match h.coordinator.probe_remote_vault() {
            Ok(probe) => to_json_c_string(&probe, err_out),
            Err(e) => {
                set_err(err_out, e.to_string());
                ptr::null_mut()
            }
        }
    })) {
        Ok(ptr) => ptr,
        Err(_) => {
            set_err(err_out, "internal panic in jgy_sync_probe_remote_vault");
            ptr::null_mut()
        }
    }
}

/// Return a read-only JSON snapshot of `EngineStatus` (including shared account quota state).
///
/// # Safety
/// - `handle` must be null or a live pointer returned by `jgy_sync_create` /
///   `jgy_sync_create_with_callbacks` that has not yet been freed.
/// - `err_out`, if non-null, must point to writable storage for a `*mut c_char`.
/// - Any non-null returned string or error string must be freed with `jgy_string_free`.
#[no_mangle]
pub unsafe extern "C" fn jgy_sync_status(
    handle: *mut JgySyncHandle,
    err_out: *mut *mut c_char,
) -> *mut c_char {
    clear_err(err_out);
    match catch_unwind(AssertUnwindSafe(|| {
        if handle.is_null() {
            set_err(err_out, "null JgySyncHandle");
            return ptr::null_mut();
        }
        let h = &*handle;
        match h.coordinator.status() {
            Ok(st) => to_json_c_string(&st, err_out),
            Err(e) => {
                set_err(err_out, e.to_string());
                ptr::null_mut()
            }
        }
    })) {
        Ok(ptr) => ptr,
        Err(_) => {
            set_err(err_out, "internal panic in jgy_sync_status");
            ptr::null_mut()
        }
    }
}

/// Clear persisted server backoff (e.g. after explicit user "retry now").
/// Returns `1` on success, `0` on error (with `*err_out` populated).
///
/// # Safety
/// - `handle` must be null or a live pointer returned by `jgy_sync_create` /
///   `jgy_sync_create_with_callbacks` that has not yet been freed.
/// - `err_out`, if non-null, must point to writable storage for a `*mut c_char`; any non-null
///   error string written there must be freed with `jgy_string_free`.
#[no_mangle]
pub unsafe extern "C" fn jgy_sync_clear_backoff(
    handle: *mut JgySyncHandle,
    err_out: *mut *mut c_char,
) -> c_int {
    clear_err(err_out);
    match catch_unwind(AssertUnwindSafe(|| {
        if handle.is_null() {
            set_err(err_out, "null JgySyncHandle");
            return 0;
        }
        let h = &*handle;
        match h.coordinator.clear_backoff() {
            Ok(()) => 1,
            Err(e) => {
                set_err(err_out, e.to_string());
                0
            }
        }
    })) {
        Ok(v) => v,
        Err(_) => {
            set_err(err_out, "internal panic in jgy_sync_clear_backoff");
            0
        }
    }
}

/// List historical versions of `doc_id` as a JSON array of `VersionInfo`.
///
/// # Safety
/// - `handle` must be null or a live pointer returned by `jgy_sync_create` /
///   `jgy_sync_create_with_callbacks` that has not yet been freed.
/// - `doc_id` must be a valid, NUL-terminated UTF-8 C string for the duration of the call.
/// - `err_out`, if non-null, must point to writable storage for a `*mut c_char`.
/// - Any non-null returned string or error string must be freed with `jgy_string_free`.
#[no_mangle]
pub unsafe extern "C" fn jgy_sync_list_versions(
    handle: *mut JgySyncHandle,
    doc_id: *const c_char,
    err_out: *mut *mut c_char,
) -> *mut c_char {
    clear_err(err_out);
    match catch_unwind(AssertUnwindSafe(|| {
        if handle.is_null() {
            set_err(err_out, "null JgySyncHandle");
            return ptr::null_mut();
        }
        let doc = match read_c_str(doc_id) {
            Ok(s) => s,
            Err(e) => {
                set_err(err_out, e);
                return ptr::null_mut();
            }
        };
        let h = &*handle;
        match h.coordinator.with_engine(|eng| eng.list_versions(doc)) {
            Ok(list) => to_json_c_string(&list, err_out),
            Err(e) => {
                set_err(err_out, e.to_string());
                ptr::null_mut()
            }
        }
    })) {
        Ok(ptr) => ptr,
        Err(_) => {
            set_err(err_out, "internal panic in jgy_sync_list_versions");
            ptr::null_mut()
        }
    }
}

/// Materialize a historical version of `doc_id` at `commit_id`.
/// Returns JSON `{"info": ..., "snapshot": ..., "files_base64": {...}}`.
///
/// # Safety
/// - `handle` must be null or a live pointer returned by `jgy_sync_create` /
///   `jgy_sync_create_with_callbacks` that has not yet been freed.
/// - `doc_id` and `commit_id` must be valid, NUL-terminated UTF-8 C strings for the call duration.
/// - `err_out`, if non-null, must point to writable storage for a `*mut c_char`.
/// - Any non-null returned string or error string must be freed with `jgy_string_free`.
#[no_mangle]
pub unsafe extern "C" fn jgy_sync_read_version(
    handle: *mut JgySyncHandle,
    doc_id: *const c_char,
    commit_id: *const c_char,
    err_out: *mut *mut c_char,
) -> *mut c_char {
    clear_err(err_out);
    match catch_unwind(AssertUnwindSafe(|| {
        if handle.is_null() {
            set_err(err_out, "null JgySyncHandle");
            return ptr::null_mut();
        }
        let doc = match read_c_str(doc_id) {
            Ok(s) => s,
            Err(e) => {
                set_err(err_out, e);
                return ptr::null_mut();
            }
        };
        let cid = match read_c_str(commit_id) {
            Ok(s) => s,
            Err(e) => {
                set_err(err_out, e);
                return ptr::null_mut();
            }
        };
        let h = &*handle;
        match h.coordinator.read_version(doc, cid) {
            Ok(ver) => {
                let files_base64 = ver
                    .files
                    .into_iter()
                    .map(|(k, v)| (k, BASE64.encode(v)))
                    .collect();
                let payload = FfiVersionSnapshot {
                    info: ver.info,
                    snapshot: ver.snapshot,
                    files_base64,
                };
                to_json_c_string(&payload, err_out)
            }
            Err(e) => {
                set_err(err_out, e.to_string());
                ptr::null_mut()
            }
        }
    })) {
        Ok(ptr) => ptr,
        Err(_) => {
            set_err(err_out, "internal panic in jgy_sync_read_version");
            ptr::null_mut()
        }
    }
}

/// Roll back `doc_id` to historical `commit_id`, publishing a forward-propagating `Rollback` commit
/// and refreshing the coordinator's local signature so `is_dirty()` remains clean.
/// Returns the new commit_id string (free with `jgy_string_free`).
///
/// # Safety
/// - `handle` must be null or a live pointer returned by `jgy_sync_create` /
///   `jgy_sync_create_with_callbacks` that has not yet been freed.
/// - `doc_id` and `commit_id` must be valid, NUL-terminated UTF-8 C strings for the call duration.
/// - `err_out`, if non-null, must point to writable storage for a `*mut c_char`.
/// - Any non-null returned string or error string must be freed with `jgy_string_free`.
#[no_mangle]
pub unsafe extern "C" fn jgy_sync_rollback(
    handle: *mut JgySyncHandle,
    doc_id: *const c_char,
    commit_id: *const c_char,
    err_out: *mut *mut c_char,
) -> *mut c_char {
    clear_err(err_out);
    match catch_unwind(AssertUnwindSafe(|| {
        if handle.is_null() {
            set_err(err_out, "null JgySyncHandle");
            return ptr::null_mut();
        }
        let doc = match read_c_str(doc_id) {
            Ok(s) => s,
            Err(e) => {
                set_err(err_out, e);
                return ptr::null_mut();
            }
        };
        let cid = match read_c_str(commit_id) {
            Ok(s) => s,
            Err(e) => {
                set_err(err_out, e);
                return ptr::null_mut();
            }
        };
        let h = &*handle;
        match h.coordinator.rollback(doc, cid) {
            Ok(new_cid) => to_c_string(new_cid),
            Err(e) => {
                set_err(err_out, e.to_string());
                ptr::null_mut()
            }
        }
    })) {
        Ok(ptr) => ptr,
        Err(_) => {
            set_err(err_out, "internal panic in jgy_sync_rollback");
            ptr::null_mut()
        }
    }
}

/// Write a compaction checkpoint at the current `local_seq`. Returns JSON `{"checkpoint_seq": N}`.
///
/// # Safety
/// - `handle` must be null or a live pointer returned by `jgy_sync_create` /
///   `jgy_sync_create_with_callbacks` that has not yet been freed.
/// - `err_out`, if non-null, must point to writable storage for a `*mut c_char`.
/// - Any non-null returned string or error string must be freed with `jgy_string_free`.
#[no_mangle]
pub unsafe extern "C" fn jgy_sync_write_checkpoint(
    handle: *mut JgySyncHandle,
    err_out: *mut *mut c_char,
) -> *mut c_char {
    clear_err(err_out);
    match catch_unwind(AssertUnwindSafe(|| {
        if handle.is_null() {
            set_err(err_out, "null JgySyncHandle");
            return ptr::null_mut();
        }
        let h = &*handle;
        match h.coordinator.write_checkpoint() {
            Ok(seq) => to_json_c_string(&serde_json::json!({ "checkpoint_seq": seq }), err_out),
            Err(e) => {
                set_err(err_out, e.to_string());
                ptr::null_mut()
            }
        }
    })) {
        Ok(ptr) => ptr,
        Err(_) => {
            set_err(err_out, "internal panic in jgy_sync_write_checkpoint");
            ptr::null_mut()
        }
    }
}

/// Run clock-skew-safe bounded GC. `options_json` may be NULL (uses default `GcOptions`)
/// or a JSON object matching `GcOptions`. Returns JSON `GcReport`.
///
/// # Safety
/// - `handle` must be null or a live pointer returned by `jgy_sync_create` /
///   `jgy_sync_create_with_callbacks` that has not yet been freed.
/// - `options_json`, if non-null, must be a valid, NUL-terminated UTF-8 C string for the call duration.
/// - `err_out`, if non-null, must point to writable storage for a `*mut c_char`.
/// - Any non-null returned string or error string must be freed with `jgy_string_free`.
#[no_mangle]
pub unsafe extern "C" fn jgy_sync_run_gc(
    handle: *mut JgySyncHandle,
    options_json: *const c_char,
    err_out: *mut *mut c_char,
) -> *mut c_char {
    clear_err(err_out);
    match catch_unwind(AssertUnwindSafe(|| {
        if handle.is_null() {
            set_err(err_out, "null JgySyncHandle");
            return ptr::null_mut();
        }
        let opts: GcOptions = if options_json.is_null() {
            GcOptions::default()
        } else {
            let raw = match read_c_str(options_json) {
                Ok(s) => s,
                Err(e) => {
                    set_err(err_out, e);
                    return ptr::null_mut();
                }
            };
            match serde_json::from_str(raw) {
                Ok(o) => o,
                Err(e) => {
                    set_err(err_out, format!("invalid GcOptions JSON: {e}"));
                    return ptr::null_mut();
                }
            }
        };
        let h = &*handle;
        match h.coordinator.run_gc_with_options(opts) {
            Ok(report) => to_json_c_string(&report, err_out),
            Err(e) => {
                set_err(err_out, e.to_string());
                ptr::null_mut()
            }
        }
    })) {
        Ok(ptr) => ptr,
        Err(_) => {
            set_err(err_out, "internal panic in jgy_sync_run_gc");
            ptr::null_mut()
        }
    }
}

/// Free a `JgySyncHandle` created by `jgy_sync_create` or `jgy_sync_create_with_callbacks`.
///
/// # Safety
/// - `handle` must be null or a live pointer returned by `jgy_sync_create` /
///   `jgy_sync_create_with_callbacks` that has not been freed previously.
/// - No other thread may concurrently use `handle` when this function is called.
#[no_mangle]
pub unsafe extern "C" fn jgy_sync_free(handle: *mut JgySyncHandle) {
    let _ = catch_unwind(AssertUnwindSafe(|| {
        if !handle.is_null() {
            drop(Box::from_raw(handle));
        }
    }));
}

/// Free a C string returned by any `jgy_sync_*` function or written to `err_out`.
///
/// # Safety
/// - `s` must be null or a live pointer previously allocated by this library and returned to the
///   caller (or written to `err_out`) that has not been freed previously.
#[no_mangle]
pub unsafe extern "C" fn jgy_string_free(s: *mut c_char) {
    let _ = catch_unwind(AssertUnwindSafe(|| {
        if !s.is_null() {
            drop(CString::from_raw(s));
        }
    }));
}
