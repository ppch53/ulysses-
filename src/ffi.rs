use crate::coordinator::{CoordinatorConfig, SyncCoordinator};
use crate::engine::{EngineConfig, NoopEditorBridge, SyncEngine};
use crate::library::{GenericFolderAdapter, LibraryAdapter, UlyssesBundleAdapter};
use crate::webdav::{WebDavClient, WebDavConfig};
use serde::Deserialize;
use std::ffi::{CStr, CString};
use std::os::raw::c_char;
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::path::PathBuf;
use std::ptr;
use std::sync::Arc;

/// Opaque FFI handle wrapping a `SyncCoordinator`.
pub struct JgySyncHandle {
    coordinator: SyncCoordinator,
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

unsafe fn read_c_str<'a>(p: *const c_char) -> Result<&'a str, String> {
    if p.is_null() {
        return Err("null C string pointer".into());
    }
    CStr::from_ptr(p)
        .to_str()
        .map_err(|e| format!("invalid UTF-8 C string: {e}"))
}

/// Create a new sync handle from a JSON configuration string.
/// Returns NULL on error and populates `err_out` (free with `jgy_string_free`).
#[no_mangle]
pub unsafe extern "C" fn jgy_sync_create(
    config_json: *const c_char,
    err_out: *mut *mut c_char,
) -> *mut JgySyncHandle {
    clear_err(err_out);
    match catch_unwind(AssertUnwindSafe(|| {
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

        let client = match WebDavClient::new(dav_cfg) {
            Ok(c) => Arc::new(c),
            Err(e) => {
                set_err(err_out, e.to_string());
                return ptr::null_mut();
            }
        };

        let state_dir = PathBuf::from(&cfg.state_dir);
        let adapter: Arc<dyn LibraryAdapter> = match cfg.adapter.to_ascii_lowercase().as_str() {
            "generic" | "generic-folder" => match GenericFolderAdapter::new(&state_dir) {
                Ok(a) => Arc::new(a),
                Err(e) => {
                    set_err(err_out, e.to_string());
                    return ptr::null_mut();
                }
            },
            "ulysses" | "ulysses-bundle" => Arc::new(UlyssesBundleAdapter::new()),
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

        let engine = match SyncEngine::open(eng_cfg, client, adapter, Arc::new(NoopEditorBridge)) {
            Ok(e) => e,
            Err(e) => {
                set_err(err_out, e.to_string());
                return ptr::null_mut();
            }
        };

        let coord_cfg = CoordinatorConfig::new(PathBuf::from(&cfg.library_root));
        let coordinator = SyncCoordinator::new(coord_cfg, engine);
        Box::into_raw(Box::new(JgySyncHandle { coordinator }))
    })) {
        Ok(ptr) => ptr,
        Err(_) => {
            set_err(err_out, "internal panic in jgy_sync_create");
            ptr::null_mut()
        }
    }
}

/// Run one sync cycle (with mid-round follow-up if local edits occur).
/// Returns JSON array of `SyncRoundReport` (free with `jgy_string_free`).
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
            Ok(outcome) => match serde_json::to_string(&outcome.reports) {
                Ok(json) => to_c_string(json),
                Err(e) => {
                    set_err(err_out, e.to_string());
                    ptr::null_mut()
                }
            },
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
#[no_mangle]
pub unsafe extern "C" fn jgy_sync_notify_local_change(handle: *mut JgySyncHandle) {
    let _ = catch_unwind(AssertUnwindSafe(|| {
        if !handle.is_null() {
            (*handle).coordinator.notify_local_change();
        }
    }));
}

/// Flush pending local changes when the app resigns active or enters background.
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
            Ok(outcome) => match serde_json::to_string(&outcome.reports) {
                Ok(json) => to_c_string(json),
                Err(e) => {
                    set_err(err_out, e.to_string());
                    ptr::null_mut()
                }
            },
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

/// Reset backoff and sync immediately when network connectivity returns or device wakes.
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
            Ok(outcome) => match serde_json::to_string(&outcome.reports) {
                Ok(json) => to_c_string(json),
                Err(e) => {
                    set_err(err_out, e.to_string());
                    ptr::null_mut()
                }
            },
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

/// List historical versions of `doc_id` as a JSON array of `VersionInfo`.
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
        let res = h.coordinator.with_engine(|eng| eng.list_versions(doc));
        match res {
            Ok(list) => match serde_json::to_string(&list) {
                Ok(json) => to_c_string(json),
                Err(e) => {
                    set_err(err_out, e.to_string());
                    ptr::null_mut()
                }
            },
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

/// Roll back `doc_id` to historical `commit_id`, publishing a forward-propagating `Rollback` commit.
/// Returns the new commit_id string (free with `jgy_string_free`).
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
        let res = h.coordinator.with_engine(|eng| eng.rollback(doc, cid));
        match res {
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

/// Free a `JgySyncHandle` created by `jgy_sync_create`.
#[no_mangle]
pub unsafe extern "C" fn jgy_sync_free(handle: *mut JgySyncHandle) {
    let _ = catch_unwind(AssertUnwindSafe(|| {
        if !handle.is_null() {
            drop(Box::from_raw(handle));
        }
    }));
}

/// Free a C string returned by any `jgy_sync_*` function or written to `err_out`.
#[no_mangle]
pub unsafe extern "C" fn jgy_string_free(s: *mut c_char) {
    let _ = catch_unwind(AssertUnwindSafe(|| {
        if !s.is_null() {
            drop(CString::from_raw(s));
        }
    }));
}
