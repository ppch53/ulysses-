#ifndef JIANGUOYUN_SYNC_H
#define JIANGUOYUN_SYNC_H

#ifdef __cplusplus
extern "C" {
#endif

/** Opaque handle to a cross-platform Jianguoyun WebDAV SyncCoordinator. */
typedef struct JgySyncHandle JgySyncHandle;

/**
 * Optional host-app editor callbacks for preventing live-edit overwrites and
 * delivering JSON-encoded RefreshEvent notifications.
 *
 * All callbacks must be thread-safe. If jgy_sync_create_with_callbacks succeeds,
 * ownership of `context` transfers to the returned handle and `destroy_context`
 * is invoked inside jgy_sync_free. On creation failure, `destroy_context` is NOT called.
 */
typedef struct JgyEditorCallbacks {
    void *context;
    /** Return non-zero if sync may replace the document at (doc_id, rel_path). NULL => allow. */
    int (*may_replace)(void *context, const char *doc_id, const char *rel_path);
    /** Return non-zero if the document has unsaved edits in the active editor. NULL => false. */
    int (*has_unsaved_changes)(void *context, const char *doc_id, const char *rel_path);
    /** Invoked with a borrowed UTF-8 JSON string describing a RefreshEvent. NULL => ignore. */
    void (*on_refresh)(void *context, const char *event_json);
    /** Optional destructor called when the handle is freed via jgy_sync_free. */
    void (*destroy_context)(void *context);
} JgyEditorCallbacks;

/**
 * Create a new sync handle from a UTF-8 JSON configuration string:
 * {
 *   "base_url": "https://dav.jianguoyun.com/dav/MySyncVault/",
 *   "username": "user@example.com",
 *   "password": "app-specific-password",
 *   "library_root": "/path/to/library",
 *   "state_dir": "/path/to/state",
 *   "quota_dir": "/path/to/shared-account-quota",
 *   "adapter": "ulysses" | "generic",
 *   "allow_insecure_localhost": false,
 *   "allow_direct_delete": false,
 *   "device_name": "MacBook Pro",
 *   "authorized_projects": ["<32-char lowercase hex project id>"],
 *   "strict_ulysses_layout": false,
 *   "require_empty_local_on_join": false,
 *   "max_requests_per_30m": 500,
 *   "max_bytes_per_day": 2147483648,
 *   "base_poll_interval_secs": 15,
 *   "max_backoff_secs": 300
 * }
 * All fields after "quota_dir" are optional.
 * Returns NULL on error and populates *err_out (free with jgy_string_free).
 */
JgySyncHandle *jgy_sync_create(const char *config_json, char **err_out);

/** Create a new sync handle with optional host editor callbacks (may be NULL). */
JgySyncHandle *jgy_sync_create_with_callbacks(
    const char *config_json,
    const JgyEditorCallbacks *callbacks,
    char **err_out
);

/** Run one sync cycle (with mid-round and multi-sibling follow-up). Returns JSON array; free with jgy_string_free. */
char *jgy_sync_run_once(JgySyncHandle *handle, char **err_out);

/** Notify the coordinator that a local edit/rename/move happened (thread-safe). */
void jgy_sync_notify_local_change(JgySyncHandle *handle);

/** Flush pending local edits when app enters background or resigns active. */
char *jgy_sync_on_background(JgySyncHandle *handle, char **err_out);

/** Reset exponential backoff and sync immediately when network returns. */
char *jgy_sync_on_network_restored(JgySyncHandle *handle, char **err_out);

/** Reset exponential backoff and sync immediately when app wakes or returns to foreground. */
char *jgy_sync_on_wake(JgySyncHandle *handle, char **err_out);

/** Test WebDAV connectivity and credentials (PROPFIND Depth: 0). Returns JSON ConnectionCheck. */
char *jgy_sync_test_connection(JgySyncHandle *handle, char **err_out);

/** Inspect remote vault root without modifying anything. Returns JSON VaultProbe. */
char *jgy_sync_probe_remote_vault(JgySyncHandle *handle, char **err_out);

/** Return read-only JSON EngineStatus snapshot including shared account quota state. */
char *jgy_sync_status(JgySyncHandle *handle, char **err_out);

/** Clear persisted server backoff (e.g. after manual retry). Returns 1 on success, 0 on error. */
int jgy_sync_clear_backoff(JgySyncHandle *handle, char **err_out);

/** List historical versions of doc_id as a JSON array of VersionInfo. */
char *jgy_sync_list_versions(JgySyncHandle *handle, const char *doc_id, char **err_out);

/** Materialize a historical version of doc_id at commit_id as JSON {info, snapshot, files_base64}. */
char *jgy_sync_read_version(
    JgySyncHandle *handle,
    const char *doc_id,
    const char *commit_id,
    char **err_out
);

/** Roll back doc_id to commit_id by publishing a forward-propagating Rollback commit. Returns new commit_id. */
char *jgy_sync_rollback(
    JgySyncHandle *handle,
    const char *doc_id,
    const char *commit_id,
    char **err_out
);

/** Write a compaction checkpoint at current local_seq. Returns JSON {"checkpoint_seq": N}. */
char *jgy_sync_write_checkpoint(JgySyncHandle *handle, char **err_out);

/** Run clock-skew-safe bounded GC. options_json may be NULL (defaults) or JSON GcOptions. Returns JSON GcReport. */
char *jgy_sync_run_gc(JgySyncHandle *handle, const char *options_json, char **err_out);

/** Free a JgySyncHandle. */
void jgy_sync_free(JgySyncHandle *handle);

/** Free any string returned by jgy_sync_* or written to *err_out. */
void jgy_string_free(char *s);

#ifdef __cplusplus
}
#endif

#endif /* JIANGUOYUN_SYNC_H */
