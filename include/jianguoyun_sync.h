#ifndef JIANGUOYUN_SYNC_H
#define JIANGUOYUN_SYNC_H

#ifdef __cplusplus
extern "C" {
#endif

/** Opaque handle to a cross-platform Jianguoyun WebDAV SyncCoordinator. */
typedef struct JgySyncHandle JgySyncHandle;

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
 *   "allow_direct_delete": false
 * }
 * Returns NULL on error and populates *err_out (free with jgy_string_free).
 */
JgySyncHandle *jgy_sync_create(const char *config_json, char **err_out);

/** Run one sync cycle (with mid-round follow-up). Returns JSON report array; free with jgy_string_free. */
char *jgy_sync_run_once(JgySyncHandle *handle, char **err_out);

/** Notify the coordinator that a local edit/rename/move happened (thread-safe). */
void jgy_sync_notify_local_change(JgySyncHandle *handle);

/** Flush pending local edits when app enters background or resigns active. */
char *jgy_sync_on_background(JgySyncHandle *handle, char **err_out);

/** Reset exponential backoff and sync immediately when network returns or device wakes. */
char *jgy_sync_on_network_restored(JgySyncHandle *handle, char **err_out);

/** List historical versions of doc_id as a JSON array of VersionInfo. */
char *jgy_sync_list_versions(JgySyncHandle *handle, const char *doc_id, char **err_out);

/** Roll back doc_id to commit_id by publishing a forward-propagating Rollback commit. Returns new commit_id. */
char *jgy_sync_rollback(JgySyncHandle *handle, const char *doc_id, const char *commit_id, char **err_out);

/** Free a JgySyncHandle. */
void jgy_sync_free(JgySyncHandle *handle);

/** Free any string returned by jgy_sync_* or written to *err_out. */
void jgy_string_free(char *s);

#ifdef __cplusplus
}
#endif

#endif /* JIANGUOYUN_SYNC_H */
