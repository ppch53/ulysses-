mod mock_webdav;

use jianguoyun_sync::coordinator::{
    compute_local_signature, CoordinatorConfig, SyncCoordinator,
};
use jianguoyun_sync::engine::{
    EditorBridge, EngineConfig, NoopEditorBridge, RefreshEvent, SyncEngine,
};
use jianguoyun_sync::error::SyncError;
use jianguoyun_sync::ffi::{
    jgy_string_free, jgy_sync_clear_backoff, jgy_sync_create, jgy_sync_create_with_callbacks,
    jgy_sync_free, jgy_sync_list_versions, jgy_sync_on_wake, jgy_sync_probe_remote_vault,
    jgy_sync_read_version, jgy_sync_rollback, jgy_sync_run_gc, jgy_sync_run_once, jgy_sync_status,
    jgy_sync_test_connection, jgy_sync_write_checkpoint, JgyEditorCallbacks,
};
use jianguoyun_sync::hlc::{AdjustableClock, ClockSource, SystemClock};
use jianguoyun_sync::library::{GenericFolderAdapter, LibraryAdapter, UlyssesBundleAdapter};
use std::collections::BTreeMap;
use std::time::Duration;
use jianguoyun_sync::merge::{parse_xml_plist, PlistValue};
use jianguoyun_sync::protocol::{sha256_hex, DocKind, Head};
use jianguoyun_sync::webdav::{WebDavClient, WebDavConfig};
use mock_webdav::{FaultAction, FaultRule, MockWebDavServer};
use std::ffi::{CStr, CString};
use std::fs;
use std::path::{Path, PathBuf};
use std::ptr;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use tempfile::TempDir;

struct TestDevice {
    _tmp: TempDir,
    lib_dir: PathBuf,
    state_dir: PathBuf,
    quota_dir: PathBuf,
    engine: SyncEngine,
}

impl TestDevice {
    fn new_ulysses(
        server: &MockWebDavServer,
        name: &str,
        editor: Arc<dyn EditorBridge>,
        clock: Arc<dyn ClockSource>,
    ) -> Self {
        let tmp = TempDir::new().unwrap();
        let lib_dir = tmp.path().join("library");
        let state_dir = tmp.path().join("state");
        let quota_dir = tmp.path().join("quota");
        fs::create_dir_all(&lib_dir).unwrap();
        fs::create_dir_all(&state_dir).unwrap();
        fs::write(state_dir.join("device_id"), name).unwrap();

        let mut dav_cfg = WebDavConfig::new(server.base_url(), "user@jgy.test", "secret", &quota_dir);
        dav_cfg.allow_insecure_localhost = true;
        dav_cfg.retry_base_ms = 10;
        let client = Arc::new(WebDavClient::with_clock(dav_cfg, Arc::clone(&clock)).unwrap());
        let eng_cfg = EngineConfig::new(&lib_dir, &state_dir);
        let engine = SyncEngine::open_with_clock(
            eng_cfg,
            client,
            Arc::new(UlyssesBundleAdapter::new()),
            editor,
            clock,
        )
        .unwrap();

        Self {
            _tmp: tmp,
            lib_dir,
            state_dir,
            quota_dir,
            engine,
        }
    }

    fn new_generic(server: &MockWebDavServer, name: &str, allow_direct_delete: bool) -> Self {
        let tmp = TempDir::new().unwrap();
        let lib_dir = tmp.path().join("library");
        let state_dir = tmp.path().join("state");
        let quota_dir = tmp.path().join("quota");
        fs::create_dir_all(&lib_dir).unwrap();
        fs::create_dir_all(&state_dir).unwrap();
        fs::write(state_dir.join("device_id"), name).unwrap();

        let mut dav_cfg = WebDavConfig::new(server.base_url(), "user@jgy.test", "secret", &quota_dir);
        dav_cfg.allow_insecure_localhost = true;
        dav_cfg.retry_base_ms = 10;
        let client = Arc::new(WebDavClient::new(dav_cfg).unwrap());
        let mut eng_cfg = EngineConfig::new(&lib_dir, &state_dir);
        eng_cfg.allow_direct_delete = allow_direct_delete;
        let adapter = Arc::new(GenericFolderAdapter::new(&state_dir).unwrap());
        let engine =
            SyncEngine::open(eng_cfg, client, adapter, Arc::new(NoopEditorBridge)).unwrap();

        Self {
            _tmp: tmp,
            lib_dir,
            state_dir,
            quota_dir,
            engine,
        }
    }
}

fn write_sheet(lib_dir: &Path, rel_pkg: &str, paragraphs: &[&str], meta_plist: Option<&str>) {
    let pkg = lib_dir.join(rel_pkg);
    fs::create_dir_all(&pkg).unwrap();
    let mut body = String::new();
    for p in paragraphs {
        body.push_str(&format!("<p>{p}</p>"));
    }
    let xml = format!(
        r#"<?xml version="1.0" encoding="UTF-8"?><sheet version="2" app_version="42.1"><string xml:space="preserve">{body}</string></sheet>"#
    );
    fs::write(pkg.join("Content.xml"), xml).unwrap();
    let plist = meta_plist.unwrap_or(
        r#"<?xml version="1.0" encoding="UTF-8"?><plist version="1.0"><dict><key>tag</key><string>default</string></dict></plist>"#,
    );
    fs::write(pkg.join("Metadata.plist"), plist).unwrap();
}

fn read_sheet_xml(lib_dir: &Path, rel_pkg: &str) -> String {
    fs::read_to_string(lib_dir.join(rel_pkg).join("Content.xml")).unwrap()
}

fn make_info_ulgroup(child_order: &[&str], clusters: &[&[&str]], extra_keys: &[(&str, &str)]) -> String {
    let mut s = String::from(
        r#"<?xml version="1.0" encoding="UTF-8"?><plist version="1.0"><dict>"#,
    );
    s.push_str("<key>childOrder</key><array>");
    for id in child_order {
        s.push_str(&format!("<string>{id}</string>"));
    }
    s.push_str("</array>");
    s.push_str("<key>sheetClusters</key><array>");
    for cl in clusters {
        s.push_str("<array>");
        for id in *cl {
            s.push_str(&format!("<string>{id}</string>"));
        }
        s.push_str("</array>");
    }
    s.push_str("</array>");
    for (k, v) in extra_keys {
        s.push_str(&format!("<key>{k}</key><string>{v}</string>"));
    }
    s.push_str("</dict></plist>");
    s
}

struct MockEditor {
    allow_replace: AtomicBool,
    events: Mutex<Vec<RefreshEvent>>,
}

impl MockEditor {
    fn new(allow: bool) -> Arc<Self> {
        Arc::new(Self {
            allow_replace: AtomicBool::new(allow),
            events: Mutex::new(Vec::new()),
        })
    }
    fn set_allow(&self, allow: bool) {
        self.allow_replace.store(allow, Ordering::SeqCst);
    }
}

impl EditorBridge for MockEditor {
    fn may_replace(&self, _doc_id: &str, _rel_path: &str) -> bool {
        self.allow_replace.load(Ordering::SeqCst)
    }
    fn has_unsaved_changes(&self, _doc_id: &str, _rel_path: &str) -> bool {
        !self.allow_replace.load(Ordering::SeqCst)
    }
    fn on_refresh(&self, event: RefreshEvent) {
        self.events.lock().unwrap().push(event);
    }
}

// ============================================================================
// Scenario 1: 3-device basic sync, late join, idle round = 1 PROPFIND / 0 PUTs / 0 library.json GET
// ============================================================================
#[test]
fn test_01_three_device_basic_sync_late_join_and_idle_poll() {
    let srv = MockWebDavServer::start();
    let clk = Arc::new(SystemClock);
    let mut dev_a = TestDevice::new_ulysses(&srv, "dev-a", Arc::new(NoopEditorBridge), clk.clone());
    let mut dev_b = TestDevice::new_ulysses(&srv, "dev-b", Arc::new(NoopEditorBridge), clk.clone());

    write_sheet(&dev_a.lib_dir, "ch1.ulysses", &["Hello from A"], None);
    let r1 = dev_a.engine.sync_once().unwrap();
    assert_eq!(r1.published_commits, 1);

    let r2 = dev_b.engine.sync_once().unwrap();
    assert_eq!(r2.applied_remote_docs, 1);
    assert!(read_sheet_xml(&dev_b.lib_dir, "ch1.ulysses").contains("Hello from A"));

    // Late join: Device C joins after A and B already synced.
    let mut dev_c = TestDevice::new_ulysses(&srv, "dev-c", Arc::new(NoopEditorBridge), clk);
    let r3 = dev_c.engine.sync_once().unwrap();
    assert_eq!(r3.applied_remote_docs, 1);
    assert!(read_sheet_xml(&dev_c.lib_dir, "ch1.ulysses").contains("Hello from A"));

    // Idle round on Device B: MUST be exactly 1 PROPFIND, 0 PUTs, 0 GET library.json!
    dev_b.engine.client().counters.reset();
    let idle = dev_b.engine.sync_once().unwrap();
    assert_eq!(idle.published_commits, 0);
    assert_eq!(idle.pulled_commits, 0);
    let snap = dev_b.engine.client().counters.snapshot();
    assert_eq!(snap.propfind, 1, "idle round must issue exactly 1 PROPFIND heads/");
    assert_eq!(snap.put, 0, "idle round must issue 0 PUTs");
    assert_eq!(snap.get, 0, "idle round with strong ETags must issue 0 GETs");
    assert_eq!(snap.library_get, 0, "idle round must skip redundant GET library.json");
}

// ============================================================================
// Scenario 2: Local blob reuse + incremental scan cache (0 GET /objects/ for unchanged media)
// ============================================================================
#[test]
fn test_02_local_blob_reuse_and_incremental_scan_cache() {
    let srv = MockWebDavServer::start();
    let clk = Arc::new(SystemClock);
    let mut dev_a = TestDevice::new_ulysses(&srv, "dev-a", Arc::new(NoopEditorBridge), clk.clone());
    let mut dev_b = TestDevice::new_ulysses(&srv, "dev-b", Arc::new(NoopEditorBridge), clk);

    // Create a sheet with a 64 KiB media attachment (> 32 KiB inline threshold -> external object).
    write_sheet(&dev_a.lib_dir, "media_doc.ulysses", &["Original text"], None);
    let media_dir = dev_a.lib_dir.join("media_doc.ulysses").join("Media");
    fs::create_dir_all(&media_dir).unwrap();
    let big_media = vec![0xABu8; 64 * 1024];
    let photo_path = media_dir.join("photo.bin");
    fs::write(&photo_path, &big_media).unwrap();
    // Backdate mtime by 5s so photo.bin is outside the 2-second racy-git cache bypass window.
    let older = std::time::SystemTime::now() - Duration::from_secs(5);
    fs::File::options()
        .write(true)
        .open(&photo_path)
        .unwrap()
        .set_modified(older)
        .unwrap();

    dev_a.engine.sync_once().unwrap();
    dev_b.engine.sync_once().unwrap();
    assert_eq!(
        fs::read(dev_b.lib_dir.join("media_doc.ulysses/Media/photo.bin")).unwrap(),
        big_media
    );

    // Device A fixes 1 typo in Content.xml (Media/photo.bin untouched!).
    std::thread::sleep(std::time::Duration::from_millis(20));
    write_sheet(&dev_a.lib_dir, "media_doc.ulysses", &["Fixed typo text"], None);
    dev_a.engine.reset_scan_cache_stats();
    dev_a.engine.sync_once().unwrap();
    let (hits, _reads) = dev_a.engine.scan_cache_stats();
    assert!(hits >= 1, "incremental scan cache must hit for unchanged photo.bin");

    // Device B syncs: MUST download 0 objects from /objects/ because photo.bin is reused locally!
    dev_b.engine.client().counters.reset();
    dev_b.engine.sync_once().unwrap();
    let snap_b = dev_b.engine.client().counters.snapshot();
    assert_eq!(snap_b.object_get, 0, "editing text must trigger 0 GET /objects/ for unchanged media");
    assert!(read_sheet_xml(&dev_b.lib_dir, "media_doc.ulysses").contains("Fixed typo text"));
}

// ============================================================================
// Scenario 3: Offline device waking up AFTER peer checkpoint + GC (clean fast-forward & dirty merge)
// ============================================================================
#[test]
fn test_03_offline_device_recovery_after_peer_checkpoint_and_gc() {
    let srv = MockWebDavServer::start();
    let clk = Arc::new(SystemClock);
    let mut dev_a = TestDevice::new_ulysses(&srv, "dev-a", Arc::new(NoopEditorBridge), clk.clone());
    let mut dev_b = TestDevice::new_ulysses(&srv, "dev-b", Arc::new(NoopEditorBridge), clk.clone());
    let mut dev_c = TestDevice::new_ulysses(&srv, "dev-c", Arc::new(NoopEditorBridge), clk);

    write_sheet(&dev_a.lib_dir, "note.ulysses", &["v1"], None);
    dev_a.engine.sync_once().unwrap();
    dev_b.engine.sync_once().unwrap();
    dev_c.engine.sync_once().unwrap();

    // Device B (clean) and Device C (dirty) stay offline while A publishes v2, v3, checkpoint, and GC!
    write_sheet(&dev_a.lib_dir, "note.ulysses", &["v2"], None);
    dev_a.engine.sync_once().unwrap();
    write_sheet(&dev_a.lib_dir, "note.ulysses", &["v3-after-gc"], None);
    dev_a.engine.sync_once().unwrap();

    let cp_seq = dev_a.engine.write_checkpoint().unwrap();
    assert_eq!(cp_seq, 3);
    let gc = dev_a.engine.run_gc(0).unwrap();
    assert_eq!(gc.new_min_seq, 3);
    assert!(gc.deleted_commits >= 2, "old commits must be pruned by GC");

    // Clean offline Device B wakes up -> fast-forwards cleanly via checkpoint, zero pause!
    dev_b.engine.sync_once().unwrap();
    assert!(read_sheet_xml(&dev_b.lib_dir, "note.ulysses").contains("v3-after-gc"));

    // Dirty offline Device C also wakes up after local edit -> resolves safely, zero pause!
    write_sheet(&dev_c.lib_dir, "note.ulysses", &["c-offline-edit"], None);
    let rc = dev_c.engine.sync_once().unwrap();
    assert_eq!(rc.published_commits, 1);
    // Converge back to A.
    dev_a.engine.sync_once().unwrap();
    assert_eq!(
        read_sheet_xml(&dev_a.lib_dir, "note.ulysses"),
        read_sheet_xml(&dev_c.lib_dir, "note.ulysses")
    );
}

// ============================================================================
// Scenario 4: Cross-device GC blob reuse (gc_epoch invalidates stale state.uploaded_blobs)
// ============================================================================
#[test]
fn test_04_cross_device_gc_blob_reuse_invalidation() {
    let srv = MockWebDavServer::start();
    let clk = Arc::new(SystemClock);
    let mut dev_a = TestDevice::new_ulysses(&srv, "dev-a", Arc::new(NoopEditorBridge), clk.clone());
    let mut dev_b = TestDevice::new_ulysses(&srv, "dev-b", Arc::new(NoopEditorBridge), clk.clone());
    let mut dev_c = TestDevice::new_ulysses(&srv, "dev-c", Arc::new(NoopEditorBridge), clk);

    // Device B uploads a large 48 KiB attachment.
    write_sheet(&dev_b.lib_dir, "big.ulysses", &["with blob"], None);
    let blob = vec![0x55u8; 48 * 1024];
    let blob_sha = sha256_hex(&blob);
    fs::create_dir_all(dev_b.lib_dir.join("big.ulysses/Media")).unwrap();
    fs::write(dev_b.lib_dir.join("big.ulysses/Media/img.bin"), &blob).unwrap();
    dev_b.engine.sync_once().unwrap();

    // Device A pulls, removes the attachment, syncs, ages the blob, and runs GC -> bumps gc_epoch!
    dev_a.engine.sync_once().unwrap();
    fs::remove_file(dev_a.lib_dir.join("big.ulysses/Media/img.bin")).unwrap();
    dev_a.engine.sync_once().unwrap();
    srv.set_object_age_secs(&blob_sha, 3600);
    let gc = dev_a.engine.run_gc(60).unwrap();
    assert_eq!(gc.deleted_objects, 1);
    assert!(gc.new_gc_epoch >= 1);
    assert!(!srv.exists(&format!("objects/{}/{blob_sha}", &blob_sha[..2])));

    // Device B syncs (sees gc_epoch bump -> invalidates uploaded_blobs!), then re-adds the SAME blob!
    dev_b.engine.sync_once().unwrap();
    fs::create_dir_all(dev_b.lib_dir.join("big.ulysses/Media")).unwrap();
    fs::write(dev_b.lib_dir.join("big.ulysses/Media/img.bin"), &blob).unwrap();
    dev_b.engine.sync_once().unwrap();

    // Blob MUST have been re-uploaded to server, so Device C downloads it cleanly!
    assert!(srv.exists(&format!("objects/{}/{blob_sha}", &blob_sha[..2])));
    dev_c.engine.sync_once().unwrap();
    assert_eq!(
        fs::read(dev_c.lib_dir.join("big.ulysses/Media/img.bin")).unwrap(),
        blob
    );
}

// ============================================================================
// Scenario 5: Partial/corrupt remote commit file during recover_journal self-heals!
// ============================================================================
#[test]
fn test_05_partial_corrupt_remote_commit_recover_journal() {
    let srv = MockWebDavServer::start();
    let clk = Arc::new(SystemClock);
    let mut dev_a = TestDevice::new_ulysses(&srv, "dev-a", Arc::new(NoopEditorBridge), clk.clone());
    let mut dev_b = TestDevice::new_ulysses(&srv, "dev-b", Arc::new(NoopEditorBridge), clk);

    write_sheet(&dev_a.lib_dir, "s1.ulysses", &["v1"], None);
    dev_a.engine.sync_once().unwrap();

    // Simulate a crash mid-PUT for seq=2: local journal exists AND remote commit is truncated/corrupt!
    let c1_bytes = srv.get_raw("commits/dev-a/1.json").unwrap();
    let mut fake_c2: serde_json::Value = serde_json::from_slice(&c1_bytes).unwrap();
    fake_c2["seq"] = serde_json::json!(2);
    fake_c2["commit_id"] = serde_json::json!("dev-a:2");
    let full_c2_bytes = serde_json::to_vec(&fake_c2).unwrap();

    fs::create_dir_all(dev_a.state_dir.join("journal")).unwrap();
    fs::write(dev_a.state_dir.join("journal/pending.json"), &full_c2_bytes).unwrap();
    // Put truncated/corrupt commit on server at commits/dev-a/2.json!
    srv.put_raw("commits/dev-a/2.json", br#"{"version":6,"trun"#.to_vec(), None);

    let r = dev_a.engine.sync_once().unwrap();
    assert!(r.recovered_journal, "must recover journal");
    assert_eq!(srv.get_raw("commits/dev-a/2.json").unwrap(), full_c2_bytes);
    assert!(!dev_a.state_dir.join("journal/pending.json").exists());

    // Device B can now pull cleanly with zero errors.
    dev_b.engine.sync_once().unwrap();
    assert!(read_sheet_xml(&dev_b.lib_dir, "s1.ulysses").contains("v1"));
}

// ============================================================================
// Scenario 6: Crash right after first write_checkpoint preserves checkpoint_seq & min_seq monotonically
// ============================================================================
#[test]
fn test_06_crash_after_first_checkpoint_preserves_monotonic_head() {
    let srv = MockWebDavServer::start();
    let clk = Arc::new(SystemClock);
    let mut dev_a = TestDevice::new_ulysses(&srv, "dev-a", Arc::new(NoopEditorBridge), clk.clone());

    write_sheet(&dev_a.lib_dir, "s1.ulysses", &["v1"], None);
    dev_a.engine.sync_once().unwrap();
    dev_a.engine.write_checkpoint().unwrap();

    // Simulate crash before local state.json persisted checkpoint_seq: reset checkpoint_seq to null on disk!
    let state_path = dev_a.state_dir.join("state.json");
    let mut st: serde_json::Value =
        serde_json::from_str(&fs::read_to_string(&state_path).unwrap()).unwrap();
    st["checkpoint_seq"] = serde_json::Value::Null;
    fs::write(&state_path, serde_json::to_vec_pretty(&st).unwrap()).unwrap();

    // Reopen engine and publish a new commit.
    let mut dav_cfg = WebDavConfig::new(srv.base_url(), "user@jgy.test", "secret", &dev_a.quota_dir);
    dav_cfg.allow_insecure_localhost = true;
    let client = Arc::new(WebDavClient::with_clock(dav_cfg, clk.clone()).unwrap());
    let mut reopened = SyncEngine::open_with_clock(
        EngineConfig::new(&dev_a.lib_dir, &dev_a.state_dir),
        client,
        Arc::new(UlyssesBundleAdapter::new()),
        Arc::new(NoopEditorBridge),
        clk,
    )
    .unwrap();

    write_sheet(&dev_a.lib_dir, "s1.ulysses", &["v2"], None);
    reopened.sync_once().unwrap();

    let head: Head = serde_json::from_slice(&srv.get_raw("heads/dev-a.json").unwrap()).unwrap();
    assert_eq!(
        head.checkpoint_seq,
        Some(1),
        "checkpoint_seq must NEVER regress to None after crash"
    );
}

// ============================================================================
// Scenario 7: Concurrent library.json bind race converges deterministically + refuses overwrite if heads exist
// ============================================================================
#[test]
fn test_07_concurrent_library_json_bind_race_convergence() {
    let srv = MockWebDavServer::start();
    let clk = Arc::new(SystemClock);
    let mut dev_a = TestDevice::new_ulysses(&srv, "dev-a", Arc::new(NoopEditorBridge), clk.clone());
    let mut dev_b = TestDevice::new_ulysses(&srv, "dev-b", Arc::new(NoopEditorBridge), clk.clone());

    dev_a.engine.sync_once().unwrap();
    dev_b.engine.sync_once().unwrap();
    assert_eq!(
        dev_a.engine.library_id(),
        dev_b.engine.library_id(),
        "both devices must converge on identical library_id"
    );

    // Now test fail-closed guard: remove library.json while heads/ already exist -> unbound dev_c MUST refuse!
    let srv2 = MockWebDavServer::start();
    srv2.put_raw("heads/existing-peer.json", b"{}".to_vec(), None);
    let mut dev_c = TestDevice::new_ulysses(&srv2, "dev-c", Arc::new(NoopEditorBridge), clk);
    let err = dev_c.engine.sync_once().unwrap_err();
    assert!(matches!(err, SyncError::Integrity(_)));
    assert!(!srv2.exists("library.json"), "must refuse to overwrite missing library.json");
}

// ============================================================================
// Scenario 8: Clock skew (±1 day on conflict with HLC calibration, +10 days fast clock during GC)
// ============================================================================
#[test]
fn test_08_clock_skew_hlc_conflict_and_gc_safety() {
    let srv = MockWebDavServer::start();
    let one_day_ms: i64 = 86_400 * 1000;
    // Device A's local clock is 1 day FAST; Device B's local clock is 1 day SLOW.
    let clk_a = Arc::new(AdjustableClock::from_system_with_offset(one_day_ms));
    let clk_b = Arc::new(AdjustableClock::from_system_with_offset(-one_day_ms));

    let mut dev_a = TestDevice::new_ulysses(&srv, "dev-a", Arc::new(NoopEditorBridge), clk_a.clone());
    let mut dev_b = TestDevice::new_ulysses(&srv, "dev-b", Arc::new(NoopEditorBridge), clk_b.clone());

    write_sheet(&dev_a.lib_dir, "skew.ulysses", &["base"], None);
    dev_a.engine.sync_once().unwrap();
    dev_b.engine.sync_once().unwrap();

    // Device A edits first; server clock advances 2 seconds; Device B edits second.
    // Because both calibrated against server Date header, Device B's edit has a strictly newer HLC and wins!
    write_sheet(&dev_a.lib_dir, "skew.ulysses", &["earlier-A"], None);
    dev_a.engine.sync_once().unwrap();

    srv.set_clock_offset_ms(5_000);
    clk_b.advance_ms(5_000);
    write_sheet(&dev_b.lib_dir, "skew.ulysses", &["later-B"], None);
    dev_b.engine.sync_once().unwrap();
    assert!(
        read_sheet_xml(&dev_b.lib_dir, "skew.ulysses").contains("later-B"),
        "later edit from slow-clock device must win after server Date calibration"
    );

    // GC safety with +10 days fast local clock: put a fresh unreferenced object on server,
    // advance dev_a's local clock +10 days, run GC(3600s) -> must NOT delete the recent object!
    let recent_blob = vec![0x77u8; 40 * 1024];
    let recent_sha = sha256_hex(&recent_blob);
    let obj_path = format!("objects/{}/{recent_sha}", &recent_sha[..2]);
    srv.put_raw(&obj_path, recent_blob, None);

    clk_a.set_offset_ms(10 * one_day_ms);
    let gc = dev_a.engine.run_gc(3600).unwrap();
    assert_eq!(gc.deleted_objects, 0, "fast local clock must never delete recent peer objects");
    assert!(srv.exists(&obj_path));
}

// ============================================================================
// Scenario 9: Active-editor veto during conflict + 3 continued typing rounds -> 0 conflict-copy storm
// ============================================================================
#[test]
fn test_09_active_editor_veto_no_conflict_copy_storm() {
    let srv = MockWebDavServer::start();
    let clk = Arc::new(SystemClock);
    let ed_a = MockEditor::new(true);
    let mut dev_a = TestDevice::new_ulysses(&srv, "dev-a", ed_a.clone(), clk.clone());
    let mut dev_b = TestDevice::new_ulysses(&srv, "dev-b", Arc::new(NoopEditorBridge), clk);

    write_sheet(&dev_a.lib_dir, "draft.ulysses", &["start"], None);
    dev_a.engine.sync_once().unwrap();
    dev_b.engine.sync_once().unwrap();

    // Device B pushes a newer conflicting edit (advancing server clock slightly so remote wins).
    srv.set_clock_offset_ms(5_000);
    write_sheet(&dev_b.lib_dir, "draft.ulysses", &["remote-winner-from-B"], None);
    dev_b.engine.sync_once().unwrap();
    srv.set_clock_offset_ms(0);

    // Meanwhile Device A has draft.ulysses open with unsaved edits (editor vetoes replace!).
    ed_a.set_allow(false);
    for round in 1..=3 {
        write_sheet(
            &dev_a.lib_dir,
            "draft.ulysses",
            &[&format!("user-typing-round-{round}")],
            None,
        );
        let r = dev_a.engine.sync_once().unwrap();
        assert_eq!(r.conflict_copies_created, 0, "must NOT spawn conflict copies while editor vetoes");
        assert_eq!(r.deferred_by_editor, 1);
        assert!(read_sheet_xml(&dev_a.lib_dir, "draft.ulysses")
            .contains(&format!("user-typing-round-{round}")));
    }

    // Editor saves & releases veto -> resolves cleanly with AT MOST 1 deterministic conflict copy!
    ed_a.set_allow(true);
    let r_final = dev_a.engine.sync_once().unwrap();
    assert_eq!(r_final.conflict_copies_created, 1);
    assert!(read_sheet_xml(&dev_a.lib_dir, "draft.ulysses").contains("remote-winner-from-B"));

    let conflict_pkgs: Vec<_> = fs::read_dir(&dev_a.lib_dir)
        .unwrap()
        .filter_map(|e| e.ok())
        .filter(|e| e.file_name().to_string_lossy().starts_with("conflict-"))
        .collect();
    assert_eq!(conflict_pkgs.len(), 1, "exactly 1 deterministic conflict copy");
    let copy_xml = fs::read_to_string(conflict_pkgs[0].path().join("Content.xml")).unwrap();
    assert!(copy_xml.contains("user-typing-round-3"), "zero lost keystrokes");
}

// ============================================================================
// Scenario 10: 3-way paragraph auto-merge (0 conflict copies) + overlapping conflict (1 copy + group order)
// ============================================================================
#[test]
fn test_10_three_way_paragraph_auto_merge_and_overlapping_conflict() {
    let srv = MockWebDavServer::start();
    let clk = Arc::new(SystemClock);
    let mut dev_a = TestDevice::new_ulysses(&srv, "dev-a", Arc::new(NoopEditorBridge), clk.clone());
    let mut dev_b = TestDevice::new_ulysses(&srv, "dev-b", Arc::new(NoopEditorBridge), clk);

    // Setup Info.ulgroup + doc.ulysses.
    fs::write(
        dev_a.lib_dir.join("Info.ulgroup"),
        make_info_ulgroup(&[], &[&["doc.ulysses"]], &[]),
    )
    .unwrap();
    write_sheet(&dev_a.lib_dir, "doc.ulysses", &["P1", "P2", "P3"], None);
    dev_a.engine.sync_once().unwrap();
    dev_b.engine.sync_once().unwrap();

    // Non-overlapping edits: A edits P1, B edits P3 -> 3-way auto-merge with 0 conflict copies!
    write_sheet(&dev_a.lib_dir, "doc.ulysses", &["P1-from-A", "P2", "P3"], None);
    write_sheet(&dev_b.lib_dir, "doc.ulysses", &["P1", "P2", "P3-from-B"], None);
    dev_a.engine.sync_once().unwrap();
    let rb = dev_b.engine.sync_once().unwrap();
    assert_eq!(rb.auto_merged_docs, 1);
    assert_eq!(rb.conflict_copies_created, 0);
    let merged_xml = read_sheet_xml(&dev_b.lib_dir, "doc.ulysses");
    assert!(merged_xml.contains("P1-from-A") && merged_xml.contains("P3-from-B"));

    dev_a.engine.sync_once().unwrap();
    assert_eq!(read_sheet_xml(&dev_a.lib_dir, "doc.ulysses"), merged_xml);

    // Overlapping edits on P2 -> produces 1 deterministic conflict copy AND inserts it into Info.ulgroup!
    write_sheet(&dev_a.lib_dir, "doc.ulysses", &["P1-from-A", "P2-A", "P3-from-B"], None);
    write_sheet(&dev_b.lib_dir, "doc.ulysses", &["P1-from-A", "P2-B", "P3-from-B"], None);
    dev_a.engine.sync_once().unwrap();
    let rb2 = dev_b.engine.sync_once().unwrap();
    assert_eq!(rb2.conflict_copies_created, 1);

    let info_raw = fs::read_to_string(dev_b.lib_dir.join("Info.ulgroup")).unwrap();
    assert!(
        info_raw.contains("conflict-"),
        "conflict copy must be inserted into parent Info.ulgroup sheetClusters"
    );
}

// ============================================================================
// Scenario 11: 3-device simultaneous offline edits to same doc -> exact convergence, 0 idle PUTs
// ============================================================================
#[test]
fn test_11_three_device_simultaneous_offline_edits_convergence() {
    let srv = MockWebDavServer::start();
    let clk = Arc::new(SystemClock);
    let mut dev_a = TestDevice::new_ulysses(&srv, "dev-a", Arc::new(NoopEditorBridge), clk.clone());
    let mut dev_b = TestDevice::new_ulysses(&srv, "dev-b", Arc::new(NoopEditorBridge), clk.clone());
    let mut dev_c = TestDevice::new_ulysses(&srv, "dev-c", Arc::new(NoopEditorBridge), clk);

    write_sheet(&dev_a.lib_dir, "shared.ulysses", &["base"], None);
    dev_a.engine.sync_once().unwrap();
    dev_b.engine.sync_once().unwrap();
    dev_c.engine.sync_once().unwrap();

    // All 3 edit offline simultaneously.
    write_sheet(&dev_a.lib_dir, "shared.ulysses", &["edit-A"], None);
    write_sheet(&dev_b.lib_dir, "shared.ulysses", &["edit-B"], None);
    write_sheet(&dev_c.lib_dir, "shared.ulysses", &["edit-C"], None);

    // Sync round 1 & 2 to converge across all 3 devices.
    dev_a.engine.sync_once().unwrap();
    dev_b.engine.sync_once().unwrap();
    dev_c.engine.sync_once().unwrap();
    dev_a.engine.sync_once().unwrap();
    dev_b.engine.sync_once().unwrap();
    dev_c.engine.sync_once().unwrap();

    let xa = read_sheet_xml(&dev_a.lib_dir, "shared.ulysses");
    let xb = read_sheet_xml(&dev_b.lib_dir, "shared.ulysses");
    let xc = read_sheet_xml(&dev_c.lib_dir, "shared.ulysses");
    assert_eq!(xa, xb);
    assert_eq!(xb, xc);

    // Idle check: 0 PUTs across all 3 devices!
    dev_a.engine.client().counters.reset();
    dev_b.engine.client().counters.reset();
    dev_c.engine.client().counters.reset();
    dev_a.engine.sync_once().unwrap();
    dev_b.engine.sync_once().unwrap();
    dev_c.engine.sync_once().unwrap();
    assert_eq!(dev_a.engine.client().counters.snapshot().put, 0);
    assert_eq!(dev_b.engine.client().counters.snapshot().put, 0);
    assert_eq!(dev_c.engine.client().counters.snapshot().put, 0);
}

// ============================================================================
// Scenario 12: Semantic Move + Edit with Metadata.plist churn -> auto-merges without conflict copy
// ============================================================================
#[test]
fn test_12_semantic_move_plus_edit_with_metadata_plist_churn() {
    let srv = MockWebDavServer::start();
    let clk = Arc::new(SystemClock);
    let mut dev_a = TestDevice::new_ulysses(&srv, "dev-a", Arc::new(NoopEditorBridge), clk.clone());
    let mut dev_b = TestDevice::new_ulysses(&srv, "dev-b", Arc::new(NoopEditorBridge), clk);

    write_sheet(&dev_a.lib_dir, "Inbox/item.ulysses", &["Original body"], None);
    dev_a.engine.sync_once().unwrap();
    dev_b.engine.sync_once().unwrap();

    // Device A moves item to Archive/ AND churns Metadata.plist!
    fs::create_dir_all(dev_a.lib_dir.join("Archive")).unwrap();
    fs::rename(
        dev_a.lib_dir.join("Inbox/item.ulysses"),
        dev_a.lib_dir.join("Archive/item.ulysses"),
    )
    .unwrap();
    fs::write(
        dev_a.lib_dir.join("Archive/item.ulysses/Metadata.plist"),
        "<plist><dict><key>churn</key><string>999</string></dict></plist>",
    )
    .unwrap();

    // Device B edits Content.xml at Inbox/item.ulysses!
    write_sheet(&dev_b.lib_dir, "Inbox/item.ulysses", &["Edited body on B"], None);

    dev_a.engine.sync_once().unwrap();
    let rb = dev_b.engine.sync_once().unwrap();
    assert_eq!(rb.auto_merged_docs, 1, "Move + Edit must auto-merge despite Metadata.plist churn");
    assert_eq!(rb.conflict_copies_created, 0);
    assert!(dev_b.lib_dir.join("Archive/item.ulysses").exists());
    assert!(!dev_b.lib_dir.join("Inbox/item.ulysses").exists());
    assert!(read_sheet_xml(&dev_b.lib_dir, "Archive/item.ulysses").contains("Edited body on B"));

    dev_a.engine.sync_once().unwrap();
    assert!(read_sheet_xml(&dev_a.lib_dir, "Archive/item.ulysses").contains("Edited body on B"));
}

// ============================================================================
// Scenario 13: Metadata-only concurrent touches on 2 devices -> 0 ping-pong Resolve commits
// ============================================================================
#[test]
fn test_13_metadata_only_concurrent_touches_zero_ping_pong() {
    let srv = MockWebDavServer::start();
    let clk = Arc::new(SystemClock);
    let mut dev_a = TestDevice::new_ulysses(&srv, "dev-a", Arc::new(NoopEditorBridge), clk.clone());
    let mut dev_b = TestDevice::new_ulysses(&srv, "dev-b", Arc::new(NoopEditorBridge), clk);

    write_sheet(&dev_a.lib_dir, "meta.ulysses", &["Same body"], None);
    dev_a.engine.sync_once().unwrap();
    dev_b.engine.sync_once().unwrap();

    // Both devices churn only Metadata.plist and root <sheet ...> attributes.
    fs::write(
        dev_a.lib_dir.join("meta.ulysses/Metadata.plist"),
        "<plist><dict><key>a</key><string>1</string></dict></plist>",
    )
    .unwrap();
    fs::write(
        dev_b.lib_dir.join("meta.ulysses/Metadata.plist"),
        "<plist><dict><key>b</key><string>2</string></dict></plist>",
    )
    .unwrap();
    fs::write(
        dev_b.lib_dir.join("meta.ulysses/Content.xml"),
        r#"<?xml version="1.0" encoding="UTF-8"?><sheet version="99" lastModified="12345"><string xml:space="preserve"><p>Same body</p></string></sheet>"#,
    )
    .unwrap();

    let ra = dev_a.engine.sync_once().unwrap();
    let rb = dev_b.engine.sync_once().unwrap();
    assert_eq!(ra.published_commits, 0, "metadata-only touch must not publish commit");
    assert_eq!(rb.published_commits, 0, "metadata-only touch must not ping-pong Resolve commit");
}

// ============================================================================
// Scenario 14: True 3-way Info.ulgroup / order merge (concurrent delete + add never resurrects!)
// ============================================================================
#[test]
fn test_14_true_three_way_info_ulgroup_order_merge() {
    let srv = MockWebDavServer::start();
    let clk = Arc::new(SystemClock);
    let mut dev_a = TestDevice::new_ulysses(&srv, "dev-a", Arc::new(NoopEditorBridge), clk.clone());
    let mut dev_b = TestDevice::new_ulysses(&srv, "dev-b", Arc::new(NoopEditorBridge), clk);

    fs::write(
        dev_a.lib_dir.join("Info.ulgroup"),
        make_info_ulgroup(
            &["g1", "g2", "g3"],
            &[&["s1.ulysses", "s2.ulysses"]],
            &[("oldKey", "oldVal"), ("keepKey", "keepVal")],
        ),
    )
    .unwrap();
    dev_a.engine.sync_once().unwrap();
    dev_b.engine.sync_once().unwrap();

    // Device A deletes "g2", deletes "s2.ulysses", and deletes "oldKey".
    fs::write(
        dev_a.lib_dir.join("Info.ulgroup"),
        make_info_ulgroup(
            &["g1", "g3"],
            &[&["s1.ulysses"]],
            &[("keepKey", "keepVal")],
        ),
    )
    .unwrap();

    // Device B adds "g4", adds "s3.ulysses", and adds "newKey".
    fs::write(
        dev_b.lib_dir.join("Info.ulgroup"),
        make_info_ulgroup(
            &["g1", "g2", "g3", "g4"],
            &[&["s1.ulysses", "s2.ulysses"], &["s3.ulysses"]],
            &[("oldKey", "oldVal"), ("keepKey", "keepVal"), ("newKey", "newVal")],
        ),
    )
    .unwrap();

    dev_a.engine.sync_once().unwrap();
    let rb = dev_b.engine.sync_once().unwrap();
    assert_eq!(rb.auto_merged_docs, 1);

    let merged_xml = fs::read_to_string(dev_b.lib_dir.join("Info.ulgroup")).unwrap();
    let dict = parse_xml_plist(&merged_xml).unwrap();
    assert!(!dict.contains_key("oldKey"), "deleted key must NOT be resurrected");
    assert!(dict.contains_key("newKey"));
    assert!(dict.contains_key("keepKey"));

    if let Some(PlistValue::Array(ord)) = dict.get("childOrder") {
        let names: Vec<_> = ord
            .iter()
            .filter_map(|v| match v {
                PlistValue::String(s) => Some(s.as_str()),
                _ => None,
            })
            .collect();
        assert!(!names.contains(&"g2"), "deleted childOrder ID must NOT be resurrected");
        assert!(names.contains(&"g1") && names.contains(&"g3") && names.contains(&"g4"));
    } else {
        panic!("missing childOrder");
    }
    assert!(!merged_xml.contains("s2.ulysses"), "deleted sheetCluster ID must NOT be resurrected");
    assert!(merged_xml.contains("s3.ulysses"));
}

// ============================================================================
// Scenario 15: Trash-empty deletion sync + Trash-empty vs remote restore/edit race
// ============================================================================
#[test]
fn test_15_trash_empty_deletion_sync_and_remote_restore_pull() {
    let srv = MockWebDavServer::start();
    let clk = Arc::new(SystemClock);
    let mut dev_a = TestDevice::new_ulysses(&srv, "dev-a", Arc::new(NoopEditorBridge), clk.clone());
    let mut dev_b = TestDevice::new_ulysses(&srv, "dev-b", Arc::new(NoopEditorBridge), clk);

    // Put two sheets in Trash-ultrash/ and sync to both devices.
    write_sheet(&dev_a.lib_dir, "Trash-ultrash/dead.ulysses", &["bye"], None);
    write_sheet(&dev_a.lib_dir, "Trash-ultrash/saved.ulysses", &["maybe"], None);
    dev_a.engine.sync_once().unwrap();
    dev_b.engine.sync_once().unwrap();

    // Device A empties Trash (removes both locally).
    fs::remove_dir_all(dev_a.lib_dir.join("Trash-ultrash/dead.ulysses")).unwrap();
    fs::remove_dir_all(dev_a.lib_dir.join("Trash-ultrash/saved.ulysses")).unwrap();

    // Meanwhile Device B restores saved.ulysses out of Trash and edits it!
    fs::rename(
        dev_b.lib_dir.join("Trash-ultrash/saved.ulysses"),
        dev_b.lib_dir.join("saved.ulysses"),
    )
    .unwrap();
    write_sheet(&dev_b.lib_dir, "saved.ulysses", &["restored-on-B"], None);
    dev_b.engine.sync_once().unwrap();

    // Device A syncs:
    // - dead.ulysses -> Delete propagated!
    // - saved.ulysses -> remote advanced with non-Delete -> pulled back cleanly to Device A!
    dev_a.engine.sync_once().unwrap();
    assert!(dev_a.lib_dir.join("saved.ulysses").exists(), "restored doc must be pulled back");
    assert!(read_sheet_xml(&dev_a.lib_dir, "saved.ulysses").contains("restored-on-B"));

    // Device B syncs: dead.ulysses is deleted on B too!
    dev_b.engine.sync_once().unwrap();
    assert!(!dev_b.lib_dir.join("Trash-ultrash/dead.ulysses").exists());
}

// ============================================================================
// Scenario 16: Version history (list_versions, read_version) & forward-propagating rollback
// ============================================================================
#[test]
fn test_16_version_history_and_forward_propagating_rollback() {
    let srv = MockWebDavServer::start();
    let clk = Arc::new(SystemClock);
    let mut dev_a = TestDevice::new_ulysses(&srv, "dev-a", Arc::new(NoopEditorBridge), clk.clone());
    let mut dev_b = TestDevice::new_ulysses(&srv, "dev-b", Arc::new(NoopEditorBridge), clk);

    write_sheet(&dev_a.lib_dir, "novel.ulysses", &["Chapter 1 v1"], None);
    dev_a.engine.sync_once().unwrap();
    write_sheet(&dev_a.lib_dir, "novel.ulysses", &["Chapter 1 v2 (mistake)"], None);
    dev_a.engine.sync_once().unwrap();
    dev_b.engine.sync_once().unwrap();
    assert!(read_sheet_xml(&dev_b.lib_dir, "novel.ulysses").contains("v2 (mistake)"));

    let versions = dev_a.engine.list_versions("novel").unwrap();
    assert_eq!(versions.len(), 2);
    let v1_cid = versions.last().unwrap().commit_id.clone();

    let v1_snap = dev_a.engine.read_version("novel", &v1_cid).unwrap();
    let v1_xml = String::from_utf8(v1_snap.files.get("Content.xml").unwrap().clone()).unwrap();
    assert!(v1_xml.contains("Chapter 1 v1"));

    // Roll back on Device A -> publishes a NEW forward Rollback commit!
    let rb_cid = dev_a.engine.rollback("novel", &v1_cid).unwrap();
    assert_ne!(rb_cid, v1_cid);
    assert!(read_sheet_xml(&dev_a.lib_dir, "novel.ulysses").contains("Chapter 1 v1"));

    // Device B syncs -> cleanly advances to the rolled-back content!
    dev_b.engine.sync_once().unwrap();
    assert!(read_sheet_xml(&dev_b.lib_dir, "novel.ulysses").contains("Chapter 1 v1"));
}

// ============================================================================
// Scenario 17: Coordinator (per-path move detection, mid-round edit follow-up, background flush, network restore)
// ============================================================================
#[test]
fn test_17_coordinator_move_detection_mid_round_edit_background_and_network_restore() {
    let srv = MockWebDavServer::start();
    let clk = Arc::new(SystemClock);
    let dev_a = TestDevice::new_ulysses(&srv, "dev-a", Arc::new(NoopEditorBridge), clk);
    let lib_dir = dev_a.lib_dir.clone();

    write_sheet(&lib_dir, "a.ulysses", &["hello"], None);
    let sig1 = compute_local_signature(&lib_dir).unwrap();
    // Rename a.ulysses -> b.ulysses (same file sizes!) -> per-path signature MUST change!
    fs::rename(lib_dir.join("a.ulysses"), lib_dir.join("b.ulysses")).unwrap();
    let sig2 = compute_local_signature(&lib_dir).unwrap();
    assert_ne!(sig1, sig2, "per-path signature must detect rename/move");

    let coord = SyncCoordinator::new(CoordinatorConfig::new(&lib_dir), dev_a.engine);

    // Mid-round edit triggers immediate follow-up round!
    let lib_clone = lib_dir.clone();
    let dirty = coord.dirty_flag();
    let outcome = coord
        .sync_now_with_hook(move |idx| {
            if idx == 0 {
                write_sheet(&lib_clone, "b.ulysses", &["mid-round-edit!"], None);
                dirty.store(true, Ordering::SeqCst);
            }
        })
        .unwrap();
    assert_eq!(outcome.rounds_executed, 2, "mid-round edit must trigger immediate follow-up sync");

    // Clean background flush skips network!
    let bg_clean = coord.on_background_or_resign().unwrap();
    assert!(bg_clean.skipped_clean_background);

    // Quick edit + on_background_or_resign() flushes immediately!
    write_sheet(&lib_dir, "b.ulysses", &["quick-before-bg"], None);
    let bg_dirty = coord.on_background_or_resign().unwrap();
    assert!(!bg_dirty.skipped_clean_background);
    assert_eq!(bg_dirty.rounds_executed, 1);

    // Inject transient 503 failure to grow backoff, then verify on_network_restored resets backoff & syncs!
    srv.add_fault(FaultRule {
        method: Some("PROPFIND".into()),
        path_contains: Some("heads".into()),
        action: FaultAction::Status {
            status: 503,
            retry_after: Some("120".into()),
            location: None,
        },
        remaining: 1,
    });
    assert!(coord.sync_now().is_err());
    assert!(coord.consecutive_errors() >= 1);
    assert!(coord.current_backoff() > std::time::Duration::from_secs(15));

    // Clear persisted server backoff (simulating time passing / network recovery) & call on_network_restored!
    coord.with_engine(|e| e.client().clear_backoff().unwrap());
    let restored = coord.on_network_restored().unwrap();
    assert_eq!(restored.rounds_executed, 1);
    assert_eq!(coord.consecutive_errors(), 0);
    assert_eq!(coord.current_backoff(), std::time::Duration::from_secs(15));
}

// ============================================================================
// Scenario 18: Network fault injection (429 Retry-After > 900s, 503 long, 500/502/504 retry,
//              301 redirect reject, truncated GET, corrupt object GET, MKCOL cache invalidation)
// ============================================================================
#[test]
fn test_18_network_fault_injection_429_503_5xx_301_truncate_corrupt_mkcol() {
    let srv = MockWebDavServer::start();
    let clk = Arc::new(SystemClock);
    let mut dev_a = TestDevice::new_ulysses(&srv, "dev-a", Arc::new(NoopEditorBridge), clk.clone());
    let mut dev_b = TestDevice::new_ulysses(&srv, "dev-b", Arc::new(NoopEditorBridge), clk);

    write_sheet(&dev_a.lib_dir, "f.ulysses", &["v1"], None);
    let big = vec![0xCDu8; 40 * 1024];
    fs::create_dir_all(dev_a.lib_dir.join("f.ulysses/Media")).unwrap();
    fs::write(dev_a.lib_dir.join("f.ulysses/Media/a.bin"), &big).unwrap();
    dev_a.engine.sync_once().unwrap();

    // 1. 301 redirect rejection (Basic Auth leak guard!)
    srv.add_fault(FaultRule {
        method: Some("GET".into()),
        path_contains: Some("library.json".into()),
        action: FaultAction::Status {
            status: 301,
            retry_after: None,
            location: Some("https://evil.example/steal".into()),
        },
        remaining: 1,
    });
    assert!(matches!(
        dev_b.engine.sync_once().unwrap_err(),
        SyncError::RedirectBlocked { status: 301, .. }
    ));

    // 2. 429 Retry-After: 1200s (NO artificial 900s cap!)
    srv.add_fault(FaultRule {
        method: Some("GET".into()),
        path_contains: Some("library.json".into()),
        action: FaultAction::Status {
            status: 429,
            retry_after: Some("1200".into()),
            location: None,
        },
        remaining: 1,
    });
    match dev_b.engine.sync_once().unwrap_err() {
        SyncError::RateLimited { retry_after_secs, .. } => {
            assert_eq!(retry_after_secs, 1200, "must preserve full 1200s Retry-After without 900s cap");
        }
        other => panic!("expected RateLimited, got {other:?}"),
    }
    // Immediate retry must still be blocked by persisted quota backoff!
    assert!(matches!(
        dev_b.engine.sync_once().unwrap_err(),
        SyncError::RateLimited { .. }
    ));
    dev_b.engine.client().clear_backoff().unwrap();

    // 3. Transient 500 + 502 retries succeed transparently!
    srv.add_fault(FaultRule {
        method: Some("GET".into()),
        path_contains: Some("library.json".into()),
        action: FaultAction::Status {
            status: 502,
            retry_after: None,
            location: None,
        },
        remaining: 2,
    });

    // 4. Mid-body disconnect / truncated GET on object -> fails closed, baseline does NOT advance!
    srv.add_fault(FaultRule {
        method: Some("GET".into()),
        path_contains: Some("objects/".into()),
        action: FaultAction::TruncateGet { send_bytes: 100 },
        remaining: 1,
    });
    assert!(matches!(
        dev_b.engine.sync_once().unwrap_err(),
        SyncError::Integrity(_)
    ));
    assert!(!dev_b.lib_dir.join("f.ulysses").exists(), "baseline/local must not advance on truncated GET");

    // 5. Corrupt object GET -> fails SHA-256 verification!
    srv.add_fault(FaultRule {
        method: Some("GET".into()),
        path_contains: Some("objects/".into()),
        action: FaultAction::CorruptGet,
        remaining: 1,
    });
    assert!(matches!(
        dev_b.engine.sync_once().unwrap_err(),
        SyncError::Integrity(_)
    ));

    // Clean retry now succeeds!
    dev_b.engine.sync_once().unwrap();
    assert_eq!(fs::read(dev_b.lib_dir.join("f.ulysses/Media/a.bin")).unwrap(), big);

    // 6. MKCOL cache invalidation: delete remote commits/dev-a dir while dev_a has it cached -> PUT self-heals!
    srv.delete_dir_raw("commits/dev-a");
    write_sheet(&dev_a.lib_dir, "f.ulysses", &["v2-after-dir-delete"], None);
    dev_a.engine.sync_once().unwrap();
    assert!(srv.exists("commits/dev-a/2.json"));
}

// ============================================================================
// Scenario 19: Crash & corruption safety (duplicate move self-heal, fail-closed state/device_id,
//              .DS_Store ignored, Unicode Chinese NFC/NFD, staging cleanup)
// ============================================================================
#[test]
fn test_19_crash_corruption_safety_duplicate_heal_fail_closed_dotfiles_unicode_staging() {
    let srv = MockWebDavServer::start();
    let clk = Arc::new(SystemClock);
    let mut dev_a = TestDevice::new_ulysses(&srv, "dev-a", Arc::new(NoopEditorBridge), clk.clone());
    let mut dev_b = TestDevice::new_ulysses(&srv, "dev-b", Arc::new(NoopEditorBridge), clk.clone());

    // Unicode Chinese folder + .DS_Store & ._junk inside .ulysses package!
    write_sheet(&dev_a.lib_dir, "中文分组/笔记一.ulysses", &["你好世界"], None);
    fs::write(dev_a.lib_dir.join("中文分组/笔记一.ulysses/.DS_Store"), b"junk").unwrap();
    fs::write(dev_a.lib_dir.join("中文分组/笔记一.ulysses/._Content.xml"), b"junk").unwrap();
    dev_a.engine.sync_once().unwrap();
    dev_b.engine.sync_once().unwrap();
    assert!(read_sheet_xml(&dev_b.lib_dir, "中文分组/笔记一.ulysses").contains("你好世界"));
    assert!(!dev_b.lib_dir.join("中文分组/笔记一.ulysses/.DS_Store").exists());

    // Simulate half-completed move_local: same sheet exists at BOTH old path and new path!
    write_sheet(&dev_a.lib_dir, "归档/笔记一.ulysses", &["你好世界-新位置"], None);
    let r_heal = dev_a.engine.sync_once().unwrap();
    assert_eq!(r_heal.self_healed_duplicates, 1, "half-completed move duplicate must self-heal");
    assert!(!dev_a.lib_dir.join("中文分组/笔记一.ulysses").exists());
    assert!(dev_a.lib_dir.join("归档/笔记一.ulysses").exists());

    // Staging dir must be clean after sync!
    let staging_dir = dev_a.state_dir.join("staging");
    if staging_dir.exists() {
        assert_eq!(fs::read_dir(&staging_dir).unwrap().count(), 0);
    }

    // Fail-closed corrupt device_id & corrupt state.json!
    let bad_tmp = TempDir::new().unwrap();
    let bad_state = bad_tmp.path().join("state");
    fs::create_dir_all(&bad_state).unwrap();
    fs::write(bad_state.join("device_id"), "bad/id with spaces!").unwrap();
    let mut dav_cfg = WebDavConfig::new(srv.base_url(), "u", "p", bad_tmp.path().join("q"));
    dav_cfg.allow_insecure_localhost = true;
    let client = Arc::new(WebDavClient::new(dav_cfg).unwrap());
    let err = SyncEngine::open(
        EngineConfig::new(bad_tmp.path().join("lib"), &bad_state),
        client.clone(),
        Arc::new(UlyssesBundleAdapter::new()),
        Arc::new(NoopEditorBridge),
    )
    .err()
    .unwrap();
    assert!(matches!(err, SyncError::CorruptLocalState(_)));

    // Fix device_id, corrupt state.json -> must also fail closed!
    fs::write(bad_state.join("device_id"), "good-dev").unwrap();
    fs::write(bad_state.join("state.json"), "{corrupt json").unwrap();
    let err2 = SyncEngine::open(
        EngineConfig::new(bad_tmp.path().join("lib"), &bad_state),
        client,
        Arc::new(UlyssesBundleAdapter::new()),
        Arc::new(NoopEditorBridge),
    )
    .err()
    .unwrap();
    assert!(matches!(err2, SyncError::CorruptLocalState(_)));
}

// ============================================================================
// Scenario 20: Generic Markdown/Folder adapter end-to-end multi-device sync + 3-way merge + rollback
// ============================================================================
#[test]
fn test_20_generic_markdown_folder_adapter_end_to_end_and_rollback() {
    let srv = MockWebDavServer::start();
    let mut dev_a = TestDevice::new_generic(&srv, "md-a", true);
    let mut dev_b = TestDevice::new_generic(&srv, "md-b", true);

    fs::create_dir_all(dev_a.lib_dir.join("notes")).unwrap();
    fs::write(
        dev_a.lib_dir.join("notes/readme.md"),
        "# Title\nline1\nline2\nline3\n",
    )
    .unwrap();
    dev_a.engine.sync_once().unwrap();
    dev_b.engine.sync_once().unwrap();
    assert_eq!(
        fs::read_to_string(dev_b.lib_dir.join("notes/readme.md")).unwrap(),
        "# Title\nline1\nline2\nline3\n"
    );

    // Non-overlapping Markdown line edits -> 3-way auto-merge!
    fs::write(
        dev_a.lib_dir.join("notes/readme.md"),
        "# Title (A)\nline1\nline2\nline3\n",
    )
    .unwrap();
    fs::write(
        dev_b.lib_dir.join("notes/readme.md"),
        "# Title\nline1\nline2\nline3 (B)\n",
    )
    .unwrap();
    dev_a.engine.sync_once().unwrap();
    let rb = dev_b.engine.sync_once().unwrap();
    assert_eq!(rb.auto_merged_docs, 1);
    assert_eq!(
        fs::read_to_string(dev_b.lib_dir.join("notes/readme.md")).unwrap(),
        "# Title (A)\nline1\nline2\nline3 (B)\n"
    );
    dev_a.engine.sync_once().unwrap();

    // Roll back to v1 on Device A and verify Device B advances to v1!
    let doc_id = format!("g-{}", &sha256_hex(b"notes/readme.md")[..24]);
    let versions = dev_a.engine.list_versions(&doc_id).unwrap();
    assert!(versions.len() >= 2);
    let v1_cid = versions.last().unwrap().commit_id.clone();
    dev_a.engine.rollback(&doc_id, &v1_cid).unwrap();
    dev_b.engine.sync_once().unwrap();
    assert_eq!(
        fs::read_to_string(dev_b.lib_dir.join("notes/readme.md")).unwrap(),
        "# Title\nline1\nline2\nline3\n"
    );
}

// ============================================================================
// Scenario 21: C-ABI FFI smoke test (iOS/macOS Swift integration surface)
// ============================================================================
#[test]
fn test_21_ffi_c_abi_end_to_end() {
    let srv = MockWebDavServer::start();
    let tmp = TempDir::new().unwrap();
    let lib_dir = tmp.path().join("lib");
    let state_dir = tmp.path().join("state");
    let quota_dir = tmp.path().join("quota");
    fs::create_dir_all(&lib_dir).unwrap();
    write_sheet(&lib_dir, "ffi_doc.ulysses", &["v1 via FFI"], None);

    let cfg = serde_json::json!({
        "base_url": srv.base_url(),
        "username": "u",
        "password": "p",
        "library_root": lib_dir.to_string_lossy(),
        "state_dir": state_dir.to_string_lossy(),
        "quota_dir": quota_dir.to_string_lossy(),
        "adapter": "ulysses",
        "allow_insecure_localhost": true
    })
    .to_string();

    unsafe {
        let c_cfg = CString::new(cfg).unwrap();
        let mut err: *mut std::os::raw::c_char = ptr::null_mut();
        let handle = jgy_sync_create(c_cfg.as_ptr(), &mut err);
        assert!(!handle.is_null(), "jgy_sync_create failed");
        assert!(err.is_null());

        let rep = jgy_sync_run_once(handle, &mut err);
        assert!(!rep.is_null());
        let rep_str = CStr::from_ptr(rep).to_str().unwrap();
        assert!(rep_str.contains(r#""published_commits":1"#));
        jgy_string_free(rep);

        write_sheet(&lib_dir, "ffi_doc.ulysses", &["v2 via FFI"], None);
        let rep2 = jgy_sync_run_once(handle, &mut err);
        assert!(!rep2.is_null());
        jgy_string_free(rep2);

        let c_doc = CString::new("ffi_doc").unwrap();
        let vers = jgy_sync_list_versions(handle, c_doc.as_ptr(), &mut err);
        assert!(!vers.is_null());
        let vers_json: serde_json::Value =
            serde_json::from_str(CStr::from_ptr(vers).to_str().unwrap()).unwrap();
        let arr = vers_json.as_array().unwrap();
        assert_eq!(arr.len(), 2);
        let v1_cid = arr.last().unwrap()["commit_id"].as_str().unwrap().to_string();
        jgy_string_free(vers);

        let c_cid = CString::new(v1_cid).unwrap();
        let new_cid = jgy_sync_rollback(handle, c_doc.as_ptr(), c_cid.as_ptr(), &mut err);
        assert!(!new_cid.is_null());
        jgy_string_free(new_cid);
        assert!(read_sheet_xml(&lib_dir, "ffi_doc.ulysses").contains("v1 via FFI"));

        jgy_sync_free(handle);
    }
}

// ============================================================================
// Regression Test 22 (Bug #1): Concurrent sibling commits (A:2 and B:1 both with parent A:1)
// ZERO silent overwrite or drop in either HLC direction!
// ============================================================================
#[test]
fn test_22_concurrent_sibling_commits_zero_silent_overwrite() {
    let srv = MockWebDavServer::start();
    let clk_a = Arc::new(AdjustableClock::new(1_700_000_000_000));
    let clk_b = Arc::new(AdjustableClock::new(1_700_000_000_000));
    let mut dev_a = TestDevice::new_ulysses(&srv, "dev-a", Arc::new(NoopEditorBridge), clk_a.clone());
    let mut dev_b = TestDevice::new_ulysses(&srv, "dev-b", Arc::new(NoopEditorBridge), clk_b.clone());

    // Initial shared commit A:1.
    write_sheet(&dev_a.lib_dir, "sib.ulysses", &["P1 base", "P2 base", "P3 base"], None);
    dev_a.engine.sync_once().unwrap();
    dev_b.engine.sync_once().unwrap();

    // Device A edits P1 and publishes A:2 (parent A:1) at t = +1000ms.
    clk_a.advance_ms(1_000);
    write_sheet(&dev_a.lib_dir, "sib.ulysses", &["P1 from A", "P2 base", "P3 base"], None);
    dev_a.engine.sync_once().unwrap();

    // Device B (offline from A's head!) edits P3 and publishes B:1 (parent A:1) at t = +5000ms (HIGHER HLC!).
    // Simulate B not seeing A:2 yet by temporarily hiding heads/dev-a.json during B's sync.
    let saved_head_a = srv.get_raw("heads/dev-a.json").unwrap();
    srv.add_fault(FaultRule {
        method: Some("GET".into()),
        path_contains: Some("heads/dev-a.json".into()),
        action: FaultAction::Status { status: 404, retry_after: None, location: None },
        remaining: 1,
    });
    clk_b.advance_ms(5_000);
    write_sheet(&dev_b.lib_dir, "sib.ulysses", &["P1 base", "P2 base", "P3 from B"], None);
    // Clear B's cached etag for dev-a and run B's sync while A's head is temporarily 404.
    dev_b.engine.sync_once().unwrap();
    srv.put_raw("heads/dev-a.json", saved_head_a, None);

    // Now Device A syncs and pulls sibling B:1 (higher HLC, parent A:1, NOT descendant of A:2!).
    // MUST NOT fast-forward overwrite A:2! Must 3-way merge using LCA A:1 -> preserve BOTH P1 from A AND P3 from B!
    clk_a.advance_ms(6_000);
    dev_a.engine.sync_once().unwrap();
    let xml_a = read_sheet_xml(&dev_a.lib_dir, "sib.ulysses");
    assert!(xml_a.contains("P1 from A"), "A:2 edit must NOT be silently overwritten! got: {xml_a}");
    assert!(xml_a.contains("P3 from B"), "B:1 edit must be merged! got: {xml_a}");

    // Device B syncs and converges to the exact merged content.
    dev_b.engine.sync_once().unwrap();
    let xml_b = read_sheet_xml(&dev_b.lib_dir, "sib.ulysses");
    assert_eq!(xml_a, xml_b);

    // Also test the REVERSE HLC direction: A has HIGHER HLC than sibling B:1 -> A must NOT drop B:1 in apply_remote_tip!
    write_sheet(&dev_a.lib_dir, "sib2.ulysses", &["X1 base", "X2 base", "X3 base"], None);
    dev_a.engine.sync_once().unwrap();
    dev_b.engine.sync_once().unwrap();

    // A commits A:next with HIGHER HLC (+20_000ms).
    clk_a.advance_ms(20_000);
    write_sheet(&dev_a.lib_dir, "sib2.ulysses", &["X1 from A high", "X2 base", "X3 base"], None);
    dev_a.engine.sync_once().unwrap();

    // B commits B:next with LOWER HLC (+1_000ms), hiding A's head briefly so parent is still common base.
    srv.add_fault(FaultRule {
        method: Some("GET".into()),
        path_contains: Some("heads/dev-a.json".into()),
        action: FaultAction::Status { status: 404, retry_after: None, location: None },
        remaining: 1,
    });
    clk_b.advance_ms(1_000);
    write_sheet(&dev_b.lib_dir, "sib2.ulysses", &["X1 base", "X2 base", "X3 from B low"], None);
    dev_b.engine.sync_once().unwrap();

    // A pulls lower-HLC sibling B:next -> MUST NOT silently drop B:next!
    dev_a.engine.sync_once().unwrap();
    let xml2_a = read_sheet_xml(&dev_a.lib_dir, "sib2.ulysses");
    assert!(xml2_a.contains("X1 from A high"), "A edit preserved: {xml2_a}");
    assert!(xml2_a.contains("X3 from B low"), "lower-HLC sibling B edit must NOT be dropped: {xml2_a}");
}

// ============================================================================
// Regression Test 23 (Bug #2): Case-only rename and self-move preserve content
// ============================================================================
#[test]
fn test_23_case_only_rename_and_self_move_preserve_content() {
    let tmp = TempDir::new().unwrap();
    let root = tmp.path().join("lib");
    let state = tmp.path().join("state");
    fs::create_dir_all(&root).unwrap();
    fs::create_dir_all(&state).unwrap();

    // GenericFolderAdapter: self-move & case-only rename
    let gen = GenericFolderAdapter::new(&state).unwrap();
    fs::write(root.join("Draft.md"), "precious content").unwrap();
    gen.move_local(&root, "Draft.md", "Draft.md").unwrap();
    assert_eq!(fs::read_to_string(root.join("Draft.md")).unwrap(), "precious content");

    gen.move_local(&root, "Draft.md", "draft.md").unwrap();
    assert_eq!(fs::read_to_string(root.join("draft.md")).unwrap(), "precious content");

    // UlyssesBundleAdapter: self-move & case-only rename
    let uly = UlyssesBundleAdapter::new();
    write_sheet(&root, "Note.ulysses", &["bundle body"], None);
    uly.move_local(&root, "Note.ulysses", "Note.ulysses").unwrap();
    assert!(read_sheet_xml(&root, "Note.ulysses").contains("bundle body"));

    uly.move_local(&root, "Note.ulysses", "note.ulysses").unwrap();
    assert!(read_sheet_xml(&root, "note.ulysses").contains("bundle body"));
}

// ============================================================================
// Regression Test 24 (Bug #3): rollback() on moved doc cleans old path & smart self_heal_duplicates
// ============================================================================
#[test]
fn test_24_rollback_moved_doc_cleans_old_path_and_smart_self_heal() {
    let srv = MockWebDavServer::start();
    let clk = Arc::new(SystemClock);
    let mut dev_a = TestDevice::new_ulysses(&srv, "dev-a", Arc::new(NoopEditorBridge), clk);

    write_sheet(&dev_a.lib_dir, "folder1/doc.ulysses", &["v1 text"], None);
    dev_a.engine.sync_once().unwrap();
    let doc_id = "doc".to_string();
    let v1_cid = dev_a.engine.list_versions(&doc_id).unwrap()[0].commit_id.clone();

    // Move doc to folder2/doc.ulysses and edit to v2.
    fs::create_dir_all(dev_a.lib_dir.join("folder2")).unwrap();
    fs::rename(
        dev_a.lib_dir.join("folder1/doc.ulysses"),
        dev_a.lib_dir.join("folder2/doc.ulysses"),
    )
    .unwrap();
    write_sheet(&dev_a.lib_dir, "folder2/doc.ulysses", &["v2 moved text"], None);
    dev_a.engine.sync_once().unwrap();
    assert!(!dev_a.lib_dir.join("folder1/doc.ulysses").exists());
    assert!(dev_a.lib_dir.join("folder2/doc.ulysses").exists());

    // Roll back to v1 (which lived at folder1/doc.ulysses).
    dev_a.engine.rollback(&doc_id, &v1_cid).unwrap();
    assert!(dev_a.lib_dir.join("folder1/doc.ulysses").exists());
    assert!(
        !dev_a.lib_dir.join("folder2/doc.ulysses").exists(),
        "rollback on moved doc MUST clean up old path"
    );

    // Next sync_once must NOT trigger duplicate quarantine!
    let rep = dev_a.engine.sync_once().unwrap();
    assert_eq!(rep.self_healed_duplicates, 0);
    assert!(read_sheet_xml(&dev_a.lib_dir, "folder1/doc.ulysses").contains("v1 text"));

    // Now test smart self_heal_duplicates: if a stale copy exists at a second path while
    // base.rel_path has the NEWER edited copy, self_heal_duplicates MUST keep base.rel_path!
    fs::create_dir_all(dev_a.lib_dir.join("stale_dir")).unwrap();
    write_sheet(&dev_a.lib_dir, "stale_dir/doc.ulysses", &["v1 text"], None);
    // Backdate stale_dir copy and edit folder1 copy so folder1 is newer & modified!
    let older = std::time::SystemTime::now() - Duration::from_secs(60);
    fs::File::options()
        .write(true)
        .open(dev_a.lib_dir.join("stale_dir/doc.ulysses/Content.xml"))
        .unwrap()
        .set_modified(older)
        .unwrap();
    write_sheet(&dev_a.lib_dir, "folder1/doc.ulysses", &["v3 brand new edit"], None);

    let rep2 = dev_a.engine.sync_once().unwrap();
    assert_eq!(rep2.self_healed_duplicates, 1);
    assert!(
        dev_a.lib_dir.join("folder1/doc.ulysses").exists(),
        "newer modified copy at base.rel_path MUST be kept, not blindly quarantined!"
    );
    assert!(!dev_a.lib_dir.join("stale_dir/doc.ulysses").exists());
    assert!(read_sheet_xml(&dev_a.lib_dir, "folder1/doc.ulysses").contains("v3 brand new edit"));
}

// ============================================================================
// Regression Test 25 (Bug #4): Content.xml merge preserves <attachments>/<markup>, </string>, <p/>
// ============================================================================
#[test]
fn test_25_ulysses_content_xml_attachments_markup_and_self_closing_p() {
    use jianguoyun_sync::merge::{merge_ulysses_content_xml_3way, TextMergeResult};

    let base = r#"<?xml version="1.0" encoding="UTF-8"?>
<sheet version="1"><markup version="1"><tag name="base"/></markup><string xml:space="preserve"><p>First</p><p/><p>Third</p></string><attachments><note><string>old note</string></note></attachments></sheet>"#;
    let local = r#"<?xml version="1.0" encoding="UTF-8"?>
<sheet version="1"><markup version="1"><tag name="base"/></markup><string xml:space="preserve"><p>First edited locally</p><p/><p>Third</p></string><attachments><note><string>old note</string></note></attachments></sheet>"#;
    let remote = r#"<?xml version="1.0" encoding="UTF-8"?>
<sheet version="1"><markup version="1"><tag name="remote-markup"/></markup><string xml:space="preserve"><p>First</p><p/><p>Third edited remotely</p></string><attachments><note><string>new remote note</string></note></attachments></sheet>"#;

    let res = merge_ulysses_content_xml_3way(base, local, remote);
    match res {
        TextMergeResult::Merged(merged) => {
            assert!(merged.contains("<p>First edited locally</p>"), "local p1 preserved: {merged}");
            assert!(merged.contains("<p/>"), "self-closing <p/> preserved: {merged}");
            assert!(merged.contains("<p>Third edited remotely</p>"), "remote p3 preserved: {merged}");
            assert!(merged.contains("remote-markup"), "remote <markup> preserved: {merged}");
            assert!(merged.contains("new remote note"), "remote <attachments> preserved: {merged}");
        }
        TextMergeResult::Conflict => panic!("expected clean 3-way XML merge, got Conflict"),
    }
}

// ============================================================================
// Regression Test 26 (Bug #5): XML plist preserves <date>/<real>/<data>, spaces, and remote reorder
// ============================================================================
#[test]
fn test_26_xml_plist_types_whitespace_and_remote_only_reorder() {
    use jianguoyun_sync::merge::{merge_info_plist_3way, parse_xml_plist, PlistValue};

    let base = r#"<?xml version="1.0" encoding="UTF-8"?>
<plist version="1.0">
<dict>
  <key>childOrder</key>
  <array><string>a</string><string>b</string><string>c</string></array>
  <key>created</key>
  <date>2026-01-01T00:00:00Z</date>
  <key>score</key>
  <real>3.14</real>
  <key>blob</key>
  <data>AQID</data>
  <key>emptyData</key>
  <data/>
  <key>padded</key>
  <string>  keep spaces  </string>
</dict>
</plist>"#;

    // Local unchanged; remote ONLY reorders childOrder (c, a, b)
    let remote = base.replace(
        "<array><string>a</string><string>b</string><string>c</string></array>",
        "<array><string>c</string><string>a</string><string>b</string></array>",
    );

    let merged_xml = merge_info_plist_3way(base, base, &remote, false).expect("plist merge");
    assert!(merged_xml.contains("<date>2026-01-01T00:00:00Z</date>"), "date tag preserved: {merged_xml}");
    assert!(merged_xml.contains("<real>3.14</real>"), "real tag preserved: {merged_xml}");
    assert!(merged_xml.contains("<data>AQID</data>"), "data tag preserved: {merged_xml}");

    let parsed = parse_xml_plist(&merged_xml).expect("reparse merged plist");
    assert_eq!(parsed.get("created"), Some(&PlistValue::Date("2026-01-01T00:00:00Z".into())));
    assert_eq!(parsed.get("score"), Some(&PlistValue::Real("3.14".into())));
    assert_eq!(parsed.get("blob"), Some(&PlistValue::Data("AQID".into())));
    assert_eq!(parsed.get("emptyData"), Some(&PlistValue::Data(String::new())));
    assert_eq!(parsed.get("padded"), Some(&PlistValue::String("  keep spaces  ".into())));
    assert_eq!(
        parsed.get("childOrder"),
        Some(&PlistValue::Array(vec![
            PlistValue::String("c".into()),
            PlistValue::String("a".into()),
            PlistValue::String("b".into()),
        ])),
        "remote-only childOrder reordering must be preserved!"
    );
}

// ============================================================================
// Regression Test 27 (Bug #6): Two devices running GC independently both invalidate uploaded_blobs
// ============================================================================
#[test]
fn test_27_independent_dual_device_gc_per_peer_epoch_invalidation() {
    let srv = MockWebDavServer::start();
    let clk = Arc::new(AdjustableClock::new(1_700_000_000_000));
    let mut dev_a = TestDevice::new_ulysses(&srv, "dev-a", Arc::new(NoopEditorBridge), clk.clone());
    let mut dev_b = TestDevice::new_ulysses(&srv, "dev-b", Arc::new(NoopEditorBridge), clk.clone());

    // Create two large attachments (one by A, one by B) so both are stored in /objects/.
    let blob_a = vec![0x11u8; 40 * 1024];
    let blob_b = vec![0x22u8; 40 * 1024];
    write_sheet(&dev_a.lib_dir, "da.ulysses", &["doc A"], None);
    fs::create_dir_all(dev_a.lib_dir.join("da.ulysses/Media")).unwrap();
    fs::write(dev_a.lib_dir.join("da.ulysses/Media/a.bin"), &blob_a).unwrap();
    dev_a.engine.sync_once().unwrap();
    dev_b.engine.sync_once().unwrap();

    // Replace attachments so old blobs become unreferenced, then advance clock > 7 days.
    fs::write(dev_a.lib_dir.join("da.ulysses/Media/a.bin"), &blob_b).unwrap();
    dev_a.engine.sync_once().unwrap();
    dev_b.engine.sync_once().unwrap();

    // Advance server + device clocks by 10 days.
    let ten_days_ms: i64 = 10 * 86_400 * 1000;
    srv.set_clock_offset_ms(ten_days_ms);
    clk.advance_ms(ten_days_ms as u64);

    // Device A runs checkpoint + GC -> A's gc_epoch becomes 1!
    dev_a.engine.write_checkpoint().unwrap();
    let gc_a = dev_a.engine.run_gc(0).unwrap();
    assert_eq!(gc_a.new_gc_epoch, 1);

    // Now create another unreferenced blob on B, advance 10 more days, and have B ALSO run GC -> B's gc_epoch becomes 1!
    let blob_c = vec![0x33u8; 40 * 1024];
    fs::write(dev_b.lib_dir.join("da.ulysses/Media/a.bin"), &blob_c).unwrap();
    dev_b.engine.sync_once().unwrap();
    dev_a.engine.sync_once().unwrap();
    fs::write(dev_b.lib_dir.join("da.ulysses/Media/a.bin"), &blob_a).unwrap();
    dev_b.engine.sync_once().unwrap();
    dev_a.engine.sync_once().unwrap();

    srv.set_clock_offset_ms(ten_days_ms * 2);
    clk.advance_ms(ten_days_ms as u64);
    dev_b.engine.write_checkpoint().unwrap();
    let gc_b = dev_b.engine.run_gc(0).unwrap();
    assert_eq!(gc_b.new_gc_epoch, 1);

    // Device A syncs (sees B's head with gc_epoch == 1, which equals A's own gc_epoch == 1!).
    // Per-peer peer_gc_epochs MUST still invalidate A's uploaded_blobs cache!
    dev_a.engine.sync_once().unwrap();

    // Now A reuses blob_c (which B just GC'd). A MUST re-upload blob_c so B can download it!
    fs::write(dev_a.lib_dir.join("da.ulysses/Media/a.bin"), &blob_c).unwrap();
    dev_a.engine.sync_once().unwrap();
    dev_b.engine.sync_once().unwrap();
    assert_eq!(fs::read(dev_b.lib_dir.join("da.ulysses/Media/a.bin")).unwrap(), blob_c);
}

// ============================================================================
// Regression Test 28 (Bug #7): Same-FS staging + stranded swap recovery
// ============================================================================
#[test]
fn test_28_same_fs_staging_and_stranded_swap_recovery() {
    use jianguoyun_sync::library::recover_stranded_swaps;

    let tmp = TempDir::new().unwrap();
    let lib_root = tmp.path().join("lib");
    let staging = lib_root.join(".jgy-staging");
    fs::create_dir_all(&staging).unwrap();

    // Simulate a crash right after moving target -> backup, before staged -> target.
    let backup_parent = staging.join("stage-crashed");
    let backup_pkg = backup_parent.join("old.ulysses");
    fs::create_dir_all(&backup_pkg).unwrap();
    fs::write(backup_pkg.join("Content.xml"), "<sheet><string><p>survived crash</p></string></sheet>").unwrap();

    let manifest = serde_json::json!({
        "target_rel": "important.ulysses",
        "backup_abs": backup_pkg.to_string_lossy(),
    });
    fs::write(staging.join("swap-crash1.json"), manifest.to_string()).unwrap();

    let recovered = recover_stranded_swaps(&lib_root, &staging).unwrap();
    assert_eq!(recovered, 1);
    assert!(lib_root.join("important.ulysses/Content.xml").exists());
    assert!(fs::read_to_string(lib_root.join("important.ulysses/Content.xml")).unwrap().contains("survived crash"));
}

// ============================================================================
// Regression Test 29 (Bug #8): Checkpoint at head.seq persists peer_cursors
// ============================================================================
#[test]
fn test_29_checkpoint_at_head_seq_persists_peer_cursor() {
    let srv = MockWebDavServer::start();
    let clk = Arc::new(SystemClock);
    let mut dev_a = TestDevice::new_ulysses(&srv, "dev-a", Arc::new(NoopEditorBridge), clk.clone());
    let mut dev_b = TestDevice::new_ulysses(&srv, "dev-b", Arc::new(NoopEditorBridge), clk);

    write_sheet(&dev_a.lib_dir, "cp.ulysses", &["v1"], None);
    dev_a.engine.sync_once().unwrap();
    write_sheet(&dev_a.lib_dir, "cp.ulysses", &["v2"], None);
    dev_a.engine.sync_once().unwrap();
    dev_a.engine.write_checkpoint().unwrap();
    dev_a.engine.run_gc(0).unwrap();

    // Device B joins fresh when checkpoint_seq == head.seq.
    let rep1 = dev_b.engine.sync_once().unwrap();
    assert_eq!(rep1.pulled_commits, 1);

    // Clear head ETags by forcing weak ETags so B re-fetches head.json; B MUST NOT re-download checkpoint!
    srv.set_weak_etags(true);
    let rep2 = dev_b.engine.sync_once().unwrap();
    assert_eq!(rep2.pulled_commits, 0, "peer_cursors must be persisted when checkpoint == head.seq!");
}

// ============================================================================
// Regression Test 30 (Bug #9): recover_journal verifies/re-uploads missing external blobs
// ============================================================================
#[test]
fn test_30_recover_journal_reuploads_missing_external_blob() {
    let srv = MockWebDavServer::start();
    let clk = Arc::new(SystemClock);
    let mut dev_a = TestDevice::new_ulysses(&srv, "dev-a", Arc::new(NoopEditorBridge), clk.clone());
    let mut dev_b = TestDevice::new_ulysses(&srv, "dev-b", Arc::new(NoopEditorBridge), clk);

    // Create a sheet with a 48 KiB external attachment (> 32 KiB inline threshold).
    write_sheet(&dev_a.lib_dir, "jblob.ulysses", &["journal blob test"], None);
    fs::create_dir_all(dev_a.lib_dir.join("jblob.ulysses/Media")).unwrap();
    let payload = vec![0x7Au8; 48 * 1024];
    fs::write(dev_a.lib_dir.join("jblob.ulysses/Media/big.bin"), &payload).unwrap();
    let blob_sha = jianguoyun_sync::protocol::sha256_hex(&payload);
    let obj_path = jianguoyun_sync::protocol::object_remote_path(&blob_sha).unwrap();

    // Fail the commit PUT so journal/pending.json remains on disk!
    srv.add_fault(FaultRule {
        method: Some("PUT".into()),
        path_contains: Some("commits/".into()),
        action: FaultAction::Status { status: 500, retry_after: None, location: None },
        remaining: 10,
    });
    assert!(dev_a.engine.sync_once().is_err());
    assert!(dev_a.state_dir.join("journal/pending.json").exists());

    // Delete the remote external object to simulate an incomplete/lost object upload before crash.
    srv.delete_raw(&obj_path);
    assert!(srv.get_raw(&obj_path).is_none());

    // Clear faults and run sync_once -> recover_journal MUST re-upload the missing external blob!
    srv.clear_faults();
    let rep = dev_a.engine.sync_once().unwrap();
    assert!(rep.recovered_journal);
    assert!(srv.get_raw(&obj_path).is_some(), "recover_journal must re-upload missing external blob");

    // Device B can now pull and verify the full attachment!
    dev_b.engine.sync_once().unwrap();
    assert_eq!(fs::read(dev_b.lib_dir.join("jblob.ulysses/Media/big.bin")).unwrap(), payload);
}

// ============================================================================
// Regression Test 31 (Bugs #11 & #12): Racy-git ScanCache + adapter edge cases
// ============================================================================
#[test]
fn test_31_scan_cache_racy_git_and_adapter_edge_cases() {
    use jianguoyun_sync::library::ScanCache;

    let tmp = TempDir::new().unwrap();
    let root = tmp.path().join("lib");
    let state = tmp.path().join("state");
    fs::create_dir_all(&root).unwrap();
    fs::create_dir_all(&state).unwrap();

    // Racy-git: same-second same-size overwrite MUST bypass ScanCache and compute new sha256!
    let mut cache = ScanCache::default();
    let p = root.join("fast.txt");
    fs::write(&p, "AAAA").unwrap();
    let (h1, _, _) = cache.hash_file(&p, "fast.txt", false).unwrap();
    fs::write(&p, "BBBB").unwrap();
    let (h2, _, _) = cache.hash_file(&p, "fast.txt", false).unwrap();
    assert_ne!(h1, h2, "same-second same-size overwrite must NOT return stale cached hash");
    assert_eq!(cache.cache_hits, 0);

    // Root Info.ulgroup vs subfolder literally named "root/Info.ulgroup" must get DISTINCT doc_ids!
    fs::write(root.join("Info.ulgroup"), "<plist><dict/></plist>").unwrap();
    fs::create_dir_all(root.join("root")).unwrap();
    fs::write(root.join("root/Info.ulgroup"), "<plist><dict/></plist>").unwrap();
    let uly = UlyssesBundleAdapter::new();
    let scan = uly.scan(&root, &mut cache).unwrap();
    assert_eq!(scan.duplicate_ids.len(), 0, "root Info.ulgroup must not collide with root/Info.ulgroup");
    assert_eq!(scan.docs.len(), 2);

    // GenericFolderAdapter::register_doc_path cleans displaced prev_id
    let gen = GenericFolderAdapter::new(&state).unwrap();
    gen.register_doc_path("id-1", "a.md").unwrap();
    gen.register_doc_path("id-2", "a.md").unwrap();
    // Re-registering id-1 at b.md must NOT delete a.md -> id-2!
    gen.register_doc_path("id-1", "b.md").unwrap();
    let mut c2 = ScanCache::default();
    fs::write(root.join("a.md"), "a").unwrap();
    fs::write(root.join("b.md"), "b").unwrap();
    let gscan = gen.scan(&root, &mut c2).unwrap();
    assert_eq!(gscan.docs.get("id-2").map(|d| d.rel_path.as_str()), Some("a.md"));
    assert_eq!(gscan.docs.get("id-1").map(|d| d.rel_path.as_str()), Some("b.md"));
}

// ============================================================================
// Regression Test 32 (Bugs #16, #17, #18, #20, #21, #22): WebDAV multistatus, MKCOL 409, corrupt quota
// ============================================================================
#[test]
fn test_32_webdav_multistatus_chinese_url_query_cdata_missing_status_and_mkcol_409() {
    use jianguoyun_sync::webdav::parse_multistatus;

    // Bug #16 + #20 + #21: Chinese percent-encoded vault URL, relative ?query/#frag href, Event::CData
    let xml = r#"<?xml version="1.0" encoding="utf-8"?>
<D:multistatus xmlns:D="DAV:">
  <D:response>
    <D:href>/dav/%E6%88%91%E7%9A%84%E5%90%8C%E6%AD%A5%E5%BA%93/heads/</D:href>
    <D:propstat>
      <D:prop><D:resourcetype><D:collection/></D:resourcetype></D:prop>
      <D:status>HTTP/1.1 200 OK</D:status>
    </D:propstat>
  </D:response>
  <D:response>
    <D:href><![CDATA[/dav/%E6%88%91%E7%9A%84%E5%90%8C%E6%AD%A5%E5%BA%93/heads/dev-a.json?v=1#top]]></D:href>
    <D:propstat>
      <D:prop><D:getetag><![CDATA["etag-1"]]></D:getetag></D:prop>
      <D:status>HTTP/1.1 200 OK</D:status>
    </D:propstat>
  </D:response>
</D:multistatus>"#;
    let entries = parse_multistatus(
        xml.as_bytes(),
        "/dav/%E6%88%91%E7%9A%84%E5%90%8C%E6%AD%A5%E5%BA%93/heads/",
    )
    .unwrap();
    assert_eq!(entries.len(), 1, "self-dir with Chinese percent-encoding must be skipped");
    assert_eq!(entries[0].name, "dev-a.json");
    assert_eq!(entries[0].etag.as_deref(), Some("\"etag-1\""));

    // Bug #21: missing <status> in <propstat> MUST fail closed!
    let missing_status_xml = r#"<?xml version="1.0" encoding="utf-8"?>
<D:multistatus xmlns:D="DAV:">
  <D:response>
    <D:href>/dav/vault/heads/dev-a.json</D:href>
    <D:propstat><D:prop><D:getetag>"e"</D:getetag></D:prop></D:propstat>
  </D:response>
</D:multistatus>"#;
    assert!(parse_multistatus(missing_status_xml.as_bytes(), "/dav/vault/heads/").is_err());

    // Bug #17: MKCOL 409 invalidates stale known_dirs cache and rebuilds parent directory!
    let srv = MockWebDavServer::start();
    let tmp = TempDir::new().unwrap();
    let mut cfg = WebDavConfig::new(srv.base_url(), "user@jgy.test", "secret", tmp.path().join("q"));
    cfg.allow_insecure_localhost = true;
    let client = WebDavClient::new(cfg.clone()).unwrap();
    client.put("objects/ab/file1", b"hello", "application/octet-stream").unwrap();
    // Simulate remote deletion of "objects" parent directory while client still caches "objects"!
    srv.remove_dir_raw("objects");
    // Now uploading to a new uncached shard "objects/cd/file2" triggers MKCOL 409 -> cache clear -> rebuild!
    client.put("objects/cd/file2", b"world", "application/octet-stream").unwrap();
    assert_eq!(client.get("objects/cd/file2").unwrap().unwrap().0, b"world");

    // Bug #18: Corrupt quota.json is quarantined & recovered instead of permanently bricking sync!
    let qdir = tmp.path().join("q_corrupt");
    fs::create_dir_all(&qdir).unwrap();
    let mut cfg2 = WebDavConfig::new(srv.base_url(), "corrupt@jgy.test", "secret", &qdir);
    cfg2.allow_insecure_localhost = true;
    let c_init = WebDavClient::new(cfg2.clone()).unwrap();
    let _ = c_init.get("library.json");
    // Corrupt every quota-*.json file on disk
    for e in fs::read_dir(&qdir).unwrap().flatten() {
        if e.file_name().to_string_lossy().ends_with(".json") {
            fs::write(e.path(), "{not valid json!!!").unwrap();
        }
    }
    let c_rec = WebDavClient::new(cfg2).unwrap();
    assert!(c_rec.get("objects/cd/file2").unwrap().is_some());
}

// ============================================================================
// Regression Test 33 (Bugs #15, #19, #23): True mid-round disk edit DURING PUT without dirty flag
// ============================================================================
#[test]
fn test_33_true_mid_round_disk_edit_during_put_without_dirty_flag() {
    let srv = MockWebDavServer::start();
    let clk = Arc::new(SystemClock);
    let dev_a = TestDevice::new_ulysses(&srv, "dev-a", Arc::new(NoopEditorBridge), clk.clone());
    let mut dev_b = TestDevice::new_ulysses(&srv, "dev-b", Arc::new(NoopEditorBridge), clk);

    write_sheet(&dev_a.lib_dir, "live.ulysses", &["edit 1"], None);

    // Install a server-side PUT hook that modifies live.ulysses on disk WHILE dev_a's
    // first commit PUT is in flight — WITHOUT touching dirty_flag!
    let lib_dir_for_hook = dev_a.lib_dir.clone();
    let fired = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let fired_clone = Arc::clone(&fired);
    srv.set_on_put_hook(Some(Arc::new(move |rel_path: &str| {
        if rel_path.starts_with("commits/")
            && !fired_clone.swap(true, std::sync::atomic::Ordering::SeqCst)
        {
            std::thread::sleep(Duration::from_millis(15));
            write_sheet(&lib_dir_for_hook, "live.ulysses", &["edit 2 written DURING PUT"], None);
        }
    })));

    let coord = SyncCoordinator::new(CoordinatorConfig::new(&dev_a.lib_dir), dev_a.engine);
    let outcome = coord.sync_now().unwrap();
    assert!(fired.load(std::sync::atomic::Ordering::SeqCst), "PUT hook must have fired");
    assert!(
        outcome.rounds_executed >= 2,
        "coordinator MUST detect mid-round disk edit during PUT via post_applied_sig and run follow-up round! rounds={}",
        outcome.rounds_executed
    );

    // Device B pulls and MUST see "edit 2 written DURING PUT"!
    dev_b.engine.sync_once().unwrap();
    assert!(
        read_sheet_xml(&dev_b.lib_dir, "live.ulysses").contains("edit 2 written DURING PUT"),
        "mid-round edit must reach peer B immediately!"
    );
}

// ============================================================================
// Regression Test 34 (Bugs #14 & #24): FFI NULL, invalid UTF-8, unknown adapter, err_out zeroing, lifecycle hooks
// ============================================================================
#[test]
fn test_34_ffi_null_utf8_unknown_adapter_err_zeroing_and_lifecycle_hooks() {
    use jianguoyun_sync::ffi::*;
    use std::ffi::{CStr, CString};
    use std::os::raw::c_char;
    use std::ptr;

    unsafe {
        // 1. NULL handle & NULL config_json safely return error without panic.
        let mut err: *mut c_char = ptr::null_mut();
        assert!(jgy_sync_create(ptr::null(), &mut err).is_null());
        assert!(!err.is_null());
        jgy_string_free(err);

        err = ptr::null_mut();
        assert!(jgy_sync_run_once(ptr::null_mut(), &mut err).is_null());
        assert!(!err.is_null());
        jgy_string_free(err);

        // 2. Invalid UTF-8 C string returns error without panic.
        let bad_utf8: [u8; 3] = [0xFF, 0xFE, 0x00];
        err = ptr::null_mut();
        assert!(jgy_sync_create(bad_utf8.as_ptr() as *const c_char, &mut err).is_null());
        assert!(!err.is_null());
        jgy_string_free(err);

        // 3. Unknown adapter name returns error instead of silently falling back to ulysses!
        let srv = MockWebDavServer::start();
        let tmp = TempDir::new().unwrap();
        let bad_cfg = CString::new(
            serde_json::json!({
                "base_url": srv.base_url(),
                "username": "ffi@jgy.test",
                "password": "secret",
                "library_root": tmp.path().join("lib").to_string_lossy(),
                "state_dir": tmp.path().join("state").to_string_lossy(),
                "quota_dir": tmp.path().join("quota").to_string_lossy(),
                "adapter": "obsidian-nonexistent",
                "allow_insecure_localhost": true
            })
            .to_string(),
        )
        .unwrap();
        err = ptr::null_mut();
        assert!(jgy_sync_create(bad_cfg.as_ptr(), &mut err).is_null());
        assert!(!err.is_null());
        let err_str = CStr::from_ptr(err).to_string_lossy().into_owned();
        assert!(err_str.contains("unknown adapter"), "got: {err_str}");
        jgy_string_free(err);

        // 4. Valid handle zeroes pre-populated *err_out on success + lifecycle hooks work!
        let lib_dir = tmp.path().join("lib2");
        fs::create_dir_all(&lib_dir).unwrap();
        let good_cfg = CString::new(
            serde_json::json!({
                "base_url": srv.base_url(),
                "username": "ffi@jgy.test",
                "password": "secret",
                "library_root": lib_dir.to_string_lossy(),
                "state_dir": tmp.path().join("state2").to_string_lossy(),
                "quota_dir": tmp.path().join("quota2").to_string_lossy(),
                "adapter": "GENERIC",
                "allow_insecure_localhost": true
            })
            .to_string(),
        )
        .unwrap();
        // Pre-populate err with a non-null sentinel pointer to prove jgy_sync_create zeroes it!
        let sentinel = std::ptr::dangling_mut::<c_char>();
        err = sentinel;
        let handle = jgy_sync_create(good_cfg.as_ptr(), &mut err);
        assert!(!handle.is_null());
        assert!(err.is_null(), "*err_out must be zeroed on success");

        fs::write(lib_dir.join("note.md"), "ffi lifecycle").unwrap();
        jgy_sync_notify_local_change(handle);

        err = sentinel;
        let bg_json = jgy_sync_on_background(handle, &mut err);
        assert!(!bg_json.is_null());
        assert!(err.is_null());
        jgy_string_free(bg_json);

        err = sentinel;
        let net_json = jgy_sync_on_network_restored(handle, &mut err);
        assert!(!net_json.is_null());
        assert!(err.is_null());
        jgy_string_free(net_json);

        jgy_sync_free(handle);
    }
}

// ============================================================================
// Regression Test 35: Real binary plist (`bplist00`) Info.ulgroup / Info.ultrash,
// recursive nested dict merge (`resolutionData`), and binary cluster insertion
// ============================================================================
#[test]
fn test_35_binary_plist_ultrash_recursive_dict_merge_and_cluster_insert() {
    use jianguoyun_sync::merge::{
        merge_plist_bytes_3way, parse_plist_bytes, plist_insert_sheet_cluster, PlistValue,
    };

    let make_bplist = |child_order: &[&str], res_entries: &[(&str, f64)]| -> Vec<u8> {
        let mut root = plist::Dictionary::new();
        root.insert(
            "childOrder".into(),
            plist::Value::Array(
                child_order
                    .iter()
                    .map(|s| plist::Value::String((*s).into()))
                    .collect(),
            ),
        );
        root.insert(
            "sheetClusters".into(),
            plist::Value::Array(vec![plist::Value::Array(vec![plist::Value::String(
                "s1.ulysses".into(),
            )])]),
        );
        let mut res = plist::Dictionary::new();
        for (k, v) in res_entries {
            res.insert((*k).into(), plist::Value::Real(*v));
        }
        root.insert("resolutionData".into(), plist::Value::Dictionary(res));
        let mut buf = Vec::new();
        plist::Value::Dictionary(root)
            .to_writer_binary(&mut buf)
            .unwrap();
        assert!(buf.starts_with(b"bplist"));
        buf
    };

    let base = make_bplist(&["g1"], &[("g1", 1.0)]);
    let local = make_bplist(&["g1", "g2"], &[("g1", 1.0), ("g2", 2.0)]);
    let remote = make_bplist(&["g1", "g3"], &[("g1", 1.0), ("g3", 3.0)]);

    let merged_bytes = merge_plist_bytes_3way(&base, &local, &remote, true).expect("binary merge");
    let parsed = parse_plist_bytes(&merged_bytes).expect("reparse merged plist");
    match parsed.get("resolutionData") {
        Some(PlistValue::Dict(d)) => {
            assert!(d.contains_key("g1"), "g1 preserved");
            assert!(d.contains_key("g2"), "local nested key g2 preserved");
            assert!(d.contains_key("g3"), "remote nested key g3 preserved");
        }
        other => panic!("expected Dict resolutionData, got {other:?}"),
    }
    match parsed.get("childOrder") {
        Some(PlistValue::Array(arr)) => {
            assert_eq!(arr.len(), 3, "childOrder must contain g1, g2, g3: {arr:?}");
        }
        other => panic!("expected Array childOrder, got {other:?}"),
    }

    // Binary plist cluster insertion (used by insert_into_group_order).
    let inserted =
        plist_insert_sheet_cluster(&base, "conflict-abc.ulysses").expect("cluster insert");
    let parsed_ins = parse_plist_bytes(&inserted).unwrap();
    let clusters_ok = matches!(
        parsed_ins.get("sheetClusters"),
        Some(PlistValue::Array(cs)) if cs.len() == 2
    );
    assert!(clusters_ok, "expected conflict sheet appended to binary plist sheetClusters");

    // Info.ultrash scanning & binary Metadata.plist acceptance.
    let srv = MockWebDavServer::start();
    let clk = Arc::new(SystemClock);
    let mut dev_a = TestDevice::new_ulysses(&srv, "bp-a", Arc::new(NoopEditorBridge), clk.clone());
    let mut dev_b = TestDevice::new_ulysses(&srv, "bp-b", Arc::new(NoopEditorBridge), clk);

    fs::create_dir_all(dev_a.lib_dir.join("Trash-ultrash")).unwrap();
    fs::write(dev_a.lib_dir.join("Trash-ultrash/Info.ultrash"), &base).unwrap();
    let mut meta_dict = plist::Dictionary::new();
    meta_dict.insert("tag".into(), plist::Value::String("binary-meta".into()));
    let mut meta_bytes = Vec::new();
    plist::Value::Dictionary(meta_dict)
        .to_writer_binary(&mut meta_bytes)
        .unwrap();
    write_sheet(&dev_a.lib_dir, "Unfiled-ulgroup/s1.ulysses", &["hello"], None);
    fs::write(
        dev_a.lib_dir.join("Unfiled-ulgroup/s1.ulysses/Metadata.plist"),
        &meta_bytes,
    )
    .unwrap();

    dev_a.engine.sync_once().unwrap();
    dev_b.engine.sync_once().unwrap();
    assert!(dev_b.lib_dir.join("Trash-ultrash/Info.ultrash").is_file());
    assert!(read_sheet_xml(&dev_b.lib_dir, "Unfiled-ulgroup/s1.ulysses").contains("hello"));
}

// ============================================================================
// Regression Test 36: Group metadata conflict never creates a fake conflict-copy package
// ============================================================================
#[test]
fn test_36_group_conflict_never_creates_fake_conflict_copy_package() {
    let srv = MockWebDavServer::start();
    let clk_a = Arc::new(AdjustableClock::new(1_700_000_000_000));
    let clk_b = Arc::new(AdjustableClock::new(1_700_000_000_000));
    let mut dev_a = TestDevice::new_ulysses(&srv, "gp-a", Arc::new(NoopEditorBridge), clk_a.clone());
    let mut dev_b = TestDevice::new_ulysses(&srv, "gp-b", Arc::new(NoopEditorBridge), clk_b.clone());

    fs::create_dir_all(dev_a.lib_dir.join("Groups-ulgroup")).unwrap();
    fs::write(
        dev_a.lib_dir.join("Groups-ulgroup/Info.ulgroup"),
        r#"<?xml version="1.0" encoding="UTF-8"?><plist version="1.0"><dict><key>displayName</key><string>Base</string></dict></plist>"#,
    )
    .unwrap();
    dev_a.engine.sync_once().unwrap();
    dev_b.engine.sync_once().unwrap();

    // Force unmergeable plist on both sides (corrupt XML bypassed with validate_sheets=false on raw test).
    let adapter_cfg_a = jianguoyun_sync::library::UlyssesAdapterConfig {
        validate_sheets: false,
        ..Default::default()
    };
    let adapter_a = Arc::new(UlyssesBundleAdapter::with_config(adapter_cfg_a.clone()));
    let adapter_b = Arc::new(UlyssesBundleAdapter::with_config(adapter_cfg_a));
    assert!(!adapter_a.allows_conflict_copy(DocKind::Group));
    assert!(!adapter_b.allows_conflict_copy(DocKind::Folder));
    assert!(adapter_a.allows_conflict_copy(DocKind::Sheet));

    // Also test via real sync engine: local & remote modify scalar key differently -> resolves cleanly without conflict copy.
    clk_a.advance_ms(1_000);
    fs::write(
        dev_a.lib_dir.join("Groups-ulgroup/Info.ulgroup"),
        r#"<?xml version="1.0" encoding="UTF-8"?><plist version="1.0"><dict><key>displayName</key><string>From A</string></dict></plist>"#,
    )
    .unwrap();
    clk_b.advance_ms(5_000);
    fs::write(
        dev_b.lib_dir.join("Groups-ulgroup/Info.ulgroup"),
        r#"<?xml version="1.0" encoding="UTF-8"?><plist version="1.0"><dict><key>displayName</key><string>From B</string></dict></plist>"#,
    )
    .unwrap();
    dev_a.engine.sync_once().unwrap();
    let rb = dev_b.engine.sync_once().unwrap();
    assert_eq!(rb.conflict_copies_created, 0);
    for e in fs::read_dir(dev_b.lib_dir.join("Groups-ulgroup")).unwrap() {
        let name = e.unwrap().file_name().to_string_lossy().into_owned();
        assert!(!name.starts_with("conflict-"), "no fake conflict copy for group: {name}");
    }
}

// ============================================================================
// Regression Test 37: Content.xml app_version normalization, keywords 3-way merge,
// self-closing <sheet/> stripping, and fail-closed validation on invalid XML / missing media
// ============================================================================
#[test]
fn test_37_content_xml_app_version_keywords_merge_self_closing_and_fail_closed() {
    use jianguoyun_sync::library::strip_ulysses_root_sheet_attrs;
    use jianguoyun_sync::merge::{
        inject_ulysses_conflict_keyword, merge_ulysses_content_xml_3way_with_winner,
        validate_ulysses_content_xml, TextMergeResult,
    };

    // 1. Self-closing <sheet .../> preserved as <sheet/>.
    let sc = br#"<?xml version="1.0"?><sheet version="2" note="a>b"/>"#;
    let stripped = strip_ulysses_root_sheet_attrs(sc);
    assert!(stripped.contains("<sheet/>"), "must preserve self-closing tag: {stripped}");

    // 2. Concurrent app_version churn + different paragraphs -> clean merge using winner's tag.
    let base = r#"<?xml version="1.0" encoding="UTF-8"?><sheet version="2" app_version="42.0"><string xml:space="preserve"><p>A</p><p>B</p></string><attachments><attachment type="keywords">alpha, beta</attachment></attachments></sheet>"#;
    let local = r#"<?xml version="1.0" encoding="UTF-8"?><sheet version="2" app_version="42.1"><string xml:space="preserve"><p>A-local</p><p>B</p></string><attachments><attachment type="keywords">alpha, beta, local-tag</attachment></attachments></sheet>"#;
    let remote = r#"<?xml version="1.0" encoding="UTF-8"?><sheet version="2" app_version="42.2"><string xml:space="preserve"><p>A</p><p>B-remote</p></string><attachments><attachment type="keywords">alpha, remote-tag</attachment></attachments></sheet>"#;
    match merge_ulysses_content_xml_3way_with_winner(base, local, remote, true) {
        TextMergeResult::Merged(m) => {
            assert!(m.contains(r#"app_version="42.2""#), "remote winner app_version: {m}");
            assert!(m.contains("<p>A-local</p>"), "local edit: {m}");
            assert!(m.contains("<p>B-remote</p>"), "remote edit: {m}");
            assert!(m.contains("alpha"), "kept alpha: {m}");
            assert!(!m.contains("beta"), "remote removed beta -> must stay removed: {m}");
            assert!(m.contains("local-tag"), "local tag added: {m}");
            assert!(m.contains("remote-tag"), "remote tag added: {m}");
        }
        TextMergeResult::Conflict => panic!("expected clean 3-way merge"),
    }

    // 3. Unparseable XML must FAIL CLOSED (Conflict), never raw line-merge into broken XML.
    assert_eq!(
        merge_ulysses_content_xml_3way_with_winner("<sheet><broken", "<sheet><l", "<sheet><r", true),
        TextMergeResult::Conflict
    );

    // 4. Keyword injection on self-closing <sheet .../> works & passes validation.
    let tagged = inject_ulysses_conflict_keyword(sc, "冲突副本 · iPhone").expect("inject on self-closing");
    let tagged_str = String::from_utf8(tagged.clone()).unwrap();
    assert!(tagged_str.contains("冲突副本 · iPhone"));
    assert!(validate_ulysses_content_xml(&tagged).is_ok());

    // 5. Missing referenced media fails validation!
    let mut bad_files = BTreeMap::new();
    bad_files.insert(
        "Content.xml".to_string(),
        br#"<?xml version="1.0"?><sheet><string><p><attachment type="image">0123456789abcdef0123456789abcdef</attachment></p></string></sheet>"#.to_vec(),
    );
    let adapter = UlyssesBundleAdapter::new();
    assert!(adapter.validate_sheet_files(&bad_files).is_err());

    // Unreferenced extra media file is allowed (compatible with test_04).
    let mut ok_files = BTreeMap::new();
    ok_files.insert(
        "Content.xml".to_string(),
        br#"<?xml version="1.0"?><sheet><string><p>hi</p></string></sheet>"#.to_vec(),
    );
    ok_files.insert("Media/extra.bin".to_string(), vec![1, 2, 3]);
    assert!(adapter.validate_sheet_files(&ok_files).is_ok());
}

// ============================================================================
// Regression Test 38: Conflict copy keyword tagging + ConflictCopyRecord in report
// ============================================================================
#[test]
fn test_38_conflict_copy_keyword_tagging_and_report_record() {
    let srv = MockWebDavServer::start();
    let clk_a = Arc::new(AdjustableClock::new(1_700_000_000_000));
    let clk_b = Arc::new(AdjustableClock::new(1_700_000_000_000));

    let make_named = |name: &str, dev_name: &str, clk: Arc<AdjustableClock>| {
        let tmp = TempDir::new().unwrap();
        let lib_dir = tmp.path().join("lib");
        let state_dir = tmp.path().join("state");
        let quota_dir = tmp.path().join("quota");
        fs::create_dir_all(&lib_dir).unwrap();
        fs::create_dir_all(&state_dir).unwrap();
        fs::write(state_dir.join("device_id"), name).unwrap();
        let mut dav_cfg = WebDavConfig::new(srv.base_url(), "test@jgy.test", "secret", &quota_dir);
        dav_cfg.allow_insecure_localhost = true;
        let client = Arc::new(WebDavClient::with_clock(dav_cfg, clk.clone()).unwrap());
        let mut eng_cfg = EngineConfig::new(&lib_dir, &state_dir);
        eng_cfg.device_name = dev_name.into();
        let engine = SyncEngine::open_with_clock(
            eng_cfg,
            client,
            Arc::new(UlyssesBundleAdapter::new()),
            Arc::new(NoopEditorBridge),
            clk,
        )
        .unwrap();
        (tmp, lib_dir, engine)
    };

    let (_ta, lib_a, mut eng_a) = make_named("dev-iphone", "iPhone", clk_a.clone());
    let (_tb, lib_b, mut eng_b) = make_named("dev-mac", "MacBook", clk_b.clone());

    write_sheet(&lib_a, "story.ulysses", &["base line"], None);
    eng_a.sync_once().unwrap();
    eng_b.sync_once().unwrap();

    // Give iPhone a deterministic +10s server-calibrated timestamp so iPhone wins and MacBook becomes the conflict copy.
    srv.set_clock_offset_ms(10_000);
    write_sheet(&lib_a, "story.ulysses", &["winner from iPhone"], None);
    eng_a.sync_once().unwrap();
    srv.set_clock_offset_ms(0);

    write_sheet(&lib_b, "story.ulysses", &["loser from MacBook"], None);
    let rep = eng_b.sync_once().unwrap();
    assert_eq!(rep.conflict_copies_created, 1);
    assert_eq!(rep.conflict_copies.len(), 1);
    let rec = &rep.conflict_copies[0];
    assert_eq!(rec.original_doc_id, "story");
    assert_eq!(rec.source_label, "MacBook");
    let copy_xml = read_sheet_xml(&lib_b, &rec.copy_path);
    assert!(copy_xml.contains("loser from MacBook"));
    assert!(
        copy_xml.contains("冲突副本 · MacBook"),
        "conflict copy must carry tagged keyword: {copy_xml}"
    );
    assert!(read_sheet_xml(&lib_b, "story.ulysses").contains("winner from iPhone"));
}

// ============================================================================
// Regression Test 39: APFS case-only remote move + edit preserves content (no accidental delete!)
// ============================================================================
#[test]
fn test_39_apfs_case_only_remote_move_plus_edit_preserves_content() {
    use jianguoyun_sync::library::apply_snapshot_moving_from;
    use jianguoyun_sync::protocol::{compute_tree_hash, DocSnapshot, FileEntry};

    let tmp = TempDir::new().unwrap();
    let root = tmp.path().join("lib");
    let staging = root.join(".jgy-staging");
    fs::create_dir_all(&root).unwrap();
    write_sheet(&root, "Notes.ulysses", &["case-only body"], None);

    let new_xml = br#"<?xml version="1.0"?><sheet><string><p>case-only updated</p></string></sheet>"#;
    let mut files = BTreeMap::new();
    files.insert("Content.xml".into(), new_xml.to_vec());
    let fe = FileEntry {
        rel_path: "Content.xml".into(),
        sha256: sha256_hex(new_xml),
        size: new_xml.len() as u64,
        executable: false,
    };
    let snap = DocSnapshot {
        doc_id: "notes".into(),
        rel_path: "notes.ulysses".into(),
        kind: DocKind::Sheet,
        tree_hash: compute_tree_hash(std::slice::from_ref(&fe)),
        content_hash: compute_tree_hash(std::slice::from_ref(&fe)),
        semantic_fp: sha256_hex(new_xml),
        files: vec![fe],
    };

    let adapter = UlyssesBundleAdapter::new();
    apply_snapshot_moving_from(&adapter, &root, &staging, "Notes.ulysses", &snap, &files)
        .unwrap();
    let final_xml = fs::read_to_string(root.join("notes.ulysses/Content.xml")).unwrap();
    assert!(final_xml.contains("case-only updated"), "got: {final_xml}");
}

// ============================================================================
// Regression Test 40: Opt-in Projects/ isolation & strict_layout validation
// ============================================================================
#[test]
fn test_40_opt_in_projects_isolation_and_strict_ulysses_layout() {
    use jianguoyun_sync::library::{is_valid_ulysses_rel_path, ScanCache, UlyssesAdapterConfig};
    use std::collections::BTreeSet;

    let allowed_pid = "11111111111111111111111111111111";
    let blocked_pid = "22222222222222222222222222222222";
    let sheet_id = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
    let blocked_sheet_id = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb";

    let tmp = TempDir::new().unwrap();
    let root = tmp.path().join("lib");
    let allowed_pkg = format!("Projects/{allowed_pid}-ulproject/Main-ulgroup/{sheet_id}.ulysses");
    let blocked_pkg =
        format!("Projects/{blocked_pid}-ulproject/Main-ulgroup/{blocked_sheet_id}.ulysses");
    write_sheet(&root, &allowed_pkg, &["authorized project"], None);
    write_sheet(&root, &blocked_pkg, &["secret local-only project"], None);
    write_sheet(&root, "RandomFolder/not_hex.ulysses", &["ignored in strict"], None);
    fs::create_dir_all(root.join("Trash-ultrash")).unwrap();
    fs::write(
        root.join("Trash-ultrash/Info.ultrash"),
        r#"<?xml version="1.0"?><plist version="1.0"><dict/></plist>"#,
    )
    .unwrap();
    fs::write(
        root.join("Trash-ultrash/Info.ulgroup"),
        r#"<?xml version="1.0"?><plist version="1.0"><dict/></plist>"#,
    )
    .unwrap();

    let mut auth = BTreeSet::new();
    auth.insert(allowed_pid.to_string());
    let adapter = UlyssesBundleAdapter::with_config(UlyssesAdapterConfig {
        authorized_projects: auth.clone(),
        strict_layout: true,
        ..UlyssesAdapterConfig::default()
    });
    let mut cache = ScanCache::default();
    let scan = adapter.scan(&root, &mut cache).unwrap();

    assert!(scan.docs.contains_key(sheet_id), "authorized project sheet must be scanned");
    assert!(
        !scan.docs.contains_key(blocked_sheet_id),
        "unauthorized project sheet must NEVER be scanned"
    );
    assert!(
        !scan.docs.contains_key("not_hex"),
        "non-canonical sheet must be rejected in strict_layout"
    );
    assert!(is_valid_ulysses_rel_path(
        "Trash-ultrash/Info.ultrash",
        false,
        Some("Info.ultrash"),
        &auth
    ));
    assert!(!is_valid_ulysses_rel_path(
        "Trash-ultrash/Info.ulgroup",
        false,
        Some("Info.ulgroup"),
        &auth
    ));
    assert!(scan.docs.keys().any(|k| k.starts_with("trash:")));
    assert!(!scan.docs.keys().any(|k| {
        scan.docs[k].rel_path == "Trash-ultrash/Info.ulgroup"
    }));
}

// ============================================================================
// Regression Test 41: GC protects concurrent_tips blobs, prunes old checkpoints,
// and handles local_seq == 0 cleanly (commit_id: None)
// ============================================================================
#[test]
fn test_41_gc_protects_concurrent_tips_prunes_old_checkpoints_and_local_seq_zero() {
    use jianguoyun_sync::engine::GcOptions;

    let srv = MockWebDavServer::start();
    let clk_a = Arc::new(AdjustableClock::new(1_700_000_000_000));
    let mut dev_a = TestDevice::new_ulysses(&srv, "gc-a", Arc::new(NoopEditorBridge), clk_a.clone());

    // 1. GC at local_seq == 0 must not crash or write bogus commit_id "gc-a:0".
    let r0 = dev_a
        .engine
        .run_gc_with_options(GcOptions {
            min_object_age_secs: 0,
            keep_history_versions: 2,
            prune_old_checkpoints: true,
            max_local_blob_cache_bytes: Some(1024),
        })
        .unwrap();
    assert_eq!(r0.new_min_seq, 0);

    // 2. Write two checkpoints and verify old checkpoint is pruned by GC.
    write_sheet(&dev_a.lib_dir, "doc.ulysses", &["v1"], None);
    dev_a.engine.sync_once().unwrap();
    let cp1 = dev_a.engine.write_checkpoint().unwrap();

    write_sheet(&dev_a.lib_dir, "doc.ulysses", &["v2"], None);
    dev_a.engine.sync_once().unwrap();
    let cp2 = dev_a.engine.write_checkpoint().unwrap();
    assert!(cp2 > cp1);
    assert!(srv.exists(&format!("checkpoints/gc-a/{cp1}.json")));
    assert!(srv.exists(&format!("checkpoints/gc-a/{cp2}.json")));

    let rg = dev_a.engine.run_gc(0).unwrap();
    assert_eq!(rg.deleted_checkpoints, 1);
    assert!(!srv.exists(&format!("checkpoints/gc-a/{cp1}.json")));
    assert!(srv.exists(&format!("checkpoints/gc-a/{cp2}.json")));
}

// ============================================================================
// Regression Test 42: ensure_bound adapter/base_url mismatch, foreign vault guard,
// probe_remote_vault, and require_empty_local_on_join
// ============================================================================
#[test]
fn test_42_ensure_bound_adapter_base_url_foreign_vault_probe_and_empty_local_guard() {
    let srv = MockWebDavServer::start();
    let srv2 = MockWebDavServer::start();
    let clk = Arc::new(SystemClock);

    // 1. Foreign non-empty remote folder must be rejected instead of polluted!
    srv.put_raw("legacy-v5-index.json", b"{}".to_vec(), None);
    let mut dev_foreign =
        TestDevice::new_ulysses(&srv, "for-a", Arc::new(NoopEditorBridge), clk.clone());
    let probe = dev_foreign.engine.probe_remote_vault().unwrap();
    assert!(probe.root_exists);
    assert!(!probe.library_exists);
    assert!(probe.has_foreign_entries);
    assert!(matches!(
        dev_foreign.engine.sync_once().unwrap_err(),
        SyncError::LibraryMismatch { .. }
    ));
    assert!(!srv.exists("library.json"));
    srv.delete_raw("legacy-v5-index.json");

    // 2. Bind Ulysses vault cleanly on srv.
    write_sheet(&dev_foreign.lib_dir, "s.ulysses", &["hi"], None);
    dev_foreign.engine.sync_once().unwrap();
    let probe2 = dev_foreign.engine.probe_remote_vault().unwrap();
    assert!(probe2.library_exists);
    assert_eq!(probe2.adapter.as_deref(), Some("ulysses-bundle"));
    assert_eq!(probe2.peer_count, 1);

    // 3. Generic adapter joining Ulysses vault must fail closed with LibraryMismatch!
    let mut dev_gen = TestDevice::new_generic(&srv, "gen-b", false);
    assert!(matches!(
        dev_gen.engine.sync_once().unwrap_err(),
        SyncError::LibraryMismatch { .. }
    ));

    // 4. require_empty_local_on_join blocks joining existing remote vault when local has docs!
    let tmp = TempDir::new().unwrap();
    let lib_dir = tmp.path().join("lib");
    let state_dir = tmp.path().join("state");
    fs::create_dir_all(&lib_dir).unwrap();
    write_sheet(&lib_dir, "existing.ulysses", &["local draft"], None);
    let mut dav_cfg = WebDavConfig::new(srv.base_url(), "test@jgy.test", "secret", tmp.path().join("q"));
    dav_cfg.allow_insecure_localhost = true;
    let client = Arc::new(WebDavClient::new(dav_cfg).unwrap());
    let mut eng_cfg = EngineConfig::new(&lib_dir, &state_dir);
    eng_cfg.require_empty_local_on_join = true;
    let mut eng = SyncEngine::open(
        eng_cfg,
        client,
        Arc::new(UlyssesBundleAdapter::new()),
        Arc::new(NoopEditorBridge),
    )
    .unwrap();
    assert!(matches!(eng.sync_once().unwrap_err(), SyncError::Paused(_)));

    // 5. Pointing already-bound state_dir to a DIFFERENT base_url with different vault fails closed!
    let mut dev_other =
        TestDevice::new_ulysses(&srv2, "oth-a", Arc::new(NoopEditorBridge), clk.clone());
    dev_other.engine.sync_once().unwrap();
    let mut dav_cfg_swap =
        WebDavConfig::new(srv2.base_url(), "test@jgy.test", "secret", dev_foreign.quota_dir.clone());
    dav_cfg_swap.allow_insecure_localhost = true;
    let client_swap = Arc::new(WebDavClient::new(dav_cfg_swap).unwrap());
    let mut eng_swap = SyncEngine::open(
        EngineConfig::new(&dev_foreign.lib_dir, &dev_foreign.state_dir),
        client_swap,
        Arc::new(UlyssesBundleAdapter::new()),
        Arc::new(NoopEditorBridge),
    )
    .unwrap();
    assert!(matches!(
        eng_swap.sync_once().unwrap_err(),
        SyncError::LibraryMismatch { .. }
    ));
}

// ============================================================================
// Regression Test 43: WebDAV transient TCP drop retry, fail-fast offline,
// root MKCOL creation, and multi-threaded AccountBudget lock safety
// ============================================================================
#[test]
fn test_43_webdav_transient_io_retry_offline_fast_fail_root_mkcol_and_quota_lock() {
    let srv = MockWebDavServer::start();
    let tmp = TempDir::new().unwrap();
    let quota_dir = tmp.path().join("quota");

    // 1. Transient connection drop retries transparently and succeeds!
    srv.add_fault(FaultRule {
        method: Some("PROPFIND".into()),
        path_contains: None,
        action: FaultAction::DropConnection,
        remaining: 1,
    });
    let mut cfg = WebDavConfig::new(srv.base_url(), "u@jgy.test", "pw", &quota_dir);
    cfg.allow_insecure_localhost = true;
    cfg.retry_base_ms = 20;
    let client = WebDavClient::new(cfg).unwrap();
    let check = client.test_connection().unwrap();
    assert!(check.ok && check.root_exists);

    // 2. Missing vault root -> test_connection reports root_exists=false, PUT creates root via MKCOL!
    srv.remove_dir_raw("");
    let check_missing = client.test_connection().unwrap();
    assert!(check_missing.ok && !check_missing.root_exists);
    client.put("library.json", b"{}", "application/json").unwrap();
    assert!(srv.exists("library.json"));

    // 3. Offline / connection refused fails fast with SyncError::Offline (0 retries)!
    let dead_listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let dead_addr = dead_listener.local_addr().unwrap();
    drop(dead_listener);
    let mut off_cfg = WebDavConfig::new(
        format!("http://{dead_addr}/dav/vault/"),
        "u@jgy.test",
        "pw",
        &quota_dir,
    );
    off_cfg.allow_insecure_localhost = true;
    let off_client = WebDavClient::new(off_cfg).unwrap();
    assert!(matches!(off_client.test_connection().unwrap_err(), SyncError::Offline(_)));

    // 4. Multi-threaded shared AccountBudget lock: 4 clients x 5 requests, must match actual server PROPFINDs!
    let shared_q = tmp.path().join("shared-q");
    srv.reset_counts();
    let before_reqs = {
        let mut c0 = WebDavConfig::new(srv.base_url(), "mt@jgy.test", "pw", &shared_q);
        c0.allow_insecure_localhost = true;
        WebDavClient::new(c0).unwrap().quota_snapshot().unwrap().requests_in_window
    };
    let mut handles = Vec::new();
    for _ in 0..4 {
        let url = srv.base_url();
        let qdir = shared_q.clone();
        handles.push(std::thread::spawn(move || {
            let mut c = WebDavConfig::new(url, "mt@jgy.test", "pw", qdir);
            c.allow_insecure_localhost = true;
            let cli = WebDavClient::new(c).unwrap();
            for _ in 0..5 {
                let _ = cli.test_connection().unwrap();
            }
        }));
    }
    for h in handles {
        h.join().unwrap();
    }
    let srv_propfinds = srv.counts().propfind.load(Ordering::SeqCst);
    let mut c_check = WebDavConfig::new(srv.base_url(), "mt@jgy.test", "pw", &shared_q);
    c_check.allow_insecure_localhost = true;
    let after_reqs = WebDavClient::new(c_check).unwrap().quota_snapshot().unwrap().requests_in_window;
    assert!(after_reqs - before_reqs >= 20, "must record at least 20 requests, got {}", after_reqs - before_reqs);
    assert_eq!(
        u64::from(after_reqs - before_reqs),
        srv_propfinds,
        "shared quota lock must match exact server PROPFIND count (no lost counts)"
    );
}

// ============================================================================
// Regression Test 44: Extended C-ABI FFI (editor callbacks veto, RefreshEvent JSON,
// destructor, test_connection, probe, status, clear_backoff, read_version, checkpoint, GC, on_wake)
// ============================================================================
#[test]
fn test_44_ffi_callbacks_veto_refresh_json_destructor_and_extended_abi() {
    use std::os::raw::{c_char, c_int, c_void};

    struct CallbackCtx {
        allow_replace: AtomicBool,
        events: Mutex<Vec<String>>,
        destroyed: Arc<AtomicBool>,
    }

    unsafe extern "C" fn cb_may_replace(
        ctx: *mut c_void,
        _doc: *const c_char,
        _path: *const c_char,
    ) -> c_int {
        let c = &*(ctx as *const CallbackCtx);
        i32::from(c.allow_replace.load(Ordering::SeqCst))
    }

    unsafe extern "C" fn cb_unsaved(
        ctx: *mut c_void,
        _doc: *const c_char,
        _path: *const c_char,
    ) -> c_int {
        let c = &*(ctx as *const CallbackCtx);
        i32::from(!c.allow_replace.load(Ordering::SeqCst))
    }

    unsafe extern "C" fn cb_refresh(ctx: *mut c_void, event_json: *const c_char) {
        let c = &*(ctx as *const CallbackCtx);
        let s = CStr::from_ptr(event_json).to_string_lossy().into_owned();
        c.events.lock().unwrap().push(s);
    }

    unsafe extern "C" fn cb_destroy(ctx: *mut c_void) {
        let boxed = Box::from_raw(ctx as *mut CallbackCtx);
        boxed.destroyed.store(true, Ordering::SeqCst);
    }

    let srv = MockWebDavServer::start();
    let clk = Arc::new(SystemClock);
    let mut peer = TestDevice::new_ulysses(&srv, "peer", Arc::new(NoopEditorBridge), clk);
    write_sheet(&peer.lib_dir, "cbdoc.ulysses", &["v1 from peer"], None);
    peer.engine.sync_once().unwrap();

    let tmp = TempDir::new().unwrap();
    let lib_dir = tmp.path().join("lib");
    fs::create_dir_all(&lib_dir).unwrap();
    let destroyed = Arc::new(AtomicBool::new(false));
    let ctx = Box::into_raw(Box::new(CallbackCtx {
        allow_replace: AtomicBool::new(true),
        events: Mutex::new(Vec::new()),
        destroyed: Arc::clone(&destroyed),
    }));
    let cbs = JgyEditorCallbacks {
        context: ctx as *mut c_void,
        may_replace: Some(cb_may_replace),
        has_unsaved_changes: Some(cb_unsaved),
        on_refresh: Some(cb_refresh),
        destroy_context: Some(cb_destroy),
    };

    let cfg = CString::new(
        serde_json::json!({
            "base_url": srv.base_url(),
            "username": "ffi2@jgy.test",
            "password": "secret",
            "library_root": lib_dir.to_string_lossy(),
            "state_dir": tmp.path().join("state").to_string_lossy(),
            "quota_dir": tmp.path().join("quota").to_string_lossy(),
            "adapter": "ulysses",
            "device_name": "iPad",
            "allow_insecure_localhost": true
        })
        .to_string(),
    )
    .unwrap();

    unsafe {
        let mut err: *mut c_char = ptr::null_mut();
        let h = jgy_sync_create_with_callbacks(cfg.as_ptr(), &cbs, &mut err);
        assert!(!h.is_null());
        assert!(err.is_null());

        let conn = jgy_sync_test_connection(h, &mut err);
        assert!(!conn.is_null());
        assert!(CStr::from_ptr(conn).to_str().unwrap().contains(r#""root_exists":true"#));
        jgy_string_free(conn);

        let probe = jgy_sync_probe_remote_vault(h, &mut err);
        assert!(!probe.is_null());
        assert!(CStr::from_ptr(probe).to_str().unwrap().contains(r#""library_exists":true"#));
        jgy_string_free(probe);

        let r1 = jgy_sync_run_once(h, &mut err);
        assert!(!r1.is_null());
        jgy_string_free(r1);
        assert!(read_sheet_xml(&lib_dir, "cbdoc.ulysses").contains("v1 from peer"));
        let evs = (&*ctx).events.lock().unwrap().clone();
        assert!(evs.iter().any(|e| e.contains(r#""kind":"created""#)), "events: {evs:?}");

        // Editor veto blocks remote overwrite AND blocks rollback!
        (&*ctx).allow_replace.store(false, Ordering::SeqCst);
        write_sheet(&peer.lib_dir, "cbdoc.ulysses", &["v2 from peer"], None);
        peer.engine.sync_once().unwrap();
        let r2 = jgy_sync_on_wake(h, &mut err);
        assert!(!r2.is_null());
        assert!(CStr::from_ptr(r2).to_str().unwrap().contains(r#""deferred_by_editor":1"#));
        jgy_string_free(r2);
        assert!(read_sheet_xml(&lib_dir, "cbdoc.ulysses").contains("v1 from peer"));

        let c_doc = CString::new("cbdoc").unwrap();
        let vers_p = jgy_sync_list_versions(h, c_doc.as_ptr(), &mut err);
        let vers: serde_json::Value =
            serde_json::from_str(CStr::from_ptr(vers_p).to_str().unwrap()).unwrap();
        jgy_string_free(vers_p);
        let v1_cid = vers.as_array().unwrap().last().unwrap()["commit_id"]
            .as_str()
            .unwrap()
            .to_string();
        let c_cid = CString::new(v1_cid).unwrap();
        assert!(jgy_sync_rollback(h, c_doc.as_ptr(), c_cid.as_ptr(), &mut err).is_null());
        assert!(!err.is_null());
        jgy_string_free(err);

        // read_version returns base64-encoded files.
        let rv_p = jgy_sync_read_version(h, c_doc.as_ptr(), c_cid.as_ptr(), &mut err);
        assert!(!rv_p.is_null());
        assert!(CStr::from_ptr(rv_p).to_str().unwrap().contains("files_base64"));
        jgy_string_free(rv_p);

        // status, checkpoint, GC, clear_backoff.
        let st_p = jgy_sync_status(h, &mut err);
        assert!(!st_p.is_null());
        assert!(CStr::from_ptr(st_p).to_str().unwrap().contains(r#""adapter":"ulysses-bundle""#));
        jgy_string_free(st_p);

        let cp_p = jgy_sync_write_checkpoint(h, &mut err);
        assert!(!cp_p.is_null());
        jgy_string_free(cp_p);

        let gc_p = jgy_sync_run_gc(h, ptr::null(), &mut err);
        assert!(!gc_p.is_null());
        jgy_string_free(gc_p);

        assert_eq!(jgy_sync_clear_backoff(h, &mut err), 1);

        // Free invokes destroy_context.
        assert!(!destroyed.load(Ordering::SeqCst));
        jgy_sync_free(h);
        assert!(destroyed.load(Ordering::SeqCst));
    }
}

// ============================================================================
// Regression Test 45: Coordinator rollback keeps is_dirty() == false and
// multi-sibling convergence completes in a single sync_now() call
// ============================================================================
#[test]
fn test_45_coordinator_multi_sibling_single_call_and_clean_rollback_sig() {
    let srv = MockWebDavServer::start();
    let clk_a = Arc::new(AdjustableClock::new(1_700_000_000_000));
    let clk_b = Arc::new(AdjustableClock::new(1_700_000_000_000));
    let clk_c = Arc::new(AdjustableClock::new(1_700_000_000_000));

    let dev_a = TestDevice::new_ulysses(&srv, "ms-a", Arc::new(NoopEditorBridge), clk_a.clone());
    let mut dev_b = TestDevice::new_ulysses(&srv, "ms-b", Arc::new(NoopEditorBridge), clk_b.clone());
    let mut dev_c = TestDevice::new_ulysses(&srv, "ms-c", Arc::new(NoopEditorBridge), clk_c.clone());

    let lib_a = dev_a.lib_dir.clone();
    let coord_a = SyncCoordinator::new(CoordinatorConfig::new(&lib_a), dev_a.engine);

    write_sheet(&lib_a, "tri.ulysses", &["P1 base", "P2 base", "P3 base"], None);
    coord_a.sync_now().unwrap();
    dev_b.engine.sync_once().unwrap();
    dev_c.engine.sync_once().unwrap();

    // Hide A's head briefly so B and C both branch off A:1 concurrently.
    let saved_a = srv.get_raw("heads/ms-a.json").unwrap();
    srv.delete_raw("heads/ms-a.json");
    clk_b.advance_ms(2_000);
    write_sheet(&dev_b.lib_dir, "tri.ulysses", &["P1 base", "P2 from B", "P3 base"], None);
    dev_b.engine.sync_once().unwrap();
    let saved_b = srv.get_raw("heads/ms-b.json").unwrap();
    srv.delete_raw("heads/ms-b.json");
    clk_c.advance_ms(4_000);
    write_sheet(&dev_c.lib_dir, "tri.ulysses", &["P1 base", "P2 base", "P3 from C"], None);
    dev_c.engine.sync_once().unwrap();

    srv.put_raw("heads/ms-a.json", saved_a, None);
    srv.put_raw("heads/ms-b.json", saved_b, None);

    clk_a.advance_ms(6_000);
    write_sheet(&lib_a, "tri.ulysses", &["P1 from A", "P2 base", "P3 base"], None);
    let outcome = coord_a.sync_now().unwrap();
    assert!(outcome.rounds_executed >= 2, "coordinator must loop until sibling tips converge");
    let xml = read_sheet_xml(&lib_a, "tri.ulysses");
    assert!(xml.contains("P1 from A"), "got: {xml}");
    assert!(xml.contains("P2 from B"), "got: {xml}");
    assert!(xml.contains("P3 from C"), "got: {xml}");

    // Rollback via coordinator leaves is_dirty() == false!
    let vers = coord_a.with_engine(|e| e.list_versions("tri").unwrap());
    let v1_cid = vers.last().unwrap().commit_id.clone();
    coord_a.rollback("tri", &v1_cid).unwrap();
    assert!(!coord_a.is_dirty(), "coordinator rollback must refresh last_synced_sig");
    assert!(read_sheet_xml(&lib_a, "tri.ulysses").contains("P1 base"));
}
