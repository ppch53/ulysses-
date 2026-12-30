# jianguoyun-sync

跨平台、类 iCloud 体验的**坚果云（Jianguoyun）WebDAV 版本同步核心**（Rust 实现，提供完整 C-ABI / Swift FFI 绑定），同时支持 **Ulysses 风格 `.ulysses`/`.ulgroup`/`.ultrash` 文档包（含可选 `Projects/<pid>-ulproject` 隔离）** 与 **通用 Markdown/文件夹/附件文档库**。

---

## 一、核心架构与远端布局（Single-Writer Zero-412）

```text
<WebDAV Vault Root>/
  library.json                        # 逻辑库唯一标识、适配器类型、协议版本与全局 gc_epoch
  heads/<device_id>.json              # 单写者设备头指针（seq, min_seq, checkpoint_seq, gc_epoch, HLC）
  commits/<device_id>/<seq>.json      # 不可变打包提交（默认 <= 32 KiB 正文内联，极大降低请求数）
  checkpoints/<device_id>/<seq>.json  # 压缩快照，离线设备跳过被 GC 的旧提交快速追平
  objects/<2hex>/<sha256>             # 按前两位十六进制分片的不可变内容寻址大对象（消除单目录 10,000 上限）
```

### 模块划分
- `src/protocol.rs`：协议数据结构、分片对象路径、严格 ASCII `[A-Za-z0-9._-]` 远端路径校验、确定性冲突副本 ID（`sha256("v6-conflict-copy:" + doc + ":" + loser_commit_id)`）。
- `src/hlc.rs`：混合逻辑时钟（HLC）+ 服务端 `Date` 响应头偏移校准，消除设备时钟偏差导致的冲突误判。
- `src/webdav.rs`：Fail-Closed 坚果云 WebDAV 传输层：
  - 强制 HTTPS（仅测试显式允许 `127.0.0.1`/`localhost`）、禁止 URL 内嵌凭据、**禁用所有 3xx 重定向**防止 Basic Auth 泄露。
  - `PROPFIND Depth: 0/1` 与 `MKCOL` 始终带尾斜杠；命名空间感知 Fail-Closed XML `Multistatus` 解析器。
  - `PUT` 遇 404/409 自动失效 `MKCOL` 缓存并重建父目录（含 Vault 根目录）重试一次；动态超时按负载大小伸缩。
  - **跨库/跨进程原子文件锁保护的持久化配额（`AccountBudget` + `QuotaFileLock`）**：多库共用同一账号限流预算，`429` / 长 `503 Retry-After` 完整持久化；断网/DNS/连接拒绝立即返回 `Offline`，传输层瞬时 IO 复位/超时自动指数退避重试。
  - 新增 `test_connection()`、`propfind_depth_0()`、`quota_snapshot()`、`base_url_normalized()`。
- `src/merge.rs`：
  - LCS 真正的 **3-way 文本 / Ulysses `<p>` 段落合并**，保留 `<markup>` 与 `<attachments>`。
  - **`<sheet ...>` 属性归一化**（如 `app_version="42.1"` vs `"42.2"` 不再触发伪冲突）+ **`<attachment type="keywords">` 3-way 集合合并**。
  - **`validate_ulysses_content_xml` Fail-Closed 校验**与 `inject_ulysses_conflict_keyword` 自动冲突副本关键词标记。
  - **Apple 二进制（`bplist00`）+ XML plist 双格式支持**（`parse_plist_bytes` / `merge_plist_bytes_3way` / `plist_insert_sheet_cluster`）及**递归嵌套字典 3-way 合并**（完整保留 `resolutionData` / `versioning` 各分支）。
- `src/library.rs`：
  - 双 `LibraryAdapter`（`UlyssesBundleAdapter` + `GenericFolderAdapter`）+ 增量扫描缓存 `scan-cache.json`（含 `clean == true` 时过期键裁剪）。
  - `UlyssesAdapterConfig`：支持 `Info.ultrash`、默认关闭的可选 `Projects/<32hex>-ulproject` 隔离、`strict_layout` 规范路径校验、`validate_sheets` 双向包与媒体引用校验（允许未引用的 `Media/` 文件）。
  - `apply_snapshot_moving_from`：针对 APFS 大小写不敏感仅改大小写移动/同 inode 移动安全替换，杜绝误删新写入文件。
  - 冲突副本自动注入 `冲突副本 · <设备名>` 关键词标签；禁止为 `DocKind::Group` / `DocKind::Folder` 生成虚假冲突副本。
- `src/engine.rs`：
  - Journaled 原子提交与可自愈 `recover_journal`、`fsync` 原子 `state.json` 持久化、`max_history_per_doc` 历史上限裁剪。
  - 加强版 `ensure_bound()`：校验协议版本、适配器一致、`bound_base_url` 防串库、拒绝污染非空外来远端目录、可选 `require_empty_local_on_join` 保护；新增 `probe_remote_vault()`、`test_connection()`、`status()`。
  - `run_gc_with_options(GcOptions)`：保护 `concurrent_tips` 与可选最近历史版本 blobs、自动清理被取代的旧 checkpoints、支持本地 blob 缓存容量上限裁剪、修正 `local_seq == 0` 的头指针 `commit_id`。
  - `rollback()` 校验编辑器 `may_replace` 并在 `SyncCoordinator::rollback()` 中同步刷新本地签名。
- `src/coordinator.rs`：类 iCloud 响应式调度器（逐路径+目录签名、同步中编辑自动补同步、**多兄弟并发分叉单次 `sync_now()` 自动收敛**、切后台冲刷、断网恢复/唤醒重置退避，透出 `test_connection` / `probe_remote_vault` / `status` / `clear_backoff` / `read_version` / `write_checkpoint` / `run_gc_with_options` / `rollback`）。
- `src/ffi.rs` + `include/jianguoyun_sync.h`：完整 C-ABI（iOS/macOS Swift XCFramework / Bridging Header 与 Android/Tauri）：
  - `jgy_sync_create`、`jgy_sync_create_with_callbacks`（支持 `JgyEditorCallbacks` 防覆盖与 JSON `RefreshEvent` 回调 + `destroy_context`）
  - `jgy_sync_run_once`、`jgy_sync_notify_local_change`、`jgy_sync_on_background`、`jgy_sync_on_network_restored`、`jgy_sync_on_wake`
  - `jgy_sync_test_connection`、`jgy_sync_probe_remote_vault`、`jgy_sync_status`、`jgy_sync_clear_backoff`
  - `jgy_sync_list_versions`、`jgy_sync_read_version`（`files_base64`）、`jgy_sync_rollback`
  - `jgy_sync_write_checkpoint`、`jgy_sync_run_gc`、`jgy_sync_free`、`jgy_string_free`

---

## 二、iOS / macOS (Swift) 集成示例

1. 编译静态库（支持 `aarch64-apple-darwin`、`aarch64-apple-ios`、`aarch64-apple-ios-sim`）：
   ```bash
   cargo build --release --target aarch64-apple-darwin
   SDKROOT=$(xcrun --sdk iphoneos --show-sdk-path) cargo build --release --target aarch64-apple-ios
   SDKROOT=$(xcrun --sdk iphonesimulator --show-sdk-path) cargo build --release --target aarch64-apple-ios-sim
   ```
2. 在 Xcode 项目中引入 `libjianguoyun_sync.a` 与 `include/jianguoyun_sync.h`（Bridging Header）。
3. Swift 调用与编辑器回调示意：
   ```swift
   let configJSON = """
   {
     "base_url": "https://dav.jianguoyun.com/dav/MySyncVault/",
     "username": "user@example.com",
     "password": "app-password",
     "library_root": "/path/to/UbiquityLibrary",
     "state_dir": "/path/to/State",
     "quota_dir": "/path/to/SharedAccountQuota",
     "adapter": "ulysses",
     "device_name": "MacBook Pro",
     "strict_ulysses_layout": true,
     "require_empty_local_on_join": true,
     "authorized_projects": []
   }
   """
   var callbacks = JgyEditorCallbacks(
       context: nil,
       may_replace: { _, docId, relPath in
           // 返回 1 允许写入，返回 0 延迟覆盖（编辑器有未保存修改）
           return 1
       },
       has_unsaved_changes: { _, docId, relPath in 0 },
       on_refresh: { _, eventJSON in
           if let p = eventJSON { print("Refresh event:", String(cString: p)) }
       },
       destroy_context: nil
   )
   var errPtr: UnsafeMutablePointer<CChar>? = nil
   guard let handle = jgy_sync_create_with_callbacks(configJSON, &callbacks, &errPtr) else {
       if let e = errPtr { print(String(cString: e)); jgy_string_free(e) }
       return
   }
   defer { jgy_sync_free(handle) }

   if let report = jgy_sync_run_once(handle, &errPtr) {
       print("Sync report:", String(cString: report))
       jgy_string_free(report)
   }
   ```

---

## 三、构建与全场景测试

```bash
# 零警告编译、Clippy 与 C 头文件语法检查
RUSTFLAGS='-D warnings' cargo clippy --all-targets
clang -fsyntax-only -Wall -Wextra -x c include/jianguoyun_sync.h

# 运行全部 45 项真实 HTTP Mock WebDAV 多端并发、二进制 plist、项目隔离、故障注入与 FFI 测试
RUSTFLAGS='-D warnings' cargo test
RUSTFLAGS='-D warnings' cargo test --release
```
