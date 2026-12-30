# jianguoyun-sync

跨平台、类 iCloud 体验的**坚果云（Jianguoyun）WebDAV 版本同步核心**（Rust 实现，提供 C-ABI / Swift FFI 绑定），同时支持 **Ulysses 风格 `.ulysses`/`.ulgroup` 文档包**与**通用 Markdown/文件夹/附件文档库**。

---

## 一、核心架构与远端布局（Single-Writer Zero-412）

```text
<WebDAV Vault Root>/
  library.json                      # 逻辑库唯一标识与全局 gc_epoch
  heads/<device_id>.json            # 单写者设备头指针（seq, min_seq, checkpoint_seq, gc_epoch, HLC）
  commits/<device_id>/<seq>.json    # 不可变打包提交（默认 <= 32 KiB 正文内联，极大降低请求数）
  checkpoints/<device_id>/<seq>.json# 压缩快照，离线设备跳过被 GC 的旧提交快速追平
  objects/<2hex>/<sha256>           # 按前两位十六进制分片的不可变内容寻址大对象（消除 10,000 单目录上限）
```

### 模块划分
- `src/protocol.rs`：协议数据结构、分片对象路径、严格 ASCII `[A-Za-z0-9._-]` 远端路径校验、确定性冲突副本 ID（`sha256("v6-conflict-copy:" + doc + ":" + loser_commit_id)`）。
- `src/hlc.rs`：混合逻辑时钟（HLC）+ 服务端 `Date` 响应头偏移校准，消除设备时钟偏差导致的冲突误判。
- `src/webdav.rs`：Fail-Closed 坚果云 WebDAV 传输层：
  - 强制 HTTPS（仅测试显式允许 `127.0.0.1`/`localhost`）、禁止 URL 内嵌凭据、**禁用所有 3xx 重定向**防止 Basic Auth 泄露。
  - `PROPFIND Depth: 1` + 目录尾斜杠（`MKCOL` 同样带尾斜杠）；命名空间感知的 Fail-Closed XML `Multistatus` 解析器（容忍可选属性 404，拒绝 403/507/截断 XML/空 href）。
  - `PUT` 遇到 404/409 自动失效 `MKCOL` 缓存并重建父目录重试；超时按负载大小动态伸缩（大附件不再被固定 60s 截断）。
  - **按账号共享的持久化配额（`AccountBudget`）**：多库共用同一账号限流预算，`429` / 长 `503 Retry-After` 完整持久化（无 900s 人为上限），断网/连接拒绝立即失败不浪费重试额度，`500/502/504`/短 `503` 指数退避加抖动重试。
- `src/library.rs`：双 `LibraryAdapter`（`UlyssesBundleAdapter` + `GenericFolderAdapter`）+ **增量扫描缓存（`scan-cache.json`）**（按 `mtime/size/inode` 跳过未改大文件重读）+ 祖先符号链接拒绝 + 忽略包内 `.DS_Store` / `._*`。
- `src/merge.rs`：LCS 真正的 **3-way 文本/Ulysses `<p>` 段落合并** + 真正的 **3-way `Info.ulgroup` XML plist / `childOrder` / `sheetClusters` 合并**（减去相对基线删除的 key/ID，彻底杜绝删除复活）。
- `src/engine.rs`：Journaled 原子提交与可自愈 `recover_journal`、并发 `library.json` 绑定收敛、单调 `checkpoint_seq`/`min_seq` 不变量、跨设备 `gc_epoch` 失效 `uploaded_blobs`、防时钟快偏的 GC、活跃编辑器防冲突风暴（`EditorBridge`）、语义级 Move+Edit 自动合并、元数据变更零乒乓、安全废纸篓清空同步与远端恢复拉回、本地 Blob 零下载复用，以及完整**版本历史与向前传播回滚 API**（`list_versions` / `read_version` / `rollback`）。
- `src/coordinator.rs`：类 iCloud 响应式调度器（逐路径+目录签名检测重命名/同尺寸修改、同步中编辑自动触发紧接补同步、`on_background_or_resign` 切后台冲刷、`on_network_restored`/`on_wake` 重置退避立即同步）。
- `src/ffi.rs` + `include/jianguoyun_sync.h`：面向 iOS/macOS（Swift XCFramework / Bridging Header）及 Android/Tauri 的 C-ABI 接口。

---

## 二、iOS / macOS (Swift) 集成示例

1. 编译静态库（支持 `aarch64-apple-ios` / `aarch64-apple-darwin` / `x86_64-apple-darwin`）：
   ```bash
   cargo build --release --target aarch64-apple-darwin
   ```
2. 在 Xcode 项目中引入生成的 `libjianguoyun_sync.a` 与 `include/jianguoyun_sync.h`（Bridging Header）。
3. Swift 调用示意：
   ```swift
   let configJSON = """
   {
     "base_url": "https://dav.jianguoyun.com/dav/MySyncVault/",
     "username": "user@example.com",
     "password": "app-password",
     "library_root": "/path/to/Library",
     "state_dir": "/path/to/State",
     "quota_dir": "/path/to/SharedAccountQuota",
     "adapter": "ulysses"
   }
   """
   var errPtr: UnsafeMutablePointer<CChar>? = nil
   guard let handle = jgy_sync_create(configJSON, &errPtr) else {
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
# 零警告编译检查
RUSTFLAGS='-D warnings' cargo check --all-targets

# 运行全部 21 项真实 HTTP Mock WebDAV 多端并发与故障注入场景测试
RUSTFLAGS='-D warnings' cargo test

# Release 模式全量验证
RUSTFLAGS='-D warnings' cargo test --release
```
