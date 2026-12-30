#![allow(dead_code)]

use jianguoyun_sync::protocol::sha256_hex;
use std::collections::{BTreeMap, BTreeSet};
use std::io::{BufRead, BufReader, Read, Write};
use std::net::{TcpListener, TcpStream};
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

#[derive(Debug, Clone)]
pub struct StoredFile {
    pub bytes: Vec<u8>,
    pub etag: String,
    pub last_modified_ms: u64,
}

#[derive(Debug, Clone)]
pub enum FaultAction {
    Status {
        status: u16,
        retry_after: Option<String>,
        location: Option<String>,
    },
    /// Send full Content-Length header, then only `send_bytes` and close TCP socket mid-body!
    TruncateGet { send_bytes: usize },
    /// Return corrupted bytes on GET (same length, flipped first byte).
    CorruptGet,
    /// Immediately drop the TCP connection before sending any HTTP response (simulates transient reset/EOF).
    DropConnection,
}

#[derive(Debug, Clone)]
pub struct FaultRule {
    pub method: Option<String>,
    pub path_contains: Option<String>,
    pub action: FaultAction,
    pub remaining: usize,
}

#[derive(Debug, Default)]
pub struct ServerCounts {
    pub propfind: AtomicU64,
    pub get: AtomicU64,
    pub put: AtomicU64,
    pub head: AtomicU64,
    pub mkcol: AtomicU64,
    pub delete: AtomicU64,
}

type PutHook = Arc<dyn Fn(&str) + Send + Sync>;

#[derive(Default)]
struct ServerState {
    dirs: BTreeSet<String>,
    files: BTreeMap<String, StoredFile>,
    faults: Vec<FaultRule>,
    weak_etags: bool,
    omit_etags: bool,
    propfind_cap: Option<usize>,
    on_put_hook: Option<PutHook>,
}

pub struct MockWebDavServer {
    addr: String,
    base_prefix: String,
    state: Arc<Mutex<ServerState>>,
    counts: Arc<ServerCounts>,
    clock_offset_ms: Arc<AtomicI64>,
    shutdown: Arc<AtomicBool>,
    handle: Option<thread::JoinHandle<()>>,
}

impl MockWebDavServer {
    pub fn start() -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").expect("bind mock webdav");
        listener.set_nonblocking(true).unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        let base_prefix = "/dav/vault".to_string();

        let mut init = ServerState::default();
        init.dirs.insert(String::new()); // vault root exists
        let state = Arc::new(Mutex::new(init));
        let counts = Arc::new(ServerCounts::default());
        let clock_offset_ms = Arc::new(AtomicI64::new(0));
        let shutdown = Arc::new(AtomicBool::new(false));

        let st = Arc::clone(&state);
        let cnt = Arc::clone(&counts);
        let off = Arc::clone(&clock_offset_ms);
        let sd = Arc::clone(&shutdown);
        let prefix = base_prefix.clone();

        let handle = thread::spawn(move || {
            while !sd.load(Ordering::SeqCst) {
                match listener.accept() {
                    Ok((stream, _)) => {
                        let st2 = Arc::clone(&st);
                        let cnt2 = Arc::clone(&cnt);
                        let off2 = Arc::clone(&off);
                        let p2 = prefix.clone();
                        thread::spawn(move || {
                            let _ = handle_conn(stream, &p2, &st2, &cnt2, &off2);
                        });
                    }
                    Err(ref e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                        thread::sleep(Duration::from_millis(5));
                    }
                    Err(_) => break,
                }
            }
        });

        Self {
            addr,
            base_prefix,
            state,
            counts,
            clock_offset_ms,
            shutdown,
            handle: Some(handle),
        }
    }

    pub fn base_url(&self) -> String {
        format!("http://{}{}/", self.addr, self.base_prefix)
    }

    pub fn counts(&self) -> &Arc<ServerCounts> {
        &self.counts
    }

    pub fn reset_counts(&self) {
        self.counts.propfind.store(0, Ordering::SeqCst);
        self.counts.get.store(0, Ordering::SeqCst);
        self.counts.put.store(0, Ordering::SeqCst);
        self.counts.head.store(0, Ordering::SeqCst);
        self.counts.mkcol.store(0, Ordering::SeqCst);
        self.counts.delete.store(0, Ordering::SeqCst);
    }

    pub fn set_clock_offset_ms(&self, offset_ms: i64) {
        self.clock_offset_ms.store(offset_ms, Ordering::SeqCst);
    }

    pub fn set_weak_etags(&self, weak: bool) {
        self.state.lock().unwrap().weak_etags = weak;
    }

    pub fn set_omit_etags(&self, omit: bool) {
        self.state.lock().unwrap().omit_etags = omit;
    }

    pub fn set_propfind_cap(&self, cap: Option<usize>) {
        self.state.lock().unwrap().propfind_cap = cap;
    }

    pub fn add_fault(&self, rule: FaultRule) {
        self.state.lock().unwrap().faults.push(rule);
    }

    pub fn delete_raw(&self, rel_path: &str) {
        let norm = rel_path.trim_matches('/').to_string();
        self.state.lock().unwrap().files.remove(&norm);
    }

    pub fn clear_faults(&self) {
        self.state.lock().unwrap().faults.clear();
    }

    pub fn remove_dir_raw(&self, rel_dir: &str) {
        let norm = rel_dir.trim_matches('/').to_string();
        self.state.lock().unwrap().dirs.remove(&norm);
    }

    pub fn set_on_put_hook(&self, hook: Option<PutHook>) {
        self.state.lock().unwrap().on_put_hook = hook;
    }

    pub fn put_raw(&self, rel_path: &str, bytes: Vec<u8>, last_modified_ms: Option<u64>) {
        let norm = rel_path.trim_matches('/').to_string();
        let mut st = self.state.lock().unwrap();
        let mut acc = String::new();
        if let Some((parent, _)) = norm.rsplit_once('/') {
            for seg in parent.split('/') {
                if !acc.is_empty() {
                    acc.push('/');
                }
                acc.push_str(seg);
                st.dirs.insert(acc.clone());
            }
        }
        let lm = last_modified_ms.unwrap_or_else(|| server_now_ms(&self.clock_offset_ms));
        let etag = format!("\"{}\"", &sha256_hex(&bytes)[..16]);
        st.files.insert(
            norm,
            StoredFile {
                bytes,
                etag,
                last_modified_ms: lm,
            },
        );
    }

    pub fn get_raw(&self, rel_path: &str) -> Option<Vec<u8>> {
        let norm = rel_path.trim_matches('/');
        self.state
            .lock()
            .unwrap()
            .files
            .get(norm)
            .map(|f| f.bytes.clone())
    }

    pub fn exists(&self, rel_path: &str) -> bool {
        let norm = rel_path.trim_matches('/');
        self.state.lock().unwrap().files.contains_key(norm)
    }

    pub fn delete_dir_raw(&self, rel_dir: &str) {
        let norm = rel_dir.trim_matches('/');
        let mut st = self.state.lock().unwrap();
        st.dirs.retain(|d| d != norm && !d.starts_with(&format!("{norm}/")));
        st.files
            .retain(|f, _| !f.starts_with(&format!("{norm}/")));
    }

    pub fn set_object_age_secs(&self, sha256: &str, age_secs: u64) {
        let shard = &sha256[..2];
        let path = format!("objects/{shard}/{sha256}");
        let now = server_now_ms(&self.clock_offset_ms);
        let mut st = self.state.lock().unwrap();
        if let Some(f) = st.files.get_mut(&path) {
            f.last_modified_ms = now.saturating_sub(age_secs * 1000);
        }
    }

    pub fn set_all_objects_last_modified_ms(&self, lm_ms: u64) {
        let mut st = self.state.lock().unwrap();
        for (k, v) in st.files.iter_mut() {
            if k.starts_with("objects/") {
                v.last_modified_ms = lm_ms;
            }
        }
    }

    pub fn list_files_with_prefix(&self, prefix: &str) -> Vec<String> {
        self.state
            .lock()
            .unwrap()
            .files
            .keys()
            .filter(|k| k.starts_with(prefix))
            .cloned()
            .collect()
    }
}

impl Drop for MockWebDavServer {
    fn drop(&mut self) {
        self.shutdown.store(true, Ordering::SeqCst);
        if let Some(h) = self.handle.take() {
            let _ = h.join();
        }
    }
}

fn server_now_ms(offset: &AtomicI64) -> u64 {
    let sys = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as i128)
        .unwrap_or(0);
    let off = offset.load(Ordering::SeqCst) as i128;
    (sys + off).max(0) as u64
}

fn http_date_from_ms(ms: u64) -> String {
    let st = UNIX_EPOCH + Duration::from_millis(ms);
    httpdate::fmt_http_date(st)
}

fn handle_conn(
    mut stream: TcpStream,
    prefix: &str,
    state: &Arc<Mutex<ServerState>>,
    counts: &Arc<ServerCounts>,
    clock_offset_ms: &Arc<AtomicI64>,
) -> std::io::Result<()> {
    stream.set_read_timeout(Some(Duration::from_secs(10)))?;
    stream.set_write_timeout(Some(Duration::from_secs(10)))?;

    let mut reader = BufReader::new(stream.try_clone()?);
    let mut req_line = String::new();
    if reader.read_line(&mut req_line)? == 0 {
        return Ok(());
    }
    let parts: Vec<&str> = req_line.split_whitespace().collect();
    if parts.len() < 2 {
        return Ok(());
    }
    let method = parts[0].to_string();
    let raw_target = parts[1].to_string();

    let mut content_length: usize = 0;
    let mut chunked = false;
    let mut depth_header = String::new();
    loop {
        let mut line = String::new();
        let n = reader.read_line(&mut line)?;
        if n == 0 || line == "\r\n" || line == "\n" {
            break;
        }
        if let Some((k, v)) = line.split_once(':') {
            let kl = k.trim().to_ascii_lowercase();
            let vl = v.trim();
            if kl == "content-length" {
                content_length = vl.parse().unwrap_or(0);
            } else if kl == "transfer-encoding" && vl.to_ascii_lowercase().contains("chunked") {
                chunked = true;
            } else if kl == "depth" {
                depth_header = vl.to_string();
            }
        }
    }

    let body = if chunked {
        read_chunked(&mut reader)?
    } else if content_length > 0 {
        let mut buf = vec![0u8; content_length];
        reader.read_exact(&mut buf)?;
        buf
    } else {
        Vec::new()
    };

    match method.as_str() {
        "PROPFIND" => counts.propfind.fetch_add(1, Ordering::SeqCst),
        "GET" => counts.get.fetch_add(1, Ordering::SeqCst),
        "PUT" => {
            let hook = state.lock().unwrap().on_put_hook.clone();
            if let Some(h) = hook {
                let rel_for_hook = raw_target
                    .strip_prefix(prefix)
                    .unwrap_or(&raw_target)
                    .trim_matches('/');
                h(rel_for_hook);
            }
            counts.put.fetch_add(1, Ordering::SeqCst)
        }
        "HEAD" => counts.head.fetch_add(1, Ordering::SeqCst),
        "MKCOL" => counts.mkcol.fetch_add(1, Ordering::SeqCst),
        "DELETE" => counts.delete.fetch_add(1, Ordering::SeqCst),
        _ => 0,
    };

    let rel_path = raw_target
        .strip_prefix(prefix)
        .unwrap_or(&raw_target)
        .trim_matches('/')
        .to_string();
    let now_ms = server_now_ms(clock_offset_ms);
    let date_hdr = http_date_from_ms(now_ms);

    // Check fault rules first!
    let matched_fault = {
        let mut st = state.lock().unwrap();
        let mut found = None;
        for rule in st.faults.iter_mut() {
            if rule.remaining == 0 {
                continue;
            }
            let m_ok = rule
                .method
                .as_deref()
                .map(|m| m.eq_ignore_ascii_case(&method))
                .unwrap_or(true);
            let p_ok = rule
                .path_contains
                .as_deref()
                .map(|p| rel_path.contains(p))
                .unwrap_or(true);
            if m_ok && p_ok {
                rule.remaining -= 1;
                found = Some(rule.action.clone());
                break;
            }
        }
        found
    };

    if let Some(action) = matched_fault {
        match action {
            FaultAction::Status {
                status,
                retry_after,
                location,
            } => {
                let mut hdrs = format!(
                    "HTTP/1.1 {status} Fault\r\nDate: {date_hdr}\r\nContent-Length: 0\r\nConnection: close\r\n"
                );
                if let Some(ra) = retry_after {
                    hdrs.push_str(&format!("Retry-After: {ra}\r\n"));
                }
                if let Some(loc) = location {
                    hdrs.push_str(&format!("Location: {loc}\r\n"));
                }
                hdrs.push_str("\r\n");
                stream.write_all(hdrs.as_bytes())?;
                return Ok(());
            }
            FaultAction::TruncateGet { send_bytes } => {
                let file_opt = state.lock().unwrap().files.get(&rel_path).cloned();
                if let Some(f) = file_opt {
                    let full_len = f.bytes.len();
                    let cut = send_bytes.min(full_len.saturating_sub(1));
                    let hdr = format!(
                        "HTTP/1.1 200 OK\r\nDate: {date_hdr}\r\nContent-Length: {full_len}\r\nConnection: close\r\n\r\n"
                    );
                    stream.write_all(hdr.as_bytes())?;
                    stream.write_all(&f.bytes[..cut])?;
                    stream.flush()?;
                    return Ok(());
                }
            }
            FaultAction::CorruptGet => {
                let file_opt = state.lock().unwrap().files.get(&rel_path).cloned();
                if let Some(mut f) = file_opt {
                    if !f.bytes.is_empty() {
                        f.bytes[0] ^= 0xFF;
                    }
                    let hdr = format!(
                        "HTTP/1.1 200 OK\r\nDate: {date_hdr}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                        f.bytes.len()
                    );
                    stream.write_all(hdr.as_bytes())?;
                    stream.write_all(&f.bytes)?;
                    return Ok(());
                }
            }
            FaultAction::DropConnection => {
                drop(stream);
                return Ok(());
            }
        }
    }

    match method.as_str() {
        "MKCOL" => {
            let mut st = state.lock().unwrap();
            if st.dirs.contains(&rel_path) {
                write_simple(&mut stream, 405, &date_hdr, &[], None, None)?;
            } else if rel_path.is_empty() {
                st.dirs.insert(rel_path);
                write_simple(&mut stream, 201, &date_hdr, &[], None, None)?;
            } else {
                let parent = rel_path.rsplit_once('/').map(|(p, _)| p).unwrap_or("");
                if !st.dirs.contains(parent) {
                    write_simple(&mut stream, 409, &date_hdr, &[], None, None)?;
                } else {
                    st.dirs.insert(rel_path);
                    write_simple(&mut stream, 201, &date_hdr, &[], None, None)?;
                }
            }
        }
        "PUT" => {
            let mut st = state.lock().unwrap();
            let parent = rel_path.rsplit_once('/').map(|(p, _)| p).unwrap_or("");
            if !st.dirs.contains(parent) {
                write_simple(&mut stream, 409, &date_hdr, &[], None, None)?;
            } else {
                let etag = format!("\"{}\"", &sha256_hex(&body)[..16]);
                let eff_etag = format_etag(&etag, st.weak_etags, st.omit_etags);
                st.files.insert(
                    rel_path,
                    StoredFile {
                        bytes: body,
                        etag,
                        last_modified_ms: now_ms,
                    },
                );
                write_simple(&mut stream, 201, &date_hdr, &[], eff_etag.as_deref(), None)?;
            }
        }
        "GET" => {
            let st = state.lock().unwrap();
            if let Some(f) = st.files.get(&rel_path) {
                let eff_etag = format_etag(&f.etag, st.weak_etags, st.omit_etags);
                let lm = http_date_from_ms(f.last_modified_ms);
                write_simple(
                    &mut stream,
                    200,
                    &date_hdr,
                    &f.bytes,
                    eff_etag.as_deref(),
                    Some(&lm),
                )?;
            } else {
                write_simple(&mut stream, 404, &date_hdr, &[], None, None)?;
            }
        }
        "HEAD" => {
            let st = state.lock().unwrap();
            if let Some(f) = st.files.get(&rel_path) {
                let eff_etag = format_etag(&f.etag, st.weak_etags, st.omit_etags);
                let lm = http_date_from_ms(f.last_modified_ms);
                let mut hdr = format!(
                    "HTTP/1.1 200 OK\r\nDate: {date_hdr}\r\nContent-Length: {}\r\nLast-Modified: {lm}\r\nConnection: close\r\n",
                    f.bytes.len()
                );
                if let Some(e) = eff_etag {
                    hdr.push_str(&format!("ETag: {e}\r\n"));
                }
                hdr.push_str("\r\n");
                stream.write_all(hdr.as_bytes())?;
            } else {
                write_simple(&mut stream, 404, &date_hdr, &[], None, None)?;
            }
        }
        "DELETE" => {
            let mut st = state.lock().unwrap();
            if st.files.remove(&rel_path).is_some() || st.dirs.remove(&rel_path) {
                write_simple(&mut stream, 204, &date_hdr, &[], None, None)?;
            } else {
                write_simple(&mut stream, 404, &date_hdr, &[], None, None)?;
            }
        }
        "PROPFIND" => {
            let st = state.lock().unwrap();
            if !st.dirs.contains(&rel_path) {
                write_simple(&mut stream, 404, &date_hdr, &[], None, None)?;
            } else {
                let mut xml = String::from(
                    r#"<?xml version="1.0" encoding="utf-8"?><D:multistatus xmlns:D="DAV:">"#,
                );
                let self_href = if rel_path.is_empty() {
                    format!("{prefix}/")
                } else {
                    format!("{prefix}/{rel_path}/")
                };
                xml.push_str(&format!(
                    "<D:response><D:href>{self_href}</D:href><D:propstat><D:prop><D:resourcetype><D:collection/></D:resourcetype></D:prop><D:status>HTTP/1.1 200 OK</D:status></D:propstat></D:response>"
                ));

                let mut rows = 0usize;
                let cap = if depth_header == "0" {
                    0
                } else {
                    st.propfind_cap.unwrap_or(usize::MAX)
                };

                // Immediate child dirs
                for d in &st.dirs {
                    if rows >= cap {
                        break;
                    }
                    if d.is_empty() {
                        continue;
                    }
                    let parent = d.rsplit_once('/').map(|(p, _)| p).unwrap_or("");
                    if parent == rel_path {
                        xml.push_str(&format!(
                            "<D:response><D:href>{prefix}/{d}/</D:href><D:propstat><D:prop><D:resourcetype><D:collection/></D:resourcetype></D:prop><D:status>HTTP/1.1 200 OK</D:status></D:propstat></D:response>"
                        ));
                        rows += 1;
                    }
                }
                // Immediate child files
                for (f, info) in &st.files {
                    if rows >= cap {
                        break;
                    }
                    let parent = f.rsplit_once('/').map(|(p, _)| p).unwrap_or("");
                    if parent == rel_path {
                        let lm = http_date_from_ms(info.last_modified_ms);
                        let etag_xml = match format_etag(&info.etag, st.weak_etags, st.omit_etags) {
                            Some(e) => format!("<D:getetag>{e}</D:getetag>"),
                            None => String::new(),
                        };
                        xml.push_str(&format!(
                            "<D:response><D:href>{prefix}/{f}</D:href><D:propstat><D:prop><D:resourcetype/>{etag_xml}<D:getlastmodified>{lm}</D:getlastmodified><D:getcontentlength>{}</D:getcontentlength></D:prop><D:status>HTTP/1.1 200 OK</D:status></D:propstat></D:response>",
                            info.bytes.len()
                        ));
                        rows += 1;
                    }
                }
                xml.push_str("</D:multistatus>");
                write_simple(&mut stream, 207, &date_hdr, xml.as_bytes(), None, None)?;
            }
        }
        _ => {
            write_simple(&mut stream, 405, &date_hdr, &[], None, None)?;
        }
    }
    Ok(())
}

fn format_etag(etag: &str, weak: bool, omit: bool) -> Option<String> {
    if omit {
        None
    } else if weak {
        Some(format!("W/{etag}"))
    } else {
        Some(etag.to_string())
    }
}

fn write_simple(
    stream: &mut TcpStream,
    status: u16,
    date_hdr: &str,
    body: &[u8],
    etag: Option<&str>,
    last_modified: Option<&str>,
) -> std::io::Result<()> {
    let mut hdr = format!(
        "HTTP/1.1 {status} OK\r\nDate: {date_hdr}\r\nContent-Length: {}\r\nConnection: close\r\n",
        body.len()
    );
    if let Some(e) = etag {
        hdr.push_str(&format!("ETag: {e}\r\n"));
    }
    if let Some(lm) = last_modified {
        hdr.push_str(&format!("Last-Modified: {lm}\r\n"));
    }
    hdr.push_str("\r\n");
    stream.write_all(hdr.as_bytes())?;
    if !body.is_empty() {
        stream.write_all(body)?;
    }
    Ok(())
}

fn read_chunked<R: BufRead>(reader: &mut R) -> std::io::Result<Vec<u8>> {
    let mut out = Vec::new();
    loop {
        let mut size_line = String::new();
        reader.read_line(&mut size_line)?;
        let size = usize::from_str_radix(size_line.trim(), 16).unwrap_or(0);
        if size == 0 {
            let mut end = String::new();
            let _ = reader.read_line(&mut end);
            break;
        }
        let mut chunk = vec![0u8; size];
        reader.read_exact(&mut chunk)?;
        out.extend_from_slice(&chunk);
        let mut crlf = String::new();
        let _ = reader.read_line(&mut crlf);
    }
    Ok(out)
}
