use quick_xml::events::{BytesEnd, BytesStart, BytesText, Event};
use quick_xml::{Reader, Writer};
use std::collections::{BTreeMap, BTreeSet};
use std::io::Cursor;

/// Result of a 3-way merge attempt.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TextMergeResult {
    Merged(String),
    Conflict,
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct EditHunk {
    base_start: usize,
    base_end: usize,
    replacement: Vec<String>,
}

/// Compute LCS-based edit hunks transforming `base` into `target`.
fn diff_hunks(base: &[String], target: &[String]) -> Vec<EditHunk> {
    let n = base.len();
    let m = target.len();
    // Standard DP LCS table (for very large docs > 4000 lines, fall back to prefix/suffix trim).
    let mut prefix = 0;
    while prefix < n && prefix < m && base[prefix] == target[prefix] {
        prefix += 1;
    }
    let mut suffix = 0;
    while suffix < (n - prefix)
        && suffix < (m - prefix)
        && base[n - 1 - suffix] == target[m - 1 - suffix]
    {
        suffix += 1;
    }
    let b_mid = &base[prefix..n - suffix];
    let t_mid = &target[prefix..m - suffix];
    if b_mid.is_empty() && t_mid.is_empty() {
        return Vec::new();
    }
    if b_mid.len() * t_mid.len() > 2_000_000 {
        return vec![EditHunk {
            base_start: prefix,
            base_end: n - suffix,
            replacement: t_mid.to_vec(),
        }];
    }

    let bn = b_mid.len();
    let tn = t_mid.len();
    let mut dp = vec![vec![0u32; tn + 1]; bn + 1];
    for i in (0..bn).rev() {
        for j in (0..tn).rev() {
            dp[i][j] = if b_mid[i] == t_mid[j] {
                dp[i + 1][j + 1] + 1
            } else {
                dp[i + 1][j].max(dp[i][j + 1])
            };
        }
    }

    // Extract matching pairs.
    let mut matches: Vec<(usize, usize)> = Vec::new();
    let (mut i, mut j) = (0, 0);
    while i < bn && j < tn {
        if b_mid[i] == t_mid[j] {
            matches.push((i, j));
            i += 1;
            j += 1;
        } else if dp[i + 1][j] >= dp[i][j + 1] {
            i += 1;
        } else {
            j += 1;
        }
    }
    matches.push((bn, tn));

    let mut hunks = Vec::new();
    let (mut bi, mut ti) = (0, 0);
    for (mb, mt) in matches {
        if bi < mb || ti < mt {
            hunks.push(EditHunk {
                base_start: prefix + bi,
                base_end: prefix + mb,
                replacement: t_mid[ti..mt].to_vec(),
            });
        }
        bi = mb + 1;
        ti = mt + 1;
    }
    hunks
}

/// True 3-way merge over a sequence of logical units (lines or XML paragraphs).
pub fn merge_units_3way(base: &[String], local: &[String], remote: &[String]) -> Option<Vec<String>> {
    if local == remote {
        return Some(local.to_vec());
    }
    if local == base {
        return Some(remote.to_vec());
    }
    if remote == base {
        return Some(local.to_vec());
    }

    let local_hunks = diff_hunks(base, local);
    let remote_hunks = diff_hunks(base, remote);

    // Check for overlapping hunks (and merge identical hunks).
    let mut combined: Vec<EditHunk> = Vec::new();
    let (mut li, mut ri) = (0, 0);
    while li < local_hunks.len() || ri < remote_hunks.len() {
        match (local_hunks.get(li), remote_hunks.get(ri)) {
            (Some(lh), Some(rh)) => {
                if lh == rh {
                    combined.push(lh.clone());
                    li += 1;
                    ri += 1;
                } else if lh.base_end < rh.base_start
                    || (lh.base_end == rh.base_start
                        && lh.base_start < lh.base_end
                        && rh.base_start < rh.base_end)
                {
                    combined.push(lh.clone());
                    li += 1;
                } else if rh.base_end < lh.base_start
                    || (rh.base_end == lh.base_start
                        && rh.base_start < rh.base_end
                        && lh.base_start < lh.base_end)
                {
                    combined.push(rh.clone());
                    ri += 1;
                } else {
                    // Overlapping or simultaneous insertion at the exact same point.
                    return None;
                }
            }
            (Some(lh), None) => {
                combined.push(lh.clone());
                li += 1;
            }
            (None, Some(rh)) => {
                combined.push(rh.clone());
                ri += 1;
            }
            (None, None) => break,
        }
    }

    let mut out = Vec::with_capacity(base.len());
    let mut cursor = 0;
    for h in combined {
        if h.base_start < cursor {
            return None;
        }
        out.extend_from_slice(&base[cursor..h.base_start]);
        out.extend(h.replacement);
        cursor = h.base_end;
    }
    out.extend_from_slice(&base[cursor..]);
    Some(out)
}

/// 3-way line-level text merge for Markdown and plain-text documents.
pub fn merge_text_3way(base: &str, local: &str, remote: &str) -> TextMergeResult {
    let split = |s: &str| -> Vec<String> {
        if s.is_empty() {
            Vec::new()
        } else {
            s.split_inclusive('\n').map(|x| x.to_string()).collect()
        }
    };
    let b = split(base);
    let l = split(local);
    let r = split(remote);
    match merge_units_3way(&b, &l, &r) {
        Some(merged) => TextMergeResult::Merged(merged.concat()),
        None => TextMergeResult::Conflict,
    }
}

/// Split Ulysses `Content.xml` into (prefix_before_string_body, paragraph_blocks, suffix_after_string_body)
/// using a depth-aware XML scan so `</string>` inside `<attachments>` and self-closing `<p/>` are handled safely.
fn split_ulysses_paragraphs(xml: &str) -> Option<(String, Vec<String>, String)> {
    let mut reader = Reader::from_str(xml);
    let mut buf = Vec::new();
    let mut string_depth: usize = 0;
    let mut open_end: Option<usize> = None;
    let mut close_idx: Option<usize> = None;
    let mut prefix_override: Option<String> = None;
    let mut suffix_override: Option<String> = None;

    loop {
        let prev_pos = reader.buffer_position() as usize;
        match reader.read_event_into(&mut buf) {
            Ok(Event::Start(e)) if e.name().as_ref() == b"string" => {
                if string_depth == 0 && open_end.is_none() {
                    open_end = Some(reader.buffer_position() as usize);
                }
                string_depth += 1;
            }
            Ok(Event::Empty(e)) if e.name().as_ref() == b"string" && open_end.is_none() => {
                let end_pos = reader.buffer_position() as usize;
                let tag_slice = &xml[prev_pos..end_pos];
                let trimmed = tag_slice.trim_end().trim_end_matches("/>");
                prefix_override = Some(format!("{}{}>", &xml[..prev_pos], trimmed));
                suffix_override = Some(format!("</string>{}", &xml[end_pos..]));
                break;
            }
            Ok(Event::End(e)) if e.name().as_ref() == b"string" => {
                if string_depth > 0 {
                    string_depth -= 1;
                    if string_depth == 0 && open_end.is_some() {
                        close_idx = Some(prev_pos);
                        break;
                    }
                }
            }
            Ok(Event::Eof) => break,
            Err(_) => return None,
            _ => {}
        }
        buf.clear();
    }

    if let (Some(p), Some(s)) = (prefix_override, suffix_override) {
        return Some((p, Vec::new(), s));
    }

    let open_end = open_end?;
    let close_idx = close_idx?;
    if close_idx < open_end {
        return None;
    }

    let prefix = xml[..open_end].to_string();
    let body = &xml[open_end..close_idx];
    let suffix = xml[close_idx..].to_string();

    // Depth-aware scan of `<p>...</p>` and self-closing `<p/>` elements within `body`.
    let mut body_reader = Reader::from_str(body);
    let mut body_buf = Vec::new();
    let mut p_depth: usize = 0;
    let mut cursor: usize = 0;
    let mut blocks: Vec<String> = Vec::new();
    let mut saw_p = false;

    loop {
        match body_reader.read_event_into(&mut body_buf) {
            Ok(Event::Start(e)) if e.name().as_ref() == b"p" => {
                saw_p = true;
                p_depth += 1;
            }
            Ok(Event::Empty(e)) if e.name().as_ref() == b"p" => {
                saw_p = true;
                if p_depth == 0 {
                    let cut = body_reader.buffer_position() as usize;
                    blocks.push(body[cursor..cut].to_string());
                    cursor = cut;
                }
            }
            Ok(Event::End(e)) if e.name().as_ref() == b"p" => {
                if p_depth > 0 {
                    p_depth -= 1;
                    if p_depth == 0 {
                        let cut = body_reader.buffer_position() as usize;
                        blocks.push(body[cursor..cut].to_string());
                        cursor = cut;
                    }
                }
            }
            Ok(Event::Eof) => break,
            Err(_) => {
                saw_p = false;
                break;
            }
            _ => {}
        }
        body_buf.clear();
    }

    if saw_p && p_depth == 0 {
        if cursor < body.len() {
            blocks.push(body[cursor..].to_string());
        }
        Some((prefix, blocks, suffix))
    } else {
        let lines: Vec<String> = body
            .split_inclusive('\n')
            .map(|s| s.to_string())
            .collect();
        Some((prefix, lines, suffix))
    }
}

fn merge_xml_segment_3way(base: &str, local: &str, remote: &str) -> TextMergeResult {
    if local == remote {
        return TextMergeResult::Merged(local.to_string());
    }
    if local == base {
        return TextMergeResult::Merged(remote.to_string());
    }
    if remote == base {
        return TextMergeResult::Merged(local.to_string());
    }
    merge_text_3way(base, local, remote)
}

/// 3-way paragraph merge for Ulysses `Content.xml`, preserving non-body XML sections
/// such as `<markup>` and `<attachments>` via 3-way prefix/suffix comparison.
pub fn merge_ulysses_content_xml_3way(
    base: &str,
    local: &str,
    remote: &str,
) -> TextMergeResult {
    if let (Some((bp, bb, bs)), Some((lp, lb, ls)), Some((rp, rb, rs))) = (
        split_ulysses_paragraphs(base),
        split_ulysses_paragraphs(local),
        split_ulysses_paragraphs(remote),
    ) {
        let merged_prefix = match merge_xml_segment_3way(&bp, &lp, &rp) {
            TextMergeResult::Merged(p) => p,
            TextMergeResult::Conflict => return TextMergeResult::Conflict,
        };
        let merged_suffix = match merge_xml_segment_3way(&bs, &ls, &rs) {
            TextMergeResult::Merged(s) => s,
            TextMergeResult::Conflict => return TextMergeResult::Conflict,
        };
        if let Some(merged_blocks) = merge_units_3way(&bb, &lb, &rb) {
            return TextMergeResult::Merged(format!(
                "{merged_prefix}{}{merged_suffix}",
                merged_blocks.concat()
            ));
        }
        return TextMergeResult::Conflict;
    }
    merge_text_3way(base, local, remote)
}

/// True 3-way merge of an ordered list of unique IDs (e.g. `childOrder`):
/// deletions relative to `base` are subtracted rather than resurrected.
pub fn merge_order_3way(base: &[String], local: &[String], remote: &[String]) -> Vec<String> {
    let base_set: BTreeSet<&str> = base.iter().map(|s| s.as_str()).collect();
    let local_set: BTreeSet<&str> = local.iter().map(|s| s.as_str()).collect();
    let remote_set: BTreeSet<&str> = remote.iter().map(|s| s.as_str()).collect();

    let mut removed: BTreeSet<&str> = BTreeSet::new();
    for id in &base_set {
        if !local_set.contains(id) || !remote_set.contains(id) {
            removed.insert(id);
        }
    }

    let mut out = Vec::new();
    let mut seen: BTreeSet<String> = BTreeSet::new();

    // Preserve local's order for surviving items, then append remote's newly added items.
    for id in local {
        if !removed.contains(id.as_str()) && seen.insert(id.clone()) {
            out.push(id.clone());
        }
    }
    for id in remote {
        if !removed.contains(id.as_str()) && seen.insert(id.clone()) {
            out.push(id.clone());
        }
    }
    out
}

/// True 3-way merge of Ulysses `sheetClusters` (`Vec<Vec<String>>`).
pub fn merge_clusters_3way(
    base: &[Vec<String>],
    local: &[Vec<String>],
    remote: &[Vec<String>],
) -> Vec<Vec<String>> {
    let flatten = |c: &[Vec<String>]| -> Vec<String> {
        c.iter().flat_map(|g| g.iter().cloned()).collect()
    };
    let base_flat = flatten(base);
    let local_flat = flatten(local);
    let remote_flat = flatten(remote);

    let base_set: BTreeSet<&str> = base_flat.iter().map(|s| s.as_str()).collect();
    let local_set: BTreeSet<&str> = local_flat.iter().map(|s| s.as_str()).collect();
    let remote_set: BTreeSet<&str> = remote_flat.iter().map(|s| s.as_str()).collect();

    let mut removed: BTreeSet<&str> = BTreeSet::new();
    for id in &base_set {
        if !local_set.contains(id) || !remote_set.contains(id) {
            removed.insert(id);
        }
    }

    let mut out: Vec<Vec<String>> = Vec::new();
    let mut seen: BTreeSet<String> = BTreeSet::new();

    for cluster in local {
        let kept: Vec<String> = cluster
            .iter()
            .filter(|id| !removed.contains(id.as_str()) && seen.insert((*id).clone()))
            .cloned()
            .collect();
        if !kept.is_empty() {
            out.push(kept);
        }
    }
    for cluster in remote {
        let kept: Vec<String> = cluster
            .iter()
            .filter(|id| !removed.contains(id.as_str()) && seen.insert((*id).clone()))
            .cloned()
            .collect();
        if !kept.is_empty() {
            out.push(kept);
        }
    }
    out
}

/// Minimal plist value representation for `Info.ulgroup` XML plist 3-way merge.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PlistValue {
    String(String),
    Integer(String),
    Real(String),
    Date(String),
    Data(String),
    Bool(bool),
    Array(Vec<PlistValue>),
    Dict(BTreeMap<String, PlistValue>),
}

/// Parse an XML plist `<dict>` (standard Ulysses `Info.ulgroup` format).
pub fn parse_xml_plist(xml: &str) -> Option<BTreeMap<String, PlistValue>> {
    let mut reader = Reader::from_str(xml);
    // Do NOT trim_text(true): whitespace inside <string> values is significant.
    let mut buf = Vec::new();
    loop {
        match reader.read_event_into(&mut buf) {
            Ok(Event::Start(e)) if e.name().as_ref() == b"dict" => {
                return parse_plist_dict(&mut reader);
            }
            Ok(Event::Empty(e)) if e.name().as_ref() == b"dict" => {
                return Some(BTreeMap::new());
            }
            Ok(Event::Eof) => return None,
            Err(_) => return None,
            _ => {}
        }
        buf.clear();
    }
}

fn empty_plist_value(tag: &[u8]) -> Option<PlistValue> {
    match tag {
        b"true" => Some(PlistValue::Bool(true)),
        b"false" => Some(PlistValue::Bool(false)),
        b"array" => Some(PlistValue::Array(Vec::new())),
        b"dict" => Some(PlistValue::Dict(BTreeMap::new())),
        b"string" => Some(PlistValue::String(String::new())),
        b"integer" => Some(PlistValue::Integer(String::new())),
        b"real" => Some(PlistValue::Real(String::new())),
        b"date" => Some(PlistValue::Date(String::new())),
        b"data" => Some(PlistValue::Data(String::new())),
        _ => None,
    }
}

fn parse_plist_dict(reader: &mut Reader<&[u8]>) -> Option<BTreeMap<String, PlistValue>> {
    let mut map = BTreeMap::new();
    let mut buf = Vec::new();
    let mut current_key: Option<String> = None;
    loop {
        match reader.read_event_into(&mut buf) {
            Ok(Event::Start(e)) => {
                let tag = e.name().as_ref().to_vec();
                if tag == b"key" {
                    let text = read_simple_text(reader, b"key")?;
                    current_key = Some(text);
                } else {
                    let val = parse_plist_value(reader, &tag)?;
                    if let Some(k) = current_key.take() {
                        map.insert(k, val);
                    }
                }
            }
            Ok(Event::Empty(e)) => {
                let qn = e.name();
                let tag = qn.as_ref();
                if tag == b"key" {
                    current_key = Some(String::new());
                    buf.clear();
                    continue;
                }
                let Some(val) = empty_plist_value(tag) else {
                    buf.clear();
                    continue;
                };
                if let Some(k) = current_key.take() {
                    map.insert(k, val);
                }
            }
            Ok(Event::End(e)) if e.name().as_ref() == b"dict" => return Some(map),
            Ok(Event::Eof) | Err(_) => return None,
            _ => {}
        }
        buf.clear();
    }
}

fn parse_plist_array(reader: &mut Reader<&[u8]>) -> Option<Vec<PlistValue>> {
    let mut arr = Vec::new();
    let mut buf = Vec::new();
    loop {
        match reader.read_event_into(&mut buf) {
            Ok(Event::Start(e)) => {
                let tag = e.name().as_ref().to_vec();
                arr.push(parse_plist_value(reader, &tag)?);
            }
            Ok(Event::Empty(e)) => {
                let qn = e.name();
                let Some(val) = empty_plist_value(qn.as_ref()) else {
                    buf.clear();
                    continue;
                };
                arr.push(val);
            }
            Ok(Event::End(e)) if e.name().as_ref() == b"array" => return Some(arr),
            Ok(Event::Eof) | Err(_) => return None,
            _ => {}
        }
        buf.clear();
    }
}

fn parse_plist_value(reader: &mut Reader<&[u8]>, tag: &[u8]) -> Option<PlistValue> {
    match tag {
        b"string" => Some(PlistValue::String(read_simple_text(reader, b"string")?)),
        b"integer" => Some(PlistValue::Integer(
            read_simple_text(reader, b"integer")?.trim().to_string(),
        )),
        b"real" => Some(PlistValue::Real(
            read_simple_text(reader, b"real")?.trim().to_string(),
        )),
        b"date" => Some(PlistValue::Date(
            read_simple_text(reader, b"date")?.trim().to_string(),
        )),
        b"data" => Some(PlistValue::Data(read_simple_text(reader, b"data")?)),
        b"array" => Some(PlistValue::Array(parse_plist_array(reader)?)),
        b"dict" => Some(PlistValue::Dict(parse_plist_dict(reader)?)),
        _ => {
            let text = read_simple_text(reader, tag)?;
            Some(PlistValue::String(text))
        }
    }
}

fn read_simple_text(reader: &mut Reader<&[u8]>, end_tag: &[u8]) -> Option<String> {
    let mut buf = Vec::new();
    let mut out = String::new();
    loop {
        match reader.read_event_into(&mut buf) {
            Ok(Event::Text(t)) => {
                out.push_str(&t.unescape().ok()?);
            }
            Ok(Event::CData(c)) => {
                out.push_str(&String::from_utf8_lossy(c.as_ref()));
            }
            Ok(Event::End(e)) if e.name().as_ref() == end_tag => return Some(out),
            Ok(Event::Eof) | Err(_) => return None,
            _ => {}
        }
        buf.clear();
    }
}

fn write_plist_value(writer: &mut Writer<Cursor<Vec<u8>>>, val: &PlistValue) {
    match val {
        PlistValue::String(s) => {
            let _ = writer.write_event(Event::Start(BytesStart::new("string")));
            let _ = writer.write_event(Event::Text(BytesText::new(s)));
            let _ = writer.write_event(Event::End(BytesEnd::new("string")));
        }
        PlistValue::Integer(s) => {
            let _ = writer.write_event(Event::Start(BytesStart::new("integer")));
            let _ = writer.write_event(Event::Text(BytesText::new(s)));
            let _ = writer.write_event(Event::End(BytesEnd::new("integer")));
        }
        PlistValue::Real(s) => {
            let _ = writer.write_event(Event::Start(BytesStart::new("real")));
            let _ = writer.write_event(Event::Text(BytesText::new(s)));
            let _ = writer.write_event(Event::End(BytesEnd::new("real")));
        }
        PlistValue::Date(s) => {
            let _ = writer.write_event(Event::Start(BytesStart::new("date")));
            let _ = writer.write_event(Event::Text(BytesText::new(s)));
            let _ = writer.write_event(Event::End(BytesEnd::new("date")));
        }
        PlistValue::Data(s) => {
            let _ = writer.write_event(Event::Start(BytesStart::new("data")));
            let _ = writer.write_event(Event::Text(BytesText::new(s)));
            let _ = writer.write_event(Event::End(BytesEnd::new("data")));
        }
        PlistValue::Bool(b) => {
            let tag = if *b { "true" } else { "false" };
            let _ = writer.write_event(Event::Empty(BytesStart::new(tag)));
        }
        PlistValue::Array(items) => {
            let _ = writer.write_event(Event::Start(BytesStart::new("array")));
            for item in items {
                write_plist_value(writer, item);
            }
            let _ = writer.write_event(Event::End(BytesEnd::new("array")));
        }
        PlistValue::Dict(map) => {
            let _ = writer.write_event(Event::Start(BytesStart::new("dict")));
            for (k, v) in map {
                let _ = writer.write_event(Event::Start(BytesStart::new("key")));
                let _ = writer.write_event(Event::Text(BytesText::new(k)));
                let _ = writer.write_event(Event::End(BytesEnd::new("key")));
                write_plist_value(writer, v);
            }
            let _ = writer.write_event(Event::End(BytesEnd::new("dict")));
        }
    }
}

/// Serialize a plist dictionary back to clean XML plist.
pub fn serialize_xml_plist(dict: &BTreeMap<String, PlistValue>) -> String {
    let mut writer = Writer::new_with_indent(Cursor::new(Vec::new()), b' ', 2);
    let mut header = String::from(
        r#"<?xml version="1.0" encoding="UTF-8"?>
<!DOCTYPE plist PUBLIC "-//Apple//DTD PLIST 1.0//EN" "http://www.apple.com/DTDs/PropertyList-1.0.dtd">
<plist version="1.0">
"#,
    );
    write_plist_value(&mut writer, &PlistValue::Dict(dict.clone()));
    let body = String::from_utf8(writer.into_inner().into_inner()).unwrap_or_default();
    header.push_str(&body);
    header.push_str("\n</plist>\n");
    header
}

fn as_string_vec(v: &PlistValue) -> Option<Vec<String>> {
    match v {
        PlistValue::Array(items) => {
            let mut out = Vec::with_capacity(items.len());
            for it in items {
                if let PlistValue::String(s) = it {
                    out.push(s.clone());
                } else {
                    return None;
                }
            }
            Some(out)
        }
        _ => None,
    }
}

fn as_clusters(v: &PlistValue) -> Option<Vec<Vec<String>>> {
    match v {
        PlistValue::Array(items) => {
            let mut out = Vec::with_capacity(items.len());
            for it in items {
                out.push(as_string_vec(it)?);
            }
            Some(out)
        }
        _ => None,
    }
}

/// True 3-way merge for `Info.ulgroup` XML plist:
/// subtracts deleted keys, deleted `childOrder` IDs, and deleted `sheetClusters` IDs.
/// `remote_wins` breaks ties when both sides modified the same scalar key differently.
pub fn merge_info_plist_3way(
    base_xml: &str,
    local_xml: &str,
    remote_xml: &str,
    remote_wins: bool,
) -> Option<String> {
    let base = parse_xml_plist(base_xml)?;
    let local = parse_xml_plist(local_xml)?;
    let remote = parse_xml_plist(remote_xml)?;

    let mut all_keys: BTreeSet<String> = BTreeSet::new();
    all_keys.extend(base.keys().cloned());
    all_keys.extend(local.keys().cloned());
    all_keys.extend(remote.keys().cloned());

    let mut merged = BTreeMap::new();
    for key in all_keys {
        let b = base.get(&key);
        let l = local.get(&key);
        let r = remote.get(&key);

        match (b, l, r) {
            // Identical on both sides (including both deleted).
            (_, Some(lv), Some(rv)) if lv == rv => {
                merged.insert(key, lv.clone());
            }
            (_, None, None) => {}
            // Deleted in local, unchanged in remote -> stay deleted!
            (Some(bv), None, Some(rv)) if bv == rv => {}
            // Deleted in remote, unchanged in local -> stay deleted!
            (Some(bv), Some(lv), None) if bv == lv => {}
            // Deleted in one side, modified in the other -> winner decides.
            (Some(_), None, Some(rv)) => {
                if remote_wins {
                    merged.insert(key, rv.clone());
                }
            }
            (Some(_), Some(lv), None) => {
                if !remote_wins {
                    merged.insert(key, lv.clone());
                }
            }
            // Added in one side only.
            (None, Some(lv), None) => {
                merged.insert(key, lv.clone());
            }
            (None, None, Some(rv)) => {
                merged.insert(key, rv.clone());
            }
            // Present on both sides, modified differently.
            (b_opt, Some(lv), Some(rv)) => {
                // If only one side changed relative to base, adopt the changed side directly
                // (preserving remote-only reordering of childOrder / sheetClusters).
                if b_opt == Some(lv) {
                    merged.insert(key, rv.clone());
                    continue;
                }
                if b_opt == Some(rv) {
                    merged.insert(key, lv.clone());
                    continue;
                }

                if key == "childOrder" {
                    let bv = b_opt.and_then(as_string_vec).unwrap_or_default();
                    if let (Some(l_ord), Some(r_ord)) = (as_string_vec(lv), as_string_vec(rv)) {
                        let m = merge_order_3way(&bv, &l_ord, &r_ord);
                        merged.insert(
                            key,
                            PlistValue::Array(m.into_iter().map(PlistValue::String).collect()),
                        );
                        continue;
                    }
                } else if key == "sheetClusters" {
                    let bv = b_opt.and_then(as_clusters).unwrap_or_default();
                    if let (Some(l_cl), Some(r_cl)) = (as_clusters(lv), as_clusters(rv)) {
                        let m = merge_clusters_3way(&bv, &l_cl, &r_cl);
                        merged.insert(
                            key,
                            PlistValue::Array(
                                m.into_iter()
                                    .map(|c| {
                                        PlistValue::Array(
                                            c.into_iter().map(PlistValue::String).collect(),
                                        )
                                    })
                                    .collect(),
                            ),
                        );
                        continue;
                    }
                }

                if remote_wins {
                    merged.insert(key, rv.clone());
                } else {
                    merged.insert(key, lv.clone());
                }
            }
        }
    }

    Some(serialize_xml_plist(&merged))
}
