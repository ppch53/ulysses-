use base64::engine::general_purpose::STANDARD as BASE64;
use base64::Engine;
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

fn xml_escape(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for ch in s.chars() {
        match ch {
            '&' => out.push_str("&amp;"),
            '<' => out.push_str("&lt;"),
            '>' => out.push_str("&gt;"),
            '"' => out.push_str("&quot;"),
            '\'' => out.push_str("&apos;"),
            _ => out.push(ch),
        }
    }
    out
}

/// Find the byte span `(start, end)` of the opening or self-closing `<sheet ...>` tag,
/// respecting quoted attribute values.
pub(crate) fn find_sheet_open_tag(text: &str) -> Option<(usize, usize, bool)> {
    let bytes = text.as_bytes();
    let mut i = 0usize;
    while i < bytes.len() {
        let rel = text[i..].find("<sheet")?;
        let start = i + rel;
        let after = start + 6;
        if after < bytes.len() {
            let next = bytes[after];
            if !matches!(next, b'>' | b'/' | b' ' | b'\t' | b'\r' | b'\n') {
                i = after;
                continue;
            }
        }
        let mut quote: Option<u8> = None;
        let mut j = after;
        while j < bytes.len() {
            let b = bytes[j];
            if let Some(q) = quote {
                if b == q {
                    quote = None;
                }
            } else if b == b'"' || b == b'\'' {
                quote = Some(b);
            } else if b == b'>' {
                let before = text[after..j].trim_end();
                let self_closing = before.ends_with('/');
                return Some((start, j + 1, self_closing));
            }
            j += 1;
        }
        return None;
    }
    None
}

fn normalize_sheet_open_tag(prefix: &str) -> (String, Option<String>) {
    if let Some((start, end, self_closing)) = find_sheet_open_tag(prefix) {
        let raw_tag = prefix[start..end].to_string();
        let norm_tag = if self_closing { "<sheet/>" } else { "<sheet>" };
        let mut norm = String::with_capacity(prefix.len());
        norm.push_str(&prefix[..start]);
        norm.push_str(norm_tag);
        norm.push_str(&prefix[end..]);
        (norm, Some(raw_tag))
    } else {
        (prefix.to_string(), None)
    }
}

/// Validate a Ulysses `Content.xml` file and return all referenced media IDs.
/// Rejects empty input, invalid UTF-8, malformed/unbalanced XML, non-`sheet` root,
/// and empty or unsafe media reference IDs.
pub fn validate_ulysses_content_xml(bytes: &[u8]) -> std::result::Result<Vec<String>, String> {
    if bytes.is_empty() {
        return Err("Content.xml is empty".into());
    }
    let text = std::str::from_utf8(bytes).map_err(|e| format!("Content.xml invalid UTF-8: {e}"))?;
    let mut reader = Reader::from_str(text);
    reader.config_mut().check_end_names = true;
    let mut buf = Vec::new();
    let mut depth: usize = 0;
    let mut saw_root = false;
    let mut capture_media = false;
    let mut media_buf = String::new();
    let mut media_refs = Vec::new();

    let is_media_elem = |e: &BytesStart<'_>| -> bool {
        let ln = e.local_name();
        let name = ln.as_ref();
        if name == b"attribute" {
            for attr in e.attributes().flatten() {
                if attr.key.as_ref() == b"identifier" {
                    if let Ok(v) = attr.unescape_value() {
                        if v.as_ref() == "image" {
                            return true;
                        }
                    }
                }
            }
        } else if name == b"attachment" {
            for attr in e.attributes().flatten() {
                if attr.key.as_ref() == b"type" {
                    if let Ok(v) = attr.unescape_value() {
                        if v.as_ref() == "image" || v.as_ref() == "file" {
                            return true;
                        }
                    }
                }
            }
        }
        false
    };

    loop {
        match reader.read_event_into(&mut buf) {
            Ok(Event::Start(e)) => {
                if depth == 0 {
                    if saw_root {
                        return Err("Content.xml has multiple root elements".into());
                    }
                    if e.local_name().as_ref() != b"sheet" {
                        return Err("Content.xml root element is not <sheet>".into());
                    }
                    saw_root = true;
                }
                if is_media_elem(&e) {
                    capture_media = true;
                    media_buf.clear();
                }
                depth += 1;
            }
            Ok(Event::Empty(e)) => {
                if depth == 0 {
                    if saw_root {
                        return Err("Content.xml has multiple root elements".into());
                    }
                    if e.local_name().as_ref() != b"sheet" {
                        return Err("Content.xml root element is not <sheet>".into());
                    }
                    saw_root = true;
                }
                if is_media_elem(&e) {
                    return Err("Content.xml contains empty media reference".into());
                }
            }
            Ok(Event::Text(t)) => {
                if capture_media {
                    let s = t
                        .unescape()
                        .map_err(|e| format!("Content.xml invalid entity: {e}"))?;
                    media_buf.push_str(&s);
                }
            }
            Ok(Event::CData(c)) => {
                if capture_media {
                    media_buf.push_str(&String::from_utf8_lossy(c.as_ref()));
                }
            }
            Ok(Event::End(e)) => {
                if depth == 0 {
                    return Err("Content.xml has unexpected closing tag".into());
                }
                if capture_media
                    && matches!(e.local_name().as_ref(), b"attribute" | b"attachment")
                {
                    let id = media_buf.trim();
                    if id.is_empty()
                        || id.contains('/')
                        || id.contains('\\')
                        || id.contains('\0')
                        || id.chars().any(|c| c.is_whitespace())
                    {
                        return Err(format!("Content.xml has invalid media reference id: {id:?}"));
                    }
                    media_refs.push(id.to_string());
                    capture_media = false;
                    media_buf.clear();
                }
                depth -= 1;
            }
            Ok(Event::Eof) => break,
            Err(e) => return Err(format!("Content.xml parse error: {e}")),
            _ => {}
        }
        buf.clear();
    }

    if !saw_root {
        return Err("Content.xml missing <sheet> root element".into());
    }
    if depth != 0 {
        return Err("Content.xml has unclosed XML elements".into());
    }
    Ok(media_refs)
}

fn split_keywords_list(raw: &str) -> Vec<String> {
    let mut out = Vec::new();
    let mut seen = BTreeSet::new();
    for part in raw.split(',') {
        let t = part.trim();
        if !t.is_empty() && seen.insert(t.to_string()) {
            out.push(t.to_string());
        }
    }
    out
}

fn merge_keywords_3way(base: &[String], local: &[String], remote: &[String]) -> Vec<String> {
    let base_set: BTreeSet<&str> = base.iter().map(|s| s.as_str()).collect();
    let local_set: BTreeSet<&str> = local.iter().map(|s| s.as_str()).collect();
    let remote_set: BTreeSet<&str> = remote.iter().map(|s| s.as_str()).collect();

    let mut removed: BTreeSet<&str> = BTreeSet::new();
    for k in &base_set {
        if !local_set.contains(k) || !remote_set.contains(k) {
            removed.insert(k);
        }
    }
    let mut out = Vec::new();
    let mut seen = BTreeSet::new();
    for k in local.iter().chain(remote.iter()) {
        if !removed.contains(k.as_str()) && seen.insert(k.clone()) {
            out.push(k.clone());
        }
    }
    out
}

/// Locate `<attachment type="keywords">...</attachment>` or `<attachment type="keywords"/>`
/// inside an XML fragment, returning `(elem_start, elem_end, keywords_vec)`.
fn find_keywords_attachment(xml: &str) -> Option<(usize, usize, Vec<String>)> {
    let mut reader = Reader::from_str(xml);
    // Suffix fragments start at `</string>` (whose opening tag lives in the prefix).
    reader.config_mut().check_end_names = false;
    reader.config_mut().allow_unmatched_ends = true;
    let mut buf = Vec::new();
    let mut in_kw = false;
    let mut kw_start = 0usize;
    let mut kw_text = String::new();

    let is_kw = |e: &BytesStart<'_>| -> bool {
        if e.local_name().as_ref() != b"attachment" {
            return false;
        }
        e.attributes().flatten().any(|a| {
            a.key.as_ref() == b"type"
                && a.unescape_value()
                    .map(|v| v.as_ref() == "keywords")
                    .unwrap_or(false)
        })
    };

    loop {
        let start_pos = reader.buffer_position() as usize;
        match reader.read_event_into(&mut buf) {
            Ok(Event::Start(e)) if !in_kw && is_kw(&e) => {
                in_kw = true;
                kw_start = start_pos;
                kw_text.clear();
            }
            Ok(Event::Empty(e)) if !in_kw && is_kw(&e) => {
                let end_pos = reader.buffer_position() as usize;
                return Some((start_pos, end_pos, Vec::new()));
            }
            Ok(Event::Text(t)) if in_kw => {
                kw_text.push_str(&t.unescape().ok()?);
            }
            Ok(Event::CData(c)) if in_kw => {
                kw_text.push_str(&String::from_utf8_lossy(c.as_ref()));
            }
            Ok(Event::End(e)) if in_kw && e.local_name().as_ref() == b"attachment" => {
                let end_pos = reader.buffer_position() as usize;
                return Some((kw_start, end_pos, split_keywords_list(&kw_text)));
            }
            Ok(Event::Eof) | Err(_) => break,
            _ => {}
        }
        buf.clear();
    }
    None
}

fn sanitize_keyword(keyword: &str) -> Option<String> {
    let mut cleaned = String::with_capacity(keyword.len());
    let mut prev_space = false;
    for ch in keyword.chars() {
        let mapped = if ch == ',' || ch.is_control() || ch.is_whitespace() {
            ' '
        } else {
            ch
        };
        if mapped == ' ' {
            if !prev_space && !cleaned.is_empty() {
                cleaned.push(' ');
                prev_space = true;
            }
        } else {
            cleaned.push(mapped);
            prev_space = false;
        }
    }
    let trimmed = cleaned.trim().to_string();
    if trimmed.is_empty() {
        None
    } else {
        Some(trimmed)
    }
}

/// Inject a conflict tag into Ulysses `Content.xml`'s `<attachment type="keywords">`.
/// Validates output XML before returning `Some(bytes)`.
pub fn inject_ulysses_conflict_keyword(bytes: &[u8], keyword: &str) -> Option<Vec<u8>> {
    let clean_kw = sanitize_keyword(keyword)?;
    let xml = std::str::from_utf8(bytes).ok()?;
    let escaped_kw = xml_escape(&clean_kw);

    let out = if let Some((start, end, existing)) = find_keywords_attachment(xml) {
        let mut updated = existing;
        if !updated.iter().any(|k| k.trim() == clean_kw) {
            updated.push(clean_kw);
        }
        let body = updated
            .iter()
            .map(|k| xml_escape(k))
            .collect::<Vec<_>>()
            .join(", ");
        format!(
            "{}<attachment type=\"keywords\">{body}</attachment>{}",
            &xml[..start],
            &xml[end..]
        )
    } else if let Some(idx) = xml.rfind("</attachments>") {
        format!(
            "{}<attachment type=\"keywords\">{escaped_kw}</attachment>{}",
            &xml[..idx],
            &xml[idx..]
        )
    } else if let Some(idx) = xml.rfind("</sheet>") {
        format!(
            "{}<attachments><attachment type=\"keywords\">{escaped_kw}</attachment></attachments>{}",
            &xml[..idx],
            &xml[idx..]
        )
    } else if let Some((start, end, true)) = find_sheet_open_tag(xml) {
        let raw = &xml[start..end];
        let expanded_open = format!("{}>", raw.trim_end().trim_end_matches("/>").trim_end());
        format!(
            "{}{expanded_open}<attachments><attachment type=\"keywords\">{escaped_kw}</attachment></attachments></sheet>{}",
            &xml[..start],
            &xml[end..]
        )
    } else {
        return None;
    };

    let out_bytes = out.into_bytes();
    validate_ulysses_content_xml(&out_bytes).ok()?;
    Some(out_bytes)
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

fn merge_xml_prefix_3way(base: &str, local: &str, remote: &str, remote_wins: bool) -> TextMergeResult {
    if local == remote {
        return TextMergeResult::Merged(local.to_string());
    }
    if local == base {
        return TextMergeResult::Merged(remote.to_string());
    }
    if remote == base {
        return TextMergeResult::Merged(local.to_string());
    }
    let (nb, bt) = normalize_sheet_open_tag(base);
    let (nl, lt) = normalize_sheet_open_tag(local);
    let (nr, rt) = normalize_sheet_open_tag(remote);
    let merged_norm = match merge_xml_segment_3way(&nb, &nl, &nr) {
        TextMergeResult::Merged(m) => m,
        TextMergeResult::Conflict => return TextMergeResult::Conflict,
    };
    let chosen_tag = if lt == rt {
        lt
    } else if lt == bt {
        rt
    } else if rt == bt {
        lt
    } else if remote_wins {
        rt.or(lt)
    } else {
        lt.or(rt)
    };
    if let (Some(tag), Some((s, e, _))) = (chosen_tag, find_sheet_open_tag(&merged_norm)) {
        TextMergeResult::Merged(format!("{}{tag}{}", &merged_norm[..s], &merged_norm[e..]))
    } else {
        TextMergeResult::Merged(merged_norm)
    }
}

fn merge_xml_suffix_3way(base: &str, local: &str, remote: &str) -> TextMergeResult {
    if local == remote {
        return TextMergeResult::Merged(local.to_string());
    }
    if local == base {
        return TextMergeResult::Merged(remote.to_string());
    }
    if remote == base {
        return TextMergeResult::Merged(local.to_string());
    }

    // Special-case `<attachment type="keywords">`: perform 3-way set merge so concurrent
    // keyword edits on a single XML line never produce a spurious conflict.
    const KW_PLACEHOLDER: &str = "<attachment type=\"keywords\"/>";
    let bkw = find_keywords_attachment(base);
    let lkw = find_keywords_attachment(local);
    let rkw = find_keywords_attachment(remote);

    let replace_kw = |xml: &str, found: &Option<(usize, usize, Vec<String>)>| -> String {
        if let Some((s, e, _)) = found {
            format!("{}{KW_PLACEHOLDER}{}", &xml[..*s], &xml[*e..])
        } else {
            xml.to_string()
        }
    };

    if let (Some(l), Some(r)) = (&lkw, &rkw) {
        let sk_b = replace_kw(base, &bkw);
        let sk_l = replace_kw(local, &lkw);
        let sk_r = replace_kw(remote, &rkw);
        let empty = Vec::new();
        let merged_kws = merge_keywords_3way(
            bkw.as_ref().map(|x| &x.2).unwrap_or(&empty),
            &l.2,
            &r.2,
        );
        let sk_merged = if bkw.is_some() {
            merge_xml_segment_3way(&sk_b, &sk_l, &sk_r)
        } else if sk_l == sk_r {
            TextMergeResult::Merged(sk_l)
        } else {
            // Handle case where base lacked <attachment type="keywords"> (and maybe <attachments>).
            let strip_kw = |xml: &str, found: &Option<(usize, usize, Vec<String>)>| -> String {
                if let Some((s, e, _)) = found {
                    let s2 = format!("{}{}", &xml[..*s], &xml[*e..]);
                    s2.replace("<attachments></attachments>", "")
                } else {
                    xml.to_string()
                }
            };
            let sb = strip_kw(base, &bkw);
            let sl = strip_kw(local, &lkw);
            let sr = strip_kw(remote, &rkw);
            if sb == sl && sb == sr {
                TextMergeResult::Merged(sk_l)
            } else {
                TextMergeResult::Conflict
            }
        };
        if let TextMergeResult::Merged(skeleton) = sk_merged {
            let kw_xml = if merged_kws.is_empty() {
                String::new()
            } else {
                let body = merged_kws
                    .iter()
                    .map(|k| xml_escape(k))
                    .collect::<Vec<_>>()
                    .join(", ");
                format!("<attachment type=\"keywords\">{body}</attachment>")
            };
            if let Some(pos) = skeleton.find(KW_PLACEHOLDER) {
                let mut rebuilt = format!(
                    "{}{kw_xml}{}",
                    &skeleton[..pos],
                    &skeleton[pos + KW_PLACEHOLDER.len()..]
                );
                if merged_kws.is_empty() {
                    rebuilt = rebuilt.replace("<attachments></attachments>", "");
                }
                return TextMergeResult::Merged(rebuilt);
            }
        }
    }

    merge_xml_segment_3way(base, local, remote)
}

/// 3-way paragraph merge for Ulysses `Content.xml`, preserving non-body XML sections
/// such as `<markup>` and `<attachments>`, normalizing `<sheet ...>` attribute churn,
/// merging `<attachment type="keywords">`, and failing closed on invalid XML.
pub fn merge_ulysses_content_xml_3way(
    base: &str,
    local: &str,
    remote: &str,
) -> TextMergeResult {
    merge_ulysses_content_xml_3way_with_winner(base, local, remote, true)
}

/// Like `merge_ulysses_content_xml_3way`, using `remote_wins` to resolve ties in
/// root `<sheet ...>` opening-tag attributes (such as `app_version`).
pub fn merge_ulysses_content_xml_3way_with_winner(
    base: &str,
    local: &str,
    remote: &str,
    remote_wins: bool,
) -> TextMergeResult {
    let (Some((bp, bb, bs)), Some((lp, lb, ls)), Some((rp, rb, rs))) = (
        split_ulysses_paragraphs(base),
        split_ulysses_paragraphs(local),
        split_ulysses_paragraphs(remote),
    ) else {
        // Fail closed: never fall back to raw line-level merge on unparseable XML.
        return TextMergeResult::Conflict;
    };

    let merged_prefix = match merge_xml_prefix_3way(&bp, &lp, &rp, remote_wins) {
        TextMergeResult::Merged(p) => p,
        TextMergeResult::Conflict => return TextMergeResult::Conflict,
    };
    let merged_suffix = match merge_xml_suffix_3way(&bs, &ls, &rs) {
        TextMergeResult::Merged(s) => s,
        TextMergeResult::Conflict => return TextMergeResult::Conflict,
    };
    let Some(merged_blocks) = merge_units_3way(&bb, &lb, &rb) else {
        return TextMergeResult::Conflict;
    };
    let merged = format!("{merged_prefix}{}{merged_suffix}", merged_blocks.concat());
    if validate_ulysses_content_xml(merged.as_bytes()).is_err() {
        return TextMergeResult::Conflict;
    }
    TextMergeResult::Merged(merged)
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

fn plist_crate_value_to_local(val: plist::Value) -> PlistValue {
    match val {
        plist::Value::String(s) => PlistValue::String(s),
        plist::Value::Integer(i) => {
            if let Some(v) = i.as_signed() {
                PlistValue::Integer(v.to_string())
            } else if let Some(v) = i.as_unsigned() {
                PlistValue::Integer(v.to_string())
            } else {
                PlistValue::Integer("0".into())
            }
        }
        plist::Value::Real(r) => PlistValue::Real(r.to_string()),
        plist::Value::Date(d) => PlistValue::Date(d.to_xml_format()),
        plist::Value::Data(bytes) => PlistValue::Data(BASE64.encode(bytes)),
        plist::Value::Boolean(b) => PlistValue::Bool(b),
        plist::Value::Array(items) => {
            PlistValue::Array(items.into_iter().map(plist_crate_value_to_local).collect())
        }
        plist::Value::Dictionary(dict) => PlistValue::Dict(
            dict.into_iter()
                .map(|(k, v)| (k, plist_crate_value_to_local(v)))
                .collect(),
        ),
        plist::Value::Uid(u) => PlistValue::Integer(u.get().to_string()),
        _ => PlistValue::String(String::new()),
    }
}

/// Parse an Apple plist dictionary from either binary (`bplist00`) or XML bytes.
/// Preserves exact text formatting for XML plists via `parse_xml_plist` first.
pub fn parse_plist_bytes(bytes: &[u8]) -> Option<BTreeMap<String, PlistValue>> {
    if bytes.starts_with(b"bplist") {
        let val = plist::Value::from_reader(Cursor::new(bytes)).ok()?;
        return match plist_crate_value_to_local(val) {
            PlistValue::Dict(map) => Some(map),
            _ => None,
        };
    }
    if let Ok(xml) = std::str::from_utf8(bytes) {
        if let Some(map) = parse_xml_plist(xml) {
            return Some(map);
        }
    }
    let val = plist::Value::from_reader_xml(Cursor::new(bytes)).ok()?;
    match plist_crate_value_to_local(val) {
        PlistValue::Dict(map) => Some(map),
        _ => None,
    }
}

/// Recursive 3-way merge for plist dictionaries:
/// nested dicts (e.g. `resolutionData`, `versioning`) merge per key;
/// `childOrder` and `sheetClusters` subtract relative-to-base deletions.
pub fn merge_plist_dicts_3way(
    base: &BTreeMap<String, PlistValue>,
    local: &BTreeMap<String, PlistValue>,
    remote: &BTreeMap<String, PlistValue>,
    remote_wins: bool,
    is_root: bool,
) -> BTreeMap<String, PlistValue> {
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

                // Recursive per-key merge for nested dictionaries (e.g. resolutionData / versioning).
                if let (PlistValue::Dict(ld), PlistValue::Dict(rd)) = (lv, rv) {
                    let empty_dict = BTreeMap::new();
                    let bd = match b_opt {
                        Some(PlistValue::Dict(d)) => d,
                        _ => &empty_dict,
                    };
                    let sub = merge_plist_dicts_3way(bd, ld, rd, remote_wins, false);
                    merged.insert(key, PlistValue::Dict(sub));
                    continue;
                }

                if is_root && key == "childOrder" {
                    let bv = b_opt.and_then(as_string_vec).unwrap_or_default();
                    if let (Some(l_ord), Some(r_ord)) = (as_string_vec(lv), as_string_vec(rv)) {
                        let m = merge_order_3way(&bv, &l_ord, &r_ord);
                        merged.insert(
                            key,
                            PlistValue::Array(m.into_iter().map(PlistValue::String).collect()),
                        );
                        continue;
                    }
                } else if is_root && key == "sheetClusters" {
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

    merged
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
    let merged = merge_plist_dicts_3way(&base, &local, &remote, remote_wins, true);
    Some(serialize_xml_plist(&merged))
}

/// 3-way merge for binary or XML Apple plist bytes, outputting clean XML plist bytes.
pub fn merge_plist_bytes_3way(
    base: &[u8],
    local: &[u8],
    remote: &[u8],
    remote_wins: bool,
) -> Option<Vec<u8>> {
    let b = parse_plist_bytes(base)?;
    let l = parse_plist_bytes(local)?;
    let r = parse_plist_bytes(remote)?;
    let merged = merge_plist_dicts_3way(&b, &l, &r, remote_wins, true);
    Some(serialize_xml_plist(&merged).into_bytes())
}

/// Insert `child_name` into `sheetClusters` of either a binary or XML `Info.ulgroup` plist.
pub fn plist_insert_sheet_cluster(bytes: &[u8], child_name: &str) -> Option<Vec<u8>> {
    let mut dict = parse_plist_bytes(bytes)?;
    let entry = dict
        .entry("sheetClusters".to_string())
        .or_insert_with(|| PlistValue::Array(Vec::new()));
    if let PlistValue::Array(clusters) = entry {
        let exists = clusters.iter().any(|c| match c {
            PlistValue::Array(items) => items
                .iter()
                .any(|i| matches!(i, PlistValue::String(s) if s == child_name)),
            _ => false,
        });
        if !exists {
            clusters.push(PlistValue::Array(vec![PlistValue::String(
                child_name.to_string(),
            )]));
        }
    }
    Some(serialize_xml_plist(&dict).into_bytes())
}
