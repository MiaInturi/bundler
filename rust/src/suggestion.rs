//! Conservative, diagnostic-only matching. Never use a suggestion to resolve a reference.
use crate::{escape, source::Target};
use serde_json::Value;

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Suggestion {
    pub reference: String,
    pub kind: Hint,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Hint {
    Lookalike {
        found: char,
        expected: char,
        position: usize,
    },
    Case,
    Typo,
}

// Bound work across all invalid links in one report, even for large channel maps.
#[derive(Default)]
pub(crate) struct Search {
    inspected: usize,
}

impl Search {
    pub(crate) fn pointer(&mut self, doc: &Value, raw: &str) -> Option<Suggestion> {
        let (file, fragment) = raw.split_once('#')?;
        let pointer = percent_encoding::percent_decode_str(fragment)
            .decode_utf8()
            .ok()?;
        let (parent, token) = pointer.rsplit_once('/')?;
        let fields = doc.pointer(parent)?.as_object()?;
        if token.len() > 256 {
            return None;
        }
        let name = token.replace("~1", "/").replace("~0", "~");
        if fields.contains_key(&name) {
            return None;
        }
        let (key, kind) = self.unique(&name, fields.keys().map(String::as_str))?;
        if !fields[key].is_object() && !fields[key].is_boolean() {
            return None;
        }
        let path = format!("{parent}/{}", escape(key));
        Some(Suggestion {
            reference: format!("{file}#{}", encode(&path)),
            kind,
        })
    }

    fn unique<'a>(
        &mut self,
        name: &str,
        candidates: impl Iterator<Item = &'a str>,
    ) -> Option<(&'a str, Hint)> {
        if name.is_empty() || name.len() > 256 {
            return None;
        }
        let mut result = None;
        for key in candidates {
            self.inspected += 1;
            if self.inspected > 32_768 || key == name {
                return None;
            }
            if key.is_empty() || key.len() > 256 || key.chars().any(char::is_control) {
                continue;
            }
            if let Some(kind) = difference(name, key) {
                if result.is_some() {
                    return None;
                }
                result = Some((key, kind));
            }
        }
        result
    }
}

/// Search archive entry names only in the directory named by the source reference.
/// The caller supplies file paths relative to the archive root.
pub fn suggest_file<'a>(
    source: &str,
    raw: &str,
    files: impl Iterator<Item = &'a str>,
) -> Option<Suggestion> {
    let target = Target::resolve(source, raw).ok()?;
    let (dir, filename) = split_path(&target.file);
    let (stem, ext) = filename.rsplit_once('.')?;
    if !matches!(ext.to_ascii_lowercase().as_str(), "yaml" | "yml" | "json") {
        return None;
    }
    if stem.is_empty() {
        return None;
    }
    let candidates = files.filter_map(|path| {
        let (folder, name) = split_path(path);
        let (_, suffix) = name.rsplit_once('.')?;
        (folder == dir && suffix.eq_ignore_ascii_case(ext) && !name.contains([':', '\\']))
            .then_some(name)
    });
    let (name, kind) = Search::default().unique(filename, candidates)?;
    let (candidate_stem, _) = name.rsplit_once('.')?;
    if kind == Hint::Typo && stem.chars().count().min(candidate_stem.chars().count()) < 4 {
        return None;
    }
    let path = raw.split('#').next()?;
    let (prefix, _) = split_path(path);
    let reference = format!("{prefix}{}{}", encode(name), &raw[path.len()..]);
    if Target::resolve(source, &reference).ok()?.file != format!("{dir}{name}") {
        return None;
    }
    Some(Suggestion { reference, kind })
}

fn split_path(path: &str) -> (&str, &str) {
    path.split_at(path.rfind('/').map_or(0, |i| i + 1))
}

fn encode(text: &str) -> String {
    text.replace('%', "%25")
        .replace('#', "%23")
        .replace(' ', "%20")
}

fn lookalikes(a: char, b: char) -> bool {
    "АВЕКМНОРСТХаеорсху"
        .chars()
        .zip("ABEKMHOPCTXaeopcxy".chars())
        .any(|pair| pair == (a, b) || pair == (b, a))
}

// Distance one only. After the first mismatch the remaining suffix must match
// exactly after one substitution, insertion, deletion or adjacent transposition.
fn difference(requested: &str, candidate: &str) -> Option<Hint> {
    if requested.eq_ignore_ascii_case(candidate)
        || (!requested.is_ascii() && requested.to_lowercase() == candidate.to_lowercase())
    {
        return Some(Hint::Case);
    }
    let mut left = requested.chars();
    let mut right = candidate.chars();
    let mut position = 1;
    let (a, b) = loop {
        match (left.next(), right.next()) {
            (Some(a), Some(b)) if a == b => position += 1,
            pair => break pair,
        }
    };
    if let (Some(found), Some(expected)) = (a, b)
        && left.as_str() == right.as_str()
        && lookalikes(found, expected)
    {
        return Some(Hint::Lookalike {
            found,
            expected,
            position,
        });
    }
    if requested.chars().count().min(candidate.chars().count()) < 4 {
        return None;
    }
    // A changed digit often denotes a different version or a numbered sibling.
    if a.is_some_and(char::is_numeric) || b.is_some_and(char::is_numeric) {
        return None;
    }
    let requested_tail = left.as_str();
    let candidate_tail = right.as_str();
    let edited = match (a, b) {
        (Some(a), Some(b)) => {
            let after_extra = requested_tail.strip_prefix(b);
            let after_missing = candidate_tail.strip_prefix(a);
            requested_tail == candidate_tail
                || after_extra == Some(candidate_tail)
                || after_missing == Some(requested_tail)
                || (after_extra.is_some() && after_extra == after_missing)
        }
        (Some(_), None) | (None, Some(_)) => requested_tail == candidate_tail,
        _ => false,
    };
    edited.then_some(Hint::Typo)
}
