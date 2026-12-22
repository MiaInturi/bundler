use std::collections::HashMap;

use crate::{Diagnostic, Reason, Suggestion, diagnostics::Failure, suggestion::Search};
use anyhow::{Context, Result, ensure};
use percent_encoding::percent_decode_str;
use serde_json::Value;

#[derive(Clone, Debug, Eq, Hash, PartialEq)]
pub(crate) struct Target {
    pub file: String,
    pub pointer: String,
}

impl Target {
    pub fn resolve(base: &str, reference: &str) -> Result<Self> {
        Self::parse(base, reference)
            .map_err(|error| Failure::new(Reason::InvalidReference, error.to_string()).into())
    }

    fn parse(base: &str, reference: &str) -> Result<Self> {
        let (path, fragment) = reference.split_once('#').unwrap_or((reference, ""));
        let path = percent_decode_str(path).decode_utf8()?;
        ensure!(
            !path.starts_with('/') && !path.contains([':', '\\']),
            "Expected a relative file reference: {reference}"
        );
        let mut parts: Vec<_> = base.split('/').collect();
        if !path.is_empty() {
            parts.pop();
            for part in path.split('/') {
                match part {
                    "" | "." => (),
                    ".." => {
                        parts
                            .pop()
                            .context("Reference outside the document archive")?;
                    }
                    name => parts.push(name),
                }
            }
        }
        Ok(Self {
            file: parts.join("/"),
            pointer: percent_decode_str(fragment).decode_utf8()?.into_owned(),
        })
    }

    pub fn schema_name(&self) -> String {
        let key = self
            .pointer
            .strip_prefix("/components/schemas/")
            .and_then(|path| path.split('/').next())
            .or_else(|| self.pointer.rsplit('/').find(|s| !s.is_empty()));
        let file = self.file.rsplit('/').next().unwrap_or_default();
        let stem = file.rsplit_once('.').map_or(file, |(stem, _)| stem);
        let name: String = key
            .unwrap_or(stem)
            .replace("~1", "/")
            .replace("~0", "~")
            .chars()
            .map(|c| {
                if c.is_ascii_alphanumeric() || matches!(c, '_' | '.' | '-') {
                    c
                } else {
                    '_'
                }
            })
            .collect();
        let name = name.trim_matches(['_', '.', '-']);
        match name.as_bytes().first() {
            None => "Schema".into(),
            Some(b'0'..=b'9') => format!("Schema_{name}"),
            _ => name.into(),
        }
    }
}

pub(crate) struct Sources<F> {
    read: F,
    files: HashMap<String, Value>,
    pub raw: Option<HashMap<String, Vec<u8>>>,
}

impl<F: FnMut(&str) -> Result<Option<Vec<u8>>>> Sources<F> {
    pub fn new(read: F, diagnostics: bool) -> Self {
        Self {
            read,
            files: HashMap::new(),
            raw: diagnostics.then(HashMap::new),
        }
    }

    pub fn suggest_pointer(&self, issue: &Diagnostic) -> Option<Suggestion> {
        let raw = issue.reference.as_deref()?;
        let target = Target::resolve(issue.file.as_deref()?, raw).ok()?;
        Search::default().pointer(self.files.get(&target.file)?, raw)
    }

    pub fn lookup(&mut self, target: &Target) -> Result<Option<&Value>> {
        if !self.files.contains_key(&target.file) {
            let Some(data) = (self.read)(&target.file).map_err(|err| {
                Failure::new(Reason::ReadFile, format!("{err:#}")).file(&target.file)
            })?
            else {
                return Ok(None);
            };
            let document = crate::yaml::parse(&data);
            // Parser errors can have a source line even without a document or pointer.
            if let Some(raw) = &mut self.raw {
                raw.insert(target.file.clone(), data);
            }
            let document = document.map_err(|err| {
                let failure = Failure::parse(&target.file, &err);
                err.context(failure)
            })?;
            self.files.insert(target.file.clone(), document);
        }
        self.files[&target.file]
            .pointer(&target.pointer)
            .ok_or_else(|| {
                Failure::new(
                    Reason::MissingPointer,
                    format!("Missing pointer #{} in {}", target.pointer, target.file),
                )
                .into()
            })
            .map(Some)
    }

    pub fn get(&mut self, target: &Target) -> Result<&Value> {
        self.lookup(target)?.ok_or_else(|| {
            Failure::new(
                Reason::MissingFile,
                format!(
                    "ResolverError: Error opening file {}: no such file",
                    target.file
                ),
            )
            .into()
        })
    }
}
