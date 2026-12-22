//! Bundle one AsyncAPI document from an isolated set of files.
mod diagnostics;
mod links;
mod order;
mod source;
mod suggestion;
mod validation;
mod yaml;

use diagnostics::Failure;
pub use diagnostics::{BundleReport, Diagnostic, Reason, Snippet};
pub use suggestion::{Hint, Suggestion, suggest_file};

use anyhow::{Result, ensure};
use indexmap::IndexMap;
use serde_json::{Map, Value, json};
use source::{Sources, Target};
use std::collections::{HashMap, HashSet};

/// The reader returns None for missing files. All paths are relative to the
/// supplied file set. No filesystem, network or process state is consulted.
pub fn bundle(root: &str, read: impl FnMut(&str) -> Result<Option<Vec<u8>>>) -> Result<Value> {
    run(root, read, false).result
}

/// Bundle with source locations for the first fatal error or all validation issues.
/// The reader is called at most once per successfully loaded file.
pub fn bundle_with_diagnostics(
    root: &str,
    read: impl FnMut(&str) -> Result<Option<Vec<u8>>>,
) -> BundleReport {
    run(root, read, true)
}

fn run(
    root: &str,
    read: impl FnMut(&str) -> Result<Option<Vec<u8>>>,
    diagnostics: bool,
) -> BundleReport {
    let mut state = Bundler {
        v3: false,
        sources: Sources::new(read, diagnostics),
        errors: Vec::new(),
        names: HashMap::new(),
        schemas: IndexMap::new(),
        mappings: Vec::new(),
        origins: HashMap::new(),
        visiting: HashSet::new(),
        bare_refs: HashSet::new(),
        expanded: 0,
    };
    let result = state.build(root);
    if let Some(raw) = &state.sources.raw {
        match &result {
            Ok(doc) => validation::validate(doc, root, &state.origins, &mut state.errors),
            Err(error) => {
                state.errors.clear();
                if let Some(mut issue) = Failure::diagnostic(error, root) {
                    if issue.reason == Reason::MissingPointer {
                        issue.suggestion = state.sources.suggest_pointer(&issue);
                    }
                    state.errors.push(issue);
                }
            }
        }
        diagnostics::locate(&mut state.errors, raw, &state.origins);
    }
    BundleReport {
        result,
        errors: state.errors,
    }
}

struct Mapping {
    target: Target,
    file: String,
    path: String,
    raw: String,
}

struct Bundler<F> {
    sources: Sources<F>,
    v3: bool,
    names: HashMap<Target, String>,
    schemas: IndexMap<String, Value>,
    mappings: Vec<Mapping>,
    errors: Vec<Diagnostic>,
    origins: HashMap<String, Target>,
    visiting: HashSet<Target>,
    bare_refs: HashSet<Target>,
    expanded: usize,
}

#[derive(Clone, Copy, PartialEq)]
enum ContextKind {
    Document,
    Schema,
    SchemaMap,
    Literal,
}

impl ContextKind {
    fn child(self, key: &str) -> Self {
        use ContextKind::*;
        match self {
            SchemaMap => Schema,
            Schema => match key {
                "properties" | "patternProperties" | "definitions" | "$defs"
                | "dependentSchemas" | "dependencies" => SchemaMap,
                "schema"
                | "payload"
                | "headers"
                | "items"
                | "additionalItems"
                | "contains"
                | "additionalProperties"
                | "propertyNames"
                | "if"
                | "then"
                | "else"
                | "not"
                | "unevaluatedItems"
                | "unevaluatedProperties"
                | "allOf"
                | "oneOf"
                | "anyOf"
                | "prefixItems" => Schema,
                _ => Literal,
            },
            Document => match key {
                "schema" | "payload" | "headers" => Schema,
                "examples" | "example" => Literal,
                _ if key.starts_with("x-") => Literal,
                _ => Document,
            },
            Literal => Literal,
        }
    }
}

fn reference(value: &Value) -> Option<&str> {
    value.get("$ref")?.as_str()
}

fn escape(s: &str) -> String {
    s.replace('~', "~0").replace('/', "~1")
}

fn stem(name: &str) -> &str {
    name.rsplit_once('_')
        .filter(|(_, suffix)| suffix.parse::<usize>().is_ok())
        .map_or(name, |(stem, _)| stem)
}

// A bare reference primes the JS parser's cache. Later uses of the same
// target can only supply fields missing from the cached object.
fn with_siblings(source: &Value, usage: &Value, cached: bool) -> Value {
    let Some(siblings) = usage.as_object().filter(|v| v.len() > 1) else {
        return source.clone();
    };
    let Some(schema) = source.as_object() else {
        return source.clone();
    };
    let (first, second) = if cached {
        (schema, siblings)
    } else {
        (siblings, schema)
    };
    let mut fields = first.clone();
    fields.shift_remove("$ref");
    for (key, value) in second {
        if key != "$ref" || !cached {
            fields.entry(key).or_insert_with(|| value.clone());
        }
    }
    Value::Object(fields)
}

fn order_document(mut doc: Value) -> Value {
    let mut keys = vec![
        "asyncapi",
        "id",
        "info",
        "tags",
        "externalDocs",
        "defaultContentType",
        "servers",
        "channels",
        "operations",
        "components",
    ];
    let object = doc.as_object_mut().unwrap();
    let extra: Vec<_> = object
        .keys()
        .enumerate()
        .filter(|(_, key)| !keys.contains(&key.as_str()))
        .map(|(i, k)| (i, k.clone()))
        .collect();
    for (i, key) in &extra {
        keys.insert(*i, key);
    }
    Value::Object(
        keys.into_iter()
            .filter_map(|k| object.remove(k).map(|v| (k.to_owned(), v)))
            .collect(),
    )
}

impl<F: FnMut(&str) -> Result<Option<Vec<u8>>>> Bundler<F> {
    fn build(&mut self, root: &str) -> Result<Value> {
        let mut doc = self
            .sources
            .get(&Target {
                file: root.to_owned(),
                pointer: String::new(),
            })?
            .clone();
        ensure!(
            doc.get("asyncapi")
                .is_some_and(|version| version.is_string() || version.is_number()),
            Failure::new(Reason::InvalidVersion, "Missing AsyncAPI version").at(
                root,
                "/asyncapi",
                None
            )
        );
        self.v3 = doc["asyncapi"]
            .as_str()
            .is_some_and(|s| s.starts_with("3."));
        let declared = self.reserve_components(&mut doc, root)?;
        self.walk(&mut doc, root, "", ContextKind::Document, 0)?;
        self.finish_schemas(root, declared)?;
        if self.v3 {
            self.link_operations(&mut doc);
        }
        ensure!(
            doc["components"].is_null() || doc["components"].is_object(),
            Failure::new(
                Reason::InvalidComponents,
                "Expected an object for components"
            )
            .at(root, "/components", None)
        );
        doc["components"]["schemas"] =
            Value::Object(order::ordered(std::mem::take(&mut self.schemas)));
        Ok(order_document(doc))
    }

    fn reserve_components(&mut self, doc: &mut Value, root: &str) -> Result<Vec<String>> {
        if let Some(schemas) = doc
            .pointer_mut("/components/schemas")
            .and_then(Value::as_object_mut)
        {
            for (name, value) in std::mem::take(schemas) {
                let target = Target {
                    file: root.to_owned(),
                    pointer: format!("/components/schemas/{}", escape(&name)),
                };
                self.names.insert(target.clone(), name.clone());
                if let Some(reference) = reference(&value) {
                    let referenced = Target::resolve(root, reference)
                        .map_err(|e| Failure::at_ref(e, root, &target.pointer, reference))?;
                    self.names.entry(referenced).or_insert(name.clone());
                }
                self.schemas.insert(name, value);
            }
        }
        Ok(self.schemas.keys().cloned().collect())
    }

    fn walk(
        &mut self,
        value: &mut Value,
        file: &str,
        path: &str,
        kind: ContextKind,
        depth: usize,
    ) -> Result<()> {
        ensure!(
            depth < 128,
            Failure::new(Reason::DepthLimit, "Reference nesting limit exceeded")
                .at(file, path, None)
        );
        // Even a small set of files can expand exponentially through repeated local refs.
        self.expanded += 1;
        ensure!(
            self.expanded <= 1_000_000,
            Failure::new(Reason::SizeLimit, "Expanded document too large").at(file, path, None)
        );
        if kind == ContextKind::Literal {
            return Ok(());
        }
        if kind != ContextKind::SchemaMap && value.get("$ref").is_some() {
            if reference(value).is_some() {
                return self
                    .resolve(value, file, path, kind, depth)
                    .map_err(|e| Failure::at_ref(e, file, path, reference(value).unwrap()));
            }
            if self.sources.raw.is_some() {
                self.errors.push(Diagnostic::new(Reason::InvalidRefType).at(
                    file,
                    &format!("{path}/$ref"),
                    None,
                ));
            }
        }
        match value {
            Value::Array(items) => {
                for (i, item) in items.iter_mut().enumerate() {
                    self.walk(item, file, &format!("{path}/{i}"), kind, depth + 1)?;
                }
            }
            Value::Object(fields) => {
                if kind == ContextKind::Schema {
                    self.discriminator(fields, file, path)?;
                }
                if kind != ContextKind::SchemaMap {
                    fields.shift_remove("x-origin");
                    fields.shift_remove("x-discriminator-mapping");
                }
                for (key, item) in fields {
                    let child = format!("{path}/{}", escape(key));
                    if self.v3 && kind == ContextKind::Document && links::is_link(path, key) {
                        self.record_links(item, file, &child)?;
                        continue;
                    }
                    self.walk(item, file, &child, kind.child(key), depth + 1)?;
                }
            }
            _ => (),
        }
        Ok(())
    }

    fn resolve(
        &mut self,
        value: &mut Value,
        file: &str,
        path: &str,
        kind: ContextKind,
        depth: usize,
    ) -> Result<()> {
        let raw = reference(value).unwrap();
        let target = Target::resolve(file, raw)?;
        let bare = value.as_object().is_some_and(|fields| fields.len() == 1);
        let cached = self.bare_refs.contains(&target);
        let external = !raw.starts_with('#');
        if bare {
            self.bare_refs.insert(target.clone());
        }
        // Expand local references in place, keeping a link to break cycles.
        if kind == ContextKind::Schema && (external || self.visiting.contains(&target)) {
            let name = self.register(target.clone(), value, depth)?;
            let source = self.sources.get(&target)?;
            let mut local = json!({"$ref":format!("#/components/schemas/{}",escape(&name))});
            let (first, second) = if cached {
                (source, &*value)
            } else {
                (&*value, source)
            };
            for key in ["description", "summary"] {
                if let Some(text) = first
                    .get(key)
                    .or_else(|| second.get(key))
                    .and_then(Value::as_str)
                {
                    local[key] = Value::String(text.to_owned());
                }
            }
            *value = local;
            return Ok(());
        }
        self.origins.insert(path.to_owned(), target.clone());
        ensure!(
            self.visiting.insert(target.clone()),
            Failure::new(
                Reason::CircularReference,
                format!("Circular non-schema reference: {raw}")
            )
        );
        let source = self.sources.get(&target)?;
        let mut resolved = with_siblings(source, value, cached);
        self.walk(&mut resolved, &target.file, path, kind, depth + 1)?;
        self.visiting.remove(&target);
        *value = resolved;
        Ok(())
    }
    fn register(&mut self, target: Target, usage: &Value, depth: usize) -> Result<String> {
        if let Some(name) = self.names.get(&target) {
            return Ok(name.clone());
        }
        let mut schema = with_siblings(self.sources.get(&target)?, usage, false);
        let base = target.schema_name();
        let mut name = base.clone();
        let mut suffix = 2;
        while self.schemas.contains_key(&name) {
            name = format!("{base}_{suffix}");
            suffix += 1;
        }
        // Reserve the name before descending so recursive references stay local.
        self.names.insert(target.clone(), name.clone());
        self.schemas.insert(name.clone(), Value::Null);
        let path = format!("/components/schemas/{}", escape(&name));
        self.origins.insert(path.clone(), target.clone());
        self.walk(
            &mut schema,
            &target.file,
            &path,
            ContextKind::Schema,
            depth + 1,
        )?;
        if let Some((existing, _)) = self
            .schemas
            .iter()
            .find(|(k, v)| stem(k) == stem(&base) && **v == schema && !v.is_null())
        {
            let existing = existing.clone();
            self.schemas.shift_remove(&name);
            self.names.insert(target, existing.clone());
            return Ok(existing);
        }
        self.schemas.insert(name.clone(), schema);
        Ok(name)
    }

    fn discriminator(
        &mut self,
        fields: &mut Map<String, Value>,
        file: &str,
        path: &str,
    ) -> Result<()> {
        let mapping = fields
            .get("discriminator")
            .and_then(|v| v.get("mapping"))
            .or_else(|| fields.get("x-discriminator-mapping"));
        if let Some(map) = mapping.and_then(Value::as_object) {
            let key = if fields
                .get("discriminator")
                .and_then(|d| d.get("mapping"))
                .is_some()
            {
                "discriminator/mapping"
            } else {
                "x-discriminator-mapping"
            };
            for (name, value) in map {
                let Some(raw) = value.as_str() else { continue };
                if raw.split('#').next().is_some_and(|p| {
                    p.ends_with(".yaml") || p.ends_with(".yml") || p.ends_with(".json")
                }) {
                    let path = format!("{path}/{key}/{}", escape(name));
                    let target = Target::resolve(file, raw)
                        .map_err(|e| Failure::at_ref(e, file, &path, raw))?;
                    self.mappings.push(Mapping {
                        target,
                        file: file.to_owned(),
                        path,
                        raw: raw.to_owned(),
                    });
                }
            }
        }
        if let Some(d) = fields.get_mut("discriminator").filter(|d| d.is_object()) {
            if let Some(key) = d.get("propertyName").and_then(Value::as_str) {
                *d = Value::String(key.to_owned());
            } else {
                fields.shift_remove("discriminator");
            }
        }
        Ok(())
    }

    fn finish_schemas(&mut self, root: &str, declared: Vec<String>) -> Result<()> {
        for name in declared {
            let mut schema = self.schemas[&name].take();
            let path = format!("/components/schemas/{}", escape(&name));
            if let Some(raw) = reference(&schema) {
                let site = |e| Failure::at_ref(e, root, &path, raw);
                let target = Target::resolve(root, raw).map_err(site)?;
                self.origins.insert(path.clone(), target.clone());
                schema = with_siblings(self.sources.get(&target).map_err(site)?, &schema, false);
                self.walk(&mut schema, &target.file, &path, ContextKind::Schema, 0)?;
            } else {
                self.walk(&mut schema, root, &path, ContextKind::Schema, 0)?;
            }
            self.schemas.insert(name, schema);
        }
        while !self.mappings.is_empty() {
            for Mapping {
                target,
                file,
                path,
                raw,
            } in std::mem::take(&mut self.mappings)
            {
                if self.names.contains_key(&target) {
                    continue;
                }
                if self
                    .sources
                    .lookup(&target)
                    .map_err(|e| Failure::at_ref(e, &file, &path, &raw))?
                    .is_some()
                {
                    self.register(target, &Value::Null, 0)?;
                } else if self.sources.raw.is_some() {
                    self.errors.push(Diagnostic::new(Reason::MissingFile).at(
                        &file,
                        &path,
                        Some(&raw),
                    ));
                }
            }
        }
        Ok(())
    }
}
