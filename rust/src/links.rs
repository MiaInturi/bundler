use super::{Bundler, Target, escape, reference};
use anyhow::Result;
use serde_json::Value;
use std::collections::HashSet;

// AsyncAPI 3 requires references here, even when the target is bundled.
pub(super) fn is_link(path: &str, key: &str) -> bool {
    let path = path.strip_prefix("/components").unwrap_or(path);
    let segments: Vec<_> = path.split('/').collect();
    match segments.as_slice() {
        ["", "channels", _] => key == "servers",
        ["", "operations", _] | ["", "operations", _, "reply"] => {
            matches!(key, "channel" | "messages")
        }
        _ => false,
    }
}

impl<F> Bundler<F> {
    pub(super) fn record_links(&mut self, value: &Value, file: &str, path: &str) -> Result<()> {
        if let Some(items) = value.as_array() {
            for (i, item) in items.iter().enumerate() {
                self.record_links(item, file, &format!("{path}/{i}"))?;
            }
        } else if let Some(raw) = reference(value).filter(|r| !r.starts_with('#')) {
            self.origins.insert(
                path.to_owned(),
                Target::resolve(file, raw)
                    .map_err(|e| crate::Failure::at_ref(e, file, path, raw))?,
            );
        }
        Ok(())
    }

    fn local_ref(&self, path: &str, prefixes: &[&str]) -> Option<String> {
        let target = self.origins.get(path)?;
        for prefix in prefixes {
            let mut candidates = self.origins.iter().filter(|(candidate, origin)| {
                *origin == target
                    && candidate
                        .strip_prefix(prefix)
                        .is_some_and(|key| !key.contains('/'))
            });
            if let Some((candidate, _)) = candidates.next()
                && candidates.next().is_none()
            {
                return Some(format!("#{candidate}"));
            }
        }
        None
    }

    pub(super) fn link_operations(&self, doc: &mut Value) {
        // An operation message must point at a named entry of its own channel.
        let mut channels = HashSet::new();
        for base in ["/channels", "/components/channels"] {
            if let Some(items) = doc.pointer(base).and_then(Value::as_object) {
                for (key, channel) in items {
                    if channel["messages"].is_object() {
                        channels.insert(format!("{base}/{}", escape(key)));
                    }
                }
            }
        }
        for base in ["/operations", "/components/operations"] {
            let Some(operations) = doc.pointer_mut(base).and_then(Value::as_object_mut) else {
                continue;
            };
            for (name, op) in operations {
                for part in ["", "/reply"] {
                    let path = format!("{base}/{}{part}", escape(name));
                    let Some(operation) = op.pointer_mut(part) else {
                        continue;
                    };
                    if let Some(channel) = self.local_ref(
                        &format!("{path}/channel"),
                        &["/channels/", "/components/channels/"],
                    ) {
                        operation["channel"]["$ref"] = Value::String(channel);
                    }
                    let Some(channel) =
                        reference(&operation["channel"]).and_then(|r| r.strip_prefix('#'))
                    else {
                        continue;
                    };
                    if !channels.contains(channel) {
                        continue;
                    }
                    let prefix = format!("{channel}/messages/");
                    if let Some(messages) =
                        operation.get_mut("messages").and_then(Value::as_array_mut)
                    {
                        for (i, message) in messages.iter_mut().enumerate() {
                            if let Some(local) =
                                self.local_ref(&format!("{path}/messages/{i}"), &[&prefix])
                            {
                                message["$ref"] = Value::String(local);
                            }
                        }
                    }
                }
            }
        }
    }
}
