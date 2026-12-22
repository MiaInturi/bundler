//! Checks that can run on a bundled document without changing its contents.
use crate::{Diagnostic, Reason, escape, reference, source::Target, suggestion::Search};
use serde_json::Value;
use std::collections::{HashMap, HashSet};

struct Checks<'a> {
    root: &'a str,
    origins: &'a HashMap<String, Target>,
    errors: &'a mut Vec<Diagnostic>,
    ids: HashSet<String>,
    search: Search,
}

pub(super) fn validate(
    doc: &Value,
    root: &str,
    origins: &HashMap<String, Target>,
    errors: &mut Vec<Diagnostic>,
) {
    let mut checks = Checks {
        root,
        origins,
        errors,
        ids: HashSet::new(),
        search: Search::default(),
    };
    let version = doc["asyncapi"].as_str().unwrap_or_default();
    let v3 = version.starts_with("3.");
    if !v3 && !version.starts_with("2.") {
        checks.issue(Reason::InvalidVersion, "/asyncapi", None);
    }
    for (field, reason) in [
        ("title", Reason::InvalidTitle),
        ("version", Reason::InvalidInfoVersion),
    ] {
        if !doc["info"][field].is_string() {
            checks.issue(reason, &format!("/info/{field}"), None);
        }
    }
    if let Some(channels) = doc["channels"].as_object() {
        for (key, channel) in channels {
            let path = format!("/channels/{}", escape(key));
            if !channel.is_object() {
                checks.issue(Reason::InvalidChannel, &path, None);
                continue;
            }
            if let Some(kind) = channel["bindings"]["amqp"].get("is")
                && !matches!(kind.as_str(), Some("queue" | "routingKey"))
            {
                checks.issue(
                    Reason::InvalidAmqpType,
                    &format!("{path}/bindings/amqp/is"),
                    None,
                );
            }
            if v3 {
                if channel.get("messages").is_some_and(|v| !v.is_object()) {
                    checks.issue(Reason::InvalidMessages, &format!("{path}/messages"), None);
                }
            } else {
                for action in ["publish", "subscribe"] {
                    if let Some(op) = channel.get(action) {
                        checks.operation_id(op, &format!("{path}/{action}"));
                    }
                }
            }
        }
    } else if !v3 || doc.get("channels").is_some() {
        checks.issue(Reason::InvalidChannels, "/channels", None);
    }
    if v3 && let Some(operations) = doc.get("operations") {
        let Some(operations) = operations.as_object() else {
            checks.issue(Reason::InvalidOperations, "/operations", None);
            return;
        };
        for (name, op) in operations {
            let path = format!("/operations/{}", escape(name));
            if !op.is_object() {
                checks.issue(Reason::InvalidOperation, &path, None);
                continue;
            }
            if !matches!(op["action"].as_str(), Some("send" | "receive")) {
                checks.issue(Reason::InvalidAction, &format!("{path}/action"), None);
            }
            checks.links(doc, op, &path);
            if let Some(reply) = op.get("reply") {
                checks.links(doc, reply, &format!("{path}/reply"));
            }
        }
    }
}

impl Checks<'_> {
    fn issue(&mut self, reason: Reason, path: &str, raw: Option<&str>) -> &mut Diagnostic {
        let mut prefix = path;
        let mut file = self.root;
        while let Some((parent, _)) = prefix.rsplit_once('/') {
            if let Some(target) = self.origins.get(prefix)
                && !(prefix == path && raw.is_some())
            {
                file = &target.file;
                break;
            }
            prefix = parent;
        }
        self.errors
            .push(Diagnostic::new(reason).at(file, path, raw));
        self.errors.last_mut().unwrap()
    }

    fn operation_id(&mut self, op: &Value, path: &str) {
        if !op.is_object() {
            self.issue(Reason::InvalidOperation, path, None);
        } else if let Some(id) = op.get("operationId") {
            let reason = match id.as_str() {
                None => Reason::InvalidOperationId,
                Some(id) if !self.ids.insert(id.to_owned()) => Reason::DuplicateOperationId,
                _ => return,
            };
            self.issue(reason, &format!("{path}/operationId"), None);
        }
    }

    fn link_issue(
        &mut self,
        doc: &Value,
        reason: Reason,
        path: &str,
        raw: Option<&str>,
        parent: &str,
    ) {
        let suggestion = raw
            .filter(|r| {
                r.rsplit_once('/')
                    .is_some_and(|(prefix, _)| prefix == parent)
            })
            .and_then(|r| self.search.pointer(doc, r))
            .filter(|s| {
                s.reference
                    .strip_prefix('#')
                    .and_then(|p| doc.pointer(p))
                    .is_some_and(Value::is_object)
            });
        self.issue(reason, path, raw).suggestion = suggestion;
    }

    fn links(&mut self, doc: &Value, op: &Value, path: &str) {
        let raw = reference(&op["channel"]);
        let channel = raw.and_then(|r| r.strip_prefix('#')).filter(|p| {
            (p.starts_with("/channels/") || p.starts_with("/components/channels/"))
                && doc.pointer(p).is_some_and(Value::is_object)
        });
        if channel.is_none() {
            let parent = if raw.is_some_and(|r| r.starts_with("#/components/")) {
                "#/components/channels"
            } else {
                "#/channels"
            };
            self.link_issue(
                doc,
                Reason::InvalidChannelRef,
                &format!("{path}/channel"),
                raw,
                parent,
            );
        }
        let Some(messages) = op.get("messages") else {
            return;
        };
        let Some(messages) = messages.as_array() else {
            self.issue(
                Reason::InvalidOperationMessages,
                &format!("{path}/messages"),
                None,
            );
            return;
        };
        let Some(channel) = channel else { return };
        let prefix = format!("{channel}/messages/");
        for (index, message) in messages.iter().enumerate() {
            let raw = reference(message);
            let valid = raw.and_then(|r| r.strip_prefix('#')).is_some_and(|p| {
                p.strip_prefix(&prefix)
                    .is_some_and(|key| !key.contains('/'))
                    && doc.pointer(p).is_some_and(Value::is_object)
            });
            if !valid {
                self.link_issue(
                    doc,
                    Reason::InvalidMessageRef,
                    &format!("{path}/messages/{index}"),
                    raw,
                    &format!("#{channel}/messages"),
                );
            }
        }
    }
}
