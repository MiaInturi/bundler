use asyncapi_bundler::{BundleReport, Reason, bundle, bundle_with_diagnostics};
use serde_json::json;

fn report(root: &str, files: &[(&str, &str)]) -> BundleReport {
    let read = |name: &str| {
        Ok(if name == "api.yaml" {
            Some(root.as_bytes().to_vec())
        } else {
            files
                .iter()
                .find(|(path, _)| name == *path)
                .map(|(_, data)| data.as_bytes().to_vec())
        })
    };
    let old = bundle("api.yaml", read);
    let report = bundle_with_diagnostics("api.yaml", read);
    match (&old, &report.result) {
        (Ok(a), Ok(b)) => assert_eq!(a, b),
        (Err(a), Err(b)) => assert_eq!(format!("{a:#}"), format!("{b:#}")),
        _ => panic!("diagnostics changed the result"),
    }
    report
}

#[test]
fn missing_nested_file_points_to_the_referring_file() {
    let r = report(
        "asyncapi: 3.0.0\nchannels:\n  a/b~c: {$ref: channels/a.yaml#/entry}",
        &[(
            "channels/a.yaml",
            "entry:\n  messages:\n    ack:\n      $ref: ../missing.yaml",
        )],
    );
    assert!(r.result.is_err());
    let [issue] = &r.errors[..] else {
        panic!("{r:?}")
    };
    assert_eq!(issue.reason, Reason::MissingFile);
    assert_eq!(issue.file.as_deref(), Some("channels/a.yaml"));
    assert_eq!(
        issue.pointer.as_deref(),
        Some("/channels/a~1b~0c/messages/ack")
    );
    assert_eq!(issue.reference.as_deref(), Some("../missing.yaml"));
    assert_eq!((issue.line, issue.column), (Some(4), Some(13)));
}

#[test]
fn failed_source_parse_keeps_its_own_location() {
    let r = report(
        "asyncapi: 2.6.0\nchannels: {$ref: broken.yaml}",
        &[("broken.yaml", "a: 1\na: 2")],
    );
    assert!(r.result.is_err());
    let issue = &r.errors[0];
    assert_eq!(issue.reason, Reason::DuplicateKey);
    assert_eq!(issue.file.as_deref(), Some("broken.yaml"));
    assert_eq!((issue.line, issue.column), (Some(2), Some(1)));
    assert!(issue.reference.is_none());
}

#[test]
fn distinguishes_root_pointer_cycle_and_archive_escape() {
    let missing = bundle_with_diagnostics("none", |_| Ok(None));
    assert_eq!(missing.errors[0].reason, Reason::MissingRoot);
    for (raw, expected) in [
        ("#/no", Reason::MissingPointer),
        ("#/channels", Reason::CircularReference),
        ("../other.yaml", Reason::InvalidReference),
    ] {
        let r = report(&format!("asyncapi: 3.0.0\nchannels:\n  $ref: '{raw}'"), &[]);
        assert!(r.result.is_err());
        assert_eq!(r.errors[0].reason, expected);
        assert_eq!(r.errors[0].reference.as_deref(), Some(raw));
    }
}

#[test]
fn channels_and_operations_report_independent_problems_in_order() {
    let r = report(
        r#"asyncapi: 3.0.0
info: {title: API, version: "1"}
channels:
  queue: {$ref: queue.yaml}
operations:
  send:
    action: post
    channel: {$ref: '#/channels/queue'}
    messages: [{$ref: 'missing.yaml'}]
"#,
        &[(
            "queue.yaml",
            "bindings:\n  amqp: {is: invalid}\nmessages: []",
        )],
    );
    assert!(r.result.is_ok());
    assert_eq!(
        r.errors.iter().map(|d| d.reason).collect::<Vec<_>>(),
        [
            Reason::InvalidAmqpType,
            Reason::InvalidMessages,
            Reason::InvalidAction,
            Reason::InvalidMessageRef
        ]
    );
    assert_eq!(r.errors[0].file.as_deref(), Some("queue.yaml"));
    assert_eq!(r.errors[0].line, Some(2));
    assert_eq!(r.errors[3].file.as_deref(), Some("api.yaml"));
    assert_eq!(r.errors[3].line, Some(9));
}

#[test]
fn operation_message_links_to_its_channel_and_schema_cycles_remain_local() {
    let r = report(
        r#"asyncapi: 3.0.0
info: {title: API, version: "1"}
channels:
  orders:
    messages:
      event: {$ref: event.yaml}
operations:
  receive:
    action: receive
    channel: {$ref: '#/channels/orders'}
    messages: [{$ref: event.yaml}]
"#,
        &[
            ("event.yaml", "payload: {$ref: Order.yaml}"),
            (
                "Order.yaml",
                "type: object\nproperties:\n  parent: {$ref: Order.yaml}",
            ),
        ],
    );
    assert!(r.errors.is_empty(), "{r:?}");
    let doc = r.result.unwrap();
    assert_eq!(
        doc["operations"]["receive"]["messages"][0],
        json!({"$ref":"#/channels/orders/messages/event"})
    );
    assert_eq!(
        doc["components"]["schemas"]["Order"]["properties"]["parent"]["$ref"],
        "#/components/schemas/Order"
    );
}

#[test]
fn v2_checks_operation_ids_and_ignores_examples() {
    let r = report(
        r#"asyncapi: 2.6.0
info: {title: Test, version: "1"}
channels:
  events:
    publish: {operationId: send, message: {examples: [{$ref: literal.yaml}]}}
    subscribe: {operationId: send}
"#,
        &[],
    );
    assert!(r.result.is_ok());
    assert_eq!(r.errors.len(), 1);
    assert_eq!(r.errors[0].reason, Reason::DuplicateOperationId);
    assert_eq!(r.errors[0].line, Some(6));
}

#[test]
fn missing_optional_discriminator_target_is_nonfatal() {
    let r = report(
        r#"asyncapi: 2.6.0
info: {title: API, version: "1"}
channels: {}
components:
  schemas:
    Pet:
      discriminator:
        propertyName: kind
        mapping: {cat: Cat.yaml}
"#,
        &[],
    );
    assert!(r.result.is_ok());
    assert_eq!(r.errors.len(), 1);
    assert_eq!(r.errors[0].reason, Reason::MissingFile);
    assert_eq!(r.errors[0].line, Some(9));
    assert_eq!(r.errors[0].reference.as_deref(), Some("Cat.yaml"));
}

#[test]
fn distinguishes_invalid_refs_from_literal_data() {
    let r = report(
        r#"asyncapi: 2.6.0
info: {title: API, version: "1"}
channels:
  queue:
    publish:
      message:
        payload: {$ref: 7}
        examples: [{$ref: 7}]
"#,
        &[],
    );
    assert!(r.result.is_ok());
    assert_eq!(r.errors.len(), 1);
    assert_eq!(r.errors[0].reason, Reason::InvalidRefType);
    assert_eq!(r.errors[0].line, Some(7));
}

#[test]
fn a_missing_hoisted_schema_uses_the_nested_source_path() {
    let r = report(
        r#"asyncapi: 2.6.0
channels: {}
components:
  schemas:
    User: {$ref: 'models.yaml#/User'}
"#,
        &[(
            "models.yaml",
            "User:\n  properties:\n    name: {$ref: missing.yaml}",
        )],
    );
    assert!(r.result.is_err());
    let issue = &r.errors[0];
    assert_eq!(
        issue.pointer.as_deref(),
        Some("/components/schemas/User/properties/name")
    );
    assert_eq!(issue.file.as_deref(), Some("models.yaml"));
    assert_eq!(issue.line, Some(3));
}
