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

fn schema_typo(raw: &str, keys: &[&str]) -> BundleReport {
    let schemas = keys
        .iter()
        .map(|name| (name.to_string(), json!({"type":"string"})))
        .collect::<serde_json::Map<_, _>>();
    let doc = json!({
        "asyncapi":"3.0.0", "info":{"title":"API","version":"1"},
        "channels":{"events":{"messages":{"created":{"payload":{"$ref":raw}}}}},
        "components":{"schemas":schemas}
    });
    report(&doc.to_string(), &[])
}

#[test]
fn distinguishes_lookalikes_and_does_not_change_the_reference() {
    use asyncapi_bundler::Hint;
    let raw = "#/components/schemas/СreditLimitInfoDto";
    let r = schema_typo(raw, &["CreditLimitInfoDto"]);
    assert!(r.result.is_err());
    let issue = &r.errors[0];
    assert_eq!(issue.reason, Reason::MissingPointer);
    assert_eq!(issue.reference.as_deref(), Some(raw));
    assert_eq!(issue.file.as_deref(), Some("api.yaml"));
    let suggestion = issue.suggestion.as_ref().unwrap();
    assert_eq!(
        suggestion.reference,
        "#/components/schemas/CreditLimitInfoDto"
    );
    assert_eq!(
        suggestion.kind,
        Hint::Lookalike {
            found: 'С',
            expected: 'C',
            position: 1
        }
    );
}

#[test]
fn detects_a_single_edit_or_case_change() {
    use asyncapi_bundler::Hint;
    for (name, kind) in [
        ("CreditLimtInfoDto", Hint::Typo),
        ("CreditLimiqInfoDto", Hint::Typo),
        ("CreditLimitInfoDtoo", Hint::Typo),
        ("CreditLmiitInfoDto", Hint::Typo),
        ("CreditLimitInfoDTO", Hint::Case),
    ] {
        let r = schema_typo(
            &format!("#/components/schemas/{name}"),
            &["CreditLimitInfoDto"],
        );
        let s = r.errors[0].suggestion.as_ref().unwrap();
        assert_eq!(s.reference, "#/components/schemas/CreditLimitInfoDto");
        assert_eq!(s.kind, kind);
    }
}

#[test]
fn skips_ambiguous_distant_short_and_numbered_names() {
    for (name, keys) in [
        ("Order", vec!["Orders", "order"]),
        ("Order", vec!["order", "Orders"]),
        ("Order", vec!["Other"]),
        ("Cat", vec!["Car"]),
        ("OrderV2", vec!["OrderV1"]),
        ("Order", vec!["Order2"]),
    ] {
        let r = schema_typo(&format!("#/components/schemas/{name}"), &keys);
        assert!(r.result.is_err());
        assert!(r.errors[0].suggestion.is_none(), "{name}");
    }
    let r = schema_typo("#/components/schemas/Order", &["Order", "order"]);
    assert!(r.result.is_ok() && r.errors.is_empty());
}

#[test]
fn suggests_in_the_referenced_file_and_escapes_pointer_tokens() {
    let root = "asyncapi: 2.6.0\nchannels: {$ref: channels/events.yaml}";
    let files = [
        (
            "channels/events.yaml",
            "publish:\n  message:\n    payload: {$ref: '../types.yaml#/schemas/A~1B~0%23Usre'}",
        ),
        ("types.yaml", "schemas: {'A/B~#User': {type: string}}"),
    ];
    let r = report(root, &files);
    let issue = &r.errors[0];
    assert_eq!(issue.file.as_deref(), Some("channels/events.yaml"));
    assert_eq!(
        issue.suggestion.as_ref().unwrap().reference,
        "../types.yaml#/schemas/A~1B~0%23User"
    );
}

#[test]
fn v3_link_hints_stay_in_the_operation_channel() {
    let doc = r#"asyncapi: 3.0.0
info: {title: API, version: "1"}
channels:
  orders:
    messages: {Created: {}}
  other:
    messages: {Creased: {}}
operations:
  receive:
    action: receive
    channel: {$ref: '#/channels/orders'}
    messages:
      - {$ref: '#/channels/orders/messages/Creatd'}
      - {$ref: '#/channels/other/messages/Creasd'}
  send:
    action: send
    channel: {$ref: '#/channels/ordres'}
"#;
    let r = report(doc, &[]);
    let bundled = r.result.unwrap();
    assert_eq!(
        bundled["operations"]["send"]["channel"]["$ref"],
        "#/channels/ordres"
    );
    assert_eq!(r.errors.len(), 3);
    assert_eq!(
        r.errors[0].suggestion.as_ref().unwrap().reference,
        "#/channels/orders/messages/Created"
    );
    assert!(r.errors[1].suggestion.is_none());
    assert_eq!(
        r.errors[2].suggestion.as_ref().unwrap().reference,
        "#/channels/orders"
    );
}

#[test]
fn file_hints_preserve_relative_paths_and_fragments() {
    use asyncapi_bundler::suggest_file;
    assert!(suggest_file("api.yaml", "Cats.yaml", ["Cat.yaml"].into_iter()).is_none());
    let paths = [
        "data/Order.yaml",
        "data/Other.json",
        "elsewhere/Orders.yaml",
    ];
    let result = suggest_file(
        "docs/api.yaml",
        "../data/Odrer.yaml#/Event",
        paths.into_iter(),
    )
    .unwrap();
    assert_eq!(result.reference, "../data/Order.yaml#/Event");
    for raw in [
        "../../data/Odrer.yaml",
        "https://host/data/Odrer.yaml",
        "../else/Odrer.yaml",
        "../data/Odrer.json",
    ] {
        assert!(suggest_file("docs/api.yaml", raw, paths.into_iter()).is_none());
    }
    assert!(
        suggest_file(
            "api.yaml",
            "Event.yaml",
            ["Events.yaml", "Evant.yaml"].into_iter()
        )
        .is_none()
    );
}

#[test]
fn snippets_keep_the_original_indentation_and_blank_lines_in_nested_files() {
    let r = report(
        "asyncapi: 3.0.0\nchannels: {$ref: channels.yaml}",
        &[
            ("channels.yaml", "events: {$ref: parts/event.yaml#/channel}"),
            (
                "parts/event.yaml",
                "channel:\r\n  messages:\r\n\r\n    event: {$ref: missing.yaml}\r\n  # Пример\r\n  address: events\r\n  title: Events\r\n",
            ),
        ],
    );
    let issue = &r.errors[0];
    assert_eq!(issue.file.as_deref(), Some("parts/event.yaml"));
    assert_eq!(issue.line, Some(4));
    let snippet = issue.snippet.as_ref().unwrap();
    assert_eq!(snippet.start_line, 2);
    assert_eq!(
        snippet.lines,
        [
            "  messages:",
            "",
            "    event: {$ref: missing.yaml}",
            "  # Пример",
            "  address: events"
        ]
    );
}

#[test]
fn invalid_yaml_and_json_use_the_parser_line_without_a_pointer() {
    for (file, source, reason) in [
        (
            "bad.yaml",
            "a: 1\nb: ]\nc: 3\nd: 4\ne: 5",
            Reason::InvalidYaml,
        ),
        ("bad.json", "{\n  \"a\": ]\n}", Reason::InvalidJson),
    ] {
        let r = report(
            &format!("asyncapi: 3.0.0\nchannels: {{$ref: {file}}}"),
            &[(file, source)],
        );
        let issue = &r.errors[0];
        assert_eq!(issue.reason, reason, "{issue:?}");
        assert_eq!(issue.file.as_deref(), Some(file));
        assert!(issue.pointer.is_none());
        assert_eq!(issue.line, Some(2));
        let snippet = issue.snippet.as_ref().unwrap();
        assert_eq!(snippet.start_line, 1);
        assert_eq!(snippet.lines, source.lines().take(4).collect::<Vec<_>>());
    }
}

#[test]
fn oversized_and_repeated_snippets_are_bounded_without_losing_warnings() {
    let long = format!(
        "asyncapi: 3.0.0\ninfo: {{title: API, version: '1'}}\nchannels: [] # {}",
        "я".repeat(9000)
    );
    let r = report(&long, &[]);
    assert_eq!(r.errors[0].line, Some(3));
    assert!(r.errors[0].snippet.is_none());

    let channels = (0..100)
        .map(|i| (format!("event{i}"), json!(false)))
        .collect::<serde_json::Map<_, _>>();
    let doc = json!({"asyncapi":"3.0.0", "info":{"title":"a".repeat(4000), "version":"1"}, "channels": channels});
    let r = report(&doc.to_string(), &[]);
    assert_eq!(r.errors.len(), 100);
    assert!(r.errors.iter().all(|d| d.line == Some(1)));
    assert!(r.errors[0].snippet.is_some());
    assert!(r.errors[99].snippet.is_none());
}
