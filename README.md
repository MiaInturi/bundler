# @asyncapi/bundler (fork notes)

This package is maintained in a fork of [asyncapi/bundler](https://github.com/asyncapi/bundler).

For full installation instructions, API surface, and general usage examples, see the upstream [README](https://github.com/asyncapi/bundler#readme).

This document only covers behavior added in this fork.

## Fork-specific additions

This fork extends `bundle()` with schema hoisting and reference normalization implemented in [`src/hoistBundledSchemas.ts`](src/hoistBundledSchemas.ts).

After bundling, output is normalized for production `AsyncAPI` workflows:

- External and reusable schemas are hoisted into `#/components/schemas/...`.
- External schema `$ref` values are rewritten to local component schema refs.
- Deep and composed schema structures are normalized consistently (`allOf`, `oneOf`, `anyOf`, nested properties, array items, and related schema keywords).
- External operation channel refs are rewritten to local refs (`#/channels/...` or `#/components/channels/...` when resolvable).
- `discriminator.mapping` file values are resolved to local component schemas during normalization.
- Equivalent schemas are aliased to canonical component names to reduce duplicates.
- Top-level and nested `x-origin` metadata is used internally for stable naming and rewrites.

## Parser behavior in this fork

- Circular dereference is enabled for AsyncAPI v2 and v3 parser flows (`src/parser.ts`).

## Scope of impact

- These changes affect bundled output produced by `bundle()` and its post-processing normalization steps.
- Upstream documentation remains the source of truth for baseline package usage and API details.
- `x-origin` metadata is stripped from the final output unless `xOrigin: true` is explicitly set.

## Rust library

The [Rust crate](rust/) bundles one AsyncAPI 2 or 3 entry point. Call
`asyncapi_bundler::bundle(root, read)` with a relative path and a reader
returning `Result<Option<Vec<u8>>>`. The reader supplies the bytes for each
requested path and returns `None` for missing files. The crate resolves paths
relative to the referring file and performs no filesystem or network I/O.

For AsyncAPI 3, an external operation message reference is linked to a local
message when the operation's channel contains exactly one matching entry.
The Rust API does not expose the JavaScript multi-root merge or `xOrigin` options.

Use `asyncapi_bundler::bundle_with_diagnostics(root, read)` to also receive a
`BundleReport`. Its `result` has the same schema or failure as `bundle`.
A successful result can include non-blocking issues in `errors`. A failed
build reports the first fatal problem. Match on `issue.reason` for translation,
use `issue.reason.code()` for the stable code and `issue.reason.message()` for
English text.

The optional `file` is the input file containing the problem. A missing target
points back to the file containing the reference. `line` and `column` start
at one. `reference` preserves the original reference and `pointer` identifies
the logical path in the bundled document. Diagnostics are kept out of the
document itself.

When the original file and line are known, `issue.snippet` contains the
one-based `start_line` and up to five source `lines` (two before and two
after the issue). This also works for parser errors without a pointer.
The excerpt preserves whitespace except for line endings. Excerpts exceeding
8 KiB each or a combined 256 KiB of source per report are omitted.

For a missing target, `issue.suggestion` can contain a replacement reference
and a `Hint` describing a Latin/Cyrillic lookalike, a case mismatch, or a
single typo. The matcher only suggests a unique sibling in the same object.
For missing files, callers with an archive listing can use `suggest_file`
to check names in the same directory while preserving the original fragment.
Suggestions never change the input, the bundled output or the error status.

Checks cover version and info fields, channel structure, AMQP binding type,
v2 operation IDs and v3 operation actions, channel and message links. This is
a focused check for common bundling and rendering problems, not complete
AsyncAPI validation. Run `cargo test --locked` from `rust/`.
