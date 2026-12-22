use std::{collections::HashMap, fmt};

use anyhow::Error;
use ayaml::{ColumnEncoding, ErrorCode, LineIndex, Location};
use serde_json::Value;

use crate::{Suggestion, source::Target};

#[derive(Debug)]
pub struct BundleReport {
    pub result: anyhow::Result<Value>,
    /// Non-fatal issues when a document is available, otherwise the first fatal error.
    pub errors: Vec<Diagnostic>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Reason {
    InvalidArchive,
    ReadFile,
    MissingRoot,
    MissingFile,
    MissingPointer,
    InvalidReference,
    InvalidRefType,
    CircularReference,
    InvalidEncoding,
    InvalidYaml,
    InvalidJson,
    DuplicateKey,
    InvalidAnchor,
    InvalidIndentation,
    MissingColon,
    InvalidVersion,
    InvalidComponents,
    InvalidTitle,
    InvalidInfoVersion,
    InvalidChannels,
    InvalidChannel,
    InvalidMessages,
    InvalidAmqpType,
    InvalidOperations,
    InvalidOperation,
    InvalidAction,
    InvalidChannelRef,
    InvalidMessageRef,
    InvalidOperationMessages,
    DuplicateOperationId,
    InvalidOperationId,
    DepthLimit,
    SizeLimit,
}

#[derive(Clone, Debug)]
pub struct Diagnostic {
    pub reason: Reason,
    pub file: Option<String>,
    pub reference: Option<String>,
    pub pointer: Option<String>,
    pub line: Option<usize>,
    pub column: Option<usize>,
    pub suggestion: Option<Suggestion>,
}

impl Diagnostic {
    pub fn new(reason: Reason) -> Self {
        Self {
            reason,
            file: None,
            reference: None,
            pointer: None,
            line: None,
            column: None,
            suggestion: None,
        }
    }

    pub(crate) fn at(mut self, file: &str, path: &str, reference: Option<&str>) -> Self {
        self.file = Some(file.to_owned());
        self.pointer = Some(path.to_owned());
        self.reference = reference.map(str::to_owned);
        self
    }

    fn locate(&mut self, location: Location) {
        self.line = Some(location.line());
        self.column = Some(location.column());
    }
}

// Carry structured causes alongside the text returned by the original bundle API.
#[derive(Debug)]
pub(crate) struct Failure {
    diagnostic: Diagnostic,
    legacy: String,
}

impl fmt::Display for Failure {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.legacy)
    }
}
impl std::error::Error for Failure {}

impl Failure {
    pub fn new(reason: Reason, legacy: impl Into<String>) -> Self {
        Self {
            diagnostic: Diagnostic::new(reason),
            legacy: legacy.into(),
        }
    }

    pub fn file(mut self, file: &str) -> Self {
        self.diagnostic.file = Some(file.to_owned());
        self
    }

    pub fn parse(file: &str, error: &Error) -> Self {
        let yaml = error.downcast_ref::<ayaml::Error>();
        let reason = match yaml.map(ayaml::Error::code) {
            None => Reason::InvalidEncoding,
            Some(ErrorCode::DuplicateKey) => Reason::DuplicateKey,
            Some(ErrorCode::InvalidAnchor) => Reason::InvalidAnchor,
            Some(ErrorCode::InvalidBlockIndentation | ErrorCode::InvalidTabIndentation) => {
                Reason::InvalidIndentation
            }
            Some(ErrorCode::MissingMappingColon) => Reason::MissingColon,
            _ if file.ends_with(".json") => Reason::InvalidJson,
            _ => Reason::InvalidYaml,
        };
        let mut failure =
            Self::new(reason, format!("ParserError: Error parsing {file}")).file(file);
        if let Some(location) = yaml.and_then(ayaml::Error::location) {
            failure.diagnostic.locate(location);
        }
        failure
    }

    pub fn at(mut self, file: &str, path: &str, reference: Option<&str>) -> Self {
        self.diagnostic = self.diagnostic.at(file, path, reference);
        self
    }

    pub fn at_ref(mut error: Error, file: &str, path: &str, raw: &str) -> Error {
        if let Some(failure) = error.downcast_mut::<Failure>() {
            let issue = &mut failure.diagnostic;
            if issue.file.is_none() {
                issue.file = Some(file.to_owned());
                issue.pointer = Some(path.to_owned());
                issue.reference = Some(raw.to_owned());
            }
        }
        error
    }

    pub fn diagnostic(error: &Error, root: &str) -> Option<Diagnostic> {
        let failure = error.downcast_ref::<Failure>()?;
        let mut issue = failure.diagnostic.clone();
        if issue.file.is_none() {
            issue.file = Some(root.to_owned());
            if issue.reason == Reason::MissingFile {
                issue.reason = Reason::MissingRoot;
            }
        }
        Some(issue)
    }
}

// Map an output pointer back through the closest expanded reference. A broken
// reference belongs to its parent, never to the missing target.
fn source_pointer(
    path: &str,
    file: &str,
    origins: &HashMap<String, Target>,
    is_ref: bool,
) -> String {
    let mut prefix = path;
    if is_ref {
        prefix = path.rsplit_once('/').map_or("", |(parent, _)| parent);
    }
    while !prefix.is_empty() {
        if let Some(target) = origins.get(prefix).filter(|target| target.file == file) {
            return format!("{}{}", target.pointer, &path[prefix.len()..]);
        }
        prefix = prefix.rsplit_once('/').unwrap().0;
    }
    path.to_owned()
}

pub(crate) fn locate(
    issues: &mut [Diagnostic],
    files: &HashMap<String, Vec<u8>>,
    origins: &HashMap<String, Target>,
) {
    let mut by_file: HashMap<&str, Vec<&mut Diagnostic>> = HashMap::new();
    for issue in issues {
        if let Some((file, _)) = issue.file.as_deref().zip(issue.pointer.as_ref())
            && let Some((key, _)) = files.get_key_value(file)
        {
            by_file.entry(key).or_default().push(issue);
        }
    }
    for (file, group) in by_file {
        let Ok(text) = std::str::from_utf8(&files[file]) else {
            continue;
        };
        let Ok(tape) = ayaml::parse_tape(text) else {
            continue;
        };
        let lines = LineIndex::new(text);
        for issue in group {
            let path = source_pointer(
                issue.pointer.as_deref().unwrap(),
                file,
                origins,
                issue.reference.is_some(),
            );
            let node = path.split('/').skip(1).try_fold(tape.root(), |node, item| {
                if node.is_sequence() {
                    node.get_index(item.parse().ok()?)
                } else {
                    node.get_str(&item.replace("~1", "/").replace("~0", "~"))
                }
            });
            let Some(mut node) = node else { continue };
            if let Some(raw) = &issue.reference {
                node = node.get_str("$ref").unwrap_or(node);
                if node.as_str() != Some(raw) {
                    continue;
                }
            }
            if let Ok(position) = lines.to_position(node.span().start(), ColumnEncoding::Scalar) {
                issue.locate(position.into());
            }
        }
    }
}

impl Reason {
    pub fn code(self) -> &'static str {
        match self {
            Self::InvalidArchive => "INVALID_ARCHIVE",
            Self::ReadFile => "ARCHIVE_READ_ERROR",
            Self::MissingRoot => "ROOT_NOT_FOUND",
            Self::MissingFile => "REF_NOT_FOUND",
            Self::MissingPointer => "POINTER_NOT_FOUND",
            Self::InvalidReference => "INVALID_REF",
            Self::InvalidRefType => "INVALID_REF_TYPE",
            Self::CircularReference => "CIRCULAR_REF",
            Self::InvalidEncoding => "INVALID_ENCODING",
            Self::InvalidYaml => "INVALID_YAML",
            Self::InvalidJson => "INVALID_JSON",
            Self::DuplicateKey => "DUPLICATE_KEY",
            Self::InvalidAnchor => "INVALID_YAML",
            Self::InvalidIndentation => "INVALID_YAML",
            Self::MissingColon => "INVALID_YAML",
            Self::InvalidVersion => "INVALID_ASYNCAPI_VERSION",
            Self::InvalidComponents => "INVALID_COMPONENTS",
            Self::InvalidTitle => "INVALID_INFO_TITLE",
            Self::InvalidInfoVersion => "INVALID_INFO_VERSION",
            Self::InvalidChannels => "INVALID_CHANNELS",
            Self::InvalidChannel => "INVALID_CHANNEL",
            Self::InvalidMessages => "INVALID_CHANNEL_MESSAGES",
            Self::InvalidAmqpType => "INVALID_AMQP_TYPE",
            Self::InvalidOperations => "INVALID_OPERATIONS",
            Self::InvalidOperation => "INVALID_OPERATION",
            Self::InvalidAction => "INVALID_ACTION",
            Self::InvalidChannelRef => "INVALID_CHANNEL_REF",
            Self::InvalidMessageRef => "INVALID_MESSAGE_REF",
            Self::InvalidOperationMessages => "INVALID_OPERATION_MESSAGES",
            Self::DuplicateOperationId => "DUPLICATE_OPERATION_ID",
            Self::InvalidOperationId => "INVALID_OPERATION_ID",
            Self::DepthLimit => "DEPTH_LIMIT",
            Self::SizeLimit => "SIZE_LIMIT",
        }
    }
    pub fn message(self) -> &'static str {
        match self {
            Self::InvalidArchive => "Invalid or unsupported ZIP archive",
            Self::ReadFile => "Cannot read the file from the archive",
            Self::MissingRoot => "The root document is missing from the archive",
            Self::MissingFile => "The referenced file was not found",
            Self::MissingPointer => "The referenced element does not exist",
            Self::InvalidReference => "Use a relative reference inside the archive",
            Self::InvalidRefType => "$ref must be a string",
            Self::CircularReference => "Circular reference outside a schema",
            Self::InvalidEncoding => "Save the file as UTF-8",
            Self::InvalidYaml => "Check the YAML syntax",
            Self::InvalidJson => "Check the JSON syntax",
            Self::DuplicateKey => "A mapping contains a duplicate key",
            Self::InvalidAnchor => "Invalid YAML anchor or alias name",
            Self::InvalidIndentation => "Check the YAML indentation",
            Self::MissingColon => "A colon is missing after a YAML key",
            Self::InvalidVersion => "Set asyncapi to a version string for AsyncAPI 2 or 3",
            Self::InvalidComponents => "components must be an object",
            Self::InvalidTitle => "Set info.title to the API title as a string",
            Self::InvalidInfoVersion => "Set info.version to the API version as a string",
            Self::InvalidChannels => "channels must be an object",
            Self::InvalidChannel => "A channel must be an object",
            Self::InvalidMessages => "Channel messages must be an object keyed by message name",
            Self::InvalidAmqpType => "Set bindings.amqp.is to queue or routingKey",
            Self::InvalidOperations => "operations must be an object",
            Self::InvalidOperation => "An operation must be an object",
            Self::InvalidAction => "Set the operation action to send or receive",
            Self::InvalidChannelRef => "Reference a channel in the bundled document",
            Self::InvalidMessageRef => "Reference a named message of the operation channel",
            Self::InvalidOperationMessages => "Operation messages must be an array of references",
            Self::DuplicateOperationId => "This operationId is already in use",
            Self::InvalidOperationId => "operationId must be a string",
            Self::DepthLimit => "Reference nesting is too deep",
            Self::SizeLimit => "The expanded document is too large",
        }
    }
}
