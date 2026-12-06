use thiserror::Error;

/// A FEEL expression or mapping failed to lex or parse. The message matches the siblings' text.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
#[error("{message}")]
pub struct ParseError {
    pub message: String,
}

impl ParseError {
    pub fn new(message: impl Into<String>) -> ParseError {
        ParseError {
            message: message.into(),
        }
    }
}

/// Binding or arithmetic-gate errors, in the order found; never empty.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
#[error("{}", errors.join("; "))]
pub struct ValidationError {
    pub errors: Vec<String>,
}

/// A parsed expression that cannot be turned into Rust.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum EmitError {
    #[error("unknown field \"{0}\"")]
    UnknownName(String),
    #[error("unknown function \"{0}\"")]
    UnknownFunction(String),
    #[error("{func} takes {expected} argument{}, got {got}", if *expected == 1 { "" } else { "s" })]
    Arity {
        func: String,
        expected: usize,
        got: usize,
    },
    #[error("the mapping assigns \"{0}\", which the target does not have")]
    UnknownTarget(String),
    #[error("duration() takes a string literal")]
    DurationNotLiteral,
    #[error("unsupported duration \"{0}\" - use P<n>D or P<n>W")]
    UnsupportedDuration(String),
}
