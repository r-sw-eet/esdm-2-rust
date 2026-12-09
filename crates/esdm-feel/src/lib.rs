//! The FEEL subset of ESDM: proposal 0002 (guards and rules) and 0005 (reaction payload mapping).
//!
//! [`parse`] and [`parse_mapping`] read source, [`validate`] and [`validate_mapping`] bind it
//! against a model's fields, and [`Emitter`] compiles it to Rust over [`RUNTIME_SOURCE`].

mod ast;
mod check;
mod emit;
mod error;
mod hints;
mod lexer;
mod mapping;
mod parser;
#[path = "../runtime/feel_runtime.rs"]
mod runtime;
mod scope;
mod validate;

pub use ast::{Node, Op};
pub use check::{Known, Names, Time, Type, Wanted, check, check_mapping, mismatch, read, reads_clock, schema_type};
pub use emit::{Emitter, duration_days};
pub use error::{EmitError, ParseError, ValidationError};
pub use hints::{FieldHint, hints};
pub use lexer::{Kind, Token, tokenize};
pub use mapping::{Mapping, parse_mapping, validate_mapping};
pub use parser::parse;
pub use scope::{Binding, FeelType, Scope};
pub use validate::{Roots, arithmetic_errors, arity, roots, validate, validation_errors};

/// The runtime emitted code calls. The generator copies it verbatim to `src/feel_runtime.rs`;
/// it needs only `serde_json` and `std`.
pub const RUNTIME_SOURCE: &str = include_str!("../runtime/feel_runtime.rs");
