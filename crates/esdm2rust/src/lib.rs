//! The generator: an ESDM model in, the files of a runnable Rust app out.

pub mod adapter;
pub mod config;
pub mod gates;
pub mod project;
pub mod rust;

#[path = "../runtime/values.rs"]
mod values;
