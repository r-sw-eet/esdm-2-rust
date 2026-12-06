use std::collections::{BTreeMap, HashMap};

/// A model field's type, as far as FEEL emission cares.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum FeelType {
    String,
    Integer,
    Number,
    Boolean,
    /// An ISO `YYYY-MM-DD` string.
    Date,
    /// An ISO-8601 timestamp string.
    DateTime,
    List(Box<FeelType>),
    Object,
    Any,
}

impl FeelType {
    pub(crate) fn is_copy(&self) -> bool {
        matches!(
            self,
            FeelType::Integer | FeelType::Number | FeelType::Boolean
        )
    }
}

/// What a FEEL name means in the emitted code.
///
/// `rust` must be a postfix-level expression (a path, field access or call), since the emitter
/// borrows it as `&rust`. Its Rust type must implement the runtime's `IntoFeel`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Binding {
    pub rust: String,
    pub ty: FeelType,
    pub optional: bool,
}

impl Binding {
    pub fn new(rust: impl Into<String>, ty: FeelType, optional: bool) -> Binding {
        Binding {
            rust: rust.into(),
            ty,
            optional,
        }
    }
}

/// Resolves a FEEL identifier; `None` means the name is unknown here.
pub trait Scope {
    fn resolve(&self, name: &str) -> Option<Binding>;
}

impl<F: Fn(&str) -> Option<Binding>> Scope for F {
    fn resolve(&self, name: &str) -> Option<Binding> {
        self(name)
    }
}

impl Scope for BTreeMap<String, Binding> {
    fn resolve(&self, name: &str) -> Option<Binding> {
        self.get(name).cloned()
    }
}

impl<S: std::hash::BuildHasher> Scope for HashMap<String, Binding, S> {
    fn resolve(&self, name: &str) -> Option<Binding> {
        self.get(name).cloned()
    }
}
