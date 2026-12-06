use crate::error::ParseError;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Kind {
    Num,
    Str,
    Name,
    Punc,
    Op,
    Eof,
}

impl Kind {
    pub fn as_str(self) -> &'static str {
        match self {
            Kind::Num => "num",
            Kind::Str => "str",
            Kind::Name => "name",
            Kind::Punc => "punc",
            Kind::Op => "op",
            Kind::Eof => "eof",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Token {
    pub kind: Kind,
    pub value: String,
}

/// Tokenizes the supported FEEL subset, trying the token classes in the siblings' order.
pub fn tokenize(source: &str) -> Result<Vec<Token>, ParseError> {
    let chars: Vec<char> = source.chars().collect();
    let mut tokens = Vec::new();
    let mut i = 0;

    while i < chars.len() {
        let c = chars[i];
        let start = i;

        if c.is_whitespace() {
            while i < chars.len() && chars[i].is_whitespace() {
                i += 1;
            }
            continue;
        }

        let kind = if c.is_ascii_digit() {
            while i < chars.len() && chars[i].is_ascii_digit() {
                i += 1;
            }
            if i + 1 < chars.len() && chars[i] == '.' && chars[i + 1].is_ascii_digit() {
                i += 1;
                while i < chars.len() && chars[i].is_ascii_digit() {
                    i += 1;
                }
            }
            Kind::Num
        } else if c == '"' && chars[i + 1..].contains(&'"') {
            i += 1;
            while chars[i] != '"' {
                i += 1;
            }
            i += 1;
            Kind::Str
        } else if c == '.' && chars.get(i + 1) == Some(&'.') {
            i += 2;
            Kind::Punc
        } else if matches!(c, '<' | '>' | '!') && chars.get(i + 1) == Some(&'=') {
            i += 2;
            Kind::Op
        } else if matches!(c, '=' | '<' | '>' | '-' | '+' | '*' | '/') {
            i += 1;
            Kind::Op
        } else if matches!(c, '.' | '(' | ')' | '[' | ']' | ',' | '{' | '}' | ':') {
            i += 1;
            Kind::Punc
        } else if c.is_ascii_alphabetic() || c == '_' {
            while i < chars.len() && (chars[i].is_ascii_alphanumeric() || chars[i] == '_') {
                i += 1;
            }
            Kind::Name
        } else {
            return Err(ParseError::new(format!(
                "Unexpected character at {start}: \"{c}\""
            )));
        };

        tokens.push(Token {
            kind,
            value: chars[start..i].iter().collect(),
        });
    }

    tokens.push(Token {
        kind: Kind::Eof,
        value: String::new(),
    });

    Ok(tokens)
}
