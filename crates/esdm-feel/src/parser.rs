use crate::ast::{Node, Op};
use crate::error::ParseError;
use crate::lexer::{Kind, Token, tokenize};

const FUNCTIONS: [&str; 5] = ["date", "duration", "contains", "count", "sum"];

fn range(value: Node, low: Node, high: Node) -> Node {
    Node::And(
        Box::new(Node::bin(Op::Ge, value.clone(), low)),
        Box::new(Node::bin(Op::Le, value, high)),
    )
}

/// Recursive-descent parser for the FEEL subset of proposal 0002.
/// Precedence, loosest first: if/quantifier, or, and, comparison, additive, multiplicative, path.
pub fn parse(source: &str) -> Result<Node, ParseError> {
    let mut parser = Parser {
        tokens: tokenize(source)?,
        i: 0,
    };
    let ast = parser.parse_or()?;
    parser.expect_kind(Kind::Eof)?;

    Ok(ast)
}

struct Parser {
    tokens: Vec<Token>,
    i: usize,
}

type Parsed = Result<Node, ParseError>;

impl Parser {
    fn peek(&self) -> &Token {
        &self.tokens[self.i]
    }

    fn value_at(&self, offset: usize) -> Option<&str> {
        self.tokens.get(self.i + offset).map(|t| t.value.as_str())
    }

    fn advance(&mut self) {
        self.i += 1;
    }

    fn at(&self, value: &str) -> bool {
        self.peek().value == value
    }

    fn is_keyword(&self, keyword: &str) -> bool {
        let token = self.peek();
        token.kind == Kind::Name && token.value == keyword
    }

    fn eat(&mut self, value: &str) -> Result<(), ParseError> {
        if !self.at(value) {
            return Err(ParseError::new(format!(
                "Expected \"{value}\", got \"{}\"",
                self.peek().value
            )));
        }
        self.advance();
        Ok(())
    }

    fn expect_kind(&self, kind: Kind) -> Result<(), ParseError> {
        if self.peek().kind != kind {
            return Err(ParseError::new(format!(
                "Expected {}, got \"{}\"",
                kind.as_str(),
                self.peek().value
            )));
        }
        Ok(())
    }

    fn keyword(&mut self, keyword: &str, message: &str) -> Result<(), ParseError> {
        if !self.is_keyword(keyword) {
            return Err(ParseError::new(message));
        }
        self.advance();
        Ok(())
    }

    fn parse_or(&mut self) -> Parsed {
        if self.is_keyword("every") || self.is_keyword("some") {
            let every = self.is_keyword("every");
            self.advance();
            let variable = self.peek().value.clone();
            self.expect_kind(Kind::Name)?;
            self.advance();
            self.keyword("in", "Expected \"in\" in a quantified expression")?;
            let collection = self.parse_postfix()?;
            self.keyword(
                "satisfies",
                "Expected \"satisfies\" in a quantified expression",
            )?;
            let predicate = self.parse_or()?;

            return Ok(Node::Quant {
                every,
                variable,
                collection: Box::new(collection),
                predicate: Box::new(predicate),
            });
        }

        if self.is_keyword("if") {
            self.advance();
            let c = self.parse_or()?;
            self.keyword("then", "Expected \"then\" in a conditional")?;
            let a = self.parse_or()?;
            self.keyword("else", "Expected \"else\" in a conditional")?;
            let b = self.parse_or()?;

            return Ok(Node::Cond {
                c: Box::new(c),
                a: Box::new(a),
                b: Box::new(b),
            });
        }

        let mut left = self.parse_and()?;
        while self.is_keyword("or") {
            self.advance();
            left = Node::Or(Box::new(left), Box::new(self.parse_and()?));
        }

        Ok(left)
    }

    fn parse_and(&mut self) -> Parsed {
        let mut left = self.parse_comparison()?;
        while self.is_keyword("and") {
            self.advance();
            left = Node::And(Box::new(left), Box::new(self.parse_comparison()?));
        }

        Ok(left)
    }

    fn parse_comparison(&mut self) -> Parsed {
        let left = self.parse_additive()?;
        let token = self.peek();

        if token.kind == Kind::Op
            && let Some(op) = Op::parse(&token.value).filter(|op| op.is_comparison())
        {
            self.advance();
            return Ok(Node::bin(op, left, self.parse_additive()?));
        }

        if self.is_keyword("in") {
            self.advance();
            return self.parse_membership(left);
        }

        if self.is_keyword("between") {
            self.advance();
            let low = self.parse_additive()?;
            self.keyword("and", "Expected \"and\" in a between expression")?;
            let high = self.parse_additive()?;

            return Ok(range(left, low, high));
        }

        Ok(left)
    }

    fn parse_additive(&mut self) -> Parsed {
        let mut left = self.parse_multiplicative()?;
        while self.at("+") || self.at("-") {
            let op = if self.at("+") { Op::Add } else { Op::Sub };
            self.advance();
            left = Node::bin(op, left, self.parse_multiplicative()?);
        }

        Ok(left)
    }

    fn parse_multiplicative(&mut self) -> Parsed {
        let mut left = self.parse_postfix()?;
        while self.at("*") || self.at("/") {
            let op = if self.at("*") { Op::Mul } else { Op::Div };
            self.advance();
            left = Node::bin(op, left, self.parse_postfix()?);
        }

        Ok(left)
    }

    fn parse_postfix(&mut self) -> Parsed {
        let mut node = self.parse_primary()?;
        loop {
            if self.at(".") {
                self.advance();
                let property = self.peek().value.clone();
                self.expect_kind(Kind::Name)?;
                self.advance();
                node = Node::Path {
                    target: Box::new(node),
                    property,
                };
            } else if self.at("[") {
                self.advance();
                let predicate = self.parse_or()?;
                self.eat("]")?;
                node = Node::Filter {
                    list: Box::new(node),
                    predicate: Box::new(predicate),
                    names: None,
                };
            } else {
                return Ok(node);
            }
        }
    }

    /// `{ key: expression, ... }`; a key is a name or a string literal.
    fn parse_context(&mut self) -> Parsed {
        self.eat("{")?;
        let mut entries: Vec<(String, Node)> = Vec::new();
        while !self.at("}") {
            let token = self.peek().clone();
            let key = match token.kind {
                Kind::Name => token.value.clone(),
                Kind::Str => token.value[1..token.value.len() - 1].to_owned(),
                _ => {
                    return Err(ParseError::new(format!(
                        "Expected a context key, got \"{}\"",
                        token.value
                    )));
                }
            };
            self.advance();
            self.eat(":")?;
            if entries.iter().any(|(k, _)| *k == key) {
                return Err(ParseError::new(format!("Context assigns \"{key}\" twice")));
            }
            entries.push((key, self.parse_or()?));
            if !self.at(",") {
                break;
            }
            self.advance();
        }
        self.eat("}")?;

        Ok(Node::Context(entries))
    }

    /// The function name if this token, plus maybe the next, starts a supported call.
    fn two_word_function(&self, name: &str) -> Option<String> {
        if (name == "starts" || name == "ends")
            && self.value_at(1) == Some("with")
            && self.value_at(2) == Some("(")
        {
            return Some(format!("{name} with"));
        }
        if name == "list"
            && self.value_at(1) == Some("contains")
            && self.value_at(2) == Some("(")
        {
            return Some("list contains".to_owned());
        }
        if FUNCTIONS.contains(&name) && self.value_at(1) == Some("(") {
            return Some(name.to_owned());
        }

        None
    }

    fn arguments(&mut self) -> Result<Vec<Node>, ParseError> {
        self.eat("(")?;
        let mut args = Vec::new();
        if !self.at(")") {
            args.push(self.parse_or()?);
            while self.at(",") {
                self.advance();
                args.push(self.parse_or()?);
            }
        }
        self.eat(")")?;

        Ok(args)
    }

    fn parse_membership(&mut self, left: Node) -> Parsed {
        self.eat("[")?;
        if self.at("]") {
            self.eat("]")?;
            return Ok(Node::In {
                e: Box::new(left),
                list: Vec::new(),
                time: false,
            });
        }

        let first = self.parse_primary()?;
        if self.at("..") {
            self.advance();
            let high = self.parse_primary()?;
            self.eat("]")?;
            return Ok(range(left, first, high));
        }

        let mut items = vec![first];
        while self.at(",") {
            self.advance();
            items.push(self.parse_primary()?);
        }
        self.eat("]")?;

        Ok(Node::In {
            e: Box::new(left),
            list: items,
            time: false,
        })
    }

    fn parse_primary(&mut self) -> Parsed {
        let token = self.peek().clone();

        if self.at("-") {
            self.advance();
            if self.peek().kind == Kind::Num {
                let value = number(&self.peek().value);
                self.advance();
                return Ok(Node::Num(-value));
            }
            return Ok(Node::Neg(Box::new(self.parse_primary()?)));
        }

        if self.at("(") {
            self.advance();
            let expr = self.parse_or()?;
            self.eat(")")?;
            return Ok(expr);
        }

        if self.at("{") && token.kind == Kind::Punc {
            return self.parse_context();
        }

        if self.is_keyword("not") {
            self.advance();
            self.eat("(")?;
            let expr = self.parse_or()?;
            self.eat(")")?;
            return Ok(Node::Not(Box::new(expr)));
        }

        match token.kind {
            Kind::Num => {
                self.advance();
                Ok(Node::Num(number(&token.value)))
            }
            Kind::Str => {
                self.advance();
                Ok(Node::Str(token.value[1..token.value.len() - 1].to_owned()))
            }
            Kind::Name => self.parse_name(token.value),
            _ => Err(ParseError::new(format!(
                "Unexpected token \"{}\"",
                token.value
            ))),
        }
    }

    fn parse_name(&mut self, name: String) -> Parsed {
        if name == "null" {
            self.advance();
            return Ok(Node::Null);
        }
        if name == "true" || name == "false" {
            self.advance();
            return Ok(Node::Bool(name == "true"));
        }

        if let Some(func) = self.two_word_function(&name) {
            self.advance();
            if func.contains(' ') {
                self.advance();
            }
            return Ok(Node::Call {
                func,
                args: self.arguments()?,
                time: false,
            });
        }

        if name == "today" || name == "now" {
            self.advance();
            self.eat("(")?;
            self.eat(")")?;
            return Ok(Node::Call {
                func: name,
                args: Vec::new(),
                time: false,
            });
        }

        self.advance();
        Ok(Node::Id(name))
    }
}

fn number(text: &str) -> f64 {
    // The lexer only yields `\d+(\.\d+)?`, which always parses.
    text.parse().unwrap_or(f64::NAN)
}
