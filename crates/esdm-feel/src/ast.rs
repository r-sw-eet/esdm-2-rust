/// A binary operator: a comparison or arithmetic.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Op {
    Eq,
    Ne,
    Lt,
    Le,
    Gt,
    Ge,
    Add,
    Sub,
    Mul,
    Div,
}

impl Op {
    pub fn parse(symbol: &str) -> Option<Op> {
        Some(match symbol {
            "=" => Op::Eq,
            "!=" => Op::Ne,
            "<" => Op::Lt,
            "<=" => Op::Le,
            ">" => Op::Gt,
            ">=" => Op::Ge,
            "+" => Op::Add,
            "-" => Op::Sub,
            "*" => Op::Mul,
            "/" => Op::Div,
            _ => return None,
        })
    }

    pub fn as_str(self) -> &'static str {
        match self {
            Op::Eq => "=",
            Op::Ne => "!=",
            Op::Lt => "<",
            Op::Le => "<=",
            Op::Gt => ">",
            Op::Ge => ">=",
            Op::Add => "+",
            Op::Sub => "-",
            Op::Mul => "*",
            Op::Div => "/",
        }
    }

    pub fn is_comparison(self) -> bool {
        matches!(self, Op::Eq | Op::Ne | Op::Lt | Op::Le | Op::Gt | Op::Ge)
    }

    pub fn is_arithmetic(self) -> bool {
        !self.is_comparison()
    }
}

/// The FEEL AST. `between` and `x in [a..b]` desugar into `And` of two comparisons at parse time.
#[derive(Debug, Clone, PartialEq)]
pub enum Node {
    Or(Box<Node>, Box<Node>),
    And(Box<Node>, Box<Node>),
    Not(Box<Node>),
    Bin {
        op: Op,
        l: Box<Node>,
        r: Box<Node>,
    },
    In {
        e: Box<Node>,
        list: Vec<Node>,
    },
    Id(String),
    Str(String),
    Num(f64),
    Bool(bool),
    Null,
    /// Unary minus of a non-literal; a negative literal folds into `Num`.
    Neg(Box<Node>),
    Cond {
        c: Box<Node>,
        a: Box<Node>,
        b: Box<Node>,
    },
    Path {
        target: Box<Node>,
        property: String,
    },
    Quant {
        every: bool,
        variable: String,
        collection: Box<Node>,
        predicate: Box<Node>,
    },
    /// `func` is the FEEL spelling, so two-word names keep their space: `starts with`.
    Call {
        func: String,
        args: Vec<Node>,
    },
    /// `list[condition]` (proposal 0007): inside `condition`, `item` and the item's own
    /// properties are in scope.
    Filter {
        list: Box<Node>,
        predicate: Box<Node>,
    },
    /// A context literal `{ a: 1, "b-c": x }` (proposals 0005 and 0006); entries keep their order.
    Context(Vec<(String, Node)>),
}

impl Node {
    pub fn id(name: &str) -> Node {
        Node::Id(name.to_owned())
    }

    pub fn bin(op: Op, l: Node, r: Node) -> Node {
        Node::Bin {
            op,
            l: Box::new(l),
            r: Box::new(r),
        }
    }
}
