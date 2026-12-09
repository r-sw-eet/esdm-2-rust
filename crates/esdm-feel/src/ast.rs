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

    /// A comparison that asks for an order.
    pub fn is_order(self) -> bool {
        matches!(self, Op::Lt | Op::Le | Op::Gt | Op::Ge)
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
    /// `time`, which the check sets: a side is a date or a date-time, so the two are compared as instants.
    Bin {
        op: Op,
        l: Box<Node>,
        r: Box<Node>,
        time: bool,
    },
    In {
        e: Box<Node>,
        list: Vec<Node>,
        time: bool,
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
        time: bool,
    },
    /// `list[condition]`: inside `condition`, `item` and the item's own properties are in scope.
    /// `names` are these properties, which the check sets from the schema.
    Filter {
        list: Box<Node>,
        predicate: Box<Node>,
        names: Option<Vec<String>>,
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
            time: false,
        }
    }

    /// Whether a context literal stands in it. One stands only at the top of a mapping, a rule of a process manager
    /// and a payload, never inside an expression.
    pub fn has_context(&self) -> bool {
        matches!(self, Node::Context(_)) || self.parts().into_iter().any(Node::has_context)
    }

    /// The expressions this one is made of.
    pub fn parts(&self) -> Vec<&Node> {
        match self {
            Node::Or(l, r) | Node::And(l, r) | Node::Bin { l, r, .. } => vec![l, r],
            Node::Not(e) | Node::Neg(e) | Node::Path { target: e, .. } => vec![e],
            Node::In { e, list, .. } => std::iter::once(&**e).chain(list).collect(),
            Node::Cond { c, a, b } => vec![c, a, b],
            Node::Quant { collection, predicate, .. } => vec![collection, predicate],
            Node::Filter { list, predicate, .. } => vec![list, predicate],
            Node::Call { args, .. } => args.iter().collect(),
            Node::Context(entries) => entries.iter().map(|(_, value)| value).collect(),
            Node::Id(_) | Node::Str(_) | Node::Num(_) | Node::Bool(_) | Node::Null => Vec::new(),
        }
    }
}
