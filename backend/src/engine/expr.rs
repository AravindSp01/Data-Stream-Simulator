//! Small expression layer on top of `evalexpr`, evaluated against a record.
//! Examples: `amount > 100 && country == "IN"`, `price * quantity`, `state < 0`.

use evalexpr::{ContextWithMutableVariables, DefaultNumericTypes, HashMapContext, Node, Value as EV};
use serde_json::Value;

use super::Record;

#[derive(Debug, Clone)]
pub struct Expr {
    pub source: String,
    tree: Node<DefaultNumericTypes>,
}

impl Expr {
    pub fn compile(src: &str) -> anyhow::Result<Self> {
        let tree = evalexpr::build_operator_tree::<DefaultNumericTypes>(src)
            .map_err(|e| anyhow::anyhow!("invalid expression `{src}`: {e}"))?;
        Ok(Self { source: src.to_string(), tree })
    }

    /// Evaluate with the record's fields (and optional extra variables) in scope.
    pub fn eval(&self, rec: &Record, extra: &[(&str, Value)]) -> anyhow::Result<Value> {
        let mut ctx = HashMapContext::<DefaultNumericTypes>::new();
        for ident in self.tree.iter_variable_identifiers() {
            if ctx.get_value_ref(ident) {
                continue;
            }
            let v = extra
                .iter()
                .find(|(k, _)| *k == ident)
                .map(|(_, v)| v)
                .or_else(|| rec.get(ident));
            if let Some(v) = v {
                let _ = ctx.set_value(ident.to_string(), to_ev(v));
            } else {
                let _ = ctx.set_value(ident.to_string(), EV::Empty);
            }
        }
        let out = self
            .tree
            .eval_with_context(&ctx)
            .map_err(|e| anyhow::anyhow!("expression `{}` failed: {e}", self.source))?;
        Ok(from_ev(out))
    }

    pub fn eval_bool(&self, rec: &Record, extra: &[(&str, Value)]) -> bool {
        match self.eval(rec, extra) {
            Ok(Value::Bool(b)) => b,
            Ok(Value::Number(n)) => n.as_f64().unwrap_or(0.0) != 0.0,
            Ok(Value::String(s)) => !s.is_empty(),
            _ => false,
        }
    }

    pub fn variables(&self) -> Vec<String> {
        self.tree.iter_variable_identifiers().map(|s| s.to_string()).collect()
    }
}

trait HasRef {
    fn get_value_ref(&self, ident: &str) -> bool;
}
impl HasRef for HashMapContext<DefaultNumericTypes> {
    fn get_value_ref(&self, ident: &str) -> bool {
        use evalexpr::Context;
        self.get_value(ident).is_some()
    }
}

pub fn to_ev(v: &Value) -> EV {
    match v {
        Value::Null => EV::Empty,
        Value::Bool(b) => EV::Boolean(*b),
        Value::Number(n) => {
            if let Some(i) = n.as_i64() {
                EV::Int(i)
            } else {
                EV::Float(n.as_f64().unwrap_or(0.0))
            }
        }
        Value::String(s) => EV::String(s.clone()),
        other => EV::String(other.to_string()),
    }
}

pub fn from_ev(v: EV) -> Value {
    match v {
        EV::Empty => Value::Null,
        EV::Boolean(b) => Value::Bool(b),
        EV::Int(i) => Value::from(i),
        EV::Float(f) => serde_json::Number::from_f64(f).map(Value::Number).unwrap_or(Value::Null),
        EV::String(s) => Value::String(s),
        EV::Tuple(t) => Value::Array(t.into_iter().map(from_ev).collect()),
    }
}
