//! Tokenizer and recursive-descent parser for DriplyQL.

use crate::{Cmp, Expr, Param, Query, Stage};
use driply_types::{validate_name, Error, Result, Value};

/// Queries longer than this are refused before tokenizing.
pub const MAX_QUERY_BYTES: usize = 16 * 1024;
const MAX_STAGES: usize = 64;

#[derive(Debug, Clone, PartialEq)]
enum Tok {
    Ident(String),
    Str(String),
    Int(i64),
    Named(String),
    Pipe,
    Comma,
    Op(Cmp),
}

fn describe(tok: Option<&(Tok, usize)>) -> String {
    match tok {
        None => "end of query".into(),
        Some((t, pos)) => {
            let what = match t {
                Tok::Ident(s) => format!("`{s}`"),
                Tok::Str(_) => "a string".into(),
                Tok::Int(i) => format!("`{i}`"),
                Tok::Named(n) => format!("`${n}`"),
                Tok::Pipe => "`|`".into(),
                Tok::Comma => "`,`".into(),
                Tok::Op(_) => "a comparator".into(),
            };
            format!("{what} at offset {pos}")
        }
    }
}

fn is_ident_start(c: char) -> bool {
    c.is_ascii_alphabetic() || c == '_'
}
fn is_ident_part(c: char) -> bool {
    c.is_ascii_alphanumeric() || c == '_'
}

fn tokenize(text: &str) -> Result<Vec<(Tok, usize)>> {
    if text.len() > MAX_QUERY_BYTES {
        return Err(Error::invalid(format!("query exceeds {MAX_QUERY_BYTES} bytes")));
    }
    let chars: Vec<(usize, char)> = text.char_indices().collect();
    let mut toks = Vec::new();
    let mut i = 0;
    let ident = |i: &mut usize| -> String {
        let mut s = String::new();
        while *i < chars.len() && is_ident_part(chars[*i].1) {
            s.push(chars[*i].1);
            *i += 1;
        }
        s
    };
    while i < chars.len() {
        let (pos, c) = chars[i];
        let next = chars.get(i + 1).map(|(_, c)| *c);
        match c {
            c if c.is_whitespace() => i += 1,
            '|' => {
                toks.push((Tok::Pipe, pos));
                i += 1;
            }
            ',' => {
                toks.push((Tok::Comma, pos));
                i += 1;
            }
            '=' | '!' | '>' | '<' => {
                let (op, len) = match (c, next) {
                    ('=', Some('=')) => (Cmp::Eq, 2),
                    ('!', Some('=')) => (Cmp::Ne, 2),
                    ('>', Some('=')) => (Cmp::Ge, 2),
                    ('<', Some('=')) => (Cmp::Le, 2),
                    ('>', _) => (Cmp::Gt, 1),
                    ('<', _) => (Cmp::Lt, 1),
                    _ => {
                        return Err(Error::invalid(format!(
                            "unexpected `{c}` at offset {pos}; comparators are == != > >= < <="
                        )))
                    }
                };
                toks.push((Tok::Op(op), pos));
                i += len;
            }
            '$' => {
                i += 1;
                if !chars.get(i).is_some_and(|(_, c)| is_ident_start(*c)) {
                    return Err(Error::invalid(format!("expected a parameter name after `$` at offset {pos}")));
                }
                toks.push((Tok::Named(ident(&mut i)), pos));
            }
            '"' => {
                i += 1;
                let mut s = String::new();
                loop {
                    match chars.get(i).map(|(_, c)| *c) {
                        None => return Err(Error::invalid(format!("unterminated string starting at offset {pos}"))),
                        Some('"') => break,
                        Some('\\') => {
                            i += 1;
                            s.push(match chars.get(i).map(|(_, c)| *c) {
                                Some('"') => '"',
                                Some('\\') => '\\',
                                Some('n') => '\n',
                                Some('t') => '\t',
                                _ => {
                                    return Err(Error::invalid(format!(
                                        "bad escape in string starting at offset {pos}"
                                    )))
                                }
                            });
                        }
                        Some(other) => s.push(other),
                    }
                    i += 1;
                }
                i += 1;
                toks.push((Tok::Str(s), pos));
            }
            c if c.is_ascii_digit() || (c == '-' && next.is_some_and(|n| n.is_ascii_digit())) => {
                let mut s = String::from(c);
                i += 1;
                while i < chars.len() && chars[i].1.is_ascii_digit() {
                    s.push(chars[i].1);
                    i += 1;
                }
                if chars.get(i).is_some_and(|(_, c)| is_ident_part(*c) || *c == '.') {
                    return Err(Error::invalid(format!(
                        "malformed integer at offset {pos} (only integers are supported)"
                    )));
                }
                let n =
                    s.parse::<i64>().map_err(|_| Error::invalid(format!("integer out of range at offset {pos}")))?;
                toks.push((Tok::Int(n), pos));
            }
            c if is_ident_start(c) => toks.push((Tok::Ident(ident(&mut i)), pos)),
            other => return Err(Error::invalid(format!("unexpected character {other:?} at offset {pos}"))),
        }
    }
    Ok(toks)
}

struct Parser {
    toks: Vec<(Tok, usize)>,
    pos: usize,
}

impl Parser {
    fn peek(&self) -> Option<&Tok> {
        self.toks.get(self.pos).map(|(t, _)| t)
    }
    fn err<T>(&self, expected: &str) -> Result<T> {
        Err(Error::invalid(format!("expected {expected}, found {}", describe(self.toks.get(self.pos)))))
    }
    fn ident(&mut self, expected: &str) -> Result<String> {
        match self.peek() {
            Some(Tok::Ident(s)) => {
                let s = s.clone();
                self.pos += 1;
                Ok(s)
            }
            _ => self.err(expected),
        }
    }
    fn keyword(&mut self, kw: &str) -> bool {
        if matches!(self.peek(), Some(Tok::Ident(s)) if s == kw) {
            self.pos += 1;
            true
        } else {
            false
        }
    }
    fn parameter(&mut self) -> Result<Param> {
        let p = match self.peek() {
            Some(Tok::Str(s)) => Param::Literal(Value::Str(s.clone())),
            Some(Tok::Int(i)) => Param::Literal(Value::Int(*i)),
            Some(Tok::Named(n)) => Param::Named(n.clone()),
            Some(Tok::Ident(s)) if s == "true" => Param::Literal(Value::Bool(true)),
            Some(Tok::Ident(s)) if s == "false" => Param::Literal(Value::Bool(false)),
            Some(Tok::Ident(s)) if s == "null" => Param::Literal(Value::Null),
            _ => return self.err("a string, integer, true, false, null or $parameter"),
        };
        self.pos += 1;
        Ok(p)
    }
    fn stage(&mut self) -> Result<Stage> {
        let name = self.ident("a stage (filter, select, sort, limit, count)")?;
        Ok(match name.as_str() {
            "filter" => {
                let field = self.ident("a field name")?;
                let op = match self.peek() {
                    Some(Tok::Op(op)) => *op,
                    _ => return self.err("a comparator (== != > >= < <=)"),
                };
                self.pos += 1;
                Stage::Filter(Expr { field, op, rhs: self.parameter()? })
            }
            "select" => {
                let mut fields = vec![self.ident("a field name")?];
                while matches!(self.peek(), Some(Tok::Comma)) {
                    self.pos += 1;
                    fields.push(self.ident("a field name")?);
                }
                Stage::Select(fields)
            }
            "sort" => {
                let field = self.ident("a field name")?;
                let descending = if self.keyword("desc") {
                    true
                } else {
                    self.keyword("asc");
                    false
                };
                Stage::Sort { field, descending }
            }
            "limit" => match self.peek() {
                Some(Tok::Int(n)) if *n >= 0 => {
                    let n = *n as u64;
                    self.pos += 1;
                    Stage::Limit(n)
                }
                _ => return self.err("a non-negative integer"),
            },
            "count" => Stage::Count,
            "search" => Stage::Search(self.parameter()?),
            "as_of" => Stage::AsOf(self.parameter()?),
            other => {
                return Err(Error::invalid(format!("unknown stage `{other}` (filter, select, sort, limit, count)")))
            }
        })
    }
}

/// Parse query text into an AST. Never panics on any input.
pub fn parse(text: &str) -> Result<Query> {
    let mut p = Parser { toks: tokenize(text)?, pos: 0 };
    if !p.keyword("from") {
        return p.err("`from`");
    }
    let collection = p.ident("a collection name")?;
    validate_name("collection", &collection)?;
    let mut stages = Vec::new();
    while p.peek().is_some() {
        if !matches!(p.peek(), Some(Tok::Pipe)) {
            return p.err("`|` or end of query");
        }
        p.pos += 1;
        if stages.len() == MAX_STAGES {
            return Err(Error::invalid(format!("query has more than {MAX_STAGES} stages")));
        }
        stages.push(p.stage()?);
    }
    Ok(Query { collection, stages })
}
