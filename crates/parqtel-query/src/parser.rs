//! PromQL-compatible expression parser (Pratt / precedence-climbing).
//!
//! Grammar (Prometheus-compatible subset):
//! ```text
//! expr        := unary | binary
//! binary      := expr OP expr                 (precedence-climbed)
//! primary     := number | selector | call | aggregation | range | paren
//! selector    := name? { matchers } [range]? [offset]?
//! call        := name ( args )
//! aggregation := (sum|avg|...)[by|without(list)] ( expr [, param] )
//! range       := primary [duration [:step]] [offset duration]
//! ```

/// Precedence of `^`, the tightest binary operator (generated_parser.y `%right POW`).
const POW_PREC: u8 = 6;

use crate::ast::*;
use crate::lang::{Arg, QueryLanguage};
use crate::matcher::parse_selector;
use parqtel_core::{Error, Result};

// ── Tokenizer ────────────────────────────────────────────────────────────────

#[derive(Debug, Clone, PartialEq)]
pub enum Tok {
    Ident(String), // metric names, function names, keywords, label names
    Number(f64),
    Str(String), // quoted string
    LBrace,
    RBrace, // { }
    LBracket,
    RBracket, // [ ]
    LParen,
    RParen, // ( )
    Comma,
    Colon, // , :
    // operators
    Add,
    Sub,
    Mul,
    Div,
    Mod,
    Pow,
    Eq,
    Ne,
    Gt,
    Lt,
    Ge,
    Le, // = != > < >= <=  (label ops + binary)
    TrimUpper,
    TrimLower, // </ >/  (native histogram trim)
    EqStrict,  // == (binary equality)
    Assign,    // = inside matchers
    MatchRe,
    NotMatchRe, // =~ !~
    And,
    Or,
    Unless,
    At, // @ modifier (parsed, rejected with clear error)
    Eof,
}

#[derive(Debug, Clone)]
pub struct Lexer<'a> {
    src: &'a [u8],
    pos: usize,
}

/// A bare seconds literal to nanoseconds, rounded to the nearest nanosecond as the pinned grammar does
/// (generated_parser.y math.Round(n * time.Second)). Duration expressions use `dur_secs_to_ns` instead.
fn secs_to_ns(secs: f64) -> Result<i64> {
    if !secs.is_finite() {
        return Err(Error::Validation("duration out of range".into()));
    }
    let ns = (secs * 1e9).round();
    if ns > i64::MAX as f64 || ns < i64::MIN as f64 {
        return Err(Error::Validation("duration out of range".into()));
    }
    Ok(ns as i64)
}

impl<'a> Lexer<'a> {
    fn new(src: &'a str) -> Self {
        Self {
            src: src.as_bytes(),
            pos: 0,
        }
    }

    /// Byte offset where the next token starts, after whitespace and comments. Used to position
    /// parse errors; it consumes only the skippable input.
    fn token_start(&mut self) -> usize {
        self.skip_ws();
        self.pos
    }
    fn peek(&self) -> Option<u8> {
        self.src.get(self.pos).copied()
    }

    fn skip_ws(&mut self) {
        while let Some(c) = self.peek() {
            if c.is_ascii_whitespace() {
                self.pos += 1;
            } else if c == b'#' {
                // A line comment runs to the end of the line and is discarded like whitespace
                // (pinned lexLineComment).
                while let Some(c) = self.peek() {
                    self.pos += 1;
                    if c == b'\n' {
                        break;
                    }
                }
            } else {
                break;
            }
        }
    }

    pub fn next_token(&mut self) -> Result<Tok> {
        self.skip_ws();
        let Some(c) = self.peek() else {
            return Ok(Tok::Eof);
        };
        match c {
            b'{' => {
                self.pos += 1;
                Ok(Tok::LBrace)
            }
            b'}' => {
                self.pos += 1;
                Ok(Tok::RBrace)
            }
            b'[' => {
                self.pos += 1;
                Ok(Tok::LBracket)
            }
            b']' => {
                self.pos += 1;
                Ok(Tok::RBracket)
            }
            b'(' => {
                self.pos += 1;
                Ok(Tok::LParen)
            }
            b')' => {
                self.pos += 1;
                Ok(Tok::RParen)
            }
            b',' => {
                self.pos += 1;
                Ok(Tok::Comma)
            }
            b':' => {
                self.pos += 1;
                Ok(Tok::Colon)
            }
            b'+' => {
                self.pos += 1;
                Ok(Tok::Add)
            }
            b'-' => {
                self.pos += 1;
                Ok(Tok::Sub)
            }
            b'*' => {
                self.pos += 1;
                Ok(Tok::Mul)
            }
            b'/' => {
                self.pos += 1;
                Ok(Tok::Div)
            }
            b'%' => {
                self.pos += 1;
                Ok(Tok::Mod)
            }
            b'^' => {
                self.pos += 1;
                Ok(Tok::Pow)
            }
            b'=' => {
                self.pos += 1;
                match self.peek() {
                    Some(b'=') => {
                        self.pos += 1;
                        Ok(Tok::EqStrict)
                    }
                    Some(b'~') => {
                        self.pos += 1;
                        Ok(Tok::MatchRe)
                    }
                    _ => Ok(Tok::Assign),
                }
            }
            b'!' => {
                self.pos += 1;
                match self.peek() {
                    Some(b'=') => {
                        self.pos += 1;
                        Ok(Tok::Ne)
                    }
                    Some(b'~') => {
                        self.pos += 1;
                        Ok(Tok::NotMatchRe)
                    }
                    _ => Err(Error::Validation("stray '!' in query".into())),
                }
            }
            b'>' => {
                self.pos += 1;
                match self.peek() {
                    Some(b'=') => {
                        self.pos += 1;
                        Ok(Tok::Ge)
                    }
                    Some(b'/') => {
                        self.pos += 1;
                        Ok(Tok::TrimLower)
                    }
                    _ => Ok(Tok::Gt),
                }
            }
            b'<' => {
                self.pos += 1;
                match self.peek() {
                    Some(b'=') => {
                        self.pos += 1;
                        Ok(Tok::Le)
                    }
                    Some(b'/') => {
                        self.pos += 1;
                        Ok(Tok::TrimUpper)
                    }
                    _ => Ok(Tok::Lt),
                }
            }
            b'"' | b'\'' => self.lex_string(c),
            b'`' => self.lex_raw_string(),
            b'@' => {
                self.pos += 1;
                Ok(Tok::At)
            }
            _ if c.is_ascii_digit() => self.lex_number_or_duration(),
            b'.' if matches!(self.src.get(self.pos + 1), Some(d) if d.is_ascii_digit()) => {
                self.lex_number_or_duration()
            }
            _ if c == b'_' || c.is_ascii_alphabetic() => self.lex_ident(),
            _ => Err(Error::Validation(format!(
                "unexpected character {:?} in query",
                c as char
            ))),
        }
    }

    /// Lexes a backtick raw string (Prometheus `lexRawString`): the bytes up to the closing
    /// backtick, with no escape processing. A raw string cannot contain a backtick.
    fn lex_raw_string(&mut self) -> Result<Tok> {
        self.pos += 1; // opening backtick
        let start = self.pos;
        while let Some(c) = self.peek() {
            if c == b'`' {
                let s = std::str::from_utf8(&self.src[start..self.pos])
                    .map_err(|_| Error::Validation("invalid UTF-8 in raw string".into()))?
                    .to_string();
                self.pos += 1;
                return Ok(Tok::Str(s));
            }
            self.pos += 1;
        }
        Err(Error::Validation("unterminated raw string".into()))
    }

    /// Lexes a `"` or `'` string and decodes its escapes as Prometheus does (Go
    /// `strconv.Unquote` rules, via `lexEscape`). Unknown escapes are errors, and a decoded value
    /// that is not valid UTF-8 (`\xff`) is an error too, since the token is a Rust `String`.
    fn lex_string(&mut self, quote: u8) -> Result<Tok> {
        self.pos += 1; // opening quote
        let mut out: Vec<u8> = Vec::new();
        loop {
            let Some(c) = self.peek() else {
                return Err(Error::Validation("unterminated string".into()));
            };
            if c == quote {
                self.pos += 1;
                let s = String::from_utf8(out).map_err(|_| {
                    Error::Validation("string escape decodes to invalid UTF-8".into())
                })?;
                return Ok(Tok::Str(s));
            }
            if c != b'\\' {
                out.push(c);
                self.pos += 1;
                continue;
            }
            self.pos += 1; // backslash
            let Some(e) = self.peek() else {
                return Err(Error::Validation("escape sequence not terminated".into()));
            };
            self.pos += 1;
            let simple = match e {
                b'a' => Some(0x07),
                b'b' => Some(0x08),
                b'f' => Some(0x0c),
                b'n' => Some(b'\n'),
                b'r' => Some(b'\r'),
                b't' => Some(b'\t'),
                b'v' => Some(0x0b),
                b'\\' => Some(b'\\'),
                _ if e == quote => Some(quote),
                _ => None,
            };
            if let Some(b) = simple {
                out.push(b);
                continue;
            }
            // Octal (3 digits, <= 255), hex (2), unicode (4 / 8). All are code points.
            let (digits, base, max): (usize, u32, u32) = match e {
                b'0'..=b'7' => (3, 8, 255),
                b'x' => (2, 16, 255),
                b'u' => (4, 16, 0x10ffff),
                b'U' => (8, 16, 0x10ffff),
                _ => {
                    return Err(Error::Validation(format!(
                        "unknown escape sequence {:?}",
                        e as char
                    )))
                }
            };
            let mut v: u32 = if base == 8 { (e - b'0') as u32 } else { 0 };
            let take = if base == 8 { digits - 1 } else { digits };
            for _ in 0..take {
                let d = match self.peek().and_then(|c| (c as char).to_digit(base)) {
                    Some(d) => d,
                    None => return Err(Error::Validation("escape sequence is invalid".into())),
                };
                v = v * base + d;
                self.pos += 1;
            }
            if v > max {
                return Err(Error::Validation(
                    "escape sequence is invalid Unicode code point".into(),
                ));
            }
            if base == 16 && (digits == 2) {
                // `\xHH` is a byte value, not a code point.
                out.push(v as u8);
            } else if base == 8 {
                out.push(v as u8);
            } else {
                let ch = char::from_u32(v).ok_or_else(|| {
                    Error::Validation("escape sequence is invalid Unicode code point".into())
                })?;
                let mut buf = [0u8; 4];
                out.extend_from_slice(ch.encode_utf8(&mut buf).as_bytes());
            }
        }
    }

    /// Digits followed immediately by duration-unit letters (5m, 1h30m,
    /// 250ms) lex as a single Ident so duration parsing sees them whole.
    /// Plain numbers (including 1.5, 1e3) lex as Number.
    fn lex_number_or_duration(&mut self) -> Result<Tok> {
        let start = self.pos;
        while matches!(self.peek(), Some(c) if c.is_ascii_digit()) {
            self.pos += 1;
        }
        let digits_end = self.pos;
        // Duration units after the digits?
        if matches!(self.peek(), Some(c) if c == b'm' || c == b'h' || c == b's' || c == b'd' || c == b'w' || c == b'y')
        {
            self.pos += 1;
            // allow ms multi-char unit
            if self.src.get(digits_end) == Some(&b'm') && self.peek() == Some(b's') {
                self.pos += 1;
            }
            // compound: 1h30m — keep consuming digit+unit pairs
            loop {
                let before = self.pos;
                while matches!(self.peek(), Some(c) if c.is_ascii_digit()) {
                    self.pos += 1;
                }
                if matches!(self.peek(), Some(c) if c == b'm' || c == b'h' || c == b's' || c == b'd' || c == b'w')
                {
                    self.pos += 1;
                    if self.src.get(self.pos.wrapping_sub(2)) == Some(&b'm')
                        && self.peek() == Some(b's')
                    {
                        self.pos += 1;
                    }
                } else {
                    self.pos = before;
                    break;
                }
            }
            let text = String::from_utf8_lossy(&self.src[start..self.pos]).into_owned();
            return Ok(Tok::Ident(text));
        }
        // Not a duration: rewind fully and lex a plain number from start.
        self.pos = start;
        self.lex_number()
    }

    fn lex_number(&mut self) -> Result<Tok> {
        let start = self.pos;
        let mut seen_dot = false;
        let mut seen_exp = false;
        while let Some(c) = self.peek() {
            match c {
                b'0'..=b'9' => self.pos += 1,
                b'.' if !seen_dot && !seen_exp => {
                    seen_dot = true;
                    self.pos += 1
                }
                b'e' | b'E' if !seen_exp && self.pos > start => {
                    seen_exp = true;
                    self.pos += 1;
                    if matches!(self.peek(), Some(b'+') | Some(b'-')) {
                        self.pos += 1;
                    }
                }
                _ => break,
            }
        }
        let text = String::from_utf8_lossy(&self.src[start..self.pos]).into_owned();
        text.parse::<f64>()
            .map(Tok::Number)
            .map_err(|_| Error::Validation(format!("invalid number {text:?}")))
    }

    fn lex_ident(&mut self) -> Result<Tok> {
        let start = self.pos;
        while let Some(c) = self.peek() {
            // Pinned metric-name grammar allows `:` inside a name (recording-rule style
            // `job:requests:rate5m`). A colon is only a range separator after a duration, so
            // it never starts an identifier and does not affect `[range:step]`.
            if c == b'_' || c == b'.' || c == b':' || c.is_ascii_alphanumeric() {
                self.pos += 1;
            } else {
                break;
            }
        }
        let text = String::from_utf8_lossy(&self.src[start..self.pos]).into_owned();
        match text.as_str() {
            _ if text.eq_ignore_ascii_case("and") => Ok(Tok::And),
            _ if text.eq_ignore_ascii_case("or") => Ok(Tok::Or),
            _ if text.eq_ignore_ascii_case("unless") => Ok(Tok::Unless),
            _ if text.eq_ignore_ascii_case("inf") => Ok(Tok::Number(f64::INFINITY)),
            _ if text.eq_ignore_ascii_case("nan") => Ok(Tok::Number(f64::NAN)),
            _ => Ok(Tok::Ident(text)),
        }
    }
}

// ── Parser ──────────────────────────────────────────────────────────────────

pub struct Parser<'a> {
    lexer: Lexer<'a>,
    tok: Option<Tok>,
    peeked: Option<Tok>,
    /// Byte offsets where `tok` and `peeked` begin, for parse error positions.
    tok_start: usize,
    peeked_start: usize,
    /// Byte offset Go reports for a semantic error (the node's `PositionRange` start). Set by the
    /// check that fails; `None` falls back to `tok_start`.
    err_pos: Option<usize>,
    lang: QueryLanguage,
    /// Query window `(start_ns, end_ns, step_ns)` for `step()` / `range()` in durations.
    /// `None` when the caller has no query window; those atoms then error.
    query_ctx: Option<(i64, i64, i64)>,
    /// Set while parsing the second argument of `info()`: that selector may hold no non-empty
    /// matcher (Go's `BypassEmptyMatcherCheck`, parse.go:877).
    bypass_empty_matcher: bool,
    /// Whether experimental functions are enabled (PromQL gates them when off).
    experimental: bool,
}

/// Parses a full expression into an AST in the ParQL dialect (the default).
/// Whether a duration tree reads the query window (`step()`/`range()`).
fn tree_needs_window(e: &DurExpr) -> bool {
    match e {
        DurExpr::Step | DurExpr::Range => true,
        DurExpr::Num { .. } => false,
        DurExpr::Paren(x) | DurExpr::Unary(_, x) => tree_needs_window(x),
        DurExpr::MinOf(a, b) | DurExpr::MaxOf(a, b) | DurExpr::Binary(_, a, b) => {
            tree_needs_window(a) || tree_needs_window(b)
        }
    }
}

/// Seconds to nanoseconds, with the range check Prometheus applies to a duration.
fn dur_secs_to_ns(secs: f64) -> Result<i64> {
    if !secs.is_finite() {
        return Err(Error::Validation("duration out of range".into()));
    }
    // durations.go:107 converts an evaluated duration expression with truncation to whole milliseconds.
    let ns = (secs * 1000.0).trunc() * 1e6;
    if ns > i64::MAX as f64 || ns < i64::MIN as f64 {
        return Err(Error::Validation("duration out of range".into()));
    }
    Ok(ns as i64)
}

pub fn parse_expr(query: &str) -> Result<Expr> {
    parse_expr_in(query, QueryLanguage::ParQl)
}

/// Parses a full expression, rejecting syntax and functions `lang` does not accept.
///
/// `PromQl` fails with a Prometheus-style message for ParQL-only constructs.
/// `ParQl` accepts every PromQL expression with the same AST.
pub fn parse_expr_in(query: &str, lang: QueryLanguage) -> Result<Expr> {
    parse_expr_with(query, lang, None, true)
}

/// Like [`parse_expr_in`] with the server's `experimental_functions` setting: when off, PromQL
/// rejects experimental functions, as Prometheus does by default.
pub fn parse_expr_experimental(
    query: &str,
    lang: QueryLanguage,
    experimental: bool,
) -> Result<Expr> {
    parse_expr_with(query, lang, None, experimental)
}

/// Like [`parse_expr_in`], with the query window `(start_ns, end_ns, step_ns)` that resolves
/// `step()` and `range()` inside duration expressions (`[step()]`, `offset (range()/2)`).
pub fn parse_expr_ctx(query: &str, lang: QueryLanguage, window: (i64, i64, i64)) -> Result<Expr> {
    parse_expr_with(query, lang, Some(window), true)
}

/// Like [`parse_expr_ctx`] with the server's `experimental_functions` setting.
pub fn parse_expr_experimental_ctx(
    query: &str,
    lang: QueryLanguage,
    window: (i64, i64, i64),
    experimental: bool,
) -> Result<Expr> {
    parse_expr_with(query, lang, Some(window), experimental)
}

fn parse_expr_with(
    query: &str,
    lang: QueryLanguage,
    query_ctx: Option<(i64, i64, i64)>,
    experimental: bool,
) -> Result<Expr> {
    let mut p = Parser {
        lexer: Lexer::new(query),
        tok: None,
        peeked: None,
        tok_start: 0,
        peeked_start: 0,
        err_pos: None,
        lang,
        query_ctx,
        bypass_empty_matcher: false,
        experimental,
    };
    let result = parse_with_parser(&mut p);
    match (result, lang) {
        (Err(Error::Validation(msg)), QueryLanguage::PromQl) => {
            // Go's ParseErr format: `line:col: parse error: message` (posrange.go:35-53).
            Err(Error::Validation(format!(
                "{}: parse error: {msg}",
                start_pos_input(query, p.err_pos.unwrap_or(p.tok_start))
            )))
        }
        (result, _) => result,
    }
}

/// Parses the expression and checks the whole input was consumed.
fn parse_with_parser(p: &mut Parser<'_>) -> Result<Expr> {
    p.advance()?;
    let e = p.parse_binary(0)?;
    // Ensure the whole input was consumed (Eof is the only allowed token).
    if p.tok != Some(Tok::Eof) {
        return Err(Error::Validation(format!(
            "unexpected trailing tokens after expression: {:?}",
            p.tok
        )));
    }
    Ok(e)
}

/// Go `PositionRange.StartPosInput` (posrange.go:35-53): the 1-based line and the column counted
/// from the last line break before `pos`, as `line:col`.
fn start_pos_input(query: &str, pos: usize) -> String {
    if query.is_empty() {
        return "unknown position".into();
    }
    if pos > query.len() {
        return "invalid position".into();
    }
    let mut line = 1usize;
    let mut last_break: isize = -1;
    for (i, c) in query[..pos].char_indices() {
        if c == '\n' {
            last_break = i as isize;
            line += 1;
        }
    }
    let col = pos as isize - last_break;
    format!("{line}:{col}")
}

impl<'a> Parser<'a> {
    /// The token after the current one, without consuming either.
    fn peek_next(&mut self) -> Result<Option<&Tok>> {
        if self.peeked.is_none() {
            self.peeked_start = self.lexer.token_start();
            self.peeked = Some(self.lexer.next_token()?);
        }
        Ok(self.peeked.as_ref())
    }

    fn advance(&mut self) -> Result<()> {
        if self.peeked.is_some() {
            self.tok = self.peeked.take();
            self.tok_start = self.peeked_start;
        } else if self.tok != Some(Tok::Eof) {
            self.tok_start = self.lexer.token_start();
            self.tok = Some(self.lexer.next_token()?);
        }
        Ok(())
    }

    fn expect(&mut self, t: &Tok) -> Result<()> {
        if self.tok.as_ref() == Some(t) {
            self.advance()?;
            Ok(())
        } else {
            Err(Error::Validation(format!(
                "expected {t:?}, found {:?}",
                self.tok
            )))
        }
    }

    fn ident(&mut self) -> Result<String> {
        match self.tok.clone() {
            Some(Tok::Ident(s)) => {
                self.advance()?;
                Ok(s)
            }
            other => Err(Error::Validation(format!(
                "expected identifier, found {other:?}"
            ))),
        }
    }

    // ── Binary operator precedence (PromQL) ─────────────────────────────
    fn op_precedence(t: &Tok) -> Option<(u8, BinaryOp)> {
        let (prec, op) = match t {
            Tok::Or => (1u8, BinaryOp::Or),
            // `atan2` is an infix operator at MUL precedence (generated_parser.y:209).
            Tok::Ident(k) if k.eq_ignore_ascii_case("atan2") => (5, BinaryOp::Atan2),
            Tok::And => (2, BinaryOp::And),
            Tok::Unless => (2, BinaryOp::Unless),
            Tok::EqStrict => (3, BinaryOp::Eq),
            Tok::Ne => (3, BinaryOp::Ne),
            Tok::Gt => (3, BinaryOp::Gt),
            Tok::Lt => (3, BinaryOp::Lt),
            Tok::Ge => (3, BinaryOp::Ge),
            Tok::Le => (3, BinaryOp::Le),
            // generated_parser.y:207: same precedence as the comparisons.
            Tok::TrimUpper => (3, BinaryOp::TrimUpper),
            Tok::TrimLower => (3, BinaryOp::TrimLower),
            Tok::Add => (4, BinaryOp::Add),
            Tok::Sub => (4, BinaryOp::Sub),
            Tok::Mul => (5, BinaryOp::Mul),
            Tok::Div => (5, BinaryOp::Div),
            Tok::Mod => (5, BinaryOp::Mod),
            Tok::Pow => (POW_PREC, BinaryOp::Pow),
            _ => return None,
        };
        Some((prec, op))
    }

    /// Precedence-climbing binary expression parser.
    fn parse_binary(&mut self, min_prec: u8) -> Result<Expr> {
        let lhs_start = self.tok_start;
        let mut lhs = self.parse_unary()?;
        while let Some((prec, op)) = self.tok.as_ref().and_then(Self::op_precedence) {
            if prec < min_prec {
                break;
            }
            self.advance()?; // consume operator

            // Vector matching modifiers: on/ignoring + group_left/right
            let mut matching: Option<(VectorMatch, MatchCardinality)> = None;
            let mut return_bool = false;
            let mut fill = crate::ast::FillValues::default();
            loop {
                match self.tok.clone() {
                    Some(Tok::Ident(k)) if k.eq_ignore_ascii_case("bool") && op.is_comparison() => {
                        self.advance()?;
                        return_bool = true;
                    }
                    // `fill` / `fill_left` / `fill_right` are modifiers only when a `(` follows;
                    // otherwise they are metric names (`other + fill`).
                    Some(Tok::Ident(k))
                        if matches!(k.as_str(), "fill" | "fill_left" | "fill_right")
                            && self.lang == QueryLanguage::PromQl
                            && self.peek_next()? == Some(&Tok::LParen) =>
                    {
                        self.advance()?;
                        let v = self.parse_fill_value()?;
                        match k.as_str() {
                            "fill" => {
                                fill.lhs = Some(v);
                                fill.rhs = Some(v);
                            }
                            "fill_left" => fill.lhs = Some(v),
                            _ => fill.rhs = Some(v),
                        }
                    }
                    Some(Tok::Ident(k))
                        if k.eq_ignore_ascii_case("on") || k.eq_ignore_ascii_case("ignoring") =>
                    {
                        self.advance()?;
                        let labels = self.parse_label_list()?;
                        let vm = if k.eq_ignore_ascii_case("on") {
                            VectorMatch::On(labels)
                        } else {
                            VectorMatch::Ignoring(labels)
                        };
                        let card = self.parse_cardinality()?;
                        matching = Some((vm, card));
                    }
                    Some(Tok::Ident(k))
                        if k.eq_ignore_ascii_case("group_left")
                            || k.eq_ignore_ascii_case("group_right") =>
                    {
                        // group_left without preceding on/ignoring: invalid in
                        // PromQL; give a clear error.
                        return Err(Error::Validation(
                            "group_left/group_right requires on() or ignoring() first".into(),
                        ));
                    }
                    _ => break,
                }
            }

            // `^` is right-associative (generated_parser.y `%right POW`).
            let rhs = self.parse_binary(if op == BinaryOp::Pow { prec } else { prec + 1 })?;
            // parse.go:828-835: matching labels and fill values need two vector operands.
            if self.lang == QueryLanguage::PromQl && (is_scalar(&lhs) || is_scalar(&rhs)) {
                if let Some((VectorMatch::On(ls) | VectorMatch::Ignoring(ls), _)) = &matching {
                    if !ls.is_empty() {
                        self.err_pos = Some(lhs_start);
                        return Err(Error::Validation(
                            "vector matching only allowed between instant vectors".into(),
                        ));
                    }
                }
                if fill.lhs.is_some() || fill.rhs.is_some() {
                    self.err_pos = Some(lhs_start);
                    return Err(Error::Validation(
                        "filling in missing series only allowed between instant vectors".into(),
                    ));
                }
            }
            lhs = Expr::Binary(BinaryExpr {
                op,
                lhs: Box::new(lhs),
                rhs: Box::new(rhs),
                matching,
                return_bool,
                fill,
            });
        }
        Ok(lhs)
    }

    fn parse_cardinality(&mut self) -> Result<MatchCardinality> {
        match self.tok.clone() {
            Some(Tok::Ident(k)) if k.eq_ignore_ascii_case("group_left") => {
                self.advance()?;
                let labels = self.parse_label_list()?;
                Ok(MatchCardinality::ManyToOne(labels))
            }
            Some(Tok::Ident(k)) if k.eq_ignore_ascii_case("group_right") => {
                self.advance()?;
                let labels = self.parse_label_list()?;
                Ok(MatchCardinality::OneToMany(labels))
            }
            _ => Ok(MatchCardinality::OneToOne),
        }
    }

    /// `(a, b, c)` — after on/ignoring/group_left consumed.
    fn parse_label_list(&mut self) -> Result<Vec<String>> {
        let mut labels = Vec::new();
        if self.tok != Some(Tok::LParen) {
            return Ok(labels);
        }
        self.advance()?;
        loop {
            match self.tok.clone() {
                Some(Tok::RParen) => {
                    self.advance()?;
                    break;
                }
                Some(Tok::Comma) => self.advance()?,
                Some(Tok::Ident(l)) => {
                    self.check_label_name(&l)?;
                    self.advance()?;
                    labels.push(l)
                }
                // A quoted label name (`by ("foo.bar")`) is already the exact name; the
                // bare-identifier rule does not apply to it.
                Some(Tok::Str(l)) => {
                    self.advance()?;
                    labels.push(l)
                }
                other => {
                    return Err(Error::Validation(format!(
                        "expected label name in list, found {other:?}"
                    )))
                }
            }
        }
        Ok(labels)
    }

    fn parse_unary(&mut self) -> Result<Expr> {
        match self.tok.clone() {
            // Pinned grammar (generated_parser.y unary_expr, `unary_op expr %prec MUL`): the
            // operand is a full expression down to `^`, which binds tighter than the sign, so
            // `-2 ^ 2` is `-(2 ^ 2)`. A sign on a plain number literal folds into the literal.
            Some(Tok::Sub) => {
                self.advance()?;
                match self.parse_binary(POW_PREC)? {
                    Expr::Number(n) => Ok(Expr::Number(-n)),
                    inner => Ok(Expr::Unary(crate::ast::UnaryOp::Neg, Box::new(inner))),
                }
            }
            Some(Tok::Add) => {
                self.advance()?;
                match self.parse_binary(POW_PREC)? {
                    n @ Expr::Number(_) => Ok(n),
                    inner => Ok(Expr::Unary(crate::ast::UnaryOp::Pos, Box::new(inner))),
                }
            }
            _ => self.parse_postfix_chain(),
        }
    }

    /// primary followed by [range][offset] and/or @ (rejected).
    fn parse_postfix_chain(&mut self) -> Result<Expr> {
        let chain_start = self.tok_start;
        let mut e = self.parse_primary()?;
        loop {
            match self.tok.clone() {
                Some(Tok::LBracket) => {
                    self.advance()?;
                    let (range_ns, step) = self.parse_bracket()?;
                    // Go's matrix_selector rule (generated_parser.y:666): a plain range needs a
                    // selector. A subquery `[range:step]` accepts any expression (subquery_expr).
                    if self.lang == QueryLanguage::PromQl
                        && matches!(step, SubqueryStep::None)
                        && !matches!(e, Expr::Selector(_))
                    {
                        return Err(Error::Validation(
                            "ranges only allowed for vector selectors".into(),
                        ));
                    }
                    let offset_ns = self.parse_offset()?;
                    let modifier = self.parse_range_modifier()?;
                    let (step_ns, subquery_omitted) = match step {
                        SubqueryStep::None => (None, false),
                        SubqueryStep::Explicit(s) => (Some(s), false),
                        // `[5m:]`: the evaluator's default step (1m), with the omission recorded.
                        SubqueryStep::Omitted => (Some(Dur::resolved(60_000_000_000)), true),
                    };
                    e = Expr::Range(RangeExpr {
                        expr: Box::new(e),
                        range_ns,
                        step_ns,
                        subquery_omitted,
                        offset_ns,
                        at_ns: None,
                        modifier,
                    });
                }
                Some(Tok::Ident(k)) if k.eq_ignore_ascii_case("offset") => {
                    // `[range] anchored offset d`: the offset belongs to the range just parsed.
                    let offset_ns = self.parse_offset()?;
                    e = match e {
                        Expr::Range(mut r) if r.step_ns.is_none() => {
                            r.offset_ns = offset_ns;
                            Expr::Range(r)
                        }
                        // Go: a bare selector gets the zero-range wrapper; any other operand is
                        // rejected (parse.go:1045).
                        Expr::Selector(_) => Expr::Range(RangeExpr {
                            expr: Box::new(e),
                            range_ns: Dur::resolved(0),
                            step_ns: None,
                            subquery_omitted: false,
                            offset_ns,
                            at_ns: None,
                            modifier: None,
                        }),
                        _ if self.lang == QueryLanguage::ParQl => Expr::Range(RangeExpr {
                            expr: Box::new(e),
                            range_ns: Dur::resolved(0),
                            step_ns: None,
                            subquery_omitted: false,
                            offset_ns,
                            at_ns: None,
                            modifier: None,
                        }),
                        _ => {
                            return Err(Error::Validation(
                                "offset modifier must be preceded by an instant vector selector or range vector selector or a subquery".into(),
                            ));
                        }
                    };
                }
                Some(Tok::At) => {
                    self.advance()?;
                    let at = self.parse_at_time()?;
                    // `@` and `offset` may come in either order.
                    let offset = self.parse_offset_opt()?;
                    // `@ t anchored|smoothed`: a selector only (parse.go:1099-1141).
                    let modifier = self.parse_range_modifier()?;
                    match &mut e {
                        Expr::Selector(s) if s.at_ns.is_none() => {
                            s.at_ns = Some(at);
                            s.offset_ns = offset.or(s.offset_ns.clone());
                            s.modifier = modifier;
                        }
                        Expr::Range(r) if r.at_ns.is_none() => {
                            if let Some(m) = modifier {
                                self.err_pos = Some(chain_start);
                                let which = match m {
                                    RangeModifier::Anchored => "anchored",
                                    RangeModifier::Smoothed => "smoothed",
                                };
                                return Err(Error::Validation(format!(
                                    "{which} modifier is not supported for subqueries"
                                )));
                            }
                            r.at_ns = Some(at);
                            r.offset_ns = offset.unwrap_or(r.offset_ns.clone());
                        }
                        _ => return Err(Error::Validation(
                            "@ modifier must follow a selector, range or subquery, and appear once"
                                .into(),
                        )),
                    }
                }
                _ => break,
            }
        }
        Ok(e)
    }

    /// The time after `@`: a possibly signed number of seconds (ns when fixed), or
    /// `start()` / `end()` (PromQL), which the evaluator resolves against the query window.
    fn parse_at_time(&mut self) -> Result<crate::ast::AtTime> {
        use crate::ast::AtTime;
        let sign = if self.tok == Some(Tok::Sub) {
            self.advance()?;
            -1.0
        } else {
            1.0
        };
        match self.tok.clone() {
            Some(Tok::Number(n)) if n.is_finite() => {
                self.advance()?;
                let secs = sign * n;
                // PromQL: Go `timestamp.FromFloatSeconds` rounds `@` to whole milliseconds, so a
                // fractional second cannot land just before a stored sample. ParQL keeps nanoseconds.
                let ns = if self.lang == QueryLanguage::PromQl {
                    let ms = (secs * 1000.0).round();
                    if !ms.is_finite() || ms.abs() >= (i64::MAX / 1_000_000) as f64 {
                        return Err(Error::Validation("@ timestamp out of range".into()));
                    }
                    (ms as i64)
                        .checked_mul(1_000_000)
                        .ok_or_else(|| Error::Validation("@ timestamp out of range".into()))?
                } else {
                    (secs * 1e9).round() as i64
                };
                Ok(AtTime::Fixed(ns))
            }
            // `@ start()` / `@ end()`: the query window's bounds, resolved by the evaluator.
            Some(Tok::Ident(s))
                if sign > 0.0
                    && (s.eq_ignore_ascii_case("start") || s.eq_ignore_ascii_case("end"))
                    && matches!(self.peek_next(), Ok(Some(Tok::LParen))) =>
            {
                self.advance()?;
                self.expect(&Tok::LParen)?;
                self.expect(&Tok::RParen)?;
                Ok(if s.eq_ignore_ascii_case("start") {
                    AtTime::Start
                } else {
                    AtTime::End
                })
            }
            // Prometheus accepts a whole-unit duration here and reads it as seconds (`@ 2m` is 120).
            Some(Tok::Ident(s)) => {
                self.advance()?;
                let ns = crate::matcher::parse_duration_str(&s)?;
                Ok(AtTime::Fixed(sign as i64 * ns))
            }
            Some(Tok::Eof) | None => Err(Error::Validation(format!(
                "{INCOMPLETE_MARK}: expected a timestamp in seconds after @, found end of input"
            ))),
            other => Err(Error::Validation(format!(
                "expected a timestamp in seconds after @, found {other:?}"
            ))),
        }
    }

    /// Parses the inside of `[...]`: `5m`, `1h:30s` (subquery), or `:30s`.
    fn parse_bracket(&mut self) -> Result<(Dur, SubqueryStep)> {
        // Empty leading (subquery with default range handled by caller):
        let mut range_ns: Option<Dur> = None;
        let mut step_ns: Option<Dur> = None;
        match self.tok.clone() {
            // Prometheus reads a bare number as seconds and rejects `[0]`.
            // ParQL is a superset, so it accepts the same forms; only a literal `[0]` stays lenient.
            Some(Tok::Number(_) | Tok::LParen | Tok::Sub | Tok::Add)
                if self.lang == QueryLanguage::PromQl || self.tok != Some(Tok::Number(0.0)) =>
            {
                let d = self.parse_duration_slot()?;
                if matches!(d, Dur::Resolved { ns, .. } if ns <= 0) {
                    return Err(Error::Validation("duration must be greater than 0".into()));
                }
                range_ns = Some(d);
            }
            Some(Tok::Number(0.0)) => {
                // `[:step]`? no — zero-range is invalid; read as duration 0
                self.advance()?;
                range_ns = Some(Dur::resolved(0));
            }
            Some(Tok::Ident(_)) => {
                range_ns = Some(self.parse_duration_slot()?);
            }
            Some(Tok::Colon) => {}
            other => {
                return Err(Error::Validation(format!(
                    "expected duration in [range], found {other:?}"
                )))
            }
        }
        let mut colon_seen = false;
        if self.tok == Some(Tok::Colon) {
            colon_seen = true;
            self.advance()?; // consume ':'
                             // optional step
            if matches!(
                self.tok,
                Some(Tok::Ident(_) | Tok::Number(_) | Tok::LParen | Tok::Sub | Tok::Add)
            ) {
                step_ns = Some(self.parse_duration_slot()?);
            }
        }
        self.expect(&Tok::RBracket)?;
        let range = range_ns.ok_or_else(|| {
            // `[` alone isn't valid; require a range for plain selectors but
            // allow bare `[:step]` subqueries with unlimited range? PromQL
            // requires a range for subqueries too.
            Error::Validation("missing range duration in [range:step]".into())
        })?;
        let step = match (colon_seen, step_ns) {
            (false, _) => SubqueryStep::None,
            (true, Some(s)) => SubqueryStep::Explicit(s),
            (true, None) => SubqueryStep::Omitted,
        };
        Ok((range, step))
    }

    /// A duration expression: its source tree and its resolved nanoseconds. The nanoseconds
    /// come from `DurExpr::eval` against the query window. Without a window, `step()`/`range()`
    /// make the tree `Pending` and the nanoseconds are not available yet.
    fn parse_duration_slot(&mut self) -> Result<Dur> {
        let tree = self.dur_add()?;
        // A lone literal (`[300]`, `[5m]`, `offset 5m`) is a plain duration and prints through
        // `model.Duration`, so it keeps no source tree. Only a real expression keeps its tree.
        let is_literal = matches!(tree, DurExpr::Num { .. });
        match self.dur_window_eval(&tree)? {
            Some(ns) => Ok(Dur::Resolved {
                ns,
                src: if is_literal { None } else { Some(tree) },
            }),
            None => Ok(Dur::Pending(tree)),
        }
    }

    /// Build a slot from a finished tree with the lone-literal rule of `parse_duration_slot`.
    fn parse_dur_slot_from_tree(&self, tree: DurExpr) -> Result<Dur> {
        let is_literal = matches!(tree, DurExpr::Num { .. });
        match self.dur_window_eval(&tree)? {
            Some(ns) => Ok(Dur::Resolved {
                ns,
                src: if is_literal { None } else { Some(tree) },
            }),
            None => Ok(Dur::Pending(tree)),
        }
    }

    /// Evaluate a duration tree against the query window, or `None` when there is no window and
    /// the tree depends on it.
    fn dur_window_eval(&self, tree: &DurExpr) -> Result<Option<i64>> {
        let Some((start, end, step)) = self.query_ctx else {
            if tree_needs_window(tree) {
                return Ok(None);
            }
            let secs = tree
                .eval(DurWindow {
                    start_ns: 0,
                    end_ns: 0,
                    step_ns: 0,
                })
                .map_err(Error::Validation)?;
            if let DurExpr::Num { .. } = tree {
                return secs_to_ns(secs).map(Some);
            }
            return dur_secs_to_ns(secs).map(Some);
        };
        let w = DurWindow {
            start_ns: start,
            end_ns: end,
            step_ns: step,
        };
        let secs = tree.eval(w).map_err(Error::Validation)?;
        // A bare number literal rounds to the nearest nanosecond (generated_parser.y); any other
        // expression truncates like durations.go:107.
        if let DurExpr::Num { .. } = tree {
            return secs_to_ns(secs).map(Some);
        }
        dur_secs_to_ns(secs).map(Some)
    }

    fn dur_add(&mut self) -> Result<DurExpr> {
        let mut acc = self.dur_mul()?;
        loop {
            match self.tok {
                Some(Tok::Add) => {
                    self.advance()?;
                    let rhs = self.dur_mul()?;
                    acc = DurExpr::Binary(DurBinary::Add, Box::new(acc), Box::new(rhs));
                }
                Some(Tok::Sub) => {
                    self.advance()?;
                    let rhs = self.dur_mul()?;
                    acc = DurExpr::Binary(DurBinary::Sub, Box::new(acc), Box::new(rhs));
                }
                _ => return Ok(acc),
            }
        }
    }

    fn dur_mul(&mut self) -> Result<DurExpr> {
        let mut acc = self.dur_pow()?;
        loop {
            let op = match self.tok {
                Some(Tok::Mul) => DurBinary::Mul,
                Some(Tok::Div) => DurBinary::Div,
                Some(Tok::Mod) => DurBinary::Mod,
                _ => return Ok(acc),
            };
            self.advance()?;
            let rhs = self.dur_pow()?;
            acc = DurExpr::Binary(op, Box::new(acc), Box::new(rhs));
        }
    }

    fn dur_pow(&mut self) -> Result<DurExpr> {
        let base = self.dur_atom()?;
        if self.tok == Some(Tok::Pow) {
            self.advance()?;
            let exp = self.dur_pow()?;
            return Ok(DurExpr::Binary(
                DurBinary::Pow,
                Box::new(base),
                Box::new(exp),
            ));
        }
        Ok(base)
    }

    /// `step`, `range`, `min_of` or `max_of` (case-insensitive) followed by `(`: a duration atom.
    fn is_query_ctx_fn(&mut self, name: &str) -> bool {
        let named = ["step", "range", "min_of", "max_of"]
            .iter()
            .any(|n| name.eq_ignore_ascii_case(n));
        named && matches!(self.peek_next(), Ok(Some(Tok::LParen)))
    }

    fn dur_atom(&mut self) -> Result<DurExpr> {
        match self.tok.clone() {
            Some(Tok::LParen) => {
                self.advance()?;
                let v = self.dur_add()?;
                self.expect(&Tok::RParen)?;
                Ok(DurExpr::Paren(Box::new(v)))
            }
            // Prometheus: unary minus binds looser than `^`, so `-2^2` is -(2^2).
            Some(Tok::Sub) => {
                self.advance()?;
                Ok(DurExpr::Unary(DurUnary::Neg, Box::new(self.dur_pow()?)))
            }
            Some(Tok::Add) => {
                self.advance()?;
                Ok(DurExpr::Unary(DurUnary::Pos, Box::new(self.dur_pow()?)))
            }
            // A nested bare number prints as a plain number (Prometheus NumberLiteral).
            Some(Tok::Number(n)) => {
                self.advance()?;
                Ok(DurExpr::Num {
                    secs: n,
                    is_duration: false,
                })
            }
            Some(Tok::Ident(s))
                if s.eq_ignore_ascii_case("min_of") || s.eq_ignore_ascii_case("max_of") =>
            {
                let is_min = s.eq_ignore_ascii_case("min_of");
                self.advance()?;
                self.expect(&Tok::LParen)?;
                let a = self.dur_add()?;
                self.expect(&Tok::Comma)?;
                let b = self.dur_add()?;
                self.expect(&Tok::RParen)?;
                Ok(if is_min {
                    DurExpr::MinOf(Box::new(a), Box::new(b))
                } else {
                    DurExpr::MaxOf(Box::new(a), Box::new(b))
                })
            }
            Some(Tok::Ident(s)) if self.is_query_ctx_fn(&s) => {
                self.advance()?;
                self.expect(&Tok::LParen)?;
                self.expect(&Tok::RParen)?;
                Ok(if s.eq_ignore_ascii_case("step") {
                    DurExpr::Step
                } else {
                    DurExpr::Range
                })
            }
            Some(Tok::Ident(s)) => {
                self.advance()?;
                let ns = crate::matcher::parse_duration_str(&s)?;
                Ok(DurExpr::Num {
                    secs: ns as f64 / 1e9,
                    is_duration: true,
                })
            }
            other => Err(Error::Validation(format!(
                "expected duration, found {other:?}"
            ))),
        }
    }

    fn parse_offset(&mut self) -> Result<Dur> {
        Ok(self.parse_offset_opt()?.unwrap_or_else(|| Dur::resolved(0)))
    }

    /// `( <number> )` after `fill`, `fill_left` or `fill_right`.
    fn parse_fill_value(&mut self) -> Result<f64> {
        self.expect(&Tok::LParen)?;
        let v = match self.tok.clone() {
            Some(Tok::Number(n)) => {
                self.advance()?;
                n
            }
            Some(Tok::Sub) => {
                self.advance()?;
                match self.tok.clone() {
                    Some(Tok::Number(n)) => {
                        self.advance()?;
                        -n
                    }
                    other => {
                        return Err(Error::Validation(format!(
                            "expected number in fill, found {other:?}"
                        )))
                    }
                }
            }
            other => {
                return Err(Error::Validation(format!(
                    "expected number in fill, found {other:?}"
                )))
            }
        };
        self.expect(&Tok::RParen)?;
        Ok(v)
    }

    /// `anchored` / `smoothed` after a range, PromQL only. ParQL does not accept them.
    fn parse_range_modifier(&mut self) -> Result<Option<RangeModifier>> {
        let m = match self.tok.clone() {
            Some(Tok::Ident(k)) if k.eq_ignore_ascii_case("anchored") => RangeModifier::Anchored,
            Some(Tok::Ident(k)) if k.eq_ignore_ascii_case("smoothed") => RangeModifier::Smoothed,
            _ => return Ok(None),
        };
        if self.lang != QueryLanguage::PromQl {
            return Err(Error::Validation(format!(
                "range modifier {k} is a PromQL experimental feature; use lang=promql",
                k = match m {
                    RangeModifier::Anchored => "anchored",
                    RangeModifier::Smoothed => "smoothed",
                }
            )));
        }
        if !self.experimental {
            let k = match m {
                RangeModifier::Anchored => "anchored",
                RangeModifier::Smoothed => "smoothed",
            };
            return Err(Error::Validation(format!(
                "range modifier {k} is experimental and must be enabled with --enable-feature=promql-experimental-functions"
            )));
        }
        self.advance()?;
        Ok(Some(m))
    }

    /// `offset <duration>` if present. A leading `-` or `+`, a query-context atom, and a
    /// parenthesised duration parse the same in both languages: ParQL is a superset of PromQL.
    fn parse_offset_opt(&mut self) -> Result<Option<Dur>> {
        if !matches!(&self.tok, Some(Tok::Ident(k)) if k.eq_ignore_ascii_case("offset")) {
            return Ok(None);
        }
        self.advance()?;
        let sign = if self.tok == Some(Tok::Sub) {
            self.advance()?;
            -1
        } else if self.tok == Some(Tok::Add) {
            self.advance()?;
            1
        } else {
            1
        };
        let ns = match self.tok.clone() {
            // A query-context atom in PromQL: `offset step()`, `offset range()`.
            // Only the atom binds to offset: `x offset step()*0` is `(x offset step()) * 0`.
            Some(Tok::Ident(s)) if self.is_query_ctx_fn(&s) => {
                let tree = self.dur_atom()?;
                return Ok(Some(self.offset_slot(sign, tree)?));
            }
            Some(Tok::Ident(s)) => {
                self.advance()?;
                crate::matcher::parse_duration_str(&s)?
            }
            // A bare number is seconds. Keep the fraction: `offset 1.5` is 1.5s, not 1s.
            Some(Tok::Number(n)) => {
                self.advance()?;
                if !n.is_finite() {
                    return Err(Error::Validation("duration out of range".into()));
                }
                secs_to_ns(n)?
            }
            // A parenthesised duration: `offset (20*(…) + 8000ms)`. Only the group binds;
            // a following `+8000` is a vector-level operator, not part of the offset.
            Some(Tok::LParen) => {
                let tree = self.dur_atom()?;
                return Ok(Some(self.offset_slot(sign, tree)?));
            }
            Some(Tok::Eof) | None => {
                return Err(Error::Validation(format!(
                    "{INCOMPLETE_MARK}: expected duration after offset, found end of input"
                )))
            }
            other => {
                return Err(Error::Validation(format!(
                    "expected duration after offset, found {other:?}"
                )))
            }
        };
        Ok(Some(Dur::resolved(sign * ns)))
    }

    /// An offset from a duration tree. A tree that depends on the window stays `Pending` with the
    /// sign applied to the tree, so resolution applies the offset rule; a fixed tree is evaluated.
    fn offset_slot(&self, sign: i64, tree: DurExpr) -> Result<Dur> {
        let tree = if sign < 0 {
            DurExpr::Unary(DurUnary::Neg, Box::new(tree))
        } else {
            tree
        };
        self.parse_dur_slot_from_tree(tree)
    }

    fn parse_primary(&mut self) -> Result<Expr> {
        match self.tok.clone() {
            Some(Tok::Number(n)) => {
                self.advance()?;
                Ok(Expr::Number(n))
            }
            Some(Tok::Str(s)) => {
                // String literals are only valid as function/aggregation
                // parameters (count_values("label"), label_replace args) —
                // eval_string() reads them. PromQL has no string vectors;
                // value-position strings error at evaluation time.
                self.advance()?;
                Ok(Expr::Str(s))
            }
            Some(Tok::LParen) => {
                self.advance()?;
                let e = self.parse_binary(0)?;
                self.expect(&Tok::RParen)?;
                Ok(Expr::Paren(Box::new(e)))
            }
            Some(Tok::Ident(_)) => self.parse_ident_start(),
            // A nameless selector: `{data=~".+"}` (PromQL only; ParQL has no bare selectors).
            Some(Tok::LBrace) if self.lang == QueryLanguage::PromQl => {
                let brace_src = self.capture_braces()?;
                let (metric, matchers) = parse_selector(&brace_src)?;
                if !self.bypass_empty_matcher && !matchers.iter().any(|m| !m.matches(None)) {
                    return Err(Error::Validation(
                        "vector selector must contain at least one non-empty matcher".into(),
                    ));
                }
                let offset_ns = self.parse_offset_opt()?;
                let modifier = self.parse_range_modifier()?;
                Ok(Expr::Selector(SelectorExpr {
                    metric_name: metric,
                    matchers,
                    offset_ns,
                    at_ns: None,
                    modifier,
                }))
            }
            Some(Tok::Eof) | None => Err(Error::Validation(format!(
                "{INCOMPLETE_MARK}: unexpected end of input in expression"
            ))),
            other => Err(Error::Validation(format!(
                "unexpected token {other:?} in expression"
            ))),
        }
    }

    /// An identifier begins: a function call, aggregation, or selector.
    fn parse_ident_start(&mut self) -> Result<Expr> {
        let ident_start = self.tok_start;
        let name = self.ident()?;
        // Aggregations allow a by/without modifier BEFORE the paren:
        // `sum by (job) (...)` — check that shape first.
        if agg_op_from_name(&name).is_some() {
            if let Some(Tok::Ident(k)) = self.tok.clone() {
                let k = k.to_ascii_lowercase();
                if k.eq_ignore_ascii_case("by") || k.eq_ignore_ascii_case("without") {
                    self.advance()?;
                    let labels = self.parse_label_list()?;
                    self.expect(&Tok::LParen)?;
                    let agg = agg_op_from_name(&name)
                        .ok_or_else(|| Error::Validation("impossible".into()))?;
                    let grouping = if k.eq_ignore_ascii_case("by") {
                        Grouping::By(labels)
                    } else {
                        Grouping::Without(labels)
                    };
                    return self.parse_aggregation_body(agg, name, grouping);
                }
            }
        }
        match self.tok.clone() {
            // Function call or aggregation: `name(...)`
            Some(Tok::LParen) => {
                self.advance()?;
                if let Some(agg) = agg_op_from_name(&name) {
                    self.parse_aggregation(agg, name)
                } else {
                    self.parse_call(name, ident_start)
                }
            }
            // Selector with braces: `name{...}` or bare `name`
            _ => {
                // Bare selector without braces — validate matchers empty.
                self.check_metric_name(&name)?;
                let (metric, matchers) = match self.tok {
                    Some(Tok::LBrace) => {
                        // Reuse the matcher parser on the brace section.
                        let brace_src = self.capture_braces()?;
                        parse_selector(&format!("{}{}", name, brace_src))?
                    }
                    _ => (Some(name.clone()), Vec::new()),
                };
                let offset_ns = self.parse_offset_opt()?;
                let modifier = self.parse_range_modifier()?;
                Ok(Expr::Selector(SelectorExpr {
                    metric_name: metric,
                    matchers,
                    offset_ns,
                    at_ns: None,
                    modifier,
                }))
            }
        }
    }

    /// Rejects a function name the active language does not define.
    ///
    /// Unknown names pass in ParQL, which keeps today's behavior: the evaluator
    /// reports them. PromQL errors at parse time, as Prometheus does.
    fn check_function_allowed(&self, name: &str) -> Result<()> {
        // With experimental functions off, PromQL rejects any experimental function (Prometheus
        // gates them by default), whatever its registry modes say.
        if let Some(spec) = crate::lang::lookup(name) {
            if spec.experimental && self.lang == QueryLanguage::PromQl && !self.experimental {
                return Err(Error::Validation(format!(
                    "{name}() is experimental and must be enabled with --enable-feature=promql-experimental-functions"
                )));
            }
        }
        if self.lang.accepts_function(name) {
            return Ok(());
        }
        match crate::lang::lookup(name) {
            Some(spec) if spec.experimental && self.lang == QueryLanguage::PromQl => {
                Err(Error::Validation(format!(
                    "{name}() is experimental and must be enabled with --enable-feature=promql-experimental-functions"
                )))
            }
            Some(_) => Err(Error::Validation(format!(
                "{name} is a ParQL extension; use the parql language"
            ))),
            None if self.lang == QueryLanguage::PromQl => Err(Error::Validation(format!(
                "unknown function with name {name:?}"
            ))),
            None => Ok(()),
        }
    }

    /// Rejects an unquoted metric name containing `.` in PromQL mode. Prometheus lexes `.`
    /// in identifiers only with the UTF-8 name extension, so `foo.bar` is not a metric name.
    fn check_metric_name(&self, name: &str) -> Result<()> {
        if self.lang == QueryLanguage::PromQl && name.contains('.') {
            return Err(Error::Validation(format!(
                "unquoted metric name {name:?} is a ParQL extension; quote it, e.g. {{__name__=\"{name}\"}}"
            )));
        }
        Ok(())
    }

    /// Rejects an unquoted label name containing `.` in PromQL mode.
    ///
    /// Prometheus 3.16 accepts dotted names only when quoted (`{"service.name"="x"}`).
    fn check_label_name(&self, name: &str) -> Result<()> {
        // Pinned label names are `[a-zA-Z_][a-zA-Z0-9_]*`: a colon is never part of a label name.
        if self.lang == QueryLanguage::PromQl && name.contains(':') {
            return Err(Error::Validation(format!(
                "label name {name:?} is not valid: label names cannot contain ':'"
            )));
        }
        if self.lang == QueryLanguage::PromQl && name.contains('.') {
            return Err(Error::Validation(format!(
                "unquoted label name {name:?} is a ParQL extension; quote it, e.g. {{\"{name}\"=...}}"
            )));
        }
        Ok(())
    }

    /// Capture `{...}` raw text and consume the tokens (for the legacy
    /// selector parser). Returns e.g. `{a="b",c=~"d"}` including braces.
    fn capture_braces(&mut self) -> Result<String> {
        self.expect(&Tok::LBrace)?;
        let mut out = String::from("{");
        let mut depth = 1;
        loop {
            match self.tok.clone() {
                Some(Tok::LBrace) => {
                    depth += 1;
                    out.push('{');
                    self.advance()?
                }
                Some(Tok::RBrace) => {
                    depth -= 1;
                    self.advance()?;
                    out.push('}');
                    if depth == 0 {
                        break;
                    }
                }
                Some(Tok::Str(s)) => {
                    out.push('"');
                    out.push_str(&s);
                    out.push('"');
                    self.advance()?
                }
                Some(Tok::Comma) => {
                    out.push(',');
                    self.advance()?
                }
                Some(Tok::Assign) => {
                    out.push('=');
                    self.advance()?
                }
                Some(Tok::EqStrict) => {
                    out.push_str("==");
                    self.advance()?
                }
                Some(Tok::Ne) => {
                    out.push_str("!=");
                    self.advance()?
                }
                Some(Tok::MatchRe) => {
                    out.push_str("=~");
                    self.advance()?
                }
                Some(Tok::NotMatchRe) => {
                    out.push_str("!~");
                    self.advance()?
                }
                Some(Tok::Ident(s)) => {
                    self.check_label_name(&s)?;
                    out.push_str(&s);
                    self.advance()?
                }
                Some(Tok::Number(_))
                    if matches!(
                        String::from_utf8_lossy(&self.lexer.src[self.tok_start..self.lexer.pos])
                            .to_ascii_lowercase()
                            .as_str(),
                        "nan" | "inf"
                    ) =>
                {
                    // `nan` and `inf` lex as numbers in expressions, but inside braces they are label
                    // names: keep the source spelling, not f64 formatting (NaN, inf).
                    let word =
                        String::from_utf8_lossy(&self.lexer.src[self.tok_start..self.lexer.pos])
                            .into_owned();
                    self.check_label_name(&word)?;
                    out.push_str(&word);
                    self.advance()?
                }
                other => {
                    return Err(Error::Validation(format!(
                        "unexpected {other:?} inside selector braces"
                    )))
                }
            }
        }
        Ok(out)
    }

    fn parse_call(&mut self, name: String, call_start: usize) -> Result<Expr> {
        self.check_function_allowed(&name)?;
        let mut args = Vec::new();
        if self.tok == Some(Tok::RParen) {
            self.advance()?;
            check_arity(&name, 0)?;
            return Ok(Expr::Call(CallExpr { name, args }));
        }
        let mut arg_starts = Vec::new();
        loop {
            // `info(v, …)`: the second argument is checked by check_info_selector, which runs
            // before the nested selectors are validated (Go's checkAST order, parse.go:867-880).
            // The flag is saved and restored so nested calls keep the value they inherit.
            let saved = self.bypass_empty_matcher;
            self.bypass_empty_matcher = saved || (name == "info" && args.len() == 1);
            arg_starts.push(self.tok_start);
            let arg = self.parse_binary(0);
            self.bypass_empty_matcher = saved;
            // A parenthesised range or subquery is still a matrix argument: `rate((x[5m]))`
            // (Go keeps ParenExpr but its value type is the inner matrix, functions unwrap it).
            let mut arg = arg?;
            while let Expr::Paren(inner) = &arg {
                if !matches!(unparen(inner), Expr::Range(_)) {
                    break;
                }
                arg = (**inner).clone();
            }
            args.push(arg);
            match self.tok.clone() {
                Some(Tok::Comma) => self.advance()?,
                Some(Tok::RParen) => {
                    self.advance()?;
                    break;
                }
                other => {
                    return Err(Error::Validation(format!(
                        "expected , or ) in call to {name}, found {other:?}"
                    )))
                }
            }
        }
        check_arity(&name, args.len())?;
        if self.lang == QueryLanguage::PromQl {
            // Go checks info() before the per-argument types (parse.go:867 before :882).
            if name == "info" && args.len() > 1 {
                if let Err(e) = check_info_shape(&args[1]) {
                    // Go: the type error at the call node (parse.go:870), the selector errors at
                    // Args[1] (:874, :879).
                    self.err_pos = Some(match e {
                        InfoShape::Type(_) => call_start,
                        InfoShape::MetricName | InfoShape::NotSelector => arg_starts[1],
                    });
                    return Err(info_shape_error(e));
                }
            }
            if let Some((i, msg)) = check_arg_types(&name, &args) {
                self.err_pos = Some(arg_starts[i]);
                return Err(Error::Validation(msg));
            }
        }
        Ok(Expr::Call(CallExpr { name, args }))
    }

    fn parse_aggregation(&mut self, op: AggregationOp, name: String) -> Result<Expr> {
        self.parse_aggregation_body(op, name, Grouping::None)
    }

    /// Aggregation body after `name` [+ by/without] + `(` consumed.
    fn parse_aggregation_body(
        &mut self,
        op: AggregationOp,
        name: String,
        grouping: Grouping,
    ) -> Result<Expr> {
        // parse.go:504: limitk and limit_ratio are experimental aggregations.
        if matches!(op, AggregationOp::LimitK | AggregationOp::LimitRatio)
            && self.lang == QueryLanguage::PromQl
            && !self.experimental
        {
            return Err(Error::Validation(format!(
                "{name}() is experimental and must be enabled with --enable-feature=promql-experimental-functions"
            )));
        }
        // Optional param (topk N, quantile φ, count_values "label")
        let mut param: Option<Box<Expr>> = None;
        let mut args = Vec::new();
        if self.tok == Some(Tok::RParen) {
            self.advance()?;
        } else {
            loop {
                let e = self.parse_binary(0)?;
                args.push(e);
                match self.tok.clone() {
                    Some(Tok::Comma) => self.advance()?,
                    Some(Tok::RParen) => {
                        self.advance()?;
                        break;
                    }
                    other => {
                        return Err(Error::Validation(format!(
                            "expected , or ) in {name}(...), found {other:?}"
                        )))
                    }
                }
            }
        }
        // topk/bottomk/quantile/count_values take (param, expr)
        if matches!(
            op,
            AggregationOp::TopK
                | AggregationOp::BottomK
                | AggregationOp::Quantile
                | AggregationOp::CountValues
                | AggregationOp::LimitK
                | AggregationOp::LimitRatio
        ) {
            if args.len() != 2 {
                return Err(Error::Validation(format!(
                    "{name}() takes 2 arguments (param, expression), got {}",
                    args.len()
                )));
            }
            if self.lang == QueryLanguage::PromQl {
                check_agg_param(op, &name, &args[0])?;
            }
            param = Some(Box::new(args.remove(0)));
        } else if args.len() != 1 {
            return Err(Error::Validation(format!(
                "{name}() takes exactly 1 argument, got {}",
                args.len()
            )));
        }
        let expr = Box::new(
            args.pop()
                .ok_or_else(|| Error::Validation(format!("{name}() missing expression")))?,
        );
        // Trailing grouping modifier (PromQL allows both positions):
        // `sum(x) by (job)` — parse AFTER the body when no leading
        // `sum by (job) (x)` modifier was given.
        let grouping = match grouping {
            Grouping::None => self.parse_trailing_grouping(&name)?,
            given => given,
        };
        Ok(Expr::Aggregation(AggregationExpr {
            op,
            grouping,
            param,
            expr,
        }))
    }

    /// Parses a trailing `by (l1, l2)` / `without (l1, l2)` after an
    /// aggregation's closing paren. Returns `Grouping::None` when absent.
    fn parse_trailing_grouping(&mut self, _name: &str) -> Result<Grouping> {
        if let Some(Tok::Ident(k)) = self.tok.clone() {
            let k = k.to_ascii_lowercase();
            if k.eq_ignore_ascii_case("by") || k.eq_ignore_ascii_case("without") {
                self.advance()?;
                let labels = self.parse_label_list()?;
                return if k.eq_ignore_ascii_case("by") {
                    Ok(Grouping::By(labels))
                } else {
                    Ok(Grouping::Without(labels))
                };
            }
        }
        Ok(Grouping::None)
    }
}

/// Rejects a call whose argument count the function cannot take, with
/// Prometheus's wording. Unknown names pass; evaluation reports those.
/// The evaluator re-checks, so hand-built ASTs cannot index past `args`.
pub(crate) fn check_arity(name: &str, got: usize) -> Result<()> {
    arity_range(name, got).map_or(Ok(()), |m| {
        Err(Error::Validation(format!(
            "{m} {ARITY_MARK} \"{name}\", got {got}"
        )))
    })
}

/// Text every arity error contains; `is_arity_error` keys on it.
const ARITY_MARK: &str = "argument(s) in call to";

/// Marks an error where the input ends before the expression is complete (`sum(`, `x @`).
/// The legacy parser treats these as final, since no legacy-only syntax ends mid-expression.
const INCOMPLETE_MARK: &str = "incomplete expression";

/// True for the error `check_arity` raises. The legacy parser uses it to tell a
/// malformed call from a query shape only the legacy parser understands.
pub(crate) fn is_arity_error(e: &Error) -> bool {
    matches!(e, Error::Validation(m) if m.contains(ARITY_MARK))
}

/// True for an error where the input ended mid-expression (see [`INCOMPLETE_MARK`]).
pub(crate) fn is_incomplete_error(e: &Error) -> bool {
    matches!(e, Error::Validation(m) if m.contains(INCOMPLETE_MARK))
}

/// `Some("expected ...")` describing the violated bound, `None` when `got` is valid.
/// Bounds come from the generated registry; unknown names have no bound here.
fn arity_range(name: &str, got: usize) -> Option<String> {
    let spec = crate::lang::lookup(name)?;
    let (min, max) = spec.arity();
    if let Some(max) = max.filter(|&m| m == min) {
        if got != max {
            return Some(format!("expected {max}"));
        }
        return None;
    }
    if got < min {
        return Some(format!("expected at least {min}"));
    }
    match max {
        Some(max) if got > max => Some(format!("expected at most {max}")),
        _ => None,
    }
}

/// Strips grouping parens so `(x[5m])` is judged like `x[5m]`.
fn unparen(mut e: &Expr) -> &Expr {
    while let Expr::Paren(inner) = e {
        e = inner;
    }
    e
}

/// PromQL only. Each call argument's type is checked against the registry's declared slot type,
/// as Go's `checkAST` does (parse.go:880-895). The variadic tail repeats its last declared type.
fn check_arg_types(name: &str, args: &[Expr]) -> Option<(usize, String)> {
    let spec = crate::lang::lookup(name)?;
    for (i, a) in args.iter().enumerate() {
        let slot = if spec.variadic == 0 {
            i
        } else {
            i.min(spec.args.len() - 1)
        };
        let want = spec.args.get(slot)?;
        let got = value_type(a);
        if got != *want {
            let msg = format!(
                "expected type {} in call to function \"{name}\", got {}",
                documented_type(*want),
                documented_type(got),
            );
            return Some((i, msg));
        }
    }
    None
}

/// Go `DocumentedType` (value.go:36-45): instant vector, range vector, otherwise the type name.
fn documented_type(t: Arg) -> &'static str {
    match t {
        Arg::Vector => "instant vector",
        Arg::Matrix => "range vector",
        Arg::Scalar => "scalar",
        Arg::String => "string",
    }
}
/// Which Go position an info() second-argument failure reports at: the type error at the call node
/// (parse.go:870), the selector errors at the argument (parse.go:874, :879).
#[derive(Debug, Clone, PartialEq)]
enum InfoShape {
    Type(Arg),
    MetricName,
    NotSelector,
}

/// PromQL `info()` second argument (parse.go:866-880): an instant vector that is a plain label
/// selector, with no metric name.
fn check_info_shape(arg: &Expr) -> std::result::Result<(), InfoShape> {
    let got = value_type(arg);
    if got != Arg::Vector {
        return Err(InfoShape::Type(got));
    }
    match arg {
        Expr::Selector(s) if s.metric_name.is_some() => Err(InfoShape::MetricName),
        Expr::Selector(_) => Ok(()),
        _ => Err(InfoShape::NotSelector),
    }
}

/// The Go message for an info() shape failure, with the actual argument type named.
fn info_shape_error(kind: InfoShape) -> Error {
    Error::Validation(match kind {
        InfoShape::Type(got) => format!(
            "expected type instant vector in call to function \"info\", got {}",
            documented_type(got)
        ),
        InfoShape::MetricName => {
            "expected label selectors only, got vector selector instead".into()
        }
        InfoShape::NotSelector => "expected label selectors only".into(),
    })
}

/// Go `ReturnType: ValueTypeScalar` (functions.go). Pinned to the full set by a test in
/// translate_ast.rs that reads functions.go's entries.
pub fn returns_scalar(name: &str) -> bool {
    matches!(
        name,
        "end" | "max_of" | "min_of" | "pi" | "range" | "scalar" | "start" | "step" | "time"
    )
}

/// Go `ValueType` of an expression (value.go:28-31). A range or subquery is a matrix, a string
/// literal is a string, a scalar expression is a scalar, and every other expression is a vector.
fn value_type(e: &Expr) -> Arg {
    match unparen(e) {
        Expr::Range(_) => Arg::Matrix,
        Expr::Str(_) => Arg::String,
        other if is_scalar(other) => Arg::Scalar,
        _ => Arg::Vector,
    }
}

/// PromQL only: `topk`, `bottomk` and `quantile` take a scalar first argument,
/// `count_values` a string. `(param, expr)` order mistakes land here.
fn check_agg_param(op: AggregationOp, name: &str, param: &Expr) -> Result<()> {
    let (ok, want) = match op {
        AggregationOp::CountValues => (matches!(unparen(param), Expr::Str(_)), "string"),
        _ => (is_scalar(param), "scalar"),
    };
    if ok {
        return Ok(());
    }
    Err(Error::Validation(format!(
        "unexpected type in aggregation {name:?}, expected {want} parameter"
    )))
}

/// Scalar-typed expression, following Go's `ValueTypeScalar`: literals, unary and binary arithmetic
/// over scalars, and the scalar-returning functions in `returns_scalar`.
pub fn is_scalar(e: &Expr) -> bool {
    match unparen(e) {
        Expr::Number(_) => true,
        Expr::Unary(_, inner) => is_scalar(inner),
        Expr::Binary(b) => is_scalar(&b.lhs) && is_scalar(&b.rhs),
        Expr::Call(c) => returns_scalar(&c.name),
        Expr::Selector(_)
        | Expr::Str(_)
        | Expr::Range(_)
        | Expr::Aggregation(_)
        | Expr::Paren(_) => false,
    }
}

fn agg_op_from_name(name: &str) -> Option<AggregationOp> {
    // Prometheus keywords are case-insensitive (`SUM BY (job) (...)`).
    Some(match name.to_ascii_lowercase().as_str() {
        "sum" => AggregationOp::Sum,
        "avg" => AggregationOp::Avg,
        "min" => AggregationOp::Min,
        "max" => AggregationOp::Max,
        "count" => AggregationOp::Count,
        "stddev" => AggregationOp::Stddev,
        "stdvar" => AggregationOp::Stdvar,
        "count_values" => AggregationOp::CountValues,
        "topk" => AggregationOp::TopK,
        "bottomk" => AggregationOp::BottomK,
        "quantile" => AggregationOp::Quantile,
        "group" => AggregationOp::Group,
        "limitk" => AggregationOp::LimitK,
        "limit_ratio" => AggregationOp::LimitRatio,
        _ => return None,
    })
}

// ── Tests ───────────────────────────────────────────────────────────────────

#[cfg(test)]
mod tests;
