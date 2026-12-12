//! Types shared by the generated function table and the parser.

/// Prometheus argument or return type of a function parameter.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Arg {
    Vector,
    Scalar,
    Matrix,
    String,
}

/// Query language mode a function belongs to.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Mode {
    PromQl,
    ParQl,
}

/// Evaluator module that implements a function.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Owner {
    Calls,
    RangeFn,
}

/// One registry entry, as generated from `functions.yaml`.
#[derive(Debug, Clone, Copy)]
pub struct FunctionSpec {
    pub name: &'static str,
    pub args: &'static [Arg],
    /// Extra trailing args allowed beyond `args`. `0` is fixed arity, `-1` unbounded.
    pub variadic: i64,
    pub experimental: bool,
    pub prometheus: bool,
    pub modes: &'static [Mode],
    pub owner: Owner,
    pub rollup: bool,
    /// Lower bound overriding the Prometheus minimum. `None` derives it from `args`.
    pub min_args: Option<usize>,
}

impl FunctionSpec {
    /// `(min, max)` argument count, following Prometheus `parse.go`.
    ///
    /// A variadic function's last declared argument repeats, so `max` is
    /// `fixed - 1 + variadic`. `variadic == -1` lifts the cap.
    pub fn arity(&self) -> (usize, Option<usize>) {
        let fixed = self.args.len();
        if self.variadic == 0 {
            return (self.min_args.unwrap_or(fixed), Some(fixed));
        }
        let min = self.min_args.unwrap_or(fixed.saturating_sub(1));
        if self.variadic < 0 {
            (min, None)
        } else {
            (min, Some(min + self.variadic as usize))
        }
    }
}

/// Looks up a function by name in the generated table.
pub fn lookup(name: &str) -> Option<&'static FunctionSpec> {
    super::generated::FUNCTIONS
        .binary_search_by(|f| f.name.cmp(name))
        .ok()
        .map(|i| &super::generated::FUNCTIONS[i])
}

/// True when the rollup tier can answer the range function `name` exactly.
pub fn is_rollup(name: &str) -> bool {
    lookup(name).is_some_and(|f| f.rollup)
}
