//! Query-language layer: the function registry and language modes.
//!
//! `functions.yaml` is the source of truth; `generated.rs` is produced from it by
//! `cargo run -p xtask -- gen-functions` and checked with `--check`.

pub mod generated;
pub mod mode;
pub mod spec;

pub use mode::QueryLanguage;
pub use spec::{is_rollup, lookup, Arg, FunctionSpec, Mode, Owner};
