//! Query language a parse is validated against.

/// `PromQl` is strict Prometheus syntax. `ParQl` is the superset and the default.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum QueryLanguage {
    PromQl,
    #[default]
    ParQl,
}

impl QueryLanguage {
    /// True when the registry lets this mode call `name`.
    pub fn accepts_function(self, name: &str) -> bool {
        let want = match self {
            QueryLanguage::PromQl => super::Mode::PromQl,
            QueryLanguage::ParQl => super::Mode::ParQl,
        };
        super::lookup(name).is_some_and(|f| f.modes.contains(&want))
    }
}
