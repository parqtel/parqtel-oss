//! Small text helpers shared by the storage and query layers.

/// Rough frequency of a byte in log text: higher is more common. Only used to
/// pick the byte to search for, so a poor guess costs speed, never correctness.
fn commonness(b: u8) -> u8 {
    match b.to_ascii_lowercase() {
        b' ' => 255,
        b'e' => 250,
        b't' => 240,
        b'a' => 235,
        b'o' => 230,
        b'i' => 225,
        b'n' => 220,
        b's' => 215,
        b'r' => 210,
        b'h' | b'l' | b'd' => 190,
        b'c' | b'u' | b'm' => 170,
        b'0'..=b'9' => 150,
        b'f' | b'p' | b'g' | b'w' | b'y' => 140,
        b'.' | b'-' | b'_' | b'/' | b':' | b',' => 120,
        b'b' | b'v' | b'k' => 100,
        b'x' | b'j' | b'q' | b'z' => 40,
        // Other punctuation and non-ASCII bytes.
        _ => 20,
    }
}

/// Index in `needle` of the byte worth searching for.
fn anchor_of(needle: &[u8]) -> usize {
    (0..needle.len())
        .min_by_key(|i| commonness(needle[*i]))
        .unwrap_or(0)
}

/// The search itself: `needle` is lowercase and `anchor` an index into it.
fn find_ci(h: &[u8], n: &[u8], anchor: usize) -> bool {
    if n.is_empty() {
        return true;
    }
    if n.len() > h.len() {
        return false;
    }
    let a = anchor;
    let (lo, up) = (n[a].to_ascii_lowercase(), n[a].to_ascii_uppercase());
    // The anchor byte may sit anywhere the whole needle still fits around it.
    let (first, last) = (a, h.len() - (n.len() - a));
    let mut from = first;
    while from <= last {
        let window = &h[from..=last];
        let found = if lo == up {
            memchr::memchr(lo, window)
        } else {
            memchr::memchr2(lo, up, window)
        };
        let Some(offset) = found else {
            return false;
        };
        let at = from + offset;
        let start = at - a;
        if h[start..start + n.len()]
            .iter()
            .zip(n)
            .all(|(x, y)| x.to_ascii_lowercase() == *y)
        {
            return true;
        }
        from = at + 1;
    }
    false
}

/// Case fold of one character. A non-ASCII character never folds to an ASCII one
/// (nor the reverse), which the log skip index relies on: the ASCII trigrams of a
/// needle can only be found in ASCII bytes of the text.
fn fold(c: char) -> char {
    if c.is_ascii() {
        return c.to_ascii_lowercase();
    }
    // Greek has a second lowercase sigma for word ends.
    if c == 'ς' {
        return 'σ';
    }
    let mut lower = c.to_lowercase();
    match (lower.next(), lower.next()) {
        (Some(l), None) if !l.is_ascii() => l,
        _ => c,
    }
}

/// Identifies how text is folded and split, so that an index built with other
/// rules is rebuilt: the version of the rules here, and of the Unicode tables
/// they follow.
pub(crate) const ANALYZER: u32 = {
    /// Bump when [`fold`] or the splitting into words changes.
    const RULES: u8 = 1;
    let (major, minor, patch) = char::UNICODE_VERSION;
    u32::from_le_bytes([RULES, major, minor, patch])
};

/// Folds a search needle the way the text it is compared with is folded.
/// `str::to_lowercase` differs for characters such as `İ` and the Kelvin sign.
pub fn fold_case(text: &str) -> String {
    text.chars().map(fold).collect()
}

/// Whether `words` occur in `text` in this order as whole words, with at most
/// `slop` other words between the first and the last. `words` must be folded and
/// `text` is folded here.
pub fn within(text: &str, words: &[String], slop: u32) -> bool {
    let folded = fold_case(text);
    let tokens: Vec<&str> = folded.split_whitespace().collect();
    let positions: Vec<Vec<u32>> = words
        .iter()
        .map(|w| {
            let found = tokens.iter().enumerate().filter(|(_, t)| *t == w);
            found.map(|(at, _)| at as u32).collect()
        })
        .collect();
    ordered_within(
        &positions.iter().map(Vec::as_slice).collect::<Vec<_>>(),
        slop,
    )
}

/// Whether one position can be taken from each ascending list, in increasing
/// order, spanning at most `slop` positions more than there are lists.
pub fn ordered_within(positions: &[&[u32]], slop: u32) -> bool {
    let Some((first, rest)) = positions.split_first() else {
        return false;
    };
    // The earliest next occurrence gives the narrowest span from each start.
    first.iter().any(|&start| {
        let end = rest.iter().try_fold(start, |last, list| {
            list.get(list.partition_point(|&p| p <= last)).copied()
        });
        end.is_some_and(|end| end - start <= slop.saturating_add(rest.len() as u32))
    })
}

/// The slow path for a needle with non-ASCII characters.
fn find_folded(haystack: &str, needle: &str) -> bool {
    // ASCII text cannot hold a non-ASCII needle.
    !haystack.is_ascii()
        && haystack.char_indices().any(|(at, _)| {
            let mut rest = haystack[at..].chars().map(fold);
            needle.chars().map(fold).all(|n| rest.next() == Some(n))
        })
}

/// A lowercase needle prepared for repeated case-insensitive substring tests, as
/// a scan makes one per row.
///
/// The test looks for the needle's least common byte (in both cases) with a
/// vectorised search and only compares the needle around the places it finds, so
/// the cost follows how often that byte occurs rather than the text length times
/// the needle length.
#[derive(Debug, Clone)]
pub struct CiNeedle {
    lower: String,
    /// Index in `lower` of the byte searched for; `None` when the needle is not
    /// ASCII and takes the folding search.
    anchor: Option<usize>,
}

impl CiNeedle {
    /// `needle_lower` must already be folded with [`fold_case`].
    pub fn new(needle_lower: &str) -> Self {
        let lower = needle_lower.to_owned();
        let anchor = lower.is_ascii().then(|| anchor_of(lower.as_bytes()));
        Self { lower, anchor }
    }

    /// Whether `haystack` contains the needle.
    pub fn is_in(&self, haystack: &str) -> bool {
        match self.anchor {
            Some(anchor) => find_ci(haystack.as_bytes(), self.lower.as_bytes(), anchor),
            None => find_folded(haystack, &self.lower),
        }
    }

    /// The lowercase needle.
    pub fn as_str(&self) -> &str {
        &self.lower
    }
}

/// Whether `haystack` contains `needle_lower`, ignoring case. `needle_lower`
/// must already be folded with [`fold_case`]. For many haystacks, build a [`CiNeedle`] once
/// instead.
pub fn contains_ci(haystack: &str, needle_lower: &str) -> bool {
    if needle_lower.is_ascii() {
        let n = needle_lower.as_bytes();
        find_ci(haystack.as_bytes(), n, anchor_of(n))
    } else {
        find_folded(haystack, needle_lower)
    }
}

#[cfg(test)]
mod tests {
    use super::{contains_ci, CiNeedle};

    #[test]
    fn agrees_with_lowercasing_both_sides() {
        let hays = [
            "",
            "a",
            "Request Completed",
            "TIMEOUT after 30s",
            "status=500 took 12ms",
            "aaaaab",
            "xxabcABCabc",
            "naïve café",
            "ends with needle",
        ];
        let needles = [
            "",
            "a",
            "request",
            "timeout",
            "status=500",
            "aab",
            "abc",
            "abcabc",
            "needle",
            "é",
            "zzz",
            "ab",
            "5",
            "longer than any haystack in this list",
        ];
        for h in hays {
            for n in needles {
                let want = h.to_lowercase().contains(&n.to_lowercase());
                assert_eq!(contains_ci(h, &n.to_lowercase()), want, "{h:?} / {n:?}");
            }
        }
    }

    #[test]
    fn a_folded_needle_finds_the_text_it_was_typed_from() {
        for text in ["İstanbul", "5 \u{212A}", "Überlauf", "ΟΔΟΣ", "STRASSE ẞ"] {
            assert!(contains_ci(text, &super::fold_case(text)), "{text:?}");
        }
    }

    #[test]
    fn folds_non_ascii_case_without_crossing_into_ascii() {
        for (hay, needle) in [
            ("disk Überlauf now", "überlauf"),
            ("CAFÉ closed", "café"),
            ("ΟΔΟΣ", "οδος"),
            ("οδος", &"ΟΔΟΣ".to_lowercase()),
        ] {
            assert!(contains_ci(hay, needle), "{hay:?} / {needle:?}");
            assert!(CiNeedle::new(needle).is_in(hay), "{hay:?} / {needle:?}");
        }
        // The Kelvin sign lowercases to ASCII `k`; folding it would let a match
        // hide from the trigram index.
        assert!(!contains_ci("5 \u{212A}", "k"));
        assert!(!contains_ci("uber", "über"));
    }

    /// A failure here means the rules changed: bump `ANALYZER`'s `RULES`.
    #[test]
    fn the_analyzer_rules_have_not_changed_under_their_version() {
        let sample = "AbC ǅǈ İK Σς ẞß ΐ Ⅻ \u{212A}\u{2003}x\u{a0}y";
        let words: Vec<String> = super::fold_case(sample)
            .split_whitespace()
            .map(String::from)
            .collect();
        assert_eq!(
            words,
            ["abc", "ǆǉ", "İk", "σσ", "ßß", "ΐ", "ⅻ", "\u{212A}", "x", "y"]
        );
    }
}
