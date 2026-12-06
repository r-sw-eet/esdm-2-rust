//! Text rules shared by sort and search (proposals 0008 section 4 and 0009 section 2): the sort
//! copy, words, second spellings, the light German stemmer and the typo distance.
#![allow(dead_code, reason = "an app uses only the rules its model asks for")]

use unicode_general_category::{GeneralCategory, get_general_category};
use unicode_normalization::UnicodeNormalization;

/// A memo bounded by entry count: cleared as a whole when full, so it never grows past `limit`.
pub struct Memo<V> {
    limit: usize,
    entries: std::sync::Mutex<std::collections::HashMap<String, V>>,
}

impl<V: Clone> Memo<V> {
    pub fn new(limit: usize) -> Self {
        Self { limit, entries: std::sync::Mutex::default() }
    }

    pub fn get_or(&self, key: &str, make: impl FnOnce() -> V) -> V {
        let mut entries = self.entries.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(known) = entries.get(key) {
            return known.clone();
        }
        if entries.len() >= self.limit {
            entries.clear();
        }
        let value = make();
        entries.insert(key.to_owned(), value.clone());
        value
    }

    pub fn len(&self) -> usize {
        self.entries.lock().unwrap_or_else(|e| e.into_inner()).len()
    }
}

/// Sort copies kept: folding a text is the costly part of an order, and the same names recur.
pub const FOLDED_LIMIT: usize = 50_000;
static FOLDED: std::sync::LazyLock<Memo<String>> = std::sync::LazyLock::new(|| Memo::new(FOLDED_LIMIT));

fn is_letter(c: char) -> bool {
    matches!(
        get_general_category(c),
        GeneralCategory::UppercaseLetter
            | GeneralCategory::LowercaseLetter
            | GeneralCategory::TitlecaseLetter
            | GeneralCategory::ModifierLetter
            | GeneralCategory::OtherLetter
    )
}

fn is_digit(c: char) -> bool {
    get_general_category(c) == GeneralCategory::DecimalNumber
}

/// Steps 1 to 4 of the sort copy; `umlauts` false keeps `ä` for the mark removal (a second spelling).
fn pieces(text: &str, umlauts: bool) -> Vec<String> {
    let lower: String = text.nfc().collect::<String>().to_lowercase();
    let mut folded = String::with_capacity(lower.len());
    for c in lower.chars() {
        match c {
            'ä' if umlauts => folded.push_str("ae"),
            'ö' if umlauts => folded.push_str("oe"),
            'ü' if umlauts => folded.push_str("ue"),
            'ß' => folded.push_str("ss"),
            other => folded.push(other),
        }
    }
    let bare: String = folded.nfd().filter(|c| get_general_category(*c) != GeneralCategory::NonspacingMark).collect();
    bare.split(|c: char| !is_letter(c) && !is_digit(c)).filter(|w| !w.is_empty()).map(str::to_owned).collect()
}

/// The words of a text (0009 section 2): lower case, `ä` as `ae`, `ß` as `ss`, accents off, cut
/// at everything that is not a letter or a decimal digit.
pub fn words(text: &str) -> Vec<String> {
    pieces(text, true)
}

/// Each word with its second spelling (`ü` as `u`), when the word had `ä`, `ö` or `ü`.
pub fn words_with_second(text: &str) -> Vec<(String, Option<String>)> {
    let first = pieces(text, true);
    let second = pieces(text, false);
    if first.len() != second.len() {
        return first.into_iter().map(|w| (w, None)).collect();
    }
    first.into_iter().zip(second).map(|(w, s)| if w == s { (w, None) } else { (w, Some(s)) }).collect()
}

/// The sort copy (0008 section 4): the words, each digit run without leading zeros and with its
/// length in front as two digits, joined by one space.
pub fn sort_copy(text: &str) -> String {
    FOLDED.get_or(text, || words(text).iter().map(|w| encode_digits(w)).collect::<Vec<_>>().join(" "))
}

fn encode_digits(word: &str) -> String {
    let mut out = String::new();
    let mut run = String::new();
    let flush = |run: &mut String, out: &mut String| {
        if run.is_empty() {
            return;
        }
        let trimmed = run.trim_start_matches('0');
        let digits: Vec<char> = if trimmed.is_empty() { vec!['0'] } else { trimmed.chars().collect() };
        for chunk in digits.chunks(99) {
            out.push_str(&format!("{:02}", chunk.len()));
            out.extend(chunk);
        }
        run.clear();
    };
    for c in word.chars() {
        if is_digit(c) {
            run.push(c);
        } else {
            flush(&mut run, &mut out);
            out.push(c);
        }
    }
    flush(&mut run, &mut out);
    out
}

const SUFFIXES: [&str; 8] = ["ern", "em", "en", "er", "es", "e", "s", "n"];

/// The light German stemmer (0009 section 1): cuts the longest suffix that keeps `ue`, `ae` and
/// `oe` whole, only when at least 5 characters remain; a shorter suffix is never tried for length.
pub fn stem(word: &str) -> String {
    for suffix in SUFFIXES {
        let Some(rest) = word.strip_suffix(suffix) else { continue };
        if suffix.starts_with('e') && rest.ends_with(['a', 'o', 'u']) {
            continue;
        }
        return if rest.chars().count() >= 5 { rest } else { word }.to_owned();
    }
    word.to_owned()
}

/// The optimal string alignment distance (insert, delete, replace, or swap two neighbours), cut
/// off above `max`: anything further is `max + 1`.
pub fn osa_distance(a: &str, b: &str, max: usize) -> usize {
    let s: Vec<char> = a.chars().collect();
    let t: Vec<char> = b.chars().collect();
    if s.len().abs_diff(t.len()) > max {
        return max + 1;
    }
    // Three rolling rows instead of the whole matrix; a row whose best cell is past max ends it.
    let mut before = vec![0usize; t.len() + 1];
    let mut previous: Vec<usize> = (0..=t.len()).collect();
    let mut current = vec![0usize; t.len() + 1];
    for i in 1..=s.len() {
        current[0] = i;
        let mut best = i;
        for j in 1..=t.len() {
            let cost = usize::from(s[i - 1] != t[j - 1]);
            let mut d = (previous[j] + 1).min(current[j - 1] + 1).min(previous[j - 1] + cost);
            if i > 1 && j > 1 && s[i - 1] == t[j - 2] && s[i - 2] == t[j - 1] {
                d = d.min(before[j - 2] + 1);
            }
            current[j] = d;
            best = best.min(d);
        }
        if best > max {
            return max + 1;
        }
        std::mem::swap(&mut before, &mut previous);
        std::mem::swap(&mut previous, &mut current);
    }
    previous[t.len()].min(max + 1)
}

#[cfg(test)]
mod memo_tests {
    use super::*;

    #[test]
    fn the_memos_cap_and_clear() {
        assert_eq!(FOLDED_LIMIT, 50_000);
        let memo = Memo::new(3);
        for key in ["a", "b", "c"] {
            memo.get_or(key, || key.len());
        }
        assert_eq!(memo.len(), 3);
        let mut made = false;
        assert_eq!(memo.get_or("a", || { made = true; 9 }), 1, "a known key is not made again");
        assert!(!made);
        memo.get_or("d", || 1);
        assert_eq!(memo.len(), 1, "a full memo is cleared as a whole, then takes the new entry");
        assert_eq!(sort_copy("Straße 10"), sort_copy("Straße 10"));
        assert!(FOLDED.len() >= 1, "the sort copy goes through the memo");
    }
}
