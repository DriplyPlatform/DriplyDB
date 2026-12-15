//! Turning text into the words a keyword index stores and a query looks up.
//!
//! The same function is used for documents and for queries, by the built-in keyword
//! index, by Tantivy (registered as the tokenizer [`TOKENIZER`]) and by
//! [`crate::HashEmbedder`], so a word is always cut and spelled the same way on both
//! sides.
//!
//! Steps:
//!
//! 1. Word boundaries from the Unicode rules (UAX #29, ICU4X, pure Rust). Thai, Lao,
//!    Khmer and Burmese write words without spaces; for them ICU4X uses a dictionary.
//!    So `กฎหมายแรงงาน` becomes `กฎหมาย` + `แรงงาน`.
//! 2. Each piece is split again at anything that is not a letter, digit or combining
//!    mark (dots, hyphens, apostrophes), as the first version of this crate did.
//! 3. Lower case. Thai digits (๐-๙) and full-width digits become 0-9, so `๒๕๖๗`
//!    and `2567` are the same word.
//! 4. Words longer than [`MAX_WORD_CHARS`] characters are left out.
//!
//! Measured alternatives (`docs/bench/thai-keyword-recall.md`): ICU4X's LSTM model
//! instead of the dictionary, overlapping pairs of Thai characters instead of words,
//! and dictionary words plus pairs. On a small hand-made set of Thai legal and
//! government texts the dictionary alone found every relevant document in the top 5
//! and put a relevant one first most often, so it is what the index uses. The others
//! stay available through [`analyze_with`] for measuring.

use icu_segmenter::options::WordBreakInvariantOptions;
use icu_segmenter::{WordSegmenter, WordSegmenterBorrowed};
use std::sync::LazyLock;

/// Name under which [`analyze`] is registered with Tantivy.
pub const TOKENIZER: &str = "driply_v2";
/// Words longer than this many characters are not indexed.
pub const MAX_WORD_CHARS: usize = 40;
/// Prefix of the character-pair words (measuring only, see [`Segmentation`]). A private-use character, so it
/// never occurs in real text and a pair can never equal a real word.
pub const BIGRAM_MARK: char = '\u{F8FF}';

/// How Thai (and other scripts without spaces) is cut into words. Only for measuring
/// the alternatives; the index always uses [`Segmentation::Dictionary`].
#[doc(hidden)]
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Segmentation {
    /// The first version: runs of letters and digits. A Thai sentence is one word.
    Runs,
    /// ICU4X dictionary (the default).
    Dictionary,
    /// ICU4X LSTM model.
    Lstm,
    /// Overlapping pairs of Thai characters only.
    PairsOnly,
    /// Dictionary words plus pairs.
    DictionaryAndPairs,
}

/// One word, with the byte range of the text it came from.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Token {
    pub text: String,
    pub start: usize,
    pub end: usize,
}

static DICTIONARY: LazyLock<WordSegmenterBorrowed<'static>> =
    LazyLock::new(|| WordSegmenter::new_dictionary(WordBreakInvariantOptions::default()));
static LSTM: LazyLock<WordSegmenterBorrowed<'static>> =
    LazyLock::new(|| WordSegmenter::new_lstm(WordBreakInvariantOptions::default()));

fn is_thai(c: char) -> bool {
    ('\u{0E00}'..='\u{0E7F}').contains(&c)
}

/// Thai vowel signs and tone marks written above or below a consonant. Some are not
/// "alphabetic" in Unicode's sense but are part of the word.
fn is_mark(c: char) -> bool {
    matches!(c, '\u{0E31}' | '\u{0E34}'..='\u{0E3A}' | '\u{0E47}'..='\u{0E4E}' | '\u{0300}'..='\u{036F}')
}

fn is_word_char(c: char) -> bool {
    c.is_alphanumeric() || is_mark(c)
}

fn normalise(word: &str) -> String {
    let mut out = String::with_capacity(word.len());
    for c in word.chars() {
        match c {
            '\u{0E50}'..='\u{0E59}' => out.push(char::from(b'0' + (c as u32 - 0x0E50) as u8)),
            '\u{FF10}'..='\u{FF19}' => out.push(char::from(b'0' + (c as u32 - 0xFF10) as u8)),
            _ => out.extend(c.to_lowercase()),
        }
    }
    out
}

/// Split `text[start..end]` at non-word characters and push the normalised pieces.
fn push_pieces(text: &str, start: usize, end: usize, words: bool, pairs: bool, out: &mut Vec<Token>) {
    let piece = &text[start..end];
    let mut from: Option<usize> = None;
    let flush = |s: usize, e: usize, out: &mut Vec<Token>| {
        let raw = &text[s..e];
        let n = raw.chars().count();
        if words && n <= MAX_WORD_CHARS {
            out.push(Token { text: normalise(raw), start: s, end: e });
        }
        if pairs {
            let chars: Vec<(usize, char)> = raw.char_indices().collect();
            // Pairs of base characters: a mark stays attached to the character before it,
            // so a pair never starts with a tone mark.
            let bases: Vec<usize> = (0..chars.len()).filter(|&i| !is_mark(chars[i].1)).collect();
            for w in bases.windows(2) {
                let (a, b) = (w[0], w[1]);
                if !is_thai(chars[a].1) || !is_thai(chars[b].1) {
                    continue;
                }
                let stop = bases.iter().find(|&&i| i > b).map_or(raw.len(), |&i| chars[i].0);
                let mut t = String::new();
                t.push(BIGRAM_MARK);
                t.push_str(&normalise(&raw[chars[a].0..stop]));
                out.push(Token { text: t, start: s + chars[a].0, end: s + stop });
            }
        }
    };
    for (i, c) in piece.char_indices() {
        match (is_word_char(c), from) {
            (true, None) => from = Some(i),
            (false, Some(f)) => {
                flush(start + f, start + i, out);
                from = None;
            }
            _ => {}
        }
    }
    if let Some(f) = from {
        flush(start + f, end, out);
    }
}

/// The words of `text`, in order, with byte offsets. See the module documentation.
pub fn analyze(text: &str) -> Vec<Token> {
    analyze_with(text, Segmentation::Dictionary)
}

#[doc(hidden)]
pub fn analyze_with(text: &str, mode: Segmentation) -> Vec<Token> {
    let mut out = Vec::new();
    let segmenter = match mode {
        Segmentation::Runs => {
            push_pieces(text, 0, text.len(), true, false, &mut out);
            return out;
        }
        Segmentation::PairsOnly => {
            // Non-Thai words as before; Thai runs as pairs only.
            let mut runs = Vec::new();
            push_pieces(text, 0, text.len(), true, false, &mut runs);
            for t in runs {
                if t.text.chars().any(is_thai) {
                    push_pieces(text, t.start, t.end, false, true, &mut out);
                    // A single Thai character has no pair: keep it as a word.
                    if text[t.start..t.end].chars().filter(|c| !is_mark(*c)).count() == 1 {
                        out.push(t);
                    }
                } else {
                    out.push(t);
                }
            }
            return out;
        }
        Segmentation::Dictionary | Segmentation::DictionaryAndPairs => *DICTIONARY,
        Segmentation::Lstm => *LSTM,
    };
    let pairs = mode == Segmentation::DictionaryAndPairs;
    let mut last = 0;
    for boundary in segmenter.segment_str(text) {
        if boundary > last {
            let seg = &text[last..boundary];
            if seg.chars().any(is_word_char) {
                push_pieces(text, last, boundary, true, false, &mut out);
            }
        }
        last = boundary;
    }
    if pairs {
        // Pairs come from whole runs of Thai, across the dictionary's cuts, so that a
        // word the dictionary cut differently still shares its pairs.
        let mut runs = Vec::new();
        push_pieces(text, 0, text.len(), true, false, &mut runs);
        for t in runs.into_iter().filter(|t| t.text.chars().any(is_thai)) {
            push_pieces(text, t.start, t.end, false, true, &mut out);
        }
    }
    out
}

/// The words of `text`, without offsets. What the keyword indexes store and look up.
pub fn tokenize(text: &str) -> impl Iterator<Item = String> {
    analyze(text).into_iter().map(|t| t.text)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn words(text: &str, mode: Segmentation) -> Vec<String> {
        analyze_with(text, mode).into_iter().map(|t| t.text).filter(|t| !t.starts_with(BIGRAM_MARK)).collect()
    }

    #[test]
    fn latin_text_is_cut_as_before() {
        assert_eq!(
            words("Hello, World! it's e-mail 3.14 ÉCOLE", Segmentation::Dictionary),
            ["hello", "world", "it", "s", "e", "mail", "3", "14", "école"]
        );
        assert_eq!(
            words("Hello, World! it's e-mail 3.14 ÉCOLE", Segmentation::Dictionary),
            words("Hello, World! it's e-mail 3.14 ÉCOLE", Segmentation::Runs)
        );
        let long = "a".repeat(MAX_WORD_CHARS + 1);
        assert_eq!(words(&format!("{long} short"), Segmentation::Dictionary), ["short"]);
    }

    #[test]
    fn thai_is_cut_into_words_and_tone_marks_stay_inside_them() {
        let w = words("พระราชบัญญัติคุ้มครองแรงงาน", Segmentation::Dictionary);
        assert!(w.len() >= 3, "{w:?}");
        assert!(w.contains(&"คุ้มครอง".to_string()), "{w:?}");
        assert!(w.contains(&"แรงงาน".to_string()), "{w:?}");
        // The old way: tone marks are not letters, so the word was broken at them.
        let old = words("คุ้มครอง", Segmentation::Runs);
        assert_eq!(old, ["คุ้มครอง"], "marks are word characters now");
    }

    #[test]
    fn thai_digits_are_arabic_digits() {
        assert_eq!(words("พ.ศ. ๒๕๖๗", Segmentation::Dictionary).last().unwrap(), "2567");
        assert_eq!(words("มาตรา ๑๒", Segmentation::Dictionary), words("มาตรา 12", Segmentation::Dictionary));
        assert_eq!(words("１２３", Segmentation::Dictionary), ["123"]);
    }

    #[test]
    fn mixed_thai_and_english_split_at_the_script_change() {
        let w = words("ระบบISO 27001และPDPA", Segmentation::Dictionary);
        assert!(w.contains(&"iso".to_string()) && w.contains(&"27001".to_string()), "{w:?}");
        assert!(w.contains(&"pdpa".to_string()) && w.contains(&"ระบบ".to_string()), "{w:?}");
    }

    #[test]
    fn pairs_cover_thai_and_never_look_like_words() {
        let all = analyze_with("ภาษี VAT", Segmentation::DictionaryAndPairs);
        let pairs: Vec<&str> = all.iter().map(|t| t.text.as_str()).filter(|t| t.starts_with(BIGRAM_MARK)).collect();
        // ภา and าษี: the vowel sign above ษ stays with it, so there is no pair of its own.
        assert_eq!(pairs.len(), 2, "{pairs:?}");
        assert!(pairs.iter().all(|p| p.chars().nth(1).is_some_and(is_thai)));
        assert!(all.iter().any(|t| t.text == "vat"));
        for t in &all {
            let _ = &"ภาษี VAT"[t.start..t.end]; // offsets are on character boundaries
        }
    }

    #[test]
    fn nothing_panics_on_odd_input() {
        for s in ["", " ", "\u{0E48}\u{0E48}", "ก", "\u{F8FF}ab", "a\u{0301}b", "ไทย\u{0000}x", "๐"] {
            for mode in [
                Segmentation::Runs,
                Segmentation::Dictionary,
                Segmentation::Lstm,
                Segmentation::PairsOnly,
                Segmentation::DictionaryAndPairs,
            ] {
                for t in analyze_with(s, mode) {
                    assert!(!t.text.is_empty());
                    let _ = &s[t.start..t.end];
                }
            }
        }
    }
}
