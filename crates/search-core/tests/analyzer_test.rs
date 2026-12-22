use std::collections::HashSet;

use search_core::{
    is_english_stopword, normalize_scientific_stem, tokenize, ENGLISH_STOPWORDS,
    ENGLISH_STOPWORD_COUNT, TECH_TOKENS,
};

#[test]
fn scientific_analyzer_table_and_ascii_unicode_parity() {
    let cases: &[(&str, &[&str])] = &[
        // Math expressions must NOT produce bogus tech tokens or bypass stopword filtering
        ("x+y n+1 a+b", &["x", "y", "n", "1", "b"]),
        // Whitelisted tech tokens preserved ONLY at non-alphanumeric word boundaries
        ("C++, (C#) F#/g++", &["c++", "c#", "f#", "g++"]),
        // Non-boundary suffixes split normally (`c++11` -> `["c", "11"]`)
        ("c++11 C++20 f#9", &["c", "11", "c", "20", "f", "9"]),
        // Extra symbols / non-whitelisted bases are rejected cleanly
        ("C+++ a++", &["c"]),
        // Compound hyphen/underscore tokens emit compound + normalized sub-tokens
        (
            "COVID-19 quark-antiquark quantum_field",
            &[
                "covid-19",
                "covid",
                "19",
                "quark-antiquark",
                "quark",
                "antiquark",
                "quantum_field",
                "quantum",
                "field",
            ],
        ),
        // Unified `-y -> -i` and `-ies -> -i` stemming parity
        (
            "energy energies theory theories property properties",
            &["energi", "energi", "theori", "theori", "properti", "properti"],
        ),
        // Porter Step 1b double-consonant `l/s/z` exclusion (US vs UK spelling documented)
        (
            "modeling modeled modelling modelled falling passing",
            &["model", "model", "modell", "modell", "fall", "pass"],
        ),
        // Plurals and preserved short `-s` nouns
        (
            "graphs subprocesses boxes classes gas bus",
            &["graph", "subprocess", "box", "class", "gas", "bus"],
        ),
        // Pure stopwords produce empty output
        ("the and which between a", &[]),
    ];

    for &(input, expected) in cases {
        let ascii_tokens = tokenize(input);
        assert_eq!(
            ascii_tokens, expected,
            "ASCII fast-path mismatch for input '{input}'"
        );

        // Append Korean character to force the Unicode `char_indices` fallback path
        let unicode_input = format!("{input} 가");
        let unicode_tokens = tokenize(&unicode_input);
        let mut expected_unicode: Vec<&str> = expected.to_vec();
        expected_unicode.push("가");
        assert_eq!(
            unicode_tokens, expected_unicode,
            "Unicode path parity mismatch for input '{unicode_input}'"
        );
    }
}

#[test]
fn normalize_scientific_stem_matches_tokenizer_and_stopwords_invariants_hold() {
    assert_eq!(normalize_scientific_stem("energy").as_ref(), "energi");
    assert_eq!(tokenize("energy"), vec!["energi"]);
    assert_eq!(normalize_scientific_stem("theory").as_ref(), "theori");
    assert_eq!(normalize_scientific_stem("한글").as_ref(), "한글");
    assert_eq!(normalize_scientific_stem("gas").as_ref(), "gas");

    assert_eq!(ENGLISH_STOPWORDS.len(), ENGLISH_STOPWORD_COUNT);
    assert_eq!(ENGLISH_STOPWORD_COUNT, 73);
    let unique: HashSet<&str> = ENGLISH_STOPWORDS.iter().copied().collect();
    assert_eq!(unique.len(), ENGLISH_STOPWORDS.len(), "stopwords must be unique");

    let mut sorted = ENGLISH_STOPWORDS.to_vec();
    sorted.sort_unstable();
    assert_eq!(sorted.as_slice(), ENGLISH_STOPWORDS, "stopwords list must stay sorted");

    for &word in ENGLISH_STOPWORDS {
        assert!(
            is_english_stopword(word),
            "stopword '{word}' missing from compiler-checked match"
        );
    }
    assert!(!is_english_stopword("quantum"));
    assert_eq!(TECH_TOKENS, &["c++", "c#", "f#", "g++"]);

    // Non-ASCII word boundaries for TECH_TOKENS (Hangul letters are alphanumeric)
    assert_eq!(tokenize("C++가 C#한"), vec!["c", "가", "c", "한"]);
    assert_eq!(tokenize("C++ 가 C# 한"), vec!["c++", "가", "c#", "한"]);

    // Non-ASCII uppercase (U+212A Kelvin sign) whose lowercase is ASCII routes through push_ascii_word
    assert_eq!(tokenize("\u{212A}ernels"), tokenize("kernels"));
    assert_eq!(tokenize("\u{212A}ernels"), vec!["kernel"]);

    // Long ASCII token (> 64 bytes) exercises push_ascii_word heap fallback path
    let long_token = "a".repeat(70);
    assert_eq!(tokenize(&long_token), vec![long_token]);
}
