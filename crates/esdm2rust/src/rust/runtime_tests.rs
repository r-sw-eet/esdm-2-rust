//! The runtime files the generator copies into apps, tested where they live.

#[path = "../../runtime/text.rs"]
mod text;

#[test]
fn sort_copies_follow_the_phone_book_table() {
    assert_eq!(text::sort_copy("Öhler Stahl"), "oehler stahl");
    assert_eq!(text::sort_copy("baco Metall"), "baco metall");
    assert_eq!(text::sort_copy("b & p Metall"), "b p metall");
    assert_eq!(text::sort_copy("10 Achsen"), "0210 achsen");
    // Leading zeros go, but one digit stays; a byte-order copy would put 007 before 5.
    assert_eq!(text::sort_copy("007"), "017");
    assert_eq!(text::sort_copy("0"), "010");
    assert_eq!(text::sort_copy("Müßig"), "muessig");
    assert_eq!(text::sort_copy("Café"), "cafe");
}

#[test]
fn names_sort_like_the_section_4_list() {
    let names = ["Zimmer", "Müller", "10 Achsen", "Öhler", "Bergmann", "baco", "Altrup", "Mueller", "2 Achsen"];
    let mut sorted = names.to_vec();
    sorted.sort_by(|a, b| text::sort_copy(a).cmp(&text::sort_copy(b)).then_with(|| a.as_bytes().cmp(b.as_bytes())));
    assert_eq!(sorted, ["2 Achsen", "10 Achsen", "Altrup", "baco", "Bergmann", "Mueller", "Müller", "Öhler", "Zimmer"]);
}

#[test]
fn a_decomposed_umlaut_is_the_same_word() {
    assert_eq!(text::words("Fra\u{308}sen"), ["fraesen"]);
    assert_eq!(text::words("GIESSEREI Gießerei"), ["giesserei", "giesserei"]);
    assert_eq!(text::words("5-Achs-Fräsen"), ["5", "achs", "fraesen"]);
    // C++ is the word c: the text never becomes a pattern.
    assert_eq!(text::words("C++"), ["c"]);
    assert!(text::words("++").is_empty());
}

#[test]
fn only_words_with_an_umlaut_get_a_second_spelling() {
    assert_eq!(
        text::words_with_second("Müller für Mueller Straße"),
        [
            ("mueller".to_owned(), Some("muller".to_owned())),
            ("fuer".to_owned(), Some("fur".to_owned())),
            ("mueller".to_owned(), None),
            ("strasse".to_owned(), None),
        ]
    );
}

/// The reference generator's outputs for the same inputs: a swap is one step (plain Levenshtein
/// says 2 for dron/dorn), and anything past `max` is `max + 1`.
#[test]
fn typo_distance_counts_a_swap_as_one_step_and_stops_past_max() {
    let table = [
        ("werkzueg", "werkzeug", 2, 1), ("dron", "dorn", 2, 1), ("giesserai", "giesserei", 2, 1), ("abc", "abc", 2, 0),
        ("ca", "abc", 2, 3), ("ca", "abc", 1, 2), ("ca", "abc", 3, 3), ("kitten", "sitting", 1, 2),
        ("kitten", "sitting", 2, 3), ("kitten", "sitting", 3, 3), ("", "abc", 1, 2), ("abc", "", 5, 3),
        ("fräsen", "fraesen", 2, 2), ("ab", "ba", 1, 1), ("abcdef", "badcfe", 2, 3), ("abcdef", "badcfe", 3, 3),
        ("müller", "mueller", 1, 2), ("schleifen", "schleifern", 1, 1), ("a", "b", 0, 1), ("same", "same", 0, 0),
    ];
    let wrong: Vec<_> = table.iter().filter(|(a, b, max, d)| text::osa_distance(a, b, *max) != *d).map(|(a, b, max, d)| (*a, *b, *max, *d, text::osa_distance(a, b, *max))).collect();
    assert!(wrong.is_empty(), "(a, b, max, expected, got): {wrong:?}");
}

/// The reference generator's own cases, then words whose outputs it gave for this table.
#[test]
fn the_light_stemmer_cuts_the_longest_suffix_once_or_nothing() {
    let table = [
        ("werkzeugen", "werkzeug"), ("drehen", "drehen"), ("fraesen", "fraes"), ("blaues", "blaue"),
        ("werkzeug", "werkzeug"), ("schleifern", "schleif"), ("hallen", "hallen"), ("boden", "boden"),
        ("statue", "statue"), ("bewerkzeugen", "bewerkzeug"), ("hauses", "hauses"), ("kindern", "kindern"),
        ("frauen", "fraue"), ("messer", "messer"), ("bohrens", "bohren"), ("gussteile", "gussteil"),
        ("lagern", "lagern"), ("pumpen", "pumpen"), ("maschinen", "maschin"), ("fraeser", "fraes"),
        ("dreher", "dreher"), ("ae", "ae"), ("", ""), ("straßen", "straß"), ("güter", "güter"),
        ("mühlen", "mühlen"), ("blauem", "blauem"), ("schrauben", "schraub"), ("schuhe", "schuh"),
        ("bauern", "bauer"), ("metalls", "metall"), ("oe", "oe"),
    ];
    let wrong: Vec<_> = table.iter().filter(|(word, stem)| text::stem(word) != *stem).map(|(word, stem)| (*word, *stem, text::stem(word))).collect();
    assert!(wrong.is_empty(), "(word, expected, got): {wrong:?}");
}
