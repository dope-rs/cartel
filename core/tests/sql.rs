//! one reader of SQL for both databases

pub mod common;

use cartel_core::sql;

/// the letters of those that hold
fn letters(marks: &[(char, bool)]) -> String {
    let marks = marks.iter().filter(|(_, holds)| *holds);
    marks.map(|(letter, _)| *letter).collect()
}

/// w(rites) q(uery) c(ounted) e(mpty) t(ransaction) b(egin) p(oint) o(ptional) m(any) (pai)r (cal)l, how many arguments
fn marks<const LITE: bool>(text: &str) -> String {
    let words = sql::Words::<LITE>(text);
    let verb = words.verb();
    let says = |word| verb.refusal().is_some_and(|why| why.contains(word));
    let marks = letters(&[
        ('w', verb.is_write()),
        ('q', verb.is_query()),
        ('c', verb.is_counted()),
        ('e', verb.is_empty()),
        ('t', verb.is_control()),
        ('b', says("tx.commit()")),
        ('p', says("point.release()")),
        ('o', words.is_optional()),
        ('m', words.is_many()),
        ('r', words.has_pair("skip LIMIT", "LOCKED 1")),
        ('l', words.has_call("replace f")),
    ]);
    match words.args() {
        0 => marks,
        most => format!("{marks}{most}"),
    }
}

/// what only PostgreSQL asks: s(ession) (loc)k(ed) n(ested), g(lobal) is a setting that stays, (an)y of two words
fn all(text: &str) -> String {
    let words = sql::Words::<false>(text);
    let more = letters(&[
        ('s', words.verb().is_session()),
        ('k', words.is_locked()),
        ('n', words.is_nested()),
        ('g', !words.is_local()),
        ('y', words.has_any("hold NOTHING")),
    ]);
    marks::<false>(text) + &more
}

#[test]
fn words() {
    common::Rows(include_str!("sql/words.txt")).check(all);
    common::Rows(include_str!("sql/lite.txt")).check(marks::<true>);
}

/// the table that a text writes, how many rows it reaches, and the columns that it holds to one argument, or to none (0)
fn plain(text: &str) -> String {
    use cartel_core::sql::Plain;
    let Some(plain) = Plain::read(text, "generate_series unnest") else {
        return "-".into();
    };
    let names = plain
        .names()
        .iter()
        .map(|(name, at)| format!(" {name}={at}"));
    format!(
        "{} {:?}{}",
        plain.table,
        plain.reach,
        names.collect::<String>()
    )
}

#[test]
fn writes() {
    common::Rows(include_str!("sql/writes.txt")).check(plain);
}

/// what a text calls, `!` for a name that says whose it is, `+` for one that is known
fn called(text: &str) -> String {
    let mut called = sql::Words::<false>(text).called();
    let mut said = String::new();
    while let Some(call) = called.next("on set values") {
        said += call.text;
        for (letter, holds) in [
            ('!', call.is_fixed()),
            ('+', call.is_known("abs\nclose\nlower\nlowest\nupper\n")),
        ] {
            said.extend(holds.then_some(letter));
        }
        said += " ";
    }
    said
}

#[test]
fn calls() {
    common::Rows(include_str!("sql/calls.txt")).check(called);
}

#[test]
fn slots() {
    let text = b"SELECT '$1''$2', \"$2\", [$3], `$4`, $12 /* $5 */ -- $6\n, $1";
    assert_eq!(
        &sql::Words::slots(text),
        b"SELECT '$1''$2', \"$2\", [$3], `$4`, ?12 /* $5 */ -- $6\n, ?1"
    );
}

/// the columns of a model behind any prefix: by their names, by aliases, by their places
#[test]
fn names() {
    use cartel_core::sql::{Invalid, Names};
    use o3::data::bytes::text::Size;
    use std::num::NonZeroUsize;
    let id = ("", &["π"][..]);
    let rating = ("rating_", &["score", "count"][..]);
    let columns = Names::new([id, rating, id], &["attempt"]).expect("columns");
    const PLAIN: &str = "q.\"π\",q.\"rating_score\",q.\"rating_count\",q.\"π\"";
    const ALIASES: &str = "q.f0,q.f1_f0,q.f1_f1,q.f2";
    let sizes = [columns.size::<false>("q."), columns.size::<true>("q.")];
    assert_eq!(sizes, [Ok(PLAIN.len()), Ok(ALIASES.len())]);
    let plain = columns.join::<{ PLAIN.len() }, false>("q.");
    assert_eq!(plain.expect("plain").literal(), PLAIN);
    let aliases = columns.join::<{ ALIASES.len() }, true>("q.");
    assert_eq!(aliases.expect("aliases").literal(), ALIASES);
    let short = columns.join::<1, false>("q.");
    assert!(matches!(short, Err(Size::Mismatch(_))));
    const DIGITS: &str = "f0,f1,f2,f3,f4,f5,f6,f7,f8,f9,f10_f0,f10_f1,f10_f2,f10_f3,f10_f4,f10_f5,f10_f6,f10_f7,f10_f8,f10_f9,f10_f10";
    let mut many = [("", &["a"][..]); 11];
    many[10] = (
        "b_",
        &["a", "b", "c", "d", "e", "f", "g", "h", "i", "j", "k"],
    );
    let many = Names::new(many, &[]).expect("columns");
    assert_eq!(many.size::<true>(""), Ok(DIGITS.len()));
    let digits = many.join::<{ DIGITS.len() }, true>("");
    assert_eq!(digits.expect("digits").literal(), DIGITS);
    let last = columns.start::<2>();
    let place = Names::ordinal::<1>(&[columns.width()], last, 3).expect("a place");
    assert_eq!((last.get(), place.as_str()), (4, "11"));
    let none = Names::ordinal::<1>(&[NonZeroUsize::MAX], last, 0);
    assert!(none.is_err());
    assert!(matches!(Names::new([], &[]), Err(Invalid::Width(0))));
    let (flat, short) = (("", &["rating_score"][..]), ("rat", &["ing_count"][..]));
    for (pair, stored, at) in [
        ([id, rating], &["rating_count"][..], (1, 1)),
        ([flat, rating], &[], (1, 0)),
        ([rating, flat], &[], (0, 0)),
        ([rating, short], &[], (1, 0)),
        ([short, rating], &[], (1, 1)),
        ([id, ("r", &["s", "x", "x", "s"])], &[], (1, 2)),
    ] {
        assert!(matches!(
            Names::new(pair, stored),
            Err(Invalid::Repeat { field, column }) if (field, column) == at
        ));
    }
}

/// two trees of columns are one if leaf stands beside leaf and what may be missing whole beside such
#[test]
fn trees() {
    use cartel_core::sql::{Column, Mark};

    const fn leaf(leaf: u8) -> Column<u8> {
        Column::Value { leaf, null: false }
    }

    const fn group(items: &'static [Column<u8>]) -> Column<u8> {
        Column::Group { items, null: false }
    }

    fn is_same(one: &Column<u8>, two: &Column<u8>) -> bool {
        let mut at = 0;
        loop {
            use cartel_core::sql::Pair;
            match one.pair(two, at) {
                Pair::End => return true,
                Pair::Leaves(a, b) if a == b => {}
                Pair::Same => {}
                Pair::Leaves(..) | Pair::Apart => return false,
            }
            at += 1;
        }
    }

    const PAIR: Column<u8> = group(&[leaf(1), leaf(2)]);
    const WHOLE: Column<u8> = group(&[leaf(0), PAIR.optional()]);
    const BOTH: Column<u8> = group(&[PAIR.optional(), PAIR.optional()]);
    const NESTED: Column<u8> = group(&[leaf(0), group(&[leaf(1), group(&[leaf(2)])]).optional()]);
    const SINGLE: Column<u8> = group(&[PAIR.optional(), group(&[PAIR.optional()])]);
    assert!(is_same(&WHOLE, &NESTED) && is_same(&BOTH, &SINGLE));
    const FLAT: Column<u8> = group(&[leaf(0), leaf(1).optional(), leaf(2).optional()]);
    const INNER: Column<u8> = group(&[leaf(0), group(&[leaf(1).optional(), leaf(2).optional()])]);
    const HALF: Column<u8> = group(&[leaf(0), group(&[leaf(1), leaf(2).optional()]).optional()]);
    const OTHER: Column<u8> = group(&[leaf(0), group(&[leaf(1), leaf(3)]).optional()]);
    const FOUR: Column<u8> = group(&[leaf(1), leaf(2), leaf(1), leaf(2)]).optional();
    const THREE: Column<u8> = group(&[leaf(1), leaf(2), leaf(3)]).optional();
    const LAST: Column<u8> = group(&[PAIR.optional(), leaf(3)]);
    for other in [FLAT, INNER, HALF, OTHER, BOTH] {
        assert!(!is_same(&WHOLE, &other), "{other:?}");
    }
    for other in [BOTH.optional(), FOUR] {
        assert!(!is_same(&BOTH, &other), "{other:?}");
    }
    assert!(!is_same(&THREE, &LAST));
    assert!(is_same(&Column::NONE, &group(&[])) && !is_same(&Column::NONE, &PAIR));
    assert!(matches!(WHOLE.mark(1), Ok(Mark::Whole(2))));
    assert!(matches!(WHOLE.mark(2), Ok(Mark::Leaf(1, false))));
    assert_eq!(WHOLE.count(), 3);
}

/// a reason that is too long loses letters of its first part, whole ones, and nothing behind it
#[test]
fn told() {
    use cartel_core::sql::Told;
    use std::panic::catch_unwind;
    let long = "€".repeat(108);
    // room for 103 of its letters to the last byte, or with two bytes more
    for rest in [" is unknown", " is wrong"] {
        let (one, two) = rest.split_at(3);
        let why = Told::of(&[&long, one, two]);
        assert_eq!(why.text(), "€".repeat(103) + rest);
    }
    Told::check(None);
    assert!(catch_unwind(|| Told::check(Some(Told::of(&["a", "b"])))).is_err());
}

#[test]
fn settle() {
    use cartel_core::sql::Failure;
    type End = Failure<u8, u8>;
    assert!(matches!(End::settle(Ok(3), Ok(())), Ok(3)));
    let late = End::settle(Ok(3), Err(1));
    assert!(matches!(late, Err(Failure::Finish(1))));
    let step = End::settle::<()>(Err(2), Ok(()));
    assert!(matches!(step, Err(Failure::Step(2))));
    let both = End::settle::<()>(Err(2), Err(1));
    assert!(matches!(
        both,
        Err(Failure::Both {
            cause: 2,
            finish: 1
        })
    ));
}
