//! which texts are no query here, whatever their author says of the functions that they call

/// why a text is refused, up to its first comma or colon
fn why(sql: &str, calls: Option<pg::Calls>, is_many: bool) -> String {
    use pg::Stmt;
    match Stmt::refusal(sql, calls, is_many) {
        Some(told) => {
            let text = told.text();
            let end = text.find([':', ',']).unwrap_or(text.len());
            text[..end].into()
        }
        None => "-".into(),
    }
}

/// what is told without a word, below `#[read]`, below `#[write]`, and where no row is taken
#[test]
fn texts() {
    let wrong = include_str!("raw.txt").lines().filter_map(|line| {
        let (sql, want) = line.split_once(" | ").expect("two parts");
        let told = [
            why(sql, None, true),
            why(sql, Some(pg::Calls::Read), true),
            why(sql, Some(pg::Calls::Write), true),
            why(sql, None, false),
        ];
        let is_one = told.iter().all(|why| *why == told[0]);
        let told = if is_one {
            told[0].clone()
        } else {
            told.join(" | ")
        };
        (told != want).then(|| format!("{sql} | {told}"))
    });
    let wrong = wrong.collect::<Vec<_>>();
    assert!(wrong.is_empty(), "\n{}", wrong.join("\n"));
}
