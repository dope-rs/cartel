/// names all queries whose text is not the line of that name in `want`
#[track_caller]
pub(crate) fn check(all: &[(&str, &str)], want: &str) {
    let all = all.iter().map(|(name, sql)| format!("{name}: {sql}"));
    let (all, want) = (all.collect::<Vec<_>>(), want.lines().collect::<Vec<_>>());
    let wrong = all.iter().filter(|line| !want.contains(&line.as_str()));
    let wrong = wrong.map(String::as_str).collect::<Vec<_>>();
    assert!(wrong.is_empty(), "\n{}", wrong.join("\n"));
    assert_eq!(all.len(), want.len(), "a line without a query");
}
