pub mod post;

/// a line for each text: what is read out of it, a bar, and the text with its `\r`, `\t` and `\u{feff}`; `-` is nothing
pub struct Rows<'a>(pub &'a str);

impl Rows<'_> {
    /// names all that read otherwise, not the first alone
    #[track_caller]
    pub fn check(self, read: impl Fn(&str) -> String) {
        let wrong = self.0.lines().filter_map(|line| {
            let (want, text) = line.split_once(" | ").expect("a bar");
            let mut raw = text.to_owned();
            for (word, letter) in [("\\r", "\r"), ("\\t", "\t"), ("\\u{feff}", "\u{feff}")] {
                raw = raw.replace(word, letter);
            }
            let got = read(&raw);
            let got = if got.is_empty() { "-" } else { got.trim_end() };
            (got != want).then(|| format!("{got} | {text}\n    not {want}"))
        });
        let wrong = wrong.collect::<Vec<_>>();
        assert!(wrong.is_empty(), "\n{}", wrong.join("\n"));
    }
}
