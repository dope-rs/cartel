//! the address of a database, taken apart

pub mod common;

#[test]
fn parts() {
    use crate::common::Rows;
    let read = |text: &str| {
        use std::num::NonZeroU16;
        let url = match cartel_core::url::Url::parse(text, &["db"], NonZeroU16::MIN) {
            Ok(url) => url,
            Err(why) => return why.to_string(),
        };
        let options = url.options().map(|(key, value)| format!(" {key}={value}"));
        let options = options.collect::<String>();
        let (peer, user, path) = (url.peer, url.user, url.path);
        let password = url.password.unwrap_or("none");
        format!("{peer} {user} {password} {path}{options}")
    };
    Rows(include_str!("url.txt")).check(read);
}

#[test]
fn letters() {
    use cartel_core::url::Error;
    let bytes = cartel_core::url::Url::decode("π%ff", "user");
    assert_eq!(bytes, Ok(b"\xcf\x80\xff".into()));
    let text = |part| cartel_core::url::Url::text(part, "path");
    assert_eq!(text("π%CF%80x"), Ok("ππx".into()));
    for (why, want) in [
        (text("%ff").err(), "the path in the URL is not UTF-8"),
        (
            text("a%2").err(),
            "the path in the URL has a % without two digits",
        ),
        (Some(Error::Option(0)), "option 1 of the URL is unknown"),
    ] {
        assert_eq!(why.expect("a refusal").to_string(), want);
    }
}
