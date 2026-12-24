use cartel_core::url;

#[test]
fn whole() -> Result<(), url::Error> {
    use cartel_core::url::Url;
    use std::num::NonZeroU16;
    const PORT: NonZeroU16 = NonZeroU16::MIN;
    fn read(text: &str) -> Result<Url<'_>, url::Error> {
        Url::parse(text, &["db"], PORT)
    }
    for (raw, peer) in [
        ("db://[::1]/", "[::1]:1"),
        ("db://[::1]:65535", "[::1]:65535"),
        ("db://1.2.3.4", "1.2.3.4:1"),
        ("db://u:p@a.b:7/x", "a.b:7"),
    ] {
        assert_eq!(read(raw)?.peer.to_string(), peer, "{raw}");
    }
    let parts = read("DB://host/π%CF%80x?&&next=a/b?c=&&flag&")?;
    assert_eq!(Url::text(parts.path, "path")?, "ππx");
    assert!(parts.options().eq([("next", "a/b?c="), ("flag", "")]));
    assert_eq!(Url::decode("π%ff", "user")?, b"\xcf\x80\xff");
    assert_eq!(Url::text("%ff", "user"), Err(url::Error::Utf8("user")));
    assert_eq!(Url::decode("a%2", "user"), Err(url::Error::Escape("user")));
    assert_eq!(
        read("db://a/b/c#d").err().expect("a fragment"),
        url::Error::Fragment
    );
    for raw in [
        "db://",
        "db://:123",
        "db://[::1]:0",
        "db://[::1",
        "db://[::1.2.3.4.5]",
        "db://a:65536",
        "db://a:",
        "db://aé",
    ] {
        use dope_dns::invalid::Target;
        let Err(url::Error::Address(cause)) = read(raw) else {
            panic!("{raw}")
        };
        assert_ne!(cause, Target::Missing, "{raw}");
    }
    Ok(())
}
