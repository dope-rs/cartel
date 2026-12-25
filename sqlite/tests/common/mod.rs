pub mod near;
pub mod shop;

/// a folder that goes with the test, and a file in it
pub(crate) fn file(tag: &str) -> (dope_test::Dir, sqlite::Config) {
    let dir = dope_test::Dir::new(env!("CARGO_TARGET_TMPDIR"), tag);
    let config = sqlite::Config::from(dir.join("x.db"));
    (dir, config)
}
