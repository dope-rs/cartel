mod near;

#[derive(sqlite::Table)]
#[table("posts")]
pub struct Post {
    id: i64,
    text: String,
}

#[sqlite::queries]
impl Post {
    fn all() -> Vec<Post> {
        Self::select()
    }
}

#[sqlite::catalog(near::Post, Post)]
struct Posts;

#[test]
fn twins() {
    use dope_test::Dir;
    use sqlite::Config;
    let dir = Dir::new(env!("CARGO_TARGET_TMPDIR"), "twins");
    let staged = Config::from(dir.join("posts.db")).stage::<Posts>();
    assert_eq!(
        staged.err().expect("a wrong start").to_string(),
        "the program does not fit its database in 1 place
Post: posts.text may be NULL: say NOT NULL in the schema or Option in the model"
    );
}
