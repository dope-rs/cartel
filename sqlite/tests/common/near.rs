/// a model that has its name and its text from another one
#[derive(sqlite::Table)]
#[table("posts")]
pub struct Post {
    id: i64,
    text: Option<String>,
}

#[sqlite::queries(user_version = 1, migrations = &[(0, &[
    "CREATE TABLE posts(id INTEGER PRIMARY KEY,text TEXT)"
])])]
impl Post {
    fn all() -> Vec<Post> {
        Self::select()
    }
}
