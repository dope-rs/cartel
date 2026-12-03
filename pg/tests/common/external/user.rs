cartel_pg::pg_database! {
    #[table("cartel_pg_users")]
    #[derive(PartialEq)]
    pub struct User {
        pub id: i64,
        pub name: String,
        pub age: i32,
        pub score: f64,
        pub active: bool,
        pub nickname: Option<String>,
        pub avatar: Option<Vec<u8>>,
    }

    pub enum Lookup {}

    impl Lookup {
        pub fn by_id(id: i64) -> User {
            User::filter(|user| user.id.eq(id)).one()
        }

        pub fn maybe_by_id(id: i64) -> Option<User> {
            User::filter(|user| user.id.eq(id)).first()
        }

        pub fn all_rows() -> Vec<User> {
            User::all()
        }

        pub fn all_stream() -> cartel_pg::Rows<User> {
            User::select(|user| user)
                .order_by(|user| user.id.asc())
                .stream()
        }

        pub fn names_min_id(min: i64) -> Vec<String> {
            User::filter(|user| user.id.ge(min))
                .select(|user| user.name)
                .order_by(|user| user.id.asc())
                .all()
        }

        pub fn id_names() -> Vec<(i64, String)> {
            User::select(|user| (user.id, user.name))
                .order_by(|user| user.id.asc())
                .all()
        }

        #[query(one)]
        pub fn id_plus_one(id: i64) -> i64 {
            (
                r#"SELECT (q0_0."id" + 1) FROM "cartel_pg_users" AS q0_0 WHERE q0_0."id" = $1 LIMIT 1"#,
                (id,),
            )
        }
    }

    pub enum Write {}

    impl Write {
        pub fn rename(id: i64, name: String) {
            User::filter(|user| user.id.eq(id)).update(|user| user.name.set(name))
        }

        pub fn add(id: i64, name: String, age: i32, score: f64, active: bool) {
            User::insert(|user| {
                (
                    user.id.set(id),
                    user.name.set(name),
                    user.age.set(age),
                    user.score.set(score),
                    user.active.set(active),
                )
            })
        }

        pub fn add_one(id: i64, name: String, age: i32, score: f64, active: bool) -> User {
            User::insert(|user| {
                (
                    user.id.set(id),
                    user.name.set(name),
                    user.age.set(age),
                    user.score.set(score),
                    user.active.set(active),
                )
            })
            .returning(|user| user)
            .one()
        }
    }
}

impl User {
    pub fn conflicting() -> [(i64, String, i32, f64, bool); 3] {
        [(101, "group-first"), (1, "duplicate"), (102, "skipped")]
            .map(|(id, name)| (id, name.to_owned(), 30, 1.0, true))
    }
}
