use crate::common::{external::reports::Reject, types::UserId};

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

    #[table("cartel_pg_copy")]
    pub struct CopyItem { pub id: i64, pub label: String }

    pub enum Lookup {}

    impl Lookup {
        #[query(one)]
        pub fn document(value: cartel_pg::Jsonb<&str>) -> cartel_pg::Jsonb {
            ("SELECT $1", (value,))
        }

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

        pub fn first_per_state() -> Vec<i64> {
            User::distinct_on(|u| u.active).order_by(|u| u.active).order_by(|u| u.id)
                .select(|u| u.id).all()
        }

        pub fn readers() -> Vec<i64> {
            User::filter(|u| u.id <= 2).order_by_desc(|u| u.id).for_share()
                .select(|u| u.id).all()
        }

        pub fn neighbors() -> Vec<(i64, Option<i64>, Option<i64>)> {
            User::select(|u| (u.id, lag(u.id, 1).over(|w| w.order_by(u.id)),
                lead(u.id, 1).over(|w| w.order_by(u.id)))).order_by(|u| u.id).all()
        }

        pub fn preceding() -> Vec<(i64, Option<i64>)> {
            User::lateral_left_join::<User>(|u| User::filter(|p| p.id < u.id)
                .order_by_desc(|p| p.id).limit(1))
                .filter(|u, _prev| exists(User::filter(|same| same.id == u.id)))
                .select(|u, prev| (u.id, prev.id)).order_by(|u, _prev| u.id).all()
        }

        pub fn missing_successor() -> Vec<(i64, Option<i64>)> {
            User::left_join::<User>(|u, next| u.id + 1 == next.id)
                .filter(|_u, next| next.id.is_null())
                .select(|u, next| (u.id, next.id)).all()
        }

        pub fn builtin_values(
            pattern: &str,
            document: &cartel_pg::Jsonb,
            path: &[&str],
            since: cartel_pg::TimestampTz,
        ) -> Vec<(
            String,
            Option<Vec<Option<String>>>,
            (Option<String>, f64),
            (cartel_pg::TimestampTz, Option<f64>, (i16, i64, f32)),
        )> {
            User::filter(|u| u.id <= 2 && now() > since)
                .order_by(|u| u.id)
                .select(|u| (
                    upper(coalesce(u.nickname, u.name)),
                    regexp_match(u.name, pattern),
                    (
                        document.json("labels").text_path(&[path[u.id]]),
                        sqrt(power(abs(u.age), 2)) + date_part("epoch", age(current_timestamp(), now())),
                    ),
                    (now(), date_part("hour", since), (-32768i16, -9223372036854775808i64, -0.0f32)),
                ))
                .all()
        }

        pub fn id_plus_one(id: i64) -> i64 {
            User::filter(|user| user.id == id).select(|user| user.id + 1).value()
        }

        pub fn dimensions() -> (i32, Option<i32>, Option<Vec<u8>>) {
            User::filter(|u| u.id == 1).select(|u| (
                cardinality([[u.age, 2], [3, 4]]),
                [[10, 11], [12, 13]][2][1usize],
                [[u.avatar, u.avatar]][1],
            )).one()
        }
    }

    pub enum Write {}

    impl Write {
        pub fn bulk(ids: &[i64], labels: &[&str]) {
            CopyItem::insert_each(|item| { item.id = ids; item.label = labels; })
        }

        pub fn relabel(ids: &[i64], labels: &[&str]) {
            CopyItem::filter_each((ids, labels), |row, id, _label| row.id == id)
                .update(|row, _id, label| row.label = label)
        }

        pub fn picked(ids: &[i64], pattern: &str) -> Vec<i64> {
            CopyItem::filter(|item| item.id.in_(ids) && item.label.ilike(pattern))
                .select(|item| item.id).order_by(|item| item.id).all()
        }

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

    pub enum Aggregate {}

    impl Aggregate {
        #[query(optional_value)]
        pub fn optional_id(take: bool, id: i64) -> Option<i64> {
            ("SELECT NULLIF($2::bigint, 0) WHERE $1::boolean", (take, id))
        }

        pub fn count_all() -> i64 {
            User::count()
        }

        pub fn sum_doubled(min: i32, limit: i64, offset: i64) -> Option<Option<UserId>> {
            User::filter(|u| u.age >= min).limit(limit).offset(offset).sum(|u| u.age * 2).scalar()
        }

        #[query(scalar)]
        pub fn reject_id(min: i64) -> Option<Option<Reject>> {
            (
                r#"SELECT MIN(q0_0."id") FROM "cartel_pg_users" AS q0_0 WHERE q0_0."id" >= $1"#,
                (min,),
            )
        }
    }
}
