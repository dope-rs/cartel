use crate::common::{
    external::{reports::Reject, runtime::Operation},
    types::UserId,
};
use cartel_pg::{api::results::Row, reply};

pub(super) const SETUP: &[&str] = &[
    "CREATE TABLE cartel_pg_users (
        id BIGINT PRIMARY KEY,
        name TEXT NOT NULL,
        age INTEGER NOT NULL,
        score DOUBLE PRECISION NOT NULL,
        active BOOLEAN NOT NULL,
        nickname TEXT,
        avatar BYTEA
     )",
    "CREATE TABLE cartel_pg_copy (
        id BIGINT PRIMARY KEY,
        label TEXT NOT NULL,
        UNIQUE (id, label)
     )",
    "INSERT INTO cartel_pg_users (id, name, age, score, active, nickname, avatar) VALUES
        (1, 'alice', 30, 9.5, TRUE, 'al',  NULL),
        (2, 'bob',   25, 7.0, TRUE, NULL,  NULL),
        (3, 'carol', 40, 8.2, FALSE,'caz', E'\\\\xcafe'),
        (4, 'dave',  22, 6.1, TRUE, NULL,  E'\\\\xdeadbeef'),
        (5, '한국어 √',29,5.0,TRUE,'한',   NULL)",
];

pub enum Copy {}

pub enum Lookup {}

cartel_pg::pg_database! {
    #[catalog(Lookup, Copy, Basic)]
    pub struct Basic;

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

    impl Copy {
        pub fn bulk(ids: &[i64], labels: &[&str]) {
            CopyItem::insert_each(|item| { item.id = ids; item.label = labels; })
                .on_conflict(|item| (item.id, item.label)).do_nothing()
        }

        pub fn relabel(ids: &[i64], labels: &[&str]) {
            CopyItem::filter_each((ids, labels), |row, id, _label| row.id == id)
                .update(|row, _id, label| row.label = label)
        }

        pub fn picked(ids: &[i64], pattern: &str) -> Vec<i64> {
            CopyItem::filter(|item| item.id.in_(ids) && item.label.ilike(pattern))
                .select(|item| item.id).order_by(|item| item.id).all()
        }
    }

    impl Basic {
        #[query(one)]
        pub fn document(value: cartel_pg::Jsonb<&str>) -> cartel_pg::Jsonb {
            ("SELECT $1", (value,))
        }

        pub fn readers() -> Vec<i64> {
            User::filter(|u| u.id <= 2).order_by_desc(|u| u.id).for_share()
                .select(|u| u.id).all()
        }

        pub fn neighbors() -> Vec<((i64, String), (i64, i64, i64, i64), (Option<i64>, Option<i64>, Option<i64>))> {
            User::lateral_left_join::<User>(|u| User::filter(|p| p.id < u.id)
                .order_by_desc(|p| p.id).limit(1))
                .filter(|u, _prev| exists(User::filter(|same| same.id == u.id)))
                .select(|u, prev| (
                    (u.id, u.name),
                    (count().over(|w| w.order_by(u.id)),
                     count(u.id).over(|w| w.order_by(u.id)),
                     row_number().over(|w| w.order_by(u.id)),
                     row_number().over(|w| w.partition_by(u.active).order_by(u.id))),
                    (prev.id, lag(u.id, 1).over(|w| w.order_by(u.id)),
                     lead(u.id, 1).over(|w| w.order_by(u.id))),
                )).order_by(|u, _prev| u.id).all()
        }

        pub fn missing_successor() -> Vec<(i64, Option<i64>, (i32, Option<i32>, Option<Vec<u8>>))> {
            User::left_join::<User>(|u, next| u.id + 1 == next.id)
                .filter(|_u, next| next.id.is_null())
                .select(|u, next| (u.id, next.id, (
                    cardinality([[u.age, 2], [3, 4]]),
                    [[10, 11], [12, 13]][2][1usize],
                    [[u.avatar, u.avatar]][1],
                ))).all()
        }

        pub fn builtin_values(
            pattern: &str,
            document: &cartel_pg::Jsonb,
            path: &[&str],
            since: cartel_pg::TimestampTz,
        ) -> Vec<(
            (i64, String),
            Option<Vec<Option<String>>>,
            (Option<String>, f64),
            (cartel_pg::TimestampTz, Option<f64>, (i16, i64, f32)),
        )> {
            User::filter(|u| u.id <= 2 && now() > since)
                .order_by(|u| u.id).for_update()
                .select(|u| (
                    (u.id, upper(coalesce(u.nickname, u.name))),
                    regexp_match(u.name, pattern),
                    (
                        document.json("labels").text_path(&[path[u.id]]),
                        sqrt(power(abs(u.age), 2)) + date_part("epoch", age(current_timestamp(), now())),
                    ),
                    (now(), date_part("hour", since), (-32768i16, -9223372036854775808i64, -0.0f32)),
                ))
                .all()
        }

        pub fn copy_label(id: i64, source: i64) -> String {
            CopyItem::join::<CopyItem>(|dst, src| dst.id == id && src.id == source)
                .update(|pair| pair.0.label = pair.1.label).returning(|dst, _src| dst.label).value()
        }

        pub fn delete_matching(id: i64) -> Option<CopyItem> {
            CopyItem::join::<CopyItem>(|dst, src| dst.label == src.label)
                .join::<CopyItem>(|dst, src, mid| dst.id < mid.id && mid.id < src.id)
                .filter(|rows| rows.0.0.id == id).delete().returning(|rows| rows.0.0).first()
        }

        pub fn state_names(min: i64) -> Vec<(String, i64)> {
            let first = User::distinct_on(|u| u.active).order_by(|u| u.active).order_by(|u| u.id).cte();
            User::lateral_join::<User>(|u| first.filter(|head| head.active == u.active && u.id >= min))
                .order_by(|_u, head| head.active).order_by(|u, _head| u.id)
                .select(|u, head| (u.name, head.id)).all()
        }

        pub fn set_rows() -> Vec<User> {
            let users = User::select(|u| u).cte();
            let twice = users.union_all(users).cte();
            twice.filter(|u| u.id == 1)
                .union(twice.filter(|u| u.id >= 3).except(users.filter(|u| u.id != 4)))
                .union_all(twice.filter(|u| u.id == 2).intersect(twice))
                .union_all(twice.filter(|u| u.id == 3).intersect_all(twice).offset(1))
                .union_all(twice.filter(|u| u.id == 5).except_all(users))
                .order_by(|u| u.id).all()
        }
    }

    impl Lookup {
        #[track_caller]
        pub fn assert_name(
            row: Result<Row<'_, '_, User>, reply::Error<'_>>,
            expected: &str,
        ) -> Result<(), Operation> {
            assert_eq!(row?.decode().map_err(Operation::Decode)?.name, expected);
            Ok(())
        }

        pub fn by_id(id: i64) -> User {
            User::filter(|user| user.id.eq(id)).one()
        }

        pub fn all_stream() -> cartel_pg::Rows<User> {
            User::order_by(|user| user.id.asc()).stream_owned()
        }

        pub fn id_plus_one(id: i64) -> i64 {
            User::filter(|user| user.id == id).select(|user| user.id + 1).value()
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

    pub enum Aggregate {}

    impl Aggregate {
        pub fn count_copy() -> i64 {
            CopyItem::count()
        }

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
