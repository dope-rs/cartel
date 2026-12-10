use cartel_pg::Uuid;

type NullableText = Option<String>;

cartel_pg::pg_database! {
    pub struct UserId {
        pub id: i64,
    }

    #[derive(PartialEq)]
    #[table("cartel_pg_types")]
    pub struct Nullable {
        pub(super) id: i64,
        pub o_i32: Option<i32>,
        pub o_i64: Option<i64>,
        pub o_bool: Option<bool>,
        #[column("o_string")]
        pub label: NullableText,
        pub o_bytes: Option<Vec<u8>>,
        pub o_uuid: Option<Uuid>,
    }
}
