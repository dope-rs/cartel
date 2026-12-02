#[cartel_pg::database]
mod rows {
    pub struct UserId {
        pub id: i64,
    }
}
pub use rows::{UserId, UserIdView};
