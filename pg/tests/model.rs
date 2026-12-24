use o3::data::bytes::write::Record as _;

#[derive(pg::Columns)]
pub struct Rating {
    pub score: i32,
    #[column("votes")]
    pub count: i32,
}

#[derive(pg::Table)]
#[table("items")]
#[column(score: i32, votes: i32)]
pub struct Item {
    pub id: i64,
    #[column("description")]
    pub detail: String,
    #[column(prefix = "rating_")]
    pub rating: Rating,
}

#[pg::queries]
impl Item {
    pub fn all() -> Vec<Self> {
        Self::select()
    }

    pub fn rated() -> Rows<Self> {
        Self::select(|item| Self {
            id: item.id,
            detail: item.detail,
            rating: Rating {
                score: item.score,
                count: item.votes,
            },
        })
    }
}

#[derive(pg::Table)]
#[table("drafts")]
#[column(state: String)]
struct Draft {
    id: i64,
    text: String,
}

#[pg::queries]
impl Draft {
    fn open(id: i64) -> Option<Draft> {
        Self::select().filter(|d| d.id == id && d.state == "open")
    }
}

#[test]
fn beside() {
    use pg::Query as _;
    assert_eq!(
        draft::Open::SQL,
        r#"SELECT q0."id",q0."text" FROM "drafts" AS q0 WHERE ((q0."id" = $1) AND (q0."state" = E'open'::text))"#
    );
}

#[test]
fn model() -> Result<(), pg::Error> {
    use pg::{Answer as _, Query as _, sql::One};
    assert_eq!(
        item::All::SQL,
        "SELECT q0.\"id\",q0.\"description\",q0.\"rating_score\",q0.\"rating_votes\" FROM \"items\" AS q0"
    );
    assert_eq!(
        item::Rated::SQL,
        r#"SELECT q0."id",q0."description",q0."score",q0."votes" FROM "items" AS q0"#
    );
    let row = One::<Item>::view(1, b"D\0\0\0\x28\0\x04\0\0\0\x08\0\0\0\0\0\0\0\x07\0\0\0\x02hi\0\0\0\x04\0\0\0\x03\0\0\0\x04\0\0\0\x05")?;
    assert_eq!(row.0.rating.score, 3);
    let (&id, &detail, rating) = (&row).fields();
    assert_eq!((id, detail, rating.fields()), (7, "hi", (&3, &5)));
    let item = One::<Item>::own(row)?;
    assert_eq!(item.detail, "hi");
    assert_eq!((item.rating.score, item.rating.count), (3, 5));
    Ok(())
}
