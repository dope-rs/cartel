pub mod common;

pub struct Message {
    pub id: i64,
    pub text: String,
}

#[derive(pg::Table)]
#[table("todos")]
pub struct Todo {
    pub id: i64,
    #[column("description")]
    pub detail: String,
    pub done: bool,
}

#[pg::queries]
impl Todo {
    fn joined() -> Vec<(i64, Option<String>)> {
        Self::select(|t, n| (t.id, n.text))
            .left_join::<Note>(|t, n| t.id == n.id)
            .order_by(|t, n| t.id)
    }

    fn notes() -> Rows<Note> {
        Self::select(|t, n| Note {
            id: t.id,
            text: n.text,
        })
        .join::<Note>(|t, n| t.id == n.id)
        .order_by(|t, n| t.id)
    }

    fn both() -> Vec<(Self, Note)> {
        Self::select().join::<Note>(|t, n| n.id == t.id)
    }

    fn beside() -> Vec<(Self, Option<Note>)> {
        Self::select()
            .left_join::<Note>(|t, n| n.id == t.id)
            .order_by(|t, n| t.id)
    }

    fn later() -> Vec<(i64, Option<i64>)> {
        Self::select(|t, n| (t.id, n.id))
            .left_join_lateral(Note::select().filter(|x| x.id == t.id).limit(1), |t, n| {
                true
            })
            .order_by(|t, n| t.id)
    }

    fn first() -> Vec<(i64, i64)> {
        Self::select(|t, n| (t.id, n.id))
            .join_lateral(Note::select().filter(|x| x.id == t.id).limit(1), |t, n| {
                true
            })
    }

    fn behind() -> Vec<(i64, Note, String)> {
        Self::select(|t, n| (t.id, n, t.detail))
            .join::<Note>(|t, n| t.id == n.id)
            .union(Self::select(|t, n| (t.id, n, t.detail)).join::<Note>(|t, n| t.id == n.id))
            .order_by(|t, n| t.detail)
    }

    fn copy() -> u64 {
        Note::insert(|n| (n.id, n.text), Note::select(|n| (n.id, n.text)))
            .on_conflict()
            .do_nothing()
    }

    fn mark() -> u64 {
        Self::update(|t, n| t.done = true)
            .from::<Note>()
            .filter(|t, n| n.id == t.id)
    }

    fn revive(id: i64) -> u64 {
        let gone = with(
            Self::update(|t| t.done = false)
                .filter(|t| t.id == id && t.done.is_true())
                .returning(|t| Message {
                    id: t.id,
                    text: t.detail,
                }),
        );
        Note::update(|n, g| n.text = g.text)
            .from(gone)
            .filter(|n, g| n.id == g.id)
    }

    fn prune() -> u64 {
        Self::delete()
            .using::<Note>()
            .filter(|t, n| t.id == n.id)
            .filter(|t, n| !t.done)
    }

    fn sides() -> Vec<(Option<i64>, Option<i64>, Option<i64>)> {
        Self::select(|t, n, m| (t.id, n.id, m.id))
            .right_join::<Note>(|t, n| t.id == n.id)
            .full_join::<Note>(|t, n, m| n.id == m.id)
    }

    fn sets(n: i64) -> Vec<i64> {
        Self::select(|t| t.id)
            .except_all(
                Note::select(|x| x.id)
                    .intersect_all(Self::select(|a| a.id).union_all(Self::select(|b| b.id))),
            )
            .order_by(|t| t.id.desc().nulls_last())
            .limit(20)
            .offset(n)
    }
}

#[derive(pg::Table)]
pub struct Note {
    pub id: i64,
    pub text: Option<String>,
}

#[pg::queries]
impl Note {
    fn insert(row: &Note) -> u64 {
        Self::insert(row).on_conflict().do_nothing()
    }

    fn clear() {
        "TRUNCATE notes"
    }

    fn text(id: i64) -> Option<Option<String>> {
        Self::select(|n| n.text).filter(|n| n.id == id)
    }

    fn scan() -> Stream<Option<String>> {
        Self::select(|n| n.text).order_by(|n| n.id)
    }

    fn wipe() -> u64 {
        "DELETE FROM notes"
    }
}

#[pg::catalog(Todo, Note, most = 1 << 20)]
struct Both;

struct Join;

#[dope_fiber::service]
impl Join {
    async fn serve(&mut self, db: pg::Database<Both>) -> Result<(), pg::Error> {
        assert_eq!(Note::insert(&Note { id: 1, text: None }).run(db).await?, 1);
        assert_eq!(Note::insert(&Note { id: 1, text: None }).run(db).await?, 0);
        assert_eq!(Note::text(1).run(db).await?, Some(None));
        assert_eq!(Note::text(2).run(db).await?, None);
        let joined = Todo::both().run(db).await?;
        assert_eq!(joined.len(), 1);
        assert_eq!((joined[0].0.id, joined[0].1.id), (1, 1));
        assert_eq!(Todo::later().run(db).await?, [(1, Some(1)), (2, None)]);
        assert_eq!(Todo::first().run(db).await?, [(1, 1)]);
        let beside = Todo::beside().run(db).await?;
        let notes = beside.iter().map(|(t, n)| (t.id, n.as_ref().map(|n| n.id)));
        assert!(notes.eq([(1, Some(1)), (2, None)]));
        assert_eq!(Todo::copy().run(db).await?, 0);
        assert_eq!(Todo::mark().run(db).await?, 1);
        assert_eq!(Todo::revive(1).run(db).await?, 1);
        assert_eq!(Note::text(1).run(db).await?, Some(Some("gamma".into())));
        assert_eq!(Todo::revive(1).run(db).await?, 0);
        assert_eq!(Todo::mark().run(db).await?, 1);
        assert_eq!(Todo::prune().run(db).await?, 0);
        assert_eq!(
            Note::insert(&Note {
                id: 2,
                text: Some("ok".into())
            })
            .run(db)
            .await?,
            1
        );
        assert_eq!(
            Todo::joined().run(db).await?,
            [(1, Some("gamma".into())), (2, Some("ok".into()))]
        );
        let note = Todo::notes().run(db).await?.last().expect("note")?;
        assert_eq!((note.id, note.text), (2, Some("ok")));
        let behind = Todo::behind().run(db).await?;
        assert!(behind.iter().map(|(id, ..)| *id).eq([2, 1]));
        let mut scan = Note::scan().run(db);
        assert_eq!(scan.next().await?, Some(Some("gamma")));
        assert_eq!(scan.next().await?, Some(Some("ok")));
        assert_eq!(scan.next().await?, None);
        assert_eq!(Note::wipe().run(db).await?, 2);
        Note::clear().run(db).await?;
        Ok(())
    }
}

#[test]
fn answers() -> Result<(), common::Error> {
    use crate::common::Cluster;
    let server = Cluster::start(
        "CREATE TABLE todos(id bigint PRIMARY KEY,description text,done boolean);
         CREATE TABLE notes(id bigint PRIMARY KEY,text text);
         INSERT INTO todos VALUES(1,'gamma',true),(2,'beta',true)",
    )?;
    server.config().run(Join).expect("worker")?;
    Ok(())
}

#[test]
fn sql() {
    use pg::{Catalog as _, Query as _};
    assert_eq!(Both::MOST, 1 << 20);
    assert!(todo::Behind::SQL.ends_with(" ORDER BY 4"));
    assert_eq!(
        todo::Both::SQL,
        r#"SELECT q0."id",q0."description",q0."done",q1."id",q1."text" FROM "todos" AS q0 INNER JOIN "notes" AS q1 ON q1."id" = q0."id""#
    );
    assert_eq!(
        todo::Later::SQL,
        r#"SELECT q0."id",q1."id" FROM "todos" AS q0 LEFT JOIN LATERAL (SELECT q1."id",q1."text" FROM "notes" AS q1 WHERE q1."id" = q0."id" LIMIT 1) AS q1 ON true ORDER BY q0."id""#
    );
    assert_eq!(
        todo::Sides::SQL,
        r#"SELECT q0."id",q1."id",q2."id" FROM "todos" AS q0 RIGHT JOIN "notes" AS q1 ON q0."id" = q1."id" FULL JOIN "notes" AS q2 ON q1."id" = q2."id""#
    );
    assert_eq!(
        todo::Sets::SQL,
        r#"SELECT q0."id" FROM "todos" AS q0 EXCEPT ALL SELECT * FROM (SELECT q0."id" FROM "notes" AS q0 INTERSECT ALL SELECT * FROM (SELECT q0."id" FROM "todos" AS q0 UNION ALL SELECT q0."id" FROM "todos" AS q0) AS arm) AS arm ORDER BY 1 DESC NULLS LAST LIMIT 20 OFFSET $1"#
    );
    assert_eq!(
        todo::Mark::SQL,
        r#"UPDATE "todos" AS q0 SET "done" = true FROM "notes" AS q1 WHERE q1."id" = q0."id""#
    );
    assert_eq!(
        todo::Prune::SQL,
        r#"DELETE FROM "todos" AS q0 USING "notes" AS q1 WHERE q0."id" = q1."id" AND (NOT q0."done")"#
    );
    assert_eq!(
        todo::Copy::SQL,
        r#"INSERT INTO "notes" AS q0 ("id","text") SELECT q0."id",q0."text" FROM "notes" AS q0 ON CONFLICT DO NOTHING"#
    );
    assert_eq!(
        note::Text::SQL,
        r#"SELECT q0."text" FROM "notes" AS q0 WHERE q0."id" = $1"#
    );
    assert_eq!(
        todo::Joined::SQL,
        r#"SELECT q0."id",q1."text" FROM "todos" AS q0 LEFT JOIN "notes" AS q1 ON q0."id" = q1."id" ORDER BY q0."id""#
    );
}
