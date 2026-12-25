//! every type of a column, judged by the server: what goes to it comes back, and reads there as it does here

use dope_test::alloc;
use o3::{data::bytes, proof::range, store::vector};
use pg::value;
use std::fmt;

pub mod common;

#[global_allocator]
static ALLOC: alloc::Tracker = alloc::Tracker;

type Few = range::Fitted<u32, range::Between<1, 5>>;

/// each value beside its text at the server
#[derive(pg::Columns)]
pub struct Plain {
    flag: (bool, String),
    small: (i16, String),
    int: (i32, String),
    long: (i64, String),
    real: (f32, String),
    double: (f64, String),
}

#[derive(pg::Columns)]
pub struct Text {
    text: (String, String),
    blob: (Vec<u8>, String),
    json: (pg::Jsonb<String>, String),
}

#[derive(pg::Columns)]
pub struct Moment {
    date: (pg::Date, String),
    time: (pg::Time, String),
    local: (pg::Timestamp, String),
    zoned: (pg::Timestamptz, String),
    id: (pg::Uuid, String),
}

#[pg::queries]
impl Plain {
    fn all(
        flags: &[bool],
        small: &[i16],
        ints: &[i32],
        longs: &[i64],
        reals: &[f32],
        doubles: &[f64],
    ) -> Vec<Plain> {
        "SELECT a,a::text,b,b::text,c,c::text,d,d::text,e,e::text,f,f::text
         FROM unnest($1,$2,$3,$4,$5,$6) AS v(a,b,c,d,e,f)"
    }

    fn texts(texts: &[&str], blobs: &[Vec<u8>], json: &[pg::Jsonb<&str>]) -> Vec<Text> {
        "SELECT a,a,b,b::text,c,c::text FROM unnest($1,$2,$3) AS v(a,b,c)"
    }

    /// ranges come back as the server writes them, half open
    fn ranges(
        four: &[pg::Range<i32>],
        eight: &[pg::Range<i64>],
    ) -> Vec<(pg::Range<i32>, pg::Range<i64>, String)> {
        "SELECT a,b,concat(a,b) FROM unnest($1,$2) AS v(a,b)"
    }

    fn arrays(
        holes: &[Option<i32>],
        none: &[bool],
        texts: &[&str],
    ) -> (Vec<Option<i32>>, Vec<bool>, Vec<String>, String) {
        "SELECT $1,$2,$3,concat($1,$2,$3)"
    }

    fn single(
        few: Few,
        own: pg::Binary<869, [u8; 8]>,
        none: Option<i64>,
        tags: &bytes::json::Strings<&[u8]>,
    ) -> (i64, String, Option<i64>, bytes::json::Strings<Vec<u8>>) {
        "SELECT $1,host($2),$3,$4"
    }

    fn kinds() -> (String, String, String, Vec<String>) {
        "SELECT 'a'::varchar, 'b'::char(2), 'c'::name, ARRAY['d'::varchar]"
    }

    fn rows() -> Rows<(i32, String)> {
        "SELECT n, repeat('x', n % 50) FROM generate_series(1, 1000) n"
    }

    fn flow() -> Stream<(i32, String)> {
        "SELECT n, repeat('x', n % 50) FROM generate_series(1, 20000) n"
    }
}

#[pg::queries]
impl Moment {
    fn all(
        dates: &[pg::Date],
        times: &[pg::Time],
        local: &[pg::Timestamp],
        zoned: &[pg::Timestamptz],
        ids: &[pg::Uuid],
    ) -> Vec<Moment> {
        "SELECT d,to_json(d)::text,t,to_json(t)::text,l,to_json(l)::text,z,to_json(z)::text,u,to_json(u)::text
         FROM unnest($1,$2,$3,$4,$5) AS v(d,t,l,z,u)"
    }

    fn zone(name: &str) -> String {
        "SELECT set_config('timezone', $1, true)"
    }

    fn round(text: &[&str]) -> Vec<pg::Time> {
        "SELECT v::time FROM unnest($1) AS v"
    }

    fn shown(at: &[pg::Timestamptz]) -> Vec<String> {
        "SELECT v::text FROM unnest($1) AS v"
    }
}

#[pg::catalog(Plain, Moment)]
struct All;

/// its text here is that of the server, in both directions and without the heap
fn same<T, const N: usize>(sent: T, (back, json): (T, String))
where
    T: fmt::Debug + fmt::Display + Eq + Copy + std::str::FromStr<Err = value::Invalid>,
    bytes::text::Str<vector::Borne<u8, u8, N, vector::Copied>>: for<'a> From<&'a T>,
{
    assert_eq!(back, sent);
    let text = &json[1..json.len() - 1];
    assert_eq!(back.to_string(), text);
    let span = alloc::Span::begin();
    let own = bytes::text::Str::<vector::Borne<u8, u8, N, vector::Copied>>::from(&back);
    let own: &str = own.as_ref();
    assert_eq!((own, text.parse()), (text, Ok(back)));
    span.zero();
}

struct Judge;

impl Judge {
    #[dope_fiber::fiber]
    async fn plain(&self, db: pg::Database<All>) -> Result<(), pg::Error> {
        let rows = Plain::all(
            &[true, false, true],
            &[i16::MIN, 0, i16::MAX],
            &[i32::MIN, 0, i32::MAX],
            &[i64::MIN, 0, i64::MAX],
            &[f32::MIN, 1.5, f32::INFINITY],
            &[f64::MIN, 5e-324, f64::NEG_INFINITY],
        );
        let rows = rows.run(db).await?;
        assert_eq!(rows.len(), 3);
        for row in rows {
            assert_eq!(row.flag.0.to_string(), row.flag.1);
            assert_eq!(row.small.0.to_string(), row.small.1);
            assert_eq!(row.int.0.to_string(), row.int.1);
            assert_eq!(row.long.0.to_string(), row.long.1);
            assert_eq!(Ok(row.real.0), row.real.1.parse());
            assert_eq!(Ok(row.double.0), row.double.1.parse());
        }
        let texts = ["", "h\u{ef}", "a'b\\"];
        let blobs = [vec![], vec![0, 255], vec![b'x'; 300]];
        let json = ["{}", "[1, null]", "\"\u{ef}\""];
        let raw = json.map(|text| pg::Jsonb::new(text).expect("JSON"));
        let rows = Plain::texts(&texts, &blobs, &raw).run(db).await?;
        assert_eq!(rows.len(), 3);
        for (at, row) in rows.into_iter().enumerate() {
            assert_eq!((&*row.text.0, &*row.text.1), (texts[at], texts[at]));
            assert_eq!(
                (&row.blob.0, row.blob.1.len()),
                (&blobs[at], 2 + 2 * blobs[at].len())
            );
            assert_eq!(
                (&*row.json.0.into_inner(), &*row.json.1),
                (json[at], json[at])
            );
        }
        let few = Few::fixed::<4>();
        let tags = bytes::json::Strings::read(b"[\"ok\"]".as_slice()).expect("a list");
        let own = pg::Binary::<869, _>([2, 32, 0, 4, 127, 0, 0, 1]);
        let (few, own, none, back) = Plain::single(few, own, None, &tags).run(db).await?;
        assert_eq!((few, own.as_str(), none), (4, "127.0.0.1", None));
        let back: &str = back.as_ref();
        assert_eq!(back, "[\"ok\"]");
        let arrays = Plain::arrays(&[Some(5), None], &[], &["a", ""])
            .run(db)
            .await?;
        let want = (vec![Some(5), None], vec![], vec!["a".into(), String::new()]);
        assert_eq!((arrays.0, arrays.1, arrays.2), want);
        assert_eq!(arrays.3, "{5,NULL}{}{a,\"\"}");
        let (a, b, c, d) = Plain::kinds().run(db).await?;
        assert_eq!(
            (&*a, &*b, &*c, &*d),
            ("a", "b ", "c", ["d".to_string()].as_slice())
        );
        Ok(())
    }

    /// what is lent needs no heap, once its connection has been used
    #[dope_fiber::fiber]
    async fn lent(&self, db: pg::Database<All>) -> Result<(), pg::Error> {
        // the first of two warms all that they use
        for is_warm in [false, true] {
            let mut flow = Plain::flow().run(db);
            assert_eq!(flow.next().await?, Some((1, "x")));
            let span = alloc::Span::begin();
            let mut last = 1;
            while let Some((n, text)) = flow.next().await? {
                last += 1;
                assert_eq!((n, text.len()), (last, last as usize % 50));
            }
            assert_eq!(last, 20_000);
            if is_warm {
                span.zero();
            }
        }
        for _ in 0..2 {
            let _ = Plain::rows().run(db).await?;
        }
        let span = alloc::Span::begin();
        let rows = Plain::rows().run(db).await?;
        assert_eq!(rows.len(), 1_000);
        for (row, want) in rows.zip(1..) {
            let (n, text) = row?;
            assert_eq!((n, text.len()), (want, want as usize % 50));
        }
        span.zero();
        Ok(())
    }

    #[dope_fiber::fiber]
    async fn ranges(&self, db: pg::Database<All>) -> Result<(), pg::Error> {
        use pg::Range::{Bounds, Empty};
        use std::ops::Bound;
        let four = [
            Empty,
            Bounds(Bound::Included(-1), Bound::Excluded(4)),
            Bounds(Bound::Excluded(3), Bound::Unbounded),
            Bounds(Bound::Unbounded, Bound::Included(4)),
            Bounds(Bound::Unbounded, Bound::Unbounded),
        ];
        let long = |bound: Bound<i32>| bound.map(i64::from);
        let eight = four.map(|range| match range {
            Empty => Empty,
            Bounds(low, high) => Bounds(long(low), long(high)),
        });
        let back = Plain::ranges(&four, &eight).run(db).await?;
        for ((four, eight, text), want) in back.into_iter().zip([
            (Empty, "emptyempty"),
            (
                Bounds(Bound::Included(-1), Bound::Excluded(4)),
                "[-1,4)[-1,4)",
            ),
            (Bounds(Bound::Included(4), Bound::Unbounded), "[4,)[4,)"),
            (Bounds(Bound::Unbounded, Bound::Excluded(5)), "(,5)(,5)"),
            (Bounds(Bound::Unbounded, Bound::Unbounded), "(,)(,)"),
        ]) {
            assert_eq!((four, text.as_str()), want);
            let (Empty | Bounds(..)) = eight;
        }
        Ok(())
    }

    #[dope_fiber::fiber]
    async fn moments(&self, db: pg::Database<All>) -> Result<(), pg::Error> {
        const DAY: i64 = 86_400_000_000;
        const UNIX: i64 = -946_684_800_000_000;
        let mut all = vec![
            i64::MIN,
            i64::MAX,
            -211_813_488_000_000_000,
            9_223_371_331_199_999_999,
            0,
            59 * DAY,
            -730_119 * DAY,
            -730_485 * DAY,
            -730_426 * DAY + 123_456,
        ];
        for epoch in [0, UNIX] {
            let steps = (0..18).map(|power| 10_i64.pow(power));
            all.extend(steps.flat_map(|step| [epoch - step, epoch + step]));
        }
        let mut dates = vec![i32::MIN, i32::MAX, -2_451_545, 2_145_031_948];
        let mut times = vec![0, DAY, DAY - 1, 1];
        for us in &all[4..] {
            dates.push(us.div_euclid(DAY) as i32);
            times.push(us.rem_euclid(DAY));
        }
        let dates = dates.into_iter().map(pg::Date).collect::<Vec<_>>();
        let times = times.into_iter().map(pg::Time).collect::<Vec<_>>();
        let local = all.iter().copied().map(pg::Timestamp).collect::<Vec<_>>();
        let zoned = all.iter().copied().map(pg::Timestamptz).collect::<Vec<_>>();
        let ids = all
            .iter()
            .map(|&us| pg::Uuid((i128::from(us) << 40).to_be_bytes()));
        let ids = ids.collect::<Vec<_>>();
        let tx = db.begin().await?;
        Moment::zone("UTC").run(&tx).await?;
        let rows = Moment::all(&dates, &times, &local, &zoned, &ids);
        let rows = rows.run(&tx).await?;
        assert_eq!(rows.len(), all.len());
        for (at, row) in rows.into_iter().enumerate() {
            same::<_, 13>(dates[at], row.date);
            same::<_, 15>(times[at], row.time);
            same::<_, 29>(local[at], row.local);
            same::<_, 35>(zoned[at], row.zoned);
            same::<_, 36>(ids[at], row.id);
        }
        for zone in ["America/New_York", "Asia/Kolkata", "America/St_Johns"] {
            Moment::zone(zone).run(&tx).await?;
            let shown = Moment::shown(&zoned).run(&tx).await?;
            for (text, at) in shown.iter().zip(&zoned) {
                assert_eq!(text.parse(), Ok(*at), "{text}");
            }
        }
        tx.commit().await?;
        let texts = [
            "01:02:03.5",
            "01:02:03.0000005",
            "01:02:03.00000150",
            "12:34:56.123456789",
            "23:59:59.999999999",
            "12:00:00.5000005",
        ];
        for (text, value) in texts.iter().zip(Moment::round(&texts).run(db).await?) {
            assert_eq!(text.parse(), Ok(value), "{text}");
        }
        Ok(())
    }
}

#[dope_fiber::service]
impl Judge {
    async fn serve(&mut self, db: pg::Database<All>) -> Result<(), pg::Error> {
        self.plain(db).await?;
        self.ranges(db).await?;
        self.lent(db).await?;
        self.moments(db).await
    }
}

#[test]
fn judged() -> Result<(), common::Error> {
    use crate::common::Cluster;
    let server = Cluster::start("")?;
    server.config().run(Judge).expect("answers");
    Ok(())
}
