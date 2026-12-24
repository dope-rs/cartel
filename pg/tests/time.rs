pub mod common;

use dope_test::alloc;
use o3::{data::bytes, store::vector};
use pg::value;
use std::{fmt, hash};

#[global_allocator]
static ALLOC: alloc::Tracker = alloc::Tracker;

#[derive(pg::Columns)]
pub struct Sample {
    date: (pg::Date, String),
    time: (pg::Time, String),
    local: (pg::Timestamp, String),
    zoned: (pg::Timestamptz, String),
    id: (pg::Uuid, String),
}

#[pg::queries]
impl Sample {
    fn list(
        dates: &[pg::Date],
        times: &[pg::Time],
        local: &[pg::Timestamp],
        zoned: &[pg::Timestamptz],
        ids: &[pg::Uuid],
    ) -> Vec<Sample> {
        "SELECT d,to_json(d)::text,t,to_json(t)::text,l,to_json(l)::text,
                z,to_json(z)::text,u,to_json(u)::text
         FROM unnest($1,$2,$3,$4,$5) AS v(d,t,l,z,u)"
    }

    fn zone(name: &str) -> String {
        "SELECT set_config('timezone', $1, true)"
    }

    fn round(text: &[String]) -> Vec<pg::Time> {
        "SELECT v::time FROM unnest($1) AS v"
    }

    fn shown(at: &[pg::Timestamptz]) -> Vec<String> {
        "SELECT v::text FROM unnest($1) AS v"
    }
}

fn check<T, const N: usize>(expected: T, (value, json): (T, String))
where
    T: fmt::Debug
        + fmt::Display
        + Eq
        + Ord
        + Copy
        + hash::Hash
        + std::str::FromStr<Err = value::Invalid>,
    bytes::text::Str<vector::Borne<u8, u8, N, vector::Copied>>: for<'a> From<&'a T>,
{
    use dope_test::alloc::Span;
    assert_eq!(value, expected);
    let text = &json[1..json.len() - 1];
    assert_eq!(value.to_string(), text);
    let span = Span::begin();
    let output = bytes::text::Str::<vector::Borne<u8, u8, N, vector::Copied>>::from(&value);
    let out: &str = output.as_ref();
    assert_eq!(out, text);
    assert_eq!(text.parse(), Ok(value), "{text}");
    span.zero();
}

const UNIX: i64 = -946_684_800_000_000;

struct Moments {
    dates: Vec<pg::Date>,
    times: Vec<pg::Time>,
    local: Vec<pg::Timestamp>,
    zoned: Vec<pg::Timestamptz>,
    ids: Vec<pg::Uuid>,
}

#[dope_fiber::service]
impl Moments {
    async fn serve(&mut self, db: pg::Database<Sample>) -> Result<(), pg::Error> {
        let Self {
            dates,
            times,
            local,
            zoned,
            ids,
        } = self;
        let tx = db.begin().await?;
        Sample::zone("UTC").run(&tx).await?;
        let rows = Sample::list(dates, times, local, zoned, ids);
        let rows = rows.run(&tx).await?;
        assert_eq!(rows.len(), dates.len());
        for (i, row) in rows.into_iter().enumerate() {
            check::<_, 13>(dates[i], row.date);
            check::<_, 15>(times[i], row.time);
            check::<_, 29>(local[i], row.local);
            check::<_, 35>(zoned[i], row.zoned);
            check::<_, 36>(ids[i], row.id);
        }
        for zone in [
            "America/New_York",
            "Asia/Seoul",
            "Asia/Kolkata",
            "America/St_Johns",
        ] {
            assert_eq!(Sample::zone(zone).run(&tx).await?, zone);
            let shown = Sample::shown(zoned).run(&tx).await?;
            for (text, at) in shown.iter().zip(&*zoned) {
                assert_eq!(text.parse(), Ok(*at), "{text}");
            }
        }
        tx.commit().await?;
        let input = [
            "01:02:03.5",
            "01:02:03.0000005",
            "01:02:03.00000150",
            "12:34:56.123456789",
            "23:59:59.999999999",
            "12:00:00.5000005",
        ]
        .map(String::from);
        for (text, value) in input.iter().zip(Sample::round(&input).run(db).await?) {
            assert_eq!(text.parse(), Ok(value), "{text}");
        }
        Ok(())
    }
}

#[test]
fn moments() -> Result<(), common::Error> {
    use crate::common::Cluster;
    let mut values = vec![
        i64::MIN,
        i64::MAX,
        -211_813_488_000_000_000,
        9_223_371_331_199_999_999,
        0,
        UNIX,
        59 * 86_400_000_000,
        -730_119 * 86_400_000_000,
        -730_485 * 86_400_000_000,
        -730_426 * 86_400_000_000 + 123_456,
    ];
    for epoch in [0, UNIX] {
        for power in 0..=18 {
            let step = 10i64.pow(power);
            if power < 18 {
                values.push(epoch - step);
            }
            values.push(epoch + step);
        }
    }
    let mut dates = vec![
        pg::Date(i32::MIN),
        pg::Date(i32::MAX),
        pg::Date(-2_451_545),
        pg::Date(2_145_031_948),
    ];
    let mut times = vec![
        pg::Time(0),
        pg::Time(86_400_000_000),
        pg::Time(86_399_999_999),
        pg::Time(1),
    ];
    let mut ids = vec![pg::Uuid([0; 16]), pg::Uuid([255; 16])];
    for &us in &values[4..] {
        dates.push(pg::Date(us.div_euclid(86_400_000_000) as i32));
        times.push(pg::Time(us.rem_euclid(86_400_000_000)));
    }
    ids.extend(
        values[2..]
            .iter()
            .map(|&us| pg::Uuid(i128::from(us).to_be_bytes())),
    );
    let local: Vec<_> = values.iter().copied().map(pg::Timestamp).collect();
    let zoned: Vec<_> = values.iter().copied().map(pg::Timestamptz).collect();
    let all = Moments {
        dates,
        times,
        local,
        zoned,
        ids,
    };
    let server = Cluster::start("")?;
    server.config().run(all).expect("worker")?;
    Ok(())
}

#[test]
fn forms() -> Result<(), value::Invalid> {
    assert_eq!(
        "2000-01-01 00:00:00".parse::<pg::Timestamp>()?,
        pg::Timestamp(0)
    );
    for text in [
        "2000-01-01t00:00:00Z",
        "2000-01-01 00:00:00z",
        "2000-01-01T07:00:00+07",
        "2000-01-01T05:30:00+05:30",
        "1999-12-31T20:30:00-03:30",
        "1999-12-31T23:59:59.9999995Z",
    ] {
        assert_eq!(text.parse::<pg::Timestamptz>()?, pg::Timestamptz(0));
    }
    let id = "00112233-4455-6677-8899-AABBCCDDEEFF".parse::<pg::Uuid>()?;
    assert_eq!(id, "00112233445566778899aabbccddeeff".parse::<pg::Uuid>()?);
    assert_eq!(id.0, 0x00112233445566778899aabbccddeeffu128.to_be_bytes());
    Ok(())
}

fn refuse<T: std::str::FromStr<Err = value::Invalid>>(name: &'static str, texts: &[&str]) {
    for text in texts {
        assert!(
            matches!(text.parse::<T>(), Err(e) if e == value::Invalid(name)),
            "{text}"
        );
    }
}

#[test]
fn invalid() {
    refuse::<pg::Date>(
        "date",
        &[
            "",
            "0000-01-01",
            "02000-01-01",
            "001-01-01",
            "2000-02-30",
            "1900-02-29",
            "2000-13-01",
            "2000-1-01",
            "2000-01-1",
            "2000-01-01 ",
            " 2000-01-01",
            "4714-11-23 BC",
            "5874898-01-01",
            "2000-01-01x",
        ],
    );
    refuse::<pg::Time>(
        "time",
        &[
            "25:00:00",
            "24:00:00.000001",
            "01:60:00",
            "01:00:60",
            "12:00",
            "1:01:01",
            "10:1:01",
            "11:11:1",
            "11:11:11.",
            "11:11:11.1234567890",
            "11:11:11Z",
            "infinity",
        ],
    );
    refuse::<pg::Timestamp>(
        "timestamp",
        &[
            "2000-01-01",
            "2000-01-01T00:00:00Z",
            "2000-01-01x00:00:00",
            "294276-12-31T23:59:59.9999995",
            "4714-11-23T23:59:59 BC",
        ],
    );
    refuse::<pg::Timestamptz>(
        "timestamptz",
        &[
            "2000-01-01T00:00:00",
            "2000-01-01T00:00:00+16",
            "2000-01-01T00:00:00+01:60",
            "2000-01-01T00:00:00+0100",
            "2000-01-01T00:00:00Z ",
            "2000-01-01T00:00:00-1",
            "294276-12-31T23:59:59-01:00",
            "4714-11-24T00:00:00+01 BC",
        ],
    );
    refuse::<pg::Uuid>(
        "uuid",
        &[
            "00112233-445566778899aabbccddeeff",
            "00112233445566778899aabbccddeefg",
            "00112233445566778899aabbccddeef",
            "00112233-4455-6677-8899-aabbccddeeff ",
            "00112233_4455-6677-8899-aabbccddeeff",
        ],
    );
    assert_eq!(
        value::Invalid("uuid").to_string(),
        "invalid input syntax for type uuid"
    );
}

#[test]
fn system() -> Result<(), value::Invalid> {
    use std::time::{Duration, SystemTime, UNIX_EPOCH};
    for (nanos, us) in [(-1, -1), (-1_000_000_001, -1_000_001), (999, 0), (1000, 1)] {
        let instant = UNIX_EPOCH - Duration::from_secs(2)
            + Duration::from_nanos((2_000_000_000 + nanos) as u64);
        let value = pg::Timestamptz::try_from(instant)?;
        assert_eq!(value, pg::Timestamptz(UNIX + us));
        assert_eq!(
            SystemTime::try_from(value)?,
            instant - Duration::from_nanos((nanos - us * 1000) as u64)
        );
    }
    for us in [
        i64::MIN,
        i64::MAX,
        -211_813_488_000_000_001,
        9_223_371_331_200_000_000,
    ] {
        assert!(SystemTime::try_from(pg::Timestamptz(us)).is_err());
    }
    for us in [-211_813_488_000_000_000, 9_223_371_331_199_999_999] {
        let value = pg::Timestamptz(us);
        assert_eq!(
            pg::Timestamptz::try_from(SystemTime::try_from(value)?)?,
            value
        );
    }
    assert!(pg::Timestamptz::try_from(UNIX_EPOCH - Duration::from_secs(211_000_000_000)).is_err());
    Ok(())
}
