//! what stands at the root: a long question, the places of a catalog, and why a statement is refused

use o3::data::bytes::write;
use std::cell;

/// so many letters; without room for them it says how many bytes are lacking, the truth or less
struct Text {
    size: usize,
    says: usize,
    count: cell::Cell<usize>,
}

#[derive(Debug, Eq, PartialEq)]
enum Lack {
    Room(usize),
    Over(usize),
    Bad,
}

impl cartel_core::Write for Text {
    const MOST: usize = 1_000;
    type Error = Lack;

    fn write(&self, out: &mut write::Window<'_>) -> Result<(), Lack> {
        use o3::data::bytes::write::Scribe as _;
        self.count.update(|count| count + 1);
        if self.size == 0 {
            return Err(Lack::Bad);
        }
        let text = (b'a'..=b'z').cycle().take(self.size).collect::<Vec<_>>();
        out.put(&text[..]).map_err(|_full| Lack::Room(self.says))
    }

    fn need(error: &Lack, count: usize) -> Option<usize> {
        match error {
            Lack::Room(need) => Some(count + need),
            _ => None,
        }
    }

    fn over(need: usize) -> Lack {
        Lack::Over(need)
    }
}

/// a question that has no room is written whole and goes out in pieces, however little it says of what it lacks
#[test]
fn long() {
    // how often it was written, and its pieces in rooms of ten letters
    let say = |size, says| {
        use cartel_core::Long;
        let (text, long) = (
            Text {
                size,
                says,
                count: cell::Cell::new(0),
            },
            Long::default(),
        );
        let (mut said, mut from) = (Vec::new(), 0);
        let end = loop {
            use dope::queue::Space;
            let (mut room, mut end) = ([0; 10], 0);
            let next = long.note(&text, from, &mut Space::new(&mut room, &mut end));
            said.push(String::from_utf8_lossy(&room[..end as usize]).into_owned());
            match next {
                Ok(Some(next)) => from = next,
                end => break end.map(|_| said),
            }
        };
        (text.count.get(), end)
    };
    let pieces = |pieces: &[&str]| Ok(pieces.iter().map(ToString::to_string).collect());
    assert_eq!(say(10, 1), (1, pieces(&["abcdefghij"])));
    for (says, count) in [(1, 3), (21, 2)] {
        let whole = pieces(&["abcdefghij", "klmnopqrst", "u"]);
        assert_eq!(say(21, says), (count, whole));
    }
    for (says, count) in [(1, 8), (1_000, 2)] {
        let (written, whole) = say(1_000, says);
        assert_eq!((written, whole.expect("the most").len()), (count, 100));
    }
    assert_eq!(say(1_001, 1), (8, Err(Lack::Over(1))));
    assert_eq!(say(1_001, 1_001), (1, Err(Lack::Over(1_001))));
    assert_eq!(say(0, 1), (1, Err(Lack::Bad)));
}

struct Model;

struct Third;

impl cartel_core::Query for Third {
    type Model = Model;
    type Params<'a> = ();
    type Answer = ();
    const INDEX: usize = 2;
    const NAME: &str = "Model.third";
    const SQL: &str = "";
}

struct Shop<const FIRST: usize>;

impl<const FIRST: usize> cartel_core::Holds<Model> for Shop<FIRST> {
    const FIRST: usize = FIRST;
}

#[test]
fn places() {
    use cartel_core::{Place, Places};
    use std::panic::catch_unwind;
    const LISTS: &[&[char]] = &[&['a'], &[], &['b', 'c', 'd'], &['e']];
    let mut places = Places::new(LISTS);
    let mut all = Vec::new();
    while let Some(place) = places.next() {
        all.push((place.at, *place.item));
    }
    assert_eq!(all, [(0, 'a'), (1, 'b'), (2, 'c'), (3, 'd'), (4, 'e')]);
    assert_eq!(Place::count(LISTS), 5);
    for (place, want) in [
        (Place::of::<Shop<0>, Third>(LISTS), all[2]),
        (Place::of::<Shop<2>, Third>(LISTS), all[4]),
    ] {
        assert_eq!((place.at, *place.item), want);
    }
    assert!(catch_unwind(|| Place::of::<Shop<3>, Third>(LISTS).at).is_err());
    let most = vec![0_u8; 65_534];
    assert_eq!(Place::count(&[&most]), most.len());
    assert!(catch_unwind(|| Place::count(&[&most, &[1]])).is_err());
}

/// each cause is kept once for good, and no more than 64 of them
#[test]
fn causes() {
    use cartel_core::Causes;
    use std::ptr::eq;
    static REST: u32 = u32::MAX;
    let mut causes = Causes::new(&REST);
    let all = (0..64).map(|n| causes.keep(n)).collect::<Vec<_>>();
    assert!(all.iter().copied().eq(&(0..64).collect::<Vec<u32>>()));
    assert!(eq(causes.keep(7), all[7]));
    assert!(eq(causes.keep(64), &REST));
}

#[test]
fn refusals() {
    use cartel_core::{Refusal, Refusals};
    let refusal = |sql| Refusal {
        name: "Task.find",
        sql,
        why: "no table".into(),
    };
    let one = Refusals::from(vec![refusal("")]).to_string();
    assert_eq!(
        one,
        "the program does not fit its database in 1 place\nTask.find: no table"
    );
    let two = Refusals::from(vec![refusal("SELECT 1"), refusal("")]);
    assert_eq!(two[0].sql, "SELECT 1");
    assert_eq!(
        two.to_string(),
        "the program does not fit its database in 2 places\nTask.find: no table\n    SELECT 1\nTask.find: no table"
    );
}
