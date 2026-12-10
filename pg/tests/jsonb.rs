use cartel_pg::{Identifier, Jsonb, Ltree, Text};
use dope_test::alloc::Tracker;
use o3::alloc;
use std::{
    array,
    hash::{BuildHasher, BuildHasherDefault, DefaultHasher},
    io::Write as _,
    mem,
};

#[global_allocator]
static ALLOCATOR: Tracker = Tracker::new();

#[test]
fn reuses_string_storage() {
    const SOURCE: &str = "잎한글e\u{301}";
    let mut sources: [String; 3] = array::from_fn(|_| {
        let mut source = String::with_capacity(1024);
        source.push_str(SOURCE);
        source
    });
    let pointers = sources.each_ref().map(|source| source.as_ptr());
    let bytes = sources.iter().map(String::capacity).sum::<usize>();
    let [name, text, json] = &mut sources;
    let ((name, text, json), counts) = Tracker::measure(|| {
        (
            Identifier::try_from(name).expect("identifier transfer"),
            Text::from(text),
            Jsonb::from(mem::take(json)),
        )
    });
    assert_eq!(counts, [0; 4]);
    let views: [&str; 3] = [&name, &text, &json];
    for (view, pointer) in views.into_iter().zip(pointers) {
        assert_eq!(view, SOURCE);
        assert_eq!(view.as_ptr(), pointer);
    }
    let mut buf = [0; 20];
    let (done, count) =
        Tracker::count(|| write!(&mut buf[..], "{text:·^5.3}|{:.2}", Ltree::from(SOURCE)));
    done.expect("write into slice");
    assert_eq!(count, 0);
    assert_eq!(buf.as_slice(), "·잎한글·|잎한".as_bytes());
    assert!(
        sources
            .iter()
            .all(|source| source.is_empty() && source.capacity() == 0)
    );
    let ((), counts) = Tracker::measure(|| drop((name, text, json)));
    assert_eq!(counts, [0, 0, 3, bytes]);

    let mut source = String::with_capacity(1024);
    let bytes = source.capacity();
    let (text, counts) = Tracker::measure(|| Text::from(&mut source));
    assert!(text.is_empty() && source.is_empty() && source.capacity() == 0);
    assert_eq!(counts, [0, 0, 1, bytes]);
    let ((), counts) = Tracker::measure(|| drop(text));
    assert_eq!(counts, [0; 4]);
}

#[test]
fn clones_ltree() {
    let tree = Ltree::from(String::from("a.b"));
    let copy = tree.clone();
    assert_ne!(copy.as_ptr(), tree.as_ptr());
    let hash = BuildHasherDefault::<DefaultHasher>::new();
    assert_eq!(hash.hash_one(copy), hash.hash_one("a.b"));
    assert!(Ltree::default().is_empty());
}

#[test]
fn shares_text_storage() {
    let value = Jsonb::from(String::from("{}"));
    let pointer = value.as_ptr();
    let shared = Tracker::fail_after(0, || value.try_share());
    let Err((value, alloc::Exhausted)) = shared else {
        assert!(shared.is_err(), "header allocation must fail");
        return;
    };
    assert_eq!((value.as_ref(), value.as_ptr()), ("{}", pointer));

    let (owner, count) = Tracker::count(|| value.try_share().expect("retry sharing"));
    assert_eq!(count, 1);
    let (copy, count) = Tracker::count(|| owner.try_clone().expect("retain owner"));
    drop(owner);
    assert_eq!(
        (copy.as_ref(), copy.as_param().as_ptr(), count),
        ("{}", pointer, 0)
    );

    let (empty, count) = Tracker::count(|| Text::from(String::new()).try_share());
    assert!(empty.expect("empty owner").is_empty());
    assert_eq!(count, 0);
}
