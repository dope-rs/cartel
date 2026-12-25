//! numbers of a range as columns, arguments and fields of an argument

use o3::proof::range;

pub mod common;

#[derive(Debug, PartialEq, pg::Table)]
#[table("carts")]
struct Cart {
    id: i64,
    count: range::I32<1, 100>,
    most: Option<range::I64<1, 100>>,
}

/// what a page asks for: each field takes its type from the column beside it
struct Page {
    after: Option<i64>,
    least: range::I32<1, 100>,
    most: Option<range::I64<1, 100>>,
    limit: range::I64<1, 100>,
}

#[pg::queries]
impl Cart {
    fn add(cart: &Cart) -> Cart {
        Self::insert(cart).returning()
    }

    fn page(page: &Page) -> Vec<Cart> {
        Self::select()
            .filter(|c| page.after.is_null() || c.id > page.after)
            .filter(|c| c.count >= page.least)
            .filter(|c| page.most.is_null() || c.most == page.most)
            .order_by(|c| c.id)
            .limit(page.limit)
    }

    fn grow(id: i64, by: range::I32<1, 100>) -> u64 {
        Self::update(|c| c.count = c.count + by).filter(|c| c.id == id)
    }
}

struct Shop;

#[dope_fiber::service]
impl Shop {
    async fn serve(&mut self, db: pg::Database<Cart>) -> Result<(), pg::Error> {
        let cart = |id| Cart {
            id,
            count: range::I32::fixed::<60>(),
            most: Some(range::I64::fixed::<9>()),
        };
        for id in 1..=3 {
            assert_eq!(Cart::add(&cart(id)).run(db).await?, cart(id));
        }
        let page = Page {
            after: Some(1),
            least: range::I32::fixed::<60>(),
            most: Some(range::I64::fixed::<9>()),
            limit: range::I64::fixed::<1>(),
        };
        assert_eq!(Cart::page(&page).run(db).await?, [cart(2)]);
        let by = range::I32::fixed::<41>();
        assert_eq!(Cart::grow(2, by).run(db).await?, 1);
        let Err(away) = Cart::page(&page).run(db).await else {
            panic!("101 of 100")
        };
        assert!(away.to_string().contains("integer 101"), "{away}");
        Ok(())
    }
}

#[test]
fn shop() {
    use crate::common::Cluster;
    let table = "CREATE TABLE carts (id bigint PRIMARY KEY, count integer NOT NULL, most bigint)";
    let server = Cluster::start(table).expect("PostgreSQL");
    server.config().run(Shop).expect("answers");
}
