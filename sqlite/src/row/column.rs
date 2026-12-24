use cartel_core::sql;

pub(crate) type Column = sql::Column<crate::Class>;

pub(crate) const fn is_same(one: &Column, two: &Column) -> bool {
    let mut at = 0;
    loop {
        use cartel_core::sql::Pair;
        match one.pair(two, at) {
            Pair::Leaves(a, b) if *a as u8 == *b as u8 => {}
            Pair::Same => {}
            Pair::End => return true,
            Pair::Leaves(..) | Pair::Apart => return false,
        }
        at += 1;
    }
}
