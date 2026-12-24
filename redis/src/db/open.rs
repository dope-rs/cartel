use crate::lane;
use dope_fiber::ask::hold;
use std::{pin, task};

pub(super) struct Open<Q> {
    pub(super) keep: Q,
    pub(super) most: u32,
}

impl<Q> dope_fiber::Op for Open<Q>
where
    Q: dope_fiber::Op<Output = Result<(hold::Hold<lane::Redis>, ()), crate::Error>> + Unpin,
{
    type Output = Result<crate::Connection, crate::Error>;

    fn poll(
        self: pin::Pin<&mut Self>,
        turn: &mut dope_fiber::Turn<'_>,
    ) -> task::Poll<Self::Output> {
        use crate::db::database::Connection;
        let Self { keep, most } = self.get_mut();
        let most = *most;
        let open = pin::Pin::new(keep).poll(turn);
        open.map_ok(|(hold, ())| Connection { hold, most })
    }
}
