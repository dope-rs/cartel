pub trait Presence {
    type Wrap<T>;
    type Or<R: Presence>: Presence;
    type And<R: Presence>: Presence;
}

impl Presence for () {
    type Wrap<T> = T;
    type Or<R: Presence> = R;
    type And<R: Presence> = Self;
}

impl<T> Presence for Option<T> {
    type Wrap<U> = Option<U>;
    type Or<R: Presence> = Self;
    type And<R: Presence> = R;
}
