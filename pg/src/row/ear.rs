use o3::data::bytes::write;

pub trait Ear {
    type At<'l>: Copy;
}

impl Ear for () {
    type At<'l> = ();
}

impl Ear for write::Jury {
    type At<'l> = &'l Self;
}
