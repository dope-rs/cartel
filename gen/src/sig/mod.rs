mod mode;
mod param;
mod slots;

pub(crate) use mode::Mode;
pub(crate) use param::{Names, Params};
pub(crate) use slots::Slots;

type Pair = (proc_macro2::TokenStream, proc_macro2::TokenStream);

pub(crate) type Target<'a> = (&'a syn::Path, &'a syn::ImplItemFn, &'a syn::Visibility);

pub(crate) struct Code {
    pub(crate) params: Params,
    pub(crate) sql: proc_macro2::TokenStream,
    pub(crate) calls: proc_macro2::TokenStream,
    pub(crate) result: proc_macro2::TokenStream,
}

pub(crate) fn group(pairs: Vec<Pair>) -> Pair {
    let (mut types, mut values) = (quote::quote!(()), quote::quote!(()));
    for (ty, value) in pairs.into_iter().rev() {
        types = quote::quote!((#ty, #types));
        values = quote::quote!((#value, #values));
    }
    (types, values)
}
