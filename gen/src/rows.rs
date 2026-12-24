use crate::backend;
use std::ops;

pub(crate) const TUPLES: ops::RangeInclusive<usize> = 1..=6;
const PARTS: usize = 16;

type Pair = (proc_macro2::TokenStream, proc_macro2::TokenStream);

pub(crate) fn tree(mut items: Vec<Pair>) -> Pair {
    loop {
        let mut level = Vec::with_capacity(items.len().div_ceil(PARTS));
        for part in items.chunks(PARTS) {
            let (types, values): (Vec<_>, Vec<_>) = part.iter().cloned().unzip();
            level.push((quote::quote!((#(#types,)*)), quote::quote!((#(#values,)*))));
        }
        if let [_] = level.as_slice()
            && let Some(root) = level.pop()
        {
            return root;
        }
        items = level;
    }
}

pub(crate) fn tuples(dialect: backend::Dialect) -> proc_macro2::TokenStream {
    let pg = dialect.is_pg();
    let mut types = Vec::with_capacity(PARTS);
    let result = quote::quote!(::core::result::Result);
    let cause = quote::quote!(crate::value::Cause);
    let lent = |ty| pg.then(|| quote::quote!(type Lent = #ty;));
    let own = lent(quote::quote!(T));
    let some = lent(quote::quote!(::core::option::Option<T::Lent>));
    let picked = lent(quote::quote!(R::Lent));
    let mut items = quote::quote! {
        impl<T: crate::value::Value> Read for T {
            type Parts = T;
            #own
            type View<'l> = T::View<'l>;
            type Own = T;
            fn view(parts: <Self::Parts as Part>::View<'_>) -> Self::View<'_> {
                parts
            }
            fn own(view: Self::View<'_>) -> #result<T, #cause> {
                T::own(view)
            }
        }

        impl<T: Read> Read for ::core::option::Option<T> {
            type Parts = ::core::option::Option<T::Parts>;
            #some
            type View<'l> = ::core::option::Option<T::View<'l>>;
            type Own = ::core::option::Option<T::Own>;
            fn view(parts: <Self::Parts as Part>::View<'_>) -> Self::View<'_> {
                parts.map(T::view)
            }
            fn own(view: Self::View<'_>) -> #result<Self::Own, #cause> {
                view.map(T::own).transpose()
            }
        }

        impl<Q: crate::sql::Project, R: Read<Own = Q::Fields>> Read for crate::sql::Select<Q, R> {
            type Parts = R::Parts;
            #picked
            type View<'l> = R::View<'l>;
            type Own = Q::Row;
            fn view(parts: <Self::Parts as Part>::View<'_>) -> Self::View<'_> {
                R::view(parts)
            }
            fn own(view: Self::View<'_>) -> #result<Self::Own, #cause> {
                #result::Ok(Q::project(R::own(view)?))
            }
        }
    };
    for n in 1..=PARTS {
        use quote::format_ident;
        use syn::Index;
        types.push(format_ident!("T{n}"));
        let at = (0..n).map(Index::from).collect::<Vec<_>>();
        items.extend(TUPLES.contains(&n).then(|| {
            let lent = lent(quote::quote!((#(#types::Lent,)*)));
            quote::quote! {
                impl<#(#types: Read),*> Read for (#(#types,)*) {
                    type Parts = (#(#types::Parts,)*);
                    #lent
                    type View<'l> = (#(#types::View<'l>,)*);
                    type Own = (#(#types::Own,)*);
                    fn view(parts: <Self::Parts as Part>::View<'_>) -> Self::View<'_> {
                        (#(#types::view(parts.#at),)*)
                    }
                    fn own(view: Self::View<'_>) -> #result<Self::Own, crate::value::Cause> {
                        #result::Ok((#(#types::own(view.#at)?,)*))
                    }
                }
            }
        }));
        let part = if pg {
            let views = (1..=n).map(|at| format_ident!("t{at}")).collect::<Vec<_>>();
            let reads = (1..=n).map(|at| {
                let (view, own, rest) = (&views[at - 1], &types[at - 1], &types[at..]);
                let behind = quote::quote!(const { 0 #(+ #rest::LEAST)* });
                quote::quote! {
                    let least = if SURE { after + #behind } else { 0 };
                    let (#view, fields) = #own::read::<SURE>(fields, ear, least)?;
                }
            });
            quote::quote! {
                const LEAST: usize = 0 #(+ #types::LEAST)*;
                #[inline(always)]
                fn read<'r, 'l: 'r, const SURE: bool>(
                    fields: Fields<'l>,
                    ear: E::At<'r>,
                    after: usize,
                ) -> #result<(Self::View<'r>, Fields<'l>), (usize, #cause)> {
                    #(#reads)*
                    #result::Ok(((#(#views,)*), fields))
                }
            }
        } else {
            quote::quote! {
                fn read<'l>(fields: &mut impl Take<'l>) -> #result<Self::View<'l>, #cause> {
                    #result::Ok((#(#types::read(fields)?,)*))
                }
            }
        };
        let (base, ear, leaf) = if pg {
            let ear = quote::quote!(E: Ear,);
            (quote::quote!(Part<E>), Some(ear), quote::quote!(Leaf))
        } else {
            (quote::quote!(Part), None, quote::quote!(crate::Class))
        };
        items.extend(quote::quote! {
            impl<#(#types: #base,)* #ear> #base for (#(#types,)*) {
                type View<'l> = (#(#types::View<'l>,)*);
                const COLUMNS: crate::sql::Column<#leaf> = crate::sql::Column::Group {
                    items: &[#(#types::COLUMNS),*],
                    null: false,
                };
                #part
            }
        });
    }
    items
}
