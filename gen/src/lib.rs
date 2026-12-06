extern crate proc_macro;

mod backend;
mod database;
mod dialect;
mod ext;
mod redis;

#[proc_macro]
pub fn redis_commands(input: proc_macro::TokenStream) -> proc_macro::TokenStream {
    redis::expand(syn::parse_macro_input!(input as syn::ItemTrait))
        .unwrap_or_else(syn::Error::into_compile_error)
        .into()
}

#[proc_macro]
pub fn transaction(input: proc_macro::TokenStream) -> proc_macro::TokenStream {
    redis::transaction(input.into())
        .unwrap_or_else(syn::Error::into_compile_error)
        .into()
}

fn database(dialect: database::Dialect, input: proc_macro::TokenStream) -> proc_macro::TokenStream {
    let tokens = proc_macro2::TokenStream::from(input);
    let (source, fault) = match syn::parse2::<syn::File>(tokens.clone()) {
        Ok(file) => (file, None),
        Err(error) => {
            let fault = error.into_compile_error();
            let Some(file) = ext::members(tokens).and_then(|fixed| syn::parse2(fixed).ok()) else {
                return fault.into();
            };
            (file, Some(fault))
        }
    };
    if let Some(attr) = source.attrs.first() {
        return syn::Error::new_spanned(
            attr,
            "database input contains declarations, not inner attributes",
        )
        .to_compile_error()
        .into();
    }
    match database::expand(dialect, source.items) {
        Ok(mut tokens) => {
            tokens.extend(fault);
            tokens.into()
        }
        Err(error) => error.to_compile_error().into(),
    }
}

#[proc_macro]
pub fn pg_expressions(input: proc_macro::TokenStream) -> proc_macro::TokenStream {
    let group = syn::parse_macro_input!(input as syn::ItemTrait);
    let name = group.ident;
    let mut methods = proc_macro2::TokenStream::new();
    for item in group.items {
        let syn::TraitItem::Fn(syn::TraitItemFn { sig, .. }) = item else {
            return syn::Error::new_spanned(item, "expected an expression signature")
                .into_compile_error()
                .into();
        };
        let target = match sig.inputs.iter().nth(1) {
            None => quote::quote!(impl #name<()>),
            Some(syn::FnArg::Typed(arg)) if let syn::Type::Reference(borrow) = &*arg.ty => {
                let ty = borrow.elem.as_ref();
                let param = sig.generics.type_params().find(
                    |param| matches!(ty, syn::Type::Path(path) if path.path.is_ident(&param.ident)),
                );
                if let Some(param) = param {
                    let bounds = &param.bounds;
                    quote::quote!(impl<Operand: #bounds> #name<Operand>)
                } else {
                    quote::quote!(impl #name<#ty>)
                }
            }
            Some(arg) => {
                return syn::Error::new_spanned(arg, "expected a borrowed SQL operand")
                    .into_compile_error()
                    .into();
            }
        };
        methods.extend(quote::quote!(#target { pub #sig { match self.0 {} } }));
    }
    methods.into()
}

#[doc(hidden)]
#[proc_macro_attribute]
pub fn pg_text(
    target: proc_macro::TokenStream,
    item: proc_macro::TokenStream,
) -> proc_macro::TokenStream {
    let target = syn::parse_macro_input!(target as syn::Expr);
    let item = syn::parse_macro_input!(item as syn::ItemStruct);
    let name = &item.ident;
    quote::quote! {
        #[repr(transparent)]
        #[derive(Debug, PartialEq, Eq, PartialOrd, Ord)]
        #item

        impl<S> From<Value<S>> for #name<S> {
            fn from(value: Value<S>) -> Self { Self(value) }
        }
        impl From<&mut String> for #name {
            fn from(source: &mut String) -> Self { Self(Value(crate::take_text(source))) }
        }
        impl<S: AsRef<[u8]>> #name<S> {
            pub fn as_param(&self) -> #name<&str> {
                #name(Value((self.0.as_str(), ThreadBound::NEW)))
            }
        }
        impl crate::schema::sealed::Sealed for #name<&str> {}
        impl crate::expr::input::Input for #name<&str> {
            type Base = #name;
            type Null = ();
        }
        impl<S: AsRef<[u8]>> ops::Deref for #name<S> {
            type Target = str;
            fn deref(&self) -> &str { self.0.as_str() }
        }
        impl<S: AsRef<[u8]>> AsRef<str> for #name<S> {
            fn as_ref(&self) -> &str { self }
        }
        impl<S: AsRef<[u8]>> PartialEq<str> for #name<S> {
            fn eq(&self, other: &str) -> bool { self.as_ref() == other }
        }
        impl<S: AsRef<[u8]>> PartialEq<&str> for #name<S> {
            fn eq(&self, other: &&str) -> bool { self.as_ref() == *other }
        }
        impl #name<Bytes<'_, '_>> {
            pub fn try_owned(self) -> Result<#name<storage::Shared>, (Self, storage::AllocError)> {
                self.0.try_owned()
            }
        }
        impl Field for #name {
            type View<'r> = &'r str;
            type Storage = Self;
            const TARGET: desc::Target = #target;
            const FORMAT: u16 = <Self as Param>::FORMAT;
            const DYNAMIC_TYPES: u8 = match <Self as Field>::TARGET {
                desc::Target::Ltree => desc::DYNAMIC_LTREE,
                _ => 0,
            };
            fn read<'r>(column: Column<'r>) -> Result<&'r str, Reason> {
                let text = match <Self as Field>::TARGET {
                    desc::Target::Exact(desc::JSONB) => column.json()?,
                    _ => column.text()?,
                };
                Ok(text.as_str())
            }
            fn into_owned(value: &str) -> Result<Self, Error> {
                Ok(Self(Value((Error::try_string(value)?, ThreadBound::NEW))))
            }
        }
        impl Store<#name> for #name {
            type Output<'p, 'd: 'p> = #name<Bytes<'p, 'd>>;
            fn keep<'r, 'p, 'd: 'p>(input: Input<'r, 'p, 'd, &'r str>) -> Result<Self::Output<'p, 'd>, Error> {
                keep_text(input)
            }
        }
    }.into()
}

#[proc_macro]
pub fn pg_scalars(input: proc_macro::TokenStream) -> proc_macro::TokenStream {
    use quote::quote;
    let owner = syn::parse_macro_input!(input as syn::Ident);
    let params = match owner.to_string().as_str() {
        "Param" => true,
        "Scalar" => false,
        _ => {
            return syn::Error::new(owner.span(), "expected Param or Scalar")
                .into_compile_error()
                .into();
        }
    };
    let number = quote!(Ok(Self::from_be_bytes(*column.fixed()?)));
    let date = quote!(Ok(Self(i32::from_be_bytes(*column.fixed()?))));
    let time = quote!(<i64 as Scalar>::read(column).map(Self));
    let slices = quote!(write_with_len(out, &self.to_be_bytes()));
    let words = quote!(out.write_words(&[4i32.to_be_bytes(), self.to_be_bytes()]));
    let wrapped = quote!(self.0.payload(out));
    let mut items = proc_macro2::TokenStream::new();
    for (ty, oid, array, read, payload) in [
        (quote!(i16), 21u32, Some(1005u32), &number, &slices),
        (quote!(i32), 23, Some(1007), &number, &words),
        (quote!(i64), 20, Some(1016), &number, &slices),
        (quote!(f32), 700, Some(1021), &number, &words),
        (quote!(f64), 701, Some(1022), &number, &slices),
        (quote!(crate::Date), 1082, None, &date, &wrapped),
        (quote!(crate::Timestamp), 1114, None, &time, &wrapped),
        (quote!(crate::TimestampTz), 1184, None, &time, &wrapped),
    ] {
        if params {
            if let Some(array) = array {
                items.extend(quote! { impl Element for #ty { const ARRAY_OID: u32 = #array; } });
            }
            items.extend(quote! {
                impl #owner for #ty {
                    const OID: u32 = #oid;
                    fn payload(&self, out: &mut encode::Writer<'_>) -> Result<(), encode::Error> {
                        #payload
                    }
                }
            });
        } else {
            items.extend(quote! {
                impl #owner for #ty {
                    fn read(column: decode::Column<'_>) -> Result<Self, Reason> { #read }
                }
            });
        }
    }
    items.into()
}

#[proc_macro]
pub fn pg_rows(input: proc_macro::TokenStream) -> proc_macro::TokenStream {
    rows(database::Dialect::Postgres, input)
}

#[proc_macro]
pub fn sqlite_rows(input: proc_macro::TokenStream) -> proc_macro::TokenStream {
    rows(database::Dialect::Sqlite, input)
}

fn rows(dialect: database::Dialect, input: proc_macro::TokenStream) -> proc_macro::TokenStream {
    use quote::quote;
    use syn::punctuated::Punctuated;
    let fields = syn::parse_macro_input!(input with Punctuated::<syn::Ident, syn::Token![,]>::parse_terminated);
    let fields = fields.into_iter().collect::<Vec<_>>();
    let mut rows = proc_macro2::TokenStream::new();
    for width in 2..=fields.len() {
        let fields = &fields[..width];
        if matches!(dialect, database::Dialect::Sqlite) {
            let slots = (0..width).map(syn::Index::from);
            rows.extend(quote! {
                unsafe impl<#(#fields: Decode),*> Decode for (#(#fields,)*) {
                    const N_COLS: usize = 0 #(+ #fields::N_COLS)*;
                    type Description = (#(#fields::Description,)*);
                    type Borrowed<'row> = (#(#fields::Borrowed<'row>,)*);
                    fn borrow<'row>(reader: &mut row::raw::Reader<'row>) -> Result<Self::Borrowed<'row>, crate::Error> {
                        Ok((#(#fields::borrow(reader)?,)*))
                    }
                    fn retain<'source, 'arena, T: Copy + 'arena>(
                        value: Self::Borrowed<'source>,
                        state: &mut row::raw::Retainer<'arena, T>,
                    ) -> Result<Self::Borrowed<'arena>, crate::Error> {
                        Ok((#(#fields::retain::<T>(value.#slots, state)?,)*))
                    }
                }
            });
            continue;
        }
        let first = &fields[0];
        let desc = fields[1..].iter().fold(
            quote!(#first::Description),
            |left, right| quote!((#left, #right::Description)),
        );
        rows.extend(quote! {
            impl<#(#fields: Row),*> Row for (#(#fields,)*) {
                type Description = #desc;
                type View<'row> = (#(#fields::View<'row>,)*);
                fn decode<'row>(reader: &mut decode::RowReader<'row>) -> Result<Self::View<'row>, crate::Error> {
                    Ok((#(#fields::decode(reader)?,)*))
                }
                fn decode_owned(reader: &mut decode::RowReader<'_>) -> Result<Self, crate::Error> {
                    Ok((#(#fields::decode_owned(reader)?,)*))
                }
            }
            impl<#(#fields: retained::Retain),*> retained::Retain for (#(#fields,)*) {
                type Retained<'p, 'd: 'p> = (#(#fields::Retained<'p, 'd>,)*);
                fn retain<'p, 'd: 'p>(reader: &mut retained::Reader<'_, 'p, 'd>) -> Result<Self::Retained<'p, 'd>, crate::Error> {
                    Ok((#(#fields::retain(reader)?,)*))
                }
            }
        });
    }
    rows.into()
}

#[proc_macro]
pub fn pg_database(input: proc_macro::TokenStream) -> proc_macro::TokenStream {
    database(database::Dialect::Postgres, input)
}

#[proc_macro]
pub fn sqlite_database(input: proc_macro::TokenStream) -> proc_macro::TokenStream {
    database(database::Dialect::Sqlite, input)
}
