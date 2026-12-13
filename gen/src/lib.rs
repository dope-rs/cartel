extern crate proc_macro;

mod backend;
mod builtins;
mod database;
mod dialect;
mod ext;
mod redis;

#[proc_macro]
pub fn redis_commands(input: proc_macro::TokenStream) -> proc_macro::TokenStream {
    redis::expand(syn::parse_macro_input!(input as syn::File))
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
    builtins::methods(&syn::parse_macro_input!(input as syn::Ident))
        .unwrap_or_else(syn::Error::into_compile_error)
        .into()
}

#[doc(hidden)]
#[proc_macro_attribute]
pub fn pg_text(
    target: proc_macro::TokenStream,
    item: proc_macro::TokenStream,
) -> proc_macro::TokenStream {
    use quote::quote;
    let kind = syn::parse_macro_input!(target as syn::Ident);
    let item = syn::parse_macro_input!(item as syn::ItemStruct);
    let name = &item.ident;
    let (target, oid, reader, payload, display) = match kind.to_string().as_str() {
        "String" | "Ltree" => (
            quote!(desc::Target::#kind),
            quote!(desc::TEXT),
            quote!(text),
            quote!(self.as_ref().payload(out)),
            quote! {
                impl<S: ops::Deref<Target = str>> fmt::Display for #name<S> {
                    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                        fmt::Display::fmt(&**self, f)
                    }
                }
            },
        ),
        "Jsonb" => (
            quote!(desc::Target::Exact(desc::JSONB)),
            quote!(desc::JSONB),
            quote!(json),
            quote!(protocol::value::encode::write_jsonb(out, self.as_ref())),
            Default::default(),
        ),
        _ => {
            return syn::Error::new(kind.span(), "unknown PostgreSQL text type")
                .into_compile_error()
                .into();
        }
    };
    let (format, dynamic, sharing) = if kind == "Ltree" {
        (
            quote! {
                const FORMAT: u16 = 0;
                const SQL_CAST: &'static str = "::ltree";
            },
            quote! { const DYNAMIC_TYPES: u8 = desc::LTREE_FLAG; },
            Default::default(),
        )
    } else {
        (
            Default::default(),
            Default::default(),
            quote! {
                impl<S: Copy> Clone for #name<S> {
                    fn clone(&self) -> Self { *self }
                }
                impl #name {
                    pub fn try_share(mut self) -> Result<#name<storage::Str>, (Self, alloc::Exhausted)> {
                        match self.0.try_share() {
                            Ok(shared) => Ok(#name(shared)),
                            Err(error) => Err((self, error)),
                        }
                    }
                }
                impl #name<storage::Str> {
                    pub fn try_clone(&self) -> Result<Self, o3::mem::rc::Error> {
                        Ok(Self(self.0.try_clone()?))
                    }
                }
            },
        )
    };
    quote! {
        #[repr(transparent)]
        #[derive(Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
        #item
        #display
        #sharing

        impl<S> From<Value<S>> for #name<S> {
            fn from(value: Value<S>) -> Self { Self(value) }
        }
        impl From<String> for #name {
            fn from(value: String) -> Self { Self(crate::owned_text(value)) }
        }
        impl From<&mut String> for #name {
            fn from(source: &mut String) -> Self { std::mem::take(source).into() }
        }
        impl<'a> From<&'a str> for #name<&'a str> {
            fn from(value: &'a str) -> Self { Self(Value::from(value)) }
        }
        impl<S: ops::Deref<Target = str>> #name<S> {
            pub fn as_param(&self) -> #name<&str> {
                self.as_ref().into()
            }
        }
        impl crate::expr::input::Plain for crate::expr::Dialect<#name> {}
        impl crate::schema::sealed::Sealed for #name<&str> {}
        impl crate::expr::input::Input for #name<&str> {
            type Base = #name;
            type Null = ();
        }
        impl<S: ops::Deref<Target = str>> Param for #name<S> where Self: crate::schema::sealed::Sealed {
            const OID: u32 = #oid;
            #format
            fn payload(&self, out: &mut protocol::encode::Writer<'_>) -> Result<(), protocol::encode::Error> {
                #payload
            }
        }
        impl<S: ops::Deref<Target = str>> ops::Deref for #name<S> {
            type Target = str;
            fn deref(&self) -> &str { self.0.as_str() }
        }
        impl<S: ops::Deref<Target = str>> AsRef<str> for #name<S> {
            fn as_ref(&self) -> &str { self }
        }
        impl<S: ops::Deref<Target = str>> PartialEq<str> for #name<S> {
            fn eq(&self, other: &str) -> bool { self.as_ref() == other }
        }
        impl<S: ops::Deref<Target = str>> PartialEq<&str> for #name<S> {
            fn eq(&self, other: &&str) -> bool { self.as_ref() == *other }
        }
        impl #name<cartel_core::Text<'_, '_>> {
            pub fn try_owned(self) -> Result<#name<storage::Str>, (Self, storage::AllocError)> {
                self.0.try_owned()
            }
        }
        impl Field for #name {
            type View<'r> = &'r str;
            type Storage = Self;
            const TARGET: desc::Target = #target;
            const FORMAT: u16 = <Self as Param>::FORMAT;
            #dynamic
            fn read<'r>(column: Column<'r>) -> Result<&'r str, Reason> {
                Ok(column.#reader()?.as_str())
            }
            fn into_owned(value: &str) -> Result<Self, Error> {
                Ok(Self(Value::from(Error::try_string(value)?)))
            }
        }
        impl Store<#name> for #name {
            type Output<'p, 'd: 'p> = #name<cartel_core::Text<'p, 'd>>;
            fn keep<'r, 'p, 'd: 'p>(input: Input<'r, 'p, 'd, &'r str>) -> Result<Self::Output<'p, 'd>, Error> {
                keep_text(input)
            }
        }
    }.into()
}

#[proc_macro]
pub fn pg_scalars(input: proc_macro::TokenStream) -> proc_macro::TokenStream {
    use proc_macro2::TokenStream;
    use quote::quote;
    syn::parse_macro_input!(input as syn::parse::Nothing);
    let number = quote!(Ok(Self::from_be_bytes(*column.fixed::<{ Self::WIDTH }>()?)));
    let date = quote!(Ok(Self(i32::from_be_bytes(
        *column.fixed::<{ Self::WIDTH }>()?
    ))));
    let time = quote!(Ok(Self(i64::from_be_bytes(
        *column.fixed::<{ Self::WIDTH }>()?
    ))));
    let numeric = quote!(self.to_be_bytes());
    let wrapped = quote!(self.0.to_be_bytes());
    let binding = |ty: &TokenStream, oid: &TokenStream, payload: &TokenStream, width: usize| {
        let maximum = (width != 0).then(|| {
            let wire = width + 4;
            quote! {
                const MAX_WIRE: usize = #wire;

                fn bounded(&self, field: pattern::Field<'_, '_, Payload<Self>>) {
                    field.write::<#width>((&#payload).into());
                }
            }
        });
        let value = match width {
            0 => quote!(#payload),
            4 => quote!(out.write_words(&[4i32.to_be_bytes(), #payload])),
            _ => quote!(write_sized(out, &#payload)),
        };
        quote! {
            impl Param for #ty {
                const OID: u32 = #oid;
                #maximum
                fn payload(&self, out: &mut encode::Writer<'_>) -> Result<(), encode::Error> { #value }
            }
        }
    };
    let mut items = TokenStream::new();
    let bytes = quote!(write_sized(out, self.as_ref()));
    for (types, oid) in [
        ([quote!(str), quote!(String)], quote!(desc::TEXT)),
        ([quote!([u8]), quote!(Vec<u8>)], quote!(desc::BYTEA)),
    ] {
        for ty in types {
            items.extend(binding(&ty, &oid, &bytes, 0));
        }
    }
    for (ty, oid, array, width, read, payload) in [
        (
            quote!(bool),
            16u32,
            Some(1000u32),
            1usize,
            &quote!(column.read_bool()),
            &quote!([*self as u8]),
        ),
        (quote!(i16), 21, Some(1005), 2, &number, &numeric),
        (quote!(i32), 23, Some(1007), 4, &number, &numeric),
        (quote!(i64), 20, Some(1016), 8, &number, &numeric),
        (quote!(f32), 700, Some(1021), 4, &number, &numeric),
        (quote!(f64), 701, Some(1022), 8, &number, &numeric),
        (
            quote!(crate::Range<i32>),
            3904,
            None,
            0,
            &quote!(column.range()),
            &quote!(write_range(out, self)),
        ),
        (
            quote!(crate::Range<i64>),
            3926,
            None,
            0,
            &quote!(column.range()),
            &quote!(write_range(out, self)),
        ),
        (quote!(crate::Date), 1082, None, 4, &date, &wrapped),
        (quote!(crate::Timestamp), 1114, None, 8, &time, &wrapped),
        (quote!(crate::TimestampTz), 1184, None, 8, &time, &wrapped),
        (
            quote!(crate::Uuid),
            2950,
            None,
            16,
            &quote!(Ok(Self::from_bytes(*column.fixed::<{ Self::WIDTH }>()?))),
            &quote!(*self.as_bytes()),
        ),
    ] {
        if let Some(array) = array {
            items.extend(quote! { impl Element for #ty { const ARRAY_OID: u32 = #array; } });
        }
        items.extend(binding(&ty, &quote!(#oid), payload, width));
        items.extend(quote! {
            impl crate::expr::input::Plain for crate::expr::Dialect<#ty> {}
            impl crate::schema::Scalar for #ty {
                const WIDTH: usize = #width;
                fn read(column: crate::protocol::value::decode::Column<'_>) -> Result<Self, crate::protocol::Reason> {
                    #read
                }
            }
        });
    }
    items.into()
}

#[proc_macro]
pub fn pg_rows(input: proc_macro::TokenStream) -> proc_macro::TokenStream {
    rows::<false>(input)
}

#[proc_macro]
pub fn sqlite_rows(input: proc_macro::TokenStream) -> proc_macro::TokenStream {
    use quote::{format_ident, quote};
    let mut rows = proc_macro2::TokenStream::from(rows::<true>(input));
    for name in [
        "i8", "i16", "i32", "i64", "isize", "u8", "u16", "u32", "u64", "usize", "bool", "f32",
        "f64",
    ] {
        let ty = format_ident!("{name}");
        let read = match name {
            "f32" => quote!(row.real32()),
            "f64" => quote!(row.real64()),
            "bool" => quote!(Ok(row.integer::<i64, true>()? != 0)),
            _ => quote!(row.integer::<Self, { Self::MIN != 0 }>()),
        };
        rows.extend(quote! {
            impl Sealed for #ty {}
            impl Decode for #ty {
                type Description = Self;
                type Borrowed<'row> = Self;
                const N_COLS: usize = 1;
                fn borrow<'row>(row: &mut row::Reader<'row>) -> Result<Self, crate::Error> {
                    #read
                }
                fn retain<'source, 'arena, T: Copy + 'arena>(
                    value: Self, _: &mut row::Retainer<'arena, T>,
                ) -> Result<Self, crate::Error> {
                    Ok(value)
                }
            }
            impl row::Owned for #ty {
                fn try_own(value: Self, _: &mut usize) -> Result<Self, crate::Error> {
                    Ok(value)
                }
            }
        });
        if matches!(name, "f32" | "f64" | "bool") {
            continue;
        }
        let limit = match name {
            "u64" => Some(quote!(ParameterU64)),
            "usize" => Some(quote!(ParameterUsize)),
            _ => None,
        }
        .map(|error| {
            quote! {
                if *self > i64::MAX as Self {
                    return Err(crate::Error::#error { value: *self });
                }
            }
        });
        rows.extend(quote! {
            impl crate::ToSql for #ty {
                fn bind(&self, binder: &mut crate::sys::Binder<'_>, index: i32) -> Result<(), crate::Error> {
                    #limit
                    binder.bind_integer(index, *self as i64)
                }
            }
        });
    }
    rows.into()
}

fn rows<const SQLITE: bool>(input: proc_macro::TokenStream) -> proc_macro::TokenStream {
    use quote::quote;
    use syn::punctuated::Punctuated;
    let fields = syn::parse_macro_input!(input with Punctuated::<syn::Ident, syn::Token![,]>::parse_terminated);
    let fields = fields.into_iter().collect::<Vec<_>>();
    let mut rows = proc_macro2::TokenStream::new();
    let Some((first, rest)) = fields.split_first() else {
        return rows.into();
    };
    let mut desc = if SQLITE {
        quote!(#first::Description)
    } else {
        quote!()
    };
    for (width, field) in (2..).zip(rest) {
        let fields = &fields[..width];
        if SQLITE {
            desc = quote!((#desc, #field::Description));
            let slots: Vec<_> = (0..width).map(syn::Index::from).collect();
            rows.extend(quote! {
                impl<#(#fields: Decode),*> Sealed for (#(#fields,)*) {}
                impl<#(#fields: Decode),*> Decode for (#(#fields,)*) {
                    const N_COLS: usize = 0 #(+ #fields::N_COLS)*;
                    type Description = #desc;
                    type Borrowed<'row> = (#(#fields::Borrowed<'row>,)*);
                    fn borrow<'row>(reader: &mut row::Reader<'row>) -> Result<Self::Borrowed<'row>, crate::Error> {
                        Ok((#(#fields::borrow(reader)?,)*))
                    }
                    fn retain<'source, 'arena, T: Copy + 'arena>(
                        value: Self::Borrowed<'source>,
                        state: &mut row::Retainer<'arena, T>,
                    ) -> Result<Self::Borrowed<'arena>, crate::Error> {
                        Ok((#(#fields::retain::<T>(value.#slots, state)?,)*))
                    }
                }
                impl<#(#fields: row::Owned),*> row::Owned for (#(#fields,)*) {
                    fn try_own(value: Self::Borrowed<'_>, bytes: &mut usize) -> Result<Self, crate::Error> {
                        Ok((#(#fields::try_own(value.#slots, bytes)?,)*))
                    }
                }
            });
            continue;
        }
        let (views, _) = database::pg_views(&quote!(crate), fields, quote!((#(#fields,)*)), None);
        rows.extend(quote! {
            impl<#(#fields: Row),*> Row for (#(#fields,)*) {
                type View<'row> = (#(#fields::View<'row>,)*);
                #views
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
