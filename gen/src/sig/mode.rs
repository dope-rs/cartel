use crate::{backend, ext};
use syn::spanned::Spanned as _;

#[derive(Clone, Copy)]
pub(crate) enum Mode<'a> {
    Done,
    Count,
    One(&'a syn::Type),
    First(&'a syn::Type),
    Vec(&'a syn::Type),
    Rows(&'a syn::Type),
    Stream(&'a syn::Type),
}

impl<'a> Mode<'a> {
    pub(crate) fn declared(output: &'a syn::Type) -> Self {
        use crate::ext::is_byte;
        if matches!(output, syn::Type::Tuple(t) if t.elems.is_empty()) {
            Self::Done
        } else if matches!(output, syn::Type::Path(p) if p.path.is_ident("u64")) {
            Self::Count
        } else if let Some(row) = ext::inner(output, "Vec").filter(|ty| !is_byte(ty)) {
            Self::Vec(row)
        } else if let Some(row) = ext::inner(output, "Rows") {
            Self::Rows(row)
        } else if let Some(row) = ext::inner(output, "Stream") {
            Self::Stream(row)
        } else if let Some(row) = ext::inner(output, "Option") {
            Self::First(row)
        } else {
            Self::One(output)
        }
    }

    pub(crate) fn answer(
        self,
        target: &syn::Path,
        dialect: backend::Dialect,
        output: &syn::Type,
        project: Option<proc_macro2::TokenStream>,
        selected: Option<proc_macro2::TokenStream>,
        checks: &mut proc_macro2::TokenStream,
    ) -> syn::Result<proc_macro2::TokenStream> {
        use quote::quote_spanned;
        let sql = quote::quote!(#dialect::sql);
        let words = dialect.words();
        let text = quote::quote!({ const TEXT: &str = <#target as #dialect::Query>::SQL; #words });
        if matches!(self, Self::One(_) | Self::Done) {
            checks.extend(quote_spanned! {output.span()=>
                assert!(!#text.is_optional(),
                    "ON CONFLICT DO NOTHING may write no row, declare u64, Option<T> or Vec<T>");
            });
        }
        let (kind, ty, own) = match self {
            Self::Count => return Ok(quote::quote!(#sql::Count)),
            Self::Done if selected.is_some() => return Ok(quote::quote!(#sql::Done<true>)),
            Self::Done => return Ok(quote::quote!(#sql::Done<{ #text.verb().is_counted() }>)),
            Self::Vec(row) => (quote::quote!(All), row, true),
            Self::Rows(row) => (quote::quote!(All), row, false),
            Self::Stream(row) => (quote::quote!(Stream), row, false),
            Self::First(ty) | Self::One(ty) => {
                let kind = match self {
                    Self::First(_) => quote::quote!(First),
                    _ => quote::quote!(One),
                };
                let lent = ext::inner(ty, "Row");
                if ext::inner(ty, "Rows").is_some() || lent.is_some() && !dialect.is_pg() {
                    let reason = if dialect.is_pg() {
                        "declare Row<T> or T for a single row"
                    } else {
                        "declare T for a single row"
                    };
                    use crate::ext::reject;
                    return reject(output, reason);
                }
                (kind, lent.unwrap_or(ty), lent.is_none())
            }
        };
        if !own && !dialect.is_pg() {
            checks.extend(quote_spanned! {output.span()=>
                assert!(!#text.verb().is_write(),
                    "SQLite commits a write after its last row, declare Vec<T>");
            });
        }
        let row = match project {
            Some(project) => {
                checks.extend(quote::quote! {
                    let _: ::core::marker::PhantomData<#ty> =
                        ::core::marker::PhantomData::<<#project as #dialect::row::Read>::Own>;
                });
                project
            }
            None => quote::quote!(#ty),
        };
        if let Some(shape) = selected {
            checks.extend(quote_spanned!(output.span()=>
                assert!(#dialect::Rows::<#row>::is_same::<#shape>(),
                    "declare the selected columns in order with matching types and nullability");
            ));
        }
        let answer = quote::quote!(#sql::#kind<#row>);
        Ok(if own {
            quote::quote!(#sql::Own<#answer>)
        } else {
            answer
        })
    }
}
