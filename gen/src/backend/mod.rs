use syn::parse;

pub(crate) mod postgres;
pub(crate) mod sqlite;

#[derive(Clone, Copy)]
pub(crate) enum Dialect {
    Postgres,
    Sqlite,
}

impl quote::ToTokens for Dialect {
    fn to_tokens(&self, tokens: &mut proc_macro2::TokenStream) {
        tokens.extend(match self {
            Self::Postgres => quote::quote!(::pg),
            Self::Sqlite => quote::quote!(::sqlite),
        });
    }
}

impl parse::Parse for Dialect {
    fn parse(input: parse::ParseStream<'_>) -> syn::Result<Self> {
        use syn::Ident;
        let name = input.parse::<Ident>()?;
        if name == "Postgres" {
            Ok(Self::Postgres)
        } else if name == "Sqlite" {
            Ok(Self::Sqlite)
        } else {
            use crate::ext::reject;
            reject(name, "expected Postgres or Sqlite")
        }
    }
}

impl Dialect {
    pub(crate) const fn is_pg(self) -> bool {
        matches!(self, Self::Postgres)
    }

    pub(crate) const fn prefix(self) -> char {
        if self.is_pg() { '$' } else { '?' }
    }

    pub(crate) fn words(self) -> proc_macro2::TokenStream {
        let lite = !self.is_pg();
        quote::quote!(#self::sql::Words::<#lite>(TEXT))
    }

    pub(crate) fn text(self, expr: &syn::Expr) -> proc_macro2::TokenStream {
        use crate::backend::sqlite::raw;
        match self {
            Self::Postgres => quote::quote!(#expr),
            Self::Sqlite => raw(expr),
        }
    }

    pub(crate) fn own(
        self,
        args: parse::ParseStream<'_>,
    ) -> syn::Result<Option<proc_macro2::TokenStream>> {
        use crate::backend::{postgres::most, sqlite::models};
        match self {
            Self::Postgres => most(args),
            Self::Sqlite => models(args).map(|()| None),
        }
    }

    pub(crate) fn catalog(
        self,
        groups: &[syn::Type],
        own: Option<proc_macro2::TokenStream>,
    ) -> proc_macro2::TokenStream {
        match self {
            Self::Postgres => postgres::catalog(groups, own),
            Self::Sqlite => sqlite::catalog(groups),
        }
    }

    pub(crate) fn read(self, last: &syn::Path, others: &[syn::Path]) -> proc_macro2::TokenStream {
        use crate::backend::postgres::read;
        match self {
            Self::Postgres => read(last, others),
            Self::Sqlite => proc_macro2::TokenStream::new(),
        }
    }

    pub(crate) fn calls(
        self,
        attrs: Vec<syn::Attribute>,
        raw: bool,
    ) -> syn::Result<Option<proc_macro2::TokenStream>> {
        match self {
            Self::Postgres => postgres::calls(attrs, raw),
            Self::Sqlite => sqlite::calls(&attrs).map(|()| None),
        }
    }
}
