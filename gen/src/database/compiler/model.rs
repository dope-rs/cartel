use crate::{
    backend,
    database::{self, bindings, compiler::scope},
    ext,
};
use std::borrow;

#[derive(Clone, Copy, PartialEq)]
pub(super) enum Null {
    Required,
    Local,
}

#[derive(Clone)]
pub(crate) struct Row<T>(pub(super) T, pub(super) Null);

#[derive(Clone)]
pub(crate) struct Model {
    pub(super) name: syn::Path,
    fields: Vec<Field>,
    selected: Columns,
}

#[derive(Clone)]
struct Field {
    key: Option<syn::Ident>,
    sql: String,
    ty: syn::Type,
    child: Option<Row<Model>>,
}

#[derive(Clone)]
enum Relation {
    Table,
    Row,
    Alias(String),
}

#[derive(Clone)]
enum Columns {
    Fields(Option<syn::Path>),
    Imported(backend::Dialect, Relation),
}

impl quote::ToTokens for Model {
    fn to_tokens(&self, tokens: &mut proc_macro2::TokenStream) {
        if matches!(self.selected, Columns::Fields(..)) {
            use crate::database::row::nest;
            let fields = self.fields.iter().map(|field| &field.ty);
            tokens.extend(nest(&fields.collect::<Vec<_>>()));
        } else {
            self.name.to_tokens(tokens);
        }
    }
}

fn column(alias: Option<scope::Alias>, name: &str) -> database::sql::Sql {
    match alias {
        Some(alias) => alias.qualify(name).into(),
        None => name.into(),
    }
}

pub(crate) enum Select<'a> {
    Row(borrow::Cow<'a, scope::Scope<'a>>),
    Value(database::sql::Sql, borrow::Cow<'a, syn::Type>, bool),
}

impl<'a> Select<'a> {
    pub(crate) fn member(
        side: borrow::Cow<'a, scope::Scope<'a>>,
        field: &syn::ExprField,
        qualify: bool,
    ) -> syn::Result<Self> {
        use syn::Member;
        let (model, index, nullable) = match side {
            borrow::Cow::Borrowed(scope::Scope::Model(Row((model, i), outer))) => {
                (model.as_ref(), *i, *outer)
            }
            borrow::Cow::Owned(scope::Scope::Model(Row(
                (borrow::Cow::Borrowed(model), i),
                outer,
            ))) => (model, i, outer),
            _ => return ext::reject(field, "select the joined model first"),
        };
        let nullable = nullable != Null::Required;
        let alias = qualify.then_some(index);
        if let Columns::Imported(dialect, suffix) = &model.selected {
            let Member::Named(id) = &field.member else {
                return ext::reject(field, "expected a named model field");
            };
            let name = &model.name;
            let key = (id.clone(), !matches!(suffix, Relation::Table));
            let ty = quote::quote!(<#name as #dialect::sql::Field<{ #name::FIELDS.#id.0 }>>::Value);
            return Ok(Self::Value(
                match suffix {
                    Relation::Alias(prefix) => {
                        use crate::database::sql::field;
                        let slot = field(name, &key);
                        column(alias, prefix) + database::sql::Sql::fragment(quote::quote!(#slot.3))
                    }
                    Relation::Table | Relation::Row => {
                        database::sql::Sql::column(name, alias, Some(key))
                    }
                },
                borrow::Cow::Owned(syn::Type::Verbatim(ty)),
                nullable,
            ));
        }
        let item = 'find: {
            match &field.member {
                Member::Named(id) => {
                    for field in &model.fields {
                        if field.key.as_ref() == Some(id) {
                            break 'find field;
                        }
                    }
                }
                Member::Unnamed(i) => {
                    if let Some(item) = model.fields.get(i.index as usize)
                        && item.key.is_none()
                    {
                        break 'find item;
                    }
                }
            }
            return ext::reject(field, "unknown model field");
        };
        if let Some(Row(model, outer)) = &item.child {
            let null = if nullable { Null::Local } else { *outer };
            return Ok(Self::Row(borrow::Cow::Owned(scope::Scope::Model(Row(
                (borrow::Cow::Borrowed(model), index),
                null,
            )))));
        }
        Ok(Self::Value(
            column(alias, &item.sql),
            borrow::Cow::Borrowed(&item.ty),
            nullable,
        ))
    }
}

impl Row<Model> {
    pub(super) const fn table(name: syn::Path, dialect: backend::Dialect) -> Self {
        let model = Model {
            name,
            fields: Vec::new(),
            selected: Columns::Imported(dialect, Relation::Table),
        };
        Self(model, Null::Required)
    }

    pub(super) fn columns(mut self, sql: &mut database::sql::Sql) -> Self {
        if let Columns::Imported(_, origin) = &mut self.0.selected
            && !matches!(origin, Relation::Alias(_))
        {
            *origin = Relation::Row;
        } else {
            *sql += "(";
            self.0.bind(String::new(), sql);
            *sql += ")";
        }
        self
    }

    pub(super) fn project(side: &scope::Scope<'_>) -> Option<Self> {
        let scope::Scope::Model(Row((model, _), null)) = side else {
            return None;
        };
        Some(Row(model.as_ref().clone(), *null))
    }

    pub(crate) fn literal(
        &self,
    ) -> Option<(&syn::Path, Vec<&syn::Ident>, Vec<proc_macro2::TokenStream>)> {
        let Row(model, _) = self;
        let Columns::Fields(Some(path)) = &model.selected else {
            return None;
        };
        let ids = model
            .fields
            .iter()
            .filter_map(|field| field.key.as_ref())
            .collect();
        Some((path, ids, model.values().collect()))
    }
}

pub(super) fn agree(
    lhs: (&Option<Row<Model>>, &proc_macro2::TokenStream),
    rhs: (&Option<Row<Model>>, &proc_macro2::TokenStream),
    at: &syn::Expr,
) -> syn::Result<proc_macro2::TokenStream> {
    match (lhs.0, rhs.0) {
        (Some(Row(a, n)), Some(Row(b, m))) if n == m => a.agree(b, at),
        (Some(_), _) | (_, Some(_)) => ext::reject(at, "different projected records"),
        _ => Ok(bindings::same(lhs.1, rhs.1, at)),
    }
}

impl Model {
    pub(super) fn input(&self, field: Option<&syn::Type>) -> proc_macro2::TokenStream {
        let name = &self.name;
        match (&self.selected, field) {
            (Columns::Fields(Some(path)), _) => quote::quote!(#path),
            (Columns::Fields(None), _) if !name.segments.is_empty() => quote::quote!(#name),
            (Columns::Fields(None), _) => {
                let fields = self.values();
                quote::quote!((#(#fields,)*))
            }
            (Columns::Imported(..), Some(ty)) => quote::quote!(#ty),
            (Columns::Imported(dialect, Relation::Table), None) => {
                quote::quote!(<#name as #dialect::sql::Table>::Columns)
            }
            (Columns::Imported(..), None) => quote::quote!(#name),
        }
    }

    fn values(&self) -> impl Iterator<Item = proc_macro2::TokenStream> {
        self.fields.iter().map(Field::value)
    }

    fn agree(&self, rhs: &Self, at: &syn::Expr) -> syn::Result<proc_macro2::TokenStream> {
        let (Columns::Fields(a), Columns::Fields(b)) = (&self.selected, &rhs.selected) else {
            return Ok(bindings::same(self, rhs, at));
        };
        let reason = "compound queries project the same members in order";
        if self.name != rhs.name || a != b || self.fields.len() != rhs.fields.len() {
            return ext::reject(at, reason);
        }
        let mut tests = proc_macro2::TokenStream::new();
        for (x, y) in self.fields.iter().zip(&rhs.fields) {
            if x.key != y.key {
                return ext::reject(at, reason);
            }
            tests.extend(match (&x.child, &y.child) {
                (Some(Row(x, n)), Some(Row(y, m))) if n == m => x.agree(y, at)?,
                _ => bindings::same(&x.ty, &y.ty, at),
            });
        }
        Ok(tests)
    }

    pub(crate) fn derive(
        name: Option<syn::Path>,
        tag: Option<syn::Path>,
        ids: Vec<syn::Ident>,
        types: Vec<syn::Type>,
        children: Vec<Option<Row<Self>>>,
    ) -> (proc_macro2::TokenStream, Option<Row<Self>>) {
        use syn::punctuated::Punctuated;
        let mut fields = Vec::with_capacity(types.len());
        let mut ids = ids.into_iter();
        for (ty, child) in types.into_iter().zip(children) {
            fields.push(Field {
                key: ids.next(),
                sql: String::new(),
                ty,
                child,
            });
        }
        let model = Self {
            name: name.unwrap_or_else(|| syn::Path {
                leading_colon: None,
                segments: Punctuated::new(),
            }),
            fields,
            selected: Columns::Fields(tag),
        };
        (quote::quote!(#model), Some(Row(model, Null::Required)))
    }

    fn bind(&mut self, prefix: String, sql: &mut database::sql::Sql) {
        match &mut self.selected {
            Columns::Imported(_, suffix) => {
                *sql += database::sql::Sql::names(&self.name, &prefix);
                *suffix = Relation::Alias(prefix);
            }
            Columns::Fields(..) => {
                for (i, field) in self.fields.iter_mut().enumerate() {
                    if i != 0 {
                        *sql += ",";
                    }
                    let slot = database::sql::slot(&prefix, i);
                    if let Some(Row(model, _)) = &mut field.child {
                        model.bind(slot + "_", sql);
                    } else {
                        *sql += slot.as_str();
                        field.sql = slot;
                    }
                }
            }
        }
    }

    pub(super) fn expand(&self, alias: Option<scope::Alias>, out: &mut Vec<database::sql::Sql>) {
        match &self.selected {
            Columns::Imported(_, Relation::Alias(suffix)) => {
                let prefix = match alias {
                    Some(alias) => alias.qualify(suffix),
                    None => suffix.clone(),
                };
                out.push(database::sql::Sql::names(&self.name, &prefix));
            }
            Columns::Imported(_, Relation::Table | Relation::Row) => {
                out.push(database::sql::Sql::column(&self.name, alias, None));
            }
            Columns::Fields(..) => {
                for field in &self.fields {
                    if let Some(Row(model, _)) = &field.child {
                        model.expand(alias, out);
                    } else {
                        out.push(column(alias, &field.sql));
                    }
                }
            }
        }
    }
}

impl Field {
    fn value(&self) -> proc_macro2::TokenStream {
        let ty = &self.ty;
        match &self.child {
            Some(Row(child, _)) => child.input(Some(ty)),
            None => quote::quote!(#ty),
        }
    }
}
