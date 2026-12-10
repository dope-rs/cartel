use proc_macro2::TokenStream;
use quote::{format_ident, quote};

#[derive(Clone, Copy)]
pub(crate) enum Output<'a> {
    Fixed(&'a str),
    Pg(&'a str),
    Json,
    Input,
    Coalesce,
    Trunc,
    Promoted,
    DatePart,
}
use Output::{Coalesce, DatePart, Fixed, Input, Json, Pg, Promoted, Trunc};

type Operation<'a> = (&'a str, &'a [&'a str], Output<'a>, &'a str);
const TEXT: &str = "impl Text + ?Sized";
const NUMBER: &str = "impl Number";
const ARRAY: &str = "impl Array + ?Sized";
const SAME_ITEM: &str = "impl Array<Item = A0::Item> + ?Sized";
const VALUES: &[&str] = &[
    "impl Value + ?Sized",
    "impl Value<Owned = A0::Owned> + ?Sized",
];
const TEXT_PAIR: &[&str] = &[TEXT, TEXT];
const DOCUMENT_QUERY: &[&str] = &["impl Document + ?Sized", "TsQuery"];
const DATE_TIME: &str = "impl DateTime";
const JSON_KEY: &[&str] = &["Jsonb", "impl JsonKey + ?Sized"];
const JSON_PATH: &[&str] = &["Jsonb", "impl JsonPath + ?Sized"];
const BOOL: Output<'_> = Fixed("bool");
const INT: Output<'_> = Fixed("i32");
const STRING: Output<'_> = Fixed("::std::string::String");
const NULL_INT: Output<'_> = Fixed("::core::option::Option<i32>");
const NULL_TEXT: Output<'_> = Fixed("::core::option::Option<::std::string::String>");
const CAPTURES: Output<'_> =
    Fixed("::core::option::Option<::std::vec::Vec<::core::option::Option<::std::string::String>>>");
const QUERY: Output<'_> = Pg("expr::TsQuery");
const STAMP: Output<'_> = Pg("TimestampTz");
pub(crate) const FUNCTIONS: &[Operation<'_>] = &[
    ("abs", &[NUMBER], Input, ","),
    (
        "age",
        &[DATE_TIME, DATE_TIME],
        Pg("expr::builtin::Interval"),
        ",",
    ),
    ("array_length", &[ARRAY, "i32"], NULL_INT, ","),
    ("cardinality", &[ARRAY], INT, ","),
    ("ceil", &[NUMBER], Promoted, ","),
    ("char_length", &[TEXT], INT, ","),
    ("coalesce", VALUES, Coalesce, ","),
    ("concat", TEXT_PAIR, STRING, " || "),
    ("current_date", &[], Pg("Date"), "CURRENT_DATE"),
    (
        "current_time",
        &[],
        Pg("expr::builtin::TimeTz"),
        "CURRENT_TIME",
    ),
    ("current_timestamp", &[], STAMP, "CURRENT_TIMESTAMP"),
    ("date_part", &[TEXT, "impl DatePart"], DatePart, ","),
    ("date_trunc", &[TEXT, "impl DateTrunc"], Trunc, ","),
    ("floor", &[NUMBER], Promoted, ","),
    ("fts_match", DOCUMENT_QUERY, BOOL, " @@ "),
    ("ilike", TEXT_PAIR, BOOL, " ILIKE "),
    ("is_ancestor_of", &["Ltree", "Ltree"], BOOL, " @> "),
    ("is_descendant_of", &["Ltree", "Ltree"], BOOL, " <@ "),
    ("json", JSON_KEY, Json, " -> "),
    ("json_path", JSON_PATH, Json, " #> "),
    ("length", &[TEXT], INT, ","),
    ("like", TEXT_PAIR, BOOL, " LIKE "),
    ("lower", &[TEXT], STRING, ","),
    ("not_ilike", TEXT_PAIR, BOOL, " NOT ILIKE "),
    ("not_like", TEXT_PAIR, BOOL, " NOT LIKE "),
    ("not_regex_imatch", TEXT_PAIR, BOOL, " !~* "),
    ("not_regex_match", TEXT_PAIR, BOOL, " !~ "),
    ("now", &[], STAMP, "now()"),
    ("pg_contains", &[ARRAY, SAME_ITEM], BOOL, " @> "),
    ("pg_overlaps", &[ARRAY, SAME_ITEM], BOOL, " && "),
    ("phraseto_tsquery", &[TEXT], QUERY, ","),
    ("plainto_tsquery", &[TEXT], QUERY, ","),
    ("position", TEXT_PAIR, INT, " IN "),
    ("power", &[NUMBER, NUMBER], Promoted, ","),
    ("regex_imatch", TEXT_PAIR, BOOL, " ~* "),
    ("regex_match", TEXT_PAIR, BOOL, " ~ "),
    ("regexp_match", TEXT_PAIR, CAPTURES, ","),
    ("regexp_replace", &[TEXT, TEXT, TEXT], STRING, ","),
    ("replace", &[TEXT, TEXT, TEXT], STRING, ","),
    ("round", &[NUMBER], Promoted, ","),
    ("sqrt", &[NUMBER], Promoted, ","),
    ("substring", &[TEXT, "i32", "i32"], STRING, ","),
    ("text", JSON_KEY, NULL_TEXT, " ->> "),
    ("text_path", JSON_PATH, NULL_TEXT, " #>> "),
    ("to_tsquery", &[TEXT], QUERY, ","),
    ("to_tsvector", &[TEXT], Pg("expr::TsVector"), ","),
    ("trim", &[TEXT], STRING, ","),
    ("ts_rank", &["TsVector", "TsQuery"], Fixed("f32"), ","),
    ("upper", &[TEXT], STRING, ","),
    ("websearch_to_tsquery", &[TEXT], QUERY, ","),
];

impl Output<'_> {
    pub(crate) fn ty(self, pg: &TokenStream, args: &[TokenStream]) -> syn::Result<syn::Type> {
        Ok(match self {
            Fixed(ty) => syn::parse_str(ty)?,
            Pg(path) => {
                let path: syn::Path = syn::parse_str(path)?;
                syn::parse_quote!(#pg::#path)
            }
            Json => syn::parse_quote!(::core::option::Option<#pg::Jsonb>),
            Promoted => syn::parse_quote!(f64),
            DatePart => syn::parse_quote!(::core::option::Option<f64>),
            Input => syn::parse2(args[0].clone())?,
            Coalesce => {
                let ty = &args[0];
                syn::parse_quote!(<#ty as #pg::expr::builtin::Value>::Owned)
            }
            Trunc => {
                let ty = &args[1];
                syn::parse_quote!(<#ty as #pg::expr::builtin::DateTrunc>::Output)
            }
        })
    }
}

pub(crate) fn methods(name: &syn::Ident) -> syn::Result<TokenStream> {
    let mut items = TokenStream::new();
    let pg = quote!(crate);
    for &(method, params, output, _) in FUNCTIONS {
        let mut args = Vec::new();
        let mut generics = Vec::new();
        let mut target = None;
        for (index, param) in params.iter().enumerate() {
            let ty: syn::Type = syn::parse_str(param)?;
            if let syn::Type::ImplTrait(arg) = ty {
                let bound = &arg.bounds;
                let ty = format_ident!("A{index}");
                if index == 0 {
                    target = Some(quote!(impl<Operand: #bound> #name<Operand>));
                }
                generics.push(quote!(#ty: #bound));
                args.push(quote!(#ty));
            } else {
                if index == 0 {
                    target = Some(quote!(impl #name<#ty>));
                }
                args.push(quote!(#ty));
            }
        }
        let target = target.unwrap_or_else(|| quote!(impl #name<()>));
        let method = format_ident!("{method}");
        let ty = output.ty(&pg, &args)?;
        let generics = (!generics.is_empty()).then(|| quote!(<#(#generics),*>));
        items.extend(quote!(#target {
            pub fn #method #generics (self #(, _: &#args)*) -> #ty { match self.0 {} }
        }));
    }
    Ok(items)
}
