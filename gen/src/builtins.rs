use crate::backend;

#[derive(Clone, Copy)]
pub(crate) enum Returns<'a> {
    Fixed(&'a str),
    Optional(&'a str),
    Pg(&'a str),
    Gives(usize),
}

#[derive(Clone, Copy)]
pub(crate) enum Arg<'a> {
    Fixed(&'a str),
    Takes(&'a str),
    Same(&'a str),
}

#[derive(Clone, Copy)]
pub(crate) enum Form<'a> {
    Own,
    Call(&'a str, &'a str),
    Between(&'a str),
    Word(&'a str),
}

type Pg<'a> = Option<Form<'a>>;
type Lite<'a> = Option<Form<'a>>;
type Method<'a> = (&'a str, &'a [Arg<'a>], Returns<'a>, Pg<'a>, Lite<'a>);

const TEXT: Arg<'_> = Arg::Takes("Text");
const REAL: Arg<'_> = Arg::Takes("Real");
const ARRAY: Arg<'_> = Arg::Takes("Items");
const MATCHING: Arg<'_> = Arg::Same("Items");
const VALUES: &[Arg<'_>] = &[Arg::Takes("Plain"), Arg::Same("Plain")];
const LIMITS: &[Arg<'_>] = &[Arg::Takes("Extrema"), Arg::Same("Extrema")];
const PAIR: &[Arg<'_>] = &[TEXT, TEXT];
const RANK: &[Arg<'_>] = &[Arg::Fixed("Vector"), Arg::Fixed("Query")];
const SEARCH: &[Arg<'_>] = &[Arg::Takes("Search"), Arg::Fixed("Query")];
const AGE: Arg<'_> = Arg::Takes("Age");
const JSON: Arg<'_> = Arg::Fixed("json::Raw<String>");
const KEY: &[Arg<'_>] = &[JSON, Arg::Takes("Key")];
const PATH: &[Arg<'_>] = &[JSON, Arg::Takes("Path")];
const BOOL: Returns<'_> = Returns::Fixed("bool");
const INT: Returns<'_> = Returns::Fixed("i32");
const OUTPUT: Returns<'_> = Returns::Gives(0);
const SECOND: Returns<'_> = Returns::Gives(1);
const LENGTH: Returns<'_> = Returns::Optional("::core::option::Option<i32>");
const STRING: Returns<'_> = Returns::Optional("::core::option::Option<::std::string::String>");
const CAPTURES: Returns<'_> = Returns::Optional(
    "::core::option::Option<::std::vec::Vec<::core::option::Option<::std::string::String>>>",
);
const QUERY: Returns<'_> = Returns::Pg("expr::Query");
const NOW: Returns<'_> = Returns::Pg("Timestamptz");

const OWN: Option<Form<'_>> = Some(Form::Own);

const fn call(name: &str) -> Option<Form<'_>> {
    Some(Form::Call(name, ","))
}

const fn between(sign: &str) -> Option<Form<'_>> {
    Some(Form::Between(sign))
}

const fn word(text: &str) -> Option<Form<'_>> {
    Some(Form::Word(text))
}

const METHODS: &[Method<'_>] = &[
    ("abs", &[Arg::Takes("Arith")], OUTPUT, OWN, OWN),
    ("age", &[AGE, AGE], OUTPUT, OWN, None),
    (
        "array_length",
        &[ARRAY, Arg::Fixed("i32")],
        LENGTH,
        OWN,
        None,
    ),
    ("cardinality", &[ARRAY], INT, OWN, None),
    ("ceil", &[REAL], OUTPUT, OWN, None),
    ("char_length", &[TEXT], INT, OWN, None),
    ("coalesce", VALUES, OUTPUT, OWN, OWN),
    ("concat", PAIR, OUTPUT, OWN, OWN),
    ("contains", &[ARRAY, MATCHING], BOOL, between(" @> "), None),
    (
        "current_date",
        &[],
        Returns::Pg("Date"),
        word("CURRENT_DATE"),
        None,
    ),
    (
        "current_time",
        &[],
        Returns::Pg("expr::Clock"),
        word("CURRENT_TIME"),
        None,
    ),
    (
        "current_timestamp",
        &[],
        NOW,
        word("CURRENT_TIMESTAMP"),
        None,
    ),
    ("date_part", &[TEXT, Arg::Takes("Part")], SECOND, OWN, None),
    (
        "date_trunc",
        &[TEXT, Arg::Takes("Trunc")],
        SECOND,
        OWN,
        None,
    ),
    ("floor", &[REAL], OUTPUT, OWN, None),
    ("glob", PAIR, BOOL, None, between(" GLOB ")),
    ("greatest", LIMITS, OUTPUT, OWN, call("max")),
    ("ilike", PAIR, BOOL, between(" ILIKE "), None),
    ("iregexp", PAIR, BOOL, between(" ~* "), None),
    ("json_path", PATH, SECOND, between(" #> "), None),
    ("least", LIMITS, OUTPUT, OWN, call("min")),
    ("length", &[TEXT], INT, OWN, None),
    ("like", PAIR, BOOL, between(" LIKE "), None),
    ("lower", &[TEXT], OUTPUT, OWN, None),
    ("matches", SEARCH, OUTPUT, between(" @@ "), None),
    ("now", &[], NOW, word("now()"), None),
    ("overlaps", &[ARRAY, MATCHING], BOOL, between(" && "), None),
    ("phraseto_tsquery", &[TEXT], QUERY, OWN, None),
    ("plainto_tsquery", &[TEXT], QUERY, OWN, None),
    (
        "position",
        PAIR,
        INT,
        Some(Form::Call("POSITION", " IN ")),
        None,
    ),
    ("power", &[REAL, REAL], OUTPUT, OWN, None),
    ("regexp", PAIR, BOOL, between(" ~ "), None),
    ("regexp_match", PAIR, CAPTURES, OWN, None),
    ("regexp_replace", &[TEXT, TEXT, TEXT], OUTPUT, OWN, None),
    ("replace", &[TEXT, TEXT, TEXT], OUTPUT, OWN, None),
    ("round", &[REAL], OUTPUT, OWN, None),
    ("sqrt", &[REAL], OUTPUT, OWN, None),
    (
        "substring",
        &[TEXT, Arg::Fixed("i32"), Arg::Fixed("i32")],
        OUTPUT,
        OWN,
        None,
    ),
    ("text", KEY, STRING, between(" ->> "), None),
    ("text_path", PATH, STRING, between(" #>> "), None),
    ("to_tsquery", &[TEXT], QUERY, OWN, None),
    (
        "to_tsvector",
        &[TEXT],
        Returns::Pg("expr::Vector"),
        OWN,
        None,
    ),
    ("trim", &[TEXT], OUTPUT, OWN, None),
    ("ts_rank", RANK, Returns::Fixed("f32"), OWN, None),
    (
        "unixepoch",
        &[],
        Returns::Fixed("i64"),
        None,
        word("unixepoch()"),
    ),
    ("upper", &[TEXT], OUTPUT, OWN, None),
    ("websearch_to_tsquery", &[TEXT], QUERY, OWN, None),
];

pub(crate) fn lookup(name: &str) -> Option<&Method<'_>> {
    match METHODS.binary_search_by_key(&name, |method| method.0) {
        Ok(index) => Some(&METHODS[index]),
        Err(_) => None,
    }
}

impl Returns<'_> {
    pub(crate) fn ty(
        self,
        root: &impl quote::ToTokens,
        params: &[Arg<'_>],
        args: &[proc_macro2::TokenStream],
    ) -> syn::Result<proc_macro2::TokenStream> {
        Ok(match self {
            Returns::Fixed(ty) | Returns::Optional(ty) => syn::parse_str(ty)?,
            Returns::Pg(path) => {
                let path: proc_macro2::TokenStream = syn::parse_str(path)?;
                quote::quote!(#root::#path)
            }
            Returns::Gives(i) => {
                let ty = &args[i];
                let Arg::Takes(name) = params[i] else {
                    use crate::ext::reject;
                    return reject(ty, "expected a function argument");
                };
                let name = quote::format_ident!("{name}");
                quote::quote!(<#ty as #root::sql::Takes<#root::expr::#name>>::Gives)
            }
        })
    }
}

pub(crate) fn methods(dialect: backend::Dialect) -> syn::Result<proc_macro2::TokenStream> {
    let mut items = proc_macro2::TokenStream::new();
    for &(method, params, output, pg, lite) in METHODS {
        if (if dialect.is_pg() { pg } else { lite }).is_none() {
            continue;
        }
        let mut args = Vec::with_capacity(params.len());
        let mut generics = Vec::new();
        let mut target = None;
        for (index, param) in params.iter().enumerate() {
            let ty = match param {
                Arg::Fixed(ty) => syn::parse_str(ty)?,
                Arg::Takes(name) | Arg::Same(name) => {
                    let name = quote::format_ident!("{name}");
                    let ty = quote::format_ident!("A{index}");
                    let same =
                        matches!(param, Arg::Same(_)).then(|| quote::quote!(, Gives = A0::Gives));
                    let bound = quote::quote!(#ty: sql::Takes<#name #same> + ?Sized);
                    if index == 0 {
                        target = Some(quote::quote!(<#bound>));
                    } else {
                        generics.push(bound);
                    }
                    quote::quote!(#ty)
                }
            };
            args.push(ty);
        }
        let method = quote::format_ident!("{method}");
        let ty = output.ty(&quote::quote!(crate), params, &args)?;
        let unit = quote::quote!(());
        let (first, args) = match args.split_first() {
            Some(pair) => pair,
            None => (&unit, &[][..]),
        };
        let generics = (!generics.is_empty()).then(|| quote::quote!(<#(#generics),*>));
        items.extend(quote::quote!(impl #target Dialect<#first> {
            pub fn #method #generics (#(_: &#args),*) -> ::core::marker::PhantomData<#ty> {
                ::core::marker::PhantomData
            }
        }));
    }
    Ok(items)
}
