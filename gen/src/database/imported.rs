use crate::database::bindings::Bindings;
use proc_macro2::TokenStream;
use quote::{format_ident, quote};

pub(super) fn columns(model: &str, alias: usize, qualify: bool) -> String {
    if qualify {
        format!("\0{model}:*q{alias}.\0")
    } else {
        format!("\0{model}:*\0")
    }
}

fn projection<'a>((prefix, part): (&'a str, &'a str)) -> Option<((&'a str, &'a str), &'a str)> {
    let (part, _) = part.split_once('\0').filter(|split| split.1.is_empty())?;
    let (model, member) = part.split_once(':')?;
    Some(((prefix, model), member))
}

pub(super) fn ordinal(
    fields: &[String],
    key: &str,
    at: &syn::Expr,
    bindings: &mut Bindings,
) -> syn::Result<String> {
    let reason = "compound ordering uses a projected column";
    let bound = key.split_once('\0');
    let mut fields = fields.iter();
    let mut fixed = 0usize;
    let mut part;
    let mut field = loop {
        let field = match fields.next() {
            Some(field) if field == key => return Ok((fixed + 1).to_string()),
            Some(field) => field,
            None => return Err(syn::Error::new_spanned(at, reason)),
        };
        part = field.split_once('\0');
        if part.is_some() || bound.is_some() {
            break field;
        }
        fixed += 1;
    };
    let root = bindings.root;
    let member = bound.and_then(projection);
    let mut steps = TokenStream::new();
    let mut key_sql = None;
    let last = loop {
        if let Some((("", slot), whole)) = part.and_then(projection)
            && let Some(prefix) = whole.strip_prefix('*')
        {
            let Ok(index) = slot.parse::<usize>() else {
                unreachable!("model")
            };
            let name = &bindings.models.entries[index].name;
            if let Some((_, member)) = member.filter(|field| field.0 == (prefix, slot)) {
                let member = format_ident!("__cartel_column_{member}");
                break quote!((base.saturating_add(#fixed), #name::__CARTEL_COLUMN_SIZE.1, #name::#member().2));
            }
            steps.extend(quote!(let base = base.saturating_add(#name::__CARTEL_COLUMN_SIZE.1);));
        } else {
            if part.is_some() || bound.is_some() {
                key_sql.get_or_insert_with(|| sql(key, bindings));
                let field = sql(field, bindings);
                steps.extend(
                    quote!(if #root::sql::Parts::is_equal(KEY.as_bytes(), (#field).as_bytes()) {
                        break 'order (base.saturating_add(#fixed), 1, 0);
                    }),
                );
            }
            fixed += 1;
        }
        field = match fields.next() {
            Some(next) if next == key => break quote!((base.saturating_add(#fixed), 1, 0)),
            Some(next) => next,
            None => break quote!((base, 0, 0)),
        };
        part = field.split_once('\0');
    };
    let key_sql = key_sql.into_iter();
    Ok(bindings.fragment(quote!({
        #(const KEY: &str = #key_sql;)*
        const N: #root::sql::Ordinal = match #root::sql::Ordinal::at('order: { let base = 0usize; #steps break 'order #last; }) {
            Some(n) => n, None => panic!(#reason),
        };
        match ::core::str::from_utf8(N.as_bytes()) { Ok(text) => text, Err(_) => panic!("sql text") }
    })))
}

pub(super) fn sql(text: &str, bindings: &Bindings) -> TokenStream {
    let Some((prefix, tail)) = text.split_once('\0') else {
        return quote!(#text);
    };
    let root = bindings.root;
    let mut parts = Vec::new();
    parts.push(quote!(#prefix));
    let mut bytes = prefix.len();
    for (i, part) in tail.split('\0').enumerate() {
        parts.push(if i % 2 == 1 {
            bytes += part.len();
            quote!(#part)
        } else if let Some((model, key)) = part.split_once(':') {
            let Ok(slot) = model.parse::<usize>() else { unreachable!("model") };
            let name = &bindings.models.entries[slot].name;
            if key.is_empty() {
                quote!(#name::__CARTEL_SQL_TABLE)
            } else if let Some(prefix) = key.strip_prefix('*') {
                let bytes = quote!(#name::__CARTEL_COLUMN_SIZE.0 + #name::__CARTEL_COLUMN_SIZE.1 * #prefix.len());
                string(quote!(#name::__cartel_columns::<{ #bytes }>(#prefix)))
            } else {
                let member = format_ident!("__cartel_column_{key}", span = name.span());
                quote!(#name::#member().1)
            }
        } else {
            let Ok(slot) = part.parse::<usize>() else { unreachable!("fragment") };
            bindings.fragments[slot].clone()
        });
    }
    let variable = (1..parts.len()).step_by(2);
    let joined =
        string(quote!(#root::sql::Parts(PARTS).join::<{ #bytes #(+ PARTS[#variable].len())* }>()));
    quote!({ const PARTS: &[&str] = &[#(#parts),*]; #joined })
}

fn string(joined: TokenStream) -> TokenStream {
    quote!({
        let bytes = &const { match #joined { Ok(bytes) => bytes, Err(_) => panic!("sql") } };
        match ::core::str::from_utf8(bytes) { Ok(text) => text, Err(_) => panic!("sql text") }
    })
}
