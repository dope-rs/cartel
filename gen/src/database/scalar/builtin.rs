use crate::builtins::{FUNCTIONS, Output};
use crate::database::{
    Dialect,
    bindings::{Bindings, same, ungroup},
    fields::{Fields, function},
    scalar::result,
    select::append,
    sql::Sql,
};
use quote::{ToTokens, quote};

pub(in crate::database) fn native(
    fields: &Fields<'_>,
    expr: &syn::Expr,
    binds: &mut Bindings,
) -> syn::Result<Option<(Sql, syn::Type)>> {
    if !matches!(binds.dialect, Dialect::Postgres) {
        return Ok(None);
    }
    let (name, receiver, args, written) = match expr {
        syn::Expr::Call(call) if call.attrs.is_empty() => {
            let Some(last) = function(&call.func) else {
                return Ok(None);
            };
            let types = match &last.arguments {
                syn::PathArguments::None => None,
                syn::PathArguments::AngleBracketed(types) => Some(types),
                syn::PathArguments::Parenthesized(_) => return Ok(None),
            };
            (&last.ident, None, &call.args, types)
        }
        syn::Expr::MethodCall(call) if call.attrs.is_empty() => (
            &call.method,
            Some(call.receiver.as_ref()),
            &call.args,
            call.turbofish.as_ref(),
        ),
        _ => return Ok(None),
    };

    let symbol = crate::ext::name(name);
    let Ok(index) = FUNCTIONS.binary_search_by_key(&symbol.as_str(), |op| op.0) else {
        return Ok(None);
    };
    let (symbol, params, output, sep) = FUNCTIONS[index];
    let arity = params.len();
    if args.len() + usize::from(receiver.is_some()) != arity {
        return Err(syn::Error::new_spanned(
            name,
            "wrong PostgreSQL expression arity",
        ));
    }
    let mut values = Vec::with_capacity(arity);
    let mut types = Vec::with_capacity(arity);
    let mut inputs = Vec::with_capacity(arity);
    let mut bytes = 0;
    for arg in receiver.into_iter().chain(args) {
        let (value, ty) = fields.expression::<true>(ungroup(arg), binds)?;
        bytes += value.text_len();
        inputs.push(quote!(<#ty as ::cartel_pg::expr::input::Input>::Base));
        types.push(ty);
        values.push(value);
    }
    let input = inputs.first().cloned().unwrap_or_else(|| quote!(()));
    let dialect = quote!(::cartel_pg::expr::Dialect<#input>);
    let coalesce = matches!(output, Output::Coalesce);
    let out = output.ty(binds.root, &inputs)?;
    let generics = if let Some(written) = written {
        let mut types = Vec::new();
        for arg in &written.args {
            let syn::GenericArgument::Type(ty) = arg else {
                return Err(syn::Error::new_spanned(arg, "expected an expression type"));
            };
            types.push(crate::ext::referent(ty).to_token_stream());
        }
        if matches!(output, Output::Promoted)
            && types.len() == arity + 1
            && let Some(result) = types.pop()
        {
            binds.checks.extend(same(&out, &result, expr));
        } else if coalesce && types.len() == 1 {
            types.push(quote!(_));
        } else if receiver.is_some() && arity == types.len() + 1 {
            types.insert(0, quote!(_));
        }
        quote!(::<#(#types),*>)
    } else {
        quote!()
    };
    let names: Vec<_> = (0..arity)
        .map(|i| quote::format_ident!("operand{i}"))
        .collect();
    binds.checks.extend(quote!(
        let _ = |dialect: #dialect, #(#names: &#inputs),*| -> #out {
            dialect.#name #generics (#(#names),*)
        };
    ));
    let out = if matches!(output, Output::DatePart)
        && receiver.or_else(|| args.first()).is_some_and(is_monotonic)
    {
        syn::parse_quote!(f64)
    } else {
        out
    };
    let sql = if arity == 0 {
        Sql::from(sep)
    } else {
        let prefix = match sep {
            "," => symbol,
            " IN " => "POSITION",
            _ => "",
        };
        let size = prefix.len() + 2 + bytes + (arity - 1) * sep.len();
        let mut sql = Sql::from(String::with_capacity(size)) + prefix;
        append(&mut sql, "(", sep, values);
        sql + ")"
    };
    Ok(Some((sql, result(out, &types, coalesce))))
}

fn is_monotonic(unit: &syn::Expr) -> bool {
    let syn::Expr::Lit(syn::ExprLit {
        lit: syn::Lit::Str(unit),
        ..
    }) = ungroup(unit)
    else {
        return false;
    };
    let mut unit = unit.value();
    unit.make_ascii_lowercase();
    matches!(
        unit.as_str(),
        "epoch" | "year" | "decade" | "century" | "millennium"
    )
}
