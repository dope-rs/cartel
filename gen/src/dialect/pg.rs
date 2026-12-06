use crate::backend::{self, Mode};
use crate::dialect::param;

pub(crate) fn sql(text: &str, values: &[proc_macro2::TokenStream]) -> proc_macro2::TokenStream {
    if !text.contains('\0') {
        return quote::quote!(#text);
    }
    let mut parts = Vec::new();
    let mut bytes = 0usize;
    for (index, part) in text.split('\0').enumerate() {
        if index % 2 == 0 {
            bytes += part.len();
            parts.push(quote::quote!(#part));
        } else {
            let Ok(slot) = part.parse::<usize>() else {
                unreachable!("fragment")
            };
            parts.push(values[slot].clone());
        }
    }
    let variable = (1..parts.len()).step_by(2);
    quote::quote!({
        const PARTS: &[&str] = &[#(#parts),*];
        let bytes = &const {
            match ::cartel_pg::schema::QueryMeta::try_sql::<{ #bytes #(+ PARTS[#variable].len())* }>(PARTS) {
                Ok(bytes) => bytes,
                Err(_) => panic!("sql"),
            }
        };
        match ::core::str::from_utf8(bytes) {
            Ok(text) => text,
            Err(_) => panic!("sql text"),
        }
    })
}

pub(crate) fn emit_query(
    mut code: backend::Query,
    group: &syn::Type,
    id: &syn::Ident,
    query: &syn::Ident,
    fun: &syn::ImplItemFn,
    access: &syn::Visibility,
    query_id: &proc_macro2::TokenStream,
) -> syn::Result<proc_macro2::TokenStream> {
    let method = &fun.sig.ident;
    let vis = &fun.vis;
    let attrs = &fun.attrs;
    let stmt = format!("{id}.{method}");
    let names = &mut code.names;
    let instance = names.fresh("__CartelInstance");
    let route = names.fresh("__CartelRoute");
    let storage = names.fresh("__CartelInput");
    let group_id = names.fresh("__CartelGroupPath");
    let app = names.lifetime("__cartel_app_");
    let port = names.lifetime("__cartel_port_");
    let route_id = names.fresh("__CARTEL_ROUTE_");
    let driver = names.lifetime("__cartel_driver_");
    let input = names.lifetime("__cartel_input_");
    let client = names.fresh("__cartel_client_");
    let caller = names.fresh("__CartelCaller");
    let args = &code.params.args;

    let count = code.params.captures.len();
    let max = i16::MAX as usize;
    if count > max {
        return Err(syn::Error::new(
            method.span(),
            format!("PostgreSQL query has {count} parameters; maximum is {max}"),
        ));
    }
    let wire = if count == 0 {
        quote::quote!(&#driver [u8])
    } else {
        quote::quote!(::cartel_pg::o3::buffer::pool::Span)
    };
    let bindings = code.params.bindings();
    let backend::Query { mode, row, sql, .. } = code;
    let param = quote::quote!(::cartel_pg::protocol::value::encode::Param);
    let oids = (0..count).map(|i| code.params.ty(i));
    let formats = oids.clone();
    let metadata = quote::quote! {
        const PARAM_OIDS: &[u32] = &[#(<#oids as #param>::OID,)*];
        const BIND: ::cartel_pg::schema::Bind<'static, Self> =
            ::cartel_pg::schema::Bind::fixed::<{ ::cartel_pg::schema::Bind::<Self>::size() }>();
        const PARAM_FORMAT_CODES: &[u16] =
            ::cartel_pg::schema::desc::Formats::codes::<true>(&[#(<#formats as #param>::FORMAT,)*]);
    };
    let mut params = code.params.inputs;
    let owned = matches!(mode, Mode::Value | Mode::OptionalValue);
    let (ret, run, extract) = match mode {
        Mode::One | Mode::First | Mode::Scalar | Mode::Value | Mode::OptionalValue => {
            let scalar = matches!(mode, Mode::Scalar);
            let retained =
                quote::quote!(::cartel_pg::api::results::Row<#port, #driver, #row, #scalar>);
            let optional = !matches!(mode, Mode::One | Mode::Value);
            let wrap = |ty| {
                if optional {
                    quote::quote!(::core::option::Option<#ty>)
                } else {
                    ty
                }
            };
            let retained = wrap(retained);
            let (ret, run) = if owned {
                (
                    wrap(quote::quote!(#row)),
                    quote::quote!(::cartel_pg::api::ExtractFirst::<#retained>::value::<#query, #group_id, #query_id, _, _, _, #route_id>),
                )
            } else {
                (
                    retained.clone(),
                    quote::quote!(::cartel_pg::api::Client::run_first::<#query, #group_id, #query_id, #retained>),
                )
            };
            (
                ret,
                run,
                quote::quote!(::cartel_pg::api::ExtractFirst<#retained>),
            )
        }
        Mode::All => (
            quote::quote!(::cartel_pg::api::results::Collection<#port, #driver, #row>),
            quote::quote!(::cartel_pg::api::Client::run_all::<#query, #group_id, #query_id>),
            quote::quote!(::cartel_pg::api::ExtractAll<#row>),
        ),
        Mode::Stream => (
            quote::quote!(::cartel_pg::api::results::Row<#port, #driver, #row>),
            quote::quote!(<#query as ::cartel_pg::schema::TypedQuery>::stream::<#group_id, #query_id, _, _, _, #route_id>),
            proc_macro2::TokenStream::new(),
        ),
        Mode::Command | Mode::Required => {
            let required = matches!(mode, Mode::Required);
            (
                quote::quote!(()),
                quote::quote!(::cartel_pg::api::Client::run_command::<#query, #group_id, #query_id, #required>),
                quote::quote!(::cartel_pg::api::ExtractUnit<#required>),
            )
        }
    };
    let error = if owned {
        quote::quote!(::cartel_pg::api::results::owned::Error)
    } else {
        quote::quote!(::cartel_pg::reply::Error)
    };
    let item = quote::quote!(::core::result::Result<#ret, #error<#driver, #route_id>>);
    let ret = if matches!(mode, Mode::Stream) {
        quote::quote!(impl ::cartel_pg::api::traits::Stream<#driver, #route_id, Item = #ret>)
    } else {
        quote::quote!(impl ::cartel_pg::Fiber<#driver, Output = #item>)
    };
    let shape = match mode {
        Mode::Command | Mode::Required => quote::quote! { ::cartel_pg::schema::result::Command },
        _ => {
            let scalar = matches!(mode, Mode::Scalar);
            quote::quote! { ::cartel_pg::schema::result::Rows<#scalar> }
        }
    };
    let ids = params.iter().map(|slot| &slot.0);
    let types = params.iter().map(|slot| &slot.1);
    let (decls, packed) = match params.len() {
        0..=6 => (quote::quote!(#(#ids: #types,)*), None),
        _ => (quote::quote!(#args: (#(#types),*),), Some(args)),
    };
    let (params, values, bound) = param::inputs(&mut params, &input, packed);
    let lives = quote::quote!(#app, #port: #app, #driver: #port);
    let shared = quote::quote! {
        #instance: ::cartel_pg::port::Instance<Queries: #driver> + #driver,
        <<#instance as ::cartel_pg::port::Instance>::Queries as ::cartel_pg::schema::QuerySet>::Groups:
            ::cartel_pg::schema::groups::List<(#query, #group_id, #query_id)>,
        #route: ::cartel_pg::port::ready::targets::Route<#driver, #route_id>,
    };
    let each = if matches!(mode, Mode::Stream) {
        proc_macro2::TokenStream::new()
    } else {
        let n = names.fresh("__CARTEL_COUNT_");
        let each = quote::format_ident!("{}_each", method);
        let output = if owned {
            quote::quote!(impl ::core::iter::DoubleEndedIterator<Item = #item> + ::core::iter::ExactSizeIterator + ::core::iter::FusedIterator)
        } else {
            quote::quote!(::core::array::IntoIter<#item, #n>)
        };
        let batch = if owned {
            quote::quote!(::cartel_pg::api::results::owned::Values<_, #n>)
        } else {
            quote::quote!(::core::array::IntoIter<_, #n>)
        };
        quote::quote! {
            #(#attrs)*
            #vis fn #each<#input, #lives, #instance, #route, #group_id, #caller,
                const #route_id: u8, const #n: usize>(
                #client: #caller,
                #args: &#input [#params; #n],
            ) -> impl ::cartel_pg::Fiber<#driver, Output = #output>
            where
                #shared
                #caller: Into<::cartel_pg::api::Client<#app, #port, #driver, #instance, #route_id, #route>>,
            {
                <#query as ::cartel_pg::schema::TypedQuery>::each::<#group_id, #query_id, #extract, _, _, #batch, #route_id, #n>(#client.into(), #args)
            }
        }
    };
    let bound = bound.into_iter();
    let binding = if !decls.is_empty() {
        quote::quote! {
            impl #(<#bound>)* ::cartel_pg::protocol::value::encode::Parameters<#query> for #params {
                #[inline(always)]
                fn bind(#args: &Self) -> impl ::cartel_pg::protocol::value::encode::Arguments {
                    #bindings
                }
            }
        }
    } else {
        quote::quote!()
    };

    Ok(quote::quote! {
        #access struct #query;

        impl ::cartel_pg::schema::TypedQuery for #query {
            type Params<#input> = #params;
            type Wire<#driver> = #wire;
            type Row = #row;
            type Result = #shape;
            const STATEMENT_NAME: &str = #stmt;
            const SQL: &str = #sql;
            #metadata
            const RESULT_FORMAT_CODES: &[u16] =
                ::cartel_pg::schema::desc::Formats::codes::<false>(&const {
                    <<Self::Row as ::cartel_pg::schema::Row>::Description as
                        ::cartel_pg::schema::desc::Validate>::FORMATS
                        .array::<{ Self::N_RESULT_COLS as usize }>()
                });
        }

        #binding

        impl #group {
            #(#attrs)*
            #vis fn #method<
                #lives,
                #instance, #route, #storage, #group_id, #caller, const #route_id: u8,
            >(
                #client: #caller,
                #decls
            ) -> #ret + use<#app, #port, #driver, #instance, #route, #storage, #group_id, #caller, #route_id>
            where
                #shared
                #caller: Into<::cartel_pg::api::Client<
                    #app, #port, #driver, #instance, #route_id, #route, #storage,
                >>,
                #storage: ::cartel_pg::api::Input<#driver>,
            {
                #run(#client.into(), #values)
            }
            #each
        }
    })
}
