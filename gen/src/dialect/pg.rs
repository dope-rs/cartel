use crate::backend::{self, Mode};
use crate::dialect::param;
use crate::ext;
use proc_macro2::TokenStream;
use quote::quote;

pub(crate) fn emit_query(
    mut code: backend::Query,
    stmt: &str,
    query: &syn::Ident,
    fun: &syn::ImplItemFn,
    access: &syn::Visibility,
    query_id: &TokenStream,
    methods: &mut TokenStream,
) -> syn::Result<TokenStream> {
    let method = &fun.sig.ident;
    let vis = &fun.vis;
    let attrs = &fun.attrs;
    let names = &mut code.params.names;
    let instance = names.fresh("__CartelInstance");
    let route = names.fresh("__CartelRoute");
    let storage = names.fresh("__CartelInput");
    let group_id = names.fresh("__CartelGroupPath");
    let app = names.lifetime("__cartel_app_");
    let port = names.lifetime("__cartel_port_");
    let route_id = names.fresh("__CARTEL_ROUTE_");
    let driver = names.lifetime("__cartel_driver_");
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
    let bindings = (!code.params.inputs.is_empty()).then(|| code.params.bindings());
    let dispatch = quote!(<#query as ::cartel_pg::schema::TypedQuery>);
    let backend::Query { mode, row, sql, .. } = code;
    let (mode, span) = mode;
    let metadata = if count == 0 {
        quote!(
            const PARAM_FORMAT_CODES: &[u16] = &[];
        )
    } else {
        let param = quote!(::cartel_pg::protocol::value::encode::Param);
        let oids = (0..count).map(|i| code.params.ty(i));
        let formats = oids.clone();
        quote! {
            const PARAM_OIDS: &[u32] = &[#(<#oids as #param>::OID,)*];
            const PARAM_FORMAT_CODES: &[u16] =
                ::cartel_pg::schema::desc::Formats::codes::<true>(&[#(<#formats as #param>::FORMAT,)*]);
        }
    };
    let mut params = code.params.inputs;
    let shape = match mode {
        Mode::Command | Mode::Required => quote! { ::cartel_pg::schema::result::Command },
        Mode::Scalar => quote!(::cartel_pg::schema::result::Rows<true>),
        _ => quote!(::cartel_pg::schema::result::Rows),
    };
    let input = param::lifetimes(&mut params, &mut code.params.names);
    let bound = input.as_ref().map(|life| quote!(<#life>));
    let input = input.unwrap_or_else(|| code.params.names.lifetime("__cartel_input_"));
    let borrow = code.params.names.lifetime("__cartel_borrow_");
    let fields = ext::list(code.params.captures.iter().map(|&index| {
        let ty = ext::referent(&params[index].1);
        quote!(&#borrow #ty)
    }));
    let decls = params.iter().map(|(id, ty)| quote!(#id: #ty));
    let decls = quote!(#(#decls,)*);
    let values = param::input(params.iter().map(|slot| &slot.0));
    let flat = bound.as_ref().map(|_bound| quote!(#input,));
    let params = param::input(params.iter().map(|slot| &slot.1));
    let call = quote!(#client.into(), #values);
    let lives = quote!(#app, #port: #app, #driver: #port);
    let shared = quote! {
        #instance: ::cartel_pg::port::Instance<Queries: ::cartel_pg::schema::Contains<(#query, #group_id, #query_id)> + #driver> + #driver,
        #route: ::cartel_pg::port::ready::targets::Route<#driver, #route_id>,
    };
    let (ret, run, each) = 'method: {
        let borrowed = quote!(::cartel_pg::api::results::Row<#port, #driver, #row>);
        let value = quote!(::cartel_pg::api::results::owned::Value);
        let all = quote!(::cartel_pg::api::ExtractAll<#row>);
        let (ret, extract, project) = match mode {
            Mode::Cursor => {
                let view = code.params.names.lifetime("__cartel_view_");
                break 'method (
                    quote!(impl for<#view> ::cartel_pg::sql::Cursor<#view, #driver, Error = ::cartel_pg::reply::Error<#driver, #route_id>, Row = <#row as ::cartel_pg::schema::Row>::View<#view>>),
                    quote!(#dispatch::cursor::<#group_id, #query_id, _, _, _, #route_id>(#call)),
                    None,
                );
            }
            Mode::Stream(owned) => {
                let stream = syn::Ident::new("stream", span);
                let (ret, project) = if owned {
                    (row.clone(), value)
                } else {
                    (borrowed, quote!(()))
                };
                break 'method (
                    quote!(impl ::cartel_pg::api::traits::Stream<#driver, #route_id, Item = #ret>),
                    quote!(#dispatch::#stream::<#group_id, _, _, _, _, #project, #route_id, _>(#call)),
                    None,
                );
            }
            Mode::Command => (
                quote!(()),
                quote!(::cartel_pg::api::ExtractUnit),
                quote!(()),
            ),
            Mode::Required => (
                quote!(()),
                quote!(::cartel_pg::api::ExtractUnit<true>),
                quote!(()),
            ),
            Mode::All => (quote!(::std::vec::Vec<#row>), all, value),
            Mode::Rows => (
                quote!(::cartel_pg::api::results::Collection<#port, #driver, #row>),
                all,
                quote!(()),
            ),
            Mode::Scalar => {
                let ret = quote!(::core::option::Option<::cartel_pg::api::results::Row<#port, #driver, #row, true>>);
                let extract = quote!(::cartel_pg::api::ExtractFirst<#ret>);
                (ret, extract, quote!(()))
            }
            Mode::One | Mode::Value => {
                let extract = quote!(::cartel_pg::api::ExtractFirst<#borrowed>);
                if matches!(mode, Mode::Value) {
                    (row.clone(), extract, value)
                } else {
                    (borrowed, extract, quote!(()))
                }
            }
            Mode::First | Mode::OptionalValue => {
                let ret = quote!(::core::option::Option<#borrowed>);
                let extract = quote!(::cartel_pg::api::ExtractFirst<#ret>);
                if matches!(mode, Mode::OptionalValue) {
                    (quote!(::core::option::Option<#row>), extract, value)
                } else {
                    (ret, extract, quote!(()))
                }
            }
        };
        let item =
            quote!(::core::result::Result<#ret, ::cartel_pg::reply::Error<#driver, #route_id>>);
        let n = code.params.names.fresh("__CARTEL_COUNT_");
        let each = quote::format_ident!("{}_each", method);
        let output = if matches!(mode, Mode::All | Mode::Value | Mode::OptionalValue) {
            quote!(impl ::core::iter::DoubleEndedIterator<Item = #item> + ::core::iter::ExactSizeIterator + ::core::iter::FusedIterator)
        } else {
            quote!(::core::array::IntoIter<#item, #n>)
        };
        let batch = quote! {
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
                #dispatch::each::<#group_id, _, _, _, #extract, #project, #route_id, #n>(#client.into(), #args)
            }
        };
        (
            quote!(impl ::cartel_pg::Fiber<#driver, Output = #item>),
            quote!(#dispatch::run::<#group_id, _, _, _, _, #extract, #project, #route_id>(#call)),
            Some(batch),
        )
    };
    let binding = bindings.map(|bindings| {
        quote! {
            impl #bound ::cartel_pg::protocol::value::encode::Parameters<#query> for #params {
                type Values<#borrow> = #fields where Self: #borrow;

                #[inline(always)]
                fn bind(#args: &Self) -> Self::Values<'_> {
                    #bindings
                }
            }
        }
    });

    methods.extend(quote! {
        #[allow(clippy::too_many_arguments)]
        #(#attrs)*
        #vis fn #method<
            #flat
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
            #run
        }
        #each
    });
    Ok(quote! {
        #access struct #query;
        impl ::cartel_pg::schema::TypedQuery for #query {
            type Params<#input> = #params;
            type Row = #row;
            type Result = #shape;
            const STATEMENT_NAME: &str = #stmt;
            const SQL: &str = #sql;
            #metadata
            const BIND: ::cartel_pg::schema::Bind<'static, Self> =
                ::cartel_pg::schema::Bind::fixed::<{ ::cartel_pg::schema::Bind::<Self>::size() }>();
            const RESULT_FORMAT_CODES: &[u16] =
                ::cartel_pg::schema::desc::Encoding::<Self::Row, { Self::N_RESULT_COLS as usize }>::CODES;
        }
        #binding
    })
}
