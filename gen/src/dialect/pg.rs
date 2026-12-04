use crate::backend::{self, Mode};
use crate::dialect::param;
use std::mem;
use syn::visit::Visit as _;

pub(crate) struct GroupQuery {
    pub(crate) compiled: backend::Query,
    pub(crate) group_ty: syn::Type,
    pub(crate) group_ident: syn::Ident,
    pub(crate) marker: syn::Ident,
    pub(crate) method: syn::Ident,
    pub(crate) vis: syn::Visibility,
    pub(crate) query_vis: syn::Visibility,
}

pub(crate) fn emit_query(
    q: GroupQuery,
    attrs: &[syn::Attribute],
    index: usize,
) -> syn::Result<proc_macro2::TokenStream> {
    let GroupQuery {
        compiled: mut code,
        group_ty: group,
        group_ident: ident,
        marker: query,
        method,
        vis,
        query_vis: access,
    } = q;
    let stmt = format!("{ident}.{method}");
    let mut names = mem::take(&mut code.names);
    names.visit_type(&group);
    names.visit_ident(&query);
    let instance = names.fresh("__CartelInstance");
    let route = names.fresh("__CartelRoute");
    let storage = names.fresh("__CartelInput");
    let group_id = names.fresh("__CartelGroupPath");
    let query_id = (0..index).fold(quote::quote! { () }, |tail, _| {
        quote::quote! { (#tail,) }
    });
    let app = names.lifetime("__cartel_app_");
    let port = names.lifetime("__cartel_port_");
    let route_id = names.fresh("__CARTEL_ROUTE_");
    let driver = names.lifetime("__cartel_driver_");
    let input = names.lifetime("__cartel_input_");
    let client = names.fresh("__cartel_client_");
    let caller = names.fresh("__CartelCaller");
    let args = names.fresh("__cartel_arguments_");

    if code.captures.len() > i16::MAX as usize {
        return Err(syn::Error::new(
            method.span(),
            format!(
                "PostgreSQL query has {} parameters; maximum is {}",
                code.captures.len(),
                i16::MAX
            ),
        ));
    }
    let wire = if code.captures.is_empty() {
        quote::quote!(&#driver [u8])
    } else {
        quote::quote!(::cartel_pg::o3::buffer::pool::Span)
    };
    let (types, bindings) = code.bindings(&args)?;
    let project = !code.params.is_empty() || code.binding.is_some();
    let nominal = code.params.is_empty() && code.binding.is_some();
    let mut params = code.params;
    let mode = code.mode;
    let row = code.row;
    let sql = code.sql;
    let single = params.len() == 1;
    let oids = types
        .iter()
        .map(|ty| quote::quote!(<#ty as ::cartel_pg::protocol::value::encode::Param>::OID));
    let formats = types
        .iter()
        .map(|ty| quote::quote!(<#ty as ::cartel_pg::protocol::value::encode::Param>::FORMAT));
    let (ret, run) = match mode {
        Mode::Value | Mode::OptionalValue => {
            return Err(syn::Error::new_spanned(
                method,
                "PostgreSQL row results use one, first, or scalar",
            ));
        }
        Mode::One | Mode::First | Mode::Scalar => {
            let scalar = matches!(mode, Mode::Scalar);
            let mut ret = quote::quote!(::cartel_pg::api::results::Row<#port, #driver, #row, #scalar>);
            if !matches!(mode, Mode::One) {
                ret = quote::quote!(::core::option::Option<#ret>);
            }
            let run = quote::quote!(run_first::<#query, #group_id, #query_id, #ret>);
            (ret, run)
        }
        Mode::All => (
            quote::quote!(::cartel_pg::api::results::Collection<#port, #driver, #row>),
            quote::quote!(run_all::<#query, #group_id, #query_id>),
        ),
        Mode::Stream => (
            quote::quote!(::cartel_pg::api::results::Row<#port, #driver, #row>),
            quote::quote!(run_stream::<#query, #group_id, #query_id>),
        ),
        Mode::Command | Mode::Required => {
            let required = matches!(mode, Mode::Required);
            (
                quote::quote!(()),
                quote::quote!(run_command::<#query, #group_id, #query_id, #required>),
            )
        }
    };
    let ret = if matches!(mode, Mode::Stream) {
        quote::quote!(impl ::cartel_pg::api::traits::Stream<#driver, #route_id, Item = #ret>)
    } else {
        quote::quote!(impl ::cartel_pg::Fiber<#driver, Output = ::core::result::Result<#ret, ::cartel_pg::reply::Error<#driver, #route_id>>>)
    };
    let shape = match mode {
        Mode::Command | Mode::Required => quote::quote! { ::cartel_pg::schema::result::Command },
        _ => {
            let scalar = matches!(mode, Mode::Scalar);
            quote::quote! { ::cartel_pg::schema::result::Rows<#scalar> }
        }
    };
    let decls: Vec<_> = params
        .iter()
        .map(|(id, ty)| quote::quote! { #id: #ty })
        .collect();
    let ids = params.iter().map(|(id, _)| id);
    let mut values = quote::quote!(#(#ids),*);
    let bound = param::Param::apply(params.iter_mut().map(|(_, ty)| ty), &input).into_iter();
    let types = params.iter().map(|(_, ty)| ty);
    let mut params = quote::quote!(#(#types),*);
    if nominal {
        values = quote::quote!(#query);
        params = values.clone();
    } else if !single {
        values = quote::quote!((#values));
        params = quote::quote!((#params));
    }
    let binding = if project {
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
            const PARAM_OIDS: &[u32] = &[#(#oids,)*];
            const BIND: ::cartel_pg::schema::Bind<'static, Self> =
                ::cartel_pg::schema::Bind::fixed::<{ ::cartel_pg::schema::Bind::<Self>::size() }>();
            const PARAM_FORMAT_CODES: &[u16] =
                ::cartel_pg::schema::desc::Formats::codes::<true>(&[#(#formats,)*]);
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
                #app, #port: #app, #driver: #port,
                #instance, #route, #storage, #group_id, #caller, const #route_id: u8,
            >(
                #client: #caller,
                #(#decls,)*
            ) -> #ret + use<#app, #port, #driver, #instance, #route, #storage, #group_id, #caller, #route_id>
            where
                #instance: ::cartel_pg::port::Instance<Queries: #driver> + #driver,
                <<#instance as ::cartel_pg::port::Instance>::Queries as ::cartel_pg::schema::QuerySet>::Groups:
                    ::cartel_pg::schema::groups::List<(#query, #group_id, #query_id)>,
                #caller: Into<::cartel_pg::api::Client<
                    #app, #port, #driver, #instance, #route_id, #route, #storage,
                >>,
                #route: ::cartel_pg::port::ready::targets::Route<#driver, #route_id>,
                #storage: ::cartel_pg::api::Input<#driver>,
            {
                #client.into().#run(#values)
            }
        }
    })
}
