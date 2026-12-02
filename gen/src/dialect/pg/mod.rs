use crate::backend::{self, Mode};
use crate::dialect::param;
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
        query_vis,
    } = q;
    let stmt = format!("{ident}.{method}");
    let mut names = std::mem::take(&mut code.names);
    names.visit_type(&group);
    names.visit_ident(&query);
    let instance = names.fresh("__CartelInstance");
    let route = names.fresh("__CartelRoute");
    let storage = names.fresh("__CartelInput");
    let group_path = names.fresh("__CartelGroupPath");
    let item_path = (0..index).fold(quote::quote! { () }, |tail, _| {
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
        quote::quote!(&'static [u8])
    } else {
        quote::quote!(::cartel_pg::schema::Span)
    };
    let (types, arguments) = code.bindings(&args)?;
    let mut params = code.params;
    let mode = code.mode;
    let row = code.row;
    let sql = code.sql;
    let single = params.len() == 1;
    let input_shape = |fields: proc_macro2::TokenStream| {
        if single {
            fields
        } else {
            quote::quote!((#fields))
        }
    };
    let oids = types
        .iter()
        .map(|ty| quote::quote!(<#ty as ::cartel_pg::protocol::value::encode::Param>::OID));
    let formats = types
        .iter()
        .map(|ty| quote::quote!(<#ty as ::cartel_pg::protocol::value::encode::Param>::FORMAT));
    let ids = params.iter().map(|(id, _)| id);
    let values = input_shape(quote::quote! { #(#ids),* });
    let body = quote::quote!(
        <<#storage as ::cartel_pg::api::Input<#driver>>::Frame as ::cartel_pg::api::Frame>::Body<#query>
    );
    let (ret, run) = match mode {
        Mode::Value | Mode::OptionalValue => {
            return Err(syn::Error::new_spanned(
                method,
                "PostgreSQL row results use one, first, or scalar",
            ));
        }
        Mode::One => (
            quote::quote! {
                ::cartel_pg::api::ops::First<#app, #port, #driver, #instance, #route,
                    ::cartel_pg::api::results::Row<#port, #driver, #row>, #route_id, #body>
            },
            quote::quote!(run_one::<#query, #group_path, #item_path>),
        ),
        Mode::First | Mode::Scalar => {
            let scalar = matches!(mode, Mode::Scalar);
            (
                quote::quote! {
                    ::cartel_pg::api::ops::First<#app, #port, #driver, #instance, #route,
                        Option<::cartel_pg::api::results::Row<#port, #driver, #row, #scalar>>, #route_id, #body>
                },
                quote::quote!(run_first::<#query, #group_path, #item_path, #scalar>),
            )
        }
        Mode::All => (
            quote::quote!(::cartel_pg::api::ops::All<#app, #port, #driver, #instance, #route, #row, #route_id, #body>),
            quote::quote!(run_all::<#query, #group_path, #item_path>),
        ),
        Mode::Stream => (
            quote::quote! {
                ::cartel_pg::api::ops::Stream<#app, #port, #driver, #instance, #route,
                    ::cartel_pg::api::results::Row<#port, #driver, #row>, #route_id, false, true, #body>
            },
            quote::quote!(run_stream::<#query, #group_path, #item_path>),
        ),
        Mode::Command | Mode::Required => {
            let required = matches!(mode, Mode::Required);
            (
                quote::quote!(::cartel_pg::api::ops::Command<#app, #port, #driver, #instance, #route, #route_id, #required, #body>),
                quote::quote!(run_command::<#query, #group_path, #item_path, #required>),
            )
        }
    };
    let shape = match mode {
        Mode::Command | Mode::Required => quote::quote! { ::cartel_pg::schema::result::Command },
        _ => {
            let scalar = matches!(mode, Mode::Scalar);
            quote::quote! { ::cartel_pg::schema::result::Rows<#scalar> }
        }
    };
    let declarations: Vec<_> = params
        .iter()
        .map(|(id, ty)| quote::quote! { #id: #ty })
        .collect();
    param::Param::apply(params.iter_mut().map(|(_, ty)| ty), &input);
    let types = params.iter().map(|(_, ty)| ty);
    let params = input_shape(quote::quote! { #(#types),* });

    Ok(quote::quote! {
        #query_vis struct #query;

        impl ::cartel_pg::schema::TypedQuery for #query {
            type Params<#input> = #params;
            type Wire = #wire;
            type Row = #row;
            type Result = #shape;
            const STATEMENT_NAME: &str = #stmt;
            const SQL: &str = #sql;
            const PARAM_OIDS: &[u32] = &[#(#oids,)*];
            const BIND: ::cartel_pg::schema::Bind<Self> =
                ::cartel_pg::schema::Bind::fixed::<{ ::cartel_pg::schema::Bind::<Self>::size() }>();
            const PARAM_FORMAT_CODES: &[u16] =
                ::cartel_pg::protocol::encode::format_codes::<true>(&[#(#formats,)*]);
            const RESULT_FORMAT_CODES: &[u16] =
                ::cartel_pg::protocol::encode::result_formats::<Self::Row, { Self::N_RESULT_COLS as usize }>();

            #[inline(always)]
            fn bind(#args: &Self::Params<'_>) -> impl ::cartel_pg::protocol::value::encode::Arguments {
                #arguments
            }
        }

        impl #group {
            #(#attrs)*
            #vis fn #method<
                #app, #port: #app, #driver: #port,
                #instance, #route, #storage, #group_path, #caller, const #route_id: u8,
            >(
                #client: #caller,
                #(#declarations,)*
            ) -> #ret
            where
                #instance: ::cartel_pg::port::Instance<Queries: #driver> + #driver,
                <<#instance as ::cartel_pg::port::Instance>::Queries as ::cartel_pg::schema::QuerySet>::Groups:
                    ::cartel_pg::schema::groups::List<(#query, #group_path, #item_path)>,
                #caller: Into<::cartel_pg::api::Client<
                    #app, #port, #driver, #instance, #route_id, #route, #storage,
                >>,
                #route: ::cartel_pg::api::Route<#driver, #route_id>,
                #storage: ::cartel_pg::api::Input<#driver>,
            {
                #client.into().#run(#values)
            }
        }
    })
}
