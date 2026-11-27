use crate::backend;
use crate::backend::Backend as _;
use crate::dialect::param;
use crate::{emit, shape::Terminator};
use syn::visit::Visit as _;

pub(crate) mod group;
pub(crate) mod row;
pub(crate) mod table;

pub(crate) struct PgBackend;

impl backend::Backend for PgBackend {
    fn dialect() -> backend::Dialect {
        backend::Dialect {
            rt_crate: syn::parse_quote! { ::cartel_pg },
            kind: backend::Kind::Pg,
        }
    }
}

pub(super) struct GroupQuery<'a> {
    pub(super) compiled: backend::Compiled<'a>,
    pub(super) group_ty: syn::Type,
    pub(super) group_ident: syn::Ident,
    pub(super) marker: syn::Ident,
    pub(super) method: syn::Ident,
    pub(super) vis: syn::Visibility,
}

impl PgBackend {
    pub(crate) fn expand(input: proc_macro::TokenStream) -> syn::Result<proc_macro2::TokenStream> {
        let decl: group::InstanceDecl = syn::parse(input)?;
        Ok(decl.expand())
    }

    pub(super) fn emit_query(
        q: GroupQuery<'_>,
        attrs: &[syn::Attribute],
    ) -> syn::Result<proc_macro2::TokenStream> {
        let GroupQuery {
            compiled: code,
            group_ty: group,
            group_ident: ident,
            marker,
            method,
            vis,
        } = q;
        let mut params = code.params;
        let caps = &code.captures;
        let plan = code.plan;
        let stmt = format!("{ident}.{method}");
        let query = &marker;
        let mut names = code.names;
        names.visit_type(&group);
        names.visit_ident(query);
        let bound = names.fresh("__CartelBound");
        let instance = names.fresh("__CartelInstance");
        let route = names.fresh("__CartelRoute");
        let storage = names.fresh("__CartelInput");
        let app = names.lifetime("__cartel_app_");
        let port = names.lifetime("__cartel_port_");
        let route_id = names.fresh("__CARTEL_ROUTE_");
        let driver = names.lifetime("__cartel_driver_");
        let input = names.lifetime("__cartel_input_");
        let client = names.fresh("__cartel_client_");
        let args = names.fresh("__cartel_arguments_");

        if caps.len() > i16::MAX as usize {
            return Err(syn::Error::new(
                method.span(),
                format!(
                    "PostgreSQL query has {} parameters; maximum is {}",
                    caps.len(),
                    i16::MAX
                ),
            ));
        }
        let single = params.len() == 1;
        let input_shape = |fields: proc_macro2::TokenStream| {
            if single {
                fields
            } else {
                quote::quote! { (#fields) }
            }
        };

        let mut oids = Vec::new();
        let mut arguments = Vec::new();
        let mut fmts = Vec::new();
        for &(fn_idx, _) in caps {
            let (_, ty) = &params[fn_idx];
            let meta = match ty {
                syn::Type::Reference(reference) => reference.elem.as_ref(),
                ty => ty,
            };
            oids.push(
                quote::quote! { <#meta as ::cartel_pg::protocol::value::encode::Param>::OID },
            );
            fmts.push(
                quote::quote! { <#meta as ::cartel_pg::protocol::value::encode::Param>::FORMAT },
            );
            let idx = syn::Index::from(fn_idx);
            let arg = match (single, ty) {
                (true, syn::Type::Reference(_)) => quote::quote! { &**#args },
                (true, _) => quote::quote! { #args },
                (false, syn::Type::Reference(_)) => quote::quote! { &*#args.#idx },
                (false, _) => quote::quote! { &#args.#idx },
            };
            arguments.push(arg);
        }

        let arguments = arguments
            .into_iter()
            .rev()
            .fold(quote::quote! { () }, |tail, head| {
                quote::quote! { (#head, #tail) }
            });

        let ids = params.iter().map(|(id, _)| id);
        let values = input_shape(quote::quote! { #(#ids),* });

        let cols = &plan.n_result_cols;
        let (value, run) = match &plan.dispatch {
            emit::Kind::Rows(Terminator::One, ty) => (
                quote::quote! { ::cartel_pg::api::results::Row<#port, #driver, #ty> },
                quote::quote! { run_one::<#query> },
            ),
            emit::Kind::Rows(Terminator::First, _) | emit::Kind::Aggregate(_) => {
                let scalar = matches!(plan.dispatch, emit::Kind::Aggregate(_));
                (
                    quote::quote! { ::core::option::Option<::cartel_pg::api::results::Row<#port, #driver, <#query as ::cartel_pg::schema::TypedQuery>::Row, #scalar>> },
                    quote::quote! { run_first::<#query, #scalar> },
                )
            }
            emit::Kind::Rows(Terminator::All, ty) => (
                quote::quote! { ::cartel_pg::api::results::Collection<#port, #driver, #ty> },
                if params.is_empty() {
                    quote::quote! { collect::<#query> }
                } else {
                    quote::quote! { run_all::<#query> }
                },
            ),
            emit::Kind::Rows(Terminator::Stream, ty) => (
                quote::quote! { ::cartel_pg::api::results::Row<#port, #driver, #ty> },
                quote::quote! { run_stream::<#query> },
            ),
            emit::Kind::NoRows(required) => (
                quote::quote! { () },
                quote::quote! { run_command::<#query, #required> },
            ),
        };
        let response = quote::quote! {
            ::core::result::Result<#value, ::cartel_pg::reply::Error<#driver, #route_id>>
        };
        let ret = if matches!(plan.dispatch, emit::Kind::Rows(Terminator::Stream, _)) {
            quote::quote! {
                impl ::cartel_pg::api::traits::Stream<#driver, #route_id, Item = #value> + use<#app, #port, #driver, #bound, #instance, #route, #storage, #route_id>
            }
        } else {
            quote::quote! {
                impl ::cartel_pg::Fiber<#driver, Output = #response> + use<#app, #port, #driver, #bound, #instance, #route, #storage, #route_id>
            }
        };
        let (row_ty, shape) = match &plan.dispatch {
            emit::Kind::Aggregate(declared) => (
                quote::quote! { <#declared as ::core::iter::IntoIterator>::Item },
                quote::quote! { ::cartel_pg::schema::result::Rows<true> },
            ),
            emit::Kind::Rows(_, ty) => (
                quote::quote! { #ty },
                quote::quote! { ::cartel_pg::schema::result::Rows },
            ),
            emit::Kind::NoRows(_) => (
                quote::quote! { () },
                quote::quote! { ::cartel_pg::schema::result::Command },
            ),
        };

        let text = Self::dialect().text(&plan.sql_parts);
        let sql = quote::quote! {
            const SQL: &str = #text;
        };

        let decls: Vec<proc_macro2::TokenStream> = params
            .iter()
            .map(|(id, ty)| quote::quote! { #id: #ty })
            .collect();

        let proof = code.proof;
        param::Param::<false>::apply(params.iter_mut().map(|(_, ty)| ty), &input);
        let inputs = params.iter().map(|(_, ty)| ty);
        let params = input_shape(quote::quote! { #(#inputs),* });

        Ok(quote::quote! {
            #vis struct #query;

            impl ::cartel_pg::schema::TypedQuery for #query {
                type Params<#input> = #params;
                type Row = #row_ty;
                type Result = #shape;
                type Group = #group;
                const STATEMENT_NAME: &str = #stmt;
                #sql
                const PARAM_OIDS: &[u32] = &[ #( #oids, )* ];
                const BIND: ::cartel_pg::schema::Bind<Self> =
                    ::cartel_pg::schema::Bind::fixed::<{ ::cartel_pg::schema::Bind::<Self>::size() }>();
                const N_RESULT_COLS: u16 = #cols;
                const PARAM_FORMAT_CODES: &[u16] =
                    ::cartel_pg::protocol::encode::format_codes::<true>(&[#(#fmts,)*]);
                const RESULT_FORMAT_CODES: &[u16] =
                    ::cartel_pg::protocol::encode::result_formats::<Self::Row, { Self::N_RESULT_COLS as usize }>();

                #[inline(always)]
                fn bind(
                    #args: &Self::Params<'_>,
                ) -> impl ::cartel_pg::protocol::value::encode::Arguments {
                    #arguments
                }
            }

            impl #group {
                #(#attrs)*
                #vis fn #method<
                    #app, #port: #app, #driver: #port,
                    #bound: ?Sized, #instance, #route, #storage, const #route_id: u8,
                >(
                    #client: ::cartel_pg::api::Client<
                        ::cartel_pg::api::Context<#app, #port, #driver, #bound, #instance, #route_id>,
                        #route, #storage,
                    >,
                    #( #decls, )*
                ) -> #ret
                where
                    #instance: ::cartel_pg::port::Instance<Queries: #driver> + #driver,
                    <#instance as ::cartel_pg::port::Instance>::Queries:
                        ::cartel_pg::schema::HasGroup<Self>,
                    #route: ::cartel_pg::api::Route<#driver, #route_id>,
                    #storage: ::cartel_pg::api::Input<#driver>,
                {
                    #client.#run(#values)
                }
            }

            #proof
        })
    }
}
