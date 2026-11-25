use crate::backend;
use crate::pred;
use std::collections;

use pred::sql::Sql;

pub(super) mod cte;
pub(super) mod query;
mod read;
mod row;
mod write;

#[derive(Clone, Copy)]
pub(super) enum Bound {
    Limit,
    Offset,
}

pub(super) struct State<'a, 'output> {
    pub(crate) names: &'a mut backend::Names,
    pub(crate) checks: proc_macro2::TokenStream,
    pub(super) params: &'a [backend::Param],
    pub(super) captures: Vec<backend::Capture>,
    pub(super) nonnegative: Vec<(usize, Bound)>,
    pub(super) return_type: &'output syn::ReturnType,
    pub(super) dialect: &'a backend::Dialect,
    pub(super) cte_map: collections::BTreeMap<String, syn::Path>,
}

impl State<'_, '_> {
    pub(crate) fn context(&self) -> pred::WhereContext<'_> {
        pred::WhereContext {
            params: self.params,
            dialect: self.dialect,
            cte_map: &self.cte_map,
        }
    }

    pub(super) fn predicate(
        &mut self,
        expr: Option<&syn::Expr>,
        scope: &pred::RowScope<'_>,
        columns: bool,
    ) -> syn::Result<Sql> {
        let operand = pred::build(expr, scope, columns, &self.context())?;
        let value = scope.bound(operand.rust);
        self.checks.extend(quote::quote! { let _: bool = #value; });
        Ok(operand.sql)
    }

    

    pub(super) fn parse(
        &self,
        scope: &pred::RowScope<'_>,
        expr: &syn::Expr,
    ) -> syn::Result<Option<pred::sql::Operand>> {
        scope.parse(expr, Some(self.params), self.dialect, &self.cte_map)
    }

}
