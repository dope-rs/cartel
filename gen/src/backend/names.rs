use std::collections::BTreeSet;
use syn::visit;

#[derive(Default)]
pub(crate) struct Names(BTreeSet<String>);

impl Names {
    pub(crate) fn fresh(&mut self, prefix: &str) -> syn::Ident {
        let mut name = format!("{prefix}{}", self.0.len());
        while !self.0.insert(name.clone()) {
            name.push('_');
        }
        syn::Ident::new(&name, proc_macro2::Span::mixed_site())
    }

    pub(crate) fn lifetime(&mut self, prefix: &str) -> syn::Lifetime {
        let ident = self.fresh(prefix);
        syn::Lifetime::new(&format!("'{ident}"), ident.span())
    }
}

impl<'ast> visit::Visit<'ast> for Names {
    fn visit_ident(&mut self, ident: &'ast syn::Ident) {
        self.0.insert(crate::ext::name(ident));
    }
}
