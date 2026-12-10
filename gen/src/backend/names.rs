use std::collections::BTreeMap;
use syn::visit::Visit;

#[derive(Default)]
pub(crate) struct Names<T> {
    pub(super) saved: BTreeMap<String, T>,
    issued: usize,
}

impl<T> Names<T> {
    pub(crate) fn fresh(&mut self, prefix: &str) -> syn::Ident {
        let mut name = format!("{prefix}{}", self.saved.len() + self.issued);
        self.issued += 1;
        while self.saved.contains_key(&name) {
            name.push('_');
        }
        syn::Ident::new(&name, proc_macro2::Span::mixed_site())
    }

    pub(crate) fn lifetime(&mut self, prefix: &str) -> syn::Lifetime {
        let ident = self.fresh(prefix);
        syn::Lifetime {
            apostrophe: ident.span(),
            ident,
        }
    }
}

impl<'ast, T: Default> Visit<'ast> for Names<T> {
    fn visit_ident(&mut self, ident: &'ast syn::Ident) {
        self.saved.entry(crate::ext::name(ident)).or_default();
    }
}
