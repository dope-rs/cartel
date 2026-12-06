use syn::visit_mut;

pub(super) struct Borrow(pub(super) bool);

impl visit_mut::VisitMut for Borrow {
    fn visit_type_reference_mut(&mut self, ty: &mut syn::TypeReference) {
        self.0 = true;
        ty.lifetime = Some(syn::parse_quote!('input));
        visit_mut::visit_type_reference_mut(self, ty);
    }

    fn visit_lifetime_mut(&mut self, lifetime: &mut syn::Lifetime) {
        if lifetime.ident == "_" {
            self.0 = true;
            *lifetime = syn::parse_quote!('input);
        }
    }
}
