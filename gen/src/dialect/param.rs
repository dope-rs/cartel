use syn::visit_mut;
use syn::visit_mut::VisitMut as _;

pub(super) struct Param<'a>(&'a syn::Lifetime);

impl<'a> Param<'a> {
    pub(super) fn apply<'t>(
        types: impl IntoIterator<Item = &'t mut syn::Type>,
        lifetime: &'a syn::Lifetime,
    ) {
        for ty in types {
            Self(lifetime).visit_type_mut(ty);
        }
    }
}

impl visit_mut::VisitMut for Param<'_> {
    fn visit_type_mut(&mut self, ty: &mut syn::Type) {
        if !matches!(ty, syn::Type::FnPtr(_)) {
            visit_mut::visit_type_mut(self, ty);
        }
    }

    fn visit_path_arguments_mut(&mut self, args: &mut syn::PathArguments) {
        if let syn::PathArguments::AngleBracketed(args) = args {
            visit_mut::visit_angle_bracketed_generic_arguments_mut(self, args);
        }
    }

    fn visit_type_reference_mut(&mut self, ty: &mut syn::TypeReference) {
        if ty
            .lifetime
            .as_ref()
            .is_none_or(|lifetime| lifetime.ident == "_")
        {
            ty.lifetime = Some(self.0.clone());
        }
        visit_mut::visit_type_reference_mut(self, ty);
    }
}
