use proc_macro2::TokenStream;
use quote::{ToTokens, quote};
use syn::visit_mut;
use syn::visit_mut::VisitMut as _;

struct Param<'a, T>(&'a mut crate::backend::Names<T>, Option<syn::Lifetime>);

pub(super) fn lifetimes<T>(
    params: &mut [(syn::Ident, syn::Type)],
    names: &mut crate::backend::Names<T>,
) -> Option<syn::Lifetime> {
    let mut param = Param(names, None);
    for (_, ty) in params {
        param.visit_type_mut(ty);
    }
    param.1
}

pub(super) fn input<T: ToTokens>(parts: impl ExactSizeIterator<Item = T>) -> TokenStream {
    if parts.len() == 1 {
        quote!(#(#parts)*)
    } else {
        quote!((#(#parts),*))
    }
}

impl<T> visit_mut::VisitMut for Param<'_, T> {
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
            let input = self
                .1
                .get_or_insert_with(|| self.0.lifetime("__cartel_input_"));
            ty.lifetime = Some(input.clone());
        }
        visit_mut::visit_type_reference_mut(self, ty);
    }
}
