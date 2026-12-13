use crate::backend::{Names, Parameters};
use proc_macro2::TokenStream;
use quote::quote;
use syn::visit_mut;
use syn::visit_mut::VisitMut as _;

struct Param<'a, T>(&'a mut Names<T>, Option<syn::Lifetime>);

pub(super) fn signature(params: &mut Parameters) -> (Option<syn::Lifetime>, TokenStream) {
    let mut param = Param(&mut params.names, None);
    let decls = params
        .inputs
        .iter_mut()
        .map(|(id, ty)| {
            param.visit_type_mut(ty);
            quote!(#id: #ty,)
        })
        .collect();
    (param.1, decls)
}

pub(super) fn input(params: &[(syn::Ident, syn::Type)]) -> (TokenStream, TokenStream) {
    if let [(id, ty)] = params {
        return (quote!(#ty), quote!(#id));
    }
    let types = params.iter().map(|slot| &slot.1);
    let values = params.iter().map(|slot| &slot.0);
    (quote!((#(#types),*)), quote!((#(#values),*)))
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
