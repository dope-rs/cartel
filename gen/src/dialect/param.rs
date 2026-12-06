use proc_macro2::TokenStream;
use quote::quote;
use syn::visit_mut;
use syn::visit_mut::VisitMut as _;

struct Param<'a>(&'a syn::Lifetime, Option<&'a syn::Lifetime>);

pub(super) fn inputs<'a>(
    params: &mut [(syn::Ident, syn::Type)],
    lifetime: &'a syn::Lifetime,
    packed: Option<&syn::Ident>,
) -> (TokenStream, TokenStream, Option<&'a syn::Lifetime>) {
    let mut param = Param(lifetime, None);
    for slot in &mut *params {
        param.visit_type_mut(&mut slot.1);
    }
    let ids = params.iter().map(|slot| &slot.0);
    let types = params.iter().map(|slot| &slot.1);
    let shape = quote!(#(#types),*);
    if params.len() == 1 {
        (shape, quote!(#(#ids)*), param.1)
    } else {
        let values = packed.map_or_else(|| quote!((#(#ids),*)), quote::ToTokens::to_token_stream);
        (quote!((#shape)), values, param.1)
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
            self.1 = Some(self.0);
        }
        visit_mut::visit_type_reference_mut(self, ty);
    }
}
