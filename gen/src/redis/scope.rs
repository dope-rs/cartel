use proc_macro2::{Literal, Span, TokenStream};
use quote::quote;
use std::collections::{BTreeMap, BTreeSet};

pub(super) fn dispatch(prefixes: &BTreeSet<Vec<String>>) -> TokenStream {
    let mut edges = BTreeMap::new();
    let mut states = 1;
    for path in prefixes {
        let mut state = 1;
        for (index, word) in path.iter().enumerate() {
            state = *edges.entry((state, word)).or_insert_with(|| {
                if prefixes.contains(&path[..=index]) {
                    0
                } else {
                    states += 1;
                    states
                }
            });
            if state == 0 {
                break;
            }
        }
    }
    let longest = edges.keys().map(|edge| edge.1.len()).max().unwrap_or(0);
    let width = 16usize;
    let mut buckets = vec![Vec::new(); (longest + 1) * width];
    let repr = if u8::try_from(edges.len()).is_ok() {
        quote!(u8)
    } else {
        quote!(usize)
    };
    let number = Literal::usize_unsuffixed;
    for ((from, word), to) in edges {
        let bucket =
            word.len() * width + usize::from(word.as_bytes()[0].to_ascii_uppercase()) % width;
        let word = syn::LitByteStr::new(word.as_bytes(), Span::call_site());
        let (from, to) = (number(from), number(to));
        buckets[bucket].push(quote!((#from, #to, #word)));
    }
    let mut end = 0;
    let ends = buckets.iter().map(|bucket| {
        end += bucket.len();
        number(end)
    });
    let rows = buckets.iter().flatten();
    quote! {
        fn next(state: #repr, word: &[u8]) -> Option<#repr> {
            const OFFSETS: &[#repr] = &[0, #(#ends),*];
            const EDGES: &[(#repr, #repr, &[u8])] = &[#(#rows),*];
            if word.len() > #longest { return None; }
            let bucket = word.len() * #width + usize::from(word.first()?.to_ascii_uppercase()) % #width;
            EDGES[usize::from(OFFSETS[bucket])..usize::from(OFFSETS[bucket + 1])].iter()
                .find_map(|&(from, to, key)| (from == state && key.eq_ignore_ascii_case(word)).then_some(to))
        }
        let mut state = 1;
        for word in words {
            match next(state, word) {
                Some(0) => return true,
                Some(child) => state = child,
                None => return false,
            }
        }
        false
    }
}
