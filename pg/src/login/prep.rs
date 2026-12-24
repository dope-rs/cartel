use crate::config;
use zeroize::Zeroize as _;

/// unlike `stringprep::saslprep`: judges the letters before NFKC, keeps a refused password as it stands, wipes the memory
pub(crate) fn prepare(password: &mut zeroize::Zeroizing<String>) -> Result<(), config::Invalid> {
    use cartel_core::url::Error;
    use o3::{data::bytes::text::Clean, proof::range::Reach, store::vector::Pile};
    use stringprep::tables::bidi_r_or_al;
    use unicode_normalization::UnicodeNormalization as _;
    if Clean::read(password.as_bytes()).is_err() {
        return Err(config::Invalid::Nul("password"));
    }
    if password.is_ascii() {
        return Ok(());
    }
    let size = Reach::bytes(password.as_bytes());
    let mut mapped = zeroize::Zeroizing::new(Pile::string(size).map_err(Error::Alloc)?);
    let mut right = false;
    let mut left = false;
    for mut c in password.chars() {
        use stringprep::tables::{
            ascii_control_character, bidi_l, change_display_properties_or_deprecated,
            commonly_mapped_to_nothing, inappropriate_for_canonical_representation,
            inappropriate_for_plain_text, non_ascii_control_character, non_ascii_space_character,
            non_character_code_point, private_use, tagging_character, unassigned_code_point,
        };
        if non_ascii_space_character(c) {
            c = ' ';
        } else if commonly_mapped_to_nothing(c) {
            continue;
        } else if ascii_control_character(c)
            || non_ascii_control_character(c)
            || private_use(c)
            || non_character_code_point(c)
            || inappropriate_for_plain_text(c)
            || inappropriate_for_canonical_representation(c)
            || change_display_properties_or_deprecated(c)
            || tagging_character(c)
            || unassigned_code_point(c)
        {
            return Ok(());
        }
        right |= bidi_r_or_al(c);
        left |= bidi_l(c);
        mapped.push(c);
    }
    if mapped.is_empty()
        || right && (left || !mapped.starts_with(bidi_r_or_al) || !mapped.ends_with(bidi_r_or_al))
    {
        return Ok(());
    }
    password.zeroize();
    password.extend(mapped.nfkc());
    Ok(())
}
