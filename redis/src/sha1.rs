pub(crate) const fn hex(text: &[u8]) -> [u8; 40] {
    let mut state = [0x67452301, 0xefcdab89, 0x98badcfe, 0x10325476, 0xc3d2e1f0];
    let mut rest = text;
    while let Some((block, tail)) = rest.split_first_chunk::<64>() {
        compress(&mut state, block);
        rest = tail;
    }
    let mut last = [0; 64];
    last.split_at_mut(rest.len()).0.copy_from_slice(rest);
    last[rest.len()] = 0x80;
    if rest.len() >= 56 {
        compress(&mut state, &last);
        last = [0; 64];
    }
    last.split_at_mut(56)
        .1
        .copy_from_slice(&(text.len() as u64).wrapping_mul(8).to_be_bytes());
    compress(&mut state, &last);
    let mut hex = [0; 40];
    let mut i = 0;
    while i < 20 {
        use o3::proof::decimal::Printer;
        let byte = state[i / 4].to_be_bytes()[i % 4];
        [hex[2 * i], hex[2 * i + 1]] = Printer::hex(byte);
        i += 1;
    }
    hex
}

const fn compress(state: &mut [u32; 5], block: &[u8; 64]) {
    let [mut a, mut b, mut c, mut d, mut e] = *state;
    let mut w = [0u32; 16];
    let (words, _) = block.as_chunks::<4>();
    let mut i = 0;
    while i < 80 {
        let word = if i < 16 {
            u32::from_be_bytes(words[i])
        } else {
            (w[(i - 3) % 16] ^ w[(i - 8) % 16] ^ w[(i - 14) % 16] ^ w[i % 16]).rotate_left(1)
        };
        w[i % 16] = word;
        let (f, k) = match i {
            0..20 => ((b & c) | (!b & d), 0x5a827999),
            20..40 => (b ^ c ^ d, 0x6ed9eba1),
            40..60 => ((b & c) | ((b | c) & d), 0x8f1bbcdc),
            _ => (b ^ c ^ d, 0xca62c1d6),
        };
        let next = a
            .rotate_left(5)
            .wrapping_add(f)
            .wrapping_add(e)
            .wrapping_add(k)
            .wrapping_add(word);
        [a, b, c, d, e] = [next, a, b.rotate_left(30), c, d];
        i += 1;
    }
    let mut j = 0;
    while j < 5 {
        state[j] = state[j].wrapping_add([a, b, c, d, e][j]);
        j += 1;
    }
}
