pub(super) fn bit_get(bits: &[u64; 2], i: usize) -> bool {
    (bits[i / 64] >> (i % 64)) & 1 == 1
}
pub(super) fn bit_set(bits: &mut [u64; 2], i: usize) {
    bits[i / 64] |= 1 << (i % 64);
}
pub(super) fn bit_clear(bits: &mut [u64; 2], i: usize) {
    bits[i / 64] &= !(1 << (i % 64));
}
pub(super) fn bit_range_set(bits: &mut [u64; 2], start: usize, len: usize) {
    for i in start..start + len {
        bit_set(bits, i);
    }
}
pub(super) fn bit_range_clear(bits: &mut [u64; 2], start: usize, len: usize) {
    for i in start..start + len {
        bit_clear(bits, i);
    }
}
pub(super) fn bit_popcount(bits: &[u64; 2]) -> usize {
    (bits[0].count_ones() + bits[1].count_ones()) as usize
}

// ===== meta log: 1D 位图 (pending 去重, 1 bit / vpid) =====

pub(super) fn bit64_get(bits: &[u64], i: usize) -> bool {
    bits.get(i / 64).is_some_and(|w| (w >> (i % 64)) & 1 == 1)
}
pub(super) fn bit64_set(bits: &mut [u64], i: usize) {
    if let Some(w) = bits.get_mut(i / 64) {
        *w |= 1 << (i % 64);
    }
}
pub(super) fn bit64_clear(bits: &mut [u64], i: usize) {
    if let Some(w) = bits.get_mut(i / 64) {
        *w &= !(1 << (i % 64));
    }
}
