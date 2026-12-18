/// Byte `i` of rank `rank`'s pattern (matches `mlx_peer.py`).
pub fn pattern(rank: usize, len: usize) -> Vec<u8> {
    (0..len)
        .map(|i| u8::try_from((i * 131 + rank * 17 + i / 4096) % 251).expect("below 251"))
        .collect()
}
