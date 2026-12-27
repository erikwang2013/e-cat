// Copyright (c) 2026 erik <erik@erik.xyz> — https://erik.xyz
//! 无依赖布隆过滤器（穿透前置过滤）。
use super::{fnv1a, splitmix64};

/// 无依赖布隆过滤器（穿透前置过滤）。
///
/// 能力边界：只提供 `insert`/`contains`，无自动扩容，单线程 owned 使用；
/// 多线程共享请自行包 `RwLock`/`Mutex`。接入点：回源前 `if !filter.contains(k)`
/// 直接返回未命中，loader 成功后 `insert` 存在的 key。
#[derive(Debug, Clone)]
pub struct BloomFilter {
    bits: Vec<u64>,
    hashes: u32,
}

impl BloomFilter {
    /// 按预期元素数与误判率估算位数组大小；参数会钳制到合理范围。
    pub fn new(expected_items: usize, false_positive_rate: f64) -> Self {
        let n = expected_items.max(1) as f64;
        let p = if false_positive_rate.is_finite() {
            false_positive_rate.clamp(1e-9, 0.5)
        } else {
            0.01
        };
        let ln2 = std::f64::consts::LN_2;
        let raw = (-n * p.ln() / (ln2 * ln2)).ceil();
        let bits = if raw.is_finite() && raw >= 64.0 {
            raw.min(usize::MAX as f64 / 8.0) as usize
        } else {
            64
        };
        let k = ((bits as f64 / n) * ln2).round().clamp(1.0, 16.0) as u32;
        Self {
            bits: vec![0; bits.div_ceil(64)],
            hashes: k,
        }
    }

    fn positions(&self, item: &[u8]) -> Vec<usize> {
        let h1 = fnv1a(item);
        let h2 = splitmix64(h1) | 1;
        let len = (self.bits.len() * 64) as u64;
        (0..self.hashes)
            .map(|i| (h1.wrapping_add((i as u64).wrapping_mul(h2)) % len) as usize)
            .collect()
    }

    pub fn insert(&mut self, item: &[u8]) {
        for pos in self.positions(item) {
            self.bits[pos / 64] |= 1u64 << (pos % 64);
        }
    }

    pub fn contains(&self, item: &[u8]) -> bool {
        self.positions(item)
            .iter()
            .all(|&pos| self.bits[pos / 64] & (1u64 << (pos % 64)) != 0)
    }
}
