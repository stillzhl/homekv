//! Deterministic seedable PRNG (`SplitMix64` seeding + `xoshiro256**`).
//!
//! All simulation randomness (network delays, drops, partitions, clock skews,
//! storage fault triggers, and client workload choices) flows exclusively
//! through [`SimPrng`].

/// Deterministic 64-bit PRNG backed by `xoshiro256**` seeded via `SplitMix64`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SimPrng {
    seed: u64,
    state: [u64; 4],
}

impl SimPrng {
    /// Construct a new PRNG deterministically from a single `u64` seed.
    pub fn from_seed(seed: u64) -> Self {
        let mut sm = seed;
        let mut next_sm = || {
            sm = sm.wrapping_add(0x9E37_79B9_7F4A_7C15);
            let mut z = sm;
            z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
            z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
            z ^ (z >> 31)
        };
        let mut state = [next_sm(), next_sm(), next_sm(), next_sm()];
        if state == [0; 4] {
            state[0] = 1;
        }
        Self { seed, state }
    }

    /// Return the original seed used to initialize this PRNG.
    pub const fn seed(&self) -> u64 {
        self.seed
    }

    /// Generate the next uniformly distributed `u64`.
    pub fn next_u64(&mut self) -> u64 {
        let result = self.state[1].wrapping_mul(5).rotate_left(7).wrapping_mul(9);
        let t = self.state[1] << 17;

        self.state[2] ^= self.state[0];
        self.state[3] ^= self.state[1];
        self.state[1] ^= self.state[2];
        self.state[0] ^= self.state[3];

        self.state[2] ^= t;
        self.state[3] = self.state[3].rotate_left(45);

        result
    }

    /// Return an unbiased integer in `[0, upper_exclusive)`.
    /// Returns `0` when `upper_exclusive <= 1`.
    pub fn range(&mut self, upper_exclusive: u64) -> u64 {
        if upper_exclusive <= 1 {
            return 0;
        }
        let zone = (u64::MAX / upper_exclusive) * upper_exclusive;
        loop {
            let candidate = self.next_u64();
            if candidate < zone {
                return candidate % upper_exclusive;
            }
        }
    }

    /// Return an unbiased `usize` in `[0, upper_exclusive)`.
    pub fn range_usize(&mut self, upper_exclusive: usize) -> usize {
        self.range(upper_exclusive as u64) as usize
    }

    /// Return an unbiased integer in `[lo, hi]` (returns `lo` if `hi <= lo`).
    pub fn range_inclusive_u64(&mut self, lo: u64, hi: u64) -> u64 {
        if hi <= lo {
            return lo;
        }
        let span = hi - lo;
        if span == u64::MAX {
            self.next_u64()
        } else {
            lo + self.range(span + 1)
        }
    }

    /// Return `true` with probability `ppm / 1_000_000`.
    pub fn chance_ppm(&mut self, ppm: u32) -> bool {
        if ppm == 0 {
            return false;
        }
        if ppm >= 1_000_000 {
            return true;
        }
        self.range(1_000_000) < u64::from(ppm)
    }

    /// Pick a random element from `items`, or `None` if empty.
    pub fn choose<'a, T>(&mut self, items: &'a [T]) -> Option<&'a T> {
        if items.is_empty() {
            None
        } else {
            Some(&items[self.range_usize(items.len())])
        }
    }

    /// Shuffle `items` in-place using deterministic Fisher-Yates.
    pub fn shuffle<T>(&mut self, items: &mut [T]) {
        for i in (1..items.len()).rev() {
            let j = self.range_usize(i + 1);
            items.swap(i, j);
        }
    }
}
