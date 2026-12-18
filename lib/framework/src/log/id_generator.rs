use std::fmt;
use std::sync::LazyLock;
use std::sync::atomic::AtomicU32;
use std::sync::atomic::Ordering;

static ID_GENERATOR: LazyLock<IdGenerator> = LazyLock::new(IdGenerator::init);

pub fn next_id(timestamp_millis: i64) -> Id {
    ID_GENERATOR.next_with_millis(timestamp_millis)
}

/// 24 hex chars. `Copy`, so it can be read where the action itself can't be borrowed.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Id([u8; Id::LEN]);

impl Id {
    const LEN: usize = 24;

    pub const fn as_str(&self) -> &str {
        // SAFETY: only built from HEX bytes, all ASCII
        unsafe { str::from_utf8_unchecked(&self.0) }
    }
}

impl fmt::Display for Id {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

struct IdGenerator {
    counter: AtomicU32,
    process_random: [u8; 5],
}

impl IdGenerator {
    fn init() -> IdGenerator {
        IdGenerator { counter: AtomicU32::new(rand::random()), process_random: rand::random() }
    }

    fn next_with_millis(&self, timestamp_millis: i64) -> Id {
        const HEX: &[u8; 16] = b"0123456789ABCDEF";

        let seconds = timestamp_millis.div_euclid(1000) as u32;
        let counter = self.counter.fetch_add(1, Ordering::Relaxed);
        let mut bytes = [0_u8; 12];
        bytes[..4].copy_from_slice(&seconds.to_be_bytes());
        bytes[4..9].copy_from_slice(&self.process_random);
        bytes[9..].copy_from_slice(&counter.to_be_bytes()[1..]);

        let mut buf = [0_u8; Id::LEN];
        for (chunk, &b) in buf.as_chunks_mut::<2>().0.iter_mut().zip(&bytes) {
            chunk[0] = HEX[(b >> 4) as usize];
            chunk[1] = HEX[(b & 0xf) as usize];
        }
        Id(buf)
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::AtomicU32;

    use super::IdGenerator;

    #[test]
    fn next_id_format() {
        let generator =
            IdGenerator { counter: AtomicU32::new(0x12FF_FFFF), process_random: [0x01, 0x23, 0x45, 0x67, 0x89] };
        assert_eq!(generator.next_with_millis(1_700_000_000_998).as_str(), "6553F1000123456789FFFFFF");
        assert_eq!(generator.next_with_millis(1_700_000_000_999).as_str(), "6553F1000123456789000000");
        assert_eq!(generator.next_with_millis(1_700_000_001_000).as_str(), "6553F1010123456789000001");
    }
}
