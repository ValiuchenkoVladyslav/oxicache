//! Sizes as they are given on the command line.

use std::num::NonZeroUsize;

/// A size in bytes, with or without K, M or G for the powers of 1024.
pub fn parse_size(s: &str) -> Result<NonZeroUsize, String> {
    let s = s.trim();
    let (num, mul) = match s.chars().last() {
        Some(c) if c.is_ascii_digit() => (s, 1usize),
        Some('K' | 'k') => (&s[..s.len() - 1], 1 << 10),
        Some('M' | 'm') => (&s[..s.len() - 1], 1 << 20),
        Some('G' | 'g') => (&s[..s.len() - 1], 1 << 30),
        _ => return Err(format!("unknown size suffix in {s:?}")),
    };
    let n = num.trim().parse::<usize>().map_err(|e| e.to_string())?;
    let n = n.checked_mul(mul);
    let n = n.ok_or_else(|| format!("size {s:?} is too large"))?;
    NonZeroUsize::new(n).ok_or_else(|| "a size must not be zero".into())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sizes() {
        for (s, n) in [
            ("1", 1),
            (" 3K ", 3 << 10),
            ("5 m", 5 << 20),
            ("2G", 2 << 30),
        ] {
            assert_eq!(parse_size(s).map(NonZeroUsize::get), Ok(n), "{s:?}");
        }
        for bad in ["", "K", "0", "0G", "-1", "1.5G", "1T", "99999999999G"] {
            assert!(parse_size(bad).is_err(), "{bad:?}");
        }
    }
}
