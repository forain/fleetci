//! What two builds of one commit may differ in (`warm_check_mask`): a value
//! inside a file, such as the time in a kernel's build tag. Every other byte
//! still counts, and so does the value's length.

use regex::bytes::Regex;
use serde::{Deserialize, Deserializer};

/// Stands for each byte of a value left out. Not NUL: a shorter value with
/// more padding must not look like a longer one.
const FILLER: u8 = b'*';

/// The first group of a mask is the value.
pub fn compile(mask: &str) -> Result<Regex, String> {
    let re = Regex::new(mask).map_err(|e| format!("warm_check_mask: {e}"))?;
    if re.captures_len() != 2 {
        return Err(format!(
            "warm_check_mask: {mask:?} needs exactly one group ( ) around the value to leave out"
        ));
    }
    Ok(re)
}

/// A mask that cannot work is found when the worker starts, not at night.
pub fn checked<'de, D: Deserializer<'de>>(d: D) -> Result<Vec<String>, D::Error> {
    let masks = Vec::<String>::deserialize(d)?;
    for m in &masks {
        compile(m).map_err(serde::de::Error::custom)?;
    }
    Ok(masks)
}

/// Leaves the masks' values out of `data`; false if it has none. A mask that
/// matches more than once leaves nothing out: which one is meant is unknown.
pub fn apply(data: &mut [u8], masks: &[Regex]) -> bool {
    let mut found = Vec::new();
    for re in masks {
        let mut all = re.captures_iter(data);
        if let (Some(one), None) = (all.next(), all.next()) {
            found.extend(one.get(1).map(|v| v.range()));
        }
    }
    for r in &found {
        data[r.clone()].fill(FILLER);
    }
    !found.is_empty()
}

#[cfg(test)]
mod tests {
    use super::*;

    const MASK: &str = r"\x7fBUILD-TAG:[0-9a-f]{10}-([0-9]{8}T[0-9]{4}Z)\x00";

    fn kernel(tag: &str) -> Vec<u8> {
        let mut v = b"\x7fELF\xff\xfe code \x7fBUILD-TAG:".to_vec();
        v.extend(tag.as_bytes());
        v.resize(80, 0);
        v.extend(b"more \x80 code");
        v
    }

    fn masked(mut data: Vec<u8>) -> (bool, Vec<u8>) {
        let hit = apply(&mut data, &[compile(MASK).unwrap()]);
        (hit, data)
    }

    #[test]
    fn only_the_value_is_left_out() {
        let a = kernel("0123456789-20260102T0304Z");
        let b = kernel("0123456789-20260102T0305Z");
        assert_ne!(a, b);
        assert_eq!(masked(a.clone()), masked(b.clone()));
        assert!(masked(a.clone()).0);
        // Every other byte counts: before, in and behind the tag.
        let time = 34..49;
        assert_eq!(&a[time.clone()], b"20260102T0304Z\0");
        for i in 0..b.len() {
            let mut c = b.clone();
            c[i] ^= 1;
            let same = masked(a.clone()) == masked(c.clone());
            let digit = |x: u8| x.is_ascii_digit();
            let in_value = time.contains(&i) && digit(b[i]) && digit(c[i]);
            assert_eq!(same, in_value, "byte {i}");
        }
    }

    #[test]
    fn a_tag_of_another_form_is_left_as_it_is() {
        let good = masked(kernel("0123456789-20260102T0304Z"));
        for tag in [
            "",
            "dev",
            "0123456789-20260102T0304Z-more",
            "0123456789-20260102T03045Z",
            "0123456789-20260102T030Z",
            "9876543210-20260102T0304Z",
        ] {
            assert_ne!(masked(kernel(tag)), good, "{tag}");
        }
        // Two of them: neither is left out.
        let twice = [kernel("0123456789-20260102T0304Z"), good.1].concat();
        assert!(masked(twice).0, "a filled one is no tag any more");
        let k = kernel("0123456789-20260102T0304Z");
        let twice = [k.clone(), k].concat();
        assert_eq!(masked(twice.clone()), (false, twice));
    }

    #[test]
    fn the_length_of_a_value_counts() {
        let re = [compile(r"v=([0-9]+)\x00").unwrap()];
        let (mut a, mut b) = (b"v=12\0\0".to_vec(), b"v=123\0".to_vec());
        assert!(apply(&mut a, &re) && apply(&mut b, &re));
        assert_ne!(a, b);
    }

    #[test]
    fn a_mask_that_cannot_work_is_refused() {
        for bad in ["(", "no group", "(two)(groups)"] {
            assert!(compile(bad).is_err(), "{bad}");
        }
    }
}
