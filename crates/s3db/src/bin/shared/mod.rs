//! What the binaries have in common. In a directory without a `main.rs`, so
//! Cargo doesn't take it for one more binary.

/// `text` from storage, fit for a terminal: whoever can write there could
/// otherwise move the cursor, retitle the window or fake a line of output with
/// the name of an object. The direction and line separators aren't control
/// characters, but reorder or break what is shown just the same.
pub fn printable(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    for c in text.chars() {
        let reorders =
            matches!(c, '\u{61c}' | '\u{200e}' | '\u{200f}' | '\u{2028}'..='\u{202e}' | '\u{2066}'..='\u{2069}');
        if c.is_control() || reorders {
            out.extend(c.escape_default());
        } else {
            out.push(c);
        }
    }
    out
}
