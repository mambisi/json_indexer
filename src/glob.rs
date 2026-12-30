use crate::{Error, Result};

// The common literal and trailing-star cases are handled directly by index
// bounds. Only patterns with a residual wildcard need a matcher.
pub(crate) struct Glob(Vec<Token>);

enum Token {
    Many,
    Any,
    Char(char),
    Class {
        negated: bool,
        ranges: Vec<(char, char)>,
    },
}

// Keep ASCII runs cheap even when a string has a Unicode suffix. The
// pending iterator handles lowercase mappings that expand to several chars.
#[derive(Clone)]
struct Folded<'a> {
    chars: std::str::Chars<'a>,
    pending: Option<std::char::ToLowercase>,
}

impl Iterator for Folded<'_> {
    type Item = char;
    #[inline]
    fn next(&mut self) -> Option<char> {
        if let Some(tail) = &mut self.pending {
            if let Some(ch) = tail.next() {
                return Some(ch);
            }
            self.pending = None;
        }
        let ch = self.chars.next()?;
        if ch.is_ascii() {
            return Some(ch.to_ascii_lowercase());
        }
        let mut lower = ch.to_lowercase();
        let first = lower.next();
        self.pending = Some(lower);
        first
    }
}

impl Glob {
    pub fn compile(pattern: &str) -> Result<Self> {
        let mut tokens = Vec::new();
        let mut chars = pattern.chars().peekable();
        while let Some(c) = chars.next() {
            tokens.push(match c {
                '*' if matches!(tokens.last(), Some(Token::Many)) => continue,
                '*' => Token::Many,
                '?' => Token::Any,
                '[' => {
                    let negated = chars.next_if_eq(&'!').is_some();
                    let mut ranges = Vec::new();
                    loop {
                        let lo = chars
                            .next()
                            .ok_or(Error::InvalidQuery("Unclosed character class"))?;
                        if lo == ']' && !ranges.is_empty() {
                            break;
                        }
                        let mut hi = lo;
                        if chars.peek() == Some(&'-') && chars.clone().nth(1) != Some(']') {
                            chars.next();
                            hi = chars.next().ok_or(Error::InvalidQuery("Unclosed range"))?;
                            if hi < lo {
                                return Err(Error::InvalidQuery("Reversed character range"));
                            }
                        }
                        ranges.push((lo, hi));
                    }
                    Token::Class { negated, ranges }
                }
                c => Token::Char(c),
            });
        }
        Ok(Self(tokens))
    }

    // Only the most recent star needs a retry position. No recursive backtracking.
    pub fn matches(&self, text: &str) -> bool {
        self.matches_chars(text.chars())
    }

    pub fn matches_folded(&self, text: &str) -> bool {
        if text.is_ascii() {
            self.matches_chars(text.bytes().map(|b| b.to_ascii_lowercase() as char))
        } else {
            self.matches_chars(Folded {
                chars: text.chars(),
                pending: None,
            })
        }
    }

    // Hash only mandatory literal runs. Class ranges and wildcards do
    // not constrain any of the three characters in a trigram.
    pub fn signature(&self, map: Option<&[u8]>) -> u64 {
        let mut bits = 0;
        let mut grams = crate::text::Grams::default();
        for token in &self.0 {
            if let Token::Char(ch) = token {
                if let Some(b) = grams.push(*ch) {
                    bits |= crate::text::bit(map, b);
                }
            } else {
                grams.split();
            }
        }
        bits
    }

    fn matches_chars(&self, mut input: impl Iterator<Item = char> + Clone) -> bool {
        let mut retry = None;
        let mut i = 0;
        loop {
            let token = self.0.get(i);
            if matches!(token, Some(Token::Many)) {
                // A literal immediately after a star can be found with a
                // single forward scan. Retry at the next possible start.
                match self.0.get(i + 1) {
                    None => return true,
                    Some(Token::Char(ch)) => {
                        if !input.any(|c| c == *ch) {
                            return false;
                        }
                        retry = Some((i, input.clone()));
                        i += 2;
                    }
                    _ => {
                        let mut tail = input.clone();
                        if tail.next().is_none() {
                            return false;
                        }
                        retry = Some((i, tail));
                        i += 1;
                    }
                }
                continue;
            }
            let Some(c) = input.next() else {
                return token.is_none();
            };
            let yes = match token {
                Some(Token::Any) => true,
                Some(Token::Char(x)) => *x == c,
                Some(Token::Class { negated, ranges }) => {
                    ranges.iter().any(|&(a, b)| a <= c && c <= b) != *negated
                }
                None => false,
                Some(Token::Many) => unreachable!(),
            };
            if yes {
                i += 1;
            } else if let Some((resume, chars)) = retry.take() {
                i = resume;
                input = chars;
            } else {
                return false;
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn wildcard_retries_agree_with_a_reference_matcher() {
        fn reference(p: &[u8], s: &[u8]) -> bool {
            match p {
                [] => s.is_empty(),
                [b'*', rest @ ..] => reference(rest, s) || (!s.is_empty() && reference(p, &s[1..])),
                [c, rest @ ..] => {
                    !s.is_empty() && (*c == b'?' || *c == s[0]) && reference(rest, &s[1..])
                }
            }
        }
        let strings = |letters: &[u8], len: usize| {
            let mut v = vec![String::new()];
            for _ in 0..len {
                let existing = v.len();
                for i in 0..existing {
                    if v[i].len() == v[existing - 1].len() {
                        for &ch in letters {
                            v.push(format!("{}{}", v[i], ch as char));
                        }
                    }
                }
            }
            v
        };
        let inputs = strings(b"ab", 5);
        for pattern in strings(b"ab*?", 5) {
            let glob = Glob::compile(&pattern).unwrap();
            for s in &inputs {
                assert_eq!(
                    glob.matches(s),
                    reference(pattern.as_bytes(), s.as_bytes()),
                    "{pattern:?} {s:?}"
                );
            }
        }
    }
}
