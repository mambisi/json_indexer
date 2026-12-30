//! Scalar tags and checked little-endian lengths in snapshot directories.
use crate::Error;
use crate::{Cell, Error::InvalidSnapshot, Result, Span};
pub(super) fn write_size(out: &mut Vec<u8>, n: usize) -> Result<()> {
    out.extend_from_slice(&u32::try_from(n).map_err(|_| Error::TooLarge)?.to_le_bytes());
    Ok(())
}
pub(super) fn write_text(out: &mut Vec<u8>, s: &str) -> Result<()> {
    write_size(out, s.len())?;
    out.extend_from_slice(s.as_bytes());
    Ok(())
}

fn small(span: Span) -> bool {
    span.start <= u16::MAX as u32 && span.len <= u16::MAX as u32
}

pub(super) fn cell_size(c: &Cell) -> u64 {
    match c {
        Cell::Missing | Cell::Null | Cell::Bool(_) => 1,
        Cell::Array(_) | Cell::Object(_) => 9,
        Cell::Int(n) if i32::try_from(*n).is_ok() => 5,
        Cell::Text(span, _) if small(*span) => 5,
        Cell::Pending(_) => unreachable!("staged cell"),
        Cell::Decoded(s) => 5 + s.len() as u64,
        Cell::Int(_) | Cell::UInt(_) | Cell::Float(_) | Cell::Text(..) => 9,
    }
}
pub(super) fn write_cell(out: &mut Vec<u8>, cell: &Cell) -> Result<()> {
    match cell {
        Cell::Missing => out.push(0),
        Cell::Object(span) | Cell::Array(span) => {
            out.push(if matches!(cell, Cell::Object(_)) {
                11
            } else {
                12
            });
            out.extend_from_slice(&span.start.to_le_bytes());
            out.extend_from_slice(&span.len.to_le_bytes());
        }
        Cell::Pending(_) => unreachable!("staged cell"),
        Cell::Null => out.push(1),
        Cell::Bool(v) => out.push(2 + u8::from(*v)),
        Cell::Int(n) if i32::try_from(*n).is_ok() => {
            out.push(13);
            out.extend_from_slice(&(*n as i32).to_le_bytes());
        }
        Cell::Text(span, _) if small(*span) => {
            out.push(14);
            out.extend_from_slice(&(span.start as u16).to_le_bytes());
            out.extend_from_slice(&(span.len as u16).to_le_bytes());
        }
        Cell::Int(n) => {
            out.push(4);
            out.extend_from_slice(&n.to_le_bytes());
        }
        Cell::UInt(n) => {
            out.push(5);
            out.extend_from_slice(&n.to_le_bytes());
        }
        Cell::Float(n) => {
            out.push(6);
            out.extend_from_slice(&n.to_le_bytes());
        }
        Cell::Text(span, _) => {
            out.push(7);
            out.extend_from_slice(&span.start.to_le_bytes());
            out.extend_from_slice(&span.len.to_le_bytes());
        }
        Cell::Decoded(s) => {
            out.push(8);
            write_text(out, s)?;
        }
    }

    Ok(())
}

pub(super) struct Reader<'a>(pub(super) &'a [u8]);

impl<'a> Reader<'a> {
    pub(super) fn take(&mut self, n: usize) -> Result<&'a [u8]> {
        let (part, rest) = self.0.split_at_checked(n).ok_or(InvalidSnapshot)?;
        self.0 = rest;
        Ok(part)
    }
    pub(super) fn word(&mut self) -> Result<u32> {
        Ok(u32::from_le_bytes(self.take(4)?.try_into().unwrap()))
    }
    pub(super) fn wide(&mut self) -> Result<u64> {
        Ok(u64::from_le_bytes(self.take(8)?.try_into().unwrap()))
    }
    pub(super) fn text(&mut self) -> Result<&'a str> {
        let n = self.word()? as usize;
        std::str::from_utf8(self.take(n)?).map_err(|_| InvalidSnapshot)
    }
    fn span(&mut self) -> Result<Span> {
        Ok(Span {
            start: self.word()?,
            len: self.word()?,
        })
    }
    pub(super) fn cell(&mut self) -> Result<Cell> {
        match self.take(1)?[0] {
            0 => Ok(Cell::Missing),
            9 => Ok(Cell::Object(Span::new(0, 0))),
            11 => Ok(Cell::Object(self.span()?)),
            12 => Ok(Cell::Array(self.span()?)),
            10 => {
                let n = self.word()? as usize;
                if n > self.0.len() {
                    return Err(InvalidSnapshot);
                }

                for _ in 0..n {
                    let tag = self.take(1)?[0];
                    self.scalar(tag)?;
                }
                Ok(Cell::Array(Span::new(0, 0)))
            }
            tag => self.scalar(tag),
        }
    }
    fn scalar(&mut self, tag: u8) -> Result<Cell> {
        Ok(match tag {
            1 => Cell::Null,
            2 => Cell::Bool(false),
            3 => Cell::Bool(true),
            4 => Cell::Int(self.wide()? as i64),
            5 => Cell::UInt(self.wide()?),
            6 => {
                let x = f64::from_bits(self.wide()?);
                if !x.is_finite() {
                    return Err(InvalidSnapshot);
                }
                Cell::Float(x)
            }
            7 => Cell::Text(self.span()?, 0),
            8 => Cell::Decoded(Box::new(self.text()?.to_owned())),
            13 => Cell::Int(self.word()? as i32 as i64),
            14 => {
                let packed = self.word()?;
                Cell::Text(
                    Span {
                        start: packed & 0xffff,
                        len: packed >> 16,
                    },
                    0,
                )
            }
            _ => return Err(InvalidSnapshot),
        })
    }
}
