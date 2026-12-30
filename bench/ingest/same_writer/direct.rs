// #1250 fixture reader for the same import_rows code path. Linux x86_64 only.
use humemdb::{ColumnType, Error, Result, RowSource, Value};
use std::ffi::{CString, c_char, c_void};
use std::slice;

#[derive(Default)]
#[repr(C)]
struct Block {
    ids: *const i64,
    nums: *const i64,
    text: *const u8,
    ends: *const i32,
    floats: *const f32,
}

unsafe extern "C" {
    fn pq_start(file: *const c_char, width: i32) -> *mut c_void;
    fn pq_next(reader: *mut c_void, block: *mut Block) -> i32;
    fn pq_close(reader: *mut c_void);
}

pub struct Direct {
    reader: *mut c_void,
    block: Block,
    at: usize,
    len: usize,
    offset: usize,
    width: i32,
    columns: Vec<(String, ColumnType)>,
}

fn invalid() -> Error {
    Error::Data("invalid Parquet fixture".to_owned().into())
}

impl Direct {
    pub fn open(path: &str, width: i32) -> Result<Self> {
        let path = CString::new(path).map_err(|_| invalid())?;
        let kind = match width {
            0 => ColumnType::Integer,
            -1 => ColumnType::Text,
            8 | 768 => ColumnType::Vector,
            _ => return Err(invalid()),
        };
        // SAFETY: the decoder opens the file synchronously and never retains path.
        let reader = unsafe { pq_start(path.as_ptr(), width) };
        if reader.is_null() {
            return Err(invalid());
        }
        Ok(Self {
            reader,
            block: Block::default(),
            at: 0,
            len: 0,
            offset: 0,
            width,
            columns: vec![("id".into(), ColumnType::Integer), ("val".into(), kind)],
        })
    }
}

impl Drop for Direct {
    fn drop(&mut self) {
        // SAFETY: sole owner, released exactly once, no borrowed row escapes.
        unsafe { pq_close(self.reader) }
    }
}

impl RowSource for Direct {
    fn columns(&self) -> &[(String, ColumnType)] {
        &self.columns
    }

    fn next_row(&mut self) -> Result<Option<Vec<Value>>> {
        if self.at == self.len {
            // SAFETY: the C++ owner supplies pointers until next refill or drop.
            let n = unsafe { pq_next(self.reader, &mut self.block) };
            if n == 0 {
                return Ok(None);
            }
            if !(1..=2048).contains(&n) {
                return Err(invalid());
            }
            self.at = 0;
            self.offset = 0;
            self.len = n as usize;
        }
        let i = self.at;
        self.at += 1;
        // SAFETY: pq_next returns n initialized ids and n values for this width.
        // String offsets refer to one batch's packed bytes. The decoder enforces
        // width on every list, including page boundaries. Copy before refilling.
        unsafe {
            let id = *self.block.ids.add(i);
            let value = match self.width {
                0 => Value::Integer(*self.block.nums.add(i)),
                -1 => {
                    let end = *self.block.ends.add(i);
                    if end < 0 {
                        Value::Null
                    } else {
                        let end = end as usize;
                        let len = end.checked_sub(self.offset).ok_or_else(invalid)?;
                        let bytes = slice::from_raw_parts(self.block.text.add(self.offset), len);
                        self.offset = end;
                        Value::Text(
                            std::str::from_utf8(bytes)
                                .map_err(|_| invalid())?
                                .to_owned(),
                        )
                    }
                }
                width => {
                    let width = width as usize;
                    let data = self.block.floats.add(i * width);
                    if !slice::from_raw_parts(data, width)
                        .iter()
                        .all(|f| f.is_finite())
                    {
                        return Err(invalid());
                    }
                    Value::Blob(slice::from_raw_parts(data.cast::<u8>(), width * 4).to_vec())
                }
            };
            Ok(Some(vec![Value::Integer(id), value]))
        }
    }
}
