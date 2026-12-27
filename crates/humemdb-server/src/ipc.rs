//! Read one Arrow IPC stream from a complete, size-limited upload. Check each message before
//! the decoder allocates for it, and keep only one batch and the current dictionaries.

use std::fs::File;
use std::io::{Read, Seek};

use arrow_array::{RecordBatch, RecordBatchReader};
use arrow_buffer::Buffer;
use arrow_ipc::reader::StreamDecoder;
use arrow_ipc::{Message, MessageHeader, MetadataVersion};
use arrow_schema::{ArrowError, SchemaRef};

const MAX_METADATA: usize = 1 << 20;
const MAX_BODY: usize = 32 << 20;
const MAX_VALUES: usize = 8 << 20;

fn invalid(why: &str) -> ArrowError {
    ArrowError::IpcError(why.to_owned())
}

pub(crate) struct Ipc<'a, 'db> {
    tx: &'a humemdb::Transaction<'db>,
    file: File,
    remaining: u64,
    decoder: StreamDecoder,
}

impl<'a, 'db> Ipc<'a, 'db> {
    pub fn new(mut file: File, tx: &'a humemdb::Transaction<'db>) -> Result<Self, ArrowError> {
        file.rewind()?;
        let mut reader = Self {
            tx,
            remaining: file.metadata()?.len(),
            file,
            decoder: StreamDecoder::new(),
        };
        reader.message()?;
        if reader.decoder.schema().is_none() {
            return Err(invalid("the stream needs a schema"));
        }
        Ok(reader)
    }

    fn message(&mut self) -> Result<Option<RecordBatch>, ArrowError> {
        if self.remaining < 8 {
            return Err(invalid("the Arrow stream has no end marker"));
        }
        let mut header = [0; 8];
        self.file.read_exact(&mut header)?;
        self.remaining -= 8;
        let (marker, size) = header.split_at(4);
        if marker != [255; 4] {
            return Err(invalid("expected an Arrow IPC stream"));
        }
        let size = u32::from_le_bytes(size.try_into().unwrap()) as usize;
        if size == 0 {
            if self.remaining != 0 {
                return Err(invalid("data after the end of the Arrow stream"));
            }
            self.decoder.decode(&mut Buffer::from(header.to_vec()))?;
            self.decoder.finish()?;
            return Ok(None);
        }
        if size > MAX_METADATA || size as u64 > self.remaining {
            return Err(invalid("invalid Arrow metadata size"));
        }
        let mut bytes = header.to_vec();
        bytes.resize(8 + size, 0);
        self.file.read_exact(&mut bytes[8..])?;
        self.remaining -= size as u64;
        let options = flatbuffers::VerifierOptions {
            max_apparent_size: 4 * MAX_METADATA,
            max_tables: 32_768,
            ..Default::default()
        };
        let message = arrow_ipc::root_as_message_with_opts(&options, &bytes[8..])
            .map_err(|e| ArrowError::IpcError(e.to_string()))?;
        let body = usize::try_from(message.bodyLength())
            .map_err(|_| invalid("invalid Arrow body size"))?;
        if body > MAX_BODY || body as u64 > self.remaining {
            return Err(invalid("invalid Arrow body size"));
        }
        check(message, self.decoder.schema().is_none(), body)?;
        let start = bytes.len();
        bytes.resize(start + body, 0);
        self.file.read_exact(&mut bytes[start..])?;
        self.remaining -= body as u64;
        if self.remaining < 8 {
            return Err(invalid("the Arrow stream has no end marker"));
        }
        let mut bytes = Buffer::from(bytes);
        let batch = self.decoder.decode(&mut bytes)?;
        if !bytes.is_empty() {
            return Err(invalid("unread bytes in the Arrow message"));
        }
        Ok(batch)
    }
}

impl Iterator for Ipc<'_, '_> {
    type Item = Result<RecordBatch, ArrowError>;

    fn next(&mut self) -> Option<Self::Item> {
        loop {
            // A stream can have many empty batches or dictionaries between rows.
            if let Err(e) = self.tx.poll_progress() {
                return Some(Err(ArrowError::ExternalError(Box::new(e))));
            }
            match self.message() {
                Ok(Some(batch)) => return Some(Ok(batch)),
                Ok(None) if self.remaining == 0 => return None,
                Ok(None) => continue,
                Err(e) => return Some(Err(e)),
            }
        }
    }
}

impl RecordBatchReader for Ipc<'_, '_> {
    fn schema(&self) -> SchemaRef {
        self.decoder
            .schema()
            .expect("checked when opening the stream")
    }
}

fn check(message: Message<'_>, first: bool, body: usize) -> Result<(), ArrowError> {
    if message.version() != MetadataVersion::V5 {
        return Err(invalid("expected Arrow IPC metadata version 5"));
    }
    let batch = match message.header_type() {
        MessageHeader::Schema if first && body == 0 => {
            let schema = message
                .header_as_schema()
                .ok_or_else(|| invalid("missing Arrow schema"))?;
            if !schema.endianness().equals_to_target_endianness() {
                return Err(invalid("the Arrow stream has a different byte order"));
            }
            let fields = schema
                .fields()
                .ok_or_else(|| invalid("missing Arrow fields"))?;
            if fields.len() > 4096 {
                return Err(invalid("too many Arrow columns"));
            }
            for field in fields {
                if let Some(list) = field.type_as_fixed_size_list()
                    && !(0..=MAX_VALUES as i32).contains(&list.listSize())
                {
                    return Err(invalid("invalid Arrow fixed-size list width"));
                }
            }
            return Ok(());
        }
        MessageHeader::RecordBatch if !first => message.header_as_record_batch(),
        MessageHeader::DictionaryBatch if !first => {
            let dictionary = message
                .header_as_dictionary_batch()
                .ok_or_else(|| invalid("missing Arrow dictionary"))?;
            if dictionary.isDelta() {
                return Err(invalid("delta dictionaries are not supported"));
            }
            dictionary.data()
        }
        _ => return Err(invalid("unexpected Arrow message")),
    };
    let batch = batch.ok_or_else(|| invalid("missing Arrow batch"))?;
    if batch.compression().is_some() {
        return Err(invalid("send uncompressed Arrow batches"));
    }
    let nodes = batch
        .nodes()
        .ok_or_else(|| invalid("missing Arrow field lengths"))?;
    let mut values = MAX_VALUES;
    for node in nodes {
        let len =
            usize::try_from(node.length()).map_err(|_| invalid("invalid Arrow field length"))?;
        values = values
            .checked_sub(len)
            .ok_or_else(|| invalid("too many values in an Arrow batch"))?;
        if !(0..=node.length()).contains(&node.null_count()) {
            return Err(invalid("invalid Arrow null count"));
        }
    }
    if !(0..=MAX_VALUES as i64).contains(&batch.length()) {
        return Err(invalid("invalid Arrow batch length"));
    }
    // A buffer must belong to this body and have its own range. Otherwise alignment copies
    // of the same bytes could multiply the size of the upload.
    let mut end = 0;
    for buffer in batch
        .buffers()
        .ok_or_else(|| invalid("missing Arrow buffers"))?
    {
        let start = buffer.offset();
        let len = buffer.length();
        if start < end || len < 0 || len > body as i64 - start {
            return Err(invalid("invalid Arrow buffer range"));
        }
        end = start + len;
    }
    Ok(())
}
