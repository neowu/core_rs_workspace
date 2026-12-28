use std::io::Write as _;

use framework::exception::Exception;
use lz4_flex::frame::BlockSize;
use lz4_flex::frame::FrameEncoder;
use lz4_flex::frame::FrameInfo;

use super::InsertRow;
use crate::column::ColumnWriter;

const FLUSH_SIZE: usize = 64 * 1024;

// rows are compressed as they are written, so a batch is held only compressed
pub(crate) struct RowWriter {
    writer: ColumnWriter,
    bytes: usize,
    encoder: FrameEncoder<Vec<u8>>,
}

pub(crate) struct Rows {
    // size before compression
    pub(crate) bytes: usize,
    pub(crate) lz4: Vec<u8>,
}

impl RowWriter {
    pub(crate) fn new() -> RowWriter {
        // by default the first write decides it, a large first row makes every block 4MB
        let frame_info = FrameInfo::new().block_size(BlockSize::Max256KB);
        RowWriter {
            writer: ColumnWriter { buf: Vec::with_capacity(FLUSH_SIZE * 2) },
            bytes: 0,
            encoder: FrameEncoder::with_frame_info(frame_info, vec![]),
        }
    }

    pub(crate) fn write<T: InsertRow>(&mut self, row: &T) -> Result<(), Exception> {
        row.write_row(&mut self.writer)?;
        if self.writer.buf.len() >= FLUSH_SIZE {
            self.flush()?;
        }
        Ok(())
    }

    pub(crate) fn finish(mut self) -> Result<Rows, Exception> {
        self.flush()?;
        Ok(Rows { bytes: self.bytes, lz4: self.encoder.finish()? })
    }

    fn flush(&mut self) -> Result<(), Exception> {
        self.encoder.write_all(&self.writer.buf)?;
        self.bytes += self.writer.buf.len();
        self.writer.buf.clear();
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use std::io::Read as _;

    use framework::exception::Exception;
    use lz4_flex::frame::FrameDecoder;

    use super::BlockSize;
    use super::FLUSH_SIZE;
    use super::InsertRow;
    use super::RowWriter;
    use crate::column::ColumnWriter;
    use crate::column::WriteColumn as _;

    struct Entity<'a> {
        id: &'a str,
        ref_id: Option<&'a str>,
    }

    impl InsertRow for Entity<'_> {
        const TABLE: &'static str = "entity";
        const COLUMNS: &'static [&'static str] = &["id", "ref_id"];

        fn write_row(&self, writer: &mut ColumnWriter) -> Result<(), Exception> {
            self.id.write_column(writer)?;
            self.ref_id.write_column(writer)
        }
    }

    fn write(rows: &[Entity<'_>]) -> Vec<u8> {
        let mut writer = RowWriter::new();
        for row in rows {
            writer.write(row).unwrap();
        }
        let rows = writer.finish().unwrap();
        let mut data = vec![];
        FrameDecoder::new(rows.lz4.as_slice()).read_to_end(&mut data).unwrap();
        assert_eq!(rows.bytes, data.len());
        data
    }

    #[test]
    fn write_rows() {
        let data = write(&[Entity { id: "a", ref_id: None }, Entity { id: "", ref_id: Some("b") }]);
        assert_eq!(data, b"\x01a\x01\x00\x00\x01b");
    }

    #[test]
    fn write_more_than_buffer() {
        let id = "a".repeat(FLUSH_SIZE);
        let row = write(&[Entity { id: &id, ref_id: None }]);
        assert!(row.len() > FLUSH_SIZE);
        let rows = write(&[Entity { id: &id, ref_id: None }, Entity { id: &id, ref_id: None }]);
        assert_eq!(rows, row.repeat(2));
    }

    #[test]
    fn block_size_with_large_first_row() {
        let id = "a".repeat(512 * 1024);
        let mut writer = RowWriter::new();
        writer.write(&Entity { id: &id, ref_id: None }).unwrap();
        assert_eq!(writer.encoder.frame_info().block_size, BlockSize::Max256KB);

        let data = write(&[Entity { id: &id, ref_id: None }, Entity { id: "b", ref_id: None }]);
        assert!(data.ends_with(b"a\x01\x01b\x01"));
    }
}
