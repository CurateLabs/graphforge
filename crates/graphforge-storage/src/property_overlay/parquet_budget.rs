//! Parquet budget for authenticated property overlays.

use super::{
    Arc, AtomicU64, BTreeSet, BufReader, Bytes, ChunkReader, File, GfError, Length,
    OpenPropertyFragment, Ordering, PROPERTY_GENERATION_KEY, PROPERTY_KIND_KEY,
    PROPERTY_ORDINAL_KEY, PROPERTY_OVERLAY_FORMAT, PROPERTY_OVERLAY_FORMAT_KEY, PROPERTY_ROUTE_KEY,
    PROPERTY_TOMBSTONE_FIELD, ParquetRecordBatchReaderBuilder, PropertyFile, PropertyFragmentId,
    PropertyFragmentLayout, PropertyOverlayLimits, PropertyOverlayMetrics, PropertyRead,
    PropertyRouteKind, Read, RecordBatch, corrupt, io_error, parquet_error,
};

use crate::parquet_encoding_profile::page_encodings_are_funded;
use crate::parquet_page_header::{PageEncoding, PageHeader, PageType};

#[derive(Debug, Default)]
struct ReadCounterState {
    bytes: AtomicU64,
    blocks: AtomicU64,
    range_seeks: AtomicU64,
}

/// Exact returned-work APIs explicitly collect; ordinary query readers retain
/// an allocation-free disabled handle. Decoder/resource admission is separate.
#[derive(Clone, Debug)]
pub(super) struct ReadCounts {
    state: Option<Arc<ReadCounterState>>,
}
impl Default for ReadCounts {
    fn default() -> Self {
        Self::new(true)
    }
}
impl ReadCounts {
    pub(super) fn new(collect: bool) -> Self {
        Self {
            state: collect.then(|| {
                #[cfg(any(test, feature = "test-support"))]
                crate::lifecycle_io::observe_work(0);
                Arc::new(ReadCounterState::default())
            }),
        }
    }
    fn record(&self, bytes: u64) {
        if let Some(state) = &self.state {
            #[cfg(any(test, feature = "test-support"))]
            crate::lifecycle_io::observe_work(1);
            state.bytes.fetch_add(bytes, Ordering::Relaxed);
            state.blocks.fetch_add(1, Ordering::Relaxed);
            crate::lifecycle_io::record_read(crate::StorageIoPhase::ReadPathScan, bytes, 1);
        }
    }
    pub(super) fn record_physical(&self, bytes: u64, calls: u64) {
        if let Some(state) = &self.state {
            state.bytes.fetch_add(bytes, Ordering::Relaxed);
            state.blocks.fetch_add(calls, Ordering::Relaxed);
            crate::lifecycle_io::record_read(crate::StorageIoPhase::ReadPathScan, bytes, calls);
        }
    }
    fn seek(&self) {
        if let Some(state) = &self.state {
            #[cfg(any(test, feature = "test-support"))]
            crate::lifecycle_io::observe_work(1);
            state.range_seeks.fetch_add(1, Ordering::Relaxed);
        }
    }
    /// Private placeholders are used only inside an unobserved data-only path.
    /// Such work is never exported as a measured zero by query execution.
    pub(super) fn values(&self) -> (u64, u64, u64) {
        self.state.as_ref().map_or((0, 0, 0), |state| {
            (
                state.bytes.load(Ordering::Relaxed),
                state.blocks.load(Ordering::Relaxed),
                state.range_seeks.load(Ordering::Relaxed),
            )
        })
    }
}

#[derive(Debug, Clone)]
pub(super) struct CountingChunkReader {
    pub(super) file: Arc<PropertyFile>,
    pub(super) length: u64,
    pub(super) counts: ReadCounts,
}

pub(super) struct CountingRead<R> {
    inner: R,
    counts: ReadCounts,
    physical: bool,
}

struct HeaderRead<'a> {
    file: &'a dyn PropertyRead,
    position: u64,
    remaining: usize,
    counts: ReadCounts,
}

impl Read for HeaderRead<'_> {
    fn read(&mut self, buffer: &mut [u8]) -> std::io::Result<usize> {
        let limit = buffer.len().min(self.remaining);
        if limit == 0 {
            return Ok(0);
        }
        let read = self.file.read_at(&mut buffer[..limit], self.position)?;
        self.position = self
            .position
            .saturating_add(u64::try_from(read).unwrap_or(u64::MAX));
        self.remaining -= read;
        if read != 0 {
            let read = u64::try_from(read).unwrap_or(u64::MAX);
            if self.file.physical() {
                self.counts.record(read);
            }
        }
        Ok(read)
    }
}

pub(super) struct PositionedRead {
    file: Arc<PropertyFile>,
    position: u64,
}

impl Read for PositionedRead {
    fn read(&mut self, buffer: &mut [u8]) -> std::io::Result<usize> {
        let read = self.file.read_at(buffer, self.position)?;
        self.position = self
            .position
            .checked_add(u64::try_from(read).unwrap_or(u64::MAX))
            .ok_or_else(|| std::io::Error::other("retained read offset overflow"))?;
        Ok(read)
    }
}

#[cfg(unix)]
pub(super) fn retained_read_at(
    file: &File,
    buffer: &mut [u8],
    offset: u64,
) -> std::io::Result<usize> {
    std::os::unix::fs::FileExt::read_at(file, buffer, offset)
}

#[cfg(windows)]
pub(super) fn retained_read_at(
    file: &File,
    buffer: &mut [u8],
    offset: u64,
) -> std::io::Result<usize> {
    std::os::windows::fs::FileExt::seek_read(file, buffer, offset)
}

impl<R: std::io::Read> std::io::Read for CountingRead<R> {
    fn read(&mut self, buffer: &mut [u8]) -> std::io::Result<usize> {
        const BLOCK_BYTES: usize = 64 * 1024;
        let limit = buffer.len().min(BLOCK_BYTES);
        let read = self.inner.read(&mut buffer[..limit])?;
        if read != 0 && self.physical {
            self.counts.record(u64::try_from(read).unwrap_or(u64::MAX));
        }
        Ok(read)
    }
}

impl Length for CountingChunkReader {
    fn len(&self) -> u64 {
        self.length
    }
}

impl ChunkReader for CountingChunkReader {
    type T = CountingRead<BufReader<PositionedRead>>;

    fn get_read(&self, start: u64) -> parquet::errors::Result<Self::T> {
        self.counts.seek();
        Ok(CountingRead {
            inner: BufReader::new(PositionedRead {
                file: Arc::clone(&self.file),
                position: start,
            }),
            counts: self.counts.clone(),
            physical: self.file.physical(),
        })
    }

    fn get_bytes(&self, start: u64, length: usize) -> parquet::errors::Result<Bytes> {
        if let PropertyFile::Memory(bytes) = self.file.as_ref() {
            // The authenticated bytes are already resident: share them rather
            // than copy, and count the same 64 KiB reads a copy would make.
            let range = usize::try_from(start)
                .ok()
                .and_then(|start| Some(start..start.checked_add(length)?))
                .filter(|range| range.end <= bytes.len())
                .ok_or_else(|| {
                    parquet::errors::ParquetError::EOF("property range exceeds the object".into())
                })?;
            self.counts.seek();
            let mut remaining = length;
            while remaining > 0 {
                let block = remaining.min(64 * 1024);
                self.counts.record(block as u64);
                remaining -= block;
            }
            return Ok(bytes.slice(range));
        }
        let mut reader = self.get_read(start)?;
        let mut buffer = vec![0; length];
        std::io::Read::read_exact(&mut reader, &mut buffer)?;
        Ok(Bytes::from(buffer))
    }
}

#[derive(Clone, Copy)]
pub(super) struct TargetReadAdmission {
    pub(super) limits: PropertyOverlayLimits,
    pub(super) page_reservation_bytes: u64,
    pub(super) replay: bool,
}

impl TargetReadAdmission {
    pub(super) fn error(self, message: &str) -> GfError {
        if self.replay {
            replay_decoder_limit(message)
        } else {
            corrupt(message)
        }
    }

    pub(super) fn check(self, arrow_bytes: u64, retained_bytes: u64) -> Result<u64, GfError> {
        // Existing non-replay targeted callers retain their original budget.
        let retained_bytes = if self.replay { retained_bytes } else { 0 };
        let bytes = self
            .page_reservation_bytes
            .checked_add(arrow_bytes)
            .and_then(|bytes| bytes.checked_add(retained_bytes))
            .ok_or_else(|| self.error("targeted property decode memory overflow"))?;
        if bytes > self.limits.max_buffered_bytes {
            return Err(self.error("targeted property decode exceeds live-byte budget"));
        }
        Ok(bytes)
    }
}

pub(super) fn charge_target_batch(
    metrics: Option<&mut PropertyOverlayMetrics>,
    batch: &RecordBatch,
    admission: TargetReadAdmission,
    retained_bytes: u64,
) -> Result<(), GfError> {
    let arrow_bytes = u64::try_from(batch.get_array_memory_size()).unwrap_or(u64::MAX);
    let decoded_reservation = admission
        .limits
        .max_row_bytes
        .saturating_mul(u64::try_from(batch.num_rows()).unwrap_or(u64::MAX));
    let bytes = admission.check(
        arrow_bytes.saturating_add(decoded_reservation),
        retained_bytes,
    )?;
    if let Some(metrics) = metrics {
        metrics.emitted_batches = metrics.emitted_batches.saturating_add(1);
        metrics.decoder_peak_rows = metrics.decoder_peak_rows.max(batch.num_rows() as u64);
        metrics.decoder_peak_bytes = metrics.decoder_peak_bytes.max(arrow_bytes);
        metrics.peak_buffered_bytes = metrics.peak_buffered_bytes.max(bytes);
    }
    Ok(())
}

pub(super) fn admit_target_footer(
    file: &dyn PropertyRead,
    length: u64,
    budget: usize,
) -> Result<(), GfError> {
    if length < 8 {
        return Err(corrupt("property Parquet footer is truncated"));
    }
    let mut footer = [0_u8; 8];
    if file.read_at(&mut footer, length - 8).map_err(io_error)? != footer.len()
        || &footer[4..] != b"PAR1"
    {
        return Err(corrupt("property Parquet footer is invalid"));
    }
    let encoded =
        u32::from_le_bytes(footer[..4].try_into().expect("four-byte footer length")) as usize;
    if encoded > 16 * 1024 * 1024 || encoded.saturating_mul(4).saturating_add(64 * 1024) > budget {
        return Err(replay_decoder_limit(
            "property Parquet footer exceeds replay budget",
        ));
    }
    Ok(())
}

/// The counted chunk reader over one opened, authenticated fragment.
pub(super) fn counting_chunk_reader(
    opened: &OpenPropertyFragment,
    counts: ReadCounts,
) -> CountingChunkReader {
    CountingChunkReader {
        file: Arc::clone(&opened.file),
        length: opened.logical_length,
        counts,
    }
}

pub(super) fn open_counted_retained_property_builder(
    opened: &OpenPropertyFragment,
    counts: ReadCounts,
) -> Result<ParquetRecordBatchReaderBuilder<CountingChunkReader>, GfError> {
    ParquetRecordBatchReaderBuilder::try_new(counting_chunk_reader(opened, counts))
        .map_err(parquet_error)
}

pub(super) fn validate_fragment_schema(
    schema: &arrow::datatypes::Schema,
    id: PropertyFragmentId,
    layout: PropertyFragmentLayout,
    kind: PropertyRouteKind,
    route: &str,
) -> Result<(), GfError> {
    let uuid = schema
        .field_with_name(kind.uuid_field())
        .map_err(|_| corrupt("property fragment lacks its UUID field"))?;
    if uuid.is_nullable() || uuid.data_type() != &arrow::datatypes::DataType::FixedSizeBinary(16) {
        return Err(corrupt(
            "property UUID field is nullable or not fixed binary(16)",
        ));
    }
    if schema.fields().first().map(|field| field.name().as_str()) != Some(kind.uuid_field()) {
        return Err(corrupt("property UUID field is not canonical first field"));
    }
    if layout == PropertyFragmentLayout::LegacyFlat {
        return Ok(());
    }
    let expected = [
        (
            PROPERTY_OVERLAY_FORMAT_KEY,
            PROPERTY_OVERLAY_FORMAT.to_owned(),
        ),
        (PROPERTY_ROUTE_KEY, route.to_owned()),
        (PROPERTY_KIND_KEY, kind.metadata_value().to_owned()),
        (PROPERTY_GENERATION_KEY, id.generation.to_string()),
        (PROPERTY_ORDINAL_KEY, id.ordinal.to_string()),
    ];
    for (key, value) in expected {
        if schema.metadata().get(key) != Some(&value) {
            return Err(corrupt(
                "property fragment metadata conflicts with its identity",
            ));
        }
    }
    let tombstone = schema
        .field_with_name(PROPERTY_TOMBSTONE_FIELD)
        .map_err(|_| corrupt("property snapshot fragment lacks tombstone field"))?;
    if tombstone.is_nullable() || tombstone.data_type() != &arrow::datatypes::DataType::Boolean {
        return Err(corrupt(
            "property tombstone field is nullable or not boolean",
        ));
    }
    if schema.fields().get(1).map(|field| field.name().as_str()) != Some(PROPERTY_TOMBSTONE_FIELD) {
        return Err(corrupt("property tombstone is not canonical second field"));
    }
    Ok(())
}

#[allow(
    clippy::too_many_lines,
    reason = "raw page parsing and aggregate pre-decode admission form one proof"
)]
pub(super) fn validate_parquet_resource_admission(
    metadata: &parquet::file::metadata::ParquetMetaData,
    limits: PropertyOverlayLimits,
    file: &dyn PropertyRead,
    counts: &ReadCounts,
    projected_columns: Option<&BTreeSet<usize>>,
) -> Result<u64, GfError> {
    Ok(parquet_resource_admission(
        metadata,
        limits,
        file,
        counts,
        projected_columns,
        admitted_batch_rows(limits),
        false,
        corrupt,
        None,
    )?
    .decoded)
}

pub(super) struct ParquetDecoderMemory {
    pub(super) decoded: u64,
    pub(super) with_codec: u64,
    /// Decoder state remaining after a flat Arrow batch without row selection drops.
    pub(super) retained: u64,
    /// Compressed page Bytes alias a separately admitted complete Memory source.
    pub(super) memory_with_codec: u64,
    pub(super) memory_retained: u64,
}

pub(super) fn replay_decoder_limit(message: &str) -> GfError {
    GfError::Project {
        code: graphforge_core::ProjectErrorCode::ResourceLimit,
        message: message.into(),
    }
}

/// An actual page uses an encoding whose decoder allocation no budget funds.
/// This is a profile limit, not corruption, on every admission path.
pub(super) fn unfunded_encoding() -> GfError {
    replay_decoder_limit("parquet page encoding is outside the funded decoder profile")
}

/// Reserve authenticated page, codec and batch exposure before replay decoding.
/// Reuses the same bounded raw-page parser as property admission.
pub(crate) fn replay_parquet_reader_reservation(
    metadata: &parquet::file::metadata::ParquetMetaData,
    file: &File,
    max_memory_bytes: usize,
    batch_rows: usize,
) -> Result<usize, GfError> {
    let limits = PropertyOverlayLimits {
        max_buffered_bytes: max_memory_bytes as u64,
        ..PropertyOverlayLimits::default()
    };
    let scratch = replay_scratch(limits.max_buffered_bytes);
    let admission = parquet_resource_admission(
        metadata,
        limits,
        file,
        &ReadCounts::new(false),
        None,
        batch_rows,
        true,
        replay_decoder_limit,
        Some(&scratch),
    )?;
    let bytes = usize::try_from(admission.with_codec)
        .map_err(|_| replay_decoder_limit("replay decoder reservation overflows"))?;
    if bytes > max_memory_bytes {
        return Err(replay_decoder_limit(
            "replay decoder pages and codecs exceed memory budget",
        ));
    }
    Ok(bytes)
}

#[allow(
    clippy::too_many_arguments,
    clippy::too_many_lines,
    reason = "one authenticated page scan computes legacy and replay resource envelopes"
)]
pub(super) fn parquet_resource_admission(
    metadata: &parquet::file::metadata::ParquetMetaData,
    limits: PropertyOverlayLimits,
    file: &dyn PropertyRead,
    counts: &ReadCounts,
    projected_columns: Option<&BTreeSet<usize>>,
    batch_rows: usize,
    include_codec: bool,
    limit_error: fn(&str) -> GfError,
    scratch: ScratchAdmission<'_>,
) -> Result<ParquetDecoderMemory, GfError> {
    const MAX_PAGE_HEADER_BYTES: usize = 64 * 1024;
    let max_page_bytes = limits.max_buffered_bytes / 4;
    if max_page_bytes == 0 {
        return Err(limit_error("property page byte budget is too small"));
    }
    let mut largest_group_exposure = 0_u64;
    let mut column_memory = if include_codec {
        vec![0_u64; metadata.file_metadata().schema_descr().num_columns()]
    } else {
        Vec::new()
    };
    let mut memory_column_memory = vec![0_u64; column_memory.len()];
    let mut retained_column_memory = vec![0_u64; column_memory.len()];
    let mut memory_retained_column_memory = vec![0_u64; column_memory.len()];
    let mut group_values = Vec::with_capacity(if include_codec {
        metadata.num_row_groups()
    } else {
        0
    });
    let mut retained_group_values = Vec::with_capacity(group_values.capacity());
    let mut retain_complete = false;
    for group in metadata.row_groups() {
        let mut group_value_bytes = 0_u64;
        let mut retained_value_bytes = 0_u64;
        let mut group_exposure = 0_u64;
        for (column_index, column) in group.columns().iter().enumerate() {
            let selected = projected_columns.is_none_or(|columns| columns.contains(&column_index));
            let mut plain_byte_pages = true;
            let mut dictionary_exposure = 0_u64;
            // The longest value any dictionary page of this chunk holds.
            let mut dictionary_value = 0_u64;
            let mut data_exposure = 0_u64;
            let mut compressed_dictionary = 0_u64;
            let mut compressed_data = 0_u64;
            let uncompressed = u64::try_from(column.uncompressed_size())
                .map_err(|_| corrupt("property column chunk has negative uncompressed size"))?;
            let compressed = u64::try_from(column.compressed_size())
                .map_err(|_| corrupt("property column chunk has negative compressed size"))?;
            let data_offset = u64::try_from(column.data_page_offset())
                .map_err(|_| corrupt("property column chunk has negative data-page offset"))?;
            let start = column
                .dictionary_page_offset()
                .map(|offset| {
                    u64::try_from(offset)
                        .map_err(|_| corrupt("property dictionary page has negative offset"))
                })
                .transpose()?
                .map_or(data_offset, |offset| offset.min(data_offset));
            let end = start
                .checked_add(compressed)
                .ok_or_else(|| corrupt("property column chunk range overflows"))?;
            if end > file.length().map_err(io_error)? {
                return Err(corrupt("property column chunk escapes authenticated file"));
            }
            let mut position = start;
            let mut uncompressed_pages = 0_u64;
            while position < end {
                let mut transport = HeaderRead {
                    file,
                    position,
                    remaining: MAX_PAGE_HEADER_BYTES,
                    counts: counts.clone(),
                };
                let (header, header_bytes) = PageHeader::read(&mut transport)
                    .map_err(|_| corrupt("property page header is malformed or oversized"))?;
                let compressed_page = u64::try_from(header.compressed_page_size)
                    .map_err(|_| corrupt("property page has negative compressed size"))?;
                let uncompressed_page = u64::try_from(header.uncompressed_page_size)
                    .map_err(|_| corrupt("property page has negative uncompressed size"))?;
                if selected && uncompressed_page > max_page_bytes {
                    return Err(limit_error(
                        "property page exceeds pre-decode byte admission",
                    ));
                }
                if header_bytes == 0 || compressed_page > compressed {
                    return Err(corrupt("property page exceeds pre-decode byte admission"));
                }
                if selected {
                    let no_decompression = column.compression()
                        == parquet::basic::Compression::UNCOMPRESSED
                        || (header.type_ == PageType::DATA_PAGE_V2
                            && header
                                .data_page_v2
                                .is_some_and(|page| page.is_compressed == Some(false)));
                    // Parquet returns the body directly on these paths and
                    // does not compare its length with uncompressed_page_size.
                    if no_decompression && compressed_page != uncompressed_page {
                        return Err(corrupt(
                            "uncompressed property page body and header sizes disagree",
                        ));
                    }
                    uncompressed_pages = uncompressed_pages
                        .checked_add(header_bytes)
                        .and_then(|bytes| bytes.checked_add(uncompressed_page))
                        .ok_or_else(|| corrupt("property uncompressed page sizes overflow"))?;
                    if uncompressed_pages > uncompressed {
                        return Err(corrupt(
                            "property page bytes exceed column uncompressed size",
                        ));
                    }
                    if !page_encodings_are_funded(&header, column.column_descr().physical_type()) {
                        return Err(unfunded_encoding());
                    }
                    if header.type_ == PageType::DICTIONARY_PAGE {
                        if column.column_descr().physical_type() == parquet::basic::Type::BYTE_ARRAY
                        {
                            let dictionary = header.dictionary_page.ok_or_else(|| {
                                corrupt("property dictionary page lacks its header")
                            })?;
                            let values = u64::try_from(dictionary.num_values).map_err(|_| {
                                corrupt("property dictionary page has negative value count")
                            })?;
                            // The byte-array decoder reserves its offset Vec
                            // from this count before reading any value lengths.
                            // Every PLAIN dictionary entry needs a four-byte
                            // length even when the stored string is empty.
                            let lengths = values.checked_mul(4).ok_or_else(|| {
                                corrupt("property dictionary value count overflows")
                            })?;
                            if lengths > uncompressed_page {
                                return Err(corrupt(
                                    "property dictionary value count exceeds its page bytes",
                                ));
                            }
                            if include_codec {
                                let body = position.checked_add(header_bytes).ok_or_else(|| {
                                    corrupt("property dictionary page offset overflows")
                                })?;
                                let longest = longest_dictionary_value(
                                    file,
                                    counts,
                                    &DictionaryPage {
                                        body,
                                        compressed: compressed_page,
                                        uncompressed: uncompressed_page,
                                        values,
                                        compression: column.compression(),
                                    },
                                    scratch,
                                )?;
                                dictionary_value = dictionary_value.max(longest);
                            }
                        }
                        dictionary_exposure = dictionary_exposure.max(uncompressed_page);
                        compressed_dictionary = compressed_dictionary.max(compressed_page);
                    } else {
                        data_exposure = data_exposure.max(uncompressed_page);
                        compressed_data = compressed_data.max(compressed_page);
                        let encoding = match header.type_ {
                            PageType::DATA_PAGE => header.data_page.map(|page| page.encoding),
                            PageType::DATA_PAGE_V2 => header.data_page_v2.map(|page| page.encoding),
                            _ => None,
                        };
                        plain_byte_pages &= matches!(
                            encoding,
                            Some(
                                PageEncoding::PLAIN
                                    | PageEncoding::RLE_DICTIONARY
                                    | PageEncoding::PLAIN_DICTIONARY
                            )
                        );
                    }
                }
                position = position
                    .checked_add(header_bytes)
                    .and_then(|offset| offset.checked_add(compressed_page))
                    .ok_or_else(|| corrupt("property page range overflows"))?;
                if position > end {
                    return Err(corrupt("property page escapes its column chunk"));
                }
            }
            if position != end {
                return Err(corrupt(
                    "property page sequence does not cover its column chunk",
                ));
            }
            if selected {
                if include_codec {
                    let native = match column.compression() {
                        parquet::basic::Compression::UNCOMPRESSED => 0,
                        parquet::basic::Compression::ZSTD(_) => {
                            crate::permanent_parquet::ZSTD_DECODER_WORKSPACE as u64
                        }
                        // Ordinary property callers use only decoded. Replay admission
                        // refuses a codec without a justified native-memory bound.
                        _ => u64::MAX,
                    };
                    // A returned Arrow batch may span multiple pages. Fixed-width
                    // leaves have a value-count bound; variable and repeated leaves
                    // conservatively reserve the entire contributing row group.
                    let descriptor = column.column_descr();
                    retain_complete |= descriptor.max_rep_level() > 0 || !plain_byte_pages;
                    let values = u64::try_from(column.num_values())
                        .map_err(|_| corrupt("negative Parquet value count"))?;
                    let values = if descriptor.max_rep_level() == 0 {
                        values.min(batch_rows as u64)
                    } else {
                        values
                    };
                    let width = match descriptor.physical_type() {
                        parquet::basic::Type::BOOLEAN => Some(1_u64),
                        parquet::basic::Type::INT32 | parquet::basic::Type::FLOAT => Some(4),
                        parquet::basic::Type::INT64 | parquet::basic::Type::DOUBLE => Some(8),
                        parquet::basic::Type::INT96 => Some(12),
                        parquet::basic::Type::FIXED_LEN_BYTE_ARRAY => Some(
                            u64::try_from(descriptor.type_length())
                                .map_err(|_| corrupt("negative fixed binary width"))?,
                        ),
                        parquet::basic::Type::BYTE_ARRAY => None,
                    };
                    // A dictionary-encoded byte value copies one dictionary
                    // entry into the returned array, so each value costs at
                    // most the longest entry the chunk's dictionary holds.
                    let payload = width.map_or_else(
                        || uncompressed.saturating_add(dictionary_value.saturating_mul(values)),
                        |width| values.saturating_mul(width),
                    );
                    // ArrayReader retains definition/repetition vectors after
                    // consume_batch. Only qualified byte payloads transfer to
                    // the returned Arrow array; DELTA and unknown decoders keep
                    // their complete previous envelope while idle.
                    let bookkeeping = values.saturating_mul(16).saturating_mul(
                        1 + u64::try_from(descriptor.max_def_level())
                            .map_err(|_| corrupt("negative definition level"))?
                            + u64::try_from(descriptor.max_rep_level())
                                .map_err(|_| corrupt("negative repetition level"))?,
                    );
                    let decoded = payload.saturating_add(bookkeeping);
                    group_value_bytes = group_value_bytes.saturating_add(decoded);
                    retained_value_bytes = retained_value_bytes.saturating_add(
                        if width.is_none() && plain_byte_pages {
                            bookkeeping
                        } else {
                            decoded
                        },
                    );
                    let memory = data_exposure
                        .saturating_mul(2)
                        .saturating_add(dictionary_exposure.saturating_mul(2))
                        .saturating_add(compressed_data)
                        .saturating_add(compressed_dictionary)
                        .saturating_add(native)
                        .saturating_add(8 * 1024);
                    let column_max = column_memory.get_mut(column_index).ok_or_else(|| {
                        corrupt("Parquet row-group column count disagrees with schema")
                    })?;
                    *column_max = (*column_max).max(memory);
                    // CountingChunkReader returns Bytes::slice for a Memory
                    // source. Its complete encoded allocation has its own
                    // source guard; page bodies borrow that same allocation.
                    // Keep a separate joint maximum: subtracting independently
                    // maximized compressed sizes could understate another group.
                    let memory = data_exposure
                        .saturating_mul(2)
                        .saturating_add(dictionary_exposure.saturating_mul(2))
                        .saturating_add(native)
                        .saturating_add(8 * 1024);
                    let column_max =
                        memory_column_memory.get_mut(column_index).ok_or_else(|| {
                            corrupt("Parquet row-group column count disagrees with schema")
                        })?;
                    *column_max = (*column_max).max(memory);
                    // Parquet 60's flat ByteArrayColumnValueDecoder replaces
                    // its single PLAIN/dictionary decoder on set_data. Level
                    // decoders borrow slices of that same current page. The
                    // old/new page and ZSTD's temporary output overlap during
                    // a read, but only one data page survives consume_batch.
                    // Other decoders can cache old encodings or repeated state.
                    let retained_data =
                        if width.is_none() && descriptor.max_rep_level() == 0 && plain_byte_pages {
                            data_exposure
                        } else {
                            data_exposure.saturating_mul(2)
                        };
                    let retained = retained_data
                        .saturating_add(dictionary_exposure.saturating_mul(2))
                        .saturating_add(native)
                        .saturating_add(8 * 1024);
                    let column_max = memory_retained_column_memory
                        .get_mut(column_index)
                        .ok_or_else(|| {
                            corrupt("Parquet row-group column count disagrees with schema")
                        })?;
                    *column_max = (*column_max).max(retained);
                    // Compute each row group's joint idle envelope before
                    // maximizing: independent maxima cannot be subtracted.
                    let retained = retained
                        .saturating_add(compressed_data)
                        .saturating_add(compressed_dictionary);
                    let column_max =
                        retained_column_memory
                            .get_mut(column_index)
                            .ok_or_else(|| {
                                corrupt("Parquet row-group column count disagrees with schema")
                            })?;
                    *column_max = (*column_max).max(retained);
                }
                group_exposure = group_exposure
                    .checked_add(data_exposure)
                    .and_then(|bytes| {
                        dictionary_exposure
                            .checked_mul(u64::try_from(batch_rows).ok()?)
                            .and_then(|decoded_dictionary| bytes.checked_add(decoded_dictionary))
                    })
                    .and_then(|bytes| {
                        // Validity, offsets, and values buffers are live together.
                        // Sixteen bytes/value/column deliberately over-reserves the
                        // fixed Arrow bookkeeping before the builder allocates it.
                        u64::try_from(batch_rows)
                            .ok()?
                            .checked_mul(16)
                            .and_then(|overhead| bytes.checked_add(overhead))
                    })
                    .ok_or_else(|| corrupt("property projected page exposure overflows"))?;
            }
            if !include_codec && group_exposure > max_page_bytes {
                return Err(limit_error(
                    "property projected pages exceed pre-decode live-byte admission",
                ));
            }
        }
        largest_group_exposure = largest_group_exposure.max(group_exposure);
        if include_codec {
            let rows =
                u64::try_from(group.num_rows()).map_err(|_| corrupt("negative row-group rows"))?;
            group_values.push((rows, group_value_bytes));
            retained_group_values.push((rows, retained_value_bytes));
        }
    }
    let column_memory = column_memory.into_iter().fold(0, u64::saturating_add);
    let with_codec_bytes = column_memory
        .saturating_add(contributing_row_group_bytes(&group_values, batch_rows))
        .max(64 * 1024);
    let retained_bytes = if retain_complete {
        with_codec_bytes
    } else {
        retained_column_memory
            .into_iter()
            .fold(0, u64::saturating_add)
            .saturating_add(contributing_row_group_bytes(
                &retained_group_values,
                batch_rows,
            ))
            .max(64 * 1024)
    };
    if retained_bytes > with_codec_bytes {
        return Err(limit_error("decoder retention exceeds complete admission"));
    }
    let memory_column_memory = memory_column_memory
        .into_iter()
        .fold(0, u64::saturating_add);
    let memory_with_codec_bytes = memory_column_memory
        .saturating_add(contributing_row_group_bytes(&group_values, batch_rows))
        .max(64 * 1024);
    let memory_retained_bytes = if retain_complete {
        memory_with_codec_bytes
    } else {
        memory_retained_column_memory
            .into_iter()
            .fold(0, u64::saturating_add)
            .saturating_add(contributing_row_group_bytes(
                &retained_group_values,
                batch_rows,
            ))
            .max(64 * 1024)
    };
    if memory_retained_bytes > memory_with_codec_bytes {
        return Err(limit_error("decoder retention exceeds complete admission"));
    }
    Ok(ParquetDecoderMemory {
        decoded: largest_group_exposure,
        // The raw-header audit ends before decoding. Its bounded temporary
        // memory does not overlap decoder states or returned Arrow values.
        with_codec: with_codec_bytes,
        retained: retained_bytes,
        memory_with_codec: memory_with_codec_bytes,
        memory_retained: memory_retained_bytes,
    })
}

/// Admits transient memory an admission audit uses and releases it on drop.
///
/// Query readers pass their pool and replay passes [`replay_scratch`]. Only a
/// caller that reads no dictionary (`include_codec == false`) passes `None`.
pub(super) type ScratchAdmission<'a> =
    Option<&'a dyn Fn(usize) -> Result<Box<dyn std::any::Any>, GfError>>;

/// Replay has no shared pool: its dictionary audit must fit what remains of
/// the replay byte budget beside the buffers it already holds.
pub(super) fn replay_scratch(
    available: u64,
) -> impl Fn(usize) -> Result<Box<dyn std::any::Any>, GfError> {
    move |bytes| {
        if u64::try_from(bytes).unwrap_or(u64::MAX) > available {
            return Err(replay_decoder_limit(
                "replay dictionary audit exceeds memory budget",
            ));
        }
        Ok(Box::new(()))
    }
}

/// The read buffer the dictionary audit consumes its body through, so read
/// calls grow with page bytes rather than with the page's entry count.
const DICTIONARY_AUDIT_BUFFER_BYTES: usize = 64 * 1024;

/// One authenticated BYTE_ARRAY dictionary page whose values admission measures.
struct DictionaryPage {
    /// File offset of the page body, just past its header.
    body: u64,
    compressed: u64,
    uncompressed: u64,
    /// Entries the page header declares.
    values: u64,
    compression: parquet::basic::Compression,
}

/// The longest value a PLAIN BYTE_ARRAY dictionary page holds.
///
/// A dictionary-encoded byte value copies one dictionary entry, so this is
/// what each decoded value can cost. The page's uncompressed size is a sound
/// but loose bound on it: a repeated column multiplies it by every value of
/// the chunk. The audit streams the body through a fixed read buffer. A ZSTD
/// body decodes in a window no larger than the power of two covering the
/// page's declared size. Both are admitted through `scratch` for the length
/// of the scan.
///
/// A body that ends before its declared entries, or an entry that runs past
/// the declared page size, is corrupt: the decoder reads the same entries.
/// A body the audit cannot decode (another codec, or a frame whose window
/// exceeds the declared page) keeps the page size as the bound.
fn longest_dictionary_value(
    file: &dyn PropertyRead,
    counts: &ReadCounts,
    page: &DictionaryPage,
    scratch: ScratchAdmission<'_>,
) -> Result<u64, GfError> {
    let body = HeaderRead {
        file,
        position: page.body,
        remaining: usize::try_from(page.compressed)
            .map_err(|_| corrupt("property dictionary page size overflows"))?,
        counts: counts.clone(),
    };
    let admit = |bytes: usize| {
        scratch
            .map(|admit| admit(bytes.saturating_add(DICTIONARY_AUDIT_BUFFER_BYTES)))
            .transpose()
    };
    let longest = match page.compression {
        parquet::basic::Compression::UNCOMPRESSED => {
            let _scratch = admit(0)?;
            longest_plain_value(
                BufReader::with_capacity(DICTIONARY_AUDIT_BUFFER_BYTES, body),
                page,
            )?
        }
        parquet::basic::Compression::ZSTD(_) => {
            // A single-segment frame, as Parquet writes each page, needs a
            // window of exactly its content: the page's declared size.
            let window_log = page
                .uncompressed
                .max(1)
                .next_power_of_two()
                .trailing_zeros()
                .max(10);
            let window = 1_usize
                .checked_shl(window_log)
                .ok_or_else(|| corrupt("property dictionary window overflows"))?;
            // The window, zstd's input and block buffers, and its context.
            let _scratch = admit(
                window
                    .saturating_add(4 * 128 * 1024)
                    .saturating_add(crate::permanent_parquet::ZSTD_DECODER_WORKSPACE),
            )?;
            let Ok(mut decoder) = zstd::stream::read::Decoder::new(body) else {
                return Ok(page.uncompressed);
            };
            if decoder.window_log_max(window_log).is_err() {
                return Ok(page.uncompressed);
            }
            longest_plain_value(
                BufReader::with_capacity(DICTIONARY_AUDIT_BUFFER_BYTES, decoder.single_frame()),
                page,
            )?
        }
        _ => None,
    };
    Ok(longest.unwrap_or(page.uncompressed))
}

/// `None` when the body cannot be read or decoded, as distinct from a decoded
/// body whose entries contradict its header.
fn longest_plain_value(mut body: impl Read, page: &DictionaryPage) -> Result<Option<u64>, GfError> {
    let truncated = || corrupt("property dictionary page ends before its declared values");
    let mut consumed = 0_u64;
    let mut longest = 0_u64;
    for _ in 0..page.values {
        let mut length = [0_u8; 4];
        match body.read_exact(&mut length) {
            Ok(()) => {}
            Err(error) if error.kind() == std::io::ErrorKind::UnexpectedEof => {
                return Err(truncated());
            }
            Err(_) => return Ok(None),
        }
        let length = u64::from(u32::from_le_bytes(length));
        consumed = consumed
            .checked_add(4)
            .and_then(|bytes| bytes.checked_add(length))
            .filter(|bytes| *bytes <= page.uncompressed)
            .ok_or_else(|| corrupt("property dictionary value exceeds its page bytes"))?;
        let Ok(skipped) = std::io::copy(&mut body.by_ref().take(length), &mut std::io::sink())
        else {
            return Ok(None);
        };
        if skipped != length {
            return Err(truncated());
        }
        longest = longest.max(length);
    }
    Ok(Some(longest))
}

/// A batch can start at the final row of any group, then consume up to B-1
/// rows from following groups. Reserve every touched group's value envelope.
/// The sliding window is linear in the authenticated footer's group count.
fn contributing_row_group_bytes(groups: &[(u64, u64)], batch_rows: usize) -> u64 {
    let mut maximum = 0_u64;
    let mut end = 0;
    let mut rows = 0_u64;
    let mut bytes = 0_u64;
    for start in 0..groups.len() {
        if end == start {
            rows = groups[start].0;
            bytes = groups[start].1;
            end += 1;
        }
        while end < groups.len()
            && rows.saturating_sub(groups[start].0) < batch_rows.saturating_sub(1) as u64
        {
            rows = rows.saturating_add(groups[end].0);
            bytes = bytes.saturating_add(groups[end].1);
            end += 1;
        }
        maximum = maximum.max(bytes);
        // Overflow is a resource rejection, never a wrapped smaller bound.
        if rows == u64::MAX || bytes == u64::MAX {
            return u64::MAX;
        }
        rows -= groups[start].0;
        bytes -= groups[start].1;
    }
    maximum
}

pub(super) fn admitted_batch_rows(limits: PropertyOverlayLimits) -> usize {
    let row_budget = limits.max_buffered_bytes / 4;
    let byte_limited = usize::try_from(row_budget / limits.max_row_bytes)
        .unwrap_or(usize::MAX)
        .max(1);
    limits.max_buffered_rows.clamp(1, 4096).min(byte_limited)
}

#[cfg(test)]
mod tests;

#[cfg(test)]
mod diagnostic_tests {
    use super::*;
    use std::io::Write;

    #[test]
    fn unobserved_targeted_batches_still_enforce_decoder_admission() {
        let batch = RecordBatch::try_from_iter([(
            "id",
            Arc::new(arrow::array::UInt64Array::from(vec![1_u64; 4])) as arrow::array::ArrayRef,
        )])
        .unwrap();
        let admission = TargetReadAdmission {
            limits: PropertyOverlayLimits {
                max_buffered_bytes: 64,
                max_row_bytes: 64,
                ..PropertyOverlayLimits::default()
            },
            page_reservation_bytes: 0,
            replay: false,
        };
        for collect in [false, true] {
            let mut metrics = collect.then(PropertyOverlayMetrics::default);
            let error = charge_target_batch(metrics.as_mut(), &batch, admission, 0).unwrap_err();
            assert!(
                error
                    .to_string()
                    .contains("decode exceeds live-byte budget"),
                "{error}"
            );
            if let Some(metrics) = metrics {
                assert_eq!(metrics, PropertyOverlayMetrics::default());
            }
        }
    }

    #[test]
    fn unobserved_property_reads_keep_data_and_allocate_no_read_counter() {
        let mut file = tempfile::tempfile().unwrap();
        file.write_all(b"bounded property decoder bytes").unwrap();
        let before = crate::lifecycle_io::observer_work();
        let counts = ReadCounts::new(false);
        assert!(counts.state.is_none());
        let source = CountingChunkReader {
            file: Arc::new(PropertyFile::Plain(file)),
            length: 30,
            counts: counts.clone(),
        };
        assert_eq!(source.get_bytes(8, 8).unwrap().as_ref(), b"property");
        assert_eq!(crate::lifecycle_io::observer_work(), before);
        // Explicit returned-work collection remains exact without any lifecycle capture.
        let counts = ReadCounts::default();
        let source = CountingChunkReader {
            file: Arc::clone(&source.file),
            length: 30,
            counts: counts.clone(),
        };
        assert_eq!(source.get_bytes(8, 8).unwrap().as_ref(), b"property");
        assert_eq!(counts.values(), (8, 1, 1));
        assert!(crate::lifecycle_io::snapshot().is_none());
    }
}
