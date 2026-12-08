use super::super::parquet_compact::CompactSlice;
use super::{FooterCountFacts, payload, preflight, schema_element, sorting_column};
use crate::CancellationToken;
use graphforge_core::{ApiErrorCode, GfError, ProjectErrorCode};

#[derive(Default)]
struct Wire(Vec<u8>);

#[allow(clippy::cast_possible_truncation)] // compact varints intentionally emit their low bits
impl Wire {
    fn byte(&mut self, byte: u8) {
        self.0.push(byte);
    }

    fn vlq(&mut self, mut value: u64) {
        while value >= 0x80 {
            self.byte(((value & 0x7f) as u8) | 0x80);
            value >>= 7;
        }
        self.byte(value as u8);
    }

    fn signed(&mut self, value: i64) {
        let encoded = value.wrapping_shl(1) ^ (value >> 63);
        self.vlq(u64::from_ne_bytes(encoded.to_ne_bytes()));
    }

    fn text(&mut self, value: &[u8]) {
        self.vlq(u64::try_from(value.len()).unwrap());
        self.0.extend_from_slice(value);
    }
}

fn empty_footer() -> Vec<u8> {
    let mut wire = Wire::default();
    wire.byte(0x15); // FileMetaData.version: i32
    wire.signed(1);
    wire.byte(0x19); // schema: list<struct>, field 2
    wire.byte(0x2c); // two schema elements
    wire.byte(0x48); // root SchemaElement.name, field 4
    wire.text(b"schema");
    wire.byte(0x15); // num_children, field 5
    wire.signed(1);
    wire.byte(0);
    wire.byte(0x15); // leaf physical type INT32, field 1
    wire.signed(1);
    wire.byte(0x25); // leaf repetition REQUIRED, field 3
    wire.signed(0);
    wire.byte(0x18); // leaf name, field 4
    wire.text(b"x");
    wire.byte(0);
    wire.byte(0x16); // num_rows: i64, field 3
    wire.signed(0);
    wire.byte(0x19); // row_groups: list<struct>, field 4
    wire.byte(0);
    wire.byte(0);
    wire.0
}

fn footer_with_ignored_group_physical_types(annotated: bool) -> Vec<u8> {
    let mut wire = Wire::default();
    wire.byte(0x15); // FileMetaData.version
    wire.signed(1);
    wire.byte(0x19); // schema list
    wire.byte(0x3c); // three SchemaElements
    if annotated {
        wire.byte(0x15); // ignored root physical type INT32
        wire.signed(1);
    }
    wire.byte(if annotated { 0x38 } else { 0x48 }); // root name (field 4)
    wire.text(b"schema");
    wire.byte(0x15); // root has one child
    wire.signed(1);
    wire.byte(0); // root STOP
    if annotated {
        wire.byte(0x15); // ignored group physical type INT32
        wire.signed(1);
    }
    wire.byte(if annotated { 0x25 } else { 0x35 }); // REQUIRED, field 3
    wire.signed(0);
    wire.byte(0x18);
    wire.text(b"group");
    wire.byte(0x15); // group has one child
    wire.signed(1);
    wire.byte(0);
    wire.byte(0x15); // actual leaf is BYTE_ARRAY
    wire.signed(6);
    wire.byte(0x25);
    wire.signed(0);
    wire.byte(0x18);
    wire.text(b"value");
    wire.byte(0);
    wire.byte(0x16); // num_rows
    wire.signed(1);
    wire.byte(0x19); // one row group
    wire.byte(0x1c);
    wire.byte(0x19); // one column chunk
    wire.byte(0x1c);
    wire.byte(0x26); // ColumnChunk.file_offset (field 2)
    wire.signed(0);
    wire.byte(0x1c); // ColumnChunk.meta_data (field 3)
    wire.byte(0x15); // ColumnMetaData.type
    wire.signed(6);
    wire.byte(0x19); // encodings list
    wire.byte(0);
    wire.byte(0x19); // path list
    wire.byte(0);
    wire.byte(0x15); // codec
    wire.signed(0);
    wire.byte(0x16); // num_values
    wire.signed(1);
    wire.byte(0x16); // total_uncompressed_size
    wire.signed(0);
    wire.byte(0x16); // total_compressed_size
    wire.signed(0);
    wire.byte(0x26); // data_page_offset (field 9)
    wire.signed(0);
    wire.byte(0x3c); // statistics field 12, struct
    wire.byte(0x58); // max_value binary (field 5)
    wire.text(b"max");
    wire.byte(0x18); // min_value binary
    wire.text(b"min");
    wire.byte(0);
    wire.byte(0); // ColumnMetaData STOP
    wire.byte(0);
    wire.byte(0x16); // total_byte_size
    wire.signed(0);
    wire.byte(0x16); // num_rows
    wire.signed(1);
    wire.byte(0x26); // file_offset (field 5, i64)
    wire.signed(0);
    wire.byte(0); // RowGroup STOP
    wire.byte(0); // FileMetaData STOP
    wire.0
}

fn assert_resource_limit(error: GfError) {
    assert!(matches!(
        error,
        GfError::Project {
            code: ProjectErrorCode::ResourceLimit,
            ..
        }
    ));
}

fn assert_cancelled(error: GfError) {
    assert!(matches!(
        error,
        GfError::Api {
            code: ApiErrorCode::Cancelled,
            ..
        }
    ));
}

fn assert_storage_error(error: GfError) {
    assert!(matches!(error, GfError::Storage(_)));
}

#[test]
fn ordinary_empty_native_footer_returns_zero_facts() {
    let facts = preflight(&empty_footer(), 1 << 20, None).unwrap();
    assert_eq!(facts.schema_elements, 2);
    assert_eq!(facts.row_groups, 0);
    assert_eq!(facts.owned_payload_bytes, 0);
    assert_eq!(facts.owned_payloads, 0);
    assert!(facts.vector_bytes >= facts.schema_elements * 1);
}

#[test]
fn ignored_root_and_group_physical_types_do_not_change_byte_array_statistics_cost() {
    let annotated = preflight(
        &footer_with_ignored_group_physical_types(true),
        1 << 20,
        None,
    )
    .unwrap();
    let unannotated = preflight(
        &footer_with_ignored_group_physical_types(false),
        1 << 20,
        None,
    )
    .unwrap();
    assert_eq!(annotated.schema_leaves, 1);
    assert_eq!(annotated.owned_payload_bytes, 16);
    assert_eq!(annotated.owned_payloads, 2);
    assert_eq!(annotated.bytes_control_bytes, 48);
    assert_eq!(annotated, unannotated);
}

#[test]
fn native_sorting_column_embedded_booleans_are_consumed_without_payload_bytes() {
    let body = [0x15, 0x00, 0x11, 0x12, 0x00];
    sorting_column(&mut CompactSlice::new(&body, None)).unwrap();

    // Struct bool fields require the native embedded boolean tags.
    let malformed = [0x15, 0x00, 0x15, 0x00, 0x12, 0x00];
    assert_storage_error(sorting_column(&mut CompactSlice::new(&malformed, None)).unwrap_err());
}

#[test]
fn huge_schema_and_row_group_list_claims_refuse_before_the_body() {
    let mut schema = Wire::default();
    schema.byte(0x15);
    schema.signed(1);
    schema.byte(0x19);
    schema.byte(0xfc);
    schema.vlq(u64::try_from(i32::MAX).unwrap());
    schema.byte(0);
    assert_resource_limit(preflight(&schema.0, 64, None).unwrap_err());

    let mut row_groups = empty_footer();
    row_groups.truncate(row_groups.len() - 2); // retain row_groups field header
    row_groups.push(0xfc);
    let mut encoded_count = Wire::default();
    encoded_count.vlq(u64::try_from(i32::MAX).unwrap());
    row_groups.extend(encoded_count.0);
    row_groups.push(0);
    assert_resource_limit(preflight(&row_groups, 1_000_000, None).unwrap_err());

    let mut key_values = empty_footer();
    key_values.pop();
    key_values.push(0x19); // key_value_metadata, field 5
    key_values.push(0xfc);
    let mut encoded_count = Wire::default();
    encoded_count.vlq(u64::try_from(i32::MAX).unwrap());
    key_values.extend(encoded_count.0);
    key_values.push(0);
    assert_resource_limit(preflight(&key_values, 1_000_000, None).unwrap_err());
}

#[test]
fn impossible_root_child_count_is_refused_before_native_schema_conversion() {
    let mut wire = empty_footer();
    let name_start = wire
        .windows(b"schema".len())
        .position(|window| window == b"schema")
        .unwrap();
    let old_value_start = name_start + b"schema".len() + 1; // field 5 header then zigzag(1)
    let mut encoded = Wire::default();
    encoded.signed(i64::from(i32::MAX));
    wire.splice(old_value_start..old_value_start + 1, encoded.0);
    assert_storage_error(preflight(&wire, 1 << 20, None).unwrap_err());
}

#[test]
fn duplicate_known_key_value_fields_are_accounted_as_coexisting_requests() {
    let mut wire = empty_footer();
    // Replace root STOP with two field-5 key_value_metadata lists.
    wire.pop();
    for occurrence in 0..2 {
        if occurrence == 0 {
            wire.push(0x19);
        } else {
            wire.push(0x09);
            wire.push(10);
        }
        // field 5, list
        wire.push(0x1c); // one struct
        wire.push(0x18); // KeyValue.key, binary
        wire.push(1);
        wire.push(b'k');
        wire.push(0);
    }
    wire.push(0);
    let facts = preflight(&wire, 1 << 20, None).unwrap();
    let baseline = preflight(&empty_footer(), 1 << 20, None).unwrap();
    assert_eq!(
        facts.vector_bytes - baseline.vector_bytes,
        u64::try_from(2 * std::mem::size_of::<parquet::file::metadata::KeyValue>()).unwrap()
    );
    assert_eq!(facts.owned_payload_bytes, 2);
    assert_eq!(facts.owned_payloads, 2);
}

#[test]
fn skipped_boolean_list_consumes_its_bytes_and_does_not_add_allocations() {
    // parquet 60.2 skips one byte per unknown boolean list element.
    let mut wire = empty_footer();
    wire.pop();
    wire.push(0xd9); // unknown field 17, list
    wire.push(0x31); // three bool elements
    wire.extend_from_slice(&[0x01, 0x00, 0x02]);
    wire.push(0);
    let facts = preflight(&wire, 1 << 20, None).unwrap();
    let baseline = preflight(&empty_footer(), 1 << 20, None).unwrap();
    assert_eq!(facts, baseline);

    // A declared count the footer cannot hold is refused, as natively.
    let mut wire = empty_footer();
    wire.pop();
    wire.push(0xd9); // unknown field 17, list
    wire.push(0xf1); // i32::MAX bool elements
    wire.extend_from_slice(&[0xff, 0xff, 0xff, 0xff, 0x07]);
    wire.push(0);
    assert_storage_error(preflight(&wire, 1 << 20, None).unwrap_err());
}

#[test]
fn cancellation_is_observed_before_footer_parsing() {
    let token = CancellationToken::new();
    token.cancel();
    assert_cancelled(preflight(&[], 0, Some(&token)).unwrap_err());
}

#[test]
fn checked_totals_refuse_when_the_budget_cannot_hold_the_next_list() {
    assert_resource_limit(preflight(&empty_footer(), 0, None).unwrap_err());
}

#[test]
fn facts_remain_plain_scalar_values() {
    let facts = FooterCountFacts::default();
    assert_eq!(facts.vector_bytes, 0);
    assert_eq!(facts.vector_peak_bytes, 0);
    assert_eq!(facts.owned_payload_bytes, 0);
}

#[test]
fn short_binary_statistics_charge_the_bytes_shared_control_box() {
    let mut facts = FooterCountFacts::default();
    payload(&mut facts, 1, true, 1 << 20).unwrap();
    assert_eq!(facts.owned_payload_bytes, 8);
    assert_eq!(facts.bytes_control_bytes, 24);
}

#[test]
fn each_owned_allocation_guard_rejects_a_request_over_the_budget() {
    let mut vector = FooterCountFacts::default();
    assert_resource_limit(vector.account_vector(1, 0).unwrap_err());

    let mut payload = FooterCountFacts::default();
    assert_resource_limit(payload.account_payload(9, 8).unwrap_err());

    let mut fixed = FooterCountFacts::default();
    assert_resource_limit(fixed.account_fixed(2, 1).unwrap_err());

    let mut control = FooterCountFacts::default();
    assert_resource_limit(control.account_bytes_control(2, 1).unwrap_err());
}

#[cfg(target_pointer_width = "64")]
#[test]
fn checked_scalar_totals_refuse_overflow() {
    let mut facts = FooterCountFacts::default();
    facts.account_vector(usize::MAX, u64::MAX).unwrap();
    assert_resource_limit(facts.account_vector(1, u64::MAX).unwrap_err());
}

/// parquet 60.2 gives a converted Arrow field metadata for a field id and for
/// the logical types it maps to Arrow extension types; the topology charges
/// a metadata tree for exactly those elements.
#[test]
fn schema_elements_report_arrow_field_metadata() {
    let element = |extra: &[u8]| {
        let mut wire = Wire::default();
        wire.byte(0x48); // name, field 4
        wire.text(b"column");
        wire.0.extend_from_slice(extra);
        wire.byte(0); // SchemaElement STOP
        let mut cursor = CompactSlice::new(&wire.0, None);
        schema_element(
            &mut cursor,
            &mut FooterCountFacts::default(),
            u64::MAX,
            false,
        )
        .unwrap()
        .arrow_field_metadata
    };
    assert!(!element(&[]));
    // field_id, field 9: delta 5 from the name, i32 7.
    assert!(element(&[0x55, 0x0e]));
    // logical_type, field 10 (delta 6), holding the STRING (1) variant.
    assert!(!element(&[0x6c, 0x1c, 0x00, 0x00]));
    // JSON (12), UUID (14) and FILE (19) map to Arrow extension types.
    assert!(element(&[0x6c, 0xcc, 0x00, 0x00]));
    assert!(element(&[0x6c, 0xec, 0x00, 0x00]));
    assert!(element(&[0x6c, 0x0c, 0x26, 0x00, 0x00]));
}

/// `empty_footer` with its row-group list replaced by `count` minimal row
/// groups over the single INT32 leaf. Only the first row group carries the
/// optional i16 ordinal, which parquet 60.2 accepts as written.
fn footer_with_row_groups(count: u64) -> Vec<u8> {
    let mut wire = Wire(empty_footer());
    wire.0.truncate(wire.0.len() - 2); // retain the row_groups field header
    wire.byte(0xfc); // list<struct> with a varint count
    wire.vlq(count);
    for index in 0..count {
        wire.byte(0x19); // RowGroup.columns, field 1
        wire.byte(0x1c); // one ColumnChunk
        wire.byte(0x26); // ColumnChunk.file_offset, field 2
        wire.signed(0);
        wire.byte(0x1c); // ColumnChunk.meta_data, field 3
        wire.byte(0x15); // ColumnMetaData.type INT32
        wire.signed(1);
        wire.byte(0x19); // encodings
        wire.byte(0);
        wire.byte(0x19); // path_in_schema
        wire.byte(0);
        wire.byte(0x15); // codec
        wire.signed(0);
        wire.byte(0x16); // num_values
        wire.signed(0);
        wire.byte(0x16); // total_uncompressed_size
        wire.signed(0);
        wire.byte(0x16); // total_compressed_size
        wire.signed(0);
        wire.byte(0x26); // data_page_offset, field 9
        wire.signed(0);
        wire.byte(0); // ColumnMetaData STOP
        wire.byte(0); // ColumnChunk STOP
        wire.byte(0x16); // RowGroup.total_byte_size, field 2
        wire.signed(0);
        wire.byte(0x16); // RowGroup.num_rows, field 3
        wire.signed(0);
        if index == 0 {
            wire.byte(0x44); // RowGroup.ordinal, field 7: i16
            wire.signed(0);
        }
        wire.byte(0); // RowGroup STOP
    }
    wire.byte(0); // FileMetaData STOP
    wire.0
}

#[test]
fn row_group_counts_beyond_i16_are_admitted_like_the_native_reader() {
    let count = u64::try_from(i16::MAX).unwrap() + 2;
    let footer = footer_with_row_groups(count);

    let native = parquet::file::metadata::ParquetMetaDataReader::decode_metadata(&footer).unwrap();
    assert_eq!(native.num_row_groups(), usize::try_from(count).unwrap());

    let facts = preflight(&footer, 1 << 30, None).unwrap();
    assert_eq!(facts.row_groups, count);

    // A budget too small for the row groups is a resource refusal, not a
    // malformed footer.
    assert_resource_limit(
        preflight(&footer, facts.retained_bytes().unwrap() / 2, None).unwrap_err(),
    );
}

#[test]
fn row_group_counts_above_i32_are_refused() {
    let mut footer = empty_footer();
    footer.truncate(footer.len() - 2); // retain the row_groups field header
    let mut wire = Wire(footer);
    wire.byte(0xfc);
    wire.vlq(u64::try_from(i32::MAX).unwrap() + 1);
    wire.byte(0);
    // The footer carries no row-group bodies, so assert the count refusal
    // itself rather than any storage error a truncated body would also raise.
    let error = preflight(&wire.0, u64::MAX, None).unwrap_err();
    assert!(
        matches!(&error, GfError::Storage(message) if message.contains("list count exceeds i32")),
        "{error:?}"
    );
    assert!(parquet::file::metadata::ParquetMetaDataReader::decode_metadata(&wire.0).is_err());
}
