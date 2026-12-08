//! Targeted reads for authenticated property overlays.

use crate::read_memory::{PrepaidBatch, ReadAdmission, ReadGrant};

use parquet::arrow::arrow_reader::{
    ArrowReaderMetadata, ArrowReaderOptions, ParquetRecordBatchReaderBuilder, RowSelection,
    RowSelector,
};

use super::{
    Array, AuthenticatedPropertyFragment, AuthenticatedPropertyInventory, BTreeMap, BTreeSet,
    BooleanArray, FixedSizeBinaryArray, GfError, OpenPropertyFragment, PROPERTY_TOMBSTONE_FIELD,
    PropertyOverlayLimits, PropertyOverlayMetrics, PropertyRouteKind, PropertySnapshotRow,
    ReadCounts, RecordBatch, SnapshotScratch, TargetReadAdmission, Uuid, admit_target_footer,
    admitted_batch_rows, authenticated_arrow_error, charge_target_batch, corrupt,
    counting_chunk_reader, decode_snapshot_batch, open_counted_retained_property_builder,
    parquet_error, parquet_resource_admission, replay_decoder_limit, snapshot_charge,
    validate_fragment_schema, validate_parquet_resource_admission,
};

/// Cumulative probe I/O and serial decoder peaks. The identity containers are
/// reported separately: decoder counters are not a bound on process memory.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct EdgeOwnerProbeWork {
    /// Candidate routes.
    pub candidate_routes: usize,
    /// Target memberships.
    pub target_memberships: usize,
    /// Resolved targets.
    pub resolved_targets: usize,
    /// Route name bytes.
    pub route_name_bytes: usize,
    /// Physical bytes.
    pub physical_bytes: u64,
    /// Authentication bytes.
    pub authentication_bytes: u64,
    /// Authenticated snapshot bytes.
    pub authenticated_snapshot_bytes: u64,
    /// Authenticated snapshot peak bytes.
    pub authenticated_snapshot_peak_bytes: u64,
    /// Physical rows.
    pub physical_rows: u64,
    /// Physical blocks.
    pub physical_blocks: u64,
    /// Fragments considered.
    pub fragments_considered: u64,
    /// Row groups considered.
    pub row_groups_considered: u64,
    /// Row groups selected.
    pub row_groups_selected: u64,
    /// Decoder peak bytes.
    pub decoder_peak_bytes: u64,
    /// Decoder page reservation bytes.
    pub decoder_page_reservation_bytes: u64,
}

/// Construction and ordinary mutation have different exploratory property
/// owners. Probe only the candidate routes for requested identities, once per
/// route, using authenticated row presence (including a newest tombstone).
pub fn resolve_existing_edge_property_owners(
    inventory: &crate::AuthenticatedPropertyInventory,
    owners: &mut BTreeMap<Uuid, String>,
) -> Result<EdgeOwnerProbeWork, GfError> {
    resolve_edge_property_owners(inventory, owners, true)
}

/// Resolve physical property ownership without optional work observations.
#[doc(hidden)]
pub fn resolve_existing_edge_property_owner_data(
    inventory: &crate::AuthenticatedPropertyInventory,
    owners: &mut BTreeMap<Uuid, String>,
) -> Result<(), GfError> {
    resolve_edge_property_owners(inventory, owners, crate::lifecycle_io::is_active()).map(|_| ())
}

fn resolve_edge_property_owners(
    inventory: &crate::AuthenticatedPropertyInventory,
    owners: &mut BTreeMap<Uuid, String>,
    collect: bool,
) -> Result<EdgeOwnerProbeWork, GfError> {
    use crate::PropertyRouteKind;
    let mut candidates = BTreeMap::<String, BTreeSet<[u8; 16]>>::new();
    for (uuid, route) in owners.iter() {
        for candidate in [route.as_str(), "_exploratory"] {
            if inventory
                .route_schema(PropertyRouteKind::Edge, candidate)?
                .is_some()
            {
                if let Some(targets) = candidates.get_mut(candidate) {
                    targets.insert(uuid.into_bytes());
                } else {
                    candidates.insert(candidate.to_owned(), BTreeSet::from([uuid.into_bytes()]));
                }
            }
        }
    }
    let mut resolved = BTreeMap::new();
    let mut total = EdgeOwnerProbeWork::default();
    if collect {
        total.candidate_routes = candidates.len();
        total.target_memberships = candidates.values().map(BTreeSet::len).sum();
        total.route_name_bytes = candidates.keys().map(String::len).sum();
    }
    for (route, targets) in &candidates {
        let result = read_property_targets(
            inventory,
            PropertyRouteKind::Edge,
            route,
            targets,
            None,
            collect,
            false,
        )?;
        let present = targets.difference(&result.unresolved).copied();
        if collect {
            let work = result.metrics;
            total.physical_bytes += work.physical_bytes;
            total.authentication_bytes += work.authentication_bytes;
            total.authenticated_snapshot_bytes += work.authenticated_snapshot_bytes;
            total.authenticated_snapshot_peak_bytes = total
                .authenticated_snapshot_peak_bytes
                .max(work.authenticated_snapshot_peak_bytes);
            total.physical_rows += work.physical_rows;
            total.physical_blocks += work.physical_blocks;
            total.fragments_considered += work.fragments_considered;
            total.row_groups_considered += work.row_groups_considered;
            total.row_groups_selected += work.row_groups_selected;
            total.decoder_peak_bytes = total.decoder_peak_bytes.max(work.decoder_peak_bytes);
            total.decoder_page_reservation_bytes = total
                .decoder_page_reservation_bytes
                .max(work.decoder_page_reservation_bytes);
        }
        for uuid in present {
            if resolved
                .insert(Uuid::from_bytes(uuid), route.as_str())
                .is_some()
            {
                return Err(GfError::Storage(
                    "composite edge property owner is ambiguous".into(),
                ));
            }
        }
    }
    // No property row means ordinary writer ownership, already derived from
    // topology. Same-request creations are added by the caller afterwards.
    if collect {
        total.resolved_targets = resolved.len();
    }
    for (uuid, route) in resolved {
        owners.insert(uuid, route.to_owned());
    }
    Ok(total)
}

/// Selected logical values and tombstone-inclusive ownership from one read.
pub struct PropertyTargetSnapshots {
    /// Latest live snapshots for requested UUIDs only.
    pub rows: BTreeMap<[u8; 16], PropertySnapshotRow>,
    /// Requested UUIDs with a physical owner, including newest tombstones.
    pub present: BTreeSet<[u8; 16]>,
    /// Exact admission, authentication and decode work for this read.
    pub metrics: PropertyOverlayMetrics,
}

impl PropertyTargetSnapshots {
    /// Materialize selected live edge rows in their declared Arrow representation.
    /// Uses the canonical property encoder, including tagged and temporal values.
    pub fn edge_batch(&self, schema: &arrow::datatypes::Schema) -> Result<RecordBatch, GfError> {
        crate::writer::edge_property_snapshots_batch(schema, &self.rows)
    }
}

/// Read selected values and owner presence without a second fragment scan.
/// Uses the same authenticated decoder and resource limits as mutation reads.
pub fn read_authenticated_property_targets_for_inventory(
    inventory: &AuthenticatedPropertyInventory,
    kind: PropertyRouteKind,
    route: &str,
    targets: &BTreeSet<[u8; 16]>,
) -> Result<PropertyTargetSnapshots, GfError> {
    let result = read_property_targets(inventory, kind, route, targets, None, true, false)?;
    Ok(PropertyTargetSnapshots {
        present: targets.difference(&result.unresolved).copied().collect(),
        rows: result.rows,
        metrics: result.metrics,
    })
}

/// Logical rows and physical ownership without optional returned-work observations.
pub struct PropertyTargetData {
    /// Latest live snapshots for requested UUIDs only.
    pub rows: BTreeMap<[u8; 16], PropertySnapshotRow>,
    /// Requested UUIDs with a physical owner, including newest tombstones.
    pub present: BTreeSet<[u8; 16]>,
}
impl PropertyTargetData {
    /// Materialize selected live edge rows in their declared Arrow representation.
    pub fn edge_batch(&self, schema: &arrow::datatypes::Schema) -> Result<RecordBatch, GfError> {
        crate::writer::edge_property_snapshots_batch(schema, &self.rows)
    }
}

/// Targeted snapshot rows retained under the caller's actual query authority.
#[doc(hidden)]
pub struct PrepaidPropertyTargetData {
    data: PropertyTargetData,
    _memory: ReadGrant,
}
impl std::ops::Deref for PrepaidPropertyTargetData {
    type Target = PropertyTargetData;
    fn deref(&self) -> &Self::Target {
        &self.data
    }
}
impl PrepaidPropertyTargetData {
    /// Construct the selected edge Arrow rows only after query admission.
    ///
    /// # Errors
    /// Propagates cancellation, pool refusal, or a conversion error.
    pub fn edge_batch_prepaid(
        &self,
        schema: &arrow::datatypes::Schema,
        admission: &dyn ReadAdmission,
    ) -> Result<PrepaidBatch, GfError> {
        let mut bound = crate::property_scan_memory::codec_rows(self.rows.values(), schema)?;
        // The legacy edge codec clones selected values into one HashMap per
        // row before Arrow conversion. Pay these actual tables and their row
        // vector independently; key/value payload copies are in codec_rows.
        bound = crate::edge_property_index::query_add(
            bound,
            crate::edge_property_index::query_mul(
                self.rows.len(),
                std::mem::size_of::<(
                    [u8; 16],
                    std::collections::HashMap<String, graphforge_ir::IrLiteral>,
                )>(),
            )?,
        )?;
        for row in self.rows.values() {
            let entries = row
                .values
                .keys()
                .filter(|name| schema.column_with_name(name).is_some())
                .count();
            bound = crate::edge_property_index::query_add(
                bound,
                crate::property_scan_memory::hash_map_bytes(entries)?,
            )?;
        }
        let mut grant = admission
            .reserve(bound)
            .map_err(GfError::from_execution_error)?;
        let schema_bytes = schema
            .fields
            .size()
            .checked_mul(4)
            .ok_or_else(super::super::edge_property_index::query_size_error)?;
        let schema_credit = grant
            .split(schema_bytes)
            .map_err(GfError::from_execution_error)?;
        let batch = self.edge_batch(schema)?;
        PrepaidBatch::seal_with_schema_credit(batch, grant, Some(schema_credit), None)
            .map_err(GfError::from_execution_error)
    }
}

/// Execute a data-only query read with the same corruption/resource refusal.
#[doc(hidden)]
pub fn read_authenticated_property_target_data_for_inventory(
    inventory: &AuthenticatedPropertyInventory,
    kind: PropertyRouteKind,
    route: &str,
    targets: &BTreeSet<[u8; 16]>,
) -> Result<PropertyTargetData, GfError> {
    let result = read_property_targets(
        inventory,
        kind,
        route,
        targets,
        None,
        crate::lifecycle_io::is_active(),
        true,
    )?;
    Ok(PropertyTargetData {
        present: targets.difference(&result.unresolved).copied().collect(),
        rows: result.rows,
    })
}

/// Read targeted snapshots while retaining the caller's actual query authority.
///
/// # Errors
/// Propagates cancellation, pool refusal, or authenticated corruption.
#[doc(hidden)]
pub fn read_authenticated_property_target_data_admitted(
    inventory: &AuthenticatedPropertyInventory,
    kind: PropertyRouteKind,
    route: &str,
    targets: &BTreeSet<[u8; 16]>,
    admission: &dyn ReadAdmission,
) -> Result<PrepaidPropertyTargetData, GfError> {
    let result = read_property_targets_admitted(
        inventory,
        kind,
        route,
        targets,
        None,
        crate::lifecycle_io::is_active(),
        true,
        Some(admission),
    )?;
    let memory = result
        .query_memory
        .ok_or_else(crate::edge_property_index::query_size_error)?;
    Ok(PrepaidPropertyTargetData {
        data: PropertyTargetData {
            present: targets.difference(&result.unresolved).copied().collect(),
            rows: result.rows,
        },
        _memory: memory,
    })
}

/// Read logical replacement snapshots without optional returned-work observations.
#[doc(hidden)]
pub fn read_authenticated_property_snapshot_data_for_inventory(
    inventory: &AuthenticatedPropertyInventory,
    kind: PropertyRouteKind,
    route: &str,
    targets: &BTreeSet<[u8; 16]>,
) -> Result<BTreeMap<[u8; 16], PropertySnapshotRow>, GfError> {
    read_property_targets(
        inventory,
        kind,
        route,
        targets,
        None,
        crate::lifecycle_io::is_active(),
        false,
    )
    .map(|result| result.rows)
}

/// Resolve authenticated target row presence, including newest tombstones.
/// Unlike live snapshot reads, a removed row still proves its physical owner.
/// Uses the same schema, UUID ordering, tombstone-value and resource validation.
pub fn read_authenticated_property_presence_for_inventory(
    inventory: &AuthenticatedPropertyInventory,
    kind: PropertyRouteKind,
    route: &str,
    targets: &BTreeSet<[u8; 16]>,
) -> Result<(BTreeSet<[u8; 16]>, PropertyOverlayMetrics), GfError> {
    let result = read_property_targets(inventory, kind, route, targets, None, true, false)?;
    let present = targets.difference(&result.unresolved).copied().collect();
    Ok((present, result.metrics))
}

/// Internal ownership admission without an exact-work return contract.
pub(crate) fn read_property_presence_data_for_inventory(
    inventory: &AuthenticatedPropertyInventory,
    kind: PropertyRouteKind,
    route: &str,
    targets: &BTreeSet<[u8; 16]>,
) -> Result<BTreeSet<[u8; 16]>, GfError> {
    let result = read_property_targets(
        inventory,
        kind,
        route,
        targets,
        None,
        crate::lifecycle_io::is_active(),
        false,
    )?;
    Ok(targets.difference(&result.unresolved).copied().collect())
}

pub(crate) fn read_replay_property_targets(
    inventory: &AuthenticatedPropertyInventory,
    kind: PropertyRouteKind,
    route: &str,
    targets: &BTreeSet<[u8; 16]>,
    max_memory_bytes: usize,
) -> Result<
    (
        BTreeMap<[u8; 16], PropertySnapshotRow>,
        PropertyOverlayMetrics,
    ),
    GfError,
> {
    let result = read_property_targets(
        inventory,
        kind,
        route,
        targets,
        Some(max_memory_bytes),
        crate::lifecycle_io::is_active(),
        false,
    )?;
    Ok((result.rows, result.metrics))
}

pub(super) struct TargetPropertyRows {
    pub(super) rows: BTreeMap<[u8; 16], PropertySnapshotRow>,
    unresolved: BTreeSet<[u8; 16]>,
    pub(super) metrics: PropertyOverlayMetrics,
    query_memory: Option<ReadGrant>,
}

/// Whether a fragment whose footer proves `range` can hold a row for any
/// unresolved key. A fragment without a proven range can hold any key, and so
/// can one with an inverted range, which the open path then rejects.
fn range_may_hold_unresolved(
    range: Option<([u8; 16], [u8; 16])>,
    unresolved: &BTreeSet<[u8; 16]>,
) -> bool {
    range.is_none_or(|(low, high)| low > high || unresolved.range(low..=high).next().is_some())
}

/// `frontier` marks a query read of a bounded frontier: it decodes only the
/// rows it names and, once a read of a fragment has walked every key of it,
/// resolves later targets from row-group statistics and the UUID column. Every
/// other caller (mutation baselines, ownership probes, replay) walks and
/// decodes exactly as before.
pub(super) fn read_property_targets(
    inventory: &AuthenticatedPropertyInventory,
    kind: PropertyRouteKind,
    route: &str,
    targets: &BTreeSet<[u8; 16]>,
    replay_budget: Option<usize>,
    collect: bool,
    frontier: bool,
) -> Result<TargetPropertyRows, GfError> {
    read_property_targets_admitted(
        inventory,
        kind,
        route,
        targets,
        replay_budget,
        collect,
        frontier,
        None,
    )
}

#[allow(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    reason = "authenticated targeted read and its resource accounting share one lifecycle"
)]
fn read_property_targets_admitted(
    inventory: &AuthenticatedPropertyInventory,
    kind: PropertyRouteKind,
    route: &str,
    targets: &BTreeSet<[u8; 16]>,
    replay_budget: Option<usize>,
    collect: bool,
    frontier: bool,
    query: Option<&dyn ReadAdmission>,
) -> Result<TargetPropertyRows, GfError> {
    let initial = crate::edge_property_index::query_add(
        crate::edge_property_index::query_mul(targets.len(), 2048)?,
        4096,
    )?;
    let mut query_memory = crate::edge_property_index::query_reserve(query, initial)?;
    let mut limits = PropertyOverlayLimits::default();
    if let Some(bytes) = replay_budget {
        limits.max_buffered_bytes = bytes as u64;
        limits.max_row_bytes = limits.max_row_bytes.min((bytes as u64 / 4).max(1));
        if bytes < 64 * 1024 {
            return Err(replay_decoder_limit(
                "property replay authentication buffer exceeds budget",
            ));
        }
    }
    let mut unresolved = targets.clone();
    let mut found = BTreeMap::new();
    let mut retained_bytes = 0;
    let mut metrics = collect.then(PropertyOverlayMetrics::default);
    let Some(fragments) = inventory.routes.get(&(kind, route.to_owned())) else {
        return Ok(TargetPropertyRows {
            rows: found,
            unresolved,
            metrics: metrics.unwrap_or_default(),
            query_memory,
        });
    };
    // Replay bounds its memory tightly and keeps file snapshots. Every other
    // targeted read authenticates in memory and writes nothing.
    let replay_scratch = replay_budget
        .map(|_| inventory.create_snapshot_scratch())
        .transpose()?;
    let lazy_scratch = inventory.lazy_snapshot_scratch()?;
    let snapshot_scratch = replay_scratch
        .as_ref()
        .map_or(SnapshotScratch::Lazy(&lazy_scratch), |scratch| {
            SnapshotScratch::Directory(scratch.path())
        });
    for fragment in fragments.iter().rev() {
        // A fragment whose UUID range holds no unresolved key cannot change the
        // result, so it is neither opened nor authenticated. Replay keeps
        // authenticating every fragment it walks.
        if replay_budget.is_none()
            && !range_may_hold_unresolved(
                inventory
                    .fragment_footer_of(fragment, kind, route)?
                    .uuid_range,
                &unresolved,
            )
        {
            continue;
        }
        let mut fragment_memory = crate::edge_property_index::query_reserve(query, 0)?;
        if let (Some(query), Some(memory)) = (query, fragment_memory.as_mut()) {
            let footer = inventory.fragment_footer_of(fragment, kind, route)?;
            let object = fragment
                .object
                .get()
                .and_then(|result| result.as_ref().ok())
                .ok_or_else(crate::edge_property_index::query_size_error)?;
            let source = if object.envelope.is_some() {
                2 * super::bounded_object::MAX_PROPERTY_OBJECT_BYTES
            } else if fragment.entry.byte_length <= super::inventory::MAX_IN_MEMORY_SNAPSHOT_BYTES {
                usize::try_from(fragment.entry.byte_length)
                    .map_err(|_| crate::edge_property_index::query_size_error())?
            } else {
                usize::try_from(super::readonly_snapshot::reservation_bytes(
                    fragment.entry.byte_length,
                )?)
                .map_err(|_| crate::edge_property_index::query_size_error())?
            };
            let metadata = crate::edge_property_index::query_mul(footer.metadata.memory_size(), 4)?;
            let selection = crate::edge_property_index::query_mul(footer.physical_rows, 128)?;
            memory
                .grow(
                    query,
                    crate::edge_property_index::query_add(
                        source,
                        crate::edge_property_index::query_add(
                            metadata,
                            crate::edge_property_index::query_add(selection, 64 * 1024)?,
                        )?,
                    )?,
                )
                .map_err(GfError::from_execution_error)?;
        }
        let counts = ReadCounts::new(collect);
        let opened = inventory.open_fragment(fragment, snapshot_scratch)?;
        let source_reservation = opened.file.reservation_bytes();
        if source_reservation > limits.max_buffered_bytes {
            return Err(replay_decoder_limit(
                "property object buffers exceed memory budget",
            ));
        }
        if let Some(bytes) = replay_budget {
            admit_target_footer(opened.file.as_ref(), opened.logical_length, bytes)?;
        }
        let builder = open_counted_retained_property_builder(&opened, counts.clone())?;
        validate_fragment_schema(
            builder.schema().as_ref(),
            fragment.id,
            fragment.layout,
            kind,
            route,
        )?;
        let targeted_batch_rows = admitted_batch_rows(limits);
        let page_reservation_bytes = if replay_budget.is_some() {
            let scratch = super::parquet_budget::replay_scratch(
                limits.max_buffered_bytes.saturating_sub(source_reservation),
            );
            let admission = parquet_resource_admission(
                builder.metadata(),
                limits,
                opened.file.as_ref(),
                &counts,
                None,
                targeted_batch_rows,
                true,
                replay_decoder_limit,
                Some(&scratch),
            )?;
            // Outer authority builder, validation builder, and active reader
            // may coexist; account metadata independently from page buffers.
            admission
                .with_codec
                .saturating_add((builder.metadata().memory_size() as u64).saturating_mul(3))
        } else {
            validate_parquet_resource_admission(
                builder.metadata(),
                limits,
                opened.file.as_ref(),
                &counts,
                None,
            )?
        };
        if let (Some(query), Some(memory)) = (query, fragment_memory.as_mut()) {
            let scratch = |bytes: usize| {
                crate::edge_property_index::query_reserve(Some(query), bytes)
                    .map(|grant| Box::new(grant) as Box<dyn std::any::Any>)
            };
            let decoder = super::parquet_budget::parquet_resource_admission(
                builder.metadata(),
                limits,
                opened.file.as_ref(),
                &counts,
                None,
                targeted_batch_rows,
                true,
                corrupt,
                Some(&scratch),
            )?;
            memory
                .grow(
                    query,
                    usize::try_from(decoder.with_codec)
                        .map_err(|_| crate::edge_property_index::query_size_error())?,
                )
                .map_err(GfError::from_execution_error)?;
        }
        let page_reservation_bytes = page_reservation_bytes.saturating_add(source_reservation);
        let admission = TargetReadAdmission {
            limits,
            page_reservation_bytes,
            replay: replay_budget.is_some(),
        };
        admission.check(0, retained_bytes)?;
        if let Some(metrics) = &mut metrics {
            metrics.decoder_page_reservation_bytes = metrics
                .decoder_page_reservation_bytes
                .max(page_reservation_bytes);
            metrics.row_groups_considered = metrics.row_groups_considered.saturating_add(
                u64::try_from(builder.metadata().num_row_groups()).unwrap_or(u64::MAX),
            );
        }
        // The first targeted read of a fragment walks every key of it. The
        // bytes are authenticated again on every open, so once that walk has
        // passed, later reads of the same fragment resolve their targets from
        // row-group statistics and the UUID column alone.
        let walked = frontier
            && replay_budget.is_none()
            && fragment
                .keys_validated
                .load(std::sync::atomic::Ordering::Acquire);
        let target_rows = if walked {
            select_walked_target_rows(
                &opened,
                kind,
                &unresolved,
                &counts,
                metrics.as_mut(),
                targeted_batch_rows,
            )?
        } else {
            let rows = select_target_row_groups(
                fragment,
                &opened,
                kind,
                &unresolved,
                &counts,
                metrics.as_mut(),
                admission,
                targeted_batch_rows,
                retained_bytes,
            )?;
            if replay_budget.is_none() {
                fragment
                    .keys_validated
                    .store(true, std::sync::atomic::Ordering::Release);
            }
            TargetRowSelection {
                groups: rows.groups,
                selection: frontier.then_some(rows.selection).flatten(),
                paged: None,
            }
        };
        let validation = metrics.as_ref().map(|_| {
            let (bytes, calls, seeks) = counts.values();
            let (part_bytes, part_calls) = opened.file.physical_reads();
            (
                bytes.saturating_add(part_bytes),
                calls.saturating_add(part_calls),
                seeks,
            )
        });
        let row_groups = target_rows.groups;
        if !row_groups.is_empty() {
            if let Some(metrics) = &mut metrics {
                metrics.row_groups_selected = metrics
                    .row_groups_selected
                    .saturating_add(u64::try_from(row_groups.len()).unwrap_or(u64::MAX));
            }
            decode_target_row_groups(
                TargetDecodeOptions {
                    opened: &opened,
                    kind,
                    row_groups,
                    selection: target_rows.selection,
                    paged: target_rows.paged,
                    batch_rows: targeted_batch_rows,
                    admission,
                    query: query
                        .zip(query_memory.as_mut())
                        .map(|(query, memory)| (query, memory, initial)),
                },
                &counts,
                &mut unresolved,
                &mut found,
                &mut retained_bytes,
                metrics.as_mut(),
            )?;
        }
        let (part_read_bytes, part_read_calls) = opened.file.physical_reads();
        counts.record_physical(part_read_bytes, part_read_calls);
        let (part_bytes, part_blocks, part_calls) = opened.file.authentication();
        let authentication_bytes = opened.authentication_bytes.saturating_add(part_bytes);
        let authentication_block_equivalents = opened
            .authentication_block_equivalents
            .saturating_add(part_blocks);
        let authentication_read_calls = opened.authentication_read_calls.saturating_add(part_calls);
        crate::io_stats::record_property_fragment_read(authentication_bytes);
        if let Some(metrics) = &mut metrics {
            metrics.authentication_bytes = metrics
                .authentication_bytes
                .saturating_add(authentication_bytes);
            metrics.authentication_block_equivalents = metrics
                .authentication_block_equivalents
                .saturating_add(authentication_block_equivalents);
            metrics.authentication_read_calls = metrics
                .authentication_read_calls
                .saturating_add(authentication_read_calls);
            metrics.property_authentication_bytes = metrics
                .property_authentication_bytes
                .saturating_add(authentication_bytes);
            metrics.authenticated_snapshot_bytes = metrics
                .authenticated_snapshot_bytes
                .saturating_add(authentication_bytes);
            metrics.authenticated_snapshot_peak_bytes =
                metrics.authenticated_snapshot_peak_bytes.max(
                    fragment
                        .parts
                        .iter()
                        .map(|part| part.entry.byte_length)
                        .max()
                        .unwrap_or(0),
                );
            metrics.property_authentication_block_equivalents = metrics
                .property_authentication_block_equivalents
                .saturating_add(authentication_block_equivalents);
            metrics.property_authentication_read_calls = metrics
                .property_authentication_read_calls
                .saturating_add(authentication_read_calls);
        }
        if let Some(metrics) = &mut metrics {
            let (total_bytes, total_read_calls, range_seeks) = counts.values();
            let (validation_bytes, validation_read_calls, _) =
                validation.expect("requested target read statistics");
            metrics.fragments_considered = metrics.fragments_considered.saturating_add(1);
            metrics.physical_bytes = metrics.physical_bytes.saturating_add(total_bytes);
            metrics.validation_bytes = metrics.validation_bytes.saturating_add(validation_bytes);
            metrics.selected_value_bytes = metrics
                .selected_value_bytes
                .saturating_add(total_bytes.saturating_sub(validation_bytes));
            metrics.read_calls = metrics.read_calls.saturating_add(total_read_calls);
            metrics.validation_read_calls = metrics
                .validation_read_calls
                .saturating_add(validation_read_calls);
            metrics.selected_value_read_calls = metrics
                .selected_value_read_calls
                .saturating_add(total_read_calls.saturating_sub(validation_read_calls));
            metrics.physical_blocks = metrics
                .physical_blocks
                .saturating_add(total_read_calls.saturating_add(authentication_read_calls));
            metrics.range_seeks = metrics.range_seeks.saturating_add(range_seeks);
        }
    }
    if let Some(metrics) = &mut metrics {
        metrics.physical_bytes = metrics
            .physical_bytes
            .saturating_add(metrics.authentication_bytes);
    }
    #[cfg(test)]
    assert_eq!(
        retained_bytes,
        found.values().map(snapshot_charge).sum::<u64>()
    );
    if let Some(metrics) = &mut metrics {
        metrics.logical_rows = u64::try_from(found.len()).unwrap_or(u64::MAX);
        metrics.peak_buffered_rows = metrics.decoder_peak_rows;
    }
    Ok(TargetPropertyRows {
        rows: found,
        unresolved,
        metrics: metrics.unwrap_or_default(),
        query_memory,
    })
}

#[allow(
    clippy::too_many_arguments,
    reason = "one authenticated capability and its bounded decode accounting are explicit"
)]
fn select_target_row_groups(
    fragment: &AuthenticatedPropertyFragment,
    opened: &OpenPropertyFragment,
    kind: PropertyRouteKind,
    unresolved: &std::collections::BTreeSet<[u8; 16]>,
    counts: &ReadCounts,
    mut metrics: Option<&mut PropertyOverlayMetrics>,
    admission: TargetReadAdmission,
    targeted_batch_rows: usize,
    retained_bytes: u64,
) -> Result<TargetRowSelection, GfError> {
    let builder = open_counted_retained_property_builder(opened, counts.clone())?;
    let mut selected_groups = Vec::new();
    let mut selectors: Vec<RowSelector> = Vec::new();
    let mut prior_uuid = None;
    for index in 0..builder.metadata().num_row_groups() {
        let validation = open_counted_retained_property_builder(opened, counts.clone())?;
        // The pass checks UUID order and, for a tombstone, that no value
        // follows it. A row group the statistics show holds no tombstone needs
        // only its two key columns, whatever the width of the route.
        let validation = if super::selective_reads::group_has_no_tombstone(
            builder.metadata(),
            index,
            PROPERTY_TOMBSTONE_FIELD,
        ) {
            let keys = [kind.uuid_field(), PROPERTY_TOMBSTONE_FIELD]
                .into_iter()
                .filter_map(|name| validation.schema().index_of(name).ok())
                .collect::<Vec<_>>();
            let mask = parquet::arrow::ProjectionMask::roots(validation.parquet_schema(), keys);
            validation.with_projection(mask)
        } else {
            validation
        };
        let validation = validation
            .with_row_groups(vec![index])
            .with_batch_size(targeted_batch_rows)
            .build()
            .map_err(parquet_error)?;
        let mut selected = false;
        let mut group_selectors: Vec<RowSelector> = Vec::new();
        for batch in validation {
            let batch = batch.map_err(authenticated_arrow_error)?;
            charge_target_batch(metrics.as_deref_mut(), &batch, admission, retained_bytes)?;
            let uuids = batch
                .column_by_name(kind.uuid_field())
                .and_then(|column| column.as_any().downcast_ref::<FixedSizeBinaryArray>())
                .ok_or_else(|| corrupt("property UUID column has wrong physical type"))?;
            let tombstones = batch
                .column_by_name(PROPERTY_TOMBSTONE_FIELD)
                .map(|column| {
                    column
                        .as_any()
                        .downcast_ref::<BooleanArray>()
                        .ok_or_else(|| corrupt("property tombstone column is not boolean"))
                })
                .transpose()?;
            if tombstones.is_none() && fragment.id.generation != 0 {
                return Err(corrupt("property snapshot fragment lacks tombstone field"));
            }
            if uuids.null_count() != 0 || tombstones.is_some_and(|values| values.null_count() != 0)
            {
                return Err(corrupt("property identity columns contain null slots"));
            }
            for row in 0..batch.num_rows() {
                let uuid: [u8; 16] = uuids
                    .value(row)
                    .try_into()
                    .map_err(|_| corrupt("property UUID value has wrong width"))?;
                if prior_uuid.is_some_and(|prior| prior >= uuid) {
                    return Err(corrupt(
                        "property fragment UUIDs are not strictly sorted and unique",
                    ));
                }
                prior_uuid = Some(uuid);
                let wanted = !unresolved.is_empty() && unresolved.contains(&uuid);
                selected |= wanted;
                push_selector(&mut group_selectors, wanted);
                if tombstones.is_some_and(|values| values.value(row))
                    && batch
                        .columns()
                        .iter()
                        .skip(2)
                        .any(|column| !column.is_null(row))
                {
                    return Err(corrupt("property tombstone carries values"));
                }
            }
            if let Some(metrics) = &mut metrics {
                metrics.physical_rows = metrics
                    .physical_rows
                    .saturating_add(u64::try_from(batch.num_rows()).unwrap_or(u64::MAX));
            }
        }
        if selected {
            selected_groups.push(index);
            for selector in group_selectors {
                push_selector_run(&mut selectors, !selector.skip, selector.row_count);
            }
        }
    }
    Ok(TargetRowSelection {
        groups: selected_groups,
        selection: Some(RowSelection::from(selectors)),
        paged: None,
    })
}

/// Resolve the targets of a fragment whose keys a prior read walked: prune row
/// groups by their UUID statistics, then read the UUID column of the survivors.
fn select_walked_target_rows(
    opened: &OpenPropertyFragment,
    kind: PropertyRouteKind,
    unresolved: &std::collections::BTreeSet<[u8; 16]>,
    counts: &ReadCounts,
    metrics: Option<&mut PropertyOverlayMetrics>,
    targeted_batch_rows: usize,
) -> Result<TargetRowSelection, GfError> {
    let source = counting_chunk_reader(opened, counts.clone());
    let footer =
        ArrowReaderMetadata::load(&source, ArrowReaderOptions::new()).map_err(parquet_error)?;
    let groups = if unresolved.is_empty() {
        Vec::new()
    } else {
        super::selective_reads::RowGroupSelection::Uuids(unresolved)
            .select(footer.metadata(), kind.uuid_field())
            .unwrap_or_else(|| (0..footer.metadata().num_row_groups()).collect())
    };
    if groups.is_empty() {
        return Ok(TargetRowSelection {
            groups,
            selection: Some(RowSelection::from(Vec::new())),
            paged: None,
        });
    }
    let wanted = super::uuid_pages::wanted_row_selection(
        &source,
        &footer,
        kind.uuid_field(),
        &groups,
        unresolved,
        targeted_batch_rows,
    )?;
    if let Some(metrics) = metrics {
        metrics.physical_rows = metrics.physical_rows.saturating_add(wanted.rows_decoded);
    }
    Ok(TargetRowSelection {
        groups,
        selection: Some(wanted.selection),
        paged: wanted.paged,
    })
}

/// The row groups that hold a target, and the exact rows to decode within
/// them (relative to the concatenation of those row groups). The validation
/// pass already walked every key, so decoding can skip the other rows.
struct TargetRowSelection {
    groups: Vec<usize>,
    /// `None` decodes every row of the selected row groups.
    selection: Option<RowSelection>,
    /// The footer plus page index that produced `selection`, so the decode
    /// skips unselected pages through the offset index.
    paged: Option<ArrowReaderMetadata>,
}

fn push_selector(selectors: &mut Vec<RowSelector>, select: bool) {
    push_selector_run(selectors, select, 1);
}

fn push_selector_run(selectors: &mut Vec<RowSelector>, select: bool, count: usize) {
    match selectors.last_mut() {
        Some(last) if last.skip != select => last.row_count += count,
        _ => selectors.push(if select {
            RowSelector::select(count)
        } else {
            RowSelector::skip(count)
        }),
    }
}

struct TargetDecodeOptions<'a> {
    opened: &'a OpenPropertyFragment,
    kind: PropertyRouteKind,
    row_groups: Vec<usize>,
    selection: Option<RowSelection>,
    paged: Option<ArrowReaderMetadata>,
    batch_rows: usize,
    admission: TargetReadAdmission,
    query: Option<(&'a dyn ReadAdmission, &'a mut ReadGrant, usize)>,
}

fn decode_target_row_groups(
    mut options: TargetDecodeOptions<'_>,
    counts: &ReadCounts,
    unresolved: &mut std::collections::BTreeSet<[u8; 16]>,
    found: &mut BTreeMap<[u8; 16], PropertySnapshotRow>,
    retained_bytes: &mut u64,
    mut metrics: Option<&mut PropertyOverlayMetrics>,
) -> Result<(), GfError> {
    let builder = match options.paged {
        Some(paged) => ParquetRecordBatchReaderBuilder::new_with_metadata(
            counting_chunk_reader(options.opened, counts.clone()),
            paged,
        ),
        None => open_counted_retained_property_builder(options.opened, counts.clone())?,
    }
    .with_row_groups(options.row_groups);
    let builder = match options.selection {
        Some(selection) => builder.with_row_selection(selection),
        None => builder,
    };
    let reader = builder
        .with_batch_size(options.batch_rows)
        .build()
        .map_err(parquet_error)?;
    for batch in reader {
        let batch = batch.map_err(authenticated_arrow_error)?;
        charge_target_batch(
            metrics.as_deref_mut(),
            &batch,
            options.admission,
            *retained_bytes,
        )?;
        if let Some((query, memory, _)) = options.query.as_mut() {
            memory
                .grow(
                    *query,
                    crate::property_scan_memory::decoded_rows(&batch, options.kind.uuid_field())?,
                )
                .map_err(GfError::from_execution_error)?;
        }
        let decoded = decode_snapshot_batch(&batch, options.kind.uuid_field())?;
        if decoded
            .iter()
            .any(|row| snapshot_charge(row) > options.admission.limits.max_row_bytes)
        {
            return Err(options
                .admission
                .error("property snapshot row exceeds byte limit"));
        }
        let decoded_bytes = decoded.iter().map(snapshot_charge).sum::<u64>();
        options.admission.check(
            batch.get_array_memory_size() as u64,
            decoded_bytes.checked_add(*retained_bytes).ok_or_else(|| {
                options
                    .admission
                    .error("property target memory charge overflow")
            })?,
        )?;
        if let Some(metrics) = &mut metrics {
            metrics.decoder_peak_bytes = metrics.decoder_peak_bytes.max(decoded_bytes);
        }
        for row in decoded {
            if let Some(metrics) = &mut metrics {
                metrics.physical_rows = metrics.physical_rows.saturating_add(1);
            }
            if unresolved.remove(&row.uuid) {
                if row.tombstone {
                    if let Some(metrics) = &mut metrics {
                        metrics.tombstones = metrics.tombstones.saturating_add(1);
                    }
                } else {
                    // Unresolved UUIDs are removed once, so each retained live
                    // snapshot contributes exactly once across all fragments.
                    *retained_bytes = retained_bytes
                        .checked_add(snapshot_charge(&row))
                        .ok_or_else(|| {
                            options
                                .admission
                                .error("property target memory charge overflow")
                        })?;
                    found.insert(row.uuid, row);
                }
            }
        }
        if let Some((_, memory, base)) = options.query.as_mut() {
            // Builders and source Arrow batches retain their separate fragment
            // authority. Transfer only the actual newest snapshot heaps; this
            // never grows credit after allocation or charges old fragments twice.
            let retained = found.values().try_fold(*base, |bytes, row| {
                crate::edge_property_index::query_add(
                    bytes,
                    // The decoder inserts non-NULL values and removes only
                    // the tombstone key. Older wider schemas never change a
                    // previously resolved row's own map allocation.
                    crate::property_scan_memory::retained_decoded_row(
                        row,
                        crate::edge_property_index::query_add(row.values.len(), 1)?,
                    )?,
                )
            })?;
            memory
                .shrink_to(retained)
                .map_err(GfError::from_execution_error)?;
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests;
