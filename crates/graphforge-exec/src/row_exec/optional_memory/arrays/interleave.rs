//! Arrow 60.2 `interleave` envelopes: one output window gathered from the
//! collected inner batches, never from a concatenated copy of them (#2425).
use arrow::array::{Array, ArrayData, AsArray, ListLikeArray};
use arrow::datatypes::DataType;
use datafusion::common::Result;

use super::{NODE_BYTES, add, mul, offset_limit, refused};

/// One (source, row) selection, visited in order without materializing it.
type Visit<'a> = dyn Fn(&mut dyn FnMut(usize, usize) -> Result<()>) -> Result<()> + 'a;

/// Array nodes in one value of `data_type`: itself and every nested child.
fn nodes(data_type: &DataType) -> Result<usize> {
    match data_type {
        DataType::Struct(fields) => fields
            .iter()
            .try_fold(1, |n, field| add(n, nodes(field.data_type())?)),
        DataType::List(field) | DataType::LargeList(field) | DataType::FixedSizeList(field, _) => {
            add(1, nodes(field.data_type())?)
        }
        _ => Ok(1),
    }
}

/// Per-source handles of every recursive node: the kernel's downcast vectors,
/// child source vectors and, for the MutableArrayData fallback, one cloned
/// ArrayData each. The caller admits these before computing [`bytes`], whose
/// own walk creates the same vectors.
pub(in crate::row_exec::optional_memory) fn handles(
    data_type: &DataType,
    sources: usize,
) -> Result<usize> {
    mul(
        nodes(data_type)?,
        mul(sources, add(std::mem::size_of::<ArrayData>(), 64)?)?,
    )
}

/// Every buffer `interleave` allocates for `indices`, sized from the selected
/// rows themselves. Each node also gets its output validity and NODE_BYTES for
/// headers and alignment tails. List children also count the (source, row)
/// vector the kernel collects for a non-primitive child and the zeroed child
/// validity of the primitive path, so either child path is covered.
pub(in crate::row_exec::optional_memory) fn bytes(
    sources: &[&dyn Array],
    indices: &[(usize, usize)],
) -> Result<usize> {
    if let Some(&(source, row)) = indices
        .iter()
        .find(|&&(source, row)| sources.get(source).is_none_or(|array| row >= array.len()))
    {
        return Err(refused(format!(
            "interleave index ({source}, {row}) is out of range"
        )));
    }
    let visit = |f: &mut dyn FnMut(usize, usize) -> Result<()>| {
        indices.iter().try_for_each(|&(source, row)| f(source, row))
    };
    node(sources, indices.len(), &visit)
}

fn node(sources: &[&dyn Array], rows: usize, visit: &Visit<'_>) -> Result<usize> {
    let first = sources
        .first()
        .ok_or_else(|| refused("interleave requires a source"))?;
    if rows == 0 {
        // `new_empty_array`: typed metadata and no data-scaled payload, but one
        // node with its small buffers for itself and every nested child.
        return mul(NODE_BYTES, nodes(first.data_type())?);
    }
    let values = match first.data_type() {
        DataType::Null => 0,
        DataType::Boolean => rows.div_ceil(8),
        DataType::Utf8 => {
            let offsets: Vec<_> = sources
                .iter()
                .map(|array| array.as_string::<i32>().value_offsets())
                .collect();
            byte_values(&offsets, rows, 4, visit)?
        }
        DataType::LargeUtf8 => {
            let offsets: Vec<_> = sources
                .iter()
                .map(|array| array.as_string::<i64>().value_offsets())
                .collect();
            byte_values(&offsets, rows, 8, visit)?
        }
        DataType::Binary => {
            let offsets: Vec<_> = sources
                .iter()
                .map(|array| array.as_binary::<i32>().value_offsets())
                .collect();
            byte_values(&offsets, rows, 4, visit)?
        }
        DataType::LargeBinary => {
            let offsets: Vec<_> = sources
                .iter()
                .map(|array| array.as_binary::<i64>().value_offsets())
                .collect();
            byte_values(&offsets, rows, 8, visit)?
        }
        // The MutableArrayData fallback preallocates rows*width and its
        // validity. Charge two copies of both, as its builder and the frozen
        // array briefly coexist.
        DataType::FixedSizeBinary(width) => mul(
            add(
                mul(
                    rows,
                    usize::try_from(*width).map_err(|_| refused("negative binary width"))?,
                )?,
                rows.div_ceil(8),
            )?,
            2,
        )?,
        DataType::Struct(fields) => {
            let mut total = 0;
            for column in 0..fields.len() {
                let children: Vec<_> = sources
                    .iter()
                    .map(|array| array.as_struct().column(column).as_ref())
                    .collect();
                total = add(total, node(&children, rows, visit)?)?;
            }
            total
        }
        DataType::List(_) => {
            let lists: Vec<_> = sources.iter().map(|array| array.as_list::<i32>()).collect();
            add(mul(add(rows, 1)?, 4)?, list(&lists, 4, visit)?)?
        }
        DataType::LargeList(_) => {
            let lists: Vec<_> = sources.iter().map(|array| array.as_list::<i64>()).collect();
            add(mul(add(rows, 1)?, 8)?, list(&lists, 8, visit)?)?
        }
        DataType::FixedSizeList(_, _) => {
            let lists: Vec<_> = sources
                .iter()
                .map(|array| array.as_fixed_size_list())
                .collect();
            list(&lists, 0, visit)?
        }
        data_type => mul(
            rows,
            data_type
                .primitive_width()
                .ok_or_else(|| refused(format!("cannot bound Arrow interleave for {data_type}")))?,
        )?,
    };
    add(add(values, rows.div_ceil(8))?, NODE_BYTES)
}

/// `interleave_bytes` reserves exact offsets and the exact selected payload.
fn byte_values<O: arrow::array::OffsetSizeTrait>(
    offsets: &[&[O]],
    rows: usize,
    width: usize,
    visit: &Visit<'_>,
) -> Result<usize> {
    let mut payload = 0;
    visit(&mut |source, row| {
        let span = super::offset_span(&offsets[source][row..row + 2])?;
        payload = add(payload, span)?;
        Ok(())
    })?;
    offset_limit(payload, width)?;
    add(mul(add(rows, 1)?, width)?, payload)
}

/// The child rows of every selected list, then the child kernel over them.
/// `width` is the offset width that limits a variable list's child count.
fn list<L: ListLikeArray>(lists: &[&L], width: usize, visit: &Visit<'_>) -> Result<usize> {
    let mut children = 0;
    visit(&mut |source, row| {
        children = add(children, lists[source].element_range(row).len())?;
        Ok(())
    })?;
    if width != 0 {
        offset_limit(children, width)?;
    }
    let child_sources: Vec<&dyn Array> = lists.iter().map(|list| list.values().as_ref()).collect();
    let child_visit = |f: &mut dyn FnMut(usize, usize) -> Result<()>| {
        visit(&mut |source, row| {
            lists[source]
                .element_range(row)
                .try_for_each(|child| f(source, child))
        })
    };
    add(
        add(
            mul(children, std::mem::size_of::<(usize, usize)>())?,
            children.div_ceil(8),
        )?,
        node(&child_sources, children, &child_visit)?,
    )
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use arrow::array::{
        Array, ArrayRef, BooleanArray, FixedSizeBinaryArray, FixedSizeListArray, Int64Array,
        LargeBinaryArray, LargeListArray, ListArray, NullArray, StringArray, StructArray,
        UInt64Array, new_null_array,
    };
    use arrow::buffer::OffsetBuffer;
    use arrow::datatypes::{DataType, Field, UInt64Type};

    fn text(rows: usize) -> StringArray {
        StringArray::from_iter((0..rows).map(|row| (row % 4 != 0).then(|| "t".repeat(row % 37))))
    }

    fn arrays(rows: usize) -> Vec<ArrayRef> {
        let ids = Arc::new(UInt64Array::from_iter_values(0..rows as u64)) as ArrayRef;
        let structs = StructArray::from(vec![
            (Arc::new(Field::new("id", DataType::UInt64, false)), ids),
            (
                Arc::new(Field::new("text", DataType::Utf8, true)),
                Arc::new(text(rows)) as ArrayRef,
            ),
        ]);
        let lengths = || (0..rows).map(|row| row % 5);
        let children: usize = lengths().sum();
        let child_structs = StructArray::from(vec![
            (
                Arc::new(Field::new("id", DataType::UInt64, false)),
                Arc::new(UInt64Array::from_iter_values(0..children as u64)) as ArrayRef,
            ),
            (
                Arc::new(Field::new("text", DataType::Utf8, true)),
                Arc::new(text(children)) as ArrayRef,
            ),
        ]);
        vec![
            Arc::new(Int64Array::from_iter(
                (0..rows).map(|row| (row % 7 != 0).then_some(row as i64)),
            )),
            Arc::new(BooleanArray::from_iter(
                (0..rows).map(|row| (row % 3 != 0).then_some(row % 2 == 0)),
            )),
            Arc::new(text(rows)),
            Arc::new(LargeBinaryArray::from_iter_values(
                (0..rows).map(|row| vec![1_u8; row % 29]),
            )),
            Arc::new(
                FixedSizeBinaryArray::try_from_iter((0..rows).map(|row| [row as u8; 16])).unwrap(),
            ),
            Arc::new(NullArray::new(rows)),
            Arc::new(structs),
            Arc::new(ListArray::from_iter_primitive::<UInt64Type, _, _>(
                (0..rows).map(|row| (row % 6 != 0).then(|| (0..row % 5).map(|v| Some(v as u64)))),
            )),
            Arc::new(ListArray::new(
                Arc::new(Field::new_list_field(
                    child_structs.data_type().clone(),
                    false,
                )),
                OffsetBuffer::from_lengths(lengths()),
                Arc::new(child_structs),
                None,
            )),
            Arc::new(LargeListArray::new(
                Arc::new(Field::new_list_field(DataType::Utf8, true)),
                OffsetBuffer::from_lengths(lengths()),
                Arc::new(text(children)),
                None,
            )),
            Arc::new(FixedSizeListArray::from_iter_primitive::<UInt64Type, _, _>(
                (0..rows).map(|row| (row % 4 != 0).then(|| [Some(row as u64); 3])),
                3,
            )),
        ]
    }

    /// Sliced batches of one column plus the null row, as the join holds them.
    #[test]
    fn interleave_envelope_covers_every_admitted_type() {
        for array in arrays(96) {
            let sources = [
                array.slice(0, 40),
                array.slice(40, 0),
                array.slice(40, 13),
                array.slice(53, 43),
                new_null_array(array.data_type(), 1),
            ];
            let refs: Vec<&dyn Array> = sources.iter().map(AsRef::as_ref).collect();
            let pairs: Vec<_> = (0..300)
                .map(|step| match step % 5 {
                    0 => (0, step * 7 % 40),
                    1 => (2, step % 13),
                    2 => (3, step * 11 % 43),
                    3 => (4, 0),
                    _ => (3, 42),
                })
                .collect();
            for window in [&pairs[..0], &pairs[..1], &pairs[..]] {
                let output = arrow::compute::interleave(&refs, window).unwrap();
                let charged = super::bytes(&refs, window).unwrap();
                assert!(
                    charged >= output.get_array_memory_size(),
                    "{}: charged {charged} below {}",
                    array.data_type(),
                    output.get_array_memory_size()
                );
            }
            assert!(super::bytes(&refs, &[(1, 0)]).is_err(), "empty source row");
            assert!(super::bytes(&refs, &[(5, 0)]).is_err(), "missing source");
        }
    }

    /// A wide struct, directly and as the child of lists the window selects
    /// only empty ones of: an empty result still builds every child node.
    #[test]
    fn interleave_envelope_covers_empty_wide_and_nested_children() {
        let fields: Vec<(Arc<Field>, ArrayRef)> = (0..48)
            .map(|field| {
                (
                    Arc::new(Field::new(format!("f{field}"), DataType::Utf8, true)),
                    Arc::new(text(8)) as ArrayRef,
                )
            })
            .collect();
        let wide = StructArray::from(fields);
        let lists = ListArray::new(
            Arc::new(Field::new_list_field(wide.data_type().clone(), false)),
            OffsetBuffer::from_lengths([0, 8, 0]),
            Arc::new(wide.clone()),
            None,
        );
        for array in [Arc::new(wide) as ArrayRef, Arc::new(lists) as ArrayRef] {
            let sources = [array.clone(), new_null_array(array.data_type(), 1)];
            let refs: Vec<&dyn Array> = sources.iter().map(AsRef::as_ref).collect();
            for window in [&[][..], &[(0, 0), (0, 2)][..]] {
                let output = arrow::compute::interleave(&refs, window).unwrap();
                let charged = super::bytes(&refs, window).unwrap();
                assert!(
                    charged >= output.get_array_memory_size(),
                    "{}: {} rows charged {charged} below {}",
                    array.data_type(),
                    window.len(),
                    output.get_array_memory_size()
                );
            }
        }
    }
}
