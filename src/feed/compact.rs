//! Shared, immutable COMPACT rows and their typed field positions.

use std::sync::{Arc, OnceLock};

use serde_json::Value;

use super::{FeedEvent, event::RowValues};

// Limit the extra data retained by one event to a small page of scalar values.
const PAGE_BYTES: usize = 4 * 1024;

pub(crate) struct CompactLayout {
    event_type: String,
    names: Vec<String>,
    columns: OnceLock<Box<[usize]>>,
}

struct Page {
    layout: Arc<CompactLayout>,
    values: Vec<Value>,
    prefix: usize,
}

#[derive(Clone)]
pub(super) struct CompactRow(Storage);

#[derive(Clone)]
enum Storage {
    Single {
        layout: Arc<CompactLayout>,
        values: Vec<Value>,
    },
    Shared {
        page: Arc<Page>,
        start: usize,
    },
}

impl CompactLayout {
    pub(super) fn new(event_type: String, names: Vec<String>) -> Self {
        Self {
            event_type,
            names,
            columns: OnceLock::new(),
        }
    }

    pub(super) fn width(&self) -> usize {
        self.names.len()
    }

    pub(super) fn append_rows(self: &Arc<Self>, mut values: &[Value], events: &mut Vec<FeedEvent>) {
        let width = self.width();
        while !values.is_empty() {
            let len = page_len(values, width);
            let (chunk, remaining) = values.split_at(len);
            values = remaining;
            if len == width {
                events.push(FeedEvent::compact(CompactRow(Storage::Single {
                    layout: self.clone(),
                    values: chunk.to_vec(),
                })));
                continue;
            }
            let prefix = common_strings(chunk, width);
            let stride = width - prefix;
            let count = len / width;
            let mut packed = Vec::with_capacity(prefix + count * stride);
            packed.extend_from_slice(&chunk[..prefix]);
            for row in chunk.chunks_exact(width) {
                packed.extend_from_slice(&row[prefix..]);
            }
            let page = Arc::new(Page {
                layout: self.clone(),
                values: packed,
                prefix,
            });
            for i in 0..count {
                events.push(FeedEvent::compact(CompactRow(Storage::Shared {
                    page: page.clone(),
                    start: prefix + i * stride,
                })));
            }
        }
    }
}

// Usually eventType and sometimes eventSymbol repeat. Compare the actual wire strings.
fn common_strings(values: &[Value], width: usize) -> usize {
    let mut prefix = values[..width].iter().take_while(|v| v.is_string()).count();
    for row in values[width..].chunks_exact(width) {
        prefix = row[..prefix]
            .iter()
            .zip(values)
            .take_while(|(a, b)| a == b)
            .count();
        if prefix == 0 {
            break;
        }
    }
    prefix
}

// Nested and oversized rows stay independent. A retained row cannot pin a large frame.
fn page_len(values: &[Value], width: usize) -> usize {
    if values.len() == width {
        return width;
    }
    let mut remaining = PAGE_BYTES;
    let mut len = 0;
    'rows: for row in values.chunks_exact(width) {
        let Some(space) = remaining.checked_sub(size_of_val(row)) else {
            break;
        };
        remaining = space;
        for value in row {
            match value {
                Value::Object(_) | Value::Array(_) => break 'rows,
                Value::String(s) => {
                    let Some(space) = remaining.checked_sub(s.len()) else {
                        break 'rows;
                    };
                    remaining = space;
                }
                _ => {}
            }
        }
        len += width;
    }
    len.max(width)
}

impl CompactRow {
    fn view(&self) -> (&CompactLayout, RowValues<'_>) {
        match &self.0 {
            Storage::Single { layout, values } => (
                layout,
                RowValues {
                    prefix: &[],
                    row: values,
                },
            ),
            Storage::Shared { page, start } => {
                let stride = page.layout.width() - page.prefix;
                let values = RowValues {
                    prefix: &page.values[..page.prefix],
                    row: &page.values[*start..*start + stride],
                };
                (&page.layout, values)
            }
        }
    }

    pub(super) fn parts(&self) -> (&str, &[String], RowValues<'_>) {
        let (layout, values) = self.view();
        (&layout.event_type, &layout.names, values)
    }

    /// Called after checking the wire type. Each type has exactly one typed decoder.
    #[inline]
    pub(super) fn typed_values<const N: usize>(
        &self,
        fields: &[&str; N],
    ) -> Option<[Option<&Value>; N]> {
        let (layout, values) = self.view();
        let columns = layout.columns.get_or_init(|| {
            fields
                .iter()
                .map(|field| {
                    layout
                        .names
                        .iter()
                        .position(|name| name == field)
                        .unwrap_or(usize::MAX)
                })
                .collect()
        });
        let columns = columns.first_chunk::<N>()?;
        Some(columns.map(|column| values.get(column)))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn shared_pages_bound_retention_even_with_large_or_nested_values() {
        let oversized = "x".repeat(PAGE_BYTES);
        for value in [json!(oversized), json!([1, 2]), json!({"nested":true})] {
            let cells = [json!(1), json!(2), value, json!(3), json!(4)];
            assert_eq!(page_len(&cells, 1), 2);
            assert_eq!(page_len(&cells[2..], 1), 1);
        }
        let cells = vec![Value::Null; PAGE_BYTES / size_of::<Value>() + 1];
        assert_eq!(page_len(&cells, 1), cells.len() - 1);
    }
}
