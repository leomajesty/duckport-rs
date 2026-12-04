//! Arrow results → JSON. Two shapes:
//! - `display_rows`: row-major strings for the detail table (exact values, long
//!   text cut short);
//! - `numeric_columns`: column-major numbers for charts (`t` as epoch ms).

use std::sync::Arc;

use arrow::array::{Array, ArrayRef, Float64Array, Int64Array};
use arrow::compute::cast;
use arrow::datatypes::DataType;
use arrow::util::display::{ArrayFormatter, FormatOptions};
use arrow_array::RecordBatch;
use serde_json::Value;

/// Longest text cell sent to the browser.
pub const MAX_CELL_CHARS: usize = 300;

pub fn column_names(batches: &[RecordBatch]) -> Vec<String> {
    batches
        .first()
        .map(|b| b.schema().fields().iter().map(|f| f.name().clone()).collect())
        .unwrap_or_default()
}

/// Rows as arrays of strings (`null` for SQL NULL), at most `limit` rows.
/// Timestamps as `2025-12-01 00:00:00`, with a fraction only when there is one.
fn display_options() -> FormatOptions<'static> {
    FormatOptions::default()
        .with_timestamp_format(Some("%Y-%m-%d %H:%M:%S%.f"))
        .with_timestamp_tz_format(Some("%Y-%m-%d %H:%M:%S%.f%:z"))
}

pub fn display_rows(batches: &[RecordBatch], limit: usize) -> Result<Vec<Vec<Value>>, String> {
    let opts = display_options();
    let mut out = Vec::new();
    for batch in batches {
        let formatters = batch
            .columns()
            .iter()
            .map(|c| ArrayFormatter::try_new(c.as_ref(), &opts))
            .collect::<Result<Vec<_>, _>>()
            .map_err(|e| e.to_string())?;
        for row in 0..batch.num_rows() {
            if out.len() >= limit {
                return Ok(out);
            }
            let mut cells = Vec::with_capacity(formatters.len());
            for (i, f) in formatters.iter().enumerate() {
                if batch.column(i).is_null(row) {
                    cells.push(Value::Null);
                } else {
                    cells.push(Value::String(truncate(f.value(row).to_string())));
                }
            }
            out.push(cells);
        }
    }
    Ok(out)
}

fn truncate(s: String) -> String {
    if s.chars().count() <= MAX_CELL_CHARS {
        s
    } else {
        let mut t: String = s.chars().take(MAX_CELL_CHARS).collect();
        t.push('…');
        t
    }
}

/// One column across all batches, as f64 (NULL → None).
pub fn f64_column(batches: &[RecordBatch], name: &str) -> Result<Vec<Option<f64>>, String> {
    let mut out = Vec::new();
    for b in batches {
        let Some(col) = b.column_by_name(name) else {
            return Err(format!("结果里没有列 {name}"));
        };
        let arr: ArrayRef = cast(col, &DataType::Float64).map_err(|e| e.to_string())?;
        let arr = arr
            .as_any()
            .downcast_ref::<Float64Array>()
            .ok_or("cast to f64 failed")?;
        out.extend(arr.iter());
    }
    Ok(out)
}

/// One column across all batches, as i64 (epoch ms columns).
pub fn i64_column(batches: &[RecordBatch], name: &str) -> Result<Vec<Option<i64>>, String> {
    let mut out = Vec::new();
    for b in batches {
        let Some(col) = b.column_by_name(name) else {
            return Err(format!("结果里没有列 {name}"));
        };
        let arr: ArrayRef = cast(col, &DataType::Int64).map_err(|e| e.to_string())?;
        let arr = arr
            .as_any()
            .downcast_ref::<Int64Array>()
            .ok_or("cast to i64 failed")?;
        out.extend(arr.iter());
    }
    Ok(out)
}

/// One column across all batches, as strings.
pub fn str_column(batches: &[RecordBatch], name: &str) -> Result<Vec<Option<String>>, String> {
    let opts = FormatOptions::default();
    let mut out = Vec::new();
    for b in batches {
        let Some(col) = b.column_by_name(name) else {
            return Err(format!("结果里没有列 {name}"));
        };
        let col: &Arc<dyn Array> = col;
        let f = ArrayFormatter::try_new(col.as_ref(), &opts).map_err(|e| e.to_string())?;
        for i in 0..col.len() {
            out.push(if col.is_null(i) {
                None
            } else {
                Some(f.value(i).to_string())
            });
        }
    }
    Ok(out)
}

/// Pivot long (t, s, v) rows into one x axis and one value array per symbol,
/// aligned (missing → None). `symbols` fixes the series order.
pub fn pivot_series(
    t: &[Option<i64>],
    s: Option<&[Option<String>]>,
    v: &[Option<f64>],
    symbols: &[String],
) -> (Vec<i64>, Vec<Vec<Option<f64>>>) {
    use std::collections::BTreeMap;
    let n = if s.is_some() { symbols.len().max(1) } else { 1 };
    let mut by_t: BTreeMap<i64, Vec<Option<f64>>> = BTreeMap::new();
    for i in 0..t.len() {
        let Some(ts) = t[i] else { continue };
        let idx = match s {
            Some(s) => match s[i].as_deref().and_then(|x| symbols.iter().position(|y| y == x)) {
                Some(k) => k,
                None => continue,
            },
            None => 0,
        };
        by_t.entry(ts).or_insert_with(|| vec![None; n])[idx] = v[i];
    }
    let xs: Vec<i64> = by_t.keys().copied().collect();
    let mut ys = vec![Vec::with_capacity(xs.len()); n];
    for row in by_t.values() {
        for (k, val) in row.iter().enumerate() {
            ys[k].push(*val);
        }
    }
    (xs, ys)
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::array::{Float64Array, Int64Array, StringArray, TimestampMicrosecondArray};
    use arrow::datatypes::{Field, Schema, TimeUnit};

    fn batch() -> RecordBatch {
        let schema = Arc::new(Schema::new(vec![
            Field::new("t", DataType::Timestamp(TimeUnit::Microsecond, None), true),
            Field::new("s", DataType::Utf8, true),
            Field::new("v", DataType::Float64, true),
            Field::new("n", DataType::Int64, true),
        ]));
        RecordBatch::try_new(
            schema,
            vec![
                Arc::new(TimestampMicrosecondArray::from(vec![Some(1_764_547_200_000_000), None])),
                Arc::new(StringArray::from(vec![Some("x".repeat(400)), Some("ok".to_string())])),
                Arc::new(Float64Array::from(vec![Some(1.5), None])),
                Arc::new(Int64Array::from(vec![Some(9_007_199_254_740_993), Some(2)])),
            ],
        )
        .unwrap()
    }

    #[test]
    fn display_keeps_exact_values_and_cuts_text() {
        let rows = display_rows(&[batch()], 10).unwrap();
        assert_eq!(rows.len(), 2);
        assert_eq!(rows[0][0], Value::String("2025-12-01 00:00:00".into()));
        assert_eq!(rows[0][1].as_str().unwrap().chars().count(), MAX_CELL_CHARS + 1);
        assert_eq!(rows[0][3], Value::String("9007199254740993".into()));
        assert_eq!(rows[1][0], Value::Null);
        assert_eq!(rows[1][2], Value::Null);
        assert_eq!(display_rows(&[batch()], 1).unwrap().len(), 1);
    }

    #[test]
    fn numeric_columns() {
        assert_eq!(f64_column(&[batch()], "v").unwrap(), vec![Some(1.5), None]);
        assert_eq!(i64_column(&[batch()], "n").unwrap()[1], Some(2));
        assert!(f64_column(&[batch()], "zz").is_err());
    }

    #[test]
    fn pivot_aligns_symbols() {
        let t = vec![Some(1), Some(1), Some(2), Some(3)];
        let s = vec![Some("A".to_string()), Some("B".to_string()), Some("B".to_string()), Some("C".to_string())];
        let v = vec![Some(1.0), Some(2.0), Some(3.0), Some(9.0)];
        let (xs, ys) = pivot_series(&t, Some(&s), &v, &["A".into(), "B".into()]);
        assert_eq!(xs, vec![1, 2]);
        assert_eq!(ys[0], vec![Some(1.0), None]);
        assert_eq!(ys[1], vec![Some(2.0), Some(3.0)]);
        let (xs, ys) = pivot_series(&t[..1], None, &v[..1], &[]);
        assert_eq!((xs, ys.len()), (vec![1], 1));
    }
}
