//! What the viewer knows about each table in the `data` schema.
//!
//! Built from `duckdb_tables()`, `duckdb_columns()`, `data.table_specs` and
//! `data.watermark`, so tables of new plugins show up without code changes.
//! Table and column names that reach SQL always come from here, never from the
//! request.

use std::collections::HashMap;

use serde::Serialize;

#[derive(Debug, Clone, Serialize)]
pub struct Column {
    pub name: String,
    #[serde(rename = "type")]
    pub ty: String,
}

#[derive(Debug, Clone, Serialize)]
pub struct Table {
    pub name: String,
    pub est_rows: i64,
    pub columns: Vec<Column>,
    /// From `table_specs.time_column`, else the first TIMESTAMP column with a
    /// conventional name.
    pub time_column: Option<String>,
    /// From `table_specs.period_seconds`.
    pub period_seconds: Option<i64>,
    pub writer: Option<String>,
    pub writer_version: Option<String>,
    pub has_symbol: bool,
    /// open/high/low/close all numeric: the K-line chart applies.
    pub ohlc: bool,
    pub volume_column: Option<String>,
    pub numeric_columns: Vec<String>,
    /// From `data.watermark`, epoch milliseconds.
    pub watermark_ms: Option<i64>,
}

/// Raw inputs, one struct per source query.
pub struct ColumnRow {
    pub table: String,
    pub name: String,
    pub ty: String,
}

#[derive(Default, Clone)]
pub struct SpecRow {
    pub time_column: Option<String>,
    pub period_seconds: Option<i64>,
    pub writer: Option<String>,
    pub writer_version: Option<String>,
}

pub fn is_numeric_type(ty: &str) -> bool {
    let t = ty.to_ascii_uppercase();
    matches!(
        t.as_str(),
        "TINYINT" | "SMALLINT" | "INTEGER" | "BIGINT" | "HUGEINT" | "UTINYINT" | "USMALLINT"
            | "UINTEGER" | "UBIGINT" | "UHUGEINT" | "FLOAT" | "DOUBLE" | "REAL"
    ) || t.starts_with("DECIMAL")
}

pub fn is_time_type(ty: &str) -> bool {
    let t = ty.to_ascii_uppercase();
    t.starts_with("TIMESTAMP") || t == "DATE"
}

const TIME_NAMES: &[&str] = &["open_time", "time", "ts", "timestamp", "datetime", "date"];

pub fn build_table(
    name: &str,
    est_rows: i64,
    columns: Vec<Column>,
    spec: Option<&SpecRow>,
    watermark_ms: Option<i64>,
) -> Table {
    let col = |n: &str| columns.iter().find(|c| c.name == n);
    let numeric = |n: &str| col(n).map(|c| is_numeric_type(&c.ty)).unwrap_or(false);

    let time_column = spec
        .and_then(|s| s.time_column.clone())
        .filter(|t| col(t).map(|c| is_time_type(&c.ty)).unwrap_or(false))
        .or_else(|| {
            TIME_NAMES
                .iter()
                .find(|n| col(n).map(|c| is_time_type(&c.ty)).unwrap_or(false))
                .map(|n| n.to_string())
        });
    let has_symbol = col("symbol").is_some();
    let ohlc = ["open", "high", "low", "close"].iter().all(|n| numeric(n));
    let volume_column = ["volume", "quote_volume"]
        .iter()
        .find(|n| numeric(n))
        .map(|n| n.to_string());
    let numeric_columns = columns
        .iter()
        .filter(|c| is_numeric_type(&c.ty))
        .map(|c| c.name.clone())
        .collect();

    Table {
        name: name.to_string(),
        est_rows,
        time_column,
        period_seconds: spec.and_then(|s| s.period_seconds).filter(|p| *p > 0),
        writer: spec.and_then(|s| s.writer.clone()),
        writer_version: spec.and_then(|s| s.writer_version.clone()),
        has_symbol,
        ohlc,
        volume_column,
        numeric_columns,
        watermark_ms,
        columns,
    }
}

pub fn group_columns(rows: Vec<ColumnRow>) -> HashMap<String, Vec<Column>> {
    let mut out: HashMap<String, Vec<Column>> = HashMap::new();
    for r in rows {
        out.entry(r.table).or_default().push(Column {
            name: r.name,
            ty: r.ty,
        });
    }
    out
}

impl Table {
    pub fn column(&self, name: &str) -> Option<&Column> {
        self.columns.iter().find(|c| c.name == name)
    }

    /// Big tables must be read with a bounded time window (and the window is
    /// tighter without a symbol filter).
    pub fn is_big(&self) -> bool {
        self.est_rows > 5_000_000
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn cols(spec: &[(&str, &str)]) -> Vec<Column> {
        spec.iter()
            .map(|(n, t)| Column {
                name: n.to_string(),
                ty: t.to_string(),
            })
            .collect()
    }

    #[test]
    fn kline_table_is_detected() {
        let t = build_table(
            "usdt_perp_1m",
            900_000_000,
            cols(&[
                ("open_time", "TIMESTAMP"),
                ("symbol", "VARCHAR"),
                ("open", "DOUBLE"),
                ("high", "DOUBLE"),
                ("low", "DOUBLE"),
                ("close", "DOUBLE"),
                ("volume", "DOUBLE"),
                ("trade_num", "INTEGER"),
            ]),
            Some(&SpecRow {
                time_column: Some("open_time".into()),
                period_seconds: Some(60),
                ..Default::default()
            }),
            None,
        );
        assert!(t.ohlc && t.has_symbol && t.is_big());
        assert_eq!(t.time_column.as_deref(), Some("open_time"));
        assert_eq!(t.volume_column.as_deref(), Some("volume"));
        assert_eq!(t.period_seconds, Some(60));
        assert_eq!(t.numeric_columns.len(), 6);
    }

    #[test]
    fn spec_time_column_must_exist_and_be_a_time() {
        let c = cols(&[("funding_time", "TIMESTAMP"), ("rate", "DECIMAL(38,18)")]);
        let bad = SpecRow {
            time_column: Some("nope".into()),
            ..Default::default()
        };
        assert_eq!(build_table("t", 1, c.clone(), Some(&bad), None).time_column, None);
        let good = SpecRow {
            time_column: Some("funding_time".into()),
            ..Default::default()
        };
        let t = build_table("t", 1, c, Some(&good), None);
        assert_eq!(t.time_column.as_deref(), Some("funding_time"));
        assert!(!t.ohlc);
        assert_eq!(t.numeric_columns, vec!["rate".to_string()]);
    }

    #[test]
    fn fallback_time_column_by_name() {
        let t = build_table("t", 1, cols(&[("x", "VARCHAR"), ("ts", "TIMESTAMP WITH TIME ZONE")]), None, None);
        assert_eq!(t.time_column.as_deref(), Some("ts"));
        let t = build_table("t", 1, cols(&[("created", "TIMESTAMP")]), None, None);
        assert_eq!(t.time_column, None);
    }
}
