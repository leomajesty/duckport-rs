//! SQL templates. Every statement the viewer sends is built here: table and column
//! names come from the catalog (quoted as identifiers), symbols and times are
//! escaped literals (the server has no bind parameters), and every statement is
//! bounded by a time window and/or LIMIT.

use chrono::DateTime;

use crate::catalog::Table;

pub const SCHEMA: &str = "data";
/// Most chart points one request may return.
pub const MAX_POINTS: usize = 5000;
/// Most detail rows one request may return.
pub const MAX_ROWS: usize = 2000;

/// Candidate bar widths in seconds; the table's own period is always a candidate too.
const LADDER: &[i64] = &[60, 300, 900, 1800, 3600, 14_400, 86_400, 604_800];

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Range {
    pub from_ms: i64,
    pub to_ms: i64,
}

impl Range {
    pub fn span_ms(&self) -> i64 {
        (self.to_ms - self.from_ms).max(0)
    }
}

pub fn ident(name: &str) -> String {
    format!("\"{}\"", name.replace('"', "\"\""))
}

pub fn lit(s: &str) -> String {
    format!("'{}'", s.replace('\'', "''"))
}

pub fn ts_lit(ms: i64) -> String {
    let dt = DateTime::from_timestamp_millis(ms).unwrap_or_default();
    format!("TIMESTAMP '{}'", dt.naive_utc().format("%Y-%m-%d %H:%M:%S%.3f"))
}

fn table_ref(t: &Table) -> String {
    format!("{}.{}", ident(SCHEMA), ident(&t.name))
}

fn where_clause(parts: &[String]) -> String {
    if parts.is_empty() {
        String::new()
    } else {
        format!(" WHERE {}", parts.join(" AND "))
    }
}

fn range_cond(tc: &str, r: Range) -> String {
    format!("{tc} >= {} AND {tc} < {}", ts_lit(r.from_ms), ts_lit(r.to_ms))
}

fn epoch(expr: &str) -> String {
    format!("epoch_ms(CAST({expr} AS TIMESTAMP))")
}

/// Detail rows, newest first.
pub fn rows_sql(t: &Table, symbol: Option<&str>, range: Option<Range>, limit: usize) -> String {
    let mut conds = Vec::new();
    if let (Some(tc), Some(r)) = (&t.time_column, range) {
        conds.push(range_cond(&ident(tc), r));
    }
    if let Some(s) = symbol.filter(|_| t.has_symbol) {
        conds.push(format!("symbol = {}", lit(s)));
    }
    let order = t
        .time_column
        .as_ref()
        .map(|tc| format!(" ORDER BY {} DESC", ident(tc)))
        .unwrap_or_default();
    format!(
        "SELECT * FROM {}{}{} LIMIT {}",
        table_ref(t),
        where_clause(&conds),
        order,
        limit.min(MAX_ROWS)
    )
}

/// Pick the bar width: the smallest candidate at or above `requested` (and the
/// table's period) that keeps the bar count within `max_points`.
pub fn choose_bucket(span_ms: i64, base_s: i64, requested_s: Option<i64>, max_points: usize) -> i64 {
    let base_s = base_s.max(1);
    let floor = requested_s.unwrap_or(base_s).max(base_s);
    let mut candidates = vec![base_s];
    candidates.extend(LADDER.iter().copied().filter(|c| *c > base_s && c % base_s == 0));
    let fits = |c: i64| (span_ms / 1000) / c < max_points as i64;
    for c in &candidates {
        if *c >= floor && fits(*c) {
            return *c;
        }
    }
    // Longer than the ladder covers: whole weeks.
    let need = (span_ms / 1000) / max_points as i64 + 1;
    let week = 604_800;
    ((need + week - 1) / week).max(1) * week
}

/// OHLC(V) bars. `bucket_s <= base_s` returns the stored bars as they are.
pub fn kline_sql(t: &Table, symbol: Option<&str>, range: Range, bucket_s: i64, base_s: i64) -> String {
    let tc = ident(t.time_column.as_deref().unwrap_or("open_time"));
    let mut conds = vec![range_cond(&tc, range)];
    if let Some(s) = symbol.filter(|_| t.has_symbol) {
        conds.push(format!("symbol = {}", lit(s)));
    }
    let vol = t.volume_column.as_deref().map(ident);
    let limit = MAX_POINTS + 1;
    if bucket_s <= base_s {
        let v = vol
            .map(|v| format!(", CAST({v} AS DOUBLE) AS v"))
            .unwrap_or_default();
        format!(
            "SELECT {} AS t, CAST(open AS DOUBLE) AS o, CAST(high AS DOUBLE) AS h, \
             CAST(low AS DOUBLE) AS l, CAST(close AS DOUBLE) AS c{v} FROM {}{} ORDER BY 1 LIMIT {limit}",
            epoch(&tc),
            table_ref(t),
            where_clause(&conds),
        )
    } else {
        let v = vol
            .map(|v| format!(", CAST(sum({v}) AS DOUBLE) AS v"))
            .unwrap_or_default();
        format!(
            "SELECT {} AS t, CAST(arg_min(open, {tc}) AS DOUBLE) AS o, CAST(max(high) AS DOUBLE) AS h, \
             CAST(min(low) AS DOUBLE) AS l, CAST(arg_max(close, {tc}) AS DOUBLE) AS c{v} \
             FROM {}{} GROUP BY 1 ORDER BY 1 LIMIT {limit}",
            epoch(&format!("time_bucket(INTERVAL '{bucket_s} seconds', {tc})")),
            table_ref(t),
            where_clause(&conds),
        )
    }
}

/// Last value of one numeric column per bar, per symbol (long format: t, s, v).
pub fn series_sql(t: &Table, column: &str, symbols: &[String], range: Range, bucket_s: i64) -> String {
    let tc = ident(t.time_column.as_deref().unwrap_or("open_time"));
    let mut conds = vec![range_cond(&tc, range)];
    let (sel_s, group) = if t.has_symbol {
        let list: Vec<String> = symbols.iter().map(|s| lit(s)).collect();
        conds.push(format!("symbol IN ({})", list.join(", ")));
        (", symbol AS s", "1, 2")
    } else {
        ("", "1")
    };
    format!(
        "SELECT {} AS t{sel_s}, CAST(arg_max({}, {tc}) AS DOUBLE) AS v FROM {}{} GROUP BY {group} ORDER BY 1 LIMIT {}",
        epoch(&format!("time_bucket(INTERVAL '{bucket_s} seconds', {tc})")),
        ident(column),
        table_ref(t),
        where_clause(&conds),
        MAX_POINTS * symbols.len().max(1) + 1,
    )
}

/// Symbols seen in the day before `ref_ms` (the watermark). Delisted symbols
/// are not listed but can still be typed in. `None` when the table has no
/// symbol column, or is too big to scan without a time column.
pub fn symbols_sql(t: &Table, ref_ms: i64) -> Option<String> {
    if !t.has_symbol {
        return None;
    }
    let cond = match &t.time_column {
        Some(tc) => where_clause(&[range_cond(
            &ident(tc),
            Range {
                from_ms: ref_ms - 86_400_000,
                to_ms: ref_ms + 86_400_000,
            },
        )]),
        None if !t.is_big() => String::new(),
        None => return None,
    };
    Some(format!(
        "SELECT DISTINCT symbol FROM {}{cond} ORDER BY 1 LIMIT 5000",
        table_ref(t)
    ))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::catalog::{build_table, Column, SpecRow};

    fn kline_table() -> Table {
        let cols = [
            ("open_time", "TIMESTAMP"),
            ("symbol", "VARCHAR"),
            ("open", "DOUBLE"),
            ("high", "DOUBLE"),
            ("low", "DOUBLE"),
            ("close", "DOUBLE"),
            ("volume", "DOUBLE"),
        ]
        .iter()
        .map(|(n, t)| Column {
            name: n.to_string(),
            ty: t.to_string(),
        })
        .collect();
        build_table(
            "usdt_perp_1m",
            900_000_000,
            cols,
            Some(&SpecRow {
                time_column: Some("open_time".into()),
                period_seconds: Some(60),
                ..Default::default()
            }),
            None,
        )
    }

    const DAY: i64 = 86_400_000;
    const R: Range = Range {
        from_ms: 1_764_547_200_000, // 2025-12-01
        to_ms: 1_764_547_200_000 + DAY,
    };

    #[test]
    fn literals_are_escaped() {
        assert_eq!(lit("a'b"), "'a''b'");
        assert_eq!(ident("we\"ird"), "\"we\"\"ird\"");
        assert_eq!(ts_lit(1_764_547_200_000), "TIMESTAMP '2025-12-01 00:00:00.000'");
        assert_eq!(ts_lit(1_764_547_200_123), "TIMESTAMP '2025-12-01 00:00:00.123'");
    }

    #[test]
    fn rows_are_bounded() {
        let t = kline_table();
        let sql = rows_sql(&t, Some("XYZ'USDT"), Some(R), 99_999);
        assert_eq!(
            sql,
            "SELECT * FROM \"data\".\"usdt_perp_1m\" WHERE \"open_time\" >= TIMESTAMP '2025-12-01 00:00:00.000' \
             AND \"open_time\" < TIMESTAMP '2025-12-02 00:00:00.000' AND symbol = 'XYZ''USDT' \
             ORDER BY \"open_time\" DESC LIMIT 2000"
        );
    }

    #[test]
    fn raw_and_bucketed_klines() {
        let t = kline_table();
        let raw = kline_sql(&t, Some("XYZUSDT"), R, 60, 60);
        assert!(raw.starts_with("SELECT epoch_ms(CAST(\"open_time\" AS TIMESTAMP)) AS t, CAST(open AS DOUBLE) AS o"));
        assert!(raw.contains("CAST(\"volume\" AS DOUBLE) AS v"));
        assert!(!raw.contains("GROUP BY"));
        assert!(raw.ends_with("ORDER BY 1 LIMIT 5001"));

        let agg = kline_sql(&t, Some("XYZUSDT"), R, 3600, 60);
        assert!(agg.contains("time_bucket(INTERVAL '3600 seconds', \"open_time\")"));
        assert!(agg.contains("arg_min(open, \"open_time\")"));
        assert!(agg.contains("arg_max(close, \"open_time\")"));
        assert!(agg.contains("CAST(sum(\"volume\") AS DOUBLE) AS v"));
        assert!(agg.contains("symbol = 'XYZUSDT'"));
        assert!(agg.contains("GROUP BY 1 ORDER BY 1"));
    }

    #[test]
    fn series_long_format() {
        let t = kline_table();
        let sql = series_sql(&t, "close", &["A".into(), "B'".into()], R, 300);
        assert!(sql.contains("symbol AS s"));
        assert!(sql.contains("symbol IN ('A', 'B''')"));
        assert!(sql.contains("arg_max(\"close\", \"open_time\")"));
        assert!(sql.contains("GROUP BY 1, 2"));
        assert!(sql.ends_with("LIMIT 10001"));
    }

    #[test]
    fn bucket_choice() {
        // one day of 1m bars fits
        assert_eq!(choose_bucket(DAY, 60, None, MAX_POINTS), 60);
        // 30 days: 43200 minutes -> 15m gives 2880
        assert_eq!(choose_bucket(30 * DAY, 60, None, MAX_POINTS), 900);
        // a requested width below what fits is raised
        assert_eq!(choose_bucket(30 * DAY, 60, Some(60), MAX_POINTS), 900);
        // a requested width above is kept
        assert_eq!(choose_bucket(DAY, 60, Some(3600), MAX_POINTS), 3600);
        // never below the table's own period
        assert_eq!(choose_bucket(DAY, 300, Some(60), MAX_POINTS), 300);
        // 5 years -> 1d (1826 bars)
        assert_eq!(choose_bucket(1826 * DAY, 60, None, MAX_POINTS), 86_400);
        // 8h base: ladder entries that are not multiples are skipped
        assert_eq!(choose_bucket(365 * DAY, 28_800, None, MAX_POINTS), 28_800);
        // beyond the ladder: whole weeks
        assert_eq!(choose_bucket(200 * 365 * DAY, 60, None, MAX_POINTS), 3 * 604_800);
    }

    #[test]
    fn symbols_need_a_bound_on_big_tables() {
        let t = kline_table();
        let sql = symbols_sql(&t, R.from_ms).unwrap();
        assert!(sql.contains("WHERE \"open_time\" >= TIMESTAMP '2025-11-30 00:00:00.000'"));
        let mut no_time = t.clone();
        no_time.time_column = None;
        assert!(symbols_sql(&no_time, 0).is_none());
        no_time.est_rows = 1000;
        assert_eq!(
            symbols_sql(&no_time, 0).unwrap(),
            "SELECT DISTINCT symbol FROM \"data\".\"usdt_perp_1m\" ORDER BY 1 LIMIT 5000"
        );
    }
}
