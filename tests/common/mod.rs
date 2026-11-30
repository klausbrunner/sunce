// This module is compiled separately into each integration test crate, and
// individual test files intentionally use different helper subsets.
#![allow(dead_code)]

#[cfg(feature = "cli")]
use assert_cmd::Command;
use csv::ReaderBuilder;
use jiff::{SignedDuration, ZonedDateTime, fmt::temporal::DateTimeParser};
use serde_json::Value;
use std::collections::HashMap;
use std::fs;
use std::path::Path;
#[cfg(feature = "cli")]
use std::path::PathBuf;

#[cfg(feature = "cli")]
pub fn sunce_exe_path() -> PathBuf {
    let exe = assert_cmd::cargo::cargo_bin!("sunce");
    if exe.is_absolute() {
        exe.to_path_buf()
    } else {
        Path::new(env!("CARGO_MANIFEST_DIR")).join(exe)
    }
}

#[cfg(feature = "cli")]
pub fn sunce_command() -> Command {
    Command::new(sunce_exe_path())
}

#[cfg(feature = "cli")]
pub fn run_stdout(cmd: &mut Command) -> String {
    String::from_utf8(cmd.assert().success().get_output().stdout.clone()).unwrap()
}

#[cfg(feature = "cli")]
pub fn csv_headers(args: &[&str]) -> Vec<String> {
    parse_csv_output(&run_stdout(sunce_command().args(args))).0
}

/// Parse command stdout as JSON.
pub fn parse_json_output(stdout: &str) -> Value {
    serde_json::from_str(stdout).expect("invalid JSON output")
}

pub fn parse_json_lines(stdout: &str) -> Vec<Value> {
    stdout.lines().map(parse_json_output).collect()
}

pub fn fields(names: &[&str]) -> Vec<String> {
    names.iter().map(|name| (*name).to_string()).collect()
}

/// Parse CSV output into header and records.
pub fn parse_csv_output(stdout: &str) -> (Vec<String>, Vec<Vec<String>>) {
    let mut reader = ReaderBuilder::new()
        .has_headers(true)
        .from_reader(stdout.as_bytes());
    let headers = reader
        .headers()
        .expect("CSV header line missing")
        .iter()
        .map(std::string::ToString::to_string)
        .collect::<Vec<_>>();
    let mut rows = Vec::new();
    for record in reader.records() {
        let record = record.expect("invalid CSV record");
        let row = record
            .iter()
            .map(std::string::ToString::to_string)
            .collect::<Vec<_>>();
        assert_eq!(row.len(), headers.len(), "CSV row width mismatch");
        rows.push(row);
    }

    (headers, rows)
}

/// Parse CSV output that has no header row.
pub fn parse_csv_no_headers_output(stdout: &str) -> Vec<Vec<String>> {
    let mut reader = ReaderBuilder::new()
        .has_headers(false)
        .from_reader(stdout.as_bytes());
    reader
        .records()
        .map(|r| {
            r.expect("invalid CSV record")
                .iter()
                .map(std::string::ToString::to_string)
                .collect::<Vec<_>>()
        })
        .collect::<Vec<_>>()
}

/// Parse CSV output that must contain exactly one record.
pub fn parse_csv_single_record(stdout: &str) -> (Vec<String>, Vec<String>) {
    let (headers, rows) = parse_csv_output(stdout);
    assert_eq!(rows.len(), 1, "expected exactly one CSV record");
    (headers, rows[0].clone())
}

pub fn parse_csv_single_record_map(stdout: &str) -> HashMap<String, String> {
    let (headers, row) = parse_csv_single_record(stdout);
    csv_row_map(&headers, &row)
}

pub fn parse_csv_output_maps(stdout: &str) -> Vec<HashMap<String, String>> {
    let (headers, rows) = parse_csv_output(stdout);
    rows.iter().map(|row| csv_row_map(&headers, row)).collect()
}

/// Convert a CSV row into a field map keyed by header name.
pub fn csv_row_map(headers: &[String], row: &[String]) -> HashMap<String, String> {
    assert_eq!(
        headers.len(),
        row.len(),
        "CSV header/value column count mismatch"
    );
    headers
        .iter()
        .cloned()
        .zip(row.iter().cloned())
        .collect::<HashMap<_, _>>()
}

pub fn find_csv_row<'a>(
    rows: &'a [HashMap<String, String>],
    filters: &[(&str, &str)],
) -> &'a HashMap<String, String> {
    rows.iter()
        .find(|row| {
            filters
                .iter()
                .all(|(field, expected)| row.get(*field).map(String::as_str) == Some(*expected))
        })
        .unwrap_or_else(|| panic!("missing CSV row matching filters: {filters:?}"))
}

pub fn load_fixture_rows(name: &str) -> Vec<HashMap<String, String>> {
    let path = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("tests")
        .join("fixtures")
        .join(name);
    let text = fs::read_to_string(&path).unwrap_or_else(|err| {
        panic!("failed to read fixture {}: {}", path.display(), err);
    });
    parse_csv_output_maps(&text)
}

pub fn write_text_file(path: &Path, contents: &str) {
    fs::write(path, contents).unwrap_or_else(|err| {
        panic!("failed to write {}: {}", path.display(), err);
    });
}

/// Parse RFC3339 timestamp.
pub fn parse_rfc3339(ts: &str) -> ZonedDateTime {
    let parser = DateTimeParser::new();
    let offset = parser
        .parse_pieces(ts)
        .unwrap()
        .to_numeric_offset()
        .unwrap();
    parser
        .parse_timestamp(ts)
        .unwrap()
        .to_zoned_datetime(offset.to_time_zone())
}

pub fn rfc3339(dt: &ZonedDateTime) -> String {
    dt.timestamp().display_with_offset(dt.offset()).to_string()
}

/// Assert two RFC3339 timestamps are within tolerance seconds.
pub fn assert_time_close(actual: &str, expected: &str, tolerance_seconds: i64) {
    let actual = parse_rfc3339(actual);
    let expected = parse_rfc3339(expected);
    let delta = actual
        .timestamp()
        .duration_since(expected.timestamp())
        .abs();
    assert!(
        delta <= SignedDuration::from_secs(tolerance_seconds),
        "time mismatch: actual={actual}, expected={expected}, tolerance={tolerance_seconds}s"
    );
}
