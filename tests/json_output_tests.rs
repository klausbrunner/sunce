#![cfg(feature = "cli")]

mod common;
use common::{csv_headers, parse_json_lines, parse_json_output, run_stdout, sunce_command};

fn json_keys(args: &[&str]) -> Vec<String> {
    let mut keys = parse_json_lines(&run_stdout(sunce_command().args(args)))[0]
        .as_object()
        .unwrap()
        .keys()
        .cloned()
        .collect::<Vec<_>>();
    keys.sort();
    keys
}

#[test]
fn json_position_show_inputs_includes_site_elevation_and_angle() {
    let stdout = run_stdout(sunce_command().args([
        "--format=json",
        "--show-inputs",
        "--elevation-angle",
        "--elevation=123.0",
        "52.0",
        "13.4",
        "2024-06-21T12:00:00",
        "position",
    ]));
    let json = parse_json_output(&stdout);
    assert!(json.get("elevation").is_some());
    assert!(json.get("elevation-angle").is_some());
    assert!(json.get("zenith").is_none());
    assert!(json.get("deltaT").is_some());
}

#[test]
fn json_events_without_twilight_has_expected_fields() {
    let rows = parse_json_lines(&run_stdout(sunce_command().args([
        "--format=json",
        "--timezone=UTC",
        "52.0",
        "13.4",
        "2024-06-21",
        "events",
    ])));
    assert_eq!(rows.len(), 3);
    for row in rows {
        let mut keys = row
            .as_object()
            .unwrap()
            .keys()
            .map(String::as_str)
            .collect::<Vec<_>>();
        keys.sort_unstable();
        assert_eq!(keys, ["date", "day_state", "event", "time"]);
        assert!(row["event"].is_string() && row["time"].is_string());
    }
}

#[test]
fn position_csv_headers_and_json_keys_match() {
    let csv = csv_headers(&[
        "--format=csv",
        "--show-inputs",
        "--elevation-angle",
        "52.0",
        "13.4",
        "2024-06-21T12:00:00",
        "position",
    ]);
    let json = json_keys(&[
        "--format=json",
        "--show-inputs",
        "--elevation-angle",
        "52.0",
        "13.4",
        "2024-06-21T12:00:00",
        "position",
    ]);

    let mut csv = csv;
    csv.sort();
    assert_eq!(csv, json);
}

#[test]
fn events_csv_headers_and_json_keys_match() {
    let csv = csv_headers(&[
        "--format=csv",
        "--show-inputs",
        "52.0",
        "13.4",
        "2024-06-21",
        "events",
        "--twilight",
    ]);
    let json = json_keys(&[
        "--format=json",
        "--show-inputs",
        "52.0",
        "13.4",
        "2024-06-21",
        "events",
        "--twilight",
    ]);

    let mut csv = csv;
    csv.sort();
    assert_eq!(csv, json);
}
