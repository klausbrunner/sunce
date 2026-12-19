#![cfg(feature = "cli")]

mod common;

use common::{parse_json_lines, run_stdout, sunce_command};

fn assert_run(args: &[&str], code: i32, stderr: Option<&str>) {
    let output = sunce_command().args(args).output().unwrap();
    assert_eq!(output.status.code(), Some(code), "args: {args:?}");
    assert!(
        output.stdout.is_empty(),
        "stdout was not empty for {args:?}"
    );
    match stderr {
        Some(expected) => assert!(
            String::from_utf8_lossy(&output.stderr).contains(expected),
            "stderr did not contain {:?}: {}",
            expected,
            String::from_utf8_lossy(&output.stderr)
        ),
        None => assert!(
            output.stderr.is_empty(),
            "stderr was not empty for {args:?}"
        ),
    }
}

fn events_args(
    lat: &'static str,
    lon: &'static str,
    datetime: &'static str,
    predicate: &'static str,
) -> [&'static str; 6] {
    ["--timezone=UTC", lat, lon, datetime, "events", predicate]
}

fn berlin_events(datetime: &'static str, predicate: &'static str) -> [&'static str; 6] {
    events_args("52.0", "13.4", datetime, predicate)
}

fn position_args(
    lat: &'static str,
    lon: &'static str,
    datetime: &'static str,
    predicate: &'static str,
) -> [&'static str; 5] {
    [lat, lon, datetime, "position", predicate]
}

fn assert_berlin_state(datetime: &'static str, predicate: &'static str, code: i32) {
    assert_run(&berlin_events(datetime, predicate), code, None);
}

fn assert_position_threshold(datetime: &'static str, predicate: &'static str, code: i32) {
    assert_run(
        &position_args("52.0", "13.4", datetime, predicate),
        code,
        None,
    );
}

fn assert_events_state(
    lat: &'static str,
    lon: &'static str,
    datetime: &'static str,
    predicate: &'static str,
    code: i32,
) {
    assert_run(&events_args(lat, lon, datetime, predicate), code, None);
}

#[test]
fn test_twilight_state_predicates_for_known_states() {
    for (datetime, predicate, code) in [
        ("2024-03-21T12:00:00", "--is-daylight", 0),
        ("2024-03-21T04:40:00", "--is-civil-twilight", 0),
        ("2024-03-21T04:00:00", "--is-nautical-twilight", 0),
        ("2024-03-21T03:20:00", "--is-astronomical-twilight", 0),
        ("2024-03-21T02:30:00", "--is-astronomical-night", 0),
        ("2024-03-21T02:30:00", "--after-sunset", 0),
        ("2024-03-21T18:00:00", "--after-sunset", 0),
        ("2024-03-21T02:30:00", "--is-daylight", 1),
        ("2024-03-21T12:00:00", "--is-astronomical-night", 1),
        ("2024-03-21T12:00:00", "--after-sunset", 1),
    ] {
        assert_berlin_state(datetime, predicate, code);
    }
}

#[test]
fn predicates_change_across_reported_events() {
    use jiff::{SignedDuration, Timestamp};

    let site = ["--timezone=Europe/Berlin", "52.52", "13.41"];
    let stdout = run_stdout(sunce_command().args(site).args([
        "2026-03-28",
        "events",
        "--twilight",
        "--format=json",
    ]));
    let rows = parse_json_lines(&stdout);
    for (rise, set, above, below) in [
        ("sunrise", "sunset", "--is-daylight", "--after-sunset"),
        (
            "civil_dawn",
            "civil_dusk",
            "--is-civil-twilight",
            "--is-nautical-twilight",
        ),
        (
            "nautical_dawn",
            "nautical_dusk",
            "--is-nautical-twilight",
            "--is-astronomical-twilight",
        ),
        (
            "astronomical_dawn",
            "astronomical_dusk",
            "--is-astronomical-twilight",
            "--is-astronomical-night",
        ),
    ] {
        for (event, before, after) in [(rise, below, above), (set, above, below)] {
            let row = rows.iter().find(|row| row["event"] == event).unwrap();
            let reported = row["time"].as_str().unwrap();
            let time = reported.parse::<Timestamp>().unwrap();
            let preceding = (time - SignedDuration::from_secs(1)).to_string();
            for (input, predicate) in [(preceding.as_str(), before), (reported, after)] {
                assert_run(
                    &[site[0], site[1], site[2], input, "events", predicate],
                    0,
                    None,
                );
            }
        }
    }
}

#[test]
fn test_angle_predicates_for_known_thresholds() {
    for (predicate, code) in [
        ("--sun-above=50", 0),
        ("--sun-above=60", 1),
        ("--sun-below=60", 0),
        ("--sun-below=50", 1),
    ] {
        assert_position_threshold("2024-06-21T12:00:00+02:00", predicate, code);
    }
}

#[test]
fn angle_wait_returns_for_true_predicates_and_rejects_unreachable_thresholds() {
    for (predicate, code, error) in [
        ("--sun-above=-90", 0, None),
        ("--sun-below=90", 0, None),
        (
            "--sun-above=90",
            2,
            Some("Predicate will not become true within the next year"),
        ),
        (
            "--sun-below=-90",
            2,
            Some("Predicate will not become true within the next year"),
        ),
    ] {
        let output = sunce_command()
            .args(["52.0", "13.4", "now", "position", predicate, "--wait"])
            .timeout(std::time::Duration::from_secs(5))
            .output()
            .unwrap();
        assert_eq!(output.status.code(), Some(code), "{predicate}: {output:?}");
        assert!(output.stdout.is_empty());
        match error {
            Some(error) => assert!(String::from_utf8_lossy(&output.stderr).contains(error)),
            None => assert!(output.stderr.is_empty()),
        }
    }
}

#[test]
fn verbose_predicates_preserve_exit_codes_and_empty_stdout() {
    for (command, predicate, code, message) in [
        (
            "position",
            "--sun-above=-90",
            0,
            "elevation above -90 degrees: true",
        ),
        (
            "position",
            "--sun-below=-90",
            1,
            "elevation below -90 degrees: false",
        ),
        ("events", "--is-daylight", 0, "daylight: true"),
        ("events", "--after-sunset", 1, "after sunset: false"),
    ] {
        assert_run(
            &[
                "-v",
                "52",
                "13.4",
                "2024-06-21T12:00:00Z",
                command,
                predicate,
            ],
            code,
            Some(message),
        );
    }
    for flag in ["--verbose", "-v"] {
        assert_run(
            &[
                flag,
                "52",
                "13.4",
                "now",
                "position",
                "--sun-above=-90",
                "--wait",
            ],
            0,
            Some("already true"),
        );
        assert_run(
            &[
                flag,
                "52",
                "13.4",
                "now",
                "position",
                "--sun-above=90",
                "--wait",
            ],
            2,
            Some("Predicate will not become true within the next year"),
        );
    }
}

#[test]
fn test_predicate_timezone_and_dst_behavior() {
    for args in [
        vec![
            "--timezone=Europe/Berlin",
            "52.0",
            "13.4",
            "2024-03-21T13:00:00",
            "events",
            "--is-daylight",
        ],
        vec![
            "52.0",
            "13.4",
            "2024-03-21T13:00:00+01:00",
            "events",
            "--is-daylight",
        ],
    ] {
        assert_run(&args, 0, None);
    }

    assert_run(
        &[
            "--timezone=America/New_York",
            "40.7",
            "-74.0",
            "2024-03-10T02:30:00",
            "position",
            "--sun-above=0",
        ],
        2,
        Some("Datetime does not exist in timezone"),
    );
}

#[test]
fn test_predicate_polar_and_twilight_band_cases() {
    for (lat, lon, datetime, predicate, code) in [
        ("80.0", "0.0", "2024-06-21T12:00:00", "--is-daylight", 0),
        (
            "80.0",
            "0.0",
            "2024-06-21T12:00:00",
            "--is-astronomical-night",
            1,
        ),
        ("80.0", "0.0", "2024-06-21T12:00:00", "--after-sunset", 1),
        (
            "80.0",
            "0.0",
            "2024-12-21T02:00:00",
            "--is-astronomical-night",
            0,
        ),
        ("80.0", "0.0", "2024-12-21T02:00:00", "--after-sunset", 0),
        (
            "78.0",
            "15.0",
            "2024-12-21T08:00:00",
            "--is-astronomical-twilight",
            0,
        ),
        (
            "78.0",
            "15.0",
            "2024-12-21T10:00:00",
            "--is-nautical-twilight",
            0,
        ),
    ] {
        assert_events_state(lat, lon, datetime, predicate, code);
    }
}
