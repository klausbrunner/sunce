# sunce

`sunce` is a command-line tool for solar position and solar event calculations. It computes topocentric solar coordinates (`position`) and daily solar events such as sunrise, sunset, transit, and twilight (`events`). It is designed for scripting and bulk processing: coordinate and time ranges (also combined), file input, streaming, predicate checks, and machine-friendly output (CSV, JSON Lines, Parquet). The tool is fully self-contained and does not call any external services.

Built on the [solar-positioning](https://crates.io/crates/solar-positioning) library of high-accuracy solar position algorithms.

## Status

Under (somewhat) active development. While the core functionality is stable, some features are still being added and the command-line interface may change.

## Requirements and installation

Download the latest release binary from the [releases page](https://github.com/klausbrunner/sunce/releases/latest) or install via Homebrew (macOS/Linux):

```shell
brew install klausbrunner/tap/sunce
```

To install from a checked-out copy of this repository:

```shell
cargo install --path .
```

Building from source requires Rust 1.98.1+. Each release is tested with current stable Rust and may raise this minimum. Prebuilt binaries do not require Rust.

Native executables are provided for Linux, macOS, and Windows.
AMD64/x86-64 release binaries target the v3 baseline.

## Quick start

```bash
# Getting today's sunrise and sunset in Madrid (UTC)
sunce 40.42 -3.70 now --timezone=UTC events

# Sun position in Stockholm on 2026-01-15 at 12:30 CET
sunce 59.334 18.063 2026-01-15T12:30:00+01:00 position
```

## Common tasks

```bash
# One position fix
sunce 52.522 13.413 2026-03-28T12:00:00+01:00 position

# One day's solar events
sunce 52.522 13.413 2026-03-28 events

# Time series: positions in Berlin every 10 minutes, CSV output, with delta-T estimate
sunce --format=csv --deltat --timezone=Europe/Berlin 52.522 13.413 2023-03-26 position --step=10m

# Geographic grid: positions across Central Europe at noon (1° resolution)
sunce --format=csv 45.0:50.0:1.0 5.0:15.0:1.0 2026-06-21T12:00:00Z position

# Sunrise, sunset, and twilight times for Tokyo throughout March 2027, JSON output
sunce --format=json --timezone=Asia/Tokyo 35.68 139.69 2027-03 events --twilight

# High-performance data processing: large datasets with Parquet output
sunce --format=parquet 50:55:0.1 10:15:0.1 2024 position --step=3h > solar_data.parquet
```

## Input semantics

- `position` with a date-only input like `2026-03-28` expands to a time series for that day. Year-month and year inputs expand further.
- `events` treats a date-like input as a day or day series and returns event times for those days.
- `now` means the current instant. With `position --step`, it becomes a live stream and requires one explicit latitude/longitude pair.
- `2026-03-28/2026-03-30` selects an inclusive range of local dates, for positions or daily events.
- `--timezone` overrides timezone interpretation for parsing and output. Local dates and times otherwise use `TZ` or the system time zone.

Across Berlin's spring clock change, this command keeps each sample at local
midnight. Replace `--at=00:00:00` with `--step=24h` to keep samples 24 hours
apart and see the March 30 sample shift to 01:00 local time.

```bash
sunce --timezone=Europe/Berlin 52.522 13.413 2026-03-28/2026-03-30 position --at=00:00:00
```

## File input and streaming

`sunce` accepts file input for coordinates and times and supports stdin streaming via the `@-` syntax. This is useful when composing pipelines or when input is generated programmatically.

Input modes:

- **Coordinate files:** pass `@coords.txt` in place of the lat/lon pair (e.g., `sunce @coords.txt <dateTime> position`). Each line contains a latitude and longitude (space- or comma-separated).
- **Time files:** pass `@times.txt` as the date/time parameter to read timestamps from a file, one timestamp per line.
- **Paired data files:** pass `@data.txt` to provide explicit `latitude longitude datetime` records on each line; paired input is treated as one record per line with no cartesian expansion.
- **Stdin:** use `@-` in place of a filename to read the corresponding parameter from standard input. Only one parameter may read from stdin at a time.

Examples:

```bash
# Pipe a single paired record from stdin
echo "52.0,25.0,2023-06-21T12:00:00" | sunce @- position

# Stream coordinate pairs from stdin and evaluate for a fixed time
cat coords.txt | sunce @- 2023-06-21T12:00:00 position

# Generate timestamps and pipe them in for a single location
generate-times | sunce 52.0 25.0 @- position
```

Files may include blank lines and comments (lines starting with `#`). Both space-separated and CSV-style input are accepted.

## Output formats

- `text` (default) – readable text for quick checks.
- `csv` – comma-separated values with headers by default, even with no rows; use `--no-headers` to omit them.
- `json` – JSON Lines (one JSON object per line), good for `jq` and similar tools.
- `parquet` – compressed Apache Parquet for finite inputs (not `now --step`).

Field names and values are consistent across formats. Position output contains one row per location and timestamp. Both positions and events retain fractional seconds when present. The event search uses 100 ms resolution.

Event output contains one row per event, ordered by time within each location and local date. Its minimal columns are:

```text
date, day_state, event, time
```

`--twilight` adds `civil_dawn`, `civil_dusk`, `nautical_dawn`, `nautical_dusk`, `astronomical_dawn` and `astronomical_dusk` events. Custom horizons use `rise` and `set`. Missing events are omitted; multiple occurrences each get their own row. A date with no events still has one row with empty `event` and `time` fields (null in JSON and Parquet).

`day_state` is `CROSSING` if any rise or set occurs. Otherwise it reports the initial state relative to the selected horizon: `ABOVE`, `BELOW` or `ON_HORIZON`. With `--twilight`, it describes the standard sunrise/sunset horizon.

Input columns (`latitude`, `longitude` and `deltaT`) are enabled automatically for ranges and file input. Use `--show-inputs` to include them explicitly or `--no-show-inputs` to keep the minimal layout. `--perf` counts output rows.

Events use sea-level solar-centre positions. Sunrise and sunset include the conventional refraction and solar-radius allowance; twilight and custom horizons use their stated geometric angles. Both SPA (default) and Grena3 are available through `--algorithm`. Grena3 position calculations require zero observer elevation.

## Key options

- `--timezone=<tz>` – timezone as an offset (e.g., `+01:00`) or an IANA name (e.g., `Europe/Berlin`).
- `--deltat[=<seconds>]` – default is `0` seconds when omitted. Provide an explicit value with `--deltat=<seconds>` or pass the option without a value to request an automatic estimate. For background on delta-T see [solar-positioning](https://crates.io/crates/solar-positioning).
- `--format=<format>` – output format: `text`, `csv`, `json`, or `parquet`.
- `--[no-]headers` – include/omit headers for text and CSV output.
- `--[no-]show-inputs` – include input parameters in the output.
- `-v`, `--verbose` – print status messages to stderr without changing result output.
- `--step=<duration>` – elapsed time between `position` samples (integer seconds or a suffix like `10m`, `1h`, `1d`). Here, `1d` equals `24h`.
- `--at=HH:MM:SS` – sample positions once per local date at this clock time. Use with a day, month, year or date range; cannot be combined with `--step`. Missing times advance past the gap, repeated times use the earlier occurrence, and entirely skipped dates produce no sample.

Run `sunce --help` for a brief usage summary.

Options with required values accept either `--format=csv` or `--format csv`
(likewise for `--timezone`, `--step`, and other required values). An explicit
delta-T value still requires `--deltat=<seconds>`; bare `--deltat` requests an
estimate and never consumes the following coordinate.

Use `-h` as a short form of `--help`. For command-specific help, run
`sunce position --help`, `sunce events --help`, or `sunce help <command>`.

## Automation

Pin the time zone, format, and columns so a script doesn't depend on the host or the input source:

```bash
sunce --timezone=Europe/Berlin --format=csv --headers --no-show-inputs \
  52.522 13.413 2026-03-28 events
```

Errors go to stderr. Check the exit status before using a batch result: a failed stream may already have emitted rows.

### Predicates

Predicates check one solar condition without writing to stdout. Exit status:

- `0` – success or a true predicate
- `1` – predicate is false
- `2` – usage or runtime error in any mode

This mode is intentionally strict: it only works with a single latitude/longitude pair and one explicit instant (`now`, full datetime, or unix timestamp). Ranges, date-only inputs, and file/stdin inputs are rejected.

Add `--wait` on `now` to sleep until a calculated transition, then recheck the predicate. Searches look up to one year ahead; no transition is an error. Angle waits use the same observation settings as position calculations. Completion is usually within seconds of the transition, not guaranteed at the exact transition.

Use `--verbose` to show the estimated transition time, waiting duration, and predicate completion on stderr.

`--after-sunset` is true from sunset until sunrise. `--is-astronomical-night` is true when solar elevation is below −18°.

Examples:

```bash
# Exit 0 during daylight, 1 otherwise
sunce 52.522 13.413 now events --is-daylight

# Exit 0 when the sun is above 10 degrees elevation
sunce 52.522 13.413 now position --sun-above=10

# Exit 0 during civil twilight, 1 otherwise
sunce --timezone=Europe/Berlin 52.522 13.413 2026-03-26T06:00:00 events --is-civil-twilight

# Exit 0 from sunset until sunrise
sunce 52.522 13.413 now events --after-sunset

# Wait until the sun is above 5 degrees elevation
sunce 52.522 13.413 now position --sun-above=5 --wait
```

For shell scripts:

```bash
if sunce 52.522 13.413 now events --after-sunset; then
  echo "Sun is below the sunrise/sunset horizon"
else
  status=$?
  [ "$status" -eq 1 ] || exit "$status"
fi
```

## Performance

`sunce` is designed for high throughput with streaming output. Coordinate grids expand lazily, and results stream directly to output. Working memory includes bounded calculation caches and output buffers.

Standard performance smoke test (release build):

```bash
target/release/sunce --perf --format=csv --no-headers 50:55:0.1 10:15:0.1 2024 position --step=3h > /dev/null
```

## Rust library

Sunce can also be embedded in Rust applications and compiled for WebAssembly.
See the [library guide](docs/library.md) and [in-memory example](examples/in_memory.rs).
An experimental web app based on the WASM build can be found at [klaus.brunners.name/sunce](https://klaus.brunners.name/sunce/).

## License

This project is distributed under the MIT License. See the [LICENSE](LICENSE) file for details.

