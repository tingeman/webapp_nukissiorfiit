"""Minimal stand-in for the monitoring_db read API (v1 metadata, v2), used by tests/run.sh and the
unit tests.

    python fake_api.py <fixtures-dir> [port] [host]

or in-process: make_server(fixtures_dir, port, host) returns a server (port 0: a free port,
see server.server_port) whose serve_forever() answers the requests.

The endpoints nuki uses are answered under any prefix (so http://host/api/v1/..., the
production form http://host/mdb/api/v1/... and the root form http://host/mdb/api/v2/... work):

  GET <prefix>/api/v1/metadata           <fixtures-dir>/metadata.json, narrowed by station/serial
  GET <prefix>/api/v2/metadata           the same plus first/last_measurement_time
  GET <prefix>/api/v2/measurements/raw   columnar data of <fixtures-dir>/measurements_v2.json
  GET <prefix>/api/v2/measurements/daily per UTC day mean/min/max/count of the same data

The fixtures are written by fixtures/make_fixtures.py (see its docstring for the stations,
devices, ids and periods). metadata.json is the v1 metadata shape; its timeseries carry the
fixture-only fields "_datatype" and "_unit" (not served in the metadata, like the real API;
used for the column details of v2). measurements_v2.json is {"<timeseries id>": [[time,
value], ...]}.

The shapes and rules follow monitoring_db (docs/read_api.md, app/monitoring_db/views.py):

* metadata: stations (with previous_identifiers, projects, installations) /
  recording_devices / sensors (with installation and role) / timeseries / sensor_types. v2
  adds first_measurement_time / last_measurement_time (YYYY-MM-DDTHH:MM:SSZ, null without
  data) to each recording device and timeseries. Parameters station, serial and installation
  only; station matches the identifier, then the name, then a previous identifier (several
  name or previous identifier matches: 400 AMBIGUOUS_SELECTOR). installation (optionally with
  station or serial) narrows to that installation's station, only that installation under it,
  its sensors and timeseries and the devices that have such sensors.
* installation selector (metadata, v2 raw and daily): the installation identifier, then a
  previous identifier; unknown: 404 STATION_NOT_FOUND with details.installation; with
  station, the station must be the installation's, else 400 SELECTOR_MISMATCH. Only the
  sensors whose installation is that installation count. A previous identifier of a station
  or installation answers as the current one, plus the body field station_alias /
  installation_alias ({"requested", "station"/"installation"}) and the header Deprecation: true.
* v2 raw: one of deveui, serial (+ station when the serial is shared: else 400
  AMBIGUOUS_SELECTOR), station alone (every device of the station) or installation (alone, or
  with serial/deveui to narrow to one device, or with station). In station mode (station
  given, or installation without deveui) the keys are prefixed "<device serial>__", or
  "device<id>__" without a serial, as in the real API; start and end required,
  timezone-aware ISO 8601, inclusive, start <= end; filters sensor_name, sensor_name__in,
  sensor_type, timeseries_name, relative_z, relative_z_min, relative_z_max; calibrated and
  include_masked (true/false) are accepted, calibrated is echoed in meta and changes
  nothing (no calibrations in the fixtures), include_masked=true adds the "masked" arrays
  (all false). Response: request, time, columns (column details incl. key and calibration:
  null, installation and role of the sensor; only columns with data in the range, ordered by first appearance, then sensor name,
  series name, device id, series id), values (one array per column aligned with time, null
  where missing), meta. Gzip-compressed (Content-Encoding: gzip) when the request sends
  Accept-Encoding: gzip.
* v2 daily: the same parameters, selectors, errors and columns as raw; time is the UTC days
  with data ("YYYY-MM-DD"), values is {"mean", "min", "max", "count"}, each one array per
  column aligned with time (null and count 0 on a day without data in that column),
  meta.resolution "daily", no "masked" array. A column of several timeseries takes the whole
  day from the highest-ranked one with data that day. Gzip as raw.
* errors: {"error": {"code", "message", "details"}}: 400 INVALID_QUERY / AMBIGUOUS_SELECTOR /
  SELECTOR_MISMATCH, 404 DEVEUI_NOT_FOUND / SERIAL_NOT_FOUND / STATION_NOT_FOUND. 504 and 500 only via force.

Test controls (in-process only):
  server.requests   list of (path, {param: value}) received so far
  server.headers    list of {header name (lower case): value}, one per entry of requests
  server.force      None, or (status, body): every API request is answered with that
                    status and body (a dict is sent as JSON, bytes as they are; gzip
                    applies to the v2 measurement paths as usual)
  server.force_if   None, or (match, (status, body)): as force, but only for requests whose
                    query contains all of the {param: value} items of match (e.g. one
                    logger); a "path" item matches the end of the path instead
  server.delay      seconds every API request waits before it is answered (default 0), so
                    that overlapping requests can be seen
  server.max_in_flight  the most requests that were being answered at the same time
  server.fixtures   the loaded fixtures ("metadata", "measurements" (v2: {timeseries id:
                    [(datetime, time string, value), ...]})); a test may replace parts
                    of it
  QUERY_TIMEOUT     (504, body) of the real API's statement timeout, for server.force

Only the standard library is used, so it runs with the image's own python. From the
command line, each request is logged to stdout as "REQ <path>?<query>".
"""
import gzip
import json
import sys
import threading
import time
from datetime import datetime, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import parse_qsl, urlparse

FILTER_PARAMS = {
    "sensor_name", "sensor_name__in", "sensor_type", "timeseries_name", "relative_z",
    "relative_z_min", "relative_z_max",
}
MEASUREMENT_PARAMS = {"deveui", "serial", "station", "installation", "start", "end", "include_masked"} | FILTER_PARAMS
METADATA_PARAMS = {"station", "serial", "installation"}

QUERY_TIMEOUT = (504, {"error": {"code": "QUERY_TIMEOUT", "message": "The database query timed out.",
                                 "details": {}}})


class ApiError(Exception):
    def __init__(self, status, code, message, details=None):
        super().__init__(message)
        self.response = _error(status, code, message, details)


def _error(status, code, message, details=None):
    return status, {"error": {"code": code, "message": message, "details": details or {}}}


def _parse_time(value):
    return datetime.fromisoformat(value.replace("Z", "+00:00"))


def _iso(value):
    """UTC ISO 8601 with Z, as the real API's _to_utc_iso8601 (microseconds kept)."""
    return value.astimezone(timezone.utc).isoformat().replace("+00:00", "Z")


def _iso_seconds(value):
    return None if value is None else value.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def _nulls_last(value):
    return (value is None, value or "")


# ---- device resolution (shared by metadata and v2 measurements) ---------------------------

def resolve_station(meta, station):
    """The station dict of `station`: its identifier, then its name (several: 400
    AMBIGUOUS_SELECTOR), then an entry of previous_identifiers (several: 400
    AMBIGUOUS_SELECTOR); none: 404 STATION_NOT_FOUND."""
    stations = sorted(meta.get("stations") or [], key=lambda s: s["id"])
    station_obj = next((s for s in stations if s.get("identifier") == station), None)
    if station_obj is None:
        for field, what in (("name", "name"), ("previous_identifiers", "previous identifier")):
            if field == "name":
                matches = [s for s in stations if s.get("name") == station]
            else:
                matches = [s for s in stations if station in (s.get("previous_identifiers") or [])]
            if len(matches) > 1:
                raise ApiError(400, "AMBIGUOUS_SELECTOR", f"station matches several stations by {what}.",
                               {"station": station, "stations": [m["identifier"] for m in matches]})
            if matches:
                station_obj = matches[0]
                break
    if station_obj is None:
        raise ApiError(404, "STATION_NOT_FOUND", "Station not found.", {"station": station})
    return station_obj


def station_alias(requested, station_obj):
    """{"requested", "station"} when `requested` reached the station through its
    previous_identifiers (neither its identifier nor its name), else None."""
    if not requested or station_obj is None or requested in (station_obj["identifier"], station_obj.get("name")):
        return None
    return {"requested": requested, "station": station_obj["identifier"]}


def resolve_installation(meta, installation, station=None):
    """(installation dict, its station dict): the installation identifier, then an entry of
    previous_identifiers (several: 400 AMBIGUOUS_SELECTOR); none: 404 STATION_NOT_FOUND with
    details.installation. With `station`, it must be the installation's station, else 400
    SELECTOR_MISMATCH."""
    owned = [(inst, st) for st in sorted(meta.get("stations") or [], key=lambda s: s["id"])
             for inst in st.get("installations") or []]
    found = next(((i, st) for i, st in owned if i["identifier"] == installation), None)
    if found is None:
        aliased = [(i, st) for i, st in owned if installation in (i.get("previous_identifiers") or [])]
        if len(aliased) > 1:
            raise ApiError(400, "AMBIGUOUS_SELECTOR",
                           "installation matches several installations by previous identifier.",
                           {"installation": installation, "installations": [i["identifier"] for i, _ in aliased]})
        found = aliased[0] if aliased else None
    if found is None:
        raise ApiError(404, "STATION_NOT_FOUND", "Station not found.", {"installation": installation})
    if station:
        station_obj = resolve_station(meta, station)
        if station_obj["id"] != found[1]["id"]:
            raise ApiError(400, "SELECTOR_MISMATCH", "installation does not belong to the given station.",
                           {"installation": installation, "station": station,
                            "installation_station": found[1]["identifier"]})
    return found


def installation_alias(requested, installation_obj):
    """{"requested", "installation"} when `requested` is a previous identifier, else None."""
    if not requested or installation_obj is None or requested == installation_obj["identifier"]:
        return None
    return {"requested": requested, "installation": installation_obj["identifier"]}


def resolve_devices(meta, deveui=None, serial=None, station=None):
    """(list of device dicts, station dict or None), with the real API's rules and errors."""
    devices = sorted(meta.get("recording_devices") or [], key=lambda d: d["id"])
    stations = sorted(meta.get("stations") or [], key=lambda s: s["id"])
    if deveui:
        found = [d for d in devices if d.get("deveui") == deveui]
        if not found:
            raise ApiError(404, "DEVEUI_NOT_FOUND", "Recording device not found.", {"deveui": deveui})
        return found[:1], next((s for s in stations if s["id"] == found[0].get("station_id")), None)

    station_obj = resolve_station(meta, station) if station else None

    if serial:
        found = [d for d in devices if d.get("serial") == serial]
        if station_obj is not None:
            found = [d for d in found if d.get("station_id") == station_obj["id"]]
        if not found:
            details = {"serial": serial}
            if station:
                details["station"] = station
            raise ApiError(404, "SERIAL_NOT_FOUND", "Recording device not found.", details)
        if len(found) > 1:
            idents = {d.get("station_identifier") for d in found}
            raise ApiError(400, "AMBIGUOUS_SELECTOR",
                           "serial matches several recording devices; add the station parameter.",
                           {"serial": serial, "stations": sorted(idents, key=_nulls_last)})
        return found, next((s for s in stations if s["id"] == found[0].get("station_id")), None)

    return [d for d in devices if d.get("station_id") == station_obj["id"]], station_obj


def resolve_selection(meta, deveui=None, serial=None, station=None, installation=None):
    """(devices, station dict or None, installation dict or None) of the measurement
    selectors, as the real API's _resolve_selection: with an installation the devices are
    those of its station (narrowed by serial), or the single deveui device; the caller keeps
    only the time series of sensors at the installation."""
    installation_obj = None
    if installation:
        installation_obj, inst_station = resolve_installation(meta, installation, station)
        if not deveui:
            station = station or inst_station["identifier"]
    devices, station_obj = resolve_devices(meta, deveui, serial, station)
    return devices, station_obj, installation_obj


# ---- metadata -----------------------------------------------------------------------------

def _public(item):
    return {k: v for k, v in item.items() if not k.startswith("_")}


def _metadata(fixtures, params, include_times):
    unknown = sorted(set(params) - METADATA_PARAMS)
    if unknown:
        return _error(400, "INVALID_QUERY", "Unsupported query parameters supplied.", {"params": unknown})
    meta = fixtures["metadata"]
    stations = [dict(s) for s in meta.get("stations") or []]
    devices = [dict(d) for d in meta.get("recording_devices") or []]
    sensors = [dict(s) for s in meta.get("sensors") or []]
    series = [_public(t) for t in meta.get("timeseries") or []]
    station_param = params.get("station") or None
    serial_param = params.get("serial") or None
    installation_param = params.get("installation") or None
    aliases = {}
    if station_param or serial_param or installation_param:
        try:
            installation_obj, station_arg = None, station_param
            if installation_param:
                installation_obj, inst_station = resolve_installation(meta, installation_param, station_param)
                station_arg = station_param or inst_station["identifier"]
            found, station_obj = resolve_devices(meta, None, serial_param, station_arg)
        except ApiError as exc:
            return exc.response
        ids = {d["id"] for d in found}
        sensors = [s for s in sensors if s.get("recording_device_id") in ids]
        if installation_obj is not None:
            sensors = [s for s in sensors if s.get("installation") == installation_obj["identifier"]]
            ids = {s.get("recording_device_id") for s in sensors}
        devices = [d for d in devices if d["id"] in ids]
        sensor_ids = {s["id"] for s in sensors}
        series = [t for t in series if t.get("sensor_id") in sensor_ids]
        stations = [s for s in stations if station_obj and s["id"] == station_obj["id"]]
        if installation_obj is not None:
            stations = [dict(s, installations=[i for i in s.get("installations") or []
                                               if i["identifier"] == installation_obj["identifier"]])
                        for s in stations]
        if station_alias(station_param, station_obj):
            aliases["station_alias"] = station_alias(station_param, station_obj)
        if installation_alias(installation_param, installation_obj):
            aliases["installation_alias"] = installation_alias(installation_param, installation_obj)
    if include_times:
        data = fixtures["measurements"]
        device_of = {s["id"]: s.get("recording_device_id") for s in meta.get("sensors") or []}
        device_times = {}
        for ts in series:
            points = data.get(ts["id"]) or []
            first = points[0][0] if points else None
            last = points[-1][0] if points else None
            ts["first_measurement_time"] = _iso_seconds(first)
            ts["last_measurement_time"] = _iso_seconds(last)
            if first is None:
                continue
            dev = device_of.get(ts.get("sensor_id"))
            lo, hi = device_times.get(dev, (first, last))
            device_times[dev] = (min(lo, first), max(hi, last))
        for d in devices:
            lo, hi = device_times.get(d["id"], (None, None))
            d["first_measurement_time"] = _iso_seconds(lo)
            d["last_measurement_time"] = _iso_seconds(hi)
    return 200, {
        "stations": stations,
        "recording_devices": devices,
        "sensors": sensors,
        "timeseries": series,
        "sensor_types": sorted({s["type"] for s in sensors if s.get("type")}),
        **aliases,
    }


def metadata(fixtures, params):
    return _metadata(fixtures, params, include_times=False)


def metadata_v2(fixtures, params):
    return _metadata(fixtures, params, include_times=True)


# ---- v2 raw measurements ------------------------------------------------------------------

def _bool_param(params, name):
    if name not in params:
        return None
    raw = params[name].strip().lower()
    if raw not in ("true", "false"):
        raise ApiError(400, "INVALID_QUERY", f"{name} must be true or false.")
    return raw == "true"


def _datetime_param(params, name):
    value = params[name]
    try:
        if "T" not in value and " " not in value:
            raise ValueError(value)
        parsed = _parse_time(value)
    except ValueError:
        raise ApiError(400, "INVALID_QUERY", f"{name} must be a valid ISO 8601 datetime.") from None
    if parsed.tzinfo is None:
        raise ApiError(400, "INVALID_QUERY", f"{name} must include a timezone offset.")
    return parsed.astimezone(timezone.utc)


def _float_param(params, name):
    if name not in params:
        return None
    try:
        return float(params[name])
    except ValueError:
        raise ApiError(400, "INVALID_QUERY", f"{name} must be numeric.") from None


def parse_measurement_request(params):
    """The real API's _parse_measurement_request(allow_calibrated=True), as a dict."""
    unknown = sorted(set(params) - MEASUREMENT_PARAMS - {"calibrated"})
    if unknown:
        raise ApiError(400, "INVALID_QUERY", "Unsupported query parameters supplied.", {"params": unknown})
    calibrated = _bool_param(params, "calibrated")
    include_masked = _bool_param(params, "include_masked")
    deveui = params.get("deveui") or None
    serial = params.get("serial") or None
    station = params.get("station") or None
    installation = params.get("installation") or None
    if not (deveui or serial or station or installation) or not params.get("start") or not params.get("end"):
        raise ApiError(400, "INVALID_QUERY",
                       "One of deveui, serial, station or installation, plus start and end, "
                       "are required query parameters.")
    if deveui and (serial or station):
        raise ApiError(400, "INVALID_QUERY", "deveui cannot be combined with serial or station.")
    start = _datetime_param(params, "start")
    end = _datetime_param(params, "end")
    if start > end:
        raise ApiError(400, "INVALID_QUERY", "start must be less than or equal to end.")
    relative_z = _float_param(params, "relative_z")
    z_min = _float_param(params, "relative_z_min")
    z_max = _float_param(params, "relative_z_max")
    if relative_z is not None and (z_min is not None or z_max is not None):
        raise ApiError(400, "INVALID_QUERY", "relative_z cannot be combined with relative_z_min or relative_z_max.")
    names_in = None
    if params.get("sensor_name__in") is not None:
        names_in = [n.strip() for n in params["sensor_name__in"].split(",") if n.strip()]
        if not names_in:
            raise ApiError(400, "INVALID_QUERY", "sensor_name__in must contain at least one value.")
    return {
        "calibrated": True if calibrated is None else calibrated,
        "include_masked": bool(include_masked),
        "deveui": deveui, "serial": serial, "station": station, "installation": installation,
        "start": start, "end": end,
        "sensor_name": params.get("sensor_name"), "sensor_name__in": names_in,
        "sensor_type": params.get("sensor_type"), "timeseries_name": params.get("timeseries_name"),
        "relative_z": relative_z, "relative_z_min": z_min, "relative_z_max": z_max,
    }


def _sensor_matches(sensor, series, f):
    z = sensor.get("relative_z")
    return not (
        (f["sensor_name"] and sensor["name"] != f["sensor_name"])
        or (f["sensor_name__in"] and sensor["name"] not in f["sensor_name__in"])
        or (f["sensor_type"] and sensor.get("type") != f["sensor_type"])
        or (f["timeseries_name"] and series["name"] != f["timeseries_name"])
        or (f["relative_z"] is not None and z != f["relative_z"])
        or (f["relative_z_min"] is not None and (z is None or z < f["relative_z_min"]))
        or (f["relative_z_max"] is not None and (z is None or z > f["relative_z_max"]))
    )


def _measurement_columns(fixtures, params):
    """(parsed request, (station_mode, alias fields), columns, merged) shared by /raw and /daily, or the error
    response: columns are the column details in /raw order, merged maps each key to its
    [(rank, {datetime: value})] members (several timeseries with the same key)."""
    try:
        f = parse_measurement_request(params)
        meta = fixtures["metadata"]
        devices, station_obj, installation_obj = resolve_selection(
            meta, f["deveui"], f["serial"], f["station"], f["installation"])
    except ApiError as exc:
        return exc.response
    station_mode = bool(f["station"] or (f["installation"] and not f["deveui"]))
    aliases = {}
    if station_alias(f["station"], station_obj):
        aliases["station_alias"] = station_alias(f["station"], station_obj)
    if installation_alias(f["installation"], installation_obj):
        aliases["installation_alias"] = installation_alias(f["installation"], installation_obj)
    device_by_id = {d["id"]: d for d in devices}
    sensors = {s["id"]: s for s in meta.get("sensors") or [] if s.get("recording_device_id") in device_by_id
               and (installation_obj is None or s.get("installation") == installation_obj["identifier"])}

    # Per timeseries with data in the range: its points, first time and column details
    found = []
    for ts in meta.get("timeseries") or []:
        sensor = sensors.get(ts.get("sensor_id"))
        if sensor is None or not _sensor_matches(sensor, ts, f):
            continue
        points = [(when, value) for when, _s, value in fixtures["measurements"].get(ts["id"]) or []
                  if f["start"] <= when <= f["end"]]
        if not points:
            continue
        device = device_by_id[sensor["recording_device_id"]]
        key = f"{sensor['name']}__{ts['name']}"
        if station_mode:
            key = f"{device.get('serial') or 'device%d' % device['id']}__{key}"
        detail = {
            "key": key,
            "recording_device_id": device["id"],
            "recording_device_serial": device.get("serial"),
            "sensor_id": sensor["id"],
            "sensor_name": sensor["name"],
            "sensor_type": sensor.get("type"),
            "relative_z": sensor.get("relative_z"),
            "installation": sensor.get("installation"),
            "role": sensor.get("role"),
            "timeseries_id": ts["id"],
            "timeseries_name": ts["name"],
            "datatype": ts.get("_datatype"),
            "unit": ts.get("_unit"),
            "calibration": None,
        }
        rank = (sensor["name"], ts["name"], device["id"], ts["id"])
        found.append((points[0][0], rank, key, detail, dict(points)))

    found.sort(key=lambda x: (x[0], x[1]))
    # Same key: one column; position and details of the first
    columns, merged = [], {}
    for _first, rank, key, detail, points in found:
        if key not in merged:
            columns.append(detail)
            merged[key] = []
        merged[key].append((rank, points))
    for members in merged.values():
        members.sort(key=lambda m: m[0], reverse=True)    # highest rank first
    return f, (station_mode, aliases), columns, merged


def _measurement_payload(f, mode, resolution, time, columns, values):
    station_mode, aliases = mode
    return {
        "request": {
            "deveui": f["deveui"], "serial": f["serial"], "station": f["station"],
            "installation": f["installation"],
            "start": _iso(f["start"]), "end": _iso(f["end"]),
            "filters": {k: f[k] for k in ("sensor_name", "sensor_name__in", "sensor_type", "timeseries_name",
                                          "relative_z", "relative_z_min", "relative_z_max")},
        },
        "time": time,
        "columns": columns,
        "values": values,
        "meta": {
            "row_count": len(time), "column_count": len(columns), "format": "columnar",
            "resolution": resolution, "sorted": "timestamp_asc", "timezone": "UTC",
            "column_key_source": "canonical_db_fields",
            "column_key_pattern": ("<device>__<sensor.name>__<timeseries.name>" if station_mode
                                   else "<sensor.name>__<timeseries.name>"),
            "calibrated": f["calibrated"],
        },
        **aliases,
    }


def measurements_raw(fixtures, params):
    shared = _measurement_columns(fixtures, params)
    if len(shared) == 2:
        return shared
    f, mode, columns, merged = shared
    axis = sorted({when for members in merged.values() for _r, points in members for when in points})
    # at each timestamp the value of the last-ranked (highest) timeseries with data wins
    values = [[next((p[when] for _r, p in merged[c["key"]] if when in p), None) for when in axis]
              for c in columns]
    payload = _measurement_payload(f, mode, "raw", [_iso(when) for when in axis], columns, values)
    if f["include_masked"]:
        payload["masked"] = [[None if v is None else False for v in col] for col in values]
    return 200, payload


def measurements_daily(fixtures, params):
    """Per UTC day and column: mean, min, max and count of the measurements in start..end.
    A column of several timeseries takes the whole day from the highest-ranked member with
    data on that day (read_api.md). No "masked" array (include_masked only widens the data)."""
    shared = _measurement_columns(fixtures, params)
    if len(shared) == 2:
        return shared
    f, mode, columns, merged = shared

    def by_day(points):
        days = {}
        for when, value in points.items():
            if value is not None:
                days.setdefault(when.astimezone(timezone.utc).date(), []).append(value)
        return days

    per_column = [[by_day(points) for _r, points in merged[c["key"]]] for c in columns]
    axis = sorted({day for members in per_column for days in members for day in days})
    out = {"mean": [], "min": [], "max": [], "count": []}
    for members in per_column:
        col = {k: [] for k in out}
        for day in axis:
            vals = next((days[day] for days in members if day in days), None)
            col["mean"].append(None if vals is None else sum(vals) / len(vals))
            col["min"].append(None if vals is None else min(vals))
            col["max"].append(None if vals is None else max(vals))
            col["count"].append(0 if vals is None else len(vals))
        for k in out:
            out[k].append(col[k])
    return 200, _measurement_payload(f, mode, "daily", [d.isoformat() for d in axis], columns, out)


# ---- server -------------------------------------------------------------------------------

# (path suffix, handler, gzip when accepted)
ROUTES = [
    ("/api/v1/metadata", metadata, False),
    ("/api/v2/metadata", metadata_v2, False),
    ("/api/v2/measurements/raw", measurements_raw, True),
    ("/api/v2/measurements/daily", measurements_daily, True),
]


def accepts_gzip(header):
    for part in (header or "").split(","):
        token, _, q = part.strip().partition(";")
        if token.strip().lower() == "gzip":
            return q.strip().replace(" ", "") not in ("q=0", "q=0.0", "q=0.00", "q=0.000")
    return False


class Handler(BaseHTTPRequestHandler):
    def log_message(self, fmt, *args):  # quiet; the command line logs REQ lines instead
        pass

    def _send(self, status, body, compress=False):
        raw = body if isinstance(body, bytes) else json.dumps(body).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        if isinstance(body, dict) and ("station_alias" in body or "installation_alias" in body):
            self.send_header("Deprecation", "true")
        if compress:
            raw = gzip.compress(raw)
            self.send_header("Content-Encoding", "gzip")
            self.send_header("Vary", "Accept-Encoding")
        self.send_header("Content-Length", str(len(raw)))
        self.end_headers()
        self.wfile.write(raw)

    def do_GET(self):
        srv = self.server
        with srv.lock:
            srv.in_flight += 1
            srv.max_in_flight = max(srv.max_in_flight, srv.in_flight)
        try:
            self._get()
        finally:
            with srv.lock:
                srv.in_flight -= 1

    def _get(self):
        url = urlparse(self.path)
        params = dict(parse_qsl(url.query, keep_blank_values=True))
        srv = self.server
        srv.requests.append((url.path, params))
        srv.headers.append({k.lower(): v for k, v in self.headers.items()})
        if srv.verbose:
            print(f"REQ {self.path}", flush=True)
        route = next((r for r in ROUTES if url.path.endswith(r[0])), None)
        if route is None:
            self._send(404, b"not found")
            return
        _suffix, handler, may_gzip = route
        compress = may_gzip and accepts_gzip(self.headers.get("Accept-Encoding"))
        if srv.delay:
            time.sleep(srv.delay)
        if srv.force_if is not None and all(url.path.endswith(v) if k == "path" else params.get(k) == v
                                            for k, v in srv.force_if[0].items()):
            self._send(*srv.force_if[1], compress=compress)
            return
        if srv.force is not None:
            self._send(*srv.force, compress=compress)
            return
        status, body = handler(srv.fixtures, params)
        self._send(status, body, compress=compress)


def load_fixtures(fixtures_dir):
    d = Path(fixtures_dir)
    raw = json.loads((d / "measurements_v2.json").read_text(encoding="utf-8"))
    return {
        "metadata": json.loads((d / "metadata.json").read_text(encoding="utf-8")),
        # {timeseries id: [(datetime, time string, value), ...]}, ascending
        "measurements": {int(ts): sorted((_parse_time(when), when, value) for when, value in points)
                         for ts, points in raw.items()},
    }


def make_server(fixtures_dir, port=0, host="127.0.0.1", verbose=False):
    server = ThreadingHTTPServer((host, port), Handler)
    server.daemon_threads = True
    server.fixtures = load_fixtures(fixtures_dir)
    server.requests = []
    server.headers = []
    server.force = None
    server.force_if = None
    server.delay = 0.0
    server.lock = threading.Lock()
    server.in_flight = 0
    server.max_in_flight = 0
    server.verbose = verbose
    return server


def main(argv):
    if not argv or len(argv) > 3:
        print(__doc__.split("\n\n")[1], file=sys.stderr)
        return 2
    port = int(argv[1]) if len(argv) > 1 else 8099
    host = argv[2] if len(argv) > 2 else "0.0.0.0"
    server = make_server(argv[0], port, host, verbose=True)
    print(f"fake_api listening on {host}:{server.server_port}", flush=True)
    server.serve_forever()
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
