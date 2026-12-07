"""Client of the monitoring_db read API for the phase 2 page (docs/archive/PLAN_api-v2_COMPLETE.md, T8).

The best of webapp_grl_tsp/app/api_client.py (Client, ApiError, chunked /daily and /raw with
timing) and the phase 1 db_connector.py (root URL, connect-only retries, the mast catalogue,
the column selection), which this module does not import.

    client = Client.from_settings(config.settings)
    client.masts()                          -> the Nukissiorfiit masts (v1 metadata only)
    client.mast(name)                       -> one mast with its loggers (v2 metadata of its stations)
    default_logger(mast)                    -> the logger with the latest data
    client.daily(logger, start, end)        -> DailyResult (series: key -> DailySeries)
    client.raw(logger, start, end)          -> RawResult (series: key -> RawSeries)
    battery(series), ground_temperature(series), inclination(series), heading(series),
    sensor_temperature(series), weather(series, name)  -> [Selected, ...]

For the v3 page (PLAN_v3-layout_COMPLETE.md T2; one tab per installation of a station):

    client.station_model(station)           -> station_model(metadata_v2(station), station)
    station_model(meta, station)            -> installations, devices, comparison series (JSON)
    client.installation_daily(installation, start, end, logger_value=None)  -> DailyResult
    client.installation_raw(installation, start, end, logger_value=None, loggers=[entries])
                                            -> RawResult (per-logger requests, no installation=)
    client.filtered_daily/raw(station, start, end, sensor_names=..., timeseries_name=None,
                              installation=None, logger=None)                  -> Daily/RawResult
    split_by_logger(series, model)          -> [(device, series dict)], the parts of join.join

``logger`` is a catalogue logger value (``deveui:<deveui>`` or ``serial:<station>:<serial>``).

Errors: every problem with the API (not reachable, timeout, HTTP error with the API's JSON
error shape, an answer that is not the expected JSON, the download time budget used up)
raises ``ApiError``: ``str(error)`` is a text of texts.py for the page, ``error.reason`` the
technical cause. The client has then logged one WARNING with the reason. A 504 (the API's
statement timeout) and a read timeout fail after one request; only connection errors are
retried (``BACKEND_API_MAX_RETRIES``), since such a request never reached the API.

Requests: GET <root>/api/v1/metadata, GET <root>/api/v2/metadata?station= (per station), GET <root>/api/v2/measurements/daily
and .../raw with the logger's selector, ``start`` and ``end`` (no ``calibrated`` or
``include_masked``: the API's defaults apply); for v3 also /daily with ``installation`` (+ the
logger's selector) and both with ``station``/``installation`` + ``sensor_name__in`` (+
``timeseries_name``), chunked the same way, one request per chunk. An installation's /raw
(``installation_raw``) does not send ``installation``: that filter makes the API's /raw slow
(~9 s instead of ~0.3 s for a year of one logger), so it sends v2's per-logger request set
(the selected logger, or each logger of the installation whose period overlaps the range)
and keeps the installation's columns. <root> is BACKEND_API_BASE_URL without a
trailing "/", "/api/v1" or "/api/v2" (one WARNING when a suffix is stripped).

Chunks: /daily is split at 1 August into requests of ``daily_chunk_years`` hydrological years
(``daily_chunks``); /raw into requests of ``raw_chunk_years`` years counted from the start
(``raw_chunks``). The API's start and end are both inclusive, so a chunk ends one second before
the next one starts. Dates cover whole UTC days; datetimes (UTC if naive) give exactly
start..end, for a zoom window. At most ``max_parallel`` requests are in flight; after an error
the queued chunks are dropped. With a ``deadline`` (``client.deadline_in(seconds)``) no chunk is
started after it: the call then fails with texts.DOWNLOAD_TOO_LARGE.

Data shape: per column (API key, in the order of first appearance) its details dict from the
API (sensor_name, timeseries_name, datatype, unit, relative_z, ...) and numpy arrays: raw
``time`` (datetime64[ms], UTC) and ``value`` (float); daily ``time`` (datetime64[D]) and
``mean``/``min``/``max`` (float) and ``count`` (int). Only points with data are kept.

Metadata cache (T17): per Client, per key (v1; v2 per station). An entry younger than
METADATA_TTL_S (10 min) is served as it is; an older one is served as it is too, and a
background refresh of it is queued (stale-while-revalidate); a missing one is fetched at once
(the caller waits; errors raise ApiError; failures are not cached). A request for a key that
is already running is waited for, not sent twice.

Background worker: one thread per Client at most, started when something is queued and none
runs (never at import or construction: gunicorn imports the app with --preload and forks),
stopped when its queue is empty. It sends the queued metadata requests one at a time (never
two at once), skipping keys that became fresh. Queued are: stale entries (by _cached) and,
when the mast list or a mast's loggers are served, the v2 metadata of every included station
that is not fresh (warm_up), so another mast is instant and masts() can leave out masts
without data. A failed background request keeps the old entry, logs one WARNING and empties
the queue (the next page request queues again). Requests are only started by page requests:
an idle worker process makes none. ``start_thread(target)`` (default: a daemon thread) can be
replaced, e.g. by tests that run the worker themselves; it must not run ``target`` before it
returns. ``wait_background(timeout)`` waits for the worker to stop.

Nothing but plain attributes, a lock and its condition is created in the constructor; sessions
and thread pools are made per call.
"""
from __future__ import annotations

import dataclasses
import datetime as dt
import logging
import re
import threading
import time
from concurrent.futures import FIRST_EXCEPTION, ThreadPoolExecutor, wait

import numpy as np
import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

from . import texts

logger = logging.getLogger("nuki.v2.api")

METADATA_TTL_S = 600.0
HYDRO_YEAR_START_MONTH = 8          # 1 August, as webapp_grl_tsp
_TS_FORMAT = "%Y-%m-%dT%H:%M:%SZ"
_API_SUFFIX = re.compile(r"/api/v[12]$")


class ApiError(Exception):
    """An API problem. str(e) is the message for the page (texts.py); e.reason the cause."""

    def __init__(self, message: str, reason: str):
        super().__init__(message)
        self.reason = reason


# ---- results --------------------------------------------------------------------------------

@dataclasses.dataclass(frozen=True)
class RequestTiming:
    start: str          # the request's start parameter
    end: str            # the request's end parameter
    seconds: float      # wall time of the request, including reading the body
    bytes: int          # size of the JSON body (after transfer decompression)


@dataclasses.dataclass(frozen=True)
class RawSeries:
    details: dict       # the API's column details (key, sensor_name, timeseries_name, unit, ...)
    time: np.ndarray    # datetime64[ms], UTC, ascending
    value: np.ndarray   # float


@dataclasses.dataclass(frozen=True)
class DailySeries:
    details: dict
    time: np.ndarray    # datetime64[D], UTC days, ascending, unique
    mean: np.ndarray    # float
    min: np.ndarray     # float
    max: np.ndarray     # float
    count: np.ndarray   # int, measurements per day (> 0)


@dataclasses.dataclass(frozen=True)
class DailyResult:
    payloads: list          # the API JSON of each chunk, in time order
    requests: list          # RequestTiming per chunk, in time order
    wall_seconds: float     # from the first request sent to the last answer read
    series: dict            # key -> DailySeries (RawSeries in RawResult), first appearance order

    @property
    def request_seconds(self) -> float:
        return sum(r.seconds for r in self.requests)

    @property
    def bytes(self) -> int:
        return sum(r.bytes for r in self.requests)


class RawResult(DailyResult):
    """The /raw JSON of each chunk, timing, and series: key -> RawSeries."""


# ---- root URL and logger values -------------------------------------------------------------

def root_url(configured: str) -> tuple[str, bool]:
    """(root, stripped): BACKEND_API_BASE_URL without a trailing "/" and "/api/v1" or "/api/v2"."""
    root = configured.rstrip("/")
    stripped = _API_SUFFIX.sub("", root)
    return stripped.rstrip("/"), stripped != root


def logger_params(logger_value: str) -> dict:
    """Query parameters that select a catalogue logger (``deveui:...`` or ``serial:<station>:<serial>``;
    the API cannot combine a deveui with a station). ValueError for another value."""
    kind, _, rest = (logger_value or "").partition(":")
    if kind == "deveui" and rest:
        return {"deveui": rest}
    if kind == "serial":
        station, _, serial = rest.partition(":")
        if station and serial:
            return {"station": station, "serial": serial}
    raise ValueError(f"Invalid logger: {logger_value!r}")


# ---- chunks ---------------------------------------------------------------------------------

def _as_utc(t: dt.datetime) -> dt.datetime:
    return t.replace(tzinfo=dt.timezone.utc) if t.tzinfo is None else t.astimezone(dt.timezone.utc)


def _coerce(value):
    """A date or datetime; strings: "YYYY-MM-DD" is a date, other ISO 8601 a datetime (Z allowed)."""
    if isinstance(value, str):
        if len(value) == 10:
            return dt.date.fromisoformat(value)
        return dt.datetime.fromisoformat(value.replace("Z", "+00:00"))
    return value


def _bounds(start, end, now):
    """(first, last) UTC datetimes, whole seconds: dates cover whole days, datetimes are exact;
    last is at most now. Strings are read by _coerce."""
    start, end = _coerce(start), _coerce(end)
    now = _as_utc(now or dt.datetime.now(dt.timezone.utc)).replace(microsecond=0)
    if isinstance(start, dt.datetime):
        first = _as_utc(start).replace(microsecond=0)
    else:
        first = dt.datetime(start.year, start.month, start.day, tzinfo=dt.timezone.utc)
    if isinstance(end, dt.datetime):
        last = _as_utc(end).replace(microsecond=0)
    else:
        last = dt.datetime(end.year, end.month, end.day, tzinfo=dt.timezone.utc) + dt.timedelta(days=1, seconds=-1)
    return first, min(last, now)


def _pieces(first, last, next_boundary):
    out, lo = [], first
    while lo <= last:
        boundary = next_boundary(lo)
        hi = min(boundary - dt.timedelta(seconds=1), last)
        out.append((lo.strftime(_TS_FORMAT), hi.strftime(_TS_FORMAT)))
        lo = boundary
    return out


def daily_chunks(start, end, years: int, now: dt.datetime | None = None) -> list:
    """(start, end) request parameters covering start..end, split at 1 August into pieces of
    ``years`` hydrological years (webapp_grl_tsp's rule). Dates: the days start..end (both
    inclusive); datetimes (UTC if naive): exactly start..end. Consecutive pieces touch without
    overlap (end = next start - 1 s); the last ends at ``end`` or ``now``, whichever is earlier.
    Empty if the period lies after ``now`` or end is before start."""
    if years < 1:
        raise ValueError("years must be 1 or more")
    first, last = _bounds(start, end, now)

    def next_boundary(lo):
        hydro_year = lo.year if lo.month >= HYDRO_YEAR_START_MONTH else lo.year - 1
        return dt.datetime(hydro_year + years, HYDRO_YEAR_START_MONTH, 1, tzinfo=dt.timezone.utc)
    return _pieces(first, last, next_boundary)


def _add_years(when: dt.datetime, years: int) -> dt.datetime:
    try:
        return when.replace(year=when.year + years)
    except ValueError:      # 29 February -> 1 March
        return when.replace(year=when.year + years, month=3, day=1)


def _chunk_time(value) -> dt.datetime:
    """A chunk bound (ISO string with "Z", or a datetime) as an aware UTC datetime."""
    if isinstance(value, dt.datetime):
        return _as_utc(value)
    return _as_utc(dt.datetime.fromisoformat(str(value).replace("Z", "+00:00")))


def raw_chunks(start, end, years: int, now: dt.datetime | None = None) -> list:
    """As ``daily_chunks``, but in pieces of ``years`` years counted from the start (phase 1's
    rule; a Full view of one year up to its end date is one request)."""
    if years < 1:
        raise ValueError("years must be 1 or more")
    first, last = _bounds(start, end, now)
    return _pieces(first, last, lambda lo: _add_years(lo, years))


# ---- answers to series ----------------------------------------------------------------------

def _times_ms(strings) -> np.ndarray:
    return np.array([s[:-1] if s.endswith("Z") else s for s in strings], dtype="datetime64[ms]")


def _floats(values) -> np.ndarray:
    return np.array(values, dtype=float)      # None -> NaN


def _raw_series(payloads) -> dict:
    parts: dict = {}
    details: dict = {}
    for p in payloads:
        t = _times_ms(p["time"])
        for c, vals in zip(p["columns"], p["values"]):
            v = _floats(vals)
            ok = ~np.isnan(v)
            details.setdefault(c["key"], dict(c))
            parts.setdefault(c["key"], []).append((t[ok], v[ok]))
    out = {}
    for key, chunks_ in parts.items():
        t = np.concatenate([a for a, _ in chunks_])
        v = np.concatenate([b for _, b in chunks_])
        if len(t) > 1 and (np.diff(t) < np.timedelta64(0, "ms")).any():
            order = np.argsort(t, kind="stable")
            t, v = t[order], v[order]
        out[key] = RawSeries(details=details[key], time=t, value=v)
    return out


def _daily_series(payloads) -> dict:
    parts: dict = {}
    details: dict = {}
    for p in payloads:
        days = np.array(p["time"], dtype="datetime64[D]")
        vals = p["values"]
        for i, c in enumerate(p["columns"]):
            count = np.nan_to_num(_floats(vals["count"][i])).astype(np.int64)
            mean = _floats(vals["mean"][i])
            ok = (count > 0) & ~np.isnan(mean)
            lo, hi = _floats(vals["min"][i]), _floats(vals["max"][i])
            lo, hi = np.where(np.isnan(lo), mean, lo), np.where(np.isnan(hi), mean, hi)
            details.setdefault(c["key"], dict(c))
            parts.setdefault(c["key"], []).append((days[ok], mean[ok], lo[ok], hi[ok], count[ok]))
    out = {}
    for key, chunks_ in parts.items():
        d, mean, lo, hi, count = (np.concatenate(a) for a in zip(*chunks_))
        days, inverse = np.unique(d, return_inverse=True)
        if len(days) != len(d):     # a day in two chunks: merge, mean weighted by count
            n = np.zeros(len(days), dtype=np.int64)
            wsum = np.zeros(len(days))
            vmin, vmax = np.full(len(days), np.inf), np.full(len(days), -np.inf)
            np.add.at(n, inverse, count)
            np.add.at(wsum, inverse, mean * count)
            np.minimum.at(vmin, inverse, lo)
            np.maximum.at(vmax, inverse, hi)
            mean, lo, hi, count = wsum / n, vmin, vmax, n
        else:
            order = np.argsort(d, kind="stable")
            mean, lo, hi, count = mean[order], lo[order], hi[order], count[order]
        out[key] = DailySeries(details=details[key], time=days, mean=mean, min=lo, max=hi, count=count)
    return out


# ---- client ---------------------------------------------------------------------------------

def _start_daemon(target):
    """The default ``start_thread`` of a Client: ``target`` in a new daemon thread."""
    threading.Thread(target=target, name="mdb-metadata", daemon=True).start()


_V1 = ("v1",)       # metadata cache key of /api/v1/metadata; ("v2", station) for /api/v2/metadata


def _request_of(key):
    """(log name, path, params) of a metadata cache key."""
    if key == _V1:
        return "metadata", "/api/v1/metadata", None
    return "v2 metadata", "/api/v2/metadata", {"station": key[1]}


class Client:
    def __init__(self, base_url: str, timeout_s: float = 30.0, max_retries: int = 2,
                 backoff_factor: float = 0.5, max_parallel: int = 2, daily_chunk_years: int = 3,
                 raw_chunk_years: int = 1, station_pattern: str = r"^NUKI-SIS-M[0-9]+$",
                 clock=time.monotonic, start_thread=None):
        self.base_url, stripped = root_url(base_url)
        if stripped:
            logger.warning("BACKEND_API_BASE_URL %s ends with an API version; using the root %s "
                           "(set the root form to silence this warning)", base_url, self.base_url)
        self.timeout_s = timeout_s
        self.max_retries = max_retries
        self.backoff_factor = backoff_factor
        self.max_parallel = max_parallel
        self.daily_chunk_years = daily_chunk_years
        self.raw_chunk_years = raw_chunk_years
        self.station_regex = re.compile(station_pattern)
        self._clock = clock
        # how the background worker is started: start_thread(target) (default: a daemon
        # thread, created when first needed, never here: gunicorn forks after the import)
        self._start_thread = start_thread or _start_daemon
        self._lock = threading.Lock()
        self._idle = threading.Condition(self._lock)    # notified when the worker stops
        self._cache = {}                # metadata key (_V1 or ("v2", station)) -> (clock time, JSON)
        self._fetching = {}             # metadata key -> threading.Event, while a request for it runs
        self._queue = []                # metadata keys for the background worker, in order
        self._worker = False            # the background worker is started and not yet stopped

    @classmethod
    def from_settings(cls, settings, **kwargs) -> "Client":
        return cls(settings.backend_api_base_url, settings.backend_api_timeout_seconds,
                   settings.backend_api_max_retries, settings.backend_api_backoff_factor,
                   settings.backend_api_max_parallel, settings.backend_api_daily_chunk_years,
                   settings.backend_api_raw_chunk_years, settings.nuki_station_pattern, **kwargs)

    def clear_cache(self):
        with self._lock:
            self._cache.clear()

    def deadline_in(self, seconds: float) -> float:
        """A deadline for daily()/raw(), ``seconds`` from now (on the client's clock)."""
        return self._clock() + seconds

    # ---- transport ----

    def _session(self) -> requests.Session:
        # R1: connection errors are retried (the request never reached the API); a read
        # timeout (read=False: re-raised as requests' ReadTimeout) and any HTTP status (no
        # status_forcelist) are not, so a 504 or a slow query costs the API one request.
        retry = Retry(total=self.max_retries, connect=self.max_retries, read=False, status=0, other=0,
                      backoff_factor=self.backoff_factor, allowed_methods=["GET"],
                      respect_retry_after_header=False, raise_on_status=False)
        adapter = HTTPAdapter(max_retries=retry)
        session = requests.Session()
        session.mount("http://", adapter)
        session.mount("https://", adapter)
        return session

    def _get(self, path: str, params: dict | None = None):
        """(JSON object, seconds, bytes) of one GET <root><path>; raises ApiError (not logged here)."""
        url = self.base_url + path
        t0 = time.perf_counter()
        try:
            with self._session() as session:
                r = session.get(url, params=params, timeout=self.timeout_s)
                body = r.content
        except requests.Timeout:
            raise ApiError(texts.API_TIMEOUT, f"timeout after {self.timeout_s:g} s") from None
        except requests.RequestException as e:
            raise ApiError(texts.API_UNREACHABLE, f"{type(e).__name__}: {e}") from None
        seconds = time.perf_counter() - t0
        if not 200 <= r.status_code < 300:
            code, message = None, None
            try:
                err = r.json().get("error") or {}
                code, message = err.get("code"), err.get("message")
            except (ValueError, AttributeError):
                pass
            reason = f"HTTP {r.status_code} {code or ''} {message or body[:200]!r}".strip()
            if r.status_code == 504:
                raise ApiError(texts.API_TIMEOUT, reason)
            detail = f"{message} ({code}, HTTP {r.status_code})" if message else f"HTTP {r.status_code}"
            raise ApiError(texts.API_ERROR.format(detail=detail), reason)
        try:
            data = r.json()
        except ValueError:
            raise ApiError(texts.API_INVALID, f"invalid JSON ({len(body)} bytes)") from None
        if not isinstance(data, dict):
            raise ApiError(texts.API_INVALID, f"JSON {type(data).__name__}, not an object")
        return data, seconds, len(body)

    # ---- metadata cache (stale-while-revalidate) and the background worker ----

    def _fresh(self, key) -> bool:
        """The key has a cache entry younger than METADATA_TTL_S (call with the lock held)."""
        hit = self._cache.get(key)
        return hit is not None and self._clock() - hit[0] < METADATA_TTL_S

    def _request(self, key, background=False):
        """One metadata request for ``key``; the answer goes into the cache. Raises ApiError
        after one WARNING (a background refresh: the cached entry, if any, is kept)."""
        what, path, params = _request_of(key)
        try:
            data, seconds, size = self._get(path, params)
        except ApiError as e:
            logger.warning("API %s %sfailed: %s (%s%s %s)", what, "refresh " if background else "",
                           e.reason, self.base_url, path, params or "")
            raise
        logger.info("API %s%s: %.2f s, %d bytes", what, " (background)" if background else "", seconds, size)
        with self._lock:
            self._cache[key] = (self._clock(), data)
        return data

    def _cached(self, key):
        """The metadata of ``key``: a cache entry younger than 10 minutes as it is; an older
        one as it is too, with a background refresh queued (stale-while-revalidate); none:
        fetched now (raises ApiError; failures are not cached). A request for the key already
        running (the background worker) is waited for instead of sent twice."""
        while True:
            with self._lock:
                hit = self._cache.get(key)
                if hit is not None:
                    if not self._fresh(key):
                        self._enqueue([key])
                    return hit[1]
                running = self._fetching.get(key)
                if running is None:
                    done = self._fetching[key] = threading.Event()
                    break
            running.wait()      # the request has a timeout; then the cache has it, or not
        try:
            return self._request(key)
        finally:
            with self._lock:
                self._fetching.pop(key, None)
            done.set()

    def _enqueue(self, keys):
        """Queue metadata keys for the background worker (each at most once, none that is
        being fetched) and start the worker if it is not running (call with the lock held)."""
        for key in keys:
            if key not in self._queue and key not in self._fetching:
                self._queue.append(key)
        if self._queue and not self._worker:
            self._worker = True
            try:
                self._start_thread(self._work)
            except Exception as e:  # noqa: BLE001  (e.g. no thread available: serve without)
                self._worker = False
                self._queue.clear()
                logger.warning("API metadata: background worker not started: %s: %s", type(e).__name__, e)

    def _work(self):
        """The background worker: the queued keys one at a time (never two of its requests at
        once), each unless it is fresh or fetched by a request meanwhile. A failure keeps the
        cached entry (one WARNING) and drops the rest of the queue: the next page request
        queues them again. Stops when the queue is empty."""
        while True:
            with self._lock:
                key = None
                while self._queue:
                    candidate = self._queue.pop(0)
                    if candidate not in self._fetching and not self._fresh(candidate):
                        key = candidate
                        break
                if key is None:
                    self._worker = False
                    self._idle.notify_all()
                    return
                done = self._fetching[key] = threading.Event()
            try:
                self._request(key, background=True)
            except Exception as e:      # noqa: BLE001  (ApiError is logged; nothing may kill the worker silently)
                if not isinstance(e, ApiError):
                    logger.exception("API metadata background request %s failed", key)
                with self._lock:
                    self._queue.clear()
            finally:
                with self._lock:
                    self._fetching.pop(key, None)
                done.set()

    def wait_background(self, timeout: float | None = None) -> bool:
        """Wait until the background worker has stopped (True), or ``timeout`` seconds (False)."""
        with self._idle:
            return self._idle.wait_for(lambda: not self._worker, timeout)

    def warm_up(self):
        """Queue the v2 metadata of every included station that is not fresh in the cache for
        the background worker (from the cached v1 metadata; nothing without it), in mast
        order. Never waits for a request."""
        with self._lock:
            hit = self._cache.get(_V1)
            if hit is None:
                return
            try:
                groups = self._stations(hit[1])
            except (KeyError, TypeError, ValueError, AttributeError):
                return
            keys = [("v2", ident) for _label, ident in sorted(groups.items(), key=lambda g: _mast_sort_key(g[0]))]
            self._enqueue([k for k in keys if not self._fresh(k)])

    def metadata_v1(self) -> dict:
        """GET /api/v1/metadata (whole database), cached for 10 minutes (stale-while-revalidate
        after that; failures are not cached)."""
        return self._cached(_V1)

    def metadata_v2(self, station: str) -> dict:
        """GET /api/v2/metadata?station=<identifier>, cached per station as metadata_v1."""
        return self._cached(("v2", station))

    # ---- mast catalogue ----

    def _stations(self, meta: dict) -> dict:
        """{mast label: station identifier} of the v1 metadata: the stations whose identifier
        fully matches NUKI_STATION_PATTERN, one mast per station. Should two stations give
        the same mast label, the lower identifier is kept and a warning names both."""
        out: dict = {}
        for station in meta.get("stations") or []:
            ident = station.get("identifier")
            if not ident or not self.station_regex.fullmatch(ident):
                continue
            label = _mast_label(station.get("name") or ident)
            other = out.get(label)
            if other is not None:
                keep, skip = sorted((other, ident))
                logger.warning("Stations %s and %s have the same mast label %s: showing %s only",
                               other, ident, label, keep)
                out[label] = keep
                continue
            out[label] = ident
        return out

    def _known_empty(self, ident) -> bool:
        """The station's v2 metadata is cached (of any age) and has no logger with data."""
        with self._lock:
            hit = self._cache.get(("v2", ident))
        if hit is None:
            return False
        try:
            return not _station_loggers(ident, hit[1])
        except (KeyError, TypeError, ValueError, AttributeError):
            return False        # unknown: shown (its logger request will say what is wrong)

    def masts(self) -> list:
        """The Nukissiorfiit masts, from /api/v1/metadata alone, sorted by mast number:

            [{"name": "NUKI-SIS-M6", "station_identifiers": ["NUKI-SIS-M6"]}, ...]

        Stations: identifier fully matches NUKI_STATION_PATTERN; each is one mast. A mast
        is left out only when the cached v2 metadata of its station is known to have no
        logger with data (this never asks for v2 metadata). Queues the background
        warm-up of the stations' v2 metadata (warm_up). Raises ApiError."""
        meta = self.metadata_v1()
        try:
            groups = self._stations(meta)
        except (KeyError, TypeError, ValueError, AttributeError) as e:
            logger.warning("API metadata has an unexpected shape: %s: %s", type(e).__name__, e)
            raise ApiError(texts.API_INVALID, f"metadata shape: {e}") from None
        masts = [{"name": label, "station_identifiers": [ident]} for label, ident in groups.items()
                 if not self._known_empty(ident)]
        masts.sort(key=lambda m: _mast_sort_key(m["name"]))
        self.warm_up()
        return masts

    def mast(self, name: str):
        """One mast of masts() with its loggers, or None for an unknown name:

            {"name": "NUKI-SIS-M6", "station_identifiers": ["NUKI-SIS-M6"],
             "loggers": [{"value": "deveui:..." | "serial:<station>:<serial>",
                          "label": "<display name> (<serial or deveui>), <first> to <last>",
                          "station": "<identifier>",
                          "first": "YYYY-MM-DDTHH:MM:SSZ", "last": "YYYY-MM-DDTHH:MM:SSZ"}, ...]}

        Loggers (by first measurement) come from the v2 metadata of the mast's station only;
        loggers without measurements are left out. Then queues the
        background warm-up of the other stations. Raises ApiError."""
        meta = self.metadata_v1()
        try:
            ident = self._stations(meta).get(name)
            if ident is None:
                return None
            loggers = _station_loggers(ident, self.metadata_v2(ident))
        except (KeyError, TypeError, ValueError, AttributeError) as e:
            logger.warning("API metadata has an unexpected shape: %s: %s", type(e).__name__, e)
            raise ApiError(texts.API_INVALID, f"metadata shape: {e}") from None
        loggers.sort(key=lambda lg: (lg["first"] or "", lg["value"]))
        self.warm_up()
        return {"name": name, "station_identifiers": [ident], "loggers": loggers}

    # ---- measurements ----

    def _chunk(self, kind: str, params: dict, start: str, end: str, deadline):
        if deadline is not None and self._clock() >= deadline:
            raise ApiError(texts.DOWNLOAD_TOO_LARGE, f"time budget used up before the {kind} chunk {start}..{end}")
        data, seconds, size = self._get(f"/api/v2/measurements/{kind}", {**params, "start": start, "end": end})
        _check_shape(kind, data)
        return data, RequestTiming(start, end, seconds, size)

    def _fetch(self, kind: str, params: dict, pieces: list, deadline=None):
        """(payloads, timings, wall seconds) of the chunk requests, at most max_parallel at
        once; no chunk is started after ``deadline`` (client clock). Raises ApiError (one
        WARNING logged); after an error the queued chunks are dropped."""
        return self._fetch_tasks(kind, [(params, piece) for piece in pieces], deadline)

    def _fetch_tasks(self, kind: str, tasks: list, deadline=None):
        """``_fetch`` of [(params, (start, end)), ...]: requests with different parameters (one
        request set per logger) through one parallel cap, results in the order of ``tasks``."""
        t0 = time.perf_counter()
        results: list = [None] * len(tasks)
        try:
            if len(tasks) == 1:
                results[0] = self._chunk(kind, tasks[0][0], *tasks[0][1], deadline)
            elif tasks:
                pool = ThreadPoolExecutor(max_workers=min(self.max_parallel, len(tasks)),
                                          thread_name_prefix="mdb-api")
                try:
                    futures = {pool.submit(self._chunk, kind, params, s, e, deadline): i
                               for i, (params, (s, e)) in enumerate(tasks)}
                    done, _ = wait(futures, return_when=FIRST_EXCEPTION)
                    for f in done:
                        if f.exception() is not None:
                            raise f.exception()
                    for f, i in futures.items():
                        results[i] = f.result()
                finally:
                    # after an error: drop the queued chunks, do not wait for running ones
                    pool.shutdown(wait=False, cancel_futures=True)
        except ApiError as e:
            span = f"{min(p[0] for _q, p in tasks)}..{max(p[1] for _q, p in tasks)}" if tasks else "-"
            described = "; ".join(dict.fromkeys(_describe(q) for q, _p in tasks)) or "-"
            logger.warning("API %s failed: %s (%s, %s, %d request(s))",
                           kind, e.reason, described, span, len(tasks))
            raise
        wall = time.perf_counter() - t0
        return [r[0] for r in results], [r[1] for r in results], wall

    def daily(self, logger_value: str, start, end, now: dt.datetime | None = None,
              deadline: float | None = None) -> DailyResult:
        """The daily aggregates of start..end (dates: whole days, inclusive; datetimes: exact)
        of one catalogue logger, in daily_chunk_years hydrological-year chunks. Raises ApiError
        (ValueError for an invalid logger value)."""
        params = logger_params(logger_value)
        pieces = daily_chunks(start, end, self.daily_chunk_years, now)
        payloads, timings, wall = self._fetch("daily", params, pieces, deadline)
        return DailyResult(payloads, timings, wall, _daily_series(payloads))

    def raw(self, logger_value: str, start, end, now: dt.datetime | None = None,
            deadline: float | None = None) -> RawResult:
        """Every measurement of start..end of one catalogue logger, in raw_chunk_years chunks
        from the start. Dates cover whole days (inclusive); datetimes (UTC if naive) give
        exactly start..end, so a zoom window of minutes is one request. Raises ApiError."""
        params = logger_params(logger_value)
        pieces = raw_chunks(start, end, self.raw_chunk_years, now)
        payloads, timings, wall = self._fetch("raw", params, pieces, deadline)
        return RawResult(payloads, timings, wall, _raw_series(payloads))

    # ---- v3: station model, installation and filtered fetches (PLAN_v3-layout_COMPLETE.md T2) ----

    def station_model(self, station: str) -> dict:
        """``station_model`` of the station's cached v2 metadata (see there). Raises ApiError
        (also for metadata of an unexpected shape, with one WARNING)."""
        meta = self.metadata_v2(station)
        try:
            return station_model(meta, station)
        except (KeyError, TypeError, ValueError, AttributeError) as e:
            logger.warning("API metadata has an unexpected shape: %s: %s", type(e).__name__, e)
            raise ApiError(texts.API_INVALID, f"metadata shape: {e}") from None

    def _scoped(self, kind: str, params: dict, start, end, now, deadline):
        pieces = (daily_chunks if kind == "daily" else raw_chunks)(
            start, end, self.daily_chunk_years if kind == "daily" else self.raw_chunk_years, now)
        payloads, timings, wall = self._fetch(kind, params, pieces, deadline)
        if kind == "daily":
            return DailyResult(payloads, timings, wall, _daily_series(payloads))
        return RawResult(payloads, timings, wall, _raw_series(payloads))

    def installation_daily(self, installation: str, start, end, logger_value: str | None = None,
                           now: dt.datetime | None = None, deadline: float | None = None) -> DailyResult:
        """The daily aggregates of start..end of one installation (``installation=``), in
        daily_chunk_years chunks as ``daily``; with ``logger_value``, narrowed to that logger
        (its serial(+station) or deveui added). Keys: "<serial>__..." / "device<id>__..."
        (plain with a deveui logger); ``split_by_logger`` gives per-logger dicts for join.py.
        Raises ApiError (ValueError for an invalid logger value). (/raw does not use
        ``installation=``: see ``installation_raw``.)"""
        return self._scoped("daily", installation_params(installation, logger_value), start, end, now, deadline)

    def installation_raw(self, installation: str, start, end, logger_value: str | None = None, *,
                         loggers=None, now: dt.datetime | None = None,
                         deadline: float | None = None) -> RawResult:
        """Every measurement of start..end of one installation, WITHOUT ``installation=``: the
        API's installation filter makes /raw slow (it joins the sensors in the measurement
        query: ~9 s instead of ~0.3 s for a year of one logger), so the loggers are fetched
        whole, as v2 fetches them, and only the installation's columns are kept.

        - ``logger_value`` (a single logger): exactly v2's ``raw`` request set of that logger
          (``logger_params``: serial -> station + serial, deveui -> deveui) for start..end.
        - else ``loggers`` (catalogue logger entries with "value", "first", "last", e.g. the
          station model's devices that recorded the installation): one such request set per
          logger whose days (first..last, whole UTC days) overlap start..end (``logger_overlap``);
          a logger that does not overlap makes no request. Each set holds the raw chunks of the
          whole start..end that overlap the logger's days, unclipped to those days (v2's All
          loggers load clips; a Full load or zoom is one chunk, so one request): the rows are the same
          (a logger has no data outside its days), but on monitoring_db a window that starts
          near a logger's first measurement can take ~4 s instead of ~0.2 s (query plan, roadmap
          R14; measured 2026-12-05). All request sets go through one parallel cap.

        Chunked as ``raw`` (raw_chunk_years from each set's start). Kept: the columns whose
        details ``installation`` equals ``installation`` (a column without that field, from an
        API without installations, or a device's health or unattached sensors (null) is
        dropped: it belongs to no installation tab). Keys: "<serial>__..." (the API's station
        mode, serial loggers) or "<deveui>__..." (prefixed here), so the loggers' keys stay
        apart; ``split_by_logger`` splits the result by the details' recording device as for
        the other fetches. ``payloads``/``requests`` are those of every request, in logger then
        chunk order. No logger and no request: an empty RawResult. Raises ApiError (ValueError
        for an invalid logger value or no installation)."""
        if not installation:
            raise ValueError("installation is required")
        if logger_value:
            sets = [(logger_params(logger_value), raw_chunks(start, end, self.raw_chunk_years, now))]
        else:
            sets = []
            for lg in loggers or []:
                part = logger_overlap(lg, start, end, now)
                if part is None:
                    continue
                # the window's own chunks, unclipped (R14), only those that overlap the logger's days
                pieces = [c for c in raw_chunks(start, end, self.raw_chunk_years, now)
                          if _chunk_time(c[0]) <= part[1] and _chunk_time(c[1]) >= part[0]]
                sets.append((logger_params(lg["value"]), pieces))
        tasks = [(params, piece) for params, pieces in sets for piece in pieces]
        payloads, timings, wall = self._fetch_tasks("raw", tasks, deadline)
        series: dict = {}
        i = 0
        for params, pieces in sets:
            own = _raw_series(payloads[i:i + len(pieces)])
            i += len(pieces)
            for key, s in own.items():
                if s.details.get("installation") != installation:
                    continue
                if "deveui" in params:
                    key = f"{params['deveui']}__{key}"
                    s = dataclasses.replace(s, details=dict(s.details, key=key))
                series[key] = s
        return RawResult(payloads, timings, wall, series)

    def filtered_daily(self, station: str, start, end, *, sensor_names, timeseries_name: str | None = None,
                       installation: str | None = None, logger: str | None = None,
                       now: dt.datetime | None = None, deadline: float | None = None) -> DailyResult:
        """The daily aggregates of the series of ``sensor_names`` (``sensor_name__in``),
        optionally one ``timeseries_name``, of a station (or of one ``installation`` of it),
        optionally narrowed to one ``logger``; chunked as ``daily`` (one request per chunk).
        ``client.filtered_daily(start=..., end=..., **item["fetch"])`` fetches a
        ``station_model`` series item. Raises ApiError (ValueError for an invalid logger or no
        sensor name)."""
        params = filtered_params(station, sensor_names, timeseries_name, installation, logger)
        return self._scoped("daily", params, start, end, now, deadline)

    def filtered_raw(self, station: str, start, end, *, sensor_names, timeseries_name: str | None = None,
                     installation: str | None = None, logger: str | None = None,
                     now: dt.datetime | None = None, deadline: float | None = None) -> RawResult:
        """As ``filtered_daily``, every measurement, chunked as ``raw``."""
        params = filtered_params(station, sensor_names, timeseries_name, installation, logger)
        return self._scoped("raw", params, start, end, now, deadline)


def _aligned(arrays, columns, times) -> bool:
    return (isinstance(arrays, list) and len(arrays) == len(columns)
            and all(isinstance(v, list) and len(v) == len(times) for v in arrays))


def _check_shape(kind: str, data: dict):
    times, columns, values = data.get("time"), data.get("columns"), data.get("values")
    if not isinstance(times, list) or not isinstance(columns, list) \
            or not all(isinstance(c, dict) and isinstance(c.get("key"), str) and c["key"] for c in columns):
        raise ApiError(texts.API_INVALID, f"{kind} answer without time list and keyed columns")
    if kind == "raw":
        ok = _aligned(values, columns, times)
    else:
        ok = isinstance(values, dict) and all(_aligned(values.get(k), columns, times)
                                              for k in ("mean", "min", "max", "count"))
    if not ok:
        raise ApiError(texts.API_INVALID, f"{kind} values are not one array per column aligned with time")


def _describe(params: dict) -> str:
    return " ".join(f"{k}={v}" for k, v in params.items())


# ---- mast catalogue helpers (from db_connector) ---------------------------------------------

_MAST_PREFIX = "Nukissiorfiit "


def _mast_label(name: str) -> str:
    label = name[len(_MAST_PREFIX):] if name.startswith(_MAST_PREFIX) else name
    return label.strip() or name


def _mast_sort_key(label: str):
    m = re.search(r"\d+", label)
    return (0, int(m.group()), label) if m else (1, 0, label)


def _logger_entry(station: str, device: dict):
    serial = (device.get("serial") or "").strip()
    deveui = (device.get("deveui") or "").strip()
    if serial:
        value, ident = f"serial:{station}:{serial}", serial
    elif deveui:
        value, ident = f"deveui:{deveui}", deveui
    else:
        return None
    first = device.get("first_measurement_time")
    last = device.get("last_measurement_time")
    display = device.get("display_name") or "Logger"
    label = f"{display} ({ident}), {(first or '')[:10]} to {last[:10]}"
    return {"value": value, "label": label, "station": station, "first": first, "last": last}


def _station_loggers(station: str, meta: dict) -> list:
    """The logger entries of one station's v2 metadata: devices with measurements only."""
    out = []
    for device in meta.get("recording_devices") or []:
        if not device.get("last_measurement_time"):
            continue
        entry = _logger_entry(station, device)
        if entry is not None:
            out.append(entry)
    return out


def default_logger(mast: dict):
    """The logger of a catalogue mast with the latest last measurement (None if it has none)."""
    loggers = mast.get("loggers") or []
    if not loggers:
        return None
    return max(loggers, key=lambda lg: lg["last"])      # YYYY-MM-DDTHH:MM:SSZ sorts as time


# ---- v3: station model and request parameters (no HTTP; PLAN_v3-layout_COMPLETE.md T2) ----------------

KIND_ORDER = ("borehole", "mast")       # tab order; other kinds after these, "Recording devices" last
INSTALLATION_PREFIX = {"borehole": "Borehole {label}", "mast": "Mast {label}"}
SINGLE_MAST_PREFIX = "Mast"             # the only mast of a station, without a name
PICK_SEPARATOR = " · "

# Picker labels of known series (the v2 metadata has no unit or datatype: the units are those
# the page shows, after its conversions, e.g. pressure in kPa). Other series: "<sensor> <series>".
SERIES_LABELS = {
    "AirTemp": f"{texts.ROW_AIR} (°C)",
    "RelHum": f"{texts.ROW_HUMIDITY} (%)",
    "BarometricPressure": f"{texts.ROW_PRESSURE} (kPa)",
    "XAngle": "Inclination X (°)",
    "YAngle": "Inclination Y (°)",
    "RollAngle": "Inclination roll (°)",
    "PitchAngle": "Inclination pitch (°)",
    "CompassHeading": f"{texts.ROW_HEADING} (°)",
    "SensorTemp": f"{texts.ROW_SENSOR_TEMPERATURE} (°C)",
    "BatteryVoltage": f"{texts.ROW_BATTERY} (V)",
}
_SERIES_ORDER = {name: i for i, name in enumerate(("GroundTemperature", *SERIES_LABELS))}


def installation_params(installation: str, logger_value: str | None = None) -> dict:
    """Query parameters of one installation, narrowed to a catalogue logger if given."""
    if not installation:
        raise ValueError("installation is required")
    params = {"installation": installation}
    if logger_value:
        params.update(logger_params(logger_value))
    return params


def logger_overlap(logger_entry: dict, start, end, now: dt.datetime | None = None):
    """(lo, hi) UTC datetimes: the part of start..end (dates: whole days; datetimes: exact, as
    the chunk functions read them) within the logger's days (its "first" (else "last") to
    "last" date, whole UTC days, as v2's ``overlapping``/``window_items``); None if they do
    not overlap or the logger has no period."""
    first, last = logger_entry.get("first") or logger_entry.get("last"), logger_entry.get("last")
    if not first or not last:
        return None
    try:
        d0, d1 = dt.date.fromisoformat(str(first)[:10]), dt.date.fromisoformat(str(last)[:10])
    except ValueError:
        return None
    lo, hi = _bounds(start, end, now)
    lo = max(lo, dt.datetime(d0.year, d0.month, d0.day, tzinfo=dt.timezone.utc))
    hi = min(hi, dt.datetime(d1.year, d1.month, d1.day, tzinfo=dt.timezone.utc) + dt.timedelta(days=1, seconds=-1))
    return (lo, hi) if lo <= hi else None


def filterable(sensor_name) -> bool:
    """Whether a sensor name can go into ``sensor_name__in`` (``filtered_params``): not empty,
    no comma (the API splits the list on commas)."""
    return bool(sensor_name) and "," not in str(sensor_name)


def filtered_params(station: str, sensor_names, timeseries_name: str | None = None,
                    installation: str | None = None, logger_value: str | None = None) -> dict:
    """Query parameters of a filtered fetch: ``installation`` (if given) or ``station``, narrowed
    to a catalogue logger (a deveui logger replaces the station: the API cannot combine them),
    ``sensor_name__in`` and optionally ``timeseries_name``."""
    names = [sensor_names] if isinstance(sensor_names, str) else list(sensor_names or [])
    names = [n for n in names if n]
    if not names:
        raise ValueError("at least one sensor name is required")
    if any("," in n for n in names):
        raise ValueError(f"sensor names with a comma cannot be filtered: {names!r}")
    params = {"installation": installation} if installation else {"station": station}
    if logger_value:
        lp = logger_params(logger_value)
        if "deveui" in lp:
            params.pop("station", None)
        params.update(lp)
    params["sensor_name__in"] = ",".join(dict.fromkeys(names))
    if timeseries_name:
        params["timeseries_name"] = timeseries_name
    return params


def _series_label(ts_name: str, sensor: dict) -> str:
    if ts_name == "GroundTemperature" and sensor.get("relative_z") is not None:
        return f"{float(sensor['relative_z']):+0.2f} m"     # as ground_temperature()
    if ts_name in SERIES_LABELS:
        return SERIES_LABELS[ts_name]
    name = sensor.get("name")
    return f"{name} {ts_name}" if name and name != ts_name else ts_name


def _installation_sort_key(inst: dict):
    kind = inst.get("kind")
    rank = KIND_ORDER.index(kind) if kind in KIND_ORDER else len(KIND_ORDER)
    commissioned = inst.get("commissioned_at")
    return (rank, commissioned is None, commissioned or "", inst.get("identifier") or "")


def station_model(meta: dict, station: str) -> dict:
    """The installations, devices and series of one station's v2 metadata, as plain JSON data
    (for a dcc.Store; no HTTP):

        {"station": "<identifier>",
         "installations": [{"identifier", "kind", "name", "label" (name or identifier),
                            "prefix" (picker group: "Borehole SIS2024-03", "Mast", ...),
                            "commissioned_at", "decommissioned_at",
                            "loggers": [logger values of the devices with sensors there],
                            "sensors": [sensor, ...]}, ...],
         "devices": [{"id", "value", "label", "display_name", "station", "first", "last",
                      "installations": [identifiers], "firsts": {identifier: the device's
                      first measurement at that installation (the earliest
                      first_measurement_time of its sensors' time series there; none without
                      those times)}, "lasts": {identifier: its last measurement there (the
                      latest last_measurement_time), likewise},
                      "sensors": [sensor, ...] (device sensors)}, ...],
         "series": [{"value", "label", "scope", "fetch", "loggers"}, ...]}

    Installations: boreholes, then masts, then other kinds; within a kind by commissioned_at
    (unset last), then identifier. Devices: those with measurements and a logger value (as
    the logger selector, ``_logger_entry``: "value", "label", "station", "first", "last" are
    the logger entry, so a device is a catalogue logger for join.py), by first measurement.
    A sensor: {"name", "type", "relative_z", "role", "installation", "logger",
    "timeseries": [names]}. A device's sensors are those without an installation (null, or
    no such key: an older API), whatever their role; a sensor at an installation (also a
    health one) belongs to that installation's tab (plan, Assumptions). Sensors of devices
    without measurements are left out.

    Series (the "Compare with..." options), ordered installations then devices, within one
    by quantity (ground temperatures shallow to deep): one item per (scope, sensor name,
    series name) with data, for the sensor names a filtered fetch accepts (``filterable``: no
    comma); "value" "<scope>|<sensor>|<series>", "label" "<prefix> ·
    <series label>" (e.g. "Mast · Air temperature (°C)", "Borehole SIS2024-03 · -0.10 m",
    "CR300_M9 · Battery voltage (V)"), "scope" "installation:<identifier>" or
    "device:<logger value>", "loggers" the logger values that recorded it (device order), "fetch" the
    keyword arguments of ``Client.filtered_daily``/``filtered_raw`` (station, installation
    (None for a device), sensor_names, timeseries_name, logger (the device's for a device
    item, else None: the caller sets the selected logger))."""
    stations = [s for s in meta.get("stations") or [] if s.get("identifier") == station]
    installs = list((stations[0].get("installations") if stations else None) or [])
    installs.sort(key=_installation_sort_key)

    entries = {}        # device id -> device dict (with measurements and a logger value)
    for device in meta.get("recording_devices") or []:
        if not device.get("last_measurement_time"):
            continue
        entry = _logger_entry(station, device)
        if entry is not None:
            entries[device["id"]] = dict(entry, id=device["id"], display_name=device.get("display_name"),
                                         installations=[], firsts={}, lasts={}, sensors=[])
    devices = sorted(entries.values(), key=lambda d: (d["first"] or "", d["value"]))

    with_data = {}      # sensor id -> [series names with data], in metadata order
    sensor_first = {}   # sensor id -> the earliest first_measurement_time of its series
    sensor_last = {}    # sensor id -> the latest last_measurement_time of its series
    for ts in meta.get("timeseries") or []:
        first, last = ts.get("first_measurement_time"), ts.get("last_measurement_time")
        if first and (ts.get("sensor_id") not in sensor_first or first < sensor_first[ts.get("sensor_id")]):
            sensor_first[ts.get("sensor_id")] = first       # YYYY-MM-DDTHH:MM:SSZ sorts as time
        if last and (ts.get("sensor_id") not in sensor_last or last > sensor_last[ts.get("sensor_id")]):
            sensor_last[ts.get("sensor_id")] = last
        if "last_measurement_time" in ts and not ts.get("last_measurement_time"):
            continue
        with_data.setdefault(ts.get("sensor_id"), []).append(ts["name"])

    known = {i["identifier"] for i in installs}
    by_install: dict = {i["identifier"]: [] for i in installs}
    for s in meta.get("sensors") or []:
        device = entries.get(s.get("recording_device_id"))
        if device is None:
            continue
        inst = s.get("installation")
        sensor = {"name": s.get("name"), "type": s.get("type"), "relative_z": s.get("relative_z"),
                  "role": s.get("role"), "installation": inst, "logger": device["value"],
                  "timeseries": with_data.get(s.get("id"), [])}
        if inst and inst in known:
            by_install[inst].append(sensor)
            if inst not in device["installations"]:
                device["installations"].append(inst)
            first = sensor_first.get(s.get("id"))
            if first and (inst not in device["firsts"] or first < device["firsts"][inst]):
                device["firsts"][inst] = first
            last = sensor_last.get(s.get("id"))
            if last and (inst not in device["lasts"] or last > device["lasts"][inst]):
                device["lasts"][inst] = last
        else:       # no installation, or one the station does not list: shown with the device
            device["sensors"].append(sensor)

    n_masts = sum(1 for i in installs if i.get("kind") == "mast")
    installations = []
    for i in installs:
        ident, kind = i["identifier"], i.get("kind")
        label = i.get("name") or ident
        if i.get("name"):
            prefix = i["name"]
        elif kind == "mast" and n_masts == 1:
            prefix = SINGLE_MAST_PREFIX
        else:
            prefix = INSTALLATION_PREFIX.get(kind, f"{(kind or '').capitalize()} {{label}}").format(label=label).strip()
        sensors = by_install[ident]
        installations.append({
            "identifier": ident, "kind": kind, "name": i.get("name"), "label": label, "prefix": prefix,
            "commissioned_at": i.get("commissioned_at"), "decommissioned_at": i.get("decommissioned_at"),
            "loggers": [d["value"] for d in devices if ident in d["installations"]],
            "sensors": sensors,
        })

    series = []
    for inst in installations:
        series += _scope_items(f"installation:{inst['identifier']}", inst["prefix"], inst["sensors"],
                               station, inst["identifier"], None)
    for d in devices:
        series += _scope_items(f"device:{d['value']}", d["display_name"] or d["value"], d["sensors"],
                               station, None, d["value"])
    rank = {d["value"]: n for n, d in enumerate(devices)}
    for it in series:
        it["loggers"].sort(key=rank.__getitem__)
    return {"station": station, "installations": installations, "devices": devices, "series": series}


def _scope_items(scope, prefix, sensors, station, installation, logger_value) -> list:
    """The series items of one scope (see station_model)."""
    items: dict = {}
    for s in sensors:
        if not filterable(s.get("name")):       # cannot be fetched filtered (filtered_params)
            continue
        for ts_name in s["timeseries"]:
            key = (s["name"], ts_name)
            item = items.get(key)
            if item is None:
                item = items[key] = {
                    "value": f"{scope}|{s['name']}|{ts_name}", "label": _series_label(ts_name, s),
                    "scope": scope, "loggers": [],
                    "fetch": {"station": station, "installation": installation, "sensor_names": [s["name"]],
                              "timeseries_name": ts_name, "logger": logger_value},
                    "_sort": (_SERIES_ORDER.get(ts_name, len(_SERIES_ORDER)),
                              -float(s["relative_z"]) if ts_name == "GroundTemperature"
                              and s.get("relative_z") is not None else 0.0),
                }
            if s["logger"] not in item["loggers"]:
                item["loggers"].append(s["logger"])
    out = sorted(items.values(), key=lambda it: (*it.pop("_sort"), it["label"], it["value"]))
    counts: dict = {}
    for it in out:
        counts[it["label"]] = counts.get(it["label"], 0) + 1
    for it in out:
        if counts[it["label"]] > 1:     # two sensors give the same label: name the sensor
            it["label"] = f"{it['label']} [{it['fetch']['sensor_names'][0]}]"
        it["label"] = f"{prefix}{PICK_SEPARATOR}{it['label']}"
    return out


def split_by_logger(series: dict, model: dict) -> list:
    """[(device of ``model``, series dict), ...]: an installation or filtered fetch's series
    split by the recording device of each column (details ``recording_device_id``, else
    ``recording_device_serial``), in the model's device order, so that
    ``join.join(split_by_logger(result.series, model))`` stitches them as the All loggers
    view does. A device the model does not know gets an entry {"value": "device:<id>", ...}
    after the others (its data is not dropped). Devices without columns are left out."""
    by_id = {d["id"]: d for d in model.get("devices") or []}
    by_serial = {}
    for d in model.get("devices") or []:
        kind, _, rest = d["value"].partition(":")
        if kind == "serial":
            by_serial[rest.partition(":")[2]] = d
    parts: dict = {}
    unknown: dict = {}
    for key, s in series.items():
        dev_id = s.details.get("recording_device_id")
        device = by_id.get(dev_id) or by_serial.get(s.details.get("recording_device_serial") or "")
        if device is None:
            ident = dev_id if dev_id is not None else (s.details.get("recording_device_serial") or "?")
            device = unknown.setdefault(ident, {
                "id": dev_id, "value": f"device:{ident}", "label": f"Device {ident}",
                "station": model.get("station"), "first": None, "last": None})
        parts.setdefault(device["value"], (device, {}))[1][key] = s
    order = [d["value"] for d in model.get("devices") or []] + [d["value"] for d in unknown.values()]
    return [parts[v] for v in order if v in parts]


# ---- column selection (no HTTP) -------------------------------------------------------------

@dataclasses.dataclass(frozen=True)
class Selected:
    key: str            # the API column key
    label: str          # legend label
    unit: str | None    # the unit of the (converted) values
    series: object      # RawSeries or DailySeries


def _where(series: dict, test) -> list:
    return [(k, s) for k, s in series.items() if test(s.details)]


def battery(series: dict) -> list:
    """The BatteryVoltage series, labelled by series name."""
    return [Selected(k, s.details["timeseries_name"], s.details.get("unit"), s)
            for k, s in _where(series, lambda c: c.get("timeseries_name") == "BatteryVoltage")]


def ground_temperature(series: dict) -> list:
    """The GroundTemperature series with relative_z <= 0, shallow to deep, labelled "-0.10 m"."""
    found = _where(series, lambda c: c.get("timeseries_name") == "GroundTemperature"
                   and c.get("relative_z") is not None and float(c["relative_z"]) <= 0)
    found.sort(key=lambda ks: -float(ks[1].details["relative_z"]))
    return [Selected(k, f"{float(s.details['relative_z']):+0.2f} m", s.details.get("unit"), s) for k, s in found]


def inclination(series: dict) -> list:
    """The series with datatype Angle (Tekbox Roll/Pitch, Campbell X/Y), labelled by series name."""
    return [Selected(k, s.details["timeseries_name"], s.details.get("unit"), s)
            for k, s in _where(series, lambda c: c.get("datatype") == "Angle")]


def heading(series: dict) -> list:
    """The series with datatype Heading (Tekbox CompassHeading), labelled by series name."""
    return [Selected(k, s.details["timeseries_name"], s.details.get("unit"), s)
            for k, s in _where(series, lambda c: c.get("datatype") == "Heading")]


def sensor_temperature(series: dict) -> list:
    """The SensorTemp series (inclinometers), labelled by sensor name."""
    return [Selected(k, s.details.get("sensor_name") or k, s.details.get("unit"), s)
            for k, s in _where(series, lambda c: c.get("timeseries_name") == "SensorTemp")]


WEATHER_SERIES = ("AirTemp", "RelHum", "BarometricPressure")
_TO_KPA = {"Pa": 0.001, "hPa": 0.1, "kPa": 1.0}


def _scaled(s, factor):
    if isinstance(s, RawSeries):
        return dataclasses.replace(s, value=s.value * factor)
    return dataclasses.replace(s, mean=s.mean * factor, min=s.min * factor, max=s.max * factor)


def weather(series: dict, name: str) -> list:
    """One weather series ("AirTemp", "RelHum" or "BarometricPressure"), labelled by name.
    Pressure is converted to kPa by the column's unit (Pa, hPa, kPa); an unknown unit is
    returned unconverted with its own unit, and a WARNING is logged."""
    if name not in WEATHER_SERIES:
        raise ValueError(f"Unknown weather series: {name!r}")
    out = []
    for k, s in _where(series, lambda c: c.get("timeseries_name") == name):
        unit = s.details.get("unit")
        if name == "BarometricPressure":
            factor = _TO_KPA.get(unit)
            if factor is None:
                logger.warning("BarometricPressure column %s has unit %r, not Pa/hPa/kPa: not converted", k, unit)
            else:
                s, unit = _scaled(s, factor), "kPa"
        out.append(Selected(k, name, unit, s))
    return out
