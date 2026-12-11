"""
IMF Data ingestion - Airflow DAG (parallel, rate-limited, self-verifying)
=========================================================================
Downloads every dataset published through the IMF Data API (SDMX 3.0,
https://data.imf.org) as one file per dataset - Parquet by default - plus the
IMF's dataset catalogue, then verifies every file.

Every parameter has a default, so the DAG can be triggered without any input.

How it stays fast without exceeding the IMF's limits
----------------------------------------------------
* Every dataset is its own Airflow task; PARALLEL_TASKS of them run at once.
* Big datasets are fetched as several requests in parallel ("Threads Per Task").
  A request that keeps failing or times out at the IMF is split into two
  smaller ones, again if needed, so very large datasets still come through.
* All tasks and threads share ONE request budget for api.imf.org ("Max
  Requests Per Second", default 2/s: the IMF documents 10 requests per 5
  seconds per IP). The budget is enforced across processes with a lock file
  in the run folder, so more parallel tasks never means more load.
* If the IMF answers 429 / 503 ("too many requests" / "busy"), EVERY task
  pauses together, then resumes.
* Datasets the IMF has not updated since the previous run are not downloaded
  again: their files are hard-linked from the previous run (no extra space).
* Broken connections are retried with growing pauses (up to "Max Wait
  Minutes" per request). Finished requests are kept, so an Airflow retry of a
  dataset resumes where it stopped. A stall watchdog restarts a stuck task.

Tasks
-----
  prepare_run_folder -> creates <target>/imf_data_run_<YYYYMMDD>_<HHMMSS>_<unix>,
                        deletes run folders beyond "Runs To Keep"
  discover_datasets  -> reads the IMF catalogue, reuses unchanged datasets,
                        returns the rest (largest first)
  download_dataset   -> one mapped task per dataset, PARALLEL_TASKS at a time
  verify_downloads   -> re-checks every file, writes the reports, final
                        rotation; fails the run if anything did not verify

Output layout (inside each run folder):

  <AGENCY>_<ID>.parquet          one file per dataset, e.g. IMF.STA_CPI.parquet
  metadata/dataflows.json        the IMF's dataset catalogue (names, descriptions, ...)
  metadata/datastructures.json   every dataset's dimensions and attributes
  _data/datasets.csv             every dataset: description, update date, rows, checks, status
  _data/verification_report.csv  result of the post-download verification
  _data/manifest.json            per dataset: file, rows, series counts, check, SHA-256
  _data/state/ parts/ logs/ ratelimit/    working files

What is checked
---------------
* While downloading: values are kept exactly as published (read as text with
  pandas' NA guessing off, so codes such as "NA" survive); OBS_VALUE becomes
  float64 only if every value is numeric. Each request goes to its own part file
  that only appears once the request completed, so rows are never lost, doubled
  or half-written. Distinct series are counted against the number the IMF
  reports and (series, period) duplicates are counted.
* After downloading (verify_downloads): every file exists, its SHA-256 matches
  the one recorded when it was written, its row count matches, Parquet footers
  are readable and every dataset's series check passed.

Requirements on the Airflow workers:  pip install requests pandas pyarrow
The shared request budget uses a lock file, so all tasks must run on the same
machine or share the target directory over a filesystem with locking.
"""

from __future__ import annotations

import csv
import fnmatch
import hashlib
import http.client
import io
import json
import logging
import math
import os
import random
import re
import shutil
import threading
import time
from concurrent.futures import FIRST_COMPLETED, ThreadPoolExecutor, wait
from datetime import datetime, timedelta, timezone
from pathlib import Path
from urllib.parse import urlparse

try:
    import fcntl  # Linux / macOS: cross-process file locks
except ImportError:  # pragma: no cover  (Windows: the request budget works per process only)
    fcntl = None

try:
    import requests
    from requests.adapters import HTTPAdapter
    from urllib3.util.retry import Retry
except ImportError as _e:  # pragma: no cover
    raise ImportError("Missing packages on the Airflow worker. Run:  pip install requests pandas pyarrow") from _e

# pandas / numpy / pyarrow are imported when a task runs, not every time Airflow parses this file
pd = np = pa = pc = pq = None


# ============================================================
# Tuning knobs that Airflow needs at parse time
# ============================================================

# How many datasets download at the same time. More parallel tasks do NOT add
# load on the IMF beyond "Max Requests Per Second": they all share that budget.
PARALLEL_TASKS = 4

# A single dataset is stopped and retried if it runs longer than this.
# Retries resume where the dataset stopped.
UNIT_TIME_LIMIT_HOURS = 12

# If a task makes no progress at all for this long (no data, no deliberate
# wait), it is considered stuck and is restarted by Airflow.
STALL_MINUTES = 30

# Pause (seconds) applied to ALL tasks after each consecutive "slow down"
# answer from the IMF (429 / 503).
COOLDOWNS = [30, 60, 120, 300, 600, 600]

# (connect, read) timeouts in seconds - no request can hang forever.
TIMEOUT = (30, 180)


API = "https://api.imf.org/external/sdmx/3.0"
API_HOST = urlparse(API).hostname
ACCEPT_JSON = "application/vnd.sdmx.structure+json;version=2.0.0"
ACCEPT_CSV = "application/vnd.sdmx.data+csv;version=2.0.0"
USER_AGENT = "imf-data-airflow/1.0 (python-requests)"
MAX_OBS_PER_REQUEST = 1_000_000   # upper-bound estimate per request; bigger datasets are split
SERIES_COUNT_CAP = 1_048_575      # the IMF availability endpoint caps series counts at 2**20 - 1
EXCEL_ROW_LIMIT = 1_048_575       # data rows in a full Excel sheet
PERIODS_PER_YEAR = {"A": 1, "S": 2, "Q": 4, "M": 12, "W": 52, "D": 365, "B": 260}
SDMX_COLUMNS = 3                  # every SDMX-CSV row starts with STRUCTURE, STRUCTURE_ID, ACTION
CHUNK_ROWS = 100_000              # rows parsed at a time; bounds memory use
ROW_GROUP_ROWS = 500_000          # rows per Parquet row group
SPLIT_AFTER = 2                   # failed attempts after which a request is split in two
TRANSIENT_STATUS = {403, 408, 425, 429, 500, 502, 503, 504}  # 403: the IMF's firewall blocks for a while
MAX_FORBIDDEN = 3                 # a request refused (HTTP 403) this many times in a row fails the dataset
# Big datasets are split into requests by country only. The IMF's firewall refuses (HTTP 403)
# requests that name some codes of other dimensions - e.g. indicator '6M2' of PSBS - however small.
SPLIT_DIMS = ("COUNTRY", "REF_AREA", "JURISDICTION", "ECONOMY", "AREA")
GOOD_CHECKS = ("OK", "unverified", "no data")
RUN_PREFIX = "imf_data_run"

log = logging.getLogger("imf")


def load_libraries(need_parquet: bool):
    """Import pandas (and pyarrow for Parquet) inside the task process."""
    global pd, np, pa, pc, pq
    if pd is None:
        import numpy as _np
        import pandas as _pd
        np, pd = _np, _pd
    if need_parquet and pa is None:
        try:
            import pyarrow as _pa
            import pyarrow.compute as _pc
            import pyarrow.parquet as _pq
        except ImportError as exc:
            raise ImportError("Parquet output needs pyarrow on the Airflow workers: pip install pyarrow "
                              "(or set File Format to csv)") from exc
        pa, pc, pq = _pa, _pc, _pq


class DataIntegrityError(RuntimeError):
    """The API returned data that does not fit the dataset's structure."""


class HttpError(RuntimeError):
    def __init__(self, status, text=""):
        super().__init__(f"HTTP {status} {text}".strip())
        self.status = status


class Forbidden(RuntimeError):
    """The IMF's firewall keeps refusing one request (HTTP 403)."""


class Aborted(RuntimeError):
    """Another part of the same dataset failed; this one stops early."""


# --------------------------------------------------------------------------- #
# progress heartbeat + stall watchdog
# --------------------------------------------------------------------------- #
class Heartbeat:
    """When the task last made progress: data received, a batch written, or a deliberate wait."""

    def __init__(self):
        self.last = time.time()

    def beat(self):
        self.last = time.time()


HEARTBEAT = Heartbeat()


def pause(seconds: float, stop: threading.Event | None = None):
    """Sleep in short steps, keeping the heartbeat alive; returns early once `stop` is set."""
    remaining = float(seconds)
    while remaining > 0:
        if stop is not None and stop.is_set():
            return
        HEARTBEAT.beat()
        step = min(5.0, remaining)
        time.sleep(step)
        remaining -= step


def start_watchdog(stall_seconds: int):
    """Exit the task process if nothing happens for `stall_seconds`, so Airflow retries it."""
    def watch():
        while True:
            time.sleep(60)
            idle = time.time() - HEARTBEAT.last
            if idle > stall_seconds:
                log.error("No progress for %d min - task looks stuck, exiting so Airflow retries it.", idle // 60)
                for h in log.handlers:
                    try:
                        h.flush()
                    except Exception:
                        pass
                os._exit(3)
    threading.Thread(target=watch, daemon=True, name="stall-watchdog").start()


# --------------------------------------------------------------------------- #
# shared request budget (works across parallel Airflow task processes)
# --------------------------------------------------------------------------- #
class SharedRateLimiter:
    """One request budget per website, shared by every process that uses the same
    folder. Each call to wait() reserves the next free time slot under an exclusive
    file lock, then sleeps until that slot. cooldown() pushes every future slot for
    that website out, so all tasks pause together."""

    def __init__(self, folder: Path, requests_per_second: float):
        self.folder = folder
        self.folder.mkdir(parents=True, exist_ok=True)
        self.interval = 1.0 / max(0.05, float(requests_per_second))
        self._thread_lock = threading.Lock()

    def _update(self, host: str, fn):
        path = self.folder / f"{re.sub(r'[^A-Za-z0-9]+', '_', host or 'default')}.json"
        with self._thread_lock:
            with open(path, "a+", encoding="utf-8") as fh:
                if fcntl:
                    fcntl.flock(fh, fcntl.LOCK_EX)
                try:
                    fh.seek(0)
                    try:
                        st = json.loads(fh.read() or "{}")
                    except ValueError:
                        st = {}
                    st.setdefault("next", 0.0)
                    st.setdefault("cooldown_until", 0.0)
                    result = fn(st, time.time())
                    fh.seek(0)
                    fh.truncate()
                    fh.write(json.dumps(st))
                    fh.flush()
                finally:
                    if fcntl:
                        fcntl.flock(fh, fcntl.LOCK_UN)
        return result

    def wait(self, host: str):
        def reserve(st, now):
            start = max(now, st["next"], st["cooldown_until"])
            # never closer than the budget allows; a little jitter so requests are not perfectly regular
            st["next"] = start + self.interval * random.uniform(1.0, 1.25)
            return start - now
        while True:
            delay = self._update(host, reserve)
            if delay > 0:
                pause(delay)
            # a cool-down may have started while we slept: then wait again
            if self.cooldown_remaining(host) <= 0:
                return

    def cooldown(self, host: str, seconds: float):
        def push(st, now):
            st["cooldown_until"] = max(st["cooldown_until"], now + seconds)
            st["next"] = max(st["next"], st["cooldown_until"])
        self._update(host, push)

    def cooldown_remaining(self, host: str) -> float:
        return self._update(host, lambda st, now: max(0.0, st["cooldown_until"] - now))


class Http:
    """HTTP for every thread of a task: one requests session per thread, every request
    through the shared budget; 429 / 503 answers pause ALL tasks (Retry-After honoured).
    Network errors are left to the caller, which retries them with its own patience."""

    def __init__(self, limiter: SharedRateLimiter):
        self.limiter = limiter
        self._tls = threading.local()

    def _session(self) -> requests.Session:
        s = getattr(self._tls, "session", None)
        if s is None:
            s = requests.Session()
            # only low-level connection retries here; "slow down" answers go through the shared budget
            retry = Retry(total=3, connect=3, read=0, status=0, backoff_factor=2, respect_retry_after_header=False,
                          allowed_methods=frozenset({"GET", "HEAD", "POST"}))
            s.mount("https://", HTTPAdapter(max_retries=retry, pool_maxsize=4))
            s.headers["User-Agent"] = USER_AGENT
            self._tls.session = s
        return s

    def request(self, method: str, url: str, *, stream=False, timeout=TIMEOUT, **kwargs):
        host = urlparse(url).hostname
        for attempt in range(len(COOLDOWNS) + 1):
            self.limiter.wait(host)
            response = self._session().request(method, url, stream=stream, timeout=timeout, **kwargs)
            if response.status_code not in (429, 503) or attempt == len(COOLDOWNS):
                HEARTBEAT.beat()
                return response
            wait_s = COOLDOWNS[attempt]
            retry_after = response.headers.get("Retry-After", "")
            if retry_after.isdigit():
                wait_s = max(wait_s, min(int(retry_after), 900))
            response.close()
            # pause EVERY parallel task for this website, not just this one
            self.limiter.cooldown(host, wait_s)
            log.warning("%s answered %s - all tasks pause %ds", host, response.status_code, wait_s)


def is_transient(exc: BaseException) -> bool:
    """Errors worth retrying: network problems, broken downloads, 'busy' answers."""
    if isinstance(exc, HttpError):
        return exc.status in TRANSIENT_STATUS
    if isinstance(exc, (requests.RequestException, http.client.HTTPException, ConnectionError, TimeoutError,
                        UnicodeDecodeError)):
        return True
    return pd is not None and isinstance(exc, pd.errors.ParserError)


def retrying(what: str, fn, attempts: int = 6):
    """fn() with growing pauses after transient errors (for small catalogue/availability calls)."""
    for attempt in range(1, attempts + 1):
        try:
            return fn()
        except Exception as exc:
            if not is_transient(exc) or attempt == attempts:
                raise
            wait_s = min(300, 15 * 2 ** (attempt - 1))
            log.warning("%s failed (%.150s) - retrying in %ds", what, exc, wait_s)
            pause(wait_s)


class ImfApi:
    def __init__(self, http: Http):
        self.http = http

    def get(self, path, accept, stream=False):
        return self.http.request("GET", f"{API}/{path}", headers={"Accept": accept}, stream=stream)

    def get_json(self, path):
        def call():
            response = self.get(path, ACCEPT_JSON)
            if response.status_code >= 400:
                raise HttpError(response.status_code, response.text[:200])
            return response.json()["data"]
        return retrying(path, call)


class ResponseStream(io.RawIOBase):
    """Binary file-like view of a streamed response, so pandas parses the data while it downloads."""

    def __init__(self, response, stop: threading.Event | None = None):
        self._chunks = response.iter_content(chunk_size=1 << 18)
        self._buf = memoryview(b"")
        self._stop = stop

    def readable(self):
        return True

    def readinto(self, b):
        while not len(self._buf):
            if self._stop is not None and self._stop.is_set():
                raise Aborted("stopped because another part of the dataset failed")
            chunk = next(self._chunks, None)
            if chunk is None:
                return 0
            HEARTBEAT.beat()
            self._buf = memoryview(chunk)
        n = min(len(b), len(self._buf))
        b[:n] = self._buf[:n]
        self._buf = self._buf[n:]
        return n


# --------------------------------------------------------------------------- #
# planning: one dataset -> request keys
# --------------------------------------------------------------------------- #
def plan_requests(api: ImfApi, unit: dict):
    """(request keys, series count reported by the IMF, codes per dimension). No keys: no data.
    Small datasets are one request ('*'); big ones get one key per group of codes of their
    largest dimension (e.g. 'USA+CAN+MEX.*.*'), sized from the series count and time span."""
    def call():
        r = api.get(f"availability/dataflow/{unit['agency']}/{unit['id']}/{unit['version']}/*/*", ACCEPT_JSON)
        if r.status_code in TRANSIENT_STATUS:
            raise HttpError(r.status_code, r.text[:200])
        return r
    r = retrying("availability", call)
    if r.status_code != 200:
        log.warning("    availability not available (HTTP %s); downloading in one request", r.status_code)
        return ["*"], None, {}
    con = (r.json().get("data", {}).get("dataConstraints") or [{}])[0]
    info = {a.get("id"): a.get("title") for a in con.get("annotations") or []}
    if info.get("series_count") in (None, ""):
        return ["*"], None, {}
    expected = int(info["series_count"])
    if expected == 0:
        return [], 0, {}
    dims = unit["dims"]
    codes = {c["id"]: [v["value"] for v in c.get("values") or []]
             for region in con.get("cubeRegions") or [] for c in region.get("components") or []}
    years = int((info.get("time_period_end") or "2030")[:4]) - int((info.get("time_period_start") or "1960")[:4]) + 1
    freqs = codes.get("FREQUENCY") or codes.get("FREQ") or ["M"]
    estimate = expected * max(1, years) * max(PERIODS_PER_YEAR.get(f[:1], 12) for f in freqs)
    pieces = math.ceil(estimate / MAX_OBS_PER_REQUEST)
    split = next((d for d in dims if d in SPLIT_DIMS and len(codes.get(d) or []) >= 2), None)
    if pieces <= 1 or split is None or len(codes.get(split) or []) < 2:
        return ["*"], expected, codes
    values = codes[split]
    size = math.ceil(len(values) / min(pieces, len(values)))
    keys = []
    for i in range(0, len(values), size):
        parts = ["*"] * len(dims)
        parts[dims.index(split)] = "+".join(values[i:i + size])
        keys.append(".".join(parts))
    return keys, expected, codes


def split_key(key: str, dims: list, codes: dict):
    """Two disjoint keys that together cover `key` (halving its country codes), or None."""
    parts = key.split(".") if key != "*" else ["*"] * len(dims)
    if len(parts) != len(dims):
        return None
    best = None
    for i, (dim, part) in enumerate(zip(dims, parts)):
        if dim not in SPLIT_DIMS:
            continue
        values = part.split("+") if part != "*" else list(codes.get(dim) or [])
        if len(values) >= 2 and (best is None or len(values) > len(best[1])):
            best = (i, values)
    if best is None:
        return None
    i, values = best
    half = len(values) // 2
    return [".".join(parts[:i] + ["+".join(group)] + parts[i + 1:]) for group in (values[:half], values[half:])]


# --------------------------------------------------------------------------- #
# writing
# --------------------------------------------------------------------------- #
def read_csv_chunks(handle, **kwargs):
    """pandas CSV reader that keeps every value exactly as published: all text, no NA guessing."""
    return pd.read_csv(handle, dtype=object, keep_default_na=False, na_values=[""], encoding="utf-8-sig",
                       chunksize=CHUNK_ROWS, **kwargs)


class ParquetSink:
    """pyarrow Parquet writer (zstd) that groups incoming chunks into row groups of about
    ROW_GROUP_ROWS rows. Every column is text, except OBS_VALUE when `value_type` is given."""

    def __init__(self, path, columns, value_type=None):
        typed = value_type is not None
        self.schema = pa.schema([pa.field(c, value_type if typed and c == "OBS_VALUE" else pa.string())
                                 for c in columns])
        self._writer = pq.ParquetWriter(str(path), self.schema, compression="zstd")
        self._pending, self._rows = [], 0

    def write_frame(self, frame):
        self.write_table(pa.Table.from_pandas(frame, schema=self.schema, preserve_index=False))

    def write_table(self, table):
        self._pending.append(table)
        self._rows += table.num_rows
        if self._rows >= ROW_GROUP_ROWS:
            self._flush()

    def _flush(self):
        if self._rows:
            self._writer.write_table(pa.concat_tables(self._pending))
        self._pending, self._rows = [], 0

    def close(self):
        self._flush()
        self._writer.close()

    def abort(self):
        self._pending, self._rows = [], 0
        self._writer.close()


class PartWriter:
    """Writes DataFrame chunks of one request to its Parquet or CSV part file."""

    def __init__(self, path, fmt, columns):
        self.fmt = fmt
        if fmt == "parquet":
            self._sink = ParquetSink(path, columns)
        else:
            self._fh = open(path, "w", encoding="utf-8", newline="")
            csv.writer(self._fh, lineterminator="\n").writerow(columns)

    def write(self, chunk):
        if self.fmt == "parquet":
            self._sink.write_frame(chunk)
        else:
            chunk.to_csv(self._fh, index=False, header=False, lineterminator="\n")

    def close(self):
        if self.fmt == "parquet":
            self._sink.close()
        else:
            self._fh.close()

    def abort(self):
        if self.fmt == "parquet":
            self._sink.abort()
        else:
            self._fh.close()


def values_are_numeric(path) -> bool:
    """True if every OBS_VALUE in a Parquet file converts to a number (empty values allowed)."""
    with pa.OSFile(str(path), "rb") as source:
        for batch in pq.ParquetFile(source).iter_batches(batch_size=CHUNK_ROWS, columns=["OBS_VALUE"]):
            HEARTBEAT.beat()
            try:
                pc.cast(batch.column(0), pa.float64())
            except pa.ArrowInvalid:
                return False
    return True


def sha256_of(path) -> str:
    digest = hashlib.sha256()
    with open(path, "rb") as fh:
        for block in iter(lambda: fh.read(8 << 20), b""):
            digest.update(block)
            HEARTBEAT.beat()
    return digest.hexdigest()


def write_json(path: Path, obj):
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(path.name + f".{os.getpid()}.{threading.get_ident()}.tmp")
    tmp.write_text(json.dumps(obj, ensure_ascii=False, indent=1), encoding="utf-8")
    os.replace(tmp, path)


def read_json(path: Path):
    try:
        return json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return None


# --------------------------------------------------------------------------- #
# downloading one dataset
# --------------------------------------------------------------------------- #
EMPTY_PIECE = {"rows": 0, "series": 0, "duplicates": 0, "has_file": False, "columns": None, "attributes": []}


def fetch_piece(api: ImfApi, path: str, part: Path, fmt: str, dims: list, stop: threading.Event) -> dict:
    """Stream one data request into `part`. The part file only appears once the request completed.
    Returns row, series and duplicate counts and the request's columns."""
    tmp = part.with_name(part.name + ".tmp")
    rows, obs_hashes, series_hashes, writer, columns, attributes = 0, [], [], None, None, []
    response = api.get(path, ACCEPT_CSV, stream=True)
    try:
        if response.status_code in (204, 404):
            return dict(EMPTY_PIECE)
        if response.status_code >= 400:
            raise HttpError(response.status_code, response.text[:200])
        try:
            reader = read_csv_chunks(io.BufferedReader(ResponseStream(response, stop), 1 << 20))
        except pd.errors.EmptyDataError:
            return dict(EMPTY_PIECE)
        with reader:
            for chunk in reader:
                if columns is None:
                    columns = [str(c) for c in chunk.columns]
                    if not columns[0].startswith("STRUCTURE"):
                        # some datasets answer "no data" with only the blank row and no header line
                        blank = (all(c.startswith("Unnamed") for c in columns[SDMX_COLUMNS:])
                                 and not chunk.iloc[:, SDMX_COLUMNS:].notna().any(axis=None))
                        if columns[0] in ("dataflow", "datastructure") and blank:
                            return dict(EMPTY_PIECE)
                        raise DataIntegrityError(f"unexpected CSV header {columns[:6]}")
                chunk = chunk[chunk.iloc[:, SDMX_COLUMNS:].notna().any(axis=1)]  # the API's blank "no data" row
                if dims and all(d in chunk.columns for d in dims):
                    # Attribute-only rows (indicator notes with no country, period or value) are not
                    # observations; every request repeats them, so they are kept aside and written once.
                    full = chunk[dims].notna().all(axis=1)
                    if not full.all():
                        extra = chunk[~full].astype(object)
                        attributes += [{k: v for k, v in row.items() if isinstance(v, str)}
                                       for row in extra.to_dict("records")]
                        chunk = chunk[full]
                if chunk.empty:
                    continue
                if writer is None:
                    writer = PartWriter(tmp, fmt, columns)
                writer.write(chunk)
                rows += len(chunk)
                if dims and all(d in chunk.columns for d in dims):
                    time_cols = ["TIME_PERIOD"] if "TIME_PERIOD" in chunk.columns else []
                    series_hashes.append(pd.util.hash_pandas_object(chunk[dims], index=False).to_numpy())
                    obs_hashes.append(pd.util.hash_pandas_object(chunk[dims + time_cols], index=False).to_numpy())
        if writer is None:
            return dict(EMPTY_PIECE, columns=columns if attributes else None, attributes=attributes)
        writer.close()
        writer = None
        os.replace(tmp, part)
    finally:
        if writer is not None:
            writer.abort()
        response.close()
        if tmp.exists():
            tmp.unlink()
    obs = np.concatenate(obs_hashes) if obs_hashes else np.empty(0, dtype=np.uint64)
    series = np.unique(np.concatenate(series_hashes)).size if series_hashes else 0
    return {"rows": rows, "series": int(series), "duplicates": int(obs.size - np.unique(obs).size),
            "has_file": True, "columns": columns, "attributes": attributes}


def fetch_with_retries(api, path, part, fmt, dims, can_split, stop, max_wait):
    """fetch_piece, retried with growing pauses. Returns None when the request should be split
    instead (it failed SPLIT_AFTER times and can be split); raises after `max_wait` seconds of
    failed attempts otherwise."""
    waited = attempt = forbidden = 0
    while True:
        attempt += 1
        try:
            return fetch_piece(api, path, part, fmt, dims, stop)
        except Exception as exc:
            if stop.is_set():
                raise Aborted("stopped because another part of the dataset failed") from exc
            if not is_transient(exc):
                raise
            forbidden = forbidden + 1 if isinstance(exc, HttpError) and exc.status == 403 else 0
            if forbidden >= MAX_FORBIDDEN:  # a firewall refusal does not go away by waiting or splitting
                raise Forbidden(f"the IMF refused this request {forbidden} times (HTTP 403): {path}") from exc
            if can_split and attempt >= SPLIT_AFTER and not forbidden:
                log.warning("    request failed %d times (%.150s)", attempt, exc)
                return None
            wait_s = min(300, 15 * 2 ** (attempt - 1))
            if waited + wait_s > max_wait:
                raise RuntimeError(f"request kept failing for {int(waited // 60)} minutes: {exc}") from exc
            log.warning("    request interrupted (%.150s) - retrying in %ds", exc, wait_s)
            pause(wait_s, stop)
            waited += wait_s


def download_pieces(api, unit, parts_dir, fmt, keys, codes, threads, max_wait):
    """Fetch every request of a dataset, `threads` at a time. A request that keeps failing is
    replaced by two smaller ones. Finished requests are kept on disk, so a retry of the task
    continues where it stopped. Returns [(part file, stats)] in plan order."""
    dims, stop = unit["dims"], threading.Event()

    def files(key):
        tag = hashlib.sha1(key.encode()).hexdigest()[:16]
        return parts_dir / f"part-{tag}.{fmt}", parts_dir / f"part-{tag}.json"

    def work(key):
        part, meta = files(key)
        done = read_json(meta)
        if done and done.get("split"):  # split into smaller requests in an earlier attempt
            return "split", done["split"]
        if done and (not done["has_file"] or part.exists()):  # finished in an earlier attempt
            return "done", done
        path = f"data/dataflow/{unit['agency']}/{unit['id']}/{unit['version']}/{key}"
        stats = fetch_with_retries(api, path, part, fmt, dims, split_key(key, dims, codes) is not None,
                                   stop, max_wait)
        if stats is None:  # kept failing: fetch it as two smaller requests
            halves = split_key(key, dims, codes)
            log.warning("    request too large or unstable - splitting it in two")
            write_json(meta, {"split": halves})
            return "split", halves
        write_json(meta, stats)
        return "done", stats

    finished = {}
    pool = ThreadPoolExecutor(max_workers=max(1, threads), thread_name_prefix="piece")
    try:
        pending = {pool.submit(work, k): k for k in keys}
        while pending:
            done_now, _ = wait(pending, return_when=FIRST_COMPLETED)
            for fut in done_now:
                key = pending.pop(fut)
                kind, value = fut.result()
                if kind == "split":
                    for half in value:
                        pending[pool.submit(work, half)] = half
                else:
                    finished[key] = value
                    if len(keys) > 1 or len(finished) > 1:
                        log.info("    %d request(s) done, %d to go: %s rows so far", len(finished), len(pending),
                                 f"{sum(s['rows'] for s in finished.values()):,}")
    except BaseException:
        stop.set()
        pool.shutdown(wait=True, cancel_futures=True)
        raise
    pool.shutdown(wait=True)

    def in_order(key):
        part, meta = files(key)
        done = read_json(meta) or {}
        if done.get("split"):
            for half in done["split"]:
                yield from in_order(half)
        else:
            yield part, finished.get(key) or done
    return [item for key in keys for item in in_order(key)]


def unique_attributes(stats_list) -> list:
    """The attribute-only rows of all requests, each exactly once, in first-seen order."""
    seen, out = set(), []
    for stats in stats_list:
        for row in stats.get("attributes") or []:
            key = json.dumps(row, sort_keys=True)
            if key not in seen:
                seen.add(key)
                out.append(row)
    return out


def merge_parts(pieces, target: Path, fmt: str, attributes=(), extra_columns=()):
    """Combine the part files (in plan order) into one file with every column any part has, then
    the attribute-only rows once. Returns (columns, OBS_VALUE type)."""
    columns = []
    for c in [c for _, stats in pieces for c in stats["columns"]] + list(extra_columns):
        if c not in columns:
            columns.append(c)
    attr_frame = (pd.DataFrame(list(attributes), dtype=object).reindex(columns=columns).astype(object)
                  .where(lambda f: f.notna(), None)) if attributes else None
    if fmt == "csv":
        with open(target, "wb") as out:
            header = io.StringIO()
            csv.writer(header, lineterminator="\n").writerow(columns)
            out.write(header.getvalue().encode("utf-8"))
            for part, stats in pieces:
                if stats["columns"] == columns:  # same layout: copy the rows as they are
                    with open(part, "rb") as fh:
                        fh.readline()  # every part repeats the header
                        shutil.copyfileobj(fh, out, 16 << 20)
                else:  # fewer or reordered columns: align them
                    text = io.TextIOWrapper(out, encoding="utf-8", newline="", write_through=True)
                    with read_csv_chunks(str(part)) as reader:
                        for chunk in reader:
                            chunk.reindex(columns=columns).to_csv(text, index=False, header=False, lineterminator="\n")
                    text.detach()
                HEARTBEAT.beat()
            if attr_frame is not None:
                text = io.TextIOWrapper(out, encoding="utf-8", newline="", write_through=True)
                attr_frame.to_csv(text, index=False, header=False, lineterminator="\n")
                text.detach()
        return columns, "text"
    numeric = "OBS_VALUE" in columns and all(values_are_numeric(p) for p, s in pieces if "OBS_VALUE" in s["columns"])
    value_type = pa.float64() if numeric else pa.string()
    sink = ParquetSink(target, columns, value_type=pa.float64() if numeric else None)
    try:
        for part, _ in pieces:
            with pa.OSFile(str(part), "rb") as source:
                for batch in pq.ParquetFile(source).iter_batches(batch_size=CHUNK_ROWS):
                    table = pa.Table.from_batches([batch])
                    arrays = []
                    for c in columns:
                        kind = value_type if c == "OBS_VALUE" else pa.string()
                        if c in table.column_names:
                            col = table.column(c)
                            arrays.append(pc.cast(col, pa.float64()) if numeric and c == "OBS_VALUE" else col)
                        else:
                            arrays.append(pa.chunked_array([pa.nulls(table.num_rows, kind)], type=kind))
                    sink.write_table(pa.Table.from_arrays(arrays, schema=sink.schema))
                    HEARTBEAT.beat()
        if attr_frame is not None:
            sink.write_frame(attr_frame)
    except BaseException:
        sink.abort()
        raise
    sink.close()
    return columns, "float64" if numeric else "text"


def integrity_check(expected, received, duplicates, verifiable) -> str:
    if duplicates:
        return f"MISMATCH: {duplicates} duplicate observations"
    if not verifiable or expected is None:
        return "unverified"
    if received == expected or (expected >= SERIES_COUNT_CAP and received >= expected):
        return "OK"
    return f"MISMATCH: {received} series received, IMF reports {expected}"


def dump_dataset(api: ImfApi, unit: dict, run_dir: Path, fmt: str, threads: int, max_wait: float) -> dict:
    """Download one dataset into <run>/<AGENCY>_<ID>.<fmt>; returns its manifest entry."""
    final = run_dir / f"{unit['key']}.{fmt}"
    parts_dir = run_dir / "_data" / "parts" / unit["key"]
    keys, expected, codes = plan_requests(api, unit)
    entry = {"format": fmt, "file": None, "rows": 0, "series_expected": expected, "series_received": 0,
             "duplicates": 0, "downloaded_at": datetime.now(timezone.utc).isoformat(timespec="seconds")}
    if not keys:
        shutil.rmtree(parts_dir, ignore_errors=True)
        return dict(entry, check="no data", status="no data")

    plan = {"last_updated": unit["last_updated"], "version": unit["version"], "format": fmt, "keys": keys}
    plan_file = parts_dir / "plan.json"
    if parts_dir.exists() and read_json(plan_file) != plan:
        shutil.rmtree(parts_dir)  # parts of another version of the dataset
    parts_dir.mkdir(parents=True, exist_ok=True)
    write_json(plan_file, plan)
    if len(keys) > 1:
        log.info("    %s series reported, fetching in %d requests, %d at a time", f"{expected:,}", len(keys),
                 max(1, threads))

    try:
        done = download_pieces(api, unit, parts_dir, fmt, keys, codes, threads, max_wait)
    except Forbidden as exc:
        if keys == ["*"]:
            raise
        # Some datasets (e.g. PSBS, FSIC) are refused by the IMF's firewall for ANY request that names
        # a country, while the whole dataset in one request is served: fetch it that way instead.
        log.warning("    the IMF refuses per-country requests for this dataset (%s) - fetching the whole "
                    "dataset in one request instead", exc)
        keys = ["*"]
        shutil.rmtree(parts_dir, ignore_errors=True)
        parts_dir.mkdir(parents=True, exist_ok=True)
        write_json(plan_file, dict(plan, keys=keys))
        done = download_pieces(api, unit, parts_dir, fmt, keys, {}, 1, max_wait)  # {}: never split again
    pieces = [(p, s) for p, s in done if s.get("has_file")]
    attributes = unique_attributes(s for _, s in done)
    extra_columns = [c for _, s in done if s.get("attributes") for c in s.get("columns") or []]
    if not pieces:  # every request came back empty
        shutil.rmtree(parts_dir, ignore_errors=True)
        return dict(entry, check="no data", status="no data")
    tmp = final.with_name(final.name + ".tmp")
    try:
        columns, obs_type = merge_parts(pieces, tmp, fmt, attributes, extra_columns)
        os.replace(tmp, final)
    finally:
        if tmp.exists():
            tmp.unlink()
    shutil.rmtree(parts_dir, ignore_errors=True)
    received = sum(s["series"] for _, s in pieces)  # requests never share a series (disjoint keys)
    duplicates = sum(s["duplicates"] for _, s in pieces)
    verifiable = bool(unit["dims"]) and all(d in columns for d in unit["dims"])
    rows = sum(s["rows"] for _, s in pieces) + len(attributes)
    if EXCEL_ROW_LIMIT in (rows, rows - len(attributes)):  # every row the IMF serves arrived, but its own copy may have been cut
        entry["note"] = ("exactly 1,048,575 rows, the row limit of an Excel sheet: the IMF's own copy of "
                         "this dataset may be truncated")
        log.warning("    note: %s", entry["note"])
    return dict(entry, file=final.name, rows=rows, attribute_rows=len(attributes), columns=len(columns),
                series_received=received,
                duplicates=duplicates, check=integrity_check(expected, received, duplicates, verifiable),
                obs_value_type=obs_type, bytes=final.stat().st_size, sha256=sha256_of(final), status="downloaded")


# --------------------------------------------------------------------------- #
# run folders, logging, catalogue helpers
# --------------------------------------------------------------------------- #
RUN_DIR_PATTERN = re.compile(rf"^{RUN_PREFIX}_\d{{8}}_\d{{6}}_(\d{{9,11}})$")


def list_run_folders(base: Path) -> list[Path]:
    """Run folders created by this DAG, oldest first (by the unix timestamp at the end)."""
    if not base.is_dir():
        return []
    runs = []
    for p in base.iterdir():
        m = RUN_DIR_PATTERN.match(p.name)
        if p.is_dir() and not p.is_symlink() and m:
            runs.append((int(m.group(1)), p))
    return [p for _, p in sorted(runs)]


def rotate_run_folders(base: Path, keep: int, protect: set) -> list[Path]:
    """Delete the oldest run folders so only `keep` remain. Folders in `protect` are never deleted."""
    protect = {p.resolve() for p in protect if p}
    deleted = []
    runs = list_run_folders(base)
    for old in runs[:-keep] if len(runs) > keep else []:
        if old.resolve() in protect or old.resolve().parent != base.resolve():
            continue
        print(f"Deleting old run folder: {old}")
        shutil.rmtree(old, ignore_errors=True)
        deleted.append(old)
    return deleted


def setup_logging(run_dir: Path, name: str):
    """Log goes to the Airflow task log AND to _data/logs/<name>.log."""
    logs = run_dir / "_data" / "logs"
    logs.mkdir(parents=True, exist_ok=True)
    log.setLevel(logging.INFO)
    log_file = str(logs / f"{name}.log")
    for h in list(log.handlers):
        if isinstance(h, logging.FileHandler) and getattr(h, "baseFilename", "") != log_file:
            log.removeHandler(h)
            h.close()
    if not any(isinstance(h, logging.FileHandler) and getattr(h, "baseFilename", "") == log_file
               for h in log.handlers):
        fh = logging.FileHandler(log_file, encoding="utf-8")
        fh.setFormatter(logging.Formatter("%(asctime)s %(levelname)s %(message)s"))
        log.addHandler(fh)


def make_api(params, run_dir: Path) -> ImfApi:
    limiter = SharedRateLimiter(run_dir / "_data" / "ratelimit", float(params["max_requests_per_second"]))
    return ImfApi(Http(limiter))


def text(obj, key):
    """English name/description of an SDMX object."""
    return (obj.get(key + "s") or {}).get("en") or obj.get(key) or ""


def last_updated(flow):
    return next((a.get("value") for a in flow.get("annotations") or [] if a.get("id") == "lastUpdatedAt"), None)


def patterns(value) -> list[str]:
    """'CPI, WEO BOP*' -> ['CPI', 'WEO', 'BOP*']; quotes are ignored."""
    return [p.strip("'\"") for p in re.split(r"[,\s]+", value or "") if p.strip("'\"")]


def state_file(run_dir: Path, key: str) -> Path:
    return run_dir / "_data" / "state" / f"{key}.json"


def link_or_copy(src: Path, dst: Path):
    dst.parent.mkdir(parents=True, exist_ok=True)
    if dst.exists():
        dst.unlink()
    try:
        os.link(src, dst)  # no extra disk space, survives rotation of the old run
    except OSError:
        shutil.copy2(src, dst)


def count_csv_rows(path: Path) -> int:
    total = 0
    with read_csv_chunks(str(path), usecols=[0]) as reader:
        for chunk in reader:
            total += len(chunk)
            HEARTBEAT.beat()
    return total


# --------------------------------------------------------------------------- #
# task logic (plain functions; the Airflow tasks below only call these)
# --------------------------------------------------------------------------- #
def run_started(dag_run) -> datetime:
    """When this DAG run started (Airflow 3: run_after; Airflow 2: logical date), so that every
    attempt of prepare_run_folder in the same DAG run uses the same folder."""
    for attr in ("run_after", "logical_date", "execution_date", "start_date"):
        value = getattr(dag_run, attr, None) if dag_run is not None else None
        if isinstance(value, datetime):
            return value if value.tzinfo else value.replace(tzinfo=timezone.utc)
    return datetime.now(timezone.utc)


def task_prepare(params, dag_run=None) -> dict:
    """Create this run's folder (one per DAG run, reused if the task runs again), remember the
    previous run (for reuse) and rotate old runs."""
    if params["file_format"] == "parquet":
        load_libraries(True)  # fail now, not after an hour, if pyarrow is missing
    base = Path(params["target_directory"]).expanduser()
    keep = max(1, int(params["runs_to_keep"]))
    if not str(base).strip() or base == Path(base.anchor):
        raise ValueError(f"Refusing to use '{base}' as the target directory.")
    base.mkdir(parents=True, exist_ok=True)

    started = run_started(dag_run)
    run_dir = base / f"{RUN_PREFIX}_{started.strftime('%Y%m%d_%H%M%S')}_{int(started.timestamp())}"
    existing = [p for p in list_run_folders(base) if p.name != run_dir.name]
    previous_run = existing[-1] if existing else None
    if run_dir.exists():
        print("This DAG run already has its folder (the task ran again); continuing in it.")
    run_dir.mkdir(exist_ok=True)
    print(f"Run folder      : {run_dir}")
    print(f"Previous run    : {previous_run or '-'}")
    # the previous run is protected until this run finishes (its files are reused);
    # verify_downloads does the final rotation
    rotate_run_folders(base, keep, protect={run_dir, previous_run})
    print(f"Run folders now : {[p.name for p in list_run_folders(base)]}")
    return {"run_dir": str(run_dir),
            "previous_run": str(previous_run) if (previous_run and params["reuse_previous_run"]) else None}


def task_discover(params, run_info) -> list[dict]:
    """Read the IMF catalogue, reuse datasets that did not change since the previous run and
    return one unit per dataset still to download (largest first)."""
    run_dir = Path(run_info["run_dir"])
    setup_logging(run_dir, "discover")
    fmt = params["file_format"]
    api = make_api(params, run_dir)

    flows = sorted(api.get_json("structure/dataflow/*/*/+")["dataflows"], key=lambda f: (f["agencyID"], f["id"]))
    structures = api.get_json("structure/datastructure/*/*/+")["dataStructures"]
    meta_dir = run_dir / "metadata"
    write_json(meta_dir / "dataflows.json", flows)
    write_json(meta_dir / "datastructures.json", structures)
    def dims_of(dsd):
        dims = ((dsd.get("dataStructureComponents") or {}).get("dimensionList") or {}).get("dimensions") or []
        return [d["id"] for d in sorted(dims, key=lambda d: d.get("position", 0))]

    # The catalogue lists only the NEWEST version of each structure, but a dataset can use an older one
    # with other dimensions (PSBS uses DSD_PSBS 2.0.0 with 5 dimensions; the catalogue has 3.0.0 with 6).
    # Request keys must have exactly the dataset's own dimensions - the IMF answers a wrong key with 403.
    dims_by_dsd = {(d["agencyID"], d["id"], d["version"]): dims_of(d) for d in structures}
    newest = {(d["agencyID"], d["id"]): d["version"] for d in structures}

    def covers(wanted: str, version: str) -> bool:
        """Does a structure reference like '5.0+.0' (any 5.x with x >= 0) or '2.0.0' (exactly) match `version`?"""
        if "+" not in wanted:
            return wanted == version
        w, v = wanted.split("."), version.split(".")
        try:
            return len(w) >= 2 and len(v) >= 2 and w[0] == v[0] and int(v[1]) >= int(w[1].rstrip("+"))
        except ValueError:
            return False

    def dims_for(flow) -> list:
        match = re.search(r"=([^:]+):([^(]+)\(([^)]+)\)", flow.get("structure") or "")
        if not match:
            return []
        agency, dsd_id, wanted = match.groups()
        have = newest.get((agency, dsd_id))
        if have and covers(wanted, have):
            return dims_by_dsd[(agency, dsd_id, have)]
        if match.groups() in dims_by_dsd:
            return dims_by_dsd[match.groups()]
        try:  # another version than the catalogue's: ask for the exact structure this dataset uses
            ref = api.get_json(f"structure/dataflow/{flow['agencyID']}/{flow['id']}/{flow['version']}"
                               f"?references=datastructure")
            found = [d for d in ref.get("dataStructures") or [] if d.get("id") == match.group(2)]
            if found:
                dims = dims_of(found[0])
                dims_by_dsd[match.groups()] = dims
                log.info("%s:%s uses %s %s: dimensions %s", flow["agencyID"], flow["id"], found[0]["id"],
                         found[0].get("version"), ".".join(dims))
                return dims
        except Exception as exc:
            log.warning("structure of %s:%s not available (%.150s)", flow["agencyID"], flow["id"], exc)
        return []  # unknown layout: the dataset is fetched in one request ('*')

    only, exclude = patterns(params["datasets"]), patterns(params["exclude_datasets"])

    def matches(flow, pats):
        names = [flow["id"].upper(), f"{flow['agencyID']}:{flow['id']}".upper()]
        return any(fnmatch.fnmatchcase(n, p.upper()) for p in pats for n in names)

    for p in only + exclude:
        if not any(matches(f, [p]) for f in flows):
            log.warning("No dataset matches %r (see metadata/dataflows.json for the IDs)", p)
    selected = [f for f in flows if (not only or matches(f, only)) and not (exclude and matches(f, exclude))
                and not (params["skip_vintages"] and f["id"].endswith("_VINTAGE"))]
    if not selected:
        raise ValueError(f"No dataset matches Only These Datasets '{params['datasets']}' "
                         f"and Exclude Datasets '{params['exclude_datasets']}'.")

    previous = Path(run_info["previous_run"]) if run_info.get("previous_run") else None
    units, reused = [], 0
    for flow in selected:
        unit = {"key": f"{flow['agencyID']}_{flow['id']}", "ref": f"{flow['agencyID']}:{flow['id']}",
                "agency": flow["agencyID"], "id": flow["id"], "version": flow["version"],
                "name": text(flow, "name"), "last_updated": last_updated(flow),
                "dims": dims_for(flow)}
        mine = read_json(state_file(run_dir, unit["key"]))
        if (mine and mine.get("format") == fmt and mine.get("check") in GOOD_CHECKS
                and (not mine.get("file") or (run_dir / mine["file"]).is_file())):
            reused += mine.get("status") == "reused"
            continue  # already finished in this DAG run
        prev = read_json(state_file(previous, unit["key"])) if previous else None
        if (prev and prev.get("format") == fmt and prev.get("version") == unit["version"]
                and prev.get("last_updated") == unit["last_updated"] and prev.get("check") in GOOD_CHECKS):
            src = previous / prev["file"] if prev.get("file") else None
            if src is None or src.is_file():
                if src is not None:
                    link_or_copy(src, run_dir / prev["file"])
                write_json(state_file(run_dir, unit["key"]), dict(prev, status="reused", reused_from=previous.name))
                reused += 1
                continue
        unit["size_hint"] = (prev or {}).get("rows") or 0
        units.append(unit)
    units.sort(key=lambda u: -u["size_hint"])  # biggest first, so the longest downloads start early

    write_json(run_dir / "_data" / "selection.json", [f"{f['agencyID']}_{f['id']}" for f in selected])
    write_json(run_dir / "_data" / "units.json", units)
    print(f"{len(flows)} datasets published, {len(selected)} selected, {reused} unchanged since the previous run "
          f"(reused), {len(units)} to download, {PARALLEL_TASKS} at a time.")
    return units


def task_download(params, run_info, unit) -> dict:
    """Download one dataset. Airflow retries continue where the previous attempt stopped."""
    run_dir = Path(run_info["run_dir"])
    setup_logging(run_dir, unit["key"])
    fmt = params["file_format"]
    load_libraries(fmt == "parquet")
    start_watchdog(STALL_MINUTES * 60)
    api = make_api(params, run_dir)
    log.info("%s - %s", unit["ref"], unit["name"])
    base = {k: unit[k] for k in ("ref", "agency", "id", "version", "name", "last_updated")}
    try:
        entry = dump_dataset(api, unit, run_dir, fmt, int(params["threads_per_task"]),
                             float(params["max_wait_minutes"]) * 60)
    except Exception as exc:
        write_json(state_file(run_dir, unit["key"]), dict(base, format=fmt, status="FAILED", check="FAILED",
                                                          error=str(exc)[:500]))
        raise
    write_json(state_file(run_dir, unit["key"]), dict(base, **entry))
    log.log(logging.WARNING if entry["check"].startswith("MISMATCH") else logging.INFO,
            "    %s rows, %s series - %s", f"{entry['rows']:,}", f"{entry['series_received']:,}", entry["check"])
    return {"dataset": unit["ref"], "rows": entry["rows"], "check": entry["check"]}


def verify_one(run_dir: Path, key: str, state: dict | None) -> dict:
    """Re-check one dataset after download: file present, checksum, row count, footer, series check."""
    row = {"dataset": key, "file": (state or {}).get("file"), "rows_recorded": (state or {}).get("rows"),
           "rows_in_file": None, "sha256_ok": None, "check": (state or {}).get("check"),
           "reused_from": (state or {}).get("reused_from"), "verified": False, "problem": ""}
    if not state:
        row["problem"] = "not downloaded (its task failed or did not run)"
        return row
    if state.get("status") == "FAILED":
        row["problem"] = f"download failed: {state.get('error', '')}"
        return row
    if state.get("check") == "no data":
        row["verified"] = True
        return row
    path = run_dir / (state.get("file") or "")
    if not state.get("file") or not path.is_file():
        row["problem"] = "file missing"
        return row
    try:
        row["sha256_ok"] = sha256_of(path) == state.get("sha256")
        if path.suffix == ".parquet":
            with pa.OSFile(str(path), "rb") as source:
                row["rows_in_file"] = pq.ParquetFile(source).metadata.num_rows  # also proves the footer is intact
        else:
            row["rows_in_file"] = count_csv_rows(path)
    except Exception as exc:
        row["problem"] = f"file cannot be read: {exc}"
        return row
    problems = []
    if not row["sha256_ok"]:
        problems.append("checksum differs from the one recorded at download")
    if row["rows_in_file"] != state.get("rows"):
        problems.append(f"{row['rows_in_file']} rows in the file, {state.get('rows')} recorded")
    if str(state.get("check", "")).startswith("MISMATCH"):
        problems.append(state["check"])
    row["problem"] = "; ".join(problems)
    row["verified"] = not problems
    return row


def task_verify(params, run_info) -> dict:
    """Verify every selected dataset, write datasets.csv / manifest.json / verification_report.csv,
    rotate old runs, and fail if anything did not verify."""
    run_dir = Path(run_info["run_dir"])
    data_dir = run_dir / "_data"
    setup_logging(run_dir, "verify")
    selection = read_json(data_dir / "selection.json")
    if selection is None:
        raise RuntimeError("discover_datasets did not finish, so nothing was downloaded - see its log")
    states = {key: read_json(state_file(run_dir, key)) for key in selection}
    load_libraries(any((s or {}).get("format") == "parquet" for s in states.values()))

    with ThreadPoolExecutor(max_workers=4, thread_name_prefix="verify") as pool:
        report = list(pool.map(lambda k: verify_one(run_dir, k, states[k]), selection))
    fields = ["dataset", "verified", "problem", "file", "rows_recorded", "rows_in_file", "sha256_ok", "check",
              "reused_from"]
    with open(data_dir / "verification_report.csv", "w", newline="", encoding="utf-8") as fh:
        w = csv.DictWriter(fh, fieldnames=fields)
        w.writeheader()
        w.writerows(report)
    write_json(data_dir / "manifest.json", {k: s for k, s in states.items() if s})

    verified = {r["dataset"]: r for r in report}
    records = []
    for flow in read_json(run_dir / "metadata" / "dataflows.json") or []:
        key = f"{flow['agencyID']}_{flow['id']}"
        st, vr = states.get(key) or {}, verified.get(key) or {}
        records.append({
            "agency": flow["agencyID"], "id": flow["id"], "version": flow["version"], "name": text(flow, "name"),
            "description": text(flow, "description"), "last_updated": last_updated(flow),
            "selected": key in states, "status": st.get("status") or ("not downloaded" if key in states else ""),
            "verified": vr.get("verified", ""), "problem": vr.get("problem", ""), "file": st.get("file"),
            "rows": st.get("rows"), "series_expected": st.get("series_expected"),
            "series_received": st.get("series_received"), "duplicates": st.get("duplicates"),
            "check": st.get("check"), "note": st.get("note"), "obs_value_type": st.get("obs_value_type"),
            "bytes": st.get("bytes"), "sha256": st.get("sha256"), "downloaded_at": st.get("downloaded_at"),
            "reused_from": st.get("reused_from")})
    if records:
        with open(data_dir / "datasets.csv", "w", newline="", encoding="utf-8") as fh:
            w = csv.DictWriter(fh, fieldnames=list(records[0]))
            w.writeheader()
            w.writerows(records)

    base = run_dir.parent
    rotate_run_folders(base, max(1, int(params["runs_to_keep"])), protect={run_dir})
    bad = [r for r in report if not r["verified"]]
    notes = [k for k, s in states.items() if s and s.get("note")]
    rows_total = sum((s or {}).get("rows") or 0 for s in states.values())
    print("")
    print("=" * 70)
    print("IMF DATA INGESTION COMPLETE")
    print("=" * 70)
    print(f"Output dir          : {run_dir}")
    print(f"Datasets selected   : {len(selection)}")
    print(f"Downloaded / reused : {sum(1 for s in states.values() if s and s.get('status') == 'downloaded')} / "
          f"{sum(1 for s in states.values() if s and s.get('status') == 'reused')}")
    print(f"No data at the IMF  : {sum(1 for s in states.values() if s and s.get('check') == 'no data')}")
    print(f"Rows                : {rows_total:,}")
    print(f"Verified OK         : {len(report) - len(bad)} of {len(report)}")
    print(f"Datasets index      : {data_dir / 'datasets.csv'}")
    print(f"Verification report : {data_dir / 'verification_report.csv'}")
    if notes:
        print(f"Notes (see datasets.csv) : {', '.join(notes)}")
    print(f"Run folders kept    : {[p.name for p in list_run_folders(base)]}")
    print("=" * 70)
    if bad:
        for r in bad[:50]:
            print(f"NOT VERIFIED  {r['dataset']}: {r['problem']}")
        raise RuntimeError(f"{len(bad)} dataset(s) did not verify: {', '.join(r['dataset'] for r in bad[:20])}"
                           f"{' ...' if len(bad) > 20 else ''} (details in {data_dir / 'verification_report.csv'})")
    return {"output_directory": str(run_dir), "datasets": len(selection), "verified": len(report),
            "rows": rows_total, "datasets_csv": str(data_dir / "datasets.csv")}


# ============================================================
# DAG
# ============================================================

try:  # Airflow 3
    from airflow.sdk import DAG, Param, task  # noqa: E402
except ImportError:  # Airflow 2
    from airflow import DAG  # noqa: E402
    from airflow.decorators import task  # noqa: E402
    from airflow.models.param import Param  # noqa: E402


with DAG(
    dag_id="imf_data_ingestion",

    start_date=datetime(2026, 1, 1),

    schedule=None,

    catchup=False,

    max_active_runs=1,

    default_args={
        # a failed dataset is retried later and resumes where it stopped
        "retries": 3,
        "retry_delay": timedelta(minutes=10),
    },

    tags=[
        "imf",
        "sdmx",
        "macroeconomics",
        "ingestion",
    ],

    params={

        "target_directory": Param(
            default="/DATA/Media/programs_and_routines/imf_data/outbound",
            type="string",
            title="Target Directory Location",
            description=(
                "Base folder. Every DAG run gets its own sub-folder named "
                "imf_data_run_<YYYYMMDD>_<HHMMSS>_<unix timestamp>."
            ),
        ),

        "runs_to_keep": Param(
            default=3,
            type="integer",
            minimum=1,
            title="Runs To Keep",
            description=(
                "How many run folders to keep. When a run finishes, the oldest run folders beyond "
                "this number are deleted. Unchanged files are hard-linked between runs, so extra "
                "runs only cost space for datasets that changed."
            ),
        ),

        "file_format": Param(
            default="parquet",
            type="string",
            enum=["parquet", "csv"],
            title="File Format",
            description="parquet (default) or csv - one file per dataset.",
        ),

        "datasets": Param(
            default=None,
            type=["null", "string"],
            title="Only These Datasets",
            description=(
                "Dataset IDs or AGENCY:ID, separated by commas or spaces, wildcards allowed "
                "(e.g. 'CPI, WEO, BOP*'). Leave empty for ALL datasets."
            ),
        ),

        "exclude_datasets": Param(
            default=None,
            type=["null", "string"],
            title="Exclude Datasets",
            description="Datasets to skip, same format as above (e.g. 'IMTS*'). Leave empty to skip none.",
        ),

        "skip_vintages": Param(
            default=False,
            type="boolean",
            title="Skip Vintage Snapshots",
            description="Skip the *_VINTAGE datasets (frozen copies of a dataset as published in a given month).",
        ),

        "reuse_previous_run": Param(
            default=True,
            type="boolean",
            title="Reuse Unchanged Datasets From Previous Run",
            description=(
                "Hard-link datasets the IMF has not updated since the previous run instead of "
                "downloading them again. Much faster and far fewer requests to the IMF."
            ),
        ),

        "max_requests_per_second": Param(
            default=2.0,
            type="number",
            minimum=0.1,
            maximum=10,
            title="Max Requests Per Second",
            description=(
                "TOTAL requests per second to api.imf.org, shared by all parallel tasks and threads. "
                "The IMF documents a limit of 10 requests per 5 seconds per IP, hence 2."
            ),
        ),

        "threads_per_task": Param(
            default=2,
            type="integer",
            minimum=1,
            maximum=8,
            title="Threads Per Task",
            description=(
                "Requests of one big dataset fetched at the same time. Does not raise the request "
                "rate (the budget above caps it); it keeps the IMF's slow responses from blocking."
            ),
        ),

        "max_wait_minutes": Param(
            default=60,
            type="integer",
            minimum=5,
            maximum=720,
            title="Max Wait Minutes",
            description="How long one request keeps being retried after network errors before the dataset fails.",
        ),
    },
) as dag:

    @task
    def prepare_run_folder(**context):
        """Create this run's folder and rotate old run folders."""
        return task_prepare(context["params"], context.get("dag_run"))

    @task
    def discover_datasets(run_info: dict, **context):
        """Read the IMF catalogue; reuse unchanged datasets; return the rest."""
        return task_discover(context["params"], run_info)

    @task(
        # several datasets in parallel; they all share one request budget
        max_active_tis_per_dag=PARALLEL_TASKS,
        execution_timeout=timedelta(hours=UNIT_TIME_LIMIT_HOURS),
    )
    def download_dataset(unit: dict, run_info: dict, **context):
        """Download one dataset. Retries resume where it stopped."""
        return task_download(context["params"], run_info, unit)

    @task(trigger_rule="all_done", retries=0)
    def verify_downloads(finished, run_info: dict, **context):
        """Verify every file, write the reports, rotate old runs; fail if anything did not verify."""
        return task_verify(context["params"], run_info)

    run_info = prepare_run_folder()
    units = discover_datasets(run_info)
    finished = download_dataset.partial(run_info=run_info).expand(unit=units)
    verify_downloads(finished, run_info)
