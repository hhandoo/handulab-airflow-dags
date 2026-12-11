"""
openFDA ingestion - Airflow DAG (parallel, rate-limited, self-verifying)
=========================================================================
Downloads ALL openFDA data (https://open.fda.gov/apis/) - every endpoint of drug, device, food,
animal & veterinary, cosmetic, tobacco, other, research and transparency - from openFDA's bulk
download files (listed at https://api.fda.gov/download.json), converts every file to Parquet
(by default) and verifies everything. Same layout and behaviour as the IMF, World Bank and WHO DAGs.

The query API (api.fda.gov) returns at most a few thousand records per query and 1,000 queries a day
without a key, so "everything" only comes through the bulk files: about 31 endpoints in roughly 2,400
zipped JSON files (around 140 GB zipped; drug/event alone is about 115 GB).

Every parameter has a default, so the DAG can be triggered without any input.

How it stays fast without overloading openFDA
---------------------------------------------
* The files are split into BATCHES groups of about equal size (one Airflow task each; Airflow allows
  at most 1,024 mapped tasks). PARALLEL_TASKS groups run at once - each in its own process, so the
  JSON conversion uses several CPU cores - and each fetches "Threads Per Task" files at the same time.
* All tasks and threads share ONE request budget per website ("Max Requests Per Second"), enforced
  across processes with a lock file in the run folder; 429 / 503 answers pause every task together.
* Files whose version (ETag) did not change since the previous run are not downloaded again: their
  Parquet files are hard-linked from the previous run (no extra disk space).
* Dropped connections continue at the byte they stopped at (HTTP Range, tied to the file's ETag), up
  to "Max Wait Minutes" without data; a stall watchdog restarts a stuck task; Airflow retries a failed
  group, skipping the files it already finished.

Tasks
-----
  prepare_run_folder -> creates <target>/openfda_run_<YYYYMMDD>_<HHMMSS>_<unix> (one per DAG run),
                        deletes run folders beyond "Runs To Keep"
  discover_datasets  -> reads download.json, splits the selected files into groups
  download_dataset   -> one mapped task per group, PARALLEL_TASKS at a time
  verify_downloads   -> re-checks every file, writes the reports, final rotation; fails the run if
                        anything did not verify

Output layout (inside each run folder):

  <category>/<endpoint>/<part>.parquet   one Parquet file per openFDA file, e.g.
                                         drug/event/2004q3_drug-event-0001-of-0005.parquet;
                                         each endpoint folder is one dataset (read it whole with
                                         DuckDB: read_parquet('drug/event/*.parquet', union_by_name=true))
  metadata/download.json                 openFDA's list of files (export dates, record counts)
  _data/datasets.csv                     every endpoint: files, records expected / received, status
  _data/verification_report.csv          every file: result of the post-download verification
  _data/manifest.json                    per file: source version, records, check, SHA-256
  _data/state/ logs/ ratelimit/ tmp/     working files

Columns: one row per openFDA record. Top-level fields become columns (text); nested objects and lists
(e.g. drug/event "patient", the "openfda" annotations) are stored as JSON text in their column, so
nothing is lost and no schema has to be guessed. Files of one endpoint can have slightly different
columns (a field missing from every record of a file), hence union_by_name above.

What is checked
---------------
* While downloading: the byte count must match the published file, the zip's CRC must be correct and
  the number of records must equal the count openFDA lists for the file.
* After downloading (verify_downloads): every file exists, its SHA-256 matches the one recorded when it
  was written, its row count matches and Parquet footers are readable.

Requirements on the Airflow workers:  pip install requests pandas pyarrow
The shared request budget uses a lock file, so all tasks must run on the same machine or share the
target directory over a filesystem with locking.
"""

from __future__ import annotations

import collections
import csv
import fnmatch
import hashlib
import http.client
import io
import json
import logging
import os
import random
import re
import shutil
import threading
import time
import zipfile
from concurrent.futures import ThreadPoolExecutor, as_completed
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

# pandas / pyarrow are imported when a task runs, not every time Airflow parses this file
pd = pa = pc = pq = None


# ============================================================
# Tuning knobs that Airflow needs at parse time
# ============================================================

# How many groups of files are processed at the same time, each in its own process. Converting JSON
# is CPU work, so this is roughly how many CPU cores the DAG keeps busy. More parallel tasks do NOT
# add load beyond "Max Requests Per Second": they all share that budget.
PARALLEL_TASKS = 3

# The selected files are split into this many groups (= mapped tasks; Airflow's limit is 1024).
BATCHES = 64

# A group is stopped and retried if it runs longer than this. Retries skip finished files.
UNIT_TIME_LIMIT_HOURS = 12

# If a task makes no progress at all for this long (no data, no deliberate wait), it is
# considered stuck and is restarted by Airflow.
STALL_MINUTES = 30

# Pause (seconds) applied to ALL tasks after each consecutive "slow down" answer (429 / 503).
COOLDOWNS = [30, 60, 120, 300, 600, 600]

# (connect, read) timeouts in seconds - no request can hang forever.
API_TIMEOUT = (30, 300)
FILE_TIMEOUT = (30, 120)


CATALOG_URL = "https://api.fda.gov/download.json"
USER_AGENT = "openfda-airflow/1.0 (python-requests)"
READ_CHUNK = 1 << 16              # bytes read from the network at a time
CHUNK_ROWS = 10_000               # records converted and written at a time ...
CHUNK_CHARS = 32 << 20            # ... or fewer, once they come from this much JSON text
ROW_GROUP_ROWS = 100_000          # rows per Parquet row group ...
ROW_GROUP_BYTES = 256 << 20       # ... or fewer, once they hold this many bytes
TRANSIENT_STATUS = {408, 425, 429, 500, 502, 503, 504}
GOOD_CHECKS = ("OK",)
RUN_PREFIX = "openfda_run"

log = logging.getLogger("openfda")


def load_libraries(need_parquet: bool):
    """Import pandas (and pyarrow for Parquet) inside the task process."""
    global pd, pa, pc, pq
    if pd is None:
        import pandas as _pd
        pd = _pd
    if need_parquet and pa is None:
        try:
            import pyarrow as _pa
            import pyarrow.compute as _pc
            import pyarrow.parquet as _pq
        except ImportError as exc:
            raise ImportError("Parquet output needs pyarrow on the Airflow workers: pip install pyarrow "
                              "(or set File Format to csv)") from exc
        pa, pc, pq = _pa, _pc, _pq


class DownloadError(RuntimeError):
    """A download could not be completed."""


class DataIntegrityError(RuntimeError):
    """Downloaded data failed a consistency check."""


class Aborted(RuntimeError):
    """The download was stopped (another piece failed or the reader was closed)."""


class HttpError(RuntimeError):
    def __init__(self, status, text=""):
        super().__init__(f"HTTP {status} {text}".strip())
        self.status = status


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

    def __init__(self, folder: Path, rates: dict, default_rate: float):
        self.folder = folder
        self.folder.mkdir(parents=True, exist_ok=True)
        self.rates, self.default_rate = rates, default_rate
        self._thread_lock = threading.Lock()

    def _interval(self, host):
        return 1.0 / max(0.05, float(self.rates.get(host, self.default_rate)))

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
        interval = self._interval(host)

        def reserve(st, now):
            start = max(now, st["next"], st["cooldown_until"])
            st["next"] = start + interval * random.uniform(1.0, 1.25)
            return start - now
        while True:
            delay = self._update(host, reserve)
            if delay > 0:
                pause(delay)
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
            retry = Retry(total=3, connect=3, read=0, status=0, backoff_factor=2, respect_retry_after_header=False,
                          allowed_methods=frozenset({"GET", "HEAD", "POST"}))
            s.mount("https://", HTTPAdapter(max_retries=retry, pool_maxsize=4))
            s.headers["User-Agent"] = USER_AGENT
            self._tls.session = s
        return s

    def request(self, method: str, url: str, *, stream=False, timeout=API_TIMEOUT, **kwargs):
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
            self.limiter.cooldown(host, wait_s)  # pause EVERY parallel task for this website
            log.warning("%s answered %s - all tasks pause %ds", host, response.status_code, wait_s)


def is_transient(exc: BaseException) -> bool:
    """Errors worth retrying: network problems, broken downloads, 'busy' answers."""
    if isinstance(exc, HttpError):
        return exc.status in TRANSIENT_STATUS
    return isinstance(exc, (requests.RequestException, http.client.HTTPException, ConnectionError,
                            TimeoutError, EOFError))


def reason(exc: BaseException) -> str:
    """The underlying cause of a network error (e.g. 'NameResolutionError: ...' or 'ConnectTimeoutError'),
    instead of requests' long 'Max retries exceeded with url: ...' wrapper."""
    cause = exc
    for _ in range(6):
        inner = getattr(cause, "reason", None)
        if inner is None and cause.args and isinstance(cause.args[0], BaseException):
            inner = cause.args[0]
        if inner is None or inner is cause:
            break
        cause = inner
    text = cause.args[-1] if len(cause.args) > 1 and isinstance(cause.args[-1], str) else str(cause)
    if cause is not exc and ">: " in text:  # urllib3 prefixes the connection object: drop it
        text = text.split(">: ", 1)[1]
    return f"{type(cause).__name__}: {text}"[:220]


def retrying(what: str, fn, attempts: int = 6):
    """fn() with growing pauses after transient errors."""
    for attempt in range(1, attempts + 1):
        try:
            return fn()
        except Exception as exc:
            if not is_transient(exc) or attempt == attempts:
                raise
            wait_s = min(300, 15 * 2 ** (attempt - 1))
            log.warning("%s failed (%.150s) - retrying in %ds", what, exc, wait_s)
            pause(wait_s)


# --------------------------------------------------------------------------- #
# openFDA files
# --------------------------------------------------------------------------- #
class NewColumns(Exception):
    """A record has a field the file's first records did not have; the file is converted again."""

    def __init__(self, columns):
        super().__init__(f"new fields {columns}")
        self.columns = columns


WHITESPACE = re.compile(r"[ \t\n\r]*")


class JsonResultsReader:
    """The records of an openFDA file - {"meta": {...}, "results": [{...}, {...}, ...]} - one at a time,
    without loading the whole file into memory (unzipped files reach several GB)."""

    def __init__(self, stream, block=1 << 20):
        self.stream, self.block = stream, block
        self.buf, self.pos, self.eof, self.meta = "", 0, False, None
        self.last_size = 0  # characters of JSON text of the last value read
        self.decoder = json.JSONDecoder()

    def _fill(self):
        if self.eof:
            return False
        data = self.stream.read(self.block)
        HEARTBEAT.beat()
        if not data:
            self.eof = True
            return False
        self.buf, self.pos = self.buf[self.pos:] + data, 0
        return True

    def _peek(self):
        """Next non-blank character ('' at the end of the file)."""
        while True:
            self.pos = WHITESPACE.match(self.buf, self.pos).end()
            if self.pos < len(self.buf):
                return self.buf[self.pos]
            if not self._fill():
                return ""

    def _expect(self, char):
        found = self._peek()
        if found != char:
            raise DataIntegrityError(f"unexpected JSON: expected {char!r}, found {found!r}")
        self.pos += 1

    def _value(self):
        self._peek()
        while True:
            try:
                value, end = self.decoder.raw_decode(self.buf, self.pos)
                if end == len(self.buf) and not self.eof and not isinstance(value, (dict, list, str)):
                    raise ValueError("a number may continue in the next block")
                self.last_size, self.pos = end - self.pos, end
                return value
            except ValueError:
                if not self._fill():
                    raise DataIntegrityError("the file ends in the middle of a JSON value") from None

    def __iter__(self):
        self._expect("{")
        while True:
            char = self._peek()
            if char == "}":
                return
            if char == ",":
                self.pos += 1
                continue
            key = self._value()
            self._expect(":")
            if key != "results":
                value = self._value()
                if key == "meta":
                    self.meta = value
                continue
            self._expect("[")
            while True:
                char = self._peek()
                if char == "]":
                    self.pos += 1
                    break
                if char == ",":
                    self.pos += 1
                    continue
                if not char:
                    raise DataIntegrityError("the file ends inside the results list")
                yield self._value()


def cell(value):
    """A record value as text: scalars as text, nested objects / lists as compact JSON."""
    if value is None or isinstance(value, str):
        return value
    if isinstance(value, bool):
        return "true" if value else "false"
    if isinstance(value, (dict, list)):
        return json.dumps(value, ensure_ascii=False, separators=(",", ":"))
    return str(value)


class ParquetSink:
    """pyarrow Parquet writer (zstd, every column text) that groups chunks into row groups of about
    ROW_GROUP_ROWS rows or ROW_GROUP_BYTES bytes."""

    def __init__(self, path, columns):
        self.schema = pa.schema([pa.field(c, pa.string()) for c in columns])
        self._writer = pq.ParquetWriter(str(path), self.schema, compression="zstd")
        self._pending, self._rows, self._bytes = [], 0, 0

    def write_frame(self, frame):
        table = pa.Table.from_pandas(frame, schema=self.schema, preserve_index=False)
        self._pending.append(table)
        self._rows += table.num_rows
        self._bytes += getattr(table, "nbytes", 0)
        if self._rows >= ROW_GROUP_ROWS or self._bytes >= ROW_GROUP_BYTES:
            self._flush()

    def _flush(self):
        if self._rows:
            self._writer.write_table(pa.concat_tables(self._pending))
        self._pending, self._rows, self._bytes = [], 0, 0

    def close(self):
        self._flush()
        self._writer.close()

    def abort(self):
        self._pending, self._rows, self._bytes = [], 0, 0
        self._writer.close()


def convert_zip(zip_path: Path, target: Path, fmt: str, columns: list | None = None) -> dict:
    """Stream the records of a downloaded openFDA zip into a Parquet / CSV file. The columns are the
    fields of the first records (plus `columns`); a later record with another field makes the file
    convert again with that field (rare). Returns rows and columns."""
    while True:
        try:
            return _convert_once(zip_path, target, fmt, list(columns or []))
        except NewColumns as more:
            columns = (columns or []) + [c for c in more.columns if c not in (columns or [])]
            log.info("    %s: more fields than its first records showed - converting again", target.name)


def _convert_once(zip_path, target, fmt, columns):
    tmp = target.with_name(target.name + ".tmp")
    target.parent.mkdir(parents=True, exist_ok=True)
    sink = out = None
    rows, batch, chars, known = 0, [], 0, None

    def flush():
        nonlocal sink, out, batch, chars, known
        if known is None:  # first chunk: its fields fix the file's columns
            for record in batch:
                for key in record:
                    if key not in columns:
                        columns.append(key)
            known = set(columns)
            if fmt == "parquet":
                sink = ParquetSink(tmp, columns)
            else:
                out = open(tmp, "w", encoding="utf-8", newline="")
                csv.writer(out, lineterminator="\n").writerow(columns)
        new = [k for record in batch for k in record if k not in known]
        if new:
            raise NewColumns(list(dict.fromkeys(new)))
        frame = pd.DataFrame([[cell(r.get(c)) for c in columns] for r in batch], columns=columns, dtype=object)
        if sink is not None:
            sink.write_frame(frame)
        else:
            frame.to_csv(out, index=False, header=False, lineterminator="\n")
        batch, chars = [], 0
        HEARTBEAT.beat()

    try:
        with zipfile.ZipFile(zip_path) as archive:
            members = [m for m in archive.infolist() if not m.is_dir()]
            if len(members) != 1:
                raise DataIntegrityError(f"expected one file in the zip, found {len(members)}")
            with archive.open(members[0]) as raw:  # the zip's CRC is checked while reading
                reader = JsonResultsReader(io.TextIOWrapper(raw, encoding="utf-8-sig"))
                for record in reader:
                    if not isinstance(record, dict):
                        raise DataIntegrityError("a result is not a JSON object")
                    batch.append(record)
                    rows += 1
                    chars += reader.last_size
                    if len(batch) >= CHUNK_ROWS or chars >= CHUNK_CHARS:
                        flush()
        if batch or known is None:
            flush()
        if sink is not None:
            sink.close()
            sink = None
        if out is not None:
            out.close()
            out = None
        os.replace(tmp, target)
    finally:
        if sink is not None:
            sink.abort()
        if out is not None:
            out.close()
        if tmp.exists():
            tmp.unlink()
    return {"rows": rows, "columns": columns, "meta_total": ((reader.meta or {}).get("results") or {}).get("total")}


class SourceChanged(RuntimeError):
    """The file was replaced on the server while it was being downloaded."""


def download_file(http: Http, url: str, dest: Path, max_wait: float) -> dict:
    """Download `url` to `dest`; after a dropped connection continue at the exact byte (HTTP Range tied
    to the file's ETag). Gives up after `max_wait` seconds of retrying without data."""
    pos, size, etag, failures, waited, restarts = 0, None, None, 0, 0, 0
    dest.parent.mkdir(parents=True, exist_ok=True)
    with open(dest, "wb") as fh:
        while True:
            headers = {"Accept-Encoding": "identity"}
            if pos:
                headers["Range"] = f"bytes={pos}-"
                if etag and not etag.startswith("W/"):
                    headers["If-Match"] = etag
            try:
                response = http.request("GET", url, headers=headers, stream=True, timeout=FILE_TIMEOUT)
                try:
                    status, h = response.status_code, response.headers
                    if pos == 0:
                        if status != 200:
                            raise HttpError(status, f"for {url}")
                        length = h.get("Content-Length")
                        size = int(length) if length and length.isdigit() else None
                        etag = h.get("ETag")
                    elif status == 412 or (etag and h.get("ETag") and h.get("ETag") != etag):
                        raise SourceChanged("the file was replaced on the server during the download")
                    elif status != 206 or not h.get("Content-Range", "").startswith(f"bytes {pos}-"):
                        raise HttpError(status, f"the server did not continue at byte {pos:,}")
                    for chunk in response.iter_content(chunk_size=READ_CHUNK):
                        fh.write(chunk)
                        pos += len(chunk)
                        failures = waited = 0
                        HEARTBEAT.beat()
                finally:
                    response.close()
                if size is not None and pos < size:
                    raise EOFError(f"connection closed at byte {pos:,} of {size:,}")
                break
            except SourceChanged:
                restarts += 1
                if restarts > 2:
                    raise
                log.warning("    %s was replaced on the server - starting again", url.rsplit("/", 1)[-1])
                fh.seek(0)
                fh.truncate()
                pos, size, etag = 0, None, None
            except Exception as exc:
                if not is_transient(exc):
                    raise
                failures += 1
                wait_s = min(60, 2 ** failures)
                if waited + wait_s > max_wait:
                    raise DownloadError(f"no data for {int(waited // 60)} minutes of retrying ({reason(exc)})") from exc
                log.warning("    %s: connection problem at byte %s (%s) - retrying in %ds",
                            url.rsplit("/", 1)[-1], f"{pos:,}", reason(exc), wait_s)
                pause(wait_s)
                waited += wait_s
    if size is not None and pos != size:
        raise DownloadError(f"incomplete download: {pos:,} of {size:,} bytes")
    return {"etag": etag, "source_bytes": pos}


def head_etag(http: Http, url: str):
    try:
        response = http.request("HEAD", url, allow_redirects=True, timeout=(30, 60))
        return response.headers.get("ETag") if response.status_code == 200 else None
    except Exception:
        return None


def make_http(params, run_dir: Path) -> Http:
    return Http(SharedRateLimiter(run_dir / "_data" / "ratelimit", {}, float(params["max_requests_per_second"])))


def process_file(http: Http, unit: dict, run_dir: Path, previous: Path | None, fmt: str, max_wait: float) -> dict:
    """Download one openFDA file, convert it and return its state entry (or reuse last run's copy)."""
    final = run_dir / unit["category"] / unit["endpoint"] / f"{unit['stem']}.{fmt}"
    rel = final.relative_to(run_dir).as_posix()
    entry = {"key": unit["key"], "endpoint": f"{unit['category']}/{unit['endpoint']}", "url": unit["url"],
             "format": fmt, "records_expected": unit["records"], "export_date": unit["export_date"],
             "downloaded_at": datetime.now(timezone.utc).isoformat(timespec="seconds")}
    prev = read_json(state_file(previous, unit["key"])) if previous else None
    if prev and prev.get("format") == fmt and prev.get("check") == "OK" and prev.get("etag") and prev.get("file"):
        etag = head_etag(http, unit["url"])
        if etag == prev["etag"] and (previous / prev["file"]).is_file():
            link_or_copy(previous / prev["file"], run_dir / prev["file"])  # same file version as last run
            return dict(prev, status="reused", reused_from=previous.name)
    zip_path = run_dir / "_data" / "tmp" / f"{unit['key']}.zip"
    try:
        source = download_file(http, unit["url"], zip_path, max_wait)
        info = convert_zip(zip_path, final, fmt)
    finally:
        if zip_path.exists():
            zip_path.unlink()
    expected = unit["records"]
    check = "OK" if expected is None or info["rows"] == expected else \
        f"MISMATCH: {info['rows']:,} records in the file, openFDA lists {expected:,}"
    return dict(entry, **source, rows=info["rows"], columns=info["columns"], check=check, status="downloaded",
                file=rel, bytes=final.stat().st_size, sha256=sha256_of(final))


# --------------------------------------------------------------------------- #
# files, run folders, logging, helpers
# --------------------------------------------------------------------------- #
def read_csv_chunks(handle, **kwargs):
    """pandas CSV reader that keeps every value exactly as published: all text, no NA guessing."""
    return pd.read_csv(handle, dtype=object, keep_default_na=False, na_values=[""], encoding="utf-8-sig",
                       chunksize=CHUNK_ROWS, **kwargs)




def sha256_of(path) -> str:
    digest = hashlib.sha256()
    with open(path, "rb") as fh:
        for block in iter(lambda: fh.read(8 << 20), b""):
            digest.update(block)
            HEARTBEAT.beat()
    return digest.hexdigest()


def write_bytes(path: Path, data: bytes):
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(path.name + f".{os.getpid()}.{threading.get_ident()}.tmp")
    tmp.write_bytes(data)
    os.replace(tmp, path)


def write_json(path: Path, obj):
    write_bytes(path, json.dumps(obj, ensure_ascii=False, indent=1).encode("utf-8"))


def read_json(path: Path):
    try:
        return json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return None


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




def patterns(value) -> list[str]:
    """'WB_WDI, IMF_*' -> ['WB_WDI', 'IMF_*']; quotes are ignored."""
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


def human(n) -> str:
    """A byte count for people, e.g. 72.6 GB."""
    if n is None:
        return "?"
    value = float(n)
    for unit in ("bytes", "KB", "MB", "GB"):
        if value < 1000:
            return f"{value:.0f} {unit}" if unit == "bytes" else f"{value:.1f} {unit}"
        value /= 1000
    return f"{value:.2f} TB"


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


def stem_of(url: str, category: str, endpoint: str) -> str:
    """File name for an openFDA file: '.../drug/event/2004q3/drug-event-0001-of-0005.json.zip'
    -> '2004q3_drug-event-0001-of-0005'."""
    path = urlparse(url).path.strip("/")
    prefix = f"{category}/{endpoint}/"
    rest = path[len(prefix):] if path.startswith(prefix) else path.rsplit("/", 1)[-1]
    rest = re.sub(r"\.json\.zip$|\.zip$", "", rest)
    return re.sub(r"[^A-Za-z0-9._-]+", "_", rest.replace("/", "_")).strip("._") or "file"


def task_discover(params, run_info) -> list[dict]:
    """Read download.json and split the selected files into groups of about equal size."""
    run_dir = Path(run_info["run_dir"])
    setup_logging(run_dir, "discover")
    fmt = params["file_format"]
    http = make_http(params, run_dir)

    def fetch():
        response = http.request("GET", CATALOG_URL, timeout=API_TIMEOUT)
        if response.status_code >= 400:
            raise HttpError(response.status_code, response.text[:200])
        return response.content
    body = retrying("download.json", fetch)
    write_bytes(run_dir / "metadata" / "download.json", body)
    catalog = json.loads(body)["results"]

    endpoints = sorted(f"{c}/{e}" for c, eps in catalog.items() for e in eps)
    only, exclude = patterns(params["endpoints"]), patterns(params["exclude_endpoints"])

    def matches(name, pats):
        return any(fnmatch.fnmatchcase(name.lower(), p.lower()) for p in pats)

    for p in only + exclude:
        if not any(matches(e, [p]) for e in endpoints):
            log.warning("No endpoint matches %r (endpoints: %s)", p, ", ".join(endpoints))
    selected = [e for e in endpoints if (not only or matches(e, only)) and not (exclude and matches(e, exclude))]
    if not selected:
        raise ValueError(f"No endpoint matches Only These Endpoints '{params['endpoints']}' "
                         f"and Exclude Endpoints '{params['exclude_endpoints']}'.")

    units, seen = [], set()
    for name in selected:
        category, endpoint = name.split("/", 1)
        info = catalog[category][endpoint]
        for part in info.get("partitions") or []:
            stem = stem_of(part["file"], category, endpoint)
            key = f"{category}_{endpoint}_{stem}"
            while key in seen:
                key += "_"
            seen.add(key)
            units.append({"key": key, "category": category, "endpoint": endpoint, "stem": stem, "url": part["file"],
                          "records": part.get("records"), "size_mb": float(part.get("size_mb") or 0),
                          "export_date": info.get("export_date")})

    todo, done = [], 0
    for unit in units:
        mine = read_json(state_file(run_dir, unit["key"]))
        if (mine and mine.get("format") == fmt and mine.get("check") in GOOD_CHECKS and mine.get("file")
                and (run_dir / mine["file"]).is_file()):
            done += 1
            continue  # already finished in this DAG run (the task ran again)
        todo.append(unit)
    groups = [{"group": i + 1, "files": [], "size_mb": 0.0} for i in range(min(BATCHES, len(todo)))]
    for unit in sorted(todo, key=lambda u: -u["size_mb"]):  # biggest first into the emptiest group
        g = min(groups, key=lambda g: g["size_mb"])
        g["files"].append(unit)
        g["size_mb"] += unit["size_mb"] or 0.01
    write_json(run_dir / "_data" / "selection.json",
               [{k: u[k] for k in ("key", "category", "endpoint", "records")} for u in units])
    total_mb = sum(u["size_mb"] for u in todo)
    print(f"{len(endpoints)} endpoints, {len(selected)} selected with {len(units):,} files; {done:,} already done "
          f"in this run; {len(todo):,} files ({human(total_mb * 1e6)} zipped) in {len(groups)} groups, "
          f"{PARALLEL_TASKS} groups at a time.")
    return groups


def task_download(params, run_info, group) -> dict:
    """Download and convert one group of files, `threads_per_task` at a time. Every file is saved as soon
    as it is complete, so a retry of the task only fetches what is missing."""
    run_dir = Path(run_info["run_dir"])
    setup_logging(run_dir, f"group_{group['group']:03d}")
    fmt = params["file_format"]
    load_libraries(fmt == "parquet")
    start_watchdog(STALL_MINUTES * 60)
    http = make_http(params, run_dir)
    previous = Path(run_info["previous_run"]) if run_info.get("previous_run") else None
    max_wait = float(params["max_wait_minutes"]) * 60
    todo = []
    for unit in group["files"]:
        mine = read_json(state_file(run_dir, unit["key"]))
        if not (mine and mine.get("check") in GOOD_CHECKS and mine.get("format") == fmt and mine.get("file")
                and (run_dir / mine["file"]).is_file()):
            todo.append(unit)
    log.info("Group %d: %d files (%s zipped), %d to process", group["group"], len(group["files"]),
             human(group["size_mb"] * 1e6), len(todo))
    failed, counts = [], collections.Counter()

    def one(unit):
        try:
            entry = process_file(http, unit, run_dir, previous, fmt, max_wait)
        except Exception as exc:
            entry = {"key": unit["key"], "endpoint": f"{unit['category']}/{unit['endpoint']}", "url": unit["url"],
                     "format": fmt, "status": "FAILED", "check": "FAILED", "error": str(exc)[:500]}
        write_json(state_file(run_dir, unit["key"]), entry)
        return unit, entry

    with ThreadPoolExecutor(max_workers=max(1, int(params["threads_per_task"])), thread_name_prefix="file") as pool:
        for number, fut in enumerate(as_completed([pool.submit(one, u) for u in todo]), 1):
            unit, entry = fut.result()
            counts[entry["status"]] += 1
            if entry["status"] == "FAILED":
                failed.append(unit["key"])
                log.error("[%d/%d] %s FAILED: %s", number, len(todo), unit["key"], entry["error"])
            else:
                log.info("[%d/%d] %-60s %10s records  %s", number, len(todo), unit["key"],
                         f"{entry.get('rows') or 0:,}", entry["status"] if entry["check"] == "OK" else entry["check"])
    log.info("Group %d done: %s", group["group"], dict(counts))
    if failed:  # Airflow retries the task; finished files are skipped then
        raise RuntimeError(f"{len(failed)} file(s) failed: {', '.join(failed[:10])}")
    return {"group": group["group"], **counts}


def verify_one(run_dir: Path, item: dict, state: dict | None) -> dict:
    """Re-check one file after download: present, checksum, row count, footer."""
    st = state or {}
    row = {"file_key": item["key"], "endpoint": f"{item['category']}/{item['endpoint']}", "file": st.get("file"),
           "rows_recorded": st.get("rows"), "records_listed": item.get("records"), "rows_in_file": None,
           "sha256_ok": None, "check": st.get("check"), "reused_from": st.get("reused_from"), "verified": False,
           "problem": ""}
    if not state:
        row["problem"] = "not downloaded (its task failed or did not run)"
        return row
    if st.get("status") == "FAILED":
        row["problem"] = f"download failed: {st.get('error', '')}"
        return row
    path = run_dir / (st.get("file") or "")
    if not st.get("file") or not path.is_file():
        row["problem"] = "file missing"
        return row
    try:
        row["sha256_ok"] = sha256_of(path) == st.get("sha256")
        if path.suffix == ".parquet":
            with pa.OSFile(str(path), "rb") as source:
                row["rows_in_file"] = pq.ParquetFile(source).metadata.num_rows  # also proves the footer is intact
        else:
            with read_csv_chunks(str(path), usecols=[0]) as reader:
                row["rows_in_file"] = sum(len(chunk) for chunk in reader)
    except Exception as exc:
        row["problem"] = f"file cannot be read: {exc}"
        return row
    problems = []
    if not row["sha256_ok"]:
        problems.append("checksum differs from the one recorded at download")
    if row["rows_in_file"] != st.get("rows"):
        problems.append(f"{row['rows_in_file']} rows in the file, {st.get('rows')} recorded")
    if str(st.get("check", "")).startswith("MISMATCH"):
        problems.append(st["check"])
    row["problem"] = "; ".join(problems)
    row["verified"] = not problems
    return row


def task_verify(params, run_info) -> dict:
    """Verify every selected file, write datasets.csv / manifest.json / verification_report.csv, rotate
    old runs, and fail if anything did not verify."""
    run_dir = Path(run_info["run_dir"])
    data_dir = run_dir / "_data"
    setup_logging(run_dir, "verify")
    selection = read_json(data_dir / "selection.json")
    if selection is None:
        raise RuntimeError("discover_datasets did not finish, so nothing was downloaded - see its log")
    states = {i["key"]: read_json(state_file(run_dir, i["key"])) for i in selection}
    load_libraries(params["file_format"] == "parquet")

    with ThreadPoolExecutor(max_workers=8, thread_name_prefix="verify") as pool:
        report = list(pool.map(lambda i: verify_one(run_dir, i, states[i["key"]]), selection))
    fields = ["file_key", "endpoint", "verified", "problem", "file", "rows_recorded", "records_listed",
              "rows_in_file", "sha256_ok", "check", "reused_from"]
    with open(data_dir / "verification_report.csv", "w", newline="", encoding="utf-8") as fh:
        w = csv.DictWriter(fh, fieldnames=fields)
        w.writeheader()
        w.writerows(report)
    write_json(data_dir / "manifest.json", {k: s for k, s in states.items() if s})

    catalog = json.loads((run_dir / "metadata" / "download.json").read_text(encoding="utf-8"))["results"]
    by_endpoint = collections.defaultdict(list)
    for r in report:
        by_endpoint[r["endpoint"]].append(r)
    records = []
    for name in sorted(f"{c}/{e}" for c, eps in catalog.items() for e in eps):
        category, endpoint = name.split("/", 1)
        rows = by_endpoint.get(name, [])
        info = catalog[category][endpoint]
        columns = []
        for r in rows:
            for c in (states.get(r["file_key"]) or {}).get("columns") or []:
                if c not in columns:
                    columns.append(c)
        records.append({
            "endpoint": name, "selected": bool(rows), "export_date": info.get("export_date"),
            "files": len(info.get("partitions") or []), "files_verified": sum(1 for r in rows if r["verified"]),
            "records_listed": info.get("total_records"), "records_received": sum(r["rows_recorded"] or 0 for r in rows),
            "files_reused": sum(1 for r in rows if r["reused_from"]),
            "status": ("" if not rows else "complete" if all(r["verified"] for r in rows) else "INCOMPLETE"),
            "folder": f"{category}/{endpoint}", "columns": " ".join(columns)})
    with open(data_dir / "datasets.csv", "w", newline="", encoding="utf-8") as fh:
        w = csv.DictWriter(fh, fieldnames=list(records[0]))
        w.writeheader()
        w.writerows(records)

    base = run_dir.parent
    rotate_run_folders(base, max(1, int(params["runs_to_keep"])), protect={run_dir})
    bad = [r for r in report if not r["verified"]]
    count = collections.Counter((s or {}).get("status") for s in states.values())
    print("")
    print("=" * 70)
    print("OPENFDA INGESTION COMPLETE")
    print("=" * 70)
    print(f"Output dir           : {run_dir}")
    print(f"Endpoints selected   : {sum(1 for r in records if r['selected'])}")
    print(f"Files                : {len(selection):,} (downloaded {count['downloaded']:,}, reused {count['reused']:,})")
    print(f"Records              : {sum((s or {}).get('rows') or 0 for s in states.values()):,}")
    print(f"Verified OK          : {len(report) - len(bad):,} of {len(report):,}")
    print(f"Endpoints index      : {data_dir / 'datasets.csv'}")
    print(f"Verification report  : {data_dir / 'verification_report.csv'}")
    print(f"Run folders kept     : {[p.name for p in list_run_folders(base)]}")
    print("=" * 70)
    if bad:
        for r in bad[:50]:
            print(f"NOT VERIFIED  {r['file_key']}: {r['problem']}")
        raise RuntimeError(f"{len(bad)} file(s) did not verify: {', '.join(r['file_key'] for r in bad[:10])}"
                           f"{' ...' if len(bad) > 10 else ''} (details in {data_dir / 'verification_report.csv'})")
    return {"output_directory": str(run_dir), "files": len(selection), "verified": len(report),
            "datasets_csv": str(data_dir / "datasets.csv")}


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
    dag_id="openfda_ingestion",

    start_date=datetime(2026, 1, 1),

    schedule=None,

    catchup=False,

    max_active_runs=1,

    default_args={
        # a failed group is retried later and skips the files it already finished
        "retries": 3,
        "retry_delay": timedelta(minutes=10),
    },

    tags=[
        "fda",
        "openfda",
        "health",
        "ingestion",
    ],

    params={

        "target_directory": Param(
            default="/DATA/Media/programs_and_routines/openfda/outbound",
            type="string",
            title="Target Directory Location",
            description=(
                "Base folder. Every DAG run gets its own sub-folder named "
                "openfda_run_<YYYYMMDD>_<HHMMSS>_<unix timestamp>."
            ),
        ),

        "runs_to_keep": Param(
            default=2,
            type="integer",
            minimum=1,
            title="Runs To Keep",
            description=(
                "How many run folders to keep. When a run finishes, the oldest run folders beyond this number "
                "are deleted. Unchanged files are hard-linked between runs, so extra runs only cost space for "
                "files that changed."
            ),
        ),

        "file_format": Param(
            default="parquet",
            type="string",
            enum=["parquet", "csv"],
            title="File Format",
            description="parquet (default) or csv - one file per openFDA file, one folder per endpoint.",
        ),

        "endpoints": Param(
            default=None,
            type=["null", "string"],
            title="Only These Endpoints",
            description=(
                "Endpoints as category/endpoint, separated by commas or spaces, wildcards allowed "
                "(e.g. 'drug/label, device/*'). Leave empty for ALL endpoints."
            ),
        ),

        "exclude_endpoints": Param(
            default=None,
            type=["null", "string"],
            title="Exclude Endpoints",
            description=(
                "Endpoints to skip, same format as above (e.g. 'drug/event' - about 115 GB zipped). "
                "Leave empty to skip none."
            ),
        ),

        "reuse_previous_run": Param(
            default=True,
            type="boolean",
            title="Reuse Unchanged Files From Previous Run",
            description=(
                "Hard-link files whose version (ETag) did not change since the previous run instead of "
                "downloading and converting them again."
            ),
        ),

        "max_requests_per_second": Param(
            default=1.0,
            type="number",
            minimum=0.1,
            maximum=20,
            title="Max Requests Per Second",
            description="TOTAL requests per second to openFDA, shared by all parallel tasks and threads.",
        ),

        "threads_per_task": Param(
            default=2,
            type="integer",
            minimum=1,
            maximum=8,
            title="Threads Per Task",
            description=(
                "Files handled at the same time inside each parallel task (one can download while another "
                "converts). Does not raise the request rate: the budget above caps it."
            ),
        ),

        "max_wait_minutes": Param(
            default=60,
            type="integer",
            minimum=5,
            maximum=720,
            title="Max Wait Minutes",
            description="How long a broken download keeps being retried without receiving data before the file fails.",
        ),
    },
) as dag:

    @task
    def prepare_run_folder(**context):
        """Create this run's folder and rotate old run folders."""
        return task_prepare(context["params"], context.get("dag_run"))

    @task
    def discover_datasets(run_info: dict, **context):
        """Read download.json; split the selected files into groups."""
        return task_discover(context["params"], run_info)

    @task(
        # several groups in parallel; they all share one request budget
        max_active_tis_per_dag=PARALLEL_TASKS,
        execution_timeout=timedelta(hours=UNIT_TIME_LIMIT_HOURS),
    )
    def download_dataset(unit: dict, run_info: dict, **context):
        """Download and convert one group of files. Retries skip what is finished."""
        return task_download(context["params"], run_info, unit)

    @task(trigger_rule="all_done", retries=0)
    def verify_downloads(finished, run_info: dict, **context):
        """Verify every file, write the reports, rotate old runs; fail if anything did not verify."""
        return task_verify(context["params"], run_info)

    run_info = prepare_run_folder()
    units = discover_datasets(run_info)
    finished = download_dataset.partial(run_info=run_info).expand(unit=units)
    verify_downloads(finished, run_info)
