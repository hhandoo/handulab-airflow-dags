"""
World Bank Data360 ingestion - Airflow DAG (parallel, rate-limited, self-verifying)
====================================================================================
Downloads every dataset published on World Bank Data360
(https://data360.worldbank.org) as one file per dataset - Parquet by default -
plus each dataset's metadata and the metadata of every indicator, then
verifies every file.

Every parameter has a default, so the DAG can be triggered without any input.

How it stays fast without overloading the World Bank
----------------------------------------------------
* Every dataset is its own Airflow task; PARALLEL_TASKS of them run at once,
  biggest datasets first.
* Each dataset comes from the World Bank's published bulk file, fetched as
  32 MB pieces with HTTP Range requests, several pieces at once ("Streams Per
  File") while pandas/pyarrow convert the file in order - no intermediate file.
* All tasks and threads share ONE request budget per website ("API Requests
  Per Second" for data360api.worldbank.org, "File Requests Per Second" for the
  bulk files), enforced across processes with a lock file in the run folder.
* If a server answers 429 / 503 ("too many requests" / "busy"), EVERY task
  pauses together, then resumes.
* Datasets whose bulk file did not change since the previous run (same ETag)
  are not downloaded again: their files are hard-linked from the previous run.
* A dropped connection continues at the byte it stopped at (up to "Max Wait
  Minutes" without data). Every piece is tied to the file's version (ETag), so
  two versions of a file are never mixed. A stall watchdog restarts a stuck task.

Tasks
-----
  prepare_run_folder -> creates <target>/wb_data360_run_<YYYYMMDD>_<HHMMSS>_<unix>,
                        deletes run folders beyond "Runs To Keep"
  discover_datasets  -> reads the Data360 catalogue, checks every bulk file,
                        reuses unchanged datasets, returns the rest (largest first)
  download_dataset   -> one mapped task per dataset, PARALLEL_TASKS at a time
  verify_downloads   -> re-checks every file, writes the reports, final
                        rotation; fails the run if anything did not verify

Output layout (inside each run folder):

  <DATASET_ID>.parquet               one file per dataset, e.g. WB_WDI.parquet
  metadata/datasets.json             the full catalogue entry of every dataset
  metadata/<ID>.json                 the dataset's metadata as published
  metadata/<ID>_indicators.json.gz   full metadata of every indicator of the dataset
  _data/datasets.csv                 every dataset: description, size, rows, checks, status
  _data/indicators.csv               every indicator: name, definition, unit, source, topics, ...
  _data/verification_report.csv      result of the post-download verification
  _data/manifest.json                per dataset: source file version, rows, check, SHA-256
  _data/state/ logs/ ratelimit/      working files

What is checked
---------------
* While downloading: the byte count (and the MD5, when the server publishes
  one) must match the published file exactly. CSV output is the file byte for
  byte; Parquet is converted from the stream with every value read as text
  (pandas' NA guessing off, so codes such as "NA" survive); OBS_VALUE becomes
  float64 only if every value is numeric. Rows are compared with the count the
  Data360 API reports; where the World Bank's own file and API disagree, both
  numbers are kept in datasets.csv. Datasets with no bulk file are paged from
  the API, values kept exactly as sent; their row count must equal the API's
  and duplicate rows are counted.
* After downloading (verify_downloads): every file exists, its SHA-256 matches
  the one recorded when it was written, Parquet footers are readable and their
  row counts match, CSV sizes match the published files.

Requirements on the Airflow workers:  pip install requests pandas pyarrow
The shared request budget uses a lock file, so all tasks must run on the same
machine or share the target directory over a filesystem with locking.
"""

from __future__ import annotations

import base64
import collections
import csv
import fnmatch
import gzip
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
from concurrent.futures import ThreadPoolExecutor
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

# How many datasets download at the same time. More parallel tasks do NOT add
# load beyond the request budgets: they all share them.
PARALLEL_TASKS = 4

# A single dataset is stopped and retried if it runs longer than this
# (the biggest file, WB_IDS, is about 73 GB as CSV).
UNIT_TIME_LIMIT_HOURS = 24

# If a task makes no progress at all for this long (no data, no deliberate
# wait), it is considered stuck and is restarted by Airflow.
STALL_MINUTES = 30

# Pause (seconds) applied to ALL tasks after each consecutive "slow down"
# answer (429 / 503).
COOLDOWNS = [30, 60, 120, 300, 600, 600]

# (connect, read) timeouts in seconds - no request can hang forever.
API_TIMEOUT = (30, 300)
FILE_TIMEOUT = (30, 120)


API = "https://data360api.worldbank.org"
API_HOST = urlparse(API).hostname
FILES_HOST = "data360files.worldbank.org"
USER_AGENT = "wb-data360-airflow/1.0 (python-requests)"
PAGE_SIZE = 1000                  # the Data360 API returns at most 1,000 records per call
CHUNK_ROWS = 50_000               # CSV rows parsed at a time (bounds memory use)
ROW_GROUP_ROWS = 500_000          # rows per Parquet row group
PIECE_BYTES = 32 << 20            # bytes per download request
READ_CHUNK = 1 << 16              # bytes read from the network at a time
VALUE_COLUMN = "OBS_VALUE"
TRANSIENT_STATUS = {408, 425, 429, 500, 502, 503, 504}
API_FIELDS = ["DATABASE_ID", "INDICATOR", "REF_AREA", "SEX", "AGE", "URBANISATION", "COMP_BREAKDOWN_1",
              "COMP_BREAKDOWN_2", "COMP_BREAKDOWN_3", "FREQ", "TIME_PERIOD", "OBS_VALUE", "UNIT_MEASURE",
              "UNIT_TYPE", "UNIT_MULT", "DECIMALS", "TIME_FORMAT", "AGG_METHOD", "OBS_STATUS", "OBS_CONF",
              "COMMENT_OBS", "COMMENT_TS", "DATA_SOURCE", "LATEST_DATA"]
RUN_PREFIX = "wb_data360_run"

log = logging.getLogger("wb_data360")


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


class SourceChanged(DownloadError):
    """The file was replaced on the server while it was being downloaded."""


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


class Data360:
    """Calls to the Data360 API."""

    def __init__(self, http: Http):
        self.http = http

    def _call(self, method, path, numbers_as_text=False, attempts=6, **kwargs):
        def call():
            response = self.http.request(method, f"{API}{path}", timeout=API_TIMEOUT, **kwargs)
            if response.status_code >= 400:
                raise HttpError(response.status_code, response.text[:200])
            if numbers_as_text:  # keep numbers exactly as sent: 12.50 stays "12.50"
                return response.json(parse_float=str, parse_int=str)
            return response.json()
        return retrying(path, call, attempts)

    def datasets(self):
        """Every published dataset, with its description (series_description)."""
        found = []
        while True:
            page = self._call("POST", "/data360/searchv2", json={
                "count": True, "search": "*", "filter": "type eq 'dataset'", "top": PAGE_SIZE, "skip": len(found)})
            values = page.get("value") or []
            found += values
            total = page.get("@odata.count")
            if not values or (total is not None and len(found) >= total) or (total is None and len(values) < PAGE_SIZE):
                break
        return [d for d in found if (d.get("series_description") or {}).get("database_id")]

    def data_page(self, dataset_id, skip, top=PAGE_SIZE, attempts=6):
        return self._call("GET", "/data360/data", numbers_as_text=True, attempts=attempts,
                          params={"DATABASE_ID": dataset_id, "skip": skip, "top": top})

    def data_count(self, dataset_id):
        """Number of rows the API reports for a dataset, or None if it cannot say."""
        try:
            count = self.data_page(dataset_id, skip=0, top=1, attempts=2).get("count")
            return int(count) if count is not None else None
        except Exception as exc:
            log.warning("    the API row count is not available (%.150s)", exc)
            return None

    def indicator_metadata(self, dataset_id):
        """Metadata documents of every indicator in a dataset."""
        docs = []
        while True:
            query = f"&$filter=series_description/database_id eq '{dataset_id}'&$top={PAGE_SIZE}&$skip={len(docs)}"
            values = self._call("POST", "/data360/metadata", json={"query": query}).get("value") or []
            docs += values
            if len(values) < PAGE_SIZE:
                return docs


class BlobReader(io.RawIOBase):
    """A bulk file read in order while up to `streams` of its pieces download in parallel
    (HTTP Range requests tied to the file's version, its ETag). A dropped connection continues
    at the byte it stopped at; it only gives up after `max_wait` seconds of retrying without
    data. A file replaced on the server raises SourceChanged instead of mixing versions.
    Counts bytes, checks the MD5 when the server publishes one, and copies every byte read to
    `sink` when one is set."""

    def __init__(self, http: Http, url: str, streams: int, max_wait: float):
        super().__init__()
        self.http, self.url, self.max_wait, self.sink = http, url, max_wait, None
        self.pos = self.reconnects = 0
        self.size = self.etag = self.last_modified = self.content_md5 = None
        self._md5 = self._direct = self._direct_chunks = self._pool = None
        self._stop, self._lock = threading.Event(), threading.Lock()
        self._buf, self._pieces, self._next = memoryview(b""), collections.deque(), 0
        self._probe()
        if self._direct is None and self.size:
            self._pool = ThreadPoolExecutor(max_workers=max(1, streams), thread_name_prefix="piece")
            for _ in range(max(1, streams)):
                self._schedule()

    def _range_headers(self, first, last):
        headers = {"Accept-Encoding": "identity", "Range": f"bytes={first}-{last}"}
        if self.etag and not self.etag.startswith("W/"):
            headers["If-Match"] = self.etag
        elif self.last_modified:
            headers["If-Unmodified-Since"] = self.last_modified
        return headers

    def _note_version(self, headers, md5):
        self.etag, self.last_modified, self.content_md5 = headers.get("ETag"), headers.get("Last-Modified"), md5
        if md5:
            self._md5 = hashlib.md5(usedforsecurity=False)

    def _retry_wait(self, failures, waited, error):
        """Pause before the next attempt; raise once `max_wait` seconds of waiting are used up."""
        wait_s = min(60, 2 ** failures)
        if waited + wait_s > self.max_wait:
            raise DownloadError(f"no data for {int(waited // 60)} minutes of retrying ({error})") from error
        with self._lock:
            self.reconnects += 1
        log.warning("    connection problem (%.120s) - retrying in %ds", error, wait_s)
        pause(wait_s, self._stop)
        return waited + wait_s

    def _probe(self):
        """Size and version of the file, from a 1-byte request (or the whole file if Range is ignored)."""
        failures = waited = 0
        while True:
            try:
                response = self.http.request("GET", self.url, headers={"Accept-Encoding": "identity",
                                                                       "Range": "bytes=0-0"},
                                             stream=True, timeout=FILE_TIMEOUT)
                if response.status_code in TRANSIENT_STATUS:
                    response.close()
                    raise HttpError(response.status_code)
                break
            except Exception as exc:
                if not is_transient(exc):
                    raise
                failures += 1
                waited = self._retry_wait(failures, waited, exc)
        h = response.headers
        if response.status_code == 416:  # empty file
            self.size = 0
            self._note_version(h, None)
            response.close()
            return
        if response.status_code == 200:  # the server ignores Range: read the whole file as one stream
            length = h.get("Content-Length")
            self.size = int(length) if length and length.isdigit() else None
            self._note_version(h, h.get("Content-MD5"))
            self._direct, self._direct_chunks = response, response.iter_content(chunk_size=READ_CHUNK)
            return
        try:
            if response.status_code != 206:
                raise HttpError(response.status_code, f"for {self.url}")
            total = h.get("Content-Range", "").rpartition("/")[2]
            if not total.isdigit():
                raise DownloadError(f"no file size in Content-Range {h.get('Content-Range')!r}")
            self.size = int(total)
            self._note_version(h, h.get("x-ms-blob-content-md5"))  # MD5 of the whole file, if published
        finally:
            response.close()

    def _check(self, response, first, last):
        status, h = response.status_code, response.headers
        if status == 412:
            raise SourceChanged("the file was replaced on the server during the download")
        if status != 206:
            raise HttpError(status, f"for bytes {first}-{last}")
        content_range = h.get("Content-Range", "")  # bytes <first>-<last>/<total>
        span, _, total = content_range.replace("bytes ", "").partition("/")
        begin, _, end = span.partition("-")
        if not (begin.isdigit() and end.isdigit() and total.isdigit()) or int(begin) != first or int(end) != last:
            raise DownloadError(f"unexpected Content-Range {content_range!r} for bytes {first}-{last}")
        if int(total) != self.size or (h.get("ETag") and self.etag and h.get("ETag") != self.etag):
            raise SourceChanged("the file was replaced on the server during the download")

    def _download(self, start, end) -> bytearray:
        """Bytes start..end (inclusive), continuing at the exact byte after a dropped connection."""
        data = bytearray()
        failures = waited = 0
        while start + len(data) <= end:
            if self._stop.is_set():
                raise Aborted("download stopped")
            first = start + len(data)
            try:
                response = self.http.request("GET", self.url, headers=self._range_headers(first, end),
                                             stream=True, timeout=FILE_TIMEOUT)
                try:
                    self._check(response, first, end)
                    for chunk in response.iter_content(chunk_size=READ_CHUNK):
                        if self._stop.is_set():
                            raise Aborted("download stopped")
                        data += chunk
                        failures = waited = 0
                        HEARTBEAT.beat()
                finally:
                    response.close()
                if start + len(data) <= end:
                    raise EOFError(f"connection closed at byte {start + len(data):,}")
            except (SourceChanged, Aborted):
                raise
            except Exception as exc:
                if not is_transient(exc):
                    raise
                failures += 1
                waited = self._retry_wait(failures, waited, exc)
        if len(data) != end - start + 1:
            raise DownloadError(f"bytes {start:,}-{end:,}: received {len(data):,}")
        return data

    def _schedule(self):
        if self._next >= self.size:
            return
        last = min(self._next + PIECE_BYTES, self.size) - 1
        self._pieces.append(self._pool.submit(self._download, self._next, last))
        self._next = last + 1

    def readable(self):
        return True

    def readinto(self, buffer):
        while not self._buf:
            if self._direct is not None:
                try:
                    chunk = next(self._direct_chunks, None)
                except Exception as exc:
                    raise DownloadError(f"connection lost and this server cannot continue a download ({exc})") from exc
                if chunk is None:
                    return 0
                HEARTBEAT.beat()
                self._buf = memoryview(chunk)
                continue
            if not self._pieces:
                return 0
            data = self._pieces.popleft().result()  # waits for the next piece in order
            self._schedule()
            self._buf = memoryview(data)
        n = min(len(buffer), len(self._buf))
        data, self._buf = self._buf[:n], self._buf[n:]
        buffer[:n] = data
        if self._md5 is not None:
            self._md5.update(data)
        if self.sink is not None:
            self.sink.write(data)
        self.pos += n
        return n

    def verify_complete(self):
        if self.size is not None and self.pos != self.size:
            raise DownloadError(f"incomplete download: {self.pos:,} of {self.size:,} bytes")
        if self._md5 is not None and base64.b64encode(self._md5.digest()).decode("ascii") != self.content_md5:
            raise DataIntegrityError("the MD5 checksum does not match the one the server published")

    def close(self):
        self._stop.set()
        if self._pool is not None:
            self._pool.shutdown(wait=True, cancel_futures=True)
        if self._direct is not None:
            self._direct.close()
        super().close()


# --------------------------------------------------------------------------- #
# reading and writing data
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
        self.schema = pa.schema([pa.field(c, value_type if typed and c == VALUE_COLUMN else pa.string())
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


def count_rows(handle):
    """Number of data rows in a CSV stream, or None if it cannot be parsed (the bytes are saved regardless)."""
    try:
        with read_csv_chunks(handle, usecols=[0]) as reader:
            return sum(len(chunk) for chunk in reader)
    except pd.errors.EmptyDataError:
        return 0
    except (pd.errors.ParserError, UnicodeDecodeError) as exc:
        log.warning("    rows not counted, the file is not plain UTF-8 CSV (%s); it is saved as published", exc)
        return None


def convert_to_parquet(handle, path):
    """Stream CSV from `handle` into a Parquet file (every column text); returns the number of rows."""
    rows, sink = 0, None
    try:
        with read_csv_chunks(handle) as reader:
            for chunk in reader:
                if sink is None:
                    sink = ParquetSink(path, list(chunk.columns))
                sink.write_frame(chunk)
                rows += len(chunk)
        if sink is None:
            raise DataIntegrityError("the file has no header row")
        sink.close()
        sink = None
    except pd.errors.EmptyDataError:
        raise DataIntegrityError("the file is empty") from None
    except (pd.errors.ParserError, UnicodeDecodeError) as exc:
        raise DataIntegrityError(f"cannot read the file as UTF-8 CSV ({exc}); "
                                 "File Format csv saves it as published") from exc
    finally:
        if sink is not None:
            sink.abort()
    return rows


def download_bulk(http, url, tmp, fmt, streams, max_wait, attempts=3):
    """Download a bulk CSV file into `tmp`. CSV: saved byte for byte, rows counted on the way through.
    Parquet: converted while it streams in. Starts again if the file is replaced on the server
    meanwhile. Returns (rows, BlobReader)."""
    for attempt in range(1, attempts + 1):
        stream = BlobReader(http, url, streams, max_wait)
        buffered = io.BufferedReader(stream, 1 << 20)
        try:
            if fmt == "csv":
                with open(tmp, "wb") as sink:
                    stream.sink = sink
                    rows = count_rows(buffered)
                    while buffered.read(8 << 20):  # whatever the parser did not need still goes to the file
                        pass
            else:
                rows = convert_to_parquet(buffered, tmp)
            stream.verify_complete()
            return rows, stream
        except SourceChanged:
            if attempt == attempts:
                raise
            log.warning("    the World Bank replaced the file during the download - starting again")
        finally:
            buffered.close()


def _as_text(value):
    """An API value as text, exactly as sent (numbers already arrive as text, see Data360.data_page)."""
    if value is None or isinstance(value, str):
        return value
    if isinstance(value, bool):
        return "true" if value else "false"
    return json.dumps(value, ensure_ascii=False)


def write_frame(frame, path, fmt):
    """Write a DataFrame of text columns to CSV or Parquet."""
    if fmt == "csv":
        frame.to_csv(path, index=False, lineterminator="\n")
        return
    sink = ParquetSink(path, list(frame.columns))
    try:
        sink.write_frame(frame)
    except BaseException:
        sink.abort()
        raise
    sink.close()


def download_via_api(api: Data360, dataset_id, tmp, fmt):
    """Page a dataset from /data360/data into `tmp`. Returns (rows, API row count, duplicate rows);
    rows is 0 (and nothing is written) when the API has no data."""
    frames, received, expected = [], 0, None
    while True:
        page = api.data_page(dataset_id, skip=received)
        if page.get("count") is not None:
            expected = int(page["count"])
        values = page.get("value") or []
        if values:
            frames.append(pd.DataFrame.from_records([{k: _as_text(v) for k, v in r.items()} for r in values]))
        received += len(values)
        last_page = received >= expected if expected is not None else len(values) < PAGE_SIZE
        if not values or last_page:
            break
    if not frames:
        return 0, expected, 0
    data = pd.concat(frames, ignore_index=True).astype(object)
    known = [c for c in API_FIELDS if c in data.columns]
    data = data[known + sorted(set(data.columns) - set(known))]
    duplicates = int(data.duplicated().sum())
    write_frame(data, tmp, fmt)
    return len(data), expected, duplicates


def values_are_numeric(path) -> bool:
    """True if every OBS_VALUE in a Parquet file converts to a number (empty values allowed)."""
    with pa.OSFile(str(path), "rb") as source:
        for batch in pq.ParquetFile(source).iter_batches(batch_size=CHUNK_ROWS, columns=[VALUE_COLUMN]):
            HEARTBEAT.beat()
            try:
                pc.cast(batch.column(0), pa.float64())
            except pa.ArrowInvalid:
                return False
    return True


def finalize_parquet(tmp: Path, typed: Path, final: Path) -> str:
    """Move a Parquet file into place, with OBS_VALUE as float64 if every value is numeric (text
    otherwise). Files are opened explicitly so they are closed in time on Windows."""
    with pa.OSFile(str(tmp), "rb") as source:
        names = pq.ParquetFile(source).schema_arrow.names
    if VALUE_COLUMN not in names or not values_are_numeric(tmp):
        os.replace(tmp, final)
        return "text"
    sink = ParquetSink(typed, names, value_type=pa.float64())
    try:
        with pa.OSFile(str(tmp), "rb") as source:
            for batch in pq.ParquetFile(source).iter_batches(batch_size=CHUNK_ROWS):
                table = pa.Table.from_batches([batch])
                i = table.schema.get_field_index(VALUE_COLUMN)
                sink.write_table(table.set_column(i, VALUE_COLUMN, pc.cast(table.column(i), pa.float64())))
                HEARTBEAT.beat()
    except BaseException:
        sink.abort()
        raise
    sink.close()
    os.replace(typed, final)
    os.remove(tmp)
    return "float64"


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


# --------------------------------------------------------------------------- #
# one dataset
# --------------------------------------------------------------------------- #
def probe(http: Http, url: str) -> dict:
    """Status, size and version (ETag) of a bulk file, from a HEAD request."""
    if not url:
        return {"status": 404, "size": None, "etag": None, "error": "no bulk file link"}
    try:
        head = retrying("checking the bulk file",
                        lambda: _raise_transient(http.request("HEAD", url, allow_redirects=True, timeout=(30, 60))),
                        attempts=3)
    except Exception as exc:
        return {"status": None, "size": None, "etag": None, "error": str(exc)[:300]}
    length = head.headers.get("Content-Length")
    return {"status": head.status_code, "etag": head.headers.get("ETag"), "error": None,
            "size": int(length) if head.status_code == 200 and length and length.isdigit() else None}


def _raise_transient(response):
    if response.status_code in TRANSIENT_STATUS:
        raise HttpError(response.status_code)
    return response


def save_metadata(api: Data360, http: Http, unit: dict, run_dir: Path) -> dict:
    """metadata/<ID>.json (the dataset) and metadata/<ID>_indicators.json.gz (every indicator)."""
    folder = run_dir / "metadata"
    info = {}
    if unit.get("json_link"):
        response = retrying("dataset metadata", lambda: _raise_transient(
            http.request("GET", unit["json_link"], timeout=API_TIMEOUT)))
        if response.status_code == 200:
            write_bytes(folder / f"{unit['id']}.json", response.content)
            info["dataset_metadata"] = f"metadata/{unit['id']}.json"
        else:
            log.warning("    dataset metadata file returned HTTP %s", response.status_code)
    docs = api.indicator_metadata(unit["id"])
    write_bytes(folder / f"{unit['id']}_indicators.json.gz",
                gzip.compress(json.dumps(docs, ensure_ascii=False).encode("utf-8")))
    info["indicators"] = len(docs)
    return info


def refresh_metadata(api, http, unit, run_dir, entry):
    """Save a dataset's metadata and note it in `entry`; a metadata problem is logged, never fatal."""
    try:
        entry.update(save_metadata(api, http, unit, run_dir))
        entry.pop("metadata_error", None)
    except Exception as exc:
        log.warning("    metadata not saved (%.200s) - it is tried again on the next run", exc)
        entry["metadata_error"] = str(exc)[:500]


def dump_dataset(api: Data360, http: Http, unit: dict, run_dir: Path, fmt: str, streams: int,
                 max_wait: float, with_metadata: bool) -> dict:
    """Download one dataset into <run>/<ID>.<fmt>; returns its manifest entry."""
    dataset_id = unit["id"]
    final = run_dir / f"{dataset_id}.{fmt}"
    tmp, typed = final.with_name(final.name + ".tmp"), final.with_name(final.name + ".typed.tmp")
    entry = {"format": fmt, "date_last_update": unit.get("date_last_update"),
             "downloaded_at": datetime.now(timezone.utc).isoformat(timespec="seconds")}
    found = probe(http, unit.get("csv_link"))
    try:
        if found["status"] == 200:
            rows, stream = download_bulk(http, unit["csv_link"], tmp, fmt, streams, max_wait)
            api_rows = api.data_count(dataset_id)
            entry.update(source="bulk file", url=unit["csv_link"], etag=stream.etag,
                         last_modified=stream.last_modified, source_bytes=stream.size,
                         md5_verified=stream.content_md5 is not None, reconnects=stream.reconnects,
                         rows=rows, api_rows=api_rows, check="OK")
            if rows == 0:
                entry["note"] = "the published file has no data rows"
            elif rows is not None and api_rows is not None and rows != api_rows:
                entry["note"] = f"the World Bank's file has {rows:,} rows, its API reports {api_rows:,}"
        elif found["status"] == 404:
            log.info("    no bulk file is published - reading the API page by page")
            try:
                rows, expected, duplicates = download_via_api(api, dataset_id, tmp, fmt)
            except HttpError as exc:
                if exc.status in TRANSIENT_STATUS:
                    raise
                entry.update(source="none", rows=0, check="unavailable at source", status="unavailable at source",
                             note=f"no bulk file is published and the Data360 API answers {str(exc)[:150]}")
                log.warning("    %s", entry["note"])
                if with_metadata:
                    refresh_metadata(api, http, unit, run_dir, entry)
                return entry
            if rows == 0:
                entry.update(source="API", rows=0, api_rows=expected, check="no data", status="no data")
                if with_metadata:
                    refresh_metadata(api, http, unit, run_dir, entry)
                return entry
            check = "OK"
            if duplicates:
                check = f"MISMATCH: {duplicates:,} duplicate rows"
            elif expected is not None and rows != expected:
                check = f"MISMATCH: {rows:,} rows received, the API reports {expected:,}"
            entry.update(source="API", rows=rows, api_rows=expected, duplicates=duplicates, check=check)
        else:
            raise DownloadError(f"bulk file not reachable ({found['error'] or 'HTTP %s' % found['status']})")
        if fmt == "parquet":
            entry["obs_value_type"] = finalize_parquet(tmp, typed, final)
        else:
            os.replace(tmp, final)
            entry["obs_value_type"] = "text"
    finally:
        for leftover in (tmp, typed):
            if leftover.exists():
                leftover.unlink()
    entry.update(file=final.name, bytes=final.stat().st_size, sha256=sha256_of(final), status="downloaded")
    if with_metadata:
        refresh_metadata(api, http, unit, run_dir, entry)
    return entry


# --------------------------------------------------------------------------- #
# run folders, logging, helpers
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


def make_http(params, run_dir: Path) -> Http:
    rates = {API_HOST: float(params["api_requests_per_second"]),
             FILES_HOST: float(params["file_requests_per_second"])}
    return Http(SharedRateLimiter(run_dir / "_data" / "ratelimit", rates, float(params["api_requests_per_second"])))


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


def unit_of(dataset: dict) -> dict:
    sd = dataset["series_description"]
    return {"id": sd["database_id"], "name": sd.get("name"), "csv_link": sd.get("csv_link"),
            "json_link": sd.get("json_link"), "date_last_update": sd.get("date_last_update")}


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
    """Read the Data360 catalogue, check every bulk file, reuse datasets whose file did not change
    since the previous run, and return one unit per dataset still to download (largest first)."""
    run_dir = Path(run_info["run_dir"])
    setup_logging(run_dir, "discover")
    fmt, with_metadata = params["file_format"], bool(params["download_metadata"])
    http = make_http(params, run_dir)
    datasets = sorted(Data360(http).datasets(), key=lambda d: d["series_description"]["database_id"])
    write_json(run_dir / "metadata" / "datasets.json", datasets)

    only, exclude = patterns(params["datasets"]), patterns(params["exclude_datasets"])

    def matches(dataset_id, pats):
        return any(fnmatch.fnmatchcase(dataset_id.upper(), p.upper()) for p in pats)

    ids = [d["series_description"]["database_id"] for d in datasets]
    for p in only + exclude:
        if not any(matches(i, [p]) for i in ids):
            log.warning("No dataset matches %r (see metadata/datasets.json for the IDs)", p)
    selected = [unit_of(d) for d, i in zip(datasets, ids)
                if (not only or matches(i, only)) and not (exclude and matches(i, exclude))]
    if not selected:
        raise ValueError(f"No dataset matches Only These Datasets '{params['datasets']}' "
                         f"and Exclude Datasets '{params['exclude_datasets']}'.")

    with ThreadPoolExecutor(max_workers=8, thread_name_prefix="probe") as pool:
        probes = list(pool.map(lambda u: probe(http, u["csv_link"]), selected))

    previous = Path(run_info["previous_run"]) if run_info.get("previous_run") else None
    units, reused = [], 0
    for unit, found in zip(selected, probes):
        unit["size"], unit["etag"] = found["size"], found["etag"]
        mine = read_json(state_file(run_dir, unit["id"]))
        if (mine and mine.get("format") == fmt and mine.get("check") == "OK" and mine.get("file")
                and (run_dir / mine["file"]).is_file() and mine.get("etag") in (None, found["etag"])):
            reused += mine.get("status") == "reused"
            continue  # already finished in this DAG run
        prev = read_json(state_file(previous, unit["id"])) if previous else None
        same_file = (prev and prev.get("format") == fmt and prev.get("check") == "OK" and prev.get("file")
                     and ((prev.get("source") == "bulk file" and found["status"] == 200 and found["etag"]
                           and found["etag"] == prev.get("etag"))
                          or (prev.get("source") == "API" and found["status"] == 404
                              and prev.get("date_last_update") == unit["date_last_update"])))
        if same_file and (previous / prev["file"]).is_file():
            link_or_copy(previous / prev["file"], run_dir / prev["file"])
            for name in (f"{unit['id']}.json", f"{unit['id']}_indicators.json.gz"):
                if (previous / "metadata" / name).is_file():
                    link_or_copy(previous / "metadata" / name, run_dir / "metadata" / name)
            write_json(state_file(run_dir, unit["id"]), dict(prev, status="reused", reused_from=previous.name))
            reused += 1
            if with_metadata and (prev.get("indicators") is None or prev.get("metadata_error")):
                units.append(dict(unit, metadata_only=True))  # data unchanged, metadata still missing
            continue
        units.append(unit)
    units.sort(key=lambda u: -(u.get("size") or 0))  # biggest first, so the longest downloads start early

    write_json(run_dir / "_data" / "selection.json", [u["id"] for u in selected])
    write_json(run_dir / "_data" / "units.json", units)
    todo = [u for u in units if not u.get("metadata_only")]
    print(f"{len(datasets)} datasets published, {len(selected)} selected, {reused} unchanged since the previous "
          f"run (reused), {len(todo)} to download ({human(sum(u.get('size') or 0 for u in todo))} of CSV), "
          f"{PARALLEL_TASKS} at a time.")
    return units


def task_download(params, run_info, unit) -> dict:
    """Download one dataset (or only its metadata, when the data were reused)."""
    run_dir = Path(run_info["run_dir"])
    setup_logging(run_dir, unit["id"])
    fmt, with_metadata = params["file_format"], bool(params["download_metadata"])
    load_libraries(fmt == "parquet")
    start_watchdog(STALL_MINUTES * 60)
    http = make_http(params, run_dir)
    api = Data360(http)
    log.info("%s - %s (%s)", unit["id"], unit["name"], human(unit.get("size")) if unit.get("size") else "API")
    if unit.get("metadata_only"):
        state = read_json(state_file(run_dir, unit["id"])) or {}
        refresh_metadata(api, http, unit, run_dir, state)
        write_json(state_file(run_dir, unit["id"]), state)
        return {"dataset": unit["id"], "metadata_only": True}
    base = {"id": unit["id"], "name": unit["name"]}
    try:
        entry = dump_dataset(api, http, unit, run_dir, fmt, int(params["streams_per_file"]),
                             float(params["max_wait_minutes"]) * 60, with_metadata)
    except Exception as exc:
        write_json(state_file(run_dir, unit["id"]), dict(base, format=fmt, status="FAILED", check="FAILED",
                                                         error=str(exc)[:500]))
        raise
    write_json(state_file(run_dir, unit["id"]), dict(base, **entry))
    rows = f"{entry['rows']:,}" if entry.get("rows") is not None else "?"
    log.log(logging.WARNING if entry["check"].startswith("MISMATCH") else logging.INFO, "    %s rows, %s - %s",
            rows, human(entry.get("bytes")), entry["check"])
    if entry.get("note"):
        log.warning("    note: %s", entry["note"])
    return {"dataset": unit["id"], "rows": entry.get("rows"), "check": entry["check"]}


def verify_one(run_dir: Path, key: str, state: dict | None) -> dict:
    """Re-check one dataset after download: file present, checksum, size / row count, footer."""
    st = state or {}
    row = {"dataset": key, "file": st.get("file"), "rows_recorded": st.get("rows"), "rows_in_file": None,
           "sha256_ok": None, "size_ok": None, "check": st.get("check"), "reused_from": st.get("reused_from"),
           "verified": False, "problem": ""}
    if not state:
        row["problem"] = "not downloaded (its task failed or did not run)"
        return row
    if st.get("status") == "FAILED":
        row["problem"] = f"download failed: {st.get('error', '')}"
        return row
    if st.get("check") in ("no data", "unavailable at source"):
        row["verified"] = True
        return row
    path = run_dir / (st.get("file") or "")
    if not st.get("file") or not path.is_file():
        row["problem"] = "file missing"
        return row
    problems = []
    try:
        row["sha256_ok"] = sha256_of(path) == st.get("sha256")
        if path.suffix == ".parquet":
            with pa.OSFile(str(path), "rb") as source:
                row["rows_in_file"] = pq.ParquetFile(source).metadata.num_rows  # also proves the footer is intact
            if row["rows_in_file"] != st.get("rows"):
                problems.append(f"{row['rows_in_file']} rows in the file, {st.get('rows')} recorded")
        elif st.get("source") == "bulk file":
            row["size_ok"] = path.stat().st_size == st.get("source_bytes")
            if not row["size_ok"]:
                problems.append(f"{path.stat().st_size:,} bytes, the published file has {st.get('source_bytes')}")
    except Exception as exc:
        row["problem"] = f"file cannot be read: {exc}"
        return row
    if not row["sha256_ok"]:
        problems.append("checksum differs from the one recorded at download")
    if str(st.get("check", "")).startswith("MISMATCH"):
        problems.append(st["check"])
    row["problem"] = "; ".join(problems)
    row["verified"] = not problems
    return row


def write_indicator_table(run_dir: Path, ids: list[str]):
    """_data/indicators.csv: one row per indicator, from metadata/*_indicators.json.gz
    (one file in memory at a time)."""
    paths = [run_dir / "metadata" / f"{i}_indicators.json.gz" for i in ids]
    paths = [p for p in paths if p.is_file()]
    if not paths:
        return

    def rows_of(path):
        for doc in json.loads(gzip.decompress(path.read_bytes())):
            sd = doc.get("series_description") or {}
            row = {"database_id": sd.get("database_id"), "indicator_id": sd.get("idno")}
            for key, value in sd.items():
                if key not in ("database_id", "idno", "indicator_id"):
                    text = value is None or isinstance(value, str)
                    row[key] = value if text else json.dumps(value, ensure_ascii=False)
            yield row

    columns = {}
    for path in paths:  # first pass: every field that occurs
        for row in rows_of(path):
            columns.update(dict.fromkeys(row))
    tmp = run_dir / "_data" / "indicators.csv.tmp"
    with open(tmp, "w", newline="", encoding="utf-8") as fh:
        w = csv.DictWriter(fh, fieldnames=list(columns))
        w.writeheader()
        for path in paths:
            w.writerows(rows_of(path))
            HEARTBEAT.beat()
    os.replace(tmp, run_dir / "_data" / "indicators.csv")


def task_verify(params, run_info) -> dict:
    """Verify every selected dataset, write datasets.csv / indicators.csv / manifest.json /
    verification_report.csv, rotate old runs, and fail if anything did not verify."""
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
    fields = ["dataset", "verified", "problem", "file", "rows_recorded", "rows_in_file", "sha256_ok", "size_ok",
              "check", "reused_from"]
    with open(data_dir / "verification_report.csv", "w", newline="", encoding="utf-8") as fh:
        w = csv.DictWriter(fh, fieldnames=fields)
        w.writeheader()
        w.writerows(report)
    write_json(data_dir / "manifest.json", {k: s for k, s in states.items() if s})
    if params["download_metadata"]:
        try:
            write_indicator_table(run_dir, selection)
        except (OSError, ValueError) as exc:
            log.warning("indicators.csv not written (%s)", exc)

    verified = {r["dataset"]: r for r in report}
    records = []
    for dataset in read_json(run_dir / "metadata" / "datasets.json") or []:
        sd = dataset["series_description"]
        key = sd["database_id"]
        st, vr = states.get(key) or {}, verified.get(key) or {}
        records.append({
            "dataset_id": key, "name": sd.get("name"),
            "description": sd.get("definition_long") or sd.get("definition_short"),
            "date_last_update": sd.get("date_last_update"), "indicator_count": sd.get("indicator_count"),
            "selected": key in states, "status": st.get("status") or ("not downloaded" if key in states else ""),
            "verified": vr.get("verified", ""), "problem": vr.get("problem", ""), "source": st.get("source"),
            "file": st.get("file"), "file_bytes": st.get("bytes"), "bulk_file_bytes": st.get("source_bytes"),
            "rows": st.get("rows"), "api_rows": st.get("api_rows"), "check": st.get("check"),
            "note": st.get("note"), "obs_value_type": st.get("obs_value_type"),
            "indicator_metadata": st.get("indicators"), "sha256": st.get("sha256"),
            "downloaded_at": st.get("downloaded_at"), "reused_from": st.get("reused_from"),
            "bulk_file_url": sd.get("csv_link"), "metadata_url": sd.get("json_link")})
    if records:
        with open(data_dir / "datasets.csv", "w", newline="", encoding="utf-8") as fh:
            w = csv.DictWriter(fh, fieldnames=list(records[0]))
            w.writeheader()
            w.writerows(records)

    base = run_dir.parent
    rotate_run_folders(base, max(1, int(params["runs_to_keep"])), protect={run_dir})
    bad = [r for r in report if not r["verified"]]
    notes = [k for k, s in states.items() if s and s.get("note")]
    count = collections.Counter((s or {}).get("status") for s in states.values())
    print("")
    print("=" * 70)
    print("WORLD BANK DATA360 INGESTION COMPLETE")
    print("=" * 70)
    print(f"Output dir             : {run_dir}")
    print(f"Datasets selected      : {len(selection)}")
    print(f"Downloaded / reused    : {count['downloaded']} / {count['reused']}")
    print(f"No data / unavailable  : {count['no data']} / {count['unavailable at source']}")
    print(f"Rows                   : {sum((s or {}).get('rows') or 0 for s in states.values()):,}")
    print(f"Verified OK            : {len(report) - len(bad)} of {len(report)}")
    print(f"Datasets index         : {data_dir / 'datasets.csv'}")
    print(f"Verification report    : {data_dir / 'verification_report.csv'}")
    if notes:
        print(f"Notes (see datasets.csv): {', '.join(notes)}")
    print(f"Run folders kept       : {[p.name for p in list_run_folders(base)]}")
    print("=" * 70)
    if bad:
        for r in bad[:50]:
            print(f"NOT VERIFIED  {r['dataset']}: {r['problem']}")
        raise RuntimeError(f"{len(bad)} dataset(s) did not verify: {', '.join(r['dataset'] for r in bad[:20])}"
                           f"{' ...' if len(bad) > 20 else ''} (details in {data_dir / 'verification_report.csv'})")
    return {"output_directory": str(run_dir), "datasets": len(selection), "verified": len(report),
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
    dag_id="worldbank_data360_ingestion",

    start_date=datetime(2026, 1, 1),

    schedule=None,

    catchup=False,

    max_active_runs=1,

    default_args={
        # a failed dataset is retried later
        "retries": 3,
        "retry_delay": timedelta(minutes=10),
    },

    tags=[
        "worldbank",
        "data360",
        "development-indicators",
        "ingestion",
    ],

    params={

        "target_directory": Param(
            default="/DATA/Media/programs_and_routines/worldbank_data360/outbound",
            type="string",
            title="Target Directory Location",
            description=(
                "Base folder. Every DAG run gets its own sub-folder named "
                "wb_data360_run_<YYYYMMDD>_<HHMMSS>_<unix timestamp>."
            ),
        ),

        "runs_to_keep": Param(
            default=2,
            type="integer",
            minimum=1,
            title="Runs To Keep",
            description=(
                "How many run folders to keep. When a run finishes, the oldest run folders beyond this "
                "number are deleted. Unchanged files are hard-linked between runs, so extra runs only cost "
                "space for datasets that changed (all data is about 166 GB as CSV, much less as Parquet)."
            ),
        ),

        "file_format": Param(
            default="parquet",
            type="string",
            enum=["parquet", "csv"],
            title="File Format",
            description="parquet (default) or csv (the World Bank's files byte for byte) - one file per dataset.",
        ),

        "datasets": Param(
            default=None,
            type=["null", "string"],
            title="Only These Datasets",
            description=(
                "Dataset IDs separated by commas or spaces, wildcards allowed (e.g. 'WB_WDI, IMF_*'). "
                "Leave empty for ALL datasets."
            ),
        ),

        "exclude_datasets": Param(
            default=None,
            type=["null", "string"],
            title="Exclude Datasets",
            description="Datasets to skip, same format as above (e.g. 'WB_IDS'). Leave empty to skip none.",
        ),

        "download_metadata": Param(
            default=True,
            type="boolean",
            title="Download Metadata",
            description="Save each dataset's metadata and the metadata of every indicator (indicators.csv).",
        ),

        "reuse_previous_run": Param(
            default=True,
            type="boolean",
            title="Reuse Unchanged Datasets From Previous Run",
            description=(
                "Hard-link datasets whose bulk file did not change since the previous run (same ETag) "
                "instead of downloading them again."
            ),
        ),

        "api_requests_per_second": Param(
            default=2.0,
            type="number",
            minimum=0.1,
            maximum=10,
            title="API Requests Per Second",
            description="TOTAL requests per second to data360api.worldbank.org, shared by all parallel tasks.",
        ),

        "file_requests_per_second": Param(
            default=8.0,
            type="number",
            minimum=0.5,
            maximum=50,
            title="File Requests Per Second",
            description=(
                "TOTAL requests per second to data360files.worldbank.org (each request is a 32 MB piece "
                "of a bulk file), shared by all parallel tasks."
            ),
        ),

        "streams_per_file": Param(
            default=4,
            type="integer",
            minimum=1,
            maximum=8,
            title="Streams Per File",
            description="Pieces of one bulk file downloaded at the same time (each holds 32 MB of memory).",
        ),

        "max_wait_minutes": Param(
            default=60,
            type="integer",
            minimum=5,
            maximum=720,
            title="Max Wait Minutes",
            description=("How long a broken download keeps being retried without receiving data "
                         "before the dataset fails."),
        ),
    },
) as dag:

    @task
    def prepare_run_folder(**context):
        """Create this run's folder and rotate old run folders."""
        return task_prepare(context["params"], context.get("dag_run"))

    @task
    def discover_datasets(run_info: dict, **context):
        """Read the Data360 catalogue; reuse unchanged datasets; return the rest."""
        return task_discover(context["params"], run_info)

    @task(
        # several datasets in parallel; they all share the request budgets
        max_active_tis_per_dag=PARALLEL_TASKS,
        execution_timeout=timedelta(hours=UNIT_TIME_LIMIT_HOURS),
    )
    def download_dataset(unit: dict, run_info: dict, **context):
        """Download one dataset."""
        return task_download(context["params"], run_info, unit)

    @task(trigger_rule="all_done", retries=0)
    def verify_downloads(finished, run_info: dict, **context):
        """Verify every file, write the reports, rotate old runs; fail if anything did not verify."""
        return task_verify(context["params"], run_info)

    run_info = prepare_run_folder()
    units = discover_datasets(run_info)
    finished = download_dataset.partial(run_info=run_info).expand(unit=units)
    verify_downloads(finished, run_info)
