"""
WHO Global Health Observatory ingestion - Airflow DAG (parallel, rate-limited, self-verifying)
===============================================================================================
Downloads every indicator of the WHO GHO OData API (https://www.who.int/data/gho/info/gho-odata-api,
API root https://ghoapi.azureedge.net/api) as one file per indicator - Parquet by default - plus the
indicator, dimension and dimension-value lists and the API's OData schema, then verifies every file.
Same layout and behaviour as the IMF and World Bank Data360 DAGs.

Every parameter has a default, so the DAG can be triggered without any input.

How it stays fast without overloading the WHO API
-------------------------------------------------
* The ~3,100 indicators are split into BATCHES groups of about equal size (one Airflow task each;
  Airflow allows at most 1,024 mapped tasks); PARALLEL_TASKS groups run at once and each fetches
  "Threads Per Task" indicators at the same time.
* All tasks and threads share ONE request budget ("Max Requests Per Second"), enforced across
  processes with a lock file in the run folder, so more parallel tasks never means more load.
* If the API answers 429 / 503 ("too many requests" / "busy"), EVERY task pauses together.
* The API publishes no update dates, so every indicator is fetched each run; an indicator whose
  answer is identical to the previous run's is hard-linked from there instead of written again.
* Broken connections are retried with growing pauses (up to "Max Wait Minutes" per request); a
  stall watchdog restarts a stuck task; Airflow retries a failed group, skipping what it finished.

Tasks
-----
  prepare_run_folder -> creates <target>/who_gho_run_<YYYYMMDD>_<HHMMSS>_<unix> (one per DAG run),
                        deletes run folders beyond "Runs To Keep"
  discover_datasets  -> saves the indicator / dimension / dimension-value lists and $metadata,
                        splits the selected indicators into groups
  download_dataset   -> one mapped task per group, PARALLEL_TASKS at a time
  verify_downloads   -> re-checks every file, writes the reports, final rotation; fails the run if
                        anything did not verify

Output layout (inside each run folder):

  data/<IndicatorCode>.parquet       one file per indicator, e.g. data/WHOSIS_000001.parquet
  metadata/indicators.parquet        every indicator: code, name, language
  metadata/dimensions.parquet        every dimension: code, title
  metadata/dimension_values.parquet  every value of every dimension (countries, regions, sexes, ...)
  metadata/metadata.xml              the API's OData schema ($metadata)
  _data/datasets.csv                 every indicator: name, rows, checks, status
  _data/verification_report.csv      result of the post-download verification
  _data/manifest.json                per indicator: file, rows, check, SHA-256
  _data/state/ logs/ ratelimit/      working files

Columns: the GHO record fields (Id, IndicatorCode, SpatialDimType, SpatialDim, ..., Value,
NumericValue, Low, High, Comments, Date) plus any other field an indicator has. Values are kept
exactly as the API sends them (as text); NumericValue, Low and High become float64 when every value
of the indicator is a number.

What is checked
---------------
* While downloading: every page of an indicator is followed (@odata.nextLink); the row count must
  equal the records received and duplicate record Ids are counted.
* After downloading (verify_downloads): every file exists, its SHA-256 matches the one recorded when
  it was written, its row count matches and Parquet footers are readable.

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
import json
import logging
import os
import random
import re
import shutil
import threading
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timedelta, timezone
from pathlib import Path
from urllib.parse import quote, urljoin, urlparse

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

# How many groups of indicators download at the same time. More parallel tasks do NOT add load
# beyond "Max Requests Per Second": they all share that budget.
PARALLEL_TASKS = 4

# The selected indicators are split into this many groups (= mapped tasks; Airflow's limit is 1024).
BATCHES = 32

# A group is stopped and retried if it runs longer than this. Retries skip finished indicators.
UNIT_TIME_LIMIT_HOURS = 6

# If a task makes no progress at all for this long (no data, no deliberate wait), it is
# considered stuck and is restarted by Airflow.
STALL_MINUTES = 30

# Pause (seconds) applied to ALL tasks after each consecutive "slow down" answer (429 / 503).
COOLDOWNS = [30, 60, 120, 300, 600, 600]

# (connect, read) timeouts in seconds - no request can hang forever.
API_TIMEOUT = (30, 300)


API = "https://ghoapi.azureedge.net/api"
API_HOST = urlparse(API).hostname
USER_AGENT = "who-gho-airflow/1.0 (python-requests)"
CHUNK_ROWS = 100_000              # records converted and written at a time
ROW_GROUP_ROWS = 500_000          # rows per Parquet row group
TRANSIENT_STATUS = {408, 425, 429, 500, 502, 503, 504}
DATA_FIELDS = ["Id", "IndicatorCode",
               "SpatialDimType", "SpatialDim", "ParentLocationCode", "ParentLocation",
               "TimeDimType", "TimeDim", "TimeDimensionValue", "TimeDimensionBegin", "TimeDimensionEnd",
               "Dim1Type", "Dim1", "Dim2Type", "Dim2", "Dim3Type", "Dim3",
               "DataSourceDimType", "DataSourceDim",
               "Value", "NumericValue", "Low", "High", "Comments", "Date"]
NUMERIC_FIELDS = ("NumericValue", "Low", "High")
LOOKUPS = {"indicators": ("Indicator", ["IndicatorCode", "IndicatorName", "Language"]),
           "dimensions": ("Dimension", ["Code", "Title"])}
DIMENSION_VALUE_FIELDS = ["Dimension", "Code", "Title", "ParentDimension", "ParentCode", "ParentTitle"]
WINDOWS_RESERVED = {"CON", "PRN", "AUX", "NUL", *(f"COM{i}" for i in range(1, 10)), *(f"LPT{i}" for i in range(1, 10))}
GOOD_CHECKS = ("OK", "no data", "not found")
RUN_PREFIX = "who_gho_run"

log = logging.getLogger("who_gho")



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


class NotFound(RuntimeError):
    """The API answered 404: the indicator is listed but has no data set."""


def patiently(what: str, fn, max_wait: float):
    """fn() with growing pauses after transient errors, for up to `max_wait` seconds of waiting."""
    waited = attempt = 0
    while True:
        attempt += 1
        try:
            return fn()
        except Exception as exc:
            wait_s = min(300, 15 * 2 ** (attempt - 1))
            if not is_transient(exc) or waited + wait_s > max_wait:
                raise
            log.warning("    %s: %.150s - retrying in %ds", what, exc, wait_s)
            pause(wait_s)
            waited += wait_s


class GhoApi:
    """GHO OData calls through the shared request budget."""

    def __init__(self, http: Http, max_wait: float):
        self.http, self.max_wait = http, max_wait

    def url(self, path, params=None):
        url = f"{API}/{path.lstrip('/')}"
        if params:
            url += "?" + "&".join(f"{k}={quote(str(v), safe=chr(39) + '(),:')}" for k, v in params.items())
        return url

    def get(self, url, accept="application/json") -> bytes:
        def call():
            response = self.http.request("GET", url, headers={"Accept": accept}, timeout=API_TIMEOUT)
            if response.status_code == 404:
                raise NotFound(url)
            if response.status_code >= 400:
                raise HttpError(response.status_code, response.text[:200])
            return response.content  # requests un-gzips; a cut-off body raises and is retried
        return patiently(url.rsplit("/", 1)[-1][:60], call, self.max_wait)

    def collection(self, path, params=None):
        """(records, pages, SHA-256 of the answers) of an OData collection, following @odata.nextLink.
        Numbers are kept as the API wrote them (as text)."""
        url, records, pages, seen, digest = self.url(path, params), [], 0, set(), hashlib.sha256()
        while url:
            if url in seen:
                raise DataIntegrityError(f"the API's paging links loop back to {url}")
            seen.add(url)
            body = self.get(url)
            digest.update(body)
            payload = json.loads(body.decode("utf-8-sig"), parse_float=str, parse_int=str)
            if not isinstance(payload, dict) or not isinstance(payload.get("value"), list):
                raise DataIntegrityError(f"unexpected answer from {url} (no 'value' list)")
            records += [r for r in payload["value"] if isinstance(r, dict)]
            pages += 1
            link = payload.get("@odata.nextLink") or payload.get("odata.nextLink")
            url = urljoin(url, link).replace("http://", "https://", 1) if link else None
        return records, pages, digest.hexdigest()


def _as_text(value):
    """A record value as text, exactly as sent (numbers already arrive as text)."""
    if value is None or isinstance(value, str):
        return value
    if isinstance(value, bool):
        return "true" if value else "false"
    return json.dumps(value, ensure_ascii=False, separators=(",", ":"))


def columns_for(records, preferred):
    """The preferred columns (always, for a stable layout), then any other field seen."""
    columns, seen = list(preferred), set(preferred)
    for record in records:
        for key in record:
            if key not in seen and not key.startswith("@"):  # skip OData annotations
                seen.add(key)
                columns.append(key)
    return columns


def is_number(text) -> bool:
    try:
        float(text)
        return True
    except (TypeError, ValueError):
        return False


class ParquetSink:
    """pyarrow Parquet writer (zstd) that groups chunks into row groups of about ROW_GROUP_ROWS rows.
    Every column is text except those in `float_columns` (float64)."""

    def __init__(self, path, columns, float_columns=()):
        self.floats = [c for c in columns if c in float_columns]
        self.schema = pa.schema([pa.field(c, pa.float64() if c in self.floats else pa.string()) for c in columns])
        self._writer = pq.ParquetWriter(str(path), self.schema, compression="zstd")
        self._pending, self._rows = [], 0

    def write_frame(self, frame):
        for c in self.floats:
            frame[c] = pd.to_numeric(frame[c])
        table = pa.Table.from_pandas(frame, schema=self.schema, preserve_index=False)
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


def write_records(records, preferred, path: Path, fmt: str, typed=True) -> dict:
    """Write records as a Parquet or CSV file (under a temporary name, then renamed).
    Returns the columns and which value columns became float64."""
    columns = columns_for(records, preferred)
    floats = [c for c in NUMERIC_FIELDS if typed and c in columns
              and all(r.get(c) is None or is_number(r.get(c)) for r in records)]
    tmp = path.with_name(path.name + ".tmp")
    path.parent.mkdir(parents=True, exist_ok=True)
    sink = None
    try:
        if fmt == "parquet":
            sink = ParquetSink(tmp, columns, floats)
        else:
            out = open(tmp, "w", encoding="utf-8", newline="")
            csv.writer(out, lineterminator="\n").writerow(columns)
        for i in range(0, len(records), CHUNK_ROWS):
            frame = pd.DataFrame([[_as_text(r.get(c)) for c in columns] for r in records[i:i + CHUNK_ROWS]],
                                 columns=columns, dtype=object)
            if fmt == "parquet":
                sink.write_frame(frame)
            else:
                frame.to_csv(out, index=False, header=False, lineterminator="\n")
            HEARTBEAT.beat()
        if fmt == "parquet":
            sink.close()
            sink = None
        else:
            out.close()
        os.replace(tmp, path)
    finally:
        if sink is not None:
            sink.abort()
        if tmp.exists():
            tmp.unlink()
    return {"columns": len(columns), "float_columns": floats}


def file_stems(codes):
    """Indicator code -> file name that is safe on every system. Codes that differ only in letter case
    (which would overwrite each other on Windows) get a short hash suffix."""
    def clean(code):
        stem = re.sub(r"[^A-Za-z0-9._-]+", "_", code).strip(". ") or "_"
        return "_" + stem if stem.split(".")[0].upper() in WINDOWS_RESERVED else stem
    groups = collections.defaultdict(list)
    for code in codes:
        groups[clean(code).lower()].append(code)
    stems = {}
    for members in groups.values():
        for code in members:
            suffix = "__" + hashlib.sha1(code.encode()).hexdigest()[:8] if len(members) > 1 else ""
            stems[code] = clean(code) + suffix
    return stems


def make_api(params, run_dir: Path) -> GhoApi:
    limiter = SharedRateLimiter(run_dir / "_data" / "ratelimit", {}, float(params["max_requests_per_second"]))
    return GhoApi(Http(limiter), float(params["max_wait_minutes"]) * 60)


def odata_params(params):
    flt = (params.get("odata_filter") or "").strip()
    return {"$filter": flt} if flt else None


def download_indicator(api: GhoApi, unit: dict, run_dir: Path, previous: Path | None, fmt: str, params) -> dict:
    """Fetch every record of one indicator and save it; returns its state entry."""
    code, stem = unit["code"], unit["stem"]
    final = run_dir / "data" / f"{stem}.{fmt}"
    entry = {"code": code, "name": unit.get("name"), "stem": stem, "format": fmt,
             "downloaded_at": datetime.now(timezone.utc).isoformat(timespec="seconds")}
    try:
        records, pages, digest = api.collection(quote(code, safe=""), odata_params(params))
    except NotFound:
        return dict(entry, status="not found", check="not found", rows=0)
    if not records:
        return dict(entry, status="no data", check="no data", rows=0, pages=pages, source_sha256=digest)
    ids = [r.get("Id") for r in records if r.get("Id") is not None]
    duplicates = len(ids) - len(set(ids))
    entry.update(rows=len(records), pages=pages, duplicates=duplicates, source_sha256=digest,
                 check=f"MISMATCH: {duplicates:,} duplicate record Ids" if duplicates else "OK")
    prev = read_json(state_file(previous, stem)) if previous else None
    if (prev and prev.get("source_sha256") == digest and prev.get("format") == fmt and prev.get("file")
            and (previous / prev["file"]).is_file() and prev.get("check") == "OK"):
        link_or_copy(previous / prev["file"], run_dir / prev["file"])  # same answer as last run
        return dict(prev, status="unchanged", reused_from=previous.name, downloaded_at=entry["downloaded_at"])
    info = write_records(records, DATA_FIELDS, final, fmt)
    return dict(entry, **info, status="downloaded", file=f"data/{final.name}",
                bytes=final.stat().st_size, sha256=sha256_of(final))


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


def task_discover(params, run_info) -> list[dict]:
    """Save the lookup lists and $metadata, then split the selected indicators into groups of
    about equal size (by their row counts in the previous run, when known)."""
    run_dir = Path(run_info["run_dir"])
    setup_logging(run_dir, "discover")
    fmt = params["file_format"]
    load_libraries(fmt == "parquet")
    api = make_api(params, run_dir)
    meta = run_dir / "metadata"

    lists = {}
    for name, (path, fields) in LOOKUPS.items():
        lists[name], _, _ = api.collection(path)
        write_records(lists[name], fields, meta / f"{name}.{fmt}", fmt, typed=False)
        print(f"{len(lists[name]):,} {name} -> metadata/{name}.{fmt}")
    if params["download_dimension_values"]:
        dim_codes = [d.get("Code") for d in lists["dimensions"] if d.get("Code")]
        values, failed = {}, []
        with ThreadPoolExecutor(max_workers=4, thread_name_prefix="dims") as pool:
            futures = {pool.submit(api.collection, f"DIMENSION/{quote(c, safe='')}/DimensionValues"): c
                       for c in dim_codes}
            for fut in as_completed(futures):
                try:
                    values[futures[fut]] = fut.result()[0]
                except Exception as exc:
                    failed.append(futures[fut])
                    log.warning("values of dimension %s not fetched: %.150s", futures[fut], exc)
        rows = [dict(r, Dimension=r.get("Dimension") or c) for c in dim_codes for r in values.get(c, [])]
        write_records(rows, DIMENSION_VALUE_FIELDS, meta / f"dimension_values.{fmt}", fmt, typed=False)
        print(f"{len(rows):,} dimension values -> metadata/dimension_values.{fmt}"
              + (f" ({len(failed)} dimension(s) failed: {', '.join(failed[:10])})" if failed else ""))
    try:
        write_bytes(meta / "metadata.xml", api.get(api.url("$metadata"), accept="application/xml"))
    except Exception as exc:
        log.warning("$metadata not saved (%.150s)", exc)

    names = {r.get("IndicatorCode"): r.get("IndicatorName") for r in lists["indicators"]}
    codes = list(dict.fromkeys(c for c in names if c))
    stems = file_stems(codes)
    only, exclude = patterns(params["indicators"]), patterns(params["exclude_indicators"])

    def matches(code, pats):
        return any(fnmatch.fnmatchcase(code.upper(), p.upper()) for p in pats)

    for p in only + exclude:
        if not any(matches(c, [p]) for c in codes):
            log.warning("No indicator matches %r (see metadata/indicators for the codes)", p)
    selected = [c for c in codes if (not only or matches(c, only)) and not (exclude and matches(c, exclude))]
    if not selected:
        raise ValueError(f"No indicator matches Only These Indicators '{params['indicators']}' "
                         f"and Exclude Indicators '{params['exclude_indicators']}'.")

    previous = Path(run_info["previous_run"]) if run_info.get("previous_run") else None
    units, done = [], 0
    for code in selected:
        mine = read_json(state_file(run_dir, stems[code]))
        if (mine and mine.get("format") == fmt and mine.get("check") in GOOD_CHECKS
                and (not mine.get("file") or (run_dir / mine["file"]).is_file())):
            done += 1
            continue  # already finished in this DAG run (the task ran again)
        prev = read_json(state_file(previous, stems[code])) if previous else None
        units.append({"code": code, "stem": stems[code], "name": names.get(code),
                      "size": (prev or {}).get("rows") or 1})
    groups = [{"group": i + 1, "indicators": [], "rows": 0} for i in range(min(BATCHES, len(units)))]
    for unit in sorted(units, key=lambda u: -u["size"]):  # biggest first into the emptiest group
        g = min(groups, key=lambda g: g["rows"])
        g["indicators"].append(unit)
        g["rows"] += unit["size"]
    write_json(run_dir / "_data" / "selection.json", [{"code": c, "stem": stems[c]} for c in selected])
    print(f"{len(codes):,} indicators listed, {len(selected):,} selected, {done:,} already done in this run, "
          f"{len(units):,} to download in {len(groups)} groups, {PARALLEL_TASKS} groups at a time.")
    return groups


def task_download(params, run_info, group) -> dict:
    """Download one group of indicators, `threads_per_task` at a time. Every indicator is saved as soon
    as it is complete, so a retry of the task only fetches what is missing."""
    run_dir = Path(run_info["run_dir"])
    setup_logging(run_dir, f"group_{group['group']:03d}")
    fmt = params["file_format"]
    load_libraries(fmt == "parquet")
    start_watchdog(STALL_MINUTES * 60)
    api = make_api(params, run_dir)
    previous = Path(run_info["previous_run"]) if run_info.get("previous_run") else None
    todo = []
    for unit in group["indicators"]:
        mine = read_json(state_file(run_dir, unit["stem"]))
        if not (mine and mine.get("check") in GOOD_CHECKS and mine.get("format") == fmt
                and (not mine.get("file") or (run_dir / mine["file"]).is_file())):
            todo.append(unit)
    log.info("Group %d: %d indicators, %d to download", group["group"], len(group["indicators"]), len(todo))
    failed, counts = [], collections.Counter()

    def one(unit):
        try:
            entry = download_indicator(api, unit, run_dir, previous, fmt, params)
        except Exception as exc:
            entry = {"code": unit["code"], "name": unit.get("name"), "stem": unit["stem"], "format": fmt,
                     "status": "FAILED", "check": "FAILED", "error": str(exc)[:500]}
        write_json(state_file(run_dir, unit["stem"]), entry)
        return unit, entry

    with ThreadPoolExecutor(max_workers=max(1, int(params["threads_per_task"])), thread_name_prefix="ind") as pool:
        for number, fut in enumerate(as_completed([pool.submit(one, u) for u in todo]), 1):
            unit, entry = fut.result()
            counts[entry["status"]] += 1
            if entry["status"] == "FAILED":
                failed.append(unit["code"])
                log.error("[%d/%d] %s FAILED: %s", number, len(todo), unit["code"], entry["error"])
            else:
                log.info("[%d/%d] %-28s %10s rows  %s", number, len(todo), unit["code"],
                         f"{entry.get('rows') or 0:,}", entry["status"] if entry["check"] == "OK" else entry["check"])
    log.info("Group %d done: %s", group["group"], dict(counts))
    if failed:  # Airflow retries the task; finished indicators are skipped then
        raise RuntimeError(f"{len(failed)} indicator(s) failed: {', '.join(failed[:20])}")
    return {"group": group["group"], **counts}


def verify_one(run_dir: Path, item: dict, state: dict | None) -> dict:
    """Re-check one indicator after download: file present, checksum, row count, footer."""
    st = state or {}
    row = {"indicator": item["code"], "file": st.get("file"), "rows_recorded": st.get("rows"), "rows_in_file": None,
           "sha256_ok": None, "check": st.get("check"), "reused_from": st.get("reused_from"),
           "verified": False, "problem": ""}
    if not state:
        row["problem"] = "not downloaded (its task failed or did not run)"
        return row
    if st.get("status") == "FAILED":
        row["problem"] = f"download failed: {st.get('error', '')}"
        return row
    if st.get("check") in ("no data", "not found"):
        row["verified"] = True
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
    """Verify every selected indicator, write datasets.csv / manifest.json / verification_report.csv,
    rotate old runs, and fail if anything did not verify."""
    run_dir = Path(run_info["run_dir"])
    data_dir = run_dir / "_data"
    setup_logging(run_dir, "verify")
    selection = read_json(data_dir / "selection.json")
    if selection is None:
        raise RuntimeError("discover_datasets did not finish, so nothing was downloaded - see its log")
    states = {i["code"]: read_json(state_file(run_dir, i["stem"])) for i in selection}
    load_libraries(params["file_format"] == "parquet")

    with ThreadPoolExecutor(max_workers=8, thread_name_prefix="verify") as pool:
        report = list(pool.map(lambda i: verify_one(run_dir, i, states[i["code"]]), selection))
    fields = ["indicator", "verified", "problem", "file", "rows_recorded", "rows_in_file", "sha256_ok", "check",
              "reused_from"]
    with open(data_dir / "verification_report.csv", "w", newline="", encoding="utf-8") as fh:
        w = csv.DictWriter(fh, fieldnames=fields)
        w.writeheader()
        w.writerows(report)
    write_json(data_dir / "manifest.json", {k: s for k, s in states.items() if s})

    verified = {r["indicator"]: r for r in report}
    records = []
    for code, st in states.items():
        st, vr = st or {}, verified.get(code) or {}
        records.append({"indicator": code, "name": st.get("name"), "status": st.get("status") or "not downloaded",
                        "verified": vr.get("verified", ""), "problem": vr.get("problem", ""), "file": st.get("file"),
                        "rows": st.get("rows"), "pages": st.get("pages"), "duplicates": st.get("duplicates"),
                        "check": st.get("check"), "float_columns": " ".join(st.get("float_columns") or []),
                        "bytes": st.get("bytes"), "sha256": st.get("sha256"),
                        "downloaded_at": st.get("downloaded_at"), "reused_from": st.get("reused_from")})
    if records:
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
    print("WHO GHO INGESTION COMPLETE")
    print("=" * 70)
    print(f"Output dir             : {run_dir}")
    print(f"Indicators selected    : {len(selection):,}")
    print(f"Downloaded / unchanged : {count['downloaded']:,} / {count['unchanged']:,}")
    print(f"No data / not found    : {count['no data']:,} / {count['not found']:,}")
    print(f"Rows                   : {sum((s or {}).get('rows') or 0 for s in states.values()):,}")
    print(f"Verified OK            : {len(report) - len(bad):,} of {len(report):,}")
    print(f"Indicators index       : {data_dir / 'datasets.csv'}")
    print(f"Verification report    : {data_dir / 'verification_report.csv'}")
    print(f"Run folders kept       : {[p.name for p in list_run_folders(base)]}")
    print("=" * 70)
    if bad:
        for r in bad[:50]:
            print(f"NOT VERIFIED  {r['indicator']}: {r['problem']}")
        raise RuntimeError(f"{len(bad)} indicator(s) did not verify: {', '.join(r['indicator'] for r in bad[:20])}"
                           f"{' ...' if len(bad) > 20 else ''} (details in {data_dir / 'verification_report.csv'})")
    return {"output_directory": str(run_dir), "indicators": len(selection), "verified": len(report),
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
    dag_id="who_gho_ingestion",

    start_date=datetime(2026, 1, 1),

    schedule=None,

    catchup=False,

    max_active_runs=1,

    default_args={
        # a failed group is retried later and skips the indicators it already finished
        "retries": 3,
        "retry_delay": timedelta(minutes=10),
    },

    tags=[
        "who",
        "gho",
        "health",
        "ingestion",
    ],

    params={

        "target_directory": Param(
            default="/DATA/Media/programs_and_routines/who_gho/outbound",
            type="string",
            title="Target Directory Location",
            description=(
                "Base folder. Every DAG run gets its own sub-folder named "
                "who_gho_run_<YYYYMMDD>_<HHMMSS>_<unix timestamp>."
            ),
        ),

        "runs_to_keep": Param(
            default=3,
            type="integer",
            minimum=1,
            title="Runs To Keep",
            description=(
                "How many run folders to keep. When a run finishes, the oldest run folders beyond this number "
                "are deleted. Unchanged indicators are hard-linked between runs, so extra runs cost little space."
            ),
        ),

        "file_format": Param(
            default="parquet",
            type="string",
            enum=["parquet", "csv"],
            title="File Format",
            description="parquet (default) or csv - one file per indicator.",
        ),

        "indicators": Param(
            default=None,
            type=["null", "string"],
            title="Only These Indicators",
            description=(
                "Indicator codes separated by commas or spaces, wildcards allowed "
                "(e.g. 'WHOSIS_000001, MDG_*'). Leave empty for ALL indicators."
            ),
        ),

        "exclude_indicators": Param(
            default=None,
            type=["null", "string"],
            title="Exclude Indicators",
            description="Indicators to skip, same format as above. Leave empty to skip none.",
        ),

        "odata_filter": Param(
            default=None,
            type=["null", "string"],
            title="OData Filter",
            description=(
                "Optional $filter applied to every indicator, e.g. \"SpatialDim eq 'IND'\" or "
                "\"date(TimeDimensionBegin) ge 2015-01-01\". Leave empty for all data. Use its own "
                "Target Directory, so filtered and full runs are not mixed."
            ),
        ),

        "download_dimension_values": Param(
            default=True,
            type="boolean",
            title="Download Dimension Values",
            description="Save every value of every dimension (countries, regions, sexes, age groups, ...).",
        ),

        "reuse_previous_run": Param(
            default=True,
            type="boolean",
            title="Reuse Unchanged Indicators From Previous Run",
            description=(
                "Hard-link indicators whose data are identical to the previous run's instead of writing "
                "a new copy (every indicator is still fetched: the API has no update dates)."
            ),
        ),

        "max_requests_per_second": Param(
            default=4.0,
            type="number",
            minimum=0.1,
            maximum=20,
            title="Max Requests Per Second",
            description="TOTAL requests per second to the WHO GHO API, shared by all parallel tasks and threads.",
        ),

        "threads_per_task": Param(
            default=4,
            type="integer",
            minimum=1,
            maximum=16,
            title="Threads Per Task",
            description=(
                "Indicators fetched at the same time inside each parallel task. Does not raise the request "
                "rate (the budget above caps it); it keeps slow answers from blocking."
            ),
        ),

        "max_wait_minutes": Param(
            default=60,
            type="integer",
            minimum=5,
            maximum=720,
            title="Max Wait Minutes",
            description="How long one request keeps being retried after network errors before the indicator fails.",
        ),
    },
) as dag:

    @task
    def prepare_run_folder(**context):
        """Create this run's folder and rotate old run folders."""
        return task_prepare(context["params"], context.get("dag_run"))

    @task
    def discover_datasets(run_info: dict, **context):
        """Save the lookup lists and $metadata; split the selected indicators into groups."""
        return task_discover(context["params"], run_info)

    @task(
        # several groups in parallel; they all share one request budget
        max_active_tis_per_dag=PARALLEL_TASKS,
        execution_timeout=timedelta(hours=UNIT_TIME_LIMIT_HOURS),
    )
    def download_dataset(unit: dict, run_info: dict, **context):
        """Download one group of indicators. Retries skip what is finished."""
        return task_download(context["params"], run_info, unit)

    @task(trigger_rule="all_done", retries=0)
    def verify_downloads(finished, run_info: dict, **context):
        """Verify every file, write the reports, rotate old runs; fail if anything did not verify."""
        return task_verify(context["params"], run_info)

    run_info = prepare_run_folder()
    units = discover_datasets(run_info)
    finished = download_dataset.partial(run_info=run_info).expand(unit=units)
    verify_downloads(finished, run_info)
