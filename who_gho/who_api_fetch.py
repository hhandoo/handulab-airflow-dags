"""
WHO Global Health Observatory downloader - Airflow DAG (parallel, rate-limited)
===============================================================================
Downloads everything the WHO GHO OData API serves
(docs: https://www.who.int/data/gho/info/gho-odata-api,
 API root: https://ghoapi.azureedge.net/api):
the indicator list, the dimension list, the values of every dimension (countries,
regions, sexes, age groups, ...), the OData schema ($metadata) and the complete data
of every indicator, plus CSV reports.

How it stays fast without overloading WHO
-----------------------------------------
* The indicators are split into UNITS ("Indicators Per Task", default 50) that run as
  parallel Airflow tasks (PARALLEL_TASKS at a time).
* All parallel tasks share ONE request budget ("Max Requests Per Second", default 2/s
  in total). The budget is enforced across processes with a lock file in the run
  folder, so adding parallel tasks never adds load.
* If WHO answers 429 / 503 ("too many requests" / "busy"), EVERY task pauses together
  (global cool-down), then resumes.
* Every indicator is compared with the previous run: files whose content did not change
  are hard-linked to the previous run's copy (no extra disk space), and
  changes_vs_previous_run.csv lists what is new, changed or gone.
* Hard network timeouts, a stall watchdog and a per-task time limit mean a task cannot
  hang: it fails and Airflow retries it, skipping the indicators it already saved.

Tasks
-----
  prepare_run_folder    -> creates <target>/who_gho_run_<YYYYMMDD>_<HHMMSS>_<unix>,
                           deletes run folders beyond "Runs To Keep"
  fetch_reference_data  -> indicator list, dimension list, dimension values, $metadata;
                           splits the selected indicators into units
  download_unit         -> one mapped task per unit, PARALLEL_TASKS at a time
  build_reports         -> download_report.csv, changes_vs_previous_run.csv,
                           optional all_data.csv, final rotation

Output layout (inside each run folder):

  indicators.csv/.json, dimensions.csv/.json, dimension_values.csv/.json, metadata.xml
  data/<IndicatorCode>.csv     all data of each indicator (.json and/or .gz per params)
  all_data.csv                 every indicator in one table ("Build Combined CSV")
  _data/                       download_report.csv, changes_vs_previous_run.csv,
                               not_found.txt, failed.txt, units.json, run_params.json,
                               logs/, state/, ratelimit/

Reference tables and reports are written as UTF-8 with BOM so Excel shows names
correctly; data files and all_data.csv are plain UTF-8.

Requirements on the Airflow workers: requests (already installed for the ECI DAG).
The shared rate limit uses a lock file, so all download tasks must run on the same
machine or share the target directory over a filesystem with locking.
"""

from __future__ import annotations

import csv
import gzip
import hashlib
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
import xml.etree.ElementTree as ET
from collections import Counter
from concurrent.futures import ThreadPoolExecutor, as_completed
from contextlib import contextmanager
from datetime import datetime, timedelta, timezone
from pathlib import Path
from urllib.parse import quote, urljoin, urlsplit, urlunsplit

try:
    import fcntl  # Linux / macOS: cross-process file locks
except ImportError:  # pragma: no cover  (Windows: limiter works per process only)
    fcntl = None

try:
    import requests
    from requests.adapters import HTTPAdapter
    from urllib3.util.retry import Retry
except ImportError as _e:  # pragma: no cover
    raise ImportError("Missing package on the Airflow worker. Run:  pip install requests") from _e


# ============================================================
# Tuning knobs that Airflow needs at parse time
# ============================================================

# How many units run at the same time. More parallel tasks do NOT add load on
# WHO: they all share the "Max Requests Per Second" budget. They help because
# one task's large indicator no longer holds up the others.
PARALLEL_TASKS = 4

# A unit is killed and retried if it runs longer than this. Retries skip the
# indicators the unit already saved.
UNIT_TIME_LIMIT_HOURS = 6

# If no data arrives for this long (deliberate cool-downs excluded), the task is
# considered stuck and is restarted by Airflow.
STALL_MINUTES = 30

# Pause (seconds) applied to ALL tasks after each consecutive "slow down"
# answer from WHO (429 / 503).
COOLDOWNS = [30, 60, 120, 300, 600, 600]

# Waits (seconds) before retrying ONE request after a timeout, a dropped
# connection, a truncated body or another 5xx answer.
RETRY_WAITS = [5, 15, 30, 60, 120]

# (connect, read) timeouts in seconds - no request can hang forever.
TIMEOUT = (30, 300)

# Airflow refuses to map more task instances than [core] max_map_length
# (1024 by default), so the indicators are never split into more units than this.
MAX_UNITS = 1000


DEFAULT_API = "https://ghoapi.azureedge.net/api"
UA = "who-gho-airflow-dag/1.0 (python-requests)"
ODATA_SAFE = "'(),:"  # characters left as they are in $filter values

log = logging.getLogger("who_gho")

# Fields of an indicator data record, in the column order used for the CSV files.
DATA_FIELDS = [
    "Id", "IndicatorCode",
    "SpatialDimType", "SpatialDim", "ParentLocationCode", "ParentLocation",
    "TimeDimType", "TimeDim", "TimeDimensionValue", "TimeDimensionBegin", "TimeDimensionEnd",
    "Dim1Type", "Dim1", "Dim2Type", "Dim2", "Dim3Type", "Dim3",
    "DataSourceDimType", "DataSourceDim",
    "Value", "NumericValue", "Low", "High", "Comments", "Date",
]
INDICATOR_FIELDS = ["IndicatorCode", "IndicatorName", "Language"]
DIMENSION_FIELDS = ["Code", "Title"]
DIMENSION_VALUE_FIELDS = ["Dimension", "Code", "Title", "ParentDimension", "ParentCode", "ParentTitle"]
REPORT_FIELDS = ["IndicatorCode", "IndicatorName", "status", "rows", "pages", "bytes", "change",
                 "linked_to_previous", "files", "fetched_at", "seconds", "error", "content_sha256", "unit"]
CHANGE_FIELDS = ["IndicatorCode", "IndicatorName", "change", "rows", "previous_rows", "files"]

# Entity sets in $metadata that are lookup tables, not indicators.
NON_INDICATOR_SETS = {"indicator", "dimension", "dimensionvalues", "indicatordimension"}

_RESERVED = {"CON", "PRN", "AUX", "NUL", *(f"COM{i}" for i in range(1, 10)),
             *(f"LPT{i}" for i in range(1, 10))}


# --------------------------------------------------------------------------- #
# helpers
# --------------------------------------------------------------------------- #
def now_iso() -> str:
    return datetime.now(timezone.utc).replace(microsecond=0).isoformat()


def unique(items) -> list[str]:
    """Non-empty strings in first-seen order, without duplicates."""
    seen, out = set(), []
    for item in items:
        if isinstance(item, str) and item and item not in seen:
            seen.add(item)
            out.append(item)
    return out


def human_bytes(n) -> str:
    n = float(n or 0)
    for unit in ("B", "KB", "MB", "GB", "TB"):
        if n < 1024 or unit == "TB":
            return ("%.0f %s" if unit == "B" else "%.1f %s") % (n, unit)
        n /= 1024.0


def file_stems(codes) -> dict[str, str]:
    """Indicator code -> file name that is safe on Windows, macOS and Linux.

    Codes that differ only in letter case ('ABC' / 'abc') would overwrite each other on
    case-insensitive disks, so codes that clash like that get a short hash suffix."""
    def clean(code):
        stem = re.sub(r"[^A-Za-z0-9._-]+", "_", code).strip(". ") or "_"
        if stem.split(".")[0].upper() in _RESERVED:
            stem = "_" + stem
        return stem

    groups: dict[str, list[str]] = {}
    for code in codes:
        groups.setdefault(clean(code).lower(), []).append(code)
    stems = {}
    for members in groups.values():
        for code in members:
            stem = clean(code)
            if len(members) > 1:
                stem += "__" + hashlib.sha1(code.encode("utf-8")).hexdigest()[:8]
            stems[code] = stem
    return stems


def data_paths(run_dir: Path, stem: str, fmt: str, compress: bool) -> list[tuple[str, Path]]:
    """[(kind, path)] of the data file(s) one indicator is saved to."""
    kinds = {"csv": ["csv"], "json": ["json"], "both": ["csv", "json"]}[fmt]
    gz = ".gz" if compress else ""
    return [(kind, run_dir / "data" / f"{stem}.{kind}{gz}") for kind in kinds]


def next_page_url(current: str, link: str) -> str:
    """Resolve an OData paging link; stay on HTTPS if the server hands back http:// to itself."""
    resolved = urljoin(current, link)
    old, new = urlsplit(current), urlsplit(resolved)
    if old.scheme == "https" and new.scheme == "http" and new.hostname == old.hostname:
        resolved = urlunsplit(("https", old.netloc, new.path, new.query, new.fragment))
    return resolved


# ---- files ------------------------------------------------------------------ #
def _tmp(path: Path) -> Path:
    return path.with_name(f".{path.name}.{os.getpid()}-{threading.get_ident()}.part")


def _unlink(path: Path):
    try:
        path.unlink()
    except OSError:
        pass


@contextmanager
def atomic_text(path: Path, compress: bool = False, bom: bool = False):
    """Write a text file under a temporary name; move it into place only when complete,
    so a killed or retried task never leaves a half-written file behind."""
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = _tmp(path)
    encoding = "utf-8-sig" if bom else "utf-8"
    try:
        if compress:
            fh = gzip.open(tmp, "wt", encoding=encoding, newline="", compresslevel=6)
        else:
            fh = open(tmp, "w", encoding=encoding, newline="")
        with fh:
            yield fh
        os.replace(tmp, path)
    finally:
        if tmp.exists():
            _unlink(tmp)


def atomic_bytes(path: Path, data: bytes):
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = _tmp(path)
    try:
        with open(tmp, "wb") as fh:
            fh.write(data)
        os.replace(tmp, path)
    finally:
        if tmp.exists():
            _unlink(tmp)


def open_text(path: Path):
    """Open a CSV/JSON file written by this DAG (gzipped or not, with or without BOM)."""
    if path.name.endswith(".gz"):
        return gzip.open(path, "rt", encoding="utf-8-sig", newline="")
    return open(path, "r", encoding="utf-8-sig", newline="")


def csv_cell(value):
    if value is None:
        return ""
    if isinstance(value, bool):
        return "true" if value else "false"
    if isinstance(value, (dict, list)):
        return json.dumps(value, ensure_ascii=False, separators=(",", ":"))
    return value


def columns_for(records, preferred) -> list[str]:
    """The preferred columns (always, for a stable layout), then any other keys seen."""
    columns, seen = list(preferred), set(preferred)
    for record in records:
        for key in record:
            if key not in seen and not key.startswith("@"):  # skip OData annotations
                seen.add(key)
                columns.append(key)
    return columns


def write_csv(path: Path, records, preferred, compress: bool = False, bom: bool = False):
    records = [r for r in records if isinstance(r, dict)]
    columns = columns_for(records, preferred)
    with atomic_text(path, compress, bom) as fh:
        writer = csv.writer(fh)
        writer.writerow(columns)
        for record in records:
            writer.writerow([csv_cell(record.get(column)) for column in columns])


def write_json(path: Path, records, compress: bool = False):
    """A JSON array with one record per line: valid JSON that is still easy to skim or grep."""
    with atomic_text(path, compress) as fh:
        fh.write("[")
        for i, record in enumerate(records):
            fh.write(",\n" if i else "\n")
            fh.write(json.dumps(record, ensure_ascii=False, separators=(",", ":")))
        fh.write("\n]\n" if records else "]\n")


def write_table(run_dir: Path, name: str, records, preferred):
    """Reference tables are saved as CSV (Excel-friendly) and JSON."""
    write_csv(run_dir / f"{name}.csv", records, preferred, bom=True)
    write_json(run_dir / f"{name}.json", records)


def write_lines(path: Path, lines):
    with atomic_text(path) as fh:
        for line in lines:
            fh.write(line + "\n")


def content_hash(records) -> str:
    """Fingerprint of an indicator's records, independent of the output format."""
    h = hashlib.sha256()
    for record in records:
        h.update(json.dumps(record, sort_keys=True, ensure_ascii=False, separators=(",", ":")).encode("utf-8"))
        h.update(b"\n")
    return h.hexdigest()


def entity_set_names(metadata_xml: bytes) -> list[str]:
    """Names of the entity sets declared in a $metadata (EDMX) document."""
    names = []
    try:
        for _, element in ET.iterparse(io.BytesIO(metadata_xml), events=("end",)):
            if element.tag.rsplit("}", 1)[-1] == "EntitySet" and element.get("Name"):
                names.append(element.get("Name"))
            element.clear()
    except ET.ParseError as e:
        log.warning("Could not read the entity sets in $metadata (%s).", e)
    return unique(names)


def load_status_files(files) -> dict[str, dict]:
    """Latest recorded outcome per indicator code (later lines win, so retries override)."""
    latest = {}
    for path in files:
        if not path.exists():
            continue
        with open(path, encoding="utf-8") as fh:
            for line in fh:
                line = line.strip()
                if not line:
                    continue
                try:
                    record = json.loads(line)
                except ValueError:  # a line cut off when a task was killed
                    continue
                if record.get("code"):
                    latest[record["code"]] = record
    return latest


def load_status(run_dir: Path | None) -> dict[str, dict]:
    """Latest outcome per indicator across all units of a run."""
    if not run_dir:
        return {}
    return load_status_files(sorted((run_dir / "_data" / "state" / "units").glob("*/status.jsonl")))


def combine(run_dir: Path, codes, stems: dict, fmt: str, compress: bool) -> tuple[Path, int]:
    """Write every saved indicator into one CSV table (all_data.csv, or .csv.gz)."""
    sources = []
    for code in codes:
        if code not in stems:
            continue
        paths = dict(data_paths(run_dir, stems[code], fmt, compress))
        kind = "csv" if "csv" in paths else "json"
        if paths[kind].exists():
            sources.append((kind, paths[kind]))
    target = run_dir / ("all_data.csv.gz" if compress else "all_data.csv")

    def read_json(path):
        with open_text(path) as fh:
            return [r for r in json.load(fh) if isinstance(r, dict)]

    # pass 1: the union of the columns of all files
    columns, seen = list(DATA_FIELDS), set(DATA_FIELDS)
    for kind, path in sources:
        if kind == "csv":
            with open_text(path) as fh:
                keys = next(csv.reader(fh), [])
        else:
            keys = columns_for(read_json(path), [])
        for key in keys:
            if key not in seen:
                seen.add(key)
                columns.append(key)

    # pass 2: copy the rows
    rows = 0
    with atomic_text(target, compress) as out:
        writer = csv.writer(out)
        writer.writerow(columns)
        for kind, path in sources:
            if kind == "csv":
                with open_text(path) as fh:
                    for record in csv.DictReader(fh):
                        writer.writerow([record.get(column, "") for column in columns])
                        rows += 1
            else:
                for record in read_json(path):
                    writer.writerow([csv_cell(record.get(column)) for column in columns])
                    rows += 1
    return target, rows


# --------------------------------------------------------------------------- #
# shared rate limiter (works across parallel Airflow task processes)
# --------------------------------------------------------------------------- #
class SharedRateLimiter:
    """One request budget per host, shared by every process that uses the same
    folder. Each call to wait() reserves the next free time slot under an exclusive
    file lock, then sleeps until that slot. cooldown() pushes every future slot for
    that host out, so all tasks pause together."""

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

    def wait(self, host: str) -> float:
        def reserve(st, now):
            start = max(now, st["next"], st["cooldown_until"])
            # small jitter so requests don't arrive in a perfectly regular rhythm
            st["next"] = start + self.interval * random.uniform(0.9, 1.3)
            return start - now
        total = 0.0
        while True:
            delay = self._update(host, reserve)
            if delay > 0:
                time.sleep(delay)
                total += delay
            # a cool-down may have started while we slept: then wait again
            if self.cooldown_remaining(host) <= 0:
                return total

    def cooldown(self, host: str, seconds: float):
        def push(st, now):
            st["cooldown_until"] = max(st["cooldown_until"], now + seconds)
            st["next"] = max(st["next"], st["cooldown_until"])
        self._update(host, push)

    def cooldown_remaining(self, host: str) -> float:
        def peek(st, now):
            return max(0.0, st["cooldown_until"] - now)
        return self._update(host, peek)


# --------------------------------------------------------------------------- #
# API client
# --------------------------------------------------------------------------- #
class GaveUp(RuntimeError):
    """A request failed for good."""


class NotFound(Exception):
    """The API answered 404 Not Found."""


class Client:
    """Every request to the WHO API goes through here: shared budget, global cool-down
    on 'slow down' answers, retries, hard timeouts, gzip and OData paging."""

    def __init__(self, base_url: str, limiter: SharedRateLimiter):
        self.base = base_url.rstrip("/")
        self.host = urlsplit(self.base).hostname or ""
        self.limiter = limiter
        self._tls = threading.local()
        self.last_progress = time.time()

    def _session(self) -> requests.Session:
        s = getattr(self._tls, "session", None)
        if s is None:
            s = requests.Session()
            s.headers.update({"User-Agent": UA, "Accept": "application/json"})
            # only low-level connection retries here; everything else is handled by
            # get() so that every retry also goes through the shared budget
            adapter = HTTPAdapter(max_retries=Retry(total=2, connect=2, read=0, status=0, backoff_factor=2))
            s.mount("https://", adapter)
            s.mount("http://", adapter)
            self._tls.session = s
        return s

    def url(self, path: str, params: dict | None = None) -> str:
        url = f"{self.base}/{path.lstrip('/')}"
        if params:
            url += "?" + "&".join(name + "=" + quote(str(value), safe=ODATA_SAFE)
                                  for name, value in params.items())
        return url

    def get(self, url: str, accept: str = "application/json") -> bytes:
        """GET `url` and return the body. A 404 raises NotFound; giving up raises GaveUp."""
        host = urlsplit(url).hostname or self.host
        errors = slow_downs = 0
        while True:
            self.limiter.wait(host)
            problem = ""
            try:
                with self._session().get(url, headers={"Accept": accept}, timeout=TIMEOUT, stream=True) as r:
                    if r.status_code == 200:
                        body = bytearray()
                        for chunk in r.iter_content(1 << 16):  # gzip is decoded here
                            body += chunk
                            self.last_progress = time.time()
                        self.last_progress = time.time()
                        return bytes(body)
                    if r.status_code == 404:
                        raise NotFound(url)
                    if r.status_code in (429, 503):
                        if slow_downs >= len(COOLDOWNS):
                            raise GaveUp(f"gave up on {url[:150]}: WHO kept answering {r.status_code}")
                        wait = COOLDOWNS[slow_downs]
                        slow_downs += 1
                        retry_after = r.headers.get("Retry-After", "")
                        if retry_after.isdigit():
                            wait = max(wait, min(int(retry_after), 900))
                        # pause EVERY parallel task for this host, not just this one
                        self.limiter.cooldown(host, wait)
                        self.last_progress = time.time() + wait
                        log.warning("WHO answered %s - all tasks pause %ds", r.status_code, wait)
                        continue
                    if r.status_code not in (408, 425) and r.status_code < 500:
                        detail = " ".join(r.text.split())[:300]
                        raise GaveUp(f"HTTP {r.status_code} for {url[:150]}: {detail}")
                    problem = f"HTTP {r.status_code}"
            except (NotFound, GaveUp):
                raise
            except (requests.RequestException, OSError) as e:  # timeouts, resets, truncated bodies
                problem = f"{type(e).__name__}: {e}"
            if errors >= len(RETRY_WAITS):
                raise GaveUp(f"gave up on {url[:150]} after {errors + 1} attempts: {problem}")
            wait = RETRY_WAITS[errors]
            errors += 1
            log.warning("Problem with %s (%s) - retrying in %ds", url[:150], problem, wait)
            time.sleep(wait)

    def get_json(self, url: str):
        problem = ""
        for attempt in range(3):
            body = self.get(url)
            try:
                return json.loads(body.decode("utf-8-sig"))
            except ValueError as e:  # truncated or garbled body: fetch it again
                problem = f"{e}; it starts with {body[:80]!r}"
                log.warning("Invalid JSON from %s (%s) - fetching it again", url[:150], problem)
                time.sleep(RETRY_WAITS[min(attempt, len(RETRY_WAITS) - 1)])
        raise GaveUp(f"gave up on {url[:150]}: the response is not valid JSON ({problem})")

    def get_collection(self, url: str) -> tuple[list[dict], int]:
        """All records of an OData collection, following @odata.nextLink if the server pages.
        Returns (records, number_of_pages)."""
        records, pages, seen = [], 0, set()
        while url:
            if url in seen:
                raise GaveUp(f"the server's paging links loop back to {url[:150]}")
            seen.add(url)
            payload = self.get_json(url)
            if not isinstance(payload, dict) or not isinstance(payload.get("value"), list):
                raise GaveUp(f"unexpected response from {url[:150]} (no 'value' list)")
            records.extend(payload["value"])
            pages += 1
            link = payload.get("@odata.nextLink") or payload.get("odata.nextLink")
            url = next_page_url(url, link) if link else None
        return records, pages

    def get_list(self, path: str, what: str) -> list[dict]:
        try:
            records, _ = self.get_collection(self.url(path))
        except NotFound:
            raise GaveUp(f"could not fetch the {what}: {self.url(path)} answered 404")
        return [r for r in records if isinstance(r, dict)]


def start_watchdog(client: Client, stall_seconds: int, check_every: float = 60):
    """If no data arrives for `stall_seconds` (deliberate cool-downs excluded), exit the
    task process so Airflow marks it failed and retries it."""
    def watch():
        while True:
            time.sleep(check_every)
            if client.limiter.cooldown_remaining(client.host) > 0:
                # a deliberate pause is not a stall: restart the clock
                client.last_progress = max(client.last_progress, time.time())
                continue
            idle = time.time() - client.last_progress
            if idle > stall_seconds:
                log.error("No progress for %d min - task looks stuck, exiting so Airflow retries it.",
                          idle // 60)
                for h in log.handlers:
                    try:
                        h.flush()
                    except Exception:
                        pass
                os._exit(3)
    threading.Thread(target=watch, daemon=True, name="stall-watchdog").start()


# --------------------------------------------------------------------------- #
# reference data and indicator downloads
# --------------------------------------------------------------------------- #
def fetch_dimension_values(client: Client, dimensions, run_dir: Path, threads: int) -> dict[str, str]:
    """Save the values of every dimension to dimension_values.csv/.json. Returns {code: error}."""
    codes = unique(d.get("Code") for d in dimensions)
    found, missing, errors = {}, set(), {}

    def fetch(code):
        return client.get_collection(client.url(f"DIMENSION/{quote(code, safe='')}/DimensionValues"))[0]

    for _ in range(2):  # a second pass retries the dimensions that failed
        todo = [c for c in codes if c not in found and c not in missing]
        if not todo:
            break
        errors = {}
        with ThreadPoolExecutor(max_workers=max(1, threads)) as ex:
            futures = {ex.submit(fetch, code): code for code in todo}
            for fut in as_completed(futures):
                code = futures[fut]
                try:
                    found[code] = fut.result()
                except NotFound:
                    missing.add(code)
                    errors[code] = "HTTP 404 Not Found"
                except Exception as e:
                    errors[code] = str(e)
    errors.update({code: "HTTP 404 Not Found" for code in missing})

    records = []
    for code in codes:  # keep the order of the dimension list
        for record in found.get(code, []):
            if isinstance(record, dict):
                if not record.get("Dimension"):
                    record["Dimension"] = code
                records.append(record)
    write_table(run_dir, "dimension_values", records, DIMENSION_VALUE_FIELDS)
    log.info("%d values of %d dimensions -> dimension_values.csv / .json", len(records), len(found))
    for code, message in sorted(errors.items()):
        log.warning("The values of dimension %s could not be fetched: %s", code, message)
    return errors


def fetch_metadata(client: Client, run_dir: Path) -> bytes | None:
    """Save the OData schema to metadata.xml and return it (None if it could not be fetched)."""
    try:
        body = client.get(client.url("$metadata"), accept="application/xml")
    except (GaveUp, NotFound) as e:
        log.warning("Could not fetch $metadata (%s); continuing without it.", e)
        return None
    atomic_bytes(run_dir / "metadata.xml", body)
    log.info("%s -> metadata.xml", human_bytes(len(body)))
    return body


def select_codes(params, indicators, extra) -> tuple[list[str], list[str]]:
    """The indicator codes this run covers, in order, and the codes WHO lists."""
    listed = unique(r.get("IndicatorCode") for r in indicators)
    explicit = unique(re.split(r"[\s,;]+", params.get("indicator_codes") or ""))
    if explicit:
        codes = explicit
    else:
        codes = unique(listed + list(extra))
        text = (params.get("indicator_filter") or "").strip().casefold()
        if text:
            names = {r.get("IndicatorCode"): str(r.get("IndicatorName") or "") for r in indicators}
            codes = [c for c in codes if text in c.casefold() or text in names.get(c, "").casefold()]
    if params.get("max_indicators"):
        codes = codes[:int(params["max_indicators"])]
    return codes, listed


class UnitDownloader:
    """Downloads the indicators of one unit into <run>/data and records every outcome
    in _data/state/units/<unit>/status.jsonl."""

    def __init__(self, run_dir: Path, unit_key: str, client: Client, *, fmt: str, compress: bool,
                 odata_filter: str | None, threads: int, stems: dict, previous_run: Path | None):
        self.run_dir = run_dir
        self.unit_key = unit_key
        self.client = client
        self.fmt = fmt
        self.compress = compress
        self.odata_filter = odata_filter
        self.threads = max(1, threads)
        self.stems = stems
        self.previous_run = previous_run if previous_run and previous_run.is_dir() else None
        self.previous = load_status(self.previous_run)
        self.state_dir = run_dir / "_data" / "state" / "units" / unit_key
        self.state_dir.mkdir(parents=True, exist_ok=True)
        self.status_file = self.state_dir / "status.jsonl"

    def paths(self, code: str) -> list[tuple[str, Path]]:
        stem = self.stems.get(code) or file_stems([code])[code]
        return data_paths(self.run_dir, stem, self.fmt, self.compress)

    def run(self, codes: list[str]) -> dict[str, str]:
        mine = load_status_files([self.status_file])  # what earlier attempts of this unit did
        todo, skipped = [], 0
        for code in codes:
            done = mine.get(code) or {}
            if done.get("status") == "not_found" or (
                    done.get("status") == "ok" and all(p.exists() for _, p in self.paths(code))):
                skipped += 1
                continue
            for _, path in self.paths(code):  # temporary files of a killed attempt
                for stale in path.parent.glob(f".{path.name}.*.part"):
                    _unlink(stale)
            todo.append(code)
        if skipped:
            log.info("%d indicator(s) done by an earlier attempt; %d to download", skipped, len(todo))

        width = len(str(len(todo)))
        with ThreadPoolExecutor(max_workers=self.threads) as ex:
            futures = {ex.submit(self.download_one, code): code for code in todo}
            for n, fut in enumerate(as_completed(futures), 1):
                code = futures[fut]
                try:
                    result = fut.result()
                except Exception as e:  # e.g. a full disk; never let one indicator stop the unit
                    result = {"code": code, "unit": self.unit_key, "status": "error",
                              "error": f"{type(e).__name__}: {e}"}
                result["fetched_at"] = now_iso()
                with open(self.status_file, "a", encoding="utf-8") as fh:
                    fh.write(json.dumps(result, ensure_ascii=False) + "\n")
                mine[code] = result
                if result["status"] == "ok":
                    detail = "%11s rows  %9s  %s%s" % (
                        format(result["rows"], ","), human_bytes(result["bytes"]), result["change"],
                        " (hard-linked to previous run)" if result["linked_to_previous"] else "")
                elif result["status"] == "not_found":
                    detail = "not found (HTTP 404)"
                else:
                    detail = "ERROR  " + result["error"]
                log.info("[%*d/%d] %-40s %s", width, n, len(todo), code, detail)
        return {code: (mine.get(code) or {}).get("status", "not attempted") for code in codes}

    def download_one(self, code: str) -> dict:
        started = time.time()
        paths = self.paths(code)
        params = {"$filter": self.odata_filter} if self.odata_filter else None
        try:
            records, pages = self.client.get_collection(self.client.url(quote(code, safe=""), params))
        except NotFound:
            return {"code": code, "unit": self.unit_key, "status": "not_found"}
        except GaveUp as e:
            return {"code": code, "unit": self.unit_key, "status": "error", "error": str(e)}

        digest = content_hash(records)
        previous = self.previous.get(code) or {}
        if previous.get("status") != "ok":
            change = "new"
        elif previous.get("content_sha256") == digest:
            change = "unchanged"
        else:
            change = "changed"
        linked = change == "unchanged" and self._link_from_previous(paths)
        if not linked:
            for kind, path in paths:
                if kind == "csv":
                    write_csv(path, records, DATA_FIELDS, self.compress)
                else:
                    write_json(path, records, self.compress)
        return {"code": code, "unit": self.unit_key, "status": "ok", "rows": len(records), "pages": pages,
                "bytes": sum(path.stat().st_size for _, path in paths), "change": change,
                "linked_to_previous": linked, "content_sha256": digest,
                "files": [path.relative_to(self.run_dir).as_posix() for _, path in paths],
                "seconds": round(time.time() - started, 2)}

    def _link_from_previous(self, paths) -> bool:
        """Point unchanged files at the previous run's copy instead of storing them twice."""
        if not self.previous_run:
            return False
        pairs = [(self.previous_run / path.relative_to(self.run_dir), path) for _, path in paths]
        if not all(src.is_file() for src, _ in pairs):
            return False
        for src, target in pairs:
            tmp = _tmp(target)
            try:
                target.parent.mkdir(parents=True, exist_ok=True)
                os.link(src, tmp)  # no extra disk space; survives rotation of the old run
                os.replace(tmp, target)
            except OSError:  # e.g. a filesystem without hard links: just write the file
                _unlink(tmp)
                return False
        return True


# ============================================================
# DAG
# ============================================================

from airflow import DAG
from airflow.decorators import task
from airflow.models.param import Param


RUN_PREFIX = "who_gho_run"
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


def _setup_logging(out: Path, name: str):
    """Log goes to the Airflow task log AND to _data/logs/<name>.log."""
    logs = out / "_data" / "logs"
    logs.mkdir(parents=True, exist_ok=True)
    log.setLevel(logging.INFO)
    log_file = str(logs / f"{name}.log")
    for h in list(log.handlers):
        if isinstance(h, logging.FileHandler) and getattr(h, "baseFilename", "") != log_file:
            log.removeHandler(h)
    if not any(isinstance(h, logging.FileHandler) and getattr(h, "baseFilename", "") == log_file
               for h in log.handlers):
        fh = logging.FileHandler(log_file, encoding="utf-8")
        fh.setFormatter(logging.Formatter("%(asctime)s %(levelname)s %(message)s"))
        log.addHandler(fh)


def _limiter(params, run_dir: Path) -> SharedRateLimiter:
    return SharedRateLimiter(run_dir / "_data" / "ratelimit", float(params["max_requests_per_second"]))


def _read_plan(run_dir: Path | None) -> dict:
    """_data/units.json: the units, file names and indicator names of a run."""
    path = run_dir / "_data" / "units.json" if run_dir else None
    if not path or not path.exists():
        return {"units": [], "stems": {}, "names": {}}
    return json.loads(path.read_text("utf-8"))


with DAG(
    dag_id="who_gho_data_downloader",

    start_date=datetime(2026, 1, 1),

    schedule=None,

    catchup=False,

    max_active_runs=1,

    default_args={
        # a failed unit is retried later and skips the indicators it already saved
        "retries": 3,
        "retry_delay": timedelta(minutes=10),
    },

    tags=[
        "who",
        "gho",
        "health",
        "odata",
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
                "How many run folders to keep. When a new run starts, the oldest "
                "run folders beyond this number are deleted."
            ),
        ),

        "indicator_filter": Param(
            default=None,
            type=["null", "string"],
            title="Indicator Filter",
            description=(
                "Only download indicators whose code or name contains this text "
                "(e.g. 'life expectancy' or 'MALARIA'). Leave empty for ALL indicators."
            ),
        ),

        "indicator_codes": Param(
            default=None,
            type=["null", "string"],
            title="Indicator Codes",
            description=(
                "Only download these indicator codes, separated by commas or spaces "
                "(e.g. 'WHOSIS_000001, WHOSIS_000015'). Overrides Indicator Filter."
            ),
        ),

        "max_indicators": Param(
            default=None,
            type=["null", "integer"],
            minimum=1,
            title="Max Indicators",
            description="Download at most this many indicators (handy for a test run). Leave empty for all.",
        ),

        "odata_filter": Param(
            default=None,
            type=["null", "string"],
            title="OData Filter",
            description=(
                "Optional OData $filter applied to every indicator, e.g. SpatialDim eq 'BRA' "
                "or date(TimeDimensionBegin) ge 2015-01-01. Leave empty for the complete data."
            ),
        ),

        "data_format": Param(
            default="csv",
            type="string",
            enum=["csv", "json", "both"],
            title="Data Format",
            description="File format of each indicator's data.",
        ),

        "gzip_files": Param(
            default=False,
            type="boolean",
            title="Gzip Data Files",
            description="Compress the indicator data files (.csv.gz / .json.gz) and all_data.csv.",
        ),

        "include_dimension_values": Param(
            default=True,
            type="boolean",
            title="Download Dimension Values",
            description="Save the values of every dimension (country names, regions, sex and age codes ...).",
        ),

        "discover_from_metadata": Param(
            default=False,
            type="boolean",
            title="Discover Extra Datasets From $metadata",
            description="Also download entity sets that the API's schema declares but the indicator list leaves out.",
        ),

        "build_combined_csv": Param(
            default=False,
            type="boolean",
            title="Build Combined CSV",
            description="Also write every indicator into one all_data.csv (large).",
        ),

        "compare_with_previous_run": Param(
            default=True,
            type="boolean",
            title="Compare With Previous Run",
            description=(
                "Report which indicators are new, changed or gone since the previous run, and "
                "hard-link unchanged files to the previous run's copy instead of storing them twice."
            ),
        ),

        "max_requests_per_second": Param(
            default=2.0,
            type="number",
            minimum=0.1,
            maximum=10,
            title="Max Requests Per Second",
            description=(
                "TOTAL requests per second to the WHO API, shared by all parallel tasks. "
                "This is the load WHO sees. Lower it if you see 'all tasks pause' warnings often."
            ),
        ),

        "threads_per_task": Param(
            default=2,
            type="integer",
            minimum=1,
            maximum=4,
            title="Threads Per Task",
            description=(
                "Indicators fetched at once inside each parallel task. Does not raise the load on "
                "WHO (the shared budget above caps it); it only keeps large downloads from blocking."
            ),
        ),

        "indicators_per_task": Param(
            default=50,
            type="integer",
            minimum=1,
            maximum=1000,
            title="Indicators Per Task",
            description="How many indicators each parallel task downloads (e.g. 3,000 indicators at 50 per task = 60 tasks).",
        ),

        "api_base_url": Param(
            default=DEFAULT_API,
            type="string",
            title="API Base URL",
            description="Root of the GHO OData API. Change it only if WHO moves the API.",
        ),
    },
) as dag:

    @task
    def prepare_run_folder(**context):
        """Create this run's folder, pick the previous run to compare with and delete
        run folders beyond `runs_to_keep`."""

        params = context["params"]
        base = Path(params["target_directory"]).expanduser()
        keep = max(1, int(params["runs_to_keep"]))

        if not str(base).strip() or base == Path(base.anchor):
            raise ValueError(f"Refusing to use '{base}' as the target directory.")

        base.mkdir(parents=True, exist_ok=True)

        existing = list_run_folders(base)
        # compare with the newest run that finished its reports, else simply the newest
        previous_run = next((p for p in reversed(existing) if (p / "_data" / "download_report.csv").exists()),
                            existing[-1] if existing else None)

        # Folder name: only A-Z a-z 0-9 _   e.g. who_gho_run_20261207_101500_1796530500
        now = datetime.now()
        unix_ts = int(now.timestamp())
        run_dir = base / f"{RUN_PREFIX}_{now.strftime('%Y%m%d_%H%M%S')}_{unix_ts}"
        while run_dir.exists():
            unix_ts += 1
            run_dir = base / f"{RUN_PREFIX}_{now.strftime('%Y%m%d_%H%M%S')}_{unix_ts}"
        (run_dir / "_data").mkdir(parents=True)
        run_params = {k: params[k] for k in params}
        (run_dir / "_data" / "run_params.json").write_text(json.dumps(run_params, indent=2, default=str), "utf-8")

        compare = bool(params["compare_with_previous_run"]) and previous_run is not None
        if compare:
            try:
                prev_params = json.loads((previous_run / "_data" / "run_params.json").read_text("utf-8"))
            except (OSError, ValueError):
                prev_params = {}
            if (prev_params.get("odata_filter") or None) != (params["odata_filter"] or None):
                print("The previous run used a different OData filter, so this run is not compared with it.")
                compare = False

        print(f"Run folder      : {run_dir}")
        print(f"Previous run    : {previous_run or '-'}{'' if compare or not previous_run else ' (not compared)'}")

        # The previous run is protected until this run finishes (unchanged files are
        # linked to it); build_reports does the final rotation.
        rotate_run_folders(base, keep, protect={run_dir, previous_run})

        print(f"Run folders now : {[p.name for p in list_run_folders(base)]}")

        return {
            "run_dir": str(run_dir),
            "previous_run": str(previous_run) if compare else None,
        }

    @task(execution_timeout=timedelta(hours=2))
    def fetch_reference_data(run_info: dict, **context):
        """Save the indicator list, dimension list, dimension values and $metadata,
        then split the selected indicators into units."""

        params = context["params"]
        run_dir = Path(run_info["run_dir"])
        data_dir = run_dir / "_data"
        _setup_logging(run_dir, "fetch_reference_data")
        client = Client(params["api_base_url"], _limiter(params, run_dir))

        indicators = client.get_list("Indicator", "indicator list")
        write_table(run_dir, "indicators", indicators, INDICATOR_FIELDS)
        log.info("%d indicators -> indicators.csv / .json", len(indicators))

        dimensions = client.get_list("Dimension", "dimension list")
        write_table(run_dir, "dimensions", dimensions, DIMENSION_FIELDS)
        log.info("%d dimensions -> dimensions.csv / .json", len(dimensions))

        if params["include_dimension_values"]:
            errors = fetch_dimension_values(client, dimensions, run_dir, int(params["threads_per_task"]))
            if errors:
                write_lines(data_dir / "dimension_value_errors.txt",
                            (f"{code}\t{message}" for code, message in sorted(errors.items())))

        metadata = fetch_metadata(client, run_dir)
        extra = []
        if params["discover_from_metadata"] and metadata:
            listed = {r.get("IndicatorCode") for r in indicators}
            extra = [name for name in entity_set_names(metadata)
                     if name not in listed and name.lower() not in NON_INDICATOR_SETS]
            log.info("%d entity set(s) in $metadata are missing from the indicator list; added", len(extra))

        codes, listed = select_codes(params, indicators, extra)
        if not codes:
            raise ValueError(
                f"Nothing matches indicator filter '{params['indicator_filter']}' "
                f"and indicator codes '{params['indicator_codes']}'."
            )

        per_task = max(1, int(params["indicators_per_task"]))
        if math.ceil(len(codes) / per_task) > MAX_UNITS:
            per_task = math.ceil(len(codes) / MAX_UNITS)
        stems = file_stems(unique(listed + extra + codes))  # same file names whatever is selected
        names = {r.get("IndicatorCode"): r.get("IndicatorName") or "" for r in indicators}
        units = [{"unit": f"unit_{i + 1:04d}", "codes": codes[start:start + per_task]}
                 for i, start in enumerate(range(0, len(codes), per_task))]
        plan = {"units": units, "stems": {c: stems[c] for c in codes},
                "names": {c: names.get(c, "") for c in codes}}
        with atomic_text(data_dir / "units.json") as fh:
            json.dump(plan, fh, ensure_ascii=False, indent=1)

        print(f"{len(codes)} indicator(s) in {len(units)} unit(s) of up to {per_task}, "
              f"{PARALLEL_TASKS} at a time")
        # keep the XCom small: each task reads its codes from units.json
        return [{"unit": u["unit"], "indicators": len(u["codes"]), "first": u["codes"][0], "last": u["codes"][-1]}
                for u in units]

    @task(
        # several units in parallel; they all share one request budget
        max_active_tis_per_dag=PARALLEL_TASKS,
        execution_timeout=timedelta(hours=UNIT_TIME_LIMIT_HOURS),
    )
    def download_unit(unit: dict, run_info: dict, **context):
        """Download one unit of indicators. Retries skip what is already saved."""

        params = context["params"]
        run_dir = Path(run_info["run_dir"])
        key = unit["unit"]
        _setup_logging(run_dir, key)
        plan = _read_plan(run_dir)
        codes = next(u["codes"] for u in plan["units"] if u["unit"] == key)

        client = Client(params["api_base_url"], _limiter(params, run_dir))
        start_watchdog(client, STALL_MINUTES * 60)
        downloader = UnitDownloader(
            run_dir, key, client,
            fmt=params["data_format"],
            compress=bool(params["gzip_files"]),
            odata_filter=(params["odata_filter"] or "").strip() or None,
            threads=int(params["threads_per_task"]),
            stems=plan["stems"],
            previous_run=Path(run_info["previous_run"]) if run_info.get("previous_run") else None,
        )

        print(f"Downloading {key}: {len(codes)} indicator(s), {unit['first']} .. {unit['last']}")
        outcome = downloader.run(codes)
        counts = Counter(outcome.values())
        print(f"{key}: {dict(counts)}")

        failed = [code for code, status in outcome.items() if status == "error"]
        if failed:
            # fail so Airflow retries this unit; finished indicators are skipped on retry
            raise RuntimeError(f"{len(failed)} indicator(s) failed, will retry: {failed[:10]}")

        return {"unit": key, **counts}

    @task(trigger_rule="all_done", execution_timeout=timedelta(hours=2))
    def build_reports(finished, run_info: dict, **context):
        """Merge every unit's results into the reports, then do the final run-folder rotation."""

        params = context["params"]
        out = Path(run_info["run_dir"])
        data_dir = out / "_data"
        _setup_logging(out, "build_reports")
        csv.field_size_limit(2 ** 31 - 1)
        previous_run = Path(run_info["previous_run"]) if run_info.get("previous_run") else None

        plan = _read_plan(out)
        selected = [code for u in plan["units"] for code in u["codes"]]
        names = plan["names"]
        status = load_status(out)

        # one row per selected indicator, latest result across all units / retries
        report = []
        for code in selected:
            r = status.get(code) or {"status": "not attempted"}
            row = {field: r.get(field, "") for field in REPORT_FIELDS}
            row.update({"IndicatorCode": code, "IndicatorName": names.get(code, ""),
                        "files": ";".join(r.get("files", []))})
            report.append(row)
        write_csv(data_dir / "download_report.csv", report, REPORT_FIELDS, bom=True)

        saved = [c for c in selected if (status.get(c) or {}).get("status") == "ok"]
        not_found = [c for c in selected if (status.get(c) or {}).get("status") == "not_found"]
        failed = [c for c in selected if (status.get(c) or {}).get("status") == "error"]
        not_attempted = [c for c in selected if c not in status]
        write_lines(data_dir / "not_found.txt", not_found)
        write_lines(data_dir / "failed.txt", (f"{c}\t{status[c].get('error', '')}" for c in failed))

        # what changed since the previous run
        changes, change_counts = [], Counter()
        if previous_run:
            prev = load_status(previous_run)
            prev_names = _read_plan(previous_run)["names"]
            try:
                with open_text(out / "indicators.json") as fh:
                    listed_now = {r.get("IndicatorCode") for r in json.load(fh)}
            except (OSError, ValueError):
                listed_now = set()
            for code in selected:
                r = status.get(code) or {}
                before = prev.get(code) or {}
                if r.get("status") == "ok":
                    change_counts[r.get("change")] += 1
                    if r.get("change") in ("new", "changed"):
                        changes.append({"IndicatorCode": code, "IndicatorName": names.get(code, ""),
                                        "change": r["change"], "rows": r.get("rows", ""),
                                        "previous_rows": before.get("rows", ""),
                                        "files": ";".join(r.get("files", []))})
                elif r.get("status") == "not_found" and before.get("status") == "ok":
                    change_counts["gone"] += 1
                    changes.append({"IndicatorCode": code, "IndicatorName": names.get(code, ""),
                                    "change": "gone (now HTTP 404)", "rows": "",
                                    "previous_rows": before.get("rows", ""), "files": ""})
            for code, before in prev.items():
                if (before.get("status") == "ok" and listed_now and code not in listed_now
                        and code not in status):
                    change_counts["removed"] += 1
                    changes.append({"IndicatorCode": code, "IndicatorName": prev_names.get(code, ""),
                                    "change": "removed from WHO's indicator list", "rows": "",
                                    "previous_rows": before.get("rows", ""), "files": ""})
            write_csv(data_dir / "changes_vs_previous_run.csv", changes, CHANGE_FIELDS, bom=True)

        combined = None
        if params["build_combined_csv"]:
            combined, combined_rows = combine(out, selected, plan["stems"], params["data_format"],
                                              bool(params["gzip_files"]))
            log.info("%d rows -> %s", combined_rows, combined.name)

        base = out.parent
        rotate_run_folders(base, max(1, int(params["runs_to_keep"])), protect={out})

        rows = sum(int((status.get(c) or {}).get("rows") or 0) for c in saved)
        size = sum(int((status.get(c) or {}).get("bytes") or 0) for c in saved)
        linked = sum(1 for c in saved if status[c].get("linked_to_previous"))
        dim_errors = data_dir / "dimension_value_errors.txt"

        print("")
        print("=" * 70)
        print("WHO GHO DOWNLOAD COMPLETE")
        print("=" * 70)
        print(f"Output dir           : {out}")
        print(f"Indicators selected  : {len(selected)}")
        print(f"Saved                : {len(saved)}  ({rows:,} rows, {human_bytes(size)})")
        print(f"Not found (HTTP 404) : {len(not_found)}")
        print(f"Failed               : {len(failed)}" + (f"  -> {data_dir / 'failed.txt'}" if failed else ""))
        if not_attempted:
            print(f"Not attempted        : {len(not_attempted)}")
        if dim_errors.exists():
            print(f"Dimension errors     : {sum(1 for _ in open(dim_errors, encoding='utf-8'))}  -> {dim_errors}")
        if previous_run:
            print(f"Vs previous run      : new {change_counts['new']}, changed {change_counts['changed']}, "
                  f"unchanged {change_counts['unchanged']}, gone {change_counts['gone']}, "
                  f"removed from list {change_counts['removed']}")
            print(f"Hard-linked files    : {linked} indicator(s) reuse the previous run's copy")
            print(f"Changes report       : {data_dir / 'changes_vs_previous_run.csv'}")
        else:
            print("Vs previous run      : no previous run to compare with")
        print(f"Download report      : {data_dir / 'download_report.csv'}")
        if combined:
            print(f"Combined CSV         : {combined}")
        print(f"Run folders kept     : {[p.name for p in list_run_folders(base)]}")
        print("=" * 70)

        return {
            "output_directory": str(out),
            "indicators_saved": len(saved),
            "not_found": len(not_found),
            "failed": len(failed),
            "not_attempted": len(not_attempted),
            "rows": rows,
            "download_report": str(data_dir / "download_report.csv"),
        }

    run_info = prepare_run_folder()
    units = fetch_reference_data(run_info)
    finished = download_unit.partial(run_info=run_info).expand(unit=units)
    build_reports(finished, run_info)