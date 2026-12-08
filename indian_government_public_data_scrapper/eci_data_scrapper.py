"""
ECI Candidate Affidavit scraper - Airflow DAG (parallel, rate-limited)
======================================================================
Walks every dropdown on https://affidavit.eci.gov.in/candidate-affidavit
(Election -> Election Type -> State -> Phase -> Constituency), reads every
candidate card, opens every "View more" profile page and saves the profile
data (JSON + raw HTML), the candidate photo and every affidavit /
counter-affidavit PDF, plus CSV indexes.

How it stays fast without overloading ECI
-----------------------------------------
* The work is split into small UNITS (one election + type + state each) that
  run as parallel Airflow tasks (PARALLEL_TASKS at a time).
* All parallel tasks share ONE request budget per website ("Max Requests Per
  Second", default 1.5/s in total). The budget is enforced across processes
  with a lock file in the run folder, so adding parallel tasks never adds load.
* If ECI answers 429 / 503 / 403 ("too many requests" / "busy" / firewall
  block), EVERY task pauses together (global cool-down), then resumes slowly.
* Files from the previous run are reused (hard-linked, no extra disk space),
  so only new or changed files are downloaded again.
* Hard network timeouts, a stall watchdog and a per-task time limit mean a
  task can no longer hang for days: it fails and Airflow retries it, resuming
  where it stopped.

Tasks
-----
  prepare_run_folder  -> creates <target>/eci_affidavit_run_<YYYYMMDD>_<HHMMSS>_<unix>,
                         deletes run folders beyond "Runs To Keep"
  discover_units      -> reads the Election / Type / State dropdowns
  scrape_unit         -> one mapped task per election+type+state, PARALLEL_TASKS at a time
  build_csv_reports   -> merges everything into the CSV files + final rotation

Output layout (inside each run folder):

  _data/                     candidates_all.csv, verification_report.csv,
                             failed_downloads.txt, unavailable_on_site.txt,
                             units.json, logs/, state/, ratelimit/
  <Election>/<Type>/<State>/<Phase N>/<Constituency>/<Name>__nom<id>/
      profile.json  profile.html  photo.jpg  Affidavit_<id>.pdf ...

Requirements on the Airflow workers:  pip install requests beautifulsoup4
The shared rate limit uses a lock file, so all scrape tasks must run on the
same machine or share the target directory over a filesystem with locking.
"""

from __future__ import annotations

import base64
import csv
import hashlib
import json
import logging
import math
import os
import random
import re
import shutil
import threading
import time
from collections import Counter
from concurrent.futures import ThreadPoolExecutor, as_completed
from pathlib import Path
from urllib.parse import urlencode, urlparse

try:
    import fcntl  # Linux / macOS: cross-process file locks
except ImportError:  # pragma: no cover  (Windows: limiter works per process only)
    fcntl = None

try:
    import requests
    from requests.adapters import HTTPAdapter
    from urllib3.util.retry import Retry
    from bs4 import BeautifulSoup
except ImportError as _e:  # pragma: no cover
    raise ImportError("Missing packages on the Airflow worker. Run:  pip install requests beautifulsoup4") from _e


# ============================================================
# Tuning knobs that Airflow needs at parse time
# ============================================================

# How many scrape units run at the same time. More parallel tasks do NOT add
# load on ECI: they all share the "Max Requests Per Second" budget. They help
# because one task's slow PDF download no longer blocks the others.
PARALLEL_TASKS = 4

# A single unit (one election + type + state) is killed and retried if it
# runs longer than this. Retries resume where the unit stopped.
UNIT_TIME_LIMIT_HOURS = 12

# If no request succeeds for this long (outside deliberate cool-downs), the
# task is considered stuck and is restarted by Airflow.
STALL_MINUTES = 45

# Pause (seconds) applied to ALL tasks after each consecutive "slow down"
# answer from ECI (429 / 503 / 403).
COOLDOWNS = [30, 60, 120, 300, 600, 600]

# (connect, read) timeouts in seconds - no request can hang forever.
TIMEOUT_PAGE = (30, 120)
TIMEOUT_FILE = (30, 300)


BASE = "https://affidavit.eci.gov.in"
LIST_PAGE = BASE + "/candidate-affidavit"
UA = ("Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
      "(KHTML, like Gecko) Chrome/131.0 Safari/537.36")

log = logging.getLogger("eci")


# --------------------------------------------------------------------------- #
# helpers
# --------------------------------------------------------------------------- #
_BAD = re.compile(r'[<>:"/\\|?*\x00-\x1f]')
_RESERVED = {"CON", "PRN", "AUX", "NUL", *(f"COM{i}" for i in range(1, 10)),
             *(f"LPT{i}" for i in range(1, 10))}


def safe_name(text: str, maxlen: int = 80) -> str:
    """Make a string safe as a Windows/macOS/Linux folder or file name."""
    s = _BAD.sub("_", (text or "").strip())
    s = re.sub(r"\s+", " ", s).strip(" .")
    if not s:
        s = "_unknown"
    if s.upper() in _RESERVED:
        s = "_" + s
    return s[:maxlen].rstrip(" .")


def clean(text: str | None) -> str:
    return re.sub(r"\s+", " ", text or "").strip()


def parse_options(html: str) -> list[tuple[str, str]]:
    """Return (value, text) for every <option> with a non-empty value."""
    soup = BeautifulSoup(html, "html.parser")
    out = []
    for o in soup.find_all("option"):
        v = (o.get("value") or "").strip()
        if v:
            out.append((v, clean(o.get_text())))
    return out


def decode_direct_url(token: str) -> str | None:
    """Some pages store a plain base64-encoded file URL instead of an encrypted token."""
    if token.startswith("eyJ"):  # encrypted payload, must go through /affidavit-pdf-download/
        return None
    try:
        raw = base64.b64decode(token + "=" * (-len(token) % 4)).decode("utf-8", "strict")
    except Exception:
        return None
    return raw if raw.startswith("http") else None


def split_election_value(v: str) -> dict:
    """'34-AC-BYE-4-63' -> electionId, constType, ElectType, typeId, dbId."""
    p = v.strip().split("-")
    return {"electionId": p[0], "constType": p[1], "ElectType": p[2],
            "typeId": p[3] if len(p) > 3 else "", "dbId": p[4] if len(p) > 4 else ""}


# --------------------------------------------------------------------------- #
# parsing of listing + profile pages (pure functions, testable offline)
# --------------------------------------------------------------------------- #
def parse_listing(html: str) -> dict:
    """Parse one page of CandidateCustomFilter results."""
    soup = BeautifulSoup(html, "html.parser")
    cards = []
    for tr in soup.find_all("tr"):
        a = tr.find("a", href=re.compile(r"/show-profile/"))
        if not a:
            continue
        box = tr.find(class_="details-name") or tr
        h4 = box.find("h4")
        img = tr.find("img")
        card = {
            "name": clean(h4.get_text()) if h4 else "",
            "profile_url": a["href"].replace("http://", "https://", 1),
            "photo_url": img.get("src", "") if img else "",
        }
        for p in box.find_all("p"):
            strong = p.find("strong")
            if not strong:
                continue
            key = clean(strong.get_text()).rstrip(":").strip()
            val = clean(p.get_text())
            val = val[len(clean(strong.get_text())):].strip() if val.startswith(clean(strong.get_text())) else val
            if key:
                card[key.lower()] = val
        cards.append(card)

    total = None
    m = re.search(r"of\s*<span[^>]*>\s*([\d,]+)\s*</span>\s*results", html)
    if m:
        total = int(m.group(1).replace(",", ""))
    has_next = bool(soup.find("a", rel="next"))
    return {"cards": cards, "total": total, "has_next": has_next}


def parse_profile(html: str) -> dict:
    """Parse a show-profile page into sections, hidden ids and documents."""
    soup = BeautifulSoup(html, "html.parser")
    sections: dict[str, dict] = {}
    for label in soup.find_all("label"):
        key = clean(label.get_text()).rstrip(":").strip()
        val_el = label.find_next_sibling()
        if val_el is None and label.parent is not None:
            val_el = label.parent.find_next_sibling()
        val = clean(val_el.get_text(" ")) if val_el else ""
        hdr = label.find_previous("h3")
        sec = clean(hdr.get_text()) if hdr else "Details"
        d = sections.setdefault(sec, {})
        if key:
            if key in d and d[key] != val:
                d[key] = f"{d[key]} | {val}"
            else:
                d[key] = val
        elif val and d:
            # unlabeled continuation row (e.g. party name in Hindi)
            last = list(d)[-1]
            d[last] = f"{d[last]} | {val}"

    hidden = {}
    for inp in soup.find_all("input", type="hidden"):
        iid = inp.get("id") or inp.get("name")
        if iid and not iid.startswith("pdfUrl") and iid != "_token":
            hidden[iid] = inp.get("value", "")

    docs, seen_tokens = [], set()
    counter_ids = [b.get("data-counter-id") for b in soup.find_all(attrs={"data-counter-id": True})]
    for inp in soup.find_all("input", attrs={"name": "pdfUrl"}) + soup.find_all("input", id=re.compile(r"^pdfUrl")):
        token = inp.get("value", "")
        if not token or token in seen_tokens:
            continue
        seen_tokens.add(token)
        doc_id = (inp.get("id") or "")[len("pdfUrl"):]
        direct = decode_direct_url(token)
        kind = "Affidavit"
        if (doc_id and soup.find(attrs={"data-counter-id": doc_id})) or (direct and "counter" in direct.lower()):
            kind = "CounterAffidavit"
        if not doc_id and kind == "CounterAffidavit" and counter_ids:
            doc_id = counter_ids.pop(0) or ""
        holder = inp.find_parent(class_="info") or inp.parent
        h4 = holder.find("h4") if holder else None
        title = clean(h4.get_text()) if h4 else kind
        if "counter" in title.lower():
            kind = "CounterAffidavit"
        cnt = soup.find(id=f"updateCount{doc_id}") if doc_id else None
        uploaded = ""
        if holder:
            m = re.search(r"Uploaded On:\s*([^\n<]+?\d{2}:\d{2}:\d{2})", holder.get_text(" "))
            if m:
                uploaded = clean(m.group(1))
        docs.append({"doc_id": doc_id, "kind": kind, "title": title, "token": token,
                     "direct_url": direct or "",
                     "download_count": clean(cnt.get_text()) if cnt else "",
                     "uploaded_on": uploaded})
    used = set()
    for i, d in enumerate(docs, 1):
        stem = f"{d['kind']}_{d['doc_id'] or i}"
        while stem in used:
            stem += f"_{i}"
        used.add(stem)
        d["file"] = stem + ".pdf"

    # any other direct file links on the page
    extra = []
    for a in soup.find_all("a", href=True):
        if re.search(r"\.(pdf|jpe?g|png|docx?|xlsx?|zip)(\?|$)", a["href"], re.I):
            extra.append(a["href"])

    photo = ""
    prev = soup.find(id="imagePreview")
    if prev and prev.find("img"):
        photo = prev.find("img").get("src", "")

    return {"sections": sections, "hidden": hidden, "documents": docs,
            "other_files": sorted(set(extra)), "photo_url": photo}



def card_key(c: dict) -> str:
    return "|".join([c.get("name", ""), c.get("party", ""), c.get("constituency", ""),
                     c.get("status", ""), c.get("photo_url", "").lower()])


def flatten(rec: dict) -> dict:
    row = {k: rec.get(k, "") for k in ("election", "election_type", "state", "state_code", "phase",
                                       "constituency", "const_no")}
    row["_card_key"] = card_key(rec.get("listing", {}))
    for k, v in rec.get("listing", {}).items():
        if k != "profile_url":
            row[f"list_{k}"] = v
    for sec, kv in rec.get("sections", {}).items():
        for k, v in kv.items():
            row[f"{sec} :: {k}"] = v
    for k, v in rec.get("hidden", {}).items():
        row[f"id_{k}"] = v
    for i, d in enumerate(rec.get("documents", []), 1):
        for k in ("kind", "doc_id", "download_count", "uploaded_on", "file", "downloaded"):
            row[f"doc{i}_{k}"] = d.get(k, "")
    row["photo_url"] = rec.get("photo_url", "")
    row["folder"] = rec.get("folder", "")
    return row


def write_csv(path: Path, rows: list[dict], fields: list[str]):
    path.parent.mkdir(parents=True, exist_ok=True)
    with open(path, "w", newline="", encoding="utf-8-sig") as fh:  # utf-8-sig so Excel shows Hindi correctly
        w = csv.DictWriter(fh, fieldnames=fields, extrasaction="ignore")
        w.writeheader()
        w.writerows(rows)



AFFIDAVIT_HOST = urlparse(BASE).hostname


# --------------------------------------------------------------------------- #
# shared rate limiter (works across parallel Airflow task processes)
# --------------------------------------------------------------------------- #
class SharedRateLimiter:
    """One request budget per website, shared by every process that uses the
    same folder. Each call to wait() reserves the next free time slot under an
    exclusive file lock, then sleeps until that slot. cooldown() pushes every
    future slot for that website out, so all tasks pause together."""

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


class GaveUp(RuntimeError):
    pass


class SiteReturnedHtml(ValueError):
    """ECI answered a file download with an HTML page."""
    def __init__(self, page: bytes):
        super().__init__(f"ECI returned an HTML page instead of the file ({page[:40]!r})")
        self.page = page


# bytes some ECI files carry before the real '%PDF' header
_LEADING_JUNK = b" \t\r\n\x00\xef\xbb\xbf"


# --------------------------------------------------------------------------- #
# scraper
# --------------------------------------------------------------------------- #
class Scraper:
    def __init__(self, out: Path, workers: int, pdf: bool, photos: bool,
                 limiter: SharedRateLimiter, unit_key: str | None = None,
                 previous_run: Path | None = None):
        self.out = out
        self.data_dir = out / "_data"
        self.state_dir = self.data_dir / "state" / "units" / unit_key if unit_key else self.data_dir / "state"
        self.state_dir.mkdir(parents=True, exist_ok=True)
        self.workers = max(1, workers)
        self.pdf = pdf
        self.photos = photos
        self.limiter = limiter
        self.previous_run = previous_run if previous_run and previous_run.is_dir() else None
        self.token = ""
        self.first_page_html = ""
        self._lock = threading.Lock()
        self._tls = threading.local()
        self.done_file = self.state_dir / "done.txt"
        self.done = set(self.done_file.read_text("utf-8").split("\n")) if self.done_file.exists() else set()
        self.rows_file = self.state_dir / "rows.jsonl"
        self.verify_file = self.state_dir / "verification.csv"
        self._seen_noms = None
        self.target_failed = False
        self.verify_rows: list[dict] = []
        self.last_progress = time.time()
        self.reused_files = 0
        self.main = self._new_session()
        self.refresh_token()

    # ---- http ------------------------------------------------------------- #
    def _new_session(self) -> requests.Session:
        s = requests.Session()
        s.headers.update({"User-Agent": UA, "Referer": LIST_PAGE,
                          "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
                          "Accept-Language": "en-IN,en;q=0.9"})
        # only low-level connection retries here; "slow down" answers are handled
        # by _request so that every retry also goes through the shared budget
        retry = Retry(total=3, connect=3, read=2, status=0, backoff_factor=2,
                      respect_retry_after_header=False, allowed_methods=frozenset({"GET", "POST"}))
        s.mount("https://", HTTPAdapter(max_retries=retry, pool_maxsize=max(4, self.workers * 2)))
        return s

    @property
    def sess(self) -> requests.Session:
        if threading.current_thread() is threading.main_thread():
            return self.main
        s = getattr(self._tls, "s", None)
        if s is None:
            s = self._new_session()
            s.cookies.update(self.main.cookies)
            self._tls.s = s
        return s

    def reset_session(self):
        with self._lock:
            self.main = self._new_session()
            self._tls = threading.local()
        try:
            self.refresh_token()
        except Exception as e:
            log.warning("Could not refresh session yet: %s", e)

    def _request(self, method: str, url: str, *, data: dict | None = None, stream=False,
                 timeout=TIMEOUT_PAGE, max_attempts=len(COOLDOWNS), main=False,
                 reset_on_403=True) -> requests.Response:
        """Every HTTP request goes through here: shared budget, global cool-down
        on 'slow down' answers, hard timeouts."""
        host = urlparse(url).hostname
        last = None
        for attempt in range(max_attempts):
            self.limiter.wait(host)
            s = self.main if main else self.sess
            headers = {"X-Requested-With": "XMLHttpRequest"} if method == "POST" else None
            if data is not None and "_token" in data:
                data["_token"] = self.token
            try:
                r = s.request(method, url, data=data, headers=headers, timeout=timeout, stream=stream)
            except (requests.ConnectionError, requests.Timeout,
                    requests.exceptions.ChunkedEncodingError, requests.exceptions.RetryError) as e:
                last = e
                wait = COOLDOWNS[min(attempt, len(COOLDOWNS) - 1)]
                log.warning("Network problem with %s (%s). Waiting %ds...", host, type(e).__name__, wait)
                time.sleep(wait)
                continue

            slow_down = r.status_code in (429, 503) or (r.status_code == 403 and host == AFFIDAVIT_HOST)
            if slow_down:
                retry_after = r.headers.get("Retry-After", "")
                wait = COOLDOWNS[min(attempt, len(COOLDOWNS) - 1)]
                if retry_after.isdigit():
                    wait = max(wait, min(int(retry_after), 900))
                r.close()
                # pause EVERY parallel task for this website, not just this one
                self.limiter.cooldown(host, wait)
                self.last_progress = time.time() + wait
                log.warning("ECI answered %s for %s - all tasks pause %ds", r.status_code, host, wait)
                if r.status_code == 403 and reset_on_403:
                    self.reset_session()
                last = requests.HTTPError(f"{r.status_code} from {host}", response=r)
                continue

            if r.status_code == 419 and method == "POST":  # CSRF token expired
                r.close()
                self.refresh_token()
                continue

            self.last_progress = time.time()
            return r
        raise GaveUp(f"Gave up on {url[:120]} after {max_attempts} attempts: {last}")

    def refresh_token(self):
        r = self._request("GET", LIST_PAGE, main=True, reset_on_403=False)
        r.raise_for_status()
        m = re.search(r'name="csrf-token"\s+content="([^"]+)"', r.text)
        if not m:
            raise RuntimeError("Could not find CSRF token on the listing page")
        self.token = m.group(1)
        self.first_page_html = r.text

    def get(self, url):
        r = self._request("GET", url)
        r.raise_for_status()
        return r

    def post(self, path, data):
        r = self._request("POST", BASE + path, data={"_token": self.token, **data}, main=True)
        r.raise_for_status()
        return r.text

    # ---- dropdowns -------------------------------------------------------- #
    def elections(self):
        soup = BeautifulSoup(self.first_page_html, "html.parser")
        sel = soup.find("select", id="electionType")
        return [(o["value"].strip(), clean(o.get_text())) for o in sel.find_all("option") if o.get("value")]

    def election_types(self, election_value):
        return parse_options(self.post("/getAllElection", {"electionType": election_value}))

    def states(self, t):
        return parse_options(self.post("/getElectionState", {k: t[k] for k in ("electionId", "constType", "dbId", "ElectType")}))

    def phases(self, t, st):
        return parse_options(self.post("/getElectionPhase", {**{k: t[k] for k in ("electionId", "constType", "dbId", "ElectType")}, "st_code": st}))

    def constituencies(self, t, st, phase):
        return parse_options(self.post("/allConstListPhs", {**{k: t[k] for k in ("electionId", "constType", "dbId", "ElectType")},
                                                           "st_code": st, "phaseid": phase}))

    # ---- listing ---------------------------------------------------------- #
    def list_candidates(self, params: dict) -> tuple[list[dict], int | None]:
        cards, total, page, pages = [], None, 1, None
        while page < 5000:
            url = BASE + "/CandidateCustomFilter?" + urlencode({**params, "page": page})
            res = parse_listing(self.get(url).text)
            if total is None and res["total"] is not None:
                total = res["total"]
                pages = max(1, math.ceil(total / (len(res["cards"]) or 10)))
            cards.extend(res["cards"])
            if not res["cards"]:
                break
            if pages is not None:
                if page >= pages:
                    break
            elif not res["has_next"]:
                break
            page += 1
        if total is None:
            total = len(cards)
        return cards, total

    # ---- candidate -------------------------------------------------------- #
    def save_candidate(self, card: dict, ctx: dict, folder: Path) -> dict | None:
        html = self.get(card["profile_url"]).text
        prof = parse_profile(html)
        nom = prof["hidden"].get("nomidHidden") or hashlib.md5(card_key(card).encode()).hexdigest()[:8]
        if self._seen_noms is not None:
            with self._lock:
                if nom in self._seen_noms:
                    return None  # same nomination listed twice
                self._seen_noms.add(nom)
        cdir = folder / safe_name(f"{card.get('name') or 'candidate'}__nom{nom}", 100)
        cdir.mkdir(parents=True, exist_ok=True)
        (cdir / "profile.html").write_text(html, "utf-8")

        photo = prof["photo_url"] or card.get("photo_url")
        if self.photos and photo:
            ext = os.path.splitext(photo.split("?")[0])[1].lower() or ".jpg"
            self.download(photo, cdir / f"photo{ext}", expect=None)

        for d in prof["documents"]:
            target = cdir / d["file"]
            if self.pdf and d["token"]:
                url = d["direct_url"] or f"{BASE}/affidavit-pdf-download/{d['token']}"
                d["downloaded"] = bool(self.download(url, target, expect=b"%PDF"))
        for i, u in enumerate(prof["other_files"]):
            name = safe_name(f"file{i+1}_" + os.path.basename(u.split("?")[0]), 120)
            self.download(u if u.startswith("http") else BASE + u, cdir / name, expect=None)

        record = {**ctx, "listing": dict(card), **prof, "folder": str(cdir.relative_to(self.out))}
        for d in record["documents"]:
            d.pop("token", None)
        (cdir / "profile.json").write_text(json.dumps(record, ensure_ascii=False, indent=2), "utf-8")
        return flatten(record)

    def _reuse_from_previous_run(self, target: Path, expect: bytes | None) -> bool:
        """Hard-link (or copy) the same file from the previous run instead of downloading it."""
        if not self.previous_run:
            return False
        src = self.previous_run / target.relative_to(self.out)
        try:
            if not src.is_file() or src.stat().st_size == 0:
                return False
            if expect:
                with open(src, "rb") as fh:
                    if not fh.read(len(expect)).startswith(expect):
                        return False
            try:
                os.link(src, target)          # no extra disk space, survives rotation of the old run
            except OSError:
                shutil.copy2(src, target)
            with self._lock:
                self.reused_files += 1
            return True
        except OSError:
            return False

    def download(self, url: str, target: Path, expect: bytes | None) -> Path | None:
        if target.exists() and target.stat().st_size > 0:
            return target
        if self._reuse_from_previous_run(target, expect):
            return target
        part = target.with_suffix(target.suffix + ".part")
        err = None
        html_answers = 0
        for attempt in range(3):
            try:
                with self._request("GET", url, stream=True, timeout=TIMEOUT_FILE) as r:
                    if r.status_code in (404, 410):
                        # missing on ECI's own server (the site's Download button fails too)
                        self._record_unavailable(target, url, str(r.status_code))
                        return None
                    r.raise_for_status()
                    expected_len = int(r.headers.get("Content-Length") or 0)
                    received = 0
                    head, started = b"", False
                    with open(part, "wb") as fh:
                        for chunk in r.iter_content(1 << 16):
                            received += len(chunk)
                            self.last_progress = time.time()
                            if not started:
                                head += chunk
                                if expect and len(head.lstrip(_LEADING_JUNK)) < len(expect) and len(head) < 4096:
                                    continue  # need a few more bytes to judge the file
                                chunk = self._check_head(head, expect)
                                started = True
                            fh.write(chunk)
                        if not started:                      # very short body
                            if not head:
                                raise IOError("empty response")
                            fh.write(self._check_head(head, expect))
                    if expected_len and received < expected_len:
                        raise IOError(f"incomplete: {received}/{expected_len} bytes")
                os.replace(part, target)
                return target
            except SiteReturnedHtml as e:
                # ECI sent an HTML page instead of the file. Happens for affidavits that
                # are missing on ECI's server; ask once more in case it was a hiccup.
                err = e
                html_answers += 1
                if html_answers >= 2:
                    try:
                        part.unlink(missing_ok=True)
                        target.with_suffix(".site_error.html").write_bytes(e.page)
                    except OSError:
                        pass
                    self._record_unavailable(target, url, "html_page_instead_of_pdf")
                    return None
            except GaveUp as e:
                err = e
                break
            except Exception as e:
                err = e
            try:
                part.unlink(missing_ok=True)
            except OSError:
                pass
            time.sleep(15 * (attempt + 1))
        try:
            part.unlink(missing_ok=True)
        except OSError:
            pass
        log.warning("Download failed %s -> %s: %s", url[:120], target.name, str(err)[:200])
        self._mark_failed()
        with self._lock, open(self.data_dir / "failed_downloads.txt", "a", encoding="utf-8") as fh:
            fh.write(f"{target}\t{url}\t{err}\n")
        return None

    @staticmethod
    def _check_head(head: bytes, expect: bytes | None) -> bytes:
        """Validate the first bytes of a download and return what to write.
        Some ECI PDFs start with blank lines before '%PDF' - those are kept
        (the blank lines are dropped). An HTML page is reported separately."""
        if not expect:
            return head
        body = head.lstrip(_LEADING_JUNK)
        if body.startswith(expect):
            return body
        if body[:1] == b"<" or body[:15].lower().startswith((b"<!doctype", b"<html", b"<style")):
            raise SiteReturnedHtml(body)
        raise ValueError(f"not a {expect!r} file (got {body[:20]!r})")

    def _record_unavailable(self, target: Path, url: str, reason: str):
        log.warning("Not available on the ECI site (%s): %s", reason, target)
        with self._lock, open(self.data_dir / "unavailable_on_site.txt", "a", encoding="utf-8") as fh:
            fh.write(f"{target}\t{url}\t{reason}\n")

    def _mark_failed(self):
        with self._lock:
            self.target_failed = True

    # ---- stall watchdog ---------------------------------------------------- #
    def start_watchdog(self, stall_seconds: int):
        """If nothing succeeds for `stall_seconds` (deliberate cool-downs excluded),
        exit the task process so Airflow marks it failed and retries it."""
        def watch():
            while True:
                time.sleep(60)
                idle = time.time() - self.last_progress
                if idle > stall_seconds and self.limiter.cooldown_remaining(AFFIDAVIT_HOST) == 0:
                    log.error("No progress for %d min - task looks stuck, exiting so Airflow retries it.",
                              idle // 60)
                    for h in log.handlers:
                        try:
                            h.flush()
                        except Exception:
                            pass
                    os._exit(3)
        threading.Thread(target=watch, daemon=True, name="stall-watchdog").start()

    # ---- one unit = election + type + state -------------------------------- #
    def run_unit(self, unit: dict, list_only: bool = False):
        ev, ename = unit["election_value"], unit["election_name"]
        tv, tname = unit["type_value"], unit["type_name"]
        sv, sname = unit["state_value"], unit["state_name"]
        t = split_election_value(tv)
        t_label = f"{t['constType']}-{t['ElectType']}"
        log.info("=== %s / %s / %s", ename, tname, sname)

        phases = self.phases(t, sv) or [("", "")]
        unit_catalog = {**unit, "phases": []}
        for pv, pname in phases:
            consts = self.constituencies(t, sv, pv) if pv else []
            unit_catalog["phases"].append({"value": pv, "name": pname,
                                           "constituencies": [{"value": c, "name": n} for c, n in consts]})
            if list_only:
                continue
            base_params = {"electionType": ev, "election": tv, "states": sv}
            if pv:
                base_params["phase"] = pv
            ctx_base = {"election": ename, "election_type": tname, "state": sname, "state_code": sv, "phase": pv}
            for cv, cname in (consts or [("", "_all")]):
                params = {**base_params, **({"constId": cv} if cv else {})}
                folder = (self.out / safe_name(ename) / safe_name(t_label) / safe_name(sname) /
                          (safe_name(f"Phase {pv}") if pv else "Phase _none") / safe_name(cname))
                try:
                    self.process_target(params, {**ctx_base, "constituency": cname, "const_no": cv}, folder)
                except Exception as e:
                    log.error("  %s: failed (%s) - will be retried", cname, e)
                    self._seen_noms = None
                    self.target_failed = True
        (self.state_dir / "catalog.json").write_text(json.dumps(unit_catalog, ensure_ascii=False, indent=2), "utf-8")
        if not list_only:
            self.verify_state(ev, tv, sv, ename, tname, sname, t_label)
        self.write_verification()
        return unit_catalog

    def unit_incomplete(self) -> list[str]:
        """Constituencies of this unit that are still incomplete (retried on the next attempt)."""
        bad = []
        if self.verify_file.exists():
            latest = {}
            with open(self.verify_file, encoding="utf-8-sig") as fh:
                for r in csv.DictReader(fh):
                    latest[(r["phase"], r["constituency"])] = r["ok"] == "True"
            bad = [c for (p, c), ok in latest.items() if not ok]
        return bad

    def process_target(self, params, ctx, folder):
        key = json.dumps(params, sort_keys=True)
        if key in self.done:
            return
        self.target_failed = False
        self._seen_noms = set()
        total = None
        for rnd in range(3):
            cards, total = self.list_candidates(params)
            before = len(self._seen_noms)
            self.save_cards(cards, ctx, folder)
            got = len(self._seen_noms)
            log.info("  %s / %s / %s: %d nominations saved (site says %s)%s", ctx["state"], ctx["phase"] or "-",
                     ctx["constituency"], got, total, f" [round {rnd+1}]" if rnd else "")
            if total is None or got >= total or got == before:
                break
        got = len(self._seen_noms)
        self._seen_noms = None
        if got < (total or 0):
            self.target_failed = True
        self.verify_rows.append({**{k: ctx[k] for k in ("election", "election_type", "state", "phase", "constituency")},
                                 "site_total": total, "collected": got, "ok": not self.target_failed})
        if self.target_failed:
            log.warning("  %s: incomplete, will be retried", ctx["constituency"])
            return
        with self._lock:
            self.done.add(key)
            with open(self.done_file, "a", encoding="utf-8") as fh:
                fh.write(key + "\n")

    def save_cards(self, cards, ctx, folder):
        rows = []
        with ThreadPoolExecutor(max_workers=self.workers) as ex:
            futs = {ex.submit(self.save_candidate, c, ctx, folder): c for c in cards}
            for f in as_completed(futs):
                try:
                    r = f.result()
                    if r is not None:
                        rows.append(r)
                except Exception as e:
                    self._mark_failed()
                    log.error("Candidate failed %s: %s", futs[f].get("name"), e)
                    with self._lock, open(self.data_dir / "failed_candidates.txt", "a", encoding="utf-8") as fh:
                        fh.write(json.dumps({**ctx, "card": futs[f], "error": str(e)}, ensure_ascii=False) + "\n")
        with self._lock, open(self.rows_file, "a", encoding="utf-8") as fh:
            for r in rows:
                fh.write(json.dumps(r, ensure_ascii=False) + "\n")

    def verify_state(self, ev, tv, sv, ename, tname, sname, t_label):
        """Safety net: list the whole state without phase/constituency filters and
        pick up any candidate the constituency-level pass did not see."""
        key = json.dumps({"verify": [ev, tv, sv]})
        if key in self.done:
            return
        self.target_failed = False
        cards, total = self.list_candidates({"electionType": ev, "election": tv, "states": sv})
        have, seen_f = Counter(), set()
        if self.rows_file.exists():
            with open(self.rows_file, encoding="utf-8") as fh:
                for line in fh:
                    r = json.loads(line)
                    if r.get("folder") not in seen_f:
                        seen_f.add(r.get("folder"))
                        have[r.get("_card_key")] += 1
        short = Counter(card_key(c) for c in cards) - have
        missing = []
        for c in cards:
            k = card_key(c)
            if short[k] > 0:
                missing.append(c)
                short[k] -= 1
        if missing:
            log.info("  state check %s: %d candidate(s) not reached via constituency filters; saving them", sname, len(missing))
            for c in missing:
                cname = c.get("constituency") or "_unassigned"
                folder = self.out / safe_name(ename) / safe_name(t_label) / safe_name(sname) / "_found_by_state_check" / safe_name(cname)
                self.save_cards([c], {"election": ename, "election_type": tname, "state": sname, "state_code": sv,
                                      "phase": "", "constituency": cname, "const_no": ""}, folder)
        collected = sum(have.values()) + len(missing)
        ok = collected >= (total or 0) and not self.target_failed
        self.verify_rows.append({"election": ename, "election_type": tname, "state": sname, "phase": "ALL",
                                 "constituency": "ALL (state total)", "site_total": total,
                                 "collected": collected, "ok": ok})
        if not ok:
            return
        with self._lock:
            self.done.add(key)
            with open(self.done_file, "a", encoding="utf-8") as fh:
                fh.write(key + "\n")

    def write_verification(self):
        if self.verify_rows:
            new = not self.verify_file.exists()
            with open(self.verify_file, "a", newline="", encoding="utf-8-sig") as fh:
                w = csv.DictWriter(fh, fieldnames=list(self.verify_rows[0]))
                if new:
                    w.writeheader()
                w.writerows(self.verify_rows)
            self.verify_rows = []


# ============================================================
# DAG
# ============================================================

from airflow import DAG
from airflow.decorators import task
from airflow.models.param import Param

from datetime import datetime, timedelta


RUN_PREFIX = "eci_affidavit_run"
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


def rotate_run_folders(base: Path, keep: int, protect: set[Path]) -> list[Path]:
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


def _setup_logging(out: Path, name: str = "scrape"):
    """Scraper log goes to the Airflow task log AND to _data/logs/<name>.log."""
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


def _unit_key(unit: dict) -> str:
    return safe_name(f"{unit['election_value']}__{unit['type_value']}__{unit['state_value']}", 120)


with DAG(
    dag_id="eci_candidate_affidavit_scraper",

    start_date=datetime(2026, 1, 1),

    schedule=None,

    catchup=False,

    max_active_runs=1,

    default_args={
        # a failed unit is retried later and resumes where it stopped
        "retries": 3,
        "retry_delay": timedelta(minutes=10),
    },

    tags=[
        "eci",
        "elections",
        "affidavits",
        "scraper",
    ],

    params={

        "target_directory": Param(
            default="/DATA/Media/programs_and_routines/eci_affidavit/outbound",
            type="string",
            title="Target Directory Location",
            description=(
                "Base folder. Every DAG run gets its own sub-folder named "
                "eci_affidavit_run_<YYYYMMDD>_<HHMMSS>_<unix timestamp>."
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

        "election_filter": Param(
            default=None,
            type=["null", "string"],
            title="Election Filter",
            description=(
                "Only scrape elections whose name contains this text "
                "(e.g. '2024' or 'SEP-OCT-2026'). Leave empty for ALL elections."
            ),
        ),

        "state_filter": Param(
            default=None,
            type=["null", "string"],
            title="State Filter",
            description="Only scrape states whose name contains this text. Leave empty for ALL states.",
        ),

        "download_pdfs": Param(
            default=True,
            type="boolean",
            title="Download Affidavit PDFs",
            description="Download every affidavit / counter-affidavit PDF.",
        ),

        "download_photos": Param(
            default=True,
            type="boolean",
            title="Download Candidate Photos",
            description="Download every candidate photo.",
        ),

        "reuse_previous_run": Param(
            default=True,
            type="boolean",
            title="Reuse Files From Previous Run",
            description=(
                "Hard-link photos/PDFs that the previous run already downloaded instead of "
                "downloading them again. Much faster and far fewer requests to ECI."
            ),
        ),

        "max_requests_per_second": Param(
            default=1.5,
            type="number",
            minimum=0.1,
            maximum=5,
            title="Max Requests Per Second",
            description=(
                "TOTAL requests per second to each ECI website, shared by all parallel tasks. "
                "This is the load ECI sees. Lower it if you see 'all tasks pause' warnings often."
            ),
        ),

        "threads_per_task": Param(
            default=2,
            type="integer",
            minimum=1,
            maximum=4,
            title="Threads Per Task",
            description=(
                "Candidates fetched at once inside each parallel task. Does not raise the load on "
                "ECI (the shared budget above caps it); it only keeps slow downloads from blocking."
            ),
        ),
    },
) as dag:

    @task
    def prepare_run_folder(**context):
        """Create this run's folder, remember the previous run (for file reuse)
        and delete run folders beyond `runs_to_keep`."""

        params = context["params"]
        base = Path(params["target_directory"]).expanduser()
        keep = max(1, int(params["runs_to_keep"]))

        if not str(base).strip() or base == Path(base.anchor):
            raise ValueError(f"Refusing to use '{base}' as the target directory.")

        base.mkdir(parents=True, exist_ok=True)

        existing = list_run_folders(base)
        previous_run = existing[-1] if existing else None

        # Folder name: only A-Z a-z 0-9 _   e.g. eci_affidavit_run_20261202_110600_1795930560
        now = datetime.now()
        unix_ts = int(now.timestamp())
        run_dir = base / f"{RUN_PREFIX}_{now.strftime('%Y%m%d_%H%M%S')}_{unix_ts}"
        while run_dir.exists():
            unix_ts += 1
            run_dir = base / f"{RUN_PREFIX}_{now.strftime('%Y%m%d_%H%M%S')}_{unix_ts}"
        run_dir.mkdir()
        print(f"Run folder      : {run_dir}")
        print(f"Previous run    : {previous_run or '-'}")

        # The previous run is protected until this run finishes (its files are reused);
        # build_csv_reports does the final rotation.
        rotate_run_folders(base, keep, protect={run_dir, previous_run})

        print(f"Run folders now : {[p.name for p in list_run_folders(base)]}")

        return {
            "run_dir": str(run_dir),
            "previous_run": str(previous_run) if (previous_run and params["reuse_previous_run"]) else None,
        }

    @task
    def discover_units(run_info: dict, **context):
        """Read the Election / Type / State dropdowns and return one unit per
        election + type + state."""

        params = context["params"]
        run_dir = Path(run_info["run_dir"])
        _setup_logging(run_dir, "discover")
        scraper = Scraper(run_dir, workers=1, pdf=False, photos=False,
                          limiter=_limiter(params, run_dir), unit_key="_discover")

        e_filter = (params["election_filter"] or "").strip().lower()
        s_filter = (params["state_filter"] or "").strip().lower()

        units = []
        for ev, ename in scraper.elections():
            if e_filter and e_filter not in ename.lower():
                continue
            for tv, tname in scraper.election_types(ev):
                t = split_election_value(tv)
                for sv, sname in scraper.states(t):
                    if s_filter and s_filter not in sname.lower():
                        continue
                    units.append({
                        "election_value": ev, "election_name": ename,
                        "type_value": tv, "type_name": tname,
                        "state_value": sv, "state_name": sname,
                    })

        if not units:
            raise ValueError(
                f"Nothing matches election filter '{params['election_filter']}' "
                f"and state filter '{params['state_filter']}'."
            )

        (run_dir / "_data" / "units.json").write_text(json.dumps(units, ensure_ascii=False, indent=2), "utf-8")
        print(f"{len(units)} unit(s) to scrape, {PARALLEL_TASKS} at a time:")
        for u in units:
            print(f"  {u['election_name']} / {u['type_name']} / {u['state_name']}")

        return units

    @task(
        # several units in parallel; they all share one request budget per website
        max_active_tis_per_dag=PARALLEL_TASKS,
        execution_timeout=timedelta(hours=UNIT_TIME_LIMIT_HOURS),
    )
    def scrape_unit(unit: dict, run_info: dict, **context):
        """Scrape one election + type + state. Retries resume where it stopped."""

        params = context["params"]
        run_dir = Path(run_info["run_dir"])
        key = _unit_key(unit)
        _setup_logging(run_dir, key)

        scraper = Scraper(
            run_dir,
            workers=int(params["threads_per_task"]),
            pdf=bool(params["download_pdfs"]),
            photos=bool(params["download_photos"]),
            limiter=_limiter(params, run_dir),
            unit_key=key,
            previous_run=Path(run_info["previous_run"]) if run_info.get("previous_run") else None,
        )
        scraper.start_watchdog(STALL_MINUTES * 60)

        print(f"Scraping: {unit['election_name']} / {unit['type_name']} / {unit['state_name']}")
        scraper.run_unit(unit)

        print(f"Files reused from previous run: {scraper.reused_files}")
        incomplete = scraper.unit_incomplete()
        if incomplete:
            # fail so Airflow retries this unit; finished parts are skipped on retry
            raise RuntimeError(f"{len(incomplete)} incomplete part(s), will retry: {incomplete[:10]}")

        return key

    @task(trigger_rule="all_done")
    def build_csv_reports(finished, run_info: dict, **context):
        """Merge every unit into the CSV files, then do the final run-folder rotation."""

        params = context["params"]
        out = Path(run_info["run_dir"])
        data_dir = out / "_data"
        _setup_logging(out, "build_csv_reports")

        # rows: latest row per candidate folder across all units
        by_folder = {}
        for rows_file in sorted((data_dir / "state" / "units").glob("*/rows.jsonl")):
            with open(rows_file, encoding="utf-8") as fh:
                for line in fh:
                    if line.strip():
                        r = json.loads(line)
                        by_folder[r.get("folder") or id(r)] = r
        rows = list(by_folder.values())

        if rows:
            fields = []
            for r in rows:
                for k in r:
                    if k not in fields:
                        fields.append(k)
            write_csv(data_dir / "candidates_all.csv", rows, fields)
            by_e: dict[str, list] = {}
            for r in rows:
                by_e.setdefault(r.get("election", "_"), []).append(r)
            for e, rs in by_e.items():
                write_csv(out / safe_name(e) / "candidates.csv", rs, fields)

        # verification: latest result per constituency across all units / retries
        latest, vfields = {}, None
        for vf in sorted((data_dir / "state" / "units").glob("*/verification.csv")):
            with open(vf, encoding="utf-8-sig") as fh:
                rd = csv.DictReader(fh)
                vfields = vfields or rd.fieldnames
                for r in rd:
                    latest[(r["election"], r["election_type"], r["state"], r["phase"], r["constituency"])] = r
        not_ok = [r for r in latest.values() if r["ok"] != "True"]
        if latest:
            write_csv(data_dir / "verification_report.csv", list(latest.values()), vfields)

        base = out.parent
        rotate_run_folders(base, max(1, int(params["runs_to_keep"])), protect={out})

        unavailable = data_dir / "unavailable_on_site.txt"
        failed = data_dir / "failed_downloads.txt"

        print("")
        print("=" * 70)
        print("ECI AFFIDAVIT SCRAPE COMPLETE")
        print("=" * 70)
        print(f"Output dir          : {out}")
        print(f"Candidates          : {len(rows)}")
        print(f"All candidates CSV  : {data_dir / 'candidates_all.csv'}")
        print(f"Verification report : {data_dir / 'verification_report.csv'}")
        print(f"Incomplete parts    : {len(not_ok)}")
        if unavailable.exists():
            print(f"Missing on ECI site : {sum(1 for _ in open(unavailable, encoding='utf-8'))} file(s)")
        if failed.exists():
            print(f"Failed downloads    : see {failed}")
        print(f"Run folders kept    : {[p.name for p in list_run_folders(base)]}")
        print("=" * 70)

        return {
            "output_directory": str(out),
            "candidates": len(rows),
            "incomplete_parts": len(not_ok),
            "candidates_csv": str(data_dir / "candidates_all.csv"),
            "verification_report": str(data_dir / "verification_report.csv"),
        }

    run_info = prepare_run_folder()
    units = discover_units(run_info)
    finished = scrape_unit.partial(run_info=run_info).expand(unit=units)
    build_csv_reports(finished, run_info)