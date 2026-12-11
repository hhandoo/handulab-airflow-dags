"""
ECI Candidate Affidavit PROCESSOR - Airflow DAG
================================================
Turns the newest run folder written by the `eci_candidate_affidavit_scraper`
DAG into analysis-ready Parquet tables, using CPU only (no GPU needed).

What it does
------------
* Parses every candidate's profile (profile.json, or profile.html as a fallback)
  into typed columns: names (English + local script), party, status, age,
  gender, address, constituency, election, ids, dates ...
* Reads photo metadata (size, dimensions, checksum).
* Extracts the text of every affidavit / counter-affidavit PDF:
    - pages that already contain real text are read directly (fast);
    - scanned pages, and pages whose text is garbage from old non-Unicode
      Hindi fonts (Kruti Dev etc.), are OCR'd with Tesseract on the CPU,
      using the state's language (Tamil for Tamil Nadu, Hindi for UP, ...).
* Pulls best-effort snippets out of the affidavit text (education,
  profession, criminal cases, assets, liabilities).
* Writes everything as Parquet + a README data dictionary + summary.json.

Speed on a CPU-only server
--------------------------
* Candidates are split into batches that run as parallel Airflow tasks
  (PARALLEL_TASKS at a time), each running OCR_THREADS_PER_TASK Tesseract
  processes, so all CPU cores are used.
* OCR results are cached by the PDF's content (SHA-1) in `cache_directory`.
  Affidavits of past elections never change, so they are OCR'd ONCE; later
  runs only OCR new or changed PDFs.

Tasks
-----
  prepare         -> checks the tools, picks the run folder, creates <run>/_processed
  plan_batches    -> lists candidate folders and splits them into batches
  process_batch   -> one mapped task per batch, PARALLEL_TASKS at a time
  merge_outputs   -> combines the batches into the final Parquet files

Output (inside the run folder, and linked as <scraper dir>/latest_processed):

  _processed/
    candidates.parquet         one row per nomination
    documents.parquet          one row per affidavit / counter-affidavit PDF
    affidavit_fields.parquet   best-effort snippets found in the affidavit text
    document_pages/            one row per PDF page with its text (Parquet dataset)
    quality/                   verification, unavailable files, failed downloads, errors
    summary.json   README.md

Install on the Airflow machine (Debian/Ubuntu):
  pip install pyarrow pymupdf beautifulsoup4 pillow
  sudo apt install tesseract-ocr tesseract-ocr-hin tesseract-ocr-tam tesseract-ocr-tel \\
       tesseract-ocr-kan tesseract-ocr-mal tesseract-ocr-mar tesseract-ocr-guj \\
       tesseract-ocr-ben tesseract-ocr-ori tesseract-ocr-pan tesseract-ocr-urd \\
       tesseract-ocr-asm tesseract-ocr-nep
"""

from __future__ import annotations

import csv
import gzip
import hashlib
import json
import logging
import math
import os
import re
import shutil
import subprocess
import tempfile
import time
from collections import Counter, deque
from concurrent.futures import ThreadPoolExecutor
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

# Heavy libraries (pyarrow, PyMuPDF, BeautifulSoup, Pillow) are imported inside
# the tasks, so the DAG still loads quickly and a missing package produces a
# clear message in the first task instead of a DAG import error.


# ============================================================
# Tuning knobs that Airflow needs at parse time
# ============================================================

# Tesseract processes per batch task. Each one keeps one CPU core busy.
OCR_THREADS_PER_TASK = 2

# Batch tasks running at the same time. Default: use every core.
# Lower it if the server must stay responsive while this runs.
PARALLEL_TASKS = max(1, (os.cpu_count() or 2) // OCR_THREADS_PER_TASK)

# A batch is stopped and retried if it runs longer than this.
BATCH_TIME_LIMIT_HOURS = 8

# Airflow's default limit for mapped tasks is 1024; stay below it.
MAX_BATCHES = 1000

# A page needs at least this many characters to count as "has text".
MIN_TEXT_CHARS = 40

# Bump when the extraction logic changes, to invalidate the OCR cache.
CACHE_VERSION = 1

RUN_PREFIX = "eci_affidavit_run"
RUN_DIR_PATTERN = re.compile(rf"^{RUN_PREFIX}_\d{{8}}_\d{{6}}_(\d{{9,11}})$")

log = logging.getLogger("eci_processor")


# ============================================================
# Small helpers
# ============================================================

def clean(text) -> str:
    return re.sub(r"\s+", " ", str(text or "")).strip()


def safe_int(value):
    m = re.search(r"-?\d+", str(value or "").replace(",", ""))
    try:
        return int(m.group(0)) if m else None
    except ValueError:
        return None


def parse_date_dmy(text):
    """'16th September, 2026' -> date(2026, 9, 16)."""
    t = re.sub(r"(\d+)(st|nd|rd|th)\b", r"\1", clean(text))
    for fmt in ("%d %B, %Y", "%d %B %Y", "%d %b, %Y", "%d-%m-%Y", "%d/%m/%Y", "%Y-%m-%d"):
        try:
            return datetime.strptime(t, fmt).date()
        except ValueError:
            pass
    return None


def parse_datetime_dmy(text):
    """'16th September, 2026 11:48:29' -> datetime (as published, Indian time)."""
    t = re.sub(r"(\d+)(st|nd|rd|th)\b", r"\1", clean(text))
    for fmt in ("%d %B, %Y %H:%M:%S", "%d %B %Y %H:%M:%S", "%d %B, %Y %H:%M", "%d-%m-%Y %H:%M:%S"):
        try:
            return datetime.strptime(t, fmt)
        except ValueError:
            pass
    return None


def split_en_local(value):
    """'Naam Tamilar Katchi | नाम तमिलार काची' -> ('Naam Tamilar Katchi', 'नाम तमिलार काची')."""
    parts = [p.strip() for p in str(value or "").split(" | ") if p.strip()]
    if not parts:
        return None, None
    return parts[0], (" | ".join(parts[1:]) or None)


def sha1_file(path: Path) -> str:
    h = hashlib.sha1()
    with open(path, "rb") as fh:
        for chunk in iter(lambda: fh.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def list_run_folders(base: Path) -> list[Path]:
    """Scraper run folders, oldest first (by the unix timestamp at the end of the name)."""
    if not base.is_dir():
        return []
    runs = []
    for p in base.iterdir():
        m = RUN_DIR_PATTERN.match(p.name)
        if m and p.is_dir():
            runs.append((int(m.group(1)), p))
    return [p for _, p in sorted(runs)]


def _import_fitz():
    try:
        import pymupdf as fitz
    except ImportError:
        import fitz  # older PyMuPDF
    try:
        fitz.TOOLS.mupdf_display_errors(False)
    except Exception:
        pass
    return fitz


# ============================================================
# Text quality, script and field detection
# ============================================================

_COMMON_EN = set("""
the of and to in is that for on with as by at from my me we this be or are was it an any not no nil yes
name address details detail candidate election assembly parliament constituency party state district
date place year years total value amount rs rupees self spouse dependent dependents husband wife father
son daughter age bank account deposit deposits savings cash loan loans land building house flat vehicle
gold jewellery shares bonds income tax return returns pan case cases court police station section act
ipc fir pending conviction convicted government dues affidavit oath solemnly affirm deponent verification
signature notary hereby declare applicable enclosed part abstract assets liabilities movable immovable
educational qualification profession occupation number area acres sq ft market approximate current
purchase cost investment insurance policy company firm private limited ltd under above below following
financial nature description other others sr serial particulars status yes contract contracts public
""".split())

_SCRIPTS = [
    ("devanagari", 0x0900, 0x097F), ("bengali", 0x0980, 0x09FF), ("gurmukhi", 0x0A00, 0x0A7F),
    ("gujarati", 0x0A80, 0x0AFF), ("odia", 0x0B00, 0x0B7F), ("tamil", 0x0B80, 0x0BFF),
    ("telugu", 0x0C00, 0x0C7F), ("kannada", 0x0C80, 0x0CFF), ("malayalam", 0x0D00, 0x0D7F),
    ("arabic", 0x0600, 0x06FF),
]


def text_quality(text: str) -> str:
    """'good', 'empty' (scanned page / no text layer) or 'garbled'
    (e.g. Hindi typed in old non-Unicode fonts, which extracts as Latin gibberish)."""
    t = (text or "").strip()
    if len(t) < MIN_TEXT_CHARS:
        return "empty"
    if t.count("�") > 0.05 * len(t) or t.count("(cid:") > 5:
        return "garbled"
    letters = [c for c in t if c.isalpha()]
    if len(letters) >= 150:
        latin = sum(1 for c in letters if c.isascii())
        if latin / len(letters) > 0.85:
            words = re.findall(r"[A-Za-z]{2,}", t)
            if words and sum(w.lower() in _COMMON_EN for w in words) / len(words) < 0.03:
                return "garbled"
    return "good"


def dominant_script(text: str):
    counts = Counter()
    for c in text or "":
        o = ord(c)
        if c.isascii():
            if c.isalpha():
                counts["latin"] += 1
            continue
        for name, lo, hi in _SCRIPTS:
            if lo <= o <= hi:
                counts[name] += 1
                break
    return counts.most_common(1)[0][0] if counts else None


_FIELD_KEYWORDS = {
    "education": ["educational qualification", "education qualification", "शैक्षणिक योग्यता", "शैक्षिक योग्यता"],
    "profession": ["profession or occupation", "details of profession", "occupation", "व्यवसाय", "पेशा"],
    "criminal_cases": ["pending criminal case", "criminal cases", "criminal antecedents", "आपराधिक"],
    "movable_assets": ["movable assets", "moveable assets", "चल संपत्ति", "चल सम्पत्ति"],
    "immovable_assets": ["immovable assets", "immoveable assets", "अचल संपत्ति", "अचल सम्पत्ति"],
    "liabilities": ["liabilities", "देनदारियां", "देनदारी", "दायित्व"],
}
_PART_B = re.compile(r"\bpart\s*[-–]?\s*b\b|abstract of the details|भाग\s*[-–]?\s*ख", re.IGNORECASE)
_NO_CASE = ["no case is pending", "no criminal case", "no pending criminal", "not applicable", "no case",
            "कोई मामला लंबित नहीं", "कोई आपराधिक मामला नहीं", "कोई मामला नहीं", "लागू नहीं", "शून्य"]
_HAS_CASE = ["fir no", "f.i.r", "case no", "crime no", "cr. no", "sections of", "under section",
             "प्रथम सूचना रिपोर्ट", "अपराध संख्या", "मुकदमा संख्या", "धारा "]


def extract_fields(full_text: str) -> dict:
    """Best-effort snippets from Form 26 affidavit text (English / Hindi keywords).
    Part B (the abstract at the end) is searched first when it is present."""
    text = re.sub(r"[ \t]+", " ", full_text or "")
    low = text.lower()
    m = None
    for m in _PART_B.finditer(low):
        pass                      # the last match: Part B comes at the end of the form
    part_b = m.start() if m else -1
    out = {"has_part_b": part_b >= 0}
    for field, kws in _FIELD_KEYWORDS.items():
        pos = -1
        for start in ([part_b, 0] if part_b >= 0 else [0]):
            hits = [p for p in (low.find(k, start) for k in kws) if p >= 0]
            if hits:
                pos = min(hits)
                break
        out[f"{field}_snippet"] = clean(text[pos:pos + 300]) if pos >= 0 else None
    snippet = (out["criminal_cases_snippet"] or "").lower()
    if not snippet:
        out["declares_no_pending_cases"] = None
    elif any(k in snippet for k in _NO_CASE):
        out["declares_no_pending_cases"] = True
    elif any(k in snippet for k in _HAS_CASE):
        out["declares_no_pending_cases"] = False
    else:
        out["declares_no_pending_cases"] = None
    return out


# ============================================================
# OCR (Tesseract, CPU)
# ============================================================

# Regional OCR language per state (Tesseract language codes). English is always added.
_STATE_LANG = {
    "andhra pradesh": "tel", "telangana": "tel",
    "tamil nadu": "tam", "puducherry": "tam",
    "kerala": "mal", "lakshadweep": "mal",
    "karnataka": "kan",
    "maharashtra": "mar", "goa": "mar",
    "gujarat": "guj", "dadra & nagar haveli and daman & diu": "guj", "dadra and nagar haveli and daman and diu": "guj",
    "west bengal": "ben", "tripura": "ben",
    "assam": "asm",
    "odisha": "ori", "orissa": "ori",
    "punjab": "pan",
    "jammu & kashmir": "urd+hin", "jammu and kashmir": "urd+hin",
    "sikkim": "nep",
    "manipur": "", "meghalaya": "", "mizoram": "", "nagaland": "", "arunachal pradesh": "",
    "andaman & nicobar islands": "hin", "andaman and nicobar islands": "hin",
}


def ocr_language_for(state: str, requested: str, installed: list[str]) -> tuple[str, list[str]]:
    """Return (tesseract -l value, languages that were wanted but are not installed)."""
    if requested and requested.strip().lower() != "auto":
        wanted = [l for l in re.split(r"[+,\s]+", requested.strip()) if l]
    else:
        regional = _STATE_LANG.get(clean(state).lower(), "hin")  # Hindi belt and anything unknown
        wanted = [l for l in regional.split("+") if l] + ["eng"]
    have = [l for l in wanted if l in installed]
    missing = [l for l in wanted if l not in installed]
    if not have:
        have = ["eng"] if "eng" in installed else installed[:1]
    return "+".join(dict.fromkeys(have)), missing


def tesseract_info() -> dict:
    exe = shutil.which("tesseract")
    if not exe:
        return {"available": False, "version": None, "languages": []}
    try:
        ver = subprocess.run([exe, "--version"], capture_output=True, text=True, timeout=30)
        version = (ver.stdout or ver.stderr).splitlines()[0].strip()
        langs = subprocess.run([exe, "--list-langs"], capture_output=True, text=True, timeout=30)
        names = [l.strip() for l in (langs.stdout or langs.stderr).splitlines()[1:] if l.strip()]
    except Exception as e:
        return {"available": False, "version": f"error: {e}", "languages": []}
    return {"available": True, "version": version, "languages": sorted(n for n in names if n != "osd")}


def parse_tesseract_tsv(tsv: str) -> dict:
    """Rebuild reading-order text and a mean word confidence from Tesseract TSV output."""
    lines, words, confs = [], [], []
    cur_line = cur_block = None
    for row in tsv.splitlines()[1:]:
        cols = row.split("\t")
        if len(cols) < 12 or cols[0] != "5":
            continue
        word = cols[11].strip()
        if not word:
            continue
        line_key = (cols[1], cols[2], cols[3], cols[4])
        if line_key != cur_line:
            if words:
                lines.append((cur_block, " ".join(words)))
            words, cur_line, cur_block = [], line_key, (cols[1], cols[2])
        words.append(word)
        try:
            c = float(cols[10])
            if c >= 0:
                confs.append(c)
        except ValueError:
            pass
    if words:
        lines.append((cur_block, " ".join(words)))
    out, prev = [], None
    for block, line in lines:
        if prev is not None and block != prev:
            out.append("")
        out.append(line)
        prev = block
    return {"text": "\n".join(out), "confidence": round(sum(confs) / len(confs), 2) if confs else None}


def run_tesseract(png: bytes, lang: str, dpi: int, tmpdir: str, timeout: int = 300) -> dict:
    fd, name = tempfile.mkstemp(suffix=".png", dir=tmpdir)
    try:
        with os.fdopen(fd, "wb") as fh:
            fh.write(png)
        env = dict(os.environ, OMP_THREAD_LIMIT="1")  # one core per Tesseract process
        p = subprocess.run(["tesseract", name, "stdout", "-l", lang, "--psm", "3", "--dpi", str(dpi), "tsv"],
                           capture_output=True, timeout=timeout, env=env)
        if p.returncode != 0:
            return {"error": f"tesseract exit {p.returncode}: {p.stderr.decode('utf-8', 'replace')[-300:]}"}
        return parse_tesseract_tsv(p.stdout.decode("utf-8", "replace"))
    except subprocess.TimeoutExpired:
        return {"error": f"OCR timed out after {timeout}s"}
    finally:
        try:
            os.unlink(name)
        except OSError:
            pass


# ============================================================
# PDF text extraction with a content-addressed cache
# ============================================================

class PdfExtractor:
    """Text layer first, OCR where needed. Results are cached by the PDF's SHA-1
    and the extraction settings, so a PDF is only ever processed once."""

    def __init__(self, cache_dir: Path, ocr_mode: str, dpi: int, max_pages: int,
                 threads: int, ocr_available: bool, tmpdir: str, last_pages: int = 0):
        self.cache_dir = cache_dir
        self.ocr_mode = ocr_mode
        self.dpi = dpi
        self.max_pages = max_pages
        self.last_pages = last_pages if max_pages > 0 else 0
        self.threads = max(1, threads)
        self.ocr_available = ocr_available
        self.tmpdir = tmpdir
        self.pool = ThreadPoolExecutor(max_workers=self.threads, thread_name_prefix="ocr")
        self.fitz = _import_fitz()
        self.stats = Counter()

    def close(self):
        self.pool.shutdown(wait=True)

    def _signature(self, lang: str) -> str:
        raw = json.dumps({"v": CACHE_VERSION, "mode": self.ocr_mode, "dpi": self.dpi, "max_pages": self.max_pages,
                          "last_pages": self.last_pages, "lang": lang if self.ocr_mode != "off" else ""}, sort_keys=True)
        return hashlib.sha1(raw.encode()).hexdigest()[:10]

    def _cache_path(self, sha1: str, lang: str) -> Path:
        return self.cache_dir / sha1[:2] / f"{sha1}_{self._signature(lang)}.json.gz"

    def extract(self, path: Path, lang: str) -> dict:
        t0 = time.time()
        sha1 = sha1_file(path)
        cache = self._cache_path(sha1, lang)
        if cache.exists():
            try:
                with gzip.open(cache, "rt", encoding="utf-8") as fh:
                    res = json.load(fh)
                res["from_cache"] = True
                res["seconds"] = round(time.time() - t0, 3)
                self.stats["cache_hits"] += 1
                return res
            except Exception:
                pass  # damaged cache entry: recompute
        res = {"sha1": sha1, "meta": {}, "pages": [], "error": None, "ocr_language": lang}
        transient = False
        try:
            res["meta"], res["pages"] = self._extract_uncached(path, lang)
            transient = any(p.get("method") == "ocr_failed" for p in res["pages"])
        except Exception as e:
            res["error"] = f"{type(e).__name__}: {e}".replace(str(path), path.name)[:500]
        res["seconds"] = round(time.time() - t0, 3)
        res["from_cache"] = False
        self.stats["extracted"] += 1
        if not transient:  # don't cache OCR failures (e.g. timeouts) so they are retried next time
            try:
                cache.parent.mkdir(parents=True, exist_ok=True)
                tmp = cache.with_name(cache.name + f".{os.getpid()}.tmp")
                with gzip.open(tmp, "wt", encoding="utf-8", compresslevel=6) as fh:
                    json.dump(res, fh, ensure_ascii=False)
                os.replace(tmp, cache)
            except OSError as e:
                log.warning("Could not write OCR cache %s: %s", cache, e)
        return res

    def _extract_uncached(self, path: Path, lang: str):
        fitz = self.fitz
        doc = fitz.open(str(path))
        try:
            if doc.needs_pass and not doc.authenticate(""):
                raise ValueError("password-protected PDF")
            n = doc.page_count
            if self.max_pages <= 0:
                selected = list(range(n))
            else:  # first N pages + last M pages (Part B, the summary, is at the end of Form 26)
                selected = sorted(set(range(min(n, self.max_pages))) | set(range(max(0, n - self.last_pages), n)))
            md = doc.metadata or {}
            meta = {"page_count": n, "producer": md.get("producer") or None,
                    "creator": md.get("creator") or None, "created": md.get("creationDate") or None}
            pages: list = [None] * len(selected)
            inflight: deque = deque()

            def finish(item):
                i, rec, original, fut = item
                try:
                    r = fut.result()
                except Exception as e:  # pragma: no cover
                    r = {"error": str(e)}
                if r.get("error"):
                    rec["error"] = r["error"][:300]
                    rec["text"] = original
                    rec["method"] = "text_layer" if original.strip() else "ocr_failed"
                    self.stats["ocr_failed_pages"] += 1
                else:
                    rec.update(method="ocr", text=r["text"], ocr_confidence=r["confidence"], ocr_language=lang)
                    self.stats["ocr_pages"] += 1
                rec["chars"] = len(rec["text"].strip())
                pages[i] = rec

            for pos, i in enumerate(selected):
                page = doc.load_page(i)
                try:
                    text = page.get_text("text", sort=True) or ""
                except Exception:
                    text = ""
                q = text_quality(text)
                rec = {"page_no": i + 1, "method": "text_layer", "text_quality": q, "text": text,
                       "chars": 0, "ocr_confidence": None, "ocr_language": None, "error": None}
                need_ocr = self.ocr_mode == "force" or (self.ocr_mode == "auto" and q != "good")
                if need_ocr and self.ocr_available:
                    pix = page.get_pixmap(dpi=self.dpi, colorspace=fitz.csGRAY, alpha=False)
                    png = pix.tobytes("png")
                    del pix
                    rec["text"] = ""
                    inflight.append((pos, rec, text, self.pool.submit(run_tesseract, png, lang, self.dpi, self.tmpdir)))
                    while len(inflight) > self.threads * 2:   # keep memory bounded
                        finish(inflight.popleft())
                else:
                    if q == "empty":
                        rec["method"] = "none"
                    else:
                        self.stats["text_layer_pages"] += 1
                    rec["chars"] = len(text.strip())
                    pages[pos] = rec
            while inflight:
                finish(inflight.popleft())
            return meta, pages
        finally:
            doc.close()


# ============================================================
# Profile parsing
# ============================================================

def parse_profile_html(html: str) -> dict:
    """Fallback when profile.json is missing (same logic as the scraper)."""
    from bs4 import BeautifulSoup
    soup = BeautifulSoup(html, "html.parser")
    sections: dict = {}
    for label in soup.find_all("label"):
        key = clean(label.get_text()).rstrip(":").strip()
        val_el = label.find_next_sibling() or (label.parent.find_next_sibling() if label.parent else None)
        val = clean(val_el.get_text(" ")) if val_el else ""
        hdr = label.find_previous("h3")
        sec = clean(hdr.get_text()) if hdr else "Details"
        d = sections.setdefault(sec, {})
        if key:
            d[key] = f"{d[key]} | {val}" if key in d and d[key] != val else val
        elif val and d:
            last = list(d)[-1]
            d[last] = f"{d[last]} | {val}"
    hidden = {}
    for inp in soup.find_all("input", type="hidden"):
        iid = inp.get("id") or inp.get("name")
        if iid and not iid.startswith("pdfUrl") and iid != "_token":
            hidden[iid] = inp.get("value", "")
    photo = ""
    prev = soup.find(id="imagePreview")
    if prev and prev.find("img"):
        photo = prev.find("img").get("src", "")
    return {"sections": sections, "hidden": hidden, "documents": [], "photo_url": photo, "listing": {}}


def _context_from_path(rel: str) -> dict:
    """<Election>/<Type>/<State>/<Phase N>/<Constituency>/<Name>__nom<id>"""
    parts = Path(rel).parts
    ctx = {"election": parts[0] if len(parts) > 0 else None,
           "election_type_folder": parts[1] if len(parts) > 1 else None,
           "state": parts[2] if len(parts) > 2 else None,
           "phase": None, "constituency": None}
    if len(parts) >= 6:
        ph = parts[3]
        ctx["phase"] = None if ph in ("Phase _none", "_found_by_state_check") else ph.replace("Phase ", "")
        ctx["constituency"] = parts[4]
    return ctx


def _photo_info(path: Path) -> dict:
    info = {"photo_bytes": path.stat().st_size, "photo_sha1": sha1_file(path),
            "photo_width": None, "photo_height": None}
    try:
        from PIL import Image
        with Image.open(path) as im:
            info["photo_width"], info["photo_height"] = im.size
    except Exception:
        try:
            pix = _import_fitz().Pixmap(str(path))
            info["photo_width"], info["photo_height"] = pix.width, pix.height
        except Exception:
            pass
    return info


# ============================================================
# Parquet schemas (with column descriptions for the README)
# ============================================================

TABLE_DESCRIPTIONS = {
    "candidates": "One row per nomination (a candidate can file several nominations).",
    "documents": "One row per affidavit / counter-affidavit PDF linked from a candidate's profile.",
    "document_pages": "One row per PDF page with its extracted text (text layer or OCR). A folder of Parquet files.",
    "affidavit_fields": "Best-effort snippets found in the affidavit text. Heuristic: verify against the PDF.",
    "processing_errors": "Problems met while processing (unreadable profile, corrupt PDF, ...).",
    "verification": "The scraper's own check: site count vs nominations collected per constituency.",
    "unavailable_files": "Files that ECI's own server could not provide (404 or an error page).",
    "failed_downloads": "Downloads that failed in the scraper run.",
}


def build_schemas():
    import pyarrow as pa

    def f(name, typ, desc):
        return pa.field(name, typ, metadata={"description": desc})

    ts = pa.timestamp("us", tz="UTC")
    common = [
        f("run_name", pa.string(), "Scraper run folder the data comes from"),
        f("candidate_key", pa.string(), "Unique key: candidate folder path inside the run folder"),
        f("nomination_id", pa.int64(), "ECI nomination id (nomidHidden)"),
    ]
    S = {}
    S["candidates"] = pa.schema(common + [
        f("candidate_affidavit_id", pa.int64(), "ECI affidavit id of the candidate"),
        f("election_id", pa.int64(), "ECI election id"),
        f("election_history_id", pa.int64(), "ECI election history / database id"),
        f("election_type_id", pa.int64(), "ECI election type id"),
        f("election_name", pa.string(), "Election, e.g. 'General Election 2024'"),
        f("election_type", pa.string(), "Election type, e.g. 'AC - GENERAL', 'PC - BYE'"),
        f("constituency_type", pa.string(), "AC (assembly) or PC (parliament)"),
        f("state_name", pa.string(), "State / UT"),
        f("state_code", pa.string(), "ECI state code, e.g. S22"),
        f("phase", pa.string(), "Election phase"),
        f("constituency_name", pa.string(), "Constituency name"),
        f("constituency_no", pa.int64(), "ECI constituency number"),
        f("candidate_name", pa.string(), "Candidate name (English)"),
        f("candidate_name_local", pa.string(), "Candidate name in local script, when published"),
        f("party_name", pa.string(), "Party (English)"),
        f("party_name_local", pa.string(), "Party in local script, when published"),
        f("status", pa.string(), "Nomination status: Accepted / Rejected / Withdrawn / Contesting ..."),
        f("application_uploaded_date", pa.date32(), "Date the nomination was uploaded"),
        f("father_or_husband_name", pa.string(), "Father's / husband's name (English)"),
        f("father_or_husband_name_local", pa.string(), "Father's / husband's name in local script"),
        f("address", pa.string(), "Postal address as published"),
        f("gender", pa.string(), "Gender as published"),
        f("age", pa.int32(), "Age in years"),
        f("photo_file", pa.string(), "Photo path inside the run folder"),
        f("photo_available", pa.bool_(), "True when the photo was downloaded"),
        f("photo_bytes", pa.int64(), "Photo file size"),
        f("photo_width", pa.int32(), "Photo width in pixels"),
        f("photo_height", pa.int32(), "Photo height in pixels"),
        f("photo_sha1", pa.string(), "SHA-1 of the photo file"),
        f("photo_url", pa.string(), "Photo URL on ECI's server"),
        f("documents_count", pa.int32(), "Affidavit PDFs linked from the profile"),
        f("documents_with_text", pa.int32(), "PDFs from which text could be extracted"),
        f("extra_fields_json", pa.string(), "Any other profile fields, as JSON (nothing is dropped)"),
        f("profile_source", pa.string(), "profile.json or profile.html"),
        f("processed_at", ts, "When this row was produced (UTC)"),
    ])
    S["documents"] = pa.schema(common + [
        f("doc_id", pa.string(), "ECI document id"),
        f("doc_kind", pa.string(), "Affidavit, CounterAffidavit or Other"),
        f("title", pa.string(), "Title shown on the profile page"),
        f("file", pa.string(), "PDF path inside the run folder"),
        f("availability", pa.string(), "downloaded / unavailable_on_site / failed_download / not_downloaded"),
        f("download_count", pa.int64(), "ECI's public download counter at scrape time"),
        f("uploaded_on_ist", pa.timestamp("s"), "When the affidavit was uploaded (Indian time, as published)"),
        f("file_bytes", pa.int64(), "PDF file size"),
        f("sha1", pa.string(), "SHA-1 of the PDF (also the OCR cache key)"),
        f("page_count", pa.int32(), "Pages in the PDF"),
        f("pages_processed", pa.int32(), "Pages processed (see max_pages_per_pdf / last_pages_per_pdf)"),
        f("text_layer_pages", pa.int32(), "Pages read from the PDF's own text"),
        f("ocr_pages", pa.int32(), "Pages read with OCR"),
        f("garbled_pages", pa.int32(), "Pages whose own text was garbage (old fonts) and needed OCR"),
        f("empty_pages", pa.int32(), "Pages with no text at all (scans) before OCR"),
        f("failed_pages", pa.int32(), "Pages with no usable text after processing"),
        f("ocr_language", pa.string(), "Tesseract language(s) used, e.g. 'tam+eng'"),
        f("ocr_mean_confidence", pa.float32(), "Mean Tesseract word confidence 0-100 over OCR'd pages"),
        f("text_chars", pa.int64(), "Characters of text extracted"),
        f("dominant_script", pa.string(), "Most common script in the text (latin, devanagari, tamil ...)"),
        f("pdf_producer", pa.string(), "PDF producer metadata"),
        f("pdf_creator", pa.string(), "PDF creator metadata"),
        f("pdf_created", pa.string(), "PDF creation date metadata (raw)"),
        f("from_cache", pa.bool_(), "True when the text came from the cache"),
        f("processing_seconds", pa.float32(), "Time spent on this PDF"),
        f("error", pa.string(), "Why the PDF could not be read, if it could not"),
        f("processed_at", ts, "When this row was produced (UTC)"),
    ])
    S["document_pages"] = pa.schema(common + [
        f("doc_id", pa.string(), "ECI document id"),
        f("doc_kind", pa.string(), "Affidavit, CounterAffidavit or Other"),
        f("page_no", pa.int32(), "Page number, starting at 1"),
        f("method", pa.string(), "text_layer, ocr, none (no text) or ocr_failed"),
        f("text_quality", pa.string(), "Quality of the PDF's own text: good / empty / garbled"),
        f("ocr_language", pa.string(), "Tesseract language(s) used for this page"),
        f("ocr_confidence", pa.float32(), "Mean Tesseract word confidence 0-100"),
        f("chars", pa.int32(), "Characters of text on the page"),
        f("text", pa.string(), "Page text"),
        f("error", pa.string(), "OCR error, if any"),
    ])
    S["affidavit_fields"] = pa.schema(common + [
        f("doc_id", pa.string(), "ECI document id"),
        f("doc_kind", pa.string(), "Affidavit, CounterAffidavit or Other"),
        f("has_part_b", pa.bool_(), "Part B / abstract section found in the text"),
        f("education_snippet", pa.string(), "Text near 'educational qualification'"),
        f("profession_snippet", pa.string(), "Text near 'profession or occupation'"),
        f("criminal_cases_snippet", pa.string(), "Text near 'pending criminal cases'"),
        f("declares_no_pending_cases", pa.bool_(), "True: 'no case pending' wording found; False: case numbers found; null: unclear"),
        f("movable_assets_snippet", pa.string(), "Text near 'movable assets'"),
        f("immovable_assets_snippet", pa.string(), "Text near 'immovable assets'"),
        f("liabilities_snippet", pa.string(), "Text near 'liabilities'"),
    ])
    S["processing_errors"] = pa.schema([
        f("run_name", pa.string(), "Scraper run folder"),
        f("candidate_key", pa.string(), "Candidate folder"),
        f("file", pa.string(), "File concerned, if any"),
        f("stage", pa.string(), "profile / photo / pdf / candidate"),
        f("error", pa.string(), "Error message"),
    ])
    return S


TABLES = ["candidates", "documents", "document_pages", "affidavit_fields", "processing_errors"]


def write_parquet(rows: list, schema, path: Path):
    import pyarrow as pa
    import pyarrow.parquet as pq
    path.parent.mkdir(parents=True, exist_ok=True)
    table = pa.Table.from_pylist(rows, schema=schema)
    tmp = path.with_name(path.name + ".tmp")
    pq.write_table(table, tmp, compression="zstd", row_group_size=50_000)
    os.replace(tmp, path)


# ============================================================
# Candidate processing (one batch task)
# ============================================================

class BatchProcessor:
    def __init__(self, info: dict, params: dict, tmpdir: str):
        self.run_dir = Path(info["run_dir"])
        self.run_name = info["run_name"]
        self.out = Path(info["out_dir"])
        self.processed_at = datetime.fromisoformat(info["processed_at"])
        self.languages = info["tesseract"]["languages"]
        self.lang_param = params["ocr_languages"] or "auto"
        self.write_pages = bool(params["write_page_text"])
        with open(self.out / "_work" / "availability.json", encoding="utf-8") as fh:
            av = json.load(fh)
        self.unavailable = av["unavailable"]
        self.failed = set(av["failed"])
        self.extractor = PdfExtractor(
            cache_dir=Path(info["cache_dir"]),
            ocr_mode=params["ocr_mode"],
            dpi=int(params["ocr_dpi"]),
            max_pages=int(params["max_pages_per_pdf"]),
            last_pages=int(params.get("last_pages_per_pdf") or 0),
            threads=OCR_THREADS_PER_TASK,
            ocr_available=info["tesseract"]["available"],
            tmpdir=tmpdir,
        )
        self.missing_langs = Counter()

    def close(self):
        self.extractor.close()

    def _base(self, rel, nom):
        return {"run_name": self.run_name, "candidate_key": rel, "nomination_id": nom}

    def process(self, rel: str) -> dict:
        out = {t: [] for t in TABLES}
        folder = self.run_dir / rel
        ctx = _context_from_path(rel)

        # ---- profile -----------------------------------------------------
        prof, source = None, None
        if (folder / "profile.json").exists():
            try:
                prof = json.loads((folder / "profile.json").read_text("utf-8"))
                source = "profile.json"
            except Exception as e:
                out["processing_errors"].append({"run_name": self.run_name, "candidate_key": rel,
                                                 "file": "profile.json", "stage": "profile", "error": str(e)[:500]})
        if prof is None and (folder / "profile.html").exists():
            try:
                prof = parse_profile_html((folder / "profile.html").read_text("utf-8", errors="replace"))
                source = "profile.html"
            except Exception as e:
                out["processing_errors"].append({"run_name": self.run_name, "candidate_key": rel,
                                                 "file": "profile.html", "stage": "profile", "error": str(e)[:500]})
        if prof is None:
            prof, source = {"sections": {}, "hidden": {}, "documents": [], "listing": {}}, None

        sections = prof.get("sections") or {}
        details = sections.get("Candidate Details") or {}
        personal = sections.get("Candidate Personal Details") or {}
        listing = prof.get("listing") or {}
        hidden = prof.get("hidden") or {}
        used = set()

        def take(sec_name, sec, *names, contains=None):
            for k in list(sec):
                if k in names or (contains and contains in k.lower()):
                    used.add((sec_name, k))
                    return sec[k]
            return None

        name_p = split_en_local(take("Candidate Personal Details", personal, "Name"))
        name_d = split_en_local(take("Candidate Details", details, "Name"))
        name_en = name_p[0] or name_d[0] or clean(listing.get("name")) or None
        name_local = name_p[1] or name_d[1]
        party_en, party_local = split_en_local(take("Candidate Details", details, "Party Name") or listing.get("party"))
        constituency = take("Candidate Details", details, contains="constituency")
        state = take("Candidate Details", details, "State")
        uploaded = take("Candidate Details", details, "Application Uploaded")
        status = take("Candidate Details", details, "Current status")
        father_en, father_local = split_en_local(take("Candidate Personal Details", personal, contains="father"))
        address = take("Candidate Personal Details", personal, "Address")
        gender = take("Candidate Personal Details", personal, "Gender")
        age = take("Candidate Personal Details", personal, "Age")
        extra = {f"{s}::{k}": v for s, kv in sections.items() for k, v in kv.items() if (s, k) not in used}

        nom = safe_int(hidden.get("nomidHidden"))
        if nom is None:
            m = re.search(r"__nom(\d+)$", folder.name)
            nom = int(m.group(1)) if m else None
        etype = prof.get("election_type") or ctx["election_type_folder"]
        state_name = clean(prof.get("state") or state or listing.get("state") or ctx["state"]) or None

        # ---- photo -------------------------------------------------------
        photo = next(iter(sorted(folder.glob("photo.*"))), None)
        pinfo = {"photo_bytes": None, "photo_sha1": None, "photo_width": None, "photo_height": None}
        if photo:
            try:
                pinfo = _photo_info(photo)
            except Exception as e:
                out["processing_errors"].append({"run_name": self.run_name, "candidate_key": rel,
                                                 "file": photo.name, "stage": "photo", "error": str(e)[:500]})

        # ---- documents ---------------------------------------------------
        lang, missing = ocr_language_for(state_name or "", self.lang_param, self.languages)
        for l in missing:
            self.missing_langs[l] += 1
        docs = list(prof.get("documents") or [])
        listed = {d.get("file") for d in docs if d.get("file")}
        for extra_pdf in sorted(folder.glob("*.pdf")):
            if extra_pdf.name not in listed:
                docs.append({"doc_id": None, "kind": "Other", "title": extra_pdf.name, "file": extra_pdf.name})

        with_text = 0
        for d in docs:
            fname = d.get("file") or ""
            fpath = folder / fname if fname else None
            rel_file = str(Path(rel) / fname) if fname else None
            doc_row = {**self._base(rel, nom), "doc_id": str(d.get("doc_id") or "") or None,
                       "doc_kind": d.get("kind") or "Affidavit", "title": d.get("title"), "file": rel_file,
                       "download_count": safe_int(d.get("download_count")),
                       "uploaded_on_ist": parse_datetime_dmy(d.get("uploaded_on")),
                       "processed_at": self.processed_at}
            if fpath and fpath.is_file() and fpath.stat().st_size > 0:
                doc_row["availability"] = "downloaded"
            elif rel_file in self.unavailable or (fpath and fpath.with_suffix(".site_error.html").exists()):
                doc_row["availability"] = "unavailable_on_site"
            elif rel_file in self.failed:
                doc_row["availability"] = "failed_download"
            else:
                doc_row["availability"] = "not_downloaded"

            if doc_row["availability"] == "downloaded":
                doc_row["file_bytes"] = fpath.stat().st_size
                res = self.extractor.extract(fpath, lang)
                pages = [p for p in res.get("pages") or [] if p]
                meta = res.get("meta") or {}
                full_text = "\n\n".join(p["text"] for p in pages if p.get("text"))
                confs = [p["ocr_confidence"] for p in pages if p.get("ocr_confidence") is not None]
                doc_row.update({
                    "sha1": res.get("sha1"), "page_count": meta.get("page_count"),
                    "pages_processed": len(pages),
                    "text_layer_pages": sum(1 for p in pages if p["method"] == "text_layer"),
                    "ocr_pages": sum(1 for p in pages if p["method"] == "ocr"),
                    "garbled_pages": sum(1 for p in pages if p["text_quality"] == "garbled"),
                    "empty_pages": sum(1 for p in pages if p["text_quality"] == "empty"),
                    "failed_pages": sum(1 for p in pages if p["method"] in ("none", "ocr_failed")),
                    "ocr_language": res.get("ocr_language") if any(p["method"] == "ocr" for p in pages) else None,
                    "ocr_mean_confidence": round(sum(confs) / len(confs), 2) if confs else None,
                    "text_chars": len(full_text), "dominant_script": dominant_script(full_text),
                    "pdf_producer": meta.get("producer"), "pdf_creator": meta.get("creator"),
                    "pdf_created": meta.get("created"), "from_cache": bool(res.get("from_cache")),
                    "processing_seconds": res.get("seconds"), "error": res.get("error"),
                })
                if res.get("error"):
                    out["processing_errors"].append({"run_name": self.run_name, "candidate_key": rel,
                                                     "file": rel_file, "stage": "pdf", "error": res["error"]})
                if full_text.strip():
                    with_text += 1
                    out["affidavit_fields"].append({**self._base(rel, nom), "doc_id": doc_row["doc_id"],
                                                    "doc_kind": doc_row["doc_kind"], **extract_fields(full_text)})
                if self.write_pages:
                    for p in pages:
                        out["document_pages"].append({
                            **self._base(rel, nom), "doc_id": doc_row["doc_id"], "doc_kind": doc_row["doc_kind"],
                            "page_no": p["page_no"], "method": p["method"], "text_quality": p["text_quality"],
                            "ocr_language": p.get("ocr_language"), "ocr_confidence": p.get("ocr_confidence"),
                            "chars": p.get("chars"), "text": p.get("text"), "error": p.get("error")})
            out["documents"].append(doc_row)

        out["candidates"].append({
            **self._base(rel, nom),
            "candidate_affidavit_id": safe_int(hidden.get("candidate_affidavit_idHidden")),
            "election_id": safe_int(hidden.get("electionIdhidden")),
            "election_history_id": safe_int(hidden.get("electionHistoryId")),
            "election_type_id": safe_int(hidden.get("electionTypehidden")),
            "election_name": prof.get("election") or ctx["election"],
            "election_type": etype,
            "constituency_type": hidden.get("consTypedHidden") or ((clean(etype).split("-")[0].strip() or None) if etype else None),
            "state_name": state_name,
            "state_code": prof.get("state_code"),
            "phase": prof.get("phase") or ctx["phase"],
            "constituency_name": clean(constituency or prof.get("constituency") or listing.get("constituency")
                                       or ctx["constituency"]) or None,
            "constituency_no": safe_int(prof.get("const_no")),
            "candidate_name": name_en, "candidate_name_local": name_local,
            "party_name": party_en, "party_name_local": party_local,
            "status": clean(status or listing.get("status")) or None,
            "application_uploaded_date": parse_date_dmy(uploaded),
            "father_or_husband_name": father_en, "father_or_husband_name_local": father_local,
            "address": clean(address) or None,
            "gender": clean(gender).lower() or None,
            "age": safe_int(age),
            "photo_file": str(Path(rel) / photo.name) if photo else None,
            "photo_available": bool(photo),
            **pinfo,
            "photo_url": prof.get("photo_url") or listing.get("photo_url"),
            "documents_count": len(docs),
            "documents_with_text": with_text,
            "extra_fields_json": json.dumps(extra, ensure_ascii=False) if extra else None,
            "profile_source": source,
            "processed_at": self.processed_at,
        })
        return out


# ============================================================
# DAG
# ============================================================

try:  # Airflow 3
    from airflow.sdk import DAG, Param, task
except ImportError:  # Airflow 2
    from airflow import DAG
    from airflow.decorators import task
    from airflow.models.param import Param


with DAG(
    dag_id="eci_affidavit_processor",

    start_date=datetime(2026, 1, 1),

    schedule=None,

    catchup=False,

    max_active_runs=1,

    default_args={
        "retries": 2,
        "retry_delay": timedelta(minutes=5),
    },

    tags=[
        "eci",
        "elections",
        "affidavits",
        "ocr",
        "parquet",
    ],

    params={

        "scraper_output_directory": Param(
            default="/DATA/Media/programs_and_routines/eci_affidavit/outbound",
            type="string",
            title="Scraper Output Directory",
            description="The scraper DAG's Target Directory (the folder that holds the eci_affidavit_run_... folders).",
        ),

        "run_folder": Param(
            default=None,
            type=["null", "string"],
            title="Run Folder",
            description="A specific run folder name or path. Leave empty to use the latest COMPLETED run.",
        ),

        "election_filter": Param(
            default=None,
            type=["null", "string"],
            title="Election Filter",
            description="Only process elections whose folder name contains this text (e.g. '2024'). Empty = all.",
        ),

        "state_filter": Param(
            default=None,
            type=["null", "string"],
            title="State Filter",
            description="Only process states whose folder name contains this text. Empty = all.",
        ),

        "ocr_mode": Param(
            default="auto",
            type="string",
            enum=["auto", "off", "force"],
            title="OCR Mode",
            description=(
                "auto: OCR only scanned pages and pages with unreadable (old-font) text. "
                "off: never OCR (fast; scanned PDFs get no text). force: OCR every page (slowest)."
            ),
        ),

        "ocr_languages": Param(
            default="auto",
            type="string",
            title="OCR Languages",
            description=(
                "auto: the state's language + English (Tamil for Tamil Nadu, Hindi for UP, ...). "
                "Or fixed Tesseract codes such as 'eng+hin'. Missing language packs are skipped and reported."
            ),
        ),

        "ocr_dpi": Param(
            default=200,
            type="integer",
            minimum=100,
            maximum=400,
            title="OCR Resolution (DPI)",
            description="Higher reads small print better but is slower. 200 is a good balance; 300 for poor scans.",
        ),

        "max_pages_per_pdf": Param(
            default=0,
            type="integer",
            minimum=0,
            title="Max Pages Per PDF",
            description="Only process the first N pages of each PDF (0 = all pages). Big time saver for OCR.",
        ),

        "last_pages_per_pdf": Param(
            default=0,
            type="integer",
            minimum=0,
            title="Also Process Last Pages",
            description=(
                "Used with Max Pages Per PDF: also process the last N pages. The affidavit's Part B "
                "summary (assets, cases, education) is at the end. Example: 3 and 4 = first 3 + last 4 pages."
            ),
        ),

        "batch_size": Param(
            default=250,
            type="integer",
            minimum=10,
            title="Candidates Per Batch",
            description="Candidates per parallel task. Raised automatically if needed to stay under 1000 batches.",
        ),

        "cache_directory": Param(
            default="/DATA/Media/programs_and_routines/eci_affidavit/cache/pdf_text",
            type="string",
            title="OCR Cache Directory",
            description="Keeps extracted text by PDF content so every PDF is OCR'd only once, across all runs.",
        ),

        "write_page_text": Param(
            default=True,
            type="boolean",
            title="Write Page Text",
            description="Write the document_pages table with the text of every page.",
        ),
    },
) as dag:

    @task
    def prepare(**context):
        """Check the tools, pick the run folder and create <run>/_processed."""

        params = context["params"]
        problems = []
        versions = {}
        try:
            import pyarrow
            versions["pyarrow"] = pyarrow.__version__
        except ImportError:
            problems.append("pyarrow is missing:  pip install pyarrow")
        try:
            versions["pymupdf"] = getattr(_import_fitz(), "VersionBind", "?")
        except ImportError:
            problems.append("PyMuPDF is missing:  pip install pymupdf")
        try:
            import bs4  # noqa: F401
        except ImportError:
            print("Note: beautifulsoup4 is missing; candidates without profile.json will have empty profiles.")
        tess = tesseract_info()
        if params["ocr_mode"] != "off" and not tess["available"]:
            problems.append("Tesseract is missing:  sudo apt install tesseract-ocr tesseract-ocr-hin "
                            "(or set OCR Mode to 'off')")
        if problems:
            raise RuntimeError("Missing requirements on the Airflow worker:\n  " + "\n  ".join(problems))

        base = Path(params["scraper_output_directory"]).expanduser()
        if params["run_folder"]:
            run_dir = Path(params["run_folder"]).expanduser()
            if not run_dir.is_absolute():
                run_dir = base / run_dir
            if not run_dir.is_dir():
                raise FileNotFoundError(f"Run folder not found: {run_dir}")
        else:
            runs = [r for r in list_run_folders(base) if (r / "_data" / "candidates_all.csv").exists()]
            if not runs:
                raise FileNotFoundError(
                    f"No completed scraper run in {base} (a run is complete once its "
                    f"_data/candidates_all.csv exists). Set 'Run Folder' to process an unfinished run.")
            run_dir = runs[-1]

        out = run_dir / "_processed"
        for leftover in ("_work", "_parts"):  # from an earlier processing run of this folder
            shutil.rmtree(out / leftover, ignore_errors=True)
        (out / "_work").mkdir(parents=True, exist_ok=True)
        cache_dir = Path(params["cache_directory"]).expanduser()
        cache_dir.mkdir(parents=True, exist_ok=True)

        print(f"Run folder        : {run_dir}")
        print(f"Output folder     : {out}")
        print(f"OCR cache         : {cache_dir}")
        print(f"Tesseract         : {tess['version'] or 'not installed'}")
        print(f"OCR languages     : {', '.join(tess['languages']) or '-'}")
        print(f"Parallel tasks    : {PARALLEL_TASKS} x {OCR_THREADS_PER_TASK} OCR threads")
        print(f"Library versions  : {versions}")

        return {
            "run_dir": str(run_dir),
            "run_name": run_dir.name,
            "out_dir": str(out),
            "cache_dir": str(cache_dir),
            "tesseract": tess,
            "processed_at": datetime.now(timezone.utc).isoformat(),
        }

    @task
    def plan_batches(info: dict, **context):
        """List every candidate folder and split them into batches."""

        params = context["params"]
        run_dir = Path(info["run_dir"])
        out = Path(info["out_dir"])
        e_filter = (params["election_filter"] or "").strip().lower()
        s_filter = (params["state_filter"] or "").strip().lower()

        candidates = []
        for root, dirs, files in os.walk(run_dir):
            if root == str(run_dir):
                dirs[:] = [d for d in dirs if not d.startswith("_")]  # _data, _processed
            if "profile.json" in files or "profile.html" in files:
                rel = os.path.relpath(root, run_dir)
                parts = Path(rel).parts
                if e_filter and e_filter not in parts[0].lower():
                    continue
                if s_filter and (len(parts) < 3 or s_filter not in parts[2].lower()):
                    continue
                candidates.append(rel)
                dirs[:] = []
        candidates.sort()
        if not candidates:
            raise ValueError("No candidate folders found (check the filters).")

        # files the scraper could not get, keyed by their path inside the run folder
        def rel_of(p):
            try:
                return os.path.relpath(p, run_dir) if os.path.isabs(p) else p
            except ValueError:
                return p
        unavailable, failed = {}, set()
        data = run_dir / "_data"
        if (data / "unavailable_on_site.txt").exists():
            for line in open(data / "unavailable_on_site.txt", encoding="utf-8", errors="replace"):
                cols = line.rstrip("\n").split("\t")
                if len(cols) >= 2 and cols[0].endswith((".pdf", ".jpg", ".jpeg", ".png")):
                    unavailable[rel_of(cols[0])] = cols[2] if len(cols) > 2 else ""
        if (data / "failed_downloads.txt").exists():
            for line in open(data / "failed_downloads.txt", encoding="utf-8", errors="replace"):
                cols = line.rstrip("\n").split("\t")
                if len(cols) >= 2 and cols[0].endswith((".pdf", ".jpg", ".jpeg", ".png")):
                    failed.add(rel_of(cols[0]))
        (out / "_work" / "availability.json").write_text(
            json.dumps({"unavailable": unavailable, "failed": sorted(failed)}), "utf-8")

        size = max(int(params["batch_size"]), math.ceil(len(candidates) / MAX_BATCHES))
        batches = []
        manifests = out / "_work" / "manifests"
        manifests.mkdir(parents=True, exist_ok=True)
        for i in range(0, len(candidates), size):
            bid = f"batch_{i // size:05d}"
            path = manifests / f"{bid}.json"
            path.write_text(json.dumps(candidates[i:i + size], ensure_ascii=False), "utf-8")
            batches.append({"batch_id": bid, "manifest": str(path), "count": len(candidates[i:i + size])})
        (out / "_work" / "plan.json").write_text(json.dumps(batches), "utf-8")

        print(f"{len(candidates)} candidate folders -> {len(batches)} batches of up to {size}")
        print(f"Unavailable on site: {len(unavailable)}   failed downloads: {len(failed)}")
        return batches

    @task(
        max_active_tis_per_dag=PARALLEL_TASKS,
        execution_timeout=timedelta(hours=BATCH_TIME_LIMIT_HOURS),
    )
    def process_batch(batch: dict, info: dict, **context):
        """Process one batch of candidates and write its Parquet parts."""

        params = context["params"]
        out = Path(info["out_dir"])
        parts = out / "_parts"
        done_marker = parts / "_done" / batch["batch_id"]
        if done_marker.exists():
            print(f"{batch['batch_id']} already done")
            return batch["batch_id"]

        logging.basicConfig(level=logging.INFO)
        schemas = build_schemas()
        rels = json.loads(Path(batch["manifest"]).read_text("utf-8"))
        tmp_root = "/dev/shm" if os.path.isdir("/dev/shm") and os.access("/dev/shm", os.W_OK) else None
        tmpdir = tempfile.mkdtemp(prefix="eci_ocr_", dir=tmp_root)
        rows = {t: [] for t in TABLES}
        proc = BatchProcessor(info, params, tmpdir)
        t0 = time.time()
        started = time.time()
        try:
            for n, rel in enumerate(rels, 1):
                try:
                    r = proc.process(rel)
                    for t in TABLES:
                        rows[t].extend(r[t])
                except Exception as e:
                    rows["processing_errors"].append({"run_name": info["run_name"], "candidate_key": rel,
                                                      "file": None, "stage": "candidate",
                                                      "error": f"{type(e).__name__}: {e}"[:500]})
                if n % 25 == 0 or n == len(rels):
                    el = time.time() - t0
                    print(f"{batch['batch_id']}: {n}/{len(rels)} candidates, {el / 60:.1f} min, "
                          f"ETA {el / n * (len(rels) - n) / 60:.1f} min, stats {dict(proc.extractor.stats)}")
        finally:
            proc.close()
            shutil.rmtree(tmpdir, ignore_errors=True)

        for t in TABLES:
            if t == "document_pages" and not params["write_page_text"]:
                continue
            write_parquet(rows[t], schemas[t], parts / t / f"{batch['batch_id']}.parquet")
        if proc.missing_langs:
            print(f"Language packs not installed (fell back to what is installed): {dict(proc.missing_langs)}")
            (parts / "_missing_langs").mkdir(parents=True, exist_ok=True)
            (parts / "_missing_langs" / f"{batch['batch_id']}.json").write_text(json.dumps(proc.missing_langs))
        done_marker.parent.mkdir(parents=True, exist_ok=True)
        done_marker.write_text(json.dumps({"seconds": round(time.time() - t0, 1), "started": started,
                                           "finished": time.time(), "stats": dict(proc.extractor.stats)}))
        return batch["batch_id"]

    @task(trigger_rule="all_done")
    def merge_outputs(finished, info: dict, **context):
        """Combine all batches into the final Parquet files, README and summary."""

        import pyarrow as pa
        import pyarrow.parquet as pq

        params = context["params"]
        schemas = build_schemas()
        run_dir = Path(info["run_dir"])
        out = Path(info["out_dir"])
        parts = out / "_parts"
        plan = json.loads((out / "_work" / "plan.json").read_text("utf-8"))
        done = {p.name for p in (parts / "_done").glob("batch_*")} if (parts / "_done").exists() else set()
        missing_batches = [b["batch_id"] for b in plan if b["batch_id"] not in done]
        complete = not missing_batches

        def read_parts(table):
            files = sorted((parts / table).glob("batch_*.parquet")) if (parts / table).exists() else []
            if not files:
                return schemas[table].empty_table()
            return pa.concat_tables([pq.read_table(f, schema=schemas[table]) for f in files])

        counts = {}
        for table in ("candidates", "documents", "affidavit_fields"):
            t = read_parts(table)
            pq.write_table(t, out / f"{table}.parquet", compression="zstd", row_group_size=100_000)
            counts[table] = t.num_rows

        # page text stays a folder of Parquet files (hard links, no copying)
        pages_dir = out / "document_pages"
        shutil.rmtree(pages_dir, ignore_errors=True)
        pages_dir.mkdir()
        n_pages, page_methods = 0, Counter()
        for f in sorted((parts / "document_pages").glob("batch_*.parquet")) if (parts / "document_pages").exists() else []:
            try:
                os.link(f, pages_dir / f.name)
            except OSError:
                shutil.copy2(f, pages_dir / f.name)
            pf = pq.ParquetFile(f)
            n_pages += pf.metadata.num_rows
            for v in pf.read(columns=["method"]).column("method").to_pylist():
                page_methods[v] += 1
        counts["document_pages"] = n_pages

        # quality tables
        quality = out / "quality"
        quality.mkdir(exist_ok=True)
        errors = read_parts("processing_errors")
        pq.write_table(errors, quality / "processing_errors.parquet", compression="zstd")
        counts["processing_errors"] = errors.num_rows

        data = run_dir / "_data"
        if (data / "verification_report.csv").exists():
            with open(data / "verification_report.csv", encoding="utf-8-sig") as fh:
                vrows = [{"election": r.get("election"), "election_type": r.get("election_type"),
                          "state": r.get("state"), "phase": r.get("phase"), "constituency": r.get("constituency"),
                          "site_total": safe_int(r.get("site_total")), "collected": safe_int(r.get("collected")),
                          "ok": str(r.get("ok")).lower() == "true"} for r in csv.DictReader(fh)]
            pq.write_table(pa.Table.from_pylist(vrows, schema=pa.schema([
                ("election", pa.string()), ("election_type", pa.string()), ("state", pa.string()),
                ("phase", pa.string()), ("constituency", pa.string()), ("site_total", pa.int64()),
                ("collected", pa.int64()), ("ok", pa.bool_())])), quality / "verification.parquet")
            counts["verification"] = len(vrows)

        def file_list(name, cols):
            rows = []
            if (data / name).exists():
                for line in open(data / name, encoding="utf-8", errors="replace"):
                    c = line.rstrip("\n").split("\t")
                    if len(c) >= 2 and c[0].endswith((".pdf", ".jpg", ".jpeg", ".png")):
                        p = c[0]
                        rel = os.path.relpath(p, run_dir) if os.path.isabs(p) else p
                        rows.append({"file": rel, "url": c[1], cols: c[2] if len(c) > 2 else None})
            return rows
        for name, table, col in (("unavailable_on_site.txt", "unavailable_files", "reason"),
                                 ("failed_downloads.txt", "failed_downloads", "error")):
            rows = file_list(name, col)
            pq.write_table(pa.Table.from_pylist(rows, schema=pa.schema(
                [("file", pa.string()), ("url", pa.string()), (col, pa.string())])), quality / f"{table}.parquet")
            counts[table] = len(rows)

        # summary
        docs = pq.read_table(out / "documents.parquet",
                             columns=["availability", "ocr_pages", "text_layer_pages", "garbled_pages", "failed_pages",
                                      "from_cache", "processing_seconds", "ocr_language", "error"]).to_pylist()
        missing_langs = Counter()
        for f in (parts / "_missing_langs").glob("*.json") if (parts / "_missing_langs").exists() else []:
            missing_langs.update(json.loads(f.read_text()))
        markers = [json.loads((parts / "_done" / b).read_text()) for b in done]
        batch_seconds = [mk.get("seconds", 0) for mk in markers]
        wall_hours = ((max(mk["finished"] for mk in markers) - min(mk["started"] for mk in markers)) / 3600
                      if markers and all("started" in mk for mk in markers) else None)
        ocr_pages = sum(d["ocr_pages"] or 0 for d in docs)
        fresh_ocr = sum(d["ocr_pages"] or 0 for d in docs if not d["from_cache"] and d["ocr_pages"])
        summary = {
            "run_folder": str(run_dir),
            "processed_at": info["processed_at"],
            "complete": complete,
            "missing_batches": missing_batches,
            "rows": counts,
            "documents_by_availability": dict(Counter(d["availability"] for d in docs)),
            "documents_unreadable": sum(1 for d in docs if d["error"]),
            "pages_by_method": dict(page_methods),
            "ocr_pages": ocr_pages,
            "garbled_text_pages_fixed_by_ocr": sum(d["garbled_pages"] or 0 for d in docs),
            "documents_from_cache": sum(1 for d in docs if d["from_cache"]),
            "ocr_pages_done_this_run": fresh_ocr,
            "processing_wall_hours": round(wall_hours, 3) if wall_hours is not None else None,
            "ocr_pages_per_hour": round(fresh_ocr / wall_hours) if fresh_ocr and wall_hours else None,
            "ocr_languages_used": dict(Counter(d["ocr_language"] for d in docs if d["ocr_language"])),
            "language_packs_missing": dict(missing_langs),
            "batch_task_hours_total": round(sum(batch_seconds) / 3600, 2),
            "settings": {k: params.get(k) for k in ("ocr_mode", "ocr_languages", "ocr_dpi", "max_pages_per_pdf",
                                                    "last_pages_per_pdf", "election_filter", "state_filter")},
            "parallel_tasks": PARALLEL_TASKS, "ocr_threads_per_task": OCR_THREADS_PER_TASK,
        }
        (out / "summary.json").write_text(json.dumps(summary, indent=2, ensure_ascii=False), "utf-8")
        _write_readme(out, schemas, summary)

        # <scraper dir>/latest_processed -> this folder
        link = run_dir.parent / "latest_processed"
        try:
            tmp = run_dir.parent / ".latest_processed.tmp"
            if tmp.is_symlink() or tmp.exists():
                tmp.unlink()
            os.symlink(out, tmp)
            os.replace(tmp, link)
        except OSError as e:
            print(f"Could not update {link}: {e}")

        if complete:
            shutil.rmtree(parts, ignore_errors=True)
            shutil.rmtree(out / "_work", ignore_errors=True)
        else:
            print(f"Batches not finished: {missing_batches}. Clear them and then this task to complete the output.")

        print("")
        print("=" * 70)
        print("ECI AFFIDAVIT PROCESSING " + ("COMPLETE" if complete else "INCOMPLETE"))
        print("=" * 70)
        for k, v in summary.items():
            if k not in ("settings", "missing_batches"):
                print(f"{k:34s}: {v}")
        print(f"{'output':34s}: {out}")
        print("=" * 70)
        return summary

    info = prepare()
    batches = plan_batches(info)
    finished = process_batch.partial(info=info).expand(batch=batches)
    merge_outputs(finished, info)


def _write_readme(out: Path, schemas: dict, summary: dict):
    lines = [
        "# ECI candidate affidavits - processed data",
        "",
        f"Source run: `{summary['run_folder']}`  ",
        f"Processed: {summary['processed_at']}  ",
        f"Complete: {summary['complete']}",
        "",
        "## Files",
        "",
        "| File | Rows | Contents |",
        "|---|---|---|",
    ]
    files = [("candidates.parquet", "candidates"), ("documents.parquet", "documents"),
             ("document_pages/", "document_pages"), ("affidavit_fields.parquet", "affidavit_fields"),
             ("quality/processing_errors.parquet", "processing_errors"),
             ("quality/verification.parquet", "verification"),
             ("quality/unavailable_files.parquet", "unavailable_files"),
             ("quality/failed_downloads.parquet", "failed_downloads")]
    for fname, table in files:
        lines.append(f"| `{fname}` | {summary['rows'].get(table, 0):,} | {TABLE_DESCRIPTIONS[table]} |")
    lines += ["", "Join the tables on `candidate_key` (or `nomination_id`); documents and pages also on `doc_id`.", ""]
    for table in ("candidates", "documents", "document_pages", "affidavit_fields", "processing_errors"):
        lines += [f"## {table}", "", TABLE_DESCRIPTIONS[table], "", "| Column | Type | Description |", "|---|---|---|"]
        for field in schemas[table]:
            desc = (field.metadata or {}).get(b"description", b"").decode()
            lines.append(f"| `{field.name}` | {field.type} | {desc} |")
        lines.append("")
    lines += [
        "## Reading the data",
        "",
        "```python",
        "import pandas as pd",
        "cands = pd.read_parquet('candidates.parquet')",
        "docs  = pd.read_parquet('documents.parquet')",
        "pages = pd.read_parquet('document_pages/')      # whole folder",
        "```",
        "",
        "```sql",
        "-- DuckDB",
        "SELECT state_name, party_name, count(*) FROM 'candidates.parquet' GROUP BY ALL ORDER BY 3 DESC;",
        "SELECT * FROM 'document_pages/*.parquet' WHERE text ILIKE '%criminal%' LIMIT 20;",
        "```",
        "",
        "```python",
        "# Spark / Databricks",
        "spark.read.parquet('/path/to/_processed/document_pages').createOrReplaceTempView('pages')",
        "```",
        "",
        "Notes: text from OCR contains reading errors - check `ocr_confidence` (0-100). "
        "`affidavit_fields` holds keyword snippets, not verified values.",
    ]
    (out / "README.md").write_text("\n".join(lines) + "\n", "utf-8")
