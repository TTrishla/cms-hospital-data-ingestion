"""CMS Hospital Data Ingestion Pipeline.

Daily incremental job: fetch CMS dataset metadata, keep the Hospitals datasets,
download only the ones that changed, and convert CSV headers to snake_case.
See README.md for the full design.
"""
import argparse
import csv
import io
import json
import logging
import os
import re
import shutil
import smtplib
import sys
import threading
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timedelta, timezone
from email.message import EmailMessage
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple

import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

# ---------------------------------------------------------------- config
METASTORE_URL = "https://data.cms.gov/provider-data/api/1/metastore/schemas/dataset/items"
TIMEOUT = (10, 30)          # (connect, read) seconds
MAX_RETRIES = 3             # backoff: 2s -> 4s -> 8s
BACKOFF_FACTOR = 2
RETRY_STATUSES = (429, 500, 502, 503, 504)
REQUIRED_FIELDS = ("identifier", "modified", "distribution")
DOWNLOAD_TIMEOUT = (10, 60)
DOWNLOAD_ATTEMPTS = 3       # whole-file attempts (covers mid-stream drops)
CHUNK_SIZE = 1024 * 1024    # 1 MB streaming chunks
TARGET_THEME = "Hospitals"
DROP_WARN_RATIO = 0.5       # warn if dataset count falls by more than 50% vs last run
FAIL_ALERT_THRESHOLD = 3    # email when a dataset fails this many runs in a row
STALE_AFTER = timedelta(hours=48)   # email if no successful run for this long
STALE_LOCK_AFTER = timedelta(hours=6)
SYSTEMIC_MIN = 3            # all downloads failing is fatal only if at least this many were tried

# On AWS, WORK_DIR points at /tmp (the only writable folder in Lambda and Glue).
BASE_DIR = Path(os.environ.get("WORK_DIR") or Path(__file__).resolve().parent)
ON_AWS = bool(os.environ.get("BRONZE_BUCKET"))   # set by Terraform on the Lambda
LOG_DIR = BASE_DIR / "logs"
OUTPUT_DIR = BASE_DIR / "output"
STATE_FILE = BASE_DIR / "state.json"
RUNS_LOG = LOG_DIR / "runs.jsonl"
LOCK_FILE = BASE_DIR / ".pipeline.lock"

log = logging.getLogger("cms_pipeline")


class PipelineError(Exception):
    """Fatal error: the run cannot continue (exit code 1 + alert)."""


# ---------------------------------------------------------------- setup
def setup_logging() -> None:
    LOG_DIR.mkdir(exist_ok=True)
    fmt = logging.Formatter("%(asctime)s %(levelname)-7s %(threadName)-12s %(message)s")
    log.setLevel(logging.INFO)
    for handler in (logging.StreamHandler(sys.stdout),
                    logging.FileHandler(LOG_DIR / "pipeline.log", encoding="utf-8")):
        handler.setFormatter(fmt)
        log.addHandler(handler)


def build_session() -> requests.Session:
    """HTTP session with automatic retry + exponential backoff on transient errors."""
    retry = Retry(
        total=MAX_RETRIES,
        connect=MAX_RETRIES,
        read=MAX_RETRIES,
        status=MAX_RETRIES,
        backoff_factor=BACKOFF_FACTOR,
        status_forcelist=RETRY_STATUSES,
        allowed_methods=("GET", "HEAD"),
        respect_retry_after_header=True,
        raise_on_status=False,
    )
    session = requests.Session()
    session.mount("https://", HTTPAdapter(max_retries=retry, pool_maxsize=20))
    # Keep the default requests User-Agent: CMS's firewall returns 403 for
    # custom UA strings (verified 2026-12-01).
    return session


# ---------------------------------------------------------------- step 1
def _download_url(item: Dict[str, Any]) -> str:
    """First distribution's downloadURL, or '' if missing."""
    dists = item.get("distribution")
    if isinstance(dists, list) and dists and isinstance(dists[0], dict):
        return dists[0].get("downloadURL") or ""
    return ""


def fetch_metadata(session: requests.Session) -> List[Dict[str, Any]]:
    """Step 1: fetch the full dataset catalog and validate its shape.

    The endpoint is not paginated: one call returns every dataset.
    Raises PipelineError if the API is unreachable after retries or the
    response is not a non-empty JSON list.
    """
    log.info("Step 1: fetching metadata from %s", METASTORE_URL)
    try:
        resp = session.get(METASTORE_URL, timeout=TIMEOUT)
        resp.raise_for_status()
        data = resp.json()
    except requests.RequestException as exc:
        raise PipelineError(f"Metadata API unavailable after {MAX_RETRIES} retries: {exc}") from exc
    except ValueError as exc:
        raise PipelineError(f"Metadata response is not valid JSON: {exc}") from exc

    if not isinstance(data, list) or not data:
        raise PipelineError(f"Expected a non-empty JSON list, got {type(data).__name__} "
                            f"with {len(data) if hasattr(data, '__len__') else 0} items")

    valid, invalid = [], 0
    for item in data:
        if (isinstance(item, dict)
                and all(item.get(f) for f in REQUIRED_FIELDS)
                and _download_url(item)):
            valid.append(item)
        else:
            invalid += 1
            ident = item.get("identifier", "?") if isinstance(item, dict) else "?"
            log.warning("Skipping malformed metadata item: %s", ident)

    log.info("Step 1: %d datasets in catalog (%d valid, %d malformed skipped)",
             len(data), len(valid), invalid)
    return valid


# ---------------------------------------------------------------- state
def empty_state() -> Dict[str, Any]:
    return {"version": 1, "last_run": None, "datasets": {}}


def load_state(path: Path = STATE_FILE) -> Dict[str, Any]:
    """Load state.json. Missing file = first run. Corrupt file is backed up
    and replaced with an empty state, which triggers a safe full reload."""
    if not path.exists():
        log.info("No state file found: first run, full load")
        return empty_state()
    try:
        state = json.loads(path.read_text(encoding="utf-8"))
        if not isinstance(state, dict) or not isinstance(state.get("datasets"), dict):
            raise ValueError("unexpected structure")
        return state
    except (ValueError, OSError) as exc:
        backup = path.with_name(f"{path.name}.corrupt-{datetime.now(timezone.utc):%Y%m%dT%H%M%SZ}")
        shutil.copy2(path, backup)
        log.error("State file unreadable (%s); backed up to %s, doing full reload",
                  exc, backup.name)
        return empty_state()


# ---------------------------------------------------------------- step 2
def _themes(item: Dict[str, Any]) -> List[str]:
    """theme is normally a list of strings; tolerate a bare string too."""
    theme = item.get("theme") or []
    if isinstance(theme, str):
        theme = [theme]
    return [t.strip().lower() for t in theme if isinstance(t, str)]


def filter_hospitals(items: List[Dict[str, Any]], state: Dict[str, Any]) -> List[Dict[str, Any]]:
    """Step 2: keep datasets whose theme includes Hospitals.

    0 matches is fatal (likely a schema/theme change; retrying won't help).
    A >50% drop vs the last run is logged as a warning but not fatal.
    """
    target = TARGET_THEME.lower()
    hospitals = [item for item in items if target in _themes(item)]
    count = len(hospitals)

    if count == 0:
        raise PipelineError(f"0 datasets with theme '{TARGET_THEME}' found in "
                            f"{len(items)} items: possible API schema change")

    previous = (state.get("last_run") or {}).get("hospital_count")
    if previous and count < previous * (1 - DROP_WARN_RATIO):
        log.warning("Step 2: Hospitals dataset count dropped sharply: %d -> %d "
                    "(more than %d%%). Check whether CMS changed themes.",
                    previous, count, int(DROP_WARN_RATIO * 100))

    log.info("Step 2: %d '%s' datasets selected (last run: %s)",
             count, TARGET_THEME, previous if previous else "n/a")
    return hospitals


# ---------------------------------------------------------------- step 3
def output_path(identifier: str) -> Path:
    return OUTPUT_DIR / f"{identifier}.csv"


def download_reason(item: Dict[str, Any], prev: Optional[Dict[str, Any]],
                    full_refresh: bool = False) -> Optional[str]:
    """Return why this dataset must be downloaded, or None to skip it.

    Rules are checked in order; the first match wins.
    """
    if full_refresh:
        return "full refresh requested"
    if prev is None:
        return "new dataset"
    if prev.get("status") != "success":
        return f"retry (last attempt failed, fail_count={prev.get('fail_count', 0)})"
    if prev.get("modified") != item["modified"]:
        return f"modified changed {prev.get('modified')} -> {item['modified']}"
    if prev.get("download_url") != _download_url(item):
        return "downloadURL changed (file re-published)"
    # On AWS /tmp starts empty every run; the bronze copy in S3 is the record.
    if not ON_AWS and not output_path(item["identifier"]).exists():
        return "output file missing on disk"
    return None


def plan_downloads(hospitals: List[Dict[str, Any]], state: Dict[str, Any],
                   full_refresh: bool = False
                   ) -> Tuple[List[Tuple[Dict[str, Any], str]], List[str]]:
    """Step 3: split datasets into (to_download with reason, skipped ids)."""
    known = state["datasets"]
    to_download, skipped = [], []
    for item in hospitals:
        ident = item["identifier"]
        reason = download_reason(item, known.get(ident), full_refresh)
        if reason:
            to_download.append((item, reason))
            log.info("Step 3: %-10s DOWNLOAD  %s", ident, reason)
        else:
            skipped.append(ident)
            log.debug("Step 3: %-10s SKIP      unchanged since %s", ident, item["modified"])

    # Datasets CMS removed from the catalog: keep their files, just report.
    current = {item["identifier"] for item in hospitals}
    for ident in sorted(set(known) - current):
        log.warning("Step 3: %-10s no longer in CMS catalog (kept on disk, not deleted)", ident)

    log.info("Step 3: %d to download, %d unchanged (skipped)", len(to_download), len(skipped))
    return to_download, skipped


# ---------------------------------------------------------------- step 4
_APOSTROPHES = re.compile(r"['’‘`´]")
_NON_ALNUM = re.compile(r"[^a-z0-9]+")


def clean_header(name: str) -> str:
    """'Patients’ rating of the facility (%)' -> 'patients_rating_of_the_facility'.

    lowercase -> drop apostrophes (so "patients'" is not "patients_")
    -> every run of other non-alphanumerics becomes one '_' -> strip '_' ends.
    """
    name = _APOSTROPHES.sub("", name.strip().lower())
    return _NON_ALNUM.sub("_", name).strip("_")


def clean_headers(columns: List[str]) -> List[str]:
    """Clean every column; fill blanks and de-duplicate so names stay unique."""
    result, seen = [], {}
    for i, col in enumerate(columns, start=1):
        base = clean_header(col) or f"column_{i}"
        name, n = base, 1
        while name in seen:
            n += 1
            name = f"{base}_{n}"
        seen[name] = True
        result.append(name)
    return result


_thread_local = threading.local()


def thread_session() -> requests.Session:
    """One HTTP session per worker thread (requests.Session is not thread-safe)."""
    if not hasattr(_thread_local, "session"):
        _thread_local.session = build_session()
    return _thread_local.session


def _stream_to_file(url: str, dest: Path) -> int:
    """Stream a URL to disk in chunks. Returns bytes written; verifies length."""
    with thread_session().get(url, stream=True, timeout=DOWNLOAD_TIMEOUT) as resp:
        resp.raise_for_status()
        expected = int(resp.headers.get("Content-Length") or 0)
        written = 0
        with dest.open("wb") as f:
            for chunk in resp.iter_content(CHUNK_SIZE):
                f.write(chunk)
                written += len(chunk)
        # CMS serves gzip: Content-Length is the compressed size, so compare it
        # with the raw bytes received over the wire, not the decompressed size.
        received = resp.raw.tell()
    if written == 0:
        raise ValueError("empty file downloaded")
    if expected and received != expected:
        raise ValueError(f"truncated download: received {received} of {expected} bytes")
    return written


def _rewrite_header(src: Path, dest: Path) -> int:
    """Rewrite only the header row; copy data rows byte-for-byte. Returns column count."""
    with src.open("rb") as fin:
        raw = fin.readline()
        while raw.count(b'"') % 2:          # header cell with an embedded newline
            more = fin.readline()
            if not more:
                break
            raw += more
        try:
            text = raw.decode("utf-8-sig")
        except UnicodeDecodeError:
            text = raw.decode("cp1252")     # some government CSVs are Windows-encoded
        if text.lstrip().startswith("<"):
            raise ValueError("got HTML instead of CSV")
        columns = next(csv.reader([text]))
        if not columns or not any(c.strip() for c in columns):
            raise ValueError("missing header row")

        line_end = "\r\n" if raw.endswith(b"\r\n") else "\n"
        buf = io.StringIO()
        csv.writer(buf, lineterminator=line_end).writerow(clean_headers(columns))

        with dest.open("wb") as fout:
            fout.write(buf.getvalue().encode("utf-8"))
            shutil.copyfileobj(fin, fout, CHUNK_SIZE)   # data rows untouched
    return len(columns)


def process_dataset(item: Dict[str, Any], reason: str) -> Dict[str, Any]:
    """Download + transform one dataset. Never raises: returns a result dict."""
    ident = item["identifier"]
    url = _download_url(item)
    final = output_path(ident)
    part = final.with_name(final.name + ".part")    # raw download
    tmp = final.with_name(final.name + ".tmp")      # transformed, before rename
    started = time.monotonic()
    error = ""

    for attempt in range(1, DOWNLOAD_ATTEMPTS + 1):
        try:
            size = _stream_to_file(url, part)
            n_cols = _rewrite_header(part, tmp)
            tmp.replace(final)                      # atomic on Windows and Linux
            secs = time.monotonic() - started
            log.info("Step 4: %-10s OK   %6.1f MB  %3d cols  %5.1fs  (%s)",
                     ident, size / 1e6, n_cols, secs, reason)
            return {"identifier": ident, "status": "success", "bytes": size,
                    "columns": n_cols, "seconds": round(secs, 1), "error": ""}
        except (requests.RequestException, ValueError, OSError, csv.Error) as exc:
            error = f"{type(exc).__name__}: {exc}"
            status = getattr(getattr(exc, "response", None), "status_code", None)
            if status and 400 <= status < 500 and status != 429:
                break                               # permanent error: don't retry
            if attempt < DOWNLOAD_ATTEMPTS:
                wait = BACKOFF_FACTOR ** attempt
                log.warning("Step 4: %-10s attempt %d/%d failed (%s); retrying in %ds",
                            ident, attempt, DOWNLOAD_ATTEMPTS, error, wait)
                time.sleep(wait)
        finally:
            part.unlink(missing_ok=True)            # never leave partial files behind
            tmp.unlink(missing_ok=True)

    log.error("Step 4: %-10s FAILED: %s", ident, error)
    return {"identifier": ident, "status": "failed", "bytes": 0, "columns": 0,
            "seconds": round(time.monotonic() - started, 1), "error": error}


def run_downloads(to_download: List[Tuple[Dict[str, Any], str]],
                  workers: int) -> List[Dict[str, Any]]:
    """Step 4: process datasets in parallel; one failure never stops the others."""
    if not to_download:
        log.info("Step 4: nothing to download")
        return []
    OUTPUT_DIR.mkdir(exist_ok=True)
    log.info("Step 4: downloading %d datasets with %d workers", len(to_download), workers)
    results = []
    with ThreadPoolExecutor(max_workers=workers, thread_name_prefix="worker") as pool:
        futures = [pool.submit(process_dataset, item, reason) for item, reason in to_download]
        for done, future in enumerate(as_completed(futures), start=1):
            results.append(future.result())
            if done % 10 == 0 or done == len(futures):
                log.info("Step 4: progress %d/%d", done, len(futures))
    return results


# ---------------------------------------------------------------- step 5
def utc_now() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def update_state(state: Dict[str, Any], to_download: List[Tuple[Dict[str, Any], str]],
                 results: List[Dict[str, Any]]) -> List[str]:
    """Step 5: record results per dataset. Returns ids that hit the alert threshold.

    Success -> store the new modified/downloadURL, reset fail_count.
    Failure -> keep the last good modified/URL (so the next run retries),
               set status=failed and increment fail_count.
    """
    items = {item["identifier"]: item for item, _ in to_download}
    now, alert_ids = utc_now(), []
    for r in results:
        ident, item = r["identifier"], items[r["identifier"]]
        entry = state["datasets"].setdefault(ident, {})
        entry["title"] = item.get("title", "")
        entry["last_attempt_at"] = now
        if r["status"] == "success":
            entry.update({
                "modified": item["modified"],
                "download_url": _download_url(item),
                "downloaded_at": now,
                "file": str(output_path(ident).relative_to(BASE_DIR).as_posix()),
                "bytes": r["bytes"],
                "columns": r["columns"],
                "status": "success",
                "fail_count": 0,
                "last_error": "",
            })
        else:
            entry["status"] = "failed"
            entry["fail_count"] = entry.get("fail_count", 0) + 1
            entry["last_error"] = r["error"]
            if entry["fail_count"] >= FAIL_ALERT_THRESHOLD:
                alert_ids.append(ident)
    return alert_ids


def save_state(state: Dict[str, Any], path: Path = STATE_FILE) -> None:
    """Atomic write: a crash mid-write can never leave a half-written state.json."""
    tmp = path.with_name(path.name + ".tmp")
    tmp.write_text(json.dumps(state, indent=2, sort_keys=True), encoding="utf-8")
    os.replace(tmp, path)


def append_run_log(summary: Dict[str, Any]) -> None:
    """One JSON line per run: an audit trail of every run, success or not."""
    with RUNS_LOG.open("a", encoding="utf-8") as f:
        f.write(json.dumps(summary) + "\n")


# ---------------------------------------------------------------- safeguards
class LockError(Exception):
    pass


def acquire_lock() -> None:
    """Create the lock file atomically; refuse to start if another run holds it.
    A lock older than STALE_LOCK_AFTER is assumed left by a crashed run."""
    try:
        age = datetime.now() - datetime.fromtimestamp(LOCK_FILE.stat().st_mtime)
        if age > STALE_LOCK_AFTER:
            log.warning("Removing stale lock file (%s old, previous run probably crashed)", age)
            LOCK_FILE.unlink()
    except FileNotFoundError:
        pass
    try:
        fd = os.open(LOCK_FILE, os.O_CREAT | os.O_EXCL | os.O_WRONLY)
    except FileExistsError:
        raise LockError(f"another run is in progress ({LOCK_FILE.name} exists)")
    with os.fdopen(fd, "w") as f:
        f.write(f"pid={os.getpid()} started={utc_now()}\n")


def release_lock() -> None:
    LOCK_FILE.unlink(missing_ok=True)


def send_alert(subject: str, body: str) -> None:
    """Email an alert via SMTP (env vars). Without SMTP config, log it instead.
    Alerting must never crash the pipeline, so all errors are caught."""
    subject = f"[CMS pipeline] {subject}"
    topic = os.environ.get("ALERT_TOPIC_ARN")
    if topic:                                   # on AWS: SNS emails the subscribers
        try:
            import boto3
            boto3.client("sns").publish(TopicArn=topic, Subject=subject[:100], Message=body)
            log.info("Alert published to SNS: %s", subject)
        except Exception as exc:                # alerting must never crash the run
            log.error("Could not publish alert to SNS (%s): %s", exc, subject)
        return
    host, to = os.environ.get("SMTP_HOST"), os.environ.get("ALERT_TO")
    if not (host and to):
        log.warning("ALERT (email not configured, set SMTP_HOST/ALERT_TO): %s | %s",
                    subject, body.replace("\n", " | "))
        return
    msg = EmailMessage()
    msg["Subject"], msg["To"] = subject, to
    msg["From"] = os.environ.get("SMTP_USER", "cms-pipeline@localhost")
    msg.set_content(body)
    try:
        with smtplib.SMTP(host, int(os.environ.get("SMTP_PORT", "587")), timeout=30) as smtp:
            smtp.starttls()
            if os.environ.get("SMTP_USER"):
                smtp.login(os.environ["SMTP_USER"], os.environ.get("SMTP_PASS", ""))
            smtp.send_message(msg)
        log.info("Alert email sent to %s: %s", to, subject)
    except (smtplib.SMTPException, OSError) as exc:
        log.error("Could not send alert email (%s): %s", exc, subject)


def check_staleness(state: Dict[str, Any]) -> None:
    """Alert if the last successful run is older than STALE_AFTER (machine off,
    scheduler paused, or several failed runs in a row)."""
    last = state.get("last_success_at")
    if not last:
        return
    age = datetime.now(timezone.utc) - datetime.strptime(
        last, "%Y-%m-%dT%H:%M:%SZ").replace(tzinfo=timezone.utc)
    if age > STALE_AFTER:
        send_alert("Data is stale",
                   f"Last successful run was {last} ({age.days}d {age.seconds // 3600}h ago).")


# ---------------------------------------------------------------- main
def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--workers", type=int, default=5, choices=range(1, 11),
                        metavar="1-10", help="parallel downloads (default 5)")
    parser.add_argument("--full-refresh", action="store_true",
                        help="ignore state and re-download every dataset")
    return parser.parse_args()


def run(args: argparse.Namespace, state: Dict[str, Any], summary: Dict[str, Any]) -> None:
    """Steps 1-5. Raises PipelineError on a fatal problem."""
    check_staleness(state)
    items = fetch_metadata(build_session())
    hospitals = filter_hospitals(items, state)
    to_download, skipped = plan_downloads(hospitals, state, args.full_refresh)
    results = run_downloads(to_download, args.workers)
    failed = [r for r in results if r["status"] != "success"]

    # Step 5: always record per-dataset results, even if the run turns out fatal.
    alert_ids = update_state(state, to_download, results)
    summary.update(found=len(hospitals), downloaded=len(results) - len(failed),
                   skipped=len(skipped), failed=len(failed),
                   failed_ids=[r["identifier"] for r in failed])
    state["last_run"] = {**summary, "hospital_count": len(hospitals)}
    save_state(state)
    log.info("Step 5: state saved (%d datasets tracked)", len(state["datasets"]))

    if alert_ids:
        lines = [f"{i}: failed {state['datasets'][i]['fail_count']} runs in a row, "
                 f"last error: {state['datasets'][i]['last_error']}" for i in alert_ids]
        send_alert(f"{len(alert_ids)} dataset(s) failing repeatedly", "\n".join(lines))
    if len(results) >= SYSTEMIC_MIN and len(failed) == len(results):
        raise PipelineError(f"all {len(results)} downloads failed: "
                            f"systemic problem (network, CMS outage or code bug)")


def main() -> int:
    args = parse_args()
    setup_logging()
    started = time.monotonic()
    summary: Dict[str, Any] = {"run_id": utc_now(), "status": "running"}

    try:
        acquire_lock()
    except LockError as exc:
        log.warning("Not starting: %s", exc)
        return 0

    exit_code, state = 0, empty_state()
    try:
        state = load_state()
        run(args, state, summary)
        summary["status"] = "partial" if summary.get("failed") else "success"
        state["last_success_at"] = summary["run_id"]
    except PipelineError as exc:
        summary.update(status="failed", error=str(exc))
        log.error("RUN FAILED: %s", exc)
        send_alert("Run failed", str(exc))
        exit_code = 1
    except Exception as exc:                        # unexpected bug: still alert
        summary.update(status="failed", error=f"{type(exc).__name__}: {exc}")
        log.exception("RUN CRASHED")
        send_alert("Run crashed", summary["error"])
        exit_code = 1
    finally:
        summary["duration_s"] = round(time.monotonic() - started, 1)
        # Keep hospital_count (from this run, or the last good one) for step 2's drop check.
        prev_count = (state.get("last_run") or {}).get("hospital_count")
        state["last_run"] = {"hospital_count": prev_count, **summary}
        try:
            save_state(state)
            append_run_log(summary)
        except OSError as exc:
            log.error("Could not write state/run log: %s", exc)
            exit_code = 1
        release_lock()
        log.info("SUMMARY run_id=%s status=%s found=%s downloaded=%s skipped=%s "
                 "failed=%s duration=%ss", summary["run_id"], summary["status"],
                 summary.get("found", 0), summary.get("downloaded", 0),
                 summary.get("skipped", 0), summary.get("failed", 0),
                 summary["duration_s"])
    return exit_code


if __name__ == "__main__":
    sys.exit(main())
