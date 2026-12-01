# CMS Hospital Data Ingestion Pipeline

A daily incremental pipeline. It pulls the **Hospitals** datasets from the CMS Provider Data API,
standardizes CSV headers to `snake_case`, and re-downloads only the datasets that changed.

**Stack:** Python 3.9+ · `requests` · standard library only (no cloud services). Runs on Windows or Linux.

```bash
pip install -r requirements.txt
python cms_pipeline.py --workers 5
python cms_pipeline.py --full-refresh   # ignore state, re-download all
python -m unittest -v                   # header-cleaning tests
```

---

## Pipeline at a glance

```mermaid
flowchart TD
    S([⏰ Scheduler<br/>daily 06:00 ET]) --> A

    subgraph EXTRACT
    A[1 · Fetch metadata<br/>CMS metastore API] --> B[2 · Filter<br/>theme = Hospitals]
    end

    subgraph PLAN
    B --> C[3 · Compare with state.json<br/>new / changed / failed / missing?]
    end

    subgraph LOAD
    C -->|changed| D[4 · Download + clean headers<br/>5 parallel workers]
    C -->|unchanged| K[Skip]
    end

    subgraph COMMIT
    D --> E[5 · Update state.json<br/>+ run summary]
    K --> E
    end

    E --> R{Failures?}
    R -->|none| OK([✅ Done])
    R -->|yes| AL([📧 Email alert])

    A -. API down after 3 retries .-> AL
    B -. 0 Hospitals datasets .-> AL
```

---

## Step by step

### Step 1 · Fetch metadata
| | |
|---|---|
| **Problem** | The API can be slow or down, or it can return a broken or changed response. |
| **Solution** | GET `/metastore/schemas/dataset/items` with a **30s timeout** and **3 retries with backoff** (2s → 4s → 8s) on timeouts, 5xx and 429 errors. Check that the response is a **non-empty list** and that each item has `identifier`, `modified` and `downloadURL`. Bad items are logged and skipped. |
| **Note** | No pagination: one call returns all ~239 datasets (about 1 MB). |

### Step 2 · Filter Hospitals
| | |
|---|---|
| **Problem** | If CMS renames the theme or changes the schema, the filter returns 0 results and the job "succeeds" without doing anything. |
| **Solution** | Keep items where `"Hospitals" in theme`. **If the count is 0, fail the run** (exit code 1 and send an alert). We don't retry here: an empty result points to a data or schema change, and retrying won't fix that. Also warn if the count drops by more than 50% compared with the last run (today the count is 77). |

### Step 3 · Decide what to download
| | |
|---|---|
| **Problem** | Re-downloading 426 MB every day wastes time and bandwidth and puts unnecessary load on CMS. |
| **Solution** | Compare each dataset with `state.json`: |

| Condition | Action |
|---|---|
| New dataset (not in state) | ⬇ Download |
| `modified` date changed | ⬇ Download |
| `downloadURL` changed (CMS re-published the file) | ⬇ Download |
| Last attempt failed | ⬇ Retry |
| Output file missing on disk | ⬇ Re-download |
| Otherwise | ⏭ Skip |
| In state but no longer in the CMS catalog | ⚠ Warn, keep the file (never auto-delete) |

Rules are checked top to bottom and the first match wins. Each decision is logged with its reason,
e.g. `uk3n-au7a DOWNLOAD modified changed 2026-07-01 -> 2026-10-19`.
`--full-refresh` ignores the state and re-downloads everything (for backfills or recovery).

### Step 4 · Download + transform (parallel)
| | |
|---|---|
| **Problem** | Downloading 77 files one after another is slow, but too much parallelism overloads a public API. One bad file shouldn't stop the run. |
| **Solution** | `ThreadPoolExecutor`, **5 workers by default** (min 1, max 10). The work is network-bound, so threads are enough. Each file is **streamed** to disk in chunks (the 173 MB file never sits fully in memory) and written to `.tmp`. The **header row only** is rewritten and the file is then renamed into place, which is atomic, so there are no half-written CSVs. Each file gets 3 retries, and a file that fails doesn't affect the others. |
| **Header rule** | lowercase → remove `'` and `’` → non-alphanumerics to `_` → collapse `__` → strip leading and trailing `_`  <br/>`Patients’ rating of the facility (%)` → `patients_rating_of_the_facility` |

### Step 5 · Update state
| | |
|---|---|
| **Problem** | A crash in the middle of the run could corrupt the state file, and if failures were recorded as successes, the next run would skip those datasets. |
| **Solution** | A success stores the new `modified` and `downloadURL` and resets `fail_count`. A failure **keeps the last good values**, sets `status: failed` and increments `fail_count`, so the next run retries it. State is saved atomically (temp file + `os.replace`), even when the run fails. Every run appends one line to `logs/runs.jsonl` (audit trail) and logs a summary: `SUMMARY status=success found=77 downloaded=3 skipped=74 failed=0 duration=1.1s` |

```json
"48nr-hqxx": {
  "modified": "2026-10-19",
  "download_url": "https://…/ASCQR_OAS_CAHPS_BY_ASC.csv",
  "downloaded_at": "2026-12-01T11:00:05Z",
  "file": "output/48nr-hqxx.csv",
  "status": "success",
  "fail_count": 0,
  "last_error": ""
}
```
Full example: [`sample_output/state_example.json`](sample_output/state_example.json)

### What happens when a download fails
1. The file is retried **3 times** in the same run (2s → 4s backoff). 4xx errors other than 429 are not retried.
2. If it still fails, partial files are deleted, the old good file stays in place, and the other datasets carry on.
3. State records `status: failed` and `fail_count`. The **next run retries it automatically**.
4. After **3 failed runs in a row**, an alert email is sent.
5. If **every** download fails (at least 3 tried), it's treated as an outage: exit code `1` plus an alert.

---

## Safeguards

| Risk | Safeguard |
|---|---|
| API hangs | 30s connect/read timeout |
| Temporary outage or rate limit | 3 retries with exponential backoff (5xx, 429, timeouts) |
| Permanent errors (403/404) | Not retried: they fail fast with a clear log line. (CMS's firewall returns 403 for custom User-Agents, so the default one is used) |
| Schema change | Check required fields, and fail if 0 Hospitals datasets are found |
| Partial or corrupt file | Stream to `.part`, transform to `.tmp`, rename atomically. Reject empty files, HTML error pages, and truncated downloads (wire bytes vs `Content-Length`, gzip-aware) |
| Every download fails | Treated as a systemic problem (network, outage or bug) when at least 3 were tried: exit 1 and alert |
| Encoding quirks | Strips UTF-8 BOM from the header and falls back to cp1252. Data rows are copied as raw bytes, so they can't be mangled |
| Name collisions after cleaning | Blank headers become `column_N`, duplicates get `_2`, `_3` |
| Corrupt state file | Atomic write. If state can't be read, back it up and do a full reload |
| Two runs overlapping | Lock file (`.pipeline.lock`, created atomically), so a second run exits immediately. A lock older than 6h is treated as left by a crash and removed |
| Email server down | Alert failures are logged, never crash the pipeline |
| Unexpected bug | Caught at the top level: logged with traceback, alert sent, state saved, exit 1 |
| One bad dataset | Isolated per thread, so the rest still finish |
| Large files / memory | Chunked streaming |
| Server overload | Parallelism capped at 10 workers |
| Re-running by accident | Idempotent: a second run skips everything that hasn't changed |

---

## Runtime and capacity

| Scenario | Files | Data | Expected time (5 workers) |
|---|---|---|---|
| **First run** (full load) | 77 | ~426 MB on disk | **2.5–5 sec measured** (CMS sends gzip, so far fewer bytes travel over the network); allow a few minutes on a slow link |
| **Typical day** (no change) | 0 | ~1 MB metadata | **0.4 sec measured** |
| **CMS refresh day** | ~60 | ~350 MB | ~5 sec |

Measured on 2026-12-01 with 5 workers. The largest file (173 MB) takes about 3 seconds, so adding
more workers barely helps. 5 is the default because it's fast enough and polite to a public API.

---

## Scheduling

**When: daily at 06:00 ET**
- Early morning is off-peak for CMS servers.
- It picks up anything CMS published the previous business day.
- Fresh data is ready before analysts start work at about 9 AM, which leaves a 3-hour window to rerun if it fails.

**Why daily?** CMS refreshes quarterly or monthly, but not on fixed dates. A daily check costs under 10s when nothing has changed, so we never miss a refresh by more than a day.

- **Linux (cron):**
  ```
  CRON_TZ=America/New_York
  0 6 * * * cd /opt/cms-pipeline && .venv/bin/python cms_pipeline.py >> logs/cron.log 2>&1
  ```
- **Windows (Task Scheduler):** Create Basic Task → Daily 06:00 → Program `python` →
  Arguments `cms_pipeline.py` → Start in `C:\cms-pipeline` → enable "Run whether user is logged on or not".

---

## Alerts

Email through `smtplib` (standard library), configured with environment variables:
`SMTP_HOST`, `SMTP_PORT` (default 587, STARTTLS), `SMTP_USER`, `SMTP_PASS`, `ALERT_TO`.
If they aren't set, alerts are written to the log as `ALERT …` lines instead.

| Trigger | Severity | Exit code | Why |
|---|---|---|---|
| Metadata API down after all retries | 🔴 Email | 1 | Nothing can run |
| 0 Hospitals datasets found | 🔴 Email | 1 | Likely a schema change, so a human needs to look |
| Every download failed (≥ 3 tried) | 🔴 Email | 1 | Outage or bug, not a one-off |
| Unexpected crash | 🔴 Email | 1 | Bug in the pipeline |
| A dataset fails **3 runs in a row** | 🟠 Email | 0 | One-off errors happen; three in a row is a real problem |
| Last success more than **48 hours** ago | 🟠 Email | 0 | Machine was off or runs kept failing. (A scheduler that stops entirely can only be caught by an external monitor) |
| A dataset failed this run | 🟡 Log only | 0 | Retried automatically next run |

Exit code `1` means cron and Task Scheduler also mark the run as failed.

---

## Sample output
> **Full datasets are not committed, on purpose.** The 77 processed CSVs are about 408 MB, one file is 173 MB
> (over GitHub's 100 MB limit), and CMS updates them regularly. Run `python cms_pipeline.py` to rebuild
> all of them in `output/` in a few seconds. The samples below show the result.

Recorded on 2026-12-01 against the live CMS API. Failures in runs 4 and 8 were injected on purpose to show error handling.

| Log | What it shows | Result |
|---|---|---|
| [run1](sample_output/logs/run1_first_full_load.log) | First run, no state | 77 downloaded, 2.6s |
| [run2](sample_output/logs/run2_nothing_changed.log) | Run again immediately | **0 downloaded, 77 skipped**, 0.4s |
| [run3](sample_output/logs/run3_incremental_changes.log) | Date changed, URL changed, file deleted | exactly those 3 downloaded |
| [run4](sample_output/logs/run4_one_dataset_fails_3rd_time_alert.log) | One dataset fails for the 3rd run in a row | retried 3×, alert, others unaffected, `partial` |
| [run5](sample_output/logs/run5_failed_dataset_recovered.log) | Next run | failed dataset retried and recovered |
| [run6](sample_output/logs/run6_overlap_blocked_by_lock.log) | Second run while one is active | blocked by lock |
| [run7](sample_output/logs/run7_stale_data_alert_smtp_down.log) | Last success 3 days ago, email server down | stale alert attempted, run unaffected |
| [run8](sample_output/logs/run8_cms_outage_all_fail.log) | Simulated CMS outage | all 77 fail → exit 1, alert |
| [run9](sample_output/logs/run9_recovery_after_outage.log) | Next run after outage | all 77 recovered |

Also included:
- [`headers_before_after.md`](sample_output/headers_before_after.md): original vs cleaned header for 3 datasets
- [`csv/`](sample_output/csv): first 5 rows of 3 processed files
- [`state_example.json`](sample_output/state_example.json): the state file after a run

## Files
| File | Purpose |
|---|---|
| `cms_pipeline.py` | The pipeline (steps 1–5, safeguards, alerts) |
| `test_headers.py` | Unit tests for header cleaning |
| `output/`, `logs/`, `state.json` | Created at runtime (git-ignored) |
