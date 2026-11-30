# 🎢✨ Flight of Passage, Live

### A real data pipeline that tracks every line in Disney's Animal Kingdom, every 10 minutes, so you never wait three hours again

I once waited **three hours** for Avatar Flight of Passage 😅 It was worth it (flying on a banshee over Pandora is still my favourite ride on Earth 🐉💙), but I promised myself never again. So I mapped the wait times and **cut my next wait in half**. This repo is that idea rebuilt as a real, always-on data pipeline: it collects the posted wait for every ride, cleans it through bronze, silver and gold layers, checks itself, and powers a live page that tells you the best hour to ride.

🌐 **[See it live](https://flight-of-passage-live.vercel.app/)** · 🗂️ **[The data](data/)** · 🧪 **[SQL](pipeline/sql/)** · ⚡ **[PySpark job](spark/silver_spark.py)** · 🌀 **[Airflow DAG](dags/fop_dag.py)** · 👩‍💻 **[More of my projects](https://lalithya-website.vercel.app)**

[![Flight of Passage, Live: the live page](docs/cover.png)](https://flight-of-passage-live.vercel.app/)

**Contents:** [Why I built this](#-why-i-built-this) · [What it found](#-what-it-found-so-far) · [How it works](#%EF%B8%8F-how-it-works) · [Quality checks](#%EF%B8%8F-quality-checks) · [The same pipeline, three ways](#-the-same-pipeline-three-ways) · [What I learned](#-what-i-learned) · [Run it yourself](#-run-it-yourself)

---

## 💫 Why I built this

Disney parks are where I fell in love with how technology can make people feel something. Behind every magical moment there's a mountain of data: queues, ride throughput, guest flow. I wanted to build the kind of pipeline that sits behind that magic, on real data, running for real, not a notebook that ran once.

The question was simple: **when should you actually get in line?** Answering it well takes everything a production data pipeline needs: a reliable schedule, raw data you never overwrite, careful cleaning, tests that catch a bad feed, and tables that a page (or a person) can trust.

---

## 📊 What it found (so far)

The pipeline has been running since **November 26, 2026**. Numbers below are from the first five park days, up to November 30.

| | |
|---|---|
| Pipeline runs | **436** |
| Failed runs | **0** |
| Ride readings collected | **9,156** |
| Readings held out by quality checks | **0** |
| Busiest day (Sunday, Nov 29) | **72 min** average Flight of Passage wait, peaking at **115 min** |
| Quietest day (Saturday, Nov 28) | **39 min** average |
| Best hour | **Mid-afternoon** on 3 of 4 full days (starting between 1:55 and 3:45 PM) |
| Best hour vs. the day's peak (Nov 30) | **23 min vs. 85 min**, about **73% shorter** 🎉 |

🧠 **The takeaway:** the peak moves around (anywhere from 10 AM to 5 PM), but the line almost always eases in the afternoon, and the day of the week matters even more: Sunday's average was nearly double Saturday's. Going mid-afternoon on a quieter day saves the most time. The live page updates these numbers every 10 minutes, and the weekday heatmap gets sharper every week.

---

## 🏗️ How it works

```
 Queue-Times API ──► 🥉 Bronze ──► 🥈 Silver ──► 🥇 Gold ──► 🌐 Live page
   (every 10 min)     raw JSON      clean CSV     SQL tables    reads gold JSON
                      never edited  deduped,      best hour,
                                    typed, flagged heatmap, board
```

| Layer | Path | What it holds |
|---|---|---|
| 🥉 **Bronze** | `data/bronze/YYYY-MM-DD/HHMMSS.json` | The feed exactly as received, with fetch time and HTTP status. Never edited, so I can always rebuild everything downstream. |
| 🥈 **Silver** | `data/silver/waits/YYYY-MM-DD.csv` | One row per ride reading: deduplicated on ride + feed timestamp, converted to park-local time, labelled `closed` vs `open_no_wait` vs `open`, with stale and jump flags. |
| 🥇 **Gold** | `data/gold/*.json` | Today's wait curves, each day's best hour, and a weekday × half-hour heatmap, built in **SQL (DuckDB)**, plus the live board and a run log of every quality check. |

| Stage | Skills | Where to look |
|---|---|---|
| Schedule | GitHub Actions, self-restarting runs every 10 minutes, concurrency control | `.github/workflows/collect.yml` |
| Collect | REST API, raw snapshot storage, schema tracking | `pipeline/collect.py` |
| Clean | Deduplication, time zones, data typing, anomaly flags | `pipeline/build.py` |
| Model | SQL: window functions, `arg_min`/`arg_max`, aggregation | `pipeline/sql/` |
| Test | Data quality checks and a pass/fail gate | `pipeline/check.py` |
| Scale | PySpark, Parquet partitioned by park day | `spark/silver_spark.py` |
| Orchestrate | Airflow DAG with retries and backoff | `dags/fop_dag.py` |
| Share | Vanilla JS + SVG charts reading gold JSON live | `site/index.html` |

**My favourite query** finds the best hour to ride with a window that looks one hour ahead from every reading:

```sql
avg(wait_min) OVER w AS win_avg   -- average wait over the next hour
...
WINDOW w AS (PARTITION BY park_date ORDER BY m
             RANGE BETWEEN CURRENT ROW AND 60 FOLLOWING)
```

---

## 🛡️ Quality checks

A pipeline is only as good as the data it refuses to trust. Every run checks for:

- ⏰ **Late runs:** gaps of more than 15 minutes between runs
- 🔁 **Duplicate snapshots:** the feed didn't refresh
- 🧊 **Stale feed:** waits frozen for 20+ minutes while rides are open
- ❌ **Failed fetches** and 🧬 **schema changes** in the API response
- 📉 **Ride count swings:** rides suddenly appearing or disappearing
- 🚀 **Impossible jumps:** a wait moving 60+ minutes between readings, which is held out of gold

`pipeline/check.py` exits non-zero when the latest run failed or the schema changed, so any scheduler can alert on it.

---

## 🔁 The same pipeline, three ways

I wanted to prove the logic, not just the tool, so I built the cleaning step more than once and checked that they agree:

| Version | What it is | Check |
|---|---|---|
| 🐍 **Python + SQL** | What runs live every 10 minutes | The source of truth |
| ⚡ **PySpark** | Parse, explode, window-based dedupe, two-pass jump detection, Parquet by park day | **Matches the Python output row for row** (3,759 rows, 0 differences) |
| 🌀 **Airflow** | `fetch_bronze >> build_silver_gold >> [quality_gate, publish]`, every 10 minutes, retries with backoff | Loads cleanly in Airflow 3.4 |

---

## 💡 What I learned

- **Schedulers aren't promises.** GitHub's built-in schedule ran far less often than every 10 minutes, so I made each run queue the next one and kept the schedule as a backup. The pipeline even measures its own lateness.
- **Keep the raw data forever.** Because bronze is never edited, every fix to my cleaning logic could be replayed over all past data in seconds.
- **A spike isn't always real.** My first jump detector flagged the *normal* reading right after a bad spike. Comparing against the last believable reading instead fixed it, and the PySpark version caught that difference for me.
- **Small data still deserves real engineering.** Thousands of rows, but the same habits as millions: layers, tests, idempotent runs and one source of truth.

---

## 🛠️ Run it yourself

Python 3.10+:

```bash
pip install -r requirements.txt
python pipeline/collect.py     # 🥉 grab one bronze snapshot
python pipeline/build.py       # 🥈 silver in Python, 🥇 gold in SQL
python pipeline/check.py       # 🛡️ quality gate
spark-submit spark/silver_spark.py data/bronze out/silver   # ⚡ optional, needs PySpark
```

Then open `site/index.html` with any local server.

---

Wait times [Powered by Queue-Times.com](https://queue-times.com/). Posted waits are the park's own estimates. This is an independent fan project, not affiliated with or endorsed by The Walt Disney Company.

Made with 💙 and a lot of time spent in lines by **Lalithya Raavi** · Systems Design Engineering, University of Waterloo · 🌐 [lalithya-website.vercel.app](https://lalithya-website.vercel.app)
