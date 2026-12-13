# Flight of Passage, Live 🎢

[![The live page](docs/cover.png)](https://flight-of-passage-live.vercel.app/)

**When one ride breaks down, where does everyone go?**

The Disney app tells you how long a line is right now. It can't tell you what happens to the rest of the park when a ride stops. I waited three hours for Flight of Passage once, and part of the reason was a breakdown somewhere else that sent everyone my way. So I built a pipeline that watches every ride at Animal Kingdom every 10 minutes, catches when one goes down, and measures how far the crowd ripples into the other lines.

It's the same question I care about in any system: when one piece fails, what does it do to everything around it?

🌐 **[Live page](https://flight-of-passage-live.vercel.app/)** · 🌊 **[Ripple SQL](pipeline/sql/ripple.sql)** · 🧪 **[All SQL](pipeline/sql/)** · ⚡ **[PySpark](spark/silver_spark.py)** · 🌀 **[Airflow](dags/fop_dag.py)** · 👩‍💻 **[My other projects](https://lalithya-website.vercel.app)**

## 🌊 What a breakdown does to the park

Every closure in the middle of a ride's day is caught and sorted into one of three kinds, so a lunch break or a thunderstorm isn't mistaken for a breakdown:

| Kind | How it's spotted |
|---|---|
| 🔴 **Breakdown** | Closes mid-day at a time it doesn't usually close |
| 🕐 **Scheduled break** | Closes around the same time on 2+ other days |
| ⛈️ **Park-wide pause** | 3+ rides close within the same 10 minutes |

For every breakdown of 20+ minutes, each other line is compared with **its normal wait at that same time on other days**. That way a line that always grows mid-morning isn't counted as a ripple.

On the live page you can pick any breakdown and watch the ripple play out: a chart of how far each nearby line sits above its normal wait, every 10 minutes, from 30 minutes before the ride goes down to an hour after it reopens ([`ripple_timeline.sql`](pipeline/sql/ripple_timeline.sql)).

| Breakdown | Biggest ripple | Next biggest |
|---|---|---|
| **Expedition Everest**, Mon Nov 30, 80 min | Flight of Passage **+15 min** (55 → 85) | Disney Pals meet and greet **+14 min** (15 → 40) |
| **Expedition Everest**, Tue Dec 1, 30 min | Disney Pals meet and greet **+15 min** | Na'vi River Journey **+11 min** |
| **Na'vi River Journey**, Sat Nov 28, 35 min | Expedition Everest **+8 min** (10 → 30) | Kali River Rapids **+5 min** (5 → 25) |

🧠 **The takeaway so far:** when a big thrill ride goes down, the crowd doesn't spread evenly. It piles into the next big headliner and the easy walk-on nearby, while some lines actually get *shorter*, because people leave the area. One week of data is only a few breakdowns, so the live page keeps adding new ones as they happen.

## 📊 When to ride

The pipeline has been running since **November 26, 2026**. Numbers below are from the first five park days, up to November 30.

| | |
|---|---|
| Pipeline runs | **436** |
| Failed runs | **0** |
| Ride readings collected | **9,156** |
| Busiest day (Sunday, Nov 29) | **72 min** average Flight of Passage wait, peaking at **115 min** |
| Quietest day (Saturday, Nov 28) | **39 min** average |
| Best hour vs. the day's peak (Nov 30) | **23 min vs. 85 min**, about **73% shorter** 🎉 |

The peak moves around (anywhere from 10 AM to 5 PM), but the line almost always eases mid-afternoon, and Sunday's average was nearly double Saturday's.

---

## 🏗️ How it works

```
 Queue-Times API ──► 🥉 Bronze ──► 🥈 Silver ──► 🥇 Gold ──► 🌐 Live page
   (every 10 min)     raw JSON      clean CSV     SQL tables    reads gold JSON
                      never edited  deduped,      best hour,
                                    typed, flagged heatmap, ripples
```

| Layer | Path | What it holds |
|---|---|---|
| 🥉 **Bronze** | `data/bronze/YYYY-MM-DD/HHMMSS.json` | The feed exactly as received, with fetch time and HTTP status. Never edited, so I can always rebuild everything downstream. |
| 🥈 **Silver** | `data/silver/waits/YYYY-MM-DD.csv` | One row per ride reading: deduplicated on ride + feed timestamp, converted to park-local time, labelled `closed` vs `open_no_wait` vs `open`, with stale and jump flags. |
| 🥇 **Gold** | `data/gold/*.json` | Today's wait curves, each day's best hour, a weekday × half-hour heatmap, and every closure with its ripple, built in **SQL (DuckDB)**, plus the live board and a run log of every quality check. |

| Stage | Skills | Where to look |
|---|---|---|
| Schedule | GitHub Actions, self-restarting runs every 10 minutes, concurrency control | `.github/workflows/collect.yml` |
| Collect | REST API, raw snapshot storage, schema tracking | `pipeline/collect.py` |
| Clean | Deduplication, time zones, data typing, anomaly flags | `pipeline/build.py` |
| Model | SQL: window functions, gaps-and-islands, baselines, `arg_min`/`arg_max` | `pipeline/sql/` |
| Ripple | Outage detection and classification, effect vs. a same-time baseline | `pipeline/sql/outages.sql`, `ripple.sql` |
| Test | Data quality checks and a pass/fail gate | `pipeline/check.py` |
| Scale | PySpark, Parquet partitioned by park day | `spark/silver_spark.py` |
| Orchestrate | Airflow DAG with retries and backoff | `dags/fop_dag.py` |
| Share | Vanilla JS + SVG charts reading gold JSON live | `site/index.html` |

**My favourite query** is the ripple. Each ride's wait is first turned into "minutes above normal" by subtracting its average at that same 10 minute slot on every other day. Then the ripple is how much that number jumps once a breakdown starts:

```sql
-- how far above normal is this line, right now?
s.wait - (SELECT avg(n.wait) FROM slots n
          WHERE n.ride_id = s.ride_id AND n.slot = s.slot
            AND n.park_date <> s.park_date) AS vs_normal
...
-- extra minutes = above normal during the breakdown, minus above normal just before it
avg(vs_normal) FILTER (WHERE is_during)
  - avg(vs_normal) FILTER (WHERE is_before) AS extra_min
```

Finding the outages themselves is a gaps-and-islands problem: a running count of open readings groups each unbroken run of `closed` readings into one closure, which then gets labelled by whether it repeats on other days or happens to several rides at once.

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
- **Not every closure is a failure.** My first version called Everest's 80 minute outage a scheduled break, because it happened to start near a closure from another day. Requiring a pattern on 2+ other days fixed it.
- **Measure against normal, not against zero.** Lines grow every morning anyway. Comparing each line to its own usual wait at that time is what makes the ripple a real effect instead of a time-of-day pattern.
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
