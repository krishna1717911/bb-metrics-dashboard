"""Performance history: p50 / p90 / p99 of every simulator and builder timing,
per builder, over weeks, with each deploy marked on the chart.

Asked on the 2026-12-01 call (Jas, Emmanuel): when a simulator or builder
change goes out -- ours or alci's -- we need to see whether probe, extend,
check, commit got faster or slower against how that builder has performed
historically, today vs yesterday vs the day before, and at exactly which
deploy it moved.

Where the numbers come from
  * Simulator: Influx `sim-probe` / `sim-extend` / `sim-check` / `sim-commit`
    `body_us`, tagged by `host_id` only. The builder's own
    `simulation/connected` event names the host it talks to, so the
    builder -> simulator mapping is read from the data, not configured.
  * Builder: ClickHouse `bifrost_latency_metrics`, metric
    `bb_sched_phase_us`, one row per scheduler phase (`entity_kind`).

Neither store keeps much: Influx 30 days, `bifrost_latency_metrics` 7 days,
and a 30-day percentile query over a busy host takes minutes. So a
background thread rolls both into hourly and daily p50/p90/p99 rows in
cache/perfhist.sqlite3 (complete days once, the current day every cycle).
The page reads only that file, and history keeps growing past both
retentions.

Deploy markers
  * builder restart -- the first `simulation/connected` of a new `run_id`;
  * simulator reconnect -- another `simulation/connected` in the same run
    (the simulator restarted under a running builder);
  * simulator build -- Influx `validator-new`, whose `version` carries
    `src:<commit>` (written by the simulator at start; present from
    2026-11-28);
  * a deployments.csv row for that builder, when CI wrote one, labels the
    restart it sits next to.
Markers are stored too, so they outlive bifrost_events' 30-day TTL.
"""

import concurrent.futures as cf
import datetime as dt
import html
import json
import os
import urllib.error
import urllib.request
import re
import sqlite3
import threading
import time
import urllib.parse

import ui

PATH = "/tech/perf-history"
DB_PATH = os.path.join(os.path.dirname(os.path.abspath(__file__)), "cache",
                       "perfhist.sqlite3")
F = "%Y-%m-%d %H:%M:%S"
UTC = dt.timezone.utc

# (key, label, source, measurement or phase, extra InfluxQL condition, help)
OPS = [
    ("probe", "probe", "ix", "sim-probe", "",
     "one bundle probe on the simulator, head and fallback together"),
    ("fallback", "probe, fallback (time machine)", "ix", "sim-probe",
     '"fork_depth" > 0',
     "a probe that fell back to an earlier checkpoint (branching): the "
     "'probe time after a replacement' Jas wants under 1 ms"),
    ("extend", "extend", "ix", "sim-extend", '"orders" > 0',
     "one Extend batch on the held prefix; the empty branch-trigger polls "
     "(orders = 0, ~2 us) are left out so they do not drag p50 down"),
    ("check", "check", "ix", "sim-check", "",
     "one Check batch (the simulator writes a row only when it is non-empty)"),
    ("replay", "replay (another builder won)", "ix", "sim-commit",
     '"winner" = 2', "replaying another builder's winning mini-block onto "
     "the real bank"),
    ("commit", "commit (we won)", "ix", "sim-commit", '"winner" = 1',
     "promoting our own winning mini-block"),
    ("b_extend", "extend phase", "ch", "extend", "",
     "builder scheduler: preparing and applying one Extend"),
    ("b_offer", "offer phase", "ch", "offer", "",
     "builder scheduler: building and sending one offer"),
    ("b_winner", "winner phase", "ch", "winner", "",
     "builder scheduler: handling the relay's winner for a round"),
    ("b_intake", "intake phase", "ch", "intake", "",
     "builder scheduler: admitting one batch of incoming orders"),
]
OP = {o[0]: o for o in OPS}
SIM_OPS = [o[0] for o in OPS if o[2] == "ix"]
BLD_OPS = [o[0] for o in OPS if o[2] == "ch"]
HORIZON_D = {"ix": 30, "ch": 7}   # what each store still holds
LAG_S = 600                       # a bucket is final this long after it ends
CYCLE_S = 300
DAYS = [(2, "2 days"), (3, "3 days"), (7, "7 days"), (14, "14 days"),
        (30, "30 days"), (90, "90 days"), (0, "everything kept")]
WINDOWS_H = [1, 3, 6, 12, 24]     # before/after spans that bb health offers


# ------------------------------------------------------------------ store

_db_lock = threading.Lock()


def _conn():
    os.makedirs(os.path.dirname(DB_PATH), exist_ok=True)
    c = sqlite3.connect(DB_PATH, timeout=30)
    c.execute("PRAGMA journal_mode=WAL")
    return c


def _init():
    with _db_lock, _conn() as c:
        c.executescript("""
        CREATE TABLE IF NOT EXISTS roll(
          op TEXT, ent TEXT, gran TEXT, t INTEGER,
          n INTEGER, p50 REAL, p90 REAL, p99 REAL, mean REAL, partial INTEGER,
          PRIMARY KEY(op, ent, gran, t));
        CREATE TABLE IF NOT EXISTS done(
          src TEXT, gran TEXT, day INTEGER, PRIMARY KEY(src, gran, day));
        CREATE TABLE IF NOT EXISTS marks(
          ent TEXT, t REAL, kind TEXT, label TEXT, detail TEXT,
          PRIMARY KEY(ent, t, kind));
        CREATE TABLE IF NOT EXISTS hostmap(
          inst TEXT PRIMARY KEY, host TEXT, t REAL);
        CREATE TABLE IF NOT EXISTS meta(k TEXT PRIMARY KEY, v TEXT);
        CREATE TABLE IF NOT EXISTS prmap(
          repo TEXT, sha TEXT, pr INTEGER, title TEXT, checked REAL,
          PRIMARY KEY(repo, sha));
        """)


def _put_rows(rows):
    if not rows:
        return
    with _db_lock, _conn() as c:
        c.executemany("INSERT OR REPLACE INTO roll VALUES(?,?,?,?,?,?,?,?,?,?)",
                      rows)


def _meta_set(k, v):
    with _db_lock, _conn() as c:
        c.execute("INSERT OR REPLACE INTO meta VALUES(?,?)", (k, str(v)))


def _meta():
    try:
        with _conn() as c:
            return dict(c.execute("SELECT k, v FROM meta").fetchall())
    except sqlite3.Error:
        return {}


# ------------------------------------------------------------------ fetch

def _iso(ts):
    return dt.datetime.fromtimestamp(ts, UTC).strftime("%Y-%m-%dT%H:%M:%SZ")


def _f(v):
    try:
        return None if v is None else float(v)
    except (TypeError, ValueError):
        return None


def _ix_ts(s):
    """Influx RFC 3339 (nanoseconds, trailing Z) -> epoch seconds."""
    s = s.rstrip("Z")
    if "." in s:
        head, frac = s.split(".", 1)
        s = head + "." + frac[:6]
    return dt.datetime.fromisoformat(s).replace(tzinfo=UTC).timestamp()


def _bucket_len(gran):
    return 3600 if gran == "h" else 86400


def fetch_ix(ixs, lo, hi, gran, now):
    """Every simulator op over [lo, hi), bucketed, every host at once."""
    g = "1h" if gran == "h" else "1d"
    blen = _bucket_len(gran)

    def one(spec):
        key, _l, _src, meas, cond, _h = spec
        rows = []
        q = ('SELECT count("body_us") AS n, percentile("body_us", 50) AS p50, '
             'percentile("body_us", 90) AS p90, percentile("body_us", 99) AS p99, '
             f'mean("body_us") AS mean FROM "{meas}" WHERE time >= \'{_iso(lo)}\' '
             f"AND time < '{_iso(hi)}'" + (f" AND {cond}" if cond else "")
             + f' GROUP BY time({g}), "host_id"')
        for ser in ixs(q):
            host = (ser.get("tags") or {}).get("host_id") or ""
            cols = ser["columns"]
            for v in ser["values"]:
                d = dict(zip(cols, v))
                n = int(_f(d.get("n")) or 0)
                if not n or not host:
                    continue
                t = int(_ix_ts(d["time"]))
                rows.append((key, host, gran, t, n, _f(d.get("p50")),
                             _f(d.get("p90")), _f(d.get("p99")),
                             _f(d.get("mean")), int(t + blen > now - LAG_S)))
        return rows
    # three at a time: a day of sim-probe percentiles is ~10 s of Influx
    # work, and the store is shared with everything else
    with cf.ThreadPoolExecutor(3) as ex:
        parts = list(ex.map(one, [o for o in OPS if o[2] == "ix"]))
    return [r for part in parts for r in part]


def fetch_ch(ch, lo, hi, gran, now):
    """Every builder scheduler phase over [lo, hi), bucketed, every instance."""
    fn = "toStartOfHour" if gran == "h" else "toStartOfDay"
    kinds = ", ".join(f"'{OP[k][3]}'" for k in BLD_OPS)
    by_kind = {OP[k][3]: k for k in BLD_OPS}
    blen = _bucket_len(gran)
    _, got = ch(
        f"SELECT instance_id, entity_kind, toUnixTimestamp({fn}(ts)) AS b, "
        "count(), quantiles(0.5, 0.9, 0.99)(elapsed), avg(elapsed) "
        "FROM bifrost_latency_metrics WHERE metric = 'bb_sched_phase_us' "
        f"AND entity_kind IN ({kinds}) "
        f"AND ts >= toDateTime64({int(lo)}, 9, 'UTC') "
        f"AND ts < toDateTime64({int(hi)}, 9, 'UTC') GROUP BY 1, 2, 3")
    rows = []
    for inst, kind, b, n, qs, mean in got:
        q = [_f(x) for x in str(qs).strip("[]").split(",")] + [None] * 3
        t = int(b)
        rows.append((by_kind[kind], inst, gran, t, int(n), q[0], q[1], q[2],
                     _f(mean), int(t + blen > now - LAG_S)))
    return rows


_VER = re.compile(r"src:([0-9a-f]{6,})")


def refresh_marks(ch, ixs):
    """Builder restarts, simulator reconnects, simulator builds, and the
    builder -> simulator host map, into the store."""
    _, got = ch(
        "SELECT instance_id, run_id, attrs['host_id'], "
        "toUnixTimestamp64Micro(ts) FROM bifrost_events "
        "WHERE ts > now() - INTERVAL 30 DAY AND stage = 'simulation' "
        "AND event = 'connected' AND instance_id LIKE 'ASTRALANE_%' "
        "ORDER BY instance_id, ts")
    marks, hosts, last_run = [], {}, {}
    with _conn() as c:
        seen = {(e, round(t, 3)) for e, t in
                c.execute("SELECT ent, t FROM marks").fetchall()}
    for inst, run, host, us in got:
        t = int(us) / 1e6
        prev = last_run.get(inst)
        last_run[inst] = run
        if host:
            hosts[inst] = (host, t)
        if prev is None and (inst, round(t, 3)) in seen:
            # the oldest event in the 30-day window: its run's start may be
            # older still, so keep whatever an earlier pass called it
            continue
        if prev is None or prev != run:
            marks.append((inst, t, "builder", "builder restart",
                          f"run {run[:8]} · simulator {host[:8]}"))
        else:
            marks.append((inst, t, "simrc", "simulator reconnect",
                          f"run {run[:8]} · simulator {host[:8]}"))
    for ser in ixs('SELECT "version", "host_id" FROM "validator-new" '
                   "WHERE time > now() - 30d"):
        cols = ser["columns"]
        for v in ser["values"]:
            d = dict(zip(cols, v))
            host = d.get("host_id") or (ser.get("tags") or {}).get("host_id")
            if not host:
                continue
            m = _VER.search(str(d.get("version") or ""))
            t = _ix_ts(d["time"])
            marks.append(("sim:" + host, t, "simver",
                          "simulator " + (m.group(1)[:8] if m else "build"),
                          str(d.get("version") or "")[:160]))
    try:
        marks += _builder_builds()
    except Exception:
        pass                      # ClickStack unreachable: restarts only
    with _db_lock, _conn() as c:
        c.executemany("INSERT OR REPLACE INTO marks VALUES(?,?,?,?,?)", marks)
        c.executemany("INSERT OR REPLACE INTO hostmap VALUES(?,?,?)",
                      [(i, h, t) for i, (h, t) in hosts.items()])
    try:
        _resolve_prs()
    except Exception:
        pass


# ------------------------------------------------- builds and their PRs
#
# A builder writes 'starting bifrost builder' with its build hash to the
# otel logs on every start (ClickStack, CLICKSTACK_URL/_USER/_PASS); a
# simulator writes its commit into Influx validator-new. A start whose hash
# differs from the previous start's is a deploy; the same hash is a restart.
# With GITHUB_TOKEN (read access to the two repos) each hash is resolved to
# the PR that merged it; without one the marker keeps the hash and links to
# the commit, where GitHub shows the PR.

BUILDER_REPO = "Astralane/block-builder"
SIM_REPOS = ("Astralane/builder-simulation-rpc", "Astralane/stateful-simulator-rpc")


def _clickstack(sql):
    url = os.environ.get("CLICKSTACK_URL", "")
    if not url:
        raise RuntimeError("CLICKSTACK_URL not set")
    import base64
    tok = base64.b64encode((os.environ.get("CLICKSTACK_USER", "") + ":" +
                            os.environ.get("CLICKSTACK_PASS", "")).encode()).decode()
    req = urllib.request.Request(url, data=sql.encode(), headers={
        "Authorization": "Basic " + tok})
    with urllib.request.urlopen(req, timeout=60) as resp:
        return [ln.split("\t") for ln in resp.read().decode().splitlines() if ln]


def _builder_builds():
    rows = _clickstack(
        "SELECT ServiceName, toUnixTimestamp64Micro(Timestamp), "
        "LogAttributes['build'] FROM default.otel_logs "
        "WHERE Timestamp > now() - INTERVAL 30 DAY "
        "AND ServiceName LIKE 'ASTRALANE_%' "
        "AND Body = 'starting bifrost builder' "
        "ORDER BY ServiceName, Timestamp FORMAT TSV")
    return [(inst, int(us) / 1e6, "bbuild", "builder " + (build or "?")[:9],
             build or "") for inst, us, build in rows]


def _github(path):
    tok = os.environ.get("GITHUB_TOKEN", "")
    req = urllib.request.Request("https://api.github.com" + path, headers={
        "Authorization": "Bearer " + tok, "User-Agent": "bb-metrics-dashboard",
        "Accept": "application/vnd.github+json"})
    with urllib.request.urlopen(req, timeout=20) as resp:
        return json.load(resp)


def _resolve_prs(limit=20):
    """Fill prmap for hashes not looked up yet (GITHUB_TOKEN only)."""
    if not os.environ.get("GITHUB_TOKEN"):
        return
    with _conn() as c:
        rows = c.execute("SELECT kind, detail, label FROM marks "
                         "WHERE kind IN ('bbuild', 'simver')").fetchall()
        known = {(r, h) for r, h in c.execute("SELECT repo, sha FROM prmap")}
    todo = []
    for kind, detail, label in rows:
        h = _hash_of(kind, label, detail)
        if not h:
            continue
        repos = (BUILDER_REPO,) if kind == "bbuild" else SIM_REPOS
        if not any((r, h) in known for r in repos) and (kind, h) not in todo:
            todo.append((kind, h))
    got = []
    for kind, h in todo[:limit]:
        repos = (BUILDER_REPO,) if kind == "bbuild" else SIM_REPOS
        for repo in repos:
            try:
                pulls = _github(f"/repos/{repo}/commits/{h}/pulls")
            except urllib.error.HTTPError as exc:
                if exc.code in (404, 422):
                    continue          # not in this repo
                raise
            if pulls:
                got.append((repo, h, pulls[0]["number"], pulls[0]["title"],
                            time.time()))
            else:
                msg = _github(f"/repos/{repo}/commits/{h}")["commit"]["message"]
                got.append((repo, h, None, msg.splitlines()[0][:200], time.time()))
            break
        else:
            got.append((repos[0], h, None, "", time.time()))
    if got:
        with _db_lock, _conn() as c:
            c.executemany("INSERT OR REPLACE INTO prmap VALUES(?,?,?,?,?)", got)


def _hash_of(kind, label, detail):
    if kind == "bbuild":
        return (detail or "")[:9] or None
    if kind == "simver":
        m = _VER.search(detail or "")
        return m.group(1)[:8] if m else None
    return None


def deploy_events(inst, lo, hi, gap_s=900):
    """Deploys and restarts of one builder and its simulator between lo
    and hi (unix s), grouped within gap_s. Each event: t, kind ('deploy' /
    'restart'), items = [{what, hash, changed, pr, title, url}], text."""
    host = _hostmap().get(inst) or ""
    with _conn() as c:
        rows = c.execute(
            "SELECT ent, t, kind, label, detail FROM marks "
            "WHERE ent IN (?, ?) AND kind IN ('bbuild', 'simver', 'builder') "
            "AND t < ? ORDER BY t", (inst, "sim:" + host, hi)).fetchall()
        prs = {(r, h): (n, t) for r, h, n, t in
               c.execute("SELECT repo, sha, pr, title FROM prmap")}
    has_builds = any(k == "bbuild" for _e, _t, k, _l, _d in rows)
    prev, items = {}, []
    for ent, t, kind, label, detail in rows:
        if kind == "builder" and has_builds:
            continue                  # the build marks say more
        h = _hash_of(kind, label, detail)
        what = "builder" if kind in ("bbuild", "builder") else "simulator"
        changed = bool(h) and prev.get(what) is not None and prev[what] != h
        first = prev.get(what) is None
        if h:
            prev[what] = h
        if t < lo:
            continue
        repos = (BUILDER_REPO,) if what == "builder" else SIM_REPOS
        pr = next((prs[(r, h)] + (r,) for r in repos if (r, h) in prs), None)
        repo = pr[2] if pr else repos[0]
        items.append({"t": t, "what": what, "hash": h or "",
                      "changed": changed and not first, "first": first,
                      "pr": pr[0] if pr else None,
                      "title": pr[1] if pr else "",
                      "url": (f"https://github.com/{repo}/pull/{pr[0]}" if pr and pr[0]
                              else f"https://github.com/{repo}/commit/{h}" if h
                              else "")})
    ev = []
    for it in items:
        if ev and it["t"] - ev[-1]["t1"] <= gap_s:
            ev[-1]["items"].append(it)
            ev[-1]["t1"] = it["t"]
        else:
            ev.append({"t": it["t"], "t1": it["t"], "items": [it]})
    for e in ev:
        e["kind"] = "deploy" if any(i["changed"] for i in e["items"]) else "restart"
        parts = []
        for i in e["items"]:
            name = (f"#{i['pr']} {i['title']}" if i["pr"] else
                    i["title"] or i["hash"] or "restart")
            verb = ("deploy" if i["changed"] else
                    "start (no earlier build on record)" if i["first"] else "restart")
            parts.append(f"{i['what']} {verb}"
                         f" {i['hash']}" + (f" ({name[:70]})" if name != i["hash"] else ""))
        e["text"] = " · ".join(dict.fromkeys(parts))
    return ev


# ------------------------------------------------------------------ worker

_started = False
_state = {"busy": "", "err": ""}


def _day0(ts):
    return int(ts // 86400 * 86400)


def _cycle(ch, ixs):
    now = time.time()
    today = _day0(now)
    try:
        refresh_marks(ch, ixs)
    except Exception as exc:
        _state["err"] = "markers: " + str(exc)[:200]
    fetchers = {"ix": lambda lo, hi, g: fetch_ix(ixs, lo, hi, g, now),
                "ch": lambda lo, hi, g: fetch_ch(ch, lo, hi, g, now)}
    with _conn() as c:
        done = {(s, g, d) for s, g, d in c.execute(
            "SELECT src, gran, day FROM done")}
    # newest day first, both stores, so a fresh start shows recent history
    # within a minute instead of after the whole 30-day backfill
    for i in range(max(HORIZON_D.values())):
        for src in ("ix", "ch"):
            if i >= HORIZON_D[src]:
                continue
            fetch = fetchers[src]
            day = today - i * 86400
            final = day + 86400 <= now - LAG_S
            for gran in ("h", "d"):
                if final and (src, gran, day) in done:
                    continue
                # today's daily bucket is a full-day scan: every 30 min is
                # plenty for a number that only says "so far"
                key = (src, "d-today")
                if gran == "d" and not final and \
                        now - _state.get(key, 0) < 1800:
                    continue
                if gran == "d" and not final:
                    _state[key] = now
                lo = day
                # today's hours: only the last few are still moving
                if gran == "h" and not final and (src, "h", -day) in done:
                    lo = max(day, int(now // 3600 * 3600) - 3 * 3600)
                _state["busy"] = f"{src} {gran} {_iso(day)[:10]}"
                try:
                    _put_rows(fetch(lo, min(day + 86400, now), gran))
                except Exception as exc:
                    _state["err"] = f"{src} {_iso(day)[:10]}: {str(exc)[:200]}"
                    continue
                with _db_lock, _conn() as c:
                    if final:
                        c.execute("INSERT OR REPLACE INTO done VALUES(?,?,?)",
                                  (src, gran, day))
                    elif gran == "h":
                        # the whole of today has been read once
                        c.execute("INSERT OR REPLACE INTO done VALUES(?,?,?)",
                                  (src, "h", -day))
    _state["busy"] = ""
    _meta_set("last_cycle", int(time.time()))


def start(ch, ixs):
    """Start the roll-up thread once per process."""
    global _started
    if _started:
        return
    _started = True
    _init()
    with _db_lock, _conn() as c:      # a new process re-reads today in full
        c.execute("DELETE FROM done WHERE day < 0")

    def loop():
        while True:
            t0 = time.time()
            try:
                _cycle(ch, ixs)
            except Exception as exc:
                _state["err"] = str(exc)[:200]
            time.sleep(max(30, CYCLE_S - (time.time() - t0)))
    threading.Thread(target=loop, name="perfhist", daemon=True).start()


# ------------------------------------------------------------------ read

def _rows(op, ent, gran, lo, hi):
    with _conn() as c:
        return c.execute(
            "SELECT t, n, p50, p90, p99, mean, partial FROM roll WHERE op = ? "
            "AND ent = ? AND gran = ? AND t >= ? AND t < ? ORDER BY t",
            (op, ent, gran, lo, hi)).fetchall()


def _hostmap():
    with _conn() as c:
        return dict(c.execute("SELECT inst, host FROM hostmap").fetchall())


def _marks(inst, host, lo, hi):
    with _conn() as c:
        return c.execute(
            "SELECT t, kind, label, detail FROM marks WHERE ent IN (?, ?) "
            "AND t >= ? AND t < ? ORDER BY t",
            (inst, "sim:" + (host or ""), lo, hi)).fetchall()


def _coverage():
    with _conn() as c:
        got = {}
        for src, n in c.execute("SELECT src, count(*) FROM done WHERE day >= 0 "
                                "GROUP BY src"):
            got[src] = n
        first = c.execute("SELECT min(t) FROM roll WHERE gran = 'd'").fetchone()[0]
    return got, first


def group_marks(rows, deploys, inst, gap_s=900):
    """Markers within `gap_s` of each other become one event (a fleet
    restart brings the builder, its simulator connection and the new
    simulator build up together)."""
    ev = []
    for t, kind, label, detail in rows:
        if ev and t - ev[-1]["t1"] <= gap_s:
            e = ev[-1]
            e["t1"] = t
            if label not in e["labels"]:
                e["labels"].append(label)
            e["details"].append(detail)
            e["kinds"].add(kind)
        else:
            ev.append({"t": t, "t1": t, "labels": [label], "details": [detail],
                       "kinds": {kind}})
    for d in deploys or []:
        if (d.get("builder_id") or "") != inst:
            continue
        try:
            t = dt.datetime.fromisoformat(
                str(d.get("deployed_at")).replace("Z", "")).replace(
                tzinfo=UTC).timestamp()
        except ValueError:
            continue
        desc = (d.get("description") or d.get("branch") or "").strip()
        for e in ev:
            if abs(e["t"] - t) <= 1800:
                e["labels"].append("deploy: " + desc[:80])
                break
    return ev


# ------------------------------------------------------------------ render

def _fmt(us):
    if us is None:
        return "&mdash;"
    if us >= 1000:
        return f"{us / 1000:,.2f} ms"
    return f"{us:,.0f} µs"


def _ts(t):
    return dt.datetime.fromtimestamp(t, UTC).strftime(F)


def parse(qs):
    one = lambda k, d="": (qs.get(k) or [d])[0].strip()
    try:
        days = int(one("days", "7"))
    except ValueError:
        days = 7
    gran = one("gran", "auto")
    if gran not in ("auto", "h", "d"):
        gran = "auto"
    try:
        w = int(one("w", "6"))
    except ValueError:
        w = 6
    return {"b": one("b", "ASTRALANE_FRA_1"), "days": days, "gran": gran,
            "view": one("view", "one") if one("view", "one") in ("one", "all")
            else "one",
            "pct": one("pct", "p90") if one("pct", "p90") in ("p50", "p90", "p99")
            else "p90",
            "log": one("log") == "1", "w": w if w in WINDOWS_H else 6}


def _gran(p):
    if p["gran"] != "auto":
        return p["gran"]
    return "h" if 0 < p["days"] <= 7 else "d"


def _layout(title, unit, log, marks, span=None):
    lay = {"title": {"text": title, "font": {"size": 13, "color": "var(--text)"},
                     "x": 0.02},
           "paper_bgcolor": "rgba(0,0,0,0)", "plot_bgcolor": "rgba(0,0,0,0)",
           "font": {"color": "var(--text2)", "size": 11},
           "margin": {"l": 56, "r": 12, "t": 36, "b": 34},
           "xaxis": {"gridcolor": "var(--line)", "zeroline": False,
                     "type": "date",
                     # the chosen range, whatever has been rolled up yet: an
                     # empty chart with one marker otherwise zooms to a
                     # millisecond around it
                     **({"range": [_ts(span[0]), _ts(span[1])]} if span
                        else {})},
           "yaxis": {"gridcolor": "var(--line)", "zeroline": False,
                     "ticksuffix": " " + unit,
                     **({"type": "log"} if log else {"rangemode": "tozero"})},
           "yaxis2": {"overlaying": "y", "range": [0, 1], "visible": False,
                      "fixedrange": True},
           "legend": {"orientation": "h", "y": 1.14, "x": 1, "xanchor": "right",
                      "font": {"size": 10}},
           "hovermode": "x unified"}
    lay["shapes"] = [{"type": "line", "xref": "x", "yref": "paper",
                      "x0": _ts(e["t"]), "x1": _ts(e["t"]), "y0": 0, "y1": 1,
                      "line": {"color": MARK_B if "builder" in e["kinds"]
                               else MARK_S, "width": 1, "dash": "dot"}}
                     for e in marks]
    return lay


def _mark_trace(marks):
    return {"x": [_ts(e["t"]) for e in marks], "y": [0.97] * len(marks),
            "yaxis": "y2", "type": "scatter", "mode": "markers",
            "name": "deploys", "showlegend": bool(marks),
            "marker": {"symbol": "triangle-down", "size": 9,
                       "color": [MARK_B if "builder" in e["kinds"]
                                 else MARK_S for e in marks]},
            "text": [" · ".join(e["labels"]) for e in marks],
            "hovertemplate": "%{text}<extra>deploy</extra>"}


# one hue per series: c0..c9 come in light/dark pairs of one hue, so walk
# the distinct ones first
CAT = ["c0", "c6", "c4", "c8", "c2", "c7", "c1", "c5", "c3", "c9"]
MARK_B, MARK_S = "var(--c2)", "var(--c4)"   # builder restart, simulator


def _gapped(rows, gran):
    """Insert an empty row where a bucket is missing, so a builder that
    stopped writing shows a gap instead of a straight line across it."""
    blen = _bucket_len(gran)
    out = []
    for r in rows:
        if out and r[0] - out[-1][0] > blen:
            out.append((out[-1][0] + blen, 0, None, None, None, None, 0))
        out.append(r)
    return out


def _unit(op):
    return ("ms", 1000.0) if OP[op][2] == "ix" else ("µs", 1.0)


def fig_one(op, rows, marks, log, gran, span=None):
    unit, div = _unit(op)
    rows = _gapped(rows, gran)
    x = [_ts(r[0]) for r in rows]
    tr = []
    for col, name, color, dash, vis in ((2, "p50", "var(--c0)", "solid", True),
                                        (3, "p90", "var(--c6)", "solid", True),
                                        (4, "p99", "var(--c8)", "dot",
                                         "legendonly")):
        tr.append({"x": x, "y": [None if r[col] is None else r[col] / div
                                 for r in rows],
                   "name": name, "type": "scatter", "mode": "lines+markers",
                   "visible": vis, "connectgaps": False,
                   "line": {"color": color, "width": 2, "dash": dash},
                   "marker": {"size": 3},
                   "customdata": [r[1] for r in rows],
                   "hovertemplate": "%{y:,.3f} " + unit + " (n %{customdata:,})"
                                    "<extra>" + name + "</extra>"})
    tr.append(_mark_trace(marks))
    return {"data": tr, "layout": _layout(OP[op][1], unit, log, marks, span)}


def fig_all(op, series, pct, log, gran, order, span=None):
    unit, div = _unit(op)
    col = {"p50": 2, "p90": 3, "p99": 4}[pct]
    data = []
    for inst, rows in series:
        i = order.index(inst) if inst in order else len(order)
        rows = _gapped(rows, gran)
        data.append({"x": [_ts(r[0]) for r in rows],
                     "y": [None if r[col] is None else r[col] / div for r in rows],
                     "name": inst.replace("ASTRALANE_", ""), "type": "scatter",
                     "mode": "lines", "connectgaps": False,
                     "line": {"color": f"var(--{CAT[i % len(CAT)]})",
                              "width": 2},
                     "hovertemplate": "%{y:,.3f} " + unit + "<extra>"
                                      + inst.replace("ASTRALANE_", "") + "</extra>"})
    return {"data": data,
            "layout": _layout(f"{OP[op][1]} — {pct}", unit, log, [], span)}


def _wmean(rows, col):
    num = den = 0.0
    for r in rows:
        if r[col] is not None and r[1]:
            num += r[col] * r[1]
            den += r[1]
    return (num / den) if den else None


def _cell(before, after):
    if before is None and after is None:
        return "&mdash;"
    return (f"{_fmt(before)} &rarr; <b>{_fmt(after)}</b> "
            + ui.delta(after, before, better="down", small=3.0))


def deploy_table(p, ents, marks, ops):
    """For each deploy: hour-weighted p50/p90 over w hours before vs after,
    from the hourly roll-up, and a link to the exact before/after view."""
    w = p["w"] * 3600
    head = ("<tr><th>when (UTC)</th><th>what</th>"
            + "".join(f"<th>{html.escape(OP[o][1])} p90</th>" for o in ops)
            + "<th></th></tr>")
    body = []
    for e in reversed(marks[-25:]):
        t0 = int(e["t"] // 3600 * 3600)          # the restart hour is neither
        t1 = int(e["t1"] // 3600 * 3600) + 3600
        cells = []
        for o in ops:
            ent = ents[OP[o][2]]
            if not ent:
                cells.append("<td>&mdash;</td>")
                continue
            b = _rows(o, ent, "h", t0 - w, t0)
            a = _rows(o, ent, "h", t1, t1 + w)
            cells.append(f'<td class="n">{_cell(_wmean(b, 3), _wmean(a, 3))}</td>')
        link = ("/tech/health?" + urllib.parse.urlencode(
            {"kind": "compare", "id": p["b"], "at": _ts(e["t"])[:16],
             "before": p["w"] * 60, "after": p["w"] * 60}))
        body.append(
            f"<tr><td class=m>{_ts(e['t'])[:16]}</td>"
            f"<td title=\"{html.escape(' | '.join(e['details']), quote=True)}\">"
            f"{html.escape(' · '.join(e['labels']))}</td>" + "".join(cells)
            + f'<td><a href="{html.escape(link)}">exact &rarr;</a></td></tr>')
    if not body:
        return ui.info("No deploy markers in this range.")
    return (f'<div class="phwrap"><table class="utab phtab">{head}'
            f'{"".join(body)}</table></div>')


def day_table(ents, ops, lo, hi):
    """Day by day, newest first: p50 / p90, and how p90 moved since the day
    before."""
    per = {}
    for o in ops:
        ent = ents[OP[o][2]]
        per[o] = {r[0]: r for r in (_rows(o, ent, "d", lo - 86400, hi)
                                    if ent else [])}
    days = sorted({t for o in ops for t in per[o] if t >= lo}, reverse=True)
    if not days:
        return ui.info("No daily roll-up for this range yet.")
    head = ("<tr><th>day (UTC)</th>"
            + "".join(f"<th>{html.escape(OP[o][1])}<br><span class=dim>p50 / "
                      "p90</span></th>" for o in ops) + "</tr>")
    body = []
    for d in days[:45]:
        cells = []
        part = False
        for o in ops:
            r = per[o].get(d)
            prev = per[o].get(d - 86400)
            if not r:
                cells.append("<td>&mdash;</td>")
                continue
            part = part or bool(r[6])
            cells.append(
                f'<td class="n">{_fmt(r[2])} / <b>{_fmt(r[3])}</b> '
                + (ui.delta(r[3], prev[3], better="down", small=3.0)
                   if prev else "") + "</td>")
        day = dt.datetime.fromtimestamp(d, UTC).strftime("%Y-%m-%d %a")
        body.append(f"<tr><td class=m>{day}{' <span class=dim>(so far)</span>' if part else ''}"
                    f"</td>{''.join(cells)}</tr>")
    return (f'<div class="phwrap"><table class="utab phtab">{head}'
            f'{"".join(body)}</table></div>')


CSS = """
.phform{margin:14px 28px 4px}
.phwrap{overflow-x:auto;margin:0 28px 18px}
.phtab td,.phtab th{white-space:nowrap}
.phtab td.n{font-variant-numeric:tabular-nums}
.phtab .dim{color:var(--text3);font-weight:400}
.phform .bbchk{flex-direction:row;align-items:center;gap:8px;align-self:center;
  margin-top:16px}
.phform .bbchk input{width:16px;height:16px;margin:0;accent-color:var(--accent-main)}
"""


def form(p, insts):
    e = html.escape
    sel = lambda cur, opts: "".join(
        f'<option value="{e(str(v))}"{" selected" if str(v) == str(cur) else ""}>'
        f"{e(lab)}</option>" for v, lab in opts)
    views = [("one", "one builder, every percentile"),
             ("all", "every builder, one percentile")]
    grans = [("auto", "auto"), ("h", "hour"), ("d", "day")]
    return (
        f'<form class="aqform phform" method="get" action="{PATH}">'
        f'<label>view<select name="view" onchange="this.form.submit()">'
        f"{sel(p['view'], views)}</select></label>"
        + (f'<label>builder<select name="b" onchange="this.form.submit()">'
           f"{sel(p['b'], [(i, i) for i in insts])}</select></label>"
           if p["view"] == "one" else
           f'<label>percentile<select name="pct" onchange="this.form.submit()">'
           f"{sel(p['pct'], [(x, x) for x in ('p50', 'p90', 'p99')])}"
           "</select></label>")
        + f'<label>range<select name="days">{sel(p["days"], DAYS)}</select></label>'
        f'<label>bucket<select name="gran">{sel(p["gran"], grans)}</select></label>'
        + (f'<label title="the span either side of each deploy in the deploy '
           f'table">deploy window<select name="w">'
           f'{sel(p["w"], [(h, f"{h} h either side") for h in WINDOWS_H])}'
           "</select></label>" if p["view"] == "one" else "")
        + '<label class="bbchk"><span>log scale</span><input type="checkbox" '
        f'name="log" value="1"{" checked" if p["log"] else ""}></label>'
        "<button type=submit>run</button></form>")


def page(qs, deploys=()):
    """The whole page body. `deploys` = deployments.csv rows."""
    _init()
    p = parse(qs)
    now = time.time()
    hm = _hostmap()
    insts = sorted(hm) or [p["b"]]
    if p["b"] not in insts:
        insts = [p["b"]] + insts
    gran = _gran(p)
    lo = 0 if p["days"] == 0 else (_day0(now) - (p["days"] - 1) * 86400
                                   if gran == "d" else now - p["days"] * 86400)
    hi = now + 3600
    cov, first = _coverage()
    m = _meta()
    span_lo = lo if lo else (first or now - 86400)
    out = [form(p, insts)]
    total = sum(HORIZON_D.values()) * 2
    filled = sum(cov.values())
    status = (f"roll-up: {filled}/{total} day-buckets of the stores' retention "
              "read" + (f", kept from {_ts(first)[:10]}" if first else "")
              + (f"; last refresh {int((now - int(m['last_cycle'])) / 60)} min ago"
                 if m.get("last_cycle") else "; first pass running")
              + (f"; reading {_state['busy']}" if _state["busy"] else "")
              + (f"; <span class=bad>{html.escape(_state['err'])}</span>"
                 if _state["err"] else ""))
    if p["view"] == "all":
        out.append(ui.info(
            f"Every builder's <b>{p['pct']}</b> per {'hour' if gran == 'h' else 'day'}, "
            "simulator timings from Influx (each builder's own simulator "
            "host), scheduler phases from the builder's latency metrics. "
            + status))
        figs = []
        for o in [x[0] for x in OPS]:
            series = []
            for inst in insts:
                ent = hm.get(inst) if OP[o][2] == "ix" else inst
                if ent:
                    rows = _rows(o, ent, gran, int(lo), int(hi))
                    if rows:
                        series.append((inst, rows))
            figs.append(fig_all(o, series, p["pct"], p["log"], gran, insts,
                                (span_lo, now)))
        out.append(ui.section("simulator", "Influx sim-*, body_us"))
        out.append(ui.chart_grid(figs[:len(SIM_OPS)]))
        out.append(ui.section("builder scheduler", "bb_sched_phase_us"))
        out.append(ui.chart_grid(figs[len(SIM_OPS):]))
        return "".join(out)

    host = hm.get(p["b"], "")
    ents = {"ix": host, "ch": p["b"]}
    marks = group_marks(_marks(p["b"], host, lo, hi), deploys, p["b"])
    out.append(ui.info(
        f"<b>{html.escape(p['b'])}</b>, simulator host "
        f"<code>{html.escape(host[:12] or 'unknown')}</code>"
        f"{'&hellip;' if host else ''} &middot; p50 / p90 per "
        f"{'hour' if gran == 'h' else 'day'} (p99 is in the legend, off by "
        "default) &middot; <span style='color:var(--c2)'>&#9660;</span> "
        "builder restart, <span style='color:var(--c4)'>&#9660;</span> "
        "simulator restart or new simulator build; hover a marker for the run "
        "id and commit. " + status))
    figs = {o: fig_one(o, _rows(o, ents[OP[o][2]], gran, int(lo), int(hi))
                       if ents[OP[o][2]] else [], marks, p["log"], gran,
                       (span_lo, now))
            for o in [x[0] for x in OPS]}
    out.append(ui.section("simulator", "Influx sim-*, body_us of the "
                          "builder's own simulator"))
    out.append(ui.chart_grid([figs[o] for o in SIM_OPS]))
    out.append(ui.section("builder scheduler", "bb_sched_phase_us, one row "
                          "per phase run (7-day store, kept here beyond that)"))
    out.append(ui.chart_grid([figs[o] for o in BLD_OPS]))
    out.append(ui.section(
        "deploy by deploy",
        f"p90 over the {p['w']} h before each deploy vs the {p['w']} h after, "
        "hour-weighted from the roll-up (the restart hour itself is left out); "
        "'exact' opens bb health's before/after on the raw rows"))
    out.append(deploy_table(p, ents, marks,
                            ["probe", "fallback", "extend", "check", "replay",
                             "b_extend", "b_offer"]))
    out.append(ui.section("day by day", "p50 / p90 per UTC day, the arrow is "
                          "p90 against the day before (green = faster)"))
    out.append(day_table(ents, SIM_OPS, _day0(lo), hi))
    out.append(day_table(ents, BLD_OPS, _day0(lo), hi))
    return "".join(out)
