#!/usr/bin/env python3
"""
simbench — rebuild, step 1: the produced-slot strip.

Every slot we actually produced the block for, newest on the left, scrolling
right into the past. Nothing is selected and nothing is plotted yet; panels get
added back one at a time.

    python3 app.py                 # http://127.0.0.1:8899
    python3 app.py --port 9000

The InfluxDB client is kept below so the next steps can use it; right now only
ClickHouse is read, for the produced-slot list.
"""

import argparse
import csv
import base64
import datetime as dt
import hmac
import html
import json
import os
import re
import socket
import struct
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import rewards
import winrate
import health
import valcomp
import accuracy
import lookup
import ui
import admin
import bbhealth
import gbxvals
import searcher
import perfhist
import system

# ------------------------------------------------------------------- clients

# Comma-separated and tried in order, so a DNS name can carry an IP fallback.
INFLUX_HOSTS = [h.strip() for h in os.environ.get("INFLUX_HOSTS", "").split(",")
                if h.strip()]
INFLUX_PORT = int(os.environ.get("INFLUX_PORT", "8086"))
INFLUX_DB = os.environ.get("INFLUX_DB", "solana")
INFLUX_USER = os.environ.get("INFLUX_USER", "")
INFLUX_PASS = os.environ.get("INFLUX_PASS", "")

CH_URL = os.environ.get("CH_URL", "")
CH_USER = os.environ.get("CH_USER", "")
CH_PASS = os.environ.get("CH_PASS", "")
CH_DB = os.environ.get("CH_DB", "block_builder")
CH_BUILDER = os.environ.get("CH_BUILDER", "")
# instance_id as it appears in bifrost_events / otel ServiceName
CH_INSTANCE = os.environ.get("CH_INSTANCE", "")

# The quant ClickHouse: db_sync.inbound_transactions_enriched and the landing
# rollup, i.e. where "what did we pay that validator, and who sent it" lives.
# Only the validator comparison's per-day drill-down reads it. Optional --
# left blank, that panel says so and the rest of the page is unaffected.
QUANT_CH_URL = os.environ.get("QUANT_CH_URL", "")
QUANT_CH_USER = os.environ.get("QUANT_CH_USER", "")
QUANT_CH_PASS = os.environ.get("QUANT_CH_PASS", "")
QUANT_CH_DB = os.environ.get("QUANT_CH_DB", "db_sync")

# ClickStack: otel structured logs. A separate cluster from block_builder.
# Optional -- without it the health header keeps its InfluxDB and ClickHouse
# rows and marks the connector/scheduler rows unconfigured.
# ClickStack: CLICKSTACK_* is the current cluster (100.110.178.111:18124
# since 2026-12-04). OTEL_* named the old one, dead since 2026-11-30, and is
# only used when CLICKSTACK_URL is empty.
_CS = bool(os.environ.get("CLICKSTACK_URL"))
OTEL_URL = os.environ.get("CLICKSTACK_URL" if _CS else "OTEL_URL", "")
OTEL_USER = os.environ.get("CLICKSTACK_USER" if _CS else "OTEL_USER", "")
OTEL_PASS = os.environ.get("CLICKSTACK_PASS" if _CS else "OTEL_PASS", "")
OTEL_DB = "default" if _CS else os.environ.get("OTEL_DB", "default")
OTEL_SERVICE = os.environ.get("OTEL_SERVICE", "")

# The relay's own ClickHouse, reached through its Grafana datasource proxy.
# Unlike bifrost_miniblocks this sees EVERY builder's submissions, and its
# round_chosen event names the winner -- which our own data structurally
# cannot, since won_by_us=false only ever means "not us".
RELAY_URL = os.environ.get("RELAY_URL", "")
RELAY_USER = os.environ.get("RELAY_USER", "")
RELAY_PASS = os.environ.get("RELAY_PASS", "")
RELAY_DS_UID = os.environ.get("RELAY_DS_UID", "")
# The relay's ClickHouse directly (Gattaca's read-only partner login): every
# relay table, ~1 min behind, no Grafana proxy in the way. Optional -- the
# win-rate panel falls back to the Grafana datasource without it.
RELAY_CH_URL = os.environ.get("RELAY_CH_URL", "")
RELAY_CH_USER = os.environ.get("RELAY_CH_USER", "")
RELAY_CH_PASS = os.environ.get("RELAY_CH_PASS", "")
# our builder_id as the relay knows it; usually the same as dep()["builder"]
RELAY_OUR_BUILDER = os.environ.get("RELAY_OUR_BUILDER", "")

_auth = base64.b64encode(f"{INFLUX_USER}:{INFLUX_PASS}".encode()).decode()
_good_host = None


def influx_series(query):
    """Run InfluxQL and return every series.

    One query can span several measurements and GROUP BY host_id, which yields
    one series per (measurement, host) pair -- `name` and `tags` identify it.
    Taking only series[0] would silently drop all but one host."""
    global _good_host
    hosts = ([_good_host] if _good_host else []) + [
        h for h in INFLUX_HOSTS if h != _good_host]
    last = None
    for host in hosts:
        try:
            body = urllib.parse.urlencode({"db": INFLUX_DB, "q": query}).encode()
            req = urllib.request.Request(f"http://{host}:{INFLUX_PORT}/query", data=body)
            req.add_header("Authorization", "Basic " + _auth)
            with urllib.request.urlopen(req, timeout=180) as resp:
                payload = json.load(resp)
            _good_host = host
            result = payload["results"][0]
            if "error" in result:
                raise RuntimeError(result["error"])
            return result.get("series") or []
        except (urllib.error.URLError, socket.timeout, OSError) as err:
            last = err
    raise RuntimeError(f"no influx host reachable ({last})")


def influx(query):
    """Single-series convenience wrapper -> (columns, rows)."""
    series = influx_series(query)
    return (series[0]["columns"], series[0]["values"]) if series else ([], [])


# TabSeparated escapes backslash, quote and the control characters, and a
# reader that only splits on tabs hands those straight through. It showed up as
# a check-refusal reason reading "doesn\\'t exist" on the page while the stored
# value is "doesn\'t exist" -- the same query in JSON has no backslash. Every
# string field this dashboard reads came through here, so log bodies with a
# newline in them were being shown with a literal \\n too.
_TSV = {"\\": "\\", "'": "'", '"': '"', "b": "\b", "f": "\f", "r": "\r",
        "n": "\n", "t": "\t", "0": "\0", "a": "\a", "v": "\v"}


def _tsv(field):
    if "\\" not in field:
        return field
    out, i, n = [], 0, len(field)
    while i < n:
        c = field[i]
        if c == "\\" and i + 1 < n:
            out.append(_TSV.get(field[i + 1], field[i + 1]))
            i += 2
        else:
            out.append(c)
            i += 1
    return "".join(out)


def ch_conf():
    """The ClickHouse every builder is read from.

    There used to be a per-builder override here, because the mock shipped to
    its own cluster. It does not any more: that store has had 0 rows for 7
    days while the mock writes 1.5M events a day to the main one, so the
    override only ever pointed the mock's pages at an empty database."""
    return CH_URL, CH_USER, CH_PASS, CH_DB


def _ch_error(exc):
    """Turn an HTTPError from a ClickHouse endpoint into the message it
    actually carries.

    ClickHouse answers a bad (or throttled) query with HTTP 500 and the
    reason in the BODY, which urllib discards -- so every failure reaches
    the page as the uninformative "HTTP Error 500: Internal Server Error".
    Through gattaca_relay.q it is worse: the real cause is nested inside a
    DB::HTTPException that wraps the remote server's body, so the useful
    line is the LAST DB::Exception in the text, not the first.

    Returns a RuntimeError ready to raise; falls back to the body, then to
    the original exception, when it is not a ClickHouse error at all.
    """
    try:
        body = exc.read().decode("utf-8", "replace")
    except Exception:
        body = ""
    hits = list(re.finditer(r"Code: \d+\. DB::(?:Exception|HTTPException): ",
                            body))
    if hits:
        msg = body[hits[-1].start():]
        msg = re.split(r"\s*\(version ", msg)[0].strip().rstrip("':")
        return RuntimeError(msg[:400])
    return RuntimeError((body.strip() or str(exc))[:400])


def _ch_query(url, user, password, db, sql, settings=None):
    qs = urllib.parse.urlencode({"database": db,
                                 "query": sql + " FORMAT TabSeparatedWithNames",
                                 **(settings or {})})
    req = urllib.request.Request(url + "?" + qs, headers={
        "X-ClickHouse-User": user, "X-ClickHouse-Key": password})
    try:
        with urllib.request.urlopen(req, timeout=120) as resp:
            text = resp.read().decode()
    except urllib.error.HTTPError as exc:
        raise _ch_error(exc) from None
    # split on the RAW separators first: an escaped tab or newline inside a
    # value is the two-character sequence, so it survives this untouched
    lines = [ln for ln in text.split("\n") if ln]
    if not lines:
        return [], []
    return ([_tsv(c) for c in lines[0].split("\t")],
            [[_tsv(v) for v in ln.split("\t")] for ln in lines[1:]])


def clickhouse(sql):
    """-> (columns, rows). No CTEs: bb_read is readonly=1 and WITH needs a temp table."""
    return _ch_query(*ch_conf(), sql)


def clickhouse_main(sql):
    """The SAME query, against the store named in CH_URL, with no deployment
    indirection at all.

    ch_conf() resolves through dep(), and on a page that is not about one
    deployment dep() falls back to a year-long cookie. So the health page --
    which is keyed by instance_id and names no deployment anywhere on screen
    -- was quietly pointed at whichever store the visitor's cookie last
    held. With dep=mock that is the mock's own ClickHouse, which holds no
    recent events, and the page reported "no instance has written an event"
    about a store it never named. Exactly the class of bug the explicit
    ?dep= work existed to kill, reintroduced one level down in the stack."""
    return _ch_query(CH_URL, CH_USER, CH_PASS, CH_DB, sql)


def clickhouse_quant(sql):
    """The quant store, for the validator comparison's egress drill-down.
    Table names in the SQL are fully qualified, so QUANT_CH_DB only sets
    the session default."""
    if not QUANT_CH_URL:
        raise RuntimeError("QUANT_CH_URL is not configured on this dashboard")
    # The read-only login's profile caps execution at 30 s; a readonly=2
    # user may still raise it per query, and a busy day on a big validator
    # needs the headroom. Harmless on a login without the cap.
    return _ch_query(QUANT_CH_URL, QUANT_CH_USER, QUANT_CH_PASS, QUANT_CH_DB,
                     sql, settings={"max_execution_time": "120"})


_ds_uid = [None]            # resolved lazily, see _relay_uid


def _relay_auth():
    return base64.b64encode(f"{RELAY_USER}:{RELAY_PASS}".encode()).decode()


def _relay_uid(force=False):
    """The Grafana datasource uid, resolved from the server if need be.

    The configured uid went stale on 2026-10-16: the datasource was
    recreated as `ag1brnspa86bka` and every query started answering
    HTTP 404 {"message":"Data source not found"} -- which reads exactly
    like the host being down, and is not. There is only ever one
    datasource on that Grafana, so asking it is unambiguous and means a
    recreated datasource self-heals instead of taking the page with it.
    """
    if _ds_uid[0] and not force:
        return _ds_uid[0]
    if RELAY_DS_UID and not force:
        _ds_uid[0] = RELAY_DS_UID
        return _ds_uid[0]
    req = urllib.request.Request(
        RELAY_URL.rstrip("/") + "/api/datasources",
        headers={"Authorization": "Basic " + _relay_auth(),
                 "User-Agent": "simbench/1.0"})
    with urllib.request.urlopen(req, timeout=30) as resp:
        found = json.load(resp)
    pick = next((d for d in found if d.get("isDefault")), None) or (
        found[0] if found else None)
    if not pick:
        raise RuntimeError("that Grafana lists no datasource at all")
    _ds_uid[0] = pick["uid"]
    return _ds_uid[0]


def relay(sql):
    """-> (columns, rows) from the relay ClickHouse via Grafana's datasource
    proxy. Cloudflare fronts that host and rejects a default urllib
    user-agent with a 403 "error code 1010" that reads like an auth failure,
    hence the explicit header."""
    if not RELAY_URL:
        raise RuntimeError("RELAY_URL not configured")
    try:
        payload = _relay_post(sql, _relay_uid())
    except urllib.error.HTTPError as exc:
        # a stale uid is a 404 with a body saying so -- re-resolve once
        if exc.code != 404:
            raise
        payload = _relay_post(sql, _relay_uid(force=True))
    result = payload.get("results", {}).get("A", {})
    if result.get("error"):
        raise RuntimeError(result["error"][:200])
    frames = result.get("frames") or []
    if not frames:
        return [], []
    frame = frames[0]
    return ([f["name"] for f in frame["schema"]["fields"]],
            list(zip(*frame["data"]["values"])))


def relay_direct(sql):
    """-> (columns, rows) from the relay's ClickHouse over the partner login,
    the same shape relay() returns."""
    if not RELAY_CH_URL:
        raise RuntimeError("RELAY_CH_URL not configured")
    tok = base64.b64encode(f"{RELAY_CH_USER}:{RELAY_CH_PASS}".encode()).decode()
    req = urllib.request.Request(
        RELAY_CH_URL.rstrip("/") + "/?default_format=JSONCompact",
        data=sql.encode(), headers={"Authorization": "Basic " + tok})
    with urllib.request.urlopen(req, timeout=90) as resp:
        d = json.loads(resp.read())
    return [m["name"] for m in d.get("meta", [])], [tuple(r) for r in d.get("data", [])]


def relay_fast(sql):
    """The direct login when it is configured, Grafana otherwise."""
    return relay_direct(sql) if RELAY_CH_URL else relay(sql)


def _relay_post(sql, uid):
    body = json.dumps({"queries": [{
        "refId": "A", "format": 1,
        "datasource": {"type": "grafana-clickhouse-datasource", "uid": uid},
        "rawSql": sql}], "from": "now-24h", "to": "now"}).encode()
    req = urllib.request.Request(
        RELAY_URL.rstrip("/") + "/api/ds/query", data=body,
        headers={"Content-Type": "application/json",
                 "Authorization": "Basic " + _relay_auth(),
                 "User-Agent": "simbench/1.0"})
    with urllib.request.urlopen(req, timeout=90) as resp:
        return json.load(resp)


def otel_conf():
    """The ClickStack, with this builder's ServiceName.

    Same story as ch_conf: the mock's separate cluster is empty, and its
    logs arrive in the main one under its own ServiceName."""
    own = dep().get("otel") or {}
    return (OTEL_URL, OTEL_USER, OTEL_PASS, OTEL_DB,
            own.get("service") or dep().get("instance") or OTEL_SERVICE)


def _otel_query(url, user, password, db, sql):
    qs = urllib.parse.urlencode({"database": db})
    req = urllib.request.Request(url + "?" + qs,
                                 data=(sql + " FORMAT TabSeparated").encode(),
                                 headers={"X-ClickHouse-User": user,
                                          "X-ClickHouse-Key": password})
    try:
        with urllib.request.urlopen(req, timeout=60) as resp:
            text = resp.read().decode()
    except urllib.error.HTTPError as exc:
        raise _ch_error(exc) from None
    return [ln.split("\t") for ln in text.split("\n") if ln]


def otel_main(sql):
    """ClickStack without the deployment indirection -- see clickhouse_main.
    The relay panel reads every relay, so it must not follow a cookie to the
    mock's own cluster, where none of them appear."""
    if not OTEL_URL:
        raise RuntimeError("OTEL_URL not configured")
    return _otel_query(OTEL_URL, OTEL_USER, OTEL_PASS, OTEL_DB, sql)


def otel(sql):
    """-> rows. ClickStack is a different cluster with different credentials."""
    url, user, password, db, service = otel_conf()
    if not (url and service):
        raise RuntimeError("OTEL_URL / OTEL_SERVICE not configured")
    return _otel_query(url, user, password, db, sql)


TRUEISH = {"1", "true", "True"}


def ch_int(v, default=0):
    """ClickHouse TabSeparated writes NULL as the two characters \\N."""
    try:
        return int(v)
    except (TypeError, ValueError):
        return default



# --------------------------------------------------------------- health

# A process being up is not the same as it building. The status heartbeat keeps
# ticking on a stalled builder, so the WORK stream is the only honest liveness
# signal: sim-extend / sim-commit / sim-context counts. Work is bursty by leader
# window, so zero between windows is normal and only a long zero run is a stall.
WORK_WINDOW_MIN = 20
# The pool only fills during a leader window, so this must span several.
SCHED_WINDOW_H = 6
_health_cache = {"at": 0.0, "data": None}
HEALTH_TTL = 30


def health_probe():
    """Six independent checks. Every one degrades on its own -- a dead otel
    cluster must not blank the InfluxDB rows, and vice versa."""
    now = time.monotonic()
    hit = _health_cache.get(dkey())
    if hit and now - hit["at"] < HEALTH_TTL:
        return hit["data"]
    out = {}

    def run(name, fn):
        try:
            out[name] = {"ok": True, "v": fn()}
        except Exception as exc:
            out[name] = {"ok": False, "err": str(exc)[:120]}

    def work():
        got = {}
        for meas, field in (("sim-extend", "body_us"), ("sim-commit", "body_us"),
                            ("sim-context", "parent_slot"), ("sim-probe", "body_us")):
            series = influx_series(
                f'SELECT count("{field}") FROM "{meas}" '
                f"WHERE \"host_id\" = '{dep()["sim"]}' AND time > now() - {WORK_WINDOW_MIN}m")
            got[meas] = int(series[0]["values"][0][1]) if series else 0
        return got

    def ingest():
        _, rows = clickhouse(
            "SELECT instance_id, dateDiff('second', max(ts), now()) AS lag_s, "
            "count() AS rows FROM bifrost_events "
            "WHERE ts > now() - INTERVAL 15 MINUTE "
            "GROUP BY instance_id ORDER BY lag_s")
        return [{"instance": r[0], "lag": ch_int(r[1]), "rows": ch_int(r[2])}
                for r in rows]

    def restart():
        _, rows = clickhouse(
            "SELECT toString(ts) AS at, attrs['peer_addr'] AS peer "
            "FROM bifrost_events WHERE ts > now() - INTERVAL 48 HOUR "
            f"  AND instance_id = '{dep()["instance"]}' AND event = 'connected' "
            "  AND attrs['peer_addr'] LIKE '127.0.0.1%' ORDER BY ts DESC LIMIT 1")
        return {"at": rows[0][0], "peer": rows[0][1]} if rows else None

    def connector():
        # MUST pin Body='connector status'. 'builder network status' rows carry
        # no leader_state/slot attrs and would count as inactive, making a
        # healthy feed look dead.
        r = otel("SELECT countIf(LogAttributes['leader_state'] != 'Inactive') AS active, "
                 "countIf(LogAttributes['slot'] != '0') AS live_slot, count() AS total "
                 "FROM otel_logs WHERE Timestamp > now() - INTERVAL 10 MINUTE "
                 f"AND ServiceName = '{otel_conf()[4]}' AND Body = 'connector status'")
        a, l, t = (int(x) for x in r[0])
        return {"active": a, "live_slot": l, "total": t}

    def network():
        r = otel("SELECT LogAttributes['connectors'] AS c, LogAttributes['relays'] AS s, "
                 "count() AS n FROM otel_logs "
                 "WHERE Timestamp > now() - INTERVAL 10 MINUTE "
                 f"AND ServiceName = '{otel_conf()[4]}' AND Body = 'builder network status' "
                 "GROUP BY c, s ORDER BY n DESC")
        return [{"connectors": x[0], "relays": x[1], "n": ch_int(x[2])} for x in r]

    def scheduler():
        # The pool only fills during a leader window. Measured over an hour it
        # is non-zero in ~6 of 360 samples, so a short zero run is the normal
        # off-window resting state, not a fault -- judging it over 15 minutes
        # sat on amber permanently. Peak over a span covering several windows.
        r = otel("SELECT max(toUInt64OrZero(LogAttributes['pool'])) AS pool_max, "
                 "argMax(LogAttributes['pool'], Timestamp) AS pool_last, "
                 "argMax(LogAttributes['prefix'], Timestamp) AS prefix_last, "
                 "argMax(LogAttributes['inflight_probes'], Timestamp) AS inflight, "
                 "max(toUInt64OrZero(LogAttributes['probe_queue'])) AS queue_max, "
                 "countIf(toUInt64OrZero(LogAttributes['pool']) > 0) AS busy, "
                 "count() AS samples, toString(max(Timestamp)) AS at "
                 "FROM otel_logs WHERE Timestamp > now() - INTERVAL "
                 f"{SCHED_WINDOW_H} HOUR "
                 f"AND ServiceName = '{otel_conf()[4]}' AND Body = 'scheduler status'")
        if not r or not ch_int(r[0][6]):
            return None
        return {"pool_max": ch_int(r[0][0]), "pool": r[0][1], "prefix": r[0][2],
                "inflight": r[0][3], "queue_max": ch_int(r[0][4]),
                "busy": ch_int(r[0][5]), "samples": ch_int(r[0][6]),
                "at": r[0][7]}

    for name, fn in (("work", work), ("ingest", ingest), ("restart", restart),
                     ("connector", connector), ("network", network),
                     ("scheduler", scheduler)):
        run(name, fn)
    _health_cache.update(at=now, data=out)
    return out


def health_html():
    try:
        h = health_probe()
    except Exception as exc:
        return ('<div class="err">health probe failed: '
                f"{html.escape(str(exc))[:160]}</div>")
    cells = []

    def info(label):
        """The i affordance. Text comes from METRIC_DOCS, the same source the
        reference page renders, so the two cannot disagree."""
        d = DOC_BY_NAME.get(label)
        if not d:
            return ""
        rows = "".join(
            f'<div class="pr"><span class="pk {cls}">{k}</span>'
            f'<span class="pv">{v}</span></div>'
            for k, v, cls in (("healthy", d["good"], "greenc"),
                              ("amber", d["amber"], "amberc"),
                              ("red", d["red"], "redc"))
            if v and v != "&mdash;")
        cls, plabel = PROV[d["prov"]]
        return (f'<span class="info" tabindex="0" role="button" '
                f'aria-label="what {label} means">i'
                f'<span class="pop"><span class="pm">{d["meaning"]}</span>'
                f"{rows}"
                f'<span class="pg">{d["gotcha"]}</span>'
                f'<span class="pf">cutoffs: <span class="{cls}">{plabel}</span>'
                f' &middot; <a href="{purl(REF_PATH)}">full reference</a></span>'
                "</span></span>")

    def cell(label, value, state, detail=""):
        cells.append(f'<div class="hc {state}"><div class="hl">{label}'
                     f"{info(label)}</div>"
                     f'<div class="hv">{value}</div>'
                     f'<div class="hd">{detail}</div></div>')

    w = h["work"]
    if w["ok"]:
        v = w["v"]
        building = v["sim-extend"] + v["sim-commit"]
        cell("building", "yes" if building else "idle",
             "good" if building else "warn",
             f'extend {v["sim-extend"]:,} &middot; commit {v["sim-commit"]:,} '
             f'&middot; ctx {v["sim-context"]:,} &middot; probe {v["sim-probe"]:,} '
             f"/ {WORK_WINDOW_MIN}m")
    else:
        cell("building", "?", "dead", html.escape(w["err"]))

    c = h["connector"]
    if c["ok"]:
        v = c["v"]
        # live_slot is the signal: an idle connector still reports the chain
        # head. active only rises when a served validator is actually leading,
        # so active=0 is normal and is NOT a fault.
        cell("connector feed", "live" if v["live_slot"] else "DEAD",
             "good" if v["live_slot"] else "dead",
             f'live_slot {v["live_slot"]}/{v["total"]} &middot; '
             f'active {v["active"]} (0 is normal off-window)')
    else:
        cell("connector feed", "n/a", "off", html.escape(c["err"]))

    n = h["network"]
    if n["ok"] and n["v"]:
        top = n["v"][0]
        flapping = len(n["v"]) > 1
        cell("topology", f'{top["connectors"]}c / {top["relays"]}r',
             "warn" if flapping else "good",
             "flapping: " + ", ".join(f'{x["connectors"]}c/{x["relays"]}r'
                                      for x in n["v"][:3]) if flapping
             else "stable over 10m")
    elif n["ok"]:
        cell("topology", "none", "warn", "no builder network status in 10m")
    else:
        cell("topology", "n/a", "off", html.escape(n["err"]))

    s = h["scheduler"]
    if s["ok"] and s["v"]:
        v = s["v"]
        # zero only counts as a fault across a span covering several leader
        # windows; off-window zero is the normal resting state
        idle = v["pool_max"] == 0
        cell("scheduler", f'pool {v["pool_max"]:,}', "warn" if idle else "good",
             f'peak over {SCHED_WINDOW_H}h &middot; latest {v["pool"]} &middot; '
             f'busy in {v["busy"]}/{v["samples"]} samples &middot; queue peak '
             f'{v["queue_max"]:,}'
             + (f" &mdash; nothing to build in {SCHED_WINDOW_H}h" if idle
                else " &mdash; 0 off-window is normal"))
    elif s["ok"]:
        cell("scheduler", "silent", "warn", "no scheduler status in 15m")
    else:
        cell("scheduler", "n/a", "off", html.escape(s["err"]))

    g = h["ingest"]
    if g["ok"] and g["v"]:
        mine = next((x for x in g["v"] if x["instance"] == dep()["instance"]), None)
        best = g["v"][0]["lag"]
        if mine:
            state = "good" if mine["lag"] <= 60 else "warn" if mine["lag"] <= 300 else "dead"
            cell("event ingest", f'{mine["lag"]}s lag', state,
                 f'{mine["rows"]:,} rows/15m &middot; best peer {best}s '
                 f'({len(g["v"])} instances)')
        else:
            cell("event ingest", "absent", "dead",
                 f"{dep()["instance"]} wrote nothing in 15m")
    else:
        cell("event ingest", "n/a", "off",
             html.escape(g.get("err", "no rows")))

    r = h["restart"]
    if r["ok"] and r["v"]:
        cell("last restart", ago(r["v"]["at"]) + " ago", "good",
             f'{html.escape(r["v"]["at"][:19])} UTC &middot; local sim reconnect '
             f'from {html.escape(r["v"]["peer"])}')
    elif r["ok"]:
        cell("last restart", "&gt;48h", "good", "no local-sim reconnect in 48h")
    else:
        cell("last restart", "n/a", "off", html.escape(r["err"]))

    return f'<div class="health">{"".join(cells)}</div>'


# ------------------------------------------------------------ produced slots

_cache = {}          # deployment -> {"windows": [...], "at": t}

WINDOW = 4  # a Solana leader window is four consecutive slots

# run_id is one builder process lifetime, so it changes on every restart. A
# window served shortly after one ran against a cold program cache and a cold
# account overlay, and its timings are not comparable to a window served hours
# into the same run -- which is the whole reason the strip shows the run at all.
COLD_RUN_SECONDS = 600


# ------------------------------------------------- a relay-only deployment
#
# Not every builder id we care about writes to our own tables. The mock builder
# submits tens of thousands of offers a day and is recorded ONLY by the relay --
# checked over seven days, it has no row in bifrost_miniblocks and none in
# bifrost_events. So a deployment can declare source=relay, and then its slot
# list, its window list and its timestamps all come from relay.mini_block_events
# instead.
#
# What that buys is the offer timeline, which was always relay-sourced. What it
# cannot buy is anything computed from our own instrumentation -- rounds,
# extends, the simulator's DAG, the shred path, our logs -- because for this
# builder none of it was ever written. Those tabs say so rather than rendering
# an empty frame that looks like a fault.

def relay_windows(days=2):
    """The strip, built from the relay, for a builder we do not instrument.

    Bounded to a couple of days rather than thirty: this is a per-offer event
    table for every builder on the network, and the equivalent 30-day scan is
    not something to put behind a page load."""
    ours = (dep().get("relay_builder") or "").replace("'", "")
    if not ours or not (RELAY_URL and RELAY_DS_UID):
        return []
    _, rows = relay(
        "SELECT slot, min(toString(timestamp)) AS first_ts,"
        " any(connector_identity) AS leader,"
        " countIf(event = 'submitted') AS offers,"
        " uniqExactIf(index_in_slot, event = 'round_chosen') AS rounds,"
        " uniqExactIf(index_in_slot, event = 'round_chosen'"
        f"            AND builder_id = '{ours}') AS won_rounds"
        " FROM relay.mini_block_events"
        f" WHERE timestamp >= now() - INTERVAL {int(days) * 24} HOUR"
        f"   AND builder_id = '{ours}'"
        " GROUP BY slot ORDER BY slot DESC")
    windows = {}
    for slot, first_ts, leader, offers, rounds, won_rounds in rows:
        slot = int(slot)
        win = windows.setdefault(window_of(slot),
                                 {"win": window_of(slot), "slots": [],
                                  "leaders": set()})
        win["slots"].append({"slot": slot, "ts": first_ts,
                             "won": ch_int(won_rounds) > 0,
                             "offers": ch_int(offers),
                             "rounds": ch_int(rounds),
                             "won_rounds": ch_int(won_rounds)})
        if leader:
            win["leaders"].add(leader)
    out = []
    for win in (windows[k] for k in sorted(windows, reverse=True)):
        win["slots"].sort(key=lambda s: s["slot"])
        win["ts"] = min(s["ts"] for s in win["slots"])
        win["won"] = sum(1 for s in win["slots"] if s["won"])
        win["rounds"] = sum(s["rounds"] for s in win["slots"])
        win["won_rounds"] = sum(s["won_rounds"] for s in win["slots"])
        leaders = sorted(win.pop("leaders"))
        win["leader"] = leaders[0] if leaders else ""
        win["leader_split"] = len(leaders) > 1
        # run_id is ours, and this builder is not instrumented by us
        win["run_id"] = ""
        win["run_split"] = False
        out.append(win)
    return out


def relay_slot_stamp(slot):
    """A time bound for a relay-only slot, taken from the window list we have
    already fetched rather than asking again."""
    try:
        for win in produced_windows():
            for s in win["slots"]:
                if s["slot"] == slot:
                    return s["ts"]
    except Exception:
        pass
    return None


def uninstrumented(slot, what):
    """For the tabs that read bifrost_miniblocks, on a builder that writes none.

    Everything here -- the offer ladder, the winner echo, the CSR graph the dag
    tab reads -- is a miniblock row. A builder that records no miniblocks has
    none of it, and no configuration will conjure it."""
    return ('<div class="panel"><div class="dtlhead">' + what + "</div>"
            '<div class="none">'
            f'<b>{html.escape(dep()["label"])}</b> writes no '
            "<code>bifrost_miniblocks</code>, and this tab needs the miniblock "
            "PAYLOAD &mdash; the dependency graph is carried inside it in CSR "
            "form and exists in no other store. The rounds and comparison tabs "
            "are rebuilt from the relay, which saw every rung it submitted, "
            "but the relay carries no payloads.<br><br>Its own ClickStack says "
            "why the rows are missing: every "
            "<code>bifrost_miniblocks</code> write is being rejected with "
            "<i>schema mismatch: database schema has no column named "
            "sig_prefixes</i>. Add that column and this tab fills itself."
            "</div></div>")

def sim_pin():
    """`AND host_id IN (...)` for this deployment's simulators.

    Unpinned, sim-extend and sim-commit return every host that touched the
    slot. That was harmless while each builder served its own validators --
    nobody else had rows for its slots -- but the mock bids on the SAME slots
    Amsterdam leads, so unpinned its timeline showed Amsterdam's extends under
    the mock's name. A deployment naming no simulator now gets none rather
    than somebody else's."""
    sims = dep().get("sims") or []
    if sims:
        # InfluxQL has no IN: an IN list parses but matches nothing, which
        # silently emptied every extend row for the deployments that DID name
        # a host while leaving the one that named none unfiltered.
        return (" AND (" + " OR ".join('"host_id" = ' + "'" + h + "'"
                                       for h in sims) + ") ")
    if not dep().get("name"):
        # the legacy single-deployment environment, where an unset host has
        # always meant "whatever wrote this slot"
        return ""
    # A named deployment with no simulator gets nothing rather than another
    # builder's rows -- the mock shares Amsterdam's slot numbers.
    return " AND \"host_id\" = '' "


def relay_slot_rounds(slot, stamps=None):
    """The round ladder for a builder that records no miniblocks of its own.

    The relay saw every rung it submitted, and carries the timestamp, the
    round, the reward, the order count, the execution cost and the miniblock
    uuid -- which is most of what the rounds tab shows. What it does NOT carry
    is anything derived from the miniblock payload: the transaction and bundle
    split, selected_cu, the vote classification, the signatures, and the CSR
    graph the dag tab reads. Those are marked -1 and render as a dash rather
    than as zero, because "the relay does not record this" and "there were
    none" are different facts.

    Same shape as slot_rounds(), so the rounds and comparison tabs take it
    without knowing the difference."""
    ours = (dep().get("relay_builder") or "").replace("'", "")
    if not ours or not (RELAY_URL and RELAY_DS_UID):
        return []
    stamp = relay_slot_stamp(slot)
    if stamp:
        lo, hi = _ch_window([stamp], minutes=3)
        bound = f"timestamp >= '{lo}' AND timestamp <= '{hi}' AND "
    else:
        bound = "timestamp >= now() - INTERVAL 26 HOUR AND "
    _, rows = relay(
        "SELECT index_in_slot AS rnd, event, toString(timestamp) AS ts,"
        " ifNull(builder_id, '') AS b, ifNull(reward, 0) AS reward,"
        " order_count AS orders, ifNull(execution_cost, 0) AS cu,"
        " ifNull(toString(mini_block_uuid), '') AS uuid, is_last,"
        " connector_identity AS conn"
        f" FROM relay.mini_block_events WHERE {bound} slot = {int(slot)}"
        f"   AND (event = 'round_chosen'"
        f"        OR (event = 'submitted' AND builder_id = '{ours}'))"
        " ORDER BY index_in_slot, timestamp")
    rounds = {}
    for rnd, event, ts, b, reward, orders, cu, uuid, is_last, conn in rows:
        idx = ch_int(rnd)
        entry = rounds.setdefault(idx, {"round": idx, "offers": [], "winner": None})
        item = {"ts": ts, "orders": ch_int(orders), "txs": -1, "bundles": -1,
                "reward": ch_int(reward), "exec_cost": ch_int(cu),
                "sel_cu": -1, "is_last": is_last in TRUEISH,
                "won": b == ours, "uuid": uuid, "connector": conn,
                "run_id": "", "instance": dep().get("instance", ""),
                "seq_id": 0, "votes": -1, "from_relay": True}
        if event == "round_chosen":
            item["builder"] = b
            entry["winner"] = item
        else:
            entry["offers"].append(item)
    return [rounds[k] for k in sorted(rounds)]


def window_of(slot):
    return (slot // WINDOW) * WINDOW


def produced_windows(days=30):
    """Contested slots folded into their leader windows, newest window first.

    A leader owns four consecutive slots, so four rows in the strip were always
    four views of one assignment. We fold them into one entry keyed by the
    window's first slot and keep the individual slots for the expansion.

    Scope is every slot we *competed* in — at least one kind='selected' offer —
    not only the ones we produced. Winning is rare and connector-specific: over
    30 days a single connector identity accounts for every slot we have ever
    won, so a won-only list shows one leader and hides all the others.

    `won_by_us` (set on kind='winner' rows) marks the ones we did produce.
    `connector_identity` is the validator identity holding the window, i.e. the
    leader."""
    import time as _time

    now = _time.time()
    hit = _cache.get(dkey())
    if hit and now - hit["at"] < 300:
        return hit["windows"]
    if dep().get("source") == "relay":
        out = relay_windows()
        _cache[dkey()] = {"windows": out, "at": now}
        return out
    _, rows = clickhouse(
        "SELECT slot, toString(min(ts)) AS first_ts, any(connector_identity) AS leader, "
        "       max(won_by_us) AS won, countIf(kind = 'selected') AS offers, "
        "       any(run_id) AS run_id, "
        # A slot is several auction rounds and we can take some and lose the
        # rest, so "did we win this slot" throws the interesting part away:
        # over 7 days the slots we won at all ranged from 1 round to all 8.
        # One `winner` row per round, `won_by_us` on the ones we produced.
        "       countIf(kind = 'winner') AS rounds, "
        "       countIf(kind = 'winner' AND won_by_us) AS won_rounds "
        "FROM bifrost_miniblocks "
        f"WHERE ts > now() - INTERVAL {int(days)} DAY "
        f"  AND local_builder_id = '{dep()["builder"]}' "
        "GROUP BY slot HAVING offers > 0 OR won ORDER BY slot DESC")
    windows = {}
    for r in rows:
        slot = int(r[0])
        win = windows.setdefault(window_of(slot),
                                 {"win": window_of(slot), "slots": [], "leaders": set()})
        win["slots"].append({"slot": slot, "ts": r[1], "won": r[3] in TRUEISH,
                             "offers": ch_int(r[4]),
                             "rounds": ch_int(r[6]) if len(r) > 6 else 0,
                             "won_rounds": ch_int(r[7]) if len(r) > 7 else 0})
        if r[2]:
            win["leaders"].add(r[2])
        if len(r) > 5 and r[5]:
            win.setdefault("runs", set()).add(r[5])
    out = []
    for win in (windows[k] for k in sorted(windows, reverse=True)):
        win["slots"].sort(key=lambda s: s["slot"])
        win["ts"] = min(s["ts"] for s in win["slots"])
        win["won"] = sum(1 for s in win["slots"] if s["won"])
        win["rounds"] = sum(s["rounds"] for s in win["slots"])
        win["won_rounds"] = sum(s["won_rounds"] for s in win["slots"])
        leaders = sorted(win.pop("leaders"))
        # one leader per window is the invariant; surface a violation rather than
        # silently picking one with any().
        win["leader"] = leaders[0] if leaders else ""
        win["leader_split"] = len(leaders) > 1
        runs = sorted(win.pop("runs", set()))
        # a restart mid-window is rare but real; surface it rather than
        # silently showing one of the two
        win["run_id"] = runs[0] if runs else ""
        win["run_split"] = len(runs) > 1
        out.append(win)

    # One extra query for the whole strip: when each run began. That is what
    # makes run_id actionable -- a window served minutes after a restart ran
    # against a cold program cache and a cold account overlay, so its timings
    # are not comparable to one served hours in.
    run_ids = sorted({w["run_id"] for w in out if w["run_id"]})
    starts = {}
    if run_ids:
        try:
            quoted = ",".join("'" + r.replace("'", "") + "'" for r in run_ids)
            _, rrows = clickhouse(
                "SELECT run_id, toString(min(ts)) AS started, uniqExact(slot) AS slots "
                f"FROM bifrost_miniblocks WHERE run_id IN ({quoted}) "
                f"  AND local_builder_id = '{dep()["builder"]}' GROUP BY run_id")
            starts = {r[0]: (r[1], ch_int(r[2])) for r in rrows}
        except Exception:
            starts = {}
    for win in out:
        started, run_slots = starts.get(win["run_id"], (None, 0))
        win["run_started"] = started
        win["run_slots"] = run_slots
        age = None
        if started:
            a, b = epoch(started), epoch(win["ts"])
            age = None if (a is None or b is None) else b - a
        win["run_age"] = age
        win["run_cold"] = age is not None and age < COLD_RUN_SECONDS

    _cache.update(windows=out, at=now)
    return out


def copy_btn(value):
    """A copy affordance that lives inside the chip's <a>. It is a span, not a
    button, because a button nested in an anchor is invalid HTML; the click is
    intercepted in JS so copying never navigates."""
    return (f'<span class="cp" data-c="{html.escape(str(value), quote=True)}" '
            f'role="button" tabindex="0" title="copy {html.escape(str(value))}"'
            f'>copy</span>')



def copy_val(value, cls=""):
    """The VALUE as the copy control: no separate button.

    `.cp` is opacity:0 until a `.chip`/`.hascp`/`tr` ancestor is hovered, so
    on a plain card row it was invisible and looked broken. Here the number
    is the affordance -- it changes colour on hover and copies on click."""
    v = html.escape(str(value), quote=True)
    return (f'<span class="cpv{" " + cls if cls else ""}" data-c="{v}" '
            f'role="button" tabindex="0" title="click to copy {v}">{v}</span>')

def cold_why(w):
    """Why this window is marked cold, in its own numbers.

    Escaped for an HTML attribute because it is read by the tooltip script,
    not rendered as markup."""
    age = w.get("run_age")
    mins = "" if age is None else (f"{int(age)}s" if age < 90
                                   else f"{int(age // 60)}m {int(age % 60)}s")
    started = (w.get("run_started") or "")[:19]
    return html.escape(
        f"This window began {mins} after builder run "
        f"{short_run(w.get('run_id',''))} started"
        + (f" at {started} UTC" if started else "")
        + f", inside the first {COLD_RUN_SECONDS // 60} minutes of the process. "
        "A fresh process starts with an empty program cache and an empty "
        "account overlay, so early extends pay for JIT compiles and account "
        "loads that a warmed process has already done. Treat this window's "
        "extend and commit timings as not comparable with one served hours "
        "into the same run.", quote=True)


def short_run(run_id):
    """run_id is a UUID; the chip has room for its first block only. The full
    value is in the chip title and is copyable from there."""
    return run_id.split("-")[0] if run_id else "?"


def short_id(identity):
    """Chip-sized rendering. The full identity is always in the title attribute
    and is printed in full in the expanded panel."""
    return identity if len(identity) <= 14 else f"{identity[:6]}…{identity[-4:]}"


def epoch(ts_utc):
    """Epoch seconds from a ClickHouse naive-UTC string, or None."""
    try:
        return dt.datetime.fromisoformat(ts_utc[:26]).replace(tzinfo=dt.UTC).timestamp()
    except (ValueError, TypeError):
        return None


def age_html(ts_utc, suffix=" ago"):
    """A live-ticking age. The rendered text is the server's answer at render
    time and stands on its own without JS; `data-t` lets the browser keep
    counting from there."""
    at = epoch(ts_utc)
    stamp = "" if at is None else f' data-t="{at:.0f}"'
    return f'<span class="age"{stamp}>{ago(ts_utc)}{suffix}</span>'


def ago(ts_utc):
    """'3h 12m' style age. ClickHouse hands back naive UTC strings."""
    at = epoch(ts_utc)
    if at is None:
        return "?"
    secs = int(dt.datetime.now(dt.UTC).timestamp() - at)
    if secs < 0:
        return "now"
    days, rem = divmod(secs, 86400)
    hours, rem = divmod(rem, 3600)
    mins, sec = divmod(rem, 60)
    if days:
        return f"{days}d {hours}h"
    if hours:
        return f"{hours}h {mins}m"
    if mins:
        return f"{mins}m {sec}s"
    return f"{sec}s"


# --------------------------------------------------------------------- rounds

def slot_rounds(slot):
    """One entry per auction round: our offers, and the winner echo.
    Rounds where the relay never echoed a winner simply have winner=None."""
    if dep().get("source") == "relay":
        return relay_slot_rounds(slot)
    _, rows = clickhouse(
        "SELECT index_in_slot, kind, toString(ts) AS ts, order_count, transaction_count, "
        "       bundle_count, reward, execution_cost, selected_cu, is_last, "
        "       won_by_us, uuid, connector_identity, run_id, instance_id, seq_id, "
        f"       countSubstrings(payload, unhex('{VOTE_ID_HEX}')) AS votes, "
        # Only the winner's payload comes back. A `selected` payload embeds
        # whole transactions and runs to a hundred kilobytes, so pulling every
        # one of them to count refs would cost megabytes a slot.
        "       if(kind = 'winner', hex(payload), '') AS wire "
        f"FROM bifrost_miniblocks WHERE slot = {int(slot)} ORDER BY index_in_slot, kind, ts")
    rounds = {}
    for r in rows:
        idx = ch_int(r[0])
        item = {"ts": r[2], "orders": ch_int(r[3]), "txs": ch_int(r[4]),
                "bundles": ch_int(r[5]), "reward": ch_int(r[6]),
                "exec_cost": ch_int(r[7]), "sel_cu": ch_int(r[8]),
                "is_last": r[9] in TRUEISH, "won": r[10] in TRUEISH,
                "uuid": r[11], "connector": r[12], "run_id": r[13],
                "instance": r[14], "seq_id": ch_int(r[15]),
                "votes": ch_int(r[16], -1)}
        slot_round = rounds.setdefault(idx, {"round": idx, "offers": [], "winner": None})
        if r[1] == "winner":
            # transaction_count and bundle_count are written from
            # BuilderOriginatedOrders, which holds only the orders the sending
            # builder ORIGINATED. A foreign winner attaches none, so both
            # columns read 0 -- or, when it attaches some, a number that has
            # nothing to do with the block it won. The refs are the truth, so
            # they are counted here and the columns ignored.
            #
            # Votes cannot come from the payload on this side: a winner tx ref
            # is a bare SigPrefix with no bytes, so there is nothing to find the
            # vote program id in. -1 means unknown; the comparison tab
            # classifies them against the block instead.
            item["votes"] = -1
            try:
                refs = _decode_refs(bytes.fromhex(r[17]))
            except Exception:
                item["wire_ok"] = False
            else:
                item["txs"] = sum(1 for k, _ in refs if k == "tx")
                item["bundles"] = sum(1 for k, _ in refs if k == "bundle")
                item["wire_ok"] = len(refs) == item["orders"]
            slot_round["winner"] = item
        else:
            slot_round["offers"].append(item)
    return [rounds[k] for k in sorted(rounds)]


def sol(lamports):
    return f"{lamports/1e9:.6f}"


# ------------------------------------------------------- extends, per round

# Status enum as the simulator reports it on the wire.
EXT_STATUS = {0: "UNKNOWN", 1: "SUCCESS", 2: "NOT_READY", 3: "REJECTED",
              4: "THROTTLED", 5: "UNAVAILABLE"}


def _rfc3339_ns(stamp):
    """InfluxDB RFC3339 -> epoch nanoseconds, kept integral so sub-ms survives."""
    import calendar
    date, _, rest = stamp.partition("T")
    clock, _, frac = rest.rstrip("Z").partition(".")
    y, mo, d = (int(x) for x in date.split("-"))
    h, mi, s = (int(x) for x in clock.split(":"))
    return (calendar.timegm((y, mo, d, h, mi, s, 0, 0, 0)) * 10**9
            + int((frac + "0" * 9)[:9]))


def _p50(values):
    ordered = sorted(values)
    return ordered[(len(ordered) - 1) // 2] if ordered else 0


SOLANA_RPC = os.environ.get("SOLANA_RPC", "")
_block_cache = {}
_block_lock = threading.Lock()


def block_index(slot):
    """The slot's block indexed by SigPrefix: signature, account keys with
    their writability, and whether the transaction is a vote.

    `transactionDetails: accounts` already returns every key's `writable` flag
    with the address-lookup tables RESOLVED, so one call serves both the vote
    columns and the conflict DAG. Reconstructing writability by hand from the
    message header disagrees with the runtime on roughly one transaction in
    250 -- an account invoked as a program is demoted to readonly -- so the
    resolved flags are worth the heavier response."""
    if not SOLANA_RPC:
        return None
    with _block_lock:
        hit = _block_cache.get(slot)
    if hit is not None:
        return hit
    # A shared endpoint answers 429 under load and the block is 8 MB, so a
    # failure here is usually "come back in a moment", not "no such block".
    blk = None
    for attempt in range(4):
        try:
            req = urllib.request.Request(
                SOLANA_RPC, headers={"Content-Type": "application/json"},
                data=json.dumps({"jsonrpc": "2.0", "id": 1, "method": "getBlock",
                                 "params": [int(slot), {
                                     "encoding": "json",
                                     "transactionDetails": "accounts",
                                     "rewards": False,
                                     "maxSupportedTransactionVersion": 0}]}).encode())
            blk = json.load(urllib.request.urlopen(req, timeout=120)).get("result")
            break
        except urllib.error.HTTPError as err:
            if err.code != 429 or attempt == 3:
                raise RuntimeError(f"getBlock({slot}) failed: HTTP {err.code}")
            time.sleep(1.5 * (attempt + 1))
        except Exception as err:
            raise RuntimeError(f"getBlock({slot}) failed: "
                               f"{type(err).__name__}: {str(err)[:80]}")
    if blk is None:
        raise RuntimeError(f"getBlock({slot}) returned nothing")
    index = {}
    for t in (blk or {}).get("transactions", []):
        sig = t["transaction"]["signatures"][0]
        keys = [(k["pubkey"], bool(k.get("writable"))) if isinstance(k, dict)
                else (k, False) for k in t["transaction"]["accountKeys"]]
        prefix = b58decode(sig)[:16]
        index[prefix] = {
            "sig": sig, "prefix": b58encode(prefix), "keys": keys,
            "vote": any(k == VOTE_PROGRAM for k, _ in keys)}
    with _block_lock:
        if len(_block_cache) > 8:
            _block_cache.clear()
        _block_cache[slot] = index
    return index


def slot_votes(slot):
    """Which of this slot's transactions are votes, keyed by SigPrefix.

    Miniblocks DO carry votes -- measured on slot 439391881, 388 of the
    winner's 553 transaction refs were votes, and 680 of our 1,209 selected
    signatures. So "non-vote" is a real distinction and not a formality.

    Needs the block, hence an RPC call, hence optional: without SOLANA_RPC, or
    when the call fails, the non-vote columns read as unknown rather than as
    zero."""
    try:
        index = block_index(slot)
    except RuntimeError:
        return None
    return None if index is None else {p: v["vote"] for p, v in index.items()}


VOTE_PROGRAM = "Vote111111111111111111111111111111111111111"
# The 32-byte program id as it appears verbatim in a transaction's account
# keys. A `selected` payload carries whole transactions, so counting these
# occurrences classifies every offered transaction EXACTLY -- including ones
# that never landed, which a chain lookup cannot classify at all.
VOTE_ID_HEX = "0761481d357474bb7c4d7624ebd3bdb3d8355e73d11043fc0da3538000000000"
_B58 = "123456789ABCDEFGHJKLMNPQRSTUVWXYZabcdefghijkmnopqrstuvwxyz"


def b58decode(s):
    n = 0
    for c in s:
        n = n * 58 + _B58.index(c)
    body = n.to_bytes((n.bit_length() + 7) // 8, "big") if n else b""
    return b"\0" * (len(s) - len(s.lstrip("1"))) + body


def b58encode(raw):
    n = int.from_bytes(raw, "big")
    out = ""
    while n:
        n, rem = divmod(n, 58)
        out = _B58[rem] + out
    return "1" * (len(raw) - len(raw.lstrip(b"\0"))) + out


def slot_offer_sigs(slot):
    """Per OFFER (keyed by miniblock uuid) the 16-byte SigPrefix of every
    transaction in it, so each row of the offers table can be split into vote
    and non-vote.

    Prefixes rather than full signatures: a slot's selected rows carry 24k-37k
    signatures, ~2-3 MiB of base58, and only the first 16 bytes are needed to
    match the block. ClickHouse does the truncation, which cuts the transfer
    to roughly a third."""
    out = {}
    try:
        _, rows = clickhouse(
            "SELECT uuid, arrayStringConcat(arrayMap("
            "  s -> hex(substring(base58Decode(s), 1, 16)), signatures), ',') AS pfx "
            f"FROM bifrost_miniblocks WHERE slot = {int(slot)} "
            f"  AND kind = 'selected' AND local_builder_id = '{dep()["builder"]}'")
    except Exception:
        return out
    for r in rows:
        if not r[0]:
            continue
        out[r[0]] = [bytes.fromhex(h) for h in (r[1] or "").split(",") if h]
    return out


def slot_our_sigs(slot):
    """Our offered signatures per round. `selected` rows are cumulative
    prefixes, so the union across a round is the final offer's membership."""
    out = {}
    try:
        _, rows = clickhouse(
            "SELECT index_in_slot, arrayDistinct(arrayFlatten(groupArray(signatures))) "
            "  AS sigs FROM bifrost_miniblocks "
            f"WHERE slot = {int(slot)} AND kind = 'selected' "
            f"  AND local_builder_id = '{dep()["builder"]}' GROUP BY index_in_slot")
    except Exception:
        return out
    for r in rows:
        raw = (r[1] or "").strip("[]")
        sigs = [x.strip().strip("'") for x in raw.split(",") if x.strip()]
        out[ch_int(r[0])] = sigs
    return out


def slot_winner_refs(slot):
    """Decode each foreign winner payload into its transaction and bundle refs.

    A foreign winner row reports transaction_count=0 and bundle_count=0 -- the
    counts are only populated for our own blocks -- but the payload carries the
    composition. Layout is a 55-byte header then tagged records:
    u32 0 + 16-byte SigPrefix for a transaction, u32 1 + 32-byte id for a
    bundle. Validated against order_count on every row."""
    out = {}
    try:
        _, rows = clickhouse(
            "SELECT index_in_slot, order_count, hex(payload) AS payload "
            f"FROM bifrost_miniblocks WHERE slot = {int(slot)} AND kind = 'winner' "
            f"  AND local_builder_id = '{dep()["builder"]}' AND length(payload) > 55")
    except Exception:
        return out
    for r in rows:
        try:
            idx, want, b = ch_int(r[0]), ch_int(r[1]), bytes.fromhex(r[2])
        except (ValueError, TypeError):
            continue
        try:
            refs = _decode_refs(b)
        except ValueError:                  # layout did not hold; do not guess
            continue
        if len(refs) != want:
            continue
        out[idx] = {"txs": [r for k, r in refs if k == "tx"],
                    "bundles": sum(1 for k, _ in refs if k == "bundle"),
                    # kept for the false-positive check, which needs identity
                    # rather than a count
                    "bundle_ids": [r for k, r in refs if k == "bundle"]}
    return out


def slot_logs(slot, stamps):
    """warn / error / fatal log lines for one slot, from ClickStack.

    Attribution is exact where it can be: 1,105 of the recent error rows carry
    LogAttributes['slot'], so those are matched on the slot itself and need no
    clock. Lines without that attribute -- ALT refresh failures, teardowns --
    are picked up by time window instead and flagged as such, because they are
    often the most interesting ones and dropping them would hide the cause.

    otel's clock agrees with InfluxDB: on slot 440027607 the tagged errors span
    09:00:30.087-.400 against sim-extend's 09:00:30.075-.400. That is unlike
    bifrost_events, which has been seen 899ms out, so the window is taken from
    InfluxDB times when we have them."""
    # Two different reasons for no logs, and they were reported identically:
    # an unconfigured ClickStack, and a slot with no miniblock rows to derive a
    # time window from (which happens exactly when the builder was down -- the
    # case you most want logs for).
    if not (otel_conf()[0] and otel_conf()[4]):
        return {"unconfigured": True}
    if not stamps:
        return {"nowindow": True}
    pad = dt.timedelta(seconds=6)
    lo = (dt.datetime.fromisoformat(min(stamps)[:26]) - pad
          ).strftime("%Y-%m-%d %H:%M:%S")
    hi = (dt.datetime.fromisoformat(max(stamps)[:26]) + pad
          ).strftime("%Y-%m-%d %H:%M:%S")
    try:
        rows = otel(
            "SELECT toString(Timestamp) AS ts, SeverityText AS sev, Body AS body, "
            "  LogAttributes['slot'] AS s, LogAttributes['index'] AS idx "
            "FROM otel_logs "
            f"WHERE ServiceName = '{otel_conf()[4]}' "
            f"  AND Timestamp >= '{lo}' AND Timestamp <= '{hi}' "
            "  AND SeverityText IN ('warn','error','fatal') "
            f"  AND (LogAttributes['slot'] = '{int(slot)}' "
            "       OR LogAttributes['slot'] = '') "
            "ORDER BY Timestamp LIMIT 4000")
    except Exception as exc:
        return {"err": str(exc)[:140]}
    out = []
    for r in rows:
        out.append({"t": _rfc3339_ns(r[0][:26].replace(" ", "T")),
                    "sev": r[1], "body": r[2],
                    "slot": ch_int(r[3], 0), "idx": r[4],
                    "tagged": bool(r[3])})
    return {"rows": out, "window": (lo, hi)}


def slot_builder_events(slot, stamps):
    """The builder's own view of the slot, from bifrost_events.

    This is ClickHouse, a different clock from InfluxDB, so it cannot simply be
    interleaved: the two have been observed 899ms apart on one slot and within
    5ms on another. But `round_committed` exists on BOTH sides -- the builder
    logs it here, the simulator emits sim-commit for the same round -- so the
    shift can be measured per slot and applied.

    It is a genuine clock offset rather than latency: across the rounds of a
    slot the per-round differences agree to 0.1ms while being 899ms from zero.
    Parallel, just displaced. The measured offset and its spread are reported
    alongside so the alignment is auditable rather than assumed."""
    if not stamps:
        return {}
    pad = dt.timedelta(minutes=10)
    lo = (dt.datetime.fromisoformat(min(stamps)[:26]) - pad
          ).strftime("%Y-%m-%d %H:%M:%S")
    hi = (dt.datetime.fromisoformat(max(stamps)[:26]) + pad
          ).strftime("%Y-%m-%d %H:%M:%S")
    try:
        _, rows = clickhouse(
            "SELECT event, toString(ts) AS at, "
            "  attrs['leader_state'] AS leader_state, attrs['identity'] AS identity, "
            "  attrs['source'] AS source, attrs['won_by_us'] AS won_by_us, "
            "  toInt64OrZero(toString(nums['index'])) AS idx, "
            "  toInt64OrZero(toString(nums['parent_slot'])) AS parent_slot, "
            "  toInt64OrZero(toString(nums['chosen_refs'])) AS chosen_refs, "
            "  toInt64OrZero(toString(nums['expected_refs'])) AS expected_refs "
            f"FROM bifrost_events WHERE ts >= '{lo}' AND ts <= '{hi}' "
            f"  AND instance_id = '{dep()["instance"]}' AND nums['slot'] = {int(slot)} "
            "  AND event IN ('progress','bank_ready','round_winner',"
            "                'promote_mismatch','round_committed','dispatched') "
            "ORDER BY ts")
    except Exception:
        return {}
    out = []
    for r in rows:
        out.append({"event": r[0], "t": _rfc3339_ns(r[1][:26].replace(" ", "T")),
                    "leader_state": r[2], "identity": r[3], "source": r[4],
                    "won_by_us": r[5], "idx": ch_int(r[6]),
                    "parent_slot": ch_int(r[7]), "chosen_refs": ch_int(r[8]),
                    "expected_refs": ch_int(r[9])})
    return {"events": out}


# An alignment measured from pairs this far apart is not a clock offset, it is
# two different clocks being mixed. Seen when a deployment names both simulator
# hosts and their clocks sit 12.5s apart: the join on (slot, round) still
# succeeds, because both replay the same winner block, so the result looks
# valid while being nonsense. Refuse rather than shift by it.
MAX_ALIGN_SPREAD_MS = 5.0


def builder_offset(builder, commits):
    """Nanoseconds to add to a ClickHouse timestamp to put it on the InfluxDB
    clock. Anchored on round_committed, which both stores record.

    The builder logs round_committed when it RECEIVES the commit response; the
    simulator writes sim-commit when the body finishes. So for each round

        influx - clickhouse = (offset) - (response latency),   latency >= 0

    and the offset is the MAXIMUM of those differences, not the median: the
    fastest round is the one carrying the least latency, and every other pair
    is that same offset plus a delay we do not want to bake in. Taking the
    median instead shifted every builder event earlier by the typical latency.

    Returns (offset_ns, spread_ms, pairs). offset is None when the pairs
    disagree by more than MAX_ALIGN_SPREAD_MS, which means they are not
    measuring one offset."""
    if not builder or not commits:
        return None, None, 0
    ch_by_round = {e["idx"]: e["t"] for e in builder.get("events", [])
                   if e["event"] == "round_committed"}
    diffs = [commits[i]["t"] - ch_by_round[i]
             for i in ch_by_round if isinstance(i, int) and i in commits]
    if not diffs:
        return None, None, 0
    diffs.sort()
    spread = (diffs[-1] - diffs[0]) / 1e6
    if spread > MAX_ALIGN_SPREAD_MS:
        return None, spread, len(diffs)
    return diffs[-1], spread, len(diffs)


_relayclock = {}
_relayclock_lock = threading.Lock()


def relay_clock_offset(slot):
    """Nanoseconds the RELAY's clock runs ahead of this builder's ClickHouse.

    Needed only for a relay-sourced deployment, whose offer rows come from the
    relay while its events come from its own ClickHouse. The mock builder runs
    on a machine 12.6 SECONDS behind the relay, so unaligned its timeline put
    the offers twelve thousand milliseconds after the events that produced
    them.

    Anchored on the miniblock uuid, which both stores record: the builder logs
    `dispatched` with attrs['uuid'] when it sends a rung, and the relay logs
    `submitted` for the same uuid when it arrives. So

        relay - clickhouse = offset + flight time,   flight time >= 0

    and the offset is the MINIMUM, for the same reason builder_offset takes a
    maximum -- the fastest rung carries the least delay. Measured on slot
    442839536: 103 of 103 rungs matched, min 12,576.042 ms, spread 0.320 ms."""
    key = (dkey(), slot)
    with _relayclock_lock:
        if key in _relayclock:
            return _relayclock[key]
    out = (None, None, 0)
    try:
        _, rows = clickhouse(
            "SELECT attrs['uuid'] AS u, toUnixTimestamp64Nano(ts) AS t "
            f"FROM bifrost_events WHERE nums['slot'] = {int(slot)} "
            f"AND instance_id = '{dep()['instance']}' "
            "AND event = 'dispatched' AND attrs['uuid'] != '' LIMIT 400")
        ch = {u: int(t) for u, t in rows if t.isdigit()}
        if ch:
            quoted = ",".join("'" + u + "'" for u in ch
                              if re.fullmatch(r"[0-9a-f-]{36}", u))
            if quoted:
                _, rl = relay(
                    "SELECT toString(mini_block_uuid) AS u,"
                    " toUnixTimestamp64Nano(timestamp) AS t"
                    " FROM relay.mini_block_events"
                    f" WHERE event = 'submitted' AND mini_block_uuid IN ({quoted})")
                d = sorted(int(t) - ch[u] for u, t in rl if u in ch)
                if d:
                    spread = (d[-1] - d[0]) / 1e6
                    out = ((d[0], spread, len(d)) if spread <= MAX_ALIGN_SPREAD_MS
                           else (None, spread, len(d)))
    except Exception:
        out = (None, None, 0)
    with _relayclock_lock:
        if len(_relayclock) > 64:
            _relayclock.clear()
        _relayclock[key] = out
    return out


def slot_relay(slot, stamps):
    """Per-round opponent view from the relay, keyed by index_in_slot.

    Two different things are collected for the opponent, and which one the
    table shows depends on who won:

      won_round   the round_chosen event -- their block AS ACCEPTED, the
                  authoritative reward/CU/orders for the round
      best_offer  their highest `submitted` offer, which is what to compare
                  against when the round did not go to them

    Also carries our own offer count and rejection reason as the relay saw
    them, which our own data cannot show: bifrost_miniblocks records what we
    sent, never the relay's verdict on it."""
    if not stamps or not (RELAY_URL and RELAY_DS_UID):
        return {}
    pad = dt.timedelta(minutes=10)
    lo = (dt.datetime.fromisoformat(min(stamps)[:26]) - pad
          ).strftime("%Y-%m-%d %H:%M:%S")
    hi = (dt.datetime.fromisoformat(max(stamps)[:26]) + pad
          ).strftime("%Y-%m-%d %H:%M:%S")
    ours = dep()["relay_builder"].replace("'", "")
    cols, rows = relay(
        "SELECT index_in_slot AS rnd,"
        " argMaxIf(assumeNotNull(builder_id), assumeNotNull(reward),"
        "          event = 'round_chosen') AS win_builder,"
        " maxIf(assumeNotNull(reward), event = 'round_chosen') AS win_reward,"
        " argMaxIf(assumeNotNull(execution_cost), assumeNotNull(reward),"
        "          event = 'round_chosen') AS win_cu,"
        " argMaxIf(order_count, assumeNotNull(reward),"
        "          event = 'round_chosen') AS win_orders,"
        f" argMaxIf(assumeNotNull(builder_id), assumeNotNull(reward),"
        f"          event = 'submitted' AND builder_id != '{ours}') AS opp_builder,"
        f" maxIf(assumeNotNull(reward),"
        f"       event = 'submitted' AND builder_id != '{ours}') AS opp_reward,"
        f" argMaxIf(assumeNotNull(execution_cost), assumeNotNull(reward),"
        f"          event = 'submitted' AND builder_id != '{ours}') AS opp_cu,"
        f" argMaxIf(order_count, assumeNotNull(reward),"
        f"          event = 'submitted' AND builder_id != '{ours}') AS opp_orders,"
        f" countIf(event = 'submitted' AND builder_id = '{ours}') AS our_subs,"
        f" anyIf(reason, event = 'offer_rejected'"
        f"       AND builder_id = '{ours}') AS our_reject"
        " FROM relay.mini_block_events"
        f" WHERE timestamp >= '{lo}' AND timestamp <= '{hi}'"
        f"   AND slot = {int(slot)}"
        " GROUP BY rnd ORDER BY rnd")
    if not rows:
        return {}
    at = {n: i for i, n in enumerate(cols)}
    out = {}
    for r in rows:
        def val(name):
            v = r[at[name]] if name in at else None
            return v

        def num(name):
            try:
                return int(val(name) or 0)
            except (TypeError, ValueError):
                return 0

        out[num("rnd")] = {
            "win_builder": val("win_builder") or "",
            "win_reward": num("win_reward"), "win_cu": num("win_cu"),
            "win_orders": num("win_orders"),
            "opp_builder": val("opp_builder") or "",
            "opp_reward": num("opp_reward"), "opp_cu": num("opp_cu"),
            "opp_orders": num("opp_orders"),
            "our_subs": num("our_subs"), "our_reject": val("our_reject") or ""}
    return out


def slot_commits(slot, stamps):
    """sim-commit for one slot, bucketed by round via the same `index` field.

    When we lose a round the commit is a REPLAY of the foreign winner's block,
    so body_us here is the cost of replaying someone else's composition before
    we can build on top of it. `replayed` is an ORDER COUNT, not a duration."""
    if not stamps:
        return {}
    pad = dt.timedelta(seconds=150)
    lo = (dt.datetime.fromisoformat(min(stamps)[:26]) - pad
          ).strftime("%Y-%m-%dT%H:%M:%SZ")
    hi = (dt.datetime.fromisoformat(max(stamps)[:26]) + pad
          ).strftime("%Y-%m-%dT%H:%M:%SZ")
    # sim-context rides along: one query, and it is the timeline's t0 -- the
    # moment a leader-window context installed and sequencing could begin.
    series = influx_series(
        'SELECT "index","body_us","queue_us","replayed","critical_path","initial_width","promoted_len","applied",'
        '"winner","refusal","parent_slot","hold_us","host_id" '
        f'FROM "sim-commit","sim-context" WHERE slot = {int(slot)} '
        + "".join(f"AND \"host_id\" != '{h}' " for h in OFF_CHAIN)
        + sim_pin()
        + f"AND time >= '{lo}' AND time <= '{hi}'")
    ctx, cols, rows = None, [], []
    for ser in series:
        if ser["name"] == "sim-context":
            c = {n: i for i, n in enumerate(ser["columns"])}
            v = ser["values"][0]
            ctx = {"t": _rfc3339_ns(v[0]),
                   "parent": int(v[c["parent_slot"]] or 0)
                   if "parent_slot" in c else 0}
        elif ser["name"] == "sim-commit":
            cols, rows = ser["columns"], ser["values"]
    if not rows:
        return {"_context": ctx} if ctx else {}
    at = {name: i for i, name in enumerate(cols)}
    out = {}
    if ctx:
        out["_context"] = ctx
    for r in rows:
        def num(field):
            try:
                return int(r[at[field]] or 0)
            except (TypeError, ValueError):
                return 0
        idx = num("index")
        e = out.setdefault(idx, {"n": 0, "body": 0, "replayed": 0,
                                 "promoted": 0, "queue": 0, "kind": 0,
                                 "refusal": 0, "critical_path": 0,
                                 "initial_width": 0, "t": None,
                                 "t_host": None})
        # `t` anchors the clock alignment, so it must come from ONE host. When
        # a deployment names several simulators their rows arrive interleaved
        # in time order, and letting the first row win handed the anchor to
        # whichever clock was furthest behind. Prefer this deployment's own
        # simulator; fall back to any host only if it wrote nothing.
        host = r[at["host_id"]] if "host_id" in at else None
        if e["t"] is None or (host == dep()["sim"] and e["t_host"] != dep()["sim"]):
            e["t"] = _rfc3339_ns(r[at["time"]])
            e["t_host"] = host
        e["n"] += 1
        e["body"] += num("body_us")
        e["queue"] += num("queue_us")
        e["replayed"] += num("replayed")
        e["promoted"] += num("promoted_len")
        e["refusal"] += num("refusal")
        # The DAG the simulator measured while replaying this round's winner.
        # Unlike the extend path's, this one covers the WHOLE miniblock in a
        # single call, so it is the number a round-level rebuild is checked
        # against. Keep the largest: a round commits once, but a retry would
        # re-emit and the fuller graph is the one that ran.
        e["critical_path"] = max(e.get("critical_path", 0), num("critical_path"))
        e["initial_width"] = max(e.get("initial_width", 0), num("initial_width"))
        # workers.rs winner_kind(): 0 empty, 1 promote, 2 replay. Keep the
        # heaviest kind seen -- a replay is what actually costs.
        e["kind"] = max(e["kind"], num("winner"))
    return out


# workers.rs winner_kind()
COMMIT_KIND = {0: "empty", 1: "promote", 2: "replay"}


def commit_cell(com, rnd, ready_window=None):
    """The commit this round had to WAIT ON -- the previous round's.

    Commit N applies round N's winner and round N+1 extends on top of it, so
    the cost gating round N is commit N-1, and round 0 has none.

    A commit is also not always a replay, and calling it one hides the single
    biggest cost difference in the round.

      replay   we lost, so their winning block is re-executed on our bank
               before we can extend on top of it -- tens of milliseconds
      promote  we won, so the prefix we already hold is just pointed at -- a
               pointer move, tens of microseconds
      empty    a winnerless round; nothing to apply
    """
    if rnd == 0:
        # Nothing to replay before the first round; it builds on the parent
        # bank. The parent's own timings live in their own strip above the
        # table, not crammed into this cell.
        return ('<span class="dim">&mdash;</span>'
                '<div class="basis">nothing to replay</div>')
    if not com:
        return '<span class="dim">&mdash;</span>'
    kind = COMMIT_KIND.get(com["kind"], "?")
    if kind == "replay":
        return (f'{ms(com["body"])}<div class="basis">replay '
                f'{com["replayed"]:,} orders</div>')
    if kind == "promote":
        return (f'{ms(com["body"])}<div class="basis">promote, no replay</div>')
    return f'{ms(com["body"])}<div class="basis">empty round</div>'


def slot_extends(slot, stamps):
    """sim-extend points for one slot, bucketed by auction round.

    Exact attribution, not a timestamp join: workers.rs emits
    ("index", round.index_in_slot) on every point.

    `slot` and `index` are FIELDS, not tags, so InfluxQL cannot GROUP BY them
    and an unbounded predicate would walk the whole 720h retention -- hence the
    window, taken from the slot's own miniblock timestamps.

    Refused extends emit no datapoint at all: a THROTTLED request is rejected
    before the worker runs, so `n` counts ACCEPTED calls only."""
    if not stamps:
        return {}
    # The window is derived from ClickHouse timestamps but applied to InfluxDB,
    # and the two stores are not always in step: normally within +-50ms, but
    # an 11.5s divergence has been observed in practice. The margin has to
    # cover that or the panel silently reports "0 ext" for a round that
    # really did extend.
    pad = dt.timedelta(seconds=150)
    lo = (dt.datetime.fromisoformat(min(stamps)[:26]) - pad
          ).strftime("%Y-%m-%dT%H:%M:%SZ")
    hi = (dt.datetime.fromisoformat(max(stamps)[:26]) + pad
          ).strftime("%Y-%m-%dT%H:%M:%SZ")
    cols, rows = influx(
        'SELECT "index","body_us","queue_us","orders","applied","status",'
        '"exec_wall_us","critical_path","initial_width","exec_pool","prefix_len",'
        '"cu","program_cache_us","program_cache_clone_us",'
        '"program_cache_compile_us","program_cache_compiles",'
        '"program_cache_entries","program_cache_entries_cloned",'
        '"program_cache_loaded" '
        f'FROM "sim-extend" WHERE slot = {int(slot)} '
        + "".join(f"AND \"host_id\" != '{h}' " for h in OFF_CHAIN)
        + sim_pin()
        + f"AND time >= '{lo}' AND time <= '{hi}'")
    if not rows:
        return {}
    at = {name: i for i, name in enumerate(cols)}
    buckets = {}
    for r in rows:
        def num(field):
            try:
                return int(r[at[field]] or 0)
            except (TypeError, ValueError):
                return 0
        buckets.setdefault(num("index"), []).append({
            "t": _rfc3339_ns(r[at["time"]]), "body": num("body_us"),
            "queue": num("queue_us"), "orders": num("orders"),
            "applied": num("applied"), "status": num("status"),
            "exec": num("exec_wall_us"),
            "crit": num("critical_path"), "iwidth": num("initial_width"),
            "pool": num("exec_pool"), "prefix": num("prefix_len"),
            "cu": num("cu"),
            "pc_us": num("program_cache_us"),
            "pc_clone_us": num("program_cache_clone_us"),
            "pc_compile_us": num("program_cache_compile_us"),
            "pc_compiles": num("program_cache_compiles"),
            "pc_entries": num("program_cache_entries"),
            "pc_cloned": num("program_cache_entries_cloned"),
            "pc_loaded": num("program_cache_loaded")})
    out = {}
    for idx, calls in buckets.items():
        calls.sort(key=lambda c: c["t"])
        body = [c["body"] for c in calls]
        # a point is written AFTER the body finishes, so its time is the
        # extend's completion; back out the first call's start to get the span
        start = calls[0]["t"] - calls[0]["body"] * 1000
        wall = max(1, (calls[-1]["t"] - start) // 1000)
        out[idx] = {
            "t_first": calls[0]["t"] - calls[0]["body"] * 1000,  # start, not completion
            "t_last": calls[-1]["t"],
            "n": len(calls), "body_sum": sum(body), "body_max": max(body),
            "body_p50": _p50(body), "queue_sum": sum(c["queue"] for c in calls),
            "exec_sum": sum(c["exec"] for c in calls), "wall": wall,
            "busy": 100.0 * sum(body) / wall,
            "orders": sum(c["orders"] for c in calls),
            "applied": sum(c["applied"] for c in calls),
            "statuses": sorted(
                ((EXT_STATUS.get(s, str(s)),
                  sum(1 for c in calls if c["status"] == s))
                 for s in {c["status"] for c in calls}), key=lambda kv: -kv[1]),
            # Program cache. Costs are per-call and sum; sizes are snapshots
            # taken inside one call and do not, so they are reported as maxima.
            "pc_us": sum(c["pc_us"] for c in calls),
            "pc_compile_us": sum(c["pc_compile_us"] for c in calls),
            "pc_compiles": sum(c["pc_compiles"] for c in calls),
            "pc_loaded": sum(c["pc_loaded"] for c in calls),
            "pc_clone_us": sum(c["pc_clone_us"] for c in calls),
            "pc_forks": sum(1 for c in calls if c["pc_clone_us"] or c["pc_cloned"]),
            "pc_cloned_max": max(c["pc_cloned"] for c in calls),
            "pc_entries_max": max(c["pc_entries"] for c in calls),
            # The DAG shape the simulator measured, per accepted call. These are
            # per CALL -- sixteen orders at a time -- not for the round's order
            # list, so they do not compare against a round-level rebuild.
            "exec_pool": max(c["pool"] for c in calls),
            "crit_max": max(c["crit"] for c in calls),
            "crit_sum": sum(c["crit"] for c in calls),
            "iwidth_p50": _p50([c["iwidth"] for c in calls]),
            "prefix_end": max(c["prefix"] for c in calls),
            "cu_end": max(c["cu"] for c in calls),
            "calls": [{"t": c["t"], "orders": c["orders"], "applied": c["applied"],
                       "crit": c["crit"], "iwidth": c["iwidth"],
                       "prefix": c["prefix"], "cu": c["cu"], "body": c["body"],
                       "exec": c["exec"], "status": c["status"]} for c in calls],
        }
    return out


# ------------------------------------------------------------- conflict DAG
#
# The simulator does not ship its DAG anywhere -- `sim-extend` and `sim-commit`
# carry only its SHAPE (critical_path, initial_width, exec_pool). So the graph
# here is rebuilt, by porting simulation-service/src/replay.rs `build_stream`
# line for line: RAW and WAW edges through `last_writer`, WAR edges through
# `readers_since_write`, then linear runs coalesced into chains.
#
# Two things make the rebuild checkable rather than decorative:
#
#   * the account keys come from the block with the address-lookup tables
#     ALREADY RESOLVED, so the read/write sets are the ones the runtime used,
#     not a guess;
#   * `sim-commit` records the critical_path and initial_width the simulator
#     itself measured while replaying the winner, so the rebuild can be scored
#     against it. On the cleanest round measured -- slot 440267808 round 0, two
#     orders unresolved -- the rebuilt critical path was 55 against a recorded
#     55, and the initial width 32 against 33. Every panel shows that
#     comparison rather than asserting the graph is right.
#
# The residual is foreign bundles. A bundle reaches us as a 32-byte id; its
# member transactions are only knowable if WE received the bundle too, and the
# builder that won a round usually has bundles we never saw. Those orders are
# counted and reported, never silently dropped.

MAX_CHAIN_TXS = 64          # replay.rs


def dag_stream(orders, merge_chains):
    """Port of replay.rs build_stream(). `orders` is an ordered list of
    {"txs": [{"keys": [(pubkey, writable)], "sig": str}], "is_bundle": bool}.

    merge_chains follows the caller the simulator itself uses: the extend path
    passes false (every order is its own chain, because the round-budget
    verdict can refuse an order a merged chain's worker would already have
    carried forward), the winner-replay path passes true."""
    n = len(orders)
    last_writer, readers = {}, {}
    blocked = [0] * n
    dependents = [[] for _ in range(n)]
    for i, order in enumerate(orders):
        deps = set()
        for tx in order["txs"]:
            for key, writable in tx["keys"]:
                writer = last_writer.get(key)
                if writer is not None:
                    deps.add(writer)                    # RAW and WAW
                if writable:
                    deps.update(readers.get(key, ()))   # WAR
        for tx in order["txs"]:
            for key, writable in tx["keys"]:
                if writable:
                    last_writer[key] = i
                    readers.pop(key, None)
                else:
                    readers.setdefault(key, []).append(i)
        blocked[i] = len(deps)
        for dep in deps:
            dependents[dep].append(i)

    # An order touching a duplicated signature never merges: the settle verdict
    # refuses duplicates, and a refused order's writes must not reach a
    # same-chain successor.
    dup = [False] * n
    if merge_chains:
        holder = {}
        for i, order in enumerate(orders):
            for tx in order["txs"]:
                if tx["sig"] in holder:
                    dup[holder[tx["sig"]]] = True
                    dup[i] = True
                else:
                    holder[tx["sig"]] = i

    # A linear run: order i flows into its sole dependent when it is also that
    # dependent's sole blocker, and neither side is a bundle.
    nxt = [None] * n
    if merge_chains:
        for i in range(n):
            if orders[i]["is_bundle"] or dup[i] or len(dependents[i]) != 1:
                continue
            j = dependents[i][0]
            if blocked[j] == 1 and not orders[j]["is_bundle"] and not dup[j]:
                nxt[i] = j

    # Links point forward, so an ascending sweep reaches every head first.
    chain_of = [-1] * n
    chains = []
    for start in range(n):
        if chain_of[start] != -1:
            continue
        cid = len(chains)
        chain_of[start] = cid
        if orders[start]["is_bundle"]:
            chains.append([start])
            continue
        members, ntx, cur = [start], len(orders[start]["txs"]), start
        while nxt[cur] is not None:
            j = nxt[cur]
            if ntx + len(orders[j]["txs"]) > MAX_CHAIN_TXS:
                break
            chain_of[j] = cid
            members.append(j)
            ntx += len(orders[j]["txs"])
            cur = j
        chains.append(members)

    m = len(chains)
    cblocked = [0] * m
    cdeps = [[] for _ in range(m)]
    seen = set()
    for i, targets in enumerate(dependents):
        for t in targets:
            a, b = chain_of[i], chain_of[t]
            if a != b and (a, b) not in seen:
                seen.add((a, b))
                cdeps[a].append(b)
                cblocked[b] += 1
    # Height is the longest chain-path below, computable in reverse because an
    # edge always points at a chain with a larger head index.
    height = [0] * m
    for cid in range(m - 1, -1, -1):
        for nb in cdeps[cid]:
            if height[nb] + 1 > height[cid]:
                height[cid] = height[nb] + 1
    return {"chains": chains, "chain_of": chain_of, "cdeps": cdeps,
            "cblocked": cblocked, "height": height,
            "critical_path": (max(height) + 1) if height else 0,
            "initial_width": sum(1 for b in cblocked if b == 0)}


def dag_schedule(stream, weights, pool):
    """Replay the simulator's dispatch: ready chains pop deepest-remaining-path
    first onto `pool` workers -- replay.rs keeps `ready` as a max-heap on
    (height, id) and hands the top of it to whichever worker is idle.

    The clock is MODEL time in compute units, not wall time. A chain costs the
    sum of its members' CU, so the x axis answers "how long would this DAG take
    on `pool` workers if cost tracked CU", which is the question the shape is
    for. Wall time per extend is measured separately and shown beside it."""
    import heapq

    m = len(stream["chains"])
    cost = [max(1, sum(weights.get(i, 0) for i in members))
            for members in stream["chains"]]
    remaining = list(stream["cblocked"])
    ready = [(-stream["height"][i], i) for i in range(m) if remaining[i] == 0]
    heapq.heapify(ready)
    running = []                       # (finish_time, chain, worker)
    idle = list(range(max(1, pool)))
    now = 0
    out = [None] * m
    while ready or running:
        while ready and idle:
            _, cid = heapq.heappop(ready)
            worker = idle.pop(0)
            out[cid] = {"w": worker, "t0": now, "t1": now + cost[cid]}
            heapq.heappush(running, (now + cost[cid], cid, worker))
        if not running:
            break
        now = running[0][0]
        while running and running[0][0] == now:
            _, cid, worker = heapq.heappop(running)
            idle.append(worker)
            idle.sort()
            for nb in stream["cdeps"][cid]:
                remaining[nb] -= 1
                if remaining[nb] == 0:
                    heapq.heappush(ready, (-stream["height"][nb], nb))
    span = max((s["t1"] for s in out if s), default=0)
    # The critical path is a WALK from the deepest chain downward. Its edges
    # are the consecutive pairs only -- two chains can both sit on the path and
    # still be joined by an edge the path does not take.
    crit, crit_edges = set(), set()
    if m:
        cur = max(range(m), key=lambda i: stream["height"][i])
        while True:
            crit.add(cur)
            nxts = stream["cdeps"][cur]
            if not nxts:
                break
            nxt = max(nxts, key=lambda i: stream["height"][i])
            crit_edges.add((cur, nxt))
            cur = nxt
    return out, span, crit, crit_edges


def bundle_members(slot, ids, stamps):
    """bundle id (hex) -> its member signatures, in submission order.

    The wire carries a bundle as an opaque 32-byte id. The only place its
    contents survive is the `received` event we logged when the bundle reached
    us -- which is exactly why a bundle only WE received can be expanded, and a
    rival's cannot."""
    if not ids or not stamps:
        return {}
    lo, hi = _ch_window(stamps, minutes=6)
    quoted = ",".join("'" + i + "'" for i in sorted(ids) if re.fullmatch(r"[0-9a-f]{64}", i))
    if not quoted:
        return {}
    _, rows = clickhouse(
        "SELECT entity, attrs['sigs'] FROM bifrost_events "
        f"WHERE ts >= '{lo}' AND ts <= '{hi}' AND entity_kind = 'bundle' "
        f"AND entity IN ({quoted}) AND attrs['sigs'] != ''")
    out = {}
    for entity, sigs in rows:
        out.setdefault(entity, [s for s in sigs.split(",") if s])
    return out


def _ch_window(stamps, minutes):
    pad = dt.timedelta(minutes=minutes)
    lo = (dt.datetime.fromisoformat(min(stamps)[:26]) - pad
          ).strftime("%Y-%m-%d %H:%M:%S")
    hi = (dt.datetime.fromisoformat(max(stamps)[:26]) + pad
          ).strftime("%Y-%m-%d %H:%M:%S")
    return lo, hi


def order_outcomes(slot, stamps):
    """entity -> (cu, included) from our own `executed` events.

    This is the only per-order cost we hold. The block's own
    computeUnitsConsumed would need the heavier `full` transaction detail, and
    it would be the WINNER's cost rather than what our simulator spent."""
    if not stamps:
        return {}
    lo, hi = _ch_window(stamps, minutes=3)
    _, rows = clickhouse(
        "SELECT entity, entity_kind, reason, toUInt64(nums['cu']) AS cu "
        f"FROM bifrost_events WHERE ts >= '{lo}' AND ts <= '{hi}' "
        f"AND event = 'executed' AND nums['slot'] = {int(slot)}")
    out = {}
    for entity, kind, reason, cu in rows:
        out[entity] = {"cu": ch_int(cu), "included": reason == "included",
                       "reason": reason or "?"}
    return out


def dag_orders(slot, rnd, source, rounds, stamps):
    """The round's order list, in wire order, resolved to account sets.

    Two different sources, because they answer different questions and are
    stored differently:

      winner  the miniblock that WON the round. Its payload is a list of order
              refs, so the order is exact. This is the one the simulator
              replayed, and therefore the one `sim-commit` measured.
      ours    what we OFFERED. Our own payload embeds whole transactions rather
              than refs, so the list is rebuilt from the row's `signatures`
              array, with bundle members folded back into one order at the
              position of their first transaction."""
    try:
        index = block_index(slot)
    except RuntimeError as err:
        return None, {"err": str(err) + ". The account sets come from the "
                                        "block, so the graph cannot be built "
                                        "without it."}
    if index is None:
        return None, {"err": "SOLANA_RPC is not configured, so the block's "
                             "account sets are unavailable"}
    entry = next((r for r in rounds if r["round"] == rnd), None)
    if entry is None:
        return None, {"err": f"round {rnd} has no miniblock rows"}

    stats = {"votes": 0, "unresolved": 0, "bundles": 0, "opaque": 0,
             "ungrouped": 0}
    refs = []
    if source == "winner":
        win = entry.get("winner")
        if not win:
            return None, {"err": "the relay never echoed a winner for this round"}
        _, rows = clickhouse(
            f"SELECT hex(payload) FROM bifrost_miniblocks WHERE slot = {int(slot)} "
            f"AND index_in_slot = {int(rnd)} AND kind = 'winner' LIMIT 1")
        if not rows:
            return None, {"err": "no winner payload stored"}
        refs = _decode_refs(bytes.fromhex(rows[0][0]))
    else:
        offers = entry.get("offers") or []
        if not offers:
            return None, {"err": "we made no offer in this round"}
        best = max(offers, key=lambda o: o["orders"])
        _, rows = clickhouse(
            "SELECT arrayStringConcat(signatures, ' '), "
            "       arrayStringConcat(bundle_ids, ' ') "
            f"FROM bifrost_miniblocks WHERE slot = {int(slot)} "
            f"AND uuid = '{best['uuid']}' LIMIT 1")
        if not rows:
            return None, {"err": "our offer row disappeared"}
        sigs = [s for s in rows[0][0].split(" ") if s]
        bids = [b for b in rows[0][1].split(" ") if b]
        members = bundle_members(slot, set(bids), stamps)
        owner, emitted = {}, set()
        for bid in bids:
            for sig in members.get(bid, []):
                owner[sig] = bid
        for sig in sigs:
            bid = owner.get(sig)
            if bid is None:
                refs.append(("sig", sig))
            elif bid not in emitted:
                emitted.add(bid)
                refs.append(("bundle", bid))
        stats["bundles"] = len(bids)
        stats["ungrouped"] = sum(1 for b in bids if b not in members)
        refs += [("bundle", b) for b in bids if b not in emitted and b in members]

    by_sig = {v["sig"]: v for v in index.values()}
    if source == "winner":
        wanted = {r.hex() for kind, r in refs if kind == "bundle"}
        members = bundle_members(slot, wanted, stamps)
        stats["bundles"] = len(wanted)

    orders = []
    for kind, ref in refs:
        if kind == "sig":
            tx = by_sig.get(ref)
        elif kind == "tx":
            tx = index.get(ref)
        else:
            bid = ref if isinstance(ref, str) else ref.hex()
            sigs = members.get(bid)
            txs = [by_sig[s] for s in sigs or [] if s in by_sig]
            if not sigs or len(txs) != len(sigs):
                stats["opaque"] += 1
                stats["unresolved"] += 1
                continue
            if all(t["vote"] for t in txs):
                stats["votes"] += 1
                continue
            orders.append({"is_bundle": True, "ref": bid, "label": bid,
                           "txs": [{"keys": t["keys"], "sig": t["sig"]} for t in txs]})
            continue
        if tx is None:
            stats["unresolved"] += 1
            continue
        if tx["vote"]:
            stats["votes"] += 1
            continue
        orders.append({"is_bundle": False, "ref": tx["prefix"], "label": tx["sig"],
                       "txs": [{"keys": tx["keys"], "sig": tx["sig"]}]})
    stats["refs"] = len(refs)
    return orders, stats


def _decode_refs(payload):
    """A winner payload's order refs: wincode WireChosenMiniblock.

    uuid 16B, Option<reward>, Option<execution_cost>, slot u64, index u32,
    is_tail bool -- 47 bytes -- then the ref vector as a u64 count and that
    many [u32 tag][body]: tag 0 is a 16-byte SigPrefix, tag 1 a 32-byte bundle
    id. `orders` follows.

    The count is READ and honoured rather than the buffer being consumed until
    it runs out. The winning builder attaches order bytes only for orders it
    originated, so `orders` is usually empty -- two zero u64 lengths, the "16
    bytes of zero padding" this once looked like -- but when it is NOT empty,
    walking to the end of the buffer parses those bytes as further refs. That
    silently inflated the ref count, which then disagreed with the order_count
    column and got the whole round discarded: measured over one 12-hour range
    it lost 21 of 95 rounds and a third of the winner refs."""
    count = struct.unpack("<Q", payload[47:55])[0]
    off, refs = 55, []
    for _ in range(count):
        tag = struct.unpack("<I", payload[off:off + 4])[0]
        size = {0: 16, 1: 32}.get(tag)
        if size is None:
            raise ValueError(f"unknown order ref tag {tag} at byte {off}")
        if off + 4 + size > len(payload):
            raise ValueError("payload ended inside the ref vector")
        refs.append(("tx" if tag == 0 else "bundle", payload[off + 4:off + 4 + size]))
        off += 4 + size
    return refs


# --------------------------------------------- our own offer, as recorded
#
# A `selected` payload is a wincode WireMiniblock, and it carries the builder's
# OWN dependency graph -- so for our own offers there is nothing to rebuild.
#
#   reward           Option<u64>              1-byte tag, then 8 if Some
#   execution_cost   Option<u64>              same
#   graph            WireMiniBlockGraph
#     slot           u64
#     index_in_slot  u32
#     uuid           16 bytes
#     row_offsets    Vec<u32>                 u64 count, then count * 4
#     col_indices    Vec<u32>                 u64 count, then count * 4
#     nodes          Vec<CsrNode>             u64 count, then count *
#                                             (u32 tag, 16|32 ref, u32 depth)
#   orders           BuilderOriginatedOrders
#     txs            Vec<WireSharableTx>      u64 count, each u64 len then bytes
#     bundles        Vec<WireSharableBundle>  u64 count, each 32-byte id then Vec<tx>
#
# Node i's successors are col_indices[row_offsets[i]..row_offsets[i+1]], and an
# edge i -> s means i must land before s is ready. `depth` is the remaining-path
# height: 1 for a sink, 1 + max(successor depth) otherwise.
#
# WHY THIS REPLACED A REBUILD. The old "ours" graph took its order from the
# row's `signatures` array, which is NOT wire order: miniblock_recording.rs
# builds it by walking `orders.txs` and then every bundle's txs, i.e. the order
# the BYTES were supplied in, with all bundle members appended at the end. A
# conflict DAG is sequence-dependent -- last-writer and readers-since-write both
# are -- so feeding it the wrong sequence produced the wrong edges. Only
# graph.nodes has the real order, and the CSR beside it has the real edges, so
# the rebuild was both unnecessary and wrong.
#
# Validated on every `selected` row of a slot: node count equals the
# `order_count` column, row_offsets is nodes+1 long, uuid/slot/index/reward
# match their columns, tx and bundle counts match theirs, every edge points
# forward, `depth` reproduces as the remaining-path height, and the payload is
# consumed to the last byte with nothing left over.


class _Wire:
    """Little-endian cursor. wincode writes a Vec as a u64 count then items."""

    def __init__(self, buf):
        self.b, self.o = buf, 0

    def u8(self):
        v = self.b[self.o]
        self.o += 1
        return v

    def u32(self):
        v = struct.unpack_from("<I", self.b, self.o)[0]
        self.o += 4
        return v

    def u64(self):
        v = struct.unpack_from("<Q", self.b, self.o)[0]
        self.o += 8
        return v

    def take(self, n):
        v = self.b[self.o:self.o + n]
        if len(v) != n:
            raise ValueError("payload ended early")
        self.o += n
        return v

    def opt_u64(self):
        return self.u64() if self.u8() else None


def decode_selected(payload):
    r = _Wire(payload)
    out = {"reward": r.opt_u64(), "execution_cost": r.opt_u64(),
           "slot": r.u64(), "index_in_slot": r.u32(), "uuid": r.take(16).hex()}
    out["row_offsets"] = [r.u32() for _ in range(r.u64())]
    out["col_indices"] = [r.u32() for _ in range(r.u64())]
    nodes = []
    for _ in range(r.u64()):
        tag = r.u32()
        size = {0: 16, 1: 32}.get(tag)
        if size is None:
            raise ValueError(f"unknown CsrNode tag {tag}")
        ref = r.take(size)
        nodes.append({"kind": "tx" if tag == 0 else "bundle", "ref": ref,
                      "depth": r.u32()})
    out["nodes"] = nodes
    out["txs"] = [r.take(r.u64()) for _ in range(r.u64())]
    bundles = []
    for _ in range(r.u64()):
        bid = r.take(32)
        bundles.append({"id": bid, "txs": [r.take(r.u64()) for _ in range(r.u64())]})
    out["bundles"] = bundles
    out["left"] = len(payload) - r.o
    return out


def _tx_ident(raw):
    """A transaction's full signature and its 16-byte SigPrefix, from the wire
    bytes. The first signature follows a one-byte shortvec count, and every
    transaction we record has fewer than 128 signatures."""
    sig = raw[1:65]
    return b58encode(sig), raw[1:17]


def measured_dag(slot, rnd, data):
    """Our offer's graph exactly as the builder recorded it.

    Returns the same shape dag_schedule() wants, so the dispatch model is
    shared with the rebuilt path: the connector pops ready nodes off a
    BinaryHeap<(depth, index)> -- deepest critical path first -- which is the
    rule dag_schedule already implements."""
    entry = next((r for r in data["rounds"] if r["round"] == rnd), None)
    offers = (entry or {}).get("offers") or []
    if not offers:
        return None, {"err": "we made no offer in this round"}
    best = max(offers, key=lambda o: o["orders"])
    _, rows = clickhouse(
        "SELECT hex(payload), payload_version FROM bifrost_miniblocks "
        f"WHERE slot = {int(slot)} AND uuid = '{best['uuid']}' "
        "AND kind = 'selected' LIMIT 1")
    if not rows or not rows[0][0]:
        return None, {"err": "our offer row has no payload stored"}
    if ch_int(rows[0][1]) != 0:
        # The layout below was established and checked against version 0 only.
        # Guessing at a version that changed would produce a confident graph
        # made of nonsense, which is worse than no graph.
        return None, {"err": f"this offer is payload_version "
                             f"{ch_int(rows[0][1])}; the graph layout is only "
                             "known for version 0"}
    try:
        g = decode_selected(bytes.fromhex(rows[0][0]))
    except Exception as exc:
        return None, {"err": f"could not decode our offer's graph: {exc}"}

    nodes, ro, ci = g["nodes"], g["row_offsets"], g["col_indices"]
    if len(ro) != len(nodes) + 1:
        return None, {"err": f"graph is malformed: {len(ro)} row offsets for "
                             f"{len(nodes)} nodes"}

    # identity, so a node can be labelled and joined to its executed event
    by_prefix, votes = {}, set()
    vote_id = bytes.fromhex(VOTE_ID_HEX)
    for raw in g["txs"]:
        sig, prefix = _tx_ident(raw)
        by_prefix[prefix] = sig
        if vote_id in raw:
            votes.add(prefix)
    bundle_txs = {}
    for b in g["bundles"]:
        members = []
        for raw in b["txs"]:
            sig, prefix = _tx_ident(raw)
            by_prefix[prefix] = sig
            if vote_id in raw:
                votes.add(prefix)
            members.append(prefix)
        bundle_txs[b["id"]] = members

    n_votes = 0
    meta = []
    for nd in nodes:
        if nd["kind"] == "tx":
            is_vote = nd["ref"] in votes
            n_votes += 1 if is_vote else 0
            meta.append({"key": b58encode(nd["ref"]),
                         "label": by_prefix.get(nd["ref"]) or nd["ref"].hex(),
                         "bundle": False, "vote": is_vote, "txs": 1})
        else:
            members = bundle_txs.get(nd["ref"], [])
            all_votes = bool(members) and all(m in votes for m in members)
            n_votes += 1 if all_votes else 0
            meta.append({"key": nd["ref"].hex(), "label": nd["ref"].hex(),
                         "bundle": True, "vote": all_votes,
                         "txs": max(1, len(members))})

    cdeps = [list(ci[ro[i]:ro[i + 1]]) for i in range(len(nodes))]
    cblocked = [0] * len(nodes)
    for succ in cdeps:
        for s in succ:
            if 0 <= s < len(nodes):
                cblocked[s] += 1
    # `depth` is 1 for a sink; height counts edges, so it is one less
    height = [max(0, nd["depth"] - 1) for nd in nodes]
    stream = {"chains": [[i] for i in range(len(nodes))],
              "chain_of": list(range(len(nodes))),
              "cdeps": cdeps, "cblocked": cblocked, "height": height,
              "critical_path": max((nd["depth"] for nd in nodes), default=0),
              "initial_width": sum(1 for b in cblocked if b == 0)}
    stats = {"refs": len(nodes), "votes": n_votes, "unresolved": 0,
             "bundles": len(g["bundles"]), "opaque": 0, "ungrouped": 0,
             "edges": len(ci), "left": g["left"],
             "backward": sum(1 for i in range(len(nodes))
                             for s in cdeps[i] if s <= i)}
    return {"stream": stream, "meta": meta, "orders": len(nodes)}, stats

def dag_payload(slot, rnd, source, data):
    """Everything the browser needs to draw one round's dispatch DAG."""
    rounds = data["rounds"]
    stamps = [i["ts"] for r in rounds
              for i in r["offers"] + ([r["winner"]] if r["winner"] else [])]
    # Our own offer carries the builder's graph, so it is READ, not rebuilt.
    # The winner's payload has only a flat list of order refs -- no CSR -- so
    # that one still has to be reconstructed, which is where the sim-commit
    # comparison earns its place.
    measured = source != "winner"
    if measured:
        got, stats = measured_dag(slot, rnd, data)
        if got is None:
            return {"err": stats["err"]}
        stream, meta = got["stream"], got["meta"]
        merge = False
    else:
        orders, stats = dag_orders(slot, rnd, source, rounds, stamps)
        if orders is None:
            return {"err": stats["err"]}
        if not orders:
            return {"err": "no order in this round could be resolved to its "
                           "account set" + (" -- every ref was a bundle we "
                                            "never received"
                                            if stats.get("opaque") else "")}
        merge = True
        stream = dag_stream(orders, merge_chains=merge)
        meta = [{"key": o["ref"], "label": o.get("label", o["ref"]),
                 "bundle": o["is_bundle"], "vote": False, "txs": len(o["txs"])}
                for o in orders]
    outcomes = order_outcomes(slot, stamps)
    weights, resolved_cu = {}, 0
    for i, m in enumerate(meta):
        hit = outcomes.get(m["key"])
        if hit and hit["cu"]:
            weights[i] = hit["cu"]
            resolved_cu += 1
        else:
            weights[i] = 5000          # a placeholder, flagged in the panel
    ext = (data.get("extends") or {}).get(rnd) or {}
    pool = ext.get("exec_pool") or 8
    placed, span, crit, crit_edges = dag_schedule(stream, weights, pool)

    nodes = []
    for cid, members in enumerate(stream["chains"]):
        slotted = placed[cid] or {"w": 0, "t0": 0, "t1": 0}
        head = meta[members[0]]
        known = [o for o in (outcomes.get(meta[i]["key"]) for i in members) if o]
        state = ("unknown" if not known
                 else "included" if all(o["included"] for o in known)
                 else "excluded")
        nodes.append({
            "i": cid, "w": slotted["w"], "t0": slotted["t0"], "t1": slotted["t1"],
            "b": 1 if head["bundle"] else 0,
            "n": len(members), "s": state, "c": 1 if cid in crit else 0,
            "h": stream["height"][cid], "d": stream["cblocked"][cid],
            "v": 1 if head["vote"] else 0,
            "cu": sum(weights[i] for i in members),
            "r": head["label"],
        })
    edges = [[a, b, 1] if (a, b) in crit_edges else [a, b]
             for a, deps in enumerate(stream["cdeps"]) for b in deps]
    return {
        "nodes": nodes, "edges": edges, "pool": pool, "span": span,
        "chains": len(stream["chains"]), "orders": len(meta),
        "critical_path": stream["critical_path"],
        "initial_width": stream["initial_width"],
        "merged": merge, "measured": measured, "stats": stats,
        "cu_known": resolved_cu,
    }


def dag_html(slot, rnd, source, data):
    rounds = data["rounds"]
    if not rounds:
        return ('<div class="panel"><div class="dtlhead">dispatch DAG</div>'
                '<div class="none">this slot has no miniblock rows</div></div>')
    have = [r["round"] for r in rounds]
    if rnd not in have:
        rnd = have[0]
    base = dhref(f"win={window_of(slot)}&slot={slot}&tab=dag")
    chips = "".join(
        f'<a class="dchip{" on" if r == rnd else ""}" '
        f'href="{base}&round={r}&src={source}">round {r}</a>' for r in have)
    srcs = "".join(
        f'<a class="dchip{" on" if source == key else ""}" '
        f'href="{base}&round={rnd}&src={key}">{label}</a>'
        for key, label in (("ours", "our offer"), ("winner", "the winner")))

    try:
        payload = dag_payload(slot, rnd, source, data)
    except Exception as exc:
        payload = {"err": f"{type(exc).__name__}: {exc}"}
    head = (f'<div class="panel"><div class="dtlhead">dispatch DAG &mdash; '
            f'round {rnd}</div>'
            f'<div class="dagbar"><span class="dlab">round</span>{chips}'
            f'<span class="dlab">graph of</span>{srcs}</div>')
    if payload.get("err"):
        return head + f'<div class="none">{html.escape(payload["err"])}</div></div>'

    st = payload["stats"]
    if payload.get("measured"):
        prov = ('<div class="dagread">This graph is <b>read, not rebuilt</b>. '
                "Our own <code>selected</code> payload carries the builder's "
                f"dependency graph in CSR form &mdash; {st.get('edges', 0):,} "
                "edges over "
                f"{payload['orders']:,} nodes, with each node's remaining-path "
                "depth &mdash; so nothing here is inferred. Order comes from "
                "<code>graph.nodes</code>, which is the only place the wire "
                "order exists."
                + (f' <span class="warn">{st["backward"]:,} edges point '
                   "backward, which should be impossible in a topological "
                   'order</span>' if st.get("backward") else "")
                + (f' <span class="warn">{st["left"]:,} bytes of the payload '
                   "were not consumed</span>" if st.get("left") else "")
                + "</div>")
    else:
        prov = ('<div class="dagread">This graph is <b>rebuilt</b>. A winning '
                "miniblock's payload carries a flat list of order refs and no "
                "graph, so the edges here are recomputed with the simulator's "
                "own rule from <code>replay.rs</code> and then scored against "
                "what <code>sim-commit</code> measured.</div>")
    recorded = _dag_recorded(rnd, source, data)
    fid = _dag_fidelity(payload, recorded)
    unres = st["unresolved"]
    votes = ""
    if st["votes"]:
        why = ("They are NODES in this graph, not removed: it is the "
               "builder's own recorded graph and dropping a node would "
               "renumber the CSR. They are counted here so the width is not "
               "read as useful parallelism -- a vote touches only its own vote "
               "account, so every one of them starts unblocked and none of "
               "them has an edge. <b>Only orders with a dependency</b> above "
               "hides them."
               if payload.get("measured") else
               "The simulator drops them too on this path: "
               "<code>replayed</code> counts the winner's orders MINUS the "
               "votes billed to <code>votes_cu</code>, which is how the two "
               "figures reconcile."
               if source == "winner" else
               "They are excluded here because a vote touches only its own "
               "vote account, so it adds width to the graph and no depth. "
               "Whether the extend path is handed votes at all is not on "
               "record either way.")
        inout = ("are vote transactions" if payload.get("measured")
                 else "are vote transactions and are not in the graph")
        votes = (f'<div class="dagnote">{st["votes"]:,} of {st["refs"]:,} refs '
                 f"{inout}. {why}</div>")
    warn = ""
    if unres:
        warn = (f'<div class="dagwarn">{unres:,} of {st["refs"]:,} order refs '
                "could not be resolved to an account set"
                + (f' &mdash; {st["opaque"]:,} '
                   + ("is a bundle" if st["opaque"] == 1 else "are bundles")
                   + " we never received, so the member transactions are "
                     "unknown"
                   if st.get("opaque") else "")
                + ". They are absent from the graph, which shortens the "
                  "critical path and understates the width.</div>")
    if st.get("ungrouped"):
        n = st["ungrouped"]
        warn += (f'<div class="dagnote">{n:,} bundle{"" if n == 1 else "s"} in '
                 "our offer could not be expanded, so its transactions appear "
                 "as separate orders rather than one. Every transaction is "
                 "still in the graph and the edges between them are real; what "
                 "is wrong is the grouping, which lets the scheduler interleave "
                 "orders a bundle would have kept together.</div>")
    cu_note = ""
    if payload["cu_known"] < payload["orders"]:
        miss = payload["orders"] - payload["cu_known"]
        cu_note = (f'<div class="dagwarn">{miss:,} order'
                   f'{"" if miss == 1 else "s"} had no <code>executed</code> '
                   "event, so a flat 5,000 CU stands in for the measured cost. "
                   "Their bars are the wrong width; the edges are not affected."
                   "</div>")

    def tile(value, label):
        return f"<td><b>{value}</b><span>{label}</span></td>"

    cells = [tile(f"{payload['orders']:,}", "orders in the graph")]
    if payload.get("measured"):
        # The builder's graph is per order, so a chain count would just repeat
        # the order count; what it does have that a rebuild does not is edges.
        cells.append(tile(f"{payload['stats'].get('edges', 0):,}",
                          "dependency edges"))
    else:
        cells.append(tile(f"{payload['chains']:,}", "chains"
                          + (" (linear runs merged)" if payload["merged"]
                             else " (one per order)")))
    cells += [
        tile(f"{payload['critical_path']:,}", "critical path" + fid["cp"]),
        tile(f"{payload['initial_width']:,}",
             "start with no blocker" + fid["iw"]),
        tile(payload["pool"], "worker lanes"),
        tile(f"{payload['span']/1e6:.2f}M", "CU on the longest lane"),
    ]
    summary = '<table class="dagsum"><tr>' + "".join(cells) + "</tr></table>"

    legend = (
        '<div class="daglegend">'
        '<span><i class="dn pending"></i>pending</span>'
        '<span><i class="dn running"></i>executing</span>'
        '<span><i class="dn included"></i>result: included</span>'
        '<span><i class="dn excluded"></i>not included</span>'
        '<span><i class="dn unknown"></i>no result recorded</span>'
        '<span><i class="dn bundlei"></i>bundle</span>'
        '<span><i class="dn criti"></i>critical path</span>'
        "</div>")

    controls = (
        '<div class="dagctl">'
        '<button type="button" data-act="start" title="back to the start">&#9198;</button>'
        '<button type="button" data-act="play" title="play">&#9654;</button>'
        '<button type="button" data-act="end" title="jump to the end">&#9197;</button>'
        '<input type="range" id="dagscrub" min="0" max="1000" value="1000">'
        '<span class="dagt" id="dagt">t = end</span>'
        + "".join(f'<button type="button" class="spd" data-spd="{s}">{s}&times;</button>'
                  for s in ("0.5", "1", "2", "4"))
        + '<label class="dagdep"><input type="checkbox" id="dagdep">'
          "only orders with a dependency"
          '<span class="daghint" id="daghide"></span></label></div>')

    blob = json.dumps({"nodes": payload["nodes"], "edges": payload["edges"],
                       "pool": payload["pool"], "span": payload["span"]},
                      separators=(",", ":"))
    return (head + prov + votes + warn + cu_note + summary + controls
            + '<div class="dagwrap"><svg id="dagsvg"></svg></div>' + legend
            + _dag_extends(rnd, data)
            + _dag_basis(payload, recorded, source)
            + f'<script id="dagdata" type="application/json">{blob}</script>'
            + f"<script>{DAG_JS}</script></div>")


def _dag_recorded(rnd, source, data):
    """What the simulator itself measured for this round, when it measured it.

    Only the winner-replay path has a recorded comparison: `sim-commit` runs the
    whole winning miniblock through the DAG in one call, so its critical_path
    and initial_width describe exactly the graph drawn here. The extend path
    reports per CALL -- sixteen orders at a time -- so there is no round-level
    number to compare our offer against."""
    if source != "winner":
        return None
    com = (data.get("commits") or {}).get(rnd)
    if not com:
        return None
    # kind 2 is replay -- see workers.rs winner_kind(). A promote (we won the
    # round) and an empty commit never call run_stream, so their critical_path
    # and initial_width are absent rather than zero.
    if com.get("kind") != 2 or not com.get("critical_path"):
        return {"promoted": com.get("kind") == 1}
    return {"cp": com.get("critical_path"), "iw": com.get("initial_width"),
            "replayed": com.get("replayed")}


def _dag_fidelity(payload, recorded):
    if not recorded or recorded.get("cp") in (None, "", 0):
        return {"cp": "", "iw": ""}
    def cmp(got, rec):
        if rec in (None, ""):
            return ""
        rec = int(rec)
        if got == rec:
            return f' &middot; <b class="ok">matches the {rec:,} recorded</b>'
        return f' &middot; <span class="off">{rec:,} recorded</span>'
    return {"cp": cmp(payload["critical_path"], recorded["cp"]),
            "iw": cmp(payload["initial_width"], recorded["iw"])}


def _dag_extends(rnd, data):
    """Each accepted extend's own DAG, as the simulator measured it.

    This is the per-extend view, and it is a TABLE rather than a graph on
    purpose: `sim-extend` records the shape of each call -- its critical path,
    how many orders started unblocked -- but never which orders were in it. The
    batch is capped at sixteen, and nothing in ClickHouse or InfluxDB ties those
    sixteen back to identities, so an honest per-extend graph cannot be drawn.
    What can be shown is the shape, and it is the simulator's own measurement
    rather than a rebuild.

    `prefix` is the running total of orders accepted into the round so far, so
    the gap between consecutive rows is that call's contribution."""
    ext = (data.get("extends") or {}).get(rnd) or {}
    calls = ext.get("calls") or []
    if not calls:
        return ('<div class="dagx"><div class="dagxh">per extend</div>'
                '<div class="none">no sim-extend point landed in this round '
                "&mdash; every extend was refused, or none was attempted"
                "</div></div>")
    rows = []
    prev = 0
    for i, c in enumerate(calls):
        gained = c["prefix"] - prev
        prev = c["prefix"]
        bad = c["status"] != 1
        dropped = c["orders"] - c["applied"]
        rows.append(
            f'<tr{" class=xbad" if bad else ""}>'
            f'<td class="n m">{i}</td>'
            f'<td class="n m">{c["orders"]:,}</td>'
            f'<td class="n m">{c["applied"]:,}'
            + (f' <span class="dropn">-{dropped}</span>' if dropped > 0 else "")
            + "</td>"
            f'<td class="n m">{c["crit"]:,}</td>'
            f'<td class="n m">{c["iwidth"]:,}</td>'
            f'<td class="n m">{c["prefix"]:,}'
            + (f' <span class="dim">+{gained}</span>' if gained else "")
            + "</td>"
            f'<td class="n m">{ms(c["body"])}</td>'
            f'<td class="n m">{ms(c["exec"])}</td>'
            f'<td class="m">{EXT_STATUS.get(c["status"], c["status"])}</td></tr>')
    return ('<div class="dagx"><div class="dagxh">per extend &mdash; '
            f'{len(calls)} accepted call{"" if len(calls) == 1 else "s"}</div>'
            '<table><tr><th class=n>#</th><th class=n>orders</th>'
            "<th class=n>applied</th><th class=n>critical path</th>"
            "<th class=n>start unblocked</th><th class=n>prefix after</th>"
            "<th class=n>body</th><th class=n>exec</th><th>status</th></tr>"
            + "".join(rows) + "</table>"
            '<div class="dagxn">These are the simulator\'s own numbers, one row '
            "per accepted call, each capped at sixteen orders. They are NOT "
            "comparable to the round figures above: that graph is the round's "
            "whole order list at once, this is the same work cut into batches. "
            "Which orders were in which batch is not recorded anywhere, which "
            "is why this is a table and not sixteen little graphs. Refused "
            "extends are missing entirely &mdash; a throttled call never "
            "reaches the worker and emits no point.</div></div>")


def _dag_basis(payload, recorded, source):
    if payload.get("measured"):
        return ('<div class="dagbasis"><b>How this is built.</b> It is not: the '
                "edges, the order and each node\'s depth are read straight out "
                "of our own <code>selected</code> payload, which is a wincode "
                "<code>WireMiniblock</code> carrying the builder\'s graph in "
                "CSR form. The lanes then run the connector\'s own dispatch "
                "rule &mdash; it pops ready nodes off a "
                "<code>BinaryHeap&lt;(depth, index)&gt;</code>, deepest "
                "critical path first &mdash; and the x axis is <b>model time "
                "in compute units</b>, not wall time: a node costs its measured "
                "CU. Wall time per extend is measured, and lives in the rounds "
                "tab. Switch to <b>the winner</b> to see a graph that has to be "
                "reconstructed, and how well that reconstruction scores."
                "</div>")
    merged = ("Linear runs are merged into one chain, capped at 64 "
              "transactions, exactly as the winner-replay path does."
              if payload["merged"] else
              "Every order is its own chain, as on the extend path: the "
              "round-budget verdict can refuse an order that a merged chain's "
              "worker would already have carried forward.")
    rec = ""
    if recorded and recorded.get("promoted"):
        rec = (" Nothing checks these figures on this round: we WON it, so the "
               "commit promoted our own block instead of replaying a rival's, "
               "and the promote path never builds a DAG to measure.")
    elif recorded and recorded.get("cp") not in (None, "", 0):
        rec = (" The recorded figures beside them come from <code>sim-commit</code>, "
               "which is the simulator measuring this same graph as it replayed "
               f"the winner's {int(recorded['replayed']):,} orders.")
    elif source != "winner":
        rec = (" There is nothing to check this against: <code>sim-extend</code> "
               "reports a critical path per CALL, sixteen orders at a time, not "
               "for the round's order list as a whole. Switch to "
               "<b>the winner</b> for a round where the simulator's own number "
               "is on record.")
    return ('<div class="dagbasis"><b>How this is built.</b> Edges are the '
            "conflict edges the simulator uses &mdash; read-after-write and "
            "write-after-write through the last writer of each account, "
            "write-after-read through the readers since that write &mdash; "
            "ported from <code>replay.rs</code>. Account keys come from the "
            "block with lookup tables already resolved, so the read and write "
            f"sets are the ones the runtime used. {merged}{rec} "
            "The x axis is <b>model time in compute units</b>, not wall time: "
            "a chain costs the sum of its orders' measured CU and the lanes "
            "run the simulator's own dispatch order, deepest remaining path "
            "first. Wall time per extend is measured, and lives in the rounds "
            "tab.</div>")


# Drawn in the browser rather than server-side because the interesting part is
# the playback: the same node changes colour as the clock crosses its dispatch
# and its finish, and a scrubbed SVG that re-renders locally beats refetching
# the page for every frame.
DAG_JS = r"""
(function(){
  var el = document.getElementById('dagdata');
  if(!el) return;
  var D = JSON.parse(el.textContent);
  var svg = document.getElementById('dagsvg');
  var NS = 'http://www.w3.org/2000/svg';
  var LANE = 17, PADT = 12, PADL = 46, PADR = 16, PADB = 26;
  var W = 0, H = D.pool * LANE + PADT + PADB;
  var depOnly = false, t = D.span, playing = false, speed = 1, raf = null;

  var deg = {};
  D.edges.forEach(function(e){ deg[e[0]] = 1; deg[e[1]] = 1; });
  function visible(n){ return !depOnly || deg[n.i]; }
  var loners = D.nodes.filter(function(n){ return !deg[n.i]; }).length;
  var hint = document.getElementById('daghide');
  if(hint) hint.textContent = loners
    ? '\u2014 hides ' + loners + ' with no edge either way'
    : '\u2014 every order here has an edge';

  function layout(){
    W = Math.max(svg.clientWidth || 900, 320);
    svg.setAttribute('viewBox', '0 0 ' + W + ' ' + H);
    svg.setAttribute('height', H);
  }
  function x(v){
    var span = D.span || 1;
    return PADL + (W - PADL - PADR) * (v / span);
  }
  function y(w){ return PADT + w * LANE + LANE / 2; }

  function state(n){
    if(t < n.t0) return 'pending';
    if(t < n.t1) return 'running';
    return n.s;
  }

  function draw(){
    while(svg.firstChild) svg.removeChild(svg.firstChild);
    layout();
    var i, n;
    // lanes
    for(i = 0; i < D.pool; i++){
      var ln = document.createElementNS(NS, 'line');
      ln.setAttribute('x1', PADL); ln.setAttribute('x2', W - PADR);
      ln.setAttribute('y1', y(i)); ln.setAttribute('y2', y(i));
      ln.setAttribute('class', 'dlane');
      svg.appendChild(ln);
      var tx = document.createElementNS(NS, 'text');
      tx.setAttribute('x', PADL - 8); tx.setAttribute('y', y(i) + 3);
      tx.setAttribute('class', 'dlanelbl'); tx.setAttribute('text-anchor', 'end');
      tx.textContent = 'w' + i;
      svg.appendChild(tx);
    }
    // x ticks, in compute units
    var span = D.span || 1;
    for(i = 0; i <= 4; i++){
      var v = span * i / 4;
      var tk = document.createElementNS(NS, 'text');
      tk.setAttribute('x', x(v)); tk.setAttribute('y', H - 8);
      tk.setAttribute('class', 'dtick');
      tk.setAttribute('text-anchor', i === 0 ? 'start' : (i === 4 ? 'end' : 'middle'));
      tk.textContent = (v / 1e6).toFixed(2) + 'M cu';
      svg.appendChild(tk);
    }
    var pos = {};
    D.nodes.forEach(function(nd){ pos[nd.i] = nd; });
    // edges first, so nodes sit on top
    var g = document.createElementNS(NS, 'g');
    g.setAttribute('class', 'dedges');
    D.edges.forEach(function(e){
      var a = pos[e[0]], b = pos[e[1]];
      if(!a || !b || !visible(a) || !visible(b)) return;
      var x1 = x(a.t1), y1 = y(a.w), x2 = x(b.t0), y2 = y(b.w);
      var p = document.createElementNS(NS, 'path');
      var mx = (x1 + x2) / 2;
      p.setAttribute('d', 'M' + x1 + ',' + y1 + ' C' + mx + ',' + y1 + ' '
                     + mx + ',' + y2 + ' ' + x2 + ',' + y2);
      p.setAttribute('class', 'dedge' + (e[2] ? ' dcrit' : ''));
      g.appendChild(p);
    });
    svg.appendChild(g);
    for(i = 0; i < D.nodes.length; i++){
      n = D.nodes[i];
      if(!visible(n)) continue;
      var cx = x(n.t0), cy = y(n.w), s = state(n);
      var shape;
      if(n.b){
        shape = document.createElementNS(NS, 'rect');
        shape.setAttribute('x', cx - 3.5); shape.setAttribute('y', cy - 3.5);
        shape.setAttribute('width', 7); shape.setAttribute('height', 7);
      } else {
        shape = document.createElementNS(NS, 'circle');
        shape.setAttribute('cx', cx); shape.setAttribute('cy', cy);
        shape.setAttribute('r', 3.6);
      }
      shape.setAttribute('class', 'dn ' + s + (n.c ? ' crit' : ''));
      var ttl = document.createElementNS(NS, 'title');
      ttl.textContent = (n.b ? 'bundle ' : 'order ') + n.r
        + (n.n > 1 ? '  (' + n.n + ' orders merged)' : '')
        + '\nlane w' + n.w + '   depth ' + n.h + '   blockers ' + n.d
        + '\n' + n.cu.toLocaleString() + ' cu'
        + '\nresult: ' + n.s + (n.c ? '\non the critical path' : '');
      shape.appendChild(ttl);
      svg.appendChild(shape);
    }
    // the playhead
    if(t < D.span){
      var ph = document.createElementNS(NS, 'line');
      ph.setAttribute('x1', x(t)); ph.setAttribute('x2', x(t));
      ph.setAttribute('y1', PADT - 4); ph.setAttribute('y2', H - PADB + 4);
      ph.setAttribute('class', 'dplay');
      svg.appendChild(ph);
    }
    var lbl = document.getElementById('dagt');
    if(lbl) lbl.textContent = t >= D.span ? 't = end'
      : 't = ' + (t / 1e6).toFixed(2) + 'M cu';
  }

  var scrub = document.getElementById('dagscrub');
  scrub.addEventListener('input', function(){
    playing = false;
    t = D.span * (scrub.value / 1000);
    draw();
  });
  document.getElementById('dagdep').addEventListener('change', function(e){
    depOnly = e.target.checked; draw();
  });
  document.querySelectorAll('.dagctl [data-act]').forEach(function(b){
    b.addEventListener('click', function(){
      var a = b.getAttribute('data-act');
      if(a === 'start'){ playing = false; t = 0; }
      else if(a === 'end'){ playing = false; t = D.span; }
      else { playing = !playing; if(t >= D.span) t = 0; }
      b.textContent = (a === 'play' && playing) ? '⏸' : b.textContent;
      scrub.value = 1000 * t / (D.span || 1);
      draw();
      if(playing) tick();
    });
  });
  document.querySelectorAll('.dagctl .spd').forEach(function(b){
    b.addEventListener('click', function(){
      speed = parseFloat(b.getAttribute('data-spd'));
      document.querySelectorAll('.dagctl .spd').forEach(function(o){
        o.classList.toggle('on', o === b);
      });
    });
  });
  var last = null;
  function tick(){
    if(!playing) return;
    raf = requestAnimationFrame(function(ts){
      if(last === null) last = ts;
      var dt = (ts - last) / 1000; last = ts;
      t += D.span * speed * dt / 6;      // six seconds end to end at 1x
      if(t >= D.span){ t = D.span; playing = false; }
      scrub.value = 1000 * t / (D.span || 1);
      draw();
      if(playing) tick(); else last = null;
    });
  }
  window.addEventListener('resize', draw);
  draw();
})();
"""


# ----------------------------------------- shred path: leader vs simulator

# host_id is the validator identity. Several nodes write the same measurement
# names, so anything unbound silently blends machines. These are deployment
# facts, not code -- supply them via the environment.
#   SHRED_LEADER_ID   the leader whose slots you are studying
#   SHRED_SIM_ID      the host running the simulator
#   SHRED_EXCLUDE_IDS comma-separated identities to drop entirely. Use this for
#                     any node on a different chain or replaying history: such a
#                     node can write the same measurement names at a wildly
#                     different slot height and will pollute unpinned queries.
# Comma-separated, in preference order. Two identities are needed because they
# are COMPLEMENTARY, not redundant: measured over 30 days one covers ~96% of
# contested slots but none of the ones we won, while the other covers only the
# ~800-slot stretches around our own leader windows. Whichever has data for a
# given slot is the leader for that slot.
OFF_CHAIN = [h.strip() for h in os.environ.get("SHRED_EXCLUDE_IDS", "").split(",")
             if h.strip()]

# ------------------------------------------------------------- deployments
#
# We run more than one builder -- AMS and Tokyo -- and they are separate in
# every store: different local_builder_id in bifrost_miniblocks, different
# instance_id in bifrost_events, different simulator host_id in InfluxDB, and
# they never serve the same validator, so they never compete for a slot. The
# dashboard used to be pinned to whichever one the environment named.
#
# A deployment is that whole set of identifiers under one name, and the active
# one is per REQUEST rather than per process: the server is threaded, so a
# module-level "current builder" would be read by one request while another
# was writing it. It lives in a threading.local and is set once, at the top of
# the handler.
#
# Configure as:
#     DEPLOYMENTS=ams,jp
#     DEPLOY_AMS_LABEL=Amsterdam
#     DEPLOY_AMS_BUILDER=...      local_builder_id in bifrost_miniblocks
#     DEPLOY_AMS_INSTANCE=...     instance_id in bifrost_events / otel
#     DEPLOY_AMS_SIM=...          simulator host_id in InfluxDB
#     DEPLOY_AMS_LEADERS=...      comma-separated, preference order
#     DEPLOY_AMS_RELAY_BUILDER=...  builder_id as the relay names us
#
# With DEPLOYMENTS unset the old single-deployment variables are used as one
# unnamed deployment, so an environment written before this still works and
# the selector simply does not appear.

_active = threading.local()


def _build_deployments():
    names = [n.strip() for n in os.environ.get("DEPLOYMENTS", "").split(",")
             if n.strip()]
    if not names:
        return [{"name": "", "label": CH_BUILDER or "builder",
                 "builder": CH_BUILDER, "instance": CH_INSTANCE,
                 "sim": (os.environ.get("SHRED_SIM_ID", "").split(",")
                         + [""])[0].strip(),
                 "sims": [h.strip() for h in
                          os.environ.get("SHRED_SIM_ID", "").split(",")
                          if h.strip()],
                 "leaders": [h.strip() for h in
                             os.environ.get("SHRED_LEADER_ID", "").split(",")
                             if h.strip()],
                 "leader0": (os.environ.get("SHRED_LEADER_ID", "").split(",")
                             + [""])[0].strip(),
                 "relay_builder": os.environ.get("RELAY_OUR_BUILDER", ""),
                 "analysis_identity": os.environ.get("ANALYSIS_IDENTITY", ""),
                 "source": "ours", "ch": {}, "otel": {}}]
    out = []
    for name in names:
        key = f"DEPLOY_{name.upper()}_"
        out.append({
            "name": name,
            "label": os.environ.get(key + "LABEL") or name,
            "builder": os.environ.get(key + "BUILDER", ""),
            "instance": os.environ.get(key + "INSTANCE", ""),
            "sim": (os.environ.get(key + "SIM", "").split(",") + [""])[0].strip(),
            "sims": [h.strip() for h in
                     os.environ.get(key + "SIM", "").split(",") if h.strip()],
            "leaders": [h.strip() for h in
                        os.environ.get(key + "LEADERS", "").split(",") if h.strip()],
            "leader0": (os.environ.get(key + "LEADERS", "").split(",") + [""])[0].strip(),
            "relay_builder": os.environ.get(key + "RELAY_BUILDER", ""),
            "analysis_identity": os.environ.get(key + "ANALYSIS_IDENTITY", ""),
            # "ours" reads our own instrumentation; "relay" is for a builder
            # id that only the relay records.
            "source": (os.environ.get(key + "SOURCE", "") or "ours").strip(),
            # Its own stores, when it has them. The mock builder writes to a
            # different ClickHouse entirely and ships logs to its own
            # ClickStack, so these cannot be process-wide.
            "ch": {k: os.environ.get(key + "CH_" + k.upper(), "")
                   for k in ("url", "user", "pass", "db")},
            "otel": {k: os.environ.get(key + "OTEL_" + k.upper(), "")
                     for k in ("url", "user", "pass", "db", "service")},
        })
    return out


_CONFIGURED = _build_deployments()

# Which builder the slot explorer opens on, matching the health page.
DEFAULT_INSTANCE = "ASTRALANE_AMS_2"

# The picker is driven by instance_id read from ClickHouse, not by the
# DEPLOYMENTS list in .env. That list could only ever name four builders, so
# ASTRALANE_FRA_1 -- the busiest instance in the store -- had no page at all.
# A configured entry still supplies what the data cannot: the simulator
# host_id, the leader identities, the relay builder id. An instance with no
# entry gets a bundle with those blank, and the panels that need them say so
# rather than rendering someone else's numbers.
_inst_cache = {"at": 0.0, "v": None}
_inst_lock = threading.Lock()
INSTANCE_TTL_S = 300


def _synth(inst):
    return {"name": inst, "label": inst, "builder": inst, "instance": inst,
            "sim": "", "sims": [], "leaders": [], "leader0": "",
            "relay_builder": inst, "analysis_identity": "",
            "source": "ours", "ch": {}, "otel": {"service": inst},
            "configured": False}


def instance_registry():
    """instance_id -> its bundle, config first, then whatever is writing.

    Cached for INSTANCE_TTL_S. A ClickHouse blink must not empty the picker,
    so a failed or empty lookup keeps the previous answer, falling back to
    the configured list."""
    now = time.monotonic()
    with _inst_lock:
        hit = _inst_cache["v"]
        if hit and now - _inst_cache["at"] < INSTANCE_TTL_S:
            return hit
    # Config is matched to the data case-INSENSITIVELY. DEPLOY_MOCK_INSTANCE
    # is `astralane_ams_mock`, which is how the mock's own retired store
    # spelled it; the live rows say ASTRALANE_AMS_MOCK. Matched exactly, the
    # picker showed both -- one with the simulator mapping and no data, one
    # with 64M events and "no config". Merging gives the real id the
    # configured fields.
    cfg = {d["instance"].lower(): d for d in _CONFIGURED if d.get("instance")}
    by_inst, used = {}, set()
    try:
        _, rows = _ch_query(CH_URL, CH_USER, CH_PASS, CH_DB,
                            "SELECT instance_id FROM bifrost_events "
                            "WHERE ts > now() - INTERVAL 24 HOUR "
                            "  AND instance_id LIKE 'ASTRALANE%' "
                            "GROUP BY instance_id ORDER BY instance_id")
        for r in rows:
            inst = r[0] if r else ""
            if not inst:
                continue
            hit = cfg.get(inst.lower())
            if hit:
                used.add(inst.lower())
                by_inst[inst] = dict(hit, instance=inst, configured=True)
            else:
                by_inst[inst] = _synth(inst)
    except Exception:
        pass
    # A configured builder that has gone quiet still gets an entry, so its
    # history stays reachable.
    for low, d in cfg.items():
        if low not in used and d["instance"] not in by_inst:
            by_inst[d["instance"]] = dict(d, configured=True)
    if not by_inst:
        return hit or {d["instance"] or d["name"]: dict(d, configured=True)
                       for d in _CONFIGURED}
    out = dict(sorted(by_inst.items()))
    with _inst_lock:
        _inst_cache.update(at=now, v=out)
    return out


def instances():
    return list(instance_registry().values())


def dep():
    """The builder this request is about."""
    d = getattr(_active, "d", None)
    if d:
        return d
    reg = instance_registry()
    return reg.get(DEFAULT_INSTANCE) or next(iter(reg.values()))


def set_dep(inst):
    reg = instance_registry()
    _active.d = (reg.get(inst or "") or reg.get(DEFAULT_INSTANCE)
                 or next(iter(reg.values())))
    return _active.d


def known_instance(inst):
    return inst in instance_registry()


def dkey():
    """Cache-key fragment. Every per-slot and per-range cache holds rows for
    ONE builder; without this in the key, switching would serve Tokyo's
    slots under Amsterdam's name."""
    return dep()["instance"] or dep()["name"]


# ------------------------------------------------------------------ paths
#
# Every page's URL in one place. They used to be string literals scattered
# through the link builders, which is why moving the slot explorer off "/"
# was previously impossible without hunting them down.
#
# The shape is <section>/<page>: the two sections are the two questions the
# dashboard answers -- how the builder behaves, and what it is worth.
HOME_PATH = "/"
REF_PATH = "/reference"

HEALTH_PATH = "/tech/perf"
OLD_HEALTH_PATH = "/tech/health"   # bookmarks from before the rename
ACCURACY_PATH = "/tech/accuracy"
DEPLOYHIST_PATH = "/tech/deployments"
SLOTS_PATH = "/tech/slots"
RANGE_PATH = "/tech/slots/range"

VALCOMP_PATH = "/econ/validator-comparison"
SNAPSHOT_PATH = VALCOMP_PATH + "/snapshots"
REWARDS_PATH = "/econ/rewards"

# Where the old flat URLs go. Bookmarks and anything that linked the
# dashboard before the split keep working, and land on the page that now
# owns that content rather than on a 404.
# Pages keyed by something other than the deployment. They opt out of the
# ?dep= redirect so their own query parameter survives.
# Pages keyed by something other than the builder. They opt out of the
# ?instance= redirect, and nav_href() links to them without one.
#
# The test is simply whether the renderer reads the instance at all. The
# index, the deployment log, the validator comparison and the reward
# distribution never do -- the index is a list of links, the others are about
# the whole fleet or about two cohorts of validators that are not deployments
# of ours -- so a builder name in their address bar described nothing on the
# page, which is the same invisible-state problem the explicit parameter
# exists to solve, just pointing the other way.
DEP_FREE_PATHS = {HEALTH_PATH, OLD_HEALTH_PATH, gbxvals.PATH,
                  searcher.PATH, searcher.PART_PATH,
                  ACCURACY_PATH, ACCURACY_PATH + '/slot',
                  system.FRESH_PATH, system.ABOUT_PATH,
                  lookup.LOOKUP_PATH,
                  OLD_HEALTH_PATH + '/winrate-history', bbhealth.PART_PATH,
                  HOME_PATH, DEPLOYHIST_PATH, VALCOMP_PATH, perfhist.PATH,
                  ACCURACY_PATH + '/export.csv',
                  '/tech/offer-timelines', '/tech/offer-timelines/slot',
                  '/tech/offer-diff', '/tech/offer-diff/slot',
                  '/tech/offer-diff/pair', '/tech/offer-diff/progression',
                  '/tech/offer-diff/builder',
                  '/api/accuracy/export', '/api/accuracy/status',
                  SNAPSHOT_PATH,
                  REWARDS_PATH,
                  '/api/valcomp/status'}

LEGACY_PATHS = {
    "/analysis": RANGE_PATH,
    "/rewards": REWARDS_PATH,
    "/index.html": HOME_PATH,
}


def purl(path):
    """A cross-page link naming this builder.

    The nav bar used to drop it: stepping from the slot explorer to the range
    report handed the builder back to the cookie, so the two pages could
    disagree about which one you were reading."""
    return path + "?instance=" + urllib.parse.quote(dkey())


def dhref(q=""):
    """An internal link, with this deployment named in it.

    Every link carries `dep=` explicitly. It used to be implicit: a bare link
    inherited a year-long cookie, so clicking a slot dropped the deployment
    out of the URL and the next page silently answered as whichever builder
    the cookie happened to hold. That is how a mock reading once got read as
    Amsterdam's. The URL is now always the whole truth about what is on
    screen, which also makes it shareable and back-button safe."""
    base = SLOTS_PATH + "?instance=" + urllib.parse.quote(dkey())
    q = q.lstrip("?&")
    return base + ("&" + q if q else "")


# ======================================================= performance stats
# Every builder on one screen: how long the simulator takes, and how often
# the relay picks us. Deliberately cross-deployment -- the page is otherwise
# strictly about one builder at a time, and the question "is this one slow"
# only has meaning against the others.
PERF_WINDOW_H = 24
PERF_PCTS = (50, 90, 95, 99)
_perf_cache = {}
_perf_lock = threading.Lock()
PERF_TTL_S = 300


def _perf_influx(meas):
    """count/mean/percentiles of body_us per simulator host, in one query.

    InfluxQL will mix aggregates and selectors in a single GROUP BY, and
    repeated percentile() calls come back as percentile, percentile_1, ... in
    the order asked, so the whole table is one round trip per measurement
    rather than one per host per statistic."""
    pcts = ", ".join(f"percentile(body_us, {p})" for p in PERF_PCTS)
    q = (f'SELECT count(body_us), mean(body_us), {pcts} FROM "{meas}" '
         f"WHERE time > now() - {PERF_WINDOW_H}h GROUP BY \"host_id\"")
    out = {}
    for ser in influx_series(q):
        host = (ser.get("tags") or {}).get("host_id") or ""
        vals = (ser.get("values") or [[]])[0]
        cols = ser.get("columns") or []
        row = dict(zip(cols, vals))
        got = {"n": row.get("count") or 0, "mean": row.get("mean")}
        for i, p in enumerate(PERF_PCTS):
            got[f"p{p}"] = row.get("percentile" if i == 0 else f"percentile_{i}")
        out[host] = got
    return out


def _perf_relay():
    """Wins and participation per builder, from the relay.

    round_chosen is the only authoritative record of who won -- our own
    won_by_us cannot be used here: it reads true on 84 rounds for the mock,
    which the relay never picks, and it disagreed with the relay 99 to 11 on
    one Amsterdam day. Rate is wins over rounds we actually bid in, not over
    every round that existed, so a builder is not punished for rounds it
    never saw."""
    out = {}
    if not (RELAY_URL and RELAY_DS_UID):
        return out
    try:
        _, rows = relay(
            "SELECT assumeNotNull(builder_id) AS b,"
            " uniqExactIf((slot, index_in_slot), event = 'round_chosen') AS won,"
            " uniqExactIf((slot, index_in_slot), event = 'submitted') AS offered,"
            " uniqExactIf((slot, index_in_slot), event = 'offer_rejected') AS rejected"
            " FROM relay.mini_block_events"
            f" WHERE timestamp > now() - INTERVAL {PERF_WINDOW_H} HOUR"
            "   AND builder_id IS NOT NULL GROUP BY b")
        for b, won, offered, rejected in rows:
            out[b] = {"won": ch_int(won), "offered": ch_int(offered),
                      "rejected": ch_int(rejected)}
    except Exception:
        pass
    return out


def _perf_reasons():
    """Why the relay turned each builder's offers away, by reason.

    Counted two ways because they answer different questions: `events` is how
    many offers were refused, `rounds` how many distinct rounds were affected.
    They diverge by an order of magnitude -- one builder took 65,990 refusals
    across 2,275 rounds -- because a builder re-offers all through a round and
    every rung is refused again. Rounds is the honest denominator for "how
    often did this stop us"; events shows how hard we kept trying."""
    out = {}
    if not (RELAY_URL and RELAY_DS_UID):
        return out
    try:
        _, rows = relay(
            "SELECT assumeNotNull(builder_id) AS b, reason,"
            " count() AS events, uniqExact((slot, index_in_slot)) AS rounds"
            " FROM relay.mini_block_events"
            f" WHERE timestamp > now() - INTERVAL {PERF_WINDOW_H} HOUR"
            "   AND event = 'offer_rejected' AND builder_id IS NOT NULL"
            " GROUP BY b, reason ORDER BY rounds DESC")
        for b, reason, events, rounds in rows:
            out.setdefault(b, []).append(
                {"reason": reason or "(none given)",
                 "events": ch_int(events), "rounds": ch_int(rounds)})
    except Exception:
        pass
    return out


def winrate_html():
    """The full per-builder win-rate table for the main page.

    Our own builder_ids come from the configured deployments; winrate.py also
    marks anything carrying the house prefix, because the fleet is wider than
    what this dashboard instruments.
    """
    if not (RELAY_CH_URL or (RELAY_URL and RELAY_DS_UID)):
        return ('<div class="none">win rates need the relay: set RELAY_CH_URL, '
                "or RELAY_URL and RELAY_DS_UID</div>")
    ours = [d.get("relay_builder") for d in instances() if d.get("relay_builder")]
    return winrate.render(winrate.cached(relay_fast, our_builders=ours))


def health_winrate_history(qs):
    """The health page's win-rate card toggle: one builder's win% per UTC
    hour over 24 h, or per UTC day over 7 d."""
    b = (qs.get("builder", [""])[0] or "").strip()
    if not re.match(r"^[A-Za-z0-9_\-]{1,64}$", b):
        return '<div class="herr">not a builder id</div>'
    unit = "day" if (qs.get("unit", [""])[0] or "") == "day" else "hour"
    n = health.WRH_DAYS if unit == "day" else 24
    try:
        data = winrate.cached_history(relay_fast, hours=n, unit=unit)
    except Exception as exc:
        return ('<div class="herr">the relay could not be read: '
                f"{html.escape(str(exc))[:200]}</div>")
    return health.winrate_history_html(b, data)


def winrate_history_html():
    """The panel's history toggle: win% per builder per UTC hour."""
    ours = [d.get("relay_builder") for d in instances() if d.get("relay_builder")]
    return winrate.render_history(winrate.cached_history(relay_fast,
                                                         our_builders=ours))


def perf_stats():
    with _perf_lock:
        hit = _perf_cache.get("v")
        if hit and time.time() - hit[0] < PERF_TTL_S:
            return hit[1]
    import concurrent.futures as cf
    with cf.ThreadPoolExecutor(max_workers=3) as pool:
        fx = pool.submit(_perf_influx, "sim-extend")
        fc = pool.submit(_perf_influx, "sim-commit")
        fr = pool.submit(_perf_relay)
        fw = pool.submit(_perf_reasons)
        def safe(f, d):
            try:
                return f.result()
            except Exception:
                return d
        ext, com, rel = safe(fx, {}), safe(fc, {}), safe(fr, {})
        why = safe(fw, {})
    rows = []
    for d in instances():
        host = (d.get("sims") or [""])[0]
        rows.append({
            "label": d.get("label") or d["name"], "name": d["name"],
            "instance": d.get("instance", ""), "host": host,
            "extend": ext.get(host), "commit": com.get(host),
            "relay": rel.get(d.get("relay_builder") or d.get("builder") or ""),
            "reasons": why.get(d.get("relay_builder") or d.get("builder") or ""),
        })
    out = {"rows": rows, "at": time.time(),
           "hosts_seen": sorted(set(ext) | set(com))}
    with _perf_lock:
        _perf_cache["v"] = (time.time(), out)
    return out


def _us(v):
    if v is None:
        return '<td class="n m dim">&mdash;</td>'
    return (f'<td class="n m">{v/1000:,.2f}</td>' if v >= 1000
            else f'<td class="n m">{v/1000:,.3f}</td>')


def _reason_cell(r):
    """The builder name, opening to why the relay refused its offers."""
    name = html.escape(r["label"])
    rows = r.get("reasons") or []
    if not rows:
        return name
    tot = sum(x["rounds"] for x in rows) or 1
    inner = "".join(
        f'<tr><td>{html.escape(x["reason"])}</td>'
        f'<td class="n m">{x["rounds"]:,}</td>'
        f'<td class="n m dim">{100.0 * x["rounds"] / tot:.1f}%</td>'
        f'<td class="n m dim">{x["events"]:,}</td></tr>' for x in rows)
    return (f'{name}<details class="rsn"><summary>{len(rows)} reason'
            f'{"" if len(rows) == 1 else "s"}</summary>'
            '<table class="rsntab"><tr><th>reason</th><th class=n>rounds</th>'
            "<th class=n>share</th><th class=n>offers</th></tr>"
            + inner + "</table></details>")


def perf_stats_html():
    data = perf_stats()
    rows = data["rows"]
    head = ("<tr><th>builder</th><th class=n>calls</th><th class=n>mean</th>"
            + "".join(f"<th class=n>p{p}</th>" for p in PERF_PCTS)
            + "</tr>")

    def block(key, title, note):
        body = ""
        for r in rows:
            s = r.get(key)
            if not s or not s.get("n"):
                body += (f'<tr><td class="m">{html.escape(r["label"])}</td>'
                         '<td class="n m dim" colspan=6>no rows in the last '
                         f'{PERF_WINDOW_H}h</td></tr>')
                continue
            body += (f'<tr><td class="m">{html.escape(r["label"])}</td>'
                     f'<td class="n m dim">{s["n"]:,}</td>' + _us(s["mean"])
                     + "".join(_us(s.get(f"p{p}")) for p in PERF_PCTS) + "</tr>")
        return (f'<div class="perfsec"><div class="perfh">{title}'
                f'<span class="dim">{note}</span></div>'
                f'<table class="atab">{head}{body}</table></div>')

    wbody = ""
    for r in rows:
        rel = r.get("relay")
        if not rel:
            wbody += (f'<tr><td class="m">{_reason_cell(r)}</td>'
                      '<td class="n m dim" colspan=4>the relay recorded no '
                      "offers from this builder</td></tr>")
            continue
        off, won = rel["offered"], rel["won"]
        rate = (100.0 * won / off) if off else 0.0
        wbody += (f'<tr><td class="m">{_reason_cell(r)}</td>'
                  f'<td class="n m">{won:,}</td>'
                  f'<td class="n m dim">{off:,}</td>'
                  f'<td class="n m"><b>{rate:.2f}%</b></td>'
                  f'<td class="n m dim">{rel["rejected"]:,}</td></tr>')
    wins = ('<div class="perfsec"><div class="perfh">win rate'
            f'<span class="dim">relay round_chosen, last {PERF_WINDOW_H}h</span>'
            "</div>"
            '<table class="atab"><tr><th>builder</th><th class=n>rounds won</th>'
            "<th class=n>rounds bid in</th><th class=n>win rate</th>"
            "<th class=n>rounds with a rejection</th></tr>" + wbody + "</table>"
            '<div class="anote">Win rate is rounds won over rounds this builder '
            "actually submitted an offer in, not over every round that existed "
            "&mdash; otherwise a builder looks worse for rounds it never saw. "
            "Wins come from the relay&rsquo;s <code>round_chosen</code>, which is "
            "the only authoritative record of who won; our own "
            "<code>won_by_us</code> is not usable for this, it reads true for "
            "the mock, which the relay never picks. Open a builder to see why "
            "the relay refused its offers: <b>rounds</b> is how many distinct "
            "rounds carried that refusal, <b>offers</b> how many individual "
            "rungs were refused. They differ by an order of magnitude because "
            "a builder re-offers all through a round and every rung is refused "
            "again, so rounds is the denominator that answers how often a "
            "reason actually cost us."
            "</div></div>")

    stamp = dt.datetime.fromtimestamp(data["at"], dt.UTC).strftime("%H:%M:%S")
    extra = [h for h in data["hosts_seen"]
             if h not in {r["host"] for r in rows}]
    warn = ("" if not extra else
            '<div class="anote warn">&#9888; '
            f'{len(extra)} simulator host{"" if len(extra) == 1 else "s"} wrote '
            "rows in this window but belong to no configured builder: "
            + ", ".join(f"<code>{html.escape(h)}</code>" for h in extra)
            + ". A new builder, or a stale DEPLOY_*_SIM.</div>")
    return (block("extend", "extend &mdash; sim-extend body_us (ms)",
                  f"last {PERF_WINDOW_H}h, per simulator host")
            + block("commit", "commit &mdash; sim-commit body_us (ms)",
                    f"last {PERF_WINDOW_H}h, per simulator host")
            + wins + warn
            + f'<div class="anote">Measured at {stamp} UTC, cached '
            f"{PERF_TTL_S // 60} min. Times are the simulator&rsquo;s own "
            "<code>body_us</code>, so no clock alignment is involved and the "
            "builders are directly comparable.</div>")


def host_name(host):
    d = dep()
    if host and host == d["sim"]:
        return "our simulator"
    return "leader" if host in d["leaders"] else (host or "")


def deploy_selector(path, params):
    """The builder picker.

    A dropdown over every instance writing events, not a fixed row of chips
    over the four names someone put in .env. It stays a GET form carrying
    the other parameters, because unlike the health page a slot link has to
    name its builder -- a slot belongs to one of them, and a bare link would
    be answered under whichever the cookie last held, which is the bug the
    explicit parameter exists to prevent."""
    reg = instance_registry()
    if len(reg) < 2:
        return ""
    here = dkey()
    opts = []
    for inst, d in reg.items():
        tag = "" if d.get("configured") else " \u00b7 no config"
        opts.append(f'<option value="{html.escape(inst)}"'
                    f'{" selected" if inst == here else ""}>'
                    f"{html.escape(inst)}{tag}</option>")
    # A slot belongs to one builder, so carrying it across would land on an
    # empty page; switching goes to that builder's own strip.
    hidden = "".join(
        f'<input type="hidden" name="{html.escape(k)}" '
        f'value="{html.escape(str(v))}">'
        for k, v in (params or {}).items()
        if v and k not in ("slot", "win", "round", "instance"))
    d = dep()
    sims = d.get("sims") or []
    # The two identities every number on the page is filtered by. They were
    # invisible: the simulator appeared only as the words "our simulator", so
    # when DEPLOY_AMS_SIM listed the mock's host as well, Amsterdam's panels
    # blended a clock 12.6 s away and the page gave no way to notice. Shown in
    # full, never truncated -- a prefix would compare equal across builders.
    who = ('<div class="depwho">'
           f'<span class="dwk">instance</span>'
           f'<code>{html.escape(d.get("instance") or "&mdash;")}</code>'
           + copy_btn(d.get("instance") or ""))
    if sims:
        who += ('<span class="dwk">simulator</span>'
                + "".join(f"<code>{html.escape(h)}</code>" + copy_btn(h)
                          for h in sims))
    else:
        who += ('<span class="dwk">simulator</span>'
                '<span class="dwnone">none mapped &mdash; the panels that '
                "read InfluxDB cannot be filtered for this builder</span>")
    who += "</div>"
    return (f'<form class="depsel" method="get" action="{path}">'
            "<span>builder</span>"
            '<select name="instance" onchange="this.form.submit()">'
            + "".join(opts) + "</select>" + hidden
            + '<noscript><button type="submit">go</button></noscript>'
            "</form>" + who)


# measurement -> (row label, sort key). The timestamp IS the datum for all four.
SHRED_STAGES = [("shred_insert_is_full", "slot complete"),
                ("bank_frozen", "bank frozen")]

# The builder's own milestones for the same slot, from bifrost_events rather
# than InfluxDB. They have exactly ONE writer -- our builder -- so unlike the
# two above there is no leader column to compare against, and no delta.
BUILDER_STAGES = [
    ("warmup", "warmup",
     "builder only &mdash; leader_state entered Warmup, the run-up before the "
     "window"),
    ("sequencing", "sequencing",
     "builder only &mdash; leader_state reached Sequencing for this slot"),
    ("bank_ready", "bank ready",
     "builder only &mdash; the scheduler had a bank and could build on it"),
]

# "first shred received" is DERIVED, not read from a column.
#
# retransmit-first-shred looks like the obvious source, but our simulator host
# never writes it -- it does not run the retransmit path -- so that row was
# permanently blank on the one host we most want to measure.
#
# shred_insert_is_full.total_time_ms is documented as the completion time
# measured from that node's OWN first shred, so
#     first_shred = row time - total_time_ms
# recovers it on every host that completes slots, ours included. Checked
# against the real retransmit stamp where both exist: within 0.2-9.5ms on a
# 4.2.0 host, but ~55ms early on a 4.1.0 one, so the two are NOT the same
# instant and are not labelled as such. Using the derived value for every host
# at least keeps the comparison on one basis.
DERIVED_FIRST_SHRED = "first shred received"


def slot_shreds(slot, stamps):
    """Per-host shred-path timeline for one slot, in two queries.

    Joined on `slot`, never on time: the stores are not always in step -- we
    have seen ClickHouse run 11.5s ahead of three Influx hosts that agreed with
    each other -- so a time join would be quietly wrong.

    Covers the PARENT slot as well as this one. The parent's bank freezing is
    what lets a context install at all, so without it the timeline starts one
    step after the thing that gated it. Returned nested by slot.

    `retransmit-stage-slot-stats` is flushed minutes after the slot -- its row
    time is meaningless, so it gets its own wide window and its `outset_timestamp`
    field (epoch ms) is the real anchor."""
    if not stamps:
        return {}
    lo = (dt.datetime.fromisoformat(min(stamps)[:26])
          - dt.timedelta(seconds=150)).strftime("%Y-%m-%dT%H:%M:%SZ")
    hi = (dt.datetime.fromisoformat(max(stamps)[:26])
          + dt.timedelta(seconds=150)).strftime("%Y-%m-%dT%H:%M:%SZ")
    series = influx_series(
        'SELECT "slot","total_time_ms","num_repaired","num_recovered" FROM '
        + ",".join(f'"{m}"' for m, _ in SHRED_STAGES)
        + f" WHERE slot >= {int(slot) - 1} AND slot <= {int(slot)} "
        f"AND time >= '{lo}' AND time <= '{hi}' "
        'GROUP BY "host_id"')
    out = {}
    for ser in series:
        host = ser["tags"]["host_id"]
        if host in OFF_CHAIN or (host not in dep()["leaders"] and host != dep()["sim"]):
            continue
        col = {name: i for i, name in enumerate(ser["columns"])}
        for row in ser["values"]:
            def val(name, r=row):
                v = r[col[name]] if name in col else None
                return None if v is None else int(v)

            at = val("slot")
            if at is None:
                continue
            out.setdefault(at, {}).setdefault(ser["name"], {})[host] = {
                "t": _rfc3339_ns(row[0]), "total_time_ms": val("total_time_ms"),
                "num_repaired": val("num_repaired"),
                "num_recovered": val("num_recovered")}
    return out


def slot_readiness(slot, stamps):
    """The builder's readiness milestones for this slot AND its parent.

    Two facts, both per SLOT rather than per round, and both from
    bifrost_events -- which means the ClickHouse clock, so the caller shifts
    them onto InfluxDB's before showing them next to the per-host stamps:

      bank_ready   the scheduler has a bank for this slot and could start
                   building on it. Emitted once per slot of the leader window,
                   carrying window_end and parent_slot, so the window's shape
                   is recoverable from the row itself.
      sequencing   the connector's leader_state reached `Sequencing` for this
                   slot. The state walks Inactive -> Warmup -> Sequencing ->
                   Cooldown(slot) and a row is written per slot per identity,
                   so this is the moment this slot was actually being
                   sequenced rather than merely anticipated. Warmup is kept
                   too: the gap between them is the run-up.

    Unlike slot complete and bank frozen these have exactly one source. They
    are OUR builder's view; no validator writes them, so there is no dogo
    column to put beside them and the panel says so rather than leaving an
    empty cell that reads like missing data."""
    if not stamps:
        return {}
    pad = dt.timedelta(minutes=10)
    lo = (dt.datetime.fromisoformat(min(stamps)[:26]) - pad
          ).strftime("%Y-%m-%d %H:%M:%S")
    hi = (dt.datetime.fromisoformat(max(stamps)[:26]) + pad
          ).strftime("%Y-%m-%d %H:%M:%S")
    want = f"({int(slot) - 1},{int(slot)})"
    try:
        _, rows = clickhouse(
            "SELECT event, toString(ts) AS at, "
            "  toInt64OrZero(toString(nums['slot'])) AS at_slot, "
            "  toInt64OrZero(toString(nums['parent_slot'])) AS parent, "
            "  toInt64OrZero(toString(nums['window_end'])) AS window_end, "
            "  attrs['leader_state'] AS state, attrs['identity'] AS identity "
            f"FROM bifrost_events WHERE ts >= '{lo}' AND ts <= '{hi}' "
            f"  AND instance_id = '{dep()["instance"]}' "
            f"  AND nums['slot'] IN {want} "
            "  AND (event = 'bank_ready' "
            "       OR (event = 'progress' AND attrs['leader_state'] != 'Inactive')) "
            "ORDER BY ts")
    except Exception:
        return {}
    out = {}
    for event, at, at_slot, parent, window_end, state, identity in rows:
        at_slot = ch_int(at_slot)
        t = _rfc3339_ns(at[:26].replace(" ", "T"))
        bucket = out.setdefault(at_slot, {})
        if event == "bank_ready":
            bucket["bank_ready"] = {"t": t, "parent": ch_int(parent),
                                    "window_end": ch_int(window_end)}
        elif state.startswith("Sequencing"):
            bucket.setdefault("sequencing", {"t": t, "identity": identity})
        elif state.startswith("Warmup"):
            bucket.setdefault("warmup", {"t": t, "identity": identity})
    return out


def with_derived_first_shred(per_slot):
    """Add the derived first-shred stage to a slot's bucket."""
    full = (per_slot or {}).get("shred_insert_is_full") or {}
    out = dict(per_slot or {})
    derived = {}
    for host, e in full.items():
        if e.get("total_time_ms") is None:
            continue
        derived[host] = {"t": e["t"] - e["total_time_ms"] * 1_000_000,
                         "total_time_ms": None, "num_repaired": None,
                         "num_recovered": None}
    if derived:
        out[DERIVED_FIRST_SHRED] = derived
    return out


def shred_html(slot, shreds, parent=None, ready=None, shift=0,
               spread=None, anchors=0):
    """A stage x host grid, with the sim-minus-leader delta called out.

    Shows the PARENT slot as well, and puts it first, because that is the one
    that gates this slot's auction: a context cannot install until the parent's
    bank is frozen. This slot's own completion is downstream of the auction --
    measured on 439391881 the parent froze at +4.5ms and the context installed
    at +22.2ms, while this slot did not complete until +414.8ms, long after the
    last commit at +368.6ms. So the parent row explains when we could start;
    this slot's row only says how our shred reception compared once the block
    was already built."""
    parent = parent if parent is not None else slot - 1
    per_slot = shreds or {}
    # Only the parent. This slot's own completion lands after its auction has
    # already finished -- measured on 439391881, the last commit was at
    # +368.6ms and the slot did not complete until +414.8ms -- so it cannot
    # have gated anything and only added a row to scroll past.
    groups = [(parent, "gates this slot's auction: no context installs until "
                       "the parent's bank is frozen")]
    if not any((per_slot.get(n) or {}) for n, _ in groups):
        return ('<div class="panel"><div class="dtlhead">shred path &mdash; leader vs '
                'our simulator</div><div class="none">no shred-path rows for this '
                "slot</div></div>")
    # Pick the leader identity that actually reported this slot. They are
    # complementary, so at most one normally has it; ties break on the
    # configured order.
    present = {h for n, _ in groups for v in (per_slot.get(n) or {}).values()
               for h in v}
    leader = next((h for h in dep()["leaders"] if h in present), dep()["leader0"])
    hosts = [h for h in (leader, dep()["sim"]) if h]
    head = ("<tr><th>stage</th>"
            + "".join(f'<th class=n title="{html.escape(h, quote=True)}">'
                        f"{html.escape(host_name(h))}</th>" for h in hosts)
            + "<th class=n>sim &minus; leader</th><th>detail</th></tr>")
    body = []
    for which, why in groups:
        bucket = per_slot.get(which) or {}
        if not bucket:
            continue
        body.append(
            f'<tr class="shredgrp"><td colspan="{len(hosts) + 3}">'
            f'parent slot <b>{which}</b>'
            f' <span class="basis">{why}</span></td></tr>')
        staged = []
        for meas, label in SHRED_STAGES:
            seen = {h: e for h, e in (bucket.get(meas) or {}).items()
                    if h in hosts}
            if not seen:
                continue
            cells = []
            for h in hosts:
                e = seen.get(h)
                cells.append(
                    f"<td class='n m'>{dt.datetime.fromtimestamp(e['t']/1e9, dt.UTC).strftime('%H:%M:%S.%f')[:-3]}</td>"
                    if e else "<td class='n m dim'>&mdash;</td>")
            if leader in seen and dep()["sim"] in seen:
                d = (seen[dep()["sim"]]["t"] - seen[leader]["t"]) / 1e6
                delta = (f"<td class='n m {'bad' if d > 0 else 'good'}'>"
                         f"{d:+.1f} ms</td>")
            else:
                delta = "<td class='n m dim'>&mdash;</td>"
            note = "; ".join(
                f"{host_name(h)}: {e['total_time_ms']} ms"
                + (f", {e['num_recovered']:,} recovered"
                   if e.get("num_recovered") else "")
                + (f", {e['num_repaired']:,} repaired"
                   if e.get("num_repaired") else "")
                for h in hosts
                if (e := seen.get(h)) and e.get("total_time_ms") is not None)
            # sort on the leader's stamp when it exists, so the ordering does
            # not flip about with our own host's reception jitter
            key = (seen.get(leader) or seen.get(dep()["sim"]) or
                   next(iter(seen.values())))["t"]
            staged.append((key,
                           f"<tr><td class=m>{label}</td>{''.join(cells)}{delta}"
                           f"<td class='m dim'>{note}</td></tr>"))

        # The builder's own milestones for the same slot. They sit in the
        # simulator column because that is the host they belong to, and the
        # leader column stays empty because no validator writes them -- the
        # detail cell says so, so an empty cell is never read as a gap.
        for key, label, why in BUILDER_STAGES:
            e = ((ready or {}).get(which) or {}).get(key)
            if not e:
                continue
            at = e["t"] + shift
            cells = []
            for h in hosts:
                cells.append(
                    f"<td class='n m'>{dt.datetime.fromtimestamp(at/1e9, dt.UTC).strftime('%H:%M:%S.%f')[:-3]}</td>"
                    if h == dep()["sim"] else "<td class='n m dim'>&mdash;</td>")
            staged.append((at,
                           f"<tr class='bstage'><td class=m>{label}</td>"
                           f"{''.join(cells)}<td class='n m dim'>&mdash;</td>"
                           f"<td class='m dim'>{why}</td></tr>"))
        body += [row for _, row in sorted(staged, key=lambda kv: kv[0])]

    if not body:
        return ('<div class="panel"><div class="dtlhead">shred path &mdash; leader vs '
                'our simulator</div><div class="none">neither the leader nor our '
                "simulator reported the shred path for this slot</div></div>")
    # The last three rows come from ClickHouse and the rest from InfluxDB, so
    # they only sit in one column together once the offset between the two
    # clocks is applied. Say which, because an unstated shift would make the
    # ordering look like a measurement when it is an alignment.
    clocknote = ""
    if any((ready or {}).get(w) for w, _ in groups):
        if anchors:
            clocknote = (
                f'<span class="basis">builder rows shifted {shift / 1e6:+.0f} ms '
                "onto the InfluxDB clock, measured on <code>round_committed</code>, "
                f"which both stores record"
                + (f" (spread {spread:.1f} ms over {anchors} "
                   f"round{'' if anchors == 1 else 's'})" if spread is not None
                   else "") + "</span>")
        else:
            clocknote = (
                '<span class="warn">builder rows are NOT clock-shifted &mdash; no '
                "round of this slot was committed in both stores, so the offset "
                "could not be measured. The two have been seen 899 ms apart, so "
                "do not read the builder rows against the host rows</span>")

    def wrote(host):
        return any(host in per_meas
                   for per_slot_b in (shreds or {}).values()
                   for per_meas in per_slot_b.values())

    missing = ""
    if not wrote(leader):
        # A leader's metric submission can be intermittent while peers report
        # continuously, so an empty leader column is a reporting gap rather
        # than evidence of a slow node. Say so, rather than let it read as a
        # measurement.
        missing = ('<span class="warn">the leader wrote no shred metrics for this slot '
                   "&mdash; its submission is intermittent, so this is a gap in "
                   "reporting rather than a slow node</span>")
    elif not wrote(dep()["sim"]):
        missing = '<span class="note">our simulator host wrote nothing here</span>'
    return ('<div class="panel"><div class="dtlhead">shred path &mdash; leader vs our '
            'simulator, parent slot'
            + (f'<span class="basis">leader identity {html.escape(leader)}</span>'
               if leader else "")
            + '<span class="note">positive delta = our simulator was later &middot; '
            'joined on slot, not on time &middot; our host does not emit '
            "retransmit-first-shred</span>" + missing + clocknote + "</div>"
            f"<table><thead>{head}</thead><tbody>{''.join(body)}</tbody></table></div>")


# ------------------------------------------------------- the offer timeline
#
# Every builder's bidding for one slot, from the relay's own table. Our
# bifrost_miniblocks only ever holds what WE sent; the relay sees all of it,
# which is the only place the shape of an auction exists.
#
# One facet per round, because a round IS the auction and the rounds of a
# single slot are not on a comparable scale -- measured on 441378523 the
# rounds peaked between 202k and 40.8M lamports, so one shared y axis would
# flatten seven of the eight against the floor.
#
# Within a facet: x is milliseconds since the relay opened the round, y is the
# reward the offer carried. That is the question directly -- when was it sent,
# and what was it worth. The line is stepped because a bid stands until its
# builder replaces it.
#
# Colour is four validated hues and no more:
#   validate_palette.js "#3987e5,#c98500,#d55181,#008300" --mode dark
#                       --surface #0c141b --pairs all
#   lightness/chroma/normal-vision/contrast PASS, CVD dE 6.9 WARN
# The all-pairs list is the right one here rather than the adjacent list --
# these are small multiples and any two markers can end up side by side in a
# 40ms facet. 6.9 sits in the band the validator allows ONLY with secondary
# encoding, so every builder also carries its own marker shape and a direct
# label, and identity never rests on colour alone. Five hues do not pass at
# all, so a fifth builder in one round folds to grey rather than inventing a
# hue -- that is 4.8% of rounds measured over two hours.

OFFER_HUES = ["var(--c0)", "var(--c6)", "var(--c2)", "var(--c4)"]
# Shape is a FULL identity channel, not a tie-breaker for the first four.
# Only four hues survive the all-pairs check, and a slot routinely carries
# six builders -- measured on 441348747, six, of which the one that won
# every round would have folded into the same grey circle as a fallback
# nobody cares about. With a distinct shape each, identity is recoverable
# for every builder whether or not it got a hue.
OFFER_SHAPES = ["circle", "square", "diamond", "triangle", "plus", "bar"]
OFFER_OTHER = "var(--text3)"


def slot_offers(slot, stamps):
    """Every relay event for this slot, bucketed by round."""
    if not (RELAY_URL and RELAY_DS_UID):
        return {"err": "norelay"}
    if not stamps:
        # The relay query has to be bounded by time or it walks a very large
        # table, and the bound comes from this slot's own rows in OUR tables.
        # A slot we never offered into has none.
        return {"err": "nowindow"}
    pad = dt.timedelta(minutes=10)
    lo = (dt.datetime.fromisoformat(min(stamps)[:26]) - pad
          ).strftime("%Y-%m-%d %H:%M:%S")
    hi = (dt.datetime.fromisoformat(max(stamps)[:26]) + pad
          ).strftime("%Y-%m-%d %H:%M:%S")
    cols, rows = relay(
        "SELECT index_in_slot AS rnd, event,"
        " toUnixTimestamp64Milli(timestamp) AS ms,"
        " ifNull(builder_id, '') AS builder,"
        " ifNull(reward, 0) AS reward, order_count AS orders,"
        " ifNull(toUnixTimestamp64Milli(deadline), 0) AS dl,"
        " ifNull(reason, '') AS reason, ifNull(toString(mini_block_uuid), '') AS uuid"
        " FROM relay.mini_block_events"
        f" WHERE timestamp >= '{lo}' AND timestamp <= '{hi}' AND slot = {int(slot)}"
        " ORDER BY timestamp")
    at = {n: i for i, n in enumerate(cols)}
    if not rows:
        return {}

    def num(r, k):
        try:
            return int(r[at[k]] or 0)
        except (TypeError, ValueError):
            return 0

    rounds = {}
    for r in rows:
        rnd = num(r, "rnd")
        b = rounds.setdefault(rnd, {"round": rnd, "opened": None, "deadline": None,
                                    "bids": [], "verdicts": {}, "chosen": None,
                                    "sealed": None})
        ev, ms = r[at["event"]], num(r, "ms")
        if ev == "round_opened":
            b["opened"] = ms if b["opened"] is None else min(b["opened"], ms)
            if num(r, "dl"):
                b["deadline"] = num(r, "dl")
        elif ev == "submitted":
            b["bids"].append({"t": ms, "b": r[at["builder"]], "r": num(r, "reward"),
                              "o": num(r, "orders"), "u": r[at["uuid"]], "v": ""})
        elif ev in ("offer_best", "offer_not_best", "offer_rejected"):
            # the relay's verdict lands on the same uuid a moment later
            b["verdicts"][(r[at["uuid"]], num(r, "ms"))] = (
                {"offer_best": "best", "offer_not_best": "not best",
                 "offer_rejected": r[at["reason"]] or "rejected"}[ev])
        elif ev == "round_chosen":
            b["chosen"] = {"b": r[at["builder"]], "r": num(r, "reward"),
                           "o": num(r, "orders"), "t": ms, "u": r[at["uuid"]]}
        elif ev == "block_sealed":
            b["sealed"] = ms

    for b in rounds.values():
        by_uuid = {}
        for (uuid, _), verdict in b["verdicts"].items():
            by_uuid.setdefault(uuid, verdict)
        for bid in b["bids"]:
            bid["v"] = by_uuid.get(bid["u"], "")
        b.pop("verdicts", None)
        b["bids"].sort(key=lambda x: x["t"])
        if b["opened"] is None and b["bids"]:
            b["opened"] = b["bids"][0]["t"]
    return {k: v for k, v in sorted(rounds.items()) if v["bids"]}


def offers_html(slot, data, relay_err=None):
    def bare(msg):
        return ('<div class="panel"><div class="dtlhead">offer timeline</div>'
                f'<div class="none">{msg}</div></div>')

    if data is None or (isinstance(data, dict) and data.get("err") == "norelay"):
        return bare("the relay is not configured, and it is the only place "
                    "another builder's offers exist &mdash; our own tables "
                    "record what we sent and nothing else")
    if data.get("err") == "nowindow":
        return bare(f"slot {slot} has no rows in our own tables, and the relay "
                    "query is bounded by them &mdash; there is no window to ask "
                    "about. This happens on a slot we never offered into.")
    if not data:
        return ('<div class="panel"><div class="dtlhead">offer timeline</div>'
                '<div class="none">the relay has no rows for this slot'
                + (f" &mdash; {html.escape(relay_err)}" if relay_err else "")
                + "</div></div>")

    ours = (dep().get("relay_builder") or "").strip()
    builders = sorted({bid["b"] for r in data.values() for bid in r["bids"]})
    # Fixed assignment by name, so a builder keeps its colour from slot to slot
    # and from round to round rather than being repainted by who turned up.
    style = {}
    for i, b in enumerate(builders):
        style[b] = {"c": OFFER_HUES[i] if i < len(OFFER_HUES) else OFFER_OTHER,
                    "s": OFFER_SHAPES[i % len(OFFER_SHAPES)]}
    folded = [b for b in builders if style[b]["c"] == OFFER_OTHER]

    legend = "".join(
        f'<span class="obuilder"><i class="om {style[b]["s"]}" '
        f'style="background:{style[b]["c"]}"></i>{html.escape(b)}'
        + ('<b class="ousp">ours</b>' if b == ours else "") + "</span>"
        for b in builders)

    blob = json.dumps({"rounds": list(data.values()), "style": style,
                       "ours": ours}, separators=(",", ":"))
    total_bids = sum(len(r["bids"]) for r in data.values())
    return (
        '<div class="panel"><div class="dtlhead">offer timeline'
        f'<span class="note">every builder\'s bidding for this slot, from the '
        f"relay &middot; {total_bids:,} offers across {len(data)} rounds "
        "&middot; hover a marker for the builder, the reward and the order "
        "count</span></div>"
        f'<div class="olegend">{legend}'
        '<span class="omark"><i class="omk ohalo2"></i>highest reward</span>'
        '<span class="omark"><i class="omk owon2"></i>chosen by the relay</span>'
        '<span class="omark"><i class="omk olate2"></i>after the deadline</span>'
        "</div>"
        + (f'<div class="dagnote">{len(folded)} builder'
           f'{"" if len(folded) == 1 else "s"} beyond the fourth are grey: only '
           "four hues can be told apart reliably at this density, so a fifth is "
           "not given an invented one. They keep their own marker shape, which "
           "is what identifies every builder here &mdash; the colours are a "
           "convenience on top of it.</div>" if folded else "")
        + '<div class="ozoomall"><span>zoom every round</span>'
          '<span id="offzoomall"></span>'
          '<span class="dim">stretches time only &mdash; an offer that missed '
          'the deadline by a millisecond is 7 pixels from it until you do'
          '</span></div>'
        + '<div id="offwrap"></div>'
        f'<script id="offdata" type="application/json">{blob}</script>'
        f"<script>{OFFERS_JS}</script>"
        + _offers_table(data, ours)
        + '<div class="anote"><b>One timeline per round, because a round is '
        "the auction.</b> Time runs <b>down</b> the spine, in milliseconds "
        "since the relay opened the round, and each builder has its own column "
        "beside it &mdash; two builders bidding in the same millisecond sit "
        "side by side rather than on top of each other. Every bullet is one "
        "offer; hover it for the builder, the reward and the order count.<br>"
        "<b>Round opened</b>, <b>deadline</b> and <b>winner</b> are flags "
        "across the full width, because they are moments in the round rather "
        "than one builder's doing. A bullet is sized by the reward it carried, "
        "relative to the best bid of that round, so a ladder climbing toward "
        "the deadline is visible without reading a single number; the ringed "
        "one is the offer the relay chose. The <b>haloed</b> one carried the "
        "highest reward, which is not the same thing: measured over three "
        "hours, 43% of rounds had a higher offer that lost, because an offer "
        "from a builder the relay will not grade can carry any number at all. "
        "A faded marker was rejected. An "
        "offer that arrived <b>after the deadline</b> is ringed amber rather "
        "than faded &mdash; it is work that was done and then missed the "
        "window, which is worth seeing, not hiding. Every "
        "builder carries its own marker shape as well as its own colour, so "
        "identity never rests on colour alone."
        "</div></div>")


def _offers_table(data, ours):
    rows = []
    for r in data.values():
        base = r["opened"] or 0
        for bid in r["bids"]:
            rows.append(
                f'<tr><td class="n m">{r["round"]}</td>'
                f'<td class="n m">{bid["t"] - base}</td>'
                f'<td class=m>{html.escape(bid["b"])}'
                + ('<b class="ousp">ours</b>' if bid["b"] == ours else "") + "</td>"
                f'<td class="n m">{bid["r"]:,}</td>'
                f'<td class="n m">{bid["o"]:,}</td>'
                f'<td class="m dim">{html.escape(bid["v"] or "&mdash;")}</td></tr>')
    return ('<details class="aslot"><summary><span class="aslotn">every offer '
            f'as a table</span><span class="dim">{len(rows):,} offers</span>'
            "</summary>"
            '<table class="atab"><tr><th class=n>round</th>'
            "<th class=n>+ms</th><th>builder</th><th class=n>reward</th>"
            "<th class=n>orders</th><th>relay verdict</th></tr>"
            + "".join(rows) + "</table></details>")

OFFERS_JS = r"""
// Defined, then called -- not a bare IIFE. The accuracy page injects its
// slot panel with innerHTML, and a <script> that arrives that way never
// executes, so that page loads this once and re-invokes it after each
// expansion. The slot explorer still gets the immediate call below, so
// its behaviour is unchanged.
// Every slot panel carries its own #offdata/#offwrap pair (ids repeat once
// several slots are expanded), so each data block is drawn into the wrap of
// its own container, once. A getElementById lookup only ever found the first
// pair and left every later slot's race empty.
window.__renderOffers = function(){
  document.querySelectorAll('script[id="offdata"]').forEach(function(el){
    var box = el.parentNode;
    var wrap = box && box.querySelector('[id="offwrap"]');
    if(!wrap || wrap.getAttribute('data-drawn')) return;
    wrap.setAttribute('data-drawn', '1');
    __renderOne(el, wrap, box.querySelector('[id="offzoomall"]'));
  });
  // one listener for the life of the page, however many times we re-render
  if (!window.__offResized){
    window.__offResized = true;
    window.addEventListener('resize', function(){
      (window.__offCards || []).forEach(function(c){ c._draw(); });
    });
  }
};
function __renderOne(el, wrap, all){
  var D = JSON.parse(el.textContent);
  var NS = 'http://www.w3.org/2000/svg';
  // Time runs DOWN. The spine is the round's clock; each builder gets a column
  // beside it and one bullet per offer, so two builders bidding in the same
  // millisecond sit side by side instead of on top of each other.
  var GUT = 52, SPINE = 62, COL0 = 108, PADT = 30, PADB = 16;
  var MIN_H = 210, FIT_H = 460;
  var tip = null;
  // Everything interesting happens in the last few milliseconds -- an offer
  // that missed the deadline by 1 ms is 7 pixels from it at the fitted
  // height. Zoom stretches the TIME axis only, so those separate without the
  // columns moving.
  var ZOOMS = [['fit', 0], ['2\u00d7', 2], ['4\u00d7', 4], ['8\u00d7', 8]];

  function mk(n, a, p){
    var e = document.createElementNS(NS, n);
    for(var k in a) e.setAttribute(k, a[k]);
    p.appendChild(e);
    return e;
  }
  function money(v){
    if(v >= 1e9) return (v/1e9).toFixed(2) + ' SOL';
    if(v >= 1e6) return (v/1e6).toFixed(2) + 'M';
    if(v >= 1e3) return (v/1e3).toFixed(0) + 'k';
    return String(v);
  }
  function esc(s){ var d = document.createElement('div'); d.textContent = s; return d.innerHTML; }
  function shortName(n){ return n.length > 15 ? n.slice(0, 14) + '…' : n; }

  function marker(g, shape, x, y, r, fill, cls){
    var e;
    if(shape === 'square') e = mk('rect', {x:x-r, y:y-r, width:2*r, height:2*r, fill:fill}, g);
    else if(shape === 'diamond') e = mk('polygon', {points:[x,y-r-.6, x+r+.6,y, x,y+r+.6, x-r-.6,y].join(' '), fill:fill}, g);
    else if(shape === 'triangle') e = mk('polygon', {points:[x,y-r-1, x+r+.8,y+r, x-r-.8,y+r].join(' '), fill:fill}, g);
    else if(shape === 'plus') e = mk('polygon', {points:[x-r,y-r/2.6, x-r/2.6,y-r/2.6, x-r/2.6,y-r, x+r/2.6,y-r, x+r/2.6,y-r/2.6, x+r,y-r/2.6, x+r,y+r/2.6, x+r/2.6,y+r/2.6, x+r/2.6,y+r, x-r/2.6,y+r, x-r/2.6,y+r/2.6, x-r,y+r/2.6].join(' '), fill:fill}, g);
    else if(shape === 'bar') e = mk('rect', {x:x-r-1, y:y-r/2.4, width:2*r+2, height:Math.max(2, r/1.2), fill:fill}, g);
    else e = mk('circle', {cx:x, cy:y, r:r, fill:fill}, g);
    if(cls) e.setAttribute('class', cls);
    return e;
  }

  function facet(rd){
    var base = rd.opened || (rd.bids.length ? rd.bids[0].t : 0);
    var marks = rd.bids.map(function(b){ return b.t - base; });
    if(rd.deadline) marks.push(rd.deadline - base);
    if(rd.chosen) marks.push(rd.chosen.t - base);
    // headroom, or an offer a millisecond past the deadline lands on the
    // bottom edge of the frame and reads as part of it
    var span = Math.max(1, Math.max.apply(null, marks));
    span = span + Math.max(1, Math.round(span * 0.06));
    var names = Object.keys(D.style).filter(function(n){
      return rd.bids.some(function(b){ return b.b === n; });
    }).sort();
    var maxR = Math.max(1, Math.max.apply(null, rd.bids.map(function(b){ return b.r; })));

    var card = document.createElement('div');
    card.className = 'ofacet';
    var head = document.createElement('div');
    head.className = 'ohead';
    var late = rd.deadline
      ? rd.bids.filter(function(b){ return b.t > rd.deadline; }).length : 0;
    // The best bid is NOT reliably the winning one: measured over three hours,
    // 43% of rounds had a higher offer that lost -- an offer from a builder the
    // relay refuses to grade can carry any number at all. So it is marked in
    // its own right rather than assumed to be the ringed one.
    var top = null;
    rd.bids.forEach(function(b){ if(!top || b.r > top.r) top = b; });
    var topLost = top && rd.chosen && top.u !== rd.chosen.u && top.r > rd.chosen.r;
    head.innerHTML = '<b>round ' + rd.round + '</b>'
      + '<span class="dim">' + rd.bids.length + ' offers over ' + span + ' ms</span>'
      + (late ? '<span class="olate">' + late + ' after the deadline</span>' : '')
      + (top ? '<span class="otop">best bid ' + money(top.r) + ' — '
               + esc(top.b) + '</span>' : '')
      + (topLost ? '<span class="otoplost">the best bid did not win</span>' : '')
      + (rd.chosen
          ? '<span class="owin">won by ' + esc(rd.chosen.b) + ' · '
            + money(rd.chosen.r) + '</span>'
            + '<span class="ouuid">' + esc(rd.chosen.u || '') + '</span>'
          : '<span class="dim">no winner echoed</span>');
    card.appendChild(head);
    var ctl = document.createElement('span');
    ctl.className = 'ozoom';
    ctl.innerHTML = '<span>zoom</span>';
    ZOOMS.forEach(function(z){
      var b = document.createElement('button');
      b.type = 'button';
      b.textContent = z[0];
      b.className = z[1] === 0 ? 'on' : '';
      b.addEventListener('click', function(){ setZoom(z[1]); });
      ctl._buttons = (ctl._buttons || []).concat([[b, z[1]]]);
      ctl.appendChild(b);
    });
    head.appendChild(ctl);
    var svg = document.createElementNS(NS, 'svg');
    svg.setAttribute('class', 'osvg');
    card.appendChild(svg);
    wrap.appendChild(card);

    var zoom = 0;
    function setZoom(z){
      zoom = z;
      ctl._buttons.forEach(function(pair){
        pair[0].classList.toggle('on', pair[1] === z);
      });
      draw();
    }
    card._setZoom = setZoom;

    function draw(){
      while(svg.firstChild) svg.removeChild(svg.firstChild);
      var W = Math.max(svg.clientWidth || 900, 340);
      var colW = Math.max(58, Math.min(150, (W - COL0 - 16) / Math.max(1, names.length)));
      var fitted = Math.max(MIN_H, Math.min(FIT_H, PADT + PADB + span * 7));
      var H = zoom ? Math.max(fitted, PADT + PADB + span * 7 * zoom) : fitted;
      svg.setAttribute('viewBox', '0 0 ' + W + ' ' + H);
      svg.setAttribute('height', H);
      var y = function(ms){ return PADT + (H - PADT - PADB) * (ms / span); };
      var colX = function(i){ return COL0 + colW * i + colW / 2; };

      // the spine: this round's clock, running down
      mk('line', {x1:SPINE, x2:SPINE, y1:PADT, y2:H-PADB, class:'ospine'}, svg);
      // roughly one label per 34px, snapped to something a person reads
      var want = Math.max(1, span / Math.max(1, (H - PADT - PADB) / 34));
      var step = [1, 2, 5, 10, 20, 50].find(function(v){ return v >= want; }) || 100;
      for(var t = 0; t <= span; t += step){
        mk('line', {x1:SPINE-3, x2:SPINE, y1:y(t), y2:y(t), class:'otick'}, svg);
        mk('text', {x:SPINE-7, y:y(t)+3, class:'ctick', 'text-anchor':'end'}, svg)
          .textContent = '+' + t;
      }
      mk('text', {x:GUT-10, y:PADT-12, class:'ocolhd', 'text-anchor':'end'}, svg)
        .textContent = 'ms';

      // one column per builder, headed by its name and marker
      names.forEach(function(n, i){
        var st = D.style[n];
        mk('line', {x1:colX(i), x2:colX(i), y1:PADT, y2:H-PADB, class:'ocol'}, svg);
        var text = shortName(n);
        // marker beside the name, not above it, or the two overlap
        var wide = text.length * 5.1;
        var lab = mk('text', {x:colX(i) + 5, y:PADT-9, class:'ocolhd',
                              'text-anchor':'middle'}, svg);
        lab.textContent = text;
        if(n === D.ours) lab.setAttribute('class', 'ocolhd ocolours');
        marker(svg, st.s, colX(i) - wide / 2 - 1, PADT-12, 3.2, st.c, 'om');
      });

      // events are flags across the whole width, so they read as moments in
      // the round rather than as another builder's mark
      function flag(ms, cls, text, side){
        var yy = y(ms);
        mk('line', {x1:SPINE, x2:W-8, y1:yy, y2:yy, class:'oflag ' + cls}, svg);
        mk('polygon', {points:[SPINE,yy-4.5, SPINE+7,yy, SPINE,yy+4.5].join(' '),
                       class:'oflagp ' + cls}, svg);
        var left = side === 'left';
        mk('text', {x: left ? SPINE + 12 : W - 10, y: yy - 4,
                    class:'oflagt ' + cls,
                    'text-anchor': left ? 'start' : 'end'}, svg).textContent = text;
      }
      flag(0, 'oopen', 'round opened', 'right');
      // The winner is chosen AT the deadline -- measured across every round of
      // 441348747, chosen minus deadline was 0 ms every time -- so these were
      // two flags on one line fighting for the same corner. One flag, and it
      // carries the outcome, which is what the moment means.
      var dlMs = rd.deadline ? rd.deadline - base : null;
      var chMs = rd.chosen ? rd.chosen.t - base : null;
      var together = dlMs !== null && chMs !== null && Math.abs(chMs - dlMs) <= 1;
      if(together){
        flag(dlMs, 'odead', 'deadline', 'left');
        flag(dlMs, 'ochosen', 'won by ' + shortName(rd.chosen.b) + ' · '
                              + money(rd.chosen.r), 'right');
      } else {
        if(dlMs !== null) flag(dlMs, 'odead', 'deadline', 'left');
        if(chMs !== null) flag(chMs, 'ochosen', 'won by '
                               + shortName(rd.chosen.b) + ' · '
                               + money(rd.chosen.r), 'right');
      }

      // the offers themselves, sized by the reward they carried
      var g = mk('g', {}, svg);
      rd.bids.forEach(function(b){
        var i = names.indexOf(b.b);
        if(i < 0) return;
        var st = D.style[b.b];
        var won = rd.chosen && rd.chosen.u && b.u === rd.chosen.u;
        var r = 2.4 + 3.4 * Math.sqrt(b.r / maxR);
        var isLate = rd.deadline && b.t > rd.deadline;
        // Rejected offers are faded because they did not matter. A LATE one
        // did -- it is work we did that arrived too late to be considered --
        // so it is ringed instead of dimmed.
        var cls = 'om' + (won ? ' owon' : '') + (isLate ? ' olateM' : '')
                + (!isLate && b.v && b.v !== 'best' && b.v !== 'not best'
                   ? ' orej' : '');
        var cy = y(b.t - base);
        if(top && b.u === top.u)
          mk('circle', {cx: colX(i), cy: cy, r: r + 4.2, class: 'ohalo'}, g);
        var m = marker(g, st.s, colX(i), cy, r, st.c, cls);
        if(b.u) m.setAttribute('data-ou', b.u);
        m.addEventListener('mouseenter', function(ev){ show(ev, rd, b, base); });
        m.addEventListener('mouseleave', hide);
        // the offer diff page: a click picks the offer instead of copying it
        if(D.pick && window.__offerPick) m.addEventListener('click', function(){
          window.__offerPick(b.u, D.slot, b.b + ' r' + rd.round + ' +'
                             + (b.t - base) + ' ms \u00b7 ' + b.r.toLocaleString());
        });
        else if(b.x) m.addEventListener('click', function(){ copyOffer(b); });
      });
      if(window.__offerPaint) window.__offerPaint();
    }
    draw();
    card._draw = draw;
    return card;
  }

  function show(ev, rd, b, base){
    hide();
    var best = null;
    rd.bids.forEach(function(x){ if(!best || x.r > best.r) best = x; });
    tip = document.createElement('div');
    tip.className = 'ctip';
    tip.innerHTML = '<b>' + esc(b.b) + (b.b === D.ours ? ' (ours)' : '') + '</b>'
      + '<span>round ' + rd.round + ' · +' + (b.t - base) + ' ms</span>'
      + '<span>reward ' + b.r.toLocaleString() + '</span>'
      + '<span>orders ' + b.o.toLocaleString() + '</span>'
      + (rd.chosen && rd.chosen.u === b.u ? '<span class="wonT">the relay chose this one</span>' : '')
      + (rd.deadline && b.t > rd.deadline
          ? '<span class="lateT">' + (b.t - rd.deadline)
            + ' ms after the deadline</span>' : '')
      + (best && best.u === b.u ? '<span class="topT">highest reward this round</span>' : '')
      + (b.v ? '<span class="g">' + esc(b.v) + '</span>' : '')
      + (D.pick ? '<span class="g">click to pick for the diff</span>'
         : b.x ? '<span class="g">click to copy every field as JSON</span>' : '');
    document.body.appendChild(tip);
    var r = ev.target.getBoundingClientRect();
    var left = Math.min(r.right + 10, window.innerWidth - tip.offsetWidth - 10);
    tip.style.left = Math.max(8, left) + 'px';
    tip.style.top = Math.max(8, Math.min(r.top - 6,
      window.innerHeight - tip.offsetHeight - 10)) + 'px';
  }
  function hide(){ if(tip){ tip.remove(); tip = null; } }
  // Hand the record to the shell's copy handler through a throwaway .cpv:
  // one copy path (clipboard API, or execCommand on plain http).
  function copyOffer(b){
    var s = document.createElement('span');
    s.className = 'cpv';
    s.setAttribute('data-c', JSON.stringify(b.x));
    s.style.cssText = 'position:fixed;left:-9999px;top:0';
    document.body.appendChild(s);
    s.click();
    setTimeout(function(){ s.remove(); }, 1500);
    if(tip) tip.insertAdjacentHTML('beforeend', '<span class="wonT">copied</span>');
  }

  var cards = D.rounds.map(facet);
  // one control for the lot, because chasing the same button down eight
  // rounds is the whole reason this is annoying
  if(all) ZOOMS.forEach(function(z){
    var b = document.createElement('button');
    b.type = 'button';
    b.textContent = z[0];
    b.className = z[1] === 0 ? 'on' : '';
    b.addEventListener('click', function(){
      [].forEach.call(all.querySelectorAll('button'), function(o){
        o.classList.toggle('on', o === b);
      });
      cards.forEach(function(c){ c._setZoom(z[1]); });
    });
    all.appendChild(b);
  });
  // keep the cards of every race still on the page; drop collapsed ones
  window.__offCards = (window.__offCards || []).filter(function(c){
    return c.isConnected;
  }).concat(cards);
}
window.__renderOffers();
"""

# ------------------------------------------------ one fetch per slot, cached

_slot_cache = {}                       # slot -> (monotonic_at, data)
_slot_lock = threading.Lock()
SLOT_CACHE_TTL = 300
SLOT_CACHE_MAX = 64

# A leader window is the unit people actually inspect -- you open one slot and
# then walk the other three. Warming them in the background turns those clicks
# from a multi-second fetch into a cache hit. Bounded so a burst of navigation
# cannot pile up connections against ClickHouse and InfluxDB.
_prefetch = None
_prefetch_lock = threading.Lock()
_inflight = {}                         # slot -> Event, for single-flight


def _prefetch_pool():
    global _prefetch
    with _prefetch_lock:
        if _prefetch is None:
            import concurrent.futures as cf
            _prefetch = cf.ThreadPoolExecutor(max_workers=2,
                                              thread_name_prefix="warm")
        return _prefetch


def warm_window(win, skip=None):
    """Fetch the other slots of this window in the background.

    Never blocks the request that triggered it, and never duplicates work: a
    slot already cached or already being fetched is skipped, so a foreground
    request and a prefetch cannot both hit the datastores for the same slot."""
    if win is None:
        return
    try:
        windows = produced_windows()
    except Exception:
        return
    entry = next((w for w in windows if w["win"] == win), None)
    if entry is None:
        return
    now = time.monotonic()
    for s in entry["slots"]:
        slot = s["slot"]
        if slot == skip:
            continue
        with _slot_lock:
            hit = _slot_cache.get((dkey(), slot))
            if hit and now - hit[0] < SLOT_CACHE_TTL:
                continue
        with _prefetch_lock:
            if (dkey(), slot) in _inflight:
                continue

        # The deployment lives in a threading.local, and a pool thread has its
        # own. Captured here and re-set inside the worker, or the prefetch
        # would fetch Tokyo's slots against Amsterdam's builder id and cache
        # the empty result under Tokyo's key.
        def task(target=slot, which=dep()["name"]):
            set_dep(which)
            try:
                slot_data(target)      # takes the single-flight lease itself
            except Exception:
                pass

        try:
            _prefetch_pool().submit(task)
        except Exception:
            pass


def slot_data(slot):
    """Everything the slot views need: rounds, extends, commits, shreds, runs.

    Neither query was ever per-round -- ClickHouse returns the whole slot and
    is bucketed by index_in_slot here, and the InfluxDB one is bucketed by
    `index`. What cost us was that opening a round re-ran both. This caches the
    pair, so clicking through the rounds of a slot is free after the first hit.

    A finished slot is immutable, so the TTL only matters for one still in
    flight. A failed sim-extend fetch is not cached -- it should be retried,
    not pinned for five minutes."""
    now = time.monotonic()
    with _slot_lock:
        hit = _slot_cache.get((dkey(), slot))
        if hit and now - hit[0] < SLOT_CACHE_TTL:
            return hit[1]

    # Single-flight. Without it the ordinary path double-fetches: expanding a
    # window starts a prefetch, and clicking a slot a moment later starts a
    # second fetch for the same slot. The first caller does the work; the rest
    # wait on it and then read the cache.
    with _prefetch_lock:
        leader = (dkey(), slot) not in _inflight
        if leader:
            _inflight[(dkey(), slot)] = threading.Event()
        done = _inflight[(dkey(), slot)]
    if not leader:
        done.wait(timeout=180)
        with _slot_lock:
            hit = _slot_cache.get((dkey(), slot))
        if hit:
            return hit[1]
        return _slot_data_uncached(slot, time.monotonic())
    try:
        return _slot_data_uncached(slot, now)
    finally:
        with _prefetch_lock:
            _inflight.pop((dkey(), slot), None)
        done.set()


def _slot_data_uncached(slot, now):
    rounds = slot_rounds(slot)
    stamps = [i["ts"] for r in rounds
              for i in r["offers"] + ([r["winner"]] if r["winner"] else [])]
    if not stamps and dep().get("source") == "relay":
        # No rows of ours means no window to bound the relay query by, so take
        # the one the strip already knows.
        stamp = relay_slot_stamp(slot)
        if stamp:
            stamps = [stamp]
    # The two InfluxDB queries are independent and each costs seconds against a
    # 300s window, so run them together rather than back to back.
    import concurrent.futures as cf

    which = dep()["name"]

    def run(fn, *a):
        """Same reason as warm_window: these run on pool threads, which do not
        inherit the request's deployment."""
        set_dep(which)
        return fn(*a)

    with cf.ThreadPoolExecutor(max_workers=6) as pool:
        fut = {"ext": pool.submit(run, slot_extends, slot, stamps),
               "commit": pool.submit(run, slot_commits, slot, stamps),
               "relay": pool.submit(run, slot_relay, slot, stamps),
               "builder": pool.submit(run, slot_builder_events, slot, stamps),
               "logs": pool.submit(run, slot_logs, slot, stamps),
               "shred": pool.submit(run, slot_shreds, slot, stamps),
               "ready": pool.submit(run, slot_readiness, slot, stamps),
               "offers": pool.submit(run, slot_offers, slot, stamps),
               "drops": pool.submit(run, slot_check_dropped, slot, stamps),
               "fpos": pool.submit(run, slot_false_positives, slot)}
    try:
        extends, ext_err = fut["ext"].result(), None
    except Exception as exc:
        extends, ext_err = {}, str(exc)[:140]
    try:
        commits = fut["commit"].result()
    except Exception:
        commits = {}
    try:
        builder_ev = fut["builder"].result()
    except Exception:
        builder_ev = {}
    try:
        logs = fut["logs"].result()
    except Exception as exc:
        logs = {"err": str(exc)[:140]}
    try:
        relay_rounds, relay_err = fut["relay"].result(), None
    except Exception as exc:
        relay_rounds, relay_err = {}, str(exc)[:140]
    try:
        shreds, shred_err = fut["shred"].result(), None
    except Exception as exc:
        shreds, shred_err = {}, str(exc)[:140]
    try:
        ready = fut["ready"].result()
    except Exception:
        ready = {}
    try:
        offers, offers_err = fut["offers"].result(), None
    except Exception as exc:
        offers, offers_err = None, str(exc)[:140]
    try:
        drops = fut["drops"].result()
    except Exception:
        drops = None
    try:
        fpos = fut["fpos"].result()
    except Exception:
        fpos = None
    data = {"rounds": rounds, "extends": extends, "ext_err": ext_err,
            "commits": commits, "relay": relay_rounds, "builder": builder_ev,
            "logs": logs,
            "relay_err": relay_err,
            "shreds": shreds, "shred_err": shred_err, "ready": ready,
            "offers": offers, "offers_err": offers_err, "drops": drops,
            "fpos": fpos}

    if ext_err is None and shred_err is None:
        with _slot_lock:
            if len(_slot_cache) >= SLOT_CACHE_MAX:
                _slot_cache.pop(min(_slot_cache, key=lambda k: _slot_cache[k][0]),
                                None)
            _slot_cache[(dkey(), slot)] = (now, data)
    return data


def ms(micros):
    return f"{micros/1000:.1f} ms" if micros >= 1000 else f"{micros} &micro;s"


def extend_table(stat):
    if stat is None:
        return ('<div class="dtl"><div class="dtlhead">mutation lane &mdash; '
                'extends</div><div class="none">no sim-extend points for this '
                'round &mdash; every extend was refused, or none was attempted'
                "</div></div>")
    head = ("<tr><th class=n>extends</th><th class=n>orders</th>"
            "<th class=n>applied</th><th class=n>body sum</th>"
            "<th class=n>body max</th><th class=n>body p50</th>"
            "<th class=n>queue sum</th><th class=n>exec sum</th>"
            "<th class=n>wall</th><th class=n>busy</th><th>status</th></tr>")
    row = (f"<tr><td class='n m'>{stat['n']}</td>"
           f"<td class='n m'>{stat['orders']:,}</td>"
           f"<td class='n m'>{stat['applied']:,}</td>"
           f"<td class='n m'>{ms(stat['body_sum'])}</td>"
           f"<td class='n m'>{ms(stat['body_max'])}</td>"
           f"<td class='n m'>{ms(stat['body_p50'])}</td>"
           f"<td class='n m'>{ms(stat['queue_sum'])}</td>"
           f"<td class='n m'>{ms(stat['exec_sum'])}</td>"
           f"<td class='n m'>{ms(stat['wall'])}</td>"
           f"<td class='n m'>{stat['busy']:.0f}%</td>"
           f"<td class='m dim'>"
           + ", ".join(f"{name}&times;{count}" for name, count in stat["statuses"])
           + "</td></tr>")
    return ('<div class="dtl"><div class="dtlhead">mutation lane &mdash; extends'
            '<span class="note">body = the extend itself (sanitize, check, DAG '
            'execute, overlay commit) &middot; queue = wait on the single '
            'mutation lane &middot; wall = round span, so busy% is how much of '
            'it the lane was working &middot; refused extends emit nothing'
            "</span></div>"
            f"<table><thead>{head}</thead><tbody>{row}</tbody></table></div>")


def detail_table(title, items, show_won=False, winner_name=None,
                 relay_on=False):
    """`show_won` turns the last column into "won by". A bare YES/- only said
    whether it was us; the point of interest on a lost round is WHO, so the
    winning builder's id goes there when we can name it."""
    if not items:
        return f'<div class="dtl"><div class="dtlhead">{title}</div>' \
               '<div class="none">none</div></div>'
    def split(i):
        """Vote / non-vote for one offer, counted from the payload itself.

        The payload carries whole transactions, so the vote program id appears
        verbatim in the account keys of every vote. That classifies ALL of
        them, including transactions that never landed -- a chain lookup can
        only classify the ones that did, and used to leave the rest as "?".

        A winner's payload holds only refs, not transactions, so there is
        nothing to count the vote program id in and it reads as a dash. The
        comparison tab classifies those refs against the block instead."""
        v = i.get("votes", -1)
        if v is None or v < 0 or i.get("txs", -1) < 0:
            return "&mdash;", "&mdash;"
        return f"{max(0, i['txs'] - v):,}", f"{v:,}"

    def count(v):
        """-1 means the source does not record it, which is not zero."""
        return "&mdash;" if v is None or v < 0 else f"{v:,}"

    head = ("<tr><th>time (UTC)</th><th class=n>orders</th>"
            "<th class=n>non-vote</th><th class=n>vote</th>"
            "<th class=n>bundles</th><th class=n>reward SOL</th>"
            "<th class=n>exec cost</th><th class=n>selected cu</th><th>uuid</th>"
            + ("<th>won by</th>" if show_won else "") + "</tr>")
    body = "".join(
        f"<tr><td class=m>{html.escape(i['ts'][11:23])}</td>"
        f"<td class='n m'>{i['orders']:,}</td>"
        f"<td class='n m'>{split(i)[0]}</td><td class='n m dim'>{split(i)[1]}</td>"
        f"<td class='n m'>{count(i['bundles'])}</td>"
        f"<td class='n m'>{sol(i['reward'])}</td>"
        f"<td class='n m'>{count(i['exec_cost'])}</td>"
        f"<td class='n m'>{count(i['sel_cu'])}</td>"
        f"<td class='m dim'>{html.escape(i['uuid'])}{copy_btn(i['uuid'])}</td>"
        # The relay names the winner whoever it was, ourselves included, so
        # prefer it in BOTH cases. Naming only the opponent meant our own
        # wins fell through to a configured label and read as a generic "us"
        # even when the relay had already named the builder.
        + (f"<td class='m {'goodc' if i['won'] else ''}'>"
           f"{winner_name and html.escape(winner_name) or unnamed(i['won'], relay_on)}"
           "</td>" if show_won else "")
        + "</tr>"
        for i in items)
    return (f'<div class="dtl"><div class="dtlhead">{title}</div>'
            f"<table><thead>{head}</thead><tbody>{body}</tbody></table></div>")


def pcache_table(stat):
    """Program cache, per round.

    Two kinds of number, which is why they are not one row of sums:

      costs   program_cache_us, compile_us and clone_us are per extend and add
              up across the round. The first two are accumulated across replay
              workers, so like the other stage timings they are CPU time and
              can exceed wall clock -- read them against exec sum, never
              subtract them from body.

      sizes   entries and entries_cloned are snapshots taken inside a single
              extend (cache length at fork time, and at end of batch), so
              summing them would be meaningless. Reported as maxima.

    The fork is copy-on-write and only happens when an admitted order actually
    MODIFIES a program -- a deploy or upgrade landing in the batch. So `forks`
    is normally 0 and clone cost with it; a non-zero fork is the interesting
    case, not the default one."""
    if stat is None:
        return ""
    hot = stat["pc_compiles"] > 0 or stat["pc_forks"] > 0
    head = ("<tr><th class=n>cache us</th><th class=n>compiles</th>"
            "<th class=n>compile us</th><th class=n>programs loaded</th>"
            "<th class=n>forks</th><th class=n>clone us</th>"
            "<th class=n>entries cloned</th><th class=n>entries</th></tr>")
    cell = lambda v, warn=False: (
        f"<td class='n m{' bad' if warn and v else ''}'>{v}</td>")
    row = ("<tr>"
           + cell(ms(stat["pc_us"]))
           + cell(f"{stat['pc_compiles']:,}", warn=True)
           + cell(ms(stat["pc_compile_us"]), warn=stat["pc_compiles"] > 0)
           + cell(f"{stat['pc_loaded']:,}")
           + cell(stat["pc_forks"], warn=True)
           + cell(ms(stat["pc_clone_us"]), warn=stat["pc_forks"] > 0)
           + cell(f"{stat['pc_cloned_max']:,}")
           + cell(f"{stat['pc_entries_max']:,}")
           + "</tr>")
    note = ("<span class='note'>costs are per-extend sums and accumulate across "
            "replay workers, so they are CPU time, not wall &middot; entries and "
            "entries cloned are snapshots inside one extend, so they are maxima "
            "&middot; a fork happens only when an admitted order modifies a "
            "program, so 0 is the normal case</span>")
    return ('<div class="dtl"><div class="dtlhead">program cache'
            + ("<span class='warnpill'>compiled</span>" if stat["pc_compiles"]
               else "")
            + ("<span class='warnpill'>forked</span>" if stat["pc_forks"] else "")
            + note + "</div>"
            f"<table><thead>{head}</thead><tbody>{row}</tbody></table></div>")


# ---------------------------------------------------- per-round comparison

# Our own data cannot name a winner: won_by_us=false only says someone else
# took it. The relay's round_chosen does name them, so that is the only source
# used -- no builder names are configured anywhere, and a builder added later
# appears on its own.
# Builder names are never configured. The relay's round_chosen names whoever
# actually won, so a builder we have never seen shows up correctly with no
# change here. Without a relay we can only report ours/not-ours, which is all
# won_by_us actually tells us -- and we say so rather than invent a name.
def unnamed(won, relay_on):
    """We could not name the winner. Say WHY -- an unconfigured relay and a
    round the relay never echoed a winner for are different problems, and
    labelling both the same sent one investigation down the wrong path."""
    why = "no relay configured" if not relay_on else "no winner echo from relay"
    return f'{"ours" if won else "not ours"} <span class="dim">({why})</span>'



def big(v):
    """Lamports and CU both run to millions; the table is unreadable raw."""
    if v is None:
        return "&mdash;"
    v = float(v)
    if abs(v) >= 1e6:
        return f"{v/1e6:.2f}M"
    if abs(v) >= 1e3:
        return f"{v/1e3:.1f}k"
    return f"{v:.0f}"


def extend_calls(stat):
    """Each individual extend of a round, behind a fold.

    A round runs eight to forty of these and a slot has eight rounds, so as
    flat timeline rows they would bury everything else in the tab. Folded, the
    aggregate row still reads as one step in the chain and the exact times are
    one click away.

    A sim-extend point is written AFTER the body finishes, so its timestamp is
    the extend's COMPLETION. Both ends are given: `started` backs the body
    duration out of it, which is the number to compare against the round's
    other events."""
    calls = stat.get("calls") or []
    if not calls:
        return ""
    rows = []
    prev_end = None
    for i, c in enumerate(calls):
        start = c["t"] - c["body"] * 1000
        gap = "" if prev_end is None else f"{(start - prev_end) / 1e6:,.2f}"
        prev_end = c["t"]
        bad = c["status"] != 1
        dropped = c["orders"] - c["applied"]
        rows.append(
            f'<tr{" class=xbad" if bad else ""}><td class="n m">{i}</td>'
            f'<td class="m">'
            f'{dt.datetime.fromtimestamp(start / 1e9, dt.UTC).strftime("%H:%M:%S.%f")[:-3]}</td>'
            f'<td class="m dim">'
            f'{dt.datetime.fromtimestamp(c["t"] / 1e9, dt.UTC).strftime("%H:%M:%S.%f")[:-3]}</td>'
            f'<td class="n m">{ms(c["body"])}</td>'
            f'<td class="n m dim">{gap}</td>'
            f'<td class="n m">{c["applied"]:,}/{c["orders"]:,}'
            + (f' <span class="dropn">-{dropped}</span>' if dropped > 0 else "")
            + "</td>"
            f'<td class="n m">{c["crit"]:,}</td>'
            f'<td class="m dim">{EXT_STATUS.get(c["status"], c["status"])}</td></tr>')
    return ('<details class="extcalls"><summary>'
            f'when each of the {len(calls)} ran</summary>'
            '<table><tr><th class=n>#</th><th>started</th><th>finished</th>'
            "<th class=n>body</th><th class=n>gap ms</th>"
            "<th class=n>applied</th><th class=n>crit path</th><th>status</th>"
            "</tr>" + "".join(rows) + "</table>"
            '<div class="extnote">A point is written after the body finishes, '
            "so <b>finished</b> is the recorded timestamp and <b>started</b> is "
            "it minus the body. <b>gap</b> is the idle time since the previous "
            "extend ended &mdash; the lane waiting, not working. Refused "
            "extends emit no datapoint at all, so a large gap may be a "
            "throttled call rather than an idle lane.</div></details>")


def timeline_html(slot, extends, commits, shreds, rounds, builder=None,
                  detail=True):
    """The whole causal chain for a slot, in order.

    It starts on the PARENT slot, because that is what actually gates us: a
    context cannot install until the parent's bank is frozen, so the parent's
    shreds arriving and its bank freezing are the events that decide when we
    can begin sequencing at all. Then our own rounds, then this slot's shreds
    arriving and its bank freezing underneath us -- note the auction normally
    finishes before its own slot is even fully shredded.

    ONE CLOCK ONLY. Every row is InfluxDB, pinned to our own host. Relay and
    ClickHouse timestamps are excluded on purpose -- separate clocks, observed
    11.5s apart, which would silently reorder the sequence."""
    ctx = (commits or {}).get("_context")
    parent = ctx["parent"] if ctx and ctx.get("parent") else slot - 1
    ev = []

    def shred_rows(which, tag, prefix):
        bucket = (shreds or {}).get(which) or {}
        for meas, label, note in (
                ("shred_insert_is_full", "slot complete",
                 "every shred in the blockstore"),
                ("bank_frozen", "bank frozen", "state final, replay done")):
            e = bucket.get(meas, {}).get(dep()["sim"])
            if not e:
                continue
            extra = (f'insert took {e["total_time_ms"]:,} ms'
                     + (f', {e["num_recovered"]:,} recovered'
                        if e.get("num_recovered") else "")
                     + (f', {e["num_repaired"]:,} repaired'
                        if e.get("num_repaired") else "")
                     if e.get("total_time_ms") is not None else "")
            ev.append((e["t"], f"{prefix}{label}", note, extra, tag))

    shred_rows(parent, "parent", f"parent {parent} &middot; ")
    if ctx:
        ev.append((ctx["t"], "context installed",
                   "the parent is frozen, so sequencing can begin",
                   f"built on parent {parent}", "start"))
    # Resolved before anything is placed: our offers are ClickHouse rows and
    # need the same shift onto the InfluxDB clock the builder events get.
    off, spread, anchors = builder_offset(builder, commits)
    for idx in sorted(k for k in (extends or {}) if isinstance(k, int)):
        e = extends[idx]
        span = max(0, (e["t_last"] - e["t_first"]) / 1e6)
        busy = 100.0 * e["body_sum"] / max(1, span * 1000)
        tip = html.escape(
            f"{e['n']} extends were ACCEPTED in round {idx}. "
            f"Total extend time {e['body_sum']/1000:.1f} ms is the sum of "
            f"those {e['n']} extend bodies -- it is NOT commit time and not "
            f"one call. Wall {span:.0f} ms is from the first extend starting "
            f"to the last one finishing, so wall minus total "
            f"({span - e['body_sum']/1000:.0f} ms) is time the mutation lane "
            f"sat idle inside this round. p50 {e['body_p50']/1000:.2f} ms and "
            f"max {e['body_max']/1000:.2f} ms are per single extend, not "
            f"totals. Refused extends emit no datapoint at all, so the true "
            f"offered load was higher than {e['n']}.", quote=True)
        ev.append((e["t_first"], f"round {idx} extends",
                   f'{e["n"]} extends &middot; {ms(e["body_sum"])} total extend '
                   f'time &middot; {span:.0f} ms wall ({busy:.0f}% busy)'
                   f'<span class="info" tabindex="0" data-tip="{tip}">i</span>',
                   f'per extend: p50 {ms(e["body_p50"])} &middot; max '
                   f'{ms(e["body_max"])} &middot; {e["applied"]:,} of '
                   f'{e["orders"]:,} orders applied',
                   "extsum"))
        if detail:
            prev_end = None
            for k, c in enumerate(e.get("calls") or []):
                start = c["t"] - c["body"] * 1000
                gap = ("" if prev_end is None
                       else f'idle {(start - prev_end) / 1e6:,.2f} ms before it')
                prev_end = c["t"]
                dropped = c["orders"] - c["applied"]
                status = EXT_STATUS.get(c["status"], c["status"])
                ev.append((
                    start, f"round {idx} &middot; extend {k}",
                    f'{ms(c["body"])} &middot; {c["applied"]:,}/{c["orders"]:,} '
                    "applied"
                    + (f' <span class="dropn">&minus;{dropped}</span>'
                       if dropped > 0 else "")
                    + ("" if c["status"] == 1
                       else f' <span class="bad">{status}</span>'),
                    " &middot; ".join(x for x in (
                        f'crit path {c["crit"]:,}' if c["crit"] else "",
                        f'{c["iwidth"]:,} start unblocked' if c["iwidth"] else "",
                        f'prefix now {c["prefix"]:,}' if c["prefix"] else "",
                        gap) if x),
                    "ext"))
    # Our offers. These are bifrost_miniblocks rows, so ClickHouse's clock --
    # the same shift the builder events get, and for the same reason.
    # Placed even when the offset could not be measured. They are ClickHouse
    # rows and the simulator's are InfluxDB, so unshifted their position
    # against an extend can be out by the clock difference -- measured as much
    # as 899 ms on one slot. Their position against EACH OTHER is exact either
    # way, since they all come off the same clock, and 190 offers hidden is a
    # worse answer than 190 offers with the caveat stated.
    offers_unshifted = detail and off is None
    # A relay-sourced deployment's rungs come from the relay, which is a third
    # clock. Bring them onto this builder's ClickHouse clock first, then the
    # shared shift below puts everything on the simulator's.
    rel_off, rel_spread, rel_pairs = (0, None, 0)
    if detail and dep().get("source") == "relay":
        measured, rel_spread, rel_pairs = relay_clock_offset(slot)
        rel_off = measured or 0
    if detail:
        for r in rounds or []:
            rungs = sorted(r["offers"], key=lambda o: o["ts"])
            prev = None
            for k, o in enumerate(rungs):
                try:
                    t = _rfc3339_ns(o["ts"][:26].replace(" ", "T"))
                except Exception:
                    continue
                if o.get("from_relay"):
                    t -= rel_off
                t += off or 0
                grew = "" if prev is None else f'+{o["orders"] - prev:,} orders'
                prev = o["orders"]
                ev.append((
                    t, f'round {r["round"]} &middot; offer {k}',
                    f'{o["orders"]:,} orders &middot; {sol(o["reward"])} SOL'
                    + (f' <span class="dim">{grew}</span>' if grew else ""),
                    " &middot; ".join(x for x in (
                        f'{o["exec_cost"]:,} CU' if o["exec_cost"] else "",
                        f'{o["bundles"]:,} bundles' if o["bundles"] > 0 else "",
                        html.escape(o["uuid"])) if x),
                    "offer" + (" unshifted" if offers_unshifted else "")))

    for idx in sorted(k for k in (commits or {}) if isinstance(k, int)):
        c = commits[idx]
        kind = COMMIT_KIND.get(c["kind"], "?")
        detail = (f'replay {c["replayed"]:,} orders' if kind == "replay"
                  else "promote, no replay" if kind == "promote"
                  else "winnerless, nothing applied")
        ev.append((c["t"], f"round {idx} commit",
                   f'{kind} &middot; {ms(c["body"])}', detail, kind))
    shred_rows(slot, "chain", "")

    # The builder's own events, on the shift resolved above.
    align = ""
    offwarn = ""
    relaynote = ""
    if rel_pairs and rel_off:
        relaynote = ('<span class="note">offers shifted '
                     f"{-rel_off/1e6:+,.0f} ms off the relay's clock onto this "
                     f"builder's, from {rel_pairs} miniblock uuids seen in "
                     f"both (spread {rel_spread:.2f} ms)</span>")
    elif rel_pairs:
        relaynote = ('<span class="warn"> &#9888; the relay and this builder '
                     f"disagree by {rel_spread:,.0f} ms across {rel_pairs} "
                     "uuids, too much to call one offset, so the offers are "
                     "left on the relay's clock</span>")
    solo_clock = not (dep().get("sims") or [])
    if solo_clock and off is None:
        # Nothing here came from InfluxDB, so every row is already on one
        # clock and no shift is needed or possible.
        off = 0
    if offers_unshifted:
        offwarn = ('<span class="warn"> &#9888; no round_committed pair for '
                   "this slot, so the ClickHouse-to-InfluxDB offset could not "
                   "be measured: our offers are placed on their own clock and "
                   "their position against the extends may be out by up to a "
                   "second. Against each other they are exact.</span>")
    if builder and builder.get("events"):
        if solo_clock:
            align = ('<span class="note">this builder runs no simulator we '
                     "read, so every row here is a builder event on one clock "
                     "&mdash; nothing to align</span>")
        elif off is None and spread is not None:
            # Measured, and the measurement disagreed with itself. Almost always
            # means two simulator hosts on different clocks were both matched.
            align = ('<span class="warn"> &#9888; builder events omitted: the '
                     f"{anchors} round_committed pairs disagree by "
                     f"{spread:,.1f} ms, over the {MAX_ALIGN_SPREAD_MS:.0f} ms "
                     "limit, so no single offset describes them. Check that "
                     "this deployment names one simulator host: two hosts with "
                     "different clocks both match a slot, because both replay "
                     "the same winner block.</span>")
        elif off is None:
            align = ('<span class="warn"> &#9888; builder events omitted: no '
                     "round_committed in both stores to align the clocks</span>")
        else:
            align = ('<span class="note">builder events shifted '
                     f"{off/1e6:+,.0f} ms onto the simulator's clock, measured "
                     f"from {anchors} round_committed pairs (spread "
                     f"{spread:.1f} ms)</span>")
        if solo_clock or off is not None:
            per_round = {}
            for e in builder["events"]:
                t = e["t"] + off
                if e["event"] == "progress":
                    if e["leader_state"] and e["leader_state"] != "Inactive":
                        ev.append((t, f'progress: {e["leader_state"]}',
                                   "the connector entered this state",
                                   html.escape(e["identity"] or ""), "bld"))
                elif e["event"] == "bank_ready":
                    ev.append((t, "bank_ready (builder)",
                               f'source {html.escape(e["source"] or "?")}'
                               + (" &mdash; real window" if e["source"] == "window"
                                  else " &mdash; synthetic" if e["source"] else ""),
                               f'parent {e["parent_slot"]}', "bld"))
                elif e["event"] == "round_winner":
                    ev.append((t, f'round {e["idx"]} winner announced',
                               "relay told us who took the round",
                               ("ours" if e["won_by_us"] == "true" else
                                html.escape(e["identity"] or "not ours")), "bld"))
                elif e["event"] == "promote_mismatch":
                    ev.append((t, f'round {e["idx"]} promote mismatch',
                               f'chosen {e["chosen_refs"]:,} refs vs expected '
                               f'{e["expected_refs"]:,}',
                               "our prefix was not the winner, so a replay "
                               "follows", "bld"))
                elif e["event"] == "dispatched":
                    per_round[e["idx"]] = per_round.get(e["idx"], 0) + 1
            for idx, n in sorted(per_round.items()):
                # A count of dispatches said how many rungs went out and never
                # when any of them did, which is the question the timeline is
                # for. First and last, and the span between them.
                times = [e["t"] for e in builder["events"]
                         if e["event"] == "dispatched" and e["idx"] == idx]
                first, last = min(times), max(times)
                ev.append((first + off, f"round {idx} dispatch",
                           f"first of {n:,} rung{'' if n == 1 else 's'} to the "
                           "relay",
                           ("one rung" if n == 1 else
                            f"last at +{(last - first) / 1e6:,.1f} ms, "
                            f"{n:,} in {(last - first) / 1e6:,.1f} ms"),
                           "bld"))

    # The replay chain: the relay announces a winner, we commit/replay it, then
    # the next round's first extend can run. Those three are already separate
    # rows; what was missing was the gaps between them, which is the part that
    # says how much of a round the replay actually costs us.
    winner_at = {}
    for e in (builder or {}).get("events", []):
        if e["event"] == "round_winner" and off is not None:
            winner_at[e["idx"]] = e["t"] + off
    annotated = []
    for t, label, what, detail, cls in ev:
        m = re.match(r"round (\d+) (commit|extends)$", label)
        if m:
            rnd, kind = int(m.group(1)), m.group(2)
            if kind == "commit" and rnd in winner_at:
                gap = (t - winner_at[rnd]) / 1e6
                detail += (f' &middot; <b>{gap:+,.1f} ms after round {rnd} '
                           f"winner announced</b>")
            elif kind == "extends" and rnd > 0 and (rnd - 1) in commits:
                prev = commits[rnd - 1]
                gap = (t - prev["t"]) / 1e6
                detail += (f' &middot; first extend {gap:+,.1f} ms after the '
                           f"round {rnd - 1} commit landed")
        annotated.append((t, label, what, detail, cls))
    ev = annotated

    if not ev:
        return ('<div class="panel"><div class="dtlhead">slot timeline</div>'
                '<div class="none">no InfluxDB events for this slot</div></div>')
    ev.sort(key=lambda x: x[0])
    t0 = ev[0][0]
    fine = sum(1 for e in ev if e[4] in ("ext", "offer"))
    total = max(1, ev[-1][0] - t0)
    rows = []
    for t, label, what, detail, cls in ev:
        off = (t - t0) / 1e6
        pct = 100.0 * (t - t0) / total
        rows.append(
            f'<tr class="tl-{cls}"><td class="n m">+{off:,.1f} ms</td>'
            f'<td class="m dim">{dt.datetime.fromtimestamp(t/1e9, dt.UTC).strftime("%H:%M:%S.%f")[:-3]}</td>'
            f'<td class="m"><b>{label}</b></td>'
            f'<td class="m">{what}</td>'
            f'<td class="m dim">{detail}</td>'
            f'<td class="bar"><span style="margin-left:{pct:.2f}%"></span></td></tr>')
    legend = "".join(
        f'<span class="lg"><i style="background:{colour}"></i>{text}</span>'
        for colour, text in (
            ("var(--text3)", "parent slot &mdash; the chain arriving before us"),
            ("var(--violet)", "builder &mdash; bifrost_events, clock-aligned"),
            ("var(--c0)", "context install &mdash; we can start sequencing"),
            ("var(--accent)", "our extends &mdash; one row per call"),
            ("var(--accent)", "an offer we sent to the relay"),
            ("var(--orange)", "commit: replay &mdash; we lost, their block re-executed"),
            ("var(--good)", "commit: promote &mdash; we won, pointer move"),
            ("var(--line2)", "commit: empty &mdash; winnerless round"),
            ("var(--accent)", "this slot on chain &mdash; complete, frozen")))
    base = dhref(f"win={window_of(slot)}&slot={slot}&tab=timeline")
    toggle = ('<span class="tlmode">'
              f'<a class="tlchip{"" if detail else " on"}" '
              f'href="{base}&tl=sum">summary</a>'
              f'<a class="tlchip{" on" if detail else ""}" href="{base}">'
              "every extend and offer"
              + (f" ({fine:,})" if detail else "") + "</a></span>")
    return ('<div class="panel"><div class="dtlhead">slot timeline'
            "<span class='note'>starts on the PARENT slot, because a context "
            "cannot install until the parent's bank is frozen &middot; "
            "InfluxDB only, pinned to our own host, so this is a single clock "
            "and the order is real &middot; relay and ClickHouse timestamps "
            "are excluded unless they can be ALIGNED &middot; extends are "
            "collapsed per round</span>" + align + relaynote + offwarn + "</div>"
            f'<div class="legend">{legend}</div>'
            + toggle
            + "<table><thead><tr><th class=n>offset</th><th>UTC</th><th>event</th>"
            "<th>what</th><th>detail</th><th></th></tr></thead>"
            f"<tbody>{''.join(rows)}</tbody></table></div>"
)


SEV_CLASS = {"warn": "sv-warn", "error": "sv-err", "fatal": "sv-fatal"}


def slot_check_dropped(slot, stamps):
    """Why the check stage refused orders in this slot, by reason.

    A different kind of record from the log lines beside it: these are
    bifrost_events rows, one per refused order, and they carry nums['slot'] on
    every row -- checked over twenty minutes, 129,660 of 129,660 -- so the
    attribution is exact rather than inferred from a time window.

    Grouped, because ungrouped it is thousands of rows saying one thing: a
    single slot produced 3,464 refusals for a stale blockhash alone."""
    if not stamps:
        return None
    lo, hi = _ch_window(stamps, minutes=2)
    try:
        _, rows = clickhouse(
            "SELECT event, reason, count() AS n, uniqExact(entity) AS orders "
            f"FROM bifrost_events WHERE ts >= '{lo}' AND ts <= '{hi}' "
            f"AND instance_id = '{dep()["instance"]}' "
            f"AND event = 'check_dropped' AND nums['slot'] = {int(slot)} "
            "GROUP BY event, reason ORDER BY n DESC")
    except Exception:
        return None
    return [{"event": r[0], "reason": r[1], "n": ch_int(r[2]),
             "orders": ch_int(r[3])} for r in rows]


def slot_false_positives(slot):
    """Orders our check stage refused that the winner's block then included.

    A refusal is a prediction: this order will not execute. The winner's block
    is the ground truth for the same base, so anything in both sets is a
    prediction we got wrong -- value we could have carried and did not.

    The comparison is deliberately SAME-SLOT. check_dropped stamps
    `resp.base_slot`, the base the simulator judged against, and the winner of
    that slot was built on that same base, so the two are asking one question.
    Widening it by a slot is not a stricter test but a different and wrong one:
    at base+1 four of slot 443079972's refusals do appear in the winner, and
    every one of them is legitimate -- the base advanced, and a blockhash or a
    balance that failed at base N can pass at N+1. Counting those as our error
    would invent false positives out of correct behaviour.

    Keys are the identifiers both sides already use: `entity` is a SigPrefix
    rendered base58 for a transaction (16 bytes, 22 chars) and a BundleId
    rendered hex for a bundle (32 bytes, 64 chars), which is exactly what the
    winner payload's refs decode to. Validated on slot 443079973: 626 of our
    own 639 prefixes appear in the winner's set, so the two key spaces do meet.

    Measured over 212 consecutive slots: zero. The check stage did not once
    refuse an order the winner then included. Zero is the healthy reading here
    and the panel says so rather than rendering an empty table."""
    refs = slot_winner_refs(slot)
    if not refs:
        return None
    keys = {}
    for idx, d in refs.items():
        for t in d["txs"]:
            keys.setdefault(b58encode(t), idx)
        for b in d.get("bundle_ids") or []:
            keys.setdefault(b.hex(), idx)
    if not keys:
        return None
    try:
        _, rows = clickhouse(
            "SELECT DISTINCT entity, entity_kind, reason FROM bifrost_events "
            f"WHERE nums['slot'] = {int(slot)} AND event = 'check_dropped' "
            f"AND instance_id = '{dep()['instance']}' AND entity != '' "
            "LIMIT 400000")
    except Exception:
        return None
    hits = {}
    for entity, kind, reason in rows:
        if entity in keys:
            h = hits.setdefault((reason, kind), {"reason": reason, "kind": kind,
                                                 "entities": []})
            h["entities"].append((entity, keys[entity]))
    return {"drops": len({r[0] for r in rows}), "winner": len(keys),
            "hits": sorted(hits.values(),
                           key=lambda h: -len(h["entities"]))}


def false_positives_html(fp):
    if fp is None:
        return ""
    total = sum(len(h["entities"]) for h in fp["hits"])
    if not total:
        return ('<div class="dropsec"><div class="dropsh">check false positives'
                ' &mdash; none</div><div class="none">none of the '
                f'{fp["drops"]:,} orders the check stage refused appear in the '
                f'winner\'s {fp["winner"]:,}. Every refusal in this slot held '
                "up against the block that actually landed.</div>"
                '<div class="anote">An order in both sets would be a refusal '
                "the winner proved wrong &mdash; value we could have carried. "
                "Compared on the same base slot, which is what "
                "<code>check_dropped</code> records and what the winner was "
                "built on.</div></div>")
    body = ""
    for h in fp["hits"]:
        ents = h["entities"]
        shown = ", ".join(html.escape(e) + f' <span class="dim">r{i}</span>'
                          for e, i in ents[:12])
        if len(ents) > 12:
            shown += f' <span class="dim">and {len(ents) - 12:,} more</span>'
        body += (f'<tr><td class=m>{html.escape(h["kind"])}</td>'
                 f'<td>{html.escape(h["reason"] or "(no reason given)")}</td>'
                 f'<td class="n m">{len(ents):,}</td>'
                 f'<td class="m dim">{shown}</td></tr>')
    return ('<div class="dropsec"><div class="dropsh">check false positives '
            f'&mdash; {total:,} of {fp["drops"]:,} refusals appear in the '
            "winner's block</div>"
            '<table class="atab"><tr><th>kind</th><th>reason</th>'
            "<th class=n>count</th><th>order</th></tr>" + body + "</table>"
            '<div class="anote">Orders our check stage refused that the '
            "winner's block then included, matched on the same base slot: the "
            "<code>SigPrefix</code> for a transaction, the "
            "<code>BundleId</code> for a bundle, against the refs decoded from "
            "the winner payload. <code>r0</code>, <code>r1</code> is the round "
            "whose winner carried it. Each of these is a refusal the block "
            "that landed proved wrong.</div></div>")


def check_dropped_html(rows):
    if rows is None:
        return ""
    if not rows:
        return ('<div class="dropsec"><div class="dropsh">check refusals</div>'
                '<div class="none">the check stage refused nothing in this '
                "slot</div></div>")
    total = sum(r["n"] for r in rows)
    body = "".join(
        f'<tr><td class=m>{html.escape(r["event"])}</td>'
        f'<td>{html.escape(r["reason"] or "(no reason given)")}</td>'
        f'<td class="n m">{r["n"]:,}</td>'
        f'<td class="n m dim">{r["orders"]:,}</td>'
        f'<td class="n m dim">{100.0 * r["n"] / total:.1f}%</td></tr>'
        for r in rows)
    return ('<div class="dropsec"><div class="dropsh">check refusals &mdash; '
            f'{total:,} across {len(rows)} reason'
            f'{"" if len(rows) == 1 else "s"}</div>'
            '<table class="atab"><tr><th>event</th><th>reason</th>'
            "<th class=n>count</th><th class=n>distinct orders</th>"
            "<th class=n>share</th></tr>" + body + "</table>"
            '<div class="anote">From <code>bifrost_events</code>, not the log '
            "stream: one row per order the check stage refused, carrying "
            "<code>nums['slot']</code> on every row, so these belong to this "
            "slot exactly rather than by falling inside its time window. "
            "Grouped by reason because ungrouped they are thousands of rows "
            "saying one thing. <b>distinct orders</b> differs from "
            "<b>count</b> when the same order was refused more than once."
            "</div></div>")


def logs_html(slot, logs, drops=None, fpos=None):
    """warn / error / fatal for this slot, in order.

    Runs of the same message are collapsed: one ALT failure repeated 171 times
    in a third of a second is one fact, and listing it 171 times buries the
    single line that actually explains the round."""
    if not logs or logs.get("unconfigured"):
        return ('<div class="panel"><div class="dtlhead">logs</div>'
                '<div class="none">ClickStack not configured &mdash; set '
                "OTEL_URL and OTEL_SERVICE</div>"
                + check_dropped_html(drops)
                + false_positives_html(fpos) + "</div>")
    if logs.get("nowindow"):
        return ('<div class="panel"><div class="dtlhead">logs</div>'
                '<div class="none">this slot has no miniblock rows, so there '
                "is no time window to search logs in &mdash; usually means the "
                "builder was down for it</div>"
                + check_dropped_html(drops)
                + false_positives_html(fpos) + "</div>")
    if logs.get("err"):
        return ('<div class="panel"><div class="dtlhead">logs</div>'
                f'<div class="err">{html.escape(logs["err"])}</div>'
                + check_dropped_html(drops)
                + false_positives_html(fpos) + "</div>")
    rows = logs.get("rows") or []
    if not rows:
        return ('<div class="panel"><div class="dtlhead">logs'
                "<span class='note'>warn, error and fatal only &mdash; the "
                "info-level status heartbeats are excluded</span></div>"
                '<div class="none">no warnings or errors for this slot</div>'
                + check_dropped_html(drops)
                + false_positives_html(fpos) + "</div>")

    # collapse consecutive identical messages at the same severity
    runs = []
    for r in rows:
        if runs and runs[-1]["body"] == r["body"] and runs[-1]["sev"] == r["sev"]:
            runs[-1]["n"] += 1
            runs[-1]["last"] = r["t"]
            runs[-1]["tagged"] = runs[-1]["tagged"] or r["tagged"]
        else:
            runs.append({"body": r["body"], "sev": r["sev"], "n": 1,
                         "first": r["t"], "last": r["t"], "idx": r["idx"],
                         "tagged": r["tagged"]})
    t0 = runs[0]["first"]
    counts = {}
    for r in rows:
        counts[r["sev"]] = counts.get(r["sev"], 0) + 1
    summary = " &middot; ".join(
        f'<span class="{SEV_CLASS.get(k, "")}">{v:,} {k}</span>'
        for k, v in sorted(counts.items(), key=lambda kv: -kv[1]))

    body = []
    for r in runs:
        span = (r["last"] - r["first"]) / 1e6
        body.append(
            f'<tr class="{SEV_CLASS.get(r["sev"], "")}">'
            f'<td class="n m">+{(r["first"] - t0) / 1e6:,.1f} ms</td>'
            f'<td class="m dim">{dt.datetime.fromtimestamp(r["first"]/1e9, dt.UTC).strftime("%H:%M:%S.%f")[:-3]}</td>'
            f'<td class="m sevcell">{html.escape(r["sev"])}</td>'
            f'<td class="m">{html.escape(r["body"])}</td>'
            f'<td class="n m">' + (f'&times;{r["n"]:,}' if r["n"] > 1 else "")
            + (f'<div class="basis">over {span:,.0f} ms</div>'
               if r["n"] > 1 and span >= 1 else "") + "</td>"
            f'<td class="m dim">'
            + (f'round {html.escape(r["idx"])}' if r["idx"] else "")
            + ("" if r["tagged"] else '<span class="basis">time-matched, not '
                                      "slot-tagged</span>")
            + "</td></tr>")
    return ('<div class="panel"><div class="dtlhead">logs'
            f'<span class="sevsum">{summary}</span>'
            "<span class='note'>warn, error and fatal only &mdash; info-level "
            "status heartbeats are excluded &middot; lines carrying "
            "LogAttributes['slot'] are matched on the slot exactly; the rest "
            "are matched by time window and marked &middot; repeats of the "
            "same message are collapsed</span></div>"
            "<table><thead><tr><th class=n>offset</th><th>UTC</th>"
            "<th>severity</th><th>message</th><th class=n>count</th>"
            "<th>where</th></tr></thead>"
            f"<tbody>{''.join(body)}</tbody></table>"
            + check_dropped_html(drops)
                + false_positives_html(fpos) + "</div>")


# Keyed by (deployment, slot) and guarded by _slot_lock, like the other
# per-slot caches. Its definition was deleted by an over-broad replace in
# ad5491a while all four uses stayed, so the comparison tab has been raising
# NameError ever since -- caught only because the tab reports the exception
# instead of failing the page.
_extra_cache = {}


def compare_extras(slot):
    """Bundle and non-vote inputs for the comparison tab only, so the rounds
    view never pays for the block fetch."""
    with _slot_lock:
        hit = _extra_cache.get((dkey(), slot))
    if hit is not None:
        return hit
    extras = {"theirs": slot_winner_refs(slot), "ours": slot_our_sigs(slot),
              "votes": slot_votes(slot)}
    with _slot_lock:
        if len(_extra_cache) > 32:
            _extra_cache.clear()
        _extra_cache[(dkey(), slot)] = extras
    return extras


# ---------------------------------------------------------------------------
# What the winner carried that we never offered.
#
# gbx_tip_accounts.txt, extracted from simulation-service/src/state.rs at
# b0f775b43a. Kept with their families because they are NOT interchangeable:
# only JITO funds the epoch TipDistributionAccount and so is validator income.
# TITAN is a landing route, GRAVITY is searcher revenue, BIFROST is unresolved.
# Summing them into one "tip" would overstate what the leader actually earns.
TIP_ACCOUNTS = {}
for _fam, _keys in (
    ("jito", """96gYZGLnJYVFmbjzopPSU6QiEV5fGqZNyN9nmNhvrZU5
        HFqU5x63VTqvQss8hp11i4wVV8bD44PvwucfZ2bU7gRe
        Cw8CFyM9FkoMi7K7Crf6HNQqf4uEMzpKw6QNghXLvLkY
        ADaUMid9yfUytqMBgopwjb2DTLSokTSzL1zt6iGPaS49
        DfXygSm4jCyNCybVYYK6DwvWqjKee8pbDmJGcLWNDXjh
        ADuUkR4vqLUMWXxW9gh6D6L8pMSawimctcNZ5pGwDcEt
        DttWaMuVvTiduZRnguLF7jNxTgiMBZ1hyAumKUiL2KRL
        3AVi9Tg9Uo68tJfuvoKvqKNWKkC5wPdSSdeBnizKZ6jT"""),
    ("bifrost", """BifrU9xXTEebSVftkHTSLyLztJR4yJyHF3kaZ8aEAytZ
        BiFr9udkWn26s4RLjMZ2iwugibPzRV6ZrXYsHFfHxByJ
        BifrnpS6g6NUHWcwvTtLMV1D2rKPy28c3JuKdTf2ttEa
        BifrDg5pq1Jfh3MiGA2YxmvmkpCL1PR4CMCgdaAERaqo
        BifRXtNG6F5QN1sYDgKTgChd2dPc8okKVbUyp1pyi6cy
        BifrXhZTj6iwBRVxtcanqf83zZiTDr9QCBoZ2nP6jC2T
        BiFrewNddv4Ai4kDcDYUWfpZ5qxAfHUZvCDRLL3LsoTo
        BifrDVX2ZZS3E5uFoqgc22zsdwY6LwrSjverK7xmqetw"""),
    ("titan", """xk95T6h7nFSRZepEf6JGdv9BCvZLER6dDGXg2KmJ1t1
        AEg8jYwFpEYXaVd3jMpxPu8V1HXvSvmZr9ms8wm4ub1a
        HiLntniupDE3Y18j8BtoMtE6MxQdXRfJw3xYCKfBt3t5
        8bXKHaeUzcYGr8ag8WJVdg2Etiy8vw3TCcb5f3dQ4xaq
        HtmPJ2k1SzFzLE6Zdu7RXqGxgDPKx2C5Hkdu189B7TXe
        5yjjgHRL8q4uuWXsg3CAvBJdLQ3NUDwJK17EjHHeCorX
        DDceWhu2X1x38FWGzjPXnNGnKqJwPYHqTX4Xr2gd6xbW
        2bERRYFDaZfMNN4TwiFLgm5wntZ457YnmpRBrpSUw9Aj"""),
    ("gravity", """GbXQ8tZm8rWVXWUDocxLJmFEtjokJiQn9zhQ2yQVjrVb
        GBxHhTkLWf9BRL7ReFCdLFZkUhateUEpNy2DzTWxoyA3
        GBXwaPHGboRDoBpvmMyafLXSUFKFfs4NHowjFUpVHTua
        GBXhAshXxEcurAe8zJ1J2QFs91sGjeKSXAHNq7g5L3XF
        GBXyRjuAC9LEb5pW9BavGf72tbUuY4SUGNqjBv71dG5M
        GBXLVmTuhyAtdSreFKYHaZhXM5izwKF9oqfqGbNUw2Ez
        GBXnrHXZENJZrpCHjSX177XR78e9Pmjmawp2ZukiJcv6
        GbXyGGt39MyX5yrUEYWpELsp69uoyo3zF8xZyZj3MwCX""")):
    for _k in _keys.split():
        TIP_ACCOUNTS[_k] = _fam

COMPUTE_BUDGET = b58decode("ComputeBudget111111111111111111111111111111")
SYSTEM_PROGRAM = b"\0" * 32
LAMPORTS_PER_SIG = 5000
DEFAULT_CU_PER_IX = 200_000
MAX_TX_CU = 1_400_000
# How many orders one slot may ask the relayer about. A slot's winner can hold
# 1,500 refs across its rounds and the query names every one of them.
MISSING_LOOKUP_CAP = 4000
# The one winner_order_refused outcome that explains nothing: see the
# comment where it is filtered.
REPLAY_SELF_COLLISION = "ALREADY_PROCESSED"


def _cu16(b, pos):
    """Solana's compact-u16: seven bits a byte, high bit continues."""
    value = 0
    for shift in (0, 7, 14):
        if pos[0] >= len(b):
            raise ValueError("truncated compact-u16")
        byte = b[pos[0]]
        pos[0] += 1
        value |= (byte & 0x7F) << shift
        if not byte & 0x80:
            return value
    raise ValueError("compact-u16 too long")


def tx_costs(raw):
    """What a transaction declares it will pay and spend, from its own bytes.

    Nothing here is telemetry, so nothing here needs a clock or a join: the
    signature count fixes the base fee, the ComputeBudget instructions fix the
    limit and the unit price, and a SystemProgram transfer to a known tip
    account is a tip. That is deliberate -- these orders were never executed
    by us, so there is no actual cost to read anywhere. These are the numbers
    the auction had in front of it when it passed.

    Two honest limits. A transaction that sets no limit is charged the runtime
    default of 200k per instruction, capped at 1.4M, and is marked implied
    rather than declared. And a tip paid to an address loaded from an address
    lookup table cannot be seen here: only the static keys travel in the
    message, so such a tip reads as zero rather than as a wrong number.

    Raises rather than guesses -- a half-parsed transaction yields a plausible
    wrong figure, which is worse than a gap."""
    pos = [0]
    nsig = _cu16(raw, pos)
    pos[0] += nsig * 64
    if pos[0] >= len(raw):
        raise ValueError("no message")
    if raw[pos[0]] & 0x80:              # versioned (v0); step over the marker
        pos[0] += 1
    req = raw[pos[0]]
    pos[0] += 3                         # required, ro-signed, ro-unsigned
    nkeys = _cu16(raw, pos)
    keys = []
    for _ in range(nkeys):
        keys.append(raw[pos[0]:pos[0] + 32])
        pos[0] += 32
    pos[0] += 32                        # recent blockhash
    nix = _cu16(raw, pos)

    cu_limit = cu_price = None
    tips = {}
    for _ in range(nix):
        prog = raw[pos[0]]
        pos[0] += 1
        naccts = _cu16(raw, pos)
        accts = raw[pos[0]:pos[0] + naccts]
        pos[0] += naccts
        dlen = _cu16(raw, pos)
        data = raw[pos[0]:pos[0] + dlen]
        pos[0] += dlen
        if prog >= len(keys):
            continue
        pid = keys[prog]
        if pid == COMPUTE_BUDGET and dlen >= 5 and data[0] == 2:
            cu_limit = int.from_bytes(data[1:5], "little")
        elif pid == COMPUTE_BUDGET and dlen >= 9 and data[0] == 3:
            cu_price = int.from_bytes(data[1:9], "little")
        elif (pid == SYSTEM_PROGRAM and dlen >= 12 and len(accts) >= 2
              and int.from_bytes(data[0:4], "little") == 2):
            dest = accts[1]
            if dest < len(keys):
                fam = TIP_ACCOUNTS.get(b58encode(keys[dest]))
                if fam:
                    tips[fam] = tips.get(fam, 0) + int.from_bytes(
                        data[4:12], "little")

    declared = (cu_limit if cu_limit is not None
                else min(DEFAULT_CU_PER_IX * nix, MAX_TX_CU))
    return {"base": LAMPORTS_PER_SIG * max(req, 1),
            "prio": (declared * cu_price) // 1_000_000 if cu_price else 0,
            "tips": tips, "cu": declared, "cu_declared": cu_limit is not None,
            "cu_price": cu_price or 0, "sigs": max(req, 1)}


def relayer(query):
    """The relay's own packet log — a fourth store, and not the relay Grafana.

    It records what arrived at Astralane's relay and when, which is the only
    place an order we never offered can be looked up at all: our own telemetry
    has nothing to say about a transaction we did not carry."""
    url = os.environ.get("RELAYER_URL", "")
    if not url:
        raise RuntimeError("RELAYER_URL is not set")
    qs = urllib.parse.urlencode(
        {"database": os.environ.get("RELAYER_DB", "relayer"),
         "default_format": "TabSeparated"})
    req = urllib.request.Request(url.rstrip("/") + "/?" + qs,
                                 data=query.encode(), headers={
                                     "X-ClickHouse-User": os.environ.get("RELAYER_USER", ""),
                                     "X-ClickHouse-Key": os.environ.get("RELAYER_PASS", "")})
    with urllib.request.urlopen(req, timeout=180) as resp:
        body = resp.read().decode("utf-8", "replace")
    return [[_tsv(c) for c in line.split("\t")]
            for line in body.splitlines() if line]


_missing_cache = {}


def slot_missing(slot):
    """Per round, the winner's orders that our best offer did not contain.

    "Best offer" is the highest-reward miniblock we sent that round, not the
    last: the ladder can step down when a late order displaces others, so the
    final rung is not always the strongest thing we said.

    The difference is taken on identity, not on count -- the SigPrefix for a
    transaction, the BundleId for a bundle, which is what both sides store.
    Order is the winner's own: order_refs is their execution order, so a row's
    position is where in their block it sat.

    Each row is then asked three questions from three stores. Did our check
    stage refuse it, and why (bifrost_events, same slot). When did it reach
    the relay (relayer.validator_packet_events, or validator_bundle_events for
    a bundle). What did it declare it would pay and spend (decoded from the
    transaction bytes the relay kept).

    The relay only sees what came through Astralane. Measured on slot
    444530195: 368 of the winner's 1,097 transactions, so about a third. The
    rest reached the leader by some other route and simply are not in this
    store -- their cost columns read as a dash, which is "not recorded here",
    not zero."""
    key = (dkey(), slot)
    with _slot_lock:
        hit = _missing_cache.get(key)
    if hit is not None:
        return hit
    out = _slot_missing_uncached(slot)
    with _slot_lock:
        if len(_missing_cache) > 16:
            _missing_cache.clear()
        _missing_cache[key] = out
    return out


def _slot_missing_uncached(slot):
    theirs = slot_winner_refs(slot)
    if not theirs:
        return {"rounds": [], "note": "no decodable winner payload for this slot"}

    # our best rung per round, by reward rather than by recency
    ours = {}
    best = {}
    try:
        _, rows = clickhouse(
            "SELECT index_in_slot,"
            " arrayStringConcat(argMax(sig_prefixes, reward), ',') AS pfx,"
            " arrayStringConcat(argMax(bundle_ids, reward), ',') AS bids,"
            " max(reward) AS best, count() AS rungs"
            f" FROM bifrost_miniblocks WHERE slot = {int(slot)}"
            f" AND kind = 'selected' AND local_builder_id = '{dep()['builder']}'"
            " GROUP BY index_in_slot")
        for idx, pfx, bids, rew, rungs in rows:
            i = ch_int(idx)
            ours[i] = ({x for x in pfx.split(",") if x}
                       | {x for x in bids.split(",") if x})
            best[i] = {"reward": ch_int(rew), "rungs": ch_int(rungs),
                       "orders": len([x for x in pfx.split(",") if x])
                       + len([x for x in bids.split(",") if x])}
    except Exception:
        pass

    rounds = []
    lookup_tx, lookup_bundle = set(), set()
    for idx in sorted(theirs):
        d = theirs[idx]
        mine = ours.get(idx, set())
        items = []
        seq = 0
        for raw in d["txs"]:
            seq += 1
            k = b58encode(raw)
            if k not in mine:
                items.append({"pos": seq, "kind": "tx", "id": k})
                lookup_tx.add(k)
        for raw in (d.get("bundle_ids") or []):
            seq += 1
            k = raw.hex()
            if k not in mine:
                items.append({"pos": seq, "kind": "bundle", "id": k})
                lookup_bundle.add(k)
        rounds.append({"round": idx, "items": items,
                       "winner_orders": len(d["txs"]) + len(d.get("bundle_ids") or []),
                       "ours": best.get(idx)})

    drops = {}
    try:
        _, rows = clickhouse(
            "SELECT DISTINCT entity, stage, event, reason FROM bifrost_events "
            f"WHERE nums['slot'] = {int(slot)} AND event = 'check_dropped' "
            f"AND instance_id = '{dep()['instance']}' AND entity != '' "
            "LIMIT 400000")
        for entity, stage, event, reason in rows:
            drops.setdefault(entity, []).append(
                {"stage": stage, "event": event, "text": reason})
    except Exception:
        pass

    # Our own telemetry knows every one of these, unlike the relay: the
    # chain-watch emits `executed` for each order in the block that landed,
    # and `winner_order_refused` whenever the winner asked us to commit one
    # and our simulator would not. That second event is the informative one --
    # it is the difference between "we never had it" and "we had it and said
    # no", and its detail sits in attrs, not in the reason column.
    mine = {}
    try:
        _, rows = clickhouse(
            "SELECT entity, event, attrs['outcome'] AS outcome,"
            " attrs['error'] AS error, nums['cu'] AS cu, reason, stage"
            f" FROM bifrost_events WHERE nums['slot'] = {int(slot)}"
            f" AND instance_id = '{dep()['instance']}' AND entity != ''"
            " AND event IN ('executed', 'winner_order_refused') LIMIT 400000")
        for entity, event, outcome, error, cu, reason, stage in rows:
            rec = mine.setdefault(entity, {})
            if event == "executed":
                rec["exec_cu"] = ch_int(cu)
                rec["exec_outcome"] = reason
            elif outcome == REPLAY_SELF_COLLISION:
                # Not a reason this order went unoffered, and not evidence of
                # anything lost. It is our replay of the winner's block meeting
                # that same block's own work already in the bank: on slot
                # 445016093 round 0, 39 of the orders refused this way landed
                # in the very miniblock uuid being replayed, 41 ms earlier.
                # It is also causally downstream -- measured after the auction
                # closed, so it cannot explain a decision taken before it.
                # Counted so the page can say it was set aside, never shown as
                # a cause.
                rec["self_collision"] = True
            else:
                rec["refused"] = outcome or "refused"
                rec["refused_why"] = {"stage": stage, "event": event,
                                      "text": error}
    except Exception:
        pass

    seen = _relayer_lookup(slot, lookup_tx, lookup_bundle)
    for r in rounds:
        for it in r["items"]:
            it["reasons"] = drops.get(it["id"]) or []
            it["dropped"] = bool(it["reasons"])
            it.update(mine.get(it["id"]) or {})
            it.update(seen.get(it["id"]) or {})
    return {"rounds": rounds, "note": "",
            "self_collisions": sum(1 for r in rounds for i in r["items"]
                                   if i.get("self_collision")),
            "looked_up": len(lookup_tx) + len(lookup_bundle),
            "found": len(seen)}


def _relayer_lookup(slot, prefixes, bundles):
    """Arrival and declared cost for the orders we are asking about."""
    out = {}
    if not (os.environ.get("RELAYER_URL") and (prefixes or bundles)):
        return out
    pfx = sorted(prefixes)[:MISSING_LOOKUP_CAP]
    bids = sorted(bundles)[:MISSING_LOOKUP_CAP]
    if pfx:
        quoted = ",".join(
            "'" + p + "'" for p in pfx if re.fullmatch(r"[1-9A-HJ-NP-Za-km-z]{1,44}", p))
        try:
            rows = relayer(
                "SELECT base58Encode(substring(base58Decode(signature),1,16)) AS k,"
                " min(toUInt64(recv_ts)) AS recv, any(approx_slot) AS aslot,"
                " argMin(tx_body, recv_ts) AS body, count() AS n"
                " FROM relayer.validator_packet_events"
                f" WHERE approx_slot BETWEEN {int(slot) - 40} AND {int(slot) + 4}"
                "   AND signature IS NOT NULL AND tx_body IS NOT NULL"
                f"   AND k IN ({quoted}) GROUP BY k")
            for k, recv, aslot, body, n in rows:
                rec = {"recv_ms": ch_int(recv), "approx_slot": ch_int(aslot),
                       "seen": ch_int(n)}
                try:
                    rec.update(tx_costs(base64.b64decode(body)))
                except Exception:
                    rec["parse_err"] = True
                out[k] = rec
        except Exception:
            pass
    if bids:
        quoted = ",".join("'" + b + "'" for b in bids
                          if re.fullmatch(r"[0-9a-f]{64}", b))
        if quoted:
            try:
                rows = relayer(
                    "SELECT bundle_uuid AS k, toUInt64(min(recv_ts)) * 1000 AS recv,"
                    " any(approx_slot) AS aslot, any(num_transactions) AS ntx,"
                    " arrayStringConcat(any(signatures), ',') AS sigs,"
                    " count() AS n FROM relayer.validator_bundle_events"
                    f" WHERE bundle_uuid IN ({quoted}) GROUP BY k")
                for k, recv, aslot, ntx, sigs, n in rows:
                    out[k] = {"recv_ms": ch_int(recv), "approx_slot": ch_int(aslot),
                              "txs": ch_int(ntx), "seen": ch_int(n),
                              "sigs": [x for x in sigs.split(",") if x]}
            except Exception:
                pass
    return out


ID_PREFIX = 16
# Only shorten what shortening actually buys room for. A transaction here
# is a 22-character SigPrefix: cutting it to 16 saves six characters and
# spends them again on an ellipsis and a control, so the row gets wider,
# not narrower. A 64-character BundleId is what was crushing the columns.
ID_SHORTEN_OVER = 28


def _order_cell(it):
    """The order id, short enough to leave room for the columns that matter.

    A signature is 88 characters and a BundleId 64, which crowded every other
    column off the row. Shown as a 16-character prefix, but never only that:
    the copy button carries the whole value, and expanding reveals it in full.
    Nothing here is a truncated identifier you could accidentally paste into a
    query -- 16 characters would not be unique and is not meant to be compared,
    it is meant to be recognised.

    A BundleId is a hash and says nothing about what is inside it, while the
    bundle is the unit the auction accepted or refused, so for a bundle the
    same expansion also lists the transactions that went down with it."""
    full = it["id"]
    sigs = it.get("sigs") or []
    long_id = len(full) > ID_SHORTEN_OVER
    shown = full[:ID_PREFIX] if long_id else full
    cell = (f'<td class="m ord"><span class="hascp">'
            f'<code>{html.escape(shown)}</code>'
            + ('<span class="ell">&hellip;</span>' if long_id else "")
            + f"{copy_btn(full)}</span>")
    detail = (f'<div class="idfull"><code>{html.escape(full)}</code></div>'
              if long_id else "")
    if it["kind"] == "bundle" and sigs:
        plural = "" if len(sigs) == 1 else "s"
        detail += (f'<div class="idlab">{len(sigs)} transaction{plural} in this '
                   "bundle</div><ol class=\"bsiglist\">"
                   + "".join(f'<li class="hascp"><code>{html.escape(x)}</code>'
                             f"{copy_btn(x)}</li>" for x in sigs)
                   + "</ol>")
    elif it["kind"] == "bundle" and it.get("txs"):
        plural = "" if it["txs"] == 1 else "s"
        detail += (f'<div class="idlab">{it["txs"]} transaction{plural}, which '
                   "the relay did not record</div>")
    if detail:
        cell += (f'<details class="idexp"><summary>expand</summary>'
                 f'{detail}</details>')
    return cell + "</td>"


def _tip_total(tips):
    return sum((tips or {}).values())


def missing_html(slot, data):
    """One row per winner order our best offer of that round did not hold."""
    if data is None:
        return ('<div class="panel"><div class="dtlhead">missing txns'
                "</div><div class=none>nothing to compare</div></div>")
    if data.get("note"):
        return ('<div class="panel"><div class="dtlhead">missing txns'
                f'</div><div class=none>{html.escape(data["note"])}</div></div>')
    rounds = data.get("rounds") or []
    total = sum(len(r["items"]) for r in rounds)
    have_relayer = bool(os.environ.get("RELAYER_URL"))
    body = []
    for r in rounds:
        mine = r.get("ours")
        head = (f'<div class="msh">round {r["round"]}'
                f'<span class="dim">{len(r["items"]):,} of '
                f'{r["winner_orders"]:,} winner orders were not in our best '
                "offer</span>")
        if mine:
            head += (f'<span class="dim">our best rung: {mine["orders"]:,} '
                     f'orders, {sol(mine["reward"])} SOL, of {mine["rungs"]:,} '
                     "sent</span>")
        else:
            head += '<span class="warn">we offered nothing this round</span>'
        head += "</div>"
        if not r["items"]:
            body.append(f'<div class="mssec">{head}<div class="none">our best '
                        "offer held every order the winner used</div></div>")
            continue
        rows = []
        for it in r["items"]:
            tips = it.get("tips") or {}
            jito = tips.get("jito", 0)
            other = _tip_total(tips) - jito
            known = "cu" in it
            if known:
                total_lam = it["base"] + it["prio"] + _tip_total(tips)
                rew = (f'<td class="n m">{sol(total_lam)}</td>'
                       f'<td class="n m dim">{it["base"]:,}</td>'
                       f'<td class="n m dim">{it["prio"]:,}</td>'
                       f'<td class="n m">{jito:,}</td>'
                       + (f'<td class="n m dim" title="'
                          + html.escape(", ".join(f"{k} {v:,}" for k, v in tips.items()
                                                  if k != "jito"), quote=True)
                          + f'">{other:,}</td>' if other else
                          '<td class="n m dim">&mdash;</td>'))
                cu = (f'<td class="n m">{it["cu"]:,}</td>'
                      if it.get("cu_declared") else
                      f'<td class="n m dim" title="no ComputeBudget limit set; '
                      f'the runtime default applies">{it["cu"]:,}*</td>')
                cu += f'<td class="n m dim">{it.get("cu_price", 0):,}</td>'
            else:
                rew = '<td class="n m dim" colspan=5>&mdash;</td>'
                cu = '<td class="n m dim" colspan=2>&mdash;</td>'
            ecu = it.get("exec_cu")
            cu += (f'<td class="n m">{ecu:,}</td>' if ecu
                   else '<td class="n m dim">&mdash;</td>')
            recv = it.get("recv_ms")
            arrival = (f'<td class="m dim">'
                       f'{dt.datetime.fromtimestamp(recv / 1000, dt.UTC).strftime("%H:%M:%S.%f")[:-3]}'
                       "</td>") if recv else '<td class="m dim">&mdash;</td>'
            aslot = it.get("approx_slot")
            aslot_td = (f'<td class="n m dim">{copy_val(aslot)}</td>' if aslot
                        else '<td class="n m dim">&mdash;</td>')
            flag = ('<td class="m bad">yes</td>' if it["dropped"]
                    else '<td class="m dim">no</td>')
            refused = it.get("refused")
            ref_td = (f'<td class="m bad">{html.escape(refused)}</td>' if refused
                      else '<td class="m dim">&mdash;</td>')
            why_bits = [x for x in it["reasons"] if x.get("text")]
            if it.get("refused_why", {}).get("text"):
                why_bits.append(it["refused_why"])
            seen_why = {}
            for x in why_bits:
                seen_why.setdefault((x["stage"], x["event"], x["text"]), x)
            why = (('<td class="m">'
                    + " ".join(
                        f'<span class="evsrc">{html.escape(x["stage"])}'
                        f'&middot;{html.escape(x["event"])}</span> '
                        f'{html.escape(x["text"])}' for x in seen_why.values())
                    + "</td>") if seen_why
                   else '<td class="m dim">&mdash;</td>')
            kind = it["kind"]
            if kind == "bundle" and it.get("txs"):
                kind += f'<span class="dim"> &times;{it["txs"]}</span>'
            rows.append(
                f'<tr><td class="n m dim">{it["pos"]}</td>'
                f'<td class="m">{kind}</td>'
                + _order_cell(it)
                + rew + cu + aslot_td + arrival + flag + ref_td + why
                + "</tr>")
        body.append(
            f'<div class="mssec">{head}<table class="atab mstab">'
            "<tr><th class=n>#</th><th>kind</th><th>order</th>"
            "<th class=n>reward</th><th class=n>base</th><th class=n>prio</th>"
            "<th class=n>jito tip</th><th class=n>other tip</th>"
            '<th class=n title="compute units the transaction asked for via ComputeBudget; * means it set none, so the runtime default applies">declared CU</th>'
            '<th class=n title="the priority-fee bid, in micro-lamports per compute unit. prio = declared CU x this / 1,000,000">prio price</th>'
            '<th class=n title="compute units the chain actually charged, from our own executed event">charged CU</th>'
            "<th class=n>approx slot</th><th>reached relay</th>"
            '<th title="our check stage refused it before the auction ever saw it">check dropped</th>'
            '<th title="the winner asked us to commit this order and our simulator refused">refused at commit</th><th>reason</th></tr>'
            + "".join(rows) + "</table></div>")

    found = data.get("found", 0)
    asked = data.get("looked_up", 0)
    cov = (f"{found:,} of {asked:,} ({100.0 * found / asked:.0f}%)"
           if asked else "none")
    sup = data.get("self_collisions") or 0
    supline = (
        f" <b>{sup:,}</b> row{'' if sup == 1 else 's'} here also carried a"
        " replay-time <code>ALREADY_PROCESSED</code> refusal, which is"
        " deliberately not shown as a reason: that is our replay of the"
        " winner's block meeting that same block's own work already in the"
        " bank, and it is measured after the auction closed, so it cannot"
        " explain why the order went unoffered. Nothing was lost to it --"
        " those orders are in the winner's block." if sup else "")
    note = (
        '<div class="anote">Each row is an order the winner\'s block carried '
        "that our highest-reward offer of that round did not, matched on the "
        "<code>SigPrefix</code> for a transaction and the <code>BundleId</code>"
        " for a bundle. <b>#</b> is its position in the winner's execution "
        "order. <b>reward</b>, <b>CU</b> and the fee split are decoded from "
        "the transaction's own bytes -- what it declared it would pay, which "
        "is what the auction judged; these orders were never executed by us, "
        "so no actual cost exists to read. A CU marked <code>*</code> set no "
        "ComputeBudget limit and gets the runtime default. <b>dropped</b> is "
        "our own check stage refusing it before the auction, which is "
        "rare. <b>refused at commit</b> is the informative one: the "
        "winner asked us to commit this order and our simulator would "
        "not, and it separates an order we never had from one we had "
        "and said no to. <b>charged CU</b> is what the chain actually "
        "billed, from our own <code>executed</code> record, which "
        "covers every row here -- unlike the declared columns, which "
        "need the transaction bytes."
        f" Arrival and cost come from the relay's packet log, which had {cov}"
        " of these orders: it records only what came through Astralane, so a "
        "dash means not recorded there rather than zero. A tip paid to an "
        "address loaded from a lookup table is invisible in the message and "
        "reads as zero." + supline + "</div>")
    if not have_relayer:
        note = ('<div class="anote warn">RELAYER_URL is not set, so no arrival '
                "or declared-cost columns can be filled.</div>") + note
    return ('<div class="panel"><div class="dtlhead">missing txns'
            f'<span class="note">{total:,} across {len(rounds)} round'
            f'{"" if len(rounds) == 1 else "s"}</span></div>'
            + "".join(body) + note + "</div>")


def compare_html(slot, rounds, extends, commits, relay_rounds=None,
                 relay_err=None, extras=None, shreds=None):
    """Round-by-round: what won, what we offered, and what the lane spent.

    THEIR side comes from the relay when we have it, because the relay sees
    every builder and names the winner, while our own data only knows
    "won_by_us: false". Which of their numbers is shown depends on the result:

      they won   -> their round_chosen block, i.e. what was actually accepted
      we won     -> their best `submitted` offer, i.e. what they bid and lost

    Falling back to the bifrost_miniblocks winner row when the relay has
    nothing keeps slots off that relay (a different connector) readable.

    OUR offer is the FINAL cumulative offer, not a sum of the selected rows:
    those rows are cumulative prefixes, so summing double-counts. Verified on
    rounds we won, where the winner row IS our composition -- winner.order_count
    equals max of selected (128=128, 208=208, 360=360), never the sum.

    extends and commit are OURS only; there is no equivalent for them, so
    those cells read as a dash on their side by construction."""
    if not rounds:
        return '<div class="empty">no rounds for this slot</div>'
    relay_rounds = relay_rounds or {}
    extras = extras or {}
    their_refs = extras.get("theirs") or {}
    our_sigs = extras.get("ours") or {}
    votes = extras.get("votes")

    def nonvote(prefixes):
        """Counted only over transactions found in this slot's block; anything
        that did not land cannot be classified, so it is reported separately
        rather than silently counted as non-vote."""
        if votes is None:
            return None, 0
        seen = [votes[p] for p in prefixes if p in votes]
        return sum(1 for v in seen if not v), len(prefixes) - len(seen)

    # context install -> this slot's bank frozen: the window every round of
    # this slot had to fit inside. Only meaningful on round 0, where there is
    # no commit to report.
    # What this slot was built ON, and how much room it had. The parent gates
    # everything: no context installs until its bank is frozen.
    ctx = (commits or {}).get("_context")
    parent = (ctx or {}).get("parent") or (slot - 1)
    pbucket = (shreds or {}).get(parent) or {}
    at = lambda meas: ((pbucket.get(meas) or {}).get(dep()["sim"]) or {}).get("t")
    p_full, p_froze = at("shred_insert_is_full"), at("bank_frozen")
    clock = lambda t: (dt.datetime.fromtimestamp(t / 1e9, dt.UTC)
                       .strftime("%H:%M:%S.%f")[:-3] if t else "&mdash;")
    facts = [("parent slot", f"{parent}"),
             ("parent slot complete", clock(p_full)),
             ("parent bank frozen", clock(p_froze))]
    if ctx:
        facts.append(("context installed", clock(ctx["t"])))
        if p_froze:
            facts.append(("parent froze &rarr; context",
                          ms(int((ctx["t"] - p_froze) / 1000))))
    parent_strip = ('<div class="pfacts">'
                    + "".join(f'<span class="pf"><b>{k}</b>{v}</span>'
                              for k, v in facts)
                    + "</div>")
    ready_window = None

    body = []
    for r in rounds:
        w = r["winner"]
        offers = r["offers"]
        ours_reward = max((o["reward"] for o in offers), default=None)
        ours_orders = max((o["orders"] for o in offers), default=None)
        ours_cu = max((o["exec_cost"] for o in offers), default=None)
        we_won = bool(w and w["won"])
        rl = relay_rounds.get(r["round"])

        # who they are, and which of their numbers applies
        if rl and rl["win_builder"] and not we_won:
            them_name, basis = rl["win_builder"], "won"
            their_reward, their_cu = rl["win_reward"], rl["win_cu"]
            their_orders = rl["win_orders"]
        elif rl and rl["opp_builder"]:
            them_name, basis = rl["opp_builder"], "best offer"
            their_reward, their_cu = rl["opp_reward"], rl["opp_cu"]
            their_orders = rl["opp_orders"]
        elif w and not we_won:
            them_name, basis = (rl or {}).get("win_builder"), "winner row"
            their_reward, their_cu = w["reward"], w["exec_cost"]
            their_orders = w["orders"]
        else:
            them_name, basis = None, ""
            their_reward = their_cu = their_orders = None

        # prefer the relay's actual builder id over our generic label
        relay_winner = (rl or {}).get("win_builder")
        winner = (html.escape(relay_winner) if relay_winner
                  else unnamed(we_won, bool(RELAY_URL and RELAY_DS_UID))
                  if w else "&mdash;")
        if their_reward and ours_reward is not None and their_reward > 0:
            pct = 100.0 * (ours_reward - their_reward) / their_reward
            margin = (f'<span class="{"goodc" if pct >= 0 else "redc"}">'
                      f"{pct:+.4f}%</span>")
        else:
            margin = '<span class="dim">&mdash;</span>'
        ext = extends.get(r["round"])
        # the commit that had to finish before THIS round could extend
        com = commits.get(r["round"] - 1) if r["round"] > 0 else None
        # bundles and non-vote, both sides
        tr = their_refs.get(r["round"])
        their_bundles = tr["bundles"] if tr else None
        their_nv, their_unk = nonvote(tr["txs"]) if tr else (None, 0)
        ours_bundles = max((o["bundles"] for o in offers), default=None)
        mine = [b58decode(x)[:16] for x in our_sigs.get(r["round"], [])]
        our_nv, our_unk = nonvote(mine) if mine else (None, 0)

        def pair(a, b, unk_a=0, unk_b=0):
            fa = "&mdash;" if a is None else f"{a:,}"
            fb = "&mdash;" if b is None else f"{b:,}"
            tail = ""
            if unk_a or unk_b:
                tail = (f'<div class="basis">{unk_a}/{unk_b} did not land, '
                        "unclassified</div>")
            return f'<td class="n m">{fa} / {fb}{tail}</td>'

        note = ""
        if rl and rl["our_reject"]:
            note = (f'<div class="rejnote">our {rl["our_subs"]} offer'
                    f'{"" if rl["our_subs"] == 1 else "s"} rejected: '
                    f'{html.escape(rl["our_reject"])}</div>')
        body.append(
            f'<tr><td class="m"><a href="{dhref()}&win={window_of(slot)}&slot={slot}'
            f'&round={r["round"]}">round {r["round"]}</a>'
            + (' <span class="last">is_last</span>' if w and w["is_last"] else "")
            + note + "</td>"
            f'<td class="m {"goodc" if we_won else ""}">{winner}'
            # the winning miniblock's own id. Present on our winner row even
            # with no relay configured, and it is the SAME uuid the relay puts
            # on round_winner, so it joins the two stores for one round.
            + (f'<div class="wid m">{html.escape(w["uuid"])}'
               f'{copy_btn(w["uuid"])}</div>' if w and w.get("uuid") else "")
            + "</td>"
            f'<td class="n m">{big(their_reward) if their_reward is not None else "&mdash;"}</td>'
            f'<td class="n m">{big(ours_reward)}</td>'
            f'<td class="n m">{margin}</td>'
            f'<td class="n m">{big(their_orders) if their_orders is not None else "&mdash;"}'
            f' / {big(ours_orders)}</td>'
            f'<td class="n m">{big(their_cu) if their_cu is not None else "&mdash;"}'
            f' / {big(ours_cu)}</td>'
            + pair(their_bundles, ours_bundles)
            + pair(their_nv, our_nv, their_unk, our_unk)
            + f'<td class="n m">{commit_cell(com, r["round"], ready_window)}</td>'
            + f'<td class="n m">{ext["n"] if ext else 0}</td>'
            f'<td class="n m">{ms(ext["body_p50"]) if ext else "&mdash;"}</td>'
            f'<td class="n m">{ms(ext["body_max"]) if ext else "&mdash;"}</td>'
            "</tr>")
    head = ("<tr><th>round</th><th>winner</th>"
            "<th class=n>their reward</th><th class=n>ours</th>"
            "<th class=n>margin</th><th class=n>orders (them/us)</th>"
            "<th class=n>CU (them/us)</th>"
            "<th class=n>bundles (them/us)</th>"
            "<th class=n>non-vote txs (them/us)</th>"
            "<th class=n>commit before this round (us)</th>"
            "<th class=n>extends n (us)</th><th class=n>extend p50 (us)</th>"
            "<th class=n>extend max (us)</th></tr>")
    src = ("relay" if relay_rounds else
           ("relay unavailable, using our own winner rows" if relay_err
            else "relay has no rows for this slot, using our own winner rows"))
    return ('<div class="panel">' + parent_strip
            + '<div class="dtlhead">round comparison'
            f'<span class="note">their side from <b>{src}</b> &middot; when '
            "they won it is their accepted block, when we won it is their best "
            "losing offer &middot; <b>ours is the final cumulative offer, not a "
            "sum</b> &mdash; selected rows are cumulative prefixes &middot; "
            "commit and extends are OURS; there is no counterpart for them "
            "&middot; the commit column is the PREVIOUS round's commit, the "
            "cost that had to finish before this round could extend, so round "
            "0 has none &middot; `replayed` is replay.orders.len() from the "
            "builder's CommitRoundRequest, which per the proto EXCLUDES votes "
            "-- they are priced via votes_cu and never executed, which is why "
            "it sits well below the winner's order_count</span>"
            + (f'<span class="warn"> &#9888; {html.escape(relay_err)}</span>'
               if relay_err else "")
            + "</div>"
            f"<table><thead>{head}</thead><tbody>{''.join(body)}</tbody></table>"
            "</div>")


def applied_badge(stat):
    """Orders applied vs dropped by this round's extends.

    Both come from sim-extend and are summed over the round's accepted
    extends, so the attribution is exact. `orders` is the batch each extend was
    handed and `applied` is what stuck, so the difference is what the simulator
    refused to apply -- per-order reasons are not in InfluxDB, only the
    per-call status, which is what the dropdown carries.

    Note this cannot see extends that were REFUSED outright: a throttled
    request never reaches the worker and emits no datapoint, so the true
    offered load was higher than `orders`."""
    if not stat:
        return ""
    orders, applied = stat.get("orders", 0), stat.get("applied", 0)
    if not orders:
        return ""
    dropped = max(0, orders - applied)
    tip = html.escape(
        f"{applied:,} of {orders:,} orders were applied across this round's "
        f"{stat['n']} accepted extends; {dropped:,} were not. Refused extends "
        f"emit no datapoint at all, so the real offered load was higher than "
        f"{orders:,}.", quote=True)
    return (f'<span class="apl{" haddrop" if dropped else ""}" '
            f'data-tip="{tip}" tabindex="0">'
            f'<b>{applied:,}</b>/{orders:,} applied'
            + (f' &middot; <span class="dropn">{dropped:,} dropped</span>'
               if dropped else "")
            + "</span>")


def extend_errors(stat):
    """A dropdown of non-SUCCESS extend statuses, only when there are any.

    Sits outside the round row so opening it does not also toggle the round."""
    if not stat:
        return ""
    bad = [(name, n) for name, n in stat.get("statuses", []) if name != "SUCCESS"]
    if not bad:
        return ""
    total = sum(n for _, n in bad)
    items = "".join(
        f'<li><span class="sv-err">{html.escape(name)}</span>'
        f'<span class="dim"> &times;{n:,}</span></li>' for name, n in bad)
    return ('<details class="errdrop"><summary>'
            f'{total:,} extend error{"" if total == 1 else "s"}</summary>'
            f'<ul>{items}</ul>'
            '<div class="basis">status returned by the simulator per extend '
            "call; per-order reasons are not recorded in InfluxDB</div>"
            "</details>")


def replay_badge(rnd, commits):
    """What this round had to replay before it could extend.

    Shows commit N-1, the same attribution the comparison tab uses: commit N
    applies round N's winner and round N+1 builds on it, so the cost gating
    round N is the previous round's commit. Round 0 therefore has none -- it
    builds on the parent bank.

    Only shown when that commit was an actual REPLAY, which is exactly the case
    where we lost the previous round and had to re-execute someone else's
    block. A promote is a pointer move at tens of microseconds and says
    nothing worth a badge."""
    if rnd == 0:
        return ""
    com = (commits or {}).get(rnd - 1)
    if not com or COMMIT_KIND.get(com["kind"]) != "replay":
        return ""
    tip = html.escape(
        f"Before round {rnd} could extend, round {rnd - 1}'s winning block had "
        f"to be re-executed on our bank: {com['replayed']:,} orders in "
        f"{com['body']/1000:.1f} ms. This is the cost of having lost round "
        f"{rnd - 1}; winning it instead would have made this a promote, which "
        f"runs in tens of microseconds. Round 0 has no such cost, it builds on "
        f"the parent bank.", quote=True)
    return (f'<span class="rpl" data-tip="{tip}" tabindex="0">'
            f'replay <b>{ms(com["body"])}</b> &middot; {com["replayed"]:,} orders'
            "</span>")


def reward_badge(rnd, r, w, relay_rounds=None):
    """Our best offer against what actually won the round.

    OURS is the final cumulative offer, not a sum: selected rows are prefixes
    of one another. THEIRS prefers the relay's round_chosen reward, which is
    the accepted block, and falls back to our own winner-echo row.

    A positive margin means we bid more and still lost -- which happens, and is
    the reason this belongs next to the round rather than buried a tab away."""
    offers = r.get("offers") or []
    ours = max((o["reward"] for o in offers), default=None)
    rl = (relay_rounds or {}).get(rnd) or {}
    theirs = rl.get("win_reward") or (w["reward"] if w else None)
    if not ours and not theirs:
        return ""
    if not theirs:
        return (f'<span class="rwd"><b>{big(ours)}</b> ours &middot; '
                "winner unknown</span>")
    we_won = bool(w and w["won"])
    pct = 100.0 * (ours - theirs) / theirs if (ours and theirs) else None
    cls = "rwd" + (" ahead" if pct is not None and pct >= 0 else " behind")
    if we_won:
        # the second number is OUR OWN accepted block, so "vs" would read as
        # though we lost to someone. A gap here means we kept bidding after
        # the relay had already taken an earlier offer.
        cls = "rwd ours"
        tip = html.escape(
            f"Round {rnd}: we won it. Our best offer reached {ours or 0:,} "
            f"lamports and the block the relay accepted was {theirs:,}. A gap "
            f"means we went on offering after the round had been decided, so "
            f"the extra was never in play.", quote=True)
        return (f'<span class="{cls}" data-tip="{tip}" tabindex="0">'
                f'won with <b>{big(theirs)}</b>'
                + (f' &middot; offered up to {big(ours)}'
                   if ours and ours != theirs else "")
                + "</span>")
    tip = html.escape(
        f"Round {rnd}: our best offer was {ours or 0:,} lamports, the winning "
        f"block {theirs:,}. Ours is the final cumulative offer for the round, "
        f"not a sum of the individual selected rows -- those are prefixes of "
        f"one another. A positive margin means we bid MORE and still did not "
        f"win the round.", quote=True)
    return (f'<span class="{cls}" data-tip="{tip}" tabindex="0">'
            f'<b>{big(ours)}</b> vs {big(theirs)} won'
            + (f' <span class="pct">{pct:+.2f}%</span>' if pct is not None else "")
            + "</span>")


def rounds_html(slot, sel_round):
    try:
        data = slot_data(slot)
    except Exception as exc:
        return f'<div class="err">rounds unavailable: {html.escape(str(exc))[:150]}</div>'
    rounds, extends, ext_err = data["rounds"], data["extends"], data["ext_err"]
    relay_rounds = data.get("relay") or {}
    commits = data.get("commits") or {}

    out = []
    if data["shred_err"]:
        out.append('<div class="err" style="margin:0 28px 8px">shred path '
                   f"unavailable: {html.escape(data['shred_err'])}</div>")
    else:
        shift, spread, anchors = builder_offset(data.get("builder"),
                                                data.get("commits"))
        out.append(shred_html(
            slot, data["shreds"],
            ((data.get("commits") or {}).get("_context") or {}).get("parent"),
            data.get("ready"), shift or 0, spread,
            # A rejected alignment has pairs but no usable offset. Report zero
            # anchors so the panel says the rows are NOT shifted, rather than
            # claiming a 0 ms shift it did not measure.
            anchors if shift is not None else 0))
    if ext_err:
        out.append('<div class="err" style="margin:0 28px 8px">sim-extend '
                   f"unavailable: {html.escape(ext_err)}</div>")
    for r in rounds:
        w = r["winner"]
        stat = extends.get(r["round"])
        open_ = r["round"] == sel_round
        # Every round's detail is rendered up front and toggled in the browser.
        # It used to be a link, so opening a round was a navigation: a full
        # round trip and a re-render of the strip for data the page already
        # had. The slot fetch is one call either way, so there was nothing to
        # gain by making the user wait for it again.
        rnd = r["round"]
        summary = (
            f'<div class="rnd{" open" if open_ else ""}" data-round="{rnd}" '
            f'role="button" tabindex="0" aria-expanded="{str(open_).lower()}">'
            f'<span class="rid">round {rnd}</span>'
            f'<span class="cnt">{len(r["offers"])} offer'
            f'{"" if len(r["offers"]) == 1 else "s"}</span>'
            + (f'<span class="won">won</span>' if w and w["won"]
               else '<span class="lost">not ours</span>' if w
               else '<span class="nowin">no winner echo</span>')
            + (f'<span class="last">is_last</span>' if w and w["is_last"] else "")
            + (f'<span class="ext">{stat["n"]} ext &middot; '
               f'{ms(stat["body_sum"])} total extend time</span>' if stat
               else '<span class="noext">0 ext</span>' if not ext_err else "")
            + reward_badge(rnd, r, w, relay_rounds)
            + replay_badge(rnd, commits)
            + applied_badge(stat)
            + f'<span class="chev">{"&minus;" if open_ else "+"}</span></div>')
        errdrop = extend_errors(stat)
        detail = ('<div class="detail" data-round="{}"{}>'.format(
                      rnd, "" if open_ else " hidden")
                  + extend_table(stat)
                  + pcache_table(stat)
                  + detail_table(f"our offers &mdash; {len(r['offers'])}",
                                 r["offers"])
                  + detail_table(
                      "winner miniblock", [w] if w else [], show_won=True,
                      winner_name=(relay_rounds.get(rnd) or {}).get(
                          "win_builder") or None,
                      relay_on=bool(RELAY_URL and RELAY_DS_UID))
                  + "</div>")
        out.append(f'<div class="rndwrap">{summary}{errdrop}{detail}</div>')
    return "".join(out)


# ------------------------------------------------------------------ rendering

CSS = """
*{box-sizing:border-box}
body{margin:0;background:var(--bg);color:var(--text);
  font:14px/1.55 ui-sans-serif,-apple-system,"SF Pro Text",Segoe UI,sans-serif}
header{padding:20px 28px 14px;display:flex;gap:16px;align-items:baseline;
  border-bottom:1px solid var(--line)}
h1{margin:0;font-size:17px;font-weight:650;letter-spacing:-.01em}
h1 a{color:inherit;text-decoration:none}
h1 span{color:var(--accent)}

/* ---- the index, and the breadcrumb every page under it carries ---- */
.crumb{padding:11px 28px;border-bottom:1px solid var(--line);font-size:12px;
  color:var(--text3);display:flex;gap:8px;align-items:center;flex-wrap:wrap}
.crumb a{color:var(--accent);text-decoration:none}
.crumb a:hover{text-decoration:underline}
.crumb b{color:var(--accent);font-weight:600}
.crumb span.sect{color:var(--text2)}
.crumb .caside{margin-left:auto}
.idx{padding:10px 28px 56px;max-width:1180px}
.idxsec{margin-top:30px}
.idxsec h2{margin:0;font-size:14px;font-weight:650;color:var(--text);
  letter-spacing:.01em;text-transform:uppercase}
.idxlede{margin:5px 0 16px;color:var(--text3);font-size:12.5px;max-width:70ch}
.idxgrid{display:grid;gap:10px;
  grid-template-columns:repeat(auto-fill,minmax(248px,1fr))}
.card{display:block;padding:13px 16px;border:1px solid var(--line2);border-radius:10px;
  background:var(--bg);text-decoration:none;color:inherit;transition:.12s}
.card:hover{border-color:var(--accent);background:var(--bg)}
.cardh{font-size:13.5px;font-weight:600;color:var(--accent);display:flex;gap:9px;
  align-items:center;flex-wrap:wrap}
.card.pending .cardh{color:var(--text2)}
.card.pending:hover{border-color:var(--line2)}
.soon{font-size:9.5px;text-transform:uppercase;letter-spacing:.04em;
  color:var(--warn);border:1px solid var(--orange-line);background:var(--warn-bg);
  border-radius:4px;padding:1px 6px;font-weight:600}
.idxutil{margin-top:34px;padding-top:16px;border-top:1px solid var(--line);
  font-size:12px;color:var(--text3);display:flex;gap:12px;align-items:center}
.idxutil span{text-transform:uppercase;font-size:10px;letter-spacing:.04em}
.idxutil a{color:var(--accent);text-decoration:none}
.idxutil a:hover{text-decoration:underline}
.scaffold{margin:26px 28px;padding:20px 22px;max-width:70ch;
  border:1px dashed var(--line2);border-radius:10px;background:var(--bg)}
.scafh{font-size:10px;text-transform:uppercase;letter-spacing:.05em;
  color:var(--warn);font-weight:650}
.scaffold p{margin:9px 0 0;color:var(--text2);font-size:12.5px;line-height:1.6}
.scafp{margin-top:18px;font-size:11px;text-transform:uppercase;
  letter-spacing:.04em;color:var(--text3);font-weight:600}
.scaflist{margin:8px 0 0;padding-left:19px;color:var(--text2);font-size:12.5px;
  line-height:1.65}
.scaflist li{margin:4px 0}
.sub{color:var(--text3);font-size:12.5px}
form.jump{margin-left:auto}
form.jump input{background:var(--bg);border:1px solid var(--line2);border-radius:6px;
  color:var(--accent);padding:5px 11px;width:150px;
  font:12px ui-monospace,Menlo,monospace}
form.jump input:focus{outline:none;border-color:var(--accent)}
form.jump input::placeholder{color:var(--text3)}
a.navlink{margin-left:14px;color:var(--accent);font-size:12px;text-decoration:none;
  border:1px solid var(--accent-bg);border-radius:6px;padding:4px 11px}
a.navlink:hover{background:var(--accent-bg);border-color:var(--accent)}
.callout{margin:16px 28px;padding:12px 16px;border-radius:9px;
  background:var(--warn-bg);border:1px solid var(--orange-line);color:var(--orange);font-size:12.5px;
  line-height:1.6}
.callout b{color:var(--warn)}
.mdesc{color:var(--text2);font-size:11px;margin-top:3px;font-weight:400;line-height:1.5}
.mgotcha{color:var(--text3);font-size:10.5px;margin-top:4px;font-style:italic;
  line-height:1.5}
.amberc{color:var(--warn)}
.redc{color:var(--bad)}
.warnt{color:var(--warn)}
.prov-code{color:var(--accent);font-size:9.5px;border:1px solid var(--accent-bg);
  border-radius:4px;padding:1px 6px;text-transform:uppercase}
.prov-meas{color:var(--accent);font-size:9.5px;border:1px solid var(--accent-bg);
  border-radius:4px;padding:1px 6px;text-transform:uppercase}
.prov-prov{color:var(--warn);font-size:9.5px;border:1px solid var(--orange-line);
  background:var(--orange-bg);border-radius:4px;padding:1px 6px;text-transform:uppercase}
.panel th{vertical-align:bottom}
.panel td{vertical-align:top}
/* the i affordance on a health cell */
.info{display:inline-flex;align-items:center;justify-content:center;width:13px;
  height:13px;margin-left:6px;border:1px solid var(--line2);border-radius:50%;
  color:var(--text2);font-size:9px;font-style:italic;font-weight:700;cursor:help;
  position:relative;vertical-align:middle;font-family:Georgia,serif}
.info:hover,.info:focus{border-color:var(--accent);color:var(--accent);outline:none}
.info .pop{display:none;position:absolute;left:-8px;top:20px;z-index:60;
  width:310px;background:var(--bg);border:1px solid var(--line2);border-radius:9px;
  padding:11px 13px;box-shadow:0 10px 30px var(--shadow);text-transform:none;
  letter-spacing:0;font-style:normal;font-weight:400;cursor:default}
.info:hover .pop,.info:focus .pop,.info:focus-within .pop{display:block}
.pm{display:block;color:var(--text);font-size:11.5px;line-height:1.55}
.pr{display:flex;gap:8px;margin-top:6px;align-items:baseline}
.pk{flex:0 0 52px;font-size:9px;text-transform:uppercase;letter-spacing:.06em}
.pv{color:var(--text);font-size:11px;font-family:ui-monospace,Menlo,monospace}
.pg{display:block;margin-top:9px;padding-top:8px;border-top:1px solid var(--line);
  color:var(--text2);font-size:10.5px;font-style:italic;line-height:1.5}
.pf{display:block;margin-top:8px;color:var(--text3);font-size:10px}
.pf a{color:var(--accent);text-decoration:none}
.pf a:hover{text-decoration:underline}
.greenc{color:var(--accent)}
.hc{overflow:visible}
.health{display:flex;gap:10px;padding:14px 28px 4px;flex-wrap:wrap}
.hc{flex:1 1 190px;background:var(--bg);border:1px solid var(--line);border-radius:9px;
  padding:9px 13px;border-left-width:3px;position:relative;overflow:visible}
.hc.good{border-left-color:var(--accent-main)}
.hc.warn{border-left-color:var(--warn)}
.hc.dead{border-left-color:var(--bad-main);background:var(--bg)}
.hc.off{border-left-color:var(--line2);opacity:.6}
.hl{color:var(--text3);font-size:9.5px;text-transform:uppercase;letter-spacing:.07em}
.hv{font-size:15px;font-weight:600;margin-top:2px;color:var(--text);
  font-family:ui-monospace,Menlo,monospace}
.hc.good .hv{color:var(--accent)}
.hc.warn .hv{color:var(--warn)}
.hc.dead .hv{color:var(--bad)}
.hd{color:var(--text3);font-size:10.5px;margin-top:3px;line-height:1.45}
.striphead{display:flex;gap:12px;align-items:baseline;padding:12px 28px 0}
.cap{color:var(--text3);font-size:10.5px;text-transform:uppercase;letter-spacing:.07em}
.hint{color:var(--text3);font-size:11.5px;margin-left:auto}

/* one row, scrolls horizontally: newest at the left, older to the right */
.strip{display:flex;gap:8px;padding:12px 28px 18px;overflow-x:auto;overflow-y:hidden;
  white-space:nowrap;border-bottom:1px solid var(--line);scrollbar-width:thin;
  scrollbar-color:var(--bg3) var(--bg)}
.strip::-webkit-scrollbar{height:9px}
.strip::-webkit-scrollbar-track{background:var(--bg)}
.strip::-webkit-scrollbar-thumb{background:var(--bg3);border-radius:5px}
.strip::-webkit-scrollbar-thumb:hover{background:var(--bg3)}

.chip{flex:0 0 auto;background:var(--bg1);border:1px solid var(--line2);border-radius:8px;
  padding:8px 12px;min-width:136px;user-select:none;text-decoration:none;display:block}
.chip:hover{border-color:var(--accent-main)}
.chip.on{background:var(--accent-main);border-color:var(--accent)}
.chip.on .slot,.chip.on .ageline,.chip.on .meta{color:var(--accent)}
.chip .slot{font-family:ui-monospace,Menlo,monospace;font-size:12.5px;color:var(--accent)}
.chip .ageline{font-size:11px;color:var(--text3);margin-top:3px}
.age{font-variant-numeric:tabular-nums}

/* copy-on-hover; hidden until the row is hovered or the control is focused */
.cpv{cursor:pointer;border-radius:3px;transition:color .1s}
.cpv:hover,.cpv:focus{color:var(--accent);outline:none}
.cpv.ok{color:var(--accent);background:var(--accent-bg)}
.cpv.fail{color:var(--bad)}
.cp{opacity:0;margin-left:7px;padding:0 5px;border:1px solid var(--line2);border-radius:4px;
  color:var(--text3);font:9.5px/1.7 ui-sans-serif,sans-serif;text-transform:uppercase;
  letter-spacing:.05em;cursor:pointer;vertical-align:1px;
  transition:opacity .1s;display:inline-block}
.chip:hover .cp,.hascp:hover .cp,.cp:focus{opacity:1}
tr:hover .cp,td:hover .cp{opacity:1}
.cp:hover{color:var(--accent);border-color:var(--accent-main);background:var(--accent-bg)}
.cp.ok{opacity:1;color:var(--accent);border-color:var(--accent-main);background:var(--accent-bg)}
.cp.fail{opacity:1;color:var(--bad);border-color:var(--bad-line)}
.chip.on .cp{color:var(--accent);border-color:var(--accent-line)}
@media (hover:none){.cp{opacity:.75}}
.chip .meta{font-size:10.5px;color:var(--text3);margin-top:2px;
  font-family:ui-monospace,Menlo,monospace}
.chip .slot .n{color:var(--text3);font-size:11px}
.chip.on .slot .n{color:var(--accent)}

/* the open window's own slots, one step in */
.winbar{display:flex;gap:14px;align-items:baseline;padding:14px 28px 0;flex-wrap:wrap}
.winbar code{font-size:11.5px}
.strip.sub2{padding:8px 28px 16px;background:var(--bg)}
.chip.sm{min-width:150px;padding:7px 11px;background:var(--bg)}
.warn{color:var(--warn)}
.okc{color:var(--accent)}

/* won == we produced the block; everything else we bid on and lost */
.chip .tag{font-size:10px;color:var(--text3);margin-top:3px}
.chip.runstart{border-left:3px solid var(--warn)}
.runmark{font-size:8.5px;color:var(--warn);text-transform:uppercase;
  letter-spacing:.06em;margin-top:3px}
.runbar{padding:10px 28px 0}
.runjumps{display:flex;gap:6px;overflow-x:auto;padding:7px 0 2px;
  scrollbar-width:thin}
a.runjump{flex:0 0 auto;display:flex;flex-direction:column;gap:1px;
  padding:4px 9px;border:1px solid var(--line2);border-radius:6px;color:var(--text);
  font:10.5px/1.3 ui-monospace,Menlo,monospace;text-decoration:none}
a.runjump:hover{border-color:var(--accent);color:var(--accent)}
a.runjump.cold{border-color:var(--orange-line);color:var(--warn)}
.rj{color:var(--text3);font-size:9px}
.chip .runline{font-size:9.5px;color:var(--text3);margin-top:3px;
  font-family:ui-monospace,Menlo,monospace}
.chip.on .runline{color:var(--accent)}
.coldpill{color:var(--warn);border:1px solid var(--orange-line);background:var(--orange-bg);
  border-radius:3px;padding:0 4px;font-size:8.5px;text-transform:uppercase;
  cursor:help;margin-left:4px}
.coldpill:hover,.coldpill:focus{background:var(--orange-line);border-color:var(--warn);
  outline:none}
.tipbox{position:fixed;z-index:200;max-width:340px;background:var(--bg);
  border:1px solid var(--line2);border-radius:9px;padding:10px 13px;color:var(--text);
  font:11.5px/1.55 ui-sans-serif,-apple-system,sans-serif;
  box-shadow:0 10px 30px var(--shadow);pointer-events:none;white-space:normal}
.chip.won{border-color:var(--accent-bg);background:var(--bg1)}
.chip.won .tag{color:var(--accent)}
.chip .tag .allc{color:var(--accent);font-weight:600}
.chip .tag .okc{color:var(--accent)}
.chip .tag .lostc{color:var(--text3)}
.chip .tag .dimc{color:var(--text3)}
.dimc{color:var(--text3)}
.chip.won:hover{border-color:var(--accent)}
.chip.on .tag{color:var(--accent)}

main{padding:44px 28px 60px}
main.rounds{padding:10px 0 60px}
.empty{color:var(--text3);font-size:13px;border:1px dashed var(--line);border-radius:10px;
  padding:40px;text-align:center}
.empty b{color:var(--text3)}
.err{background:var(--bg);border:1px solid var(--bad-line);color:var(--bad);border-radius:9px;
  padding:11px 15px;margin:16px 28px;font-size:13px}
code{font-family:ui-monospace,Menlo,monospace;color:var(--text2)}

/* rounds */
a.tab{display:inline-block;padding:6px 15px;margin-right:6px;border-radius:8px 8px 0 0;
  border:1px solid var(--line);border-bottom:none;background:var(--bg);color:var(--text2);
  font-size:12.5px;text-decoration:none}
a.tab:hover{color:var(--accent);border-color:var(--line2)}
a.tab.on{background:var(--bg);border-color:var(--accent-main);color:var(--accent);font-weight:600}
.tabs{padding:6px 28px 0;border-bottom:1px solid var(--line);margin-bottom:14px}
td.bar{width:18%;padding:0 9px}
td.bar span{display:block;width:9px;height:9px;border-radius:50%;
  box-shadow:0 0 0 2px var(--line)}
/* One hue per actor, applied THREE ways so a row is identifiable without
   reading it: the dot, a left rule, a tinted band, and the event name.
   Keep these in step with the legend in timeline_html -- they were allowed to
   drift once and the legend then described colours the table never used. */
tr.tl-parent  td.bar span{background:var(--text3)}
tr.tl-bld     td.bar span{background:var(--violet-main)}
tr.tl-start   td.bar span{background:var(--accent-main)}
tr.tl-ext     td.bar span{background:var(--accent-main)}
tr.tl-extsum  td.bar span{background:var(--accent-main)}
tr.tl-offer   td.bar span{background:var(--accent-main)}
tr.tl-replay  td.bar span{background:var(--orange-main)}
tr.tl-promote td.bar span{background:var(--good-main)}
tr.tl-empty   td.bar span{background:var(--line3)}
tr.tl-chain   td.bar span{background:var(--accent-main)}
tr.tl-parent  td:first-child{border-left:3px solid var(--line3)}
tr.tl-bld     td:first-child{border-left:3px solid var(--violet-main)}
tr.tl-start   td:first-child{border-left:3px solid var(--accent-main)}
tr.tl-ext     td:first-child{border-left:3px solid var(--accent-main)}
tr.tl-extsum  td:first-child{border-left:3px solid var(--accent-main)}
tr.tl-offer   td:first-child{border-left:3px solid var(--accent)}
tr.tl-replay  td:first-child{border-left:3px solid var(--orange-main)}
tr.tl-promote td:first-child{border-left:3px solid var(--good)}
tr.tl-empty   td:first-child{border-left:3px solid var(--line3)}
tr.tl-chain   td:first-child{border-left:3px solid var(--accent-main)}
tr.tl-parent  td{background:var(--bg)}
tr.tl-bld     td{background:var(--violet-bg)}
tr.tl-start   td{background:var(--accent-bg)}
tr.tl-ext     td{background:var(--accent-bg)}
tr.tl-extsum  td{background:var(--accent-bg)}
tr.tl-offer   td{background:var(--accent-bg)}
tr.tl-replay  td{background:var(--orange-bg)}
tr.tl-promote td{background:var(--good-bg)}
tr.tl-empty   td{background:var(--bg)}
tr.tl-chain   td{background:var(--accent-bg)}
tr.tl-parent  td:nth-child(3) b{color:var(--text2)}
tr.tl-bld     td:nth-child(3) b{color:var(--violet)}
tr.tl-start   td:nth-child(3) b{color:var(--accent)}
tr.tl-ext     td:nth-child(3) b{color:var(--accent)}
tr.tl-extsum  td:nth-child(3) b{color:var(--accent)}
tr.tl-offer   td:nth-child(3) b{color:var(--accent)}
tr.tl-replay  td:nth-child(3) b{color:var(--orange)}
tr.tl-promote td:nth-child(3) b{color:var(--good)}
tr.tl-empty   td:nth-child(3) b{color:var(--text2)}
tr.tl-chain   td:nth-child(3) b{color:var(--accent)}
.panel tbody tr.tl-parent td,.panel tbody tr.tl-bld td,
.panel tbody tr.tl-start td,.panel tbody tr.tl-ext td,
.panel tbody tr.tl-extsum td,.panel tbody tr.tl-offer td,
.panel tbody tr.tl-replay td,.panel tbody tr.tl-promote td,
.panel tbody tr.tl-empty td,.panel tbody tr.tl-chain td{
  border-bottom:1px solid var(--line);padding:6px 9px}
.sevsum{margin-left:10px;font-size:11px;text-transform:none;letter-spacing:0}
.sv-warn .sevcell,.sevsum .sv-warn{color:var(--warn);font-weight:600}
.sv-err .sevcell,.sevsum .sv-err{color:var(--bad);font-weight:600}
.sv-fatal .sevcell,.sevsum .sv-fatal{color:var(--bad);font-weight:700}
tr.sv-warn td{background:var(--warn-bg)}
tr.sv-warn td:first-child{border-left:3px solid var(--warn)}
tr.sv-err td{background:var(--bad-bg)}
tr.sv-err td:first-child{border-left:3px solid var(--bad-main)}
tr.sv-fatal td{background:var(--bad-bg)}
tr.sv-fatal td:first-child{border-left:3px solid var(--bad-main)}
.legend{display:flex;gap:14px;flex-wrap:wrap;padding:8px 0 2px}
.lg{display:flex;gap:6px;align-items:center;color:var(--text2);font-size:10.5px}
.lg i{width:9px;height:9px;border-radius:50%;display:inline-block;font-style:normal}
.basis{color:var(--text3);font-size:9.5px;margin-top:2px;text-transform:none}
.pfacts{display:flex;gap:18px;flex-wrap:wrap;padding:2px 0 12px;
  border-bottom:1px solid var(--line);margin-bottom:11px}
.pf{display:flex;flex-direction:column;gap:1px;font-size:11.5px;
  font-family:ui-monospace,Menlo,monospace;color:var(--accent)}
.pf b{color:var(--text3);font-size:9px;text-transform:uppercase;letter-spacing:.06em;
  font-weight:500;font-family:ui-sans-serif,sans-serif}
.wid{color:var(--text2);font-size:9.5px;margin-top:3px;letter-spacing:-.02em}
.rejnote{color:var(--warn);font-size:9.5px;margin-top:3px}
.goodc{color:var(--accent)}
.slotbar{padding:20px 28px 4px;color:var(--text);font-size:13px}
.slotbar b{color:var(--accent);font-family:ui-monospace,Menlo,monospace}
.rndwrap{margin:0 28px 8px}
.rnd{display:flex;cursor:pointer;gap:14px;align-items:center;background:var(--bg);
  border:1px solid var(--line);border-radius:9px;padding:10px 15px;text-decoration:none}

.rnd:hover{border-color:var(--line2)}
.rnd.open{border-color:var(--accent-main);background:var(--bg);border-bottom-left-radius:0;
  border-bottom-right-radius:0}
.rid{font-family:ui-monospace,Menlo,monospace;font-size:13px;color:var(--accent);min-width:78px}
.cnt{color:var(--text2);font-size:12.5px;min-width:74px}
.won{color:var(--accent);font-size:11px;font-weight:650;letter-spacing:.04em;
  background:var(--accent-bg);border:1px solid var(--accent-bg);border-radius:5px;padding:1px 7px}
.lost{color:var(--warn);font-size:11px;background:var(--orange-bg);border:1px solid var(--orange-line);
  border-radius:5px;padding:1px 7px}
.nowin{color:var(--text3);font-size:11px;border:1px solid var(--line2);border-radius:5px;
  padding:1px 7px}
.last{color:var(--accent);font-size:11px;border:1px solid var(--accent-bg);border-radius:5px;
  padding:1px 7px}
.ext{color:var(--accent);font-size:11px;border:1px solid var(--accent-bg);background:var(--accent-bg);
  border-radius:5px;padding:1px 7px;font-family:ui-monospace,Menlo,monospace}
.noext{color:var(--bad-line);font-size:11px;border:1px solid var(--bad-bg);border-radius:5px;
  padding:1px 7px;font-family:ui-monospace,Menlo,monospace}
.rwd{font-size:11px;border:1px solid var(--line2);border-radius:5px;padding:1px 8px;
  color:var(--text);font-family:ui-monospace,Menlo,monospace;cursor:help}
.rwd b{color:var(--accent);font-weight:600}
.rwd.ahead{border-color:var(--accent-bg);background:var(--accent-bg)}
.rwd.ahead .pct{color:var(--accent)}
.rwd.behind{border-color:var(--orange-bg);background:var(--orange-bg)}
.rwd.behind .pct{color:var(--warn)}
.apl{font-size:11px;border:1px solid var(--line2);border-radius:5px;padding:1px 8px;
  color:var(--text);font-family:ui-monospace,Menlo,monospace;cursor:help}
.apl b{color:var(--accent);font-weight:600}
.apl.haddrop{border-color:var(--orange-bg);background:var(--orange-bg)}
.dropn{color:var(--warn)}
details.errdrop{margin:0 28px 8px;background:var(--bad-bg);border:1px solid var(--bad-line);
  border-radius:0 0 9px 9px;border-top:none;padding:6px 15px;font-size:11.5px}
details.errdrop summary{cursor:pointer;color:var(--bad);font-weight:600;
  list-style:none}
details.errdrop summary::-webkit-details-marker{display:none}
details.errdrop summary::before{content:"\25B8 ";color:var(--bad)}
details.errdrop[open] summary::before{content:"\25BE "}
details.errdrop ul{margin:7px 0 0;padding-left:18px;color:var(--accent);
  font-family:ui-monospace,Menlo,monospace;font-size:11px}
details.errdrop li{margin:2px 0}
.rpl{font-size:11px;border:1px solid var(--orange-bg);background:var(--orange-bg);
  border-radius:5px;padding:1px 8px;color:var(--warn);cursor:help;
  font-family:ui-monospace,Menlo,monospace}
.rpl b{color:var(--orange);font-weight:600}
.rwd.ours{border-color:var(--accent-bg);background:var(--accent-bg);color:var(--accent)}
.rwd.ours b{color:var(--accent)}
.votes{color:var(--accent);font-size:11px;border:1px solid var(--accent-bg);border-radius:5px;
  padding:1px 7px}
.chev{margin-left:auto;color:var(--text3);font-family:ui-monospace,Menlo,monospace}
.dtlhead .note{text-transform:none;letter-spacing:0;color:var(--text3);font-size:10px;
  margin-left:10px}
.warnpill{margin-left:8px;color:var(--warn);font-size:9.5px;letter-spacing:.04em;
  border:1px solid var(--orange-line);background:var(--orange-bg);border-radius:4px;padding:1px 6px}
.detail .bad{color:var(--warn)}

tr.bstage td{background:var(--bg)}
tr.bstage td:first-child{color:var(--text2)}
#view.loading{opacity:.45;transition:opacity .12s ease-in 80ms}
/* /analysis */
.aform{display:flex;flex-wrap:wrap;gap:14px;align-items:flex-end;
  padding:14px 28px;border-bottom:1px solid var(--line)}
.aform label{display:flex;flex-direction:column;gap:4px;color:var(--text3);
  font-size:10.5px;text-transform:uppercase;letter-spacing:.06em}
.aform input,.aform select{background:var(--bg);border:1px solid var(--line2);
  border-radius:5px;color:var(--accent);padding:5px 8px;font-size:12px;
  font-family:ui-monospace,Menlo,monospace;min-width:170px}
.aform input.thin{min-width:64px}
.aform input:focus,.aform select:focus{outline:none;border-color:var(--accent-line)}
.aform button{background:var(--primary);border:1px solid var(--primary);color:#fff;
  border-radius:5px;padding:6px 18px;font-size:12px;cursor:pointer}
.aform button:hover{filter:brightness(.92)}
.awrap{padding:0 28px 40px}
.ahead{display:flex;flex-wrap:wrap;gap:16px;align-items:baseline;
  padding:14px 0 4px;font-size:12px;color:var(--accent)}
.ahead code{font-family:ui-monospace,Menlo,monospace;font-size:11.5px}
.asec{margin:22px 0 0;border-top:1px solid var(--line);padding-top:14px}
.asec h2{font-size:13px;font-weight:600;color:var(--accent);margin:0 0 10px}
.asum{color:var(--text2);font-size:12px;line-height:1.7;margin:0 0 10px}
.asum b{color:var(--accent)}
.asubh{color:var(--text3);font-size:10.5px;text-transform:uppercase;
  letter-spacing:.06em;margin:16px 0 6px}
.atab{width:100%;border-collapse:collapse;font-size:11.5px;margin-bottom:4px}
.atab th{color:var(--text3);font-weight:500;text-align:left;padding:4px 9px;
  border-bottom:1px solid var(--line);white-space:nowrap}
.atab td{padding:3px 9px;border-bottom:1px solid var(--line);color:var(--text)}
.atab th.n,.atab td.n{text-align:right}
.atab .m{font-family:ui-monospace,Menlo,monospace}
.atab .dim{color:var(--text3)}
.atab .abad{color:var(--bad)}
.atab .awarn{color:var(--warn)}
.amax{white-space:nowrap}
.atwhere{margin-left:10px;padding-left:10px;border-left:1px solid var(--line2)}
.alink{color:var(--accent);text-decoration:none;border-bottom:1px dotted var(--accent-line)}
.alink:hover{color:var(--accent);border-bottom-style:solid}
.anote{color:var(--text3);font-size:11px;line-height:1.6;margin:8px 0 0;
  max-width:1100px}
.anote b{color:var(--text2)}
.anote code{font-family:ui-monospace,Menlo,monospace;color:var(--text2)}
.anote .warn{color:var(--warn)}
details.aslot{border:1px solid var(--line);border-radius:5px;margin:5px 0;
  background:var(--bg)}
details.aslot>summary{cursor:pointer;padding:7px 11px;display:flex;
  flex-wrap:wrap;gap:12px;align-items:baseline;font-size:12px;color:var(--text)}
details.aslot>summary:hover{background:var(--bg1)}
details.aslot[open]>summary{border-bottom:1px solid var(--line)}
.aslotn{font-family:ui-monospace,Menlo,monospace;color:var(--accent);font-weight:600}
details.around{border-top:1px solid var(--line);margin:0 0 0 16px}
details.around>summary{cursor:pointer;padding:5px 11px;display:flex;
  flex-wrap:wrap;gap:11px;align-items:baseline;font-size:11.5px;color:var(--text2)}
details.around>summary:hover{background:var(--bg1)}
.arnd{font-family:ui-monospace,Menlo,monospace;color:var(--text)}
.amiss{color:var(--warn);font-family:ui-monospace,Menlo,monospace}
.agoto{margin-left:auto}
.tailpill{border:1px solid var(--accent-line);border-radius:9px;padding:0 7px;
  font-size:9.5px;color:var(--accent);text-transform:uppercase;letter-spacing:.05em}
.alist{padding:7px 11px 10px 27px;border-top:1px solid var(--line)}
.alist b{display:block;color:var(--text2);font-size:10.5px;font-weight:500;
  text-transform:uppercase;letter-spacing:.06em;margin-bottom:5px}
.alist code{display:inline-block;font-family:ui-monospace,Menlo,monospace;
  font-size:10.5px;color:var(--text2);background:var(--bg);border:1px solid var(--line);
  border-radius:3px;padding:1px 5px;margin:0 4px 4px 0;word-break:break-all}
.alist code.bid{color:var(--text2);border-color:var(--line2)}
.alist .dim{color:var(--text3);font-size:10.5px}
/* reward chart */
.chartlegend{display:flex;flex-wrap:wrap;gap:18px;margin:0 0 8px;color:var(--text2);
  font-size:11px}
.chartlegend span{display:flex;align-items:center;gap:6px}
.chartlegend i{width:11px;height:3px;border-radius:2px;display:inline-block}
.chartlegend i.nooffer{width:1px;height:9px;border-radius:0;background:var(--line3)}
.chartwrap{background:var(--bg);border:1px solid var(--line);border-radius:5px;
  padding:4px 0}
#rwchart{width:100%;display:block}
.cgrid{stroke:var(--line);stroke-width:1}
.cgridv{stroke:var(--line);stroke-width:1}
.caxis{stroke:var(--line2);stroke-width:1}
.ctick{fill:var(--text3);font-size:9.5px;font-family:ui-monospace,Menlo,monospace}
.cband{fill:var(--bg2);opacity:.55}
.cline{fill:none;stroke-width:2;stroke-linejoin:round;stroke-linecap:round}
.cnone{stroke:var(--line3);stroke-width:1}
.clabel{font-size:10.5px;font-weight:600}
.chair{stroke:var(--accent);stroke-width:1;opacity:.7}
.ctip{position:fixed;z-index:60;background:var(--bg);border:1px solid var(--line2);
  border-radius:5px;padding:7px 10px;font-size:11px;color:var(--accent);
  pointer-events:none;box-shadow:0 6px 20px var(--shadow);line-height:1.6}
.ctip b{display:block;font-family:ui-monospace,Menlo,monospace;margin-bottom:3px}
.ctip span{display:flex;align-items:center;gap:6px;
  font-family:ui-monospace,Menlo,monospace}
.ctip i{width:9px;height:3px;border-radius:2px;display:inline-block}
.ctip .g{color:var(--text2);margin-top:2px}
/* deployment selector */
.depsel select{background:var(--bg);border:1px solid var(--line2);border-radius:6px;
  color:var(--accent);padding:5px 10px;font:11.5px ui-monospace,Menlo,monospace;
  min-width:230px}
.depsel select:focus{outline:none;border-color:var(--accent)}
.depsel{display:flex;align-items:center;gap:5px;margin-left:auto;
  padding-right:14px}
.depsel span{color:var(--text3);font-size:10px;text-transform:uppercase;
  letter-spacing:.06em;margin-right:3px}
.depchip{display:inline-block;padding:3px 11px;border:1px solid var(--line2);
  border-radius:11px;color:var(--text2);font-size:11.5px;text-decoration:none}
.depchip:hover{border-color:var(--line2);color:var(--accent)}
.depchip.on{background:var(--accent-bg);border-color:var(--accent);color:var(--accent);
  font-weight:600}
.depwho{flex-basis:100%;display:flex;flex-wrap:wrap;align-items:center;
  gap:4px;justify-content:flex-end;padding:4px 14px 0 0;font-size:10.5px}
.depwho code{color:var(--text2);font-family:ui-monospace,SFMono-Regular,monospace;
  font-size:10.5px;background:var(--bg);border:1px solid var(--line);
  border-radius:4px;padding:1px 5px}
.depwho .dwk{color:var(--text3);font-size:9.5px;text-transform:uppercase;
  letter-spacing:.06em;margin:0 2px 0 8px}
.depwho .dwnone{color:var(--orange-line)}
details.perfbox{margin:0 0 10px;border:1px solid var(--line);border-radius:7px;
  background:var(--bg)}
details.perfbox>summary{cursor:pointer;padding:7px 12px;font-size:11.5px;
  color:var(--accent);font-weight:600;letter-spacing:.02em;list-style:none;
  display:flex;align-items:baseline;gap:10px}
details.perfbox>summary::-webkit-details-marker{display:none}
details.perfbox>summary::before{content:'\25B8';color:var(--text3);font-size:10px}
details.perfbox[open]>summary::before{content:'\25BE'}
details.perfbox>summary:hover{color:var(--accent)}
details.perfbox>summary span{font-weight:400;font-size:10.5px;color:var(--text3)}
.perfbody{padding:2px 12px 10px}
.perfsec{margin:8px 0 12px}
.perfh{font-size:11px;color:var(--accent);font-weight:600;margin:0 0 5px;
  display:flex;flex-wrap:wrap;align-items:baseline;gap:9px}
.perfh .dim{font-weight:400;font-size:10.5px}
details.rsn{margin-top:3px}
details.rsn>summary{cursor:pointer;color:var(--accent);font-size:9.5px;
  text-transform:uppercase;letter-spacing:.05em;list-style:none}
details.rsn>summary::-webkit-details-marker{display:none}
details.rsn>summary:hover{color:var(--accent)}
table.rsntab{border-collapse:collapse;margin:4px 0 2px;font-size:10.5px}
table.rsntab th{color:var(--text3);font-weight:500;text-align:left;
  padding:1px 10px 1px 0;border-bottom:1px solid var(--line);white-space:nowrap}
table.rsntab td{padding:1px 10px 1px 0;white-space:nowrap;color:var(--text2)}
.mssec{margin:0 0 14px}
.msh{display:flex;flex-wrap:wrap;align-items:baseline;gap:12px;margin:12px 0 6px;
  font-size:12px;color:var(--accent);font-weight:600}
.msh .dim{font-weight:400;font-size:11px}
.msh .warn{font-weight:400;font-size:11px;color:var(--warn)}
table.mstab{font-size:11px}
table.mstab code{font-size:10.5px}
table.mstab td.bad{color:var(--bad)}
.evsrc{display:inline-block;color:var(--text3);font-size:9.5px;
  font-family:ui-monospace,SFMono-Regular,monospace;
  background:var(--bg);border:1px solid var(--line);border-radius:4px;
  padding:0 4px;margin-right:4px;white-space:nowrap}
table.mstab td.ord{white-space:nowrap}
table.mstab td.ord code{font-size:10.5px}
td.ord .ell{color:var(--text3)}
details.idexp{display:inline}
details.idexp>summary{display:inline;cursor:pointer;color:var(--accent);
  font-size:9.5px;text-transform:uppercase;letter-spacing:.05em;
  margin-left:6px;list-style:none}
details.idexp>summary::-webkit-details-marker{display:none}
details.idexp>summary:hover{color:var(--accent)}
details.idexp[open]>summary{color:var(--text2)}
.idfull{margin:4px 0 0;white-space:normal;word-break:break-all;
  max-width:420px}
.idlab{color:var(--text3);font-size:9.5px;text-transform:uppercase;
  letter-spacing:.05em;margin:6px 0 2px}
ol.bsiglist{margin:2px 0 2px;padding-left:20px;white-space:normal;
  max-width:420px}
ol.bsiglist li{margin:2px 0;font-size:10px;word-break:break-all}
/* connector grading */
.gradesel{display:inline-flex;align-items:center;gap:5px;margin-left:14px}
.gradechip{display:inline-block;padding:1px 9px;border:1px solid var(--line2);
  border-radius:10px;color:var(--text2);font-size:10.5px;text-decoration:none}
.gradechip:hover{border-color:var(--line2);color:var(--accent)}
.gradechip.on{background:var(--accent-bg);border-color:var(--accent-line);color:var(--accent)}
.gradesel .dim{color:var(--text3);font-size:10.5px;margin-left:4px}
.gradenote{margin-left:14px;color:var(--text3);font-size:10.5px;
  border-bottom:1px dotted var(--line2);cursor:help}
.gradenote.warn{color:var(--warn);border-bottom-color:var(--orange-line)}
/* offer timeline */
.olegend{display:flex;flex-wrap:wrap;gap:16px;margin:0 0 10px;color:var(--text2);
  font-size:11px}
.obuilder{display:flex;align-items:center;gap:6px;
  font-family:ui-monospace,Menlo,monospace}
#offwrap .om{cursor:pointer}
.olegend .om{width:9px;height:9px;display:inline-block;border-radius:50%}
.olegend .om.square{border-radius:1px}
.olegend .om.diamond{border-radius:1px;transform:rotate(45deg)}
.olegend .om.triangle{clip-path:polygon(50% 0,100% 100%,0 100%);border-radius:0}
.olegend .om.plus{clip-path:polygon(38% 0,62% 0,62% 38%,100% 38%,100% 62%,62% 62%,62% 100%,38% 100%,38% 62%,0 62%,0 38%,38% 38%);border-radius:0}
.olegend .om.bar{height:4px;border-radius:1px}
.omark{display:flex;align-items:center;gap:6px;color:var(--text3)}
.omk{width:10px;height:10px;border-radius:50%;display:inline-block;
  background:transparent;border:1.6px solid}
.omk.ohalo2{border-color:var(--text2)}
.omk.owon2{border-color:var(--accent)}
.omk.olate2{border-color:var(--warn)}
.ousp{margin-left:5px;color:var(--accent);font-size:9.5px;font-weight:600;
  text-transform:uppercase;letter-spacing:.05em}
.ofacet{background:var(--bg);border:1px solid var(--line);border-radius:5px;
  margin:0 0 8px;padding:6px 0 2px}
.ohead{display:flex;flex-wrap:wrap;gap:12px;align-items:baseline;
  padding:0 12px 3px;font-size:11.5px;color:var(--text)}
.ohead b{font-family:ui-monospace,Menlo,monospace;color:var(--accent)}
.ohead .dim{color:var(--text3)}
.owin{color:var(--accent);font-family:ui-monospace,Menlo,monospace}
.osvg{width:100%;display:block}
.otop{color:var(--text);font-family:ui-monospace,Menlo,monospace}
.otoplost{color:var(--bad);font-family:ui-monospace,Menlo,monospace;
  border:1px solid var(--bad-line);background:var(--bad-bg);border-radius:4px;
  padding:0 6px;font-size:10.5px}
svg .ohalo{fill:none;stroke:var(--text2);stroke-width:1.2;opacity:.9}
.ctip .topT{color:var(--text)}
.ctip .wonT{color:var(--accent)}
.olate{color:var(--warn);font-family:ui-monospace,Menlo,monospace}
.ouuid{color:var(--text3);font-family:ui-monospace,Menlo,monospace;font-size:10.5px}
svg .om.olateM{stroke:var(--warn);stroke-width:1.8}
.ctip .lateT{color:var(--warn)}
.ozoom{display:inline-flex;align-items:center;gap:3px;margin-left:auto}
.ozoom>span,.ozoomall>span:first-child{color:var(--text3);font-size:9.5px;
  text-transform:uppercase;letter-spacing:.06em;margin-right:3px}
.ozoom button,.ozoomall button{background:var(--bg1);border:1px solid var(--line2);
  color:var(--text2);border-radius:4px;font-size:10px;padding:1px 7px;cursor:pointer;
  font-family:ui-monospace,Menlo,monospace}
.ozoom button:hover,.ozoomall button:hover{border-color:var(--line2);color:var(--accent)}
.ozoom button.on,.ozoomall button.on{background:var(--accent-bg);border-color:var(--accent-line);
  color:var(--accent)}
.ozoomall{display:flex;align-items:center;gap:4px;margin:0 0 9px}
.ozoomall .dim{color:var(--text3);font-size:10.5px;margin-left:8px}
.ospine{stroke:var(--line2);stroke-width:1.5}
.otick{stroke:var(--line2);stroke-width:1}
.ocol{stroke:var(--line);stroke-width:1}
.ocolhd{fill:var(--text2);font-size:9.5px;font-family:ui-monospace,Menlo,monospace}
.ocolhd.ocolours{fill:var(--accent-main);font-weight:600}
.oflag{stroke-width:1;opacity:.55}
.oflagp{stroke:none}
.oflagt{font-size:9px;font-family:ui-monospace,Menlo,monospace;letter-spacing:.03em}
.oflag.oopen{stroke:var(--line3)}
.oflagp.oopen{fill:var(--line3)}
.oflagt.oopen{fill:var(--text3)}
.oflag.odead{stroke:var(--orange-main)}
.oflagp.odead{fill:var(--orange-main)}
.oflagt.odead{fill:var(--orange-main)}
.oflag.ochosen{stroke:var(--accent)}
.oflagp.ochosen{fill:var(--accent-main)}
.oflagt.ochosen{fill:var(--accent-main)}

svg .om{stroke:var(--line);stroke-width:1}
svg .om.owon{stroke:var(--accent);stroke-width:1.8}
svg .om.orej{opacity:.45}
details.extcalls{margin-top:5px}
details.extcalls>summary{cursor:pointer;color:var(--accent);font-size:10.5px;
  text-transform:uppercase;letter-spacing:.05em}
details.extcalls>summary:hover{color:var(--accent)}
details.extcalls table{width:auto;border-collapse:collapse;margin-top:5px;
  font-size:11px}
details.extcalls th{color:var(--text3);font-weight:500;text-align:left;
  padding:2px 9px 2px 0;border-bottom:1px solid var(--line);white-space:nowrap}
details.extcalls td{padding:1px 9px 1px 0;color:var(--text);white-space:nowrap}
details.extcalls th.n,details.extcalls td.n{text-align:right}
details.extcalls tr.xbad td{color:var(--warn)}
.extnote{color:var(--text3);font-size:10.5px;line-height:1.6;margin-top:5px;
  max-width:760px;white-space:normal}
.dropsec{margin-top:16px;padding-top:12px;border-top:1px solid var(--line)}
.dropsh{color:var(--text3);font-size:10.5px;text-transform:uppercase;
  letter-spacing:.06em;margin-bottom:7px}
.tlmode{display:inline-flex;gap:4px;margin-left:12px}
.tlchip{padding:1px 9px;border:1px solid var(--line2);border-radius:10px;
  color:var(--text2);font-size:10.5px;text-decoration:none;text-transform:none;
  letter-spacing:0}
.tlchip:hover{border-color:var(--line2);color:var(--accent)}
.tlchip.on{background:var(--accent-bg);border-color:var(--accent-line);color:var(--accent)}
/* dispatch DAG */
.dagbar{display:flex;align-items:center;flex-wrap:wrap;gap:5px;
  padding:8px 0 10px;border-bottom:1px solid var(--line);margin-bottom:10px}
.dlab{color:var(--text3);font-size:10.5px;text-transform:uppercase;
  letter-spacing:.06em;margin:0 4px 0 10px}
.dlab:first-child{margin-left:0}
.dchip{display:inline-block;padding:2px 9px;border:1px solid var(--line2);
  border-radius:11px;color:var(--text2);font-size:11px;text-decoration:none}
.dchip:hover{border-color:var(--line2);color:var(--accent)}
.dchip.on{background:var(--accent-bg);border-color:var(--accent-line);color:var(--accent)}
.dagsum{width:100%;border-collapse:collapse;margin:2px 0 12px}
.dagsum td{border:none;border-left:2px solid var(--line);padding:1px 0 1px 10px;
  vertical-align:top}
.dagsum td:first-child{border-left:none;padding-left:0}
.dagsum b{display:block;font-size:16px;color:var(--accent);font-weight:600;
  font-family:ui-monospace,Menlo,monospace}
.dagsum span{display:block;color:var(--text3);font-size:10.5px;margin-top:1px}
.dagsum .ok{display:inline;font-size:10.5px;color:var(--accent);font-family:inherit}
.dagsum .off{color:var(--warn)}
.dagread{background:var(--bg);border:1px solid var(--accent-bg);border-radius:4px;
  color:var(--accent);font-size:11.5px;padding:6px 10px;margin:0 0 9px;line-height:1.6}
.dagread b{color:var(--accent)}
.dagread code{font-family:ui-monospace,Menlo,monospace;color:var(--accent)}
.dagread .warn{color:var(--warn)}
.dagnote{background:var(--bg);border:1px solid var(--line);border-radius:4px;
  color:var(--text2);font-size:11.5px;padding:6px 10px;margin:0 0 9px}
.dagnote code{font-family:ui-monospace,Menlo,monospace;color:var(--text)}
.dagwarn{background:var(--orange-bg);border:1px solid var(--warn-bg);border-radius:4px;
  color:var(--warn);font-size:11.5px;padding:6px 10px;margin:0 0 9px}
.dagwarn code{font-family:ui-monospace,Menlo,monospace;color:var(--warn)}
.dagctl{display:flex;align-items:center;gap:7px;margin:0 0 6px}
.dagctl button{background:var(--bg1);border:1px solid var(--line2);color:var(--text);
  border-radius:4px;font-size:11px;padding:2px 8px;cursor:pointer;
  line-height:1.5}
.dagctl button:hover{border-color:var(--line2);color:var(--accent)}
.dagctl .spd{padding:2px 6px;font-size:10px}
.dagctl .spd.on{background:var(--accent-bg);border-color:var(--accent-line);color:var(--accent)}
.dagctl input[type=range]{flex:1;accent-color:var(--primary);height:3px}
.dagt{color:var(--text2);font-size:11px;font-family:ui-monospace,Menlo,monospace;
  min-width:96px;text-align:right}
.daghint{color:var(--text3);margin-left:5px}
.dagdep{color:var(--text3);font-size:10.5px;display:flex;align-items:center;gap:4px;
  cursor:pointer;white-space:nowrap}
.dagwrap{background:var(--bg);border:1px solid var(--line);border-radius:4px;
  overflow-x:auto;padding:2px 0}
#dagsvg{width:100%;display:block}
.dlane{stroke:var(--line);stroke-width:1}
.dlanelbl{fill:var(--line3);font-size:9px;font-family:ui-monospace,Menlo,monospace}
.dtick{fill:var(--line3);font-size:9px;font-family:ui-monospace,Menlo,monospace}
.dedge{fill:none;stroke:var(--line2);stroke-width:.5;opacity:.5}
.dedge.dcrit{stroke:var(--orange-main);opacity:.85;stroke-width:.9}
.dplay{stroke:var(--accent);stroke-width:1;opacity:.8}
svg .dn{stroke-width:1}
svg .dn.pending{fill:var(--bg2);stroke:var(--line2)}
svg .dn.running{fill:var(--accent-main);stroke:var(--accent)}
svg .dn.included{fill:var(--text2);stroke:var(--text2)}
svg .dn.excluded{fill:var(--orange-line);stroke:var(--orange-main)}
svg .dn.unknown{fill:var(--bg3);stroke:var(--line2)}
svg rect.dn{fill:var(--accent-main);stroke:var(--accent-main)}
svg rect.dn.pending{fill:var(--bg3);stroke:var(--line2)}
svg .dn.crit{stroke:var(--warn);stroke-width:1.6}
.daglegend{display:flex;flex-wrap:wrap;gap:14px;padding:8px 2px 0;
  color:var(--text3);font-size:10.5px}
.daglegend span{display:flex;align-items:center;gap:5px}
.daglegend i{width:8px;height:8px;border-radius:50%;display:inline-block;
  border:1px solid}
.daglegend i.pending{background:var(--bg2);border-color:var(--line2)}
.daglegend i.running{background:var(--accent-main);border-color:var(--accent)}
.daglegend i.included{background:var(--text2);border-color:var(--text2)}
.daglegend i.excluded{background:var(--orange-line);border-color:var(--orange-main)}
.daglegend i.unknown{background:var(--bg3);border-color:var(--line2)}
.daglegend i.bundlei{background:var(--accent-main);border-color:var(--accent-main);border-radius:1px}
.daglegend i.criti{background:transparent;border-color:var(--warn);border-width:2px}
.dagx{margin:14px 0 0;padding-top:11px;border-top:1px solid var(--line)}
.dagxh{color:var(--text3);font-size:10.5px;text-transform:uppercase;
  letter-spacing:.06em;margin-bottom:6px}
.dagx table{width:100%;border-collapse:collapse;font-size:11.5px}
.dagx th{color:var(--text3);font-weight:500;text-align:left;padding:3px 9px;
  border-bottom:1px solid var(--line)}
.dagx td{padding:3px 9px;border-bottom:1px solid var(--line);color:var(--text)}
.dagx th.n,.dagx td.n{text-align:right}
.dagx tr.xbad td{background:var(--orange-bg);color:var(--warn)}
.dagx .dim{color:var(--text3)}
.dagxn{color:var(--text3);font-size:11px;line-height:1.6;margin-top:8px}
.dagbasis{color:var(--text3);font-size:11px;line-height:1.6;margin:12px 0 0;
  padding-top:9px;border-top:1px solid var(--line)}
.dagbasis b{color:var(--text2);font-weight:600}
.dagbasis code{font-family:ui-monospace,Menlo,monospace;color:var(--text2)}
/* shred-path panel */
.panel{margin:0 28px 14px;background:var(--bg);border:1px solid var(--line);
  border-radius:9px;padding:12px 15px 14px}
.panel table{width:100%;border-collapse:collapse;font-size:11.5px}
.panel th{color:var(--text3);font-weight:500;text-align:left;padding:4px 9px;
  border-bottom:1px solid var(--line);font-size:10px;text-transform:uppercase}
.panel td{padding:4px 9px;border-bottom:1px solid var(--line)}
.panel .m{font-family:ui-monospace,Menlo,monospace}
.panel .n{text-align:right}
.panel .dim{color:var(--text3)}
tr.shredgrp td{background:var(--bg);color:var(--text);font-size:11px;padding:7px 9px;
  border-top:1px solid var(--line)}
tr.shredgrp b{color:var(--accent);font-family:ui-monospace,Menlo,monospace}
tr.shredgrp .basis{display:inline;margin-left:8px}
.dtlhead .basis{display:inline-block;margin-left:10px;margin-top:0}
.panel .good{color:var(--accent)}
.panel .bad{color:var(--warn)}
.panel .none{color:var(--text3);font-size:12px;padding:6px 0 0}
.detail{border:1px solid var(--accent-main);border-top:none;border-radius:0 0 9px 9px;
  background:var(--bg);padding:12px 15px 14px}
.dtl{margin-bottom:12px}
.dtl:last-child{margin-bottom:0}
.dtlhead{color:var(--text3);font-size:10.5px;text-transform:uppercase;letter-spacing:.06em;
  margin-bottom:6px}
.detail table{width:100%;border-collapse:collapse;font-size:11.5px}
.detail th{color:var(--text3);font-weight:500;text-align:left;padding:4px 9px;
  border-bottom:1px solid var(--line);font-size:10px;text-transform:uppercase}
.detail td{padding:4px 9px;border-bottom:1px solid var(--line)}
.detail .m{font-family:ui-monospace,Menlo,monospace}
.detail .n{text-align:right}
.detail .dim{color:var(--text3)}
.none{color:var(--text3);font-size:12px;padding:6px 9px}
"""


# Ages keep counting after the page is rendered. The browser clock is not
# trusted on its own -- a machine several minutes off would show ages that
# disagree with the server's own numbers -- so we take the server's timestamp
# once at load and carry the difference as a fixed offset.
# Copy-on-hover, for every page. This used to live inside TICK_JS, which
# only the slot pages load -- so a copy control rendered anywhere else was
# inert, and the markup gave no sign of it. shell() now includes this on all
# of them.
COPY_JS = r"""
(function(){
  function flash(el, cls, label){
    var was = el.textContent;
    el.textContent = label; el.classList.add(cls);
    setTimeout(function(){ el.textContent = was; el.classList.remove(cls); }, 1100);
  }
  function legacy(text){
    var ta = document.createElement('textarea');
    ta.value = text;
    ta.style.cssText = 'position:fixed;top:-1000px;opacity:0';
    document.body.appendChild(ta); ta.select();
    var ok = false;
    try { ok = document.execCommand('copy'); } catch (e) { ok = false; }
    document.body.removeChild(ta);
    return ok;
  }
  function fallback(el, text){          // one attempt, one verdict
    var ok = legacy(text);
    flash(el, ok ? 'ok' : 'fail', ok ? 'copied' : 'failed');
  }
  function flashVal(el, cls){      // the value IS the control: keep the
    el.classList.add(cls);        // text, say it worked with colour
    setTimeout(function(){ el.classList.remove(cls); }, 900);
  }
  function copy(el){
    var text = el.dataset.c;
    if (el.classList.contains('cpv')){
      var done = function(ok){ flashVal(el, ok ? 'ok' : 'fail'); };
      if (navigator.clipboard && window.isSecureContext){
        navigator.clipboard.writeText(text).then(
          function(){ done(true); }, function(){ done(legacy(text)); });
      } else { done(legacy(text)); }
      return;
    }
    if (navigator.clipboard && window.isSecureContext){
      navigator.clipboard.writeText(text).then(
        function(){ flash(el, 'ok', 'copied'); },
        function(){ fallback(el, text); });
    } else {
      fallback(el, text);
    }
  }
  document.addEventListener('click', function(ev){
    var el = ev.target.closest('.cp, .cpv');
    if (!el) return;
    ev.preventDefault(); ev.stopPropagation();
    copy(el);
  });
  document.addEventListener('keydown', function(ev){
    if (ev.key !== 'Enter' && ev.key !== ' ') return;
    var el = ev.target.closest && ev.target.closest('.cp, .cpv');
    if (!el) return;
    ev.preventDefault(); ev.stopPropagation();
    copy(el);
  });
})();
"""


TICK_JS = """
(function(){
  var skew = __SERVER_NOW__ * 1000 - Date.now();   // server clock minus ours
  var nodes = [];
  // Re-scanned rather than captured once: swapping the panel replaces these
  // nodes, and a captured list would keep ticking elements no longer on screen.
  function rescan(){ nodes = [].slice.call(document.querySelectorAll('.age[data-t]')); }
  window.__simbenchAges = function(){ rescan(); tick(); };
  function fmt(s){
    if (s < 0) return 'now';
    var d = Math.floor(s/86400), h = Math.floor(s%86400/3600),
        m = Math.floor(s%3600/60), sec = s%60;
    if (d) return d+'d '+h+'h';
    if (h) return h+'h '+m+'m';
    if (m) return m+'m '+sec+'s';
    return sec+'s';
  }
  function tick(){
    if (!nodes.length) rescan();
    var now = (Date.now() + skew) / 1000;
    for (var i = 0; i < nodes.length; i++){
      var n = nodes[i], suffix = n.dataset.suffix;
      if (suffix === undefined){
        // whatever trailed the server's number, usually ' ago'
        suffix = n.dataset.suffix = (n.textContent.match(/(\\s*ago)$/) || ['',''])[1];
      }
      n.textContent = fmt(Math.floor(now - (+n.dataset.t))) + suffix;
    }
  }
  rescan();
  tick();
  setInterval(function(){ rescan(); tick(); }, 1000);
  // a backgrounded tab throttles timers; resync the moment it comes back
  document.addEventListener('visibilitychange', function(){
    if (!document.hidden) tick();
  });
})();

// Tooltips for [data-tip]. Deliberately not a CSS popover: these live inside
// .strip, which is overflow:auto in both axes and would clip an absolutely
// positioned child. A fixed-position node attached to <body> escapes that.
(function(){
  var box = null;
  function hide(){
    if (box) { box.remove(); box = null; }
    unmute();
  }
  var muted = null;      // ancestor whose native title we suppressed
  function unmute(){
    if (muted) { muted.el.title = muted.title; muted = null; }
  }
  function show(el){
    hide();
    var tip = el.getAttribute('data-tip');
    if (!tip) return;
    // The chip carries its own title=. Left alone the browser pops it a second
    // later, on top of this tooltip. Suppress it while we are showing ours.
    var owner = el.closest('[title]');
    if (owner && owner.title) {
      muted = {el: owner, title: owner.title};
      owner.title = '';
    }
    box = document.createElement('div');
    box.className = 'tipbox';
    box.textContent = tip;
    document.body.appendChild(box);
    var r = el.getBoundingClientRect();
    var w = box.offsetWidth, h = box.offsetHeight;
    // prefer below-right, but stay inside the viewport
    var left = Math.min(Math.max(8, r.left), window.innerWidth - w - 8);
    var top = r.bottom + 8;
    if (top + h > window.innerHeight - 8) top = Math.max(8, r.top - h - 8);
    box.style.left = left + 'px';
    box.style.top = top + 'px';
  }
  document.addEventListener('mouseover', function(ev){
    var el = ev.target.closest && ev.target.closest('[data-tip]');
    if (el) show(el);
  });
  document.addEventListener('mouseout', function(ev){
    var el = ev.target.closest && ev.target.closest('[data-tip]');
    if (el) hide();
  });
  document.addEventListener('focusin', function(ev){
    var el = ev.target.closest && ev.target.closest('[data-tip]');
    if (el) show(el);
  });
  document.addEventListener('focusout', hide);
  window.addEventListener('scroll', hide, true);
  document.addEventListener('keydown', function(ev){
    if (ev.key === 'Escape') hide();
  });
})();

// Round rows expand in place. Everything is already in the DOM, so opening a
// round is a class change rather than a navigation; the URL is kept in step
// with replaceState so a link still deep-links, without costing a reload.
(function(){
  function setOpen(row, open){
    var d = document.querySelector('.detail[data-round="' + row.dataset.round + '"]');
    row.classList.toggle('open', open);
    row.setAttribute('aria-expanded', open ? 'true' : 'false');
    var chev = row.querySelector('.chev');
    if (chev) chev.innerHTML = open ? '&minus;' : '+';
    if (d) d.hidden = !open;
  }
  function toggle(row){
    var open = !row.classList.contains('open');
    document.querySelectorAll('.rnd.open').forEach(function(o){
      if (o !== row) setOpen(o, false);
    });
    setOpen(row, open);
    try {
      var u = new URL(window.location.href);
      if (open) u.searchParams.set('round', row.dataset.round);
      else u.searchParams.delete('round');
      history.replaceState(null, '', u);
    } catch (e) { /* deep-linking is a nicety, not a requirement */ }
  }
  document.addEventListener('click', function(ev){
    if (ev.target.closest('.cp') || ev.target.closest('.info')) return;
    var row = ev.target.closest('.rnd');
    if (row) toggle(row);
  });
  document.addEventListener('keydown', function(ev){
    if (ev.key !== 'Enter' && ev.key !== ' ') return;
    var row = ev.target.closest && ev.target.closest('.rnd');
    if (row) { ev.preventDefault(); toggle(row); }
  });
})();

"""


# Within one leader window the header, the 30-day strip and the window bar are
# identical for all four slots and all five tabs -- only the panel below them
# changes. So a click there re-fetches just that panel and swaps it in, and the
# other nineteen combinations are pulled in the background afterwards. Once the
# window is warm, moving between its slots and tabs costs nothing.
#
# The links stay real hrefs and the handler still serves the whole page, so
# with JavaScript off, or if a fetch fails, navigation simply falls back to
# what it always did.
WINRATE_JS = r'''
(function(){
  // Open on arrival, but still fetched rather than inlined: three relay queries
  // behind a Grafana proxy should not hold up the rest of the page, and the
  // result is cached server-side so reopening is free.
  var box = document.getElementById('winratebox');
  if (!box) return;
  function load(){
    var body = box.querySelector('.winratebody');
    if (!box.open || !body || body.dataset.loaded !== '0') return;
    body.dataset.loaded = '1';
    fetch('/winrate' + location.search)
      .then(function(r){ return r.text(); })
      .then(function(t){ body.innerHTML = t; })
      .catch(function(e){
        body.dataset.loaded = '0';
        body.innerHTML = '<div class="err">could not load: ' + e + '</div>';
      });
  }
  box.addEventListener('toggle', load);
  load();
  // the history toggle under the table: fetched on first open, then shown
  // and hidden without another request
  box.addEventListener('click', function(ev){
    var b = ev.target.closest && ev.target.closest('.wr-histbtn');
    if (!b) return;
    var h = b.nextElementSibling;
    if (!h) return;
    var open = h.hidden;
    h.hidden = !open;
    b.setAttribute('aria-expanded', open ? 'true' : 'false');
    if (!open || h.dataset.loaded !== '0') return;
    h.dataset.loaded = '1';
    h.innerHTML = '<div class="none">loading the last 24 hours\u2026</div>';
    fetch('/winrate/history' + location.search)
      .then(function(r){ return r.text(); })
      .then(function(t){ h.innerHTML = t; })
      .catch(function(e){
        h.dataset.loaded = '0';
        h.innerHTML = '<div class="err">could not load: ' + e + '</div>';
      });
  });
})();
'''

PERF_JS = r'''
(function(){
  // The body is fetched rather than inlined: three cross-store queries should
  // not be on the critical path of every load.
  //
  // load() is bound to toggle AND called once, so the panel works whether it
  // is rendered collapsed or open. It used to bind toggle only, which was
  // right while this lived collapsed on the slot explorer and silently wrong
  // the moment the health page rendered it open -- no toggle event ever
  // fires for a box that arrives open, so it sat on "opening..." forever.
  var box = document.getElementById('perfbox');
  if (!box) return;
  function load(){
    var body = box.querySelector('.perfbody');
    if (!box.open || !body || body.dataset.loaded !== '0') return;
    body.dataset.loaded = '1';
    body.innerHTML = '<div class="none">loading&hellip;</div>';
    fetch('/perf' + location.search)
      .then(function(r){ return r.text(); })
      .then(function(t){ body.innerHTML = t; })
      .catch(function(e){
        body.dataset.loaded = '0';
        body.innerHTML = '<div class="err">could not load: ' + e + '</div>';
      });
  }
  box.addEventListener('toggle', load);
  load();
})();
'''

NAV_JS = r"""
(function(){
  var view = document.getElementById('view');
  if (!view || !window.fetch || !window.history || !history.pushState) return;

  var cache = new Map();          // url -> html of #view
  var inflight = new Map();       // url -> promise, so a click never duplicates
                                  // a prefetch already in the air
  var current = location.pathname + location.search;
  cache.set(key(current), view.innerHTML);

  function key(u){
    // `round` only opens a row, which is done in the DOM, so two URLs that
    // differ by it share one rendering.
    try {
      var url = new URL(u, location.origin);
      url.searchParams.delete('round');
      return url.pathname + '?' + url.searchParams.toString();
    } catch (e) { return u; }
  }
  function sameWindow(u){
    try {
      var a = new URL(u, location.origin), b = new URL(location.href);
      return a.pathname === b.pathname &&
             a.searchParams.get('win') === b.searchParams.get('win') &&
             a.searchParams.get('win') !== null;
    } catch (e) { return false; }
  }
  function fetchView(u){
    var k = key(u);
    if (cache.has(k)) return Promise.resolve(cache.get(k));
    if (inflight.has(k)) return inflight.get(k);
    var sep = u.indexOf('?') === -1 ? '?' : '&';
    var p = fetch(u + sep + 'partial=1', {headers: {'X-Partial': '1'}})
      .then(function(r){
        if (!r.ok) throw new Error('http ' + r.status);
        return r.text();
      })
      .then(function(html){ cache.set(k, html); inflight.delete(k); return html; })
      .catch(function(err){ inflight.delete(k); throw err; });
    inflight.set(k, p);
    return p;
  }

  // innerHTML never runs a <script>, and the DAG panel ships one. Re-create
  // them so the panel wires itself up exactly as it does on a full load.
  function runScripts(root){
    var list = [].slice.call(root.querySelectorAll('script'));
    for (var i = 0; i < list.length; i++){
      var old = list[i];
      if (old.type && old.type !== 'text/javascript') continue;   // JSON payloads
      var s = document.createElement('script');
      if (old.src) s.src = old.src; else s.textContent = old.textContent;
      old.parentNode.replaceChild(s, old);
    }
  }

  function markSelection(u){
    var slot = new URL(u, location.origin).searchParams.get('slot');
    document.querySelectorAll('.winbar ~ .strip .chip.sm[data-slot]')
      .forEach(function(c){
        c.classList.toggle('on', c.dataset.slot === slot);
      });
  }

  function show(u, push){
    return fetchView(u).then(function(html){
      view.innerHTML = html;
      runScripts(view);
      markSelection(u);
      if (window.__simbenchAges) window.__simbenchAges();
      var slot = new URL(u, location.origin).searchParams.get('slot');
      document.title = 'simbench' + (slot ? ' · slot ' + slot : '');
      if (push) history.pushState({v: 1}, '', u);
      current = u;
      view.classList.remove('loading');
    }).catch(function(){
      // one failure and we stop pretending: hand the click back to the browser
      window.location.href = u;
    });
  }

  document.addEventListener('click', function(ev){
    if (ev.defaultPrevented || ev.button || ev.metaKey || ev.ctrlKey ||
        ev.shiftKey || ev.altKey) return;
    if (ev.target.closest('.cp')) return;               // copy buttons
    var a = ev.target.closest('a');
    if (!a || a.target || a.hasAttribute('download')) return;
    var href = a.getAttribute('href');
    if (!href || href.charAt(0) !== '/') return;
    var isSlot = !a.closest('.tabs') && !!a.closest('.winbar ~ .strip');
    if (!isSlot && !a.closest('.tabs')) return;
    if (!sameWindow(href)) return;
    // A slot chip is rendered without a tab, so following it verbatim would
    // drop whoever is on the dag tab back to rounds every time they step to
    // the next slot. Carry the current tab across instead: the point of this
    // is moving freely in both directions.
    if (isSlot) {
      try {
        var t = new URL(href, location.origin), now = new URL(location.href);
        // The hrefs were rendered when some other slot was selected, and the
        // selected chip's own href deliberately drops `slot`. After a swap
        // that stale href would navigate to "no slot selected", so the chip's
        // identity comes from data-slot, which is always right.
        if (a.dataset.slot) t.searchParams.set('slot', a.dataset.slot);
        if (!t.searchParams.get('tab') && now.searchParams.get('tab')) {
          t.searchParams.set('tab', now.searchParams.get('tab'));
          if (now.searchParams.get('src'))
            t.searchParams.set('src', now.searchParams.get('src'));
        }
        href = t.pathname + '?' + t.searchParams.toString();
      } catch (e) { /* fall through with the literal href */ }
    }
    ev.preventDefault();
    if (key(href) === key(current)) return;
    if (!cache.has(key(href))) view.classList.add('loading');
    show(href, true);
  });

  window.addEventListener('popstate', function(){
    show(location.pathname + location.search, false);
  });

  // Warm the rest of the window: every tab of every slot in it. Two at a time
  // and only once the page is idle, so the view the user is actually looking
  // at never waits behind a prefetch.
  var TABS = ['', 'compare', 'timeline', 'offers', 'dag', 'missing', 'logs'];
  function prefetchAll(){
    var here = new URL(location.href);
    var win = here.searchParams.get('win');
    if (!win) return;
    // Carried explicitly: a prefetched URL without it would be answered by
    // the cookie and cached under a key that does not say which builder.
    var pdep = here.searchParams.get('dep');
    var dq = pdep ? 'dep=' + encodeURIComponent(pdep) + '&' : '';
    var slots = [].slice.call(
      document.querySelectorAll('.winbar ~ .strip .chip.sm[data-slot]'))
      .map(function(c){ return c.dataset.slot; });
    var queue = [];
    slots.forEach(function(s){
      TABS.forEach(function(t){
        queue.push('/?' + dq + 'win=' + win + '&slot=' + s
                   + (t ? '&tab=' + t : ''));
      });
    });
    queue = queue.filter(function(u){ return !cache.has(key(u)); });
    var active = 0;
    function pump(){
      while (active < 2 && queue.length){
        active++;
        fetchView(queue.shift())
          .catch(function(){})
          .then(function(){ active--; pump(); });
      }
    }
    pump();
  }
  if ('requestIdleCallback' in window) requestIdleCallback(prefetchAll, {timeout: 2500});
  else setTimeout(prefetchAll, 1200);
})();
"""


def rounds_tag(entry):
    """"won" is per ROUND, so say how many.

    A slot runs several auction rounds and each is won or lost on its own, so
    "we produced this slot" collapsed a slot where we took one round of eight
    into the same label as one where we took all eight -- and measured over
    seven days both really happen. The denominator is the rounds the relay
    echoed a winner for, which is what there was to win."""
    won, total = entry.get("won_rounds", 0), entry.get("rounds", 0)
    if not total:
        # we competed, but the relay never echoed a winner for any round
        return '<span class="dimc">no rounds echoed</span>'
    if not won:
        return '<span class="lostc">0/%d rounds</span>' % total
    cls = "allc" if won == total else "okc"
    return '<span class="%s">%d/%d rounds</span>' % (cls, won, total)


# ----------------------------------------------------- who actually grades us
#
# A validator either considers our offers or rejects every one of them with
# `builder_not_eligible`. That verdict exists ONLY in the relay's own table --
# bifrost_miniblocks records what we sent, never what was made of it -- so a
# slot on an ineligible connector looks completely normal in our data right up
# to the point where it is never won.
#
# This is what people mean by "mock": a connector that never grades us. It is
# NOT the same thing as a mock BUILDER. A shadow builder id submits alongside
# ours on every validator and is rejected on all of them, so it cannot be used
# to tell mock validators from real ones, and it writes nothing to our own
# tables at all -- there is no dashboard view "of" it to switch to.

ELIG_HOURS = int(os.environ.get("ELIGIBILITY_HOURS", "24"))
_elig_cache = {}
_elig_lock = threading.Lock()


def connector_eligibility():
    """connector -> {"submitted", "ineligible", "graded"}, or None.

    None means the question could not be asked, which is different from "no
    connector grades us" and is shown differently."""
    key = dkey()
    now = time.monotonic()
    with _elig_lock:
        hit = _elig_cache.get(key)
    if hit and now - hit[0] < 900:
        return hit[1]
    ours = (dep().get("relay_builder") or "").replace("'", "")
    if not (RELAY_URL and RELAY_DS_UID and ours):
        return None
    try:
        _, rows = relay(
            "SELECT connector_identity AS c,"
            " countIf(event = 'submitted') AS subs,"
            " countIf(event = 'offer_rejected'"
            "         AND reason = 'builder_not_eligible') AS bad,"
            " countIf(event = 'round_chosen') AS won"
            " FROM relay.mini_block_events"
            f" WHERE timestamp >= now() - INTERVAL {ELIG_HOURS} HOUR"
            f"   AND builder_id = '{ours}'"
            " GROUP BY c")
    except Exception:
        return None
    out = {}
    for c, subs, bad, won in rows:
        subs, bad, won = ch_int(subs), ch_int(bad), ch_int(won)
        share = (bad / subs) if subs else 1.0
        out[c] = {"submitted": subs, "ineligible": bad, "won": won,
                  "share": share,
                  # NOT "at least one got through". Measured on a live range,
                  # one connector had 16,211 of 16,212 rejected as ineligible
                  # -- a single stray row, which a bad < subs test reads as
                  # "grades us" and reports beside a connector with zero
                  # rejections and real wins. A blanket rejection is the thing
                  # being detected, so the test is whether MOST of what we send
                  # is refused outright.
                  "graded": subs > 0 and share < 0.5}
    with _elig_lock:
        if len(_elig_cache) > 6:
            _elig_cache.clear()
        _elig_cache[key] = (now, out)
    return out


def grade_filter(windows, mode):
    """Drop windows whose leader never grades us. Unknown connectors are KEPT:
    absence of evidence is not evidence of ineligibility."""
    elig = connector_eligibility()
    if mode != "graded" or not elig:
        return windows, elig
    return ([w for w in windows if (elig.get(w["leader"]) or {}).get("graded")],
            elig)


def grade_chips(mode, sel_win, sel_slot, elig, shown, total):
    graded = sum(1 for v in (elig or {}).values() if v["graded"])
    if elig is None:
        return ('<span class="gradenote" data-tip="The relay is the only place '
                "a rejection reason exists, and it is not reachable from here. "
                'Every connector is shown.">connector grading unknown</span>')
    if not graded:
        return ('<span class="gradenote warn" data-tip="Every connector '
                "rejected all of our offers with builder_not_eligible over the "
                "last "
                f'{ELIG_HOURS}h.">no connector is grading our offers</span>')
    def chip(key, label):
        q = f"grade={key}" if key != "all" else ""
        if sel_win is not None:
            q += f"&win={sel_win}"
        if sel_slot is not None:
            q += f"&slot={sel_slot}"
        return (f'<a class="gradechip{" on" if mode == key else ""}" '
                f'href="{dhref(q)}">{label}</a>')
    return ('<span class="gradesel">'
            + chip("all", "all connectors")
            + chip("graded", f"grading us ({graded})")
            + (f'<span class="dim">{shown} of {total} windows</span>'
               if mode == "graded" else "")
            + "</span>")

def _leader_grade(leader):
    """Say when a window's connector never grades us, so an unwinnable slot is
    not read as one we lost."""
    elig = connector_eligibility()
    if not elig:
        return ""
    e = elig.get(leader)
    if e is None or e["graded"]:
        return ""
    return ('<span class="warnpill" tabindex="0" data-tip="Over the last '
            f'{ELIG_HOURS}h the relay rejected {e["ineligible"]:,} of our '
            f'{e["submitted"]:,} offers to this connector '
            f'({100 * e["share"]:.2f}%) with builder_not_eligible. Nothing we '
            'send here is being considered.">not grading us</span>')


def strip_html(windows, sel_win, sel_slot, grade='all'):
    """One chip per leader window, newest at the left.

    Filtered FIRST: run boundaries, chips and every total below are derived
    from this list, so filtering later would leave the counts describing
    windows that are no longer on screen."""
    total_windows = len(windows)
    windows, elig = grade_filter(windows, grade)
    if not windows:
        return ('<div class="striphead"><span class="cap">leader windows</span>'
                + grade_chips(grade, sel_win, sel_slot, elig, 0, total_windows)
                + '</div><div class="err">no leader window in the last 30 days '
                  "is on a connector that grades our offers</div>")
    # The strip is newest-first, so a chip whose run differs from the chip to
    # its LEFT is where that run began. Marking the boundary makes deploys
    # navigable: 21 runs across ~700 windows is otherwise invisible scrolling.
    seen_runs = []
    for i, w in enumerate(windows):
        newer = windows[i - 1]["run_id"] if i else None
        w["run_starts_here"] = bool(w["run_id"]) and w["run_id"] != newer
        if w["run_starts_here"]:
            seen_runs.append(w)

    def chip(w):
        on = w["win"] == sel_win
        href = dhref() if on else dhref(f"win={w['win']}")
        cls = ("chip" + (" on" if on else "") + (" won" if w["won"] else "")
               + (" runstart" if w.get("run_starts_here") else ""))
        return (f'<a class="{cls}" href="{href}" '
                f'title="{html.escape(w["ts"][:19])} UTC &mdash; leader '
                f'{html.escape(w["leader"])} &mdash; '
                f'{w["won_rounds"]}/{w["rounds"]} rounds won across '
                f'{w["won"]}/{len(w["slots"])} slots &mdash; run '
                f'{html.escape(w["run_id"] or "?")}'
                + (f' started {html.escape((w.get("run_started") or "")[:19])} '
                   f'UTC, {w.get("run_slots", 0)} slots'
                   if w.get("run_started") else "")
                + (f', this window {int(w["run_age"] // 60)}m in'
                   if w.get("run_age") is not None else "")
                + '">'
                f'<div class="slot">{w["win"]}<span class="n">'
                f'&ndash;{str(w["win"] + WINDOW - 1)[-2:]}</span>{copy_btn(w["win"])}</div>'
                f'<div class="ageline">{age_html(w["ts"])}</div>'
                f'<div class="meta">{html.escape(short_id(w["leader"]))}'
                f'{" &#9888;" if w["leader_split"] else ""}</div>'
                + (f'<div class="runmark" id="run-{html.escape(short_run(w["run_id"]))}">'
                   f'run starts here</div>' if w.get("run_starts_here") else "")
                + f'<div class="runline">run {html.escape(short_run(w["run_id"]))}'
                + (' <span class="warn">&#9888;</span>' if w["run_split"] else "")
                + (f'<span class="coldpill" tabindex="0" data-tip="{cold_why(w)}"'
                   f">cold</span>" if w.get("run_cold") else "")
                + "</div>"
                + f'<div class="tag">{rounds_tag(w)}</div></a>')

    chips = "".join(chip(w) for w in windows)
    slots = sum(len(w["slots"]) for w in windows)
    won = sum(w["won"] for w in windows)
    # Rounds first, slots second: a bare "27 won" was slots, which reads
    # like 27 whole blocks when most of those slots were one round of eight.
    won_rounds = sum(w.get("won_rounds", 0) for w in windows)
    rounds = sum(w.get("rounds", 0) for w in windows)
    leaders = len({w["leader"] for w in windows if w["leader"]})
    return (f'<div class="striphead"><span class="cap">leader windows</span>'
            f'<span class="sub">{len(windows)} windows &middot; {slots} slots contested '
            f'&middot; <b class="okc">{won_rounds:,}/{rounds:,} rounds won</b>'
            f'<span class="dimc"> across {won} slots</span> &middot; {leaders} leaders '
            f'&middot; last 30d on <code>{dep()["builder"]}</code></span>'
            + grade_chips(grade, sel_win, sel_slot, elig, len(windows),
                          total_windows)
            + f'<span class="hint">newest at the left &mdash; scroll right for '
              f'older</span>'
            f'</div>{runbar(seen_runs)}<div class="strip">{chips}</div>'
            + window_html(windows, sel_win, sel_slot))


def runbar(run_starts):
    """One jump target per builder run, newest first.

    run_id changes on every restart, so these are the deploy boundaries. The
    strip is long -- hundreds of windows -- and a run change is exactly the
    thing you want to land on when a metric shifts."""
    if len(run_starts) < 2:
        return ""
    items = "".join(
        f'<a class="runjump{" cold" if w.get("run_cold") else ""}" '
        f'href="#run-{html.escape(short_run(w["run_id"]))}" '
        f'title="{html.escape(w["run_id"])} &mdash; first window {w["win"]}, '
        f'{w.get("run_slots", 0)} slots">'
        f'{html.escape(short_run(w["run_id"]))}'
        f'<span class="rj">{ago(w["ts"])}</span></a>'
        for w in run_starts)
    return ('<div class="runbar"><span class="cap">builder runs</span>'
            f'<span class="sub">{len(run_starts)} in the strip &middot; newest '
            "first &middot; jump to where each began</span>"
            f'<div class="runjumps">{items}</div></div>')


def window_html(windows, sel_win, sel_slot):
    """The expansion under the strip: the individual slots of the open window."""
    if sel_win is None:
        return ""
    win = next((w for w in windows if w["win"] == sel_win), None)
    if win is None:
        return (f'<div class="err">window {sel_win} is not in the produced list</div>')
    missing = WINDOW - len(win["slots"])
    def slotchip(s):
        on = s["slot"] == sel_slot
        href = (dhref(f"win={sel_win}") if on
                else dhref(f"win={sel_win}&slot={s['slot']}"))
        cls = "chip sm" + (" on" if on else "") + (" won" if s["won"] else "")
        return (f'<a class="{cls}" href="{href}" data-slot="{s["slot"]}">'
                f'<div class="slot">{s["slot"]}{copy_btn(s["slot"])}</div>'
                f'<div class="ageline">+{s["slot"] - sel_win} &middot; '
                f'{age_html(s["ts"])}</div>'
                + f'<div class="tag">{rounds_tag(s)} '
                f'&middot; {s["offers"]} offers</div></a>')

    return (f'<div class="winbar"><span class="cap hascp">window {sel_win}'
            f'{copy_btn(sel_win)}</span>'
            f'<span class="sub">slots {sel_win}&ndash;{sel_win + WINDOW - 1} &middot; '
            f'{len(win["slots"])} contested &middot; '
            f'<b class="okc">{win["won_rounds"]}/{win["rounds"]} rounds won</b>'
            f'<span class="dimc"> across {win["won"]}/{len(win["slots"])} slots</span>'
            + (f' &middot; <span class="warn">{missing} with no offers from us</span>'
               if missing else "")
            + f'</span><span class="sub hascp">leader '
              f'<code>{html.escape(win["leader"])}</code>{copy_btn(win["leader"])}'
            + _leader_grade(win["leader"])
            + ('<span class="warn"> &#9888; more than one leader identity in this '
               'window</span>' if win["leader_split"] else "")
            + f'</span></div><div class="strip sub2">'
            + "".join(slotchip(s) for s in win["slots"]) + "</div>")


# ------------------------------------------------------- metrics reference

# Every threshold below carries a PROVENANCE, because they are not equally
# trustworthy and reviewers need to know which is which:
#   code        forced by the source -- a slot is 400ms, the replay pool is 8
#   measured    taken from this deployment's own distribution
#   provisional an inference that has NOT been validated against an SLO or an
#               incident. These are the ones to argue with.
DOC_WINDOW_H = 24

def _doc(panel, name, meas, field, meaning, good, amber, red, prov, gotcha):
    return {"panel": panel, "name": name, "meas": meas, "field": field,
            "meaning": meaning, "good": good, "amber": amber, "red": red,
            "prov": prov, "gotcha": gotcha}


# `name` matches the health cell label exactly, so the header tooltip and the
# reference page are rendered from one source and cannot drift.
METRIC_DOCS = [
 _doc("health", "building", None, None,
  "Count of sim-extend + sim-commit points in the last 20 minutes. The only "
  "honest liveness signal: a status heartbeat keeps ticking on a stalled "
  "builder, but work does not.",
  "any non-zero count", "0 over a whole leader window", "0 for hours",
  "provisional",
  "Work is bursty by leader window, so a short zero run is normal. Nobody has "
  "pinned how long a zero run must be before it counts as a stall."),
 _doc("health", "connector feed", None, None,
  "Connector-status log lines whose slot attribute is non-zero. An idle "
  "connector still reports the live chain head, so this is the feed health "
  "signal.",
  "live_slot &gt; 0", "&mdash;", "live_slot 0 across all identities",
  "code",
  "active (leader_state != Inactive) is NOT the health signal -- it only rises "
  "while a served validator is leading, so active=0 is normal off-window and "
  "must not be read as a fault."),
 _doc("health", "topology", None, None,
  "Connector and relay counts from builder-network-status lines over 10 "
  "minutes.",
  "one stable pair matching the deployed topology",
  "more than one distinct pair in 10m (flapping)",
  "a sustained drop below the deployed count",
  "provisional",
  "There is no deployed-topology value wired in, so this cannot tell a "
  "legitimate scale-down from a degradation. It only flags instability."),
 _doc("health", "scheduler", None, None,
  "Peak scheduler pool depth over 6 hours, with how many samples were busy.",
  "any non-zero peak; 0 between leader windows is the normal resting state",
  "&mdash;", "peak 0 across the whole 6h span",
  "provisional",
  "The pool only fills during a leader window -- measured over an hour it is "
  "non-zero in about 6 of 360 samples. Judging it over 15 minutes flagged "
  "amber almost permanently, so the window has to span several windows."),
 _doc("health", "event ingest", None, None,
  "Seconds between the newest bifrost_events row for this instance and now.",
  "under 60 s", "&gt; 60 s", "&gt; 300 s",
  "provisional",
  "Always read against the best peer instance shown alongside: a global "
  "ClickHouse stall and a single-instance stall look identical otherwise."),
 _doc("health", "last restart", None, None,
  "Most recent builder reconnect to the local sim on 127.0.0.1, which is the "
  "restart signature.",
  "hours to days ago",
  "minutes ago -- caches are cold and timings are not comparable",
  "repeated restarts in a short span (crash loop)",
  "provisional",
  "A restart is not itself a fault; it is context. Slot timings taken shortly "
  "after one ran against a cold program cache and account overlay."),
 _doc("extends", "body_us", "sim-extend", "body_us",
  "The extend itself: sanitize, check, DAG execute, and the commit of account "
  "diffs into the round overlay. Wall time on the mutation lane.",
  "at or below the observed p90", "&gt; 25 ms", "&gt; 47 ms",
  "provisional",
  "47 ms is roughly one slot at 400 ms across the ~8 extends a round runs, so "
  "it is order-of-magnitude reasoning rather than a measured limit. Observed "
  "p99 is far below it."),
 _doc("extends", "queue_us", "sim-extend", "queue_us",
  "Wait before the work, on the single pinned mutation thread behind a "
  "bounded(1) channel shared with commit. Contention, not work.",
  "tens of microseconds", "&gt; 1 ms", "&gt; 5 ms",
  "provisional",
  "Refused extends never reach the worker and emit no datapoint at all, so "
  "queue_us understates contention by construction."),
 _doc("extends", "exec_wall_us", "sim-extend", "exec_wall_us",
  "Wall time of the DAG execution inside the extend.",
  "close to body_us", "&mdash;", "&mdash;",
  "measured",
  "Read as a ratio against body_us: a large gap means time went to "
  "sanitize/check/overlay rather than execution."),
 _doc("extends", "program_cache_us", "sim-extend", "program_cache_us",
  "Program-cache time accumulated across replay workers.",
  "microseconds", "&mdash;", "&mdash;",
  "code",
  "Accumulated across workers, so it is CPU time and can exceed wall clock. "
  "Read against exec_wall_us as a ratio; never subtract from body_us."),
 _doc("commits", "body_us", "sim-commit", "body_us",
  "Commit wall time. SIZE-CONFOUNDED: a commit of 400 orders is not slow "
  "relative to one of 40, it is bigger.",
  "n/a -- do not threshold raw", "&mdash;", "&mdash;",
  "code",
  "Never threshold this directly. Normalize by replayed; see per-order."),
 _doc("commits", "per-order (body_us / replayed)", None, None,
  "The size-matched commit cost. This is the number to threshold.",
  "111-149 us/order per the ops runbook",
  "&gt; 149 us/order", "&gt; 300 us/order",
  "provisional",
  "On this deployment only 32% of commits land inside the quoted band and p50 "
  "sits at 146, right on its upper edge -- so either the band is a p50 target "
  "we barely meet, or it is stale. This one most needs a second opinion."),
 _doc("commits", "replayed", "sim-commit", "replayed",
  "ORDER COUNT for the commit. Not a latency, despite the name.",
  "n/a", "&mdash;", "&mdash;",
  "code", "Used as the denominator for per-order cost."),
 _doc("shreds", "total_time_ms", "shred_insert_is_full", "total_time_ms",
  "Slot completion time, measured per node from its own first shred.",
  "at or below ~400 ms, one slot", "&gt; 600 ms", "&gt; 1000 ms",
  "provisional",
  "A slot is 400 ms, so sustained completion above that means falling behind. "
  "Never compare across a restart or deploy."),
 _doc("shreds", "sim - leader delta", None, None,
  "Our simulator's timestamp minus the leader's, per slot, per stage.",
  "at or below 0 -- we saw it no later than the leader",
  "&gt; 0 (we are later)", "&gt; 50 ms",
  "provisional",
  "Joined on slot, never on time. An absent leader column is a reporting gap, "
  "not a slow node."),
]

DOC_BY_NAME = {d["name"]: d for d in METRIC_DOCS}


_doc_cache = {"at": 0.0, "data": None}


def doc_baselines():
    """Live p50/p90/p99 for every documented field, so the proposed cutoffs can
    be judged against what this deployment actually does."""
    now = time.monotonic()
    hit = _doc_cache.get(dkey())
    if hit and now - hit["at"] < 600:
        return hit["data"]
    out = {}
    wanted = {}
    for d in METRIC_DOCS:
        if d["meas"] and d["field"]:
            wanted.setdefault(d["meas"], []).append(d["field"])
    for meas, fields in wanted.items():
        try:
            sel = ", ".join(
                f'percentile("{f}",50), percentile("{f}",90), percentile("{f}",99), '
                f'max("{f}"), count("{f}")' for f in fields)
            cols, rows = influx(
                f'SELECT {sel} FROM "{meas}" WHERE "host_id" = {dep()["sim"]!r} '
                f"AND time > now() - {DOC_WINDOW_H}h")
            if not rows:
                continue
            row = rows[0]
            for i, f in enumerate(fields):
                base = 1 + i * 5
                out[(meas, f)] = {
                    "p50": row[base], "p90": row[base + 1], "p99": row[base + 2],
                    "max": row[base + 3], "n": row[base + 4]}
        except Exception:
            continue
    # the derived one: per-order commit cost, computed per datapoint
    try:
        _, rows = influx(f'SELECT "body_us","replayed" FROM "sim-commit" '
                         f'WHERE "host_id" = {dep()["sim"]!r} AND time > now() - {DOC_WINDOW_H}h')
        per = sorted(r[1] / r[2] for r in rows if r[1] and r[2])
        if per:
            pick = lambda p: per[min(len(per) - 1, int(round(p / 100 * (len(per) - 1))))]
            out[("derived", "per_order")] = {
                "p50": pick(50), "p90": pick(90), "p99": pick(99),
                "max": per[-1], "n": len(per),
                "in_band": sum(1 for x in per if 111 <= x <= 149)}
    except Exception:
        pass
    _doc_cache.update(at=now, data=out)
    return out


PROV = {"code": ("prov-code", "from code"),
        "measured": ("prov-meas", "measured"),
        "provisional": ("prov-prov", "PROVISIONAL")}


def reference_page():
    base = doc_baselines()
    # the health header already measures three of these; reuse rather than
    # claiming they cannot be measured
    live_health = {}
    try:
        h = health_probe()
        if h["work"]["ok"]:
            v = h["work"]["v"]
            live_health["building"] = (
                f'extend {v["sim-extend"]:,} &middot; commit {v["sim-commit"]:,} '
                f'&middot; ctx {v["sim-context"]:,} &middot; probe '
                f'{v["sim-probe"]:,} in {WORK_WINDOW_MIN}m')
        if h["connector"]["ok"]:
            v = h["connector"]["v"]
            live_health["connector live_slot"] = (
                f'live_slot {v["live_slot"]}/{v["total"]} &middot; active '
                f'{v["active"]} (10m)')
        if h["ingest"]["ok"] and h["ingest"]["v"]:
            mine = next((x for x in h["ingest"]["v"]
                         if x["instance"] == dep()["instance"]), None)
            peers = ", ".join(f'{x["instance"]} {x["lag"]}s'
                              for x in h["ingest"]["v"][:3])
            if mine:
                live_health["event ingest lag"] = (
                    f'{mine["lag"]}s for {html.escape(dep()["instance"])} &middot; '
                    f"peers: {html.escape(peers)}")
    except Exception:
        pass

    # `replayed` is an ORDER COUNT, not a duration. Formatting it as time is
    # exactly the confusion this page exists to prevent.
    COUNT_FIELDS = {"replayed", "orders", "applied", "program_cache_compiles",
                    "program_cache_entries", "num_repaired", "num_recovered"}

    def fmt(v, field):
        if v is None:
            return "&mdash;"
        v = float(v)
        if field in COUNT_FIELDS:
            return f"{v:,.0f}"
        if field and field.endswith("_ms"):
            return f"{v:,.0f} ms"
        return f"{v/1000:,.1f} ms" if v >= 1000 else f"{v:,.0f} &micro;s"

    groups = {}
    for d in METRIC_DOCS:
        groups.setdefault(d["panel"], []).append(d)
    out = []
    for panel, items in groups.items():
        rows = []
        for d in items:
            name, meas, field = d["name"], d["meas"], d["field"]
            meaning, amber, red = d["meaning"], d["amber"], d["red"]
            prov, gotcha, good = d["prov"], d["gotcha"], d["good"]
            key = (meas, field) if meas else (
                ("derived", "per_order") if "per-order" in name else None)
            b = base.get(key) if key else None
            if b and key == ("derived", "per_order"):
                shown = (f'p50 {b["p50"]:.0f} &middot; p90 {b["p90"]:.0f} &middot; '
                         f'p99 {b["p99"]:.0f} &micro;s/order &middot; n={b["n"]:,}'
                         f'<br><span class="warnt">only '
                         f'{100*b["in_band"]/b["n"]:.0f}% inside the quoted '
                         f'111-149 band</span>')
            elif b:
                shown = (f'p50 {fmt(b["p50"], field)} &middot; p90 '
                         f'{fmt(b["p90"], field)} &middot; p99 {fmt(b["p99"], field)}'
                         f' &middot; max {fmt(b["max"], field)} &middot; n='
                         f'{int(b["n"]):,}' if b["p50"] is not None else "&mdash;")
            elif name in live_health:
                shown = live_health[name]
            else:
                shown = ('<span class="dim">per-slot only &mdash; see the slot'
                         " page</span>")
            cls, label = PROV[prov]
            src = f"<code>{meas}.{field}</code>" if meas else "&mdash;"
            rows.append(
                f"<tr><td><b>{name}</b><div class='mdesc'>{meaning}</div>"
                f"<div class='mgotcha'>{gotcha}</div></td>"
                f"<td class='m'>{src}</td>"
                f"<td class='m greenc'>{good}</td>"
                f"<td class='m amberc'>{amber}</td><td class='m redc'>{red}</td>"
                f"<td><span class='{cls}'>{label}</span></td>"
                f"<td class='m dim'>{shown}</td></tr>")
        out.append(
            f'<div class="panel"><div class="dtlhead">{panel}</div>'
            "<table><thead><tr><th>metric</th><th>source</th>"
            "<th>healthy</th><th>amber</th><th>red</th><th>cutoff basis</th>"
            f"<th>this deployment, last {DOC_WINDOW_H}h</th></tr></thead>"
            f"<tbody>{''.join(rows)}</tbody></table></div>")

    return f"""<!doctype html><html><head><meta charset="utf-8">
<title>simbench &middot; metrics reference</title>
<meta name="viewport" content="width=device-width,initial-scale=1">
<style>{CSS}</style></head><body>
<header>
  <h1>sim<span>bench</span></h1>
  <div class="sub">metrics reference &mdash; what each number means and when it is bad</div>
  <a class="navlink" href="{nav_href(HOME_PATH)}">&larr; all metrics</a>
</header>
<div class="callout">
  <b>Thresholds marked PROVISIONAL are inferences, not agreed limits.</b>
  They have not been validated against an SLO or a real incident, and several
  are order-of-magnitude reasoning rather than measurement. The rightmost
  column shows what this deployment actually does over the last
  {DOC_WINDOW_H} hours, so you can judge each cutoff against its own
  distribution. Corrections welcome &mdash; especially on per-order commit
  cost, where the quoted healthy band and the observed distribution disagree.
</div>
{''.join(out)}
</body></html>"""

def page(sel_win=None, sel_slot=None, sel_round=None, tab="rounds",
         src="ours", partial=False, grade="all", tl="full"):
    # A partial serves only the panel, so the 30-day strip -- the expensive
    # half of this page -- is not built at all.
    strip, windows = "", []
    if partial:
        if sel_slot is not None and sel_win is None:
            sel_win = window_of(sel_slot)
    else:
        try:
            windows = produced_windows()
        except Exception as exc:
            strip = (f'<div class="err">produced-window list unavailable: '
                     f"{html.escape(str(exc))[:160]}</div>")
            windows = []
        else:
            if not windows:
                strip = ('<div class="err">no produced slots in the last 30 '
                         "days</div>")
            else:
                if sel_slot is not None and sel_win is None:
                    sel_win = window_of(sel_slot)
                strip = strip_html(windows, sel_win, sel_slot, grade)
                # people walk a whole leader window, so warm its other slots in
                # the background as soon as the window is known
                warm_window(sel_win, skip=sel_slot)

    if sel_slot is None:
        note = ("Pick a leader window above, then a slot inside it."
                if sel_win is None else "Pick a slot from this window.")
        body = (f'<main><div class="empty"><b>No slot selected.</b><br>{note}'
                "</div></main>")
    else:
        base = dhref(f"win={window_of(sel_slot)}&slot={sel_slot}")
        tabs = "".join(
            f'<a class="tab{" on" if tab == key else ""}" '
            f'href="{base}{"" if key == "rounds" else "&tab=" + key}">{label}</a>'
            for key, label in (("rounds", "rounds"), ("compare", "comparison"),
                               ("timeline", "timeline"), ("offers", "offer timeline"),
                               ("dag", "dag"), ("missing", "missing-txns"),
                               ("logs", "logs")))
        # A relay-only builder has no instrumentation of ours behind any of
        # these, so they are answered once here instead of each discovering
        # emptiness on its own.
        UNINSTRUMENTED = {"dag": "dispatch DAG",
                          "missing": "missing-txn list"}
        if dep().get("source") == "relay" and tab in UNINSTRUMENTED:
            inner = uninstrumented(sel_slot, UNINSTRUMENTED[tab])
            blurb = ("this builder is recorded by the relay only &mdash; see "
                     "the offer timeline.")
        elif tab == "offers":
            try:
                d = slot_data(sel_slot)
                inner = offers_html(sel_slot, d.get("offers"),
                                    d.get("offers_err") or d.get("relay_err"))
            except Exception as exc:
                inner = ('<div class="err">offer timeline unavailable: '
                         f"{html.escape(str(exc))[:160]}</div>")
            blurb = ("every builder's bidding for this slot, as the relay saw "
                     "it &mdash; when each offer landed and what it was worth.")
        elif tab == "dag":
            try:
                d = slot_data(sel_slot)
                pick = sel_round if sel_round is not None else (
                    d["rounds"][0]["round"] if d["rounds"] else 0)
                inner = dag_html(sel_slot, pick, src, d)
            except Exception as exc:
                inner = ('<div class="err">dispatch DAG unavailable: '
                         f"{html.escape(str(exc))[:160]}</div>")
            blurb = ("the conflict graph the simulator executes, and how it "
                     "spreads across the worker lanes.")
        elif tab == "logs":
            try:
                d = slot_data(sel_slot)
                inner = logs_html(sel_slot, d.get("logs"), d.get("drops"),
                                  d.get("fpos"))
            except Exception as exc:
                inner = ('<div class="err">logs unavailable: '
                         f"{html.escape(str(exc))[:160]}</div>")
            blurb = "warnings and errors the builder logged during this slot."
        elif tab == "timeline":
            try:
                d = slot_data(sel_slot)
                inner = timeline_html(sel_slot, d["extends"], d["commits"],
                                      d.get("shreds"), d["rounds"],
                                      d.get("builder"), detail=(tl != "sum"))
            except Exception as exc:
                inner = ('<div class="err">timeline unavailable: '
                         f"{html.escape(str(exc))[:160]}</div>")
            blurb = ("everything that happened in this slot, in order, on a "
                     "single clock.")
        elif tab == "missing":
            try:
                inner = missing_html(sel_slot, slot_missing(sel_slot))
            except Exception as exc:
                inner = ('<div class="err">winner-only list unavailable: '
                         f"{html.escape(str(exc))[:160]}</div>")
            blurb = ("txns and bundles the winner's block carried that our "
                     "best offer of that round did not.")
        elif tab == "compare":
            try:
                d = slot_data(sel_slot)
                inner = compare_html(sel_slot, d["rounds"], d["extends"],
                                     d["commits"], d.get("relay"),
                                     d.get("relay_err"), compare_extras(sel_slot),
                                     d.get("shreds"))
            except Exception as exc:
                inner = ('<div class="err">comparison unavailable: '
                         f"{html.escape(str(exc))[:160]}</div>")
            blurb = "what won each round, what we offered, and what the lane spent."
        else:
            inner = f"<main class=rounds>{rounds_html(sel_slot, sel_round)}</main>"
            blurb = ("auction rounds. Click a round for its offers and the "
                     "winning miniblock.")
        body = (f'<div class="slotbar hascp">slot <b>{sel_slot}</b>'
                f"{copy_btn(sel_slot)} &mdash; {blurb}</div>"
                f'<div class="tabs">{tabs}</div>{inner}')
    # Inside a window the header, the strip and the window bar are the same
    # for every slot and every tab, so only this much travels on a click.
    if partial:
        return body
    title = f" &middot; slot {sel_slot}" if sel_slot else \
            f" &middot; window {sel_win}" if sel_win else ""
    # The health probe and the two cross-builder boxes used to sit above this
    # strip. They are not about a slot, so they moved to the health page; what
    # is left here is the slot explorer and nothing else.
    now_s = f"{dt.datetime.now(dt.UTC).timestamp():.3f}"
    scripts = (f'<script>{TICK_JS.replace("__SERVER_NOW__", now_s)}</script>'
               f"<script>{NAV_JS}</script>")
    aside = (f'<a href="{html.escape(purl(RANGE_PATH))}">range report '
             "&rarr;</a>")
    return shell(f'{strip}<div id="view">{body}</div>',
                 title=title, here="slots",
                 subtitle="one slot, end to end",
                 sel_path=SLOTS_PATH, sel_params={}, jump=True,
                 scripts=scripts, aside=aside)


# ============================================================== /analysis
#
# A port of bcj_report.py, which was a standalone script wanting its own
# credentials. The four reports are unchanged in substance; what differs is
# that the range is resolved to concrete timestamps up front and both stores
# are bounded by it, rather than the script's habit of bounding InfluxDB by
# slot alone and letting it walk the retention.

# Fallback only. A deployment's own DEPLOY_<NAME>_ANALYSIS_IDENTITY wins,
# because the connector a builder serves is a property of that deployment --
# opening Tokyo on an Amsterdam validator yields an empty page.
ANALYSIS_IDENTITY = os.environ.get("ANALYSIS_IDENTITY", "")
ANALYSIS_MAX_DAYS = 7
PCTS = (50, 90, 95, 99)
# One round's missing-order list can run to hundreds of signatures and a day's
# worth to five figures, which is megabytes of HTML nobody reads. Each round
# renders this many and says how many it withheld.
SIG_CAP = 100

_analysis_cache = {}
_analysis_lock = threading.Lock()


def pct(values, p):
    """Linear interpolation between order statistics, as numpy does it."""
    ordered = sorted(values)
    if not ordered:
        return float("nan")
    k = (len(ordered) - 1) * p / 100.0
    lo = int(k)
    if lo >= len(ordered) - 1:
        return float(ordered[-1])
    return ordered[lo] + (ordered[lo + 1] - ordered[lo]) * (k - lo)


def resolve_range(start, end):
    """-24h / -30m / -7d, or an absolute date or datetime, to real timestamps.

    Resolved here rather than handed to ClickHouse as `now() - INTERVAL ...`
    because the same window has to bound InfluxDB, and the two stores must be
    asked about the same wall-clock span for the cross-store joins below to
    mean anything."""
    # Quantised to the minute. An open-ended range means "up to now", and an
    # unrounded now() moves between one request and the next, so the cache key
    # never repeated and every reload paid the full ten seconds again.
    now = dt.datetime.now(dt.UTC).replace(tzinfo=None, second=0, microsecond=0)
    rel = re.fullmatch(r"-(\d+)([hdm])", (start or "").strip())
    if rel:
        n, unit = int(rel.group(1)), rel.group(2)
        lo = now - dt.timedelta(**{{"h": "hours", "d": "days",
                                    "m": "minutes"}[unit]: n})
    else:
        text = (start or "").strip()
        if len(text) == 10:
            text += " 00:00:00"
        try:
            lo = dt.datetime.fromisoformat(text)
        except ValueError:
            raise ValueError(f"could not read a start time from {start!r}")
    if (end or "").strip():
        text = end.strip()
        if len(text) == 10:
            text += " 00:00:00"
        try:
            hi = dt.datetime.fromisoformat(text)
        except ValueError:
            raise ValueError(f"could not read an end time from {end!r}")
    else:
        hi = now
    if hi <= lo:
        raise ValueError("the end of the range is not after its start")
    if hi - lo > dt.timedelta(days=ANALYSIS_MAX_DAYS):
        raise ValueError(f"range is {(hi - lo).days} days; the cap is "
                         f"{ANALYSIS_MAX_DAYS}. Every query here is bounded by "
                         "it, so a wide range is a slow page, not a rich one.")
    return lo, hi


def _ch_ts(t):
    return t.strftime("%Y-%m-%d %H:%M:%S")


def _ix_ts(t):
    return t.strftime("%Y-%m-%dT%H:%M:%SZ")


def analysis_connectors(lo, hi):
    _, rows = clickhouse(
        "SELECT connector_identity, uniqExact(slot) AS slots "
        f"FROM bifrost_miniblocks WHERE ts >= '{_ch_ts(lo)}' AND ts <= '{_ch_ts(hi)}' "
        f"AND instance_id = '{dep()["instance"]}' AND connector_identity != '' "
        "GROUP BY connector_identity ORDER BY slots DESC")
    return [(r[0], ch_int(r[1])) for r in rows]


def analysis_slots(lo, hi, identity):
    _, rows = clickhouse(
        f"SELECT DISTINCT slot FROM bifrost_miniblocks "
        f"WHERE ts >= '{_ch_ts(lo)}' AND ts <= '{_ch_ts(hi)}' "
        f"AND connector_identity = '{identity}' AND instance_id = '{dep()["instance"]}' "
        "ORDER BY slot")
    return [int(r[0]) for r in rows]


def analysis_missing(slots):
    """Winner refs that we never offered in that round, at any rung.

    The union over the whole ladder, not just the best rung: the question is
    what we never had at all, and a later rung can drop an order an earlier one
    carried."""
    slot_list = ",".join(str(s) for s in slots)
    winners, bad = {}, []
    _, rows = clickhouse(
        "SELECT slot, index_in_slot, is_last, order_count, hex(payload) "
        f"FROM bifrost_miniblocks WHERE slot IN ({slot_list}) AND kind = 'winner' "
        f"AND instance_id = '{dep()["instance"]}'")
    for slot, idx, is_last, order_count, hexpay in rows:
        try:
            refs = _decode_refs(bytes.fromhex(hexpay))
        except Exception as exc:
            bad.append(f"slot {slot} round {idx}: {exc}")
            continue
        # order_count is written as chosen.order_refs.len(), so it is an
        # independent check on the decode rather than a restatement of it.
        if len(refs) != ch_int(order_count):
            bad.append(f"slot {slot} round {idx}: decoded {len(refs)} refs, "
                       f"the column says {order_count}")
            continue
        winners[(int(slot), int(idx))] = {
            "txs": {b58encode(r) for k, r in refs if k == "tx"},
            "bundles": {r.hex() for k, r in refs if k == "bundle"},
            "is_tail": is_last in TRUEISH, "refs": len(refs)}

    ours_tx, ours_bundle = {}, {}
    _, rows = clickhouse(
        "SELECT slot, index_in_slot, arrayStringConcat(sig_prefixes, ','), "
        "       arrayStringConcat(bundle_ids, ',') "
        f"FROM bifrost_miniblocks WHERE slot IN ({slot_list}) AND kind = 'selected' "
        f"AND instance_id = '{dep()["instance"]}'")
    for slot, idx, pfx, bids in rows:
        key = (int(slot), int(idx))
        ours_tx.setdefault(key, set()).update(p for p in pfx.split(",") if p)
        ours_bundle.setdefault(key, set()).update(b for b in bids.split(",") if b)

    missing, every_sig = {}, set()
    for key, w in winners.items():
        gap_tx = sorted(w["txs"] - ours_tx.get(key, set()))
        gap_bundle = sorted(w["bundles"] - ours_bundle.get(key, set()))
        if gap_tx or gap_bundle:
            missing[key] = {"txs": gap_tx, "bundles": gap_bundle,
                            "is_tail": w["is_tail"], "refs": w["refs"]}
            every_sig |= set(gap_tx)

    votes = _vote_sigs(missing)

    per_slot, totals = {}, {"tx": 0, "bundle": 0, "vote": 0, "refs": 0,
                            "rounds": 0, "winner_rounds": len(winners)}
    for (slot, idx), gap in sorted(missing.items()):
        non_vote = [s for s in gap["txs"] if s not in votes]
        gap["non_vote"] = non_vote
        gap["votes"] = len(gap["txs"]) - len(non_vote)
        totals["tx"] += len(non_vote)
        totals["bundle"] += len(gap["bundles"])
        totals["vote"] += gap["votes"]
        if non_vote or gap["bundles"]:
            totals["rounds"] += 1
            bucket = per_slot.setdefault(slot, {"rounds": [], "tx": 0,
                                                "bundle": 0, "vote": 0, "refs": 0})
            bucket["rounds"].append({"round": idx, "non_vote": non_vote,
                                     "bundles": gap["bundles"],
                                     "votes": gap["votes"], "refs": gap["refs"],
                                     "is_tail": gap["is_tail"]})
            bucket["tx"] += len(non_vote)
            bucket["bundle"] += len(gap["bundles"])
            bucket["vote"] += gap["votes"]
            bucket["refs"] += gap["refs"]
    totals["refs"] = sum(w["refs"] for w in winners.values())
    return {"per_slot": per_slot, "totals": totals, "bad": bad}


def _vote_sigs(missing):
    """Which of the missing winner refs are votes.

    A winner tx ref carries no bytes, so a vote is only identifiable by having
    reached our own ingest with route=vote. That is an IN list against
    bifrost_events, and the cost is entirely in how much of the table it has to
    look at: asked once for a whole day it scans every receive in the range,
    which is millions of rows. Asked per leader window, bounded to that
    window's own couple of seconds, the same answer costs about a second --
    measured 12s down to ~2s over 8 windows. Windows are independent, so they
    go out together."""
    import concurrent.futures as cf

    by_window = {}
    for (slot, _), gap in missing.items():
        by_window.setdefault(slot // WINDOW, set()).update(gap["txs"])
    if not by_window:
        return set()

    _, bounds = clickhouse(
        "SELECT intDiv(slot, %d) AS win, toString(min(ts)), toString(max(ts)) "
        "FROM bifrost_miniblocks WHERE slot IN (%s) GROUP BY win"
        % (WINDOW, ",".join(str(s) for s, _ in missing)))
    span = {int(w): (lo, hi) for w, lo, hi in bounds}

    def one(win):
        sigs = [x for x in sorted(by_window[win])
                if re.fullmatch(r"[1-9A-HJ-NP-Za-km-z]{1,44}", x)]
        if not sigs or win not in span:
            return set()
        lo, hi = span[win]
        found = set()
        # Still chunked: ClickHouse rejects a query much past a megabyte, and
        # a busy window can carry several thousand refs.
        for i in range(0, len(sigs), 4000):
            chunk = ",".join("'" + x + "'" for x in sigs[i:i + 4000])
            _, rows = clickhouse(
                "SELECT DISTINCT entity FROM bifrost_events "
                f"WHERE ts >= '{lo[:19]}' - INTERVAL 120 SECOND "
                f"AND ts <= '{hi[:19]}' + INTERVAL 30 SECOND "
                "AND event = 'received' AND attrs['route'] = 'vote' "
                f"AND entity_kind = 'tx' AND entity IN ({chunk})")
            found |= {r[0] for r in rows}
        return found

    out = set()
    which = dep()["name"]

    def bound(win):
        set_dep(which)
        return one(win)

    with cf.ThreadPoolExecutor(max_workers=4) as pool:
        for found in pool.map(bound, sorted(by_window)):
            out |= found
    return out


def _commit_rows(lo, hi, slots):
    """sim-commit for the range, kept to the slots we care about."""
    cols, rows = influx(
        f'SELECT * FROM "sim-commit" WHERE time >= \'{_ix_ts(lo)}\' '
        f"AND time <= '{_ix_ts(hi)}' "
        + "".join(f"AND \"host_id\" != '{h}' " for h in OFF_CHAIN)
        + (f"AND \"host_id\" = '{dep()["sim"]}'" if dep()["sim"] else ""))
    at = {name: i for i, name in enumerate(cols)}
    keep = set(slots)
    out = []
    for r in rows:
        try:
            slot = int(r[at["slot"]])
        except (TypeError, ValueError, KeyError):
            continue
        if slot in keep:
            out.append(r)
    return at, out


REPLAY_FIELDS = [
    ("body_us", "total commit"),
    ("queue_us", "wait to start"),
    ("sanitize_us", ""),
    ("check_us", ""),
    ("exec_wall_us", "wall in the pool"),
    ("execute_us", "summed lane work"),
    ("load_us", "account loads"),
    ("program_cache_us", ""),
    ("account_cache_clone_us", ""),
]
REPLAY_SHAPE = [
    ("replayed", "orders"),
    ("critical_path", "longest chain"),
    ("initial_width", "start unblocked"),
    ("exec_pool", "lanes used"),
]


def analysis_replay(commits):
    at, rows = commits
    if not rows:
        return {"n": 0}

    def series(name):
        """Values with the (slot, round) they came from, so a maximum can be
        pointed at rather than merely printed."""
        i = at.get(name)
        if i is None:
            return []
        out = []
        for r in rows:
            v = r[i]
            if v is None:
                continue
            try:
                out.append((float(v), int(r[at["slot"]]), int(r[at["index"]])))
            except (TypeError, ValueError):
                continue
        return out

    def summarise(fields, scale):
        table = []
        for name, note in fields:
            vals = series(name)
            if not vals:
                table.append({"name": name, "note": note, "n": 0})
                continue
            nums = [v / scale for v, _, _ in vals]
            top = max(vals, key=lambda x: x[0])
            table.append({"name": name, "note": note, "n": len(nums),
                          "mean": sum(nums) / len(nums),
                          "pcts": [pct(nums, p) for p in PCTS],
                          "max": top[0] / scale,
                          "at": (top[1], top[2])})
        return table

    promoted = sum(1 for r in rows
                   if at.get("promoted_len") is not None
                   and r[at["promoted_len"]] is not None
                   and float(r[at["promoted_len"]]) >= 0)
    wall = [v for v, _, _ in series("exec_wall_us")]
    work = [v for v, _, _ in series("execute_us")]
    replayed = [v for v, _, _ in series("replayed")]
    body = [v for v, _, _ in series("body_us")]
    return {
        "n": len(rows), "promoted": promoted, "replays": len(rows) - promoted,
        "timing": summarise(REPLAY_FIELDS, 1000.0),
        "shape": summarise(REPLAY_SHAPE, 1.0),
        "parallelism": (sum(work) / sum(wall)) if wall and sum(wall) else None,
        "per_order": (sum(body) / sum(replayed)) if replayed and sum(replayed) else None,
    }


def analysis_gap(slots, threshold):
    slot_list = ",".join(str(s) for s in slots)
    _, rows = clickhouse(
        "SELECT slot, index_in_slot, kind, max(reward), max(order_count), "
        "       max(is_last) "
        f"FROM bifrost_miniblocks WHERE slot IN ({slot_list}) "
        f"AND instance_id = '{dep()["instance"]}' GROUP BY slot, index_in_slot, kind")
    best, win = {}, {}
    for slot, idx, kind, reward, orders, is_last in rows:
        key = (int(slot), int(idx))
        (best if kind == "selected" else win)[key] = (
            ch_int(reward), ch_int(orders), is_last in TRUEISH)

    flagged, gaps, series = [], [], []
    for key in sorted(win):
        w_reward, w_orders, is_tail = win[key]
        o_reward, o_orders, _ = best.get(key, (0, 0, False))
        if w_reward <= 0:
            continue
        gap = 100.0 * (w_reward - o_reward) / w_reward
        gaps.append(gap)
        series.append([key[0], key[1], o_reward, w_reward])
        if gap >= threshold:
            flagged.append({"slot": key[0], "round": key[1], "tail": is_tail,
                            "ours": o_reward, "theirs": w_reward,
                            "our_orders": o_orders, "their_refs": w_orders,
                            "gap": gap})
    return {"flagged": flagged, "rounds": len(gaps), "series": series,
            "slots": len({f["slot"] for f in flagged}),
            "slots_total": len({s for s, _ in win}),
            "mean": (sum(gaps) / len(gaps)) if gaps else None,
            "pcts": [pct(gaps, p) for p in PCTS] if gaps else None,
            "threshold": threshold}


def analysis_skew(lo, hi, slots, commits):
    """ClickHouse-minus-InfluxDB skew, bounded per leader window.

    round_committed is logged when the builder receives the commit response
    and sim-commit is written when the commit body finishes, so for one round

        observed(ch) - observed(ix) = return_latency + skew,  latency >= 0

    and the minimum over a window's rounds bounds the skew from above, tightly,
    because some round in a window always returns fast. Per window and not once
    for the range: the two hosts drift tens of milliseconds apart over a day and
    get pulled back by NTP, so a single figure for a range would be a fiction."""
    slot_list = ",".join(str(s) for s in slots)
    _, rows = clickhouse(
        "SELECT toUnixTimestamp64Nano(ts), nums['slot'], nums['index'] "
        f"FROM bifrost_events WHERE ts >= '{_ch_ts(lo)}' AND ts <= '{_ch_ts(hi)}' "
        f"AND event = 'round_committed' AND instance_id = '{dep()["instance"]}' "
        f"AND nums['slot'] IN ({slot_list})")
    ch_ts = {(int(s), int(i)): int(t) for t, s, i in rows}
    at, crows = commits
    per_window = {}
    for r in crows:
        key = (int(r[at["slot"]]), int(r[at["index"]]))
        if key in ch_ts:
            delta = (ch_ts[key] - _rfc3339_ns(r[0])) / 1e6
            per_window.setdefault(key[0] // WINDOW, []).append(delta)
    return {w: (min(d), len(d)) for w, d in per_window.items()}


def analysis_install(lo, hi, slots, identity, commits):
    slot_list = ",".join(str(s) for s in slots)
    _, rows = clickhouse(
        "SELECT toUnixTimestamp64Nano(ts), nums['slot'] FROM bifrost_events "
        f"WHERE ts >= '{_ch_ts(lo)}' AND ts <= '{_ch_ts(hi)}' AND event = 'progress' "
        f"AND instance_id = '{dep()["instance"]}' AND attrs['identity'] = '{identity}' "
        f"AND attrs['leader_state'] = 'Sequencing' AND nums['slot'] IN ({slot_list})")
    seq = {}
    for t, slot in rows:
        slot = int(slot)
        seq[slot] = min(int(t), seq.get(slot, 1 << 62))

    cols, vals = influx(
        f'SELECT "slot","event" FROM "sim-context" WHERE time >= \'{_ix_ts(lo)}\' '
        f"AND time <= '{_ix_ts(hi)}' "
        + "".join(f"AND \"host_id\" != '{h}' " for h in OFF_CHAIN)
        + (f"AND \"host_id\" = '{dep()["sim"]}'" if dep()["sim"] else ""))
    at = {n: i for i, n in enumerate(cols)}
    install = {}
    for v in vals:
        if at.get("event") is None or v[at["event"]] != "install":
            continue
        try:
            slot = int(v[at["slot"]])
        except (TypeError, ValueError):
            continue
        install[slot] = min(_rfc3339_ns(v[0]), install.get(slot, 1 << 62))

    skew = analysis_skew(lo, hi, slots, commits)
    raw, corrected, per_slot = [], [], []
    for slot in sorted(seq):
        if slot not in install:
            per_slot.append({"slot": slot, "note": "no install row"})
            continue
        d = (install[slot] - seq[slot]) / 1e6
        raw.append(d)
        s_ms, pairs = skew.get(slot // WINDOW, (None, 0))
        if s_ms is None:
            per_slot.append({"slot": slot, "raw": d,
                             "note": "no commit pair in this window"})
            continue
        corrected.append(d + s_ms)
        per_slot.append({"slot": slot, "raw": d, "skew": s_ms,
                         "corrected": d + s_ms, "pairs": pairs})
    def block(vals):
        if not vals:
            return None
        return {"n": len(vals), "mean": sum(vals) / len(vals),
                "pcts": [pct(vals, p) for p in PCTS], "max": max(vals)}
    return {"per_slot": per_slot, "raw": block(raw), "corrected": block(corrected)}


def analysis_run(start, end, threshold, identity):
    """All four reports for one range, cached: the page is several seconds of
    querying and people re-read it while changing one field."""
    lo, hi = resolve_range(start, end)
    # Resolve the connector BEFORE the cache is consulted: the key has to be
    # the identity actually used, or a request that left it blank stores under
    # one key and looks up under another, and never hits.
    connectors = analysis_connectors(lo, hi)
    picked = (identity or dep().get("analysis_identity") or ANALYSIS_IDENTITY
              or (connectors[0][0] if connectors else ""))
    # The threshold is deliberately NOT part of the key. Only report 3 depends
    # on it and that one costs half a second, while the rest of the run costs
    # ten; keying on it would re-query everything to move a slider.
    key = (dkey(), _ch_ts(lo), _ch_ts(hi), picked)
    stamp = time.monotonic()
    with _analysis_lock:
        hit = _analysis_cache.get(key)
    out = hit[1] if hit and stamp - hit[0] < 900 else None
    if out is None:
        slots = analysis_slots(lo, hi, picked) if picked else []
        out = {"lo": lo, "hi": hi, "identity": picked, "slots": slots,
               "connectors": connectors,
               "windows": sorted({s // WINDOW for s in slots}),
               "cached_at": dt.datetime.now(dt.UTC).replace(microsecond=0)}
        if slots:
            out["missing"] = analysis_missing(slots)
            # One sim-commit fetch feeds both the replay percentiles and the
            # per-window clock skew; they used to ask for it separately.
            commits = _commit_rows(lo, hi, slots)
            out["replay"] = analysis_replay(commits)
            out["install"] = analysis_install(lo, hi, slots, picked, commits)
        with _analysis_lock:
            if len(_analysis_cache) > 6:
                _analysis_cache.clear()
            _analysis_cache[key] = (stamp, out)
    out = dict(out, threshold=threshold, connectors=connectors)
    if out["slots"]:
        out["gap"] = analysis_gap(out["slots"], threshold)
    return out


def _slot_link(slot, rnd=None, tab=None):
    href = dhref(f"win={window_of(slot)}&slot={slot}")
    if tab:
        href += f"&tab={tab}"
    if rnd is not None:
        href += f"&round={rnd}"
    label = f"{slot}" + (f" r{rnd}" if rnd is not None else "")
    return f'<a class="alink" href="{href}">{label}</a>'


def _pct_row(entry, unit):
    if not entry.get("n"):
        return ("<tr><td class=m>" + html.escape(entry["name"])
                + '</td><td class="n dim">0</td>'
                + '<td class="n dim">&mdash;</td>' * (len(PCTS) + 2) + "</tr>")
    fmt = (lambda v: f"{v:,.2f}") if unit == "ms" else (lambda v: f"{v:,.1f}")
    note = (f' <span class="dim">{html.escape(entry["note"])}</span>'
            if entry["note"] else "")
    slot, rnd = entry["at"]
    return ("<tr><td class=m>" + html.escape(entry["name"]) + note + "</td>"
            f'<td class="n m">{entry["n"]:,}</td>'
            f'<td class="n m">{fmt(entry["mean"])}</td>'
            + "".join(f'<td class="n m">{fmt(v)}</td>' for v in entry["pcts"])
            + f'<td class="n m amax">{fmt(entry["max"])}'
            f'<span class="atwhere">{_slot_link(slot, rnd)}</span></td></tr>')


def _pct_table(entries, unit, head):
    return ('<table class="atab"><tr><th>field</th><th class=n>n</th>'
            f"<th class=n>mean {head}</th>"
            + "".join(f'<th class=n>p{p}</th>' for p in PCTS)
            + '<th class=n>max &rarr; where</th></tr>'
            + "".join(_pct_row(e, unit) for e in entries) + "</table>")


def analysis_missing_html(rep, qs=""):
    per_slot, tot = rep["per_slot"], rep["totals"]
    if not per_slot:
        return ('<div class="none">no round had a winner ref we never '
                "offered</div>")
    body = []
    for slot in sorted(per_slot):
        b = per_slot[slot]
        rounds = []
        for r in b["rounds"]:
            # The lists themselves are fetched when the round is opened. A day
            # of these is tens of thousands of signatures, which inlined came
            # to a four megabyte page nobody reads to the end of.
            items = [f'<div class="alist lazy" data-slot="{slot}" '
                     f'data-round="{r["round"]}">loading&hellip;</div>']
            rounds.append(
                '<details class="around"><summary>'
                f'<span class="arnd">round {r["round"]}</span>'
                + ('<span class="tailpill">tail</span>' if r["is_tail"] else "")
                + f'<span class="amiss">{len(r["non_vote"]):,} tx</span>'
                + f'<span class="amiss">{len(r["bundles"]):,} bundles</span>'
                + f'<span class="dim">of {r["refs"]:,} winner refs</span>'
                + (f'<span class="dim">{r["votes"]:,} votes skipped</span>'
                   if r["votes"] else "")
                + f'<span class="agoto">{_slot_link(slot, r["round"])}</span>'
                + "</summary>" + "".join(items) + "</details>")
        body.append(
            '<details class="aslot"><summary>'
            f'<span class="aslotn">{slot}</span>'
            f'<span class="dim">{len(b["rounds"])} round'
            f'{"" if len(b["rounds"]) == 1 else "s"}</span>'
            f'<span class="amiss">{b["tx"]:,} non-vote tx</span>'
            f'<span class="amiss">{b["bundle"]:,} bundles</span>'
            f'<span class="dim">of {b["refs"]:,} winner refs in those rounds</span>'
            "</summary>" + "".join(rounds) + "</details>")
    share = (100.0 * (tot["tx"] + tot["bundle"]) / tot["refs"]) if tot["refs"] else 0
    return (f'<div class="amiss-root" data-qs="{html.escape(qs)}"></div>'
            f'<div class="asum"><b>{tot["tx"]:,}</b> non-vote signatures and '
            f'<b>{tot["bundle"]:,}</b> bundle ids across '
            f'<b>{tot["rounds"]:,}</b> rounds &mdash; {share:.1f}% of all '
            f'{tot["refs"]:,} winner refs over {tot["winner_rounds"]:,} rounds. '
            f'{tot["vote"]:,} vote signatures excluded.</div>'
            + "".join(body)
            + '<div class="anote">Signatures inside a winner bundle are '
              "invisible here: a bundle ref is a bare 32-byte id and the "
              "winning builder attaches no member bytes, so a bundle counts as "
              "one missing thing however many transactions it held. Votes are "
              "identified by having reached our own ingest with "
              "<code>route=vote</code> &mdash; a winner tx ref carries no bytes, "
              "so one we never saw cannot be classified and is counted as "
              "non-vote."
            + (f' <span class="warn">{len(rep["bad"])} winner payloads failed '
               "to decode and are absent: "
               + html.escape("; ".join(rep["bad"][:3])) + "</span>"
               if rep["bad"] else "") + "</div>")


def analysis_replay_html(rep):
    if not rep.get("n"):
        return '<div class="none">no sim-commit rows in this range</div>'
    extra = []
    if rep["parallelism"]:
        extra.append("parallelism <b>"
                     f"{rep['parallelism']:.2f}&times;</b> "
                     '<span class="dim">sum(execute_us) / sum(exec_wall_us)</span>')
    if rep["per_order"]:
        extra.append(f"per order <b>{rep['per_order']:.1f} &micro;s</b> "
                     '<span class="dim">sum(body_us) / sum(replayed)</span>')
    return (f'<div class="asum"><b>{rep["n"]:,}</b> commits &mdash; '
            f'{rep["promoted"]:,} promoted, {rep["replays"]:,} full replays. '
            + " &middot; ".join(extra) + "</div>"
            + _pct_table(rep["timing"], "ms", "ms")
            + '<div class="asubh">shape of the replayed batch '
              "&mdash; counts, not milliseconds</div>"
            + _pct_table(rep["shape"], "count", "count")
            + '<div class="anote">Every <b>max</b> links to the slot and round '
              "it came from. A promoted commit is one where our own block won "
              "and was adopted rather than replayed, so it does no execution "
              "work and drags the low percentiles down &mdash; the split is "
              "given above.</div>")


def analysis_gap_html(rep):
    if not rep["flagged"]:
        return (f'<div class="none">no round was {rep["threshold"]:g}% or more '
                f'below the winner, out of {rep["rounds"]:,} rounds</div>')
    rows = "".join(
        "<tr>"
        f'<td class=m>{_slot_link(f["slot"], f["round"])}</td>'
        + ('<td><span class="tailpill">tail</span></td>' if f["tail"]
           else "<td></td>")
        + f'<td class="n m">{f["ours"]:,}</td>'
        f'<td class="n m">{f["theirs"]:,}</td>'
        f'<td class="n m">{f["our_orders"]:,}</td>'
        f'<td class="n m">{f["their_refs"]:,}</td>'
        f'<td class="n m {"abad" if f["gap"] >= 50 else "awarn"}">'
        f'{f["gap"]:.2f}%</td></tr>'
        for f in rep["flagged"])
    share = 100.0 * len(rep["flagged"]) / rep["rounds"] if rep["rounds"] else 0
    pcts = ("  ".join(f"p{p} {v:.2f}%" for p, v in zip(PCTS, rep["pcts"]))
            if rep["pcts"] else "")
    return (f'<div class="asum"><b>{len(rep["flagged"]):,}</b> of '
            f'{rep["rounds"]:,} rounds ({share:.1f}%) across '
            f'<b>{rep["slots"]:,}</b> of {rep["slots_total"]:,} slots were at '
            f'least {rep["threshold"]:g}% below the winner. Gap over every '
            f'round: mean {rep["mean"]:.2f}% &middot; {pcts}</div>'
            '<table class="atab"><tr><th>slot &middot; round</th><th></th>'
            "<th class=n>our best reward</th><th class=n>winner</th>"
            "<th class=n>our orders</th><th class=n>winner refs</th>"
            "<th class=n>gap</th></tr>" + rows + "</table>"
            '<div class="anote">A gap of 100% is a round we did not offer into '
            "at all, not a round we lost narrowly. A <b>negative</b> gap would "
            "mean our offer carried the higher reward and still lost, which is "
            "worth chasing separately.</div>")


def analysis_install_html(rep):
    if not rep["per_slot"]:
        return '<div class="none">no Sequencing/install pair in this range</div>'
    rows = "".join(
        "<tr>"
        f'<td class=m>{_slot_link(e["slot"], tab="timeline")}</td>'
        + (f'<td class="n m">{e["raw"]:.2f}</td>' if "raw" in e
           else '<td class="n dim">&mdash;</td>')
        + (f'<td class="n m">{e["skew"]:+.2f}</td>' if "skew" in e
           else '<td class="n dim">&mdash;</td>')
        + (f'<td class="n m">{e["corrected"]:.2f}</td>' if "corrected" in e
           else '<td class="n dim">&mdash;</td>')
        + f'<td class="dim">{html.escape(e.get("note") or str(e.get("pairs", "")) + " pairs")}</td>'
        "</tr>" for e in rep["per_slot"])
    summary = []
    for label, block in (("raw", rep["raw"]), ("corrected", rep["corrected"])):
        if not block:
            continue
        summary.append(
            f'<tr><td class=m>{label}</td><td class="n m">{block["n"]:,}</td>'
            f'<td class="n m">{block["mean"]:.2f}</td>'
            + "".join(f'<td class="n m">{v:.2f}</td>' for v in block["pcts"])
            + f'<td class="n m">{block["max"]:.2f}</td></tr>')
    return ('<table class="atab"><tr><th>series</th><th class=n>n</th>'
            "<th class=n>mean ms</th>"
            + "".join(f"<th class=n>p{p}</th>" for p in PCTS)
            + "<th class=n>max</th></tr>" + "".join(summary) + "</table>"
            '<div class="anote">Sequencing is a builder event in ClickHouse and '
            "the install is a simulator row in InfluxDB, so every pair is "
            "cross-clock. The skew column is that leader window's own bound, "
            "taken as the minimum of "
            "<code>round_committed</code> minus <code>sim-commit</code> over "
            "the window's rounds &mdash; that difference is the return latency "
            "plus the skew, and some round always returns fast, so the minimum "
            "bounds the skew tightly from above. <b>corrected = raw + skew.</b> "
            "It is estimated per window and not once for the range because the "
            "two hosts drift tens of milliseconds apart over a day and get "
            "pulled back by NTP. A negative corrected value means the simulator "
            "had the context installed before the builder entered Sequencing "
            "for that slot.</div>"
            '<details class="aslot"><summary><span class="aslotn">per slot</span>'
            f'<span class="dim">{len(rep["per_slot"])} slots</span></summary>'
            '<table class="atab"><tr><th>slot</th><th class=n>raw ms</th>'
            "<th class=n>skew ms</th><th class=n>corrected ms</th><th>basis</th>"
            "</tr>" + rows + "</table></details>")


# A round's missing-order list is fetched when the round is opened, against the
# already-cached run, so the page ships the summary and nothing else.
ANALYSIS_JS = r"""
(function(){
  var root = document.querySelector('.amiss-root');
  if(!root) return;
  var qs = root.dataset.qs || '';
  // `toggle` does not bubble, hence the capture phase.
  document.addEventListener('toggle', function(ev){
    var d = ev.target;
    if(!d.open || !d.classList || !d.classList.contains('around')) return;
    var box = d.querySelector('.alist.lazy');
    if(!box || box.dataset.done) return;
    box.dataset.done = '1';
    fetch('/analysis/orders?' + qs + '&slot=' + box.dataset.slot
          + '&round=' + box.dataset.round)
      .then(function(r){ if(!r.ok) throw 0; return r.text(); })
      .then(function(h){ box.innerHTML = h; })
      .catch(function(){
        box.textContent = 'could not load this round';
        box.dataset.done = '';
      });
  }, true);
})();
"""


def analysis_orders_html(start, end, threshold, identity, slot, rnd):
    """One round's missing refs, for the lazy expansion.

    Reads the cached run rather than recomputing: the page has just built it,
    and rebuilding for every expansion would re-query ClickHouse for each
    click."""
    rep = analysis_run(start, end, threshold, identity)
    bucket = ((rep.get("missing") or {}).get("per_slot") or {}).get(slot)
    entry = next((r for r in (bucket or {}).get("rounds", [])
                  if r["round"] == rnd), None)
    if entry is None:
        return '<span class="dim">this round is no longer in the result</span>'
    out = []
    for label, vals, cls in (("non-vote signatures", entry["non_vote"], "sig"),
                             ("bundle ids", entry["bundles"], "bid")):
        if not vals:
            continue
        shown = vals[:SIG_CAP]
        more = len(vals) - len(shown)
        out.append(f"<b>{len(vals):,} {label}</b>"
                   + "".join(f'<code class="{cls}">{html.escape(v)}</code>'
                             for v in shown)
                   + (f'<span class="dim">&hellip; and {more:,} more, withheld '
                      f"so one round cannot flood the page</span>"
                      if more else ""))
    return "".join(out) or '<span class="dim">nothing missing here</span>'


# Two series over an ordered sequence, so: multi-line, categorical colour.
# Slots 1 and 2 of the validated dark categorical order -- blue then orange --
# checked against this page's own surface rather than assumed:
#   validate_palette.js "#3987e5,#d95926" --mode dark --surface #0c141b --pairs all
#   lightness band PASS, chroma PASS, CVD dE 26.8 (protan) PASS,
#   normal-vision dE 31.8 PASS, contrast >= 3:1 PASS
OURS_HUE = "var(--c0)"
WINNER_HUE = "var(--c6)"


def analysis_chart_html(rep):
    """Best offer against the winning bid, one point per miniblock.

    A log y axis, because the rewards run from tens of thousands of lamports to
    tens of millions and a linear axis would press nine rounds in ten flat
    against the floor.

    A round we did not offer into is a GAP in our line, not a zero plotted on
    the floor: nothing was bid, and drawing that as a very small bid would
    invite reading it as a near miss. Those rounds get a tick along the bottom
    instead, and the count is stated."""
    pts = rep.get("series") or []
    if len(pts) < 2:
        return '<div class="none">not enough rounds in this range to plot</div>'
    live = [v for _, _, ours, theirs in pts for v in (ours, theirs) if v > 0]
    if not live:
        return '<div class="none">no round in this range carried a reward</div>'
    silent = sum(1 for _, _, ours, _ in pts if ours <= 0)
    blob = json.dumps({"pts": pts, "lo": min(live), "hi": max(live),
                       "ours": OURS_HUE, "win": WINNER_HUE},
                      separators=(",", ":"))
    rows = "".join(
        f'<tr><td class=m>{_slot_link(s, r)}</td>'
        f'<td class="n m">{o:,}</td><td class="n m">{t:,}</td>'
        f'<td class="n m">{100.0 * (t - o) / t:.2f}%</td></tr>'
        for s, r, o, t in pts)
    return (
        '<div class="chartlegend">'
        f'<span><i style="background:{OURS_HUE}"></i>our best offer</span>'
        f'<span><i style="background:{WINNER_HUE}"></i>the winning bid</span>'
        + (f'<span><i class="nooffer"></i>no offer from us '
           f"({silent:,} of {len(pts):,})</span>" if silent else "")
        + "</div>"
        '<div class="chartwrap"><svg id="rwchart" role="img" '
        'aria-label="best offer against the winning bid, per miniblock">'
        "</svg></div>"
        f'<script id="rwdata" type="application/json">{blob}</script>'
        f"<script>{CHART_JS}</script>"
        '<div class="anote">One point per miniblock, in slot then round order. '
        "The y axis is <b>logarithmic</b>: rewards here span four orders of "
        "magnitude and a linear axis would flatten almost every round against "
        "the floor. A round we never offered into breaks our line rather than "
        "plotting a zero &mdash; nothing was bid, and a dot on the floor would "
        "read as a near miss."
        + (f" There are {silent:,} of those." if silent else "")
        + " Only rounds the relay echoed a winner for are plotted.</div>"
        '<details class="aslot"><summary><span class="aslotn">the same data as '
        f'a table</span><span class="dim">{len(pts):,} miniblocks</span>'
        "</summary>"
        '<table class="atab"><tr><th>slot &middot; round</th>'
        "<th class=n>our best</th><th class=n>winner</th><th class=n>gap</th>"
        "</tr>" + rows + "</table></details>")


CHART_JS = r"""
(function(){
  var el = document.getElementById('rwdata');
  if(!el) return;
  var D = JSON.parse(el.textContent);
  var svg = document.getElementById('rwchart');
  var NS = 'http://www.w3.org/2000/svg';
  var PADL = 62, PADR = 74, PADT = 14, PADB = 34, H = 300;
  var tip = null;

  // one decade below the smallest real bid, so the floor is never a data point
  var lo = Math.pow(10, Math.floor(Math.log10(D.lo)) ),
      hi = Math.pow(10, Math.ceil(Math.log10(D.hi)));
  var l0 = Math.log10(lo), l1 = Math.log10(hi);

  function mk(n, attrs, parent){
    var e = document.createElementNS(NS, n);
    for(var k in attrs) e.setAttribute(k, attrs[k]);
    (parent || svg).appendChild(e);
    return e;
  }
  function x(i){ return PADL + (W - PADL - PADR) * (D.pts.length < 2 ? 0 : i / (D.pts.length - 1)); }
  function y(v){ return PADT + (H - PADT - PADB) * (1 - (Math.log10(v) - l0) / (l1 - l0)); }
  function sol(v){
    if(v >= 1e9) return (v / 1e9).toFixed(2) + ' SOL';
    if(v >= 1e6) return (v / 1e6).toFixed(2) + 'M';
    if(v >= 1e3) return (v / 1e3).toFixed(0) + 'k';
    return String(v);
  }

  var W = 900;
  function draw(){
    while(svg.firstChild) svg.removeChild(svg.firstChild);
    W = Math.max(svg.clientWidth || 900, 360);
    svg.setAttribute('viewBox', '0 0 ' + W + ' ' + H);
    svg.setAttribute('height', H);

    // y gridlines, one per decade
    for(var d = Math.ceil(l0); d <= l1; d++){
      var v = Math.pow(10, d), yy = y(v);
      mk('line', {x1: PADL, x2: W - PADR, y1: yy, y2: yy, class: 'cgrid'});
      mk('text', {x: PADL - 8, y: yy + 3, class: 'ctick', 'text-anchor': 'end'})
        .textContent = sol(v);
    }
    // x ticks at slot boundaries, thinned to fit
    var bounds = [], last = null;
    D.pts.forEach(function(p, i){ if(p[0] !== last){ bounds.push([i, p[0]]); last = p[0]; } });
    var step = Math.ceil(bounds.length / Math.max(2, Math.floor(W / 130)));
    bounds.forEach(function(b, n){
      if(n % step) return;
      mk('line', {x1: x(b[0]), x2: x(b[0]), y1: PADT, y2: H - PADB, class: 'cgridv'});
      mk('text', {x: x(b[0]), y: H - PADB + 14, class: 'ctick', 'text-anchor': 'middle'})
        .textContent = b[1];
    });

    // the gap between the two, so the story reads without tracing two lines
    var band = [], back = [];
    D.pts.forEach(function(p, i){
      if(p[2] > 0 && p[3] > 0){ band.push(x(i) + ',' + y(p[3])); back.unshift(x(i) + ',' + y(p[2])); }
    });
    if(band.length > 1)
      mk('polygon', {points: band.concat(back).join(' '), class: 'cband'});

    // a run of consecutive rounds we bid in; a break means we bid nothing
    // a point is [slot, round, ours, winner]; winner drawn first so ours sits
    // on top where the two coincide
    [[3, D.win, 'cwin'], [2, D.ours, 'cours']].forEach(function(s){
      var run = [];
      function flush(){
        if(run.length > 1) mk('polyline', {points: run.join(' '), class: 'cline ' + s[2], stroke: s[1]});
        else if(run.length === 1) mk('circle', {cx: +run[0].split(',')[0], cy: +run[0].split(',')[1], r: 1.6, fill: s[1]});
        run = [];
      }
      D.pts.forEach(function(p, i){
        var v = p[s[0]];
        if(v > 0) run.push(x(i) + ',' + y(v)); else flush();
      });
      flush();
    });

    // rounds with no offer of ours, marked on the axis rather than the floor
    D.pts.forEach(function(p, i){
      if(p[2] > 0) return;
      mk('line', {x1: x(i), x2: x(i), y1: H - PADB, y2: H - PADB + 5, class: 'cnone'});
    });

    // direct labels, so identity is never colour alone
    var lastPt = D.pts[D.pts.length - 1];
    if(lastPt[3] > 0) mk('text', {x: W - PADR + 6, y: y(lastPt[3]) + 3, class: 'clabel', fill: D.win}).textContent = 'winner';
    var lastOurs = null;
    for(var i = D.pts.length - 1; i >= 0; i--) if(D.pts[i][2] > 0){ lastOurs = D.pts[i]; break; }
    if(lastOurs) mk('text', {x: W - PADR + 6, y: y(lastOurs[2]) + 3, class: 'clabel', fill: D.ours}).textContent = 'ours';

    mk('line', {x1: PADL, x2: PADL, y1: PADT, y2: H - PADB, class: 'caxis'});
    mk('line', {x1: PADL, x2: W - PADR, y1: H - PADB, y2: H - PADB, class: 'caxis'});
    hair = mk('line', {x1: 0, x2: 0, y1: PADT, y2: H - PADB, class: 'chair', opacity: 0});
  }

  var hair = null;
  function nearest(px){
    var i = Math.round((px - PADL) / Math.max(1, (W - PADL - PADR)) * (D.pts.length - 1));
    return Math.max(0, Math.min(D.pts.length - 1, i));
  }
  svg.addEventListener('mousemove', function(ev){
    var r = svg.getBoundingClientRect();
    var px = (ev.clientX - r.left) * (W / r.width);
    if(px < PADL || px > W - PADR) return;
    var i = nearest(px), p = D.pts[i];
    if(hair){ hair.setAttribute('x1', x(i)); hair.setAttribute('x2', x(i)); hair.setAttribute('opacity', 1); }
    if(!tip){ tip = document.createElement('div'); tip.className = 'ctip'; document.body.appendChild(tip); }
    var gap = p[3] > 0 ? (100 * (p[3] - p[2]) / p[3]).toFixed(2) + '%' : '-';
    tip.innerHTML = '<b>' + p[0] + ' round ' + p[1] + '</b>'
      + '<span><i style="background:' + D.ours + '"></i>ours '
      + (p[2] > 0 ? p[2].toLocaleString() : 'no offer') + '</span>'
      + '<span><i style="background:' + D.win + '"></i>winner ' + p[3].toLocaleString() + '</span>'
      + '<span class="g">gap ' + gap + '</span>';
    tip.style.left = Math.min(ev.clientX + 14, window.innerWidth - tip.offsetWidth - 10) + 'px';
    tip.style.top = (ev.clientY + 16) + 'px';
  });
  svg.addEventListener('mouseleave', function(){
    if(hair) hair.setAttribute('opacity', 0);
    if(tip){ tip.remove(); tip = null; }
  });
  window.addEventListener('resize', draw);
  draw();
})();
"""

def analysis_page(start, end, threshold, identity):
    try:
        rep = analysis_run(start, end, threshold, identity)
    except ValueError as exc:
        rep = {"err": str(exc)}
    except Exception as exc:
        rep = {"err": f"{type(exc).__name__}: {exc}"}

    picked = rep.get("identity", identity)
    options = "".join(
        f'<option value="{html.escape(i)}"'
        + (" selected" if i == picked else "")
        + f">{html.escape(short_id(i))} &middot; {n} slots</option>"
        for i, n in rep.get("connectors", []))
    if picked and picked not in {i for i, _ in rep.get("connectors", [])}:
        options = (f'<option value="{html.escape(picked)}" selected>'
                   f"{html.escape(short_id(picked))}</option>") + options
    form = (
        f'<form class="aform" method="get" action="{RANGE_PATH}">'
        # method=get rebuilds the query string from the fields alone, so
        # without this the deployment falls out of the URL on every submit.
        f'<input type="hidden" name="dep" value="{html.escape(dep()["name"])}">'
        '<label>from<input name="start" value="' + html.escape(start) + '" '
        'placeholder="-24h or 2026-08-21"></label>'
        '<label>to<input name="end" value="' + html.escape(end or "") + '" '
        'placeholder="now"></label>'
        '<label>reward gap<input name="threshold" class="thin" value="'
        + html.escape(f"{threshold:g}") + '">%</label>'
        '<label>connector<select name="identity">' + options + "</select></label>"
        '<button type="submit">run</button></form>')

    if rep.get("err"):
        body = f'<div class="err">{html.escape(rep["err"])}</div>'
    elif not rep.get("slots"):
        body = (f'<div class="empty"><b>No slots for that connector in that '
                "range.</b><br>Pick another connector or widen the range.</div>")
    else:
        qs = urllib.parse.urlencode(
            {"dep": dep()["name"], "start": start, "end": end or "",
             "threshold": f"{threshold:g}", "identity": rep["identity"]})
        head = (f'<div class="ahead">'
                f'<span class="hascp"><code>{html.escape(rep["identity"])}</code>'
                f'{copy_btn(rep["identity"])}</span>'
                f'<span class="dim">{len(rep["slots"]):,} slots across '
                f'{len(rep["windows"]):,} leader windows &middot; '
                f'{rep["slots"][0]}&ndash;{rep["slots"][-1]} &middot; '
                f'{_ch_ts(rep["lo"])} to {_ch_ts(rep["hi"])} UTC</span></div>')
        body = head + "".join(
            f'<section class="asec"><h2>{n}. {title}</h2>{inner}</section>'
            for n, title, inner in (
                (1, "Winner landed it, we never offered it",
                 analysis_missing_html(rep["missing"], qs)),
                (2, "Commit-time replay in the simulator",
                 analysis_replay_html(rep["replay"])),
                (3, f"Rounds at least {threshold:g}% below the winner",
                 analysis_gap_html(rep["gap"])),
                (4, "Leader Sequencing &rarr; simulator context install",
                 analysis_install_html(rep["install"])),
                (5, "Reward per miniblock &mdash; our best offer against the "
                    "winning bid",
                 analysis_chart_html(rep["gap"]))))
    now_s = f"{dt.datetime.now(dt.UTC).timestamp():.3f}"
    scripts = (f"<script>{ANALYSIS_JS}</script>"
               f'<script>{TICK_JS.replace("__SERVER_NOW__", now_s)}</script>')
    return shell(f'{form}<main class="awrap">{body}</main>',
                 here="slots", leaf="range report",
                 subtitle="range report, many slots at once",
                 sel_path=RANGE_PATH,
                 sel_params={"start": start, "end": end or "",
                             "threshold": f"{threshold:g}"},
                 scripts=scripts)

# ================================================== the index and its pages
#
# PAGES is the single source of truth for what this dashboard offers. The
# home index, the breadcrumb and the router all read it, so a page cannot be
# advertised in the nav and 404, nor answer a route nothing links to.
#
# `ready: False` means the route exists and is named but has no query behind
# it yet. It renders a scaffold that says exactly that. An empty table would
# have been the lazier option and it lies -- it reads as "no data in this
# window" when the truth is "nobody has written this page".

SECTIONS = [
    ("tech", "Tech",
     "How the builder behaves — what it is connected to, how right it "
     "is, what it has been running, and what happened in one slot."),
    ("econ", "Economics",
     "What the builder is worth — against other clients, against a "
     "named validator, and in absolute reward terms."),
    ("system", "System",
     "The dashboard itself — is every store it reads current, and what "
     "does it read for what."),
]

PAGES = [
    dict(id="health", section="tech", path=HEALTH_PATH,
         title="perf",
         blurb="One builder, connector or relay at a time, and whether it is "
               "getting better or worse: win rate and reward per round, "
               "replay, commit, extend and probe timings, restarts and "
               "disconnects, skipped slots and fallback blocks, each against "
               "a baseline window.",
         ready=True),
    dict(id="offertl", section="tech", path="/tech/offer-timelines",
         title="offer timelines",
         blurb="Every builder's bidding for a slot, as a race \u2014 time "
               "down the spine, one column per builder, one bullet per "
               "offer, against when the relay opened the round.",
         ready=True),
    dict(id="offerdiff", section="tech", path="/tech/offer-diff", nav=False,
         title="offer diff",
         blurb="Any two offers off a slot's race, side by side: which "
               "transactions and bundles each carries that the other does "
               "not, what each pays as the relay scores it, and for our "
               "builder's missing ones, why it left them out.",
         ready=True),
    dict(id="perfhist", section="tech", path=perfhist.PATH, nav=False,
         title="performance history",
         blurb="p50 / p90 of every simulator and builder timing \u2014 "
               "probe, fallback probe, extend, check, replay, commit and the "
               "builder's scheduler phases \u2014 per builder over weeks, "
               "with each builder restart and simulator build marked, so a "
               "deploy that made things faster or slower shows where it "
               "landed.",
         ready=True),
    dict(id="accuracy", section="tech", path=ACCURACY_PATH,
         title="builder accuracy",
         blurb="How close what we offered is to what actually won — "
               "orders we never offered, ordering we got wrong, and reward "
               "left on the table.",
         ready=True,
         plan=["Winner refs that appear in no offer of ours for that round, "
               "split by whether we ever saw the order at all.",
               "Ordering accuracy: how much of the winner's execution order "
               "we reproduced, against the prefix-reuse baseline.",
               "Reward gap per round — winner reward against our best "
               "offer, and what the gap is made of.",
               "Per-connector and per-builder breakdown, so a bad connector "
               "does not read as a bad builder."]),
    dict(id="deployments", section="tech", path=DEPLOYHIST_PATH, nav=False,
         title="builder deployment history",
         blurb="What has been running where, and since when — builder, "
               "deploy time, run id, and the branch it was built from. Read "
               "from deployments.json, which is maintained by hand.",
         ready=True,
         plan=["A timeline per instance: run_id, first and last event, and "
               "the gaps between runs.",
               "Build/version per run, so a change in behaviour can be tied "
               "to a deploy rather than guessed at.",
               "Before/after on the headline metrics across a cutover.",
               "The instances that exist in ClickHouse but in no config — "
               "today that is FRA_1 and the city-client hosts."]),
    dict(id="lookup", section="tech", path=lookup.LOOKUP_PATH, nav=False,
         title="order lookup",
         blurb="One transaction or bundle across every store: the chain, "
               "every event our builders logged, the relay's ingestion, "
               "offers and execution results, our API's records, and what "
               "our relayer received and streamed to searchers.",
         ready=True),
    dict(id="slots", section="tech", path=SLOTS_PATH, nav=False,
         title="per slot analysis",
         blurb="One slot, end to end: every auction round, what we offered "
               "against what won, the simulator's DAG, the shred path, and "
               "the logs. Plus the range report over a window of slots.",
         ready=True),
    dict(id="searcher", section="tech", path=searcher.PATH,
         title="searcher bundles",
         blurb="Every searcher bundle a builder got while a GBX leader was "
               "producing: how many landed (by us, by another builder), why "
               "we did not land the rest, the top paying ones we missed, and "
               "each fee payer's landing rate.",
         ready=True),
    dict(id="gbxvals", section="tech", path=gbxvals.PATH,
         title="current gbx validators",
         blurb="Every validator a relay is running rounds for now: region, "
               "relay, when it joined, GBX slots in the last day, leader "
               "slots this epoch, stake, connector and client version. "
               "Copyable as CSV.",
         ready=True),

    dict(id="valcomp", section="econ", path=VALCOMP_PATH,
         title="specific val comparison",
         blurb="One of our validators against the comparable ones on other "
               "Agave block-building clients, matched on stake. Firedancer-"
               "run clients are never offered.",
         ready=True,
         plan=["Pick a validator by identity or vote account.",
               "Its own per-epoch reward history, split by stream.",
               "The counterfactual on the other clients at the same stake "
               "and the same epochs.",
               "Commission handled explicitly — Stakewiz reports bps, "
               "the FD report and Trillium report percent."]),
    dict(id="rewards", section="econ", path=REWARDS_PATH,
         title="gbx reward numbers",
         blurb="The reward distribution by scheduler: where the lamports "
               "actually sit across the last 30 days, with the compute-unit "
               "field and the per-day scalars.",
         ready=True),

    dict(id="freshness", section="system", path=system.FRESH_PATH,
         title="freshness",
         blurb="How old the newest row is in every store the dashboard reads, "
               "per writer, and how long each read took.",
         ready=True),
    dict(id="admin", section="system", path=admin.PATH,
         title="admin",
         blurb="Every store the dashboard reads, whether it answers and how "
               "fresh it is, and a password-protected form to change a "
               "store's credentials.",
         ready=True),
    dict(id="about", section="system", path=system.ABOUT_PATH,
         title="about",
         blurb="This build, the stores each page reads, and the caveats that "
               "change how the numbers should be read.",
         ready=True),
]

PAGE_BY_ID = {p["id"]: p for p in PAGES}
SECTION_LABEL = {sid: label for sid, label, _ in SECTIONS}


def crumb_html(here, leaf="", aside=""):
    """all metrics > Section > page [> leaf], plus an optional side link.

    `leaf` is for a sub-view that lives under a page rather than beside it --
    the range report under per-slot analysis. It demotes the page title to a
    link so the hierarchy stays walkable. `aside` is a sibling link and is
    deliberately NOT part of the trail; putting it in the trail is what made
    the range report read as its own grandchild."""
    p = PAGE_BY_ID.get(here) if here else None
    if not p:
        return ""
    sep = "<span>&rsaquo;</span>"
    title = html.escape(p["title"])
    if leaf:
        title = f'<a href="{html.escape(nav_href(p["path"]))}">{title}</a>'
        tail = f"{sep}<b>{html.escape(leaf)}</b>"
    else:
        title = f"<b>{title}</b>"
        tail = ""
    return (f'<nav class="crumb"><a href="{html.escape(nav_href(HOME_PATH))}">'
            f"all metrics</a>{sep}"
            f'<span class="sect">{html.escape(SECTION_LABEL[p["section"]])}</span>'
            f"{sep}{title}{tail}"
            + (f'<span class="caside">{aside}</span>' if aside else "")
            + "</nav>")


def shell(body, *, title="", subtitle="", here=None, sel_path=None,
          sel_params=None, jump=False, scripts="", leaf="", aside="",
          extra_css=""):
    """The chrome every page shares.

    Pulled out of page() during the split. It used to be inlined there, which
    is why the other three pages each grew their own slightly different
    header and their own slightly different set of nav links."""
    p = PAGE_BY_ID.get(here) if here else None
    doc_title = ("simbench" + (f" · {p['title']}" if p else "")
                 + (f" · {leaf}" if leaf else "") + title)
    crumb = crumb_html(here, leaf, aside)
    jump_form = ""
    if jump:
        jump_form = (f'<form class="jump" method="get" action="{SLOTS_PATH}">'
                     '<input name="slot" inputmode="numeric" pattern="[0-9]*" '
                     'placeholder="go to slot" aria-label="go to slot" />'
                     f'<input type="hidden" name="dep" value="{html.escape(dep()["name"])}" />'
                     "</form>")
    sel = ""
    if sel_path:
        sel = deploy_selector(sel_path, sel_params or {})
    return f"""<!doctype html><html><head><meta charset="utf-8">
<title>{html.escape(doc_title)}</title>
<meta name="viewport" content="width=device-width,initial-scale=1">
<style>{CSS}{ui.CSS}{winrate.CSS}{extra_css}</style></head><body>
<div class="app">
{ui.sidebar(PAGES, SECTIONS, here, nav_href)}
<main class="smain">
<header>
  <button type="button" class="stoggle" aria-label="pages">&#9776;</button>
  <h1><a href="{html.escape(nav_href(HOME_PATH))}">sim<span>bench</span></a></h1>
  <div class="sub">{subtitle}</div>
  {jump_form}
  {sel}
</header>
{crumb}
{body}
</main>
</div>
{scripts}
<script>{COPY_JS}</script>
<script>{ui.SIDEBAR_JS}</script>
</body></html>"""


def with_sidebar(here, doc):
    """The sidebar for a page that renders its own document instead of
    going through shell() (the rewards page)."""
    doc = doc.replace("</style>", ui.CSS + "</style>", 1)
    doc = doc.replace("<body>", '<body><div class="app">'
                      + ui.sidebar(PAGES, SECTIONS, here, nav_href)
                      + '<main class="smain">', 1)
    return doc.replace("</body>", "</main></div><script>" + ui.SIDEBAR_JS
                       + "</script></body>", 1)


def nav_href(path):
    """A link to a page, carrying ?dep= only if that page is keyed by it.

    Without this the index hung a stale ?dep= on the health page, which is
    keyed by instance_id and simply ignores it -- a parameter in the address
    bar that nothing on screen reflects is the exact confusion the explicit
    ?dep= work existed to remove."""
    return path if path in DEP_FREE_PATHS else purl(path)


def home_page():
    """The index. Every metric the dashboard can show, in two sections."""
    secs = []
    for sid, label, lede in SECTIONS:
        cards = []
        for p in PAGES:
            if p["section"] != sid or not p.get("nav", True):
                continue
            tag = ("" if p["ready"]
                   else '<span class="soon">not built yet</span>')
            # Title only. The blurbs are kept in PAGES -- they are the
            # written record of what each page is for -- but the index
            # reads better as a list of names than as seven paragraphs.
            cards.append(
                f'<a class="card{"" if p["ready"] else " pending"}" '
                f'href="{html.escape(nav_href(p["path"]))}" '
                f'title="{html.escape(p["blurb"])}">'
                f'<div class="cardh">{html.escape(p["title"])}{tag}</div>'
                "</a>")
        secs.append(f'<section class="idxsec"><h2>{html.escape(label)}</h2>'
                    f'<p class="idxlede">{html.escape(lede)}</p>'
                    f'<div class="idxgrid">{"".join(cards)}</div></section>')
    util = ('<div class="idxutil"><span>reference</span>'
            f'<a href="{html.escape(purl(REF_PATH))}">metrics reference '
            "&mdash; what counts as bad?</a></div>")
    return shell(f'<div class="idx">{"".join(secs)}{util}</div>',
                 subtitle="block-builder metrics",
                 sel_path=HOME_PATH, sel_params={})


def scaffold_html(p):
    """What an unbuilt page says. Deliberately not an empty table."""
    plan = "".join(f"<li>{html.escape(x)}</li>" for x in p.get("plan", []))
    body = ('<div class="scaffold"><div class="scafh">not built yet</div>'
            "<p>This page is routed and named, but nothing queries for it "
            "yet. It is listed on the index so the shape of the dashboard is "
            "visible before every page behind it is.</p>")
    if plan:
        body += ('<div class="scafp">What belongs here</div>'
                 f'<ul class="scaflist">{plan}</ul>')
    return body + "</div>"


def otel_or_explain(sql):
    """otel, with its one expected failure said in English.

    Both documented logins for 100.94.215.48:8124 -- `readonly_user` and
    `relay_analyst` -- stopped authenticating on 2026-10-17, so every
    otel-backed card fails identically. Left raw, that is a ClickHouse
    stack dump repeated once per builder; the panic cards are caught
    already, they just had nothing useful to print.

    The relay panel used to need this too and no longer does -- it reads
    mini_block_events_v2 now. Panic history has no second source: the
    panic text only ever existed in otel_logs, and CLAUDE.md notes the
    panic outruns the event sink, so bifrost_events never sees it.
    """
    try:
        return otel_main(sql)
    except Exception as exc:
        if "Authentication failed" in str(exc) or "AUTHENTICATION" in str(exc):
            raise RuntimeError(
                "otel is unreachable - both logins for the ClickStack host "
                "were retired on 2026-10-17, and panic text exists nowhere "
                "else. Needs a new credential.") from None
        raise


def health_page(qs=None):
    """BB health (was "connector & relay health"): see bbhealth.py. The old
    page's live cards are the top of the builder view.

    Connector & relay health, as it was:

    The one page that is NOT about a deployment. It is keyed by instance_id
    straight from ClickHouse, so every builder writing rows is reachable --
    including the ones no .env knows about. health.py holds the queries, the
    thresholds and the two instance maps.
    """
    # The *_main helpers deliberately, so no cookie can move this page's
    # data to another store behind the user's back.
    # relay(), not gattaca: the gattaca_relay.q proxy died with the
    # relay_analyst credential (rotated 2026-10-17). The Grafana datasource
    # reads mini_block_events_v2 directly and is the only live path to the
    # relay's own store.
    # relay_fast: every relay query here reads relay.mini_block_events_v2,
    # which the direct login serves without Grafana's proxy -- whose TLS
    # handshake times out now and then and blanked the win-rate card.
    panic_src = _health_panic_src()
    body = bbhealth.page(qs or {}, clickhouse_main, influx_series,
                         panic_src, relay_fast, relay, SOLANA_RPC,
                         _validator_names())
    return shell(body, here="health", subtitle="perf",
                 extra_css=health.CSS + accuracy.CSS + bbhealth.CSS)


def _otel_quick(sql):
    """otel_main, but give up in 3 s when the host does not even accept a
    connection: the old ClickStack has been unreachable since 2026-11-30 and
    a full query timeout is 60 s."""
    u = urllib.parse.urlparse(OTEL_URL or "")
    if not u.hostname:
        raise RuntimeError("OTEL_URL not configured")
    socket.create_connection((u.hostname, u.port or 80), timeout=3).close()
    return otel_main(sql)


def _health_panic_src():
    return bbhealth.panic_source(
        _otel_quick, os.environ.get("SLACK_BOT_TOKEN", ""),
        os.environ.get("BB_ALERTS_CHANNEL", "C0BVA8EDHMX"),
        os.path.join(os.path.dirname(os.path.abspath(__file__)), "panics.json"))


def _health_prefetch(builder):
    """Load bb health's default view of one builder into the caches, so a
    click on it is instant (bbhealth.start_warm, once per window)."""
    for tz in ("utc", "ist"):
        _health_prefetch_one(builder, tz)


def _health_prefetch_one(builder, tz):
    qs = {"kind": ["builder"], "id": [builder], "_tz": [tz]}
    health_page(qs)
    # not "live": current state, 30 s cache, recomputed on view anyway
    for part in ("fresh", "auction", "bank", "sim", "flow", "panics"):
        health_part(dict(qs, part=[part]))
    # the charts' "daily · 7 d" range ("hourly · 24 h" is the default view)
    for part in ("auction", "bank", "sim", "flow"):
        health_part(dict(qs, part=[part], bd=["week"]))


def health_part(qs=None):
    """One slow section of the bb health builder view (bbhealth.page_part),
    fetched by the page after it has shown the auction numbers."""
    return bbhealth.page_part(qs or {}, clickhouse_main, influx_series,
                              _health_panic_src(), relay_fast, relay,
                              SOLANA_RPC)


ACCURACY_PATH_SLOT = ACCURACY_PATH + "/slot"
ACCURACY_EXPORT = ACCURACY_PATH + "/export.csv"
OFFERTL_PATH = "/tech/offer-timelines"
OFFERTL_PATH_SLOT = OFFERTL_PATH + "/slot"
OFFERDIFF_PATH = "/tech/offer-diff"
OFFERDIFF_PATH_SLOT = OFFERDIFF_PATH + "/slot"
OFFERDIFF_PATH_PAIR = OFFERDIFF_PATH + "/pair"
OFFERDIFF_PATH_PROG = OFFERDIFF_PATH + "/progression"
OFFERDIFF_PATH_BUILD = OFFERDIFF_PATH + "/builder"
# Our own builders, for highlighting a win in a table full of Titan's.
OURS_RE = re.compile(r"^ASTRALANE", re.I)


def accuracy_page(qs):
    """Builder accuracy: who won each round, and did its contents land."""
    r = accuracy.parse_range(qs)
    # Same validator filter as the offer timelines: the region's connectors
    # over this window, named where the Firedancer report knows them.
    conns = []
    if not r["err"]:
        try:
            conns = accuracy.connectors_in(relay, r, region=r["region"],
                                           ch=clickhouse_main)
        except Exception:
            conns = []
    names = _validator_names()
    if r["connector"]:
        r["connector_label"] = names.get(r["connector"]) or ""
    # The picked validator's next leader slot, from the chain's schedule;
    # best effort, the page is the same page without it.
    nextlead = ""
    if r["connector"]:
        try:
            nextlead = accuracy.next_leader_html(
                accuracy.next_leader_slot(SOLANA_RPC, r["connector"]),
                r.get("connector_label") or r["connector"][:10] + "\u2026")
        except Exception as exc:
            nextlead = ('<div class="nextlead aqcap">next leader slot unknown: '
                        f"{html.escape(str(exc)[:120])}</div>")
    body = nextlead + accuracy.form_html(r, ACCURACY_PATH, region=True,
                              connectors=[(c, names.get(c) or "", n, src)
                                          for c, n, src in conns])
    if not r["err"] and r.get("metric") in (accuracy.SELECTION, accuracy.BOTH):
        body += accuracy.global_filter_html(_our_builders(r["region"]))
    if r["err"]:
        body += accuracy.table_html(r, [], 0, 0, OURS_RE)
    else:
        try:
            rows, shown, total = accuracy.rounds(relay, r,
                                                 region=r["region"],
                                                 connector=r["connector"])
            body += accuracy.stale_banner(accuracy.relay_tx_lag(relay))
            body += accuracy.table_html(r, rows, shown, total, OURS_RE,
                                        slot_ref=_slot_ref())
        except Exception as exc:
            body += ('<div class="herr" style="margin:20px 28px">the relay '
                     f"could not be read: {html.escape(str(exc)[:300])}</div>")
    return shell(body, here="accuracy", subtitle="builder accuracy",
                 extra_css=accuracy.CSS,
                 # OFFERS_JS defines window.__renderOffers; the fragment
                 # handler re-invokes it after each expansion
                 scripts=(f"<script>{accuracy.ACCURACY_JS}</script>"
                          f"<script>{OFFERS_JS}</script>"
                          f'<script>{TICK_JS.replace("__SERVER_NOW__", f"{time.time():.3f}")}</script>'))


def accuracy_slot_html(qs):
    """The expansion for one slot: the winners' contents against the block."""
    try:
        slot = int((qs.get("slot", [""])[0] or "0").strip())
    except ValueError:
        slot = 0
    if slot <= 0:
        return '<div class="dmeta">not a slot</div>'
    r = accuracy.parse_range({"mode": ["slot"], "slot": [str(slot)]})
    rows, _, _ = accuracy.rounds(
        relay, r, region=(qs.get("region", [""])[0] or "all").strip())
    if not rows:
        return ('<div class="dmeta">the relay recorded no chosen round for '
                "this slot</div>")
    # Only build what the metric selector asked for. The landing half costs
    # a block fetch plus two annotation lookups, the diff half costs two
    # more relay reads -- doing both when one is on screen is pure waste.
    metric = (qs.get("metric", [""])[0] or accuracy.LANDING).strip()
    if metric not in accuracy.METRICS:
        metric = accuracy.LANDING
    body, sigs, rew = "", None, None
    win = accuracy._chunk_window(rows)
    if metric == accuracy.PROFILE:
        return _profile_slot_html(slot, rows, win)
    if metric in (accuracy.SELECTION, accuracy.BOTH):
        # one fetch, not two: transactionDetails=accounts carries the
        # signatures as well, so it answers "did it land" and "what did it
        # pay" together
        try:
            rew = accuracy.block_rewards(SOLANA_RPC, slot)
            sigs = set(rew) or None
        except Exception:
            rew = None
    if metric in (accuracy.LANDING, accuracy.BOTH):
        # its own block read, not `sigs`: the reward map is keyed on EVERY
        # signature of a multi-signer tx (745 keys for 677 txs) and carries
        # no block time, so the header said "745 signatures · ?"
        d = accuracy.slot_detail(relay, clickhouse_main, SOLANA_RPC, slot,
                                 rows, None)
        sigs = d.get("block_sigs") or sigs
        body += accuracy.detail_html(d)
    if metric in (accuracy.SELECTION, accuracy.BOTH):
        try:
            keep = {}
            sel = accuracy.slot_selection(relay, clickhouse_main,
                                          SOLANA_RPC, slot, rows, sigs, rew,
                                          keep=keep)
            # titan-only bundles: which orders of our compared offer touch
            # the same accounts (accuracy.attach_conflicts)
            try:
                accuracy.attach_conflicts(sel, keep.get("contents") or {},
                                          clickhouse_main, relayer,
                                          SOLANA_RPC, win)
            except Exception as exc:
                for x in sel:
                    x["conflicts_why"] = f"could not be read: {str(exc)[:120]}"
            # Orders the block could not price (they did not land) get
            # their fee and tip from our relayer's packet log. Without
            # RELAYER_URL, or a packet it never saw, the cell stays blank.
            try:
                accuracy.price_from_packets(relayer, sel, win)
            except Exception:
                pass
            # orders none of our builders received: did they reach our
            # own API instead? Optional -- needs QUANT_CH_URL.
            try:
                accuracy.attach_api(clickhouse_quant, sel, win)
            except Exception:
                pass
            body += accuracy.selection_html(sel, slot)
        except Exception as exc:
            body += ('<div class="dmeta aqcap">the selection diff could not '
                     f"be built: {html.escape(str(exc)[:200])}</div>")
    return body


def _profile_slot_html(slot, rows, win):
    """The "declared CU / reward graph" metric: only the profile -- the
    same offer pairing the diff uses, without the diff."""
    try:
        rew = accuracy.block_rewards(SOLANA_RPC, slot)
    except Exception:
        rew = None
    try:
        plan, contents, _pm = accuracy.offer_plan(
            relay, clickhouse_main, rows, win,
            blocks={slot: (set(rew) or None) if rew else None})
        keep = {"plan": plan, "contents": contents}
    except Exception as exc:
        return ('<div class="dmeta aqcap">the offers could not be read: '
                f"{html.escape(str(exc)[:200])}</div>")
    # bytes: the block for what landed here, our relayer's packet log for
    # the rest; both optional, without them fewer transactions are priced
    try:
        blk_bytes = accuracy.block_tx_bytes(SOLANA_RPC, slot)
    except Exception:
        blk_bytes = {}
    try:
        bodies = accuracy.packet_bodies(
            relayer, accuracy.profile_sigs(keep) - set(blk_bytes), win)
    except Exception:
        bodies = {}
    try:
        segs = accuracy.jito_weights(relay)
    except Exception:
        segs = {}
    try:
        return accuracy.profile_html(accuracy.offer_profile(
            keep, blk_bytes, rew, bodies, segs))
    except Exception as exc:
        return ('<div class="dmeta aqcap">the CU/reward profile could not '
                f"be built: {html.escape(str(exc)[:200])}</div>")


_OUR_BUILDERS = {}


def _our_builders(region):
    """Our builder ids that offered in the last day, for the page-wide
    filter. Cached 10 minutes; empty if the store does not answer (the
    list then fills from the slots as they open)."""
    hit = _OUR_BUILDERS.get(region)
    if hit and time.time() - hit[0] < 600:
        return hit[1]
    try:
        _, rows = clickhouse_main(
            "SELECT DISTINCT local_builder_id FROM bifrost_miniblocks "
            "WHERE ts > now() - INTERVAL 1 DAY AND kind = 'selected'"
            f"{accuracy._our_region_sql(region)} ORDER BY 1")
        got = [r[0] for r in rows if r and r[0]]
    except Exception:
        got = []
    _OUR_BUILDERS[region] = (time.time(), got)
    return got


def _slot_ref():
    """(current slot, now) for the per-row 'N ago' estimate; None if the
    RPC is not configured or does not answer -- the tables are the same
    tables without it."""
    try:
        return (int(accuracy._rpc(SOLANA_RPC, "getSlot",
                                  [{"commitment": "processed"}])),
                time.time())
    except Exception:
        return None


def _validator_names():
    """leader identity -> name, from valcomp's cached Firedancer report."""
    try:
        return {v.get("leader"): v.get("name") or ""
                for v in valcomp.fd_report().get("validators") or []}
    except Exception:
        return {}


def lookup_page(qs):
    """Order lookup: one id across every store. See lookup.py."""
    src = {"ch": clickhouse_main, "relay": relay_fast,
           "quant": clickhouse_quant,
           "relayer": relayer if os.environ.get("RELAYER_URL") else None,
           "rpc": SOLANA_RPC,
           "tips": (accuracy.JITO_TIP_SET, accuracy.TIP_ACCOUNTS)}
    return shell(lookup.page_body(qs, src, accuracy.copy_val,
                                  _validator_names()),
                 here="lookup", subtitle="order lookup",
                 extra_css=accuracy.CSS + lookup.CSS)


def offer_timeline_page(qs, diff=False):
    """Every builder's bidding, slot by slot. Its own page rather than a
    mode of builder accuracy: it asks a different question (who OFFERED,
    not who won) off a different key, and it is the only view here that
    is about the auction rather than the block.

    `diff`: the offer diff page -- the same slot list and race, where a
    click picks an offer and two picks load their diff."""
    path = OFFERDIFF_PATH if diff else OFFERTL_PATH
    r = accuracy.parse_range(qs)
    # The validator filter lists the connectors the region's relays opened
    # rounds for in this window, named from the Firedancer report where it
    # knows them. Both lookups are best-effort: without them the page is
    # the same page with an emptier dropdown.
    conns = []
    if not r["err"]:
        try:
            conns = accuracy.connectors_in(relay, r, region=r["region"],
                                           ch=clickhouse_main)
        except Exception:
            conns = []
    names = _validator_names()
    opts = [(c, names.get(c) or "", n, src) for c, n, src in conns]
    if r["connector"]:
        r["connector_label"] = names.get(r["connector"]) or ""
    # The picked validator's next leader slot, from the chain's schedule;
    # best effort, the page is the same page without it.
    nextlead = ""
    if r["connector"]:
        try:
            nextlead = accuracy.next_leader_html(
                accuracy.next_leader_slot(SOLANA_RPC, r["connector"]),
                r.get("connector_label") or r["connector"][:10] + "\u2026")
        except Exception as exc:
            nextlead = ('<div class="nextlead aqcap">next leader slot unknown: '
                        f"{html.escape(str(exc)[:120])}</div>")
    body = nextlead + accuracy.form_html(r, path, metric=False, region=True,
                              connectors=opts)
    if diff:
        body += ('<div class="aqhead">Open a slot, then click two offers in '
                 "its race: A, then B. The diff "
                 "lists what each offer carries that the other does not, "
                 "what each order pays as the relay scores it, and for an "
                 "offer of ours, why it left the other's orders out. A third "
                 "click replaces the older pick; clicking a pick again drops "
                 "it.</div>")
    if r["err"]:
        body += accuracy.timeline_table_html(r, [], 0, 0, OURS_RE)
    elif not r["connector"] and r["mode"] != "slot":
        # every validator in the region at once is slow and rarely the
        # question: wait for a validator or a slot
        body += ('<div class="aqhead">Pick a validator (or enter a slot) to '
                 "load its offer timelines.</div>")
    else:
        try:
            slots, shown, total = accuracy.timeline_slots(
                relay, r, region=r["region"], connector=r["connector"],
                ch=clickhouse_main)
            body += accuracy.timeline_table_html(
                r, slots, shown, total, OURS_RE, slot_ref=_slot_ref(),
                names=names,
                frag=OFFERDIFF_PATH_SLOT if diff else OFFERTL_PATH_SLOT)
        except Exception as exc:
            body += ('<div class="herr" style="margin:20px 28px">the relay '
                     f"could not be read: {html.escape(str(exc)[:300])}</div>")
    return shell(body, here="offerdiff" if diff else "offertl",
                 subtitle="offer diff" if diff else "offer timelines",
                 extra_css=accuracy.CSS,
                 scripts=(f"<script>{accuracy.ACCURACY_JS}</script>"
                          + (f"<script>{accuracy.OFFDIFF_JS.replace('__PLOTLY_CDN__', rewards.PLOTLY_CDN)}</script>"
                             if diff else "")
                          + f"<script>{OFFERS_JS}</script>"
                          f'<script>{TICK_JS.replace("__SERVER_NOW__", f"{time.time():.3f}")}</script>'))


def offer_timeline_slot_html(qs, diff=False):
    try:
        slot = int((qs.get("slot", [""])[0] or "0").strip())
    except ValueError:
        slot = 0
    if slot <= 0:
        return '<div class="dmeta">not a slot</div>'
    reg = (qs.get("region", [""])[0] or "all").strip()
    d = accuracy.slot_timeline(relay, slot, accuracy.slot_window(relay, slot),
                               region=reg)
    if not d.get("rounds"):
        # Nothing in Gattaca's store: a relay of our own served this slot,
        # and only our builders' records describe it.
        try:
            d = accuracy.slot_timeline_ours(clickhouse_main, slot)
        except Exception as exc:
            return ('<div class="dmeta">the relay recorded nothing for this '
                    f"slot and our own store could not be read: "
                    f"{html.escape(str(exc)[:200])}</div>")
        if not d.get("rounds"):
            return ('<div class="dmeta">no builder offered into this slot, '
                    "in the relay's store or in ours</div>")
    return accuracy.timeline_html(d, names=_validator_names(), pick=diff,
                                  region=reg)


def offer_diff_progression(qs):
    """JSON for the offer diff page's winner-progression mode: each picked
    offer's transactions as (declared CU, consumed CU, reward)."""
    one = lambda k: (qs.get(k, [""])[0] or "").strip()
    try:
        slot = int(one("slot") or "0")
    except ValueError:
        slot = 0
    if slot <= 0:
        return {"error": "not a slot"}
    try:
        return accuracy.offer_progression(
            relay, clickhouse_main, SOLANA_RPC, slot,
            [u for u in one("u").split(",") if u], one("region") or "all",
            relayer_q=relayer)
    except ValueError as exc:
        return {"error": str(exc)[:300]}


def offer_diff_builder(qs):
    """JSON: one builder's every offer in one round, each against the one
    before it (the winner-progression view's consecutive-offer compare)."""
    one = lambda k: (qs.get(k, [""])[0] or "").strip()
    try:
        slot, rnd = int(one("slot") or "0"), int(one("round") or "-1")
    except ValueError:
        slot, rnd = 0, -1
    if slot <= 0 or rnd < 0 or not one("builder"):
        return {"error": "need a slot, a round and a builder"}
    try:
        return accuracy.builder_progression(relay, clickhouse_main, slot, rnd,
                                            one("builder"), one("region") or "all")
    except ValueError as exc:
        return {"error": str(exc)[:300]}


def offer_diff_pair_html(qs):
    """The diff of two picked offers, for the offer diff page."""
    one = lambda k: (qs.get(k, [""])[0] or "").strip()
    try:
        slot = int(one("slot") or "0")
    except ValueError:
        slot = 0
    if slot <= 0:
        return '<div class="dmeta">not a slot</div>'
    try:
        d = accuracy.offer_pair(relay, clickhouse_main, SOLANA_RPC, slot,
                                one("a"), one("b"), one("region") or "all",
                                relayer_q=relayer, quant_q=clickhouse_quant)
    except Exception as exc:
        return ('<div class="dmeta aqcap">the diff could not be built: '
                f"{html.escape(str(exc)[:300])}</div>")
    return accuracy.pair_html(d)


def accuracy_export_start(qs):
    """Kick off a whole-range scan for unlanded winner orders.

    `relay` all the way down. That used to be a quota argument; it is now
    the only option -- gattaca_relay.q went with the relay_analyst
    credential on 2026-10-17 and nothing else reaches the relay's store.
    """
    r = accuracy.parse_range(qs)
    if r["err"]:
        return {"error": r["err"]}
    kind = (qs.get("kind", ["misses"])[0] or "misses").strip()
    if kind not in accuracy.SCANS:
        return {"error": f"unknown export kind {kind!r}"}
    return {"job": accuracy.start_export(relay, clickhouse_main, SOLANA_RPC,
                                         r, kind),
            "kind": kind, "label": r["label"]}


def accuracy_export_status(qs):
    return accuracy.export_status((qs.get("job", [""])[0] or "").strip())


DEPLOY_FILE = os.path.join(os.path.dirname(os.path.abspath(__file__)),
                           "deployments.csv")
DEPLOY_COLS = ["builder_id", "deployed_at", "branch", "description"]
# The API writes every column except this one: a deployer knows what it
# shipped, not why. Descriptions stay a human edit to the file.
DEPLOY_API_COLS = ["builder_id", "deployed_at", "branch"]
DEPLOY_PUBLIC_URL = os.environ.get(
    "DEPLOY_PUBLIC_URL", "http://astralane-box:8899").rstrip("/")
DEPLOY_REPO = os.environ.get("DEPLOY_REPO",
                             "https://github.com/Astralane/block-builder")
# Set this and the endpoint requires it as X-Deploy-Token. Left unset the
# endpoint is open to anything that can reach the port, which the page says
# out loud rather than leaving to be discovered.
DEPLOY_API_TOKEN = os.environ.get("DEPLOY_API_TOKEN", "")
_deploy_lock = threading.Lock()


def deployment_rows():
    """Every deployment, newest first. Re-read on each request.

    Deliberately not cached: CI appends to this file between requests, and
    a deploy log you have to restart a server to see is one nobody trusts."""
    with open(DEPLOY_FILE, newline="", encoding="utf-8") as fh:
        rows = [dict(r) for r in csv.DictReader(fh)]
    rows = [r for r in rows if (r.get("builder_id") or "").strip()]
    rows.sort(key=lambda r: str(r.get("deployed_at") or ""), reverse=True)
    return rows


def deployment_append(rec):
    """Append one deployment. Returns the row as written.

    Under a lock and opened in append mode, because two pipelines finishing
    together is the normal case, not the edge one."""
    row = {k: str(rec.get(k, "") or "").replace("\r", " ").replace("\n", " ")
           for k in DEPLOY_COLS}
    with _deploy_lock:
        fresh = not os.path.exists(DEPLOY_FILE) or os.path.getsize(DEPLOY_FILE) == 0
        with open(DEPLOY_FILE, "a", newline="", encoding="utf-8") as fh:
            w = csv.DictWriter(fh, fieldnames=DEPLOY_COLS)
            if fresh:
                w.writeheader()
            w.writerow(row)
    return row


def branch_link(branch):
    if not branch:
        return "&mdash;"
    url = f"{DEPLOY_REPO.rstrip('/')}/tree/{urllib.parse.quote(branch)}"
    return (f'<a href="{html.escape(url)}" target="_blank" rel="noopener">'
            f"{html.escape(branch)}</a>")


def _deploy_row(r, first=False):
    desc = r.get("description") or ""
    return (f'<tr{" class=now" if first else ""}>'
            f'<td class="m">{html.escape(str(r.get("deployed_at") or "")) or "&mdash;"}</td>'
            f'<td class="m">{branch_link(r.get("branch", ""))}</td>'
            f'<td class="dnote">{html.escape(desc) if desc else chr(38) + "mdash;"}</td>'
            "</tr>")


def deployments_page():
    """Builder deployment history, one expandable block per builder.

    Collapsed it answers "what is running"; opened it answers "and what was
    running before that". Nothing in any store records the branch a builder
    was built from, so unlike every other page here this one is a written
    record rather than a derived one -- CI appends to it, humans annotate."""
    try:
        rows = deployment_rows()
    except FileNotFoundError:
        return shell(
            '<div class="scaffold"><div class="scafh">no data</div>'
            f"<p>Expected {html.escape(os.path.basename(DEPLOY_FILE))} beside "
            "app.py. It is created on the first POST to "
            "<code>/api/deployment</code>.</p></div>",
            here="deployments", subtitle="builder deployment history",
            extra_css=health.CSS)
    except (csv.Error, UnicodeDecodeError) as exc:
        return shell(
            '<div class="scaffold"><div class="scafh">csv will not parse'
            f"</div><p>{html.escape(str(exc)[:200])}</p></div>",
            here="deployments", subtitle="builder deployment history",
            extra_css=health.CSS)

    by_builder = {}
    for r in rows:
        by_builder.setdefault(r["builder_id"], []).append(r)

    banner = ""
    blocks = []
    for bid in sorted(by_builder):
        hist = by_builder[bid]
        cur, past = hist[0], hist[1:]
        inner = ('<table class="rtab dtab"><tr><th>deployed at (UTC)</th>'
                 "<th>branch</th><th>what shipped</th></tr>" + _deploy_row(cur, first=True)
                 + "".join(_deploy_row(r) for r in past) + "</table>")
        blocks.append(
            '<details class="dbuild"><summary>'
            f'<b>{html.escape(bid)}</b>'
            f'<span class="dsum">{html.escape(str(cur.get("deployed_at") or ""))}'
            f" &middot; {branch_link(cur.get('branch', ''))}</span>"
            f'<span class="dcount">{len(hist)} deployment'
            f'{"" if len(hist) == 1 else "s"}</span>'
            f"</summary>{inner}</details>")
    api = (
        '<details class="dapi"><summary>POST a deployment from CI</summary>'
        '<div class="dapib"><p>Append a row from a pipeline. Takes every '
        "field except the description, which stays a human edit.</p>"
        f"<pre>curl -X POST {html.escape(DEPLOY_PUBLIC_URL)}/api/deployment \\\n"
        "  -H 'Content-Type: application/json' \\\n"
        # Double quotes on these two lines, not single: the shell has to
        # expand $DEPLOY_API_TOKEN and $GITHUB_REF_NAME. Single-quoted, the
        # token goes over as the literal string and the call 401s.
        + ('  -H "X-Deploy-Token: $DEPLOY_API_TOKEN" \\\n'
           if DEPLOY_API_TOKEN else "")
        + '  -d "{\\"builder_id\\":\\"ASTRALANE_AMS_2\\",'
          '\\"branch\\":\\"$GITHUB_REF_NAME\\"}"</pre>'
        "<p><code>deployed_at</code> is optional and defaults to now, UTC. "
        "Form-encoded bodies work too.</p>"
        + ("" if DEPLOY_API_TOKEN else
           '<p class="dwarn"><b>This endpoint is currently unauthenticated.</b>'
           " Set <code>DEPLOY_API_TOKEN</code> in the environment and it will "
           "be required as <code>X-Deploy-Token</code>. Until then anything "
           "that can reach this port can append rows.</p>")
        + "</div></details>")
    return shell(banner + api + "".join(blocks), here="deployments",
                 subtitle="builder deployment history",
                 extra_css=health.CSS)


def snapshots_page(q):
    """Frozen comparisons: the index, or one of them."""
    sid = (q.get("id", [""])[0] or "").strip()
    body = valcomp.snapshots_body(sid, SNAPSHOT_PATH)
    scripts = f"<script>{COPY_JS}</script>"
    return shell(body, here="valcomp", leaf="snapshots",
                 subtitle="frozen comparisons",
                 extra_css=health.CSS + valcomp.CSS, scripts=scripts)


def valcomp_page():
    """Specific validator comparison.

    Keyed by nothing in the URL: both inputs are page state, and the whole
    comparison set ships with the page so changing either is instant."""
    aside = (f'<a href="{html.escape(nav_href(SNAPSHOT_PATH))}">'
             "snapshots &rarr;</a>")
    return shell(valcomp.body(clickhouse_main), here="valcomp",
                 subtitle="specific validator comparison",
                 aside=aside, extra_css=health.CSS + valcomp.CSS)


def scaffold_page(page_id):
    p = PAGE_BY_ID[page_id]
    return shell(scaffold_html(p), here=page_id,
                 subtitle=html.escape(p["title"]),
                 sel_path=p["path"], sel_params={})


class Handler(BaseHTTPRequestHandler):

    def _remember_deployment(self):
        if getattr(self, "_set_cookie", None) is None:
            return
        self.send_header(
            "Set-Cookie",
            f"instance={urllib.parse.quote(self._set_cookie)}; Path=/; "
            "Max-Age=31536000; SameSite=Lax")

    def _cookie_tz(self):
        """'ist' or 'utc': the sidebar's time-zone choice (theme.py)."""
        for part in (self.headers.get("Cookie", "") or "").split(";"):
            k, _, v = part.strip().partition("=")
            if k == "simbench_tz" and v in ("ist", "utc"):
                return v
        return "utc"

    def _cookie_dep(self):
        cookie = ""
        for part in (self.headers.get("Cookie", "") or "").split(";"):
            k, _, v = part.strip().partition("=")
            if k == "instance":
                cookie = urllib.parse.unquote(v)
        return cookie if known_instance(cookie) else ""

    def _pick_deployment(self, parsed):
        """Resolve the deployment from `dep=`, which every link now carries.

        Returns whether the cookie should be (re)written. A URL without
        `dep=` is not answered from the cookie any more -- _redirect_dep sends
        it to an explicit one first -- so by the time this returns, what is on
        screen and what is in the address bar agree."""
        qs = urllib.parse.parse_qs(parsed.query)
        asked = (qs.get("instance", [""])[0] or "").strip()
        if asked and known_instance(asked):
            set_dep(asked)
            return True
        set_dep(self._cookie_dep())
        return False

    def _redirect_dep(self, parsed):
        """Send a URL that names no builder to one that does.

        The builder used to live in a year-long cookie, invisible in the
        URL, so a page could answer as the mock under any heading. Rather than
        guess quietly, redirect: the last explicit choice if there is one,
        else DEFAULT_INSTANCE. Everything downstream then sees a URL that states
        which builder it is about, and so does the user."""
        qs = urllib.parse.parse_qs(parsed.query)
        asked = (qs.get("instance", [""])[0] or "").strip()
        if known_instance(asked):
            return False
        name = self._cookie_dep() or DEFAULT_INSTANCE
        if not known_instance(name):
            reg = instance_registry()
            name = next(iter(reg)) if reg else ""
        qs.pop("instance", None)
        qs.pop("dep", None)
        pairs = [("instance", name)] + [(k, v) for k, vs in qs.items()
                                        for v in vs]
        target = parsed.path + "?" + urllib.parse.urlencode(pairs)
        self.send_response(302)
        self.send_header("Location", target)
        self.send_header("Cache-Control", "no-store")
        self.send_header("Content-Length", "0")
        self.end_headers()
        return True

    def _send(self, body, code=200, ctype="text/html; charset=utf-8"):
        if isinstance(body, str):
            body = body.encode()
        self.send_response(code)
        self.send_header("Content-Type", ctype)
        self._remember_deployment()
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def _redirect(self, target):
        self.send_response(302)
        self.send_header("Location", target)
        self.send_header("Cache-Control", "no-store")
        self.send_header("Content-Length", "0")
        self.end_headers()

    def _redirect_legacy(self, parsed):
        """Old flat URLs still resolve, with their query intact.

        /analysis and /rewards were linked from elsewhere for months. They
        now live under a section, so rather than 404 an existing bookmark,
        send it on."""
        target = LEGACY_PATHS.get(parsed.path)
        if not target:
            return False
        self._redirect(target + ("?" + parsed.query if parsed.query else ""))
        return True

    # -------------------------------------------------------------- pages
    #
    # One entry per route. Each returns a string, and the plumbing around
    # them -- deployment, cookie, encoding, error box -- is identical, so it
    # lives once in do_GET rather than once per branch as it used to.

    def _page_home(self, q):
        return home_page()

    def _page_freshness(self, q):
        return shell(system.freshness_page(
            clickhouse_main, influx_series, relay_fast, relay, valcomp.fd_report,
            os.path.join(os.path.dirname(os.path.abspath(__file__)), "panics.json")),
            here="freshness", subtitle="data freshness")

    def _page_about(self, q):
        return shell(system.about_page(PAGES, SECTIONS), here="about",
                     subtitle="about this dashboard")

    def _page_health(self, q):
        # kind / id / window / baseline are in the address now (bb health)
        return health_page(q)

    def _page_accuracy(self, q):
        return accuracy_page(q)

    def _searcher_stores(self):
        ch = (CH_URL, CH_USER, CH_PASS, CH_DB)
        rel = (os.environ.get("RELAYER_URL", ""), os.environ.get("RELAYER_USER", ""),
               os.environ.get("RELAYER_PASS", ""), os.environ.get("RELAYER_DB", "relayer"))
        relay = (RELAY_CH_URL, RELAY_CH_USER, RELAY_CH_PASS, "relay")
        return ch, rel, relay

    def _page_searcher(self, q):
        ents = bbhealth.builders_fast(clickhouse_main)
        ents = [e for e in ents if "MOCK" not in e] or ents
        default = health.DEFAULT_INSTANCE if health.DEFAULT_INSTANCE in ents else ents[0]
        return shell(searcher.page(q or {}, ents, default), here="searcher",
                     subtitle="searcher bundles",
                     extra_css=searcher.CSS + bbhealth.CSS)

    def _frag_searcher(self, q):
        ch, rel, relay = self._searcher_stores()
        if not (rel[0] and relay[0]):
            return ('<div class="sberr">needs RELAYER_URL (payloads) and RELAY_CH_URL '
                    "(the relay's execution results) to be set</div>")
        ents = bbhealth.builders_fast(clickhouse_main)
        default = health.DEFAULT_INSTANCE if health.DEFAULT_INSTANCE in ents else ents[0]
        return searcher.part(q or {}, ch, rel, relay, ents, default,
                             accuracy.TIP_ACCOUNTS, accuracy.JITO_TIP_SET)

    def _page_gbxvals(self, q):
        return shell(gbxvals.page(relay_fast, SOLANA_RPC, _validator_names()),
                     here="gbxvals", subtitle="current gbx validators",
                     extra_css=gbxvals.CSS)

    def _frag_accuracy_slot(self, q):
        try:
            return accuracy_slot_html(q)
        except Exception as exc:
            return ('<div class="dmeta">could not load: '
                    f"{html.escape(str(exc)[:200])}</div>")

    def _page_deployments(self, q):
        return deployments_page()

    def _page_perfhist(self, q):
        try:
            deploys = deployment_rows()
        except OSError:
            deploys = []
        body = perfhist.page(q or {}, deploys)
        body += ("<script>" + ui.CHART_JS.replace("__PLOTLY_CDN__",
                                                 rewards.PLOTLY_CDN)
                 + "</script>")
        return shell(body, here="perfhist", subtitle="performance history",
                     extra_css=perfhist.CSS + bbhealth.CSS)

    def _page_valcomp(self, q):
        return valcomp_page()

    def _page_snapshots(self, q):
        return snapshots_page(q)

    def _page_reference(self, q):
        return reference_page()

    def _page_rewards(self, q):
        one = lambda k: (q.get(k, [""])[0] or None)
        return with_sidebar("rewards", rewards.rewards_page(
            CSS, purl, one("from"), one("to"),
            {k: one(k) for k in ("cu", "render", "hscale", "cam", "insp")},
            paths={"home": HOME_PATH, "self": REWARDS_PATH,
                   "reference": REF_PATH, "crumb": crumb_html("rewards")}))

    def _page_range(self, q):
        one = lambda k, d: (q.get(k, [d])[0] or d)
        try:
            thr = float(one("threshold", "5"))
        except ValueError:
            thr = 5.0
        return analysis_page(one("start", "-24h"), one("end", ""), thr,
                             one("identity", ""))

    def _page_slots(self, q):
        def as_int(name):
            try:
                return int(q.get(name, [""])[0])
            except ValueError:
                return None
        tab = q.get("tab", ["rounds"])[0]
        src = q.get("src", ["ours"])[0]
        return page(as_int("win"), as_int("slot"), as_int("round"),
                    tab if tab in ("compare", "timeline", "offers", "dag",
                                   "missing", "logs") else "rounds",
                    src if src in ("ours", "winner") else "ours",
                    partial=q.get("partial", ["0"])[0] == "1",
                    grade=("graded" if q.get("grade", [""])[0] == "graded"
                           else "all"),
                    tl=("sum" if q.get("tl", [""])[0] == "sum" else "full"))

    # ---------------------------------------------------------- fragments
    #
    # Loaded by fetch() into a page that is already open, so they are bare
    # HTML with no document around them and carry their own failure text --
    # a traceback in a <pre> would be injected straight into the host page.

    def _api_valcomp_status(self, q):
        return valcomp.job_status((q.get("job", [""])[0] or "").strip())

    def _frag_winrate(self, q):
        try:
            return winrate_html()
        except Exception as exc:
            return ('<div class="err">win rates unavailable: '
                    f"{html.escape(str(exc))[:200]}</div>")

    def _frag_winrate_history(self, q):
        try:
            return winrate_history_html()
        except Exception as exc:
            return ('<div class="err">win-rate history unavailable: '
                    f"{html.escape(str(exc))[:200]}</div>")

    def _frag_perf(self, q):
        try:
            return perf_stats_html()
        except Exception as exc:
            return ('<div class="err">performance stats unavailable: '
                    f"{html.escape(str(exc))[:200]}</div>")

    def _frag_orders(self, q):
        one = lambda k, d: (q.get(k, [d])[0] or d)
        try:
            return analysis_orders_html(
                one("start", "-24h"), one("end", ""),
                float(one("threshold", "5")), one("identity", ""),
                int(one("slot", "0")), int(one("round", "0")))
        except Exception as exc:
            return f'<span class="dim">{html.escape(str(exc)[:160])}</span>'

    def routes(self):
        return {
            HOME_PATH: (self._page_home, False),
            HEALTH_PATH: (self._page_health, False),
            OLD_HEALTH_PATH: (self._page_health, False),
            gbxvals.PATH: (self._page_gbxvals, False),
            searcher.PATH: (self._page_searcher, False),
            searcher.PART_PATH: (self._frag_searcher, True),
            system.FRESH_PATH: (self._page_freshness, False),
            system.ABOUT_PATH: (self._page_about, False),
            ACCURACY_PATH: (self._page_accuracy, False),
            ACCURACY_PATH_SLOT: (self._frag_accuracy_slot, True),
            OFFERTL_PATH: (self._page_offertl, False),
            OFFERTL_PATH_SLOT: (self._frag_offertl_slot, True),
            OFFERDIFF_PATH: (self._page_offerdiff, False),
            OFFERDIFF_PATH_SLOT: (self._frag_offerdiff_slot, True),
            OFFERDIFF_PATH_PAIR: (self._frag_offerdiff_pair, True),
            OFFERDIFF_PATH_PROG: (offer_diff_progression, "json"),
            OFFERDIFF_PATH_BUILD: (offer_diff_builder, "json"),
            DEPLOYHIST_PATH: (self._page_deployments, False),
            perfhist.PATH: (self._page_perfhist, False),
            lookup.LOOKUP_PATH: (lambda q: lookup_page(q), False),
            SLOTS_PATH: (self._page_slots, False),
            RANGE_PATH: (self._page_range, False),
            VALCOMP_PATH: (self._page_valcomp, False),
            SNAPSHOT_PATH: (self._page_snapshots, False),
            REWARDS_PATH: (self._page_rewards, False),
            REF_PATH: (self._page_reference, False),
            "/winrate": (self._frag_winrate, True),
            "/winrate/history": (self._frag_winrate_history, True),
            OLD_HEALTH_PATH + "/winrate-history": (health_winrate_history, True),
            bbhealth.PART_PATH: (health_part, True),
            "/perf": (self._frag_perf, True),
            "/analysis/orders": (self._frag_orders, True),
            "/api/valcomp/status": (self._api_valcomp_status, "json"),
            "/api/accuracy/export": (accuracy_export_start, "json"),
            "/api/accuracy/status": (accuracy_export_status, "json"),
            ACCURACY_EXPORT: (self._accuracy_export_file, "file"),
        }

    def _page_offertl(self, q):
        return offer_timeline_page(q)

    def _frag_offertl_slot(self, q):
        return offer_timeline_slot_html(q)

    def _page_offerdiff(self, q):
        return offer_timeline_page(q, diff=True)

    def _frag_offerdiff_slot(self, q):
        return offer_timeline_slot_html(q, diff=True)

    def _frag_offerdiff_pair(self, q):
        return offer_diff_pair_html(q)

    def _accuracy_export_file(self, q):
        """The finished CSV, by job id. See accuracy.export_file -- the
        client never names a path."""
        name, blob = accuracy.export_file((q.get("job", [""])[0] or "").strip())
        if blob is None:
            return None, None
        return name, blob

    def _admin_auth(self):
        """True when the request carries the admin password; otherwise the
        401 (or 503 when the page is off) has been sent."""
        if not admin.enabled():
            if self.command == "GET":
                self._send(shell(admin.page(), here="admin", subtitle="admin",
                                 extra_css=admin.CSS), 503)
            else:
                self._json({"error": "admin is off"}, 503)
            return False
        if admin.authorized(self.headers.get("Authorization")):
            return True
        self.send_response(401)
        self.send_header("WWW-Authenticate", 'Basic realm="simbench admin"')
        self.send_header("Content-Length", "0")
        self.end_headers()
        return False

    def do_GET(self):
        parsed = urllib.parse.urlparse(self.path)
        if parsed.path == admin.PATH:
            if self._admin_auth():
                q = urllib.parse.parse_qs(parsed.query)
                self._send(shell(admin.page(fresh=bool(q.get("fresh"))),
                                 here="admin", subtitle="admin",
                                 extra_css=admin.CSS))
            return
        if self._redirect_legacy(parsed):
            return
        route = self.routes().get(parsed.path)
        if route is None:
            self.send_error(404)
            return
        handler, mode = route
        is_fragment = mode is True
        # The health page is keyed by instance_id, not by deployment, so it
        # must not be bounced to a ?dep= URL -- that redirect would strip the
        # ?instance= the picker just set.
        if parsed.path not in DEP_FREE_PATHS:
            if self._redirect_dep(parsed):
                return
            remember = self._pick_deployment(parsed)
            self._set_cookie = dkey() if remember else None
        else:
            set_dep(self._cookie_dep())
            self._set_cookie = None
        q = urllib.parse.parse_qs(parsed.query)
        q["_tz"] = [self._cookie_tz()]
        try:
            body = handler(q)
        except Exception as exc:
            if mode == "json":
                self._json({"state": "error", "error": str(exc)[:300]}, 500)
                return
            if is_fragment:
                body = ('<div class="err">'
                        f"{html.escape(str(exc))[:200]}</div>")
            else:
                body = f"<pre>{html.escape(str(exc))}</pre>"
        if mode == "json":
            self._json(body)
            return
        if mode == "file":
            name, blob = body
            if blob is None:
                self.send_error(404, "no such export")
                return
            self.send_response(200)
            self.send_header("Content-Type", "text/csv; charset=utf-8")
            self.send_header("Content-Disposition",
                             f'attachment; filename="{name}"')
            self.send_header("Content-Length", str(len(blob)))
            self.end_headers()
            self.wfile.write(blob)
            return
        if not is_fragment:
            body = ui.finish(body)
        self._send(body)

    # ------------------------------------------------------------ write
    #
    # The only endpoint on this server that changes anything. Append-only:
    # it can add a deployment, never edit or remove one.

    def _json(self, obj, code=200):
        body = json.dumps(obj).encode()
        self.send_response(code)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def _post_valcomp(self, rec):
        ours = str(rec.get("ours", "") or "").strip()
        other = str(rec.get("other", "") or "").strip()
        try:
            days = int(rec.get("days") or valcomp.DAYS_DEFAULT)
        except (TypeError, ValueError):
            days = valcomp.DAYS_DEFAULT
        days = max(1, min(valcomp.DAYS_MAX, days))
        if not ours or not other:
            self._json({"error": "both validators are required"}, 400)
            return
        if ours == other:
            self._json({"error": "pick two different validators"}, 400)
            return
        self._json({"job": valcomp.start_job(ours, other, days),
                    "days": days}, 202)

    def do_POST(self):
        parsed = urllib.parse.urlparse(self.path)
        if parsed.path.startswith(admin.PATH + "/"):
            if not self._admin_auth():
                return
            if not admin.same_origin(self.headers):
                self._json({"error": "cross-origin request refused"}, 403)
                return
            try:
                n = int(self.headers.get("Content-Length") or 0)
                body = json.loads(self.rfile.read(min(n, 100_000)).decode() or "{}")
            except (ValueError, json.JSONDecodeError):
                self._json({"error": "bad body"}, 400)
                return
            code, out = admin.handle_post(parsed.path.rsplit("/", 1)[-1],
                                          body if isinstance(body, dict) else {},
                                          self.client_address[0])
            self._json(out, code)
            return
        if parsed.path == "/api/valcomp/snapshot":
            try:
                n = int(self.headers.get("Content-Length") or 0)
                if n <= 0 or n > 40_000_000:
                    raise ValueError("body must be 1..40MB")
                rec = json.loads(self.rfile.read(n).decode() or "{}")
            except (ValueError, json.JSONDecodeError) as exc:
                self._json({"error": f"bad body: {str(exc)[:120]}"}, 400)
                return
            try:
                sid = valcomp.snapshot_write(rec if isinstance(rec, dict)
                                             else {})
            except (ValueError, OSError) as exc:
                self._json({"error": str(exc)[:200]}, 400)
                return
            self._json({"ok": True, "id": sid}, 201)
            return
        if parsed.path == "/api/valcomp/fees":
            try:
                n = int(self.headers.get("Content-Length") or 0)
                rec = json.loads(self.rfile.read(n).decode() or "{}")
            except (ValueError, json.JSONDecodeError) as exc:
                self._json({"error": f"bad body: {str(exc)[:120]}"}, 400)
                return
            v = str((rec or {}).get("validator", "") or "").strip()
            day = str((rec or {}).get("day", "") or "").strip()[:10]
            if not v or not re.fullmatch(r"\d{4}-\d{2}-\d{2}", day):
                self._json({"error": "validator and day (YYYY-MM-DD) "
                                     "are required"}, 400)
                return
            self._json({"job": valcomp.start_fees_job(v, day)}, 202)
            return
        if parsed.path == "/api/valcomp/egress":
            try:
                n = int(self.headers.get("Content-Length") or 0)
                rec = json.loads(self.rfile.read(n).decode() or "{}")
            except (ValueError, json.JSONDecodeError) as exc:
                self._json({"error": f"bad body: {str(exc)[:120]}"}, 400)
                return
            v = str((rec or {}).get("validator", "") or "").strip()
            day = str((rec or {}).get("day", "") or "").strip()[:10]
            client = str((rec or {}).get("client", "") or "").strip()[:60]
            if not v or not re.fullmatch(r"\d{4}-\d{2}-\d{2}", day):
                self._json({"error": "validator and day (YYYY-MM-DD) "
                                     "are required"}, 400)
                return
            self._json({"job": valcomp.start_egress_job(clickhouse_quant, v,
                                                        day, client)}, 202)
            return
        if parsed.path == "/api/valcomp/run":
            try:
                n = int(self.headers.get("Content-Length") or 0)
                rec = json.loads(self.rfile.read(n).decode() or "{}")
            except (ValueError, json.JSONDecodeError) as exc:
                self._json({"error": f"bad body: {str(exc)[:120]}"}, 400)
                return
            self._post_valcomp(rec if isinstance(rec, dict) else {})
            return
        if parsed.path != "/api/deployment":
            self._json({"error": "no such endpoint"}, 404)
            return
        if DEPLOY_API_TOKEN:
            sent = self.headers.get("X-Deploy-Token", "")
            # Constant-time: this is a shared secret in a CI variable.
            if not hmac.compare_digest(sent, DEPLOY_API_TOKEN):
                self._json({"error": "bad or missing X-Deploy-Token"}, 401)
                return
        try:
            n = int(self.headers.get("Content-Length") or 0)
        except ValueError:
            n = 0
        if n <= 0 or n > 64_000:
            self._json({"error": "body must be 1..64000 bytes"}, 400)
            return
        raw = self.rfile.read(n).decode("utf-8", "replace")
        ctype = (self.headers.get("Content-Type") or "").split(";")[0].strip()
        try:
            if ctype == "application/json":
                rec = json.loads(raw)
                if not isinstance(rec, dict):
                    raise ValueError("body must be a JSON object")
            else:
                rec = {k: v[0] for k, v in
                       urllib.parse.parse_qs(raw, keep_blank_values=True).items()}
        except (json.JSONDecodeError, ValueError) as exc:
            self._json({"error": f"unparseable body: {str(exc)[:120]}"}, 400)
            return
        extra = sorted(set(rec) - set(DEPLOY_API_COLS))
        if extra:
            # Rejected rather than ignored: a pipeline sending `description`
            # or a typo'd key should hear about it, not have it swallowed.
            self._json({"error": "unknown field(s): " + ", ".join(extra),
                        "accepts": DEPLOY_API_COLS}, 400)
            return
        missing = [k for k in ("builder_id", "run_id", "branch")
                   if not str(rec.get(k, "") or "").strip()]
        if missing:
            self._json({"error": "missing: " + ", ".join(missing),
                        "accepts": DEPLOY_API_COLS}, 400)
            return
        when = str(rec.get("deployed_at", "") or "").strip()
        if when:
            try:
                dt.datetime.fromisoformat(when.replace("Z", "+00:00"))
            except ValueError:
                self._json({"error": "deployed_at must be ISO 8601, "
                                     "e.g. 2026-10-13 11:30:00"}, 400)
                return
        else:
            when = dt.datetime.now(dt.UTC).strftime("%Y-%m-%d %H:%M:%S")
        try:
            row = deployment_append({**rec, "deployed_at": when,
                                     "description": ""})
        except OSError as exc:
            self._json({"error": f"could not write: {str(exc)[:120]}"}, 500)
            return
        self._json({"ok": True, "written": row}, 201)

    def log_message(self, *_):
        pass


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--port", type=int, default=8899)
    ap.add_argument("--host", default="127.0.0.1")
    args = ap.parse_args()
    print(f"simbench -> http://{args.host}:{args.port}")
    # performance history: roll Influx and ClickHouse timings into
    # cache/perfhist.sqlite3 in the background (see perfhist.py)
    perfhist.start(clickhouse_main, influx_series)
    # bb health's builder picker, kept warm (bbhealth.start_warm)
    bbhealth.start_warm(clickhouse_main, prefetch=_health_prefetch)
    ThreadingHTTPServer((args.host, args.port), Handler).serve_forever()
