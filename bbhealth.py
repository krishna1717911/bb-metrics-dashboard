"""BB health: one builder, connector or relay at a time, and whether it is
getting better or worse.

Every number on the page is computed twice, for the window being looked at
and for a baseline window of the same length (the window before it, the same
hours a day earlier, or a week earlier), and shown as a KPI tile with the
change between the two coloured by whether it is good news. Every chart
draws the window as a solid line and the baseline, shifted onto the same
clock, as a dashed one.

What each view reads:

  builder    the relay's round log (offers, wins, reward per round, the gap
             to the winner, rejections, time to first offer), the simulator's
             own timings in Influx (replay, commit/promote, extend, probe),
             and our event log (restarts, relay disconnects, extend and probe
             drops, flow). The live cards of the old connector & relay health
             page stay at the top.
  connector  the relay's rounds for that validator, the chain (blocks it
             produced, skipped leader slots, fallback blocks we did not
             offer on), its heartbeat gaps and relay handshakes, and the
             Firedancer report's daily reward figures.
  relay      the relay's rounds, its connectors, our and Titan's win rates,
             our rejections by reason, and connector handshakes.

Query helpers are injected (see page()), so this module holds no
credentials and opens no connections of its own.
"""

import concurrent.futures as cf
import contextvars
import datetime as dt
import html
import json
import re
import threading
import time
import urllib.parse
import urllib.request

import accuracy
import health
import ui
import valcomp
from rewards import PLOTLY_CDN

T = "relay.mini_block_events_v2"
ACC = "('best', 'not_best', 'tail')"
TIMING = "('index_mismatch', 'slot_mismatch', 'no_round_open')"
# Our production builders: house prefix, never a mock (a mock's offers are
# graded builder_not_eligible by policy and would pollute every rate).
OURS = "(builder_id LIKE 'ASTRALANE%' AND builder_id NOT LIKE '%MOCK%')"
TITAN = "(builder_id LIKE 'TITAN%')"
F = "%Y-%m-%d %H:%M:%S"
SLOTS_PER_EPOCH = 432_000         # getEpochSchedule: no warmup on mainnet

KINDS = [("builder", "builder health"), ("compare", "builder before / after"),
         ("connector", "connector health"), ("relay", "relay health")]
# the before / after view: window lengths around a pivot time, in minutes
SPANS = [(15, "15 min"), (30, "30 min"), (60, "1 h"), (120, "2 h"),
         (180, "3 h"), (360, "6 h"), (720, "12 h"), (1440, "24 h"),
         (4320, "3 days"), (10080, "7 days")]
ALL_PARTS = ("winrate", "live", "auction", "bank", "sim", "flow", "panics")
# the page renders "winrate" at once; these follow, in this order
LAZY_PARTS = (("auction", "reward and auction"), ("bank", "bank status"),
              ("sim", "simulator timings"), ("flow", "stability and flow"),
              ("live", "live cards"), ("panics", "panics"))
PART_TTL = 3900             # s: windowed data -- a window ends on a whole
                            # bucket, so its key changes when its data would
LIVE_TTL = 30               # s: the live cards are current state
OTEL_RETRY_S = 600          # after an otel failure, skip otel this long
KINDS = [("builder", "window"), ("compare", "before / after a deploy"),
         ("ctime", "before / after a time")]
CMP_KINDS = ("compare", "ctime")
CMP_BUCKETS = [1, 2, 5, 10, 15, 30, 60, 120, 360]
CMP_POINTS = 40            # auto bucket: at most this many per chart
WINDOWS = [(0, "today (since 00:00 UTC)"), (1, "last 1 hour"), (6, "last 6 hours"), (24, "last 24 hours"),
           (72, "last 3 days"), (168, "last 7 days")]
VS = [("prev", "the window before it"), ("day", "the same hours a day earlier"),
      ("week", "the same hours a week earlier")]
BUCKETS = [5, 15, 30, 60, 120, 360]     # all divide a day: buckets align
BUCKET_MIN = {0: 60, 1: 5, 6: 15, 24: 60, 72: 120, 168: 360}

_cache, _lock = {}, threading.Lock()


def _cached(key, fn, ttl=60):
    now = time.time()
    with _lock:
        hit = _cache.get(key)
        if hit and now - hit[0] < ttl:
            return hit[1]
    val = fn()
    with _lock:
        _cache[key] = (now, val)
    return val


def _q(s):
    return str(s).replace("\\", "").replace("'", "")


def _i(v):
    try:
        return int(float(v))
    except (TypeError, ValueError):
        return 0


def _f(v):
    try:
        return float(v)
    except (TypeError, ValueError):
        return None


# ================================================================ params

def parse(qs):
    one = lambda k: (qs.get(k, [""])[0] or "").strip()
    kind = one("kind") if one("kind") in dict(KINDS) else "builder"
    try:
        win = int(one("win") or 24)
    except ValueError:
        win = 24
    if win not in dict(WINDOWS):
        win = 24
    vs = one("vs") if one("vs") in dict(VS) else "prev"
    try:
        bm = int(one("bucket") or 0)
    except ValueError:
        bm = 0
    auto = bm not in BUCKETS
    bm = BUCKET_MIN[win] if auto else bm
    end, err, start = None, "", None
    start_in = one("start")
    if kind == "builder" and not start_in and not one("end"):
        # nothing picked: today, from 00:00 in the zone the reader chose
        off = dt.timedelta(minutes=330 if one("_tz") == "ist" else 0)
        now0 = dt.datetime.now(dt.UTC).replace(tzinfo=None)
        start_in = f"{(now0 + off).replace(hour=0, minute=0, second=0, microsecond=0) - off:%Y-%m-%d %H:%M}"
    if start_in:
        # the window runs FROM the picked time for its length (capped at now)
        try:
            start = dt.datetime.strptime(start_in[:16].replace("T", " "),
                                         "%Y-%m-%d %H:%M")
            end = start + dt.timedelta(hours=win or 24)
        except ValueError:
            err = "pick the start time with the picker"
    elif one("end"):
        try:
            end = dt.datetime.strptime(one("end")[:16].replace("T", " "),
                                       "%Y-%m-%d %H:%M")
        except ValueError:
            err = "the end time must look like 2026-11-09 12:00 (UTC)"
    now = dt.datetime.now(dt.UTC).replace(tzinfo=None, second=0, microsecond=0)
    if start is not None and auto:
        # a start off the grid (IST midnight is 18:30 UTC) gets the coarsest
        # automatic spacing that lands on it, so the window starts where
        # picked and no point covers a part-step
        mod = start.hour * 60 + start.minute
        if mod % bm:
            bm = max(x for x in BUCKETS if x <= bm and mod % x == 0) \
                if any(x <= bm and mod % x == 0 for x in BUCKETS) else bm
    if start is not None and start >= now:
        err = err or "the start time is in the future: pick an earlier one"
    end = min(end or now, now)
    # whole buckets only: a window ending mid-bucket draws its last point
    # from a fraction of the time, which reads as a cliff on every count
    end = end.replace(hour=0, minute=0) + dt.timedelta(
        minutes=(end.hour * 60 + end.minute) // bm * bm)
    if start is not None and start < end:
        lo = start.replace(hour=0, minute=0) + dt.timedelta(
            minutes=(start.hour * 60 + start.minute) // bm * bm)
        cur = (lo, end)
        shift = {"prev": (end - lo).total_seconds() / 3600, "day": 24, "week": 168}[vs]
    elif win == 0:
        # today: midnight UTC to now; "the window before" is yesterday's
        # same hours, so it is the same thing as "a day earlier"
        cur = (end.replace(hour=0, minute=0), end)
        shift = {"prev": 24, "day": 24, "week": 168}[vs]
    else:
        cur = (end - dt.timedelta(hours=win), end)
        shift = {"prev": win, "day": 24, "week": 168}[vs]
    if cur[1] <= cur[0]:                       # just after midnight
        cur = (cur[0], cur[0] + dt.timedelta(minutes=bm))
    base = (cur[0] - dt.timedelta(hours=shift), cur[1] - dt.timedelta(hours=shift))
    out = {"kind": kind, "id": one("id"), "win": win, "vs": vs,
           "nobase": kind == "builder",
           "end_in": one("end"), "start_in": start_in, "cur": cur, "base": base, "shift": shift,
           "bucket": bm, "bucket_auto": auto, "err": err}
    if kind in CMP_KINDS:
        out.update(_parse_cmp(one, now))
    return out


def _parse_cmp(one, now):
    """The before / after view: a pivot time, how far back the 'before'
    window reaches and how far forward the 'after' one does (default: to
    now, and the same length before), and whether to cut both to the same
    number of rounds."""
    err, at, until = "", None, None
    raw = one("at_custom") if one("at") == "custom" else one("at")
    if raw:
        try:
            at = dt.datetime.strptime(raw[:19].replace("T", " ") + ":00"[len(raw[:19]) - 16:],
                                      "%Y-%m-%d %H:%M:%S")
        except ValueError:
            err = "pick the deploy, or a time with the picker"
    since = None
    if one("since"):
        try:
            since = dt.datetime.strptime(one("since")[:16].replace("T", " "),
                                         "%Y-%m-%d %H:%M")
        except ValueError:
            err = "pick the before start with the picker"
    if one("until"):
        try:
            until = dt.datetime.strptime(one("until")[:16].replace("T", " "),
                                         "%Y-%m-%d %H:%M")
        except ValueError:
            err = err or "pick the end time with the picker"
    at = at or now - dt.timedelta(minutes=30)
    spans = dict(SPANS)
    aft = one("after") or "now"
    if aft != "now" and not (aft.isdigit() and int(aft) in spans):
        aft = "now"
    bef = one("before") or "same"
    if bef != "same" and not (bef.isdigit() and int(bef) in spans):
        bef = "same"
    if at >= now:
        err = err or "the pivot time is in the future: pick a time before now"
    a_hi = min(now, until) if until else (
        now if aft == "now" else min(now, at + dt.timedelta(minutes=int(aft))))
    if until and until <= at:
        err = err or "the end has to be after the deploy"
    if since and since >= at:
        err = err or "the before window has to start before the deploy"
    a_len = a_hi - at
    b_lo = at - (a_len if bef == "same" else dt.timedelta(minutes=int(bef)))
    try:
        cb = int(one("cbucket") or 0)
    except ValueError:
        cb = 0
    cauto = cb not in CMP_BUCKETS
    if cauto:
        total = (a_hi - b_lo).total_seconds() / 60
        cb = next((m for m in CMP_BUCKETS if total / m <= CMP_POINTS),
                  CMP_BUCKETS[-1])
    return {"at": at, "at_in": one("at"), "at_custom": one("at_custom"),
            "until_in": one("until"), "since": since, "since_in": one("since"),
            "after": aft, "before": bef,
            "match": one("match") == "rounds", "before_w": (b_lo, at),
            "after_w": (at, a_hi), "cbucket": cb, "cbucket_auto": cauto,
            "err": err}


def _t(t):
    """A bound as SQL text: whole seconds, or microseconds when the bound
    has them (the before / after view cuts windows on a round's own
    timestamp, and rounds come in bursts inside one second)."""
    return f"{t:{F}}" + (f".{t.microsecond:06d}" if t.microsecond else "")


def _w(col, win):
    return f"{col} >= '{_t(win[0])}' AND {col} < '{_t(win[1])}'"


def _pad(col, win, minutes=5):
    return (f"{col} >= '{_t(win[0] - dt.timedelta(minutes=minutes))}' "
            f"AND {col} < '{_t(win[1] + dt.timedelta(minutes=minutes))}'")


# ================================================================ entities

def builders(ch):
    return [i["id"] for i in health.instances(ch)]


# The builder picker is a 24 h scan of bifrost_events: 1-11 s depending on
# load, paid by whoever loads the page first after the cache expires. A
# background thread keeps it fresh instead, and the page takes the last list.
_warm = {"ents": None, "started": False}
_warm_lock = threading.Lock()
WARM_EVERY_S = 240


def start_warm(ch, prefetch=None):
    """Keep the picker fresh; with `prefetch(builder)`, also load every
    builder's default view into the caches once per default window (the
    window moves on the hour), one builder at a time."""
    with _warm_lock:
        if _warm["started"]:
            return
        _warm["started"] = True

    def loop():
        done_for = None
        while True:
            try:
                got = builders(ch)
                if got:
                    _warm["ents"] = got
            except Exception:
                pass
            try:
                # the live cards' run table: one full scan at start, then
                # only the minutes since (health._runs)
                health._runs(ch, _warm["ents"] or [], 1)
            except Exception:
                pass
            win = parse({"kind": ["builder"]})["cur"]
            if prefetch and _warm["ents"] and win != done_for:
                for b in _warm["ents"]:
                    try:
                        prefetch(b)
                    except Exception:
                        pass
                done_for = win
            time.sleep(WARM_EVERY_S)
    threading.Thread(target=loop, name="bbhealth-warm", daemon=True).start()


def builders_fast(ch):
    start_warm(ch)
    if _warm["ents"]:
        return _warm["ents"]
    got = builders(ch)
    if got:
        _warm["ents"] = got
    return got


def connectors(rq):
    def go():
        _, rows = rq(f"SELECT connector_identity, uniqExact(slot) AS n FROM {T} "
                     "WHERE timestamp > now() - INTERVAL 7 DAY "
                     "  AND event = 'round_opened' AND connector_identity != '' "
                     "GROUP BY connector_identity ORDER BY n DESC")
        return [(r[0], _i(r[1])) for r in rows if r[0]]
    return _cached("conns", go, ttl=600)


def relays(rq):
    def go():
        _, rows = rq(f"SELECT instance_id, count() AS n FROM {T} "
                     "WHERE timestamp > now() - INTERVAL 7 DAY "
                     "  AND event = 'round_opened' AND instance_id != '' "
                     "GROUP BY instance_id ORDER BY instance_id")
        return [r[0] for r in rows if r[0]]
    return _cached("relays", go, ttl=600)


# ================================================================ buckets
#
# Every query returns one row per time bucket of additive quantities (counts
# and sums). A window's KPI is the sum over its buckets, so the tile and the
# chart can never disagree; a mean is a sum over a count, never a mean of
# means.

def _rows_to_buckets(cols, rows):
    out = {}
    for r in rows:
        d = dict(zip(cols, r))
        k = str(d.pop("b"))[:19].replace("T", " ")
        out[k] = {c: _f(v) or 0.0 for c, v in d.items()}
    return out


def _sum(buckets, col):
    return sum(b.get(col, 0.0) for b in buckets.values())


def _ratio(buckets, num, den, scale=1.0):
    d = _sum(buckets, den)
    return scale * _sum(buckets, num) / d if d else None


def _epoch(t):
    return int(t.replace(tzinfo=dt.UTC).timestamp())


def _bucket(col, minutes, origin=None):
    """Bucket start. With `origin` the grid is laid from that instant (the
    before / after pivot) instead of from midnight, so no bucket straddles
    it; `col` must then be a DateTime64."""
    if origin is None:
        return f"toStartOfInterval({col}, INTERVAL {int(minutes)} MINUTE) AS b"
    P, S = _epoch(origin), int(minutes) * 60
    return (f"toDateTime({P} + toInt64(floor((toUnixTimestamp64Milli({col}) "
            f"/ 1000 - {P}) / {S})) * {S}, 'UTC') AS b")


# ---------------------------------------------------- relay, round level

def _chosen(win):
    return (f"SELECT mini_block_uuid FROM {T} WHERE {_w('timestamp', win)} "
            "AND event = 'round_chosen'")


def builder_relay(rq, score, b, win, bm, origin=None):
    """One row per round the builder offered in: its offers, rejections,
    best accepted score, whether it won (chosen or tail), the winner's
    score, and how long after the round opened its first offer came."""
    B = _q(b)
    me = f"event = 'submitted' AND builder_id = '{B}'"
    sql = (
        f"SELECT {_bucket('r.first', bm, origin)}, count() AS rounds, "
        " uniqExact(r.c, r.s) AS slots, "
        " sum(r.offers) AS offers, sum(r.rejected) AS rejected, "
        " sum(r.timing) AS timing, sum(greatest(r.won, r.tail)) AS wins, "
        " countIf(r.best > 0) AS best_n, sumIf(r.best, r.best > 0) AS best_sum, "
        " countIf(w.win > 0) AS win_n, sumIf(w.win, w.win > 0) AS win_sum, "
        " countIf(w.win > 0 AND r.best > 0 AND greatest(r.won, r.tail) = 0) AS lost_n, "
        " sumIf(toInt64(w.win) - toInt64(r.best), w.win > 0 AND r.best > 0 "
        "       AND greatest(r.won, r.tail) = 0) AS gap_sum, "
        " sum(w.titan) AS titan_wins, "
        " countIf(r.lat >= 0) AS lat_n, sumIf(r.lat, r.lat >= 0) AS lat_sum, "
        # per bucket only: a percentile cannot be summed into the window tile
        " quantileIf(0.5)(r.lat, r.lat >= 0) AS lat_p50, "
        " quantileIf(0.9)(r.lat, r.lat >= 0) AS lat_p90, "
        " quantileIf(0.99)(r.lat, r.lat >= 0) AS lat_p99 "
        "FROM (SELECT connector_identity AS c, slot AS s, index_in_slot AS i, "
        f"  minIf(timestamp, {me}) AS first, "
        f"  countIf({me}) AS offers, "
        f"  countIf({me} AND reason NOT IN {ACC}) AS rejected, "
        f"  countIf({me} AND reason IN {TIMING}) AS timing, "
        f"  maxIf({score}, {me} AND reason IN {ACC}) AS best, "
        f"  maxIf(1, {me} AND reason = 'tail') AS tail, "
        f"  maxIf(1, {me} AND mini_block_uuid IN ({_chosen(win)})) AS won, "
        "   if(minIf(timestamp, event = 'round_opened') > toDateTime64('2001-01-01', 9), "
        "      (toUnixTimestamp64Micro(minIf(timestamp, " + me + ")) - "
        "       toUnixTimestamp64Micro(minIf(timestamp, event = 'round_opened'))) / 1000.0, "
        "      -1) AS lat "
        f" FROM {T} WHERE {_w('timestamp', win)} "
        f"  AND (event = 'round_opened' OR ({me})) "
        " GROUP BY c, s, i HAVING offers > 0) AS r "
        "LEFT JOIN (SELECT connector_identity AS c, slot AS s, index_in_slot AS i, "
        f"  max({score}) AS win, max(builder_id LIKE 'TITAN%') AS titan "
        f" FROM {T} WHERE {_pad('timestamp', win)} "
        f"  AND event = 'submitted' AND mini_block_uuid IN ({_chosen(win)}) "
        "  GROUP BY c, s, i) AS w ON r.c = w.c AND r.s = w.s AND r.i = w.i "
        "GROUP BY b ORDER BY b")
    return _rows_to_buckets(*rq(sql))


def scope_relay(rq, score, cond, win, bm):
    """The same round-level view for a connector or a relay (`cond` picks
    which): every round it opened, whether one of OUR builders offered and
    won, Titan likewise, the winner's score and our best."""
    ours = f"event = 'submitted' AND {OURS}"
    titan = f"event = 'submitted' AND {TITAN}"
    won = f"(mini_block_uuid IN ({_chosen(win)}) OR reason = 'tail')"
    sql = (
        f"SELECT {_bucket('r.t', bm)}, count() AS rounds, "
        " countIf(r.our_offers > 0) AS our_rounds, sum(r.our_won) AS our_wins, "
        " countIf(r.titan_offers > 0) AS titan_rounds, sum(r.titan_won) AS titan_wins, "
        " sum(r.any_won) AS decided, sum(r.our_offers) AS our_offers, "
        " sum(r.our_rej) AS our_rej, sum(r.our_timing) AS our_timing, "
        " countIf(r.win > 0) AS win_n, sumIf(r.win, r.win > 0) AS win_sum, "
        " countIf(r.our_best > 0) AS best_n, sumIf(r.our_best, r.our_best > 0) AS best_sum "
        "FROM (SELECT connector_identity AS c, slot AS s, index_in_slot AS i, "
        "  min(timestamp) AS t, "
        "  countIf(event = 'round_opened') AS opened, "
        f"  countIf({ours}) AS our_offers, "
        f"  countIf({ours} AND reason NOT IN {ACC}) AS our_rej, "
        f"  countIf({ours} AND reason IN {TIMING}) AS our_timing, "
        f"  maxIf({score}, {ours} AND reason IN {ACC}) AS our_best, "
        f"  maxIf(1, {ours} AND {won}) AS our_won, "
        f"  countIf({titan}) AS titan_offers, "
        f"  maxIf(1, {titan} AND {won}) AS titan_won, "
        f"  maxIf(1, event = 'submitted' AND {won}) AS any_won, "
        f"  maxIf({score}, event = 'submitted' AND mini_block_uuid IN ({_chosen(win)})) AS win "
        f" FROM {T} WHERE {_w('timestamp', win)} AND {cond} "
        " GROUP BY c, s, i HAVING opened > 0) AS r "
        "GROUP BY b ORDER BY b")
    return _rows_to_buckets(*rq(sql))


def relay_extra(rq, relay_id, win, bm):
    """Connectors the relay served, and connector handshakes (reconnects)."""
    R = _q(relay_id)
    a = _rows_to_buckets(*rq(
        f"SELECT {_bucket('timestamp', bm)}, uniqExact(connector_identity) AS conns, "
        " uniqExact(slot) AS slots "
        f"FROM {T} WHERE {_w('timestamp', win)} AND instance_id = '{R}' "
        " AND event = 'round_opened' GROUP BY b ORDER BY b"))
    try:
        hs = _rows_to_buckets(*rq(
            f"SELECT {_bucket('timestamp', bm)}, count() AS handshakes "
            f"FROM relay.connector_handshakes WHERE {_w('timestamp', win)} "
            f" AND instance_id = '{R}' GROUP BY b ORDER BY b"))
    except Exception:
        hs = {}
    for k, v in hs.items():
        a.setdefault(k, {}).update(v)
    return a


def relay_reasons(rq, relay_id, win):
    _, rows = rq(
        "SELECT builder_id, reason, count() AS n "
        f"FROM {T} WHERE {_w('timestamp', win)} AND instance_id = '{_q(relay_id)}' "
        f" AND event = 'submitted' AND reason NOT IN {ACC} AND {OURS} "
        "GROUP BY builder_id, reason ORDER BY n DESC LIMIT 40")
    return [(r[0], r[1] or "(none)", _i(r[2])) for r in rows]


# ---------------------------------------------------- simulator (Influx)

SIM = [("replay", "sim-commit", '"winner" = 2',
        "replaying another builder's winning mini-block onto the real bank"),
       ("commit", "sim-commit", '"winner" = 1',
        "promoting our own winning mini-block (the commit of a round we won)"),
       ("extend", "sim-extend", "", "one extend batch on the held prefix"),
       ("probe", "sim-probe", "", "one bundle probe")]


def _ix_time(t):
    return (t.strftime("%Y-%m-%dT%H:%M:%S")
            + (f".{t.microsecond:06d}" if t.microsecond else "") + "Z")


def sim(ixs, host, win, bm):
    """{name: {"buckets": {...}, "kpi": {...}}} for the four timings, the
    four measurements asked in parallel."""
    with cf.ThreadPoolExecutor(len(SIM)) as ex:
        got = ex.map(lambda spec: _sim_one(ixs, host, win, bm, spec), SIM)
        return dict(zip([spec[0] for spec in SIM], got))


def _sim_kpi(ixs, host, win, spec):
    """count, sum, p50, p99 of body_us over one window, no buckets."""
    _name, meas, cond, _ = spec
    where = (f"\"host_id\" = '{_q(host)}' AND time >= '{_ix_time(win[0])}' "
             f"AND time < '{_ix_time(win[1])}'" + (f" AND {cond}" if cond else ""))
    sel = ('count("body_us") AS n, sum("body_us") AS s, '
           'percentile("body_us", 50) AS p50, percentile("body_us", 99) AS p99')
    for ser in ixs(f'SELECT {sel} FROM "{meas}" WHERE {where}'):
        for row in ser["values"]:
            return dict(zip(ser["columns"], row))
    return {}


def _sim_one(ixs, host, win, bm, spec, offset_s=0):
    _name, meas, cond, _ = spec
    where = (f"\"host_id\" = '{_q(host)}' AND time >= '{_ix_time(win[0])}' "
             f"AND time < '{_ix_time(win[1])}'" + (f" AND {cond}" if cond else ""))
    sel = ('count("body_us") AS n, sum("body_us") AS s, '
           'percentile("body_us", 50) AS p50, percentile("body_us", 99) AS p99')
    bk = {}
    for ser in ixs(f'SELECT {sel} FROM "{meas}" WHERE {where} '
                   f"GROUP BY time({int(bm)}m"
                   + (f", {int(offset_s)}s)" if offset_s else ")")):
        for row in ser["values"]:
            d = dict(zip(ser["columns"], row))
            if not d.get("n"):
                continue
            k = d["time"][:19].replace("T", " ")
            bk[k] = {"n": _f(d["n"]) or 0, "s": _f(d["s"]) or 0,
                     "p50": _f(d["p50"]), "p99": _f(d["p99"])}
    kp = {}
    for ser in ixs(f'SELECT {sel} FROM "{meas}" WHERE {where}'):
        for row in ser["values"]:
            kp = dict(zip(ser["columns"], row))
    return {"buckets": bk, "kpi": kp}


# ---------------------------------------------------- our event log

def builder_events(ch, b, win, bm):
    B = _q(b)
    bk = _rows_to_buckets(*ch(
        f"SELECT {_bucket('ts', bm)}, "
        " countIf(stage = 'scheduler' AND event = 'received') AS recv, "
        " countIf(event = 'dropped' AND reason = 'extend_refused') AS ext_ref, "
        " countIf(event = 'dropped' AND reason = 'probe_failed') AS probe_fail, "
        " countIf(stage = 'network' AND event = 'disconnected') AS relay_disc "
        f"FROM bifrost_events WHERE instance_id = '{B}' AND {_w('ts', win)} "
        " AND ((stage = 'scheduler' AND event IN ('received', 'dropped')) "
        "      OR (stage = 'network' AND event = 'disconnected')) "
        "GROUP BY b ORDER BY b"))
    # A run is a process lifetime (a fresh run_id per start). One whose
    # first event falls inside the window is a restart in the window.
    _, runs = ch(
        "SELECT run_id, toString(min(ts)) AS first FROM bifrost_events "
        f"WHERE instance_id = '{B}' "
        f"  AND ts >= '{win[0] - dt.timedelta(hours=1):{F}}' AND ts < '{win[1]:{F}}' "
        f"GROUP BY run_id HAVING min(ts) >= '{win[0]:{F}}' ORDER BY first")
    return bk, [(r[0], r[1][:19]) for r in runs]


# Every builder panic is posted to #bb-alerts as one line:
#   [ASTRALANE_AMS_1 e68b5c8a5] ERROR panic: thread=NetworkTile
#   location=bifrost-builder/src/relay.rs:74:9 message=latest relay frame ...
# That channel is the only live record of the panic text since the otel
# logins were retired (2026-10-17), so it is read through Slack's API.
PANIC_RE = re.compile(
    r"^\[(?P<inst>[A-Za-z0-9_]+) (?P<build>[0-9a-f]{6,40})\] ERROR panic: "
    r"(?:thread=(?P<thread>\S+) )?(?:location=(?P<loc>\S+) )?"
    r"(?:message=)?(?P<msg>.*)$", re.S)


def parse_panic(text):
    """One #bb-alerts message -> dict, or None if it is not a panic line."""
    m = PANIC_RE.match(html.unescape(text or "").strip())
    if not m:
        return None
    d = m.groupdict()
    d["msg"] = d["msg"].strip()
    return d


def snapshot_panics(path, b, win):
    """Panics from panics.json, a snapshot of every panic line in #bb-alerts
    (pulled by hand; see its `note`). Returns (rows, covered_to)."""
    def load():
        with open(path) as fh:
            return json.load(fh)
    doc = _cached(f"snap:{path}", load, ttl=300)
    lo, hi = f"{win[0]:{F}}", f"{win[1]:{F}}"
    rows = [(r["at"], r["build"], r["thread"], r["location"], r["message"])
            for r in doc.get("panics") or []
            if r["instance"] == b and lo <= r["at"] < hi]
    return sorted(rows), doc.get("covers_to") or ""


# A start this soon after an ERROR line means that error killed the process:
# panic -> 1 s abort -> restart lands 2-3 s later in every one of the 54
# panics 10-17 -> 11-09; a planned restart after "simulator gone" took 48 s.
PANIC_GAP_S = 10


def otel_panics(ot, b, win):
    """Panics from otel_logs, read as the builder actually leaves them.

    The panic hook's own "panic: ..." line (common/src/panic_hook.rs) does
    not survive: the process aborts a second later, before the log shipper
    drains. What does survive is the panic site's own ERROR line -- the
    panic message itself ("latest relay frame rejected: ...", "winner order
    bytes invariant failed: ...") -- and the next process's "starting
    bifrost builder" line, which carries the build. So a panic is the last
    ERROR line within PANIC_GAP_S before a start; a start with no ERROR
    line before it is an exit without a logged error (a deploy or a kill).
    Checked against #bb-alerts 10-17 -> 11-09.

    Returns (panics, quiet_starts): panics as (time, build, thread,
    location, message), quiet starts as (time, build)."""
    B = _q(b)
    lo = f"'{win[0]:{F}}'"
    starts = ot(
        "SELECT toString(Timestamp), LogAttributes['build'] FROM otel_logs "
        f"WHERE ServiceName = '{B}' AND Timestamp >= {lo} "
        f"  AND Timestamp < toDateTime64('{win[1]:{F}}', 9) + INTERVAL {PANIC_GAP_S} SECOND "
        "  AND Body = 'starting bifrost builder' ORDER BY Timestamp")
    errors = ot(
        "SELECT toString(Timestamp), Body FROM otel_logs "
        f"WHERE ServiceName = '{B}' "
        f"  AND Timestamp >= toDateTime64({lo}, 9) - INTERVAL {PANIC_GAP_S} SECOND "
        f"  AND Timestamp < '{win[1]:{F}}' "
        "  AND SeverityText IN ('error', 'ERROR') ORDER BY Timestamp")
    ts = lambda x: dt.datetime.strptime(x[:19], F)
    errs = [(ts(t), t, body) for t, body in errors]
    panics, quiet = [], []
    prev_build = ""
    for t, build in starts:
        st = ts(t)
        before = [e for e in errs if st - dt.timedelta(seconds=PANIC_GAP_S) <= e[0] < st]
        if before:
            et, raw, body = before[-1]
            if win[0] <= et < win[1]:
                hook = body.startswith("panic: ")
                panics.append((raw[:19], prev_build or build or "", "", "",
                               body.split("\n", 1)[0][7 if hook else 0:][:400]))
        elif win[0] <= st < win[1]:
            quiet.append((t[:19], build or ""))
        prev_build = build or prev_build
    return panics, quiet


_otel_down = {"until": 0.0, "why": ""}


def panic_source(ot, token, channel, snapshot_path):
    """`fn(builder, window) -> (rows, label, covered_to)`, from the first
    source that answers: otel_logs (the panic hook's own log, once a
    working ClickStack login is configured), #bb-alerts live (with a Slack
    bot token), else the panics.json snapshot. `covered_to` is where the
    snapshot ends (empty for a live source); a restart after it cannot be
    told apart from a deploy and is shown as an exit not yet classified."""
    def fn(b, win):
        why = []
        # The otel store has been unreachable since 2026-11-30, and each
        # try waited out a 60 s timeout -- twice per page load. One failure
        # now parks it for OTEL_RETRY_S.
        if time.time() >= _otel_down["until"]:
            try:
                rows, quiet = otel_panics(ot, b, win)
                return rows, "otel_logs, live", quiet
            except Exception as exc:
                _otel_down["until"] = time.time() + OTEL_RETRY_S
                _otel_down["why"] = str(exc)[:90]
        why.append("otel: " + (_otel_down["why"] or "unreachable")
                   + " (not retried for "
                   + f"{max(0, int(_otel_down['until'] - time.time()))} s)")
        if token:
            try:
                return slack_panics(token, channel, b, win), "#bb-alerts, live", ""
            except Exception as exc:
                why.append("Slack: " + str(exc)[:90])
        rows, upto = snapshot_panics(snapshot_path, b, win)
        return rows, (f"#bb-alerts snapshot (to {upto} UTC) &mdash; no live "
                      "source answered: " + html.escape("; ".join(why))), upto
    return fn


def slack_panics(token, channel, b, win):
    """[(utc time, build, thread, location, message)] for builder `b` from
    #bb-alerts over `win`. Needs a bot token with channels:history (or
    groups:history) in the channel."""
    if not token:
        raise RuntimeError(
            "panics are read from #bb-alerts, and no SLACK_BOT_TOKEN is set "
            "for this dashboard (a bot token with channels:history, invited "
            "to the channel). The otel store that used to hold the panic "
            "text has had no working login since 2026-10-17.")
    lo = win[0].replace(tzinfo=dt.UTC).timestamp()
    hi = win[1].replace(tzinfo=dt.UTC).timestamp()

    def fetch():
        msgs, cursor = [], ""
        for _ in range(50):                       # 50 pages x 200 messages
            qs = urllib.parse.urlencode(
                {"channel": channel, "oldest": f"{lo:.6f}", "latest": f"{hi:.6f}",
                 "limit": 200, "inclusive": "true", **({"cursor": cursor} if cursor else {})})
            req = urllib.request.Request(
                "https://slack.com/api/conversations.history?" + qs,
                headers={"Authorization": "Bearer " + token})
            with urllib.request.urlopen(req, timeout=30) as resp:
                doc = json.load(resp)
            if not doc.get("ok"):
                raise RuntimeError("Slack: " + str(doc.get("error")))
            msgs += doc.get("messages") or []
            cursor = (doc.get("response_metadata") or {}).get("next_cursor") or ""
            if not cursor:
                break
        return msgs
    out = []
    for m in _cached(f"bba:{channel}:{lo:.0f}:{hi:.0f}", fetch, ttl=120):
        d = parse_panic(m.get("text"))
        if d and d["inst"] == b:
            t = dt.datetime.fromtimestamp(float(m.get("ts") or 0), dt.UTC)
            out.append((t.strftime(F), d["build"], d["thread"] or "",
                        d["loc"] or "", d["msg"]))
    return sorted(out)


# ---------------------------------------------------- connector, chain side

def _rpc(url, method, params):
    req = urllib.request.Request(url, data=json.dumps(
        {"jsonrpc": "2.0", "id": 1, "method": method, "params": params}).encode(),
        headers={"Content-Type": "application/json"})
    with urllib.request.urlopen(req, timeout=30) as resp:
        doc = json.load(resp)
    if doc.get("error"):
        raise RuntimeError(str(doc["error"])[:200])
    return doc.get("result")


def leader_slots(rpc_url, ident, lo, hi):
    """The validator's leader slots in [lo, hi], from the leader schedule of
    every epoch the range touches."""
    out = []
    for ep in range(lo // SLOTS_PER_EPOCH, hi // SLOTS_PER_EPOCH + 1):
        start = ep * SLOTS_PER_EPOCH

        def go(start=start):
            got = _rpc(rpc_url, "getLeaderSchedule", [start, {"identity": ident}])
            return [start + i for i in (got or {}).get(ident, [])]
        out += [s for s in _cached(f"ls:{ident}:{start}", go, ttl=3600)
                if lo <= s <= hi]
    return out


def connector_chain(gq, rq, rpc_url, ident, win, bm):
    """Blocks produced, skipped leader slots and fallback blocks, per bucket.

    A fallback block is one this validator produced in a slot none of our
    builders offered on: either the relay opened no round for it at all
    (the connector was off GBX) or it did and we never bid."""
    C = _q(ident)
    _, span = gq("SELECT min(slot), max(slot) FROM solana.block_summary "
                 f"WHERE {_w('estimated_slot_time', win)}")
    lo, hi = (_i(span[0][0]), _i(span[0][1])) if span else (0, 0)
    _, blocks = gq(
        "SELECT slot, toString(estimated_slot_time), builder_tips + bifrost_tip "
        f"FROM solana.block_summary WHERE slot BETWEEN {lo} AND {hi} "
        f"AND leader = '{C}'")
    _, auction = rq(
        "SELECT slot, countIf(event = 'round_opened') > 0, "
        f" countIf(event = 'submitted' AND {OURS}) > 0 "
        f"FROM {T} WHERE {_pad('timestamp', win, 2)} AND connector_identity = '{C}' "
        "GROUP BY slot")
    opened = {_i(s) for s, o, _ in auction if str(o) in ("1", "true", "True")}
    offered = {_i(s) for s, _, x in auction if str(x) in ("1", "true", "True")}
    produced = {}
    for s, t, tips in blocks:
        produced[_i(s)] = (t[:19], _i(tips))
    lead = leader_slots(rpc_url, ident, lo, hi) if lo and rpc_url else []
    skipped = sorted(s for s in lead if s not in produced and s <= hi)

    def bucket_of(t):
        x = dt.datetime.strptime(t, F)
        m = (x.hour * 60 + x.minute) // bm * bm
        return (x.replace(hour=0, minute=0, second=0)
                + dt.timedelta(minutes=m)).strftime(F)
    bk = {}
    fb_rows = []
    for s, (t, tips) in produced.items():
        k = bk.setdefault(bucket_of(t), {})
        k["blocks"] = k.get("blocks", 0) + 1
        k["gbx"] = k.get("gbx", 0) + (1 if tips > 0 else 0)
        if s not in offered:
            k["fallback"] = k.get("fallback", 0) + 1
            why = ("relay opened no round" if s not in opened
                   else "rounds opened, none of our builders offered")
            k["noround" if s not in opened else "notoffered"] = (
                k.get("noround" if s not in opened else "notoffered", 0) + 1)
            fb_rows.append((s, t, why, tips))
    # skipped slots carry no block time; place them by slot distance from
    # the window's first slot at the nominal 200 ms (good enough to bucket)
    for s in skipped:
        t = (win[0] + dt.timedelta(milliseconds=200 * (s - lo))).strftime(F)
        k = bk.setdefault(bucket_of(t), {})
        k["skipped"] = k.get("skipped", 0) + 1
    k_all = {"leader": len(lead), "range": (lo, hi)}
    return bk, sorted(fb_rows), skipped, k_all


def heartbeat(gq, ident, win, gap_s=15):
    """Stretches where the connector's heartbeat (solana.slot_info, one row
    per slot while it is connected to a relay) went silent for more than
    `gap_s` seconds -- the connector disconnecting or its process dying."""
    _, rows = gq(
        "SELECT toUnixTimestamp(toStartOfInterval(start_at, INTERVAL 5 SECOND)) AS b "
        f"FROM solana.slot_info WHERE {_w('start_at', win)} "
        f"AND CAST(connector_pubkey AS String) = base58Decode('{_q(ident)}') "
        "GROUP BY b ORDER BY b")
    ts = [_i(r[0]) for r in rows]
    lo = int(win[0].replace(tzinfo=dt.UTC).timestamp())
    hi = int(win[1].replace(tzinfo=dt.UTC).timestamp())
    gaps = []
    prev = None
    for t in ts:
        if prev is not None and t - prev > gap_s:
            gaps.append((prev, t, t - prev))
        prev = t
    now = int(time.time())
    if ts and min(hi, now) - ts[-1] > gap_s + 60:
        gaps.append((ts[-1], None, min(hi, now) - ts[-1]))     # still silent
    if not ts:
        gaps.append((lo, None, min(hi, now) - lo))
    return gaps, len(ts)


def handshakes(rq, ident, win):
    _, rows = rq(
        "SELECT toString(timestamp), instance_id, conn_version "
        f"FROM relay.connector_handshakes WHERE {_w('timestamp', win)} "
        f"AND connector_identity = '{_q(ident)}' ORDER BY timestamp")
    return [(r[0][:23], r[1], r[2]) for r in rows]


def fd_day(date):
    """One day's Firedancer report (reports.firedancer.io), cached."""
    def go():
        doc = valcomp._get(f"{valcomp.FD_API}?period=daily&date={date}")
        return {v.get("leader"): v for v in doc.get("validators") or []}
    return _cached(f"fd:{date}", go, ttl=3600)


# ================================================================ render

def _sol(lamports, digits=4):
    return "&mdash;" if lamports is None else f"{lamports / 1e9:,.{digits}f}"


def _pct(v):
    return "&mdash;" if v is None else f"{v:.1f}%"


def _ms(v):
    return "&mdash;" if v is None else f"{v:,.1f} ms"


def _n(v):
    return "&mdash;" if v is None else f"{v:,.0f}"


def _per_h(total, win):
    h = (win[1] - win[0]).total_seconds() / 3600
    return total / h if h else None


# Window mode compares with nothing (the deploy markers say what changed
# and when); a comparison is the before / after mode's job. Set per request.
_NOBASE = contextvars.ContextVar("bbhealth_nobase", default=False)


def tile(label, cur, base, fmt, better, help_="", sub=""):
    if _NOBASE.get():
        return ui.kpi(label, fmt(cur), sub=sub, help_=help_)
    return ui.kpi(label, fmt(cur), sub=sub or f"was {fmt(base)}",
                  d=ui.delta(cur, base, better), help_=help_)


def _series(buckets, fn):
    xs, ys = [], []
    for k in sorted(buckets):
        try:
            y = fn(buckets[k])
        except (ZeroDivisionError, TypeError):
            y = None
        xs.append(k)
        ys.append(y)
    return xs, ys


def _shift(xs, delta_h):
    out = []
    for x in xs:
        t = dt.datetime.strptime(x[:19], F) + dt.timedelta(hours=delta_h)
        out.append(t.strftime(F))
    return out


def fig(title, cur_b, base_b, fn, shift_h, unit="", kind="lines"):
    """Window (solid) against baseline (dashed), on the window's clock."""
    xc, yc = _series(cur_b, fn)
    xb, yb = _series(base_b, fn)
    xb = _shift(xb, shift_h)
    tr = lambda x, y, name, dash, col: {
        "x": x, "y": y, "name": name, "type": "scatter", "mode": "lines+markers",
        "connectgaps": False, "line": {"color": col, "width": 2, "dash": dash},
        "marker": {"size": 4}, "hovertemplate": "%{y:,.2f}" + unit + "<extra>" + name + "</extra>"}
    base_tr = tr(xb, yb, f"baseline ({shift_h:g} h earlier, shifted)",
                 "dot", "var(--text3)")
    if _NOBASE.get():
        base_tr.update(visible=False, showlegend=False)
    return {"data": [base_tr,
                     tr(xc, yc, "this window", "solid", "var(--c0)")],
            "layout": {"title": {"text": title, "font": {"size": 13, "color": "var(--text)"},
                                 "x": 0.02},
                       "paper_bgcolor": "rgba(0,0,0,0)", "plot_bgcolor": "rgba(0,0,0,0)",
                       "font": {"color": "var(--text2)", "size": 11},
                       "margin": {"l": 52, "r": 12, "t": 34, "b": 34},
                       "xaxis": {"gridcolor": "var(--line)", "zeroline": False},
                       "yaxis": {"gridcolor": "var(--line)", "zeroline": False,
                                 "ticksuffix": unit, "rangemode": "tozero"},
                       "legend": {"orientation": "h", "y": 1.13, "x": 1, "xanchor": "right",
                                  "font": {"size": 10}},
                       "hovermode": "x unified"}}


def _div(a, b, scale=1.0):
    return (scale * a / b) if b else None


def _table(cols, rows, num=()):
    head = "".join(f'<th{" class=n" if i in num else ""}>{c}</th>'
                   for i, c in enumerate(cols))
    body = "".join("<tr>" + "".join(
        f'<td{" class=n" if i in num else ""}>{v}</td>' for i, v in enumerate(r))
        + "</tr>" for r in rows)
    return f'<table class="utab"><tr>{head}</tr>{body}</table>'


def win_after(win, t):
    return f"{win[1]:{F}}" > t


def _err(name, exc):
    return ui.info(f"<b>{name}</b> could not be read: "
                   f"{html.escape(str(exc)[:240])}", "err")


def _run(jobs):
    """Run the named jobs in parallel; a failure is kept as the exception."""
    out = {}
    with cf.ThreadPoolExecutor(max_workers=min(12, len(jobs) or 1)) as ex:
        futs = {ex.submit(fn): k for k, fn in jobs.items()}
        for f in cf.as_completed(futs):
            try:
                out[futs[f]] = f.result()
            except Exception as exc:
                out[futs[f]] = exc
    return out


def _score(rq):
    """The relay's offer score as SQL (per-connector Jito weight)."""
    try:
        return _cached("score", lambda: accuracy.score_sql(rq), ttl=900)
    except Exception:
        return ("(protocol_fees + intDiv(jito_tips * "
                f"{accuracy.DEFAULT_JITO_WEIGHT}, 10000) + builder_payment)")


# Every chart in the builder view can be redrawn over two fixed ranges, next
# to the window the form picked: the last 24 hours by hour, and the last 7
# UTC days by day (today so far as the last bar). The page asks for the
# chart's section again with `bd=`; each comes with its own baseline (the
# 24 h / 7 d before it).
BREAKDOWNS = {"hour": "hourly · 24 h", "week": "daily · 7 d"}


def breakdown(p, bd):
    end = p["cur"][1].replace(minute=0)
    if bd == "hour":
        cur, bm, shift = (end - dt.timedelta(hours=24), end), 60, 24
    else:
        day0 = (end - dt.timedelta(minutes=1)).replace(hour=0) - dt.timedelta(days=6)
        cur, bm, shift = (day0, end), 1440, 168
    return dict(p, cur=cur, bucket=bm, bucket_auto=False, shift=shift,
                base=(cur[0] - dt.timedelta(hours=shift),
                      cur[1] - dt.timedelta(hours=shift)))


def _src(p, b, part):
    """Where a chart grid asks for its section over another range: the same
    builder, section and end time as the page."""
    return PART_PATH + "?" + urllib.parse.urlencode({
        "kind": "builder", "id": b, "part": part,
        "end": f"{p['cur'][1]:%Y-%m-%d %H:%M}"})


def _lat_fig(rc, rb, sh):
    """First offer after the round opened: mean and the 50th (the median),
    90th and 99th percentile per bucket, against the baseline's median."""
    q = lambda col: (lambda k: k[col] if k.get("lat_n") else None)
    f = fig("first offer after round open (ms)", rc, rb, q("lat_p50"), sh, " ms")
    f["data"][0]["name"] = "p50 baseline"
    f["data"][1]["name"] = "p50 (median)"
    cur = f["data"][1]
    for col, name, colr in (("lat_avg", "avg", "var(--c4)"),
                            ("lat_p90", "p90", "var(--c6)"),
                            ("lat_p99", "p99", "var(--c8)")):
        fn = (lambda k: _div(k["lat_sum"], k["lat_n"])) if col == "lat_avg" else q(col)
        f["data"].append(dict(cur, y=_series(rc, fn)[1], name=name,
                              line={"color": colr, "width": 1.6},
                              hovertemplate="%{y:,.2f} ms<extra>" + name + "</extra>"))
    return f


# ---------------------------------------------------- deploy markers

MARK = {"deploy": "var(--c6)", "restart": "var(--text3)"}


def _deploys(b, win):
    """perfhist's deploy / restart events for this builder and its
    simulator inside the window (empty when the store is not up)."""
    try:
        import perfhist
        return perfhist.deploy_events(b, _epoch(win[0]), _epoch(win[1]))
    except Exception:
        return []


def _mk(figs, ev):
    """Draw each deploy (a new builder or simulator build) as a solid
    orange line and each same-build restart as a grey dotted one, with a
    hoverable marker on top naming the build and its PR."""
    if not ev:
        return figs
    xs = [dt.datetime.fromtimestamp(e["t"], dt.UTC).strftime(F) for e in ev]
    for f in figs:
        lay = f["layout"]
        lay.setdefault("shapes", []).extend(
            {"type": "line", "xref": "x", "yref": "paper", "x0": x, "x1": x,
             "y0": 0, "y1": 1, "layer": "below",
             "line": {"color": MARK[e["kind"]], "width": 1.4 if e["kind"] == "deploy" else 1,
                      "dash": "solid" if e["kind"] == "deploy" else "dot"}}
            for x, e in zip(xs, ev))
        lay["yaxis2"] = {"overlaying": "y", "range": [0, 1], "visible": False,
                         "fixedrange": True}
        f["data"].append({
            "x": xs, "y": [0.97] * len(ev), "yaxis": "y2", "type": "scatter",
            "mode": "markers", "name": "deploys", "showlegend": False,
            "marker": {"symbol": "triangle-down", "size": 9,
                       "color": [MARK[e["kind"]] for e in ev]},
            "text": [e["text"] for e in ev],
            "hovertemplate": "%{text}<extra></extra>"})
    return figs


def _deploy_table(ev):
    if not ev:
        return ('<div class="bbdep dim">No builder or simulator start in these '
                "7 days.</div>")
    rows = []
    for e in reversed(ev):
        items = []
        for i in e["items"]:
            name = (f"#{i['pr']} {i['title']}" if i["pr"] else i["title"]) or ""
            link = (f'<a href="{html.escape(i["url"])}" target="_blank" '
                    f'rel="noopener">{html.escape(i["hash"] or "?")}</a>'
                    if i["url"] else html.escape(i["hash"] or "-"))
            items.append(
                f'<span class="{"bbdep-new" if i["changed"] else "dim"}">'
                f'{html.escape(i["what"])} '
                f'{"deploy" if i["changed"] else "start" if i.get("first") else "restart"}'
                f"</span> {link}"
                + (f" &middot; {html.escape(name[:110])}" if name else ""))
        rows.append((dt.datetime.fromtimestamp(e["t"], dt.UTC).strftime("%m-%d %H:%M"),
                     "<br>".join(items)))
    return ('<div class="bbdep">' + _table(["UTC", "what started"], rows)
            + '<div class="dim bbdepnote">Deploy = a start on a different build '
            "from the previous start (builder: ClickStack 'starting bifrost "
            "builder'; simulator: Influx validator-new). The hash links to "
            "GitHub, which shows the PR; with GITHUB_TOKEN set on the box the "
            "PR number and title are filled in here.</div></div>")


def _winrate_section(p, b, r, ev):
    out = [ui.section("win rate", "rounds this builder offered in, won by "
                      "us and by Titan; relay round log")]
    rc, rb, wc, wb = r.get("rc"), r.get("rb"), r.get("wc"), r.get("wb")
    bad = next((x for x in (rc, rb, wc, wb) if isinstance(x, Exception)), None)
    if bad is not None:
        return "".join(out) + _err("the relay", bad)
    share = lambda bk, col: _ratio(bk, col, "rounds", 100)
    out.append(ui.kpi_row([
        tile("win rate, last 24 h" if p["win"] == 24 and not p.get("start_in")
             else "win rate",
             share(rc, "wins"), share(rb, "wins"), _pct, "up",
             "rounds won (chosen, or a tail it owned) / rounds it offered in"),
        tile("Titan won", share(rc, "titan_wins"), share(rb, "titan_wins"), _pct,
             "down", "of the same rounds: the winner was a TITAN_* builder"),
        tile("rounds won", _sum(rc, "wins"), _sum(rb, "wins"), _n, "up"),
        tile("rounds offered in", _sum(rc, "rounds"), _sum(rb, "rounds"), _n, "up"),
        tile("win rate, last 7 days", share(wc, "wins"), share(wb, "wins"), _pct,
             "up", "the 7 UTC days to now against the 7 before"),
    ]))

    def wfig(title, cur, base, shift):
        f = fig(title, cur, base, lambda k: _div(k["wins"], k["rounds"], 100),
                shift, "%")
        f["data"][1]["name"] = "us"
        f["data"][0]["name"] = f"us, {shift:g} h earlier"
        f["data"].append(dict(f["data"][1], name="Titan",
                              y=_series(cur, lambda k: _div(k["titan_wins"],
                                                            k["rounds"], 100))[1],
                              line={"color": "var(--c6)", "width": 1.6}))
        return f
    pw = breakdown(p, "week")
    ew = _deploys(b, pw["cur"])
    out.append(ui.chart_grid(
        _mk([wfig("win rate, hourly", rc, rb, p["shift"])], ev)
        + _mk([wfig("win rate, daily (7 days)", wc, wb, pw["shift"])], ew)))
    out.append(ui.section("deploys", "builder and simulator starts in the "
                          "last 7 days, newest first"))
    out.append(_deploy_table(ew))
    return "".join(out)


# ---------------------------------------------------- bank status
#
# All on the builder's own clock (bifrost_events), so no cross-store skew:
# per slot, the first round_started (index 0), its round_ended, and the
# first bank_ready with build_only=false -- the real, committable bank.
# The first slot of a window is window_end - 3.

def bank_status(ch, b, win, bm):
    """Per bucket (bm minutes; 0 = the whole window as one bucket): how long
    after round 0 opened the real bank was ready, p50/p90, for the window's
    first slot and for slots 2-4, and how many slots got it only after
    round 0 had ended."""
    B = _q(b)
    if bm:
        bk = _bucket("r0", bm)
    else:
        bk = _bucket("r0", max(1, int((win[1] - win[0]).total_seconds() // 60)),
                     origin=win[0])
    sql = (
        f"SELECT {bk}, "
        " countIf(is_first) AS n_first, "
        " quantileIf(0.5)(d, is_first) AS p50_first, "
        " quantileIf(0.9)(d, is_first) AS p90_first, "
        " countIf(is_first AND is_late) AS late_first, "
        " countIf(NOT is_first) AS n_rest, "
        " quantileIf(0.5)(d, NOT is_first) AS p50_rest, "
        " quantileIf(0.9)(d, NOT is_first) AS p90_rest, "
        " countIf(NOT is_first AND is_late) AS late_rest "
        "FROM (SELECT r0, (toUnixTimestamp64Micro(bkr) - toUnixTimestamp64Micro(r0)) "
        "        / 1000.0 AS d, bkr > e0 AS is_late, s = we - 3 AS is_first "
        "  FROM (SELECT nums['slot'] AS s, "
        "     minIf(ts, event = 'round_started' AND nums['index'] = 0) AS r0, "
        "     minIf(ts, event = 'round_ended' AND nums['index'] = 0) AS e0, "
        "     minIf(ts, event = 'bank_ready' AND attrs['build_only'] = 'false') AS bkr, "
        "     maxIf(nums['window_end'], event = 'bank_ready') AS we "
        f"   FROM bifrost_events WHERE instance_id = '{B}' AND {_pad('ts', win)} "
        "    AND stage = 'scheduler' "
        "    AND event IN ('round_started', 'round_ended', 'bank_ready') "
        "   GROUP BY s) "
        "  WHERE r0 > toDateTime64('2001-01-01', 9) "
        "    AND bkr > toDateTime64('2001-01-01', 9) AND we > 0 "
        f"   AND r0 >= '{win[0]:{F}}' AND r0 < '{win[1]:{F}}') "
        "GROUP BY b ORDER BY b")
    return _rows_to_buckets(*ch(sql))


def _bank_section(p, b, r, ev):
    out = [ui.section("bank status", "when the real (committable) bank was "
                      "ready, against the slot's round 0; our event log")]
    kc, kb, kt = r.get("kc"), r.get("kb"), r.get("kt")
    bad = next((x for x in (kc, kb, kt) if isinstance(x, Exception)), None)
    if bad is not None:
        return "".join(out) + _err("ClickHouse", bad)
    one = lambda bk: next(iter(bk.values()), {}) if bk else {}
    tc, tb = one(kt[0]), one(kt[1])
    late = lambda k, w: _div(k.get(f"late_{w}", 0), k.get(f"n_{w}", 0), 100)
    out.append(ui.kpi_row([
        tile("first slot: bank after r0 opened, p50", tc.get("p50_first"),
             tb.get("p50_first"), _ms, "down",
             "the window's first slot: real bank_ready minus round 0's "
             "round_started (negative = ready before the round opened)"),
        tile("first slot: p90", tc.get("p90_first"), tb.get("p90_first"), _ms, "down"),
        tile("slots 2-4: bank after r0 opened, p50", tc.get("p50_rest"),
             tb.get("p50_rest"), _ms, "down",
             "round 0 of slots 2-4 runs on the early bank until this"),
        tile("slots 2-4: p90", tc.get("p90_rest"), tb.get("p90_rest"), _ms, "down"),
        tile("first slots with the bank after r0 ended", late(tc, "first"),
             late(tb, "first"), _pct, "down",
             "round 0 closed before the real bank was ready"),
        tile("slots 2-4 with the bank after r0 ended", late(tc, "rest"),
             late(tb, "rest"), _pct, "down",
             "near 100% by design: round 0 of slots 2-4 runs on the early "
             "(build-only) bank while the previous slot is still being "
             "built; a drop would mean the real bank arrives sooner"),
    ]))
    sh = p["shift"]
    kq = lambda col: (lambda k: k[col] if k.get("n_" + col.split("_")[1]) else None)
    f1 = fig("real bank after round 0 opened (ms)", kc, kb, kq("p50_first"), sh, " ms")
    f1["data"][0]["name"] = "first slot p50, baseline"
    f1["data"][1]["name"] = "first slot p50"
    for col, name, colr in (("p90_first", "first slot p90", "var(--c4)"),
                            ("p50_rest", "slots 2-4 p50", "var(--c6)"),
                            ("p90_rest", "slots 2-4 p90", "var(--c8)")):
        f1["data"].append(dict(f1["data"][1], y=_series(kc, kq(col))[1], name=name,
                               line={"color": colr, "width": 1.6}))
    f2 = fig("slots whose real bank came after round 0 ended (%)", kc, kb,
             lambda k: _div(k["late_first"], k["n_first"], 100), sh, "%")
    f2["data"][0]["name"] = "first slot, baseline"
    f2["data"][1]["name"] = "first slot"
    f2["data"].append(dict(f2["data"][1], name="slots 2-4",
                           y=_series(kc, lambda k: _div(k["late_rest"], k["n_rest"], 100))[1],
                           line={"color": "var(--c6)", "width": 1.6}))
    out.append(ui.chart_grid(_mk([f1, f2], ev), src=_src(p, b, "bank"),
                             modes=BREAKDOWNS))
    return "".join(out)


# ---------------------------------------------------------------- builder

def view_builder(p, ch, ixs, panic_src, rq, score, b, live_fn, only=ALL_PARTS):
    """The builder view, or only the sections in `only` (see ALL_PARTS).
    The page renders the auction section at once and fetches the others
    through page_part, so the win rate is on screen in ~1 s instead of
    after the slowest store (Influx, the live cards, otel) has answered.
    Every store read is cached for PART_TTL per builder and window."""
    bm, cur, base, sh = p["bucket"], p["cur"], p["base"], p["shift"]
    host = health.INSTANCE_SIM_HOST.get(b)
    need = set(only)
    nob = bool(p.get("nobase"))
    _NOBASE.set(nob)
    # in window mode the baseline jobs answer empty instead of querying
    NB = lambda fn, empty: (lambda: empty) if nob else fn
    key = (b, cur, base, bm)
    C = lambda name, fn, ttl=PART_TTL: (lambda: _cached((name,) + key, fn,
                                                        ttl=ttl))
    jobs = {}
    if need & {"auction", "winrate"}:
        jobs["rc"] = C("rc", lambda: builder_relay(rq, score, b, cur, bm))
        jobs["rb"] = NB(C("rb", lambda: builder_relay(rq, score, b, base, bm)), {})
    if "winrate" in need:
        pw = breakdown(p, "week")
        kw = (b, pw["cur"], pw["base"], pw["bucket"])
        jobs["wc"] = lambda: _cached(("rc",) + kw, lambda: builder_relay(
            rq, score, b, pw["cur"], pw["bucket"]), ttl=PART_TTL)
        jobs["wb"] = NB(lambda: _cached(("rb",) + kw, lambda: builder_relay(
            rq, score, b, pw["base"], pw["bucket"]), ttl=PART_TTL), {})
    if "bank" in need:
        jobs["kc"] = C("kc", lambda: bank_status(ch, b, cur, bm))
        jobs["kb"] = NB(C("kb", lambda: bank_status(ch, b, base, bm)), {})
        jobs["kt"] = C("kt", lambda: (bank_status(ch, b, cur, 0),
                                      {} if nob else bank_status(ch, b, base, 0)))
    if need & {"flow", "panics"}:
        jobs["ec"] = C("ec", lambda: builder_events(ch, b, cur, bm))
        jobs["eb"] = NB(C("eb", lambda: builder_events(ch, b, base, bm)), ({}, []))
    if "panics" in need:
        jobs["pc"] = C("pc", lambda: panic_src(b, cur))
        if not nob:
            jobs["pb"] = C("pb", lambda: panic_src(b, base))
    if "live" in need:
        jobs["live"] = C("live", live_fn, LIVE_TTL)
    if host and "sim" in need:
        jobs["sc"] = C("sc", lambda: sim(ixs, host, cur, bm))
        jobs["sb"] = NB(C("sb", lambda: sim(ixs, host, base, bm)),
                        {x[0]: {"kpi": {}, "buckets": {}} for x in SIM})
    r = _run(jobs) if jobs else {}
    ev = _deploys(b, cur)
    out = []

    if "winrate" in need:
        out.append(_winrate_section(p, b, r, ev))

    if "live" in need:
        out.append(r["live"] if not isinstance(r["live"], Exception)
                   else _err("the live cards", r["live"]))
    ec, eb = r.get("ec"), r.get("eb")

    if "auction" in need:
        # ---- auction
        out.append(ui.section("auction", "the relay's round log, this builder's "
                              "offers only"))
        rc, rb = r["rc"], r["rb"]
        if isinstance(rc, Exception) or isinstance(rb, Exception):
            out.append(_err("the relay", rc if isinstance(rc, Exception) else rb))
        else:
            g = lambda bk: {
                "rounds": _sum(bk, "rounds"), "wins": _sum(bk, "wins"),
                "win": _ratio(bk, "wins", "rounds", 100),
                "best": _ratio(bk, "best_sum", "best_n"),
                "winr": _ratio(bk, "win_sum", "win_n"),
                "gap": _ratio(bk, "gap_sum", "lost_n"),
                "rej": _ratio(bk, "rejected", "offers", 100),
                "tim": _ratio(bk, "timing", "offers", 100),
                "lat": _ratio(bk, "lat_sum", "lat_n"), "offers": _sum(bk, "offers")}
            c, bb = g(rc), g(rb)
            out.append(ui.kpi_row([
                tile("avg reward / round offered (SOL)", c["best"], bb["best"], _sol, "up",
                     "its best accepted offer per round, scored as the relay scores it "
                     "(fees + Jito x the connector's weight + builder payment)"),
                tile("avg winning reward / round (SOL)", c["winr"], bb["winr"], _sol, None,
                     "what won the rounds it offered in, whoever won them"),
                tile("avg gap to winner, lost rounds (SOL)", c["gap"], bb["gap"], _sol, "down",
                     "winner's score minus our best, over rounds we offered in and lost"),
                tile("rejected offers", c["rej"], bb["rej"], _pct, "down"),
                tile("timing rejections", c["tim"], bb["tim"], _pct, "down",
                     "index_mismatch + slot_mismatch + no_round_open, of all offers"),
                tile("first offer after round open", c["lat"], bb["lat"], _ms, "down",
                     "mean, relay clock both sides"),
            ]))
            out.append(ui.chart_grid(_mk([
                fig("avg reward per round offered (SOL)", rc, rb,
                    lambda k: _div(k["best_sum"], k["best_n"], 1e-9), sh),
                fig("avg gap to winner in lost rounds (SOL)", rc, rb,
                    lambda k: _div(k["gap_sum"], k["lost_n"], 1e-9), sh),
                fig("rounds offered in", rc, rb, lambda k: k["rounds"], sh),
                fig("timing rejections", rc, rb,
                    lambda k: _div(k["timing"], k["offers"], 100), sh, "%"),
                _lat_fig(rc, rb, sh),
            ], ev), src=_src(p, b, "auction"), modes=BREAKDOWNS))

    if "bank" in need:
        out.append(_bank_section(p, b, r, ev))

    if "sim" in need:
        # ---- simulator
        out.append(ui.section("simulator", "replay, commit, extend and probe "
                              "timings, body_us from Influx"))
        if not host:
            out.append(ui.info(f"No simulator host is mapped for {html.escape(b)} "
                               "(health.INSTANCE_SIM_HOST).", "warn"))
        elif isinstance(r.get("sc"), Exception) or isinstance(r.get("sb"), Exception):
            out.append(_err("Influx", r["sc"] if isinstance(r["sc"], Exception) else r["sb"]))
        else:
            sc, sb = r["sc"], r["sb"]
            tiles, figs = [], []
            for name, _meas, _c, what in SIM:
                kc, kb = sc[name]["kpi"], sb[name]["kpi"]
                mean = lambda k: _div(_f(k.get("s")) or 0, _f(k.get("n")) or 0, 1e-3)
                tiles.append(tile(f"{name} p50", _f(kc.get("p50")) and kc["p50"] / 1e3,
                                  _f(kb.get("p50")) and kb["p50"] / 1e3, _ms, "down", what,
                                  sub=f"{_n(_f(kc.get('n')))} runs &middot; was "
                                      f"{_ms(_f(kb.get('p50')) and kb['p50'] / 1e3)}"))
                tiles.append(tile(f"{name} p99", _f(kc.get("p99")) and kc["p99"] / 1e3,
                                  _f(kb.get("p99")) and kb["p99"] / 1e3, _ms, "down", what))
                tiles.append(tile(f"{name} mean", mean(kc), mean(kb), _ms, "down", what))
                bc, bbk = sc[name]["buckets"], sb[name]["buckets"]
                figs.append(fig(f"{name} p50 / p99 (ms)", bc, bbk,
                                lambda k: (k["p50"] or 0) / 1e3, sh, " ms"))
                figs[-1]["data"] += [
                    dict(figs[-1]["data"][1], y=_series(bc, lambda k: (k["p99"] or 0) / 1e3)[1],
                         name="p99 this window", line={"color": "var(--c6)", "width": 1.5}),
                    dict(figs[-1]["data"][0], y=_series(bbk, lambda k: (k["p99"] or 0) / 1e3)[1],
                         name="p99 baseline", line={"color": "var(--warn-line)", "width": 1.2, "dash": "dot"})]
                figs.append(fig(f"{name} runs per bucket", bc, bbk, lambda k: k["n"], sh))
            out.append(ui.kpi_row(tiles))
            out.append(ui.chart_grid(_mk(figs, ev), src=_src(p, b, "sim"),
                                     modes=BREAKDOWNS))

    if "flow" in need:
        # ---- stability and flow
        out.append(ui.section("stability and flow", "our event log"))
        if isinstance(ec, Exception) or isinstance(eb, Exception):
            out.append(_err("ClickHouse", ec if isinstance(ec, Exception) else eb))
        else:
            (bc, runs_c), (bbk, runs_b) = ec, eb
            ph = lambda bk, col, w: _per_h(_sum(bk, col), w)
            out.append(ui.kpi_row([
                tile("restarts", len(runs_c), len(runs_b), _n, "down",
                     "process starts (a new run_id) inside the window"),
                tile("relay disconnects", _sum(bc, "relay_disc"), _sum(bbk, "relay_disc"),
                     _n, "down", "network/disconnected events"),
                tile("extend refusals / h", ph(bc, "ext_ref", cur), ph(bbk, "ext_ref", base),
                     _n, "down"),
                tile("probe failures / h", ph(bc, "probe_fail", cur), ph(bbk, "probe_fail", base),
                     _n, "down"),
                tile("orders received / h", ph(bc, "recv", cur), ph(bbk, "recv", base), _n, None),
            ]))
            out.append(ui.chart_grid(_mk([
                fig("extend refusals", bc, bbk, lambda k: k["ext_ref"], sh),
                fig("probe failures", bc, bbk, lambda k: k["probe_fail"], sh),
                fig("orders received", bc, bbk, lambda k: k["recv"], sh),
                fig("relay disconnects", bc, bbk, lambda k: k["relay_disc"], sh),
            ], ev), src=_src(p, b, "flow"), modes=BREAKDOWNS))
            if runs_c:
                out.append(ui.expander(
                    f"{len(runs_c)} restart(s) in the window",
                    _table(["run_id", "first event (UTC)"],
                           [(html.escape(a), html.escape(t)) for a, t in runs_c])))
    if "panics" in need:
        pc, pb = r["pc"], r.get("pb", ValueError("no baseline"))
        if isinstance(pc, Exception):
            out.append(ui.section("panics", "#bb-alerts, one line per panic"))
            out.append(ui.info("<b>Panics</b>: " + html.escape(str(pc)[:400]), "warn"))
        else:
            (pc, label, upto) = pc
            pbn = None if isinstance(pb, Exception) else len(pb[0])
            out.append(ui.section("panics", label))
            by_loc = {}
            for row in pc:
                # otel carries no location; the message's leading phrase names
                # the site just as well ("latest relay frame rejected")
                site = row[3] or row[4].split(":", 1)[0][:60]
                by_loc[site] = by_loc.get(site, 0) + 1
            top = max(by_loc.items(), key=lambda kv: kv[1]) if by_loc else None
            runs_c = ec[1] if not isinstance(ec, Exception) else []
            if isinstance(upto, list):          # live otel: starts with no error
                late, upto = upto, ""
            else:
                late = [x for x in runs_c if upto and x[1] > upto]
            out.append(ui.kpi_row([
                tile("panics", len(pc), pbn, _n, "down",
                     "lines '[instance build] ERROR panic: ...' in #bb-alerts"),
                ui.kpi("distinct panic sites", _n(len(by_loc)),
                       sub=html.escape(f"most: {top[0]} ({top[1]})") if top else
                       "no panic in the window"),
                ui.kpi("restarts with no error logged" if not upto else
                       "exits not yet classified", _n(len(late)),
                       sub=(f"restarts after the snapshot ends ({html.escape(upto)} UTC); "
                            "a panic or a deploy") if upto else
                       "a deploy or a kill, not a panic"
                       + (" &middot; builds " + html.escape(", ".join(
                           sorted({x[1] for x in late if x[1]})))
                          if late and not upto else "")),
            ]))
            if upto and win_after(p["cur"], upto):
                out.append(ui.info(
                    f"The panic snapshot ends at {html.escape(upto)} UTC. With a "
                    "working otel login (OTEL_URL / OTEL_USER / OTEL_PASS) panics "
                    "are read live from otel_logs, or with <b>SLACK_BOT_TOKEN</b> "
                    "from #bb-alerts; until then a restart after that time is "
                    "counted as an unclassified exit.",
                    "info"))
            if pc:
                out.append(ui.expander(f"{len(pc)} panic line(s)", _table(
                    ["at (UTC)", "build", "thread", "location", "message"],
                    [(html.escape(t), html.escape(bd), html.escape(th), html.escape(lc),
                      html.escape(m[:300])) for t, bd, th, lc, m in pc]), open_=True))
    return "".join(out)


# ---------------------------------------------------------------- connector

def view_connector(p, rq, gq, score, rpc_url, ident, names):
    bm, cur, base, sh = p["bucket"], p["cur"], p["base"], p["shift"]
    cond = f"connector_identity = '{_q(ident)}'"
    jobs = {
        "rc": lambda: scope_relay(rq, score, cond, cur, bm),
        "rb": lambda: scope_relay(rq, score, cond, base, bm),
        "cc": lambda: connector_chain(gq, rq, rpc_url, ident, cur, bm),
        "cb": lambda: connector_chain(gq, rq, rpc_url, ident, base, bm),
        "hc": lambda: heartbeat(gq, ident, cur),
        "hb": lambda: heartbeat(gq, ident, base),
        "kc": lambda: handshakes(rq, ident, cur),
        "kb": lambda: handshakes(rq, ident, base),
        "fd": lambda: valcomp.fd_report(),
    }
    r = _run(jobs)
    out = []
    name = names.get(ident) or ""

    # ---- connection
    out.append(ui.section("connection", "heartbeat gaps (solana.slot_info) "
                          "and relay handshakes"))
    hc, hb, kc, kb = r["hc"], r["hb"], r["kc"], r["kb"]
    if any(isinstance(x, Exception) for x in (hc, hb)):
        out.append(_err("the heartbeat", hc if isinstance(hc, Exception) else hb))
    else:
        (gc, nc), (gb, nb) = hc, hb
        down = lambda g: sum(x[2] for x in g)
        kcn = len(kc) if not isinstance(kc, Exception) else None
        kbn = len(kb) if not isinstance(kb, Exception) else None
        silent_now = [g for g in gc if g[1] is None]
        out.append(ui.kpi_row([
            tile("disconnects (heartbeat gaps > 15 s)", len(gc), len(gb), _n, "down"),
            tile("time disconnected", down(gc) / 60, down(gb) / 60,
                 lambda v: "&mdash;" if v is None else f"{v:,.1f} min", "down"),
            tile("relay handshakes (reconnects)", kcn, kbn, _n, "down",
                 "connector_handshakes: every (re)connect to a relay"),
            ui.kpi("right now",
                   ('<span class="udelta bad">silent</span>' if silent_now
                    else '<span class="udelta good">connected</span>'),
                   sub=("no heartbeat since "
                        + dt.datetime.fromtimestamp(silent_now[0][0], dt.UTC)
                        .strftime(F) + " UTC") if silent_now else
                   f"{nc:,} heartbeat buckets in the window"),
        ]))
        rows = [(dt.datetime.fromtimestamp(a, dt.UTC).strftime(F),
                 (dt.datetime.fromtimestamp(z, dt.UTC).strftime(F) if z else
                  '<span class="udelta bad">still silent</span>'),
                 f"{d / 60:,.1f} min") for a, z, d in gc]
        out.append(ui.expander(
            f"when it disconnected &mdash; {len(gc)} gap(s) in the window",
            _table(["last heartbeat (UTC)", "next heartbeat (UTC)", "silent for"],
                   rows, num=(2,)) if rows else
            '<div class="ks">no gap longer than 15 s</div>', open_=bool(gc)))
        if kcn:
            out.append(ui.expander(f"{kcn} relay handshake(s)", _table(
                ["at (UTC)", "relay", "connector version"],
                [(html.escape(a), html.escape(b), html.escape(v or ""))
                 for a, b, v in kc])))

    # ---- production
    out.append(ui.section("blocks", "the chain (solana.block_summary) against "
                          "the leader schedule and our offers"))
    cc, cb = r["cc"], r["cb"]
    if isinstance(cc, Exception) or isinstance(cb, Exception):
        out.append(_err("the chain", cc if isinstance(cc, Exception) else cb))
    else:
        (bkc, fb, skc, allc), (bkb, _fbb, skb, allb) = cc, cb
        out.append(ui.kpi_row([
            tile("leader slots", allc["leader"], allb["leader"], _n, None),
            tile("blocks produced", _sum(bkc, "blocks"), _sum(bkb, "blocks"), _n, None),
            tile("skipped slots", len(skc), len(skb), _n, "down",
                 "leader slots with no block on chain"),
            tile("fallback blocks (we did not offer)", _sum(bkc, "fallback"),
                 _sum(bkb, "fallback"), _n, "down",
                 "blocks it produced in slots none of our builders offered on"),
            tile("&hellip; relay opened no round", _sum(bkc, "noround"),
                 _sum(bkb, "noround"), _n, "down", "the connector was off GBX"),
            tile("&hellip; rounds, but we did not bid", _sum(bkc, "notoffered"),
                 _sum(bkb, "notoffered"), _n, "down"),
            tile("blocks carrying builder tips", _sum(bkc, "gbx"), _sum(bkb, "gbx"),
                 _n, "up", "Titan or Bifrost tip accounts paid in the block"),
        ]))
        out.append(ui.chart_grid([
            fig("blocks produced", bkc, bkb, lambda k: k.get("blocks", 0), sh),
            fig("fallback blocks", bkc, bkb, lambda k: k.get("fallback", 0), sh),
            fig("skipped slots", bkc, bkb, lambda k: k.get("skipped", 0), sh),
        ]))
        if fb:
            out.append(ui.expander(
                f"{len(fb)} fallback block(s) in the window", _table(
                    ["slot", "block time (UTC)", "why", "builder tips (lamports)"],
                    [(s, t, w, f"{tips:,}") for s, t, w, tips in fb[:500]],
                    num=(3,))))
        if skc:
            out.append(ui.expander(f"{len(skc)} skipped slot(s)",
                                   '<div class="ks m">' + ", ".join(
                                       str(s) for s in skc[:2000]) + "</div>"))

    # ---- auction
    out.append(ui.section("auction", "the relay's rounds for this validator"))
    rc, rb = r["rc"], r["rb"]
    if isinstance(rc, Exception) or isinstance(rb, Exception):
        out.append(_err("the relay", rc if isinstance(rc, Exception) else rb))
    else:
        out.append(_auction_tiles(rc, rb))
        out.append(_auction_charts(rc, rb, sh))

    # ---- Firedancer report
    out.append(ui.section("daily report", "reports.firedancer.io, one day "
                          "behind the chain"))
    fd = r["fd"]
    if isinstance(fd, Exception):
        out.append(_err("the Firedancer report", fd))
    else:
        day = fd.get("_date")
        days = {"prev": 1, "day": 1, "week": 7}[p["vs"]]
        bday = (dt.date.fromisoformat(day) - dt.timedelta(days=days)).isoformat()
        me = next((v for v in fd.get("validators") or [] if v.get("leader") == ident), None)
        try:
            them = fd_day(bday).get(ident)
        except Exception:
            them = None
        if not me:
            out.append(ui.info(f"{html.escape(ident)} is not in the {day} report.", "warn"))
        else:
            g = lambda v, k: _f((v or {}).get(k))
            out.append(ui.kpi_row([
                tile("avg reward / block (SOL)", g(me, "avg_reward"), g(them, "avg_reward"),
                     _sol, "up", "fees + tips per produced block, from the report"),
                tile("avg fee / block (SOL)", g(me, "avg_fee"), g(them, "avg_fee"), _sol, "up"),
                tile("avg tips / block (SOL)", g(me, "avg_tips"), g(them, "avg_tips"), _sol, "up"),
                tile("blocks", g(me, "blocks"), g(them, "blocks"), _n, None),
                tile("skipped", g(me, "skipped"), g(them, "skipped"), _n, "down"),
                tile("skip rate", (g(me, "skip_rate") or 0) * 100,
                     (g(them, "skip_rate") or 0) * 100 if them else None, _pct, "down"),
            ]))
            out.append(ui.info(f"Report day <b>{day}</b> against <b>{bday}</b>"
                               + ("" if them else " (no baseline report for that day)")
                               + f". {html.escape(me.get('client') or '')} "
                               f"{html.escape(me.get('version') or '')} &middot; "
                               f"{html.escape(me.get('data_center_key') or '')}."))
    return "".join(out)


def _auction_tiles(rc, rb, titan=False):
    g = lambda bk: {
        "rounds": _sum(bk, "rounds"), "our": _sum(bk, "our_rounds"),
        "wins": _sum(bk, "our_wins"),
        "win": _ratio(bk, "our_wins", "our_rounds", 100),
        "share": _ratio(bk, "our_wins", "decided", 100),
        "twin": _ratio(bk, "titan_wins", "titan_rounds", 100),
        "winr": _ratio(bk, "win_sum", "win_n"),
        "best": _ratio(bk, "best_sum", "best_n"),
        "rej": _ratio(bk, "our_rej", "our_offers", 100),
        "tim": _ratio(bk, "our_timing", "our_offers", 100)}
    c, b = g(rc), g(rb)
    tiles = [
        tile("rounds opened", c["rounds"], b["rounds"], _n, None),
        tile("rounds we offered in", c["our"], b["our"], _n, "up"),
        tile("our win rate", c["win"], b["win"], _pct, "up",
             "our wins / rounds one of our builders offered in"),
        tile("our share of decided rounds", c["share"], b["share"], _pct, "up"),
        tile("Titan win rate", c["twin"], b["twin"], _pct, None),
        tile("avg winning reward / round (SOL)", c["winr"], b["winr"], _sol, "up"),
        tile("our avg reward / round (SOL)", c["best"], b["best"], _sol, "up",
             "our best accepted offer per round we offered in"),
        tile("our rejected offers", c["rej"], b["rej"], _pct, "down"),
        tile("our timing rejections", c["tim"], b["tim"], _pct, "down"),
    ]
    return ui.kpi_row(tiles)


def _auction_charts(rc, rb, sh):
    return ui.chart_grid([
        fig("our win rate", rc, rb, lambda k: _div(k["our_wins"], k["our_rounds"], 100), sh, "%"),
        fig("Titan win rate", rc, rb,
            lambda k: _div(k["titan_wins"], k["titan_rounds"], 100), sh, "%"),
        fig("avg winning reward per round (SOL)", rc, rb,
            lambda k: _div(k["win_sum"], k["win_n"], 1e-9), sh),
        fig("our avg reward per round (SOL)", rc, rb,
            lambda k: _div(k["best_sum"], k["best_n"], 1e-9), sh),
        fig("rounds opened", rc, rb, lambda k: k["rounds"], sh),
        fig("our timing rejections", rc, rb,
            lambda k: _div(k["our_timing"], k["our_offers"], 100), sh, "%"),
    ])


# ---------------------------------------------------------------- relay

def view_relay(p, rq, score, relay_id, live_html):
    bm, cur, base, sh = p["bucket"], p["cur"], p["base"], p["shift"]
    cond = f"instance_id = '{_q(relay_id)}'"
    r = _run({
        "rc": lambda: scope_relay(rq, score, cond, cur, bm),
        "rb": lambda: scope_relay(rq, score, cond, base, bm),
        "xc": lambda: relay_extra(rq, relay_id, cur, bm),
        "xb": lambda: relay_extra(rq, relay_id, base, bm),
        "why": lambda: relay_reasons(rq, relay_id, cur),
    })
    out = [live_html]
    out.append(ui.section("auction", "every round this relay opened"))
    rc, rb, xc, xb = r["rc"], r["rb"], r["xc"], r["xb"]
    if any(isinstance(x, Exception) for x in (rc, rb)):
        out.append(_err("the relay", rc if isinstance(rc, Exception) else rb))
    else:
        if not any(isinstance(x, Exception) for x in (xc, xb)):
            peak = lambda bk, c: max((k.get(c, 0) for k in bk.values()), default=0)
            out.append(ui.kpi_row([
                tile("connectors served (peak per bucket)", peak(xc, "conns"),
                     peak(xb, "conns"), _n, None),
                tile("leader slots auctioned", _sum(xc, "slots"), _sum(xb, "slots"), _n, None),
                tile("connector handshakes", _sum(xc, "handshakes"),
                     _sum(xb, "handshakes"), _n, "down",
                     "connector (re)connects to this relay"),
            ]))
        out.append(_auction_tiles(rc, rb))
        out.append(_auction_charts(rc, rb, sh))
    why = r["why"]
    if isinstance(why, Exception):
        out.append(_err("rejection reasons", why))
    elif why:
        out.append(ui.expander("our rejected offers on this relay, by reason", _table(
            ["builder", "reason", "offers"],
            [(html.escape(b), html.escape(x), f"{n:,}") for b, x, n in why], num=(2,)),
            open_=True))
    return "".join(out)


# ---------------------------------------------------------------- before / after
#
# One builder either side of a pivot time: the window before it against the
# window after it, on ONE time axis (the pivot drawn across every chart),
# instead of a baseline shifted onto the window's clock. Buckets are laid
# from the pivot, so none straddles it. With "same rounds", both windows are
# cut to the same number of rounds offered in: the last N before the pivot
# and the first N after it, N = the smaller side's count.

def _round_times(rq, b, before, after):
    """(before count, after count) of rounds the builder offered in, and
    the start of each window cut to the same number of rounds."""
    B, at = _q(b), before[1]
    inner = (f"SELECT min(timestamp) AS t FROM {T} "
             f"WHERE timestamp >= '{before[0]:{F}}' AND timestamp < '{after[1]:{F}}' "
             f"AND event = 'submitted' AND builder_id = '{B}' "
             "GROUP BY connector_identity, slot, index_in_slot")
    _, rows = rq(f"SELECT countIf(t < '{at:{F}}'), countIf(t >= '{at:{F}}') "
                 f"FROM ({inner})")
    nb, na = (_i(rows[0][0]), _i(rows[0][1])) if rows else (0, 0)
    n = min(nb, na)
    if not n:
        return nb, na, n, None
    _, lo = rq(f"SELECT toString(t) FROM ({inner}) WHERE t < '{at:{F}}' "
               f"ORDER BY t DESC LIMIT 1 OFFSET {n - 1}")
    _, hi = rq(f"SELECT toString(t) FROM ({inner}) WHERE t >= '{at:{F}}' "
               f"ORDER BY t ASC LIMIT 1 OFFSET {n - 1}")
    if not lo or not hi:
        return nb, na, n, None
    # to the microsecond: the Nth round after the pivot often shares its
    # second with several more (one burst across connectors)
    t_lo = dt.datetime.fromisoformat(lo[0][0][:26])
    t_hi = dt.datetime.fromisoformat(hi[0][0][:26]) + dt.timedelta(microseconds=1)
    return nb, na, n, ((t_lo, at), (at, t_hi))


def _rounds_back(rq, b, at, a_hi):
    """z = rounds the builder offered in from the pivot to a_hi; the start
    of the z rounds it offered in just before the pivot (searched back up
    to 14 days). -> (z, start or None, rounds found before)."""
    B = _q(b)
    def rounds(lo, hi):
        return (f"SELECT min(timestamp) AS t FROM {T} "
                f"WHERE timestamp >= '{lo:{F}}' AND timestamp < '{hi:{F}}' "
                f"AND event = 'submitted' AND builder_id = '{B}' "
                "GROUP BY connector_identity, slot, index_in_slot")
    _, rows = rq(f"SELECT count() FROM ({rounds(at, a_hi)}) WHERE t >= '{at:{F}}'")
    z = _i(rows[0][0]) if rows else 0
    if not z:
        return 0, None, 0
    span = a_hi - at
    for back in (max(span * 3, dt.timedelta(hours=6)), dt.timedelta(days=14)):
        lo = at - min(back, dt.timedelta(days=14))
        _, got = rq(f"SELECT toString(t) FROM ({rounds(lo, at)}) WHERE t < '{at:{F}}' "
                    f"ORDER BY t DESC LIMIT 1 OFFSET {z - 1}")
        if got:
            return z, dt.datetime.fromisoformat(got[0][0][:26]), z
    _, cnt = rq(f"SELECT count() FROM ({rounds(at - dt.timedelta(days=14), at)})")
    return z, None, (_i(cnt[0][0]) if cnt else 0)


def _count_rounds(rq, b, lo, hi):
    """Rounds the builder offered in between lo and hi."""
    _, rows = rq(f"SELECT count() FROM (SELECT 1 FROM {T} "
                 f"WHERE timestamp >= '{lo:{F}}' AND timestamp < '{hi:{F}}' "
                 f"AND event = 'submitted' AND builder_id = '{_q(b)}' "
                 "GROUP BY connector_identity, slot, index_in_slot)")
    return _i(rows[0][0]) if rows else 0


def _coverage(buckets, bm, lo, hi):
    """Minutes of each bucket that fall inside [lo, hi): the first and last
    buckets of a window cut to N rounds are partial, and a per-bucket count
    has to be a rate or it dips at both ends."""
    S = dt.timedelta(minutes=bm)
    for k, v in buckets.items():
        t = dt.datetime.strptime(k[:19], F)
        v["_min"] = max(0.0, (min(t + S, hi) - max(t, lo)).total_seconds() / 60)
    return buckets


def _split(buckets, at):
    a = f"{at:{F}}"
    return ({k: v for k, v in buckets.items() if k < a},
            {k: v for k, v in buckets.items() if k >= a})


def _dur_txt(sec):
    sec = int(sec)
    if sec < 3600:
        return f"{sec // 60} min"
    if sec < 86400:
        return f"{sec // 3600} h {sec % 3600 // 60} min"
    return f"{sec // 86400} d {sec % 86400 // 3600} h"


def _cmp_layout(title, at, unit):
    lay = fig(title, {}, {}, lambda k: 0, 0, unit)["layout"]
    lay["shapes"] = [{"type": "line", "xref": "x", "yref": "paper",
                      "x0": f"{at:{F}}", "x1": f"{at:{F}}", "y0": 0, "y1": 1,
                      "line": {"color": "var(--text2)", "width": 1.2, "dash": "dash"}}]
    lay["annotations"] = [{"x": f"{at:{F}}", "y": 0.98, "xref": "x", "yref": "paper",
                           "text": " pivot", "showarrow": False, "yanchor": "top",
                           "xanchor": "left",
                           "font": {"size": 10, "color": "var(--text2)"}}]
    return lay


def fig_cmp(title, before_b, after_b, fn, wins, levels=None, unit=""):
    """Before (grey) and after (accent) on one clock, the pivot marked, and
    each side's overall level as a flat dotted line across its own window."""
    (b_lo, at), (_, a_hi) = wins
    def tr(bk, name, col, width=2, dash="solid"):
        x, y = _series(bk, fn)
        return {"x": x, "y": y, "name": name, "type": "scatter",
                "mode": "lines+markers", "connectgaps": False,
                "line": {"color": col, "width": width, "dash": dash},
                "marker": {"size": 4},
                "hovertemplate": "%{y:,.3f}" + unit + "<extra>" + name + "</extra>"}
    data = [tr(before_b, "before", "var(--text3)"),
            tr(after_b, "after", "var(--c0)")]
    for (lo, hi), v, name, col in (((b_lo, at), (levels or (None, None))[0],
                                    "before, whole window", "var(--text3)"),
                                   ((at, a_hi), (levels or (None, None))[1],
                                    "after, whole window", "var(--c0)")):
        if v is not None:
            data.append({"x": [f"{lo:{F}}", f"{hi:{F}}"], "y": [v, v],
                         "name": name, "type": "scatter", "mode": "lines",
                         "line": {"color": col, "width": 1, "dash": "dot"},
                         "showlegend": False,
                         "hovertemplate": "%{y:,.3f}" + unit + "<extra>" + name
                         + "</extra>"})
    return {"data": data, "layout": _cmp_layout(title, at, unit)}


def view_compare(p, ch, ixs, rq, score, b):
    _NOBASE.set(False)
    at = p["at"]
    after = p["after_w"]
    try:
        z, b_lo, found = _rounds_back(rq, b, at, after[1])
        nb = None
        if p.get("since"):
            b_lo, nb = p["since"], _count_rounds(rq, b, p["since"], at)
    except Exception as exc:
        return _err("the round counts", exc)
    if not z:
        return ui.info(f"<b>{html.escape(b)}</b> offered in no round between "
                       f"{at:%Y-%m-%d %H:%M} and {after[1]:%Y-%m-%d %H:%M} UTC: "
                       "nothing to compare yet.", "warn")
    if b_lo is None:
        return ui.info(f"<b>{html.escape(b)}</b> offered in {z:,} rounds after "
                       f"{at:%Y-%m-%d %H:%M} UTC but only {found:,} in the 14 "
                       "days before it: not enough history for the same number "
                       "of rounds.", "warn")
    before = (b_lo, at)
    total = (after[1] - b_lo).total_seconds() / 60
    cb = next((m for m in CMP_BUCKETS if total / m <= CMP_POINTS), CMP_BUCKETS[-1])
    dur = lambda w: _dur_txt((w[1] - w[0]).total_seconds())
    what = "the deploy" if p["kind"] == "compare" else "the time you picked"
    if nb is None:
        note = (f"<b>{z:,}</b> rounds after {what} ({after[0]:%Y-%m-%d %H:%M} "
                f"&rarr; {after[1]:%Y-%m-%d %H:%M} UTC, {dur(after)}) against the "
                f"<b>{z:,}</b> rounds right before it ({before[0]:%Y-%m-%d %H:%M} "
                f"&rarr; {before[1]:%Y-%m-%d %H:%M} UTC, {dur(before)}).")
    else:
        note = (f"After {what}: <b>{z:,}</b> rounds ({after[0]:%Y-%m-%d %H:%M} "
                f"&rarr; {after[1]:%Y-%m-%d %H:%M} UTC, {dur(after)}). Before it, "
                f"the window you picked: <b>{nb:,}</b> rounds ({before[0]:%Y-%m-%d %H:%M} "
                f"&rarr; {before[1]:%Y-%m-%d %H:%M} UTC, {dur(before)}). Clear "
                "<i>before, from</i> to compare the same number of rounds.")
    wins = (before, after)
    union = (before[0], after[1])
    off = (_epoch(at) % (cb * 60))
    host = health.INSTANCE_SIM_HOST.get(b)
    jobs = {"r": lambda: builder_relay(rq, score, b, union, cb, origin=at)}
    if host:
        for name, *_ in SIM:
            spec = next(x for x in SIM if x[0] == name)
            jobs["sx_" + name] = (lambda sp=spec: _sim_one(ixs, host, union, cb,
                                                           sp, off)["buckets"])
            jobs["sb_" + name] = lambda sp=spec: _sim_kpi(ixs, host, before, sp)
            jobs["sa_" + name] = lambda sp=spec: _sim_kpi(ixs, host, after, sp)
    r = _run(jobs)
    out = [ui.info(
        f"<b>{html.escape(b)}</b> &middot; " + note + " Every tile shows the "
        f"value after {what} and how far it moved from before "
        "(<span class='udelta good'>green</span> better, "
        "<span class='udelta bad'>red</span> worse), \"was\" is before. Charts "
        f"share one clock: grey before, colour after, the deploy dashed, {cb} min "
        "per point; a dotted flat line is that side's whole-window value.")]

    out.append(ui.section("auction", "the relay's round log, this builder's offers"))
    rb_all = r["r"]
    if isinstance(rb_all, Exception):
        out.append(_err("the relay", rb_all))
    else:
        rb_all = _coverage(rb_all, cb, union[0], union[1])
        bb, ab = _split(rb_all, at)
        mins = lambda w: (w[1] - w[0]).total_seconds() / 60
        g = lambda bk, w: {
            "rounds": _sum(bk, "rounds"), "wins": _sum(bk, "wins"),
            "win": _ratio(bk, "wins", "rounds", 100),
            "rpm": _div(_sum(bk, "rounds"), mins(w)),
            "offers": _sum(bk, "offers"), "slots": _sum(bk, "slots"),
            "ops": _ratio(bk, "offers", "slots"),
            "best": _ratio(bk, "best_sum", "best_n"),
            "winr": _ratio(bk, "win_sum", "win_n"),
            "gap": _ratio(bk, "gap_sum", "lost_n"),
            "tim": _ratio(bk, "timing", "offers", 100),
            "lat": _ratio(bk, "lat_sum", "lat_n")}
        c, o = g(ab, after), g(bb, before)
        t = lambda *a, **k: tile(*a, **k)
        out.append(ui.kpi_row([
            t("win rate", c["win"], o["win"], _pct, "up",
              "rounds won (chosen or a tail it owned) / rounds it offered in"),
            t("rounds competed in", c["rounds"], o["rounds"], _n, None,
              "rounds this builder offered in"),
            t("rounds competed / min", c["rpm"], o["rpm"],
              lambda v: "&mdash;" if v is None else f"{v:,.2f}", "up"),
            t("avg reward / round (SOL)", c["best"], o["best"], _sol, "up",
              "its best accepted offer per round, scored as the relay scores it"),
            t("avg winning reward / round (SOL)", c["winr"], o["winr"], _sol, None,
              "what won the rounds it offered in, whoever won them"),
            t("avg gap to winner, lost (SOL)", c["gap"], o["gap"], _sol, "down"),
            t("offers / slot", c["ops"], o["ops"],
              lambda v: "&mdash;" if v is None else f"{v:,.1f}", None,
              "offers it sent / slots it offered in"),
            t("slots offered in", c["slots"], o["slots"], _n, None),
            t("timing rejections", c["tim"], o["tim"], _pct, "down"),
            t("first offer after round open", c["lat"], o["lat"], _ms, "down"),
        ]))
        out.append(ui.chart_grid([
            fig_cmp("avg reward per round (SOL)", bb, ab,
                    lambda k: _div(k["best_sum"], k["best_n"], 1e-9), wins,
                    (o["best"] and o["best"] / 1e9, c["best"] and c["best"] / 1e9)),
            fig_cmp("win rate", bb, ab, lambda k: _div(k["wins"], k["rounds"], 100),
                    wins, (o["win"], c["win"]), "%"),
            fig_cmp("rounds competed per minute", bb, ab,
                    lambda k: _div(k["rounds"], k["_min"]), wins,
                    (o["rpm"], c["rpm"])),
            fig_cmp("offers per slot", bb, ab,
                    lambda k: _div(k["offers"], k["slots"]), wins,
                    (o["ops"], c["ops"])),
            fig_cmp("avg winning reward per round (SOL)", bb, ab,
                    lambda k: _div(k["win_sum"], k["win_n"], 1e-9), wins,
                    (o["winr"] and o["winr"] / 1e9, c["winr"] and c["winr"] / 1e9)),
            fig_cmp("first offer after round open (ms)", bb, ab,
                    lambda k: _div(k["lat_sum"], k["lat_n"]), wins,
                    (o["lat"], c["lat"]), " ms"),
        ]))

    out.append(ui.section("simulator", "body_us from Influx, the builder's own "
                          "simulator host"))
    if not host:
        out.append(ui.info(f"No simulator host is mapped for {html.escape(b)} "
                           "(health.INSTANCE_SIM_HOST).", "warn"))
        return "".join(out)
    tiles, figs = [], []
    for name, _meas, _c, what in SIM:
        bx, kb, ka = r["sx_" + name], r["sb_" + name], r["sa_" + name]
        if any(isinstance(x, Exception) for x in (bx, kb, ka)):
            out.append(_err(f"Influx ({name})", next(
                x for x in (bx, kb, ka) if isinstance(x, Exception))))
            continue
        ms = lambda k, f: (_f(k.get(f)) / 1e3) if _f(k.get(f)) is not None else None
        mean = lambda k: _div(_f(k.get("s")) or 0, _f(k.get("n")) or 0, 1e-3)
        tiles += [
            tile(f"{name} p50", ms(ka, "p50"), ms(kb, "p50"), _ms, "down", what,
                 sub=f"{_n(_f(ka.get('n')))} runs &middot; was {_ms(ms(kb, 'p50'))}"
                     f" over {_n(_f(kb.get('n')))}"),
            tile(f"{name} p99", ms(ka, "p99"), ms(kb, "p99"), _ms, "down", what),
            tile(f"{name} mean", mean(ka), mean(kb), _ms, "down", what)]
        bb_, ab_ = _split(bx, at)
        f50 = fig_cmp(f"{name} p50, p99 dashed (ms)", bb_, ab_,
                      lambda k: (k["p50"] or 0) / 1e3, wins,
                      (ms(kb, "p50"), ms(ka, "p50")), " ms")
        for bk, nm, col in ((bb_, "before p99", "var(--text3)"),
                            (ab_, "after p99", "var(--c6)")):
            x, y = _series(bk, lambda k: (k["p99"] or 0) / 1e3)
            f50["data"].append({"x": x, "y": y, "name": nm, "type": "scatter",
                                "mode": "lines", "showlegend": False,
                                "line": {"color": col, "width": 1.2, "dash": "dash"},
                                "hovertemplate": "%{y:,.2f} ms<extra>" + nm + "</extra>"})
        figs.append(f50)
    out.append(ui.kpi_row(tiles))
    out.append(ui.chart_grid(figs))
    return "".join(out)


# ================================================================ freshness
#
# The BI dashboard's Freshness tab, scoped to what this view reads: how old
# the newest row is in each store. A window that ends "now" against a store
# that stopped ten minutes ago looks like a collapse that never happened.

def freshness(kind, ent, ch, ixs, rq, gq):
    E = _q(ent)
    day = "now() - INTERVAL 1 DAY"
    jobs = {}
    if kind in ("builder",) + CMP_KINDS:
        jobs["relay round log (its offers)"] = lambda: rq(
            f"SELECT toString(max(timestamp)) FROM {T} WHERE timestamp > {day} "
            f"AND builder_id = '{E}'")[1][0][0]
        jobs["our event log"] = lambda: ch(
            f"SELECT toString(max(ts)) FROM bifrost_events WHERE ts > {day} "
            f"AND instance_id = '{E}'")[1][0][0]
        host = health.INSTANCE_SIM_HOST.get(ent)
        if host:
            def ix_last():
                for ser in ixs('SELECT last("body_us") FROM "sim-commit" WHERE '
                               f"\"host_id\" = '{_q(host)}' AND time > now() - 1d"):
                    return ser["values"][-1][0]
                return ""
            jobs["simulator (Influx)"] = ix_last
    elif kind == "connector":
        jobs["relay rounds"] = lambda: rq(
            f"SELECT toString(max(timestamp)) FROM {T} WHERE timestamp > {day} "
            f"AND connector_identity = '{E}'")[1][0][0]
        jobs["heartbeat (slot_info)"] = lambda: gq(
            f"SELECT toString(max(start_at)) FROM solana.slot_info WHERE start_at > {day} "
            f"AND CAST(connector_pubkey AS String) = base58Decode('{E}')")[1][0][0]
        jobs["chain (block_summary)"] = lambda: gq(
            "SELECT toString(max(estimated_slot_time)) FROM solana.block_summary "
            f"WHERE estimated_slot_time > {day}")[1][0][0]
    else:
        jobs["relay round log"] = lambda: rq(
            f"SELECT toString(max(timestamp)) FROM {T} WHERE timestamp > {day} "
            f"AND instance_id = '{E}'")[1][0][0]
    got = _run(jobs)
    now = dt.datetime.now(dt.UTC).replace(tzinfo=None)
    tiles = []
    for name in jobs:
        v = got[name]
        if isinstance(v, Exception) or not v or str(v).startswith("1970"):
            tiles.append(ui.kpi(name, '<span class="udelta na">no rows</span>',
                                sub=html.escape(str(v)[:80]) if isinstance(v, Exception)
                                else "nothing in the last day"))
            continue
        t = str(v)[:19].replace("T", " ")
        try:
            age = (now - dt.datetime.strptime(t, F)).total_seconds()
        except ValueError:
            age = None
        cls = ("na" if age is None else "good" if age < 120 else
               "flat" if age < 900 else "bad")
        tiles.append(ui.kpi(
            name, f'<span class="udelta {cls}">{health._dur(max(int(age or 0), 0))} ago</span>',
            sub=f"newest row {html.escape(t)} UTC"))
    return ui.kpi_row(tiles)


# ================================================================ the page

def _picker(name, label, utc_value, hint):
    """Date (calendar) + hour (00-23) + minute (5-min steps) in the zone
    picked in the sidebar, submitted as UTC in a hidden field. No AM/PM and
    nothing to type: the browser's datetime-local box wants AM/PM on a
    12-hour Mac and blocks the form until it gets it."""
    e = html.escape
    hours = "".join(f'<option value="{h:02d}">{h:02d}</option>' for h in range(24))
    mins = "".join(f'<option value="{m:02d}">{m:02d}</option>' for m in range(0, 60, 5))
    return (f'<label class="tzpicker" title="{e(hint)}"><span>{e(label)} '
            f'(<span class="tzl">UTC</span>)</span><span class="tzrow">'
            '<input type="date" class="tzd">'
            f'<select class="tzh" aria-label="hour">{hours}</select>'
            '<span class="tzc">:</span>'
            f'<select class="tzm" aria-label="minute">{mins}</select>'
            '<button type="button" class="tzx" title="clear">&#10005;</button>'
            f'</span><input type="hidden" name="{e(name)}" value="{e(utc_value or "")}">'
            "</label>")


def _tabs(p):
    e = html.escape
    out = []
    for k, label in KINDS:
        q = urllib.parse.urlencode({"kind": k, "id": p["id"]})
        out.append(f'<a class="bbtab{" on" if k == p["kind"] else ""}" '
                   f'href="{e(PATH)}?{e(q)}">{e(label)}</a>')
    return '<div class="bbtabs">' + "".join(out) + "</div>"


def _deploy_options(b, sel):
    """The builder's deploys in the last 14 days, newest first, as options
    (value = UTC time), then 'pick a time'."""
    now = time.time()
    ev = [x for x in _deploys(b, (dt.datetime.fromtimestamp(now - 14 * 86400, dt.UTC)
                                  .replace(tzinfo=None),
                                  dt.datetime.fromtimestamp(now, dt.UTC)
                                  .replace(tzinfo=None)))
          if x["kind"] == "deploy"]
    opts, found = [], False
    for x in reversed(ev):
        t = dt.datetime.fromtimestamp(x["t"], dt.UTC).strftime(F)
        what = " + ".join(f"{i['what']} {i['hash']}"
                          + (f" (#{i['pr']})" if i.get("pr") else "")
                          for i in x["items"] if i["changed"])
        on = t[:16] == (sel or "")[:16]
        found = found or on
        opts.append(f'<option value="{t}"{" selected" if on else ""}>'
                    f'{t[5:16]} &middot; {html.escape(what)}</option>')
    return opts, found


def form(p, entities, names):
    e = html.escape
    opts = []
    for ent in entities:
        nm = names.get(ent) or ""
        lab = f"{nm} — {ent[:8]}…" if nm else ent
        opts.append(f'<option value="{e(ent)}"{" selected" if ent == p["id"] else ""}>'
                    f"{e(lab)}</option>")
    builder = (f'<label>builder<select name="id" onchange="this.form.submit()">'
               f'{"".join(opts)}</select></label>'
               f'<input type="hidden" name="kind" value="{e(p["kind"])}">')
    if p["kind"] == "ctime":
        x = p["at_custom"] or f"{p['at']:%Y-%m-%d %H:%M}"
        return (_tabs(p) +
                '<form class="aqform bbform" method="get" novalidate action="' + e(PATH) + '">'
                + builder + '<input type="hidden" name="at" value="custom">'
                + _picker("at_custom", "the time", x,
                          "after = this time to now; before = the same number of "
                          "rounds right before it")
                + "<button type=submit>compare</button></form>"
                + f"<script>{FORM_JS}</script>")
    if p["kind"] == "compare":
        dopts, found = _deploy_options(p["id"], p["at_in"])
        custom = p["at_in"] == "custom" or (p["at_in"] and not found)
        if not p["at_in"] and dopts:
            found = True          # the newest deploy is the default
        sel = ('<label>the deploy<select name="at" class="tzok bbdepsel">'
               + "".join(dopts)
               + f'<option value="custom"{" selected" if custom or not dopts else ""}>'
               "another time&hellip;</option></select></label>")
        cust = p["at_custom"] or (p["at_in"] if custom and p["at_in"] != "custom" else "")
        return (_tabs(p) +
                '<form class="aqform bbform" method="get" novalidate action="' + e(PATH) + '">'
                + builder + sel
                + f'<span class="bbcustom"{"" if custom or not dopts else " hidden"}>'
                + _picker("at_custom", "deploy time", cust,
                          "the time to compare around") + "</span>"
                + _picker("until", "after it, until", p["until_in"], "blank = now")
                + "<button type=submit>compare</button></form>"
                + f"<script>{FORM_JS}</script>")
    wins = "".join(f'<option value="{h}"{" selected" if h == p["win"] else ""}>'
                   f"{e(label)}</option>" for h, label in WINDOWS)
    bks = ('<option value="">auto</option>' + "".join(
        f'<option value="{m}"{" selected" if not p["bucket_auto"] and m == p["bucket"] else ""}>'
        f'{m if m < 60 else m // 60} {"min" if m < 60 else "h"}</option>' for m in BUCKETS))
    return (_tabs(p) +
            '<form class="aqform bbform" method="get" novalidate action="' + e(PATH) + '">'
            + builder
            + f'<label>window<select name="win" onchange="this.form.submit()">{wins}</select></label>'
            + _picker("start", "from", p["start_in"],
                      "blank = the latest window, ending now")
            + f'<label>one point every<select name="bucket">{bks}</select></label>'
            + "<button type=submit>show</button></form>"
            + f"<script>{FORM_JS}</script>")


FORM_JS = r"""
(function(){
  // pickers show the sidebar's zone; the hidden field carries UTC
  var IST = window.bbTz && bbTz.ist(), SH = (IST ? 330 : 0) * 60000;
  var p2 = function(n){ return (n < 10 ? '0' : '') + n; };
  function parse(v){ var m = /(\d{4})-(\d\d)-(\d\d)[ T](\d\d):(\d\d)/.exec(v || '');
    return m ? new Date(Date.UTC(+m[1], m[2] - 1, +m[3], +m[4], +m[5])) : null; }
  document.querySelectorAll('.tzpicker').forEach(function(l){
    var d = l.querySelector('.tzd'), h = l.querySelector('.tzh'), m = l.querySelector('.tzm'),
        hid = l.querySelector('input[type=hidden]'), z = l.querySelector('.tzl');
    if (z) z.textContent = IST ? 'IST' : 'UTC';
    var t = parse(hid.value);
    if (t) {
      t = new Date(t.getTime() + SH);
      d.value = t.getUTCFullYear() + '-' + p2(t.getUTCMonth() + 1) + '-' + p2(t.getUTCDate());
      h.value = p2(t.getUTCHours());
      m.value = p2(Math.floor(t.getUTCMinutes() / 5) * 5);
    } else { h.value = '00'; m.value = '00'; }
    function sync(){
      if (!d.value) { hid.value = ''; return; }
      var u = new Date(Date.UTC(+d.value.slice(0, 4), d.value.slice(5, 7) - 1,
                                +d.value.slice(8, 10), +h.value, +m.value) - SH);
      hid.value = u.getUTCFullYear() + '-' + p2(u.getUTCMonth() + 1) + '-' + p2(u.getUTCDate())
                  + ' ' + p2(u.getUTCHours()) + ':' + p2(u.getUTCMinutes());
    }
    [d, h, m].forEach(function(x){ x.addEventListener('change', sync); });
    l.querySelector('.tzx').addEventListener('click', function(){
      d.value = ''; h.value = '00'; m.value = '00'; hid.value = ''; });
  });
  document.querySelectorAll('.bbdepsel').forEach(function(s){
    s.addEventListener('change', function(){
      var c = s.form.querySelector('.bbcustom');
      if (s.value === 'custom') { c.hidden = false; return; }
      c.hidden = true; s.form.submit();
    });
  });
})();
"""


PATH = "/tech/perf"

CSS = """
.bbform{margin:8px 28px 4px}
.bbtabs{display:flex;gap:6px;margin:14px 28px 0}
.bbtab{padding:5px 12px;border:1px solid var(--line2);border-radius:999px;font-size:12.5px;
  color:var(--text2);text-decoration:none}
.bbtab:hover{color:var(--text);border-color:var(--text3)}
.bbtab.on{color:var(--text);border-color:var(--accent-main);background:var(--accent-bg)}
.tzrow{display:flex;align-items:center;gap:4px}
.tzrow .tzd{font-family:inherit;min-width:140px}
.tzrow select{min-width:0;width:auto;padding-right:22px}
.tzrow .tzc{color:var(--text3)}
.tzx{background:none;border:0;color:var(--text3);cursor:pointer;font-size:12px;padding:0 4px}
.tzx:hover{color:var(--bad, #d55)}
.bbcustom[hidden]{display:none}
.bblazy{min-height:28px}
.bbdep{margin:4px 28px 10px;font-size:12px}
.bbdep .utab td{vertical-align:top;line-height:1.6}
.bbdep-new{color:var(--c6);font-weight:600}
.bbdepnote{margin-top:6px;font-size:11px}
.bbload{margin:10px 28px;color:var(--text3);font-size:12px}
.bbload::before{content:"";display:inline-block;width:10px;height:10px;
  margin-right:8px;border:2px solid var(--line2);border-top-color:var(--accent);
  border-radius:50%;animation:bbspin .8s linear infinite;vertical-align:-1px}
@keyframes bbspin{to{transform:rotate(360deg)}}
.bbform select{max-width:340px}
.bbform .bbchk{flex-direction:row;align-items:center;gap:8px;align-self:center;
  margin-top:16px}
.bbform .bbchk input{width:16px;height:16px;margin:0;accent-color:var(--accent-main)}
.ks.m{font:11px ui-monospace,Menlo,monospace;color:var(--text2);word-break:break-all}
"""


def _lazy(part, label, qs, p):
    """A placeholder that LAZY_JS fills from PART_PATH."""
    q = {k: v for k, v in (qs or {}).items() if k != "part"}
    q["id"], q["part"] = [p["id"]], [part]
    return (f'<div class="bblazy" data-q="{html.escape(urllib.parse.urlencode(q, doseq=True), quote=True)}">'
            f'<div class="bbload">loading {html.escape(label)}&hellip;</div></div>')


PART_PATH = "/tech/health/part"

LAZY_JS = r"""
(function(){
  // Each slow section of the builder view arrives on its own, in parallel,
  // so the auction numbers at the top are readable while they load.
  document.querySelectorAll('.bblazy[data-q]').forEach(function(box){
    var q = box.getAttribute('data-q');
    box.removeAttribute('data-q');
    var t0 = performance.now();
    fetch('""" + PART_PATH + r"""?' + q)
      .then(function(r){ return r.text(); })
      .then(function(t){
        box.innerHTML = t;
        // innerHTML never runs a <script>; the live cards carry the
        // handlers for their win-rate history and restart bars, so run
        // each one as a fresh element
        box.querySelectorAll('script').forEach(function(old){
          // only code: the JSON blocks carrying chart data stay as they are
          var ty = (old.getAttribute('type') || '').toLowerCase();
          if (ty && ty !== 'text/javascript' && ty !== 'module') return;
          var sc = document.createElement('script');
          sc.textContent = old.textContent;
          old.replaceWith(sc);
        });
        if (window.__ufigDraw) window.__ufigDraw();
      })
      .catch(function(e){
        box.innerHTML = '<div class="ubox ubox-err">could not load: ' + e + '</div>';
      });
  });
})();
"""


def page_part(qs, ch, ixs, panic_src, rq, gq, rpc_url):
    """One section of the builder view, for LAZY_JS. `part` is "fresh" or
    one of LAZY_PARTS."""
    p = parse(qs)
    part = ((qs or {}).get("part") or [""])[0]
    b = p["id"]
    if p["err"] or not b:
        return ui.info(html.escape(p["err"] or "no builder"), "err")
    if part == "fresh":
        try:
            return _cached(("fresh", b), lambda: freshness(
                "builder", b, ch, ixs, rq, gq), ttl=60)
        except Exception as exc:
            return _err("freshness", exc)
    names = dict(LAZY_PARTS, auction="auction")
    if part not in names:
        return ui.info("unknown section", "err")
    bd = ((qs or {}).get("bd") or [""])[0]
    if bd in BREAKDOWNS:
        p = breakdown(p, bd)
    live = lambda: health.builder_live(ch, ixs, rq, rpc_url, b)
    try:
        return view_builder(p, ch, ixs, panic_src, rq,
                            _score(rq) if part == "auction" else None, b, live,
                            only=(part,))
    except Exception as exc:
        return _err(names[part], exc)


def page(qs, ch, ixs, panic_src, rq, gq, rpc_url, names):
    """`ch` our ClickHouse, `ixs` Influx (all series), `panic_src(builder,
    window)` the panic lines (slack_panics, bound to a token), `rq` the
    relay's store (direct login), `gq` the relay's Grafana datasource (the
    only path to the solana db), `names` identity -> validator name."""
    p = parse(qs)
    try:
        if p["kind"] in ("builder",) + CMP_KINDS:
            ents = builders_fast(ch)
        elif p["kind"] == "connector":
            ents = [c for c, _ in connectors(rq)]
        else:
            ents = relays(rq)
    except Exception as exc:
        return form(p, [], names) + _err("the entity list", exc)
    if p["kind"] in ("builder",) + CMP_KINDS and not p["id"]:
        p["id"] = health.DEFAULT_INSTANCE if health.DEFAULT_INSTANCE in ents else (
            ents[0] if ents else "")
    if not p["id"] and ents:
        p["id"] = ents[0]
    if p["id"] and p["id"] not in ents:
        ents = [p["id"]] + ents
    if p["kind"] == "compare" and not p["at_in"] and p["id"]:
        # no deploy picked yet: the newest one
        now = dt.datetime.now(dt.UTC).replace(tzinfo=None)
        ev = [x for x in _deploys(p["id"], (now - dt.timedelta(days=14), now))
              if x["kind"] == "deploy"]
        if ev:
            q2 = {k: list(v) for k, v in (qs or {}).items()}
            q2["at"] = [dt.datetime.fromtimestamp(ev[-1]["t"], dt.UTC).strftime(F)]
            q2["id"] = [p["id"]]
            p = parse(q2)
    out = [form(p, ents, names)]
    if p["err"]:
        return out[0] + ui.info(html.escape(p["err"]), "err")
    if not p["id"]:
        return out[0] + ui.info("Nothing to show: no entity of this kind was "
                                "active in the last 7 days.", "warn")
    cur, base = p["cur"], p["base"]
    label = dict(VS)[p["vs"]]
    if p["kind"] in CMP_KINDS:
        out.append(ui.section("data freshness", "newest row in each store this "
                              "view reads"))
        try:
            out.append(freshness("compare", p["id"], ch, ixs, rq, gq))
        except Exception as exc:
            out.append(_err("freshness", exc))
        score = _score(rq)
        out.append(view_compare(p, ch, ixs, rq, score, p["id"]))
        out.append("<script>" + ui.CHART_JS.replace("__PLOTLY_CDN__", PLOTLY_CDN)
                   + "</script>")
        return "".join(out)
    out.append(ui.info(
        f"<b>{html.escape(p['id'])}</b>"
        + (f" ({html.escape(names[p['id']])})" if names.get(p["id"]) else "")
        + f" &middot; from <b>{cur[0]:%Y-%m-%d %H:%M}</b> to "
        f"<b>{cur[1]:%Y-%m-%d %H:%M}</b> UTC, one point every {p['bucket']} min. "
        "Orange lines on the charts are deploys (a new builder or simulator "
        "build), grey dotted ones restarts; hover the triangle for the build. "
        "To measure a deploy, use <i>before / after a deploy</i>."))
    if p["kind"] != "builder":
        out.append(ui.section("data freshness", "newest row in each store this "
                              "view reads; a builder's own clock can drift"))
        try:
            out.append(freshness(p["kind"], p["id"], ch, ixs, rq, gq))
        except Exception as exc:
            out.append(_err("freshness", exc))
    try:
        # the per-connector Jito weights behind it take ~5 s to read
        score = _cached("score", lambda: accuracy.score_sql(rq), ttl=900)
    except Exception:
        score = ("(protocol_fees + intDiv(jito_tips * "
                 f"{accuracy.DEFAULT_JITO_WEIGHT}, 10000) + builder_payment)")
    if p["kind"] == "builder":
        live = lambda: health.builder_live(ch, ixs, rq, rpc_url, p["id"])
        out.append(view_builder(p, ch, ixs, panic_src, rq, score, p["id"], live,
                                only=("winrate",)))
        out.extend(_lazy(part, label, qs, p) for part, label in LAZY_PARTS)
        out.append(ui.section("data freshness", "newest row in each store this "
                              "page reads; a builder's own clock can drift"))
        out.append(_lazy("fresh", "data freshness", qs, p))
        out.append("<script>" + LAZY_JS + "</script>")
    elif p["kind"] == "connector":
        out.append(view_connector(p, rq, gq, score, rpc_url, p["id"], names))
    else:
        live = (ui.section("relay liveness", "all relays, today")
                + health.relay_section(rq))
        out.append(view_relay(p, rq, score, p["id"], live))
    out.append("<script>" + ui.CHART_JS.replace("__PLOTLY_CDN__", PLOTLY_CDN)
               + "</script>")
    return "".join(out)
