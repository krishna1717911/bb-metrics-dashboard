"""Searcher bundles: what happened to every searcher bundle a builder got
while a GBX leader was producing.

The set: `scheduler/received` rows with source=searcher, entity_kind=bundle,
on one builder, received between 1 s before a slot's first round opened and
the end of its last round (rounds from the builder's own round_started /
round_ended, so one clock). The gateway drops searcher flow outside a
leader window anyway, so this is nearly everything the builder admitted.

Landed = every member signature appears in a `validator/executed` row with
reason `included` on that builder (the connector's report for the winning
mini-block, ours or Titan's). Ours = that mini-block's uuid is one of our
won rounds (bifrost_miniblocks kind=winner, won_by_us). This only sees GBX
blocks: a bundle that landed under another leader (Jito, elsewhere) counts
as not landed here.

Why we did not land it = the bundle's order trace on that builder
(builder_order_traces): whether it was ever in our offer, else its last
state, with the simulator's result for a failed probe.

Payloads (for prices and fee payers) only exist for bundles that came
through our broadcaster (relayer.gravity_bundle_ingress, every region since
2026-12-03); a bundle that reached a gateway directly (Gattaca's Helius
flow to AMS_2) has no payload and no price here.
"""

import base64
import gzip as gzipmod
import struct
import concurrent.futures as cf
import datetime as dt
import html
import json
import threading
import time
import urllib.parse
import urllib.request
import uuid as uuidlib

import txprice

PATH = "/tech/searcher-bundles"
PART_PATH = PATH + "/part"
HOURS = [(1, "last 1 hour"), (3, "last 3 hours"), (6, "last 6 hours")]
F = "%Y-%m-%d %H:%M:%S"
CANDIDATES = 2500       # bundles priced exactly for the "top paying" list
TOP_N = 50
PAYER_TOP = 150         # payers sampled for landing rates
PAYER_SAMPLE = 400      # bundles per payer in that sample

_cache, _lock = {}, threading.Lock()


def _cached(key, fn, ttl=600):
    now = time.monotonic()
    with _lock:
        hit = _cache.get(key)
    if hit and now - hit[0] < ttl:
        return hit[1]
    val = fn()
    with _lock:
        _cache[key] = (now, val)
        for k in [k for k, v in _cache.items() if now - v[0] > ttl]:
            _cache.pop(k, None)
    return val


# ------------------------------------------------------------ transport

def query(conf, sql, ext=None, binary=False, gzip=False):
    """-> (columns, rows) as strings, or the raw bytes with binary=True.
    conf = (url, user, password, db). `ext` = [(name, structure, data,
    format)]: temporary tables sent with the query (ClickHouse external
    data) for sets too big for an IN list; `data` is a list of rows (TSV)
    or bytes (RowBinary)."""
    url, user, pw, db = conf
    params = {"database": db}
    if not binary:
        params["default_format"] = "TabSeparatedWithNames"
    headers = {"X-ClickHouse-User": user, "X-ClickHouse-Key": pw}
    if gzip:
        params["enable_http_compression"] = 1
        headers["Accept-Encoding"] = "gzip"
    if ext:
        params["query"] = sql
        bnd = "----simbench" + uuidlib.uuid4().hex
        body = b""
        for name, structure, data, fmt in ext:
            params[f"{name}_structure"] = structure
            params[f"{name}_format"] = fmt
            if not isinstance(data, bytes):
                data = "\n".join("\t".join(str(c).replace("\t", " ") for c in r)
                                 for r in data).encode()
            body += (f"--{bnd}\r\nContent-Disposition: form-data; name=\"{name}\"; "
                     f"filename=\"{name}\"\r\nContent-Type: application/octet-stream"
                     "\r\n\r\n").encode() + data + b"\r\n"
        body += f"--{bnd}--\r\n".encode()
        headers["Content-Type"] = f"multipart/form-data; boundary={bnd}"
    else:
        body = sql.encode()
    req = urllib.request.Request(url.rstrip("/") + "/?" + urllib.parse.urlencode(params),
                                 data=body, headers=headers)
    try:
        with urllib.request.urlopen(req, timeout=240) as resp:
            raw = resp.read()
            if resp.headers.get("Content-Encoding") == "gzip":
                raw = gzipmod.decompress(raw)
    except urllib.error.HTTPError as exc:
        raise RuntimeError(exc.read().decode("utf-8", "replace")[:300]) from None
    if binary:
        return raw
    lines = [ln for ln in raw.decode("utf-8", "replace").split("\n") if ln]
    if not lines:
        return [], []
    return lines[0].split("\t"), [ln.split("\t") for ln in lines[1:]]


# ------------------------------------------------------------ landings
#
# Our own event log cannot say whether a searcher bundle landed: the
# connector's executed rows carry the winning builder's bundle id (another
# builder's id for the same bundle differs) and empty signature arrays. The
# relay's connector_execution_results has every executed signature, so the
# landed set comes from there -- one 64-bit hash per signature plus "was it
# in one of this builder's won blocks" -- and goes to the builder query as
# external data (~4 MB an hour).

def landed_set(relay, ch, B, lo, hi):
    """RowBinary (h UInt64, us UInt8) for every signature executed in a GBX
    block of a slot B ran rounds in, lo .. hi + 90 s; us = in one of B's
    won blocks. The relay's partner endpoint mangles RowBinary, so it is
    read as gzip TSV and packed here."""
    def go():
        late = f"{_t(hi)} + INTERVAL 90 SECOND"
        _, slots = query(ch, f"SELECT DISTINCT nums['slot'] FROM bifrost_events "
                             f"WHERE instance_id = '{B}' AND stage = 'scheduler' "
                             f"AND event = 'round_started' AND ts >= {_t(lo)} - INTERVAL 5 SECOND "
                             f"AND ts < {late}")
        _, won = query(ch, f"SELECT toString(uuid) FROM bifrost_miniblocks "
                           f"WHERE instance_id = '{B}' AND kind = 'winner' AND won_by_us "
                           f"AND ts >= {_t(lo)} - INTERVAL 1 MINUTE AND ts < {late}")
        raw = query(relay, f"""
SELECT cityHash64(signature) AS h,
       max(toUInt8(toString(mini_block_uuid) IN (SELECT u FROM won))) AS us
FROM relay.connector_execution_results
WHERE slot IN (SELECT s FROM slots)
  AND relay_received_at >= {_t(lo)} - INTERVAL 10 SECOND
  AND relay_received_at < {late} + INTERVAL 30 SECOND
  AND not_included_reason = '' AND isNotNull(signature)
GROUP BY h FORMAT TabSeparated""",
                    ext=[("slots", "s UInt64", slots or [[0]], "TabSeparated"),
                         ("won", "u String", won or [[""]], "TabSeparated")],
                    binary=True, gzip=True)
        out = bytearray()
        for ln in raw.split(b"\n"):
            if ln and not ln.startswith(b"\\N"):
                h, us = ln.split(b"\t")
                out += struct.pack("<QB", int(h), int(us))
        return bytes(out)
    return _cached(("landed", B, lo, hi), go)


# ------------------------------------------------------------ builder side

def _t(x):
    return f"toDateTime64('{x:{F}}', 9)"


def _per_bundle(B, lo, hi, only_sig0=False):
    """One row per searcher bundle received in a GBX slot window:
    bid, sig0, n, ts, slot, landed (every member executed), ours (in one of
    B's won blocks). Needs the external table `landed` (landed_set) and,
    with only_sig0, `ext` (s String)."""
    sig_filter = " AND signatures[1] IN (SELECT s FROM ext)" if only_sig0 else ""
    return f"""
SELECT x.bid AS bid, any(x.sig0) AS sig0, any(x.n) AS n, any(x.ts) AS ts,
       any(x.slot) AS slot,
       countIf(e.h != 0) = any(x.n) AND any(x.n) > 0 AS landed,
       max(e.us) AS ours
FROM (SELECT bid, sig0, n, ts, slot,
             cityHash64(base58Decode(arrayJoin(sigs))) AS sh FROM (
  SELECT r.bid AS bid, r.sigs[1] AS sig0, length(r.sigs) AS n, r.rts AS ts,
         w.s AS slot, r.sigs AS sigs
  FROM (SELECT entity AS bid, min(ts) AS rts, argMin(signatures, ts) AS sigs,
               toUInt8(1) AS k
        FROM bifrost_events
        WHERE instance_id = '{B}' AND ts >= {_t(lo)} AND ts < {_t(hi)}
          AND stage = 'scheduler' AND event = 'received'
          AND entity_kind = 'bundle' AND attrs['source'] = 'searcher'{sig_filter}
        GROUP BY bid) AS r
  ASOF INNER JOIN
       (SELECT nums['slot'] AS s, min(ts) AS a, max(ts) AS b, toUInt8(1) AS k
        FROM bifrost_events
        WHERE instance_id = '{B}' AND ts >= {_t(lo)} - INTERVAL 5 SECOND
          AND ts < {_t(hi)} + INTERVAL 5 SECOND AND stage = 'scheduler'
          AND event IN ('round_started', 'round_ended')
        GROUP BY s) AS w
  ON r.k = w.k AND r.rts <= w.b
  WHERE r.rts >= w.a - INTERVAL 1 SECOND)) AS x
LEFT JOIN landed AS e ON x.sh = e.h
GROUP BY x.bid"""


def _classified(B, lo, hi, only_sig0=False):
    late = f"{_t(hi)} + INTERVAL 90 SECOND"
    return f"""
SELECT p.bid AS bid, p.sig0 AS sig0, p.n AS n, toString(p.ts) AS ts, p.slot AS slot,
  multiIf(NOT p.landed, 'not landed', p.ours = 1, 'landed by us',
          'landed by another builder') AS outcome,
  multiIf(t.offered = 1, 'in our offer, but the round went to another block',
          t.last LIKE 'retired:probe_failed%',
            concat('probe failed: ', if(d.res = '', 'no result logged', d.res)),
          t.last = 'retired:extend_failed',
            concat('extend failed: ', if(d.res = '', 'no result logged', d.res)),
          t.last = 'retired:check_failed', 'check failed',
          t.last = 'retired:liveness',
            'retired: a member landed elsewhere, or its blockhash / nonce died',
          t.last = 'retired:branch_evaluation_rejected',
            'retired: branch not worth it (time machine)',
          t.last LIKE 'retired:%', t.last,
          t.last = '', 'no trace (admitted, never scheduled)',
          concat('still ', t.last, ' when the slot ended')) AS reason,
  d.err AS err
FROM ({_per_bundle(B, lo, hi, only_sig0)}) AS p
LEFT JOIN (SELECT entity_id AS bid, max(status = 'included_in_prefix') AS offered,
                  argMaxIf(if(reason = '', status, concat(status, ':', reason)),
                           (ts, trace_seq), status != '') AS last
           FROM builder_order_traces
           WHERE instance_id = '{B}' AND entity_kind = 'bundle'
             AND ts >= {_t(lo)} - INTERVAL 1 SECOND AND ts < {late}
           GROUP BY bid) AS t ON p.bid = t.bid
LEFT JOIN (SELECT entity AS bid, argMax(attrs['result'], ts) AS res,
                  argMax(attrs['error'], ts) AS err
           FROM bifrost_events
           WHERE instance_id = '{B}' AND ts >= {_t(lo)} AND ts < {late}
             AND stage = 'scheduler' AND event = 'dropped' AND entity_kind = 'bundle'
           GROUP BY bid) AS d ON p.bid = d.bid"""


LANDED = "h UInt64, us UInt8"


def outcomes(ch, relay, B, lo, hi):
    """[(outcome, reason, bundles, slots)] for the whole window."""
    _, rows = query(ch, f"SELECT outcome, if(outcome = 'landed by us', '', reason) AS why, "
                        f"count(), uniqExact(slot) FROM ({_classified(B, lo, hi)}) "
                        "GROUP BY outcome, why ORDER BY 3 DESC",
                    ext=[("landed", LANDED, landed_set(relay, ch, B, lo, hi), "RowBinary")])
    return [(o, w, int(n), int(s)) for o, w, n, s in rows]


def fate_of(ch, relay, B, lo, hi, sig0s):
    """{sig0: (bid, outcome, reason, err, ts, slot)} for these first
    signatures (only bundles received in a GBX slot window)."""
    if not sig0s:
        return {}
    _, rows = query(ch, f"SELECT sig0, bid, outcome, reason, err, ts, slot "
                        f"FROM ({_classified(B, lo, hi, only_sig0=True)})",
                    ext=[("ext", "s String", [[s] for s in sig0s], "TabSeparated"),
                         ("landed", LANDED, landed_set(relay, ch, B, lo, hi), "RowBinary")])
    return {r[0]: r[1:] for r in rows}


# ------------------------------------------------------------ payloads

def _b58d(s):
    alpha = "123456789ABCDEFGHJKLMNPQRSTUVWXYZabcdefghijkmnopqrstuvwxyz"
    n = 0
    for c in s:
        n = n * 58 + alpha.index(c)
    return n.to_bytes(32, "big")


def _payer_sql(d):
    """Fee payer (static key 0) of a raw transaction `d`, for v1 (0x81) and
    for legacy / v0 with fewer than 128 signatures and keys."""
    return (f"base58Encode(if(reinterpretAsUInt8(substring({d}, 1, 1)) = 129, "
            f"substring({d}, 43, 32), "
            f"substring({d}, 2 + 64 * reinterpretAsUInt8(substring({d}, 1, 1)) "
            f"+ if(bitAnd(reinterpretAsUInt8(substring({d}, "
            f"2 + 64 * reinterpretAsUInt8(substring({d}, 1, 1)), 1)), 128) > 0, 1, 0) "
            f"+ 4, 32)))")


def candidates(rel, lo, hi, tip_accounts):
    """The CANDIDATES bundles most likely to pay the most tips, from the
    broadcaster's payloads: members that reference a tip account, valued by
    the first System-transfer amount after the header (a rough cut; the
    page prices the chosen ones exactly). -> [(sig0, client, [packets])]"""
    needles = ", ".join(f"unhex('{_b58d(k).hex()}')" for k in sorted(tip_accounts))
    sql = f"""
SELECT sig0, any(client) AS client, any(pk) AS pk, max(est) AS e FROM (
  SELECT transactions.signature[1] AS sig0, client_pubkey AS client,
         transactions.packet_data AS pk,
         arraySum(arrayMap(x -> if(multiSearchAny(x, [{needles}]) AND position(x, unhex('02000000'), 10) > 0,
                     least(reinterpretAsUInt64(substring(x, position(x, unhex('02000000'), 10) + 4, 8)),
                           toUInt64(100000000000)), 0),
                  arrayMap(p -> base64Decode(p), transactions.packet_data))) AS est
  FROM gravity_bundle_ingress
  WHERE received_at >= {_t(lo)} - INTERVAL 1 SECOND AND received_at < {_t(hi)})
GROUP BY sig0 HAVING e > 0 ORDER BY e DESC LIMIT {CANDIDATES}"""
    _, rows = query(rel, sql)
    out = []
    for sig0, client, pk, _e in rows:
        try:
            packets = json.loads(pk.replace("\\'", "'").replace("'", '"'))
        except ValueError:
            continue
        out.append((sig0, client, packets))
    return out


def payer_sample(rel, lo, hi):
    """[(sig0, payer, client)]: up to PAYER_SAMPLE bundles for each of the
    PAYER_TOP busiest fee payers in the window, plus their full counts."""
    d = "base64Decode(transactions.packet_data[1])"
    sql = f"""
SELECT sig0, payer, client FROM (
  SELECT transactions.signature[1] AS sig0, {_payer_sql(d)} AS payer,
         any(client_pubkey) AS client
  FROM gravity_bundle_ingress
  WHERE received_at >= {_t(lo)} - INTERVAL 1 SECOND AND received_at < {_t(hi)}
  GROUP BY sig0, payer)
WHERE payer IN (
  SELECT {_payer_sql(d)} AS payer FROM gravity_bundle_ingress
  WHERE received_at >= {_t(lo)} - INTERVAL 1 SECOND AND received_at < {_t(hi)}
  GROUP BY payer ORDER BY count() DESC LIMIT {PAYER_TOP})
LIMIT {PAYER_SAMPLE} BY payer"""
    _, rows = query(rel, sql)
    return rows


def payer_rates(ch, relay, B, lo, hi, sample):
    """Per payer, over its sampled bundles that this builder received in a
    GBX slot window: bundles, landed (any builder), landed by us."""
    if not sample:
        return []
    pay = {s: (p, c) for s, p, c in sample}
    fates = fate_of(ch, relay, B, lo, hi, list(pay))
    agg = {}
    for s, (bid, outcome, reason, err, ts, slot) in fates.items():
        p, c = pay[s]
        a = agg.setdefault(p, {"payer": p, "client": c, "n": 0, "landed": 0,
                               "ours": 0, "why": {}})
        a["n"] += 1
        a["landed"] += outcome != "not landed"
        a["ours"] += outcome == "landed by us"
        if outcome != "landed by us":
            a["why"][reason] = a["why"].get(reason, 0) + 1
    return sorted(agg.values(), key=lambda a: (-a["landed"], -a["n"]))


def top_unlanded(ch, rel, relay, B, lo, hi, tip_accounts, jito):
    cands = candidates(rel, lo, hi, tip_accounts)
    priced = []
    for sig0, client, packets in cands:
        fee = tip = jit = 0
        sigs = []
        ok = True
        for p in packets:
            try:
                pr = txprice.price(base64.b64decode(p), tip_accounts, jito)
            except Exception:
                ok = False
                break
            fee += pr["fee"]
            tip += pr["tip"]
            jit += pr["jito"]
            sigs.append(pr["sig"])
        if ok:
            priced.append({"sig0": sig0, "client": client, "fee": fee, "tip": tip,
                           "jito": jit, "sigs": sigs, "value": fee + tip})
    fates = fate_of(ch, relay, B, lo, hi, [p["sig0"] for p in priced])
    out = []
    for p in priced:
        f = fates.get(p["sig0"])
        if not f or f[1] == "landed by us":
            continue
        p.update(bid=f[0], outcome=f[1], reason=f[2], err=f[3], ts=f[4], slot=f[5])
        out.append(p)
    out.sort(key=lambda p: -p["value"])
    return out[:TOP_N], len(cands), len(fates)


# ------------------------------------------------------------ page

def _sol(lamports):
    return f"{lamports / 1e9:,.4f}"


def _b58decode_any(s):
    alpha = "123456789ABCDEFGHJKLMNPQRSTUVWXYZabcdefghijkmnopqrstuvwxyz"
    n = 0
    for c in s:
        n = n * 58 + alpha.index(c)
    raw = n.to_bytes((n.bit_length() + 7) // 8, "big") if n else b""
    return b"\x00" * (len(s) - len(s.lstrip("1"))) + raw


def _pfx(sig):
    """SigPrefix: the first 16 bytes of the signature, base58."""
    try:
        return txprice.b58encode(_b58decode_any(sig)[:16])
    except Exception:
        return ""


def _window(qs):
    one = lambda k, d="": (qs.get(k, [d])[0] or d).strip()
    try:
        h = int(one("hours", "1"))
    except ValueError:
        h = 1
    h = h if h in dict(HOURS) else 1
    now = dt.datetime.now(dt.UTC).replace(tzinfo=None, second=0, microsecond=0)
    hi = now.replace(minute=now.minute // 5 * 5) - dt.timedelta(minutes=5)
    return h, hi - dt.timedelta(hours=h), hi


def form(qs, builders, b, h):
    e = html.escape
    opts = "".join(f'<option value="{e(x)}"{" selected" if x == b else ""}>{e(x)}</option>'
                   for x in builders)
    hrs = "".join(f'<option value="{k}"{" selected" if k == h else ""}>{e(v)}</option>'
                  for k, v in HOURS)
    return (f'<form class="aqform bbform" method="get" action="{PATH}">'
            f'<label>builder<select name="builder" onchange="this.form.submit()">{opts}</select></label>'
            f'<label>window<select name="hours" onchange="this.form.submit()">{hrs}</select></label>'
            "</form>")


def page(qs, builders, default):
    b = (qs.get("builder", [""])[0] or "").strip()
    b = b if b in builders else default
    h, lo, hi = _window(qs)
    q = urllib.parse.urlencode({"builder": b, "hours": h})
    lazy = lambda part, label: (
        f'<div class="bblazy" data-q="{html.escape(q + "&part=" + part, quote=True)}" '
        f'data-src="{PART_PATH}"><div class="bbload">loading {label}&hellip;</div></div>')
    return (form(qs, builders, b, h)
            + f'<div class="sbsum">Searcher bundles <b>{html.escape(b)}</b> received from '
            f'1 s before a GBX slot\'s first round to the end of its last round, '
            f'<b>{lo:%m-%d %H:%M}</b> &rarr; <b>{hi:%m-%d %H:%M}</b> UTC. Landed = every '
            "member executed in a GBX block (ours or another builder's); bundles that "
            "landed under other leaders count as not landed here.</div>"
            + lazy("outcomes", "outcomes and reasons")
            + lazy("top", "top paying bundles we did not land")
            + lazy("payers", "fee payers and their landing rates")
            + f"<script>{JS}</script>")


def part(qs, ch, rel, relay, builders, default, tip_accounts, jito):
    b = (qs.get("builder", [""])[0] or "").strip()
    b = b if b in builders else default
    h, lo, hi = _window(qs)
    which = (qs.get("part", [""])[0] or "")
    key = (which, b, lo, hi)
    try:
        if which == "outcomes":
            return _cached(key, lambda: _outcomes_html(outcomes(ch, relay, b, lo, hi)))
        if which == "top":
            return _cached(key, lambda: _top_html(*top_unlanded(
                ch, rel, relay, b, lo, hi, tip_accounts, jito)))
        if which == "payers":
            return _cached(key, lambda: _payers_html(payer_rates(
                ch, relay, b, lo, hi, payer_sample(rel, lo, hi))))
    except Exception as exc:
        return (f'<div class="sberr">could not be read: '
                f"{html.escape(str(exc)[:400])}</div>")
    return '<div class="sberr">unknown section</div>'


def _outcomes_html(rows):
    e = html.escape
    tot = sum(r[2] for r in rows) or 1
    by = {}
    for o, _w, n, _s in rows:
        by[o] = by.get(o, 0) + n
    tiles = "".join(
        f'<div class="kpi"><div class="kl">{e(k)}</div><div class="kv">{by.get(k, 0):,}</div>'
        f'<div class="ks">{100 * by.get(k, 0) / tot:.1f}% of {tot:,}</div></div>'
        for k in ("landed by us", "landed by another builder", "not landed"))
    reasons = {}
    for o, w, n, _s in rows:
        if o == "landed by us":
            continue
        r = reasons.setdefault(w, [0, 0])
        r[0 if o == "landed by another builder" else 1] += n
    trs = "".join(
        f"<tr><td>{e(w)}</td><td class=n>{a:,}</td><td class=n>{b:,}</td>"
        f"<td class=n>{100 * (a + b) / tot:.1f}%</td></tr>"
        for w, (a, b) in sorted(reasons.items(), key=lambda kv: -sum(kv[1])))
    return (f'<h2 class="sbh">Outcomes</h2><div class="kpirow">{tiles}</div>'
            '<h2 class="sbh">Why we did not land them</h2>'
            '<table class="utab sbtab"><tr><th>our builder\'s last word on the bundle</th>'
            '<th class=n>landed by another builder</th><th class=n>not landed</th>'
            f"<th class=n>share of all</th></tr>{trs}</table>")


def _top_html(top, n_cand, n_matched):
    e = html.escape
    if not top:
        return ('<h2 class="sbh">Top paying bundles we did not land</h2>'
                f'<div class="sbsum">None among the {n_cand:,} highest-tipping bundles '
                "in our broadcaster's payloads.</div>")
    rows = []
    for p in top:
        sigs = "".join(
            f'<div class="sbsig"><span class="m">{e(_pfx(s))}</span> '
            f'<span class="m dim" title="{e(s)}">{e(s[:20])}&hellip;</span>'
            f'<button type="button" class="gvcp" data-v="{e(s)}">&#10697;</button></div>'
            for s in p["sigs"])
        rows.append(
            f"<tr><td class=n>{_sol(p['value'])}</td><td class=n>{_sol(p['tip'])}</td>"
            f"<td class=n>{_sol(p['fee'])}</td><td>{e(p['outcome'])}</td>"
            f"<td>{e(p['reason'])}" + (f'<div class="dim sberrtxt">{e(p["err"][:160])}</div>'
                                       if p.get("err") else "") + "</td>"
            f"<td class=m>{e(p['ts'][11:23])}<br><span class=dim>slot {e(p['slot'])}</span></td>"
            f"<td>{sigs}</td><td class=m title=\"{e(p['client'])}\">{e(p['client'][:8])}&hellip;</td></tr>")
    return ('<h2 class="sbh">Top paying bundles we did not land</h2>'
            f'<div class="sbsum">The {len(top)} highest-paying of the {n_cand:,} most-tipping '
            "bundles in our broadcaster's payloads that this builder received in a slot "
            f"window and did not land ({n_matched:,} matched). Value = fees (base + "
            "priority) + System-transfer tips to Jito / Titan / Bifrost wallets, from the "
            "bytes; a tip paid by a program (CPI, wSOL) is not visible.</div>"
            '<table class="utab sbtab"><tr><th class=n>value (SOL)</th><th class=n>tips</th>'
            "<th class=n>fees</th><th>outcome</th><th>why not ours</th><th>received (UTC)</th>"
            f"<th>signatures (SigPrefix, full)</th><th>searcher key</th></tr>{''.join(rows)}</table>")


def _payers_html(rates):
    e = html.escape
    if not rates:
        return '<h2 class="sbh">Fee payers</h2><div class="sbsum">No sample.</div>'
    rows = []
    for a in rates[:40]:
        why = max(a["why"].items(), key=lambda kv: kv[1])[0] if a["why"] else ""
        rows.append(
            f'<tr><td class=m title="{e(a["payer"])}">{e(a["payer"][:10])}&hellip;'
            f'<button type="button" class="gvcp" data-v="{e(a["payer"])}">&#10697;</button></td>'
            f"<td class=n>{a['n']:,}</td><td class=n>{a['landed']:,}</td>"
            f"<td class=n>{100 * a['landed'] / a['n']:.1f}%</td>"
            f"<td class=n>{a['ours']:,}</td><td class=n>{100 * a['ours'] / a['n']:.1f}%</td>"
            f"<td>{e(why)}</td><td class=m title=\"{e(a['client'])}\">{e(a['client'][:8])}&hellip;</td></tr>")
    return ('<h2 class="sbh">Fee payers, by bundles landed</h2>'
            f'<div class="sbsum">The {PAYER_TOP} busiest fee payers in our broadcaster\'s '
            f"payloads, up to {PAYER_SAMPLE} bundles each, counting only the ones this "
            "builder received in a slot window. Win rate = landed in a GBX block / "
            "received; ours = landed through our block.</div>"
            '<table class="utab sbtab"><tr><th>fee payer</th><th class=n>bundles</th>'
            "<th class=n>landed</th><th class=n>win rate</th><th class=n>by us</th>"
            "<th class=n>our share</th><th>most common reason we missed</th>"
            f"<th>searcher key</th></tr>{''.join(rows)}</table>")


JS = r"""
(function(){
  document.querySelectorAll('.bblazy[data-src]').forEach(function(box){
    fetch(box.getAttribute('data-src') + '?' + box.getAttribute('data-q'))
      .then(function(r){ return r.text(); })
      .then(function(t){ box.innerHTML = t; })
      .catch(function(e){ box.innerHTML = '<div class="sberr">could not load: ' + e + '</div>'; });
  });
  document.addEventListener('click', function(ev){
    var b = ev.target.closest && ev.target.closest('.gvcp');
    if (!b) return;
    navigator.clipboard.writeText(b.getAttribute('data-v'));
    b.textContent = '\u2713'; setTimeout(function(){ b.innerHTML = '&#10697;'; }, 900);
  });
})();
"""

CSS = """
.sbsum{margin:10px 28px;color:var(--text2);font-size:12.5px;line-height:1.6}
.sbh{margin:20px 28px 6px;font-size:15px}
.sbtab{margin:6px 28px;width:calc(100% - 56px)}
.sbtab td{vertical-align:top}
.sbtab td.n,.sbtab th.n{text-align:right;font-variant-numeric:tabular-nums}
.sbtab td.m,.sbsig .m{font-family:'IBM Plex Mono',monospace;font-size:11.5px}
.sbsig{white-space:nowrap}
.sberrtxt{font-size:11px;margin-top:2px}
.sberr{margin:10px 28px;color:var(--bad, #d55);font-size:12.5px}
.bblazy{min-height:28px}
.bbload{margin:10px 28px;color:var(--text3);font-size:12px}
.gvcp{margin-left:4px;background:none;border:0;color:var(--text3);cursor:pointer;font-size:11px}
.gvcp:hover{color:var(--accent)}
"""
