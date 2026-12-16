"""Order lookup -- everything every store we read says about one transaction
or bundle, on one page.

Give it a full signature, a SigPrefix, a builder bundle id (64 hex) or an
API bundle_submission_id (uuid). It finds when the order was around, widens
the identity once (a transaction pulls in the bundles that carried it, a
bundle pulls in its members and the ids other systems gave it), then reads:

  chain        getTransaction per signature: slot, error, fee, tips
  builders     block_builder.bifrost_events -- every event any of our
               builders logged for any of the ids
  relay        Gattaca's relay: ingestion from connectors, every builder's
               offers that carried it (and whether that offer won), what the
               validator did with it
  our API      db_sync.inbound_transactions_enriched / _mev_bundles_enriched
               (Arnav, 2026-10-27: look up `signature`, then follow
               bundle_submission_id and gravity_blocks_bundle_id)
  our relayer  relayer.validator_packet_events / validator_bundle_events and
               the searcher egress / backrun logs

Every relayer table is sorted on created_at alone, so nothing here scans
without a window: the window comes from the chain when the order landed,
from our builders' or the relay's own record when it did not, or from the
form. API keys and searcher tokens are credentials -- only their first 8
characters are ever shown.
"""

import base64
import concurrent.futures as cf
import datetime as dt
import html
import json
import re
import urllib.request

LOOKUP_PATH = "/tech/order-lookup"

B58 = "123456789ABCDEFGHJKLMNPQRSTUVWXYZabcdefghijkmnopqrstuvwxyz"
SIG_RE = re.compile(r"^[1-9A-HJ-NP-Za-km-z]{80,90}$")
PFX_RE = re.compile(r"^[1-9A-HJ-NP-Za-km-z]{18,24}$")
HEX_RE = re.compile(r"^[0-9a-f]{64}$")
UUID_RE = re.compile(r"^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$")
# our API's bundle_submission_id is a ULID (26 chars, Crockford base32)
ULID_RE = re.compile(r"^[0-9A-HJKMNP-TV-Z]{26}$")
TIME_RE = re.compile(r"^\d{4}-\d{2}-\d{2}[ T]\d{2}:\d{2}(:\d{2}(\.\d+)?)?Z?$")

# How far back an id with no time is searched for in the stores that are
# sorted by it (bifrost_events on entity, connector_ingested_orders on
# signature, the API tables on created_at + id).
FIND_DAYS = 14
MAX_SIGS = 40          # members + carriers, after one widening
MAX_CHAIN = 12         # getTransaction calls per lookup
MAX_EVENTS = 600
MAX_FOCAL = 8          # transactions the summary is about
F = "%Y-%m-%d %H:%M:%S"
# a receipt this close after a round started is "during" that round; later
# than this the builder was between windows, and the next round is shown
IN_ROUND_MS = 250


# ------------------------------------------------------------------ ids

def b58decode(s):
    n = 0
    for ch in s:
        n = n * 58 + B58.index(ch)
    raw = n.to_bytes((n.bit_length() + 7) // 8, "big") if n else b""
    pad = len(s) - len(s.lstrip("1"))
    return b"\x00" * pad + raw


def b58encode(b):
    n = int.from_bytes(b, "big")
    out = ""
    while n:
        n, r = divmod(n, 58)
        out = B58[r] + out
    pad = len(b) - len(b.lstrip(b"\x00"))
    return "1" * pad + out


def sigprefix(sig):
    return b58encode(b58decode(sig)[:16])


def classify(q):
    q = (q or "").strip()
    if SIG_RE.match(q):
        return "signature", q
    if HEX_RE.match(q.lower()):
        return "bundle", q.lower()
    if UUID_RE.match(q.lower()):
        return "uuid", q.lower()
    if ULID_RE.match(q.upper()) and len(q) == 26:
        return "uuid", q.upper()
    if PFX_RE.match(q):
        return "prefix", q
    return "", q


def _key8(k):
    k = k or ""
    return (k[:8] + "…") if len(k) > 8 else k


def _q(s):
    return str(s).replace("\\", "").replace("'", "")


def _lst(xs):
    return ", ".join("'%s'" % _q(x) for x in sorted(xs))


def _ms_str(v):
    """recv_ts / sent_at / ts columns: integer ms (or us/ns) since epoch."""
    try:
        v = int(v)
    except (TypeError, ValueError):
        return ""
    if v <= 0:
        return ""
    while v > 10 ** 14:              # us or ns -> ms
        v //= 1000
    return dt.datetime.fromtimestamp(v / 1000, dt.UTC).strftime(F + ".%f")[:-3]


def _rows(res):
    return res[1] if isinstance(res, tuple) else res


# ------------------------------------------------------------------ chain

def _rpc(rpc_url, method, params):
    body = {"jsonrpc": "2.0", "id": 1, "method": method, "params": params}
    req = urllib.request.Request(rpc_url, data=json.dumps(body).encode(),
                                 headers={"Content-Type": "application/json",
                                          "User-Agent": "curl/8"})
    with urllib.request.urlopen(req, timeout=30) as r:
        d = json.loads(r.read())
    if d.get("error"):
        raise RuntimeError(str(d["error"].get("message", ""))[:160])
    return d.get("result")


def chain_tx(rpc_url, sig, tip_sets):
    """-> {slot, time, err, fee, jito, builder, signer} or None (not found)."""
    t = _rpc(rpc_url, "getTransaction",
             [sig, {"encoding": "json", "maxSupportedTransactionVersion": 1,
                    "commitment": "confirmed"}])
    if not t:
        return None
    meta = t.get("meta") or {}
    keys = (t.get("transaction") or {}).get("message", {}).get("accountKeys") or []
    keys = keys + (meta.get("loadedAddresses") or {}).get("writable", []) \
        + (meta.get("loadedAddresses") or {}).get("readonly", [])
    pre, post = meta.get("preBalances") or [], meta.get("postBalances") or []
    jito_set, all_tips = tip_sets
    jito = builder = 0
    for i, k in enumerate(keys):
        if k in all_tips and i < len(pre) and i < len(post):
            got = max(0, int(post[i]) - int(pre[i]))
            if k in jito_set:
                jito += got
            else:
                builder += got
    bt = t.get("blockTime")
    return {"slot": t.get("slot"),
            "time": (dt.datetime.fromtimestamp(bt, dt.UTC).strftime(F)
                     if bt else ""),
            "err": json.dumps(meta.get("err")) if meta.get("err") else "",
            "fee": int(meta.get("fee") or 0), "jito": jito,
            "builder": builder, "signer": keys[0] if keys else ""}


# ------------------------------------------------------------------ window

def _parse_time(s):
    return dt.datetime.fromisoformat(s.strip().replace("T", " ").rstrip("Z")[:26])


def find_anchor(src, kind, ident):
    """-> (datetime, how) for an id with no time given, or (None, why)."""
    ch, relay, quant, rpc = src["ch"], src["relay"], src["quant"], src["rpc"]
    if kind == "signature":
        try:
            ct = chain_tx(rpc, ident, src["tips"])
            if ct and ct["time"]:
                return _parse_time(ct["time"]), "block time on chain"
        except Exception:
            pass
        try:
            r = _rows(relay(
                "SELECT toString(min(relay_sent_at)) FROM "
                "relay.connector_ingested_orders WHERE relay_sent_at > now() - "
                f"INTERVAL {FIND_DAYS} DAY AND signature = "
                f"base58Decode('{_q(ident)}')"))
            if r and r[0][0] and not r[0][0].startswith("1970"):
                return _parse_time(r[0][0]), "the relay's ingestion record"
        except Exception:
            pass
        try:
            # a tx that never landed and never reached the relay (a bundle
            # member sent through our router) is still in our API's log
            r = _rows(quant(
                "SELECT toString(min(created_at)) FROM "
                "db_sync.inbound_transactions_enriched WHERE created_at > "
                f"now() - INTERVAL {FIND_DAYS} DAY AND signature = '{_q(ident)}'"))
            if r and r[0][0] and not r[0][0].startswith("1970"):
                return _parse_time(r[0][0]), "our API's record"
        except Exception:
            pass
        ident = sigprefix(ident)
    if kind in ("signature", "prefix", "bundle"):
        try:
            r = _rows(ch(
                "SELECT toString(min(ts)) FROM bifrost_events WHERE ts > now() "
                f"- INTERVAL {FIND_DAYS} DAY AND entity = '{_q(ident)}'"))
            if r and r[0][0] and not r[0][0].startswith("1970"):
                return _parse_time(r[0][0]), "our builders' first event"
        except Exception:
            pass
    if kind in ("uuid", "bundle"):
        col = "bundle_submission_id" if kind == "uuid" else "gravity_blocks_bundle_id"
        try:
            r = _rows(quant(
                "SELECT toString(min(created_at)) FROM "
                "db_sync.inbound_mev_bundles_enriched WHERE created_at > now() - "
                f"INTERVAL 30 DAY AND {col} = '{_q(ident)}'"))
            if r and r[0][0] and not r[0][0].startswith("1970"):
                return _parse_time(r[0][0]), "our API's record"
        except Exception:
            pass
    return None, f"nothing found in the last {FIND_DAYS} days"


# ------------------------------------------------------------------ widen

def widen(src, ids, lo, hi):
    """One round of widening: the bundles that carried each transaction and
    the members of each bundle, plus the ids our API gave them. In place."""
    ch, relay, quant = src["ch"], src["relay"], src["quant"]
    w = f"ts >= '{lo:{F}}' AND ts <= '{hi:{F}}'"
    notes = []
    why = ids["why"]
    # bundle id -> {member index: signature}, for the copy menu (LK_BM)
    members = ids.setdefault("members", {})

    def tag(x, reason):
        why.setdefault(x, reason)

    def keep(bid, sigs):
        for i, m in enumerate(sigs):
            members.setdefault(bid, {}).setdefault(i, m)
    if ids["sigs"]:
        try:
            for ent, sigs in _rows(ch(
                    "SELECT entity, any(signatures) FROM bifrost_events "
                    f"WHERE {w} AND stage = 'scheduler' AND event = 'received' "
                    f"AND entity_kind = 'bundle' AND hasAny(signatures, "
                    f"[{_lst(ids['sigs'])}]) GROUP BY entity LIMIT 50")):
                ids["bundles"].add(ent)
                tag(ent, "a bundle our builders received carrying it")
                keep(ent, _arr(sigs))
                for m in _arr(sigs):
                    ids["sigs"].add(m)
                    tag(m, f"member of bundle {ent[:10]}\u2026")
        except Exception as exc:
            notes.append(f"builder bundle search: {str(exc)[:120]}")
    if ids["bundles"]:
        try:
            for ent, sigs in _rows(ch(
                    "SELECT entity, any(signatures) FROM bifrost_events "
                    f"WHERE {w} AND stage = 'scheduler' AND event = 'received' "
                    f"AND entity IN ({_lst(ids['bundles'])}) GROUP BY entity")):
                keep(ent, _arr(sigs))
                for m in _arr(sigs):
                    ids["sigs"].add(m)
                    tag(m, f"member of bundle {ent[:10]}\u2026")
        except Exception as exc:
            notes.append(f"builder bundle members: {str(exc)[:120]}")
    seen_bundles = set(ids["bundles"])
    # the relay's offers name both, tx by tx
    rw = f"ingested_at >= '{lo:{F}}' AND ingested_at <= '{hi:{F}}'"
    conds = []
    if ids["sigs"]:
        conds.append("signature IN (" + ", ".join(
            f"base58Decode('{_q(s)}')" for s in sorted(ids["sigs"])) + ")")
    if ids["bundles"]:
        conds.append(f"bundle_id IN ({_lst(ids['bundles'])})")
    if ids["prefixes"] and not ids["sigs"]:
        conds.append("base58Encode(substring(signature, 1, 16)) IN "
                     f"({_lst(ids['prefixes'])})")
    if conds:
        try:
            for sig, bid, ix in _rows(relay(
                    "SELECT DISTINCT base58Encode(signature), ifNull(bundle_id, ''), "
                    "ifNull(bundle_tx_index, 0) "
                    f"FROM relay.mini_block_transactions_v2 WHERE {rw} AND "
                    f"({' OR '.join(conds)}) LIMIT 400")):
                ids["sigs"].add(sig)
                tag(sig, f"in relay offers, member of bundle {bid[:10]}\u2026"
                    if bid else "in relay offers")
                if bid:
                    ids["bundles"].add(bid)
                    tag(bid, "a bundle in relay offers carrying it")
                    members.setdefault(bid, {}).setdefault(int(ix or 0), sig)
        except Exception as exc:
            notes.append(f"relay offers: {str(exc)[:120]}")
    # bundles only the relay named: their members from our builders' log
    new = ids["bundles"] - seen_bundles
    if new:
        try:
            for ent, sigs in _rows(ch(
                    "SELECT entity, any(signatures) FROM bifrost_events "
                    f"WHERE {w} AND stage = 'scheduler' AND event = 'received' "
                    f"AND entity IN ({_lst(new)}) GROUP BY entity")):
                keep(ent, _arr(sigs))
                for m in _arr(sigs):
                    ids["sigs"].add(m)
                    tag(m, f"member of bundle {ent[:10]}\u2026")
        except Exception as exc:
            notes.append(f"builder bundle members: {str(exc)[:120]}")
    # our API's own ids
    aw = f"created_at >= '{lo:{F}}' AND created_at <= '{hi:{F}}'"
    try:
        cond = []
        if ids["sigs"]:
            cond.append(f"hasAny(signatures, [{_lst(ids['sigs'])}])")
        if ids["uuids"]:
            cond.append(f"bundle_submission_id IN ({_lst(ids['uuids'])})")
        if ids["bundles"]:
            cond.append(f"gravity_blocks_bundle_id IN ({_lst(ids['bundles'])})")
        if cond:
            for bsid, sigs, gb in _rows(quant(
                    "SELECT bundle_submission_id, any(signatures), "
                    "any(ifNull(toString(gravity_blocks_bundle_id), '')) FROM "
                    f"db_sync.inbound_mev_bundles_enriched WHERE {aw} AND "
                    f"({' OR '.join(cond)}) GROUP BY bundle_submission_id "
                    "LIMIT 50")):
                ids["uuids"].add(bsid)
                tag(bsid, "an API bundle carrying one of these transactions")
                keep(bsid, _arr(sigs))
                if gb:
                    keep(gb, _arr(sigs))
                for m in _arr(sigs):
                    ids["sigs"].add(m)
                    tag(m, f"member of API bundle {bsid[:8]}\u2026")
                if gb:
                    ids["gravity"].add(gb)
                    tag(gb, f"Gravity bundle id of API bundle {bsid[:8]}\u2026")
    except Exception as exc:
        notes.append(f"API bundles: {str(exc)[:120]}")
    if len(ids["sigs"]) > MAX_SIGS:
        notes.append(f"{len(ids['sigs'])} signatures found; only the first "
                     f"{MAX_SIGS} are followed")
        # the input's own transactions are never the ones cut
        ids["sigs"] = set(sorted(ids["sigs"], key=lambda s: (
            s not in focal_sigs(ids), s))[:MAX_SIGS])
    ids["prefixes"].update(sigprefix(s) for s in ids["sigs"])
    for s_ in ids["sigs"]:
        if why.get(sigprefix(s_)) == "your input":
            why[s_] = "your input"
    return notes


def focal_sigs(ids):
    """The transactions the summary is about: the input itself, the
    transactions of a SigPrefix, or the members of an input bundle -- not
    everything the widening pulled in."""
    ident, why = ids["input"], ids["why"]
    tags = {"your input", f"member of bundle {ident[:10]}…",
            f"in relay offers, member of bundle {ident[:10]}…",
            f"member of API bundle {ident[:8]}…"}
    return sorted(s for s in ids["sigs"]
                  if why.get(s) in tags or sigprefix(s) == ident)[:MAX_FOCAL]


def _arr(v):
    """A ClickHouse Array(String) as either a list or its text form."""
    if isinstance(v, list):
        return [x for x in v if x]
    v = (v or "").strip()
    if not v.startswith("["):
        return [v] if v else []
    return [x.strip().strip("'\"") for x in v[1:-1].split(",") if x.strip().strip("'\"")]


# ------------------------------------------------------------------ summary

def summary_jobs(src, focal, lo, hi):
    """The reads behind the summary, searcher and arb sections -- all about
    the focal transactions only, not every id the widening pulled in."""
    if not focal:
        return {}
    ch, relay, quant = src["ch"], src["relay"], src["quant"]
    fl = _lst(focal)
    fp = _lst({sigprefix(s) for s in focal})
    dec = ", ".join(f"base58Decode('{_q(s)}')" for s in focal)
    w_ts = f"ts >= '{lo:{F}}' AND ts <= '{hi:{F}}'"
    w_ca = f"created_at >= '{lo:{F}}' AND created_at <= '{hi:{F}}'"
    # every entity our builders received the transactions as: the tx itself
    # (its SigPrefix) and each bundle carrying it
    recv = (f"{w_ts} AND stage = 'scheduler' AND event = 'received' AND "
            f"(entity IN ({fp}) OR (entity_kind = 'bundle' AND "
            f"hasAny(signatures, [{fl}])))")
    ents = f"(SELECT groupUniqArray(entity) FROM bifrost_events WHERE {recv})"
    rs_lo = (lo - dt.timedelta(minutes=2)).strftime(F)
    rs_hi = (hi + dt.timedelta(minutes=2)).strftime(F)
    rounds = ("SELECT ts, instance_id, nums, attrs FROM bifrost_events WHERE "
              f"ts >= '{rs_lo}' AND ts <= '{rs_hi}' AND stage = 'scheduler' "
              "AND event = 'round_started'")
    jobs = {}
    # each receipt with the round that was running then (p) and the next
    # one to start (n): the leader slot and identity it was received for
    jobs["s_recv"] = lambda: _rows(ch(
        "SELECT toString(r.ts), r.instance_id, r.entity_kind, r.entity, "
        "r.attrs['source'], r.attrs['route'], r.nums['wait_us'], "
        "toString(p.ts), p.nums['slot'], p.nums['index'], p.attrs['identity'], "
        "toString(n.ts), n.nums['slot'], n.nums['index'], n.attrs['identity'] "
        "FROM (SELECT ts, instance_id, entity_kind, entity, attrs, nums FROM "
        f"bifrost_events WHERE {recv}) r ASOF LEFT JOIN ({rounds}) p ON "
        "r.instance_id = p.instance_id AND r.ts >= p.ts ASOF LEFT JOIN "
        f"({rounds}) n ON r.instance_id = n.instance_id AND r.ts <= n.ts "
        "ORDER BY r.ts LIMIT 1 BY r.instance_id, r.entity LIMIT 600"))
    jobs["s_events"] = lambda: _rows(ch(
        "SELECT instance_id, entity, toString(ts), stage, event, reason, "
        "attrs['result'], attrs['error'] FROM bifrost_events WHERE "
        f"{w_ts} AND has({ents}, entity) AND event != 'received' "
        "ORDER BY ts LIMIT 3000"))
    jobs["s_ours"] = lambda: _rows(ch(
        "SELECT instance_id, kind, slot, index_in_slot, max(won_by_us), "
        "toString(min(ts)), arrayDistinct(arrayFlatten(groupArray("
        f"arrayFilter(b -> has({ents}, b), order_bundle_ids)))), "
        f"max(hasAny(order_tx_prefixes, [{fp}])) FROM bifrost_miniblocks "
        f"WHERE {w_ts} AND (hasAny(order_bundle_ids, {ents}) OR "
        f"hasAny(order_tx_prefixes, [{fp}])) GROUP BY 1, 2, 3, 4 "
        "ORDER BY 3, 4 LIMIT 500"))

    def _relay():
        offers = _rows(relay(
            "SELECT builder_id, slot, index_in_slot, connector_identity, "
            "ifNull(bundle_id, ''), groupUniqArray(toString(mini_block_uuid)), "
            "toString(min(ingested_at)) FROM relay.mini_block_transactions_v2 WHERE ingested_at >= "
            f"'{lo:{F}}' AND ingested_at <= '{hi:{F}}' AND signature IN "
            f"({dec}) GROUP BY 1, 2, 3, 4, 5 ORDER BY 2, 3, 1 LIMIT 600"))
        slots = {int(r[1]) for r in offers}
        winners = []
        if slots:
            # who won every round of those slots, carrying it or not
            winners = _rows(relay(
                "SELECT slot, index_in_slot, builder_id, "
                "toString(mini_block_uuid), connector_identity, protocol_fees, "
                "jito_tips, builder_payment FROM relay.mini_block_events_v2 "
                f"WHERE timestamp >= '{lo:{F}}' AND timestamp <= '{hi:{F}}' "
                "AND event = 'submitted' AND slot IN ("
                + ", ".join(str(x) for x in sorted(slots)) + ") AND "
                "mini_block_uuid IN (SELECT mini_block_uuid FROM "
                f"relay.mini_block_events_v2 WHERE timestamp >= '{lo:{F}}' "
                f"AND timestamp <= '{hi:{F}}' AND event = 'round_chosen') "
                "LIMIT 1 BY mini_block_uuid"))
        bids = {r[4] for r in offers if r[4]}
        members = []
        if bids:
            # every member of those bundles, not only the focal one
            members = _rows(relay(
                "SELECT bundle_id, bundle_tx_index, base58Encode(signature) "
                "FROM relay.mini_block_transactions_v2 WHERE ingested_at >= "
                f"'{lo:{F}}' AND ingested_at <= '{hi:{F}}' AND bundle_id IN "
                f"({_lst(bids)}) GROUP BY 1, 2, 3 ORDER BY 1, 2 LIMIT 2000"))
        return offers, winners, members
    jobs["s_relay"] = _relay
    # every submission of it to our API, with the searcher behind the key
    # and, for a bundle, its size, tip, dropping indices and targets
    jobs["s_api"] = lambda: _rows(quant(
        "WITH (SELECT max(snapshot_ts) FROM db_sync.api_keys_snapshot) AS kt, "
        "(SELECT max(snapshot_ts) FROM db_sync.users_snapshot) AS ut "
        "SELECT toString(t.received_at), t.signature, t.transaction_type, "
        "ifNull(u.name, ''), ifNull(k.name, ''), ifNull(t.api_key, ''), "
        "t.bundle_submission_id, ifNull(t.tip, 0), t.status, "
        "ifNull(toString(t.slot_landed), ''), ifNull(a.n, 0), ifNull(a.tips, 0), "
        "ifNull(b.num_transactions, 0), indexOf(b.signatures, t.signature), "
        "b.dropping_indices, b.target_accounts, "
        "ifNull(toString(b.target_slot), ''), "
        "ifNull(toString(b.total_wire_tip_lamports), ''), "
        "ifNull(toString(b.bundle_landing_status), ''), "
        "ifNull(toString(t.gravity_blocks_landing_status), ''), "
        "ifNull(toString(t.gravity_blocks_bundle_id), '') "
        "FROM (SELECT * FROM db_sync.inbound_transactions_enriched WHERE "
        f"{w_ca} AND signature IN ({fl}) ORDER BY updated_at DESC LIMIT 1 BY "
        "id) t LEFT JOIN (SELECT key_value, name, user_id FROM "
        "db_sync.api_keys_snapshot WHERE snapshot_ts = kt) k ON k.key_value "
        "= t.api_key LEFT JOIN (SELECT id, name FROM db_sync.users_snapshot "
        "WHERE snapshot_ts = ut) u ON u.id = k.user_id LEFT JOIN (SELECT "
        "bundle_submission_id, uniqExact(signature) n, sum(t2) tips FROM "
        "(SELECT bundle_submission_id, signature, any(ifNull(tip, 0)) t2 FROM "
        f"db_sync.inbound_transactions_enriched WHERE {w_ca} AND "
        "bundle_submission_id IN (SELECT bundle_submission_id FROM "
        f"db_sync.inbound_transactions_enriched WHERE {w_ca} AND signature "
        f"IN ({fl})) GROUP BY 1, 2) GROUP BY 1) a ON a.bundle_submission_id "
        "= t.bundle_submission_id LEFT JOIN (SELECT * FROM "
        f"db_sync.inbound_mev_bundles_enriched WHERE {w_ca} AND "
        f"hasAny(signatures, [{fl}]) ORDER BY updated_at DESC LIMIT 1 BY "
        "bundle_submission_id) b ON b.bundle_submission_id = "
        "t.bundle_submission_id ORDER BY t.received_at LIMIT 300"))

    def _arbs():
        arbs = _rows(quant(
            "SELECT arb_sig, slot, position_in_block, signer, economic_actor, "
            "profit_lamports, profit_mint, ifNull(profit_decimals, 9), "
            "dex_route, leg_count, source_sig, source_slot, match_arm, "
            "is_strong, toString(block_time) FROM "
            "backrun_intel.all_circular_arbs WHERE block_time >= "
            f"'{lo:{F}}' AND block_time <= '{hi:{F}}' AND (source_sig IN "
            f"({fl}) OR arb_sig IN ({fl})) ORDER BY parser_version DESC "
            "LIMIT 1 BY arb_sig, source_sig LIMIT 300"))
        # ours: every backrun our searchers landed on it, circular or not
        mine = _rows(quant(
            "SELECT backrun_signature, source_signature, "
            "ifNull(toString(delivery_searcher_token), ''), backrun_position "
            "FROM backrun_intel.backrun_source FINAL WHERE source_signature "
            f"IN ({fl}) OR backrun_signature IN ({fl}) LIMIT 100"))
        sigs = {r[0] for r in arbs} | {r[0] for r in mine}
        found = {}
        if sigs:
            found = {r[0]: r[1:] for r in _rows(quant(
                "SELECT signature, searcher_name, slot, "
                "revenue_share_amount_lamports, revenue_share_token FROM "
                "backrun_intel.backrun_discovery FINAL WHERE signature IN "
                f"({_lst(sigs)})"))}
        return arbs, mine, found
    jobs["s_arbs"] = _arbs
    return jobs


# ------------------------------------------------------------------ gather

def gather(src, kind, ident, lo, hi):
    """Every section, read in parallel. -> {name: (cols, rows) or error str}"""
    ids = {"sigs": set(), "prefixes": set(), "bundles": set(),
           "uuids": set(), "gravity": set(), "why": {ident: "your input"},
           "input": ident}
    {"signature": ids["sigs"], "prefix": ids["prefixes"],
     "bundle": ids["bundles"], "uuid": ids["uuids"]}[kind].add(ident)
    notes = widen(src, ids, lo, hi)
    ids["bundles"] |= ids["gravity"]
    ch, relay, quant, relayer = src["ch"], src["relay"], src["quant"], src["relayer"]
    w_ts = f"ts >= '{lo:{F}}' AND ts <= '{hi:{F}}'"
    w_ca = f"created_at >= '{lo:{F}}' AND created_at <= '{hi:{F}}'"
    w_ing = f"ingested_at >= '{lo:{F}}' AND ingested_at <= '{hi:{F}}'"
    sigs, pfx, bun, uu = ids["sigs"], ids["prefixes"], ids["bundles"], ids["uuids"]
    dec = ", ".join(f"base58Decode('{_q(s)}')" for s in sorted(sigs))
    focal = focal_sigs(ids)
    ids["focal"] = focal
    jobs = summary_jobs(src, focal, lo, hi)

    if sigs:
        def _chain():
            out = []
            for s in sorted(sigs, key=lambda x: (x not in focal, x))[:MAX_CHAIN]:
                try:
                    c = chain_tx(src["rpc"], s, src["tips"])
                except Exception as exc:
                    c = {"err": f"lookup failed: {str(exc)[:80]}"}
                out.append((s, sigprefix(s), c))
            return out
        jobs["chain"] = _chain
    ents = pfx | bun
    if ents:
        jobs["builders"] = lambda: _rows(ch(
            "SELECT toString(ts), instance_id, stage, event, reason, "
            "entity_kind, entity, toJSONString(attrs), toJSONString(nums) "
            f"FROM bifrost_events WHERE {w_ts} AND entity IN ({_lst(ents)}) "
            f"ORDER BY ts LIMIT {MAX_EVENTS}"))
    if sigs:
        jobs["ingested"] = lambda: _rows(relay(
            "SELECT toString(relay_sent_at), instance_id, connector_identity, "
            "source_uri, order_type, ifNull(bundle_id, ''), bundle_tx_index, "
            "base58Encode(signature) FROM relay.connector_ingested_orders "
            f"WHERE relay_sent_at >= '{lo:{F}}' AND relay_sent_at <= "
            f"'{hi:{F}}' AND signature IN ({dec}) ORDER BY relay_sent_at "
            "LIMIT 300"))
        jobs["executed"] = lambda: _rows(relay(
            "SELECT toString(relay_received_at), instance_id, "
            "connector_identity, slot, toString(mini_block_uuid), order_type, "
            "ifNull(bundle_id, ''), execution_slot, not_included_reason, "
            "base58Encode(signature) FROM relay.connector_execution_results "
            f"WHERE relay_received_at >= '{lo:{F}}' AND relay_received_at <= "
            f"'{hi:{F}}' AND signature IN ({dec}) ORDER BY relay_received_at "
            "LIMIT 300"))
    if sigs or bun:
        cond = []
        if sigs:
            cond.append(f"signature IN ({dec})")
        if bun:
            cond.append(f"bundle_id IN ({_lst(bun)})")

        def _offers(cond=list(cond)):
            rows = _rows(relay(
                "SELECT builder_id, slot, index_in_slot, "
                "uniqExact(mini_block_uuid), toString(min(ingested_at)), "
                "toString(max(ingested_at)), any(ifNull(bundle_id, '')), "
                "min(order_index), groupUniqArray(toString(mini_block_uuid)) "
                f"FROM relay.mini_block_transactions_v2 WHERE {w_ing} AND "
                f"({' OR '.join(cond)}) GROUP BY builder_id, slot, "
                "index_in_slot ORDER BY slot, index_in_slot, builder_id "
                "LIMIT 200"))
            uuids = {u for r in rows for u in _arr(r[8])}
            won, val = set(), {}
            if uuids:
                # what each offer declared (protocol fees, Jito tips, builder
                # payment) and whether it was chosen -- "what did Titan value
                # the round at with this order in it"
                for u, ev, fees, jito, pay, rsn in _rows(relay(
                        "SELECT toString(mini_block_uuid), event, protocol_fees, "
                        "jito_tips, builder_payment, reason FROM "
                        "relay.mini_block_events_v2 WHERE timestamp >= "
                        f"'{lo:{F}}' AND timestamp <= '{hi:{F}}' AND event IN "
                        "('round_chosen', 'submitted') AND "
                        f"toString(mini_block_uuid) IN ({_lst(list(uuids)[:600])})")):
                    if ev == "round_chosen":
                        won.add(u)
                    else:
                        val[u] = (int(fees or 0), int(jito or 0), int(pay or 0),
                                  rsn or "")
            out = []
            for r in rows:
                us = _arr(r[8])
                best = max((val[u] for u in us if u in val),
                           key=lambda v: v[0] + v[1] + v[2], default=None)
                out.append(list(r[:8]) + [[u for u in us if u in won], best])
            return out
        jobs["offers"] = _offers
    if sigs or uu:
        cond = []
        if sigs:
            cond.append(f"signature IN ({_lst(sigs)})")
        if uu:
            cond.append(f"bundle_submission_id IN ({_lst(uu)})")
        jobs["api_txs"] = lambda cond=list(cond): _rows(quant(
            "SELECT signature, transaction_type, ifNull(toString(api_key), ''), "
            "ifNull(toString(bundle_submission_id), ''), toString(created_at), "
            "ifNull(toString(slot_received), ''), status, "
            "ifNull(toString(slot_landed), ''), ifNull(toString(leader), ''), "
            "ifNull(toString(source_ip), ''), "
            "ifNull(toString(gravity_blocks_landing_status), ''), "
            "ifNull(toString(gravity_blocks_slot_landed), ''), "
            "ifNull(toString(gravity_blocks_egress_tip), ''), "
            "ifNull(toString(gravity_blocks_egress_tip_signature), ''), "
            "ifNull(toString(gravity_blocks_bundle_id), ''), "
            "ifNull(toString(jito_landing_status), ''), "
            "ifNull(toString(harmonic_landing_status), ''), "
            "ifNull(toString(bifrost_landing_status), ''), "
            "ifNull(toString(rakurai_landing_status), '') "
            f"FROM db_sync.inbound_transactions_enriched WHERE {w_ca} AND "
            f"({' OR '.join(cond)}) ORDER BY updated_at DESC LIMIT 1 BY id "
            "LIMIT 100"))
    if sigs or uu or bun:
        cond = []
        if sigs:
            cond.append(f"hasAny(signatures, [{_lst(sigs)}])")
        if uu:
            cond.append(f"bundle_submission_id IN ({_lst(uu)})")
        if bun:
            cond.append(f"gravity_blocks_bundle_id IN ({_lst(bun)})")
        jobs["api_bundles"] = lambda cond=list(cond): _rows(quant(
            "SELECT bundle_submission_id, ifNull(toString(api_key), ''), "
            "toString(created_at), mev_variant, num_transactions, "
            "ifNull(toString(target_slot), ''), "
            "ifNull(toString(target_bundle_id), ''), "
            "ifNull(toString(total_wire_tip_lamports), ''), "
            "ifNull(toString(provider_direct_tip_lamports), ''), "
            "ifNull(toString(estimated_revenue_amount), ''), "
            "ifNull(toString(tip_wallet), ''), tip_wallet_type, "
            "bundle_landing_status, ifNull(toString(slot_landed), ''), "
            "ifNull(toString(gravity_blocks_landing_status), ''), "
            "ifNull(toString(gravity_blocks_slot_landed), ''), "
            "ifNull(toString(gravity_blocks_bundle_id), ''), "
            "ifNull(toString(source_ip), ''), arrayStringConcat(signatures, ' ') "
            f"FROM db_sync.inbound_mev_bundles_enriched WHERE {w_ca} AND "
            f"({' OR '.join(cond)}) ORDER BY updated_at DESC LIMIT 1 BY "
            "bundle_submission_id LIMIT 100"))
    if relayer is not None and sigs:
        jobs["packets"] = lambda: _rows(relayer(
            "SELECT signature, ifNull(toString(recv_ts), ''), "
            "ifNull(toString(recv_path), ''), relay_location, "
            "ifNull(toString(instance_id), ''), "
            "ifNull(toString(validator_pubkey), ''), "
            "ifNull(toString(approx_slot), ''), ifNull(from_addr, ''), "
            "ifNull(toString(from_ts), ''), ifNull(toString(source_ip), '') "
            f"FROM validator_packet_events WHERE {w_ca} AND signature IN "
            f"({_lst(sigs)}) ORDER BY recv_ts LIMIT 300"))
        jobs["searcher_tx"] = lambda: _rows(relayer(
            "SELECT ifNull(toString(searcher_token), ''), relay_location, "
            "ifNull(toString(sent_at), ''), ifNull(toString(relay_latency_us), ''), "
            "ifNull(toString(instance_id), ''), arrayStringConcat(signatures, ' ') "
            f"FROM searcher_egress_events WHERE {w_ca} AND hasAny(signatures, "
            f"[{_lst(sigs)}]) ORDER BY sent_at LIMIT 300"))
        jobs["backruns"] = lambda: _rows(relayer(
            "SELECT ifNull(toString(searcher_token), ''), relay_location, "
            "ifNull(toString(searcher_ip), ''), source_signature, "
            "backrun_signature, toString(ts), ifNull(toString(instance_id), '') "
            f"FROM searcher_backrun_events WHERE {w_ca} AND (source_signature "
            f"IN ({_lst(sigs)}) OR backrun_signature IN ({_lst(sigs)})) "
            "ORDER BY ts LIMIT 300"))
    if relayer is not None and (sigs or bun or uu):
        cond = []
        if sigs:
            cond.append(f"hasAny(signatures, [{_lst(sigs)}])")
        if bun or uu:
            cond.append(f"bundle_uuid IN ({_lst(bun | uu)})")
        jobs["val_bundles"] = lambda cond=list(cond): _rows(relayer(
            "SELECT bundle_uuid, ifNull(toString(recv_ts), ''), "
            "ifNull(toString(recv_path), ''), relay_location, "
            "ifNull(toString(instance_id), ''), "
            "ifNull(toString(validator_pubkey), ''), num_transactions, "
            "ifNull(toString(approx_slot), ''), arrayStringConcat(signatures, ' ') "
            f"FROM validator_bundle_events WHERE {w_ca} AND "
            f"({' OR '.join(cond)}) ORDER BY recv_ts LIMIT 300"))
    if relayer is not None and (bun or uu):
        jobs["searcher_bundles"] = lambda: _rows(relayer(
            "SELECT ifNull(toString(searcher_token), ''), relay_location, "
            "ifNull(toString(sent_at), ''), ifNull(toString(relay_latency_us), ''), "
            "ifNull(toString(instance_id), ''), arrayStringConcat(bundle_uuids, ' ') "
            f"FROM searcher_bundle_egress_events WHERE {w_ca} AND "
            f"hasAny(bundle_uuids, [{_lst(bun | uu)}]) ORDER BY sent_at "
            "LIMIT 300"))

    if sigs:
        jobs["bk_landed"] = lambda: _rows(quant(
            "SELECT signature, searcher_name, searcher_signer, slot, "
            "toString(block_time), revenue_share_wallet, "
            "revenue_share_amount_lamports, revenue_share_token, "
            "is_circular_arb, arrayStringConcat(programs_involved, ' '), "
            "bloom_fee_lamports FROM backrun_intel.backrun_discovery FINAL "
            f"WHERE signature IN ({_lst(sigs)}) LIMIT 50"))
        jobs["bk_source"] = lambda: _rows(quant(
            "SELECT backrun_signature, source_signature, source_provider, "
            "source_slug, attribution_tier, source_slot, source_position, "
            "backrun_position, source_api_key, delivery_searcher_token, "
            "delivery_relay_location, swap_size_lamports FROM "
            "backrun_intel.backrun_source FINAL WHERE backrun_signature IN "
            f"({_lst(sigs)}) OR source_signature IN ({_lst(sigs)}) "
            "ORDER BY parser_version DESC LIMIT 1 BY backrun_signature, "
            "source_signature LIMIT 100"))
        jobs["bk_external"] = lambda: _rows(quant(
            "SELECT arb_sig, source_sig, source_slot, toString(block_time), "
            "source_provider, source_slug, toString(attribution_tier), "
            "slot_leader, toString(match_arm), is_strong FROM "
            "backrun_intel.external_backrun_source WHERE block_time >= "
            f"'{lo:{F}}' AND block_time <= '{hi:{F}}' AND (arb_sig IN "
            f"({_lst(sigs)}) OR source_sig IN ({_lst(sigs)})) ORDER BY "
            "parser_version DESC LIMIT 1 BY arb_sig, source_sig LIMIT 100"))
        # the raw API request: the only place an unlanded bundle's bytes
        # (rev-share instructions, CU limits) survive. 6.3e9 rows, sorted
        # on created_at -- the window is what keeps this cheap.
        jobs["requests"] = lambda: _rows(quant(
            "SELECT toString(created_at), location, ifNull(toString(api_key), ''), "
            "ifNull(toString(user_ip), ''), ifNull(toString(method), ''), "
            "ifNull(toString(path), ''), status_code, response_error, "
            "ifNull(toString(latency), ''), ifNull(signature, ''), "
            "substring(ifNull(request, ''), 1, 20000), "
            "substring(ifNull(json_response, ''), 1, 2000) FROM "
            f"db_sync.request_log_record_backup WHERE {w_ca} AND signature "
            f"IN ({_lst(sigs)}) ORDER BY created_at LIMIT 50"))
    # searcher tokens -> names, for every relayer/backrun table below
    def _names():
        return {t: n for n, t in _rows(quant(
            "SELECT searcher_name, searcher_token FROM "
            "backrun_intel.searcher_tokens FINAL"))}
    jobs["searchers"] = _names

    out = {}
    with cf.ThreadPoolExecutor(max_workers=8) as pool:
        futs = {pool.submit(fn): name for name, fn in jobs.items()}
        for f in cf.as_completed(futs):
            try:
                out[futs[f]] = f.result()
            except Exception as exc:
                out[futs[f]] = f"could not be read: {str(exc)[:200]}"
    out["s_bidders"] = _bidders(src, focal, out, lo, hi)
    try:
        out["s_members"] = _member_events(src, out, lo, hi)
    except Exception as exc:
        out["s_members"] = f"could not be read: {str(exc)[:200]}"
    try:
        out["s_first"] = _our_first_offers(src, out, lo, hi)
    except Exception:
        out["s_first"] = {}
    return ids, notes, out


def _our_first_offers(src, out, lo, hi):
    """bundle id -> (ts, instance, slot, round, relay receipt) of the first
    offer of ours that carried it, from our builders' own record
    (bifrost_miniblocks, 'selected'): our clock. The relay's receipt of
    that same offer (by uuid) rides along, because the two clocks can sit
    hundreds of ms apart (FRA_1 -509 ms on 10-26)."""
    rel = out.get("s_relay")
    if not isinstance(rel, tuple):
        return {}
    bids = sorted({r[4] for r in rel[0] if r[4]})[:300]
    if not bids:
        return {}
    rows = _rows(src["ch"](
        "SELECT b, instance_id, slot, index_in_slot, toString(min(ts)) t, "
        "toString(argMin(uuid, ts)) "
        "FROM bifrost_miniblocks ARRAY JOIN order_bundle_ids AS b WHERE "
        f"ts >= '{lo:{F}}' AND ts <= '{hi:{F}}' AND kind = 'selected' AND "
        f"hasAny(order_bundle_ids, [{_lst(bids)}]) AND has([{_lst(bids)}], b) "
        "GROUP BY 1, 2, 3, 4 ORDER BY t LIMIT 1 BY b"))
    got = {}
    uuids = sorted({r[5] for r in rows if r[5]})
    if uuids:
        try:
            got = dict(_rows(src["relay"](
                "SELECT toString(mini_block_uuid), toString(min(ingested_at)) "
                "FROM relay.mini_block_transactions_v2 WHERE ingested_at >= "
                f"'{lo:{F}}' AND ingested_at <= '{hi:{F}}' AND "
                f"mini_block_uuid IN ({_lst(uuids)}) GROUP BY 1")))
        except Exception:
            got = None              # unknown, not "absent at the relay"
    return {r[0]: (r[4], r[1], r[2], r[3],
                   got.get(r[5]) if got is not None else "") for r in rows}


def _member_events(src, out, lo, hi):
    """For every member of every bundle the relay saw offered with the
    focal transactions: each time our bidding builders received it (alone,
    entity = its SigPrefix, or inside any bundle), and every scheduler event
    on those entities after. -> (receipts, events) or None."""
    rel = out.get("s_relay")
    if not isinstance(rel, tuple) or not rel[2]:
        return None
    sigs = sorted({r[2] for r in rel[2]})[:200]
    bid = out.get("s_bidders")
    insts = sorted(set().union(*bid.values())) if bid else []
    regs = sorted(_offer_regions(rel))
    only = (f" AND instance_id IN ({_lst(insts)})" if insts else
            # no round record: our builders in the regions that offered
            " AND (" + " OR ".join(f"has(splitByChar('_', instance_id), '{g}')"
                                   for g in regs) + ")" if regs else "")
    w = f"ts >= '{lo:{F}}' AND ts <= '{hi:{F}}'"
    recv = _rows(src["ch"](
        "SELECT toString(ts), instance_id, entity_kind, entity, "
        f"arrayFilter(x -> has([{_lst(sigs)}], x), signatures), "
        "attrs['source'], nums['wait_us'] FROM bifrost_events WHERE "
        f"{w}{only} AND stage = 'scheduler' AND event = 'received' AND "
        f"(entity IN ({_lst({sigprefix(x) for x in sigs})}) OR "
        f"(entity_kind = 'bundle' AND hasAny(signatures, [{_lst(sigs)}]))) "
        "ORDER BY ts LIMIT 1 BY instance_id, entity LIMIT 4000"))
    ents = {r[3] for r in recv}
    events = []
    if ents:
        events = _rows(src["ch"](
            "SELECT instance_id, entity, toString(ts), stage, event, reason, "
            "toJSONString(mapFilter((k, v) -> k != 'sigs', attrs)), "
            f"toJSONString(nums) FROM bifrost_events WHERE {w}{only} AND "
            f"entity IN ({_lst(ents)}) AND event != 'received' ORDER BY ts "
            "LIMIT 8000"))
    return recv, events


def _region(name):
    """FRA / AMS / JP from a builder name (ours or Titan's), else None."""
    parts = (name or "").upper().split("_")
    for tok, reg in (("FRA", "FRA"), ("AMS", "AMS"), ("JP", "JP"), ("TYO", "JP")):
        if tok in parts:
            return reg
    return None


def _offer_regions(rel):
    """The regions whose builders (anyone's) offered the focal orders."""
    if not isinstance(rel, tuple):
        return set()
    return {g for g in (_region(r[0]) for r in rel[0]) if g}


def _bidding(data, insts):
    """Which of `insts` belong on the page: our builders that ran rounds
    for the focal slots, else (no round record) ours in the regions where
    the offers were made, else all of them."""
    bid = data.get("s_bidders")
    if bid:
        return set().union(*bid.values())
    regs = _offer_regions(data.get("s_relay"))
    if regs:
        return {i for i in insts if _region(i) in regs}
    return set(insts)


def _bidders(src, focal, out, lo, hi):
    """slot -> our builders that ran rounds for it, for the slots the
    focal transactions landed or were offered in. A builder in another
    region receives the same searcher flow but never bids for that leader;
    the summary leaves it out. None when there is no slot to go by."""
    slots = set()
    chn = out.get("chain")
    for s, _p, c in (chn if isinstance(chn, list) else []):
        if s in focal and c and c.get("slot"):
            slots.add(int(c["slot"]))
    rel = out.get("s_relay")
    if isinstance(rel, tuple):
        slots |= {int(r[1]) for r in rel[0]}
    if not slots:
        return None
    try:
        got = {}
        for inst, slot in _rows(src["ch"](
                "SELECT DISTINCT instance_id, nums['slot'] FROM bifrost_events "
                f"WHERE ts >= '{lo:{F}}' AND ts <= '{hi:{F}}' AND stage = "
                "'scheduler' AND event = 'round_started' AND nums['slot'] IN ("
                + ", ".join(str(x) for x in sorted(slots)) + ")")):
            got.setdefault(int(slot), set()).add(inst)
        return got
    except Exception:
        return None


# ------------------------------------------------------------------ render

def _tcv(copy_val, ts, a=0, b=23):
    """A timestamp shown as ts[a:b] that copies as the full
    'YYYY-MM-DD HH:MM:SS.mmm' (to the ms), whatever slice is displayed."""
    ts = "" if ts is None else str(ts).replace("T", " ").rstrip("Z")
    if not ts:
        return ""
    return copy_val(ts[:23], ts[a:b])


def _cv(copy_val, v, short=None):
    v = "" if v is None else str(v)
    if not v:
        return '<span class="dim">&mdash;</span>'
    if short and len(v) > short:
        return copy_val(v, v[:short] + "…")
    return copy_val(v)


def _table(cols, rows, empty):
    if isinstance(rows, str):
        return f'<div class="herr lkerr">{html.escape(rows)}</div>'
    if not rows:
        return f'<div class="dim lknone">{empty}</div>'
    head = "".join(f"<th>{html.escape(c)}</th>" for c in cols)
    body = "".join("<tr>" + "".join(f"<td>{c}</td>" for c in r) + "</tr>"
                   for r in rows)
    # thead/tbody: DataTables (LK_DT) needs them to sort and filter
    return (f'<div class="lkwrap"><table class="otab lktab"><thead><tr>{head}'
            f"</tr></thead><tbody>{body}</tbody></table></div>")


def _sec(title, sub, inner, n=None, cap=None):
    cnt = "" if n is None else f' <span class="dim">({n:,})</span>'
    if n is not None and cap and n >= cap:
        cnt = (f' <span class="aqcap">(first {n:,} only &mdash; the query '
               "stops there; narrow the window to see the rest)</span>")
    return (f'<details class="lksec" open><summary><b>{title}</b>{cnt} '
            f'<span class="dim">{sub}</span></summary>{inner}</details>')


# the LIMIT on each section's query; a table that reaches it was cut
CAPS = {"builders": MAX_EVENTS, "offers": 200, "ingested": 300,
        "executed": 300, "api_txs": 100, "api_bundles": 100, "packets": 300,
        "val_bundles": 300, "searcher_tx": 300, "searcher_bundles": 300,
        "backruns": 300, "bk_landed": 50, "bk_source": 100, "bk_external": 100,
        "requests": 50}


def _count(v):
    return len(v) if isinstance(v, list) else None


def render(kind, ident, lo, hi, how, ids, notes, data, copy_val, names=None):
    names = names or {}
    snames = data.get("searchers") if isinstance(data.get("searchers"), dict) else {}
    e = html.escape
    out = []
    kinds = {"signature": "transaction", "prefix": "transaction (SigPrefix)",
             "bundle": "builder bundle id", "uuid": "API bundle_submission_id"}
    out.append(
        f'<div class="aqhead">{e(kinds.get(kind, kind))} '
        f'<span class="m">{copy_val(ident)}</span> &middot; window '
        f'<b>{lo:%Y-%m-%d %H:%M:%S}</b> &rarr; <b>{hi:%H:%M:%S}</b> UTC '
        f'<span class="dim">({e(how)})</span><br><span class="dim">'
        f'followed {len(ids["sigs"])} signature(s), {len(ids["bundles"])} '
        f'bundle id(s), {len(ids["uuids"])} API bundle id(s)</span></div>')
    for n in notes:
        out.append(f'<div class="aqcap lknote">{e(n)}</div>')
    # filled by LK_DT: one production builder across every table
    out.append('<div id="lkglobal" class="lkglobal"></div>')
    out.append(render_summary(ids, data, copy_val, names) + LK_JS)
    out.append(render_searchers(ids, data, copy_val))
    out.append(render_arbs(ids, data, copy_val, snames))
    out.append('<div class="lkhead">Details &mdash; every store, as read '
               '<span class="dim">(click a section to open it)</span></div>')
    top = len(out)
    if ids["sigs"] or ids["bundles"] or ids["uuids"]:
        why = ids.get("why") or {}

        def found(x):
            r = why.get(x, "")
            return ('<b class="land y">your input</b>' if r == "your input"
                    else e(r or "found"))
        items = ([("transaction", s, _cv(copy_val, s), _cv(copy_val, sigprefix(s)))
                  for s in ids["sigs"]]
                 + [("bundle", b, _cv(copy_val, b, 16), "") for b in ids["bundles"]]
                 + [("API bundle", u, _cv(copy_val, u), "") for u in ids["uuids"]])
        items.sort(key=lambda t: (why.get(t[1]) != "your input", t[0], t[1]))
        idrows = [[k, c, p, found(x)] for k, x, c, p in items]
        pulled = sum(1 for _k, x, _c, _p in items if why.get(x) != "your input")
        out.append(_sec("ids", "your input first; every other id was pulled "
                        "in by one widening step, and says how. A shared "
                        "source tx pulls in every bundle that carried it, "
                        "i.e. the competing backruns",
                        _table(["kind", "id", "SigPrefix", "how it was found"],
                               idrows, ""), len(idrows)))
        if pulled > 10:
            out.append(f'<div class="aqcap lknote">{pulled} ids were pulled in '
                       "beyond your input, so the tables below cover all of "
                       "them, not just yours.</div>")

    # chain
    ch = data.get("chain")
    if ch is not None:
        rows = []
        for s, p, c in (ch if isinstance(ch, list) else []):
            if not c:
                rows.append([_cv(copy_val, s, 16), _cv(copy_val, p),
                             '<span class="dim">not on chain</span>'] + [""] * 6)
                continue
            if "slot" not in c:
                rows.append([_cv(copy_val, s, 16), _cv(copy_val, p),
                             f'<span class="aqcap">{e(c.get("err", ""))}</span>']
                            + [""] * 6)
                continue
            rows.append([_cv(copy_val, s, 16), _cv(copy_val, p),
                         _cv(copy_val, c["slot"]), e(c["time"]),
                         (f'<span class="redn">{e(c["err"])}</span>' if c["err"]
                          else '<span class="land y">ok</span>'),
                         f'{c["fee"]:,}', f'{c["jito"]:,}', f'{c["builder"]:,}',
                         _cv(copy_val, c["signer"], 10)])
        out.append(_sec("chain", "getTransaction, per signature (tips = "
                        "positive deltas on the Jito / Titan / Bifrost tip "
                        "accounts)", _table(
            ["signature", "SigPrefix", "slot", "block time", "result", "fee",
             "jito tip", "builder tip", "fee payer"], rows, "")
            if isinstance(ch, list) else _table([], ch, ""), _count(ch)))

    # builders
    b = data.get("builders")
    if b is not None:
        rows = [] if isinstance(b, str) else [
            [_tcv(copy_val, r[0]), e(r[1]), e(r[2]), f"<b>{e(r[3])}</b>", e(r[4] or ""),
             e(r[5]), _cv(copy_val, r[6], 16),
             f'<span class="lkjs" title="{e(r[7])}">{e(r[7][:90])}</span>',
             f'<span class="lkjs" title="{e(r[8])}">{e(r[8][:90])}</span>']
            for r in b]
        out.append(_sec("our builders", "bifrost_events for every id above, in "
                        "time order; each builder's own clock",
                        _table(["ts", "builder", "stage", "event", "reason",
                                "kind", "entity", "attrs", "nums"],
                               b if isinstance(b, str) else rows,
                               "none of our builders logged any of these ids"),
                        _count(b), CAPS["builders"]))

    # relay
    o = data.get("offers")
    if o is not None:
        rows = [] if isinstance(o, str) else [
            [_cv(copy_val, r[1]), e(str(r[2])), e(r[0]),
             f"{int(r[3]):,}", _tcv(copy_val, r[4], 11), _tcv(copy_val, r[5], 11),
             _cv(copy_val, r[6], 12), e(str(r[7])),
             ('<b class="land y">won</b> ' + " ".join(
                 _cv(copy_val, u, 8) for u in r[8]) if r[8] else
              '<span class="dim">no</span>'),
             _val(r[9])]
            for r in o]
        out.append(_sec("relay &middot; offers that carried it",
                        "mini_block_transactions_v2, every builder, grouped per "
                        "round; won = one of those offers was chosen",
                        _table(["slot", "round", "builder", "offers", "first",
                                "last", "bundle id", "first index", "won",
                                "best offer: fees + jito + builder payment"],
                               o if isinstance(o, str) else rows,
                               "no builder's offer carried it in this window"),
                        _count(o), CAPS["offers"]))
    for key, title, sub, cols, fmt in (
            ("ingested", "relay &middot; ingested from connectors",
             "connector_ingested_orders: how the relay got it (source_uri = "
             "the Jito block engine it came through; empty = TPU)",
             ["relay sent", "relay", "connector", "source", "type", "bundle id",
              "#", "signature"],
             lambda r: [_tcv(copy_val, r[0]), e(r[1]), _conn(copy_val, r[2], names),
                        e(r[3] or "TPU"), e(r[4]), _cv(copy_val, r[5], 12),
                        e("" if r[6] is None else str(r[6])),
                        _cv(copy_val, r[7], 16)]),
            ("executed", "relay &middot; execution results",
             "connector_execution_results: what the validator did with it",
             ["received", "relay", "connector", "slot", "mini-block", "type",
              "bundle id", "executed in", "not included because", "signature"],
             lambda r: [_tcv(copy_val, r[0]), e(r[1]), _conn(copy_val, r[2], names),
                        _cv(copy_val, r[3]), _cv(copy_val, r[4], 8), e(r[5]),
                        _cv(copy_val, r[6], 12), e(str(r[7] or "")),
                        (f'<span class="redn">{e(r[8])}</span>' if r[8] else
                         '<span class="land y">included</span>'),
                        _cv(copy_val, r[9], 16)])):
        v = data.get(key)
        if v is None:
            continue
        out.append(_sec(title, sub, _table(
            cols, v if isinstance(v, str) else [fmt(r) for r in v],
            "nothing in this window"), _count(v), CAPS.get(key)))

    # our API
    for key, title, sub, cols, fmt in (
            ("api_txs", "our API &middot; transactions",
             "db_sync.inbound_transactions_enriched by signature / "
             "bundle_submission_id (api key: first 8 characters only)",
             ["signature", "type", "api key", "bundle_submission_id", "created",
              "slot recv", "status", "slot landed", "leader", "source ip",
              "gravity status", "gravity slot", "gravity egress tip",
              "egress tip sig", "gravity bundle id", "jito", "harmonic",
              "bifrost", "rakurai"],
             lambda r: [_cv(copy_val, r[0], 16), e(r[1]), e(_key8(r[2])),
                        _cv(copy_val, r[3], 10), _tcv(copy_val, r[4]), e(r[5]), e(r[6]),
                        e(r[7]), _conn(copy_val, r[8], names), e(r[9]),
                        e(r[10]), e(r[11]), e(r[12]), _cv(copy_val, r[13], 12),
                        _cv(copy_val, r[14], 12), e(r[15]), e(r[16]), e(r[17]),
                        e(r[18])]),
            ("api_bundles", "our API &middot; MEV bundles",
             "db_sync.inbound_mev_bundles_enriched (api key: first 8 "
             "characters only)",
             ["bundle_submission_id", "api key", "created", "variant", "txs",
              "target slot", "target bundle", "wire tip", "direct tip",
              "est. revenue", "tip wallet", "wallet type", "status",
              "slot landed", "gravity status", "gravity slot",
              "gravity bundle id", "source ip", "signatures"],
             lambda r: [_cv(copy_val, r[0], 10), e(_key8(r[1])), _tcv(copy_val, r[2]),
                        e(r[3]), e(str(r[4])), e(r[5]), _cv(copy_val, r[6], 10),
                        e(r[7]), e(r[8]), e(r[9]), _cv(copy_val, r[10], 10),
                        e(r[11]), e(r[12]), e(r[13]), e(r[14]), e(r[15]),
                        _cv(copy_val, r[16], 12), e(r[17]),
                        " ".join(_cv(copy_val, s, 10)
                                 for s in (r[18] or "").split())])):
        v = data.get(key)
        if v is None:
            continue
        out.append(_sec(title, sub, _table(
            cols, v if isinstance(v, str) else [fmt(r) for r in v],
            "not in our API in this window"), _count(v), CAPS.get(key)))

    # our relayer
    for key, title, sub, cols, fmt in (
            ("packets", "our relayer &middot; packets",
             "relayer.validator_packet_events: every path the tx reached our "
             "relayer by (gravity_relay = the Gattaca relay's mempool feed, "
             "builder = re-published by our builder, json_rpc = our "
             "sendTransaction)",
             ["signature", "received", "path", "relayer host", "instance",
              "validator", "approx slot", "from", "sender ts", "source ip"],
             lambda r: [_cv(copy_val, r[0], 16), _tcv(copy_val, _ms_str(r[1])), e(r[2]),
                        e(r[3]), e(r[4]), _conn(copy_val, r[5], names), e(r[6]),
                        e(r[7]), _tcv(copy_val, _ms_str(r[8])), e(r[9])]),
            ("val_bundles", "our relayer &middot; bundles to validators",
             "relayer.validator_bundle_events",
             ["bundle", "received", "path", "relayer host", "instance",
              "validator", "txs", "approx slot", "signatures"],
             lambda r: [_cv(copy_val, r[0], 12), _tcv(copy_val, r[1]), e(r[2]),
                        e(r[3]), e(r[4]), _conn(copy_val, r[5], names),
                        e(str(r[6])), e(r[7]),
                        " ".join(_cv(copy_val, s, 10) for s in (r[8] or "").split())]),
            ("searcher_tx", "our relayer &middot; streamed to searchers",
             "relayer.searcher_egress_events: which searchers we sent the tx "
             "to (token: first 8 characters only)",
             ["searcher", "relayer host", "sent", "relay latency (us)",
              "instance", "signatures in message"],
             lambda r: [_who(r[0], snames), e(r[1]), _tcv(copy_val, _ms_str(r[2])), e(r[3]),
                        e(r[4]), e(str(len((r[5] or "").split())))]),
            ("searcher_bundles", "our relayer &middot; bundles streamed to searchers",
             "relayer.searcher_bundle_egress_events (token: first 8 characters only)",
             ["searcher", "relayer host", "sent", "relay latency (us)",
              "instance", "bundles in message"],
             lambda r: [_who(r[0], snames), e(r[1]), _tcv(copy_val, r[2]), e(r[3]),
                        e(r[4]), e(str(len((r[5] or "").split())))]),
            ("backruns", "our relayer &middot; searcher backruns",
             "relayer.searcher_backrun_events: backruns searchers sent us on "
             "this tx, or this tx as a backrun (token: first 8 characters only)",
             ["searcher", "relayer host", "searcher ip", "source", "backrun",
              "at", "instance"],
             lambda r: [_who(r[0], snames), e(r[1]), e(r[2]), _cv(copy_val, r[3], 12),
                        _cv(copy_val, r[4], 12), _tcv(copy_val, _ms_str(r[5])), e(r[6])])):
        v = data.get(key)
        if v is None:
            continue
        out.append(_sec(title, sub, _table(
            cols, v if isinstance(v, str) else [fmt(r) for r in v],
            "nothing in this window"), _count(v), CAPS.get(key)))

    for key, title, sub, cols, fmt in (
            ("bk_landed", "backrun intel &middot; landed backruns",
             "backrun_intel.backrun_discovery: the landed truth for rev share",
             ["signature", "searcher", "signer", "slot", "block time",
              "rev-share wallet", "rev share", "token", "circular",
              "programs", "bloom fee"],
             lambda r: [_cv(copy_val, r[0], 16), f"<b>{e(r[1])}</b>",
                        _cv(copy_val, r[2], 8), _cv(copy_val, r[3]), e(r[4]),
                        _cv(copy_val, r[5], 8), f"{int(r[6] or 0):,}",
                        _cv(copy_val, r[7], 8), "yes" if str(r[8]) in ("1", "true") else "",
                        e(" ".join(p[:6] for p in (r[9] or "").split())),
                        f"{int(r[10] or 0):,}"]),
            ("bk_source", "backrun intel &middot; source attribution (ours)",
             "backrun_intel.backrun_source: which source tx a backrun was on, "
             "and how it was delivered (api key / token: first 8 characters)",
             ["backrun", "source", "provider", "slug", "tier", "source slot",
              "source pos", "backrun pos", "source api key", "delivered to",
              "via relayer", "swap size"],
             lambda r: [_cv(copy_val, r[0], 12), _cv(copy_val, r[1], 12), e(r[2]),
                        e(r[3]), e(r[4]), _cv(copy_val, r[5]), e(str(r[6])),
                        e(str(r[7])), e(_key8(r[8])), _who(r[9], snames),
                        e(r[10]), f"{int(r[11] or 0):,}"]),
            ("bk_external", "backrun intel &middot; competitors' backruns",
             "backrun_intel.external_backrun_source: other searchers' backruns "
             "on the same source",
             ["backrun", "source", "source slot", "block time", "provider",
              "slug", "tier", "leader", "match", "strong"],
             lambda r: [_cv(copy_val, r[0], 12), _cv(copy_val, r[1], 12),
                        _cv(copy_val, r[2]), e(r[3]), e(r[4]), e(r[5]), e(r[6]),
                        _conn(copy_val, r[7], names), e(r[8]),
                        "yes" if str(r[9]) in ("1", "true") else ""]),
            ("requests", "our API &middot; raw requests",
             "db_sync.request_log_record_backup: the request body as sent -- "
             "the only copy of an unlanded bundle's bytes (api key: first 8 "
             "characters; click a body to copy all of it)",
             ["at", "location", "api key", "user ip", "method", "status",
              "error", "latency", "signature", "request", "response"],
             lambda r: [e(r[0]), e(r[1]), e(_key8(r[2])), e(r[3]),
                        e(r[4] or r[5]), e(str(r[6])),
                        "yes" if str(r[7]) in ("1", "true") else "", e(r[8]),
                        _cv(copy_val, r[9], 12), _cv(copy_val, r[10], 60),
                        _cv(copy_val, r[11], 60)])):
        v = data.get(key)
        if v is None:
            continue
        out.append(_sec(title, sub, _table(
            cols, v if isinstance(v, str) else [fmt(r) for r in v],
            "nothing for these ids"), _count(v), CAPS.get(key)))
    # the summary sections stay open; the raw ones start closed
    return "".join(out[:top]) + "".join(out[top:]).replace(
        '<details class="lksec" open>', '<details class="lksec">') + _page_maps(
        ids, data) + LK_DT + LK_BM


def _page_maps(ids, data):
    """signature <-> SigPrefix for the table filters ("our builders" holds
    only the prefix, the relay tables only the full signature), and every
    bundle id's members, in order, for the copy menu."""
    bm = {b: dict(v) for b, v in (ids.get("members") or {}).items()}
    rel = data.get("s_relay")
    if isinstance(rel, tuple):
        for bid, ix, sig in rel[2]:
            bm.setdefault(bid, {}).setdefault(int(ix or 0), sig)
    bm = {b: [v[i] for i in sorted(v)] for b, v in bm.items() if b and v}
    return ("<script>window.LK_SIGS="
            + json.dumps({s: sigprefix(s) for s in ids["sigs"]})
            + ";window.LK_BUNDLES=" + json.dumps(bm) + "</script>")


# ------------------------------------------------------------------ summary render

def _bshort(b):
    """ASTRALANE_AMS_1 -> AMS_1; other builders keep their name."""
    return b[len("ASTRALANE_"):] if (b or "").startswith("ASTRALANE_") else (b or "")


def _family(b):
    b = b or ""
    return ("us" if b.startswith("ASTRALANE") else
            "titan" if b.startswith("TITAN") else "other")


def _ok(v):
    return isinstance(v, (list, tuple))


def _verdicts(data, prefixes):
    """(builder, entity) -> our scheduler's verdict, as short html."""
    e = html.escape
    out, cls = {}, {}
    offered = {}
    ours = data.get("s_ours")
    for r in (ours if isinstance(ours, list) else []):
        inst, kind, slot, rnd, won = r[0], r[1], r[2], r[3], str(r[4]) == "true"
        txs = list(prefixes) if str(r[7]) in ("1", "true") else []
        for ent in _arr(r[6]) + txs:
            d = offered.setdefault((inst, ent), {"rounds": set(), "won": False})
            if kind == "selected":
                d["rounds"].add((int(slot), int(rnd)))
            elif kind == "winner" and won:
                d["won"] = True
    last = {}
    ev = data.get("s_events")
    for r in (ev if isinstance(ev, list) else []):
        key = (r[0], r[1])
        if r[4] in ("dropped", "check_dropped", "entry_dropped",
                    "winner_order_refused", "pin_skipped", "bundle_selection"):
            last[key] = r
        else:
            last.setdefault(key, r)
    for key in set(offered) | set(last):
        parts = []
        o = offered.get(key)
        if o and o["rounds"]:
            parts.append('<b class="land y">offered</b> ' + ", ".join(
                f"{s}/{i}" for s, i in sorted(o["rounds"]))
                + (' <b class="land y">won</b>' if o["won"] else ""))
        r = last.get(key)
        if r:
            what = " ".join(x for x in (r[5], r[6]) if x) or r[4]
            err = (r[7] or "").replace("Error processing ", "")
            parts.append(f'<span class="redn">{e(r[4])}</span> {e(what)}'
                         + (f' <span class="dim">{e(err[:70])}</span>'
                            if err and err != what else ""))
        out[key] = " &rarr; ".join(parts)
        # the one-word class, for the summary's tally
        cls[key] = (("offered " + ", ".join(f"{s}/{i}" for s, i in
                                             sorted(o["rounds"])))
                    if o and o["rounds"] else
                    (" ".join(x for x in (r[5], r[6]) if x) or r[4]) if r else
                    "no event after receipt")
    return out, cls


def _leader(copy_val, names, slot, ident):
    if not slot or slot == "0":
        return '<span class="dim">&mdash;</span>'
    return f"{_cv(copy_val, slot)} {_conn(copy_val, ident, names)}"


def render_summary(ids, data, copy_val, names):
    e = html.escape
    focal = ids.get("focal") or []
    if not focal:
        return ""
    fset = set(focal)
    bullets, out = [], []
    who = (f"transaction {copy_val(focal[0], focal[0][:16] + '…')} "
           f"(SigPrefix {copy_val(sigprefix(focal[0]))})" if len(focal) == 1
           else f"the {len(focal)} transactions of your input")
    # chain
    landed = {}
    chn = data.get("chain")
    for s, _p, c in (chn if isinstance(chn, list) else []):
        if s in fset:
            landed[s] = c
    for s in focal:
        c = landed.get(s)
        lab = "" if len(focal) == 1 else f"{copy_val(s, s[:10] + '…')}: "
        if c is None and s not in landed:
            continue
        if not c:
            bullets.append(f"{lab}<b>not on chain</b>")
        elif "slot" in c:
            bullets.append(
                f"{lab}landed in slot {_cv(copy_val, c['slot'])} at "
                f"{_tcv(copy_val, c['time'])} &mdash; " +
                (f'<span class="redn">failed {e(c["err"])}</span>' if c["err"]
                 else '<span class="land y">ok</span>'))
    land_slots = {int(c["slot"]) for c in landed.values() if c and c.get("slot")}

    # received by our builders
    rv = data.get("s_recv")
    verd, vcls = _verdicts(data, {sigprefix(s) for s in focal})
    recv_rows, bundles = [], {}
    bid = data.get("s_bidders")
    if isinstance(rv, list):
        # only the builders bidding where the offers were made; the rest got
        # the same searcher flow in another region and are not shown at all
        bidding = _bidding(data, {r[1] for r in rv})
        rv = [r for r in rv if r[1] in bidding]
        if bid:
            bullets.append(
                "<b>bidding for it</b>: " + "; ".join(
                    f"slot {s}: {', '.join(e(_bshort(b)) for b in sorted(v))}"
                    for s, v in sorted(bid.items())))
        elif bidding:
            bullets.append(
                "<b>bidding for it</b>: "
                + ", ".join(e(_bshort(b)) for b in sorted(bidding))
                + ' <span class="dim">(region of the offers)</span>')
    if isinstance(rv, str):
        bullets.append(f'our builders: <span class="aqcap">{e(rv)}</span>')
    elif rv is not None:
        firsts, standalone = {}, set()
        for r in rv:
            ts, inst, ek, ent = r[0], r[1], r[2], r[3]
            firsts.setdefault(inst, ts)
            if ek == "bundle":
                bundles.setdefault(ent, {"recv": {}, "us": set(), "titan": set(),
                                         "other": set(), "won": set()})
                bundles[ent]["recv"].setdefault(inst, ts)
            else:
                standalone.add(inst)
            try:
                rt = dt.datetime.fromisoformat(r[0][:26])
                pt = dt.datetime.fromisoformat(r[7][:26])
                nt = dt.datetime.fromisoformat(r[11][:26])
            except ValueError:
                rt = pt = nt = None
            if pt and pt.year > 1970 and (rt - pt).total_seconds() * 1000 <= IN_ROUND_MS:
                lead = f"{_leader(copy_val, names, r[8], r[10])} " \
                       f'<span class="dim">round {e(r[9])}, running</span>'
            elif nt and nt.year > 1970:
                gap = (nt - rt).total_seconds()
                lead = (f"{_leader(copy_val, names, r[12], r[14])} "
                        f'<span class="dim">round {e(r[13])}, next to open, '
                        f"+{gap * 1000:,.0f} ms</span>" if gap < 1 else
                        f"{_leader(copy_val, names, r[12], r[14])} "
                        f'<span class="dim">next window, +{gap:,.0f} s</span>')
            else:
                lead = '<span class="dim">no round in the window</span>'
            wait = int(r[6] or 0)
            recv_rows.append([
                _tcv(copy_val, ts, 11, 26), e(_bshort(inst)),
                ("standalone tx" if ek != "bundle" else
                 "bundle " + _cv(copy_val, ent, 12)),
                e(f"{r[4]}/{r[5]}".strip("/")),
                (f"{wait / 1000:,.1f} ms" if wait else
                 '<span class="dim">0</span>'), lead,
                verd.get((inst, ent))
                or '<span class="dim">no event after receipt</span>'])
        if rv:
            first = min(firsts.items(), key=lambda kv: kv[1])
            bullets.append(
                f"<b>received by our builders</b>: {len(firsts)} "
                f"({', '.join(e(_bshort(b)) for b in sorted(firsts))}), first "
                f"{e(_bshort(first[0]))} at {_tcv(copy_val, first[1], 11)}; "
                f"in {len(bundles)} distinct bundle(s)"
                + (f"; standalone from the relay on "
                   f"{', '.join(e(_bshort(b)) for b in sorted(standalone))}"
                   if standalone else "; never standalone"))
        else:
            bullets.append("<b>none of our builders received it</b> in this "
                           "window")

    # offers, ours and Titan's
    rel = data.get("s_relay")
    rounds = {}
    if isinstance(rel, str):
        bullets.append(f'relay offers: <span class="aqcap">{e(rel)}</span>')
    elif rel is not None:
        offers, winners, members = rel
        win = {(int(w[0]), int(w[1])): w for w in winners}
        mem = {}
        for bid_, ix, sig in members:
            mem.setdefault(bid_, {})[int(ix or 0)] = sig
        # first offer per bundle and family: the relay's receipt for
        # everyone, replaced by our own record for ours below
        where, first = {}, {}
        for b, slot, rnd, _c, bid_, _u, at in offers:
            if bid_:
                where.setdefault(bid_, set()).add(f"{_bshort(b)} {slot}/{rnd}")
                k = (bid_, _family(b))
                if k not in first or at < first[k][0]:
                    first[k] = (at, b, slot, rnd)
        ourfirst = data.get("s_first") or {}

        def first_line(bid_, fam):
            """first offered / received_at / slot of that family's first
            offer carrying the bundle -- beside the id in the list. Ours
            from our builder's record (its own clock), with that builder's
            receipt of the bundle; Titan's from the relay's receipt."""
            o = ourfirst.get(bid_) if fam == "us" else None
            if o:
                t, b, sl, rn = o[0], o[1], o[2], o[3]
            elif (bid_, fam) in first:
                t, b, sl, rn = first[(bid_, fam)]
            else:
                return ""
            parts = [f"first offered: {_tcv(copy_val, t, 11, 23)}"]
            if fam == "us":
                sm = data.get("s_members")
                got = sorted((r[1] != b, r[0])
                             for r in (sm[0] if isinstance(sm, tuple) else [])
                             if r[2] == "bundle" and r[3] == bid_)
                if got:
                    parts.append(f"received_at: {_tcv(copy_val, got[0][1], 11, 23)}")
            parts.append(f"slot: {e(str(sl))}/{e(str(rn))} {e(_bshort(b))}")
            return ' <span class="dim">&middot;</span> ' + (
                ' <span class="dim">&middot;</span> '.join(parts))

        def bundle_box(bid_, label):
            """A bundle id that opens to its members on click (and copies
            the id, as every id here does)."""
            ms = mem.get(bid_) or {}
            inner = "".join(
                f"<li>#{ix} {_cv(copy_val, sig, 16)} "
                f"{_cv(copy_val, sigprefix(sig))}"
                + (' <b class="land y">this one</b>' if sig in fset else "")
                + _member_log(sig, bid_, data.get("s_members"), copy_val)
                + "</li>" for ix, sig in sorted(ms.items()))
            return (f'<details class="lkinl"><summary>{label}</summary>'
                    f'<div class="lkbox"><div>{_cv(copy_val, bid_)} '
                    f'<span class="dim">{e(", ".join(sorted(where.get(bid_, ()))))}'
                    + f"</span></div><ol>{inner or '<li class=dim>members not in the relay record</li>'}"
                    "</ol></div></details>")
        for b, slot, rnd, conn, bid, uuids, _at in offers:
            key = (int(slot), int(rnd))
            d = rounds.setdefault(key, {"conn": conn, "us": {}, "titan": {},
                                        "other": {}, "carried": None})
            d[_family(b)].setdefault(b, set()).add(bid)
            w = win.get(key)
            if w and w[3] in set(_arr(uuids)):
                d["carried"] = (b, bid)
            if bid:
                bd = bundles.setdefault(bid, {"recv": {}, "us": set(),
                                              "titan": set(), "other": set(),
                                              "won": set()})
                bd[_family(b)].add(f"{_bshort(b)} {slot}/{rnd}")
                if w and w[3] in set(_arr(uuids)):
                    bd["won"].add(_bshort(b))
        for fam, label in (("us", "us"), ("titan", "Titan")):
            hit = sorted(k for k, d in rounds.items() if d[fam])
            bids = {x for d in rounds.values() for v in d[fam].values()
                    for x in v if x}
            plain = any("" in v for d in rounds.values() for v in d[fam].values())
            if hit:
                by_slot = {}
                for s, i in hit:
                    by_slot.setdefault(s, []).append(str(i))
                bullets.append(
                    f"<b>offered by {label}</b>: yes &mdash; " + "; ".join(
                        f"slot {s} round {', '.join(r)}"
                        for s, r in sorted(by_slot.items()))
                    + f" ({', '.join(e(_bshort(b)) for b in sorted({b for k in hit for b in rounds[k][fam]}))})"
                    + f" &middot; " + (
                        f'<details class="lkinl"><summary><b>{len(bids)}</b> '
                        "distinct bundle(s)</summary>" + "".join(
                            bundle_box(x, _cv(copy_val, x, 12)
                                       + first_line(x, fam))
                            for x in sorted(bids)) + "</details>"
                        if bids else "no bundles")
                    + (" + as a plain transaction" if plain else ""))
            else:
                at = (f" in slot {', '.join(str(s) for s in sorted(land_slots))}"
                      " (where it landed)" if land_slots else "")
                bullets.append(f"<b>offered by {label}</b>: no &mdash; none of "
                               f"{'our' if fam == 'us' else 'its'} offers "
                               f"carried it{at}")
        carried = [(k, d["carried"]) for k, d in sorted(rounds.items())
                   if d["carried"]]
        if carried:
            bullets.append("<b>won</b>: " + "; ".join(
                f"slot {s} round {i} by {e(_bshort(b))}"
                + (" " + bundle_box(bid, "bundle " + copy_val(bid, bid[:10] + '…'))
                   if bid else " (as a plain transaction)")
                for (s, i), (b, bid) in carried))
        elif rounds:
            bullets.append("<b>won</b>: no offer carrying it won a round")
        # per round: who carried it, who won
        rrows = []
        for (s, i) in sorted(set(rounds) | set(win)):
            d = rounds.get((s, i)) or {"us": {}, "titan": {}, "other": {},
                                        "carried": None, "conn": ""}
            w = win.get((s, i))

            def fam_cell(f):
                if not d[f]:
                    return '<span class="dim">no</span>'
                return "<br>".join(
                    f"<b>{e(_bshort(b))}</b> " + (", ".join(
                        _cv(copy_val, x, 10) if x else "plain tx"
                        for x in sorted(v)))
                    for b, v in sorted(d[f].items()))
            winner = '<span class="dim">&mdash;</span>'
            if w:
                winner = (f"{e(_bshort(w[2]))} " + (
                    '<b class="land y">with it</b>' if d["carried"] else
                    '<span class="dim">without it</span>'))
            rrows.append([_cv(copy_val, s) + (" <b>landed</b>" if s in land_slots
                                               else ""),
                          e(str(i)), _conn(copy_val, d["conn"] or (w[4] if w else ""),
                                           names),
                          fam_cell("us"), fam_cell("titan"), fam_cell("other"),
                          winner])
        if rrows:
            out.append(_sec("rounds", "every round of the slots it was offered "
                            "in: which of our / Titan's offers carried it, in "
                            "which bundle, and who won the round",
                            _table(["slot", "round", "leader", "us", "Titan",
                                    "other", "winner"], rrows, ""),
                            len(rrows)))

    # bundles
    if bundles:
        brows = []
        for bid, d in sorted(bundles.items(),
                             key=lambda kv: (-len(kv[1]["us"]), -len(kv[1]["titan"]),
                                             min(kv[1]["recv"].values() or ["~"]))):
            # each builder's own receipt (its own clock), earliest first
            vs = [f'<div class="lkbl" data-bld="{e(_bshort(b))}">'
                  f"<b>{e(_bshort(b))}</b> received "
                  f"{_tcv(copy_val, t, 11, 26)} &middot; "
                  + (verd.get((b, bid)) or
                     '<span class="dim">no event after receipt</span>')
                  + "</div>"
                  for b, t in sorted(d["recv"].items(), key=lambda kv: kv[1])]
            brows.append([
                _cv(copy_val, bid, 12),
                (_tcv(copy_val, min(d["recv"].values()), 11) if d["recv"] else
                 '<span class="dim">never received by us</span>'),
                "".join(vs) or '<span class="dim">&mdash;</span>',
                "".join(f'<div class="lkbl" data-bld="{e(x.split()[0])}">'
                        f"{e(x)}</div>" for x in sorted(d["us"])) or
                '<span class="dim">no</span>',
                "<br>".join(e(x) for x in sorted(d["titan"])) or
                '<span class="dim">no</span>',
                ('<b class="land y">' + e(", ".join(sorted(d["won"]))) + "</b>"
                 if d["won"] else "")])
        nus = sum(1 for d in bundles.values() if d["us"])
        nti = sum(1 for d in bundles.values() if d["titan"])
        both = sum(1 for d in bundles.values() if d["us"] and d["titan"])
        out.append(_sec(
            "bundles that carried it",
            f"{len(bundles)} distinct: {nus} offered by us, {nti} by Titan, "
            f"{both} by both. Our verdict is per builder: offered (slot/round), "
            "or the last drop with its reason. A bundle offered under dropping "
            "indices goes out under a derived id, so it can read as not "
            "offered here",
            _table(["bundle", "first received by us", "our scheduler's verdict",
                    "offered by us", "offered by Titan", "won"], brows, ""),
            len(brows)))
    if recv_rows:
        out.append(_sec("received by our builders",
                           "first receipt per builder and per entity; leader = "
                           "the round running at receipt (or the next to open "
                           "when the builder was between windows); wait = the "
                           "hold logged at receipt -- from builder #180 "
                           "(2026-12-16) Gattaca's default delay, while the "
                           "hold applied follows each round's validator",
                           _table(["received", "builder", "as", "source/route",
                                   "wait (logged)", "leader slot", "verdict"],
                                  recv_rows, ""), len(recv_rows), 600))
    head = (f'<div class="lkhead">Summary &mdash; {who}</div>'
            '<ul class="lksum">' + "".join(f"<li>{b}</li>" for b in bullets)
            + "</ul>")
    return head + "".join(out)



def _member_log(sig, this_bundle, mev, copy_val):
    """Every receipt of one transaction on our bidding builders -- alone or
    in any bundle -- with ms after its first receipt, and the scheduler's
    raw log for each receipt's entity on that builder."""
    e = html.escape
    if isinstance(mev, str):
        return f'<div class="aqcap">{e(mev)}</div>'
    if not mev:
        return ""
    recv, events = mev
    pfx = sigprefix(sig)
    mine = [r for r in recv if r[3] == pfx or sig in _arr(r[4])]
    if not mine:
        return ('<div class="lkmem dim">no event on our bidding builders: '
                "never received, alone or in any bundle</div>")

    def t(x):
        try:
            return dt.datetime.fromisoformat(x[:26])
        except ValueError:
            return None
    # per builder: each builder's own clock, and they drift apart
    t0 = {}
    for r in mine:
        t0[r[1]] = min(t0.get(r[1], t(r[0])), t(r[0]))
    logs = {}
    for r in events:
        logs.setdefault((r[0], r[1]), []).append(r)
    rows = []
    for r in mine:
        rt = t(r[0])
        alone = r[3] == pfx
        log = []
        for ev in logs.get((r[1], r[3]), []):
            d = (t(ev[2]) - rt).total_seconds() * 1000 if rt else 0
            log.append(f'<span class="dim">+{d:,.1f}</span> {e(ev[3])}/'
                       f"<b>{e(ev[4])}</b> {e(ev[5] or '')} "
                       f'<span class="lkjs">{e(ev[6])} {e(ev[7])}</span>')
        wait = int(r[6] or 0)
        rows.append([
            e(_bshort(r[1])), _tcv(copy_val, r[0], 11, 26),
            f"+{(rt - t0[r[1]]).total_seconds() * 1000:,.1f}",
            ("<b>alone</b>" if alone else
             ("<b>this bundle</b> " if r[3] == this_bundle else "bundle ")
             + _cv(copy_val, r[3], 10)),
            e(r[5] or "") + (f" wait {wait / 1000:,.1f} ms" if wait else ""),
            "<br>".join(log) or '<span class="dim">nothing after receipt</span>'])
    builders = sorted({_bshort(r[1]) for r in mine})
    verdicts = sorted({f"{ev[4]} {ev[5]}".strip()
                       for r in mine for ev in logs.get((r[1], r[3]), [])})
    summary = (f"{len(mine)} receipt{'s' if len(mine) != 1 else ''} on "
               f"{', '.join(e(b) for b in builders)}"
               + (f" &middot; {e(', '.join(verdicts))}" if verdicts else
                  ' &middot; <span class="dim">no scheduler event</span>'))
    # collapsed by default: the table is wide and most members are not the
    # one being looked at
    return (f'<details class="lkinl lkmem"><summary>{summary}</summary>'
            + _table(
        ["builder", "received", "ms after its first on that builder", "as", "source",
         "scheduler log (ms after this receipt)"], rows, "") + "</details>")


def render_searchers(ids, data, copy_val):
    e = html.escape
    v = data.get("s_api")
    if v is None:
        return ""
    focal = ids.get("focal") or []
    if isinstance(v, str):
        return _sec("searchers &middot; received", "", _table([], v, ""))
    rows = []
    for r in v:
        (at, sig, method, user, kname, key, bsid, tip, status, slot, n, tips,
         nmev, pos, drop, targets, tslot, wire, bstatus, gstatus, gbid) = r
        mev = method == "send_mev_bundle"
        drop, targets = _arr(drop), _arr(targets)
        size = int(nmev or 0) or int(n or 0)
        rows.append([
            _tcv(copy_val, at, 11),
            (_cv(copy_val, sig, 12) + " " + _cv(copy_val, sigprefix(sig))
             if len(focal) > 1 else ""),
            f"<b>{e(user or kname or '?')}</b> "
            f'<span class="dim">{e(_key8(key))}</span>',
            e(method),
            _cv(copy_val, bsid) if bsid and size > 1 else
            ('<span class="dim">single tx</span>' if size <= 1 else ""),
            (f"{int(pos)} of {size}" if int(pos or 0) else
             f"{size}" if size else ""),
            f"{int(tip or 0):,}",
            (f"{int(wire):,}" if wire else f"{int(tips or 0):,}"),
            (e(", ".join(str(x) for x in drop)) if drop else
             '<span class="dim">none</span>' if mev else ""),
            ((" ".join(_cv(copy_val, a, 8) for a in targets) if targets else
              '<span class="dim">none</span>') if mev else ""),
            e(tslot) if mev else "",
            e(bstatus or status) + (f" {e(slot)}" if slot else ""),
            _cv(copy_val, gbid, 10)])
    users = {(r[3] or r[4] or "?") for r in v}
    methods = {}
    for r in v:
        methods[r[2]] = methods.get(r[2], 0) + 1
    sub = (f"{len(v)} submission(s) to our API by {len(users)} searcher(s): "
           + ", ".join(f"{m} &times;{c}" for m, c in sorted(methods.items()))
           + ". Tip = this transaction's own tip; bundle tip = the bundle's "
           "wire tip. Dropping indices and target accounts exist only on "
           "send_mev_bundle (api key: first 8 characters only)") if v else ""
    cols = ["received", "transaction" if len(focal) > 1 else "",
            "searcher", "method", "bundle_submission_id", "position",
            "tx tip", "bundle tip", "dropping indices", "target accounts",
            "target slot", "status", "gravity bundle"]
    if len(focal) <= 1:
        cols.pop(1)
        rows = [r[:1] + r[2:] for r in rows]
    return _sec("searchers &middot; received",
                sub or "db_sync.inbound_transactions_enriched",
                _table(cols, rows, "no searcher sent it to our API in this "
                       "window"), len(rows), 300)


def _profit(lamports, mint, dec):
    try:
        x = int(lamports) / 10 ** int(dec or 9)
    except (TypeError, ValueError):
        return ""
    unit = "SOL" if mint.startswith("So1111111111") else mint[:4] + "…"
    return f"{x:,.6f} {html.escape(unit)}"


def render_arbs(ids, data, copy_val, snames):
    e = html.escape
    v = data.get("s_arbs")
    if v is None:
        return ""
    if isinstance(v, str):
        return _sec("searcher arbs", "", _table([], v, ""))
    arbs, mine, found = v
    fset = set(ids.get("focal") or [])
    delivered = {r[0]: r for r in mine}
    rows, seen = [], set()
    for r in sorted(arbs, key=lambda r: (int(r[1]), int(r[2]))):
        (sig, slot, pos, signer, actor, profit, mint, dec, route, legs,
         source, sslot, arm, strong, bt) = r
        seen.add(sig)
        d = found.get(sig)
        dl = delivered.get(sig)
        ours = ""
        if d or dl:
            ours = ('<b class="land y">ours</b> ' + (f"<b>{e(d[0])}</b> " if d else "")
                    + (f'<span class="dim">rev share {int(d[2] or 0):,} '
                       f"{e(d[3] or '')}</span>" if d else "")
                    + (f" via {_who(dl[2], snames)}" if dl and dl[2] else ""))
        rows.append([
            _cv(copy_val, sig, 12), _cv(copy_val, sigprefix(sig)),
            ("this is the arb" if sig in fset else
             "backrun of it" if source in fset else ""),
            _cv(copy_val, slot), e(str(pos)), _cv(copy_val, actor or signer, 8),
            _profit(profit, mint, dec), e(route.replace(";", " → ")),
            e(str(legs)), e(arm), "yes" if str(strong) in ("1", "true") else "",
            ours or '<span class="dim">no</span>'])
    for sig, _src, tok, bpos in mine:
        if sig in seen:
            continue
        d = found.get(sig)
        rows.append([
            _cv(copy_val, sig, 12), _cv(copy_val, sigprefix(sig)),
            "backrun of it (not a circular arb)", _cv(copy_val, d[1] if d else ""),
            e(str(bpos)), "", "", "", "", "", "",
            '<b class="land y">ours</b> ' + (f"<b>{e(d[0])}</b> " if d else "")
            + (f"via {_who(tok, snames)}" if tok else "")])
    nours = sum(1 for r in rows if "ours" in r[-1])
    sub = (f"{len(rows)} backrun(s), {nours} by our searchers. "
           "backrun_intel.all_circular_arbs on the source tx; ours = landed "
           "through us (backrun_discovery / backrun_source)")
    return _sec("searcher arbs", sub, _table(
        ["arb", "SigPrefix", "", "slot", "position", "actor", "profit",
         "route", "legs", "match", "strong", "ours?"], rows,
        "no circular arb backran it (or it is not in backrun_intel yet: "
        "that pipeline runs a few minutes behind the chain)"), len(rows), 300)


def _val(v):
    if not v:
        return '<span class="dim">&mdash;</span>'
    fees, jito, pay, _r = v
    return (f'<span title="protocol fees {fees:,} + Jito tips {jito:,} (raw) '
            f'+ builder payment {pay:,}">{fees + jito + pay:,} '
            f'<span class="dim">= {fees:,} + {jito:,} + {pay:,}</span></span>')


def _who(tok, snames):
    """A searcher token: its name where backrun_intel knows it, and only the
    first 8 characters of the token itself -- it is a credential."""
    if not tok:
        return '<span class="dim">&mdash;</span>'
    n = snames.get(tok)
    return (f"<b>{html.escape(n)}</b> " if n else "") + html.escape(_key8(tok))


def _conn(copy_val, ident, names):
    if not ident:
        return '<span class="dim">&mdash;</span>'
    n = names.get(ident) or ""
    return ((f'<span class="vname">{html.escape(n)}</span> ' if n else "")
            + copy_val(ident, ident[:8] + "…"))


# ------------------------------------------------------------------ page

def form_html(q, at, span):
    e = html.escape
    return (f'<form class="aqform" method="get" action="{LOOKUP_PATH}">'
            '<label>transaction or bundle<input name="q" size="70" '
            f'value="{e(q)}" placeholder="signature, SigPrefix, bundle id '
            '(64 hex) or API bundle_submission_id (ULID)" autocomplete="off"></label>'
            '<label>around (UTC, optional)<input name="at" size="19" '
            f'value="{e(at)}" placeholder="2026-10-24 07:38:10"></label>'
            '<label>&plusmn; minutes<input name="span" size="4" '
            f'value="{e(span)}"></label>'
            '<button type="submit">look up</button></form>')


def page_body(qs, src, copy_val, names=None):
    one = lambda k: (qs.get(k, [""])[0] or "").strip()
    q, at, span = one("q"), one("at"), one("span") or "10"
    out = [form_html(q, at, span)]
    if not q:
        out.append('<div class="aqhead">Paste a full signature, a SigPrefix, '
                   "a builder bundle id or an API bundle_submission_id. The "
                   "lookup finds when it was around (the chain if it landed, "
                   "otherwise our builders, the relay or our API), follows the "
                   "bundles that carried it and the members of a bundle, and "
                   "reads every store we have for all of them.</div>")
        return "".join(out)
    kind, ident = classify(q)
    if not kind:
        out.append('<div class="herr" style="margin:16px 28px">not a '
                   "signature, SigPrefix, 64-hex bundle id or API "
                   "bundle_submission_id</div>")
        return "".join(out)
    try:
        sp = max(1, min(180, int(span)))
    except ValueError:
        sp = 10
    if at:
        if not TIME_RE.match(at):
            out.append('<div class="herr" style="margin:16px 28px">the time '
                       "must look like 2026-10-24 07:38:10 (UTC)</div>")
            return "".join(out)
        t, how = _parse_time(at), "the time you gave"
    else:
        t, how = find_anchor(src, kind, ident)
        if t is None:
            out.append('<div class="herr" style="margin:16px 28px">'
                       f"{html.escape(how)}: give a time to search around"
                       "</div>")
            return "".join(out)
    lo, hi = t - dt.timedelta(minutes=sp), t + dt.timedelta(minutes=sp)
    ids, notes, data = gather(src, kind, ident, lo, hi)
    out.append(render(kind, ident, lo, hi, f"{how}, ±{sp} min", ids,
                      notes, data, copy_val, names))
    return "".join(out)


# The page's copy handler cancels the click, which also stops a <details>
# from opening; a bundle id in a summary line both copies and opens.
LK_JS = """<script>
document.addEventListener('click', function(ev){
  var el = ev.target.closest && ev.target.closest('.lkinl > summary .cpv');
  if (el) el.closest('details').toggleAttribute('open');
});
</script>"""


# Every table of two or more rows becomes a DataTables table when it is
# first shown (most sit in closed sections): a filter box that matches the
# full value behind every truncated id, and on a table with a timestamp
# column, oldest/newest-first plus an "after" cutoff. Oldest first by default.
DATATABLES = "https://cdn.jsdelivr.net/npm/datatables.net@2.1.8"
LK_DT = (
    '<link rel="stylesheet" href="https://cdn.jsdelivr.net/npm/'
    'datatables.net-dt@2.1.8/css/dataTables.dataTables.min.css">'
    '<script src="https://code.jquery.com/jquery-3.7.1.min.js"></script>'
    f'<script src="{DATATABLES}/js/dataTables.min.js"></script>'
    r"""<script>(function(){
  if (!window.DataTable) return;
  var TS = /^\d{4}-\d\d-\d\d \d\d:\d\d:\d\d/;
  // a timestamp cell copies the full 'YYYY-MM-DD HH:MM:SS.mmm' (_tcv)
  // whatever slice it shows; anything else sorts on its text
  function val(td){
    var c = td.querySelector('.cpv[data-c]');
    var v = c ? c.getAttribute('data-c') : '';
    return TS.test(v) ? v : td.textContent.trim();
  }
  var PAIR = {};
  Object.keys(window.LK_SIGS || {}).forEach(function(s){
    PAIR[s] = LK_SIGS[s]; PAIR[LK_SIGS[s]] = s;
  });
  // search text = what a cell shows plus the full value behind each copy
  // control, so a whole signature or bundle id matches a truncated one,
  // and a signature matches its SigPrefix and the other way round.
  // Returns the first column holding timestamps and otherwise only words
  // ("never received by us"), not numbers; the words sort after them.
  function prep(t){
    var rows = t.tBodies[0].rows, ts = [], num = [];
    for (var i = 0; i < rows.length; i++){
      for (var j = 0; j < rows[i].cells.length; j++){
        var td = rows[i].cells[j], s = [td.textContent];
        td.querySelectorAll('.cpv[data-c]').forEach(function(c){
          var v = c.getAttribute('data-c');
          s.push(v);
          if (PAIR[v]) s.push(PAIR[v]);
        });
        td.setAttribute('data-search', s.join(' '));
        var v = val(td);
        if (TS.test(v)) ts[j] = true;
        else if (/^[+-]?[\d.,]/.test(v)) num[j] = true;
      }
    }
    var col = -1;
    for (var j = 0; j < ts.length && col < 0; j++) if (ts[j] && !num[j]) col = j;
    if (col >= 0)
      for (var i = 0; i < rows.length; i++)
        if (rows[i].cells[col])
          rows[i].cells[col].setAttribute('data-order', val(rows[i].cells[col]));
    return col;
  }
  var cuts = new WeakMap();
  DataTable.ext.search.push(function(s, data, idx){
    var c = cuts.get(s.nTable);
    if (!c || !c.v) return true;
    var td = new DataTable.Api(s).row(idx).node().cells[c.col];
    var v = td && td.getAttribute('data-order') || '';
    if (!TS.test(v)) return false;
    // a bare time compares against the time of day
    return (/^\d\d:/.test(c.v) ? v.slice(11) : v) >= c.v;
  });
  function controls(s, t, col){
    var api = new DataTable.Api(s), d = document.createElement('div');
    d.className = 'lkdt';
    d.innerHTML = '<label>ts <select><option value="asc">oldest first</option>'
      + '<option value="desc">newest first</option></select></label>'
      + '<label>at or after <input size="24" '
      + 'placeholder="16:21:00.950 or 2026-10-25 16:21"></label>';
    var sel = d.querySelector('select'), inp = d.querySelector('input');
    sel.addEventListener('change', function(){ api.order([col, sel.value]).draw(); });
    inp.addEventListener('input', function(){
      cuts.set(t, {col: col, v: inp.value.trim().replace('T', ' ').replace(/Z$/, '')});
      api.draw();
    });
    // a header click re-sorts too; keep the select honest
    api.on('order', function(){
      var o = api.order()[0];
      if (o && o[0] === col) sel.value = o[1];
    });
    return d;
  }
  // the global builder picker: production builders only (no mocks, no
  // Titan), as short names; a builder column holds either form
  var PROD = /^(?:ASTRALANE_)?((?:AMS|FRA|JP)_\d+)$/, only = '';
  function bcol(t){
    var h = t.tHead ? t.tHead.rows[0].cells : [];
    for (var j = 0; j < h.length; j++)
      if (h[j].textContent.trim().toLowerCase() === 'builder') return j;
    return -1;
  }
  function narrow(t){
    if (t.lkapi && t.lkbcol >= 0)
      t.lkapi.column(t.lkbcol).search(
        only ? '^(?:ASTRALANE_)?' + only + '$' : '', true, false).draw();
  }
  function lines(){
    document.querySelectorAll('.lkbl[data-bld]').forEach(function(d){
      d.style.display = !only || d.getAttribute('data-bld') === only ? '' : 'none';
    });
  }
  function picker(){
    var box = document.getElementById('lkglobal');
    if (!box) return;
    var seen = {};
    document.querySelectorAll('table.lktab').forEach(function(t){
      var j = bcol(t);
      if (j < 0 || !t.tBodies[0]) return;
      [].forEach.call(t.tBodies[0].rows, function(r){
        var m = r.cells[j] && PROD.exec(r.cells[j].textContent.trim());
        if (m) seen[m[1]] = 1;
      });
    });
    var names = Object.keys(seen).sort();
    if (!names.length) return;
    var want = new URLSearchParams(location.search).get('builder') || '';
    only = names.indexOf(want) >= 0 ? want : '';
    box.innerHTML = '<label>builder <select><option value="">all builders</option>'
      + names.map(function(n){ return '<option>' + n + '</option>'; }).join('')
      + '</select></label> <span class="dim">production builders only; '
      + 'applies to every table with a builder column</span>';
    var sel = box.querySelector('select');
    sel.value = only;
    sel.addEventListener('change', function(){
      only = sel.value;
      var u = new URL(location.href);
      if (only) u.searchParams.set('builder', only); else u.searchParams.delete('builder');
      history.replaceState(null, '', u);
      // a new lookup from the form keeps it
      var f = document.querySelector('.aqform'), h = f && f.querySelector('input[name=builder]');
      if (f && !h){ h = document.createElement('input'); h.type = 'hidden'; h.name = 'builder'; f.appendChild(h); }
      if (h) h.value = only;
      document.querySelectorAll('table.lktab').forEach(narrow);
      lines();
    });
    if (only) sel.dispatchEvent(new Event('change'));
  }
  function init(t){
    var bc = bcol(t);
    // a table with a builder column is narrowed even at one row
    if (t.lkdt || !t.tBodies[0] || t.tBodies[0].rows.length < (bc >= 0 ? 1 : 2)) return;
    t.lkdt = true;
    var col = prep(t);
    t.lkbcol = bc;
    t.lkapi = new DataTable(t, {
      paging: false, autoWidth: false,
      order: col >= 0 ? [[col, 'asc']] : [],
      // no third "unsorted" click
      columnDefs: [{targets: '_all', orderSequence: ['asc', 'desc']}].concat(
        col >= 0 ? [{targets: col, type: 'string'}] : []),
      layout: {topStart: col >= 0 ? function(s){ return controls(s, t, col); } : null,
               topEnd: 'search', bottomStart: 'info', bottomEnd: null},
      language: {search: '', searchPlaceholder: 'filter: signature, bundle id, builder…',
                 info: '_TOTAL_ rows', infoEmpty: '0 rows',
                 infoFiltered: '(of _MAX_)', zeroRecords: 'no row matches'}
    });
    narrow(t);
  }
  function scan(root){
    root.querySelectorAll('table.lktab').forEach(function(t){
      if (t.offsetParent !== null) init(t);
    });
  }
  picker();
  scan(document);
  document.addEventListener('toggle', function(ev){
    if (ev.target.open) scan(ev.target);
  }, true);
})();</script>""")


# Clicking a bundle id (anywhere on the page) opens a menu to copy the id,
# all its member signatures (one per line) or any one member, instead of
# copying the id straight away. Ids with no known members copy as before.
# The items are .cpv controls, so the shell's copy handler does the copying.
LK_BM = (
    '<script src="https://cdn.jsdelivr.net/npm/@popperjs/core@2.11.8/dist/umd/'
    'popper.min.js"></script><script src="https://cdn.jsdelivr.net/npm/'
    'tippy.js@6.3.7/dist/tippy-bundle.umd.min.js"></script>'
    r"""<script>(function(){
  if (!window.tippy) return;
  var B = window.LK_BUNDLES || {}, tip = null;
  function item(box, label, val, title){
    var d = document.createElement('div'), s = document.createElement('span');
    s.className = 'cpv'; s.setAttribute('data-c', val);
    s.setAttribute('role', 'button'); s.tabIndex = 0;
    s.title = title || ('click to copy ' + val);
    s.textContent = label;
    d.appendChild(s); box.appendChild(d);
  }
  function show(el, id, sigs){
    if (tip) tip.destroy();
    var box = document.createElement('div');
    box.className = 'lkbm';
    item(box, 'copy bundle id', id);
    item(box, 'copy ' + (sigs.length > 1 ? 'all ' + sigs.length + ' signatures'
                         : 'its signature') + ' (one per line)',
         sigs.join('\n'), 'click to copy ' + sigs.length + ' signature(s)');
    sigs.forEach(function(s, i){ item(box, '#' + i + '  ' + s, s); });
    tip = tippy(el, {content: box, interactive: true, trigger: 'manual',
                     placement: 'bottom-start', appendTo: document.body,
                     maxWidth: 'none', theme: 'lk',
                     onHidden: function(t){ t.destroy(); if (tip === t) tip = null; }});
    tip.show();
  }
  // capture: runs before the shell's copy handler and LK_JS
  document.addEventListener('click', function(ev){
    var el = ev.target.closest && ev.target.closest('.cpv[data-c]');
    if (!el || el.closest('.tippy-box')) return;
    var id = el.getAttribute('data-c'), sigs = B[id];
    if (!sigs) return;
    ev.preventDefault(); ev.stopPropagation();
    // a bundle id in a summary line still opens its box
    var sum = el.closest('.lkinl > summary');
    if (sum) sum.parentNode.toggleAttribute('open');
    show(el, id, sigs);
  }, true);
})();</script>""")


CSS = """
.lksec{margin:10px 28px;border:1px solid var(--line);border-radius:8px;
  padding:8px 12px;background:var(--bg)}
.lksec>summary{cursor:pointer;color:var(--text);font-size:13px}
.lksec>summary .dim{font-size:11.5px;margin-left:6px}
.lkwrap{overflow-x:auto;margin-top:8px}
.lktab{font-size:11.5px}
.lktab td{white-space:nowrap}
.lkjs{font:10.5px ui-monospace,Menlo,monospace;color:var(--text2)}
.lknone{padding:8px 0;font-size:12px}
.lkerr{margin:8px 0}
.lknote{padding:4px 28px;font-size:12px}
.vname{font:12px system-ui,sans-serif;color:var(--text)}
.lkhead{margin:18px 28px 4px;font-size:14px;font-weight:600;color:var(--text)}
.lksum{margin:4px 28px 8px;padding-left:18px;font-size:12.5px;line-height:1.7;
  color:var(--text)}
.lktab td{vertical-align:top}
.lkinl{display:inline}
.lkinl>summary{display:inline;cursor:pointer;text-decoration:underline dotted}
.lkinl[open]>summary{display:inline}
.lkbox{margin:4px 0 6px 14px;padding:6px 10px;border-left:2px solid var(--line2);
  font-size:12px}
.lkbox ol{margin:4px 0 0;padding-left:18px}
.lkinl .lkinl{display:block}
.lkmem{margin:2px 0 8px}
.lkmem[open]>.lkwrap{margin-top:4px}
.lkmem .lktab td{white-space:normal}
.lkwrap .dt-container{color:var(--text);font-size:11.5px}
.lkwrap .dt-layout-row{margin:4px 0}
.lkwrap .dt-search input,.lkdt input,.lkdt select{background:var(--bg);
  border:1px solid var(--line2);border-radius:4px;color:var(--text);padding:2px 6px;
  font:11px ui-monospace,Menlo,monospace}
.lkwrap .dt-search input{width:30em;margin-left:0}
.lkdt label{margin-right:14px;color:var(--text2);font-size:11.5px}
.lkdt select,.lkdt input{margin-left:5px}
.lkwrap .dt-info{color:var(--text3);font-size:11px}
table.dataTable.lktab>thead>tr>th{padding-top:0;padding-left:0;
  padding-bottom:5px;border-bottom:1px solid var(--line)}
table.dataTable.lktab>tbody>tr>td{padding:4px 10px 4px 0}
table.dataTable.lktab th.dt-type-numeric,table.dataTable.lktab td.dt-type-numeric,
table.dataTable.lktab th.dt-type-date,table.dataTable.lktab td.dt-type-date{text-align:left}
table.dataTable.lktab>tbody>tr{background:transparent}
.lkglobal{margin:6px 28px 0;font-size:12px;color:var(--text2)}
.lkglobal select{margin-left:5px;background:var(--bg);border:1px solid var(--line2);
  border-radius:4px;color:var(--text);padding:2px 6px;font:12px system-ui,sans-serif}
.tippy-box[data-theme~=lk]{background:var(--bg);border:1px solid var(--line2);
  border-radius:6px;color:var(--text)}
.tippy-box[data-theme~=lk]>.tippy-arrow{color:var(--text3)}
.lkbm{font:11px ui-monospace,Menlo,monospace;padding:2px 2px}
.lkbm>div{padding:2px 0}
.lkbm>div:nth-child(-n+2){font:12px system-ui,sans-serif}
.lkbm>div:nth-child(2){padding-bottom:5px;margin-bottom:3px;
  border-bottom:1px solid var(--line)}
"""
