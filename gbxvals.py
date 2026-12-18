"""Current GBX validators: every connector the relay is opening rounds for.

"On GBX" is read off the auction itself, not off handshakes: a connector is
current when a relay opened a round for it in the last CURRENT_H hours, and
its region is the relay that opened its latest round. Handshakes are not
used for either -- a connector can handshake with relays that never run its
rounds (the health bot's C7NL/Ledger false alarms of 11-17 came from that).

Sources, all cached:
  relay.mini_block_events_v2 round_opened  first / last round, relays,
                                           GBX slots in the last 24 h
  relay.connector_handshakes               connector version, Jito weight
  Stakewiz /validators                     name, stake, city, client version
  getEpochInfo + getLeaderSchedule         leader slots this epoch
Rounds are in the relay's store from 2026-10-06, so an earlier join shows
as "before 10-06".
"""

import datetime as dt
import html
import json
import threading
import time
import urllib.request

PATH = "/tech/gbx-validators"
CURRENT_H = 48             # a round in this many hours = on GBX now
HISTORY_D = 30             # also list connectors that stopped within this
DATA_START = "2026-10-06"  # first day of round data in the relay's store
STAKEWIZ = "https://api.stakewiz.com/validators"

_cache, _lock = {}, threading.Lock()


def _cached(key, fn, ttl):
    now = time.monotonic()
    with _lock:
        hit = _cache.get(key)
    if hit and now - hit[0] < ttl:
        return hit[1]
    val = fn()
    with _lock:
        _cache[key] = (now, val)
    return val


def region(instance):
    """Relay instance -> region, from its name (sol-relay-1-lat-fra,
    sol-relay-ovh-fr, sol-relay-tsw-tyo, sol-builder-lat-lon/relay, ...)."""
    s = (instance or "").lower()
    for key, name in (("fra", "FRA"), ("-fr", "FRA"), ("ams", "AMS"),
                      ("tyo", "TYO"), ("lon", "LON"), ("nyo", "NY"),
                      ("-ny", "NY")):
        if key in s:
            return name
    return "?"


def _rounds(rq):
    _, rows = rq(
        "SELECT connector_identity, instance_id, "
        " toString(min(timestamp)), toString(max(timestamp)), "
        " uniqExactIf(slot, timestamp > now() - INTERVAL 1 DAY) "
        "FROM relay.mini_block_events_v2 WHERE event = 'round_opened' "
        f"AND timestamp > toDateTime('{DATA_START}') "
        "GROUP BY 1, 2")
    return rows


def _handshakes(rq):
    _, rows = rq(
        "SELECT connector_identity, argMax(conn_version, timestamp), "
        " argMax(jito_tip_weight_bps, timestamp) "
        "FROM relay.connector_handshakes "
        "WHERE timestamp > now() - INTERVAL 30 DAY GROUP BY 1")
    return {r[0]: (r[1], r[2]) for r in rows}


def _stakewiz():
    req = urllib.request.Request(STAKEWIZ, headers={"User-Agent": "curl/8"})
    with urllib.request.urlopen(req, timeout=30) as resp:
        return {v.get("identity"): v for v in json.load(resp)}


def _rpc(url, method, params):
    body = json.dumps({"jsonrpc": "2.0", "id": 1, "method": method,
                       "params": params}).encode()
    req = urllib.request.Request(url, data=body, headers={
        "Content-Type": "application/json", "User-Agent": "curl/8"})
    with urllib.request.urlopen(req, timeout=30) as resp:
        got = json.load(resp)
    if "error" in got:
        raise RuntimeError(got["error"].get("message", "rpc error"))
    return got["result"]


def _leader_slots(rpc_url, idents):
    """{identity: leader slots in the current epoch}, plus the epoch."""
    info = _rpc(rpc_url, "getEpochInfo", [])
    epoch = info["epoch"]

    def go():
        out = {}
        for ident in idents:
            try:
                got = _rpc(rpc_url, "getLeaderSchedule",
                           [None, {"identity": ident}]) or {}
                out[ident] = len(got.get(ident) or [])
            except Exception:
                out[ident] = None
        return out
    return epoch, _cached(("leaders", epoch, tuple(sorted(idents))), go, 6 * 3600)


def collect(rq, rpc_url, names):
    """-> (current rows, recently stopped rows, epoch, notes). One row per
    connector identity, newest round first."""
    notes = []
    rows = _cached("rounds", lambda: _rounds(rq), 300)
    try:
        hs = _cached("handshakes", lambda: _handshakes(rq), 600)
    except Exception as exc:
        hs, _ = {}, notes.append(f"handshakes unavailable: {exc}")
    try:
        sw = _cached("stakewiz", _stakewiz, 6 * 3600)
    except Exception as exc:
        sw, _ = {}, notes.append(f"Stakewiz unavailable: {exc}")

    per = {}
    for ident, inst, first, last, s24 in rows:
        d = per.setdefault(ident, {"identity": ident, "first": first,
                                   "last": last, "relay": inst,
                                   "relays": {}, "slots24": 0})
        d["relays"][inst] = last
        d["slots24"] += int(s24 or 0)
        d["first"] = min(d["first"], first)
        if last > d["last"]:
            d["last"], d["relay"] = last, inst
    now = dt.datetime.now(dt.UTC).replace(tzinfo=None)
    cur_cut = (now - dt.timedelta(hours=CURRENT_H)).strftime("%Y-%m-%d %H:%M:%S")
    old_cut = (now - dt.timedelta(days=HISTORY_D)).strftime("%Y-%m-%d %H:%M:%S")
    current = [d for d in per.values() if d["last"] >= cur_cut]
    stopped = [d for d in per.values() if old_cut <= d["last"] < cur_cut]

    epoch = None
    try:
        epoch, lead = _leader_slots(rpc_url, [d["identity"] for d in current])
    except Exception as exc:
        lead = {}
        notes.append(f"leader schedule unavailable: {exc}")

    for d in current + stopped:
        v = sw.get(d["identity"]) or {}
        d["name"] = v.get("name") or names.get(d["identity"]) or ""
        d["stake"] = v.get("activated_stake")
        d["city"] = ", ".join(x for x in (v.get("ip_city"), v.get("ip_country")) if x)
        d["client_version"] = v.get("version") or ""
        d["vote"] = v.get("vote_identity") or ""
        d["region"] = region(d["relay"])
        ver, d["jito_bps"] = hs.get(d["identity"], ("", None))
        d["conn_version"] = _short_version(ver)
        d["leader_slots"] = lead.get(d["identity"])
        # other relays that ran its rounds in the current window
        d["other_relays"] = sorted(i for i, t in d["relays"].items()
                                   if i != d["relay"] and t >= cur_cut)
        d["joined"] = (d["first"][:10] if d["first"][:10] > DATA_START
                       else f"before {DATA_START[5:]}")
    current.sort(key=lambda d: (d["region"], -(d["stake"] or 0)))
    stopped.sort(key=lambda d: d["last"], reverse=True)
    return current, stopped, epoch, notes


def _short_version(v):
    """'v0.5.1+agave.4.5 (HEAD/77db8831c4...)' -> 'v0.5.1+agave.4.5 (77db8831)'."""
    head, _, rest = (v or "").partition(" (")
    ref = rest.rstrip(")").rsplit("/", 1)[-1][:8]
    return f"{head} ({ref})" if ref else head


CSV_COLS = [("identity", "identity"), ("name", "name"), ("region", "region"),
            ("relay", "relay"), ("other_relays", "also on"),
            ("joined", "joined GBX"), ("last", "last round (UTC)"),
            ("slots24", "GBX slots 24h"), ("leader_slots", "leader slots this epoch"),
            ("stake", "stake (SOL)"), ("city", "city"),
            ("conn_version", "connector"), ("client_version", "client"),
            ("jito_bps", "jito weight bps"), ("vote", "vote account")]


def _csv_val(d, k):
    v = d.get(k)
    if isinstance(v, list):
        return " ".join(v)
    if k == "stake" and v is not None:
        return f"{v:.0f}"
    return "" if v is None else str(v)


def _table(rows, tid):
    e = html.escape
    head = "".join(f"<th>{e(lbl)}</th>" for _k, lbl in CSV_COLS
                   if _k not in ("vote",))
    body = []
    for d in rows:
        cells = []
        for k, _lbl in CSV_COLS:
            if k == "vote":
                continue
            v = _csv_val(d, k)
            if k == "identity":
                cells.append(f'<td class="m" title="{e(v)}">{e(v[:8])}&hellip;'
                             f'<button type="button" class="gvcp" data-v="{e(v)}" '
                             'title="copy identity">&#10697;</button></td>')
            elif k == "stake":
                cells.append(f'<td class="n">{d["stake"]:,.0f}</td>'
                             if d.get("stake") is not None else "<td></td>")
            elif k in ("slots24", "leader_slots", "jito_bps"):
                cells.append(f'<td class="n">{e(v)}</td>')
            elif k == "last":
                cells.append(f'<td class="m">{e(v[:19])}</td>')
            else:
                cells.append(f"<td>{e(v)}</td>")
        body.append("<tr>" + "".join(cells) + "</tr>")
    csv = [[lbl for _k, lbl in CSV_COLS]] + [
        [_csv_val(d, k) if k != "last" else d["last"][:19] for k, _l in CSV_COLS]
        for d in rows]
    blob = json.dumps(csv).replace("</", "<\\/")
    return (f'<div class="gvtools"><button type="button" class="gvbtn" '
            f'data-t="{tid}" data-a="copy">copy as CSV</button>'
            f'<button type="button" class="gvbtn" data-t="{tid}" '
            f'data-a="file">download CSV</button></div>'
            f'<script type="application/json" id="{tid}">{blob}</script>'
            f'<div class="gvwrap"><table class="gvtab"><tr>{head}</tr>'
            f'{"".join(body)}</table></div>')


JS = r"""
(function(){
  function csv(rows){
    return rows.map(function(r){ return r.map(function(v){
      v = v == null ? '' : String(v);
      return /[",\n]/.test(v) ? '"' + v.replace(/"/g, '""') + '"' : v;
    }).join(','); }).join('\n') + '\n';
  }
  document.addEventListener('click', function(ev){
    var b = ev.target.closest && ev.target.closest('.gvbtn, .gvcp');
    if (!b) return;
    if (b.classList.contains('gvcp')) {
      navigator.clipboard.writeText(b.getAttribute('data-v'));
      b.textContent = '\u2713'; setTimeout(function(){ b.innerHTML = '&#10697;'; }, 900);
      return;
    }
    var text = csv(JSON.parse(document.getElementById(b.getAttribute('data-t')).textContent));
    if (b.getAttribute('data-a') === 'copy') {
      navigator.clipboard.writeText(text);
      var o = b.textContent; b.textContent = 'copied'; setTimeout(function(){ b.textContent = o; }, 1200);
      return;
    }
    var a = document.createElement('a');
    a.href = URL.createObjectURL(new Blob([text], {type: 'text/csv'}));
    a.download = b.getAttribute('data-t') + '_' + new Date().toISOString().slice(0, 10) + '.csv';
    document.body.appendChild(a); a.click(); a.remove();
  });
})();
"""

CSS = """
.gvsum{margin:14px 28px 4px;color:var(--text2);font-size:13px;line-height:1.6}
.gvsum b{color:var(--text)}
.gvh{margin:22px 28px 6px;font-size:15px}
.gvtools{margin:6px 28px;display:flex;gap:8px}
.gvbtn{background:var(--bg);border:1px solid var(--line2);color:var(--text2);border-radius:6px;
  font-size:12px;padding:3px 10px;cursor:pointer}
.gvbtn:hover{color:var(--accent);border-color:var(--accent)}
.gvwrap{margin:6px 28px 10px;overflow-x:auto}
.gvtab{border-collapse:collapse;font-size:12px;width:100%}
.gvtab th{text-align:left;color:var(--text3);font-size:10.5px;text-transform:uppercase;
  padding:6px 8px;border-bottom:1px solid var(--line2);white-space:nowrap}
.gvtab td{padding:5px 8px;border-bottom:1px solid var(--line);white-space:nowrap}
.gvtab td.n{text-align:right;font-variant-numeric:tabular-nums}
.gvtab td.m{font-family:'IBM Plex Mono',monospace;font-size:11.5px}
.gvcp{margin-left:4px;background:none;border:0;color:var(--text3);cursor:pointer;font-size:11px}
.gvcp:hover{color:var(--accent)}
.gvnote{margin:4px 28px;color:var(--warn, #c90);font-size:12px}
"""


def page(rq, rpc_url, names):
    try:
        current, stopped, epoch, notes = collect(rq, rpc_url, names)
    except Exception as exc:
        return f'<div class="gvnote">relay unavailable: {html.escape(str(exc)[:300])}</div>'
    by_region = {}
    for d in current:
        by_region[d["region"]] = by_region.get(d["region"], 0) + 1
    stake = sum(d["stake"] or 0 for d in current)
    out = [
        '<div class="gvsum">'
        f"<b>{len(current)}</b> validators on GBX now (a relay opened a round "
        f"for them in the last {CURRENT_H} h) &middot; "
        + " &middot; ".join(f"{r} <b>{n}</b>" for r, n in sorted(by_region.items()))
        + f" &middot; <b>{stake:,.0f}</b> SOL staked"
        + (f" &middot; epoch {epoch}" if epoch is not None else "")
        + "<br><span>Region = the relay that opened its latest round. "
        "Joined = its first round in the relay's store (kept from 2026-10-06). "
        "GBX slots 24h = distinct slots a relay opened rounds in. A validator "
        "that changed identity shows up as a new row; its old identity moves "
        "to the table below.</span></div>"]
    out += [f'<div class="gvnote">{html.escape(n)}</div>' for n in notes]
    out.append(_table(current, "gbx_validators"))
    if stopped:
        out.append(f'<h2 class="gvh">Stopped in the last {HISTORY_D} days '
                   f"({len(stopped)})</h2>")
        out.append(_table(stopped, "gbx_validators_stopped"))
    out.append(f"<script>{JS}</script>")
    return "".join(out)
