"""Admin: every store this dashboard reads, whether it answers, and a way to
change its credentials.

Security model:
  * The page and its actions need HTTP Basic auth with ADMIN_PASSWORD (from
    .env). Without ADMIN_PASSWORD set the page is off.
  * Secrets never go back to the browser: a password or token shows as
    "set" / "not set", a URL shows scheme://host:port/path with any user
    info and query string removed (an RPC URL can carry its key there).
  * Actions are JSON POSTs whose Origin must be this host, so another site
    cannot submit them with the browser's cached Basic credentials.
  * A save backs .env up first (.env.bak.<UTC time>, mode 600), rewrites it
    atomically (mode 600), and appends who / when / which keys -- never the
    values -- to cache/admin_audit.log.
  * Most modules read their settings once at import, so a change takes effect
    after a restart; the page restarts the process in place (os.execv with
    the new environment).

This repo is public: nothing here carries a credential.
"""

import base64
import concurrent.futures as cf
import datetime as dt
import hmac
import html
import json
import os
import re
import sys
import threading
import time
import urllib.error
import urllib.parse
import urllib.request

PATH = "/system/admin"
HERE = os.path.dirname(os.path.abspath(__file__))
ENV_PATH = os.path.join(HERE, ".env")
AUDIT_PATH = os.path.join(HERE, "cache", "admin_audit.log")
PROBE_TIMEOUT_S = 6        # a dead store must not hold the page
SECRET = ("PASS", "PASSWORD", "TOKEN", "KEY", "SECRET")


def _is_secret(key):
    return any(key.endswith(s) or f"_{s}_" in key for s in SECRET) or key == "SOLANA_RPC"


# ------------------------------------------------------------------ stores
#
# One entry per store. `keys` are the .env names, in form order. `probe`
# is what "test" runs: a cheap read that also says how fresh the store is.
# `deprecated`, when set, is shown in place of a green light even if the
# store still answers.

def _ch_fresh(table, col, extra=""):
    return (f"SELECT toString(max({col})) FROM {table} "
            f"WHERE {col} > now() - INTERVAL 1 HOUR {extra}")


STORES = [
    dict(id="ch", name="Builder ClickHouse (block_builder)", kind="ch",
         keys=["CH_URL", "CH_USER", "CH_PASS", "CH_DB"],
         defaults={"CH_DB": "block_builder"},
         probe=_ch_fresh("bifrost_events", "ts"),
         used="perf, builder accuracy, offer timelines, searcher bundles, "
              "order lookup, slot analysis"),
    dict(id="relay_ch", name="Relay store, direct (partner login)", kind="ch",
         keys=["RELAY_CH_URL", "RELAY_CH_USER", "RELAY_CH_PASS"],
         probe=_ch_fresh("relay.mini_block_events_v2", "timestamp"),
         used="perf (win rate, auction), accuracy, offer timelines, "
              "gbx validators -- preferred over Grafana when set"),
    dict(id="relay_grafana", name="Relay store via Grafana", kind="grafana",
         keys=["RELAY_URL", "RELAY_USER", "RELAY_PASS", "RELAY_DS_UID"],
         probe=_ch_fresh("relay.mini_block_events_v2", "timestamp"),
         used="fallback for the relay store; the only path to the solana db "
              "(block_summary, slot_info). The datasource uid re-resolves "
              "itself if it goes stale"),
    dict(id="relayer", name="Relayer ClickHouse (our txn-router)", kind="ch",
         keys=["RELAYER_URL", "RELAYER_USER", "RELAYER_PASS", "RELAYER_DB"],
         defaults={"RELAYER_DB": "relayer"},
         probe=_ch_fresh("validator_packet_events", "created_at"),
         used="order lookup, accuracy (packet bytes), searcher bundles "
              "(broadcaster ingress)"),
    dict(id="quant", name="Quant ClickHouse (db_sync, landed txs)", kind="ch",
         keys=["QUANT_CH_URL", "QUANT_CH_USER", "QUANT_CH_PASS", "QUANT_CH_DB"],
         probe="SELECT 'reachable'",
         used="order lookup, specific val comparison"),
    dict(id="rewards", name="Rewards ClickHouse (per-day scalars)", kind="ch",
         keys=["REWARDS_CH_URL", "REWARDS_CH_USER", "REWARDS_CH_PASS",
               "REWARDS_CH_DB"],
         probe="SELECT 'reachable'",
         used="gbx reward numbers (falls back to rewards_daily.json)"),
    dict(id="influx", name="InfluxDB (simulator sim-*)", kind="influx",
         keys=["INFLUX_HOSTS", "INFLUX_PORT", "INFLUX_DB", "INFLUX_USER",
               "INFLUX_PASS"],
         defaults={"INFLUX_PORT": "8086", "INFLUX_DB": "solana"},
         probe='SELECT last("body_us") FROM "sim-commit" WHERE time > now() - 1h',
         used="perf (simulator timings, deploy markers), performance history"),
    dict(id="clickstack", name="ClickStack (builder logs)", kind="ch",
         keys=["CLICKSTACK_URL", "CLICKSTACK_USER", "CLICKSTACK_PASS"],
         probe=_ch_fresh("default.otel_logs", "Timestamp",
                         "AND ServiceName LIKE 'ASTRALANE_%'"),
         used="perf (deploy markers with build hashes, panics), slot analysis "
              "logs"),
    dict(id="otel_old", name="Old ClickStack (OTEL_*)", kind="ch",
         keys=["OTEL_URL", "OTEL_USER", "OTEL_PASS", "OTEL_DB"],
         probe=_ch_fresh("otel_logs", "Timestamp"),
         deprecated="unreachable since 2026-11-30; everything reads "
                    "CLICKSTACK_* now and only falls back to these when "
                    "CLICKSTACK_URL is empty",
         used="nothing while CLICKSTACK_URL is set"),
    dict(id="rpc", name="Solana RPC", kind="rpc", keys=["SOLANA_RPC"],
         used="accuracy (getBlock), gbx validators (leader schedule), lookup"),
    dict(id="github", name="GitHub (PR titles on deploy markers)", kind="github",
         keys=["GITHUB_TOKEN"],
         used="perf: turns a deployed build hash into its PR number and "
              "title; read access to Astralane/block-builder and "
              "builder-simulation-rpc"),
    dict(id="slack", name="Slack (#bb-alerts panics)", kind="slack",
         keys=["SLACK_BOT_TOKEN", "BB_ALERTS_CHANNEL"],
         used="perf panics, second choice after ClickStack"),
    dict(id="dune", name="Dune", kind="dune", keys=["DUNE_API_KEY", "DUNE_QUERY_ID"],
         used="gbx reward numbers refresh"),
]


def _deployment_stores():
    """Per-deployment stores (DEPLOY_<NAME>_CH_* / _OTEL_*) for every name in
    DEPLOYMENTS that has one set."""
    out = []
    for name in [n.strip() for n in os.environ.get("DEPLOYMENTS", "").split(",")
                 if n.strip()]:
        k = f"DEPLOY_{name.upper()}_"
        if os.environ.get(k + "CH_URL"):
            out.append(dict(
                id=f"dep_{name}_ch", name=f"Deployment '{name}': own ClickHouse",
                kind="ch", keys=[k + "CH_URL", k + "CH_USER", k + "CH_PASS", k + "CH_DB"],
                probe="SELECT 'reachable'",
                deprecated=("the mock's own store, unreachable since "
                            "2026-10-17; the mock writes to the builder "
                            "ClickHouse now") if name.lower() == "mock" else None,
                used=f"pages opened with dep={name}"))
        if os.environ.get(k + "OTEL_URL"):
            out.append(dict(
                id=f"dep_{name}_otel", name=f"Deployment '{name}': own ClickStack",
                kind="ch", keys=[k + "OTEL_URL", k + "OTEL_USER", k + "OTEL_PASS",
                                 k + "OTEL_DB"],
                probe="SELECT 'reachable'",
                deprecated=("dead since 2026-10-17" if name.lower() == "mock"
                            else None),
                used=f"slot analysis logs with dep={name}"))
    return out


def stores():
    return STORES + _deployment_stores()


def _store(sid):
    return next((s for s in stores() if s["id"] == sid), None)


# ------------------------------------------------------------------ probes

def _val(store, values, key):
    v = values.get(key)
    if v is None or v == "":
        v = os.environ.get(key, "") or (store.get("defaults") or {}).get(key, "")
    return v


def _probe(store, values=None):
    """-> {ok, detail, ms}. `values` override the environment (a test of
    values not saved yet)."""
    values = values or {}
    g = lambda i: _val(store, values, store["keys"][i]) if i < len(store["keys"]) else ""
    t0 = time.monotonic()
    try:
        kind = store["kind"]
        if not g(0):
            return {"ok": None, "detail": "not configured", "ms": None}
        if kind == "ch":
            detail = _ch(g(0), g(1), g(2), g(3), store.get("probe") or "SELECT 1")
        elif kind == "grafana":
            detail = _grafana(g(0), g(1), g(2), g(3), store["probe"])
        elif kind == "influx":
            detail = _influx(g(0), g(1), g(2), g(3), g(4), store["probe"])
        elif kind == "rpc":
            detail = "slot " + str(_post_json(g(0), {"jsonrpc": "2.0", "id": 1,
                                                     "method": "getSlot"})["result"])
        elif kind == "github":
            got = _get_json("https://api.github.com/repos/Astralane/block-builder",
                            {"Authorization": "Bearer " + g(0),
                             "Accept": "application/vnd.github+json"})
            detail = "reads " + got.get("full_name", "?")
        elif kind == "slack":
            got = _post_json("https://slack.com/api/auth.test", {},
                             {"Authorization": "Bearer " + g(0)})
            if not got.get("ok"):
                raise RuntimeError(got.get("error", "auth failed"))
            detail = f"bot of {got.get('team', '?')}"
        elif kind == "dune":
            qid = g(1) or "0"
            _get_json(f"https://api.dune.com/api/v1/query/{int(qid)}/results?limit=1",
                      {"X-Dune-API-Key": g(0)})
            detail = "key accepted"
        else:
            detail = "no test for this kind"
        return {"ok": True, "detail": detail, "ms": round((time.monotonic() - t0) * 1000)}
    except Exception as exc:
        msg = str(exc)
        for k in store["keys"]:                     # never echo a secret back
            v = _val(store, values, k)
            if v and _is_secret(k):
                msg = msg.replace(v, "***")
        return {"ok": False, "detail": msg[:240],
                "ms": round((time.monotonic() - t0) * 1000)}


def _ch(url, user, password, db, sql):
    q = {"default_format": "TabSeparated"}
    if db:
        q["database"] = db
    req = urllib.request.Request(
        url.rstrip("/") + "/?" + urllib.parse.urlencode(q), data=sql.encode(),
        headers={"X-ClickHouse-User": user, "X-ClickHouse-Key": password})
    try:
        with urllib.request.urlopen(req, timeout=PROBE_TIMEOUT_S) as resp:
            out = resp.read().decode("utf-8", "replace").strip()
    except urllib.error.HTTPError as exc:
        raise RuntimeError(f"HTTP {exc.code}: "
                           + exc.read().decode("utf-8", "replace")[:200]) from None
    return _freshness(out)


def _freshness(out):
    """'2026-12-18 12:23:08' -> 'newest row 41 s ago'; anything else as is."""
    m = re.match(r"(\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2})", out or "")
    if not m:
        return out[:80] if out else "answered (no rows in the last hour)"
    if m.group(1).startswith("1970"):
        return "answered, but no rows in the last hour"
    t = dt.datetime.strptime(m.group(1), "%Y-%m-%d %H:%M:%S").replace(tzinfo=dt.UTC)
    age = (dt.datetime.now(dt.UTC) - t).total_seconds()
    return f"newest row {int(age)} s ago" if age < 5400 else f"newest row {age / 3600:.1f} h ago"


def _grafana(url, user, password, uid, sql):
    tok = base64.b64encode(f"{user}:{password}".encode()).decode()
    body = json.dumps({"queries": [{
        "refId": "A", "format": 1,
        "datasource": {"type": "grafana-clickhouse-datasource", "uid": uid},
        "rawSql": sql}], "from": "now-1h", "to": "now"}).encode()
    req = urllib.request.Request(url.rstrip("/") + "/api/ds/query", data=body, headers={
        "Content-Type": "application/json", "Authorization": "Basic " + tok,
        "User-Agent": "simbench/1.0"})
    try:
        with urllib.request.urlopen(req, timeout=PROBE_TIMEOUT_S) as resp:
            got = json.load(resp)
    except urllib.error.HTTPError as exc:
        raise RuntimeError(f"HTTP {exc.code}: "
                           + exc.read().decode("utf-8", "replace")[:200]) from None
    res = got.get("results", {}).get("A", {})
    if res.get("error"):
        raise RuntimeError(res["error"][:200])
    vals = ((res.get("frames") or [{}])[0].get("data") or {}).get("values") or [[None]]
    return _freshness(str((vals[0] or [""])[0] or ""))


def _influx(hosts, port, db, user, password, q):
    last = None
    for host in [h.strip() for h in hosts.split(",") if h.strip()]:
        body = urllib.parse.urlencode({"db": db or "solana", "q": q}).encode()
        req = urllib.request.Request(f"http://{host}:{port or 8086}/query", data=body)
        if user or password:
            req.add_header("Authorization", "Basic " + base64.b64encode(
                f"{user}:{password}".encode()).decode())
        try:
            with urllib.request.urlopen(req, timeout=PROBE_TIMEOUT_S) as resp:
                got = json.load(resp)["results"][0]
        except Exception as exc:
            last = exc
            continue
        if "error" in got:
            raise RuntimeError(got["error"])
        ser = got.get("series") or []
        if not ser:
            return f"{host}: answered, no sim-commit in the last hour"
        t = dt.datetime.strptime(str(ser[0]["values"][0][0])[:19],
                                 "%Y-%m-%dT%H:%M:%S").replace(tzinfo=dt.UTC)
        age = (dt.datetime.now(dt.UTC) - t).total_seconds()
        return f"{host}: newest sim-commit {int(age)} s ago"
    raise RuntimeError(f"no host answered ({last})")


def _post_json(url, payload, headers=None):
    req = urllib.request.Request(url, data=json.dumps(payload).encode(), headers={
        "Content-Type": "application/json", "User-Agent": "simbench/1.0",
        **(headers or {})})
    with urllib.request.urlopen(req, timeout=PROBE_TIMEOUT_S) as resp:
        return json.load(resp)


def _get_json(url, headers=None):
    req = urllib.request.Request(url, headers={"User-Agent": "simbench/1.0",
                                               **(headers or {})})
    try:
        with urllib.request.urlopen(req, timeout=PROBE_TIMEOUT_S) as resp:
            return json.load(resp)
    except urllib.error.HTTPError as exc:
        raise RuntimeError(f"HTTP {exc.code}") from None


_status = {"at": 0.0, "v": {}}
_status_lock = threading.Lock()


def status(fresh=False):
    with _status_lock:
        if not fresh and time.monotonic() - _status["at"] < 60 and _status["v"]:
            return _status["v"]
    ss = stores()
    with cf.ThreadPoolExecutor(max_workers=8) as ex:
        got = dict(zip([s["id"] for s in ss], ex.map(_probe, ss)))
    with _status_lock:
        _status.update(at=time.monotonic(), v=got)
    return got


# ------------------------------------------------------------------ .env

_SAFE = re.compile(r"^[A-Za-z0-9_./:@%+=,\-]*$")


def _shell_value(v):
    """deploy.sh loads .env with `set -a; . ./.env`, so a value must survive
    the shell: plain when it is plainly safe, else single-quoted."""
    return v if _SAFE.match(v) else "'" + v.replace("'", "'\\''") + "'"


def write_env(updates, path=ENV_PATH):
    """Back .env up, then rewrite it with `updates` applied (existing lines
    replaced in place, new keys appended). Returns the backup's name."""
    with open(path) as fh:
        lines = fh.read().splitlines()
    stamp = dt.datetime.now(dt.UTC).strftime("%Y%m%d-%H%M%S")
    backup = f"{path}.bak.{stamp}-admin"
    with open(backup, "w") as fh:
        fh.write("\n".join(lines) + "\n")
    os.chmod(backup, 0o600)
    left = dict(updates)
    out = []
    for ln in lines:
        m = re.match(r"^\s*(?:export\s+)?([A-Z0-9_]+)=", ln)
        if m and m.group(1) in left:
            out.append(f"{m.group(1)}={_shell_value(left.pop(m.group(1)))}")
        else:
            out.append(ln)
    if left:
        out.append(f"# added from {PATH} {stamp}")
        out += [f"{k}={_shell_value(v)}" for k, v in left.items()]
    tmp = path + ".tmp"
    with open(tmp, "w") as fh:
        fh.write("\n".join(out) + "\n")
    os.chmod(tmp, 0o600)
    os.replace(tmp, path)
    return os.path.basename(backup)


def audit(ip, action, sid, keys):
    os.makedirs(os.path.dirname(AUDIT_PATH), exist_ok=True)
    with open(AUDIT_PATH, "a") as fh:
        fh.write(json.dumps({"at": dt.datetime.now(dt.UTC).isoformat(timespec="seconds"),
                             "ip": ip, "action": action, "store": sid,
                             "keys": sorted(keys)}) + "\n")


def restart_soon(delay=1.0):
    """Re-exec this process with the (updated) environment once the reply
    has gone out. Same pid, same arguments; the server socket is
    close-on-exec, so the new process binds the port again."""
    def go():
        time.sleep(delay)
        os.execv(sys.executable, [sys.executable] + sys.argv)
    threading.Thread(target=go, daemon=True).start()


# ------------------------------------------------------------------ auth

def enabled():
    return bool(os.environ.get("ADMIN_PASSWORD"))


def authorized(header):
    """Basic auth, any user name, password = ADMIN_PASSWORD."""
    want = os.environ.get("ADMIN_PASSWORD", "")
    if not want or not header or not header.startswith("Basic "):
        return False
    try:
        _user, _, given = base64.b64decode(header[6:]).decode().partition(":")
    except Exception:
        return False
    return hmac.compare_digest(given.encode(), want.encode())


def same_origin(headers):
    host = headers.get("Host", "")
    src = headers.get("Origin") or headers.get("Referer") or ""
    return bool(host) and urllib.parse.urlparse(src).netloc == host


def handle_post(action, body, ip):
    """-> (http code, json-able dict). action = test | save | restart."""
    if action == "restart":
        audit(ip, "restart", "", [])
        restart_soon()
        return 200, {"ok": True, "detail": "restarting"}
    sid = str(body.get("store") or "")
    st = _store(sid)
    if not st:
        return 404, {"error": "unknown store"}
    vals = {k: str(v) for k, v in (body.get("values") or {}).items()
            if k in st["keys"] and v is not None}
    if any("\n" in v or "\r" in v for v in vals.values()):
        return 400, {"error": "a value may not contain a line break"}
    if action == "test":
        return 200, _probe(st, vals)
    if action == "save":
        changes = {k: v for k, v in vals.items() if v != "" or not _is_secret(k)}
        changes = {k: v for k, v in changes.items() if v != os.environ.get(k, "")}
        if not changes:
            return 200, {"ok": True, "detail": "nothing changed"}
        res = _probe(st, vals)
        if not res["ok"] and not body.get("force"):
            return 409, {"error": "the new values failed their test: "
                                  + res["detail"] + " (save anyway to keep them)"}
        backup = write_env(changes)
        os.environ.update(changes)
        audit(ip, "save", sid, changes.keys())
        with _status_lock:
            _status["at"] = 0.0
        return 200, {"ok": True, "detail": f"saved ({', '.join(sorted(changes))}); "
                                           f"backup {backup}. Restart to apply.",
                     "test": res}
    return 404, {"error": "unknown action"}


# ------------------------------------------------------------------ page

def _show(key, v):
    if not v:
        return '<span class="dim">not set</span>'
    if _is_secret(key):
        return "set"
    if key.endswith(("_URL", "_HOSTS")) or "://" in v:
        parts = []
        for one in v.split(","):
            u = urllib.parse.urlparse(one.strip())
            parts.append(f"{u.scheme}://{u.hostname or ''}"
                         f"{':' + str(u.port) if u.port else ''}{u.path}"
                         if u.scheme else one.strip())
        return html.escape(", ".join(parts))
    return html.escape(v)


def page(fresh=False):
    if not enabled():
        return ('<div class="adm"><p>The admin page is off: set '
                "<code>ADMIN_PASSWORD</code> in the box's .env and restart.</p></div>")
    st = status(fresh)
    rows = []
    for s in stores():
        r = st.get(s["id"]) or {"ok": None, "detail": "", "ms": None}
        if s.get("deprecated"):
            light, word = "dep", "deprecated"
        elif r["ok"] is None:
            light, word = "off", "not configured"
        else:
            light, word = ("ok", "ok") if r["ok"] else ("bad", "failing")
        fields = []
        for k in s["keys"]:
            cur = os.environ.get(k, "")
            sec = _is_secret(k)
            fields.append(
                f'<label><span>{html.escape(k)}</span>'
                f'<input name="{html.escape(k)}" type="{"password" if sec else "text"}" '
                f'autocomplete="off" placeholder="{"unchanged" if sec else ""}" '
                f'value="{"" if sec else html.escape(cur)}">'
                f'<em>now: {_show(k, cur)}</em></label>')
        rows.append(
            f'<div class="admst" data-id="{html.escape(s["id"])}">'
            f'<div class="admh"><span class="admlight {light}">{word}</span>'
            f'<b>{html.escape(s["name"])}</b>'
            f'<span class="dim">{html.escape(r["detail"] or "")}'
            f'{f" &middot; {r["ms"]} ms" if r["ms"] is not None else ""}</span>'
            '<button type="button" class="admedit">change</button></div>'
            f'<div class="admused dim">used by: {html.escape(s["used"])}'
            + (f'<br><b class="admdep">deprecated:</b> {html.escape(s["deprecated"])}'
               if s.get("deprecated") else "")
            + f'</div><form class="admform" hidden>{"".join(fields)}'
            '<div class="admbtns"><button type="button" data-a="test">test these values</button>'
            '<button type="button" data-a="save">save to .env</button>'
            '<label class="admforce"><input type="checkbox" name="__force"> save even if the test fails</label>'
            '</div><div class="admres"></div></form></div>')
    return (
        '<div class="adm">'
        '<div class="admtop"><span>Every store the dashboard reads, tested now '
        '(cached 60 s). Passwords and tokens are never shown; leave a password '
        'field empty to keep it. A save backs .env up, writes it, and logs which '
        'keys changed (not their values). Settings are read at start-up, so '
        'restart to apply.</span>'
        f'<a class="admbtn" href="{PATH}?fresh=1">re-test all</a>'
        '<button type="button" class="admbtn" id="admrestart">restart the dashboard</button>'
        '</div>' + "".join(rows) + "</div>"
        f"<script>{JS}</script>")


JS = r"""
(function(){
  var base = '""" + PATH + r"""';
  function post(action, payload){
    return fetch(base + '/' + action, {method: 'POST', credentials: 'same-origin',
      headers: {'Content-Type': 'application/json'}, body: JSON.stringify(payload)})
      .then(function(r){ return r.json().then(function(j){ j.__code = r.status; return j; }); });
  }
  document.addEventListener('click', function(ev){
    var e = ev.target.closest && ev.target.closest('.admedit');
    if (e) { var f = e.closest('.admst').querySelector('.admform'); f.hidden = !f.hidden; return; }
    var b = ev.target.closest && ev.target.closest('.admbtns button');
    if (b) {
      var st = b.closest('.admst'), form = st.querySelector('.admform'), out = st.querySelector('.admres');
      var vals = {};
      form.querySelectorAll('input[name]').forEach(function(i){
        if (i.name !== '__force') vals[i.name] = i.value; });
      var a = b.getAttribute('data-a');
      out.textContent = a === 'test' ? 'testing\u2026' : 'saving\u2026';
      post(a, {store: st.getAttribute('data-id'), values: vals,
               force: form.querySelector('input[name=__force]').checked})
        .then(function(j){
          out.className = 'admres ' + ((j.ok || (j.__code === 200 && !j.error)) ? 'good' : 'bad');
          out.textContent = j.error || ((j.ok ? 'ok: ' : 'failed: ') + (j.detail || '')
                                        + (j.ms != null ? ' (' + j.ms + ' ms)' : ''));
        }).catch(function(err){ out.className = 'admres bad'; out.textContent = String(err); });
      return;
    }
    if (ev.target.id === 'admrestart') {
      if (!confirm('Restart the dashboard now? Pages reload in a few seconds.')) return;
      post('restart', {}).then(function(){
        ev.target.textContent = 'restarting\u2026';
        setTimeout(function(){ location.href = base; }, 6000);
      });
    }
  });
})();
"""

CSS = """
.adm{margin:14px 28px}
.admtop{display:flex;gap:10px;align-items:center;flex-wrap:wrap;color:var(--text2);
  font-size:12.5px;margin-bottom:12px}
.admtop span{flex:1 1 420px}
.admbtn,.admedit,.admbtns button{background:var(--bg);border:1px solid var(--line2);
  color:var(--text2);border-radius:6px;font-size:12px;padding:3px 10px;cursor:pointer;
  text-decoration:none}
.admbtn:hover,.admedit:hover,.admbtns button:hover{color:var(--accent);border-color:var(--accent)}
.admst{border:1px solid var(--line);border-radius:10px;padding:10px 12px;margin-bottom:8px}
.admh{display:flex;gap:10px;align-items:baseline;flex-wrap:wrap}
.admh .dim{flex:1;font-size:12px}
.admused{font-size:11.5px;margin-top:4px}
.admdep{color:var(--warn, #c90)}
.admlight{font-size:10.5px;padding:1px 7px;border-radius:9px;border:1px solid var(--line2)}
.admlight.ok{color:var(--good, #2a7);border-color:var(--good, #2a7)}
.admlight.bad{color:var(--bad, #d55);border-color:var(--bad, #d55)}
.admlight.dep{color:var(--warn, #c90);border-color:var(--warn, #c90)}
.admlight.off{color:var(--text3)}
.admform{margin-top:10px;display:grid;gap:6px}
.admform label{display:grid;grid-template-columns:200px minmax(200px,420px) 1fr;gap:8px;
  align-items:center;font-size:12px}
.admform input[type=text],.admform input[type=password]{font-family:'IBM Plex Mono',monospace;
  font-size:12px;padding:3px 6px;background:var(--bg);color:var(--text);
  border:1px solid var(--line2);border-radius:5px}
.admform em{font-style:normal;color:var(--text3);font-size:11px}
.admbtns{display:flex;gap:8px;align-items:center;margin-top:4px}
.admforce{display:flex !important;gap:6px;font-size:11.5px;color:var(--text3)}
.admres{font-size:12px}
.admres.good{color:var(--good, #2a7)}
.admres.bad{color:var(--bad, #d55)}
"""
