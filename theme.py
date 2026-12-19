"""Colours, light and dark. Since 2026-11-20 the palette is val-gbx-comp's
(warm neutrals, blue + Gravity orange); the token names below were laid
down for the BI dashboard's Streamlit theme and kept, so no page changed.

Every colour on every page is a CSS custom property defined here; no page
carries a literal colour. The values are Streamlit 1.52's own (read off its
frontend bundle, `static/js/index.*.js`: `colors`, `requiredThemeColors`, the
dark `genericColors`, `computeDerivedColors` and the chart palettes), so the
two dashboards render with the same palette:

  page / sidebar      bgColor / secondaryBg (white, #f0f2f6 | #0e1117, #262730)
  panels              bgMix = halfway between the two
  text                bodyText, and fadedText60 / fadedText40 for the quieter
  borders             fadedText05 / fadedText10 (bodyText at 10 / 20 %)
  good bad warn ...   {green,red,yellow,orange,blue,violet}TextColor, the
                      matching *Color for fills and *BackgroundColor for tints
  links / accent      blueTextColor (Streamlit's `link`)
  primary             #ff4b4b (focus, active nav, sliders)
  charts c0..c9       chartCategoricalColors (light and dark orders differ)

Light or dark follows the operating system, as Streamlit's "Use system
setting" does, unless this browser picked one with the sidebar toggle
(localStorage, like the BI dashboard's per-browser theme toggle).

Plotly cannot read CSS variables, so figures keep `var(--x)` strings and
`bbTheme.plot()` resolves them against the live theme before drawing, and
redraws every figure when the theme changes.
"""

# The palette of val-gbx-comp (the validator-vs-Gravity site on the same
# box): warm neutrals, one blue for focus and links, Gravity's orange as the
# second accent. `surface` is the card colour, a step off the page.
LIGHT = {
    "bg": "#f6f6f4", "bg1": "#f1f1ee", "bg2": "#eeeeea", "bg3": "#e4e4df",
    "surface": "#ffffff",
    # lines stay translucent (text at 8 / 13 / 24 %): opaque values here
    # made every Plotly label render washed out
    "line": "rgba(20,20,19,.08)", "line2": "rgba(20,20,19,.13)",
    "line3": "rgba(20,20,19,.24)",
    "text": "#141413", "text2": "#52514e", "text3": "#85847e",
    "on-color": "#ffffff", "primary": "#2a78d6",
    "hover": "rgba(20,20,19,.05)", "shadow": "rgba(0,0,0,.12)",
    "good": "#1e7a3c", "good-main": "#2f9e55",
    "good-bg": "rgba(47,158,85,.10)", "good-line": "rgba(47,158,85,.35)",
    "bad": "#c0392b", "bad-main": "#e0533f",
    "bad-bg": "rgba(224,83,63,.09)", "bad-line": "rgba(224,83,63,.35)",
    "warn": "#8a6508", "warn-main": "#e0a91b",
    "warn-bg": "rgba(224,169,27,.12)", "warn-line": "rgba(224,169,27,.5)",
    "orange": "#c4501d", "orange-main": "#eb6834",
    "orange-bg": "rgba(235,104,52,.10)", "orange-line": "rgba(235,104,52,.4)",
    "accent": "#1f63b8", "accent-main": "#2a78d6",
    "accent-bg": "rgba(42,120,214,.09)", "accent-line": "rgba(42,120,214,.38)",
    "violet": "#5b3f8c", "violet-main": "#7c4fd6",
    "violet-bg": "rgba(124,79,214,.1)", "violet-line": "rgba(124,79,214,.4)",
    # chart series: blue first, Gravity orange in the slot Titan's lines use
    "c0": "#2a78d6", "c1": "#8cbcf0", "c2": "#d6453d", "c3": "#f0a8a2",
    "c4": "#1f9a85", "c5": "#86d9b0", "c6": "#eb6834", "c7": "#f2c46b",
    "c8": "#6d4fc0", "c9": "#cfcdc6",
    "c0-a": "rgba(42,120,214,.3)", "c2-a": "rgba(214,69,61,.35)",
    "c4-a": "rgba(31,154,133,.35)", "c6-a": "rgba(235,104,52,.35)",
    "c6-b": "rgba(235,104,52,.6)", "c8-a": "rgba(109,79,192,.45)",
}

DARK = {
    "bg": "#141413", "bg1": "#181817", "bg2": "#272725", "bg3": "#30302d",
    "surface": "#1d1d1b",
    "line": "rgba(243,242,238,.09)", "line2": "rgba(243,242,238,.14)",
    "line3": "rgba(243,242,238,.26)",
    "text": "#f3f2ee", "text2": "#c3c2b7", "text3": "#8d8c84",
    "on-color": "#141413", "primary": "#3987e5",
    "hover": "rgba(243,242,238,.06)", "shadow": "rgba(0,0,0,.55)",
    "good": "#6fd08f", "good-main": "#2f9e55",
    "good-bg": "rgba(111,208,143,.14)", "good-line": "rgba(111,208,143,.4)",
    "bad": "#ff8a7a", "bad-main": "#e0533f",
    "bad-bg": "rgba(255,138,122,.14)", "bad-line": "rgba(255,138,122,.4)",
    "warn": "#f2d27a", "warn-main": "#e0a91b",
    "warn-bg": "rgba(242,210,122,.14)", "warn-line": "rgba(242,210,122,.4)",
    "orange": "#f29a6e", "orange-main": "#d95926",
    "orange-bg": "rgba(217,89,38,.16)", "orange-line": "rgba(217,89,38,.45)",
    "accent": "#6aa8f0", "accent-main": "#3987e5",
    "accent-bg": "rgba(57,135,229,.15)", "accent-line": "rgba(57,135,229,.45)",
    "violet": "#b79cf5", "violet-main": "#8b63e6",
    "violet-bg": "rgba(139,99,230,.18)", "violet-line": "rgba(139,99,230,.45)",
    "c0": "#5b9df0", "c1": "#2a6bc0", "c2": "#f08a80", "c3": "#c0443a",
    "c4": "#5fd0b4", "c5": "#1f9a85", "c6": "#f08a5d", "c7": "#f2c46b",
    "c8": "#9b7fe6", "c9": "#cfcdc6",
    "c0-a": "rgba(91,157,240,.3)", "c2-a": "rgba(240,138,128,.35)",
    "c4-a": "rgba(95,208,180,.35)", "c6-a": "rgba(240,138,93,.35)",
    "c6-b": "rgba(240,138,93,.6)", "c8-a": "rgba(155,127,230,.45)",
}

assert LIGHT.keys() == DARK.keys()


def _vars(d):
    return ";".join(f"--{k}:{v}" for k, v in d.items())


CSS = (
    f":root{{color-scheme:light;{_vars(LIGHT)}}}"
    "@media (prefers-color-scheme:dark){:root:not([data-theme=light])"
    f"{{color-scheme:dark;{_vars(DARK)}}}}}"
    f":root[data-theme=dark]{{color-scheme:dark;{_vars(DARK)}}}"
    "html,body{background:var(--bg);color:var(--text)}"
    "::selection{background:var(--accent-bg)}"
    ".sthemebtn{display:block;width:calc(100% - 20px);margin:0 10px 6px;"
    "padding:6px 10px;border:1px solid var(--line2);border-radius:8px;"
    "background:var(--bg);color:var(--text);font-size:12.5px;cursor:pointer;"
    "text-align:center}"
    ".sthemebtn:hover{border-color:var(--primary);color:var(--primary)}"
    ".stz{display:flex;gap:0;margin:0 10px 8px;border:1px solid var(--line2);"
    "border-radius:999px;overflow:hidden}"
    ".stzbtn{flex:1;background:transparent;border:0;color:var(--text3);font-size:11.5px;"
    "padding:3px 0;cursor:pointer}"
    ".stzbtn.on{background:var(--accent-bg, rgba(127,127,127,.15));color:var(--text);font-weight:600}"
    ".stzbtn:hover{color:var(--text)}"
    # Tom Select's stock stylesheet paints a white box; pages narrow it further
    ".ts-wrapper .ts-control,.ts-wrapper.single.input-active .ts-control,"
    ".ts-dropdown{background:var(--bg)!important;color:var(--text);border-color:var(--line2)}"
    ".ts-wrapper .ts-control input{color:var(--text)}"
    ".ts-dropdown .active{background:var(--hover);color:var(--text)}"
)

# Runs at the top of <body> (inside the sidebar markup), before anything that
# draws: applies a stored theme choice and defines bbTheme for the Plotly
# draw sites (ui.CHART_JS, health.HEALTH_JS, the rewards page).
HEAD_JS = r"""
(function(){
  var KEY = 'simbench_theme_v1', root = document.documentElement, plots = [], memo = {};
  try { var t = localStorage.getItem(KEY);
        if (t === 'light' || t === 'dark') root.setAttribute('data-theme', t); } catch (e) {}
  var mq = window.matchMedia ? matchMedia('(prefers-color-scheme: dark)') : null;
  function current(){
    return root.getAttribute('data-theme') || (mq && mq.matches ? 'dark' : 'light');
  }
  function tok(n){
    if (!(n in memo)) memo[n] = getComputedStyle(root).getPropertyValue(n).trim() || 'currentColor';
    return memo[n];
  }
  function resolve(v){
    if (typeof v === 'string')
      return v.indexOf('var(--') < 0 ? v
        : v.replace(/var\((--[a-z0-9-]+)\)/g, function(_, n){ return tok(n); });
    if (Array.isArray(v))
      return (v.length && typeof v[0] === 'number') ? v : v.map(resolve);
    if (v && typeof v === 'object') {
      var o = {}; for (var k in v) o[k] = resolve(v[k]); return o;
    }
    return v;
  }
  function redraw(){
    memo = {};
    plots.forEach(function(el){
      if (!el.isConnected || !window.Plotly) return;
      var s = el._bbSrc; Plotly.react(el, resolve(s[0]), resolve(s[1]), s[2]);
    });
    document.querySelectorAll('.sthemebtn').forEach(label);
    document.dispatchEvent(new CustomEvent('bbtheme', {detail: current()}));
  }
  function label(b){
    b.textContent = current() === 'dark' ? '☀️  Light mode' : '🌙  Dark mode';
  }
  window.bbTheme = {
    current: current, resolve: resolve, label: label,
    plot: function(el, data, layout, config){
      layout = Object.assign({}, layout);
      layout.font = Object.assign({family: 'IBM Plex Sans, system-ui, sans-serif'},
                                  layout.font || {});
      if (window.bbTz && bbTz.ist()) {
        data = bbTz.shiftDeep(data);
        layout = bbTz.shiftDeep(layout);
      }
      el._bbSrc = [data, layout, config];
      if (plots.indexOf(el) < 0) plots.push(el);
      return Plotly.newPlot(el, resolve(data), resolve(layout), config);
    },
    toggle: function(){
      var t = current() === 'dark' ? 'light' : 'dark';
      root.setAttribute('data-theme', t);
      try { localStorage.setItem(KEY, t); } catch (e) {}
      redraw();
    }
  };
  if (mq && mq.addEventListener) mq.addEventListener('change', function(){
    if (!root.getAttribute('data-theme')) redraw();
  });
  document.addEventListener('click', function(ev){
    if (ev.target.closest && ev.target.closest('.sthemebtn')) window.bbTheme.toggle();
  });
})();

// ---- UTC / IST -----------------------------------------------------------
// Every time the server writes is UTC. With IST picked (the sidebar switch,
// kept in this browser), the page shows them +05:30 instead: chart time axes
// through bbTheme.plot, and text through a pass over the page (and over every
// section that loads later) that rewrites three shapes --
//   2026-12-18 12:23:08(.123)   12-17 15:32(:08)   09:44:05(.067)
// -- and turns a "UTC" next to a rewritten time into "IST". A bare date is a
// UTC day bucket and stays; form inputs stay UTC because the server reads
// them as UTC; CSV downloads stay UTC.
(function(){
  var KEY = 'simbench_tz_v1', SHIFT = 330 * 60000;
  var mode = 'utc';
  try { mode = localStorage.getItem(KEY) === 'ist' ? 'ist' : 'utc'; } catch (e) {}
  var RE = /(?<![\w:.\-])(?:(\d{4})-(\d{2})-(\d{2})([ T])|(\d{2})-(\d{2}) )?(\d{2}):(\d{2})(?::(\d{2})(\.\d+)?)?(Z)?(?![\w:])/g;
  var p2 = function(n){ return (n < 10 ? '0' : '') + n; };
  function shiftOne(m, Y, Mo, D, sep, mo2, d2, H, Mi, S, frac, z){
    var hasDate = !!Y, hasMd = !!mo2;
    if (!hasDate && !hasMd && S === undefined) return m;     // bare HH:MM: too ambiguous
    var h = +H, mi = +Mi, s = S === undefined ? 0 : +S;
    if (h > 23 || mi > 59 || s > 59) return m;
    var y = hasDate ? +Y : 2000, mon = hasDate ? +Mo : hasMd ? +mo2 : 1,
        day = hasDate ? +D : hasMd ? +d2 : 1;
    if (mon < 1 || mon > 12 || day < 1 || day > 31) return m;
    var t = new Date(Date.UTC(y, mon - 1, day, h, mi, s) + SHIFT);
    var hm = p2(t.getUTCHours()) + ':' + p2(t.getUTCMinutes())
             + (S === undefined ? '' : ':' + p2(t.getUTCSeconds()) + (frac || ''));
    if (hasDate) return t.getUTCFullYear() + '-' + p2(t.getUTCMonth() + 1) + '-'
                        + p2(t.getUTCDate()) + sep + hm;
    if (hasMd) return p2(t.getUTCMonth() + 1) + '-' + p2(t.getUTCDate()) + ' ' + hm;
    return hm;
  }
  function shiftStr(v){
    return typeof v === 'string' ? v.replace(RE, shiftOne) : v;
  }
  // chart data: only full date-times (a category axis of plain labels is left)
  var FULL = /^\d{4}-\d{2}-\d{2}[ T]\d{2}:\d{2}/;
  function shiftDeep(v){
    if (typeof v === 'string') return FULL.test(v) ? shiftStr(v) : v;
    if (Array.isArray(v)) return v.map(shiftDeep);
    if (v && typeof v === 'object') {
      var o = {}; for (var k in v) o[k] = shiftDeep(v[k]); return o;
    }
    return v;
  }
  var SKIP = {SCRIPT: 1, STYLE: 1, TEXTAREA: 1, INPUT: 1, SELECT: 1, OPTION: 1,
              CODE: 1, PRE: 1};
  function skipped(el){
    if (el && el.closest && el.closest('.tzok')) return false;   // opted in (e.g. a deploy list)
    for (; el && el !== document.body; el = el.parentElement) {
      if (SKIP[el.tagName] || el.tagName === 'FORM' || el.tagName === 'svg'
          || (el.classList && (el.classList.contains('notz') || el.classList.contains('uplot'))))
        return true;
    }
    return false;
  }
  var UTC = /\bUTC\b/g;
  function convert(root){
    if (mode !== 'ist' || !root) return;
    var touched = [], w = document.createTreeWalker(root, NodeFilter.SHOW_TEXT), n, nodes = [];
    while ((n = w.nextNode())) nodes.push(n);
    nodes.forEach(function(t){
      if (t.__tz || skipped(t.parentElement)) return;
      var v = t.nodeValue, nv = v.replace(RE, shiftOne);
      if (nv !== v) {
        t.nodeValue = nv.replace(UTC, 'IST');
        var box = t.parentElement && t.parentElement.closest('p,div,td,th,li,h1,h2,h3,section');
        if (box) touched.push(box);
      } else if (/^\s*\(?UTC\)?[\s,.:]*$/.test(v) || /\(UTC[,)]/.test(v)) {
        t.nodeValue = v.replace(UTC, 'IST');
      }
      t.__tz = 1;
    });
    // a "UTC" in the same block as a converted time
    touched.forEach(function(box){
      var w2 = document.createTreeWalker(box, NodeFilter.SHOW_TEXT), m;
      while ((m = w2.nextNode()))
        if (!skipped(m.parentElement) && UTC.test(m.nodeValue))
          m.nodeValue = m.nodeValue.replace(UTC, 'IST');
    });
    if (root.querySelectorAll) root.querySelectorAll('[title]').forEach(function(el){
      if (el.__tzt || skipped(el)) return;
      var v = el.getAttribute('title'), nv = v.replace(RE, shiftOne);
      if (nv !== v) el.setAttribute('title', nv.replace(UTC, 'IST'));
      el.__tzt = 1;
    });
  }
  window.bbTz = {
    ist: function(){ return mode === 'ist'; }, shiftStr: shiftStr,
    shiftDeep: shiftDeep, convert: convert,
    set: function(m){
      try { localStorage.setItem(KEY, m); } catch (e) {}
      cookie(m);
      location.reload();
    }
  };
  // the server needs the zone too (where "today" starts), as a cookie
  function cookie(m){
    document.cookie = 'simbench_tz=' + m + '; Path=/; Max-Age=31536000; SameSite=Lax';
  }
  if ((document.cookie.match(/(?:^|; )simbench_tz=(\w+)/) || [])[1] !== mode) cookie(mode);
  function start(){
    convert(document.body);
    document.querySelectorAll('.stzbtn').forEach(function(b){
      b.classList.toggle('on', b.getAttribute('data-tz') === mode); });
    if (mode === 'ist' && window.MutationObserver)
      new MutationObserver(function(muts){
        muts.forEach(function(mu){
          mu.addedNodes.forEach(function(nd){
            if (nd.nodeType === 1) convert(nd);
            else if (nd.nodeType === 3 && nd.parentElement) convert(nd.parentElement);
          });
        });
      }).observe(document.body, {childList: true, subtree: true});
  }
  if (document.readyState === 'loading') document.addEventListener('DOMContentLoaded', start);
  else start();
  document.addEventListener('click', function(ev){
    var b = ev.target.closest && ev.target.closest('.stzbtn');
    if (b && b.getAttribute('data-tz') !== mode) bbTz.set(b.getAttribute('data-tz'));
  });
})();
"""
