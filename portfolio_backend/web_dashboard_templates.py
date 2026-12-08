from __future__ import annotations


DECISION_RESPONSE_JS = """
async function readDecisionLabResponse(response){
  if (!response.ok) {
    const fallback = response.status === 504
      ? "Decision Lab took too long to respond. Please retry; stored portfolio data is preserved."
      : `Decision Lab request failed (HTTP ${response.status}). Please retry.`;
    let error = fallback;
    try {
      const payload = await response.json();
      if (payload.error) error = payload.error;
    } catch (_) { /* Gateways may return plain text instead of JSON. */ }
    throw new Error(error);
  }
  try { return await response.json(); }
  catch (_) { throw new Error("Decision Lab returned an unreadable response. Please reload the page and retry."); }
}
"""

BASE_CSS = """
:root{color-scheme:dark;--color-bg:#020509;--color-surface:#101a29;--color-surface-raised:#182539;--color-surface-muted:#080e18;--color-border:#26374f;--color-border-strong:#364b6b;--color-row-line:#1c2a3e;--color-text:#edf3fb;--color-text-2:#c3cfe0;--color-text-muted:#b8c4d6;--color-accent:#45d2c5;--color-positive:#7ee092;--color-negative:#ff6f78;--color-attention:#f6c25b;--color-info:#7aa7ff;--color-neutral:#b8c4d6;--color-on-target:#7ee092;--text-positive:#94eca6;--text-negative:#ff8a92;--text-info:#94b9ff;--color-benchmark:#b8c2cc;--color-series:#7f93b5;--color-counterfactual:#8d9bb2;--band-negative:var(--color-negative);--band-below:var(--color-attention);--band-target:var(--color-on-target);--band-above:var(--color-info);--risk-itm:var(--color-negative);--risk-near:var(--color-attention);--risk-otm:var(--color-info);--priority-high:var(--color-negative);--priority-medium:var(--color-attention);--priority-low:var(--color-info);--status-current:var(--color-accent);--radius-control:8px;--radius-panel:12px;--card-shadow:0 1px 0 rgba(255,255,255,.06) inset,0 12px 30px rgba(0,0,0,.7);--font-sans:"Inter Variable","Inter",-apple-system,BlinkMacSystemFont,"Segoe UI",Roboto,Helvetica,Arial,sans-serif;--bg:var(--color-bg);--panel:var(--color-surface);--panel2:var(--color-surface-raised);--line:var(--color-border);--muted:var(--color-text-muted);--text:var(--color-text);--accent:var(--color-accent);--accent2:var(--color-positive);--warn:var(--color-attention);--bad:var(--color-negative);--good:var(--color-positive);--shadow:var(--card-shadow)}
*{box-sizing:border-box}body{margin:0;background:var(--bg);color:var(--text);font:15px/1.45 var(--font-sans);font-feature-settings:"cv05" 1}
a{color:var(--accent)}button,input{font:inherit}.login{max-width:520px;margin:14vh auto;padding:32px;background:var(--panel);border:1px solid var(--line);border-radius:var(--radius-panel);box-shadow:var(--shadow)}
.login h1{margin:0 0 8px;font-size:32px;font-weight:650;letter-spacing:-.02em}.login p{color:var(--muted)}.login input{width:100%;padding:13px 14px;background:var(--color-surface-muted);color:var(--text);border:1px solid var(--line);border-radius:var(--radius-control);margin:12px 0}
.login button,.primary{background:var(--accent);color:#06201b;border:0;border-radius:var(--radius-control);padding:12px 16px;font-weight:600;cursor:pointer}.secondary{background:transparent;border:1px solid var(--color-border-strong);color:var(--text);border-radius:var(--radius-control);padding:10px 13px;cursor:pointer}button:focus-visible,a:focus-visible,input:focus-visible,select:focus-visible,summary:focus-visible{outline:2px solid var(--color-info);outline-offset:2px}button:disabled{opacity:.55;cursor:not-allowed}
.signin-block{margin:18px 0}.google-login-button{display:inline-flex;align-items:center;gap:12px;background:#fff;color:#202124;border:1px solid #dadce0;border-radius:4px;padding:10px 16px;font-weight:700;text-decoration:none;box-shadow:0 1px 2px rgba(0,0,0,.18)}.google-login-icon{display:inline-grid;place-items:center;width:20px;height:20px;font-weight:900;color:#4285f4}.fallback-login{margin-top:18px;border-top:1px solid var(--line);padding-top:14px}.fallback-login summary{cursor:pointer;color:var(--muted);font-weight:600}.auth-user{color:var(--muted);font-size:13px;max-width:240px;overflow:hidden;text-overflow:ellipsis;white-space:nowrap}
.error{color:var(--bad);font-weight:700}.error-panel{border-color:#5d2a2d;background:#211113}
input::placeholder{color:var(--muted);opacity:1}
@media(max-width:560px){.login{margin:8vh 16px;padding:24px}.login h1{font-size:28px}}
"""

GOOGLE_REDIRECT_CALLBACK_HTML = """<!doctype html>
<html lang="en"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<title>Options ROI</title><link rel="stylesheet" href="https://cdn.jsdelivr.net/npm/@fontsource-variable/inter@5.2.8/index.css"><style>__BASE_CSS__</style></head>
<body><main class="login"><h1>Signing in</h1><p>Completing Google sign-in...</p><p class="error" id="error"></p></main>
<script>
(async () => {
  const params = new URLSearchParams(window.location.hash.slice(1) || window.location.search.slice(1));
  const credential = params.get("id_token");
  const state = params.get("state");
  if (!credential) {
    document.getElementById("error").textContent = "Google sign-in did not return a credential.";
    return;
  }
  const body = new URLSearchParams();
  body.set("credential", credential);
  if (state) body.set("state", state);
  const response = await fetch("/auth/google", {
    method: "POST",
    credentials: "same-origin",
    headers: {"Content-Type": "application/x-www-form-urlencoded"},
    body
  });
  if (response.redirected) {
    window.location.replace(response.url);
    return;
  }
  const text = await response.text();
  document.open();
  document.write(text);
  document.close();
})();
</script></body></html>""".replace("__BASE_CSS__", BASE_CSS)

LOGIN_TEMPLATE = """<!doctype html>
<html lang="en"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1"><title>Options ROI</title><link rel="stylesheet" href="https://cdn.jsdelivr.net/npm/@fontsource-variable/inter@5.2.8/index.css"><style>__BASE_CSS__</style></head>
<body><main class="login"><h1>Options ROI Dashboard</h1><p>Sign in with your allowed Google account. This browser will stay signed in.</p>
<p class="error">__ERROR__</p>__GOOGLE_SIGNIN__
__FALLBACK_LOGIN__</main></body></html>"""

DASHBOARD_HTML = """<!doctype html>
<html lang="en">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1">
<title>Options ROI Dashboard</title>
<link rel="stylesheet" href="https://cdn.jsdelivr.net/npm/@fontsource-variable/inter@5.2.8/index.css">
<style>
__BASE_CSS__
:root{--bg2:var(--color-bg);--panel3:var(--color-surface);--panel4:var(--color-surface-raised);--line2:var(--color-border);--blue:var(--color-info);--amber:var(--color-attention);--red:var(--color-negative);--green:var(--color-positive);--teal:var(--color-accent)}
body{background:var(--color-bg);color:var(--text)}
.topbar{position:sticky;top:0;z-index:40;background:rgba(2,5,9,.94);-webkit-backdrop-filter:blur(14px);backdrop-filter:blur(14px);border-bottom:1px solid var(--line2)}.topbar.tabs-pinned{background:var(--color-bg)}
.topbar-inner{position:relative;max-width:1420px;margin:0 auto;padding:9px 18px;display:flex;gap:12px;align-items:center;justify-content:space-between}
.brand{font-size:18px;font-weight:700;letter-spacing:-.01em;white-space:nowrap}.brand small{display:block;color:var(--muted);font-size:12px;font-weight:500;margin-top:-2px}
.nav{display:flex;gap:1px;flex:1;justify-content:flex-start;min-width:0;overflow:auto;scrollbar-width:none;border-left:1px solid var(--line2);padding-left:12px}.nav::-webkit-scrollbar{display:none}.nav button{background:transparent;color:var(--muted);border:0;border-bottom:2px solid transparent;border-radius:0;padding:9px 5px 7px;cursor:pointer;font-weight:500;white-space:nowrap}.nav button.active{color:var(--text);font-weight:600;border-bottom-color:var(--accent)}
.topbar-inner.nav-own-row{display:grid;grid-template-columns:minmax(0,1fr) auto;align-items:center}.nav-own-row .nav{grid-column:1/-1;grid-row:2;width:100%;justify-content:flex-start}.nav-own-row .nav button{padding:8px}
.nav-more-right .nav{-webkit-mask-image:linear-gradient(to right,#000 calc(100% - 52px),transparent calc(100% - 14px));mask-image:linear-gradient(to right,#000 calc(100% - 52px),transparent calc(100% - 14px))}.nav-more-left .nav{-webkit-mask-image:linear-gradient(to left,#000 calc(100% - 52px),transparent calc(100% - 14px));mask-image:linear-gradient(to left,#000 calc(100% - 52px),transparent calc(100% - 14px))}.nav-more-left.nav-more-right .nav{-webkit-mask-image:linear-gradient(to right,transparent 14px,#000 52px,#000 calc(100% - 52px),transparent calc(100% - 14px));mask-image:linear-gradient(to right,transparent 14px,#000 52px,#000 calc(100% - 52px),transparent calc(100% - 14px))}
.nav-more-right::after,.nav-more-left::before{position:absolute;bottom:9px;height:38px;width:16px;display:grid;place-items:center;color:var(--text);font-size:20px;font-weight:800;line-height:1;pointer-events:none}.nav-more-right::after{content:"\\203A";right:4px}.nav-more-left::before{content:"\\2039";left:4px}
.segmented button,.segmented a{background:transparent;color:var(--muted);border:1px solid transparent;border-radius:var(--radius-control);padding:8px 10px;cursor:pointer;font-weight:500;white-space:nowrap}.segmented button.active,.segmented a.active{color:var(--text);background:var(--color-surface-raised);border-color:var(--color-border-strong);font-weight:600;box-shadow:0 1px 2px rgba(0,0,0,.4)}
.actions{display:flex;gap:6px;align-items:center;flex:0 0 auto;border-left:1px solid var(--line2);padding-left:12px}.actions form{margin:0}.actions .primary,.actions .secondary{padding:9px 9px}.actions button[disabled]{opacity:.72;cursor:wait}.auth-user{display:none;color:var(--muted);font-size:12px;max-width:220px;overflow:hidden;text-overflow:ellipsis;white-space:nowrap}
.shell{max-width:1420px;margin:0 auto;padding:22px 18px 64px}.hero{display:grid;grid-template-columns:minmax(0,1fr) auto;gap:18px;align-items:end;margin:4px 0 16px}
.hero h1{font-size:34px;line-height:1.05;margin:0 0 8px;font-weight:650;letter-spacing:-.02em}.sub{color:var(--muted);font-size:14px}.status-strip{display:flex;gap:8px;flex-wrap:wrap;align-items:center;justify-content:flex-end}
.badge{display:inline-flex;align-items:center;gap:6px;border:1px solid var(--line2);background:var(--color-surface);border-radius:var(--radius-control);padding:5px 9px;color:var(--color-text-2);font-size:12px;font-weight:550;white-space:nowrap}.badge.good,.badge.warn,.badge.bad,.badge.blue{color:var(--color-text-2)}.badge.good::before,.badge.warn::before,.badge.bad::before,.badge.blue::before{content:"";width:8px;height:8px;border-radius:50%;flex:0 0 auto;background:var(--marker)}.badge.good{--marker:var(--color-positive)}.badge.warn{--marker:var(--color-attention)}.badge.bad{--marker:var(--color-negative)}.badge.blue{--marker:var(--color-info)}
.basis-control{display:flex;justify-content:flex-end;margin-top:8px}.basis-control .segmented{border:1px solid var(--line2);border-radius:var(--radius-control);padding:4px;background:var(--color-surface-muted)}.basis-control a,.range-panel a{display:inline-flex;align-items:center;text-decoration:none}
.control-label{color:var(--muted);font-size:12px;text-transform:uppercase;font-weight:600;letter-spacing:.06em}.segmented{display:flex;gap:4px;flex-wrap:wrap}.range-panel{display:flex;align-items:center;justify-content:space-between;gap:12px;margin:0 0 12px;padding:10px 12px;background:var(--color-surface-muted);border:1px solid var(--line2);border-radius:var(--radius-panel)}.range-panel .segmented button{padding:7px 10px}
.grid{display:grid;gap:12px}.grid>*{min-width:0}.grid.two-even>.table-card{align-self:start}.metrics{grid-template-columns:repeat(4,minmax(180px,1fr))}.two{grid-template-columns:minmax(0,1.08fr) minmax(360px,.92fr)}.two-even{grid-template-columns:repeat(2,minmax(0,1fr))}.three{grid-template-columns:repeat(3,minmax(0,1fr))}
.card,.panel{background:var(--panel3);border:1px solid var(--line2);border-radius:var(--radius-panel);box-shadow:var(--card-shadow)}.card{padding:14px}.card.edge-alert{border-color:color-mix(in srgb,var(--color-negative) 55%,var(--color-surface));box-shadow:inset 0 3px 0 var(--color-negative),var(--card-shadow)}.card.edge-caution{border-color:color-mix(in srgb,var(--color-attention) 45%,var(--color-surface));box-shadow:inset 0 3px 0 var(--color-attention),var(--card-shadow)}.panel{padding:16px}
.metric-label{color:var(--muted);font-size:12px;font-weight:550;text-transform:uppercase;letter-spacing:.06em}.metric-value{font-size:25px;font-weight:650;letter-spacing:-.015em;margin-top:5px;line-height:1.08}.metric-note{color:var(--muted);font-size:12px;margin-top:5px}.pos{color:var(--text-positive)}.neg{color:var(--text-negative)}.neutral{color:var(--color-neutral)}.muted{color:var(--muted)}.warn-text{color:var(--color-attention)}.blue,.risk-otm-text{color:var(--text-info)}.risk-near-text{color:var(--color-attention)}.risk-itm-text{color:var(--text-negative)}.mono{font-variant-numeric:tabular-nums}
h2{font-size:21px;font-weight:650;letter-spacing:-.01em;margin:22px 0 10px}h3{font-size:16px;font-weight:600;margin:0 0 10px}.section{display:none}.section.active{display:block}.section-head{display:flex;align-items:end;justify-content:space-between;gap:14px;margin:20px 0 10px}.section-head h2{margin:0}.section-note{color:var(--muted);font-size:13px;margin-top:4px}
.toolbar{display:flex;gap:8px;flex-wrap:wrap;align-items:center;margin:0 0 10px}.toolbar input,.toolbar select,.section-head select{background:var(--color-surface-muted);color:var(--text);border:1px solid var(--line2);border-radius:var(--radius-control);padding:9px 11px;min-height:38px}.toolbar input{min-width:260px}.toolbar .segmented{background:var(--color-surface-muted);border:1px solid var(--line2);border-radius:var(--radius-control);padding:3px}.toolbar .segmented button{padding:7px 10px}
.table-card{position:relative;background:var(--panel3);border:1px solid var(--line2);border-radius:var(--radius-panel);overflow:hidden}.table-card.more-right::after{content:"\\203A";position:absolute;top:var(--cue-top,0);right:0;bottom:0;width:44px;display:grid;place-items:center;padding-left:14px;color:var(--text);font-size:22px;font-weight:700;background:linear-gradient(to right,transparent,var(--color-surface) 70%);pointer-events:none;z-index:6}.table-title{display:flex;justify-content:space-between;gap:10px;align-items:flex-start;padding:12px 14px 4px;background:transparent}.table-title strong{font-size:15px;font-weight:600}.table-title span{display:block;color:var(--muted);font-size:12px;margin-top:2px}
.table-scroll{overflow:auto;max-height:620px;scrollbar-color:var(--color-border-strong) var(--color-surface-muted)}table{width:100%;border-collapse:separate;border-spacing:0;font-size:13px;min-width:820px;font-variant-numeric:tabular-nums}th,td{text-align:left;padding:8px 10px;border-bottom:1px solid var(--color-row-line);vertical-align:middle;white-space:nowrap}tbody tr:hover td{background:color-mix(in srgb,var(--color-info) 6%,var(--color-surface))}th{position:sticky;top:0;z-index:3;background:var(--color-surface);color:var(--color-text-muted);font-size:12.5px;font-weight:500;border-bottom-color:var(--color-border-strong)}th.sortable{padding:0}th button{all:unset;cursor:pointer;display:block;width:100%;box-sizing:border-box;padding:8px 10px}th button:focus-visible{outline:2px solid var(--color-info);outline-offset:-2px}th[aria-sort]{color:var(--text);font-weight:600}.sort-arrow{display:inline-block;margin-left:5px;color:var(--accent);font-size:10px}td.num,th.num{text-align:right}td.pos,td.neg,td.blue,td.warn-text,td.risk-itm-text,td.risk-near-text,td.risk-otm-text{font-weight:500}th.sticky-col,td.sticky-col{position:sticky;left:0}th.sticky-col{z-index:5;background:var(--color-surface)}td.sticky-col{z-index:1;background:var(--color-surface)}tbody tr:hover td.sticky-col{background:color-mix(in srgb,var(--color-info) 6%,var(--color-surface))}th.pin-edge,td.pin-edge{border-right:1px solid transparent}.is-scrolled-x th.pin-edge,.is-scrolled-x td.pin-edge{border-right-color:var(--color-border-strong)}.small-table table{min-width:620px}.wide-table table{min-width:1120px}.compact-table table,.fit-table table{min-width:100%;table-layout:auto}.fixed-cols table{table-layout:fixed}.fixed-width table{table-layout:fixed;min-width:0}.fixed-width td,.fixed-width th{overflow:hidden;text-overflow:ellipsis}.col-compact{width:1%;max-width:96px}.empty{padding:18px;color:var(--muted)}
.risk-row-itm td:first-child{box-shadow:inset 4px 0 0 var(--risk-itm)}.risk-dot{display:inline-block;width:9px;height:9px;border-radius:50%;margin-right:6px;vertical-align:middle}.dot-bad{background:var(--risk-itm)}.dot-warn{background:var(--risk-near)}.dot-good,.dot-blue{background:var(--risk-otm)}
.float-head{position:fixed;z-index:35;overflow:hidden;background:var(--color-surface);border-bottom:1px solid var(--color-border-strong);box-shadow:0 8px 16px rgba(0,0,0,.4)}.float-head[hidden]{display:none}.float-head table{min-width:0;width:auto;table-layout:fixed}.float-head th{position:relative;border-bottom:0}
.risk-grid{display:grid;grid-template-columns:repeat(auto-fill,minmax(280px,1fr));gap:10px}.risk-card{background:var(--panel3);border:1px solid var(--line2);border-radius:var(--radius-panel);padding:12px}.risk-head{display:flex;justify-content:space-between;align-items:flex-start;gap:10px}.risk-title{font-weight:650}.risk-meta{display:grid;grid-template-columns:repeat(2,minmax(0,1fr));gap:4px;margin-top:8px;color:var(--muted);font-size:12px}.pill{display:inline-flex;align-items:center;justify-content:flex-start;gap:6px;flex:0 0 auto;max-width:150px;min-height:22px;line-height:1.05;font-size:12px;border-radius:var(--radius-control);padding:3px 0;background:transparent;color:var(--color-text-2);font-weight:500;white-space:nowrap}.pill::before{content:"";width:8px;height:8px;border-radius:50%;flex:0 0 auto;background:var(--marker,var(--color-text-muted))}.pill.high,.pill.bad{--marker:var(--color-negative);color:var(--text-negative);font-weight:600}.pill.medium,.pill.warn{--marker:var(--color-attention)}.pill.low,.pill.blue{--marker:var(--color-info)}.pill.good{--marker:var(--color-positive)}
.chart-card{background:var(--panel3);border:1px solid var(--line2);border-radius:var(--radius-panel);box-shadow:var(--card-shadow);padding:14px;min-width:0;overflow:hidden}.chart-title{display:flex;justify-content:space-between;gap:10px;align-items:center;margin-bottom:8px}.chart-title strong{font-size:16px;font-weight:600}.chart-title .muted{font-size:13px}.chart-wrap{height:310px;position:relative;min-width:0}.chart-canvas{width:100%!important;height:100%!important}.chart{width:100%;height:285px;display:block}.chart text{fill:var(--color-text-2);font-size:15px;font-weight:500}.axis{stroke:var(--color-border-strong);stroke-width:1.2}.grid-line{stroke:var(--color-border);stroke-width:1}.line{fill:none;stroke-width:3}.bar-pos{fill:var(--color-positive)}.bar-neg{fill:var(--color-negative)}.bar-label{fill:var(--color-text-2);font-size:12px;font-weight:600}.legend{display:flex;gap:10px;flex-wrap:wrap;margin-top:8px}.legend-item{font-size:13px;color:var(--muted);display:inline-flex;gap:6px;align-items:center}.legend-swatch{width:11px;height:11px;border-radius:2px}.chart-legend{display:flex;gap:14px;flex-wrap:wrap;margin-top:10px;color:var(--color-text-2)!important;font-size:13px;font-weight:500}.chart-legend span{display:inline-flex;align-items:center;gap:6px;color:var(--color-text-2)!important}.chart-legend i{display:inline-block;width:12px;height:12px;border-radius:2px}.chart-legend i.line{width:16px;height:0;border-radius:0;border-top:2px solid currentColor;background:none!important}.chart-legend i.line.dashed{border-top-style:dashed}
.note-list{display:grid;gap:8px}.note-rows{list-style:none;margin:0;padding:4px 14px;background:var(--panel3);border:1px solid var(--line2);border-radius:var(--radius-panel)}.note-rows li{display:flex;gap:12px;align-items:baseline;padding:8px 0;border-bottom:1px solid var(--color-row-line)}.note-rows li:last-child{border-bottom:0}.note-rows .pill{min-width:84px}.note{border-left:3px solid var(--accent);background:var(--panel3);border-radius:var(--radius-control);padding:10px 12px}.note strong{display:block}details{border:1px solid var(--line2);border-radius:var(--radius-panel);padding:12px;background:var(--panel3)}summary{cursor:pointer;font-weight:600}.footnote{font-size:12px;color:var(--muted);margin-top:8px}
.waterfall{display:grid;gap:8px}.water-row{display:grid;grid-template-columns:210px minmax(140px,1fr) 112px;gap:10px;align-items:center}.water-row>strong{font-weight:500}.water-row>.mono{font-weight:600}.bar-track{height:18px;border-radius:999px;background:var(--color-surface-muted);overflow:hidden}.bar{height:100%;border-radius:999px}.bar.pos{background:var(--green)}.bar.neg{background:var(--red)}.bar.warn-text{background:var(--amber)}.bar.blue{background:var(--blue)}.bar.neutral{background:var(--color-counterfactual)}
.option-controls{display:flex;gap:12px;align-items:center;justify-content:space-between;margin:0 0 14px;padding:12px 14px;background:var(--panel3);border:1px solid var(--line2);border-radius:var(--radius-panel);box-shadow:var(--card-shadow)}.option-status{color:var(--muted);font-size:13px}.action-btn{border:1px solid var(--color-border-strong);border-radius:var(--radius-control);background:transparent;color:var(--text);font-weight:500;padding:9px 12px;cursor:pointer;white-space:nowrap}.action-btn:disabled{opacity:.55;cursor:wait}
.candidate-card{padding:14px;border:1px solid var(--line2);border-radius:var(--radius-panel);background:var(--panel3);box-shadow:var(--card-shadow)}.candidate-action{font-size:18px;font-weight:650}.state-title{margin-top:12px;color:var(--muted);font-weight:600;text-transform:uppercase;font-size:12px;letter-spacing:.04em}.state-grid{display:grid;grid-template-columns:repeat(auto-fill,minmax(150px,1fr));gap:7px;margin:6px 0 12px}.candidate-mini{padding:7px 9px;border-radius:var(--radius-control);background:transparent;border:1px solid var(--line2);min-width:0}.candidate-mini.wide{grid-column:span 2}.candidate-mini b{display:block;font-size:12px;font-weight:600;color:var(--muted);text-transform:uppercase;letter-spacing:.04em}.candidate-mini span{display:block;overflow:hidden;text-overflow:ellipsis}
.loading-panel{min-height:220px;display:grid;place-items:center;text-align:center}.loading-panel h2{margin:0 0 8px}.loading-panel p{margin:0;color:var(--muted)}.retry-load{margin-top:14px}
.view-updating{position:fixed;right:18px;bottom:18px;z-index:90;background:var(--color-surface-raised);border:1px solid var(--color-border-strong);color:var(--text);border-radius:999px;padding:8px 12px;font-weight:600;box-shadow:0 10px 28px rgba(0,0,0,.28);opacity:0;transform:translateY(8px);transition:opacity .12s ease,transform .12s ease;pointer-events:none}body.is-rendering .view-updating,body.is-loading .view-updating{opacity:1;transform:translateY(0)}
@media(max-width:1419px){.topbar-inner{display:grid;grid-template-columns:minmax(0,1fr) auto;align-items:center}.nav{grid-column:1/-1;grid-row:2;width:100%;justify-content:flex-start}.nav button{padding:8px}}
@media(max-width:1160px){.topbar-inner{display:grid;grid-template-columns:minmax(0,1fr) auto;align-items:center}.nav{grid-column:1/-1;grid-row:2;width:100%;justify-content:flex-start}.hero{grid-template-columns:1fr}.hero h1{font-size:28px}.brand small{display:none}.nav button{padding:8px}.actions .secondary,.actions .primary{padding:8px 10px}}
@media(max-width:980px){.metrics{grid-template-columns:repeat(2,minmax(0,1fr))}.two,.two-even,.three{grid-template-columns:1fr}.chart,.chart-wrap{height:280px}}
@media(max-width:760px){.topbar-inner{display:flex;flex-direction:column;align-items:stretch;gap:10px;padding:10px 12px}.brand{width:100%;font-size:18px;line-height:1.1;overflow:visible}.brand small{display:none}.actions{order:2;width:100%;display:grid;grid-template-columns:repeat(3,minmax(0,1fr));gap:8px}.actions form{margin:0;min-width:0}.actions .primary,.actions .secondary{width:100%;padding:8px 7px;font-size:14px}.nav{order:3;grid-column:auto;grid-row:auto;width:100%;justify-content:flex-start;gap:6px}.nav button{padding:8px 10px}.shell{padding:18px 12px 64px}.hero{margin-top:6px}.status-strip{justify-content:flex-start}.basis-control{justify-content:flex-start}.metrics{grid-template-columns:1fr}.toolbar input{min-width:100%;width:100%}.range-panel{align-items:flex-start;flex-direction:column}.range-panel .segmented{width:100%}.metric-value{font-size:22px}.chart,.chart-wrap{height:260px}.actions .primary,.actions .secondary{min-height:44px}.waterfall{gap:10px}.water-row{grid-template-columns:minmax(0,1fr) auto;gap:4px 10px}.water-row>strong{grid-column:1;grid-row:1}.water-row>.mono{grid-column:2;grid-row:1;text-align:right}.water-row>.bar-track{grid-column:1/-1;grid-row:2}.option-controls{flex-direction:column;align-items:stretch}.option-controls .action-btn{width:100%;text-align:center;padding:12px}.chart-title{flex-direction:column;align-items:flex-start;gap:2px}.table-scroll{max-height:none!important}th button{padding:12px 10px}.badge{white-space:normal}}
</style>
</head>
<body>
<div class="view-updating" id="viewUpdating" aria-live="polite">Updating view...</div>
<div class="topbar">
  <div class="topbar-inner">
    <div class="brand">Options ROI<small>IBKR dashboard</small></div>
    <nav class="nav" id="nav" aria-label="Dashboard sections"></nav>
    <div class="actions">
      <span class="auth-user">__AUTH_USER__</span>
      <form id="refreshForm" method="post" action="/refresh"><button class="primary" type="submit">Refresh data</button></form>
      <button class="secondary" type="button" id="reloadApp">Reload app</button>
      <form method="post" action="/logout"><button class="secondary" type="submit">Logout</button></form>
    </div>
  </div>
</div>
<div class="float-head" id="floatHead" aria-hidden="true" hidden></div>
<main class="shell">
  <section class="hero">
    <div>
      <h1 id="heroTitle">Dashboard</h1>
      <div class="sub" id="subtitle"></div>
    </div>
    <div>
      <div class="status-strip" id="statusStrip"></div>
      <div class="basis-control" id="basisControl"></div>
    </div>
  </section>
  <section id="dashboard" class="section active"></section>
  <section id="decision_lab" class="section"></section>
  <section id="assignment_quality" class="section"></section>
  <section id="monthly" class="section"></section>
  <section id="tickers" class="section"></section>
  <section id="performance" class="section"></section>
  <section id="settings" class="section"></section>
  <section id="diagnostics" class="section"></section>
  <section id="methodology" class="section"></section>
</main>
<script src="https://cdn.jsdelivr.net/npm/chart.js@4.4.9/dist/chart.umd.min.js"></script>
<script id="dashboard-data" type="application/json">__DASHBOARD_DATA__</script>
<script>
let data = JSON.parse(document.getElementById("dashboard-data").textContent);
const queryParams = new URLSearchParams(window.location.search);
let dashboardLoaded = data.loading !== true;
const appState = {
  active: "dashboard",
  range: "YTD",
  includeUnrealized: data.web?.include_unrealized !== false,
  targetReturn: data.web?.target_return ?? data.monthly?.target_return ?? null,
  targetFloor: data.web?.target_floor ?? data.monthly?.target_floor ?? null,
  openRisk: "all",
  openType: "all",
  openSearch: "",
  tickerSearch: "",
  tickerYear: "all",
  expectancyYear: "all",
  assignmentYear: "all",
  assignmentHorizon: "to_as_of",
  assignmentQuality: null,
  assignmentQualityLoading: false,
  assignmentQualityError: "",
  decisionLab: null,
  decisionLabLoading: false,
  decisionLabError: "",
  sort: {},
  renderTimer: null
};
const sections = [
  ["dashboard","Dashboard"], ["decision_lab","Decision Lab"], ["assignment_quality","Assignment Quality Lab"], ["performance","Performance"], ["monthly","Monthly"], ["tickers","Tickers"],
  ["settings","Settings"], ["diagnostics","Diagnostics"],
  ["methodology","Methodology"]
];
const pageTitles = {
  dashboard: "Dashboard",
  decision_lab: "Decision Lab",
  assignment_quality: "Assignment Quality Lab",
  performance: "Performance",
  monthly: "Monthly",
  tickers: "Tickers",
  settings: "Settings",
  diagnostics: "Diagnostics",
  methodology: "Methodology"
};
const rangeOptions = ["3M","6M","YTD","1Y","Since inception"];
const cssColor = (name, fallback) => getComputedStyle(document.documentElement).getPropertyValue(name).trim() || fallback;
const theme = {
  accent: cssColor("--color-accent", "#45d2c5"),
  info: cssColor("--color-info", "#7aa7ff"),
  attention: cssColor("--color-attention", "#f6c25b"),
  negative: cssColor("--color-negative", "#ff6f78"),
  positive: cssColor("--color-positive", "#7ee092"),
  neutral: cssColor("--color-neutral", "#b8c4d6"),
  benchmark: cssColor("--color-benchmark", "#b8c2cc"),
  onTarget: cssColor("--color-on-target", "#7ee092"),
  series: cssColor("--color-series", "#7f93b5"),
  counterfactual: cssColor("--color-counterfactual", "#8d9bb2"),
  surfaceRaised: cssColor("--color-surface-raised", "#182539"),
  borderStrong: cssColor("--color-border-strong", "#364b6b"),
  text: cssColor("--color-text", "#edf3fb"),
  textMuted: cssColor("--color-text-muted", "#b8c4d6")
};
const colors = [theme.accent,theme.info,theme.attention,"#b99cff","#ff8e96",theme.positive];
const benchmarkColors = ["#9aa6b8","#7c8aa1","#66748c","#56637a"];
const benchmarkDash = (i) => i % 2 === 0 ? [6, 4] : [];
const isPaceSeries = (name) => /pace|target/i.test(String(name || ""));
const quietLineColor = (name, i) => i === 0 ? theme.accent : isPaceSeries(name) ? theme.textMuted : benchmarkColors[(i - 1) % benchmarkColors.length];
let chartSeq = 0;
let pendingCharts = [];
let chartInstances = [];
const $ = (id) => document.getElementById(id);
const safe = (v) => String(v ?? "n/a").replace(/[&<>"']/g, (ch) => ({"&":"&amp;","<":"&lt;",">":"&gt;","\\"":"&quot;","'":"&#39;"}[ch]));
const numeric = (v) => v === null || v === undefined || v === "" || Number.isNaN(Number(v)) ? null : Number(v);
// Negative figures use the minus sign (U+2212): a hyphen gets a gap when figures are tabular.
const withMinus = (text) => String(text).replace(/^-/, "\u2212");
const fmtMoney = (v, digits=0) => {
  const places = Number.isInteger(digits) ? digits : 0;
  return numeric(v) === null ? "n/a" : withMinus(new Intl.NumberFormat("en-US",{style:"currency",currency:"USD",minimumFractionDigits:places,maximumFractionDigits:places}).format(Number(v)));
};
const fmtCompactMoney = (v) => {
  if (numeric(v) === null) return "n/a";
  const n = Number(v);
  const sign = n < 0 ? "\u2212" : "";
  const abs = Math.abs(n);
  if (abs >= 1000000) return `${sign}$${(abs/1000000).toFixed(1).replace(/\\.0$/,"")}m`;
  if (abs >= 1000) return `${sign}$${(abs/1000).toFixed(abs >= 10000 ? 0 : 1).replace(/\\.0$/,"")}k`;
  return `${sign}$${abs.toFixed(0)}`;
};
const fmtPct = (v) => numeric(v) === null ? "n/a" : withMinus(new Intl.NumberFormat("en-US",{style:"percent",minimumFractionDigits:1,maximumFractionDigits:1}).format(Number(v)));
const fmtPctNumber = (v) => numeric(v) === null ? "" : (Number(v) * 100).toFixed(2).replace(/\\.?0+$/,"");
const fmtNum = (v) => numeric(v) === null ? "n/a" : new Intl.NumberFormat("en-US",{maximumFractionDigits:0}).format(Number(v));
const fmtDec = (v,d=2) => numeric(v) === null ? "n/a" : Number(v).toFixed(d);
const fmtDate = (v) => v ? String(v).slice(0,10) : "n/a";
const fmtLocalTime = (v) => {
  if (!v) return "n/a";
  const d = new Date(String(v));
  return Number.isNaN(d.getTime()) ? "n/a" : d.toLocaleTimeString([], {hour:"2-digit", minute:"2-digit", second:"2-digit"});
};
const fmtLocalDateTime = (v) => {
  if (!v) return "n/a";
  const d = new Date(String(v));
  return Number.isNaN(d.getTime()) ? "n/a" : d.toLocaleString([], {year:"numeric", month:"short", day:"2-digit", hour:"2-digit", minute:"2-digit"});
};
const monthName = (v) => {
  if (!v) return "n/a";
  const d = new Date(String(v).slice(0,10) + "T00:00:00Z");
  return Number.isNaN(d.getTime()) ? fmtDate(v) : d.toLocaleDateString("en-US",{month:"short",year:"numeric",timeZone:"UTC"});
};
const cls = (v) => numeric(v) === null ? "neutral" : Number(v) < 0 ? "neg" : Number(v) > 0 ? "pos" : "neutral";
const moneynessCls = () => "neutral";
const bandTone = (value, floor=targetFloor(), target=targetReturn()) => {
  if (numeric(value) === null) return "";
  if (numeric(floor) === null || numeric(target) === null) return cls(value);
  const v = Number(value);
  if (v < 0) return "neg";
  if (v < Number(floor || 0)) return "warn-text";
  if (v <= Number(target || 0)) return "pos";
  return "blue";
};
const get = (obj, key) => key.split(".").reduce((acc, part) => acc == null ? undefined : acc[part], obj);
function labelize(v){
  return safe(String(v ?? "n/a").replaceAll("_"," ").replace(/\\b\\w/g, ch => ch.toUpperCase()));
}
function badge(text, type=""){ return `<span class="badge ${type}">${safe(text)}</span>`; }
function card(label, value, note="", klass="", edge=""){
  return `<div class="card${edge ? ` edge-${edge}` : ""}"><div class="metric-label">${safe(label)}</div><div class="metric-value mono ${klass}">${value}</div>${note ? `<div class="metric-note">${note}</div>` : ""}</div>`;
}
function statusPill(value, row={}){
  const text = labelize(value || "n/a");
  const projected = displayMonthReturn(row);
  const target = targetReturn();
  const floor = targetFloor();
  let tone = "warn";
  if (projected !== null && target !== null && floor !== null) {
    tone = projected < 0 ? "bad" : projected < floor ? "warn" : projected <= target ? "good" : "blue";
  } else if (String(value || "").toLowerCase().includes("beat")) {
    tone = "blue";
  } else if (String(value || "").toLowerCase().includes("below")) {
    tone = "warn";
  }
  return `<span class="pill ${tone}">${text}</span>`;
}
function sectionHead(title, note="", right=""){
  if (!title) return `<div class="section-head page-note"><div>${note ? `<div class="section-note">${note}</div>` : ""}</div>${right}</div>`;
  return `<div class="section-head"><div><h2>${safe(title)}</h2>${note ? `<div class="section-note">${note}</div>` : ""}</div>${right}</div>`;
}
function segmentedControl(control, options, selected){
  const labels = {all:"All", itm:"ITM", near:"Near", clear:"Clear", puts:"Puts", calls:"Calls"};
  // The risk filter doubles as the key for the row dots in Open option shorts.
  const dots = control === "risk" ? {itm:"dot-bad", near:"dot-warn", clear:"dot-blue"} : {};
  const groupLabel = control === "risk" ? "Filter by risk" : "Filter by option type";
  return `<div class="segmented" data-open-control="${control}" role="group" aria-label="${groupLabel}">${options.map(o => `<button type="button" data-value="${safe(o)}" class="${o === selected ? "active" : ""}" aria-pressed="${o === selected}">${dots[o] ? `<span class="risk-dot ${dots[o]}" aria-hidden="true"></span>` : ""}${safe(labels[o] || o)}</button>`).join("")}</div>`;
}
function rangePicker(){
  return `<div class="range-panel"><div class="control-label">Period</div><div class="segmented rangeControl" role="group" aria-label="Period">${rangeOptions.map(o => `<button type="button" data-value="${safe(o)}" class="${o === appState.range ? "active" : ""}" aria-pressed="${o === appState.range}">${safe(o)}</button>`).join("")}</div></div>`;
}
function updateUrlState(){
  const url = new URL(window.location.href);
  url.searchParams.set("section", appState.active);
  url.searchParams.set("include_unrealized", appState.includeUnrealized ? "1" : "0");
  url.searchParams.delete("target_return");
  url.searchParams.delete("target_return_pct");
  url.searchParams.delete("target_floor");
  url.searchParams.delete("target_floor_pct");
  url.searchParams.delete("target_good");
  url.searchParams.delete("refreshed");
  window.history.replaceState(null, "", `${url.pathname}${url.search}`);
}
function apiDashboardUrl(){
  const url = new URL("/api/dashboard", window.location.origin);
  url.searchParams.set("include_unrealized", appState.includeUnrealized ? "1" : "0");
  return url;
}
function loadingPanel(message="Loading portfolio data...", detail="The dashboard shell is ready while Cloud Run builds or reads the latest IBKR snapshot.", error=""){
  return `<div class="panel loading-panel"><div><h2>${safe(message)}</h2><p>${safe(detail)}</p>${error ? `<p class="error retry-load">${safe(error)}</p><button class="secondary retry-load" type="button" id="retryDashboardLoad">Retry</button>` : ""}</div></div>`;
}
async function loadDashboardData(){
  setUpdating(true, "Loading portfolio data...");
  try {
    const response = await fetch(apiDashboardUrl().toString(), {
      credentials: "same-origin",
      headers: {"Accept": "application/json"}
    });
    if (response.status === 401) {
      window.location.replace("/login");
      return;
    }
    if (!response.ok) {
      const text = await response.text();
      throw new Error(text.slice(0, 400) || `HTTP ${response.status}`);
    }
    data = await response.json();
    dashboardLoaded = true;
    appState.includeUnrealized = data.web?.include_unrealized !== false;
    appState.targetReturn = data.web?.target_return ?? appState.targetReturn ?? null;
    appState.targetFloor = data.web?.target_floor ?? appState.targetFloor ?? null;
    appState.decisionLab = null;
    appState.decisionLabError = "";
    appState.decisionLabLoading = false;
    render();
  } catch (err) {
    dashboardLoaded = false;
    renderLoadingError(err && (err.message || err.stack) || String(err));
  } finally {
    setUpdating(false);
  }
}
function renderLoadingError(message){
  renderHeader();
  [...$("nav").children].forEach(b => b.classList.toggle("active", b.dataset.section === appState.active));
  document.querySelectorAll(".section").forEach(s => s.classList.toggle("active", s.id === appState.active));
  const target = $(appState.active) || $("dashboard");
  if (target) target.innerHTML = loadingPanel("Dashboard data failed to load", "The service returned an error while building the portfolio payload.", message);
  const retry = $("retryDashboardLoad");
  if (retry) retry.addEventListener("click", loadDashboardData);
  bindControls();
}
function renderBasisControl(){
  const target = $("basisControl");
  if (!["dashboard"].includes(appState.active)) {
    target.innerHTML = "";
    return;
  }
  const include = appState.includeUnrealized;
  target.innerHTML = `<div class="segmented" data-basis-control role="group" aria-label="Display basis"><button type="button" data-value="1" class="${include ? "active" : ""}" aria-pressed="${include}">With unrealized</button><button type="button" data-value="0" class="${!include ? "active" : ""}" aria-pressed="${!include}">Realized only</button></div>`;
}
function currentSnapshot(){
  const snapshots = data.views?.snapshots || {};
  return appState.includeUnrealized
    ? (snapshots.with_unrealized || data.dashboard.snapshot || {})
    : (snapshots.realized_only || data.dashboard.snapshot || {});
}
function yearlyRows(){
  const rows = data.views?.yearly || {};
  return appState.includeUnrealized
    ? (rows.with_unrealized || data.yearly.years || [])
    : (rows.realized_only || data.yearly.years || []);
}
function realizedYearlyRows(){
  return data.views?.yearly?.realized_only || data.yearly.years || [];
}
function riskTone(row){
  const band = String(row.moneyness_band || "").toLowerCase();
  const m = numeric(row.moneyness);
  if (band === "in_the_money" || (m !== null && m >= 0)) return "bad";
  if (band === "at_strike" || band === "near_the_money" || (m !== null && m >= -0.05)) return "warn";
  if (m !== null && m < -0.10) return "blue";
  return "good";
}
function rowRiskClass(row){
  const tone = riskTone(row);
  if (tone === "bad") return "risk-row-itm";
  if (tone === "warn") return "risk-row-near";
  if (tone === "blue") return "risk-row-clear";
  return "";
}
function dot(row){
  const tone = riskTone(row);
  const label = tone === "bad" ? "ITM" : tone === "warn" ? "Near" : "Clear";
  return `<span class="risk-dot ${tone === "bad" ? "dot-bad" : tone === "warn" ? "dot-warn" : tone === "blue" ? "dot-blue" : "dot-good"}" role="img" aria-label="${label}" title="${label}"></span>`;
}
function compareValues(a,b){
  const na = numeric(a), nb = numeric(b);
  if (na !== null && nb !== null) return na - nb;
  const da = Date.parse(a), db = Date.parse(b);
  if (!Number.isNaN(da) && !Number.isNaN(db)) return da - db;
  return String(a ?? "").localeCompare(String(b ?? ""));
}
function sortedRows(tableId, rows, columns){
  const state = appState.sort[tableId];
  if (!state) return rows;
  const col = columns.find(c => c.key === state.key);
  if (!col) return rows;
  return [...rows].sort((a,b) => {
    const av = col.value ? col.value(a) : get(a, col.key);
    const bv = col.value ? col.value(b) : get(b, col.key);
    return compareValues(av,bv) * (state.dir === "desc" ? -1 : 1);
  });
}
function dataTable(tableId, rows, columns, opts={}){
  const tableRows = sortedRows(tableId, rows || [], columns);
  const title = opts.title ? `<div class="table-title"><div><strong>${safe(opts.title)}</strong>${opts.subtitle ? `<span>${safe(opts.subtitle)}</span>` : ""}</div>${opts.count === false ? "" : badge(`${fmtNum(tableRows.length)} rows`,"blue")}</div>` : "";
  if (!tableRows.length) return `<div class="table-card ${opts.small ? "small-table" : ""}">${title}<div class="empty">No rows.</div></div>`;
  // Pinned columns keep the row label in view while a wide table scrolls sideways:
  // opts.pin when given, else the ticker column, else the first column.
  const pinKeys = opts.pin || [(columns.find(c => c.key === "ticker") || columns[0] || {}).key];
  const pinClass = key => !pinKeys.includes(key) ? "" : pinKeys.length === 1 ? "sticky-col pin-edge" : "sticky-col";
  const pinAttr = key => pinKeys.includes(key) ? ` data-pin="${pinKeys.indexOf(key)}"` : "";
  const sortState = appState.sort[tableId] || {};
  const head = `<tr>${columns.map(c => {
    const sorted = sortState.key === c.key;
    const descending = sortState.dir === "desc";
    const thClass = ["sortable", c.num ? "num" : "", c.compact ? "col-compact" : "", pinClass(c.key), c.thClass || ""].filter(Boolean).join(" ");
    const arrow = sorted ? `<span class="sort-arrow" aria-hidden="true">${descending ? "▼" : "▲"}</span>` : "";
    return `<th class="${thClass}"${pinAttr(c.key)}${sorted ? ` aria-sort="${descending ? "descending" : "ascending"}"` : ""}><button type="button" data-sort-key="${safe(c.key)}" onclick="sortTable('${tableId}','${c.key}')">${safe(c.label)}${arrow}</button></th>`;
  }).join("")}</tr>`;
  const body = tableRows.map(row => `<tr class="${opts.rowClass ? opts.rowClass(row) : ""}">${columns.map(c => {
    const raw = c.value ? c.value(row) : get(row, c.key);
    const value = c.format ? c.format(raw,row) : safe(raw);
    const cellClass = [
      c.num ? "num" : "",
      c.compact ? "col-compact" : "",
      pinClass(c.key),
      c.cellClass || "",
      c.className ? c.className(raw,row) : ""
    ].filter(Boolean).join(" ");
    return `<td class="${cellClass}"${pinAttr(c.key)}>${value}</td>`;
  }).join("")}</tr>`).join("");
  // Tables with up to four columns fit their container instead of forcing a sideways scroll.
  const fit = columns.length <= 4 ? "fit-table" : "";
  // opts.widths gives every column a fixed width, so repeated tables line up with each other.
  const widths = opts.widths ? columns.map(c => opts.widths[c.key] || 120) : null;
  const colgroup = widths ? `<colgroup>${widths.map(w => `<col style="width:${w}px">`).join("")}</colgroup>` : "";
  const tableStyle = widths ? ` style="width:${widths.reduce((a,b)=>a+b,0)}px"` : "";
  const layout = widths ? "fixed-width" : opts.evenColumns ? "fixed-cols" : "";
  return `<div class="table-card ${opts.small ? "small-table" : ""} ${opts.wide ? "wide-table" : ""} ${opts.compact ? "compact-table" : ""} ${fit} ${layout}" data-table="${safe(tableId)}">${title}<div class="table-scroll" style="${opts.maxHeight ? `max-height:${opts.maxHeight}px` : ""}"><table${tableStyle}>${colgroup}<thead>${head}</thead><tbody>${body}</tbody></table></div></div>`;
}
function sortTable(tableId,key){
  const current = appState.sort[tableId] || {};
  appState.sort[tableId] = {key, dir: current.key === key && current.dir !== "desc" ? "desc" : "asc"};
  render();
}
function parseDate(v){ const d = new Date(fmtDate(v) + "T00:00:00Z"); return Number.isNaN(d.getTime()) ? null : d; }
function addMonths(date, months){ const d = new Date(date); d.setUTCMonth(d.getUTCMonth() + months); return d; }
function monthIndex(date){ return date.getUTCFullYear() * 12 + date.getUTCMonth(); }
function rangeFiltered(rows, dateKey){
  const range = appState.range;
  if (range === "Since inception") return rows || [];
  const asOf = parseDate(data.dashboard.request?.as_of || data.generated_at) || new Date();
  if (dateKey === "month") {
    const asOfMonth = monthIndex(asOf);
    const activeMonth = decisionActiveCycle()?.cycle ? monthIndex(parseDate(`${decisionActiveCycle().cycle}-01`)) : null;
    const endMonth = activeMonth === null ? asOfMonth : Math.max(asOfMonth, activeMonth);
    let startMonth = null;
    if (range === "3M") startMonth = endMonth - 2;
    if (range === "6M") startMonth = endMonth - 5;
    if (range === "1Y") startMonth = endMonth - 11;
    if (range === "YTD") startMonth = asOf.getUTCFullYear() * 12;
    return (rows || []).filter(row => {
      const d = parseDate(get(row,dateKey));
      if (!d) return false;
      const m = monthIndex(d);
      return (startMonth === null || m >= startMonth) && m <= endMonth;
    });
  }
  let start = null;
  if (range === "3M") start = addMonths(asOf, -3);
  if (range === "6M") start = addMonths(asOf, -6);
  if (range === "1Y") start = addMonths(asOf, -12);
  if (range === "YTD") start = new Date(Date.UTC(asOf.getUTCFullYear(),0,1));
  return (rows || []).filter(row => {
    const d = parseDate(get(row,dateKey));
    return !start || (d && d >= start && d <= asOf);
  });
}
function dateLabel(value, mode="auto"){
  const d = parseDate(value);
  if (!d) return safe(value);
  const month = d.toLocaleDateString("en-US",{month:"short",timeZone:"UTC"});
  const year = d.getUTCFullYear();
  if (mode === "year") return String(year);
  if (mode === "day-month") return `${d.getUTCDate()} ${month} ${year}`;
  if (mode === "month-year") return `${month} ${year}`;
  return `${month} ${year}`;
}
function chartLegendHtml(config){
  const legend = config.options?.plugins?.legend;
  const datasets = config.data?.datasets || [];
  if (!legend || legend.display === false) return "";
  legend.display = false;
  if (datasets.length < 2) return "";
  const line = config.type === "line";
  return `<div class="chart-legend">${datasets.map(ds => {
    const color = Array.isArray(ds.backgroundColor) ? (ds.legendColor || ds.backgroundColor[0]) : (ds.legendColor || ds.borderColor || ds.backgroundColor);
    const dashed = line && Array.isArray(ds.borderDash) && ds.borderDash.length;
    return `<span><i class="${line ? `line${dashed ? " dashed" : ""}` : ""}" style="${line ? `color:${color}` : `background:${color}`}"></i>${safe(ds.label)}</span>`;
  }).join("")}</div>`;
}
function chartRegister(title, subtitle, config, footer=""){
  footer = chartLegendHtml(config) + footer;
  const id = `chart-${++chartSeq}`;
  pendingCharts.push({id, config});
  return `<div class="chart-card"><div class="chart-title"><strong>${safe(title)}</strong>${subtitle ? `<span class="muted">${safe(subtitle)}</span>` : ""}</div><div class="chart-wrap"><canvas id="${id}" class="chart-canvas" role="img" aria-label="${safe(subtitle ? `${title}. ${subtitle}` : title)}"></canvas></div>${footer}</div>`;
}
// Fixed room for axis labels keeps the plot areas of neighbouring charts aligned.
function fitAxisHeight(scale){ scale.height = Math.max(scale.height, 44); }
function fitAxisWidth(scale){ scale.width = Math.max(scale.width, 60); }
function chartCommonOptions(valueFormatter){
  return {
    responsive: true,
    maintainAspectRatio: false,
    interaction: {mode: "index", intersect: false},
    animation: false,
    plugins: {
      legend: {
        display: true,
        position: "bottom",
        align: "start",
        labels: {color: theme.textMuted, boxWidth: 12, boxHeight: 12, padding: 14, font: {size: 13, weight: 500}}
      },
      tooltip: {
        backgroundColor: theme.surfaceRaised,
        borderColor: theme.borderStrong,
        borderWidth: 1,
        titleColor: theme.text,
        bodyColor: theme.text,
        padding: 10,
        callbacks: {
          title(items){ return items?.[0]?.label || ""; },
          label(item){
            const label = item.dataset.label ? `${item.dataset.label}: ` : "";
            return `${label}${valueFormatter(item.parsed.y)}`;
          }
        }
      }
    },
    scales: {
      x: {
        offset: true,
        grid: {display: false},
        ticks: {
          color: theme.textMuted,
          font: {size: 12, weight: 500},
          maxRotation: 0,
          minRotation: 0,
          autoSkip: true,
          maxTicksLimit: window.innerWidth < 760 ? 4 : 7,
          callback(value){
            const label = String(this.getLabelForValue(value));
            const cut = label.lastIndexOf(" ");
            return cut > 0 ? [label.slice(0, cut), label.slice(cut + 1)] : label;
          }
        },
        afterFit: fitAxisHeight
      },
      y: {
        grid: {color: "rgba(150,175,210,.13)"},
        border: {display: false, dash: [2, 4]},
        afterFit: fitAxisWidth,
        ticks: {
          color: theme.textMuted,
          font: {size: 12, weight: 500},
          callback: (value) => valueFormatter(value)
        }
      }
    }
  };
}
function initCharts(){
  chartInstances.forEach(chart => chart.destroy());
  chartInstances = [];
  if (!pendingCharts.length) return;
  if (!window.Chart) {
    pendingCharts.forEach(({id}) => {
      const canvas = $(id);
      if (canvas) canvas.outerHTML = `<div class="empty">Interactive chart library did not load. Reload the app.</div>`;
    });
    pendingCharts = [];
    return;
  }
  window.Chart.defaults.color = theme.textMuted;
  window.Chart.defaults.font.family = '"Inter Variable","Inter",-apple-system,BlinkMacSystemFont,"Segoe UI",sans-serif';
  pendingCharts.forEach(({id, config}) => {
    const canvas = $(id);
    if (!canvas) return;
    chartInstances.push(new window.Chart(canvas, config));
  });
  pendingCharts = [];
}
function targetReturn(){ return numeric(appState.targetReturn) ?? numeric(data.monthly?.target_return); }
function targetFloor(){
  const target = targetReturn();
  const floor = numeric(appState.targetFloor) ?? numeric(data.monthly?.target_floor);
  if (floor === null) return null;
  return target === null ? floor : Math.min(target, floor);
}
function displayMonthPnl(row){
  return numeric(row.projected_month_pnl);
}
function displayMonthReturn(row){
  return numeric(row.projected_return_roac);
}
function displayTargetPnl(row){
  return numeric(row.target_pnl);
}
function displayRemainingToTarget(row){
  return numeric(row.projected_remaining_pnl);
}
function displayTargetStatus(row){
  return row.monthly_target_status || "n/a";
}
function lineChart(title, rows, xKey, yKey, seriesKey, yFormat=fmtDec){
  let clean = (rows || []).filter(r => numeric(get(r,yKey)) !== null && get(r,xKey));
  if (clean.length < 2) return `<div class="chart-card"><div class="chart-title"><strong>${safe(title)}</strong></div><div class="empty">Chart unavailable for the selected range.</div></div>`;
  const dates=[...new Set(clean.map(r => fmtDate(get(r,xKey))))].sort();
  const groups={}; clean.forEach(r => { const name = get(r,seriesKey) || "Series"; (groups[name] ||= []).push(r); });
  const monthly = new Set(dates.map(d => d.slice(0, 7))).size === dates.length;
  const labels = dates.map(d => dateLabel(d, monthly ? "month-year" : "day-month"));
  const datasets = Object.entries(groups).map(([name, vals], i) => {
    const byDate = new Map(vals.map(r => [fmtDate(get(r,xKey)), numeric(get(r,yKey))]));
    return {
      label: name,
      data: dates.map(d => byDate.has(d) ? byDate.get(d) : null),
      borderColor: quietLineColor(name, i),
      backgroundColor: quietLineColor(name, i),
      borderWidth: i === 0 ? 2.5 : isPaceSeries(name) ? 1.2 : 1.5,
      borderDash: isPaceSeries(name) ? [5, 4] : i === 0 ? [] : benchmarkDash(i - 1),
      pointRadius: i === 0 ? dates.map((_, j) => j === dates.length - 1 ? 4 : 0) : 0,
      pointHoverRadius: i === 0 ? 5 : 4,
      tension: 0.25,
      spanGaps: true
    };
  });
  const options = chartCommonOptions(yFormat);
  options.scales.x.ticks.autoSkip = labels.length > 7;
  options.scales.x.ticks.maxTicksLimit = appState.range === "Since inception" ? (window.innerWidth < 760 ? 4 : 6) : 7;
  return chartRegister(title, appState.range, {type: "line", data: {labels, datasets}, options});
}
function barChart(title, rows, xKey, yKey){
  const clean=(rows || []).filter(r=>numeric(get(r,yKey))!==null);
  if (!clean.length) return `<div class="chart-card"><div class="chart-title"><strong>${safe(title)}</strong></div><div class="empty">Chart unavailable for the selected range.</div></div>`;
  const labels = clean.map(r => dateLabel(get(r,xKey)));
  const values = clean.map(r => numeric(get(r,yKey)) || 0);
  const monthReturn = new Map(monthlyRows().map(r => [fmtDate(r.month).slice(0, 7), numeric(r.return_roac)]));
  const barColors = clean.map((r, i) => { const ret = monthReturn.get(fmtDate(get(r,xKey)).slice(0, 7)); return ret === undefined || ret === null ? (values[i] >= 0 ? theme.positive : theme.negative) : returnBandColor(ret); });
  const options = chartCommonOptions(fmtCompactMoney);
  options.plugins.legend.display = false;
  options.scales.x.offset = true;
  options.scales.x.ticks.autoSkip = labels.length > 7;
  options.scales.x.ticks.maxTicksLimit = 7;
  return chartRegister(title, appState.range, {
    type: "bar",
    data: {
      labels,
      datasets: [{
        label: "P&L",
        data: values,
        backgroundColor: barColors,
        borderWidth: 0,
        borderRadius: 4,
        categoryPercentage: 0.72,
        barPercentage: 0.9,
        maxBarThickness: 96
      }]
    },
    options
  }, monthlyBandLegend());
}
// One colour rule for every monthly chart: red loss, amber below floor, green floor to target, blue above target.
function returnBandColor(value, floor=targetFloor(), target=targetReturn()){
  const v = numeric(value);
  if (v === null) return theme.textMuted;
  if (v < 0) return theme.negative;
  if (numeric(floor) === null || numeric(target) === null) return theme.positive;
  return v < floor ? theme.attention : v <= target ? theme.onTarget : theme.info;
}
function monthlyBandLegend(){
  const floor = targetFloor(), target = targetReturn();
  return `<div class="chart-legend"><span><i style="background:var(--band-negative)"></i>Negative</span><span><i style="background:var(--band-below)"></i>0-${safe(fmtPct(floor))}</span><span><i style="background:var(--band-target)"></i>On target ${safe(fmtPct(floor))}-${safe(fmtPct(target))}</span><span><i style="background:var(--band-above)"></i>Above target</span></div>`;
}
function monthlyPnlBarChart(title, rows){
  const clean=(rows || []).filter(r=>displayMonthPnl(r)!==null);
  if (!clean.length) return `<div class="chart-card"><div class="chart-title"><strong>${safe(title)}</strong></div><div class="empty">Chart unavailable for the selected range.</div></div>`;
  const labels = clean.map(r => dateLabel(r.month || r.Date));
  const values = clean.map(r => displayMonthPnl(r) || 0);
  const barColors = clean.map((r, i) => displayMonthReturn(r) === null ? (values[i] >= 0 ? theme.positive : theme.negative) : returnBandColor(displayMonthReturn(r)));
  const options = chartCommonOptions(fmtCompactMoney);
  options.layout = {padding: {right: monthlyLabelRoom()}};
  options.plugins.legend.display = false;
  options.scales.x.offset = true;
  options.scales.x.ticks.autoSkip = labels.length > 7;
  options.scales.x.ticks.maxTicksLimit = 7;
  return chartRegister(title, appState.range, {
    type: "bar",
    data: {
      labels,
      datasets: [{
        label: "P&L",
        data: values,
        backgroundColor: barColors,
        borderWidth: 0,
        borderRadius: 4,
        categoryPercentage: 0.72,
        barPercentage: 0.9,
        maxBarThickness: 96
      }]
    },
    options
  });
}
// Room right of the monthly charts for the Target and Floor labels; both monthly charts reserve it so they line up.
function monthlyLabelRoom(){ return window.innerWidth >= 760 ? 82 : 0; }
function monthlyReturnTargetChart(title, rows){
  const clean=(rows || []).filter(r=>displayMonthReturn(r)!==null);
  if (!clean.length) return `<div class="chart-card"><div class="chart-title"><strong>${safe(title)}</strong></div><div class="empty">Chart unavailable for the selected range.</div></div>`;
  const labels = clean.map(r => dateLabel(r.month || r.Date));
  const values = clean.map(r => displayMonthReturn(r) || 0);
  const target = targetReturn();
  const floor = targetFloor();
  const bandColor = (value) => returnBandColor(value, floor, target);
  const targetBandPlugin = {
    id: "targetBands",
    beforeDatasetsDraw(chart, args, opts) {
      const {ctx, chartArea, scales} = chart;
      if (!chartArea || !scales.y) return;
      const y = scales.y;
      const yTarget = y.getPixelForValue(opts.target);
      const yFloor = y.getPixelForValue(opts.floor);
      const yZero = y.getPixelForValue(0);
      const clamp = (value) => Math.max(chartArea.top, Math.min(chartArea.bottom, value));
      const band = (top, bottom, fill) => {
        const y1 = clamp(top);
        const y2 = clamp(bottom);
        const height = y2 - y1;
        if (height <= 0) return;
        ctx.fillStyle = fill;
        ctx.fillRect(chartArea.left, y1, chartArea.right - chartArea.left, height);
      };
      ctx.save();
      ctx.strokeStyle = theme.info;
      ctx.lineWidth = 1.5;
      ctx.setLineDash([6, 4]);
      ctx.beginPath();
      ctx.moveTo(chartArea.left, yTarget);
      ctx.lineTo(chartArea.right, yTarget);
      ctx.stroke();
      ctx.strokeStyle = theme.attention;
      ctx.lineWidth = 1.5;
      ctx.beginPath();
      ctx.moveTo(chartArea.left, yFloor);
      ctx.lineTo(chartArea.right, yFloor);
      ctx.stroke();
      ctx.setLineDash([]);
      ctx.strokeStyle = theme.borderStrong;
      ctx.lineWidth = 1;
      ctx.beginPath();
      ctx.moveTo(chartArea.left, yZero);
      ctx.lineTo(chartArea.right, yZero);
      ctx.stroke();
      ctx.restore();
    },
    afterDatasetsDraw(chart, args, opts) {
      const {ctx, chartArea, scales} = chart;
      if (!chartArea || !scales.y) return;
      ctx.save();
      ctx.font = '600 12px "Inter Variable", Inter, -apple-system, sans-serif';
      ctx.textAlign = "right";
      ctx.textBaseline = "middle";
      if (!opts.labels) { ctx.restore(); return; }
      ctx.textAlign = "left";
      ctx.fillStyle = theme.info;
      ctx.fillText(`Target ${fmtPct(opts.target)}`, chartArea.right + 8, scales.y.getPixelForValue(opts.target) - 7);
      ctx.fillStyle = theme.attention;
      ctx.fillText(`Floor ${fmtPct(opts.floor)}`, chartArea.right + 8, scales.y.getPixelForValue(opts.floor) + 7);
      ctx.restore();
    }
  };
  const options = chartCommonOptions(fmtPct);
  options.scales.x.offset = true;
  options.scales.x.ticks.autoSkip = labels.length > 7;
  options.scales.x.ticks.maxTicksLimit = 7;
  const sideLabels = monthlyLabelRoom() > 0;
  options.plugins.targetBands = {floor, target, labels: sideLabels};
  options.layout = {padding: {right: monthlyLabelRoom()}};
  options.plugins.legend.display = false;
  const lineKeys = sideLabels ? "" : `<span><i class="line dashed" style="color:var(--color-info)"></i>Target ${safe(fmtPct(target))}</span><span><i class="line dashed" style="color:var(--color-attention)"></i>Floor ${safe(fmtPct(floor))}</span>`;
  const footer = `<div class="chart-legend">${lineKeys}<span><i style="background:var(--band-negative)"></i>Negative</span><span><i style="background:var(--band-below)"></i>0-${safe(fmtPct(floor))}</span><span><i style="background:var(--band-target)"></i>On target ${safe(fmtPct(floor))}-${safe(fmtPct(target))}</span><span><i style="background:var(--band-above)"></i>Above target</span></div>`;
  return chartRegister(title, appState.range, {
    type: "bar",
    data: {
      labels,
      datasets: [{
        label: "Monthly return",
        data: values,
        backgroundColor: values.map(v => bandColor(v)),
        borderWidth: 0,
        borderRadius: 4,
        categoryPercentage: 0.72,
        barPercentage: 0.9,
        maxBarThickness: 96
      }]
    },
    options,
    plugins: [targetBandPlugin]
  }, footer);
}
function openShortRows(){
  const rows = data.positions.open_option_shorts || data.open_shorts.items || [];
  const q = appState.openSearch.trim().toUpperCase();
  return rows.filter(row => {
    const m = numeric(row.moneyness);
    const tone = riskTone(row);
    const riskOk = appState.openRisk === "all"
      || (appState.openRisk === "itm" && tone === "bad")
      || (appState.openRisk === "near" && tone === "warn")
      || (appState.openRisk === "clear" && (tone === "good" || tone === "blue"));
    const optionType = String(row.option_type || "").toLowerCase();
    const typeOk = appState.openType === "all"
      || (appState.openType === "puts" && optionType.includes("put"))
      || (appState.openType === "calls" && optionType.includes("call"));
    const text = `${row.ticker || ""} ${row.option_type || ""} ${row.strike || ""} ${row.expiration || ""}`.toUpperCase();
    return riskOk && typeOk && (!q || text.includes(q)) && m !== null;
  });
}
function openShortColumns(){
  return [
    {key:"ticker",label:"Ticker",format:(v,r)=>`${dot(r)}<strong>${safe(v)}</strong>`},
    {key:"option_type",label:"Type"},
    {key:"strike",label:"Strike",format:v=>fmtMoney(v,2),num:true},
    {key:"expiration",label:"Expiry",format:fmtDate},
    {key:"days_to_expiration",label:"DTE",num:true},
    {key:"current_price",label:"Current",format:v=>fmtMoney(v,2),num:true},
    {key:"moneyness",label:"Moneyness",format:fmtPct,num:true,className:moneynessCls},
    {key:"quantity",label:"Qty",num:true},
    {key:"accounting_open_premium",label:"Open strategy balance",value:r=>numeric(r.accounting_open_premium) || 0,format:v=>fmtMoney(v,2),num:true,className:cls},
    {key:"strategy_premium_collected",label:"Net strategy balance",value:r=>numeric(r.strategy_premium_collected) || 0,format:v=>fmtMoney(v,2),num:true,className:cls},
    {key:"projected_pnl",label:"Projected P&L",format:v=>fmtMoney(v,2),num:true,className:cls},
    {key:"covered_status",label:"Backing",format:labelize}
  ];
}
function openShortToolbar(){
  return `<div class="toolbar">
    ${segmentedControl("risk",["all","itm","near","clear"],appState.openRisk)}
    ${segmentedControl("type",["all","puts","calls"],appState.openType)}
    <input data-open-search value="${safe(appState.openSearch)}" placeholder="Filter ticker, strike, expiry" aria-label="Filter open option shorts by ticker, strike or expiry">
  </div>`;
}
function riskPill(row){
  const tone = riskTone(row);
  if (tone === "bad") return "ITM";
  if (tone === "warn") return "Near";
  if (tone === "blue") return "Deep OTM";
  return "OK";
}
function riskCards(rows, limit=null){
  const top = limit === null ? (rows || []) : (rows || []).slice(0, limit);
  if (!top.length) return `<div class="panel muted">No open shorts match the filters.</div>`;
  return `<div class="risk-grid">${top.map(r => {
    const tone = riskTone(r);
    const premium = numeric(r.strategy_premium_collected) || 0;
    return `<div class="risk-card"><div class="risk-head"><div><div class="risk-title">${safe(r.ticker)} ${safe(r.option_type)} ${safe(fmtDec(r.strike,2))}</div><div class="muted">${safe(fmtDate(r.expiration))} - ${safe(r.days_to_expiration)} DTE</div></div><span class="pill ${tone}">${safe(riskPill(r))}</span></div><div class="risk-meta"><span>Current ${safe(fmtMoney(r.current_price,2))}</span><span>Moneyness ${safe(fmtPct(r.moneyness))}</span><span>Qty ${safe(r.quantity)}</span><span>${labelize(r.covered_status)}</span><span>Net strategy balance ${safe(fmtMoney(premium,2))}</span><span>Opened ${safe(fmtDate(r.opened))}</span></div></div>`;
  }).join("")}</div>`;
}
function monthlyRows(){
  const cycles = new Map((data.tables.monthly_cycles || []).map(row => [fmtDate(row.month), row]));
  return (data.monthly.months || []).map(row => ({...(cycles.get(fmtDate(row.month)) || {}), ...row}));
}
function monthlyChartRows(){
  return monthlyRows();
}
function futureCycleRows(){
  return (data.monthly.future_months || []).map(row => {
    const cycle = row.cycle_projection || {};
    return {
      month: row.month,
      open_ticker_count: row.open_ticker_count,
      open_option_count: row.open_option_count,
      realized_cycle_pnl: cycle.realized_cycle_pnl,
      open_premium_collected: cycle.open_premium_collected,
      stock_unrealized_pnl: cycle.stock_unrealized_pnl,
      itm_call_stock_pnl: cycle.itm_call_stock_pnl,
      itm_put_unrealized_loss: cycle.itm_put_unrealized_loss,
      projected_cycle_pnl: cycle.projected_cycle_pnl,
      target_pnl: cycle.target_pnl,
      remaining_to_target: cycle.remaining_to_target,
      projected_return_roac: cycle.projected_return_roac,
    };
  });
}
function inventoryColumns(){
  return [
    {key:"ticker",label:"Ticker",format:v=>`<strong>${safe(v)}</strong>`,compact:true},
    {key:"lot_count",label:"Lots",value:r=>numeric(r.lot_count)||1,num:true,compact:true},
    {key:"buy_date",label:"Last assigned",format:fmtDate},
    {key:"shares",label:"Shares",num:true},
    {key:"cost_per_share",label:"Avg cost",format:v=>fmtMoney(v,2),num:true},
    {key:"current_price",label:"Current",format:v=>fmtMoney(v,2),num:true},
    {key:"covered_shares",label:"Covered shares",num:true},
    {key:"covered_strike",label:"Covered strike",format:(v,r)=>r.covered_strike_mixed ? "Mixed" : fmtMoney(v,2),num:true},
    {key:"unrealized_pnl",label:"Unrealized",format:fmtMoney,num:true,className:cls}
  ];
}
function decisionData(){
  return appState.decisionLab || data.decision_lab || {};
}
function decisionActiveCycle(){
  return (data.monthly || {}).active_cycle || ((data.dashboard || {}).monthly_target || {}).cycle_projection || {};
}
function activeCycleWaterfall(c){
  const parts = [
    ["Realized cycle P&L", c.realized_cycle_pnl],
    ["Open strategy balance", c.open_premium_collected],
    ["ITM call stock P&L", c.itm_call_stock_pnl],
    ["ITM put assignment P&L", c.itm_put_unrealized_loss],
    ["Projected cycle P&L", c.projected_cycle_pnl],
    ["Target P&L", c.target_pnl],
    ["Remaining", c.remaining_to_target],
  ];
  const max = Math.max(...parts.map(p => Math.abs(numeric(p[1]) || 0)), 1);
  const returnTone = bandTone(c.projected_return_roac, c.target_floor ?? targetFloor(), c.target_return ?? targetReturn());
  return `<div class="waterfall" style="margin-top:12px">${parts.map(([label,value]) => {
    let tone = cls(value);
    if (label === "Target P&L") tone = "neutral";
    if (label === "Projected cycle P&L") tone = returnTone;
    if (label === "Remaining") tone = (numeric(value) || 0) > 0 ? "warn-text" : "blue";
    return `<div class="water-row"><strong>${safe(label)}</strong><div class="bar-track"><div class="bar ${tone}" style="width:${Math.max(4, Math.abs(numeric(value) || 0) / max * 100)}%"></div></div><div class="mono ${tone}">${fmtMoney(value)}</div></div>`;
  }).join("")}</div>`;
}
function activeCycleBlock(){
  const c = decisionActiveCycle();
  if (!c || !Object.keys(c).length) return "";
  const snap = currentSnapshot();
  const returnTone = bandTone(c.projected_return_roac, c.target_floor ?? targetFloor(), c.target_return ?? targetReturn());
  return `
    ${sectionHead("Active Cycle Target & Exposure")}
    <div class="grid two">
      <div class="panel">
        <h3>${safe(c.cycle_label || "Active cycle")}</h3>
        <div class="sub">Expiries ${safe((c.expiry_dates || []).join(", ") || "n/a")} · DTE ${safe(c.min_dte)}-${safe(c.max_dte)} · ${fmtNum(c.open_ticker_count ?? c.open_contract_count)} tickers</div>
        ${activeCycleWaterfall(c)}
      </div>
      <div class="grid metrics" style="grid-template-columns:repeat(2,minmax(0,1fr))">
        ${card("Projected RoAC", fmtPct(c.projected_return_roac), `Target ${safe(fmtPct(c.target_return ?? targetReturn()))}`, returnTone, returnTone === "neg" ? "alert" : returnTone === "warn-text" ? "caution" : "")}
        ${card("Cycle put exposure", fmtMoney(c.cycle_put_exposure), `${safe(fmtMoney(c.cycle_itm_put_exposure))} ITM`)}
        ${card("Portfolio put exposure", fmtMoney(c.portfolio_put_exposure), `${safe(fmtMoney(c.portfolio_itm_put_exposure))} ITM`)}
        ${card("ITM put cash required", fmtMoney(snap.itm_put_cash_required ?? c.portfolio_itm_put_exposure), `${safe(snap.itm_put_contracts || 0)} ITM puts`, (numeric(snap.itm_put_cash_required ?? c.portfolio_itm_put_exposure) || 0) > 0 ? "neg" : "")}
        ${card("ITM put unrealized loss", fmtMoney(c.itm_put_unrealized_loss), "Active cycle signal", c.itm_put_unrealized_loss ? "neg" : "", c.itm_put_unrealized_loss ? "alert" : "")}
        ${card("Covered-call upside foregone", fmtMoney(c.covered_call_upside_foregone), "Active cycle signal", c.covered_call_upside_foregone ? "warn-text" : "")}
      </div>
    </div>`;
}
function optionDataStatusText(){
  const status = ((decisionData().option_market_data || {}).status) || {};
  if (status.last_fetched_at) {
    return `${safe(status.provider || "option data")} fetched ${safe(fmtLocalDateTime(status.last_fetched_at))} · ${safe(fmtNum(status.contract_count || 0))} contracts`;
  }
  return `${safe(status.provider || "option data")} ${safe(status.status || "not fetched")} · ${safe(fmtNum(status.contract_count || 0))} contracts`;
}
function optionDataControls(){
  const status = ((decisionData().option_market_data || {}).status) || {};
  const notice = status.message ? `<div class="option-status">${safe(status.message)}</div>` : "";
  const dated = status.provider === "marketdata" ? `<div class="option-status mono"><strong>Quotes: ${safe(fmtDate(status.quote_date))}</strong> · ${fmtNum(status.credits_used)} / ${fmtNum(status.account_daily_limit)} daily credits used</div><div>Download for ${safe(fmtDate(status.latest_quote_date || status.quote_date))}: ${fmtNum(status.prepared_request_count ?? ((status.request_count || 0) - (status.missing_request_count || 0)))} / ${fmtNum(status.request_count)} selections ready${status.missing_request_count ? ` · ${fmtNum(status.missing_request_count)} pending` : ""}</div>` : "";
  return `<div class="option-controls"><div><div class="metric-label">Option data</div>${dated}<div class="option-status mono">${optionDataStatusText()}</div>${notice}<div class="error" id="optionFetchError" role="alert"></div></div><button id="fetchOptionData" class="action-btn" type="button">Fetch option data</button></div>`;
}
function decisionActionRows(){
  return dataTable("decision-actions", decisionData().ticker_situations || [], [
    {key:"priority",label:"Priority",format:v=>`<span class="pill ${safe(v)}">${safe(v)}</span>`},
    {key:"ticker",label:"Ticker",format:v=>`<strong>${safe(v)}</strong>`},
    {key:"category",label:"Category"},
    {key:"objective",label:"Objective"},
    {key:"realized_pnl",label:"Realized P&L",format:fmtMoney,num:true,className:cls},
    {key:"unrealized_pnl",label:"Current unrealized",format:fmtMoney,num:true,className:cls},
    {key:"total_pnl",label:"Ticker total",format:fmtMoney,num:true,className:cls},
    {key:"signal_label",label:"Decision signal"},
    {key:"signal_value",label:"Signal value",format:fmtMoney,num:true,className:cls},
    {key:"expiry",label:"Expiry",format:fmtDate},
    {key:"dte",label:"DTE",num:true},
    {key:"recommendation",label:"Recommendation"},
    {key:"supporting_signals",label:"Signals",format:v=>Array.isArray(v)?safe(v.join(" · ")):safe(v)}
  ], {title:"Ticker-level action queue", wide:true, pin:["priority","ticker"]});
}
function mini(label, value, tone="", wide=false){
  return `<div class="candidate-mini ${wide ? "wide" : ""}"><b>${safe(label)}</b><span class="mono ${tone}">${safe(value)}</span></div>`;
}
function currentCandidateState(s){
  const open = (s.open_options || []).map(o=>`${safe(o.type)} ${fmtMoney(o.strike,2)} ${fmtDate(o.expiry)}${numeric(o.dte)!==null?` / ${safe(o.dte)} DTE`:""}`).join(" · ");
  return `<div class="state-title">Current state</div><div class="state-grid">
    ${mini("Current", fmtMoney(s.current_price,2))}
    ${mini("Assigned", `${fmtNum(s.assigned_shares || 0)} shares${s.assignment_date ? ` · ${fmtDate(s.assignment_date)}` : ""}`, "", true)}
    ${mini("Cost basis", fmtMoney(s.cost_basis,2))}
    ${mini("Realized", fmtMoney(s.realized_pnl), cls(s.realized_pnl))}
    ${mini("Unrealized", fmtMoney(s.current_unrealized), cls(s.current_unrealized))}
    ${mini("Ticker total", fmtMoney(s.ticker_total), cls(s.ticker_total))}
    ${mini("Open options", open || `${fmtNum(s.open_contracts || 0)} contracts`, "", true)}
  </div>`;
}
const candidateWidths = {action:214,contract_count:90,strike:92,expiry:116,dte:60,premium:160,roll_close_cost:124,roll_new_credit:128,roll_net_credit:168,incremental_exit_pnl:168,expected_value:140,expected_value_vs_current:160,exercise_result:116,no_exercise_result:136,upside_left:150,upside_foregone:196,exercise_probability:168,delta:96,liquidity:110,tradeability:124,quote_date:116,price_source:230,score:70,score_reason:420};
function candidateTable(rows, status={}, tableKey=""){
  if (!rows || !rows.length) {
    const msg = status.message || "No actionable provider contract found for this ticker/action.";
    return `<div class="panel empty" style="margin:8px 0 0">${safe(msg)}${status.near_miss_message ? `<br>${safe(status.near_miss_message)}` : ""}</div>`;
  }
  const nearMiss = status.near_miss_message ? `<div class="note" style="margin:8px 0 0">${safe(status.near_miss_message)}</div>` : "";
  const tableId = "candidate-" + String(tableKey).toLowerCase().replace(/[^a-z0-9]+/g, "-");
  return nearMiss + dataTable(tableId, rows || [], [
    {key:"action",label:"Action"},
    {key:"contract_count",label:"Contracts",format:v=>numeric(v)===null?"n/a":fmtNum(v),num:true},
    {key:"strike",label:"Strike",format:v=>numeric(v)===null?"n/a":fmtMoney(v,2),num:true},
    {key:"expiry",label:"Expiry",format:fmtDate},
    {key:"dte",label:"DTE",num:true},
    {key:"premium",label:"Premium or new credit",format:fmtMoney,num:true,className:cls},
    {key:"roll_close_cost",label:"Est. close cost",format:fmtMoney,num:true},
    {key:"roll_new_credit",label:"Est. new credit",format:fmtMoney,num:true,className:cls},
    {key:"roll_net_credit",label:"Net credit after close",format:fmtMoney,num:true,className:cls},
    {key:"incremental_exit_pnl",label:"Exit proceeds change",format:fmtMoney,num:true,className:cls},
    {key:"expected_value",label:"Scenario estimate",format:fmtMoney,num:true,className:cls},
    {key:"expected_value_vs_current",label:"Scenario vs current",format:fmtMoney,num:true,className:cls},
    {key:"exercise_result",label:"If exercised",format:fmtMoney,num:true,className:cls},
    {key:"no_exercise_result",label:"If not exercised",format:fmtMoney,num:true,className:cls},
    {key:"upside_left",label:"Added upside room",format:fmtMoney,num:true,className:cls},
    {key:"upside_foregone",label:"Current price above strike",format:fmtMoney,num:true,className:v=>(numeric(v)||0)>0?"warn-text":"neutral"},
    {key:"exercise_probability",label:"Delta exercise proxy",format:v=>numeric(v)===null?"n/a":`${(Math.abs(Number(v))*100).toFixed(1)}%`,num:true},
    {key:"delta",label:"Delta/risk",format:v=>numeric(v)===null?"n/a":Math.abs(Number(v)).toFixed(2),num:true},
    {key:"liquidity",label:"Liquidity"},
    {key:"tradeability",label:"Tradeability"},
    {key:"quote_date",label:"Quote date",format:fmtDate},
    {key:"price_source",label:"Price source",format:v=>`<span title="${safe(v)}">${safe(v)}</span>`},
    {key:"score",label:"Score",num:true},
    {key:"score_reason",label:"Score reason",format:v=>`<span title="${safe(v)}">${safe(v)}</span>`}
  ], {wide:true, compact:true, count:false, pin:["action","strike","expiry"], widths:candidateWidths});
}
function candidateCard(row){
  const rows = row.candidates || [row.recommended, ...(row.alternatives || [])].filter(Boolean);
  return `<div class="candidate-card"><div><div class="candidate-action">${safe(row.ticker)} · ${safe(row.category)}</div><div class="sub">${safe(row.objective)}</div></div>${currentCandidateState(row.current_state || {})}${candidateTable(rows, row.candidate_status || {}, `${row.ticker}-${row.category}`)}</div>`;
}
function decisionCandidates(){
  const rows = decisionData().recommendation_candidates || [];
  if (!rows.length) return `<div class="panel empty">No recommendation candidates.</div>`;
  return `<div class="grid">${rows.map(candidateCard).join("")}</div>`;
}
function decisionStrikeQuality(){
  const s = decisionData().strike_quality || {};
  const putRows = (s.put_entry_quality || {}).bucket_summary || [];
  const callRows = (s.call_exit_quality || {}).bucket_summary || [];
  const qualityValues = [...putRows, ...callRows].map(r => numeric(r.lifecycle_pnl) || 0);
  const qualityRange = {min: Math.min(0, ...qualityValues), max: Math.max(0, ...qualityValues)};
  return `<div class="grid two-even">
    ${strikeQualityChart("Put Entry Quality", putRows, qualityRange, PUT_TARGET_RISK)}
    ${strikeQualityChart("Call / Exit Quality", callRows, qualityRange, null)}
  </div><div style="height:12px"></div><div class="grid">
    ${strikeQualityTable("Put risk bucket lifecycle", putRows)}
    ${strikeQualityTable("Call risk bucket lifecycle", callRows)}
  </div>`;
}
const PUT_TARGET_RISK = {min: 0.15, max: 0.25};
function bucketBounds(label){
  const nums = String(label || "").match(/[0-9.]+/g) || [];
  const v = nums.map(n => Number(n) / 100);
  if (/^<=?/.test(label)) return {lo: 0, hi: v[0]};
  if (/^>/.test(label)) return {lo: v[0], hi: 1};
  return {lo: v[0], hi: v[1]};
}
function bucketInRange(label, band){
  if (!band) return true;
  const b = bucketBounds(label);
  return b.lo >= band.min - 1e-9 && b.hi <= band.max + 1e-9;
}
function strikeQualityChart(title, rows, range=null, band=PUT_TARGET_RISK){
  const options = chartCommonOptions(fmtCompactMoney);
  options.plugins.legend.display = false;
  if (range) { options.scales.y.suggestedMin = range.min; options.scales.y.suggestedMax = range.max; }
  return chartRegister(title, "Lifecycle P&L by risk bucket", {
    type:"bar",
    data:{labels:(rows || []).map(r=>r.bucket),datasets:[{label:"Lifecycle P&L",data:(rows || []).map(r=>numeric(r.lifecycle_pnl)===null?null:r.lifecycle_pnl),backgroundColor:(rows || []).map(r=>(numeric(r.lifecycle_pnl)||0)<0?theme.negative:bucketInRange(r.bucket, band)?theme.positive:theme.attention),borderWidth:0,borderRadius:4}]},
    options
  }, band ? `<div class="chart-legend"><span><i style="background:var(--color-positive)"></i>In target range ${Math.round(band.min*100)}-${Math.round(band.max*100)}%</span><span><i style="background:var(--color-attention)"></i>Outside range</span><span><i style="background:var(--color-negative)"></i>Loss</span></div>` : `<div class="chart-legend"><span><i style="background:var(--color-positive)"></i>Profit</span><span><i style="background:var(--color-negative)"></i>Loss</span></div>`);
}
function strikeQualityTable(title, rows){
  return dataTable(title.toLowerCase().replaceAll(" ","-"), rows || [], [
    {key:"bucket",label:"Risk bucket"},
    {key:"count",label:"Trades",num:true},
    {key:"avg_assignment_risk_proxy",label:"Avg risk",format:fmtPct,num:true},
    {key:"opening_premium",label:"Premium",format:fmtMoney,num:true,className:cls},
    {key:"option_pnl",label:"Option P&L",format:fmtMoney,num:true,className:cls},
    {key:"stock_pnl",label:"Stock P&L",format:fmtMoney,num:true,className:cls},
    {key:"unrealized_drag",label:"Unrealized",format:fmtMoney,num:true,className:cls},
    {key:"lifecycle_pnl",label:"Lifecycle P&L",format:fmtMoney,num:true,className:cls},
    {key:"pnl_per_capital",label:"P&L/capital",format:fmtPct,num:true},
    {key:"attribution_rate",label:"Attributed",format:fmtPct,num:true}
  ], {title, wide:true});
}
function severityPill(value){
  const text = String(value || "info");
  const tone = /error|fail/i.test(text) ? "bad" : /warn/i.test(text) ? "warn" : "blue";
  return `<span class="pill ${tone}">${safe(text.charAt(0).toUpperCase() + text.slice(1))}</span>`;
}
// Machine timestamps inside notes are shown in local time.
const localizeTimestamps = (text) => safe(text).replace(/\\d{4}-\\d{2}-\\d{2}T\\d{2}:\\d{2}(:\\d{2}(\\.\\d+)?)?(Z|[+-]\\d{2}:\\d{2})?/g, m => fmtLocalDateTime(m));
function decisionCoverage(){
  const notes = decisionData().coverage_notes || [];
  if (!notes.length) return `<div class="panel empty">No coverage notes.</div>`;
  return `<ul class="note-rows">${notes.map(n=>`<li>${severityPill(n.severity)}<span>${localizeTimestamps(n.message)}</span></li>`).join("")}</ul>`;
}
__DECISION_RESPONSE_JS__
async function loadDecisionLab(){
  if (appState.decisionLabLoading) return;
  appState.decisionLabLoading = true;
  appState.decisionLabError = "";
  setUpdating(true, "Loading Decision Lab...");
  try {
    const response = await fetch("/api/decision-lab" + window.location.search, {
      credentials: "same-origin",
      headers: {"Accept": "application/json"}
    });
    const payload = await readDecisionLabResponse(response);
    appState.decisionLab = payload;
    data.decision_lab = payload;
  } catch (err) {
    appState.decisionLabError = err && err.message || String(err);
  } finally {
    appState.decisionLabLoading = false;
    setUpdating(false);
    if (appState.active === "decision_lab") render();
  }
}
function renderDecisionLab(){
  const decision = decisionData();
  if (decision.deferred || (!appState.decisionLab && !decision.error)) {
    if (!appState.decisionLabLoading && !appState.decisionLabError) {
      setTimeout(loadDecisionLab, 0);
    }
    $("decision_lab").innerHTML = loadingPanel(
      "Loading Decision Lab...",
      "",
      appState.decisionLabError
    );
    const retry = $("retryDashboardLoad");
    if (retry) retry.addEventListener("click", loadDecisionLab);
    return;
  }
  if (!decision || decision.error) {
    $("decision_lab").innerHTML = `<div class="panel"><h2>Decision Lab unavailable</h2><p class="error">${safe(decision?.error || "Decision data has not loaded.")}</p></div>`;
    return;
  }
  $("decision_lab").innerHTML = `
    ${optionDataControls()}
    ${sectionHead("Action Needed")}
    ${decisionActionRows()}
    ${sectionHead("Recommendation Candidates / Recovery Planner")}
    <div class="sub">Current position appears first as the comparison baseline, not a ranking. Scenario estimates use delta as a rough exercise weight and current stock-price inputs, not a future price forecast. Expiries have different horizons. Estimates exclude future trading fees.</div>
    ${decisionCandidates()}
    ${sectionHead("Strike Selection Quality")}
    ${decisionStrikeQuality()}
    ${sectionHead("Data Coverage Notes")}
    ${decisionCoverage()}
  `;
}
function renderHeader(){
  const d=data.dashboard || {}, freshness=d.data_freshness || {}, price=freshness.price_coverage || {}, issue=d.issue_summary || {};
  const priced=price.priced_count ?? price.stocks_fetched ?? price.fetched ?? 0;
  const required=price.required_count ?? price.stocks_requested ?? price.requested ?? 0;
  const missing=price.missing_count ?? Math.max(required-priced,0);
  $("heroTitle").textContent = pageTitles[appState.active] || "Dashboard";
  $("subtitle").textContent = `${data.source?.label || "IBKR Flex"} - ${dashboardLoaded ? `portfolio as of ${fmtDate(d.request?.as_of)}` : "loading portfolio data"}`;
  $("statusStrip").innerHTML = [
    dashboardLoaded ? badge(`${priced}/${required} priced`, missing > 0 ? "bad" : "good") : badge("Loading", "blue"),
    badge(`${issue.total_count ?? 0} actionable issues`, issue.severity === "error" ? "bad" : (issue.total_count || 0) ? "warn" : "good"),
    dashboardLoaded ? badge(`Prices updated ${fmtLocalTime(freshness.prices_updated_at)}`) : badge("IBKR Flex")
  ].join("");
  renderBasisControl();
}
function renderDashboard(){
  const snap=currentSnapshot(), shorts=openShortRows();
  $("dashboard").innerHTML = `
    <div class="grid metrics">
      ${card("YTD total P&L", fmtMoney(snap.ytd_total_pnl), snap.unrealized_adjusted ? "Realized YTD + current unrealized" : "Realized P&L only", cls(snap.ytd_total_pnl))}
      ${card("YTD realized P&L", fmtMoney(snap.ytd_realized_pnl), "Options, stock P&L, and dividends", cls(snap.ytd_realized_pnl))}
      ${card("Current unrealized", fmtMoney(snap.current_unrealized_pnl), `Options ${safe(fmtMoney(snap.current_option_unrealized_pnl))}${numeric(snap.current_put_assignment_unrealized_pnl) ? ` (net option balance ${safe(fmtMoney(snap.current_option_premium_unrealized_pnl))}, ITM put unrealized loss ${safe(fmtMoney(snap.current_put_assignment_unrealized_pnl))})` : ""} / Stock ${safe(fmtMoney(snap.current_stock_unrealized_pnl))}`, cls(snap.current_unrealized_pnl))}
      ${card("YTD annualized TWR", fmtPct(snap.ytd_annualized_twr), snap.unrealized_adjusted ? "Unrealized-adjusted" : "Realized only", cls(snap.ytd_annualized_twr))}
    </div>
    ${activeCycleBlock()}
    ${sectionHead("Assigned Holdings and Exposure")}
    ${dataTable("dashboard-inventory", data.positions.inventory || [], inventoryColumns(), {title:"Assigned holdings", compact:true})}
    ${sectionHead("Open Option Shorts", `${shorts.length} rows after filters.`)}
    ${openShortToolbar()}
    ${dataTable("dashboard-open-shorts", shorts, openShortColumns(), {title:"Open option shorts", rowClass:rowRiskClass, wide:true})}
  `;
}
function renderMonthly(){
  const rows = monthlyRows();
  const chartRows = monthlyChartRows();
  const filtered = rangeFiltered(chartRows, "month");
  const future = futureCycleRows();
  $("monthly").innerHTML = `
    ${sectionHead("Monthly Performance")}
    ${rangePicker()}
    <div class="grid two-even">
      ${monthlyReturnTargetChart("Monthly Return vs Target", filtered)}
      ${monthlyPnlBarChart("Monthly P&L", filtered)}
    </div>
    <div style="height:12px"></div>
    ${dataTable("monthly-table", rows, [
      {key:"month",label:"Month",format:monthName},
      {key:"realized_options_pnl",label:"Options P&L",format:fmtMoney,num:true,className:cls},
      {key:"realized_stock_pnl",label:"Stock P&L",format:fmtMoney,num:true,className:cls},
      {key:"dividends",label:"Dividends",format:fmtMoney,num:true},
      {key:"total_realized_pnl",label:"Total realized",format:fmtMoney,num:true,className:cls},
      {key:"avg_capital",label:"Avg capital",format:fmtMoney,num:true},
      {key:"peak_capital",label:"Peak capital",format:fmtMoney,num:true},
      {key:"return_roac",label:"RoAC",format:fmtPct,num:true,className:cls},
      {key:"return_ropc",label:"RoPC",format:fmtPct,num:true,className:cls},
      {key:"open_premium_collected",label:"Open strategy balance",format:fmtMoney,num:true,className:cls},
      {key:"projected_month_pnl",label:"Projected P&L",value:displayMonthPnl,format:fmtMoney,num:true,className:cls},
      {key:"projected_return_roac",label:"Projected RoAC",value:displayMonthReturn,format:fmtPct,num:true,className:v=>bandTone(v, targetFloor(), targetReturn())}
    ], {title:"Monthly table", subtitle:"Realized option P&L includes completed strategies. Linked rolls carry their net balance until final close, expiration or assignment.", wide:true})}
    ${sectionHead("Future Open Expiry Months")}
    ${dataTable("future-months", future, [
      {key:"month",label:"Month",format:monthName},
      {key:"open_ticker_count",label:"Open tickers",num:true},
      {key:"realized_cycle_pnl",label:"Realized cycle P&L",format:fmtMoney,num:true,className:cls},
      {key:"open_premium_collected",label:"Open strategy balance",format:fmtMoney,num:true,className:cls},
      {key:"itm_call_stock_pnl",label:"ITM call stock P&L",format:fmtMoney,num:true,className:cls},
      {key:"itm_put_unrealized_loss",label:"ITM put assignment P&L",format:fmtMoney,num:true,className:cls},
      {key:"projected_cycle_pnl",label:"Projected cycle P&L",format:fmtMoney,num:true,className:cls},
      {key:"target_pnl",label:"Target P&L",format:fmtMoney,num:true},
      {key:"remaining_to_target",label:"Remaining",format:fmtMoney,num:true,className:(v)=>numeric(v)>0?"warn-text":"blue"},
      {key:"projected_return_roac",label:"Projected RoAC",format:fmtPct,num:true,className:v=>bandTone(v, targetFloor(), targetReturn())}
    ], {title:"Future expiry months", small:true})}
  `;
}
function assignmentQualityData(){
  return appState.assignmentQuality || data.assignment_quality || {};
}
async function loadAssignmentQuality(){
  if (appState.assignmentQualityLoading) return;
  appState.assignmentQualityLoading = true;
  appState.assignmentQualityError = "";
  try {
    const response = await fetch("/api/assignment-quality", {
      credentials: "same-origin",
      headers: {"Accept": "application/json"}
    });
    const payload = await response.json();
    if (!response.ok) throw new Error(payload.error || `HTTP ${response.status}`);
    appState.assignmentQuality = payload;
  } catch (err) {
    appState.assignmentQualityError = err && err.message || String(err);
  } finally {
    appState.assignmentQualityLoading = false;
    if (appState.active === "assignment_quality") render();
  }
}
function assignmentRowsForHorizon(horizon=appState.assignmentHorizon){
  const aq = assignmentQualityData();
  const rows = horizon === "to_as_of"
    ? (aq.cohort_detail || aq.lot_detail || [])
    : (aq.horizon_detail || []).filter(r => String(r.horizon) === String(horizon));
  return rows.filter(r => appState.assignmentYear === "all" || String(r.assignment_year) === String(appState.assignmentYear));
}
function assignmentRows(){
  return assignmentRowsForHorizon(appState.assignmentHorizon);
}
function assignmentLotRows(){
  const aq = assignmentQualityData();
  const rows = appState.assignmentHorizon === "to_as_of"
    ? (aq.lot_detail || [])
    : (aq.horizon_detail || []).filter(r => String(r.horizon) === String(appState.assignmentHorizon));
  return rows.filter(r => appState.assignmentYear === "all" || String(r.assignment_year) === String(appState.assignmentYear));
}
function assignmentTickerRows(){
  const rows = assignmentRows();
  const groups = {};
  rows.forEach(r => {
    const ticker = String(r.ticker || "n/a");
    const g = groups[ticker] ||= {ticker, lots:0, assigned_shares:0, assigned_capital:0, assigned_put_pnl:0, post_assignment_put_pnl:0, put_pnl:0, call_cashflow_pnl:0, actual_stock_pnl:0, hold_stock_pnl:0, opportunity_cost:0, actual_total_pnl:0, counterfactual_total_pnl:0, delta_actual_minus_hold:0};
    g.lots += numeric(r.lots) || 1;
    g.assigned_shares += numeric(r.assigned_shares) || numeric(r.original_shares) || 0;
    ["assigned_capital","assigned_put_pnl","post_assignment_put_pnl","put_pnl","call_cashflow_pnl","actual_stock_pnl","hold_stock_pnl","opportunity_cost","actual_total_pnl","counterfactual_total_pnl","delta_actual_minus_hold"].forEach(k => { g[k] += numeric(r[k]) || 0; });
  });
  return Object.values(groups).map(r => ({
    ...r,
    actual_roi: r.assigned_capital ? r.actual_total_pnl / r.assigned_capital : null,
    hold_roi: r.assigned_capital ? r.counterfactual_total_pnl / r.assigned_capital : null,
    delta_roi: r.assigned_capital ? r.delta_actual_minus_hold / r.assigned_capital : null,
    decision_read: assignmentDecision(r.delta_actual_minus_hold, r.assigned_capital)
  })).sort((a,b)=>(numeric(a.delta_actual_minus_hold)||0)-(numeric(b.delta_actual_minus_hold)||0));
}
function assignmentSummary(rows=assignmentRows()){
  const lots = rows.length;
  const sum = (key) => rows.reduce((acc, r) => acc + (numeric(r[key]) || 0), 0);
  const deltaRows = rows.filter(r => numeric(r.delta_actual_minus_hold) !== null);
  const assignedCapital = sum("assigned_capital");
  const actualTotal = sum("actual_total_pnl");
  const holdTotal = sum("counterfactual_total_pnl");
  const delta = sum("delta_actual_minus_hold");
  return {
    lots,
    assigned_capital: assignedCapital,
    assigned_shares: sum("assigned_shares") || sum("original_shares"),
    put_pnl: sum("put_pnl"),
    call_cashflow_pnl: sum("call_cashflow_pnl"),
    actual_stock_pnl: sum("actual_stock_pnl"),
    hold_stock_pnl: sum("hold_stock_pnl"),
    opportunity_cost: sum("opportunity_cost"),
    actual_total_pnl: actualTotal,
    counterfactual_total_pnl: holdTotal,
    delta_actual_minus_hold: delta,
    actual_roi: assignedCapital ? actualTotal / assignedCapital : null,
    hold_roi: assignedCapital ? holdTotal / assignedCapital : null,
    delta_roi: assignedCapital ? delta / assignedCapital : null,
    actual_beat_hold_rate: deltaRows.length ? deltaRows.filter(r => (numeric(r.delta_actual_minus_hold) || 0) > 0).length / deltaRows.length : null
  };
}
function assignmentDecision(delta, capital){
  const d = numeric(delta) || 0, c = numeric(capital) || 0;
  if (d <= -1500 || (c > 0 && d / c <= -0.10)) return "Graduate candidate";
  if (d > 0) return "Wheel worked better";
  return "Small difference";
}
function assignmentDecisionPill(value){
  const text = String(value || "Small difference");
  const tone = text === "Graduate candidate" ? "warn" : text === "Wheel worked better" ? "good" : "blue";
  return `<span class="pill ${tone}">${safe(text)}</span>`;
}
function assignmentDeltaColor(delta, capital=0){
  const d = numeric(delta) || 0;
  const close = Math.max(500, Math.abs(numeric(capital) || 0) * 0.02);
  if (d > close) return theme.positive;
  if (d < -close) return theme.negative;
  return theme.attention;
}
function assignmentDeltaCls(delta, row={}){
  const d = numeric(delta) || 0;
  const close = Math.max(500, Math.abs(numeric(row.assigned_capital) || 0) * 0.02);
  if (d > close) return "pos";
  if (d < -close) return "neg";
  return "warn-text";
}
function assignmentHorizonLabel(h){
  if (String(h) === "to_as_of") return "To current";
  return String(h || "n/a");
}
function assignmentCohortRows(){
  const rows = assignmentRows();
  const groups = {};
  rows.forEach(r => {
    const year = String(r.assignment_year || "n/a");
    const g = groups[year] ||= {assignment_year: year, lots:0, assigned_capital:0, actual_total_pnl:0, counterfactual_total_pnl:0, delta_actual_minus_hold:0, opportunity_cost:0};
    g.lots += numeric(r.lots) || 1;
    ["assigned_capital","actual_total_pnl","counterfactual_total_pnl","delta_actual_minus_hold","opportunity_cost"].forEach(k => { g[k] += numeric(r[k]) || 0; });
  });
  return Object.values(groups).sort((a,b)=>String(a.assignment_year).localeCompare(String(b.assignment_year)));
}
function assignmentHorizonRows(){
  const controls = assignmentQualityData().controls || {};
  const horizons = controls.horizons || ["to_as_of"];
  return horizons.map(h => {
    const rows = assignmentRowsForHorizon(h);
    const summary = assignmentSummary(rows);
    return {
      ...summary,
      horizon: h,
      label: assignmentHorizonLabel(h),
      complete_lots: rows.length,
      total_lots: h === "to_as_of" ? rows.length : ((assignmentQualityData().lot_detail || []).filter(r => appState.assignmentYear === "all" || String(r.assignment_year) === String(appState.assignmentYear)).length)
    };
  });
}
function assignmentHorizontalOptions(valueFormatter){
  const options = chartCommonOptions(valueFormatter);
  options.indexAxis = "y";
  options.plugins.tooltip.callbacks.label = function(item){
    const label = item.dataset.label ? `${item.dataset.label}: ` : "";
    return `${label}${valueFormatter(item.parsed.x)}`;
  };
  options.scales.x = {
    grid: {color: cssColor("--color-border", "#26383b")},
    border: {color: theme.borderStrong},
    afterFit: fitAxisHeight,
    ticks: {color: theme.textMuted, font: {size: 12, weight: 500}, callback: (value) => valueFormatter(value)}
  };
  options.scales.y = {
    grid: {display: false},
    afterFit: fitAxisWidth,
    ticks: {color: theme.text, font: {size: 12, weight: 600}, autoSkip: false}
  };
  return options;
}
function assignmentOutcomeChart(summary){
  const options = chartCommonOptions(fmtCompactMoney);
  options.plugins.legend.display = false;
  const rows = [
    {label:"Actual", value:summary.actual_total_pnl, color:theme.accent},
    {label:"Hold", value:summary.counterfactual_total_pnl, color:theme.counterfactual},
    {label:"Difference", value:summary.delta_actual_minus_hold, color:assignmentDeltaColor(summary.delta_actual_minus_hold, summary.assigned_capital)}
  ];
  return chartRegister("Actual vs Hold Outcome", "same selected cohort and horizon", {
    type: "bar",
    data: {labels: rows.map(r => r.label), datasets: [{label:"P&L", data: rows.map(r => numeric(r.value)||0), backgroundColor: rows.map(r => r.color), borderWidth:0, borderRadius:2}]},
    options
  });
}
function assignmentTickerDeltaChart(rows){
  const sorted = [...(rows || [])].sort((a,b)=>(numeric(a.delta_actual_minus_hold)||0)-(numeric(b.delta_actual_minus_hold)||0));
  const clean = sorted.length > 18 ? [...sorted.slice(0,9), ...sorted.slice(-9)] : sorted;
  if (!clean.length) return `<div class="chart-card"><div class="chart-title"><strong>Ticker Delta Ranking</strong></div><div class="empty">Chart unavailable.</div></div>`;
  const labels = clean.map(r => r.ticker);
  const values = clean.map(r => numeric(r.delta_actual_minus_hold) || 0);
  const options = assignmentHorizontalOptions(fmtCompactMoney);
  options.plugins.legend.display = false;
  return chartRegister("Ticker Delta Ranking", "actual less hold; green wheel wins, red hold wins", {
    type: "bar",
    data: {labels, datasets: [{label:"Actual less hold", data: values, backgroundColor: clean.map(r => assignmentDeltaColor(r.delta_actual_minus_hold, r.assigned_capital)), borderWidth:0, borderRadius:2}]},
    options
  });
}
function sharedPnlRange(...groups){
  const values = groups.flat().flatMap(r => [r.actual_total_pnl, r.counterfactual_total_pnl, r.delta_actual_minus_hold].map(v => numeric(v) || 0));
  if (!values.length) return null;
  return {min: Math.min(0, ...values), max: Math.max(0, ...values)};
}
function assignmentCohortChart(rows, range=null){
  if (!rows.length) return `<div class="chart-card"><div class="chart-title"><strong>Assignment Cohorts</strong></div><div class="empty">Chart unavailable.</div></div>`;
  const labels = rows.map(r => String(r.assignment_year));
  const options = chartCommonOptions(fmtCompactMoney);
  if (range) { options.scales.y.suggestedMin = range.min; options.scales.y.suggestedMax = range.max; }
  return chartRegister("Assignment Cohorts", "selected horizon, grouped by assignment year", {
    type: "bar",
    data: {labels, datasets: [
      {label:"Actual path", data: rows.map(r => numeric(r.actual_total_pnl)||0), backgroundColor:theme.accent, borderWidth:0, borderRadius:2},
      {label:"Hold counterfactual", data: rows.map(r => numeric(r.counterfactual_total_pnl)||0), backgroundColor:theme.counterfactual, borderWidth:0, borderRadius:2},
      {label:"Actual less hold", data: rows.map(r => numeric(r.delta_actual_minus_hold)||0), backgroundColor:rows.map(r => assignmentDeltaColor(r.delta_actual_minus_hold, r.assigned_capital)), borderWidth:0, borderRadius:2}
    ]},
    options
  });
}
function assignmentHorizonChart(rows, range=null){
  if (!rows.length) return `<div class="chart-card"><div class="chart-title"><strong>Hold Exit Horizon</strong></div><div class="empty">Chart unavailable.</div></div>`;
  const labels = rows.map(r => r.label === "To current" ? "Current" : r.label);
  const options = chartCommonOptions(fmtCompactMoney);
  if (range) { options.scales.y.suggestedMin = range.min; options.scales.y.suggestedMax = range.max; }
  return chartRegister("Hold Exit Horizon", "same cohort filter; fixed windows require price history", {
    type: "bar",
    data: {labels, datasets: [
      {label:"Actual path", data: rows.map(r => numeric(r.actual_total_pnl)||0), backgroundColor:theme.accent, borderWidth:0, borderRadius:2},
      {label:"Hold counterfactual", data: rows.map(r => numeric(r.counterfactual_total_pnl)||0), backgroundColor:theme.counterfactual, borderWidth:0, borderRadius:2},
      {label:"Actual less hold", data: rows.map(r => numeric(r.delta_actual_minus_hold)||0), backgroundColor:rows.map(r => assignmentDeltaColor(r.delta_actual_minus_hold, r.assigned_capital)), borderWidth:0, borderRadius:2}
    ]},
    options
  });
}
function assignmentComponentTable(summary){
  const rows = [
    {component:"Put premiums", actual:summary.put_pnl, hold:"included in hold", note:"Assigned-put premium plus later post-assignment put premiums."},
    {component:"Call cashflows", actual:summary.call_cashflow_pnl, hold:0, note:"Covered-call premium and assignment cashflows in the actual wheel path."},
    {component:"Assigned-stock P&L", actual:summary.actual_stock_pnl, hold:summary.hold_stock_pnl, note:"Actual stock sale/current P&L versus the theoretical hold stock P&L."},
    {component:"Estimated redeployment income lost", actual:0, hold:-summary.opportunity_cost, note:"Assigned strike notional compounded at the monthly redeployment rate while capital is tied in stock."}
  ];
  return dataTable("assignment-components", rows, [
    {key:"component",label:"Component"},
    {key:"actual",label:"Actual path",format:v=>typeof v === "number" ? fmtMoney(v) : safe(v),num:true,className:cls},
    {key:"hold",label:"Hold counterfactual",format:v=>typeof v === "number" ? fmtMoney(v) : safe(v),num:true},
    {key:"note",label:"Interpretation"}
  ], {title:"P&L construction", subtitle:"How the selected figures are built.", compact:true, count:false});
}
function assignmentEventRows(){
  const rows = assignmentLotRows();
  const groups = {};
  rows.forEach(r => {
    const key = [r.ticker, r.assignment_date, r.assignment_year, r.expiration, r.strike].join("|");
    const g = groups[key] ||= {ticker:r.ticker, assignment_date:r.assignment_date, assignment_year:r.assignment_year, expiration:r.expiration, strike:r.strike, contracts:0, original_shares:0, months_held:0, opportunity_cost:0, assigned_put_pnl:0, post_assignment_put_pnl:0, put_pnl:0, call_cashflow_pnl:0, actual_stock_pnl:0, actual_total_pnl:0, counterfactual_before_opportunity:0, counterfactual_total_pnl:0, delta_actual_minus_hold:0, assigned_capital:0};
    g.contracts += Math.max((numeric(r.original_shares) || 0) / 100, 1);
    ["original_shares","opportunity_cost","assigned_put_pnl","post_assignment_put_pnl","put_pnl","call_cashflow_pnl","actual_stock_pnl","actual_total_pnl","counterfactual_before_opportunity","counterfactual_total_pnl","delta_actual_minus_hold","assigned_capital"].forEach(k => { g[k] += numeric(r[k]) || 0; });
    g.months_held = Math.max(g.months_held, numeric(r.months_held) || 0);
  });
  return Object.values(groups).map(r => ({...r, decision_read: assignmentDecision(r.delta_actual_minus_hold, r.assigned_capital)})).sort((a,b)=>String(a.assignment_date).localeCompare(String(b.assignment_date)) || String(a.ticker).localeCompare(String(b.ticker)));
}
function renderAssignmentQuality(){
  const aq = assignmentQualityData();
  if (aq.deferred || (!appState.assignmentQuality && !aq.error)) {
    if (!appState.assignmentQualityLoading && !appState.assignmentQualityError) {
      setTimeout(loadAssignmentQuality, 0);
    }
    $("assignment_quality").innerHTML = loadingPanel(
      "Loading assignment quality...",
      "This analysis uses historical price data and loads only when the tab is opened.",
      appState.assignmentQualityError
    );
    const retry = $("retryDashboardLoad");
    if (retry) retry.addEventListener("click", loadAssignmentQuality);
    return;
  }
  if (aq.error) {
    $("assignment_quality").innerHTML = `<div class="panel"><h2>Assignment Quality Lab unavailable</h2><p class="error">${safe(aq.error)}</p></div>`;
    return;
  }
  const controls = aq.controls || {};
  const years = ["all", ...(controls.assignment_years || []).map(String)];
  const horizonRows = assignmentHorizonRows();
  const tickerRows = assignmentTickerRows();
  const rows = assignmentRows();
  const eventRows = assignmentEventRows();
  const summary = assignmentSummary(rows);
  const modeNote = appState.assignmentHorizon === "to_as_of"
    ? "Comparison uses current prices/open-call caps as of the dashboard date."
    : `Hold scenario assumes sale ${assignmentHorizonLabel(appState.assignmentHorizon)} after each assignment; incomplete lots are excluded.`;
  $("assignment_quality").innerHTML = `
    ${sectionHead("", "Actual wheel management versus a counterfactual hold of the assigned shares.")}
    <div class="toolbar">
      <label><span class="control-label">Assignment cohort</span><select id="assignmentYear">${years.map(y=>`<option value="${safe(y)}" ${String(y)===String(appState.assignmentYear)?"selected":""}>${safe(y==="all"?"Full period":y)}</option>`).join("")}</select></label>
      <label><span class="control-label">Hold exit horizon</span><select id="assignmentHorizon">${(controls.horizons || ["to_as_of"]).map(h=>`<option value="${safe(h)}" ${String(h)===String(appState.assignmentHorizon)?"selected":""}>${safe(assignmentHorizonLabel(h))}</option>`).join("")}</select></label>
      ${badge(`Redeployment assumption ${fmtPct(controls.opportunity_monthly_rate)} monthly, compounded`, "blue")}
    </div>
    <div class="grid metrics">
      ${card("Actual path P&L", fmtMoney(summary.actual_total_pnl), "Assigned put + post-assignment options + stock P&L", cls(summary.actual_total_pnl))}
      ${card("Hold counterfactual", fmtMoney(summary.counterfactual_total_pnl), `${assignmentHorizonLabel(appState.assignmentHorizon)} net of redeployment cost`)}
      ${card("Wheel advantage", fmtMoney(summary.delta_actual_minus_hold), "Actual path minus hold counterfactual", assignmentDeltaCls(summary.delta_actual_minus_hold, summary))}
      ${card("Ticker win rate", fmtPct(summary.actual_beat_hold_rate), "Share of selected rows where wheel beat hold")}
    </div>
    <div class="section-note" style="margin:12px 0 0">${safe(modeNote)} The hold counterfactual subtracts estimated redeployment income lost: assigned strike notional compounded at ${fmtPct(controls.opportunity_monthly_rate)} per month. Strike notional is cumulative context, not peak dollars held at one time.</div>
    <div style="height:12px"></div>
    <div class="grid two-even">${assignmentOutcomeChart(summary)}${assignmentTickerDeltaChart(tickerRows)}</div>
    <div class="footnote">Actual is assigned-put premium plus post-assignment option cashflows and assigned-stock P&L. Hold is the assigned shares held to the selected horizon, less estimated redeployment income lost. Difference is actual less hold.</div>
    <div style="height:12px"></div>
    ${assignmentComponentTable(summary)}
    ${sectionHead("Cohorts and Horizons")}
    <div class="grid two-even">${(() => { const cohortRows = assignmentCohortRows(); const range = sharedPnlRange(cohortRows, horizonRows); return assignmentCohortChart(cohortRows, range) + assignmentHorizonChart(horizonRows, range); })()}</div>
    <div class="footnote">Both charts share one scale. 6M/12M/18M assume the assigned shares were sold at that post-assignment date; lots without enough elapsed time or price history are excluded from that horizon.</div>
    ${sectionHead("Ticker Detail")}
    ${dataTable("assignment-tickers", tickerRows, [
      {key:"ticker",label:"Ticker",format:v=>`<strong>${safe(v)}</strong>`},
      {key:"lots",label:"Events",num:true},
      {key:"assigned_shares",label:"Shares assigned",num:true},
      {key:"put_pnl",label:"Put premiums",format:fmtMoney,num:true,className:cls},
      {key:"call_cashflow_pnl",label:"Call cashflows",format:fmtMoney,num:true,className:cls},
      {key:"actual_stock_pnl",label:"Stock P&L",format:fmtMoney,num:true,className:cls},
      {key:"actual_total_pnl",label:"Actual total",format:fmtMoney,num:true,className:cls},
      {key:"counterfactual_total_pnl",label:"Hold total",format:fmtMoney,num:true},
      {key:"delta_actual_minus_hold",label:"Wheel advantage",format:fmtMoney,num:true,className:assignmentDeltaCls},
      {key:"delta_roi",label:"Advantage / notional",format:fmtPct,num:true,className:(v,row)=>assignmentDeltaCls(row.delta_actual_minus_hold,row)},
      {key:"decision_read",label:"Read",format:assignmentDecisionPill}
    ], {title:"Ticker assignment quality", subtitle:"Actual total = assigned-put premium + post-assignment puts + calls + stock P&L. Hold total is the selected hold counterfactual.", wide:true})}
    ${sectionHead("Open Call Cap Exposure")}
    ${dataTable("assignment-caps", aq.open_call_caps || [], [
      {key:"ticker",label:"Ticker"},
      {key:"assignment_date",label:"Assigned",format:fmtDate},
      {key:"remaining_shares",label:"Shares",num:true},
      {key:"covered_shares",label:"Covered",num:true},
      {key:"assignment_strike",label:"Basis",format:v=>fmtMoney(v,2),num:true},
      {key:"current_price",label:"Price",format:v=>fmtMoney(v,2),num:true},
      {key:"open_call_min_strike",label:"Call strike",format:v=>fmtMoney(v,2),num:true},
      {key:"cap_drag",label:"Cap drag",format:fmtMoney,num:true,className:v=>(numeric(v)||0)>0?"warn-text":"neutral"}
    ], {title:"Covered-call cap drag", small:true})}
    ${sectionHead("Assignment Event Detail")}
    ${dataTable("assignment-lots", eventRows, [
      {key:"ticker",label:"Ticker"},
      {key:"assignment_date",label:"Assigned",format:fmtDate},
      {key:"assignment_year",label:"Year",num:true},
      {key:"expiration",label:"Put expiry",format:fmtDate},
      {key:"strike",label:"Strike",format:v=>fmtMoney(v,2),num:true},
      {key:"contracts",label:"Contracts",format:v=>fmtDec(v,0),num:true},
      {key:"original_shares",label:"Shares",num:true},
      {key:"months_held",label:"Months",format:v=>fmtDec(v,1),num:true},
      {key:"opportunity_cost",label:"Redeploy cost",format:fmtMoney,num:true},
      {key:"actual_total_pnl",label:"Actual total",format:fmtMoney,num:true,className:cls},
      {key:"counterfactual_before_opportunity",label:"Gross hold",format:fmtMoney,num:true},
      {key:"counterfactual_total_pnl",label:"Hold total",format:fmtMoney,num:true},
      {key:"delta_actual_minus_hold",label:"Wheel advantage",format:fmtMoney,num:true,className:assignmentDeltaCls},
      {key:"decision_read",label:"Read",format:assignmentDecisionPill}
    ], {title:"Assignment events", subtitle:"Identical contracts are grouped so repeated rows become one event.", wide:true, maxHeight:620})}
  `;
}
function renderTickers(){
  const rows = data.tickers.items || data.tables.per_ticker_totals || [];
  const years = ["all", ...[...new Set((data.tables.per_ticker_yearly || []).map(r => String(r.year)))].sort()];
  const q = appState.tickerSearch.trim().toUpperCase();
  const filtered = rows.filter(r => !q || String(r.ticker || "").toUpperCase().includes(q));
  const yearly = (data.tables.per_ticker_yearly || []).filter(r => (appState.tickerYear === "all" || String(r.year) === appState.tickerYear) && (!q || String(r.ticker || "").toUpperCase().includes(q)));
  $("tickers").innerHTML = `
    ${sectionHead("Per-Ticker P&L", "Ticker totals include realized options, realized stock, dividends, unrealized snapshot, and total P&L.")}
    <div class="toolbar"><input id="tickerSearch" value="${safe(appState.tickerSearch)}" placeholder="Filter ticker" aria-label="Filter tickers"></div>
    ${dataTable("ticker-totals", filtered, [
      {key:"ticker",label:"Ticker",format:v=>`<strong>${safe(v)}</strong>`,compact:true},
      {key:"realized_options_pnl",label:"Options P&L",format:fmtMoney,num:true,className:cls},
      {key:"realized_stock_pnl",label:"Stock P&L",format:fmtMoney,num:true,className:cls},
      {key:"dividends",label:"Dividends",format:fmtMoney,num:true,className:cls},
      {key:"combined_realized_pnl",label:"Realized",format:fmtMoney,num:true,className:cls},
      {key:"unrealized_pnl",label:"Unrealized",format:fmtMoney,num:true,className:cls},
      {key:"total_pnl",label:"Total P&L",format:fmtMoney,num:true,className:cls},
      {key:"current_price",label:"Price",format:v=>fmtMoney(v,2),num:true},
      {key:"open_option_count",label:"Open options",num:true,compact:true},
      {key:"inventory_share_count",label:"Shares",num:true,compact:true}
    ], {title:"Ticker totals", subtitle:"Cumulative ticker results.", compact:true})}
    ${sectionHead("Per-Year Ticker Realized P&L", "Year filter applies to this table.", `<select id="tickerYear" aria-label="Year for the per-year ticker table">${years.map(y=>`<option value="${safe(y)}" ${y===appState.tickerYear?"selected":""}>${safe(y==="all"?"All years":y)}</option>`).join("")}</select>`)}
    ${dataTable("ticker-yearly", yearly, [
      {key:"year",label:"Year",num:true,compact:true},
      {key:"ticker",label:"Ticker",format:v=>`<strong>${safe(v)}</strong>`,compact:true},
      {key:"options_pnl",label:"Options P&L",format:fmtMoney,num:true,className:cls},
      {key:"stock_realized_pnl",label:"Stock P&L",format:fmtMoney,num:true,className:cls},
      {key:"dividends",label:"Dividends",format:fmtMoney,num:true,className:cls},
      {key:"combined_realized",label:"Total realized",format:fmtMoney,num:true,className:cls}
    ], {title:"Per-year realized P&L", compact:true})}
  `;
}
function expectancyByYearRows(){
  return (data.tables.expectancy_by_year || []).filter(r => appState.expectancyYear === "all" || String(r.Year) === appState.expectancyYear);
}
function benchmarkMetricRows(){
  return data.tables.benchmark_metrics || [];
}
function expectancyTrendChart(){
  const rows = data.tables.expectancy_by_year || [];
  const clean = rows.filter(r => numeric(r["Win rate"]) !== null && r.Year && r.Category);
  if (!clean.length) return `<div class="chart-card"><div class="chart-title"><strong>Win Rate by Year</strong></div><div class="empty">Chart unavailable.</div></div>`;
  const years=[...new Set(clean.map(r=>String(r.Year)))].sort();
  const cats=[...new Set(clean.map(r=>String(r.Category)))].sort();
  const datasets = cats.map((cat, i) => {
    const byYear = new Map(clean.filter(r => String(r.Category) === cat).map(r => [String(r.Year), numeric(r["Win rate"])]));
    const lead = /option/i.test(cat);
    const style = lead ? {color: theme.accent, dash: []}
      : /chain/i.test(cat) ? {color: theme.info, dash: []}
      : /stock/i.test(cat) ? {color: "#8d9bb2", dash: [6, 4]}
      : {color: "#b8c4d6", dash: [2, 3]};
    const color = style.color;
    return {
      label: cat,
      data: years.map(year => byYear.has(year) ? byYear.get(year) : null),
      borderColor: color,
      backgroundColor: color,
      borderWidth: lead ? 2.5 : 1.5,
      borderDash: style.dash,
      clip: 6,
      pointRadius: lead ? 3 : 2.5,
      pointHoverRadius: 5,
      tension: 0,
      spanGaps: true,
      order: lead ? 0 : 1
    };
  });
  const options = chartCommonOptions(fmtPct);
  options.scales.x.ticks.autoSkip = false;
  options.scales.y.min = 0;
  options.scales.y.max = 1;
  options.scales.y.ticks.stepSize = 0.25;
  options.layout = {padding: {top: 8}};
  return chartRegister("Win Rate by Year", "percentage of profitable trades", {type: "line", data: {labels: years, datasets}, options});
}
function renderPerformance(){
  const benchmark = (data.charts.benchmark_growth_by_range || {})[appState.range] || data.charts.benchmark_growth || [];
  const pnlRows = rangeFiltered(data.tables.options_cycle_pnl || [], "Date");
  const expectancyYears = ["all", ...[...new Set((data.tables.expectancy_by_year || []).map(r => String(r.Year)))].sort()];
  const expectancyRows = expectancyByYearRows();
  $("performance").innerHTML = `
    ${sectionHead("Yearly Performance", "Includes active-month TWR so inactive periods do not dilute trading-period performance.")}
    ${dataTable("yearly-mobile", realizedYearlyRows(), [
      {key:"year",label:"Year",num:true},
      {key:"realized_options_pnl",label:"Options P&L",format:fmtMoney,num:true,className:cls},
      {key:"realized_stock_pnl",label:"Stock P&L",format:fmtMoney,num:true,className:cls},
      {key:"dividends",label:"Dividends",format:fmtMoney,num:true},
      {key:"total_realized_pnl",label:"Realized",format:fmtMoney,num:true,className:cls},
      {key:"avg_capital",label:"Avg capital",format:fmtMoney,num:true},
      {key:"peak_capital",label:"Peak capital",format:fmtMoney,num:true},
      {key:"roac_year",label:"RoAC",format:fmtPct,num:true,className:cls},
      {key:"ropc_year",label:"RoPC",format:fmtPct,num:true,className:cls},
      {key:"annualized_twr",label:"Ann. TWR",format:fmtPct,num:true,className:cls},
      {key:"annualized_twr_active",label:"Ann. TWR active",format:fmtPct,num:true,className:cls}
    ], {title:"Yearly performance", wide:true})}
    <div style="height:12px"></div>
    ${sectionHead("Performance Charts")}
    ${rangePicker()}
    <div class="grid two-even">${lineChart("Cumulative Growth vs Benchmarks", benchmark, "Date", "Growth", "Series", v=>fmtDec(v,2)+"x")}${barChart("P&L by Options Cycle", pnlRows, "Date", "pnl")}</div>
    ${sectionHead("Benchmark Metrics", "WTPI was formerly PUTW. Its investment policy changed on 4 April 2025; earlier returns reflect the former policy.")}
    ${dataTable("benchmark-metrics", benchmarkMetricRows(), [
      {key:"Series",label:"Series"},
      {key:"CAGR",label:"CAGR",format:fmtPct,num:true},
      {key:"Volatility",label:"Volatility",format:fmtPct,num:true},
      {key:"Sharpe",label:"Sharpe",format:v=>fmtDec(v,2),num:true},
      {key:"Sortino",label:"Sortino",format:v=>fmtDec(v,2),num:true},
      {key:"Max Drawdown",label:"Max DD",format:fmtPct,num:true},
      {key:"Return 3M",label:"3M",format:fmtPct,num:true},
      {key:"Return 6M",label:"6M",format:fmtPct,num:true},
      {key:"Return YTD",label:"YTD",format:fmtPct,num:true},
      {key:"Return 1Y",label:"1Y",format:fmtPct,num:true},
      {key:"Return SI",label:"Since inception",format:fmtPct,num:true}
    ], {title:"Key performance metrics versus benchmarks", wide:true})}
    ${sectionHead("Expectancy Analysis", "", `<select id="expectancyYear" aria-label="Year for the expectancy analysis">${expectancyYears.map(y=>`<option value="${safe(y)}" ${y===appState.expectancyYear?"selected":""}>${safe(y==="all"?"All years":y)}</option>`).join("")}</select>`)}
    <div class="grid two-even">
      ${dataTable("expectancy", data.tables.expectancy || [], [
        {key:"Category",label:"Category"},
        {key:"Count",label:"Count",num:true},
        {key:"Win rate",label:"Win rate",format:fmtPct,num:true},
        {key:"Avg win",label:"Avg win",format:fmtMoney,num:true,className:cls},
        {key:"Avg loss",label:"Avg loss",format:fmtMoney,num:true,className:cls},
        {key:"Expectancy",label:"Expectancy",format:fmtMoney,num:true,className:cls},
        {key:"Total P&L",label:"Total P&L",format:fmtMoney,num:true,className:cls}
      ], {title:"Overall expectancy", small:true})}
      ${expectancyTrendChart()}
    </div>
    <div style="height:12px"></div>
    ${dataTable("expectancy-by-year", expectancyRows, [
      {key:"Year",label:"Year",num:true},
      {key:"Category",label:"Category"},
      {key:"Count",label:"Count",num:true},
      {key:"Win rate",label:"Win rate",format:fmtPct,num:true},
      {key:"Avg win",label:"Avg win",format:fmtMoney,num:true,className:cls},
      {key:"Avg loss",label:"Avg loss",format:fmtMoney,num:true,className:cls},
      {key:"Expectancy",label:"Expectancy",format:fmtMoney,num:true,className:cls},
      {key:"Total P&L",label:"Total P&L",format:fmtMoney,num:true,className:cls}
    ], {title:"Expectancy by year", wide:true})}
  `;
}
function renderDiagnostics(){
  const iss=data.issues || {}, sum=iss.summary || {}, aud=iss.audit_summary || {}, fresh=data.dashboard.data_freshness || {}, coverage=fresh.price_coverage || {};
  const priced=coverage.priced_count ?? coverage.stocks_fetched ?? coverage.fetched ?? 0;
  const required=coverage.required_count ?? coverage.stocks_requested ?? coverage.requested ?? 0;
  $("diagnostics").innerHTML = `
    ${sectionHead("Data Health", "Actionable issues are separated from expected IBKR audit notes.")}
    <div class="panel">
      <h3>IBKR import</h3>
      <p class="muted">Use this when Diagnostics shows a missing or deferred IBKR statement. It starts the import job; refresh data after it finishes.</p>
      <form id="importForm" method="post" action="/import?section=diagnostics">
        <button class="secondary" type="submit">Retry IBKR import</button>
      </form>
    </div>
    <div class="grid metrics">
      ${card("Actionable issues", fmtNum(sum.total_count || 0), "Warnings/errors requiring attention", sum.severity === "error" ? "neg" : (sum.total_count || 0) ? "warn-text" : "", sum.severity === "error" ? "alert" : (sum.total_count || 0) ? "caution" : "")}
      ${card("Audit notes", fmtNum(aud.total_count || 0), "Expected classification notes")}
      ${card("Current prices", `${safe(priced)}/${safe(required)}`, "Required pricing coverage", (required && priced < required) ? "neg" : "")}
      ${card("Source rows", fmtNum(data.source.row_count), data.source.kind || "source")}
      ${card("Prices updated", fmtLocalDateTime(fresh.prices_updated_at), "Local browser time")}
      ${card("Payload generated", fmtLocalDateTime(data.generated_at), "Local browser time")}
      ${card("App revision", String(data.app?.revision || "local").replace(/^options-roi-web-/,""), "Cloud Run revision")}
    </div>
    ${sectionHead("Actionable Issues")}
    ${dataTable("issues", iss.issues || [], [
      {key:"severity",label:"Severity",format:severityPill},
      {key:"category",label:"Category"},
      {key:"message",label:"Message"}
    ], {title:"Warnings and errors", wide:true})}
    ${sectionHead("Source and Coverage")}
    <div class="grid two-even">
      ${dataTable("sheet-counts", data.source.sheet_counts || [], [
        {key:"source_sheet",label:"Source",value:r=>r.source_sheet || r.sheet || r.name},
        {key:"rows",label:"Rows",num:true,value:r=>r.rows}
      ], {title:"Loaded rows by source", small:true})}
      ${dataTable("stock-prices", data.tables.stock_prices || [], [
        {key:"ticker",label:"Ticker"},
        {key:"price",label:"Price",format:v=>fmtMoney(v,2),num:true}
      ], {title:"Stock prices used", small:true, maxHeight:360})}
    </div>
    ${sectionHead("Unrealized and Cashflow Detail")}
    <div class="grid two-even">
      ${dataTable("unrealized-by-ticker", data.tables.unrealized_by_ticker || [], [
        {key:"ticker",label:"Ticker"},
        {key:"unrealized_pnl",label:"Unrealized P&L",format:fmtMoney,num:true,className:cls}
      ], {title:"Unrealized by ticker", small:true, maxHeight:360})}
      ${dataTable("dividends", data.tables.dividends || [], [
        {key:"ex_date",label:"Ex/pay date",format:fmtDate},
        {key:"ticker",label:"Ticker"},
        {key:"shares",label:"Shares",num:true},
        {key:"per_share",label:"Per share",format:v=>fmtMoney(v,2),num:true},
        {key:"cash",label:"Cash",format:fmtMoney,num:true,className:cls}
      ], {title:"Dividends", small:true, maxHeight:360})}
    </div>
    ${sectionHead("Reconciliation Notes")}
    <div class="note-list">${(data.reconciliation_notes || []).map(n=>`<div class="note"><strong>${safe(n.case)} - ${safe(n.status)}</strong><span class="muted">${safe(n.detail)}</span></div>`).join("")}</div>
    ${sectionHead("Audit Notes")}
    <details><summary>Show ${fmtNum(aud.total_count || 0)} audit notes</summary><div style="height:10px"></div>${dataTable("audit-notes", (iss.audit_notes || []).slice(0,600), [
      {key:"category",label:"Category"},
      {key:"severity",label:"Severity",format:severityPill},
      {key:"message",label:"Message"}
    ], {title:"Wheel audit notes", subtitle:"Expected non-wheel exclusions and classification notes.", wide:true})}</details>
    ${sectionHead("Capital Tail")}
    ${dataTable("capital-tail", data.tables.capital_daily_tail || [], [
      {key:"date",label:"Date",format:fmtDate},
      {key:"total",label:"Total capital",format:fmtMoney,num:true},
      {key:"shares_invested",label:"Shares invested",format:fmtMoney,num:true},
      {key:"puts_reserve",label:"Put reserve",format:fmtMoney,num:true}
    ], {title:"Capital daily tail", wide:true})}
  `;
}
function renderSettings(){
  const targetPct = fmtPctNumber(appState.targetReturn);
  const floorPct = fmtPctNumber(appState.targetFloor);
  $("settings").innerHTML = `
    <div class="grid two-even">
      <div class="panel">
        <h3>Monthly Target Band</h3>
        <p class="muted">Negative months are red, positive months below the floor are amber, months between the floor and the target are slate grey (on target), and months above the target are blue. The target is also used as the dashboard target.</p>
        <form id="targetSettingsForm" class="toolbar" style="align-items:end">
          <label>
            <span class="control-label">Lower band %</span>
            <input name="target_floor_pct" type="number" min="0" max="100" step="0.05" value="${safe(floorPct)}" style="min-width:150px">
          </label>
          <label>
            <span class="control-label">Upper band / target %</span>
            <input name="target_return_pct" type="number" min="0" max="100" step="0.05" value="${safe(targetPct)}" style="min-width:160px">
          </label>
          <button class="primary" type="submit">Apply</button>
        </form>
        <div class="error" id="targetSettingsError" role="alert"></div>
        <div class="footnote">Current band: floor ${safe(fmtPct(targetFloor()))}, target ${safe(fmtPct(targetReturn()))}. Below 0% is red; 0-${safe(fmtPct(targetFloor()))} is amber; ${safe(fmtPct(targetFloor()))}-${safe(fmtPct(targetReturn()))} is slate grey; above ${safe(fmtPct(targetReturn()))} is blue.</div>
      </div>
      <div class="panel">
        <h3>Display Basis</h3>
        <p class="muted">The realized/unrealized switch is used only on Dashboard where the top-level snapshot changes meaning.</p>
        <div class="segmented" data-basis-control role="group" aria-label="Display basis"><button type="button" data-value="1" class="${appState.includeUnrealized ? "active" : ""}" aria-pressed="${appState.includeUnrealized}">With unrealized</button><button type="button" data-value="0" class="${!appState.includeUnrealized ? "active" : ""}" aria-pressed="${!appState.includeUnrealized}">Realized only</button></div>
      </div>
    </div>
  `;
}
function renderMethodology(){
  $("methodology").innerHTML = `
    ${sectionHead("", "Same backend accounting as iOS, with web-only diagnostic breadth.")}
    <div class="grid two-even">
      <div class="panel"><h3>Source</h3><p>Production web and iOS read imported IBKR Flex data from Firestore. Streamlit remains the Google Sheets backup/control dashboard.</p><h3>Wheel scope</h3><p>Wheel P&L starts with assigned puts. Covered calls are included when backed by assignment-derived shares or valid covered-call roll replacements. Expected non-wheel exclusions are audit notes, not actionable issues.</p><h3>Realized option P&L</h3><p>Open options and continuing rolls remain outside realized P&L. Each linked roll carries premiums minus buybacks and fees forward; the full net result is recognized once at final close, expiration or assignment. Partial closures recognize only the quantity that ends.</p><h3>Active cycle</h3><p>The Dashboard target panel follows the nearest open option expiry cycle, while Monthly keeps closed calendar-month reporting and the future expiry table for reconciliation.</p></div>
      <div class="panel"><h3>Unrealized snapshot</h3><p>Current unrealized values are monitoring snapshots, not complete option mark-to-market accounting. Missing required prices suppress affected unrealized fields.</p><h3>Benchmarks</h3><p>Return metrics compare monthly strategy returns with aligned benchmark monthly series when coverage is complete.</p><h3>Refresh</h3><p>Refresh checks whether the IBKR source changed. If not, it updates current prices only and keeps the existing accounting pipeline.</p></div>
      <div class="panel"><h3>Colour key</h3><p>Colour means news, not the sign of a number.</p><ul class="colour-key"><li><span class="pos">Green</span> good news: a gain, a month on target, a put inside the 15-25% target range.</li><li><span class="neg">Red</span> bad news: a loss or a negative month.</li><li><span class="warn-text">Amber</span> caution: below the monthly floor, outside the target range, or a cost such as cap drag.</li><li><span class="blue">Blue</span> above the monthly target.</li><li><span class="neutral">Grey</span> no judgement: goals, benchmarks and the hold counterfactual.</li></ul></div>
    </div>
  `;
}
function renderPreservingInput(event, selector, updateState){
  const value = event.target.value;
  const selectionStart = event.target.selectionStart;
  const selectionEnd = event.target.selectionEnd;
  updateState(value);
  render();
  window.requestAnimationFrame(() => {
    const scope = document.querySelector(".section.active") || document;
    const next = scope.querySelector(selector) || document.querySelector(selector);
    if (!next) return;
    next.focus({preventScroll:true});
    if (typeof next.setSelectionRange === "function" && selectionStart !== null && selectionEnd !== null) {
      const start = Math.min(selectionStart, next.value.length);
      const end = Math.min(selectionEnd, next.value.length);
      next.setSelectionRange(start, end);
    }
  });
}
function bindControls(){
  const reloadApp = $("reloadApp");
  if (reloadApp && !reloadApp.dataset.bound) {
    reloadApp.dataset.bound = "1";
    reloadApp.addEventListener("click", () => {
      reloadApp.disabled = true;
      reloadApp.textContent = "Reloading...";
      setUpdating(true, "Reloading app...");
      const url = new URL(window.location.href);
      url.searchParams.set("v", Date.now().toString());
      window.location.replace(url.toString());
    });
  }
  const refreshForm = $("refreshForm");
  if (refreshForm) {
    refreshForm.action = (
      `/refresh?include_unrealized=${appState.includeUnrealized ? "1" : "0"}`
      + `&section=${encodeURIComponent(appState.active)}`
    );
    if (!refreshForm.dataset.bound) {
      refreshForm.dataset.bound = "1";
      refreshForm.addEventListener("submit", () => {
        const button = refreshForm.querySelector("button");
        if (button) {
          button.disabled = true;
          button.textContent = "Refreshing...";
        }
        setUpdating(true, "Refreshing data...");
      });
    }
  }
  const importForm = $("importForm");
  if (importForm && !importForm.dataset.bound) {
    importForm.dataset.bound = "1";
    importForm.addEventListener("submit", () => {
      const button = importForm.querySelector("button");
      if (button) {
        button.disabled = true;
        button.textContent = "Starting import...";
      }
      setUpdating(true, "Starting IBKR import...");
    });
  }
  document.querySelectorAll("[data-basis-control] button").forEach(btn => btn.addEventListener("click", () => {
    const next = btn.dataset.value !== "0";
    if (appState.includeUnrealized === next) return;
    appState.includeUnrealized = next;
    btn.closest("[data-basis-control]")?.querySelectorAll("button").forEach(button => {
      button.disabled = true;
      button.classList.toggle("active", (button.dataset.value !== "0") === next);
    });
    updateUrlState();
    scheduleRender();
  }));
  document.querySelectorAll(".rangeControl button").forEach(btn => btn.addEventListener("click", () => { appState.range = btn.dataset.value; render(); }));
  document.querySelectorAll('[data-open-control="risk"] button').forEach(btn => btn.addEventListener("click", () => { appState.openRisk = btn.dataset.value; render(); }));
  document.querySelectorAll('[data-open-control="type"] button').forEach(btn => btn.addEventListener("click", () => { appState.openType = btn.dataset.value; render(); }));
  document.querySelectorAll("[data-open-search]").forEach(input => input.addEventListener("input", (e) => {
    renderPreservingInput(e, "[data-open-search]", (value) => { appState.openSearch = value; });
  }));
  const tickerSearch = $("tickerSearch"); if (tickerSearch) tickerSearch.addEventListener("input", (e) => {
    renderPreservingInput(e, "#tickerSearch", (value) => { appState.tickerSearch = value; });
  });
  const tickerYear = $("tickerYear"); if (tickerYear) tickerYear.addEventListener("change", (e) => { appState.tickerYear = e.target.value; render(); });
  const expectancyYear = $("expectancyYear"); if (expectancyYear) expectancyYear.addEventListener("change", (e) => { appState.expectancyYear = e.target.value; render(); });
  const assignmentYear = $("assignmentYear"); if (assignmentYear) assignmentYear.addEventListener("change", (e) => { appState.assignmentYear = e.target.value; render(); });
  const assignmentHorizon = $("assignmentHorizon"); if (assignmentHorizon) assignmentHorizon.addEventListener("change", (e) => { appState.assignmentHorizon = e.target.value; render(); });
  const targetSettingsForm = $("targetSettingsForm");
  if (targetSettingsForm) targetSettingsForm.addEventListener("submit", async (e) => {
    e.preventDefault();
    const form = new FormData(targetSettingsForm);
    const nextTarget = Number(form.get("target_return_pct")) / 100;
    const nextFloor = Number(form.get("target_floor_pct")) / 100;
    if (!Number.isFinite(nextTarget) || !Number.isFinite(nextFloor)) return;
    const button = targetSettingsForm.querySelector("button[type='submit']");
    if (button) {
      button.disabled = true;
      button.textContent = "Saving...";
    }
    try {
      const response = await fetch("/api/settings/monthly-target-band", {
        method: "POST",
        credentials: "same-origin",
        headers: {"Content-Type": "application/json", "Accept": "application/json"},
        body: JSON.stringify({
          target_return: Math.max(nextTarget, 0),
          target_floor: Math.max(nextFloor, 0)
        })
      });
      if (!response.ok) {
        const text = await response.text();
        throw new Error(text.slice(0, 300) || `HTTP ${response.status}`);
      }
      const saved = await response.json();
      appState.targetReturn = Number(saved.target_return ?? nextTarget);
      appState.targetFloor = Number(saved.target_floor ?? nextFloor);
      updateUrlState();
      await loadDashboardData();
    } catch (err) {
      const saveError = $("targetSettingsError");
      if (saveError) saveError.textContent = `Could not save target band: ${(err && err.message) || err}`;
    } finally {
      if (button) {
        button.disabled = false;
        button.textContent = "Apply";
      }
    }
  });
  const optionFetch = $("fetchOptionData");
  if (optionFetch && !optionFetch.dataset.bound) {
    optionFetch.dataset.bound = "1";
    optionFetch.addEventListener("click", async () => {
      optionFetch.disabled = true;
      optionFetch.textContent = "Fetching...";
      setUpdating(true, "Fetching option data...");
      try {
        const response = await fetch("/api/decision-lab/options/refresh" + window.location.search, {
          method: "POST",
          credentials: "same-origin",
          headers: {"Accept": "application/json"}
        });
        const refreshed = await readDecisionLabResponse(response);
        data.decision_lab = refreshed;
        appState.decisionLab = refreshed;
        render();
      } catch (err) {
        optionFetch.disabled = false;
        optionFetch.textContent = "Fetch option data";
        const fetchError = $("optionFetchError");
        if (fetchError) fetchError.textContent = `Could not fetch option data: ${(err && err.message) || err}`;
      } finally {
        setUpdating(false);
      }
    });
  }
}
const sectionRenderers = {
  dashboard: renderDashboard,
  decision_lab: renderDecisionLab,
  assignment_quality: renderAssignmentQuality,
  monthly: renderMonthly,
  tickers: renderTickers,
  performance: renderPerformance,
  settings: renderSettings,
  diagnostics: renderDiagnostics,
  methodology: renderMethodology
};
function focusKey(el){
  // Identifies a control by what it does, so focus can return to it after its section is redrawn.
  if (!el || !el.closest || !el.closest(".section")) return "";
  const table = el.closest("[data-table]"), control = el.closest("[data-open-control]");
  return [el.tagName, el.id, el.name || "", el.dataset.value || "", el.dataset.sortKey || "", table ? table.dataset.table : "", control ? control.dataset.openControl : "", el.parentElement ? el.parentElement.className : ""].join("|");
}
function captureViewState(){
  // Remember keyboard focus and each table's scroll position before a redraw.
  const focused = document.activeElement;
  const state = {focus: focused && !["INPUT","TEXTAREA"].includes(focused.tagName) ? focusKey(focused) : "", scroll: {}};
  document.querySelectorAll(".section.active [data-table] > .table-scroll").forEach(scroll => {
    state.scroll[scroll.parentElement.dataset.table] = [scroll.scrollLeft, scroll.scrollTop];
  });
  return state;
}
function restoreViewState(state){
  const scope = document.querySelector(".section.active");
  if (!scope || !state) return;
  scope.querySelectorAll("[data-table] > .table-scroll").forEach(scroll => {
    const saved = state.scroll[scroll.parentElement.dataset.table];
    if (!saved) return;
    scroll.scrollLeft = saved[0];
    scroll.scrollTop = saved[1];
    scroll.classList.toggle("is-scrolled-x", scroll.scrollLeft > 0);
  });
  if (state.focus && (!document.activeElement || document.activeElement === document.body)) {
    const next = [...scope.querySelectorAll("button,select,a[href]")].find(el => focusKey(el) === state.focus);
    if (next) next.focus({preventScroll:true});
  }
}
function updateScrollCue(scroll){
  const card = scroll && scroll.parentElement;
  if (!card || !card.classList.contains("table-card")) return;
  const more = scroll.scrollLeft + scroll.clientWidth < scroll.scrollWidth - 2;
  card.classList.toggle("more-right", more);
  if (more) card.style.setProperty("--cue-top", `${scroll.offsetTop}px`);
}
function updateScrollCues(){
  document.querySelectorAll(".section.active .table-card > .table-scroll").forEach(updateScrollCue);
}
function layoutPinnedColumns(){
  // Tables that pin several columns need each one offset by the widths before it.
  // On phones only the first pinned column stays in place, to leave room for the data.
  const phone = window.matchMedia("(max-width:760px)").matches;
  document.querySelectorAll(".section.active table").forEach(table => {
    const heads = [...table.querySelectorAll("thead th[data-pin]")].sort((a,b) => a.cellIndex - b.cellIndex);
    if (heads.length < 2) return;
    const pinned = phone ? heads.slice(0, 1) : heads;
    let left = 0;
    heads.forEach(th => {
      const on = pinned.includes(th), last = th === pinned[pinned.length - 1];
      const width = th.getBoundingClientRect().width;
      table.querySelectorAll(`tr > :nth-child(${th.cellIndex + 1})`).forEach(cell => {
        cell.style.position = on ? "" : "static";
        cell.style.left = on ? `${left}px` : "";
        cell.classList.toggle("pin-edge", on && last);
      });
      if (on) left += width;
    });
  });
}
let floatHeadSource = null;
let floatHeadFrame = 0;
function updateFloatHead(){
  // On phones tables scroll with the page, so a copy of the column headings is held
  // under the top bar while a long table passes beneath it.
  const bar = $("floatHead");
  if (!bar) return;
  const topbar = document.querySelector(".topbar");
  const limit = topbar ? Math.max(0, topbar.getBoundingClientRect().bottom) : 0;
  let source = null;
  if (window.matchMedia("(max-width:760px)").matches) {
    for (const scroll of document.querySelectorAll(".section.active .table-scroll")) {
      const head = scroll.querySelector("thead");
      if (!head) continue;
      const rect = scroll.getBoundingClientRect();
      if (rect.top < limit && rect.bottom - head.offsetHeight * 2 > limit) { source = scroll; break; }
    }
  }
  if (!source) {
    if (floatHeadSource) bar.innerHTML = "";
    floatHeadSource = null;
    bar.hidden = true;
    return;
  }
  if (floatHeadSource !== source) {
    floatHeadSource = source;
    const table = source.querySelector("table"), head = table.querySelector("thead");
    const widths = [...head.querySelectorAll("th")].map(th => th.getBoundingClientRect().width);
    const clone = head.cloneNode(true);
    [...clone.querySelectorAll("th")].forEach((th, i) => {
      th.style.width = `${widths[i]}px`;
      th.style.position = "relative";
      th.style.left = "";
    });
    const copy = document.createElement("table");
    copy.style.width = `${table.getBoundingClientRect().width}px`;
    copy.appendChild(clone);
    bar.innerHTML = "";
    bar.appendChild(copy);
  }
  const rect = source.getBoundingClientRect();
  bar.hidden = false;
  bar.style.top = `${limit}px`;
  bar.style.left = `${rect.left}px`;
  bar.style.width = `${rect.width}px`;
  bar.classList.toggle("is-scrolled-x", source.scrollLeft > 0);
  const copy = bar.firstChild;
  copy.style.transform = `translateX(${-source.scrollLeft}px)`;
  copy.querySelectorAll("th.sticky-col").forEach(th => {
    const held = !th.dataset.pin || th.dataset.pin === "0";
    th.style.transform = held ? `translateX(${source.scrollLeft}px)` : "";
  });
}
function scheduleFloatHead(){
  if (floatHeadFrame) return;
  floatHeadFrame = window.requestAnimationFrame(() => { floatHeadFrame = 0; updateFloatHead(); });
}
function updateNavHint(){
  // Shows a fade and an arrow on the side where more tabs are waiting.
  const inner = document.querySelector(".topbar-inner"), nav = $("nav");
  if (!inner || !nav) return;
  const max = nav.scrollWidth - nav.clientWidth;
  inner.classList.toggle("nav-more-left", nav.scrollLeft > 4);
  inner.classList.toggle("nav-more-right", nav.scrollLeft < max - 4);
}
function showActiveTab(){
  const nav = $("nav"), active = nav && nav.querySelector("button.active");
  if (!active) return;
  if (nav.scrollWidth > nav.clientWidth + 1) {
    nav.scrollLeft = Math.max(0, active.offsetLeft - nav.offsetLeft - (nav.clientWidth - active.offsetWidth) / 2);
  }
  updateNavHint();
}
function fitTopbar(){
  // Gives the tabs their own row whenever they do not fit beside the buttons. When the
  // tabs sit on their own row, the name and buttons scroll away and only the tabs stay pinned.
  const bar = document.querySelector(".topbar"), inner = document.querySelector(".topbar-inner"), nav = $("nav");
  if (!bar || !inner || !nav) return;
  inner.classList.remove("nav-own-row");
  // Below 1420px the stylesheet already stacks the tabs; this covers wider screens with wider fonts.
  if (window.matchMedia("(min-width:1420px)").matches && nav.scrollWidth > nav.clientWidth + 1) inner.classList.add("nav-own-row");
  const rowsAbove = nav.offsetTop - 4;
  bar.style.top = rowsAbove > 16 ? `-${rowsAbove}px` : "";
  // A solid background keeps page content from showing through the pinned tab row.
  bar.classList.toggle("tabs-pinned", rowsAbove > 16);
  showActiveTab();
}
function setUpdating(isUpdating, message="Updating view..."){
  const indicator = $("viewUpdating");
  if (indicator) indicator.textContent = message;
  document.body.classList.toggle("is-rendering", Boolean(isUpdating));
  document.body.classList.toggle("is-loading", Boolean(isUpdating) && message !== "Updating view...");
}
function scheduleRender(){
  window.clearTimeout(appState.renderTimer);
  setUpdating(true);
  appState.renderTimer = window.setTimeout(() => {
    render();
    setUpdating(false);
  }, 20);
}
function render(){
  const renderStarted = performance.now();
  pendingCharts = [];
  const viewState = captureViewState();
  try {
    renderHeader();
    [...$("nav").children].forEach(b => {
      const current = b.dataset.section === appState.active;
      b.classList.toggle("active", current);
      if (current) b.setAttribute("aria-current", "page"); else b.removeAttribute("aria-current");
    });
    if (!dashboardLoaded) {
      const target = $(appState.active) || $("dashboard");
      if (target) target.innerHTML = loadingPanel();
      document.querySelectorAll(".section").forEach(s => s.classList.toggle("active", s.id === appState.active));
      bindControls();
      initCharts();
      return;
    }
    const renderer = sectionRenderers[appState.active];
    if (renderer) renderSection(appState.active, renderer);
    document.querySelectorAll(".section").forEach(s => s.classList.toggle("active", s.id === appState.active));
    bindControls();
    initCharts();
    layoutPinnedColumns();
    updateScrollCues();
    restoreViewState(viewState);
    floatHeadSource = null;
    updateFloatHead();
  } catch (err) {
    const target = $(appState.active);
    if (target) {
      target.innerHTML = `<div class="panel"><h2>Section failed to render</h2><p class="error">${safe(err && (err.stack || err.message) || err)}</p></div>`;
    }
    console.error(err);
  } finally {
    document.documentElement.dataset.lastRenderMs = String(Math.round(performance.now() - renderStarted));
  }
}
function renderSection(id, fn){
  try {
    fn();
  } catch (err) {
    const target = $(id);
    if (target) {
      target.innerHTML = `<div class="panel"><h2>${safe(id)} failed to render</h2><p class="error">${safe(err && (err.stack || err.message) || err)}</p></div>`;
    }
    console.error(err);
  }
}
function initNav(){
  $("nav").innerHTML = sections.map(([id,label]) => `<button type="button" data-section="${id}" class="${id === appState.active ? "active" : ""}"${id === appState.active ? ` aria-current="page"` : ""}>${safe(label)}</button>`).join("");
  [...$("nav").children].forEach(btn => btn.addEventListener("click", () => {
    appState.active = btn.dataset.section;
    updateUrlState();
    render();
    window.scrollTo({top:0,behavior:"instant"});
    showActiveTab();
  }));
  $("nav").addEventListener("scroll", updateNavHint, {passive:true});
  window.addEventListener("resize", () => { fitTopbar(); layoutPinnedColumns(); updateScrollCues(); floatHeadSource = null; updateFloatHead(); });
  window.addEventListener("scroll", scheduleFloatHead, {passive:true});
  // Scroll events do not bubble, so table scrolling is observed in the capture phase.
  document.addEventListener("scroll", (event) => {
    const el = event.target;
    if (!el || !el.classList || !el.classList.contains("table-scroll")) return;
    el.classList.toggle("is-scrolled-x", el.scrollLeft > 0);
    updateScrollCue(el);
    if (el === floatHeadSource) updateFloatHead();
  }, true);
  if (document.fonts && document.fonts.ready) document.fonts.ready.then(fitTopbar);
}
const initialSection = new URLSearchParams(window.location.search).get("section");
if (initialSection === "positions") {
  appState.active = "dashboard";
} else if (initialSection && sections.some(([id]) => id === initialSection)) {
  appState.active = initialSection;
}
initNav();
fitTopbar();
render();
loadDashboardData();
</script>
</body>
</html>""".replace(
    "__BASE_CSS__", BASE_CSS
).replace("__DECISION_RESPONSE_JS__", DECISION_RESPONSE_JS)
