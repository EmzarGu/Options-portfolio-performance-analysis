from __future__ import annotations

import json
import pytest

from fastapi.testclient import TestClient

import web_dashboard
from portfolio_backend import web_auth, web_data_service as web_data
from portfolio_backend.web_dashboard_templates import DASHBOARD_HTML


@pytest.fixture(autouse=True)
def explicit_test_cookie_secret(monkeypatch):
    monkeypatch.setenv("WEB_DASHBOARD_PASSWORD", "secret")
    monkeypatch.setenv("WEB_DASHBOARD_COOKIE_SECRET", "test-only-cookie-signing-secret-long-enough-for-validation")


def _embedded_dashboard_data(html: str):
    marker = '<script id="dashboard-data" type="application/json">'
    start = html.index(marker) + len(marker)
    end = html.index("</script>", start)
    return json.loads(html[start:end])


def _fake_dashboard_data():
    return {
        "app": {"revision": "options-roi-web-test", "restart_ts": ""},
        "generated_at": "2026-05-10T12:00:00+00:00",
        "source": {"label": "IBKR Flex", "kind": "ibkr_flex", "row_count": 1, "sheet_counts": []},
        "web": {"include_unrealized": True, "target_floor": 0.01, "target_return": 0.015},
        "dashboard": {
            "request": {"as_of": "2026-05-10", "include_unrealized": True, "selected_sheets": ["IBKR Flex"]},
            "data_freshness": {
                "prices_updated_at": "2026-05-10T12:00:00+00:00",
                "price_coverage": {"priced_count": 1, "required_count": 1, "missing_count": 0},
            },
            "snapshot": {
                "currency": "USD",
                "year": 2026,
                "ytd_total_pnl": 1000.0,
                "ytd_realized_pnl": 800.0,
                "current_unrealized_pnl": 200.0,
                "current_option_unrealized_pnl": 50.0,
                "current_stock_unrealized_pnl": 150.0,
                "ytd_annualized_twr": 0.12,
            },
            "monthly_target": {
                "month": "2026-05-31",
                "target_return": 0.015,
                "realized_month_pnl": 100.0,
                "projected_month_pnl": 125.0,
                "projected_return_roac": 0.02,
                "monthly_target_status": "beat",
            },
            "open_option_short_preview": [],
            "issue_summary": {"severity": "ok", "total_count": 0},
        },
        "positions": {"inventory": [], "open_option_shorts": []},
        "open_shorts": {"items": []},
        "tickers": {"items": []},
        "monthly": {
            "target_return": 0.015,
            "active_cycle": {
                "cycle": "2026-05",
                "projected_cycle_pnl": 125.0,
                "projected_return_roac": 0.02,
                "target_return": 0.015,
                "target_floor": 0.01,
                "portfolio_put_exposure": 0.0,
            },
            "current_month": {},
            "months": [],
            "future_months": [],
        },
        "yearly": {"years": []},
        "issues": {
            "summary": {"severity": "ok", "total_count": 0},
            "issues": [],
            "audit_summary": {"total_count": 0},
            "audit_notes": [],
            "coverage": {},
        },
        "tables": {
            "monthly_cycles": [],
            "yearly_realized": [],
            "yearly_with_unrealized": [],
            "per_ticker_yearly": [],
            "per_ticker_totals": [],
            "benchmark_metrics": [],
            "inventory": [],
            "open_options": [],
        },
        "charts": {
            "benchmark_growth": [],
            "monthly_returns": [],
            "monthly_returns_unrealized_adjusted": [],
        },
        "reconciliation_notes": [],
    }


def _fake_decision_lab_data():
    return {
        "summary": {"action_item_count": 0},
        "ticker_situations": [],
        "active_cycle": {
            "cycle_label": "June 2026",
            "expiry_dates": ["2026-06-18"],
            "min_dte": 20,
            "max_dte": 20,
            "open_ticker_count": 2,
            "open_contract_count": 2,
            "realized_cycle_pnl": 0.0,
            "open_premium_collected": 100.0,
            "itm_put_unrealized_loss": 0.0,
            "projected_pnl": 100.0,
            "target_pnl": 200.0,
            "remaining_to_target": 100.0,
            "projected_return_roac": 0.01,
            "target_return": 0.02,
            "target_floor": 0.01,
            "cycle_put_exposure": 10000.0,
            "cycle_itm_put_exposure": 0.0,
            "portfolio_put_exposure": 10000.0,
            "portfolio_itm_put_exposure": 0.0,
            "covered_call_upside_foregone": 0.0,
        },
        "option_market_data": {
            "status": {
                "provider": "cutemarkets",
                "source": "stored",
                "last_fetched_at": "2026-05-29T12:00:00+00:00",
                "contract_count": 10,
            }
        },
        "recommendation_candidates": [],
        "strike_quality": {},
        "coverage_notes": [],
    }


def test_web_dashboard_health_is_public(monkeypatch):
    monkeypatch.setenv("WEB_DASHBOARD_AUTH", "1")
    monkeypatch.setenv("WEB_DASHBOARD_PASSWORD", "secret")
    client = TestClient(web_dashboard.app)

    response = client.get("/health")

    assert response.status_code == 200
    assert response.json()["status"] == "ok"


def test_web_dashboard_redirects_to_login_without_session(monkeypatch):
    monkeypatch.setenv("WEB_DASHBOARD_AUTH", "1")
    monkeypatch.setenv("WEB_DASHBOARD_PASSWORD", "secret")
    client = TestClient(web_dashboard.app, follow_redirects=False)

    response = client.get("/")

    assert response.status_code == 303
    assert response.headers["location"] == "/login"


def test_web_dashboard_renders_when_auth_disabled(monkeypatch):
    monkeypatch.setenv("WEB_DASHBOARD_AUTH", "0")
    monkeypatch.setattr(
        web_dashboard,
        "_monthly_target_band_from_request",
        lambda _request: {"target_floor": 0.01, "target_return": 0.015, "source": "test"},
    )
    monkeypatch.setattr(
        web_data,
        '_build_dashboard_data',
        lambda **_: (_ for _ in ()).throw(AssertionError("dashboard page should render a shell only")),
    )
    client = TestClient(web_dashboard.app)

    response = client.get("/")

    assert response.status_code == 200
    shell_data = _embedded_dashboard_data(response.text)
    assert shell_data["loading"] is True
    assert shell_data["source"]["kind"] == "ibkr_flex"
    assert "Dashboard" in response.text
    assert "Decision Lab" in response.text
    assert "Assignment Quality Lab" in response.text
    assert "IBKR Flex" in response.text
    assert "dashboard-data" in response.text
    assert "Period" in response.text
    assert "With unrealized" in response.text
    assert "Reload app" in response.text
    assert "Open Option Shorts" in response.text
    assert "Positions" not in response.text
    assert "Settings" in response.text
    assert "Lower band %" in response.text
    assert "Upper band / target %" in response.text
    assert "Monthly Return vs Target" in response.text
    assert "Monthly P&amp;L vs Target" not in response.text
    assert response.headers["cache-control"] == "no-store, no-cache, must-revalidate, max-age=0"
    assert response.headers["pragma"] == "no-cache"
    assert response.headers["expires"] == "0"


def test_web_dashboard_keeps_backend_rebased_benchmark_growth_series():
    assert "trimFiniteGrowthRows" not in DASHBOARD_HTML


def test_web_dashboard_uses_one_semantic_visual_system():
    assert "--band-negative:var(--color-negative)" in DASHBOARD_HTML
    assert "--band-below:var(--color-attention)" in DASHBOARD_HTML
    assert "--band-target:var(--color-on-target)" in DASHBOARD_HTML
    assert "--band-above:var(--color-info)" in DASHBOARD_HTML
    # Moneyness text stays plain: the risk dot and the ITM edge carry the signal.
    assert 'const moneynessCls = () => "neutral";' in DASHBOARD_HTML
    assert 'projected < 0 ? "bad" : projected < floor ? "warn" : projected <= target ? "good" : "blue"' in DASHBOARD_HTML
    assert 'columns.find(c => c.key === "ticker") || columns[0]' in DASHBOARD_HTML
    assert ".pill.low,.pill.blue" in DASHBOARD_HTML
    assert "border-radius:var(--radius-control)" in DASHBOARD_HTML


def test_web_dashboard_uses_navy_design_system():
    # Design system (Nov 2026): navy layered surfaces, Inter, only risk rows tinted.
    assert "--color-surface:#101a29" in DASHBOARD_HTML
    assert "--radius-panel:12px" in DASHBOARD_HTML
    assert "@fontsource-variable/inter@5.2.8" in DASHBOARD_HTML
    assert "font:15px/1.45 var(--font-sans)" in DASHBOARD_HTML
    # Figures use lifted text tones so they keep their contrast on navy cards.
    assert ".pos{color:var(--text-positive)}.neg{color:var(--text-negative)}" in DASHBOARD_HTML
    assert ".risk-row-clear" not in DASHBOARD_HTML
    # KPI tiles get a coloured edge only when the template asks for one (real risk).
    assert 'function card(label, value, note="", klass="", edge="")' in DASHBOARD_HTML
    assert ".card.edge-alert{" in DASHBOARD_HTML
    # Tabular figures apply to numbers and tables, not to all text (hyphens stay tight).
    assert 'font-feature-settings:"tnum" 1,"cv05" 1' not in DASHBOARD_HTML
    # Teal marks only the active tab and the main action, not the selected period.
    assert ".segmented button.active,.segmented a.active{color:var(--text);background:var(--color-surface-raised)" in DASHBOARD_HTML
    # Monthly chart: dashed floor and target lines with labels, no shaded bands.
    assert "rgba(126,224,146,.11)" not in DASHBOARD_HTML
    assert "ctx.fillText(`Target ${fmtPct(opts.target)}`" in DASHBOARD_HTML
    # Both monthly charts reserve the same label room, so their months line up.
    assert DASHBOARD_HTML.count("options.layout = {padding: {right: monthlyLabelRoom()}};") == 2
    # Negative figures use the minus sign, which has no gap under tabular figures.
    assert 'const withMinus = (text) => String(text).replace(/^-/, "\u2212");' in DASHBOARD_HTML


def test_web_dashboard_charts_line_up_side_by_side():
    # Fixed axis room and HTML legends keep neighbouring plot areas aligned.
    assert "function fitAxisHeight(scale){ scale.height = Math.max(scale.height, 44); }" in DASHBOARD_HTML
    assert "function fitAxisWidth(scale){ scale.width = Math.max(scale.width, 60); }" in DASHBOARD_HTML
    assert "footer = chartLegendHtml(config) + footer;" in DASHBOARD_HTML
    assert "const range = sharedPnlRange(cohortRows, horizonRows);" in DASHBOARD_HTML


def test_web_dashboard_layout_fits_phones_and_keeps_tabs_reachable():
    # Active-cycle rows stack on narrow screens instead of forcing the page wider than the phone.
    assert ".water-row{grid-template-columns:minmax(0,1fr) auto;gap:4px 10px}" in DASHBOARD_HTML
    assert ".water-row>.bar-track{grid-column:1/-1;grid-row:2}" in DASHBOARD_HTML
    assert ".option-controls{flex-direction:column;align-items:stretch}" in DASHBOARD_HTML
    # Tabs get their own row below 1420px, and a hint shows when more tabs are off-screen.
    assert "@media(max-width:1419px){.topbar-inner{display:grid;" in DASHBOARD_HTML
    assert "function fitTopbar()" in DASHBOARD_HTML
    assert 'inner.classList.toggle("nav-more-right", nav.scrollLeft < max - 4)' in DASHBOARD_HTML
    assert ".nav-more-right::after" in DASHBOARD_HTML
    assert 'aria-current="page"' in DASHBOARD_HTML
    # Phones let the page do the vertical scrolling and hold a copy of the column headings.
    assert ".table-scroll{max-height:none!important}" in DASHBOARD_HTML
    assert 'id="floatHead"' in DASHBOARD_HTML
    assert "function updateFloatHead()" in DASHBOARD_HTML


def test_web_dashboard_tables_keep_row_labels_and_show_sort_state():
    # Small tables fit their container; wide tables keep their columns and pin the row label.
    assert 'const fit = columns.length <= 4 ? "fit-table" : "";' in DASHBOARD_HTML
    assert ".compact-table table,.fit-table table{min-width:100%;table-layout:auto}" in DASHBOARD_HTML
    assert 'pin:["action","strike","expiry"]' in DASHBOARD_HTML
    assert "function layoutPinnedColumns()" in DASHBOARD_HTML
    assert "Math.random()" not in DASHBOARD_HTML
    assert 'aria-sort="${descending ? "descending" : "ascending"}"' in DASHBOARD_HTML
    assert 'class="sort-arrow"' in DASHBOARD_HTML
    assert "th button{all:unset;cursor:pointer;display:block;width:100%;" in DASHBOARD_HTML
    assert "function restoreViewState(state)" in DASHBOARD_HTML


def test_web_dashboard_controls_are_labelled_and_errors_stay_in_page():
    assert "alert(" not in DASHBOARD_HTML
    assert 'id="optionFetchError" role="alert"' in DASHBOARD_HTML
    assert 'id="targetSettingsError" role="alert"' in DASHBOARD_HTML
    assert 'aria-label="Filter open option shorts by ticker, strike or expiry"' in DASHBOARD_HTML
    assert 'const dots = control === "risk" ? {itm:"dot-bad", near:"dot-warn", clear:"dot-blue"} : {};' in DASHBOARD_HTML
    assert 'aria-pressed="${o === selected}"' in DASHBOARD_HTML
    assert 'class="chart-canvas" role="img" aria-label=' in DASHBOARD_HTML
    assert "input::placeholder{color:var(--muted);opacity:1}" in DASHBOARD_HTML
    assert "font-size:11px" not in DASHBOARD_HTML
    assert "font-size:11.5px" not in DASHBOARD_HTML


def test_login_page_keeps_a_side_margin_on_phones():
    from portfolio_backend.web_dashboard_templates import BASE_CSS

    assert "@media(max-width:560px){.login{margin:8vh 16px;padding:24px}" in BASE_CSS


def test_web_dashboard_uses_shared_chart_palette():
    assert "function returnBandColor(value, floor=targetFloor(), target=targetReturn())" in DASHBOARD_HTML
    assert "return v < floor ? theme.attention : v <= target ? theme.onTarget : theme.info;" in DASHBOARD_HTML
    assert "const bandColor = (value) => returnBandColor(value, floor, target);" in DASHBOARD_HTML
    assert "--color-on-target:#7ee092" in DASHBOARD_HTML
    assert 'backgroundColor:theme.counterfactual' in DASHBOARD_HTML
    assert "theme.series" not in DASHBOARD_HTML


def test_colour_means_news_not_sign():
    # Monthly P&L and options-cycle P&L bars take the month's return band.
    assert DASHBOARD_HTML.count("backgroundColor: barColors,") == 2
    assert "returnBandColor(displayMonthReturn(r))" in DASHBOARD_HTML
    assert "returnBandColor(ret)" in DASHBOARD_HTML
    # Put buckets are judged against the target delta range; calls only by profit or loss.
    assert "const PUT_TARGET_RISK = {min: 0.15, max: 0.25};" in DASHBOARD_HTML
    assert "strikeQualityChart(\"Call / Exit Quality\", callRows, qualityRange, null)" in DASHBOARD_HTML
    # Costs read as caution, hypotheticals and goals carry no news colour.
    assert '{key:"cap_drag",label:"Cap drag",format:fmtMoney,num:true,className:v=>(numeric(v)||0)>0?"warn-text":"neutral"}' in DASHBOARD_HTML
    assert '{key:"counterfactual_total_pnl",label:"Hold total",format:fmtMoney,num:true}' in DASHBOARD_HTML
    assert 'if (label === "Target P&L") tone = "neutral";' in DASHBOARD_HTML
    assert '{label:"Actual", value:summary.actual_total_pnl, color:theme.accent}' in DASHBOARD_HTML


def test_web_dashboard_has_assignment_quality_renderer():
    assert '["assignment_quality","Assignment Quality Lab"]' in DASHBOARD_HTML
    assert 'id="assignment_quality"' in DASHBOARD_HTML
    assert '"/api/assignment-quality"' in DASHBOARD_HTML
    assert "function renderAssignmentQuality()" in DASHBOARD_HTML
    assert "Actual less hold" in DASHBOARD_HTML
    assert "Redeployment assumption" in DASHBOARD_HTML
    assert "Wheel advantage" in DASHBOARD_HTML


def test_assignment_quality_payload_is_lazy_loaded(monkeypatch):
    monkeypatch.setattr(web_auth, '_is_authenticated', lambda request: True)
    monkeypatch.setattr(web_data, '_get_cached_dashboard_data', lambda **_: _fake_dashboard_data())
    monkeypatch.setattr(
        web_data,
        '_get_cached_assignment_quality_data',
        lambda **_: {"summary": {"lots": 2}, "by_ticker": []},
    )

    response = TestClient(web_dashboard.app).get("/api/assignment-quality")

    assert response.status_code == 200
    assert response.json()["summary"]["lots"] == 2


def test_assignment_quality_payload_reuses_persisted_derived_cache(monkeypatch):
    web_data._clear_dashboard_data_cache()
    source_payload = _fake_dashboard_data()
    source_payload["source_metadata"] = {"source_snapshot_id": "source-1", "pipeline_snapshot_id": "pipe-1"}
    calls = []

    monkeypatch.setattr(web_data, 'load_derived_payload', lambda _key: {"summary": {"lots": 3}})
    monkeypatch.setattr(web_data, 'save_derived_payload', lambda *_args, **_kwargs: calls.append("save"))
    monkeypatch.setattr(
        web_data,
        'build_web_assignment_quality_data',
        lambda **_: (_ for _ in ()).throw(AssertionError("should reuse persisted payload")),
    )

    data = web_data._get_cached_assignment_quality_data(source_payload=source_payload)

    assert data["summary"]["lots"] == 3
    assert calls == []
    web_data._clear_dashboard_data_cache()


def test_web_dashboard_does_not_add_extra_benchmark_baseline_label():
    assert "Start (${fullLabels[0]})" not in DASHBOARD_HTML


def test_web_dashboard_uses_standard_monthly_projection_terms():
    assert "Roll-adjusted premium" not in DASHBOARD_HTML
    assert "Incremental premium" not in DASHBOARD_HTML
    assert "ITM put gap" not in DASHBOARD_HTML
    assert "Open option net" not in DASHBOARD_HTML
    assert "Target-view P&L" not in DASHBOARD_HTML
    assert "Projected cycle P&L" in DASHBOARD_HTML
    assert "ITM call stock P&L" in DASHBOARD_HTML
    assert "ITM put assignment P&L" in DASHBOARD_HTML


def test_web_dashboard_does_not_recalculate_backend_financial_values():
    assert "function targetCapital" not in DASHBOARD_HTML
    assert "function openShortProjectedPnl" not in DASHBOARD_HTML
    assert "function activeCycleMonthlyRow" not in DASHBOARD_HTML
    assert "function maxDrawdownFromReturns" not in DASHBOARD_HTML
    assert "function growthFromReturns" not in DASHBOARD_HTML
    assert "row.projected_month_pnl ?? row.total_realized_pnl" not in DASHBOARD_HTML
    assert "row.projected_return_roac ??" not in DASHBOARD_HTML


def test_web_dashboard_monthly_table_uses_projected_roac_band_colors():
    monthly_start = DASHBOARD_HTML.index('dataTable("monthly-table"')
    monthly_end = DASHBOARD_HTML.index('dataTable("future-months"', monthly_start)
    monthly_table_js = DASHBOARD_HTML[monthly_start:monthly_end]

    assert 'label:"Remaining"' not in monthly_table_js
    assert 'label:"Target status"' not in monthly_table_js
    assert 'label:"Projected RoAC"' in monthly_table_js
    assert "bandTone(v, targetFloor(), targetReturn())" in monthly_table_js


def test_web_dashboard_passes_target_return_from_query(monkeypatch):
    monkeypatch.setenv("WEB_DASHBOARD_AUTH", "0")
    monkeypatch.setattr(
        web_dashboard,
        "load_monthly_target_band",
        lambda: {"target_floor": 0.01, "target_return": 0.015, "source": "test"},
    )
    client = TestClient(web_dashboard.app)

    response = client.get("/?target_return_pct=2.25")

    assert response.status_code == 200
    assert _embedded_dashboard_data(response.text)["web"]["target_return"] == 0.0225
    assert "set-cookie" not in response.headers


def test_web_dashboard_reads_target_band_from_settings(monkeypatch):
    monkeypatch.setenv("WEB_DASHBOARD_AUTH", "0")
    monkeypatch.setattr(
        web_dashboard,
        "load_monthly_target_band",
        lambda: {"target_floor": 0.015, "target_return": 0.02, "source": "test"},
    )
    client = TestClient(web_dashboard.app)

    response = client.get("/")

    assert response.status_code == 200
    embedded = _embedded_dashboard_data(response.text)
    assert embedded["web"]["target_floor"] == 0.015
    assert embedded["web"]["target_return"] == 0.02


def test_web_dashboard_updates_shared_target_band(monkeypatch):
    monkeypatch.setenv("WEB_DASHBOARD_AUTH", "0")
    saved = {}

    def fake_save(**kwargs):
        saved.update(kwargs)
        return {
            "target_floor": kwargs["target_floor"],
            "target_return": kwargs["target_return"],
            "source": kwargs["source"],
        }

    monkeypatch.setattr(web_dashboard, "save_monthly_target_band", fake_save)
    client = TestClient(web_dashboard.app)

    response = client.post(
        "/api/settings/monthly-target-band",
        json={"target_floor": 0.015, "target_return": 0.02},
    )

    assert response.status_code == 200
    assert response.json()["target_floor"] == 0.015
    assert response.json()["target_return"] == 0.02
    assert saved["source"] == "web"


def test_web_dashboard_api_builds_payload_and_reuses_short_cache(monkeypatch):
    monkeypatch.setenv("WEB_DASHBOARD_AUTH", "0")
    monkeypatch.setenv("WEB_DASHBOARD_DATA_CACHE_SECONDS", "300")
    web_data._clear_dashboard_data_cache()
    calls = []

    def fake_build(**kwargs):
        calls.append(kwargs)
        payload = _fake_dashboard_data()
        payload["web"]["target_return"] = kwargs["target_return"]
        payload["web"]["target_floor"] = kwargs["target_floor"]
        return payload

    monkeypatch.setattr(
        web_dashboard,
        "load_monthly_target_band",
        lambda: {"target_floor": 0.01, "target_return": 0.015, "source": "test"},
    )
    monkeypatch.setattr(web_data, '_build_dashboard_data', fake_build)
    monkeypatch.setattr(web_data, '_build_decision_lab_payload', lambda payload, force_refresh=False: _fake_decision_lab_data())
    client = TestClient(web_dashboard.app)

    first = client.get("/api/dashboard?target_return_pct=2.25")
    second = client.get("/api/dashboard?target_return_pct=2.25")

    assert first.status_code == 200
    assert second.status_code == 200
    assert first.json()["web"]["target_return"] == 0.0225
    assert first.json()["decision_lab"] == {"deferred": True}
    assert calls == [
        {
            "as_of": None,
            "include_unrealized": True,
            "target_return": 0.0225,
            "target_floor": 0.01,
            "timing_recorder": calls[0]["timing_recorder"],
        }
    ]
    web_data._clear_dashboard_data_cache()


def test_web_dashboard_refresh_accepts_decision_lab_section(monkeypatch):
    monkeypatch.setenv("WEB_DASHBOARD_AUTH", "0")
    monkeypatch.setattr(web_data, '_get_context', lambda **_: (object(), 123))
    monkeypatch.setattr(web_dashboard, "build_mobile_refresh_payload", lambda *_, **__: {})
    client = TestClient(web_dashboard.app, follow_redirects=False)

    response = client.post("/refresh?section=decision_lab&target_return=0.02")

    assert response.status_code == 303
    assert "section=decision_lab" in response.headers["location"]


def test_web_dashboard_api_requires_auth(monkeypatch):
    monkeypatch.setenv("WEB_DASHBOARD_AUTH", "1")
    monkeypatch.setenv("WEB_DASHBOARD_PASSWORD", "secret")
    client = TestClient(web_dashboard.app)

    response = client.get("/api/dashboard")

    assert response.status_code == 401
    assert response.json() == {"error": "unauthorized"}
    assert response.headers["cache-control"] == "no-store, no-cache, must-revalidate, max-age=0"


def test_decision_lab_renders_shell_when_auth_disabled(monkeypatch):
    monkeypatch.setenv("WEB_DASHBOARD_AUTH", "0")
    client = TestClient(web_dashboard.app)

    response = client.get("/decision-lab")

    assert response.status_code == 200
    assert "Decision Dashboard Lab" in response.text
    assert "/api/decision-lab" in response.text
    assert "Current dashboard" in response.text
    assert "Only ticker-level situations" not in response.text
    assert "not a trading recommendation" not in response.text
    assert "Probability coverage" not in response.text
    assert "Fetch option data" in response.text


def test_decision_lab_api_builds_real_data_model(monkeypatch):
    monkeypatch.setenv("WEB_DASHBOARD_AUTH", "0")
    monkeypatch.setattr(web_data, 'load_derived_payload', lambda _key: None)
    monkeypatch.setattr(web_data, 'save_derived_payload', lambda *_args, **_kwargs: None)
    monkeypatch.setattr(
        web_dashboard,
        "_monthly_target_band_from_request",
        lambda _request: {"target_floor": 0.01, "target_return": 0.015, "source": "test"},
    )
    monkeypatch.setattr(web_data, '_get_cached_dashboard_data', lambda **_: _fake_dashboard_data())
    monkeypatch.setattr(
        web_data,
        '_load_probability_trade_matches',
        lambda: [
            {
                "matched": True,
                "profit_probability": 0.78,
                "assignment_risk_proxy": 0.22,
                "trade": {
                    "ticker": "AAA",
                    "put_call": "Put",
                    "trade_date": "2024-03-15",
                    "strike": 95,
                    "qty": 1,
                    "net_cash": 100,
                    "profit_probability": 0.78,
                    "assignment_risk_proxy": 0.22,
                },
            }
        ],
    )
    monkeypatch.setattr(web_data, '_load_historical_option_enrichments', lambda: [])
    monkeypatch.setattr(
        web_data,
        '_decision_option_loader',
        lambda force_refresh=False: (lambda _situations, _cycle, _candidates, _payload: {"status": {"source": "none"}, "contracts": []}),
    )
    client = TestClient(web_dashboard.app)

    response = client.get("/api/decision-lab")

    assert response.status_code == 200
    data = response.json()
    assert data["summary"]["probability_match_count"] == 1
    assert data["strike_quality"]["put_entry_quality"]["bucket_summary"]
    assert "ticker_scorecard" not in data
    assert "open_positions" not in data
    assert "performance_insights" not in data
    assert data["active_cycle"]["portfolio_put_exposure"] == 0


def test_decision_lab_payload_reuses_persisted_derived_cache(monkeypatch):
    web_data._clear_dashboard_data_cache()
    source_payload = _fake_dashboard_data()
    source_payload["source_metadata"] = {"source_snapshot_id": "source-2", "pipeline_snapshot_id": "pipe-2"}
    saved = []

    monkeypatch.setattr(web_data, 'load_derived_payload', lambda _key: {"summary": {"action_item_count": 7}})
    monkeypatch.setattr(web_data, 'save_derived_payload', lambda *_args, **_kwargs: saved.append(True))
    monkeypatch.setattr(
        web_data,
        '_build_decision_lab_payload',
        lambda *_args, **_kwargs: (_ for _ in ()).throw(AssertionError("should reuse persisted payload")),
    )

    data = web_data._get_cached_decision_lab_payload(source_payload)

    assert data["summary"]["action_item_count"] == 7
    assert saved == []
    web_data._clear_dashboard_data_cache()


def test_decision_lab_option_refresh_uses_force_loader(monkeypatch):
    monkeypatch.setenv("WEB_DASHBOARD_AUTH", "0")
    monkeypatch.setattr(web_data, 'load_derived_payload', lambda _key: None)
    monkeypatch.setattr(web_data, 'save_derived_payload', lambda *_args, **_kwargs: None)
    monkeypatch.setattr(
        web_dashboard,
        "_monthly_target_band_from_request",
        lambda _request: {"target_floor": 0.01, "target_return": 0.015, "source": "test"},
    )
    monkeypatch.setattr(web_data, '_get_cached_dashboard_data', lambda **_: _fake_dashboard_data())
    monkeypatch.setattr(web_data, '_load_probability_trade_matches', lambda: [])
    monkeypatch.setattr(web_data, '_load_historical_option_enrichments', lambda: [])
    calls = []

    def fake_loader(force_refresh=False):
        calls.append(force_refresh)
        return lambda _situations, _cycle, _candidates, _payload: {
            "status": {
                "provider": "cutemarkets",
                "source": "provider_refresh",
                "last_fetched_at": "2026-05-25T12:00:00+00:00",
                "contract_count": 0,
            },
            "contracts": [],
        }

    monkeypatch.setattr(web_data, '_decision_option_loader', fake_loader)
    client = TestClient(web_dashboard.app)

    response = client.post("/api/decision-lab/options/refresh")

    assert response.status_code == 200
    assert calls == [True]
    assert response.json()["option_market_data"]["status"]["source"] == "provider_refresh"


def test_web_dashboard_import_route_starts_job(monkeypatch):
    monkeypatch.setenv("WEB_DASHBOARD_AUTH", "0")
    calls = []

    class Started:
        status = "started"

    def fake_trigger():
        calls.append(True)
        return Started()

    monkeypatch.setattr(web_dashboard, "trigger_ibkr_import_job", fake_trigger)
    client = TestClient(web_dashboard.app, follow_redirects=False)

    response = client.post("/import?section=diagnostics")

    assert response.status_code == 303
    assert "section=diagnostics" in response.headers["location"]
    assert "import_start=started" in response.headers["location"]
    assert calls == [True]


def test_web_dashboard_login_accepts_dashboard_password(monkeypatch):
    monkeypatch.setenv("WEB_DASHBOARD_AUTH", "1")
    monkeypatch.setenv("WEB_DASHBOARD_PASSWORD", "secret")
    monkeypatch.setattr(
        web_dashboard,
        "_monthly_target_band_from_request",
        lambda _request: {"target_floor": 0.01, "target_return": 0.015, "source": "test"},
    )
    monkeypatch.setattr(web_data, '_build_dashboard_data', lambda **_: _fake_dashboard_data())
    client = TestClient(web_dashboard.app, base_url="https://testserver")

    response = client.post("/login", data={"password": "secret"}, follow_redirects=False)

    assert response.status_code == 303
    assert COOKIE_HEADER(response).startswith(f"{web_auth.COOKIE_NAME}=")

    dashboard_response = client.get("/")
    assert dashboard_response.status_code == 200
    assert "Dashboard" in dashboard_response.text


def test_web_dashboard_login_sets_long_lived_session(monkeypatch):
    monkeypatch.setenv("WEB_DASHBOARD_AUTH", "1")
    monkeypatch.setenv("WEB_DASHBOARD_PASSWORD", "secret")
    client = TestClient(web_dashboard.app, base_url="https://testserver")

    response = client.post("/login", data={"password": "secret"}, follow_redirects=False)

    cookie = COOKIE_HEADER(response)
    assert response.status_code == 303
    assert "Max-Age=7776000" in cookie


def test_web_dashboard_login_rejects_wrong_password(monkeypatch):
    monkeypatch.setenv("WEB_DASHBOARD_AUTH", "1")
    monkeypatch.setenv("WEB_DASHBOARD_PASSWORD", "secret")
    client = TestClient(web_dashboard.app, base_url="https://testserver")

    response = client.post("/login", data={"password": "wrong"})

    assert response.status_code == 401
    assert "Invalid dashboard password." in response.text


def test_web_dashboard_login_page_renders_google_sign_in_when_configured(monkeypatch):
    monkeypatch.setenv("WEB_DASHBOARD_AUTH", "1")
    monkeypatch.delenv("WEB_DASHBOARD_PASSWORD", raising=False)
    monkeypatch.setenv("WEB_DASHBOARD_COOKIE_SECRET", "cookie-secret-long-enough-for-validation")
    monkeypatch.setenv("WEB_GOOGLE_CLIENT_ID", "client-id.apps.googleusercontent.com")
    monkeypatch.setenv("WEB_AUTH_ALLOWED_EMAILS", "user@example.com")
    client = TestClient(web_dashboard.app, base_url="https://testserver")

    response = client.get("/login")

    assert response.status_code == 200
    assert 'href="/auth/google/start"' in response.text
    assert "Sign in with Google" in response.text
    assert "Use dashboard password instead" not in response.text
    assert "Dashboard password" not in response.text


def test_web_dashboard_login_page_can_show_password_fallback(monkeypatch):
    monkeypatch.setenv("WEB_DASHBOARD_AUTH", "1")
    monkeypatch.setenv("WEB_DASHBOARD_PASSWORD", "secret")
    monkeypatch.setenv("WEB_GOOGLE_CLIENT_ID", "client-id.apps.googleusercontent.com")
    monkeypatch.setenv("WEB_AUTH_ALLOWED_EMAILS", "user@example.com")
    monkeypatch.setenv("WEB_PASSWORD_FALLBACK_VISIBLE", "1")
    client = TestClient(web_dashboard.app, base_url="https://testserver")

    response = client.get("/login")

    assert response.status_code == 200
    assert "Use dashboard password instead" in response.text
    assert "Dashboard password" in response.text


def test_web_dashboard_google_start_uses_public_https_redirect(monkeypatch):
    monkeypatch.setenv("WEB_DASHBOARD_AUTH", "1")
    monkeypatch.setenv("WEB_GOOGLE_CLIENT_ID", "client-id.apps.googleusercontent.com")
    monkeypatch.setenv("WEB_AUTH_ALLOWED_EMAILS", "user@example.com")
    monkeypatch.setenv("WEB_DASHBOARD_PASSWORD", "secret")
    client = TestClient(web_dashboard.app, base_url="http://options-roi-web.example.run.app")

    response = client.get("/auth/google/start", follow_redirects=False)

    assert response.status_code == 303
    assert "redirect_uri=https%3A%2F%2Foptions-roi-web.example.run.app%2Fauth%2Fgoogle" in response.headers[
        "location"
    ]


def test_web_dashboard_login_page_requires_google_allowlist(monkeypatch):
    monkeypatch.setenv("WEB_DASHBOARD_AUTH", "1")
    monkeypatch.delenv("WEB_DASHBOARD_PASSWORD", raising=False)
    monkeypatch.setenv("WEB_DASHBOARD_COOKIE_SECRET", "cookie-secret-long-enough-for-validation")
    monkeypatch.setenv("WEB_GOOGLE_CLIENT_ID", "client-id.apps.googleusercontent.com")
    monkeypatch.delenv("WEB_AUTH_ALLOWED_EMAILS", raising=False)
    client = TestClient(web_dashboard.app, base_url="https://testserver")

    response = client.get("/login")

    assert response.status_code == 503
    assert "Dashboard is not configured" in response.text


def test_web_dashboard_google_login_accepts_allowed_verified_email(monkeypatch):
    monkeypatch.setenv("WEB_DASHBOARD_AUTH", "1")
    monkeypatch.setenv("WEB_GOOGLE_CLIENT_ID", "client-id.apps.googleusercontent.com")
    monkeypatch.setenv("WEB_AUTH_ALLOWED_EMAILS", "user@example.com")
    monkeypatch.setenv("WEB_DASHBOARD_PASSWORD", "secret")
    monkeypatch.setattr(
        web_auth,
        '_verify_google_credential',
        lambda credential: {"email": "user@example.com"} if credential == "good" else {},
    )
    client = TestClient(web_dashboard.app, base_url="https://testserver")

    response = client.post("/auth/google", data={"credential": "good"}, follow_redirects=False)

    assert response.status_code == 303
    assert COOKIE_HEADER(response).startswith(f"{web_auth.COOKIE_NAME}=")


def test_web_dashboard_google_login_rejects_disallowed_email(monkeypatch):
    monkeypatch.setenv("WEB_DASHBOARD_AUTH", "1")
    monkeypatch.setenv("WEB_GOOGLE_CLIENT_ID", "client-id.apps.googleusercontent.com")
    monkeypatch.setenv("WEB_AUTH_ALLOWED_EMAILS", "user@example.com")
    monkeypatch.setenv("WEB_DASHBOARD_PASSWORD", "secret")

    def reject(_credential):
        raise PermissionError("This Google account is not allowed for this dashboard.")

    monkeypatch.setattr(web_auth, '_verify_google_credential', reject)
    client = TestClient(web_dashboard.app, base_url="https://testserver")

    response = client.post("/auth/google", data={"credential": "good"})

    assert response.status_code == 403
    assert "This Google account is not allowed for this dashboard." in response.text


def COOKIE_HEADER(response) -> str:
    return response.headers.get("set-cookie", "")
