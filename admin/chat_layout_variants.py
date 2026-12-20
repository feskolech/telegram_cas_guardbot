import html


VARIANT_SAMPLE_CHATS = [
    {
        "title": "Crypto Raiders RU",
        "chat_id": -1002244546440,
        "mode": "quickban",
        "silent": False,
        "policy": "every 2m | watch 24h | max 200",
        "state": "hot",
        "stats": "24h: total 53 | quickban 31 | lols 22 | cas 5 | export 4",
        "summary": "High-traffic discussion linked to a public channel. Comments arrive without formal joins.",
    },
    {
        "title": "TON Builders Chat",
        "chat_id": -1001355163147,
        "mode": "notify",
        "silent": True,
        "policy": "every 15m | watch 72h | max all",
        "state": "warm",
        "stats": "24h: total 14 | notify 9 | lols 6 | cas 2 | export 1",
        "summary": "Medium activity group with soft moderation. Fewer attacks, but still worth rechecking new commenters.",
    },
    {
        "title": "Dev DAO Lounge",
        "chat_id": -1001877000111,
        "mode": "quickban",
        "silent": False,
        "policy": "off",
        "state": "quiet",
        "stats": "24h: total 2 | quickban 1 | lols 1 | cas 0 | export 0",
        "summary": "Smaller operator room. Almost no spam, mostly useful as a calm baseline preview card.",
    },
]


def _esc(value: object) -> str:
    return html.escape(str(value), quote=True)


def _chip(text: str, kind: str = "") -> str:
    css = f"chip {kind}".strip()
    return f"<span class='{css}'>{_esc(text)}</span>"


def _sample_card(chat: dict, compact: bool = False) -> str:
    return (
        "<article class='sample-card'>"
        f"<div class='sample-head'><div><div class='sample-title'>{_esc(chat['title'])}</div><div class='sample-id'>{_esc(chat['chat_id'])}</div></div>{_chip(chat['state'], chat['state'])}</div>"
        f"<div class='sample-meta'>{_chip('mode ' + chat['mode'])}{_chip('silent ' + ('on' if chat['silent'] else 'off'))}{_chip(chat['policy'])}</div>"
        f"<div class='sample-summary'>{_esc(chat['summary'])}</div>"
        f"<div class='sample-stats{' compact' if compact else ''}'>{_esc(chat['stats'])}</div>"
        "</article>"
    )


def _section(title: str, subtitle: str, body: str, variant_class: str) -> str:
    return (
        f"<section class='variant {variant_class}'>"
        f"<div class='variant-head'><div><h2>{_esc(title)}</h2><p>{_esc(subtitle)}</p></div><button type='button'>Pick this direction</button></div>"
        f"{body}"
        "</section>"
    )


def _ops_cards() -> str:
    body = "<div class='ops-grid'>" + "".join(_sample_card(chat) for chat in VARIANT_SAMPLE_CHATS) + "</div>"
    return _section("1. Ops Cards", "Balanced cards with settings and stats kept together.", body, "ops-cards")


def _compact_control_table() -> str:
    rows = []
    for chat in VARIANT_SAMPLE_CHATS:
        rows.append(
            "<tr>"
            f"<td><div class='row-title'>{_esc(chat['title'])}</div><div class='row-sub'>{_esc(chat['chat_id'])}</div></td>"
            f"<td>{_esc(chat['mode'])}</td>"
            f"<td>{'on' if chat['silent'] else 'off'}</td>"
            f"<td>{_esc(chat['policy'].split('|')[0].replace('every ', ''))}</td>"
            f"<td>{_esc(chat['policy'].split('|')[1].replace('watch ', '').strip() if '|' in chat['policy'] else '-')}</td>"
            f"<td>{_esc(chat['policy'].split('|')[2].replace('max ', '').strip() if chat['policy'].count('|') > 1 else '-')}</td>"
            "<td><button type='button'>Save</button></td>"
            "</tr>"
        )
    body = (
        "<div class='table-shell'><table class='compact-table'><thead><tr><th>Chat</th><th>Mode</th><th>Silent</th><th>Every</th><th>Watch</th><th>Max</th><th></th></tr></thead><tbody>"
        + "".join(rows)
        + "</tbody></table></div>"
    )
    return _section("2. Compact Control Table", "Best when many chats need fast bulk edits.", body, "compact-table-variant")


def _master_detail() -> str:
    items = []
    for idx, chat in enumerate(VARIANT_SAMPLE_CHATS):
        items.append(
            f"<button class='master-item{' active' if idx == 0 else ''}' type='button'><span>{_esc(chat['title'])}</span><small>{_esc(chat['chat_id'])}</small></button>"
        )
    selected = VARIANT_SAMPLE_CHATS[0]
    body = (
        "<div class='master-detail-layout'>"
        f"<div class='master-list'>{''.join(items)}</div>"
        "<div class='detail-panel'>"
        f"<div class='detail-hero'><div><h3>{_esc(selected['title'])}</h3><p>{_esc(selected['summary'])}</p></div>{_chip(selected['state'], selected['state'])}</div>"
        f"<div class='detail-policy'>{_chip('Mode ' + selected['mode'])}{_chip('Silent ' + ('on' if selected['silent'] else 'off'))}{_chip(selected['policy'])}</div>"
        f"<div class='detail-stats'>{_esc(selected['stats'])}</div>"
        "</div></div>"
    )
    return _section("3. Master Detail", "List on the left, focused editor on the right.", body, "master-detail")


def _accordion() -> str:
    items = []
    for idx, chat in enumerate(VARIANT_SAMPLE_CHATS):
        items.append(
            "<div class='accordion-item'>"
            f"<div class='accordion-top{' active' if idx == 0 else ''}'><div><strong>{_esc(chat['title'])}</strong><small>{_esc(chat['chat_id'])}</small></div>{_chip(chat['policy'])}</div>"
            f"<div class='accordion-body{' open' if idx == 0 else ''}'>{_sample_card(chat, compact=True)}</div>"
            "</div>"
        )
    body = "<div class='accordion-list'>" + "".join(items) + "</div>"
    return _section("4. Accordion", "Clean collapsed list with details only when needed.", body, "accordion-variant")


def _kanban() -> str:
    columns = {
        "Default": [VARIANT_SAMPLE_CHATS[1]],
        "Aggressive": [VARIANT_SAMPLE_CHATS[0]],
        "Disabled": [VARIANT_SAMPLE_CHATS[2]],
    }
    body_cols = []
    for title, chats in columns.items():
        body_cols.append(
            "<div class='kanban-col'>"
            f"<div class='kanban-head'>{_esc(title)}</div>"
            + "".join(_sample_card(chat, compact=True) for chat in chats)
            + "</div>"
        )
    body = "<div class='kanban-board'>" + "".join(body_cols) + "</div>"
    return _section("5. Kanban by Policy", "Great if operators think in groups of policy presets.", body, "kanban-variant")


def _monitoring_grid() -> str:
    cards = []
    for chat in VARIANT_SAMPLE_CHATS:
        cards.append(
            "<article class='monitor-card'>"
            f"<div class='monitor-state'>{_chip(chat['state'], chat['state'])}</div>"
            f"<h3>{_esc(chat['title'])}</h3>"
            f"<p>{_esc(chat['summary'])}</p>"
            f"<div class='monitor-kpi'><span>next run</span><strong>{_esc('02m' if chat['state'] == 'hot' else '15m')}</strong></div>"
            f"<div class='monitor-kpi'><span>watch list</span><strong>{_esc('183' if chat['state'] == 'hot' else '41')}</strong></div>"
            f"<div class='monitor-kpi'><span>policy</span><strong>{_esc(chat['policy'])}</strong></div>"
            "</article>"
        )
    body = "<div class='monitor-grid'>" + "".join(cards) + "</div>"
    return _section("6. Monitoring Grid", "State-first layout with edits moved out of the way.", body, "monitor-variant")


def _chat_health() -> str:
    body = "<div class='health-list'>"
    for chat in VARIANT_SAMPLE_CHATS:
        body += (
            "<div class='health-row'>"
            f"<div class='health-main'><strong>{_esc(chat['title'])}</strong><p>{_esc(chat['summary'])}</p></div>"
            f"<div class='health-score {chat['state']}'>{_esc(chat['state']).upper()}</div>"
            f"<div class='health-reco'>{_esc('Recommend aggressive' if chat['state'] == 'hot' else 'Keep default')}</div>"
            "</div>"
        )
    body += "</div>"
    return _section("7. Chat Health Dashboard", "Reads like an incident board: where is it hot right now?", body, "health-variant")


def _preset_first() -> str:
    body = "<div class='preset-grid'>"
    for chat in VARIANT_SAMPLE_CHATS:
        body += (
            "<article class='preset-card'>"
            f"<h3>{_esc(chat['title'])}</h3>"
            f"<p>{_esc(chat['summary'])}</p>"
            "<div class='preset-row'><button>Default</button><button class='accent'>Aggressive</button><button>Off</button><button>Custom</button></div>"
            f"<div class='preset-foot'>{_esc(chat['policy'])}</div>"
            "</article>"
        )
    body += "</div>"
    return _section("8. Preset First", "Best UX if the team mostly flips between a few known modes.", body, "preset-variant")


def _split_metrics_settings() -> str:
    left = "<div class='split-metrics'>" + "".join(_sample_card(chat, compact=True) for chat in VARIANT_SAMPLE_CHATS) + "</div>"
    right = (
        "<div class='split-settings'>"
        "<h3>Selected chat settings</h3>"
        "<div class='settings-grid demo'>"
        "<label class='field'><span>Every</span><input class='settings-input' value='2'></label>"
        "<label class='field'><span>Watch</span><input class='settings-input' value='24'></label>"
        "<label class='field'><span>Max/run</span><input class='settings-input' value='200'></label>"
        "</div>"
        "<button type='button'>Save policy</button>"
        "</div>"
    )
    body = "<div class='split-layout'>" + left + right + "</div>"
    return _section("9. Split Metrics / Settings", "Nice middle ground if monitoring and editing both matter.", body, "split-variant")


def _feed_style() -> str:
    posts = []
    for chat in VARIANT_SAMPLE_CHATS:
        posts.append(
            "<article class='feed-post'>"
            f"<div class='feed-head'><div><h3>{_esc(chat['title'])}</h3><p>{_esc(chat['chat_id'])}</p></div>{_chip(chat['state'], chat['state'])}</div>"
            f"<div class='feed-policy'>{_esc(chat['policy'])}</div>"
            f"<div class='feed-actions'>{_esc(chat['stats'])}</div>"
            "<div class='feed-controls'><button>Default</button><button>Aggressive</button><button>Custom</button></div>"
            "</article>"
        )
    body = "<div class='feed-list'>" + "".join(posts) + "</div>"
    return _section("10. Feed Style Admin", "Feels less corporate and more like a live operational stream.", body, "feed-variant")


def render_chat_layout_variants_html() -> str:
    sections = [
        _ops_cards(),
        _compact_control_table(),
        _master_detail(),
        _accordion(),
        _kanban(),
        _monitoring_grid(),
        _chat_health(),
        _preset_first(),
        _split_metrics_settings(),
        _feed_style(),
    ]
    return f"""
<!DOCTYPE html>
<html lang="en">
<head>
  <meta charset="utf-8">
  <meta name="viewport" content="width=device-width, initial-scale=1">
  <title>Chats Layout Variants</title>
  <style>
    :root {{
      --bg: #09111a;
      --card: #121b25;
      --panel: #0e1620;
      --muted: #91a3b6;
      --text: #e6edf5;
      --border: #223347;
      --accent: #58d2c3;
      --warm: #f0b65a;
      --hot: #ff7d66;
      --quiet: #6fa6ff;
    }}
    * {{ box-sizing: border-box; }}
    body {{
      margin: 0;
      font-family: Inter, system-ui, sans-serif;
      color: var(--text);
      background:
        radial-gradient(1200px 800px at 0% -10%, rgba(88,210,195,0.14), transparent 60%),
        radial-gradient(900px 600px at 100% 0%, rgba(111,166,255,0.12), transparent 55%),
        var(--bg);
    }}
    .page {{ max-width: 1460px; margin: 0 auto; padding: 32px 24px 48px; }}
    .intro {{ margin-bottom: 24px; }}
    .intro h1 {{ margin: 0 0 8px; font-size: 34px; }}
    .intro p {{ margin: 0; color: var(--muted); max-width: 820px; line-height: 1.6; }}
    .variant {{ border: 1px solid var(--border); border-radius: 22px; padding: 22px; background: rgba(18,27,37,0.86); margin-bottom: 22px; }}
    .variant-head {{ display: flex; justify-content: space-between; gap: 16px; align-items: start; margin-bottom: 18px; }}
    .variant-head h2 {{ margin: 0 0 6px; font-size: 24px; }}
    .variant-head p {{ margin: 0; color: var(--muted); max-width: 760px; line-height: 1.5; }}
    button {{ background: transparent; color: var(--text); border: 1px solid var(--border); border-radius: 12px; padding: 10px 14px; cursor: pointer; font: inherit; }}
    button:hover {{ border-color: var(--accent); }}
    .chip {{ display: inline-flex; align-items: center; border: 1px solid var(--border); border-radius: 999px; padding: 5px 9px; font-size: 12px; color: var(--muted); }}
    .chip.hot {{ color: var(--hot); border-color: rgba(255,125,102,0.45); }}
    .chip.warm {{ color: var(--warm); border-color: rgba(240,182,90,0.45); }}
    .chip.quiet {{ color: var(--quiet); border-color: rgba(111,166,255,0.45); }}
    .sample-card, .monitor-card, .preset-card, .feed-post, .kanban-col, .split-settings, .detail-panel, .master-list, .health-row {{ border: 1px solid var(--border); border-radius: 18px; background: var(--panel); }}
    .sample-card {{ padding: 16px; }}
    .sample-head {{ display: flex; justify-content: space-between; gap: 10px; align-items: start; margin-bottom: 10px; }}
    .sample-title {{ font-size: 17px; font-weight: 700; line-height: 1.25; }}
    .sample-id {{ color: var(--muted); font-size: 12px; margin-top: 4px; }}
    .sample-meta {{ display: flex; gap: 8px; flex-wrap: wrap; margin-bottom: 10px; }}
    .sample-summary {{ color: var(--muted); font-size: 13px; line-height: 1.55; margin-bottom: 10px; }}
    .sample-stats {{ font-size: 13px; line-height: 1.5; border-top: 1px solid var(--border); padding-top: 10px; }}
    .sample-stats.compact {{ font-size: 12px; }}
    .ops-grid, .monitor-grid, .preset-grid {{ display: grid; grid-template-columns: repeat(3, minmax(0, 1fr)); gap: 14px; }}
    .table-shell {{ border: 1px solid var(--border); border-radius: 18px; overflow: hidden; background: var(--panel); }}
    .compact-table {{ width: 100%; border-collapse: collapse; }}
    .compact-table th, .compact-table td {{ padding: 12px 14px; border-bottom: 1px solid var(--border); text-align: left; }}
    .compact-table th {{ color: var(--muted); font-size: 12px; text-transform: uppercase; letter-spacing: 0.08em; }}
    .row-title {{ font-weight: 700; }}
    .row-sub {{ color: var(--muted); font-size: 12px; margin-top: 4px; }}
    .master-detail-layout {{ display: grid; grid-template-columns: 320px 1fr; gap: 14px; }}
    .master-list {{ padding: 10px; display: grid; gap: 10px; }}
    .master-item {{ display: grid; gap: 4px; text-align: left; padding: 14px; width: 100%; background: transparent; }}
    .master-item.active {{ border-color: var(--accent); background: rgba(88,210,195,0.08); }}
    .master-item small {{ color: var(--muted); }}
    .detail-panel {{ padding: 18px; }}
    .detail-hero {{ display: flex; justify-content: space-between; gap: 10px; margin-bottom: 12px; }}
    .detail-hero h3 {{ margin: 0 0 6px; font-size: 22px; }}
    .detail-hero p {{ margin: 0; color: var(--muted); max-width: 640px; line-height: 1.55; }}
    .detail-policy {{ display: flex; gap: 8px; flex-wrap: wrap; margin-bottom: 12px; }}
    .detail-stats {{ padding: 14px; border: 1px solid var(--border); border-radius: 14px; }}
    .accordion-list {{ display: grid; gap: 10px; }}
    .accordion-item {{ border: 1px solid var(--border); border-radius: 18px; overflow: hidden; background: var(--panel); }}
    .accordion-top {{ display: flex; justify-content: space-between; align-items: center; gap: 12px; padding: 14px 16px; }}
    .accordion-top.active {{ border-bottom: 1px solid var(--border); }}
    .accordion-top small {{ display: block; margin-top: 4px; color: var(--muted); }}
    .accordion-body {{ display: none; padding: 14px; }}
    .accordion-body.open {{ display: block; }}
    .kanban-board {{ display: grid; grid-template-columns: repeat(3, minmax(0, 1fr)); gap: 14px; }}
    .kanban-col {{ padding: 12px; display: grid; gap: 10px; }}
    .kanban-head {{ font-weight: 700; padding: 4px 2px 8px; }}
    .monitor-card {{ padding: 18px; display: grid; gap: 10px; }}
    .monitor-card h3 {{ margin: 0; font-size: 18px; }}
    .monitor-card p {{ margin: 0; color: var(--muted); line-height: 1.55; }}
    .monitor-kpi {{ display: flex; justify-content: space-between; gap: 12px; border-top: 1px solid var(--border); padding-top: 10px; }}
    .monitor-kpi span {{ color: var(--muted); font-size: 12px; text-transform: uppercase; letter-spacing: 0.08em; }}
    .health-list {{ display: grid; gap: 10px; }}
    .health-row {{ padding: 16px; display: grid; grid-template-columns: minmax(0, 1.3fr) 120px minmax(0, 0.7fr); gap: 14px; align-items: center; }}
    .health-main strong {{ display: block; font-size: 17px; margin-bottom: 4px; }}
    .health-main p {{ margin: 0; color: var(--muted); line-height: 1.5; }}
    .health-score {{ text-align: center; font-weight: 700; border-radius: 12px; padding: 12px 8px; border: 1px solid var(--border); }}
    .health-score.hot {{ color: var(--hot); border-color: rgba(255,125,102,0.45); }}
    .health-score.warm {{ color: var(--warm); border-color: rgba(240,182,90,0.45); }}
    .health-score.quiet {{ color: var(--quiet); border-color: rgba(111,166,255,0.45); }}
    .health-reco {{ color: var(--muted); line-height: 1.5; }}
    .preset-card {{ padding: 18px; }}
    .preset-card h3 {{ margin: 0 0 8px; }}
    .preset-card p {{ margin: 0 0 12px; color: var(--muted); line-height: 1.55; }}
    .preset-row {{ display: flex; flex-wrap: wrap; gap: 8px; margin-bottom: 12px; }}
    .preset-row .accent {{ border-color: var(--accent); background: rgba(88,210,195,0.08); }}
    .preset-foot {{ color: var(--muted); font-size: 13px; }}
    .split-layout {{ display: grid; grid-template-columns: 1.1fr 0.9fr; gap: 14px; }}
    .split-metrics {{ display: grid; gap: 10px; }}
    .split-settings {{ padding: 18px; }}
    .split-settings h3 {{ margin: 0 0 12px; }}
    .settings-grid.demo {{ display: grid; grid-template-columns: repeat(3, minmax(0, 1fr)); gap: 10px; margin-bottom: 12px; }}
    .field {{ display: grid; gap: 6px; color: var(--muted); font-size: 12px; }}
    .settings-input {{ width: 100%; padding: 10px 12px; border-radius: 12px; border: 1px solid var(--border); background: rgba(255,255,255,0.02); color: var(--text); font: inherit; }}
    .feed-list {{ display: grid; gap: 12px; }}
    .feed-post {{ padding: 18px; }}
    .feed-head {{ display: flex; justify-content: space-between; gap: 12px; align-items: start; margin-bottom: 10px; }}
    .feed-head h3 {{ margin: 0 0 4px; }}
    .feed-head p {{ margin: 0; color: var(--muted); font-size: 12px; }}
    .feed-policy {{ margin-bottom: 10px; color: var(--muted); }}
    .feed-actions {{ border-top: 1px solid var(--border); border-bottom: 1px solid var(--border); padding: 10px 0; margin-bottom: 10px; }}
    .feed-controls {{ display: flex; gap: 8px; flex-wrap: wrap; }}
    @media (max-width: 1100px) {{
      .ops-grid, .monitor-grid, .preset-grid, .kanban-board {{ grid-template-columns: 1fr; }}
      .master-detail-layout, .split-layout {{ grid-template-columns: 1fr; }}
      .health-row {{ grid-template-columns: 1fr; }}
      .settings-grid.demo {{ grid-template-columns: 1fr; }}
    }}
    @media (max-width: 700px) {{
      .page {{ padding: 20px 14px 36px; }}
      .variant {{ padding: 16px; }}
      .variant-head {{ flex-direction: column; }}
      .sample-head, .detail-hero, .feed-head {{ flex-direction: column; }}
    }}
  </style>
</head>
<body>
  <main class="page">
    <div class="intro">
      <h1>Chats Block Variations</h1>
      <p>Ten different directions for the admin chat-management area. These are intentionally varied in information density and interaction style so you can choose the one that matches how you actually operate the bot.</p>
    </div>
    {''.join(sections)}
  </main>
</body>
</html>
"""
