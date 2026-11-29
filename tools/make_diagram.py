
import html
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent

COL = {  
    "source":  ("#DAE8FC", "#6C8EBF"),
    "cdc":     ("#FFE6CC", "#D79B00"),
    "process": ("#D5E8D4", "#82B366"),
    "lake":    ("#E1D5E7", "#9673A6"),
    "serve":   ("#FFF2CC", "#D6B656"),
    "quality": ("#F8CECC", "#B85450"),
    "user":    ("#EEEEEE", "#666666"),
}
LEGEND = [
    ("source", "Источник (OLTP)"), ("cdc", "Захват и транспорт изменений (CDC)"),
    ("process", "Обработка (микробатч)"), ("lake", "Lakehouse: хранение и каталог"),
    ("serve", "Обслуживание (SQL-движок)"), ("quality", "Контроль качества"), ("user", "Потребители"),
]


NODES = {
    "pg":     (40, 80, 200, 100, "source",  "PostgreSQL 16 (OLTP)\naccounts, orders\nwal_level=logical\nREPLICA IDENTITY FULL"),
    "deb":    (380, 80, 200, 100, "cdc",    "Debezium\n(Kafka Connect)\nплагин pgoutput\nслот репликации"),
    "kafka":  (720, 80, 200, 100, "cdc",    "Kafka (KRaft)\nтопики cdc.public.accounts\nи cdc.public.orders\nключ сообщения = PK"),
    "cons":   (1060, 60, 340, 140, "process", "Микробатч-потребитель\nPython; в проде — Spark Structured\nStreaming (foreachBatch)\nдедуп по LSN, event-time, карантин"),
    "bronze": (70, 360, 260, 110, "lake",   "Bronze: cdc_events\nсырые конверты Debezium,\nappend-only"),
    "silver": (420, 360, 320, 110, "lake",  "Silver: dim_account_scd2,\ndim_order_scd2 (SCD Type 2)\nvalid_from / valid_to /\nis_current / is_deleted"),
    "gold":   (830, 360, 240, 110, "lake",  "Gold: представления\nтекущее состояние (Type 1)\nи «на дату»"),
    "quar":   (1130, 360, 240, 110, "lake", "Quarantine\nпоздние события\n(event_time < valid_from)"),
    "minio":  (70, 560, 260, 90, "lake",    "MinIO (S3)\nфайлы Parquet + zstd"),
    "ice":    (420, 560, 320, 90, "lake",   "Iceberg REST Catalog\nметаданные, снимки (snapshots)"),
    "trino":  (420, 780, 320, 100, "serve", "Trino\nSQL-движок: SELECT\nи MERGE по Iceberg"),
    "users":  (1100, 780, 300, 100, "user", "Бухгалтерия и аналитики\nSQL / BI:\n«кто был владельцем на дату»"),
    "dq":     (70, 780, 260, 100, "quality", "Проверки качества\nинварианты SCD2,\nсверка с источником"),
}
ZONE = (40, 300, 1360, 420, "Lakehouse (Iceberg-таблицы в MinIO)", "lake")


EDGES = [
    ("pg", "deb", "логическая\nрепликация\n(WAL)", [(240, 130), (380, 130)]),
    ("deb", "kafka", "JSON-события\nbefore / after / op", [(580, 130), (720, 130)]),
    ("kafka", "cons", "poll:\nмикробатч", [(920, 130), (1060, 130)]),
    ("cons", "bronze", "INSERT сырых событий (SQL через Trino)", [(1080, 200), (1080, 215), (200, 215), (200, 360)]),
    ("cons", "silver", "SCD2: пересборка версий (SQL)", [(1140, 200), (1140, 250), (580, 250), (580, 360)]),
    ("cons", "quar", "поздние\nсобытия", [(1300, 200), (1300, 360)]),
    ("bronze", "silver", "replay", [(330, 415), (420, 415)]),
    ("silver", "gold", "view", [(740, 415), (830, 415)]),
    ("bronze", "minio", "Parquet", [(200, 470), (200, 560)]),
    ("silver", "ice", "коммит снимка\nIceberg", [(580, 470), (580, 560)]),
    ("ice", "minio", "S3 API", [(420, 605), (330, 605)]),
    ("ice", "trino", "метаданные таблиц", [(580, 650), (580, 780)]),
    ("gold", "trino", "SELECT Gold", [(950, 470), (950, 800), (740, 800)]),
    ("trino", "users", "SQL / BI: «на дату»", [(740, 860), (1100, 860)]),
    ("trino", "dq", "SQL-\nпроверки", [(420, 830), (330, 830)]),
    ("dq", "users", "отчёт о качестве", [(200, 880), (200, 950), (1250, 950), (1250, 880)]),
]
W, H = 1500, 1190
LEG_XY = (40, 1000)


def mid_of_path(pts):
    """Середина ломаной по длине — туда draw.io ставит подпись ребра."""
    segs = [((a[0] - b[0]) ** 2 + (a[1] - b[1]) ** 2) ** .5 for a, b in zip(pts, pts[1:])]
    half, acc = sum(segs) / 2, 0
    for (a, b), L in zip(zip(pts, pts[1:]), segs):
        if acc + L >= half:
            t = (half - acc) / L
            return a[0] + (b[0] - a[0]) * t, a[1] + (b[1] - a[1]) * t
        acc += L


def check():
    """Самопроверка схемы: стрелки на границах блоков, нет висящих блоков, все стрелки подписаны."""
    errs = []
    used = set()
    for s, d, lab, pts in EDGES:
        if not lab.strip():
            errs.append(f"стрелка {s}->{d} без подписи")
        for nid, p in ((s, pts[0]), (d, pts[-1])):
            x, y, w, h = NODES[nid][:4]
            on_edge = (p[0] in (x, x + w) and y <= p[1] <= y + h) or (p[1] in (y, y + h) and x <= p[0] <= x + w)
            if not on_edge:
                errs.append(f"точка {p} не на границе блока {nid}")
        used |= {s, d}
    for n in NODES:
        if n not in used:
            errs.append(f"висящий блок {n}")
    return errs


def drawio():
    cells, i = [], 2
    ids = {}

    def vtx(x, y, w, h, value, style):
        nonlocal i
        cid = f"c{i}"
        i += 1
        cells.append(f'<mxCell id="{cid}" value="{html.escape(value, quote=True)}" style="{style}" vertex="1" parent="1">'
                     f'<mxGeometry x="{x}" y="{y}" width="{w}" height="{h}" as="geometry"/></mxCell>')
        return cid

    zx, zy, zw, zh, zt, zl = ZONE
    vtx(zx, zy, zw, zh, zt, f"rounded=1;whiteSpace=wrap;html=1;fillColor=none;strokeColor={COL[zl][1]};dashed=1;"
        "verticalAlign=top;align=left;spacingLeft=12;spacingTop=4;fontStyle=1;fontSize=13;fontFamily=Montserrat;")
    for nid, (x, y, w, h, layer, text) in NODES.items():
        lines = text.split("\n")
        val = f"<b>{html.escape(lines[0])}</b><br>" + "<br>".join(html.escape(t) for t in lines[1:])
        ids[nid] = vtx(x, y, w, h, val, f"rounded=1;whiteSpace=wrap;html=1;fillColor={COL[layer][0]};"
                       f"strokeColor={COL[layer][1]};fontSize=11;fontFamily=Montserrat;arcSize=8;strokeWidth=2;")
    for s, d, lab, pts in EDGES:
        sx, sy, sw, sh = NODES[s][:4]
        dx, dy, dw, dh = NODES[d][:4]
        ex, ey = (pts[0][0] - sx) / sw, (pts[0][1] - sy) / sh
        nx, ny = (pts[-1][0] - dx) / dw, (pts[-1][1] - dy) / dh
        way = "".join(f'<mxPoint x="{px}" y="{py}"/>' for px, py in pts[1:-1])
        arr = f'<Array as="points">{way}</Array>' if way else ""
        val = "<br>".join(html.escape(t) for t in lab.split("\n"))
        style = (f"edgeStyle=none;rounded=0;html=1;endArrow=classic;endFill=1;strokeWidth=2;fontSize=10;"
                 f"fontFamily=Montserrat;labelBackgroundColor=#FFFFFF;exitX={ex:g};exitY={ey:g};exitDx=0;exitDy=0;"
                 f"entryX={nx:g};entryY={ny:g};entryDx=0;entryDy=0;")
        cells.append(f'<mxCell id="c{i}" value="{html.escape(val, quote=True)}" style="{style}" edge="1" parent="1" '
                     f'source="{ids[s]}" target="{ids[d]}"><mxGeometry relative="1" as="geometry">{arr}</mxGeometry></mxCell>')
        i += 1
    
    lx, ly = LEG_XY
    vtx(lx, ly, 1360, 150, "", "rounded=1;whiteSpace=wrap;html=1;fillColor=#FFFFFF;strokeColor=#999999;")
    vtx(lx + 12, ly + 6, 400, 22, "Легенда", "text;html=1;align=left;fontStyle=1;fontSize=13;fontFamily=Montserrat;")
    for n, (layer, name) in enumerate(LEGEND):
        cx, cy = lx + 16 + (n % 4) * 330, ly + 38 + (n // 4) * 32
        vtx(cx, cy, 22, 16, "", f"rounded=1;html=1;fillColor={COL[layer][0]};strokeColor={COL[layer][1]};strokeWidth=2;")
        vtx(cx + 30, cy - 4, 290, 24, name, "text;html=1;align=left;verticalAlign=middle;fontSize=11;fontFamily=Montserrat;")
    vtx(lx + 12, ly + 108, 1330, 36,
        "Стрелка = поток данных, подпись — что передаётся. Пунктир — граница зоны Lakehouse. "
        "Аналитики ходят в Trino, а не в PostgreSQL: источник не нагружается тяжёлыми SELECT.",
        "text;html=1;align=left;whiteSpace=wrap;fontSize=11;fontFamily=Montserrat;")
    xml = (f'<mxfile host="app.diagrams.net"><diagram name="Архитектура CDC → SCD2 → Lakehouse" id="arch1">'
           f'<mxGraphModel dx="1500" dy="1000" grid="1" gridSize="10" guides="1" tooltips="1" connect="1" arrows="1" '
           f'fold="1" page="1" pageScale="1" pageWidth="{W}" pageHeight="{H}" math="0" shadow="0"><root>'
           f'<mxCell id="0"/><mxCell id="1" parent="0"/>' + "".join(cells) + '</root></mxGraphModel></diagram></mxfile>')
    (ROOT / "architecture.drawio").write_text(xml, encoding="utf-8")


def png():
    import matplotlib
    matplotlib.use("Agg")
    import matplotlib.pyplot as plt
    from matplotlib import font_manager as fm
    from matplotlib.patches import FancyBboxPatch, Rectangle
    for w in ("Regular", "Bold"):
        p = Path.home() / ".fonts" / f"Montserrat-{w}.ttf"
        if p.exists():
            fm.fontManager.addfont(str(p))
    plt.rcParams["font.family"] = ["Montserrat", "DejaVu Sans"]
    fig = plt.figure(figsize=(W / 100, H / 100), dpi=120)
    ax = fig.add_axes([0, 0, 1, 1])
    ax.set_xlim(0, W)
    ax.set_ylim(H, 0)
    ax.axis("off")
    zx, zy, zw, zh, zt, zl = ZONE
    ax.add_patch(FancyBboxPatch((zx, zy), zw, zh, boxstyle="round,pad=0,rounding_size=10", fill=False,
                                edgecolor=COL[zl][1], linestyle=(0, (5, 4)), linewidth=2))
    ax.text(zx + 14, zy + 20, zt, fontsize=11, fontweight="bold", va="center")
    for nid, (x, y, w, h, layer, text) in NODES.items():
        ax.add_patch(FancyBboxPatch((x, y), w, h, boxstyle="round,pad=0,rounding_size=8",
                                    facecolor=COL[layer][0], edgecolor=COL[layer][1], linewidth=2))
        lines = text.split("\n")
        ax.text(x + w / 2, y + 17, lines[0], ha="center", va="center", fontsize=9.5, fontweight="bold")
        step = (h - 34) / max(1, len(lines) - 1) if len(lines) > 1 else 0
        step = min(step, 17)
        for k, t in enumerate(lines[1:]):
            ax.text(x + w / 2, y + 17 + 20 + k * step, t, ha="center", va="center", fontsize=8.3)
    for s, d, lab, pts in EDGES:
        xs, ys = zip(*pts)
        ax.plot(xs[:-1], ys[:-1], color="#333", linewidth=1.8, solid_capstyle="butt", zorder=2)
        ax.annotate("", xy=pts[-1], xytext=pts[-2], arrowprops=dict(arrowstyle="-|>", color="#333", lw=1.8,
                                                                      shrinkA=0, shrinkB=0, mutation_scale=14), zorder=3)
        mx, my = mid_of_path(pts)
        ax.text(mx, my, lab, ha="center", va="center", fontsize=7.8, zorder=5,
                bbox=dict(boxstyle="round,pad=0.25", fc="white", ec="none", alpha=1))
    lx, ly = LEG_XY
    ax.add_patch(FancyBboxPatch((lx, ly), 1360, 150, boxstyle="round,pad=0,rounding_size=8", fc="white", ec="#999", lw=1.5))
    ax.text(lx + 14, ly + 18, "Легенда", fontsize=10.5, fontweight="bold", va="center")
    for n, (layer, name) in enumerate(LEGEND):
        cx, cy = lx + 16 + (n % 4) * 330, ly + 46 + (n // 4) * 32
        ax.add_patch(FancyBboxPatch((cx, cy - 8), 22, 16, boxstyle="round,pad=0,rounding_size=3",
                                    fc=COL[layer][0], ec=COL[layer][1], lw=2))
        ax.text(cx + 32, cy, name, fontsize=8.8, va="center")
    ax.text(lx + 14, ly + 122, "Стрелка = поток данных, подпись — что передаётся. Пунктир — граница зоны Lakehouse.\n"
            "Аналитики ходят в Trino, а не в PostgreSQL: источник не нагружается тяжёлыми SELECT.",
            fontsize=8.8, va="center", linespacing=1.6)
    fig.savefig(ROOT / "architecture.png", dpi=120)


if __name__ == "__main__":
    e = check()
    assert not e, e
    drawio()
    png()
    print("architecture.drawio и architecture.png созданы; самопроверка схемы пройдена")
