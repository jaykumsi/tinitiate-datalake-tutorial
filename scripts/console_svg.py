"""Shared drawing helpers for the console illustrations (SVG wireframes).

Used by make_lab5_figures.py and make_console_figures.py.
"""

from html import escape
from pathlib import Path

IMAGES = Path(__file__).resolve().parents[1] / "images"
W, H = 1100, 640
FONT = "Segoe UI, Inter, Arial, sans-serif"
MONO = "Consolas, JetBrains Mono, monospace"
INK, MUTED, LINE, BLUE, YELLOW = "#16191f", "#5f6b7a", "#d1d5db", "#0972d3", "#ffe500"


class Svg:
    def __init__(self, service, crumbs):
        self.parts = [
            f'<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 {W} {H}" width="{W}" height="{H}" '
            f'font-family="{FONT}" font-size="14" role="img">',
            f'<rect width="{W}" height="{H}" fill="#f4f4f4"/>',
            f'<rect width="{W}" height="44" fill="#232b36"/>',
            f'<text x="20" y="28" fill="#fff" font-weight="700" font-size="15">{escape(service)}</text>',
            f'<text x="{W - 20}" y="28" fill="#c9ced6" font-size="12" text-anchor="end">'
            'Illustration · your console may look slightly different</text>',
            f'<text x="20" y="70" fill="{BLUE}" font-size="13">{escape(crumbs)}</text>',
        ]

    def add(self, s):
        self.parts.append(s)

    def text(self, x, y, s, size=14, color=INK, weight=400, anchor="start", mono=False):
        family = f' font-family="{MONO}"' if mono else ""
        self.add(f'<text x="{x}" y="{y}" fill="{color}" font-size="{size}" font-weight="{weight}" '
                 f'text-anchor="{anchor}"{family} xml:space="preserve">{escape(s)}</text>')

    def box(self, x, y, w, h, fill="#fff", stroke=LINE, r=8, extra=""):
        self.add(f'<rect x="{x}" y="{y}" width="{w}" height="{h}" rx="{r}" fill="{fill}" '
                 f'stroke="{stroke}" {extra}/>')

    def nav(self, items, active, top=90):
        self.box(0, 84, 210, H - 84, fill="#fff", r=0)
        y = top + 20
        for item in items:
            if item.startswith("#"):
                self.text(20, y, item[1:], 12, MUTED, 700)
            else:
                if item == active:
                    self.add(f'<rect x="8" y="{y - 17}" width="194" height="26" rx="4" fill="#e9f2fd"/>')
                self.text(28, y, item, 13, BLUE if item == active else INK, 700 if item == active else 400)
            y += 30

    def steps(self, active):
        names = ["Set crawler properties", "Choose data sources and classifiers",
                 "Configure security settings", "Set output and scheduling", "Review and create"]
        for i, name in enumerate(names, 1):
            y = 110 + (i - 1) * 56
            on = i == active
            self.text(24, y, f"Step {i}", 12, MUTED if not on else INK, 700 if on else 400)
            self.text(24, y + 20, name, 13, BLUE if on else MUTED, 700 if on else 400)

    def field(self, x, y, label, value, w=520, hint=None, dropdown=False, mono=False):
        self.text(x, y, label, 13, INK, 700)
        top = y + 10
        if hint:
            self.text(x, y + 20, hint, 12, MUTED)
            top = y + 30
        self.box(x, top, w, 34, r=6, stroke="#8c96a3")
        self.text(x + 12, top + 22, value, 14, INK if value else MUTED, mono=mono)
        if dropdown:
            self.text(x + w - 22, top + 22, "▾", 14, MUTED)
        return top + 34

    def button(self, x, y, label, primary=False, w=None):
        w = w or 24 + 8 * len(label)
        fill, color, stroke = (BLUE, "#fff", BLUE) if primary else ("#fff", BLUE, BLUE)
        self.box(x, y, w, 32, fill=fill, stroke=stroke, r=16)
        self.text(x + w / 2, y + 21, label, 13, color, 700, "middle")
        return x + w

    def radio(self, x, y, label, on=False):
        self.add(f'<circle cx="{x + 7}" cy="{y - 5}" r="7" fill="#fff" stroke="#5f6b7a" stroke-width="1.5"/>')
        if on:
            self.add(f'<circle cx="{x + 7}" cy="{y - 5}" r="4" fill="{BLUE}"/>')
        self.text(x + 22, y, label, 13)

    def check(self, x, y, label, on=False):
        self.box(x, y - 13, 15, 15, r=3, stroke="#5f6b7a")
        if on:
            self.text(x + 2, y, "✓", 13, BLUE, 700)
        self.text(x + 24, y, label, 13)

    def table(self, x, y, cols, rows, widths, mono_cols=()):
        total = sum(widths)
        self.box(x, y, total, 34 + 34 * len(rows), r=6)
        self.add(f'<rect x="{x + 1}" y="{y + 1}" width="{total - 2}" height="33" fill="#f2f3f5"/>')
        cx = x
        for col, w in zip(cols, widths):
            self.text(cx + 12, y + 22, col, 12, INK, 700)
            cx += w
        for r, row in enumerate(rows):
            ry = y + 34 + 34 * r
            self.add(f'<line x1="{x}" y1="{ry}" x2="{x + total}" y2="{ry}" stroke="{LINE}"/>')
            cx = x
            for c, (cell, w) in enumerate(zip(row, widths)):
                color = BLUE if c == 0 and cell and not cell.startswith(("s3:", "op")) else INK
                self.text(cx + 12, ry + 22, cell, 13, color, mono=c in mono_cols)
                cx += w

    def callout(self, x, y, n):
        self.add(f'<circle cx="{x}" cy="{y}" r="15" fill="{YELLOW}" stroke="#0b0b0c" stroke-width="2"/>')
        self.text(x, y + 5, str(n), 15, "#0b0b0c", 800, "middle")

    def ring(self, x, y, w, h):
        self.add(f'<rect x="{x - 5}" y="{y - 5}" width="{w + 10}" height="{h + 10}" rx="10" fill="none" '
                 f'stroke="#0b0b0c" stroke-width="2.5" stroke-dasharray="6 4"/>')

    def save(self, name):
        path = IMAGES / name
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text("\n".join(self.parts + ["</svg>"]), encoding="utf-8", newline="\n")
