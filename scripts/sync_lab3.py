"""Synchronize source-heavy tutorial labs into the standalone HTML page."""

from pathlib import Path
import re
import mistune


ROOT = Path(__file__).resolve().parents[1]
MD = ROOT / "DataLake_Formation_Tutorial.md"
HTML = ROOT / "index.html"


def slug(text: str) -> str:
    text = re.sub(r"<[^>]+>", "", text).lower().replace("→", "")
    return re.sub(r"[^a-z0-9]+", "-", text).strip("-")


class TutorialRenderer(mistune.HTMLRenderer):
    def heading(self, text: str, level: int, **attrs) -> str:
        return f'<h{level} id="{slug(text)}">{text}</h{level}>\n'

    def block_code(self, code: str, info=None) -> str:
        language = (info or "text").strip().split()[0]
        escaped = mistune.escape(code)
        return (
            '<div class="code"><button class="copy" type="button">Copy</button>'
            f'<pre><code class="language-{language}">{escaped}</code></pre></div>\n'
        )

    def table(self, text: str) -> str:
        return f'<div class="scroll"><table>\n{text}</table></div>\n'

    def block_quote(self, text: str) -> str:
        return f'<blockquote class="note">\n{text}</blockquote>\n'


markdown = mistune.create_markdown(
    renderer=TutorialRenderer(), plugins=["table"]
)
source = MD.read_text(encoding="utf-8")
page = HTML.read_text(encoding="utf-8")

for number, next_number in [(3, 4), (7, 8)]:
    section = re.search(
        rf"^## Lab {number}:.*?(?=^## Lab {next_number}:)",
        source,
        re.MULTILINE | re.DOTALL,
    )
    if not section:
        raise SystemExit(f"Lab {number} was not found in the Markdown manual")
    rendered = markdown(section.group(0)).rstrip() + "\n<hr />\n"
    pattern = re.compile(
        rf'<h2 id="lab-{number}-[^"]+">.*?(?=<h2 id="lab-{next_number}-[^"]+">)',
        re.DOTALL,
    )
    page, count = pattern.subn(lambda _: rendered, page, count=1)
    if count != 1:
        raise SystemExit(f"Expected one Lab {number} HTML section, replaced {count}")

HTML.write_text(page, encoding="utf-8", newline="")
print("Synchronized Labs 3 and 7 into index.html")
