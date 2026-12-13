"""Render the whole tutorial article in index.html from DataLake_Formation_Tutorial.md.

The Markdown manual is the source of truth. This script replaces everything inside
<article>...</article> and rebuilds the Contents list. The page's own header,
architecture board and footer are hand-built and are not touched.

Run after editing the Markdown (and after scripts/build_amerimed_section.py):
    python scripts/sync_index.py
"""

import re
from pathlib import Path

import mistune

ROOT = Path(__file__).resolve().parents[1]
MD = ROOT / "DataLake_Formation_Tutorial.md"
HTML = ROOT / "index.html"

# Short labels for the Contents list; any heading not listed uses its own text.
TOC_LABELS = {
    "0-about-this-tutorial": "About this tutorial",
    "module-1-concepts-instructor-talk-track": "Module 1 · Concepts (instructor talk track)",
    "lab-1-environment-setup": "Lab 1 · Environment setup",
    "lab-2-lake-formation-foundation": "Lab 2 · Lake Formation foundation",
    "lab-3-sql-server-2022-in-docker-on-ec2": "Lab 3 · SQL Server Docker source",
    "lab-4-ingest-to-bronze": "Lab 4 · Ingest to Bronze",
    "lab-5-catalog-bronze-with-a-crawler": "Lab 5 · Catalog Bronze with a crawler",
    "lab-6-explore-bronze-with-athena-with-pii-hidden": "Lab 6 · Explore Bronze with Athena, with PII hidden",
    "lab-7-bronze-silver-as-apache-iceberg-tables": "Lab 7 · Bronze → Silver Iceberg",
    "lab-8-silver-gold-with-glue-etl": "Lab 8 · Silver → Gold Glue ETL",
    "lab-9-scale-governance-with-lf-tags-and-row-filters": "Lab 9 · Governance",
    "lab-10-cdc-end-to-end-then-automate-with-a-glue-workflow": "Lab 10 · CDC and workflow",
    "bonus-lab-amerimed-healthcare-s3-files-to-iceberg-tables-with-ddl": "Bonus · AmeriMed S3 → Iceberg DDL",
    "troubleshooting": "Troubleshooting",
    "lab-11-cleanup": "Lab 11 · Cleanup",
    "appendix-cli-equivalents-optional": "Appendix · CLI equivalents (optional)",
    "going-further": "Going further",
    "knowledge-check": "Knowledge check",
}


def slug(text: str) -> str:
    text = re.sub(r"<[^>]+>", "", text).lower().replace("→", "")
    return re.sub(r"[^a-z0-9]+", "-", text).strip("-")


class TutorialRenderer(mistune.HTMLRenderer):
    def heading(self, text, level, **attrs):
        return f'<h{level} id="{slug(text)}">{text}</h{level}>\n'

    def block_code(self, code, info=None):
        language = (info or "text").strip().split()[0]
        return ('<div class="code"><button class="copy" type="button">Copy</button>'
                f'<pre><code class="language-{language}">{mistune.escape(code)}</code></pre></div>\n')

    def link(self, text, url, title=None):
        # The advanced course's Markdown pages have rendered HTML pages beside them.
        url = re.sub(r"^(advanced-migration-support/.+)\.md(#|$)", r"\1.html\2", url)
        html = super().link(text, url, title)
        # Course files (lab-files/, the bonus lab's data) download instead of opening.
        if re.match(r"(lab-files|advanced-migration-support)/.+\.(csv|sql|py|json|yaml)$", url):
            html = html.replace("<a ", "<a download ", 1)
        return html

    def table(self, text):
        return f'<div class="scroll"><table>\n{text}</table></div>\n'

    def block_quote(self, text):
        return f'<blockquote class="note">\n{text}</blockquote>\n'


render = mistune.create_markdown(renderer=TutorialRenderer(), plugins=["table"])

source = MD.read_text(encoding="utf-8")
body = source[source.index("## 0. About this tutorial"):]

# The page shows the hand-built architecture board instead of the Mermaid diagram.
body, count = re.subn(
    r"### Architecture\n\n```mermaid\n.*?```\n",
    "The architecture diagram at the top of this page shows the full pipeline.\n",
    body, count=1, flags=re.DOTALL)
if count != 1:
    raise SystemExit("Architecture block not found in the Markdown manual")

# The knowledge-check answers are a collapsible block.
answers = re.search(r"<details>\s*<summary>Answers</summary>\s*(.*?)</details>", body, re.DOTALL)
if not answers:
    raise SystemExit("Answers block not found in the Markdown manual")
answers_html = ('<details class="answers"><summary>Answers</summary>'
                + render(answers.group(1)).strip() + "</details>")
article = render(body[:answers.start()]) + answers_html + render(body[answers.end():])

toc = "".join(
    f'<li><a href="#{anchor}">{TOC_LABELS.get(anchor, re.sub(r"<[^>]+>", "", text))}</a></li>'
    for anchor, text in re.findall(r'<h2 id="([^"]+)">(.*?)</h2>', article))

page = HTML.read_text(encoding="utf-8")
page, n1 = re.subn(r"(<article>).*?(</article>)",
                   lambda m: m.group(1) + article.rstrip() + m.group(2), page, count=1, flags=re.DOTALL)
page, n2 = re.subn(r'(<details id="toc" open><summary>Contents</summary><ol>).*?(</ol></details>)',
                   lambda m: m.group(1) + toc + m.group(2), page, count=1, flags=re.DOTALL)
if (n1, n2) != (1, 1):
    raise SystemExit(f"Expected one article and one Contents list, replaced {n1} and {n2}")
HTML.write_text(page, encoding="utf-8", newline="")
print(f"Rendered {len(re.findall('<h2 ', article))} sections into index.html")
