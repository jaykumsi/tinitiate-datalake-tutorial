"""Render the advanced and Postgres courses' Markdown pages as styled HTML pages.

The Markdown files stay the source of truth (they also read well on GitHub).
Each one gets an HTML page beside it that uses the foundation page's styles
(copied from index.html at build time), the Tinitiate header, a contents rail
and the console illustrations:

    Advanced_Migration_Support_Tutorial.md      -> Advanced_Migration_Support_Tutorial.html
    domains/healthcare-amerimed/README.md       -> domains/healthcare-amerimed/index.html
    .../s3-to-iceberg/README.md                 -> .../s3-to-iceberg/index.html
    incidents/scenarios.md, rca-template.md     -> incidents/scenarios.html, rca-template.html
    README.md                                   -> about.html (index.html is the hand-built course page)
    postgres-gold/Lake_to_Postgres_Gold_Tutorial.md               -> postgres-gold/index.html
    postgres-silver-gold/Lake_to_Postgres_Silver_Gold_Tutorial.md -> postgres-silver-gold/index.html

Links between these Markdown files are rewritten to the HTML pages. Run after
editing any of them:

    python scripts/render_advanced_pages.py
"""

import html
import posixpath
import re
from pathlib import Path

import mistune

ROOT = Path(__file__).resolve().parents[1]
ADV = ROOT / "advanced-migration-support"

PAGES = {  # Markdown source -> (HTML page, kicker)
    "advanced-migration-support/README.md":
        ("advanced-migration-support/about.html", "Advanced course · Scope and safety"),
    "advanced-migration-support/Advanced_Migration_Support_Tutorial.md":
        ("advanced-migration-support/Advanced_Migration_Support_Tutorial.html", "Advanced course · Lab manual"),
    "advanced-migration-support/domains/healthcare-amerimed/README.md":
        ("advanced-migration-support/domains/healthcare-amerimed/index.html", "Advanced course · AmeriMed domain"),
    "advanced-migration-support/domains/healthcare-amerimed/s3-to-iceberg/README.md":
        ("advanced-migration-support/domains/healthcare-amerimed/s3-to-iceberg/index.html",
         "Advanced course · AmeriMed domain"),
    "advanced-migration-support/incidents/scenarios.md":
        ("advanced-migration-support/incidents/scenarios.html", "Advanced course · Incidents"),
    "advanced-migration-support/incidents/rca-template.md":
        ("advanced-migration-support/incidents/rca-template.html", "Advanced course · Incidents"),
    "postgres-gold/Lake_to_Postgres_Gold_Tutorial.md":
        ("postgres-gold/index.html", "Postgres course · Bronze and Silver in the lake, Gold in RDS"),
    "postgres-silver-gold/Lake_to_Postgres_Silver_Gold_Tutorial.md":
        ("postgres-silver-gold/index.html", "Postgres course · Bronze in the lake, Silver and Gold in RDS"),
}
# The course tabs in every page's header: (folder, tab label, course page).
COURSES = [
    ("", "Foundation Lab", "index.html"),
    ("advanced-migration-support", "Advanced Migration Support", "advanced-migration-support/index.html"),
    ("postgres-gold", "Postgres: Gold", "postgres-gold/index.html"),
    ("postgres-silver-gold", "Postgres: Silver + Gold", "postgres-silver-gold/index.html"),
]
# Other Markdown files that already have an HTML page.
OTHER = {
    "DataLake_Formation_Tutorial.md": "index.html",
    "README.md": "index.html",
}
LINK_TO_HTML = {**{md: page for md, (page, _) in PAGES.items()}, **OTHER}
DOWNLOAD = re.compile(r"\.(csv|sql|py|json|yaml|txt)$")


def slug(text):
    text = re.sub(r"<[^>]+>", "", html.unescape(text)).lower().replace("→", "")
    return re.sub(r"[^a-z0-9]+", "-", text).strip("-")


class PageRenderer(mistune.HTMLRenderer):
    def __init__(self, source):
        super().__init__(escape=False)
        self.dir = posixpath.dirname(source)
        self.seen = {}

    def heading(self, text, level, **attrs):
        anchor = slug(text)
        if anchor in self.seen:  # keep ids unique, as GitHub does
            self.seen[anchor] += 1
            anchor = f"{anchor}-{self.seen[anchor]}"
        else:
            self.seen[anchor] = 0
        return f'<h{level} id="{anchor}">{text}</h{level}>\n'

    def block_code(self, code, info=None):
        language = (info or "text").strip().split()[0]
        if language == "mermaid":
            return f'<pre class="mermaid">{mistune.escape(code)}</pre>\n'
        return ('<div class="code"><button class="copy" type="button">Copy</button>'
                f'<pre><code class="language-{language}">{mistune.escape(code)}</code></pre></div>\n')

    def link(self, text, url, title=None):
        download = False
        if not re.match(r"[a-z]+:|#|/", url):
            path, _, anchor = url.partition("#")
            target = posixpath.normpath(posixpath.join(self.dir, path)) if path else ""
            if target in LINK_TO_HTML:
                path = posixpath.relpath(LINK_TO_HTML[target], self.dir)
                url = path + (f"#{anchor}" if anchor else "")
            download = bool(DOWNLOAD.search(path))
        out = super().link(text, url, title)
        return out.replace("<a ", "<a download ", 1) if download else out

    def image(self, text, url, title=None):
        return f'<img src="{url}" alt="{html.escape(text)}" loading="lazy">'

    def table(self, text):
        return f'<div class="scroll"><table>\n{text}</table></div>\n'

    def block_quote(self, text):
        return f'<blockquote class="note">\n{text}</blockquote>\n'


def styles():
    page = (ROOT / "index.html").read_text(encoding="utf-8")
    return re.search(r"<style>.*?</style>", page, re.DOTALL).group(0)


EXTRA_CSS = """<style>
.strip .wrap{grid-template-columns:minmax(0,1fr)}
.crumbs{font-size:14px;color:#a6a7ad;margin:0 0 12px}.crumbs a{color:#d8d8dc}
article em:only-child{display:block;font-size:13.5px;color:var(--mute);margin:0 0 18px}
article p:has(> img){margin:0}
article td code{overflow-wrap:normal;white-space:nowrap}
article details{border:1px solid var(--rule);border-radius:6px;padding:10px 14px;margin:18px 0}
article details summary{cursor:pointer;font-weight:600}
pre.mermaid{background:#fff;border:1px solid var(--rule);border-radius:8px;padding:16px;text-align:center;overflow:auto}
</style>"""


def build(source, page, kicker, css):
    text = (ROOT / source).read_text(encoding="utf-8")
    m = re.match(r"# (.+)\n", text)
    title = m.group(1).strip() if m else Path(source).stem
    body = text[m.end():] if m else text
    # The first plain paragraph becomes the header's lede.
    lede = ""
    p = re.match(r"\s*([^\n#>|`<!*-][^\n]*(?:\n[^\n#>|`<-][^\n]*)*)\n", body)
    if p and len(p.group(1)) < 600:
        lede, body = p.group(1).replace("\n", " "), body[p.end():]

    renderer = PageRenderer(source)
    render = mistune.create_markdown(renderer=renderer, plugins=["table"])
    article = render(body)
    lede_html = mistune.create_markdown(renderer=PageRenderer(source))(lede).strip() if lede else ""
    lede_html = re.sub(r"^<p>|</p>$", "", lede_html)

    toc = "".join(f'<li><a href="#{a}">{re.sub(r"<[^>]+>", "", t)}</a></li>'
                  for a, t in re.findall(r'<h2 id="([^"]+)">(.*?)</h2>', article))
    here = posixpath.dirname(page)
    rel = lambda p: posixpath.relpath(p, here or ".")  # noqa: E731
    folder = page.split("/")[0]
    _, course_name, course_page = next(c for c in COURSES if c[0] == folder)
    current = ' aria-current="page"'
    tabs = "".join(f'<a href="{rel(p)}"{current if f == folder else ""}>{n}</a>' for f, n, p in COURSES)
    # A course whose manual is its own course page links its crumb to the foundation course.
    crumb = (f'<a href="{rel(course_page)}">{course_name}</a>' if course_page != page
             else f'<a href="{rel("index.html")}">Tinitiate data lake courses</a>')
    mermaid = ('<script type="module">import m from "https://cdn.jsdelivr.net/npm/mermaid@11/dist/mermaid.esm.min.mjs";'
               'm.initialize({startOnLoad:true,theme:"neutral"});</script>' if 'class="mermaid"' in article else "")
    rail = (f'<nav class="rail" aria-label="Contents"><details id="toc" open><summary>Contents</summary>'
            f'<ol>{toc}</ol></details></nav>') if toc else '<nav class="rail" aria-label="Contents"></nav>'
    plain_title = re.sub(r"[`*]", "", title)
    return f"""<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1, viewport-fit=cover">
<title>{html.escape(plain_title)} | Tinitiate AI</title>
<!-- Generated from {posixpath.basename(source)} by scripts/render_advanced_pages.py: edit the Markdown, then rerun. -->
<link rel="preconnect" href="https://fonts.googleapis.com">
<link href="https://fonts.googleapis.com/css2?family=Space+Grotesk:wght@500;600;700&family=Inter:wght@400;500;600&family=JetBrains+Mono:wght@400;500&display=swap" rel="stylesheet">
{css}
{EXTRA_CSS}
</head>
<body>
<header class="band strip">
  <div class="brandbar"><img src="{rel('images/tinitiate-logo-reversed.png')}" alt="Tinitiate AI" width="520" height="75"><span>Data Engineering Track · Hands-on Lab Manual</span><nav class="course-tabs" aria-label="Course pages">{tabs}</nav></div>
  <div class="wrap">
    <div>
      <p class="crumbs">{crumb} / {html.escape(plain_title)}</p>
      <p class="kicker">{kicker}</p>
      <h1>{html.escape(plain_title)}</h1>
      {f'<p class="lede">{lede_html}</p>' if lede_html else ''}
    </div>
  </div>
</header>

<main class="band main">
  <div class="wrap">
    {rail}
    <article>{article.rstrip()}</article>
  </div>
</main>

<footer class="band"><div class="wrap"><img src="{rel('images/tinitiate-logo-reversed.png')}" alt="Tinitiate AI" width="520" height="75"><p><b>Learn. Build. Lead the future.</b><br>Tinitiate AI Academy · Data Engineering Track. Run the labs in a sandbox AWS account and finish with the cleanup lab to stop charges.</p><p>© 2026 Tinitiate AI</p></div></footer>

<script>document.querySelectorAll('article img').forEach(i=>{{i.title='Open full size';i.addEventListener('click',()=>window.open(i.src,'_blank'))}});</script>
<script src="https://cdnjs.cloudflare.com/ajax/libs/highlight.js/11.9.0/highlight.min.js"></script>
<script>
{{
  try {{ hljs.highlightAll(); }} catch (e) {{}}
  document.querySelectorAll('.copy').forEach(btn => {{
    btn.addEventListener('click', async () => {{
      const text = btn.nextElementSibling.innerText;
      try {{ await navigator.clipboard.writeText(text); btn.textContent = 'Copied'; }}
      catch (e) {{ btn.textContent = 'Select and copy'; }}
      setTimeout(() => {{ btn.textContent = 'Copy'; }}, 1600);
    }});
  }});
  const toc = document.getElementById('toc');
  if (toc) {{
    const narrow = matchMedia('(max-width:900px)');
    const setToc = () => {{ toc.open = !narrow.matches; }};
    setToc(); narrow.addEventListener('change', setToc);
    const links = [...document.querySelectorAll('.rail a')];
    const byId = new Map(links.map(a => [a.getAttribute('href').slice(1), a]));
    const spy = new IntersectionObserver(entries => {{
      entries.forEach(en => {{
        if (en.isIntersecting) {{
          links.forEach(a => a.classList.remove('on'));
          const a = byId.get(en.target.id); if (a) a.classList.add('on');
        }}
      }});
    }}, {{ rootMargin: '0px 0px -75% 0px' }});
    document.querySelectorAll('article h2[id]').forEach(h => spy.observe(h));
  }}
}}
</script>
{mermaid}
</body>
</html>
"""


def main():
    css = styles()
    for source, (page, kicker) in PAGES.items():
        (ROOT / page).write_text(build(source, page, kicker, css), encoding="utf-8", newline="\n")
        print(f"{source} -> {page}")


if __name__ == "__main__":
    main()
