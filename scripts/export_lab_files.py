"""Write the manual's downloadable code blocks to lab-files/.

The manual is the single source. A block is exported when the paragraph right
above it is a download link:

    **Download:** [seed.sql](lab-files/sqlserver/seed.sql), or copy it from the box below.

    ```sql
    ...
    ```

The two Postgres courses work the same way: their manuals' download links point
into their own lab-files/ folders.

Run after editing any of those blocks, then run sync_index.py and
render_advanced_pages.py:

    python scripts/export_lab_files.py
"""

import re
import textwrap
from pathlib import Path


ROOT = Path(__file__).resolve().parents[1]
MANUALS = [  # (manual, link that has no code block below it)
    (ROOT / "DataLake_Formation_Tutorial.md", "**Download:** [encounter_types"),
    (ROOT / "postgres-gold" / "Lake_to_Postgres_Gold_Tutorial.md", None),
    (ROOT / "postgres-silver-gold" / "Lake_to_Postgres_Silver_Gold_Tutorial.md", None),
]

PATTERN = re.compile(
    r"^(?P<indent>[ ]*)\*\*Download:\*\* \[[^\]]+\]\((?P<path>lab-files/[^)]+)\)[^\n]*\n\n"
    r"(?P=indent)```[^\n]*\n(?P<code>.*?)^(?P=indent)```[ ]*$",
    re.MULTILINE | re.DOTALL)

for md, no_block in MANUALS:
    source = md.read_text(encoding="utf-8")
    written = []
    for m in PATTERN.finditer(source):
        code = textwrap.dedent(m.group("code")) if m.group("indent") else m.group("code")
        target = md.parent / m.group("path")
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_text(code, encoding="utf-8", newline="\n")
        written.append(target.relative_to(ROOT).as_posix())

    expected = source.count("**Download:** [") - (source.count(no_block) if no_block else 0)
    if len(written) != expected or len(set(written)) != len(written):
        raise SystemExit(f"{md.name}: found {expected} download links but exported {len(written)} blocks: {written}")
    print("\n".join(f"wrote {p}" for p in written))
