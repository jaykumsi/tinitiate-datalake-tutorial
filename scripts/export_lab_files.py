"""Write the manual's downloadable code blocks to lab-files/.

The manual is the single source. A block is exported when the paragraph right
above it is a download link:

    **Download:** [seed.sql](lab-files/sqlserver/seed.sql), or copy it from the box below.

    ```sql
    ...
    ```

Run after editing any of those blocks, then run sync_index.py:

    python scripts/export_lab_files.py
"""

import re
import textwrap
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
MD = ROOT / "DataLake_Formation_Tutorial.md"

PATTERN = re.compile(
    r"^(?P<indent>[ ]*)\*\*Download:\*\* \[[^\]]+\]\((?P<path>lab-files/[^)]+)\)[^\n]*\n\n"
    r"(?P=indent)```[^\n]*\n(?P<code>.*?)^(?P=indent)```[ ]*$",
    re.MULTILINE | re.DOTALL)

source = MD.read_text(encoding="utf-8")
written = []
for m in PATTERN.finditer(source):
    code = textwrap.dedent(m.group("code")) if m.group("indent") else m.group("code")
    target = ROOT / m.group("path")
    target.parent.mkdir(parents=True, exist_ok=True)
    target.write_text(code, encoding="utf-8", newline="\n")
    written.append(m.group("path"))

expected = source.count("**Download:** [") - source.count("**Download:** [encounter_types")
if len(written) != expected or len(set(written)) != len(written):
    raise SystemExit(f"Found {expected} download links but exported {len(written)} blocks: {written}")
print("\n".join(f"wrote {p}" for p in written))
