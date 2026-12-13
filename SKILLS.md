# SKILLS.md: how to work on the data lake tutorial

Step-by-step playbooks for the jobs that come up again and again in this project.
Read `MEMORY.md` first for the background (audience, pipeline names, decisions).

---

## 1. View and check the page

| Task | How |
|---|---|
| Open locally | Double-click `index.html`, or `Start-Process index.html` in PowerShell. Needs internet for fonts and highlight.js. Keep `images/` next to it. |
| Desktop screenshot | `msedge --headless=new --disable-gpu --hide-scrollbars --window-size=1440,1900 --virtual-time-budget=6000 --screenshot=<out>.png "file:///C:/Code/tinitiate-datalake-tutorial/index.html"` (Edge is in `C:\Program Files (x86)\Microsoft\Edge\Application\`) |
| Narrow screenshot | Same command with `--window-size=560,1500`. **Headless Edge will not go below about 500 px**: a 420 px shot looks cropped on the right even when the page is fine. |

**Definition of done** for a page change: desktop screenshot shows the wires landing on the right cards with no label
collisions, the 560 px screenshot has no sideways overflow, and the hop numbers on the board match the hop table.

## 2. Change tutorial text

1. Edit `DataLake_Formation_Tutorial.md`. It is the source of truth for the article.
2. If you changed a file under `advanced-migration-support/domains/healthcare-amerimed/s3-to-iceberg/` (SQL or CSV),
   run `python scripts/build_amerimed_section.py`; it rebuilds the Bonus lab section of the Markdown from those files.
3. Run `python scripts/sync_index.py`. It re-renders the whole `<article>` of `index.html` from the Markdown and rebuilds
   the contents rail. Give a new `##` section a short label in its `TOC_LABELS`. Never hand-edit the article: the next sync overwrites it.
4. **Console first.** Every lab is written as console steps; students never need CloudShell. Use the placeholders
   `<LAKE_BUCKET>`, `<ATHENA_BUCKET>`, `<ACCOUNT_ID>` from Lab 1.1, never shell variables, in lab text. The only terminal
   is EC2 Instance Connect in Labs 3 and 10.1 (SQL Server in Docker). Every CLI command lives in
   `## Appendix: CLI equivalents (optional)`, headed `A<lab>.<step>`; when a console step changes, change its appendix
   twin too. Files students upload are download links: `lab-files/` and the s3-to-iceberg `data/` CSVs.
   Code students paste (IAM JSON, compose/SQL Server scripts, Glue jobs) has a `**Download:** [name](lab-files/…)` line
   right above the block; `python scripts/export_lab_files.py` writes those blocks to `lab-files/` (never edit them by hand),
   then run sync_index.py, which adds `download` to such links.
   Don't indent a Markdown table inside a numbered list: mistune prints it as raw text. End the list, put the table at
   column 0, and continue the list with the next number.
5. Console pictures are SVG illustrations in `images/screenshot/lab1`–`lab11/` and `bonus/`, drawn by `scripts/make_console_figures.py` (Labs
   1–4, 6–11 and the Bonus lab) and `scripts/make_lab5_figures.py` (Lab 5), with shared helpers in `scripts/console_svg.py`. Yellow
   numbered callouts match the numbered steps. To use a real screenshot, save a PNG and change that link in the
   Markdown, then re-sync. After changing a figure, render it with headless Edge and check that no callout covers a label.
   The advanced course's figures are in `images/screenshot/advanced/`: the lab figures are drawn by the same script, the AmeriMed page figures by `scripts/make_amerimed_figures.py`.
6. Lab 1.3's IAM screenshots in `images/screenshot/iam/` are real console captures copied from the Tinitiate AWS Glue course
   (github.com/tinitiateprime/tinitate-aws-glue, `markdown/images/`). The account bar was cropped off two of them so no
   console user name shows; crop any new screenshot the same way. They show that course's example names, so the
   captions tell readers which names to type.
7. Keep AWS names consistent with `MEMORY.md` (`tini-dl-*`, `bronze_db`, `dl-analyst`, …), and keep Lab 10.1 and the
   Bonus lab's CDC files on the same change set.
8. **Advanced course** (`advanced-migration-support/`) is console-first too: EMR Studio for EMR Serverless, Switch role
   for the FGAC tests, Athena for reconciliation. Its manual is plain Markdown (no sync script); CLI lives in its
   `## Appendix`. `validation/reconcile.sql` is generated: `python validation/reconcile.py --print-sql > validation/reconcile.sql`
   (run inside `advanced-migration-support/`) after changing a check. The only code lab is the optional metadata API in CloudShell.
   Its Markdown pages (manual, README, AmeriMed domain pages, incidents) have generated HTML pages beside them: after editing any of them run `python scripts/render_advanced_pages.py`, and never hand-edit those HTML files. The AmeriMed page illustrations come from `scripts/make_amerimed_figures.py` (`images/screenshot/amerimed-*`, `s3iceberg-*`).
9. **Postgres courses** (`postgres-gold/`, `postgres-silver-gold/`): each manual (`Lake_to_Postgres_*_Tutorial.md`) is the
   source of its `index.html` (rendered by `render_advanced_pages.py`) and of its own `lab-files/` (exported by
   `export_lab_files.py`). Labs 1–4, 7 and the Troubleshooting table are shared text: change them in both manuals.
   Figures are in `images/screenshot/postgres/` (`lab*` shared, `gold-*`, `silver-*`), drawn by `scripts/make_postgres_figures.py`;
   its `ring_lines()` rings terminal lines by line number. The course tabs (four courses) live in `COURSES` in
   `render_advanced_pages.py` and, hand-built, in the headers of `index.html` and `advanced-migration-support/index.html`.

## 3. Change the architecture board

The board is the `<section class="band archband">` near the top of `index.html`.

- **Cards** are `<div class="card" id="…">` inside a zone (`.zone` → `.zbody`). Icons are `<svg><use href="#i-…"/></svg>`
  from the hidden `<symbol>` sprite at the top of the section.
- **Wires** are drawn by the script at the end of the page from the `links` array:
  `[fromId, toId, hopNumber, 'flow'|'meta'|'lane', yOffset]`.
  - `flow` = solid arrow, `meta` = dashed (catalog or read access), `lane` = the green dashed route from Bronze over the
    lake to the consumption column.
  - Arrows into Bronze (`brz`) or into `con-bi` turn at a shared vertical just left of that column; use `yOffset`
    to spread several arrows on one target.
  - The hop badge sits halfway along the first horizontal segment.
- Hops 5 and 6 are HTML (`.hop` between the cylinders), and hop 7 is the `.lane` label.
- **Every hop number must have a row** in the "Zone to zone, hop by hop" table, and the other way round.
- Wires are hidden below 1080 px (zones stack); the table carries the detail there.
- Keep the board's fixed light palette. Brand colours: black `#16161a`/`#0b0b0c`, yellow `#ffe500`.

## 4. Add a governance tile

Inside the right `.gcard`, add `<div><svg><use href="#i-…"/></svg>Label</div>` to its `.tiles` grid.
Keep three tiles per card so the rows line up. Add a new `<symbol id="i-…">` (24 × 24, stroke `currentColor`) if no icon fits.

## 5. Commit and push

```bash
cd /c/Code/tinitiate-datalake-tutorial
git status --short
git add <files> && git commit -m "…"
git push origin main
```

- Remote: `https://jaykumsi@github.com/jaykumsi/tinitiate-datalake-tutorial.git` (private; credentials are stored).
  `gh` is not installed.
- If a push is rejected, `git fetch`, check what changed, then `git rebase --autostash origin/main` and push again.

## 6. Writing teaching content (house style)

- Audience: students learning data engineering, taught live. Plain language; define a term the first time.
- Each lab: goal, commands to copy, a **✅ Checkpoint** with the expected result, and a **Teaching point** callout
  (`> **Teaching point:** …`) explaining *why*.
- Say what moves at every hop (data, schema only, or credentials) and what triggers it.
- Code must be correct, not just plausible. Anything not yet run in AWS should be checked in a sandbox before class.
- Always end with cleanup; keep the cost note honest (RDS and DMS bill by the hour).

## 7. Tooling gotchas (Windows + Git Bash)

- For multi-part edits to `index.html`, write a small Python script in the scratchpad that replaces exact strings
  and reports any that are missing. Read and write with `newline=''` to keep line endings.
- Long bash heredocs with backticks or `${}` often break; write files with the Write tool instead.
