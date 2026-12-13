"""Draw the console illustrations for the two Postgres courses (SVG wireframes).

    images/screenshot/postgres/lab*.svg         Labs 1-4, 7 and 9 (the same in both courses)
    images/screenshot/postgres/gold-*.svg       Postgres: Gold (Labs 5, 6 and 8)
    images/screenshot/postgres/silver-*.svg     Postgres: Silver + Gold (Labs 5, 6 and 8)

Like the other generators these are schematic drawings of where to click, not
screenshots; the real console can differ.

    python scripts/make_postgres_figures.py
"""

from console_svg import *  # noqa: F401,F403  (Svg, colours, W, H)

GREEN = "#037f0c"
RED = "#d91515"
TERM_BG = "#0f1419"
OUT = "screenshot/postgres/"
PG = "tini-dl-pg.abc123xyz.us-east-1.rds.amazonaws.com"
EC2_NAV = ["#Instances", "Instances", "#Network & Security", "Security Groups", "Network Interfaces"]
VPC_NAV = ["#Virtual private cloud", "Your VPCs", "Subnets", "Route tables", "Endpoints", "#Security",
           "Security groups"]
RDS_NAV = ["Dashboard", "Databases", "Query editor", "Snapshots", "Subnet groups", "Parameter groups"]
GLUE_NAV = ["#Data Catalog", "Databases", "Tables", "Connections", "#ETL", "ETL jobs",
            "Workflows (orchestration)", "#Data Integration", "Data connections"]
SM_NAV = ["Secrets", "#Settings", "Rotation"]


def panel(s, x=230, y=90, w=850, h=520):
    s.box(x, y, w, h)


def title(s, x, y, text, size=20):
    s.text(x, y, text, size, INK, 700)


def section(s, x, y, text):
    s.text(x, y, text, 15, INK, 700)


def tabs(s, x, y, names, active, right=1060):
    start = x
    for name in names:
        on = name == active
        s.text(x, y, name, 14, BLUE if on else INK, 700 if on else 400)
        w = 8 * len(name) + 10
        if on:
            s.add(f'<rect x="{x}" y="{y + 8}" width="{w - 10}" height="3" fill="{BLUE}"/>')
        x += w + 18
    s.add(f'<line x1="{start}" y1="{y + 12}" x2="{right}" y2="{y + 12}" stroke="{LINE}"/>')


def code_box(s, x, y, w, lines, size=12, fill="#1b1f24", color="#e6edf3", step=22):
    s.box(x, y, w, 24 + step * len(lines), fill=fill, stroke=fill, r=6)
    for i, line in enumerate(lines):
        s.text(x + 14, y + 26 + i * step, line, size, color, mono=True)


def terminal(s, lines, top=122, step=23):
    """A browser terminal. '$' and 'amerimed=>' lines are typed (green); '#' lines are notes (grey);
    lines starting with '!' are errors (red)."""
    s.box(20, 90, 1060, 530, fill=TERM_BG, stroke=TERM_BG, r=6)
    for i, line in enumerate(lines):
        color = "#e6edf3"
        if line.startswith(("$", "amerimed=>", "amerimed=#")):
            color = "#7ee787"
        elif line.lstrip().startswith("#"):
            color = "#8b949e"
        elif line.startswith("!"):
            color, line = "#ff7b72", line[1:]
        s.text(40, top + i * step, line, 13, color, mono=True)


def ring_lines(s, first, last, n, w=1040, x=30, top=122, step=23):
    """Ring terminal lines first..last (0-based, as passed to terminal()) and put callout n at the right."""
    y = top + step * first - 18
    h = step * (last - first) + 26
    yellow_ring(s, x, y, w, h)
    s.callout(x + w + 20 if x + w + 20 < 1070 else x + w - 20, y + h / 2, n)


def yellow_ring(s, x, y, w, h):
    s.add(f'<rect x="{x}" y="{y}" width="{w}" height="{h}" rx="8" fill="none" stroke="#ffe500" '
          'stroke-width="2" stroke-dasharray="6 4"/>')


def status(s, x, y, label, w=110):
    s.box(x, y - 17, w, 26, fill="#f2fbf3", stroke=GREEN, r=13)
    s.text(x + w / 2, y + 1, f"✓ {label}", 12, GREEN, 700, "middle")


def job_details(s, name, crumb):
    s.nav(GLUE_NAV, "ETL jobs")
    panel(s)
    title(s, 250, 128, name)
    tabs(s, 250, 165, ["Script", "Job details", "Runs", "Schedules"], "Job details")
    rows = [("Name", name), ("IAM Role", "tini-dl-glue-role"), ("Glue version", "Glue 5.0"),
            ("Worker type / workers", "G 1X / 2"), ("Job bookmark", "Disable")]
    for i, (k, v) in enumerate(rows):
        y = 205 + i * 30
        s.text(250, y, k, 13, MUTED)
        s.text(450, y, v, 13, INK, mono=k in ("Name", "IAM Role"))
    s.text(250, 365, "▾ Advanced properties", 14, INK, 700)
    s.text(250, 398, "Connections", 13, INK, 700)
    s.box(250, 408, 380, 34, r=6, stroke="#8c96a3")
    s.box(258, 414, 110, 22, fill="#e9f2fd", stroke=BLUE, r=11)
    s.text(313, 430, "tini-dl-pg  ✕", 12, BLUE, 700, "middle")
    s.text(600, 430, "▾", 14, MUTED)
    s.callout(655, 425, 1)
    s.text(250, 472, "Job parameters", 13, INK, 700)
    s.box(250, 482, 230, 34, r=6, stroke="#8c96a3"); s.text(262, 504, "--PG_SECRET", 13, INK, mono=True)
    s.box(495, 482, 330, 34, r=6, stroke="#8c96a3"); s.text(507, 504, "tini-dl-pg-glue-writer", 13, INK, mono=True)
    s.callout(850, 499, 2)
    s.text(250, 545, "The connection runs the job in the VPC: same subnet and tini-dl-glue-sg as the connection.", 12,
           MUTED)
    s.button(890, 565, "Save", primary=True, w=80)
    s.button(980, 565, "Run", w=70)


def run_output(s, name, left, right, note):
    s.nav(GLUE_NAV, "ETL jobs")
    panel(s)
    title(s, 250, 128, name)
    tabs(s, 250, 165, ["Script", "Job details", "Runs", "Schedules"], "Runs")
    s.table(250, 190, ["Run status", "Start time", "Duration", "Logs"],
            [["Succeeded", "Today 11:05", "3 m 12 s", "Output logs ↗"]], [180, 210, 160, 210])
    s.callout(1040, 241, 1)
    s.text(250, 288, "Output logs (the job's print lines):", 13, INK, 700)
    code_box(s, 250, 300, 400, left, size=12, step=20)
    code_box(s, 665, 300, 400, right, size=12, step=20)
    s.callout(530, 283, 2)
    s.callout(1065, 300 + 24 + 20 * len(right) - 12, 3)
    s.text(250, 580, note, 13, INK, 700)


def workflow(s, trigger, before, jobs, crumb_job):
    panel(s, 20, 90, 1060, 520)
    title(s, 40, 128, "dl-medallion")
    tabs(s, 40, 160, ["Graph", "History", "Properties"], "Graph", right=1060)
    s.add('<defs><marker id="a" markerWidth="10" markerHeight="10" refX="9" refY="5" orient="auto">'
          f'<path d="M0,0 L10,5 L0,10 z" fill="{MUTED}"/></marker></defs>')

    def node(x, y, name, kind, new=False):
        trig = kind.startswith("trigger")
        fill = "#fff8d6" if trig else ("#f2fbf3" if new else "#e9f2fd")
        stroke = "#b38f00" if trig else (GREEN if new else BLUE)
        s.box(x, y, 230, 70, fill=fill, stroke=stroke, r=10)
        s.text(x + 115, y + 31, name, 14, INK, 700, "middle", mono=True)
        s.text(x + 115, y + 53, kind + ("  ·  new" if new else ""), 12, GREEN if new else MUTED, anchor="middle")

    node(40, 250, before, "job" if not before.startswith("dl-bronze-crawler") else "crawler")
    node(330, 250, trigger, "trigger · event")
    s.add(f'<line x1="270" y1="285" x2="330" y2="285" stroke="{MUTED}" stroke-width="2" marker-end="url(#a)"/>')
    for i, (name, new) in enumerate(jobs):
        y = 190 + i * 130
        node(680, y, name, "job", new)
        s.add(f'<path d="M560 285 C 620 285, 620 {y + 35}, 680 {y + 35}" fill="none" stroke="{MUTED}" '
              'stroke-width="2" marker-end="url(#a)"/>')
    s.callout(445, 240, 1)
    s.callout(925, 190 + 130 + 10, 2)
    s.text(40, 470, f"Choose {trigger}, then Add node → Jobs → tick {crumb_job} → Add.", 13, INK, 700)
    s.text(40, 496, "One event trigger can start several jobs. They run in parallel when the watched node succeeds.", 13)
    s.text(40, 540, "Actions → Run workflow, then History → View run details to watch each node turn green.", 13, MUTED)


# ================================================================ Lab 1.1: security groups
s = Svg("Amazon EC2", "EC2  >  Security Groups  >  tini-dl-glue-sg  >  Edit inbound rules")
s.nav(EC2_NAV, "Security Groups")
panel(s)
title(s, 250, 128, "Edit inbound rules")
s.text(250, 152, "Security group  sg-0a1b2c3d4e5f60718 - tini-dl-glue-sg   ·   VPC  vpc-0123abcd (default)", 13, MUTED)
s.table(250, 175, ["Type", "Protocol", "Port range", "Source", "Description"],
        [["All TCP", "TCP", "0 - 65535", "Custom  sg-0a1b2c3d4e5f60718", "Glue workers and endpoints"]],
        [120, 90, 110, 290, 210], mono_cols=(2,))
yellow_ring(s, 565, 211, 290, 32)
s.callout(895, 303, 1)
s.box(570, 255, 300, 112, fill="#fff", stroke="#8c96a3", r=6)
s.text(582, 278, "Security groups", 12, MUTED, 700)
s.box(574, 288, 292, 30, fill="#e9f2fd", stroke="#e9f2fd", r=4)
s.text(584, 308, "sg-0a1b2c3d4e5f60718 | tini-dl-glue-sg", 12, BLUE, 700, mono=True)
s.text(584, 340, "sg-07f6e5d4c3b2a1908 | tini-dl-pg-sg", 12, INK, mono=True)
s.text(250, 300, "Source: start typing", 13, MUTED)
s.text(250, 322, "the group's own name.", 13, MUTED)
s.button(250, 400, "Add rule", w=100)
s.text(250, 460, "The group allows traffic from itself. Glue's driver and workers talk to each other over many", 13)
s.text(250, 484, "ports; Glue checks for this rule before it starts a job in a VPC. The endpoints use the same", 13)
s.text(250, 508, "group, so the job reaches them on 443 through this rule too.", 13)
s.button(960, 565, "Save rules", primary=True, w=100); s.callout(1062, 551, 2)
s.save(OUT + "lab1-01-glue-sg-self-reference.svg")

s = Svg("Amazon EC2", "EC2  >  Security Groups  >  tini-dl-pg-sg")
s.nav(EC2_NAV, "Security Groups")
panel(s)
title(s, 250, 128, "sg-07f6e5d4c3b2a1908 - tini-dl-pg-sg")
s.text(250, 152, "Description  RDS PostgreSQL for the lake   ·   VPC  vpc-0123abcd (default)", 13, MUTED)
tabs(s, 250, 195, ["Details", "Inbound rules", "Outbound rules", "Tags"], "Inbound rules")
s.text(250, 240, "Inbound rules (2)", 15, INK, 700)
s.button(900, 222, "Edit inbound rules", w=160)
s.table(250, 260, ["Type", "Protocol", "Port range", "Source", "Description"],
        [["PostgreSQL", "TCP", "5432", "sg-0a1b2c3d4e5f60718 / tini-dl-glue-sg", "Glue job"],
         ["PostgreSQL", "TCP", "5432", "sg-0c9d8e7f6a5b4c3d2 / tini-dl-sqlserver-sg", "psql on the Lab 3 host"]],
        [110, 80, 90, 340, 170], mono_cols=(2,))
s.callout(1062, 311, 1); s.callout(1062, 345, 2)
s.box(250, 400, 810, 100, fill="#f2f8fd", stroke=BLUE)
s.text(270, 430, "No rule with a source of 0.0.0.0/0, and the database has no public address.", 14, INK, 700)
s.text(270, 456, "Only members of these two groups can open a connection to port 5432:", 13)
s.text(270, 480, "the Glue job (through its connection) and the foundation's SQL Server host (psql).", 13)
s.save(OUT + "lab1-02-pg-sg-inbound.svg")

# ================================================================ Lab 1.2: VPC endpoints
s = Svg("Amazon VPC", "VPC  >  Endpoints")
s.nav(VPC_NAV, "Endpoints")
panel(s)
title(s, 250, 128, "Endpoints (7)")
s.button(920, 110, "Create endpoint", primary=True, w=140)
rows = [["tini-dl-s3", "com.amazonaws.us-east-1.s3", "Gateway", "Available"]]
for svc in ["glue", "lakeformation", "sts", "secretsmanager", "logs", "monitoring"]:
    rows.append([f"tini-dl-{svc}", f"com.amazonaws.us-east-1.{svc}", "Interface", "Available"])
s.table(250, 150, ["Name", "Service name", "Endpoint type", "Status"], rows, [200, 330, 140, 110], mono_cols=(1,))
s.callout(1055, 200, 1)
s.text(250, 450, "Gateway (S3): a route in the route table, free.", 13, INK, 700)
s.text(250, 474, "Interface (the other six): a network interface in your subnet with tini-dl-glue-sg,", 13)
s.text(250, 498, "and private DNS, so the usual service names resolve to it inside the VPC.", 13)
s.text(250, 534, "Each interface endpoint bills per hour until you delete it (Lab 9).", 13, MUTED)
s.save(OUT + "lab1-03-vpc-endpoints.svg")

# ================================================================ Lab 2: RDS
s = Svg("Aurora and RDS", "RDS  >  Databases  >  Create database")
panel(s, 20, 90, 1060, 520)
title(s, 40, 128, "Create database")
s.radio(40, 165, "Standard create", True); s.radio(220, 165, "Easy create")
section(s, 40, 205, "Engine options")
for i, eng in enumerate(["Aurora (PostgreSQL)", "MySQL", "PostgreSQL", "MariaDB", "Oracle"]):
    x = 40 + i * 150
    on = eng == "PostgreSQL"
    s.box(x, 220, 140, 46, fill="#f2f8fd" if on else "#fff", stroke=BLUE if on else LINE)
    s.radio(x + 12, 248, eng if len(eng) < 14 else "Aurora (PG)", on)
s.callout(450, 215, 1)
s.field(800, 205, "Engine version", "PostgreSQL 17.x-R1", w=260, dropdown=True)
section(s, 40, 300, "Templates")
for i, t in enumerate(["Production", "Dev/Test", "Free tier"]):
    s.radio(40 + i * 160, 328, t, t == "Free tier")
s.callout(560, 323, 2)
section(s, 40, 362, "Settings")
s.field(40, 388, "DB instance identifier", "tini-dl-pg", w=300, mono=True)
s.field(370, 388, "Master username", "postgres", w=240, mono=True)
s.callout(635, 415, 3)
section(s, 40, 465, "Credentials management")
s.box(40, 478, 330, 54, fill="#f2f8fd", stroke=BLUE)
s.radio(54, 500, "Managed in AWS Secrets Manager", True)
s.text(76, 520, "RDS generates and stores the password", 12, MUTED)
s.box(385, 478, 250, 54)
s.radio(399, 510, "Self managed")
s.callout(390, 470, 4)
s.field(700, 455, "Instance class", "db.t4g.micro", w=360, dropdown=True, mono=True)
s.text(700, 545, "Storage  gp3 · 20 GiB · autoscaling off", 13, MUTED)
s.save(OUT + "lab2-01-rds-engine-template.svg")

s = Svg("Aurora and RDS", "RDS  >  Databases  >  Create database  >  Connectivity")
panel(s, 20, 90, 1060, 520)
title(s, 40, 128, "Connectivity")
section(s, 40, 165, "Compute resource")
s.radio(40, 192, "Don't connect to an EC2 compute resource", True)
s.radio(400, 192, "Connect to an EC2 compute resource")
s.field(40, 220, "Virtual private cloud (VPC)", "Default VPC (vpc-0123abcd)", w=420, dropdown=True)
s.field(500, 220, "DB subnet group", "default", w=300, dropdown=True)
section(s, 40, 310, "Public access")
s.box(40, 322, 350, 52, fill="#f2f8fd", stroke=BLUE)
s.radio(54, 344, "No", True)
s.text(76, 364, "No IP address outside the VPC", 12, MUTED)
s.box(405, 322, 220, 52); s.radio(419, 352, "Yes")
s.callout(395, 315, 1)
section(s, 40, 410, "VPC security group (firewall)")
s.radio(40, 437, "Choose existing", True); s.radio(220, 437, "Create new")
s.box(40, 452, 420, 34, r=6, stroke="#8c96a3")
s.box(48, 458, 130, 22, fill="#e9f2fd", stroke=BLUE, r=11)
s.text(113, 474, "tini-dl-pg-sg  ✕", 12, BLUE, 700, "middle")
s.callout(485, 469, 2)
s.text(40, 510, "Remove default: tini-dl-pg-sg is the only group.", 12, MUTED)
s.field(560, 410, "Availability Zone", "us-east-1a", w=260, dropdown=True)
s.text(560, 485, "The zone of the Lab 1.1 subnet.", 12, MUTED)
section(s, 560, 525, "Database authentication")
s.radio(560, 552, "Password authentication", True)
s.save(OUT + "lab2-02-rds-connectivity.svg")

s = Svg("Aurora and RDS", "RDS  >  Databases  >  tini-dl-pg")
s.nav(RDS_NAV, "Databases")
panel(s)
title(s, 250, 128, "tini-dl-pg")
status(s, 380, 126, "Available", 100)
s.text(250, 160, "Engine  PostgreSQL 17   ·   Class  db.t4g.micro   ·   Region & AZ  us-east-1a", 13, MUTED)
tabs(s, 250, 200, ["Connectivity & security", "Monitoring", "Logs & events", "Configuration", "Maintenance"],
     "Connectivity & security")
section(s, 250, 245, "Endpoint & port")
s.text(250, 272, "Endpoint", 12, MUTED)
s.box(250, 280, 520, 32, r=6, fill="#fafafa")
s.text(262, 301, PG, 13, INK, mono=True)
s.text(748, 301, "⧉", 16, BLUE, 700)
s.callout(795, 296, 1)
s.text(250, 340, "Port", 12, MUTED); s.text(250, 362, "5432", 13, INK, mono=True)
section(s, 600, 340, "Networking")
s.text(600, 366, "VPC  vpc-0123abcd (default)", 13)
s.text(600, 390, "Subnet group  default", 13)
s.text(600, 414, "Publicly accessible", 12, MUTED)
s.text(600, 436, "No", 14, INK, 700); s.callout(640, 431, 2)
section(s, 250, 410, "Security")
s.text(250, 436, "VPC security groups", 12, MUTED)
s.text(250, 458, "tini-dl-pg-sg (sg-07f6e5d4c3b2a1908)", 13, BLUE, mono=True)
s.text(250, 480, "Active", 12, GREEN, 700)
s.callout(570, 453, 3)
s.text(250, 530, "Copy the endpoint: it is <PG_ENDPOINT> in the labs (psql, the secret, the Glue connection).", 13,
       INK, 700)
s.save(OUT + "lab2-03-rds-endpoint.svg")

# ================================================================ Lab 3: psql
s = Svg("EC2 Instance Connect", "ec2-user@ip-172-31-20-15  ·  tini-dl-sqlserver")
terminal(s, [
    "$ mkdir -p ~/pg && cd ~/pg && export PGHOST=" + PG,
    "$ alias pg='docker run --rm -it -v \"$PWD\":/work -w /work -e PGHOST -e PGSSLMODE=require postgres:17 psql -d amerimed'",
    "$ pg -U postgres",
    "Password for user postgres:",
    "psql (17.4)   SSL connection (protocol: TLSv1.3, cipher: TLS_AES_256_GCM_SHA384)",
    "amerimed=> \\i 01_setup.sql",
    "CREATE ROLE  ·  REVOKE  ·  GRANT  ·  CREATE SCHEMA  ·  CREATE SCHEMA  ·  GRANT",
    " current_database | current_user |            version",
    " amerimed         | postgres     | PostgreSQL 17.4 on aarch64-unknown-linux-gnu ...",
    "amerimed=> \\i 02_gold_tables.sql",
    "CREATE TABLE ... CREATE PROCEDURE  ·  GRANT  ·  REVOKE  ·  GRANT",
    "           List of relations",
    " Schema |          Name          | Type  |  Owner",
    " gold   | agg_monthly_encounters | table | postgres",
    " gold   | dim_doctor             | table | postgres",
    " gold   | dim_medication         | table | postgres",
    " gold   | dim_patient            | table | postgres",
    " gold   | fact_encounters        | table | postgres",
    " gold   | fact_prescriptions     | table | postgres",
    " gold   | load_log               | table | postgres",
    "  # Silver + Gold course: \\i 02_silver_tables.sql and \\i 03_gold_tables.sql instead",
])
ring_lines(s, 2, 4, 1, w=640)
ring_lines(s, 5, 8, 2, w=800)
ring_lines(s, 12, 19, 3, w=400)
s.save(OUT + "lab3-01-terminal-psql-setup.svg")

# ================================================================ Lab 4: secret and connection
s = Svg("AWS Secrets Manager", "Secrets Manager  >  Secrets  >  tini-dl-pg-glue-writer")
s.nav(SM_NAV, "Secrets")
panel(s)
title(s, 250, 128, "tini-dl-pg-glue-writer")
s.callout(510, 122, 1)
s.text(250, 160, "Secret ARN  arn:aws:secretsmanager:us-east-1:123456789012:secret:tini-dl-pg-glue-writer-AbC123", 12,
       MUTED, mono=True)
s.text(250, 184, "Encryption key  aws/secretsmanager   ·   Rotation  disabled", 13, MUTED)
section(s, 250, 225, "Secret value")
s.button(890, 207, "Retrieve secret value", w=170)
tabs(s, 250, 262, ["Key/value", "Plaintext"], "Key/value")
s.table(250, 285, ["Secret key", "Secret value"],
        [["username", "glue_writer"], ["password", "••••••••••••"], ["engine", "postgres"],
         ["host", PG], ["port", "5432"], ["dbname", "amerimed"]], [180, 560], mono_cols=(0, 1))
s.callout(1010, 360, 2)
s.text(250, 545, "Glue's connection uses username and password; the job also reads host, port and dbname.", 13)
s.save(OUT + "lab4-01-secret-key-values.svg")

s = Svg("AWS Glue", "AWS Glue  >  Data connections  >  tini-dl-pg")
s.nav(GLUE_NAV, "Data connections")
panel(s)
title(s, 250, 128, "tini-dl-pg")
s.text(250, 150, "Type  JDBC", 13, MUTED)
s.field(250, 180, "JDBC URL", f"jdbc:postgresql://{PG}:5432/amerimed", w=700, mono=True)
s.callout(975, 207, 1)
s.text(250, 255, "Credential type", 13, INK, 700)
s.radio(250, 280, "Username and password"); s.radio(470, 280, "AWS Secrets Manager", True)
s.field(250, 308, "Secret", "tini-dl-pg-glue-writer", w=360, dropdown=True, mono=True)
s.callout(635, 335, 2)
section(s, 250, 385, "Network options")
s.field(250, 410, "VPC", "vpc-0123abcd (default)", w=230, dropdown=True)
s.field(495, 410, "Subnet", "subnet-0aa11 (us-east-1a)", w=240, dropdown=True)
s.field(750, 410, "Security groups", "tini-dl-glue-sg", w=200, dropdown=True, mono=True)
s.callout(975, 437, 3)
s.box(250, 485, 790, 62, fill="#f2fbf3", stroke=GREEN)
s.text(270, 511, "✓ Test connection: tini-dl-pg successfully connected to the instance.", 14, GREEN, 700)
s.text(270, 533, "Actions → Test connection → IAM role tini-dl-glue-role → Confirm (1–2 minutes).", 12, MUTED)
s.callout(1040, 485, 4)
s.save(OUT + "lab4-02-glue-connection.svg")

# ================================================================ Lab 7 (both courses)
s = Svg("EC2 Instance Connect", "ec2-user@ip-172-31-20-15  ·  tini-dl-sqlserver  ·  ~/pg")
terminal(s, [
    "$ pg -U bi_south",
    "amerimed=> SELECT patient_region, count(*), sum(charge) FROM gold.fact_encounters GROUP BY 1;",
    " patient_region | count |  sum",
    " South          |     3 | 400.00",
    "(1 row)",
    "amerimed=> SELECT patient_id, region FROM gold.dim_patient;",
    " patient_id | region",
    "          1 | North        ...  (5 rows)",
    "amerimed=> SELECT patient_name FROM gold.dim_patient;",
    "!ERROR:  permission denied for table dim_patient",
    "amerimed=> SELECT * FROM stage.fact_encounters;",
    "!ERROR:  permission denied for schema stage",
    "  # As bi_reader, the first query returns North, South and West.",
    "  # Silver + Gold course: SELECT * FROM silver.patients; is denied the same way.",
])
ring_lines(s, 1, 4, 1, w=860)
ring_lines(s, 5, 7, 2, w=600)
ring_lines(s, 8, 9, 3, w=600)
ring_lines(s, 10, 11, 4, w=600)
s.save(OUT + "lab7-01-psql-row-column-security.svg")

# ================================================================ Lab 9 (both courses)
s = Svg("Aurora and RDS", "RDS  >  Databases  >  tini-dl-pg  >  Delete")
panel(s, 220, 110, 660, 470)
title(s, 245, 150, "Delete tini-dl-pg instance?")
s.text(245, 180, "This deletes the instance, its storage and the secret RDS manages for it.", 13, MUTED)
s.check(245, 225, "Create final snapshot", False); s.callout(470, 220, 1)
s.check(245, 265, "Retain automated backups", False); s.callout(480, 260, 2)
s.check(245, 310, "I acknowledge that upon instance deletion, automated backups, including", True)
s.text(269, 330, "system snapshots and point-in-time recovery, will no longer be available.", 13)
s.text(245, 375, "To confirm deletion, type delete me into the field.", 13, INK, 700)
s.box(245, 388, 400, 34, r=6, stroke="#8c96a3"); s.text(257, 410, "delete me", 14, INK, mono=True)
s.callout(670, 405, 3)
s.button(640, 530, "Cancel", w=90)
s.box(745, 530, 110, 32, fill=RED, stroke=RED, r=16); s.text(800, 551, "Delete", 13, "#fff", 700, "middle")
s.save(OUT + "lab9-01-rds-delete.svg")

# ================================================================ Postgres: Gold
s = Svg("AWS Glue", "AWS Glue  >  ETL jobs  >  dl-silver-to-pg-gold  >  Job details")
job_details(s, "dl-silver-to-pg-gold", "")
s.save(OUT + "gold-lab5-01-job-details.svg")

s = Svg("AWS Glue", "AWS Glue  >  ETL jobs  >  dl-silver-to-pg-gold  >  Runs")
run_output(s, "dl-silver-to-pg-gold",
           ["stage.dim_patient: 5 rows", "stage.dim_doctor: 5 rows", "stage.dim_medication: 5 rows",
            "stage.fact_prescriptions: 5 rows"],
           ["stage.fact_encounters: 12 rows", "stage.agg_monthly_encounters: … rows", "ran: CALL gold.publish()"],
           "Six stage loads, then one publish. Failed? Error logs: a timeout is the network (Lab 1).")
s.save(OUT + "gold-lab5-02-run-output.svg")

s = Svg("EC2 Instance Connect", "ec2-user@ip-172-31-20-15  ·  tini-dl-sqlserver  ·  ~/pg")
terminal(s, [
    "$ pg -U postgres -f 04_verify.sql",
    "     table_name     | count",
    " dim_patient        |     5",
    " dim_doctor         |     5",
    " dim_medication     |     5",
    " fact_prescriptions |     5",
    " fact_encounters    |    12",
    " patient_region | encounters | known_charges | unknown_charges",
    " North          |          5 |        770.00 |               0",
    " South          |          3 |        400.00 |               1",
    " West           |          4 |        530.00 |               0",
    "  ... 8 encounters without prescriptions, medication_cost 145.00, dashboard 12 | 1700.00",
    "         published_at          | published_by | rows_published",
    " 2026-12-12 11:08:41.52+00     | glue_writer  |             12",
    "  # After the foundation's Lab 10 changes: East 1 90 / North 3 420 / South 5 925 / West 4 530 (1965).",
])
ring_lines(s, 1, 6, 1, w=300)
ring_lines(s, 7, 10, 2, w=620)
ring_lines(s, 12, 13, 3, w=620)
s.save(OUT + "gold-lab6-01-psql-verify.svg")

s = Svg("AWS Glue", "AWS Glue  >  Workflows  >  dl-medallion")
workflow(s, "dl-after-silver", "dl-bronze-to-silver",
         [("dl-silver-to-gold", False), ("dl-silver-to-pg-gold", True)], "dl-silver-to-pg-gold")
s.save(OUT + "gold-lab8-01-workflow.svg")

# ================================================================ Postgres: Silver + Gold
s = Svg("AWS Glue", "AWS Glue  >  ETL jobs  >  dl-bronze-to-pg-silver  >  Job details")
job_details(s, "dl-bronze-to-pg-silver", "")
s.save(OUT + "silver-lab5-01-job-details.svg")

s = Svg("AWS Glue", "AWS Glue  >  ETL jobs  >  dl-bronze-to-pg-silver  >  Runs")
run_output(s, "dl-bronze-to-pg-silver",
           ["quarantined patients: 0", "quarantined doctors: 0", "quarantined medications: 0",
            "quarantined encounters: 0", "quarantined prescriptions: 0", "quarantined encounter_types: 1",
            "stage.patients: 5 rows"],
           ["stage.doctors: 5 rows", "stage.medications: 5 rows", "stage.encounter_types: 3 rows",
            "stage.encounters: 12 rows", "stage.prescriptions: 5 rows", "stage.quarantine: 1 rows",
            "ran: CALL silver.publish()", "ran: CALL gold.refresh()", "committed"],
           "Silver and Gold change in one transaction: both CALLs, then one commit.")
s.save(OUT + "silver-lab5-02-run-output.svg")

s = Svg("EC2 Instance Connect", "ec2-user@ip-172-31-20-15  ·  tini-dl-sqlserver  ·  ~/pg")
terminal(s, [
    "$ pg -U postgres",
    "amerimed=> CALL gold.refresh();",
    "CALL",
    "amerimed=> SELECT * FROM gold.load_log ORDER BY published_at DESC;",
    "         published_at          | published_by | rows_published",
    " 2026-12-12 11:21:05.88+00     | postgres     |             12",
    " 2026-12-12 11:08:41.52+00     | glue_writer  |             12",
    "amerimed=> SELECT patient_region, count(*), sum(charge) FROM gold.fact_encounters",
    "amerimed->   GROUP BY 1 ORDER BY 1;",
    " patient_region | count |  sum",
    " North          |     5 | 770.00",
    " South          |     3 | 400.00",
    " West           |     4 | 530.00",
    "  # Same totals as before the refresh: gold.refresh() is repeatable.",
])
ring_lines(s, 1, 2, 1, w=400)
ring_lines(s, 3, 6, 2, w=640)
ring_lines(s, 9, 12, 3, w=400)
s.save(OUT + "silver-lab6-01-psql-gold-refresh.svg")

s = Svg("AWS Glue", "AWS Glue  >  Workflows  >  dl-medallion")
workflow(s, "dl-after-crawl", "dl-bronze-crawler",
         [("dl-bronze-to-silver", False), ("dl-bronze-to-pg-silver", True)], "dl-bronze-to-pg-silver")
s.save(OUT + "silver-lab8-01-workflow.svg")

print("wrote the Postgres course figures to images/screenshot/postgres/")
