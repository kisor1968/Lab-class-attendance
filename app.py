"""College Lab Attendance & Experiment Tracker
Departments -> individual teacher login -> rotating-QR student attendance.
Data tables: Supabase (PostgreSQL).  Records & backups: Backblaze B2.
Run locally:  streamlit run app.py   (needs .streamlit/secrets.toml)
"""
import hashlib
import hmac
import io
import json
import os
import re
import secrets
import tempfile
import time
import zipfile
from contextlib import contextmanager
from datetime import date, datetime, timedelta
from datetime import time as dtime
from xml.sax.saxutils import escape as xml_escape

import bcrypt
import pandas as pd
import psycopg2
import qrcode
import streamlit as st
import streamlit.components.v1 as components
from psycopg2.extras import RealDictCursor
from psycopg2.pool import ThreadedConnectionPool

ROT_STEP, ROT_GRACE = 30, 1   # QR code changes every 30 s; accepted for 30-60 s
SUBMIT_SEC = 120              # after a valid scan, time allowed to type roll number and PIN
MAX_FAILS, LOCK_MIN, PIN_LEN = 5, 10, 4
TIME_SLOTS = ["09:00 - 11:00", "11:00 - 13:00", "14:00 - 16:00", "16:00 - 18:00"]

SCHEMA = """
CREATE TABLE IF NOT EXISTS settings(key TEXT PRIMARY KEY, value TEXT);
CREATE TABLE IF NOT EXISTS departments(id SERIAL PRIMARY KEY, name TEXT UNIQUE NOT NULL);
CREATE TABLE IF NOT EXISTS users(
  id SERIAL PRIMARY KEY, dept_id INTEGER REFERENCES departments(id),
  name TEXT NOT NULL, username TEXT UNIQUE NOT NULL, pw_hash TEXT NOT NULL,
  role TEXT NOT NULL CHECK(role IN ('admin','coordinator','teacher')),
  must_change INTEGER DEFAULT 1, active INTEGER DEFAULT 1);
CREATE TABLE IF NOT EXISTS students(
  id SERIAL PRIMARY KEY, dept_id INTEGER NOT NULL REFERENCES departments(id),
  roll TEXT NOT NULL, name TEXT NOT NULL, programme TEXT DEFAULT '',
  semester TEXT DEFAULT '', batch TEXT DEFAULT '', pin_hash TEXT NOT NULL,
  UNIQUE(dept_id, roll));
CREATE TABLE IF NOT EXISTS courses(
  id SERIAL PRIMARY KEY, dept_id INTEGER NOT NULL REFERENCES departments(id),
  code TEXT NOT NULL, title TEXT NOT NULL, UNIQUE(dept_id, code));
CREATE TABLE IF NOT EXISTS experiments(
  id SERIAL PRIMARY KEY, course_id INTEGER NOT NULL REFERENCES courses(id),
  number INTEGER, title TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS sessions(
  id SERIAL PRIMARY KEY, dept_id INTEGER NOT NULL REFERENCES departments(id),
  course_id INTEGER NOT NULL REFERENCES courses(id), experiment_id INTEGER,
  topic TEXT NOT NULL, batch TEXT NOT NULL, teacher_id INTEGER NOT NULL,
  start_ts TEXT NOT NULL, window_min INTEGER NOT NULL,
  status TEXT NOT NULL DEFAULT 'open', token TEXT NOT NULL, closed_ts TEXT,
  archived_ts TEXT);
CREATE TABLE IF NOT EXISTS attendance(
  id SERIAL PRIMARY KEY, session_id INTEGER NOT NULL REFERENCES sessions(id),
  student_id INTEGER NOT NULL REFERENCES students(id),
  ts TEXT NOT NULL, method TEXT NOT NULL, UNIQUE(session_id, student_id));
CREATE TABLE IF NOT EXISTS experiment_completion(
  id SERIAL PRIMARY KEY, dept_id INTEGER NOT NULL REFERENCES departments(id),
  session_id INTEGER NOT NULL REFERENCES sessions(id),
  experiment_id INTEGER REFERENCES experiments(id),
  course_id INTEGER NOT NULL REFERENCES courses(id),
  student_id INTEGER NOT NULL REFERENCES students(id),
  teacher_id INTEGER NOT NULL, completed_ts TEXT NOT NULL, remarks TEXT DEFAULT '',
  UNIQUE(session_id, student_id));
CREATE TABLE IF NOT EXISTS teacher_batches(
  id SERIAL PRIMARY KEY, user_id INTEGER NOT NULL,
  dept_id INTEGER NOT NULL REFERENCES departments(id),
  batch TEXT NOT NULL, UNIQUE(user_id, batch));
CREATE TABLE IF NOT EXISTS attempts(id SERIAL PRIMARY KEY, kind TEXT, ref INTEGER, ts TEXT);
CREATE TABLE IF NOT EXISTS audit_log(
  id SERIAL PRIMARY KEY, ts TEXT, user_id INTEGER, action TEXT, detail TEXT);
CREATE TABLE IF NOT EXISTS programmes(
  id SERIAL PRIMARY KEY, dept_id INTEGER NOT NULL REFERENCES departments(id),
  name TEXT NOT NULL, UNIQUE(dept_id, name));
CREATE TABLE IF NOT EXISTS semesters(
  id SERIAL PRIMARY KEY, dept_id INTEGER NOT NULL REFERENCES departments(id),
  name TEXT NOT NULL, UNIQUE(dept_id, name));
CREATE TABLE IF NOT EXISTS batches(
  id SERIAL PRIMARY KEY, dept_id INTEGER NOT NULL REFERENCES departments(id),
  name TEXT NOT NULL, programme TEXT DEFAULT '', semester TEXT DEFAULT '',
  UNIQUE(dept_id, name));
ALTER TABLE courses ADD COLUMN IF NOT EXISTS programme TEXT DEFAULT '';
ALTER TABLE courses ADD COLUMN IF NOT EXISTS semester TEXT DEFAULT '';
ALTER TABLE sessions ADD COLUMN IF NOT EXISTS slot_date TEXT DEFAULT '';
ALTER TABLE sessions ADD COLUMN IF NOT EXISTS slot TEXT DEFAULT '';
ALTER TABLE sessions ADD COLUMN IF NOT EXISTS late_after_min INTEGER DEFAULT 0;
ALTER TABLE sessions ADD COLUMN IF NOT EXISTS auto_closed INTEGER DEFAULT 0;
ALTER TABLE attendance ADD COLUMN IF NOT EXISTS late INTEGER DEFAULT 0;
ALTER TABLE experiments ADD COLUMN IF NOT EXISTS co TEXT DEFAULT '';
ALTER TABLE experiment_completion ADD COLUMN IF NOT EXISTS performed INTEGER DEFAULT 1;
ALTER TABLE experiment_completion ADD COLUMN IF NOT EXISTS perf_date TEXT DEFAULT '';
ALTER TABLE experiment_completion ADD COLUMN IF NOT EXISTS marks DOUBLE PRECISION;
ALTER TABLE experiment_completion ADD COLUMN IF NOT EXISTS grade TEXT DEFAULT '';
ALTER TABLE experiment_completion ADD COLUMN IF NOT EXISTS co TEXT DEFAULT '';
ALTER TABLE experiment_completion ADD COLUMN IF NOT EXISTS attempt_type TEXT DEFAULT 'Regular';
ALTER TABLE experiment_completion ADD COLUMN IF NOT EXISTS verified_by INTEGER;
UPDATE experiment_completion SET verified_by=teacher_id WHERE verified_by IS NULL;
ALTER TABLE sessions ADD COLUMN IF NOT EXISTS one_per_device INTEGER DEFAULT 1;
ALTER TABLE attendance ADD COLUMN IF NOT EXISTS device_id TEXT DEFAULT '';
CREATE UNIQUE INDEX IF NOT EXISTS attendance_device_once ON attendance(session_id, device_id)
  WHERE device_id <> '';
ALTER TABLE audit_log ADD COLUMN IF NOT EXISTS reason TEXT DEFAULT '';
"""


# ---------------------------------------------------------------- database
def secret(section, default=None):
    """Read a section from Streamlit secrets (None if there are no secrets)."""
    try:
        return st.secrets[section]
    except Exception:
        return default


def default_url():
    cfg = secret("app") or {}
    return os.environ.get("LAB_BASE_URL") or cfg.get("base_url", "http://localhost:8501")


def _db_url():
    url = os.environ.get("DATABASE_URL")
    if url:
        return url
    cfg = secret("database")
    if not cfg:
        return None
    if "host" in cfg:   # separate fields: the password may contain any characters
        from psycopg2.extensions import make_dsn
        return make_dsn(host=cfg["host"], port=str(cfg.get("port", 5432)),
                        dbname=cfg.get("dbname", "postgres"), user=cfg["user"],
                        password=str(cfg["password"]), sslmode=cfg.get("sslmode", "require"))
    return cfg["url"]


@st.cache_resource
def _pool(url):
    return ThreadedConnectionPool(1, 5, url, connect_timeout=15, cursor_factory=RealDictCursor)


class _Conn:
    """Thin wrapper so queries can keep using ? placeholders."""
    def __init__(self, raw):
        self.raw = raw

    def execute(self, sql, args=()):
        cur = self.raw.cursor()
        cur.execute(sql.replace("?", "%s"), tuple(args))
        return cur


@contextmanager
def db():
    url = _db_url()
    if not url:
        st.error("The database is not configured. Add [database] url to the Streamlit secrets.")
        st.stop()
    pool = _pool(url)
    raw = pool.getconn()
    if raw.closed:
        pool.putconn(raw, close=True)
        raw = pool.getconn()
    try:
        yield _Conn(raw)
        raw.commit()
    except Exception as e:
        try:
            raw.rollback()
        except Exception:
            pass
        if isinstance(e, (psycopg2.OperationalError, psycopg2.InterfaceError)):
            pool.putconn(raw, close=True)
            raw = None
        raise
    finally:
        if raw is not None:
            pool.putconn(raw)


def _retry(fn):
    try:
        return fn()
    except psycopg2.OperationalError:   # stale connection: try once more
        return fn()


def q(sql, args=()):
    def go():
        with db() as c:
            return [dict(r) for r in c.execute(sql, args).fetchall()]
    return _retry(go)


def x(sql, args=()):
    """Run a write. For INSERTs into tables with an id, returns the new id."""
    up = sql.upper()
    want_id = sql.lstrip().upper().startswith("INSERT") and "RETURNING" not in up and "INTO SETTINGS" not in up

    def go():
        with db() as c:
            cur = c.execute(sql + (" RETURNING id" if want_id else ""), args)
            if want_id:
                row = cur.fetchone()
                return row["id"] if row else None
    return _retry(go)


def now():
    return datetime.now().replace(microsecond=0)


def iso(dt):
    return dt.isoformat(sep=" ")


def parse(s):
    return datetime.fromisoformat(s)


def hash_pw(p, rounds=12):
    return bcrypt.hashpw(p.encode(), bcrypt.gensalt(rounds)).decode()


def check_pw(p, h):
    try:
        return bcrypt.checkpw(p.encode(), h.encode())
    except Exception:
        return False


def new_pin():
    return f"{secrets.randbelow(10 ** PIN_LEN):0{PIN_LEN}d}"


def get_setting(key, default=""):
    r = q("SELECT value FROM settings WHERE key=?", (key,))
    return r[0]["value"] if r else default


def set_setting(key, value):
    x("INSERT INTO settings(key,value) VALUES(?,?) "
      "ON CONFLICT(key) DO UPDATE SET value=excluded.value", (key, value))


def audit(user_id, action, detail="", reason=""):
    x("INSERT INTO audit_log(ts,user_id,action,detail,reason) VALUES(?,?,?,?,?)",
      (iso(now()), user_id, action, detail, reason.strip()))


@st.cache_resource
def _ensure_schema(url, schema_sig):
    """schema_sig changes whenever SCHEMA changes, so new tables are created on redeploy."""
    with db() as c:
        c.execute(SCHEMA)
        if not c.execute("SELECT 1 FROM users WHERE role='admin'").fetchone():
            c.execute("INSERT INTO users(dept_id,name,username,pw_hash,role,must_change) "
                      "VALUES(NULL,'Administrator','admin',?, 'admin',1)", (hash_pw("admin123"),))
    return True


def init_db():
    _ensure_schema(_db_url(), hashlib.md5(SCHEMA.encode()).hexdigest())


# ------------------------------------------------- Backblaze B2 (records)
TABLES = ["departments", "programmes", "semesters", "batches", "users", "students", "courses", "experiments", "sessions",
          "attendance", "experiment_completion", "teacher_batches", "audit_log", "settings"]
NULL_COLS = {"dept_id", "experiment_id", "closed_ts", "archived_ts", "number", "user_id", "marks", "verified_by"}


@st.cache_resource
def _b2():
    cfg = secret("b2")
    if not cfg:
        return None
    import boto3
    from botocore.config import Config
    client = boto3.client(
        "s3", endpoint_url=cfg["endpoint"], aws_access_key_id=cfg["key_id"],
        aws_secret_access_key=cfg["app_key"],
        config=Config(signature_version="s3v4", retries={"max_attempts": 3},
                      connect_timeout=10, read_timeout=30))
    return client, cfg["bucket"]


def _slug(t):
    return re.sub(r"[^A-Za-z0-9]+", "-", t).strip("-") or "dept"


def session_record(sid):
    s = q("SELECT s.id, s.start_ts, s.closed_ts, s.topic, s.batch, s.window_min, s.slot_date, s.slot, "
          "s.late_after_min, s.auto_closed, "
          "d.name AS department, c.code AS course_code, c.title AS course_title, u.name AS teacher "
          "FROM sessions s JOIN departments d ON d.id=s.dept_id JOIN courses c ON c.id=s.course_id "
          "JOIN users u ON u.id=s.teacher_id WHERE s.id=?", (sid,))[0]
    s["present"] = q("SELECT st.roll, st.name, st.batch, a.ts, a.method, a.late FROM attendance a "
                     "JOIN students st ON st.id=a.student_id WHERE a.session_id=? ORDER BY st.roll", (sid,))
    s["experiment_completed"] = q(
        "SELECT st.roll, st.name, ec.performed, ec.perf_date, ec.marks, ec.grade, ec.co, "
        "ec.attempt_type, ec.completed_ts, ec.remarks, v.name AS verified_by FROM experiment_completion ec "
        "JOIN students st ON st.id=ec.student_id LEFT JOIN users v ON v.id=ec.verified_by WHERE ec.session_id=? ORDER BY st.roll", (sid,))
    s["saved_at"] = iso(now())
    return s


def archive_session(sid):
    """Save the final attendance record of a session to Backblaze. Returns (ok, message)."""
    b = _b2()
    if not b:
        return False, "Backblaze B2 is not configured."
    try:
        rec = session_record(sid)
        key = (f"records/{_slug(rec['department'])}/{rec['start_ts'][:4]}/{rec['start_ts'][5:7]}/"
               f"session_{sid}.json")
        b[0].put_object(Bucket=b[1], Key=key, ContentType="application/json",
                        Body=json.dumps(rec, indent=2, default=str).encode())
        x("UPDATE sessions SET archived_ts=? WHERE id=?", (iso(now()), sid))
        return True, key
    except Exception as e:
        return False, str(e)[:200]


def make_backup_zip():
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w", zipfile.ZIP_DEFLATED) as z:
        for t in TABLES:
            rows = q(f"SELECT * FROM {t} ORDER BY 1")
            if rows:
                z.writestr(f"{t}.csv", pd.DataFrame(rows, dtype=object).to_csv(index=False))
    return buf.getvalue()


def backup_to_b2(force=False):
    b = _b2()
    if not b:
        return False, "Backblaze B2 is not configured."
    key = f"backups/lab_attendance_{date.today()}.zip"
    if not force:
        try:
            b[0].head_object(Bucket=b[1], Key=key)
            return True, key
        except Exception:
            pass
    b[0].put_object(Bucket=b[1], Key=key, Body=make_backup_zip(), ContentType="application/zip")
    return True, key


@st.cache_data(ttl=3600, show_spinner=False)
def _daily_backup_check(day):
    try:
        backup_to_b2()
    except Exception:
        pass
    return True


def restore_zip(data):
    """Load a backup zip into an EMPTY database (no departments or students yet)."""
    if q("SELECT 1 FROM departments LIMIT 1") or q("SELECT 1 FROM students LIMIT 1"):
        raise ValueError("Restore is only allowed into an empty database.")
    z = zipfile.ZipFile(io.BytesIO(data))
    with db() as c:
        c.execute("DELETE FROM users")   # remove the temporary first-run admin
        for t in TABLES:
            if f"{t}.csv" not in z.namelist():
                continue
            df = pd.read_csv(z.open(f"{t}.csv"), dtype=str, keep_default_na=False)
            cols = list(df.columns)
            sql = (f"INSERT INTO {t}({','.join(cols)}) VALUES({','.join('?' * len(cols))}) "
                   "ON CONFLICT DO NOTHING")
            for row in df.itertuples(index=False):
                c.execute(sql, [None if (v == "" and col in NULL_COLS) else v
                                for v, col in zip(row, cols)])
        for t in TABLES:
            if t != "settings":
                c.execute(f"SELECT setval(pg_get_serial_sequence('{t}','id'), "
                          f"COALESCE((SELECT MAX(id) FROM {t}),0)+1, false)")


# ------------------------------------------------- rotating QR code
def rot_code(token, slot):
    return hmac.new(token.encode(), str(slot).encode(), hashlib.sha256).hexdigest()[:10]


def current_rot(token):
    return rot_code(token, int(time.time() // ROT_STEP))


def rot_valid(token, given):
    slot = int(time.time() // ROT_STEP)
    g = (given or "").encode()
    return any(hmac.compare_digest(rot_code(token, slot - k).encode(), g) for k in range(ROT_GRACE + 1))


def recent_fails(kind, ref):
    cutoff = iso(now() - timedelta(minutes=LOCK_MIN))
    return q("SELECT COUNT(*) n FROM attempts WHERE kind=? AND ref=? AND ts>=?",
             (kind, ref, cutoff))[0]["n"]


def clear_fails(kind, ref):
    x("DELETE FROM attempts WHERE kind=? AND ref=?", (kind, ref))


def dept_name(dept_id):
    r = q("SELECT name FROM departments WHERE id=?", (dept_id,))
    return r[0]["name"] if r else ""


def teacher_batches(user_id):
    """Batches assigned to a teacher by the coordinator (empty = no restriction)."""
    return [r["batch"] for r in q("SELECT batch FROM teacher_batches WHERE user_id=? ORDER BY batch",
                                  (user_id,))]


def dept_batches(dept_id):
    """All batch names of a department: created in Setup or found in the student list."""
    names = {r["name"] for r in q("SELECT name FROM batches WHERE dept_id=?", (dept_id,))}
    names |= {r["batch"] for r in q("SELECT DISTINCT batch FROM students WHERE dept_id=? AND batch<>''",
                                    (dept_id,))}
    return sorted(names, key=str.lower)


# ------------------------------------------------------- student logic
ALIASES = {
    "roll": {"roll", "rollno", "rollnumber", "rollnum"},
    "name": {"name", "studentname"},
    "programme": {"programme", "program"},
    "semester": {"semester", "sem"},
    "batch": {"batch", "group"},
}


def normalize(df):
    cols = {}
    for c in df.columns:
        key = re.sub(r"[^a-z]", "", str(c).lower())
        for k, al in ALIASES.items():
            if key in al and k not in cols.values():
                cols[c] = k
    return df.rename(columns=cols).fillna("")


def read_table(file):
    if file.name.lower().endswith(".csv"):
        df = pd.read_csv(file, dtype=str)
    else:
        df = pd.read_excel(file, dtype=str)
    return normalize(df)


def register_groups(c, dept_id, programme, semester, batch):
    """Programmes, semesters and batches found in student data join the Setup lists."""
    if programme:
        c.execute("INSERT INTO programmes(dept_id,name) VALUES(?,?) ON CONFLICT DO NOTHING",
                  (dept_id, programme))
    if semester:
        c.execute("INSERT INTO semesters(dept_id,name) VALUES(?,?) ON CONFLICT DO NOTHING",
                  (dept_id, semester))
    if batch:
        c.execute("INSERT INTO batches(dept_id,name,programme,semester) VALUES(?,?,?,?) "
                  "ON CONFLICT DO NOTHING", (dept_id, batch, programme, semester))


def import_students(dept_id, df):
    df = normalize(df)
    if not {"roll", "name"} <= set(df.columns):
        raise ValueError("The file needs at least 'Roll' and 'Name' columns.")
    added, updated = [], 0
    with db() as c:
        for r in df.to_dict("records"):
            roll, nm = str(r["roll"]).strip(), str(r["name"]).strip()
            if not roll or not nm:
                continue
            vals = tuple(str(r.get(k, "")).strip() for k in ("programme", "semester", "batch"))
            register_groups(c, dept_id, *vals)
            ex = c.execute("SELECT id FROM students WHERE dept_id=? AND roll=?",
                           (dept_id, roll)).fetchone()
            if ex:
                c.execute("UPDATE students SET name=?,programme=?,semester=?,batch=? WHERE id=?",
                          (nm, *vals, ex["id"]))
                updated += 1
            else:
                pin = new_pin()
                c.execute("INSERT INTO students(dept_id,roll,name,programme,semester,batch,pin_hash)"
                          " VALUES(?,?,?,?,?,?,?)", (dept_id, roll, nm, *vals, hash_pw(pin, 4)))
                added.append({"Roll": roll, "Name": nm, "Batch": vals[2], "PIN": pin})
    return added, updated


def scan_window_open(s):
    return s["status"] == "open" and now() <= parse(s["start_ts"]) + timedelta(minutes=s["window_min"])


def auto_close_session(sid, end_dt):
    """Close a session whose scan window has ended and save its record. Safe to call twice."""
    with db() as c:
        changed = c.execute("UPDATE sessions SET status='closed', closed_ts=?, auto_closed=1 "
                            "WHERE id=? AND status='open'", (iso(end_dt), sid)).rowcount
    if changed:
        audit(None, "session_auto_close", f"session {sid}")
        archive_session(sid)


def auto_close_expired():
    for r in q("SELECT id, start_ts, window_min FROM sessions WHERE status='open'"):
        end = parse(r["start_ts"]) + timedelta(minutes=r["window_min"])
        if now() > end:
            auto_close_session(r["id"], end)


DEVICE_HTML = """<!doctype html><html><body><script>
function send(type, data) {
  window.parent.postMessage(Object.assign({isStreamlitMessage: true, type: type}, data), "*");
}
function newId() {
  var a = new Uint8Array(16);
  crypto.getRandomValues(a);
  return Array.from(a, function (b) { return b.toString(16).padStart(2, "0"); }).join("");
}
window.addEventListener("message", function (e) {
  if (e.data.type !== "streamlit:render") return;
  var id = "";
  try {
    id = localStorage.getItem("lab_device_id") || newId();
    localStorage.setItem("lab_device_id", id);
  } catch (err) { id = "blocked"; }
  send("streamlit:setComponentValue", {value: id, dataType: "json"});
});
send("streamlit:componentReady", {apiVersion: 1});
send("streamlit:setFrameHeight", {height: 0});
</script></body></html>"""


@st.cache_resource
def _device_component():
    path = tempfile.mkdtemp(prefix="lab_device_")
    with open(os.path.join(path, "index.html"), "w", encoding="utf-8") as f:
        f.write(DEVICE_HTML)
    return components.declare_component("lab_device_id", path=path)


def device_id():
    """Random ID kept in this browser. None while loading, 'blocked' if storage is unavailable."""
    return _device_component()(key="device", default=None)


DEVICE_USED = ("This device has already been used to mark another student in this session. "
               "Use your own phone or ask your teacher.")


def student_mark(sess, roll, pin, device=""):
    bad = "Roll number or PIN is incorrect."
    rows = q("SELECT * FROM students WHERE dept_id=? AND UPPER(roll)=UPPER(?)",
             (sess["dept_id"], roll.strip()))
    if not rows or not pin.strip():
        return False, bad
    s = rows[0]
    if recent_fails("student", s["id"]) >= MAX_FAILS:
        return False, f"Too many wrong attempts. Try again after {LOCK_MIN} minutes or ask your teacher."
    if not check_pw(pin.strip(), s["pin_hash"]):
        x("INSERT INTO attempts(kind,ref,ts) VALUES('student',?,?)", (s["id"], iso(now())))
        return False, bad
    clear_fails("student", s["id"])
    if sess["batch"] != "All" and s["batch"].lower() != sess["batch"].lower():
        return False, "This session is not for your batch."
    mine = q("SELECT 1 FROM attendance WHERE session_id=? AND student_id=?", (sess["id"], s["id"]))
    if mine:
        return True, f"You are already marked present, {s['name']}."
    if device and q("SELECT 1 FROM attendance WHERE session_id=? AND device_id=?", (sess["id"], device)):
        audit(None, "device_blocked", f"session {sess['id']}; roll {s['roll']}")
        return False, DEVICE_USED
    late_after = int(sess.get("late_after_min") or 0)
    mins_in = (now() - parse(sess["start_ts"])).total_seconds() / 60
    late = 1 if late_after and mins_in > late_after else 0
    with db() as c:
        cur = c.execute("INSERT INTO attendance(session_id,student_id,ts,method,late,device_id) "
                        "VALUES(?,?,?,'QR',?,?) ON CONFLICT DO NOTHING",
                        (sess["id"], s["id"], iso(now()), late, device))
        inserted = cur.rowcount
    if not inserted:   # a simultaneous submission got there first
        if q("SELECT 1 FROM attendance WHERE session_id=? AND student_id=?", (sess["id"], s["id"])):
            return True, f"You are already marked present, {s['name']}."
        return False, DEVICE_USED
    if late:
        return True, (f"Attendance marked for {s['name']}, but flagged as LATE "
                      f"({int(mins_in)} min after the session started). You may close this page.")
    return True, f"Attendance marked for {s['name']}. You may close this page."


def make_qr(url):
    buf = io.BytesIO()
    qrcode.make(url).save(buf, format="PNG")
    return buf.getvalue()


# ------------------------------------------------------------ student page
def student_page(sid, token):
    st.title("🔬 Lab Attendance")
    rows = q("""SELECT s.*, d.name AS dept, c.code, c.title AS ctitle
                FROM sessions s JOIN departments d ON d.id=s.dept_id
                JOIN courses c ON c.id=s.course_id WHERE s.id=?""", (sid,))
    # The QR code is checked when the page opens; the student then has SUBMIT_SEC to submit.
    key = f"scan_{sid}_{token}"
    if rows and key not in st.session_state and rot_valid(rows[0]["token"], token):
        st.session_state[key] = time.time()
    if not rows or time.time() - st.session_state.get(key, 0) > SUBMIT_SEC:
        st.error("This QR code is invalid or has expired. Please scan the code that is "
                 "currently shown on your teacher's screen.")
        return
    s = rows[0]
    st.markdown(f"**{s['dept']}** · {s['code']} {s['ctitle']}  \n"
                f"Experiment: **{s['topic']}** · Batch: {s['batch']}")
    if not scan_window_open(s):
        st.warning("Attendance for this session is closed. Please contact your teacher.")
        return
    late_after = int(s.get("late_after_min") or 0)
    if late_after:
        st.caption(f"Entries made more than {late_after} minutes after the session started are flagged as late.")
    enforce = bool(s.get("one_per_device"))
    device = device_id() if enforce else ""
    if enforce and device == "blocked":
        st.error("Your browser is blocking storage. Allow it (or leave private mode) and scan again, "
                 "or ask your teacher to mark you manually.")
        return
    st.caption(f"Submit within {SUBMIT_SEC // 60} minutes of scanning.")
    with st.form("mark"):
        roll = st.text_input("Roll number")
        pin = st.text_input("Your PIN", type="password")
        go = st.form_submit_button("Mark me present", type="primary")
    if go:
        if enforce and not device:
            st.warning("The page is still loading. Press the button again.")
            return
        ok, msg = student_mark(s, roll, pin, device)
        (st.success if ok else st.error)(msg)


# -------------------------------------------------------------- auth pages
def login_page():
    st.title("🔬 College Lab Attendance")
    depts = q("SELECT * FROM departments ORDER BY name")
    admin_label = "— Administration —"
    choice = st.selectbox("Department", [admin_label] + [d["name"] for d in depts])
    if choice == admin_label:
        users = q("SELECT * FROM users WHERE role='admin' AND active=1 ORDER BY name")
    else:
        did = next(d["id"] for d in depts if d["name"] == choice)
        users = q("SELECT * FROM users WHERE dept_id=? AND active=1 ORDER BY name", (did,))
    if not users:
        st.info("No staff accounts in this department yet. Ask the administrator.")
        return
    with st.form("login"):
        uid = st.selectbox("Teacher", [u["id"] for u in users],
                           format_func=lambda i: next(f"{u['name']} ({u['role']})" for u in users if u["id"] == i))
        pw = st.text_input("Password", type="password")
        go = st.form_submit_button("Log in", type="primary")
    if go:
        if recent_fails("user", uid) >= MAX_FAILS:
            st.error(f"Too many wrong attempts. Try again after {LOCK_MIN} minutes.")
            return
        u = next(u for u in users if u["id"] == uid)
        if check_pw(pw, u["pw_hash"]):
            clear_fails("user", uid)
            st.session_state.user = u
            audit(uid, "login")
            st.rerun()
        else:
            x("INSERT INTO attempts(kind,ref,ts) VALUES('user',?,?)", (uid, iso(now())))
            st.error("Incorrect password.")


def change_pw_form(forced=False):
    u = st.session_state.user
    st.subheader("Set a new password" if forced else "Change password")
    with st.form("chpw"):
        old = None if forced else st.text_input("Current password", type="password")
        p1 = st.text_input("New password (min 8 characters)", type="password")
        p2 = st.text_input("Confirm new password", type="password")
        go = st.form_submit_button("Save", type="primary")
    if go:
        if not forced and not check_pw(old, u["pw_hash"]):
            st.error("Current password is incorrect.")
        elif len(p1) < 8:
            st.error("Password must be at least 8 characters.")
        elif p1 != p2:
            st.error("Passwords do not match.")
        else:
            h = hash_pw(p1)
            x("UPDATE users SET pw_hash=?, must_change=0 WHERE id=?", (h, u["id"]))
            audit(u["id"], "password_change")
            u["pw_hash"], u["must_change"] = h, 0
            st.success("Password updated.")
            if forced:
                st.rerun()


def work_dept():
    u = st.session_state.user
    if u["dept_id"]:
        return u["dept_id"]
    depts = q("SELECT * FROM departments ORDER BY name")
    if not depts:
        st.warning("Create a department first (Administration page).")
        return None
    return st.sidebar.selectbox("Working department", [d["id"] for d in depts],
                                format_func=lambda i: dept_name(i), key="work_dept")


# ----------------------------------------------------------- teacher pages
def page_new_session():
    u = st.session_state.user
    dept = work_dept()
    if not dept:
        return
    st.header("Start a lab session")
    courses = q("SELECT * FROM courses WHERE dept_id=? ORDER BY code", (dept,))
    if not courses:
        st.info("No courses yet. A coordinator can add them under Setup.")
        return
    cmap = {c["id"]: f"{c['code']} · {c['title']}" for c in courses}
    course_id = st.selectbox("Course", list(cmap), format_func=cmap.get)
    exps = q("SELECT * FROM experiments WHERE course_id=? ORDER BY number, id", (course_id,))
    emap = {e["id"]: f"{e['number'] or ''} {e['title']}".strip() for e in exps}
    exp_id = st.selectbox("Experiment", [None] + list(emap),
                          format_func=lambda i: "Other (type below)" if i is None else emap[i])
    topic = emap[exp_id] if exp_id else st.text_input("Experiment / topic title")
    batches = dept_batches(dept)
    mine = teacher_batches(u["id"]) if u["role"] == "teacher" else []
    if mine:
        st.caption("You can run sessions for the batches assigned to you.")
    batch = st.selectbox("Batch", mine if mine else ["All"] + batches)

    d1, d2 = st.columns(2)
    sdate = d1.date_input("Session date", date.today(),
                          min_value=date.today() - timedelta(days=7), max_value=date.today())
    pick = d2.selectbox("Time slot", TIME_SLOTS + ["Custom"])
    slot = pick
    slot_ok = True
    if pick == "Custom":
        t1, t2 = st.columns(2)
        t_from = t1.time_input("Slot starts", dtime(9, 0))
        t_to = t2.time_input("Slot ends", dtime(11, 0))
        slot = f"{t_from:%H:%M} - {t_to:%H:%M}"
        slot_ok = t_to > t_from
    if sdate != date.today():
        st.caption("The QR code goes live as soon as you press the button; the chosen date and "
                   "slot are recorded on the session and in reports.")
    window = st.slider("Students can scan for (minutes)", 5, 60, 15)
    late_after = st.number_input("Flag entries as late after (minutes from start)", 1, window,
                                 min(5, window))
    one_dev = st.checkbox("Allow only one submission per device", value=True,
                          help="Stops one phone from marking several students.")
    st.caption("The session closes automatically when the scan window ends. You can also close it earlier.")
    if st.button("Start session & show QR", type="primary"):
        if not topic.strip():
            st.error("Please enter the experiment or topic title.")
            return
        if not slot_ok:
            st.error("The custom time slot must end after it starts.")
            return
        if mine and batch not in mine:
            st.error("This batch is not assigned to you.")
            return
        sid = x("INSERT INTO sessions(dept_id,course_id,experiment_id,topic,batch,teacher_id,"
                "start_ts,window_min,token,slot_date,slot,late_after_min,one_per_device) "
                "VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?)",
                (dept, course_id, exp_id, topic.strip(), batch, u["id"], iso(now()), window,
                 secrets.token_urlsafe(8), str(sdate), slot, int(late_after), int(one_dev)))
        audit(u["id"], "session_start", f"session {sid}; {sdate} {slot}")
        st.session_state.open_session = sid
        st.session_state.goto = "Session"
        st.rerun()


@st.fragment(run_every=10)
def qr_panel(sid, base):
    s = q("SELECT token, status, start_ts, window_min FROM sessions WHERE id=?", (sid,))[0]
    if s["status"] == "open":
        end = parse(s["start_ts"]) + timedelta(minutes=s["window_min"])
        if now() > end:   # time window over: close automatically and refresh the page
            auto_close_session(sid, end)
            st.rerun()
    if s["status"] != "open":
        st.caption("Session closed.")
        return
    st.image(make_qr(f"{base}/?s={sid}&t={current_rot(s['token'])}"), width=300)
    st.caption("This code changes every 30 seconds. Students must scan it live from the screen.")


@st.fragment(run_every=5)
def live_list(sid):
    rows = q('SELECT st.roll AS "Roll", st.name AS "Name", a.ts AS "Time", a.method AS "Method", '
             "CASE WHEN a.late=1 THEN 'Late' ELSE '' END AS \"Flag\" "
             "FROM attendance a JOIN students st ON st.id=a.student_id "
             "WHERE a.session_id=? ORDER BY a.ts", (sid,))
    m1, m2 = st.columns(2)
    m1.metric("Present", len(rows))
    m2.metric("Late", sum(r["Flag"] == "Late" for r in rows))
    if rows:
        st.dataframe(pd.DataFrame(rows), hide_index=True)
    else:
        st.caption("No scans yet.")


ATTEMPT_TYPES = ["Regular", "Repeat", "Makeup"]


def _txt(v):
    return "" if v is None or (isinstance(v, float) and pd.isna(v)) else str(v).strip()


def experiment_panel(s, u):
    """Per present student: performed Yes/No, date, marks or grade, CO, repeat/makeup flag, remarks."""
    sid = s["id"]
    present = q("SELECT st.id, st.roll, st.name FROM attendance a JOIN students st ON st.id=a.student_id "
                "WHERE a.session_id=? ORDER BY st.roll", (sid,))
    recs = {r["student_id"]: r for r in q("SELECT * FROM experiment_completion WHERE session_id=?", (sid,))}
    n_done = sum(1 for p in present if recs.get(p["id"], {}).get("performed") == 1)
    exp_co = ""
    if s["experiment_id"]:
        r = q("SELECT co FROM experiments WHERE id=?", (s["experiment_id"],))
        exp_co = (r[0]["co"] or "") if r else ""
    try:
        default_date = date.fromisoformat(s.get("slot_date") or s["start_ts"][:10])
    except ValueError:
        default_date = date.today()
    with st.expander(f"Experiment records · {n_done} of {len(present)} present performed it"):
        st.caption(f"Experiment: {s['topic']}. Record each present student's result, then save. "
                   "For a makeup, first add the student as present under 'Manual attendance changes'.")
        if not present:
            st.info("No students are marked present yet.")
            return
        everyone = st.checkbox("Treat students without a saved record as 'performed'", key=f"ec_all_{sid}")
        rows = []
        for p in present:
            r = recs.get(p["id"])
            pdate = default_date
            if r and r.get("perf_date"):
                try:
                    pdate = date.fromisoformat(r["perf_date"][:10])
                except ValueError:
                    pass
            rows.append({"Roll": p["roll"], "Name": p["name"],
                         "Performed": bool(r["performed"]) if r else everyone,
                         "Date": pdate,
                         "Marks": r["marks"] if r else None,
                         "Grade": (r.get("grade") or "") if r else "",
                         "CO": (r.get("co") or "") if r else exp_co,
                         "Type": (r.get("attempt_type") or "Regular") if r else "Regular",
                         "Remarks": (r.get("remarks") or "") if r else ""})
        df = pd.DataFrame(rows, index=[p["id"] for p in present])
        df["Marks"] = pd.to_numeric(df["Marks"])
        edited = st.data_editor(
            df, hide_index=True, disabled=["Roll", "Name"], key=f"ec_ed_{sid}_{int(everyone)}",
            column_config={
                "Performed": st.column_config.CheckboxColumn("Performed (Yes/No)"),
                "Date": st.column_config.DateColumn("Date performed"),
                "Marks": st.column_config.NumberColumn("Marks", min_value=0.0, step=0.5),
                "Grade": st.column_config.TextColumn("Grade"),
                "CO": st.column_config.TextColumn("CO mapping"),
                "Type": st.column_config.SelectboxColumn("Regular / Repeat / Makeup",
                                                         options=ATTEMPT_TYPES, required=True),
                "Remarks": st.column_config.TextColumn("Remarks")})
        why = st.text_input("Reason (required when changing a saved record)", key=f"ec_why_{sid}")
        if st.button("Save experiment records", key=f"ec_save_{sid}"):
            same = lambda a, b: _txt(None if pd.isna(a) else a) == _txt(None if pd.isna(b) else b)
            changed = [i for i in edited.index
                       if i not in recs or any(not same(df.at[i, k], edited.at[i, k]) for k in df.columns)]
            amended = [i for i in changed if i in recs]
            if amended and not why.strip():
                st.error("Enter a reason for changing saved records.")
                return
            if not changed:
                st.info("Nothing has changed.")
                return
            with db() as c:
                for i, r in edited.loc[changed].iterrows():
                    d = r["Date"]
                    marks = None if pd.isna(r["Marks"]) else float(r["Marks"])
                    c.execute(
                        "INSERT INTO experiment_completion(dept_id,session_id,experiment_id,course_id,"
                        "student_id,teacher_id,completed_ts,remarks,performed,perf_date,marks,grade,co,"
                        "attempt_type,verified_by) VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?) "
                        "ON CONFLICT(session_id,student_id) DO UPDATE SET teacher_id=excluded.teacher_id, "
                        "completed_ts=excluded.completed_ts, remarks=excluded.remarks, "
                        "performed=excluded.performed, perf_date=excluded.perf_date, marks=excluded.marks, "
                        "grade=excluded.grade, co=excluded.co, attempt_type=excluded.attempt_type, "
                        "verified_by=excluded.verified_by",
                        (s["dept_id"], sid, s["experiment_id"], s["course_id"], int(i), u["id"],
                         iso(now()), _txt(r["Remarks"]), 1 if r["Performed"] else 0,
                         "" if d is None or pd.isna(d) else str(d)[:10], marks, _txt(r["Grade"]),
                         _txt(r["CO"]), r["Type"] if r["Type"] in ATTEMPT_TYPES else "Regular", u["id"]))
            n_perf = int(edited["Performed"].sum())
            audit(u["id"], "experiment_completion",
                  f"session {sid}; saved rolls: {', '.join(edited.loc[changed, 'Roll'])}; "
                  f"{n_perf} of {len(edited)} performed", why)
            if s["status"] == "closed":
                archive_session(sid)   # keep the Backblaze record in step
            st.session_state.flash = ("success", f"Experiment records saved: {n_perf} of {len(edited)} "
                                                 "present students performed it.")
            st.rerun()


def page_session():
    u = st.session_state.user
    dept = work_dept()
    if not dept:
        return
    st.header("Session")
    flash = st.session_state.pop("flash", None)
    if flash:
        (st.success if flash[0] == "success" else st.warning)(flash[1])
    sql = ("SELECT s.*, c.code FROM sessions s JOIN courses c ON c.id=s.course_id "
           "WHERE s.dept_id=?")
    args = [dept]
    if u["role"] == "teacher":
        sql += " AND s.teacher_id=?"
        args.append(u["id"])
    rows = q(sql + " ORDER BY s.id DESC LIMIT 40", args)
    if not rows:
        st.info("No sessions yet. Start one from 'New session'.")
        return
    ids = [r["id"] for r in rows]
    default = st.session_state.get("open_session")
    sid = st.selectbox("Session", ids, index=ids.index(default) if default in ids else 0,
                       format_func=lambda i: next(
                           f"#{r['id']} · {r.get('slot_date') or r['start_ts'][:10]} "
                           f"{r.get('slot') or r['start_ts'][11:16]} · {r['code']} · {r['topic']} · "
                           f"{r['batch']} · {r['status']}" for r in rows if r["id"] == i))
    s = next(r for r in rows if r["id"] == sid)

    if s["status"] == "open":
        base = get_setting("base_url", default_url()).rstrip("/")
        left, right = st.columns([1, 1.4])
        with left:
            qr_panel(sid, base)
        with right:
            end = parse(s["start_ts"]) + timedelta(minutes=s["window_min"])
            if now() <= end:
                st.success(f"Scanning open for {max(1, int((end - now()).total_seconds() // 60))} more min")
            else:
                st.warning("Scan window ended. Extend it, or add students manually below.")
            if "localhost" in base:
                st.caption("⚠️ The app address is still 'localhost'. Phones cannot open it. "
                           "Set the real address under Administration → App address.")
            c1, c2 = st.columns(2)
            if c1.button("Extend 10 minutes"):
                x("UPDATE sessions SET window_min=window_min+10 WHERE id=?", (sid,))
                audit(u["id"], "session_extend", f"session {sid}; +10 min")
                st.rerun()
            if c2.button("Close & submit attendance", type="primary"):
                x("UPDATE sessions SET status='closed', closed_ts=? WHERE id=?", (iso(now()), sid))
                audit(u["id"], "session_close", f"session {sid}")
                ok, msg = archive_session(sid)
                st.session_state.flash = (
                    ("success", "Attendance submitted and the record was saved to Backblaze.") if ok else
                    ("warning", f"Attendance submitted. The Backblaze copy is pending ({msg}). "
                                "An admin can retry from Administration."))
                st.rerun()
    else:
        if s.get("auto_closed"):
            st.info(f"Closed automatically at {s['closed_ts']} when the scan window ended. "
                    "Changes now need a reason and are logged.")
            why = st.text_input("Reason for reopening", key=f"reopen_why_{sid}")
            if st.button("Reopen for 10 more minutes"):
                if not why.strip():
                    st.error("A reason is required to reopen a session.")
                    st.stop()
                used = int((now() - parse(s["start_ts"])).total_seconds() // 60) + 1
                x("UPDATE sessions SET status='open', closed_ts=NULL, archived_ts=NULL, auto_closed=0, "
                  "window_min=? WHERE id=?", (used + 10, sid))
                audit(u["id"], "session_reopen", f"session {sid}", why)
                st.rerun()
        else:
            st.info(f"Closed at {s['closed_ts']}. Changes now need a reason and are logged.")

    live_list(sid)
    experiment_panel(s, u)

    with st.expander("Manual attendance changes"):
        sts = q("SELECT id, roll, name FROM students WHERE dept_id=? "
                + ("" if s["batch"] == "All" else "AND LOWER(batch)=LOWER(?) ") + "ORDER BY roll",
                (dept,) if s["batch"] == "All" else (dept, s["batch"]))
        present = {r["student_id"] for r in q("SELECT student_id FROM attendance WHERE session_id=?", (sid,))}
        label = {r["id"]: f"{r['roll']} · {r['name']}" for r in sts}
        add = st.multiselect("Mark present", [i for i in label if i not in present], format_func=label.get)
        rem = st.multiselect("Remove from present", [i for i in label if i in present], format_func=label.get)
        late_ids = {r["student_id"] for r in q("SELECT student_id FROM attendance WHERE session_id=? "
                                                "AND late=1", (sid,))}
        clr = st.multiselect("Override: clear the late flag", [i for i in label if i in late_ids],
                             format_func=label.get)
        reason = st.text_input("Reason" + (" (required, session is closed)" if s["status"] == "closed" else ""))
        if st.button("Apply changes"):
            if s["status"] == "closed" and not reason.strip():
                st.error("A reason is required to change a closed session.")
            elif add or rem or clr:
                with db() as c:
                    for i in clr:
                        c.execute("UPDATE attendance SET late=0 WHERE session_id=? AND student_id=?", (sid, i))
                    for i in add:
                        c.execute("INSERT INTO attendance(session_id,student_id,ts,method) "
                                  "VALUES(?,?,?,'Manual') ON CONFLICT DO NOTHING", (sid, i, iso(now())))
                    for i in rem:
                        c.execute("DELETE FROM attendance WHERE session_id=? AND student_id=?", (sid, i))
                        c.execute("DELETE FROM experiment_completion WHERE session_id=? AND student_id=?",
                                  (sid, i))
                rolls = {r["id"]: r["roll"] for r in sts}
                names = lambda ids: ", ".join(rolls[i] for i in ids) or "none"
                audit(u["id"], "manual_edit", f"session {sid}; added: {names(add)}; removed: {names(rem)}; "
                                              f"late cleared: {names(clr)}", reason)
                if s["status"] == "closed":
                    archive_session(sid)   # keep the Backblaze record in step
                st.rerun()

    with st.expander("Edit history (who changed what, and why)"):
        hist = q('SELECT a.ts AS "Time", COALESCE(u.name, \'System\') AS "By", a.action AS "Action", '
                 'a.detail AS "Detail", a.reason AS "Reason" FROM audit_log a LEFT JOIN users u ON u.id=a.user_id '
                 "WHERE a.detail=? OR a.detail LIKE ? ORDER BY a.id", (f"session {sid}", f"session {sid};%"))
        if hist:
            st.dataframe(pd.DataFrame(hist), hide_index=True)
        else:
            st.caption("No logged actions yet.")


def page_students():
    u = st.session_state.user
    dept = work_dept()
    if not dept:
        return
    st.header(f"Students · {dept_name(dept)}")
    rows = q('SELECT roll AS "Roll", name AS "Name", programme AS "Programme", semester AS "Semester", '
             'batch AS "Batch" FROM students WHERE dept_id=? ORDER BY batch, roll', (dept,))
    if rows:
        df = pd.DataFrame(rows)
        b = st.selectbox("Filter by batch", ["All"] + sorted(set(df["Batch"])))
        st.dataframe(df if b == "All" else df[df["Batch"] == b], hide_index=True)
    else:
        st.info("No students yet.")
    if u["role"] == "teacher":
        return
    t_imp, t_add, t_pin = st.tabs(["Import from file", "Add one student", "Reset a PIN"])
    with t_imp:
        st.caption("CSV or Excel with columns: Roll, Name, and optionally Programme, Semester, Batch. "
                   "Existing roll numbers are updated; new students get a PIN.")
        f = st.file_uploader("Student list", type=["csv", "xlsx"])
        if f and st.button("Import", type="primary"):
            try:
                added, upd = import_students(dept, read_table(f))
                st.session_state.new_pins = pd.DataFrame(added)
                audit(u["id"], "students_import", f"{len(added)} added, {upd} updated")
                st.success(f"{len(added)} added, {upd} updated.")
            except Exception as e:
                st.error(str(e))
    with t_add:
        with st.form("addstu", clear_on_submit=True):
            c1, c2 = st.columns(2)
            roll, nm = c1.text_input("Roll number"), c2.text_input("Name")
            prog, sem, bat = c1.text_input("Programme"), c2.text_input("Semester"), c1.text_input("Batch")
            go = st.form_submit_button("Add")
        if go:
            if not roll.strip() or not nm.strip():
                st.error("Roll number and name are required.")
            else:
                try:
                    added, _ = import_students(dept, pd.DataFrame(
                        [{"roll": roll, "name": nm, "programme": prog, "semester": sem, "batch": bat}]))
                    st.session_state.new_pins = pd.DataFrame(added)
                    st.success("Saved.")
                except Exception as e:
                    st.error(str(e))
    with t_pin:
        sts = q("SELECT id, roll, name FROM students WHERE dept_id=? ORDER BY roll", (dept,))
        if sts:
            sid = st.selectbox("Student", [r["id"] for r in sts], format_func=lambda i: next(
                f"{r['roll']} · {r['name']}" for r in sts if r["id"] == i))
            if st.button("Generate new PIN"):
                pin = new_pin()
                x("UPDATE students SET pin_hash=? WHERE id=?", (hash_pw(pin, 4), sid))
                clear_fails("student", sid)
                audit(u["id"], "pin_reset", f"student {sid}")
                st.success(f"New PIN: **{pin}** (shown only now)")
    pins = st.session_state.get("new_pins")
    if pins is not None and len(pins):
        st.warning("PIN sheet: PINs are stored encrypted and cannot be shown again. Download now.")
        st.dataframe(pins, hide_index=True)
        st.download_button("Download PIN sheet (CSV)", pins.to_csv(index=False).encode(),
                           "pin_sheet.csv", "text/csv")


def page_reports():
    dept = work_dept()
    if not dept:
        return
    st.header(f"Reports · {dept_name(dept)}")
    t_att, t_exp, t_dept, t_sem = st.tabs(
        ["Attendance", "Experiment completion", "Department summary", "Semester report (NAAC)"])
    with t_att:
        attendance_report(dept)
    with t_exp:
        experiment_report(dept)
    with t_dept:
        department_summary(dept)
    with t_sem:
        semester_report(dept)


XLSX = "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet"
ATT_COLS = ["Roll", "Name", "Batch", "Sessions held", "Present", "Late arrivals", "Attendance %", "Status"]


def excel_bytes(sheets):
    """sheets: list of (sheet name, DataFrame)."""
    buf = io.BytesIO()
    with pd.ExcelWriter(buf, engine="openpyxl") as w:
        for name, df in sheets:
            df.to_excel(w, sheet_name=name[:31], index=False)
    return buf.getvalue()


def _pdf_fonts():
    from reportlab.pdfbase import pdfmetrics
    from reportlab.pdfbase.ttfonts import TTFont
    for reg, bold in [("/usr/share/fonts/truetype/dejavu/DejaVuSans.ttf",
                       "/usr/share/fonts/truetype/dejavu/DejaVuSans-Bold.ttf"),
                      ("/usr/share/fonts/dejavu/DejaVuSans.ttf", "/usr/share/fonts/dejavu/DejaVuSans-Bold.ttf")]:
        if os.path.exists(reg) and os.path.exists(bold):
            try:
                pdfmetrics.registerFont(TTFont("LabFont", reg))
                pdfmetrics.registerFont(TTFont("LabFont-Bold", bold))
                return "LabFont", "LabFont-Bold"
            except Exception:
                pass
    return "Helvetica", "Helvetica-Bold"


def pdf_bytes(title, meta, sections, signatories=None):
    """A4 landscape PDF: title, meta lines, one table per (heading, DataFrame), optional signatory block."""
    from reportlab.lib import colors
    from reportlab.lib.pagesizes import A4, landscape
    from reportlab.lib.styles import ParagraphStyle
    from reportlab.lib.units import mm
    from reportlab.platypus import KeepTogether, Paragraph, SimpleDocTemplate, Spacer, Table, TableStyle
    f, fb = _pdf_fonts()
    esc = lambda v: xml_escape(_txt(v))
    h1 = ParagraphStyle("h1", fontName=fb, fontSize=15, leading=18, spaceAfter=4)
    h2 = ParagraphStyle("h2", fontName=fb, fontSize=11, leading=14, spaceBefore=10, spaceAfter=4)
    body = ParagraphStyle("body", fontName=f, fontSize=8.5, leading=11)
    cell = ParagraphStyle("cell", fontName=f, fontSize=7.5, leading=9)
    cellb = ParagraphStyle("cellb", parent=cell, fontName=fb)
    buf = io.BytesIO()
    page = landscape(A4)
    doc = SimpleDocTemplate(buf, pagesize=page, leftMargin=12 * mm, rightMargin=12 * mm,
                            topMargin=12 * mm, bottomMargin=14 * mm, title=title)

    def footer(canv, d):
        canv.saveState()
        canv.setFont(f, 7)
        canv.drawString(12 * mm, 8 * mm, f"Generated {iso(now())}")
        canv.drawRightString(page[0] - 12 * mm, 8 * mm, f"Page {d.page}")
        canv.restoreState()

    story = [Paragraph(esc(title), h1)] + [Paragraph(esc(m), body) for m in meta]
    for heading, df in sections:
        story.append(Paragraph(esc(heading), h2))
        if df is None or df.empty:
            story.append(Paragraph("No data.", body))
            continue
        cols = list(df.columns)
        data = [[Paragraph(esc(c), cellb) for c in cols]]
        for row in df.itertuples(index=False):
            data.append([Paragraph(esc(v), cell) for v in row])
        lens = [max([len(str(c))] + [min(len(_txt(v)), 40) for v in df.iloc[:, j]]) + 2
                for j, c in enumerate(cols)]
        widths = [doc.width * n / sum(lens) for n in lens]
        t = Table(data, colWidths=widths, repeatRows=1)
        t.setStyle(TableStyle([("BACKGROUND", (0, 0), (-1, 0), colors.HexColor("#E8ECF1")),
                               ("GRID", (0, 0), (-1, -1), 0.25, colors.grey),
                               ("VALIGN", (0, 0), (-1, -1), "TOP"),
                               ("ROWBACKGROUNDS", (0, 1), (-1, -1),
                                [colors.white, colors.HexColor("#F7F8FA")])]))
        story.append(t)
    if signatories:
        sig = Table([[[Paragraph("______________________________", body),
                       Paragraph(esc(nm) or "&nbsp;", ParagraphStyle("sn", parent=body, fontName=fb)),
                       Paragraph(esc(lab), body), Paragraph("Date:", body)]
                      for lab, nm in signatories]], colWidths=[doc.width / len(signatories)] * len(signatories))
        sig.setStyle(TableStyle([("VALIGN", (0, 0), (-1, -1), "TOP")]))
        story.append(KeepTogether([Spacer(1, 22 * mm), sig]))
    doc.build(story, onFirstPage=footer, onLaterPages=footer)
    return buf.getvalue()


def pdf_export(key, filename, title, meta, sections, signatories=None):
    """Prepare-then-download PDF (the file is only built when asked for)."""
    sig = hashlib.md5((title + "|".join(meta) + str(signatories)
                       + "|".join(h + d.to_csv(index=False) for h, d in sections)).encode()).hexdigest()
    if st.button("Prepare PDF", key=f"pdfb_{key}"):
        try:
            st.session_state[f"pdf_{key}"] = (sig, pdf_bytes(title, meta, sections, signatories))
        except ImportError:
            st.error("PDF export needs the 'reportlab' package. Add it to requirements.txt.")
    got = st.session_state.get(f"pdf_{key}")
    if got and got[0] == sig:
        st.download_button("Download PDF", got[1], filename, "application/pdf", key=f"pdfd_{key}")


def calc_attendance(dept, course_ids, batch, d_from, d_to, thr, stu=None):
    """Closed sessions in the range for the given courses (None = all) -> (sessions, students, summary)."""
    sql = ("SELECT * FROM sessions WHERE dept_id=? AND status='closed' "
           "AND COALESCE(NULLIF(slot_date,''), LEFT(start_ts,10)) BETWEEN ? AND ?")
    args = [dept, str(d_from), str(d_to)]
    if course_ids is not None:
        if not course_ids:
            return [], [], pd.DataFrame(columns=ATT_COLS)
        sql += " AND course_id IN (%s)" % ",".join("?" * len(course_ids))
        args += list(course_ids)
    sess = q(sql + " ORDER BY start_ts", args)
    if batch != "All":
        sess = [x_ for x_ in sess if x_["batch"] in ("All", batch)]
    if stu is None:
        stu = q("SELECT * FROM students WHERE dept_id=? " + ("" if batch == "All" else "AND LOWER(batch)=LOWER(?) ")
                + "ORDER BY batch, roll", (dept,) if batch == "All" else (dept, batch))
    arows = []
    if sess:
        arows = q("SELECT session_id, student_id, late FROM attendance WHERE session_id IN (%s)"
                  % ",".join("?" * len(sess)), [x_["id"] for x_ in sess])
    marks = {(a_["session_id"], a_["student_id"]) for a_ in arows}
    late_marks = {(a_["session_id"], a_["student_id"]) for a_ in arows if a_["late"]}
    rows = []
    for r in stu:
        mine = [x_ for x_ in sess if x_["batch"] == "All" or x_["batch"].lower() == r["batch"].lower()]
        pres = sum((x_["id"], r["id"]) in marks for x_ in mine)
        pct = round(100 * pres / len(mine), 1) if mine else 0.0
        rows.append({"Roll": r["roll"], "Name": r["name"], "Batch": r["batch"],
                     "Sessions held": len(mine), "Present": pres,
                     "Late arrivals": sum((x_["id"], r["id"]) in late_marks for x_ in mine),
                     "Attendance %": pct, "Status": "Below threshold" if mine and pct < thr else "OK"})
    return sess, stu, pd.DataFrame(rows, columns=ATT_COLS)


def _avg_pct(df):
    held = df[df["Sessions held"] > 0]
    return round(float(held["Attendance %"].mean()), 1) if len(held) else 0.0


def batch_summary(sdf):
    rows = [{"Batch": b or "(none)", "Students": len(g), "Avg attendance %": _avg_pct(g),
             "Below threshold": int((g["Status"] == "Below threshold").sum())} for b, g in sdf.groupby("Batch")]
    return pd.DataFrame(rows, columns=["Batch", "Students", "Avg attendance %", "Below threshold"])


def attendance_report(dept):
    courses = q("SELECT * FROM courses WHERE dept_id=? ORDER BY code", (dept,))
    if not courses:
        st.info("No courses yet.")
        return
    cmap = {c["id"]: f"{c['code']} · {c['title']}" for c in courses}
    batches = dept_batches(dept)
    c1, c2, c3, c4 = st.columns(4)
    course_id = c1.selectbox("Course", list(cmap), format_func=cmap.get)
    batch = c2.selectbox("Batch", ["All"] + batches)
    d_from = c3.date_input("From", date.today() - timedelta(days=120))
    d_to = c4.date_input("To", date.today())
    thr = st.number_input("Defaulter threshold (%)", 0, 100, 75)
    st.caption("Only closed (submitted) sessions are counted.")

    sess, stu, sdf = calc_attendance(dept, [course_id], batch, d_from, d_to, thr)
    if not sess or not stu:
        st.info("No closed sessions or students match these filters.")
        return
    dfl = sdf[sdf["Status"] == "Below threshold"]
    m1, m2, m3 = st.columns(3)
    m1.metric("Sessions counted", len(sess))
    m2.metric("Students", len(sdf))
    m3.metric("Below threshold", len(dfl))
    bsum = batch_summary(sdf)
    crows = []
    for c in courses:
        s2, _, d2 = calc_attendance(dept, [c["id"]], batch, d_from, d_to, thr, stu=stu)
        if s2:
            crows.append({"Course": cmap[c["id"]], "Sessions held": len(s2), "Avg attendance %": _avg_pct(d2),
                          "Below threshold": int((d2["Status"] == "Below threshold").sum())})
    csum = pd.DataFrame(crows, columns=["Course", "Sessions held", "Avg attendance %", "Below threshold"])
    t_stu, t_def, t_bat, t_crs = st.tabs(["By student", "Defaulters", "By batch", "By course"])
    with t_stu:
        st.dataframe(sdf, hide_index=True)
    with t_def:
        if len(dfl):
            st.dataframe(dfl, hide_index=True)
        else:
            st.success("No student is below the threshold.")
    with t_bat:
        st.dataframe(bsum, hide_index=True)
    with t_crs:
        st.dataframe(csum, hide_index=True)
    detail = pd.DataFrame(q(
        'SELECT s.id AS "Session", COALESCE(NULLIF(s.slot_date,\'\'), LEFT(s.start_ts,10)) AS "Date", '
        's.slot AS "Slot", s.topic AS "Experiment", s.batch AS "Batch", '
        'st.roll AS "Roll", st.name AS "Name", a.method AS "Method", a.ts AS "Time", '
        "CASE WHEN a.late=1 THEN 'Yes' ELSE '' END AS \"Late\" FROM attendance a "
        "JOIN sessions s ON s.id=a.session_id JOIN students st ON st.id=a.student_id "
        "WHERE s.id IN (%s) ORDER BY s.start_ts, st.roll" % ",".join("?" * len(sess)),
        [x_["id"] for x_ in sess]))
    about = pd.DataFrame({"Item": ["Report", "Department", "Course", "Batch", "From", "To", "Threshold (%)",
                                   "Sessions counted", "Generated"],
                          "Value": ["Lab attendance", dept_name(dept), cmap[course_id], batch, str(d_from),
                                    str(d_to), thr, len(sess), iso(now())]})
    base = f"attendance_{dept_name(dept)}_{d_from}_{d_to}"
    st.download_button("Download Excel report",
                       excel_bytes([("About", about), ("Summary", sdf), ("Defaulters", dfl),
                                    ("By batch", bsum), ("By course", csum), ("Detail", detail)]),
                       base + ".xlsx", XLSX)
    pdf_export("att", base + ".pdf", "Lab Attendance Report",
               [f"Department: {dept_name(dept)}", f"Course: {cmap[course_id]}  ·  Batch: {batch}",
                f"Period: {d_from} to {d_to}  ·  Defaulter threshold: {thr}%  ·  Sessions counted: {len(sess)}"],
               [("Defaulters (below threshold)", dfl), ("By batch", bsum), ("By course", csum),
                ("Student-wise attendance", sdf)])


def department_summary(dept):
    name = dept_name(dept)
    c1, c2, c3 = st.columns(3)
    d_from = c1.date_input("From", date.today() - timedelta(days=120), key="ds_from")
    d_to = c2.date_input("To", date.today(), key="ds_to")
    thr = c3.number_input("Defaulter threshold (%)", 0, 100, 75, key="ds_thr")
    df, n_sess = dept_attendance(dept, name, d_from, d_to, thr)
    if df.empty:
        st.info("No students in this department yet.")
        return
    rng = (str(d_from), str(d_to))
    comp = q("SELECT COUNT(*) AS n FROM experiment_completion WHERE dept_id=? AND performed=1 AND "
             "COALESCE(NULLIF(perf_date,''), LEFT(completed_ts,10)) BETWEEN ? AND ?", (dept, *rng))[0]["n"]
    below = df[df["Status"] == "Below threshold"]
    m1, m2, m3, m4, m5 = st.columns(5)
    m1.metric("Students", len(df))
    m2.metric("Sessions held", n_sess)
    m3.metric("Avg attendance", f"{_avg_pct(df)}%")
    m4.metric("Below threshold", len(below))
    m5.metric("Experiments performed", comp)
    courses = q("SELECT * FROM courses WHERE dept_id=? ORDER BY code", (dept,))
    allstu = q("SELECT * FROM students WHERE dept_id=? ORDER BY batch, roll", (dept,))
    planned = {r["course_id"]: r["n"] for r in q(
        "SELECT course_id, COUNT(*) AS n FROM experiments GROUP BY course_id")}
    done = {r["course_id"]: r["n"] for r in q(
        "SELECT course_id, COUNT(*) AS n FROM experiment_completion WHERE dept_id=? AND performed=1 AND "
        "COALESCE(NULLIF(perf_date,''), LEFT(completed_ts,10)) BETWEEN ? AND ? GROUP BY course_id",
        (dept, *rng))}
    crows = []
    for c in courses:
        s2, _, d2 = calc_attendance(dept, [c["id"]], "All", d_from, d_to, thr, stu=allstu)
        crows.append({"Course": f"{c['code']} · {c['title']}", "Programme": c.get("programme") or "",
                      "Semester": c.get("semester") or "", "Sessions held": len(s2),
                      "Avg attendance %": _avg_pct(d2) if s2 else 0.0,
                      "Below threshold": int((d2["Status"] == "Below threshold").sum()) if s2 else 0,
                      "Experiments planned": planned.get(c["id"], 0),
                      "Student completions": done.get(c["id"], 0)})
    csum = pd.DataFrame(crows)
    bsum = batch_summary(df)
    st.subheader("By course")
    st.dataframe(csum, hide_index=True)
    st.subheader("By batch")
    st.dataframe(bsum, hide_index=True)
    st.subheader("Defaulters")
    if len(below):
        st.dataframe(below.drop(columns="Department"), hide_index=True)
    else:
        st.success("No student is below the threshold.")
    about = pd.DataFrame({"Item": ["Report", "Department", "From", "To", "Threshold (%)", "Generated"],
                          "Value": ["Department summary", name, str(d_from), str(d_to), thr, iso(now())]})
    base = f"department_summary_{name}_{d_from}_{d_to}"
    st.download_button("Download Excel", excel_bytes([("About", about), ("By course", csum), ("By batch", bsum),
                                                      ("Defaulters", below), ("All students", df)]),
                       base + ".xlsx", XLSX)
    pdf_export("dept", base + ".pdf", f"Department Summary · {name}",
               [f"Period: {d_from} to {d_to}  ·  Threshold: {thr}%",
                f"Students: {len(df)}  ·  Sessions held: {n_sess}  ·  Average attendance: {_avg_pct(df)}%  ·  "
                f"Below threshold: {len(below)}  ·  Experiments performed: {comp}"],
               [("By course", csum), ("By batch", bsum), ("Defaulters", below.drop(columns="Department"))])


def semester_report(dept):
    """NAAC-ready report for one programme and semester, with date range and signatory block."""
    name = dept_name(dept)
    progs = [r["name"] for r in q("SELECT name FROM programmes WHERE dept_id=? ORDER BY name", (dept,))]
    sems = [r["name"] for r in q("SELECT name FROM semesters WHERE dept_id=? ORDER BY LENGTH(name), name",
                                 (dept,))]
    if not progs or not sems:
        st.info("Add programmes and semesters under Setup, and link courses and students to them first.")
        return
    c1, c2, c3 = st.columns(3)
    prog = c1.selectbox("Programme", progs, key="sr_prog")
    sem = c2.selectbox("Semester", sems, key="sr_sem")
    batch = c3.selectbox("Batch", ["All"] + dept_batches(dept), key="sr_batch")
    c4, c5, c6, c7 = st.columns(4)
    d_from = c4.date_input("From", date.today() - timedelta(days=120), key="sr_from")
    d_to = c5.date_input("To", date.today(), key="sr_to")
    thr = c6.number_input("Defaulter threshold (%)", 0, 100, 75, key="sr_thr")
    y = date.today().year if date.today().month >= 6 else date.today().year - 1
    acad = c7.text_input("Academic year", f"{y}-{str(y + 1)[2:]}", key="sr_acad")
    college = st.text_input("Institution name", get_setting("college_name", ""), key="sr_college")
    st.markdown("**Signatory block**")
    labels = [("Lab Coordinator", "sig_coord"), ("Head of Department", "sig_hod"), ("Principal", "sig_principal")]
    sc = st.columns(3)
    sig_names = [col.text_input(lab, get_setting(f"{k}_{dept}", ""), key=f"sr_{k}_{dept}")
                 for col, (lab, k) in zip(sc, labels)]
    if st.button("Remember signatory names", key="sr_save_sig"):
        for (lab, k), nm in zip(labels, sig_names):
            set_setting(f"{k}_{dept}", nm.strip())
        st.success("Saved.")

    cs = q("SELECT * FROM courses WHERE dept_id=? AND LOWER(programme)=LOWER(?) AND LOWER(semester)=LOWER(?) "
           "ORDER BY code", (dept, prog, sem))
    if not cs:
        st.info("No courses are linked to this programme and semester. Set the programme and semester "
                "on courses under Setup → Courses.")
        return
    stu = q("SELECT * FROM students WHERE dept_id=? AND LOWER(programme)=LOWER(?) AND LOWER(semester)=LOWER(?) "
            + ("" if batch == "All" else "AND LOWER(batch)=LOWER(?) ") + "ORDER BY batch, roll",
            (dept, prog, sem) if batch == "All" else (dept, prog, sem, batch))
    if not stu:
        st.info("No students have this programme and semester.")
        return
    cids = [c["id"] for c in cs]
    sess, _, sdf = calc_attendance(dept, cids, batch, d_from, d_to, thr, stu=stu)
    ph = ",".join("?" * len(cids))
    exps = q(f"SELECT id, course_id, number, title FROM experiments WHERE course_id IN ({ph}) "
             "ORDER BY course_id, number, id", cids)
    code_of = {c["id"]: c["code"] for c in cs}
    elabel = {e["id"]: f"{code_of[e['course_id']]} " + (f"E{e['number']}" if e["number"] else e["title"])
              for e in exps}
    sid_set = {r["id"] for r in stu}
    got = {}
    for r in q(f"SELECT student_id, experiment_id FROM experiment_completion WHERE performed=1 AND "
               f"course_id IN ({ph}) AND experiment_id IS NOT NULL AND "
               "COALESCE(NULLIF(perf_date,''), LEFT(completed_ts,10)) BETWEEN ? AND ?",
               cids + [str(d_from), str(d_to)]):
        if r["student_id"] in sid_set:
            got.setdefault(r["student_id"], set()).add(r["experiment_id"])
    by_roll = {r["roll"]: r["id"] for r in stu}
    done_n, pend_n, pend_txt, pct = [], [], [], []
    for roll in sdf["Roll"]:
        mine = got.get(by_roll[roll], set()) & set(elabel)
        pend = [lab for e, lab in elabel.items() if e not in mine]
        done_n.append(len(mine))
        pend_n.append(len(pend))
        pend_txt.append(", ".join(pend))
        pct.append(round(100 * len(mine) / len(elabel), 1) if elabel else 0.0)
    sdf = sdf.assign(**{"Experiments done": done_n, "Experiments planned": len(elabel),
                        "Experiment completion %": pct, "Pending": pend_n, "Pending experiments": pend_txt})
    crows = []
    for c in cs:
        s2 = [x_ for x_ in sess if x_["course_id"] == c["id"]]
        _, _, d2 = calc_attendance(dept, [c["id"]], batch, d_from, d_to, thr, stu=stu)
        ce = [e["id"] for e in exps if e["course_id"] == c["id"]]
        comp = [round(100 * len(got.get(i, set()) & set(ce)) / len(ce), 1) for i in sid_set] if ce else []
        crows.append({"Course code": c["code"], "Course title": c["title"], "Experiments planned": len(ce),
                      "Sessions held": len(s2), "Avg attendance %": _avg_pct(d2) if s2 else 0.0,
                      "Below threshold": int((d2["Status"] == "Below threshold").sum()) if s2 else 0,
                      "Avg experiment completion %": round(sum(comp) / len(comp), 1) if comp else 0.0})
    csum = pd.DataFrame(crows)
    dfl = sdf[sdf["Status"] == "Below threshold"]
    pend_df = sdf[sdf["Pending"] > 0][["Roll", "Name", "Batch", "Pending", "Pending experiments"]]
    recs = pd.DataFrame(q(
        f'SELECT st.roll AS "Roll", st.name AS "Name", c.code AS "Course", s.topic AS "Experiment", '
        "CASE WHEN ec.performed=1 THEN 'Yes' ELSE 'No' END AS \"Performed\", "
        'COALESCE(NULLIF(ec.perf_date,\'\'), LEFT(ec.completed_ts,10)) AS "Date", ec.marks AS "Marks", '
        'ec.grade AS "Grade", ec.co AS "CO", ec.attempt_type AS "Type", ec.remarks AS "Remarks", '
        'v.name AS "Verified by" '
        "FROM experiment_completion ec JOIN students st ON st.id=ec.student_id "
        "JOIN sessions s ON s.id=ec.session_id JOIN courses c ON c.id=ec.course_id "
        "LEFT JOIN users v ON v.id=ec.verified_by "
        f"WHERE ec.course_id IN ({ph}) AND COALESCE(NULLIF(ec.perf_date,''), LEFT(ec.completed_ts,10)) "
        "BETWEEN ? AND ? ORDER BY st.roll, c.code, s.start_ts", cids + [str(d_from), str(d_to)]))
    if len(recs) and batch != "All":
        recs = recs[recs["Roll"].isin(set(sdf["Roll"]))]

    m1, m2, m3, m4 = st.columns(4)
    m1.metric("Courses", len(cs))
    m2.metric("Students", len(sdf))
    m3.metric("Sessions held", len(sess))
    m4.metric("Below threshold", len(dfl))
    st.subheader("Course-wise summary")
    st.dataframe(csum, hide_index=True)
    st.subheader("Student-wise")
    st.dataframe(sdf, hide_index=True)
    st.subheader("Defaulters")
    st.dataframe(dfl[ATT_COLS], hide_index=True) if len(dfl) else st.success("No student is below the threshold.")
    st.subheader("Pending experiments")
    st.dataframe(pend_df, hide_index=True) if len(pend_df) else st.success("No pending experiments.")

    meta = [college.strip() or "(Institution name not set)",
            f"Department: {name}  ·  Programme: {prog}  ·  Semester: {sem}  ·  Batch: {batch}",
            f"Academic year: {acad}  ·  Period: {d_from} to {d_to}  ·  Defaulter threshold: {thr}%",
            f"Courses covered: {', '.join(c['code'] for c in cs)}  ·  Sessions held: {len(sess)}"]
    sigs = [(lab, nm) for (lab, _), nm in zip(labels, sig_names)]
    about = pd.DataFrame({"Item": ["Report", "Institution", "Department", "Programme", "Semester", "Batch",
                                   "Academic year", "From", "To", "Threshold (%)", "Generated"],
                          "Value": ["Semester lab attendance & experiment report (NAAC)", college, name, prog,
                                    sem, batch, acad, str(d_from), str(d_to), thr, iso(now())]})
    sig_df = pd.DataFrame({"Role": [l for l, _ in sigs], "Name": [n for _, n in sigs],
                           "Signature": "", "Date": ""})
    base = f"semester_report_{name}_{prog}_sem{sem}_{d_from}_{d_to}".replace(" ", "_")
    st.download_button("Download Excel (NAAC report)",
                       excel_bytes([("About", about), ("Course summary", csum), ("Student-wise", sdf),
                                    ("Defaulters", dfl[ATT_COLS]), ("Pending experiments", pend_df),
                                    ("Experiment records", recs), ("Signatories", sig_df)]),
                       base + ".xlsx", XLSX)
    pdf_export("sem", base + ".pdf", "Semester Lab Attendance & Experiment Report", meta,
               [("Course-wise summary", csum), ("Defaulters (below threshold)", dfl[ATT_COLS]),
                ("Pending experiments", pend_df),
                ("Student-wise attendance and experiments", sdf.drop(columns="Pending experiments"))],
               signatories=sigs)


def experiment_report(dept):
    """Experiment completion for one department: per student and per experiment."""
    courses = q("SELECT * FROM courses WHERE dept_id=? ORDER BY code", (dept,))
    if not courses:
        st.info("No courses yet.")
        return
    cmap = {c["id"]: f"{c['code']} · {c['title']}" for c in courses}
    batches = dept_batches(dept)
    c1, c2 = st.columns(2)
    course_id = c1.selectbox("Course", list(cmap), format_func=cmap.get, key="exp_course")
    batch = c2.selectbox("Batch", ["All"] + batches, key="exp_batch")
    exps = q("SELECT * FROM experiments WHERE course_id=? ORDER BY number, id", (course_id,))
    elabel = {e["id"]: f"{e['number'] or ''} {e['title']}".strip() for e in exps}
    stu = q("SELECT * FROM students WHERE dept_id=? " + ("" if batch == "All" else "AND LOWER(batch)=LOWER(?) ")
            + "ORDER BY batch, roll", (dept,) if batch == "All" else (dept, batch))
    if not stu:
        st.info("No students match these filters.")
        return
    done = q("SELECT ec.student_id, ec.experiment_id, s.topic FROM experiment_completion ec "
             "JOIN sessions s ON s.id=ec.session_id WHERE ec.course_id=? AND ec.performed=1", (course_id,))
    got, other_name = {}, {}
    for r in done:   # experiments chosen from the list are keyed by id, typed topics by their text
        key = r["experiment_id"] if r["experiment_id"] else ("t", r["topic"].strip().lower())
        if isinstance(key, tuple):
            other_name[key] = r["topic"].strip()
        got.setdefault(r["student_id"], set()).add(key)
    if not elabel and not got:
        st.info("No experiments have been defined or completed for this course yet.")
        return

    srows, stu_ids = [], {r["id"] for r in stu}
    for r in stu:
        mine = got.get(r["id"], set())
        pending = [lab for e, lab in elabel.items() if e not in mine]
        n_done = len(elabel) - len(pending)
        srows.append({"Roll": r["roll"], "Name": r["name"], "Batch": r["batch"],
                      "Completed": n_done, "Pending": len(pending),
                      "Completion %": round(100 * n_done / len(elabel), 1) if elabel else 0.0,
                      "Other experiments done": sum(isinstance(k, tuple) for k in mine),
                      "Pending experiments": ", ".join(pending)})
    sdf = pd.DataFrame(srows)
    erows = []
    for e, lab in elabel.items():
        n = sum(1 for i in stu_ids if e in got.get(i, set()))
        erows.append({"Experiment": lab, "Completed": n, "Pending": len(stu_ids) - n,
                      "Completion %": round(100 * n / len(stu_ids), 1)})
    for key, name in other_name.items():
        n = sum(1 for i in stu_ids if key in got.get(i, set()))
        if n:
            erows.append({"Experiment": f"{name} (not in the list)", "Completed": n,
                          "Pending": len(stu_ids) - n, "Completion %": round(100 * n / len(stu_ids), 1)})
    edf = pd.DataFrame(erows)

    m1, m2 = st.columns(2)
    m1.metric("Experiments in this course", len(elabel))
    m2.metric("Students who completed all", int((sdf["Pending"] == 0).sum()) if elabel else 0)
    st.subheader("By experiment")
    st.dataframe(edf, hide_index=True)
    st.subheader("By student")
    st.dataframe(sdf, hide_index=True)
    rec_rows = [r for r in q(
        'SELECT ec.student_id AS sid, st.roll AS "Roll", st.name AS "Name", st.batch AS "Batch", '
        's.topic AS "Experiment", CASE WHEN ec.performed=1 THEN \'Yes\' ELSE \'No\' END AS "Performed", '
        'COALESCE(NULLIF(ec.perf_date,\'\'), LEFT(ec.completed_ts,10)) AS "Date", ec.marks AS "Marks", '
        'ec.grade AS "Grade", ec.co AS "CO", ec.attempt_type AS "Type", ec.remarks AS "Remarks", '
        'v.name AS "Verified by" '
        "FROM experiment_completion ec JOIN students st ON st.id=ec.student_id "
        "LEFT JOIN users v ON v.id=ec.verified_by "
        "JOIN sessions s ON s.id=ec.session_id WHERE ec.course_id=? ORDER BY st.roll, s.start_ts",
        (course_id,)) if r["sid"] in stu_ids]
    recs = pd.DataFrame(rec_rows, columns=["sid", "Roll", "Name", "Batch", "Experiment", "Performed", "Date",
                                           "Marks", "Grade", "CO", "Type", "Remarks",
                                           "Verified by"]).drop(columns="sid")
    st.subheader("Detailed records (date, marks/grade, CO, repeat/makeup, remarks)")
    st.dataframe(recs, hide_index=True)
    about = pd.DataFrame({"Item": ["Report", "Department", "Course", "Batch", "Generated"],
                          "Value": ["Experiment completion", dept_name(dept), cmap[course_id], batch, iso(now())]})
    base = f"experiments_{dept_name(dept)}_{date.today()}"
    st.download_button("Download experiment report (Excel)",
                       excel_bytes([("About", about), ("By experiment", edf), ("By student", sdf),
                                    ("Records", recs)]), base + ".xlsx", XLSX)
    pdf_export("exp", base + ".pdf", "Experiment Completion Report",
               [f"Department: {dept_name(dept)}", f"Course: {cmap[course_id]}  ·  Batch: {batch}"],
               [("By experiment", edf), ("By student", sdf.drop(columns="Pending experiments")),
                ("Pending experiments per student",
                 sdf[sdf["Pending"] > 0][["Roll", "Name", "Batch", "Pending", "Pending experiments"]])])


def dept_attendance(dept_id, name, d_from, d_to, thr):
    """Per-student attendance for one department over all its closed sessions in a date range."""
    cols = ["Department", "Roll", "Name", "Batch", "Sessions held", "Present", "Attendance %", "Status"]
    sess = q("SELECT id, batch FROM sessions WHERE dept_id=? AND status='closed' "
             "AND COALESCE(NULLIF(slot_date,''), LEFT(start_ts,10)) BETWEEN ? AND ?",
             (dept_id, str(d_from), str(d_to)))
    stu = q("SELECT id, roll, name, batch FROM students WHERE dept_id=? ORDER BY batch, roll", (dept_id,))
    marks = set()
    if sess:
        marks = {(a["session_id"], a["student_id"]) for a in q(
            "SELECT session_id, student_id FROM attendance WHERE session_id IN (%s)"
            % ",".join("?" * len(sess)), [s["id"] for s in sess])}
    rows = []
    for r in stu:
        mine = [s for s in sess if s["batch"] == "All" or s["batch"].lower() == r["batch"].lower()]
        pres = sum((s["id"], r["id"]) in marks for s in mine)
        pct = round(100 * pres / len(mine), 1) if mine else 0.0
        rows.append({"Department": name, "Roll": r["roll"], "Name": r["name"], "Batch": r["batch"],
                     "Sessions held": len(mine), "Present": pres, "Attendance %": pct,
                     "Status": "Below threshold" if mine and pct < thr else "OK"})
    return pd.DataFrame(rows, columns=cols), len(sess)


def page_college():
    """Admin only: attendance and experiment completion across all departments."""
    st.header("All-college report")
    depts = q("SELECT * FROM departments ORDER BY name")
    if not depts:
        st.info("No departments yet.")
        return
    c1, c2, c3 = st.columns(3)
    d_from = c1.date_input("From", date.today() - timedelta(days=120), key="col_from")
    d_to = c2.date_input("To", date.today(), key="col_to")
    thr = c3.number_input("Defaulter threshold (%)", 0, 100, 75, key="col_thr")
    st.caption("Only closed (submitted) sessions are counted. Experiment completions are those saved "
               "within the date range.")
    summary, frames = [], []
    for d in depts:
        df, n_sess = dept_attendance(d["id"], d["name"], d_from, d_to, thr)
        held = df[df["Sessions held"] > 0]
        comp = q("SELECT COUNT(*) AS n, COUNT(DISTINCT session_id) AS sessions FROM experiment_completion "
                 "WHERE dept_id=? AND performed=1 AND LEFT(completed_ts,10) BETWEEN ? AND ?",
                 (d["id"], str(d_from), str(d_to)))[0]
        teachers = q("SELECT COUNT(*) AS n FROM users WHERE dept_id=? AND role='teacher' AND active=1",
                     (d["id"],))[0]["n"]
        summary.append({"Department": d["name"], "Teachers": teachers, "Students": len(df),
                        "Sessions held": n_sess,
                        "Avg attendance %": round(float(held["Attendance %"].mean()), 1) if len(held) else 0.0,
                        "Below threshold": int((df["Status"] == "Below threshold").sum()),
                        "Experiment sessions marked": comp["sessions"],
                        "Student completions": comp["n"]})
        frames.append(df)
    dsum = pd.DataFrame(summary)
    allstu = pd.concat(frames, ignore_index=True)
    held_all = allstu[allstu["Sessions held"] > 0]
    m1, m2, m3, m4 = st.columns(4)
    m1.metric("Departments", len(dsum))
    m2.metric("Students", int(dsum["Students"].sum()))
    m3.metric("Sessions held", int(dsum["Sessions held"].sum()))
    m4.metric("Avg attendance", f"{round(float(held_all['Attendance %'].mean()), 1) if len(held_all) else 0.0}%")

    exp_rows = q('SELECT d.name AS "Department", c.code AS "Course", s.topic AS "Experiment", '
                 'COUNT(*) AS "Students completed", COUNT(DISTINCT ec.session_id) AS "Sessions" '
                 "FROM experiment_completion ec JOIN sessions s ON s.id=ec.session_id "
                 "JOIN courses c ON c.id=ec.course_id JOIN departments d ON d.id=ec.dept_id "
                 "WHERE ec.performed=1 AND LEFT(ec.completed_ts,10) BETWEEN ? AND ? "
                 "GROUP BY d.name, c.code, s.topic ORDER BY d.name, c.code, s.topic",
                 (str(d_from), str(d_to)))
    edf = pd.DataFrame(exp_rows, columns=["Department", "Course", "Experiment", "Students completed", "Sessions"])

    t_dep, t_stu, t_exp = st.tabs(["Departments", "Students", "Experiments"])
    with t_dep:
        st.dataframe(dsum, hide_index=True)
        g1, g2 = st.columns(2)
        g1.caption("Average attendance % by department")
        g1.bar_chart(dsum.set_index("Department")[["Avg attendance %"]])
        g2.caption("Students below threshold by department")
        g2.bar_chart(dsum.set_index("Department")[["Below threshold"]])
    with t_stu:
        f1, f2 = st.columns(2)
        fd = f1.selectbox("Department", ["All"] + [d["name"] for d in depts], key="col_fdept")
        fs = f2.selectbox("Status", ["All", "Below threshold", "OK"], key="col_fstatus")
        view = allstu
        if fd != "All":
            view = view[view["Department"] == fd]
        if fs != "All":
            view = view[view["Status"] == fs]
        st.dataframe(view, hide_index=True)
    with t_exp:
        if len(edf):
            st.dataframe(edf, hide_index=True)
        else:
            st.info("No experiment completions recorded in this period.")

    buf = io.BytesIO()
    about = pd.DataFrame({"Item": ["College report", "From", "To", "Defaulter threshold (%)", "Generated"],
                          "Value": ["All departments", str(d_from), str(d_to), thr, iso(now())]})
    with pd.ExcelWriter(buf, engine="openpyxl") as w:
        about.to_excel(w, sheet_name="About", index=False)
        dsum.to_excel(w, sheet_name="Departments", index=False)
        allstu.to_excel(w, sheet_name="Students", index=False)
        edf.to_excel(w, sheet_name="Experiments", index=False)
    st.download_button("Download all-college report (Excel)", buf.getvalue(),
                       f"college_report_{d_from}_{d_to}.xlsx",
                       "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet")
    pdf_export("college", f"college_report_{d_from}_{d_to}.pdf", "All-College Lab Report",
               [get_setting("college_name", ""), f"Period: {d_from} to {d_to}  ·  Defaulter threshold: {thr}%"],
               [("Department summary", dsum),
                ("Defaulters (below threshold)", allstu[allstu["Status"] == "Below threshold"]),
                ("Experiments", edf)])


def page_setup():
    u = st.session_state.user
    dept = work_dept()
    if not dept:
        return
    st.header(f"Setup · {dept_name(dept)}")
    t_prog, t_course, t_batch, t_staff = st.tabs(
        ["Programmes & semesters", "Courses & experiments", "Batches", "Staff"])
    progs = [r["name"] for r in q("SELECT name FROM programmes WHERE dept_id=? ORDER BY name", (dept,))]
    sems = [r["name"] for r in q("SELECT name FROM semesters WHERE dept_id=? ORDER BY LENGTH(name), name",
                                 (dept,))]
    with t_prog:
        st.caption("Programmes and semesters used for courses and batches. Any found in an uploaded "
                   "student list are added automatically.")
        p1, p2 = st.columns(2)
        with p1:
            st.subheader("Programmes")
            st.write(", ".join(progs) if progs else "None yet.")
            with st.form("addprog", clear_on_submit=True):
                pn = st.text_input("New programme")
                if st.form_submit_button("Add programme") and pn.strip():
                    x("INSERT INTO programmes(dept_id,name) VALUES(?,?) ON CONFLICT DO NOTHING",
                      (dept, pn.strip()))
                    st.rerun()
        with p2:
            st.subheader("Semesters")
            st.write(", ".join(sems) if sems else "None yet.")
            with st.form("addsem", clear_on_submit=True):
                sn = st.text_input("New semester (e.g. 1, 2 or Sem 3)")
                if st.form_submit_button("Add semester") and sn.strip():
                    x("INSERT INTO semesters(dept_id,name) VALUES(?,?) ON CONFLICT DO NOTHING",
                      (dept, sn.strip()))
                    st.rerun()
            if st.button("Add semesters 1 to 8"):
                for n in range(1, 9):
                    x("INSERT INTO semesters(dept_id,name) VALUES(?,?) ON CONFLICT DO NOTHING",
                      (dept, str(n)))
                st.rerun()
    with t_course:
        with st.form("addcourse", clear_on_submit=True):
            c1, c2 = st.columns(2)
            code, title = c1.text_input("Course code"), c2.text_input("Course title")
            cprog = c1.selectbox("Programme (optional)", [""] + progs)
            csem = c2.selectbox("Semester (optional)", [""] + sems)
            if st.form_submit_button("Add course"):
                if code.strip() and title.strip():
                    try:
                        x("INSERT INTO courses(dept_id,code,title,programme,semester) VALUES(?,?,?,?,?)",
                          (dept, code.strip(), title.strip(), cprog, csem))
                        st.rerun()
                    except psycopg2.IntegrityError:
                        st.error("That course code already exists.")
        courses = q("SELECT * FROM courses WHERE dept_id=? ORDER BY code", (dept,))
        if courses:
            st.dataframe(pd.DataFrame([{"Code": c["code"], "Title": c["title"],
                                        "Programme": c.get("programme") or "",
                                        "Semester": c.get("semester") or ""} for c in courses]),
                         hide_index=True)
            cmap = {c["id"]: f"{c['code']} · {c['title']}" for c in courses}
            cid = st.selectbox("Experiments for", list(cmap), format_func=cmap.get)
            exps = q('SELECT number AS "No", title AS "Title", co AS "CO" FROM experiments WHERE course_id=? '
                     "ORDER BY number, id", (cid,))
            if exps:
                st.dataframe(pd.DataFrame(exps), hide_index=True)
            lines = st.text_area("Add experiments (one per line: '3, Title' or just 'Title')")
            if st.button("Add experiments"):
                nxt = len(exps) + 1
                for ln in [l.strip() for l in lines.splitlines() if l.strip()]:
                    m = re.match(r"^(\d+)\s*[,.\-:]\s*(.+)$", ln)
                    num, ttl = (int(m.group(1)), m.group(2)) if m else (nxt, ln)
                    x("INSERT INTO experiments(course_id,number,title) VALUES(?,?,?)", (cid, num, ttl))
                    nxt = num + 1
                st.rerun()
            if exps:
                elist = q("SELECT id, number, title, co FROM experiments WHERE course_id=? "
                          "ORDER BY number, id", (cid,))
                em = {e["id"]: f"{e['number'] or ''} {e['title']}".strip() for e in elist}
                st.markdown("**Course outcome (CO) mapping**")
                ce = st.selectbox("Experiment", list(em), format_func=em.get, key="co_exp")
                cur = next(e["co"] for e in elist if e["id"] == ce) or ""
                co_in = st.text_input("Course outcomes (e.g. CO1, CO3)", cur, key=f"co_in_{ce}")
                if st.button("Save CO mapping"):
                    x("UPDATE experiments SET co=? WHERE id=?", (co_in.strip(), ce))
                    st.rerun()
    with t_batch:
        st.caption("Create batches and put students in them. Teachers are linked to batches in the Staff tab.")
        brows = {r["name"]: r for r in q("SELECT * FROM batches WHERE dept_id=?", (dept,))}
        counts = {r["batch"]: r["n"] for r in q(
            "SELECT batch, COUNT(*) AS n FROM students WHERE dept_id=? GROUP BY batch", (dept,))}
        names = dept_batches(dept)
        if names:
            st.dataframe(pd.DataFrame([{"Batch": n, "Programme": brows.get(n, {}).get("programme") or "",
                                        "Semester": brows.get(n, {}).get("semester") or "",
                                        "Students": counts.get(n, 0)} for n in names]), hide_index=True)
        else:
            st.info("No batches yet.")
        with st.form("addbatch", clear_on_submit=True):
            b1, b2, b3 = st.columns(3)
            bn = b1.text_input("New batch name (e.g. A1)")
            bprog = b2.selectbox("Programme", [""] + progs)
            bsem = b3.selectbox("Semester", [""] + sems)
            if st.form_submit_button("Create batch"):
                if not bn.strip():
                    st.error("Enter a batch name.")
                else:
                    try:
                        x("INSERT INTO batches(dept_id,name,programme,semester) VALUES(?,?,?,?)",
                          (dept, bn.strip(), bprog, bsem))
                        audit(u["id"], "batch_create", bn.strip())
                        st.rerun()
                    except psycopg2.IntegrityError:
                        st.error("That batch already exists.")
        if names:
            st.subheader("Assign students to a batch")
            tgt = st.selectbox("Batch", names, key="assign_batch")
            stus = q("SELECT id, roll, name, batch FROM students WHERE dept_id=? ORDER BY roll", (dept,))
            lab = {r["id"]: f"{r['roll']} · {r['name']}" + (f" (now {r['batch']})" if r["batch"] else "")
                   for r in stus}
            picked = st.multiselect("Students", list(lab), format_func=lab.get, key="assign_students")
            if st.button("Assign to batch") and picked:
                bp, bs = brows.get(tgt, {}).get("programme") or "", brows.get(tgt, {}).get("semester") or ""
                with db() as c:
                    for i in picked:
                        c.execute("UPDATE students SET batch=?, "
                                  "programme=CASE WHEN ?<>'' THEN ? ELSE programme END, "
                                  "semester=CASE WHEN ?<>'' THEN ? ELSE semester END "
                                  "WHERE id=? AND dept_id=?", (tgt, bp, bp, bs, bs, i, dept))
                audit(u["id"], "batch_assign", f"{len(picked)} students -> {tgt}")
                st.success(f"{len(picked)} student(s) assigned to {tgt}.")
    with t_staff:
        staff = q("SELECT id, name, username, role, active FROM users WHERE dept_id=? ORDER BY name", (dept,))
        if staff:
            st.dataframe(pd.DataFrame(staff).drop(columns="id"), hide_index=True)
        roles = ["teacher", "coordinator"] if u["role"] == "admin" else ["teacher"]
        with st.form("adduser", clear_on_submit=True):
            c1, c2 = st.columns(2)
            nm, un = c1.text_input("Full name"), c2.text_input("Username")
            pw = c1.text_input("Temporary password (min 8)", type="password")
            role = c2.selectbox("Role", roles)
            if st.form_submit_button("Add staff"):
                if not nm.strip() or not un.strip() or len(pw) < 8:
                    st.error("Name, username and an 8+ character password are required.")
                else:
                    try:
                        x("INSERT INTO users(dept_id,name,username,pw_hash,role) VALUES(?,?,?,?,?)",
                          (dept, nm.strip(), un.strip().lower(), hash_pw(pw), role))
                        audit(u["id"], "user_add", un)
                        st.rerun()
                    except psycopg2.IntegrityError:
                        st.error("That username is taken.")
        teachers = [s for s in staff if s["role"] == "teacher"]
        if teachers:
            st.subheader("Batches for each teacher")
            st.caption("A teacher can only start sessions for the batches assigned here. "
                       "A teacher with no batch assigned can use every batch in the department.")
            tb = st.selectbox("Teacher", [t["id"] for t in teachers], key="tb_teacher",
                              format_func=lambda i: next(t["name"] for t in teachers if t["id"] == i))
            all_b = dept_batches(dept)
            pick = st.multiselect("Assigned batches", all_b, key=f"tb_{tb}",
                                  default=[b for b in teacher_batches(tb) if b in all_b])
            if st.button("Save batches"):
                with db() as c:
                    c.execute("DELETE FROM teacher_batches WHERE user_id=?", (tb,))
                    for b in pick:
                        c.execute("INSERT INTO teacher_batches(user_id,dept_id,batch) VALUES(?,?,?)",
                                  (tb, dept, b))
                audit(u["id"], "teacher_batches", f"user {tb}: {', '.join(pick) or 'none'}")
                st.success("Saved.")
        if staff:
            tid = st.selectbox("Reset password for", [s["id"] for s in staff],
                               format_func=lambda i: next(s["name"] for s in staff if s["id"] == i))
            tmp = st.text_input("New temporary password", type="password", key="tmp_pw")
            if st.button("Reset password"):
                if len(tmp) < 8:
                    st.error("Minimum 8 characters.")
                else:
                    x("UPDATE users SET pw_hash=?, must_change=1 WHERE id=?", (hash_pw(tmp), tid))
                    clear_fails("user", tid)
                    audit(u["id"], "password_reset", f"user {tid}")
                    st.success("Password reset. The teacher must change it at next login.")


def page_audit():
    """Who changed what, when and why. Coordinators see their own department."""
    u = st.session_state.user
    st.header("Audit log")
    c1, c2 = st.columns(2)
    d_from = c1.date_input("From", date.today() - timedelta(days=30), key="al_from")
    d_to = c2.date_input("To", date.today(), key="al_to")
    sql = ('SELECT a.ts AS "When", COALESCE(u.name, \'System\') AS "Who", a.action AS "What", '
           'a.detail AS "Detail", a.reason AS "Why" FROM audit_log a LEFT JOIN users u ON u.id=a.user_id '
           "WHERE LEFT(a.ts,10) BETWEEN ? AND ?")
    args = [str(d_from), str(d_to)]
    if u["role"] != "admin":
        sql += (" AND (u.dept_id=? OR (a.detail LIKE ? AND split_part(split_part(a.detail, ';', 1), ' ', 2) "
                "IN (SELECT CAST(id AS TEXT) FROM sessions WHERE dept_id=?)))")
        args += [u["dept_id"], "session %", u["dept_id"]]
    rows = q(sql + " ORDER BY a.id DESC LIMIT 1000", args)
    if not rows:
        st.info("No entries in this period.")
        return
    df = pd.DataFrame(rows)
    st.dataframe(df, hide_index=True)
    st.download_button("Download CSV", df.to_csv(index=False).encode(), f"audit_{d_from}_{d_to}.csv", "text/csv")


def page_admin():
    st.header("Administration")
    st.subheader("Departments")
    deps = q("SELECT name FROM departments ORDER BY name")
    if deps:
        st.write(", ".join(d["name"] for d in deps))
    with st.form("adddept", clear_on_submit=True):
        nm = st.text_input("New department name")
        if st.form_submit_button("Add department") and nm.strip():
            try:
                x("INSERT INTO departments(name) VALUES(?)", (nm.strip(),))
                st.rerun()
            except psycopg2.IntegrityError:
                st.error("Department already exists.")
    st.caption("After adding a department, pick it in the sidebar and use Setup to add its "
               "coordinator, courses and staff.")
    st.subheader("App address (used inside QR codes)")
    url = st.text_input("e.g. http://192.168.1.20:8501", get_setting("base_url", default_url()))
    if st.button("Save address"):
        set_setting("base_url", url.strip())
        st.success("Saved.")
    st.subheader("Institution name (printed on PDF and NAAC reports)")
    cn = st.text_input("College name", get_setting("college_name", ""))
    if st.button("Save college name"):
        set_setting("college_name", cn.strip())
        st.success("Saved.")
    st.subheader("Storage & backups")
    st.write("Data tables: **Supabase PostgreSQL** ✅")
    b = _b2()
    if not b:
        st.warning("Backblaze B2 is not configured yet. Add the [b2] section to the Streamlit secrets.")
    else:
        pending = q("SELECT COUNT(*) n FROM sessions WHERE status='closed' AND archived_ts IS NULL")[0]["n"]
        st.write(f"Records & backups: **Backblaze bucket '{b[1]}'** ✅  ·  closed sessions not yet saved: **{pending}**")
        c1, c2 = st.columns(2)
        if c1.button("Back up now to Backblaze"):
            try:
                st.success(f"Saved: {backup_to_b2(force=True)[1]}")
            except Exception as e:
                st.error(f"Backup failed: {e}")
        if c2.button("Save pending sessions to Backblaze"):
            ids = [r["id"] for r in q("SELECT id FROM sessions WHERE status='closed' AND archived_ts IS NULL")]
            done = sum(archive_session(i)[0] for i in ids)
            st.success(f"{done} of {len(ids)} saved.")
        try:
            recent = b[0].list_objects_v2(Bucket=b[1], Prefix="backups/").get("Contents", [])
            if recent:
                st.caption("Latest backups: " + ", ".join(o["Key"].split("/")[-1] for o in recent[-5:]))
        except Exception:
            pass
    if st.button("Prepare a backup file to download"):
        st.session_state.bk = make_backup_zip()
    if st.session_state.get("bk"):
        st.download_button("Download backup (zip)", st.session_state.bk,
                           f"lab_attendance_{date.today()}.zip", "application/zip")
    with st.expander("Restore from a backup (empty database only)"):
        up = st.file_uploader("Backup zip", type=["zip"])
        if up and st.button("Restore"):
            try:
                restore_zip(up.getvalue())
                st.session_state.clear()
                st.success("Restored. Please refresh the page and log in with an account from the backup.")
            except Exception as e:
                st.error(str(e))


# -------------------------------------------------------------------- main
def main():
    init_db()
    auto_close_expired()
    if "s" not in st.query_params:
        _daily_backup_check(str(date.today()))
    p = st.query_params
    if "s" in p:
        try:
            student_page(int(p["s"]), p.get("t", ""))
        except ValueError:
            st.error("Invalid link.")
        return
    if "user" not in st.session_state:
        login_page()
        return
    u = st.session_state.user
    if u["must_change"]:
        st.title("Welcome")
        change_pw_form(forced=True)
        return
    pages = {"New session": page_new_session, "Session": page_session,
             "Students": page_students, "Reports": page_reports}
    if u["role"] in ("admin", "coordinator"):
        pages["Setup"] = page_setup
        pages["Audit log"] = page_audit
    if u["role"] == "admin":
        pages["College report"] = page_college
        pages["Administration"] = page_admin
    pages["Account"] = lambda: (st.header("Account"), change_pw_form())
    if "goto" in st.session_state:
        st.session_state.nav = st.session_state.pop("goto")
    with st.sidebar:
        st.markdown(f"**{u['name']}**  \n{u['role'].title()}"
                    + (f" · {dept_name(u['dept_id'])}" if u["dept_id"] else ""))
        st.radio("Menu", list(pages), key="nav")
        if st.button("Log out"):
            st.session_state.clear()
            st.rerun()
    pages[st.session_state.nav]()


if __name__ == "__main__":
    main()
