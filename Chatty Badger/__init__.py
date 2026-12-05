"""
Spark Monitor: live health, graphs, error codes and server controls for the
Spark messaging app, read from the Spark Worker.

Pages (Left / Right to switch):
* Overview  - status banner, key numbers and a 24 hour health strip.
              Select = refresh now.
* Graphs    - Up / Down picks the graph (now includes server latency).
* Stats     - traffic peaks and trend, error counts, Spark AI use, connection.
* Errors    - live error codes as they happen. Up / Down moves, Select opens
              the detail, Back closes it.
* Controls  - Up / Down moves, Select asks, then HOLD Select to confirm.
              Refresh speed, alerts and smooth edges change at once.

The key and server address live in config.py beside this file. Wi-Fi comes
from the badge's secrets.py, like every other app.
"""

import gc
import json
import os
import sys

APP_DIRS = ("/remote/apps/spark_monitor", "/system/apps/spark_monitor",
            "/apps/spark_monitor", "/spark_monitor")
for _path in APP_DIRS:
  if is_dir(_path):
    os.chdir(_path)
    sys.path.insert(0, _path)
    break

import requests
import missing_details

try:
  import config
  BASE_URL = config.OPS_URL.rstrip("/")
  OPS_KEY = config.OPS_KEY
except Exception:
  BASE_URL = ""
  OPS_KEY = ""

MISSING = missing_details.missing("WIFI_SSID")
if not MISSING:
  import wifi

badge.mode(HIRES | VSYNC)
smooth = False           # smooth edges look nicer but make every frame slower


def apply_smooth():
  try:
    screen.antialias = image.X2 if smooth else image.OFF
  except Exception:
    pass


apply_smooth()

W, H = 320, 240

# ---- colours ----
BG = color.rgb(10, 14, 20)
CARD = color.rgb(22, 29, 40)
LINE = color.rgb(255, 255, 255, 22)
TEXT = color.rgb(230, 236, 240)
MUTED = color.rgb(132, 142, 152)
GREEN = color.rgb(95, 237, 131)
AMBER = color.rgb(255, 184, 76)
RED = color.rgb(255, 95, 90)
BLUE = color.rgb(88, 166, 255)
PURPLE = color.rgb(190, 140, 255)
DIM = color.rgb(0, 0, 0, 170)

LABEL = font.sins
VALUE = font.bacteria
HEAD = font.futile

# ---- timing (ms) ----
# (name, errors-page events gap, status gap). Events are polled 3x slower on the
# other pages, because every request freezes the screen for a moment.
SPEEDS = (("Fast", 4000, 15000), ("Normal", 6000, 30000), ("Battery", 20000, 90000))
RETRY_AFTER = 8000
TIMEOUT = 5
IDLE_MS = 1000           # wait this long after a button press before asking the server

PAGES = ("overview", "graphs", "stats", "errors", "controls")
page = 0

speed_i = 1              # index into SPEEDS
alerts_on = True
last_input = 0
syncing = False
db_samples = []          # recent database latency readings (ms)
outages = 0
ok_since = 0

status = None            # last /api/ops/status
fault = None             # text of the last network problem
fails = 0                # failures in a row
status_at = 0
next_status = 0
next_events = 0
server_offset = 0        # server clock minus badge.ticks

events = []              # newest first: dict(id, ts, status, method, path, message)
last_event_id = 0
paused = False
sel_event = 0
detail = False
flash_until = 0
flash_text = ""

graph_index = 0
ctrl_index = 0
confirm = None           # (label, action dict) waiting for a held Select
confirm_hold = 0
result_text = ""
result_until = 0
busy_text = ""

AI_LIMITS = (0, 10, 20, 50, 100)

GRAPHS = (
    ("Messages per hour", "hourly", BLUE, 24, "-24h", "now"),
    ("Errors per hour", "errors", RED, 24, "-24h", "now"),
    ("Spark AI per day", "ai", PURPLE, 7, "-6d", "today"),
    ("New users per day", "users", GREEN, 7, "-6d", "today"),
    ("Messages per day", "daily", BLUE, 7, "-6d", "today"),
    ("Server latency (ms)", "latency", AMBER, 24, "older", "now"),
)


# ---------------------------------------------------------------- network

def api(path, post=None):
  headers = {"X-Ops-Key": OPS_KEY}
  if post is None:
    response = requests.get(BASE_URL + path, headers=headers, timeout=TIMEOUT)
  else:
    headers["Content-Type"] = "application/json"
    response = requests.post(BASE_URL + path, data=json.dumps(post),
                             headers=headers, timeout=TIMEOUT)
  try:
    code = response.status_code
    if code == 401:
      raise OSError("wrong ops key")
    if code == 429:
      raise OSError("too many tries")
    if code != 200:
      raise OSError("HTTP %d" % code)
    return response.json()
  finally:
    response.close()


def note_fail(reason):
  global fault, fails, outages, ok_since
  fault = "%s: %s" % (type(reason).__name__, reason)
  fails += 1
  if fails == 3:
    outages += 1
  ok_since = 0


def fetch_status():
  global status, status_at, fault, fails, server_offset, ok_since
  data = api("/api/ops/status")
  status = data
  status_at = badge.ticks
  server_offset = int(data["now"]) - badge.ticks
  db_samples.append(int(data.get("dbMs", 0)))
  del db_samples[:-24]
  if not ok_since:
    ok_since = badge.ticks
  fault = None
  fails = 0


def fetch_events():
  global last_event_id, flash_until, flash_text, fault, fails, server_offset
  data = api("/api/ops/events?after=%d&limit=20" % last_event_id)
  server_offset = int(data["now"]) - badge.ticks
  fresh = data.get("events", [])
  for item in fresh:
    events.insert(0, item)
    if alerts_on and (item["status"] >= 500 or item["status"] == 429):
      flash_until = badge.ticks + 3000
      flash_text = "%d %s" % (item["status"], item["path"])
  del events[40:]
  if fresh:
    last_event_id = int(data.get("last", last_event_id))
  fault = None
  fails = 0


def events_gap():
  gap = SPEEDS[speed_i][1]
  return gap if PAGES[page] == "errors" else gap * 3


def sync_frame():
  """Show a 'syncing' dot before a request, because the screen pauses during it."""
  global syncing
  syncing = True
  try:
    draw_all()
    badge.update()
  except Exception:
    pass


def poll():
  global next_status, next_events, syncing
  if not wifi.is_connected():
    return
  now = badge.ticks
  if now < next_events and now < next_status:
    return
  # keep the buttons snappy: wait for a quiet moment unless the data is very old
  if now - last_input < IDLE_MS and now - next_status < 20000:
    return
  try:
    if now >= next_events:
      next_events = now + events_gap()
      if not paused:
        sync_frame()
        fetch_events()
    elif now >= next_status:
      sync_frame()
      fetch_status()
      next_status = badge.ticks + SPEEDS[speed_i][2]
  except (OSError, ValueError, KeyError, TypeError) as reason:
    note_fail(reason)
    wait = RETRY_AFTER * min(fails, 4)
    next_status = badge.ticks + wait
    next_events = badge.ticks + wait
  finally:
    syncing = False
    gc.collect()


def send_action(label, payload):
  global result_text, result_until, next_status, busy_text
  busy_text = label + "..."
  draw_all()
  badge.update()
  try:
    data = api("/api/ops/action", payload)
    result_text = data.get("message", "Done")
  except (OSError, ValueError, KeyError, TypeError) as reason:
    note_fail(reason)
    result_text = "Failed: %s" % reason
  busy_text = ""
  result_until = badge.ticks + 3500
  next_status = 0


# ---------------------------------------------------------------- drawing helpers

def text_at(s, x, y, col=TEXT, f=LABEL):
  screen.font = f
  screen.pen = col
  screen.text(s, x, y)


def centered(s, y, col=TEXT, f=LABEL, left=0, width=W):
  screen.font = f
  screen.pen = col
  w, _ = screen.measure_text(s)
  screen.text(s, left + (width - w) / 2, y)


_fit_cache = {}
_shape_cache = {}


def fit(s, max_w, f=LABEL):
  key = (s, max_w, id(f))
  hit = _fit_cache.get(key)
  if hit is not None:
    return hit
  screen.font = f
  out = s
  w, _ = screen.measure_text(out)
  if w > max_w:
    while len(out) > 1:
      out = out[:-1]
      w, _ = screen.measure_text(out + "..")
      if w <= max_w:
        break
    out = out + ".."
  if len(_fit_cache) > 150:
    _fit_cache.clear()
  _fit_cache[key] = out
  return out


def rrect(x, y, w, h, r):
  key = (x, y, w, h, r)
  s = _shape_cache.get(key)
  if s is None:
    if len(_shape_cache) > 100:
      _shape_cache.clear()
    s = shape.rounded_rectangle(x, y, w, h, r)
    _shape_cache[key] = s
  return s


def box(x, y, w, h, col=CARD):
  screen.pen = col
  screen.shape(rrect(x, y, w, h, 4))


def rect_fill(x, y, w, h, col):
  screen.pen = col
  screen.rectangle(int(x), int(y), max(1, int(w)), max(1, int(h)))


def server_now():
  return badge.ticks + server_offset


def ago(ts):
  seconds = int((server_now() - int(ts)) / 1000)
  if seconds < 0:
    seconds = 0
  if seconds < 60:
    return "%ds" % seconds
  if seconds < 3600:
    return "%dm" % (seconds // 60)
  if seconds < 86400:
    return "%dh" % (seconds // 3600)
  return "%dd" % (seconds // 86400)


def status_colour(code):
  if code >= 500:
    return RED
  if code == 429:
    return PURPLE
  if code in (401, 403):
    return AMBER
  if code == 404:
    return BLUE
  return AMBER


def thousands(n):
  s = str(int(n))
  out = ""
  while len(s) > 3:
    out = "," + s[-3:] + out
    s = s[:-3]
  return s + out


def duration(ms):
  s = int(ms / 1000)
  if s < 60:
    return "%ds" % s
  if s < 3600:
    return "%dm" % (s // 60)
  if s < 86400:
    return "%dh %dm" % (s // 3600, (s % 3600) // 60)
  return "%dd" % (s // 86400)


def total(items):
  t = 0
  for v in items:
    t += v
  return t


def change(now, before):
  if before <= 0:
    return "new" if now > 0 else "flat"
  c = int(100 * (now - before) / before)
  return "%s%d%%" % ("+" if c >= 0 else "", c)


def clock_text():
  if status is None:
    return ""
  t = int(server_now() // 1000) % 86400
  return "%02d:%02d UTC" % (t // 3600, (t % 3600) // 60)


def megabytes(n):
  return "%.0f MB" % (int(n) / 1048576)


def health():
  """(label, colour) for the banner."""
  if status is None:
    if fault:
      return "OFFLINE", RED
    return "CONNECTING", MUTED
  if fails >= 3:
    return "NO CONTACT", RED
  if status.get("maintenance"):
    return "MAINTENANCE", AMBER
  errors = status.get("errors", {})
  if errors.get("server", [0])[-1] > 0:
    return "ERRORS", RED
  if status.get("dbMs", 0) > 1200:
    return "SLOW", AMBER
  return "ALL GOOD", GREEN


# ---------------------------------------------------------------- pages

def draw_header():
  rect_fill(0, 0, W, 24, CARD)
  text_at("SPARK MONITOR", 8, 6, GREEN, LABEL)
  text_at(clock_text(), 124, 6, MUTED, LABEL)
  # page dots
  for i in range(len(PAGES)):
    x = W - 14 - (len(PAGES) - 1 - i) * 14
    screen.pen = GREEN if i == page else color.rgb(255, 255, 255, 50)
    screen.shape(shape.circle(x, 12, 4 if i == page else 3))
  # live indicator (amber while it is talking to the server)
  label, col = health()
  if syncing:
    col = AMBER
  screen.pen = col
  pulse = 3.2 + 1.2 * ((badge.ticks // 400) % 2)
  screen.shape(shape.circle(W - 14 - (len(PAGES) - 1) * 14 - 16, 12, pulse))


def draw_banner(y):
  label, col = health()
  box(8, y, W - 16, 38)
  screen.pen = col
  screen.shape(rrect(8, y, 5, 38, 2))
  text_at(label, 22, y + 5, col, HEAD)
  if status:
    sub = "v%s   db %dms   %d calls" % (status.get("version") or "?", status.get("dbMs", 0), status.get("activeCalls", 0))
    text_at(sub, 22, y + 24, MUTED, LABEL)
  elif fault:
    text_at(fit(fault, W - 40), 22, y + 24, RED, LABEL)


def tile(col_i, row_i, label, value, sub, colour):
  x = 8 + col_i * 104
  y = 74 + row_i * 66
  box(x, y, 100, 60)
  text_at(label, x + 8, y + 5, MUTED, LABEL)
  text_at(value, x + 8, y + 20, colour, VALUE)
  if sub:
    text_at(fit(sub, 86), x + 8, y + 44, MUTED, LABEL)


def draw_overview():
  draw_banner(30)
  if not status:
    centered("waiting for the first reading", 120, MUTED, LABEL)
    return
  users = status["users"]
  msgs = status["messages"]
  errs = status["errors"]
  new_today = users["new7d"][-1] if users.get("new7d") else 0
  tile(0, 0, "USERS", thousands(users["total"]), "+%d today  %d banned" % (new_today, users["banned"]), TEXT)
  tile(1, 0, "SESSIONS", thousands(status["sessions"]), "%d chats" % status.get("conversations", 0), TEXT)
  tile(2, 0, "MESSAGES 24H", thousands(msgs["last24h"]), "%s total" % thousands(msgs["total"]), BLUE)
  ai_sub = "unlimited" if status.get("aiLimit", 0) == 0 else "limit %d/day" % status["aiLimit"]
  tile(0, 1, "SPARK AI", thousands(status["ai"]["today"]), ai_sub, PURPLE)
  e1 = errs.get("lastHour", 0)
  tile(1, 1, "ERRORS 1H", thousands(e1), "%d srv  %d app 24h" % (errs.get("server24h", 0), errs.get("client24h", 0)), RED if e1 else GREEN)
  arc = status.get("arcade", {})
  tile(2, 1, "ARCADE", thousands(arc.get("games", 0)), megabytes(arc.get("bytes", 0)), GREEN)
  # 24 hour health strip: one block per hour, red = server errors, amber = app errors
  srv = errs.get("server") or []
  cli = errs.get("client") or []
  n = len(srv) if srv else 24
  bw = 288 // n
  for i in range(n):
    s = srv[i] if i < len(srv) else 0
    c = cli[i] if i < len(cli) else 0
    rect_fill(16 + i * bw, 204, max(1, bw - 2), 8, RED if s else (AMBER if c else GREEN))
  age = int((badge.ticks - status_at) / 1000)
  text_at("last 24h   updated %ds ago   Select = refresh" % age, 8, 218, MUTED, LABEL)


def draw_graph():
  name, key, col, count, left, right = GRAPHS[graph_index]
  box(8, 30, W - 16, 188)
  text_at(name, 18, 36, TEXT, LABEL)
  text_at("%d/%d" % (graph_index + 1, len(GRAPHS)), W - 48, 36, MUTED, LABEL)
  if not status:
    centered("no data yet", 120, MUTED, LABEL)
    return

  second = None
  if key == "hourly":
    values = status["messages"]["hourly"]
  elif key == "daily":
    values = status["messages"]["daily"]
  elif key == "errors":
    values = status["errors"]["server"]
    second = status["errors"]["client"]
  elif key == "ai":
    values = status["ai"]["daily"]
  elif key == "latency":
    values = ([0] * (count - len(db_samples)) + list(db_samples)) if db_samples else []
  else:
    values = status["users"]["new7d"]

  px, py, pw, ph = 40, 60, W - 64, 124
  top = max(values) if values else 0
  if second:
    top = max(top, max(second[i] + values[i] for i in range(len(values))))
  top = max(top, 1)

  for g in range(4):
    gy = py + ph * g // 3
    rect_fill(px, gy, pw, 1, LINE)
  text_at(str(top), 12, py - 5, MUTED, LABEL)
  text_at("0", 20, py + ph - 8, MUTED, LABEL)

  slot = pw / count
  bar_w = max(2, slot - (2 if count <= 7 else 1))
  for i in range(count):
    v = values[i] if i < len(values) else 0
    bx = px + i * slot
    h1 = ph * v / top
    if second:
      h2 = ph * second[i] / top
      rect_fill(bx, py + ph - h1, bar_w, h1, RED)
      rect_fill(bx, py + ph - h1 - h2, bar_w, h2, AMBER)
    else:
      rect_fill(bx, py + ph - h1, bar_w, h1, col)
    if count <= 7:
      centered(str(v), py + ph + 4, MUTED, LABEL, bx - 6, slot + 12)

  text_at(left, px, 196 if count > 7 else 204, MUTED, LABEL)
  w, _ = screen.measure_text(right)
  text_at(right, px + pw - w, 196 if count > 7 else 204, MUTED, LABEL)
  if second:
    text_at("red = server   amber = app", 18, 206, MUTED, LABEL)
  text_at("Up / Down = next graph", 8, 224, MUTED, LABEL)


def draw_stats():
  if not status:
    centered("no data yet", 120, MUTED, LABEL)
    return
  msgs = status.get("messages", {})
  errs = status.get("errors", {})
  hourly = msgs.get("hourly") or []

  # traffic
  box(8, 30, 152, 90)
  text_at("TRAFFIC 24H", 16, 35, MUTED, LABEL)
  if hourly:
    peak = max(hourly)
    at = len(hourly) - 1 - hourly.index(peak)
    text_at("peak %d/h" % peak, 16, 52, BLUE, LABEL)
    text_at("this hour" if at == 0 else "%dh ago" % at, 16, 68, MUTED, LABEL)
    text_at("avg %.1f/h" % (total(hourly) / len(hourly)), 16, 84, TEXT, LABEL)
    recent = total(hourly[-3:])
    before = total(hourly[-6:-3])
    text_at(fit("3h vs before " + change(recent, before), 134), 16, 100, GREEN if recent >= before else AMBER, LABEL)
  else:
    text_at("no data", 16, 52, MUTED, LABEL)

  # errors
  box(164, 30, 148, 90)
  text_at("ERRORS", 172, 35, MUTED, LABEL)
  s24 = errs.get("server24h", 0)
  c24 = errs.get("client24h", 0)
  text_at("server 24h  %d" % s24, 172, 52, RED if s24 else GREEN, LABEL)
  text_at("app 24h  %d" % c24, 172, 68, AMBER if c24 else GREEN, LABEL)
  if events:
    text_at("last %s ago" % ago(events[0]["ts"]), 172, 84, TEXT, LABEL)
  else:
    text_at("none seen yet", 172, 84, GREEN, LABEL)
  c5 = c429 = c4 = 0
  for ev in events:
    code = ev["status"]
    if code >= 500:
      c5 += 1
    elif code == 429:
      c429 += 1
    else:
      c4 += 1
  text_at(fit("5xx %d  429 %d  4xx %d" % (c5, c429, c4), 134), 172, 100, MUTED, LABEL)

  # spark ai
  box(8, 124, 152, 90)
  text_at("SPARK AI", 16, 129, MUTED, LABEL)
  used = status.get("ai", {}).get("today", 0)
  limit = status.get("aiLimit", 0)
  text_at("today %d" % used, 16, 146, PURPLE, LABEL)
  if limit:
    ratio = min(1.0, used / limit)
    rect_fill(16, 164, 136, 8, color.rgb(255, 255, 255, 30))
    rect_fill(16, 164, 136 * ratio, 8, RED if ratio >= 0.9 else PURPLE)
    text_at("limit %d/day" % limit, 16, 178, MUTED, LABEL)
  else:
    text_at("no daily limit", 16, 164, MUTED, LABEL)
  text_at("7 days  %d" % total(status.get("ai", {}).get("daily", [])), 16, 194, TEXT, LABEL)

  # connection
  box(164, 124, 148, 90)
  text_at("CONNECTION", 172, 129, MUTED, LABEL)
  db = status.get("dbMs", 0)
  text_at("database %d ms" % db, 172, 146, AMBER if db > 1200 else GREEN, LABEL)
  if db_samples:
    text_at(fit("best %d  worst %d" % (min(db_samples), max(db_samples)), 134), 172, 162, MUTED, LABEL)
  text_at("outages %d" % outages, 172, 178, RED if outages else GREEN, LABEL)
  text_at("online %s" % (duration(badge.ticks - ok_since) if ok_since else "-"), 172, 194, TEXT, LABEL)
  text_at("Left / Right = pages", 8, 224, MUTED, LABEL)


def draw_errors():
  # header strip
  box(8, 30, W - 16, 22)
  if paused:
    text_at("PAUSED", 18, 35, AMBER, LABEL)
  else:
    pulse = 3 + (badge.ticks // 350) % 2
    screen.pen = GREEN
    screen.shape(shape.circle(22, 41, pulse))
    text_at("LIVE", 32, 35, GREEN, LABEL)
  count = status["errors"]["lastHour"] if status else 0
  text_at("%d in the last hour" % count, 120, 35, MUTED, LABEL)

  if not events:
    centered("no errors yet", 112, GREEN, VALUE)
    centered("they appear here the moment they happen", 138, MUTED, LABEL)
    text_at("Select = pause", 8, 224, MUTED, LABEL)
    return

  rows = 7
  first = max(0, min(sel_event - rows + 1, len(events) - rows))
  if sel_event < first:
    first = sel_event
  y = 56
  for i in range(first, min(len(events), first + rows)):
    ev = events[i]
    col = status_colour(ev["status"])
    selected = (i == sel_event)
    box(8, y, W - 16, 24, color.rgb(40, 52, 70) if selected else CARD)
    screen.pen = col
    screen.shape(rrect(8, y, 4, 24, 2))
    text_at(str(ev["status"]), 18, y + 6, col, LABEL)
    text_at(ago(ev["ts"]), 48, y + 6, MUTED, LABEL)
    line = "%s %s" % (ev.get("method", ""), ev.get("path", ""))
    text_at(fit(line, 150), 84, y + 6, TEXT, LABEL)
    y += 27
  text_at("Up/Down move   Select = details / pause", 8, 224, MUTED, LABEL)


def draw_detail():
  if sel_event >= len(events):
    return
  ev = events[sel_event]
  col = status_colour(ev["status"])
  screen.pen = DIM
  screen.rectangle(0, 0, W, H)
  box(12, 40, W - 24, 170)
  text_at(str(ev["status"]), 24, 50, col, HEAD)
  text_at("%s ago" % ago(ev["ts"]), 90, 56, MUTED, LABEL)
  text_at(fit("%s %s" % (ev.get("method", ""), ev.get("path", "")), W - 56), 24, 84, TEXT, LABEL)
  screen.font = LABEL
  screen.pen = AMBER if ev["status"] < 500 else RED
  message = ev.get("message") or "(no message)"
  screen.text(message, rect(24, 108, W - 56, 88))
  text_at("Back = close", 24, 194, MUTED, LABEL)


def control_items():
  maint = bool(status and status.get("maintenance"))
  reg_open = bool(status and status.get("registration") == "open")
  limit = status.get("aiLimit", 0) if status else 0
  next_limit = AI_LIMITS[(AI_LIMITS.index(limit) + 1) % len(AI_LIMITS)] if limit in AI_LIMITS else 0
  return (
      ("Maintenance mode", "ON" if maint else "off", AMBER if maint else GREEN,
       "Turn maintenance " + ("OFF" if maint else "ON"),
       {"action": "maintenance_off" if maint else "maintenance_on"}),
      ("Registration", "open" if reg_open else "invite only", AMBER if reg_open else GREEN,
       "Make registration " + ("invite-only" if reg_open else "open"),
       {"action": "registration_invite" if reg_open else "registration_open"}),
      ("Spark AI daily limit", "unlimited" if limit == 0 else str(limit), PURPLE,
       "Set AI limit to " + ("unlimited" if next_limit == 0 else str(next_limit)),
       {"action": "ai_limit", "value": next_limit}),
      ("Clear error log", "", MUTED, "Clear the error log", {"action": "clear_errors"}),
      ("Refresh speed", SPEEDS[speed_i][0], BLUE, None, "speed"),
      ("Error alerts", "on" if alerts_on else "off", GREEN if alerts_on else MUTED, None, "alerts"),
      ("Smooth edges", "on" if smooth else "off", GREEN if smooth else MUTED, None, "smooth"),
      ("Refresh everything", "", MUTED, None, None),
  )


def draw_controls():
  items = control_items()
  rows = 5
  first = max(0, min(ctrl_index - rows + 1, len(items) - rows))
  y = 32
  for i in range(first, min(len(items), first + rows)):
    item = items[i]
    selected = (i == ctrl_index)
    box(8, y, W - 16, 32, color.rgb(40, 52, 70) if selected else CARD)
    if selected:
      screen.pen = GREEN
      screen.shape(rrect(8, y, 4, 32, 2))
    text_at(item[0], 20, y + 9, TEXT, LABEL)
    if item[1]:
      w, _ = screen.measure_text(item[1])
      text_at(item[1], W - 24 - w, y + 9, item[2], LABEL)
    y += 36
  text_at("%d/%d   Up/Down move   Select = choose" % (ctrl_index + 1, len(items)), 8, 224, MUTED, LABEL)


def draw_confirm():
  label, _ = confirm
  screen.pen = DIM
  screen.rectangle(0, 0, W, H)
  box(16, 60, W - 32, 120)
  centered("Are you sure?", 72, AMBER, HEAD)
  screen.font = LABEL
  screen.pen = TEXT
  screen.text(label, rect(28, 106, W - 56, 30), align=image.CENTER)
  # hold bar
  rect_fill(36, 146, W - 72, 8, color.rgb(255, 255, 255, 30))
  rect_fill(36, 146, (W - 72) * min(1.0, confirm_hold / 1200), 8, GREEN)
  centered("HOLD Select to confirm   Back = cancel", 160, MUTED, LABEL)


def draw_toasts():
  if busy_text:
    box(20, 100, W - 40, 40, color.rgb(40, 52, 70))
    centered(busy_text, 114, TEXT, LABEL)
  elif badge.ticks < result_until:
    box(20, 196, W - 40, 22, color.rgb(40, 52, 70))
    centered(fit(result_text, W - 56), 201, GREEN if not result_text.startswith("Failed") else RED, LABEL)
  if badge.ticks < flash_until and PAGES[page] != "errors":
    box(20, 28, W - 40, 22, color.rgb(80, 24, 24))
    centered(fit(flash_text, W - 56), 33, RED, LABEL)
  if badge.ticks < flash_until:
    rect_fill(0, H - 3, W, 3, RED)


def draw_all():
  screen.pen = BG
  screen.rectangle(0, 0, W, H)
  draw_header()
  name = PAGES[page]
  if name == "overview":
    draw_overview()
  elif name == "graphs":
    draw_graph()
  elif name == "stats":
    draw_stats()
  elif name == "errors":
    draw_errors()
  else:
    draw_controls()
  if detail:
    draw_detail()
  if confirm:
    draw_confirm()
  draw_toasts()


def wait_page(heading, saying, tone=MUTED):
  screen.pen = BG
  screen.rectangle(0, 0, W, H)
  centered(heading, 78, GREEN, HEAD)
  screen.font = VALUE
  screen.pen = tone
  screen.text(saying, rect(26, 112, W - 52, 100), align=image.CENTER)


# ---------------------------------------------------------------- PIN lock
# This is a casual on-device screen lock, NOT strong security: the PIN check
# is part of the readable app source and can be bypassed by modifying firmware.
MONITOR_PIN = "1139"


def pin_lock():
  digits = [0, 0, 0, 0]
  cursor = 0
  message = "Enter PIN"
  message_colour = GREEN

  while True:
    screen.pen = BG
    screen.rectangle(0, 0, W, H)
    centered("SPARK MONITOR", 42, GREEN, HEAD)
    centered("LOCKED", 72, AMBER, LABEL)
    centered(message, 100, message_colour, LABEL)

    for i in range(4):
      x = 72 + i * 48
      screen.pen = GREEN if i == cursor else MUTED
      screen.shape(shape.circle(x, 145, 13))
      text_at("*" if i <= cursor else "-", x - 4, 139, BG, HEAD)
      if i == cursor:
        rect_fill(x - 12, 164, 24, 2, GREEN)

    centered("Up/Down: digit   Left/Right: move", 190, MUTED, LABEL)
    centered("Select: unlock   Back: clear", 210, MUTED, LABEL)
    badge.update()

    if badge.pressed(BUTTON_UP):
      digits[cursor] = (digits[cursor] + 1) % 10
    if badge.pressed(BUTTON_DOWN):
      digits[cursor] = (digits[cursor] - 1) % 10
    if badge.pressed(BUTTON_LEFT):
      cursor = max(0, cursor - 1)
    if badge.pressed(BUTTON_RIGHT):
      cursor = min(3, cursor + 1)
    if badge.pressed(BUTTON_BACK):
      digits = [0, 0, 0, 0]
      cursor = 0
      message = "Enter PIN"
      message_colour = GREEN
    if badge.pressed(BUTTON_SELECT):
      entered = "".join(str(d) for d in digits)
      if entered == MONITOR_PIN:
        screen.pen = BG
        screen.rectangle(0, 0, W, H)
        centered("UNLOCKED", 110, GREEN, HEAD)
        badge.update()
        return
      digits = [0, 0, 0, 0]
      cursor = 0
      message = "Incorrect PIN"
      message_colour = RED


# ---------------------------------------------------------------- start up

def draw_bg():
  screen.pen = BG
  screen.rectangle(0, 0, W, H)


def connecting():
  while not BASE_URL or not OPS_KEY:
    wait_page("setup needed", "Put OPS_URL and OPS_KEY in config.py inside the spark_monitor app folder.", AMBER)
    badge.update()

  while MISSING:
    missing_details.show(MISSING, draw_bg)
    badge.update()

  reason = None
  while True:
    code, saying = wifi.status()
    if code < 0:
      reason = saying
    if wifi.connect():
      return
    if reason:
      wait_page("cannot connect", reason + "\n\nStill trying...", RED)
    else:
      wait_page("connecting to wifi...", saying)
    badge.update()


pin_lock()


if not MISSING:
  wifi.connect(timeout=10, retries=100000)

connecting()


# ---------------------------------------------------------------- main loop

def pressed(button):
  global last_input
  hit = badge.pressed(button)
  if hit:
    last_input = badge.ticks
  return hit


def handle_input():
  global page, graph_index, ctrl_index, sel_event, detail, paused
  global confirm, confirm_hold, next_status, next_events, result_text, result_until
  global speed_i, alerts_on, smooth, last_input

  if confirm:
    if pressed(BUTTON_BACK):
      confirm = None
      confirm_hold = 0
      return
    if badge.held(BUTTON_SELECT):
      last_input = badge.ticks
      confirm_hold += badge.ticks_delta
      if confirm_hold >= 1200:
        label, payload = confirm
        confirm = None
        confirm_hold = 0
        send_action(label, payload)
    else:
      confirm_hold = 0
    return

  if detail:
    if pressed(BUTTON_BACK) or pressed(BUTTON_SELECT):
      detail = False
    return

  if pressed(BUTTON_RIGHT):
    page = (page + 1) % len(PAGES)
  if pressed(BUTTON_LEFT):
    page = (page - 1) % len(PAGES)

  name = PAGES[page]
  if name == "overview":
    if pressed(BUTTON_SELECT):
      next_status = 0
      next_events = 0
  elif name == "graphs":
    if pressed(BUTTON_DOWN):
      graph_index = (graph_index + 1) % len(GRAPHS)
    if pressed(BUTTON_UP):
      graph_index = (graph_index - 1) % len(GRAPHS)
  elif name == "errors":
    if events:
      if pressed(BUTTON_DOWN):
        sel_event = min(len(events) - 1, sel_event + 1)
      if pressed(BUTTON_UP):
        sel_event = max(0, sel_event - 1)
    if pressed(BUTTON_SELECT):
      if events:
        detail = True
      else:
        paused = not paused
    if pressed(BUTTON_BACK):
      paused = not paused
  elif name == "controls":
    items = control_items()
    if pressed(BUTTON_DOWN):
      ctrl_index = (ctrl_index + 1) % len(items)
    if pressed(BUTTON_UP):
      ctrl_index = (ctrl_index - 1) % len(items)
    if pressed(BUTTON_SELECT):
      item = items[ctrl_index]
      payload = item[4]
      if payload is None:
        next_status = 0
        next_events = 0
        result_text = "Refreshing"
        result_until = badge.ticks + 1500
      elif isinstance(payload, str):
        if payload == "speed":
          speed_i = (speed_i + 1) % len(SPEEDS)
          next_events = badge.ticks + events_gap()
          result_text = "Refresh speed: " + SPEEDS[speed_i][0]
        elif payload == "alerts":
          alerts_on = not alerts_on
          result_text = "Error alerts " + ("on" if alerts_on else "off")
        else:
          smooth = not smooth
          apply_smooth()
          result_text = "Smooth edges " + ("on" if smooth else "off")
        result_until = badge.ticks + 1500
      else:
        confirm = (item[3], item[4])
        confirm_hold = 0


while True:
  try:
    handle_input()
    poll()
    draw_all()
  except Exception as reason:
    # never leave the app over one bad frame; show it and keep going
    fault = "%s: %s" % (type(reason).__name__, reason)
    screen.pen = BG
    screen.rectangle(0, 0, W, H)
    wait_page("hiccup", fault, RED)
  badge.update()
