
import os
import re
import json
import time
import threading
import urllib.request
import urllib.error
from datetime import datetime, timezone, timedelta
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import urlparse

# =====================================================
# K3 1M - API ADAPTER SERVER 2.0
# Không tạo dữ liệu giả - Không vượt HTTP 403
# =====================================================

HOST = os.getenv("HOST", "0.0.0.0")
PORT = int(os.getenv("PORT", "10000"))

STATE_FILE = os.getenv(
    "STATE_FILE", "k3_state.json"
)

POLL_INTERVAL = max(
    10, int(os.getenv("POLL_INTERVAL", "20"))
)

MIN_STABLE_SESSIONS = 30
MAX_HISTORY = 800
API_TIMEOUT = 12

TG_BOT_TOKEN = os.getenv("TG_BOT_TOKEN", "").strip()
TG_CHAT_ID = os.getenv("TG_CHAT_ID", "").strip()

VN_TZ = timezone(timedelta(hours=7))

LON = "LON"
NHO = "NHO"

# =====================================================
# API CONFIGURATION
# =====================================================

def env_urls(name):
    value = os.getenv(name, "").strip()

    if not value:
        return []

    return [
        x.strip()
        for x in value.split(",")
        if x.strip()
    ]


HISTORY_ENDPOINTS = env_urls("K3_HISTORY_URLS")
STATE_ENDPOINTS = env_urls("K3_STATE_URLS")

# Chỉ sử dụng URL do nhà cung cấp cho phép.
# Không mặc định dùng nguồn đã trả HTTP 403.

# =====================================================
# GLOBAL STATE
# =====================================================

LOCK = threading.RLock()
NET_LOCK = threading.Lock()

NETWORK = {
    "lastAttemptAt": None,
    "lastSuccessAt": None,
    "lastError": None,
    "lastHttpStatus": None,
    "lastSource": None,
    "consecutiveFailures": 0,
    "sourceStatus": {},
}

def now_vn():
    return datetime.now(VN_TZ).strftime(
        "%Y-%m-%d %H:%M:%S"
    )


def update_network(**kwargs):
    with NET_LOCK:
        NETWORK.update(kwargs)


def update_source(url, **kwargs):
    with NET_LOCK:
        item = NETWORK["sourceStatus"].setdefault(
            url,
            {}
        )
        item.update(kwargs)


def network_snapshot():
    with NET_LOCK:
        return json.loads(json.dumps(NETWORK))


def vi(side):
    return "LỚN" if side == LON else "NHỎ"


def opposite(side):
    return NHO if side == LON else LON


def side_code(side):
    return "L" if side == LON else "N"


# =====================================================
# HTTP FETCH
# =====================================================

def fetch_json(url):

    update_network(
        lastAttemptAt=now_vn(),
        lastSource=url,
        lastHttpStatus=None,
    )

    request = urllib.request.Request(
        url,
        headers={
            "User-Agent": "Mozilla/5.0",
            "Accept": "application/json",
            "Cache-Control": "no-cache",
        },
        method="GET",
    )

    try:
        with urllib.request.urlopen(
            request,
            timeout=API_TIMEOUT
        ) as response:

            status = response.getcode()

            raw = response.read().decode(
                "utf-8-sig",
                errors="replace"
            )

            payload = json.loads(raw)

            if not isinstance(payload, (dict, list)):
                raise ValueError("JSON không hợp lệ")

            update_network(
                lastSuccessAt=now_vn(),
                lastError=None,
                lastHttpStatus=status,
                consecutiveFailures=0,
            )

            update_source(
                url,
                status=status,
                success=True,
                lastSuccessAt=now_vn(),
                lastError=None,
            )

            return payload

    except urllib.error.HTTPError as e:

        detail = f"HTTP {e.code}"

        try:
            body = e.read(300).decode(
                "utf-8",
                errors="replace"
            )
            detail += ": " + body[:150]
        except Exception:
            pass

        update_network(
            lastError=detail,
            lastHttpStatus=e.code,
            consecutiveFailures=(
                NETWORK["consecutiveFailures"] + 1
            ),
        )

        update_source(
            url,
            status=e.code,
            success=False,
            lastError=detail,
            lastAttemptAt=now_vn(),
        )

        raise RuntimeError(detail)

    except Exception as e:

        detail = f"{type(e).__name__}: {e}"

        update_network(
            lastError=detail,
            consecutiveFailures=(
                NETWORK["consecutiveFailures"] + 1
            ),
        )

        update_source(
            url,
            success=False,
            lastError=detail,
            lastAttemptAt=now_vn(),
        )

        raise


# =====================================================
# JSON PARSER
# =====================================================

def extract_records(obj, depth=0):

    if depth > 8:
        return []

    if isinstance(obj, list):

        if obj and all(
            isinstance(x, dict) for x in obj
        ):
            return [obj]

        result = []

        for value in obj:
            result.extend(
                extract_records(value, depth + 1)
            )

        return result

    if isinstance(obj, dict):

        keys = (
            "list",
            "records",
            "history",
            "rows",
            "items",
            "result",
            "data",
        )

        for key in keys:

            if key in obj:
                found = extract_records(
                    obj[key],
                    depth + 1
                )

                if found:
                    return found

        for value in obj.values():

            if isinstance(value, (dict, list)):
                found = extract_records(
                    value,
                    depth + 1
                )

                if found:
                    return found

    return []


def first_value(item, keys):

    for key in keys:

        value = item.get(key)

        if value is not None and str(value).strip():
            return value

    return None


def parse_item(item):

    if not isinstance(item, dict):
        return None

    issue = first_value(
        item,
        [
            "issueNumber",
            "issue",
            "period",
            "issue_number",
            "lotteryIssue",
        ]
    )

    if issue is None:
        return None

    issue = str(issue).strip()

    if not issue.isdigit():
        return None

    status = first_value(
        item,
        ["state", "status", "drawStatus"]
    )

    if status is not None:

        status_text = str(status).lower().strip()

        if status_text in (
            "0", "false", "pending",
            "waiting", "unsettled"
        ):
            return None

    raw_dice = first_value(
        item,
        [
            "premium",
            "number",
            "dice",
            "openCode",
            "nums",
            "diceResult",
        ]
    )

    dice = []

    if isinstance(raw_dice, list):

        try:
            dice = [
                int(x)
                for x in raw_dice
                if str(x).isdigit()
                and 1 <= int(x) <= 6
            ]
        except Exception:
            dice = []

    elif raw_dice is not None:

        digits = re.findall(
            r"[1-6]",
            str(raw_dice)
        )

        if len(digits) == 3:
            dice = [int(x) for x in digits]

    raw_sum = first_value(
        item,
        [
            "sumCount",
            "sum",
            "total",
            "totalPoint",
            "sum_count",
        ]
    )

    if len(dice) == 3:

        total = sum(dice)

        if raw_sum is not None:

            try:
                if int(float(raw_sum)) != total:
                    return None
            except (ValueError, TypeError):
                pass

        dice_text = "-".join(map(str, dice))

        triple = (
            dice[0] == dice[1] == dice[2]
        )

    else:

        if raw_sum is None:
            return None

        try:
            total = int(float(raw_sum))
        except (ValueError, TypeError):
            return None

        dice_text = ""
        triple = False

    if not 3 <= total <= 18:
        return None

    side = LON if total >= 11 else NHO

    return {
        "issue": issue,
        "result": side,
        "sum": total,
        "dice": dice_text,
        "isTriple": triple,
        "numsText": (
            f"{dice_text}={total}"
            if dice_text
            else f"Tổng {total}"
        ),
    }


def parse_history(payload):

    groups = extract_records(payload)

    if not groups:
        return []

    records = {}

    for group in groups:

        for raw in group:

            item = parse_item(raw)

            if item:
                records[item["issue"]] = item

    result = list(records.values())

    result.sort(
        key=lambda x: int(x["issue"])
    )

    return result[-MAX_HISTORY:]


def find_issue(payload, depth=0):

    if depth > 8:
        return ""

    if isinstance(payload, dict):

        for key in (
            "issueNumber",
            "issue",
            "period",
            "issue_number",
        ):

            value = payload.get(key)

            if (
                value is not None
                and str(value).isdigit()
            ):
                return str(value)

        for key in (
            "current",
            "data",
            "result",
            "info",
        ):

            if key in payload:

                found = find_issue(
                    payload[key],
                    depth + 1
                )

                if found:
                    return found

    elif isinstance(payload, list):

        for value in payload:

            found = find_issue(
                value,
                depth + 1
            )

            if found:
                return found

    return ""


# =====================================================
# API FAILOVER
# =====================================================

def fetch_history():

    if not HISTORY_ENDPOINTS:
        raise RuntimeError(
            "Chưa cấu hình K3_HISTORY_URLS"
        )

    errors = []

    for url in HISTORY_ENDPOINTS:

        try:

            payload = fetch_json(url)

            records = parse_history(payload)

            if not records:
                raise ValueError(
                    "JSON không chứa phiên K3 hợp lệ"
                )

            print(
                f"[HISTORY OK] {len(records)} phiên "
                f"| {records[-1]['issue']} "
                f"| {url}"
            )

            return records

        except Exception as e:

            errors.append(
                f"{url}: {e}"
            )

            print(
                f"[HISTORY ERROR] {url} -> {e}"
            )

    raise RuntimeError(
        " | ".join(errors)
    )


def fetch_current_issue():

    for url in STATE_ENDPOINTS:

        try:

            payload = fetch_json(url)

            issue = find_issue(payload)

            if issue:
                return issue

            print(
                f"[STATE WARN] Không tìm thấy mã phiên: {url}"
            )

        except Exception as e:

            print(
                f"[STATE ERROR] {url} -> {e}"
            )

    return ""


# =====================================================
# STORAGE
# =====================================================

def empty_state():

    return {
        "updatedAt": "",
        "history": [],
        "activePrediction": None,
        "evalLogs": [],
        "ruleStats": {},
        "totalWins": 0,
        "totalLosses": 0,
        "netPnl": 0.0,
        "currentStreak": 0,
        "maxWinStreak": 0,
        "maxLoseStreak": 0,
        "stableCount": 0,
        "isReady": False,
        "lastDataError": None,
    }


def load_state():

    if not os.path.exists(STATE_FILE):
        return empty_state()

    try:

        with open(
            STATE_FILE,
            "r",
            encoding="utf-8"
        ) as f:

            data = json.load(f)

        if not isinstance(data, dict):
            return empty_state()

        defaults = empty_state()

        for key, value in defaults.items():
            data.setdefault(key, value)

        return data

    except Exception as e:

        print("[STATE LOAD ERROR]", e)

        return empty_state()


def save_state(state):

    state["updatedAt"] = now_vn()

    state["history"] = state["history"][-MAX_HISTORY:]
    state["evalLogs"] = state["evalLogs"][:300]

    parent = os.path.dirname(
        os.path.abspath(STATE_FILE)
    )

    os.makedirs(parent, exist_ok=True)

    temp = STATE_FILE + ".tmp"

    with open(
        temp,
        "w",
        encoding="utf-8"
    ) as f:

        json.dump(
            state,
            f,
            ensure_ascii=False,
            indent=2
        )

    os.replace(temp, STATE_FILE)


# =====================================================
# HISTORY MERGE
# =====================================================

def merge_history(state, incoming):

    existing = {
        x["issue"]: x
        for x in state["history"]
    }

    added = 0
    updated = 0

    for item in incoming:

        issue = item["issue"]

        if issue not in existing:

            existing[issue] = item
            added += 1

        elif existing[issue] != item:

            existing[issue] = item
            updated += 1

    state["history"] = sorted(
        existing.values(),
        key=lambda x: int(x["issue"])
    )[-MAX_HISTORY:]

    return added, updated


def stable_count(history):

    if not history:
        return 0

    count = 1

    for i in range(
        len(history) - 1,
        0,
        -1
    ):

        current = int(history[i]["issue"])
        previous = int(history[i - 1]["issue"])

        if current - previous == 1:
            count += 1
        else:
            break

    return count


# =====================================================
# PREDICTION ENGINE
# =====================================================

def encode_blocks(seq):

    if not seq:
        return []

    blocks = []
    current = seq[0]
    count = 1

    for value in seq[1:]:

        if value == current:
            count += 1

        else:
            blocks.append(
                (current, count)
            )

            current = value
            count = 1

    blocks.append(
        (current, count)
    )

    return blocks


def predict(state, next_issue):

    history = state["history"]

    stable = stable_count(history)

    state["stableCount"] = stable
    state["isReady"] = (
        stable >= MIN_STABLE_SESSIONS
    )

    if stable < MIN_STABLE_SESSIONS:

        return {
            "ready": False,
            "issue": next_issue,
            "side": None,
            "pickVi": "ĐANG NẠP DỮ LIỆU",
            "confPct": 0,
            "ruleName": (
                f"Chờ {MIN_STABLE_SESSIONS} phiên "
                f"liên tục ({stable}/{MIN_STABLE_SESSIONS})"
            ),
            "tier": "Khởi tạo dữ liệu",
            "recentBlocks": "--",
            "createdAt": now_vn(),
        }

    seq = [
        x["result"]
        for x in history[-100:]
    ]

    blocks = encode_blocks(seq)

    # Xác suất nền có làm trơn để tránh tỷ lệ 0% hoặc 100%.
    count_lon = sum(
        1 for x in seq[-50:]
        if x == LON
    )

    count_nho = min(50, len(seq)) - count_lon

    p_lon = (
        count_lon + 1
    ) / (
        min(50, len(seq)) + 2
    )

    # Xác suất chuyển trạng thái từ kết quả cuối.
    last = seq[-1]

    transitions = {
        LON: [0, 0],
        NHO: [0, 0],
    }

    for a, b in zip(seq[:-1], seq[1:]):

        transitions[a][
            0 if b == LON else 1
        ] += 1

    trans = transitions[last]
    trans_total = sum(trans)

    if trans_total >= 5:

        p_transition = (
            trans[0] + 1
        ) / (
            trans_total + 2
        )

    else:
        p_transition = 0.5

    # Mô hình chuỗi cuối.
    p_ngram = 0.5
    ngram_count = 0

    for k in (5, 4, 3, 2):

        if len(seq) < k + 1:
            continue

        pattern = seq[-k:]
        samples = []

        for i in range(
            len(seq) - k
        ):

            if seq[i:i+k] == pattern:
                samples.append(
                    seq[i+k]
                )

        if len(samples) >= 3:

            ngram_count = len(samples)

            p_ngram = (
                sum(1 for x in samples if x == LON) + 1
            ) / (
                len(samples) + 2
            )

            break

    # Kết hợp mô hình.
    # Không dùng các quy tắc bẻ cầu cố định để ép dự đoán.
    p_final = (
        0.30 * p_lon
        + 0.40 * p_transition
        + 0.30 * p_ngram
    )

    side = LON if p_final >= 0.5 else NHO

    confidence = max(
        p_final,
        1 - p_final
    ) * 100

    # Đây là điểm mô hình, không phải xác suất thắng đã được
    # chứng minh hoặc kiểm định độc lập.
    confidence = round(
        min(70, confidence),
        1
    )

    rule_name = (
        f"Ensemble: nền + Markov + N-gram "
        f"| mẫu N-gram: {ngram_count}"
    )

    return {
        "ready": True,
        "issue": next_issue,
        "side": side,
        "pickVi": vi(side),
        "confPct": confidence,
        "ruleName": rule_name,
        "tier": "K3 Ensemble",
        "balanceInfo": (
            f"50P: {count_lon}L/{count_nho}N"
        ),
        "recentBlocks": "-".join(
            f"{side_code(x)}{n}"
            for x, n in blocks[-10:]
        ),
        "createdAt": now_vn(),
    }


# =====================================================
# STATISTICS & EVALUATION
# =====================================================

def stats_summary(state):

    wins = int(state["totalWins"])
    losses = int(state["totalLosses"])

    total = wins + losses

    return {
        "totalWins": wins,
        "totalLosses": losses,
        "totalEvaluated": total,
        "winRate": round(
            wins / total * 100, 1
        ) if total else 0,
        "netPnl": round(
            float(state["netPnl"]), 2
        ),
        "currentStreak": state["currentStreak"],
        "maxWinStreak": state["maxWinStreak"],
        "maxLoseStreak": state["maxLoseStreak"],
        "streakText": (
            f"Thắng {state['currentStreak']} tay"
            if state["currentStreak"] > 0
            else (
                f"Thua {abs(state['currentStreak'])} tay"
                if state["currentStreak"] < 0
                else "0"
            )
        ),
    }


def evaluate_prediction(state):

    pred = state.get("activePrediction")

    if not pred or not pred.get("ready"):
        return

    by_issue = {
        x["issue"]: x
        for x in state["history"]
    }

    issue = pred["issue"]

    if issue not in by_issue:
        return

    actual = by_issue[issue]

    win = pred["side"] == actual["result"]

    if win:

        state["totalWins"] += 1

        streak = int(state["currentStreak"])

        state["currentStreak"] = (
            streak + 1 if streak >= 0 else 1
        )

        state["maxWinStreak"] = max(
            state["maxWinStreak"],
            state["currentStreak"]
        )

        state["netPnl"] += 0.95

    else:

        state["totalLosses"] += 1

        streak = int(state["currentStreak"])

        state["currentStreak"] = (
            streak - 1 if streak <= 0 else -1
        )

        state["maxLoseStreak"] = max(
            state["maxLoseStreak"],
            abs(state["currentStreak"])
        )

        state["netPnl"] -= 1.0

    state["evalLogs"].insert(
        0,
        {
            "issue": issue,
            "pickVi": pred["pickVi"],
            "actualVi": vi(actual["result"]),
            "numsText": actual["numsText"],
            "confPct": pred["confPct"],
            "ruleName": pred["ruleName"],
            "status": "WIN" if win else "LOSE",
            "cumPnl": round(state["netPnl"], 2),
            "time": now_vn(),
        }
    )

    state["activePrediction"] = None

    print(
        f"[EVALUATION] {issue} "
        f"{'WIN' if win else 'LOSE'}"
    )


# =====================================================
# TELEGRAM
# =====================================================

def send_telegram(message):

    if not TG_BOT_TOKEN or not TG_CHAT_ID:
        return

    try:

        url = (
            f"https://api.telegram.org/"
            f"bot{TG_BOT_TOKEN}/sendMessage"
        )

        payload = json.dumps({
            "chat_id": TG_CHAT_ID,
            "text": message,
            "disable_web_page_preview": True,
        }).encode("utf-8")

        req = urllib.request.Request(
            url,
            data=payload,
            headers={
                "Content-Type": "application/json"
            }
        )

        with urllib.request.urlopen(
            req,
            timeout=8
        ) as response:
            response.read()

    except Exception as e:
        print("[TELEGRAM ERROR]", e)


# =====================================================
# MAIN WORKER
# =====================================================

def run_cycle():

    if not HISTORY_ENDPOINTS:
        raise RuntimeError(
            "Chưa cấu hình API lịch sử. "
            "Hãy đặt K3_HISTORY_URLS trên Render."
        )

    incoming = fetch_history()

    with LOCK:

        state = load_state()

        added, updated = merge_history(
            state,
            incoming
        )

        evaluate_prediction(state)

        stable = stable_count(
            state["history"]
        )

        state["stableCount"] = stable
        state["isReady"] = (
            stable >= MIN_STABLE_SESSIONS
        )

        latest = (
            state["history"][-1]
            if state["history"]
            else None
        )

        if latest:

            current_issue = fetch_current_issue()

            # Chỉ dự đoán nếu API xác nhận mã phiên
            # lớn hơn phiên kết quả mới nhất.
            if (
                current_issue
                and current_issue.isdigit()
                and int(current_issue) > int(latest["issue"])
            ):

                current_pred = state.get(
                    "activePrediction"
                )

                need_new = (
                    not current_pred
                    or current_pred.get("issue") != current_issue
                )

                if need_new:

                    new_pred = predict(
                        state,
                        current_issue
                    )

                    state["activePrediction"] = new_pred

                    if new_pred["ready"]:

                        message = (
                            f"K3 1M - PHIEN {current_issue}\n"
                            f"DU DOAN: {new_pred['pickVi']}\n"
                            f"Diem mo hinh: {new_pred['confPct']}%\n"
                            f"Nhom: {new_pred['tier']}\n"
                            f"Cau: {new_pred['ruleName']}\n"
                            f"Nhip: {new_pred['recentBlocks']}"
                        )

                        print(message)
                        send_telegram(message)

            else:

                # Không tự cộng mã phiên nếu API không xác nhận.
                if not state.get("activePrediction"):
                    state["activePrediction"] = {
                        "ready": False,
                        "issue": "--",
                        "side": None,
                        "pickVi": "CHỜ API XÁC NHẬN PHIÊN",
                        "confPct": 0,
                        "ruleName": (
                            "Chưa xác định được mã phiên kế tiếp"
                        ),
                        "tier": "Chờ dữ liệu",
                        "recentBlocks": "--",
                        "createdAt": now_vn(),
                    }

        state["lastDataError"] = None

        save_state(state)

        print(
            f"[CYCLE] Tổng {len(state['history'])}P "
            f"| Thêm {added} "
            f"| Cập nhật {updated} "
            f"| Ổn định {stable}/{MIN_STABLE_SESSIONS}"
        )


def worker():

    failures = 0

    while True:

        started = time.time()

        try:

            run_cycle()

            failures = 0

        except Exception as e:

            failures = min(
                failures + 1,
                5
            )

            error = str(e)

            print(
                f"[WORKER ERROR] {error}"
            )

            with LOCK:

                state = load_state()
                state["lastDataError"] = error
                save_state(state)

        delay = (
            min(POLL_INTERVAL * (2 ** failures), 300)
            if failures else POLL_INTERVAL
        )

        elapsed = time.time() - started

        time.sleep(
            max(2, delay - elapsed)
        )


# =====================================================
# DASHBOARD
# =====================================================

HTML = r"""<!DOCTYPE html>
<html lang="vi">
<head>
<meta charset="UTF-8">
<meta name="viewport" content="width=device-width,initial-scale=1">
<title>K3 1M API Dashboard</title>
<style>
*{box-sizing:border-box}
body{margin:0;background:#0b1020;color:#e5e7eb;font-family:Arial,sans-serif;padding:15px}
.wrap{max-width:850px;margin:auto}
.card{background:#151e32;border:1px solid #29354c;border-radius:13px;padding:17px;margin-bottom:14px}
h2,h3{margin-top:0}
.grid{display:grid;grid-template-columns:repeat(4,1fr);gap:9px}
.stat{background:#0c1425;border-radius:9px;padding:12px;text-align:center}
.label{font-size:11px;color:#94a3b8}
.value{font-size:22px;font-weight:bold;margin-top:7px}
.green{color:#34d399}.red{color:#fb7185}.blue{color:#38bdf8}.yellow{color:#fbbf24}
.badge{display:inline-block;padding:6px 10px;border-radius:20px;background:#713f12;color:#fbbf24;font-size:12px}
.pick{font-size:34px;font-weight:900;margin:12px 0}
pre{white-space:pre-wrap;overflow-wrap:anywhere;background:#0b1426;padding:10px;border-radius:8px;font-size:12px}
table{width:100%;border-collapse:collapse;font-size:12px}
td,th{padding:9px 5px;border-bottom:1px solid #29354c;text-align:left}
@media(max-width:600px){.grid{grid-template-columns:repeat(2,1fr)}}
</style>
</head>
<body>
<div class="wrap">

<div class="card">
<h2>🎯 K3 1M - LIVE SERVER</h2>
<span class="badge" id="status">Đang kiểm tra...</span>
<p id="meta">--</p>
<div class="grid">
<div class="stat"><div class="label">THẮNG</div><div id="wins" class="value green">0</div></div>
<div class="stat"><div class="label">THUA</div><div id="losses" class="value red">0</div></div>
<div class="stat"><div class="label">WIN RATE</div><div id="rate" class="value blue">0%</div></div>
<div class="stat"><div class="label">LŨY KẾ</div><div id="pnl" class="value">0</div></div>
</div>
<div id="prediction" style="margin-top:20px">Đang tải...</div>
</div>

<div class="card">
<h3>📡 Trạng thái API</h3>
<pre id="network">Đang tải...</pre>
</div>

<div class="card">
<h3>📜 Lịch sử chấm dự đoán</h3>
<div style="overflow-x:auto">
<table>
<thead><tr><th>Phiên</th><th>Dự đoán</th><th>Kết quả</th><th>Trạng thái</th></tr></thead>
<tbody id="logs"></tbody>
</table>
</div>
</div>

</div>
<script>
async function refresh(){
 try{
  const [a,b]=await Promise.all([
   fetch('/api/predict',{cache:'no-store'}),
   fetch('/api/status',{cache:'no-store'})
  ]);
  if(!a.ok||!b.ok)throw Error('Backend HTTP error');
  const d=await a.json();
  const n=await b.json();
  const p=d.prediction||{};
  const s=d.stats||{};
  document.getElementById('status').textContent=
    p.ready?'SẴN SÀNG':'CHỜ DỮ LIỆU';
  document.getElementById('meta').textContent=
    'Cập nhật: '+(d.updatedAt||'--')+
    ' | Lịch sử: '+(d.totalHistory||0)+
    ' | Ổn định: '+(d.stableCount||0)+'/'+d.minRequired;
  document.getElementById('wins').textContent=s.totalWins||0;
  document.getElementById('losses').textContent=s.totalLosses||0;
  document.getElementById('rate').textContent=(s.winRate||0)+'%';
  document.getElementById('pnl').textContent=(s.netPnl||0);
  document.getElementById('prediction').innerHTML=p.ready?
   '<div>Phiên: <b>#'+p.issue+'</b></div>'+
   '<div class="pick '+(p.side==='LON'?'blue':'red')+'">'+p.pickVi+
   ' ('+p.confPct+'%)</div>'+
   '<div>'+p.tier+'</div><p>'+p.ruleName+'</p>'+
   '<p>Nhịp: '+p.recentBlocks+'</p>':
   '<div class="yellow"><b>'+(p.ruleName||d.lastDataError||'Đang chờ dữ liệu')+'</b></div>';
  document.getElementById('network').textContent=
   JSON.stringify(n.network,null,2);
  document.getElementById('logs').innerHTML=
   (d.recentLogs||[]).map(x=>
    '<tr><td>'+x.issue+'</td><td>'+x.pickVi+
    '</td><td>'+x.actualVi+'</td><td class="'+
    (x.status==='WIN'?'green':'red')+'">'+x.status+
    '</td></tr>').join('');
 }catch(e){
  document.getElementById('status').textContent='MẤT KẾT NỐI';
  document.getElementById('prediction').textContent=e.message;
 }
}
refresh();
setInterval(refresh,5000);
</script>
</body>
</html>
"""


# =====================================================
# HTTP SERVER
# =====================================================

class Handler(BaseHTTPRequestHandler):

    def send_json(self, data, status=200):

        body = json.dumps(
            data,
            ensure_ascii=False,
            indent=2
        ).encode("utf-8")

        self.send_response(status)
        self.send_header(
            "Content-Type",
            "application/json; charset=utf-8"
        )
        self.send_header(
            "Cache-Control",
            "no-store"
        )
        self.send_header(
            "Access-Control-Allow-Origin",
            os.getenv("ALLOWED_ORIGIN", "*")
        )
        self.send_header(
            "Content-Length",
            str(len(body))
        )
        self.end_headers()
        self.wfile.write(body)

    def do_OPTIONS(self):

        self.send_response(204)
        self.send_header(
            "Access-Control-Allow-Origin",
            os.getenv("ALLOWED_ORIGIN", "*")
        )
        self.send_header(
            "Access-Control-Allow-Methods",
            "GET, OPTIONS"
        )
        self.send_header(
            "Access-Control-Allow-Headers",
            "Content-Type"
        )
        self.end_headers()

    def do_GET(self):

        path = urlparse(self.path).path

        if path in ("/", "/index.html"):

            body = HTML.encode("utf-8")

            self.send_response(200)
            self.send_header(
                "Content-Type",
                "text/html; charset=utf-8"
            )
            self.send_header(
                "Content-Length",
                str(len(body))
            )
            self.end_headers()
            self.wfile.write(body)

            return

        if path == "/health":

            self.send_json({
                "status": "ok",
                "service": "k3-adapter",
                "time": now_vn(),
                "network": network_snapshot(),
            })

            return

        with LOCK:
            state = load_state()

        stats = stats_summary(state)

        if path == "/api/status":

            self.send_json({
                "status": "ok",
                "network": network_snapshot(),
                "pollInterval": POLL_INTERVAL,
                "configuredHistorySources": len(HISTORY_ENDPOINTS),
                "configuredStateSources": len(STATE_ENDPOINTS),
                "lastDataError": state.get("lastDataError"),
            })

            return

        if path == "/api/predict":

            self.send_json({
                "status": "ok",
                "updatedAt": state["updatedAt"],
                "isReady": state["isReady"],
                "stableCount": state["stableCount"],
                "minRequired": MIN_STABLE_SESSIONS,
                "totalHistory": len(state["history"]),
                "stats": stats,
                "prediction": state["activePrediction"],
                "recentLogs": state["evalLogs"][:20],
                "lastDataError": state.get("lastDataError"),
            })

            return

        if path == "/api/history":

            self.send_json({
                "status": "ok",
                "history": state["history"][-100:],
                "stats": stats,
            })

            return

        self.send_json(
            {"error": "Not Found"},
            404
        )

    def log_message(self, fmt, *args):
        return


# =====================================================
# START
# =====================================================

if __name__ == "__main__":

    print("=" * 55)
    print("K3 1M - API ADAPTER SERVER 2.0")
    print("=" * 55)

    print("History sources:", len(HISTORY_ENDPOINTS))
    print("State sources:", len(STATE_ENDPOINTS))
    print("Port:", PORT)

    if not HISTORY_ENDPOINTS:
        print("[WARNING] Chưa cấu hình K3_HISTORY_URLS")

    thread = threading.Thread(
        target=worker,
        daemon=True
    )
    thread.start()

    server = ThreadingHTTPServer(
        (HOST, PORT),
        Handler
    )

    print("Dashboard: /")
    print("Health: /health")
    print("Prediction: /api/predict")
    print("History: /api/history")

    server.serve_forever()
