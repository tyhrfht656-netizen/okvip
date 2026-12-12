import json
import os
import re
import subprocess
import threading
import time
import urllib.request
import urllib.error
from datetime import datetime, timezone, timedelta
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import urlparse

# ================= CẤU HÌNH HỆ THỐNG =================
STATE_ENDPOINTS = [
    "https://draw.ar-lottery01.com/K3/K3_1M.json?ts={ts}",
    "https://api.bdg88zf.com/api/webapi/GetK3GameIssue?ts={ts}",
]

HISTORY_ENDPOINTS = [
    "https://draw.ar-lottery01.com/K3/K3_1M/GetHistoryIssuePage.json?pageNo=1&pageSize=100&ts={ts}",
    "https://api.bdg88zf.com/api/webapi/GetK3HistoryIssue?pageNo=1&pageSize=100&ts={ts}",
]

STATE_FILE = os.getenv("STATE_FILE", "k3_state.json").strip() or "k3_state.json"

HOST = os.getenv("HOST", "0.0.0.0")
PORT = int(os.getenv("PORT", "10000"))
MIN_STABLE_SESSIONS = 30  # Bắt buộc đủ 30 phiên liên tục ổn định mới phân tích & dự đoán
POLL_INTERVAL = max(8.0, float(os.getenv("POLL_INTERVAL", "12")))  # Không polling dồn dập

# Tùy chọn Telegram & Public Tunnel
TG_BOT_TOKEN = os.getenv("TG_BOT_TOKEN", "").strip()
TG_CHAT_ID = os.getenv("TG_CHAT_ID", "").strip()
ENABLE_TUNNEL = os.getenv("ENABLE_TUNNEL", "0").strip() == "1" and not os.getenv("RENDER")

LON = "LON"
NHO = "NHO"
VN_TZ = timezone(timedelta(hours=7))
STATE_LOCK = threading.Lock()


def now_vn_str():
    return datetime.now(VN_TZ).strftime("%Y-%m-%d %H:%M:%S")


def opp(side):
    return NHO if side == LON else LON


def vi(side):
    return "LỚN" if side == LON else "NHỎ"


def code(side):
    return "L" if side == LON else "N"


# Trạng thái kết nối dùng cho /health và /api/status
NETWORK_STATUS = {
    "lastSuccessAt": None,
    "lastAttemptAt": None,
    "lastError": None,
    "lastHttpStatus": None,
    "lastSource": None,
    "consecutiveFailures": 0,
}
NETWORK_LOCK = threading.Lock()


def _record_network(**kwargs):
    with NETWORK_LOCK:
        NETWORK_STATUS.update(kwargs)


def fetch_json(url, timeout=10):
    """GET JSON có timeout, nhận diện HTTP status; không cố vượt cơ chế chặn của nguồn."""
    _record_network(lastAttemptAt=now_vn_str(), lastSource=url, lastHttpStatus=None)
    req = urllib.request.Request(
        url,
        headers={
            "User-Agent": "Mozilla/5.0 (compatible; K3Dashboard/1.0)",
            "Accept": "application/json",
            "Accept-Language": "vi-VN,vi;q=0.9,en;q=0.7",
        },
        method="GET",
    )
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            status = getattr(resp, "status", 200)
            raw = resp.read().decode("utf-8", errors="replace")
            payload = json.loads(raw)
            if not isinstance(payload, (dict, list)):
                raise ValueError("API trả về JSON không đúng cấu trúc")
            _record_network(
                lastSuccessAt=now_vn_str(),
                lastError=None,
                lastHttpStatus=status,
                consecutiveFailures=0,
            )
            return payload
    except urllib.error.HTTPError as exc:
        detail = f"HTTP {exc.code}"
        try:
            body = exc.read(300).decode("utf-8", errors="replace")
            if body:
                detail += f": {body[:200]}"
        except Exception:
            pass
        _record_network(
            lastError=detail,
            lastHttpStatus=exc.code,
            consecutiveFailures=NETWORK_STATUS["consecutiveFailures"] + 1,
        )
        raise RuntimeError(detail) from exc
    except urllib.error.URLError as exc:
        detail = f"Network error: {getattr(exc, 'reason', exc)}"
        _record_network(
            lastError=detail,
            consecutiveFailures=NETWORK_STATUS["consecutiveFailures"] + 1,
        )
        raise RuntimeError(detail) from exc
    except (TimeoutError, json.JSONDecodeError, ValueError) as exc:
        detail = f"{type(exc).__name__}: {exc}"
        _record_network(
            lastError=detail,
            consecutiveFailures=NETWORK_STATUS["consecutiveFailures"] + 1,
        )
        raise


def parse_item(item):
    if not isinstance(item, dict):
        return None
    issue = str(item.get("issueNumber") or item.get("issue") or "").strip()
    if not issue.isdigit():
        return None
    raw_num = str(item.get("number") or item.get("premium") or "").strip()
    dice = [int(ch) for ch in raw_num if ch in "123456"]
    if len(dice) == 3:
        total = sum(dice)
        dice_str = "-".join(map(str, dice))
        is_triple = (dice[0] == dice[1] == dice[2])
    else:
        total = int(item.get("sum") or item.get("total") or 0)
        dice_str = ""
        is_triple = False
    if total < 3 or total > 18:
        return None
    side = LON if total >= 11 else NHO
    return {
        "issue": issue,
        "result": side,
        "sum": total,
        "dice": dice_str,
        "isTriple": is_triple,
        "numsText": f"{dice_str}={total}" if dice_str else f"Tổng {total}",
    }


def fetch_history_with_fallback(ts):
    last_err = None
    for tpl in HISTORY_ENDPOINTS:
        url = tpl.format(ts=ts)
        try:
            payload = fetch_json(url, timeout=10)
            data_obj = payload.get("data") if isinstance(payload.get("data"), dict) else {}
            raw_list = (
                data_obj.get("list")
                or payload.get("list")
                or (payload.get("data") if isinstance(payload.get("data"), list) else [])
                or []
            )
            parsed = [x for x in (parse_item(it) for it in raw_list) if x]
            if parsed:
                return parsed
        except Exception as e:
            last_err = e
            print(f"[FETCH ERR] {url} -> {e}")
    if last_err:
        print(f"[WARN] Không lấy được dữ liệu lịch sử: {last_err}")
    return []


def fetch_current_issue_with_fallback(ts):
    for tpl in STATE_ENDPOINTS:
        url = tpl.format(ts=ts)
        try:
            payload = fetch_json(url, timeout=8)
            data_obj = payload.get("data") if isinstance(payload.get("data"), dict) else {}
            cur = payload.get("current") or data_obj.get("current") or data_obj
            if isinstance(cur, dict):
                cand = str(cur.get("issueNumber") or cur.get("issue") or "").strip()
                if cand.isdigit():
                    return cand
        except Exception:
            continue
    return ""


def load_state():
    if os.path.exists(STATE_FILE):
        try:
            with open(STATE_FILE, "r", encoding="utf-8") as f:
                data = json.load(f)
                if isinstance(data, dict):
                    data.setdefault("history", [])
                    data.setdefault("evalLogs", [])
                    data.setdefault("ruleStats", {})
                    data.setdefault("ngramStats", {})
                    data.setdefault("activePrediction", None)
                    data.setdefault("netPnl", 0.0)
                    data.setdefault("stableCount", 0)
                    data.setdefault("isReady", False)

                    logs = data.get("evalLogs", [])
                    if "totalWins" not in data or "totalLosses" not in data:
                        data["totalWins"] = sum(1 for x in logs if x.get("status") == "WIN")
                        data["totalLosses"] = sum(1 for x in logs if x.get("status") == "LOSE")
                    data.setdefault("currentStreak", 0)
                    data.setdefault("maxWinStreak", 0)
                    data.setdefault("maxLoseStreak", 0)
                    return data
        except Exception:
            pass
    return {
        "updatedAt": "",
        "history": [],
        "evalLogs": [],
        "ruleStats": {},
        "ngramStats": {},
        "activePrediction": None,
        "netPnl": 0.0,
        "totalWins": 0,
        "totalLosses": 0,
        "currentStreak": 0,
        "maxWinStreak": 0,
        "maxLoseStreak": 0,
        "stableCount": 0,
        "isReady": False,
    }


def get_win_loss_summary(state):
    wins = int(state.get("totalWins", 0))
    losses = int(state.get("totalLosses", 0))
    total = wins + losses
    win_rate = round((wins / total) * 100, 1) if total > 0 else 0.0
    cur_streak = int(state.get("currentStreak", 0))
    if cur_streak > 0:
        streak_text = f"Thắng {cur_streak} tay"
    elif cur_streak < 0:
        streak_text = f"Thua {abs(cur_streak)} tay"
    else:
        streak_text = "0"

    return {
        "totalWins": wins,
        "totalLosses": losses,
        "totalEvaluated": total,
        "winRate": win_rate,
        "currentStreak": cur_streak,
        "streakText": streak_text,
        "maxWinStreak": int(state.get("maxWinStreak", 0)),
        "maxLoseStreak": int(state.get("maxLoseStreak", 0)),
        "netPnl": round(float(state.get("netPnl", 0.0)), 2),
    }


def save_state(state):
    state["updatedAt"] = now_vn_str()
    state["history"] = state["history"][-800:]
    state["evalLogs"] = state["evalLogs"][:300]
    parent = os.path.dirname(os.path.abspath(STATE_FILE))
    os.makedirs(parent, exist_ok=True)
    tmp_file = f"{STATE_FILE}.tmp"
    with open(tmp_file, "w", encoding="utf-8") as f:
        json.dump(state, f, ensure_ascii=False, indent=2)
    os.replace(tmp_file, STATE_FILE)


def send_telegram(text):
    if not TG_BOT_TOKEN or not TG_CHAT_ID:
        return
    try:
        url = f"https://api.telegram.org/bot{TG_BOT_TOKEN}/sendMessage"
        payload = json.dumps({
            "chat_id": TG_CHAT_ID,
            "text": text,
            "parse_mode": "HTML",
            "disable_web_page_preview": True,
        }).encode("utf-8")
        req = urllib.request.Request(url, data=payload, headers={"Content-Type": "application/json"})
        urllib.request.urlopen(req, timeout=6).read()
    except Exception as e:
        print(f"[TG WARN] {e}")


def encode_blocks(seq):
    if not seq:
        return []
    blocks = []
    cur, cnt = seq[0], 1
    for x in seq[1:]:
        if x == cur:
            cnt += 1
        else:
            blocks.append((cur, cnt))
            cur, cnt = x, 1
    blocks.append((cur, cnt))
    return blocks


def calc_run_len(seq):
    if not seq:
        return 0
    last = seq[-1]
    k = 1
    while len(seq) - 1 - k >= 0 and seq[-1 - k] == last:
        k += 1
    return k


def calc_alt_len(seq):
    """Đếm số bước nhảy 1-1 liên tiếp ở cuối chuỗi (alt_len=2 => 3 tay 1-1)."""
    k = 0
    j = len(seq) - 1
    while j - 1 >= 0 and seq[j] != seq[j - 1]:
        k += 1
        j -= 1
    return k


def count_contiguous_tail(history):
    """Đếm số phiên liên tục không bị đứt quãng kỳ ở cuối lịch sử."""
    if not history:
        return 0
    cnt = 1
    for i in range(len(history) - 1, 0, -1):
        cur_iss = int(history[i]["issue"])
        prev_iss = int(history[i - 1]["issue"])
        if cur_iss - prev_iss == 1 or (str(prev_iss).endswith("1440") and str(cur_iss).endswith("0001")):
            cnt += 1
        else:
            break
    return cnt


def detect_repeating_mold(lens):
    """Phát hiện tự động mọi khuôn lặp chu kỳ P = 2, 3, 4."""
    if len(lens) < 4:
        return None

    for p in (4, 3, 2):
        if len(lens) >= 2 * p and lens[-p:] == lens[-2 * p:-p]:
            mold_str = "-".join(map(str, lens[-p:]))
            return (f"Khuôn Lặp Chu Kỳ [{mold_str}] -> Đảo sang vòng mới", True, 0.65)

    for p in (4, 3, 2):
        if len(lens) >= 2 * p:
            prev_cycle = lens[-2 * p:-p]
            curr_prefix = lens[-p:-1]
            curr_last = lens[-1]
            target_len = prev_cycle[-1]
            if prev_cycle[:-1] == curr_prefix and curr_last < target_len:
                mold_str = "-".join(map(str, prev_cycle))
                return (f"Khuôn Đang Chạy [{mold_str}] ({curr_last}/{target_len}) -> Bám nhịp", False, 0.64)

    return None


def update_online_learning(state, new_items):
    """Nạp liên tục & huấn luyện mô hình N-gram (2..7 tay) theo thời gian thực."""
    hist = state["history"]
    existing_issues = {x["issue"] for x in hist}
    added = [it for it in new_items if it["issue"] not in existing_issues]
    if not added:
        return 0

    added.sort(key=lambda x: int(x["issue"]))
    ngram = state.setdefault("ngramStats", {})

    for it in added:
        seq = [x["result"] for x in hist[-15:]]
        target_bit = "L" if it["result"] == LON else "N"
        for k in range(2, 8):
            if len(seq) >= k:
                key = "".join(code(s) for s in seq[-k:])
                rec = ngram.setdefault(key, {"L": 0.0, "N": 0.0})
                rec["L"] = round(rec["L"] * 0.992 + (1.0 if target_bit == "L" else 0.0), 4)
                rec["N"] = round(rec["N"] * 0.992 + (1.0 if target_bit == "N" else 0.0), 4)
        hist.append(it)

    hist.sort(key=lambda x: int(x["issue"]))
    return len(added)


def predict_next_issue(state, next_issue):
    hist = state["history"]
    stable_cnt = count_contiguous_tail(hist)
    state["stableCount"] = stable_cnt
    state["isReady"] = stable_cnt >= MIN_STABLE_SESSIONS

    # KHÓA AN TOÀN: Chưa đủ 30 phiên ổn định -> Không dự đoán
    if stable_cnt < MIN_STABLE_SESSIONS:
        return {
            "ready": False,
            "issue": next_issue or "--",
            "side": None,
            "pickVi": "ĐANG NẠP DỮ LIỆU",
            "confPct": 0.0,
            "ruleName": f"Chờ đủ {MIN_STABLE_SESSIONS} phiên ổn định ({stable_cnt}/{MIN_STABLE_SESSIONS})",
            "tier": "Khởi Tạo & Ổn Định Dữ Liệu",
            "balanceInfo": f"Ổn định: {stable_cnt}/{MIN_STABLE_SESSIONS} phiên",
            "recentBlocks": "--",
            "createdAt": now_vn_str(),
        }

    recent_hist = hist[-60:]
    seq = [x["result"] for x in recent_hist]
    sums = [x["sum"] for x in recent_hist]
    last_item = recent_hist[-1]

    blocks = encode_blocks(seq)
    lens = [b[1] for b in blocks]
    last_side = seq[-1]
    run_len = calc_run_len(seq)
    alt_len = calc_alt_len(seq)

    w20 = seq[-20:]
    cnt_l20 = sum(1 for x in w20 if x == LON)
    ratio_l20 = cnt_l20 / len(w20)

    w30 = seq[-30:]
    cnt_l30 = sum(1 for x in w30 if x == LON)
    ratio_l30 = cnt_l30 / len(w30)

    all_seq = [x["result"] for x in hist[-100:]]
    ratio_l100 = sum(1 for x in all_seq if x == LON) / len(all_seq)
    avg_sum5 = sum(sums[-5:]) / 5.0

    ngram = state.get("ngramStats", {})
    p_ngram = 0.5
    ngram_weight = 0.0
    for k in (7, 6, 5, 4, 3, 2):
        if len(seq) >= k:
            key = "".join(code(s) for s in seq[-k:])
            rec = ngram.get(key)
            if rec and (rec["L"] + rec["N"]) >= 3.0:
                tot = rec["L"] + rec["N"]
                p_k = (rec["L"] + 1.5) / (tot + 3.0)
                w_k = min(1.0, tot / 15.0) * (0.25 * k)
                p_ngram = (p_ngram * ngram_weight + p_k * w_k) / (ngram_weight + w_k)
                ngram_weight += w_k

    rules = []

    # --- TẦNG 1: NHÓM BỆT (NGẮN, TRUNG, DÀI, SIÊU DÀI) ---
    rules.extend([
        ("Tầng 1 • Bệt Siêu Dài", "Bệt Rồng Siêu Dài (≥8 tay -> Bẻ đỉnh rồng)", 0.68,
         run_len >= 8, opp(last_side)),
        ("Tầng 1 • Bệt Dài", "Bệt Dài (6-7 tay -> Bẻ cầu rồng)", 0.66,
         6 <= run_len <= 7, opp(last_side)),
        ("Tầng 1 • Bệt Trung", "Bệt Trung 5 Tay -> Bẻ đảo chiều", 0.64,
         run_len == 5, opp(last_side)),
        ("Tầng 1 • Bệt Trung", "Bệt Trung 4 Tay -> Bẻ sớm tay 5", 0.63,
         run_len == 4, opp(last_side)),
    ])

    # --- TẦNG 2: KHUÔN CẦU ĐỘNG & KHUÔN ĐỐI XỨNG / BẬC THANG / CẶP ĐỀU ---
    dyn_mold = detect_repeating_mold(lens)
    if dyn_mold:
        m_name, is_flip, m_conf = dyn_mold
        rules.append((
            "Tầng 2 • Khuôn Chu Kỳ Động",
            m_name,
            m_conf,
            True,
            opp(last_side) if is_flip else last_side
        ))

    rules.extend([
        ("Tầng 2 • Khuôn Bậc Thang", "Khuôn Bậc Thang 4 Nhịp [1-2-3-4 / 4-3-2-1] -> Đảo chiều", 0.66,
         len(lens) >= 4 and lens[-4:] in ([1, 2, 3, 4], [4, 3, 2, 1]), opp(last_side)),
        ("Tầng 2 • Khuôn Bậc Thang", "Khuôn Bậc Thang 3 Nhịp [1-2-3 / 3-2-1] -> Đảo chiều", 0.64,
         len(lens) >= 3 and lens[-3:] in ([1, 2, 3], [3, 2, 1]), opp(last_side)),
        ("Tầng 2 • Khuôn Bậc Thang", "Khuôn Bậc Thang Đang Lên [1-2-2] -> Bám lên 3", 0.62,
         len(lens) >= 3 and lens[-3:] == [1, 2, 2], last_side),
        ("Tầng 2 • Khuôn Bậc Thang", "Khuôn Bậc Thang Nhân Đôi [1-2-4 / 4-2-1] -> Đảo chiều", 0.63,
         len(lens) >= 3 and lens[-3:] in ([1, 2, 4], [4, 2, 1]), opp(last_side)),

        ("Tầng 2 • Khuôn Đối Xứng", "Khuôn Gương 4 Nhịp [2-1-1-2 / 1-2-2-1] -> Đảo chiều", 0.64,
         len(lens) >= 4 and lens[-4:] in ([2, 1, 1, 2], [1, 2, 2, 1]), opp(last_side)),
        ("Tầng 2 • Khuôn Đối Xứng", "Khuôn Gương Rộng [3-1-1-3 / 1-3-3-1] -> Đảo chiều", 0.64,
         len(lens) >= 4 and lens[-4:] in ([3, 1, 1, 3], [1, 3, 3, 1]), opp(last_side)),
        ("Tầng 2 • Khuôn Đối Xứng", "Khuôn Gương Lớn [3-1-3 / 1-3-1 / 3-2-3 / 2-3-2] -> Đảo chiều", 0.63,
         len(lens) >= 3 and lens[-3:] in ([3, 1, 3], [1, 3, 1], [3, 2, 3], [2, 3, 2]), opp(last_side)),
        ("Tầng 2 • Khuôn Đối Xứng", "Khuôn Gương Ngắn [2-1-2 / 1-2-1] -> Đảo chiều", 0.62,
         len(lens) >= 3 and lens[-3:] in ([2, 1, 2], [1, 2, 1]), opp(last_side)),

        ("Tầng 2 • Khuôn Nhịp Đều", "Khuôn Cặp Đôi Dài [2-2-2-2] -> Bẻ cặp", 0.65,
         len(lens) >= 4 and lens[-4:] == [2, 2, 2, 2], opp(last_side)),
        ("Tầng 2 • Khuôn Nhịp Đều", "Khuôn Cặp Đôi [2-2-2] -> Đảo chiều", 0.64,
         len(lens) >= 3 and lens[-3:] == [2, 2, 2], opp(last_side)),
        ("Tầng 2 • Khuôn Nhịp Đều", "Khuôn Cặp Ba Dài [3-3-3] -> Bẻ cặp ba", 0.65,
         len(lens) >= 3 and lens[-3:] == [3, 3, 3], opp(last_side)),
        ("Tầng 2 • Khuôn Nhịp Đều", "Khuôn Cặp Ba [3-3] -> Đảo chiều", 0.63,
         len(lens) >= 2 and lens[-2:] == [3, 3], opp(last_side)),
        ("Tầng 2 • Khuôn Nhịp Đều", "Khuôn Cặp Bốn [4-4] -> Đảo chiều", 0.64,
         len(lens) >= 2 and lens[-2:] == [4, 4], opp(last_side)),

        ("Tầng 2 • Khuôn 5-6 Phiên", "Khuôn Nghiêng Sâu [5-1 / 1-5 / 4-1 / 1-4] -> Đảo chiều", 0.63,
         len(lens) >= 2 and lens[-2:] in ([5, 1], [1, 5], [4, 1], [1, 4]), opp(last_side)),
        ("Tầng 2 • Khuôn 5-6 Phiên", "Khuôn Nghiêng Vừa [4-2 / 2-4 / 3-2 / 2-3] -> Đảo chiều", 0.62,
         len(lens) >= 2 and lens[-2:] in ([4, 2], [2, 4], [3, 2], [2, 3]), opp(last_side)),
        ("Tầng 2 • Khuôn 5-6 Phiên", "Khuôn Xen Kẽ Cặp [2-1-2-1 / 1-2-1-2] -> Đảo chiều", 0.63,
         len(lens) >= 4 and lens[-4:] in ([2, 1, 2, 1], [1, 2, 1, 2]), opp(last_side)),
        ("Tầng 2 • Khuôn 5-6 Phiên", "Khuôn [3-1-1] -> Bám nhịp 1 thành [3-1-2]", 0.62,
         len(lens) >= 3 and lens[-3:] == [3, 1, 1], last_side),
        ("Tầng 2 • Khuôn 5-6 Phiên", "Khuôn [1-1-3] -> Đảo chiều", 0.62,
         len(lens) >= 3 and lens[-3:] == [1, 1, 3], opp(last_side)),
    ])

    # --- TẦNG 3: NHÓM CẦU 1-1 (NGẮN, TRUNG, DÀI & GÃY NHỊP) ---
    rules.extend([
        ("Tầng 3 • Cầu 1-1 Dài", "Cầu 1-1 Dài / Rồng Đảo (≥7 tay -> Đảo theo dây)", 0.65,
         alt_len >= 6, opp(last_side)),
        ("Tầng 3 • Cầu 1-1 Trung", "Cầu 1-1 Trung (5-6 tay -> Đảo chiều)", 0.63,
         4 <= alt_len <= 5, opp(last_side)),
        ("Tầng 3 • Cầu 1-1 Ngắn", "Cầu 1-1 Ngắn (3-4 tay -> Đảo chiều)", 0.61,
         2 <= alt_len <= 3, opp(last_side)),
        ("Tầng 3 • Cầu 1-1 Gãy Nhịp", "Cầu 1-1 Gãy Nhịp [1-1-2 / 2-1-1] -> Đảo chiều", 0.61,
         len(lens) >= 3 and lens[-3:] in ([1, 1, 2], [2, 1, 1]), opp(last_side)),
    ])

    # --- TẦNG 4: CẦU NGẮN CƠ BẢN & CẦU BÃO / TỔNG ĐIỂM ---
    rules.extend([
        ("Tầng 4 • Cầu Ngắn Cơ Bản", "Cầu 2-2 Ngắn (Cặp đôi) -> Đảo chiều", 0.61,
         len(lens) >= 2 and lens[-2:] == [2, 2], opp(last_side)),
        ("Tầng 4 • Cầu Ngắn Cơ Bản", "Cầu 2-1 Ngắn -> Bám nhịp 1 thành 2-2", 0.60,
         len(lens) >= 2 and lens[-2:] == [2, 1], last_side),
        ("Tầng 4 • Cầu Ngắn Cơ Bản", "Cầu 1-2 Ngắn -> Đảo sang 1", 0.60,
         len(lens) >= 2 and lens[-2:] == [1, 2], opp(last_side)),
        ("Tầng 4 • Bệt Ngắn", "Bệt Ngắn 3 Tay -> Bẻ nhẹ sang đảo", 0.59,
         run_len == 3, opp(last_side)),
        ("Tầng 4 • Cầu Bão & Tổng", "Cầu Hồi Sau Bão (Triple) -> Đảo chiều", 0.61,
         last_item.get("isTriple", False), opp(last_side)),
        ("Tầng 4 • Cầu Bão & Tổng", "Cầu Tổng Cực Lệch 5P -> Hồi cân bằng", 0.60,
         avg_sum5 >= 13.8 or avg_sum5 <= 7.2, NHO if avg_sum5 >= 13.8 else LON),
    ])

    rule_stats = state.get("ruleStats", {})
    matched = [r for r in rules if r[3]]

    healthy = [r for r in matched if rule_stats.get(r[1], {}).get("streakLose", 0) < 2]
    chosen = healthy[0] if healthy else (matched[0] if matched else None)

    # --- TẦNG 5: TỰ CÂN BẰNG 30P & HỌC CHUỖI N-GRAM ---
    if chosen:
        tier, rule_name, base_conf, _, side = chosen
    else:
        if abs(ratio_l30 - 0.5) >= 0.14:
            tier = "Tầng 5 • Tự Cân Bằng 30P"
            rule_name = f"Tự Cân Bằng Lệch 30P ({cnt_l30}L/{len(w30)-cnt_l30}N)"
            side = NHO if ratio_l30 > 0.5 else LON
            base_conf = 0.60
        else:
            tier = "Tầng 5 • Học Chuỗi N-gram"
            rule_name = "Model Chuỗi N-gram (2-7 tay) + Cân Bằng 100P"
            blend = 0.65 * p_ngram + 0.35 * (1.0 - ratio_l100 if abs(ratio_l100 - 0.5) > 0.08 else ratio_l100)
            side = LON if blend >= 0.5 else NHO
            base_conf = 0.54 + min(0.11, abs(blend - 0.5) * 0.65)

    st = rule_stats.get(rule_name)
    if st and st.get("total", 0) >= 3:
        wr = st["wins"] / st["total"]
        base_conf = base_conf * 0.7 + wr * 0.3
    if st and st.get("streakLose", 0) >= 2:
        base_conf -= 0.04

    conf_pct = round(max(51.5, min(70.0, base_conf * 100)), 1)
    recent_blocks = "-".join(f"{code(b[0])}{b[1]}" for b in blocks[-9:])

    return {
        "ready": True,
        "issue": next_issue,
        "side": side,
        "pickVi": vi(side),
        "confPct": conf_pct,
        "ruleName": rule_name,
        "tier": tier,
        "balanceInfo": f"20P: {cnt_l20}L/{len(w20)-cnt_l20}N | 30P: {cnt_l30}L/{len(w30)-cnt_l30}N",
        "recentBlocks": recent_blocks,
        "createdAt": now_vn_str(),
    }


def run_cycle():
    ts = int(time.time() * 1000)
    parsed = fetch_history_with_fallback(ts)

    with STATE_LOCK:
        state = load_state()
        added_count = update_online_learning(state, parsed) if parsed else 0

        stable_cnt = count_contiguous_tail(state["history"])
        state["stableCount"] = stable_cnt
        state["isReady"] = stable_cnt >= MIN_STABLE_SESSIONS

        if state["history"]:
            latest = state["history"][-1]
            by_issue = {x["issue"]: x for x in state["history"]}

            # 1. Chấm kết quả phiên dự đoán trước đó & cập nhật Tổng Thắng / Tổng Thua
            pred = state.get("activePrediction")
            if pred and pred.get("ready") and pred.get("issue") in by_issue:
                actual = by_issue[pred["issue"]]
                is_win = pred["side"] == actual["result"]
                delta = 0.95 if is_win else -1.0
                state["netPnl"] = round(float(state.get("netPnl", 0.0)) + delta, 2)

                if is_win:
                    state["totalWins"] = int(state.get("totalWins", 0)) + 1
                    cur_s = int(state.get("currentStreak", 0))
                    state["currentStreak"] = cur_s + 1 if cur_s >= 0 else 1
                    state["maxWinStreak"] = max(int(state.get("maxWinStreak", 0)), state["currentStreak"])
                else:
                    state["totalLosses"] = int(state.get("totalLosses", 0)) + 1
                    cur_s = int(state.get("currentStreak", 0))
                    state["currentStreak"] = cur_s - 1 if cur_s <= 0 else -1
                    state["maxLoseStreak"] = max(int(state.get("maxLoseStreak", 0)), abs(state["currentStreak"]))

                r_name = pred["ruleName"]
                rs = state.setdefault("ruleStats", {}).setdefault(r_name, {"wins": 0, "total": 0, "streakLose": 0})
                rs["total"] += 1
                if is_win:
                    rs["wins"] += 1
                    rs["streakLose"] = 0
                else:
                    rs["streakLose"] += 1

                for k, v in state["ruleStats"].items():
                    if k != r_name and v.get("streakLose", 0) >= 2:
                        v["streakLose"] = 1

                state["evalLogs"].insert(0, {
                    "issue": actual["issue"],
                    "pickVi": pred["pickVi"],
                    "actualVi": vi(actual["result"]),
                    "numsText": actual["numsText"],
                    "confPct": pred["confPct"],
                    "ruleName": r_name,
                    "status": "WIN" if is_win else "LOSE",
                    "cumPnl": state["netPnl"],
                    "time": now_vn_str(),
                })
                state["activePrediction"] = None

            # 2. Xác định kỳ kế tiếp
            next_issue = fetch_current_issue_with_fallback(ts)
            if not next_issue or not next_issue.isdigit() or int(next_issue) <= int(latest["issue"]):
                next_issue = str(int(latest["issue"]) + 1)

            # 3. Phân tích & dự đoán (Chỉ mở khóa khi đủ >= 30 phiên ổn định)
            cur_pred = state.get("activePrediction")
            need_recalc = (
                not cur_pred
                or cur_pred.get("issue") != next_issue
                or (not cur_pred.get("ready") and stable_cnt >= MIN_STABLE_SESSIONS)
            )

            if need_recalc:
                new_pred = predict_next_issue(state, next_issue)
                state["activePrediction"] = new_pred
                stats = get_win_loss_summary(state)
                if new_pred["ready"]:
                    msg = (
                        f"🎯 <b>K3 1M • PHIÊN #{new_pred['issue']}</b>\n"
                        f"👉 Dự đoán: <b>{new_pred['pickVi']}</b> (Tỉ lệ: <b>{new_pred['confPct']}%</b>)\n"
                        f"🏷 Nhóm: <i>{new_pred['tier']}</i>\n"
                        f"📐 Cầu bắt: <code>{new_pred['ruleName']}</code>\n"
                        f"🎵 Nhịp gần: <code>{new_pred['recentBlocks']}</code>\n"
                        f"📊 {new_pred['balanceInfo']} | Ổn định: {state['stableCount']}P\n"
                        f"🏆 Thống kê: <b>{stats['totalWins']} Thắng</b> - <b>{stats['totalLosses']} Thua</b> (WR: <b>{stats['winRate']}%</b>) | Lũy kế: <b>{stats['netPnl']:+.2f} đv</b>"
                    )
                    print(re.sub(r"<[^>]+>", "", msg))
                    send_telegram(msg)
                else:
                    print(f"[{now_vn_str()}] {new_pred['ruleName']}")
        else:
            state["activePrediction"] = predict_next_issue(state, "--")

        save_state(state)
        if added_count > 0:
            stats = get_win_loss_summary(state)
            print(
                f"[{now_vn_str()}] +Nạp {added_count}P | Tổng học: {len(state['history'])}P | "
                f"Ổn định: {state['stableCount']}P | Thắng/Thua: {stats['totalWins']}W-{stats['totalLosses']}L ({stats['winRate']}%)"
            )


def background_worker():
    """Luồng nền có backoff cả khi hàm lấy dữ liệu trả danh sách rỗng."""
    failures = 0
    while True:
        try:
            run_cycle()
            with NETWORK_LOCK:
                net_failures = int(NETWORK_STATUS.get("consecutiveFailures", 0))
                net_error = NETWORK_STATUS.get("lastError")
            if net_failures:
                failures = min(max(failures + 1, net_failures), 6)
                delay = min(POLL_INTERVAL * (2 ** failures), 180)
                print(f"[API WARN] {net_error or 'Nguồn chưa phản hồi'} | thử lại sau {delay:.0f}s")
            else:
                failures = 0
                delay = POLL_INTERVAL
        except Exception as err:
            failures = min(failures + 1, 6)
            delay = min(POLL_INTERVAL * (2 ** failures), 180)
            print(f"[WORKER ERR] {err} | thử lại sau {delay:.0f}s")
        time.sleep(delay)


def start_public_tunnel(port):
    """Tự động mở link công khai miễn phí qua cloudflared nếu có cài đặt."""
    try:
        proc = subprocess.Popen(
            ["cloudflared", "tunnel", "--url", f"http://127.0.0.1:{port}"],
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            text=True,
        )
        for line in proc.stdout:
            m = re.search(r"https://[a-zA-Z0-9-]+\.trycloudflare\.com", line)
            if m:
                print(f"\n🌐 PUBLIC LINK TRỰC TIẾP: {m.group(0)}")
                print(f"🔗 API JSON LINK:         {m.group(0)}/api/predict\n")
                break
    except FileNotFoundError:
        print("[INFO] Không tìm thấy 'cloudflared', server chạy ở chế độ Local/VPS IP.")


DASHBOARD_HTML = """<!DOCTYPE html>
<html lang="vi">
<head>
<meta charset="UTF-8">
<meta name="viewport" content="width=device-width, initial-scale=1.0">
<title>K3 1M AI Predictor • Live Server</title>
<style>
  body { background:#0b0f19; color:#e2e8f0; font-family:system-ui,-apple-system,sans-serif; margin:0; padding:16px; }
  .wrap { max-width:780px; margin:0 auto; }
  .card { background:#131b2e; border:1px solid #1e293b; border-radius:12px; padding:16px; margin-bottom:14px; }
  .badge { display:inline-block; padding:4px 10px; border-radius:999px; font-size:12px; font-weight:700; }
  .ok { background:#064e3b; color:#34d399; }
  .wait { background:#78350f; color:#fbbf24; }
  .stats-grid { display:grid; grid-template-columns:repeat(4, 1fr); gap:10px; margin-top:12px; }
  .stat-box { background:#0f172a; border:1px solid #1e293b; border-radius:10px; padding:10px; text-align:center; }
  .stat-label { font-size:11px; color:#94a3b8; text-transform:uppercase; }
  .stat-val { font-size:20px; font-weight:800; margin-top:4px; }
  .c-win { color:#34d399; }
  .c-lose { color:#f87171; }
  .c-rate { color:#38bdf8; }
  .pick-lon { color:#38bdf8; font-size:32px; font-weight:800; }
  .pick-nho { color:#fb7185; font-size:32px; font-weight:800; }
  .mono { font-family:ui-monospace,SFMono-Regular,monospace; background:#0f172a; padding:4px 8px; border-radius:6px; }
  table { width:100%; border-collapse:collapse; font-size:13px; }
  th, td { padding:8px; border-bottom:1px solid #1e293b; text-align:left; }
  .win { color:#34d399; font-weight:700; }
  .lose { color:#f87171; font-weight:700; }
  @media (max-width:600px) { .stats-grid { grid-template-columns:repeat(2, 1fr); } }
</style>
</head>
<body>
<div class="wrap">
  <div class="card">
    <div style="display:flex;justify-content:space-between;align-items:center;">
      <h2 style="margin:0;">🎯 K3 1M • AI PATTERN ENGINE</h2>
      <span id="statusBadge" class="badge wait">Đang kết nối...</span>
    </div>
    <p style="color:#94a3b8;font-size:13px;margin-bottom:8px;" id="metaInfo">--</p>

    <div class="stats-grid">
      <div class="stat-box">
        <div class="stat-label">Tổng Thắng</div>
        <div class="stat-val c-win" id="stWin">0</div>
      </div>
      <div class="stat-box">
        <div class="stat-label">Tổng Thua</div>
        <div class="stat-val c-lose" id="stLose">0</div>
      </div>
      <div class="stat-box">
        <div class="stat-label">Tỉ Lệ Thắng</div>
        <div class="stat-val c-rate" id="stRate">0.0%</div>
      </div>
      <div class="stat-box">
        <div class="stat-label">Lũy Kế / Chuỗi</div>
        <div class="stat-val" id="stPnl">+0.00</div>
      </div>
    </div>

    <div id="predBox" style="margin-top:16px;padding-top:14px;border-top:1px solid #1e293b;">Đang tải dữ liệu...</div>
  </div>

  <div class="card">
    <h3 style="margin-top:0;">📜 Lịch Sử Chấm Cầu Gần Nhất</h3>
    <table>
      <thead><tr><th>Phiên</th><th>Dự đoán</th><th>Kết quả</th><th>Cầu bắt</th><th>Trạng thái</th></tr></thead>
      <tbody id="logBody"></tbody>
    </table>
  </div>
</div>
<script>
async function refresh() {
  try {
    const res = await fetch('/api/predict');
    const d = await res.json();
    const p = d.prediction || {};
    const st = d.stats || {};
    const stable = d.stableCount ?? 0;
    const reqMin = d.minRequired ?? 30;

    const badge = document.getElementById('statusBadge');
    badge.className = 'badge ' + (p.ready ? 'ok' : 'wait');
    badge.textContent = p.ready ? `SẴN SÀNG (${stable}P ổn định)` : `NẠP ỔN ĐỊNH (${stable}/${reqMin})`;

    document.getElementById('metaInfo').textContent =
      `Cập nhật: ${d.updatedAt || '--'} | Tổng học: ${d.totalHistory ?? 0} phiên | Đã chốt: ${st.totalEvaluated ?? 0} phiên`;

    document.getElementById('stWin').textContent = st.totalWins ?? 0;
    document.getElementById('stLose').textContent = st.totalLosses ?? 0;
    document.getElementById('stRate').textContent = `${st.winRate ?? 0}%`;

    const pnl = st.netPnl ?? 0;
    const pnlEl = document.getElementById('stPnl');
    pnlEl.className = 'stat-val ' + (pnl >= 0 ? 'c-win' : 'c-lose');
    pnlEl.textContent = `${pnl >= 0 ? '+' : ''}${pnl} đv`;
    pnlEl.title = `Chuỗi hiện tại: ${st.streakText || 0} | Max Thắng: ${st.maxWinStreak || 0} | Max Thua: ${st.maxLoseStreak || 0}`;

    if (!p.ready) {
      const waitMsg = p.ruleName || `Đang nạp dữ liệu & chờ đủ ${reqMin} phiên ổn định (${stable}/${reqMin})`;
      document.getElementById('predBox').innerHTML = `<div style="color:#fbbf24;font-weight:700;font-size:18px;">⏳ ${waitMsg}</div>`;
    } else {
      const cls = p.side === 'LON' ? 'pick-lon' : 'pick-nho';
      document.getElementById('predBox').innerHTML = `
        <div>Phiên kế tiếp: <span class="mono">#${p.issue}</span> • Chuỗi hiện tại: <b>${st.streakText || '0'}</b></div>
        <div class="${cls}" style="margin:8px 0;">${p.pickVi} (${p.confPct}%)</div>
        <div>Nhóm cầu: <b>${p.tier}</b></div>
        <div style="margin:6px 0;">Mẫu cầu: <span class="mono">${p.ruleName}</span></div>
        <div>Nhịp gần: <span class="mono">${p.recentBlocks}</span> • ${p.balanceInfo}</div>
      `;
    }

    const tbody = document.getElementById('logBody');
    tbody.innerHTML = (d.recentLogs || []).map(x => `
      <tr>
        <td>#${x.issue}</td>
        <td><b>${x.pickVi}</b></td>
        <td>${x.actualVi} (${x.numsText})</td>
        <td style="font-size:12px;color:#94a3b8;">${x.ruleName}</td>
        <td class="${x.status === 'WIN' ? 'win' : 'lose'}">${x.status}</td>
      </tr>
    `).join('');
  } catch (e) {
    const badge = document.getElementById('statusBadge');
    if (badge) {
      badge.className = 'badge wait';
      badge.textContent = 'MẤT KẾT NỐI BACKEND';
    }
    const box = document.getElementById('predBox');
    if (box) box.textContent = 'Không đọc được backend. Kiểm tra URL backend, HTTPS và CORS.';
  }
}
refresh();
setInterval(refresh, 5000);
</script>
</body>
</html>
"""


class K3RequestHandler(BaseHTTPRequestHandler):
    def _send_json(self, payload, status=200):
        body = json.dumps(payload, ensure_ascii=False, indent=2).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Access-Control-Allow-Origin", os.getenv("ALLOWED_ORIGIN", "*"))
        self.send_header("Access-Control-Allow-Methods", "GET, OPTIONS")
        self.send_header("Access-Control-Allow-Headers", "Content-Type")
        self.send_header("Cache-Control", "no-store")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def do_OPTIONS(self):
        self.send_response(204)
        self.send_header("Access-Control-Allow-Origin", os.getenv("ALLOWED_ORIGIN", "*"))
        self.send_header("Access-Control-Allow-Methods", "GET, OPTIONS")
        self.send_header("Access-Control-Allow-Headers", "Content-Type")
        self.end_headers()

    def _send_html(self, html):
        body = html.encode("utf-8")
        self.send_response(200)
        self.send_header("Content-Type", "text/html; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def do_GET(self):
        path = urlparse(self.path).path
        with STATE_LOCK:
            state = load_state()

        stats = get_win_loss_summary(state)

        if path == "/" or path == "/index.html":
            self._send_html(DASHBOARD_HTML)
        elif path == "/health":
            with NETWORK_LOCK:
                net = dict(NETWORK_STATUS)
            self._send_json({"status": "ok", "service": "k3-backend", "time": now_vn_str(), "network": net})
        elif path == "/api/status":
            with NETWORK_LOCK:
                net = dict(NETWORK_STATUS)
            self._send_json({"status": "ok", "network": net, "pollInterval": POLL_INTERVAL})
        elif path == "/api/predict":
            self._send_json({
                "status": "ok",
                "updatedAt": state.get("updatedAt"),
                "isReady": state.get("isReady", False),
                "stableCount": state.get("stableCount", 0),
                "minRequired": MIN_STABLE_SESSIONS,
                "totalHistory": len(state.get("history", [])),
                "stats": stats,
                "prediction": state.get("activePrediction"),
                "recentLogs": state.get("evalLogs", [])[:15],
            })
        elif path == "/api/history":
            self._send_json({
                "status": "ok",
                "stats": stats,
                "history": state.get("history", [])[-100:],
                "ruleStats": state.get("ruleStats", {}),
            })
        else:
            self._send_json({"error": "Not Found"}, status=404)

    def log_message(self, format, *args):
        return


if __name__ == "__main__":
    if os.getenv("RUN_ONCE") == "1":
        run_cycle()
    else:
        worker = threading.Thread(target=background_worker, daemon=True)
        worker.start()

        if ENABLE_TUNNEL:
            threading.Thread(target=start_public_tunnel, args=(PORT,), daemon=True).start()

        server = ThreadingHTTPServer((HOST, PORT), K3RequestHandler)
        print("====================================================")
        print("🚀 K3 1M SERVER ĐANG CHẠY LIÊN TỤC!")
        print(f"🔗 Link Giao Diện Web : http://localhost:{PORT}/")
        print(f"🔗 Link API Dự Đoán   : http://localhost:{PORT}/api/predict")
        print(f"🔗 Link API Lịch Sử   : http://localhost:{PORT}/api/history")
        print(f"🛡️  Chế độ an toàn     : Đủ {MIN_STABLE_SESSIONS} phiên ổn định mới xuất cầu")
        print("====================================================")
        server.serve_forever()
