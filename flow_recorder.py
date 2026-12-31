"""
盤中資金流記錄器（給「即時資金流」頁面用）
由 Render 伺服器在交易日 08:57 啟動（GitHub Actions 只留手動備援），記錄 09:00–13:30 各產業的主動買賣淨額，
每分鐘把當天結果存到 flow 分支的 today.json（只保留當天，隔天自動覆蓋）。

外／內盤判斷（證交所 mis 即時資料，全部上市櫃普通股每 30 秒一輪）：
  成交價 >= 上一次的最佳賣價 → 外盤（主動買）
  成交價 <= 上一次的最佳買價 → 內盤（主動賣）
  介於中間 → 看價格升降；價格不變沿用上一次方向
開盤第一筆（集合競價）與 13:25 之後的收盤集合競價不計入。
若程式晚於開盤才啟動，已成交的部分用收盤位置（CLV）估算，並在檔案中標記 seeded。
"""
import json
import os
import subprocess
import sys
import threading
import time
from datetime import datetime, timedelta, timezone

import requests

TW = timezone(timedelta(hours=8))
MIS = "https://mis.twse.com.tw/stock/api/getStockInfo.jsp"
POLL_SEC = 60     # 證交所 MIS：每 60 秒一輪（30 秒＋同時 3 個請求會被證交所封鎖）
SJ_POLL_SEC = int(os.environ.get("SJ_POLL_SEC", "60"))   # 永豐金：每 60 秒一輪（11-23 試過 30 秒，每輪約 0.8 MB、全天約 450 MB 太接近 500 MB 上限，使用者決定改回 60 秒）
CURRENT = {}      # 最新一輪的 payload（server.py 直接從記憶體讀，不必繞 GitHub）
FULL = os.environ.get("FULL_UNIVERSE", "1") == "1"   # 1＝全部上市櫃普通股；0＝各產業前 20 名
TOP_N = int(os.environ.get("TOP_N", "20"))   # 每個產業取近 20 日成交金額前 N 名
DATA_DIR = os.environ.get("DATA_DIR", "databr")  # data 分支（含每日成交量）
PUSH_SEC = 25   # 每輪抓完就存檔（約 30 秒一次）
SEED_K = 0.25
START = 9 * 60          # 09:00
AUCTION = 13 * 60 + 25  # 13:25 起收盤集合競價
END = 13 * 60 + 46      # 13:46 收工：台指期日盤 13:45 收盤（12-02 使用者要求記到 13:45）；股票最後一筆常到 13:35 才出來，也一起收進來
OUT_DIR = os.environ.get("FLOW_DIR", "flowout")
REPO = os.environ.get("GITHUB_REPOSITORY", "")
TOKEN = os.environ.get("GH_TOKEN", "")
WRITER = os.environ.get("FLOW_WRITER", "actions")      # 誰在記錄：actions 或 render
API_TOKEN = os.environ.get("GH_WRITE_TOKEN", "")        # Render 用：可寫入 repo 的金鑰（走 GitHub API，不需要 git）
API_REPO = os.environ.get("FLOW_REPO", REPO or "Levi56892/twse-mcp")

# 備用清單：自動挑選失敗時才用（g：e 電子、t 傳產、f 金融）
SECTORS = [
    ("半導體", "e", "2330 2454 2303 3711 2379 3034 6415 3443 3661 2344 2408 5347 6488 3105 5483"),
    ("電子零組件", "e", "2308 3037 2327 2383 3044 2368 2059 3533 8046 2313"),
    ("電腦及週邊", "e", "2382 3231 2357 2376 2356 2353 6669 2301 2395 2324 3017"),
    ("光電", "e", "3008 2409 3481 6176 3406 3714"),
    ("通信網路", "e", "2412 3045 4904 2345 5388 6285 3596"),
    ("電子通路", "e", "3702 2347 3036 8112"),
    ("其他電子", "e", "2317 2360 6409 2404 3030 6139"),
    ("資訊服務", "e", "6214 2471 2480"),
    ("電機機械", "t", "1504 1519 1503 1513 2049 1514"),
    ("電器電纜", "t", "1605 1609 1608"),
    ("塑膠", "t", "1301 1303 1326 1304 1308"),
    ("化學工業", "t", "1722 1710 4763 1717"),
    ("生技醫療", "t", "6446 1795 4743 4147 6472 1760"),
    ("鋼鐵", "t", "2002 2027 2014 2006 2015"),
    ("航運", "t", "2603 2609 2615 2618 2610 2637"),
    ("汽車", "t", "2207 2201 1319 2204"),
    ("食品", "t", "1216 1227 1210 1229"),
    ("紡織纖維", "t", "1402 1476 1477 1440"),
    ("水泥", "t", "1101 1102"),
    ("建材營造", "t", "2542 2501 5522 2548 2545"),
    ("油電燃氣", "t", "6505 9908 8926"),
    ("貿易百貨", "t", "2912 5904 2903 8454"),
    ("玻璃陶瓷", "t", "1802 1806"),
    ("綠能環保", "t", "9930 3708 6443 6806"),
    ("觀光餐旅", "t", "2707 2727 2723"),
    ("橡膠", "t", "2105 2103 2106"),
    ("造紙", "t", "1907 1904"),
    ("金融保險", "f", "2881 2882 2891 2886 2884 2885 2892 5880 2880 2887"),
]
NAMES = [s[0] for s in SECTORS]
SEC_OF = {c: i for i, s in enumerate(SECTORS) for c in s[2].split()}
CODES = list(SEC_OF)
MARKET = {}   # code -> "tse" / "otc"（自動挑選時填入）
ALL_MARKET = {}   # 全部股票的市場別（stocks.csv）
IND = {}          # 全部股票的產業別（給熱力圖用）
EXTRA_SET = set()
THEMES = []   # [(族群名稱, [代號...])]，來自 themes.txt
EXTRA = []    # 只屬於族群、不在產業前 20 名裡的股票


def load_themes():
    """讀 themes.txt：每行「族群名稱: 代號 代號 ...」。"""
    global THEMES, EXTRA
    path = os.path.join(os.path.dirname(os.path.abspath(__file__)), "themes.txt")
    out = []
    try:
        with open(path, encoding="utf-8") as f:
            for line in f:
                line = line.strip()
                if not line or line.startswith("#") or ":" not in line:
                    continue
                name, codes = line.split(":", 1)
                codes = [c for c in codes.replace(",", " ").split() if c.isdigit()]
                if name.strip() and codes:
                    out.append((name.strip(), codes))
    except OSError as e:
        log("讀不到 themes.txt：", e)
    THEMES = out
    have = set(CODES)
    EXTRA = sorted({c for _, cs in THEMES for c in cs} - have)
    log(f"族群 {len(THEMES)} 個，另外加抓 {len(EXTRA)} 檔")
ELEC = {"半導體", "電子零組件", "電腦及週邊", "光電", "通信網路", "電子通路", "其他電子", "資訊服務"}
TWSE_API = "https://openapi.twse.com.tw/v1"
TPEX_API = "https://www.tpex.org.tw/openapi/v1"

session = requests.Session()
session.headers.update({"User-Agent": "Mozilla/5.0 (twse-flow-recorder)"})


def log(*a):
    print(datetime.now(TW).strftime("%H:%M:%S"), *a, flush=True)


def now_min():
    n = datetime.now(TW)
    return n.hour * 60 + n.minute + n.second / 60


def num(x):
    try:
        v = float(str(x).replace(",", ""))
        return v if v > 0 else None
    except (TypeError, ValueError):
        return None


def first(s):
    return num(str(s).split("_")[0]) if s else None


def norm_industry(s):
    s = str(s or "").strip()
    special = {"電腦及週邊設備業": "電腦及週邊", "觀光事業": "觀光餐旅", "觀光餐旅業": "觀光餐旅",
               "金融業": "金融保險", "金融保險業": "金融保險"}
    if s in special:
        return special[s]
    if s.endswith("工業"):
        return s if s == "化學工業" else s[:-2]
    if s.endswith("業") and len(s) > 2:
        return s[:-1]
    return s or None


def avg_turnover(code, days=20):
    """data 分支的日資料：近 days 個交易日的平均成交金額（元）。"""
    year = datetime.now(TW).year
    rows = []
    for y in (year - 1, year):
        path = os.path.join(DATA_DIR, "daily", code, f"{y}.csv")
        if os.path.exists(path):
            with open(path, encoding="utf-8") as f:
                rows += f.read().strip().splitlines()[1:]
    vals = []
    for line in rows[-days:]:
        c = line.split(",")
        try:
            vals.append(float(c[5]) * 1000 * float(c[4]))   # volume_lots × close
        except (IndexError, ValueError):
            pass
    return sum(vals) / len(vals) if vals else 0.0


def gh_get_today():
    """讀 flow 分支上的 today.json（回傳 (資料, sha)）；讀不到回傳 (None, None)。"""
    h = {"Accept": "application/vnd.github+json"}
    tok = API_TOKEN or os.environ.get("GITHUB_TOKEN", "") or TOKEN
    if tok:
        h["Authorization"] = f"Bearer {tok}"
    try:
        r = session.get(f"https://api.github.com/repos/{API_REPO}/contents/today.json", params={"ref": "flow"},
                        headers=h, timeout=20)
        if r.status_code != 200:
            return None, None
        js = r.json()
        import base64
        return json.loads(base64.b64decode(js["content"]).decode("utf-8")), js.get("sha")
    except Exception as e:  # noqa: BLE001
        log("讀取 today.json 失敗", type(e).__name__, str(e)[:100])
        return None, None


def universe_from_payload(pl):
    """沒有 data 分支時（Render）：沿用上一次記錄的股票清單（各產業前 20 名＋族群成分股）。"""
    global SECTORS, NAMES, SEC_OF, CODES
    try:
        secs = pl["sectors"]
        groups = {i: [] for i in range(len(secs))}
        for st in pl["stocks"]:
            c, si = st[0], st[2]
            if si is not None and si in groups:
                groups[si].append(c)
            if len(st) > 6:
                ALL_MARKET[c] = "otc" if st[6] == "上櫃" else "tse"
            if len(st) > 7 and st[7]:
                IND[c] = st[7]
        SECTORS = [(secs[i]["name"], secs[i].get("g", "t"), " ".join(groups[i])) for i in range(len(secs)) if groups[i]]
        NAMES = [x[0] for x in SECTORS]
        SEC_OF = {c: i for i, x in enumerate(SECTORS) for c in x[2].split()}
        CODES = list(SEC_OF)
        MARKET.update({c: ALL_MARKET.get(c, "tse") for c in CODES})
        log(f"沿用上次清單：{len(SECTORS)} 個產業、{len(CODES)} 檔")
        return True
    except Exception as e:  # noqa: BLE001
        log("沿用清單失敗", type(e).__name__, e)
        return False


def build_universe():
    """全部上市櫃普通股依產業分組，每組取近 20 日平均成交金額前 TOP_N 名。失敗就用備用清單。"""
    global SECTORS, NAMES, SEC_OF, CODES
    try:
        ind = {}
        for base, path in ((TWSE_API, "/opendata/t187ap05_L"), (TPEX_API, "/mopsfin_t187ap05_O")):
            r = session.get(base + path, timeout=60)
            r.raise_for_status()
            for d in r.json():
                code, name = str(d.get("公司代號", "")).strip(), norm_industry(d.get("產業別"))
                if len(code) == 4 and code.isdigit() and name:
                    ind[code] = name
                    IND[code] = name
        market = {}
        with open(os.path.join(DATA_DIR, "stocks.csv"), encoding="utf-8") as f:
            for line in f.read().splitlines()[1:]:
                c = line.split(",")
                if len(c) >= 3:
                    market[c[0]] = "otc" if c[2].strip() == "上櫃" else "tse"
        ALL_MARKET.update(market)
        groups = {}
        for code, name in ind.items():
            if code not in market:
                continue
            t = avg_turnover(code)
            if t > 0:
                groups.setdefault(name, []).append((t, code))
        if len(groups) < 10:
            raise RuntimeError(f"產業太少（{len(groups)}）")
        secs = []
        for name, lst in groups.items():
            lst.sort(reverse=True)
            top = lst[:TOP_N]
            g = "f" if name.startswith("金融") else ("e" if name in ELEC else "t")
            secs.append((sum(t for t, _ in top), name, g, " ".join(c for _, c in top)))
        secs.sort(reverse=True)
        SECTORS = [(n, g, codes) for _, n, g, codes in secs]
        NAMES = [s[0] for s in SECTORS]
        SEC_OF = {c: i for i, s in enumerate(SECTORS) for c in s[2].split()}
        CODES = list(SEC_OF)
        MARKET.update({c: market[c] for c in CODES})
        log(f"自動挑選完成：{len(SECTORS)} 個產業、{len(CODES)} 檔")
    except Exception as e:  # noqa: BLE001
        log("自動挑選失敗，改用備用清單：", type(e).__name__, str(e)[:200])


def build_universe_full():
    """全部上市櫃普通股（約 1,800 檔），依官方產業別分組。股票清單取自 data 分支的 stocks.csv。"""
    global SECTORS, NAMES, SEC_OF, CODES
    try:
        ind = {}
        for base, path in ((TWSE_API, "/opendata/t187ap05_L"), (TPEX_API, "/mopsfin_t187ap05_O")):
            r = session.get(base + path, timeout=60)
            r.raise_for_status()
            for d in r.json():
                code, name = str(d.get("公司代號", "")).strip(), norm_industry(d.get("產業別"))
                if len(code) == 4 and code.isdigit() and not code.startswith("0") and name:
                    ind[code] = name
                    IND[code] = name
        local = os.path.join(DATA_DIR, "stocks.csv")
        if os.path.exists(local):
            txt = open(local, encoding="utf-8").read()
        else:
            r = session.get(f"https://raw.githubusercontent.com/{API_REPO}/data/stocks.csv", timeout=60)
            r.raise_for_status()
            txt = r.content.decode("utf-8")
        market = {}
        for line in txt.splitlines()[1:]:
            c = line.split(",")
            if len(c) >= 3:
                market[c[0]] = "otc" if c[2].strip() == "上櫃" else "tse"
        ALL_MARKET.update(market)
        groups = {}
        for code, name in ind.items():
            if code in market:
                groups.setdefault(name, []).append(code)
        if len(groups) < 10:
            raise RuntimeError(f"產業太少（{len(groups)}）")
        secs = sorted(groups.items(), key=lambda kv: -len(kv[1]))
        SECTORS = [(n, "f" if n.startswith("金融") else ("e" if n in ELEC else "t"), " ".join(sorted(cs))) for n, cs in secs]
        NAMES = [x[0] for x in SECTORS]
        SEC_OF = {c: i for i, x in enumerate(SECTORS) for c in x[2].split()}
        CODES = list(SEC_OF)
        MARKET.update({c: market[c] for c in CODES})
        log(f"全市場清單：{len(SECTORS)} 個產業、{len(CODES)} 檔")
        return True
    except Exception as e:  # noqa: BLE001
        log("全市場清單失敗：", type(e).__name__, str(e)[:200])
        return False


def build_universe_full_retry(tries=5, wait=30):
    """證交所資料源偶爾會擋或逾時：失敗就隔 30 秒再試，最多 5 次，才退回小清單。"""
    for k in range(tries):
        if build_universe_full():
            return True
        if k < tries - 1:
            log(f"{wait} 秒後重試全市場清單（第 {k + 2}/{tries} 次）")
            time.sleep(wait)
    return False


BATCH = 140       # 每次查 140 檔（實測上限 150；200 回空、300 網址太長）→ 全市場約 15 次
GAP = 2.2         # 一次只送一個請求，送完至少隔 2.2 秒 → 任何 5 秒內最多 3 個請求
# 教訓：
#   2026-11-02 打亂順序＋同時 3 個＋每 30 秒 → 1.5 小時後 Render 被封鎖。
#   2026-11-04 打亂順序＋一次一個（間隔 1 秒）＋每 60 秒 → 09:09 被封鎖。
#   2026-11-06 固定順序＋一次一個（間隔 1 秒）＋每 60 秒 → 一樣 09:09 被封鎖。所以不是順序問題，是「太密」。
#   證交所 MIS 常見的限制是「每 5 秒最多 3 個請求」，超過就封 IP；以前 664 檔只要 7 次請求才沒事。
# 所以：每個請求之間至少 2.2 秒，順序固定。


_GATE = threading.Lock()
_GATE_LAST = [0.0]


def mis_wait():
    """所有打證交所 MIS 的請求（記錄器＋頁面查報價）都先排隊：兩個請求之間至少 GAP 秒。"""
    with _GATE:
        d = _GATE_LAST[0] + GAP - time.time()
        if d > 0:
            time.sleep(d)
        _GATE_LAST[0] = time.time()


def _fetch_part(part):
    mis_wait()
    try:
        # Render 在海外，盤中每次要 5–15 秒；等待上限 20 秒
        r = session.get(MIS, params={"ex_ch": part, "json": 1, "delay": 0,
                                     "_": int(time.time() * 1000)}, timeout=20)
        r.raise_for_status()
        return [m for m in r.json().get("msgArray", []) if m.get("c")]
    except Exception as e:  # noqa: BLE001
        log("抓取失敗", type(e).__name__, str(e)[:120])
        return None


try:
    import sj_source   # 永豐金 API（有 SJ_API_KEY／SJ_SECRET_KEY 才啟用）
    SJ = sj_source.ENABLED
except Exception:  # noqa: BLE001
    sj_source, SJ = None, False


def fetch(ex_list):
    """ex_list: ['tse_2330.tw', ...]；回傳有資料的 msgArray。
    有永豐金金鑰：用永豐快照（全市場約 5 秒）；沒有：證交所 MIS，每次查 140 檔、一次一個、間隔 2.2 秒、順序固定（見上方教訓）。
    連續 2 次失敗就停止這一輪（多半是被擋，硬打只會擋更久）。"""
    if SJ:
        try:
            out, ok, fails = sj_source.fetch(ex_list, SJ_WHO)
            LAST_FETCH.update(ok=ok, fail=fails)
            return out
        except Exception as e:  # noqa: BLE001
            log("永豐快照錯誤", type(e).__name__, str(e)[:150])
            sj_source.reset()
            LAST_FETCH.update(ok=0, fail=1)
            return []
    out, fails, ok = [], 0, 0
    for i in range(0, len(ex_list), BATCH):
        rows = _fetch_part("|".join(ex_list[i:i + BATCH]))
        if rows is None:
            fails += 1
            if fails >= 2:
                log("連續 2 次失敗，這一輪先停")
                break
        else:
            fails, ok = 0, ok + 1
            out += rows
    LAST_FETCH.update(ok=ok, fail=fails)
    if not out:
        session.cookies.clear()   # 整輪都沒資料：下一輪重新連線
    return out


LAST_FETCH = {"ok": 1, "fail": 0}   # 最近一次 fetch：成功幾批、最後連續失敗幾次（給 main 的煞車判斷）


# ---------- 分批抓（12-31 使用者決定） ----------
# 12-28 起永豐每檔快照的流量變成約 5 倍（全市場一輪約 4.1 MB），每分鐘抓全部會超過一天 500 MB。
# 改成：成交額前 HOT 檔＋族群成員每輪都抓，其他的每輪輪流抓 COLD 檔（最久沒抓的先抓，約 11 輪輪完）。
# 啟動時、FULL_AT 這幾個時間點、收工前各抓一次全部：開盤集合競價、尾盤集合競價前後才不會算錯。
HOT = int(os.environ.get("SJ_HOT", "500"))
COLD = int(os.environ.get("SJ_COLD", "130"))
FULL_AT = (START + 1, 13 * 60 + 23, 13 * 60 + 31)


class Recorder:
    def __init__(self):
        self.prior = {}        # code -> 上一份紀錄的成交額：今天還沒成交前用來排熱門
        self.seen = {}         # code -> 最近一次抓到是第幾輪
        self.round = 0
        self.full_done = set() # 已經抓過全部的時間點（0＝啟動那次）
        self.force_full = False
        self.items = 0         # 累計查了幾檔（算流量用）
        self.got = 0           # 這一輪拿到幾檔
        self.sets = [set(), set()]   # 上一輪、這一輪拿到的代號
        self.nets = [0.0] * len(SECTORS)
        self.inten = [0.0] * len(SECTORS)
        self.st = {}           # code -> dict(v, p, a, b, dir)
        self.snet = {}         # code -> 個股累計主動買賣淨額（元）
        self.samt = {}         # code -> 個股累計成交金額（元，估算）
        self.sinfo = {}        # code -> (名稱, 昨收, 最新價)
        self.hist = []         # [{m, n:[億...]}]
        self.thist = []        # 族群：[{m, n:[億...]}]
        self.idx = {"t00": [], "o00": [], "tx": []}   # 加權、櫃買、台指期近月的盤中走勢 [[m, 價]]
        self.tx_sym = None
        self.tx_first = None
        self.tx_fill = [0, 0.0]   # 補台指期缺口：已試幾次、上次嘗試時間
        self.ex = None         # 決定好的 ex_ch 清單
        self.seeded = False
        self.covered = 0
        self.last_t = None     # 最新成交時間（分鐘，從 0:00 起算）
        self.today = datetime.now(TW).strftime("%Y%m%d")
        self.open_today = False  # 有沒有看到今天日期的報價
        self.resumed = False     # 接續同一天已存的紀錄（伺服器重啟時）
        self.ev = IndustryEvents()   # 產業即時動向（事件時間軸）

    def resolve_markets(self):
        if MARKET:
            self.ex = [f"{MARKET[c]}_{c}.tw" for c in CODES] + \
                      [f"{ALL_MARKET[c]}_{c}.tw" for c in EXTRA if c in ALL_MARKET]
            log(f"使用 {len(self.ex)} 檔")
            return
        rows = fetch([f"{m}_{c}.tw" for c in CODES + EXTRA for m in ("tse", "otc")])
        found = {m["c"]: m.get("ex", "tse") for m in rows}
        self.ex = [f"{found[c]}_{c}.tw" for c in CODES + EXTRA if c in found]
        missing = [c for c in CODES if c not in found]
        log(f"找到 {len(self.ex)} 檔", "查無：" + ",".join(missing) if missing else "")

    def _pt(self, key, m, v, vol=None):
        if m is None or not v:
            return
        m = round(max(0.0, min(m, END - START + 15)), 2)
        arr = self.idx[key]
        pt = [m, v] if vol is None else [m, v, vol]   # 台指期多記累計成交量，頁面用來算均價
        if arr and abs(arr[-1][0] - m) < 0.25:
            arr[-1] = pt
        elif not arr or m > arr[-1][0]:
            arr.append(pt)

    def step_index(self, rows):
        for m in rows:
            c = m.get("c")
            if c in ("t00", "o00") and m.get("d") == self.today:
                z = num(m.get("z")) or num(m.get("pz"))
                try:
                    hh, mm, ss = (int(x) for x in (m.get("t") or "").split(":"))
                    self._pt(c, hh * 60 + mm + ss / 60 - START, z)
                except ValueError:
                    pass
        # 台指期：有永豐就用永豐（12-01 起期交所對 Render 回 520，不再去連），沒有才用期交所 MIS
        if SJ:
            try:
                q = sj_source.fut_quote("記錄器台指期")
                if q["CDate"] == self.today and q["SymbolID"].endswith("-F"):
                    self._tx_point(q)
                    self._tx_fill_gap()
            except Exception as e:  # noqa: BLE001
                log("台指期抓取失敗（永豐）", type(e).__name__, str(e)[:100])
            return
        try:
            body = {"MarketType": "0", "SymbolType": "F", "KindID": "1", "CID": "TXF", "ExpireMonth": "",
                    "RowSize": "全部", "PageNo": "", "SortColumn": "", "AscDesc": "A"}
            r = session.post("https://mis.taifex.com.tw/futures/api/getQuoteList", json=body, timeout=10,
                             headers={"Referer": "https://mis.taifex.com.tw/futures/"})
            ql = ((r.json().get("RtData") or {}).get("QuoteList")) or []
            ql = [q for q in ql if str(q.get("SymbolID", "")).endswith("-F") and "/" not in str(q.get("SymbolID", ""))]
            if ql:
                self._tx_point(max(ql, key=lambda q: num(q.get("CTotalVolume")) or 0))
        except Exception as e:  # noqa: BLE001
            log("台指期抓取失敗", type(e).__name__, str(e)[:100])

    def _tx_point(self, q):
        t = str(q.get("CTime") or "").zfill(6)
        self.tx_sym = q.get("SymbolID")
        vol = num(q.get("CTotalVolume"))
        if self.tx_first is None and vol:
            # 第一次抓到時已成交的量，用 (開+高+低+收)/4 估算均價的起點
            o_, h_, l_, c_ = (num(q.get(k)) for k in ("COpenPrice", "CHighPrice", "CLowPrice", "CLastPrice"))
            vals = [x for x in (o_, h_, l_, c_) if x]
            self.tx_first = {"vol": vol, "typ": round(sum(vals) / len(vals), 2) if vals else c_}
        self._pt("tx", int(t[:2]) * 60 + int(t[2:4]) + int(t[4:6]) / 60 - START, num(q.get("CLastPrice")), vol)

    def _tx_fill_gap(self):
        """台指期走勢中間斷超過 3 分鐘：用永豐今天的 1 分 K 補上（一天最多試 5 次、每次至少隔 5 分鐘）。"""
        arr = self.idx["tx"]
        gaps = [(a, b) for a, b in zip(arr, arr[1:]) if b[0] - a[0] > 3]
        if not gaps or self.tx_fill[0] >= 5 or time.time() - self.tx_fill[1] < 300:
            return
        self.tx_fill = [self.tx_fill[0] + 1, time.time()]
        bars, add = sj_source.tx_day_minutes(), []
        for a, b in gaps:
            va, vb = (a[2] if len(a) > 2 else None), (b[2] if len(b) > 2 else None)
            for m, p, v in bars:
                if a[0] + 0.5 < m < b[0] - 0.5:
                    if va is not None and vb is not None:
                        v = min(max(v, va), vb)   # 累計量夾在缺口前後兩點之間，均價才不會跳
                    add.append([m, p, v])
        if add:
            self.idx["tx"] = sorted(arr + add, key=lambda x: x[0])
        log(f"補台指期缺口 {len(gaps)} 段，共 {len(add)} 點")

    def pick(self):
        """這一輪要查哪些：回傳 (清單, 是不是全部)。"""
        if not SJ or len(self.ex) <= HOT + COLD:
            return self.ex, True
        now = now_min()
        if self.force_full or 0 not in self.full_done or any(now >= t and t not in self.full_done for t in FULL_AT):
            return self.ex, True
        code = {e: e.split("_", 1)[1].rsplit(".", 1)[0] for e in self.ex}
        rank = sorted(self.ex, key=lambda e: (-self.samt.get(code[e], 0.0), -self.prior.get(code[e], 0.0)))
        must = {c for _, cs in THEMES for c in cs}
        hot = set(rank[:HOT]) | {e for e in self.ex if code[e] in must}
        cold = sorted((e for e in self.ex if e not in hot), key=lambda e: self.seen.get(code[e], -1))[:COLD]
        want = hot | set(cold)
        return [e for e in self.ex if e in want], False

    def step(self):
        # 大盤先單獨抓：不受全市場一輪 20 批的影響，任何一批失敗都不會讓指數斷掉
        self.step_index(fetch(["tse_t00.tw", "otc_o00.tw"]))
        want, full = self.pick()
        rows = fetch(want)
        self.round += 1
        self.items += len(want)
        self.got = len(rows)
        if rows:
            now = {m.get("c") for m in rows}
            self.sets = [self.sets[1], now]
            for c in now:
                self.seen[c] = self.round
            if full and len(rows) >= 0.8 * len(want):      # 沒抓齊就下一輪再抓一次全部
                self.full_done |= {0} | {t for t in FULL_AT if now_min() >= t}
        tick = [0.0] * len(SECTORS)
        for m in rows:
            code = m.get("c")
            if code not in SEC_OF and code not in EXTRA_SET:
                continue
            si = SEC_OF.get(code)   # None＝只屬於族群，不計入產業
            v = num(m.get("v")) or 0.0
            a1, b1 = first(m.get("a")), first(m.get("b"))
            # 成交價：z 有時是 "-"，改用 pz、買賣中價或上一次價格，避免漏算成交量
            z = num(m.get("z")) or num(m.get("pz")) or ((a1 + b1) / 2 if a1 and b1 else None)
            # 漲跌停鎖住時，證交所常把成交價與一邊（或兩邊）報價都給 "-"：用當日最高／最低是否碰到漲跌停價判斷
            hi_now, lo_now, up, dn = num(m.get("h")), num(m.get("l")), num(m.get("u")), num(m.get("w"))
            lock = 0
            if not z and a1 is None and hi_now and up and hi_now >= up:
                z, lock = up, 1
            elif not z and b1 is None and lo_now and dn and lo_now <= dn:
                z, lock = dn, -1
            if m.get("d") != self.today:
                continue
            self.open_today = True
            t = m.get("t") or ""
            try:
                hh, mm, ss = (int(x) for x in t.split(":"))
                tmin = hh * 60 + mm + ss / 60
            except ValueError:
                tmin = None
            if tmin is not None and (self.last_t is None or tmin > self.last_t):
                self.last_t = tmin
            y = num(m.get("y"))
            self.sinfo[code] = (m.get("n") or code, y, z or (self.sinfo.get(code) or (0, 0, None))[2])
            st = self.st.get(code)
            if st is None:
                # 第一次看到：若已有成交，用 CLV 估算開啟前的部分（接續舊紀錄時不估，舊紀錄已含）
                if v > 0 and z and now_min() <= START + 3 and not (self.resumed and code in self.snet):
                    # 開盤 3 分鐘內第一次看到（永豐快照開盤前停在前一天，所以第一眼就已含開盤集合競價）：
                    # 跟 MIS 一樣照開高（高於昨收）算買、開低算賣、平盤不計，不用 CLV 估算
                    y0 = num(m.get("y"))
                    d = lock or (((z > y0) - (z < y0)) if y0 else 0)
                    amt = v * 1000 * z
                    if si is not None:
                        self.nets[si] += d * amt
                    self.snet[code] = self.snet.get(code, 0.0) + d * amt
                    self.samt[code] = amt
                    self.st[code] = {"v": v, "p": z, "a": a1, "b": b1, "dir": d or 1}
                    continue
                if v > 0 and not (self.resumed and code in self.snet):
                    hi, lo = num(m.get("h")), num(m.get("l"))
                    p = z or ((hi + lo) / 2 if hi and lo else None) or num(m.get("y")) or 0
                    if hi and lo and hi > lo:
                        clv = max(-1.0, min(1.0, ((p - lo) - (hi - p)) / (hi - lo)))
                    else:
                        y = num(m.get("y")) or p
                        clv = (p > y) - (p < y)
                    typ = ((hi or p) + (lo or p) + p) / 3
                    seed = v * 1000 * typ * clv * SEED_K
                    if si is not None:
                        self.nets[si] += seed
                    self.snet[code] = self.snet.get(code, 0.0) + seed
                    self.samt[code] = v * 1000 * typ
                    if now_min() > START + 1:
                        self.seeded = True
                self.st[code] = {"v": v, "p": z, "a": a1, "b": b1, "dir": 1}
                continue
            dv = v - st["v"]
            if dv > 0 and (z or st["p"]):
                self.samt[code] = self.samt.get(code, 0.0) + dv * 1000 * (z or st["p"])   # 成交金額（含集合競價）
            opening = st["v"] == 0          # 今天第一筆成交＝開盤集合競價
            counting = tmin is None or tmin < AUCTION
            if dv > 0 and not z:
                z = st["p"]
            if dv > 0 and z and counting:
                if opening:
                    # 開盤集合競價：開高（高於昨收）算買、開低算賣、平盤不計
                    y0 = num(m.get("y"))
                    d = lock or (((z > y0) - (z < y0)) if y0 else 0)
                elif lock:
                    d = lock
                elif st["a"] is None and st["b"] and z >= st["b"]:
                    d = 1      # 沒有賣單（漲停鎖住）：成交都是買方追價
                elif st["b"] is None and st["a"] and z <= st["a"]:
                    d = -1     # 沒有買單（跌停鎖住）：成交都是賣方殺出
                elif st["a"] and z >= st["a"]:
                    d = 1
                elif st["b"] and z <= st["b"]:
                    d = -1
                elif st["p"] and z != st["p"]:
                    d = 1 if z > st["p"] else -1
                else:
                    d = st["dir"]
                amt = dv * 1000 * z
                if si is not None:
                    self.nets[si] += d * amt
                self.snet[code] = self.snet.get(code, 0.0) + d * amt
                if not d:
                    d = st["dir"]
                if si is not None:
                    tick[si] += amt
                st["dir"] = d
            if v > st["v"]:
                st["v"] = v
            if z:
                st["p"] = z
            st["a"], st["b"] = a1, b1   # 照實記錄，漲跌停時一邊會是空的
        self.covered = len(self.sinfo)      # 今天看過的檔數（不是這一輪抓的檔數）
        self.inten = tick
        if self.last_t is not None:
            m = round(min(max(self.last_t - START, 0), END - START - 1), 2)
            snap = {"m": m, "n": [round(x / 1e8, 4) for x in self.nets]}
            if self.hist and int(self.hist[-1]["m"]) == int(m):
                self.hist[-1] = snap
            else:
                self.hist.append(snap)
            tsnap = {"m": m, "n": [round(sum(self.snet.get(c, 0.0) for c in cs) / 1e8, 4) for _, cs in THEMES]}
            if self.thist and int(self.thist[-1]["m"]) == int(m):
                self.thist[-1] = tsnap
            else:
                self.thist.append(tsnap)
            self.ev.update(self, m)

    def payload(self):
        today = datetime.now(TW)
        return {
            "date": today.strftime("%Y-%m-%d"),
            "updated": today.strftime("%H:%M:%S"),
            "last_trade_min": None if self.last_t is None else round(self.last_t - START, 2),
            "covered": self.covered,
            "writer": WRITER,
            "feed": "sinopac" if SJ else "twse_mis",
            "universe": len(CODES) + len(EXTRA),
            # 連續兩輪都抓到的代號：漲跌變化才是「約 1 分鐘內」的，網頁判斷急漲急跌只看這些；空的＝不用篩選
            "hot": sorted(self.sets[0] & self.sets[1]) if SJ and len(self.ex or []) > HOT + COLD else [],
            "seeded": self.seeded,
            "method": "bidask",
            "unit": "億元",
            "sectors": [{"name": s[0], "g": s[1]} for s in SECTORS],
            "intensity": [round(x / 1e8, 4) for x in self.inten],
            "hist": self.hist,
            # 個股最新累計：[代號, 名稱, 產業序號, 淨額(億), 漲跌%, 成交金額(億), 市場, 產業別]
            "stocks": [
                [c, self.sinfo[c][0], SEC_OF.get(c), round(self.snet.get(c, 0.0) / 1e8, 4),
                 round((self.sinfo[c][2] - self.sinfo[c][1]) / self.sinfo[c][1] * 100, 2)
                 if self.sinfo[c][1] and self.sinfo[c][2] else None,
                 round(self.samt.get(c, 0.0) / 1e8, 4),
                 "上櫃" if (MARKET.get(c) or ALL_MARKET.get(c)) == "otc" else "上市",
                 IND.get(c)]
                for c in CODES + EXTRA if c in self.sinfo
            ],
            # 族群（概念股）：成分股與累計淨額走勢
            "themes": [{"name": n, "codes": cs} for n, cs in THEMES],
            "thist": self.thist,
            # 大盤走勢：加權（t00）、櫃買（o00）、台指期近月（tx）
            "idx": {**self.idx, "tx_symbol": self.tx_sym, "tx_first": self.tx_first},
            # 產業即時動向：事件清單＋全市場累計成交金額
            "events": self.ev.payload(),
        }




# ---------- 產業即時動向（盤中事件時間軸） ----------
# 每一輪（約 60 秒）把個股併成「產業」（證交所產業別）與「族群」（themes.txt），算市值加權漲跌%、累計成交金額、
# 累計主動買賣淨額，依下面五種規則產生事件，給貢獻點數頁的「產業即時動向」用：
#   strong 目前最強勢：加權漲幅第一名換人         weak 目前最弱勢：跌幅第一名換人
#   focus  吸金焦點：近 5 分鐘淨流入第一名換人      surge 量能增強：近 5 分鐘成交額 ≥ 平常的 2.5 倍
#   disperse 資金渙散：近 15 分鐘曾大幅淨流入，近 5 分鐘轉成淨流出
EV_WIN = 5            # 比較的時間窗（分鐘）
EV_START = 3          # 09:03 以後才判斷（避開開盤第一分鐘的雜訊）
EV_COOL = {"strong": 15, "weak": 15, "focus": 10, "surge": 20, "disperse": 20}   # 同一族群同一種事件的冷卻時間（分鐘）
EV_MIN_AMT = 5e8      # 參加強弱排名的最低累計成交金額（元）
EV_FOCUS = 2e8        # 吸金焦點：近 5 分鐘淨流入至少 2 億
EV_SURGE_MIN = 3e8    # 量能增強：近 5 分鐘成交至少 3 億
EV_DISP_IN, EV_DISP_OUT = 2e8, -1e8


class IndustryEvents:
    def __init__(self):
        self.shares = None     # code -> 已發行股數（市值加權用；抓不到就等權）
        self.series = {}       # 族群鍵 -> [(m, pct, amt, net)]
        self.events = []
        self.last = {}         # (類型) -> 目前第一名的族群鍵
        self.fired = {}        # (類型, 族群鍵) -> 上次觸發的分鐘
        self.mamt = []         # 全市場累計成交金額 [[m, 億]]

    def load_shares(self):
        if self.shares is not None:
            return
        self.shares = {}
        for base, path, keys in ((TWSE_API, "/opendata/t187ap03_L", ("公司代號", "已發行普通股數或TDR原股發行股數")),
                                 (TPEX_API, "/mopsfin_t187ap03_O", ("SecuritiesCompanyCode", "IssueShares"))):
            try:
                for d in session.get(base + path, timeout=40).json():
                    c, n = str(d.get(keys[0], "")).strip(), num(d.get(keys[1]))
                    if c and n:
                        self.shares[c] = n
            except Exception as e:  # noqa: BLE001
                log("產業動向：抓發行股數失敗（改用等權）", type(e).__name__, str(e)[:80])
        log(f"產業動向：發行股數 {len(self.shares)} 檔")

    def groups(self):
        g = {}
        for c in list(IND):
            if IND.get(c):
                g.setdefault(("產業", IND[c]), []).append(c)
        for n, cs in THEMES:
            g[("族群", n)] = cs
        return g

    def restore(self, pl):
        ev = pl.get("events") or {}
        self.events = ev.get("list") or []
        self.mamt = ev.get("mamt") or []
        for e in self.events:
            key = e["k"] + "|" + e["g"]
            self.fired[(e["type"], key)] = e["m"]
            if e["type"] in ("strong", "weak", "focus"):
                self.last[e["type"]] = key

    def _fire(self, m, typ, key, info):
        lastm = self.fired.get((typ, key))
        if lastm is not None and m - lastm < EV_COOL[typ]:
            return False
        self.fired[(typ, key)] = m
        k, g = key.split("|", 1)
        hh, mm = divmod(int(START + m), 60)
        self.events.append({"m": round(m, 2), "t": f"{hh:02d}:{mm:02d}", "k": k, "g": g, "type": typ, **info})
        self.events = self.events[-300:]
        return True

    def update(self, rec, m):
        try:
            self._update(rec, m)
        except Exception as e:  # noqa: BLE001
            log("產業動向計算錯誤", type(e).__name__, e)

    def _update(self, rec, m):
        self.load_shares()
        pct = {}
        for c, (_, y, z) in rec.sinfo.items():
            if y and z:
                pct[c] = (z - y) / y * 100
        tot_amt = sum(rec.samt.values())
        if self.mamt and int(self.mamt[-1][0]) == int(m):
            self.mamt[-1] = [m, round(tot_amt / 1e8, 2)]
        else:
            self.mamt.append([m, round(tot_amt / 1e8, 2)])
        stat = {}
        for (k, g), cs in self.groups().items():
            have = [c for c in cs if c in pct]
            if len(have) < 3:
                continue
            ws = [(self.shares.get(c) or 0) * (rec.sinfo[c][1] or 0) for c in have]
            if sum(ws) <= 0:
                ws = [1.0] * len(have)
            gp = sum(w * pct[c] for w, c in zip(ws, have)) / sum(ws)
            amt = sum(rec.samt.get(c, 0.0) for c in have)
            net = sum(rec.snet.get(c, 0.0) for c in have)
            key = k + "|" + g
            s = self.series.setdefault(key, [])
            if s and int(s[-1][0]) == int(m):
                s[-1] = (m, gp, amt, net)
            else:
                s.append((m, gp, amt, net))
            # 近 5 分鐘、近 15 分鐘的變化
            past = next((p for p in reversed(s) if p[0] <= m - EV_WIN), None)
            past15 = [p for p in s if m - 15 <= p[0] <= m]
            stat[key] = {"pct": gp, "amt": amt, "net": net, "codes": have,
                         "d_amt": amt - past[2] if past else None, "d_net": net - past[3] if past else None,
                         "max_in": max((b[3] - a[3] for a, b in zip(past15, past15[EV_WIN:])), default=None)}
        if m < EV_START or not stat:
            return

        def tops(codes, rev):
            arr = sorted((c for c in codes if c in pct), key=lambda c: pct[c], reverse=rev)[:2]
            return [[rec.sinfo[c][0], round(pct[c], 2)] for c in arr]

        big = {k: v for k, v in stat.items() if v["amt"] >= EV_MIN_AMT}
        if big:
            for typ, pick, rev in (("strong", max, True), ("weak", min, False)):
                key = pick(big, key=lambda k: big[k]["pct"])
                v = big[key]
                if self.last.get(typ) != key and ((typ == "strong" and v["pct"] > 0) or (typ == "weak" and v["pct"] < 0)):
                    self.last[typ] = key
                    self._fire(m, typ, key, {"pct": round(v["pct"], 2), "stocks": tops(v["codes"], rev)})
        flows = {k: v for k, v in stat.items() if v["d_net"] is not None}
        if flows:
            key = max(flows, key=lambda k: flows[k]["d_net"])
            v = flows[key]
            if v["d_net"] >= EV_FOCUS and self.last.get("focus") != key:
                self.last["focus"] = key
                self._fire(m, "focus", key, {"pct": round(v["pct"], 2), "net5": round(v["d_net"] / 1e8, 2)})
        # 量能增強、資金渙散：同一分鐘各只留最明顯的 2 個（相關族群常一起動，全列會太吵）
        surge, disp = [], []
        for key, v in flows.items():
            if v["d_amt"] is not None and m >= 15 and v["amt"] > 0:
                avg5 = (v["amt"] - v["d_amt"]) / max(1.0, (m - EV_WIN) / EV_WIN)   # 這 5 分鐘以前，平均每 5 分鐘成交額
                if v["d_amt"] >= EV_SURGE_MIN and v["d_amt"] >= 2.5 * avg5:
                    surge.append((v["d_amt"] / max(avg5, 1.0), key, v))
            if v["max_in"] is not None and v["max_in"] >= EV_DISP_IN and v["d_net"] <= EV_DISP_OUT:
                disp.append((-v["d_net"], key, v))
        for typ, arr in (("surge", surge), ("disperse", disp)):
            n = 0
            for _, key, v in sorted(arr, key=lambda x: -x[0]):
                if n >= 2:
                    break
                if typ == "surge":
                    info = {"pct": round(v["pct"], 2), "amt": round(v["amt"] / 1e8, 1),
                            "share": round(v["amt"] / tot_amt * 100, 2) if tot_amt else None}
                else:
                    info = {"pct": round(v["pct"], 2), "net5": round(v["d_net"] / 1e8, 2)}
                n += self._fire(m, typ, key, info)

    def payload(self):
        return {"list": self.events, "mamt": self.mamt}


class Pusher:
    """把 today.json 推到 flow 分支（永遠只有一個 commit）。"""

    def __init__(self):
        os.makedirs(OUT_DIR, exist_ok=True)
        self.api = bool(API_TOKEN)
        self.sha = None
        self.ok = bool(REPO and TOKEN) and not self.api
        self.first = True
        if self.api:
            log("用 GitHub API 存檔（Render 模式）")
            return
        if not self.ok:
            log("沒有 GITHUB_REPOSITORY / GH_TOKEN，只寫本機檔案")
            return
        url = f"https://x-access-token:{TOKEN}@github.com/{REPO}.git"
        self.git("init", "-q", "-b", "flow")
        self.git("remote", "add", "origin", url)
        self.git("config", "user.name", "flow-recorder")
        self.git("config", "user.email", "flow-recorder@users.noreply.github.com")

    def git(self, *args):
        return subprocess.run(["git", *args], cwd=OUT_DIR, capture_output=True, text=True)

    def push(self, data):
        with open(os.path.join(OUT_DIR, "today.json"), "w", encoding="utf-8") as f:
            json.dump(data, f, ensure_ascii=False, separators=(",", ":"))
        if self.api:
            import base64
            body = {"message": f"資金流 {data['date']} {data['updated']}", "branch": "flow",
                    "content": base64.b64encode(json.dumps(data, ensure_ascii=False, separators=(",", ":")).encode("utf-8")).decode()}
            h = {"Authorization": f"Bearer {API_TOKEN}", "Accept": "application/vnd.github+json"}
            url = f"https://api.github.com/repos/{API_REPO}/contents/today.json"
            for _ in range(2):
                if self.sha is None:
                    _, self.sha = gh_get_today()
                if self.sha:
                    body["sha"] = self.sha
                try:
                    r = session.put(url, json=body, headers=h, timeout=30)
                except requests.RequestException as e:
                    log("推送失敗", type(e).__name__); return
                if r.status_code in (200, 201):
                    self.sha = r.json().get("content", {}).get("sha"); return
                log("推送失敗", r.status_code, r.text[:150]); self.sha = None
            return
        if not self.ok:
            return
        self.git("add", "today.json")
        msg = f"資金流 {data['date']} {data['updated']}"
        r = self.git("commit", "-q", "-m", msg) if self.first else self.git("commit", "-q", "--amend", "-m", msg)
        self.first = False
        r = self.git("push", "-q", "-f", "origin", "flow")
        if r.returncode != 0:
            log("推送失敗", r.stderr[-200:])


def resume(rec, pl):
    """伺服器中途重啟：把今天已存的紀錄接回來，從現在繼續記。"""
    try:
        names = [x["name"] for x in pl["sectors"]]
        last = pl["hist"][-1]["n"]
        for i, nm in enumerate(names):
            if nm in NAMES:
                rec.nets[NAMES.index(nm)] = (last[i] or 0) * 1e8
        # 產業順序不同（換了股票清單）：依產業名稱重新對應，早上的走勢不會丟掉
        pos = [names.index(nm) if nm in names else None for nm in NAMES]
        rec.hist = [{"m": h["m"], "n": [(h["n"][j] or 0) if j is not None and j < len(h["n"]) else 0 for j in pos]}
                    for h in pl["hist"]]
        tn = [t.get("name") for t in pl.get("themes") or []]
        rec.thist = (pl.get("thist") or []) if tn == [n for n, _ in THEMES] else []
        for k in ("t00", "o00", "tx"):
            rec.idx[k] = (pl.get("idx") or {}).get(k) or []
        rec.tx_first = (pl.get("idx") or {}).get("tx_first")
        for st in pl.get("stocks") or []:
            rec.snet[st[0]] = (st[3] or 0) * 1e8
            if len(st) > 5 and st[5]:
                rec.samt[st[0]] = st[5] * 1e8
        rec.seeded = bool(pl.get("seeded"))
        rec.ev.restore(pl)
        rec.resumed = True
        log(f"接續今天的紀錄：{len(rec.hist)} 點")
    except Exception as e:  # noqa: BLE001
        log("接續失敗，重新開始", type(e).__name__, e)


def other_writer_active():
    """今天已經有另一個記錄器（actions / render）在 4 分鐘內存過檔 → True。"""
    pl, _ = gh_get_today()
    if not pl or pl.get("date") != datetime.now(TW).strftime("%Y-%m-%d") or pl.get("writer", "actions") == WRITER:
        return False
    try:
        hh, mm, ss = (int(x) for x in pl.get("updated", "0:0:0").split(":"))
        return now_min() - (hh * 60 + mm + ss / 60) < 4
    except ValueError:
        return False


SJ_WHO = "全市場報價"
PACE = {"hist": [], "iv": None, "n": 0}


PER_ITEM = 4.1 / 1990      # 每檔快照約幾 MB（12-31 實測），還沒量到今天的數字前先用


def sj_pace(base, items, per_round, total):
    """永豐流量保護：保證收盤前用量不超過上限的 90%，額度夠就維持 base 秒。回傳 (間隔秒數, 給紀錄用的文字)。
    items：累計查了幾檔；per_round：平常一輪幾檔；total：全部幾檔（還沒做的「抓全部」先預留額度）。
    每檔用量＝開盤後最近 20 分鐘的平均（永豐回報用量會晚十幾秒，輪數太少時不準，先用 PER_ITEM）。"""
    used, lim = sj_source.usage_mb()
    if used is None or not lim:
        return base, ""
    now, H = time.time(), PACE["hist"]
    if H and used < H[-1][1] - 1:       # 永豐換日歸零
        H.clear()
    if now_min() >= START:
        H.append((now, used, items))
    while len(H) > 8 and now - H[0][0] > 1200:
        H.pop(0)
    each = (used - H[0][1]) / (items - H[0][2]) if len(H) >= 8 and items > H[0][2] else PER_ITEM
    per = each * per_round
    fulls = sum(1 for t in FULL_AT + (END,) if t > now_min()) if total > per_round else 0
    remain = max(1.0, END - now_min()) * 60
    budget = lim * 0.9 - used - fulls * each * total
    iv = 300 if budget <= 0 else round(min(300, max(base, per * remain / budget)))
    if PACE["iv"] is not None and abs(iv - PACE["iv"]) >= 5:
        log(f"永豐流量 {used}/{lim} MB，間隔調整為 {iv} 秒（平常一輪約 {per:.2f} MB）")
    PACE["iv"] = iv
    PACE["n"] += 1
    if PACE["n"] % 15 == 0:
        log(sj_source.usage_text())
    return iv, f" 永豐流量 {used}/{lim} MB 間隔 {iv} 秒"


def main():
    if datetime.now(TW).weekday() >= 5:
        log("週末，不記錄")
        return
    if now_min() >= END - 1:
        log("已收盤，不重複記錄（避免覆蓋今天的檔案）")
        return
    if other_writer_active():
        log("另一個記錄器正在記錄，這次不重複")
        return
    prev, _ = gh_get_today()
    today = datetime.now(TW).strftime("%Y-%m-%d")
    if FULL and build_universe_full_retry():
        pass                                   # 全部上市櫃普通股（盤中重啟也用全市場，不退回今天較小的清單）
    elif prev and prev.get("date") == today and universe_from_payload(prev):
        pass                                   # 盤中重啟：沿用今天的清單接著記
    elif os.path.isdir(DATA_DIR):
        build_universe()                       # 備援：各產業前 20 名
    elif not (prev and universe_from_payload(prev)):
        log("沒有任何清單，改用內建備用清單")
    load_themes()
    EXTRA_SET.update(EXTRA)
    rec, pusher = Recorder(), Pusher()
    rec.prior = {x[0]: x[5] or 0 for x in (prev or {}).get("stocks") or [] if len(x) > 5}
    if prev and prev.get("date") == datetime.now(TW).strftime("%Y-%m-%d") and prev.get("hist"):
        resume(rec, prev)
    # 08:57:30 開始抓：全市場一輪約 15–20 秒（證交所慢的時候會更久），9:00 開盤前每檔都先看過一次（成交量 0），開盤那筆集合競價才能照開高／開低直接算
    while now_min() < START - 2.5:
        time.sleep(5)
    log("報價來源：", "永豐金 API（快照）" if SJ else "證交所 MIS")
    rec.resolve_markets()
    if not rec.ex:
        log("抓不到任何報價，結束")
        sys.exit(1)
    last_push, blocked = 0, 0
    while now_min() < END:
        t0 = time.time()
        try:
            rec.step()
        except Exception as e:  # noqa: BLE001
            log("計算錯誤", type(e).__name__, e)
        # 09:10 還沒有任何成交 → 休市日（盤中重啟接續今天紀錄時不判斷，抓不到就繼續重試）
        # 只有「連得上、但拿到的報價都不是今天」才算休市；連不上（被擋）不算，繼續照煞車規則重試
        if now_min() > START + 10 and not rec.open_today and not rec.resumed and LAST_FETCH["ok"] > 0:
            log("09:10 仍無成交，判斷為休市，結束")
            return
        took = time.time() - t0
        # 煞車：一整輪連線都失敗（多半是被證交所擋）→ 等 2、4、8… 分鐘再試，最多 15 分鐘；恢復後回到每 60 秒
        if LAST_FETCH["ok"] == 0 and LAST_FETCH["fail"] > 0:
            blocked += 1
            wait = min(900, 60 * 2 ** blocked)
            log(f"這輪連線全部失敗（第 {blocked} 次），{wait // 60} 分鐘後再試")
            time.sleep(wait)
            continue
        blocked = 0
        pl = None
        if rec.hist:
            try:
                pl = rec.payload()
                CURRENT["payload"] = pl      # 在記錄器自己的執行緒裡做好，伺服器讀的是完整的一份
            except Exception as e:  # noqa: BLE001
                log("整理資料失敗", type(e).__name__, e)
        interval = SJ_POLL_SEC if SJ else POLL_SEC   # 永豐、證交所都是 60 秒一輪
        extra = ""
        if SJ:
            interval, extra = sj_pace(interval, rec.items, min(len(rec.ex), HOT + COLD + 20), len(rec.ex))
        if time.time() - last_push >= PUSH_SEC and pl:
            pusher.push(pl)
            last_push = time.time()
            log(f"已存檔 m={rec.hist[-1]['m']} 這輪 {took:.1f} 秒抓 {rec.got} 檔（今天看過 {rec.covered}）全市場 {sum(rec.nets)/1e8:+.2f} 億{extra}")
        time.sleep(max(1, interval - (time.time() - t0)))
    rec.force_full = True
    rec.step()
    CURRENT["payload"] = rec.payload()
    pusher.push(CURRENT["payload"])
    log("收盤，完成")
    if SJ:
        log(sj_source.usage_text())
        sj_source.reset()   # 收盤登出，釋放連線


if __name__ == "__main__":
    main()
