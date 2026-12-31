"""
永豐金 Shioaji 報價來源（取代證交所 MIS，避免 Render 被證交所封鎖）
- 金鑰放 Render Environment：SJ_API_KEY、SJ_SECRET_KEY（只開「行情／資料＋正式環境」，不開交易）
- 用 api.snapshots() 查快照：每次最多 500 檔，全市場約 4 次；永豐金限制 50 次／10 秒，我們每分鐘只查約 5 次
- 把快照轉成跟證交所 MIS 一樣的欄位（c, n, z, v, a, b, y, h, l, u, w, d, t, ex），記錄器其他邏輯不用改
"""
import os
import threading
import time
from contextlib import contextmanager
from datetime import datetime, timedelta, timezone

TW = timezone(timedelta(hours=8))

API_KEY = os.environ.get("SJ_API_KEY", "")
SECRET = os.environ.get("SJ_SECRET_KEY", "")
ENABLED = bool(API_KEY and SECRET) and os.environ.get("FLOW_SOURCE", "sj") != "mis"

_lock = threading.Lock()
_api = None
_last_call = [0.0]
GAP = 1.0          # 兩次快照請求之間至少 1 秒（上限是 10 秒 50 次，我們遠低於此）
CHUNK = 500        # 每次最多 500 檔（永豐金上限）
INDEX = {"t00": ("TSE", "IX0001"), "o00": ("OTC", "IX0043")}   # 發行量加權股價指數、櫃買指數（注意 IR0001 是報酬指數，不是加權）


def _log(*a):
    try:
        import flow_recorder
        flow_recorder.log("[永豐]", *a)
    except Exception:  # noqa: BLE001
        print("[永豐]", *a, flush=True)


def api():
    """登入一次，之後共用同一條連線（永豐金每人最多 5 條連線、每天最多登入 1000 次）。"""
    global _api
    with _lock:
        if _api is not None:
            return _api
        import shioaji as sj
        a = sj.Shioaji(simulation=False)
        a.login(api_key=API_KEY, secret_key=SECRET, subscribe_trade=False)
        _api = a
        _log("登入成功", getattr(sj, "__version__", ""))
        return _api


def reset():
    """連線出問題時：登出，下次再重新登入。"""
    global _api
    with _lock:
        if _api is not None:
            try:
                _api.logout()
            except Exception:  # noqa: BLE001
                pass
        _api = None


def usage_mb():
    """今天已用流量（MB）與上限（MB）。"""
    try:
        u = api().usage()
        return round(u.bytes / 1048576, 1), round(u.limit_bytes / 1048576, 1)
    except Exception:  # noqa: BLE001
        return None, None


# ---------- 流量明細（12-31）：每次查詢前後各讀一次用量，記到對應用途 ----------
# 兩個查詢同時進行時分不開是誰用的，只記次數、不記 MB，會落在「分不出來」；
# 「分不出來」也包含登入下載商品檔，以及同一帳號在別的地方使用 API。
_mlock = threading.Lock()
_active = []
_usage_pause = [0.0]
METER = {"since": None, "base": None, "last": None, "by": {}}


def _raw_usage():
    """今天已用的位元組數；讀不到回傳 None（失敗後 60 秒內不再讀，避免拖慢查詢）。"""
    if time.time() < _usage_pause[0]:
        return None
    try:
        n = int(api().usage().bytes)
    except Exception:  # noqa: BLE001
        _usage_pause[0] = time.time() + 60
        return None
    with _mlock:
        if METER["base"] is None or n < METER["last"] - 1048576:      # 第一次，或永豐換日歸零
            METER.update(since=datetime.now(TW).strftime("%m-%d %H:%M:%S"), base=n, by={})
            METER["last"] = n
        METER["last"] = max(METER["last"], n)
    return n


@contextmanager
def _meter(who, items):
    """who：用途名稱；items：這次查幾檔（K 線查詢填 1）。"""
    me = {"mixed": False}
    with _mlock:
        if _active:
            me["mixed"] = True
            for x in _active:
                x["mixed"] = True
        _active.append(me)
    ok = False
    try:
        b = _raw_usage()
        yield
        ok = True
    finally:
        a = _raw_usage() if ok else None
        with _mlock:
            _active.remove(me)
            r = METER["by"].setdefault(who, {"calls": 0, "items": 0, "bytes": 0, "clean": 0})
            r["calls"] += 1
            r["items"] += items
            if ok and a is not None and b is not None and a >= b and not me["mixed"]:
                r["bytes"] += a - b
                r["clean"] += items      # 量得準的檔數，用來算每檔平均


def round_mb(who, items):
    """用量得準的那幾次推算：某用途查 items 檔大約要幾 MB；還沒有數字回傳 None。"""
    with _mlock:
        r = METER["by"].get(who)
        return r["bytes"] / r["clean"] * items / 1048576 if r and r["clean"] and r["bytes"] else None


def usage_stats():
    """流量明細（start_recorder 會一起回傳）。mb：量得準的部分；other_mb：分不出來的部分。"""
    try:
        import shioaji as sj
        ver = getattr(sj, "__version__", "")
    except Exception:  # noqa: BLE001
        ver = None
    with _mlock:
        by = {k: {"calls": v["calls"], "items": v["items"], "mb": round(v["bytes"] / 1048576, 2)}
              for k, v in sorted(METER["by"].items(), key=lambda x: -x[1]["bytes"])}
        known = sum(v["bytes"] for v in METER["by"].values())
        base, last, since = METER["base"], METER["last"], METER["since"]
    return {"shioaji": ver, "since": since,
            "base_mb": None if base is None else round(base / 1048576, 1),
            "used_mb": None if last is None else round(last / 1048576, 1),
            "by": by, "other_mb": None if base is None else round((last - base - known) / 1048576, 2)}


def usage_text():
    s = usage_stats()
    return (f"流量明細（{s['since']} 起，套件 {s['shioaji']}）：" +
            "、".join(f"{k} {v['mb']} MB／{v['calls']} 次" for k, v in s["by"].items()) +
            f"、分不出來 {s['other_mb']} MB")


def _wait():
    d = _last_call[0] + GAP - time.time()
    if d > 0:
        time.sleep(d)
    _last_call[0] = time.time()


def _contract(key):
    """key：'2330'、或 't00'／'o00'（指數）。找不到回傳 None。"""
    a = api()
    if key in INDEX:
        if key in _IDX_CACHE:
            return _IDX_CACHE[key]
        ex, code = INDEX[key]
        c = None
        tries = (lambda: getattr(a.Contracts.Indexs, ex)[code],
                 lambda: a.Contracts.Indexs[code],
                 lambda: next(x for x in getattr(a.Contracts.Indexs, ex)
                              if str(getattr(x, "code", "")) == code))
        for i, f in enumerate(tries):
            try:
                c = f()
                if c is not None:
                    _log(f"指數 {key} 用第 {i + 1} 種寫法找到：", getattr(c, "code", ""), getattr(c, "name", ""))
                    break
            except Exception:  # noqa: BLE001
                c = None
        if c is None:
            _log(f"找不到指數 {key}")
        _IDX_CACHE[key] = c
        return c
    try:
        return a.Contracts.Stocks[key]
    except Exception:  # noqa: BLE001
        return None


_IDX_CACHE = {}


def _p(x):
    try:
        x = float(x)
        return f"{x:.4f}" if x > 0 else "-"
    except (TypeError, ValueError):
        return "-"


def _to_mis(s, c, key, today=None):
    """一筆永豐快照 → 證交所 MIS 格式的 dict。
    today：這一批已經看到今天的資料時傳入今天日期；今天還沒成交的股票（快照停在前一天）就當作今天量 0，
    等它今天第一筆成交時才能照內外盤正常計算。"""
    ts = datetime.fromtimestamp(s.ts / 1e9, tz=timezone.utc)   # 永豐的 ts 是「台灣時間當成 UTC」
    d = ts.strftime("%Y%m%d")
    stale = bool(today) and d != today
    close = float(s.close or 0)
    ref = float(getattr(c, "reference", 0) or 0)
    y = ref or (close - float(s.change_price or 0) if close else 0)
    is_idx = key in INDEX
    vol = 0 if stale else int(s.total_volume or 0)
    return {
        "c": key,
        "n": getattr(c, "name", key),
        "ex": "otc" if str(getattr(c, "exchange", "")).upper().endswith("OTC") else "tse",
        "z": _p(close) if (vol or is_idx) and not stale else "-",
        "v": str(vol),                                 # 累計成交量（張）
        "a": _p(s.sell_price) + "_",
        "b": _p(s.buy_price) + "_",
        "y": _p(y),
        "h": _p(s.high), "l": _p(s.low), "o": _p(s.open),
        "u": _p(getattr(c, "limit_up", 0)), "w": _p(getattr(c, "limit_down", 0)),
        "d": today if stale else d,
        "t": "" if stale else ts.strftime("%H:%M:%S"),
    }


def _kcontract(key):
    """K 棒用：t00 加權、o00 櫃買、TX 台指期近月連續合約。"""
    if key == "TX":
        a = api()
        for f in (lambda: a.Contracts.Futures.TXF["TXFR1"], lambda: a.Contracts.Futures.TXF.TXFR1,
                  lambda: a.Contracts.Futures["TXFR1"]):
            try:
                c = f()
                if c is not None:
                    return c
            except Exception:  # noqa: BLE001
                pass
        return None
    return _contract(key)


def kbars(key, start, end, who="K線"):
    """1 分 K：key＝t00／o00／TX，start、end＝'YYYY-MM-DD'。
    回傳 [(台灣時間 datetime（該分鐘結束時間）, 開, 高, 低, 收, 量, 金額)]。"""
    c = _kcontract(key)
    if c is None:
        raise RuntimeError(f"永豐找不到 {key}")
    _wait()
    with _meter(who, 1):
        kb = api().kbars(c, start=start, end=end)
    out = []
    amt = list(getattr(kb, "Amount", None) or [])
    for i, t in enumerate(kb.ts):
        dt = datetime.fromtimestamp(t / 1e9, tz=timezone.utc).replace(tzinfo=None)   # 台灣時間
        out.append((dt, kb.Open[i], kb.High[i], kb.Low[i], kb.Close[i],
                    kb.Volume[i] if i < len(kb.Volume) else 0, amt[i] if i < len(amt) else 0))
    return out


def fut_quote(who="網頁台指期"):
    """台指期即時報價（12-01 起取代期交所 MIS，期交所對 Render 回 520）。
    近月、次月連續合約一起查，取成交量較大的那個；欄位名稱跟期交所一樣，各處原本的計算不用改。
    SymbolID 結尾 -F＝日盤、-M＝夜盤，依「最後成交時間」判斷。抓不到就丟出例外。"""
    a = api()
    cs = []
    for code in ("TXFR1", "TXFR2"):
        try:
            c = a.Contracts.Futures.TXF[code]
        except Exception:  # noqa: BLE001
            c = None
        if c is not None:
            cs.append(c)
    if not cs:
        raise RuntimeError("永豐找不到台指期合約")
    _wait()
    with _meter(who, len(cs)):
        snaps = [s for s in a.snapshots(cs) if s.close]
    if not snaps:
        raise RuntimeError("永豐沒有台指期報價")
    s = max(snaps, key=lambda x: (x.ts // 86_400_000_000_000, x.total_volume or 0))   # 先比日期，再比成交量
    c = next((x for x in cs if s.code in (x.code, getattr(x, "target_code", None))), None)
    name = (getattr(c, "target_code", None) if c is not None else None) or s.code
    ts = datetime.fromtimestamp(s.ts / 1e9, tz=timezone.utc)      # 永豐的 ts 是「台灣時間當成 UTC」
    day = 845 <= ts.hour * 100 + ts.minute <= 1359
    return {
        "SymbolID": f"{name}-{'F' if day else 'M'}", "DispCName": "台指期",
        "CLastPrice": s.close,
        "CRefPrice": round(s.close - (s.change_price or 0), 2),   # 參考價＝現價－漲跌（合約上的參考價換盤時可能是舊的）
        "COpenPrice": s.open, "CHighPrice": s.high, "CLowPrice": s.low,
        "CTotalVolume": s.total_volume,
        "CTime": ts.strftime("%H%M%S"), "CDate": ts.strftime("%Y%m%d"),
    }


def tx_day_minutes():
    """今天台指期日盤的 1 分 K → [[距 09:00 分鐘數, 收盤價, 從 08:45 起的累計口數]]，用來補中斷的那一段。"""
    d = datetime.now(TW).strftime("%Y-%m-%d")
    out, vol = [], 0
    for dt, _o, _h, _l, c, v, _amt in kbars("TX", d, d, "補台指期缺口"):
        hm = dt.hour * 100 + dt.minute
        if dt.strftime("%Y-%m-%d") != d or not 845 <= hm <= 1345 or not c:
            continue
        vol += v or 0
        out.append([dt.hour * 60 + dt.minute - 540, c, vol])
    return out


def fetch(ex_list, who="網頁報價"):
    """ex_list：['tse_2330.tw', 'otc_o00.tw', ...]（跟 MIS 一樣的寫法）→ MIS 格式的 rows；整批失敗回傳 None。"""
    keys = [e.split("_", 1)[1].rsplit(".", 1)[0] for e in ex_list]
    pairs = [(k, _contract(k)) for k in keys]
    pairs = [(k, c) for k, c in pairs if c is not None]
    got, ok, fail = [], 0, 0
    for i in range(0, len(pairs), CHUNK):
        part = pairs[i:i + CHUNK]
        _wait()
        try:
            with _meter(who, len(part)):
                snaps = api().snapshots([c for _, c in part])
            ok += 1
        except Exception as e:  # noqa: BLE001
            fail += 1
            _log("快照失敗", type(e).__name__, str(e)[:120])
            if fail >= 2:
                reset()
                break
            continue
        by = {s.code: s for s in snaps}
        same_len = len(snaps) == len(part)
        for j, (k, c) in enumerate(part):
            s = by.get(getattr(c, "code", k))
            if s is None and same_len:
                s = snaps[j]            # 代號對不上（例如指數）時，照順序對應
            if s is not None:
                got.append((s, c, k))
    # 只要這一批有任何一檔是今天的資料，就代表今天有開盤；停在前一天的股票當作「今天還沒成交」
    dates = set()
    for s, _, _ in got:
        try:
            dates.add(datetime.fromtimestamp(s.ts / 1e9, tz=timezone.utc).strftime("%Y%m%d"))
        except Exception:  # noqa: BLE001
            pass
    today = datetime.now(timezone.utc).astimezone(TW).strftime("%Y%m%d")
    today = today if today in dates else None
    out = []
    for s, c, k in got:
        try:
            out.append(_to_mis(s, c, k, today))
        except Exception as e:  # noqa: BLE001
            _log("轉換失敗", k, type(e).__name__, e)
    return out, ok, fail
