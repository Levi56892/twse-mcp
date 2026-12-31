"""
台股報價 MCP 連接器（上市、上櫃、興櫃）
資料來源：
  - 盤中報價（上市、上櫃）：證交所「基本市況報導」查詢接口 mis.twse.com.tw（約數秒延遲，非官方 API）
  - 盤後資料（上市）：證交所 OpenAPI  openapi.twse.com.tw
  - 盤後資料（上櫃、興櫃）：櫃買中心 OpenAPI  www.tpex.org.tw/openapi
  - 美股：Finnhub 官方 API（FINNHUB_API_KEY），us_recorder.py 記錄的 us 分支
回傳格式一律是「列」(list of dict)，讓看板可以直接當表格使用。
"""
import csv
import io
import json
import os
import re
import sys
import threading
from concurrent.futures import ThreadPoolExecutor
import time
from datetime import datetime, timedelta, timezone
import requests
from mcp.server.fastmcp import FastMCP

PORT = int(os.environ.get("PORT", "8000"))
mcp = FastMCP("twse-quotes", host="0.0.0.0", port=PORT, stateless_http=True)

# 每個工具都丟到背景執行緒跑：某個資料來源很慢（例如證交所連線逾時）時，
# 只有那個工具在等，伺服器本身和其他工具照常回應，不會整台卡住讓連接器顯示「無法連線」。
import functools
import inspect
import anyio

_orig_tool = mcp.tool


def _threaded_tool(*args, **kwargs):
    deco = _orig_tool(*args, **kwargs)

    def wrap(fn):
        if inspect.iscoroutinefunction(fn):
            return deco(fn)

        @functools.wraps(fn)
        async def runner(*a, **k):
            return await anyio.to_thread.run_sync(functools.partial(fn, *a, **k))
        return deco(runner)
    return wrap


mcp.tool = _threaded_tool

MIS_URL = "https://mis.twse.com.tw/stock/api/getStockInfo.jsp"
TWSE = "https://openapi.twse.com.tw/v1"
TPEX = "https://www.tpex.org.tw/openapi/v1"
TPEX_CLOSE = "/tpex_mainboard_daily_close_quotes"   # 上櫃 每日收盤行情
TPEX_PE = "/tpex_mainboard_peratio_analysis"         # 上櫃 本益比、殖利率、淨值比
TPEX_ESB = "/tpex_esb_latest_statistics"             # 興櫃 當日行情
UA = {"User-Agent": "Mozilla/5.0 (twse-quotes-mcp)"}
QUOTE_TTL = int(os.environ.get("QUOTE_TTL", "15"))
DAILY_TTL = int(os.environ.get("DAILY_TTL", "1800"))
MAX_CODES = 50

_cache: dict = {}
_session = requests.Session()
_session.headers.update(UA)
TW_TZ = timezone(timedelta(hours=8))


def _cached(key, ttl, fn):
    hit = _cache.get(key)
    if hit and time.time() - hit[0] < ttl:
        return hit[1]
    val = fn()
    _cache[key] = (time.time(), val)
    return val


def _num(x):
    if x is None:
        return None
    s = str(x).replace(",", "").replace("+", "").strip()
    if s in ("", "-", "--", "---", "N/A", "除息", "除權"):
        return None
    try:
        return float(s)
    except ValueError:
        return None


def _get(d, *names):
    """欄位名稱可能有不同寫法，依序找第一個有值的。"""
    for n in names:
        if n in d and d[n] not in (None, ""):
            return d[n]
    return None


def _norm(k):
    return re.sub(r"[\s\-_()（）/、%．.]", "", str(k)).lower()


def _f(d, *cands):
    """欄位名稱寫法常有 '-'、'_'、括號 的差異；正規化後再比對。"""
    nd = {_norm(k): v for k, v in d.items()}
    for c in cands:
        v = nd.get(_norm(c))
        if v not in (None, ""):
            return v
    return None


def _ftok(d, *token_sets):
    """找第一個『包含所有關鍵字』的欄位，給名稱不確定的來源用。"""
    for toks in token_sets:
        for k, v in d.items():
            nk = _norm(k)
            if all(_norm(t) in nk for t in toks) and v not in (None, ""):
                return v
    return None


CODE_KEYS = ("Code", "SecuritiesCompanyCode", "CompanyCode", "StockCode", "證券代號", "公司代號", "股票代號", "代號")
NAME_KEYS = ("Name", "CompanyName", "CompanyAbbreviation", "證券名稱", "公司名稱", "公司簡稱", "名稱")


def _code(d):
    v = _f(d, *CODE_KEYS)
    return str(v).strip() if v is not None else None


def _clean_codes(codes):
    out = []
    for c in codes or []:
        c = str(c).strip()
        if c.isalnum() and c not in out:
            out.append(c)
    if not out:
        raise ValueError("請提供至少一個股票代號，例如 ['2330','6488']")
    if len(out) > MAX_CODES:
        raise ValueError(f"一次最多 {MAX_CODES} 檔")
    return out


def _fetch_json(base, path):
    def go():
        r = _session.get(base + path, timeout=30)
        r.raise_for_status()
        return r.json()
    return _cached(base + path, DAILY_TTL, go)


def _pick(data, codes):
    want = set(_clean_codes(codes))
    return [d for d in data if _code(d) in want]


# ---------- 盤中報價（上市、上櫃） ----------
def _fetch_mis(codes):
    # 有永豐金金鑰：改用永豐快照（Render 已被證交所 MIS 長期封鎖）
    try:
        import sj_source
        if sj_source.ENABLED:
            rows, ok, _ = sj_source.fetch([f"tse_{c}.tw" for c in codes])
            if ok:
                return [m for m in rows if m.get("c") in set(codes)]
    except Exception as e:  # noqa: BLE001
        print("永豐報價失敗，改用證交所：", type(e).__name__, e, flush=True)
    # 查詢順序固定（不打亂）
    # 跟記錄器共用排隊閘門：證交所每 5 秒最多約 3 個請求，超過整台 Render 會被封（2026-11-06 證實與順序無關）
    fr = sys.modules.get("flow_recorder")
    if fr is not None and hasattr(fr, "mis_wait"):
        fr.mis_wait()
    want = set(codes)
    ex_ch = "|".join(f"{m}_{c}.tw" for c in codes for m in ("tse", "otc"))
    if not _session.cookies:
        try:
            _session.get("https://mis.twse.com.tw/stock/index.jsp", timeout=10)
        except requests.RequestException:
            pass
    r = _session.get(MIS_URL, params={"ex_ch": ex_ch, "json": 1, "delay": 0,
                                      "_": int(time.time() * 1000)}, timeout=10)
    r.raise_for_status()
    # 只留真的有資料的（查不到的那一邊會回空殼）
    return [m for m in r.json().get("msgArray", []) if m.get("c") and m.get("c") in want]


def _first_level(s):
    return _num(str(s).split("_")[0]) if s else None


@mcp.tool()
def get_quotes(codes: list[str]) -> list[dict]:
    """取得台股盤中即時報價（上市、上櫃皆可），約數秒延遲。興櫃請改用 get_emerging_quotes。
    codes：股票代號清單，例如 ["2330", "6488"]，一次最多 50 檔。
    回傳每檔一列：ticker, name, market, price, prev_close, change, change_pct,
    open, high, low, volume_lots(累計成交張數), quote_time。"""
    codes = _clean_codes(codes)
    raw = _cached("mis:" + ",".join(sorted(codes)), QUOTE_TTL, lambda: _fetch_mis(codes))
    rows = []
    for m in raw:
        prev = _num(m.get("y"))
        price = _num(m.get("z")) or _first_level(m.get("b")) or _first_level(m.get("a")) or prev
        chg = (price - prev) if (price is not None and prev) else None
        rows.append({
            "ticker": m.get("c"), "name": m.get("n"),
            "market": "上市" if m.get("ex") == "tse" else "上櫃",
            "price": price, "prev_close": prev,
            "change": round(chg, 2) if chg is not None else None,
            "change_pct": round(chg / prev, 5) if chg is not None else None,
            "open": _num(m.get("o")), "high": _num(m.get("h")), "low": _num(m.get("l")),
            "volume_lots": _num(m.get("v")),
            "quote_time": f"{m.get('d', '')} {m.get('t', '')}".strip(),
        })
    order = {c: i for i, c in enumerate(codes)}
    rows.sort(key=lambda x: order.get(x["ticker"], 999))
    return rows


# ---------- 盤後收盤（上市 + 上櫃） ----------
@mcp.tool()
def get_daily_close(codes: list[str]) -> list[dict]:
    """取得最近一個交易日的盤後行情，上市與上櫃皆可（證交所、櫃買中心官方 OpenAPI）。
    回傳：ticker, name, market, date(民國年), open, high, low, close, change, volume_shares, shares_issued(僅上櫃)。"""
    rows = []
    for d in _pick(_fetch_json(TWSE, "/exchangeReport/STOCK_DAY_ALL"), codes):
        rows.append({
            "ticker": _code(d), "name": _f(d, *NAME_KEYS), "market": "上市", "date": d.get("Date"),
            "open": _num(d.get("OpeningPrice")), "high": _num(d.get("HighestPrice")),
            "low": _num(d.get("LowestPrice")), "close": _num(d.get("ClosingPrice")),
            "change": _num(d.get("Change")), "volume_shares": _num(d.get("TradeVolume")),
            "shares_issued": None,
        })
    for d in _pick(_fetch_json(TPEX, TPEX_CLOSE), codes):
        rows.append({
            "ticker": _code(d), "name": _f(d, *NAME_KEYS), "market": "上櫃",
            "date": _get(d, "Date", "資料日期"),
            "open": _num(_get(d, "Open", "OpeningPrice", "開盤")),
            "high": _num(_get(d, "High", "Highest", "HighestPrice", "最高")),
            "low": _num(_get(d, "Low", "Lowest", "LowestPrice", "最低")),
            "close": _num(_get(d, "Close", "ClosingPrice", "收盤")),
            "change": _num(_get(d, "Change", "漲跌")),
            "volume_shares": _num(_get(d, "TradingShares", "TradingVolume", "TradeVolume", "成交股數")),
            "shares_issued": _num(_get(d, "IssuedShares", "NumberOfSharesIssued", "Capitals", "發行股數")),
        })
    return rows


# ---------- 評價（上市 + 上櫃） ----------
@mcp.tool()
def get_valuation(codes: list[str]) -> list[dict]:
    """取得本益比、殖利率(%)、股價淨值比，上市與上櫃皆可（每日盤後更新）。
    回傳：ticker, name, market, date(民國年), pe, dividend_yield_pct, pb。"""
    rows = []
    for d in _pick(_fetch_json(TWSE, "/exchangeReport/BWIBBU_ALL"), codes):
        rows.append({"ticker": _code(d), "name": _f(d, *NAME_KEYS), "market": "上市", "date": d.get("Date"),
                     "pe": _num(d.get("PEratio")), "dividend_yield_pct": _num(d.get("DividendYield")),
                     "pb": _num(d.get("PBratio"))})
    for d in _pick(_fetch_json(TPEX, TPEX_PE), codes):
        rows.append({"ticker": _code(d), "name": _f(d, *NAME_KEYS), "market": "上櫃",
                     "date": _get(d, "Date", "資料日期"),
                     "pe": _num(_get(d, "PriceEarningRatio", "PEratio", "PERatio", "本益比")),
                     "dividend_yield_pct": _num(_get(d, "YieldRatio", "DividendYield", "殖利率")),
                     "pb": _num(_get(d, "PriceBookRatio", "PBratio", "PBRatio", "股價淨值比"))})
    return rows


# ---------- 興櫃 ----------
@mcp.tool()
def get_emerging_quotes(codes: list[str]) -> list[dict]:
    """取得興櫃股票的當日行情（櫃買中心官方 OpenAPI，每日更新，非盤中逐筆）。
    回傳：ticker, name, market, date, price(最後成交), prev_avg(前日均價), avg(當日均價),
    high, low, bid, ask, change_vs_prev_avg, volume_shares。"""
    rows = []
    for d in _pick(_fetch_json(TPEX, TPEX_ESB), codes):
        price = _num(_get(d, "LatestPrice", "LastPrice", "Close", "TransactionPrice", "成交", "最後成交價"))
        prev_avg = _num(_get(d, "PreviousAveragePrice", "PreviousDayAveragePrice", "前日均價"))
        rows.append({
            "ticker": _code(d), "name": _f(d, *NAME_KEYS), "market": "興櫃",
            "date": _get(d, "Date", "資料日期"),
            "price": price, "prev_avg": prev_avg,
            "avg": _num(_get(d, "Average", "DailyAveragePrice", "AveragePrice", "日均價")),
            "high": _num(_get(d, "Highest", "High", "最高")),
            "low": _num(_get(d, "Lowest", "Low", "最低")),
            "bid": _num(_get(d, "BuyingPrice", "LatestBidPrice", "BidPrice", "PurchasePrice", "買進價")),
            "ask": _num(_get(d, "SellingPrice", "LatestAskPrice", "LatesAskPrice", "AskPrice", "SellingPrice", "賣出價")),
            "change_vs_prev_avg": round(price / prev_avg - 1, 5) if (price and prev_avg) else None,
            "volume_shares": _num(_get(d, "TransactionVolume", "TradingVolume", "TradingShares", "成交量")),
        })
    return rows


# ---------- 三大法人、月營收、財報 ----------
TWSE_REV = ["/opendata/t187ap05_L"]
TPEX_REV = ["/mopsfin_t187ap05_O"]
TWSE_EPS = ["/opendata/t187ap14_L"]
TPEX_EPS = ["/mopsfin_t187ap14_O"]
IND = ["ci", "basi", "bd", "fh", "ins", "mim"]   # 一般業、銀行、證券期貨、金控、保險、異業
TWSE_IS = [f"/opendata/t187ap06_L_{x}" for x in IND]
TPEX_IS = [f"/mopsfin_t187ap06_O_{x}" for x in IND]
TWSE_BS = [f"/opendata/t187ap07_L_{x}" for x in IND]
TPEX_BS = [f"/mopsfin_t187ap07_O_{x}" for x in IND]
TPEX_INST = ["/tpex_3insti_daily_trading"]


def _multi(base, paths):
    """依序抓多個來源合併，抓不到的略過（例如某產業別沒有資料）。"""
    rows = []
    for p in paths:
        key = "fail:" + base + p
        hit = _cache.get(key)
        if hit and time.time() - hit[0] < DAILY_TTL:
            continue   # 最近抓過失敗（例如這個產業別沒有資料），先跳過
        try:
            data = _fetch_json(base, p)
            if isinstance(data, list):
                rows.extend(data)
        except Exception:  # noqa: BLE001
            _cache[key] = (time.time(), None)
    return rows


def _index(rows):
    out = {}
    for d in rows:
        c = _code(d)
        if c:
            out[c] = d
    return out


def _lots(x):
    v = _num(x)
    return round(v / 1000) if v is not None else None


def _twse_t86():
    """證交所三大法人買賣超（個股），往前找最近一個有資料的交易日。"""
    def go():
        day = datetime.now(TW_TZ)
        for _ in range(10):
            ds = day.strftime("%Y%m%d")
            try:
                r = _session.get("https://www.twse.com.tw/rwd/zh/fund/T86",
                                 params={"date": ds, "selectType": "ALLBUT0999", "response": "json"}, timeout=30)
                j = r.json()
                if j.get("stat") == "OK" and j.get("data"):
                    f = j["fields"]
                    return [dict(zip(f, row), _date=ds) for row in j["data"]]
            except Exception:  # noqa: BLE001
                pass
            day -= timedelta(days=1)
        return []
    return _cached("t86", DAILY_TTL, go)


def _inst_row(d, market):
    if market == "上市":
        f1 = _num(_f(d, "外陸資買賣超股數(不含外資自營商)")) or 0
        f2 = _num(_f(d, "外資自營商買賣超股數")) or 0
        foreign = f1 + f2
        trust = _num(_f(d, "投信買賣超股數"))
        dealer = _num(_f(d, "自營商買賣超股數"))
        total = _num(_f(d, "三大法人買賣超股數"))
        date = d.get("_date")
    else:
        foreign = _num(_f(d, "ForeignInvestorsIncludeMainlandAreaInvestors-Difference", "外資及陸資-買賣超股數"))
        trust = _num(_f(d, "SecuritiesInvestmentTrustCompanies-Difference", "投信-買賣超股數"))
        dealer = _num(_f(d, "Dealers-Difference", "自營商-買賣超股數"))
        total = _num(_f(d, "TotalDifference", "三大法人買賣超股數合計"))
        date = _f(d, "Date", "資料日期")
    return {"foreign_lots": _lots(foreign), "trust_lots": _lots(trust),
            "dealer_lots": _lots(dealer), "total_lots": _lots(total), "inst_date": date}


@mcp.tool()
def get_institutional(codes: list[str]) -> list[dict]:
    """取得三大法人買賣超（最近一個交易日，單位：張），上市與上櫃皆可。
    回傳：ticker, name, market, inst_date, foreign_lots(外資), trust_lots(投信), dealer_lots(自營商), total_lots(合計)。
    證交所通常在下午 4 點半後公布當日資料。"""
    want = _clean_codes(codes)
    rows = []
    tw = _index(_twse_t86())
    tp = _index(_multi(TPEX, TPEX_INST))
    for c in want:
        if c in tw:
            rows.append({"ticker": c, "name": str(_f(tw[c], *NAME_KEYS) or "").strip(), "market": "上市", **_inst_row(tw[c], "上市")})
        elif c in tp:
            rows.append({"ticker": c, "name": _f(tp[c], *NAME_KEYS), "market": "上櫃", **_inst_row(tp[c], "上櫃")})
    return rows


def _rev_row(d):
    return {
        "industry": _f(d, "產業別"),
        "rev_month": _f(d, "資料年月"),
        "revenue_k": _num(_f(d, "營業收入-當月營收")),
        "rev_mom_pct": _num(_f(d, "營業收入-上月比較增減(%)", "營業收入-上月比較增減")),
        "rev_yoy_pct": _num(_f(d, "營業收入-去年同月增減(%)", "營業收入-去年同月增減")),
        "rev_ytd_k": _num(_f(d, "累計營業收入-當月累計營收")),
        "rev_ytd_yoy_pct": _num(_f(d, "累計營業收入-前期比較增減(%)", "累計營業收入-前期比較增減")),
    }


@mcp.tool()
def get_monthly_revenue(codes: list[str]) -> list[dict]:
    """取得最新一個月的月營收（上市、上櫃），金額單位：千元。
    回傳：ticker, name, market, industry, rev_month(民國年月), revenue_k, rev_mom_pct(月增%), rev_yoy_pct(年增%),
    rev_ytd_k(累計營收), rev_ytd_yoy_pct(累計年增%)。"""
    want = _clean_codes(codes)
    tw, tp = _index(_multi(TWSE, TWSE_REV)), _index(_multi(TPEX, TPEX_REV))
    rows = []
    for c in want:
        for src, mkt in ((tw, "上市"), (tp, "上櫃")):
            if c in src:
                rows.append({"ticker": c, "name": _f(src[c], *NAME_KEYS), "market": mkt, **_rev_row(src[c])})
                break
    return rows


def _is_row(d):
    return {
        "fin_year": _f(d, "年度", "Year"), "fin_quarter": _f(d, "季別", "Season"),
        "revenue_k": _num(_f(d, "營業收入", "收益", "淨收益", "利息淨收益")),
        "gross_profit_k": _num(_f(d, "營業毛利(毛損)淨額", "營業毛利(毛損)", "營業毛利")),
        "operating_income_k": _num(_f(d, "營業利益(損失)", "營業利益")),
        "pretax_income_k": _num(_f(d, "稅前淨利(淨損)", "繼續營業單位稅前淨利(淨損)", "稅前淨利")),
        "net_income_k": _num(_f(d, "淨利(淨損)歸屬於母公司業主", "淨利(損)歸屬於母公司業主", "本期淨利(淨損)", "本期稅後淨利(淨損)")),
        "eps": _num(_f(d, "基本每股盈餘(元)", "基本每股盈餘", "每股盈餘")),
    }


def _bs_row(d):
    return {
        "total_assets_k": _num(_f(d, "資產總額", "資產總計")),
        "total_liabilities_k": _num(_f(d, "負債總額", "負債總計")),
        "equity_parent_k": _num(_f(d, "歸屬於母公司業主之權益合計", "權益總額", "權益總計")),
        "book_value_per_share": _num(_f(d, "每股參考淨值")),
    }


@mcp.tool()
def get_financials(codes: list[str]) -> list[dict]:
    """取得最新一期季報（財報）重點，上市與上櫃皆可，金額單位：千元。
    損益數字為『當年度累計』：第 1 季=1-3 月、第 3 季=1-9 月、第 4 季=全年（即年報數字）。
    回傳：ticker, name, market, fin_year, fin_quarter, revenue_k, gross_profit_k, operating_income_k, pretax_income_k,
    net_income_k, eps, gross_margin, operating_margin, net_margin, total_assets_k, total_liabilities_k,
    equity_parent_k, debt_ratio, roe_ytd, book_value_per_share。"""
    want = _clean_codes(codes)
    srcs = (("上市", _index(_multi(TWSE, TWSE_IS)), _index(_multi(TWSE, TWSE_BS))),
            ("上櫃", _index(_multi(TPEX, TPEX_IS)), _index(_multi(TPEX, TPEX_BS))))
    rows = []
    for c in want:
        for mkt, inc, bal in srcs:
            if c in inc or c in bal:
                r = {"ticker": c, "name": _f((inc.get(c) or bal.get(c)), *NAME_KEYS), "market": mkt}
                r.update(_is_row(inc[c]) if c in inc else _is_row({}))
                r.update(_bs_row(bal[c]) if c in bal else _bs_row({}))
                rev, gp, op, ni = r["revenue_k"], r["gross_profit_k"], r["operating_income_k"], r["net_income_k"]
                ta, tl, eq = r["total_assets_k"], r["total_liabilities_k"], r["equity_parent_k"]
                r["gross_margin"] = round(gp / rev, 4) if (gp is not None and rev) else None
                r["operating_margin"] = round(op / rev, 4) if (op is not None and rev) else None
                r["net_margin"] = round(ni / rev, 4) if (ni is not None and rev) else None
                r["debt_ratio"] = round(tl / ta, 4) if (tl is not None and ta) else None
                r["roe_ytd"] = round(ni / eq, 4) if (ni is not None and eq) else None
                rows.append(r)
                break
    return rows


# ---------- 選股器用：全市場一張表 ----------
@mcp.tool()
def get_screener_universe(market: str = "all") -> list[dict]:
    """選股器用：一次取得全市場上市、上櫃普通股（不含 ETF、權證）的重點指標，一檔一列。
    market：all、上市、上櫃。
    回傳：ticker, name, market, industry, close, change_pct, pe, dividend_yield_pct, pb,
    rev_month, rev_yoy_pct, rev_mom_pct, rev_ytd_yoy_pct, fin_period, eps_ytd,
    foreign_lots, trust_lots, dealer_lots, total_lots。第一次呼叫要抓很多資料，可能需要一兩分鐘。"""
    stock = re.compile(r"^[1-9]\d{3}$")
    out = {}

    def base(c, name, mkt):
        return out.setdefault(c, {"ticker": c, "name": name, "market": mkt, "industry": None, "close": None,
                                  "change_pct": None, "pe": None, "dividend_yield_pct": None, "pb": None,
                                  "rev_month": None, "rev_yoy_pct": None, "rev_mom_pct": None, "rev_ytd_yoy_pct": None,
                                  "fin_period": None, "eps_ytd": None, "foreign_lots": None, "trust_lots": None,
                                  "dealer_lots": None, "total_lots": None})

    def px(r, close, chg):
        r["close"] = close
        if close is not None and chg is not None and close - chg:
            r["change_pct"] = round(chg / (close - chg), 5)

    if market in ("all", "上市"):
        for d in _fetch_json(TWSE, "/exchangeReport/STOCK_DAY_ALL"):
            c = _code(d)
            if c and stock.match(c):
                px(base(c, _f(d, *NAME_KEYS), "上市"), _num(d.get("ClosingPrice")), _num(d.get("Change")))
    if market in ("all", "上櫃"):
        for d in _fetch_json(TPEX, TPEX_CLOSE):
            c = _code(d)
            if c and stock.match(c):
                px(base(c, _f(d, *NAME_KEYS), "上櫃"), _num(_f(d, "Close")), _num(_f(d, "Change")))

    for d in _fetch_json(TWSE, "/exchangeReport/BWIBBU_ALL") + _fetch_json(TPEX, TPEX_PE):
        c = _code(d)
        if c in out:
            out[c].update(pe=_num(_f(d, "PEratio", "PriceEarningRatio")),
                          dividend_yield_pct=_num(_f(d, "DividendYield", "YieldRatio")),
                          pb=_num(_f(d, "PBratio", "PriceBookRatio")))

    for d in _multi(TWSE, TWSE_REV) + _multi(TPEX, TPEX_REV):
        c = _code(d)
        if c in out:
            rv = _rev_row(d)
            out[c].update(industry=rv["industry"], rev_month=rv["rev_month"], rev_yoy_pct=rv["rev_yoy_pct"],
                          rev_mom_pct=rv["rev_mom_pct"], rev_ytd_yoy_pct=rv["rev_ytd_yoy_pct"])

    for d in _multi(TWSE, TWSE_IS) + _multi(TPEX, TPEX_IS):
        c = _code(d)
        if c in out:
            ir = _is_row(d)
            if ir["eps"] is not None:
                out[c].update(eps_ytd=ir["eps"], fin_period=f"{ir['fin_year']}Q{ir['fin_quarter']}")

    for d in _twse_t86():
        c = _code(d)
        if c in out:
            out[c].update({k: v for k, v in _inst_row(d, "上市").items() if k != "inst_date"})
    for d in _multi(TPEX, TPEX_INST):
        c = _code(d)
        if c in out:
            out[c].update({k: v for k, v in _inst_row(d, "上櫃").items() if k != "inst_date"})

    return sorted(out.values(), key=lambda r: r["ticker"])


# ---------- 歷史資料（GitHub data 分支，由 collector.py 每天自動更新） ----------
DATA_BASE = os.environ.get("DATA_BASE", "https://raw.githubusercontent.com/Levi56892/twse-mcp/data").rstrip("/")


def _store_csv(p, ttl):
    def go():
        r = _session.get(f"{DATA_BASE}/{p}", timeout=30)
        if r.status_code == 404:
            return []
        r.raise_for_status()
        rows = []
        for row in csv.DictReader(io.StringIO(r.content.decode("utf-8"))):
            rows.append({k: (v if k in ("date", "month", "period") else _num(v)) for k, v in row.items()})
        return rows
    return _cached("store:" + p, ttl, go)


def _store_json(p, ttl):
    def go():
        r = _session.get(f"{DATA_BASE}/{p}", timeout=30)
        if r.status_code == 404:
            return {}
        r.raise_for_status()
        return r.json()
    return _cached("store:" + p, ttl, go)


def _stock_info(code):
    info = _store_json("stocks.json", 6 * 3600).get(code) or {}
    return info.get("name"), info.get("market")


@mcp.tool()
def get_stock_history(code: str, start: str = "", end: str = "") -> list[dict]:
    """取得個股每日股價與籌碼歷史（2015 年起，每天收盤後自動更新，資料存在 GitHub）。
    code：股票代號；start、end：YYYY-MM-DD，可不填（不填＝全部）。每個交易日一列：
    ticker, name, market, date, open, high, low, close, volume_lots(成交張數),
    foreign_lots, trust_lots, dealer_lots, total_lots(三大法人買賣超，張),
    margin_lots(融資餘額，張), short_lots(融券餘額，張), short_margin_ratio(券資比),
    sbl_lots(借券賣出餘額，張), foreign_hold_lots(外資持股，張), foreign_hold_pct(外資持股比率 %)。"""
    code = _clean_codes([code])[0]
    name, market = _stock_info(code)
    this_year = datetime.now(TW_TZ).year
    y0 = int(start[:4]) if start[:4].isdigit() else 2015
    y1 = int(end[:4]) if end[:4].isdigit() else this_year
    rows = []
    for y in range(max(2015, y0), min(this_year, y1) + 1):
        rows.extend(_store_csv(f"daily/{code}/{y}.csv", 1800 if y == this_year else 7 * 86400))
    out = []
    for r in rows:
        if (start and r["date"] < start) or (end and r["date"] > end):
            continue
        m, s = r.get("margin_lots"), r.get("short_lots")
        out.append({"ticker": code, "name": name, "market": market, **r,
                    "short_margin_ratio": round(s / m, 5) if (m and s is not None) else None})
    out.sort(key=lambda r: r["date"])
    return out


@mcp.tool()
def get_revenue_history(code: str) -> list[dict]:
    """取得個股月營收歷史（金額單位：千元），每月一列：ticker, month(YYYY-MM), revenue_k, last_month_k,
    last_year_k, mom_pct(月增%), yoy_pct(年增%), ytd_k(累計營收), ytd_last_k, ytd_yoy_pct(累計年增%)。"""
    code = _clean_codes([code])[0]
    return [{"ticker": code, **r} for r in _store_csv(f"revenue/{code}.csv", 6 * 3600)]


@mcp.tool()
def get_financials_history(code: str) -> list[dict]:
    """取得個股季報歷史（金額單位：千元；損益為當年度累計，Q4＝全年），每季一列：ticker, period(如 2026Q2),
    revenue_k, gross_profit_k, operating_income_k, pretax_income_k, net_income_k, eps,
    total_assets_k, total_liabilities_k, equity_parent_k, book_value_per_share。"""
    code = _clean_codes([code])[0]
    return [{"ticker": code, **r} for r in _store_csv(f"financials/{code}.csv", 6 * 3600)]


@mcp.tool()
def get_holder_history(code: str) -> list[dict]:
    """取得個股集保股權分散歷史（每週一筆），每週一列：ticker, date, holders(總人數),
    big400_pct(400 張以上 %), big1000_pct(1000 張以上 %), retail_pct(400 張以下 %),
    l1_pct…l15_pct(各持股分級占比 %)、l1_holders…l15_holders(各分級人數)。
    分級：1=1-999股、2=1-5張、3=5-10張、4=10-15張、5=15-20張、6=20-30張、7=30-40張、8=40-50張、
    9=50-100張、10=100-200張、11=200-400張、12=400-600張、13=600-800張、14=800-1000張、15=1000張以上。"""
    code = _clean_codes([code])[0]
    return [{"ticker": code, **r} for r in _store_csv(f"holders/{code}.csv", 6 * 3600)]


@mcp.tool()
def get_margin_market(days: int = 250) -> dict:
    """大盤融資維持率（上市、上櫃，皆扣除 ETF；每天收盤後由 GitHub Actions 的 margin_market.py 推估）。
    days：最近幾個交易日（最多 500）。回傳 {"上市": rows, "上櫃": rows}，
    rows 每列 [日期, 維持率(1.35＝135%), 融資市值(億), 推估融資金額(億), 融資餘額(張)]。"""
    d = _store_json("margin_market.json", 300)
    n = max(1, min(int(days or 250), 500))
    return {k: (v or [])[-n:] for k, v in d.items()} if d else {"上市": [], "上櫃": [], "error": "尚未產生資料"}


@mcp.tool()
def get_store_status() -> dict:
    """查看歷史資料庫的狀態：最後更新時間、還有多少交易日待回補。"""
    st = _store_json("status.json", 300)
    days = st.get("days", {})
    filled = sorted(d for d, v in days.items() if any(x == 1 for x in v.values()))
    return {"updated_at": st.get("updated_at"), "remaining_days": st.get("remaining_days"),
            "earliest_day": filled[0] if filled else None, "latest_day": filled[-1] if filled else None,
            "days_with_data": len(filled)}


# ---------- 檢查用 ----------
PEEK = {
    "tpex_close": (TPEX, TPEX_CLOSE), "tpex_pe": (TPEX, TPEX_PE), "tpex_esb": (TPEX, TPEX_ESB),
    "twse_rev": (TWSE, TWSE_REV[0]), "tpex_rev": (TPEX, TPEX_REV[0]),
    "twse_is": (TWSE, TWSE_IS[0]), "tpex_is": (TPEX, TPEX_IS[0]),
    "twse_bs": (TWSE, TWSE_BS[0]), "tpex_bs": (TPEX, TPEX_BS[0]),
    "twse_eps": (TWSE, TWSE_EPS[0]), "tpex_eps": (TPEX, TPEX_EPS[0]),
    "tpex_inst": (TPEX, TPEX_INST[0]),
}


# ---------- 盤中資金流（flow_recorder.py 由 GitHub Actions 每分鐘更新） ----------
FLOW_REPO = os.environ.get("FLOW_REPO", "Levi56892/twse-mcp")
# 讀 GitHub 用的金鑰：有金鑰每小時 5,000 次，快取 20 秒（配合記錄器每 30 秒一輪）；沒有金鑰每小時只有 60 次，只能快取 75 秒
GH_READ_TOKEN = os.environ.get("GITHUB_TOKEN") or os.environ.get("GH_WRITE_TOKEN")
FLOW_TTL = int(os.environ.get("FLOW_TTL") or (20 if GH_READ_TOKEN else 75))


def _fetch_flow():
    # 先走 GitHub API（沒有 CDN 快取，最即時）；被限流時改走 raw（最多約 5 分鐘延遲）
    headers = {"Accept": "application/vnd.github.raw+json"}
    tok = GH_READ_TOKEN
    if tok:
        headers["Authorization"] = f"Bearer {tok}"
    try:
        r = _session.get(f"https://api.github.com/repos/{FLOW_REPO}/contents/today.json",
                         params={"ref": "flow"}, headers=headers, timeout=20)
        if r.status_code == 200:
            return r.json(), "api"
    except requests.RequestException:
        pass
    r = _session.get(f"https://raw.githubusercontent.com/{FLOW_REPO}/flow/today.json", timeout=20)
    if r.status_code == 404:
        return None, "none"
    r.raise_for_status()
    return r.json(), "raw"


def _flow_data():
    """盤中資金流：記錄器就跑在這台伺服器上時，直接讀它記憶體裡最新一輪的結果（每 60 秒更新）；
    沒有（記錄器沒在這裡跑、伺服器剛重啟）才去 GitHub 讀 today.json。"""
    fr = sys.modules.get("flow_recorder")
    pl = (getattr(fr, "CURRENT", None) or {}).get("payload") if fr is not None else None
    if pl and pl.get("date") == datetime.now(TW_TZ).strftime("%Y-%m-%d"):
        return pl, "memory"
    return _cached("flow", FLOW_TTL, _fetch_flow)


@mcp.tool()
def get_fund_flow() -> dict:
    """盤中各產業主動買賣淨額（外盤−內盤金額，單位億元），由伺服器上的記錄器在交易日 09:00–13:30 每 60 秒計算（盤中直接讀記憶體，否則讀 GitHub 存檔）。
    回傳：date, updated(最後存檔時間), last_trade_min(距 09:00 的分鐘數), covered(涵蓋檔數),
    seeded(是否有開盤後才啟動而用 CLV 估算的部分), sectors:[{name,g}],
    intensity:[最近一次各產業成交金額], hist:[{m:距 09:00 分鐘, n:[各產業累計淨額，順序同 sectors]}], source。
    只保留當天；不是交易日或還沒開始記錄時，date 會是之前的日期或回傳 empty=true。"""
    data, src = _flow_data()
    if not data:
        return {"empty": True, "source": src}
    return {**data, "source": src}


@mcp.tool()
def get_index_series() -> dict:
    """當天加權（t00）、櫃買（o00）盤中走勢（資金流記錄器每分鐘存的點，比 get_fund_flow 輕很多）。
    回傳：date, updated, t00:[[距 09:00 分鐘, 指數]], o00:[[...]]。"""
    data, src = _flow_data()
    idx = (data or {}).get("idx") or {}
    return {"date": (data or {}).get("date"), "updated": (data or {}).get("updated"),
            "t00": idx.get("t00") or [], "o00": idx.get("o00") or [], "source": src}


# ---------- 個股漲跌貢獻點數（上市→加權、上櫃→櫃買） ----------
SHARES_TTL = 12 * 3600


_bg_busy = set()      # 正在背景更新的 key
_bg_fail = {}         # key -> 上次失敗時間（60 秒內不重試，免得每個請求都卡在逾時）


def _cached_bg(key, ttl, fn, empty):
    """快取過期時先回舊的、背景再更新；更新失敗就繼續用舊的。完全沒有舊資料才當場抓，抓不到回 empty。"""
    def run():
        try:
            _cache[key] = (time.time(), fn())
            _bg_fail.pop(key, None)
        except Exception as e:  # noqa: BLE001
            _bg_fail[key] = time.time()
            print("貢獻點數：更新失敗", key, type(e).__name__, str(e)[:120], flush=True)
        finally:
            _bg_busy.discard(key)

    hit = _cache.get(key)
    if hit and time.time() - hit[0] < ttl:
        return hit[1]
    if time.time() - _bg_fail.get(key, 0) >= 60 and key not in _bg_busy:
        _bg_busy.add(key)
        if hit:
            threading.Thread(target=run, daemon=True).start()
        else:
            run()
    hit = _cache.get(key)
    return hit[1] if hit else empty


def _shares_of(mkt):
    """某市場的已發行普通股數 {代號: 股數}：證交所／櫃買中心公司基本資料（每天更新一次就夠）。"""
    base, path = (TWSE, "/opendata/t187ap03_L") if mkt == "上市" else (TPEX, "/mopsfin_t187ap03_O")

    def go():
        r = _session.get(base + path, timeout=30)
        r.raise_for_status()
        out = {}
        for d in r.json():
            c = _code(d)
            n = _num(_f(d, "已發行普通股數或TDR原股發行股數", "IssueShares") or
                     _ftok(d, ("已發行", "股數"), ("Issue", "Shares")))
            if c and n:
                out[c] = n
        if not out:
            raise ValueError("沒有資料")
        return out
    return _cached_bg("shares:" + mkt, SHARES_TTL, go, {})


def _prev_close_of(mkt, flow_date):
    """某市場普通股昨收：最新一份盤後收盤行情；若那份已是今天（收盤後更新了）就用 收盤−漲跌 回推。"""
    base, path, ck = (TWSE, "/exchangeReport/STOCK_DAY_ALL", "ClosingPrice") if mkt == "上市" else (TPEX, TPEX_CLOSE, "Close")

    def go():
        out = {}
        for d in _fetch_json(base, path):
            c = _code(d)
            if not c or not _STOCK4.match(c):      # 權證、ETF 用不到，先跳過（上櫃一份有上萬筆）
                continue
            close, chg = _num(_f(d, ck)), _num(_f(d, "Change"))
            if not close:
                continue
            ds = re.sub(r"\D", "", str(d.get("Date") or ""))
            same_day = len(ds) == 7 and f"{int(ds[:3]) + 1911}-{ds[3:5]}-{ds[5:]}" == flow_date
            out[c] = (close - chg) if (same_day and chg is not None) else close
        if not out:
            raise ValueError("沒有資料")
        return out
    return _cached_bg(f"prev:{mkt}:{flow_date}", DAILY_TTL, go, {})


_STOCK4 = re.compile(r"^[1-9]\d{3}$")


@mcp.tool()
def get_contribution() -> dict:
    """盤中個股對大盤的漲跌貢獻點數。上市個股算對加權指數、上櫃個股算對櫃買指數，兩邊分開。
    算法：點數 ≈ 指數昨收 × (個股昨日市值 ÷ 該市場普通股總市值) × 個股漲跌%（市值＝已發行股數×昨收）。
    個股漲跌% 來自資金流記錄器（約 1 分鐘更新），指數用即時報價。
    回傳：date, updated, markets:{上市:{index, prev, change, est_sum, total_cap(億), rows}, 上櫃:{...}}，
    rows 每列 [代號, 名稱, 產業, 漲跌%, 貢獻點數, 權重%]，依點數由大到小。
    另附產業即時動向：events（[{m, t, k:產業/族群, g:名稱, type:strong/weak/focus/surge/disperse, pct, ...}]）、
    idx（t00、o00 盤中走勢 [[距 09:00 分鐘, 指數]]）、mamt（全市場累計成交金額 [[分鐘, 億]]）。"""
    flow, _ = _flow_data()
    if not flow or not flow.get("stocks"):
        return {"empty": True}
    # 四份資料同時抓（平常都在快取裡）；某一邊抓不到，只有那個市場沒有資料，另一邊照常
    jobs = [(f, a) for m in ("上市", "上櫃") for f, a in ((_shares_of, (m,)), (_prev_close_of, (m, flow.get("date"))))]
    with ThreadPoolExecutor(4) as ex:
        res = list(ex.map(lambda x: x[0](*x[1]), jobs))
    # 分母：該市場全部普通股的昨日市值（不只記錄器有看到的）
    caps, tot = {}, {"上市": 0.0, "上櫃": 0.0}
    for mkt, shares, prev in (("上市", res[0], res[1]), ("上櫃", res[2], res[3])):
        for c, n in shares.items():
            p = prev.get(c)
            if _STOCK4.match(c) and p:
                caps[c] = n * p
                tot[mkt] += n * p
    # 指數：即時報價（昨收、現價），抓不到就用記錄器的走勢最後一點
    idx = {}
    try:
        for m in _cached("mis:o00,t00", QUOTE_TTL, lambda: _fetch_mis(["t00", "o00"])):
            y = _num(m.get("y"))
            z = _num(m.get("z")) or _first_level(m.get("b")) or _first_level(m.get("a"))
            idx[m.get("c")] = (z, y)
    except Exception as e:  # noqa: BLE001
        print("貢獻點數：指數報價失敗", type(e).__name__, e, flush=True)
    fidx = flow.get("idx") or {}
    out = {}
    for mkt, key in (("上市", "t00"), ("上櫃", "o00")):
        z, y = idx.get(key, (None, None))
        if not z and fidx.get(key):
            z = fidx[key][-1][1]
        rows, est = [], 0.0
        T = tot[mkt]
        for s in flow["stocks"]:
            c, name, pct, smkt, ind = s[0], s[1], s[4], s[6], s[7] if len(s) > 7 else None
            if smkt != mkt or pct is None or c not in caps or not T:
                continue
            w = caps[c] / T
            pts = (y or 0) * w * pct / 100
            est += pts
            rows.append([c, name, ind, pct, round(pts, 3), round(w * 100, 4)])
        rows.sort(key=lambda r: -r[4])
        out[mkt] = {"index": z, "prev": y, "change": round(z - y, 2) if z and y else None,
                    "est_sum": round(est, 2), "total_cap": round(T / 1e8), "n": len(rows), "rows": rows}
    fi = flow.get("idx") or {}
    ev = flow.get("events") or {}
    return {"date": flow.get("date"), "updated": flow.get("updated"),
            "last_trade_min": flow.get("last_trade_min"), "markets": out,
            # 產業即時動向：事件清單、加權／櫃買盤中走勢、全市場累計成交金額（億）
            "events": ev.get("list") or [], "mamt": ev.get("mamt") or [],
            "idx": {"t00": fi.get("t00") or [], "o00": fi.get("o00") or []}}


# ---------- 期貨（期交所 MIS，台指期等） ----------
TAIFEX_MIS = "https://mis.taifex.com.tw/futures/api/getQuoteList"


def _taifex_quotes(cid, market_type):
    body = {"MarketType": market_type, "SymbolType": "F", "KindID": "1", "CID": cid,
            "ExpireMonth": "", "RowSize": "全部", "PageNo": "", "SortColumn": "", "AscDesc": "A"}
    r = _session.post(TAIFEX_MIS, json=body, timeout=10,
                      headers={"Content-Type": "application/json", "Referer": "https://mis.taifex.com.tw/futures/"})
    r.raise_for_status()
    d = r.json()
    return ((d.get("RtData") or {}).get("QuoteList")) or []


def _fut_row(q):
    g = lambda *k: next((q.get(x) for x in k if q.get(x) not in (None, "", "-")), None)
    price, ref = _num(g("CLastPrice")), _num(g("CRefPrice"))
    return {
        "symbol": g("SymbolID"), "name": g("DispCName", "DispEName"),
        "price": price, "ref": ref,
        "change": round(price - ref, 2) if price and ref else _num(g("CDiff")),
        "change_pct": round((price - ref) / ref, 5) if price and ref else None,
        "open": _num(g("COpenPrice")), "high": _num(g("CHighPrice")), "low": _num(g("CLowPrice")),
        "volume": _num(g("CTotalVolume")), "time": g("CTime"), "date": g("CDate"),
    }


@mcp.tool()
def get_futures(cid: str = "TXF", session: str = "auto") -> dict:
    """取得期貨即時報價（台指期用永豐金，其他用期交所 MIS，約數秒延遲）。cid：TXF 台指期、MXF 小台、TMF 微台等。
    session：day 日盤、night 夜盤、auto 依台灣時間自動判斷。
    回傳 near（成交量最大的近月合約）、contracts（各月份）、session。"""
    now = datetime.now(TW_TZ)
    hm = now.hour * 100 + now.minute
    if session == "auto":
        session = "day" if 830 <= hm <= 1350 else "night"
    mt = "0" if session == "day" else "1"

    # 台指期：有永豐就用永豐（12-01 起期交所對 Render 回 520）；日盤／夜盤依最後成交時間判斷
    if cid.upper() == "TXF" and _sj_ok():
        try:
            import sj_source
            near = _fut_row(_cached("fut:sj", QUOTE_TTL, sj_source.fut_quote))
        except Exception as e:  # noqa: BLE001
            return {"error": f"永豐台指期：{type(e).__name__}: {e}"}
        return {"session": "day" if near["symbol"].endswith("-F") else "night", "near": near,
                "contracts": [near], "source": "sinopac"}

    def go():
        rows = _taifex_quotes(cid, mt)
        if not rows and mt == "1":
            rows = _taifex_quotes(cid, "0")
        return rows
    try:
        rows = _cached(f"fut:{cid}:{mt}", QUOTE_TTL, go)
    except Exception as e:  # noqa: BLE001
        return {"error": f"{type(e).__name__}: {e}"}
    contracts = [_fut_row(q) for q in rows]
    # 日盤合約代號結尾是 -F，夜盤是 -M；排除價差合約（含 /）與現貨（-S）
    contracts = [c for c in contracts if c["symbol"] and c["symbol"][-2:] in ("-F", "-M") and "/" not in c["symbol"]
                 and c["price"]]
    if not contracts and session == "night":
        rows = _cached(f"fut:{cid}:0", QUOTE_TTL, lambda: _taifex_quotes(cid, "0"))
        contracts = [c for c in (_fut_row(q) for q in rows)
                     if c["symbol"] and c["symbol"][-2:] in ("-F", "-M") and "/" not in c["symbol"] and c["price"]]
        session = "day"
    near = max(contracts, key=lambda c: c["volume"] or 0) if contracts else None
    out = {"session": session, "near": near, "contracts": contracts[:6]}
    if not contracts:
        out["raw_sample"] = rows[:2]
    return out


# ---------- 加權指數盤中走勢（證交所每 5 秒指數統計） ----------
@mcp.tool()
def get_index_intraday(date: str = "") -> dict:
    """取得某交易日加權指數的盤中走勢（證交所「每 5 秒指數統計」，整理成每分鐘一點）。
    date：YYYYMMDD，不填為今天（台灣時間）。盤中約有數分鐘延遲，收盤後完整。
    回傳：date, t00:[[距 09:00 的分鐘數, 指數], ...]。"""
    d = date or datetime.now(TW_TZ).strftime("%Y%m%d")

    def go():
        r = _session.get("https://www.twse.com.tw/rwd/zh/TAIEX/MI_5MINS_INDEX",
                         params={"date": d, "response": "json"}, timeout=20)
        r.raise_for_status()
        return r.json()
    try:
        js = _cached("mi5:" + d, 60, go)
    except Exception as e:  # noqa: BLE001
        return {"date": d, "t00": [], "error": f"{type(e).__name__}: {e}"}
    fields = js.get("fields") or []
    col = next((i for i, f in enumerate(fields) if "加權" in str(f)), 1)
    pts = {}
    for row in js.get("data") or []:
        try:
            hh, mm, ss = (int(x) for x in str(row[0]).split(":"))
            v = _num(row[col])
        except (ValueError, IndexError):
            continue
        if v:
            m = hh * 60 + mm - 540
            pts[m] = v          # 同一分鐘取最後一筆
    return {"date": d, "t00": [[m, pts[m]] for m in sorted(pts)]}


# ---------- 台指期夜盤走勢（night_recorder.py 由 GitHub Actions 每分鐘更新） ----------
def _fetch_night():
    headers = {"Accept": "application/vnd.github.raw+json"}
    tok = GH_READ_TOKEN
    if tok:
        headers["Authorization"] = f"Bearer {tok}"
    r = _session.get(f"https://api.github.com/repos/{FLOW_REPO}/contents/night.json",
                     params={"ref": "night"}, headers=headers, timeout=20)
    if r.status_code == 404:
        return None
    r.raise_for_status()
    return r.json()


@mcp.tool()
def get_night_futures() -> dict:
    """台指期夜盤（15:00～隔天 05:00）的盤中走勢，由 Render 伺服器（14:58 自動啟動）每 30 秒記錄、每分鐘存檔。
    回傳：session（夜盤所屬交易日）、symbol、ref、updated、
    tx:[[距該交易日 09:00 的分鐘數, 價格], ...]（15:00＝360，午夜＝900，05:00＝1200）。"""
    try:
        data = _cached("night", FLOW_TTL, _fetch_night)
    except Exception as e:  # noqa: BLE001
        return {"empty": True, "error": f"{type(e).__name__}: {e}"}
    return data or {"empty": True}


# ---------- 美股（us_recorder.py 由 GitHub Actions 每分鐘更新；即時報價走 Finnhub） ----------
FINNHUB_KEY = os.environ.get("FINNHUB_API_KEY", "").strip()


def _fetch_us():
    headers = {"Accept": "application/vnd.github.raw+json"}
    tok = GH_READ_TOKEN
    if tok:
        headers["Authorization"] = f"Bearer {tok}"
    try:
        r = _session.get(f"https://api.github.com/repos/{FLOW_REPO}/contents/us.json",
                         params={"ref": "us"}, headers=headers, timeout=20)
        if r.status_code == 200:
            return r.json()
    except requests.RequestException:
        pass
    r = _session.get(f"https://raw.githubusercontent.com/{FLOW_REPO}/us/us.json", timeout=20)
    if r.status_code == 404:
        return None
    r.raise_for_status()
    return r.json()


@mcp.tool()
def get_us_war_room() -> dict:
    """美股戰情室資料（由 GitHub Actions 在美股交易日紐約時間 08:00–16:15 每分鐘記錄，只保留最近一個交易日）。
    回傳：date(紐約日期), updated(紐約時間), updated_ts(UNIX 秒), phase(pre 盤前/reg 盤中/post 盤後), tz_offset(紐約對 UTC 時差),
    quotes:{代號:{p 現價, pc 昨收, o, h, l}}（指數／類股／債券美元原油黃金 ETF、80 檔大型股、BTC），
    series:{代號:[[m, 價格]...]}（m＝距紐約 09:30 的分鐘數，盤前為負），
    sectors:[板塊名稱], flow:[{m, n:[各板塊累計主動買賣淨額，百萬美元]}], intensity:[最近一分鐘各板塊成交金額],
    stocks:{代號:{p, buy, sell, net, dv(成交金額), h, l}}（百萬美元，正規時段 tick rule 估算），
    mcap:{代號:市值(百萬美元)}, names:{代號:中文名}, sector_of:{代號:板塊},
    macro:{FRED 序列:{name, date, v, prev, hist}}（VIX、10Y、2Y、美元廣義指數、WTI、美元兌台幣，每日資料）。"""
    try:
        data = _cached("us", FLOW_TTL, _fetch_us)
    except Exception as e:  # noqa: BLE001
        return {"empty": True, "error": f"{type(e).__name__}: {e}"}
    return data or {"empty": True}


@mcp.tool()
def get_us_quotes(symbols: list[str]) -> list[dict]:
    """美股即時報價（Finnhub 官方 API，需在伺服器設定 FINNHUB_API_KEY），一次最多 15 檔，快取 15 秒。
    symbols：美股代號，例如 ["NVDA", "TSM", "SPY"]。
    回傳每檔一列：symbol, price, prev_close, change, change_pct, open, high, low, time(UNIX 秒)。"""
    if not FINNHUB_KEY:
        raise ValueError("伺服器還沒設定 FINNHUB_API_KEY（Render → Environment）")
    syms = []
    for s in symbols or []:
        s = str(s).strip().upper()
        if re.fullmatch(r"[A-Z][A-Z0-9.\-]{0,9}", s) and s not in syms:
            syms.append(s)
    if not syms:
        raise ValueError("請提供至少一個美股代號，例如 ['NVDA','TSM']")
    if len(syms) > 15:
        raise ValueError("一次最多 15 檔")
    rows = []
    for s in syms:
        def go(s=s):
            r = _session.get("https://finnhub.io/api/v1/quote", params={"symbol": s, "token": FINNHUB_KEY}, timeout=10)
            r.raise_for_status()
            return r.json()
        try:
            q = _cached("usq:" + s, QUOTE_TTL, go)
        except Exception as e:  # noqa: BLE001
            rows.append({"symbol": s, "error": f"{type(e).__name__}"})
            continue
        if not q or not q.get("c"):
            rows.append({"symbol": s, "error": "查無資料"})
            continue
        pc = q.get("pc")
        try:
            from zoneinfo import ZoneInfo
            et = ZoneInfo("America/New_York")
            if q.get("t") and datetime.fromtimestamp(q["t"], et).date() < datetime.now(et).date():
                pc = q["c"]       # 今天還沒開盤：Finnhub 仍是前一交易日資料，今天漲跌先算 0
        except Exception:  # noqa: BLE001
            pass
        rows.append({"symbol": s, "price": q["c"], "prev_close": pc,
                     "change": round(q["c"] - pc, 4) if pc else None, "change_pct": round(q["c"] / pc - 1, 5) if pc else None,
                     "open": q.get("o"), "high": q.get("h"), "low": q.get("l"), "time": q.get("t")})
    return rows


# ---------- K 線（加權、櫃買、台指期；日 K 與今日分 K） ----------
def _roc_to_iso(s):
    """115/10/27 或 2026/10/27 → 2026-10-27"""
    p = re.split(r"[/-]", str(s).strip())
    if len(p) != 3:
        return None
    y = int(p[0]);  y = y + 1911 if y < 1911 else y
    return f"{y:04d}-{int(p[1]):02d}-{int(p[2]):02d}"


def _months_back(n):
    now = datetime.now(TW_TZ)
    y, m = now.year, now.month
    out = []
    for _ in range(n):
        out.append((y, m))
        m -= 1
        if m == 0:
            y, m = y - 1, 12
    return out[::-1]


_KDEBUG = []


def _kdbg(msg):
    _KDEBUG.append(str(msg)[:200])


def _twse_json(path, date, ttl):
    def go():
        r = _session.get(f"https://www.twse.com.tw/rwd/zh/{path}", params={"date": date, "response": "json"}, timeout=20,
                         headers={"Referer": "https://www.twse.com.tw/zh/"})
        r.raise_for_status()
        js = r.json()
        n = len(js.get("data") or [])
        if not n:
            _kdbg(f"{path} {date}: stat={js.get('stat')} keys={list(js)[:6]}")
            raise ValueError("no data")       # 不快取空結果，下次再試
        return js
    try:
        return _cached(f"twse:{path}:{date}", ttl, go)
    except Exception as e:  # noqa: BLE001
        _kdbg(f"{path} {date}: {type(e).__name__} {e}")
        raise


def _taiex_daily(months):
    bars = {}
    for y, m in _months_back(months):
        d = f"{y:04d}{m:02d}01"
        cur = (y, m) == _months_back(1)[0]
        ttl = 600 if cur else 86400
        try:
            px = _twse_json("indicesReport/MI_5MINS_HIST", d, ttl)
            for row in px.get("data") or []:
                k = _roc_to_iso(row[0])
                if k:
                    bars[k] = [k, _num(row[1]), _num(row[2]), _num(row[3]), _num(row[4]), None]
        except Exception:  # noqa: BLE001
            pass
        try:
            vo = _twse_json("afterTrading/FMTQIK", d, ttl)
            f = vo.get("fields") or []
            ci = next((i for i, x in enumerate(f) if "成交金額" in str(x)), 2)
            for row in vo.get("data") or []:
                k = _roc_to_iso(row[0])
                if k in bars:
                    v = _num(row[ci])
                    bars[k][5] = round(v / 1e8, 2) if v else None      # 億元
        except Exception as e:  # noqa: BLE001
            _kdbg(f"taiex daily {d}: {e}")
    return [bars[k] for k in sorted(bars)]


def _taiex_minute(date):
    d = date or datetime.now(TW_TZ).strftime("%Y%m%d")
    px = _twse_json("TAIEX/MI_5MINS_INDEX", d, 60)
    f = px.get("fields") or []
    col = next((i for i, x in enumerate(f) if "加權" in str(x)), 1)
    bars = {}
    for row in px.get("data") or []:
        try:
            hh, mm, ss = (int(x) for x in str(row[0]).split(":"))
            v = _num(row[col])
        except (ValueError, IndexError):
            continue
        if not v:
            continue
        m = hh * 60 + mm - 540 + (1 if ss > 0 else 0)      # 09:00:05～09:01:00 → 第 1 分鐘
        b = bars.get(m)
        if not b:
            bars[m] = [m, v, v, v, v, 0.0]
        else:
            b[2] = max(b[2], v); b[3] = min(b[3], v); b[4] = v
    try:
        vo = _twse_json("afterTrading/MI_5MINS", d, 60)
        f = vo.get("fields") or []
        ci = next((i for i, x in enumerate(f) if "成交金額" in str(x)), len(f) - 1)
        last, prev_m = None, None
        for row in vo.get("data") or []:
            try:
                hh, mm, ss = (int(x) for x in str(row[0]).split(":"))
                cum = _num(row[ci])
            except (ValueError, IndexError):
                continue
            if cum is None:
                continue
            m = hh * 60 + mm - 540 + (1 if ss > 0 else 0)
            if last is not None and m in bars and cum >= last:
                bars[m][5] += (cum - last) / 1e8
            last = cum
        for b in bars.values():
            b[5] = round(b[5], 2)
    except Exception:  # noqa: BLE001
        pass
    return [bars[m] for m in sorted(bars)]


def _tpex_daily(months):
    bars = {}
    for y, m in _months_back(months):
        cur = (y, m) == _months_back(1)[0]
        ttl = 600 if cur else 86400
        def go(y=y, m=m):
            r = _session.get("https://www.tpex.org.tw/www/zh-tw/indexInfo/inxh",
                             params={"date": f"{y:04d}/{m:02d}/01", "response": "json"}, timeout=20)
            r.raise_for_status()
            return r.json()
        try:
            js = _cached(f"tpexinx:{y}{m}", ttl, go)
            if not (js.get("tables") or js.get("data")):
                _kdbg(f"tpex {y}{m}: keys={list(js)[:6]} stat={js.get('stat')}")
            tables = js.get("tables") or [js]
            for t in tables:
                f = t.get("fields") or []
                for row in t.get("data") or []:
                    k = _roc_to_iso(row[0])
                    if not k:
                        continue
                    get = lambda key, dflt: _num(row[next((i for i, x in enumerate(f) if key in str(x)), dflt)])
                    bars[k] = [k, get("開", 1), get("高", 2), get("低", 3), get("收", 4), None]
        except Exception:  # noqa: BLE001
            pass
    return [bars[k] for k in sorted(bars)]


def _tx_daily(months):
    end = datetime.now(TW_TZ)
    start = end - timedelta(days=31 * months)
    bars = {}
    cur = start
    while cur <= end:
        nxt = min(end, cur + timedelta(days=30))
        a, b = cur.strftime("%Y/%m/%d"), nxt.strftime("%Y/%m/%d")
        def go(a=a, b=b):
            r = _session.post("https://www.taifex.com.tw/cht/3/futDataDown",
                              data={"down_type": "1", "commodity_id": "TX", "queryStartDate": a, "queryEndDate": b},
                              timeout=30)
            r.raise_for_status()
            return r.content.decode("big5", errors="ignore")
        try:
            txt = _cached(f"txd:{a}:{b}", 600 if nxt >= end - timedelta(days=1) else 86400, go)
            rows = list(csv.reader(io.StringIO(txt)))
            head = [h.strip() for h in rows[0]] if rows else []
            ix = lambda key: next((i for i, h in enumerate(head) if key in h), None)
            i_d, i_m, i_o, i_h, i_l, i_c, i_v, i_s = (ix("交易日期"), ix("到期月份"), ix("開盤價"), ix("最高價"),
                                                         ix("最低價"), ix("收盤價"), ix("成交量"), ix("交易時段"))
            day = {}
            for r_ in rows[1:]:
                try:
                    if i_s is not None and "一般" not in r_[i_s]:
                        continue                        # 只取日盤
                    if "/" in r_[i_m]:
                        continue                        # 排除價差
                    k = _roc_to_iso(r_[i_d]); v = _num(r_[i_v]) or 0
                    o, h, l, c = (_num(r_[i]) for i in (i_o, i_h, i_l, i_c))
                except (IndexError, TypeError, ValueError):
                    continue
                if k and o and c and (k not in day or v > day[k][5]):
                    day[k] = [k, o, h, l, c, v]         # 每天取成交量最大的合約（近月）
            bars.update(day)
            if not day:
                _kdbg(f"tx {a}~{b}: rows={len(rows)} head={head[:8]}")
        except Exception as e:  # noqa: BLE001
            _kdbg(f"tx {a}~{b}: {type(e).__name__} {e}")
        cur = nxt + timedelta(days=1)
    return [bars[k] for k in sorted(bars)]


def _yahoo_bars(ysym, rng, interval):
    """Yahoo Finance 圖表資料（備援來源）：^TWII 加權、^TWOII 櫃買。"""
    def go():
        r = _session.get(f"https://query1.finance.yahoo.com/v8/finance/chart/{ysym}",
                         params={"range": rng, "interval": interval, "includePrePost": "false"},
                         headers={"User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 Chrome/124 Safari/537.36"},
                         timeout=20)
        r.raise_for_status()
        return r.json()
    js = _cached(f"yh:{ysym}:{rng}:{interval}", 60 if interval != "1d" else 900, go)
    res = ((js.get("chart") or {}).get("result") or [None])[0]
    if not res:
        _kdbg(f"yahoo {ysym}: {(js.get('chart') or {}).get('error')}")
        return []
    ts = res.get("timestamp") or []
    q = ((res.get("indicators") or {}).get("quote") or [{}])[0]
    out = []
    for i, t in enumerate(ts):
        o, h, l, c = (q.get(k, [None] * len(ts))[i] for k in ("open", "high", "low", "close"))
        v = (q.get("volume") or [None] * len(ts))[i]
        if not (o and h and l and c):
            continue
        dt = datetime.fromtimestamp(t, TW_TZ)
        key = dt.strftime("%Y-%m-%d") if interval == "1d" else dt.hour * 60 + dt.minute - 540 + 1
        out.append([key, round(o, 2), round(h, 2), round(l, 2), round(c, 2), None])   # Yahoo 指數量不可靠，不放
    return out


def _sj_bars(key, start, step, use_amount, budget=25):
    """永豐金 1 分 K → 日 K（step=0）或 N 分 K。按月分段查、分段快取（過去的月份快取 1 天，當月 60 秒）。
    回傳 [[日期 或 'YYYY-MM-DD HH:MM', 開, 高, 低, 收, 量]]；量：指數用成交金額（億），台指期用口數。"""
    import sj_source
    today = datetime.now(TW_TZ).date()
    d = start.replace(day=1)
    ranges = []
    while d <= today:
        nxt = (d.replace(day=28) + timedelta(days=4)).replace(day=1)
        ranges.append((max(d, start), min(nxt - timedelta(days=1), today)))
        d = nxt

    def month(a, b):
        def go():
            agg = {}
            rows = sj_source.kbars(key, a.isoformat(), b.isoformat())
            # 時間標的是該分鐘的「開始」還是「結束」：開盤那一分鐘（09:00，台指期 08:45／15:00）有出現就是「開始」
            opens = {(9, 0)} if key != "TX" else {(8, 45), (15, 0)}
            shift = 0 if any((r[0].hour, r[0].minute) in opens for r in rows) else 1
            for dt, o, h, l, c, v, amt in rows:
                if not (o and h and l and c):
                    continue
                if step:
                    m = dt.hour * 60 + dt.minute - shift
                    m0 = (m - 540) // step * step + 540        # 以 09:00 為基準切段
                    k = f"{dt:%Y-%m-%d} {m0 // 60 % 24:02d}:{m0 % 60:02d}"
                else:
                    k = f"{dt:%Y-%m-%d}"
                q = (amt / 1e8 if amt else None) if use_amount else (v or 0)
                bar = agg.get(k)
                if bar is None:
                    agg[k] = [k, o, h, l, c, q]
                else:
                    bar[2] = max(bar[2], h); bar[3] = min(bar[3], l); bar[4] = c
                    if q is not None:
                        bar[5] = (bar[5] or 0) + q
            for bar in agg.values():
                bar[1:5] = [round(x, 2) for x in bar[1:5]]
                if bar[5] is not None:
                    bar[5] = round(bar[5], 2)
            return [agg[k] for k in sorted(agg)]
        return _cached(f"sjk:{key}:{step}:{a}:{b}", 60 if b >= today else 7 * 86400, go)

    def cached(a, b):
        hit = _cache.get(f"sjk:{key}:{step}:{a}:{b}")
        return hit and time.time() - hit[0] < (60 if b >= today else 7 * 86400)

    # 從最近的月份往回抓；第一次要抓很多個月時，最多花 budget 秒，剩下的交給背景慢慢補（下次打開就完整）
    parts, t0, left = {}, time.time(), []
    for a, b in reversed(ranges):
        if cached(a, b) or time.time() - t0 < budget:
            try:
                parts[a] = month(a, b)
            except Exception as e:  # noqa: BLE001
                _kdbg(f"sj {key} {a}: {type(e).__name__} {e}")
        else:
            left.append((a, b))
    if left:
        tag = f"{key}:{step}"
        with _SJ_FILL_LOCK:
            busy = tag in _SJ_FILLING
            _SJ_FILLING.add(tag)
        if not busy:
            def fill():
                try:
                    for a, b in left:
                        try:
                            month(a, b)
                        except Exception as e:  # noqa: BLE001
                            print("背景補 K 線失敗", tag, a, type(e).__name__, e, flush=True)
                finally:
                    with _SJ_FILL_LOCK:
                        _SJ_FILLING.discard(tag)
            threading.Thread(target=fill, name=f"kfill-{tag}", daemon=True).start()
        _kdbg(f"還有 {len(left)} 個月在背景補")
    return [bar for a, _ in ranges if a in parts for bar in parts[a]]


_SJ_FILL_LOCK = threading.Lock()
_SJ_FILLING = set()


# ---------- 指數日 K 永久保存（GitHub kline 分支）：永豐查一個月 1 分 K 要將近 1 分鐘，抓過的就存起來 ----------
_KSTORE = {}            # key -> {"bars": {日期: bar}, "from": 最早已查日, "thru": 最晚已查日, "sha": ...}
_KSTORE_LOCK = threading.Lock()
_KBRANCH = "kline"


def _gh_h():
    tok = os.environ.get("GH_WRITE_TOKEN", "")
    h = {"Accept": "application/vnd.github+json"}
    if tok:
        h["Authorization"] = f"Bearer {tok}"
    return h


def _kstore_load(key):
    with _KSTORE_LOCK:
        if key in _KSTORE:
            return _KSTORE[key]
        st = {"bars": {}, "from": None, "thru": None, "sha": None}
        try:
            r = _session.get(f"https://api.github.com/repos/{FLOW_REPO}/contents/{key}_day.json",
                             params={"ref": _KBRANCH}, headers=_gh_h(), timeout=20)
            if r.status_code == 200:
                import base64
                js = r.json()
                data = json.loads(base64.b64decode(js["content"]).decode("utf-8"))
                st.update(bars={b[0]: b for b in data.get("bars", [])}, sha=js.get("sha"),
                          **{"from": data.get("from"), "thru": data.get("thru")})
        except Exception as e:  # noqa: BLE001
            print("讀取 kline 失敗", key, type(e).__name__, e, flush=True)
        _KSTORE[key] = st
        return st


def _kstore_save(key):
    if not os.environ.get("GH_WRITE_TOKEN"):
        return
    import base64
    st = _KSTORE[key]
    body = {"message": f"指數日K {key} {st['from']}~{st['thru']}", "branch": _KBRANCH,
            "content": base64.b64encode(json.dumps(
                {"from": st["from"], "thru": st["thru"], "bars": [st["bars"][k] for k in sorted(st["bars"])]},
                ensure_ascii=False, separators=(",", ":")).encode("utf-8")).decode()}
    url = f"https://api.github.com/repos/{FLOW_REPO}/contents/{key}_day.json"
    for _ in range(2):
        if st["sha"]:
            body["sha"] = st["sha"]
        try:
            r = _session.put(url, json=body, headers=_gh_h(), timeout=30)
        except requests.RequestException as e:
            print("存 kline 失敗", type(e).__name__, flush=True); return
        if r.status_code in (200, 201):
            st["sha"] = r.json().get("content", {}).get("sha"); return
        if r.status_code == 404 and "Branch" in r.text:
            try:   # 第一次：從 main 開一個 kline 分支
                main = _session.get(f"https://api.github.com/repos/{FLOW_REPO}/git/ref/heads/main", headers=_gh_h(), timeout=20).json()
                _session.post(f"https://api.github.com/repos/{FLOW_REPO}/git/refs", headers=_gh_h(), timeout=20,
                              json={"ref": f"refs/heads/{_KBRANCH}", "sha": main["object"]["sha"]})
            except Exception as e:  # noqa: BLE001
                print("建立 kline 分支失敗", type(e).__name__, e, flush=True); return
            continue
        if r.status_code in (409, 422):   # sha 不對：重新讀一次
            try:
                g = _session.get(url, params={"ref": _KBRANCH}, headers=_gh_h(), timeout=20)
                st["sha"] = g.json().get("sha") if g.status_code == 200 else None
            except Exception:  # noqa: BLE001
                st["sha"] = None
            continue
        print("存 kline 失敗", r.status_code, r.text[:150], flush=True); return


def _sj_daily(key, months):
    """指數日 K（含每日成交金額）：已存的直接用；缺的日子在背景向永豐補（新的先補，再往回補舊的），補完存回 GitHub。
    今天那根每分鐘重抓。回傳 (bars, partial)。"""
    st = _kstore_load(key)
    today = datetime.now(TW_TZ).date()
    yday = today - timedelta(days=1)
    want_from = (datetime.now(TW_TZ) - timedelta(days=31 * months)).date()
    iso = lambda d: d.isoformat()   # noqa: E731

    def todo():
        """還要補的區間（新的在前），每段最多一個月。"""
        out = []
        f = date_from(st["from"]); t = date_from(st["thru"])
        if t is None:                       # 什麼都沒有：從昨天往回補
            hi, lo_new = yday, None
        else:
            hi, lo_new = yday, t + timedelta(days=1)
        if lo_new is not None and lo_new <= hi:
            out.append((lo_new, hi))         # 上次之後到昨天
        old_hi = (f - timedelta(days=1)) if f else yday
        while old_hi >= want_from:
            lo = max(want_from, old_hi.replace(day=1))
            out.append((lo, old_hi))
            old_hi = lo - timedelta(days=1)
        return out

    def fetch(a, b):
        bars = _sj_bars_range(key, a, b)
        with _KSTORE_LOCK:
            for x in bars:
                st["bars"][x[0]] = x
            st["from"] = iso(min(a, date_from(st["from"]) or a))
            st["thru"] = iso(max(b, date_from(st["thru"]) or b))

    jobs = todo()
    tag = f"{key}:0"
    if jobs:
        with _SJ_FILL_LOCK:
            busy = tag in _SJ_FILLING
            _SJ_FILLING.add(tag)
        if not busy:
            def fill():
                try:
                    n = 0
                    for a, b in todo():
                        try:
                            fetch(a, b); n += 1
                        except Exception as e:  # noqa: BLE001
                            print("補日K失敗", key, a, b, type(e).__name__, e, flush=True)
                            break
                        if n % 3 == 0:
                            _kstore_save(key)
                    _kstore_save(key)
                finally:
                    with _SJ_FILL_LOCK:
                        _SJ_FILLING.discard(tag)
            threading.Thread(target=fill, name=f"kfill-{tag}", daemon=True).start()
    # 今天（盤中每分鐘更新）
    out = dict(st["bars"])
    try:
        for x in _cached(f"sjtoday:{key}:{today}", 60, lambda: _sj_bars_range(key, today, today)):
            out[x[0]] = x
    except Exception as e:  # noqa: BLE001
        _kdbg(f"sj today {key}: {type(e).__name__} {e}")
    bars = [out[k] for k in sorted(out) if k >= iso(want_from)]
    return bars, tag in _SJ_FILLING


def date_from(s):
    try:
        return datetime.strptime(s, "%Y-%m-%d").date() if s else None
    except ValueError:
        return None


def _sj_bars_range(key, a, b):
    """永豐 1 分 K（a～b 日）→ 日 K [[日期, 開, 高, 低, 收, 成交金額(億)]]。"""
    import sj_source
    agg = {}
    for dt, o, h, l, c, v, amt in sj_source.kbars(key, a.isoformat(), b.isoformat()):
        if not (o and h and l and c):
            continue
        k = f"{dt:%Y-%m-%d}"
        q = amt / 1e8 if amt else None
        bar = agg.get(k)
        if bar is None:
            agg[k] = [k, o, h, l, c, q]
        else:
            bar[2] = max(bar[2], h); bar[3] = min(bar[3], l); bar[4] = c
            if q is not None:
                bar[5] = (bar[5] or 0) + q
    for bar in agg.values():
        bar[1:5] = [round(x, 2) for x in bar[1:5]]
        if bar[5] is not None:
            bar[5] = round(bar[5], 2)
    return [agg[k] for k in sorted(agg)]


def _sj_ok():
    try:
        import sj_source
        return sj_source.ENABLED
    except Exception:  # noqa: BLE001
        return False


@mcp.tool()
def get_kline(symbol: str = "TAIEX", period: str = "day", months: int = 6, date: str = "", days: int = 30) -> dict:
    """K 線資料。symbol：TAIEX（加權）、TPEX（櫃買）、TX（台指期近月日盤）。
    period：day 日 K（months 個月，最多 24）；minute 今日 1 分 K（目前只有 TAIEX，含每分鐘成交金額）；
    30m 近 days 天（最多 90）的 30 分 K（永豐金資料）。
    回傳 bars：[[日期或距 09:00 的分鐘數或 'YYYY-MM-DD HH:MM', 開, 高, 低, 收, 量]]；量的單位：指數為成交金額（億元），TX 為口數。"""
    sym = symbol.upper()
    months = max(1, min(int(months or 6), 24))
    _KDEBUG.clear()
    key = {"TAIEX": "t00", "TPEX": "o00", "TX": "TX"}.get(sym)
    try:
        if period in ("30m", "60m"):
            if not (key and _sj_ok()):
                return {"symbol": sym, "period": period, "bars": [], "error": "30 分 K 需要永豐金 API"}
            start = datetime.now(TW_TZ).date() - timedelta(days=max(3, min(int(days or 30), 90)))
            b = _sj_bars(key, start, int(period[:-1]), sym != "TX")
            return {"symbol": sym, "period": period, "unit": "口" if sym == "TX" else "億元", "source": "sinopac", "bars": b,
                    "partial": f"{key}:{int(period[:-1])}" in _SJ_FILLING}
        # 加權、櫃買日 K：用永豐金 1 分 K 合成（含每日成交金額）；證交所／Yahoo 擋伺服器時才退回
        if period == "day" and sym in ("TAIEX", "TPEX") and _sj_ok():
            try:
                b, partial = _sj_daily(key, months)
                if len(b) >= 5 or partial:
                    return {"symbol": sym, "period": "day", "unit": "億元", "source": "sinopac", "bars": b,
                            "partial": partial}
            except Exception as e:  # noqa: BLE001
                _kdbg(f"sj {sym} day: {type(e).__name__} {e}")
        if period == "minute":
            if sym not in ("TAIEX", "TPEX"):
                return {"symbol": sym, "period": period, "bars": [], "error": "分 K 只支援 TAIEX、TPEX，台指期請用雲端記錄的走勢"}
            b = []
            if sym == "TAIEX":
                try:
                    b = _taiex_minute(date)
                except Exception as e:  # noqa: BLE001
                    _kdbg(f"twse minute: {e}")
            if not b:
                b = _yahoo_bars("^TWII" if sym == "TAIEX" else "^TWOII", "1d", "1m")
                return {"symbol": sym, "period": period, "unit": None, "source": "yahoo", "bars": b, "debug": _KDEBUG[:8]}
            return {"symbol": sym, "period": period, "unit": "億元", "bars": b, "debug": _KDEBUG[:8]}
        if sym == "TAIEX":
            b = _taiex_daily(months)
            if len(b) < 5:      # 證交所擋或沒資料 → 改用 Yahoo
                b = _yahoo_bars("^TWII", f"{max(1, (months + 11) // 12)}y" if months > 12 else f"{months}mo", "1d")
                return {"symbol": sym, "period": "day", "unit": None, "source": "yahoo", "bars": b, "debug": _KDEBUG[:8]}
            return {"symbol": sym, "period": "day", "unit": "億元", "bars": b, "debug": _KDEBUG[:8]}
        if sym == "TPEX":
            b = _tpex_daily(months)
            if len(b) < 5:
                b = _yahoo_bars("^TWOII", f"{max(1, (months + 11) // 12)}y" if months > 12 else f"{months}mo", "1d")
                return {"symbol": sym, "period": "day", "unit": None, "source": "yahoo", "bars": b, "debug": _KDEBUG[:8]}
            return {"symbol": sym, "period": "day", "unit": None, "bars": b, "debug": _KDEBUG[:8]}
        if sym == "TX":
            b = _tx_daily(months)
            return {"symbol": sym, "period": "day", "unit": "口", "bars": b, "debug": _KDEBUG[:8]}
        return {"symbol": sym, "bars": [], "error": "symbol 只能是 TAIEX、TPEX、TX"}
    except Exception as e:  # noqa: BLE001
        return {"symbol": sym, "period": period, "bars": [], "error": f"{type(e).__name__}: {e}"}


@mcp.tool()
def peek_source(source: str, code: str = "") -> dict:
    """檢查用：看某個資料來源的原始欄位。
    source 可填：tpex_close、tpex_pe、tpex_esb、twse_rev、tpex_rev、twse_is、tpex_is、
    twse_bs、tpex_bs、twse_eps、tpex_eps、tpex_inst、twse_inst。code 可指定代號，不填就回第一筆。"""
    try:
        if source == "twse_inst":
            data = _twse_t86()
        elif source in PEEK:
            data = _fetch_json(*PEEK[source])
        else:
            return {"error": "未知的 source"}
    except Exception as e:  # noqa: BLE001
        return {"error": f"{type(e).__name__}: {e}"}
    if not isinstance(data, list):
        return {"error": "回傳不是列表", "raw": str(data)[:500]}
    row = next((d for d in data if not code or _code(d) == code), data[0] if data else None)
    return {"rows": len(data), "sample": row}


# ---------- 盤中資金流記錄器（在 Render 上自己跑，不再依賴 GitHub 排程） ----------
import threading

_rec = {"thread": None, "day": None, "status": "idle", "started": None}


def _rec_run():
    import importlib
    try:
        os.environ.setdefault("FLOW_WRITER", "render")
        import flow_recorder as fr
        fr = importlib.reload(fr)          # 每天重新載入，清掉前一天的狀態
        # 記錄器的訊息也留最近 40 行，start_recorder 會一起回傳（不用進 Render 看 Logs 也能查原因）
        _rec["log"] = []
        _orig_log = fr.log

        def _log(*a):
            _orig_log(*a)
            _rec["log"] = (_rec["log"] + [datetime.now(TW_TZ).strftime("%H:%M:%S ") + " ".join(str(x) for x in a)])[-40:]
        fr.log = _log
        _rec["log"].append(f"FULL_UNIVERSE={os.environ.get('FULL_UNIVERSE', '(未設定，預設 1)')}")
        _rec["status"] = "recording"
        fr.main()
        _rec["status"] = "done"
    except BaseException as e:  # noqa: BLE001
        _rec["status"] = f"error: {type(e).__name__}: {e}"


def _rec_should_run(now):
    hm = now.hour * 100 + now.minute
    return now.weekday() < 5 and 857 <= hm < 1345   # 8:57 才啟動：太早啟動證交所資料源容易擋或逾時；記錄器自己記到 13:46（台指期日盤 13:45 收盤）


def _rec_start(force=False):
    now = datetime.now(TW_TZ)
    day = now.strftime("%Y-%m-%d")
    t = _rec["thread"]
    if t and t.is_alive():
        return "already_running"
    if not os.environ.get("GH_WRITE_TOKEN"):
        return "no_token"
    if not force and not _rec_should_run(now):
        return "outside_hours"
    if _rec["day"] == day and _rec["status"] == "done" and not force:
        return "done_today"
    _rec.update(day=day, started=now.strftime("%H:%M:%S"), status="starting")
    _rec["thread"] = threading.Thread(target=_rec_run, name="flow-recorder", daemon=True)
    _rec["thread"].start()
    return "started"


# ---------- 台指期夜盤記錄器（同樣在 Render 上自己跑；GitHub 排程常延遲幾十分鐘，會漏掉 15:00 開盤那段） ----------
_night = {"thread": None, "session": None, "status": "idle", "started": None}


def _night_session(now):
    """夜盤屬於開盤那天：中午以後算今天，凌晨算前一天。"""
    return (now if now.hour >= 12 else now - timedelta(days=1)).strftime("%Y-%m-%d")


def _night_should_run(now):
    hm, wd = now.hour * 100 + now.minute, now.weekday()
    return (wd < 5 and hm >= 1458) or (1 <= wd <= 5 and hm <= 504)   # 週一～五 14:58 起，到隔天 05:04


def _night_run():
    import importlib
    try:
        import night_recorder as nr
        nr = importlib.reload(nr)
        _night["status"] = "recording"
        nr.main()
        _night["status"] = "done"
    except BaseException as e:  # noqa: BLE001
        _night["status"] = f"error: {type(e).__name__}: {e}"


def _night_start():
    now = datetime.now(TW_TZ)
    sess = _night_session(now)
    t = _night["thread"]
    if t and t.is_alive():
        return "already_running"
    if not os.environ.get("GH_WRITE_TOKEN"):
        return "no_token"
    if not _night_should_run(now):
        return "outside_hours"
    if _night["session"] == sess and _night["status"] == "done":
        return "done"
    _night.update(session=sess, started=now.strftime("%H:%M:%S"), status="starting")
    _night["thread"] = threading.Thread(target=_night_run, name="night-recorder", daemon=True)
    _night["thread"].start()
    return "started"


def _scheduler():
    """每分鐘檢查一次：交易日 08:57～13:46（資金流＋台指期日盤）、14:58～隔天 05:04（夜盤）之間沒在記錄就啟動；
    記錄中每 5 分鐘戳自己一下，避免 Render 休眠。"""
    self_url = os.environ.get("RENDER_EXTERNAL_URL", "").rstrip("/")
    n = 0
    while True:
        try:
            now = datetime.now(TW_TZ)
            day, night = _rec_should_run(now), _night_should_run(now)
            if day:
                _rec_start()
            if night:
                _night_start()
            # 日盤收工（13:46）到夜盤開始（14:58）、開盤前（08:40～08:57）也要保持清醒：
            # 12-02 下午在空檔睡著，14:58 夜盤沒啟動，一直到 16:48 有人連進來才開始記
            hm = now.hour * 100 + now.minute
            bridge = now.weekday() < 5 and (1330 <= hm < 1458 or 840 <= hm < 857)
            if day or night or bridge:
                n += 1
                if self_url and n % 5 == 0:
                    try:
                        _session.get(self_url + "/mcp", timeout=20)
                    except requests.RequestException:
                        pass
        except Exception:  # noqa: BLE001
            pass
        time.sleep(60)


def _sj_usage():
    """永豐流量明細：各用途用了多少（沒啟用永豐時回傳 None）。"""
    try:
        import sj_source
        return sj_source.usage_stats() if sj_source.ENABLED else None
    except Exception as e:  # noqa: BLE001
        return {"error": f"{type(e).__name__}: {e}"}


@mcp.tool()
def start_recorder(force: bool = False) -> dict:
    """喚醒伺服器並啟動「盤中資金流記錄器」（交易日 08:57～13:46 有效；force=true 可在其他時間手動啟動）。
    回傳：result（started / already_running / outside_hours / done_today / no_token）、status、day、started。"""
    r = _rec_start(force=force)
    return {"result": r, "status": _rec["status"], "day": _rec["day"], "started": _rec["started"],
            "log": _rec.get("log", [])[-20:], "usage": _sj_usage(),
            "night": {k: _night[k] for k in ("session", "status", "started")}}


# 網頁 APP 用的資料出口（web_api.py）：載入失敗也不影響連接器和記錄器
try:
    import web_api
    web_api.register(mcp, globals())
except Exception as _e:  # noqa: BLE001
    print("網頁資料出口沒有啟用：", type(_e).__name__, _e, flush=True)


threading.Thread(target=_scheduler, name="rec-scheduler", daemon=True).start()


if __name__ == "__main__":
    mcp.run(transport="streamable-http")
