#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
盘口实时异动看板 —— 本地数据服务（高可用版）
启动: python server.py [--port 8765]
数据源策略：
  主源   东方财富 push2 / push2his / push2ex（多域名自动轮换 + 失败切换）
  备源1  腾讯行情（qt.gtimg.cn / proxy.finance.qq.com / web.ifzq.gtimg.cn）
  备源2  财联社涨跌停池（x-quote.cls.cn）
  兜底   各模块最近一次成功结果的本地缓存（页面标注缓存时间）
调试: 设置环境变量 DASH_FORCE_FALLBACK=1 可强制跳过主源，验证降级链路。
"""
import copy
import json
import os
import sys
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone
import http.client
from http.server import ThreadingHTTPServer, BaseHTTPRequestHandler
from urllib.parse import urlparse, parse_qs, urlsplit, urlencode

CST = timezone(timedelta(hours=8))  # 统一按北京时间判断交易时段（云端容器多为 UTC）


def _now():
    return datetime.now(CST)


BASE_DIR = os.path.dirname(os.path.abspath(__file__))
UA = ("Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
      "(KHTML, like Gecko) Chrome/126.0 Safari/537.36")
BASE_HEADERS = {"User-Agent": UA, "Accept": "*/*", "Accept-Language": "zh-CN,zh;q=0.9"}
FORCE_FALLBACK = os.environ.get("DASH_FORCE_FALLBACK") == "1"

EM_HOSTS = {
    "push2": ["https://push2.eastmoney.com", "https://82.push2.eastmoney.com",
              "https://1.push2.eastmoney.com", "https://push2delay.eastmoney.com"],
    "his": ["https://push2his.eastmoney.com"],
    "ex": ["https://push2ex.eastmoney.com"],
}
ALL_A_FS = "m:0+t:6,m:0+t:80,m:1+t:2,m:1+t:23,m:0+t:81+s:2048"
ZTB_UT = "7eea3edcaed734bea9cbfc24409ed989"
EM_MIN_GAP = 0.40
STALE_TTL = 1800  # 单模块缓存最长可用 30 分钟

# --------------------------------------------------------------------------
# 基础 HTTP（线程本地连接池 + 手动重试）
# --------------------------------------------------------------------------
class _Resp:
    """极简响应对象（仅实现本项目用到的成员），零第三方依赖"""
    __slots__ = ("status_code", "content", "encoding")

    def __init__(self, status, content, encoding=None):
        self.status_code = status
        self.content = content
        self.encoding = encoding or "utf-8"

    @property
    def text(self):
        try:
            return self.content.decode(self.encoding, errors="replace")
        except LookupError:
            return self.content.decode("utf-8", errors="replace")

    def json(self):
        return json.loads(self.text)

    def raise_for_status(self):
        if self.status_code >= 400:
            raise RuntimeError(f"HTTP {self.status_code}")


class _Session:
    """线程内的 keep-alive 连接池（只用标准库 http.client）"""

    def __init__(self):
        self.headers = dict(BASE_HEADERS)
        self._pool = {}

    def get(self, url, params=None, headers=None, timeout=(2.2, 3.6)):
        t_conn, t_read = timeout if isinstance(timeout, tuple) else (timeout, timeout)
        parts = urlsplit(url)
        scheme = (parts.scheme or "http").lower()
        host = parts.hostname or ""
        port = parts.port or (443 if scheme == "https" else 80)
        path = parts.path or "/"
        query = parts.query
        if params:
            extra = urlencode(params, doseq=True)
            query = (query + "&" + extra) if query else extra
        if query:
            path += "?" + query
        req_headers = dict(self.headers)
        if headers:
            req_headers.update({k: v for k, v in headers.items() if v is not None})
        req_headers["Connection"] = "keep-alive"
        key = (scheme, host, port)
        last = None
        for _ in range(2):
            conn = self._pool.get(key)
            if conn is None:
                cls = http.client.HTTPSConnection if scheme == "https" else http.client.HTTPConnection
                conn = cls(host, port, timeout=t_conn)
                self._pool[key] = conn
            try:
                if conn.sock is None:
                    conn.timeout = t_conn
                    conn.connect()
                conn.sock.settimeout(t_read)
                conn.request("GET", path, headers=req_headers)
                r = conn.getresponse()
                body = r.read()
                enc = r.headers.get_content_charset()
                status = r.status
                if r.will_close:
                    self._drop(key)
                return _Resp(status, body, enc)
            except Exception as e:  # noqa
                last = e
                self._drop(key)
        raise last if last is not None else RuntimeError("request failed")

    def _drop(self, key):
        conn = self._pool.pop(key, None)
        if conn is not None:
            try:
                conn.close()
            except Exception:  # noqa
                pass


_tls = threading.local()


def _session():
    s = getattr(_tls, "session", None)
    if s is None:
        s = _Session()
        _tls.session = s
    return s


def http_json(url, params=None, timeout=(2.2, 3.6), referer=None, retries=0, backoff=0.25):
    last = None
    for i in range(retries + 1):
        try:
            headers = {"Referer": referer} if referer else None
            r = _session().get(url, params=params, timeout=timeout, headers=headers)
            r.raise_for_status()
            return r.json()
        except Exception as e:  # noqa
            last = e
            if i < retries:
                time.sleep(backoff * (i + 1))
    raise RuntimeError(f"{type(last).__name__}: {str(last)[:90]}")


# --------------------------------------------------------------------------
# 东财：域名轮换 + 空响应识别
# --------------------------------------------------------------------------
_em_pace_lock = threading.Lock()
_em_last_start = [0.0]
_em_rr = {"push2": 0, "his": 0, "ex": 0}
# 简易熔断：同一接口连续失败 3 次后 45 秒内直接走备源，避免反复撞墙拖慢页面
_breaker = {}
_breaker_lock = threading.Lock()
BREAKER_FAILS = 3
BREAKER_SECONDS = 45


def _breaker_open(fam):
    now = time.time()
    with _breaker_lock:
        b = _breaker.get(fam)
        return bool(b and b["open_until"] > now)


def _breaker_record(fam, ok):
    now = time.time()
    with _breaker_lock:
        b = _breaker.setdefault(fam, {"fails": 0, "open_until": 0.0})
        if ok:
            b["fails"] = 0
            b["open_until"] = 0.0
        else:
            b["fails"] += 1
            if b["fails"] >= BREAKER_FAILS:
                b["open_until"] = now + BREAKER_SECONDS
                b["fails"] = 0


def _em_pace():
    with _em_pace_lock:
        wait = EM_MIN_GAP - (time.time() - _em_last_start[0])
        if wait > 0:
            time.sleep(wait)
        _em_last_start[0] = time.time()


def _em_call(kind, path, params, validator=None, timeout=(1.8, 3.0), max_hosts=2):
    if FORCE_FALLBACK:
        raise RuntimeError("forced fallback (DASH_FORCE_FALLBACK=1)")
    fam = kind + path
    if _breaker_open(fam):
        raise RuntimeError("主源熔断中，跳过本次请求")
    hosts = EM_HOSTS[kind]
    with _em_pace_lock:
        start = _em_rr[kind]
        _em_rr[kind] = (start + 1) % len(hosts)
    last = None
    for j in range(min(max_hosts, len(hosts))):
        host = hosts[(start + j) % len(hosts)]
        try:
            _em_pace()
            d = http_json(host + path, params=params, timeout=timeout,
                          referer="https://quote.eastmoney.com/", retries=0)
            if validator is not None and not validator(d):
                raise RuntimeError("接口返回空数据（可能被限流）")
            _breaker_record(fam, True)
            return d
        except Exception as e:  # noqa
            last = e
    _breaker_record(fam, False)
    raise RuntimeError(str(last)[:120] if last is not None else "主源无可用域名")


def _diff_rows(d):
    diff = ((d or {}).get("data") or {}).get("diff")
    if isinstance(diff, dict):
        diff = list(diff.values())
    return diff or []


def _v_diff(d):
    return len(_diff_rows(d)) > 0


def _v_klines(d):
    return len((((d or {}).get("data") or {}).get("klines")) or []) >= 2


def _v_pool(d):
    return isinstance((d or {}).get("data"), dict)


def _num(v):
    if v is None or v == "-" or v == "":
        return None
    try:
        return float(v)
    except (TypeError, ValueError):
        return None


# ==========================================================================
# 一、指数行情
# ==========================================================================
IDX_SECIDS = "1.000001,0.399001,0.399006"


def indices_em():
    p = {"secids": IDX_SECIDS, "fltt": 2, "invt": 2,
         "fields": "f2,f3,f4,f6,f12,f14,f104,f105,f106"}
    d = _em_call("push2", "/api/qt/ulist.np/get", p, _v_diff)
    diff = _diff_rows(d)
    by = {str(x.get("f12")): x for x in diff}
    sh, sz, cyb = by.get("000001"), by.get("399001"), by.get("399006")
    if not sh or not sz:
        raise RuntimeError("东财指数行情不完整")

    def pack(x):
        return {"code": x["f12"], "name": x["f14"], "price": _num(x.get("f2")),
                "pct": _num(x.get("f3")), "change": _num(x.get("f4")),
                "amount": _num(x.get("f6")) or 0.0}

    up = int(_num(sh.get("f104")) or 0) + int(_num(sz.get("f104")) or 0)
    down = int(_num(sh.get("f105")) or 0) + int(_num(sz.get("f105")) or 0)
    flat = int(_num(sh.get("f106")) or 0) + int(_num(sz.get("f106")) or 0)
    return {
        "list": [pack(sh), pack(sz), pack(cyb)],
        "sh_amount": _num(sh.get("f6")) or 0.0,
        "sz_amount": _num(sz.get("f6")) or 0.0,
        "breadth": {"up": up, "down": down, "flat": flat},
    }


def indices_tencent():
    """腾讯实时行情备源：只给指数价与成交额，涨跌家数另行由全市场快照补"""
    r = _session().get("https://qt.gtimg.cn/q=sh000001,sz399001,sz399006",
                       headers={"Referer": "https://gu.qq.com/"}, timeout=(2.5, 4.0))
    r.raise_for_status()
    r.encoding = "gbk"
    want = {"sh000001": ("000001", "上证指数"), "sz399001": ("399001", "深证成指"),
            "sz399006": ("399006", "创业板指")}
    out = {}
    for seg in r.text.split(";"):
        seg = seg.strip()
        if not seg or "=" not in seg or "~" not in seg:
            continue
        key = seg.split("=")[0].replace("v_", "").strip()
        if key not in want:
            continue
        f = seg.split('"')[1].split("~")
        if len(f) < 38:
            continue
        code, name = want[key]
        price, chg, pct = _num(f[3]), _num(f[31]), _num(f[32])
        amt_wan = _num(f[37]) or 0.0
        out[code] = {"code": code, "name": name, "price": price, "pct": pct,
                     "change": chg, "amount": amt_wan * 1e4}
    if "000001" not in out or "399001" not in out:
        raise RuntimeError("腾讯指数行情不完整")
    lst = [out["000001"], out["399001"], out.get("399006", {"code": "399006", "name": "创业板指"})]
    return {"list": lst, "sh_amount": out["000001"]["amount"],
            "sz_amount": out["399001"]["amount"], "breadth": None}


# ==========================================================================
# 二、上一交易日成交额（日K）
# ==========================================================================
def _daily_from_rows(sh_rows, sz_rows, now):
    today = now.strftime("%Y-%m-%d")
    last_date = sh_rows[-1]["date"]
    t = now.time()
    pre_open_today = (now.weekday() < 5 and last_date < today
                      and t.hour * 60 + t.minute >= 9 * 60 + 15)
    if last_date == today:
        trade_date = today
        y_sh, y_sz, y_date = sh_rows[-2]["amount"], sz_rows[-2]["amount"], sh_rows[-2]["date"]
    elif pre_open_today:
        trade_date = today
        y_sh, y_sz, y_date = sh_rows[-1]["amount"], sz_rows[-1]["amount"], sh_rows[-1]["date"]
    else:
        trade_date = last_date
        y_sh, y_sz, y_date = sh_rows[-2]["amount"], sz_rows[-2]["amount"], sh_rows[-2]["date"]
    return {"trade_date": trade_date, "yday_date": y_date, "yday_sh": y_sh,
            "yday_sz": y_sz, "yday_total": y_sh + y_sz}


def _kline_em(secid):
    p = {"secid": secid, "klt": 101, "fqt": 1, "lmt": 6, "end": "20500101",
         "fields1": "f1,f2,f3", "fields2": "f51,f52,f53,f54,f55,f56,f57"}
    d = _em_call("his", "/api/qt/stock/kline/get", p, _v_klines, max_hosts=2)
    kl = ((d.get("data") or {}).get("klines")) or []
    out = []
    for line in kl:
        parts = line.split(",")
        if len(parts) >= 7:
            out.append({"date": parts[0], "amount": _num(parts[6]) or 0.0})
    if len(out) < 2:
        raise RuntimeError("东财日K数据不足")
    return out


def _kline_tx(sec):
    d = http_json("https://web.ifzq.gtimg.cn/appstock/app/newfqkline/get",
                  params={"param": f"{sec},day,,,6,qfq"},
                  referer="https://gu.qq.com/", timeout=(2.5, 4.5), retries=1)
    k = ((d.get("data") or {}).get(sec)) or {}
    arr = k.get("qfqday") or k.get("day") or []
    out = []
    for row in arr:
        if len(row) >= 9:
            out.append({"date": row[0], "amount": (_num(row[8]) or 0.0) * 1e4})
    if len(out) < 2:
        raise RuntimeError("腾讯日K数据不足")
    return out


def daily_em():
    return _daily_from_rows(_kline_em("1.000001"), _kline_em("0.399001"), _now())


def daily_tencent():
    return _daily_from_rows(_kline_tx("sh000001"), _kline_tx("sz399001"), _now())


# ==========================================================================
# 三、涨跌停 / 炸板池
# ==========================================================================
def pools_em(trade_date):
    ymd = trade_date.replace("-", "")

    def pool(ep, sort, size):
        p = {"ut": ZTB_UT, "dpt": "wz.ztzt", "Pageindex": 0, "pagesize": size,
             "sort": sort, "date": ymd}
        d = _em_call("ex", f"/{ep}", p, _v_pool, max_hosts=1)
        return d.get("data") or {}

    zt = pool("getTopicZTPool", "fbt:asc", 300)
    zb = pool("getTopicZBPool", "fbt:asc", 1)
    dt = pool("getTopicDTPool", "fund:asc", 1)
    pl = zt.get("pool") or []
    zt_c, zb_c, dt_c = int(zt.get("tc") or 0), int(zb.get("tc") or 0), int(dt.get("tc") or 0)
    ladder = {}
    for x in pl:
        k = int(_num(x.get("lbc")) or 1)
        ladder[k] = ladder.get(k, 0) + 1
    leaders = sorted([{"name": x.get("n") or "", "code": x.get("c") or "",
                       "days": int(_num(x.get("lbc")) or 1), "industry": x.get("hybk") or ""} for x in pl],
                     key=lambda r: -r["days"])[:5]
    return {"zt": zt_c, "zb": zb_c, "dt": dt_c, "max_streak": max(ladder) if ladder else 0,
            "broken_ratio": round(zb_c / (zt_c + zb_c) * 100, 1) if (zt_c + zb_c) else 0.0,
            "ladder": {str(k): v for k, v in sorted(ladder.items())}, "leaders": leaders}


def _cls_pool(kind):
    m = {"up": "up_pool", "broken": "up_open_pool", "down": "down_pool"}
    p = {"app": "CailianpressWeb", "os": "web", "sv": "8.7.9", "type": m[kind],
         "way": "last_px", "rever": 1}
    d = http_json("https://x-quote.cls.cn/quote/index/up_down_analysis", params=p,
                  referer="https://www.cls.cn/", timeout=(2.5, 4.5), retries=1)
    if not isinstance(d, dict) or d.get("code") != 200:
        raise RuntimeError(f"财联社涨停池返回错误: {str(d)[:80]}")
    arr = d.get("data") or []
    cnt = int(_num(arr[0].get("num_stocks"))) if (arr and _num(arr[0].get("num_stocks")) is not None) else len(arr)
    return arr, cnt


def pools_cls(trade_date):
    up, up_c = _cls_pool("up")
    zb, zb_c = _cls_pool("broken")
    dn, dt_c = _cls_pool("down")
    ladder = {}
    for x in up:
        k = int(_num(x.get("limit_up_days")) or 1)
        ladder[k] = ladder.get(k, 0) + 1
    leaders = sorted([{"name": x.get("secu_name") or "", "code": str(x.get("secu_code") or "")[-6:],
                       "days": int(_num(x.get("limit_up_days")) or 1), "industry": ""} for x in up],
                     key=lambda r: -r["days"])[:5]
    return {"zt": up_c, "zb": zb_c, "dt": dt_c, "max_streak": max(ladder) if ladder else 0,
            "broken_ratio": round(zb_c / (up_c + zb_c) * 100, 1) if (up_c + zb_c) else 0.0,
            "ladder": {str(k): v for k, v in sorted(ladder.items())}, "leaders": leaders}


# ==========================================================================
# 四、个股主力资金榜
# ==========================================================================
_FLOW_FIELDS = "f12,f14,f2,f3,f62,f184,f66,f72,f100"


def _stock_flow_em(desc, limit=12):
    p = {"pn": 1, "pz": limit, "po": 1 if desc else 0, "np": 1, "fltt": 2, "invt": 2,
         "fid": "f62", "fs": ALL_A_FS, "fields": _FLOW_FIELDS}
    d = _em_call("push2", "/api/qt/clist/get", p, _v_diff)
    rows = []
    for x in _diff_rows(d):
        rows.append({"code": str(x.get("f12") or ""), "name": x.get("f14") or "",
                     "price": _num(x.get("f2")), "pct": _num(x.get("f3")),
                     "main_net": _num(x.get("f62")) or 0.0, "main_pct": _num(x.get("f184")),
                     "super_net": _num(x.get("f66")) or 0.0, "large_net": _num(x.get("f72")) or 0.0,
                     "industry": x.get("f100") or ""})
    return rows


def flow_em():
    inflow = _stock_flow_em(True, 12)
    outflow = _stock_flow_em(False, 12)
    if not inflow or not outflow:
        raise RuntimeError("东财个股资金榜为空")
    return {"inflow": inflow, "outflow": outflow}


# ---- 腾讯全市场快照（供资金榜与涨跌家数兜底，缓存 20 秒） ----
_snap_lock = threading.Lock()
_snap_cache = {"ts": 0.0, "rows": None}


def _tx_snapshot_fetch():
    base = "https://proxy.finance.qq.com/cgi/cgi-bin/rank/hs/getBoardRankList"
    ref = "https://stockapp.finance.qq.com/"
    p0 = {"_appver": "11.17.0", "board_code": "aStock", "sort_type": "turnover", "direct": "down"}
    d0 = http_json(base, {**p0, "offset": 0, "count": 200}, timeout=(3, 6), referer=ref, retries=1)
    data = d0.get("data") or {}
    total = int(_num(data.get("total")) or 0)
    recs = {x["code"]: x for x in (data.get("rank_list") or []) if x.get("code")}
    if total > 200:
        offsets = list(range(160, total, 160))

        def page(off):
            d = http_json(base, {**p0, "offset": off, "count": 200}, timeout=(3, 6),
                          referer=ref, retries=1)
            return ((d.get("data") or {}).get("rank_list")) or []

        with ThreadPoolExecutor(max_workers=6) as ex:
            for batch in ex.map(page, offsets):
                for x in batch:
                    if x.get("code"):
                        recs[x["code"]] = x
    if total and len(recs) < int(total * 0.93):
        raise RuntimeError(f"腾讯全市场快照不完整 {len(recs)}/{total}")
    rows = []
    for sym, x in recs.items():
        amt_wan = _num(x.get("turnover"))
        net_wan = _num(x.get("zljlr"))
        pct = _num(x.get("zdf"))
        rows.append({
            "symbol": sym, "code": sym[-6:], "name": str(x.get("name") or "").strip(),
            "price": _num(x.get("zxj")), "pct": pct, "amount": (amt_wan or 0.0) * 1e4,
            "main_net": (net_wan or 0.0) * 1e4,
            "main_pct": round(net_wan / amt_wan * 100, 2) if (amt_wan and net_wan is not None) else None,
            "suspended": x.get("state") == "S",
        })
    if not rows:
        raise RuntimeError("腾讯全市场快照为空")
    return rows


def tencent_snapshot(force=False):
    with _snap_lock:
        if not force and _snap_cache["rows"] and (time.time() - _snap_cache["ts"] < 20):
            return _snap_cache["rows"]
    rows = _tx_snapshot_fetch()
    with _snap_lock:
        _snap_cache.update(ts=time.time(), rows=rows)
    return rows


def flow_tencent():
    rows = tencent_snapshot()

    def pack(r):
        return {"code": r["code"], "name": r["name"], "price": r["price"], "pct": r["pct"],
                "main_net": r["main_net"], "main_pct": r["main_pct"],
                "super_net": 0.0, "large_net": 0.0, "industry": ""}

    inflow = sorted(rows, key=lambda r: -r["main_net"])[:12]
    outflow = sorted(rows, key=lambda r: r["main_net"])[:12]
    return {"inflow": [pack(r) for r in inflow], "outflow": [pack(r) for r in outflow]}


def breadth_tencent():
    rows = tencent_snapshot()
    up = sum(1 for r in rows if (r["pct"] or 0) > 0)
    down = sum(1 for r in rows if (r["pct"] or 0) < 0)
    flat = len(rows) - up - down
    return {"up": up, "down": down, "flat": flat}


# ==========================================================================
# 五、板块涨跌与资金榜
# ==========================================================================
BOARD_FS = {"industry": "m:90+t:2", "concept": "m:90+t:3"}
_BOARD_FIELDS = "f12,f14,f3,f62,f184,f104,f105,f128,f136"


def _boards_em(board_type, sort_col, desc, limit=8):
    p = {"pn": 1, "pz": limit, "po": 1 if desc else 0, "np": 1, "fltt": 2, "invt": 2,
         "fid": sort_col, "fs": BOARD_FS[board_type], "fields": _BOARD_FIELDS}
    d = _em_call("push2", "/api/qt/clist/get", p, _v_diff)
    rows = []
    for x in _diff_rows(d):
        rows.append({"code": str(x.get("f12") or ""), "name": x.get("f14") or "",
                     "pct": _num(x.get("f3")), "main_net": _num(x.get("f62")) or 0.0,
                     "main_pct": _num(x.get("f184")),
                     "up": int(_num(x.get("f104")) or 0), "down": int(_num(x.get("f105")) or 0),
                     "leader": x.get("f128") or "", "leader_pct": _num(x.get("f136"))})
    return rows


def boards_em(board_type):
    res = {
        "gainers": _boards_em(board_type, "f3", True, 8),
        "losers": _boards_em(board_type, "f3", False, 8),
        "inflow": _boards_em(board_type, "f62", True, 8),
        "outflow": _boards_em(board_type, "f62", False, 8),
    }
    if not res["gainers"] or not res["losers"]:
        raise RuntimeError("东财板块榜为空")
    return res


def boards_tencent(board_type):
    """腾讯板块榜备源：行业为申万一级(31个全覆盖)；概念取涨跌幅前/后 100 个再排序"""
    bt = "hy" if board_type == "industry" else "gn"
    url = "https://proxy.finance.qq.com/cgi/cgi-bin/rank/pt/getRank"
    ref = "https://stockapp.finance.qq.com/"
    recs = {}
    for direct in ("down", "up"):
        d = http_json(url, {"board_type": bt, "sort_type": "priceRatio", "direct": direct,
                            "offset": 0, "count": 100}, timeout=(3, 5), referer=ref, retries=1)
        if d.get("code") != 0:
            raise RuntimeError(f"腾讯板块榜返回错误: {str(d)[:60]}")
        for rec in ((d.get("data") or {}).get("rank_list") or []):
            if rec.get("code"):
                recs[rec["code"]] = rec
    rows = []
    for rec in recs.values():
        amt_wan = _num(rec.get("turnover"))
        net_wan = _num(rec.get("zljlr"))
        up = down = 0
        zgb = str(rec.get("zgb") or "")
        if "/" in zgb:
            a, b = zgb.split("/", 1)
            up = int(_num(a) or 0)
            total = int(_num(b) or 0)
            down = max(0, total - up)
        leader = rec.get("lzg") or {}
        rows.append({
            "code": rec.get("code") or "", "name": rec.get("name") or "",
            "pct": _num(rec.get("zdf")), "main_net": (net_wan or 0.0) * 1e4,
            "main_pct": round(net_wan / amt_wan * 100, 2) if (amt_wan and net_wan is not None) else None,
            "up": up, "down": down, "leader": leader.get("name") or "",
            "leader_pct": _num(leader.get("zdf")),
        })
    if len(rows) < 8:
        raise RuntimeError("腾讯板块榜数据不足")
    return {
        "gainers": sorted(rows, key=lambda r: -(r["pct"] if r["pct"] is not None else -999))[:8],
        "losers": sorted(rows, key=lambda r: (r["pct"] if r["pct"] is not None else 999))[:8],
        "inflow": sorted(rows, key=lambda r: -r["main_net"])[:8],
        "outflow": sorted(rows, key=lambda r: r["main_net"])[:8],
    }


# ==========================================================================
# 六、宽基 ETF（东财列表，失败走缓存）
# ==========================================================================
ETF_FS = "b:MK0021,b:MK0022,b:MK0023,b:MK0024"
_ETF_FIELDS = "f12,f14,f2,f3,f6,f8,f10,f62,f184"

# 宽基指数关键词（匹配“ETF”之前的指数简称部分，非官方分类）
_BROAD_INCLUDE = [
    "上证50", "上证180", "上证380", "上证580", "上证综指", "上证指数", "上证中盘",
    "深证50", "深证100", "深证成指", "深300", "深100", "深成", "中小100",
    "沪深300", "中证500", "中证800", "中证1000", "中证2000", "中证A50", "中证A100",
    "中证A500", "A50", "A100", "A500", "国证2000",
    "科创50", "科创100", "科创200", "科创综指", "双创50", "科创创业",
    "创业板", "北证50",
]
_BROAD_EXCLUDE = [
    "增强", "指增", "成长", "价值", "红利", "低波", "质量", "ESG", "等权", "多因子",
    "基本面", "动量", "股息", "现金流", "自由", "均衡", "优选", "精选", "严选",
    "积极", "稳健", "回报", "安全", "防御", "AH", "大盘", "龙头", "主题", "产业",
    "创业板300", "主动",
    "债", "货币", "短融", "信用", "利率", "国债", "政金", "地方", "公司", "可转",
    "REIT", "黄金", "豆粕", "有色", "能源", "化工", "商品", "稀土", "稀有", "铜",
    "铝", "钢", "煤", "石油", "油", "气", "电网", "储能", "风电", "氢能", "联接",
    "非银", "银行", "证券", "保险", "金融", "地产", "基建", "建材", "环保", "公用",
    "电力", "军工", "航空", "航天", "通信", "计算机", "软件", "算力", "科技", "传媒",
    "游戏", "动漫", "影视", "人工智能", "AI", "机器人", "智能", "芯片", "半导体",
    "电子", "电池", "光伏", "新能源", "汽车", "机械", "装备", "家电", "轻工", "纺服",
    "商贸", "旅游", "酒店", "教育", "材料", "医疗", "医药", "生物", "中药", "疫苗",
    "养老", "消费", "白酒", "食品", "饮料", "农业", "养殖", "信息", "5G", "TMT", "VR",
    "云计算", "大数据", "互联网", "卫星", "国防", "石化", "矿业", "资源", "低碳",
    "绿电", "集成电路", "制造", "可选", "电信", "工业",
    "港", "纳", "日经", "标普", "德国", "法国", "恒生", "中概", "海外", "全球",
    "亚太", "东南亚", "沙特", "美国",
]


def _etf_base(name):
    s = name or ""
    i = s.find("ETF")
    return s[:i] if i > 0 else s


def is_broad_etf(name):
    base = _etf_base(name)
    if not base:
        return False
    if any(x in base for x in _BROAD_EXCLUDE):
        return False
    return any(x in base for x in _BROAD_INCLUDE)


def _etf_list_em(sort_col, desc=True, limit=100):
    p = {"pn": 1, "pz": limit, "po": 1 if desc else 0, "np": 1, "fltt": 2, "invt": 2,
         "fid": sort_col, "fs": ETF_FS, "fields": _ETF_FIELDS}
    d = _em_call("push2", "/api/qt/clist/get", p, _v_diff)
    rows = []
    for x in _diff_rows(d):
        rows.append({"code": str(x.get("f12") or ""), "name": x.get("f14") or "",
                     "price": _num(x.get("f2")), "pct": _num(x.get("f3")),
                     "amount": _num(x.get("f6")) or 0.0, "turnover_rate": _num(x.get("f8")),
                     "volume_ratio": _num(x.get("f10")),
                     "main_net": _num(x.get("f62")) or 0.0, "main_pct": _num(x.get("f184"))})
    return rows


# 种子宽基 ETF（腾讯备源用，代码维度；主源成功后会把最新清单落盘扩充）
_ETF_SEED_SYMBOLS = [
    "sh510300", "sh510310", "sh510330", "sh510360", "sh510350", "sh510390", "sh510050",
    "sh510100", "sh510180", "sh510210", "sh510760", "sh530060", "sh510500", "sh512500",
    "sh510580", "sh515800", "sh515810", "sh512100", "sh563300", "sz159531", "sz159338",
    "sh563360", "sz159352", "sz159361", "sh512050", "sh563800", "sh560610", "sh512020",
    "sz159601", "sh563080", "sh588000", "sh588080", "sh588060", "sh588050", "sh588090",
    "sh589850", "sh588220", "sh588800", "sh588030", "sh588190", "sh588120", "sh588230",
    "sh589000", "sh589680", "sh588330", "sz159781", "sz159783", "sz159915", "sz159952",
    "sz159977", "sz159957", "sz159949", "sz159682", "sz159681", "sz159572", "sz159541",
    "sz159901", "sz159219", "sz159350", "sz159150", "sz159943", "sz159628", "sz159907",
    "sz159205", "sz159247", "sz159948", "sz159353", "sh515390", "sh515310", "sh515330",
    "sh515380", "sh515660", "sz159919", "sz159922", "sz159845", "sz159633", "sz159629",
    "sh560010", "sh512510", "sh510510", "sz159982", "sz159968",
]
_ETF_UNIVERSE_FILE = os.path.join(BASE_DIR, "etf_universe.json")


def _etf_symbol(code):
    return ("sh" if str(code).startswith(("5", "6")) else "sz") + str(code)


def _load_etf_universe():
    syms = {}
    try:
        with open(_ETF_UNIVERSE_FILE, "r", encoding="utf-8") as f:
            for x in json.load(f):
                if x.get("symbol"):
                    syms[x["symbol"]] = x
    except Exception:  # noqa
        pass
    for sym in _ETF_SEED_SYMBOLS:
        syms.setdefault(sym, {"symbol": sym})
    return list(syms.values())


def _remember_etf_universe(rows):
    try:
        syms = {}
        for x in rows:
            sym = _etf_symbol(x["code"])
            syms[sym] = {"symbol": sym, "code": x["code"], "name": x["name"],
                         "amount": x.get("amount") or 0}
        if os.path.exists(_ETF_UNIVERSE_FILE):
            try:
                with open(_ETF_UNIVERSE_FILE, "r", encoding="utf-8") as f:
                    for x in json.load(f):
                        if x.get("symbol") and x["symbol"] not in syms:
                            syms[x["symbol"]] = x
            except Exception:  # noqa
                pass
        merged = sorted(syms.values(), key=lambda x: -(x.get("amount") or 0))[:240]
        tmp = _ETF_UNIVERSE_FILE + ".tmp"
        with open(tmp, "w", encoding="utf-8") as f:
            json.dump(merged, f, ensure_ascii=False)
        os.replace(tmp, _ETF_UNIVERSE_FILE)
    except Exception:  # noqa
        pass


ETF_SAMPLE_CODES = ("159915", "510310")  # 宽基观察样本：创业板ETF易方达、沪深300ETF易方达


def _is_num(v):
    return isinstance(v, (int, float)) and not isinstance(v, bool)


def _etf_quotes_tx(symbols):
    """腾讯批量行情：symbols 形如 ['sh510310','sz159915']"""
    rows = []
    for i in range(0, len(symbols), 50):
        chunk = symbols[i:i + 50]
        r = _session().get("https://qt.gtimg.cn/q=" + ",".join(chunk),
                           headers={"Referer": "https://gu.qq.com/"}, timeout=(2.5, 4.5))
        r.raise_for_status()
        r.encoding = "gbk"
        for seg in r.text.split(";"):
            seg = seg.strip()
            if "~" not in seg or "=" not in seg:
                continue
            key = seg.split("=")[0].replace("v_", "").strip()
            f = seg.split('"')[1].split("~")
            if len(f) < 50:
                continue
            rows.append({"code": key[-6:], "name": f[1], "price": _num(f[3]), "pct": _num(f[32]),
                         "amount": (_num(f[37]) or 0.0) * 1e4, "turnover_rate": _num(f[38]),
                         "volume_ratio": _num(f[49]), "main_net": None, "main_pct": None})
    return rows


def _etf_sample(rows):
    """按固定观察样本代码顺序取明细（159915、510310）"""
    by = {str(x["code"]): x for x in rows}
    out = []
    for code in ETF_SAMPLE_CODES:
        x = by.get(code)
        if not x:
            continue
        out.append({"code": x["code"], "name": x.get("name") or "", "price": x.get("price"),
                    "pct": x.get("pct"), "amount": x.get("amount") or 0.0,
                    "turnover_rate": x.get("turnover_rate"), "volume_ratio": x.get("volume_ratio"),
                    "main_net": x.get("main_net"), "main_pct": x.get("main_pct")})
    return out


def _etf_summary(detail, note):
    return {
        "sample_count": len(detail),
        "sample_codes": list(ETF_SAMPLE_CODES),
        "sample_note": note,
        "sample_detail": detail,
    }


def etf_em():
    amt = _etf_list_em("f6", True, 100)
    inflow = _etf_list_em("f62", True, 100)
    outflow = _etf_list_em("f62", False, 100)
    if not amt:
        raise RuntimeError("东财 ETF 列表为空")
    sample = [x for x in amt if is_broad_etf(x["name"])]
    sample.sort(key=lambda x: -x["amount"])
    pool = {}
    for x in inflow + outflow:
        if is_broad_etf(x["name"]):
            pool[x["code"]] = x
    flow = sorted(pool.values(), key=lambda x: -abs(x["main_net"]))[:10]

    allrows = {str(x["code"]): x for x in sample}
    for x in pool.values():
        allrows.setdefault(str(x["code"]), x)
    detail = _etf_sample(list(allrows.values()))
    missing = [c for c in ETF_SAMPLE_CODES if c not in {x["code"] for x in detail}]
    if missing:
        try:
            for x in _etf_quotes_tx([_etf_symbol(c) for c in missing]):
                allrows.setdefault(str(x["code"]), x)
        except Exception:  # noqa
            pass
        detail = _etf_sample(list(allrows.values()))
    if not detail:
        raise RuntimeError("东财 ETF 列表未包含观察样本")

    summary = _etf_summary(detail, "观察样本：159915 创业板ETF易方达 + 510310 沪深300ETF易方达")
    _remember_etf_universe(sample + list(pool.values()))
    return {"summary": summary, "turnover": sample[:10], "flow": flow, "note": ""}


_etf_flow_cache = {"ts": 0.0, "nets": {}}
_etf_flow_lock = threading.Lock()


def _tx_etf_net(sym):
    """腾讯 ETF 当日主力净额（元）；主力=单笔≥20万元或≥6万股，口径与东财不同"""
    try:
        d = http_json("https://proxy.finance.qq.com/cgi/cgi-bin/fundflow/hsfundtab",
                      params={"code": sym, "type": "todayFundFlow", "klineNeedDay": 1},
                      timeout=(2.2, 3.6), referer="https://gu.qq.com/", retries=0)
        today = ((d.get("data") or {}).get("todayFundFlow")) or {}
        if today.get("stockCode") and today.get("stockCode") != sym:
            return None
        return _num(today.get("mainNetIn"))
    except Exception:  # noqa
        return None


ETF_NET_TTL = 10.0


def _etf_nets_tx(syms):
    """批量取腾讯 ETF 主力净额：整批缓存 10 秒，缺的补拉，并发受锁串行避免重复请求"""
    want = list(dict.fromkeys(syms))
    with _etf_flow_lock:
        now = time.time()
        fresh = (now - _etf_flow_cache["ts"]) < ETF_NET_TTL
        cache = dict(_etf_flow_cache["nets"]) if fresh else {}
        need = [x for x in want if x not in cache]
        if need:
            with ThreadPoolExecutor(max_workers=24) as ex:
                vals = list(ex.map(_tx_etf_net, need))
            for sym, v in zip(need, vals):
                cache[sym] = v
            _etf_flow_cache.update(ts=now, nets=dict(cache))
    return {sym[-6:]: cache.get(sym) for sym in want}


def etf_tencent():
    """腾讯备源：行情（价/涨跌幅/成交额/换手/量比）+ 当日主力净额（腾讯口径）"""
    syms = [x["symbol"] for x in _load_etf_universe()]
    if not syms:
        raise RuntimeError("无可用 ETF 清单")
    rows = _etf_quotes_tx(syms)
    broad = [x for x in rows if is_broad_etf(x["name"]) and (x["amount"] or 0) > 0]
    if not broad:
        raise RuntimeError("腾讯 ETF 行情为空")
    broad.sort(key=lambda x: -x["amount"])

    # 全部有成交的宽基都取主力净额（与“全市场宽基合计”共用同一份缓存）
    nets = _etf_nets_tx([_etf_symbol(x["code"]) for x in broad])
    for x in broad:
        net = nets.get(x["code"])
        if net is not None:
            x["main_net"] = net
            x["main_pct"] = round(net / x["amount"] * 100, 2) if x["amount"] else None

    detail = _etf_sample(broad)
    if not detail:
        raise RuntimeError("腾讯备源缺少观察样本 ETF 行情")
    flow = sorted([x for x in broad if x["main_net"] is not None],
                  key=lambda x: -abs(x["main_net"]))[:10]
    summary = _etf_summary(detail, "观察样本：159915 创业板ETF易方达 + 510310 沪深300ETF易方达（腾讯备源）")
    note = "" if flow else "资金异动榜暂不可用（腾讯备源资金数据未返回），主源恢复后自动补全"
    return {"summary": summary, "turnover": broad[:10], "flow": flow, "note": note,
            "partial": flow == [], "caliber": "tencent"}


# --------------------------------------------------------------------------
# 全市场宽基 ETF 清单与合计（新浪 ETF 列表 + 腾讯批量行情/资金）
# --------------------------------------------------------------------------
_BROAD_UNIVERSE_FILE = os.path.join(BASE_DIR, "etf_broad_universe.json")
BROAD_UNIVERSE_TTL = 12 * 3600
_broad_lock = threading.Lock()


def _sina_etf_page(page):
    try:
        d = http_json("https://vip.stock.finance.sina.com.cn/quotes_service/api/json_v2.php/Market_Center.getHQNodeData",
                      params={"page": page, "num": 100, "sort": "symbol", "asc": 1,
                              "node": "etf_hq_fund", "symbol": "", "_s_r_a": "page"},
                      timeout=(3.0, 6.0), referer="https://finance.sina.com.cn/", retries=1)
        return d if isinstance(d, list) else []
    except Exception:  # noqa
        return []


def _broad_universe():
    """全市场宽基 ETF 清单（symbol/code/name），每日刷新一次并落盘；失败用旧清单或种子。"""
    now = time.time()
    with _broad_lock:
        cache = None
        try:
            with open(_BROAD_UNIVERSE_FILE, "r", encoding="utf-8") as f:
                cache = json.load(f)
        except Exception:  # noqa
            cache = None
        items = (cache or {}).get("items") or []
        if items and (now - (cache.get("ts") or 0) < BROAD_UNIVERSE_TTL):
            return items
        fresh = None
        try:
            with ThreadPoolExecutor(max_workers=5) as ex:
                pages = list(ex.map(_sina_etf_page, range(1, 19)))
            rows = [x for pg in pages for x in pg]
            broad = [{"symbol": str(x.get("symbol") or "").lower(),
                      "code": str(x.get("code") or ""),
                      "name": x.get("name") or ""}
                     for x in rows if str(x.get("symbol") or "") and is_broad_etf(x.get("name") or "")]
            if len(broad) >= 50:
                fresh = broad
                tmp = _BROAD_UNIVERSE_FILE + ".tmp"
                with open(tmp, "w", encoding="utf-8") as f:
                    json.dump({"ts": now, "items": broad}, f, ensure_ascii=False)
                os.replace(tmp, _BROAD_UNIVERSE_FILE)
        except Exception:  # noqa
            fresh = None
        if fresh:
            return fresh
        if items:
            return items
        return [{"symbol": x, "code": x[-6:], "name": ""} for x in _ETF_SEED_SYMBOLS]


def etf_all():
    """全市场宽基 ETF 合计：只数、成交额、主力净额（腾讯口径，覆盖只数）、净额/成交额、方向。"""
    uni = _broad_universe()
    syms = [x["symbol"] for x in uni]
    for c in ETF_SAMPLE_CODES:
        sym = _etf_symbol(c)
        if sym not in syms:
            syms.append(sym)
    quotes = _etf_quotes_tx(syms)
    if not quotes:
        raise RuntimeError("腾讯宽基行情为空")
    amounts = {str(x["code"]): (x.get("amount") or 0.0) for x in quotes}
    traded = [c for c, a in amounts.items() if a > 0]
    nets = _etf_nets_tx([_etf_symbol(c) for c in traded])
    covered = [c for c in traded if _is_num(nets.get(c))]
    net_sum = sum(nets[c] for c in covered)
    amt_cover = sum(amounts[c] for c in covered)
    return {
        "count": len(traded),
        "universe": len(quotes),
        "amount": sum(amounts[c] for c in traded),
        "net": net_sum if covered else None,
        "net_count": len(covered),
        "covered_amount": amt_cover,
        "ratio": (net_sum / amt_cover * 100.0) if amt_cover else None,
        "inflow": sum(1 for c in covered if nets[c] > 0),
        "outflow": sum(1 for c in covered if nets[c] < 0),
        "caliber": "tencent",
    }


# ==========================================================================
# 模块解析：主源 → 备源 → 缓存兜底
# ==========================================================================
_last_good = {}
_last_good_lock = threading.Lock()


def _ts_str(t=None):
    return datetime.fromtimestamp(t or time.time(), CST).strftime("%H:%M:%S")


def resolve(key, label, attempts, errors, warnings):
    """attempts: [(source_name, callable)]；依次尝试，全失败则用最近成功缓存。"""
    detail = []
    for i, (source, fn) in enumerate(attempts):
        try:
            data = fn()
            if data is None:
                raise RuntimeError("返回空")
            with _last_good_lock:
                _last_good[key] = {"data": copy.deepcopy(data), "ts": time.time()}
            if i > 0:
                warnings.append(f"{label}：主源异常，已切至{source}备源")
            return data, {"source": source, "stale": False}
        except Exception as e:  # noqa
            detail.append(f"{source}:{type(e).__name__}")
    with _last_good_lock:
        g = _last_good.get(key)
        if g:
            g = {"data": copy.deepcopy(g["data"]), "ts": g["ts"]}
    if g and (time.time() - g["ts"] <= STALE_TTL):
        age = int(time.time() - g["ts"])
        warnings.append(f"{label}：实时获取失败，沿用 {_ts_str(g['ts'])} 缓存（{age} 秒前）")
        return g["data"], {"source": "缓存", "stale": True, "since": _ts_str(g["ts"])}
    errors.append(f"{label}暂不可用")
    return None, None


# --------------------------------------------------------------------------
# 上日同刻成交额（腾讯五日分时，累计成交额）
# --------------------------------------------------------------------------
_tx_min_cache = {"ts": 0.0, "days": {}}
_tx_min_lock = threading.Lock()
MIN_SERIES_TTL = 30.0


def _tx_minute_days():
    """腾讯五日分时 -> {code: {YYYYMMDD: [(HHMM, 累计成交额元), ...]}}"""
    with _tx_min_lock:
        if _tx_min_cache["days"] and (time.time() - _tx_min_cache["ts"] < MIN_SERIES_TTL):
            return _tx_min_cache["days"]
    out = {}
    for code in ("sh000001", "sz399001"):
        series = {}
        try:
            d = http_json("https://web.ifzq.gtimg.cn/appstock/app/day/query", params={"code": code},
                          timeout=(2.0, 3.5), referer="https://gu.qq.com/", retries=1)
            days = (((d.get("data") or {}).get(code) or {}).get("data")) or []
            for x in days:
                rows = []
                for seg in (x.get("data") or []):
                    part = str(seg).split()
                    if len(part) < 4:
                        continue
                    try:
                        rows.append((part[0][:4], float(part[3])))
                    except ValueError:
                        continue
                if rows:
                    series[str(x.get("date"))] = rows
        except Exception:  # noqa
            series = {}
        out[code] = series
    with _tx_min_lock:
        _tx_min_cache.update(ts=time.time(), days=out)
    return out


def _same_clock_cutoff(now):
    """当前时刻的分时截点：未开盘 None；午休 1130；收盘后 1500。"""
    hm = now.hour * 100 + now.minute
    if hm < 930:
        return None
    if 1130 < hm < 1300:
        return "1130"
    if hm > 1500:
        return "1500"
    return "%02d%02d" % (now.hour, now.minute)


def yday_intraday(yday_date=None):
    """上日同刻两市累计成交额。yday_date: 'YYYY-MM-DD' 或 None（取清单中上一交易日）"""
    now = _now()
    cutoff = _same_clock_cutoff(now)
    if not cutoff:
        raise RuntimeError("未开盘，无可比时点")
    days = _tx_minute_days()
    key = (yday_date or "").replace("-", "")
    out = {"clock": cutoff[:2] + ":" + cutoff[2:], "date": yday_date}
    total = 0.0
    got = 0
    used_dates = set()
    for code in ("sh000001", "sz399001"):
        series = days.get(code) or {}
        if not series:
            continue
        if key and key in series:
            d = key
        else:
            # 清单按日期倒序：跳过最新交易日，取上一交易日
            dates = sorted(series.keys(), reverse=True)
            if len(dates) < 2:
                continue
            d = dates[1]
        val = None
        for hhmm, amt in series[d]:
            if hhmm <= cutoff:
                val = amt
            else:
                break
        if val is None:
            continue
        total += val
        got += 1
        used_dates.add(d)
    if got < 2:
        raise RuntimeError("上日分时数据不完整")
    if used_dates:
        d = sorted(used_dates)[-1]
        out["date"] = "%s-%s-%s" % (d[:4], d[4:6], d[6:8])
    out["amount"] = total
    return out


# ==========================================================================
# 市场热度（自定口径）
# ==========================================================================
def compute_heat(total, yday_total, breadth, pools, elapsed_frac, state):
    up, down = breadth["up"], breadth["down"]
    breadth_score = (up / (up + down) * 100.0) if (up + down) else 50.0
    zt, dt, zb = pools["zt"], pools["dt"], pools["zb"]
    denom = zt + dt
    raw_lim = (zt / denom * 100.0) if denom else 50.0
    penalty = 1.0 - min(pools["broken_ratio"], 100.0) / 100.0 * 0.5
    limit_score = raw_lim * penalty
    progress = (total / yday_total) if yday_total else 0.0
    if state == "pre":
        volume_score = 50.0
    elif state == "closed":
        volume_score = max(0.0, min(100.0, progress * 50.0))
    else:
        pace = progress / max(elapsed_frac, 0.03)
        volume_score = max(0.0, min(100.0, (pace - 0.5) / 1.0 * 100.0))
    streak_score = min(100.0, pools["max_streak"] / 7.0 * 100.0)
    score = (0.30 * breadth_score + 0.25 * limit_score +
             0.25 * volume_score + 0.20 * streak_score)
    score = round(max(0.0, min(100.0, score)), 1)
    if score >= 75:
        level, tone = "炙热", "hot"
    elif score >= 60:
        level, tone = "偏暖", "warm"
    elif score >= 45:
        level, tone = "中性", "neutral"
    elif score >= 30:
        level, tone = "偏冷", "cool"
    else:
        level, tone = "冰点", "cold"
    return {
        "score": score, "level": level, "tone": tone,
        "parts": [
            {"key": "breadth", "name": "涨跌比", "score": round(breadth_score, 1), "weight": 30,
             "detail": f"上涨 {up} / 下跌 {down}"},
            {"key": "limit", "name": "涨跌停", "score": round(limit_score, 1), "weight": 25,
             "detail": f"涨停 {zt} / 跌停 {dt} · 炸板率 {pools['broken_ratio']:.0f}%"},
            {"key": "volume", "name": "量能", "score": round(volume_score, 1), "weight": 25,
             "detail": (f"量能进度 {progress * 100:.1f}% · 时间进度 {elapsed_frac * 100:.1f}%"
                        if state in ("trading", "lunch") else f"量能进度 {progress * 100:.1f}%")},
            {"key": "streak", "name": "连板高度", "score": round(streak_score, 1), "weight": 20,
             "detail": f"最高 {pools['max_streak']} 连板"},
        ],
    }


def _session_state(now, trade_date):
    today = now.strftime("%Y-%m-%d")
    if trade_date != today or now.weekday() >= 5:
        return "已收盘", "closed", 1.0, 240
    m = now.hour * 60 + now.minute + now.second / 60.0
    if m < 9 * 60 + 30:
        return "未开盘", "pre", 0.0, 0
    if m <= 11 * 60 + 30:
        mins = max(0.0, m - (9 * 60 + 30))
        return "交易中", "trading", max(mins / 240.0, 0.0), mins
    if m < 13 * 60:
        return "午间休市", "lunch", 0.5, 120
    if m < 15 * 60:
        mins = 120 + (m - 13 * 60)
        return "交易中", "trading", mins / 240.0, mins
    return "已收盘", "closed", 1.0, 240


# ==========================================================================
# 快照组装
# ==========================================================================
def _build(board_type):
    now = _now()
    errors, warnings = [], []
    sources = {}

    daily, meta = resolve("daily", "昨日成交额", [("腾讯", daily_tencent), ("东方财富", daily_em)],
                          errors, warnings)
    sources["daily"] = meta
    trade_date = (daily or {}).get("trade_date") or now.strftime("%Y-%m-%d")
    state_text, state_key, elapsed_frac, elapsed_min = _session_state(now, trade_date)

    board_label = "行业" if board_type == "industry" else "概念"
    with ThreadPoolExecutor(max_workers=6) as ex:
        futs = {
            "idx": ex.submit(resolve, "indices", "指数行情",
                             [("东方财富", indices_em), ("腾讯", indices_tencent)], errors, warnings),
            "pools": ex.submit(resolve, "pools", "涨跌停数据",
                               [("东方财富", lambda: pools_em(trade_date)),
                                ("财联社", lambda: pools_cls(trade_date))], errors, warnings),
            "flow": ex.submit(resolve, "flow", "个股资金榜",
                              [("东方财富", flow_em), ("腾讯", flow_tencent)], errors, warnings),
            "etf": ex.submit(resolve, "etf", "宽基ETF",
                             [("东方财富", etf_em), ("腾讯", etf_tencent)], errors, warnings),
            "boards": ex.submit(resolve, f"boards_{board_type}", f"{board_label}板块榜",
                                [("东方财富", lambda: boards_em(board_type)),
                                 ("腾讯", lambda: boards_tencent(board_type))], errors, warnings),
            "etf_all": ex.submit(resolve, "etf_all", "全市场宽基合计",
                                 [("腾讯", etf_all)], errors, warnings),
        }
        if state_key != "pre":
            futs["yday_same"] = ex.submit(
                resolve, "yday_same", "上日同刻成交额",
                [("腾讯分时", lambda: yday_intraday((daily or {}).get("yday_date")))],
                errors, warnings)
        res = {k: f.result() for k, f in futs.items()}

    idx, m = res["idx"]
    sources["indices"] = m
    pools, m = res["pools"]
    sources["pools"] = m
    flow, m = res["flow"]
    sources["flow"] = m
    etf, m = res["etf"]
    sources["etf"] = m
    boards, m = res["boards"]
    sources["boards"] = m
    etf_all_v, m = res["etf_all"]
    sources["etf_all"] = m
    same, m = res.get("yday_same") or (None, None)
    if m:
        sources["yday_same"] = m

    # 涨跌家数：东财指数接口自带；腾讯指数备源没有，需要全市场快照或缓存补
    breadth = (idx or {}).get("breadth")
    if not breadth:
        b, mb = resolve("breadth", "涨跌家数", [("腾讯", breadth_tencent)], errors, warnings)
        sources["breadth"] = mb
        breadth = b or {"up": 0, "down": 0, "flat": 0}

    sh_amt = (idx or {}).get("sh_amount") or 0.0
    sz_amt = (idx or {}).get("sz_amount") or 0.0
    total = sh_amt + sz_amt
    yday_total = (daily or {}).get("yday_total") or 0.0
    diff = total - yday_total if (yday_total and total) else None
    diff_pct = (diff / yday_total * 100.0) if (diff is not None) else None
    progress = (total / yday_total * 100.0) if (yday_total and total) else None
    same_amt = (same or {}).get("amount")
    same_diff = (total - same_amt) if (same_amt and total) else None
    same_pct = (same_diff / same_amt * 100.0) if (same_diff is not None and same_amt) else None

    base_pools = {"zt": 0, "zb": 0, "dt": 0, "max_streak": 0, "broken_ratio": 0.0,
                  "ladder": {}, "leaders": []}
    pools_v = pools or base_pools

    out = {
        "ts": now.strftime("%Y-%m-%d %H:%M:%S"),
        "trade_date": trade_date,
        "session": state_key,
        "session_text": state_text,
        "board_type": board_type,
        "errors": errors,
        "warnings": warnings,
        "sources": sources,
        "indices": (idx or {}).get("list") or [],
        "breadth": breadth,
        "pools": pools_v,
        "turnover": {
            "sh": sh_amt, "sz": sz_amt, "total": total,
            "yday_total": yday_total, "yday_sh": (daily or {}).get("yday_sh") or 0.0,
            "yday_sz": (daily or {}).get("yday_sz") or 0.0,
            "yday_date": (daily or {}).get("yday_date"),
            "diff": diff, "diff_pct": diff_pct, "progress_pct": progress,
            "time_progress_pct": elapsed_frac * 100.0, "elapsed_min": round(elapsed_min, 1),
            "yday_same": same_amt, "yday_same_diff": same_diff, "yday_same_pct": same_pct,
            "yday_same_clock": (same or {}).get("clock"),
            "yday_same_date": (same or {}).get("date"),
        },
        "heat": compute_heat(total, yday_total, breadth, pools_v, elapsed_frac, state_key),
        "fund": flow or {"inflow": [], "outflow": []},
        "etf": dict(etf or {"summary": {}, "turnover": [], "flow": [], "note": "ETF 数据暂不可用"},
                    all=etf_all_v),
        "sectors": boards or {"board_type": board_type, "gainers": [], "losers": [],
                              "inflow": [], "outflow": []},
    }
    return out


# ---------------------------- 快照缓存（单飞 + 后台刷新） ----------------------------
_cache = {}
_cache_lock = threading.Lock()
_build_locks = {k: threading.Lock() for k in ("industry", "concept")}
CACHE_TTL = 3.0


def _build_and_store(board_type, force):
    lock = _build_locks[board_type]
    with lock:
        with _cache_lock:
            e = _cache.get(board_type)
            if e and not force and (time.time() - e["ts"] < CACHE_TTL):
                return e["data"]
        t0 = time.time()
        data = _build(board_type)
        data["build_ms"] = int((time.time() - t0) * 1000)
        with _cache_lock:
            _cache[board_type] = {"ts": time.time(), "data": data, "refreshing": False}
        return data


def _refresh_worker(board_type, gen):
    try:
        _build_and_store(board_type, force=False)
    except Exception:  # noqa
        with _cache_lock:
            e = _cache.get(board_type)
            if e and e.get("gen") == gen:
                e["refreshing"] = False


def get_snapshot(board_type, force=False):
    if board_type not in BOARD_FS:
        board_type = "industry"
    now = time.time()
    with _cache_lock:
        entry = _cache.get(board_type)
        if entry and not force:
            age = now - entry["ts"]
            if age < CACHE_TTL:
                data = dict(entry["data"])
                data["served"] = {"age": round(age, 1), "cached": True, "refreshing": False}
                return data
            # 过期但可用：立即返回旧数据，同时后台刷新（stale-while-revalidate）
            if not entry.get("refreshing"):
                entry["refreshing"] = True
                entry["gen"] = entry.get("gen", 0) + 1
                threading.Thread(target=_refresh_worker, args=(board_type, entry["gen"]),
                                 daemon=True).start()
            data = dict(entry["data"])
            data["served"] = {"age": round(age, 1), "cached": True, "refreshing": True}
            return data
    return _build_and_store(board_type, force)


# ==========================================================================
# 港股 / 环球市场（美股 · 贵金属 · 原油 · 外汇）
# ==========================================================================
EXT_TTL = 6.0
_ext_lock = threading.Lock()
_ext_cache = {}

HK_INDEXES = [("hkHSI", "恒生指数"), ("hkHSTECH", "恒生科技指数"), ("hkHSCEI", "国企指数")]
HK_WATCH = [
    ("hk00700", "腾讯控股"), ("hk09988", "阿里巴巴-W"), ("hk03690", "美团-W"), ("hk01810", "小米集团-W"),
    ("hk09618", "京东集团-SW"), ("hk09999", "网易"), ("hk09888", "百度集团-W"), ("hk00981", "中芯国际"),
    ("hk01211", "比亚迪股份"), ("hk00388", "香港交易所"), ("hk01299", "友邦保险"), ("hk00005", "汇丰控股"),
    ("hk00939", "建设银行"), ("hk01398", "工商银行"), ("hk00883", "中国海洋石油"), ("hk02318", "中国平安"),
    ("hk01024", "快手-W"), ("hk02899", "紫金矿业"), ("hk09961", "携程集团-S"), ("hk09868", "小鹏汽车-W"),
    ("hk02015", "理想汽车-W"), ("hk02382", "舜宇光学科技"), ("hk02020", "安踏体育"), ("hk00268", "金蝶国际"),
]
US_INDEXES = [("usDJI", "道琼斯"), ("usIXIC", "纳斯达克"), ("usINX", "标普500"), ("usHXC", "中国金龙指数")]
US_STOCKS = [
    ("usAAPL", "苹果"), ("usMSFT", "微软"), ("usNVDA", "英伟达"), ("usGOOG", "谷歌-C"),
    ("usAMZN", "亚马逊"), ("usMETA", "Meta"), ("usTSLA", "特斯拉"), ("usAVGO", "博通"),
    ("usAMD", "超威半导体"), ("usTSM", "台积电"), ("usNFLX", "奈飞"), ("usPLTR", "Palantir"),
    ("usBABA", "阿里巴巴"), ("usPDD", "拼多多"), ("usJD", "京东"), ("usBIDU", "百度"),
    ("usCOIN", "Coinbase"), ("usJPM", "摩根大通"), ("usMSTR", "Strategy"), ("usORCL", "甲骨文"),
]
COMMODITIES = [
    ("hf_GC", "纽约黄金", "metal"), ("hf_XAU", "伦敦金现货", "metal"),
    ("hf_SI", "纽约白银", "metal"), ("hf_XAG", "伦敦银现货", "metal"),
    ("hf_CL", "WTI原油", "energy"), ("hf_OIL", "布伦特原油", "energy"), ("hf_NG", "美国天然气", "energy"),
]
FOREX = [
    ("whUSDX", "美元指数", "USDX"), ("whUSDCNY", "美元/人民币(在岸)", "USDCNY"),
    ("whEURUSD", "欧元/美元", "EURUSD"), ("whUSDJPY", "美元/日元", "USDJPY"),
    ("whGBPUSD", "英镑/美元", "GBPUSD"), ("whAUDUSD", "澳元/美元", "AUDUSD"),
    ("whUSDHKD", "美元/港元", "USDHKD"), ("whUSDCAD", "美元/加元", "USDCAD"), ("whUSDCHF", "美元/瑞郎", "USDCHF"),
]


def _tx_text(symbols, referer="https://gu.qq.com/", chunk=50):
    """腾讯批量行情原始文本（GBK），返回 {symbol: 引号内文本}；单批失败不影响其余"""
    out = {}
    for i in range(0, len(symbols), chunk):
        part = symbols[i:i + chunk]
        try:
            r = _session().get("https://qt.gtimg.cn/q=" + ",".join(part),
                               timeout=(2.2, 3.6), headers={"Referer": referer})
            r.raise_for_status()
            r.encoding = "gbk"
            for seg in r.text.split(";"):
                seg = seg.strip()
                if "=" not in seg or '"' not in seg:
                    continue
                key = seg.split("=")[0].replace("v_", "").strip()
                out[key] = seg.split('"')[1]
        except Exception:  # noqa
            continue
    return out


def _hk_quotes():
    """腾讯港股：指数 + 核心个股（一次批量请求）"""
    syms = [x[0] for x in HK_INDEXES] + [x[0] for x in HK_WATCH]
    lines = _tx_text(syms)
    if not lines:
        raise RuntimeError("腾讯港股行情为空")
    idx, watch = [], []
    for sym, name in HK_INDEXES:
        raw = lines.get(sym)
        if not raw:
            continue
        f = raw.split("~")
        if len(f) < 38:
            continue
        amt = _num(f[36])
        idx.append({"code": f[2] or sym, "symbol": sym, "name": name, "price": _num(f[3]),
                    "prev": _num(f[4]), "chg": _num(f[31]), "pct": _num(f[32]),
                    "high": _num(f[33]), "low": _num(f[34]),
                    "amount": round(amt * 1e4, 2) if amt else None, "time": f[30]})
    for sym, name in HK_WATCH:
        raw = lines.get(sym)
        if not raw:
            continue
        f = raw.split("~")
        if len(f) < 38:
            continue
        watch.append({"code": f[2] or sym[2:], "symbol": sym, "name": f[1] or name,
                      "price": _num(f[3]), "prev": _num(f[4]), "chg": _num(f[31]), "pct": _num(f[32]),
                      "high": _num(f[33]), "low": _num(f[34]), "amount": _num(f[37]),
                      "volume": _num(f[6]), "time": f[30]})
    if not idx:
        raise RuntimeError("腾讯港股指数解析失败")
    watch.sort(key=lambda x: -(x.get("amount") or 0))
    return idx, watch


def _hk_indices_sina():
    r = _session().get("https://hq.sinajs.cn/list=rt_hkHSI,rt_hkHSCEI,rt_hkHSTECH",
                       timeout=(2.2, 3.6), headers={"Referer": "https://finance.sina.com.cn/"})
    r.raise_for_status()
    r.encoding = "gbk"
    name_map = {"rt_hkHSI": "恒生指数", "rt_hkHSCEI": "国企指数", "rt_hkHSTECH": "恒生科技指数"}
    out = []
    for seg in r.text.split(";"):
        seg = seg.strip()
        if "=" not in seg or '"' not in seg:
            continue
        key = seg.split("=")[0].replace("var hq_str_", "").strip()
        if key not in name_map:
            continue
        f = seg.split('"')[1].split(",")
        if len(f) < 19:
            continue
        amt = _num(f[11])
        out.append({"code": f[0], "symbol": key, "name": name_map[key], "price": _num(f[6]),
                    "prev": _num(f[3]), "chg": _num(f[7]), "pct": _num(f[8]),
                    "high": _num(f[4]), "low": _num(f[5]),
                    "amount": round(amt * 1000, 2) if amt else None,
                    "time": (f[17].replace("/", "-") + " " + f[18]) if len(f) > 18 else ""})
    if not out:
        raise RuntimeError("新浪港股指数为空")
    return out


def _sina_hk_list(sort, asc, num):
    d = http_json("https://vip.stock.finance.sina.com.cn/quotes_service/api/json_v2.php/Market_Center.getHKStockData",
                  params={"page": 1, "num": num, "sort": sort, "asc": asc,
                          "node": "qbgg_hk", "symbol": "", "_s_r_a": "page"},
                  timeout=(2.5, 4.5), referer="https://finance.sina.com.cn/", retries=1)
    rows = d if isinstance(d, list) else []
    out = []
    for x in rows:
        amt = _num(x.get("amount"))
        out.append({"code": str(x.get("symbol") or "").zfill(5),
                    "name": str(x.get("name") or "").strip(),
                    "price": _num(x.get("lasttrade")), "pct": _num(x.get("changepercent")),
                    "amount": amt, "volume": _num(x.get("volume")),
                    "high": _num(x.get("high")), "low": _num(x.get("low")),
                    "time": str(x.get("ticktime") or "").replace("/", "-")})
    return out


def _hk_pick(rows, limit=10, min_rows=4):
    """从已排序的榜单里过滤低流动性小票（优先 5000万港元成交额门槛），返回 (结果, 门槛)"""
    for thr in (5e7, 2e7, 0):
        sel = [x for x in rows if x.get("pct") is not None and (x.get("amount") or 0) >= thr]
        if len(sel) >= min_rows or thr == 0:
            return sel[:limit], thr
    return [], 0


def _hk_session():
    now = _now()
    date = now.strftime("%Y-%m-%d")
    if now.weekday() >= 5:
        return {"state": "closed", "text": "休市（周末）", "date": date}
    half = (now.month, now.day) in ((12, 24), (12, 31))
    hm = now.hour * 100 + now.minute
    if hm < 930:
        st, tx = "pre", "未开盘"
    elif hm < 1200:
        st, tx = "trading", "交易中"
    elif half:
        st, tx = "closed", "已收盘（半日市）"
    elif hm < 1300:
        st, tx = "lunch", "午间休市"
    elif hm < 1600:
        st, tx = "trading", "交易中"
    else:
        st, tx = "closed", "已收盘"
    return {"state": st, "text": tx, "date": date, "half_day": half}


def _us_eastern(now=None):
    """北京时间 -> 美东时间（无 tzdata 依赖，按 3 月第二个周日 / 11 月第一个周日切换夏令时）"""
    now = now or _now()

    def nth_sunday(y, m, n):
        d = datetime(y, m, 1, tzinfo=CST)
        return d + timedelta(days=((6 - d.weekday()) % 7) + 7 * (n - 1))

    start = nth_sunday(now.year, 3, 2).replace(hour=15)   # 02:00 EST = 北京 15:00
    end = nth_sunday(now.year, 11, 1).replace(hour=14)    # 02:00 EDT = 北京 14:00
    off = -12 if start <= now < end else -13   # 北京 -> 美东：夏令时 -12h，冬令时 -13h
    return now + timedelta(hours=off)


def _us_session():
    et = _us_eastern()
    hm = et.hour * 100 + et.minute
    if et.weekday() >= 5:
        st, tx = "closed", "休市（周末）"
    elif hm < 400:
        st, tx = "closed", "休市"
    elif hm < 930:
        st, tx = "pre", "盘前"
    elif hm < 1600:
        st, tx = "trading", "交易中"
    elif hm < 2000:
        st, tx = "after", "盘后"
    else:
        st, tx = "closed", "已收盘"
    return {"state": st, "text": tx, "et_date": et.strftime("%Y-%m-%d"), "et_time": et.strftime("%H:%M")}


def _tx_us_quotes():
    syms = [x[0] for x in US_INDEXES] + [x[0] for x in US_STOCKS]
    lines = _tx_text(syms)
    if not lines:
        raise RuntimeError("腾讯美股行情为空")
    idx, stocks = [], []
    for group, target in ((US_INDEXES, idx), (US_STOCKS, stocks)):
        for sym, name in group:
            raw = lines.get(sym)
            if not raw:
                continue
            f = raw.split("~")
            if len(f) < 38:
                continue
            target.append({"code": f[2] or sym, "symbol": sym, "name": f[1] or name,
                           "price": _num(f[3]), "prev": _num(f[4]), "chg": _num(f[31]), "pct": _num(f[32]),
                           "high": _num(f[33]), "low": _num(f[34]), "amount": _num(f[37]),
                           "volume": _num(f[36]), "time": f[30]})
    if not idx:
        raise RuntimeError("腾讯美股指数解析失败")
    stocks.sort(key=lambda x: -(x.get("amount") or 0))
    return idx, stocks


def _tx_commodities():
    syms = [x[0] for x in COMMODITIES]
    lines = _tx_text(syms)
    if not lines:
        raise RuntimeError("腾讯大宗商品行情为空")
    out = []
    for sym, name, group in COMMODITIES:
        raw = lines.get(sym)
        if not raw:
            continue
        f = [x.strip() for x in raw.split(",")]
        if len(f) < 8:
            continue
        price = _num(f[0])
        pct = _num(f[1])
        high = _num(f[4])
        low = _num(f[5])
        settle = _num(f[7])
        prev_close = _num(f[8]) if len(f) > 8 else None
        base = settle if settle else prev_close
        chg = round(price - base, 4) if (price is not None and base) else None
        out.append({"code": sym.replace("hf_", ""), "symbol": sym,
                    "name": name, "group": group,
                    "price": price, "pct": pct, "chg": chg, "high": high, "low": low, "base": base,
                    "time": f[6], "date": f[12] if len(f) > 12 else ""})
    if not out:
        raise RuntimeError("腾讯大宗商品解析失败")
    return out


def _sina_commodities():
    r = _session().get("https://hq.sinajs.cn/list=" + ",".join(x[0] for x in COMMODITIES),
                       timeout=(2.2, 3.6), headers={"Referer": "https://finance.sina.com.cn/"})
    r.raise_for_status()
    r.encoding = "gbk"
    meta = {x[0]: (x[1], x[2]) for x in COMMODITIES}
    out = []
    for seg in r.text.split(";"):
        seg = seg.strip()
        if "=" not in seg or '"' not in seg:
            continue
        key = seg.split("=")[0].replace("var hq_str_", "").strip()
        f = seg.split('"')[1].split(",")
        if key not in meta or len(f) < 14:
            continue
        price, settle, prev_close = _num(f[0]), _num(f[7]), _num(f[8])
        base = settle if settle else prev_close
        pct = round((price - base) / base * 100, 2) if (price is not None and base) else None
        chg = round(price - base, 4) if (price is not None and base) else None
        out.append({"code": key.replace("hf_", ""), "symbol": key,
                    "name": meta[key][0], "group": meta[key][1], "price": price, "pct": pct,
                    "chg": chg, "high": _num(f[4]), "low": _num(f[5]), "base": base,
                    "time": f[6], "date": f[12] if len(f) > 12 else ""})
    if not out:
        raise RuntimeError("新浪大宗商品为空")
    return out


def _fmt_tx_time(v):
    s = str(v or "")
    if len(s) >= 12 and s.isdigit():
        return f"{s[4:6]}-{s[6:8]} {s[8:10]}:{s[10:12]}"
    return s


def _tx_forex():
    lines = _tx_text([x[0] for x in FOREX])
    if not lines:
        raise RuntimeError("腾讯外汇行情为空")
    out = []
    for sym, name, code in FOREX:
        raw = lines.get(sym)
        if not raw:
            continue
        f = raw.split("~")
        if len(f) < 14:
            continue
        price = _num(f[3])
        out.append({"code": f[2] or code, "symbol": sym, "name": name,
                    "price": price, "chg": _num(f[12]), "pct": _num(f[13]),
                    "high": _num(f[8]), "low": _num(f[9]), "prev": _num(f[6]),
                    "time": _fmt_tx_time(f[5]), "dig": 2 if (price or 0) >= 10 else 4})
    if not out:
        raise RuntimeError("腾讯外汇解析失败")
    return out


def _sina_cnh():
    r = _session().get("https://hq.sinajs.cn/list=fx_susdcnh", timeout=(2.2, 3.6),
                       headers={"Referer": "https://finance.sina.com.cn/"})
    r.raise_for_status()
    r.encoding = "gbk"
    for seg in r.text.split(";"):
        seg = seg.strip()
        if "fx_susdcnh" not in seg or '"' not in seg:
            continue
        f = seg.split('"')[1].split(",")
        if len(f) < 13:
            continue
        return {"code": "USDCNH", "symbol": "fx_susdcnh", "name": "离岸人民币", "price": _num(f[8]),
                "chg": _num(f[11]), "pct": _num(f[10]), "high": _num(f[6]), "low": _num(f[7]),
                "prev": _num(f[3]), "time": f[0], "dig": 4}
    raise RuntimeError("新浪离岸人民币为空")


def _build_hk():
    t0 = time.time()
    errors, warnings, sources = [], [], {}
    with ThreadPoolExecutor(max_workers=5) as ex:
        f_q = ex.submit(_hk_quotes)
        f_amt = ex.submit(_sina_hk_list, "amount", 0, 12)
        f_up = ex.submit(_sina_hk_list, "changepercent", 0, 95)
        f_dn = ex.submit(_sina_hk_list, "changepercent", 1, 95)

        idx, watch = [], []
        try:
            idx, watch = f_q.result()
            sources["quotes"] = "腾讯行情"
        except Exception as e:  # noqa
            try:
                idx = _hk_indices_sina()
                sources["quotes"] = "新浪行情（备）"
                warnings.append("港股指数：腾讯行情异常，已切至新浪备源（核心个股暂缺）")
            except Exception as e2:  # noqa
                errors.append("港股行情：" + str(e2)[:60])

        def take(f, label):
            try:
                return f.result() or []
            except Exception as e:  # noqa
                errors.append(f"港股{label}：" + str(e)[:60])
                return []

        turnover = take(f_amt, "成交额榜")[:10]
        up_raw = take(f_up, "涨幅榜")
        dn_raw = take(f_dn, "跌幅榜")

    gainers, thr_up = _hk_pick(up_raw)
    losers, thr_dn = _hk_pick(dn_raw)
    sources["ranks"] = "新浪港股列表"
    thr = max(thr_up, thr_dn)
    note = ("已剔除成交额低于 %.0f万港元的个股" % (thr / 1e4)) if thr else "未设成交额门槛"

    sess = _hk_session()
    today = _now().strftime("%Y-%m-%d")
    qtimes = [x.get("time") or "" for x in watch] or [x.get("time") or "" for x in idx]
    quote_time = max((q.replace("/", "-") for q in qtimes if q), default="")
    if quote_time and quote_time[:10] != today and sess["state"] in ("trading", "lunch"):
        sess = {"state": "closed", "text": "休市（最近交易日 " + quote_time[5:10] + "）", "date": today}

    return {"ts": _ts_str(), "build_ms": int((time.time() - t0) * 1000),
            "errors": errors, "warnings": warnings, "sources": sources,
            "session": sess, "quote_time": quote_time, "indexes": idx, "watch": watch,
            "ranks": {"turnover": turnover, "gainers": gainers, "losers": losers, "note": note}}


def _build_global():
    t0 = time.time()
    errors, warnings, sources = [], [], {}
    with ThreadPoolExecutor(max_workers=5) as ex:
        f_us = ex.submit(_tx_us_quotes)
        f_cmd = ex.submit(_tx_commodities)
        f_fx = ex.submit(_tx_forex)
        f_cnh = ex.submit(_sina_cnh)

        us_idx, us_stocks = [], []
        try:
            us_idx, us_stocks = f_us.result()
            sources["us"] = "腾讯行情"
        except Exception as e:  # noqa
            errors.append("美股行情：" + str(e)[:60])

        commodities = []
        try:
            commodities = f_cmd.result()
            sources["commodities"] = "腾讯行情"
        except Exception as e:  # noqa
            try:
                commodities = _sina_commodities()
                sources["commodities"] = "新浪行情（备）"
                warnings.append("大宗商品：腾讯行情异常，已切至新浪备源")
            except Exception as e2:  # noqa
                errors.append("大宗商品：" + str(e2)[:60])

        fx = []
        try:
            fx = f_fx.result()
            sources["fx"] = "腾讯行情"
        except Exception as e:  # noqa
            errors.append("外汇行情：" + str(e)[:60])

        cnh = None
        try:
            cnh = f_cnh.result()
            sources["cnh"] = "新浪行情"
        except Exception:  # noqa
            warnings.append("离岸人民币：新浪行情异常，暂缺")

    if cnh:
        merged = []
        for x in fx:
            merged.append(x)
            if x.get("code") == "USDCNY":
                merged.append(cnh)
        if not any(x.get("code") == "USDCNH" for x in merged):
            merged.append(cnh)
        fx = merged

    sess = _us_session()
    us_time = ""
    if us_idx:
        us_time = max((x.get("time") or "" for x in us_idx if x.get("time")), default="")
    if us_time and us_time[:10] != sess["et_date"] and sess["state"] in ("trading", "pre", "after"):
        sess = {"state": "closed", "text": "休市（最近交易日 " + us_time[5:10] + "）",
                "et_date": sess["et_date"], "et_time": sess["et_time"]}

    return {"ts": _ts_str(), "build_ms": int((time.time() - t0) * 1000),
            "errors": errors, "warnings": warnings, "sources": sources,
            "session": sess, "us_time": us_time, "indexes": us_idx, "stocks": us_stocks,
            "metals": [x for x in commodities if x["group"] == "metal"],
            "energy": [x for x in commodities if x["group"] == "energy"], "fx": fx}


def get_ext(kind, force=False):
    """港股 / 环球市场快照（短缓存 + 失败沿用旧值）"""
    now = time.time()
    with _ext_lock:
        e = _ext_cache.get(kind)
    if e and not force and (now - e["ts"]) < EXT_TTL:
        d = dict(e["data"])
        d["served"] = {"cached": True, "age": round(now - e["ts"], 1)}
        return d
    try:
        data = _build_hk() if kind == "hk" else _build_global()
    except Exception as ex:  # noqa
        if e and (now - e["ts"]) < STALE_TTL:
            d = dict(e["data"])
            d["served"] = {"cached": True, "age": round(now - e["ts"], 1)}
            d["warnings"] = list(d.get("warnings") or []) + [
                f"抓取异常，沿用 {_ts_str(e['ts'])} 缓存（{type(ex).__name__}）"]
            return d
        raise
    with _ext_lock:
        _ext_cache[kind] = {"ts": time.time(), "data": data}
    d = dict(data)
    d["served"] = {"cached": False}
    return d


# ==========================================================================
# HTTP 服务
# ==========================================================================
class Handler(BaseHTTPRequestHandler):
    def log_message(self, fmt, *args):
        pass

    def _send(self, code, body, ctype="application/json; charset=utf-8"):
        data = body.encode("utf-8") if isinstance(body, str) else body
        self.send_response(code)
        self.send_header("Content-Type", ctype)
        self.send_header("Content-Length", str(len(data)))
        self.send_header("Cache-Control", "no-store")
        self.end_headers()
        try:
            self.wfile.write(data)
        except (BrokenPipeError, ConnectionResetError):
            pass

    def do_GET(self):
        u = urlparse(self.path)
        pages = {"/": "index.html", "/index.html": "index.html",
                 "/hk": "hk.html", "/hk.html": "hk.html",
                 "/global": "global.html", "/global.html": "global.html"}
        if u.path in pages:
            page = pages[u.path]
            path = os.path.join(BASE_DIR, page)
            try:
                with open(path, "rb") as f:
                    self._send(200, f.read(), "text/html; charset=utf-8")
            except OSError:
                self._send(404, page + " not found", "text/plain; charset=utf-8")
            return
        if u.path in ("/api/hk", "/api/global"):
            qs = parse_qs(u.query)
            force = (qs.get("fresh") or ["0"])[0] == "1"
            try:
                data = get_ext(u.path.rsplit("/", 1)[-1], force=force)
                self._send(200, json.dumps(data, ensure_ascii=False))
            except Exception as e:  # noqa
                self._send(500, json.dumps({"error": f"{type(e).__name__}: {e}"}, ensure_ascii=False))
            return
        if u.path == "/api/snapshot":
            qs = parse_qs(u.query)
            board = (qs.get("board") or ["industry"])[0]
            force = (qs.get("fresh") or ["0"])[0] == "1"
            try:
                data = get_snapshot(board, force=force)
                self._send(200, json.dumps(data, ensure_ascii=False))
            except Exception as e:  # noqa
                self._send(500, json.dumps({"error": f"{type(e).__name__}: {e}"}, ensure_ascii=False))
            return
        if u.path == "/api/health":
            self._send(200, json.dumps({"ok": True, "time": _now().isoformat(),
                                        "force_fallback": FORCE_FALLBACK}))
            return
        self._send(404, json.dumps({"error": "not found"}))


def _lan_ip():
    try:
        import socket as _s
        return _s.gethostbyname(_s.gethostname())
    except Exception:  # noqa
        return None


def main():
    env_port = os.environ.get("PORT")
    port = int(env_port) if env_port and env_port.isdigit() else 8765
    host = os.environ.get("HOST") or ("0.0.0.0" if env_port else "127.0.0.1")
    argv = sys.argv
    for i, a in enumerate(argv):
        if a == "--port" and i + 1 < len(argv):
            port = int(argv[i + 1])
        elif a == "--host" and i + 1 < len(argv):
            host = argv[i + 1]
    srv = ThreadingHTTPServer((host, port), Handler)
    bind = "127.0.0.1" if host in ("0.0.0.0", "") else host
    print(f"[dashboard] 本机 http://{bind}:{port}", flush=True)
    if host in ("0.0.0.0", ""):
        ip = _lan_ip()
        if ip:
            print(f"[dashboard] 局域网 http://{ip}:{port}", flush=True)
    print(f"[dashboard] fallback_test={FORCE_FALLBACK}", flush=True)
    try:
        srv.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        srv.server_close()


if __name__ == "__main__":
    try:
        main()
    except SystemExit:
        raise
    except Exception:  # noqa
        import traceback
        try:
            with open(os.path.join(BASE_DIR, "server_error.log"), "w", encoding="utf-8") as f:
                f.write(traceback.format_exc())
        except Exception:  # noqa
            pass
        raise
