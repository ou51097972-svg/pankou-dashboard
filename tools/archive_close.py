#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""收盘复盘自动留档（本地手动 / 定时任务通用）：抓取站点的 /api/archive，写入 history/YYYY-MM-DD.json。

用法:
    python tools/archive_close.py https://your-app.up.railway.app

GitHub Actions 每日北京时间 15:10 / 15:40 调用（见 .github/workflows/close-archive.yml）。
同一交易日已有终版（final=true）时自动跳过，不产生提交。
"""
import json
import os
import sys
import time
import urllib.request

BASE = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
HIST = os.path.join(BASE, "history")


def fetch(url, tries=3, wait=15):
    last = None
    for i in range(tries):
        try:
            req = urllib.request.Request(url, headers={"User-Agent": "close-archive/1.0",
                                                       "Accept": "application/json"})
            with urllib.request.urlopen(req, timeout=120) as r:
                return json.loads(r.read().decode("utf-8"))
        except Exception as e:  # noqa
            last = e
            if i < tries - 1:
                print("第 %d 次抓取失败：%s，%d 秒后重试" % (i + 1, e, wait), flush=True)
                time.sleep(wait)
    raise SystemExit("抓取失败：%s" % last)


def main():
    if len(sys.argv) < 2:
        raise SystemExit("用法: python tools/archive_close.py <base_url>")
    url = sys.argv[1].rstrip("/") + "/api/archive"
    a = fetch(url)
    if not a.get("ok"):
        raise SystemExit("当前不可留档：%s（session=%s）" % (a.get("reason"), a.get("session")))
    td = str(a.get("trade_date") or "")
    if len(td) != 10:
        raise SystemExit("trade_date 异常：%r" % td)
    if a.get("existing"):
        print("history/%s.json 已是终版，跳过" % td)
        return
    path = os.path.join(HIST, td + ".json")
    os.makedirs(HIST, exist_ok=True)
    with open(path, "w", encoding="utf-8") as f:
        json.dump(a.get("doc") or {}, f, ensure_ascii=False, indent=1)
    print("已写入 history/%s.json（%s）" % (td, ((a.get("doc") or {}).get("summary") or {}).get("verdict") or ""))


if __name__ == "__main__":
    main()
