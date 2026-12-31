# 盘口实时异动看板（PanKou Dashboard）

三套盘中实时看板（顶部导航互相切换）：

- **A 股盘口** `/`：两市成交额与「上日同刻」对比、市场热度、涨跌停/炸板、个股主力资金异动、全市场宽基 ETF 成交与资金、行业/概念板块涨跌与资金榜
- **港股** `/hk`：恒生指数/恒生科技/国企指数（含成交额、最高最低）、涨幅榜/跌幅榜/成交额榜、24 只港股核心个股
- **环球市场** `/global`：美股四大指数、20 只美股热门个股、黄金白银（纽约期货 + 伦敦现货）、WTI/布伦特原油与天然气、美元指数及人民币在岸/离岸等 10 个外汇报价

- 后端：`server.py`，**Python 3 标准库，零第三方依赖**，多源容错（东财主源 → 腾讯/新浪/财联社备源 → 本地缓存），统一按北京时间判断交易时段
- 前端：`index.html`，单文件、无外部依赖、自适应手机/平板/桌面、默认 10 秒自动刷新
- 数据缓存：`etf_universe.json`（宽基 ETF 备源清单）、`etf_broad_universe.json`（全市场宽基清单，服务运行时自动刷新）

## 访问地址

| 场景 | A 股 | 港股 | 环球市场 |
|---|---|---|---|
| 本机 | http://127.0.0.1:8765/ | http://127.0.0.1:8765/hk | http://127.0.0.1:8765/global |
| 局域网 | http://<本机IP>:8765/ | http://<本机IP>:8765/hk | http://<本机IP>:8765/global |
| 互联网（Railway） | https://web-production-c6b167b3.up.railway.app/ | …/hk | …/global |

（局域网访问时把 `<本机IP>` 换成实际内网地址，如 `ipconfig` 查到的 IPv4；三个页面顶部有「A股盘口 / 港股 / 美股·大宗·外汇」导航可直接切换。）

## 本地 / 局域网运行

```bash
cd dashboard
python start_dashboard.bat         # 或双击：隐藏启动并打开浏览器，默认监听 0.0.0.0:8765
python stop_dashboard.bat          # 或双击：停止 8765 端口上的服务
```

也可手动运行：

```bash
python server.py                          # 仅本机 127.0.0.1:8765
python server.py --host 0.0.0.0 --port 8765   # 局域网共享（已加防火墙入站规则「PanKou Dashboard 8765」）
```

## 部署到 Railway（互联网）

线上服务运行在 Railway 免费档，仓库内相关文件：

| 文件 | 作用 |
|---|---|
| `server.py` | 服务本体：页面路由 `/`、`/hk`、`/global`；接口 `/api/snapshot`、`/api/hk`、`/api/global`、`/api/health` |
| `index.html` / `hk.html` / `global.html` | A 股、港股、环球市场三个单文件页面（均含顶部导航、自适应、10 秒自动刷新） |
| `Procfile` | 启动声明：`python server.py --host 0.0.0.0 --port $PORT` |
| `railway.json` | Nixpacks 构建、启动命令、健康检查 `/api/health` |
| `requirements.txt` | 空依赖声明，让平台识别为 Python 项目 |
| `etf_universe.json` / `etf_broad_universe.json` | 宽基 ETF 清单（首次启动即可用，随后自动刷新） |

更新线上代码：把改动后的 `server.py` / `index.html` 上传覆盖到 GitHub 仓库（或 `railway up`），Railway 会自动重新部署，约 1–2 分钟生效。云端由平台注入 `PORT` 环境变量，`server.py` 自动识别并监听 `0.0.0.0`，交易时段统一按北京时间（UTC+8）判断。

## 说明

数据来自东方财富、腾讯、新浪、财联社的公开行情接口，行情可能有数秒延迟；海外节点访问东财若被限流会自动切到腾讯备源，页面顶部横幅会提示，两种口径（主力资金定义、板块分类）略有差异。港股指数与核心个股来自腾讯行情，涨跌榜来自新浪港股全市场列表（过滤成交额过低的细价股）；美股、大宗商品、外汇来自腾讯行情，离岸人民币来自新浪。港股/环球页面按北京时间与美东时间判断交易时段（半日市、美股节假日会标注休市）。「市场热度」为自定义口径。本项目仅供看盘参考，不构成投资建议。
