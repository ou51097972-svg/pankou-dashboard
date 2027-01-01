# 盘口实时异动看板（PanKou Dashboard）

四套看板（顶部导航互相切换）：

- **A 股盘口** `/`：两市成交额与「上日同刻」对比、市场热度、涨跌停/炸板、个股主力资金异动、全市场宽基 ETF 成交与资金、行业/概念板块涨跌与资金榜（板块主力净额同时显示今日与近 5 交易日累计及 5 日涨跌幅，5 日口径为腾讯）
- **港股** `/hk`：恒生指数/恒生科技/国企指数（含成交额、最高最低）、涨幅榜/跌幅榜/成交额榜、24 只港股核心个股
- **环球市场** `/global`：美股四大指数、20 只美股热门个股、黄金白银（纽约期货 + 伦敦现货）、WTI/布伦特原油与天然气、美元指数及人民币在岸/离岸等 10 个外汇报价
- **A 股收盘复盘** `/close`：收评结论与情绪温度、10 大指数与风格、成交额趋势、涨跌分布与涨跌停、板块与资金榜、明日关注（关键点位/量能门槛/风险提示）。**该入口仅在 A 股午间休市（11:30–13:00）、收盘后（15:00 之后）以及节假日/周末休市日显示，交易时段自动隐藏**（接口 `/api/nav` 按北京时间判断；直接访问 `/close` 仍可打开）

- 后端：`server.py`，**Python 3 标准库，零第三方依赖**，多源容错（东财主源 → 腾讯/新浪/财联社备源 → 本地缓存），统一按北京时间判断交易时段
- 交易时段与节假日：`休市` 判定优先用**深交所官方月历** `calendar.json`（当年逐月自动补齐，覆盖不到时回退到腾讯行情时间戳与日 K 最后日期）——首页在法定节假日（工作日休市）直接显示节日名（如「元旦」「春节」），周末与普通休市仍显示「休市」；交易日标注为最近交易日，成交额对比自动改用「较上日全天」，不再显示「交易中」或「较上日同刻」
- 每日复盘留档：每个交易日收盘后把 `/api/close` 摘要写入 `history/YYYY-MM-DD.json`（交易日 15:05 后为终版，已有终版不再改写）；复盘页新增「历史复盘轨迹」卡片（成交额柱 + 情绪分折线 + 历史明细表）。仓库内的 `.github/workflows/close-archive.yml` 会在北京时间 15:10 / 15:40 自动抓线上 `/api/close` 并提交 `history/`，也可手动运行 `python tools/archive_close.py <站点地址>`
- 性能与体验：所有 HTML/JSON 响应支持 gzip（首页 57KB → 15KB）；后台预热让 `/api/close` 命中缓存秒开；快照缓存按交易时段自适应（交易中 3 秒、未开盘/午间 30 秒、收盘/节假日 300 秒，前端休市自动降频且手动刷新仍强制拉新）；`favicon.svg`、`apple-touch-icon.png`、`manifest.webmanifest` 支持「添加到主屏幕」；标签页标题保持固定（不做动态变化）
- 前端：`index.html` / `hk.html` / `global.html` / `close.html` 四个单文件页面，无外部依赖，自适应手机/平板/桌面，首页默认 10 秒自动刷新
- 数据缓存与静态资源：`etf_universe.json`（宽基 ETF 备源清单）、`etf_broad_universe.json`（全市场宽基清单，运行期自动刷新）、`calendar.json`（交易日历）、`history/`（每日复盘留档）、`tools/archive_close.py`、`favicon.svg` / `icon-192.png` / `icon-512.png` / `apple-touch-icon.png` / `manifest.webmanifest`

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
| `server.py` | 服务本体：页面路由 `/`、`/hk`、`/global`、`/close`；接口 `/api/snapshot`、`/api/hk`、`/api/global`、`/api/close`、`/api/history`、`/api/archive`、`/api/nav`、`/api/health` |
| `index.html` / `hk.html` / `global.html` / `close.html` | 四个单文件页面（均含顶部导航、自适应、gzip） |
| `calendar.json` | 深交所官方交易日历（2026–2027），服务运行期自动补齐缺失月份 |
| `history/` | 每日收盘复盘留档（`YYYY-MM-DD.json`），由服务自动写入或 GitHub Actions 定时提交 |
| `tools/archive_close.py` / `.github/workflows/close-archive.yml` | 每日 15:10、15:40（北京时间）抓线上复盘并提交 `history/` 的定时任务 |
| `favicon.svg` / `icon-192.png` / `icon-512.png` / `apple-touch-icon.png` / `manifest.webmanifest` | 站点图标与 PWA 清单 |
| `Procfile` | 启动声明：`python server.py --host 0.0.0.0 --port $PORT` |
| `railway.json` | Nixpacks 构建、启动命令、健康检查 `/api/health` |
| `requirements.txt` | 空依赖声明，让平台识别为 Python 项目 |
| `etf_universe.json` / `etf_broad_universe.json` | 宽基 ETF 清单（首次启动即可用，随后自动刷新） |

更新线上代码：把改动后的 `server.py` / `index.html` 上传覆盖到 GitHub 仓库（或 `railway up`），Railway 会自动重新部署，约 1–2 分钟生效。云端由平台注入 `PORT` 环境变量，`server.py` 自动识别并监听 `0.0.0.0`，交易时段统一按北京时间（UTC+8）判断。

## 说明

数据来自东方财富、腾讯、新浪、财联社的公开行情接口，行情可能有数秒延迟；海外节点访问东财若被限流会自动切到腾讯备源（不弹提示，当前来源见页面“数据源”一栏），两种口径（主力资金定义、板块分类）略有差异。港股指数与核心个股来自腾讯行情，涨跌榜来自新浪港股全市场列表（过滤成交额过低的细价股）；美股、大宗商品、外汇来自腾讯行情，离岸人民币来自新浪。港股/环球页面按北京时间与美东时间判断交易时段（半日市、欧美公假会按行情日期回退显示「休市（最近交易日）」，港股涨跌榜过滤成交额过低的细价股）。「市场热度」为自定义口径；「历史复盘轨迹」的成交额/情绪分为本项目留档口径，数据自 2026-12-31 起逐日积累。本项目仅供看盘参考，不构成投资建议。
