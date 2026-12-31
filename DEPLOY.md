# 部署说明（Railway）

当前线上地址：**https://web-production-c6b167b3.up.railway.app/**（Railway 免费档，`*.up.railway.app` 免费域名，自带 HTTPS，无需绑卡）

## 一、日常更新

1. 修改本机 `dashboard/` 下的 `server.py` 或页面文件。
2. 打开 GitHub 上对应仓库 → `Add file` → `Upload files` → 拖入同名文件覆盖 → `Commit changes`。
3. Railway 自动检测并重新部署，约 1–2 分钟；页面恢复即为新版本。

（若已安装 Railway CLI：在 `dashboard/` 目录执行 `railway up` 也可。）

## 二、仓库需要包含的文件

`server.py`、`index.html`、`hk.html`、`global.html`、`close.html`、`Procfile`、`railway.json`、`requirements.txt`、`etf_universe.json`、`etf_broad_universe.json`、`README.md`、`DEPLOY.md`

线上四个页面：`/`（A 股）、`/hk`（港股）、`/global`（美股·大宗·外汇）、`/close`（A 股收盘复盘，入口在午间休市与收盘后显示），页面顶部导航可直接切换。新增页面或改动接口后需把 `server.py` 与对应页面一并上传覆盖，Railway 才会生效。

## 三、平台特性与注意点

- **休眠**：免费实例约 5–10 分钟无访问会休眠，再次打开需几秒到十几秒唤醒；页面开着（10 秒自动刷新）就不会睡。
- **域名**：免费档使用 `*.up.railway.app`；免费容器服务**不能**绑定自定义域名（需 Hobby 付费档 $5/月）。
- **验证**：新账号若进入「受限试用」（出站网络受限、抓不到行情），到 `railway.com/verify` 用 GitHub 验证即可解除。
- **数据源**：Railway 节点在海外，东财 `clist` 接口常被限流，程序会自动切换到腾讯/新浪/财联社备源并在页面顶部提示「已自动降级」；主源恢复后熔断器到期（45 秒探测一次）会自动切回。
- **时区**：容器为 UTC，`server.py` 已固定使用北京时间（UTC+8）判断交易时段，无需额外设置环境变量。

## 四、本地局域网访问

见 `README.md`：双击 `start_dashboard.bat` 启动（监听 `0.0.0.0:8765`），`stop_dashboard.bat` 停止；同一网段设备访问 `http://<本机IP>:8765`。
