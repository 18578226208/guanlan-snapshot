# 观澜 · 手机只读快照（deed.page + GitHub Actions）

这个文件夹只包含「手机看快照」需要的文件，不包含电脑的数据目录、API Key、令牌或截图。放到 GitHub 后，GitHub 的免费服务器每 10 分钟运行一次 `scripts/cloud_snapshot.py`，抓取公开行情、本地规则评分、机会雷达（默认仅沪深主板）和资讯，生成静态 HTML 并更新到：

**https://guanlan-snapshot-wht81ibz.deed.page/**

手机（校园网/4G 都可以）打开这个链接；点页面右上角「刷新」加载最新发布的快照。**电脑关机也能看**；但电脑关机期间 GitHub 仍会按计划更新（这才是方案 A 的目的）。

> 这是只读快照：不能改自选/设置，不调用 DeepSeek（本地规则），不含持仓成本/设置/API Key。页面公开、无密码。数据更新周期 ≈ 10 分钟（GitHub 定时可能有几分钟延迟）。

## 当前状态：已完成（2026-12-23）

- Public 仓库：https://github.com/18578226208/guanlan-snapshot
- 已上传本 bundle 文件、添加 `DEEDPAGE_TOKEN` secret、启用 `.github/workflows/deed-snapshot.yml`（每 10 分钟 + 手动 Run workflow）。
- 首次手动运行 run `51347771535`：**completed / success**；deed.page 更新为 2026-12-23 21:47:49（7 自选、6 主板雷达、12 资讯）。
- 手机打开 https://guanlan-snapshot-wht81ibz.deed.page/ 点「刷新」即可；电脑关机后 GitHub 仍会每 10 分钟更新。

以下步骤仅用于以后重新设置/迁移账号时参考。

## 一次性设置（需要你有一个 GitHub 账号）

1. 登录 GitHub，新建一个 **Public** 仓库（例如 `guanlan-snapshot`）。公开仓库的 Actions 免费额度不限；私有仓库免费分钟数不够每 10 分钟跑。
2. 把本文件夹里的内容上传到仓库**根目录**（要包含 `.github/workflows/deed-snapshot.yml`、`stockwatch/`、`scripts/`、`snapshot_config.json`）：
   - 网页上传：仓库页 → Add file → Upload files → 把 `stockwatch`、`scripts`、`.github`、`snapshot_config.json` 拖进去 → Commit。
   - 如果浏览器不能上传 `.github` 文件夹：在仓库页 Add file → Create new file，文件名填 `.github/workflows/deed-snapshot.yml`，把本文件夹 `.github/workflows/deed-snapshot.yml` 的内容整段粘进去，Commit。
3. 打开仓库 **Settings → Secrets and variables → Actions → New repository secret**：
   - Name 填：`DEEDPAGE_TOKEN`
   - Secret 填：你电脑上 `data\deed_token.txt` 里的整行内容（**不要发到聊天/截图里**；这是更新这个 deed.page 站点的 owner token）。
4. 打开仓库 **Actions** 标签页，允许 workflows；点 `观澜快照发布` → **Run workflow** 手动跑一次，确认变成绿色。
5. 之后 GitHub 会每 10 分钟自动运行一次；手机打开上面的链接、点「刷新」即可。也可以在 Actions 里随时手动 Run workflow。
6. 如果仓库 60 天没有任何提交，GitHub 会暂停定时任务；到 Actions 里重新 Enable 一下即可。

## 本地（电脑）手动更新/排障

电脑上在 `stock-watch/` 目录执行（会重新生成并更新同一个 deed.page 地址）：

```powershell
$py = "$env:USERPROFILE\.dsh\dsh-runtimes\dsh-primary-runtime\dependencies\python\python.exe"
& $py scripts\cloud_snapshot.py --out data\snapshot_preview.html --publish
```

- 只想看生成的页面：`& $py scripts\cloud_snapshot.py --out data\snapshot_preview.html`，然后打开 `data\snapshot_preview.html`。
- 修改自选/雷达范围：改 `snapshot_config.json` 里的 `watchlist`/`radar`（`main_board_only` 默认 true，只扫描沪深主板）。
- 不要把 `data\deed_token.txt`、`data\config.json` 上传到 GitHub 或公开。
- 这个方案只负责“手机看快照”；手机实时操作、AI 复盘触发、通知仍需要之前讨论的 ZeroTier/路由器/云在后端运行。