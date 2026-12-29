# KafkaDuo 官方网站

KafkaDuo 的静态官网：纯 HTML / CSS / JavaScript，零构建步骤、零外部依赖（无 CDN、无 Web 字体、无统计脚本），可直接部署到 **Cloudflare Pages**。默认英文（`/`），中文位于 `/zh/`，页面右上角可互相切换；内置完整 SEO 配置（canonical、hreflang、Open Graph、Twitter Card、JSON-LD、sitemap.xml、robots.txt）。

## 目录结构

```text
website/
├── public/                  # 部署目录（Cloudflare Pages 输出目录）
│   ├── index.html           # 英文官网（默认，/）
│   ├── zh/index.html        # 中文官网（/zh/）
│   ├── 404.html             # 自定义 404 页面（英文，含中文入口）
│   ├── docs.html            # 英文独立文档页（由 docs/guide.en.md 生成，路由 /docs）
│   ├── zh/docs.html         # 中文独立文档页（由 docs/guide.md 生成，路由 /zh/docs）
│   ├── _headers             # Cloudflare Pages 响应头（安全头 + 缓存策略 + CSP）
│   ├── _redirects           # 便捷短链（/download、/releases、/github、/guide、/docs、/zh/docs、/cn）
│   ├── robots.txt           # 允许抓取并指向 sitemap.xml
│   ├── sitemap.xml          # 中英文页面及 hreflang 对照
│   ├── site.webmanifest     # Web App Manifest（英文）
│   └── assets/
│       ├── css/home.css     # 首页简洁视觉样式（白底细边框、浅 / 深主题）
│       ├── css/style.css    # 文档页与 404 样式、设计令牌与响应式
│       ├── js/theme.js      # 首屏前应用已保存的主题，避免闪烁
│       ├── js/main.js       # 导航、主题切换、截图灯箱与中英文文案
│       └── img/             # 图标、品牌标记与 screenshots/{en,zh-CN} 界面截图
├── wrangler.toml            # Wrangler 配置（pages_build_output_dir = "public"）
└── README.md
```

## 本地预览

无需安装依赖，直接起一个静态服务器即可：

```bash
cd website
python3 -m http.server 8788 --directory public
# 打开 http://localhost:8788
```

> `_headers`、`_redirects` 只在 Cloudflare Pages 上生效，本地预览时访问 `/download` 等短链会得到 404，属正常现象。页面内资源与站内链接均使用相对路径，直接双击 `public/index.html`（中文为 `public/zh/index.html`）也可以离线打开浏览。

## 部署到 Cloudflare Pages

### 方式一：Git 集成（推荐，推送自动部署）

1. 将本目录提交并推送到 GitHub 仓库 `ahxwd/kafkaduo`（本目录位于仓库的 `website/`）。
2. 登录 Cloudflare Dashboard → **Workers & Pages** → **Create** → **Pages** → **Connect to Git**，选择仓库。
3. 构建设置：
   - **Framework preset**：`None`
   - **Root directory**：`website`
   - **Build command**：留空（纯静态站点，无需构建）
   - **Deploy command**（新版面板的 Advanced 项）：**清空**；若面板强制要求填写，则填 `npx wrangler pages deploy public --project-name kafkaduo`
   - **Build output directory**：`public`
4. 点击 **Save and Deploy**。之后每次推送到 `main` 都会自动重新部署，PR 会生成预览地址。
5. 在 **Custom domains** 中绑定自有域名（例如 `kafkaduo.dev`），并按提示配置 DNS。

> 注意：**Deploy command 不要填 `npx wrangler deploy`**。那是 Cloudflare Workers 的部署命令，会在仓库根目录寻找 Worker 入口或 `[assets]` 目录，而本项目是 Pages 项目、`wrangler.toml` 位于 `website/` 且使用 `pages_build_output_dir = "public"`，因此会报 `Missing entry-point to Worker script or to assets directory`。若 Root directory 保持为空（仓库根），请把命令写成 `npx wrangler pages deploy website/public --project-name kafkaduo`，或直接清空 Deploy command 并设置 Build output directory 为 `website/public`。

### 方式二：Wrangler 直接上传（无需 Git 集成）

```bash
cd website
npx wrangler login                 # 首次需要授权
npx wrangler pages deploy          # 读取 wrangler.toml，上传 public/
```

首次部署时如项目不存在，Wrangler 会提示创建项目（名称 `kafkaduo`，默认域名 `kafkaduo.pages.dev`）。也可以在命令中显式指定：

```bash
npx wrangler pages deploy public --project-name kafkaduo
```

## 维护说明

- **站点域名**：`index.html` 与 `zh/index.html` 中的 `<link rel="canonical">`、`hreflang`、`og:url`、`og:image`、`twitter:image`，以及 `sitemap.xml`、`robots.txt` 目前使用 `https://kafkaduo.pages.dev/`；绑定自定义域名后请全局替换为正式域名。
- **中英文与 SEO**：默认英文（`/`），中文为 `/zh/`；两页均需同步维护标题、描述、关键词、canonical、`hreflang`（en / zh-CN / x-default）、Open Graph（含 `og:locale` / `og:locale:alternate`）、Twitter Card 与 JSON-LD（`SoftwareApplication`）。修改 JSON-LD 后必须重新计算其 CSP sha256 并更新 `_headers` 的 `script-src`，否则内联结构化数据会被 CSP 拦截。
- **版本与下载链接**：页面当前标注 `v0.2.2`，下载按钮统一指向 `https://github.com/ahxwd/kafkaduo/releases/latest`；每个平台同时发布可安装包、便携免安装包与自包含单文件可执行程序（不附带独立图标文件）。发布新版本时同步更新 `index.html` 与 `zh/index.html` 中的版本号、下载面板说明、仅本次的更新日志，以及 JSON-LD `softwareVersion` 和 `_headers` 中对应的 CSP sha256。
- **界面截图**：`public/assets/img/screenshots/en/` 来自 `docs/screenshots/en/`，`zh-CN/` 来自 `docs/screenshots/zh-CN/`（当前截图拍摄于 v0.2.2，1440×900，中英文各 10 张：概览、Topic、消息、消费组、设置、批量治理、连接配置、LogDirs 分析、分区副本重分配与健康检查），两页分别引用对应语言版本；界面调整后同步替换这 20 张 PNG 与 `og:image`。
- **独立文档页**：`/docs`（`docs.html`，英文）与 `/zh/docs`（`zh/docs.html`，中文）由 `scripts/build-site-docs.py` 从 `docs/guide.en.md` / `docs/guide.md` 生成为静态页面（含侧栏目录、10 张截图与网站导航 / 页脚）。更新指南或截图后运行：

  ```bash
  python3 scripts/build-site-docs.py
  # 随后重新计算 docs.html / zh/docs.html 的 JSON-LD CSP sha256 并更新 _headers
  ```

  四个页面（`index.html`、`zh/index.html`、`docs.html`、`zh/docs.html`）的 JSON-LD 哈希均列在 `_headers` 的 `script-src` 中，改动任一处 JSON-LD 后都需同步更新。刷新截图运行 `KAFKADUO_SCREENSHOTS=1 go test ./ui -run TestGenerateScreenshots -count=1`。
- **缓存策略**：静态资源未做文件名哈希，`_headers` 采用按天 / 按周的缓存并配合 `stale-while-revalidate`，`/docs` / `/zh/docs` 与首页一样禁用缓存；替换图片后如需立即生效，可在 Cloudflare 控制台 Purge Cache。

## 页面特性

- **内容来源**：功能描述、版本号与更新日志整理自仓库的 `README.md`、`README.zh-CN.md`、`docs/guide.md`、`docs/guide.en.md` 与 `CHANGELOG.md`。
- **双语**：英文为默认语言，右上角（移动端同样可见）提供「中文 / EN」切换；`/cn` 短链重定向到 `/zh/`。
- **设计**：首页采用简洁现代风格——纯白背景、细灰边框、克制蓝色强调、扁平卡片与清晰的信息层级；浅色 / 深色双主题默认跟随系统，右上角可手动切换并记忆到 `localStorage`。
- **响应式**：桌面、平板与移动端布局；移动端提供折叠导航。
- **可访问性**：语义化地标、跳转链接、键盘可操作的灯箱（`Esc` 关闭、`←/→` 切换、焦点循环）与 `prefers-reduced-motion` 支持。
- **安全头**：`_headers` 内置 CSP（脚本仅允许同源与 JSON-LD 哈希）、`X-Content-Type-Options`、`X-Frame-Options`、`Referrer-Policy`、`Permissions-Policy` 等；页面本身不发起任何第三方请求。
- **SEO**：英文（`/`）与中文（`/zh/`）独立 URL 与 hreflang 互链，完整 title / description / keywords / canonical / Open Graph / Twitter Card / JSON-LD（SoftwareApplication）、语义化结构、图片 alt、`robots.txt` 与 `sitemap.xml`。
