#!/usr/bin/env python3
"""Build website/public/docs.html and website/public/zh/docs.html from the
Markdown user guides (docs/guide.en.md and docs/guide.md).

Usage: python3 scripts/build-site-docs.py
"""

import html
import json
import re
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
VERSION = "0.2.2"
ASSET_VERSION = "0.2.2"
UPDATED = "2026-12-30"
GITHUB = "https://github.com/ahxwd/kafkaduo"

INLINE_RE = re.compile(
    r"`([^`]+)`|\*\*([^*]+)\*\*|!\[([^\]]*)\]\(([^)]+)\)|\[([^\]]+)\]\(([^)]+)\)"
)


def esc(text):
    return html.escape(text, quote=True)


def rewrite_url(url):
    url = url.strip()
    if url.startswith(("http://", "https://", "mailto:", "#")):
        return url
    if url.startswith("../"):
        url = url[3:]
    if url.startswith("screenshots/"):
        return "/assets/img/" + url
    if url.endswith(".md"):
        return GITHUB + "/blob/main/" + url
    return url


def render_inline(text):
    out = []
    pos = 0
    for m in INLINE_RE.finditer(text):
        out.append(esc(text[pos:m.start()]))
        if m.group(1) is not None:
            out.append("<code>" + esc(m.group(1)) + "</code>")
        elif m.group(2) is not None:
            out.append("<strong>" + render_inline(m.group(2)) + "</strong>")
        elif m.group(3) is not None:
            out.append('<img src="%s" alt="%s" loading="lazy">' % (esc(rewrite_url(m.group(4))), esc(m.group(3))))
        elif m.group(5) is not None:
            out.append('<a href="%s">%s</a>' % (esc(rewrite_url(m.group(6))), render_inline(m.group(5))))
        pos = m.end()
    out.append(esc(text[pos:]))
    return "".join(out)


def plain(text):
    return re.sub(r"[*`]", "", text).strip()


def is_block_line(t):
    return (
        not t
        or t.startswith(("#", ">", "|", "```"))
        or t == "---"
        or re.match(r"^[-*] ", t) is not None
        or re.match(r"^\d+\. ", t) is not None
        or re.match(r"^!\[[^\]]*\]\([^)]+\)$", t) is not None
    )


def convert(lines, start_no=1):
    out = []
    chapters = []
    no = start_no
    i = 0
    n = len(lines)
    while i < n:
        s = lines[i].strip()
        if not s:
            i += 1
            continue
        if s.startswith("```"):
            i += 1
            buf = []
            while i < n and not lines[i].strip().startswith("```"):
                buf.append(lines[i])
                i += 1
            i += 1
            out.append("<pre><code>" + esc("\n".join(buf)) + "</code></pre>")
            continue
        if s.startswith("### "):
            out.append("<h3>" + render_inline(s[4:].strip()) + "</h3>")
            i += 1
            continue
        if s.startswith("## "):
            hid = "chapter-%d" % no
            no += 1
            label = plain(s[3:].strip())
            chapters.append((hid, label))
            out.append('<h2 id="%s">%s</h2>' % (hid, render_inline(s[3:].strip())))
            i += 1
            continue
        if s.startswith("# "):
            i += 1
            continue
        if s == "---":
            out.append("<hr>")
            i += 1
            continue
        if s.startswith("> "):
            buf = []
            while i < n and lines[i].strip().startswith(">"):
                buf.append(lines[i].strip()[1:].strip())
                i += 1
            out.append('<blockquote class="doc-callout">')
            for p in buf:
                if p:
                    out.append("<p>" + render_inline(p) + "</p>")
            out.append("</blockquote>")
            continue
        if s.startswith("|"):
            rows = []
            while i < n and lines[i].strip().startswith("|"):
                rows.append(lines[i].strip())
                i += 1
            out.append('<div class="doc-table"><table>')
            if len(rows) >= 2:
                head = [c.strip() for c in rows[0].strip("|").split("|")]
                out.append("<thead><tr>" + "".join("<th>" + render_inline(c) + "</th>" for c in head) + "</tr></thead>")
                rows = rows[2:]
            out.append("<tbody>")
            for r in rows:
                cells = [c.strip() for c in r.strip("|").split("|")]
                out.append("<tr>" + "".join("<td>" + render_inline(c) + "</td>" for c in cells) + "</tr>")
            out.append("</tbody></table></div>")
            continue
        if re.match(r"^[-*] ", s):
            out.append("<ul>")
            while i < n and re.match(r"^[-*] ", lines[i].strip()):
                out.append("<li>" + render_inline(lines[i].strip()[2:].strip()) + "</li>")
                i += 1
            out.append("</ul>")
            continue
        if re.match(r"^\d+\. ", s):
            out.append("<ol>")
            while i < n and re.match(r"^\d+\. ", lines[i].strip()):
                item = re.sub(r"^\d+\. ", "", lines[i].strip(), count=1)
                out.append("<li>" + render_inline(item) + "</li>")
                i += 1
            out.append("</ol>")
            continue
        m = re.match(r"^!\[([^\]]*)\]\(([^)]+)\)$", s)
        if m:
            src = rewrite_url(m.group(2))
            alt = m.group(1)
            out.append(
                '<figure class="doc-figure"><a href="%s" target="_blank" rel="noopener noreferrer">'
                '<img src="%s" alt="%s" width="1440" height="900" loading="lazy"></a>'
                "<figcaption>%s</figcaption></figure>" % (esc(src), esc(src), esc(alt), esc(alt))
            )
            i += 1
            continue
        buf = []
        while i < n:
            t = lines[i].strip()
            if buf and is_block_line(t):
                break
            if not t:
                break
            buf.append(t)
            i += 1
        if buf:
            out.append("<p>" + render_inline(" ".join(buf)) + "</p>")
    return "\n".join(out), chapters


SPRITE = """<svg class="sprite" xmlns="http://www.w3.org/2000/svg" aria-hidden="true" focusable="false">
  <symbol id="i-arrow-right" viewBox="0 0 24 24"><path d="M5 12h14M13 6l6 6-6 6"/></symbol>
  <symbol id="i-download" viewBox="0 0 24 24"><path d="M12 3v12m0 0l-4.5-4.5M12 15l4.5-4.5M5 20h14"/></symbol>
  <symbol id="i-sun" viewBox="0 0 24 24"><circle cx="12" cy="12" r="4"/><path d="M12 2v2M12 20v2M4.93 4.93l1.41 1.41M17.66 17.66l1.41 1.41M2 12h2M20 12h2M4.93 19.07l1.41-1.41M17.66 6.34l1.41-1.41"/></symbol>
  <symbol id="i-moon" viewBox="0 0 24 24"><path d="M20.5 14.5A8.5 8.5 0 0 1 9.5 3.5a8.5 8.5 0 1 0 11 11z"/></symbol>
  <symbol id="i-menu" viewBox="0 0 24 24"><path d="M4 7h16M4 12h16M4 17h16"/></symbol>
  <symbol id="i-close" viewBox="0 0 24 24"><path d="M6 6l12 12M18 6L6 18"/></symbol>
</svg>"""


LANGS = {
    "en": {
        "lang": "en",
        "title": "KafkaDuo User Guide — Connections, Health Checks, LogDirs and Partition Reassignment",
        "desc": "Step-by-step KafkaDuo user guide: connections, cluster overview and health checks, Topic partitions, messages, consumer groups, ACLs, ksqlDB, batch governance, settings, backups, LogDirs analysis and partition reassignment.",
        "home": "/",
        "canonical": "https://kafkaduo.pages.dev/docs",
        "og_locale": "en_US",
        "alt_href": "/zh/docs",
        "alt_hreflang": "zh-CN",
        "alt_label": "中文",
        "alt_lang": "zh-CN",
        "eyebrow": "Documentation · v0.2.2",
        "toc_title": "On this page",
        "toc_extra": [("中文文档", "/zh/docs", ""), ("Markdown source", GITHUB + "/blob/main/docs/guide.en.md", "_blank"), ("README", GITHUB + "/blob/main/README.md", "_blank"), ("QA test report", GITHUB + "/blob/main/docs/test-report-v0.2.2.md", "_blank")],
        "nav": [("Features", "/#features"), ("Screenshots", "/#gallery"), ("Download", "/#download"), ("Changelog", "/#changelog"), ("Docs", "/docs")],
        "download": "Download",
        "download_href": "/#download",
        "cta_download": "Download latest",
        "cta_repo": "GitHub repository",
        "doc_end": [("User guide Markdown", GITHUB + "/blob/main/docs/guide.en.md"), ("README", GITHUB + "/blob/main/README.md"), ("Changelog", GITHUB + "/blob/main/CHANGELOG.md"), ("QA test report", GITHUB + "/blob/main/docs/test-report-v0.2.2.md")],
        "footer_blurb": "A cross-platform Kafka desktop client built with Go and MyGo Native UI. Native GPU rendering, zero WebView and pure Go without cgo.",
        "footer_cols": [
            ("Product", [("Core features", "/#features"), ("Screenshots", "/#gallery"), ("Download", "/#download")]),
            ("Resources", [("User guide", "/docs"), ("中文文档", "/zh/docs"), ("Changelog", GITHUB + "/blob/main/CHANGELOG.md"), ("GitHub Releases", GITHUB + "/releases")]),
            ("Project", [("Source repository", GITHUB), ("README", GITHUB + "/blob/main/README.md"), ("AGPL-3.0 license", GITHUB + "/blob/main/LICENSE")]),
        ],
        "footer_bottom": ("© 2026 KafkaDuo · Built with Go and MyGo Native UI", "Static site · No tracking scripts · Hosted on Cloudflare Pages"),
        "shot_lang": "en",
    },
    "zh": {
        "lang": "zh-CN",
        "title": "KafkaDuo 使用指南 — 连接、健康检查、LogDirs 与分区副本重分配",
        "desc": "KafkaDuo 使用指南：连接配置、集群概览与 Topic 健康检查、分区水位、消息浏览与发送、消费组积压、ACL、ksqlDB、批量治理、设置、备份恢复、LogDirs 分析与分区副本重分配。",
        "home": "/zh/",
        "canonical": "https://kafkaduo.pages.dev/zh/docs",
        "og_locale": "zh_CN",
        "alt_href": "/docs",
        "alt_hreflang": "en",
        "alt_label": "EN",
        "alt_lang": "en",
        "eyebrow": "使用文档 · v0.2.2",
        "toc_title": "本页目录",
        "toc_extra": [("English docs", "/docs", ""), ("Markdown 原文", GITHUB + "/blob/main/docs/guide.md", "_blank"), ("README", GITHUB + "/blob/main/README.zh-CN.md", "_blank"), ("测试报告", GITHUB + "/blob/main/docs/test-report-v0.2.2.md", "_blank")],
        "nav": [("特性", "/zh/#features"), ("界面", "/zh/#gallery"), ("下载", "/zh/#download"), ("更新", "/zh/#changelog"), ("文档", "/zh/docs")],
        "download": "下载",
        "download_href": "/zh/#download",
        "cta_download": "下载最新版",
        "cta_repo": "GitHub 仓库",
        "doc_end": [("使用指南 Markdown", GITHUB + "/blob/main/docs/guide.md"), ("README", GITHUB + "/blob/main/README.zh-CN.md"), ("更新日志", GITHUB + "/blob/main/CHANGELOG.md"), ("测试报告", GITHUB + "/blob/main/docs/test-report-v0.2.2.md")],
        "footer_blurb": "基于 Go 与 MyGo Native UI 构建的跨平台 Kafka 桌面客户端。原生 GPU 渲染、零 WebView、纯 Go 无 cgo。",
        "footer_cols": [
            ("产品", [("核心特性", "/zh/#features"), ("界面预览", "/zh/#gallery"), ("下载安装", "/zh/#download")]),
            ("资源", [("使用文档", "/zh/docs"), ("English docs", "/docs"), ("更新日志", GITHUB + "/blob/main/CHANGELOG.md"), ("GitHub Releases", GITHUB + "/releases")]),
            ("项目", [("源码仓库", GITHUB), ("README", GITHUB + "/blob/main/README.zh-CN.md"), ("AGPL-3.0 许可证", GITHUB + "/blob/main/LICENSE")]),
        ],
        "footer_bottom": ("© 2026 KafkaDuo · 基于 Go 与 MyGo Native UI 构建", "纯静态站点 · 无追踪脚本 · 托管于 Cloudflare Pages"),
        "shot_lang": "zh-CN",
    },
}


def nav_html(cfg):
    out = []
    for label, href in cfg["nav"]:
        active = ""
        if href == cfg["canonical"].replace("https://kafkaduo.pages.dev", ""):
            active = ' class="active" aria-current="page"'
        out.append('<a href="%s"%s>%s</a>' % (esc(href), active, esc(label)))
    return "\n        ".join(out)


def footer_cols_html(cfg):
    out = []
    for title, links in cfg["footer_cols"]:
        anchors = []
        for label, href in links:
            ext = ' target="_blank" rel="noopener noreferrer"' if href.startswith("http") else ""
            anchors.append('<a href="%s"%s>%s</a>' % (esc(href), ext, esc(label)))
        out.append('<div class="footer-col"><h4>%s</h4>%s</div>' % (esc(title), "".join(anchors)))
    return "\n        ".join(out)


PAGE = """<!DOCTYPE html>
<html lang="__LANG__">
<head>
  <meta charset="utf-8">
  <meta name="viewport" content="width=device-width, initial-scale=1">
  <title>__TITLE__</title>
  <meta name="description" content="__DESC__">
  <meta name="author" content="KafkaDuo">
  <meta name="robots" content="index, follow, max-image-preview:large">
  <meta name="theme-color" content="#ffffff" media="(prefers-color-scheme: light)">
  <meta name="theme-color" content="#0b1017" media="(prefers-color-scheme: dark)">
  <meta property="og:type" content="article">
  <meta property="og:site_name" content="KafkaDuo">
  <meta property="og:locale" content="__OG_LOCALE__">
  <meta property="og:title" content="__TITLE__">
  <meta property="og:description" content="__DESC__">
  <meta property="og:url" content="__CANONICAL__">
  <meta property="og:image" content="__OG_IMAGE__">
  <link rel="canonical" href="__CANONICAL__">
  <link rel="alternate" hreflang="en" href="__EN_HREF__">
  <link rel="alternate" hreflang="zh-CN" href="__ZH_HREF__">
  <link rel="alternate" hreflang="x-default" href="https://kafkaduo.pages.dev/docs">
  <link rel="icon" type="image/png" sizes="32x32" href="/assets/img/favicon-32.png">
  <link rel="apple-touch-icon" href="/assets/img/apple-touch-icon.png">
  <link rel="manifest" href="/site.webmanifest">
  <link rel="stylesheet" href="/assets/css/style.css?v=__ASSET_VERSION__">
  <script src="/assets/js/theme.js?v=__ASSET_VERSION__"></script>
  <script src="/assets/js/main.js?v=__ASSET_VERSION__" defer></script>
  <script type="application/ld+json">
__JSONLD__
  </script>
</head>
<body>
  <a class="skip-link" href="#main">__SKIP__</a>
  __SPRITE__
  <header class="site-header" id="top">
    <div class="container header-inner">
      <a class="brand" href="__HOME__" aria-label="KafkaDuo">
        <img class="brand-mark" src="/assets/img/mark-64.png" width="28" height="28" alt="">
        <span class="brand-name">Kafka<span>Duo</span></span>
      </a>
      <nav class="nav" id="primary-nav" aria-label="Primary">
        __NAV__
      </nav>
      <div class="header-actions">
        <a class="lang-switch" href="__ALT_HREF__" hreflang="__ALT_HREFLANG__" lang="__ALT_LANG__" aria-label="__ALT_LABEL__">__ALT_LABEL__</a>
        <button class="icon-btn theme-toggle" id="theme-toggle" type="button" aria-label="Toggle theme" title="Toggle theme">
          <svg class="icon icon-sun" fill="none" stroke="currentColor" stroke-width="1.8" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true"><use href="#i-sun"/></svg>
          <svg class="icon icon-moon" fill="none" stroke="currentColor" stroke-width="1.8" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true"><use href="#i-moon"/></svg>
        </button>
        <a class="btn btn-primary btn-sm" href="__DOWNLOAD_HREF__">__DOWNLOAD__</a>
        <button class="icon-btn nav-toggle" id="nav-toggle" type="button" aria-label="Open navigation menu" aria-expanded="false" aria-controls="primary-nav">
          <svg class="icon icon-menu" fill="none" stroke="currentColor" stroke-width="1.8" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true"><use href="#i-menu"/></svg>
          <svg class="icon icon-close" fill="none" stroke="currentColor" stroke-width="1.8" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true"><use href="#i-close"/></svg>
        </button>
      </div>
    </div>
  </header>

  <main id="main">
    <section class="doc-hero">
      <div class="container">
        <span class="eyebrow">__EYEBROW__</span>
        <h1>__HEADING__</h1>
        __HERO__
        <div class="doc-hero-actions">
          <a class="btn btn-primary" href="https://github.com/ahxwd/kafkaduo/releases/latest" target="_blank" rel="noopener noreferrer">
            <svg class="icon" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true"><use href="#i-download"/></svg>
            __CTA_DOWNLOAD__
          </a>
          <a class="btn btn-ghost" href="https://github.com/ahxwd/kafkaduo" target="_blank" rel="noopener noreferrer">__CTA_REPO__</a>
          <a class="btn btn-ghost" href="#chapter-1">__JUMP__</a>
        </div>
      </div>
    </section>

    <div class="container doc-layout">
      <aside class="doc-toc" aria-label="__TOC_TITLE__">
        <h2>__TOC_TITLE__</h2>
        __TOC__
        <div class="doc-toc-links">
          __TOC_EXTRA__
        </div>
      </aside>
      <article class="doc-content">
        __BODY__
        <div class="doc-end">
          __DOC_END__
        </div>
      </article>
    </div>
  </main>

  <footer class="site-footer">
    <div class="container">
      <div class="footer-grid">
        <div class="footer-brand">
          <a class="brand" href="__HOME__" aria-label="KafkaDuo">
            <img class="brand-mark" src="/assets/img/mark-64.png" width="28" height="28" alt="">
            <span class="brand-name">Kafka<span>Duo</span></span>
          </a>
          <p>__FOOTER_BLURB__</p>
          <div class="footer-badges">
            <span>v0.2.2</span>
            <span>Go 1.27.3</span>
            <span>AGPL-3.0</span>
            <span>macOS · Windows · Linux</span>
          </div>
        </div>
        __FOOTER_COLS__
      </div>
      <div class="footer-bottom">
        <span>__FOOTER_LEFT__</span>
        <span>__FOOTER_RIGHT__</span>
      </div>
    </div>
  </footer>
</body>
</html>
"""


def render_page(cfg, heading, hero, toc, body):
    zh = cfg["lang"].startswith("zh")
    jsonld = json.dumps(
        {
            "@context": "https://schema.org",
            "@type": "TechArticle",
            "headline": cfg["title"],
            "description": cfg["desc"],
            "inLanguage": cfg["lang"],
            "url": cfg["canonical"],
            "mainEntityOfPage": cfg["canonical"],
            "datePublished": UPDATED,
            "dateModified": UPDATED,
            "image": "https://kafkaduo.pages.dev/assets/img/screenshots/%s/01-overview.png" % cfg["shot_lang"],
            "author": {"@type": "Organization", "name": "KafkaDuo", "url": GITHUB},
            "publisher": {"@type": "Organization", "name": "KafkaDuo", "url": GITHUB},
        },
        ensure_ascii=False,
        indent=2,
    )
    toc_extra = []
    for label, href, target in cfg["toc_extra"]:
        ext = ' target="%s" rel="noopener noreferrer"' % target if target else ""
        toc_extra.append('<a href="%s"%s>%s</a>' % (esc(href), ext, esc(label)))
    doc_end = []
    for label, href in cfg["doc_end"]:
        doc_end.append(
            '<a class="btn btn-ghost btn-sm" href="%s" target="_blank" rel="noopener noreferrer">%s</a>'
            % (esc(href), esc(label))
        )
    repl = {
        "__LANG__": cfg["lang"],
        "__TITLE__": esc(cfg["title"]),
        "__DESC__": esc(cfg["desc"]),
        "__OG_LOCALE__": cfg["og_locale"],
        "__CANONICAL__": cfg["canonical"],
        "__EN_HREF__": "https://kafkaduo.pages.dev/docs",
        "__ZH_HREF__": "https://kafkaduo.pages.dev/zh/docs",
        "__OG_IMAGE__": "https://kafkaduo.pages.dev/assets/img/screenshots/%s/01-overview.png" % cfg["shot_lang"],
        "__VERSION__": VERSION,
        "__ASSET_VERSION__": ASSET_VERSION,
        "__JSONLD__": jsonld,
        "__SKIP__": "跳到正文" if zh else "Skip to main content",
        "__SPRITE__": SPRITE,
        "__HOME__": cfg["home"],
        "__NAV__": nav_html(cfg),
        "__ALT_HREF__": cfg["alt_href"],
        "__ALT_HREFLANG__": cfg["alt_hreflang"],
        "__ALT_LANG__": cfg["alt_lang"],
        "__ALT_LABEL__": cfg["alt_label"],
        "__DOWNLOAD_HREF__": cfg["download_href"],
        "__DOWNLOAD__": cfg["download"],
        "__EYEBROW__": esc(cfg["eyebrow"]),
        "__HEADING__": esc(heading),
        "__HERO__": hero,
        "__CTA_DOWNLOAD__": cfg["cta_download"],
        "__CTA_REPO__": cfg["cta_repo"],
        "__JUMP__": "开始阅读" if zh else "Start reading",
        "__TOC_TITLE__": esc(cfg["toc_title"]),
        "__TOC__": toc,
        "__TOC_EXTRA__": "\n          ".join(toc_extra),
        "__BODY__": body,
        "__DOC_END__": "\n          ".join(doc_end),
        "__FOOTER_BLURB__": esc(cfg["footer_blurb"]),
        "__FOOTER_COLS__": footer_cols_html(cfg),
        "__FOOTER_LEFT__": esc(cfg["footer_bottom"][0]),
        "__FOOTER_RIGHT__": esc(cfg["footer_bottom"][1]),
    }
    page = PAGE
    for key, value in repl.items():
        page = page.replace(key, value)
    page = relativize(page, cfg["lang"].startswith("zh"))
    return page


def relativize(page, zh):
    """Rewrite root-relative links to relative paths so the static pages also
    open correctly from file:// while keeping the same URLs when served."""
    prefix = "../" if zh else ""
    page = page.replace('href="/assets/', 'href="%sassets/' % prefix)
    page = page.replace('src="/assets/', 'src="%sassets/' % prefix)
    page = page.replace('data-shot="/assets/', 'data-shot="%sassets/' % prefix)
    page = page.replace('href="/site.webmanifest"', 'href="%ssite.webmanifest"' % prefix)
    if zh:
        page = page.replace('href="/zh/#', 'href="../index.html#')
        page = page.replace('href="/zh/docs"', 'href="docs.html"')
        page = page.replace('href="/zh/"', 'href="../index.html"')
        page = page.replace('href="/docs"', 'href="../docs.html"')
        page = page.replace('href="/"', 'href="../index.html"')
    else:
        page = page.replace('href="/#', 'href="index.html#')
        page = page.replace('href="/docs"', 'href="docs.html"')
        page = page.replace('href="/zh/docs"', 'href="zh/docs.html"')
        page = page.replace('href="/zh/"', 'href="zh/index.html"')
        page = page.replace('href="/"', 'href="index.html"')
    return page


def build_doc(lang_key, md_path, out_path):
    cfg = LANGS[lang_key]
    lines = Path(md_path).read_text().splitlines()
    heading = ""
    if lines and lines[0].startswith("# "):
        heading = plain(lines[0][2:])
        lines = lines[1:]
    toc_start = None
    for idx, line in enumerate(lines):
        if line.strip() in ("## 目录", "## Contents"):
            toc_start = idx
            break
    if toc_start is not None:
        toc_end = len(lines)
        for idx in range(toc_start + 1, len(lines)):
            if lines[idx].startswith("## "):
                toc_end = idx
                break
        lines = lines[:toc_start] + lines[toc_end:]
    first = len(lines)
    for idx, line in enumerate(lines):
        if line.startswith("## "):
            first = idx
            break
    intro_html, _ = convert(lines[:first])
    body_html, chapters = convert(lines[first:])
    toc_items = []
    for hid, label in chapters:
        toc_items.append('<li><a href="#%s">%s</a></li>' % (esc(hid), esc(label)))
    toc = "<ol>" + "".join(toc_items) + "</ol>"
    hero = '<div class="doc-hero-lead">' + intro_html + "</div>"
    page = render_page(cfg, heading, hero, toc, body_html)
    out = Path(out_path)
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(page)
    print("wrote %s (%d chapters, %d bytes)" % (out_path, len(chapters), len(page)))


def main():
    build_doc("en", ROOT / "docs/guide.en.md", ROOT / "website/public/docs.html")
    build_doc("zh", ROOT / "docs/guide.md", ROOT / "website/public/zh/docs.html")


if __name__ == "__main__":
    main()
