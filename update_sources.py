#!/usr/bin/env python3
"""
TVBox / 影视仓 自动源聚合与检测脚本
功能：
1. 从多个开源 IPTV 仓库拉取最新直播源（M3U / TXT）
2. 解析、去重、按频道分类（央视、卫视、地方/港澳台、其他）
3. 并发快速测活，剔除失效链接，控制单文件体积 < 900KB（适配 Gitee Raw 直链免登录限制）
4. 生成 live.m3u、live.txt、tvbox.json（单仓）和 tvbox_multi.json（多仓，整合 noimank/tvbox）
5. 检查底座里的 XBPQ / drpy 爬虫站，连续 2 天确定已死才剔除，状态记录在 output/site_health.json

环境变量：ONLY_TVBOX=1 只生成 TVBox 配置；OUTPUT_DIR 指定输出目录；SELFTEST=1 运行离线自测
"""

import concurrent.futures
import http.client
import json
import os
import re
import socket
import ssl
import time
import urllib.error
import urllib.parse
import urllib.request
from datetime import datetime, timezone, timedelta

# 配置项（可通过环境变量覆盖）
GITEE_RAW_BASE = os.environ.get(
    "GITEE_RAW_BASE",
    "https://gitee.com/changdazhou/tvbox-auto/raw/main",
).rstrip("/")

# 开源 IPTV 直播源列表（按优先级排列，支持 m3u 和 txt 格式）
IPTV_SOURCES = [
    # 国内外常见活跃开源 IPTV 源
    "https://raw.githubusercontent.com/yuanzl77/IPTV/main/live.txt",
    "https://raw.githubusercontent.com/yuanzl77/IPTV/main/live.m3u",
    "https://raw.githubusercontent.com/jiandantv/IPTV2026/main/live.txt",
    "https://raw.githubusercontent.com/zhi35/iptv/main/live.txt",
    "https://raw.githubusercontent.com/githunan/iptv/main/live.txt",
    "https://raw.githubusercontent.com/fanmingming/live/main/tv/m3u/ipv6.m3u",
    "https://raw.githubusercontent.com/iptv-org/iptv/master/streams/cn.m3u",
    # 台湾 & 港澳公开直播源
    "https://raw.githubusercontent.com/iptv-org/iptv/master/streams/tw.m3u",
    "https://raw.githubusercontent.com/iptv-org/iptv/master/streams/hk.m3u",
    "https://raw.githubusercontent.com/iptv-org/iptv/master/streams/mo.m3u",
]

# 测活参数
ENABLE_CHECK = os.environ.get("ENABLE_CHECK", "1") == "1"
CHECK_TIMEOUT = float(os.environ.get("CHECK_TIMEOUT", "3.0"))
MAX_WORKERS = int(os.environ.get("MAX_WORKERS", "32"))
MAX_PER_CHANNEL = int(os.environ.get("MAX_PER_CHANNEL", "5"))
MAX_TOTAL_CHANNELS = int(os.environ.get("MAX_TOTAL_CHANNELS", "600"))
LIVE_PUBLIC_BASE = "https://tv.180602.best"

# (host, path) pairs that answer 200 with a different programme than their channel name.
# check_url only sees an HTTP status, so a restreamer that sells the same shopping/advertising
# feed under many channel names passes the daily test. Exclusions are scoped to the exact path
# (query parameters are ignored) because these hosts also carry some genuine channels.
# Verified 2026-12-26 by grabbing frames of every 央视/卫视 line: "购物" = TV shopping hotline,
# "广告" = software/red-packet advertisement, "错台" = a different broadcaster.
LIVE_MISLABELLED = {
    # Reported earlier: plays 贵州卫视 when advertised as 星空卫视.
    ("116.77.33.98:44330", "/tsfile/live/1012_1.m3u8"),
    # 107.150.60.122: 购物 (37 paths). /live/gswshd.m3u8 is a genuine 甘肃卫视 and stays allowed.
    ("107.150.60.122", "/live/ahwshd.m3u8"),
    ("107.150.60.122", "/live/btws.m3u8"),
    ("107.150.60.122", "/live/cctv12hd.m3u8"),
    ("107.150.60.122", "/live/cctv13hd.m3u8"),  # the CCTV-13 complaint
    ("107.150.60.122", "/live/cctv14hd.m3u8"),
    ("107.150.60.122", "/live/cctv15hd.m3u8"),
    ("107.150.60.122", "/live/cctv17hd.m3u8"),
    ("107.150.60.122", "/live/cctv2hd.m3u8"),
    ("107.150.60.122", "/live/cctv4hd.m3u8"),
    ("107.150.60.122", "/live/cctv4k.m3u8"),
    ("107.150.60.122", "/live/cctv4ka.m3u8"),
    ("107.150.60.122", "/live/cctv5hd.m3u8"),
    ("107.150.60.122", "/live/cctv5p.m3u8"),
    ("107.150.60.122", "/live/cctv7hd.m3u8"),
    ("107.150.60.122", "/live/cctv8k.m3u8"),
    ("107.150.60.122", "/live/cctv9hd.m3u8"),
    ("107.150.60.122", "/live/cqwshd.m3u8"),
    ("107.150.60.122", "/live/dnwshd.m3u8"),
    ("107.150.60.122", "/live/gxwshd.m3u8"),
    ("107.150.60.122", "/live/hawshd.m3u8"),
    ("107.150.60.122", "/live/hbwshd.m3u8"),
    ("107.150.60.122", "/live/jlwshd.m3u8"),
    ("107.150.60.122", "/live/jxwshd.m3u8"),
    ("107.150.60.122", "/live/nfws.m3u8"),
    ("107.150.60.122", "/live/nmgws.m3u8"),
    ("107.150.60.122", "/live/nxws.m3u8"),
    ("107.150.60.122", "/live/qhws.m3u8"),
    ("107.150.60.122", "/live/scwshd.m3u8"),
    ("107.150.60.122", "/live/sdwshd.m3u8"),
    ("107.150.60.122", "/live/snnl.m3u8"),
    ("107.150.60.122", "/live/snwshd.m3u8"),
    ("107.150.60.122", "/live/ssws.m3u8"),
    ("107.150.60.122", "/live/szwshd.m3u8"),
    ("107.150.60.122", "/live/tjwshd.m3u8"),
    ("107.150.60.122", "/live/xjws.m3u8"),
    ("107.150.60.122", "/live/xzws.m3u8"),
    ("107.150.60.122", "/live/ystq.m3u8"),
    # 198.204.228.26: 购物 (22 paths). cctv15hd / ssws / btws are genuine and stay allowed.
    ("198.204.228.26", "/live/ahwshd.m3u8"),
    ("198.204.228.26", "/live/cctv1hd.m3u8"),
    ("198.204.228.26", "/live/cctv2hd.m3u8"),
    ("198.204.228.26", "/live/cctv4k.m3u8"),
    ("198.204.228.26", "/live/cctv6hd.m3u8"),
    ("198.204.228.26", "/live/fyjc.m3u8"),
    ("198.204.228.26", "/live/fyyy.m3u8"),
    ("198.204.228.26", "/live/fyzq.m3u8"),
    ("198.204.228.26", "/live/gefwq.m3u8"),
    ("198.204.228.26", "/live/lnwshd.m3u8"),
    ("198.204.228.26", "/live/nfws.m3u8"),
    ("198.204.228.26", "/live/nmgws.m3u8"),
    ("198.204.228.26", "/live/nxws.m3u8"),
    ("198.204.228.26", "/live/qhwshd.m3u8"),
    ("198.204.228.26", "/live/snnl.m3u8"),
    ("198.204.228.26", "/live/sxwshd.m3u8"),
    ("198.204.228.26", "/live/szwshd.m3u8"),
    ("198.204.228.26", "/live/wsjk.m3u8"),
    ("198.204.228.26", "/live/xjws.m3u8"),
    ("198.204.228.26", "/live/xmws.m3u8"),
    ("198.204.228.26", "/live/xzws.m3u8"),
    ("198.204.228.26", "/live/ynwshd.m3u8"),
    # 173.208.234.146: 购物 (10 paths). cctv13 / cctv3 / cctv5p / cctv7 are genuine and stay allowed.
    ("173.208.234.146", "/live/cctv10.m3u8"),
    ("173.208.234.146", "/live/cctv12.m3u8"),
    ("173.208.234.146", "/live/cctv14.m3u8"),
    ("173.208.234.146", "/live/cctv15.m3u8"),
    ("173.208.234.146", "/live/cctv16.m3u8"),
    ("173.208.234.146", "/live/cctv17.m3u8"),
    ("173.208.234.146", "/live/cctv5.m3u8"),
    ("173.208.234.146", "/live/cctv6.m3u8"),
    ("173.208.234.146", "/live/cctv8.m3u8"),
    ("173.208.234.146", "/live/cctv9.m3u8"),
    # 38.75.136.137:98: 购物. jlwshd / hewshd on the same path prefix are genuine and stay allowed.
    ("38.75.136.137:98", "/gslb/dsdqpub/fxzl.m3u8"),
    ("38.75.136.137:98", "/gslb/dsdqpub/hawshd.m3u8"),
    ("38.75.136.137:98", "/gslb/dsdqpub/jxwshd.m3u8"),
    ("38.75.136.137:98", "/gslb/dsdqpub/lgs.m3u8"),
    ("38.75.136.137:98", "/gslb/dsdqpub/xmws.m3u8"),
    # Single mislabelled paths on otherwise reliable hosts.
    ("192.151.150.154", "/live/gxwshd.m3u8"),   # 购物
    ("192.151.150.154", "/live/gzwshd.m3u8"),   # 购物
    ("204.12.221.218:8181", "/3m1080p/snws.m3u8"),  # 购物
    ("47.97.252.137:8088", "/daili/ysjp.m3u8"),     # 购物
    ("play.kankanlive.com", "/live/1711956137852982.m3u8"),  # 错台: 夏河广播电视台 as 安多卫视
    # Advertisement slates only (pirated-software口令 / 支付宝红包), every id under these paths.
    ("206.187.210.30", "/sf/yt.php"),   # 广告
    ("8.138.7.223", "/tv/migu3.php"),   # 广告
    ("8.138.7.223", "/tv/lotustv.m3u8"),  # 广告
}

# 输出目录与运行模式
OUTPUT_DIR = os.environ.get("OUTPUT_DIR", "output")
ONLY_TVBOX = os.environ.get("ONLY_TVBOX", "0") == "1"  # 只生成 TVBox 配置，跳过 IPTV 拉取与测活

# type=3 爬虫站（XBPQ / drpy）健康检查参数
SPIDER_CHECK = os.environ.get("SPIDER_CHECK", "1") == "1"
SPIDER_TIMEOUT = float(os.environ.get("SPIDER_TIMEOUT", "6.0"))
SPIDER_WORKERS = int(os.environ.get("SPIDER_WORKERS", "24"))
SPIDER_BUDGET = float(os.environ.get("SPIDER_BUDGET", "180"))  # 整个爬虫检查的总时间预算（秒）
SPIDER_DROP_AFTER = int(os.environ.get("SPIDER_DROP_AFTER", "2"))  # 连续多少个「不同日期」的运行判定 dead 才剔除
SPIDER_VALVE_RATIO = float(os.environ.get("SPIDER_VALVE_RATIO", "0.85"))
HEALTH_TODAY = os.environ.get("HEALTH_TODAY", "")  # 测试用：覆盖「今天」的日期 (YYYY-MM-DD)

HEADERS = {
    "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
    "(KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36"
}


def fetch_text(url: str, timeout: float = 12.0) -> str:
    req = urllib.request.Request(url, headers=HEADERS)
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            raw = resp.read()
            for enc in ("utf-8", "gb18030", "latin-1"):
                try:
                    return raw.decode(enc)
                except UnicodeDecodeError:
                    continue
    except Exception as e:
        print(f"[WARN] 拉取失败 {url}: {e}")
    return ""


def normalize_group(name: str, orig_group: str = "", source_url: str = "") -> str:
    upper = name.upper()
    if "CCTV" in upper or "央视" in name or "CGTN" in upper:
        return "央视"
    if "卫视" in name:
        return "卫视"
    tw_keywords = (
        "台湾", "台灣", "中天", "东森", "東森", "民视", "民視", "台视", "台視",
        "中视", "中視", "华视", "華視", "公视", "公視", "三立", "TVBS", "年代",
        "寰宇", "纬来", "緯來", "靖天", "博斯", "爱尔达", "愛爾達", "八大", "大爱",
        "大愛", "非凡", "壹电视", "壹電視", "镜电视", "鏡電視", "华藏", "好消息",
    )
    if "/tw.m3u" in source_url or any(k in name or k in upper for k in tw_keywords):
        return "台湾"
    if "/hk.m3u" in source_url or "/mo.m3u" in source_url or any(
        k in name or k in upper for k in ("凤凰", "鳳凰", "翡翠", "明珠", "TVB", "香港", "澳门", "澳門", "ViuTV", "HOY", "RTHK")
    ):
        return "港澳"
    if any(k in name or k in upper for k in ("体育", "體育", "足球", "篮球", "NBA", "ESPN", "五星体育")):
        return "体育"
    if any(k in name for k in ("电影", "電影", "影院", "CHC", "剧场", "轮播")):
        return "影视轮播"
    if orig_group and orig_group not in ("未分组", "其他", "Other", "Undefined"):
        return orig_group
    return "地方及其他"


LIVE_GROUP_ORDER = {group: index for index, group in enumerate(
    ("央视", "卫视", "台湾", "港澳", "体育", "影视轮播")
)}


def live_sort_key(group: str, name: str) -> tuple:
    # Numeric parts are compared as numbers. A CCTV-5+ variant stays after CCTV-5.
    parts = tuple(int(part) if index % 2 else part for index, part in
                  enumerate(re.split(r"([0-9]+)", name.casefold())))
    return LIVE_GROUP_ORDER.get(group, 99), group, parts


def eligible_live_url(url: str) -> bool:
    try:
        parts = urllib.parse.urlsplit(url)
    except ValueError:
        return False
    return (parts.scheme in ("http", "https") and bool(parts.hostname)
            and (parts.netloc.lower(), urllib.parse.unquote(parts.path)) not in LIVE_MISLABELLED)


def looks_like_playlist(url: str) -> bool:
    return urllib.parse.urlsplit(url).path.lower().endswith((".m3u8", ".m3u"))


def playlist_head_ok(head: bytes, content_type: str) -> bool:
    """A .m3u/.m3u8 address that answers 200 with an error page is a dead line in disguise.
    Servers that send a raw stream instead of a playlist, or nothing yet, are left alone."""
    text = head.lstrip(b"\xef\xbb\xbf \t\r\n")
    if text.startswith(b"#EXTM3U"):
        return True
    ctype = content_type.split(";")[0].strip().lower()
    return not text or ctype in ("video/mp2t", "video/mpeg", "application/octet-stream")


def diverse_live_lines(items: list[tuple[str, str, str]], limit: int) -> list[tuple[str, str, str]]:
    """Give channels one line first, then add backups from different hosts where possible."""
    channels: dict[tuple[str, str], list[tuple[str, str, str]]] = {}
    seen: set[str] = set()
    for group, name, url in items:
        if not eligible_live_url(url) or url in seen:
            continue
        seen.add(url)
        channels.setdefault((group, name), []).append((group, name, url))
    ranked = []
    for key in sorted(channels, key=lambda key: live_sort_key(*key)):
        hosts = set()
        unique_hosts, repeated_hosts = [], []
        for row in channels[key]:
            host = urllib.parse.urlsplit(row[2]).hostname
            (repeated_hosts if host in hosts else unique_hosts).append(row)
            hosts.add(host)
        ranked.append((unique_hosts + repeated_hosts)[:MAX_PER_CHANNEL])
    selected = [rows[index] for index in range(MAX_PER_CHANNEL) for rows in ranked if index < len(rows)]
    return sorted(selected[:limit], key=lambda row: live_sort_key(row[0], row[1]))


def parse_m3u(content: str, source_url: str = "") -> list[tuple[str, str, str]]:
    """返回 [(group, name, url), ...]"""
    results = []
    lines = [line.strip() for line in content.splitlines() if line.strip()]
    cur_group = ""
    cur_name = ""
    for line in lines:
        if line.startswith("#EXTINF"):
            m_group = re.search(r'group-title="([^"]*)"', line)
            cur_group = m_group.group(1).strip() if m_group else ""
            if "," in line:
                cur_name = line.split(",", 1)[1].strip()
            else:
                cur_name = "未知频道"
        elif not line.startswith("#") and line.startswith(("http://", "https://")):
            if cur_name:
                grp = normalize_group(cur_name, cur_group, source_url)
                results.append((grp, cur_name, line))
                cur_name = ""
                cur_group = ""
    return results


def parse_txt(content: str, source_url: str = "") -> list[tuple[str, str, str]]:
    """解析 TVBox/DIYP txt 格式: 频道名,URL"""
    results = []
    cur_group = ""
    for line in content.splitlines():
        line = line.strip()
        if not line or line.startswith("#"):
            continue
        if ",#genre#" in line:
            cur_group = line.split(",#genre#", 1)[0].strip()
            continue
        if "," in line:
            name, url = line.split(",", 1)
            name = name.strip()
            url = url.strip()
            if name and url.startswith(("http://", "https://")):
                grp = normalize_group(name, cur_group, source_url)
                results.append((grp, name, url))
    return results


def check_url(item: tuple[str, str, str]) -> tuple[str, str, str] | None:
    grp, name, url = item
    # 过滤明显无效或本地内网地址
    if any(x in url for x in ("127.0.0.1", "localhost", "192.168.", "10.0.")):
        return None
    req = urllib.request.Request(url, headers=HEADERS, method="GET")
    try:
        with urllib.request.urlopen(req, timeout=CHECK_TIMEOUT) as resp:
            if 200 <= resp.status < 400:
                if not looks_like_playlist(url) or playlist_head_ok(
                        resp.read(64), resp.headers.get("Content-Type", "")):
                    return item
    except urllib.error.HTTPError as e:
        # 部分流媒体服务器对 GET 返回 405/403 但播放器可播，这里严格只留 2xx/3xx
        if e.code in (200, 206, 301, 302):
            return item
    except Exception:
        pass
    return None


def strip_json_comments(text: str) -> str:
    """去除 TVBox 配置文件中常见的 // 单行注释，避免 json.loads 报错"""
    lines = []
    for line in text.splitlines():
        stripped = line.lstrip()
        if stripped.startswith("//"):
            continue
        lines.append(line)
    return "\n".join(lines)


def fetch_json_safe(url: str, timeout: float = 10.0) -> dict | None:
    text = fetch_text(url, timeout=timeout)
    if not text:
        return None
    try:
        data = json.loads(strip_json_comments(text))
        if isinstance(data, dict):
            return data
    except Exception:
        pass
    return None


def check_cms_site(site: dict) -> tuple[float, dict] | None:
    """测活 type=0/1 的 CMS 采集站，返回 (耗时秒, site) 或 None"""
    api = site.get("api", "")
    if not isinstance(api, str) or not api.startswith(("http://", "https://")):
        return None
    test_url = f"{api}{'&' if '?' in api else '?'}ac=list"
    req = urllib.request.Request(test_url, headers=HEADERS, method="GET")
    t0 = time.time()
    try:
        with urllib.request.urlopen(req, timeout=3.0) as resp:
            if 200 <= resp.status < 300:
                body = resp.read(512)
                if body and (b"list" in body or b"class" in body or b"rss" in body or b"video" in body):
                    return (time.time() - t0, site)
    except Exception:
        pass
    return None


# ---------------------------------------------------------------------------
# type=3 爬虫站健康检查
#
# 结果分三类：
#   ok      主页可访问且不是停放/出售页
#   dead    确定已死：域名 NXDOMAIN、停放/出售/广告跳转页、规则文件 404/410/无法解析
#           （主页 404/410 不算：drpy 规则的 host 常是 API 服务器，根路径本来就 404，站点照样能用）
#   unknown 不确定：超时、连接重置/拒绝、TLS 错误、403/429/5xx、Cloudflare/验证码挑战页等
#           （这些与出口 IP/地区相关，Actions 在美国机房，用户在国内），永远不会因 unknown 剔除
# 只有连续 SPIDER_DROP_AFTER 个不同日期的运行都判定 dead 才剔除，状态持久化在 site_health.json。
# ---------------------------------------------------------------------------

SPIDER_HEADERS = {
    "User-Agent": HEADERS["User-Agent"],
    "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
    "Accept-Language": "zh-CN,zh;q=0.9,en;q=0.8",
}
HOMEPAGE_MAX_BYTES = 64 * 1024
RULE_MAX_BYTES = 1024 * 1024

# 停放/出售/广告跳转落地页所在主机（匹配最终跳转主机、重定向链以及页面内 JS/meta 跳转目标）
PARKED_HOST_RE = re.compile(
    r"(^|\.)("
    r"sedoparking\.com|sedo\.com|dan\.com|afternic\.com|hugedomains\.com|bodis\.com|"
    r"parkingcrew\.net|parklogic\.com|above\.com|undeveloped\.com|buydomains\.com|"
    r"domainmarket\.com|sav\.com|efty\.com|atom\.com|squadhelp\.com|aipages\.dev|"
    r"domainnamesales\.com|perfectdomain\.com|brandbucket\.com|namebright\.com|"
    r"dynadot\.com|uniregistry\.com|epik\.com|parked\.com|parkingpage\.namecheap\.com|"
    r"forsale\.godaddy\.com|afternic\.godaddy\.com|domainlore\.uk|smartname\.com|"
    r"skenzo\.com|voodoo\.com|trafficparking\.com|searchhounds\.com|dsultra\.com"
    r")$"
    r"|^ww\d+\."  # ww25.example.com / ww547.example.com 一类的停放跳转子域
    r"|^gotowww\.",
    re.I,
)

# 页面正文中出现即判定为停放/出售页的标记（只用强特征，避免误判正常站）
PARKED_BODY_MARKERS = [
    "sedoparking", "parkingcrew", "bodis.com", "parklogic", "dan.com/buy-domain",
    "afternic.com", "hugedomains.com", "gotowww.aipages.dev", "aipages.dev",
    "window.location.replace(\"/lander\")", "window.location.href=\"/lander\"",
    "window.location.href = \"/lander\"", "location.replace('/lander')",
    "this domain is for sale", "this domain may be for sale", "the domain is for sale",
    "domain is for sale", "buy this domain", "this domain name is for sale", "is for sale</h1>",
    "purchase this domain", "abovedomains.com", "forsale.min.js",
    "domain has been registered", "domain parking", "parked free", "is parked free",
    "this domain is parked", "domain is parked", "parked domain",
    "域名出售", "域名正在出售", "此域名出售", "该域名出售", "本域名出售", "域名转让",
    "此域名可出售", "该域名可出售", "域名停放", "域名已过期", "domain has expired",
]

# 停放页常见的 JS 跳转：/?ch=1&js=<JWT>（随后跳到 ww547.<域名> 一类停放子域）；广告联盟跳转 /go/<id>?subid1=<原域名>
PARKED_BODY_RE = re.compile(r"location\.(?:replace|href)\s*\(?\s*=?\s*['\"][^'\"]*[?&]ch=1&js=eyj", re.I)
AD_REDIRECT_URL_RE = re.compile(r"/go/\d+\?subid1=", re.I)

# Cloudflare / 验证码挑战页标记：这类页面与出口 IP 相关，一律 unknown
# 正文只用强特征；「验证码/captcha」这类宽泛词只在 <title> 或最终 URL 里匹配，避免普通页面里的脚本名误判
CHALLENGE_BODY_MARKERS = [
    "cf-browser-verification", "challenge-platform", "cf_chl_", "cf-chl-", "/cdn-cgi/challenge",
    "attention required! | cloudflare", "ddos-guard", "正在验证您的浏览器",
]
CHALLENGE_TITLE_MARKERS = [
    "just a moment", "checking your browser", "attention required", "captcha", "security check",
    "ddos", "验证", "人机", "安全校验", "安全检查",
]
CHALLENGE_URL_RE = re.compile(r"captcha|/verify|challenge", re.I)
_TITLE_RE = re.compile(r"<title[^>]*>(.*?)</title>", re.I | re.S)

_REDIRECT_TARGET_RE = re.compile(
    r"(?:location(?:\.href)?\s*=\s*|location\.(?:replace|assign)\(\s*|"
    r"http-equiv=[\"']?refresh[\"']?[^>]*?url=)[\"']?(https?://[^\"'>\s)]+|//[^\"'>\s)]+)",
    re.I,
)


def iri_to_uri(url: str) -> str:
    """把含中文路径/中文域名的 URL 转成 urllib 可用的 ASCII URL（保留已有的 %XX 转义）"""
    parts = urllib.parse.urlsplit(url.strip())
    host = parts.hostname or ""
    try:
        host_ascii = host.encode("idna").decode("ascii") if host else ""
    except UnicodeError:
        host_ascii = urllib.parse.quote(host)
    netloc = host_ascii
    if parts.port:
        netloc += f":{parts.port}"
    if parts.username:
        cred = urllib.parse.quote(parts.username)
        if parts.password:
            cred += ":" + urllib.parse.quote(parts.password)
        netloc = f"{cred}@{netloc}"
    path = urllib.parse.quote(parts.path, safe="/%:@!$&'()*+,;=-._~")
    query = urllib.parse.quote(parts.query, safe="=&%:/?+,;@!$'()*-._~")
    return urllib.parse.urlunsplit((parts.scheme, netloc, path or "/", query, ""))


def url_host(url: str) -> str:
    try:
        return (urllib.parse.urlsplit(url).hostname or "").lower().rstrip(".")
    except ValueError:
        return ""


def is_parked_host(host: str) -> bool:
    return bool(host) and bool(PARKED_HOST_RE.search(host))


class _RecordingRedirectHandler(urllib.request.HTTPRedirectHandler):
    """记录重定向链，即便跳转目标解析失败也能识别「跳到停放页」"""

    def __init__(self):
        super().__init__()
        self.chain: list[str] = []

    def redirect_request(self, req, fp, code, msg, headers, newurl):
        self.chain.append(newurl)
        try:
            newurl = iri_to_uri(newurl)
        except ValueError:
            pass
        return super().redirect_request(req, fp, code, msg, headers, newurl)


_SSL_CTX: ssl.SSLContext | None = None


def _ssl_context() -> ssl.SSLContext:
    """共享一个 SSL 上下文（每次新建都要重新加载 CA 证书，CPU 开销很大）"""
    global _SSL_CTX
    if _SSL_CTX is None:
        _SSL_CTX = ssl.create_default_context()
    return _SSL_CTX


def http_get(url: str, max_bytes: int, timeout: float = SPIDER_TIMEOUT) -> dict:
    """GET 请求，最多读取 max_bytes。返回 {status, final_url, chain, body}，网络异常向上抛出。"""
    handler = _RecordingRedirectHandler()
    opener = urllib.request.build_opener(handler, urllib.request.HTTPSHandler(context=_ssl_context()))
    req = urllib.request.Request(iri_to_uri(url), headers=SPIDER_HEADERS, method="GET")
    deadline = time.monotonic() + timeout * 2  # 防止「慢速滴流」响应拖住线程

    def read_limited(fp) -> bytes:
        chunks, total = [], 0
        while total < max_bytes and time.monotonic() < deadline:
            chunk = fp.read(min(16384, max_bytes - total))
            if not chunk:
                break
            chunks.append(chunk)
            total += len(chunk)
        return b"".join(chunks)

    try:
        with opener.open(req, timeout=timeout) as resp:
            body = read_limited(resp)
            return {"status": resp.status, "final_url": resp.geturl(), "chain": handler.chain, "body": body}
    except urllib.error.HTTPError as e:
        try:
            body = read_limited(e) if e.fp else b""
        except Exception:
            body = b""
        return {"status": e.code, "final_url": e.geturl() or url, "chain": handler.chain, "body": body}
    except Exception as e:
        e.redirect_chain = handler.chain  # type: ignore[attr-defined]
        raise


def decode_body(raw: bytes) -> str:
    for enc in ("utf-8-sig", "gb18030"):
        try:
            return raw.decode(enc)
        except UnicodeDecodeError:
            continue
    return raw.decode("latin-1", errors="replace")


def classify_dns_error(err: BaseException) -> tuple[str, str]:
    """只有 EAI_NONAME（域名不存在）才算 dead；EAI_AGAIN 等临时失败算 unknown"""
    if isinstance(err, socket.gaierror) and err.errno == socket.EAI_NONAME:
        return "dead", "dns_nxdomain"
    return "unknown", "dns_error"


def classify_exception(err: BaseException) -> tuple[str, str]:
    """网络异常一律 unknown，仅细分原因"""
    reason = err.reason if isinstance(err, urllib.error.URLError) else err
    chain = getattr(err, "redirect_chain", None) or []
    if any(is_parked_host(url_host(u)) for u in chain):
        return "dead", "parked_redirect"
    if isinstance(reason, (socket.timeout, TimeoutError)) or "timed out" in str(reason).lower():
        return "unknown", "timeout"
    if isinstance(reason, (ssl.SSLError, ssl.CertificateError)) or "ssl" in str(reason).lower():
        return "unknown", "tls_error"
    if isinstance(reason, ConnectionRefusedError):
        return "unknown", "conn_refused"
    if isinstance(reason, (ConnectionResetError, ConnectionAbortedError, http.client.RemoteDisconnected)):
        return "unknown", "conn_reset"
    if isinstance(reason, socket.gaierror):
        return "unknown", "dns_error"  # 重定向目标解析失败等，保守处理
    if isinstance(reason, OSError):
        return "unknown", "conn_error"
    return "unknown", "error"


def classify_http(status: int, final_url: str, chain: list[str], body: bytes) -> tuple[str, str]:
    """根据 HTTP 响应判定 ok / dead / unknown"""
    urls = list(chain) + [final_url]
    if any(is_parked_host(url_host(u)) for u in urls) or any(AD_REDIRECT_URL_RE.search(u) for u in urls):
        return "dead", "parked_redirect"
    text = decode_body(body[:HOMEPAGE_MAX_BYTES]).lower() if body else ""
    m_title = _TITLE_RE.search(text)
    title = m_title.group(1).strip() if m_title else ""
    if (any(m in text for m in CHALLENGE_BODY_MARKERS)
            or any(m in title for m in CHALLENGE_TITLE_MARKERS)
            or any(CHALLENGE_URL_RE.search(u.split("//", 1)[-1].partition("/")[2]) for u in urls)):
        return "unknown", "challenge"
    if status >= 400:
        return "unknown", f"http_{status}"
    if any(m.lower() in text for m in PARKED_BODY_MARKERS) or PARKED_BODY_RE.search(text):
        return "dead", "parked_page"
    for m in _REDIRECT_TARGET_RE.finditer(text):
        target = m.group(1)
        if target.startswith("//"):
            target = "http:" + target
        if is_parked_host(url_host(target)):
            return "dead", "parked_redirect"
    if not body:
        return "unknown", "empty_body"
    return "ok", f"http_{status}"


def lenient_json_loads(text: str):
    """宽松解析 TVBox 规则 JSON：BOM、// 与 /* */ 注释、非法 \\& 转义、尾随逗号、字符串内控制字符"""
    text = text.lstrip("\ufeff")
    out: list[str] = []
    i, n = 0, len(text)
    in_str = False
    while i < n:
        c = text[i]
        if in_str:
            if c == "\\":
                nxt = text[i + 1] if i + 1 < n else ""
                if nxt and nxt in '"\\/bfnrtu':
                    out.append(c + nxt)
                    i += 2
                    continue
                out.append("\\\\")  # 非法转义（如 \&）当作字面反斜杠
                i += 1
                continue
            if c == '"':
                in_str = False
            out.append(c)
            i += 1
            continue
        if c == '"':
            in_str = True
            out.append(c)
            i += 1
            continue
        if c == "/" and i + 1 < n and text[i + 1] == "/":
            j = text.find("\n", i)
            i = n if j < 0 else j
            continue
        if c == "/" and i + 1 < n and text[i + 1] == "*":
            j = text.find("*/", i + 2)
            i = n if j < 0 else j + 2
            continue
        out.append(c)
        i += 1
    cleaned = re.sub(r",(\s*[}\]])", r"\1", "".join(out))
    return json.loads(cleaned, strict=False)


def strip_js_comments(text: str) -> str:
    """粗略去除 JS 注释（跳过字符串字面量，保证 'https://' 不被误删）"""
    out: list[str] = []
    i, n = 0, len(text)
    quote = ""
    while i < n:
        c = text[i]
        if quote:
            out.append(c)
            if c == "\\" and i + 1 < n:
                out.append(text[i + 1])
                i += 2
                continue
            if c == quote or (c == "\n" and quote != "`"):
                quote = ""
            i += 1
            continue
        if c in "'\"`":
            quote = c
            out.append(c)
            i += 1
            continue
        if c == "/" and i + 1 < n and text[i + 1] == "/":
            j = text.find("\n", i)
            i = n if j < 0 else j
            continue
        if c == "/" and i + 1 < n and text[i + 1] == "*":
            j = text.find("*/", i + 2)
            i = n if j < 0 else j + 2
            continue
        out.append(c)
        i += 1
    return "".join(out)


_HTTP_URL_RE = re.compile(r"https?://[^\s\"'`<>{}\\|^#$]+", re.I)


def _homepage_from(url: str) -> str:
    m = _HTTP_URL_RE.search(url or "")
    if not m:
        return ""
    found = m.group(0)
    parts = urllib.parse.urlsplit(found)
    if not parts.hostname:
        return ""
    return found


def xbpq_homepage(rule) -> str:
    """XBPQ 规则：取 主页url，没有则用 分类url 的 scheme+host"""
    if not isinstance(rule, dict):
        return ""
    home = _homepage_from(str(rule.get("主页url") or "").strip())
    if home:
        return home
    cate = _homepage_from(str(rule.get("分类url") or "").strip())
    if cate:
        p = urllib.parse.urlsplit(cate)
        return f"{p.scheme}://{p.netloc}/"
    return ""


_JS_HOST_RE = re.compile(r"\bhost\s*:\s*(['\"`])\s*(https?://[^'\"`\s]+)\s*\1", re.I)
_JS_URL_FIELD_RE = re.compile(r"\b(?:host|url|homeUrl)\s*:\s*['\"`]\s*(https?://[^'\"`\s]+)", re.I)


def drpy_homepage(js_text: str) -> str:
    """drpy 规则：host:'https://…'，否则 host/url 字段中第一个绝对地址"""
    code = strip_js_comments(js_text)
    m = _JS_HOST_RE.search(code) or _JS_URL_FIELD_RE.search(code)
    if not m:
        return ""
    url = m.group(m.lastindex or 1)
    p = urllib.parse.urlsplit(url)
    if not p.hostname:
        return ""
    return url if "{" not in url else f"{p.scheme}://{p.netloc}/"


def looks_like_html(text: str) -> bool:
    head = text.lstrip()[:512].lower()
    return head.startswith("<!doctype html") or head.startswith("<html") or "<head" in head[:200]


def direct_github_url(url: str) -> str:
    """gh-proxy 等代理地址还原为 raw.githubusercontent.com 直链，用于二次确认规则 404"""
    if url_host(url) == "raw.githubusercontent.com":
        return ""
    m = re.search(r"(?:https?://|/)(raw\.githubusercontent\.com/.+)$", url)
    return f"https://{m.group(1)}" if m else ""


def spider_kind(site: dict) -> str:
    """返回 xbpq / drpy / ''（不检查）"""
    if site.get("type") != 3:
        return ""
    api = str(site.get("api") or "")
    ext = site.get("ext")
    if not isinstance(ext, str) or not ext.strip().startswith(("http://", "https://")):
        return ""
    if api == "csp_XBPQ":
        return "xbpq"
    if "drpy" in api.lower() and api.lower().split("?")[0].endswith(".js"):
        return "drpy"
    return ""


def _fetch_rule_once(url: str) -> tuple[str, str, str]:
    """返回 (state, payload, reason)：state=body 时 payload 是正文；否则 state 为 dead/unknown"""
    try:
        r = http_get(url, RULE_MAX_BYTES)
    except Exception as e:
        st, rs = classify_exception(e)
        return "unknown", "", f"rule_{rs}"
    if r["status"] in (404, 410):
        return "dead", "", f"rule_http_{r['status']}"
    if r["status"] >= 400:
        return "unknown", "", f"rule_http_{r['status']}"
    return "body", decode_body(r["body"]), ""


def fetch_rule(ext_url: str, kind: str) -> tuple[str, str, str]:
    """下载并解析规则文件，返回 (state, homepage, reason)。
    state: host（拿到主页地址）/ nohost（解析成功但无法确定主页，保持不动）/ dead / unknown。
    经代理下载判定为 dead 时，再用 GitHub 直链确认一次，避免代理故障导致误删。"""

    def parse(text: str) -> tuple[str, str, str]:
        if not text.strip():
            return "dead", "", "rule_empty"
        if looks_like_html(text):
            return "unknown", "", "rule_html"  # 代理错误页之类，不能据此判死
        if kind == "xbpq":
            try:
                rule = lenient_json_loads(text)
            except ValueError:
                return "dead", "", "rule_unparsable"
            if not isinstance(rule, dict):
                return "dead", "", "rule_unparsable"
            home = xbpq_homepage(rule)
        else:
            if "rule" not in text and "host" not in text:
                return "dead", "", "rule_unparsable"
            home = drpy_homepage(text)
        if not home:
            return "nohost", "", "no_host"
        return "host", home, ""

    st, body, reason = _fetch_rule_once(ext_url)
    result = parse(body) if st == "body" else (st, "", reason)
    if result[0] in ("dead", "unknown"):
        direct = direct_github_url(ext_url)
        if direct:
            st2, body2, reason2 = _fetch_rule_once(direct)
            result2 = parse(body2) if st2 == "body" else (st2, "", reason2)
            if result2[0] in ("host", "nohost"):
                return result2
            if result[0] == "dead" and result2[0] != "dead":
                return result2  # 直链无法确认，降级为 unknown
            if result[0] == "unknown" and result2[0] == "dead":
                return result2  # 代理不通但直链确认 404
    return result


def resolve_host(host: str) -> tuple[str, str] | None:
    """DNS 检查：None 表示可解析；NXDOMAIN 会间隔 1 秒复查一次"""
    try:
        host_ascii = host.encode("idna").decode("ascii")
    except UnicodeError:
        host_ascii = host
    for attempt in range(2):
        try:
            socket.getaddrinfo(host_ascii, 443, type=socket.SOCK_STREAM)
            return None
        except socket.gaierror as e:
            st = classify_dns_error(e)
            if st[0] != "dead" or attempt == 1:
                return st
            time.sleep(1.0)
        except (UnicodeError, ValueError):
            return "unknown", "dns_error"
    return "unknown", "dns_error"


def dns_is_reliable() -> bool:
    """对照组：知名域名应能解析，否则本轮的 NXDOMAIN 结论不可信"""
    good = 0
    for h in ("github.com", "www.baidu.com", "www.cloudflare.com"):
        try:
            socket.getaddrinfo(h, 443, type=socket.SOCK_STREAM)
            good += 1
        except socket.gaierror as e:
            if e.errno == socket.EAI_NONAME:
                return False  # 解析器把真实存在的域名报成 NXDOMAIN
        except OSError:
            pass
    return good >= 2


def http_is_reliable() -> bool:
    """对照组：知名网站至少一个能正常返回，否则本轮出口网络有问题"""
    for url in ("https://www.baidu.com/", "https://github.com/", "https://www.cloudflare.com/"):
        try:
            if http_get(url, 1024)["status"] < 500:
                return True
        except Exception:
            continue
    return False


def check_homepage(url: str) -> tuple[str, str]:
    host = url_host(url)
    if not host:
        return "unknown", "bad_url"
    if not re.fullmatch(r"[\d.]+|\[?[0-9a-f:]+\]?", host):
        dns = resolve_host(host)
        if dns is not None:
            return dns
    try:
        r = http_get(url, HOMEPAGE_MAX_BYTES)
    except Exception as e:
        return classify_exception(e)
    return classify_http(r["status"], r["final_url"], r["chain"], r["body"])


def site_state_ids(sites: list) -> dict[int, str]:
    """state 的 key：站点 key；底座里 key 重复时用 key@ext 区分"""
    counts: dict[str, int] = {}
    for s in sites:
        if isinstance(s, dict):
            k = str(s.get("key") or s.get("name") or "")
            counts[k] = counts.get(k, 0) + 1
    ids: dict[int, str] = {}
    for s in sites:
        if isinstance(s, dict):
            k = str(s.get("key") or s.get("name") or "")
            ids[id(s)] = k if counts[k] == 1 else f"{k}@{s.get('ext', '')}"
    return ids


def run_spider_checks(sites: list) -> tuple[dict[int, tuple[str, str]], dict]:
    """并发检查所有可检查的 type=3 站点，返回 ({id(site): (status, reason)}, 统计信息)"""
    t0 = time.monotonic()
    deadline = t0 + SPIDER_BUDGET
    targets = [(s, spider_kind(s)) for s in sites if isinstance(s, dict) and spider_kind(s)]
    results: dict[int, tuple[str, str]] = {}
    stats = {"dns_reliable": True, "budget_exceeded": False}
    if not targets:
        return results, stats

    _ssl_context()  # 在线程启动前初始化，避免并发重复创建
    dns_ok = dns_is_reliable()
    stats["dns_reliable"] = dns_ok
    stats["http_reliable"] = http_is_reliable()

    def run_phase(fn, keys: list) -> dict:
        out: dict = {}
        ex = concurrent.futures.ThreadPoolExecutor(max_workers=SPIDER_WORKERS)
        futs = {ex.submit(fn, k): k for k in keys}
        remaining = max(0.0, deadline - time.monotonic())
        done, not_done = concurrent.futures.wait(futs, timeout=remaining)
        for f in done:
            try:
                out[futs[f]] = f.result()
            except Exception:
                out[futs[f]] = None
        if not_done:
            stats["budget_exceeded"] = True
        ex.shutdown(wait=False, cancel_futures=True)
        return out

    # 阶段 1：下载规则文件（按 URL 去重）
    rule_keys = sorted({(s["ext"].strip(), kind) for s, kind in targets})
    rule_res = run_phase(lambda k: fetch_rule(k[0], k[1]), rule_keys)

    # 阶段 2：检查站点主页（按 URL 去重）
    homepages = sorted({r[1] for r in rule_res.values() if r and r[0] == "host"})
    home_res = run_phase(check_homepage, homepages)

    for s, kind in targets:
        r = rule_res.get((s["ext"].strip(), kind))
        if r is None:
            results[id(s)] = ("unchecked", "budget", "")
            continue
        state, home, reason = r
        if state in ("dead", "unknown"):
            results[id(s)] = (state, reason)
        elif state == "nohost":
            results[id(s)] = ("skip", reason)
        else:
            h = home_res.get(home)
            if h is None:
                results[id(s)] = ("unchecked", "budget")
            elif h == ("dead", "dns_nxdomain") and not dns_ok:
                results[id(s)] = ("unknown", "dns_unreliable")
            else:
                results[id(s)] = h
        s_home = home if state == "host" else ""
        results[id(s)] = results[id(s)] + (s_home,)
    stats["elapsed_s"] = round(time.monotonic() - t0, 1)
    stats["rule_files"] = len(rule_keys)
    stats["homepages"] = len(homepages)
    return results, stats


def load_health_state(path: str) -> dict:
    try:
        with open(path, encoding="utf-8") as f:
            data = json.load(f)
        if isinstance(data, dict) and isinstance(data.get("sites"), dict):
            return data
    except (OSError, ValueError):
        pass
    return {"version": 1, "sites": {}}


def update_health_state(state: dict, sites: list, results: dict, today: str, stats: dict) -> tuple[set[int], dict]:
    """根据本轮结果更新持久化状态，返回 (应剔除站点的 id 集合, summary)"""
    ids = site_state_ids(sites)
    old = state.get("sites", {})
    new: dict[str, dict] = {}
    checked = [r for r in results.values() if r[0] in ("ok", "dead", "unknown")]
    bad = sum(1 for r in checked if r[0] in ("dead", "unknown"))
    unknown = sum(1 for r in checked if r[0] == "unknown")
    bad_ratio = bad / len(checked) if checked else 0.0
    unknown_ratio = unknown / len(checked) if checked else 0.0
    # 「上一轮 ok 的站点」本轮变坏的比例：底座里本来就有大量死站，整体异常比例天然很高，
    # 用上一轮 ok 的站点作对照组更能区分「网络故障」与「站点真的死了」
    prev_ok = [r for s in sites if isinstance(s, dict) and id(s) in results
               and old.get(ids[id(s)], {}).get("status") == "ok"
               for r in [results[id(s)]] if r[0] in ("ok", "dead", "unknown")]
    prev_ok_bad_ratio = (sum(1 for r in prev_ok if r[0] != "ok") / len(prev_ok)) if len(prev_ok) >= 5 else None
    valve_reasons = []
    if checked and not stats.get("dns_reliable", True):
        valve_reasons.append("对照域名 DNS 解析失败")
    if checked and not stats.get("http_reliable", True):
        valve_reasons.append("对照网站 HTTP 不可达")
    if checked and unknown_ratio > SPIDER_VALVE_RATIO:
        valve_reasons.append(f"unknown 比例 {unknown_ratio:.0%}")
    if checked and bad_ratio > SPIDER_VALVE_RATIO and (prev_ok_bad_ratio is None or prev_ok_bad_ratio > 0.5):
        valve_reasons.append(f"dead+unknown 比例 {bad_ratio:.0%}"
                             + (f"，上轮 ok 的站点 {prev_ok_bad_ratio:.0%} 变坏" if prev_ok_bad_ratio is not None else ""))
    valve = bool(valve_reasons)

    drop_ids: set[int] = set()
    counts: dict[str, int] = {}
    reasons: dict[str, int] = {}
    dropped_list, pending_list = [], []
    for s in sites:
        if not isinstance(s, dict) or id(s) not in results:
            continue
        sid = ids[id(s)]
        status, reason, home = results[id(s)]
        prev = old.get(sid, {})
        e = {
            "name": str(s.get("name", "")).strip(),
            "api": s.get("api", ""),
            "ext": s.get("ext", ""),
            "homepage": home or prev.get("homepage", ""),
            "status": status,
            "reason": reason,
            "consecutive_dead": int(prev.get("consecutive_dead", 0)),
            "consecutive_ok": int(prev.get("consecutive_ok", 0)),
            "dropped": bool(prev.get("dropped", False)),
            "first_seen": prev.get("first_seen", today),
            "last_seen": today,
            "last_dead_date": prev.get("last_dead_date", ""),
        }
        if status == "ok":
            if prev.get("last_ok_date") != today:
                e["consecutive_ok"] += 1
            e["last_ok_date"] = today
            e["consecutive_dead"] = 0
            e["dropped"] = False  # 恢复后重新加入
        elif status == "dead":
            e["consecutive_ok"] = 0
            if not valve and e["last_dead_date"] != today:  # 同一天重复运行不累计
                e["consecutive_dead"] += 1
                e["last_dead_date"] = today
        elif status == "unknown":
            e["consecutive_ok"] = 0
            if not e["dropped"]:
                e["consecutive_dead"] = 0  # 不确定结果打断连续 dead 计数
        elif status == "skip":
            e["consecutive_dead"] = 0
            e["dropped"] = False  # 规则已无法确定主页：按要求保持原样，不再剔除
        # unchecked（超出时间预算）：保持计数与剔除状态不变
        if not e["dropped"] and not valve and status == "dead" and e["consecutive_dead"] >= SPIDER_DROP_AFTER:
            e["dropped"] = True
            e["dropped_date"] = today
        if e["dropped"]:
            e.setdefault("dropped_date", prev.get("dropped_date", today))
            drop_ids.add(id(s))
            dropped_list.append({"key": sid, "name": e["name"], "reason": reason,
                                 "status": status, "since": e["dropped_date"]})
        elif status == "dead":
            pending_list.append({"key": sid, "name": e["name"], "reason": reason,
                                 "consecutive_dead": e["consecutive_dead"]})
        e["last_ok_date"] = e.get("last_ok_date", prev.get("last_ok_date", ""))
        new[sid] = e
        counts[status] = counts.get(status, 0) + 1
        reasons[f"{status}:{reason}"] = reasons.get(f"{status}:{reason}", 0) + 1

    summary = {
        "date": today,
        "checked": len(checked),
        "counts": dict(sorted(counts.items())),
        "reasons": dict(sorted(reasons.items(), key=lambda kv: (-kv[1], kv[0]))),
        "bad_ratio": round(bad_ratio, 3),
        "unknown_ratio": round(unknown_ratio, 3),
        "prev_ok_bad_ratio": None if prev_ok_bad_ratio is None else round(prev_ok_bad_ratio, 3),
        "safety_valve": valve,
        "safety_valve_reasons": valve_reasons,
        "dns_reliable": stats.get("dns_reliable", True),
        "http_reliable": stats.get("http_reliable", True),
        "budget_exceeded": stats.get("budget_exceeded", False),
        "elapsed_s": stats.get("elapsed_s", 0),
        "dropped": dropped_list,
        "pending_dead": pending_list,
    }
    state["version"] = 1
    state["sites"] = dict(sorted(new.items()))  # 自动裁剪已不在底座里的站点
    state["summary"] = summary
    return drop_ids, summary


def apply_spider_health(base_cfg: dict, today: str) -> dict[int, int]:
    """检查底座 type=3 站点、更新 site_health.json 并剔除连续 dead 的站点；返回排序用的健康等级"""
    sites = base_cfg.get("sites", [])
    path = os.path.join(OUTPUT_DIR, "site_health.json")
    state = load_health_state(path)
    print(f"[INFO] 正在检查 {sum(1 for s in sites if isinstance(s, dict) and spider_kind(s))} 个 type=3 爬虫站 "
          f"(workers={SPIDER_WORKERS}, timeout={SPIDER_TIMEOUT}s, budget={SPIDER_BUDGET:.0f}s)...")
    results, stats = run_spider_checks(sites)
    drop_ids, summary = update_health_state(state, sites, results, today, stats)

    print(f"[INFO] 爬虫站检查完成，耗时 {summary['elapsed_s']}s，结果: {summary['counts']}"
          f"{' (超出时间预算)' if summary['budget_exceeded'] else ''}")
    for k, v in summary["reasons"].items():
        print(f"       {k}: {v}")
    if summary["safety_valve"]:
        print(f"[WARN] 安全阀触发（{'；'.join(summary['safety_valve_reasons'])}），本轮不累计 dead、不新增剔除")
    if summary["pending_dead"]:
        print(f"[INFO] 首次/未满 {SPIDER_DROP_AFTER} 天判定 dead（暂不剔除）: {len(summary['pending_dead'])} 个")
    print(f"[INFO] 剔除失效爬虫站 {len(summary['dropped'])} 个:")
    for d in summary["dropped"]:
        print(f"       - {d['name']} ({d['key']}): {d['reason']} [自 {d['since']}]")

    os.makedirs(OUTPUT_DIR, exist_ok=True)
    with open(path, "w", encoding="utf-8") as f:
        json.dump(state, f, ensure_ascii=False, indent=2)

    base_cfg["sites"] = [s for s in sites if id(s) not in drop_ids]
    rank_of = {"ok": 0, "skip": 1, "unchecked": 1, "unknown": 2, "dead": 3}
    return {sid: rank_of.get(r[0], 1) for sid, r in results.items()}


def resolve_rel_url(val: str, base_url: str) -> str:
    """将 ./ 开头的相对路径转为基于原配置 URL 的绝对路径，保留 ;md5; 等后缀"""
    if not isinstance(val, str) or not val.startswith("./"):
        return val
    if ";" in val:
        path_part, rest = val.split(";", 1)
        return f"{urllib.parse.urljoin(base_url, path_part)};{rest}"
    return urllib.parse.urljoin(base_url, val)


def fix_relative_paths(cfg: dict, base_url: str) -> dict:
    """修复从第三方仓库拷贝过来的 ./ 相对路径，确保托管到 Gitee 后 spider/drpy/XBPQ 全部正常加载"""
    if isinstance(cfg.get("spider"), str):
        cfg["spider"] = resolve_rel_url(cfg["spider"], base_url)
    if isinstance(cfg.get("wallpaper"), str):
        cfg["wallpaper"] = resolve_rel_url(cfg["wallpaper"], base_url)
    for s in cfg.get("sites", []):
        if not isinstance(s, dict):
            continue
        for key in ("api", "ext", "jar"):
            if isinstance(s.get(key), str):
                s[key] = resolve_rel_url(s[key], base_url)
        # 修复部分 CMS 采集站 api 尾部带 ?ac=list 导致 OK影视 搜索拼接 ?wd= 失败的问题
        if s.get("type") in (0, 1) and isinstance(s.get("api"), str):
            s["api"] = re.sub(r"\?ac=list$", "", s["api"])
    return cfg


def build_all_in_one_tvbox(noimank_urls: list[dict], custom_lives: list[dict], today: str = "") -> dict:
    """以主力点播线路为底座，注入每日测活 IPTV 直播源，并跨仓补充测活后的优质 CMS 采集站"""
    base_cfg = None
    base_name = ""
    extra_cms_candidates: list[dict] = []
    seen_apis: set[str] = set()

    # 拉取前 8 条线路，选第一条成功解析且含 sites 的作为主力底座，其余提取 type=0/1 通用采集站
    for idx, entry in enumerate(noimank_urls[:8]):
        url = entry.get("url", "")
        name = entry.get("name", f"线路{idx+1}")
        if not url.startswith(("http://", "https://")):
            continue
        cfg = fetch_json_safe(url, timeout=10.0)
        if not cfg or not isinstance(cfg.get("sites"), list) or not cfg["sites"]:
            continue
        if base_cfg is None:
            base_cfg = fix_relative_paths(cfg, url)
            base_name = name
            for s in base_cfg["sites"]:
                if isinstance(s, dict) and s.get("api"):
                    seen_apis.add(str(s["api"]))
            print(f"[INFO] 选定主力点播底座: {base_name} (含 {len(base_cfg['sites'])} 个站点，已修复相对路径)")
        else:
            for s in cfg["sites"]:
                if not isinstance(s, dict):
                    continue
                if s.get("type") in (0, 1):
                    api = str(s.get("api", ""))
                    if api.startswith(("http://", "https://")) and api not in seen_apis:
                        seen_apis.add(api)
                        extra_cms_candidates.append(s)

    if base_cfg is None:
        base_cfg = {
            "spider": "",
            "wallpaper": "https://tuapi.eees.cc/api.php?category=fengjing&type=302",
            "sites": [],
            "parses": [],
            "flags": ["youku", "qq", "iqiyi", "qiyi", "letv", "sohu", "tudou", "pptv", "mgtv", "wasu"],
        }

    # 检查底座里的 type=3 爬虫站（XBPQ / drpy），剔除连续多日确定已死的站点
    health_rank: dict[int, int] = {}
    if SPIDER_CHECK and base_cfg.get("sites"):
        if not today:
            today = datetime.now(timezone(timedelta(hours=8))).strftime("%Y-%m-%d")
        health_rank = apply_spider_health(base_cfg, today)

    # 并发测活跨仓提取的 CMS 采集站，只保留响应最快的前 5 个（避免过多采集站拖慢或污染搜索）
    if extra_cms_candidates:
        print(f"[INFO] 正在测活 {len(extra_cms_candidates)} 个跨仓 CMS 采集站...")
        valid_cms: list[tuple[float, dict]] = []
        with concurrent.futures.ThreadPoolExecutor(max_workers=16) as ex:
            for res in ex.map(check_cms_site, extra_cms_candidates[:40]):
                if res is not None:
                    valid_cms.append(res)
        valid_cms.sort(key=lambda x: x[0])
        top_cms = [s for _, s in valid_cms[:5]]
        print(f"[INFO] 跨仓 CMS 测活通过 {len(valid_cms)} 个，优选并入 {len(top_cms)} 个")
        base_cfg["sites"] = list(base_cfg.get("sites", [])) + top_cms

    # 过滤掉依赖VIP解析、容易播不了的「官源」站点，并对剩余站点按「弹幕优先 > 4K/口碑直连站 > 普通站」重排
    def site_priority(s: dict) -> int:
        name = str(s.get("name", ""))
        upper = name.upper()
        # 屏蔽公告/配置/豆瓣推荐/直播类站点参与搜索，避免搜出无关内容
        if any(k in name for k in ("自用", "公告", "配置", "推送", "豆瓣", "说明", "免责", "直播", "音乐", "听书", "相声", "戏曲", "短剧")):
            s["searchable"] = 0
            s["quickSearch"] = 0
            return 90
        if "弹幕" in name or "彈幕" in name:
            return 0
        if any(k in name or k in upper for k in ("4K", "秒播", "网飞", "低端", "瓜子", "厂长", "闪电")):
            return 1
        if s.get("type") in (0, 1):
            return 3
        return 2

    raw_sites = [
        s for s in base_cfg.get("sites", [])
        if isinstance(s, dict) and "官源" not in str(s.get("name", ""))
    ]
    # 同一优先级内：本轮检查 ok 的爬虫站 > 未检查 > unknown；type=0/1 站点等级恒为 0，相对顺序不变
    raw_sites.sort(key=lambda s: (site_priority(s), health_rank.get(id(s), 0) if s.get("type") == 3 else 0))
    base_cfg["sites"] = raw_sites

    # 将自建每日测活 IPTV 直播源置顶注入 lives
    orig_lives = base_cfg.get("lives") if isinstance(base_cfg.get("lives"), list) else []
    base_cfg["lives"] = custom_lives + orig_lives
    return base_cfg


def update_iptv(now_str: str) -> int:
    """拉取、测活并写出 live.m3u / live.txt，返回写入的直播源条数"""
    raw_items: list[tuple[str, str, str]] = []
    for src in IPTV_SOURCES:
        print(f"[INFO] 正在拉取: {src}")
        text = fetch_text(src)
        if not text:
            continue
        if "#EXTM3U" in text[:200] or src.endswith(".m3u"):
            parsed = parse_m3u(text, src)
        else:
            parsed = parse_txt(text, src)
        print(f"       解析到 {len(parsed)} 条记录")
        raw_items.extend(parsed)

    # 去重（按 URL 去重，并限制同一频道名的候选数量）
    seen_urls = set()
    channel_counts: dict[str, int] = {}
    candidates: list[tuple[str, str, str]] = []
    for grp, name, url in raw_items:
        if not eligible_live_url(url) or url in seen_urls:
            continue
        seen_urls.add(url)
        # 优先保留央视/卫视/体育/港澳台
        if channel_counts.get(name, 0) >= MAX_PER_CHANNEL * 2:
            continue
        channel_counts[name] = channel_counts.get(name, 0) + 1
        candidates.append((grp, name, url))

    print(f"[INFO] 去重后候选总数: {len(candidates)}")

    # 排序：央视 > 卫视 > 台湾 > 港澳 > 体育 > 影视轮播 > 其他
    candidates.sort(key=lambda x: live_sort_key(x[0], x[1]))

    # 限制测活上限，避免 CI 超时
    to_check = candidates[: MAX_TOTAL_CHANNELS * 3]

    valid_items: list[tuple[str, str, str]] = []
    if ENABLE_CHECK and to_check:
        print(f"[INFO] 正在并发测活 {len(to_check)} 条源 (timeout={CHECK_TIMEOUT}s)...")
        t0 = time.time()
        with concurrent.futures.ThreadPoolExecutor(max_workers=MAX_WORKERS) as ex:
            for res in ex.map(check_url, to_check):
                if res is not None:
                    valid_items.append(res)
        print(f"[INFO] 测活完成，耗时 {time.time() - t0:.1f}s，有效源: {len(valid_items)} 条")
    else:
        valid_items = to_check

    # 如果测活结果太少（例如云端网络限制），降级保留前 MAX_TOTAL_CHANNELS 条候选源
    if len(valid_items) < 20 and candidates:
        print("[WARN] 有效源过少，回退使用未测活的精选候选源")
        valid_items = candidates

    # 控制每个频道最多保留 MAX_PER_CHANNEL 条，且总数不超过 MAX_TOTAL_CHANNELS
    final_items = diverse_live_lines(valid_items, MAX_TOTAL_CHANNELS)
    write_iptv(final_items, now_str)
    return len(final_items)


def write_iptv(final_items: list[tuple[str, str, str]], now_str: str) -> None:
    # 1. 生成 live.m3u
    m3u_lines = [
        f'#EXTM3U x-tvg-url="{LIVE_PUBLIC_BASE}/epg/pp.xml"',
        f"# 自动更新于 {now_str} (CST) | 共 {len(final_items)} 条有效源",
    ]
    for grp, name, url in final_items:
        m3u_lines.append(f'#EXTINF:-1 group-title="{grp}",{name}')
        m3u_lines.append(url)
    with open(os.path.join(OUTPUT_DIR, "live.m3u"), "w", encoding="utf-8") as f:
        f.write("\n".join(m3u_lines) + "\n")

    # 2. 生成 live.txt（影视仓/TVBox 通用格式）
    txt_lines = [f"更新时间,{now_str}"]
    grouped: dict[str, list[tuple[str, str]]] = {}
    for grp, name, url in final_items:
        grouped.setdefault(grp, []).append((name, url))
    for grp, chs in grouped.items():
        txt_lines.append(f"{grp},#genre#")
        for name, url in chs:
            txt_lines.append(f"{name},{url}")
    with open(os.path.join(OUTPUT_DIR, "live.txt"), "w", encoding="utf-8") as f:
        f.write("\n".join(txt_lines) + "\n")

def main():
    tz_cn = timezone(timedelta(hours=8))
    now_str = datetime.now(tz_cn).strftime("%Y-%m-%d %H:%M:%S")
    today = HEALTH_TODAY or now_str[:10]
    print(f"=== 开始更新 IPTV & TVBox 源 ({now_str} CST) ===")
    os.makedirs(OUTPUT_DIR, exist_ok=True)

    if ONLY_TVBOX:
        print("[INFO] ONLY_TVBOX=1：跳过 IPTV 拉取与测活，仅生成 TVBox 配置")
        live_count = 0
    else:
        live_count = update_iptv(now_str)

    # 3. 拉取 noimank 点播多仓列表
    noimank_urls = []
    for noimank_src in (
        "https://gitlab.com/noimank/tvbox/-/raw/main/tvboxmuti.json",
        "https://gh-proxy.com/https://raw.githubusercontent.com/noimank/tvbox/main/tvboxmuti.json",
    ):
        parsed_noimank = fetch_json_safe(noimank_src, timeout=12.0)
        if parsed_noimank and isinstance(parsed_noimank.get("urls"), list) and parsed_noimank["urls"]:
            noimank_urls = parsed_noimank["urls"]
            print(f"[INFO] 成功拉取 noimank 点播多仓，共 {len(noimank_urls)} 条线路")
            break

    if not noimank_urls:
        noimank_urls = [
            {"url": "https://gh-proxy.com/raw.githubusercontent.com/yw88075/tvbox/main/yw.json", "name": "🎬 心魔在线"},
            {"url": "http://www.饭太硬.cc/tv", "name": "🎬 饭太硬推荐"},
            {"url": "http://pandown.pro/tvbox/tvbox.json", "name": "🎬 巧计线路"},
            {"url": "http://tv.nxog.top/m/", "name": "🎬 欧歌4K"},
        ]

    # 4. 生成 tvbox.json（全能主力单仓：主力点播底座 + 跨仓测活优选CMS + 每日测活IPTV直播置顶）
    custom_lives = [
        {
            "name": f"每日自动更新IPTV ({now_str[:10]})",
            "type": 0,
            "url": f"{LIVE_PUBLIC_BASE}/live.txt",
            "playerType": 1,
            "ua": "okhttp/3.15",
            "epg": f"{LIVE_PUBLIC_BASE}/epg/?ch={{name}}&date={{date}}",
            "logo": f"{LIVE_PUBLIC_BASE}/epg/logo/{{name}}.png",
        },
        {
            "name": "每日自动更新IPTV (M3U)",
            "type": 0,
            "url": f"{LIVE_PUBLIC_BASE}/live.m3u",
            "playerType": 1,
        },
    ]
    tvbox_single = build_all_in_one_tvbox(noimank_urls, custom_lives, today)
    with open(os.path.join(OUTPUT_DIR, "tvbox.json"), "w", encoding="utf-8") as f:
        json.dump(tvbox_single, f, ensure_ascii=False, indent=2)

    # 5. 生成 tvbox_multi.json（全能主力仓置顶，其余 noimank 线路作为备用）
    tvbox_multi = {
        "urls": [
            {
                "url": f"{LIVE_PUBLIC_BASE}/tvbox.json",
                "name": f"🌟 全能主力仓 (点播+每日IPTV {now_str[:10]})",
            }
        ]
        + noimank_urls
    }
    with open(os.path.join(OUTPUT_DIR, "tvbox_multi.json"), "w", encoding="utf-8") as f:
        json.dump(tvbox_multi, f, ensure_ascii=False, indent=2)

    print(f"=== 全部生成完成！共写入 {live_count} 条直播源到 {OUTPUT_DIR}/ ===")


def _selftest() -> None:
    """离线自测分类器与状态机：SELFTEST=1 python3 update_sources.py"""
    nx = socket.gaierror(socket.EAI_NONAME, "Name or service not known")
    assert classify_dns_error(nx) == ("dead", "dns_nxdomain")
    assert classify_dns_error(socket.gaierror(socket.EAI_AGAIN, "Temporary failure")) == ("unknown", "dns_error")
    assert classify_exception(urllib.error.URLError(nx))[0] == "unknown"  # 未经 resolve_host 的 gaierror 不判死

    assert classify_exception(urllib.error.URLError(TimeoutError("timed out"))) == ("unknown", "timeout")
    assert classify_exception(socket.timeout("timed out")) == ("unknown", "timeout")
    assert classify_exception(urllib.error.URLError(ConnectionRefusedError(61, "refused"))) == ("unknown", "conn_refused")
    assert classify_exception(ConnectionResetError(54, "reset")) == ("unknown", "conn_reset")
    assert classify_exception(urllib.error.URLError(ssl.SSLError(1, "handshake failure")))[0] == "unknown"

    def http(status: int, body: str, final: str = "https://a.example/", chain=None):
        return classify_http(status, final, chain or [], body.encode("utf-8"))

    # An API host's root path is often 404 while the site works (网易公版影像), so never dead.
    assert http(404, "<h1>404 Not Found</h1>") == ("unknown", "http_404")
    assert http(410, "gone") == ("unknown", "http_410")
    for code in (403, 429, 500, 502, 503, 521):
        assert http(code, "error")[0] == "unknown", code
    cf = "<html><head><title>Just a moment...</title></head><body>/cdn-cgi/challenge-platform/</body></html>"
    assert http(403, cf) == ("unknown", "challenge")
    assert http(503, cf) == ("unknown", "challenge")
    assert http(200, "<title>Attention Required! | Cloudflare</title>") == ("unknown", "challenge")
    assert http(200, "<title>人机验证</title>") == ("unknown", "challenge")
    assert http(200, "<title>x</title>", final="https://a.example/WAF/VERIFY/CAPTCHA?x=1")[0] == "unknown"

    assert http(200, '<script>window.onload=function(){window.location.href="/lander"}</script>')[0] == "dead"
    assert http(200, "<title>Loading...</title><script>window.location.replace("
                     "'https://a.example/?ch=1&js=eyJhbGciOiJIUzI1NiIs&sid=1');</script>")[0] == "dead"
    assert http(200, "<h1>[a.example] is for sale</h1>")[0] == "dead"
    assert http(200, "<p>本域名出售，联系 QQ</p>")[0] == "dead"
    assert http(200, '<script src="https://assets.abovedomains.com/javascript/forsale.min.js"></script>')[0] == "dead"
    assert http(200, "welcome", final="https://gotowww.aipages.dev/8d/?a.example",
                chain=["https://gotowww.aipages.dev/8d/?a.example"]) == ("dead", "parked_redirect")
    assert http(200, "x", final="http://ww547.a.example/?tkn=1", chain=["http://ww547.a.example/?tkn=1"])[0] == "dead"
    assert http(200, "x", final="https://sedo.com/search/details/?domain=a.example")[0] == "dead"
    assert http(200, "x", final="https://ads.example/go/3115960?subid1=a.example")[0] == "dead"
    assert http(200, '<meta http-equiv="refresh" content="0;url=https://www.dan.com/buy-domain/a.example">')[0] == "dead"
    assert classify_exception(type("E", (Exception,), {"redirect_chain": ["https://www.hugedomains.com/x"]})())[0] == "dead"

    normal = "<html><head><title>某某影视 - 免费在线观看</title><script src='/js/recaptcha-helper.js'></script></head></html>"
    assert http(200, normal) == ("ok", "http_200")
    assert http(200, "<title>Loading...</title><div>加载中</div>") == ("ok", "http_200")  # 仅 Loading 不判死
    assert http(200, "")[0] == "unknown"

    rule = lenient_json_loads('\ufeff{\n // 注释\n "站名": "x", "主页url": "https://h.example/", '
                              '"数组": "a\\&b", "分类url": "https://c.example/t/{cateId}",\n}')
    assert xbpq_homepage(rule) == "https://h.example/" and rule["数组"] == "a\\&b"
    assert xbpq_homepage({"分类url": "https://c.example:8080/t/{cateId}/{catePg}.html"}) == "https://c.example:8080/"
    assert xbpq_homepage({"主页url": ""}) == ""
    js = "// host:'https://old.example',\nvar rule={\n  // host:'https://older.example',\n  host:'https://new.example', url:'/t/fyclass'}"
    assert drpy_homepage(js) == "https://new.example"
    assert drpy_homepage('var rule={title:"t",host:"http://d.example/",}') == "http://d.example/"
    assert drpy_homepage("var rule={url:'https://u.example/list/fyclass'}") == "https://u.example/list/fyclass"
    assert drpy_homepage("var rule={host:'',url:'/x'}") == ""
    assert direct_github_url("https://gh-proxy.com/raw.githubusercontent.com/a/b/main/x.json") == \
        "https://raw.githubusercontent.com/a/b/main/x.json"
    assert spider_kind({"type": 3, "api": "csp_XBPQ", "ext": "https://x/a.json"}) == "xbpq"
    assert spider_kind({"type": 3, "api": "https://x/drpy2.min.js", "ext": "https://x/a.js"}) == "drpy"
    assert spider_kind({"type": 3, "api": "csp_AppYsV2", "ext": "https://x/v2/"}) == ""
    assert spider_kind({"type": 3, "api": "csp_Push", "ext": "https://x/token.txt"}) == ""
    assert spider_kind({"type": 1, "api": "https://x/api.php/provide/vod/"}) == ""

    # 直播源：画面与频道名不符的地址按 (host, path) 精确排除（忽略查询参数），同主机的真频道保留
    assert not eligible_live_url("http://107.150.60.122/live/cctv13hd.m3u8")  # 实际是电视购物
    assert eligible_live_url("http://107.150.60.122/live/gswshd.m3u8")       # 真·甘肃卫视
    assert not eligible_live_url("http://206.187.210.30/sf/yt.php?l=1&type=play&id=dyjc")  # 广告画面
    assert not eligible_live_url("http://198.204.228.26/live/cctv1hd.m3u8")
    assert eligible_live_url("http://198.204.228.26/live/cctv15hd.m3u8")
    assert not eligible_live_url("http://a.example/%6Cive/cctv13hd.m3u8".replace("a.example", "107.150.60.122"))
    assert not eligible_live_url("ftp://107.150.60.122/live/cctv13hd.m3u8")
    assert not eligible_live_url("http://[::1/live/x.m3u8")
    # 测活：.m3u8 地址返回 200 但内容不是播放列表 → 视为失效
    assert looks_like_playlist("http://a.example/x.M3U8?token=1") and not looks_like_playlist("http://a.example/live/1")
    assert playlist_head_ok(b"\xef\xbb\xbf\n#EXTM3U\n#EXT-X-VERSION:3", "application/vnd.apple.mpegurl")
    assert playlist_head_ok(b"", "application/vnd.apple.mpegurl")      # 暂无内容：不误杀
    assert playlist_head_ok(b"G\x00\x00@", "video/mp2t")             # 直接推流
    assert not playlist_head_ok(b"<html><h1>404 Not Found</h1>", "text/html")
    assert not playlist_head_ok(b'{"code":403,"msg":"forbidden"}', "application/json")

    # 状态机：连续 2 个不同日期 dead 才剔除；同日重跑不累计；unknown 打断；ok 恢复；安全阀；裁剪
    a = {"key": "a", "name": "A", "type": 3, "api": "csp_XBPQ", "ext": "https://x/a.json"}
    b = {"key": "b", "name": "B", "type": 3, "api": "csp_XBPQ", "ext": "https://x/b.json"}
    c = {"key": "c", "name": "C", "type": 3, "api": "csp_XBPQ", "ext": "https://x/c.json"}
    sites = [a, b, c]
    st = {"version": 1, "sites": {"gone": {"status": "dead"}}}
    ok_stats = {"dns_reliable": True}

    def run(day, ra, rb, rc, stats=ok_stats):
        res = {id(a): ra + ("",), id(b): rb + ("",), id(c): rc + ("",)}
        drop, summ = update_health_state(st, sites, res, day, stats)
        return {s["key"] for s in sites if id(s) in drop}, summ

    D, U, O = ("dead", "dns_nxdomain"), ("unknown", "timeout"), ("ok", "http_200")
    dropped, summ = run("2026-01-01", D, D, O)
    assert dropped == set() and "gone" not in st["sites"] and st["sites"]["a"]["consecutive_dead"] == 1
    dropped, _ = run("2026-01-01", D, D, O)  # 同一天重跑
    assert dropped == set() and st["sites"]["a"]["consecutive_dead"] == 1
    dropped, _ = run("2026-01-02", D, U, O)
    assert dropped == {"a"} and st["sites"]["b"]["consecutive_dead"] == 0
    dropped, _ = run("2026-01-03", U, D, O)  # 已剔除的站点 unknown 时保持剔除
    assert dropped == {"a"}
    dropped, _ = run("2026-01-04", O, D, O)  # a 恢复
    assert dropped == {"b"} and st["sites"]["a"]["dropped"] is False and st["sites"]["a"]["consecutive_dead"] == 0
    st2_before = json.dumps(st["sites"]["c"])
    dropped, summ = run("2026-01-05", D, D, D, {"dns_reliable": False})  # 安全阀：DNS 不可信
    assert summ["safety_valve"] and dropped == {"b"} and st["sites"]["a"]["consecutive_dead"] == 0
    assert json.loads(st2_before)["consecutive_dead"] == 0
    dropped, summ = run("2026-01-06", D, U, O)  # 2/3 异常 < 85%，不触发安全阀
    assert not summ["safety_valve"] and st["sites"]["a"]["consecutive_dead"] == 1
    dropped, summ = run("2026-01-07", D, U, U)  # 全部异常且无足够对照组 → 安全阀，a 不累计
    assert summ["safety_valve"] and st["sites"]["a"]["consecutive_dead"] == 1 and dropped == {"b"}
    dropped, summ = run("2026-01-08", U, U, U)  # unknown > 85%
    assert summ["safety_valve"]
    res_budget = {id(a): ("unchecked", "budget", ""), id(b): O + ("",), id(c): O + ("",)}
    update_health_state(st, sites, res_budget, "2026-01-09", ok_stats)  # 超预算未检查：不报错、不改计数
    assert st["sites"]["a"]["status"] == "unchecked"
    print("SELFTEST OK")


if __name__ == "__main__":
    if os.environ.get("SELFTEST"):
        _selftest()
    else:
        main()
