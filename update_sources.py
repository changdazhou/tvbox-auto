#!/usr/bin/env python3
"""
TVBox / 影视仓 自动源聚合与检测脚本
功能：
1. 从多个开源 IPTV 仓库拉取最新直播源（M3U / TXT）
2. 解析、去重、按频道分类（央视、卫视、地方/港澳台、其他）
3. 并发快速测活，剔除失效链接，控制单文件体积 < 900KB（适配 Gitee Raw 直链免登录限制）
4. 生成 live.m3u、live.txt、tvbox.json（单仓）和 tvbox_multi.json（多仓，整合 noimank/tvbox）
"""

import concurrent.futures
import json
import os
import re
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
MAX_PER_CHANNEL = int(os.environ.get("MAX_PER_CHANNEL", "3"))
MAX_TOTAL_CHANNELS = int(os.environ.get("MAX_TOTAL_CHANNELS", "600"))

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


def build_all_in_one_tvbox(noimank_urls: list[dict], custom_lives: list[dict]) -> dict:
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
    raw_sites.sort(key=site_priority)
    base_cfg["sites"] = raw_sites

    # 将自建每日测活 IPTV 直播源置顶注入 lives
    orig_lives = base_cfg.get("lives") if isinstance(base_cfg.get("lives"), list) else []
    base_cfg["lives"] = custom_lives + orig_lives
    return base_cfg


def main():
    tz_cn = timezone(timedelta(hours=8))
    now_str = datetime.now(tz_cn).strftime("%Y-%m-%d %H:%M:%S")
    print(f"=== 开始更新 IPTV & TVBox 源 ({now_str} CST) ===")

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
        if url in seen_urls:
            continue
        seen_urls.add(url)
        # 优先保留央视/卫视/体育/港澳台
        if channel_counts.get(name, 0) >= MAX_PER_CHANNEL * 2:
            continue
        channel_counts[name] = channel_counts.get(name, 0) + 1
        candidates.append((grp, name, url))

    print(f"[INFO] 去重后候选总数: {len(candidates)}")

    # 排序：央视 > 卫视 > 台湾 > 港澳 > 体育 > 影视轮播 > 其他
    group_order = {"央视": 0, "卫视": 1, "台湾": 2, "港澳": 3, "体育": 4, "影视轮播": 5}
    candidates.sort(key=lambda x: (group_order.get(x[0], 99), x[1]))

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
        valid_items = candidates[:MAX_TOTAL_CHANNELS]

    # 控制每个频道最多保留 MAX_PER_CHANNEL 条，且总数不超过 MAX_TOTAL_CHANNELS
    final_items: list[tuple[str, str, str]] = []
    final_counts: dict[str, int] = {}
    for grp, name, url in valid_items:
        if final_counts.get(name, 0) >= MAX_PER_CHANNEL:
            continue
        final_counts[name] = final_counts.get(name, 0) + 1
        final_items.append((grp, name, url))
        if len(final_items) >= MAX_TOTAL_CHANNELS:
            break

    final_items.sort(key=lambda x: (group_order.get(x[0], 99), x[0], x[1]))

    os.makedirs("output", exist_ok=True)

    # 1. 生成 live.m3u
    m3u_lines = [
        '#EXTM3U x-tvg-url="https://epg.112114.xyz/pp.xml"',
        f"# 自动更新于 {now_str} (CST) | 共 {len(final_items)} 条有效源",
    ]
    for grp, name, url in final_items:
        m3u_lines.append(f'#EXTINF:-1 group-title="{grp}",{name}')
        m3u_lines.append(url)
    with open("output/live.m3u", "w", encoding="utf-8") as f:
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
    with open("output/live.txt", "w", encoding="utf-8") as f:
        f.write("\n".join(txt_lines) + "\n")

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
    gh_raw = "https://raw.githubusercontent.com/changdazhou/tvbox-auto/main/output"
    custom_lives = [
        {
            "name": f"每日自动更新IPTV ({now_str[:10]})",
            "type": 0,
            "url": f"https://gh-proxy.com/{gh_raw}/live.txt",
            "playerType": 1,
            "ua": "okhttp/3.15",
            "epg": "https://epg.112114.xyz/?ch={name}&date={date}",
            "logo": "https://epg.112114.xyz/logo/{name}.png",
        },
        {
            "name": "每日自动更新IPTV (CDN备用)",
            "type": 0,
            "url": "https://cdn.jsdelivr.net/gh/changdazhou/tvbox-auto@main/output/live.txt",
            "playerType": 1,
            "ua": "okhttp/3.15",
            "epg": "https://epg.112114.xyz/?ch={name}&date={date}",
            "logo": "https://epg.112114.xyz/logo/{name}.png",
        },
        {
            "name": "每日自动更新IPTV (M3U)",
            "type": 0,
            "url": f"https://gh-proxy.com/{gh_raw}/live.m3u",
            "playerType": 1,
        },
    ]
    tvbox_single = build_all_in_one_tvbox(noimank_urls, custom_lives)
    with open("output/tvbox.json", "w", encoding="utf-8") as f:
        json.dump(tvbox_single, f, ensure_ascii=False, indent=2)

    # 5. 生成 tvbox_multi.json（全能主力仓置顶，其余 noimank 线路作为备用）
    tvbox_multi = {
        "urls": [
            {
                "url": f"{GITEE_RAW_BASE}/output/tvbox.json",
                "name": f"🌟 全能主力仓 (点播+每日IPTV {now_str[:10]})",
            }
        ]
        + noimank_urls
    }
    with open("output/tvbox_multi.json", "w", encoding="utf-8") as f:
        json.dump(tvbox_multi, f, ensure_ascii=False, indent=2)

    print(f"=== 全部生成完成！共写入 {len(final_items)} 条直播源到 output/ ===")


if __name__ == "__main__":
    main()
