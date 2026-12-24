#!/usr/bin/env python3
"""
广东三网 + 贵州三网 4K IPTV 自动抓取与兜底聚合脚本

1. 从 blog.cqshushu.com/multicast-iptv 抓取广东、贵州（电信/移动/联通/广电）存活组播代理源
2. 从活跃公开源拉取全国 4K、广东/贵州地方台及央视/卫视兜底源
3. 生成分运营商文件（m3u/、txt/）、纯 4K 聚合（4k-all）及一站式总表（gd-gz-all）
4. 自动更新 README.md 状态表
"""

from __future__ import annotations

import argparse
import base64
import json
import os
import re
import sys
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timedelta, timezone
from html import unescape
from urllib.parse import quote, urlparse

import requests
from Crypto.Cipher import AES
from Crypto.Util.Padding import pad

BEIJING_TZ = timezone(timedelta(hours=8))

# ================= 配置区域 =================
TARGET_PROVINCES = ["广东", "贵州"]
TARGET_CARRIERS = ("电信", "移动", "联通", "广电")

MULTICAST_SOURCE_URL = "https://blog.cqshushu.com/multicast-iptv"
CQSHUSHU_AES_KEY = b"cQshuShu88888888"

EPG_URL = "http://epg.51zmt.top:8000/e.xml.gz"
TVG_LOGO_BASE_URL = "https://gcore.jsdelivr.net/gh/taksssss/tv/icon/"

FALLBACK_M3U_SOURCES = [
    (
        "vbskycn-ipv4",
        "https://raw.githubusercontent.com/vbskycn/iptv/master/tv/iptv4.m3u",
    ),
    (
        "CCSH-IPTV",
        "https://raw.githubusercontent.com/CCSH/IPTV/main/live.m3u",
    ),
    (
        "kimwang-lite",
        "https://raw.githubusercontent.com/kimwang1978/collect-txt/main/bbxx365_lite.m3u",
    ),
    (
        "IPTV2026",
        "https://raw.githubusercontent.com/jiandantv/IPTV2026/main/live.m3u",
    ),
    (
        "lemonTV-migu",
        "https://raw.githubusercontent.com/jia070310/lemonTV/main/iptv-fe.m3u",
    ),
]

RE_4K = re.compile(r"(4K|2160|UHD|超高清)", re.IGNORECASE)
RE_GD_LOCAL = re.compile(
    r"(广东|广州|深圳|佛山|东莞|珠海|惠州|中山|汕头|江门|湛江|茂名|肇庆|梅州|汕尾|河源|阳江|清远|潮州|揭阳|云浮|珠江|岭南|南方卫视|大湾区|嘉佳卡通)",
    re.IGNORECASE,
)
RE_GZ_LOCAL = re.compile(
    r"(贵州|贵阳|遵义|六盘水|安顺|毕节|铜仁|黔东南|黔南|黔西南)",
    re.IGNORECASE,
)
RE_HKTW = re.compile(
    r"(翡翠|明珠|凤凰|TVB|无线|香港|澳门|澳视|HOY|Viu|RTHK|东森|中天|民视|纬来|三立|台视|中视|华视|年代|公视|HBO|美亚|星卫|龙祥)",
    re.IGNORECASE,
)
RE_CCTV = re.compile(r"(CCTV|央视|CGTN|风云|怀旧剧场|第一剧场|世界地理|兵器科技|高尔夫)", re.IGNORECASE)
RE_WEISHI = re.compile(r"卫视", re.IGNORECASE)

USER_AGENT = (
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
    "AppleWebKit/537.36 (KHTML, like Gecko) "
    "Chrome/124.0.0.0 Safari/537.36"
)

MAX_LOG_BYTES = 256 * 1024
KEEP_LOG_BYTES = 128 * 1024
# ============================================


def _now_beijing_str() -> str:
    return datetime.now(BEIJING_TZ).strftime("%Y-%m-%d %H:%M:%S")


def _log_event(msg: str) -> None:
    """事件驱动轻量日志：本机 Windows 下写入 E:\\BuildCache\\iptv-4k-gd-gz\\updater.log（限容 256KB）。"""
    print(msg)
    if sys.platform != "win32" or not os.path.isdir(r"E:\BuildCache"):
        return
    try:
        log_dir = r"E:\BuildCache\iptv-4k-gd-gz"
        os.makedirs(log_dir, exist_ok=True)
        log_path = os.path.join(log_dir, "updater.log")
        line = f"[{_now_beijing_str()}] {msg}\n"
        with open(log_path, "a", encoding="utf-8") as f:
            f.write(line)
        if os.path.getsize(log_path) > MAX_LOG_BYTES:
            with open(log_path, "rb") as f:
                f.seek(-KEEP_LOG_BYTES, os.SEEK_END)
                tail = f.read()
            nl = tail.find(b"\n")
            if nl != -1:
                tail = tail[nl + 1 :]
            with open(log_path, "wb") as f:
                f.write(tail)
    except OSError:
        pass


def _strip_html(raw: str) -> str:
    no_tags = re.sub(r"<[^>]+>", "", raw)
    return unescape(no_tags).replace("\xa0", " ").strip()


def _parse_site_datetime(value: str) -> datetime | None:
    s = (value or "").strip()
    if not s:
        return None
    for fmt in ("%Y-%m-%d %H:%M:%S", "%Y-%m-%d %H:%M"):
        try:
            return datetime.strptime(s, fmt)
        except ValueError:
            continue
    return None


def _encrypt_token(raw_token: str) -> str:
    cipher = AES.new(CQSHUSHU_AES_KEY, AES.MODE_ECB)
    encrypted = cipher.encrypt(pad(raw_token.encode("utf-8"), AES.block_size))
    return base64.b64encode(encrypted).decode("utf-8")


def _extract_ajax_config(html: str) -> dict | None:
    m = re.search(
        r"var\s+multicastIptvAjax\s*=\s*(\{.*?\});",
        html,
        flags=re.IGNORECASE | re.DOTALL,
    )
    if not m:
        return None
    try:
        return json.loads(m.group(1))
    except Exception:
        return None


def _extract_region_code_map(html: str) -> dict[str, str]:
    code_map: dict[str, str] = {}
    m = re.search(
        r'<select\s+name="region"[^>]*>(.*?)</select>',
        html,
        flags=re.IGNORECASE | re.DOTALL,
    )
    if not m:
        return code_map
    for code, name in re.findall(
        r'<option\s+value="([^"]*)"\s*[^>]*>(.*?)</option>',
        m.group(1),
        flags=re.IGNORECASE | re.DOTALL,
    ):
        code = code.strip()
        if code:
            code_map[_strip_html(name)] = code
    return code_map


def _parse_rows_from_html_fragment(fragment_html: str) -> list[dict]:
    rows = re.findall(r"<tr[^>]*>(.*?)</tr>", fragment_html, flags=re.IGNORECASE | re.DOTALL)
    result = []
    for row_html in rows:
        ip_match = re.search(
            r'<a[^>]*class="[^"]*ip-link[^"]*"[^>]*data-p="([^"]+)"[^>]*>\s*([0-9]+\.[0-9]+\.[0-9]+\.[0-9]+:[0-9]+)\s*</a>',
            row_html,
            flags=re.IGNORECASE | re.DOTALL,
        )
        if not ip_match:
            continue
        tds = re.findall(r"<td[^>]*>(.*?)</td>", row_html, flags=re.IGNORECASE | re.DOTALL)
        if len(tds) < 6:
            continue
        result.append(
            {
                "p_token": ip_match.group(1).strip(),
                "host": ip_match.group(2).strip(),
                "type": _strip_html(tds[2]),
                "online_time": _strip_html(tds[3]),
                "update_time": _strip_html(tds[4]),
                "status": _strip_html(tds[5]),
            }
        )
    return result


def fetch_region_rows_by_ajax(province: str, limit: int = 20, max_pages: int = 20) -> list[dict]:
    session = requests.Session()
    session.headers.update({"User-Agent": USER_AGENT})
    try:
        home_resp = session.get(MULTICAST_SOURCE_URL, timeout=15)
        home_resp.raise_for_status()
    except Exception as e:
        _log_event(f"[-] [{province}] 访问组播源页面失败: {e}")
        return []

    home_html = home_resp.text
    ajax_cfg = _extract_ajax_config(home_html)
    code_map = _extract_region_code_map(home_html)
    region_code = code_map.get(province)
    if not ajax_cfg or not region_code:
        _log_event(f"[-] [{province}] 页面未找到 Ajax 配置或 region code。")
        return []

    all_rows: list[dict] = []
    seen_tokens: set[str] = set()
    empty_page_hits = 0

    for page_num in range(1, max_pages + 1):
        payload = {
            "action": "multicast_iptv_ajax",
            "action_type": "list",
            "page_num": page_num,
            "limit": limit,
            "region": region_code,
            "search": "",
            "nonce": ajax_cfg.get("nonce", ""),
            "token": _encrypt_token(ajax_cfg.get("token", "")),
        }
        try:
            resp = session.post(ajax_cfg.get("ajaxUrl", ""), data=payload, timeout=15)
            resp.raise_for_status()
            data = resp.json()
        except Exception as e:
            _log_event(f"[-] [{province}] Ajax 第{page_num}页请求失败: {e}")
            break
        if not data.get("success"):
            break

        rows = _parse_rows_from_html_fragment(data.get("data", {}).get("html", ""))
        if not rows:
            empty_page_hits += 1
            if empty_page_hits >= 2:
                break
            continue

        empty_page_hits = 0
        for row in rows:
            token = row.get("p_token")
            if not token or token in seen_tokens:
                continue
            seen_tokens.add(token)
            all_rows.append(row)

    _log_event(f"[*] [{province}] cqshushu 全分页合计 {len(all_rows)} 条服务器。")
    return all_rows


def parse_s_token(detail_html: str) -> str | None:
    m = re.search(r'data-s="([^"]+)"', detail_html, flags=re.IGNORECASE | re.DOTALL)
    if m:
        return m.group(1)
    m = re.search(r'href="[^"]*[?&]s=([^"&]+)', detail_html, flags=re.IGNORECASE | re.DOTALL)
    if m:
        return m.group(1)
    return None


def parse_channel_lines(channels_html: str) -> list[tuple[str, str]]:
    channels: list[tuple[str, str]] = []
    for row_html in re.findall(r"<tr[^>]*>(.*?)</tr>", channels_html, flags=re.IGNORECASE | re.DOTALL):
        tds = re.findall(r"<td[^>]*>(.*?)</td>", row_html, flags=re.IGNORECASE | re.DOTALL)
        if len(tds) < 3:
            continue
        name = _strip_html(tds[1])
        play_url = _strip_html(tds[2])
        if not name or not play_url:
            continue
        if not re.search(r"(https?://|rtp/|udp/|igmp/)", play_url, flags=re.IGNORECASE):
            continue
        channels.append((name, play_url))
    return channels


def normalize_group_title(raw_type: str, province: str) -> str:
    text = (raw_type or "").strip()
    if "|" in text:
        text = text.split("|")[-1].strip()
    for carrier in TARGET_CARRIERS:
        if carrier in text:
            return f"{province}{carrier}"
    return province


def fetch_cqshushu_province(
    province: str,
    max_per_carrier: int = 5,
    max_pages: int = 20,
    max_age_hours: int = 24,
) -> tuple[dict[str, list[list[tuple[str, str]]]], str]:
    rows = fetch_region_rows_by_ajax(province, limit=20, max_pages=max_pages)
    if not rows:
        return {}, "list_empty"

    now_dt = datetime.now(BEIJING_TZ).replace(tzinfo=None)

    def _is_usable_status(status: str) -> bool:
        return ("新上线" in status) or ("存活" in status)

    def _is_recent_update(row: dict) -> bool:
        dt = _parse_site_datetime(row.get("update_time", "")) or _parse_site_datetime(
            row.get("online_time", "")
        )
        if not dt:
            return False
        age_hours = (now_dt - dt).total_seconds() / 3600.0
        return age_hours <= max_age_hours

    def _status_rank(status: str) -> int:
        return 2 if "新上线" in status else 1

    def _pick_many(rows_pool: list[dict], carrier: str, limit: int) -> list[dict]:
        carrier_rows = [
            r
            for r in rows_pool
            if carrier in r.get("type", "")
            and _is_usable_status(r.get("status", ""))
            and _is_recent_update(r)
        ]
        if not carrier_rows or limit <= 0:
            return []

        def _sort_key(row: dict):
            dt = _parse_site_datetime(row.get("update_time", "")) or _parse_site_datetime(
                row.get("online_time", "")
            )
            return (_status_rank(row.get("status", "")), dt.timestamp() if dt else 0.0)

        carrier_rows.sort(key=_sort_key, reverse=True)
        picked, seen = [], set()
        for row in carrier_rows:
            token = row.get("p_token")
            if not token or token in seen:
                continue
            seen.add(token)
            picked.append(row)
            if len(picked) >= limit:
                break
        return picked

    selected_rows: list[dict] = []
    selected_tokens: set[str] = set()
    for carrier in TARGET_CARRIERS:
        for row in _pick_many(rows, carrier, max_per_carrier):
            token = row.get("p_token")
            if token and token not in selected_tokens:
                selected_rows.append(row)
                selected_tokens.add(token)

    if not selected_rows:
        for row in rows:
            if _is_usable_status(row.get("status", "")) and _is_recent_update(row):
                selected_rows = [row]
                break

    if not selected_rows:
        _log_event(f"[*] [{province}] 当前无 <= {max_age_hours}h 存活组播代理源。")
        return {}, "no_recent_alive"

    session = requests.Session()
    session.headers.update({"User-Agent": USER_AGENT})
    try:
        home_resp = session.get(MULTICAST_SOURCE_URL, timeout=15)
        home_resp.raise_for_status()
    except Exception as e:
        _log_event(f"[-] [{province}] 获取详情 token 失败: {e}")
        return {}, "home_error"

    ajax_cfg = _extract_ajax_config(home_resp.text)
    if not ajax_cfg:
        return {}, "ajax_cfg_missing"
    token_plain = ajax_cfg.get("token", "")

    group_to_sources: dict[str, list[list[tuple[str, str]]]] = {}
    for picked in selected_rows:
        group_title = normalize_group_title(picked.get("type", ""), province)
        try:
            detail_resp = session.post(
                ajax_cfg.get("ajaxUrl", ""),
                data={
                    "action": "multicast_iptv_ajax",
                    "action_type": "detail",
                    "p": picked.get("p_token", ""),
                    "nonce": ajax_cfg.get("nonce", ""),
                    "token": _encrypt_token(token_plain),
                },
                timeout=15,
            )
            detail_resp.raise_for_status()
            detail_json = detail_resp.json()
            detail_html = detail_json.get("data", {}).get("html", "")
            token_plain = detail_json.get("data", {}).get("new_token", token_plain)
            s_token = parse_s_token(detail_html)
            if not s_token:
                continue

            channels_resp = session.post(
                ajax_cfg.get("ajaxUrl", ""),
                data={
                    "action": "multicast_iptv_ajax",
                    "action_type": "channels",
                    "s": s_token,
                    "nonce": ajax_cfg.get("nonce", ""),
                    "token": _encrypt_token(token_plain),
                },
                timeout=15,
            )
            channels_resp.raise_for_status()
            channels_html = channels_resp.json().get("data", {}).get("html", "")
            ch_list = parse_channel_lines(channels_html)
        except Exception as e:
            _log_event(f"[-] [{province}] 拉取单条源频道失败: {e}")
            continue

        if not ch_list:
            continue
        seen_urls: set[str] = set()
        deduped: list[tuple[str, str]] = []
        for name, url in ch_list:
            if url in seen_urls:
                continue
            seen_urls.add(url)
            deduped.append((name, url))
        if deduped:
            group_to_sources.setdefault(group_title, []).append(deduped)

    if not group_to_sources:
        return {}, "channel_lines_empty"

    summary = ", ".join(f"{k}:{len(v)}条" for k, v in sorted(group_to_sources.items()))
    _log_event(f"[+] [{province}] 成功提取组播源: {summary}")
    return group_to_sources, "ok"


def parse_m3u_content(text: str) -> list[dict]:
    """解析标准 M3U 文本，返回 [{name, group, logo, url}]。"""
    items: list[dict] = []
    current_meta: dict | None = None
    for raw_line in text.splitlines():
        line = raw_line.strip()
        if not line:
            continue
        if line.startswith("#EXTINF"):
            group_m = re.search(r'group-title="([^"]*)"', line)
            logo_m = re.search(r'tvg-logo="([^"]*)"', line)
            name = line.rsplit(",", 1)[-1].strip() if "," in line else ""
            current_meta = {
                "name": name,
                "group": group_m.group(1).strip() if group_m else "",
                "logo": logo_m.group(1).strip() if logo_m else "",
            }
        elif not line.startswith("#") and current_meta is not None:
            if line.startswith(("http://", "https://", "rtmp://", "rtsp://", "rtp://", "udp://")):
                items.append(
                    {
                        "name": current_meta["name"] or "未知频道",
                        "group": current_meta["group"],
                        "logo": current_meta["logo"],
                        "url": line,
                    }
                )
            current_meta = None
    return items


def fetch_fallback_sources() -> list[dict]:
    """拉取活跃公开兜底 M3U 源并按 URL 去重。"""
    session = requests.Session()
    session.headers.update({"User-Agent": USER_AGENT})
    all_items: list[dict] = []
    seen_urls: set[str] = set()

    for label, url in FALLBACK_M3U_SOURCES:
        try:
            resp = session.get(url, timeout=20)
            resp.raise_for_status()
            parsed = parse_m3u_content(resp.text)
            added = 0
            for item in parsed:
                u = item["url"]
                if u in seen_urls:
                    continue
                seen_urls.add(u)
                item["source"] = label
                all_items.append(item)
                added += 1
            _log_event(f"[+] 兜底源 [{label}] 拉取成功: 新增 {added} 条频道。")
        except Exception as e:
            _log_event(f"[-] 兜底源 [{label}] 拉取失败: {e}")

    return all_items


def build_tvg_logo_url(channel_name: str) -> str:
    safe_name = quote(channel_name.strip(), safe="")
    return f"{TVG_LOGO_BASE_URL}{safe_name}.png"


def _normalize_channel_key(name: str) -> str:
    """归一化频道名用于去重和备用线路归类（保留 4K 标记，忽略空格/短横线/高清等后缀）。"""
    s = name.strip().upper()
    s = re.sub(r"\[[^\]]*\]|\([^)]*\)|（[^）]*）", "", s)
    s = re.sub(r"[\s\-_]+", "", s)
    s = re.sub(r"(高清|超清|标清|HD|FHD|备用\d*)$", "", s)
    return s or name.strip().upper()


def _url_host_key(url: str) -> str:
    try:
        return (urlparse(url).hostname or url).lower()
    except Exception:
        return url.lower()


def probe_stream(url: str, timeout: float = 3.0) -> tuple[bool, float]:
    """探测单条直播流是否存活并测量首包响应耗时（毫秒）。"""
    if not url.startswith(("http://", "https://")):
        return False, float("inf")
    t0 = time.monotonic()
    resp = None
    try:
        connect_timeout = min(2.5, timeout)
        resp = requests.get(
            url,
            stream=True,
            timeout=(connect_timeout, timeout),
            headers={"User-Agent": USER_AGENT},
            allow_redirects=True,
        )
        if resp.status_code not in (200, 206):
            return False, float("inf")
        ctype = (resp.headers.get("Content-Type") or "").lower()
        if "text/html" in ctype:
            return False, float("inf")

        data = b""
        for chunk in resp.iter_content(chunk_size=8192):
            if chunk:
                data += chunk
                if len(data) >= 32768 or (time.monotonic() - t0) >= timeout:
                    break

        if not data:
            return False, float("inf")
        head_lower = data[:512].lstrip().lower()
        if head_lower.startswith((b"<!doctype html", b"<html", b"<head", b"<body")):
            return False, float("inf")
        if b"#extm3u" in head_lower:
            if (b"#extinf" not in head_lower) and (b"#ext-x-stream-inf" not in head_lower):
                return False, float("inf")
        elif len(data) < 128:
            return False, float("inf")

        latency_ms = round((time.monotonic() - t0) * 1000.0, 1)
        return True, latency_ms
    except Exception:
        return False, float("inf")
    finally:
        if resp is not None:
            try:
                resp.close()
            except Exception:
                pass


def probe_urls_concurrent(
    urls: list[str],
    timeout: float = 3.0,
    max_workers: int = 36,
) -> dict[str, tuple[bool, float]]:
    """并发测活/测速去重后的 URL 列表，返回 {url: (alive, latency_ms)}。"""
    unique_urls = list(dict.fromkeys(urls))
    if not unique_urls:
        return {}
    _log_event(f"[*] 开始并发测活测速：{len(unique_urls)} 条候选线路（并发 {max_workers}，超时 {timeout}s）...")
    t_start = time.monotonic()
    results: dict[str, tuple[bool, float]] = {}
    with ThreadPoolExecutor(max_workers=max_workers) as pool:
        future_map = {pool.submit(probe_stream, u, timeout): u for u in unique_urls}
        for fut in as_completed(future_map):
            u = future_map[fut]
            try:
                results[u] = fut.result()
            except Exception:
                results[u] = (False, float("inf"))
    alive_cnt = sum(1 for ok, _ in results.values() if ok)
    cost = time.monotonic() - t_start
    _log_event(f"[+] 测活完成：存活 {alive_cnt}/{len(unique_urls)} 条，耗时 {cost:.1f}s。")
    return results


def probe_multicast_proxy(ch_list: list[tuple[str, str]], timeout: float = 3.0) -> tuple[bool, float]:
    """对单条组播代理抽样测活（最多 3 个频道），避免高频请求压垮单代理 IP。"""
    sample_urls = [u for _, u in ch_list[:3]]
    latencies: list[float] = []
    for u in sample_urls:
        ok, ms = probe_stream(u, timeout=timeout)
        if ok:
            latencies.append(ms)
    if latencies:
        return True, round(sum(latencies) / len(latencies), 1)
    return False, float("inf")


def cap_per_channel(
    items: list[dict],
    max_per_name: int = 5,
    probe_results: dict[str, tuple[bool, float]] | None = None,
    fallback_when_all_dead: int = 2,
) -> list[dict]:
    """按归一化频道名筛选备用线路：URL 严格去重，按测活耗时优先排序并优先不同主机/IP。"""
    buckets: dict[str, list[dict]] = {}
    order: list[str] = []
    seen_urls: set[str] = set()

    for item in items:
        url = item["url"]
        if url in seen_urls:
            continue
        seen_urls.add(url)
        key = _normalize_channel_key(item.get("base_name") or item["name"])
        if key not in buckets:
            buckets[key] = []
            order.append(key)
        buckets[key].append(item)

    def _pick_host_diverse(cands: list[dict], limit: int) -> list[dict]:
        picked: list[dict] = []
        used_hosts: set[str] = set()
        leftovers: list[dict] = []
        for it in cands:
            host = _url_host_key(it["url"])
            if host not in used_hosts:
                used_hosts.add(host)
                picked.append(it)
                if len(picked) >= limit:
                    break
            else:
                leftovers.append(it)
        if len(picked) < limit:
            picked.extend(leftovers[: limit - len(picked)])
        return picked

    result: list[dict] = []
    for key in order:
        candidates = buckets[key]
        if probe_results is not None:
            alive_cands = [
                it for it in candidates if probe_results.get(it["url"], (False, float("inf")))[0]
            ]
            if alive_cands:
                alive_cands.sort(key=lambda it: probe_results[it["url"]][1])
                result.extend(_pick_host_diverse(alive_cands, max_per_name))
            elif fallback_when_all_dead > 0:
                # 避免海外 GitHub Actions 节点因国内地域限制误删国内可用源，保留少量兜底
                result.extend(_pick_host_diverse(candidates, min(fallback_when_all_dead, max_per_name)))
        else:
            result.extend(_pick_host_diverse(candidates, max_per_name))
    return result


def write_playlist_pair(
    m3u_path: str,
    txt_path: str,
    grouped_entries: list[tuple[str, list[dict]]],
) -> int:
    """将 [(group_title, [{name, url, logo?}])] 同时输出为 .m3u 和 .txt，返回总频道数。"""
    m3u_lines = [f'#EXTM3U x-tvg-url="{EPG_URL}"']
    txt_lines: list[str] = []
    total = 0

    for group_title, entries in grouped_entries:
        if not entries:
            continue
        txt_lines.append(f"{group_title},#genre#")
        for item in entries:
            name = item["name"]
            base_name = item.get("base_name") or name
            url = item["url"]
            logo = item.get("logo") or build_tvg_logo_url(base_name)
            m3u_lines.append(
                f'#EXTINF:-1 tvg-id="{base_name}" tvg-name="{base_name}" tvg-logo="{logo}" group-title="{group_title}",{name}'
            )
            m3u_lines.append(url)
            txt_lines.append(f"{name},{url}")
            total += 1

    with open(m3u_path, "w", encoding="utf-8") as fm:
        fm.write("\n".join(m3u_lines) + "\n")
    with open(txt_path, "w", encoding="utf-8") as ft:
        ft.write("\n".join(txt_lines) + "\n")
    return total


def clear_dir_by_ext(directory: str, ext: str) -> None:
    if not os.path.isdir(directory):
        return
    for fn in os.listdir(directory):
        if fn.endswith(ext):
            try:
                os.remove(os.path.join(directory, fn))
            except OSError:
                pass


def update_readme(
    repo_root: str,
    file_stats: list[tuple[str, int, str]],
    multicast_summary: dict[str, int],
    probe_summary: tuple[int, int] | None = None,
) -> None:
    readme_path = os.path.join(repo_root, "README.md")
    updated_at = _now_beijing_str()

    rows_md = []
    for stem, count, note in file_stats:
        rows_md.append(
            f"| `{stem}.m3u` / `{stem}.txt` | {count} | {note} | {updated_at} |"
        )
    table_body = "\n".join(rows_md) if rows_md else "| 暂无 | 0 | - | - |"

    mc_lines = []
    for prov in TARGET_PROVINCES:
        cnt = multicast_summary.get(prov, 0)
        status = f"存活 {cnt} 条代理源" if cnt > 0 else "当前上游暂无存活公网组播代理（已启用公网 4K/地方台兜底）"
        mc_lines.append(f"- **{prov}三网**：{status}")
    if probe_summary is not None:
        alive_n, total_n = probe_summary
        mc_lines.append(f"- **公网兜底测活**：本次抽检 `{total_n}` 条候选线路，存活可直连 `{alive_n}` 条（已按首包延迟从快到慢排序）")
    mc_block = "\n".join(mc_lines)

    content = f"""# 广东三网 & 贵州三网 4K IPTV 自动源

自动定时拉取 **广东三网（电信/移动/联通）** 与 **贵州三网（电信/移动/联通）** 组播代理源，并聚合 **全国 4K 超高清 + 广东/贵州地方台 + 央视/卫视 + 港澳台兜底源**，确保任意时间都有可用频道。

- **最近更新时间（北京时间）**：`{updated_at}`
- **自动更新频率**：GitHub Actions 每天自动运行 3 次（北京时间 07:30 / 15:30 / 21:30），也支持在 Actions 页面手动点击 `Run workflow` 立即刷新。

## 推荐订阅直链（已加国内加速前缀）

- **全量总表（推荐）**：`https://gh-proxy.org/https://raw.githubusercontent.com/1115yt/iptv-4k-gd-gz/main/m3u/gd-gz-all.m3u`
- **纯 4K 聚合**：`https://gh-proxy.org/https://raw.githubusercontent.com/1115yt/iptv-4k-gd-gz/main/m3u/4k-all.m3u`
- **EPG 节目单（可选）**：`http://epg.51zmt.top:8000/e.xml.gz`

## 本次组播源抓取状态

{mc_block}

## 生成文件列表

| 文件名 | 频道数 | 说明 | 更新时间 |
| :--- | ---: | :--- | :--- |
{table_body}

## 上游聚合源清单

按以下优先级依次拉取并合并：

| 来源 | 类型 | 说明 |
| :--- | :--- | :--- |
| [cqshushu multicast-iptv](https://blog.cqshushu.com/multicast-iptv) | 组播代理 | 广东/贵州（电信、移动、联通、广电）24 小时内存活组播代理 |
| [vbskycn/iptv](https://github.com/vbskycn/iptv) (`iptv4.m3u`) | 公网兜底 | 每日自动测速筛选的 IPv4 央视/卫视/地方台 |
| [CCSH/IPTV](https://github.com/CCSH/IPTV) (`live.m3u`) | 公网兜底 | 全量央视、卫视、地方台与部分 4K 线路 |
| [kimwang1978/collect-txt](https://github.com/kimwang1978/collect-txt) (`bbxx365_lite.m3u`) | 公网兜底 | 精选精简源（含 4K 超高清、港澳台及地方台） |
| [jiandantv/IPTV2026](https://github.com/jiandantv/IPTV2026) (`live.m3u`) | 公网兜底 | 活跃维护的 4K、地方台与港澳台补充源 |
| [jia070310/lemonTV](https://github.com/jia070310/lemonTV) (`iptv-fe.m3u`) | 公网兜底 | 咪咕 / 常规央视卫视及部分 4K 备用源 |

## 去重与备用线路筛选规则

- **并发测活与首包测速排序**：生成播放列表前自动并发探测候选流可用性与首包延迟（拦截 404/空流/HTML 误报页），将**响应最快的存活线路排在 `#1`**，减少播放器自动切源等待。
- **死链剔除与地域兜底**：同一频道只要存在存活线路，死链会被自动剔除；若某频道因海外 Actions 节点地域限制全部探测失败，则保留至多 **2 条** 异主机原始线路作国内兜底。
- **精确 URL 去重**：跨所有上游先按完整播放地址去重，避免完全重复的条目。
- **频道名归一化归类**：自动忽略空格、短横线、括号标记及 `高清/超清/标清/HD/FHD/备用` 后缀（保留 `4K` 标识），将同一频道的不同上游线路归为一组。
- **异主机优先容灾**：同一频道优先挑选来自**不同主机/IP** 的线路，避免单节点失效导致全部备用不可用；不足上限时再补齐同主机不同路径。
- **每频道备用上限**：
  - `4K 超高清`：最多保留 **6 条** 备用线路
  - `广东地方台` / `贵州地方台` / `央视` / `卫视`：最多保留 **5 条** 备用线路
  - `港澳台`：最多保留 **4 条** 备用线路

## 本地手动刷新

```bash
pip install -r requirements.txt
python scripts/update_iptv.py
```

## 免责声明

本仓库仅收集整理互联网公开地址用于个人技术学习与网络测试，不存储或传播任何音视频内容，链接可用性与合法性均由上游提供方负责。
"""
    with open(readme_path, "w", encoding="utf-8") as f:
        f.write(content)
    _log_event("[+] README.md 已更新。")


def parse_args() -> argparse.Namespace:
    ap = argparse.ArgumentParser(description="抓取广东/贵州三网组播源并聚合全国 4K 兜底源。")
    ap.add_argument("--max-pages", type=int, default=20, help="每省最多抓取页数（默认 20）")
    ap.add_argument("--max-per-carrier", type=int, default=5, help="每运营商最多保留源数（默认 5）")
    ap.add_argument("--max-age-hours", type=int, default=24, help="组播源最大更新时效（小时，默认 24）")
    ap.add_argument("--skip-fallback", action="store_true", help="跳过公网兜底源拉取")
    ap.add_argument("--skip-probe", action="store_true", help="跳过并发测活与测速排序")
    ap.add_argument("--probe-timeout", type=float, default=3.0, help="单条流测活超时秒数（默认 3.0）")
    ap.add_argument("--probe-workers", type=int, default=36, help="并发测活线程数（默认 36）")
    return ap.parse_args()


def main() -> None:
    args = parse_args()
    script_dir = os.path.dirname(os.path.abspath(__file__))
    repo_root = os.path.dirname(script_dir)
    m3u_dir = os.path.join(repo_root, "m3u")
    txt_dir = os.path.join(repo_root, "txt")

    os.makedirs(m3u_dir, exist_ok=True)
    os.makedirs(txt_dir, exist_ok=True)
    clear_dir_by_ext(m3u_dir, ".m3u")
    clear_dir_by_ext(txt_dir, ".txt")

    file_stats: list[tuple[str, int, str]] = []
    multicast_summary: dict[str, int] = {}

    # 1. 抓取广东、贵州三网组播代理源
    master_groups: list[tuple[str, list[dict]]] = []
    k4_entries: list[dict] = []
    seen_k4_urls: set[str] = set()

    for province in TARGET_PROVINCES:
        grouped_sources, _status = fetch_cqshushu_province(
            province,
            max_per_carrier=args.max_per_carrier,
            max_pages=args.max_pages,
            max_age_hours=args.max_age_hours,
        )
        total_sources = sum(len(v) for v in grouped_sources.values())
        multicast_summary[province] = total_sources

        for group_title, sources in sorted(grouped_sources.items()):
            # 抽样测活并按响应速度对同运营商的组播代理排序（最快排第 1）
            if not args.skip_probe and len(sources) > 1:
                scored_sources = []
                for ch_list in sources:
                    ok, avg_ms = probe_multicast_proxy(ch_list, timeout=args.probe_timeout)
                    scored_sources.append((not ok, avg_ms, ch_list))
                scored_sources.sort(key=lambda x: (x[0], x[1]))
                sources = [x[2] for x in scored_sources]

            # 合并同一运营商到总表（去重）
            merged_carrier: list[dict] = []
            seen_carrier_urls: set[str] = set()

            for idx, ch_list in enumerate(sources):
                suffix = "" if idx == 0 else str(idx)
                stem = f"{group_title}{suffix}"
                entries = [{"name": n, "url": u} for n, u in ch_list]
                cnt = write_playlist_pair(
                    os.path.join(m3u_dir, f"{stem}.m3u"),
                    os.path.join(txt_dir, f"{stem}.txt"),
                    [(group_title, entries)],
                )
                file_stats.append((stem, cnt, f"{province}组播存活代理（线路 {idx + 1}）"))

                for item in entries:
                    if item["url"] not in seen_carrier_urls:
                        seen_carrier_urls.add(item["url"])
                        merged_carrier.append(item)
                    if RE_4K.search(item["name"]) and item["url"] not in seen_k4_urls:
                        seen_k4_urls.add(item["url"])
                        k4_entries.append(
                            {**item, "base_name": item["name"], "name": f"{item['name']} [{group_title}]"}
                        )

            if merged_carrier:
                master_groups.append((f"{group_title}组播", merged_carrier))

    # 2. 拉取全国 4K & 地方台 & 央视卫视兜底源
    probe_results: dict[str, tuple[bool, float]] | None = None
    probe_summary: tuple[int, int] | None = None
    fb_pools: list[tuple[str, list[dict], int]] = []

    if not args.skip_fallback:
        fallback_items = fetch_fallback_sources()

        fb_4k: list[dict] = []
        fb_gd: list[dict] = []
        fb_gz: list[dict] = []
        fb_hktw: list[dict] = []
        fb_cctv: list[dict] = []
        fb_weishi: list[dict] = []

        for item in fallback_items:
            name = item["name"]
            url = item["url"]
            group = item["group"]

            if RE_4K.search(name):
                if url not in seen_k4_urls:
                    seen_k4_urls.add(url)
                    k4_entries.append(item)
                fb_4k.append(item)
            if RE_GD_LOCAL.search(name) or "广东" in group:
                fb_gd.append(item)
            if RE_GZ_LOCAL.search(name) or "贵州" in group:
                fb_gz.append(item)
            if RE_HKTW.search(name) or any(k in group for k in ("港澳", "香港", "台湾", "港台")):
                fb_hktw.append(item)
            if RE_CCTV.search(name) or "央视" in group:
                fb_cctv.append(item)
            elif RE_WEISHI.search(name) or "卫视" in group:
                fb_weishi.append(item)

        fb_pools = [
            ("4K超高清(公网兜底)", cap_per_channel(fb_4k, 12), 6),
            ("广东地方台(公网兜底)", cap_per_channel(fb_gd, 10), 5),
            ("贵州地方台(公网兜底)", cap_per_channel(fb_gz, 10), 5),
            ("央视(公网兜底)", cap_per_channel(fb_cctv, 10), 5),
            ("卫视(公网兜底)", cap_per_channel(fb_weishi, 10), 5),
            ("港澳台(公网兜底)", cap_per_channel(fb_hktw, 8), 4),
        ]

    # 2.5 并发测活并按首包延迟排序（将秒开线路排到 #1）
    k4_candidates = cap_per_channel(k4_entries, 12) if k4_entries else []
    if not args.skip_probe:
        probe_url_pool: list[str] = [it["url"] for it in k4_candidates]
        for _, pool_items, _ in fb_pools:
            probe_url_pool.extend(it["url"] for it in pool_items)
        if probe_url_pool:
            probe_results = probe_urls_concurrent(
                probe_url_pool,
                timeout=args.probe_timeout,
                max_workers=args.probe_workers,
            )
            alive_cnt = sum(1 for ok, _ in probe_results.values() if ok)
            probe_summary = (alive_cnt, len(probe_results))

    for group_label, pool_items, final_cap in fb_pools:
        if pool_items:
            filtered = cap_per_channel(pool_items, final_cap, probe_results=probe_results)
            if filtered:
                master_groups.append((group_label, filtered))

    # 3. 导出纯 4K 聚合表（按频道筛选最多 6 条异主机备用线路，最快排 #1）
    if k4_candidates:
        k4_filtered = cap_per_channel(k4_candidates, 6, probe_results=probe_results)
        cnt_4k = write_playlist_pair(
            os.path.join(m3u_dir, "4k-all.m3u"),
            os.path.join(txt_dir, "4k-all.txt"),
            [("4K超高清聚合", k4_filtered)],
        )
        file_stats.insert(0, ("4k-all", cnt_4k, "广东/贵州组播 + 多上游公网 4K 超高清聚合（已测活排序留备用）"))

    # 4. 导出广东+贵州一站式总表
    if master_groups:
        cnt_all = write_playlist_pair(
            os.path.join(m3u_dir, "gd-gz-all.m3u"),
            os.path.join(txt_dir, "gd-gz-all.txt"),
            master_groups,
        )
        file_stats.insert(0, ("gd-gz-all", cnt_all, "推荐订阅：广东/贵州组播 + 4K + 地方台 + 央视卫视 + 港澳台（已测活排序留备用）"))

    update_readme(repo_root, file_stats, multicast_summary, probe_summary=probe_summary)
    _log_event(f"[+] 全部任务完成，共生成 {len(file_stats)} 组播放列表。")


if __name__ == "__main__":
    main()
