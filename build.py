#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""TVBox 订阅源维护脚本 —— 零第三方依赖，仅用 Python 3 标准库。

流程：拉取上游订阅 -> 合并自定义源 -> 去重 -> 并发测活 -> 排序 -> 输出 config.json
用法：
    python3 build.py                      # 按 sources.json 构建
    python3 build.py -c my.json           # 指定配置
    python3 build.py --no-check           # 跳过全部测活（秒出）
    python3 build.py -o out.json          # 指定输出路径
    python3 build.py --push               # 构建后 git add/commit/push（需本地已配好 git 凭据）
依赖：Python >= 3.8（系统自带），git（仅 --push 时需要）。
"""
import argparse
import base64
import concurrent.futures as cf
import json
import subprocess
import sys
import time
import urllib.error
import urllib.parse
import urllib.request

UA = ("Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
      "(KHTML, like Gecko) Chrome/122.0 Safari/537.36")
# 这些 type 是 spider(jar) 源，HTTP 取不到视频 JSON，测活时降级为仅测连通
SPIDER_TYPES = {"3", "4", "6", "7", "8", "9", "10"}


def log(*a):
    print("[build]", *a, flush=True)


def clean_json_text(raw: str) -> str:
    """去掉 BOM / 前后空白，兼容 JSONP 包装。"""
    s = raw.strip().lstrip("\ufeff")
    if s.startswith("(") and s.endswith(")"):
        s = s[1:-1].strip()
    return s


def http_get(url: str, timeout: int, retries: int = 1):
    """返回 (status, text)。失败抛异常由调用方处理。"""
    if url.startswith("file://"):  # 便于本地自测
        with open(urllib.parse.unquote(url[7:]), "r", encoding="utf-8") as f:
            return 200, f.read()
    # 中文域名转 punycode（urllib 不自动做 IDNA 编码）
    try:
        parts = urllib.parse.urlsplit(url)
        if parts.hostname and any(ord(c) > 127 for c in parts.hostname):
            host = parts.hostname.encode("idna").decode("ascii")
            port = f":{parts.port}" if parts.port else ""
            url = urllib.parse.urlunsplit((parts.scheme, host + port, parts.path, parts.query, parts.fragment))
    except Exception:
        pass
    last = None
    for i in range(retries + 1):
        try:
            req = urllib.request.Request(url, headers={"User-Agent": UA})
            with urllib.request.urlopen(req, timeout=timeout) as r:
                data = r.read()
                charset = r.headers.get_content_charset() or "utf-8"
                return r.status, data.decode(charset, "ignore")
        except urllib.error.HTTPError as e:  # 4xx/5xx 也是一次有效响应
            return e.code, ""
        except Exception as e:
            last = e
            if i < retries:
                time.sleep(0.4)
    raise last


def decode_subscribe(text: str):
    """兼容 base64 加密订阅：形如 YmFzZTY0**xxx 或 base64**xxx。"""
    s = clean_json_text(text)
    if "**" in s and s.split("**", 1)[0].lower().replace("base64", "") in ("", "ymfzztyl"):
        s = s.split("**", 1)[1]
        try:
            s = base64.b64decode(s).decode("utf-8", "ignore")
        except Exception:
            pass
    return s


def fetch_subscribe(url: str, depth: int, cfg: dict, seen: set):
    """拉一份订阅，返回完整配置 dict（含 sites/lives/spider 等所有顶层字段）。
    递归展开「多仓订阅」，深层字段不覆盖浅层（先到先得）。"""
    if url in seen or depth > cfg["max_depth"]:
        return {}
    seen.add(url)
    try:
        status, text = http_get(url, cfg["timeout"])
        if status >= 400 or not text.strip():
            log(f"  ! 拉取失败 [{status}] {url}")
            return {}
        data = json.loads(decode_subscribe(text))
    except Exception as e:
        log(f"  ! 解析失败 {url} ({type(e).__name__})")
        return {}

    # 订阅聚合：纯字符串数组 / {"urls":[{url,name}...]} / {"urls":["..."]}
    if isinstance(data, list) or (isinstance(data, dict) and isinstance(data.get("urls"), list)):
        sub_list = data if isinstance(data, list) else data["urls"]
        log(f"  订阅列表 {url} -> {len(sub_list)} 条，展开中")
        merged = {}
        for sub in sub_list:
            sub_url = sub if isinstance(sub, str) else (sub.get("url") if isinstance(sub, dict) else None)
            if not sub_url:
                continue
            merge_bundle(merged, fetch_subscribe(sub_url, depth + 1, cfg, seen))
        return merged

    if not isinstance(data, dict):
        log(f"  ! 无法识别的结构 {url}")
        return {}
    data = {k: v for k, v in data.items() if not k.startswith("_")}
    log(f"  ✓ {url} -> sites={len(data.get('sites', []))} lives={len(data.get('lives', []))}")
    return data


def merge_bundle(dst: dict, src: dict):
    """把 src 合并进 dst：列表拼接，标量字段先到先得。"""
    for k, v in src.items():
        if isinstance(v, list):
            dst.setdefault(k, [])
            dst[k] += [x for x in v if isinstance(x, dict)]
        elif k not in dst or dst[k] in (None, "", [], {}):
            dst[k] = v


def check_site(site: dict, mode: str, timeout: int):
    """返回 (是否存活, 说明)。mode: json | connect | off。"""
    api = str(site.get("api", "")).strip()
    if not api:
        return False, "无 api"
    if mode == "off":
        return True, "跳过"
    # spider 源：api 形如 csp_xxx 或 type 为 jar，不是可请求的 URL，直接保留
    if not api.startswith(("http://", "https://", "file://")):
        return True, "spider 源跳过"
    if ".jar" in api.lower() or str(site.get("type", 1)) in SPIDER_TYPES:
        mode = "connect"  # spider 源只测连通
    try:
        status, text = http_get(api, timeout)
    except Exception as e:
        return False, f"请求异常 {type(e).__name__}"
    if status >= 500:
        return False, f"HTTP {status}"
    if mode == "json":
        if status >= 400:
            return False, f"HTTP {status}"
        try:
            json.loads(clean_json_text(text))
            return True, "JSON 正常"
        except Exception:
            return False, "返回非 JSON"
    return True, f"HTTP {status}"


def check_live(live: dict, mode: str, timeout: int):
    if mode == "off":
        return True
    channels = live.get("channels", [])
    urls = [c.get("url", "") for c in channels if isinstance(c, dict)]
    if live.get("url"):
        urls.append(live["url"])
    probe = next((u for u in urls if u), "")
    if not probe:
        return True
    try:
        status, text = http_get(probe, timeout)
        return status < 400
    except Exception:
        return False


def dedup(items: list, key: str):
    seen, out = set(), []
    for it in items:
        k = str(it.get(key, "") or it.get("name", "")).strip()
        if k in seen:
            continue
        seen.add(k)
        out.append(it)
    return out


def sort_items(items: list, mode: str, order: list):
    if mode == "none":
        return items
    if mode == "order" and order:
        rank = {n: i for i, n in enumerate(order)}
        return sorted(items, key=lambda x: rank.get(x.get("name", ""), len(rank)))
    return sorted(items, key=lambda x: str(x.get("name", "")))


def build(cfg: dict, no_check: bool, out_path: str):
    opt = cfg.get("options", {})
    cfg.setdefault("max_depth", opt.get("max_depth", 2))
    cfg["timeout"] = opt.get("timeout", 8)
    if no_check:
        opt["check"] = opt["live_check"] = "off"
    check_mode = opt.get("check", "json")
    live_mode = opt.get("live_check", "off")

    log("拉取上游订阅 …")
    bundle = {}          # 全部顶层字段：sites/lives/spider/wallpaper...
    seen = set()
    for u in cfg.get("upstreams", []):
        url = u.get("url") if isinstance(u, dict) else u
        if url:
            merge_bundle(bundle, fetch_subscribe(url, 0, cfg, seen))

    custom = cfg.get("custom", {})
    # 自定义源优先级最高：放到最前面
    for k, v in custom.items():
        if isinstance(v, list) and isinstance(bundle.get(k), list):
            bundle[k] = [x for x in v if isinstance(x, dict)] + bundle[k]
        elif k not in bundle or bundle[k] in (None, "", [], {}):
            bundle[k] = v

    sites = [x for x in bundle.get("sites", []) if isinstance(x, dict)]
    lives = [x for x in bundle.get("lives", []) if isinstance(x, dict)]
    log(f"合并后 sites={len(sites)} lives={len(lives)}（自定义源优先）")

    if opt.get("drop_names"):
        bad = opt["drop_names"]
        n = len(sites)
        sites = [s for s in sites if not any(b in str(s.get("name", "")) for b in bad)]
        log(f"按名称过滤丢弃 {n - len(sites)} 个站点")

    before = len(sites)
    sites = dedup(sites, opt.get("dedup_by", "api"))
    lives = dedup(lives, "url" if lives and "url" in lives[0] else "name")
    log(f"去重后 sites={len(sites)}(-{before - len(sites)}) lives={len(lives)}")

    if check_mode != "off":
        log(f"并发测活 sites（模式={check_mode}, 线程={opt.get('workers', 12)}）…")
        with cf.ThreadPoolExecutor(max_workers=opt.get("workers", 12)) as ex:
            results = list(ex.map(lambda s: check_site(s, check_mode, cfg["timeout"]), sites))
        kept, dead = [], 0
        for s, (ok, why) in zip(sites, results):
            if ok:
                kept.append(s)
            else:
                dead += 1
                log(f"  ✗ {s.get('name', '?')}: {why}")
        sites = kept
        log(f"测活完成：存活 {len(sites)}，剔除 {dead}")
    if live_mode != "off" and lives:
        with cf.ThreadPoolExecutor(max_workers=opt.get("workers", 12)) as ex:
            masks = list(ex.map(lambda l: check_live(l, live_mode, cfg["timeout"]), lives))
        lives = [l for l, ok in zip(lives, masks) if ok]
        log(f"直播测活完成：存活 {len(lives)}")

    order = opt.get("order", [])
    sort_mode = opt.get("sort_by", "none")
    sites = sort_items(sites, sort_mode, order)
    lives = sort_items(lives, sort_mode, order)

    bundle["sites"] = sites
    bundle["lives"] = lives
    bundle["updated"] = time.strftime("%Y-%m-%d %H:%M:%S")
    with open(out_path, "w", encoding="utf-8") as f:
        json.dump(bundle, f, ensure_ascii=False, indent=2)
    log(f"已生成 {out_path}：sites={len(sites)} lives={len(lives)} "
        f"spider={'有' if bundle.get('spider') else '无'} 顶层字段={len(bundle)}")
    return out_path


def push(path: str, branch: str, message: str):
    for cmd in (["git", "add", path],
                ["git", "commit", "-m", message],
                ["git", "push", "origin", branch]):
        log("$", " ".join(cmd))
        r = subprocess.run(cmd, text=True, capture_output=True)
        if r.returncode != 0:
            log("推送失败：", (r.stderr or r.stdout).strip())
            return False
    log("推送成功")
    return True


def main():
    ap = argparse.ArgumentParser(description="TVBox 订阅源维护脚本（零依赖）")
    ap.add_argument("-c", "--config", default="sources.json", help="配置文件路径")
    ap.add_argument("-o", "--output", help="输出路径（覆盖配置里的 output）")
    ap.add_argument("--no-check", action="store_true", help="跳过全部测活")
    ap.add_argument("--push", action="store_true", help="构建后 git 推送")
    args = ap.parse_args()

    try:
        with open(args.config, "r", encoding="utf-8") as f:
            cfg = json.load(f)
    except Exception as e:
        log(f"读取配置失败：{e}")
        sys.exit(1)

    out = args.output or cfg.get("output", "config.json")
    path = build(cfg, args.no_check, out)
    if args.push:
        push(path, cfg.get("branch", "dev"),
             cfg.get("commit_message", f"chore: update subscribe {time.strftime('%Y-%m-%d %H:%M')}"))


if __name__ == "__main__":
    main()
