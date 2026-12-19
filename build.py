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
import hashlib
import json
import re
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


def normalize_url(url: str) -> str:
    """规范化 URL：中文域名转 punycode，中文路径/参数做百分号编码。"""
    try:
        p = urllib.parse.urlsplit(url)
        host = p.netloc
        if p.hostname and any(ord(c) > 127 for c in p.hostname):
            port = f":{p.port}" if p.port else ""
            host = p.hostname.encode("idna").decode("ascii") + port
        path = urllib.parse.quote(p.path, safe="/%:@&=+$,;~()-_.!")
        query = urllib.parse.quote(p.query, safe="=&%:?/+$,;~()-_.!*")
        frag = urllib.parse.quote(p.fragment, safe="")
        return urllib.parse.urlunsplit((p.scheme, host, path, query, frag))
    except Exception:
        return url


def http_get(url: str, timeout: int, retries: int = 1):
    """返回 (status, text)。失败抛异常由调用方处理。"""
    if url.startswith("file://"):  # 便于本地自测
        with open(urllib.parse.unquote(url[7:]), "r", encoding="utf-8") as f:
            return 200, f.read()
    url = normalize_url(url)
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


def http_post_json(url: str, payload: dict, timeout: int):
    """POST 一个 JSON，返回响应文本。用于「解密型订阅」接口。"""
    url = normalize_url(url)
    body = json.dumps(payload).encode("utf-8")
    req = urllib.request.Request(url, data=body,
                                 headers={"User-Agent": UA, "Content-Type": "application/json"},
                                 method="POST")
    with urllib.request.urlopen(req, timeout=timeout) as r:
        return r.read().decode(r.headers.get_content_charset() or "utf-8", "ignore")


def try_api_decode(url: str, cfg: dict):
    """落地页型订阅兜底：向同域 api/decode.php POST 解密，返回配置 dict 或 None。"""
    p = urllib.parse.urlsplit(url)
    base = f"{p.scheme}://{p.netloc}"
    # 候选路径：站点根目录下的 api/decode.php（嗷呜这类站点的通用做法）
    for ep in (base + "/api/decode.php",):
        try:
            outer = json.loads(http_post_json(ep, {"url": url}, cfg["timeout"]))
            data = outer.get("data")
            if isinstance(data, str):
                data = json.loads(data)
            if isinstance(data, dict) and data.get("sites"):
                log(f"  ✓ 解密成功 {url} ({ep}) sites={len(data['sites'])}")
                return data
        except Exception:
            continue
    return None


def strip_json_comments(s: str) -> str:
    """去掉 // 整行注释（有些订阅 JSON 混了 JS 注释）。"""
    lines = [l for l in s.splitlines() if not l.lstrip().startswith("//")]
    return "\n".join(lines)


def decode_subscribe(text: str):
    """兼容 base64 加密订阅：YmFzZTY0**xxx / base64**xxx，
    以及「披着图片外衣的纯 base64」(in.bmp 这类)、内嵌 // 注释的 JSON。"""
    s = clean_json_text(text)
    if "**" in s and s.split("**", 1)[0].lower().replace("base64", "") in ("", "ymfzztyl"):
        s = s.split("**", 1)[1]
        try:
            s = base64.b64decode(s).decode("utf-8", "ignore")
        except Exception:
            pass
    # 非 JSON 开头：尝试从文本里提取最长 base64 段并解码（in.bmp 这类）
    if not s.startswith("{"):
        m = re.search(r"[A-Za-z0-9+/=]{200,}", s)
        if m:
            try:
                raw = m.group(0)
                decoded = base64.b64decode(raw + "=" * (-len(raw) % 4)).decode("utf-8", "ignore")
                if decoded.lstrip().startswith("{"):
                    s = decoded
            except Exception:
                pass
    return strip_json_comments(s)


def jar_name(spider: str) -> str:
    """由 spider 地址生成稳定的短名，同一地址始终得到同一名字。"""
    h = hashlib.md5(spider.encode("utf-8")).hexdigest()[:8]
    return f"jar_{h}"


def normalize_spider(spider: str, source_url: str = "") -> str:
    """规范化 spider 地址：数组取第一个、相对路径补全为绝对 URL。"""
    spider = str(spider or "").strip()
    if spider.startswith("["):
        try:
            arr = json.loads(spider)
            if isinstance(arr, list) and arr:
                spider = str(arr[0].get("v", spider))
        except Exception:
            pass
    parts = spider.split(";")
    path = parts[0]
    suffix = ";".join(parts[1:])
    if path.startswith("./") or (path and not path.startswith(("http://", "https://"))):
        if source_url:
            base = urllib.parse.urljoin(source_url, "./")
            path = urllib.parse.urljoin(base, path.lstrip("./"))
            spider = ";".join([path] + ([suffix] if suffix else []))
    return spider


def bind_sites_to_spider(data: dict, source_url: str = "", mode: str = "jar"):
    """给叶子配置里的 csp_ 站点绑定所属 spider，并记录 jar 地址。
    mode='jar'  : CatTV/FongMi 新内核——站点自带 jar 字段指向自己的 jar 地址（推荐）
    mode='array': 老方案——站点打 spider 短名标记，全局 spider 用数组（部分内核支持）
    相对路径 jar（./x.jar）按源 URL 补全为绝对地址，否则合并后必然 404。"""
    spider = normalize_spider(data.get("spider", ""), source_url)
    if not spider:
        return
    name = jar_name(spider)
    sites = data.get("sites")
    if not isinstance(sites, list):
        return
    has_csp = False
    for s in sites:
        if isinstance(s, dict) and str(s.get("api", "")).startswith("csp_"):
            if mode == "jar":
                s["jar"] = spider       # CatTV：站点用 jar 字段直接指向 jar 地址
            else:
                s["spider"] = name      # 老方案：短名标记
            has_csp = True
    if has_csp:
        jars = data.setdefault("_spider_jars", {})
        if isinstance(jars, dict):
            jars.setdefault(name, spider)


def extract_candidate_urls(html: str, page_url: str):
    """从导航页提取候选订阅地址。优先「复制按钮」里的地址（data-clipboard-text /
    data-url），这些才是订阅接口；href 外链多为广告/资源站，仅当没有复制按钮时才用。
    排除非 http 链接、页面自身与明显非订阅的域名，去重保序。"""
    def collect(attr_pattern):
        raw = re.findall(attr_pattern, html, re.I)
        out, page_norm = [], normalize_url(page_url).rstrip("/")
        for u in raw:
            u = u.strip()
            if not u.startswith(("http://", "https://")):
                continue
            if normalize_url(u).rstrip("/") == page_norm:
                continue
            if u not in out:
                out.append(u)
        return out

    copy_urls = collect(r'data-(?:clipboard-text|url|api|link)\s*=\s*["\']([^"\']+)["\']')
    if copy_urls:
        return copy_urls
    # 没有复制按钮时，退回 href，但过滤掉明显的非订阅站
    skip = ("pan.", ".aff.php", "kstore.htm", "github.com", "googletagmanager",
            "gimg", "baidu.com", "cctv.com", "adzhp", "xiaomark", "shop.")
    return [u for u in collect(r'href\s*=\s*["\']([^"\']+)["\']')
            if not any(s in u for s in skip)]


def fetch_subscribe(url: str, depth: int, cfg: dict, seen: set, shallow: bool = False):
    """拉一份订阅，返回完整配置 dict（含 sites/lives/spider 等所有顶层字段）。
    递归展开「多仓订阅」，深层字段不覆盖浅层（先到先得）。
    shallow=True 时不再做导航页发现/解密，只接受直接的 JSON/base64（用于导航页候选）。"""
    if url in seen or depth > cfg["max_depth"]:
        return {}
    seen.add(url)
    try:
        status, text = http_get(url, cfg["timeout"])
        if status >= 400 or not text.strip():
            log(f"  ! 拉取失败 [{status}] {url}")
            return {}
        try:
            data = json.loads(decode_subscribe(text))
        except Exception:
            data = None
            is_html = text.lstrip().lower().startswith(("<!doctype", "<html"))
            if is_html:
                # ① 解密型落地页（嗷呜这类）
                if cfg.get("try_decode", True):
                    data = try_api_decode(url, cfg)
                # ② 导航页：从复制按钮里发现真实订阅地址，浅抓取（不再层层展开）
                if data is None and cfg.get("nav_discover", True) and not shallow:
                    cands = extract_candidate_urls(text, url)
                    log(f"  导航页 {url} -> 发现 {len(cands)} 个候选，逐个尝试")
                    merged = {}
                    for c in cands:
                        for k, v in fetch_subscribe(c, depth + 1, cfg, seen, shallow=True).items():
                            merge_bundle(merged, {k: v})
                    if merged.get("sites"):
                        log(f"  ✓ 导航页发现订阅 {url} sites={len(merged['sites'])}")
                        data = merged
            if data is None:
                log(f"  ! 解析失败（非 JSON / 无可用订阅）{url}")
                return {}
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
    _opt = cfg.get("options", {})
    if _opt.get("multi_spider", True):
        bind_sites_to_spider(data, url, mode=_opt.get("spider_mode", "jar"))
    log(f"  ✓ {url} -> sites={len(data.get('sites', []))} lives={len(data.get('lives', []))}"
        f" spider={jar_name(str(data.get('spider','')))[:12] if data.get('spider') else '无'}")
    return data


def fp(item):
    """dict 列表项的内容指纹，用于通用去重（不依赖具体字段）。"""
    return json.dumps(item, sort_keys=True, ensure_ascii=False, separators=(",", ":"))


def merge_bundle(dst: dict, src: dict):
    """把 src 合并进 dst：列表去重拼接、dict 合并、标量先到先得。"""
    for k, v in src.items():
        if isinstance(v, list):
            dst.setdefault(k, [])
            existing = {fp(x) for x in dst[k] if isinstance(x, dict)}
            for x in v:
                if not isinstance(x, dict):
                    continue
                f = fp(x)
                if f not in existing:
                    existing.add(f)
                    dst[k].append(x)
        elif isinstance(v, dict) and isinstance(dst.get(k), dict):
            for dk, dv in v.items():
                dst[k].setdefault(dk, dv)  # 如 _spider_jars 合并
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

    # 配置类列表也去重（多个源各带一份 doh/parses/rules 导致重复）
    # 按 name / url / host 等标识字段去重，兼容 ips 顺序不同的情况
    cfg_list_keys = {
        "doh": ("name",), "parses": ("name", "url"),
        "rules": ("name", "hosts"), "headers": ("host",),
        "ads": ("name", "url"), "hosts": ("name", "host"),
    }
    for key, fields in cfg_list_keys.items():
        lst = bundle.get(key)
        if not isinstance(lst, list) or len(lst) < 2:
            continue
        seen2, kept2 = set(), []
        for it in lst:
            marker = tuple(str(it.get(f, "")) for f in fields) if isinstance(it, dict) else fp(it)
            if marker in seen2:
                continue
            seen2.add(marker)
            kept2.append(it)
        if len(kept2) != len(lst):
            log(f"  {key} 去重 {len(lst)} -> {len(kept2)}")
            bundle[key] = kept2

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

    # 多 spider 处理
    jars = bundle.pop("_spider_jars", {})
    spider_mode = opt.get("spider_mode", "jar")
    if not opt.get("multi_spider", True):
        # 关闭：退回单 spider，清掉所有站点级绑定，兼容老内核
        bundle["spider"] = next(iter(jars.values())) if jars else bundle.get("spider", "")
        for s in sites:
            s.pop("spider", None)
            s.pop("jar", None)
    elif jars and spider_mode == "jar":
        # CatTV/FongMi 新内核：每个站点用自己的 jar 字段指向对应 jar；全局 spider 取站点最多的那个兜底
        counts = {}
        for s in sites:
            j = s.get("jar")
            if j:
                counts[j] = counts.get(j, 0) + 1
        default_jar = max(counts, key=counts.get) if counts else next(iter(jars.values()))
        bundle["spider"] = default_jar
        log(f"多 Spider(jar模式)：{len(jars)} 个 jar，全局兜底={default_jar[:60]}({counts.get(default_jar,0)}站) "
            f"站点级jar绑定={sum(1 for s in sites if s.get('jar'))}个")
    elif opt.get("multi_spider", True) and len(jars) > 1:
        # 老方案 array：全局 spider 用数组，站点打 spider 短名标记
        counts = {}
        for s in sites:
            n = s.get("spider")
            if n:
                counts[n] = counts.get(n, 0) + 1
        default_name = max(counts, key=counts.get) if counts else next(iter(jars))
        arr = []
        if default_name in jars:
            arr.append({"n": "default", "v": jars[default_name]})
        for n, url in jars.items():
            arr.append({"n": n, "v": url})
        bundle["spider"] = arr
        log(f"多 Spider(array模式)：{len(jars)} 个 jar，默认={default_name}({counts.get(default_name,0)}站)")
    elif jars:
        # 只有一个 jar：传统字符串格式，清掉站点级绑定
        bundle["spider"] = next(iter(jars.values()))
        for s in sites:
            s.pop("spider", None)
            s.pop("jar", None)

    bundle["updated"] = time.strftime("%Y-%m-%d %H:%M:%S")
    with open(out_path, "w", encoding="utf-8") as f:
        json.dump(bundle, f, ensure_ascii=False, indent=2)
    spider_desc = f"{len(jars)}个jar" if jars else "无"
    log(f"已生成 {out_path}：sites={len(sites)} lives={len(lives)} "
        f"spider={spider_desc} 顶层字段={len(bundle)}")
    return out_path


def push(path: str, branch: str, message: str):
    # 内容无变化时不产生空提交，避免云端日志误报失败
    st = subprocess.run(["git", "status", "--porcelain"], text=True, capture_output=True)
    if not st.stdout.strip():
        log("配置无变化，跳过提交")
        return True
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
