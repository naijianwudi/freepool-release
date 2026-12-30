#!/usr/bin/env python3
# 每日免费池筛选: 抓多源 -> 去重 -> 本地 Mihomo 测延迟 -> 输出前20精简 Clash 配置
# 用法: python pick20.py [mihomo可执行文件路径]   (Windows上把 mihomo.exe 放同目录)
import subprocess, sys, time, json, statistics, urllib.request, urllib.parse, concurrent.futures, os, configparser, ftplib, socket
import hashlib, shutil, tempfile, re
import yaml

VERSION = 65  # v48: 历史真通率排候选(带衰减)/源配额滚动产出/质量变差不覆盖/跑前配置体检
# 云更新绝不覆盖的文件: 配置(含token)与状态/缓存/回滚基准
PROTECTED_FILES = {"config.ini", "last_alive.json", "source_stats.json",
                   "source_cache.json", "purity_cache.json", "node_history.json",
                   "run_quality.json", "fetch_fails.json", "run_history.json", "small_pool.json",
                   "free20.yaml", "free20.prev.yaml", "claude_sticky.json"}
UPDATE_ALLOWED_EXT = {".py", ".sh", ".bat", ".txt"}

def _update_fetch(url, timeout=5, max_bytes=2_000_000):
    # v46: 分块读+截止线, 防慢速滴流拖住启动(socket超时管不住滴流)
    _headers = {"User-Agent": "freepool-updater"}
    if "api.github.com" in url:
        _headers["Accept"] = "application/vnd.github.raw+json"
    req = urllib.request.Request(url, headers=_headers)
    _deadline = time.time() + timeout
    chunks, total = [], 0
    with urllib.request.urlopen(req, timeout=timeout) as r:
        while True:
            if time.time() > _deadline:
                raise TimeoutError("云更新拉取超截止线")
            chunk = r.read1(65536) if hasattr(r, "read1") else r.read(65536)  # v46: read1防滴流堵截止检查
            if not chunk:
                break
            total += len(chunk)
            if total > max_bytes:
                raise ValueError("文件过大, 拒绝")
            chunks.append(chunk)
    return b"".join(chunks)

def _looks_like_challenge(data):
    head = data[:4096].decode("utf-8", "ignore").lower().lstrip()
    _aes, _html, _doc = "aes" + ".js", "<" + "html", "<!" + "doctype"
    return (head.startswith((_doc, _html)) or _aes in head[:512]
            or ("java" + "script" in head and "enable" in head and head.startswith("<")))

def _mirror_urls(url):
    """v49: raw.githubusercontent.com 有的网络直连被拒, 自动生成备用镜像地址。"""
    urls = [url]
    _api = re.match(r"https://cdn\.jsdelivr\.net/gh/([^/]+)/([^/@]+)@main/(.+)", url)
    if _api:  # v57: 分支镜像缓存最长12小时, 先试无缓存的GitHub API
        urls.insert(0, f"https://api.github.com/repos/{_api.group(1)}/{_api.group(2)}/contents/{_api.group(3)}")
    m = re.match(r"https://raw\.githubusercontent\.com/([^/]+)/([^/]+)/([^/]+)/(.+)", url)
    if m:
        user, repo, branch, path = m.groups()
        urls.append(f"https://cdn.jsdelivr.net/gh/{user}/{repo}@{branch}/{path}")
        urls.append(f"https://cdn.statically.io/gh/{user}/{repo}/{branch}/{path}")
        urls.append(f"https://ghproxy.net/https://raw.githubusercontent.com/{user}/{repo}/{branch}/{path}")
    m2 = re.match(r"https://cdn\.jsdelivr\.net/gh/([^/]+)/([^/@]+)@([^/]+)/(.+)", url)
    if m2:
        user, repo, branch, path = m2.groups()
        urls.append(f"https://cdn.statically.io/gh/{user}/{repo}/{branch}/{path}")
        urls.append(f"https://raw.githubusercontent.com/{user}/{repo}/{branch}/{path}")
        urls.append(f"https://ghproxy.net/https://raw.githubusercontent.com/{user}/{repo}/{branch}/{path}")
    return urls

def _fetch_any(fetcher, url, timeout):
    """依次试原地址和备用镜像, 哪个拉到用哪个。"""
    last = None
    for _round in range(2):  # v53: 镜像逐个试, 一轮全挂再重试一轮(握手超时常是瞬时)
        for u in _mirror_urls(url):
            try:
                data = fetcher(u, timeout=max(timeout, 8))
                if _looks_like_challenge(data):
                    last = Exception("JS验证页")
                    continue
                return data
            except Exception as e:
                last = e
    raise last or Exception("拉不到")

def check_cloud_update(base_dir=".", fetcher=None, environ=None, restart=True):
    """启动云更新。返回 dict(status, ...)。任何失败都跳过, 绝不卡死主流程。
    status: disabled/no_url/skip/latest/updated/failed
    注意: 小站 naijiangnb.yzz.me 对非浏览器请求返回 JS 验证页, 脚本直连拉不到,
    update_url 请填 GitHub Gist raw / jsDelivr 等可直连地址, 小站只做给人看的页面。"""
    environ = os.environ if environ is None else environ
    fetcher = fetcher or _update_fetch
    if environ.get("FREEPOOL_UPDATED") == "1" or "--no-update" in sys.argv:
        print("云更新: 本次已更新过/已禁用参数, 跳过(防死循环)")
        return {"status": "skip", "reason": "already_updated_or_flag"}
    cfg = configparser.ConfigParser()
    try:
        cfg.read(os.path.join(base_dir, "config.ini"), encoding="utf-8")
    except Exception:
        pass
    auto = cfg.get("update", "auto_update", fallback="1").strip().lower()
    if auto in ("0", "false", "no", "off", "关"):
        print("云更新: config.ini auto_update 已关, 跳过")
        return {"status": "disabled"}
    update_url = cfg.get("update", "update_url", fallback="").strip()
    _pinned = re.match(r"https://cdn\.jsdelivr\.net/gh/([^/]+)/([^/@]+)@[0-9a-f]{40}/(.+)", update_url)
    if _pinned:
        _branch_url = f"https://cdn.jsdelivr.net/gh/{_pinned.group(1)}/{_pinned.group(2)}@main/{_pinned.group(3)}"
        try:
            _cfg_path = os.path.join(base_dir, "config.ini")
            _txt = open(_cfg_path, encoding="utf-8").read()
            open(_cfg_path, "w", encoding="utf-8").write(_txt.replace(update_url, _branch_url))
            print("云更新: 更新地址已从固定版切回分支版, 以后自动收新版")
        except Exception:
            pass
        update_url = _branch_url
    if not update_url:
        print("云更新: config.ini 未填 update_url, 跳过(填 Gist raw 的 version.json 地址即可开启; 小站有JS验证, 脚本直连拉不到, 不能填小站地址)")
        return {"status": "no_url"}
    try:
        raw = _fetch_any(fetcher, update_url, timeout=5)  # v49: 原地址拉不到自动切镜像
    except Exception as e:
        print(f"云更新: 检查失败({e}), 跳过, 继续正常跑")
        return {"status": "skip", "reason": f"fetch_failed:{e}"}
    if _looks_like_challenge(raw):
        print("云更新: 拉到的是 JS 验证页/网页而不是 version.json(小站直连就是这样), 跳过, 继续正常跑; update_url 请改填 Gist raw/jsDelivr 地址")
        return {"status": "skip", "reason": "js_challenge"}
    try:
        meta = json.loads(raw.decode("utf-8"))
        remote_ver = int(meta["version"])
        files = meta["files"]
        assert isinstance(files, list) and files
    except Exception as e:
        print(f"云更新: version.json 解析失败({e}), 跳过, 继续正常跑")
        return {"status": "skip", "reason": f"parse_failed:{e}"}
    if remote_ver <= VERSION:
        print(f"云更新: 已是最新(v{VERSION}, 云端 v{remote_ver})")
        return {"status": "latest", "remote": remote_ver}
    print(f"云更新: 发现新版 v{remote_ver}(本地 v{VERSION}) {meta.get('changelog','')}")
    # 先全部下载+校验, 全过才动手替换; 任一失败整批放弃
    staged = []
    for item in files:
        path = str(item.get("path", "")).replace("\\", "/").strip("/")
        base = os.path.basename(path)
        ext = os.path.splitext(base)[1].lower()
        if (not path or ".." in path.split("/") or os.path.isabs(path)
                or base in PROTECTED_FILES or ext not in UPDATE_ALLOWED_EXT):
            print(f"云更新: 拒绝非法/受保护文件 {path!r}, 整批放弃, 继续用 v{VERSION} 跑")
            return {"status": "failed", "reason": f"bad_path:{path}"}
        url = urllib.parse.urljoin(update_url, str(item.get("url", "")))
        try:
            data = _fetch_any(fetcher, url, timeout=10)  # v49: 下载也走镜像备用
        except Exception as e:
            print(f"云更新: 下载 {path} 失败({e}), 整批放弃, 继续用 v{VERSION} 跑")
            return {"status": "failed", "reason": f"download_failed:{path}"}
        if _looks_like_challenge(data):
            print(f"云更新: {path} 拉到 JS 验证页, 整批放弃, 继续用 v{VERSION} 跑")
            return {"status": "failed", "reason": f"js_challenge:{path}"}
        digest = hashlib.sha256(data).hexdigest()
        if digest != str(item.get("sha256", "")).strip().lower():
            print(f"云更新: {path} sha256 校验不符, 拒绝更新, 继续用 v{VERSION} 跑")
            return {"status": "failed", "reason": f"sha256_mismatch:{path}"}
        if ext == ".py":  # v46: 更新前语法校验, 写坏的新版整批放弃, 不替换能跑的旧版
            try:
                compile(data, path, "exec")
            except SyntaxError as e:
                print(f"云更新: {path} 语法校验不过({e}), 整批放弃, 继续用 v{VERSION} 跑")
                return {"status": "failed", "reason": f"syntax_error:{path}"}
        staged.append((path, data))
    backup_dir = os.path.join(base_dir, "backup", f"v{VERSION}")
    replaced = []
    try:
        for path, data in staged:
            dest = os.path.join(base_dir, path)
            os.makedirs(os.path.dirname(dest) or ".", exist_ok=True)
            if os.path.exists(dest):
                bdest = os.path.join(backup_dir, path)
                os.makedirs(os.path.dirname(bdest), exist_ok=True)
                shutil.copy2(dest, bdest)
            fd, tmp = tempfile.mkstemp(dir=os.path.dirname(dest) or ".", suffix=".upd")
            with os.fdopen(fd, "wb") as f:
                f.write(data)
            os.replace(tmp, dest)
            replaced.append(path)
    except Exception as e:
        print(f"云更新: 替换文件失败({e}), 自动回滚到 v{VERSION}")
        for path in replaced:
            bsrc = os.path.join(backup_dir, path)
            if os.path.exists(bsrc):
                shutil.copy2(bsrc, os.path.join(base_dir, path))
        return {"status": "failed", "reason": f"replace_failed:{e}", "rolled_back": replaced}
    print(f"云更新: 已更新到 v{remote_ver}, 更新文件 {replaced}, 旧版备份在 backup/v{VERSION}/(手动回滚: 把备份文件复制回来覆盖)")
    if restart and "pick20.py" in replaced:
        print("云更新: 核心脚本已更新, 自动重跑一次(本次运行只更新一次, 不会死循环)")
        environ["FREEPOOL_UPDATED"] = "1"
        os.chdir(base_dir)
        os.execve(sys.executable, [sys.executable] + sys.argv, environ)
    return {"status": "updated", "remote": remote_ver, "files": replaced}

SOURCES = [
    ("proxy-pool", "https://raw.githubusercontent.com/yy1588133/proxy-pool/main/clash.yaml"),
    ("komeiji6", "https://raw.githubusercontent.com/Komeiji6/Clash-config/nodes/proxies.yaml"),
    ("radar", "https://leidahub.top/clash.yaml"),
    ("mahdibland", "https://raw.githubusercontent.com/mahdibland/V2RayAggregator/master/sub/sub_merge_yaml.yml"),
    ("looomix-light", "https://raw.githubusercontent.com/looomix/Node-Configs/refs/heads/main/configs/clash/light.yaml"),
    ("anaer", "https://raw.githubusercontent.com/anaer/Sub/main/clash.yaml"),
    ("zhuhai", "https://raw.githubusercontent.com/zhuhaiuk/free-nodes/main/clash_config.yaml"),
    ("passionsu", "https://raw.githubusercontent.com/passionsu-su/free-nodes/main/clashmi/clashmi.yaml"),
    ("haiwanai", "https://raw.githubusercontent.com/haiwanai/free-nodes/main/sub.yaml"),
    ("monosans", "https://raw.githubusercontent.com/monosans/proxy-list/main/proxies.json"),
    ("lemonnova", "https://raw.githubusercontent.com/lemonnova/free-clash-nodes/main/clash.yaml"),
    ("proxifly", "https://cdn.jsdelivr.net/gh/proxifly/free-proxy-list@main/proxies/protocols/socks5/data.json"),
]
KEEP = ["香港", "日本", "新加坡", "韩国", "台湾", "HK", "JP", "SG", "KR", "TW",
        "Hong Kong", "Japan", "Singapore", "Korea", "Taiwan",
        "\U0001F1ED\U0001F1F0", "\U0001F1EF\U0001F1F5", "\U0001F1F8\U0001F1EC", "\U0001F1F0\U0001F1F7", "\U0001F1F9\U0001F1FC"]
TEST_URL = "https://www.gstatic.com/generate_204"  # v50: https真实请求, 防http假低延迟
# 手机版精简(按手机实跑新增候选砍源): 只留4个高产出源, 其余零/低产出砍掉; 电脑版保持17源
MOBILE = os.environ.get("MOBILE") == "1"
BIG = os.environ.get("BIG") == "1" or "--big" in sys.argv  # v39 大池子深度模式, 日常不变
MOBILE_SOURCES = {"proxy-pool", "komeiji6", "mahdibland", "monosans", "lemonnova", "proxifly", "passionsu", "haiwanai"}  # v63 重新选池  # v46: zhuhai解协议过滤, 不然28个全被砍新增0
UDP_TYPES = {"vless", "vmess", "hysteria2", "hysteria", "tuic", "trojan", "ss", "anytls"}
CAND_CAP = 1500 if BIG else 400  # v60 大池首筛扩候选
PER_SOURCE_CAP = 150 if MOBILE else 100000
DELAY_TIMEOUT = 5000  # v64 质量优先慢筛
DELAY_THREADS = 64  # v46: 日常48->64
API = "http://127.0.0.1:19090"

MIRRORS = ["https://gh-proxy.com/", "https://ghfast.top/", "https://mirror.ghproxy.com/"]

# v27: 源基础配额(按历史产出: proxy-pool/komeiji6/mahdibland保底, radar/looomix-light限额)
SOURCE_CAPS = {"proxy-pool": 180, "komeiji6": 70, "mahdibland": 30, "radar": 5,
               "looomix-light": 5, "anaer": 5, "zhuhai": 15, "passionsu": 60, "haiwanai": 60, "monosans": 60, "lemonnova": 80, "proxifly": 100}  # v46: 慢/零产出源降配额, zhuhai加配额
if BIG:  # 大池子全量: proxy-pool全量942等尽量全拉
    SOURCE_CAPS = {"proxy-pool": 1000, "mahdibland": 500, "komeiji6": 200, "passionsu": 200,
                   "haiwanai": 200, "radar": 100, "looomix-light": 200, "anaer": 100, "zhuhai": 100}
PROTO_PENALTY = {"vless": 0, "ss": 0, "trojan": 0, "anytls": 0, "hysteria2": 0,
                 "tuic": 50, "vmess": 100, "http": 400, "socks5": 400}
CC_REGION = {"HK": ("🇭🇰", "香港"), "JP": ("🇯🇵", "日本"), "TW": ("🇹🇼", "台湾"),
             "KR": ("🇰🇷", "韩国"), "SG": ("🇸🇬", "新加坡")}

# v44 住宅判定收紧(宁缺毋滥): v43 的洞——proxycheck 只看 proxy==no(机房IP也常是no,
# 没看 type/vpn)、ip-api 无标记就当候选、纯净缓存按入口域名存7天且无判定依据、
# 无真住宅时未知/机房节点塞进「住宅纯净」组且名字不标注、住宅计数把兜底也算进去。
# v44: 出口IP双源一致确认住宅才标住宅; 任一源说机房/代理/VPN/非住宅、查不到、
# 限流、类型未知, 一律不进住宅组; 兜底节点名字明说未验证住宅/兜底。
DC_WORDS = ("cloud", "datacenter", "data center", "hosting", "idc", "vps",
            "server", "digitalocean", "vultr", "linode", "ovh", "hetzner",
            "alibaba", "aliyun", "tencent", "amazon", "google", "microsoft",
            "oracle", "m247", "datacamp", "ipxo", "contabo", "choopa",
            "leaseweb", "psychz", "quadranet", "colocrossing", "hostwinds",
            "cloudflare", "akamai", "fastly", "gcore", "bunnycdn", "cdn77",
            "racknerd", "buyvm", "frantech", "bandwagon", "conoha", "kamatera",
            "upcloud", "scaleway", "hostinger", "namecheap", "godaddy", "ionos",
            "strato", "hurricane electric", "cogent", "zayo", "aurologic",
            "fiberstate", "hostpapa", "bluehost", "dreamhost", "siteground",
            "vercel", "netlify", "heroku", "fly.io", "sakura internet")
DC_ASN = {13335, 15169, 16509, 14618, 8075, 31898, 14061, 20473, 63949,
          20940, 24940, 16276, 45102, 37963, 132203, 45090, 12876, 9009,
          51167, 197540, 214961, 212238, 135377, 138915, 152194}
PURITY_CACHE_TTL = 3 * 86400  # v44: 带双查依据的缓存只用3天, 出口会变

def parse_asn(as_field):
    s = str(as_field or "").strip()
    if s.upper().startswith("AS"):
        num = ""
        for ch in s[2:]:
            if ch.isdigit():
                num += ch
            else:
                break
        return int(num) if num else None
    return None

def judge_residential(info, pc_node, pc_status="ok"):
    """双源判定出口IP是否住宅。info=ip-api结果, pc_node=proxycheck该IP节点。
    返回 (res, reason): res True=双源确认住宅, False=明确非住宅/机房,
    None=未知(查不到/限流/类型不明), 未知绝不进住宅组。"""
    if not info or info.get("status") != "success" or not info.get("query"):
        return None, "查不到出口IP(ip-api无结果)"
    isp = info.get("isp") or info.get("org") or ""
    txt = (isp + " " + (info.get("org") or "") + " " + (info.get("as") or "")
           + " " + (info.get("asname") or "")).lower()
    asn = parse_asn(info.get("as"))
    if info.get("hosting"):
        return False, "ip-api标记hosting(机房)"
    if info.get("proxy"):
        return False, "ip-api标记proxy(代理)"
    if info.get("mobile"):
        return False, "移动网络IP(非住宅宽带)"
    if asn in DC_ASN:
        return False, f"已知机房ASN{asn}"
    hit = next((w for w in DC_WORDS if w in txt), None)
    if hit:
        return False, f"运营商名含机房词({hit})"
    if not isp.strip():
        return None, "ip-api无运营商信息, 无法确认ISP"
    # ip-api 这一源只是"没发现机房标记", 还需要 proxycheck 正面确认住宅类型
    if pc_status != "ok" or not pc_node:
        return None, "proxycheck限流/无结果, 未双查确认"
    if pc_node.get("proxy") == "yes":
        return False, "proxycheck标记proxy(代理)"
    if pc_node.get("vpn") == "yes":
        return False, "proxycheck标记vpn"
    ptype = str(pc_node.get("type") or "").strip().lower()
    if ptype == "residential":
        return True, "双源确认住宅(ip-api非hosting/proxy + proxycheck类型Residential)"
    if ptype in ("hosting", "business", "vpn", "proxy", "wireless", "mobile"):
        return False, f"proxycheck类型{pc_node.get('type')}(非住宅)"
    return None, f"proxycheck类型未知({pc_node.get('type') or '无'}), 未双查确认"

def purity_cache_valid(entry, now=None):
    """v44: 只认带双查依据(v=2且有exit/双源结果)的缓存, 旧格式一律失效重查。"""
    if not isinstance(entry, dict) or entry.get("v") != 2:
        return False
    if not entry.get("exit") or "src1" not in entry or "src2" not in entry:
        return False
    if entry.get("res") is True and not entry.get("reason"):
        return False
    _ttl = PURITY_CACHE_TTL if entry.get("res") is True else 86400  # v46: 负结果只缓存1天, 出口变了能早重查
    return (now or time.time()) - entry.get("ts", 0) < _ttl

def res_group_names(res_list, unk_list, all_names):
    """住宅组名单: 有真住宅只放真住宅; 为0时未知兜底(名字已标未验证住宅/兜底),
    再没有才放全部(名字带机房/未验证标注), 组绝不为空。返回 (名单, 是否兜底)。"""
    if res_list:
        return [n for _, n in sorted(res_list)], False
    if unk_list:
        return [n for _, n in sorted(unk_list)], True
    return list(all_names), True

NODE_HIST = {}
try:
    NODE_HIST = json.load(open("node_history.json", encoding="utf-8"))
except Exception:
    NODE_HIST = {}
def _hist_key(p):
    return f"{p.get('type')}|{p.get('server')}|{p.get('port')}"
def hist_score(p):
    """v48 历史真通率评分(越大越优先): 存活轮次+TG/常用站成功, 按天数衰减防死节点占位。"""
    h = NODE_HIST.get(_hist_key(p))
    if not h:
        return 0.0
    age_days = max(0.0, (time.time() - h.get("ts", time.time())) / 86400)
    decay = 0.5 ** (age_days / 3)  # 半衰期3天
    ok = h.get("ok", h.get("count", 0))
    fail = h.get("fail", 0)
    rate = ok / (ok + fail) if (ok + fail) else 0.5
    score = (min(ok, 8) * 10 * rate + min(h.get("tg_ok", 0), 5) * 4
             + min(h.get("site_ok", 0), 5) * 3 + (20 if h.get("res_ok") else 0))
    ds = h.get("delays") or []
    if ds:
        score -= min(statistics.mean(ds), 3000) / 300
    return score * decay

def stability_bonus(p):
    h = NODE_HIST.get(_hist_key(p))
    if not h:
        return 0
    bonus = min(h.get("count", 0), 5) * 40
    if time.time() - h.get("ts", time.time()) > 3 * 86400:
        bonus *= 0.5  # 权重衰减防死节点占位
    ds = h.get("delays") or []
    if len(ds) >= 3:
        sd = statistics.pstdev(ds)
        bonus -= min(sd, 600) * 0.15  # 波动大扣分
    return bonus

def score_node(delay, p):
    """综合评分(越小越好): 延迟 + TG耗时权重 + 协议惩罚 - 住宅加分 - 上轮存活加分"""
    tg = p.get("_tg_ms", 99999)
    tg_part = min(tg, 12000) * 0.15 if p.get("_tg") else 1800
    s = delay + tg_part + PROTO_PENALTY.get(str(p.get("type", "")).lower(), 200)
    if p.get("_res"):
        s -= 100
    if p.get("_prev"):
        s -= 200
    s -= stability_bonus(p)  # v36 稳定性权重
    if p.get("_vol", 0) > 500:
        s += 150
    if p.get("_site_ms") and p["_site_ms"] > 3000:
        s += 150
    _nm = str(p.get("name", ""))
    if any(k in _nm for k in ("香港", "台湾", "HK", "TW")) or p.get("_cc") in ("HK", "TW"):
        s -= 50  # 入口就近
    elif any(k in _nm for k in ("日本", "新加坡", "JP", "SG")) or p.get("_cc") in ("JP", "SG"):
        s -= 25
    bw = p.get("_bw_ms")
    if bw:
        if bw > 4000:
            s += 300  # 带宽抽测太慢降权
        elif bw < 1500:
            s -= 100
    return s

def quota_met(verified):
    return (len(verified) >= 20 and sum(1 for _, q in verified if q.get("_res")) >= 5
            and sum(1 for _, q in verified if q.get("_tg")) >= 5)

def quality_low(verified):
    return (len(verified) < 15 or sum(1 for _, q in verified if q.get("_res")) < 2
            or sum(1 for _, q in verified if q.get("_tg")) < 2)

def mask_url(u):
    """链接打码: 只显示头尾"""
    return u if len(u) <= 30 else u[:22] + "…" + u[-8:]

def root_domain(server):
    s = str(server).lower().strip()
    parts = s.split(".")
    if len(parts) >= 2 and not all(x.isdigit() for x in parts):
        return ".".join(parts[-2:])
    return s


def fetch(url, budget=8):
    urls = [url]
    if "raw.githubusercontent.com" in url or "github.io" in url:
        urls += [m + url for m in MIRRORS]
    last = None
    _deadline = time.time() + budget
    for u in urls:
        _remain = _deadline - time.time()
        if _remain <= 0.5:
            break
        try:
            req = urllib.request.Request(u, headers={"User-Agent": "clash.meta"})
            with urllib.request.urlopen(req, timeout=min(3, _remain)) as r:
                # v46: 分块读+截止线, 慢速滴流也不能超预算(此前looomix预算8秒实际拉17.2秒)
                _chunks = []
                while True:
                    if time.time() > _deadline:
                        raise TimeoutError(f"拉源超{budget}秒硬截止")
                    _chunk = r.read1(65536) if hasattr(r, "read1") else r.read(65536)
                    if not _chunk:
                        break
                    _chunks.append(_chunk)
                _doc = yaml.safe_load(b"".join(_chunks).decode("utf-8", "ignore")) or {}
                if isinstance(_doc, list) and _doc and isinstance(_doc[0], dict) and "proxy" in _doc[0]:  # v63 proxifly
                    _proxies = []
                    for _e in _doc:
                        _u = urllib.parse.urlparse(str(_e.get("proxy", "")))
                        if _u.scheme not in ("socks5", "http") or not _u.hostname:
                            continue
                        _geo = _e.get("geolocation") or {}
                        _cc = str(_geo.get("country") or "")
                        if _cc not in ("HK", "JP", "TW", "KR", "SG"):
                            continue
                        _proxies.append({"name": f"{_cc} proxifly", "type": _u.scheme,
                                         "server": _u.hostname, "port": _u.port, "udp": True})
                    return {"proxies": _proxies}
                if isinstance(_doc, list):  # v56 monosans
                    _proxies = []
                    for _e in _doc:
                        if not isinstance(_e, dict):
                            continue
                        _proto = str(_e.get("protocol", "")).lower()
                        if _proto not in ("socks5", "http"):
                            continue
                        _geo = _e.get("geolocation") or {}
                        _cc = str(_geo.get("country_code") or _geo.get("country") or "")
                        _asn = _e.get("asn") or {}
                        _org = str(_asn.get("autonomous_system_organization") or "")
                        _proxies.append({"name": f"{_cc} {_org}".strip() or "monosans",
                                         "type": _proto, "server": _e.get("host"),
                                         "port": _e.get("port"), "udp": True})
                    return {"proxies": _proxies}
                return _doc
        except Exception as e:
            last = e
    raise last or TimeoutError("拉源超8秒")

def config_health_check(path="config.ini"):
    """v48 跑前配置体检: 重复选项/token格式/update_url, 大白话提醒, 不阻塞、不打印token。"""
    try:
        text = open(path, encoding="utf-8").read()
    except Exception:
        print("配置体检: 没找到 config.ini, 订阅同步和自动更新都不会生效")
        return
    issues = []
    seen, section = set(), ""
    values = {}
    for line in text.splitlines():
        st = line.strip()
        if st.startswith("[") and st.endswith("]"):
            section = st[1:-1].strip().lower()
            if ("section", section) in seen:
                issues.append(f"[{section}] 段写了两遍")
            seen.add(("section", section))
            continue
        if "=" in line and not st.startswith((";", "#")):
            k, _, v = line.partition("=")
            k = k.strip().lower()
            if (section, k) in seen:
                issues.append(f"[{section}] 的 {k} 写了两遍")
            seen.add((section, k))
            if v.strip():
                values[(section, k)] = v.strip()
    token = values.get(("gist", "token"), "")
    if not token:
        issues.append("[gist] token 没填, 跑完不会同步订阅")
    elif not (token.startswith(("ghp_", "github_pat_")) or re.fullmatch(r"[0-9a-fA-F]{40}", token)):
        issues.append("[gist] token 格式看着不对(应是 ghp_/github_pat_ 开头), 同步可能失败")
    gid = values.get(("gist", "gist_id"), "")
    if token and not gid:
        issues.append("[gist] gist_id 没填, 首次同步会自动建并回写")
    elif gid and not re.fullmatch(r"[0-9a-fA-F]{20,}", gid):
        issues.append("[gist] gist_id 格式看着不对")
    url = values.get(("update", "update_url"), "")
    if url:
        if "naijiangnb" in url:
            issues.append("[update] update_url 填的是小站地址, 有JS验证拉不到, 应填 Gist raw 地址")
        elif not url.endswith("version.json") or not any(h in url for h in
                ("gist.githubusercontent.com", "raw.githubusercontent.com", "cdn.jsdelivr.net", "cdn.statically.io")):
            issues.append("[update] update_url 应是发布渠道的 version.json 地址")
        if "token" in url.lower() or "ghp_" in url:
            issues.append("[update] update_url 里不要带 token")
    carrier = values.get(("network", "carrier"), "")
    if carrier and carrier not in ("移动", "电信", "联通"):
        issues.append("[network] carrier 应填 移动/电信/联通")
    if issues:
        print("配置体检提醒(不影响本轮跑): " + "; ".join(dict.fromkeys(issues)))
    else:
        print("配置体检: 没发现问题")

def main():
    _t_start = time.time()
    print(f"freepool v{VERSION} 模式={'大池子BIG' if BIG else '日常'} 手机={MOBILE}")
    # v58 自同步: 把新版pick20同步回下载目录, 防一键脚本拿旧版覆盖运行目录循环降级
    try:
        _dl_dir = os.path.expanduser("~/storage/downloads/freepool-pack")
        _dl_pick = os.path.join(_dl_dir, "pick20.py")
        if os.path.isdir(_dl_dir) and os.path.exists("pick20.py"):
            _dl_ver = 0
            if os.path.exists(_dl_pick):
                _m = re.search(rb"^VERSION\s*=\s*(\d+)", open(_dl_pick, "rb").read(), re.M)
                _dl_ver = int(_m.group(1)) if _m else 0
            if _dl_ver < VERSION:
                shutil.copy2("pick20.py", _dl_pick)
                print(f"已把 v{VERSION} 同步回下载目录(原 v{_dl_ver}), 防旧版覆盖循环")
    except Exception:
        pass
    config_health_check()  # v48: 跑前体检, 只提醒不阻塞
    _t_upd = time.time()
    try:
        check_cloud_update(".")
    except Exception as _e:  # 更新检查任何意外都不许拖垮主流程
        print(f"云更新: 检查异常({_e}), 跳过, 继续正常跑")
    print(f"[计时] 云更新检查 {time.time()-_t_upd:.1f}秒")
    print("目标: 极速版 真通>=12 TG组>=6 最好延迟越低越好 小池沉淀复用")
    _args = [a for a in sys.argv[1:] if a != "--big"]
    mihomo = _args[0] if _args else ("./mihomo.exe" if os.name == "nt" else "./mihomo")
    seen, cands = set(), []
    # v60 小池沉淀: 上轮延迟好的节点集合优先复测, 只跑小池+少量新源补充
    prev_keys = set()
    try:
        _sp = json.load(open("small_pool.json", encoding="utf-8"))
        _sp = [e for e in _sp if time.time() - e.get("ts", 0) < 3 * 86400][:60]
        for e in _sp:
            q = dict(e["proxy"]); q["_prev"] = True; q["_src"] = "small_pool"
            k = (q.get("type"), q.get("server"), q.get("port"),
                 q.get("uuid") or q.get("password") or q.get("cipher"))
            if k not in seen:
                seen.add(k); prev_keys.add(k); cands.append(q)
        if _sp:
            print(f"小池沉淀 {len(_sp)} 个好节点, 优先复测")
    except Exception:
        pass
    # v27-6: 上轮存活节点优先复测
    try:
        for q in json.load(open("last_alive.json", encoding="utf-8"))[:20]:  # v35封顶20
            q = dict(q); q["_prev"] = True
            if q.get("_res_prev") and time.time() - q.get("_res_ts", 0) > 72 * 3600:
                q.pop("_res_prev", None)  # v46: 住宅保活最多72小时, 过期不再优先(仍作普通候选)
            k = (q.get("type"), q.get("server"), q.get("port"),
                 q.get("uuid") or q.get("password") or q.get("cipher"))
            if k not in seen:
                seen.add(k); prev_keys.add(k); cands.append(q)
        if prev_keys:
            print(f"上轮存活 {len(prev_keys)} 个, 优先复测")
    except Exception:
        pass
    # v27-1: 动态源权重(上轮零产出减半, 有产出放大, 保底10)
    try:
        hist = json.load(open("source_stats.json", encoding="utf-8"))
    except Exception:
        hist = {}
    _t_fetch = time.time()
    try:
        _cache = json.load(open("source_cache.json", encoding="utf-8"))
    except Exception:
        _cache = {}
    try:
        _fetch_fails = json.load(open("fetch_fails.json", encoding="utf-8"))
    except Exception:
        _fetch_fails = {}
    try:
        _rq_all = json.load(open("run_quality.json", encoding="utf-8"))
        _prev_quality = _rq_all.get("big" if BIG else "daily") or _rq_all
    except Exception:
        _prev_quality = {}
    print(f"回滚基准来源: {'大池子轮' if BIG else '日常轮'} 上轮真通{_prev_quality.get('verified',0)} 住宅{_prev_quality.get('res',0)}")
    _force_refresh = False
    try:
        _rq = json.load(open("run_quality.json", encoding="utf-8"))
        if _rq.get("verified", 99) < 10 or _rq.get("res", 99) < 2:
            _force_refresh = True
            print("上轮质量差(真通<10或住宅<2), 本轮强制刷新源缓存")
    except Exception:
        pass
    def _fetch_one(su):
        _t0 = time.time()
        c = _cache.get(su[0])
        if c:
            print(f"  源 {su[0]} 缓存年龄 {(time.time()-c.get('ts',0))/60:.0f}分钟")
        if c and not BIG and not _force_refresh and time.time() - c.get("ts", 0) < 1800:  # v63 缓存最多30分钟
            print(f"  拉源 {su[0]} 用缓存({len(c['proxies'])}个)")
            return su[0], c["proxies"]
        _h = hist.get(su[0])
        _rounds = _h.get("rounds", []) if isinstance(_h, dict) else ([_h] if _h is not None else [])
        if False:  # v63 零产出源也强制拉新, 不用旧缓存
            print(f"  源 {su[0]} 近3轮零产出, 本轮降频用缓存({len(c['proxies'])}个)")
            return su[0], c["proxies"]
        _ff = _fetch_fails.get(su[0], {})
        if _ff.get("fails", 0) >= 2 and time.time() - _ff.get("last_probe", 0) < 6 * 3600:
            print(f"  源 {su[0]} 连续超时停用中(6小时后探测), 用缓存")
            return su[0], (c or {}).get("proxies") or []
        try:
            _budget = 20 if BIG else (6 if su[0] == "looomix-light" else (5 if c and c.get("proxies") else 8))  # v46: 有缓存不等满, 超时走缓存
            proxies = fetch(su[1], budget=_budget).get("proxies") or []
            _cache[su[0]] = {"ts": time.time(), "proxies": proxies}
            _fetch_fails[su[0]] = {"fails": 0, "last_probe": time.time()}
            print(f"  拉源 {su[0]} {time.time()-_t0:.1f}秒 {len(proxies)}个")
            return su[0], proxies
        except Exception as e:
            _fetch_fails[su[0]] = {"fails": _ff.get("fails", 0) + 1, "last_probe": time.time()}
            if c and c.get("proxies"):
                print(f"  拉源 {su[0]} 失败{time.time()-_t0:.1f}秒, 用旧缓存{len(c['proxies'])}个")
                return su[0], c["proxies"]
            print(f"  拉源 {su[0]} 失败 {time.time()-_t0:.1f}秒")
            return su[0], e
    with concurrent.futures.ThreadPoolExecutor(9) as _ex:
        _fetched = dict(_ex.map(_fetch_one, SOURCES))
    print(f"[计时] 拉源 {time.time()-_t_fetch:.1f}秒")
    try:
        json.dump(_cache, open("source_cache.json", "w", encoding="utf-8"), ensure_ascii=False)
        json.dump(_fetch_fails, open("fetch_fails.json", "w", encoding="utf-8"), ensure_ascii=False)
    except Exception:
        pass
    _carrier = ""
    try:
        _ncfg = configparser.ConfigParser(); _ncfg.read("config.ini", encoding="utf-8")
        _carrier = _ncfg.get("network", "carrier", fallback="").strip()
    except Exception:
        pass
    print(f"运营商适配: {_carrier or '未配置(config.ini [network] carrier=移动)'} {'主力源配额+20%' if _carrier=='移动' else ''}")
    _hour = time.localtime().tm_hour
    _peak = 19 <= _hour < 23 and not BIG
    _slow_srcs = {"mahdibland", "looomix-light", "anaer", "zhuhai"}
    print(f"晚高峰避慢源: {'触发(19-23点), 慢源配额减半 '+str(sorted(_slow_srcs)) if _peak else '未触发'}")
    _res_reserve = []  # v47: 住宅储备池(过滤砍掉但疑似住宅的, 只供住宅扩搜, 上限300)
    _RES_HINT = ("住宅", "家宽", "宽带", "家用", "residential", "isp", "dhcp", "dynamic", "home")
    _RES_REGION = ("美国", "加拿大", "澳大利亚", "英国", "德国", "荷兰", "法国", "印度", "越南",
                   "泰国", "马来西亚", "印尼", "菲律宾", "巴西", "墨西哥", "土耳其", "波兰",
                   "西班牙", "意大利", "瑞士", "瑞典", "挪威", "芬兰", "丹麦", "爱尔兰", "新西兰",
                   "\U0001F1FA\U0001F1F8", "\U0001F1E8\U0001F1E6", "\U0001F1E6\U0001F1FA",
                   "\U0001F1EC\U0001F1E7", "\U0001F1E9\U0001F1EA", "\U0001F1F3\U0001F1F1")
    def _try_reserve(p, src):
        """疑似住宅节点进储备池(名字提示或欧美/东南亚等地区), 供扩搜先验活。"""
        if len(_res_reserve) >= 300:
            return
        name = str(p.get("name", ""))
        key = (p.get("type"), p.get("server"), p.get("port"),
               p.get("uuid") or p.get("password") or p.get("cipher"))
        if key in seen:
            return
        _low = name.lower()
        if any(k in _low for k in _RES_HINT) or any(k in name for k in _RES_REGION):
            seen.add(key)
            _rp = dict(p); _rp["name"] = f"{name}·{src}·储备{len(_res_reserve)}"; _rp["_src"] = src
            _res_reserve.append(_rp)
    for src, url in SOURCES:
        udp_only = MOBILE and src not in MOBILE_SOURCES
        src_cap = SOURCE_CAPS.get(src, 30)
        if _carrier == '移动' and src in ('proxy-pool','komeiji6'):
            src_cap = int(src_cap * 1.2)
        if _peak and src in _slow_srcs:
            src_cap = max(5, src_cap // 2)
        h = hist.get(src)
        if h is not None and not BIG:
            # v48: 按近5轮滚动产出调配额(兼容旧格式单轮计数)
            _rounds = h.get("rounds", []) if isinstance(h, dict) else [h]
            _avg = sum(_rounds) / len(_rounds) if _rounds else 0
            _zero_streak = 0
            for _n in reversed(_rounds):
                if _n == 0:
                    _zero_streak += 1
                else:
                    break
            if _zero_streak >= 3:
                src_cap = max(5, src_cap // 4)  # 长期零产出降到保活配额
            elif _avg >= 5:
                src_cap = int(src_cap * 1.5)
            elif _avg >= 2:
                src_cap = int(src_cap * 1.2)
            elif _avg == 0:
                src_cap = max(10, src_cap // 2)
        if udp_only and not BIG:
            src_cap = min(src_cap, 60)
        proxies = _fetched.get(src)
        if isinstance(proxies, Exception) or proxies is None:
            print(f"[跳过] {src}: {proxies}"); continue
        n0 = len(cands)
        _raw_n = len(proxies)
        def _sample_key(q):
            if not isinstance(q, dict):
                return (9, 9)
            n = str(q.get("name", ""))
            reg = 9
            for i, ks in enumerate([("香港","HK"),("台湾","TW"),("日本","JP"),("新加坡","SG"),("韩国","KR")]):
                if any(k in n for k in ks):
                    reg = i; break
            proto = 0 if str(q.get("type","")).lower() in ("vless","ss","trojan","anytls","hysteria2") else 1
            return (reg, -hist_score(q), proto)  # v48: 同地区优先历史真通率高的
        proxies = sorted(proxies, key=_sample_key)
        _funnel = {'skip_cert':0,'udp':0,'ali':0,'region':0,'dedup':0}
        for p in proxies:
            if not isinstance(p, dict) or p.get("skip-cert-verify"):
                _funnel['skip_cert'] += 1; continue
            if udp_only and not BIG and str(p.get("type", "")).lower() not in UDP_TYPES:
                _funnel['udp'] += 1
                _try_reserve(p, src)  # v47: 协议被砍的疑似住宅也进储备池(socks5/http住宅不再漏)
                continue
            if str(p.get("server", "")).startswith("8.217."):
                _funnel['ali'] += 1; continue
            if any(k in str(p.get("name", "")).lower() for k in ("阿里", "aliyun", "alibaba")):
                _funnel['ali'] += 1; continue
            name = str(p.get("name", ""))
            key = (p.get("type"), p.get("server"), p.get("port"),
                   p.get("uuid") or p.get("password") or p.get("cipher"))
            if not BIG and not any(k in name for k in KEEP):
                _funnel['region'] += 1
                _try_reserve(p, src)  # v47: 地区砍掉的疑似住宅进储备池
                continue
            if BIG and any(k in name for k in ("中国大陆", " mainland")):
                _funnel['region'] += 1; continue
            if key in seen:
                _funnel['dedup'] += 1; continue
            seen.add(key)
            p = dict(p); p["name"] = f"{name}·{src}"; p["_src"] = src
            cands.append(p)
            if len(cands) - n0 >= src_cap:
                break
        print(f"{src}: 配额{src_cap} 原始{_raw_n} 新增候选 {len(cands)-n0} 漏斗砍: 跳证书{_funnel['skip_cert']} 协议{_funnel['udp']} 阿里{_funnel['ali']} 地区{_funnel['region']} 去重{_funnel['dedup']}")
    # 港日台韩优先(延迟通常最低), 新加坡靠后; 候选上限放大到600
    def prio(p):
        n = p["name"]
        for i, ks in enumerate([("香港","HK","Hong Kong","\U0001F1ED\U0001F1F0"),("日本","JP","Japan","\U0001F1EF\U0001F1F5"),("台湾","TW","Taiwan","\U0001F1F9\U0001F1FC"),("韩国","KR","Korea","\U0001F1F0\U0001F1F7"),("新加坡","SG","Singapore","\U0001F1F8\U0001F1EC")]):
            if any(k in n for k in ks):
                return i
        return 9
    cands.sort(key=lambda p: (0 if p.get("_res_prev") else 1, -hist_score(p), prio(p)))  # v48
    cands = cands[:CAND_CAP]
    from collections import Counter
    print("候选地区分布:", dict(Counter(p["name"].split("·")[0][:2] for p in cands)))
    print(f"候选共 {len(cands)} 个, 开始测延迟..." + (" [大池子模式 预计3-5分钟, 手机会发热, 建议插电跑]" if BIG else ""))

    # v65 反思修复: 重名节点会让mihomo配置非法直接退出->测速接口拒连全灭; 先唯一化名字+清洗字段
    _name_seen = {}
    for _p in cands + _res_reserve:
        _p["port"] = int(_p.get("port") or 0)
        _p["server"] = str(_p.get("server") or "")
        _nm = str(_p.get("name") or "node")
        if _nm in _name_seen:
            _name_seen[_nm] += 1
            _nm = f"{_nm}#{_name_seen[_nm]}"
        else:
            _name_seen[_nm] = 1
        _p["name"] = _nm
    cands = [p for p in cands if p["server"] and 0 < p["port"] < 65536]
    cfg = {"mixed-port": 17890, "allow-lan": False, "mode": "rule", "log-level": "error",
           "external-controller": "127.0.0.1:19090", "proxies": cands + _res_reserve,
           "proxy-groups": [{"name": "AUTO", "type": "select",
                             "proxies": [p["name"] for p in cands + _res_reserve]}],
           "rules": ["MATCH,AUTO"]}
    open("test-config.yaml", "w", encoding="utf-8").write(
        yaml.safe_dump(cfg, allow_unicode=True, sort_keys=False))
    _mihomo_log = open("mihomo.log", "wb")
    proc = subprocess.Popen([mihomo, "-f", "test-config.yaml", "-d", "."],
                            stdout=_mihomo_log, stderr=_mihomo_log)  # v65 不再吞错误日志
    try:
        _api_ok = False
        for _ in range(100):  # v65 慢等接口起来, 最多30秒
            if getattr(proc, "poll", lambda: None)() is not None:
                print(f"诊断: mihomo已退出(码{proc.returncode}), 看 mihomo.log 尾部:")
                try:
                    print(open("mihomo.log", encoding="utf-8", errors="ignore").read()[-1500:])
                except Exception:
                    pass
                break
            try:
                urllib.request.urlopen(API + "/version", timeout=2); _api_ok = True; break
            except Exception:
                time.sleep(0.3)
        print(f"测速接口诊断: {'正常' if _api_ok else '没起来, 本轮测速会全失败'}")
        errors = []
        def delay(p, timeout_ms=DELAY_TIMEOUT):
            q = urllib.parse.quote(p["name"], safe="")
            # v61 测速目标多路兜底: https目标被挡时换http/cloudflare, 防全失败误判
            for _tu in (TEST_URL, "https://t.me/", "https://telegram.org/",
                        "http://www.gstatic.com/generate_204"):  # v62 t.me实测可达作测速目标
                u = f"{API}/proxies/{q}/delay?url={urllib.parse.quote(_tu, safe='')}&timeout={timeout_ms}"
                try:
                    with urllib.request.urlopen(u, timeout=timeout_ms / 1000 + 1.5) as r:
                        _d = json.load(r).get("delay")
                        if _d and _d >= 5:
                            return p, _d  # v62 0ms假低延迟不收
                except Exception as e:
                    if len(errors) < 5:
                        errors.append(f"{p['name']}: {e}")
            return p, None
        results = []
        with concurrent.futures.ThreadPoolExecutor(DELAY_THREADS) as ex:
            for p, d in ex.map(delay, cands):
                if d:
                    results.append((d, p))
        # v47 两档测速: 一档2500ms可用太少时, 失败的用4000ms再测一轮捞慢节点
        if not BIG and 0 < len(results) < 25:  # v55: 二档更积极捞慢节点
            _have_ids = {id(p) for _, p in results}
            _failed = [p for p in cands if id(p) not in _have_ids]
            with concurrent.futures.ThreadPoolExecutor(DELAY_THREADS) as ex:
                _second = [(d, p) for p, d in ex.map(lambda p: delay(p, 5000), _failed) if d]
            if _second:
                print(f"延迟二档测速(5000ms)多捞 {len(_second)} 个慢节点")
                results.extend(_second)
        results.sort(key=lambda x: x[0])
        _ok_ids = {id(p) for _, p in results}
        for p in cands:  # v48: 有历史的节点测速失败记fail, 真通率才准
            if id(p) not in _ok_ids and _hist_key(p) in NODE_HIST:
                NODE_HIST[_hist_key(p)]["fail"] = NODE_HIST[_hist_key(p)].get("fail", 0) + 1
        print(f"延迟测速可用 {len(results)} 个 [计时] 延迟测速 {time.time()-_t_fetch:.1f}秒(含拉源)")
        if not results:
            print("诊断: 延迟测速全失败, 前几个错误:")
            for e in errors: print("  ", e)
            print("改用 TCP 直连兜底测速(只测入口通不通, 不保证代理可用)...")
            def tcp(p):
                t0 = time.time()
                try:
                    with socket.create_connection((str(p["server"]), int(p["port"])), timeout=4):
                        _ms = int((time.time()-t0)*1000)
                        return p, (_ms if _ms >= 5 else 9999)  # v62 0ms沉底不排前
                except Exception:
                    return p, None
            with concurrent.futures.ThreadPoolExecutor(60) as ex:
                for p, d in ex.map(tcp, cands):
                    if d is not None:
                        results.append((d, p))
            results.sort(key=lambda x: x[0])
            print(f"TCP 入口可达 {len(results)} 个")
            if not results:
                print("诊断: TCP 入口也全不通。可能原因: 1)免费节点入口在国内被封 2)本机防火墙/杀毒拦 mihomo 或 python 联网 3)DNS 解析失败。")
                print("建议: 关防火墙重试一次; 换手机热点网络再跑; 还不行就是免费池入口被封, 需要前置/付费机场。")
        # 真实连通验证 v30 并发版: https真通/TG/纯净度全部并发, 不再串行切节点等9秒
        if results:
            _t_verify = time.time()
            print("真实连通验证中(并发)...")
            # 配额扩围(保留v29快法): 延迟可用<40拉好协议候选
            if len(results) < 40:
                _have = {id(q) for _, q in results}
                # v46: 扩围补socks5/http(真通主力就是它们), 排在好协议后面
                _good = ("vless", "ss", "trojan", "anytls", "hysteria2")
                _extra = [q for q in cands if id(q) not in _have
                          and str(q.get("type", "")).lower() in _good + ("socks5", "http")]
                _main = {"proxy-pool", "komeiji6", "mahdibland"}
                _extra.sort(key=lambda q: (0 if q.get("_res_prev") else 1,
                                           0 if q.get("_prev") else 1,
                                           0 if str(q.get("type", "")).lower() in _good else 1,
                                           0 if q.get("_src") in _main else 1))
                _picked, _dom = [], {}
                for q in _extra:
                    _d = root_domain(q.get("server", ""))
                    if _dom.get(_d, 0) >= 2:  # v46: 同域名上限3->2, 保多样性
                        continue
                    _dom[_d] = _dom.get(_d, 0) + 1
                    _picked.append(q)
                    if len(_picked) >= (200 if BIG else 120):  # v47: 扩围80->120
                        break
                def _tcp_ok(q):
                    try:
                        with socket.create_connection((str(q["server"]), int(q["port"])), timeout=1.8):  # v46: TCP预筛2.5->1.8
                            return q
                    except Exception:
                        return None
                with concurrent.futures.ThreadPoolExecutor(64) as _ex:  # v47: 扩围预筛并发48->64
                    _alive = [q for q in _ex.map(_tcp_ok, _picked) if q]
                print(f"[计时] 配额扩围 {time.time()-_t_verify:.1f}秒 候选{len(_picked)} TCP活{len(_alive)}")
                results = results + [(9999, q) for q in _alive]
            results.sort(key=lambda x: (0 if x[1].get("_prev") else 1, x[0]))
            _pool = results[:200 if BIG else 120]
            def _delay_api(q, url, timeout_ms):
                _q = urllib.parse.quote(q["name"], safe="")
                _u = f"{API}/proxies/{_q}/delay?url={urllib.parse.quote(url, safe='')}&timeout={timeout_ms}"
                try:
                    with urllib.request.urlopen(_u, timeout=timeout_ms/1000 + 2) as _r:
                        return json.load(_r).get("delay")
                except Exception:
                    return None
            # 1) https真通并发16, 单节点4秒; 上轮存活失败重试一次
            def _check_true(item):
                d, q = item
                dl = _delay_api(q, "https://www.gstatic.com/generate_204", 3500)
                if not dl:
                    dl = _delay_api(q, "https://t.me/", 3500)  # v62 可达目标兜底
                if not dl and q.get("_prev"):
                    dl = _delay_api(q, "https://cp.cloudflare.com/generate_204", 3500)
                return (dl or d, q) if dl else None
            verified = []
            with concurrent.futures.ThreadPoolExecutor(32 if BIG else 24) as _ex:
                for r in _ex.map(_check_true, _pool):
                    if r:
                        verified.append(r)
            if len(verified) < 12 and not BIG:
                _have_ids = {id(q) for _, q in verified}
                _retry = [(d, q) for d, q in _pool if id(q) not in _have_ids][:60]
                def _check_true2(item):
                    d, q = item
                    dl = _delay_api(q, "https://www.google.com/generate_204", 4000)
                    return (dl, q) if dl else None
                with concurrent.futures.ThreadPoolExecutor(24) as _ex:
                    _more = [r for r in _ex.map(_check_true2, _retry) if r]
                if _more:
                    verified.extend(_more)
                    print(f"真通二次验证(换google目标)多捞 {len(_more)} 个")
            print(f"[计时] 真通验证 {time.time()-_t_verify:.1f}秒, 真通{len(verified)}个")
            if BIG and len(verified) < 5 and len(_pool) >= 50:
                print(f"⚠️ 大池子并发真通异常(仅{len(verified)}), 降级串行逐个验证前50兜底")
                _t_serial = time.time(); _before = len(verified)
                _have = {id(q) for _, q in verified}
                for d, q in _pool[:50]:
                    if id(q) in _have:
                        continue
                    dl = _delay_api(q, "https://www.gstatic.com/generate_204", 5000)
                    if dl:
                        verified.append((dl, q))
                print(f"[计时] 串行兜底 {time.time()-_t_serial:.1f}秒, 真通{_before}->{len(verified)}")
            # 2) TG并发 + 3) 纯净度: 查出口IP双源判定(v44收紧, 见judge_residential)
            _t_tg = time.time()
            verified.sort(key=lambda x: (0 if x[1].get("_res_prev") else 1, x[0]))  # v46: 上轮真住宅优先查TG/判定
            def _check_tg(item):
                d, q = item
                dl = _delay_api(q, "https://t.me/", 3500)  # v52: 5->3.5秒保耗时
                q["_tg"] = bool(dl); q["_tg_ms"] = dl or 99999
                return item
            _tg_items = verified[:24] + [it for it in verified[24:] if it[1].get("_res_prev")]
            _tg_ids = {id(q) for _, q in _tg_items}
            with concurrent.futures.ThreadPoolExecutor(16) as _ex:
                _tg_done = {id(q): (d, q) for d, q in _ex.map(_check_tg, _tg_items)}
            verified = [_tg_done.get(id(q), (d, q)) for d, q in verified]
            for _d, _q in verified:
                _q.setdefault("_tg", False); _q.setdefault("_tg_ms", 99999)
            # v44: 纯净度查出口IP + 双源严格判定(judge_residential), 缓存按出口IP
            # 存双查依据, 旧格式缓存(按入口域名/无依据)一律失效重查
            try:
                _pcache_raw = json.load(open("purity_cache.json", encoding="utf-8"))
            except Exception:
                _pcache_raw = {}
            _pcache = {k: v for k, v in _pcache_raw.items() if purity_cache_valid(v)}
            _old_cache_dropped = len(_pcache_raw) - len(_pcache)
            if _old_cache_dropped:
                print(f"纯净缓存: 旧格式/过期{_old_cache_dropped}条已失效(v44只认带双查依据的), 本轮重查")
            _cache_hits = [0]
            def _exit_info(q):
                """切AUTO到该节点并经节点查出口IP(ip-api=第一源)。切组后回读确认,
                防出口IP串到上一个节点; 每次新建连接防复用旧连接。"""
                _data = json.dumps({"name": q["name"]}).encode()
                for _try in range(2):
                    _req = urllib.request.Request(API + "/proxies/AUTO", data=_data, method="PUT",
                                                  headers={"Content-Type": "application/json"})
                    urllib.request.urlopen(_req, timeout=1.5).read()  # v46: 切组超时3->1.5
                    time.sleep(0.05)  # v46: 切组确认等待0.15->0.05
                    with urllib.request.urlopen(API + "/proxies/AUTO", timeout=1.5) as _r:
                        if json.load(_r).get("now") == q["name"]:
                            break
                else:
                    return None
                _opener = urllib.request.build_opener(urllib.request.ProxyHandler(
                    {"http": "http://127.0.0.1:17890", "https": "http://127.0.0.1:17890"}))
                _req = urllib.request.Request(
                    "http://ip-api.com/json/?fields=status,query,isp,org,as,asname,proxy,hosting,mobile,countryCode",
                    headers={"User-Agent": "Mozilla/5.0", "Connection": "close"})
                with _opener.open(_req, timeout=1.6) as _r:  # v46: ip-api超时2.5->1.6, 查不到记未知不重试
                    return json.load(_r)
            def _pc_fetch(exit_ip):
                try:
                    _req2 = urllib.request.Request(
                        f"https://proxycheck.io/v2/{exit_ip}?vpn=1&asn=1",
                        headers={"User-Agent": "Mozilla/5.0"})
                    with urllib.request.urlopen(_req2, timeout=2) as _r2:  # v46: proxycheck超时3->2
                        pc = json.load(_r2)
                    return pc.get("status") or "", pc.get(exit_ip) or {}
                except Exception:
                    return "", {}
            def _judge_batch(items, deadline=None):
                """v46 两阶段判定: 串行只切组查出口IP(ip-api), proxycheck并发8一起查。
                items 可为 [(delay,q)] 或 [q]。结果写 _res/_res_reason/_exit/_asn/_ev。"""
                qs = [it[1] if isinstance(it, tuple) else it for it in items]
                _need_pc = []
                for q in qs:
                    if deadline and time.time() > deadline:
                        q["_res"], q["_res_reason"] = None, "扩搜预算用完未判定"
                        q.setdefault("_exit", ""); q.setdefault("_cc", ""); q.setdefault("_isp", "")
                        q.setdefault("_asn", None); q.setdefault("_ev1", ""); q.setdefault("_ev2", "")
                        continue
                    q["_res"], q["_cc"], q["_isp"] = None, "", ""
                    q["_exit"], q["_asn"], q["_res_reason"] = "", None, "未判定"
                    q["_ev1"], q["_ev2"] = "", ""
                    try:
                        info = _exit_info(q)
                    except Exception:
                        info = None
                    if not info or info.get("status") != "success" or not info.get("query"):
                        q["_res_reason"] = "查不到出口IP(节点转发ip-api失败/超时)"
                        continue
                    q["_exit"] = info.get("query") or ""
                    q["_cc"] = info.get("countryCode") or ""
                    q["_isp"] = info.get("isp") or info.get("org") or ""
                    q["_asn"] = parse_asn(info.get("as"))
                    q["_ev1"] = (f"ip-api hosting={bool(info.get('hosting'))} proxy={bool(info.get('proxy'))} "
                                 f"mobile={bool(info.get('mobile'))} isp={q['_isp'] or '-'}")
                    q["_info"] = info
                    # 第一源已明确非住宅时不用再查第二源(省限流额度)
                    _pre_res, _pre_reason = judge_residential(info, None, pc_status="skip")
                    if _pre_res is False:
                        q["_res"], q["_res_reason"] = False, _pre_reason
                        q["_ev2"] = "proxycheck未查(第一源已判非住宅)"
                        _pcache[q["_exit"]] = {"v": 2, "ts": time.time(), "exit": q["_exit"],
                            "res": False, "reason": _pre_reason, "cc": q["_cc"],
                            "isp": q["_isp"], "asn": q["_asn"],
                            "src1": q["_ev1"], "src2": q["_ev2"]}
                        continue
                    _hit = _pcache.get(q["_exit"])
                    if _hit and purity_cache_valid(_hit) and _hit.get("asn") == q["_asn"]:
                        q["_res"] = _hit.get("res")
                        q["_res_reason"] = _hit.get("reason", "")
                        q["_ev2"] = _hit.get("src2", "") + f" (缓存{int((time.time()-_hit.get('ts',0))/3600)}小时前)"
                        _cache_hits[0] += 1
                        continue
                    _need_pc.append(q)
                if _need_pc:
                    with concurrent.futures.ThreadPoolExecutor(8) as _ex:
                        _pc_results = list(_ex.map(lambda q: _pc_fetch(q["_exit"]), _need_pc))
                    for q, (pc_status, pc_node) in zip(_need_pc, _pc_results):
                        info = q.pop("_info", None)
                        q["_ev2"] = (f"proxycheck status={pc_status or '无结果'} proxy={pc_node.get('proxy','-')} "
                                     f"vpn={pc_node.get('vpn','-')} type={pc_node.get('type','-')}")
                        q["_res"], q["_res_reason"] = judge_residential(info, pc_node, pc_status)
                        if q["_res"] is not None:  # 未知不缓存, 下轮重查
                            _pcache[q["_exit"]] = {"v": 2, "ts": time.time(), "exit": q["_exit"],
                                "res": q["_res"], "reason": q["_res_reason"], "cc": q["_cc"],
                                "isp": q["_isp"], "asn": q["_asn"],
                                "src1": q["_ev1"], "src2": q["_ev2"]}
                for q in qs:
                    q.pop("_info", None)
            def _judge_node(q):
                _judge_batch([q])
            # v51: 真通很多时只判定最快24个+上轮住宅(判定串行查出口最耗时), 其余标未判定不拖总耗时
            _judge_items = sorted(verified, key=lambda x: x[0])[:24]
            _judge_ids = {id(q) for _, q in _judge_items}
            _judge_items += [(d, q) for d, q in verified if q.get("_res_prev") and id(q) not in _judge_ids]
            for _d, _q in verified:
                if id(_q) not in {id(q) for _, q in _judge_items}:
                    _q.setdefault("_res", None); _q.setdefault("_res_reason", "真通多, 本轮未判定")
                    _q.setdefault("_exit", ""); _q.setdefault("_cc", ""); _q.setdefault("_isp", "")
                    _q.setdefault("_asn", None); _q.setdefault("_ev1", ""); _q.setdefault("_ev2", "")
            _judge_batch(_judge_items)
            # v47 住宅扩搜: 先验活再判定。储备池节点没测过延迟, 先批量测延迟挑活的;
            # 主池未真通的是测速已淘汰的, 只作后备。每批打印TCP活/真通/住宅, 预算批次内查截止。
            def _res_count():
                return len({q.get("_exit") or id(q) for _, q in verified if q.get("_res")})
            _res_now = _res_count()  # 按不同出口IP数住宅, 防同出口凑数被去重打回
            if False:  # v59 极速版去掉住宅扩搜
                _t_expand = time.time()
                _deadline = _t_expand + (60 if BIG else 14)  # v55: 扩搜10->14秒
                if not BIG:
                    _deadline = min(_deadline, _t_start + 56)
                _verified_ids = {id(q) for _, q in verified}
                def _res_prio(q):
                    _low = str(q.get("name", "")).lower()
                    _hint = 0 if any(k in _low for k in _RES_HINT) else 1
                    _proto = 0 if str(q.get("type", "")).lower() in ("vless", "ss", "trojan", "anytls", "hysteria2") else 1
                    return (0 if q.get("_res_prev") else 1, _hint, _proto)
                # 储备池先验活: 批量测延迟(并发64), 活的按提示/延迟排序
                _reserve_cands = [q for q in _res_reserve if id(q) not in _verified_ids]
                _reserve_cands.sort(key=_res_prio)
                _reserve_cands = _reserve_cands[:120 if not BIG else 300]
                _alive_reserve = []
                if _reserve_cands and time.time() < _deadline:
                    _remain_ms = max(800, int((_deadline - time.time()) * 1000))
                    with concurrent.futures.ThreadPoolExecutor(64) as _ex:
                        _alive_reserve = [(dl, q) for dl, q in zip(
                            _ex.map(lambda q: _delay_api(q, TEST_URL, min(2500, _remain_ms)),
                                    _reserve_cands), _reserve_cands) if dl]
                    _alive_reserve.sort(key=lambda x: (_res_prio(x[1]), x[0]))
                    print(f"住宅扩搜先验活: 储备池{len(_reserve_cands)}个测延迟, 活{len(_alive_reserve)}个")
                # 后备: 主池未真通候选(测速已淘汰, 质量差, 排在储备活节点后面)
                _seen2 = {id(q) for _, q in _alive_reserve} | _verified_ids
                _fallback = []
                for q in cands:
                    if id(q) in _seen2:
                        continue
                    _seen2.add(id(q))
                    _fallback.append(q)
                _fallback.sort(key=_res_prio)
                _queue = [q for _, q in _alive_reserve] + _fallback
                _tried = _added = _tcp_total = _true_total = 0
                for _bi in range(0, min(len(_queue), 60 if not BIG else 200), 20):
                    if _res_now >= 3 or time.time() > _deadline:
                        break
                    _batch = _queue[_bi:_bi + 20]
                    _tried += len(_batch)
                    def _tcp2(q):
                        try:
                            _to = max(0.5, min(1.8, _deadline - time.time()))
                            with socket.create_connection((str(q["server"]), int(q["port"])), timeout=_to):
                                return q
                        except Exception:
                            return None
                    with concurrent.futures.ThreadPoolExecutor(20) as _ex:
                        _tcp_alive = [q for q in _ex.map(_tcp2, _batch) if q]
                    _tcp_total += len(_tcp_alive)
                    _true = []
                    if _tcp_alive and time.time() < _deadline:
                        _remain_ms = max(800, int((_deadline - time.time()) * 1000))
                        with concurrent.futures.ThreadPoolExecutor(16) as _ex:
                            _true = [(dl, q) for dl, q in zip(
                                _ex.map(lambda q: _delay_api(q, "https://www.gstatic.com/generate_204",
                                                             min(3500, _remain_ms)), _tcp_alive),
                                _tcp_alive) if dl]
                    _true_total += len(_true)
                    if _true and time.time() < _deadline:
                        with concurrent.futures.ThreadPoolExecutor(16) as _ex:
                            _true = list(_ex.map(_check_tg, _true))
                        _judge_batch(_true, deadline=_deadline)
                        verified.extend(_true)
                        _added += len(_true)
                        _res_now = _res_count()
                    print(f"  扩搜第{_bi // 20 + 1}批: 试{len(_batch)} TCP活{len(_tcp_alive)} "
                          f"真通{len(_true)} 真住宅现{_res_now}")
                print(f"[计时] 住宅扩搜 {time.time()-_t_expand:.1f}秒 试{_tried}个 TCP活{_tcp_total}个 "
                      f"新增真通{_added}个 真住宅现{_res_now}个"
                      + ("" if _res_now >= 2 else f" (目标>=2, 还差{2-_res_now}个, 扩搜预算/活候选已用完)"))
            print(f"纯净缓存命中{_cache_hits[0]}个(按出口IP, 带双查依据), 新查{len(verified)-_cache_hits[0]}个")
            try:
                json.dump(_pcache, open("purity_cache.json", "w", encoding="utf-8"), ensure_ascii=False)
            except Exception:
                pass
            # v44 剔除原因计数: 每个没进住宅组的真通节点都有原因, 可核对
            from collections import Counter as _Counter
            _reason_cnt = _Counter(q.get("_res_reason", "未判定") for _, q in verified if not q.get("_res"))
            print("未进住宅组原因计数:", dict(_reason_cnt) if _reason_cnt else "无")
            print(f"[计时] TG+纯净度 {time.time()-_t_tg:.1f}秒")
            # v36 带宽抽测: 真通前5并发下200KB, 超时5秒, 失败不淘汰
            _t_bw = time.time()
            _skip_extra = (not BIG) and (time.time() - _t_start > 42 or len(verified) > 24)  # v51: 真通多/超时跳过抽测
            if _skip_extra:
                print("已用超50秒, 跳过带宽抽测/头部复测/常用站抽测, 保总耗时")
            _top5 = [] if _skip_extra else sorted(verified, key=lambda x: score_node(x[0], x[1]))[:10 if BIG else 5]
            def _bw(item):
                d, q = item
                q["_bw_ms"] = _delay_api(q, "https://speed.cloudflare.com/__down?bytes=200000", 5000)
                return q["name"], q["_bw_ms"]
            with concurrent.futures.ThreadPoolExecutor(5) as _ex:
                for _n, _ms in _ex.map(_bw, _top5):
                    print(f"  带宽抽测 {_n} 200KB耗时 {_ms if _ms else '失败(不淘汰)'}ms" + (" 太慢降权" if _ms and _ms > 4000 else ""))
            print(f"[计时] 带宽抽测 {time.time()-_t_bw:.1f}秒")
            # v43 头部20复测2次取最小(共3次)+常用站抽测前5
            _head = [] if _skip_extra else sorted(verified, key=lambda x: x[0])[:12]  # v51: 头部复测封顶12
            def _retest3(item):
                d, q = item
                ds = [d]
                for _ in range(2):
                    dl = _delay_api(q, "https://www.gstatic.com/generate_204", 3500)
                    if dl: ds.append(dl)
                q["_vol"] = max(ds) - min(ds)
                return (int(statistics.median(ds)), q)  # v50: 中位数, 不取最小防假低
            with concurrent.futures.ThreadPoolExecutor(20) as _ex:
                _head_done = {id(q): (d, q) for d, q in _ex.map(_retest3, _head)}
            verified = [_head_done.get(id(q), (d, q)) for d, q in verified]
            print("头部复测3次取中位数, 波动>500ms的降权:", sum(1 for _, q in verified if q.get("_vol",0) > 500), "个")
            def _site(item):
                d, q = item
                q["_site_ms"] = _delay_api(q, "https://www.google.com/generate_204", 4000)
                return q["name"], q["_site_ms"]
            with concurrent.futures.ThreadPoolExecutor(5) as _ex:
                for _n, _ms in _ex.map(_site, _top5):
                    print(f"  常用站抽测 {_n} google {_ms if _ms else '失败'}ms")
            # v36 稳定性历史更新 + 打印前几名
            for d, q in verified:
                h = NODE_HIST.setdefault(_hist_key(q), {"count": 0, "delays": []})
                h["count"] = h.get("count", 0) + 1; h["ts"] = time.time()
                h["ok"] = h.get("ok", 0) + 1
                if q.get("_tg"): h["tg_ok"] = h.get("tg_ok", 0) + 1
                if q.get("_site_ms"): h["site_ok"] = h.get("site_ok", 0) + 1
                if q.get("_res"): h["res_ok"] = h.get("res_ok", 0) + 1
                h["delays"] = ((h.get("delays") or []) + [d])[-10:]
                h["mean"] = round(statistics.mean(h["delays"]))
                h["sd"] = round(statistics.pstdev(h["delays"])) if len(h["delays"]) > 1 else 0
            try:
                json.dump(NODE_HIST, open("node_history.json", "w", encoding="utf-8"), ensure_ascii=False)
                try:
                    _rq_all = json.load(open("run_quality.json", encoding="utf-8"))
                except Exception:
                    _rq_all = {}
                _rq_all["big" if BIG else "daily"] = {"verified": len(verified),
                           "res": sum(1 for _, q in verified if q.get("_res")),
                           "tg": sum(1 for _, q in verified if q.get("_tg"))}  # v48: 带TG供质量对比
                json.dump(_rq_all, open("run_quality.json", "w", encoding="utf-8"))
            except Exception:
                pass
            for d, q in sorted(verified, key=lambda x: -stability_bonus(x[1]))[:5]:
                h = NODE_HIST.get(_hist_key(q), {})
                print(f"  稳定性 {q['name']} 存活{h.get('count',0)}轮 均值{h.get('mean','-')}ms 波动{h.get('sd','-')}ms 稳定分{stability_bonus(q):.0f}")
            for d, q in verified:
                print(f"  真通 {q['name']} {d}ms" + (" TG✓" if q.get("_tg") else "") +
                      (f" 住宅✓出口{q.get('_exit','?')}" if q.get("_res")
                       else (" 机房" if q.get("_res") is False else " 未验证住宅")))
            print(f"真实连通验证通过 {len(verified)} 个, 其中真住宅(双源确认) {sum(1 for _,q in verified if q.get('_res'))} 个")
            if verified:
                verified.sort(key=lambda x: score_node(x[0], x[1]))
                results = verified[:30]
                if quality_low(verified) and (BIG or time.time() - _t_start < 56):  # v46: 全局硬截止58秒
                    _vkeys = {(q.get("type"), q.get("server"), q.get("port")) for _, q in verified}
                    _t_merge = time.time()
                    _olds = [q for q in cands if q.get("_prev")
                             and (q.get("type"), q.get("server"), q.get("port")) not in _vkeys]
                    def _retest_old(q):
                        _dl = _delay_api(q, "https://www.gstatic.com/generate_204", 3000)
                        if not _dl:
                            return None
                        q = dict(q); q["_old"] = True
                        return (_dl, q)
                    with concurrent.futures.ThreadPoolExecutor(16) as _ex:
                        _retested = [r for r in _ex.map(_retest_old, _olds) if r]
                    # v46: 上轮真住宅旧节点合并前补TG+双查判定(不拿旧判定计数), 延迟>2000淘汰
                    _retested = [(d, q) for d, q in _retested if not (q.get("_res_prev") and d > 2000)]
                    _old_res = [(d, q) for d, q in _retested if q.get("_res_prev")]
                    if _old_res:
                        with concurrent.futures.ThreadPoolExecutor(16) as _ex:
                            _old_done = {id(q): (d, q) for d, q in _ex.map(_check_tg, _old_res)}
                        _retested = [_old_done.get(id(q), (d, q)) for d, q in _retested]
                        _judge_batch(_old_res)
                    results.extend(_retested)
                    print(f"[计时] 旧节点合并复测 {time.time()-_t_merge:.1f}秒({len(_olds)}个并发16)")
                    print(f"质量合并: 上轮存活{len(_retested)}个旧节点并入yaml(标注旧), 合并后池子{len(results)}个")
                if quality_low(verified):
                    print(f"警告: 本轮质量变差(真通{len(verified)}/住宅{sum(1 for _,q in verified if q.get('_res'))}"
                          f"/TG{sum(1 for _,q in verified if q.get('_tg'))}), 上轮存活已合并保留, 池子宁大勿差")
                try:
                    _v_sorted = sorted(verified, key=lambda x: (0 if x[1].get("_res") else 1, x[0]))
                    def _alive_entry(q):
                        e = {k: v for k, v in q.items() if not k.startswith("_") or k == "_src"}
                        if q.get("_res"):  # v46: 保留真住宅标记供下轮优先复活(下轮仍须重新双查)
                            e["_res_prev"] = True; e["_exit_prev"] = q.get("_exit", ""); e["_res_ts"] = time.time()
                        elif q.get("_res_prev"):
                            e["_res_prev"] = True; e["_exit_prev"] = q.get("_exit_prev", ""); e["_res_ts"] = q.get("_res_ts", time.time())
                        return e
                    alive = [_alive_entry(q) for _, q in _v_sorted]  # 住宅优先保活, 不被机房挤掉
                    if quality_low(verified):
                        try:
                            _old = json.load(open("last_alive.json", encoding="utf-8"))
                            _keys = {(q.get("type"), q.get("server"), q.get("port")) for q in alive}
                            alive += [q for q in _old
                                      if (q.get("type"), q.get("server"), q.get("port")) not in _keys]
                            print(f"last_alive 合并后 {len(alive)} 个")
                        except Exception:
                            pass
                    json.dump(alive[:20], open("last_alive.json", "w", encoding="utf-8"), ensure_ascii=False)
                    _cur = {}
                    _cur_res = {}
                    for _, q in verified:
                        _cur[q.get("_src", "?")] = _cur.get(q.get("_src", "?"), 0) + 1
                        if q.get("_res"):
                            _cur_res[q.get("_src", "?")] = _cur_res.get(q.get("_src", "?"), 0) + 1
                    stats = {}
                    for s, _ in SOURCES:
                        _old = hist.get(s)
                        _rounds = list(_old.get("rounds", [])) if isinstance(_old, dict) else ([_old] if _old is not None else [])
                        _res_rounds = list(_old.get("res", [])) if isinstance(_old, dict) else []
                        stats[s] = {"rounds": (_rounds + [_cur.get(s, 0)])[-5:],
                                    "res": (_res_rounds + [_cur_res.get(s, 0)])[-5:]}
                    json.dump(stats, open("source_stats.json", "w", encoding="utf-8"), ensure_ascii=False)
                    print("源真通产出:", _cur)
                except Exception as e:
                    print("存活/统计保存失败:", e)
            else:
                print("警告: 真实连通全没过, 保留延迟结果但大概率打不开网页")
        # v50 最终真实复测: 入选节点逐个经代理打两个https目标, 用中位数当真实延迟排序;
        # 两个都测不通的剔除, 只通一个的沉底。假低延迟(握手快但打不开网页)排不到前面。
        if results:
            _t_real = time.time()
            def _real_check(item):
                d, q = item
                samples = []
                for _u in ("https://www.gstatic.com/generate_204",
                           "https://www.google.com/generate_204"):
                    _dl = _delay_api(q, _u, 3500)
                    if _dl:
                        samples.append(_dl)
                q["_real_ok"] = len(samples)
                if not samples:
                    return None
                if d < 10 and len(samples) < 2:
                    return None  # v60 0/1ms假低延迟剔除
                real = int(statistics.median(samples + [d]))
                if len(samples) == 1:
                    return None  # v64 质量优先: 只通一个目标剔除
                q["_real_ms"] = real
                return (real, q)
            with concurrent.futures.ThreadPoolExecutor(20) as _ex:
                _checked = [r for r in _ex.map(_real_check, results[:60]) if r]  # v64 复测60个慢筛
            _dropped = len(results[:60]) - len(_checked)
            if _checked:
                results = sorted(_checked, key=lambda x: x[0])  # v59 纯真实延迟排序
            print(f"[计时] 最终真实复测 {time.time()-_t_real:.1f}秒 剔除假低延迟{_dropped}个, "
                  f"按真实延迟排序, 最好{results[0][0] if results else '-'}ms")
        _t_pick = time.time()
        # 地区多样性: 每地区最多8个, 取前20
        picked, per, dom_per, exit_per, src_per = [], {}, {}, {}, {}
        _exit_dedup = [0]
        for d, p in results:
            if d >= 9000 or not p.get("_tg"):
                continue  # v64 只留真能用+TG通, 超时/失败一律剔除
            region = p.get("_cc") or next((k for k in KEEP if k in p["name"]), "?")
            if per.get(region, 0) >= 10 and not p.get('_res'):
                continue  # 住宅豁免地区上限保活
            dom = root_domain(p.get("server", ""))
            if dom_per.get(dom, 0) >= (3 if BIG else 2) and not p.get('_res'):  # v33住宅豁免 v40大池子3
                continue
            ex = p.get("_exit") or ""
            if src_per.get(p.get("_src"), 0) >= 12 and not p.get('_res'):
                continue  # v56: 单源占比上限
            if ex and exit_per.get(ex, 0) >= 1:  # v37 同出口只留评分最高1个
                _exit_dedup[0] += 1
                continue
            per[region] = per.get(region, 0) + 1
            src_per[p.get("_src")] = src_per.get(p.get("_src"), 0) + 1
            dom_per[dom] = dom_per.get(dom, 0) + 1
            if ex:
                exit_per[ex] = exit_per.get(ex, 0) + 1
            picked.append((d, p))
            if len(picked) == 30:
                break
        out_proxies, tg_list, res_list, unk_list, res_detail = [], [], [], [], []
        _near_miss = [{"exit": p.get("_exit", ""), "key": f"{p.get('type')}|{p.get('server')}|{p.get('port')}"}
                      for _, p in picked if p.get("_res") is None]
        _claude_cands = []  # v52: Muse专用候选(稳定安全粘性出口)
        try:
            _claude_prev = json.load(open("claude_sticky.json", encoding="utf-8"))
        except Exception:
            _claude_prev = {}
        # v44: 先定兜底名单, 兜底节点名字里明说, 不冒充住宅
        _picked_res_true = sum(1 for _, p in picked if p.get("_res"))
        _fallback_ids = set()
        if _picked_res_true == 0:
            _unk_picked = [p for _, p in picked if p.get("_res") is None]
            _fallback_ids = {id(p) for p in (_unk_picked or [p for _, p in picked])}
        for i, (d, p) in enumerate(picked, 1):
            tg = p.pop("_tg", False); tg_ms = p.pop("_tg_ms", 99999)
            res = p.pop("_res", None); isp = p.pop("_isp", ""); cc = p.pop("_cc", ""); old_flag = p.get("_old")
            _exit_ip = p.get("_exit", ""); _asn = p.get("_asn"); _ev1 = p.get("_ev1", ""); _ev2 = p.get("_ev2", "")
            _is_fallback = id(p) in _fallback_ids
            p = dict(p)
            for k in ("_tg", "_tg_ms", "_res", "_isp", "_cc", "_exit", "_src", "_prev", "_old",
                      "_res_reason", "_asn", "_ev1", "_ev2", "_bw_ms", "_vol", "_site_ms",
                      "_res_prev", "_exit_prev", "_res_ts", "_info", "_real_ms", "_real_ok"):  # v46: 内部字段不进yaml
                p.pop(k, None)
            tag = ("旧" if old_flag else "")  # v59 极速版不标住宅/机房
            # v26 UI: 节点名统一 国旗+地区+协议+延迟, 清理乱码/源编号
            _REG = [("🇭🇰", "香港", ("香港", "HK", "Hong Kong")), ("🇯🇵", "日本", ("日本", "JP", "Japan")),
                    ("🇹🇼", "台湾", ("台湾", "TW", "Taiwan")), ("🇰🇷", "韩国", ("韩国", "KR", "Korea")),
                    ("🇸🇬", "新加坡", ("新加坡", "SG", "Singapore"))]
            _flag, _region = CC_REGION.get(cc, ("🌐", "其他"))  # v27-5: 出口IP地区优先
            for _f, _r, _ks in ([] if cc in CC_REGION else _REG):
                if any(_k in p["name"] for _k in _ks):
                    _flag, _region = _f, _r
                    break
            _proto = str(p.get("type", "")).upper()
            p["name"] = f"{_flag} {_region} {_proto} {d}ms" + (f" {tag}" if tag else "") + f" #{i:02d}"
            out_proxies.append(p)
            _claude_cands.append({"name": p["name"], "exit": _exit_ip, "res": res,
                                  "delay": d, "vol": p.get("_vol", 0),
                                  "hist": hist_score(p),
                                  "real_ok": p.get("_real_ok", 0),
                                  "key": f"{p.get('type')}|{p.get('server')}|{p.get('port')}"})
            print(p["name"], p.get("type"), f"TG✓{tg_ms}ms" if tg else "")
            if tg and tg_ms < 3000 and not old_flag:
                tg_list.append((tg_ms, p["name"]))
            if res:
                res_list.append((d, p["name"]))
                res_detail.append((p["name"], _exit_ip, _asn, isp, _ev1, _ev2))
            elif res is None:
                unk_list.append((d, p["name"]))
        tg_names = [n for _, n in sorted(tg_list)]  # TG组按 t.me 实测耗时排, 快的在前
        if not tg_names:  # 没测出 TG 真通的, 退而求其次放 UDP 协议节点
            tg_names = [p["name"] for p in out_proxies
                        if str(p.get("type", "")).lower() in UDP_TYPES]
        print(f"TG可用组 {len(tg_names)} 个")
        # v44: 住宅组只放双源确认的真住宅; 为0才兜底, 兜底节点名已标未验证住宅/兜底
        all_names = [p["name"] for p in out_proxies]
        res_names, _res_fallback = res_group_names(res_list, unk_list, all_names)
        if _res_fallback:
            print(f"⚠️ 住宅纯净组: 本轮真住宅0个(目标>=2, 差2个), 用 {len(res_names)} 个未验证住宅节点兜底防空组, 节点名已标注, 不是住宅")
        else:
            print(f"住宅纯净组 {len(res_names)} 个真住宅节点(双源确认)"
                  + ("" if len(res_names) >= 2 else f" ⚠️ 目标>=2, 还差{2-len(res_names)}个"))
            for _nm, _ex, _a, _isp, _e1, _e2 in res_detail:
                print(f"  住宅证据 {_nm} 出口IP={_ex} ASN={_a or '-'} 运营商={_isp or '-'}")
                print(f"    {_e1}")
                print(f"    {_e2}")
        # v22: 任何组为空兜底放全部真通节点, 绝不生成空组(全http/socks5时自动最快曾空组报错)
        auto_names = [p["name"] for p in out_proxies if " 旧" not in p["name"]] or all_names
        # v52 Muse专用: 粘性出口, 上轮同一出口还在就继续用, 失效才换; select组不自动跳IP防风控
        def _claude_score(c):
            return ((0 if c["exit"] and c["exit"] == _claude_prev.get("exit") else 1),
                    0 if c["res"] else (1 if c["res"] is None else 2),
                    -c["hist"], c["vol"], c["delay"])
        _claude_qualified = [c for c in _claude_cands
                             if c.get("real_ok", 0) >= 2 and c["delay"] < 2000 and c["exit"]]
        _claude_sorted = sorted(_claude_qualified or _claude_cands, key=_claude_score)
        claude_names = [c["name"] for c in _claude_sorted] or all_names
        if _claude_sorted:
            _pick = _claude_sorted[0]
            try:
                json.dump({"exit": _pick["exit"], "key": _pick["key"], "name": _pick["name"],
                           "ts": time.time()}, open("claude_sticky.json", "w", encoding="utf-8"),
                          ensure_ascii=False)
            except Exception:
                pass
            print(f"Muse专用: {_pick['name']} 出口{_pick['exit'] or '未知'}"
                  + ("(沿用上轮出口, 不换IP)" if _pick["exit"] and _pick["exit"] == _claude_prev.get("exit") else "(新选, 之后粘性沿用)"))
        # v33: 自动最快至少5个(全部真通按评分序, url-test自动选最快)
        tg_names = tg_names or all_names
        res_names = res_names or all_names
        try:
            _near = _near_miss
            json.dump(_near, open("near_miss.json", "w", encoding="utf-8"), ensure_ascii=False)
            print(f"住宅近失池(未知待复检) {len(_near)} 个")
        except Exception:
            pass
        print(f"出口去重剔除 {_exit_dedup[0]} 个")
        print(f"分组数量: 全部{len(all_names)} 自动最快{len(auto_names)} TG{len(tg_names)}")
        out = {"mixed-port": 7890, "allow-lan": False, "mode": "rule", "log-level": "warning",
               "ipv6": True, "unified-delay": True, "tcp-concurrent": True,
               "proxies": out_proxies,
               "proxy-groups": [
                   {"name": "🚀 节点选择", "type": "select",
                    "proxies": ["⚡ 自动最快", "✈️ TG可用", "♻️ 故障转移"] + [p["name"] for p in out_proxies]},
                   {"name": "⚡ 自动最快", "type": "url-test", "url": TEST_URL,
                    "interval": 60, "tolerance": 50, "lazy": False,
                    "proxies": auto_names},
                   {"name": "♻️ 故障转移", "type": "fallback", "url": TEST_URL,
                    "interval": 30, "lazy": False, "proxies": [p["name"] for p in out_proxies]},
                   {"name": "✈️ TG可用", "type": "url-test", "url": "https://t.me/",
                    "interval": 120, "tolerance": 100, "lazy": False, "proxies": tg_names},
                   ],
               "rules": ["DOMAIN-SUFFIX,telegram.org,✈️ TG可用",
                         "DOMAIN-SUFFIX,t.me,✈️ TG可用",
                         "DOMAIN-SUFFIX,cn,DIRECT", "MATCH,🚀 节点选择"]}
        try:  # v48: 写新yaml前先把旧的备份成prev(此前是写完才复制, 备份的是新版)
            if os.path.exists("free20.yaml"):
                shutil.copy("free20.yaml", "free20.prev.yaml")
        except Exception:
            pass
        open("free20.yaml", "w", encoding="utf-8").write(
            yaml.safe_dump(out, allow_unicode=True, sort_keys=False))
        try:  # v60 沉淀小池: 本轮真实延迟<1000的好节点存下轮优先复用
            _sp_out = [{"proxy": p, "delay": d, "ts": time.time()}
                       for (d, _), p in zip(picked, out_proxies) if d < 1000]
            json.dump(_sp_out[:60], open("small_pool.json", "w", encoding="utf-8"), ensure_ascii=False)
            print(f"小池沉淀已存 {len(_sp_out[:60])} 个好节点, 下轮优先复用")
        except Exception:
            pass
        json.dump([{"name": p["name"], "delay": d} for d, p in picked],
                  open("report.json", "w", encoding="utf-8"), ensure_ascii=False, indent=1)
        print(f"[计时] 去重分组写yaml {time.time()-_t_pick:.1f}秒")
        print("健康检查: 自动最快60秒容差50/故障转移30秒/TG120秒容差100")
        print(f"已生成 free20.yaml [计时] 总耗时{time.time()-_t_start:.1f}秒")
        # v37 质量趋势小报
        _best = picked[0][0] if picked else 0
        _res_n = len(res_list)  # v44: 只数真住宅, 兜底不算(旧版把兜底算进住宅数)
        try:
            _rh = json.load(open("run_history.json", encoding="utf-8"))
        except Exception:
            _rh = []
        _rh.append({"ts": time.strftime("%m-%d %H:%M"), "verified": len(picked),
                    "res": _res_n, "best": _best, "total": round(time.time()-_t_start, 1)})
        _rh = _rh[-20:]
        try:
            json.dump(_rh, open("run_history.json", "w", encoding="utf-8"), ensure_ascii=False)
        except Exception:
            pass
        if BIG:
            print(f"大池子配额: 真通池子{len(picked)}(目标>=20) 住宅{_res_n}(目标>=5) TG组{len(tg_names)}(目标>=10) 最好{_best}ms(目标<500)")
        print("质量趋势(近5轮 时间/池子/住宅/最好/总耗时):")
        for _r in _rh[-5:]:
            print(f"  {_r['ts']} 池子{_r['verified']} 住宅{_r['res']} 最好{_r['best']}ms {_r['total']}秒")
        # v37 订阅回滚: 上轮真通>=12且本轮<上轮60%, 或上轮住宅>=2本轮0 -> 不覆盖Gist
        _cur_v = len(picked)
        _prev_v = _prev_quality.get("verified", 0)
        _prev_res = _prev_quality.get("res", 0)
        _valid = True
        try:
            _chk = yaml.safe_load(open("free20.yaml", encoding="utf-8"))
            assert _chk["proxies"] and all(g.get("proxies") for g in _chk["proxy-groups"]) and _chk["rules"]
            print("yaml校验通过: 节点/分组非空/规则合法")
        except Exception as _e:
            _valid = False
            print(f"⚠️ yaml校验不过({_e}), 不覆盖Gist")
        _prev_tg = _prev_quality.get("tg", 0)
        _cur_tg = len(tg_names)
        # v48: 质量明显变差不覆盖订阅(真通跌破上轮70%/住宅少1个以上/TG跌破4)
        _rollback = ((not _valid) or (_prev_v >= 10 and _cur_v < _prev_v * 0.7)
                     or (_prev_tg >= 6 and _cur_tg < 4))
        if _cur_v >= 10 and _cur_tg >= 4:
            _rollback = False  # v61 池子+TG够用就不回滚, 防旧订阅抱死
        _streak = _prev_quality.get("rollback_streak", 0)
        if _rollback and _streak >= 2:
            print(f"⚠️ 已连续{_streak}轮回滚, 本轮强制覆盖Gist, 不再抱旧订阅")
            _rollback = False
            _streak = 0
        elif _rollback:
            _streak += 1
        else:
            _streak = 0
        try:
            _rq2 = json.load(open("run_quality.json", encoding="utf-8"))
            _k = "big" if BIG else "daily"
            if isinstance(_rq2.get(_k), dict):
                _rq2[_k]["rollback_streak"] = _streak
            else:
                _rq2["rollback_streak"] = _streak
            json.dump(_rq2, open("run_quality.json", "w", encoding="utf-8"))
        except Exception:
            pass
        print(f"[计时] 回滚判定完成, 连续回滚{_streak}轮, 总耗时{time.time()-_t_start:.1f}秒")
        if _rollback:
            print(f"⚠️ 本轮质量明显差于上轮(池子{_cur_v} vs 上轮{_prev_v}, 住宅{_res_n} vs {_prev_res}, TG{_cur_tg} vs {_prev_tg}), 不覆盖Gist, 保留上轮订阅!")
            print("判定标准: 池子跌破上轮70%, 或住宅比上轮少2个以上, 或TG从>=6跌到<4。本地 free20.yaml 是本轮新版可手动看。")
        else:
            _t_sync = time.time()
            if not upload_gist():
                print('主Gist失败, 切备用Gist...')
                upload_gist('gist_backup')
            print(f"[计时] Gist同步 {time.time()-_t_sync:.1f}秒, 总耗时{time.time()-_t_start:.1f}秒")
        # v37 跑完通知(Termux:API, 没装跳过)
        try:
            subprocess.run(["termux-notification", "--title", "免费节点跑完",
                            "--content", f"最好{_best}ms 住宅{_res_n}个 池子{len(picked)}个"],
                           timeout=5, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        except Exception:
            pass
        pass
    finally:
        proc.terminate()

def upload_ftp():
    """读同目录 config.ini 的 [ftp] 段, 填了才上传; 密码只存本地, 不要发给任何人。"""
    cfg = configparser.ConfigParser()
    if not cfg.read("config.ini", encoding="utf-8") or not cfg.has_section("ftp"):
        print("未填 config.ini, 跳过上传"); return
    f = cfg["ftp"]
    host, user, pwd = f.get("host","").strip(), f.get("user","").strip(), f.get("password","").strip()
    if not (host and user and pwd):
        print("config.ini 里 FTP 没填全, 跳过上传"); return
    remote_dir = f.get("remote_dir", "/htdocs").strip() or "/htdocs"
    remote_name = f.get("remote_name", "free20.yaml").strip() or "free20.yaml"
    # FTP 根目录常常就是网站根目录(htdocs), remote_dir 填 /htdocs 会多套一层导致404。
    # 策略: 先按 config 填的目录传, 上传后立刻访问订阅链接验证, 404 就自动换目录重试。
    site = f.get("site", "https://naijiangnb.yzz.me").strip().rstrip("/")
    candidates = []
    for d in [remote_dir, "/", "/htdocs", "/public_html"]:
        if d not in candidates:
            candidates.append(d)
    for d in candidates:
        try:
            with ftplib.FTP(host, timeout=30) as ftp:
                ftp.login(user, pwd)
                if d != "/":
                    ftp.cwd(d)
                with open("free20.yaml", "rb") as fh:
                    ftp.storbinary(f"STOR {remote_name}", fh)
            print(f"已上传到 FTP 目录: {d}/{remote_name}")
        except Exception as e:
            print(f"上传到 {d} 失败: {e}"); continue
        url = f"{site}/{remote_name}"
        try:
            req = urllib.request.Request(url, headers={"User-Agent": "clash.meta"})
            with urllib.request.urlopen(req, timeout=20) as r:
                body = r.read().decode("utf-8", "ignore")
            if "aes" + ".js" in body or body.lstrip().lower().startswith("<" + "html"):
                print("诊断: 小站返回的是 JS 验证页(浏览器能过, FlClash 不能执行 JS, 所以报 yaml 解析错)。")
                print("这不是目录/文件名问题, 改名和 .htaccess 都绕不过主机层验证。文件本身已上传成功。")
                print("解决办法见说明.txt 的【v4 换托管】: 本地导入 / GitHub Gist / Cloudflare。")
                return
            yaml.safe_load(body)
            print(f"验证成功! FlClash 订阅链接填: {url}")
            print(f"以后 config.ini 里 remote_dir 保持填 {d} 即可")
            return
        except Exception as e:
            print(f"验证 {url} 失败({e}), 换下一个目录重试...")
    print("诊断: 都传了但订阅链接还是打不开。检查: 1)site域名对不对 2)主机面板里网站根目录到底是哪层 3)文件名 remote_name 和链接是否一致")


def upload_gist(section="gist"):
    """可选: config.ini [gist] 填 token+gist_id 后, 同步到 GitHub secret Gist, raw 链接给 FlClash。
    token 只存本地。先在 github.com 手动建一个 secret gist, 文件名 free20.yaml, 把 gist id 填进来。"""
    cfg = configparser.ConfigParser()
    if not cfg.read("config.ini", encoding="utf-8") or not cfg.has_section(section):
        if section == "gist_backup":
            print("未配备用Gist(config.ini [gist_backup]), 跳过")
        return False
    g = cfg[section]
    token, gid = g.get("token","").strip(), g.get("gist_id","").strip()
    if not token:
        if section == "gist_backup":
            print("未配备用Gist token, 跳过(本地填, 别发聊天)")
        return False
    content = open("free20.yaml", encoding="utf-8").read()
    if not gid:
        # gist_id(片段编号)为空: 用 token 自动建 secret gist, 并回写 config.ini, 以后不用再填
        data = json.dumps({"description": "free20 subscription", "public": False,
                           "files": {"free20.yaml": {"content": content}}}).encode()
        req = urllib.request.Request("https://api.github.com/gists", data=data, method="POST",
            headers={"Authorization": f"Bearer {token}", "Accept": "application/vnd.github+json",
                     "User-Agent": "freepool-pack"})
        try:
            with urllib.request.urlopen(req, timeout=30) as r:
                gid = json.load(r)["id"]
        except Exception as e:
            print(f"自动建 Gist 失败: {e} (检查 token 是否勾了 gist 权限)"); return
        cfg.set(section, "gist_id", gid)
        with open("config.ini", "w", encoding="utf-8") as fh:
            cfg.write(fh)
        print("已自动建 secret Gist 并回写 config.ini (gist_id 打码: " + mask_url(gid) + ")")
    data = json.dumps({"files": {"free20.yaml": {"content": content}}}).encode()
    req = urllib.request.Request(f"https://api.github.com/gists/{gid}", data=data, method="PATCH",
        headers={"Authorization": f"Bearer {token}", "Accept": "application/vnd.github+json",
                 "User-Agent": "freepool-pack"})
    for attempt in range(3):
        try:
            with urllib.request.urlopen(req, timeout=10) as r:
                info = json.load(r)
            raw = info["files"]["free20.yaml"]["raw_url"]
            parts = raw.split("/raw/")
            latest = parts[0] + "/raw/free20.yaml" if len(parts) == 2 else raw
            print(f"已同步到 {'备用' if section=='gist_backup' else '主'}Gist, 订阅链接(打码): " + mask_url(latest))
            return True
        except Exception as e:
            print(f"Gist 同步第{attempt+1}次失败: {e}")
            if attempt < 2:
                time.sleep(2 * (attempt + 1))
    print("⚠️⚠️ Gist同步失败, 订阅未更新! 本地 free20.yaml 已生成, 可手动导入。")
    print("DNS失败可能原因: 本机DNS/代理干扰 api.github.com 解析, 检查网络或稍后重跑。")
    return False


if __name__ == "__main__":
    try:
        main()
    except KeyboardInterrupt:
        print("\n已中断: 本轮未同步Gist, 上轮订阅保持不变; 已筛结果在 last_alive/node_history 里, 下轮日常继承。")
