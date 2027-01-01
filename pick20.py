#!/usr/bin/env python3
# 每日免费池筛选: 抓多源 -> 去重 -> 本地 Mihomo 测延迟 -> 输出前20精简 Clash 配置
# 用法: python pick20.py [mihomo可执行文件路径]   (Windows上把 mihomo.exe 放同目录)
import subprocess, sys, time, json, statistics, urllib.request, urllib.parse, concurrent.futures, os, configparser, socket
import shutil, tempfile, re, threading, traceback
import yaml

VERSION = 83  # v83: 状态文件新旧格式容错(source_stats等), 坏条目降级不崩
LOG_DIR = os.environ.get("PICK20_LOG_DIR", "/storage/emulated/0/Download/日志")

def _port_free(port):
    """端口能否绑定; 被残留进程占用时返回 False, 不误杀任何进程。"""
    _s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    try:
        _s.bind(("127.0.0.1", int(port)))
        return True
    except OSError:
        return False
    finally:
        _s.close()

def _pick_free_ports(mixed=17890, api=19090, tries=100):
    """mixed/API 成对找空闲端口; 默认组被占就整体后移, 不杀占用进程。"""
    for _delta in range(tries):
        if _port_free(mixed + _delta) and _port_free(api + _delta):
            return mixed + _delta, api + _delta
    raise RuntimeError("mihomo端口连续被占用, 找不到空闲端口组, 本轮中止且不覆盖订阅")

def _wait_for_api(proc, api_url, timeout=20.0, opener=None, sleep_fn=None):
    """等 API 就绪; 区分进程已退出与接口未就绪。
    返回 (ok, last_exception_str, proc_exit_code_or_None)。"""
    opener = opener or urllib.request.urlopen
    sleep_fn = sleep_fn or time.sleep
    _deadline = time.time() + timeout
    _last_exc = ""
    while True:
        _exit = proc.poll() if proc is not None else None
        if _exit is not None:
            return False, _last_exc, _exit
        try:
            opener(api_url + "/version", timeout=1)
            return True, _last_exc, None
        except (NameError, TypeError, AttributeError):
            raise  # 编程错误不吞, 立即暴露(v80 API定义丢失教训)
        except Exception as e:
            _last_exc = f"{type(e).__name__}: {e}"
        if time.time() >= _deadline:
            _exit = proc.poll() if proc is not None else None
            return False, _last_exc, _exit
        sleep_fn(0.3)

def _retry_start(attempt_fn, max_attempts=5, sleep_fn=None):
    """启动真重试: 失败间隔等待再试, 满次数才放弃; 成功立即停。"""
    sleep_fn = sleep_fn or time.sleep
    _info = {}
    for _i in range(max_attempts):
        _ok, _info = attempt_fn(_i)
        if _ok:
            return True, _i + 1, _info
        if _i + 1 < max_attempts:
            sleep_fn(min(1.0 + _i, 3.0))
    return False, max_attempts, _info

class _TeeStream:
    """终端照常显示, 同时把每段输出实时 flush 到日志文件。"""
    def __init__(self, terminal, log_file, lock):
        self._terminal = terminal
        self._log_file = log_file
        self._lock = lock
        self.encoding = getattr(terminal, "encoding", "utf-8")
    def write(self, data):
        if not isinstance(data, str):
            data = str(data)
        with self._lock:
            try:
                self._terminal.write(data)
                self._terminal.flush()
            except Exception:
                pass
            try:
                self._log_file.write(data)
                self._log_file.flush()
            except Exception:
                pass
        return len(data)
    def flush(self):
        with self._lock:
            for stream in (self._terminal, self._log_file):
                try:
                    stream.flush()
                except Exception:
                    pass
    def isatty(self):
        try:
            return self._terminal.isatty()
        except Exception:
            return False
    def fileno(self):
        return self._terminal.fileno()

_LOG_STATE = {"path": None, "file": None, "stdout": None, "stderr": None}

def _setup_run_logging(log_dir=None):
    """脚本一启动就建日志; 失败只提示一句, 不拖死主流程。"""
    if _LOG_STATE["file"] is not None:
        return _LOG_STATE["path"]
    log_dir = log_dir or LOG_DIR
    try:
        os.makedirs(log_dir, exist_ok=True)
        stamp = time.strftime("%Y%m%d_%H%M%S")
        path = os.path.join(log_dir, f"pick20_{stamp}.log")
        if os.path.exists(path):
            path = os.path.join(log_dir, f"pick20_{stamp}_{os.getpid()}.log")
        log_file = open(path, "a", encoding="utf-8", buffering=1)
    except Exception as e:
        try:
            print(f"日志文件创建失败({log_dir}): {e}; 继续运行, 仅终端显示",
                  file=sys.stderr, flush=True)
        except Exception:
            pass
        return None
    lock = threading.Lock()
    _LOG_STATE.update({"path": path, "file": log_file,
                       "stdout": sys.stdout, "stderr": sys.stderr})
    sys.stdout = _TeeStream(sys.stdout, log_file, lock)
    sys.stderr = _TeeStream(sys.stderr, log_file, lock)
    print(f"pick20 v{VERSION} 启动 {time.strftime('%Y-%m-%d %H:%M:%S')}, 日志: {path}",
          flush=True)
    return path

def _close_run_logging():
    log_file = _LOG_STATE.get("file")
    if log_file is None:
        return
    try:
        sys.stdout.flush()
        sys.stderr.flush()
    except Exception:
        pass
    if _LOG_STATE.get("stdout") is not None:
        sys.stdout = _LOG_STATE["stdout"]
    if _LOG_STATE.get("stderr") is not None:
        sys.stderr = _LOG_STATE["stderr"]
    try:
        log_file.flush()
        os.fsync(log_file.fileno())
    except Exception:
        pass
    try:
        log_file.close()
    except Exception:
        pass
    _LOG_STATE.update({"path": None, "file": None, "stdout": None, "stderr": None})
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
TEST_URL = "https://www.gstatic.com/generate_204"  # v50: https真实请求, 防http假低延迟
BIG = os.environ.get("BIG") == "1" or "--big" in sys.argv  # v39 大池子深度模式, 日常不变
DELAY_TIMEOUT = 5000  # v80: 恢复v79测试强度
DELAY_THREADS = 32  # v80: 恢复v79测试强度
CONFIRM_THREADS = 16  # v80: 恢复v79测试强度
QUALITY_THREADS = 8  # v80: 恢复v79测试强度, TG/出口靠并行结构提速
MAX_FETCH_BYTES = 20 * 1024 * 1024  # v76: 单源拉取大小上限20MB
FINAL_ROUNDS = 3
FINAL_SAMPLES_PER_ROUND = 5
FINAL_INTERVAL_SECONDS = 25
QUALITY_PROBE_DEADLINE_SECONDS = 180
SELECTED_RECHECK_DEADLINE_SECONDS = 180
FINALIST_CAP = 40
FINAL_THREADS = 12  # v82: 终测不同节点并发8->12, 单次超时/成功标准不变
PROBE_FULL_CAP = 40  # v82: 全套探针只测初筛前40, 其余只测TG保递补
TCP_PROBE_TIMEOUT = 3.0  # v82: TCP探活超时, 慢握手>3s的节点延迟测速5s也基本无望
REGION_PICK_CAP = 4
MIN_PICK_QUALITY = 55
MIN_PICK_SUCCESS_RATE = 0.50
MIN_BACKFILL_QUALITY = 60
MIN_BACKFILL_SUCCESS_RATE = 0.60
MIN_NON_TG_QUALITY = 60
MIN_NON_TG_SUCCESS_RATE = 0.70
TG_MEDIA_MIN_BYTES = 1024
CANDIDATE_CAP = 2400 if BIG else 1200
PREV_CANDIDATE_QUOTA = 80 if BIG else 40
BASE_SOURCE_QUOTAS = {
    "proxy-pool": 300, "monosans": 200, "lemonnova": 120, "proxifly": 120,
    "komeiji6": 80, "passionsu": 80, "mahdibland": 60,
    "looomix-light": 50, "anaer": 50, "zhuhai": 40,
    "radar": 30, "haiwanai": 30,
}
MAX_ISOLATED_NODES = 100

# --- v83 状态文件容错: 新旧格式统一转换, 坏条目丢弃降级, 不拖死整轮 ---
def _safe_float(value, default=0.0):
    try:
        if isinstance(value, bool):
            return default
        return float(value)
    except (TypeError, ValueError):
        return default

def _normalize_rounds(entry):
    """source_stats 单源条目 -> [{'verified':n,'candidates':n}], 返回 (rounds, dropped)。"""
    if isinstance(entry, dict):
        raw = entry.get("rounds", [])
    elif isinstance(entry, (list, tuple)):
        raw = list(entry)
    elif entry is None:
        raw = []
    else:
        raw = [entry]
    if not isinstance(raw, (list, tuple)):
        return [], 1
    rounds, dropped = [], 0
    for item in raw:
        if isinstance(item, dict):
            rounds.append({"verified": _safe_float(item.get("verified")),
                           "candidates": _safe_float(item.get("candidates"))})
        elif isinstance(item, (int, float)) and not isinstance(item, bool):
            rounds.append({"verified": float(item), "candidates": 0.0})
        else:
            dropped += 1
    return rounds[-5:], dropped

def normalize_source_stats(raw):
    if not isinstance(raw, dict):
        return {}, (1 if raw is not None else 0)
    out, dropped = {}, 0
    for source, entry in raw.items():
        rounds, bad = _normalize_rounds(entry)
        dropped += bad
        out[str(source)] = {"rounds": rounds}
    return out, dropped

def normalize_node_hist(raw):
    if not isinstance(raw, dict):
        return {}, (1 if raw is not None else 0)
    out, dropped = {}, 0
    for key, value in raw.items():
        if not isinstance(value, dict):
            dropped += 1
            continue
        delays = value.get("delays")
        out[str(key)] = {
            "count": int(_safe_float(value.get("count"))),
            "ok": int(_safe_float(value.get("ok", value.get("count")))),
            "fail": int(_safe_float(value.get("fail"))),
            "tg_ok": int(_safe_float(value.get("tg_ok"))),
            "site_ok": int(_safe_float(value.get("site_ok"))),
            "ts": _safe_float(value.get("ts"), time.time()),
            "delays": [float(d) for d in delays
                       if isinstance(d, (int, float))] if isinstance(delays, list) else [],
            "mean": _safe_float(value.get("mean")),
            "sd": _safe_float(value.get("sd")),
        }
    return out, dropped

def normalize_proxy_list(raw):
    """last_alive: [proxy dict] 或旧格式混杂 -> 只留 dict。"""
    if not isinstance(raw, list):
        return [], (1 if raw is not None else 0)
    out = [dict(item) for item in raw if isinstance(item, dict)]
    return out, len(raw) - len(out)

def normalize_small_pool(raw):
    if not isinstance(raw, list):
        return [], (1 if raw is not None else 0)
    out, dropped = [], 0
    for item in raw:
        if isinstance(item, dict) and isinstance(item.get("proxy"), dict):
            out.append({"proxy": dict(item["proxy"]),
                        "delay": _safe_float(item.get("delay")),
                        "ts": _safe_float(item.get("ts")),
                        "source": str(item.get("source") or "small_pool")})
        elif isinstance(item, dict) and item.get("server"):
            out.append({"proxy": dict(item), "delay": 0.0,
                        "ts": _safe_float(item.get("ts")), "source": "small_pool"})
        else:
            dropped += 1
    return out, dropped

def normalize_exit_cache(raw):
    if not isinstance(raw, dict):
        return {}, (1 if raw is not None else 0)
    out, dropped = {}, 0
    for key, value in raw.items():
        if isinstance(value, dict) and value.get("cc"):
            out[str(key)] = {"cc": str(value["cc"]),
                             "ip": str(value.get("ip") or ""),
                             "ts": _safe_float(value.get("ts"))}
        elif isinstance(value, str) and value:
            out[str(key)] = {"cc": value, "ip": "", "ts": time.time()}
        else:
            dropped += 1
    return out, dropped

def normalize_run_history(raw):
    if not isinstance(raw, list):
        return [], (1 if raw is not None else 0)
    out, dropped = [], 0
    for item in raw:
        if isinstance(item, dict):
            out.append({"ts": str(item.get("ts") or "-"),
                        "verified": int(_safe_float(item.get("verified"))),
                        "tg": int(_safe_float(item.get("tg"))),
                        "best": int(_safe_float(item.get("best"))),
                        "total": _safe_float(item.get("total"))})
        else:
            dropped += 1
    return out[-20:], dropped

def normalize_dict_state(raw):
    """run_quality/source_cache/fetch_fails: dict 且值尽量 dict 化。"""
    if not isinstance(raw, dict):
        return {}, (1 if raw is not None else 0)
    out, dropped = {}, 0
    for key, value in raw.items():
        if isinstance(value, dict):
            out[str(key)] = value
        elif isinstance(value, (int, float)):
            out[str(key)] = {"verified": value}
        else:
            dropped += 1
    return out, dropped

def load_state_json(path, default, normalizer=None):
    """读状态文件: 缺失/损坏/格式不对都降级默认值继续跑, 坏条目日志说明。"""
    try:
        with open(path, encoding="utf-8") as _f:
            raw = json.load(_f)
    except FileNotFoundError:
        return default
    except Exception as e:
        print(f"状态文件{path}读取失败({type(e).__name__}), 降级默认值继续")
        return default
    if normalizer is None:
        return raw
    try:
        value, dropped = normalizer(raw)
    except Exception as e:
        print(f"状态文件{path}格式转换失败({type(e).__name__}), 降级默认值继续")
        return default
    if dropped:
        print(f"状态文件{path}: {dropped}个坏条目已丢弃, 其余正常使用")
    return value

def compute_source_quotas(hist, cache_age, scale=1, raw_sizes=None):
    """基础额按历史真通产出率大幅滚动调整, 每源至少20探索额防饿死;
    低产源让出的名额再分给有原始候选余量的高产源。日常总池硬上限1200。"""
    quotas, rates = {}, {}
    for source, base in BASE_SOURCE_QUOTAS.items():
        rounds, _bad = _normalize_rounds((hist or {}).get(source))
        verified_counts = [r["verified"] for r in rounds]
        candidate_counts = [r["candidates"] for r in rounds]
        if verified_counts:
            avg_yield = sum(verified_counts) / len(verified_counts)
            avg_candidates = (sum(candidate_counts) / len(candidate_counts)
                              if any(candidate_counts) else base)
            rate = avg_yield / avg_candidates if avg_candidates else 0
        else:
            avg_yield, rate = None, None
        rates[source] = rate
        if rate is None:
            factor = 1.0
        elif rate >= 0.50:
            factor = 2.0
        elif rate >= 0.25:
            factor = 1.6
        elif rate >= 0.10:
            factor = 1.25
        elif rate >= 0.05:
            factor = 1.0
        elif rate >= 0.02:
            factor = 0.6
        elif rate > 0:
            factor = 0.35
        else:
            factor = 0.5
        quota = int(round(base * scale * factor))
        age = _safe_float((cache_age or {}).get(source))
        if age > 48:
            quota = min(20 * scale, quota)
        elif age > 24:
            quota //= 2
        quota = max(20 * scale, min(300 * scale, quota))
        _raw = (raw_sizes or {}).get(source, 0)
        if _raw:
            quota = min(quota, max(20 * scale, _raw))
        quotas[source] = quota
    budget = 1160 * scale
    # 低产源让出的预算分给高产且原始候选还没用完的源
    raw_sizes = raw_sizes or {}
    remaining = budget - sum(quotas.values())
    if remaining > 0:
        eligible = [s for s in quotas
                    if (rates.get(s) is None or rates.get(s) >= 0.05)
                    and raw_sizes.get(s, 0) > quotas[s]
                    and quotas[s] < 300 * scale]
        eligible.sort(key=lambda s: -(rates.get(s) if rates.get(s) is not None else 0.05))
        for source in eligible:
            if remaining <= 0:
                break
            _cap = 300 * scale
            if float((cache_age or {}).get(source, 0.0) or 0.0) > 24:
                _cap = quotas[source]  # 旧缓存降权后不再回补
            if rates.get(source) is not None and rates[source] < 0.10:
                _cap = min(_cap, BASE_SOURCE_QUOTAS[source] * scale)
            add = min(remaining, _cap - quotas[source],
                      raw_sizes.get(source, 0) - quotas[source])
            quotas[source] += add
            remaining -= add
    total = sum(quotas.values())
    if total > budget:
        excess = total - budget
        order = sorted(quotas, key=lambda s: (rates.get(s) if rates.get(s) is not None else 0.05))
        for source in order:
            if excess <= 0:
                break
            cut = min(excess, max(0, quotas[source] - 20 * scale))
            quotas[source] -= cut
            excess -= cut
    return quotas

def clean_node_name(name):
    """清理节点名里的控制字符、替换符和字典碎片, 避免日志乱码。"""
    text = str(name or "node")
    text = re.sub(r"\{[^{}]{0,120}\}", " ", text)
    text = "".join(ch if ch.isprintable() and ch != "�" else " " for ch in text)
    text = re.sub(r"[\[\]{}<>|\\]{2,}", " ", text)
    text = re.sub(r"\s+", " ", text).strip(" -_·|")
    return text[:80] or "node"

PROTO_PENALTY = {"vless": 0, "ss": 0, "trojan": 0, "anytls": 0, "hysteria2": 0,
                 "tuic": 0.5, "vmess": 1.0, "http": 8.0, "socks5": 5.0}  # v80: HTTP无UDP明显降权
CC_REGION = {
    "HK": ("🇭🇰", "香港"), "JP": ("🇯🇵", "日本"), "TW": ("🇹🇼", "台湾"),
    "KR": ("🇰🇷", "韩国"), "SG": ("🇸🇬", "新加坡"), "US": ("🇺🇸", "美国"),
    "GB": ("🇬🇧", "英国"), "DE": ("🇩🇪", "德国"), "NL": ("🇳🇱", "荷兰"),
    "FR": ("🇫🇷", "法国"), "CA": ("🇨🇦", "加拿大"), "AU": ("🇦🇺", "澳大利亚"),
    "IN": ("🇮🇳", "印度"), "VN": ("🇻🇳", "越南"), "TH": ("🇹🇭", "泰国"),
    "MY": ("🇲🇾", "马来西亚"), "ID": ("🇮🇩", "印尼"), "PH": ("🇵🇭", "菲律宾"),
    "BR": ("🇧🇷", "巴西"), "MX": ("🇲🇽", "墨西哥"), "TR": ("🇹🇷", "土耳其"),
    "PL": ("🇵🇱", "波兰"), "ES": ("🇪🇸", "西班牙"), "IT": ("🇮🇹", "意大利"),
    "CH": ("🇨🇭", "瑞士"), "SE": ("🇸🇪", "瑞典"), "NO": ("🇳🇴", "挪威"),
    "FI": ("🇫🇮", "芬兰"), "DK": ("🇩🇰", "丹麦"), "IE": ("🇮🇪", "爱尔兰"),
    "NZ": ("🇳🇿", "新西兰"), "RU": ("🇷🇺", "俄罗斯"), "UA": ("🇺🇦", "乌克兰"),
}
REGION_ALIASES = [
    ("HK", ("香港", "Hong Kong")), ("JP", ("日本", "Japan")),
    ("TW", ("台湾", "Taiwan")), ("KR", ("韩国", "Korea")),
    ("SG", ("新加坡", "Singapore")), ("US", ("美国", "United States", "USA")),
    ("GB", ("英国", "United Kingdom", "Britain")), ("DE", ("德国", "Germany")),
    ("NL", ("荷兰", "Netherlands", "Holland")), ("FR", ("法国", "France")),
    ("CA", ("加拿大", "Canada")), ("AU", ("澳大利亚", "Australia")),
    ("IN", ("印度", "India")), ("VN", ("越南", "Vietnam")),
    ("TH", ("泰国", "Thailand")), ("MY", ("马来西亚", "Malaysia")),
    ("ID", ("印尼", "Indonesia")), ("PH", ("菲律宾", "Philippines")),
    ("BR", ("巴西", "Brazil")), ("MX", ("墨西哥", "Mexico")),
    ("TR", ("土耳其", "Turkey", "Türkiye")), ("PL", ("波兰", "Poland")),
    ("ES", ("西班牙", "Spain")), ("IT", ("意大利", "Italy")),
    ("CH", ("瑞士", "Switzerland")), ("SE", ("瑞典", "Sweden")),
    ("NO", ("挪威", "Norway")), ("FI", ("芬兰", "Finland")),
    ("DK", ("丹麦", "Denmark")), ("IE", ("爱尔兰", "Ireland")),
    ("NZ", ("新西兰", "New Zealand")), ("RU", ("俄罗斯", "Russia")),
    ("UA", ("乌克兰", "Ukraine")),
]

NODE_HIST = load_state_json("node_history.json", {}, normalize_node_hist)
def _hist_key(p):
    return f"{p.get('type')}|{p.get('server')}|{p.get('port')}"
def hist_score(p):
    """v48 历史真通率评分(越大越优先): 存活轮次+TG/常用站成功, 按天数衰减防死节点占位。"""
    h = NODE_HIST.get(_hist_key(p)) if isinstance(NODE_HIST, dict) else None
    if not isinstance(h, dict):
        return 0.0
    age_days = max(0.0, (time.time() - _safe_float(h.get("ts"), time.time())) / 86400)
    decay = 0.5 ** (age_days / 3)  # 半衰期3天
    ok = h.get("ok", h.get("count", 0))
    fail = h.get("fail", 0)
    rate = ok / (ok + fail) if (ok + fail) else 0.5
    score = (min(ok, 8) * 10 * rate + min(h.get("tg_ok", 0), 5) * 4
             + min(h.get("site_ok", 0), 5) * 3)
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

def quality_score(delay, p):
    """v80 综合质量分(0-100): 成功率25/中位延迟30/抖动10/带宽10/TG15/
    常用站与头部5/历史存活5; HTTP无UDP扣8分, socks5扣5分。"""
    delay = float(delay or 9999)
    success_rate = p.get("_success_rate")
    if success_rate is None:
        success_part = 12.5
    else:
        success_part = 25.0 * max(0.0, min(1.0, float(success_rate)))
    latency_part = 30.0 * max(0.0, 1.0 - delay / 2500.0)
    jitter = p.get("_jitter_ms")
    jitter_part = 5.0 if jitter is None else 10.0 * max(0.0, 1.0 - float(jitter) / 1000.0)
    bw_ms = p.get("_bw_ms")
    bw_part = 0.0 if not bw_ms else 10.0 * max(0.0, 1.0 - float(bw_ms) / 5000.0)
    tg_part = 15.0 * max(0, min(3, int(p.get("_tg_hits", 0) or 0))) / 3.0
    site_part = 5.0 * (0.7 * max(0, min(3, int(p.get("_site_hits", 0) or 0))) / 3.0
                       + 0.3 * (1.0 if p.get("_header_ok") else 0.0))
    _hist_snapshot = p.get("_hist_score_snapshot")
    if _hist_snapshot is None:
        _hist_snapshot = hist_score(p)
    history_part = 5.0 * max(0.0, min(1.0, float(_hist_snapshot) / 80.0))
    if p.get("_prev"):
        history_part = min(5.0, history_part + 0.5)
    proto_penalty = PROTO_PENALTY.get(str(p.get("type", "")).lower(), 2.0)
    total = (success_part + latency_part + jitter_part + bw_part + tg_part
             + site_part + history_part - proto_penalty)
    return round(max(0.0, min(100.0, total)), 1)

def mask_url(u):
    """链接打码: 只显示头尾"""
    return u if len(u) <= 30 else u[:22] + "…" + u[-8:]

def root_domain(server):
    s = str(server).lower().strip()
    parts = s.split(".")
    if len(parts) >= 2 and not all(x.isdigit() for x in parts):
        return ".".join(parts[-2:])
    return s


def atomic_write_text(path, text):
    """v76: 同目录临时文件写完并fsync后再os.replace, 防状态文件写一半损坏。"""
    directory = os.path.dirname(os.path.abspath(path))
    fd, tmp_path = tempfile.mkstemp(dir=directory,
                                    prefix=os.path.basename(path) + ".",
                                    suffix=".tmp")
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as fh:
            fh.write(text)
            fh.flush()
            os.fsync(fh.fileno())
        os.replace(tmp_path, path)
    finally:
        try:
            if os.path.exists(tmp_path):
                os.remove(tmp_path)
        except Exception:
            pass

def atomic_write_json(path, obj, **kwargs):
    kwargs.setdefault("ensure_ascii", False)
    atomic_write_text(path, json.dumps(obj, **kwargs))

NODE_FIELDS = {
    "name", "type", "server", "port", "udp", "uuid", "password", "cipher",
    "alterId", "network", "tls", "servername", "sni", "skip-cert-verify",
    "ws-opts", "grpc-opts", "h2-opts", "http-opts", "reality-opts",
    "client-fingerprint", "flow", "encryption", "username", "plugin",
    "plugin-opts", "alpn", "fingerprint", "ca", "ca-str", "dialer-proxy",
    "interface-name", "routing-mark", "ip-version", "tfo", "mptcp", "smux",
    "xudp", "packet-encoding", "global-padding", "authenticated-length",
    "congestion-controller", "udp-relay-mode", "reduce-rtt", "heartbeat",
    "obfs", "obfs-password", "up", "down", "ports", "hop-interval",
    "recv-window", "recv-window-conn", "disable-mtu-discovery",
    "max-early-data", "early-data-header-name", "vless-route",
    "auth", "auth-str", "psk", "version", "ip", "ipv6", "public-key",
    "private-key", "preshared-key", "reserved", "mtu", "dns", "peers",
    "allowed-ips", "persistent-keepalive", "protocol", "auth", "ws-headers", "headers",
    "path", "host", "service-name", "mode", "security", "key", "cert",
    "ca-cert", "verify", "allow-insecure", "disable-sni", "ech-opts",
}

def sanitize_node(p, keep_internal=False):
    """v76: 节点字段白名单。keep_internal时只额外保留本脚本的下划线字段。"""
    if not isinstance(p, dict):
        return {}
    p = dict(p)
    if not p.get("type") and p.get("protocol"):
        p["type"] = p.get("protocol")
    if not p.get("auth-str") and p.get("auth_str"):
        p["auth-str"] = p.get("auth_str")
    out = {}
    for key, value in p.items():
        if key in NODE_FIELDS or (keep_internal and str(key).startswith("_")):
            if isinstance(value, (str, int, float, bool, list, dict)) or value is None:
                out[key] = value
    if isinstance(out.get("type"), str):
        out["type"] = out["type"].strip().lower()
    if out.get("type") not in ("hysteria", "hysteria2"):
        out.pop("protocol", None)
    if isinstance(out.get("port"), str) and out["port"].strip().isdigit():
        out["port"] = int(out["port"].strip())
    return out

SUPPORTED_NODE_TYPES = {
    "ss", "vmess", "vless", "trojan", "hysteria", "hysteria2", "tuic",
    "wireguard", "http", "socks5", "snell", "anytls", "ssh",
}
NODE_REQUIRED_FIELDS = {
    "ss": ("cipher", "password"),
    "vmess": ("uuid",),
    "vless": ("uuid",),
    "trojan": ("password",),
    "hysteria": (),
    "hysteria2": ("password",),
    "tuic": ("uuid", "password"),
    "wireguard": ("private-key", "public-key"),
    "http": (),
    "socks5": (),
    "snell": ("psk",),
    "anytls": ("password",),
    "ssh": ("username",),
}

def validate_node(p):
    """入池前校验单个节点, 返回 (是否合格, 不合格原因)。一个坏节点不进配置。"""
    if not isinstance(p, dict):
        return False, "not_dict"
    p = sanitize_node(p, keep_internal=True)
    if not isinstance(p.get("name"), str) or not p["name"].strip():
        return False, "missing_name"
    if not isinstance(p.get("type"), str) or not p["type"].strip():
        return False, "missing_protocol"
    if not isinstance(p.get("server"), str) or not p["server"].strip():
        return False, "missing_server"
    node_type = str(p.get("type") or "").strip().lower()
    if not node_type:
        return False, "missing_protocol"
    if node_type not in SUPPORTED_NODE_TYPES:
        return False, "unknown_type"
    server = str(p.get("server") or "").strip()
    if not server or any(ch.isspace() for ch in server):
        return False, "missing_server"
    port = p.get("port")
    if isinstance(port, bool) or not isinstance(port, int) or not (1 <= port <= 65535):
        return False, "invalid_port"
    for field in NODE_REQUIRED_FIELDS.get(node_type, ()):
        if p.get(field) in (None, ""):
            return False, f"missing_{field}"
    if node_type in ("vmess", "vless", "tuic"):
        uuid = str(p.get("uuid") or "")
        if not re.fullmatch(r"[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}", uuid):
            return False, "invalid_uuid"
    if node_type == "hysteria" and not (p.get("auth-str") or p.get("auth")):
        return False, "missing_auth-str"
    if node_type == "wireguard" and not (p.get("ip") or p.get("ipv6")):
        return False, "missing_ip"
    if node_type == "ssh" and not (p.get("password") or p.get("private-key")):
        return False, "missing_password"
    for field in ("ws-opts", "grpc-opts", "h2-opts", "http-opts",
                  "reality-opts", "plugin-opts", "smux", "ech-opts"):
        if field in p and p[field] is not None and not isinstance(p[field], dict):
            return False, f"invalid_{field}"
    if "alpn" in p and p["alpn"] is not None and not isinstance(p["alpn"], list):
        return False, "invalid_alpn"
    if node_type in ("http", "socks5"):
        for field in ("username", "password"):
            if field in p and p[field] is not None and not isinstance(p[field], str):
                return False, f"invalid_{field}"
    _ws = p.get("ws-opts") or {}
    if _ws:
        if "path" in _ws and not isinstance(_ws["path"], str):
            return False, "invalid_ws_path"
        if "headers" in _ws and not isinstance(_ws["headers"], dict):
            return False, "invalid_ws_headers"
    _grpc = p.get("grpc-opts") or {}
    if _grpc and "grpc-service-name" in _grpc and not isinstance(
            _grpc["grpc-service-name"], str):
        return False, "invalid_grpc_service_name"
    _h2 = p.get("h2-opts") or {}
    if _h2:
        if "path" in _h2 and not isinstance(_h2["path"], str):
            return False, "invalid_h2_path"
        if "host" in _h2 and not isinstance(_h2["host"], (str, list)):
            return False, "invalid_h2_host"
    _reality = p.get("reality-opts")
    if _reality is not None:
        if not isinstance(_reality, dict):
            return False, "invalid_reality_opts"
        if not isinstance(_reality.get("public-key"), str) or not _reality["public-key"]:
            return False, "missing_reality_public_key"
        if not isinstance(_reality.get("short-id"), str) or not _reality["short-id"]:
            return False, "missing_reality_short_id"
    return True, ""

def select_diverse_candidates(candidates, quota):
    """源内按地区轮转选候选, 同地区内历史分高者优先, 避免单一地区占满配额。"""
    if quota <= 0:
        return []
    buckets = {}
    for p in candidates:
        region = parse_region(p.get("name", ""), p.get("_cc", ""))[0] or "其他"
        buckets.setdefault(region, []).append(p)
    for bucket in buckets.values():
        bucket.sort(key=lambda q: (-hist_score(q),
                                   0 if str(q.get("type", "")).lower() in
                                   ("vless", "ss", "trojan", "anytls", "hysteria2") else 1))
    ordered_regions = sorted(
        buckets, key=lambda r: -hist_score(buckets[r][0]) if buckets[r] else 0)
    selected, indexes = [], {r: 0 for r in ordered_regions}
    while len(selected) < quota:
        progressed = False
        for region in ordered_regions:
            idx = indexes[region]
            if idx < len(buckets[region]):
                selected.append(buckets[region][idx])
                indexes[region] += 1
                progressed = True
                if len(selected) >= quota:
                    break
        if not progressed:
            break
    return selected

def parse_region(name, cc=""):
    """按出口国家代码或扩充后的节点名别名解析地区, 返回 (cc, 国旗, 地区)。"""
    cc = str(cc or "").strip().upper()
    if cc in CC_REGION:
        flag, region = CC_REGION[cc]
        return cc, flag, region
    text = str(name or "")
    low = text.lower()
    for code, aliases in REGION_ALIASES:
        flag, region = CC_REGION[code]
        if flag in text or region in text:
            return code, flag, region
        if any(alias.lower() in low for alias in aliases):
            return code, flag, region
        if re.search(r"(?<![A-Za-z])" + code + r"(?![A-Za-z])", text):
            return code, flag, region
    return "", "🌐", "其他"

_LOCK_PATH = "pick20.lock"
_lock_fd = None

def _acquire_run_lock():
    """v76: 并发锁。已有未过期锁时拒绝第二实例; 超过6小时的锁视为残留。"""
    global _lock_fd
    try:
        if os.path.exists(_LOCK_PATH):
            _stale = time.time() - os.path.getmtime(_LOCK_PATH) > 6 * 3600
            if not _stale and os.name != "nt":
                try:
                    _lock_text = open(_LOCK_PATH, encoding="utf-8").read()
                    _m = re.search(r"pid=(\d+)", _lock_text)
                    if _m:
                        os.kill(int(_m.group(1)), 0)
                    else:
                        _stale = True
                except ProcessLookupError:
                    _stale = True
                except PermissionError:
                    _stale = False
                except Exception:
                    pass
            if _stale:
                os.remove(_LOCK_PATH)
        _lock_fd = os.open(_LOCK_PATH, os.O_CREAT | os.O_EXCL | os.O_WRONLY)
        os.write(_lock_fd, f"pid={os.getpid()} ts={time.time():.0f}\n".encode())
        return True
    except FileExistsError:
        print("已有 pick20 正在运行(并发锁未释放), 本实例退出, 避免状态文件互相覆盖")
        return False
    except Exception as e:
        print(f"并发锁创建失败({e}), 为避免并发写坏状态, 本轮退出")
        return False

def _release_run_lock():
    global _lock_fd
    try:
        if _lock_fd is not None:
            os.close(_lock_fd)
    except Exception:
        pass
    _lock_fd = None
    try:
        os.remove(_LOCK_PATH)
    except Exception:
        pass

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
                _content_length = r.headers.get("Content-Length") if getattr(r, "headers", None) else None
                if _content_length and int(_content_length) > MAX_FETCH_BYTES:
                    raise ValueError(f"拉源超过大小上限{MAX_FETCH_BYTES // 1024 // 1024}MB")
                _chunks = []
                _total_bytes = 0
                while True:
                    if time.time() > _deadline:
                        raise TimeoutError(f"拉源超{budget}秒硬截止")
                    _chunk = r.read1(65536) if hasattr(r, "read1") else r.read(65536)
                    if not _chunk:
                        break
                    _total_bytes += len(_chunk)
                    if _total_bytes > MAX_FETCH_BYTES:
                        raise ValueError(f"拉源超过大小上限{MAX_FETCH_BYTES // 1024 // 1024}MB")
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
                        _proxies.append({"name": f"{_cc} proxifly".strip(), "type": _u.scheme,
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

def _bar(pct, label=""):
    n = int(pct / 5)
    print(f"\r{'█' * n}{'░' * (20 - n)} {pct:3d}% {label}", end="", flush=True)
    if pct >= 100:
        print()

def _stage(pct, label):
    print(f"\n{'=' * 44}\n  {label}\n{'=' * 44}")
    _bar(pct, label)

def _main_impl():
    _t_start = time.time()
    print(f"🐟 freepool v{VERSION} 模式={'大池子BIG' if BIG else '日常'}")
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
    print("云更新: 已取消, 本地版直接跑")  # v70
    print(f"[计时] 云更新检查 {time.time()-_t_upd:.1f}秒")
    print("目标: 质量优先 入选>=12 TG组>=10且媒体可下载 只留自动最快/TG可用")
    _args = [a for a in sys.argv[1:] if a != "--big"]
    mihomo = _args[0] if _args else ("./mihomo.exe" if os.name == "nt" else "./mihomo")
    seen, cands = set(), []
    # v60 小池沉淀: 上轮延迟好的节点集合优先复测, 只跑小池+少量新源补充
    prev_keys = set()
    try:
        _sp = load_state_json("small_pool.json", [], normalize_small_pool)
        _sp = [e for e in _sp if time.time() - e.get("ts", 0) < 3 * 86400][:60]
        for e in _sp:
            q = dict(e["proxy"]); q["_prev"] = True
            q["_src"] = e.get("source") or q.get("_src") or "small_pool"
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
        for q in load_state_json("last_alive.json", [], normalize_proxy_list)[:20]:
            q = dict(q); q["_prev"] = True; q["_src"] = q.get("_src") or "last_alive"
            k = (q.get("type"), q.get("server"), q.get("port"),
                 q.get("uuid") or q.get("password") or q.get("cipher"))
            if k not in seen:
                seen.add(k); prev_keys.add(k); cands.append(q)
        if prev_keys:
            print(f"上轮存活 {len(prev_keys)} 个, 优先复测")
    except Exception:
        pass
    if len(cands) > PREV_CANDIDATE_QUOTA:
        cands.sort(key=lambda p: -hist_score(p))
        print(f"存活/小池候选超过配额, 按历史分截到{PREV_CANDIDATE_QUOTA}个")
        cands = cands[:PREV_CANDIDATE_QUOTA]
    # 源产出历史用于配额±25%滚动调整
    hist = load_state_json("source_stats.json", {}, normalize_source_stats)
    _t_fetch = time.time()
    _cache = load_state_json("source_cache.json", {}, normalize_dict_state)
    _fetch_fails = load_state_json("fetch_fails.json", {}, normalize_dict_state)
    _rq_all = load_state_json("run_quality.json", {}, normalize_dict_state)
    _prev_quality = _rq_all.get("big" if BIG else "daily") or _rq_all
    if not isinstance(_prev_quality, dict):
        _prev_quality = {}
    print(f"回滚基准来源: {'大池子轮' if BIG else '日常轮'} 上轮真通{_prev_quality.get('verified',0)} TG{_prev_quality.get('tg',0)}")
    _source_cache_age = {}
    def _fetch_one(su):
        _t0 = time.time()
        c = _cache.get(su[0]) if isinstance(_cache.get(su[0]), dict) else {}
        _cache_age = (time.time() - c.get("ts", 0)) / 3600 if c.get("ts") else None
        if _cache_age is not None:
            print(f"  源 {su[0]} 缓存年龄 {_cache_age:.1f}小时, 本轮先刷新")
        try:
            _budget = 20 if BIG else (6 if su[0] == "looomix-light" else 8)
            proxies = fetch(su[1], budget=_budget).get("proxies") or []
            _source_cache_age[su[0]] = 0.0
            _cache[su[0]] = {"ts": time.time(), "proxies": proxies}
            _fetch_fails[su[0]] = {"fails": 0, "last_probe": time.time()}
            print(f"  拉源 {su[0]} {time.time()-_t0:.1f}秒 {len(proxies)}个")
            return su[0], proxies
        except Exception as e:
            _ff = _fetch_fails.get(su[0]) if isinstance(_fetch_fails.get(su[0]), dict) else {}
            _fetch_fails[su[0]] = {"fails": int(_safe_float(_ff.get("fails"))) + 1, "last_probe": time.time()}
            if c.get("proxies"):
                _source_cache_age[su[0]] = _cache_age or 0.0
                print(f"  拉源 {su[0]} 刷新失败{time.time()-_t0:.1f}秒, 用旧缓存{len(c['proxies'])}个"
                      f"(年龄{_cache_age:.1f}小时)" if _cache_age is not None else
                      f"  拉源 {su[0]} 刷新失败, 用旧缓存{len(c['proxies'])}个")
                return su[0], c["proxies"]
            print(f"  拉源 {su[0]} 失败 {time.time()-_t0:.1f}秒, 无缓存兜底")
            return su[0], e
    with concurrent.futures.ThreadPoolExecutor(9) as _ex:
        _fetched = dict(_ex.map(_fetch_one, SOURCES))
    print(f"[计时] 拉源 {time.time()-_t_fetch:.1f}秒")
    try:
        atomic_write_json("source_cache.json", _cache)
        atomic_write_json("fetch_fails.json", _fetch_fails)
    except Exception:
        pass
    _carrier = ""
    try:
        _ncfg = configparser.ConfigParser(); _ncfg.read("config.ini", encoding="utf-8")
        _carrier = _ncfg.get("network", "carrier", fallback="").strip()
    except Exception:
        pass
    print(f"运营商适配: {_carrier or '未配置'} (不因运营商/晚高峰/地区砍候选)")
    # v79 候选配额: 指定基础额合计1160 + 存活/小池40 = 日常硬上限1200。
    _quota_scale = 2 if BIG else 1
    _raw_sizes = {s: (len(v) if isinstance(v, list) else 0)
                  for s, v in _fetched.items()}
    _source_quotas = compute_source_quotas(hist, _source_cache_age, _quota_scale,
                                          raw_sizes=_raw_sizes)
    for _src_name, _ in SOURCES:
        _rounds, _bad_rounds = _normalize_rounds(hist.get(_src_name))
        _avg_yield = (sum(r["verified"] for r in _rounds) / len(_rounds)
                      if _rounds else 0)
        _rate_text = (f"{_avg_yield / BASE_SOURCE_QUOTAS.get(_src_name, 1):.1%}"
                      if _rounds else "无历史")
        print(f"源配额 {_src_name}: 基础{BASE_SOURCE_QUOTAS.get(_src_name, 0) * _quota_scale} "
              f"历史平均真通{_avg_yield:.1f} 产出率约{_rate_text} "
              f"缓存年龄{_source_cache_age.get(_src_name, 0.0):.1f}小时 "
              f"调整后上限{_source_quotas.get(_src_name, 20 * _quota_scale)}")
    print(f"候选总量硬上限{CANDIDATE_CAP}, 存活/小池{len(cands)}个, "
          f"源配额合计{sum(_source_quotas.values())}, 任一源上限{300 * _quota_scale}")
    from collections import Counter as _Counter
    for src, url in SOURCES:
        proxies = _fetched.get(src)
        if isinstance(proxies, Exception) or proxies is None:
            print(f"[跳过] {src}: {proxies}"); continue
        _raw_n = len(proxies)
        _local, _local_keys = [], set()
        _cert_local = []
        _funnel = {'skip_cert': 0, 'cert_recheck': 0, 'ali': 0, 'dedup': 0, 'invalid': 0}
        _invalid_reasons = _Counter()
        for p in proxies:
            if not isinstance(p, dict):
                _funnel['invalid'] += 1; continue
            _cert_recheck = bool(p.get("skip-cert-verify"))
            if str(p.get("server", "")).startswith("8.217."):
                _funnel['ali'] += 1; continue
            if any(k in str(p.get("name", "")).lower() for k in ("阿里", "aliyun", "alibaba")):
                _funnel['ali'] += 1; continue
            _candidate = sanitize_node(p, keep_internal=True)
            _candidate.pop("skip-cert-verify", None)  # v80: 去掉跳过校验, 用真证书验证
            if _cert_recheck:
                _candidate["_cert_recheck"] = True
            _candidate["name"] = f"{clean_node_name(p.get('name'))}·{src}"
            _candidate["_src"] = src
            _ok, _reason = validate_node(_candidate)
            if not _ok:
                _funnel['invalid'] += 1
                _invalid_reasons[_reason] += 1
                continue
            _key = (_candidate.get("type"), _candidate.get("server"),
                    _candidate.get("port"),
                    _candidate.get("uuid") or _candidate.get("password")
                    or _candidate.get("cipher"))
            if _key in seen or _key in _local_keys:
                _funnel['dedup'] += 1; continue
            _local_keys.add(_key)
            if _cert_recheck:
                _cert_local.append((_key, _candidate))
            else:
                _local.append((_key, _candidate))
        _quota = _source_quotas.get(src, 20 * _quota_scale)
        _selected = select_diverse_candidates([q for _, q in _local], _quota)
        if len(_selected) < _quota and _cert_local:
            _cert_selected = select_diverse_candidates(
                [q for _, q in _cert_local], _quota - len(_selected))
            _selected.extend(_cert_selected)
            _funnel['cert_recheck'] = len(_cert_selected)
        _funnel['skip_cert'] = len(_cert_local) - _funnel['cert_recheck']
        _selected_ids = {id(q) for q in _selected}
        for _key, _candidate in _local + _cert_local:
            if id(_candidate) in _selected_ids:
                seen.add(_key)
                cands.append(_candidate)
        print(f"{src}: 原始{_raw_n} 合格候选{len(_local) + len(_cert_local)} 配额{_quota} "
              f"新增候选{len(_selected)} 配额外{max(0, len(_local) + len(_cert_local) - len(_selected))} "
              f"漏斗: skip-cert证书复验入池{_funnel['cert_recheck']}/配额外{_funnel['skip_cert']} "
              f"不合格{_funnel['invalid']}{dict(_invalid_reasons) if _invalid_reasons else ''} "
              f"阿里{_funnel['ali']} 去重{_funnel['dedup']}")
    # 候选排序只影响测速顺序, 不截断候选
    def prio(p):
        n = p["name"]
        for i, ks in enumerate([("香港","HK","Hong Kong","\U0001F1ED\U0001F1F0"),("日本","JP","Japan","\U0001F1EF\U0001F1F5"),("台湾","TW","Taiwan","\U0001F1F9\U0001F1FC"),("韩国","KR","Korea","\U0001F1F0\U0001F1F7"),("新加坡","SG","Singapore","\U0001F1F8\U0001F1EC")]):
            if any(k in n for k in ks):
                return i
        return 9
    cands.sort(key=lambda p: (-hist_score(p), prio(p)))
    if len(cands) > CANDIDATE_CAP:
        cands.sort(key=lambda p: (0 if p.get("_prev") else 1, -hist_score(p), prio(p)))
        print(f"候选超过总量上限, 按优先/历史分截到{CANDIDATE_CAP}个")
        cands = cands[:CANDIDATE_CAP]
    print(f"漏斗: 候选入池{len(cands)}个, 总量上限{CANDIDATE_CAP}; "
          "skip-cert节点已去掉跳过校验后入池复验, 证书无效会在真通阶段被淘汰, 最终入选不带skip-cert-verify")
    from collections import Counter
    print("候选地区分布:", dict(Counter(parse_region(p["name"])[2] for p in cands)))
    _stage(30, "阶段2/5 延迟测速")
    print(f"候选共 {len(cands)} 个, 开始测延迟..." + (" [大池子模式 预计3-5分钟, 手机会发热, 建议插电跑]" if BIG else ""))

    # v65 反思修复: 重名节点会让mihomo配置非法直接退出->测速接口拒连全灭; 先唯一化名字+清洗字段
    cands = [sanitize_node(p, keep_internal=True) for p in cands]
    _valid_cands, _invalid_reasons = [], _Counter()
    for _p in cands:
        _ok, _reason = validate_node(_p)
        if _ok:
            _valid_cands.append(_p)
        else:
            _invalid_reasons[_reason] += 1
    if _invalid_reasons:
        print(f"入池前校验剔除{sum(_invalid_reasons.values())}个坏节点: {dict(_invalid_reasons)}")
    cands = _valid_cands
    _name_seen = set()
    for _p in cands:
        _p["port"] = int(_p.get("port") or 0)
        _p["server"] = str(_p.get("server") or "")
        _nm = str(_p.get("name") or "node")
        _base, _i = _nm, 1
        while _nm in _name_seen:
            _i += 1
            _nm = f"{_base}#{_i}"
        _name_seen.add(_nm)
        _p["name"] = _nm
    if not cands:
        raise RuntimeError("候选校验后为空, 本轮中止且不覆盖订阅")
    _mixed_port, _api_port = _pick_free_ports()
    API = f"http://127.0.0.1:{_api_port}"
    if (_mixed_port, _api_port) != (17890, 19090):
        print(f"默认端口17890/19090被占用(可能上轮残留), 改用空闲端口组 "
              f"mixed={_mixed_port} api={_api_port}, 不误杀占用进程")
    else:
        print(f"mihomo端口组: mixed={_mixed_port} api={_api_port}")
    def _write_test_config(candidates, listeners=None):
        # NODE_i 单节点组只给前60个终检候选建, 避免660个组拖慢启动/接口
        _cfg = {"mixed-port": _mixed_port, "allow-lan": False, "mode": "rule",
                "log-level": "error",
                "external-controller": f"127.0.0.1:{_api_port}",
                "proxies": candidates,
                "proxy-groups": ([{"name": "AUTO", "type": "select",
                                   "proxies": [p["name"] for p in candidates]}]
                                 + [{"name": f"NODE_{i}", "type": "select",
                                     "proxies": [p["name"]]}
                                    for i, p in enumerate(candidates[:60])]),
                "rules": ["MATCH,AUTO"]}
        if listeners:
            _cfg["listeners"] = listeners
        atomic_write_text("test-config.yaml",
                          yaml.safe_dump(_cfg, allow_unicode=True, sort_keys=False))
    def _mihomo_config_test(candidates):
        if not candidates:
            return False, "empty candidates"
        _write_test_config(candidates)
        try:
            _run = subprocess.run([mihomo, "-t", "-f", "test-config.yaml", "-d", "."],
                                  timeout=15, stdout=subprocess.PIPE,
                                  stderr=subprocess.STDOUT, text=True,
                                  encoding="utf-8", errors="ignore")
            _out = (_run.stdout or "")[-2000:]
            if _run.returncode != 0 and any(k in _out.lower() for k in
                    ("flag provided but not defined", "unknown shorthand",
                     "unknown flag", "invalid argument")):
                return None, _out
            return _run.returncode == 0, _out
        except FileNotFoundError as e:
            return None, str(e)
        except Exception as e:
            return False, str(e)
    _isolated_removed = []
    def _isolate_bad_batch(candidates):
        _ok, _out = _mihomo_config_test(candidates)
        if _ok or _ok is None:
            return list(candidates)
        if len(candidates) == 1:
            _bad = candidates[0]
            _isolated_removed.append(_bad)
            print(f"mihomo配置隔离剔除坏节点: {_bad.get('name')} "
                  f"来源={_bad.get('_src')} type={_bad.get('type')} "
                  f"原因={str(_out)[-300:]}")
            if len(_isolated_removed) > MAX_ISOLATED_NODES:
                raise RuntimeError("mihomo坏节点隔离超过上限, 本轮中止且不覆盖订阅")
            return []
        _mid = len(candidates) // 2
        return (_isolate_bad_batch(candidates[:_mid])
                + _isolate_bad_batch(candidates[_mid:]))
    # 先用 mihomo -t 预检; 报错带proxy序号时逐个剔除, 无序号时分批二分隔离。
    for _attempt in range(MAX_ISOLATED_NODES):
        _cfg_ok, _cfg_out = _mihomo_config_test(cands)
        if _cfg_ok or _cfg_ok is None:
            break
        _m = re.search(r"proxy\s+(\d+)", _cfg_out or "")
        if not _m:
            break
        _idx = int(_m.group(1))
        if 0 <= _idx < len(cands):
            _removed = cands.pop(_idx)
        elif 0 < _idx <= len(cands):
            _removed = cands.pop(_idx - 1)
        else:
            break
        _isolated_removed.append(_removed)
        print(f"mihomo预检剔除坏节点#{_idx}: {_removed.get('name')} "
              f"来源={_removed.get('_src')} type={_removed.get('type')} "
              f"原因={str(_cfg_out)[-300:]}")
    else:
        _cfg_ok = False
    if _cfg_ok is False:
        _healed = []
        for _start in range(0, len(cands), 128):
            _chunk = cands[_start:_start + 128]
            _chunk_ok, _ = _mihomo_config_test(_chunk)
            if _chunk_ok or _chunk_ok is None:
                _healed.extend(_chunk)
            else:
                _healed.extend(_isolate_bad_batch(_chunk))
        print(f"mihomo分批隔离完成: {len(cands)} -> {len(_healed)}个候选, "
              f"累计剔除{len(_isolated_removed)}个")
        cands = _healed
        _cfg_ok, _cfg_out = _mihomo_config_test(cands)
        if _cfg_ok is False:
            raise RuntimeError("mihomo配置隔离后仍不合法, 本轮中止且不覆盖订阅")
    if not cands:
        raise RuntimeError("mihomo配置隔离后候选为空, 本轮中止且不覆盖订阅")
    proc = None
    _api_ok = False
    def _start_once(_start_attempt):
        """单次启动尝试: 换空闲端口->写配置->启动->等API(区分进程退出/接口未就绪)。
        返回 (ok, info); 失败记录退出码与API异常, 带proxy序号时剔除坏节点。"""
        nonlocal proc, API, _mixed_port, _api_port
        _mixed_port, _api_port = _pick_free_ports()
        API = f"http://127.0.0.1:{_api_port}"
        _write_test_config(cands)
        _mihomo_log = open("mihomo.log", "wb")
        try:
            proc = subprocess.Popen([mihomo, "-f", "test-config.yaml", "-d", "."],
                                    stdout=_mihomo_log, stderr=_mihomo_log)
        except Exception as e:
            _mihomo_log.close()
            print(f"mihomo启动失败(第{_start_attempt + 1}/5次) 端口mixed={_mixed_port} "
                  f"api={_api_port} Popen异常={type(e).__name__}: {e}")
            return False, {"error": f"{type(e).__name__}: {e}"}
        _ok, _last_exc, _exit = _wait_for_api(proc, API, timeout=20.0)
        if _ok:
            print(f"mihomo启动成功(第{_start_attempt + 1}次) 端口mixed={_mixed_port} "
                  f"api={_api_port} 候选{len(cands)}个")
            return True, {"mixed_port": _mixed_port, "api_port": _api_port}
        _log_tail = ""
        try:
            _log_tail = open("mihomo.log", encoding="utf-8", errors="ignore").read()[-2000:]
        except Exception:
            pass
        print(f"mihomo启动失败(第{_start_attempt + 1}/5次) 端口mixed={_mixed_port} "
              f"api={_api_port} proc退出码={_exit} "
              f"API最后异常={_last_exc or '无'} 日志尾部:\n{_log_tail}")
        try:
            if proc.poll() is None:
                proc.terminate()
                proc.wait(timeout=3)
        except Exception:
            try:
                proc.kill()
            except Exception:
                pass
        finally:
            _mihomo_log.close()
        _m = re.search(r"proxy\s+(\d+)", _log_tail)
        if _m and cands:
            _idx = int(_m.group(1))
            _removed = None
            if 0 <= _idx < len(cands):
                _removed = cands.pop(_idx)
            elif 0 < _idx <= len(cands):
                _removed = cands.pop(_idx - 1)
            if _removed is not None:
                _isolated_removed.append(_removed)
                print(f"mihomo启动自愈剔除坏节点#{_idx}: {_removed.get('name')} "
                      f"来源={_removed.get('_src')} 原因={_log_tail[-300:]}")
                if len(_isolated_removed) > MAX_ISOLATED_NODES:
                    raise RuntimeError("mihomo坏节点隔离超过上限, 本轮中止且不覆盖订阅")
        return False, {"exit_code": _exit, "api_error": _last_exc,
                       "mixed_port": _mixed_port, "api_port": _api_port}
    _api_ok, _start_tries, _start_info = _retry_start(_start_once, max_attempts=5)
    if not _api_ok:
        print(f"mihomo启动重试{_start_tries}次仍失败, 最后信息={_start_info}")
    _node_group = {id(p): f"NODE_{i}" for i, p in enumerate(cands[:60])}
    _listener_port = {}
    def _reload_with_listeners(nodes):
        """给一批节点各开一个本地入站端口并热重载, 实际下载可真并行。
        失败返回空 dict, 调用方降级串行 AUTO, 不拖死主流程。"""
        nodes = list(nodes)[:80]
        if not nodes:
            return {}
        _listen_base = None
        for _base in range(18000, 19000, 100):
            if all(_port_free(_base + i) for i in range(len(nodes))):
                _listen_base = _base
                break
        if _listen_base is None:
            print("并行入站端口段都被占用, 实际下载降级串行")
            return {}
        listeners = [{"name": f"LISTEN_{i}", "type": "mixed",
                      "port": _listen_base + i, "proxy": p["name"]}
                     for i, p in enumerate(nodes)]
        try:
            _write_test_config(cands, listeners=listeners)
            _data = json.dumps({"path": os.path.abspath("test-config.yaml")}).encode()
            _req = urllib.request.Request(
                API + "/configs?force=true", data=_data, method="PUT",
                headers={"Content-Type": "application/json"})
            urllib.request.urlopen(_req, timeout=10).read()
            for _ in range(30):
                try:
                    urllib.request.urlopen(API + "/version", timeout=2)
                    break
                except Exception:
                    time.sleep(0.2)
            _listener_port.clear()
            _listener_port.update({id(p): _listen_base + i for i, p in enumerate(nodes)})
            print(f"并行实际下载入站已就绪: {len(nodes)}个节点端口")
            return dict(_listener_port)
        except Exception as e:
            print(f"并行入站重载失败({e}), 实际下载降级串行")
            _listener_port.clear()
            return {}
    print(f"测速接口诊断: {'正常' if _api_ok else '没起来'}")
    if not _api_ok:
        raise RuntimeError("mihomo测速接口未起来, 本轮中止且不覆盖订阅")
    try:
        errors = []
        def delay(p, timeout_ms=DELAY_TIMEOUT):
            q = urllib.parse.quote(p["name"], safe="")
            # v61 测速目标多路兜底: https目标被挡时换http/cloudflare, 防全失败误判
            for _tu in (TEST_URL, "https://t.me/", "https://telegram.org/",
                        "http://www.gstatic.com/generate_204"):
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
        # v82: 先快速TCP探活, 通了再测延迟, 死的快速跳过。
        # UDP协议(hysteria2/tuic)和上轮存活节点不探活直接测, 防误杀;
        # 同server:port只探一次。超时3秒: 握手>3s的节点5秒延迟测速也基本无望。
        _t_tcp = time.time()
        _tcp_cache = {}
        def _tcp_alive(p):
            _type = str(p.get("type", "")).lower()
            if p.get("_prev") or _type in ("hysteria2", "tuic"):
                return p
            _key = (str(p.get("server", "")), int(p.get("port") or 0))
            if _key in _tcp_cache:
                return p if _tcp_cache[_key] else None
            try:
                with socket.create_connection(_key, timeout=TCP_PROBE_TIMEOUT):
                    _tcp_cache[_key] = True
                    return p
            except Exception:
                _tcp_cache[_key] = False
                return None
        with concurrent.futures.ThreadPoolExecutor(64) as ex:
            _tcp_ok = [p for p in ex.map(_tcp_alive, cands) if p]
        print(f"[计时] TCP探活 {time.time()-_t_tcp:.1f}秒: 候选{len(cands)} "
              f"-> TCP通/免探{len(_tcp_ok)} / 跳过{len(cands) - len(_tcp_ok)}")
        results = []
        with concurrent.futures.ThreadPoolExecutor(DELAY_THREADS) as ex:
            for p, d in ex.map(delay, _tcp_ok):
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
        print(f"漏斗: 候选{len(cands)} -> 延迟可用{len(results)} / 延迟失败{len(cands) - len(results)}")
        if not results:
            print("诊断: 延迟测速全失败, 前几个错误:")
            for e in errors:
                print("  ", e)
            raise RuntimeError("延迟测速全失败, 本轮中止且不覆盖订阅")
        # 真实连通验证: https真通确认并发16, TG/带宽/终测并发8
        if results:
            _t_verify = time.time()
            _stage(55, "阶段3/5 真实连通验证")
            print("真实连通验证中(并发)...")
            # 配额扩围(保留v29快法): 延迟可用<40拉好协议候选
            if len(results) < 40:
                _have = {id(q) for _, q in results}
                # v46: 扩围补socks5/http(真通主力就是它们), 排在好协议后面
                _good = ("vless", "ss", "trojan", "anytls", "hysteria2")
                _extra = [q for q in cands if id(q) not in _have
                          and str(q.get("type", "")).lower() in _good + ("socks5", "http")]
                _main = {"proxy-pool", "komeiji6", "mahdibland"}
                _extra.sort(key=lambda q: (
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
                def _tcp_ok(q):
                    try:
                        with socket.create_connection((str(q["server"]), int(q["port"])), timeout=1.8):  # v46: TCP预筛2.5->1.8
                            return q
                    except Exception:
                        return None
                with concurrent.futures.ThreadPoolExecutor(DELAY_THREADS) as _ex:  # v76: 粗测并发32
                    _alive = [q for q in _ex.map(_tcp_ok, _picked) if q]
                print(f"[计时] 配额扩围 {time.time()-_t_verify:.1f}秒 候选{len(_picked)} TCP活{len(_alive)}")
                results = results + [(9999, q) for q in _alive]
            results.sort(key=lambda x: (0 if x[1].get("_prev") else 1, x[0]))
            _pool = list(results)  # v76: 延迟可用节点全部进真通确认, 不截断
            def _delay_api(q, url, timeout_ms):
                _q = urllib.parse.quote(q["name"], safe="")
                _u = f"{API}/proxies/{_q}/delay?url={urllib.parse.quote(url, safe='')}&timeout={timeout_ms}"
                try:
                    with urllib.request.urlopen(_u, timeout=timeout_ms/1000 + 2) as _r:
                        return json.load(_r).get("delay")
                except Exception:
                    return None
            def _switch_auto(q, group="AUTO"):
                """切指定组到节点并回读确认; 每节点独立组可并行实际下载。"""
                _data = json.dumps({"name": q["name"]}).encode()
                _group_q = urllib.parse.quote(group, safe="")
                for _try in range(2):
                    _req = urllib.request.Request(
                        f"{API}/proxies/{_group_q}", data=_data, method="PUT",
                        headers={"Content-Type": "application/json"})
                    urllib.request.urlopen(_req, timeout=2).read()
                    time.sleep(0.02)
                    with urllib.request.urlopen(f"{API}/proxies/{_group_q}", timeout=2) as _r:
                        if json.load(_r).get("now") == q["name"]:
                            return True
                return False
            def _proxy_fetch(q, url, max_bytes=65536, timeout=8, group=None,
                             proxy_port=None):
                """经指定节点实际下载, 返回状态/类型/字节数/耗时/正文。"""
                proxy_port = proxy_port or _listener_port.get(id(q))
                if not proxy_port:
                    group = group or _node_group.get(id(q), "AUTO")
                    if not _switch_auto(q, group):
                        raise RuntimeError("切换节点组未确认")
                    proxy_port = _mixed_port
                _opener = urllib.request.build_opener(urllib.request.ProxyHandler(
                    {"http": f"http://127.0.0.1:{proxy_port}",
                     "https": f"http://127.0.0.1:{proxy_port}"}))
                _req = urllib.request.Request(
                    url, headers={"User-Agent": "Mozilla/5.0", "Connection": "close"})
                _t0 = time.time()
                try:
                    with _opener.open(_req, timeout=timeout) as _r:
                        _body = _r.read(max_bytes + 1)
                        _clen = _r.headers.get("Content-Length")
                        return {"status": getattr(_r, "status", 200),
                                "content_type": _r.headers.get("Content-Type", ""),
                                "bytes": len(_body), "ms": int((time.time() - _t0) * 1000),
                                "content_length": int(_clen) if str(_clen).isdigit() else None,
                                "truncated": len(_body) > max_bytes,
                                "body": _body[:max_bytes]}
                except urllib.error.HTTPError as e:
                    _body = e.read(max_bytes + 1) if hasattr(e, "read") else b""
                    _clen = e.headers.get("Content-Length") if e.headers else None
                    return {"status": e.code,
                            "content_type": e.headers.get("Content-Type", "") if e.headers else "",
                            "bytes": len(_body), "ms": int((time.time() - _t0) * 1000),
                            "content_length": int(_clen) if str(_clen).isdigit() else None,
                            "truncated": len(_body) > max_bytes,
                            "body": _body[:max_bytes]}
            def _proxy_fetch_retry(q, url, max_bytes=65536, timeout=8):
                """单项失败重试一次; 两次都失败才记失败, 避免一次抖动误杀。"""
                _last = None
                for _attempt in range(2):
                    try:
                        return _proxy_fetch(q, url, max_bytes=max_bytes, timeout=timeout)
                    except Exception as e:
                        _last = e
                raise _last
            def _actual_tg_recheck(q, deadline):
                """入选后串行终检(有总时限): 头部/TG API/TG媒体实际下载与完整性。"""
                def _fetch_deadline(url, max_bytes):
                    _last = None
                    for _attempt in range(2):
                        _remain = deadline - time.time()
                        if _remain <= 0.5:
                            break
                        try:
                            return _proxy_fetch(q, url, max_bytes=max_bytes,
                                                timeout=min(5, max(1, _remain)))
                        except Exception as e:
                            _last = e
                    if _last:
                        raise _last
                    raise TimeoutError("入选终检总时限已到")
                try:
                    _header = _fetch_deadline("https://example.com/", 4096)
                    q["_header_ok"] = (_header["status"] in (200, 204)
                                       and bool(_header["content_type"]))
                    q["_header_status"] = _header["status"]
                except Exception:
                    q["_header_ok"] = False
                    q["_header_status"] = 0
                try:
                    _api = _fetch_deadline("https://api.telegram.org/", 4096)
                    q["_tg_api_ok"] = _api["status"] in (200, 400, 401)
                    q["_tg_api_ms"] = _api["ms"]
                    q["_tg_api_status"] = _api["status"]
                except Exception:
                    q["_tg_api_ok"] = False
                    q["_tg_api_ms"] = None
                    q["_tg_api_status"] = 0
                if q.get("_tg_media_actual_ok"):
                    # v82: 探针阶段已真下载并完整性校验通过, 终检不重复测媒体
                    q["_tg_hits"] = sum((bool(q.get("_tg_web_ms")),
                                         bool(q.get("_tg_api_ok")), True))
                    q["_tg"] = bool(q.get("_tg_web_ms") or q.get("_tg_api_ok"))
                    q["_tg_ms"] = (q.get("_tg_media_ms") or q.get("_tg_web_ms")
                                   or q.get("_tg_api_ms") or 99999)
                    q["_quality"] = quality_score(q.get("_median_ms") or q.get("_tg_ms") or 9999, q)
                    return q["_tg"]
                try:
                    _media = _fetch_deadline("https://telegram.org/img/t_logo.png", 262144)
                    _body = _media.get("body") or b""
                    _sig_ok = (_body.startswith(b"\x89PNG\r\n\x1a\n")
                               or _body.startswith(b"\xff\xd8\xff")
                               or _body.startswith((b"GIF87a", b"GIF89a"))
                               or (_body[:4] == b"RIFF" and _body[8:12] == b"WEBP"))
                    _len_ok = (_media.get("content_length") is None
                               or _media.get("content_length") == _media.get("bytes"))
                    q["_tg_media_ok"] = (_media["status"] == 200
                                         and _media["bytes"] >= TG_MEDIA_MIN_BYTES
                                         and not _media.get("truncated")
                                         and _len_ok and _sig_ok
                                         and str(_media["content_type"]).startswith("image/"))
                    q["_tg_media_ms"] = _media["ms"]
                    q["_tg_media_bytes"] = _media["bytes"]
                except Exception:
                    q["_tg_media_ok"] = False
                    q["_tg_media_ms"] = None
                    q["_tg_media_bytes"] = 0
                q["_tg_hits"] = sum((bool(q.get("_tg_web_ms")),
                                     bool(q.get("_tg_api_ok")),
                                     bool(q.get("_tg_media_ok"))))
                q["_tg"] = bool(q.get("_tg_media_ok")
                                and (q.get("_tg_web_ms") or q.get("_tg_api_ok")))
                q["_tg_ms"] = (q.get("_tg_media_ms") or q.get("_tg_web_ms")
                               or q.get("_tg_api_ms") or 99999)
                q["_quality"] = quality_score(q.get("_median_ms") or q.get("_tg_ms") or 9999, q)
                return q["_tg"]
            # 1) https真通确认并发16; 上轮存活失败换目标重试
            def _check_true(item):
                d, q = item
                dl = _delay_api(q, "https://www.gstatic.com/generate_204", 3500)
                if not dl:
                    dl = _delay_api(q, "https://t.me/", 3500)  # v62 可达目标兜底
                if not dl and q.get("_prev"):
                    dl = _delay_api(q, "https://cp.cloudflare.com/generate_204", 3500)
                return (dl or d, q) if dl else None
            verified = []
            with concurrent.futures.ThreadPoolExecutor(CONFIRM_THREADS) as _ex:
                for r in _ex.map(_check_true, _pool):
                    if r:
                        verified.append(r)
            if len(verified) < 12 and not BIG:
                _have_ids = {id(q) for _, q in verified}
                _retry = [(d, q) for d, q in _pool if id(q) not in _have_ids]
                def _check_true2(item):
                    d, q = item
                    dl = _delay_api(q, "https://www.google.com/generate_204", 4000)
                    return (dl, q) if dl else None
                with concurrent.futures.ThreadPoolExecutor(CONFIRM_THREADS) as _ex:
                    _more = [r for r in _ex.map(_check_true2, _retry) if r]
                if _more:
                    verified.extend(_more)
                    print(f"真通二次验证(换google目标)多捞 {len(_more)} 个")
            print(f"[计时] 真通验证 {time.time()-_t_verify:.1f}秒, 真通{len(verified)}个")
            print(f"漏斗: 真通确认池{len(_pool)} -> 真通{len(verified)} / 未真通{len(_pool) - len(verified)}")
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
            # 2) v82 质量探针初筛: 按延迟/存活/历史/协议取前40测全套
            # (带宽/TG/常用站/头部), 其余只测TG三项保递补资格。
            # 前40是入选池20的2倍; 若全套组TG初步合格<16, 从TG-only组
            # 按延迟递补全套探针, 保证不误杀能入选的。
            _t_quality = time.time()
            verified.sort(key=lambda x: (0 if x[1].get("_prev") else 1,
                                         x[0] + PROTO_PENALTY.get(
                                             str(x[1].get("type", "")).lower(), 2.0) * 20
                                         - hist_score(x[1])))
            def _quality_probe(item, full=True):
                d, q = item
                q["_hist_score_snapshot"] = hist_score(q)
                q["_probe_full"] = full
                q["_tg_web_ms"] = _delay_api(q, "https://t.me/", 4000)
                q["_tg_api_doc_ms"] = _delay_api(q, "https://core.telegram.org/bots/api", 4000)
                q["_tg_media_delay_ms"] = _delay_api(q, "https://telegram.org/img/t_logo.png", 6000)
                if full:
                    q["_header_delay_ms"] = _delay_api(q, "https://example.com/", 4000)
                    q["_header_ok"] = bool(q["_header_delay_ms"])
                    _site_urls = ("https://www.google.com/generate_204", "https://cp.cloudflare.com/generate_204", "https://www.wikipedia.org/static/favicon/wikipedia.ico")
                    _site_samples = [ms for ms in (_delay_api(q, _u, 4000) for _u in _site_urls) if ms]
                    q["_site_hits"] = len(_site_samples)
                    q["_site_ms"] = int(statistics.median(_site_samples)) if _site_samples else None
                    q["_bw_ms"] = _delay_api(q, "https://speed.cloudflare.com/__down?bytes=524288", 8000)
                    q["_bw_kbps"] = int(524288 * 8 / q["_bw_ms"]) if q["_bw_ms"] else 0
                    # v82: 全套组TG媒体直接真下载校验(有独立入站端口时),
                    # 终检复用结果不重复测; 失败不标记, 终检照常重试。
                    if id(q) in _listener_port and q["_tg_media_delay_ms"]:
                        try:
                            _media = _proxy_fetch_retry(q, "https://telegram.org/img/t_logo.png",
                                                        max_bytes=262144, timeout=8)
                            _body = _media.get("body") or b""
                            _sig_ok = (_body.startswith(b"\x89PNG\r\n\x1a\n")
                                       or _body.startswith(b"\xff\xd8\xff")
                                       or _body.startswith((b"GIF87a", b"GIF89a"))
                                       or (_body[:4] == b"RIFF" and _body[8:12] == b"WEBP"))
                            _len_ok = (_media.get("content_length") is None
                                       or _media.get("content_length") == _media.get("bytes"))
                            if (_media["status"] == 200
                                    and _media["bytes"] >= TG_MEDIA_MIN_BYTES
                                    and not _media.get("truncated")
                                    and _len_ok and _sig_ok
                                    and str(_media["content_type"]).startswith("image/")):
                                q["_tg_media_actual_ok"] = True
                                q["_tg_media_ms"] = _media["ms"]
                                q["_tg_media_bytes"] = _media["bytes"]
                        except Exception:
                            pass
                else:
                    q["_header_delay_ms"] = None
                    q["_header_ok"] = False
                    q["_site_hits"] = 0
                    q["_site_ms"] = None
                    q["_bw_ms"] = None
                    q["_bw_kbps"] = 0
                q["_tg_api_ok"] = bool(q["_tg_api_doc_ms"])
                q["_tg_media_ok"] = bool(q.get("_tg_media_actual_ok")
                                         or q["_tg_media_delay_ms"])
                q["_tg_hits"] = sum((bool(q.get("_tg_web_ms")),
                                     bool(q.get("_tg_api_ok")),
                                     bool(q.get("_tg_media_ok"))))
                q["_tg"] = bool(q.get("_tg_media_ok")
                                and (q.get("_tg_web_ms") or q.get("_tg_api_ok")))
                q["_tg_ms"] = (q.get("_tg_media_ms") or q.get("_tg_media_delay_ms")
                               or q.get("_tg_web_ms")
                               or q.get("_tg_api_doc_ms") or 99999)
                return item
            _full_items = list(verified[:PROBE_FULL_CAP])
            _tg_only_items = list(verified[PROBE_FULL_CAP:])
            if "_reload_with_listeners" in locals():
                _reload_with_listeners([q for _, q in _full_items])
            def _run_probes(items, full):
                if not items:
                    return
                _executor = concurrent.futures.ThreadPoolExecutor(QUALITY_THREADS)
                _futures = {_executor.submit(_quality_probe, item, full): item
                            for item in items}
                _done, _not_done = concurrent.futures.wait(
                    _futures, timeout=QUALITY_PROBE_DEADLINE_SECONDS)
                for _fut in _not_done:
                    _fut.cancel()
                    _d, _q = _futures[_fut]
                    _q.setdefault("_hist_score_snapshot", hist_score(_q))
                    for _field in ("_tg_web_ms", "_tg_api_doc_ms", "_tg_media_delay_ms",
                                   "_header_delay_ms", "_site_ms", "_bw_ms"):
                        _q.setdefault(_field, None)
                    _q.setdefault("_header_ok", False)
                    _q.setdefault("_site_hits", 0)
                    _q.setdefault("_bw_kbps", 0)
                    _q.setdefault("_tg_api_ok", False)
                    _q.setdefault("_tg_media_ok", False)
                    _q.setdefault("_tg_hits", 0)
                    _q.setdefault("_tg", False)
                    _q.setdefault("_tg_ms", 99999)
                _executor.shutdown(wait=True, cancel_futures=True)
                if _not_done:
                    print(f"质量探针总时限{QUALITY_PROBE_DEADLINE_SECONDS}秒已到, "
                          f"{len(_not_done)}个未完成节点按探针失败扣分")
            _run_probes(_full_items, True)
            _run_probes(_tg_only_items, False)
            _full_tg = sum(1 for _, q in _full_items if q.get("_tg"))
            if _full_tg < 16:
                _promote = [item for item in _tg_only_items if item[1].get("_tg")][:20]
                if _promote:
                    print(f"全套探针组TG初步合格{_full_tg}<16, 从TG-only组递补"
                          f"{len(_promote)}个测全套, 防误杀")
                    if "_reload_with_listeners" in locals():
                        _reload_with_listeners([q for _, q in _full_items + _promote])
                    _run_probes(_promote, True)
                    _full_items.extend(_promote)
            print(f"探针初筛: 真通{len(verified)} 全套{len(_full_items)} "
                  f"TG-only{len(_tg_only_items)}")
            print(f"漏斗: 真通{len(verified)} -> TG网页{sum(1 for _, q in verified if q.get('_tg_web_ms'))}"
                  f"/API文档{sum(1 for _, q in verified if q.get('_tg_api_ok'))}"
                  f"/媒体探针{sum(1 for _, q in verified if q.get('_tg_media_ok'))}"
                  f"/TG初步合格{sum(1 for _, q in verified if q.get('_tg'))}"
                  f"; 头部探针{sum(1 for _, q in verified if q.get('_header_ok'))}"
                  f"; 常用站至少1通{sum(1 for _, q in verified if q.get('_site_hits'))}"
                  f"; 带宽成功{sum(1 for _, q in verified if q.get('_bw_ms'))}")
            print(f"[计时] TG/带宽/头部/常用站并行探针 {time.time()-_t_quality:.1f}秒")
            # v36 稳定性历史更新 + 打印前几名
            for d, q in verified:
                h = NODE_HIST.setdefault(_hist_key(q), {"count": 0, "delays": []})
                h["count"] = h.get("count", 0) + 1; h["ts"] = time.time()
                h["ok"] = h.get("ok", 0) + 1
                if q.get("_tg"): h["tg_ok"] = h.get("tg_ok", 0) + 1
                if q.get("_site_ms"): h["site_ok"] = h.get("site_ok", 0) + 1
                h["delays"] = ((h.get("delays") or []) + [d])[-10:]
                h["mean"] = round(statistics.mean(h["delays"]))
                h["sd"] = round(statistics.pstdev(h["delays"])) if len(h["delays"]) > 1 else 0
            try:
                atomic_write_json("node_history.json", NODE_HIST)
                try:
                    _rq_all = load_state_json("run_quality.json", {}, normalize_dict_state)
                except Exception:
                    _rq_all = {}
                _rq_all["big" if BIG else "daily"] = {
                    "verified": len(verified),
                    "tg": sum(1 for _, q in verified if q.get("_tg"))}
                atomic_write_json("run_quality.json", _rq_all)
            except Exception:
                pass
            for d, q in sorted(verified, key=lambda x: -stability_bonus(x[1]))[:5]:
                h = NODE_HIST.get(_hist_key(q), {})
                print(f"  稳定性 {q['name']} 存活{h.get('count',0)}轮 均值{h.get('mean','-')}ms 波动{h.get('sd','-')}ms 稳定分{stability_bonus(q):.0f}")
            for d, q in verified:
                print(f"  真通 {q['name']} {d}ms 质量分{quality_score(d, q)}"
                      + (f" TG✓媒体{q.get('_tg_media_delay_ms') or q.get('_tg_ms') or '-'}ms" if q.get("_tg") else f" TG命中{q.get('_tg_hits', 0)}/3")
                      + f" 常用站{q.get('_site_hits', 0)}/3 带宽{q.get('_bw_kbps', 0)}kbps")
            print(f"真实连通验证通过 {len(verified)} 个, TG合格 {sum(1 for _, q in verified if q.get('_tg'))} 个")
            if verified:
                verified.sort(key=lambda x: (0 if x[1].get("_tg") else 1,
                                             -quality_score(x[0], x[1])))
                for _d, _q in verified:
                    _q["_quality"] = quality_score(_d, _q)
                results = list(verified[:FINALIST_CAP])
                _non_finalists = list(verified[FINALIST_CAP:])
                for _d, _q in _non_finalists:
                    _q["_not_final_tested"] = True
                    _q.setdefault("_success_rate", 0)
                print(f"终测名单: 真通{len(verified)}个中取质量/TG前{len(results)}个三轮终测, "
                      f"其余{len(_non_finalists)}个降为候补")
                try:
                    _v_sorted = sorted(verified, key=lambda x: -quality_score(x[0], x[1]))
                    def _alive_entry(q):
                        e = sanitize_node(q)
                        if q.get("_src"):
                            e["_src"] = q["_src"]
                        return e
                    alive = [_alive_entry(q) for _, q in _v_sorted]  # 按综合质量保活
                    atomic_write_json("last_alive.json", alive[:20])
                    _cur = {}
                    for _, q in verified:
                        _cur[q.get("_src", "?")] = _cur.get(q.get("_src", "?"), 0) + 1
                    stats = {}
                    _cand_by_src = {}
                    for _q in cands:
                        _cand_by_src[_q.get("_src", "?")] = _cand_by_src.get(_q.get("_src", "?"), 0) + 1
                    for s, _ in SOURCES:
                        _rounds, _bad = _normalize_rounds(hist.get(s))
                        stats[s] = {"rounds": (_rounds + [{
                            "verified": _cur.get(s, 0),
                            "candidates": _cand_by_src.get(s, 0)}])[-5:]}
                    atomic_write_json("source_stats.json", stats)
                    print("源真通产出:", _cur)
                except Exception as e:
                    print("存活/统计保存失败:", e)
            else:
                print("警告: 真实连通全没过, 保留延迟结果但大概率打不开网页")
        # v76 最终复测: 全部真通节点3轮, 每轮5次, 轮间隔25秒, 至少2轮通过。
        _final_reserve = []
        _non_finalists = locals().get("_non_finalists", [])
        if results:
            _t_real = time.time()
            _final_samples = {id(q): [] for _, q in results}
            _final_round_pass = {id(q): 0 for _, q in results}
            def _final_round(item):
                d, q = item
                _urls = ("https://www.gstatic.com/generate_204", "https://www.google.com/generate_204", "https://cp.cloudflare.com/generate_204",
                         "https://www.gstatic.com/generate_204", "https://www.google.com/generate_204")
                _samples = []
                for _u in _urls[:FINAL_SAMPLES_PER_ROUND]:
                    _dl = _delay_api(q, _u, 5000)
                    if _dl and _dl >= 5:
                        _samples.append(_dl)
                return item, _samples
            _prev_round_start = None
            for _round_idx in range(FINAL_ROUNDS):
                if _round_idx and _prev_round_start is not None:
                    # v82: 只保证轮间隔下限25秒(从上轮开始算), 测完即进下一轮
                    _wait = FINAL_INTERVAL_SECONDS - (time.time() - _prev_round_start)
                    if _wait > 0:
                        print(f"终测第{_round_idx + 1}轮前等待{_wait:.1f}秒(间隔下限{FINAL_INTERVAL_SECONDS}秒)")
                        time.sleep(_wait)
                _prev_round_start = time.time()
                with concurrent.futures.ThreadPoolExecutor(FINAL_THREADS) as _ex:
                    _round_results = list(_ex.map(_final_round, results))
                _round_ok = 0
                for (_d, _q), _samples in _round_results:
                    _final_samples[id(_q)].extend(_samples)
                    if len(_samples) >= 3:
                        _final_round_pass[id(_q)] += 1
                        _round_ok += 1
                print(f"漏斗: 终测第{_round_idx + 1}轮 {len(results)}个中{_round_ok}个本轮通过"
                      f"(每节点{FINAL_SAMPLES_PER_ROUND}次至少成功3次)")
            _checked, _reserve, _dropped = [], [], 0
            for _d, _q in results:
                _samples = sorted(_final_samples.get(id(_q), []))
                _total = FINAL_ROUNDS * FINAL_SAMPLES_PER_ROUND
                _q["_success_rate"] = len(_samples) / _total if _total else 0
                _q["_final_rounds_passed"] = _final_round_pass.get(id(_q), 0)
                if _samples:
                    _median = int(statistics.median(_samples))
                    _p90 = _samples[min(len(_samples) - 1,
                                         max(0, int(len(_samples) * 0.9 + 0.999999) - 1))]
                else:
                    _median, _p90 = 9999, 9999
                _q["_median_ms"] = _median
                _q["_p90_ms"] = _p90
                _q["_jitter_ms"] = max(0, _p90 - _median)
                _q["_vol"] = (max(_samples) - min(_samples)) if _samples else 9999
                _q["_quality"] = quality_score(_median, _q)
                if _q["_final_rounds_passed"] >= 2:
                    _checked.append((_median, _q))
                elif _q["_final_rounds_passed"] == 1:
                    _reserve.append((_median, _q))
                else:
                    _dropped += 1
            results = sorted(_checked, key=lambda x: -x[1].get("_quality", 0))
            _final_reserve = sorted(_reserve + _non_finalists,
                                    key=lambda x: -x[1].get("_quality", 0))
            print(f"[计时] 最终复测 {time.time()-_t_real:.1f}秒: 通过{len(results)}个"
                  f"(至少2/3轮), 候补{len(_final_reserve)}个(1/3轮), 淘汰{_dropped}个(0/3轮)")
        _t_pick = time.time()
        # v77 入选: 严格上限可补到20; 放宽/候补/非TG只补到12, 且有质量硬底线。
        picked, _picked_ids = [], set()
        _per_region, _per_source, _per_domain = {}, {}, {}
        _pick_skip = {"tg": 0, "floor": 0, "region": 0, "source": 0, "domain": 0, "delay": 0}
        def _hard_floor(p, require_tg, backfill=False, non_tg=False):
            _quality = float(p.get("_quality", 0) or 0)
            _success = float(p.get("_success_rate", 0) or 0)
            if require_tg and not p.get("_tg"):
                return False
            if non_tg:
                return (_quality >= MIN_NON_TG_QUALITY
                        and _success >= MIN_NON_TG_SUCCESS_RATE
                        and int(p.get("_site_hits", 0) or 0) >= 2)
            if backfill:
                if p.get("_not_final_tested"):
                    return _quality >= 65
                return (_quality >= MIN_BACKFILL_QUALITY
                        and _success >= MIN_BACKFILL_SUCCESS_RATE)
            return (_quality >= MIN_PICK_QUALITY
                    and _success >= MIN_PICK_SUCCESS_RATE)
        _exit_deadline = time.time() + 60
        _exit_cache = load_state_json("exit_cache.json", {}, normalize_exit_cache)
        _exit_cache_hits = [0]
        def _check_exit(p):
            if (p.get("_exit_checked") or "_proxy_fetch_retry" not in locals()
                    or time.time() >= _exit_deadline):
                return
            p["_exit_checked"] = True
            _cache_key = f"{root_domain(p.get('server', ''))}:{p.get('port')}"
            _cached = _exit_cache.get(_cache_key)
            if (isinstance(_cached, dict) and _cached.get("cc")
                    and time.time() - _safe_float(_cached.get("ts")) < 7 * 86400):
                p["_cc"] = _cached["cc"]
                p["_exit"] = _cached.get("ip", "")
                _exit_cache_hits[0] += 1
                return
            try:
                _exit = _proxy_fetch_retry(p, "https://api.country.is/", 4096, timeout=5)
                _info = json.loads(_exit["body"].decode("utf-8", "ignore") or "{}")
                _cc = _info.get("country") or _info.get("countryCode") or ""
                if _cc:
                    p["_cc"] = _cc
                    p["_exit"] = _info.get("ip") or _info.get("query") or ""
                    _exit_cache[_cache_key] = {"cc": _cc, "ip": p["_exit"],
                                                "ts": time.time()}
            except Exception:
                pass
        def _try_pick(candidates, caps, require_tg, target=20,
                      backfill=False, non_tg=False, check_exit=False):
            for _d, _p in candidates:
                if len(picked) >= target:
                    break
                if id(_p) in _picked_ids:
                    continue
                if _d >= 9000:
                    _pick_skip["delay"] += 1
                    continue
                if require_tg and not _p.get("_tg"):
                    _pick_skip["tg"] += 1
                    continue
                if not _hard_floor(_p, require_tg, backfill=backfill, non_tg=non_tg):
                    _pick_skip["floor"] += 1
                    continue
                _delay_ms = _p.get("_median_ms") or _d
                if _delay_ms > 2000 and not (
                        float(_p.get("_quality", 0) or 0) >= 75
                        and float(_p.get("_success_rate", 0) or 0) >= 0.9):
                    _pick_skip["floor"] += 1
                    continue
                if _delay_ms > 1500 and not (
                        float(_p.get("_quality", 0) or 0) >= 70
                        and float(_p.get("_success_rate", 0) or 0) >= 0.8):
                    _pick_skip["floor"] += 1
                    continue
                if check_exit:
                    _check_exit(_p)
                _region = parse_region(_p.get("name", ""), _p.get("_cc", ""))[0]
                _source = _p.get("_src", "?")
                _domain = root_domain(_p.get("server", ""))
                if caps:
                    _region_cap, _source_cap, _domain_cap = caps
                    if _region and _per_region.get(_region, 0) >= _region_cap:
                        _pick_skip["region"] += 1
                        continue
                    if _per_source.get(_source, 0) >= _source_cap:
                        _pick_skip["source"] += 1
                        continue
                    if _per_domain.get(_domain, 0) >= _domain_cap:
                        _pick_skip["domain"] += 1
                        continue
                if _region:
                    _per_region[_region] = _per_region.get(_region, 0) + 1
                _per_source[_source] = _per_source.get(_source, 0) + 1
                _per_domain[_domain] = _per_domain.get(_domain, 0) + 1
                _picked_ids.add(id(_p))
                picked.append((_d, _p))
        _exit_pool = []
        _seen_exit = set()
        for _d, _p in results + _final_reserve:
            if id(_p) not in _seen_exit:
                _seen_exit.add(id(_p))
                _exit_pool.append(_p)
            if len(_exit_pool) >= 60:
                break
        if "_reload_with_listeners" in locals():
            _reload_with_listeners(_exit_pool)
        _t_exit = time.time()
        with concurrent.futures.ThreadPoolExecutor(QUALITY_THREADS) as _ex:
            list(_ex.map(_check_exit, _exit_pool))
        print(f"[计时] 出口国家并行查询 {time.time()-_t_exit:.1f}秒, 查{len(_exit_pool)}个"
              f"(缓存命中{_exit_cache_hits[0]}个)")
        try:
            atomic_write_json("exit_cache.json", _exit_cache)
        except Exception:
            pass
        _try_pick(results, (REGION_PICK_CAP, 6, 3), True, target=20)
        if len(picked) < 20:
            _try_pick(_final_reserve, (REGION_PICK_CAP, 6, 3), True,
                      target=20, backfill=True)
        if len(picked) < 12:
            print("地区上限4下入选不足12, 放宽地区上限到6补到12")
            _try_pick(results + _final_reserve, (6, 10, 5), True,
                      target=12, backfill=True)
        if len(picked) < 12:
            _try_pick(results + _final_reserve, (6, 10, 5), False,
                      target=12, non_tg=True)
        print(f"漏斗: 初选{len(picked)}个; 跳过 TG不合格{_pick_skip['tg']}"
              f"/质量底线{_pick_skip['floor']}/地区上限{_pick_skip['region']}"
              f"/同源上限{_pick_skip['source']}/同域名上限{_pick_skip['domain']}"
              f"/延迟异常{_pick_skip['delay']}")
        # 入选节点出口国家已并行查过; 未查的补查后按真实地区复核上限。
        with concurrent.futures.ThreadPoolExecutor(QUALITY_THREADS) as _ex:
            list(_ex.map(_check_exit, [p for _, p in picked]))
        def _enforce_caps_after_exit(caps):
            _kept, _dropped = [], []
            _regions, _sources, _domains = {}, {}, {}
            for _d, _p in picked:
                _region = parse_region(_p.get("name", ""), _p.get("_cc", ""))[0]
                _source = _p.get("_src", "?")
                _domain = root_domain(_p.get("server", ""))
                if ((_region and _regions.get(_region, 0) >= caps[0])
                        or _sources.get(_source, 0) >= caps[1]
                        or _domains.get(_domain, 0) >= caps[2]):
                    _dropped.append((_d, _p))
                    continue
                if _region:
                    _regions[_region] = _regions.get(_region, 0) + 1
                _sources[_source] = _sources.get(_source, 0) + 1
                _domains[_domain] = _domains.get(_domain, 0) + 1
                _kept.append((_d, _p))
            picked[:] = _kept
            _picked_ids.clear()
            _picked_ids.update(id(_p) for _, _p in picked)
            _per_region.clear(); _per_region.update(_regions)
            _per_source.clear(); _per_source.update(_sources)
            _per_domain.clear(); _per_domain.update(_domains)
            return _dropped
        _cap_dropped = _enforce_caps_after_exit((REGION_PICK_CAP, 6, 3))
        if _cap_dropped:
            print(f"出口国家复核后按地区/同源/同域名上限剔除{len(_cap_dropped)}个")
            _target = 20 if len(picked) >= 12 else 12
            _try_pick(results + _final_reserve, (REGION_PICK_CAP, 6, 3), True,
                      target=_target, backfill=len(picked) < 12, check_exit=True)
            if len(picked) < 12:
                print("出口复核后地区上限4下不足12, 放宽地区上限到6补到12")
                _try_pick(results + _final_reserve, (6, 10, 5), True,
                          target=12, backfill=True, check_exit=True)
        # 入选节点TG实际下载并行终检(每节点独立入站端口, 时限180秒)。
        if "_actual_tg_recheck" in locals() and picked:
            _recheck_deadline = time.time() + SELECTED_RECHECK_DEADLINE_SECONDS - 10
            _parallel_nodes = [p for _, p in picked if id(p) in _listener_port]
            _serial_nodes = [p for _, p in picked if id(p) not in _listener_port]
            if _parallel_nodes:
                with concurrent.futures.ThreadPoolExecutor(QUALITY_THREADS) as _ex:
                    list(_ex.map(lambda p: _actual_tg_recheck(p, _recheck_deadline),
                                 _parallel_nodes))
            _unchecked = 0
            for _p in _serial_nodes:
                if time.time() >= _recheck_deadline:
                    _p["_tg"] = False
                    _unchecked += 1
                    continue
                _actual_tg_recheck(_p, _recheck_deadline)
            if _unchecked:
                print(f"入选TG终检时限已到, {_unchecked}个未终检不计TG合格")
            _tg_count = sum(1 for _, _p in picked if _p.get("_tg"))
            if _tg_count < 10:
                _backfill_candidates = []
                for _d, _p in results + _final_reserve:
                    if id(_p) in _picked_ids or not _hard_floor(_p, True, backfill=True):
                        continue
                    _backfill_candidates.append((_d, _p))
                    if len(_backfill_candidates) >= 12:
                        break
                _parallel_candidates = [p for _, p in _backfill_candidates
                                        if id(p) in _listener_port]
                if _parallel_candidates and time.time() < _recheck_deadline:
                    with concurrent.futures.ThreadPoolExecutor(QUALITY_THREADS) as _ex:
                        list(_ex.map(lambda p: _actual_tg_recheck(p, _recheck_deadline),
                                     _parallel_candidates))
                for _d, _p in _backfill_candidates:
                    if _tg_count >= 10 or time.time() >= _recheck_deadline:
                        break
                    if id(_p) not in _listener_port:
                        _check_exit(_p)
                        if not _actual_tg_recheck(_p, _recheck_deadline):
                            continue
                    elif not _p.get("_tg"):
                        continue
                    if len(picked) < 20:
                        _before = len(picked)
                        _try_pick([(_d, _p)], (REGION_PICK_CAP, 10, 5), True,
                                  target=_before + 1, backfill=True, check_exit=True)
                        if len(picked) > _before:
                            _tg_count += 1
                    else:
                        _replace_idx = None
                        _replace_quality = None
                        for _idx, (_pd, _pp) in enumerate(picked):
                            if not _pp.get("_tg"):
                                _pq = float(_pp.get("_quality", 0) or 0)
                                if _replace_quality is None or _pq < _replace_quality:
                                    _replace_idx, _replace_quality = _idx, _pq
                        if _replace_idx is None:
                            break
                        _old = picked[_replace_idx][1]
                        _picked_ids.discard(id(_old))
                        picked[_replace_idx] = (_d, _p)
                        _picked_ids.add(id(_p))
                        _tg_count += 1
            print(f"入选TG实际终检后: 入选{len(picked)}个, TG真合格{_tg_count}个")
        out_proxies, tg_list = [], []
        for i, (d, p) in enumerate(picked, 1):
            _tg = bool(p.get("_tg"))
            _tg_ms = p.get("_tg_media_ms") or p.get("_tg_ms") or 99999
            _cc = p.get("_cc", "")
            _quality = p.get("_quality", quality_score(d, p))
            _clean = sanitize_node(p)
            _clean.pop("skip-cert-verify", None)
            _code, _flag, _region = parse_region(p.get("name", ""), _cc)
            _proto = str(_clean.get("type", "")).upper()
            _clean["name"] = f"{_flag} {_region} {_proto} {d}ms #{i:02d}"
            out_proxies.append(_clean)
            print(_clean["name"], _clean.get("type"), f"质量分{_quality}",
                  f"成功率{p.get('_success_rate', 0):.0%}",
                  f"TG✓媒体{_tg_ms}ms" if _tg else f"TG命中{p.get('_tg_hits', 0)}/3",
                  f"常用站{p.get('_site_hits', 0)}/3", f"带宽{p.get('_bw_kbps', 0)}kbps")
            if _tg:
                tg_list.append((_tg_ms, _clean["name"]))
        tg_names = [n for _, n in sorted(tg_list)]
        all_names = [p["name"] for p in out_proxies]
        auto_names = list(all_names)
        print(f"分组数量: 全部{len(all_names)} 自动最快{len(auto_names)} TG{len(tg_names)}")
        out = {"mixed-port": 7890, "allow-lan": False, "mode": "rule", "log-level": "warning",
               "ipv6": True, "unified-delay": True, "tcp-concurrent": True,
               "proxies": out_proxies,
               "proxy-groups": [
                   {"name": "🚀 节点选择", "type": "select",
                    "proxies": ["⚡ 自动最快", "✈️ TG可用"] + [p["name"] for p in out_proxies]},
                   {"name": "⚡ 自动最快", "type": "url-test", "url": TEST_URL,
                    "interval": 60, "tolerance": 50, "lazy": False,
                    "proxies": auto_names},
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
        _generated_at = time.strftime("%Y-%m-%dT%H:%M:%S%z")
        atomic_write_text("free20.yaml",
                          f"# freepool v{VERSION} generated_at={_generated_at}\n"
                          + yaml.safe_dump(out, allow_unicode=True, sort_keys=False))
        try:  # v60 沉淀小池: 本轮真实延迟<1000的好节点存下轮优先复用
            _sp_out = [{"proxy": p, "delay": d, "ts": time.time(),
                        "source": picked[i][1].get("_src", "small_pool")}
                       for i, ((d, _), p) in enumerate(zip(picked, out_proxies)) if d < 1000]
            atomic_write_json("small_pool.json", _sp_out[:60])
            print(f"小池沉淀已存 {len(_sp_out[:60])} 个好节点, 下轮优先复用")
        except Exception:
            pass
        _acceptance = {
            "picked_ge_12": len(picked) >= 12,
            "tg_ge_10": len(tg_names) >= 10,
            "tg_media_verified": bool(tg_names) and all(
                p.get("_tg_media_ok") for _, p in picked if p.get("_tg")),
            "only_auto_and_tg_groups": [g["name"] for g in out["proxy-groups"]] == [
                "🚀 节点选择", "⚡ 自动最快", "✈️ TG可用"],
            "no_residential_warning": True,
            "half_hour_survival": "pending",
        }
        _acceptance["measurable_pass"] = all(
            _acceptance[k] for k in ("picked_ge_12", "tg_ge_10",
                                     "tg_media_verified",
                                     "only_auto_and_tg_groups",
                                     "no_residential_warning"))
        atomic_write_json("report.json", {
            "version": VERSION,
            "generated_at": _generated_at,
            "acceptance": _acceptance,
            "nodes": [
                {"name": out_proxies[i]["name"], "delay": d,
                 "quality": p.get("_quality"),
                 "success_rate": p.get("_success_rate"),
                 "tg": bool(p.get("_tg")), "tg_hits": p.get("_tg_hits", 0),
                 "tg_media_ok": bool(p.get("_tg_media_ok")),
                 "site_hits": p.get("_site_hits", 0),
                 "bw_kbps": p.get("_bw_kbps", 0)}
                for i, (d, p) in enumerate(picked)],
        }, indent=1)
        print(f"验收判定: 入选{len(picked)}/12 TG{len(tg_names)}/10 "
              f"可测项{'通过' if _acceptance['measurable_pass'] else '未通过'} "
              "半小时存活待实跑后确认")
        print(f"[计时] 去重分组写yaml {time.time()-_t_pick:.1f}秒")
        print("健康检查: 自动最快60秒容差50/TG120秒容差100")
        _stage(100, "阶段5/5 完成 🎉")
        print(f"已生成 free20.yaml [计时] 总耗时{time.time()-_t_start:.1f}秒")
        # v37 质量趋势小报
        _best = min((d for d, _ in picked), default=0)
        _tg_n = len(tg_list)  # 只数TG真合格, 不用兜底凑数
        _rh = load_state_json("run_history.json", [], normalize_run_history)
        _rh.append({"ts": time.strftime("%m-%d %H:%M"), "verified": len(picked),
                    "tg": _tg_n, "best": _best, "total": round(time.time()-_t_start, 1)})
        _rh = _rh[-20:]
        try:
            atomic_write_json("run_history.json", _rh)
        except Exception:
            pass
        if BIG:
            print(f"大池子配额: 入选{len(picked)}(目标>=20) TG组{len(tg_names)}(目标>=10) 最好{_best}ms(目标<500)")
        print("质量趋势(近5轮 时间/池子/TG/最好/总耗时):")
        for _r in _rh[-5:]:
            print(f"  {_r['ts']} 池子{_r['verified']} TG{_r.get('tg', '-')} 最好{_r['best']}ms {_r['total']}秒")
        # v77 订阅回滚: yaml有效且入选>=12且TG真合格>=10才覆盖Gist。
        _cur_v = len(picked)
        _prev_v = _prev_quality.get("verified", 0)
        _valid = True
        try:
            _chk = yaml.safe_load(open("free20.yaml", encoding="utf-8"))
            assert _chk["proxies"] and all(g.get("proxies") for g in _chk["proxy-groups"]) and _chk["rules"]
            print("yaml校验通过: 节点/分组非空/规则合法")
        except Exception as _e:
            _valid = False
            print(f"⚠️ yaml校验不过({_e}), 永不覆盖Gist")
        _prev_tg = _prev_quality.get("tg", 0)
        _cur_tg = len(tg_list)
        _rollback = not (_valid and _cur_v >= 12 and _cur_tg >= 10)
        _streak = (_prev_quality.get("rollback_streak", 0) + 1) if _rollback else 0
        try:
            _rq2 = load_state_json("run_quality.json", {}, normalize_dict_state)
            _k = "big" if BIG else "daily"
            if isinstance(_rq2.get(_k), dict):
                _rq2[_k]["rollback_streak"] = _streak
            else:
                _rq2["rollback_streak"] = _streak
            atomic_write_json("run_quality.json", _rq2)
        except Exception:
            pass
        print(f"[计时] 回滚判定完成, 连续回滚{_streak}轮, 总耗时{time.time()-_t_start:.1f}秒")
        if _rollback:
            print(f"⚠️ 本轮不覆盖Gist, 保留上轮订阅(入选{_cur_v}, TG真合格{_cur_tg}, yaml有效={_valid})")
            print("判定标准: 仅yaml有效且入选>=12且TG真合格>=10时覆盖; yaml无效永不上传。本地 free20.yaml 是本轮新版可手动看。")
        else:
            _t_sync = time.time()
            if not upload_gist():
                print('主Gist失败, 切备用Gist...')
                upload_gist('gist_backup')
            print(f"[计时] Gist同步 {time.time()-_t_sync:.1f}秒, 总耗时{time.time()-_t_start:.1f}秒")
        # v37 跑完通知(Termux:API, 没装跳过)
        try:
            subprocess.run(["termux-notification", "--title", "免费节点跑完",
                            "--content", f"最好{_best}ms TG{_tg_n}个 池子{len(picked)}个"],
                           timeout=5, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        except Exception:
            pass
        pass
    finally:
        proc.terminate()

def main():
    _setup_run_logging()
    try:
        if not _acquire_run_lock():
            return 0
        try:
            _main_impl()
        finally:
            _release_run_lock()
        return 0
    except KeyboardInterrupt:
        print("\n已中断: 本轮未同步Gist, 上轮订阅保持不变; 已筛结果在 last_alive/node_history 里, 下轮日常继承。",
              flush=True)
        return 130
    except Exception:
        traceback.print_exc()
        print("本轮异常结束, 详细 traceback 已写入日志; 未覆盖订阅。", flush=True)
        return 1
    finally:
        _close_run_logging()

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
    sys.exit(main())
