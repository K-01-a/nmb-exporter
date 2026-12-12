#!/usr/bin/env python3
"""
X岛内容缓存工具
- 多线程下载 + 全局 429 退避
- 数据按页存储: data/{tid}.json = {"0":[op], "1":[...], "2":[...], ...}
- data/{tid}.meta.json 保存已抓取页号
- data/index.json 保存所有已缓存串的索引（用于 WebUI 浏览）
"""
from __future__ import annotations

import argparse
import json
import os
import sys
import time
import threading
from collections import deque
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime
from functools import wraps
from pathlib import Path
from typing import Any, Callable, Dict, List, Optional, Set

import requests
from filelock import Timeout
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

from cache_io import cache_lock, write_json
from page_cache import PageIndex, index_path, write_pages
from export import EXPORTERS, export_data
from images import IMAGE_DIR, download_images_for_posts

try:
    from dotenv import load_dotenv
    load_dotenv()
except ImportError:
    pass

# ============================== 常量 ==============================
API_BASE = "https://api.nmb.best/api"
PAGE_SIZE = 19
TEMP_DIR_BASE = ".temp"
DATA_DIR = "data"
CONFIG_FILE = "config.json"
INDEX_FILE = "index.json"
IGNORED_POST_IDS = {"9999999"}

RL_BASE_DELAY = 5.0
RL_MAX_DELAY = 60.0
RL_FACTOR = 2.0


# ============================== 限流器 ==============================
class RateLimiter:
    def __init__(self, on_pause: Optional[Callable[[float, float], None]] = None):
        self.lock = threading.Lock()
        self.cv = threading.Condition(self.lock)
        self.pause_until = 0.0
        self.consecutive = 0
        self.on_pause = on_pause

    def wait(self):
        with self.cv:
            while True:
                now = time.time()
                if now >= self.pause_until:
                    return
                self.cv.wait(timeout=min(self.pause_until - now, 1.0))

    def report_429(self) -> float:
        with self.cv:
            self.consecutive += 1
            wait_s = min(RL_BASE_DELAY * (RL_FACTOR ** (self.consecutive - 1)),
                         RL_MAX_DELAY)
            new_until = time.time() + wait_s
            if new_until > self.pause_until:
                self.pause_until = new_until
            until = self.pause_until
        if self.on_pause:
            try: self.on_pause(wait_s, until)
            except Exception: pass
        return wait_s

    def report_success(self):
        with self.cv:
            if self.consecutive > 0:
                self.consecutive = 0
                self.cv.notify_all()


# ============================== 工具 ==============================
MAX_SELECTED_PAGES = 20000


def parse_pages_arg(page_strs: List[str]) -> Optional[List[int]]:
    """先校验，再展开有限区间。抓取和导出遵守相同规则。"""
    if not page_strs:
        return None
    pages: Set[int] = set()
    for part in page_strs:
        for raw in part.split(","):
            sub = raw.strip()
            a, sep, b = sub.partition("-")
            if not a.isdecimal() or (sep and not b.isdecimal()):
                raise ValueError(f"无效页码范围 {sub!r}，请使用 1-3,5 这样的格式")
            start, end = int(a), int(b or a)
            if start > end or end > MAX_SELECTED_PAGES:
                raise ValueError(f"页码必须按升序填写，最大支持 {MAX_SELECTED_PAGES} 页")
            pages.update(range(start, end + 1))
    return sorted(pages)


def compress_pages(pages: List[int]) -> str:
    """[1,2,3,5,7,8,9] -> '1-3, 5, 7-9'"""
    if not pages: return ""
    pages = sorted(set(pages))
    out = []
    s = e = pages[0]
    for p in pages[1:]:
        if p == e + 1:
            e = p
        else:
            out.append(str(s) if s == e else f"{s}-{e}")
            s = e = p
    out.append(str(s) if s == e else f"{s}-{e}")
    return ", ".join(out)


def load_config() -> Dict[str, Any]:
    p = Path(CONFIG_FILE)
    if not p.exists(): return {}
    try:
        d = json.loads(p.read_text(encoding="utf-8"))
        return d if isinstance(d, dict) else {}
    except Exception:
        return {}


def get_userhash(args) -> str:
    if getattr(args, "user_hash", None): return args.user_hash
    if os.getenv("NM_USER_HASH"): return os.getenv("NM_USER_HASH")
    cookie = load_config().get("cookie")
    if cookie: return cookie
    return os.getenv("USER_HASH", "")


def build_session() -> requests.Session:
    session = requests.Session()
    retries = Retry(
        total=2, backoff_factor=1,
        status_forcelist=[500, 502, 503, 504],
        allowed_methods=["GET"],
    )
    adapter = HTTPAdapter(max_retries=retries)
    session.mount("https://", adapter); session.mount("http://", adapter)
    session.headers.update({"User-Agent": "Mozilla/5.0 (compatible; NmbCacheScript/3.1)"})
    return session


def get_temp_dir(thread_id: int, only_po: bool) -> Path:
    return Path(TEMP_DIR_BASE) / f"{thread_id}{'_po' if only_po else ''}"


def get_temp_path(thread_id: int, page: int, only_po: bool) -> Path:
    return get_temp_dir(thread_id, only_po) / f"page{page}.json"


def get_data_path(thread_id: int, only_po: bool) -> Path:
    return Path(DATA_DIR) / f"{thread_id}{'_po' if only_po else ''}.json"


def get_meta_path(thread_id: int, only_po: bool) -> Path:
    return Path(DATA_DIR) / f"{thread_id}{'_po' if only_po else ''}.meta.json"


def get_index_path() -> Path:
    return Path(DATA_DIR) / INDEX_FILE


def load_meta(thread_id: int, only_po: bool) -> Dict[str, Any]:
    p = get_meta_path(thread_id, only_po)
    if not p.exists(): return {}
    try:
        d = json.loads(p.read_text(encoding="utf-8"))
        return d if isinstance(d, dict) else {}
    except Exception:
        return {}


def save_meta(thread_id: int, only_po: bool, meta: Dict[str, Any]):
    write_json(get_meta_path(thread_id, only_po), meta)


def _truthy(v) -> bool:
    if isinstance(v, bool): return v
    if isinstance(v, (int, float)): return v != 0
    if isinstance(v, str): return v.strip() not in ("", "0", "false", "False")
    return bool(v)


# === 修改 parse_post：保留 img / ext ===
def parse_post(raw: Dict[str, Any], *, is_po: bool = False, is_sage: bool = False) -> Dict[str, Any]:
    return {
        "id": str(raw.get("id", "")),
        "cookie": raw.get("user_hash", ""),
        "timestamp": raw.get("now", ""),
        "title": raw.get("title", ""),
        "name": raw.get("name", ""),
        "content": raw.get("content", ""),
        "img": raw.get("img", "") or "",
        "ext": raw.get("ext", "") or "",
        "is_po": is_po,
        "is_admin": _truthy(raw.get("admin", 0)),
        "is_sage": is_sage,
    }


# ============================== 索引 (data/index.json) ==============================
def load_index_data() -> Dict[str, Any]:
    p = get_index_path()
    if not p.exists():
        return {"threads": {}}
    d = json.loads(p.read_text(encoding="utf-8"))
    if not isinstance(d, dict) or not isinstance(d.get("threads"), (dict, list)):
        raise ValueError(f"索引损坏，已保留原文件 {p}")
    th = d.get("threads")
    if isinstance(th, list):
        if any(not isinstance(t, dict) or not isinstance(t.get("key"), str) for t in th):
            raise ValueError(f"索引损坏，已保留原文件 {p}")
        d["threads"] = {t["key"]: t for t in th}
    return d


def save_index_data(idx: Dict[str, Any]):
    write_json(get_index_path(), idx)


def update_thread_index(thread_id: int, only_po: bool,
                        paged: Dict[str, List[Dict[str, Any]]],
                        saved_pages: List[int],
                        total_pages_known: int):
    with cache_lock(Path(DATA_DIR), "index"):
        idx = load_index_data()
        threads = idx.get("threads", {})
        key = f"{thread_id}{'_po' if only_po else ''}"
        op_post: Optional[Dict[str, Any]] = None
        if "0" in paged and paged["0"]:
            op_post = paged["0"][0]
        elif key in threads:
            op_post = threads[key].get("op")

        threads[key] = {
            "key": key,
            "thread_id": thread_id,
            "only_po": only_po,
            "op": op_post,
            "saved_pages": list(saved_pages),
            "total_pages_known": total_pages_known,
            "updated_at": datetime.now().isoformat(timespec="seconds"),
        }
        idx["threads"] = threads
        save_index_data(idx)


# ============================== 网络 ==============================
def _request_json(session, url, params, limiter, max_attempts=8):
    for attempt in range(max_attempts):
        limiter.wait()
        try:
            resp = session.get(url, params=params, timeout=30)
        except requests.RequestException:
            if attempt == max_attempts - 1: raise
            time.sleep(min(2 ** attempt, 10)); continue

        if resp.status_code == 429:
            limiter.report_429(); continue
        try:
            resp.raise_for_status()
            data = resp.json()
        except Exception:
            if attempt == max_attempts - 1: raise
            time.sleep(min(2 ** attempt, 10)); continue

        limiter.report_success()
        return data
    return None


def fetch_page(session, thread_id, page, api_prefix, userhash, limiter):
    url = f"{API_BASE}/{api_prefix}/id/{thread_id}/page/{page}"
    params = {"userhash": userhash} if userhash else {}
    try:
        data = _request_json(session, url, params, limiter)
    except (requests.RequestException, ValueError):
        return None
    if not isinstance(data, dict) or data.get("error"):
        return None
    if "id" in data and str(data["id"]) != str(thread_id):
        return None

    if page == 0:
        if str(data.get("id", "")) != str(thread_id) or not isinstance(data.get("content"), str):
            return None
        is_sage = _truthy(data.get("Sage", 0))
        op = parse_post(data, is_po=True, is_sage=is_sage)
        return {"page": 0, "op": op}

    raw_replies = data.get("Replies")
    if not isinstance(raw_replies, list):
        return None
    replies = []
    for r in raw_replies:
        if not isinstance(r, dict):
            return None
        if r.get("user_hash") == "Tips": continue
        if not str(r.get("id", "")).isdecimal() or not isinstance(r.get("content"), str):
            return None
        if str(r.get("id", "")) in IGNORED_POST_IDS: continue
        replies.append(parse_post(r))
    return {"page": page, "replies": replies}


def get_total_pages(session, thread_id, api_prefix, userhash, limiter) -> int:
    url = f"{API_BASE}/{api_prefix}/id/{thread_id}/page/0"
    params = {"userhash": userhash} if userhash else {}
    try:
        data = _request_json(session, url, params, limiter)
    except (requests.RequestException, ValueError):
        raise ValueError("获取总页数失败，未更新缓存") from None
    if (not isinstance(data, dict) or data.get("error")
            or not str(data.get("ReplyCount", "")).isdecimal()
            or ("id" in data and str(data["id"]) != str(thread_id))):
        raise ValueError("总页数响应无效，未更新缓存")
    count = int(data["ReplyCount"])
    return (count + PAGE_SIZE - 1) // PAGE_SIZE


# ============================== 数据合并 / 展平 ==============================
def _sort_page_posts(posts: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
    def k(p):
        try: pid = int(str(p.get("id", "0")))
        except Exception: pid = 0
        return (pid, str(p.get("timestamp", "")))
    return sorted(posts, key=k)


def _migrate_legacy_list(posts: List[Dict[str, Any]]) -> Dict[str, List[Dict[str, Any]]]:
    """旧版扁平列表 -> 新结构（OP 在 page 0，其余统一放 page 1，后续重抓覆盖）。"""
    paged: Dict[str, List[Dict[str, Any]]] = {}
    for p in posts:
        pid = str(p.get("id", ""))
        if not pid or pid in IGNORED_POST_IDS:
            continue
        if p.get("is_po") and "0" not in paged:
            paged["0"] = [p]
        else:
            paged.setdefault("1", []).append(p)
    if "1" in paged:
        paged["1"] = _sort_page_posts(paged["1"])
    return paged


def read_cache(data_path: Path) -> Dict[str, List[Dict[str, Any]]]:
    if not data_path.exists():
        return {}
    try:
        d = json.loads(data_path.read_text(encoding="utf-8"))
    except ValueError as exc:
        raise ValueError(f"缓存损坏，已保留原文件 {data_path}") from exc
    if isinstance(d, list) and all(isinstance(post, dict) and post.get('id') for post in d):
        return _migrate_legacy_list(d)
    if isinstance(d, dict) and all(
        key.isdecimal() and isinstance(posts, list)
        and all(isinstance(post, dict) and post.get("id") for post in posts)
        for key, posts in d.items()
    ):
        return d
    raise ValueError(f"缓存格式无效，已保留原文件 {data_path}")


def _clean_page(posts: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
    by_id = {str(p["id"]): p for p in posts if p.get("id") and str(p["id"]) not in IGNORED_POST_IDS}
    return _sort_page_posts(list(by_id.values()))


def merge_and_save_data(data_path: Path,
                        new_paged: Dict[int, List[Dict[str, Any]]],
                        existing: Optional[Dict[str, List[Dict[str, Any]]]] = None
                        ) -> Dict[str, List[Dict[str, Any]]]:
    """调用者持有串锁。只合并已验证的成功页。"""
    if existing is None:
        existing = read_cache(data_path)
    changed = False
    for page, posts in new_paged.items():
        cleaned = _clean_page(posts)
        if existing.get(str(page)) != cleaned:
            existing[str(page)] = cleaned
            changed = True
    if changed:
        write_pages(data_path, existing)
    return existing


def _ordered_pages(pages, fetch, workers):
    """保留并发抓取和按页输出，慢页最多积压两批结果。"""
    pending = deque()
    workers = max(1, workers)
    with ThreadPoolExecutor(max_workers=workers) as pool:
        for page in pages:
            pending.append((page, pool.submit(fetch, page)))
            if len(pending) >= 2 * workers:
                yield pending.popleft()
        yield from pending


def _indexed_posts(index: PageIndex):
    with index.path.open("rb") as source:
        for number in sorted(index.offsets):
            yield from index.read(source, [number])[number]


def flatten_paged(paged: Dict[str, List[Dict[str, Any]]],
                  pages: Optional[List[int]] = None) -> List[Dict[str, Any]]:
    """按页号升序展平。pages 指定时只取这些页（自动并入 page 0）。"""
    available = []
    for k in paged.keys():
        try: available.append(int(k))
        except (TypeError, ValueError): pass
    available = sorted(available)

    if pages is None:
        keys = available
    else:
        wanted = set(pages) | {0}
        keys = sorted(set(available) & wanted)

    out: List[Dict[str, Any]] = []
    for k in keys:
        out.extend(paged.get(str(k), []))
    return out


# ============================== 串内 op_cookie / 单页解析 ==============================
def _valid_page(data, thread_id: int, page: int) -> bool:
    if not isinstance(data, dict) or data.get("page") != page:
        return False
    if page == 0:
        op = data.get("op")
        return (isinstance(op, dict) and str(op.get("id", "")) == str(thread_id)
                and isinstance(op.get("content"), str))
    replies = data.get("replies")
    return isinstance(replies, list) and all(
        isinstance(r, dict) and str(r.get("id", "")).isdecimal()
        and isinstance(r.get("content"), str) for r in replies
    )


def _serialize_download(fn):
    @wraps(fn)
    def locked(thread_id, **kwargs):
        # 两种模式共用图片目录，Web 删除也使用同一个串锁。
        if not isinstance(thread_id, int) or thread_id <= 0:
            raise ValueError("请填写有效的正整数串号")
        try:
            with cache_lock(Path(DATA_DIR), str(thread_id)):
                return fn(thread_id, **kwargs)
        except Timeout:
            raise ValueError("缓存正在更新，请稍后重试") from None
    return locked


def _posts_of_page(page_data, op_cookie):
    out: List[Dict[str, Any]] = []
    if "op" in page_data:
        out.append(page_data["op"])
    for r in page_data.get("replies", []):
        if str(r.get("id", "")) in IGNORED_POST_IDS: continue
        if op_cookie and r.get("cookie") == op_cookie:
            r["is_po"] = True
        out.append(r)
    return out


# ============================== 核心：统一下载入口 ==============================
PREVIEW_PAGE_LIMIT = 5  # 预览最多渲染前 5 个非 0 页（page 0 总是渲染）


@_serialize_download
def download_thread(
    thread_id: int,
    *,
    only_po: bool = False,
    pages_arg: Optional[str] = None,
    threads: int = 5,
    resume: bool = True,
    userhash: str = "",
    on_event: Optional[Callable[[Dict[str, Any]], None]] = None,
    render_page_fn: Optional[Callable[[List[Dict[str, Any]]], str]] = None,
    save_images: bool = False,
    image_quality: str = "thumb",
    collect: bool = True,
) -> Dict[str, Any]:
    """统一下载入口。on_event 回调按页码顺序产出 page_done。"""
    def emit(ev):
        if on_event:
            try: on_event(ev)
            except Exception: pass

    api_prefix = "po" if only_po else "thread"
    session = build_session()
    limiter = RateLimiter(on_pause=lambda w, u: emit({"event": "rate_limit",
                                                       "wait": w, "until": u}))

    try:
        # 1. 总页数
        explicit_pages = parse_pages_arg([pages_arg]) if pages_arg else None
        data_path = get_data_path(thread_id, only_po)
        index = None
        if data_path.is_file():
            with data_path.open("rb") as source:
                index = PageIndex.load(data_path, source)
                if index is not None:
                    existing = {"0": index.read(source, [0]).get(0, [])}
                    counts = {k: info[2] for k, info in index.offsets.items()}
        if index is None:
            existing = read_cache(data_path)
            counts = {int(k): len(v) for k, v in existing.items()}
        meta = load_meta(thread_id, only_po)
        emit({"event": "stage", "stage": "fetch_total"})
        total = get_total_pages(session, thread_id, api_prefix, userhash, limiter)
        if explicit_pages is None and not 0 <= total <= MAX_SELECTED_PAGES:
            raise ValueError(f"总页数异常或超过 {MAX_SELECTED_PAGES} 页，请指定页码范围")
        if explicit_pages and max(explicit_pages) > total:
            raise ValueError(f"页码超出范围，该串共 {total} 个回复页")
        emit({"event": "total_pages", "total": total})

        # 2. 计划
        if explicit_pages is not None:
            target = sorted(set(explicit_pages) | {0})
            force_refresh: Set[int] = set(target)
        else:
            all_pages = [0] + list(range(1, total + 1))
            saved = {k for k, count in counts.items() if count}
            recorded = meta.get("saved_pages")
            saved.intersection_update(p for p in (recorded if isinstance(recorded, list) else []) if isinstance(p, int))
            if resume and saved:
                last_saved = max((p for p in saved if p <= total), default=0)
                skip = saved - {last_saved}
                target = [p for p in all_pages if p not in skip]
                force_refresh = {last_saved} if last_saved in target else set()
            else:
                target = all_pages
                force_refresh = set()

        target = sorted(set(target))
        emit({"event": "plan", "pages": target,
              "force_refresh": sorted(force_refresh)})

        # 3. 计算预览限定页（前 5 个非 0 页 + page 0）
        preview_pages: Set[int] = {0}
        for p in target:
            if p == 0: continue
            if len(preview_pages) > PREVIEW_PAGE_LIMIT: break
            preview_pages.add(p)
        emit({"event": "preview_pages", "pages": sorted(preview_pages)})

        # 4. 并发下载
        successful: Set[int] = set()
        all_new_paged: Dict[int, List[Dict[str, Any]]] = {}
        op_cookie = (existing.get("0") or [{}])[0].get("cookie")
        failed: Set[int] = set()

        def fetch_with_cache(p: int):
            tp = get_temp_path(thread_id, p, only_po)
            if resume and (p not in force_refresh) and tp.exists() and tp.stat().st_size > 0:
                try:
                    cached = json.loads(tp.read_text(encoding="utf-8"))
                    if _valid_page(cached, thread_id, p) and (p == 0 or cached["replies"]):
                        return p, cached
                except Exception:
                    pass
            data = fetch_page(session, thread_id, p, api_prefix, userhash, limiter)
            if not _valid_page(data, thread_id, p):
                return p, None
            if p and not data["replies"]:
                return p, None
            write_json(tp, data)
            return p, data

        for number, future in _ordered_pages(target, fetch_with_cache, threads):
            try:
                _, data = future.result()
            except Exception:
                data = None
            if data is None:
                failed.add(number)
                emit({"event": "page_failed", "page": number})
                continue
            successful.add(number)
            if number == 0:
                op_cookie = data["op"].get("cookie")
                data["op"]["is_po"] = True
            posts = _posts_of_page(data, op_cookie)
            all_new_paged[number] = posts
            ev: Dict[str, Any] = {"event": "page_done", "page": number, "count": len(posts)}
            if render_page_fn is not None and number in preview_pages:
                try:
                    ev["html"] = render_page_fn(posts)
                except Exception as exc:
                    ev["html"] = f"<div class='post'><div class='content'>渲染失败: {exc}</div></div>"
            emit(ev)

        # 5. 合并落盘（按页）
        if index is None:
            merged_paged = merge_and_save_data(data_path, all_new_paged, existing)
            counts = {int(k): len(v) for k, v in merged_paged.items()}
            merged = flatten_paged(merged_paged) if collect or save_images else []
        else:
            updates = {p: _clean_page(posts) for p, posts in all_new_paged.items()}
            index = index.replace(updates)
            counts = {k: info[2] for k, info in index.offsets.items()}
            merged_paged = {"0": updates.get(0, existing["0"])}
            # Python 库调用仍可拿到完整 merged，Web 和只更新缓存的 CLI 不需要展开整串。
            merged = list(_indexed_posts(index)) if collect else []

        # 6. meta + index
        new_saved = sorted(k for k, count in counts.items() if count)
        previous_total = meta.get("total_pages_known")
        total_known = max(previous_total if isinstance(previous_total, int) else 0, total)
        meta.update({
            "thread_id": thread_id,
            "only_po": only_po,
            "saved_pages": new_saved,
            "total_pages_known": total_known,
            "updated_at": datetime.now().isoformat(timespec="seconds"),
        })
        if successful:
            save_meta(thread_id, only_po, meta)
            update_thread_index(thread_id, only_po, merged_paged, new_saved, total_known)

        # 7. 图片预下载
        images_failed = False
        if successful and save_images and image_quality in ("thumb", "image"):
            try:
                emit({"event": "stage", "stage": "fetch_images",
                      "quality": image_quality})
                image_base_dir = str(Path(IMAGE_DIR) / str(thread_id))
                res = download_images_for_posts(
                    _indexed_posts(index) if index is not None and not collect else merged,
                    image_quality, base_dir=image_base_dir,
                    session=session, limiter=limiter, threads=threads,
                    on_progress=lambda d: emit({"event": "image_progress", **d}),
                )
                images_failed = bool(res.get("fail"))
                emit({"event": "images_done", **res})
            except Exception:
                images_failed = True
                emit({"event": "image_error", "error": "图片下载异常，请稍后重试"})

        status = "success" if not failed and not images_failed else ("partial" if successful else "failed")
        emit({
            "event": "all_done", "status": status,
            "count": sum(counts.values()),
            "successful_pages": sorted(successful),
            "failed_pages": sorted(failed),
            "saved_pages": new_saved,
            "total_pages_known": total_known,
        })
        return {
            "status": status,
            "successful_pages": sorted(successful),
            "failed_pages": sorted(failed),
            "merged": merged if collect else [],
        }
    except Exception as e:
        emit({"event": "error", "error": str(e)})
        raise
    finally:
        session.close()


# ============================== CLI ==============================
def _cli_event_handler(ev: Dict[str, Any]):
    e = ev.get("event")
    if e == "stage" and ev.get("stage") == "fetch_total":
        print("正在获取总页数...")
    elif e == "stage" and ev.get("stage") == "fetch_images":
        print(f"[图片] 开始下载图片（quality={ev.get('quality')}）")
    elif e == "image_progress":
        print(f"\r[图片] {ev['done']}/{ev['total']} (ok={ev['ok']}, fail={ev['fail']})", end="")
    elif e == "images_done":
        print(f"\n[图片] 完成：ok={ev['ok']}, fail={ev['fail']}, total={ev['total']}")
    elif e == "total_pages":
        print(f"总回复页数: {ev['total']}")
    elif e == "plan":
        print(f"计划下载页面: {ev['pages']}"
              + (f"（强制重抓: {ev['force_refresh']}）" if ev.get('force_refresh') else ""))
    elif e == "rate_limit":
        print(f"[限流] 命中 429，全部线程暂停 {ev['wait']:.1f}s")
    elif e == "page_done":
        print(f"[完成] 第 {ev['page']:>3} 页（{ev['count']} 条）")
    elif e == "page_failed":
        print(f"[失败] 第 {ev['page']:>3} 页")
    elif e == "all_done":
        label = {"success": "全部完成", "partial": "部分完成", "failed": "下载失败"}[ev["status"]]
        print(f"{label}：合计 {ev['count']} 条；"
              f"成功页: {ev['successful_pages']}；失败页: {ev['failed_pages']}")
    elif e == "image_error":
        print(f"[图片] {ev['error']}")


def main():
    parser = argparse.ArgumentParser(description="X岛串缓存与导出工具")
    parser.add_argument("thread_id", type=int)
    parser.add_argument("--only-po", action="store_true")
    parser.add_argument("--user-hash", type=str, default=None)
    parser.add_argument("--pages", type=str, action="append")
    parser.add_argument("--threads", type=int, default=5)
    parser.add_argument("--resume", action="store_true")
    parser.add_argument("-o", "--output", type=str, default=None)
    parser.add_argument("--format", choices=list(EXPORTERS.keys()), default="json")
    parser.add_argument("--export-pages", type=str, default=None,
                        help="导出时只包含这些页（自动包含 page 0）")
    parser.add_argument("--no-header", dest="show_header", action="store_false")
    parser.add_argument("--no-meta", dest="show_meta", action="store_false")
    parser.add_argument("--no-divider", dest="show_divider", action="store_false")
    parser.add_argument("--width", type=int, default=1080)
    parser.set_defaults(show_header=True, show_meta=True, show_divider=True)
    parser.add_argument("--save-images", action="store_true", help="同时保存图片")
    parser.add_argument("--image-quality", choices=["thumb", "image"], default="thumb")

    args = parser.parse_args()

    userhash = get_userhash(args)
    if not userhash:
        print("错误：未提供 userhash"); sys.exit(1)

    pages_arg = ",".join(args.pages) if args.pages else None
    data_path = get_data_path(args.thread_id, args.only_po)
    if args.output and Path(args.output).resolve() in (data_path.resolve(), index_path(data_path).resolve()):
        parser.error("输出路径不能覆盖输入缓存，请使用 -o 指定新文件")
    try:
        wanted = parse_pages_arg([args.export_pages]) if args.export_pages else None
        collect = wanted is None and (args.format != "json" or bool(args.output))
        result = download_thread(
            args.thread_id, only_po=args.only_po, pages_arg=pages_arg,
            threads=args.threads, resume=args.resume, userhash=userhash,
            on_event=_cli_event_handler, collect=collect,
            save_images=args.save_images,
            image_quality=args.image_quality,
        )
    except (ValueError, OSError) as exc:
        parser.exit(1, f"错误：{exc}\n")

    if result["status"] != "success":
        sys.exit(1)

    if wanted is not None:
        wanted_set = set(wanted) | {0}
        with data_path.open("rb") as source:
            index = PageIndex.load(data_path, source)
            if index is None:
                paged = read_cache(data_path)
            else:
                paged = {str(k): v for k, v in index.read(source, sorted(wanted_set)).items()}
        available = set(int(k) for k in paged.keys()) if paged else set()
        missing = sorted(wanted_set - available)
        if missing:
            print(f"错误：以下页未保存，无法导出: {missing}"); sys.exit(2)
        merged = flatten_paged(paged, sorted(wanted_set))
    elif collect:
        merged = result["merged"]
    else:
        return

    if not merged:
        print("没有可导出内容。"); return

    if args.format == "json":
        if args.output:
            export_data(merged, "json", args.output)
    else:
        out = args.output or f"{args.thread_id}{'_po' if args.only_po else ''}.{args.format}"
        image_opts = None
        if args.save_images:
            image_opts = {
                "quality": args.image_quality,
                "mode": "embed",
                "fetch": True,
                "base_dir": str(Path(IMAGE_DIR) / str(args.thread_id)),
            }

        export_data(merged, args.format, out,
                    show_header=args.show_header, show_meta=args.show_meta,
                    show_divider=args.show_divider, width=args.width,
                    image_opts=image_opts)


if __name__ == "__main__":
    main()
