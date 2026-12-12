"""长串 JSON 的可丢弃页码索引。正文仍是标准的单个分页 JSON。"""
from __future__ import annotations

import hashlib
import json
import mmap
import os
import re
from pathlib import Path
from typing import BinaryIO, Iterable

from cache_io import atomic_file, write_json

# 兼容原来 indent=2 和新版每页一行的布局。非标准排版交给原 JSON 解析器。
_PAGE = re.compile(rb'(?m)^  "([0-9]+)": (?=\[)')
MIN_BYTES = 1024 * 1024


def index_path(path: Path) -> Path:
    return path.with_suffix(".offsets")


def _stamp(source: BinaryIO) -> list[int]:
    st = os.fstat(source.fileno())
    return [st.st_dev, st.st_ino, st.st_size, st.st_mtime_ns, st.st_ctime_ns]


def _validate(posts: object) -> list[dict]:
    if not isinstance(posts, list) or not all(isinstance(p, dict) and p.get("id") for p in posts):
        raise ValueError("缓存页格式错误")
    return posts


def _write(dest: BinaryIO, payload: bytes) -> None:
    # FileIO 不保证一次写完，磁盘不足时绝不能用半份 JSON 覆盖缓存。
    if dest.write(payload) != len(payload):
        raise OSError("缓存写入不完整，已保留原文件")


def _put_page(dest: BinaryIO, posts: list[dict]) -> tuple[int, int, int]:
    payload = json.dumps(posts, ensure_ascii=False, separators=(',', ':')).encode()
    start = dest.tell()
    _write(dest, payload)
    return start, len(payload), len(posts)


def _copy(source: BinaryIO, dest: BinaryIO, start: int, size: int) -> None:
    """尽量让文件系统复制未改动的范围，支持写时复制的文件系统可以共享数据块。"""
    if hasattr(os, "copy_file_range"):
        while size:
            try:
                copied = os.copy_file_range(source.fileno(), dest.fileno(), size, offset_src=start)
            except OSError:
                break
            if copied <= 0:
                break
            start += copied
            size -= copied
    if size:
        source.seek(start)
        while size:
            buf = source.read(min(size, 1024 * 1024))
            if not buf:
                raise ValueError("缓存文件被截断，已保留原文件")
            _write(dest, buf)
            size -= len(buf)


def _scan(source: BinaryIO) -> dict[int, tuple[int, int, int]]:
    """仅首次升级或索引失效时扫描；逐页解析、验证，内存中无需保留整串对象。"""
    offsets = {}
    with mmap.mmap(source.fileno(), 0, access=mmap.ACCESS_READ) as raw:
        prefix = b'{\r\n' if raw[:3] == b'{\r\n' else b'{\n'
        if raw[:len(prefix)] != prefix or not raw[-64:].rstrip().endswith(b'}'):
            raise ValueError("非分页缓存")
        headers = list(_PAGE.finditer(raw))
        if not headers or headers[0].start() != len(prefix):
            raise ValueError("非标准分页缓存")
        for i, header in enumerate(headers):
            key = header[1]
            page = int(key)
            if page in offsets or str(page).encode() != key:
                raise ValueError("缓存页码错误")
            end = headers[i + 1].start() if i + 1 < len(headers) else len(raw)
            part = raw[header.end():end].rstrip()
            delimiter = b',' if i + 1 < len(headers) else b'}'
            if not part.endswith(delimiter):
                raise ValueError("分页分隔符损坏")
            payload = part[:-1].rstrip()
            posts = _validate(json.loads(payload))
            offsets[page] = (header.end(), len(payload), len(posts))
    return offsets


class PageIndex:
    def __init__(self, path: Path, stamp: list[int], offsets: dict[int, tuple[int, int, int]]):
        self.path = path
        self.stamp = stamp
        self.offsets = offsets

    @classmethod
    def load(cls, path: Path, source: BinaryIO) -> PageIndex | None:
        stamp = _stamp(source)
        if stamp[2] < MIN_BYTES:
            return None
        try:
            digest, data = index_path(path).read_bytes().split(b'\n', 1)
            if digest == hashlib.sha256(data).hexdigest().encode():
                saved, entries = json.loads(data)
                if saved == stamp and entries:
                    offsets = {}
                    end = 0
                    for key, (start, size, count) in entries.items():
                        if (not key.isdecimal() or str(int(key)) != key or
                                not all(type(i) is int for i in (start, size, count)) or
                                start <= end or size < 2 or count < 0 or start + size >= stamp[2]):
                            raise ValueError("无效的缓存页位置")
                        offsets[int(key)] = (start, size, count)
                        end = start + size
                    return cls(path, stamp, offsets)
        except (OSError, ValueError, TypeError, AttributeError):
            pass
        try:
            result = cls(path, stamp, _scan(source))
        except (ValueError, OverflowError, OSError):
            return None
        result.save()
        return result

    def save(self):
        data = json.dumps([self.stamp, self.offsets], separators=(',', ':')).encode()
        try:
            with atomic_file(index_path(self.path)) as tmp:
                tmp.write_bytes(hashlib.sha256(data).hexdigest().encode() + b'\n' + data)
        except OSError:
            # 只读归档也能预览。下次访问会重新生成索引。
            pass

    def read(self, source: BinaryIO, pages: Iterable[int]) -> dict[int, list[dict]]:
        # 原子替换后已打开的旧文件仍是完整快照，链接变化只会影响 ctime。
        if _stamp(source)[:-1] != self.stamp[:-1]:
            raise ValueError("缓存已更新，请重新读取")
        result = {}
        for page in pages:
            if page in self.offsets:
                start, size, count = self.offsets[page]
                source.seek(start)
                result[page] = _validate(json.loads(source.read(size)))
                if len(result[page]) != count:
                    raise ValueError("缓存楼层数不符，请重新读取")
        return result

    def replace(self, updates: dict[int, list[dict]]) -> PageIndex:
        """持串锁调用。只序列化变化页，合并时把连续的未改动页作为一个区间复制。"""
        with self.path.open('rb') as source:
            if _stamp(source) != self.stamp:
                raise ValueError("缓存已更新，请重新读取")
            changed = {p: posts for p, posts in updates.items()
                       if p not in self.offsets or self.read(source, [p])[p] != posts}
            if not changed:
                return self
            offsets = {}
            # 文件描述符和 copy_file_range 共用位置，禁用 Python 写缓冲。
            with atomic_file(self.path) as tmp:
                with tmp.open('wb', buffering=0) as dest:
                    last = end = 0
                    for page, (start, size, count) in self.offsets.items():
                        if page in changed:
                            _copy(source, dest, last, start - last)
                            offsets[page] = _put_page(dest, changed[page])
                            last = start + size
                        else:
                            offsets[page] = (dest.tell() + start - last, size, count)
                        end = start + size
                    _copy(source, dest, last, end - last)
                    for page in sorted(changed.keys() - self.offsets.keys()):
                        _write(dest, f',\n  "{page}": '.encode())
                        offsets[page] = _put_page(dest, changed[page])
                    _write(dest, b'\n}')
                    os.fsync(dest.fileno())
                source.close()  # Windows 替换文件前关闭旧句柄
        with self.path.open('rb') as saved:
            result = PageIndex(self.path, _stamp(saved), offsets)
        result.save()
        return result


def write_pages(path: Path, pages: dict[str, list[dict]]) -> None:
    """首次存长串时顺便记下页位置，首屏不必再扫描一遍。短串保留原有缩进。"""
    if len(pages) < 64 or any(not k.isdecimal() or str(int(k)) != k for k in pages):
        write_json(path, pages)
        return
    offsets = {}
    with atomic_file(path) as tmp, tmp.open('wb') as dest:
        for page, posts in pages.items():
            _write(dest, b',\n' if offsets else b'{\n')
            _write(dest, f'  "{page}": '.encode())
            offsets[int(page)] = _put_page(dest, posts)
        _write(dest, b'\n}')
        dest.flush()
        os.fsync(dest.fileno())
    with path.open('rb') as src:
        stamp = _stamp(src)
    if stamp[2] >= MIN_BYTES:
        PageIndex(path, stamp, offsets).save()
