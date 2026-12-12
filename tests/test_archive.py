"""离线回归。所有写入都在临时目录，网络层由样例数据替代。"""

import io
import json
import os
import sys
import tempfile
import unittest
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from unittest.mock import patch

import export
import page_cache
import thread
import webui
from cache_io import write_json


def page(session, tid, number, *_args):
    post = thread.parse_post(
        {"id": tid + number, "content": f"正文 {number}", "user_hash": "Po"}, is_po=number == 0
    )
    return {"page": 0, "op": post} if not number else {"page": number, "replies": [post]}


class ArchiveTests(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.addCleanup(os.chdir, os.getcwd())
        os.chdir(tmp.name)
        self.client = webui.app.test_client()
        # 任何未模拟的外部请求都应使测试失败。
        network = patch("requests.Session.get", side_effect=AssertionError("unexpected HTTP"))
        network.start()
        self.addCleanup(network.stop)

    def download(self, tid=100, fetch=page, **kwargs):
        with patch.object(thread, "get_total_pages", return_value=3), \
             patch.object(thread, "fetch_page", side_effect=fetch):
            return thread.download_thread(tid, **kwargs)

    def test_bad_response_keeps_previous_page(self):
        self.download()
        path = thread.get_data_path(100, False)
        before = path.read_bytes()
        for error in ({"error": "稍后重试"}, {}, {"Replies": []}, {"Replies": [None]}):
            with patch.object(thread, "get_total_pages", return_value=3), \
                 patch.object(thread, "_request_json", return_value=error):
                result = thread.download_thread(100)
            self.assertEqual(result["failed_pages"], [3])
            self.assertEqual(result["status"], "failed")
            self.assertEqual(path.read_bytes(), before)

    def test_unknown_page_count_is_not_zero(self):
        with patch.object(thread, "_request_json", return_value=None):
            with self.assertRaises(ValueError):
                thread.download_thread(100)
        self.assertFalse(thread.get_data_path(100, False).exists())

    def test_corrupt_cache_is_preserved(self):
        self.download()
        path = thread.get_data_path(100, False)
        path.write_bytes(b'{"0":[')
        with self.assertRaises(ValueError):
            self.download()
        self.assertEqual(path.read_bytes(), b'{"0":[')

    def test_atomic_write_failure(self):
        path = Path("archive.json")
        write_json(path, {"good": 1})
        with patch("cache_io.os.replace", side_effect=OSError):
            with self.assertRaises(OSError):
                write_json(path, {"bad": 2})
        self.assertEqual(json.loads(path.read_bytes()), {"good": 1})

    def test_exception_does_not_block_later_pages(self):
        def interrupted(session, tid, number, *args):
            if number == 1:
                raise ValueError("模拟异常")
            return page(session, tid, number, *args)

        events = []
        out = self.download(fetch=interrupted, on_event=events.append)
        self.assertEqual(out["successful_pages"], [0, 2, 3])
        self.assertEqual(out["failed_pages"], [1])
        self.assertEqual(events[-1]["status"], "partial")
        self.assertEqual([e["page"] for e in events if "page" in e], [0, 1, 2, 3])
        self.assertEqual(self.download()["successful_pages"], [1, 3])

    def test_all_failed(self):
        result = self.download(fetch=lambda *_: None)
        self.assertEqual(result["status"], "failed")
        self.assertEqual(result["failed_pages"], [0, 1, 2, 3])
        self.assertFalse(thread.get_data_path(100, False).exists())

    def test_concurrent_index_updates(self):
        with patch.object(thread, "get_total_pages", return_value=1), \
             patch.object(thread, "fetch_page", side_effect=page), \
             ThreadPoolExecutor(max_workers=5) as pool:
            list(pool.map(thread.download_thread, range(100, 110)))
        self.assertEqual(set(thread.load_index_data()["threads"]), {str(i) for i in range(100, 110)})

    def test_cli_supports_both_shapes_and_short_flag(self):
        with patch.object(sys, "argv", ["thread.py", "100", "-o", "posts.json"]), \
             patch.object(thread, "get_userhash", return_value="test"), \
             patch.object(thread, "get_total_pages", return_value=3), \
             patch.object(thread, "fetch_page", side_effect=page):
            thread.main()
        self.assertEqual(export.load_posts("data/100.json"), export.load_posts("posts.json"))
        write_json(Path("pages.json"), {"10": [{"id": 10}], "2": [{"id": 2}]})
        self.assertEqual(export.load_posts("pages.json"), [{"id": 2}, {"id": 10}])

    def test_invalid_ranges_are_rejected_before_expanding(self):
        self.download()
        for raw in ("3-", "-1", "2-1", "1-999999999", "abc", "1,,3"):
            with self.assertRaises(ValueError):
                thread.parse_pages_arg([raw])
            for url in ("/api/preview", "/api/export/json"):
                self.assertEqual(
                    self.client.get(url, query_string={"tid": 100, "pages": raw}).status_code, 400
                )
        self.assertEqual(thread.parse_pages_arg(["3,1-2,3"]), [1, 2, 3])

    def test_shared_images_live_until_last_variant(self):
        self.download()
        self.download(only_po=True)
        image = Path(webui.thread_image_base_dir(100)) / "thumb/example.png"
        image.parent.mkdir(parents=True)
        image.write_bytes(b"sample")
        self.assertEqual(self.client.delete("/api/thread/100").status_code, 200)
        self.assertTrue(image.exists())
        self.assertEqual(self.client.delete("/api/thread/100?po=1").status_code, 200)
        self.assertFalse(image.exists())

    def test_cookie_is_write_only(self):
        self.client.post("/api/config", json={"cookie": "test-value"})
        response = self.client.get("/api/config")
        self.assertTrue(response.json["config"]["configured"])
        self.assertNotIn(b"test-value", response.data)
        with patch.object(webui, "parse_qr_cookie_file", return_value={"cookie": "qr-value"}):
            response = self.client.post("/api/config/qrcode", data={"image": (io.BytesIO(b"test"), "qr.png")})
        self.assertTrue(response.json["ok"])
        self.assertNotIn(b"qr-value", response.data)
        self.assertEqual(webui.read_config()["cookie"], "qr-value")

    def test_qr_cli_does_not_print_cookie(self):
        import parse_qrcode

        Path("fixture.png").write_bytes(b"fixture")
        output = io.StringIO()
        with patch.object(sys, "argv", ["parse_qrcode.py", "fixture.png"]), \
             patch.object(parse_qrcode, "decode_qr", return_value='{"cookie":"fixture-value"}'), \
             patch.object(sys, "stdout", output):
            parse_qrcode.main()
        self.assertNotIn("fixture-value", output.getvalue())
        self.assertEqual(webui.read_config()["cookie"], "fixture-value")

    def test_download_stream_has_one_terminal_result(self):
        self.client.post("/api/config", json={"cookie": "test-value"})
        with patch.object(thread, "get_total_pages", return_value=3), \
             patch.object(thread, "fetch_page", side_effect=page):
            stream = self.client.get("/api/download_stream?tid=100&pages=2-1")
            events = [json.loads(line[5:]) for line in stream.text.splitlines() if line.startswith("data:")]
        self.assertEqual([e["event"] for e in events], ["open", "error", "close"])

    def test_images_failed_returns_partial_status(self):
        events = []
        with patch.object(thread, "download_images_for_posts", return_value={"total": 1, "ok": 0, "fail": 1}):
            result = self.download(save_images=True, on_event=events.append)
        self.assertEqual(result["status"], "partial")
        self.assertEqual(events[-1]["status"], "partial")
        self.assertTrue(thread.get_data_path(100, False).is_file())

    def test_empty_last_page_is_not_success(self):
        def empty(session, tid, number, *args):
            if number == 3:
                return {"page": number, "replies": []}
            return page(session, tid, number, *args)

        out = self.download(fetch=empty)
        self.assertEqual(out["failed_pages"], [3])
        self.assertEqual(thread.load_meta(100, False)["saved_pages"], [0, 1, 2])

    def test_cli_failure_and_output_protection(self):
        self.download()
        original = thread.get_data_path(100, False).read_bytes()
        for cmd in (["--format", "txt", "-o", "data/100.json"], ["--pages", "2-1"], ["--export-pages", "1-"]):
            with self.subTest(cmd=cmd), \
                 patch.object(sys, "argv", ["thread.py", "100", *cmd]), \
                 patch.object(thread, "get_userhash", return_value="test"), \
                 patch.object(sys, "stderr", io.StringIO()), \
                 self.assertRaises(SystemExit) as caught:
                thread.main()
            self.assertNotEqual(caught.exception.code, 0)
            self.assertEqual(thread.get_data_path(100, False).read_bytes(), original)

    def enable_offsets(self):
        threshold = patch.object(page_cache, "MIN_BYTES", 1)
        threshold.start()
        self.addCleanup(threshold.stop)

    def test_indexed_updates_preserve_json_and_unchanged_bytes(self):
        self.enable_offsets()
        self.download()
        path = thread.get_data_path(100, False)
        initial = json.loads(path.read_bytes())
        before = path.stat()
        events = []
        result = self.download(collect=False, on_event=events.append)
        self.assertEqual(result["merged"], [])
        self.assertEqual(events[-1]["count"], 4)
        self.assertEqual(path.stat().st_ino, before.st_ino)
        self.assertEqual(path.stat().st_mtime_ns, before.st_mtime_ns)
        self.assertTrue(page_cache.index_path(path).is_file())

        def updated(session, tid, number, *args):
            value = page(session, tid, number, *args)
            if number == 2:
                value['replies'][0]["content"] = '更新 "2": [换行]\n🥝'
            if number == 0:
                value['op']['content'] = '新标题'
            return value

        with patch.object(thread, 'read_cache', side_effect=AssertionError('不应载入整串')):
            result = self.download(fetch=updated, pages_arg='2')
        self.assertEqual(result["successful_pages"], [0, 2])
        current = json.loads(path.read_bytes())
        self.assertEqual(current["0"][0]["content"], '新标题')
        for key in ("1", "3"):
            self.assertEqual(initial[key], current[key])
        self.assertEqual(result["merged"], thread.flatten_paged(current))
        self.assertEqual(self.client.get('/api/preview?tid=100&pages=2').json['count'], 2)
        self.assertEqual(self.client.get('/api/preview?tid=100&pages=7').status_code, 400)
        out = self.client.get('/api/export/json?tid=100&pages=2')
        self.addCleanup(out.close)
        self.assertEqual(json.loads(out.data), current["0"] + current["2"])
        self.assertEqual(self.client.delete('/api/thread/100').status_code, 200)
        self.assertFalse(page_cache.index_path(path).exists())

    def test_offsets_recovery_and_portable_copy(self):
        self.enable_offsets()
        self.download()
        path = thread.get_data_path(100, False)
        original = json.loads(path.read_bytes())
        with path.open('rb') as src:
            index = page_cache.PageIndex.load(path, src)
        updates = {1: [{'id': '111', 'content': '替换的首页'}], 12: [{'id': '121', 'content': '新页'}]}
        with patch.object(page_cache.os, 'copy_file_range', create=True, side_effect=OSError):
            index = index.replace(updates)
        original.update({str(k): v for k, v in updates.items()})
        self.assertEqual(json.loads(path.read_bytes()), original)
        with path.open('rb') as src:
            self.assertEqual(index.read(src, [12, 1]), updates)
        for invalidate in ('missing', 'broken', 'changed'):
            if invalidate == 'missing':
                page_cache.index_path(path).unlink()
            elif invalidate == 'broken':
                page_cache.index_path(path).write_bytes(b'nonsense')
            else:
                original["1"][0]["content"] = "外部修改缓存"
                write_json(path, original)
            with self.subTest(invalidate=invalidate), path.open('rb') as src:
                restored = page_cache.PageIndex.load(path, src)
                self.assertEqual(restored.read(src, restored.offsets), {int(k): v for k, v in original.items()})

    def test_indexed_partial_write_failure_preserves_both_files(self):
        self.enable_offsets()
        self.download()
        path = thread.get_data_path(100, False)
        with path.open('rb') as src:
            index = page_cache.PageIndex.load(path, src)
        index_file = page_cache.index_path(path)
        before = path.read_bytes(), index_file.read_bytes()
        with patch.object(page_cache, '_copy', side_effect=OSError), self.assertRaises(OSError):
            index.replace({1: [{'id': '101', 'content': '新内容'}]})
        self.assertEqual((path.read_bytes(), index_file.read_bytes()), before)
        path.write_bytes(before[0].replace(b'],\n  "1"', b']\n  "1"'))
        with self.assertRaises(ValueError):
            self.download()

    def test_indexed_preview_only_parses_selected_pages(self):
        self.enable_offsets()
        self.download()
        path = thread.get_data_path(100, False)
        with path.open('rb') as src:
            page_cache.PageIndex.load(path, src)
        with patch.object(page_cache, '_validate', wraps=page_cache._validate) as check, \
             patch.object(webui, 'load_paged_for', side_effect=AssertionError("不应解析整串")):
            res = self.client.get('/api/preview?tid=100&pages=2')
            self.assertEqual(res.json["rendered_pages"], [0, 2])
            self.assertEqual(res.json["available_pages"], [0, 1, 2, 3])
            self.assertEqual(check.call_count, 2)

    def test_new_large_archives_build_offsets_while_writing(self):

        path = thread.get_data_path(100, False)
        pages = {i: [{'id': str(i + 100), 'content': '蓝' * 5500}] for i in range(72)}
        original = thread.merge_and_save_data(path, pages)
        self.assertGreater(path.stat().st_size, page_cache.MIN_BYTES)
        self.assertTrue(page_cache.index_path(path).exists())
        self.assertEqual(thread.read_cache(path), original)
        with patch.object(page_cache, '_scan', side_effect=AssertionError('不应重复扫描')):
            with path.open('rb') as source:
                index = page_cache.PageIndex.load(path, source)
                self.assertEqual(index.read(source, [70]), {70: pages[70]})
            changed = {0: [{'id': '100', 'content': '开头'}], 71: [{'id': '171', 'content': '结尾'}]}
            index.replace(changed)
            with path.open('rb') as source:
                updated = page_cache.PageIndex.load(path, source)
                self.assertEqual(updated.read(source, updated.offsets), {**pages, **changed})

    def test_legacy_crlf_and_irregular_format_fallback(self):

        self.enable_offsets()
        self.download()
        path = thread.get_data_path(100, False)
        contents = thread.read_cache(path)
        path.write_bytes(path.read_bytes().replace(b'\n', b'\r\n'))
        with path.open('rb') as source:
            index = page_cache.PageIndex.load(path, source)
            self.assertEqual(index.read(source, [1]), {1: contents['1']})
        self.assertEqual(index.replace({1: contents['1']}), index)
        path.write_text(json.dumps(contents, separators=(',',':')), encoding='utf-8')
        with path.open('rb') as source:
            self.assertIsNone(page_cache.PageIndex.load(path, source))
        self.assertEqual(self.client.get('/api/preview?tid=100&pages=1').json['count'], 2)
        self.assertEqual(self.download()['merged'], thread.flatten_paged(contents))

    def test_partial_file_write_is_detected(self):

        class Full(io.BytesIO):
            def write(self, b):
                return super().write(b[:-1])

        with self.assertRaises(OSError):
            page_cache._write(Full(), b'complete')

    def test_library_summary_paginates_and_tracks_external_updates(self):
        self.download()
        entry = thread.load_index_data()['threads']['100']
        rows = {str(i): dict(entry, key=str(i), thread_id=i, updated_at=str(i)) for i in range(100, 201)}
        thread.save_index_data({"threads": rows})
        with patch.object(webui, 'render_post', side_effect=AssertionError('摘要不需要串首 HTML')), \
             patch.object(webui, 'load_index_data', wraps=thread.load_index_data) as load:
            first = self.client.get('/api/threads?page=1').json
            self.assertEqual((len(first['threads']), first['total']), (50, 101))
            self.assertEqual(first['threads'][0]['thread_id'], 200)
            self.assertNotIn('op_html', first['threads'][0])
            self.assertNotIn('saved_pages', first['threads'][0])
            last = self.client.get('/api/threads?page=3').json
            self.assertEqual([t['thread_id'] for t in last['threads']], [100])
            filtered = self.client.get('/api/threads?page=3&q=No.141').json
            self.assertEqual((filtered['total'], filtered['page']), (1, 1))
            self.assertEqual(filtered['threads'][0]['thread_id'], 141)
            self.assertEqual(load.call_count, 1)
            self.assertEqual(self.client.delete('/api/thread/100').status_code, 200)
            reduced = self.client.get('/api/threads?page=3').json
            self.assertEqual((reduced['page'], reduced['total']), (2, 100))
            thread.save_index_data({"threads": {"100": entry}})
            self.assertEqual(self.client.get('/api/threads?page=2').json['total'], 1)
        # 未分页 API 保留旧字段。
        legacy = self.client.get('/api/threads').json['threads'][0]
        self.assertIn('op_html', legacy)
        self.assertEqual(legacy['saved_pages'], [0, 1, 2, 3])
        for query in ('page=0', 'page=x', 'page=1&page_size=101', 'page=1&page_size=0'):
            self.assertEqual(self.client.get('/api/threads?' + query).status_code, 400)

    def test_ordered_downloader_bounds_scheduled_pages(self):
        submitted = []

        def pages():
            for i in range(100):
                submitted.append(i)
                yield i

        ordered = thread._ordered_pages(pages(), lambda page: page, 3)
        for i, (number, future) in enumerate(ordered):
            self.assertEqual((number, future.result()), (i, i))
            self.assertLessEqual(len(submitted) - i, 6)
        self.assertEqual(submitted, list(range(100)))
