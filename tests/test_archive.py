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
