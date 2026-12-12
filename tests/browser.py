"""可选的真浏览器回归，使用临时目录、离线串和仅监听回环地址的 Flask。"""

import json
import os
import tempfile
import threading
import unittest
from unittest.mock import patch

from playwright.sync_api import expect, sync_playwright
from werkzeug.serving import make_server

import thread
import webui


def fetch_page(session, tid, number, *_):
    if tid == 43000 or (tid == 42000 and number in (1, 2)):
        return None
    post = thread.parse_post(
        {"id": tid + number, "content": f"样本 {tid} 页码 {number}", "user_hash": "Po"},
        is_po=number == 0,
    )
    if not number:
        return {"page": 0, "op": post}
    return {"page": number, "replies": [post]}


class BrowserTests(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.addCleanup(os.chdir, os.getcwd())
        os.chdir(tmp.name)
        for attr, value in (("get_total_pages", lambda *_: 3), ("fetch_page", fetch_page)):
            mock = patch.object(thread, attr, value)
            mock.start()
            self.addCleanup(mock.stop)
        webui.write_config({"cookie": "test-only"})
        for tid in (40000, 41000):
            thread.download_thread(tid)
        server = make_server("127.0.0.1", 0, webui.app, threaded=True)
        self.addCleanup(server.server_close)
        threading.Thread(target=server.serve_forever, daemon=True).start()
        self.addCleanup(server.shutdown)
        pw = sync_playwright().start()
        self.addCleanup(pw.stop)
        browser = pw.chromium.launch(executable_path=os.environ.get("CHROMIUM_PATH"))
        self.addCleanup(browser.close)
        self.page = browser.new_page(base_url=f"http://127.0.0.1:{server.server_port}")
        self.page.set_default_timeout(5000)
        self.page.goto("/")

    def download(self, tid):
        self.page.locator("#threadId").fill(str(tid))
        self.page.locator('#downloadForm button[type="submit"]').click()

    def test_partial_and_total_failure(self):
        page = self.page
        self.assertEqual(page.locator("#cookieInput").input_value(), "")
        self.download(42000)
        expect(page.locator("#stageLabel")).to_have_text("部分完成")
        expect(page.locator("#failedLine")).to_have_text("失败页：1, 2")
        self.download(43000)
        expect(page.locator("#stageLabel")).to_have_text("下载失败")
        expect(page.locator("#failedLine")).to_have_text("失败页：0, 1, 2, 3")
        expect(page.locator("#exportButtons")).to_be_hidden()

    def test_preview_and_export_use_current_selection(self):
        page = self.page
        paused = []
        page.route("**/api/preview?tid=40000*", paused.append)
        page.locator('[data-tab="library"]').click()
        with page.expect_request("**/api/preview?tid=40000*"):
            page.locator(".lib-item").filter(has_text="40000").click()
        expect(page.locator("#libDelete")).to_be_disabled()
        page.locator(".lib-item").filter(has_text="41000").click()
        frame = page.frame_locator("#libPreview")
        frame.get_by_text("样本 41000 页码 0").wait_for()
        with page.expect_response("**/api/preview?tid=40000*"):
            paused[0].continue_()
        page.wait_for_timeout(150)
        expect(frame.locator(".content").first).to_contain_text("41000")
        page.locator("#libExtBox button").first.click()
        page.locator('input[data-ext="export_pages"]').fill("2")
        page.keyboard.press("Escape")
        expect(page.locator("#libMeta")).to_contain_text("0,2")
        page.locator('[data-tab="download"]').click()
        self.download(41000)
        with page.expect_download() as download:
            page.locator('#exportButtons [data-fmt="json"]').click()

        posts = json.loads(download.value.path().read_bytes())
        self.assertEqual([int(post["id"]) for post in posts], list(range(41000, 41004)))

    def test_library_pages_and_filter(self):
        page = self.page
        first = thread.load_index_data()['threads']['40000']
        rows = {str(i): dict(first, key=str(i), thread_id=i, updated_at=str(i)) for i in range(40000, 40051)}
        thread.save_index_data({"threads": rows})
        page.locator('[data-tab="library"]').click()
        entries = page.locator('.lib-item')
        expect(entries).to_have_count(50)
        expect(page.locator('#libPrev')).to_be_disabled()
        page.locator('#libNext').click()
        expect(entries).to_have_count(1)
        expect(page.locator('#libNext')).to_be_disabled()
        expect(entries).to_contain_text('40000')
        page.locator('#libPrev').click()
        expect(entries).to_have_count(50)
        page.set_viewport_size({'width': 375, 'height': 720})
        field = page.get_by_role('searchbox', name='按串号查找')
        field.fill('No.40000')
        expect(entries).to_have_count(1)
        expect(page.locator('#libPages')).to_have_text('1 / 1 · 共 1 串')
        entries.click()
        page.frame_locator('#libPreview').get_by_text("样本 40000 页码 0").wait_for()
        self.assertTrue(page.evaluate('document.documentElement.scrollWidth <= innerWidth'))
        field.fill('98765')
        expect(page.locator('#libraryEmpty')).to_have_text('没有匹配的串')
        field.fill('')
        expect(entries).to_have_count(50)
