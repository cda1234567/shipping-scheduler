"""前端第三方套件改用本機 static/vendor（不再連 cdn.jsdelivr.net）。"""
from __future__ import annotations

import os
import re
import shutil
import subprocess
import unittest
from pathlib import Path

from fastapi.testclient import TestClient

from main import app

ROOT = Path(__file__).resolve().parents[1]
VENDOR_URLS = [
    "/static/vendor/luckysheet/2.1.13/dist/plugins/css/pluginsCss.css",
    "/static/vendor/luckysheet/2.1.13/dist/plugins/plugins.css",
    "/static/vendor/luckysheet/2.1.13/dist/css/luckysheet.css",
    "/static/vendor/luckysheet/2.1.13/dist/assets/iconfont/iconfont.css",
    "/static/vendor/sortablejs/1.15.2/Sortable.min.js",
    "/static/vendor/luckysheet/2.1.13/dist/plugins/js/plugin.js",
    "/static/vendor/luckysheet/2.1.13/dist/luckysheet.umd.js",
]
# CSS 以相對路徑引用的字型 / 圖片
VENDOR_RELATIVE_ASSETS = [
    "/static/vendor/luckysheet/2.1.13/dist/assets/iconfont/iconfont.woff",
    "/static/vendor/luckysheet/2.1.13/dist/assets/iconfont/iconfont.ttf",
    "/static/vendor/luckysheet/2.1.13/dist/fonts/fontawesome-webfont.woff2",
    "/static/vendor/luckysheet/2.1.13/dist/css/loading.gif",
    "/static/vendor/luckysheet/2.1.13/dist/css/waffle_sprite.png",
    "/static/vendor/luckysheet/2.1.13/dist/plugins/images/CFicons.png",
    "/static/vendor/luckysheet/2.1.13/dist/plugins/images/ui-icons_444444_256x240.png",
]


class VendorAssetTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        os.environ.setdefault("PYTEST_CURRENT_TEST", "1")
        cls.client = TestClient(app)

    def test_index_html_uses_local_vendor_copies(self):
        html = (ROOT / "static" / "index.html").read_text(encoding="utf-8")
        self.assertNotIn("cdn.jsdelivr.net", html)
        for url in VENDOR_URLS:
            self.assertIn(f'"{url}"', html)

    def test_no_static_html_references_jsdelivr(self):
        for path in list((ROOT / "static").glob("*.html")) + list((ROOT / "templates").glob("*.html")):
            self.assertNotIn("cdn.jsdelivr.net", path.read_text(encoding="utf-8"), str(path))

    def test_vendor_files_are_served_by_static_mount(self):
        for url in VENDOR_URLS + VENDOR_RELATIVE_ASSETS:
            response = self.client.get(url)
            self.assertEqual(response.status_code, 200, url)
            self.assertGreater(len(response.content), 0, url)

    def test_relative_css_urls_resolve_to_existing_files(self):
        css_files = [ROOT / url.lstrip("/") for url in VENDOR_URLS if url.endswith(".css")]
        for css in css_files:
            for ref in re.findall(r"url\(\s*['\"]?([^'\")]+)", css.read_text(encoding="utf-8")):
                if ref.startswith(("data:", "//", "http:", "https:")):
                    continue
                target = (css.parent / ref.split("?")[0].split("#")[0]).resolve()
                self.assertTrue(target.is_file(), f"{css.name}: {ref}")

    def test_vendor_dir_not_ignored(self):
        for ignore_file in (".gitignore", ".dockerignore"):
            path = ROOT / ignore_file
            if not path.exists():
                continue
            lines = [line.strip() for line in path.read_text(encoding="utf-8").splitlines()]
            for pattern in ("static", "static/", "static/vendor", "static/vendor/", "vendor", "vendor/"):
                self.assertNotIn(pattern, lines, f"{ignore_file} excludes {pattern}")

    def test_vendor_files_not_git_ignored(self):
        if not shutil.which("git") or not (ROOT / ".git").exists():
            self.skipTest("git not available")
        paths = [url.replace("/static/", "static/", 1) for url in VENDOR_URLS + VENDOR_RELATIVE_ASSETS]
        result = subprocess.run(
            ["git", "check-ignore", *paths], cwd=str(ROOT), capture_output=True, text=True,
        )
        self.assertEqual(result.stdout.strip(), "", f"git ignores vendor files: {result.stdout}")


if __name__ == "__main__":
    unittest.main()
