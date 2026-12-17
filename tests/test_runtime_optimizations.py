import errno
import os
import sys
import tempfile
import types
import unittest
from pathlib import Path
from unittest.mock import patch


TEST_ROOT = Path(__file__).resolve().parents[1]
_temporary_root = tempfile.TemporaryDirectory(prefix="saimo-test-")
os.environ["SAIMO_DOWNLOAD_DIR"] = str(Path(_temporary_root.name) / "downloads")
try:
    import dotenv
except ImportError:
    dotenv_stub = types.ModuleType("dotenv")
    dotenv_stub.load_dotenv = lambda: None
    sys.modules["dotenv"] = dotenv_stub

import saimo_core as core
import saimo_en


class FakeResponse:
    def __init__(self, content, status_code=206):
        self.status_code = status_code
        self.headers = {"Content-Length": str(len(content))}
        self.content = content

    def __enter__(self):
        return self

    def __exit__(self, *_args):
        return False

    def iter_content(self, _chunk_size):
        yield self.content


class FailingResponse(FakeResponse):
    def iter_content(self, _chunk_size):
        yield b"partial"
        raise OSError(errno.ENOSPC, "disk full")


class RuntimeOptimizationTests(unittest.TestCase):
    def test_mp4_resume_appends_to_partial_file(self):
        with tempfile.TemporaryDirectory() as directory:
            output = str(Path(directory) / "movie.mp4")
            Path(output + ".part").write_bytes(b"saved-")
            response = FakeResponse(b"remainder")

            def get_source(_url, **kwargs):
                self.assertEqual(kwargs["extra_headers"]["Range"], "bytes=6-")
                return response

            with patch.object(core, "_check_free_space"), patch.object(
                core, "get_fonte", side_effect=get_source
            ):
                core.baixar_mp4("https://example.test/movie", output)

            self.assertEqual(Path(output).read_bytes(), b"saved-remainder")
            self.assertFalse(Path(output + ".part").exists())

    def test_mp4_keeps_partial_data_after_enospc(self):
        with tempfile.TemporaryDirectory() as directory:
            output = str(Path(directory) / "movie.mp4")
            response = FailingResponse(b"")
            with patch.object(core, "_check_free_space"), patch.object(
                core, "get_fonte", return_value=response
            ):
                with self.assertRaises(OSError) as raised:
                    core.baixar_mp4("https://example.test/movie", output)
            self.assertEqual(raised.exception.errno, errno.ENOSPC)
            self.assertEqual(Path(output + ".part").read_bytes(), b"partial")

    def test_insufficient_free_space_raises_enospc(self):
        usage = types.SimpleNamespace(total=100, free=49)
        with patch.object(core.shutil, "disk_usage", return_value=usage), patch.object(
            core, "MIN_FREE_SPACE", 50
        ):
            with self.assertRaises(OSError) as raised:
                core._check_free_space("/downloads/movie.mp4")
        self.assertEqual(raised.exception.errno, errno.ENOSPC)

    def test_unexpected_download_filesystem_capacity_is_rejected(self):
        usage = types.SimpleNamespace(total=1_000, free=900)
        with patch.object(core.shutil, "disk_usage", return_value=usage), patch.object(
            core, "MIN_DOWNLOAD_FILESYSTEM_BYTES", 2_000
        ):
            with self.assertRaises(OSError) as raised:
                core.check_download_filesystem()
        self.assertEqual(raised.exception.errno, errno.ENOSPC)

    def test_enospc_is_not_swallowed_as_a_source_failure(self):
        no_space = OSError(errno.ENOSPC, "disk full")
        with patch.object(core, "_check_free_space"), patch.object(
            core, "baixar_mp4", side_effect=no_space
        ):
            with self.assertRaises(OSError) as raised:
                core.baixar([{"url": "https://example.test/movie.mp4"}], "/downloads/movie")
        self.assertEqual(raised.exception.errno, errno.ENOSPC)

    def test_browser_and_playwright_are_closed_with_worker_resources(self):
        class Closable:
            def __init__(self):
                self.closed = False

            def close(self):
                self.closed = True

            def stop(self):
                self.closed = True

        browser, playwright, session = Closable(), Closable(), Closable()
        saimo_en._tls.browser = browser
        saimo_en._tls.playwright = playwright
        saimo_en._tls.session = session
        saimo_en.close_thread_resources()
        self.assertTrue(browser.closed)
        self.assertTrue(playwright.closed)
        self.assertTrue(session.closed)
        self.assertIsNone(saimo_en._tls.browser)
        self.assertIsNone(saimo_en._tls.playwright)
        self.assertIsNone(saimo_en._tls.session)

    def test_http_session_is_reused_per_thread_and_can_be_closed(self):
        first = core.session()
        self.assertIs(core.session(), first)
        core.close_thread_session()
        second = core.session()
        self.assertIsNot(first, second)
        core.close_thread_session()

    def test_capture_info_cache_has_a_fixed_size_limit(self):
        class NotFound:
            status_code = 404

        class FakeSession:
            def get(self, *_args, **_kwargs):
                return NotFound()

        saimo_en._cache_info.clear()
        with patch.object(saimo_en, "_session", return_value=FakeSession()):
            for item_id in range(saimo_en._CACHE_INFO_LIMIT + 10):
                self.assertFalse(saimo_en._info_ok("movie", item_id))
        self.assertLessEqual(len(saimo_en._cache_info), saimo_en._CACHE_INFO_LIMIT)
        saimo_en._cache_info.clear()

    def test_frontend_has_no_fixed_interval_pollers(self):
        html = (TEST_ROOT / "static" / "index.html").read_text(encoding="utf-8")
        self.assertNotIn("setInterval(", html)
        self.assertIn("new AbortController()", html)
        self.assertIn("document.visibilityState==='hidden'", html)
        self.assertIn("activeDownloadCount?pollingIntervals.active:pollingIntervals.idle", html)

    def test_completed_history_and_media_tables_share_one_frontend_request(self):
        html = (TEST_ROOT / "static" / "index.html").read_text(encoding="utf-8")
        source = (TEST_ROOT / "app.py").read_text(encoding="utf-8")
        self.assertNotIn("/api/jobs/completed", html)
        self.assertIn("params.set('incluir_concluidos','true')", html)
        self.assertIn("if(data.concluidos)renderCompletedJobs(data.concluidos)", html)
        self.assertIn('incluir_concluidos: bool = False', source)
        self.assertIn('result["concluidos"] = _completed_jobs_page(', source)

    def test_storage_endpoint_uses_filesystem_capacity_cache(self):
        source = (TEST_ROOT / "app.py").read_text(encoding="utf-8")
        start = source.index("def storage(req: Request):")
        end = source.index("@app.post(\"/api/jobs/pause-all\")", start)
        storage_source = source[start:end]
        self.assertIn("shutil.disk_usage(core.DESTINO)", storage_source)
        self.assertIn("storage_cache_lock", storage_source)
        self.assertNotIn("os.walk(", storage_source)
        self.assertNotIn("rglob(", storage_source)


if __name__ == "__main__":
    unittest.main()
