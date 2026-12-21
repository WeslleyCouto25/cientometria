import importlib.util
import os
import sys
import tempfile
import types
import unittest
from pathlib import Path
from urllib.parse import parse_qs, urlparse

ROOT = Path(__file__).resolve().parents[1]
os.environ["POLILAMININA_DATA"] = tempfile.mkdtemp(prefix="catalogador-unittest-")
spec = importlib.util.spec_from_file_location("catalogador_under_test", ROOT / "app.py")
app = importlib.util.module_from_spec(spec)
spec.loader.exec_module(app)


class CatalogadorTests(unittest.TestCase):
    def setUp(self):
        app.STOP_COLLECTION.clear()
        app.JOB.update({"running": False, "stop_requested": False, "message": "", "phase": "", "found": 0, "error": ""})
        app.PERIODS["antes"].update({"start": "2025-09-01", "end": "2026-02-28"})
        app.PERIODS["depois"].update({"start": "2026-07-01", "end": "2026-12-31"})
        app.DATA = Path(tempfile.mkdtemp(prefix="catalogador-test-data-"))
        app.DB = app.DATA / "catalogo.sqlite3"
        app.AUDIT = app.DATA / "auditoria.jsonl"
        app.ANCHOR = app.DATA / "checkpoint.sha256"
        app.initialize()

    def test_keyword_gate_and_default_seed_order(self):
        self.assertEqual(app.DEFAULT_TERMS[:3], ["polilaminina Globo", "polilaminina Fantástico", "polilaminina Jornal Nacional"])
        self.assertTrue(app.matches_polilaminina({"title": "Estudo sobre POLILAMININA"}))
        self.assertTrue(app.matches_polilaminina({"description": "A polilaminina está em avaliação"}))
        self.assertFalse(app.matches_polilaminina({"title": "Vídeo sem termo relacionado"}))

    def test_youtube_portuguese_comment_count_is_parsed(self):
        class Node:
            def __init__(self, text):
                self.text = text
            def inner_text(self, timeout=None):
                return self.text

        class Locator:
            def __init__(self, text):
                self.first = Node(text)

        class Page:
            def evaluate(self, script):
                pass
            def locator(self, selector):
                if selector == "#title.ytd-comments-header-renderer #count yt-formatted-string":
                    return Locator("1.481 comentários")
                return Locator("")
            def wait_for_timeout(self, value):
                pass

        self.assertEqual(app.read_comment_count(Page()), 1481)

    def test_search_scrolls_past_recent_results_to_reach_period_window(self):
        class Page:
            def __init__(self):
                self.scrolls = 0
            def goto(self, url, **kwargs):
                self.url = url
            def evaluate(self, script):
                self.scrolls += 1
            def wait_for_timeout(self, value):
                pass

        search_page = Page()
        details_page = Page()
        recent = "11111111111"
        in_window = "22222222222"
        original_collect = app.collect_cards
        original_enrich = app.enrich_video
        page_reads = {"count": 0}
        enriched = []
        try:
            def card(video_id):
                return {"href": f"https://www.youtube.com/watch?v={video_id}", "title": "Polilaminina",
                        "channel": "Canal", "channel_id": "UCteste", "published_text": ""}
            def collect(page, selector, limit):
                page_reads["count"] += 1
                if page_reads["count"] == 1:
                    return [card(recent)]
                return [card(recent), card(in_window)]
            def enrich(page, item):
                enriched.append((page, item["video_id"]))
                item.update({"title": "Polilaminina em estudo", "description": "", "views": 10,
                             "comments": 5, "published_at": "2025-11-01" if item["video_id"] == in_window else "2026-03-05"})
                return item
            app.collect_cards = collect
            app.enrich_video = enrich
            roots = app.next_search_roots(search_page, "antes", "polilaminina Globo", 1, set(), set(), details_page)
        finally:
            app.collect_cards = original_collect
            app.enrich_video = original_enrich
        self.assertEqual([item["video_id"] for item in roots], [in_window])
        self.assertGreaterEqual(page_reads["count"], 2)
        self.assertGreaterEqual(search_page.scrolls, 1)
        self.assertEqual(enriched, [(details_page, recent), (details_page, in_window)])

    def test_period_api_rejects_invalid_dates_and_recalculates_candidates(self):
        app.add_candidate({"video_id": "abcdefghijk", "phase": "antes", "title": "Polilaminina",
                           "published_at": "2025-10-01"}, "test")

        class Request:
            path = "/api/periods"
            headers = {}
            def __init__(self, data):
                self.data = data
            def read_json(self):
                return self.data
            def send_json(self, result, status=200):
                self.result = result
                self.status = status

        invalid = Request({"phase": "antes", "start": "2025-02-30", "end": "2025-03-01"})
        app.Handler.do_POST(invalid)
        self.assertEqual(invalid.status, 400)

        valid = Request({"phase": "antes", "start": "2025-10-02", "end": "2026-02-28"})
        app.Handler.do_POST(valid)
        self.assertEqual(valid.status, 200)
        self.assertEqual(app.all_candidates()[0]["date_scope"], "outside_window")
        self.assertTrue(app.verify_audit()["valid"])

    def test_review_data_tools_and_comment_csv_flow(self):
        candidate, _ = app.add_candidate({"video_id": "abcdefghijk", "phase": "antes",
                                          "title": "Polilaminina no estudo", "published_at": "2025-10-01",
                                          "comments": 1481}, "test")

        class Request:
            headers = {}
            def __init__(self, path, data):
                self.path = path
                self.data = data
            def read_json(self):
                return self.data
            def send_json(self, result, status=200):
                self.result = result
                self.status = status

        blocked = Request("/api/data-tools-release", {})
        app.Handler.do_POST(blocked)
        self.assertEqual(blocked.status, 409)

        decision = Request("/api/review", {"id": candidate["id"], "status": "included",
                                           "reviewer": "Teste", "reason": "", "review_seconds": 4.2})
        app.Handler.do_POST(decision)
        self.assertEqual(decision.status, 200)

        release = Request("/api/data-tools-release", {"reviewer": "Teste"})
        app.Handler.do_POST(release)
        self.assertEqual(release.status, 200)
        self.assertEqual(release.result["approved"], 1)

        csv_text = "\n".join(("id,videoId,text,publishedAt,likeCount,totalReplyCount,authorChannelId,authorName,extraField",
                               "comment-1,abcdefghijk,Comentário de teste,2025-10-02,17,2,UC123,Autora,campo preservado",
                               "comment-2,zzzzzzzzzzz,Outro vídeo,2025-10-03,1,0,UC999,Outro,ignorar"))
        imported = Request("/api/import-comments", {"candidate_id": candidate["id"], "csv": csv_text})
        app.Handler.do_POST(imported)
        self.assertEqual(imported.status, 200)
        self.assertEqual(imported.result["new"], 1)
        self.assertEqual(imported.result["skipped"], 1)
        comments = app.all_comments(candidate["id"])
        self.assertEqual(comments[0]["author_id"], "UC123")
        self.assertEqual(comments[0]["raw"]["extraField"], "campo preservado")
        self.assertTrue(app.verify_audit()["valid"])

    def test_ui_has_period_editor_reset_and_data_tools(self):
        html = (ROOT / "static" / "index.html").read_text(encoding="utf-8")
        self.assertIn('id="periodStart"', html)
        self.assertIn('id="periodEnd"', html)
        self.assertIn('id="resetProject"', html)
        self.assertIn('id="releaseBtn"', html)
        self.assertIn('id="exportDataTools"', html)

    def test_tree_expands_three_children_per_parent_through_k4(self):
        class Page:
            def __init__(self):
                self.video_id = ""
            def goto(self, url, **kwargs):
                self.video_id = parse_qs(urlparse(url).query).get("v", [""])[0]
            def wait_for_timeout(self, value):
                pass
            def evaluate(self, script):
                pass

        class Context:
            def __init__(self):
                self.pages = []
            def new_page(self):
                page = Page()
                self.pages.append(page)
                return page
            def close(self):
                pass

        class Browser:
            def new_context(self, **kwargs):
                self.context = Context()
                return self.context
            def close(self):
                pass

        browser = Browser()
        fake_playwright = types.SimpleNamespace(chromium=types.SimpleNamespace(launch=lambda **kwargs: browser))
        class Manager:
            def __enter__(self):
                return types.SimpleNamespace(chromium=fake_playwright.chromium)
            def __exit__(self, *args):
                pass
        old_playwright = sys.modules.get("playwright")
        old_sync = sys.modules.get("playwright.sync_api")
        parent_map = {}
        roots = [f"01{i:09d}" for i in range(1, 4)]
        all_at_level = roots
        next_id = 1
        for depth in range(1, 4):
            next_level = []
            for parent in all_at_level:
                kids = []
                for _ in range(3):
                    kids.append(f"{depth + 1:02d}{next_id:09d}")
                    next_id += 1
                parent_map[parent] = kids
                next_level.extend(kids)
            all_at_level = next_level
        sys.modules["playwright"] = types.ModuleType("playwright")
        sync_module = types.ModuleType("playwright.sync_api")
        sync_module.sync_playwright = Manager
        sys.modules["playwright.sync_api"] = sync_module
        old_collect = app.collect_cards
        old_enrich = app.enrich_video
        try:
            def card(video_id):
                return {"href": f"https://www.youtube.com/watch?v={video_id}", "title": "Polilaminina em estudo", "channel": "Canal", "channel_id": "UCteste", "published_text": "2025"}
            def collect(page, selector, limit):
                if selector == "ytd-video-renderer":
                    return [card(video_id) for video_id in roots]
                return [card(video_id) for video_id in parent_map.get(page.video_id, [])]
            def enrich(page, item):
                item.update({"title": "Polilaminina em estudo", "description": "", "published_at": "2025-10-01", "comments": 3, "views": 10, "metadata_source": "test"})
                return item
            app.collect_cards = collect
            app.enrich_video = enrich
            app.run_collection("antes", ["polilaminina Globo"], 50)
        finally:
            app.collect_cards = old_collect
            app.enrich_video = old_enrich
            if old_playwright is None:
                sys.modules.pop("playwright", None)
            else:
                sys.modules["playwright"] = old_playwright
            if old_sync is None:
                sys.modules.pop("playwright.sync_api", None)
            else:
                sys.modules["playwright.sync_api"] = old_sync
        items = app.all_candidates()
        counts = {level: sum(item["layer"] == level for item in items) for level in range(1, 5)}
        self.assertEqual(counts, {1: 3, 2: 9, 3: 27, 4: 11})
        by_parent = {}
        for item in items:
            if item["layer"] > 1:
                by_parent[item["source_video_id"]] = by_parent.get(item["source_video_id"], 0) + 1
        self.assertLessEqual(max(by_parent.values()), 3)
        self.assertTrue(all(app.matches_polilaminina(item) for item in items))

    def test_reset_archives_active_data_and_keeps_a_valid_new_audit(self):
        app.add_candidate({"video_id": "abcdefghijk", "phase": "antes", "title": "Polilaminina estudo", "published_at": "2025-10-01"}, "test")
        result = app.reset_project()
        self.assertEqual(result["archived_videos"], 1)
        self.assertEqual(app.all_candidates(), [])
        self.assertTrue((app.DATA / result["archive"] / "auditoria.jsonl").exists())
        self.assertTrue(app.verify_audit()["valid"])


if __name__ == "__main__":
    unittest.main()
