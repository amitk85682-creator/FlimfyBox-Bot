import ast
import asyncio
import logging
import pathlib
import types
import unittest

from services.batch18_metadata import (
    PRIORITY_WEB_SOURCES,
    detect_ott_platform,
    extract_wp_featured_image,
    parse_ottgiri_html,
    parse_trenddigit_html,
    parse_xprimehub_post,
    score_wp_catalog_candidate,
)


MAIN_PY = pathlib.Path(__file__).resolve().parent.parent / "main.py"


def _load_priority_fetcher():
    source = MAIN_PY.read_text(encoding="utf-8")
    tree = ast.parse(source, filename=str(MAIN_PY))
    target_node = None
    for node in tree.body:
        if isinstance(node, ast.AsyncFunctionDef) and node.name == "_batch18_fetch_priority_web_sources":
            target_node = node
            break
    assert target_node is not None, "_batch18_fetch_priority_web_sources not found in main.py"

    async def _run_async(fn, *args, **kwargs):
        return fn(*args, **kwargs)

    ns = {
        "logger": logging.getLogger("test_batch18_priority"),
        "run_async": _run_async,
    }
    mod = ast.Module(body=[target_node], type_ignores=[])
    exec(compile(mod, str(MAIN_PY), "exec"), ns)
    return ns


class TestBatch18PrioritySources(unittest.TestCase):
    def test_priority_order_checks_xprimehub_first(self):
        self.assertEqual([s["key"] for s in PRIORITY_WEB_SOURCES], ["xprimehub", "ottgiri", "trenddigit"])
        self.assertEqual(PRIORITY_WEB_SOURCES[0]["base_url"], "https://xprimehub.rest")
        self.assertEqual(PRIORITY_WEB_SOURCES[1]["base_url"], "https://ottgiri.com")
        self.assertEqual(PRIORITY_WEB_SOURCES[2]["base_url"], "https://www.trenddigit.com")

    def test_detects_kooku_rabbit_movies_moodx_and_new_platforms(self):
        self.assertEqual(detect_ott_platform("Nashili 2025 KooKu Originals 1080p.mkv"), "KooKu")
        self.assertEqual(detect_ott_platform("Pyaas 2025 Rabbit Movies S01 Hindi.mkv"), "Rabbit Movies")
        self.assertEqual(detect_ott_platform("Raat_Ki_Rani_MoodX_2025.mkv"), "MoodX")
        self.assertEqual(detect_ott_platform("Nashili 2025 Hindi RioPlus Web Series"), "RioPlus")
        self.assertEqual(detect_ott_platform("Namkeen Mirchi OTT Web Series"), "Mirchi OTT")

    def test_parse_xprimehub_post_extracts_card_poster_and_structured_details(self):
        sample_post = {
            "slug": "download-nashili-2025-season-1-hindi-rioplus-web-series",
            "link": "https://xprimehub.rest/download-nashili-2025-season-1-hindi-rioplus-web-series/",
            "title": {
                "rendered": "Download [18+] Nashili (2025) S01 [Episode 1 To 3] Hindi RioPlus WEB Series 720p | 1080p WEB-DL"
            },
            "content": {
                "rendered": (
                    "<p>Series Details :</p>"
                    "<p><strong>Full Name:</strong> Nashili<br/>"
                    "<strong>Cast:</strong> Various Artist<br/>"
                    "<strong>Language:</strong> Hindi<br/>"
                    "<strong>Released Year:</strong> 2025<br/>"
                    "<strong>Quality:</strong> 720p | 1080p<br/>"
                    "<strong>Genre:</strong> Erotic, Hot, Romance</p>"
                    "<h3>Storyline/PLOT :</h3>"
                    "<p>A mysterious woman draws two men into a web of secrets and obsession.</p>"
                    "<h3>SCREENSHOTS :</h3>"
                    "<img src='https://freeimage.host/404.png'/>"
                )
            },
            "_embedded": {
                "wp:featuredmedia": [
                    {"source_url": "https://xprimehub.rest/wp-content/uploads/2025/04/Nashili.png"}
                ]
            },
        }

        score = score_wp_catalog_candidate(sample_post, "Nashili", query_year="2025", source_key="xprimehub")
        self.assertGreaterEqual(score, 120)

        parsed = parse_xprimehub_post(sample_post, fallback_title="Nashili")
        self.assertEqual(parsed["title"], "Nashili")
        self.assertEqual(parsed["year"], 2025)
        self.assertEqual(parsed["poster_url"], "https://xprimehub.rest/wp-content/uploads/2025/04/Nashili.png")
        self.assertEqual(parsed["genre"], "Erotic, Hot, Romance")
        self.assertEqual(parsed["language"], "Hindi")
        self.assertEqual(parsed["cast"], "")  # Generic "Various Artist" stripped cleanly
        self.assertEqual(parsed["platform"], "RioPlus")
        self.assertEqual(parsed["content_type"], "Web Series")
        self.assertIn("web of secrets", parsed["plot"])

    def test_parse_ottgiri_and_reject_default_cover(self):
        post = {
            "link": "https://ottgiri.com/lipistic-5360/",
            "title": {"rendered": "Lipistic"},
            "_embedded": {
                "wp:featuredmedia": [
                    {"source_url": "https://ottgiri.com/wp-content/uploads/2026/11/Lipistic.webp"}
                ]
            },
        }
        html = """
        <html>
          <head><meta property="og:image" content="https://ottgiri.com/wp-content/uploads/2026/03/OTTGiri-Cover.webp" /></head>
          <body>
            <div>OTT</div><div>Atrangii</div>
            <p>Lipistic is a Hindi web series starring Akanksha Puri, Shreya Kumari. It was released in 2026.</p>
            <h3>Casts</h3>
            <div>Akanksha Puri</div>
            <div>Shreya Kumari</div>
            <div>About OTTGiri</div>
          </body>
        </html>
        """
        # Default OTTGiri cover must be rejected when _embedded is absent
        self.assertIsNone(extract_wp_featured_image({}, html_fallback=html))

        parsed = parse_ottgiri_html(html, post=post, fallback_title="Lipistic")
        self.assertEqual(parsed["poster_url"], "https://ottgiri.com/wp-content/uploads/2026/11/Lipistic.webp")
        self.assertEqual(parsed["platform"], "Atrangii")
        self.assertEqual(parsed["year"], 2026)
        self.assertEqual(parsed["language"], "Hindi")
        self.assertIn("Akanksha Puri", parsed["cast"])
        self.assertIn("Shreya Kumari", parsed["cast"])

    def test_parse_trenddigit_web_series(self):
        post = {
            "link": "https://www.trenddigit.com/web-series/namkeen",
            "title": {"rendered": "Namkeen"},
            "content": {"rendered": ""},
            "_embedded": {
                "wp:featuredmedia": [
                    {"source_url": "https://www.trenddigit.com/wp-content/uploads/2026/11/Namkeen-Mirchi-OTT.jpg"}
                ]
            },
        }
        html = """
        <html>
          <head>
            <meta property="og:description" content="Namkeen is an Indian web series streaming on the Mirchi OTT App, starring Priya Gamre and Priyanka Halder." />
          </head>
          <body>
            <div>OTT App</div><div>Mirchi OTT</div>
            <div>Released Date</div><div>October 30, 2026</div>
            <div>Cast</div><div>Priya Gamre, Priyanka Halder, Muskaan Agarwal</div>
            <div>Genres</div><div>Romance, Drama</div>
            <div>Language :</div><div>Hindi</div>
          </body>
        </html>
        """
        parsed = parse_trenddigit_html(html, post=post, fallback_title="Namkeen", post_type="web-series")
        self.assertEqual(parsed["poster_url"], "https://www.trenddigit.com/wp-content/uploads/2026/11/Namkeen-Mirchi-OTT.jpg")
        self.assertEqual(parsed["platform"], "Mirchi OTT")
        self.assertEqual(parsed["year"], 2026)
        self.assertEqual(parsed["language"], "Hindi")
        self.assertEqual(parsed["genre"], "Romance, Drama")
        self.assertIn("Priya Gamre", parsed["cast"])
        self.assertEqual(parsed["content_type"], "Web Series")

    def test_priority_fetcher_queries_xprimehub_first_and_preserves_its_poster(self):
        async def _run():
            ns = _load_priority_fetcher()
            called_urls = []

            class _Resp:
                def __init__(self, status_code, json_data=None, text=""):
                    self.status_code = status_code
                    self._json = json_data
                    self.text = text

                def json(self):
                    return self._json

            def _fake_get(url, params=None, headers=None, timeout=7):
                called_urls.append(url)
                if "xprimehub.rest/wp-json/wp/v2/posts" in url:
                    return _Resp(200, json_data=[{
                        "slug": "download-nashili-2025-hindi-web-series",
                        "link": "https://xprimehub.rest/download-nashili-2025-hindi-web-series/",
                        "title": {"rendered": "Download [18+] Nashili (2025) Hindi RioPlus WEB Series"},
                        "content": {"rendered": (
                            "<p>Full Name: Nashili</p><p>Cast: Various Artist</p>"
                            "<p>Released Year: 2025</p><p>Genre: Erotic, Romance</p><p>Language: Hindi</p>"
                        )},
                        "_embedded": {"wp:featuredmedia": [{"source_url": "https://xprimehub.rest/wp-content/uploads/2025/04/Nashili.png"}]},
                    }])
                if "ottgiri.com/wp-json/wp/v2/posts" in url:
                    return _Resp(200, json_data=[{
                        "slug": "nashili-2025",
                        "link": "https://ottgiri.com/nashili-2025/",
                        "title": {"rendered": "Nashili"},
                        "_embedded": {"wp:featuredmedia": [{"source_url": "https://ottgiri.com/wp-content/uploads/2025/Nashili-alt.webp"}]},
                    }])
                if "ottgiri.com/nashili-2025/" in url:
                    return _Resp(200, text="<div>OTT</div><div>RioPlus</div><p>Nashili is a Hindi web series released in 2025.</p><h3>Casts</h3><div>Riya Sen</div><div>About OTTGiri</div>")
                return _Resp(200, json_data=[])

            ns["requests"] = types.SimpleNamespace(get=_fake_get)
            res = await ns["_batch18_fetch_priority_web_sources"](
                query_variants=["Nashili"],
                movie_name="Nashili",
                movie_year="2025",
                content_type_hint="Web Series",
            )
            self.assertTrue(res["matched"])
            self.assertEqual(called_urls[0], "https://xprimehub.rest/wp-json/wp/v2/posts")
            self.assertEqual(res["primary_source"], "XPrimeHub")
            # XPrimeHub poster wins (NOT overwritten by OTTGiri!)
            self.assertEqual(res["poster_url"], "https://xprimehub.rest/wp-content/uploads/2025/04/Nashili.png")
            # Missing cast & plot cleanly enriched from OTTGiri
            self.assertEqual(res["cast"], "Riya Sen")
            self.assertIn("Nashili is a Hindi web series", res["plot"])

        asyncio.run(_run())

    def test_jalva_platform_and_hinglish_variants_match_xprimehub(self):
        from services.batch18_metadata import (
            _extract_clean_title_from_wp_rendered,
            build_batch18_search_queries,
            reconcile_batch18_identity,
        )

        # Jalva Originals caption line must NOT hijack title as "Jalva"
        rec = reconcile_batch18_identity(
            caption_raw="Jalva Originals\nIs Raat Ki Subah Nahin (2023) Hindi",
            filename_raw="Is.Raat.Ki.Subah.Nahin.2023.S01.Part.1.Jalva.720p.mkv",
        )
        self.assertEqual(rec["title"], "Is Raat Ki Subah Nahin")
        self.assertEqual(rec["platform"], "Jalva")
        self.assertEqual(rec["year"], "2023")
        self.assertEqual(rec["content_type"], "Web Series")

        # Combined Hinglish canonical variant must be generated automatically
        variants = build_batch18_search_queries("Iss Raat Ki Subah Nahin", "Jalva")
        self.assertIn("Is Raat Ki Subha Nahi", variants)

        xprime_post = {
            "slug": "download-is-raat-ki-subha-nahi-2023-season-1-part-2-hindi-jalva-web-series",
            "link": "https://xprimehub.rest/download-is-raat-ki-subha-nahi-2023-season-1-part-2-hindi-jalva-web-series/",
            "title": {
                "rendered": "Download [18+] Is Raat Ki Subha Nahi (2023) S01 Part 2 Hindi Jalva Complete WEB Series 480p | 720p | 1080p WEB-DL"
            },
            "content": {
                "rendered": (
                    "<p><strong>Full Name:</strong> Is Raat Ki Subha Nahi<br/>"
                    "<strong>Cast:</strong> Aayushi Jaiswal, Ashraf Saifi<br/>"
                    "<strong>Language:</strong> Hindi<br/>"
                    "<strong>Released Year:</strong> 2023<br/>"
                    "<strong>Genre:</strong> Erotic, Hot, Romance</p>"
                )
            },
            "_embedded": {
                "wp:featuredmedia": [
                    {"source_url": "https://xprimehub.rest/wp-content/uploads/2023/12/Is-Raat-Ki-Subha-Nahi-1.png"}
                ]
            },
        }

        # Clean title extractor must strip Download/[18+]/year/quality cleanly
        self.assertEqual(
            _extract_clean_title_from_wp_rendered(xprime_post["title"]["rendered"]),
            "Is Raat Ki Subha Nahi",
        )

        # All realistic Hinglish spelling variants must score well above threshold (75)
        for q in (
            "Is Raat Ki Subha Nahi",
            "Is Raat Ki Subah Nahi",
            "Is Raat Ki Subah Nahin",
            "Iss Raat Ki Subah Nahi",
            "Iss Raat Ki Subah Nahin",
        ):
            sc = score_wp_catalog_candidate(xprime_post, q, query_year="2023", platform_hint="Jalva", source_key="xprimehub")
            self.assertGreaterEqual(sc, 100, f"Expected strong match for {q!r}, got {sc}")

        # Unrelated titles and large year mismatches must STILL be strictly rejected
        self.assertLess(
            score_wp_catalog_candidate(xprime_post, "Is Raat Ki Subah Nahin", query_year="1996", source_key="xprimehub"),
            0,
        )
        self.assertLess(
            score_wp_catalog_candidate(xprime_post, "Chawl House", query_year="2023", source_key="xprimehub"),
            0,
        )
        self.assertLess(
            score_wp_catalog_candidate(xprime_post, "Is Ki Kahani", query_year="2023", source_key="xprimehub"),
            0,
        )

        parsed = parse_xprimehub_post(xprime_post, fallback_title="Is Raat Ki Subah Nahin")
        self.assertEqual(parsed["platform"], "Jalva")
        self.assertEqual(parsed["poster_url"], "https://xprimehub.rest/wp-content/uploads/2023/12/Is-Raat-Ki-Subha-Nahi-1.png")


if __name__ == "__main__":
    unittest.main()
