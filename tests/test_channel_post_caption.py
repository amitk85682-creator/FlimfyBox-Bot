import ast
import re
import unittest
from html import escape as html_escape
from pathlib import Path


def _load_caption_builder():
    source = Path("main.py").read_text(encoding="utf-8")
    tree = ast.parse(source)
    for node in tree.body:
        if isinstance(node, ast.FunctionDef) and node.name == "build_cinema_channel_caption":
            segment = ast.get_source_segment(source, node)
            namespace = {
                "html_escape": html_escape,
                "re": re,
                "UPDATE_CHANNEL_URL": "https://t.me/FlimfyBoxBackUp",
            }
            exec(segment, namespace)
            return namespace["build_cinema_channel_caption"]
    raise AssertionError("build_cinema_channel_caption not found in main.py")


class ChannelPostCaptionTests(unittest.TestCase):
    def setUp(self):
        self.build_caption = _load_caption_builder()

    def test_option_1_format_for_maatrubhumi_with_na_rating(self):
        caption = self.build_caption(
            title="Maatrubhumi",
            year=2026,
            genre="Action, Drama, History",
            language="Hindi",
            resolutions=["1080p", "720p", "480p"],
            rating="N/A",
        )
        self.assertTrue(caption.startswith("<blockquote>"))
        self.assertTrue(caption.endswith("</blockquote>"))
        self.assertIn("🎬 <b>MAATRUBHUMI</b> <code>(2026)</code>", caption)
        self.assertIn("✦ <b>Genre:</b> Action • Drama • History", caption)
        self.assertIn("✦ <b>Audio:</b> Hindi", caption)
        self.assertIn(
            "✦ <b>Quality:</b> <code>1080p</code> • <code>720p</code> • <code>480p</code> <i>(V2 HQ-HDTC)</i>",
            caption,
        )
        self.assertIn("✦ <b>IMDb:</b> ★ Pending", caption)
        self.assertNotIn("N/A/10", caption)
        self.assertIn("<a href='https://t.me/FlimfyBoxBackUp'>Join FlimfyBox Backup</a>", caption)
        self.assertIn("<b>⬇ Tap below to download</b>", caption)
        self.assertLess(len(caption), 1024)

    def test_valid_imdb_rating_and_html_escaping(self):
        caption = self.build_caption(
            title="Tom & Jerry <Special>",
            year="N/A",
            genre="Animation, Comedy",
            language="Hindi + English",
            resolutions="1080p | 720p",
            rating="8.4/10",
        )
        self.assertIn("🎬 <b>TOM &amp; JERRY &lt;SPECIAL&gt;</b>\n\n", caption)
        self.assertNotIn("(N/A)", caption)
        self.assertIn("✦ <b>IMDb:</b> ★ 8.4/10", caption)
        self.assertIn("<code>1080p</code> • <code>720p</code>", caption)

    def test_adult_icon_override(self):
        caption = self.build_caption(
            title="Marham",
            year=2026,
            genre="Romance, Drama",
            language="Hindi",
            resolutions=["1080p", "720p"],
            rating=None,
            icon="🔞",
        )
        self.assertIn("🔞 <b>MARHAM</b> <code>(2026)</code>", caption)


if __name__ == "__main__":
    unittest.main()
