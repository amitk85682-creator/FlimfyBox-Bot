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
        self.assertIn("<b>MAATRUBHUMI (2026)</b>\n━━━━━━━━━━━━━━━\n<blockquote>", caption)
        self.assertNotIn("🎬 <b>MAATRUBHUMI", caption)
        self.assertIn("🎭 <b>Genre:</b> Action • Drama • History", caption)
        self.assertNotIn("🍿 <b>OTT :</b> N/A", caption)
        self.assertNotIn("⏱️ <b>RUNTIME :</b> N/A", caption)
        self.assertIn("🎬 <b>Quality:</b> <code>1080p</code>, <code>720p</code>, <code>480p</code>", caption)
        self.assertIn("🔉 <b>Audio:</b> Hindi", caption)
        self.assertIn("🌟 <b>IMDB/TMDB:</b> ★ Pending</blockquote>", caption)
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
            resolutions="480p | 720p | 1080p | WEB-DL",
            rating="8.4/10",
            imdb_id="tt1361336",
            runtime="1h 41m",
            ott="JioCinema",
        )
        self.assertIn("<a href='https://www.imdb.com/title/tt1361336/'><b>TOM &amp; JERRY &lt;SPECIAL&gt;</b></a>", caption)
        self.assertNotIn("(N/A)", caption)
        self.assertIn("🍿 <b>OTT :</b> JioCinema", caption)
        self.assertIn("⏱️ <b>RUNTIME :</b> 1h 41m", caption)
        self.assertIn("🔉 <b>Audio:</b> Hindi, English", caption)
        self.assertIn("🌟 <b>IMDB/TMDB:</b> 8.4/10", caption)
        self.assertIn("<code>480p</code>, <code>720p</code>, <code>1080p</code>, <code>WEB-DL</code>", caption)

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
        self.assertIn("🔞 <b>MARHAM (2026)</b>", caption)

    def test_note_and_extra_html_support(self):
        caption = self.build_caption(
            title="Pushpa 2",
            year=2024,
            genre="Action, Drama",
            language="Hindi",
            resolutions=["1080p", "720p"],
            rating="8.1",
            note="HD Print Added <Now>",
            extra_html="📺 <b>Watch Online:</b> <a href='https://example.com'>Click Here</a>",
        )
        self.assertIn("✨ <i>HD Print Added &lt;Now&gt;</i>", caption)
        self.assertIn("📺 <b>Watch Online:</b> <a href='https://example.com'>Click Here</a>", caption)

    def test_all_channel_post_handlers_use_option_1_template(self):
        source = Path("main.py").read_text(encoding="utf-8")
        tree = ast.parse(source)
        by_name = {
            node.name: ast.get_source_segment(source, node)
            for node in tree.body
            if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef))
        }
        required_handlers = [
            "post_to_topic_command",
            "handle_admin_poster",
            "process_post_query_album",
            "admin_post_query",
            "_batch18_publish_adult_post",
            "admin_post_18",
        ]
        for fn_name in required_handlers:
            body = by_name.get(fn_name, "")
            self.assertIn(
                "build_cinema_channel_caption(",
                body,
                f"{fn_name} must use build_cinema_channel_caption",
            )
            self.assertNotIn("Download Below", body, f"{fn_name} still has legacy caption")
            self.assertNotIn("iMDB Rating:", body, f"{fn_name} still has legacy caption")
        self.assertGreaterEqual(source.count("build_cinema_channel_caption("), 9)
        self.assertNotIn("👇 Download Below 👇", source)
        self.assertNotIn("iMDB Rating:", source)
        self.assertIn("restore_parse_mode", by_name.get("restore_posts_command", ""))


if __name__ == "__main__":
    unittest.main()

