"""Regression tests for /batch18 promo caption pollution and ADULT_CHANNEL_ID target resolution."""

import ast
import os
import pathlib
import unittest

from services.batch18_automation import Batch18Collector, build_batch18_title_groups
from services.batch18_metadata import (
    is_generic_channel_or_junk_title,
    parse_batch18_text,
    reconcile_batch18_identity,
)


def _load_adult_channel_helpers():
    """Load _resolve_adult_channel_target and _adult_channel_id_candidates directly from main.py."""
    main_path = pathlib.Path(__file__).resolve().parent.parent / "main.py"
    source = main_path.read_text(encoding="utf-8")
    tree = ast.parse(source)
    wanted = {"_resolve_adult_channel_target", "_adult_channel_id_candidates"}
    selected = [
        node for node in tree.body
        if isinstance(node, ast.FunctionDef) and node.name in wanted
    ]
    assert len(selected) == len(wanted), f"Expected {wanted}, found {[n.name for n in selected]}"
    mod = ast.Module(body=selected, type_ignores=[])
    ns = {"os": os}
    exec(compile(mod, str(main_path), "exec"), ns)
    return ns["_resolve_adult_channel_target"], ns["_adult_channel_id_candidates"]


_resolve_adult_channel_target, _adult_channel_id_candidates = _load_adult_channel_helpers()


class Batch18PromoCaptionRegressionTest(unittest.TestCase):
    def test_promo_credit_and_broken_html_titles_are_rejected_as_junk(self):
        for junk in (
            "BY RMG",
            "b MUST JOIN CHANNELS",
            "MUST JOIN CHANNELS",
            "ADULT CHANNEL",
            "NEW MOVIES",
            "Uploaded by RMG",
        ):
            self.assertTrue(is_generic_channel_or_junk_title(junk), f"Expected junk: {junk!r}")

    def test_exact_forwarded_unrated_captions_parse_cleanly_without_promo_pollution(self):
        cases = [
            (
                "[@RMGBACKUP] [] Marham (2026) S01P01 720p HDRip Hindi UNRATED S.mkv[@UNRATEDPRIMES]\n"
                "           \n"
                "          ♨️BY RMG🥂\n"
                "★━━━━━━━━━━━━━━★",
                "Marham (2026) S01P01 720p HDRip Hindi UNRATED S.mkv",
                "Marham",
                "2026",
            ),
            (
                "[@RMGBACKUP] [] London Dreams (2025) S01P01 720p HEVC HDRip UNR.mkv[@UNRATEDPRIMES]\n"
                "           \n"
                "          ♨️BY RMG🥂\n"
                "★━━━━━━━━━━━━━━★",
                "London Dreams (2025) S01P01 720p HEVC HDRip UNR.mkv",
                "London Dreams",
                "2025",
            ),
            (
                "[@RMGBACKUP] Bholi-Bhali-(2026)-Hindi-Season-1-Episodes-1-To-2-UNRATED-WE.mp4[@UNRATEDPRIMES]\n\n"
                "b>♨️MUST JOIN CHANNELS🧚‍♀\n"
                "★━━━━━━━━━━━━━━★\n"
                "☣️NEW MOVIES 🎬🎦💥 https://t.me/+-p-xtJnk0M9lMjQ1\n\n"
                "🥰ADULT CHANNEL🤡🔞\n"
                "https://t.me/+LaZxYF16CcAzYjU1",
                "Bholi-Bhali-(2026)-Hindi-Season-1-Episodes-1-To-2-UNRATED-WE.mp4",
                "Bholi Bhali",
                "2026",
            ),
            (
                "[@RMGBACKUP] Lipistic-(2026)-Hindi-Season-1-Part-1-Atrangii-WEB-Series4.mp4[@UNRATEDPRIMES]\n"
                "           \n"
                "          ♨️BY RMG🥂\n"
                "★━━━━━━━━━━━━━━★",
                "Lipistic-(2026)-Hindi-Season-1-Part-1-Atrangii-WEB-Series4.mp4",
                "Lipistic",
                "2026",
            ),
            (
                "[@RMGBACKUP] Behind-The-Face-(2026)-Hindi-Season-1-Part-1-(EP1-To-2)-9Red.mp4[@UNRATEDPRIMES]\n"
                "           \n"
                "          ♨️BY RMG🥂\n"
                "★━━━━━━━━━━━━━━★",
                "Behind-The-Face-(2026)-Hindi-Season-1-Part-1-(EP1-To-2)-9Red.mp4",
                "Behind The Face",
                "2026",
            ),
        ]

        for caption, filename, expected_title, expected_year in cases:
            parsed_caption = parse_batch18_text(caption)
            self.assertEqual(parsed_caption["title"], expected_title)
            self.assertEqual(parsed_caption["year"], expected_year)
            self.assertEqual(parsed_caption["content_type"], "Web Series")

            reconciled = reconcile_batch18_identity(
                caption_raw=caption,
                filename_raw=filename,
                forward_title="Unrated webseries",
            )
            self.assertEqual(reconciled["title"], expected_title)
            self.assertEqual(reconciled["year"], expected_year)
            self.assertEqual(reconciled["content_type"], "Web Series")
            self.assertFalse(reconciled["needs_ai_reconcile"])

    def test_collector_and_grouping_keep_all_five_titles_clean(self):
        collector = Batch18Collector()
        samples = [
            (
                "u1",
                "Marham (2026) S01P01 720p HDRip Hindi UNRATED S.mkv",
                "[@RMGBACKUP] [] Marham (2026) S01P01 720p HDRip Hindi UNRATED S.mkv[@UNRATEDPRIMES]\n\n♨️BY RMG🥂\n★━━━━━━━━━━━━━━★",
                101,
            ),
            (
                "u2",
                "Marham (2026) S01P02 1080p HDRip Hindi UNRATED .mkv",
                "[@RMGBACKUP] [] Marham (2026) S01P02 1080p HDRip Hindi UNRATED .mkv[@UNRATEDPRIMES]\n\n♨️BY RMG🥂\n★━━━━━━━━━━━━━━★",
                102,
            ),
            (
                "u3",
                "London Dreams (2025) S01P01 720p HEVC HDRip UNR.mkv",
                "[@RMGBACKUP] [] London Dreams (2025) S01P01 720p HEVC HDRip UNR.mkv[@UNRATEDPRIMES]\n\n♨️BY RMG🥂\n★━━━━━━━━━━━━━━★",
                103,
            ),
            (
                "u4",
                "Bholi-Bhali-(2026)-Hindi-Season-1-Episodes-1-To-2-UNRATED-WE.mp4",
                "[@RMGBACKUP] Bholi-Bhali-(2026)-Hindi-Season-1-Episodes-1-To-2-UNRATED-WE.mp4[@UNRATEDPRIMES]\n\nb>♨️MUST JOIN CHANNELS🧚‍♀\n★━━━━━━━━━━━━━━★\n☣️NEW MOVIES https://t.me/+abc",
                104,
            ),
            (
                "u5",
                "Lipistic-(2026)-Hindi-Season-1-Part-1-Atrangii-WEB-Series4.mp4",
                "[@RMGBACKUP] Lipistic-(2026)-Hindi-Season-1-Part-1-Atrangii-WEB-Series4.mp4[@UNRATEDPRIMES]\n\n♨️BY RMG🥂\n★━━━━━━━━━━━━━━★",
                105,
            ),
            (
                "u6",
                "Behind-The-Face-(2026)-Hindi-Season-1-Part-1-(EP1-To-2)-9Red.mp4",
                "[@RMGBACKUP] Behind-The-Face-(2026)-Hindi-Season-1-Part-1-(EP1-To-2)-9Red.mp4[@UNRATEDPRIMES]\n\n♨️BY RMG🥂\n★━━━━━━━━━━━━━━★",
                106,
            ),
        ]

        for uid, fname, caption, sz in samples:
            res = collector.add_file(
                file_id=f"fid_{uid}",
                file_unique_id=uid,
                file_name=fname,
                file_size=sz * 1_000_000,
                caption=caption,
                forward_title="Unrated webseries",
            )
            self.assertTrue(res.accepted)

        groups = build_batch18_title_groups(collector.records)
        titles_and_years = [(g["title"], g["year"]) for g in groups]
        self.assertEqual(
            titles_and_years,
            [
                ("Marham", "2026"),
                ("London Dreams", "2025"),
                ("Bholi Bhali", "2026"),
                ("Lipistic", "2026"),
                ("Behind The Face", "2026"),
            ],
        )


class AdultChannelTargetResolutionTest(unittest.TestCase):
    def setUp(self):
        self._orig = os.environ.get("ADULT_CHANNEL_ID")

    def tearDown(self):
        if self._orig is None:
            os.environ.pop("ADULT_CHANNEL_ID", None)
        else:
            os.environ["ADULT_CHANNEL_ID"] = self._orig

    def test_resolve_handles_quotes_spaces_username_and_invalid(self):
        os.environ.pop("ADULT_CHANNEL_ID", None)
        target, display, err = _resolve_adult_channel_target()
        self.assertIsNone(target)
        self.assertIn("not configured", err)

        os.environ["ADULT_CHANNEL_ID"] = '  "-1002345678901"  '
        target, display, err = _resolve_adult_channel_target()
        self.assertEqual(target, -1002345678901)
        self.assertEqual(display, "-1002345678901")
        self.assertEqual(err, "")

        os.environ["ADULT_CHANNEL_ID"] = " '@MyAdultChannel' "
        target, display, err = _resolve_adult_channel_target()
        self.assertEqual(target, "@MyAdultChannel")
        self.assertEqual(display, "@MyAdultChannel")
        self.assertEqual(err, "")

        os.environ["ADULT_CHANNEL_ID"] = "not-a-channel-id"
        target, display, err = _resolve_adult_channel_target()
        self.assertIsNone(target)
        self.assertIn("invalid", err)

    def test_candidates_add_minus_100_fallback_when_prefix_missing(self):
        self.assertEqual(_adult_channel_id_candidates(-1002345678901), [-1002345678901])
        self.assertEqual(
            _adult_channel_id_candidates(2345678901),
            [2345678901, -1002345678901],
        )
        self.assertEqual(
            _adult_channel_id_candidates(-2345678901),
            [-2345678901, -1002345678901],
        )
        self.assertEqual(_adult_channel_id_candidates("@MyAdultChannel"), ["@MyAdultChannel"])


if __name__ == "__main__":
    unittest.main()
