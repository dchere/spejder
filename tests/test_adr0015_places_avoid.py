"""ADR-0015 use-case tests: Places Avoid clears triage without score penalty (S3)."""

from __future__ import annotations

import tempfile
import unittest

from spejder.db import (
    set_job_applied,
    set_job_interview_stopped,
    set_job_on_interview,
    set_job_viewed,
)
from spejder.tests.adr0015_places_support import (
    flag,
    has_flag,
    insert_job,
    job_pipeline_state,
    job_viewed,
    open_temp_db,
    place_flags,
    place_id,
    set_avoid,
    set_promote,
)


class Adr0015S3PlacesAvoidTest(unittest.TestCase):
    def setUp(self):
        self._tmpdir = tempfile.TemporaryDirectory()
        self.db_path = open_temp_db(self._tmpdir.name)

    def tearDown(self):
        self._tmpdir.cleanup()

    def test_adr0015_s3_success_avoid_yes_views_unviewed_scores_unchanged(self):
        """ADR-0015 S3 Success: Avoid on + Yes bulk-views; scores unchanged by Avoid.

        Then: Avoid is on; those unviewed non-pipeline membership jobs become
        viewed and leave active triage; relevance scores are unchanged by Avoid.
        """
        j1 = insert_job(
            self.db_path, "https://example.com/s3-yes-a", place="AvoidOn", title="A"
        )
        j2 = insert_job(
            self.db_path, "https://example.com/s3-yes-b", place="AvoidOn", title="B"
        )
        set_job_viewed(self.db_path, j2, True)
        before_scores = {
            j1: job_pipeline_state(self.db_path, j1)["relevance_score"],
            j2: job_pipeline_state(self.db_path, j2)["relevance_score"],
        }
        pid = place_id(self.db_path, "AvoidOn")
        result = set_avoid(self.db_path, pid, True, bulk=True)
        self.assertTrue(result["avoid"])
        self.assertTrue(has_flag(place_flags(self.db_path, pid), flag("PLACE_FLAG_AVOID")))
        self.assertEqual(job_viewed(self.db_path, j1), 1)
        self.assertEqual(job_viewed(self.db_path, j2), 1)
        self.assertEqual(
            job_pipeline_state(self.db_path, j1)["relevance_score"],
            before_scores[j1],
            msg="ADR-0015 S3 Success: Avoid must not change relevance scores",
        )
        self.assertEqual(
            job_pipeline_state(self.db_path, j2)["relevance_score"],
            before_scores[j2],
        )

    def test_adr0015_s3_failure_avoid_off_yes_unviews_safe_keeps_pipeline(self):
        """ADR-0015 S3 Failure that matters: Avoid off + Yes unviews safe only.

        Then: Avoid off; safe non-pipeline viewed membership become unviewed;
        Applied / Interview / Stopped stay viewed; Promote and Touched unchanged.
        """
        plain = insert_job(
            self.db_path, "https://example.com/s3-off-p", place="YesOff", title="P"
        )
        applied = insert_job(
            self.db_path, "https://example.com/s3-off-a", place="YesOff", title="A"
        )
        interview = insert_job(
            self.db_path, "https://example.com/s3-off-i", place="YesOff", title="I"
        )
        stopped = insert_job(
            self.db_path, "https://example.com/s3-off-s", place="YesOff", title="S"
        )
        pid = place_id(self.db_path, "YesOff")
        set_promote(self.db_path, pid, True, touch=True)
        set_avoid(self.db_path, pid, True, bulk=True)
        set_job_applied(self.db_path, applied, True)
        set_job_applied(self.db_path, interview, True)
        set_job_on_interview(self.db_path, interview, True)
        set_job_applied(self.db_path, stopped, True)
        set_job_interview_stopped(self.db_path, stopped, True)
        set_promote(self.db_path, pid, True, touch=True)
        flags_before = place_flags(self.db_path, pid)

        result = set_avoid(self.db_path, pid, False, bulk=True)
        self.assertFalse(result["avoid"])
        self.assertEqual(job_viewed(self.db_path, plain), 0)
        for jid in (applied, interview, stopped):
            self.assertEqual(job_viewed(self.db_path, jid), 1)
        flags_after = place_flags(self.db_path, pid)
        self.assertEqual(
            has_flag(flags_after, flag("PLACE_FLAG_PROMOTE")),
            has_flag(flags_before, flag("PLACE_FLAG_PROMOTE")),
        )
        self.assertEqual(
            has_flag(flags_after, flag("PLACE_FLAG_PROMOTE_TOUCHED")),
            has_flag(flags_before, flag("PLACE_FLAG_PROMOTE_TOUCHED")),
        )
        self.assertFalse(has_flag(flags_after, flag("PLACE_FLAG_AVOID")))

    def test_adr0015_s3_no_flips_flag_only_on(self):
        """ADR-0015 S3 (No): Avoid on + No leaves viewed bits unchanged.

        Then: Avoid is on; existing membership viewed bits are unchanged.
        """
        job_id = insert_job(
            self.db_path, "https://example.com/s3-no", place="NoOn"
        )
        self.assertEqual(job_viewed(self.db_path, job_id), 0)
        pid = place_id(self.db_path, "NoOn")
        result = set_avoid(self.db_path, pid, True, bulk=False)
        self.assertTrue(result["avoid"])
        self.assertEqual(job_viewed(self.db_path, job_id), 0)

    def test_adr0015_s3_cancel_leaves_avoid_off_and_viewed(self):
        """ADR-0015 S3 (Cancel): Cancel leaves Avoid off and viewed bits unchanged.

        Then: Avoid stays off; no membership viewed bits change.
        """
        from spejder.tests.adr0015_places_support import apply_place_avoid_dialog

        j1 = insert_job(
            self.db_path, "https://example.com/s3-cancel-a", place="CancelOn", title="A"
        )
        j2 = insert_job(
            self.db_path, "https://example.com/s3-cancel-b", place="CancelOn", title="B"
        )
        set_job_viewed(self.db_path, j2, True)
        before = {
            j1: job_viewed(self.db_path, j1),
            j2: job_viewed(self.db_path, j2),
        }
        pid = place_id(self.db_path, "CancelOn")
        self.assertFalse(
            has_flag(place_flags(self.db_path, pid), flag("PLACE_FLAG_AVOID"))
        )
        # When: operator starts Avoid on and chooses Cancel.
        apply_place_avoid_dialog(self.db_path, pid, avoid=True, choice="cancel")
        self.assertFalse(
            has_flag(place_flags(self.db_path, pid), flag("PLACE_FLAG_AVOID")),
            msg="ADR-0015 S3 (Cancel): Avoid stays off",
        )
        self.assertEqual(
            job_viewed(self.db_path, j1),
            before[j1],
            msg="ADR-0015 S3 (Cancel): membership viewed bits unchanged",
        )
        self.assertEqual(
            job_viewed(self.db_path, j2),
            before[j2],
            msg="ADR-0015 S3 (Cancel): membership viewed bits unchanged",
        )

    def test_adr0015_s3_no_off_flips_flag_only(self):
        """ADR-0015 S3 (No off): Avoid off + No leaves viewed; Promote/Touched intact.

        Then: Avoid is off; existing membership viewed bits are unchanged; Promote
        and Touched are unchanged.
        """
        job_id = insert_job(
            self.db_path, "https://example.com/s3-no-off", place="NoOff"
        )
        pid = place_id(self.db_path, "NoOff")
        set_promote(self.db_path, pid, True, touch=True)
        set_avoid(self.db_path, pid, True, bulk=True)
        viewed_before = job_viewed(self.db_path, job_id)
        flags_before = place_flags(self.db_path, pid)
        result = set_avoid(self.db_path, pid, False, bulk=False)
        self.assertFalse(result["avoid"])
        self.assertEqual(job_viewed(self.db_path, job_id), viewed_before)
        flags_after = place_flags(self.db_path, pid)
        self.assertEqual(
            has_flag(flags_after, flag("PLACE_FLAG_PROMOTE")),
            has_flag(flags_before, flag("PLACE_FLAG_PROMOTE")),
        )
        self.assertEqual(
            has_flag(flags_after, flag("PLACE_FLAG_PROMOTE_TOUCHED")),
            has_flag(flags_before, flag("PLACE_FLAG_PROMOTE_TOUCHED")),
        )

    def test_adr0015_s3_cancel_off_leaves_avoid_on(self):
        """ADR-0015 S3 (Cancel off): Cancel leaves Avoid on and viewed unchanged.

        Then: Avoid stays on; no membership viewed bits change.
        """
        from spejder.tests.adr0015_places_support import apply_place_avoid_dialog

        j1 = insert_job(
            self.db_path, "https://example.com/s3-cancel-off", place="CancelOff"
        )
        j2 = insert_job(
            self.db_path,
            "https://example.com/s3-cancel-off-b",
            place="CancelOff",
            title="B",
        )
        pid = place_id(self.db_path, "CancelOff")
        set_avoid(self.db_path, pid, True, bulk=True)
        set_job_viewed(self.db_path, j2, True)
        before = {
            j1: job_viewed(self.db_path, j1),
            j2: job_viewed(self.db_path, j2),
        }
        self.assertTrue(
            has_flag(place_flags(self.db_path, pid), flag("PLACE_FLAG_AVOID"))
        )
        # When: operator starts Avoid off and chooses Cancel.
        apply_place_avoid_dialog(self.db_path, pid, avoid=False, choice="cancel")
        self.assertTrue(
            has_flag(place_flags(self.db_path, pid), flag("PLACE_FLAG_AVOID")),
            msg="ADR-0015 S3 (Cancel off): Avoid stays on",
        )
        self.assertEqual(
            job_viewed(self.db_path, j1),
            before[j1],
            msg="ADR-0015 S3 (Cancel off): membership viewed bits unchanged",
        )
        self.assertEqual(
            job_viewed(self.db_path, j2),
            before[j2],
            msg="ADR-0015 S3 (Cancel off): membership viewed bits unchanged",
        )

    def test_adr0015_s3_ingest_auto_views_when_avoid(self):
        """ADR-0015 S3 (ingest): new membership for Avoid place is viewed early.

        Then: that job is viewed early (leaves active triage); relevance score is
        unchanged by Avoid.
        """
        insert_job(
            self.db_path, "https://example.com/s3-seed", place="UpsertAvoid"
        )
        pid = place_id(self.db_path, "UpsertAvoid")
        set_avoid(self.db_path, pid, True, bulk=False)
        job_id = insert_job(
            self.db_path,
            "https://example.com/s3-new",
            place="UpsertAvoid",
            title="New Role",
        )
        state = job_pipeline_state(self.db_path, job_id)
        self.assertEqual(
            state["viewed"],
            1,
            msg="ADR-0015 S3 (ingest): Avoid place membership must be viewed early",
        )
        # Avoid itself must not inject a score change on upsert.
        self.assertEqual(state["relevance_score"], 0.0)

    def test_adr0015_s3_no_auto_avoid_on_pipeline_moves(self):
        """ADR-0015 S3 (no auto Avoid): pipeline moves leave Avoid off (manual only).

        Then: Avoid stays off (Avoid remains manual only).
        """
        job_id = insert_job(
            self.db_path, "https://example.com/s3-manual", place="ManualAvoid"
        )
        pid = place_id(self.db_path, "ManualAvoid")
        self.assertFalse(
            has_flag(place_flags(self.db_path, pid), flag("PLACE_FLAG_AVOID"))
        )
        self.assertTrue(set_job_applied(self.db_path, job_id, True))
        self.assertTrue(set_job_on_interview(self.db_path, job_id, True))
        self.assertTrue(set_job_interview_stopped(self.db_path, job_id, True))
        self.assertTrue(set_job_applied(self.db_path, job_id, False))
        self.assertFalse(
            has_flag(place_flags(self.db_path, pid), flag("PLACE_FLAG_AVOID")),
            msg="ADR-0015 S3 (no auto Avoid): Avoid must stay manual only",
        )

    def test_adr0015_s3_conflict_unknown_avoid_stays_off_no_bulk_view(self):
        """ADR-0015 S3 Conflict (unknown): Avoid on unknown stays off.

        Then: Avoid on unknown stays off; those membership jobs are not
        bulk-viewed by Avoid; unknown is not treated as a real Avoid place.
        """
        j1 = insert_job(
            self.db_path,
            "https://example.com/s3-unk-a",
            place="unknown",
            title="Unk A",
        )
        j2 = insert_job(
            self.db_path,
            "https://example.com/s3-unk-b",
            place="unknown",
            title="Unk B",
        )
        self.assertEqual(job_viewed(self.db_path, j1), 0)
        self.assertEqual(job_viewed(self.db_path, j2), 0)
        pid = place_id(self.db_path, "unknown")
        set_avoid(self.db_path, pid, True, bulk=True)
        self.assertFalse(
            has_flag(place_flags(self.db_path, pid), flag("PLACE_FLAG_AVOID")),
            msg="ADR-0015 S3 Conflict (unknown): Avoid on unknown stays off",
        )
        self.assertEqual(
            job_viewed(self.db_path, j1),
            0,
            msg=(
                "ADR-0015 S3 Conflict (unknown): membership jobs are not "
                "bulk-viewed by Avoid"
            ),
        )
        self.assertEqual(
            job_viewed(self.db_path, j2),
            0,
            msg=(
                "ADR-0015 S3 Conflict (unknown): membership jobs are not "
                "bulk-viewed by Avoid"
            ),
        )


if __name__ == "__main__":
    unittest.main()
