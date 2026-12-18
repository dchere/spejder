"""ADR-0015 use-case tests: Places merge/rename (S4), delete (S7), unused prune (S8)."""

from __future__ import annotations

import tempfile
import unittest

from spejder.db.connection import _connect
from spejder.tests.adr0015_places_support import (
    delete_place,
    delete_places,
    flag,
    get_jobs_by_place,
    has_flag,
    insert_job,
    merge_places,
    open_temp_db,
    place_flags,
    place_id,
    place_names,
    rename_place,
    resolve_place,
    run_empty_place_prune,
    set_avoid,
    set_promote,
)


class Adr0015S4PlacesMergeRenameTest(unittest.TestCase):
    def setUp(self):
        self._tmpdir = tempfile.TemporaryDirectory()
        self.db_path = open_temp_db(self._tmpdir.name)

    def tearDown(self):
        self._tmpdir.cleanup()

    def test_adr0015_s4_success_merge_avoid_or_touched_promote_off(self):
        """ADR-0015 S4 Success: merge Avoid OR; Touched Promote-off beats untouched on.

        Then: one survivor; loser aliases and membership resolve to survivor;
        survivor Avoid on (OR); survivor Promote off and Touched on.
        """
        insert_job(self.db_path, "https://example.com/s4-a", place="AlphaTown")
        insert_job(self.db_path, "https://example.com/s4-b", place="BetaTown")
        id_a = place_id(self.db_path, "AlphaTown")
        id_b = place_id(self.db_path, "BetaTown")
        set_avoid(self.db_path, id_a, True, bulk=False)
        set_promote(self.db_path, id_a, False, touch=True)
        set_promote(self.db_path, id_b, True, touch=False)

        result = merge_places(self.db_path, [id_a, id_b], "Merged Town")
        survivor = int(result["survivor_id"])
        flags = place_flags(self.db_path, survivor)
        self.assertTrue(
            has_flag(flags, flag("PLACE_FLAG_AVOID")),
            msg="ADR-0015 S4 Success: survivor Avoid is on (OR)",
        )
        self.assertFalse(
            has_flag(flags, flag("PLACE_FLAG_PROMOTE")),
            msg="ADR-0015 S4 Success: survivor Promote is off",
        )
        self.assertTrue(
            has_flag(flags, flag("PLACE_FLAG_PROMOTE_TOUCHED")),
            msg="ADR-0015 S4 Success: survivor Touched is on",
        )

        # Exactly one survivor catalog row — losers including AlphaTown are gone.
        names = place_names(self.db_path)
        self.assertEqual(
            names,
            {"Merged Town"},
            msg=(
                "ADR-0015 S4 Success: one survivor remains; AlphaTown and BetaTown "
                f"must leave the catalog; got {names!r}"
            ),
        )
        self.assertNotIn("AlphaTown", names)
        self.assertNotIn("BetaTown", names)

        for spelling in ("AlphaTown", "BetaTown", "Merged Town"):
            ref = resolve_place(self.db_path, spelling)
            self.assertTrue(
                ref.catalogued,
                msg=f"ADR-0015 S4 Success: {spelling!r} must still resolve",
            )
            self.assertEqual(
                ref.display_name,
                "Merged Town",
                msg=f"ADR-0015 S4 Success: {spelling!r} must resolve to survivor",
            )
            self.assertEqual(
                int(ref.id),
                survivor,
                msg=f"ADR-0015 S4 Success: {spelling!r} must resolve to survivor id",
            )
            jobs = get_jobs_by_place(self.db_path, spelling)
            self.assertTrue(
                jobs,
                msg=f"ADR-0015 S4 Success: membership must resolve via {spelling!r}",
            )
            self.assertTrue(
                all(j.get("place") == "Merged Town" for j in jobs),
                msg=(
                    f"ADR-0015 S4 Success: membership via {spelling!r} must rewrite "
                    "to survivor display"
                ),
            )

    def test_adr0015_s4_success_rename_keeps_old_alias_and_rewrites_jobs(self):
        """ADR-0015 S4 Success (rename): new display; old spelling still resolves.

        Then: display becomes the new name; old spelling remains an alias that
        still resolves; membership jobs show the new display.
        """
        insert_job(self.db_path, "https://example.com/s4-ren", place="Old Place")
        pid = place_id(self.db_path, "Old Place")
        result = rename_place(self.db_path, pid, "New Place")
        self.assertEqual(result["display_name"], "New Place")
        ref = resolve_place(self.db_path, "Old Place")
        self.assertTrue(ref.catalogued)
        self.assertEqual(ref.display_name, "New Place")
        jobs = get_jobs_by_place(self.db_path, "Old Place")
        self.assertEqual(len(jobs), 1)
        self.assertEqual(jobs[0]["place"], "New Place")

    def test_adr0015_s4_touched_promote_on_survives(self):
        """ADR-0015 S4 (Touched Promote-on): Touched Promote-on beats untouched off.

        Then: survivor Promote on; survivor Touched on.
        """
        insert_job(self.db_path, "https://example.com/s4-tp-a", place="TP_A")
        insert_job(self.db_path, "https://example.com/s4-tp-b", place="TP_B")
        id_a = place_id(self.db_path, "TP_A")
        id_b = place_id(self.db_path, "TP_B")
        set_promote(self.db_path, id_a, True, touch=True)
        set_promote(self.db_path, id_b, False, touch=False)
        survivor = int(merge_places(self.db_path, [id_a, id_b], "TP_Merge")["survivor_id"])
        flags = place_flags(self.db_path, survivor)
        self.assertTrue(has_flag(flags, flag("PLACE_FLAG_PROMOTE")))
        self.assertTrue(has_flag(flags, flag("PLACE_FLAG_PROMOTE_TOUCHED")))

    def test_adr0015_s4_nobody_touched_disagree(self):
        """ADR-0015 S4 (nobody-touched disagree): untouched Promote disagree → on+Touched.

        Then: survivor Promote on; survivor Touched on.
        """
        insert_job(self.db_path, "https://example.com/s4-nd-a", place="ND_A")
        insert_job(self.db_path, "https://example.com/s4-nd-b", place="ND_B")
        id_a = place_id(self.db_path, "ND_A")
        id_b = place_id(self.db_path, "ND_B")
        set_promote(self.db_path, id_a, True, touch=False)
        survivor = int(merge_places(self.db_path, [id_a, id_b], "ND_Merge")["survivor_id"])
        flags = place_flags(self.db_path, survivor)
        self.assertTrue(has_flag(flags, flag("PLACE_FLAG_PROMOTE")))
        self.assertTrue(has_flag(flags, flag("PLACE_FLAG_PROMOTE_TOUCHED")))

    def test_adr0015_s4_nobody_touched_agree_off(self):
        """ADR-0015 S4 (nobody-touched agree off): all untouched Promote-off → both off.

        Then: survivor Promote off; survivor Touched off.
        """
        insert_job(self.db_path, "https://example.com/s4-ao-a", place="AO_A")
        insert_job(self.db_path, "https://example.com/s4-ao-b", place="AO_B")
        id_a = place_id(self.db_path, "AO_A")
        id_b = place_id(self.db_path, "AO_B")
        survivor = int(merge_places(self.db_path, [id_a, id_b], "AO_Merge")["survivor_id"])
        flags = place_flags(self.db_path, survivor)
        self.assertFalse(has_flag(flags, flag("PLACE_FLAG_PROMOTE")))
        self.assertFalse(has_flag(flags, flag("PLACE_FLAG_PROMOTE_TOUCHED")))

    def test_adr0015_s4_nobody_touched_agree_on(self):
        """ADR-0015 S4 (nobody-touched agree on): all untouched Promote-on → on, Touched off.

        Then: survivor Promote on; survivor Touched off.
        """
        insert_job(self.db_path, "https://example.com/s4-an-a", place="AN_A")
        insert_job(self.db_path, "https://example.com/s4-an-b", place="AN_B")
        id_a = place_id(self.db_path, "AN_A")
        id_b = place_id(self.db_path, "AN_B")
        set_promote(self.db_path, id_a, True, touch=False)
        set_promote(self.db_path, id_b, True, touch=False)
        survivor = int(merge_places(self.db_path, [id_a, id_b], "AN_Merge")["survivor_id"])
        flags = place_flags(self.db_path, survivor)
        self.assertTrue(has_flag(flags, flag("PLACE_FLAG_PROMOTE")))
        self.assertFalse(has_flag(flags, flag("PLACE_FLAG_PROMOTE_TOUCHED")))

    def test_adr0015_s4_touched_conflict_ors_among_touched(self):
        """ADR-0015 S4 (Touched conflict): Touched Promote OR among touched only.

        Then: survivor Promote on; survivor Touched on.
        """
        insert_job(self.db_path, "https://example.com/s4-tc-a", place="TC_A")
        insert_job(self.db_path, "https://example.com/s4-tc-b", place="TC_B")
        insert_job(self.db_path, "https://example.com/s4-tc-c", place="TC_C")
        id_a = place_id(self.db_path, "TC_A")
        id_b = place_id(self.db_path, "TC_B")
        id_c = place_id(self.db_path, "TC_C")
        set_promote(self.db_path, id_a, True, touch=True)
        set_promote(self.db_path, id_b, False, touch=True)
        set_promote(self.db_path, id_c, False, touch=False)
        survivor = int(
            merge_places(self.db_path, [id_a, id_b, id_c], "TC_Merge")["survivor_id"]
        )
        flags = place_flags(self.db_path, survivor)
        self.assertTrue(has_flag(flags, flag("PLACE_FLAG_PROMOTE")))
        self.assertTrue(has_flag(flags, flag("PLACE_FLAG_PROMOTE_TOUCHED")))

    def test_adr0015_s4_avoid_all_off_stays_off(self):
        """ADR-0015 S4 (Avoid all off): merge leaves Avoid off.

        Then: survivor Avoid is off.
        """
        insert_job(self.db_path, "https://example.com/s4-aa-a", place="AA_A")
        insert_job(self.db_path, "https://example.com/s4-aa-b", place="AA_B")
        id_a = place_id(self.db_path, "AA_A")
        id_b = place_id(self.db_path, "AA_B")
        set_promote(self.db_path, id_a, True, touch=True)
        survivor = int(merge_places(self.db_path, [id_a, id_b], "AA_Merge")["survivor_id"])
        self.assertFalse(
            has_flag(place_flags(self.db_path, survivor), flag("PLACE_FLAG_AVOID"))
        )

    def test_adr0015_s4_failure_alias_conflict_refuses_without_stealing(self):
        """ADR-0015 S4 Failure that matters: rename/merge into foreign alias refuses.

        Then: action refused with a clear conflict; other place’s identity is not
        stolen; membership and aliases of the source places are unchanged.
        """
        insert_job(self.db_path, "https://example.com/s4-cf-a", place="AlphaPlace")
        insert_job(self.db_path, "https://example.com/s4-cf-b", place="BetaPlace")
        insert_job(self.db_path, "https://example.com/s4-cf-c", place="GammaPlace")
        id_a = place_id(self.db_path, "AlphaPlace")
        id_b = place_id(self.db_path, "BetaPlace")
        id_c = place_id(self.db_path, "GammaPlace")

        with self.assertRaises(ValueError) as ctx:
            rename_place(self.db_path, id_a, "BetaPlace")
        self.assertRegex(
            str(ctx.exception),
            r"(?i)already used|merge",
            msg="ADR-0015 S4 Failure: rename conflict must be clear",
        )
        self.assertEqual(resolve_place(self.db_path, "AlphaPlace").display_name, "AlphaPlace")
        self.assertEqual(resolve_place(self.db_path, "BetaPlace").display_name, "BetaPlace")
        self.assertEqual(get_jobs_by_place(self.db_path, "AlphaPlace")[0]["place"], "AlphaPlace")

        with self.assertRaises(ValueError) as ctx2:
            merge_places(self.db_path, [id_a, id_b], "GammaPlace")
        self.assertRegex(
            str(ctx2.exception),
            r"(?i)already used|merge",
            msg="ADR-0015 S4 Failure: merge conflict must be clear",
        )
        self.assertEqual(resolve_place(self.db_path, "GammaPlace").id, id_c)
        self.assertEqual(resolve_place(self.db_path, "AlphaPlace").id, id_a)
        self.assertEqual(resolve_place(self.db_path, "BetaPlace").id, id_b)


class Adr0015S7PlacesDeleteTest(unittest.TestCase):
    def setUp(self):
        self._tmpdir = tempfile.TemporaryDirectory()
        self.db_path = open_temp_db(self._tmpdir.name)

    def tearDown(self):
        self._tmpdir.cleanup()

    def test_adr0015_s7_success_delete_cascades_catalog_aliases_and_jobs(self):
        """ADR-0015 S7 Success: delete cascades catalog row, aliases, membership jobs.

        Then: catalog row and aliases gone; membership jobs removed; Places no
        longer lists that place.
        """
        job_id = insert_job(
            self.db_path, "https://example.com/s7-del", place="DoomedPlace"
        )
        pid = place_id(self.db_path, "DoomedPlace")
        rename_place(self.db_path, pid, "Doomed Renamed")
        result = delete_place(self.db_path, pid)
        self.assertFalse(result.get("already_gone", False))
        self.assertGreaterEqual(int(result.get("jobs_deleted", 0)), 1)
        self.assertNotIn("Doomed Renamed", place_names(self.db_path))
        self.assertNotIn("DoomedPlace", place_names(self.db_path))
        conn = _connect(self.db_path)
        try:
            cur = conn.cursor()
            cur.execute("SELECT 1 FROM jobs WHERE id=?", (job_id,))
            self.assertIsNone(cur.fetchone())
        finally:
            conn.close()
        ref = resolve_place(self.db_path, "DoomedPlace")
        self.assertFalse(ref.catalogued)

    def test_adr0015_s7_failure_already_gone_is_soft(self):
        """ADR-0015 S7 Failure that matters: already-gone delete is soft.

        Then: delete completes as soft already-gone (no hard failure); no catalog
        row is created for that id; other places remain unchanged.
        """
        insert_job(self.db_path, "https://example.com/s7-keep", place="KeptPlace")
        kept_id = place_id(self.db_path, "KeptPlace")
        gone_id = 424242
        result = delete_place(self.db_path, gone_id)
        self.assertTrue(
            result.get("already_gone"),
            msg="ADR-0015 S7 Failure: already-gone must be soft, not a hard failure",
        )
        self.assertEqual(int(result.get("jobs_deleted", 0)), 0)
        self.assertIn("KeptPlace", place_names(self.db_path))
        self.assertEqual(place_id(self.db_path, "KeptPlace"), kept_id)
        # No catalog row invented for the already-gone id.
        conn = _connect(self.db_path)
        try:
            cur = conn.cursor()
            cur.execute("SELECT 1 FROM places WHERE id=?", (gone_id,))
            self.assertIsNone(cur.fetchone())
        finally:
            conn.close()

        batch = delete_places(self.db_path, [gone_id])
        self.assertIn(gone_id, batch.get("already_gone_ids", [gone_id]))
        self.assertIn("KeptPlace", place_names(self.db_path))
        self.assertEqual(place_id(self.db_path, "KeptPlace"), kept_id)


class Adr0015S8UnusedPlaceCleanupTest(unittest.TestCase):
    def setUp(self):
        self._tmpdir = tempfile.TemporaryDirectory()
        self.db_path = open_temp_db(self._tmpdir.name)

    def tearDown(self):
        self._tmpdir.cleanup()

    def _insert_empty_place(self, display_name: str) -> int:
        from spejder.tests.adr0015_places_support import require_db

        ensure = require_db("ensure_place_for_raw")
        pid = ensure(self.db_path, display_name)
        self.assertIsNotNone(pid)
        # Strip membership if ensure also needed a job — insert empty via raw ensure.
        conn = _connect(self.db_path)
        try:
            cur = conn.cursor()
            cur.execute("UPDATE jobs SET place='' WHERE place=?", (display_name,))
            conn.commit()
        finally:
            conn.close()
        return int(pid)

    def test_adr0015_s8_success_prunes_zero_membership_keeps_others(self):
        """ADR-0015 S8 Success: zero-membership place pruned; membership kept.

        Then: zero-membership place and its aliases are gone; place with
        membership remains listed.
        """
        empty_id = self._insert_empty_place("EmptyPlace")
        insert_job(self.db_path, "https://example.com/s8-kept", place="KeptPlace")
        place_id(self.db_path, "KeptPlace")

        pruned = run_empty_place_prune(self.db_path)
        self.assertIn(empty_id, pruned)
        names = place_names(self.db_path)
        self.assertNotIn("EmptyPlace", names)
        self.assertIn("KeptPlace", names)

    def test_adr0015_s8_failure_membership_place_survives_prune(self):
        """ADR-0015 S8 Failure that matters: membership place is kept; jobs unchanged.

        Then: that place remains in the catalog; membership jobs are unchanged.
        """
        job_id = insert_job(
            self.db_path, "https://example.com/s8-stay", place="StayPlace"
        )
        pid = place_id(self.db_path, "StayPlace")
        before = get_jobs_by_place(self.db_path, "StayPlace")
        pruned = run_empty_place_prune(self.db_path)
        self.assertNotIn(pid, pruned)
        self.assertIn("StayPlace", place_names(self.db_path))
        after = get_jobs_by_place(self.db_path, "StayPlace")
        self.assertEqual(len(after), len(before))
        self.assertEqual(after[0]["id"], job_id)


if __name__ == "__main__":
    unittest.main()
