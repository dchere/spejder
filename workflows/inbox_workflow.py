from __future__ import annotations

from spejder.core import DEFAULT_PROFILE_PATH, load_runtime_profile, save_profile
from spejder.db import ensure_db, get_jobs_for_description_triage, get_relevant_jobs
from spejder.extractors.skill_extractor import (
    _ensure_skill_pattern_seed_migration,
    _learn_skill_patterns_from_positions,
)
from spejder.jobs import ingest_docs_to_db
from spejder.llm import LocalLLM
from spejder.parsers import email_parser
from spejder.parsers.state_of_denmark_portal import runtime_membership_auth
from spejder.workflows.company_catalog import run_empty_company_prune
from spejder.workflows.deduplication import (
    run_cross_source_dedupe,
    run_merge_after_skills_place_pass,
)
from spejder.workflows.inbox_report import (
    summarize_relevant_jobs_for_inbox,
    write_inbox_dashboard_report,
)
from spejder.workflows.ingest_utils import (
    default_parse_quarantine_path,
    delete_processed_inbox_files,
    log_ingest_parse_outcomes,
    print_ingest_file_stats,
    quarantine_unparsed_inbox_files,
)
from spejder.workflows.job_enrichment import (
    _generate_missing_descriptions_for_ingest,
    make_translate_job_entry_for_storage,
    materialize_relevant_and_applied_skills,
)
from spejder.workflows.place_catalog import run_empty_place_prune
from spejder.workflows.portal_sync import (
    sync_itday_portal,
    sync_state_of_denmark_portal,
)
from spejder.workflows.profile_learning import run_profile_keyword_learning
from spejder.workflows.skill_hygiene import run_skill_hygiene_stages
from spejder.workflows.sync_log import (
    IngestProgressTracker,
    SyncRunLog,
    default_sync_log_path,
    should_emit_ingest_progress,
)


def process_inbox(inbox: str = None, db: str = None, profile: str = None, model: str = "", report_dir: str = None, limit: int = 0, max_tokens: int = 220, max_input_chars: int = None, prune_irrelevant: bool = False, verbose: bool = False):
    profile_path = profile or DEFAULT_PROFILE_PATH
    profile = load_runtime_profile(profile_path)
    inbox = inbox or profile.default_inbox or "./inbox"
    db_path = db or profile.default_db or "./jobs.db"
    report_dir = report_dir or profile.default_report_dir or "./outbox"
    model_path = model or profile.default_model or ""
    max_input_chars = (
        max_input_chars
        if max_input_chars is not None
        else int(profile.max_input_chars or 4500)
    )

    sync_log = SyncRunLog.open(default_sync_log_path(report_dir))
    sync_log.run_start(source="process_inbox")
    run_status = "failed"
    run_message = ""

    try:
        docs = email_parser.load_files(inbox)

        ensure_db(db_path)
        _ensure_skill_pattern_seed_migration(db_path, profile_path)
        text_translation_cache: dict[str, str] = {}

        title_translation_cache: dict[str, str] = {}
        entry_transform = make_translate_job_entry_for_storage(
            profile, text_translation_cache, title_translation_cache
        )
        portal_enabled = profile.itday_portal_sync_enabled
        if portal_enabled:
            sync_log.stage_start("portal", "Checking IT-DAY job portal")
        portal_stats = sync_itday_portal(
            db_path,
            entry_transform=entry_transform,
            enabled=portal_enabled,
        )
        sod_enabled = profile.state_of_denmark_portal_sync_enabled
        if sod_enabled:
            sync_log.stage_start("portal", "Checking State of Denmark job portal")
        sod_stats = sync_state_of_denmark_portal(
            db_path,
            entry_transform=entry_transform,
            enabled=sod_enabled,
            membership_auth=runtime_membership_auth(),
        )
        portal_inserted_new = int(portal_stats.get("inserted_new", 0) or 0) + int(
            sod_stats.get("inserted_new", 0) or 0
        )
        if portal_inserted_new > 0:
            sync_log.stage_start("portal_dedupe", "Deduplicating portal positions")
            run_cross_source_dedupe(
                db_path,
                log_prefix="process-inbox: post-portal dedupe",
            )
        missing_descriptions = get_jobs_for_description_triage(
            db_path,
            limit=1,
        )
        has_missing_descriptions = bool(missing_descriptions)
        if (
            not docs
            and portal_inserted_new == 0
            and not has_missing_descriptions
        ):
            print("No documents found in inbox:", inbox)
            sync_log.pipeline_end(status="skipped", message="Nothing to process")
            run_status = "skipped"
            return

        llm = LocalLLM(model_path=model_path, n_ctx=int(profile.n_ctx), verbose=bool(verbose)) if model_path else None
        if not llm:
            raise SystemExit("Model init: model is required for process-inbox")

        sync_log.stage_start("ingest", f"Ingesting {len(docs)} inbox file(s)")
        ingest_file_count = len(docs)
        ingest_progress = IngestProgressTracker()
        _ingest_last_eta_s: dict[str, float | None] = {"eta_s": None}

        from spejder.workflows.progress_eta import (
            DESCRIPTIONS_STAGE_MESSAGE,
            SKILLS_STAGE_MESSAGE,
            descriptions_eta_store_path,
            format_duration,
            ingest_eta_store_path,
            skills_eta_store_path,
        )

        def _emit_ingest_progress(
            processed: int,
            inserted_new: int,
            skipped_existing: int,
            eta_s: float | None = None,
        ) -> None:
            metrics: dict = {
                "inserted": inserted_new,
                "skipped_existing": skipped_existing,
                "files": ingest_file_count,
            }
            if eta_s is not None:
                metrics["eta_s"] = float(eta_s)
                metrics["eta"] = format_duration(eta_s)
            sync_log.progress(
                "ingest",
                checked=processed,
                total=0,
                **metrics,
            )

        def _on_ingest_progress(
            processed: int,
            inserted_new: int,
            skipped_existing: int,
            eta_s: float | None = None,
        ):
            # Job counts (not files); total=0 skips pct. Tick on insert change or milestone.
            # ETA is independent (per-position upsert samples).
            # Always assign (incl. None) so completion clears a stale pre-finish ETA.
            # Clear-only ticks (same counts, eta→None) also emit and advance the
            # tracker so needs_final does not duplicate the clear line.
            prev_eta = _ingest_last_eta_s["eta_s"]
            _ingest_last_eta_s["eta_s"] = eta_s
            if not should_emit_ingest_progress(
                ingest_progress, processed, inserted_new, prev_eta, eta_s
            ):
                return
            _emit_ingest_progress(
                processed,
                inserted_new,
                skipped_existing,
                eta_s=_ingest_last_eta_s["eta_s"],
            )

        ingest_stats = ingest_docs_to_db(
            db_path,
            docs,
            entry_transform=entry_transform,
            runtime_profile=profile,
            llm=llm,
            on_progress=_on_ingest_progress if docs else None,
            eta_store_path=ingest_eta_store_path(db_path) if docs else None,
        )
        final_processed = int(ingest_stats.get("processed", 0) or 0)
        if docs and ingest_progress.needs_final(final_processed):
            _emit_ingest_progress(
                final_processed,
                int(ingest_stats.get("inserted_new", 0) or 0),
                int(ingest_stats.get("skipped_existing", 0) or 0),
                eta_s=_ingest_last_eta_s["eta_s"],
            )
            ingest_progress.last_processed = final_processed
        print(
            "Ingestion done: "
            f"processed={ingest_stats.get('processed', 0)}, "
            f"inserted_new={ingest_stats.get('inserted_new', 0)}, "
            f"skipped_existing={ingest_stats.get('skipped_existing', 0)} "
            f"into DB: {db_path}"
        )
        print_ingest_file_stats(ingest_stats)
        logged = log_ingest_parse_outcomes(sync_log, ingest_stats)
        if logged:
            print(f"Ingest parse outcomes logged: {logged} non-ok file(s)")
        sync_log.stage_start("cleanup", "Cleaning up processed inbox files")
        delete_stats = delete_processed_inbox_files(ingest_stats, inbox_root=inbox)
        print(
            "Inbox cleanup: "
            f"eligible={delete_stats.get('eligible', 0)}, "
            f"deleted={delete_stats.get('deleted', 0)}, "
            f"missing={delete_stats.get('missing', 0)}, "
            f"failed={delete_stats.get('failed', 0)}"
        )
        quarantine_dir = default_parse_quarantine_path(report_dir)
        quarantine_stats = quarantine_unparsed_inbox_files(
            ingest_stats,
            inbox_root=inbox,
            quarantine_dir=quarantine_dir,
        )
        print(
            "Inbox parse quarantine: "
            f"eligible={quarantine_stats.get('eligible', 0)}, "
            f"moved={quarantine_stats.get('moved', 0)}, "
            f"missing={quarantine_stats.get('missing', 0)}, "
            f"failed={quarantine_stats.get('failed', 0)} "
            f"dir={quarantine_dir}"
        )
        if quarantine_stats.get("moved", 0):
            sync_log.note(
                "parse_quarantine",
                stage="cleanup",
                moved=int(quarantine_stats.get("moved", 0) or 0),
                eligible=int(quarantine_stats.get("eligible", 0) or 0),
                dir=quarantine_dir,
            )

        sync_log.stage_start("descriptions", DESCRIPTIONS_STAGE_MESSAGE)

        def _on_desc_progress(
            checked: int,
            total: int,
            updated: int,
            eta_s: float | None = None,
        ) -> None:
            metrics: dict = {"updated": updated}
            if eta_s is not None:
                metrics["eta_s"] = float(eta_s)
                metrics["eta"] = format_duration(eta_s)
            sync_log.progress(
                "descriptions", checked=checked, total=total, **metrics
            )

        desc_updated, desc_skipped = _generate_missing_descriptions_for_ingest(
            db_path,
            llm=llm,
            runtime_profile=profile,
            allow_empty=False,
            progress=False,
            on_progress=_on_desc_progress,
            eta_store_path=descriptions_eta_store_path(db_path),
        )
        print(f"Descriptions generated during ingest: updated={desc_updated}, skipped={desc_skipped}")

        sync_log.stage_start("skills", SKILLS_STAGE_MESSAGE)

        def _on_skills_progress(
            checked: int,
            total: int,
            updated: int,
            eta_s: float | None = None,
        ) -> None:
            metrics: dict = {"updated": updated}
            if eta_s is not None:
                metrics["eta_s"] = float(eta_s)
                metrics["eta"] = format_duration(eta_s)
            sync_log.progress("skills", checked=checked, total=total, **metrics)

        materialize_relevant_and_applied_skills(
            db_path,
            llm=llm,
            runtime_profile=profile,
            rescore=True,
            skip_cached=True,
            progress_label="",
            on_progress=_on_skills_progress,
            eta_store_path=skills_eta_store_path(db_path),
        )
        run_merge_after_skills_place_pass(
            db_path,
            log_prefix="process-inbox: post-skills place merge",
        )

        relevant_jobs = get_relevant_jobs(db_path, limit=limit)
        print(f"Relevant after skill scoring: {len(relevant_jobs)}")

        sync_log.stage_start("patterns", "Learning skill patterns")

        def _on_patterns_progress(checked: int, total: int) -> None:
            sync_log.progress("patterns", checked=checked, total=total)

        skill_learning = _learn_skill_patterns_from_positions(
            db_path,
            runtime_profile=profile,
            llm=llm,
            progress=False,
            on_progress=_on_patterns_progress,
        )
        print(
            "Skill pattern learning: "
            f"considered={skill_learning.get('considered_positions', 0)}, "
            f"new_patterns={skill_learning.get('new_skill_patterns', 0)}, "
            f"total_patterns={skill_learning.get('total_known_skill_patterns', 0)}"
        )

        hygiene = run_skill_hygiene_stages(
            db_path,
            profile,
            on_stage=sync_log.stage_start,
        )
        blocked_cleanup = hygiene.blocked_cleanup
        print(
            "process-inbox: blocked-skills cleanup "
            f"(processed={blocked_cleanup.get('skills_processed', 0)}, "
            f"links_deleted={blocked_cleanup.get('job_skill_links_deleted', 0)}, "
            f"patterns_deleted={blocked_cleanup.get('skill_rows_deleted', 0)}, "
            f"affected_jobs={len(blocked_cleanup.get('affected_job_ids', []))})"
        )
        if hygiene.blocked_rescored:
            print(
                f"process-inbox: rescored blocked-skill jobs ({hygiene.blocked_rescored})"
            )

        stale_cleanup = hygiene.stale_cleanup
        print(
            "process-inbox: stale-skills cleanup "
            f"(deleted={stale_cleanup.get('skills_deleted', 0)}, "
            f"links_deleted={stale_cleanup.get('job_skill_links_deleted', 0)}, "
            f"patterns_deleted={stale_cleanup.get('skill_rows_deleted', 0)}, "
            f"affected_jobs={len(stale_cleanup.get('affected_job_ids', []))})"
        )
        if hygiene.stale_rescored:
            print(f"process-inbox: rescored stale-skill jobs ({hygiene.stale_rescored})")

        print(
            "process-inbox: bad-cloud threshold recalibrated "
            f"(threshold={hygiene.new_threshold}, changed={hygiene.threshold_changed})"
        )
        cloud_stats = hygiene.cloud_stats
        if cloud_stats.get("seeded") or cloud_stats.get("pruned"):
            print(
                "process-inbox: bad cloud initialized "
                f"(seeded={cloud_stats.get('seeded')}, "
                f"ngram_keys={cloud_stats.get('ngram_keys_upserted', 0)}, "
                f"pruned={len(cloud_stats.get('pruned', []))})"
            )
        if hygiene.profile_dirty:
            save_profile(profile, profile_path)

        learning = run_profile_keyword_learning(
            db_path,
            profile_path,
            on_stage=sync_log.stage_start,
        )
        learning_info = learning.learning_info
        print(
            "Profile learning: "
            f"labeled={learning_info.get('labeled_count', 0)}, "
            f"include={learning_info.get('learned_include_count', 0)}, "
            f"exclude={learning_info.get('learned_exclude_count', 0)}, "
            f"missing_skills={learning_info.get('missing_skills_count', 0)}"
        )

        pruned_empty = run_empty_company_prune(
            db_path,
            on_stage=sync_log.stage_start,
        )
        print(
            f"process-inbox: pruned empty companies (count={len(pruned_empty)})"
        )

        pruned_empty_places = run_empty_place_prune(
            db_path,
            on_stage=sync_log.stage_start,
        )
        print(
            f"process-inbox: pruned empty places (count={len(pruned_empty_places)})"
        )

        summarize_relevant_jobs_for_inbox(
            db_path,
            relevant_jobs,
            llm,
            max_tokens=max_tokens,
            max_input_chars=max_input_chars,
        )

        write_inbox_dashboard_report(db_path, profile, llm, report_dir)

        if not relevant_jobs:
            print("No relevant positions after filtering.")

        print(f"Done. Relevant summarized={len(relevant_jobs)}")
        sync_log.pipeline_end(status="done", message="process-inbox complete")
        run_status = "complete"
    except SystemExit as exc:
        run_status = "failed"
        run_message = str(exc)
        sync_log.pipeline_end(status="failed", message=run_message)
        raise
    except Exception as exc:
        run_status = "failed"
        run_message = str(exc)
        sync_log.pipeline_end(status="failed", message=run_message)
        raise
    finally:
        sync_log.run_end(status=run_status, message=run_message)
