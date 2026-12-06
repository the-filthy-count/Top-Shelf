import asyncio
from contextlib import nullcontext
from pathlib import Path
import database as db
from download_safety import require_complete_queue_video, PartialDownloadPending, VIDEO_EXTENSIONS
from app.core.phash import compute_phash, get_video_duration
from app.core.queue_changes import SupersededWork
from app.integrations.fingerprint_cooldown import RateLimited, defer_waits, deferred_retry


import json

class ProcessingPipeline:
    def __init__(self, processing_state, emit_cb, flush_emit_buffer_cb, pipeline_lock, callbacks):
        self.state = processing_state
        self.emit = emit_cb
        self.flush_emit_buffer = flush_emit_buffer_cb
        self.lock = pipeline_lock
        self.callbacks = callbacks
        self.job_id = None

    def set_phase(self, phase):
        self.state["pipeline_phase"] = phase
        if self.job_id:
            db.processing_job_checkpoint(self.job_id, phase)

    async def process_single(self, video: Path, filing_mode=None, fallback_scene=None) -> dict:
        from app.core.video_matching.engine import MatchingEngine
        return await MatchingEngine(db,self.callbacks,phase=self.set_phase,emit=self.emit,
            complete=require_complete_queue_video,duration=get_video_duration,
            phash=compute_phash).scene(video, filing_mode=filing_mode, fallback_scene=fallback_scene)

    async def run_job(self, job):
        """Claim one current master-list record; never execute a stale path list."""
        from app.core.queue_changes import adopt_processing, release_processing
        filename, table = job["filename"], job["queue_table"]
        self.job_id = await asyncio.to_thread(db.processing_job_start, filename, table,
            expected_file_id=job["file_id"], expected_revision=job["revision"])
        if not self.job_id:
            return {"status": "busy"}
        adopt_processing(self.job_id)
        provider_scope = defer_waits()
        provider_scope.__enter__()
        desired = {}
        result = {"status": "error", "error": "Worker interrupted before completion"}
        try:
            settings = await asyncio.to_thread(db.get_settings)
            if table == "processed_movies":
                jav = filename.startswith("jav://")
                relative = filename[6:] if jav else filename
                raw = (settings.get("jav_download_watch_dir" if jav else "movies_source_dir") or "").strip()
                if not raw:
                    raise ValueError("Movie inbox is not configured")
                root = Path(raw).expanduser().resolve()
                video = root / relative
                if root not in video.resolve().parents:
                    raise ValueError("Movie path escapes inbox")
            else:
                raw = (settings.get("vice_download_watch_dir") or "").strip()
                video = await asyncio.to_thread(db.resolve_source_video_path,
                    Path(settings.get("source_dir") or ""), filename,
                    vice_dl_root=Path(raw).expanduser() if raw else None)
            if not video or not video.is_file():
                observed = await asyncio.to_thread(db.processing_work_result, self.job_id)
                if observed.get("status") == "filed":
                    result = {"status": "completed"}
                    return result
                raise FileNotFoundError("Source file unavailable")
            self.state["current_file"] = filename
            # Read the claimed revision, including the actual next step, from
            # the saved list. A concurrent request must not change this job.
            with db.get_conn() as conn:
                row = conn.execute("SELECT desired_json FROM queue_change_history WHERE file_id=? AND state='running' ORDER BY revision DESC LIMIT 1", (self.job_id,)).fetchone()
            desired = json.loads(row[0]) if row else {}
            with self.callbacks.get("job_context", lambda _: nullcontext())(desired):
                local_mode = "matched"
                if table == "processed_files" and desired.get("filing_mode") != "matched" and desired.get("operation") == "suggestions" and self.callbacks.get("automatic_mode"):
                    local_mode = await asyncio.to_thread(self.callbacks["automatic_mode"], video)
                if table == "processed_files" and local_mode != "matched":
                    result = await self.process_single(video, **({"filing_mode": desired["filing_mode"], "fallback_scene": desired.get("fallback_scene")} if desired.get("filing_mode") else {}))
                elif desired.get("operation") == "suggestions":
                    self.set_phase("Searching suggestions")
                    await asyncio.to_thread(require_complete_queue_video, video, settings)
                    search_options = {"include_iafd":bool(desired.get("include_iafd"))}
                    if desired.get("search_generation"):
                        search_options["search_generation"] = desired["search_generation"]
                    count = await asyncio.to_thread(self.callbacks["search_suggestions"], filename, **search_options)
                    result = {"status": "completed", "added": count, "video_result": db.processing_work_result(self.job_id)}
                elif table == "processed_movies":
                    self.set_phase("Matching movie")
                    result = await asyncio.to_thread(self.callbacks["process_movie"], relative,
                        src=root, dest_kind="jav" if jav else None)
                    if not result:
                        with db.get_conn() as conn:
                            row = conn.execute("SELECT status,error FROM processed_movies WHERE filename=?", (filename,)).fetchone()
                        result = {"status": row[0] if row else "error", "error": row[1] if row else "Movie record disappeared"}
                else:
                    result = await self.process_single(video, **({"filing_mode": desired["filing_mode"], "fallback_scene": desired.get("fallback_scene")} if desired.get("filing_mode") else {}))
        except RateLimited as exc:
            result = {'status':'rate_limited', 'error':str(exc), 'retry_after':exc.retry_after}
        except SupersededWork as exc:
            result = {"status": "superseded", "error": str(exc)}
        except PartialDownloadPending as exc:
            self.emit(f"  Deferred: {exc}")
            result = {"status": "deferred", "error": str(exc)}
        except Exception as exc:
            retry_after = deferred_retry()
            if retry_after:
                result = {'status':'rate_limited','error':str(exc),'retry_after':retry_after}
            else:
                self.emit(f"  File failed: {filename}: {exc}")
                update = db.update_movie if table == "processed_movies" else db.update_file
                await asyncio.to_thread(update, filename, status="error", error=str(exc))
                result = {"status": "error", "error": str(exc)}
        finally:
            try:
                await asyncio.to_thread(db.processing_job_finish, self.job_id,
                    result.get("status", "error"), result.get("error"), retry_after=result.get("retry_after"))
            finally:
                provider_scope.__exit__(None, None, None)
                release_processing()
                self.job_id = None
        if desired.get('filing_mode') and result.get('status') in ('error', 'no_dir', 'unmatched', 'review'):
            reason = result.get('error') or {
                'no_dir':'No eligible filing destination; check the linked library folder.',
                'unmatched':'No confirmed match; review this file in Unmatched.',
                'review':'Conflicting or incomplete information; review this file in Unmatched.',
            }.get(result.get('status'), 'Filing failed; review this file in Unmatched.')
            await asyncio.to_thread(db.notification_add, 'error',
                f"Manual filing needs attention: {filename} — {reason}", ttl_seconds=86400)
        return result

    async def run_pipeline(self, filenames: list = None, options=None) -> dict:
        # Discovery only registers files. All execution below reads the same
        # durable work list, including jobs added while this worker is running.
        def register_work():
            settings = db.get_settings()
            root = Path(settings.get("source_dir") or "")
            raw = (settings.get("vice_download_watch_dir") or "").strip()
            vice = Path(raw).expanduser() if raw else None
            if filenames is not None:
                videos = [p for f in filenames if (p := db.resolve_source_video_path(root, f, vice_dl_root=vice)) is not None]
            else:
                videos = []
                for directory in (root if settings.get("source_dir") else None, vice):
                    if directory and directory.is_dir():
                        videos.extend(p for p in directory.rglob("*") if p.is_file()
                            and p.suffix.lower() in VIDEO_EXTENSIONS
                            and not any(part.startswith(".") for part in p.relative_to(directory).parts)
                            and not (directory == vice and "sample" in p.name.lower()))
            for video in sorted(set(videos)):
                filename = db.queue_file_key(video, settings)
                db.upsert_file(filename)
                from app.core.filing_modes import enqueue_local
                if options or not enqueue_local(db, filename, video):
                    db.processing_job_enqueue(filename, options=options)

        await asyncio.to_thread(register_work)
        outcomes = {}
        results = {}
        try:
            completed = 0
            self.emit("PIPELINE START")
            while True:
                ready = await asyncio.to_thread(db.processing_work_ready)
                if not ready:
                    break
                # Give queued manual effects priority before acquiring the file lock.
                while self.callbacks.get('manual_pending', lambda: False)():
                    await asyncio.sleep(.1)
                while not self.lock.acquire(blocking=False):
                    await asyncio.sleep(.1)
                if self.callbacks.get('manual_pending', lambda: False)():
                    self.lock.release()
                    continue
                try:
                    self.state.update(running=True, task_owner='automatic', pipeline_done=completed,
                        pipeline_total=completed + ready[0]['ready_count'])
                    result = await self.run_job(ready[0])
                finally:
                    self.state.update(running=False, task_owner=None, current_file=None, pipeline_phase=None)
                    self.lock.release()
                # Refresh after every job: a rename, new manual action, or
                # newly registered download must take effect immediately.
                results[ready[0]["file_id"]] = result.get("video_result") or result
                status = result.get("status", "error")
                outcomes[status] = outcomes.get(status, 0) + 1
                completed += 1
                self.emit("---")
                self.flush_emit_buffer()
                if self.callbacks.get('single_job', lambda: False)():
                    break
            self.emit("PIPELINE COMPLETE")
            if outcomes:
                summary = " · ".join(f"{n} {('waiting for download' if s == 'deferred' else s)}" for s,n in outcomes.items())
                await asyncio.to_thread(db.notification_add, "pipeline", summary, ttl_seconds=240)
            return results
        finally:
            self.flush_emit_buffer()
