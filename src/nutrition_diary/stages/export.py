from __future__ import annotations

import json
import time
from dataclasses import dataclass
from typing import Iterable

from nutrition_diary.export.writer import append_jsonl, existing_entry_ids
from nutrition_diary.stages.base import Stage, StageContext, StageScope


@dataclass(frozen=True)
class ExportStage(Stage):
    name: str = "export"
    target: str = "csv"

    def select_work(self, ctx: StageContext, scope: StageScope) -> Iterable[str]:
        if scope.entry_id:
            yield scope.entry_id
            return
        rows = ctx.db.execute(
            "SELECT entry_id FROM diary_entries WHERE approved=1",
        ).fetchall()
        for r in rows:
            yield str(r["entry_id"])

    def _build_payload(self, ctx: StageContext, row: object) -> dict:
        entry_id = str(row["entry_id"])
        cluster_id = str(row["source_cluster_id"])
        llm_rows = ctx.db.execute(
            """
            SELECT l.model_id, l.tokens_in, l.tokens_out, l.cost_est, l.latency_ms
            FROM meal_photos mp
            JOIN llm_results l ON l.photo_hash = mp.photo_hash
            WHERE mp.cluster_id=?
            """,
            (cluster_id,),
        ).fetchall()
        models = sorted({str(r["model_id"]) for r in llm_rows})
        source_photos = json.loads(str(row["source_photos_json"] or "[]"))
        flags = json.loads(str(row["review_flags_json"] or "[]"))
        queue_rows = ctx.db.execute(
            "SELECT target, status FROM upload_queue WHERE entry_id=?",
            (entry_id,),
        ).fetchall()
        upload_status = {str(r["target"]): str(r["status"]) for r in queue_rows}

        return {
            "entry_id": entry_id,
            "date": str(row["date"]),
            "meal_type": str(row["meal_type"]),
            "items": json.loads(str(row["items_json"])),
            "source_photos": source_photos,
            "notes": str(row["notes"] or ""),
            "overall_confidence": row["overall_confidence"],
            "review_flags": flags,
            "model_ids": models,
            "llm_usage": [
                {
                    "model_id": str(r["model_id"]),
                    "tokens_in": r["tokens_in"],
                    "tokens_out": r["tokens_out"],
                    "cost_est": r["cost_est"],
                    "latency_ms": r["latency_ms"],
                }
                for r in llm_rows
            ],
            "upload_status": upload_status,
        }

    def run_one(self, ctx: StageContext, item_key: str) -> dict | None:
        row = ctx.db.execute(
            """
            SELECT entry_id, date, meal_type, items_json, overall_confidence, source_cluster_id,
                   review_flags_json, source_photos_json, notes, approved
            FROM diary_entries WHERE entry_id=?
            """,
            (item_key,),
        ).fetchone()
        if row is None:
            raise KeyError(f"entry not found: {item_key}")
        if int(row["approved"]) != 1:
            raise ValueError(f"entry {item_key} is not approved for export")

        date = str(row["date"])
        export_path = ctx.settings.exports_dir / f"{date}.jsonl"
        already = existing_entry_ids(export_path)
        payload = self._build_payload(ctx, row)
        if payload["entry_id"] not in already:
            append_jsonl(export_path, payload)

        now = int(time.time())
        if ctx.force:
            ctx.db.execute(
                """
                INSERT INTO upload_queue(entry_id, target, status, attempts, last_error, updated_at)
                VALUES (?, ?, 'pending', 0, NULL, ?)
                ON CONFLICT(entry_id, target) DO UPDATE SET
                  status='pending',
                  last_error=NULL,
                  updated_at=excluded.updated_at
                """,
                (item_key, self.target, now),
            )
        else:
            ctx.db.execute(
                """
                INSERT INTO upload_queue(entry_id, target, status, attempts, last_error, updated_at)
                VALUES (?, ?, 'pending', 0, NULL, ?)
                ON CONFLICT(entry_id, target) DO UPDATE SET
                  updated_at=excluded.updated_at
                """,
                (item_key, self.target, now),
            )
        return {"export_path": str(export_path), "queued_target": self.target, **payload}
