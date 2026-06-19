from __future__ import annotations

import json
from dataclasses import dataclass
from typing import Iterable

from nutrition_diary.review.validation import evaluate_entry_review
from nutrition_diary.schema.entry import DiaryEntry, FoodItem
from nutrition_diary.stages.base import Stage, StageContext, StageScope
from nutrition_diary.stages.scope import cluster_ids_in_scope


@dataclass(frozen=True)
class AssembleStage(Stage):
    name: str = "assemble"

    def select_work(self, ctx: StageContext, scope: StageScope) -> Iterable[str]:
        yield from cluster_ids_in_scope(ctx, scope)

    def run_one(self, ctx: StageContext, item_key: str) -> dict | None:
        cluster = ctx.db.execute(
            "SELECT date, meal_type FROM meal_clusters WHERE cluster_id=?",
            (item_key,),
        ).fetchone()
        if cluster is None:
            raise KeyError(f"cluster not found: {item_key}")

        photos = ctx.db.execute(
            """
            SELECT p.photo_hash, p.source_ref, l.identification_json, l.confidence, g.source, g.fdc_id,
                   g.matched_name, g.match_conf, g.scaled_json
            FROM meal_photos mp
            JOIN photos p ON p.photo_hash=mp.photo_hash
            LEFT JOIN llm_results l ON l.photo_hash=p.photo_hash
            LEFT JOIN grounding_results g ON g.photo_hash=p.photo_hash
            WHERE mp.cluster_id=?
            ORDER BY p.photo_hash
            """,
            (item_key,),
        ).fetchall()

        items: list[FoodItem] = []
        source_photos: list[str] = []
        entry_conf = 1.0
        had_not_food = False

        for r in photos:
            source_photos.append(str(r["source_ref"]))
            ident_json = r["identification_json"]
            if ident_json is None:
                had_not_food = True
                entry_conf = min(entry_conf, 0.0)
                continue

            ident = json.loads(str(ident_json))
            llm_conf = float(r["confidence"] or 0.0)
            match_conf = r["match_conf"]
            fdc_id = r["fdc_id"]
            scaled_json = r["scaled_json"]
            calories = fat_g = carbs_g = protein_g = fiber_g = sugar_g = sodium_mg = None
            if scaled_json is not None:
                sd = json.loads(str(scaled_json))
                calories = sd.get("calories")
                fat_g = sd.get("fat_g")
                carbs_g = sd.get("carbs_g")
                protein_g = sd.get("protein_g")
                fiber_g = sd.get("fiber_g")
                sugar_g = sd.get("sugar_g")
                sodium_mg = sd.get("sodium_mg")

            if fdc_id is None:
                overall = 0.0
            else:
                overall = min(llm_conf, float(match_conf or 0.0))

            item = FoodItem(
                name=str(ident["name"]),
                serving_size_g=float(ident["serving_size_g"]),
                serving_unit=str(ident.get("serving_unit", "g")),
                serving_description=str(ident.get("serving_description", "")),
                llm_confidence=llm_conf,
                normalized_food_id=None if fdc_id is None else str(fdc_id),
                grounding_source=None if r["source"] is None else str(r["source"]),
                grounding_match_confidence=None if match_conf is None else float(match_conf),
                calories=calories,
                fat_g=fat_g,
                carbs_g=carbs_g,
                protein_g=protein_g,
                fiber_g=fiber_g,
                sugar_g=sugar_g,
                sodium_mg=sodium_mg,
                overall_confidence=overall,
            )
            entry_conf = min(entry_conf, overall)
            items.append(item)

        entry = DiaryEntry(
            entry_id=item_key,
            date=str(cluster["date"]),
            meal_type=str(cluster["meal_type"]),
            items=items,
            source_photos=source_photos,
            overall_confidence=0.0 if entry_conf == 1.0 and not items else float(entry_conf),
        )

        review = evaluate_entry_review(
            entry,
            settings=ctx.settings,
            had_not_food_photos=had_not_food,
        )
        approved = 1 if review.approved else 0
        review_reason = "; ".join(review.reasons) if review.reasons else None

        ctx.db.execute(
            """
            INSERT INTO diary_entries(
              entry_id, date, meal_type, items_json, overall_confidence, source_cluster_id,
              approved, review_flags_json, review_reason, source_photos_json
            )
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT(entry_id) DO UPDATE SET
              date=excluded.date,
              meal_type=excluded.meal_type,
              items_json=excluded.items_json,
              overall_confidence=excluded.overall_confidence,
              source_cluster_id=excluded.source_cluster_id,
              approved=excluded.approved,
              review_flags_json=excluded.review_flags_json,
              review_reason=excluded.review_reason,
              source_photos_json=excluded.source_photos_json
            """,
            (
                entry.entry_id,
                entry.date,
                entry.meal_type,
                json.dumps([i.to_dict() for i in entry.items], sort_keys=True),
                entry.overall_confidence,
                item_key,
                approved,
                json.dumps(review.flags, sort_keys=True),
                review_reason,
                json.dumps(source_photos, sort_keys=True),
            ),
        )
        result = entry.to_dict()
        result["approved"] = bool(approved)
        result["review_flags"] = review.flags
        result["review_reason"] = review_reason
        return result
