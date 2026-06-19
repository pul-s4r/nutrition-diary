from __future__ import annotations

import json
import sqlite3
from typing import Any

from nutrition_diary.schema.entry import DiaryEntry, FoodItem


def list_pending_entries(db: sqlite3.Connection) -> list[dict[str, Any]]:
    rows = db.execute(
        """
        SELECT entry_id, date, meal_type, items_json, overall_confidence,
               review_flags_json, review_reason
        FROM diary_entries
        WHERE approved=0
        ORDER BY date, meal_type, entry_id
        """
    ).fetchall()
    out: list[dict[str, Any]] = []
    for r in rows:
        out.append(
            {
                "entry_id": str(r["entry_id"]),
                "date": str(r["date"]),
                "meal_type": str(r["meal_type"]),
                "overall_confidence": r["overall_confidence"],
                "flags": json.loads(str(r["review_flags_json"] or "[]")),
                "reason": r["review_reason"],
                "items": json.loads(str(r["items_json"])),
            }
        )
    return out


def load_entry(db: sqlite3.Connection, entry_id: str) -> DiaryEntry | None:
    row = db.execute(
        """
        SELECT entry_id, date, meal_type, items_json, overall_confidence
        FROM diary_entries WHERE entry_id=?
        """,
        (entry_id,),
    ).fetchone()
    if row is None:
        return None
    items = [FoodItem(**d) for d in json.loads(str(row["items_json"]))]
    return DiaryEntry(
        entry_id=str(row["entry_id"]),
        date=str(row["date"]),
        meal_type=str(row["meal_type"]),
        items=items,
        source_photos=[],
        overall_confidence=float(row["overall_confidence"] or 0.0),
    )


def approve_entry(db: sqlite3.Connection, entry_id: str) -> bool:
    cur = db.execute(
        "UPDATE diary_entries SET approved=1 WHERE entry_id=? AND approved=0",
        (entry_id,),
    )
    db.commit()
    return cur.rowcount > 0


def reject_entry(db: sqlite3.Connection, entry_id: str) -> bool:
    cur = db.execute(
        "UPDATE diary_entries SET approved=-1 WHERE entry_id=? AND approved=0",
        (entry_id,),
    )
    db.commit()
    return cur.rowcount > 0
