from __future__ import annotations

import time
from dataclasses import dataclass
from pathlib import Path
from typing import Iterable

from nutrition_diary.pipeline.metadata import extract_exif, parse_datetime_original
from nutrition_diary.stages.base import Stage, StageContext, StageScope
from nutrition_diary.stages.scope import photo_hashes_in_scope


@dataclass(frozen=True)
class MetadataStage(Stage):
    name: str = "metadata"

    def select_work(self, ctx: StageContext, scope: StageScope) -> Iterable[str]:
        yield from photo_hashes_in_scope(ctx, scope)

    def run_one(self, ctx: StageContext, item_key: str) -> dict | None:
        row = ctx.db.execute(
            "SELECT local_blob_path FROM photos WHERE photo_hash=?",
            (item_key,),
        ).fetchone()
        if row is None:
            raise KeyError(f"photo_hash not found: {item_key}")
        path = Path(str(row["local_blob_path"]))
        if not path.exists():
            raise FileNotFoundError(str(path))

        exif = {}
        try:
            exif = extract_exif(path)
        except Exception:  # noqa: BLE001
            exif = {}

        taken_at = parse_datetime_original(exif.get("DateTimeOriginal"))
        orientation = exif.get("Orientation")
        make = exif.get("Make")
        model = exif.get("Model")

        # fallback: file mtime
        if taken_at is None:
            taken_at = time.strftime("%Y-%m-%dT%H:%M:%S", time.localtime(path.stat().st_mtime))

        ctx.db.execute(
            """
            INSERT INTO photo_metadata(photo_hash, taken_at, tz, gps_lat, gps_lon, orientation, make, model)
            VALUES (?, ?, NULL, NULL, NULL, ?, ?, ?)
            ON CONFLICT(photo_hash) DO UPDATE SET
              taken_at=excluded.taken_at,
              orientation=excluded.orientation,
              make=excluded.make,
              model=excluded.model
            """,
            (item_key, taken_at, orientation, make, model),
        )
        return {
            "photo_hash": item_key,
            "taken_at": taken_at,
            "orientation": orientation,
            "make": make,
            "model": model,
        }
