from __future__ import annotations

from pathlib import Path

from PIL import Image

from nutrition_diary.config import Settings
from nutrition_diary.db import connect, migrate
from nutrition_diary.review import approve_entry
from nutrition_diary.sources.local import LocalPhotoSource
from nutrition_diary.stages import (
    AssembleStage,
    ClusterStage,
    ExportStage,
    GroundStage,
    MetadataStage,
    RecognizeStage,
    SourceStage,
    StageContext,
    StageScope,
    run_stage,
)
from tests.conftest import FakeGrounder


def test_unapproved_entry_blocks_export(tmp_path: Path) -> None:
    photos_dir = tmp_path / "photos"
    photos_dir.mkdir()
    img_path = photos_dir / "meal.jpg"
    Image.new("RGB", (16, 16), (10, 10, 200)).save(img_path, format="JPEG")

    settings = Settings(
        data_dir=tmp_path / "data",
        db_path=tmp_path / "data" / "nutrition.db",
        exports_dir=tmp_path / "data" / "exports",
        recognizer="mock",
        usda_api_key="test",
        review_confidence_threshold=0.95,
    )
    db = connect(settings.db_path)
    migrate(db)
    ctx = StageContext(db=db, settings=settings)
    scope = StageScope()

    run_stage(SourceStage(source=LocalPhotoSource(), root=photos_dir), ctx, scope)
    run_stage(MetadataStage(), ctx, scope)
    run_stage(ClusterStage(), ctx, scope)
    run_stage(RecognizeStage(), ctx, scope)
    run_stage(GroundStage(grounder=FakeGrounder()), ctx, scope)
    run_stage(AssembleStage(), ctx, scope)

    pending = db.execute("SELECT COUNT(*) AS n FROM diary_entries WHERE approved=0").fetchone()
    assert int(pending["n"]) >= 1

    export_res = run_stage(ExportStage(target="csv"), ctx, scope)
    assert export_res.processed == 0
    assert not list(settings.exports_dir.glob("*.jsonl"))

    entry_id = db.execute("SELECT entry_id FROM diary_entries LIMIT 1").fetchone()["entry_id"]
    approve_entry(db, str(entry_id))
    run_stage(ExportStage(target="csv"), ctx, scope)
    assert list(settings.exports_dir.glob("*.jsonl"))
