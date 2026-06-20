from __future__ import annotations

from nutrition_diary.config import Settings
from nutrition_diary.db import connect, migrate
from nutrition_diary.stages import MetadataStage, StageContext, StageScope
from nutrition_diary.stages.scope import photo_hashes_in_scope


def test_since_scope_limits_photo_hashes(tmp_path) -> None:
    settings = Settings(data_dir=tmp_path / "d", db_path=tmp_path / "d" / "n.db")
    db = connect(settings.db_path)
    migrate(db)
    db.execute(
        """
        INSERT INTO photos(photo_hash, source_adapter, source_ref, local_blob_path, discovered_at)
        VALUES ('old', 'local', 'a', 'b', 1700000000)
        """
    )
    db.execute(
        """
        INSERT INTO photos(photo_hash, source_adapter, source_ref, local_blob_path, discovered_at)
        VALUES ('new', 'local', 'c', 'd', 2000000000)
        """
    )
    db.execute(
        "INSERT INTO photo_metadata(photo_hash, taken_at) VALUES ('old', '2023-01-01T12:00:00')"
    )
    db.execute(
        "INSERT INTO photo_metadata(photo_hash, taken_at) VALUES ('new', '2026-04-19T12:00:00')"
    )
    db.commit()

    ctx = StageContext(db=db, settings=settings)
    scoped = list(photo_hashes_in_scope(ctx, StageScope(since_date="2026-01-01")))
    assert scoped == ["new"]

    meta = MetadataStage()
    work = list(meta.select_work(ctx, StageScope(since_date="2026-01-01")))
    assert work == ["new"]
