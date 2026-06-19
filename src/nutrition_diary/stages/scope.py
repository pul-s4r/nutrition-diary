from __future__ import annotations

from typing import Iterable

from nutrition_diary.stages.base import StageContext, StageScope


def photo_hashes_in_scope(ctx: StageContext, scope: StageScope) -> Iterable[str]:
    if scope.photo_hashes:
        yield from scope.photo_hashes
        return

    if scope.since_date:
        rows = ctx.db.execute(
            """
            SELECT p.photo_hash
            FROM photos p
            LEFT JOIN photo_metadata m ON m.photo_hash = p.photo_hash
            WHERE COALESCE(substr(m.taken_at, 1, 10), date(p.discovered_at, 'unixepoch')) >= ?
            """,
            (scope.since_date,),
        ).fetchall()
        for r in rows:
            yield str(r["photo_hash"])
        return

    rows = ctx.db.execute("SELECT photo_hash FROM photos").fetchall()
    for r in rows:
        yield str(r["photo_hash"])


def cluster_ids_in_scope(ctx: StageContext, scope: StageScope) -> Iterable[str]:
    if scope.cluster_id:
        yield scope.cluster_id
        return

    if scope.since_date:
        rows = ctx.db.execute(
            "SELECT cluster_id FROM meal_clusters WHERE date >= ?",
            (scope.since_date,),
        ).fetchall()
    else:
        rows = ctx.db.execute("SELECT cluster_id FROM meal_clusters").fetchall()
    for r in rows:
        yield str(r["cluster_id"])
