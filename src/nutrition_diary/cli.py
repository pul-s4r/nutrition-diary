from __future__ import annotations

from pathlib import Path
from typing import Optional

import typer
from rich.console import Console
from rich.table import Table

from nutrition_diary.config import Settings
from nutrition_diary.db import connect, migrate
from nutrition_diary.review import approve_entry, list_pending_entries, reject_entry
from nutrition_diary.sources.base import PhotoSource
from nutrition_diary.sources.google_drive import GoogleDrivePhotoSource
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
    UploadStage,
    run_stage,
    stage_status_summary,
)

app = typer.Typer(no_args_is_help=True)
console = Console()


def _resolve_photo_source(settings: Settings, source: str, path: Path) -> tuple[PhotoSource, Path]:
    if source == "local":
        root = path.expanduser().resolve()
        if not root.is_dir():
            raise typer.BadParameter(f"Local --path must be an existing directory: {root}")
        return LocalPhotoSource(), root
    if source == "gdrive":
        return GoogleDrivePhotoSource(settings=settings), path
    raise typer.BadParameter(f"Unsupported --source {source!r}. Use 'local' or 'gdrive'.")


def _ctx(
    settings: Settings,
    *,
    dump: bool,
    force: bool,
    dry_run: bool,
) -> StageContext:
    db = connect(settings.db_path)
    migrate(db)
    dump_dir = settings.stages_dump_dir if dump else None
    return StageContext(db=db, settings=settings, dump_dir=dump_dir, force=force, dry_run=dry_run)


@app.command()
def ingest(
    source: str = typer.Option("local", "--source"),
    path: Path = typer.Option(
        ...,
        "--path",
        exists=False,
        file_okay=True,
        dir_okay=True,
        help="Local directory of photos, or a Google Drive folder ID when --source gdrive",
    ),
    since: Optional[str] = typer.Option(None, "--since", help="YYYY-MM-DD"),
    dump: bool = typer.Option(False, "--dump"),
    force: bool = typer.Option(False, "--force"),
    dry_run: bool = typer.Option(False, "--dry-run"),
) -> None:
    settings = Settings()
    ctx = _ctx(settings, dump=dump, force=force, dry_run=dry_run)
    scope = StageScope(since_date=since)

    photo_source, root = _resolve_photo_source(settings, source, path)
    source_stage = SourceStage(source=photo_source, root=root)
    stages = [
        source_stage,
        MetadataStage(),
        ClusterStage(),
        RecognizeStage(),
        GroundStage(),
        AssembleStage(),
        ExportStage(),
    ]

    for st in stages:
        res = run_stage(st, ctx, scope)
        console.print(
            f"[bold]{res.stage}[/bold]: processed={res.processed} skipped={res.skipped} failed={res.failed}"
        )


@app.command()
def upload(
    target: str = typer.Option("csv", "--target"),
    entry_id: Optional[str] = typer.Option(None, "--entry"),
    dump: bool = typer.Option(False, "--dump"),
    force: bool = typer.Option(False, "--force"),
    dry_run: bool = typer.Option(False, "--dry-run"),
) -> None:
    settings = Settings()
    ctx = _ctx(settings, dump=dump, force=force, dry_run=dry_run)
    scope = StageScope(entry_id=entry_id)

    res = run_stage(UploadStage(target=target), ctx, scope)
    console.print(
        f"[bold]{res.stage}[/bold]: processed={res.processed} skipped={res.skipped} failed={res.failed}"
    )


@app.command("stage")
def run_one_stage(
    stage_name: str = typer.Argument(...),
    path: Optional[Path] = typer.Option(None, "--path", help="Required for stage 'source'"),
    source: str = typer.Option("local", "--source"),
    since: Optional[str] = typer.Option(None, "--since", help="YYYY-MM-DD"),
    photo: list[str] = typer.Option([], "--photo", help="Photo hash (repeatable)"),
    cluster_id: Optional[str] = typer.Option(None, "--meal"),
    entry_id: Optional[str] = typer.Option(None, "--entry"),
    target: str = typer.Option("csv", "--target"),
    dump: bool = typer.Option(False, "--dump"),
    force: bool = typer.Option(False, "--force"),
    dry_run: bool = typer.Option(False, "--dry-run"),
) -> None:
    settings = Settings()
    ctx = _ctx(settings, dump=dump, force=force, dry_run=dry_run)
    scope = StageScope(
        since_date=since, photo_hashes=photo or None, cluster_id=cluster_id, entry_id=entry_id
    )

    stage_map = {
        "metadata": MetadataStage(),
        "cluster": ClusterStage(),
        "recognize": RecognizeStage(),
        "ground": GroundStage(),
        "assemble": AssembleStage(),
        "export": ExportStage(target=target),
        "upload": UploadStage(target=target),
    }

    if stage_name == "source":
        if path is None:
            raise typer.BadParameter("--path is required for stage 'source'")
        photo_source, root = _resolve_photo_source(settings, source, path)
        st = SourceStage(source=photo_source, root=root)
    else:
        st = stage_map.get(stage_name)
        if st is None:
            raise typer.BadParameter(f"Unknown stage: {stage_name}")

    res = run_stage(st, ctx, scope)
    console.print(
        f"[bold]{res.stage}[/bold]: processed={res.processed} skipped={res.skipped} failed={res.failed}"
    )


@app.command()
def status(stage: Optional[str] = typer.Option(None, "--stage")) -> None:
    settings = Settings()
    ctx = _ctx(settings, dump=False, force=False, dry_run=False)
    summary = stage_status_summary(ctx.db, stage_name=stage)

    table = Table(title="Stage status summary")
    table.add_column("stage")
    table.add_column("status")
    table.add_column("count", justify="right")
    for row in summary:
        table.add_row(str(row["stage_name"]), str(row["status"]), str(row["n"]))
    console.print(table)


@app.command()
def review(
    action: str = typer.Argument("list", help="list | approve | reject"),
    entry_id: Optional[str] = typer.Argument(None, help="Entry id for approve/reject"),
) -> None:
    settings = Settings()
    db = connect(settings.db_path)
    migrate(db)

    if action == "list":
        pending = list_pending_entries(db)
        if not pending:
            console.print("No entries pending review.")
            return
        table = Table(title="Pending review")
        table.add_column("entry_id")
        table.add_column("date")
        table.add_column("meal")
        table.add_column("confidence", justify="right")
        table.add_column("flags")
        table.add_column("reason")
        for row in pending:
            table.add_row(
                row["entry_id"],
                row["date"],
                row["meal_type"],
                f"{row['overall_confidence']:.2f}" if row["overall_confidence"] is not None else "",
                ", ".join(row["flags"]),
                str(row["reason"] or ""),
            )
        console.print(table)
        return

    if entry_id is None:
        raise typer.BadParameter("entry_id is required for approve/reject")

    if action == "approve":
        ok = approve_entry(db, entry_id)
        if ok:
            console.print(f"Approved entry {entry_id}")
        else:
            raise typer.Exit(code=1)
        return

    if action == "reject":
        ok = reject_entry(db, entry_id)
        if ok:
            console.print(f"Rejected entry {entry_id}")
        else:
            raise typer.Exit(code=1)
        return

    raise typer.BadParameter(f"Unknown review action: {action}")
