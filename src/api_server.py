"""API FastAPI locale simulant une source paginée à partir du CSV brut."""

import csv
import threading
from pathlib import Path
from typing import Any

from fastapi import FastAPI, HTTPException, Query

from src.config import Settings
from src.contracts import CSV_COLUMNS


class CsvApiStore:
    def __init__(self, path: Path) -> None:
        self.path = path
        self._offsets: list[int] | None = None
        self._lock = threading.Lock()

    def _build_index(self) -> list[int]:
        offsets: list[int] = []
        with self.path.open("rb") as file:
            header_bytes = file.readline()
            header = next(csv.reader([header_bytes.decode("utf-8-sig").rstrip("\r\n")]))
            if tuple(name.lower() for name in header) != CSV_COLUMNS:
                raise ValueError(f"En-tête CSV inattendu pour l'API : {header!r}")
            line_number = 1
            while True:
                offset = file.tell()
                line = file.readline()
                if not line:
                    break
                line_number += 1
                values = next(csv.reader([line.decode("utf-8").rstrip("\r\n")]))
                if len(values) != len(CSV_COLUMNS):
                    raise ValueError(
                        f"Le CSV de l'API doit avoir une ligne physique par "
                        f"enregistrement; largeur invalide ligne {line_number}"
                    )
                offsets.append(offset)
        return offsets

    def _get_offsets(self) -> list[int]:
        if self._offsets is None:
            with self._lock:
                if self._offsets is None:
                    self._offsets = self._build_index()
        return self._offsets

    def page(self, page: int, page_size: int) -> dict[str, Any]:
        offsets = self._get_offsets()
        start = (page - 1) * page_size
        end = min(start + page_size, len(offsets))
        items = []
        with self.path.open("rb") as file:
            for offset in offsets[start:end]:
                file.seek(offset)
                raw_line = file.readline().decode("utf-8").rstrip("\r\n")
                values = next(csv.reader([raw_line]))
                items.append(dict(zip(CSV_COLUMNS, values, strict=True)))
        return {
            "items": items,
            "page": page,
            "page_size": page_size,
            "total": len(offsets),
        }


def create_app(source_path: Path | None = None) -> FastAPI:
    settings = Settings.load()
    store = CsvApiStore(
        source_path or settings.raw_data_dir / "971943_v1_marsh_channel_monitoring.csv"
    )
    app = FastAPI(title="Marsh dataset API (simulation)", version="1.0.0")

    @app.get("/health")
    def health() -> dict[str, str]:
        if not store.path.is_file():
            raise HTTPException(status_code=503, detail=f"CSV source absent: {store.path}")
        return {"status": "ok", "source": store.path.name}

    @app.get("/measurements")
    def measurements(
        page: int = Query(1, ge=1),
        page_size: int = Query(1000, ge=1, le=5000),
    ) -> dict[str, Any]:
        if not store.path.is_file():
            raise HTTPException(status_code=503, detail="CSV source unavailable")
        try:
            return store.page(page, page_size)
        except (OSError, UnicodeDecodeError, csv.Error, ValueError) as exc:
            raise HTTPException(status_code=500, detail=str(exc)) from exc

    return app


app = create_app()
