"""Contrat observé pour les mesures du fichier CSV Marsh."""

from datetime import datetime
import csv
from decimal import Decimal
from pathlib import Path
from typing import Literal

from pydantic import BaseModel, ConfigDict, ValidationError, field_validator, model_validator

CSV_COLUMNS = (
    "datetime_utc",
    "site",
    "lat",
    "lon",
    "depth",
    "salinity",
    "temperature",
    "doconc",
    "dosat",
    "ph",
    "chla",
    "turbidity",
    "tair",
    "rhumid",
    "patm",
    "wspd",
)

NUMERIC_COLUMNS = CSV_COLUMNS[2:]
REQUIRED_COLUMNS = ("datetime_utc", "site", "lat", "lon")


class MarshRecord(BaseModel):
    """Une ligne validée selon les colonnes réellement observées."""

    model_config = ConfigDict(extra="forbid")

    datetime_utc: datetime
    site: Literal["Gull", "North", "South"]
    lat: Decimal
    lon: Decimal
    depth: Decimal | None = None
    salinity: Decimal | None = None
    temperature: Decimal | None = None
    doconc: Decimal | None = None
    dosat: Decimal | None = None
    ph: Decimal | None = None
    chla: Decimal | None = None
    turbidity: Decimal | None = None
    tair: Decimal | None = None
    rhumid: Decimal | None = None
    patm: Decimal | None = None
    wspd: Decimal | None = None

    @field_validator("datetime_utc")
    @classmethod
    def require_timezone(cls, value: datetime) -> datetime:
        if value.tzinfo is None or value.utcoffset() is None:
            raise ValueError("datetime_utc doit inclure son fuseau horaire")
        return value

    @model_validator(mode="after")
    def require_finite_numbers(self) -> "MarshRecord":
        for column in NUMERIC_COLUMNS:
            value = getattr(self, column)
            if value is not None and not value.is_finite():
                raise ValueError(f"{column} doit être une valeur numérique finie")
        return self


def validate_csv_contract(path: Path) -> int:
    """Valide toutes les lignes et renvoie le nombre de mesures valides."""
    with path.open("r", encoding="utf-8-sig", newline="") as file:
        reader = csv.reader(file)
        try:
            header = next(reader)
        except StopIteration as exc:
            raise ValueError(f"CSV vide ou sans en-tête : {path}") from exc
        if tuple(name.lower() for name in header) != CSV_COLUMNS:
            raise ValueError(
                f"En-tête CSV inattendu dans {path}: "
                f"attendu {CSV_COLUMNS!r}, observé {tuple(header)!r}"
            )

        count = 0
        for line_number, row in enumerate(reader, start=2):
            if len(row) != len(CSV_COLUMNS):
                raise ValueError(
                    f"{path}: ligne {line_number}, {len(row)} champs au lieu de "
                    f"{len(CSV_COLUMNS)}"
                )
            values = {
                name.lower(): value if value != "" else None
                for name, value in zip(header, row, strict=True)
            }
            try:
                MarshRecord.model_validate(values)
            except ValidationError as exc:
                raise ValueError(
                    f"{path}: contrat violé à la ligne {line_number}: {exc}"
                ) from exc
            count += 1
    return count


def validate_csv_structure(path: Path) -> int:
    """Valide en-tête et largeur sans convertir les valeurs brutes."""
    with path.open("r", encoding="utf-8-sig", newline="") as file:
        reader = csv.reader(file)
        try:
            header = next(reader)
        except StopIteration as exc:
            raise ValueError(f"CSV vide ou sans en-tête : {path}") from exc
        if tuple(name.lower() for name in header) != CSV_COLUMNS:
            raise ValueError(
                f"En-tête CSV inattendu dans {path}: "
                f"attendu {CSV_COLUMNS!r}, observé {tuple(header)!r}"
            )
        count = 0
        for line_number, row in enumerate(reader, start=2):
            if len(row) != len(CSV_COLUMNS):
                raise ValueError(
                    f"{path}: ligne {line_number}, {len(row)} champs au lieu de "
                    f"{len(CSV_COLUMNS)}"
                )
            count += 1
    return count
