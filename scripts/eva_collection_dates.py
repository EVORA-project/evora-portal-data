"""Repair calendar dates affected by the EVA display-date parser."""

from datetime import date, timedelta
import re


def calendar_day(value):
    if not isinstance(value, str) or not re.fullmatch(r"[0-9]{4}-[0-9]{2}-[0-9]{2}", value):
        return None
    try:
        return date.fromisoformat(value)
    except ValueError:
        return None


# Each entry records the date displayed on each natural part, grouped only
# where the supplier gives identical provenance for the same country.
REVIEWED_NATURAL_DATES = {
    "007N-05765": {"United States of America (the)": (2, "2010-01-01", True)},
    "007V-04424": {"United States of America (the)": (2, "2010-10-01", True)},
    "024V-06108": {"Australia": (1, "2024-10-14", False), "Japan": (1, "2024-10-14", True)},
}


def php_rendered_day(day, export_year):
    # strtotime reads the comma-separated year as HHMM and advances to the stated weekday.
    if not export_year or day.year >= export_year or day.year % 100 >= 60 or day.year // 100 >= 24:
        return None
    try:
        base = day.replace(year=export_year)
        return base + timedelta(days=(day.weekday() - base.weekday()) % 7)
    except (ValueError, OverflowError):
        return None


def reconcile_reviewed_parts(record, natural, export_year):
    evidence = REVIEWED_NATURAL_DATES.get(record.get("EVORAO:refSku"))
    if not evidence or len(natural) != sum(count for count, _, _ in evidence.values()):
        return False
    by_country = {}
    for part in natural:
        country = part.get("EVORAO:countryOfCollection")
        label = country.get("dcterms:title") if isinstance(country, dict) else None
        if not isinstance(label, str) or label not in evidence:
            return False
        by_country.setdefault(label, []).append(part)
    if any(len(by_country.get(label, [])) != row[0] for label, row in evidence.items()):
        return False
    changed = False
    for label, parts in by_country.items():
        _, value, before = evidence[label]
        day = date.fromisoformat(value)
        for part in parts:
            supplied = calendar_day(part.get("EVORAO:collectionDate"))
            if not supplied:
                continue
            if supplied != day:
                if supplied != php_rendered_day(day, export_year):
                    continue
                part["EVORAO:collectionDate"] = value
                changed = True
            if before and "EVORAO:collectedBeforeDate" not in part:
                part["EVORAO:collectedBeforeDate"] = True
                changed = True
    return changed


def reconcile_eva_collection_date(record, export_year):
    origins = record.get("EVORAO:biologicalMaterialOrigin")
    if isinstance(origins, list):
        if len(origins) != 1:
            return False
        origins = origins[0]
    if not isinstance(origins, dict) or "@id" in origins:
        return False
    parts = origins.get("EVORAO:biologicalPartOrigin")
    if not isinstance(parts, list):
        parts = [parts]
    if any(not isinstance(p, dict) or p.get("@type") not in
           ("EVORAO:NaturalPartOrigin", "EVORAO:SyntheticPartOrigin") for p in parts):
        return False
    natural = [p for p in parts if p["@type"] == "EVORAO:NaturalPartOrigin"]
    if len(natural) > 1 and all("@id" not in part for part in natural):
        return reconcile_reviewed_parts(record, natural, export_year)
    if len(natural) != 1 or "@id" in natural[0]:
        return False
    part = natural[0]
    field = "EVORAO:collectionDate"
    outer, inner = calendar_day(record.get(field)), calendar_day(part.get(field))
    if not outer or not inner:
        return False

    changed = False
    if outer != inner and php_rendered_day(outer, export_year) == inner:
        if record.get("search:collectionDate") == part[field]:
            record["search:collectionDate"] = record[field]
        part[field] = record[field]
        changed = True

    # Provider-confirmed upper bound. Dates alone cannot establish this flag.
    before = "EVORAO:collectedBeforeDate"
    if (record.get("EVORAO:refSku") == "006N-00921" and record[field] == part[field] == "2010-09-01"
            and before not in record and before not in part):
        part[before] = True
        changed = True
    return changed
