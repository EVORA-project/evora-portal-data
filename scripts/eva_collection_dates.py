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
    if len(natural) != 1 or "@id" in natural[0]:
        return False
    part = natural[0]
    field = "EVORAO:collectionDate"
    outer, inner = calendar_day(record.get(field)), calendar_day(part.get(field))
    if not outer or not inner:
        return False

    changed = False
    if outer != inner and export_year and outer.year < export_year and outer.year % 100 < 60 and outer.year // 100 < 24:
        # PHP strtotime interprets the comma-separated year as HHMM. It uses
        # the export year, then moves forward to the stated weekday.
        try:
            base = outer.replace(year=export_year)
            predicted = base + timedelta(days=(outer.weekday() - base.weekday()) % 7)
        except (ValueError, OverflowError):
            predicted = None
        if predicted == inner:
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
