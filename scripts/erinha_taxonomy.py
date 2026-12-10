"""Interpret explicit generic scope declarations in ERINHA service metadata."""
import re


def normalize_service_scope(pid, record, note_key):
    """Return a change label, leaving specific or conflicting evidence untouched."""
    if not isinstance(pid, dict) or pid.get("@type") != "EVORAO:PathogenIdentification":
        return None
    name = pid.get("EVORAO:pathogenName", {})
    taxon = pid.get("EVORAO:taxon", {})
    if not isinstance(name, dict) or not isinstance(taxon, dict):
        return None
    if name.get("@type") not in (None, "EVORAO:VirusName") or taxon.get("@type") not in (None, "EVORAO:Taxon"):
        return None
    if set(name) - {"@type", "dcterms:title"} or set(taxon) - {"@type", "dcterms:title"}:
        return None
    raw = name.get("dcterms:title", "")
    declared = taxon.get("dcterms:title", "")
    # Older exports copied the free-text name into an empty taxon column.
    if not isinstance(raw, str) or declared not in ("", "Viruses", raw):
        return None
    value = " ".join(raw.split()).casefold()
    collection = re.fullmatch(r"(?:access to (?:the )?)?(?:national )?collection of (?:pathogenic )?viruses(?: \([a-z0-9 -]+\))?", value)
    if value == "pathogen agnostic / trophism to model organ":
        # The source explicitly describes pathogen-independent applicability.
        # Its service still requires curation under the strict release shape.
        if declared == "Viruses" or set(pid) - {"@type", "EVORAO:pathogenName", "EVORAO:taxon"}:
            return None
        status = "pathogenIndependentService"
    elif value in {"any virus", "different respiratory viruses"} or collection or (not value and declared == "Viruses"):
        if pid.get("EVORAO:pathogenType") not in (None, "Virus"):
            return None
        status = "genericViralService"
    else:
        return None
    if collection or status == "pathogenIndependentService":
        note = record.get(note_key, "")
        if not isinstance(note, str):
            return None
        caption = "ERINHA scope: " + raw
        record[note_key] = note + "\n" + caption if note else caption
    if status == "pathogenIndependentService":
        pid.clear()
    else:
        pid["EVORAO:pathogenName"] = {"@type": "EVORAO:VirusName",
                                     "dcterms:title": "Any virus" if collection or not value else raw}
        pid["EVORAO:taxon"] = {"@type": "EVORAO:Taxon", "dcterms:title": "Viruses"}
        pid["EVORAO:pathogenType"] = "Virus"
    return status
