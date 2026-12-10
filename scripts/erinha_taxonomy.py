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
    agnostic = value in {"pathogen agnostic", "pathogen agnostic / trophism to model organ"}
    generic_names = {"any virus", "different respiratory viruses"}
    if not (agnostic or collection or value in generic_names or (not value and declared == "Viruses")):
        return None
    if pid.get("EVORAO:pathogenType") not in (None, "Virus"):
        return None
    if collection or agnostic:
        note = record.get(note_key, "")
        if not isinstance(note, str):
            return None
        caption = "ERINHA scope: " + raw
        if caption not in note.splitlines():
            record[note_key] = note + "\n" + caption if note else caption
    pid["EVORAO:pathogenName"] = {
        "@type": "EVORAO:VirusName",
        "dcterms:title": "Any virus" if agnostic or collection or not value else raw,
    }
    pid["EVORAO:taxon"] = {"@type": "EVORAO:Taxon", "dcterms:title": "Viruses"}
    pid["EVORAO:pathogenType"] = "Virus"
    return "genericViralService"
