"""Align EVA catalogue metadata in paginated and archived exports."""

# Single controlled terms whose internal comma is split by the EVA export.
EVA_VARIANT_LABELS = (
    "20I/501Y.V1/Alpha, V1 (B.1.1.7)",
    "20H/501Y.V2/Beta, V2 (B.1.351)",
    "20J/501Y.V3/Gamma, V3 (P.1)",
)


def restore_eva_variant_label(record):
    count = 0
    pairs = [([{"@type": "EVORAO:Variant", "dcterms:title": text}
               for text in label.split(", ")], label) for label in EVA_VARIANT_LABELS]
    identifications = record.get("EVORAO:pathogenIdentification")
    if not isinstance(identifications, list):
        identifications = [identifications]
    for identification in identifications:
        if not isinstance(identification, dict) or "@id" in identification:
            continue
        variants = identification.get("EVORAO:variant")
        if not isinstance(variants, list) or len(variants) < 2:
            continue
        restored = []
        index = 0
        while index < len(variants):
            pair = variants[index:index + 2]
            label = next((title for pieces, title in pairs if pieces == pair), None)
            if label is not None:
                restored.append({"@type": "EVORAO:Variant", "dcterms:title": label})
                count += 1
                index += 2
            else:
                restored.append(variants[index])
                index += 1
        if len(restored) < len(variants):
            identification["EVORAO:variant"] = restored[0] if len(restored) == 1 else restored
    return count


def combine_originator_credit(record):
    field = "EVORAO:originator"
    originators = record.get(field)
    if not isinstance(originators, list) or len(originators) < 2:
        return False
    if not all(isinstance(item, dict) and set(item) == {"@type", "foaf:name"}
               and item["@type"] == "EVORAO:Originator" and isinstance(item["foaf:name"], str)
               and item["foaf:name"].strip() for item in originators):
        return False
    record[field] = {"@type": "EVORAO:Originator",
                     "foaf:name": ", ".join(item["foaf:name"] for item in originators)}
    return True
