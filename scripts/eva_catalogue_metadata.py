"""Align EVA catalogue metadata in paginated and archived exports."""

# EVA exports the two sides of this single vocabulary label as separate nodes.
EVA_BETA_VARIANT_LABEL = "20H/501Y.V2/Beta, V2 (B.1.351)"


def restore_eva_variant_label(record):
    count = 0
    pieces = [{"@type": "EVORAO:Variant", "dcterms:title": text}
              for text in EVA_BETA_VARIANT_LABEL.split(", ")]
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
            if variants[index:index + 2] == pieces:
                restored.append({"@type": "EVORAO:Variant", "dcterms:title": EVA_BETA_VARIANT_LABEL})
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
