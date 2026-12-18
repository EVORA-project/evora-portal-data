"""Produce EVORAO 1.2.0 publication JSON-LD from the merged portal export."""
import argparse
from collections import Counter, defaultdict
from datetime import date, datetime
from decimal import Decimal
import csv
import hashlib
import json
from pathlib import Path
import re
from urllib.error import URLError
from urllib.parse import quote, unquote, urlsplit
from urllib.request import Request, urlopen


if __package__:
    from .eva_collection_dates import calendar_day, reconcile_eva_collection_date
    from .eva_catalogue_metadata import combine_originator_credit, restore_eva_variant_label
    from .erinha_taxonomy import normalize_service_scope
    from .ictv_parent_annotations import identified_taxa, parent_ids_from_cache, verified_viruses_root
else:
    from eva_collection_dates import calendar_day, reconcile_eva_collection_date
    from eva_catalogue_metadata import combine_originator_credit, restore_eva_variant_label
    from erinha_taxonomy import normalize_service_scope
    from ictv_parent_annotations import identified_taxa, parent_ids_from_cache, verified_viruses_root


PREDICATES = {
    "EVORAO:category": "dcat:theme",
    "EVORAO:license": "dcterms:license",
    "EVORAO:homepage": "foaf:homepage",
    "EVORAO:publisher": "dcterms:publisher",
    "EVORAO:note": "skos:note",
}

# Administrative labels from the EVORAO 1.2.0 letterOfAuthority enumeration.
AUTHORITY_LABELS = {label.casefold(): label for label in (
    "Not applicable", "Not required", "Required for customers in the EU", "Required",
)}


# These paths have a single xsd:anyURI datatype in all released shapes.
URI_LITERALS = (
    "EVORAO:iri", "dcat:endpointURL", "foaf:homepage", "EVORAO:accessPointUrl",
    "EVORAO:contentUrl", "EVORAO:loginUrl", "EVORAO:providedEntityType", "EVORAO:resourceUrl",
)


def as_list(value):
    if value is None:
        return []
    return value if isinstance(value, list) else [value]


def normalize_eva_image(image):
    origin = "https://cdn.european-virus-archive.com"
    url = image.get("EVORAO:contentUrl")
    if not isinstance(url, str):
        return
    if url.startswith(origin + origin + "/"):
        url = url[len(origin):]
        image["EVORAO:contentUrl"] = url
    if not url.startswith(origin + "/"):
        return
    filename = unquote(urlsplit(url).path.rsplit("/", 1)[-1])
    media_type = {".jpg": "image/jpeg", ".jpeg": "image/jpeg", ".png": "image/png"}.get(
        Path(filename).suffix.lower())
    if media_type:
        image.setdefault("foaf:name", filename)
        image.setdefault("EVORAO:format", media_type)


def describe_ictv_taxonomy(taxonomy):
    title = taxonomy.get("dcterms:title", taxonomy.get("dct:title"))
    version = taxonomy.get("dcat:version")
    if title != "ICTV" or not isinstance(version, str) or not re.fullmatch(r"MSL[0-9]+(?:[.]v[0-9]+)?", version):
        return
    keys = ("dcterms:description", "dct:description")
    if any(str(taxonomy.get(key) or "").strip() for key in keys):
        return
    taxonomy.pop("dct:description", None)
    taxonomy["dcterms:description"] = (
        "Virus taxonomy published by the International Committee on Taxonomy of Viruses "
        f"in its Master Species List ({version})."
    )


def describe_metadata_provider(provider):
    # EVORAO 1.2.0 documents zero as the default ordering weight.
    provider.setdefault("EVORAO:weight", 0)
    title = provider.get("dcterms:title", provider.get("dct:title"))
    if title not in ("ERINHA", "European Virus Archive", "FAIRsharing", "ICTV via OLS4"):
        return
    provider.setdefault("EVORAO:queryMethod", "GET")
    # FAIRsharing and OLS request JSON. ERINHA reads a Sheets API ValueRange.
    # The EVA adapter parses JSON-LD without recording the HTTP media type.
    if title != "European Virus Archive":
        provider.setdefault("EVORAO:contentType", "application/json")
    if title == "ERINHA":
        provider.setdefault("EVORAO:providedEntityType", "https://w3id.org/evorao/Service")
        provider.setdefault("dcat:endpointURL", "https://sheets.googleapis.com/v4/spreadsheets/{spreadsheetId}/values/{range}")
    elif title == "ICTV via OLS4":
        # The taxon entity response carries its MSL annotation. This template
        # describes the entity lookup used by the OLS client.
        provider.setdefault("dcat:endpointURL", "https://www.ebi.ac.uk/ols4/api/v2/ontologies/ictv/entities/{encodedIri}")
        provider.setdefault("EVORAO:providedEntityType", "https://w3id.org/evorao/Taxon")


def describe_fairsharing_collection_endpoint(collection):
    identifier = collection.get("@id")
    if not isinstance(identifier, str):
        return
    match = re.fullmatch(r"https://fairsharing[.]org/([0-9]+)/?", identifier)
    if not match:
        return
    for provider in as_list(collection.get("EVORAO:collectionDataProvider")):
        if (isinstance(provider, dict) and "EVORAO:DataProvider" in as_list(provider.get("@type"))
                and provider.get("dcterms:title") == "FAIRsharing"):
            provider.setdefault("dcat:endpointURL", "https://api.fairsharing.org/fairsharing_records/" + match[1])
            provider.setdefault("EVORAO:providedEntityType", "https://w3id.org/evorao/Collection")


def alias_node(alias, changes):
    if isinstance(alias, str) and alias.strip():
        changes["aliasTypedAsTerm"] += 1
        return {"@type": "EVORAO:AlternateName", "dcterms:title": alias}
    return alias


def attribute_service_homepages(record, publisher_name, changes):
    for collection in as_list(record.get("EVORAO:collection")):
        if not isinstance(collection, dict):
            continue
        for service in as_list(collection.get("EVORAO:collectionDataProvider")):
            if (not publisher_name or not isinstance(service, dict)
                    or "EVORAO:DataProvider" not in as_list(service.get("@type"))
                    or service.get("dcterms:title") != publisher_name
                    or not isinstance(service.get("foaf:homepage"), str)
                    or "dcterms:publisher" in service or "dct:publisher" in service):
                continue
            service["dcterms:publisher"] = {"@type": "foaf:Organization", "foaf:name": publisher_name,
                                            "foaf:homepage": service.pop("foaf:homepage")}
            changes["dataProviderHomepageOnPublisher"] += 1


def collection_datetime(value, changes):
    if not isinstance(value, str):
        return value
    try:
        if re.fullmatch(r"[0-9]{4}-[0-9]{2}-[0-9]{2}", value):
            date.fromisoformat(value)
            # XML Schema date to dateTime cast. Keep the original day and omit a timezone.
            value += "T00:00:00"
            changes["collectionDateFromCalendarDay"] += 1
        elif re.fullmatch(r"[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}(?:[.][0-9]+)?(?:Z|[+-][0-9]{2}:[0-9]{2})?", value):
            datetime.fromisoformat(value)
        else:
            return value
    except ValueError:
        return value
    return {"@value": value, "@type": "xsd:dateTime"}


# Every release shape declaring these predicates expects an xsd:string.
# JSON numbers sometimes arrive in otherwise textual source fields.
STRING_PROPERTIES = frozenset("EVORAO:" + name for name in (
    "accessionNumber", "genotype", "isolate", "isolationConditions", "passage",
    "serotype", "strain", "subspecies", "titer",
))


def textual_literal(value, changes):
    if isinstance(value, list):
        return [textual_literal(item, changes) for item in value]
    if type(value) in (int, float):
        changes["numericSourceLiteralAsText"] += 1
        return str(value)
    return value


LABELLED_REFERENCES = {
    "EVORAO:iataClassification": "EVORAO:IataClassification",
    "EVORAO:relatedPdb": "EVORAO:PdbReference",
    "EVORAO:transmissionMethod": "EVORAO:TransmissionMethod",
}


def labelled_reference(label, cls, changes):
    if isinstance(label, str) and label.strip():
        changes["sourceLabelAsReference:" + cls] += 1
        return {"@type": cls, "dcterms:title": label}
    return label


def convert(value, changes):
    if isinstance(value, list):
        return [convert(item, changes) for item in value]
    if not isinstance(value, dict):
        return value
    result = {}
    for key, item in value.items():
        if key.startswith("search:"):
            continue
        key = PREDICATES.get(key, key)
        if key in URI_LITERALS and isinstance(item, dict) and set(item) == {"@id"}:
            item = item["@id"]
        mapped = convert(item, changes)
        if key in STRING_PROPERTIES:
            mapped = textual_literal(mapped, changes)
        if key in LABELLED_REFERENCES:
            cls = LABELLED_REFERENCES[key]
            mapped = ([labelled_reference(v, cls, changes) for v in mapped]
                      if isinstance(mapped, list) else labelled_reference(mapped, cls, changes))
        if key == "EVORAO:letterOfAuthority" and isinstance(mapped, str):
            canonical = AUTHORITY_LABELS.get(" ".join(mapped.split()).casefold())
            if canonical is not None and canonical != mapped:
                mapped = canonical
                changes["authorityLabelSpelling"] += 1
        if key == "EVORAO:alternateName":
            mapped = [alias_node(v, changes) for v in mapped] if isinstance(mapped, list) else alias_node(mapped, changes)
        if key in result and result[key] != mapped:
            raise ValueError(f"Conflicting source values for {key} on {value.get('@id', 'embedded node')}")
        result[key] = mapped

    if result.get("@type") == "EVORAO:GeographicalOrigin" and type(result.get("dcterms:title")) is int:
        result["dcterms:title"] = str(result["dcterms:title"])
        changes["geographicalOriginTitleAsText"] += 1
    if result.get("@type") == "EVORAO:IsolationHost" and "dcterms:title" in result:
        result["dcterms:title"] = textual_literal(result["dcterms:title"], changes)
    if result.get("@type") == "EVORAO:Image":
        normalize_eva_image(result)
    elif "EVORAO:Taxonomy" in as_list(result.get("@type")):
        describe_ictv_taxonomy(result)
    elif "EVORAO:DataProvider" in as_list(result.get("@type")):
        describe_metadata_provider(result)
    elif "EVORAO:Collection" in as_list(result.get("@type")):
        describe_fairsharing_collection_endpoint(result)

    # The legal document is shared. The attribution and logo describe the
    # individual source's licence statement, so give that statement local scope.
    if (result.get("@type") == "EVORAO:License"
            and result.get("EVORAO:licensingOrAttribution")
            and result.get("@id") == result.get("EVORAO:resourceUrl")):
        result.pop("@id", None)
    return result


def add_keyword_nodes(record):
    nodes = list(as_list(record.get("EVORAO:keywords")))
    labels = {item.get("dcterms:title") for item in nodes if isinstance(item, dict)
              and isinstance(item.get("dcterms:title"), str)}
    for label in as_list(record.get("dcat:keyword")):
        if not isinstance(label, str) or not label.strip() or label in labels:
            continue
        # Repeated plain keyword labels share one anonymous node in this graph.
        digest = hashlib.sha256(label.encode("utf-8")).hexdigest()
        nodes.append({"@id": "_:publicationKeyword" + digest, "@type": "EVORAO:Keyword", "dcterms:title": label})
        labels.add(label)
    if nodes:
        record["EVORAO:keywords"] = nodes


def collection_key(record, collection):
    title = collection.get("dcterms:title", collection.get("dct:title"))
    if not isinstance(title, str) or not title.strip():
        return None
    publisher = record.get("search:publisherName") or ""
    return collection.get("@id", ""), title.strip(), publisher


def collection_members(graph):
    members = defaultdict(set)
    for record in graph:
        for collection in as_list(record.get("EVORAO:collection")):
            if isinstance(collection, dict):
                key = collection_key(record, collection)
                if key:
                    members[key].add(record["@id"])
    return members


def describe_collections(record, source, members, generated):
    for collection in as_list(record.get("EVORAO:collection")):
        if not isinstance(collection, dict):
            continue
        if any(str(collection.get(key) or "").strip() for key in ("dcterms:description", "dct:description")):
            continue
        key = collection_key(source, collection)
        if not key:
            continue
        identifier, title, publisher = key
        count = len(members[key])
        noun = "catalogue record" if count == 1 else "catalogue records"
        verb = "carries" if count == 1 else "carry"
        origin = f" from {publisher}" if publisher else ""
        text = f"In this EVORA snapshot, {count} {noun}{origin} {verb} the collection label “{title}”."
        collection["dcterms:description"] = text
        generated[(identifier, title, publisher, count, text)] += 1


def describe_eva_feed(record, entity_types):
    for collection in as_list(record.get("EVORAO:collection")):
        if not isinstance(collection, dict):
            continue
        for provider in as_list(collection.get("EVORAO:collectionDataProvider")):
            if not isinstance(provider, dict) or provider.get("dcterms:title") != "European Virus Archive":
                continue
            provider.setdefault("dcat:endpointURL", "https://www.european-virus-archive.com/jsonldfeed/evatoevorao/{token}&p={page}")
            # EVORAO describes the serialization of the served content.
            provider.setdefault("EVORAO:contentType", "application/ld+json")
            if entity_types:
                provider.setdefault("EVORAO:providedEntityType", entity_types)


def supplied_classes(graph, parent_ids):
    classes = defaultdict(set)
    child_classes = defaultdict(set)
    for record in graph:
        for identification, taxon, key in identified_taxa(record):
            value = identification.get("EVORAO:pathogenType")
            if isinstance(value, str) and value.strip():
                classes[key].add(value)
                parent = taxon.get("EVORAO:parentTaxon")
                label = parent.get("dcterms:title") if isinstance(parent, dict) else None
                pid = parent_ids.get((*key, label))
                if pid:
                    child_classes[key[0], pid, label].add(value)
    allowed = {"Virus", "Bacterium", "Fungus", "Protozoan", "Viroid", "Prion"}
    direct = {key: next(iter(values)) for key, values in classes.items() if len(values) == 1 and values <= allowed}
    genera = {key: next(iter(values)) for key, values in child_classes.items()
              if key not in classes and len(values) == 1 and values <= allowed}
    return direct, genera


def reconcile_record(record, parent_ids, classes, genera, changes, ncbi_root=None, eva_provenance=False):
    if ncbi_root:
        for identification in as_list(record.get("EVORAO:pathogenIdentification")):
            if not isinstance(identification, dict):
                continue
            taxon = identification.get("EVORAO:taxon")
            if (isinstance(taxon, dict) and taxon.get("@type") == "EVORAO:Taxon"
                    and taxon.get("dcterms:title") == "Viruses"
                    and set(taxon) <= {"@type", "dcterms:title", "EVORAO:alternateName"}):
                taxon["EVORAO:taxonomicId"] = ncbi_root
                changes["explicitVirusesRootFromCache"] += 1
    for identification, taxon, key in identified_taxa(record):
        if "EVORAO:pathogenType" not in identification and key in classes:
            identification["EVORAO:pathogenType"] = classes[key]
            changes["classFromSameIdentifiedTaxon"] += 1
        rank = taxon.get("EVORAO:rank")
        if ("EVORAO:pathogenType" not in identification and key in genera
                and isinstance(rank, dict) and rank.get("dcterms:title") == "genus"):
            identification["EVORAO:pathogenType"] = genera[key]
            changes["classFromVerifiedGenusChildren"] += 1
        parent = taxon.get("EVORAO:parentTaxon")
        if (isinstance(parent, dict) and parent.get("@type") == "EVORAO:Taxon"
                and set(parent) <= {"@type", "dcterms:title"}):
            identifier = parent_ids.get((*key, parent.get("dcterms:title")))
            if identifier:
                parent["EVORAO:taxonomicId"] = identifier
                changes["parentIdFromCache"] += 1

    # These classes permit the properties on NaturalPartOrigin only.
    if record.get("@type") not in ("EVORAO:Virus", "EVORAO:NucleicAcid"):
        return
    origins = as_list(record.get("EVORAO:biologicalMaterialOrigin"))
    parts = [part for origin in origins
             if isinstance(origin, dict) for part in as_list(origin.get("EVORAO:biologicalPartOrigin"))]
    if not all(isinstance(part, dict) and part.get("@type") in ("EVORAO:NaturalPartOrigin", "EVORAO:SyntheticPartOrigin")
               for part in parts):
        return
    natural = [part for part in parts if part["@type"] == "EVORAO:NaturalPartOrigin"]
    if not natural or (len(natural) > 1 and not eva_provenance):
        return
    # EVA records the authoritative provenance on each natural part of a
    # recombinant item. Do not spread a root value across incomplete parts.
    prefer_parts = (eva_provenance and len(origins) == 1 and "@id" not in origins[0]
                    and origins[0].get("EVORAO:recombinantMaterial") is True
                    and all("@id" not in part for part in natural))
    for field in ("EVORAO:collectionDate", "EVORAO:countryOfCollection"):
        outer = record.get(field)
        if not isinstance(outer, str) or not outer.strip():
            continue
        supplied = [part.get(field) for part in natural]
        if field == "EVORAO:countryOfCollection":
            supplied = [item.get("dcterms:title") if isinstance(item, dict) else item for item in supplied]
        if outer in supplied:
            # The natural parts retain each individual assertion, including distinct countries.
            del record[field]
            changes["duplicateOriginFieldRemoved:" + field] += 1
        elif prefer_parts and all(
            calendar_day(value) if field == "EVORAO:collectionDate" else isinstance(value, str) and value.strip()
            for value in supplied
        ):
            del record[field]
            changes["evaNaturalPartOverridesRoot:" + field] += 1
        elif (len(natural) == 1 and field not in natural[0] and "@id" not in natural[0]
              and (len(parts) == 1 or eva_provenance)
              and not any(field in part for part in parts if part is not natural[0])):
            if field == "EVORAO:collectionDate" and not isinstance(collection_datetime(outer, Counter()), dict):
                continue
            natural[0][field] = ({"@type": "EVORAO:Country", "dcterms:title": outer}
                                 if field == "EVORAO:countryOfCollection" else outer)
            del record[field]
            changes["collectionFieldOnSingleNaturalPart:" + field] += 1


def identify_shared_service_nodes(node, scope, path=()):
    if isinstance(node, list):
        for index, value in enumerate(node):
            identify_shared_service_nodes(value, scope, (*path, index))
    elif isinstance(node, dict):
        if "@type" in node and "@value" not in node and "@id" not in node:
            key = json.dumps([scope, path], ensure_ascii=True).encode()
            node["@id"] = "_:publicationService" + hashlib.sha256(key).hexdigest()
        for key, value in node.items():
            identify_shared_service_nodes(value, scope, (*path, key))


def preserve_fairsharing_provenance(record, changes):
    source = record.get("dcterms:source")
    if isinstance(source, dict) and set(source) == {"@id"} and isinstance(source["@id"], str):
        match = re.fullmatch(r"(https://fairsharing[.]org/)([0-9]+)/", source["@id"])
        if match:
            references = list(as_list(record.get("EVORAO:externalRelatedReference")))
            reference = {"@type": "EVORAO:ExternalRelatedReference",
                         "EVORAO:referenceLabel": "FAIRsharing source record",
                         "EVORAO:referenceProviderName": "FAIRsharing",
                         "EVORAO:referenceProviderPrefix": match[1], "EVORAO:reference": match[2]}
            if reference not in references:
                references.append(reference)
            record["EVORAO:externalRelatedReference"] = references
            del record["dcterms:source"]
            changes["fairsharingSourceReference"] += 1
    for collection in as_list(record.get("EVORAO:collection")):
        if not isinstance(collection, dict) or not collection.get("@id"):
            continue
        for service in as_list(collection.get("EVORAO:collectionDataProvider")):
            if not isinstance(service, dict) or service.get("@type") != "EVORAO:DataProvider" or "@id" in service:
                continue
            # Repeated descriptions in one named collection must denote the same
            # service, including its embedded licence and publisher. Conflicting
            # descriptions retain separate identities for the strict validator.
            data = json.dumps([collection["@id"], service], sort_keys=True, ensure_ascii=True)
            identify_shared_service_nodes(service, hashlib.sha256(data.encode()).hexdigest())


def crossref_doi(candidate):
    request = Request("https://api.crossref.org/works/" + quote(candidate, safe=""),
                      headers={"User-Agent": "EVORA-publication-metadata/1.0", "Accept": "application/json"})
    with urlopen(request, timeout=10) as response:
        return json.load(response)["message"]["DOI"]


def verified_doi_prefixes(portal, lookup=crossref_doi):
    # The DOI directory indicator is 10. Only repair a missing initial digit
    # on an isolated DOI when the exact resulting identifier is registered.
    originals = {r["EVORAO:doi"].strip() for r in portal["@graph"]
                 if r.get("search:publisherName") == "European Virus Archive"
                 and isinstance(r.get("EVORAO:doi"), str)
                 and re.fullmatch(r"0[.][0-9]{4,9}/[^\s]+", r["EVORAO:doi"].strip())}
    repairs = {}
    for original in sorted(originals):
        candidate = "1" + original
        if len(re.findall(r"10[.][0-9]{4,9}/", candidate)) != 1:
            continue
        try:
            registered = lookup(candidate)
        except (URLError, TimeoutError, ValueError, KeyError, TypeError, OSError):
            continue
        if isinstance(registered, str) and registered.lower() == candidate.lower():
            repairs[original] = registered
    return repairs


# Only refer to the exact EVA page on which the documentation was verified.
EVA_DOCUMENTED_PROTEINS = json.loads(
    (Path(__file__).parent / "eva-data" / "verified-protein-pages.json").read_bytes()
)["urlSha256BySku"]


def reference_documented_protein_page(record, changes):
    sku = record.get("EVORAO:refSku")
    if record.get("@type") != "EVORAO:Protein" or not isinstance(sku, str):
        return False
    url = record.get("EVORAO:accessPointUrl")
    if not isinstance(url, str) or hashlib.sha256(url.encode()).hexdigest() != EVA_DOCUMENTED_PROTEINS.get(sku):
        return False
    prefix = "https://www.european-virus-archive.com/"
    if not url.startswith(prefix + "protein/") or not url[len(prefix + "protein/"):].strip("/"):
        return False
    references = list(as_list(record.get("EVORAO:externalRelatedReference")))
    page = {"@type": "EVORAO:ExternalRelatedReference",
            "EVORAO:referenceLabel": "Sequence information on the EVA product record",
            "EVORAO:referenceProviderName": "European Virus Archive",
            "EVORAO:referenceProviderPrefix": prefix, "EVORAO:reference": url[len(prefix):]}
    if page not in references:
        references.append(page)
    record["EVORAO:externalRelatedReference"] = references
    record["EVORAO:sequence"] = {
        "@type": "EVORAO:Sequence",
        "dcterms:publisher": {"@type": "foaf:Organization", "foaf:name": "European Virus Archive"},
    }
    changes["evaProteinSequenceDocumentedOnProductPage"] += 1
    return True


def add_eva_catalogue_notice(record, changes):
    field, fasta = "EVORAO:sequence", "EVORAO:sequenceFasta"
    if record.get("@type") == "EVORAO:Virus":
        # A note about this record is not a sequence assertion. A nested part
        # can carry its own references independently of the product record.
        caption = "No product-level sequence is included in this export. See the EVA catalogue for metadata."
        note = record.get("skos:note", "")
        if (field not in record and fasta not in record and record.get("EVORAO:accessPointUrl")
                and isinstance(note, str) and caption not in note.splitlines()):
            record["skos:note"] = note + "\n" + caption if note else caption
            changes["evaProductSequenceMetadataNotice"] += 1


def normalize_eva_sequence_notice(record, changes):
    """Recognize an explicit source-page notice without interpreting sequence content."""
    field, fasta = "EVORAO:sequence", "EVORAO:sequenceFasta"
    if record.get("@type") not in ("EVORAO:Protein", "EVORAO:NucleicAcid"):
        return

    def source_notice(value):
        return isinstance(value, str) and value.strip().casefold().rstrip(".") == "see eva website"

    if fasta in record:
        changes["evaTopLevelSequenceFasta"] += 1
    values = as_list(record.get(field))
    if any(isinstance(v, dict) and v.get(fasta) for v in values):
        changes["evaNestedSequenceFasta"] += 1
    root_notice = source_notice(record.get(fasta))
    explicit = root_notice or any(source_notice(v) or (
        isinstance(v, dict) and v.get("@type") == "EVORAO:Sequence" and source_notice(v.get(fasta))) for v in values)
    note = record.get("skos:note", "")
    if not isinstance(note, str):
        return
    if not explicit:
        if not values and not record.get(fasta) and record.get("EVORAO:accessPointUrl"):
            caption = "Sequence information is absent from this export. See the EVA product record."
            if reference_documented_protein_page(record, changes):
                caption = "See the EVA product record for sequence information."
            if caption not in note.splitlines():
                record["skos:note"] = note + "\n" + caption if note else caption
                changes["evaMissingSequenceNotice"] += 1
        return
    nodes = []
    for value in values:
        if source_notice(value):
            continue
        if isinstance(value, dict) and value.get("@type") == "EVORAO:Sequence" and source_notice(value.get(fasta)):
            del value[fasta]
        nodes.append(value)
    if root_notice:
        del record[fasta]
    if not nodes:
        record[field] = {"@type": "EVORAO:Sequence"}
    elif isinstance(record[field], list):
        record[field] = nodes
    caption = "See the EVA product record for sequence information."
    if caption not in note.splitlines():
        record["skos:note"] = note + "\n" + caption if note else caption
    changes["evaSequenceSourceNotice"] += 1


# Controlled terms in the released EVORAO 1.2.0 shapes.
EVA_METHOD_LABELS = {
    "EVORAO:antibodyCharacterizationMethod": (
        "Western blot", "ELISA", "IFA", "Neutralisation", "Immunoprecipitation", "Biophysical method",
    ),
    "EVORAO:typeOfFunctionalCharacterization": ("Enzymatic", "Antigenic"),
}


def correct_eva_country_caption(record, changes):
    field = "EVORAO:countryOfCollection"
    outer = record.get(field)
    if not isinstance(outer, str) or not outer.strip():
        return
    origins = as_list(record.get("EVORAO:biologicalMaterialOrigin"))
    if len(origins) != 1 or not isinstance(origins[0], dict) or "@id" in origins[0]:
        return
    parts = as_list(origins[0].get("EVORAO:biologicalPartOrigin"))
    if any(not isinstance(p, dict) or p.get("@type") not in
           ("EVORAO:NaturalPartOrigin", "EVORAO:SyntheticPartOrigin") for p in parts):
        return
    natural = [p for p in parts if p["@type"] == "EVORAO:NaturalPartOrigin"]
    if len(natural) != 1 or "@id" in natural[0]:
        return
    country = natural[0].get(field)
    if not isinstance(country, dict) or "@id" in country or country.get("@type") != "EVORAO:Country":
        return
    title = country.get("dcterms:title")
    if isinstance(title, str) and title.startswith(outer):
        # The complete provider caption remains in the source companion.
        if re.match(r"\s*(?:Isolation host|Suspected epidemiological origin)\s*:", title[len(outer):], re.I):
            country["dcterms:title"] = outer
            changes["evaCollectionCountryCaption"] += 1


def normalize_eva_method_labels(record, changes):
    for field, labels in EVA_METHOD_LABELS.items():
        original = record.get(field)
        if not original:
            continue
        terms = {label.casefold(): label for label in labels}
        values = as_list(original)
        if not all(isinstance(value, str) for value in values):
            continue
        pieces = [piece.strip().casefold() for value in values for piece in value.split(",")]
        if not all(piece in terms for piece in pieces):
            continue
        mapped = list(dict.fromkeys(terms[piece] for piece in pieces))
        result = mapped if isinstance(original, list) or len(mapped) > 1 else mapped[0]
        if original != result:
            record[field] = result
            changes["evaControlledTerm:" + field] += 1
    field = "EVORAO:proteinPurification"
    value = record.get(field)
    if isinstance(value, str) and re.fullmatch(r"\s*>\s*95\s*%\s*", value):
        record[field] = "Greater than 95 percent"
        changes["evaControlledTerm:" + field] += 1


def eva_sop_file(value, changes):
    if not isinstance(value, str) or not value.strip() or any(c.isspace() for c in value):
        return value
    try:
        url = urlsplit(value)
    except ValueError:
        return value
    if url.scheme not in ("http", "https") or not url.hostname:
        return value
    name = unquote(url.path.rsplit("/", 1)[-1])
    if not name.lower().endswith(".pdf"):
        return value
    changes["evaSopPdfAsFile"] += 1
    return {"@type": "EVORAO:File", "foaf:name": name,
            "EVORAO:contentUrl": value, "EVORAO:format": "application/pdf"}


def preserve_bundle_variant_labels(record, changes):
    note = record.get("skos:note", "")
    if not isinstance(note, str):
        return
    identifications = as_list(record.get("EVORAO:pathogenIdentification"))
    if len(identifications) != 1:
        return
    identification = identifications[0]
    if not isinstance(identification, dict) or "@id" in identification:
        return
    variants = identification.get("EVORAO:variant")
    if not isinstance(variants, list) or len(variants) < 2:
        return
    if not all(isinstance(v, dict) and set(v) == {"@type", "dcterms:title"}
               and v["@type"] == "EVORAO:Variant" and isinstance(v["dcterms:title"], str)
               and v["dcterms:title"].strip() for v in variants):
        return
    labels = list(dict.fromkeys(v["dcterms:title"] for v in variants))
    if len(labels) == 1:
        identification["EVORAO:variant"] = variants[0]
    else:
        caption = "Variants listed by EVA for this bundle: " + "; ".join(labels)
        note = note + "\n" + caption if note else caption
        record["skos:note"] = note
        del identification["EVORAO:variant"]
    changes["evaBundleVariantList"] += 1


EVA_TAG_LABELS = {"His Cterm", "His Nterm", "FLAG-Tag", "Strep", "GST", "TRX"}


def remove_redundant_eva_accession(record, changes):
    field = "EVORAO:accessionNumber"
    outer = as_list(record.get(field))
    if not outer or not all(isinstance(value, str) and value.strip() for value in outer):
        return
    supplied = set()
    for sequence in as_list(record.get("EVORAO:sequence")):
        if not isinstance(sequence, dict) or sequence.get("@type") != "EVORAO:Sequence":
            continue
        for ref in as_list(sequence.get("EVORAO:sequenceReference")):
            if (isinstance(ref, dict) and ref.get("@type") == "EVORAO:SequenceReference"
                    and ref.get("EVORAO:sequenceProvider") == "GenBank"):
                supplied.update(value for value in as_list(ref.get(field)) if isinstance(value, str))
    if supplied.issuperset(outer):
        del record[field]
        changes["evaDuplicateProductAccessionRemoved"] += 1


def nest_eva_part_fields(record, changes):
    """Project existing inline fields onto the EVORAO 1.2 containment paths."""
    origins = as_list(record.get("EVORAO:biologicalMaterialOrigin"))
    if len(origins) != 1 or not isinstance(origins[0], dict) or "@id" in origins[0]:
        return
    parts = as_list(origins[0].get("EVORAO:biologicalPartOrigin"))
    if not parts or any(not isinstance(p, dict) or "@id" in p or p.get("@type") not in
                        ("EVORAO:NaturalPartOrigin", "EVORAO:SyntheticPartOrigin") for p in parts):
        return
    wrapper = "EVORAO:recombinantPartIdentification"
    label = "EVORAO:partIdentification"
    reference = "EVORAO:sequence"
    for part in parts:
        name = part.get(label)
        if wrapper in part or not isinstance(name, str) or not name.strip():
            continue
        # Treat the values as opaque. Never take a field from a sibling part.
        nested = {"@type": "EVORAO:RecombinantPartIdentification", label: part.pop(label)}
        if reference in part:
            nested[reference] = part.pop(reference)
        part[wrapper] = nested
        changes["evaInlinePartFieldsNested"] += 1

    description = "EVORAO:descriptionOfModificationsMadeFromTheReferenceSequences"
    text = record.get(description)
    targets = [p for p in parts if p["@type"] == "EVORAO:SyntheticPartOrigin"]
    if len(targets) == 1 and isinstance(text, str) and text.strip() and description not in targets[0]:
        targets[0][description] = record.pop(description)
        changes["evaDescriptionOnSingleEligiblePart"] += 1


def preserve_eva_reference_credit(record, changes):
    """Keep bibliographic credits on classes without an EVORAO 1.2 sequence property."""
    if record.get("@type") not in ("EVORAO:Antibody", "EVORAO:Hybridoma"):
        return
    sequence, ref = "EVORAO:sequence", "EVORAO:sequenceReference"
    node = record.get(sequence)
    note = record.get("skos:note", "")
    if (not isinstance(note, str) or not isinstance(node, dict) or set(node) != {"@type", ref}
            or node["@type"] != "EVORAO:Sequence"):
        return
    entries = as_list(node[ref])
    if not entries:
        return
    lines = []
    provider, number = "EVORAO:sequenceProvider", "EVORAO:accessionNumber"
    for entry in entries:
        if (not isinstance(entry, dict) or set(entry) != {"@type", provider, number}
                or entry["@type"] != "EVORAO:SequenceReference"
                or any(not isinstance(entry[k], str) or not entry[k].strip() for k in (provider, number))):
            return
        credit = f"Sequence reference supplied by EVA: {entry[provider]} ({entry[number]})"
        if credit not in lines and credit not in note.splitlines():
            lines.append(credit)
    record["skos:note"] = "\n".join(([note] if note else []) + lines)
    del record[sequence]
    changes["evaBibliographicCreditInNote"] += 1


def align_eva_product_fields(record, changes):
    kind = record.get("@type")
    if kind in ("EVORAO:Virus", "EVORAO:NucleicAcid", "EVORAO:Protein", "EVORAO:Antibody", "EVORAO:Hybridoma"):
        remove_redundant_eva_accession(record, changes)
    if kind in ("EVORAO:Virus", "EVORAO:NucleicAcid", "EVORAO:Antibody", "EVORAO:DetectionKit"):
        if "EVORAO:specialFeature" in record:
            del record["EVORAO:specialFeature"]
            changes["evaSpecialFeatureOutsideReleaseDomain"] += 1
    restored = restore_eva_variant_label(record)
    if restored:
        changes["evaVariantLabelCommaRestored"] += restored
    if kind == "EVORAO:Bundle":
        preserve_bundle_variant_labels(record, changes)
    if kind == "EVORAO:DetectionKit" and "EVORAO:standardOperatingProcedureFile" in record:
        field = "EVORAO:standardOperatingProcedureFile"
        value = record[field]
        record[field] = ([eva_sop_file(item, changes) for item in value]
                         if isinstance(value, list) else eva_sop_file(value, changes))
    if kind in ("EVORAO:Protein", "EVORAO:NucleicAcid"):
        field = "EVORAO:tagSequence"
        value = record.get(field)
        if value == "No Tag" and isinstance(record.get("skos:note", ""), str):
            note = record.get("skos:note", "")
            record["skos:note"] = (note + "\n" if note else "") + "EVA tag annotation: No Tag"
            del record[field]
            changes["evaExplicitNoTag"] += 1
        elif isinstance(value, str) and value in EVA_TAG_LABELS:
            record[field] = labelled_reference(value, "EVORAO:TagSequence", changes)


def normalize_source_fields(record, source, changes, doi_repairs=None):
    if source == "ERINHA":
        identification = record.get("EVORAO:pathogenIdentification")
        for item in as_list(identification):
            taxon = item.get("EVORAO:taxon") if isinstance(item, dict) else None
            if (isinstance(taxon, dict) and taxon.get("@type") == "EVORAO:Taxon"
                    and taxon.get("dcterms:title") == "Orthoeboavirus restonense"):
                taxon["dcterms:title"] = "Orthoebolavirus restonense"
                changes["erinhaTaxonLabelSpelling"] += 1
        status = normalize_service_scope(identification, record, "skos:note")
        if status:
            changes[status] += 1
    if source == "FAIRsharing":
        for org in as_list(record.get("EVORAO:provider")):
            if isinstance(org, dict) and org.get("@type") == "EVORAO:ResearchInfrastructure":
                org["@type"] = ["EVORAO:ResearchInfrastructure", "EVORAO:Provider"]
                changes["infrastructureInProviderRole"] += 1
        identification = record.get("EVORAO:pathogenIdentification")
        if isinstance(identification, dict) and "EVORAO:pathogenType" not in identification:
            taxon = identification.get("EVORAO:taxon")
            if (isinstance(taxon, dict) and taxon.get("EVORAO:taxonomicId") == "NCBITaxon:10239"
                    and taxon.get("dcterms:title") == "Viruses"):
                identification["EVORAO:pathogenType"] = "Virus"
                changes["classFromDeclaredVirusesTaxon"] += 1
    if source == "European Virus Archive":
        if combine_originator_credit(record):
            changes["evaSingleOriginatorCredit"] += 1
        align_eva_product_fields(record, changes)
        correct_eva_country_caption(record, changes)
        normalize_eva_method_labels(record, changes)
        normalize_eva_sequence_notice(record, changes)
        previous_name = record.get("EVORAO:previouslyKnownAs")
        note = record.get("skos:note", "")
        if isinstance(previous_name, str) and previous_name.strip() and isinstance(note, str):
            history = "Previously known as: " + previous_name
            record["skos:note"] = note + "\n" + history if note else history
            del record["EVORAO:previouslyKnownAs"]
            changes["previousNamePreservedInNote"] += 1
        amount = record.get("EVORAO:unitCost")
        if type(amount) in (int, float) and Decimal(str(amount)).is_finite():
            record["EVORAO:unitCost"] = {"@type": "xsd:decimal", "@value": format(Decimal(str(amount)), "f")}
            changes["costTypedAsDecimal"] += 1
        doi = record.get("EVORAO:doi")
        if isinstance(doi, str):
            if doi_repairs and doi.strip() in doi_repairs:
                doi = doi_repairs[doi.strip()]
                changes["doiPrefixVerifiedWithCrossref"] += 1
            # A comma or semicolon can occur inside a DOI. Split only when the
            # separator is followed by whitespace and another DOI.
            prefix = r"(?:(?:doi:\s*|doi\s+))?(?:(?:https?://)?(?:dx[.])?doi[.]org/)?"
            pieces = re.split(r"[,;]\s+(?=" + prefix + r"10[.][0-9]{4,9}/)", doi.strip(), flags=re.I)
            values = [re.sub("^" + prefix, "", part, flags=re.I) for part in pieces]
            if all(re.fullmatch(r"10[.][0-9]{4,9}/[^\s]+", v)
                   and len(re.findall(r"10[.][0-9]{4,9}/", v)) == 1 for v in values):
                nodes = [{"@type": "EVORAO:Doi", "dcterms:title": v} for v in values]
                record["EVORAO:doi"] = nodes[0] if len(nodes) == 1 else nodes
                changes["doiTypedAsTerm"] += 1


# Explicit missing-data marker for required free-text properties in the
# publication profile. It describes the export; it is never a measured value.
NOT_REPORTED = "Not reported"
STORAGE_CLASSES = {"EVORAO:Antibody", "EVORAO:Hybridoma", "EVORAO:Protein", "EVORAO:Bundle",
                   "EVORAO:DetectionKit", "EVORAO:NucleicAcid", "EVORAO:Virus"}
REPORTABLE_TEXT = ("EVORAO:storageConditions", "EVORAO:shippingConditions", "EVORAO:titer")


def supplied_text_fields(graph):
    # JSON-LD merges descriptions of the same subject across separate records.
    # An embedded description can supply a value absent on its top-level record.
    supplied = defaultdict(set)
    pending = list(graph)
    while pending:
        node = pending.pop()
        if isinstance(node, list):
            pending.extend(node)
        elif isinstance(node, dict):
            identifier = node.get("@id")
            if isinstance(identifier, str):
                for field in (*REPORTABLE_TEXT, "dct:description", "dcterms:description", "dcat:theme", "EVORAO:category",
                              "EVORAO:keywords", "dcat:keyword", "EVORAO:collection", "EVORAO:availability"):
                    if field in node:
                        supplied[identifier].add(field)
            pending.extend(value for value in node.values() if isinstance(value, (list, dict)))
    return supplied


def mark_unreported_eva_text(record, supplied, changes):
    classes = set(as_list(record.get("@type")))
    fields = []
    if classes & STORAGE_CLASSES:
        fields.extend(("EVORAO:storageConditions", "EVORAO:shippingConditions"))
    if "EVORAO:Virus" in classes:
        fields.append("EVORAO:titer")
    for field in fields:
        if field not in supplied.get(record["@id"], set()):
            record[field] = NOT_REPORTED
            changes["unreported:" + field] += 1


def eva_kit_member_aliases(graph, catalogue):
    """Match owner-prefixed kit references to corroborated catalogue identities."""
    masters = defaultdict(set)
    references = defaultdict(set)
    for row in graph:
        if row.get("search:publisherName") != "European Virus Archive":
            continue
        sku = row.get("EVORAO:refSku")
        if row.get("@type") == "EVORAO:DetectionKit" and isinstance(sku, str) and sku:
            masters[sku].add(row["@id"])
        if row.get("@type") != "EVORAO:Bundle":
            continue
        prefix, _, owner_sku = row["@id"].rpartition(":")
        if owner_sku != sku or not re.fullmatch(r"urn:evorao:EVA:[^:]+", prefix):
            continue
        for member in as_list(row.get("EVORAO:itemsOfTheBundle")):
            if not isinstance(member, dict) or member.get("@type") != "EVORAO:DetectionKit":
                continue
            member_sku = member.get("EVORAO:refSku")
            if isinstance(member_sku, str) and member.get("@id") == prefix + ":" + member_sku:
                references[member_sku].add(member["@id"])
    aliases = {}
    for sku, ids in references.items():
        if len(masters[sku]) == 1:
            master = next(iter(masters[sku]))
            if master in ids:
                aliases.update({alias: master for alias in ids if alias not in catalogue})
    return aliases


def bundle_member_descriptions(graph, catalogue, aliases, supplied):
    captions = defaultdict(set)
    for row in graph:
        if row.get("search:publisherName") != "European Virus Archive" or row.get("@type") != "EVORAO:Bundle":
            continue
        for member in as_list(row.get("EVORAO:itemsOfTheBundle")):
            if not isinstance(member, dict):
                continue
            identifier = member.get("@id")
            if not identifier or identifier in catalogue or identifier in aliases:
                continue
            if supplied.get(identifier, set()) & {"dct:description", "dcterms:description"}:
                continue
            cls, title = member.get("@type"), member.get("dcterms:title")
            if isinstance(cls, str) and cls.startswith("EVORAO:") and isinstance(title, str) and title.strip():
                caption = re.sub(r"(?<=[a-z])(?=[A-Z])", " ", cls.split(":", 1)[1])
                captions[identifier].add(f"{caption.capitalize()} — {title.strip()}")
    return {identifier: next(iter(texts)) for identifier, texts in captions.items() if len(texts) == 1}


def bundle_collection_signatures(graph):
    signatures = defaultdict(set)
    for row in graph:
        if row.get("search:publisherName") != "European Virus Archive" or row.get("@type") != "EVORAO:Bundle":
            continue
        collection = row.get("EVORAO:collection")
        signature = None
        if isinstance(collection, dict) and collection.get("@type") == "EVORAO:Collection" and collection_key(row, collection):
            signature = json.dumps(collection, sort_keys=True, ensure_ascii=False)
        for item in as_list(row.get("EVORAO:itemsOfTheBundle")):
            if isinstance(item, dict) and item.get("@id"):
                signatures[item["@id"]].add(signature)
    return {key: next(iter(values)) for key, values in signatures.items() if None not in values and len(values) == 1}


def describe_bundle_member_metadata(record, catalogue, supplied, signatures, listed_skus, changes):
    for member in as_list(record.get("EVORAO:itemsOfTheBundle")):
        if not isinstance(member, dict) or not member.get("EVORAO:refSku"):
            continue
        identifier, cls = member.get("@id"), member.get("@type")
        if not identifier or identifier in catalogue or not isinstance(cls, str) or cls not in STORAGE_CLASSES:
            continue
        fields = supplied.get(identifier, set())
        # Report catalogue coverage, never the stock status of the enclosing bundle.
        sku = member.get("EVORAO:refSku")
        if (isinstance(sku, str) and sku.strip() and sku.strip().casefold() not in listed_skus
                and "EVORAO:availability" not in fields):
            member["EVORAO:availability"] = "Not listed separately in this catalogue"
            changes["evaMemberNotListedSeparately"] += 1
        label = re.sub(r"(?<=[a-z])(?=[A-Z])", " ", cls.split(":")[1]).capitalize()
        if not fields.intersection({"dcat:theme", "EVORAO:category"}):
            member["dcat:theme"] = {"@id": "_:publicationCategory" + cls.split(":")[1],
                                    "@type": "EVORAO:ProductCategory", "dcterms:title": label}
            changes["bundleThemeFromProductClass"] += 1
        if not fields.intersection({"EVORAO:keywords", "dcat:keyword"}):
            member["dcat:keyword"] = [label]
            add_keyword_nodes(member)
            changes["bundleKeywordFromProductClass"] += 1
        collection = record.get("EVORAO:collection")
        if "EVORAO:collection" not in fields and identifier in signatures and isinstance(collection, dict):
            if "@id" not in collection:
                digest = hashlib.sha256(signatures[identifier].encode()).hexdigest()
                collection["@id"] = "_:publicationBundleCollection" + digest
                identify_shared_service_nodes(collection, collection["@id"])
            member["EVORAO:collection"] = {"@id": collection["@id"]}
            changes["bundleMemberCollectionFromOwner"] += 1


def align_bundle_titles(record, catalogue, aliases, descriptions, changes):
    for member in as_list(record.get("EVORAO:itemsOfTheBundle")):
        if not isinstance(member, dict):
            continue
        identifier = member.get("@id")
        if identifier in descriptions:
            member["dcterms:description"] = descriptions[identifier]
            changes["bundleMemberDescriptionFromTypeAndTitle"] += 1
        target = aliases.get(identifier, identifier)
        item = catalogue.get(target)
        if (item is None or not member.get("EVORAO:refSku") or item.get("EVORAO:refSku") != member["EVORAO:refSku"]
                or item.get("@type") != member.get("@type")):
            continue
        if identifier != target:
            member["@id"] = target
            changes["bundleKitIdFromCorroboratedCatalogueRecord"] += 1
        current = item.get("dcterms:title")
        if isinstance(current, str) and current.strip() and member.get("dcterms:title") != current:
            member["dcterms:title"] = current
            changes["bundleTitleFromSameCatalogueRecord"] += 1


ORIGIN_PART_TYPES = {
    "natural origin": "EVORAO:NaturalPartOrigin",
    "synthetic origin": "EVORAO:SyntheticPartOrigin",
}


def structure_declared_origin(origin, label, changes):
    labels = [word.strip().casefold() for word in re.split(r"[,;/+&|-]", label)]
    if not labels or any(word not in ORIGIN_PART_TYPES for word in labels):
        return
    types = {ORIGIN_PART_TYPES[word] for word in labels}
    part_key, source_key = "EVORAO:biologicalPartOrigin", "EVORAO:biologicalSourceType"
    if "@id" in origin:
        return
    parts = as_list(origin.get(part_key))
    if any(not isinstance(p, dict) or not isinstance(p.get("@type"), str) for p in parts):
        return
    existing_types = {p["@type"] for p in parts}
    if parts and existing_types != types:
        changes["originCaptionConflict"] += 1
        return
    includes_natural = "natural origin" in labels
    value = origin.get(source_key)
    mixed = (len(types) == 2 and existing_types == types and isinstance(value, list)
             and all(type(v) is bool for v in value) and set(value) == {True, False})
    if source_key in origin and value is not includes_natural and not mixed:
        changes["originCaptionConflict"] += 1
        return
    if source_key not in origin or mixed:
        origin[source_key] = includes_natural
        changes["sourceTypeFromDeclaredOrigin"] += 1
    if part_key not in origin:
        nodes = [{"@type": ORIGIN_PART_TYPES[word]} for word in dict.fromkeys(labels)]
        origin[part_key] = nodes[0] if len(nodes) == 1 else nodes
        changes["partTypeFromDeclaredOrigin"] += 1


PROTEIN_MODIFICATION_DEFAULT = (
    "EVA assigns false when the reference-modification flag is unreported for this synthetic protein part."
)


PROTEIN_RECOMBINANT_DEFAULT = (
    "EVA assigns false when the recombinant-material flag is unreported for this protein."
)


def apply_eva_protein_origin_defaults(record, origin, changes):
    if (record.get("@type") != "EVORAO:Protein" or "@id" in origin
            or origin.get("EVORAO:biologicalSourceType") is not False):
        return
    parts = as_list(origin.get("EVORAO:biologicalPartOrigin"))
    if len(parts) != 1 or not isinstance(parts[0], dict):
        return
    part = parts[0]
    if part.get("@type") != "EVORAO:SyntheticPartOrigin" or "@id" in part:
        return

    flag = "EVORAO:recombinantMaterial"
    nodes = (record, origin, part)
    supplied = any(flag in node or "EVORAO:recombinantPartIdentification" in node for node in nodes)
    # Free text can indicate a conflicting declaration. Leave those cases for review.
    captions = [record.get(key, "") for key in ("dcterms:title", "dcterms:description", "skos:note")]
    if (not supplied and all(isinstance(text, str) for text in captions)
            and not any(re.search(r"recombin|fusion", text, re.I) for text in captions)):
        origin[flag] = False
        record["skos:note"] += "\n" + PROTEIN_RECOMBINANT_DEFAULT
        changes["evaProteinRecombinantDefault"] += 1
    flag = "EVORAO:modificationsFromTheReferenceSequences"
    description = "EVORAO:descriptionOfModificationsMadeFromTheReferenceSequences"
    if any(flag in node or description in node for node in (record, origin, part)):
        return
    part[flag] = False
    record["skos:note"] += "\n" + PROTEIN_MODIFICATION_DEFAULT
    changes["evaProteinReferenceModificationDefault"] += 1


def preserve_origin_label(record, changes):
    origins = as_list(record.get("EVORAO:biologicalMaterialOrigin"))
    if len(origins) != 1 or not isinstance(origins[0], dict) or origins[0].get("@type") != "EVORAO:BiologicalMaterialOrigin":
        return
    origin = origins[0]
    label = origin.get("dcterms:description")
    note = record.get("skos:note", "")
    if not isinstance(label, str) or not isinstance(note, str):
        return
    # The EVA export uses these short category captions on the origin object.
    # Keep the original display caption alongside its structured representation.
    if re.fullmatch(r"(?:natural|synthetic) origin(?:\s*[,;/+&|-]\s*(?:natural|synthetic) origin)?", label, re.I):
        structure_declared_origin(origin, label, changes)
        caption = "Biological material origin: " + label
        record["skos:note"] = note + "\n" + caption if note else caption
        if label.strip().casefold() == "synthetic origin":
            apply_eva_protein_origin_defaults(record, origin, changes)
        del origin["dcterms:description"]
        changes["originCaptionPreservedInNote"] += 1


def split_reviewed_scopes(record, aliases, cache, ncbi_root, changes):
    """Represent EVA's independently declared general and named taxonomic scopes."""
    pid = record.get("EVORAO:pathogenIdentification")
    allowed = {"@type", "EVORAO:pathogenName", "EVORAO:taxon", "EVORAO:pathogenType", "EVORAO:hostType"}
    if (not ncbi_root or not isinstance(pid, dict) or set(pid) - allowed
            or pid.get("@type") != "EVORAO:PathogenIdentification" or pid.get("EVORAO:pathogenType") != "Virus"):
        return
    names, taxon = pid.get("EVORAO:pathogenName"), pid.get("EVORAO:taxon")
    if (not isinstance(names, list) or len(names) != 2 or not isinstance(taxon, dict)
            or set(taxon) != {"@type", "dcterms:title"} or taxon["@type"] != "EVORAO:Taxon"
            or not isinstance(taxon["dcterms:title"], str)):
        return
    if not all(isinstance(n, dict) and isinstance(n.get("dcterms:title"), str) for n in names):
        return
    labels = [n["dcterms:title"] for n in names]
    specific = [label for label in labels if label in aliases]
    if labels.count("Any virus") != 1 or len(specific) != 1:
        return
    original = specific[0]
    terms = [v.strip() for v in taxon["dcterms:title"].split(",")]
    if sorted(terms) != sorted([original, "Viruses"]):
        return
    entry = aliases[original]
    row = cache.get(original)
    if isinstance(row, dict):
        live = row.get("_evora_target") or row.get("current") or row.get("final")
        if live:
            if (not isinstance(live, dict) or live.get("ictv_id") != entry["ictv_id"]
                    or not isinstance(live.get("msl"), str) or not re.fullmatch(r"MSL[0-9]+(?:[.]v[0-9]+)?", live["msl"])
                    or not live.get("label") or live.get("is_obsolete")
                    or live.get("iri") != f"http://ictv.global/id/{live['msl']}/{live['ictv_id']}"):
                return
            entry = live
    note = record.get("skos:note", "")
    shared_host = pid.get("EVORAO:hostType", "")
    if not isinstance(note, str) or not isinstance(shared_host, str):
        return
    release = {"@type": "EVORAO:Taxonomy", "dcterms:title": "ICTV", "dcat:version": entry["msl"],
               "EVORAO:versionDataProvider": {"@type": "EVORAO:DataProvider", "dcterms:title": "ICTV via OLS4"}}
    primary = {"@type": "EVORAO:Taxon", "dcterms:title": entry["label"], "EVORAO:taxonomicId": entry["ictv_id"],
               "EVORAO:iri": entry["iri"], "EVORAO:taxonomy": convert(release, changes)}
    general = {"@type": "EVORAO:Taxon", "dcterms:title": "Viruses", "EVORAO:taxonomicId": ncbi_root}
    record["EVORAO:pathogenIdentification"] = [
        {"@type": pid["@type"], "EVORAO:pathogenType": "Virus", "EVORAO:pathogenName": name,
         "EVORAO:taxon": general if label == "Any virus" else primary}
        for name, label in zip(names, labels)]
    if shared_host:
        caption = "Host type supplied for the combined source entry: " + shared_host
        record["skos:note"] = note + "\n" + caption if note else caption
    changes["separateNamedAndGeneralTaxonScopes"] += 1


def group_inline_eva_titles(record, changes):
    """Use one display title per identification, keeping the source list in the companion."""
    for item in as_list(record.get("EVORAO:pathogenIdentification")):
        if (not isinstance(item, dict) or item.get("@type") != "EVORAO:PathogenIdentification"
                or "@id" in item or len(as_list(item.get("EVORAO:taxon"))) != 1):
            continue
        key = "EVORAO:pathogenName"
        names = item.get(key)
        if not isinstance(names, list) or len(names) < 2:
            continue
        # Do not discard identifiers, alternate names, translations or other metadata.
        if not all(isinstance(n, dict) and set(n) == {"@type", "dcterms:title"}
                   and n["@type"] == "EVORAO:VirusName" and isinstance(n["dcterms:title"], str)
                   and n["dcterms:title"].strip() for n in names):
            continue
        titles = list(dict.fromkeys(n["dcterms:title"] for n in names))
        # A general scope is a distinct assertion, not part of a specific title.
        if any(title.strip().casefold() == "any virus" for title in titles):
            continue
        item[key] = {"@type": names[0]["@type"], "dcterms:title": "; ".join(titles)}
        changes["evaInlineNameListsGrouped"] += 1


def publication_document(portal, generated=None, cache=None, changes=None, doi_repairs=None):
    parent_ids = parent_ids_from_cache(cache or {})
    ncbi_root = verified_viruses_root(cache or {})
    aliases_file = Path(__file__).parent / "eva-data" / "verified-taxon-aliases.json"
    taxon_aliases = json.loads(aliases_file.read_bytes())
    classes, genera = supplied_classes(portal["@graph"], parent_ids)
    eva_types = sorted({"https://w3id.org/evorao/" + value.split(":", 1)[1]
                        for record in portal["@graph"] if record.get("search:publisherName") == "European Virus Archive"
                        for value in as_list(record.get("@type")) if value.startswith("EVORAO:")})
    if changes is None:
        changes = Counter()
    if generated is None:
        generated = Counter()
    catalogue = {item["@id"]: item for item in portal["@graph"]}
    modified = next((item.get("dcterms:modified") for item in portal["@graph"]
                     if item.get("@type") == "dcat:Catalog"), None)
    export_day = calendar_day(modified[:10]) if isinstance(modified, str) else None
    aliases = eva_kit_member_aliases(portal["@graph"], catalogue)
    signatures = bundle_collection_signatures(portal["@graph"])
    listed_skus = {sku.strip().casefold() for item in catalogue.values()
                   for sku in as_list(item.get("EVORAO:refSku")) if isinstance(sku, str)}
    members = collection_members(portal["@graph"])
    supplied = supplied_text_fields(portal["@graph"])
    descriptions = bundle_member_descriptions(portal["@graph"], catalogue, aliases, supplied)
    context = dict(portal["@context"])
    for key in URI_LITERALS:
        context[key] = {"@type": "xsd:anyURI"}
    graph = []
    for source in portal["@graph"]:
        record = convert(source, changes)
        if source["@type"] != "dcat:Catalog":
            if source.get("search:publisherName") == "European Virus Archive":
                if reconcile_eva_collection_date(record, export_day.year if export_day else None):
                    changes["evaCollectionDateReconciled"] += 1
            normalize_source_fields(record, source.get("search:publisherName"), changes, doi_repairs)
            attribute_service_homepages(record, source.get("search:publisherName"), changes)
            if source.get("search:publisherName") == "FAIRsharing":
                preserve_fairsharing_provenance(record, changes)
            if source.get("search:publisherName") == "European Virus Archive":
                split_reviewed_scopes(record, taxon_aliases, cache or {}, ncbi_root, changes)
                group_inline_eva_titles(record, changes)
                preserve_origin_label(record, changes)
                nest_eva_part_fields(record, changes)
                preserve_eva_reference_credit(record, changes)
                align_bundle_titles(record, catalogue, aliases, descriptions, changes)
                describe_eva_feed(record, eva_types)
                mark_unreported_eva_text(record, supplied, changes)
                for member in as_list(record.get("EVORAO:itemsOfTheBundle")):
                    if (isinstance(member, dict) and member.get("EVORAO:refSku") and member.get("@id")
                            and member["@id"] not in catalogue):
                        mark_unreported_eva_text(member, supplied, changes)
            reconcile_record(record, parent_ids, classes, genera, changes, ncbi_root,
                             eva_provenance=source.get("search:publisherName") == "European Virus Archive")
            if source.get("search:publisherName") == "ERINHA":
                for identification in as_list(record.get("EVORAO:pathogenIdentification")):
                    if (isinstance(identification, dict) and "@id" not in identification
                            and identification.get("@type") == "EVORAO:PathogenIdentification"
                            and "EVORAO:pathogenType" not in identification):
                        identification["EVORAO:pathogenType"] = "Virus"
                        changes["erinhaVirusCatalogueScope"] += 1
            for origin in as_list(record.get("EVORAO:biologicalMaterialOrigin")):
                if isinstance(origin, dict):
                    for part in as_list(origin.get("EVORAO:biologicalPartOrigin")):
                        if isinstance(part, dict) and part.get("@type") == "EVORAO:NaturalPartOrigin" and "EVORAO:collectionDate" in part:
                            part["EVORAO:collectionDate"] = collection_datetime(part["EVORAO:collectionDate"], changes)
            describe_collections(record, source, members, generated)
            add_keyword_nodes(record)
            if source.get("search:publisherName") == "European Virus Archive" and record.get("@type") == "EVORAO:Bundle":
                describe_bundle_member_metadata(record, catalogue, supplied, signatures, listed_skus, changes)
            # Legacy records sometimes carry the publisher name only in the projection.
            publisher = source.get("search:publisherName")
            if publisher and "dcterms:publisher" not in record:
                record["dcterms:publisher"] = {"@type": "foaf:Organization", "foaf:name": publisher}
            if source.get("search:publisherName") == "European Virus Archive":
                add_eva_catalogue_notice(record, changes)
        graph.append(record)
    return {"@context": context, "@graph": graph}


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    for arg in ("source", "destination", "evidence"):
        parser.add_argument(arg, type=Path)
    parser.add_argument("--ictv-cache", type=Path)
    parser.add_argument("--verify-doi-prefixes", action="store_true")
    args = parser.parse_args()
    source_path, destination, evidence = args.source, args.destination, args.evidence
    cache_bytes = args.ictv_cache.read_bytes() if args.ictv_cache else None
    changes = Counter()
    generated = Counter()
    source_bytes = source_path.read_bytes()
    portal = json.loads(source_bytes)
    doi_repairs = verified_doi_prefixes(portal) if args.verify_doi_prefixes else {}
    result = publication_document(portal, generated, json.loads(cache_bytes) if cache_bytes is not None else None,
                                  changes, doi_repairs)
    destination.write_text(json.dumps(result, ensure_ascii=False, separators=(",", ":")), encoding="utf-8")
    evidence.parent.mkdir(parents=True, exist_ok=True)
    audit = {"sourceSha256": hashlib.sha256(source_bytes).hexdigest(),
             "cacheSha256": hashlib.sha256(cache_bytes).hexdigest() if cache_bytes is not None else None,
             "changes": dict(changes), "doiPrefixRepairsVerifiedByCrossref": doi_repairs}
    if any(changes["unreported:" + field] for field in REPORTABLE_TEXT):
        audit["missingTextConvention"] = {
            "literal": NOT_REPORTED, "fields": list(REPORTABLE_TEXT),
            "meaning": "No assertion found for this EVA catalogue record in the merged source. Treat as missing data.",
            "scope": "Required text on EVA catalogue records and identified bundle-only members."}
    if changes["evaProteinRecombinantDefault"]:
        audit["proteinRecombinantConvention"] = PROTEIN_RECOMBINANT_DEFAULT
    if changes["evaProteinReferenceModificationDefault"]:
        audit["proteinReferenceModificationConvention"] = PROTEIN_MODIFICATION_DEFAULT
    if changes["collectionDateFromCalendarDay"]:
        audit["collectionDatePrecision"] = "Source calendar days are encoded at 00:00:00 without a timezone. The source supplies day precision."
    evidence.with_name("source-reconciliation.json").write_text(json.dumps(audit, indent=2) + "\n", encoding="utf-8")
    with evidence.open("w", newline="", encoding="utf-8") as stream:
        writer = csv.writer(stream)
        writer.writerow(["collection_id", "collection_title", "source_publisher", "snapshot_records",
                         "generated_description", "embeddings_filled"])
        for key in sorted(generated):
            writer.writerow([*key, generated[key]])
