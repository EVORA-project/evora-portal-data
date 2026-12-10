"""Cache explicit OLS identity annotations for parent links already present in the export."""
import argparse
from collections import defaultdict
import json
import os
import re
from pathlib import Path
import tempfile
import time
from urllib.error import HTTPError
from urllib.parse import quote
from urllib.request import Request, urlopen


def index_terms(cache):
    terms = defaultdict(set)
    parents = defaultdict(set)
    for name, row in cache.items():
        if name.startswith("_") or not isinstance(row, dict):
            continue
        for field in ("_evora_target", "current", "final", "obsolete"):
            term = row.get(field)
            if not isinstance(term, dict):
                continue
            version, iri, identifier, label = (term.get(k) for k in ("msl", "iri", "ictv_id", "label"))
            if not all(isinstance(v, str) and v for v in (version, iri, identifier, label)):
                continue
            terms[version, iri].add((label, identifier))
            parents[version, identifier, label].add((term.get("direct_parent_iri"), term.get("direct_parent_label")))
    for version, entries in cache.get("_parent_terms", {}).items():
        for iri, term in entries.items():
            if all(isinstance(term.get(k), str) and term[k] for k in ("label", "ictv_id")):
                terms[version, iri].add((term["label"], term["ictv_id"]))
    # In the ICTV ontology these release-scoped IRIs contain the stable ICTV
    # identifier. Verify the convention against explicit annotations for the
    # same namespace and MSL before reading it from an existing parent link.
    iri_pattern = re.compile(r"(https?://ictv[.]global/id/(MSL[0-9]+(?:[.]v[0-9]+)?)/)(ICTV[0-9]+)")
    conventions = defaultdict(set)
    for (version, iri), annotations in terms.items():
        match = iri_pattern.fullmatch(iri)
        if match and match[2] == version:
            conventions[match[1]].update(identifier == match[3] for _, identifier in annotations)
    labels = defaultdict(set)
    for (version, _, _), links in parents.items():
        for iri, label in links:
            if isinstance(iri, str) and isinstance(label, str) and label:
                labels[version, iri].add(label)
    for (version, iri), parent_labels in labels.items():
        if (version, iri) in terms or len(parent_labels) != 1:
            continue
        match = iri_pattern.fullmatch(iri)
        if match and match[2] == version and conventions[match[1]] == {True}:
            terms[version, iri].add((next(iter(parent_labels)), match[3]))
    return terms, parents


VIRUSES_ROOT_IRI = "http://purl.obolibrary.org/obo/NCBITaxon_10239"
VIRUSES_ROOT_ID = "NCBITaxon:10239"


def verified_viruses_root(cache):
    row = cache.get("Viruses")
    if not isinstance(row, dict) or row.get("status") != "current":
        return None
    current = row.get("current")
    for term in (current, row.get("_evora_target") or current):
        if (not isinstance(term, dict) or term.get("label") != "Viruses" or term.get("iri") != VIRUSES_ROOT_IRI
                or term.get("ictv_id") or term.get("msl")):
            return None
    return VIRUSES_ROOT_ID


def parent_ids_from_cache(cache):
    terms, parents = index_terms(cache)
    result = {}
    ncbi_root = verified_viruses_root(cache)
    for key, links in parents.items():
        if len(links) != 1:
            continue
        parent_iri, parent_label = next(iter(links))
        annotated = terms.get((key[0], parent_iri), set())
        if not annotated and ncbi_root and (parent_iri, parent_label) == (VIRUSES_ROOT_IRI, "Viruses"):
            result[(*key, parent_label)] = ncbi_root
        elif len(annotated) == 1:
            label, identifier = next(iter(annotated))
            if label == parent_label:
                result[(*key, label)] = identifier
    return result


def ictv_key(taxon):
    taxonomy = taxon.get("EVORAO:taxonomy")
    if not isinstance(taxonomy, dict) or taxonomy.get("dcterms:title") != "ICTV":
        return None
    key = (taxonomy.get("dcat:version"), taxon.get("EVORAO:taxonomicId"), taxon.get("dcterms:title"))
    return key if all(isinstance(v, str) and v.strip() for v in key) else None


def identified_taxa(record):
    identifications = record.get("EVORAO:pathogenIdentification")
    for identification in identifications if isinstance(identifications, list) else [identifications]:
        if not isinstance(identification, dict):
            continue
        taxon = identification.get("EVORAO:taxon")
        if isinstance(taxon, dict):
            key = ictv_key(taxon)
            if key:
                yield identification, taxon, key


def missing_parents(graph, terms, parents):
    requests = set()
    for record in graph:
        for _, taxon, key in identified_taxa(record):
            parent = taxon.get("EVORAO:parentTaxon")
            if not isinstance(parent, dict) or "EVORAO:taxonomicId" in parent:
                continue
            links = parents.get(key, set())
            if len(links) == 1:
                iri, label = next(iter(links))
                if iri and label == parent.get("dcterms:title") and (key[0], iri) not in terms:
                    requests.add((key[0], iri, label))
    return requests


def fetch_annotation(iri, timeout):
    encoded = quote(quote(iri, safe=""), safe="")
    url = "https://www.ebi.ac.uk/ols4/api/v2/ontologies/ictv/entities/" + encoded
    request = Request(url, headers={"Accept": "application/json"})
    with urlopen(request, timeout=timeout) as response:
        return json.load(response)


def string_value(value):
    if isinstance(value, list) and len(value) == 1:
        value = value[0]
    return value if isinstance(value, str) and value.strip() else None


def update_parent_terms(cache, requests, fetch=fetch_annotation):
    if not requests:
        return 0
    ordered = sorted(requests)
    # Resume the bounded pass on subsequent rebuilds, including after a 404.
    last = tuple(cache.get("_parent_lookup_cursor", []))
    split = next((i for i, key in enumerate(ordered) if key > last), 0)
    deadline = time.monotonic() + 60
    stored = 0
    for version, iri, label in (ordered[split:] + ordered[:split])[:24]:
        remaining = deadline - time.monotonic()
        if remaining < 1:
            break
        cache["_parent_lookup_cursor"] = [version, iri, label]
        try:
            raw = fetch(iri, min(8, remaining))
        except HTTPError as exc:
            if exc.code in (404, 410):
                continue
            print(f"::warning::OLS parent metadata unavailable (HTTP {exc.code}); retaining known annotations.")
            break
        except (OSError, ValueError):
            print("::warning::OLS parent metadata unavailable; retaining known annotations.")
            break
        if not isinstance(raw, dict):
            continue
        identifier = string_value(raw.get("http://purl.org/dc/terms/identifier"))
        actual_version = string_value(raw.get("http://www.w3.org/2002/07/owl#versionInfo"))
        actual_label = string_value(raw.get("label") or raw.get("http://www.w3.org/2000/01/rdf-schema#label"))
        if raw.get("iri") == iri and actual_label == label and actual_version == version and identifier:
            cache.setdefault("_parent_terms", {}).setdefault(version, {})[iri] = {"label": label, "ictv_id": identifier}
            stored += 1
    return stored


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("cache", type=Path)
    parser.add_argument("exports", type=Path, nargs="+")
    args = parser.parse_args()
    cache = json.loads(args.cache.read_bytes())
    terms, parents = index_terms(cache)
    needed = set()
    for source in args.exports:
        needed.update(missing_parents(json.loads(source.read_bytes())["@graph"], terms, parents))
    if not needed:
        print("All referenced parent annotations available or lacking a unique cached reference.")
        return
    count = update_parent_terms(cache, needed)
    print(f"Verified {count} additional parent annotations; {len(needed)} unique references needed checking.")
    target = None
    try:
        with tempfile.NamedTemporaryFile(dir=args.cache.parent, delete=False, mode="w", encoding="utf-8") as stream:
            target = Path(stream.name)
            json.dump(cache, stream, ensure_ascii=False, indent=2)
        os.replace(target, args.cache)
    finally:
        if target is not None:
            target.unlink(missing_ok=True)


if __name__ == "__main__":
    main()
