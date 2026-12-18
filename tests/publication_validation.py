"""Release-model integration tests used by the publication workflow."""
from collections import Counter
import copy
import csv
import hashlib
import json
import os
from pathlib import Path
import tempfile
import unittest

from scripts.build_publication_jsonld import publication_document, verified_doi_prefixes
from scripts.validate_publication_jsonld import check
from scripts.stage_publication_site import stage_site
from scripts.ictv_parent_annotations import index_terms, missing_parents, parent_ids_from_cache, update_parent_terms


class PublicationTests(unittest.TestCase):
    def test_erinha_taxon_spelling_preserves_source_and_other_properties(self):
        pid, taxon = "EVORAO:pathogenIdentification", "EVORAO:taxon"
        original = {"@type": "EVORAO:Taxon", "dcterms:title": "Orthoeboavirus restonense"}
        row = {"@id": "urn:fixture:spelling", "@type": "EVORAO:Service", "search:publisherName": "ERINHA",
               pid: {"@type": "EVORAO:PathogenIdentification", taxon: original}}
        def projected(record):
            return publication_document({"@context": {}, "@graph": [record]})["@graph"][0][pid][taxon]

        self.assertEqual(projected(row), {**original, "dcterms:title": "Orthoebolavirus restonense"})
        self.assertEqual(original["dcterms:title"], "Orthoeboavirus restonense")
        self.assertEqual(projected({**row, "search:publisherName": "Other"}), original)

    def test_confirmed_comma_inside_eva_variant_label(self):
        field = "EVORAO:variant"
        pid = "EVORAO:pathogenIdentification"
        def term(label):
            return {"@type": "EVORAO:Variant", "dcterms:title": label}

        def project(values, source="European Virus Archive"):
            record = {"@id": "urn:fixture:variant", "@type": "EVORAO:DetectionKit",
                      "search:publisherName": source, pid: {"@type": "EVORAO:PathogenIdentification",
                                                            field: values}}
            return publication_document({"@context": {}, "@graph": [record]})["@graph"][0][pid][field]

        left, right = term("20H/501Y.V2/Beta"), term("V2 (B.1.351)")
        full = term("20H/501Y.V2/Beta, V2 (B.1.351)")
        other = term("Another variant")
        self.assertEqual(project([left, right]), full)
        self.assertEqual(project([other, left, right]), [other, full])
        self.assertEqual(project(full), full)
        for values in ([right, left], [left, other, right], [left, {**right, "@id": "urn:fixture:named"}]):
            self.assertEqual(project(values), values)
        self.assertEqual(project([left, right], source="Other"), [left, right])

    def test_additional_confirmed_variant_labels(self):
        from scripts.eva_catalogue_metadata import restore_eva_variant_label
        for label in ("20I/501Y.V1/Alpha, V1 (B.1.1.7)", "20J/501Y.V3/Gamma, V3 (P.1)"):
            part = {"EVORAO:variant": [{"@type": "EVORAO:Variant", "dcterms:title": v}
                                       for v in label.split(", ")]}
            row = {"EVORAO:pathogenIdentification": part}
            self.assertEqual(restore_eva_variant_label(row), 1)
            self.assertEqual(part["EVORAO:variant"]["dcterms:title"], label)
            self.assertEqual(restore_eva_variant_label(row), 0)

    def test_source_scoped_publication_fields(self):
        def project(kind, fields, source="European Virus Archive"):
            node = {"@id": "urn:fixture:source", "@type": "EVORAO:" + kind,
                    "search:publisherName": source, **fields}
            return publication_document({"@context": {}, "@graph": [node]})["@graph"][0]

        sop = "EVORAO:standardOperatingProcedureFile"
        url = "https://example.org/files/Quality%20control.PDF?version=1"
        for value in (url, [url]):
            doc = project("DetectionKit", {sop: value})[sop]
            obj = doc[0] if isinstance(doc, list) else doc
            self.assertEqual(obj, {"@type": "EVORAO:File", "foaf:name": "Quality control.PDF",
                                   "EVORAO:contentUrl": url, "EVORAO:format": "application/pdf"})
        for value in ("https://example.org/page?file=doc.pdf", "not a URL", {"@id": "urn:existing"}):
            self.assertEqual(project("DetectionKit", {sop: value})[sop], value)
        tag = "EVORAO:tagSequence"
        self.assertEqual(project("Protein", {tag: "Strep"})[tag], {"@type": "EVORAO:TagSequence",
                                                                   "dcterms:title": "Strep"})
        doc = project("Protein", {tag: "No Tag", "skos:note": "Original note"})
        self.assertNotIn(tag, doc)
        self.assertEqual(doc["skos:note"], "Original note\nEVA tag annotation: No Tag")
        self.assertEqual(project("Protein", {tag: "Unrecognized"})[tag], "Unrecognized")
        feature = "EVORAO:specialFeature"
        self.assertNotIn(feature, project("Antibody", {feature: "example"}))
        self.assertEqual(project("Protein", {feature: "example"})[feature], "example")
        self.assertIn(feature, project("Antibody", {feature: "example"}, "Other"))

        pid, kind = "EVORAO:pathogenIdentification", "EVORAO:pathogenType"
        ids = [{"@type": "EVORAO:PathogenIdentification"},
               {"@type": "EVORAO:PathogenIdentification", kind: "Bacterium"},
               {"@id": "urn:fixture:existing", "@type": "EVORAO:PathogenIdentification"}]
        observed = project("Service", {pid: ids}, "ERINHA")[pid]
        self.assertEqual([o.get(kind) for o in observed], ["Virus", "Bacterium", None])
        self.assertNotIn(kind, project("Service", {pid: ids}, "Other")[pid][0])

        variant = "EVORAO:variant"
        labels = [{"@type": "EVORAO:Variant", "dcterms:title": label} for label in ("A", "B")]
        bundle = {pid: {"@type": "EVORAO:PathogenIdentification", variant: labels}}
        doc = project("Bundle", bundle)
        self.assertNotIn(variant, doc[pid])
        self.assertIn("A; B", doc["skos:note"])
        self.assertEqual(project("Service", bundle)[pid][variant], labels)
        separate = {pid: [bundle[pid], {"@type": "EVORAO:PathogenIdentification"}]}
        self.assertEqual(project("Bundle", separate)[pid][0][variant], labels)
        labels[0]["@id"] = "urn:fixture:variant"
        self.assertEqual(project("Bundle", bundle)[pid][variant], labels)

    def test_recombinant_default_only_on_unambiguous_eva_protein(self):
        flag = "EVORAO:recombinantMaterial"
        origin_key = "EVORAO:biologicalMaterialOrigin"
        def project(title="Example", kind="Protein", **origin_fields):
            record = {"@id": "urn:fixture:protein", "@type": "EVORAO:" + kind,
                      "search:publisherName": "European Virus Archive", "dcterms:title": title,
                      origin_key: {"@type": "EVORAO:BiologicalMaterialOrigin",
                                   "dcterms:description": "Synthetic origin", **origin_fields}}
            return publication_document({"@context": {}, "@graph": [record]})["@graph"][0]

        inferred = project()
        self.assertIs(inferred[origin_key][flag], False)
        self.assertIn("EVA assigns false when the recombinant-material flag", inferred["skos:note"])
        self.assertIs(project(**{flag: True})[origin_key][flag], True)
        for record in (project(kind="Virus"), project(kind="NucleicAcid"), project("Fusion protein"),
                       project("Recombinant protein"), project(**{"@id": "urn:fixture:shared"})):
            self.assertNotIn(flag, record[origin_key])

    def test_eva_country_caption_requires_matching_independent_value(self):
        field = "EVORAO:countryOfCollection"
        part_key = "EVORAO:biologicalPartOrigin"
        origin_key = "EVORAO:biologicalMaterialOrigin"

        def project(title, copies=1, **country_metadata):
            country = {"@type": "EVORAO:Country", "dcterms:title": title, **country_metadata}
            part = {"@type": "EVORAO:NaturalPartOrigin", field: country}
            node = {"@id": "urn:fixture:country", "@type": "EVORAO:NucleicAcid",
                    "search:publisherName": "European Virus Archive", field: "Australia",
                    origin_key: {"@type": "EVORAO:BiologicalMaterialOrigin", part_key: [part] * copies}}
            result = publication_document({"@context": {}, "@graph": [node]})["@graph"][0]
            self.assertEqual(country["dcterms:title"], title)
            return result[origin_key][part_key][0][field]["dcterms:title"], field in result

        for title in ("AustraliaIsolation host: example", "Australia Suspected epidemiological origin : example"):
            self.assertEqual(project(title), ("Australia", False))
            self.assertEqual(project(title, copies=2), (title, True))
            self.assertEqual(project(title, **{"@id": "urn:fixture:named-country"}), (title, True))
        for title in ("Australia, 2000", "Australiana", "ItalyIsolation host: example"):
            self.assertEqual(project(title), (title, True))

    def test_eva_controlled_terms_in_publication(self):
        method = "EVORAO:antibodyCharacterizationMethod"
        function = "EVORAO:typeOfFunctionalCharacterization"
        purity = "EVORAO:proteinPurification"

        def project(field, value, source="European Virus Archive"):
            node = {"@id": "urn:fixture:method", "@type": "EVORAO:Protein",
                    "search:publisherName": source, field: value}
            return publication_document({"@context": {}, "@graph": [node]})["@graph"][0][field]

        self.assertEqual(project(method, ["ELISA, Western Blot", "ELISA"]), ["ELISA", "Western blot"])
        self.assertEqual(project(method, "western blot"), "Western blot")
        self.assertEqual(project(method, ["ELISA"]), ["ELISA"])
        self.assertEqual(project(function, "Enzymatic, Antigenic"), ["Enzymatic", "Antigenic"])
        self.assertEqual(project(purity, ">95%"), "Greater than 95 percent")
        for value in (">=95%", "95%"):
            self.assertEqual(project(purity, value), value)
        for value in ("ELISA, Other", "ELISA,", ["ELISA", {"@id": "urn:fixture:method-name"}]):
            self.assertEqual(project(method, value), value)
        self.assertEqual(project(method, "Western Blot", source="ERINHA"), "Western Blot")

    def test_source_backed_mapping(self):
        record = {
            "@id": "urn:fixture:service", "@type": "EVORAO:Service",
            "EVORAO:category": {"@type": "EVORAO:ProductCategory", "dcterms:title": "Service"},
            "search:publisherName": "Example publisher", "dcat:keyword": ["One", "Two"],
            "EVORAO:keywords": [{"@type": "EVORAO:Keyword", "dcterms:title": "One", "skos:note": "Original"}],
            "EVORAO:collection": {"EVORAO:license": {"@id": "https://example.org/license",
                "@type": "EVORAO:License", "EVORAO:resourceUrl": "https://example.org/license",
                "EVORAO:licensingOrAttribution": "Source-specific credit"}},
        }
        portal = {"@context": {}, "@graph": [record]}
        original = copy.deepcopy(portal)
        candidate = publication_document(portal)
        doc = candidate["@graph"][0]
        self.assertEqual(original, portal)
        self.assertEqual(doc["dcat:theme"], record["EVORAO:category"])
        self.assertEqual(doc["dcterms:publisher"]["foaf:name"], "Example publisher")
        self.assertNotIn("search:publisherName", doc)
        self.assertEqual([n["dcterms:title"] for n in doc["EVORAO:keywords"]], ["One", "Two"])
        self.assertEqual(doc["EVORAO:keywords"][0]["skos:note"], "Original")
        statement = doc["EVORAO:collection"]["dcterms:license"]
        self.assertNotIn("@id", statement)
        self.assertEqual(statement["EVORAO:resourceUrl"], "https://example.org/license")
        self.assertEqual(statement["EVORAO:licensingOrAttribution"], "Source-specific credit")
        self.assertEqual(candidate["@context"]["EVORAO:accessPointUrl"], {"@type": "xsd:anyURI"})

    def test_data_provider_metadata_uses_adapter_evidence_and_preserves_overrides(self):
        def provider(title, **fields):
            return {"@type": "EVORAO:DataProvider", "dcterms:title": title, **fields}
        def collection(identifier, data):
            return {"@type": "EVORAO:Collection", "@id": identifier, "EVORAO:collectionDataProvider": data}
        nodes = [collection("https://fairsharing.org/7589/", provider("FAIRsharing")),
                 collection("https://example.org/7589", provider("FAIRsharing")),
                 provider("ERINHA"), provider("European Virus Archive"), provider("Other"),
                 provider("ICTV via OLS4", **{"EVORAO:weight": 1, "EVORAO:queryMethod": "POST",
                                             "EVORAO:contentType": "application/example"})]
        source = {"@context": {}, "@graph": [{"@id": "urn:example", "@type": "EVORAO:Service",
                  "example:nodes": nodes}]}
        mapped = publication_document(source)["@graph"][0]["example:nodes"]
        fair = mapped[0]["EVORAO:collectionDataProvider"]
        self.assertEqual(fair["dcat:endpointURL"], "https://api.fairsharing.org/fairsharing_records/7589")
        self.assertEqual(fair["EVORAO:providedEntityType"], "https://w3id.org/evorao/Collection")
        self.assertNotIn("dcat:endpointURL", mapped[1]["EVORAO:collectionDataProvider"])
        self.assertEqual(mapped[2]["EVORAO:providedEntityType"], "https://w3id.org/evorao/Service")
        self.assertEqual(mapped[2]["EVORAO:contentType"], "application/json")
        self.assertEqual(mapped[3]["EVORAO:queryMethod"], "GET")
        self.assertNotIn("EVORAO:contentType", mapped[3])
        self.assertEqual(mapped[4], {**nodes[4], "EVORAO:weight": 0})
        self.assertIn("{spreadsheetId}", mapped[2]["dcat:endpointURL"])
        self.assertEqual(mapped[5]["EVORAO:providedEntityType"], "https://w3id.org/evorao/Taxon")
        self.assertIn("/entities/", mapped[5]["dcat:endpointURL"])
        self.assertEqual({k: mapped[5][k] for k in nodes[5]}, nodes[5])

    def test_aliases_calendar_precision_and_publisher_homepages(self):
        org = {"@type": "EVORAO:ResearchInfrastructure", "foaf:name": "Test",
               "EVORAO:alternateName": ["Original", {"@type": "EVORAO:AlternateName", "dcterms:title": "Other"}]}
        def part(day):
            return {"@type": "EVORAO:NaturalPartOrigin", "EVORAO:collectionDate": day}
        provider = {"@type": "EVORAO:DataProvider", "dcterms:title": "FAIRsharing",
                    "EVORAO:homepage": "https://fairsharing.org/"}
        record = {"@type": "EVORAO:Service", "@id": "urn:fixture", "search:publisherName": "FAIRsharing",
                  "EVORAO:provider": org, "EVORAO:collection": {"EVORAO:collectionDataProvider": provider},
                  "EVORAO:biologicalMaterialOrigin": {"EVORAO:biologicalPartOrigin": [
                      part("2024-02-29"), part("2023-02-29"), part("2024"), part("2024-05-01T10:11:12Z")]}}
        doc = {"@context": {}, "@graph": [record]}
        original = copy.deepcopy(doc)
        audit = Counter()
        out = publication_document(doc, changes=audit)["@graph"][0]
        self.assertEqual(doc, original)
        self.assertEqual(out["EVORAO:provider"]["@type"], ["EVORAO:ResearchInfrastructure", "EVORAO:Provider"])
        aliases = out["EVORAO:provider"]["EVORAO:alternateName"]
        self.assertEqual(aliases, [{"@type": "EVORAO:AlternateName", "dcterms:title": "Original"},
                                   org["EVORAO:alternateName"][1]])
        service = out["EVORAO:collection"]["EVORAO:collectionDataProvider"]
        self.assertNotIn("foaf:homepage", service)
        self.assertEqual(service["dcterms:publisher"]["foaf:homepage"], "https://fairsharing.org/")
        dates = [p["EVORAO:collectionDate"] for p in out["EVORAO:biologicalMaterialOrigin"]["EVORAO:biologicalPartOrigin"]]
        self.assertEqual(dates, [{"@type": "xsd:dateTime", "@value": "2024-02-29T00:00:00"},
                                 "2023-02-29", "2024", {"@type": "xsd:dateTime", "@value": "2024-05-01T10:11:12Z"}])
        self.assertEqual(audit["collectionDateFromCalendarDay"], 1)

    def test_administrative_labels_preserve_qualifications_and_absence(self):
        field = "EVORAO:letterOfAuthority"
        variants = [{field: " REQUIRED  for customers in the eu "}, {field: "Required"},
                    {field: "Required with exceptions"}, {}, {field: ""}]
        nodes = [{"@type": "EVORAO:Service", "@id": f"urn:example:{i}", **v} for i, v in enumerate(variants)]
        audit = Counter()
        out = publication_document({"@context": {}, "@graph": nodes}, changes=audit)["@graph"]
        self.assertEqual([x.get(field) for x in out],
                         ["Required for customers in the EU", "Required", "Required with exceptions", None, ""])
        self.assertNotIn(field, out[3])
        self.assertEqual(audit["authorityLabelSpelling"], 1)

    def test_fairsharing_shared_service_and_source_reference(self):
        def record(key, licence):
            return {"@id": f"urn:{key}", "@type": "EVORAO:Service", "search:publisherName": "FAIRsharing",
                    "dcterms:source": {"@id": f"https://fairsharing.org/{key}/"},
                    "EVORAO:collection": {"@id": "https://fairsharing.org/10/",
                        "EVORAO:collectionDataProvider": {"@type": "EVORAO:DataProvider",
                            "dcterms:title": "FAIRsharing", "EVORAO:license": {
                                "@type": "EVORAO:License", "dcterms:title": licence}}}}
        records = [record(1, "A"), record(2, "A"), record(3, "B")]
        previous = {"@id": "urn:original"}
        records[0]["EVORAO:externalRelatedReference"] = previous
        out = publication_document({"@context": {}, "@graph": records})["@graph"]
        services = [r["EVORAO:collection"]["EVORAO:collectionDataProvider"] for r in out]
        self.assertEqual(services[0], services[1])
        self.assertNotEqual(services[0]["@id"], services[2]["@id"])
        self.assertIn("@id", services[0]["dcterms:license"])
        self.assertNotIn("dcterms:source", out[0])
        refs = out[0]["EVORAO:externalRelatedReference"]
        self.assertEqual(refs[0], previous)
        self.assertEqual(refs[1]["EVORAO:referenceProviderPrefix"] + refs[1]["EVORAO:reference"] + "/",
                         records[0]["dcterms:source"]["@id"])
        records[0]["dcterms:source"]["@id"] = "urn:other"
        self.assertEqual(publication_document({"@context": {}, "@graph": records})["@graph"][0]["dcterms:source"],
                         {"@id": "urn:other"})

    def test_eva_older_label_preserves_existing_note(self):
        r = {"@id": "urn:example", "@type": "EVORAO:Service", "search:publisherName": "European Virus Archive",
             "EVORAO:previouslyKnownAs": "Old label", "skos:note": "Original note"}
        out = publication_document({"@context": {}, "@graph": [r]})["@graph"][0]
        self.assertEqual(out["skos:note"], "Original note\nPreviously known as: Old label")
        self.assertNotIn("EVORAO:previouslyKnownAs", out)

    def test_missing_doi_prefix_requires_registry_confirmation(self):
        def record(value, publisher="European Virus Archive"):
            return {"@id": "urn:fixture", "@type": "EVORAO:Service", "search:publisherName": publisher,
                    "EVORAO:doi": value}
        rows = [record("0.1234/Item"), record(" 0.1234/Item "), record("123456"), record("0.1234/B", "Other")]
        doc = {"@graph": rows, "@context": {}}
        queries = []
        def lookup(doi):
            queries.append(doi)
            return "10.1234/item"
        repairs = verified_doi_prefixes(doc, lookup)
        self.assertEqual(queries, ["10.1234/Item"])
        out = publication_document(doc, doi_repairs=repairs)["@graph"]
        self.assertEqual(out[0]["EVORAO:doi"], {"@type": "EVORAO:Doi", "dcterms:title": "10.1234/item"})
        self.assertEqual(rows[1]["EVORAO:doi"], " 0.1234/Item ")
        self.assertEqual(out[2]["EVORAO:doi"], "123456")
        self.assertEqual(verified_doi_prefixes(doc, lambda _: "10.1234/another"), {})
        def unavailable(_):
            raise TimeoutError()
        self.assertEqual(verified_doi_prefixes(doc, unavailable), {})

    def test_explicit_missing_text_respects_source_and_linked_assertions(self):
        def row(i, cls, **extra):
            return {"@id": f"urn:{i}", "@type": cls, "search:publisherName": "European Virus Archive", **extra}
        storage, titer = "EVORAO:storageConditions", "EVORAO:titer"
        embedded = {"@id": "urn:1", storage: "Source text"}
        stub = {"@type": "EVORAO:Virus", "@id": "urn:stub"}
        source = [row(1, "EVORAO:Virus"), row(2, "EVORAO:Protein"), row(3, "EVORAO:Service"),
                  row(4, "EVORAO:Bundle", **{"EVORAO:itemsOfTheBundle": [embedded, stub]}),
                  row(5, "EVORAO:Virus", **{titer: "Source text", storage: "Source text"}),
                  {**row(6, "EVORAO:Protein"), "search:publisherName": "Other"}]
        out = publication_document({"@context": {}, "@graph": source})["@graph"]
        self.assertNotIn(storage, out[0])
        self.assertEqual(out[0][titer], "Not reported")
        self.assertEqual(out[1][storage], "Not reported")
        self.assertNotIn(titer, out[1])
        self.assertNotIn(storage, out[2])
        self.assertEqual(out[3]["EVORAO:itemsOfTheBundle"], [embedded, stub])
        self.assertEqual(out[4][titer], "Source text")
        self.assertNotIn(storage, out[5])
        self.assertNotIn(titer, source[0])

    def test_declared_origin_uses_existential_boolean_and_preserves_conflicts(self):
        from scripts.build_publication_jsonld import structure_declared_origin
        part, flag = "EVORAO:biologicalPartOrigin", "EVORAO:biologicalSourceType"
        synth = {"@type": "EVORAO:SyntheticPartOrigin"}
        natural = {"@type": "EVORAO:NaturalPartOrigin"}
        changes = Counter()
        origin = {}
        structure_declared_origin(origin, "Synthetic origin", changes)
        self.assertEqual(origin, {part: synth, flag: False})
        mixed = {part: [synth, natural], flag: [True, False]}
        structure_declared_origin(mixed, "Synthetic origin, Natural origin", changes)
        self.assertIs(mixed[flag], True)
        conflicting = {part: natural, flag: True}
        structure_declared_origin(conflicting, "Synthetic origin", changes)
        self.assertEqual(conflicting, {part: natural, flag: True})
        self.assertEqual(changes["originCaptionConflict"], 1)

    def test_reference_titles_are_wrapped_without_reinterpreting_the_label(self):
        key = "EVORAO:transmissionMethod"
        existing = {"@id": "urn:fixture:existing"}
        labels = ["  Example, A  ", existing, "Other"]
        row = {"@id": "urn:fixture:labels", "@type": "EVORAO:Product", key: labels}
        graph = publication_document({"@context": {}, "@graph": [row]})["@graph"]
        self.assertEqual(graph[0][key], [{"@type": "EVORAO:TransmissionMethod", "dcterms:title": labels[0]},
                                         existing,
                                         {"@type": "EVORAO:TransmissionMethod", "dcterms:title": labels[2]}])
        self.assertEqual(row[key][0], "  Example, A  ")
        self.assertEqual(publication_document({"@context": {}, "@graph": graph})["@graph"][0][key], graph[0][key])

    def test_eva_inline_names_only_collapse_inside_an_existing_group(self):
        from scripts.build_publication_jsonld import group_inline_eva_titles
        pid, name, taxon = "EVORAO:pathogenIdentification", "EVORAO:pathogenName", "EVORAO:taxon"
        a = {"@type": "EVORAO:VirusName", "dcterms:title": "First, A"}
        b = {**a, "dcterms:title": "Second"}
        template = {"@type": "EVORAO:PathogenIdentification", name: [a, b, a], taxon: {"@id": "urn:test"}}
        untouched = [{**template, name: [a, {**b, "@id": "urn:other"}]},
                     {**template, name: [a, {**b, "skos:note": "note"}]},
                     {**template, name: [a, {**b, "dcterms:title": ""}]},
                     {**template, taxon: [{"@id": "urn:a"}, {"@id": "urn:b"}]},
                     {**template, "@id": "urn:shared"}, {**template, name: b}]
        row = {pid: copy.deepcopy([template, *untouched])}
        changes = Counter()
        for _ in range(2):
            group_inline_eva_titles(row, changes)
        self.assertEqual(row[pid][0][name], {**a, "dcterms:title": "First, A; Second"})
        self.assertEqual(row[pid][0][taxon], template[taxon])
        self.assertEqual(row[pid][1:], untouched)
        self.assertEqual(changes["evaInlineNameListsGrouped"], 1)

    def test_inline_part_containment_is_local_and_lossless(self):
        origin, key = "EVORAO:biologicalMaterialOrigin", "EVORAO:biologicalPartOrigin"
        wrapper, label = "EVORAO:recombinantPartIdentification", "EVORAO:partIdentification"
        field = "EVORAO:descriptionOfModificationsMadeFromTheReferenceSequences"
        ref = "EVORAO:sequence"
        a = {"@type": "EVORAO:NaturalPartOrigin", label: "first", ref: {"@type": "EVORAO:Sequence"}}
        b = {"@type": "EVORAO:SyntheticPartOrigin", label: "second"}
        def project(parts, publisher="European Virus Archive"):
            row = {"@id": "urn:fixture:part", "@type": "EVORAO:Protein", field: "credit",
                   "search:publisherName": publisher,
                   origin: {"@type": "EVORAO:BiologicalMaterialOrigin", key: parts}}
            original = copy.deepcopy(row)
            result, = publication_document({"@context": {}, "@graph": [row]})["@graph"]
            self.assertEqual(row, original)
            return result
        row = project([a, b])
        first, second = row[origin][key]
        self.assertEqual(first[wrapper], {"@type": "EVORAO:RecombinantPartIdentification",
                                          label: "first", ref: a[ref]})
        self.assertNotIn(label, first)
        self.assertNotIn(ref, first)
        self.assertNotIn(ref, second[wrapper])
        self.assertEqual(second[wrapper][label], "second")
        self.assertEqual(second[field], "credit")
        self.assertNotIn(field, row)
        for parts in ([a, b, b], [a, {**b, field: "original"}], [{**b, "@id": "urn:shared"}]):
            self.assertEqual(project(parts)[field], "credit")
        self.assertEqual(project([a], "Other")[origin][key], [a])
        existing = {**a, wrapper: {"@id": "urn:existing"}}
        self.assertEqual(project([existing])[origin][key], [existing])

    def test_reference_credit_preserves_notes_and_unmapped_properties(self):
        field, ref = "EVORAO:sequence", "EVORAO:sequenceReference"
        entry = {"@type": "EVORAO:SequenceReference", "EVORAO:sequenceProvider": "Example",
                 "EVORAO:accessionNumber": "fixture"}
        def project(kind, entries):
            row = {"@id": "urn:fixture:note", "@type": kind, "search:publisherName": "European Virus Archive",
                   "skos:note": "Original", field: {"@type": "EVORAO:Sequence", ref: entries}}
            return publication_document({"@context": {}, "@graph": [row]})["@graph"][0]
        for kind in ("EVORAO:Antibody", "EVORAO:Hybridoma"):
            result = project(kind, [entry, entry])
            self.assertNotIn(field, result)
            self.assertEqual(result["skos:note"], "Original\nSequence reference supplied by EVA: Example (fixture)")
            incomplete = project(kind, [entry, {**entry, "@id": "urn:fixture:ref"}])
            self.assertIn(field, incomplete)
            self.assertEqual(incomplete["skos:note"], "Original")
        self.assertIn(field, project("EVORAO:Protein", entry))

    def test_bundle_catalogue_status_does_not_override_source_or_standalone_sku(self):
        key = "EVORAO:itemsOfTheBundle"
        status = "EVORAO:availability"
        item = {"@id": "urn:embedded", "EVORAO:refSku": "X", "@type": "EVORAO:Protein"}
        def bundle(identifier, member):
            return {"@id": identifier, "@type": "EVORAO:Bundle", "search:publisherName": "European Virus Archive",
                    status: "Parent status", key: [member]}
        def first(*others):
            graph = [bundle("urn:a", item), *others]
            return publication_document({"@context": {}, "@graph": graph})["@graph"][0][key][0]
        self.assertEqual(first()[status], "Not listed separately in this catalogue")
        self.assertNotIn(status, first(item))
        self.assertNotIn(status, first({**item, "@id": "urn:other", "EVORAO:refSku": " x "}))
        self.assertNotIn(status, first(bundle("urn:b", {**item, status: "Original"})))

    def test_bundle_collection_requires_consensus_across_owners(self):
        member = {"@id": "urn:embedded", "EVORAO:refSku": "X", "@type": "EVORAO:Protein"}
        def bundle(identifier, label):
            return {"@id": identifier, "@type": "EVORAO:Bundle", "search:publisherName": "European Virus Archive",
                    "EVORAO:itemsOfTheBundle": [dict(member)],
                    "EVORAO:collection": {"@type": "EVORAO:Collection", "dcterms:title": label}}
        def run(second):
            return publication_document({"@graph": [bundle("urn:a", "First"), bundle("urn:b", second)],
                                         "@context": {}})["@graph"]
        same = run("First")
        for record in same:
            self.assertEqual(record["EVORAO:itemsOfTheBundle"][0]["EVORAO:collection"]["@id"],
                             same[0]["EVORAO:collection"]["@id"])
        for record in run("Different"):
            self.assertNotIn("EVORAO:collection", record["EVORAO:itemsOfTheBundle"][0])

    def test_eva_protein_default_is_scoped_and_attributed(self):
        flag = "EVORAO:modificationsFromTheReferenceSequences"
        origin_key, part_key = "EVORAO:biologicalMaterialOrigin", "EVORAO:biologicalPartOrigin"
        record = {"@id": "urn:fixture:protein", "@type": "EVORAO:Protein", "search:publisherName": "European Virus Archive",
                  origin_key: {"@type": "EVORAO:BiologicalMaterialOrigin", "dcterms:description": "Synthetic origin"}}
        def convert_row(row):
            return publication_document({"@context": {}, "@graph": [row]})["@graph"][0]
        result = convert_row(record)
        self.assertIs(result[origin_key][part_key][flag], False)
        self.assertIn("EVA assigns false when the reference-modification flag", result["skos:note"])
        self.assertNotIn(flag, convert_row({**record, "@type": "EVORAO:Virus"})[origin_key][part_key])
        for explicit in (True, False):
            part = {"@type": "EVORAO:SyntheticPartOrigin", flag: explicit}
            result = convert_row({**record, origin_key: {**record[origin_key], part_key: part}})
            self.assertIs(result[origin_key][part_key][flag], explicit)
            self.assertNotIn("EVA assigns false when the reference-modification flag", result["skos:note"])

    def test_caption_and_exact_member_identity(self):
        item = {"@id": "urn:item", "@type": "EVORAO:Protein", "EVORAO:refSku": "X", "dcterms:title": "Current"}
        unmatched = {**item, "@id": "urn:other", "dcterms:title": "Other"}
        r = {"@id": "urn:b", "@type": "EVORAO:Bundle", "search:publisherName": "European Virus Archive",
             "EVORAO:itemsOfTheBundle": [{**item, "dcterms:title": "Old"}, unmatched],
             "EVORAO:biologicalMaterialOrigin": {"@type": "EVORAO:BiologicalMaterialOrigin",
                                                 "dcterms:description": "Natural origin"}, "skos:note": "Original"}
        out = publication_document({"@context": {}, "@graph": [r, item]})["@graph"][0]
        resolved, standalone_missing = out["EVORAO:itemsOfTheBundle"]
        self.assertEqual(resolved, item)
        self.assertEqual(standalone_missing["dcterms:description"], "Protein — Other")
        self.assertEqual(standalone_missing["EVORAO:storageConditions"], "Not reported")
        self.assertEqual(standalone_missing["dcat:theme"]["dcterms:title"], "Protein")
        self.assertEqual(standalone_missing["EVORAO:keywords"][0]["dcterms:title"], "Protein")
        other = {**r, "@id": "urn:second", "EVORAO:itemsOfTheBundle": [{**unmatched, "dcterms:description": "Source"}]}
        rows = publication_document({"@context": {}, "@graph": [r, item, other]})["@graph"]
        self.assertNotIn("dcterms:description", rows[0]["EVORAO:itemsOfTheBundle"][1])
        self.assertEqual(rows[2]["EVORAO:itemsOfTheBundle"][0]["dcterms:description"], "Source")
        self.assertEqual(out["skos:note"], "Original\nBiological material origin: Natural origin")
        self.assertNotIn("dcterms:description", out["EVORAO:biologicalMaterialOrigin"])
        r["EVORAO:biologicalMaterialOrigin"]["dcterms:description"] = "Source-specific free text"
        self.assertIn("dcterms:description", publication_document({"@context": {}, "@graph": [r]})[
            "@graph"][0]["EVORAO:biologicalMaterialOrigin"])

    def test_kit_alias_requires_unique_corroborated_master(self):
        def row(owner, sku, typ):
            return {"@id": f"urn:evorao:EVA:{owner}:{sku}", "@type": "EVORAO:" + typ,
                    "search:publisherName": "European Virus Archive", "EVORAO:refSku": sku}
        kit = row("A", "K-1", "DetectionKit")
        a = row("A", "B-1", "Bundle")
        b = row("B", "B-2", "Bundle")
        alias = {**kit, "@id": "urn:evorao:EVA:B:K-1"}
        a["EVORAO:itemsOfTheBundle"] = [dict(kit)]
        b["EVORAO:itemsOfTheBundle"] = [dict(alias)]
        def linked(nodes):
            output = publication_document({"@context": {}, "@graph": nodes})["@graph"]
            return next(n for n in output if n["@id"] == b["@id"])["EVORAO:itemsOfTheBundle"][0]["@id"]
        self.assertEqual(linked([b, a, kit]), kit["@id"])
        self.assertEqual(linked([kit, b]), alias["@id"])
        self.assertEqual(linked([kit, a, b, row("C", "K-1", "DetectionKit")]), alias["@id"])
        self.assertEqual(b["EVORAO:itemsOfTheBundle"][0]["@id"], alias["@id"])

    def test_ncbi_root_requires_an_explicit_taxon_and_registered_cache_identity(self):
        from scripts.ictv_parent_annotations import parent_ids_from_cache
        root = {"label": "Viruses", "iri": "http://purl.obolibrary.org/obo/NCBITaxon_10239"}
        child = {"msl": "MSL41", "iri": "urn:child", "ictv_id": "example", "label": "Child",
                 "direct_parent_iri": root["iri"], "direct_parent_label": "Viruses"}
        cache = {"Viruses": {"status": "current", "current": root}, "Child": {"current": child}}
        def target(label, cache):
            pid = {"EVORAO:pathogenName": {"dcterms:title": "Any virus"},
                   "EVORAO:taxon": {"@type": "EVORAO:Taxon", "dcterms:title": label}}
            graph = [{"@id": "urn:s", "@type": "EVORAO:Service", "EVORAO:pathogenIdentification": pid}]
            out = publication_document({"@context": {}, "@graph": graph}, cache=cache)
            return out["@graph"][0]["EVORAO:pathogenIdentification"]["EVORAO:taxon"]
        resolved = target("Viruses", cache)
        self.assertEqual(resolved["EVORAO:taxonomicId"], "NCBITaxon:10239")
        self.assertNotIn("EVORAO:taxonomy", resolved)
        self.assertNotIn("EVORAO:taxonomicId", target("Example, Viruses", cache))
        self.assertNotIn("EVORAO:taxonomicId", target("Viruses", {}))
        self.assertEqual(parent_ids_from_cache(cache)[("MSL41", "example", "Child", "Viruses")], "NCBITaxon:10239")
        cache["Viruses"]["_evora_target"] = {"label": "Other", "iri": "urn:other"}
        self.assertNotIn("EVORAO:taxonomicId", target("Viruses", cache))

    def test_named_and_general_scope_use_source_labels_not_list_position(self):
        names = [{"@type": "EVORAO:VirusName", "dcterms:title": label}
                 for label in ("Any virus", "Escherichia virus MS2")]
        taxon = {"@type": "EVORAO:Taxon", "dcterms:title": "Escherichia virus MS2, Viruses"}
        pid = {"@type": "EVORAO:PathogenIdentification", "EVORAO:pathogenType": "Virus",
               "EVORAO:pathogenName": names, "EVORAO:taxon": taxon, "EVORAO:hostType": "Shared source text"}
        root = {"label": "Viruses", "iri": "http://purl.obolibrary.org/obo/NCBITaxon_10239"}
        cache = {"Viruses": {"status": "current", "current": root}}
        row = {"@id": "urn:fixture", "@type": "EVORAO:Bundle", "search:publisherName": "European Virus Archive",
               "EVORAO:pathogenIdentification": pid, "skos:note": "Original note"}
        def build():
            return publication_document({"@context": {}, "@graph": [row]}, cache=cache)["@graph"][0]
        record = build()
        general, named = record["EVORAO:pathogenIdentification"]
        self.assertEqual(general["EVORAO:taxon"]["EVORAO:taxonomicId"], "NCBITaxon:10239")
        self.assertNotIn("EVORAO:taxonomy", general["EVORAO:taxon"])
        self.assertEqual(named["EVORAO:taxon"]["dcterms:title"], "Emesvirus zinderi")
        self.assertEqual(named["EVORAO:taxon"]["EVORAO:taxonomicId"], "ICTV19991070")
        self.assertEqual(named["EVORAO:taxon"]["EVORAO:taxonomy"]["dcat:version"], "MSL41")
        self.assertEqual(named["EVORAO:pathogenName"], names[1])
        self.assertNotIn("EVORAO:hostType", named)
        self.assertNotIn("EVORAO:hostType", general)
        self.assertIn("Original note", record["skos:note"])
        self.assertIn("Shared source text", record["skos:note"])
        cache["Escherichia virus MS2"] = {"current": {"ictv_id": "Conflicting"}}
        self.assertEqual(build()["EVORAO:pathogenIdentification"], pid)
        del cache["Escherichia virus MS2"]
        taxon["dcterms:title"] = "One, Other"
        self.assertEqual(build()["EVORAO:pathogenIdentification"], pid)

    def test_erinha_generic_scope_respects_raw_declarations(self):
        from scripts.erinha_taxonomy import normalize_service_scope
        def declaration(name, taxon=""):
            result = {"@type": "EVORAO:PathogenIdentification"}
            if name:
                result["EVORAO:pathogenName"] = {"@type": "EVORAO:VirusName", "dcterms:title": name}
            if taxon:
                result["EVORAO:taxon"] = {"@type": "EVORAO:Taxon", "dcterms:title": taxon}
            return result
        record = {"skos:note": "Original"}
        for label in ("Different respiratory viruses", "Access to National Collection of Pathogenic Viruses (NCPV)"):
            for taxon in ("", label):
                pid = declaration(label, taxon)
                self.assertEqual(normalize_service_scope(pid, record, "skos:note"), "genericViralService")
                self.assertEqual(pid["EVORAO:taxon"]["dcterms:title"], "Viruses")
                expected = "Any virus" if label.startswith("Access") else label
                self.assertEqual(pid["EVORAO:pathogenName"]["dcterms:title"], expected)
        self.assertIn("Original", record["skos:note"])
        self.assertIn("National Collection", record["skos:note"])
        pid = declaration("", "Viruses")
        self.assertEqual(normalize_service_scope(pid, record, "skos:note"), "genericViralService")
        self.assertEqual(pid["EVORAO:pathogenName"]["dcterms:title"], "Any virus")
        text = "Pathogen agnostic / trophism to model organ"
        for name in (text, "Pathogen agnostic"):
            for taxon in ("", "Viruses", name):
                pid = declaration(name, taxon)
                self.assertEqual(normalize_service_scope(pid, record, "skos:note"), "genericViralService")
                self.assertEqual(pid["EVORAO:pathogenName"]["dcterms:title"], "Any virus")
                self.assertEqual(pid["EVORAO:taxon"]["dcterms:title"], "Viruses")
                self.assertEqual(pid["EVORAO:pathogenType"], "Virus")
                self.assertEqual(record["skos:note"].splitlines().count("ERINHA scope: " + name), 1)
        conflicting = declaration(text)
        conflicting["EVORAO:pathogenType"] = "Bacterium"
        self.assertIsNone(normalize_service_scope(conflicting, record, "skos:note"))
        for untouched in (declaration("", ""), declaration("Unresolved name"),
                          declaration("Different respiratory viruses", "Specific declared taxon")):
            before = copy.deepcopy(untouched)
            self.assertIsNone(normalize_service_scope(untouched, record, "skos:note"))
            self.assertEqual(untouched, before)

    def test_release_scoped_cache_identifiers(self):
        from scripts.ictv_parent_annotations import parent_ids_from_cache
        base = "http://ictv.global/id/MSL41/"
        entry = {"msl": "MSL41", "iri": base + "ICTV100", "label": "Child", "ictv_id": "ICTV100",
                 "direct_parent_iri": base + "ICTV200", "direct_parent_label": "Parent"}
        def lookup(entry):
            return parent_ids_from_cache({"item": {"current": entry}})
        self.assertEqual(lookup(entry), {("MSL41", "ICTV100", "Child", "Parent"): "ICTV200"})
        self.assertEqual(lookup({**entry, "ictv_id": "other"}), {})
        self.assertEqual(lookup({**entry, "direct_parent_iri": base.replace("MSL41", "MSL40") + "ICTV200"}), {})

    def test_curation_assigns_embedded_errors_to_the_member_sku(self):
        from rdflib import BNode, Graph, SH, URIRef
        from rdflib.namespace import DCTERMS
        from scripts.validate_publication_jsonld import write_sku_curation
        owner, member, embedded = URIRef("urn:bundle"), URIRef("urn:member"), BNode()
        data, results = Graph(), Graph()
        data.add((owner, URIRef("https://w3id.org/evorao/itemsOfTheBundle"), member))
        data.add((member, URIRef("urn:metadata"), embedded))
        result = BNode()
        results.add((BNode(), SH.result, result))
        results.add((result, SH.focusNode, embedded))
        results.add((result, SH.resultPath, DCTERMS.title))
        results.add((result, SH.sourceConstraintComponent, SH.MinCountConstraintComponent))
        source = [{"@id": str(owner), "EVORAO:refSku": "Bundle", "search:publisherName": "Test",
                   "EVORAO:itemsOfTheBundle": [{"@id": str(member), "EVORAO:refSku": "Member"}]}]
        with tempfile.TemporaryDirectory() as tmp:
            out = Path(tmp) / "sku-curation.json"
            write_sku_curation(data, results, source, out)
            records = json.loads(out.read_bytes())["records"]
            complete = json.loads(out.with_name("record-issues.json").read_bytes())
            self.assertEqual(complete["distinctValidationResults"], 1)
            self.assertEqual(complete["unassigned"], [])
            self.assertEqual(complete["records"][0]["record"], "Member")
            # A source alias replaced by a canonical master has no edge in the validated graph.
            source[0]["EVORAO:itemsOfTheBundle"].append({"@id": "urn:old", "EVORAO:refSku": "Resolved"})
            write_sku_curation(data, results, source, out)
            self.assertEqual(json.loads(out.read_bytes())["records"], records)
        self.assertEqual([r["sku"] for r in records], ["Member"])
        self.assertEqual({i["field"] for i in records[0]["issues"]}, {"@id", str(DCTERMS.title)})

    def test_all_shacl_results_include_shared_and_unassigned_findings(self):
        from rdflib import BNode, Graph, SH, URIRef
        from scripts.validate_publication_jsonld import write_sku_curation
        data, results = Graph(), Graph()
        shared, orphan, report = BNode(), BNode(), BNode()
        field = URIRef("urn:custom-field")
        sources = [{"@id": "urn:first", "EVORAO:refSku": "First"}, {"@id": "urn:second"}]
        for row in sources:
            data.add((URIRef(row["@id"]), field, shared))
        for focus in [shared, orphan]:
            result = BNode()
            results.add((report, SH.result, result))
            results.add((result, SH.focusNode, focus))
            results.add((result, SH.resultPath, field))
            results.add((result, SH.sourceConstraintComponent, SH.ClassConstraintComponent))
        with tempfile.TemporaryDirectory() as tmp:
            out = Path(tmp) / "sku-curation.json"
            write_sku_curation(data, results, sources, out)
            complete = json.loads(out.with_name("record-issues.json").read_bytes())
            self.assertEqual(complete["distinctValidationResults"], 2)
            self.assertEqual({r["record"] for r in complete["records"]}, {"First", "urn:second"})
            self.assertEqual(complete["unassigned"], [{"field": str(field), "constraint": "ClassConstraintComponent", "results": 1}])

    def test_locality_titles_preserve_source_text_and_serialize_numbers(self):
        row = {"@id": "urn:test", "@type": "EVORAO:Service", "EVORAO:suspectedEpidemiologicalOrigin": [
            {"@type": "EVORAO:GeographicalOrigin", "dcterms:title": title} for title in ("City, Region", "Other locality", 2000, "0030")]}
        result = publication_document({"@context": {}, "@graph": [row]})["@graph"][0]
        self.assertEqual([x["dcterms:title"] for x in result["EVORAO:suspectedEpidemiologicalOrigin"]],
                         ["City, Region", "Other locality", "2000", "0030"])
        field = "EVORAO:suspectedEpidemiologicalOrigin"
        row[field] = {"@type": "EVORAO:GeographicalOrigin", "dcterms:title": "Australia, 2000"}
        single = publication_document({"@context": {}, "@graph": [row]})["@graph"][0]
        self.assertEqual(single[field], row[field])

    def test_source_literal_representation_preserves_existing_values(self):
        field = "EVORAO:iataClassification"
        label = "  Example label  "
        structured = {"@type": "EVORAO:IataClassification", "dcterms:title": "Example"}
        rows = [{"@id": f"urn:{i}", "@type": "EVORAO:Product", field: v}
                for i, v in enumerate([label, structured, [label, structured], ""])]
        rows.append({"@id": "urn:missing", "@type": "EVORAO:Product", "EVORAO:passage": [0, "003", True], "EVORAO:relatedPdb": "Example"})
        out = publication_document({"@context": {}, "@graph": rows})["@graph"]
        self.assertEqual(out[0][field], {**structured, "dcterms:title": label})
        self.assertEqual(out[1][field], structured)
        self.assertEqual(out[2][field], [out[0][field], structured])
        self.assertEqual(out[3][field], "")
        self.assertNotIn(field, out[4])
        self.assertEqual(out[4]["EVORAO:relatedPdb"], {"@type": "EVORAO:PdbReference", "dcterms:title": "Example"})
        self.assertEqual(out[4]["EVORAO:passage"], ["0", "003", True])

    def test_collection_fields_move_only_to_one_unambiguous_part(self):
        country, date = "EVORAO:countryOfCollection", "EVORAO:collectionDate"
        rel = "EVORAO:biologicalPartOrigin"
        origin = "EVORAO:biologicalMaterialOrigin"
        natural = {"@type": "EVORAO:NaturalPartOrigin"}
        row = {"@id": "urn:1", "@type": "EVORAO:Virus", country: "Example", date: "2014-12-11",
               origin: {rel: natural}}
        other = {**row, "@id": "urn:2", origin: {rel: [natural, natural]}}
        one, many = publication_document({"@context": {}, "@graph": [row, other]})["@graph"]
        self.assertEqual(one[origin][rel][country]["dcterms:title"], "Example")
        self.assertEqual(one[origin][rel][date]["@value"], "2014-12-11T00:00:00")
        self.assertNotIn(country, one)
        self.assertEqual(many[country], row[country])

    def test_eva_catalogue_notice_is_documentation_only(self):
        field, fasta = "EVORAO:sequence", "EVORAO:sequenceFasta"
        row = {"@id": "urn:fixture:documentation", "@type": "EVORAO:Virus",
               "search:publisherName": "European Virus Archive", "skos:note": "Original",
               "EVORAO:accessPointUrl": "https://example.org/fixture"}
        def project(item):
            return publication_document({"@context": {}, "@graph": [item]})["@graph"][0]
        result = project(row)
        self.assertEqual(row["skos:note"], "Original")
        self.assertTrue(result["skos:note"].startswith("Original\nNo product-level sequence"))
        self.assertIn("EVA catalogue", result["skos:note"])
        self.assertNotIn(field, result)
        self.assertNotIn(fasta, result)
        self.assertEqual(project({**row, "skos:note": result["skos:note"]})["skos:note"], result["skos:note"])
        for extra in ({field: {"@type": "EVORAO:Sequence"}}, {fasta: "fixture"},
                      {"search:publisherName": "Other"}, {"EVORAO:accessPointUrl": ""}):
            self.assertEqual(project({**row, **extra})["skos:note"], "Original")

    def test_eva_sequence_notice_requires_a_source_signal(self):
        field, fasta = "EVORAO:sequence", "EVORAO:sequenceFasta"
        seq = {"@type": "EVORAO:Sequence"}
        def apply(extra):
            row = {"@id": "urn:fixture", "@type": "EVORAO:Protein", "search:publisherName": "European Virus Archive",
                   "skos:note": "Original", **extra}
            return publication_document({"@context": {}, "@graph": [row]})["@graph"][0]
        for extra in ({field: "See EVA website"}, {fasta: "See EVA website."}, {field: {**seq, fasta: "SEE EVA WEBSITE"}}):
            result = apply(extra)
            self.assertEqual(result[field], seq)
            self.assertNotIn(fasta, result)
            self.assertIn("Original", result["skos:note"])
            self.assertIn("See the EVA product record", result["skos:note"])
        reference = {**seq, "dcterms:identifier": "Example"}
        self.assertEqual(apply({field: ["See EVA website", reference]})[field], [reference])
        self.assertNotIn(field, apply({}))
        missing = apply({"EVORAO:accessPointUrl": "https://example.org/record"})
        self.assertNotIn(field, missing)
        self.assertIn("Sequence information is absent from this export.", missing["skos:note"])
        self.assertEqual(apply({field: {**seq, fasta: "source literal"}})[field][fasta], "source literal")

    def test_remove_only_fully_duplicated_eva_product_accessions(self):
        field, sequence, reference = "EVORAO:accessionNumber", "EVORAO:sequence", "EVORAO:sequenceReference"
        def project(root, nested, provider="GenBank", source="European Virus Archive"):
            ref = {"@type": "EVORAO:SequenceReference", "EVORAO:sequenceProvider": provider, field: nested}
            node = {"@id": "urn:fixture:duplicate", "@type": "EVORAO:Protein", "search:publisherName": source,
                    field: root, sequence: {"@type": "EVORAO:Sequence", reference: ref}}
            return publication_document({"@context": {}, "@graph": [node]})["@graph"][0]
        for value in ("example", ["example", "other"]):
            result = project(value, value)
            self.assertNotIn(field, result)
            self.assertEqual(result[sequence][reference][field], value)
        result = project(42, 42)
        self.assertNotIn(field, result)
        self.assertEqual(result[sequence][reference][field], "42")
        for result in (project(["example", "other"], "example"), project("example", "different"),
                       project("example", "example", provider="Other"),
                       project("example", "example", source="Other")):
            self.assertIn(field, result)

    def test_provider_confirmed_protein_page_reference(self):
        from unittest.mock import patch
        from scripts.build_publication_jsonld import EVA_DOCUMENTED_PROTEINS

        field, fasta = "EVORAO:sequence", "EVORAO:sequenceFasta"
        link = "https://www.european-virus-archive.com/protein/example"
        ref = "EVORAO:externalRelatedReference"
        row = {"@id": "urn:fixture:protein-page", "@type": "EVORAO:Protein",
               "search:publisherName": "European Virus Archive", "EVORAO:refSku": "fixture",
               "EVORAO:accessPointUrl": link, ref: {"@id": "urn:fixture:previous-reference"}}
        def project(record):
            return publication_document({"@context": {}, "@graph": [record]})["@graph"][0]
        with patch.dict(EVA_DOCUMENTED_PROTEINS, {"fixture": hashlib.sha256(link.encode()).hexdigest()}):
            result = project(row)
            self.assertNotIn(field, project({**row, "EVORAO:accessPointUrl": link + "-changed"}))
            self.assertNotIn(field, project({**row, "search:publisherName": "Other"}))
            self.assertNotIn(field, project({**row, "EVORAO:refSku": "unconfirmed"}))
            self.assertEqual(project({**row, field: result[field], ref: result[ref]})[ref], result[ref])
            supplied = {"@type": "EVORAO:Sequence", fasta: "fixture"}
            explicit = project({**row, field: supplied})
            self.assertEqual(explicit[field], supplied)
            self.assertEqual(explicit[ref], row[ref])
        self.assertEqual(result[field]["@type"], "EVORAO:Sequence")
        self.assertEqual(result[field]["dcterms:publisher"]["foaf:name"], "European Virus Archive")
        self.assertNotIn(fasta, result[field])
        old, source = result[ref]
        self.assertEqual(old, row[ref])
        self.assertEqual(source["EVORAO:referenceProviderPrefix"] + source["EVORAO:reference"], link)
        self.assertNotIn(field, project(row))

    def test_declared_sequence_can_omit_payload_in_release_shape(self):
        from pyshacl import validate
        from rdflib import Graph, Namespace, RDF, SH, URIRef

        evora = Namespace("https://w3id.org/evorao/")
        model = Path(os.environ["EVORAO_MODEL_DIR"]) / "evora_schema.shacl.ttl"
        shapes = Graph().parse(data=model.read_bytes(), format="turtle")
        prop, = (p for p in shapes.objects(evora.Protein, SH.property) if shapes.value(p, SH.path) == evora.sequence)
        # Exercise only this Protein property, plus the complete release shape on Sequence.
        root, probe = URIRef("urn:fixture:record"), URIRef("urn:fixture:sequence-property")
        shapes.add((probe, RDF.type, SH.NodeShape))
        shapes.add((probe, SH.targetNode, root))
        shapes.add((probe, SH.property, prop))
        for value, expected in (({"@type": "EVORAO:Sequence"}, True), ("See source record", False), (None, False)):
            with self.subTest(value=value):
                row = {"@id": str(root), "@type": "EVORAO:Protein"}
                if value is not None:
                    row["EVORAO:sequence"] = value
                doc = publication_document({"@context": {"EVORAO": str(evora)}, "@graph": [row]})
                data = Graph().parse(data=json.dumps(doc), format="json-ld")
                data.remove((root, RDF.type, evora.Protein))
                conforms, _, _ = validate(data, shacl_graph=shapes)
                self.assertEqual(conforms, expected)

    def test_source_serialization(self):
        eva = {"@id": "urn:a", "@type": "EVORAO:Service", "search:publisherName": "European Virus Archive",
               "EVORAO:doi": "doi: https://doi.org/10.1234/Example", "EVORAO:unitCost": 550}
        fair = {"@id": "urn:b", "@type": "EVORAO:Service", "search:publisherName": "FAIRsharing",
                "EVORAO:pathogenIdentification": {"EVORAO:taxon": {"EVORAO:taxonomicId": "NCBITaxon:10239",
                                                                  "dcterms:title": "Viruses"}}}
        a, b = publication_document({"@context": {}, "@graph": [eva, fair]})["@graph"]
        self.assertEqual(a["EVORAO:unitCost"], {"@type": "xsd:decimal", "@value": "550"})
        self.assertEqual(a["EVORAO:doi"], {"@type": "EVORAO:Doi", "dcterms:title": "10.1234/Example"})
        self.assertEqual(b["EVORAO:pathogenIdentification"]["EVORAO:pathogenType"], "Virus")

        eva["EVORAO:doi"] = "doi.org/10.1234/A, doi: 10.1234/B"
        result = publication_document({"@context": {}, "@graph": [eva]})["@graph"][0]
        self.assertEqual([n["dcterms:title"] for n in result["EVORAO:doi"]], ["10.1234/A", "10.1234/B"])
        eva["EVORAO:doi"] = "Reference: see original paper 10.1234/A"
        result = publication_document({"@context": {}, "@graph": [eva]})["@graph"][0]
        self.assertEqual(result["EVORAO:doi"], eva["EVORAO:doi"])

    def test_reconcile_existing_taxon_evidence(self):
        child = {"msl": "MSL41", "iri": "urn:child", "ictv_id": "C", "label": "Child",
                 "direct_parent_iri": "urn:parent:123", "direct_parent_label": "Parent"}
        parent = {"msl": "MSL41", "iri": "urn:parent:123", "ictv_id": "P", "label": "Parent"}
        cache = {"one": {"current": child}, "two": {"current": parent}}
        def record(i, version="MSL41", **supplied):
            taxon = {"@type": "EVORAO:Taxon", "dcterms:title": "Child", "EVORAO:taxonomicId": "C",
                     "EVORAO:taxonomy": {"dcterms:title": "ICTV", "dcat:version": version},
                     "EVORAO:parentTaxon": {"@type": "EVORAO:Taxon", "dcterms:title": "Parent"}}
            return {"@id": str(i), "@type": "EVORAO:Service",
                    "EVORAO:pathogenIdentification": {"EVORAO:taxon": taxon, **supplied}}
        graph = [record(1, **{"EVORAO:pathogenType": "Virus"}), record(2), record(3, "MSL36")]
        source = {"@context": {}, "@graph": graph}
        def inspect(i):
            rec = publication_document(source, cache=cache)["@graph"][i]["EVORAO:pathogenIdentification"]
            return rec.get("EVORAO:pathogenType"), rec["EVORAO:taxon"]["EVORAO:parentTaxon"].get("EVORAO:taxonomicId")
        self.assertEqual(inspect(1), ("Virus", "P"))
        self.assertEqual(inspect(2), (None, None))
        cache["conflict"] = {"obsolete": {**parent, "ictv_id": "different"}}
        graph.append(record(4, **{"EVORAO:pathogenType": "Viroid"}))
        self.assertEqual(inspect(1), (None, None))
        self.assertEqual(inspect(0), ("Virus", None))

    def test_live_parent_cache_requires_explicit_matching_annotation(self):
        child = {"msl": "MSL41", "iri": "urn:child", "ictv_id": "C", "label": "Child",
                 "direct_parent_iri": "urn:parent:123", "direct_parent_label": "Parent"}
        cache = {"one": {"current": child}}
        parent = {"@type": "EVORAO:Taxon", "dcterms:title": "Parent"}
        taxon = {"dcterms:title": "Child", "EVORAO:taxonomicId": "C", "EVORAO:parentTaxon": parent,
                 "EVORAO:taxonomy": {"dcterms:title": "ICTV", "dcat:version": "MSL41"}}
        record = {"EVORAO:pathogenIdentification": {"EVORAO:taxon": taxon}}
        needed = missing_parents([record, record], *index_terms(cache))
        self.assertEqual(needed, {("MSL41", "urn:parent:123", "Parent")})
        ver, ident = "http://www.w3.org/2002/07/owl#versionInfo", "http://purl.org/dc/terms/identifier"
        answer = {"iri": "urn:parent:123", ver: "MSL41", "label": ["Parent"], ident: "P"}
        def outage(iri, timeout):
            raise TimeoutError()
        self.assertEqual(update_parent_terms(cache, needed, outage), 0)
        for bad in ({ver: "MSL36"}, {"iri": "urn:other"}, {"label": "Other"}, {ident: None}):
            self.assertEqual(update_parent_terms(cache, needed, lambda iri, timeout: {**answer, **bad}), 0)
        self.assertEqual(update_parent_terms(cache, needed, lambda iri, timeout: answer), 1)
        self.assertFalse(missing_parents([record], *index_terms(cache)))
        self.assertEqual(parent_ids_from_cache(cache)[("MSL41", "C", "Child", "Parent")], "P")

    def test_eva_feed_and_genus_classification(self):
        from scripts.build_publication_jsonld import describe_eva_feed, reconcile_record
        key = ("MSL41", "G", "Example genus")
        provider = {"dcterms:title": "European Virus Archive"}
        taxon = {"dcterms:title": key[2], "EVORAO:taxonomicId": key[1],
                 "EVORAO:taxonomy": {"dcterms:title": "ICTV", "dcat:version": key[0]},
                 "EVORAO:rank": {"dcterms:title": "genus"}}
        ident = {"EVORAO:taxon": taxon}
        record = {"EVORAO:pathogenIdentification": ident, "EVORAO:collection": {"EVORAO:collectionDataProvider": provider}}
        describe_eva_feed(record, ["https://w3id.org/evorao/Service"])
        self.assertIn("{token}", provider["dcat:endpointURL"])
        self.assertEqual(provider["EVORAO:contentType"], "application/ld+json")
        reconcile_record(record, {}, {}, {key: "Virus"}, Counter())
        self.assertEqual(ident.pop("EVORAO:pathogenType"), "Virus")
        taxon["EVORAO:rank"]["dcterms:title"] = "family"
        reconcile_record(record, {}, {}, {key: "Virus"}, Counter())
        self.assertNotIn("EVORAO:pathogenType", ident)

    def test_reconcile_duplicate_origin_fields(self):
        field = "EVORAO:collectionDate"
        country = "EVORAO:countryOfCollection"
        part = {"@type": "EVORAO:NaturalPartOrigin", field: "2001-01-01", country: {"dcterms:title": "Example"}}
        def record(parts, date):
            return {"@type": "EVORAO:NucleicAcid", "@id": "urn:test", field: date, country: "Example",
                    "EVORAO:biologicalMaterialOrigin": {"EVORAO:biologicalPartOrigin": parts}}
        sources = [record([part, {"@type": "EVORAO:SyntheticPartOrigin"}], "2001-01-01"),
                   record(part, "2002-02-02"), record([part, part], "2001-01-01")]
        output = publication_document({"@context": {}, "@graph": sources})["@graph"]
        self.assertNotIn(field, output[0])
        self.assertNotIn(country, output[0])
        typed_part = {**part, field: {"@type": "xsd:dateTime", "@value": "2001-01-01T00:00:00"}}
        expected = {"EVORAO:biologicalPartOrigin": [typed_part, {"@type": "EVORAO:SyntheticPartOrigin"}]}
        self.assertEqual(output[0]["EVORAO:biologicalMaterialOrigin"], expected)
        self.assertEqual(output[1][field], "2002-02-02")
        self.assertEqual(output[2], {**sources[2], "EVORAO:biologicalMaterialOrigin":
                         {"EVORAO:biologicalPartOrigin": [typed_part, typed_part]}})

    def test_eva_part_provenance_is_not_copied_between_parts(self):
        field, key = "EVORAO:countryOfCollection", "EVORAO:biologicalPartOrigin"
        origin = "EVORAO:biologicalMaterialOrigin"
        def natural(country):
            return {"@type": "EVORAO:NaturalPartOrigin", field: {"dcterms:title": country}}
        row = {"@id": "urn:fixture:origin", "@type": "EVORAO:Virus", "search:publisherName": "European Virus Archive",
               field: "A", origin: {key: [natural("A"), natural("B")]}}
        doc, = publication_document({"@context": {}, "@graph": [row]})["@graph"]
        self.assertNotIn(field, doc)
        self.assertEqual(doc[origin][key], [natural("A"), natural("B")])

    def test_eva_recombinant_provenance_prefers_complete_part_values(self):
        country, date = "EVORAO:countryOfCollection", "EVORAO:collectionDate"
        origin, key = "EVORAO:biologicalMaterialOrigin", "EVORAO:biologicalPartOrigin"
        def part(name, day):
            return {"@type": "EVORAO:NaturalPartOrigin", date: day,
                    country: {"@type": "EVORAO:Country", "dcterms:title": name}}
        a, b = part("A", "2000-01-02"), part("B", "2001-02-03")
        def project(parts, flag=True, publisher="European Virus Archive"):
            row = {"@id": "urn:fixture:origin", "@type": "EVORAO:NucleicAcid",
                   "search:publisherName": publisher, country: "Legacy", date: "1998-01-01",
                   origin: {"@type": "EVORAO:BiologicalMaterialOrigin",
                            "EVORAO:recombinantMaterial": flag, key: parts}}
            original = copy.deepcopy(row)
            result, = publication_document({"@context": {}, "@graph": [row]})["@graph"]
            self.assertEqual(row, original)
            return result
        for parts in ([a], [a, b]):
            result = project(parts)
            self.assertNotIn(country, result)
            self.assertNotIn(date, result)
            self.assertEqual([p[country] for p in result[origin][key]], [p[country] for p in parts])
            self.assertEqual([p[date]["@value"][:10] for p in result[origin][key]], [p[date] for p in parts])
        for result in (project([a], False), project([a], publisher="Other"),
                       project([a, {"@type": "EVORAO:NaturalPartOrigin"}]),
                       project([part(" ", "invalid")])):
            self.assertEqual(result[country], "Legacy")
            self.assertEqual(result[date], "1998-01-01")

    def test_ictv_taxonomy_descriptions_use_the_taxonomy_release(self):
        taxonomy = {"@type": "EVORAO:Taxonomy", "dcterms:title": "ICTV", "dcat:version": "MSL41"}
        variants = [taxonomy, {**taxonomy, "dcat:version": "MSL36", "dct:description": " "},
                    {**taxonomy, "dct:description": {"@value": "Existing text", "@language": "en"}},
                    {**taxonomy, "dcterms:title": "Other"}, {**taxonomy, "dcat:version": None},
                    {**taxonomy, "dcat:version": "unknown"}]
        parent = {"@type": "EVORAO:Taxon", "EVORAO:taxonomicId": "example",
                  "EVORAO:taxonomy": variants[0], "EVORAO:rank": {"EVORAO:taxonomy": variants[1]}}
        source = {"@context": {}, "@graph": [{"@id": "urn:test", "@type": "EVORAO:Service",
                  "example:nodes": [parent, *variants[2:]]}]}
        original = copy.deepcopy(source)
        result = publication_document(source)["@graph"][0]["example:nodes"]
        text = "Virus taxonomy published by the International Committee on Taxonomy of Viruses in its Master Species List"
        self.assertEqual(result[0]["EVORAO:taxonomy"]["dcterms:description"], text + " (MSL41).")
        rank_taxonomy = result[0]["EVORAO:rank"]["EVORAO:taxonomy"]
        self.assertEqual(rank_taxonomy["dcterms:description"], text + " (MSL36).")
        self.assertNotIn("dct:description", rank_taxonomy)
        self.assertNotIn("dcterms:description", result[0])
        self.assertEqual(result[1:], variants[2:])
        self.assertEqual(source, original)

    def test_eva_image_metadata_from_source_filename(self):
        origin = "https://cdn.european-virus-archive.com"
        key = "EVORAO:contentUrl"
        images = [
            {"@type": "EVORAO:Image", key: origin + origin + "/files/Example%20one.JPG"},
            {"@type": "EVORAO:Image", key: origin + "/two.png", "foaf:name": "Credit",
             "EVORAO:format": "image/custom"},
            {"@type": "EVORAO:Image", key: origin + "/image?format=png"},
            {"@type": "EVORAO:Image", key: "https://example.org/third.jpg"},
        ]
        source = {"@context": {}, "@graph": [{"@id": "urn:fixture", "@type": "EVORAO:Service",
                  "EVORAO:productPicture": images}]}
        result = publication_document(source)["@graph"][0]["EVORAO:productPicture"]
        self.assertEqual(result[0], {"@type": "EVORAO:Image", key: origin + "/files/Example%20one.JPG",
                                    "foaf:name": "Example one.JPG", "EVORAO:format": "image/jpeg"})
        self.assertEqual(images[0][key], origin + origin + "/files/Example%20one.JPG")
        self.assertEqual(result[1:], images[1:])

    def test_site_requires_matching_verified_bytes(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            full = b'{"@graph":[]}'
            digest = hashlib.sha256(full).hexdigest()
            snapshot = root / "snapshots" / digest
            snapshot.mkdir(parents=True)
            (snapshot / "catalogue.jsonld").write_bytes(full)
            (snapshot / "index.json").write_bytes(b'{}')
            legacy = b'{ "@graph": [] }'
            source = root / "source.jsonld"
            source.write_bytes(legacy)
            source_digest = hashlib.sha256(legacy).hexdigest()
            validation = {"conforms": False, "candidateSha256": digest, "sourceSha256": source_digest}
            parity = {"snapshot": {"id": "sha256:" + digest, "resourceCount": 0},
                      "projectionSourceSha256": source_digest, "indexSha256": hashlib.sha256(b'{}').hexdigest()}
            (root / "compact-parity.json").write_text(json.dumps(parity))
            def set_validation():
                (root / "validation.json").write_text(json.dumps(validation))
            set_validation()
            with self.assertRaisesRegex(ValueError, "conformance"):
                stage_site(root, root, source)
            self.assertFalse((root / "data/portal/latest.json").exists())
            validation["conforms"] = True
            set_validation()
            source.write_bytes(b'{}')
            with self.assertRaisesRegex(ValueError, "companion bytes"):
                stage_site(root, root, source)
            self.assertFalse((root / "data/portal/latest.json").exists())
            source.write_bytes(legacy)
            stage_site(root, root, source)
            self.assertEqual((root / "data/portal/evora_portal_all.jsonld").read_bytes(), full)
            manifest = json.loads((root / "data/portal/latest.json").read_bytes())
            self.assertEqual(manifest["snapshotId"], "sha256:" + digest)
            self.assertEqual(manifest["legacySha256"], source_digest)
            legacy_relative = f"snapshots/{source_digest}/catalogue.jsonld"
            self.assertEqual(manifest["legacyExportUrl"], "https://data.evora-project.eu/" + legacy_relative)
            self.assertEqual((root / legacy_relative).read_bytes(), legacy)
            (snapshot / "index.json").write_bytes(b'{"changed":true}')
            with self.assertRaisesRegex(ValueError, "bytes"):
                stage_site(root, root, source)

    def test_generated_collection_descriptions(self):
        def record(identifier, title="Example", publisher="Partner", **extra):
            return {"@id": identifier, "@type": "EVORAO:Service", "search:publisherName": publisher,
                    "EVORAO:collection": {"dcterms:title": title, **extra}}
        sources = [record("urn:1"), record("urn:2", **{"dcterms:description": "Partner-supplied text"}),
                   record("urn:3", publisher="Second partner"), record("urn:4", title="")]
        generated = Counter()
        docs = publication_document({"@context": {}, "@graph": sources}, generated)["@graph"]
        descriptions = [n["EVORAO:collection"].get("dcterms:description") for n in docs]
        self.assertEqual(descriptions, [
            "In this EVORA snapshot, 2 catalogue records from Partner carry the collection label “Example”.",
            "Partner-supplied text",
            "In this EVORA snapshot, 1 catalogue record from Second partner carries the collection label “Example”.",
            None,
        ])
        self.assertEqual(sum(generated.values()), 2)

    def test_strict_pass_and_curation_failure(self):
        models = Path(os.environ["EVORAO_MODEL_DIR"])
        catalogue = {"@id": "urn:test:catalogue", "@type": "dcat:Catalog", "dcterms:title": "Fixture",
                     "dcterms:description": "Test catalogue", "dcat:dataset": {"@id": "urn:test:keyword"}}
        resource = {"@id": "urn:test:keyword", "@type": "EVORAO:Keyword", "dcterms:title": "Example"}
        portal = {"@context": {"EVORAO": "https://w3id.org/evorao/", "dcat": "http://www.w3.org/ns/dcat#",
                               "dcterms": "http://purl.org/dc/terms/", "xsd": "http://www.w3.org/2001/XMLSchema#",
                               "foaf": "http://xmlns.com/foaf/0.1/"},
                  "@graph": [catalogue, resource]}
        with tempfile.TemporaryDirectory() as tmp:
            directory = Path(tmp)
            source, candidate = directory / "source.jsonld", directory / "candidate.jsonld"
            for valid in (True, False):
                if not valid:
                    del resource["dcterms:title"]
                source.write_text(json.dumps(portal))
                candidate.write_text(json.dumps(publication_document(portal)))
                self.assertEqual(check(source, candidate, models, directory), valid)
                with (directory / "missing-metadata.csv").open(newline="") as stream:
                    rows = list(csv.DictReader(stream))
                if valid:
                    self.assertEqual(rows, [])
                else:
                    self.assertEqual([(r["record_id"], r["missing_predicate"]) for r in rows],
                                     [("urn:test:keyword", "http://purl.org/dc/terms/title")])
