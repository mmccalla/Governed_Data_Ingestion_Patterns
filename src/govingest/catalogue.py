"""GV2 Catalogue Registrar: publish the ODPS descriptor, a catalogue entry and a DCAT 3 export.

The objects go to the catalogue zone. OpenMetadata or another catalogue can ingest them, and it gets
lineage from the OpenLineage events (GV1)."""
from __future__ import annotations

import os

import yaml

from .platform import Platform, to_json, utcnow
from .spec import Pipeline


def register(plat: Platform, p: Pipeline, snapshot_id: int, run_id: str, table_location: str) -> dict:
    port = p.output_port()
    contract = p.contract
    product_id = p.product["id"]
    table = p.target["table"]
    plat.catalogue.put(f"products/{product_id}.odps.yaml", yaml.safe_dump(p.product, sort_keys=False).encode())
    entry = {
        "table": table, "table_location": table_location, "product_id": product_id,
        "product_name": p.product.get("name"), "output_port": port["name"],
        "contract_id": contract.id, "contract_version": contract.version,
        "owner": p.spec["owner"], "cost_centre": p.spec["cost_centre"],
        "region": os.environ.get("GOVINGEST_REGION", "local"), "approved_regions": p.spec["regions"],
        "retention_class": contract.retention_class,
        "classification": {f.name: {"classification": f.classification, "dpvCategory": f.dpv_category}
                           for f in contract.trusted_fields()},
        "current_snapshot_id": snapshot_id, "last_run_id": run_id, "updated_at": utcnow(),
    }
    plat.catalogue.put(f"entries/{table}.json", to_json(entry))
    dcat = {
        "@context": {"dcat": "http://www.w3.org/ns/dcat#", "dct": "http://purl.org/dc/terms/"},
        "@id": f"urn:govingest:dataset:{table}", "@type": "dcat:Dataset",
        "dct:title": f"{p.product.get('name')} ({port['name']})", "dct:identifier": table,
        "dct:publisher": p.spec["owner"], "dct:conformsTo": {"@id": f"urn:odcs:{contract.id}:{contract.version}"},
        "dct:modified": utcnow(),
        "dcat:distribution": [{"@type": "dcat:Distribution", "dct:format": "Apache Iceberg",
                               "dcat:accessURL": {"@id": table_location}}],
    }
    plat.catalogue.put(f"dcat/{table}.jsonld", to_json(dcat))
    return entry
