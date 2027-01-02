"""GV2 Catalogue Registrar: publish the ODPS descriptor, a catalogue entry and a DCAT 3 export.

The objects go to the catalogue zone. OpenMetadata or another catalogue can ingest them, and it gets
lineage from the OpenLineage events (GV1)."""
from __future__ import annotations

import json

import yaml

from .platform import AlreadyExists, Platform, to_json, utcnow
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
        "region": plat.region, "approved_regions": p.spec["regions"],
        "retention_class": contract.retention_class,
        "classification": {f.name: {"classification": f.classification, "dpvCategory": f.dpv_category}
                           for f in contract.trusted_fields()},
        "current_snapshot_id": snapshot_id, "last_run_id": run_id, "updated_at": utcnow(),
    }
    immutable_key = f"releases/{table}/{run_id}.json"
    try:
        plat.catalogue.create(immutable_key, to_json(entry))
    except AlreadyExists:
        existing = json.loads(plat.catalogue.get(immutable_key))
        if {k: v for k, v in existing.items() if k != "updated_at"} != {
                k: v for k, v in entry.items() if k != "updated_at"}:
            raise ValueError("catalogue release entry differs from original intent")
        entry = existing
    plat.catalogue.put(f"entries/{table}.json", to_json(entry))
    plat.catalogue.put(f"dcat/{table}.jsonld", to_json(distribution(entry)))
    return entry


def distribution(entry: dict) -> dict:
    """Derive discovery metadata from the same immutable receipt as the snapshot."""
    table = entry["table"]
    return {
        "@context": {"dcat": "http://www.w3.org/ns/dcat#", "dct": "http://purl.org/dc/terms/"},
        "@id": f"urn:govingest:dataset:{table}", "@type": "dcat:Dataset",
        "dct:title": f"{entry['product_name']} ({entry['output_port']})", "dct:identifier": table,
        "dct:publisher": entry["owner"],
        "dct:conformsTo": {"@id": f"urn:odcs:{entry['contract_id']}:{entry['contract_version']}"},
        "dct:modified": entry["updated_at"],
        "dcat:distribution": [{"@type": "dcat:Distribution", "dct:format": "Apache Iceberg",
                               "dcat:accessURL": {"@id": entry["table_location"]}}],
    }
