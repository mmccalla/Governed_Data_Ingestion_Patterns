"""GV2 Catalogue Registrar: publish the ODPS descriptor, a catalogue entry and a DCAT 3 export."""
from __future__ import annotations

import json

import yaml

from .spec import Pipeline
from .workspace import Workspace, dump_json, utcnow


def register(ws: Workspace, p: Pipeline, snapshot_id: int, run_id: str) -> dict:
    port = p.output_port()
    contract = p.contract
    product_id = p.product["id"]
    (ws.catalogue / "products").mkdir(exist_ok=True)
    (ws.catalogue / "products" / f"{product_id}.odps.yaml").write_text(yaml.safe_dump(p.product, sort_keys=False))
    entry = {
        "table": p.target["table"],
        "product_id": product_id,
        "product_name": p.product.get("name"),
        "output_port": port["name"],
        "contract_id": contract.id,
        "contract_version": contract.version,
        "owner": p.spec["owner"],
        "cost_centre": p.spec["cost_centre"],
        "region": p.spec.get("region"),
        "retention_class": contract.retention_class,
        "classification": {f.name: {"classification": f.classification, "dpvCategory": f.dpv_category}
                           for f in contract.trusted_fields()},
        "current_snapshot_id": snapshot_id,
        "last_run_id": run_id,
        "updated_at": utcnow(),
    }
    dump_json(ws.catalogue / "entries" / f"{p.target['table']}.json", entry)
    dcat = {
        "@context": {"dcat": "http://www.w3.org/ns/dcat#", "dct": "http://purl.org/dc/terms/"},
        "@id": f"urn:govingest:dataset:{p.target['table']}",
        "@type": "dcat:Dataset",
        "dct:title": f"{p.product.get('name')} ({port['name']})",
        "dct:identifier": p.target["table"],
        "dct:publisher": p.spec["owner"],
        "dct:conformsTo": {"@id": f"urn:odcs:{contract.id}:{contract.version}"},
        "dct:modified": utcnow(),
        "dcat:distribution": [{"@type": "dcat:Distribution", "dct:format": "Apache Iceberg",
                               "dcat:accessURL": {"@id": f"iceberg://govingest/{p.target['table']}"}}],
    }
    dump_json(ws.catalogue / "dcat" / f"{p.target['table']}.jsonld", dcat)
    return entry
