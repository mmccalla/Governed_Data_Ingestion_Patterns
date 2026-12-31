#!/usr/bin/env python3
"""Read the real storage locations from the cloud provider and record them for the pipelines (D31, T7).
  deploy/app/check-locations.py gcp      # deploy.sh runs it with the values of deploy/env/gcp.env

Exit 0: all locations are approved and ConfigMap govingest-locations has the record.
Exit 1: a location is wrong or an item is absent. The script removes an old record, so the pipelines stop.
Exit 2: the provider did not answer. The old record stays, because nothing shows that it is wrong.
Needs gcloud and kubectl. It reads metadata only: no data and no secret value."""
import json
import os
import re
import subprocess
import sys
import tempfile
import time
from pathlib import Path

NS = "govingest"
NAME = "govingest-locations"
APPROVED = json.loads((Path(__file__).resolve().parents[2] / "policies/data/platform/data.json").read_text())


def ask(*command: str) -> str:
    done = subprocess.run(command, capture_output=True, text=True)
    if done.returncode:
        print(f"check-locations: no answer from: {' '.join(command[:4])}\n{done.stderr.strip()}", file=sys.stderr)
        sys.exit(2)
    return done.stdout.strip()


def gcp() -> dict[str, dict]:
    env, project = os.environ, os.environ["GCP_PROJECT"]
    items = {}

    def bucket(*names: str, variable: str) -> None:
        url = f"gs://{env[variable]}"
        region = ask("gcloud", "storage", "buckets", "describe", url, "--format=value(location)").lower()
        for name in names:
            items[name] = {"id": url, "region": region}
    bucket("landing", variable="LANDING_BUCKET")
    bucket("evidence", variable="EVIDENCE_BUCKET")
    bucket("quarantine", "catalogue", variable="WORK_BUCKET")
    bucket("warehouse", variable="WAREHOUSE_BUCKET")
    bucket("backups", variable="BACKUP_BUCKET")

    cluster = env["CLUSTER_NAME"]
    items["compute"] = {"id": cluster, "region": ask(
        "gcloud", "container", "clusters", "describe", cluster, f"--location={env['CLOUD_REGION']}",
        f"--project={project}", "--format=value(location)")}

    # A volume handle is projects/P/zones/Z/disks/D or projects/P/regions/R/disks/D.
    volumes = json.loads(ask("kubectl", "get", "pv", "-o", "json"))["items"]
    for name, claim in {"buffer": r"data-\d+-platform-", "position": r"platform-pg-\d+$"}.items():
        disks = [v["spec"].get("csi", {}).get("volumeHandle", "") for v in volumes
                 if v["spec"].get("claimRef", {}).get("namespace") == NS
                 and re.match(claim, v["spec"]["claimRef"]["name"])]
        items[name] = {"id": ", ".join(sorted(disks)), "region": one(
            [re.sub(r"-[a-z]$", "", d.split("/")[3]) if d.count("/") >= 5 else "" for d in disks])}

    secrets = json.loads(ask("gcloud", "secrets", "list", "--filter=name:govingest-", f"--project={project}",
                             "--format=json"))
    places = []
    for s in secrets:
        replicas = s["replication"].get("userManaged", {}).get("replicas")
        places += [r["location"] for r in replicas] if replicas else ["global"]
    items["secrets"] = {"id": f"{len(secrets)} secrets govingest-*" if secrets else "", "region": one(places)}

    # Audit logs of administrators go to a different, global destination. That is a written exception (D31).
    sink = ask("gcloud", "logging", "sinks", "describe", "_Default", f"--project={project}",
               "--format=value(destination)")
    place = re.search(r"/locations/([^/]+)/buckets/", sink)
    items["logs"] = {"id": sink, "region": place.group(1) if place else ""}
    return items


def one(places: list[str]) -> str:
    """The one region of all parts, or a text that no list approves."""
    return places[0] if len(set(places)) == 1 else " and ".join(sorted(set(places))) or "absent"


def main() -> int:
    readers = {"gcp": gcp}
    if len(sys.argv) != 2 or sys.argv[1] not in readers:
        print(f"check-locations: no location reader for: {' '.join(sys.argv[1:])}", file=sys.stderr)
        return 1
    region = os.environ["CLOUD_REGION"]
    items = readers[sys.argv[1]]()
    approved = set(APPROVED["allowed_regions"]) - {"local"}
    wrong = {n: i for n, i in items.items() if not i["id"] or i["region"] != region or region not in approved}
    for name, item in sorted(items.items()):
        print(f"{'WRONG' if name in wrong else 'ok':6}{name:12}{item['region']:16}{item['id']}")
    if wrong:
        print(f"check-locations: not in the approved region {region}: {', '.join(sorted(wrong))}", file=sys.stderr)
        ask("kubectl", "-n", NS, "delete", "configmap", NAME, "--ignore-not-found")
        return 1
    record = {"checked_at": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()), "region": region, "items": items}
    with tempfile.TemporaryDirectory() as folder:
        path = Path(folder) / "locations.json"
        path.write_text(json.dumps(record, indent=2))
        manifest = ask("kubectl", "-n", NS, "create", "configmap", NAME, f"--from-file=locations.json={path}",
                       "--dry-run=client", "-o", "yaml")
        subprocess.run(["kubectl", "apply", "-f", "-"], input=manifest, text=True, check=True)
    return 0


if __name__ == "__main__":
    sys.exit(main())
