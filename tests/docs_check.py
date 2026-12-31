"""Checks that need the full repository. The design document must agree with it: exact copies and links with a target.
Gate G9 runs this file. G8 does not collect it, because the test image has only a part of the repository."""
import hashlib
import json
import re

import pytest
import yaml
from conftest import REPO

DOC = REPO / "docs" / "Governed_Data_Ingestion_Patterns.md"
APACHE_2_SHA256 = "cfc7749b96f63bd31c3c42b5c471bf756814053e847c10f3eb003417bc523d30"  # official text
COPY = re.compile(r"^(?:File|Assembled artefact|Platform data,) (\S+):\n\n```\n(.*?)\n```", re.M | re.S)


@pytest.mark.parametrize(("path", "copy"), COPY.findall(DOC.read_text()), ids=lambda v: v if "\n" not in v else "")
def test_copied_file_equals_the_repository_file(path, copy):
    assert copy.strip() == (REPO / path).read_text().strip()


def test_relative_links_have_a_target():
    links = re.findall(r"\]\((?!https?:|#)([^)#]+)", DOC.read_text())
    assert links and [link for link in links if not (DOC.parent / link).exists()] == []


def test_design_decision_ids_are_complete():
    ids = [int(n) for n in re.findall(r"^\| D(\d+) \|", DOC.read_text(), re.M)]
    assert ids == list(range(1, len(ids) + 1))
    assert f"D1 to D{len(ids)}" in DOC.read_text()


def test_agent_instructions_agree_with_the_code():
    text = (REPO / "AGENTS.md").read_text()
    code = "".join(p.read_text() for p in (REPO / "src/govingest").glob("*.py"))
    table = text.split("## Status of a run")[1].split("## How a pipeline")[0]
    documented = set(re.findall(r"^\| `(\w+)` \|", table, re.M))
    assert documented == set(re.findall(r"""status(?:=|": )"(\w+)""", code)) - {"running"}
    functions = re.findall(r"`(?:runner|trusted|evidence\.Recorder)\.(\w+)`", text)
    assert functions and [n for n in functions if f"def {n}(" not in code] == []
    assert [n for n in re.findall(r"`govingest ([a-z-]+)", text) if f'"{n}"' not in code] == []
    assert [link for link in re.findall(r"\]\(([^)]+)\)", text) if not (REPO / link).exists()] == []


def test_licence_is_the_same_in_all_places():
    assert hashlib.sha256((REPO / "LICENSE").read_bytes()).hexdigest() == APACHE_2_SHA256
    assert 'license = "Apache-2.0"' in (REPO / "pyproject.toml").read_text()
    assert 'image.licenses="Apache-2.0"' in (REPO / "Dockerfile").read_text()


def test_each_standard_schema_has_an_attribution():
    notices = (REPO / "THIRD_PARTY_NOTICES.md").read_text()
    assert [p.name for p in (REPO / "schemas").glob("od*.json") if p.name not in notices] == []


def test_git_ignores_terraform_state():
    ignored = (REPO / ".gitignore").read_text().split()
    assert {".terraform/", "*.tfstate", "*.tfstate.*", "*.tfvars", "*.tfplan"} <= set(ignored)


def test_e2e_puts_a_value_in_each_cloud_secret():
    refs = json.loads((REPO / "build/secret-refs.json").read_text())["secret_refs"]
    script = (REPO / "deploy/e2e.sh").read_text()
    assert [r for r in refs if not re.search(rf"put {re.escape(r.replace('/', '.'))}( <|$)", script, re.M)] == []


def test_registration_job_has_the_label_that_deploy_uses_and_shows_the_error():
    job = yaml.safe_load((REPO / "build/k8s/register-connectors.yaml").read_text())
    assert job["metadata"]["labels"]["app.kubernetes.io/name"] == "register-connectors"
    assert "--fail-with-body" in job["spec"]["template"]["spec"]["containers"][0]["command"][2]


def test_every_pod_that_admits_data_mounts_the_record():
    text = "".join((REPO / f).read_text() for f in ("build/k8s/receiver-payment-events-p3.yaml",
                                                    "build/k8s/register-connectors.yaml"))
    assert text.count("name: govingest-locations") == 2
    for dag in (REPO / "build/dags").glob("*.py"):
        assert 'name="govingest-locations"' in dag.read_text()
    assert "govingest-locations" in (REPO / "deploy/e2e.sh").read_text()
    assert "govingest-locations" in (REPO / "deploy/demo/extra-checks.sh").read_text()
