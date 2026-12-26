"""The design document must agree with the repository. Copies of files must be exact and links must have a target.
Gate G9 runs this file. G8 does not collect it, because the test image does not have docs/ or build/."""
import re

import pytest
from conftest import REPO

DOC = REPO / "docs" / "Governed_Data_Ingestion_Patterns.md"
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
