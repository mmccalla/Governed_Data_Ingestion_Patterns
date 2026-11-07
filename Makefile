# CI gates. GitHub Actions calls the same targets (.github/workflows/ci.yml), so a local "make ci"
# gives the same result as the pull request check.
BASE ?= origin/main
PY   ?= python3

.PHONY: ci g0 g1 g2 g5 g6 g7 g8 g9 g10 run-demo

ci: g0 g1 g2 g5 g6 g7 g8 g9 g10
	@echo "ALL GATES PASSED"

g0:  ## G0 secrets scan of the full git history (gitleaks, .gitleaks.toml)
	@echo "== G0 secrets scan"
	gitleaks git --redact --no-banner --exit-code 1 .

g1:  ## G1 format: Rego format and strict compile
	@echo "== G1 policy format and compile"
	opa fmt --fail --list policies/ingest
	opa check --strict policies/ingest policies/data

g2:  ## G2 to G4: ODCS 3.1, ODPS 1.1 and pipeline specification schemas
	@echo "== G2-G4 standards schemas"
	govingest validate

g5:  ## G5 contract compatibility with the base branch (D20)
	@echo "== G5 contract compatibility against $(BASE)"
	govingest compat --base $(BASE)

g6:  ## G6 policy unit tests
	@echo "== G6 policy unit tests"
	opa test policies/ingest policies/data

g7:  ## G7 admission policy for each pipeline
	@echo "== G7 admission policy"
	govingest policy

g8:  ## G8 unit, kit and common acceptance tests (synthetic sources)
	@echo "== G8 tests"
	$(PY) -m pytest -q

g9:  ## G9 assembled artefacts are current: build/ must equal a fresh assemble
	@echo "== G9 assemble and compare"
	govingest assemble --out build > /dev/null
	git diff --exit-code --stat -- build/ && test -z "$$(git ls-files --others --exclude-standard build/)"

g10: ## G10 software bill of materials (CycloneDX)
	@echo "== G10 SBOM"
	mkdir -p dist && cyclonedx-py environment --output-format JSON --output-file dist/sbom.cdx.json > /dev/null
	@$(PY) -c "import json; d=json.load(open('dist/sbom.cdx.json')); print('sbom components:', len(d.get('components', [])))"
