# CI gates. GitHub Actions calls the same targets (.github/workflows/ci.yml), so "make ci" on a laptop gives
# the same result as the pull request check. Gate G8 needs Docker (tests/compose.yaml); g8-local runs the
# tests that need only Postgres and skips the rest.
BASE  ?= origin/main
PY    ?= python3
IMAGE ?= govingest:dev
RUNNER_IMAGE ?= govingest-runner:dev
TRIVY_SEVERITY ?= HIGH,CRITICAL

.PHONY: ci g0 g1 g2 g5 g6 g7 g8 g8-local g9 g10 g11 g12 g13 g14 image runner-image lock

ci: g0 g1 g2 g5 g6 g7 g11 g12 g14 g8 g9 g10 g13
	@echo "ALL GATES PASSED"

g0:  ## G0 secrets scan of the full git history (gitleaks, .gitleaks.toml)
	@echo "== G0 secrets scan"
	gitleaks git --redact --no-banner --exit-code 1 .

g1:  ## G1 policy format and strict compile
	@echo "== G1 policy format and compile"
	opa fmt --fail --list policies/ingest
	opa check --strict policies/ingest policies/data

g2:  ## G2 to G4: ODCS 3.1, ODPS 1.1 and pipeline specification schemas
	@echo "== G2-G4 standards schemas"
	govingest validate

g5:  ## G5 contract compatibility with the base branch (D20)
	@echo "== G5 contract compatibility against $(BASE)"
	govingest compat --base $(BASE)

g6:  ## G6 policy unit tests with full rule coverage
	@echo "== G6 policy unit tests"
	opa test policies/ingest policies/data
	opa test --coverage --threshold 100 policies/ingest policies/data > /dev/null

g7:  ## G7 admission policy for each pipeline
	@echo "== G7 admission policy"
	govingest policy

g8:  ## G8 tests on real services: Postgres, Kafka, Debezium, Silo (S3), Lakekeeper, OPA
	@echo "== G8 integration tests (tests/compose.yaml)"
	docker compose -f tests/compose.yaml run --rm --build tests; rc=$$?; \
	  if [ $$rc -ne 0 ]; then docker compose -f tests/compose.yaml logs --no-color --tail 150 connect | grep -iE "error|warn|exception|stream|snapshot|heartbeat" | tail -60; fi; \
	  docker compose -f tests/compose.yaml down -v --remove-orphans > /dev/null 2>&1; exit $$rc

g8-local:  ## G8 subset without Docker: needs local PostgreSQL binaries or GOVINGEST_TEST_PG_DSN
	$(PY) -m pytest -q -rs

g9:  ## G9 generated files and documents are current: build/ must equal a new assembly, copies in docs/ must be exact
	@echo "== G9 assemble and compare"
	govingest assemble --out build > /dev/null
	git diff --exit-code --stat -- build/ && test -z "$$(git ls-files --others --exclude-standard build/)"
	$(PY) -m pytest -q -p no:cacheprovider tests/docs_check.py

g10: ## G10 software bill of materials (CycloneDX) from the locked dependencies
	@echo "== G10 SBOM"
	mkdir -p dist && cyclonedx-py requirements requirements.lock --of JSON -o dist/sbom.cdx.json > /dev/null
	@$(PY) -c "import json; d=json.load(open('dist/sbom.cdx.json')); print('sbom components:', len(d.get('components', [])))"

g11: ## G11 static analysis: Python code (bandit, ruff, mypy) and GitHub Actions workflows (zizmor)
	@echo "== G11 static analysis"
	bandit -q -c pyproject.toml -r src sim
	ruff check src sim tests
	mypy src
	zizmor --offline --min-severity low .github/workflows

g12: ## G12 dependency vulnerability scan of the hashed lock files (pip-audit, PyPI advisory data)
	@echo "== G12 dependency vulnerabilities"
	pip-audit -r requirements.lock --require-hashes --disable-pip --progress-spinner off --strict
	pip-audit -r requirements-dev.lock --require-hashes --disable-pip --progress-spinner off --strict

g13: image runner-image ## G13 container image scan: the govingest image and the runner image (Trivy)
	@echo "== G13 image scan $(IMAGE)"
	trivy image --scanners vuln --severity $(TRIVY_SEVERITY) --ignore-unfixed --ignorefile .trivyignore.yaml --exit-code 1 --no-progress $(IMAGE)
	trivy image --scanners vuln --severity $(TRIVY_SEVERITY) --ignore-unfixed --ignorefile .trivyignore.yaml --exit-code 1 --no-progress $(RUNNER_IMAGE)

g14: ## G14 infrastructure as code: Terraform format and validate, Trivy misconfiguration scan of deploy/
	@echo "== G14 infrastructure as code"
	terraform fmt -check -recursive deploy/terraform
	cd deploy/terraform/gcp && terraform providers lock -platform=linux_amd64 -platform=linux_arm64 -platform=darwin_amd64 -platform=darwin_arm64 -platform=windows_amd64 && sed "s/^/LOCK|/" .terraform.lock.hcl
	for c in gcp aws azure; do (cd deploy/terraform/$$c && terraform init -backend=false -input=false > /dev/null && terraform validate) || exit 1; done
	for o in deploy/platform/overlays/* deploy/app/overlays/* deploy/demo/overlays/*; do \
	  mkdir -p dist/rendered/$$o && kustomize build $$o > dist/rendered/$$o/all.yaml || exit 1; done
	mkdir -p dist/rendered/deploy/runners && sed 's|RUNNER_IMAGE|govingest-runner:dev|' deploy/runners/values.yaml > dist/runner-values.yaml
	helm template govingest-ci oci://ghcr.io/actions/actions-runner-controller-charts/gha-runner-scale-set --version 0.15.1 \
	  -n arc-runners -f dist/runner-values.yaml --set githubConfigUrl=https://github.com/mmccalla/Governed_Data_Ingestion_Patterns \
	  --set githubConfigSecret=arc-github-app > dist/rendered/deploy/runners/all.yaml
	cp deploy/runners/rbac.yaml dist/rendered/deploy/runners/rbac.yaml
	trivy config --severity $(TRIVY_SEVERITY) --ignorefile .trivyignore.yaml --exit-code 1 dist/rendered
	trivy config --severity $(TRIVY_SEVERITY) --ignorefile .trivyignore.yaml --skip-dirs '**/examples' --exit-code 1 deploy/terraform

image:
	docker build -t $(IMAGE) .

runner-image:
	docker build -t $(RUNNER_IMAGE) deploy/runners

lock: ## regenerate the hashed lock files after a change to pyproject.toml
	uv pip compile pyproject.toml --generate-hashes --python-version 3.13 --universal -q -o requirements.lock
	uv pip compile pyproject.toml --extra dev --generate-hashes --python-version 3.13 --universal -q -o requirements-dev.lock
