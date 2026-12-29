# CP2 publication decision (standard path step 9). Data is trusted only when T1 to T8 pass (Section 5).
package ingest.publish

import rego.v1

# T1 Contract conformance: no payload error, every table-level assertion passed, validity objective met.
# Row-level failures are already in quarantine (SP6). The validity objective limits how many there can be.
default t1 := false

t1 if {
	count(input.validation.payload_errors) == 0
	every a in input.validation.assertions {
		assertion_ok(a)
	}
	validity_ok
}

validity_ok if input.validation.received == 0

validity_ok if {
	input.validation.received > 0
	input.validation.passed / input.validation.received >= input.slo.validity_pass_rate
}

assertion_ok(a) if a.scope == "row"

assertion_ok(a) if a.success == true

# ODCS severity: only a rule with severity error blocks. The result stays in the evidence.
assertion_ok(a) if a.severity in {"warning", "info"}

# T2 Ownership and source: named owner, contract owner, product output port bound to this contract.
default t2 := false

t2 if {
	input.pipeline.owner != ""
	input.contract.owner != null
	input.product.id != null
	input.product.output_port_contract_id == input.contract.id
}

# T3 Classification: every field has a classification.
default t3 := false

t3 if {
	count(input.protection) > 0
	every _, f in input.protection {
		f.classification in data.platform.classifications
	}
}

# T4 Protection: personal data is removed, tokenised or truncated, or kept with a DPV legal basis.
unprotected contains name if {
	some name, f in input.protection
	f.dpvCategory
	f.action == "keep"
	not legal_basis_ok(f)
}

legal_basis_ok(f) if f.legal_basis in data.platform.legal_bases

default t4 := false

t4 if {
	count(input.protection) > 0
	count(unprotected) == 0
	every _, f in input.protection {
		f.action in data.platform.protection_actions
	}
}

# T5 Completeness: reconciliation passed.
default t5 := false

t5 if input.reconciliation.success == true

# T6 Lineage: the START event exists and each payload has a landing object.
default t6 := false

t6 if {
	input.lineage.start_emitted == true
	input.lineage.landing_uris > 0
	input.lineage.landing_uris == input.lineage.landing_expected
}

# T7 Retention and region: the run region is approved for the platform and for this product.
default t7 := false

t7 if {
	data.platform.retention_classes[input.contract.retention_class]
	input.pipeline.region in data.platform.allowed_regions
	input.pipeline.region in input.pipeline.regions
}

# T8 Catalogue and cost: cost centre and product present.
default t8 := false

t8 if {
	regex.match(`^CC-[0-9]{4}$`, input.pipeline.cost_centre)
	input.product.id != null
}

result(true) := "pass"

result(false) := "fail"

criteria := {
	"T1": result(t1),
	"T2": result(t2),
	"T3": result(t3),
	"T4": result(t4),
	"T5": result(t5),
	"T6": result(t6),
	"T7": result(t7),
	"T8": result(t8),
}

deny contains sprintf("%s failed", [k]) if {
	some k, v in criteria
	v == "fail"
}

deny contains sprintf("T4: personal data field %s has no protection and no legal basis", [n]) if some n in unprotected

deny contains "T6: OpenLineage START event was not emitted" if {
	not input.lineage.start_emitted
}

decision := {"allow": count(deny) == 0, "criteria": criteria, "deny": sort(deny)}
