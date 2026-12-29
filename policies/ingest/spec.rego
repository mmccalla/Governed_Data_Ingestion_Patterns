# CI gate G7: admission rules for a pipeline (specification + ODCS contract + ODPS descriptor).
# Input: {"spec": ..., "contract": ..., "product": ...}. Any deny message fails the gate.
package ingest.spec

import rego.v1

spec := input.spec

contract := input.contract

product := input.product

fields := contract.schema[0].properties

custom(p) := {c.property: c.value | some c in object.get(p, "customProperties", [])}

# --- Binding between the three files ---------------------------------------------------------
port := [p | some p in product.outputPorts; p.name == spec.product.output_port]

deny contains msg if {
	count(port) != 1
	msg := sprintf("product must have exactly one output port %q", [spec.product.output_port])
}

deny contains msg if {
	some p in port
	id := object.get(p, "contractId", "none")
	id != contract.id
	msg := sprintf("output port %q refers to contract %q, not %q", [p.name, id, contract.id])
}

deny contains msg if {
	to_number(split(contract.version, ".")[0]) != spec.contract.major_version
	msg := sprintf("spec accepts contract major version %d but contract is %s", [spec.contract.major_version, contract.version])
}

deny contains msg if {
	keys := {p.name | some p in fields; p.primaryKey == true}
	{k | some k in spec.target.merge_keys} != keys
	msg := sprintf("merge keys %v do not equal contract primary key %v", [spec.target.merge_keys, keys])
}

# --- Governance -----------------------------------------------------------------------------
deny contains "contract has no team member with role Owner" if {
	count([m | some m in object.get(contract, ["team", "members"], []); m.role == "Owner"]) == 0
}

deny contains msg if {
	class := object.get(custom(contract), "retentionClass", "none")
	not data.platform.retention_classes[class]
	msg := sprintf("contract retentionClass %v is not an approved retention class", [class])
}

deny contains msg if {
	some r in spec.regions
	not region_ok(r)
	msg := sprintf("region %v is not approved", [r])
}

region_ok(r) if r in data.platform.allowed_regions

deny contains msg if {
	some p in fields
	not p.classification
	msg := sprintf("field %s has no classification", [p.name])
}

deny contains msg if {
	some p in fields
	p.classification
	not p.classification in data.platform.classifications
	msg := sprintf("field %s has unknown classification", [p.name])
}

deny contains msg if {
	some p in fields
	c := custom(p)
	c.dpvCategory
	not c.protection
	not legal_basis_ok(c)
	msg := sprintf("personal data field %s needs a protection action or a DPV legal basis", [p.name])
}

deny contains msg if {
	some p in fields
	c := custom(p)
	c.dpvCategory
	c.protection == "keep"
	not legal_basis_ok(c)
	msg := sprintf("personal data field %s cannot be kept without a DPV legal basis", [p.name])
}

deny contains msg if {
	some p in fields
	c := custom(p)
	c.protection
	not known_action(c.protection)
	msg := sprintf("field %s has unknown protection %v", [p.name, c.protection])
}

legal_basis_ok(c) if c.dpvLegalBasis in data.platform.legal_bases

known_action(a) if a in data.platform.protection_actions

# The contract latency is the promise. The pipeline objective must be inside it.
deny contains msg if {
	some s in object.get(contract, "slaProperties", [])
	s.property == "latency"
	s.unit == "m"
	spec.slo.freshness_minutes > s.value
	msg := sprintf("slo.freshness_minutes %d is more than contract latency %v minutes", [spec.slo.freshness_minutes, s.value])
}

# A higher limit needs a reviewed change of the platform data, not only of the pipeline (D23).
deny contains msg if {
	ceiling := data.platform.max_delete_fraction_ceiling
	spec.controls.max_delete_fraction > ceiling
	msg := sprintf("controls.max_delete_fraction %v is more than the platform ceiling %v (D23)", [spec.controls.max_delete_fraction, ceiling])
}

# --- No literal secrets ---------------------------------------------------------------------
secret_words := {"password", "secret", "token", "apikey", "api_key"}

deny contains msg if {
	walk(spec, [path, value])
	is_string(value)
	key := lower(path[count(path) - 1])
	some w in secret_words
	contains(key, w)
	not endswith(key, "_ref")
	not endswith(key, "_url")
	msg := sprintf("literal secret in %v: use a secret_ref", [concat(".", path)])
}

deny contains msg if {
	walk(spec, [path, value])
	is_string(value)
	regex.match(`://[^/@\s:]+:[^/@\s]+@`, value)
	msg := sprintf("password in a URL in %v: use a secret_ref", [concat(".", [sprintf("%v", [p]) | some p in path])])
}

# --- Pattern kits ---------------------------------------------------------------------------
deny contains "P1: kit.completion_signal is required" if {
	spec.pattern_id == "P1"
	not spec.kit.completion_signal
}

deny contains "P2: position.overlap_minutes must be 1 or more" if {
	spec.pattern_id == "P2"
	object.get(spec.position, "overlap_minutes", 0) < 1
}

deny contains "P2: key_comparison needs kit.key_comparison true" if {
	spec.pattern_id == "P2"
	spec.target.delete_method == "key_comparison"
	not spec.kit.key_comparison == true
}

deny contains "P3: kit.timestamp_tolerance_seconds is required" if {
	spec.pattern_id == "P3"
	not spec.kit.timestamp_tolerance_seconds
}

deny contains msg if {
	spec.pattern_id == "P3"
	spec.kit.timestamp_tolerance_seconds > data.platform.max_timestamp_tolerance_seconds
	msg := sprintf("P3: timestamp tolerance %d is more than %d", [spec.kit.timestamp_tolerance_seconds, data.platform.max_timestamp_tolerance_seconds])
}

deny contains "P3: kit.key_hold must be true (D14)" if {
	spec.pattern_id == "P3"
	not spec.kit.key_hold == true
}

# P4: the connector must capture exactly the contract columns, so that no extra personal data lands.
deny contains msg if {
	spec.pattern_id == "P4"
	contract_cols := {p.name | some p in fields; p.name != "deleted_at"}
	cols := {c | some c in object.get(spec.kit, "column_include_list", [])}
	cols != contract_cols
	msg := sprintf("P4: column_include_list %v does not equal contract columns %v", [cols, contract_cols])
}

deny contains "P4: soft_delete needs a deleted_at field in the contract" if {
	spec.pattern_id == "P4"
	spec.target.delete_method == "soft_delete"
	count([p | some p in fields; p.name == "deleted_at"]) == 0
}

deny contains "P5: kit.ignore_replace_snapshots must be true" if {
	spec.pattern_id == "P5"
	not spec.kit.ignore_replace_snapshots == true
}
