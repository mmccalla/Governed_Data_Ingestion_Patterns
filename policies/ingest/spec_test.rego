package ingest.spec_test

import rego.v1

import data.ingest.spec

base := {
	"spec": {
		"pattern_id": "P2", "regions": ["local"],
		"product": {"output_port": "trusted-accounts"},
		"contract": {"major_version": 2},
		"position": {"type": "watermark", "overlap_minutes": 15},
		"target": {"merge_keys": ["account_id"], "delete_method": "key_comparison"},
		"slo": {"freshness_minutes": 90},
		"source": {"secret_ref": "prod/crm/api-client", "endpoint": "${CRM_BASE_URL}/v2/accounts"},
		"kit": {"key_comparison": true},
		"controls": {"max_delete_fraction": 0.1},
	},
	"contract": {
		"id": "crm-accounts", "version": "2.1.0",
		"team": {"members": [{"username": "x", "role": "Owner"}]},
		"customProperties": [{"property": "retentionClass", "value": "R-7Y"}],
		"slaProperties": [{"property": "latency", "value": 120, "unit": "m"}],
		"schema": [{"name": "accounts", "properties": [
			{"name": "account_id", "primaryKey": true, "classification": "internal"},
			{"name": "email", "classification": "restricted", "customProperties": [{"property": "dpvCategory", "value": "dpv-pd:EmailAddress"}, {"property": "protection", "value": "tokenise"}]},
		]}],
	},
	"product": {"outputPorts": [{"name": "trusted-accounts", "contractId": "crm-accounts"}]},
}

test_valid_pipeline_has_no_deny if {
	count(spec.deny) == 0 with input as base
}

test_literal_secret_is_denied if {
	bad := json.patch(base, [{"op": "add", "path": "/spec/source/client_secret", "value": "s3cr3t"}])
	some m in spec.deny with input as bad
	startswith(m, "literal secret in source.client_secret")
}

test_personal_field_without_protection_is_denied if {
	bad := json.patch(base, [{"op": "replace", "path": "/contract/schema/0/properties/1/customProperties", "value": [{"property": "dpvCategory", "value": "dpv-pd:EmailAddress"}]}])
	"personal data field email needs a protection action or a DPV legal basis" in spec.deny with input as bad
}

test_port_bound_to_other_contract_is_denied if {
	bad := json.patch(base, [{"op": "replace", "path": "/product/outputPorts/0/contractId", "value": "crm-accounts-v1"}])
	count(spec.deny) == 1 with input as bad
}

test_freshness_outside_contract_latency_is_denied if {
	bad := json.patch(base, [{"op": "replace", "path": "/spec/slo/freshness_minutes", "value": 180}])
	"slo.freshness_minutes 180 is more than contract latency 120 minutes" in spec.deny with input as bad
}

test_merge_keys_must_equal_primary_key if {
	bad := json.patch(base, [{"op": "replace", "path": "/spec/target/merge_keys", "value": ["email"]}])
	count(spec.deny) == 1 with input as bad
}

test_p3_tolerance_limit if {
	bad := json.patch(base, [
		{"op": "replace", "path": "/spec/pattern_id", "value": "P3"},
		{"op": "replace", "path": "/spec/kit", "value": {"timestamp_tolerance_seconds": 900, "key_hold": true}},
	])
	"P3: timestamp tolerance 900 is more than 300" in spec.deny with input as bad
}

test_unapproved_region_is_denied if {
	bad := json.patch(base, [{"op": "replace", "path": "/spec/regions", "value": ["local", "us-east-1"]}])
	"region us-east-1 is not approved" in spec.deny with input as bad
}

# Each case removes or changes one value. The value is absent, unknown or not permitted, thus the gate must deny.
negative_cases := {
	"contract has no retentionClass": {"path": "/contract/customProperties", "op": "remove"},
	"retentionClass is unknown": {"path": "/contract/customProperties/0/value", "op": "replace", "value": "R-9Y"},
	"output port has no contractId": {"path": "/product/outputPorts/0/contractId", "op": "remove"},
	"output port is unknown": {"path": "/spec/product/output_port", "op": "replace", "value": "other"},
	"major version is different": {"path": "/spec/contract/major_version", "op": "replace", "value": 1},
	"contract has no owner": {"path": "/contract/team", "op": "remove"},
	"field has no classification": {"path": "/contract/schema/0/properties/0/classification", "op": "remove"},
	"protection is unknown": {"path": "/contract/schema/0/properties/1/customProperties/1/value", "op": "replace", "value": "scramble"},
	"password is in a URL": {"path": "/spec/source/endpoint", "op": "replace", "value": "https://user:Passw0rd@crm.example/v2"},
	"key comparison is off": {"path": "/spec/kit/key_comparison", "op": "remove"},
	"P2 has no overlap": {"path": "/spec/position/overlap_minutes", "op": "remove"},
}

test_each_negative_case_is_denied if {
	every _, change in negative_cases {
		count(spec.deny) > 0 with input as json.patch(base, [change])
	}
}

with_pattern(pattern, kit, method) := json.patch(base, [
	{"op": "replace", "path": "/spec/pattern_id", "value": pattern},
	{"op": "replace", "path": "/spec/kit", "value": kit},
	{"op": "replace", "path": "/spec/target/delete_method", "value": method},
])

test_pattern_kit_rules if {
	"P1: kit.completion_signal is required" in spec.deny with input as with_pattern("P1", {}, "not_applicable")
	"P3: kit.key_hold must be true (D14)" in spec.deny with input as with_pattern("P3", {}, "not_applicable")
	"P3: kit.timestamp_tolerance_seconds is required" in spec.deny with input as with_pattern("P3", {"key_hold": true}, "not_applicable")
	"P4: soft_delete needs a deleted_at field in the contract" in spec.deny with input as with_pattern("P4", {}, "soft_delete")
	"P5: kit.ignore_replace_snapshots must be true" in spec.deny with input as with_pattern("P5", {}, "not_applicable")
}

test_p4_columns_must_equal_contract if {
	good := with_pattern("P4", {"column_include_list": ["account_id", "email"]}, "hard_delete")
	count(spec.deny) == 0 with input as good
	bad := with_pattern("P4", {"column_include_list": ["account_id"]}, "hard_delete")
	count(spec.deny) == 1 with input as bad
	absent := with_pattern("P4", {}, "hard_delete")
	count(spec.deny) == 1 with input as absent
}

test_personal_field_with_legal_basis_is_permitted if {
	basis := [{"property": "dpvCategory", "value": "dpv-pd:Name"}, {"property": "dpvLegalBasis", "value": "dpv:Contract"}]
	good := json.patch(base, [{"op": "replace", "path": "/contract/schema/0/properties/1/customProperties", "value": basis}])
	count(spec.deny) == 0 with input as good
}

test_delete_limit_above_the_ceiling_is_denied if {
	at := json.patch(base, [{"op": "replace", "path": "/spec/controls/max_delete_fraction", "value": 0.25}])
	count(spec.deny) == 0 with input as at
	above := json.patch(base, [{"op": "replace", "path": "/spec/controls/max_delete_fraction", "value": 0.26}])
	"controls.max_delete_fraction 0.26 is more than the platform ceiling 0.25 (D23)" in spec.deny with input as above
}

test_duplicate_matching_port_is_denied if {
	bad := json.patch(base, [{"op": "add", "path": "/product/outputPorts/-", "value": {"name": "trusted-accounts", "contractId": "crm-accounts", "version": "2.1.1"}}])
	count(spec.deny) > 0 with input as bad
}

test_unknown_classification_is_denied if {
	bad := json.patch(base, [{"op": "replace", "path": "/contract/schema/0/properties/0/classification", "value": "unknown"}])
	"field account_id has unknown classification" in spec.deny with input as bad
}

test_explicit_personal_keep_without_basis_is_denied if {
	bad := json.patch(base, [{"op": "replace", "path": "/contract/schema/0/properties/1/customProperties/1/value", "value": "keep"}])
	"personal data field email cannot be kept without a DPV legal basis" in spec.deny with input as bad
}
