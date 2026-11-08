package ingest.spec_test

import rego.v1

import data.ingest.spec

base := {
	"spec": {
		"pattern_id": "P2", "regions": ["local"],
		"product": {"output_port": "trusted-accounts"},
		"contract": {"major_version": 2},
		"position": {"type": "watermark", "overlap_minutes": 15},
		"target": {"merge_keys": ["account_id"]},
		"slo": {"freshness_minutes": 90},
		"source": {"secret_ref": "prod/crm/api-client"},
		"kit": {},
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
