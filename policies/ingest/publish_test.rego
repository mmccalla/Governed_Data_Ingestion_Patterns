package ingest.publish_test

import rego.v1

import data.ingest.publish

good := {
	"pipeline": {"pipeline_id": "crm-accounts-p2", "owner": "owner@example.org", "cost_centre": "CC-1234", "region": "local", "regions": ["local", "europe-west2"]},
	"contract": {"id": "crm-accounts", "version": "2.1.0", "owner": "head-of-customer-data", "retention_class": "R-7Y"},
	"product": {"id": "crm-accounts-product", "output_port_contract_id": "crm-accounts"},
	"validation": {"payload_errors": [], "assertions": [{"assertion": "required", "column": "account_id", "success": true, "scope": "row"}, {"assertion": "rowCount", "success": true, "scope": "table"}], "received": 100, "passed": 99},
	"slo": {"freshness_minutes": 90, "validity_pass_rate": 0.98},
	"protection": {
		"account_id": {"classification": "internal", "action": "keep"},
		"email": {"classification": "restricted", "dpvCategory": "dpv-pd:EmailAddress", "action": "tokenise"},
		"full_name": {"classification": "restricted", "dpvCategory": "dpv-pd:Name", "action": "keep", "legal_basis": "dpv:Contract"},
	},
	"reconciliation": {"success": true},
	"lineage": {"start_emitted": true, "landing_uris": 2, "landing_expected": 2},
}

test_all_criteria_pass if {
	d := publish.decision with input as good
	d.allow
	every _, v in d.criteria {
		v == "pass"
	}
}

test_failed_table_assertion_blocks_t1 if {
	bad := json.patch(good, [{"op": "replace", "path": "/validation/assertions/1/success", "value": false}])
	d := publish.decision with input as bad
	not d.allow
	d.criteria.T1 == "fail"
}

test_low_validity_blocks_t1 if {
	bad := json.patch(good, [{"op": "replace", "path": "/validation/passed", "value": 90}])
	d := publish.decision with input as bad
	d.criteria.T1 == "fail"
}

test_unprotected_personal_data_blocks_t4 if {
	bad := json.patch(good, [{"op": "remove", "path": "/protection/full_name/legal_basis"}])
	d := publish.decision with input as bad
	d.criteria.T4 == "fail"
	"T4: personal data field full_name has no protection and no legal basis" in d.deny
}

test_reconciliation_failure_blocks_t5 if {
	bad := json.patch(good, [{"op": "replace", "path": "/reconciliation/success", "value": false}])
	d := publish.decision with input as bad
	d.criteria.T5 == "fail"
}

test_unapproved_region_blocks_t7 if {
	bad := json.patch(good, [{"op": "replace", "path": "/pipeline/region", "value": "us-east-1"}])
	d := publish.decision with input as bad
	d.criteria.T7 == "fail"
}

test_wrong_contract_binding_blocks_t2 if {
	bad := json.patch(good, [{"op": "replace", "path": "/product/output_port_contract_id", "value": "other"}])
	d := publish.decision with input as bad
	d.criteria.T2 == "fail"
}

test_failed_row_assertion_does_not_block_when_quarantined if {
	ok := json.patch(good, [{"op": "replace", "path": "/validation/assertions/0/success", "value": false}])
	d := publish.decision with input as ok
	d.criteria.T1 == "pass"
}

test_empty_batch_with_deletes_passes_t1 if {
	ok := json.patch(good, [{"op": "replace", "path": "/validation/received", "value": 0}, {"op": "replace", "path": "/validation/passed", "value": 0}])
	d := publish.decision with input as ok
	d.criteria.T1 == "pass"
}

test_region_not_approved_for_product_blocks_t7 if {
	bad := json.patch(good, [{"op": "replace", "path": "/pipeline/region", "value": "uksouth"}])
	d := publish.decision with input as bad
	d.criteria.T7 == "fail"
}

test_missing_start_event_blocks_t6 if {
	bad := json.patch(good, [{"op": "replace", "path": "/lineage/start_emitted", "value": false}])
	d := publish.decision with input as bad
	d.criteria.T6 == "fail"
	"T6: OpenLineage START event was not emitted" in d.deny
}

test_missing_landing_object_blocks_t6 if {
	bad := json.patch(good, [{"op": "replace", "path": "/lineage/landing_uris", "value": 1}])
	d := publish.decision with input as bad
	d.criteria.T6 == "fail"
}

test_no_expected_landing_count_blocks_t6 if {
	bad := json.patch(good, [{"op": "remove", "path": "/lineage/landing_expected"}])
	d := publish.decision with input as bad
	d.criteria.T6 == "fail"
}

test_no_fields_blocks_t3_and_t4 if {
	bad := json.patch(good, [{"op": "replace", "path": "/protection", "value": {}}])
	d := publish.decision with input as bad
	d.criteria.T3 == "fail"
	d.criteria.T4 == "fail"
}

test_absent_classification_blocks_t3 if {
	bad := json.patch(good, [{"op": "remove", "path": "/protection/account_id/classification"}])
	d := publish.decision with input as bad
	d.criteria.T3 == "fail"
}

test_table_rule_with_severity_warning_does_not_block if {
	warn := {"assertion": "volume", "success": false, "scope": "table", "severity": "warning"}
	d := publish.decision with input as json.patch(good, [{"op": "add", "path": "/validation/assertions/-", "value": warn}])
	d.allow
}

test_absent_start_event_blocks_t6 if {
	bad := json.patch(good, [{"op": "remove", "path": "/lineage/start_emitted"}])
	d := publish.decision with input as bad
	d.criteria.T6 == "fail"
	"T6: OpenLineage START event was not emitted" in d.deny
}

test_region_outside_the_product_blocks_t7 if {
	bad := json.patch(good, [{"op": "replace", "path": "/pipeline/region", "value": "us-central1"}])
	d := publish.decision with input as bad
	d.criteria.T7 == "fail"
}

test_unknown_cost_centre_blocks_t8 if {
	bad := json.patch(good, [{"op": "replace", "path": "/pipeline/cost_centre", "value": "none"}])
	d := publish.decision with input as bad
	d.criteria.T8 == "fail"
}

test_unknown_classification_blocks_t3 if {
	bad := json.patch(good, [{"op": "replace", "path": "/protection/email/classification", "value": "unknown"}])
	d := publish.decision with input as bad
	d.criteria.T3 == "fail"
	not d.allow
}

test_unknown_action_blocks_t4 if {
	bad := json.patch(good, [{"op": "replace", "path": "/protection/email/action", "value": "unknown"}])
	d := publish.decision with input as bad
	d.criteria.T4 == "fail"
	not d.allow
}
