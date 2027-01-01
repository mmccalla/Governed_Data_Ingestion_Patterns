package ingest.protect_test

import rego.v1

import data.ingest.protect

test_personal_data_is_tokenised_by_default if {
	d := protect.decision with input as {"fields": [{"name": "email", "dpvCategory": "dpv-pd:EmailAddress", "classification": "restricted"}]}
	d.email == "tokenise"
}

test_contract_protection_wins if {
	d := protect.decision with input as {"fields": [{"name": "contact_email", "dpvCategory": "dpv-pd:EmailAddress", "protection": "remove", "classification": "restricted"}]}
	d.contact_email == "remove"
}

test_non_personal_field_is_kept if {
	d := protect.decision with input as {"fields": [{"name": "sku", "classification": "internal"}]}
	d.sku == "keep"
}

test_unknown_protection_falls_back_to_tokenise if {
	d := protect.decision with input as {"fields": [{"name": "x", "dpvCategory": "dpv-pd:Name", "protection": "encrypt_with_rot13", "classification": "restricted"}]}
	not d.x
}

test_personal_data_with_legal_basis_is_kept if {
	d := protect.decision with input as {"fields": [{"name": "full_name", "dpvCategory": "dpv-pd:Name", "legalBasis": "dpv:Contract", "classification": "restricted"}]}
	d.full_name == "keep"
}

test_unknown_classification_is_not_protected if {
	d := protect.decision with input as {"fields": [{"name": "email", "dpvCategory": "dpv-pd:EmailAddress", "classification": "unknown"}]}
	not d.email
}

test_explicit_personal_keep_without_basis_is_denied if {
	d := protect.decision with input as {"fields": [{"name": "email", "dpvCategory": "dpv-pd:EmailAddress", "classification": "restricted", "protection": "keep"}]}
	not d.email
}

test_explicit_keep_permitted_with_basis if {
	d := protect.decision with input as {"fields": [{"name": "email", "dpvCategory": "dpv-pd:EmailAddress", "classification": "restricted", "protection": "keep", "legalBasis": "dpv:Contract"}]}
	d.email == "keep"
}

test_explicit_non_personal_keep_permitted if {
	d := protect.decision with input as {"fields": [{"name": "sku", "classification": "internal", "protection": "keep"}]}
	d.sku == "keep"
}
