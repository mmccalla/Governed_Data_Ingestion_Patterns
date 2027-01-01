# SP5 / CP2: one protection action for each contract field.
# Personal data (a field with a DPV category) is protected by default.
package ingest.protect

import rego.v1

default_action(f) := f.protection if {
	f.protection
	f.protection in data.platform.protection_actions
	f.protection != "keep"
}

default_action(f) := "keep" if {
	f.protection == "keep"
	not f.dpvCategory
}

default_action(f) := "keep" if {
	f.protection == "keep"
	has_legal_basis(f)
}

default_action(f) := "tokenise" if {
	not f.protection
	f.dpvCategory
	not has_legal_basis(f)
}

default_action(f) := "keep" if {
	not f.protection
	f.dpvCategory
	has_legal_basis(f)
}

default_action(f) := "keep" if {
	not f.protection
	not f.dpvCategory
}

decision[f.name] := default_action(f) if {
	some f in input.fields
	f.classification in data.platform.classifications
}

has_legal_basis(f) if f.legalBasis in data.platform.legal_bases
