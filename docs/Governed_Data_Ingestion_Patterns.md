# Governed Data Ingestion Patterns

Logical pattern catalogue and reusable module library

| Item | Value |
|---|---|
| Document type | Reference architecture |
| Version | 1.6 |
| Date | 8 November 2026 |
| Target platform | Any cloud provider or on-premises platform with object storage and an open table format |
| Language | ASD-STE100 Simplified Technical English |

## Contents

- [1 Executive summary](#1-executive-summary)
- [2 Scope, terms and assumptions](#2-scope-terms-and-assumptions)
- [3 Design principles](#3-design-principles)
- [4 Pattern taxonomy](#4-pattern-taxonomy)
- [5 Trust criteria](#5-trust-criteria)
- [6 Module library](#6-module-library)
- [7 Composition](#7-composition)
- [8 Pattern specifications](#8-pattern-specifications)
- [9 Assembly instructions](#9-assembly-instructions)
- [10 From business need to data product](#10-from-business-need-to-data-product)
- [11 Delivery and operations](#11-delivery-and-operations)
- [12 Anti-patterns](#12-anti-patterns)
- [13 References](#13-references)

## 1 Executive summary

This document gives five logical data ingestion patterns. Each pattern moves data from a source into the platform and stores it as governed, trusted data with evidence.

The five patterns are mutually exclusive and collectively exhaustive (MECE) on one dimension: the source interface that delivers the payload. The interfaces are files at rest, request-response, push messages, database change logs and open table commits.

All five patterns use one module library of 22 modules. Each pattern uses one pattern-specific acquisition adapter. The other modules are shared. Each pattern uses 16 or 17 shared modules in one common sequence, the standard path.

Data enters the trusted zone only when it satisfies eight trust criteria. The criteria come from the CDMC framework and its key controls [80, 81] and the DAMA-DMBOK knowledge areas [62]. Each run writes an evidence record for each criterion.

A reference implementation proves the design. One container image and one set of Kubernetes manifests run all five patterns with Kafka, Debezium, an Iceberg REST catalogue and write-once object storage. The end-to-end test runs on a local cluster in CI. The same artefacts deploy to GKE, EKS or AKS. Chapter 10 gives its files and its real outputs.

The five patterns cover all 13 ingestion approaches that Reis and Housley list [216]. Section 4.3 gives the mapping and the limits of this coverage claim.

| Item | Content |
|---|---|
| Patterns | P1 File and Object Transfer, P2 Request-Response Extraction, P3 Event and Message Intake, P4 Change Data Capture, P5 Open Table Replication |
| Module library | 4 control modules, 5 acquisition adapters, 8 core modules, 3 governance modules, 2 operations modules |
| Common sequence | Trigger, acquire, buffer, land, validate, protect, stage, reconcile, decide, publish, advance position, record evidence |
| Standards | ODCS contracts, ODPS data product descriptors, OpenLineage run events, DCAT 3 catalogue exports, DPV privacy terms, ODRL usage terms and OpenTelemetry (Section 2.6). OpenMetadata is a target architecture item. |
| Assembly | Flat-pack instructions in Section 9: build the base one time, add one kit for each pattern, then add one instance for each source. Each step has a check. |
| Reference implementation | Chapter 10: the real files, policies, gates G0 to G14, container image, Kubernetes deployment and run evidence, from business need to data product, for all five patterns. |
| Trusted state | Eight trust criteria (T1 to T8). A failed criterion stops publication to the trusted zone. |
| Target platform | Any cloud or on-premises platform that gives the capabilities in Section 2.3. Section 6.5 gives example products for AWS, Azure, Google Cloud and open source. |

## 2 Scope, terms and assumptions

### 2.1 Scope

**In scope.** The movement of data from a source system to the trusted zone of the data platform. This includes the controls, evidence and operations that make the data trusted.

### Reference Implementation vs Enterprise Landing-Zone Scope

| Control | Reference implementation | Enterprise landing zone |
|---|---|---|
| PC7, D18, DP6, B6 private endpoints | Required enterprise controls. The design keeps these rules. | VPC, PrivateLink, Private Service Connect and Private Endpoints are landing-zone prerequisites. |
| Reference Terraform | Creates the cluster, buckets, identities and secret manager. | Does not build hub-and-spoke VPCs, NAT gateways or private endpoints. |
| NetworkPolicy | Present in the platform manifests. The kind cluster enforces the default deny policy. Pods that call the Kubernetes API server may send TCP 443 and TCP 6443. | Prove enforcement on GKE Dataplane V2. |
| Lakekeeper authentication | Cloud and local overlays enable Kubernetes ServiceAccount JWT authentication. | Keep NetworkPolicy isolation with authentication. |

**Out of scope.** These items are outside this document:

- Query federation and data virtualisation. These methods read data in place and do not copy it into the platform [62].
- Transformation after the trusted zone, for example business aggregation, modelling and data product serving layers.
- Data movement from the platform to other systems (reverse integration).
- The CDMC control for data consumption purpose. This control applies when a consumer gets access, not at ingestion [81].

### 2.2 Terms

| Term | Definition in this document |
|---|---|
| Payload | The data that the source delivers: a file, a response, a message, a change event or a table change set. |
| Landing zone | A write-once storage area. It keeps each payload unchanged, with a hash and an envelope. Only pipeline identities can read it. |
| Quarantine zone | A storage area for payloads or records that fail a check. Each item has a reason code and an owner. |
| Trusted zone | Open format tables (or objects) that satisfy all trust criteria. Only the Trusted Writer module can change them. |
| Data contract | A versioned, machine-readable agreement between producer and platform. It gives schema, semantics, quality rules, service levels and owner [51]. |
| Data product descriptor | A versioned, machine-readable description of a data product. Each output port refers to a data contract by its ID [52, 129]. |
| Pipeline specification | A declarative file that binds one pattern to one source, one contract, one trigger and one target table. |
| Run | One execution of a pipeline. Each run has a unique run ID. |
| Run record | The structured record of one run. Modules read and write it to share state (Section 6.4). |
| Evidence record | An append-only record that shows the result of each control in a run (Section 6.4). |
| Position | The point in the source that the pipeline reached: a watermark, offset, log sequence number, manifest or snapshot ID. |
| Idempotency key | A value that identifies one unit of source data. The platform uses it to discard duplicates. |

### 2.3 Platform capabilities

The patterns are logical. They apply to any cloud provider, object storage service or on-premises platform that gives the capabilities below. The patterns do not need a specific product.

| ID | Capability | Used by | Basis |
|---|---|---|---|
| PC1 | Object storage with a hierarchical or prefix namespace | SP3, SP6, SP7 | [48] |
| PC2 | Write-once retention (object lock) for the landing zone | SP3 | [13, 98, 172] |
| PC3 | Open table format with atomic commits and snapshots | SP7, AQ5, GV3 | [36] |
| PC4 | Branches in the table format or the catalogue | SP7 (DP9) | [34, 212] |
| PC5 | Workload identity with short-lived credentials | CP4 | [155, 218] |
| PC6 | Secrets vault with rotation | CP4 | [143] |
| PC7 | Private network endpoints to storage and sources | All adapters, SP3, SP7 | [218] |
| PC8 | Durable message buffer with ordered partitions | SP1 | [32] |
| PC9 | Policy engine with unit tests | CP2 | [193] |
| PC10 | Open standards for contracts, products, lineage, catalogue and telemetry (Section 2.6) | CP1, GV1, GV2, OP1 | [51, 52, 197, 203] |

This document uses Apache Iceberg as the example table format, because its specification defines snapshots, atomic commits and branches [34, 36]. Other open table formats can satisfy PC3. If the format has no branches, a catalogue with branches can satisfy PC4 [212].

If a platform does not give a capability, record the gap and a compensating control before you use the pattern. For example, without PC4, write to a staging table and replace the target table in one atomic operation.

### 2.4 Basis of statements

Each statement in this document has one of the types below. The type shows the basis of the statement.

| Statement type | Basis | How the document shows it |
|---|---|---|
| Fact | A published source | Inline reference [n] to Section 13 |
| Design principle | A published practice | DP1 to DP12 in Section 3, each with references |
| Design rule | A published source, a design principle or a capability | Module rules, flows and failure responses, with a reference [n] or a link (DPn) |
| Design decision | A reason and the nearest source | D1 to D22 in Section 2.5. The text gives the ID where the decision applies. |
| Definition | This document | Section 2.2 and the module catalogue in Section 6.2 |
| Not known | No source found | Stated as not known, for example in Section 4.3 |

### 2.5 Design decisions

A design decision is a rule that this document sets where no published source states the rule in full. Each decision has an ID (D1 to D22), a reason and the nearest source. The text shows the ID where the decision applies.

| ID | Decision | Reason | Nearest source |
|---|---|---|---|
| D1 | Modules share state only through zones and the run record. Modules do not call each other directly. | Shared storage removes direct dependencies. The shared schema is a known coupling cost, so the run record has a versioned schema. | [138] |
| D2 | Modules read configuration from the contract and the pipeline specification. | This extends the rule that configuration is separate from code. | [161, 230] |
| D3 | Each zone has one writer module. | This applies the single-writer principle for shared resources to storage zones. | [219] |
| D4 | Each landing object has write-once retention, a SHA-256 hash and an envelope. | Each part has a source. The combination is a decision. | [13, 136, 143] |
| D5 | Reconciliation uses control totals: counts, sums and hashes. | Row-by-row comparison costs more for large volumes. Totals detect loss and duplication. | [5] |
| D6 | The query window ends at the current time minus a commit delay. | Rows can commit after the time of their timestamp. No source gives a delay value. | [1, 147] |
| D7 | After a checksum failure, discard the copy and copy again. | Sources describe detection, not the next step. | [6, 7] |
| D8 | After status 401, get a new token one time. If it fails again, stop the run. | The RFCs permit a retry. The limit prevents a refresh loop. | [124, 144] |
| D9 | Full reload applies only to small reference data. | A full reload of large data costs too much. | [87] |
| D10 | Send the acknowledgement only after a durable buffer write. | Fast acknowledgement and durable write each have a source. The combination is a decision. | [43, 90] |
| D11 | Accept two valid secrets during rotation. | Gradual rotation prevents a failure during the change. | [206] |
| D12 | Stop the table stream on a DDL change outside the contract. | The registry rejects incompatible schemas. Stopping prevents wrong data in the trusted zone. | [59] |
| D13 | After provider snapshot expiry, make a full compare. | The change data for an expired version cannot be read. | [42, 67] |
| D14 | When an event goes to the dead letter area, hold later events for the same key. | A dead letter queue breaks order. Later events for that key would give a wrong state. | [20, 165] |
| D15 | Process files in time order when later files replace earlier files. | Last-writer-wins needs ordered input. Common file ingesters do not guarantee order. | [64] |
| D16 | Landing data has a short retention period. | Landing data is not protected by SP5. Storage limitation applies. | [81, 82] |
| D17 | Each run has cost allocation tags. | Tags permit cost allocation and catalogue cost metrics. | [81, 185] |
| D18 | Private endpoints are the boundary mechanism. They do not replace authentication. | Boundary protection needs managed interfaces. Zero trust gives no trust to network location. | [143, 218] |
| D19 | The run ID is the trace ID. Data issues go to the data owner. | One ID links all telemetry for a run. The contract states who is told about an issue. | [51, 145] |
| D20 | Contracts use semantic versions. Retire a major version when all known consumers have moved, or at the published end-of-life date, whichever is first. | SemVer marks breaking changes. Parallel change needs migration. A date prevents an unlimited wait. | [121, 211, 220] |
| D21 | Package SP4, SP5, SP7 and SP8 as libraries in one processing job. | Fewer deployment units. Each module keeps its own code, interface and tests. | [207] |
| D22 | Use one fixed name convention for paths, tables, topics, identities and secrets. | Lifecycle rules, policies and alerts select items by name or prefix. | [10, 107] |

Some policies in this document are more strict than the law. The DPIA screening for all personal data comes from CDMC, but the GDPR requires a full DPIA only for processing that is likely to be high risk [81, 82]. The approved region rule is a policy, because the GDPR controls transfers, not storage region [82]. The template in Section 8 combines the pattern forms of Alexander, Gamma et al. and Hohpe and Woolf [2, 89, 135].

### 2.6 Standards profile

Each artefact and interface in this document uses an open standard. The selection uses the Data Landscape, which lists open data standards by area and governing body [131]. The table gives the standard for each artefact and the module that writes or reads it.

| Artefact or interface | Standard | Body | Modules | Basis |
|---|---|---|---|---|
| Data contract for each input and output | Open Data Contract Standard (ODCS) 3.1 | Bitol, Linux Foundation | CP1, SP4, SP7 | [51, 131] |
| Data product descriptor for each trusted dataset | Open Data Product Standard (ODPS) 1.1 | Bitol, Linux Foundation | GV2, CP2 | [52, 129] |
| Schema inside the contract | JSON Schema, Avro, Protobuf or SQL DDL, as the source needs | IETF, ASF, Google, ISO/IEC | CP1, SP4 | [131] |
| Interface of an API or event source | OpenAPI, AsyncAPI or GraphQL | Linux Foundation | AQ2, AQ3 | [131, 195] |
| Event envelope | CloudEvents 1.0 | CNCF | AQ3, SP1 | [58] |
| Trusted data files and tables | Apache Parquet files in Apache Iceberg tables | ASF | SP7 | [36, 131] |
| Table catalogue interface | Iceberg REST catalogue or Unity Catalog | ASF, Linux Foundation | SP7, AQ5 | [131] |
| Run evidence and lineage | OpenLineage run events with facets | Linux Foundation | GV1, SP4 | [196, 197] |
| Provenance model | W3C PROV-O is the enterprise target. The reference code writes OpenLineage events and hash-chained JSON evidence. | W3C | GV1 | [154] |
| Catalogue entities | The reference code writes JSON catalogue entries and DCAT 3 exports. OpenMetadata is the enterprise target. | OpenMetadata, W3C | GV2 | [199, 232] |
| Quality rules | ODCS quality section. Run them with SodaCL, Great Expectations or dbt tests. | Bitol, vendors | SP4, SP8 | [51, 69, 122, 131] |
| Quality characteristics | ISO/IEC 25012 | ISO/IEC | OP1, SP4, SP8 | [127, 142] |
| Personal data categories and purposes | W3C Data Privacy Vocabulary (DPV) | W3C community group | SP5, CP2 | [229] |
| Usage terms of a data product | ODRL 2.2 | W3C | GV2, CP2 | [140] |
| Policy decisions | Open Policy Agent (Rego) | CNCF | CP2 | [131, 193] |
| Telemetry | OpenTelemetry with W3C Trace Context | CNCF, W3C | OP1 | [145, 203] |
| Software bill of materials and provenance | SPDX or CycloneDX, SLSA, Sigstore, in-toto | LF, OWASP, OpenSSF, CNCF | CI (Section 11.2) | [125, 194] |
| Workload identity and API access | OAuth 2.0 and OpenID Connect | IETF, OpenID Foundation | CP4 | [125, 155] |

The Open Observability Results Standard (OORS) from Bitol will define a common format for quality check results. It is a draft and is not released [130]. Thus this document records check results in OpenLineage facets until OORS is released.

Each standard has one job in the flow. The contract (ODCS) states what the source must deliver. The descriptor (ODPS) states what the trusted data product offers and refers to the contract of each output port. The lineage events (OpenLineage) record what each run did, with the quality results as facets. The reference catalogue writes JSON entries and DCAT 3 exports. OpenMetadata remains an enterprise target.

### 2.7 Regulation and frameworks

The table lists the regulation and frameworks that this document uses. The selection uses the Data Landscape for Regulation [125]. Confirm which items apply to each organisation. This document is not legal advice.

| Item | Scope | Use in this document |
|---|---|---|
| GDPR and UK GDPR | Processing of personal data | T3, T4, T7, erasure (Section 11.4) and DPIA screening [82] |
| DORA, Regulation (EU) 2022/2554 | EU financial entities, from 17 January 2025: ICT risk, incident reporting, resilience testing and ICT third-party risk | Evidence store, telemetry and incident routes. Add the platform products (Section 6.6) to the register of ICT third-party contracts [126] |
| NIS2, Directive (EU) 2022/2555 | Essential and important entities, through national law | Security controls and incident routes. ISO/IEC 27001 is a usual way to show compliance [128] |
| BCBS 239 | Banking supervision principles for risk data | Reconciliation (SP8), lineage (GV1) [125] |
| DAMA-DMBOK2, DCAM and CDMC | Data management frameworks | Design principles and trust criteria [62, 81, 125] |
| ISO/IEC 25012 | Data quality model | Quality characteristics of the service level indicators (Section 11.3) [142] |
| ISO/IEC 27001, ISO/IEC 27002 and NIST SP 800-53 | Security management and control catalogues | Identity, access, encryption and audit controls [125, 143] |
| ISO/IEC 27701 | Privacy information management | Extension of security controls to personal data [125] |

In this document, "DORA" without a qualifier means the EU regulation. The delivery metrics in Section 11.2 are the DevOps Research and Assessment (DORA) metrics.

## 3 Design principles

Each principle below is a design rule for all patterns and modules. The reference column gives the source of the practice.

| ID | Principle | Rule | Basis |
|---|---|---|---|
| DP1 | Contract first | Do not ingest data without a registered contract version. All validation rules come from the contract. | [51, 62] |
| DP2 | Immutable landing | Keep each payload unchanged in the landing zone before any change. This permits replay and audit. | [48, 147] |
| DP3 | At-least-once delivery with idempotent writes | Accept duplicates from the source. Remove them at the trusted write with an idempotency key. | [135, 147] |
| DP4 | Position after commit | Advance the source position only after the trusted commit is complete. Thus a failure causes a safe re-run, not data loss. | [32, 147] |
| DP5 | Separate acquisition from processing | Acquire and store the payload first. Then process it. A slow step does not stop the source. | [90, 135] |
| DP6 | Zero trust and least privilege | Authenticate each request. Give each workload only the permissions it needs. Use private network paths. | [143, 218] |
| DP7 | Policy decision separate from enforcement | Modules enforce decisions. Only the policy engine makes decisions. This keeps policy logic in one place. | [193, 218] |
| DP8 | Evidence by default | Each control writes a result to the evidence record. Lineage and provenance use open models. | [81, 154, 197] |
| DP9 | Write, audit, publish | Write to an audit branch. Examine the branch. Publish to the main branch only when all checks pass. | [34] |
| DP10 | All configuration as code | Keep contracts, policies, pipeline specifications and infrastructure in version control. Test them in CI before deployment. | [68, 88, 224] |
| DP11 | Measure against objectives | Define service level indicators and objectives for each pipeline. Use error budgets to control change. | [50, 203] |
| DP12 | Minimise and limit storage | Ingest only the fields that the contract needs. Keep data only for the retention period that policy sets. | [81, 82] |

## 4 Pattern taxonomy

### 4.1 Classification rule

The catalogue uses one classification dimension: the source interface that delivers the payload. One pipeline uses one delivery interface. Thus each pipeline maps to one pattern only.

A trigger is not a delivery interface. For example, a webhook that only tells the platform to fetch a record is a trigger. The fetch is the delivery interface, so the pipeline is P2.

| Pattern | Delivery interface | Initiator | Unit of change | Typical position |
|---|---|---|---|---|
| P1 File and Object Transfer | Files or objects at rest in a file system, file transfer service or object store | Platform | File or object | Manifest of keys, versions and hashes |
| P2 Request-Response Extraction | A query interface: REST, GraphQL, OData, SOAP, SQL over JDBC or ODBC, SPARQL | Platform | Records in a time or key window | Watermark |
| P3 Event and Message Intake | Messages that the source pushes: webhooks, message queues, event streams | Source | Message or event | Broker offset or event ID set |
| P4 Change Data Capture | The transaction log or change stream of a database | Platform reads log | Row or document change | Log sequence number or resume token |
| P5 Open Table Replication | Committed snapshots of an open table format or an open sharing protocol | Platform | Table snapshot change set | Snapshot ID or table version |

### 4.2 Selection procedure

Use this procedure to select the pattern for a new pipeline. Use the first step that applies.

1. If the payload is a committed snapshot of an open table format, use P5.
2. If the payload comes from a database transaction log or change stream, use P4.
3. If the source pushes the payload to the platform, use P3.
4. If the platform requests the payload from a query interface, use P2.
5. If the payload is a file or object at rest, use P1.
6. If no step applies, record the case. Then examine the case against the classification rule before you design a new pattern.

The order of the steps puts the most specific interface first. A source can offer more than one interface. Select the interface that satisfies the contract with the lowest source load. For example, P4 captures deletes from the log, but P2 cannot see a hard delete without a key comparison [147, 150].

### 4.3 Coverage

Reis and Housley list 13 practical approaches to ingest data [216]. The table maps each approach to one pattern. All 13 approaches map to a pattern.

| Approach in [216] | Pattern | Note |
|---|---|---|
| Direct database connection (JDBC or ODBC) | P2 | Query-based extraction with a watermark |
| Change data capture | P4 | Log-based capture |
| APIs | P2 | Request-response |
| Message queues and event streams | P3 | Source or broker delivers messages |
| Managed data connectors | P1, P2, P3 or P4 | A connector is an implementation of an adapter. Classify by its delivery interface. |
| Object storage | P1 | Objects at rest |
| Electronic data interchange (EDI) | P1 or P3 | P1 for EDI files, P3 for EDI messages |
| File exports from databases | P1 | Export files at rest |
| Shell, SSH, SCP and SFTP | P1 | File transfer |
| Webhooks | P3 | Source pushes messages |
| Web interfaces and web scraping | P1 or P2 | P1 for manual upload, P2 for scraping |
| Transfer appliances | P1 | Physical transfer of files |
| Data sharing | P5 | Open sharing protocols only. Proprietary sharing that does not copy data is federation (out of scope). |

**Basis and limits of this claim.**

- Known: all 13 approaches in the reference taxonomy map to one of the five patterns.
- Known: proprietary in-place data sharing does not map, because it is federation and is out of scope.
- Not known: the frequency of each approach in a given organisation. No published frequency data was used. Thus the coverage claim is by category, not by volume of use cases.
- Recommended action: count the pipelines in the current portfolio by delivery interface. Use the count to confirm the 80 percent target for that organisation.

## 5 Trust criteria

Data is trusted only when it satisfies all criteria in this section. The Policy Engine (CP2) evaluates the criteria before publication. The Evidence Recorder (GV1) keeps the result of each criterion for each run.

The CDMC column uses control names, not numbers, because published sources use different number orders [81].

| ID | Criterion | Test | CDMC key control | Evidence item |
|---|---|---|---|---|
| T1 | Contract conformance | Each trusted record passed all structural and quality rules of the stated contract version. | Data quality measurement | ODCS contract version and OpenLineage dataQualityAssertions facet [196] |
| T2 | Ownership and source | `publish.rego` checks non-empty `pipeline.owner`, `contract.owner`, `product.id`, and `output_port_contract_id == contract.id`. It does not query an external catalogue. | Ownership / Authoritative data sources and provisioning points | ODPS descriptor owner and catalogue entry ID [52] |
| T3 | Classification | Each field has a classification tag that a classifier set at ingestion. | Classification | Tags with classifier version |
| T4 | Protection and access | Protection and entitlements obey the policy decision. A personal data tag starts a DPIA screening workflow [81]. The GDPR requires a full assessment only for likely high-risk processing [82]. | Entitlements and access / Security controls / Data privacy impact assessments | Policy decision ID and protection actions |
| T5 | Completeness | Control totals agree between source, landing and the audit branch. | Data quality measurement | Reconciliation result |
| T6 | Lineage and provenance | `publish.rego` evaluates at step 9. It checks `START.json` existence and `landing_uris > 0`. `COMPLETE.json` emits at step 12 after publication. | Data lineage | OpenLineage COMPLETE run event with input and output datasets [197] |
| T7 | Retention and location | The dataset has a retention class and an approved storage region (D16, Section 2.5) [81, 143]. | Data retention, archiving and purging / Data sovereignty and cross-border movement | Retention class and region in catalogue |
| T8 | Catalogue and cost | `publish.rego` evaluates at step 9. It checks the `CC-nnnn` regex and `product.id`. `catalogue.register` writes the catalogue entry at step 12. | Cataloguing / Cost metrics | Catalogue entry version and cost tags [199, 232] |

The operations modules measure the pass rate of each criterion. This gives the measurement that the CDMC data control compliance control requires [81]. Personal data processing must also obey the data protection by design and impact assessment duties of the GDPR [82].

## 6 Module library

### 6.1 Structure

The library divides the modules into five planes. Each module hides one design decision from the other modules [207]. This follows the cohesion and coupling guidance for integration components [135] and the separation of policy decision from enforcement [218].

| Plane | Modules | Responsibility of the plane |
|---|---|---|
| Control | CP1 to CP4 | Contracts, policy decisions, run control, identity and secrets |
| Acquisition | AQ1 to AQ5 | Source protocol only. One adapter for each pattern. |
| Core | SP1 to SP8 | Shared steps that change a payload into trusted data |
| Governance | GV1 to GV3 | Evidence, catalogue and lifecycle |
| Operations | OP1 to OP2 | Telemetry, alerts and incident routes |

### 6.2 Module catalogue

| ID | Module | Single responsibility | Inputs and outputs | Evidence it writes |
|---|---|---|---|---|
| CP1 | Contract Registry | Keep versioned ODCS data contracts with their schemas (JSON Schema, Avro, Protobuf or SQL DDL). Examine each new version for compatibility with the previous version [51, 59]. | In: contract file from version control. Out: contract ID, version, schema, rules. | Contract version and hash |
| CP2 | Policy Engine | Make allow or deny decisions for classification rules, region, retention, access and publication. Read usage terms in ODRL from the data product descriptor [140, 193, 218]. | In: facts from the run record. Out: decision and reasons. | Decision ID, policy version, inputs, result |
| CP3 | Orchestrator | Start runs by schedule, event or manual signal. Control run state, retries and time limits [46]. | In: pipeline specification. Out: run ID and run state. | Run start, end and status |
| CP4 | Identity and Secrets Broker | Give each workload an identity with short-lived credentials [206]. Get source secrets from the vault [155, 218]. | In: workload identity. Out: token or secret reference. | Access audit events from the identity platform |
| AQ1 | File Transfer Adapter | List, select and copy complete files or objects. Calculate a SHA-256 hash during the copy [189]. | In: source location, manifest. Out: payload, hash, metadata. | Object key, version, size, hash |
| AQ2 | Request Adapter | Send authenticated requests in a window. Follow pagination. Obey rate limits [54, 85, 191]. | In: endpoint, watermark. Out: response pages. | Request metadata without secrets |
| AQ3 | Event Receiver | Accept pushed messages. Authenticate each message. Write it to the buffer, then send the acknowledgement [90, 149]. | In: HTTP request or broker message. Out: buffered message. | Message ID, authentication result |
| AQ4 | Log Capture Adapter | Read the database log or change stream. Make the initial snapshot without table locks [31, 72]. | In: log position. Out: change events with position. | Log position, snapshot boundaries |
| AQ5 | Table Snapshot Reader | Read the change set between two committed snapshots of a source table [36, 75]. | In: last snapshot ID. Out: change set and snapshot summary. | Source snapshot IDs |
| SP1 | Durable Buffer | Keep messages durably and in order for each key until the landing write is complete [32, 135]. | In: messages. Out: batches with offsets. | Offsets of each batch |
| SP2 | Position Store | Keep positions, manifests and processed idempotency keys. Change a position only after publication [37, 56]. | In: new position. Out: last committed position. | Old and new position |
| SP3 | Landing Writer | Write each payload unchanged to the landing zone as a write-once object with an envelope (D4) [13, 136, 167]. | In: payload. Out: landing URI and hash. | Landing URI, hash, byte count |
| SP4 | Validation Gate | Apply the structural and quality rules of the ODCS contract. Divide records into pass and fail sets. Write the results as OpenLineage dataQualityAssertions facets [62, 148, 196]. | In: landed payload, contract. Out: pass set, fail set with reason codes. | Rule results and counts (T1) |
| SP5 | Sensitive Data Protector | Classify fields with DPV personal data categories [229]. Apply the protection that the policy decision gives, for example tokenisation, masking or field removal. | In: pass set, classifier rules. Out: tagged and protected records. | Tags and actions (T3, T4) |
| SP6 | Quarantine Handler | Keep failed items with reason codes. Tell the owner. Replay items after correction [135]. | In: fail set. Out: quarantine items, notices. | Quarantine count and reasons |
| SP7 | Trusted Writer | Conform types and names. Remove duplicates. Apply inserts, updates and deletes in one atomic commit to an audit branch. Publish the branch [34, 36]. | In: protected records, merge keys. Out: snapshot ID on main branch. | Audit and main snapshot IDs |
| SP8 | Reconciliation Check | Compare control totals between source, landing and the audit branch: counts, sums and hashes (D5) [5]. | In: control totals. Out: pass or fail. | Reconciliation result (T5) |
| GV1 | Evidence Recorder | Send one OpenLineage START event and one COMPLETE or FAIL event for each run. Keep the events and the evidence record in append-only storage. W3C PROV-O mapping is an enterprise target [154, 197]. | In: evidence items. Out: evidence record ID. | Not applicable. This module keeps the evidence. |
| GV2 | Catalogue Registrar | Publish the ODPS descriptor of the trusted data product. Each output port refers to its ODCS contract. Write a JSON catalogue entry with owner, classification, region and cost tags. Export it as DCAT. OpenMetadata ingest is an enterprise target [52, 81, 199, 232]. | In: run record. Out: catalogue version. | Catalogue version (T2, T7, T8) |
| GV3 | Lifecycle Manager | Apply retention, archive, purge and erasure. Run table maintenance: compaction and snapshot expiry [42, 82]. | In: retention policy, erasure requests. Out: purge actions. | Purge and maintenance records |
| OP1 | Telemetry Emitter | Send metrics, logs and traces with the run ID as the trace ID (D19). Calculate service level indicators [145, 202, 203, 223]. | In: module events. Out: telemetry. | Service level indicator values |
| OP2 | Alert Router | Alert on error budget burn rate [228]. Send quarantine notices to data owners (D19). | In: indicators, rules. Out: alerts and incidents. | Alert and incident IDs |

### 6.3 Coupling rules

These rules keep coupling low. Each rule applies to all modules.

1. Exchange data only through zones and the run record. Do not make direct calls between acquisition and governance modules (D1) [138].
2. Keep source protocol logic only in the acquisition adapter. Other modules do not know the source type [133].
3. Read configuration only from the contract and the pipeline specification. Do not hard-code source details (D2) [230].
4. Get all policy decisions from CP2. Do not put policy logic in other modules [192, 218].
5. Write the landing zone only through SP3. Write the trusted zone only through SP7 (D3) [219].
6. Make each module idempotent. A second execution with the same run ID and the same input must give the same result [49].
7. Send evidence only through the GV1 interface. Send telemetry only through the OP1 interface [197, 203].
8. Version each module interface. Keep the previous version until all pipelines use the new version [211, 220].

### 6.4 Shared records

The run record and the evidence record are the only shared state between modules. Their fields are below.

| Run record field | Content |
|---|---|
| run_id, pipeline_id, pattern_id | Unique identifiers of the run, pipeline and pattern |
| source_id, contract_id, contract_version | The source system and the contract version that applies |
| trigger_type, start_time, end_time, status | How the run started, its duration and its result |
| position_start, position_end | The source position before and after the run |
| landing_uris, payload_hashes | Landing objects and their SHA-256 hashes |
| count_received, count_passed, count_quarantined, count_written | Record counts at each step |
| policy_decision_ids | The decisions that CP2 made in the run |
| audit_snapshot_id, main_snapshot_id | The audit branch snapshot and the published snapshot |

| Evidence record field | Content |
|---|---|
| evidence_id, run_id | Unique identifier and the run it belongs to |
| criterion_results | Pass or fail for T1 to T8, with the evidence item for each |
| lineage_event | OpenLineage run event: run ID (UUID), job, inputs and outputs with schema, dataSource, ownership and dataQualityAssertions facets. A custom run facet holds T1 to T8 [196, 197] |
| actor, timestamp, record_hash | The workload identity, the time and a hash of the record for tamper detection |

### 6.5 Example implementation for each capability

This table gives one example product for each capability and for the two adapters that have managed products. The mapping is not binding. The module design does not change when the product changes.

| Capability | AWS | Azure | Google Cloud | Open source and local |
|---|---|---|---|---|
| PC1 Object storage | Amazon S3 [26] | Azure Data Lake Storage [186] | Cloud Storage [101] | MinIO [187] |
| PC2 Write-once retention | S3 Object Lock [13] | Immutable blob storage [172] | Bucket Lock [98] | MinIO object locking [187] |
| PC3 Table catalogue | Apache Iceberg with AWS Glue Data Catalog [19] | Unity Catalog [183] | BigLake metastore [105] | Project Nessie [212] |
| PC5 Workload identity | IAM roles [12] | Managed identities [179] | Workload Identity Federation [118] | Keycloak [146] |
| PC6 Secrets vault | AWS Secrets Manager [29] | Azure Key Vault [156] | Secret Manager [112] | HashiCorp Vault [132] |
| PC7 Private endpoints | AWS PrivateLink [28] | Azure Private Link [182] | Private Service Connect [109] | Network boundary protection [143] |
| PC8 Durable buffer | Amazon MSK [21] | Azure Event Hubs [181] | Pub/Sub [117] | Apache Kafka [32] |
| AQ1 File transfer | AWS DataSync [3] | Azure Data Factory [184] | Storage Transfer Service [114] | Apache NiFi [33] |
| AQ4 Log capture | AWS Database Migration Service [8] | Debezium with Azure Event Hubs [169] | Datastream [103] | Debezium [70] |

This document uses Open Policy Agent for PC9 [193] and the standards in Section 2.6 for PC10 on all platforms. AQ2, AQ3 and AQ5 are custom adapters on the compute service of the platform. Thus the table gives no product for them.

### 6.6 Example implementation for each module

This table gives one example product for each module on each platform. Any product that does the responsibility in Section 6.2 can replace the example. The module design does not change when the product changes.

| Module | AWS | Azure | Google Cloud | Open source and local |
|---|---|---|---|---|
| CP1 Contract Registry | Contracts in Git with Data Contract CLI [63]. Event schemas in AWS Glue Schema Registry [11]. | Contracts in Git with Data Contract CLI [63]. Event schemas in Azure Schema Registry [160]. | Contracts in Git with Data Contract CLI [63]. Event schemas in Pub/Sub schemas [111]. | Contracts in Git with Data Contract CLI [63] |
| CP2 Policy Engine | Open Policy Agent [192] | Open Policy Agent [192] | Open Policy Agent [192] | Open Policy Agent [192] |
| CP3 Orchestrator | Amazon MWAA [25] | Azure Data Factory triggers [174] | Cloud Composer [99] | Apache Airflow [46] |
| CP4 Identity and Secrets Broker | IAM roles [12] and AWS Secrets Manager [29] | Managed identities [179] and Azure Key Vault [156] | Workload Identity Federation [118] and Secret Manager [112] | Keycloak [146] and HashiCorp Vault [132] |
| AQ1 File Transfer Adapter | AWS DataSync [3] | Azure Data Factory copy activity [163] | Storage Transfer Service [114] | Apache NiFi [33] |
| AQ2 Request Adapter | AWS Lambda [27] | Azure Functions [159] | Cloud Run functions [100] | Apache NiFi [33] |
| AQ3 Event Receiver | Amazon API Gateway [22] | Azure API Management [180] | API Gateway [96] | Apache NiFi [33] |
| AQ4 Log Capture Adapter | AWS Database Migration Service [8] | Debezium with Azure Event Hubs [169] | Datastream [103] | Debezium [70] |
| AQ5 Table Snapshot Reader | Apache Iceberg on AWS [19] | Azure Databricks change data feed [67] | Dataproc [116] | Apache Spark with Iceberg procedures [45] |
| SP1 Durable Buffer | Amazon MSK [21] | Azure Event Hubs [181] | Pub/Sub [117] | Apache Kafka [32] |
| SP2 Position Store | Amazon DynamoDB conditional writes [15] | Azure Cosmos DB optimistic concurrency [176] | Firestore transactions [115] | PostgreSQL transactions for positions and key holds [210] |
| SP3 Landing Writer | Amazon S3 with Object Lock [13, 26] | Azure Data Lake Storage with immutable storage [172, 186] | Cloud Storage with Bucket Lock [98, 101] | MinIO with object locking [187] |
| SP4 Validation Gate | AWS Glue Data Quality [9] | Pipeline expectations in Azure Databricks [171] | Dataplex auto data quality [97] | Great Expectations [122] |
| SP5 Sensitive Data Protector | Amazon Macie [24] | Microsoft Purview classification [157] | Sensitive Data Protection [113] | Microsoft Presidio [175] |
| SP6 Quarantine Handler | Quarantine prefix in S3 and an Amazon SQS dead-letter queue [20] | Quarantine path in Azure Data Lake Storage and Service Bus dead-letter queue [173] | Quarantine path in Cloud Storage and Pub/Sub dead-letter topic [104] | Quarantine path in MinIO and Kafka Connect dead letter queue [188] |
| SP7 Trusted Writer | Apache Spark with Iceberg on AWS [19] | Azure Databricks MERGE INTO [66] | Dataproc with Apache Iceberg [105, 116] | Apache Spark with Iceberg procedures [45] |
| SP8 Reconciliation Check | AWS Glue Data Quality RowCountMatch rule [9] | Pipeline expectations in Azure Databricks [171] | Dataplex auto data quality [97] | Great Expectations [122] |
| GV1 Evidence Recorder | S3 Object Lock bucket [13] and Amazon DataZone lineage events [16] | Immutable blob storage [172] and Microsoft Purview lineage [170] | Bucket Lock [98] and Dataplex OpenLineage integration [106] | MinIO object locking [187] and the OpenMetadata OpenLineage endpoint [200] |
| GV2 Catalogue Registrar | Amazon DataZone [23] | Microsoft Purview Unified Catalog [177] | Dataplex Universal Catalog [102] | OpenMetadata [198] |
| GV3 Lifecycle Manager | S3 Lifecycle expiration [10] and Iceberg procedures [45] | Blob lifecycle management [158] and Iceberg procedures [45] | Object Lifecycle Management [107] and Iceberg procedures [45] | Iceberg procedures [45] |
| OP1 Telemetry Emitter | AWS Distro for OpenTelemetry [4] | Azure Monitor OpenTelemetry [164] | Google-Built OpenTelemetry Collector [108] | OpenTelemetry Collector [201] |
| OP2 Alert Router | Amazon CloudWatch alarms [18] | Azure Monitor alerts [178] | Cloud Monitoring alerting [95] | Prometheus Alertmanager [213] |

Each product must accept or produce the standard formats in Section 2.6. OpenMetadata receives OpenLineage events at its lineage API [200]. Dataplex has an OpenLineage integration and Amazon DataZone accepts lineage events [16, 106]. If a product does not accept a standard format, GV1 or GV2 converts the format. Amazon Macie and Microsoft Purview classify data. They do not change the data [24, 157]. Thus on these platforms, SP5 applies masking or tokenisation in the processing job. Sensitive Data Protection and Presidio can classify and de-identify [113, 175].

### 6.7 Deployment units

A deployment unit is the item that the platform team builds, versions and deploys. Four core modules run as libraries in one processing job (D21). Thus each pipeline has two moving parts: the adapter and the processing job.

| Module | Deployment unit | Runs | Main settings |
|---|---|---|---|
| CP1 Contract Registry | Git repository and CI job | On each change | Contract path, compatibility mode |
| CP2 Policy Engine | Service with a versioned policy bundle | On each decision | Bundle version, decision log path |
| CP3 Orchestrator | Managed service | All the time | Schedules, retries, time limits |
| CP4 Identity and Secrets Broker | Platform service | All the time | One identity for each module type, secret names |
| AQ1, AQ2, AQ5 | Job or function | On each run | Adapter settings in the pipeline specification |
| AQ3 | Endpoint or consumer service | All the time | Endpoint path, signature method, topic |
| AQ4 | Connector service | All the time | Tables, snapshot mode, topic names |
| SP1 Durable Buffer | Managed service | All the time | Partitions, retention |
| SP2 Position Store | Table in a database with conditional writes | On each run | Key: pipeline_id. Value: position and version. |
| SP3 Landing Writer | Library in the adapter | On each payload | Landing path, retention class |
| SP4, SP5, SP7, SP8 | Libraries in one processing job (D21) | On each run | Contract version, merge keys, branch name, totals |
| SP6 Quarantine Handler | Storage path and dead-letter queue | On each failure | Owner, retention, retry limit |
| GV1 Evidence Recorder | Write-once storage and lineage endpoint | On each run | Evidence path, lineage namespace |
| GV2 Catalogue Registrar | Catalogue service | On each publication | Catalogue domain, owner field |
| GV3 Lifecycle Manager | Scheduled job | One time each day | Retention classes, snapshot expiry age |
| OP1 Telemetry Emitter | Collector | All the time | Exporters, run ID attribute |
| OP2 Alert Router | Alert service | All the time | Service level objective rules, routes |

## 7 Composition

### 7.1 The standard path

All patterns use the same sequence of steps. Only step 2 changes between patterns. Step 3 applies only to some patterns. This sequence is the standard path.

1. **Trigger.** CP3 starts a run and creates the run record [46].
2. **Acquire.** The adapter reads the payload from the source. It uses credentials from CP4 and the position from SP2 [37, 206].
3. **Buffer.** SP1 keeps the messages durably [43]. Use this step for P3 and P4. P1 and P2 can use it as an option.
4. **Land.** SP3 writes the payload unchanged to the landing zone with its hash [143, 167].
5. **Validate.** SP4 applies the contract rules from CP1. SP6 receives the fail set with reason codes [134, 188].
6. **Protect.** SP5 classifies the pass set and applies the protection that CP2 decides [81, 192].
7. **Stage.** SP7 writes the protected records to an audit branch of the target table [34, 226].
8. **Reconcile.** SP8 compares control totals (D5) [5].
9. **Decide.** CP2 evaluates trust criteria T1 to T8 from the run record [192].
10. **Publish.** If CP2 allows it, SP7 moves the main branch to the audit branch snapshot in one atomic operation [34].
11. **Advance.** SP2 records the new position. A position that moves only after the sink commit gives at-least-once delivery [37, 56, 168].
12. **Record.** GV1 closes the evidence record. GV2 updates the catalogue entry [81, 197].

OP1 sends telemetry at each step. If a step fails, the run stops and the position does not change. Thus the next run reads the same source data again. SP7 then removes the duplicates by idempotency key (DP3, DP4).

### 7.2 Composition matrix

R means required. O means optional. A dash means not used.

| Module | P1 | P2 | P3 | P4 | P5 |
|---|---|---|---|---|---|
| CP1 Contract Registry | R | R | R | R | R |
| CP2 Policy Engine | R | R | R | R | R |
| CP3 Orchestrator | R | R | R | R | R |
| CP4 Identity and Secrets Broker | R | R | R | R | R |
| AQ1 File Transfer Adapter | R | - | - | - | - |
| AQ2 Request Adapter | - | R | - | - | - |
| AQ3 Event Receiver | - | - | R | - | - |
| AQ4 Log Capture Adapter | - | - | - | R | - |
| AQ5 Table Snapshot Reader | - | - | - | - | R |
| SP1 Durable Buffer | O | O | R | R | - |
| SP2 Position Store | R | R | R | R | R |
| SP3 Landing Writer | R | R | R | R | R |
| SP4 Validation Gate | R | R | R | R | R |
| SP5 Sensitive Data Protector | R | R | R | R | R |
| SP6 Quarantine Handler | R | R | R | R | R |
| SP7 Trusted Writer | R | R | R | R | R |
| SP8 Reconciliation Check | R | R | R | R | R |
| GV1 Evidence Recorder | R | R | R | R | R |
| GV2 Catalogue Registrar | R | R | R | R | R |
| GV3 Lifecycle Manager | R | R | R | R | R |
| OP1 Telemetry Emitter | R | R | R | R | R |
| OP2 Alert Router | R | R | R | R | R |

The matrix shows these facts about the design:

- 17 of the 22 modules are shared by all five patterns.
- Each pattern has one pattern-specific module: its adapter.
- Required modules for each pattern: P1 16 shared and 1 adapter, P2 16 and 1, P3 17 and 1, P4 17 and 1, P5 16 and 1.
- Thus a new pipeline of a known pattern needs a contract and a pipeline specification only. It does not need new modules [161].

### 7.3 Pipeline specification

A pipeline specification is configuration, not code. Section 9.6 gives the full field list and an example. It contains these items:

- pattern_id and adapter settings (for example endpoint, path, topic, table)
- contract_id and the accepted contract major version
- trigger (schedule, event or signal) and time limit
- target table, partition specification and merge keys
- delete method (hard delete, soft delete or not applicable)
- service level objectives for freshness, completeness and validity
- owner, data product reference and cost centre

## 8 Pattern specifications

Each pattern uses the same template. The template follows the established pattern forms [2, 89]: context, problem, forces, solution and consequences [135]. It adds the implementation sections that operations and governance need.

| Template section | Content |
|---|---|
| Intent | What the pattern does, in one or two sentences |
| Use when / Do not use when | Conditions that select or reject the pattern |
| Forces | The constraints that the solution must balance |
| Composition | The adapter and any change to the standard path |
| Flow | Numbered steps for the pattern-specific part of the standard path |
| Contract requirements | Contract content that this pattern needs in addition to schema and quality rules |
| Identity and security | Authentication, authorisation and network controls at the source side |
| Data integrity | Idempotency key, delivery semantics, order and deletes |
| Failure modes | Failure, detection and response |
| Service level indicators | Pattern-specific indicators. The indicators for all pipelines in Section 11.3 also apply. |
| Variants | Approved variants. A variant changes configuration, not modules. |
| Consequences | Benefits and costs |

### 8.1 P1 File and Object Transfer

#### Intent

Copy files or objects that are at rest in a source location into the landing zone. Then make them trusted tables or trusted objects through the standard path.

#### Use when

- The source publishes files to SFTP, a file share or an object store, for example Amazon S3, Google Cloud Storage or Azure Data Lake Storage [26, 101, 186].
- The data is a database export file, an EDI file or a manual upload.
- The data is unstructured, for example documents or images.
- The task is a bulk migration from another object store.

#### Do not use when

- The source offers a database log and the contract needs deletes or low latency. Use P4.
- The source publishes open table snapshots with metadata. Use P5.

#### Forces

- A file can be incomplete when the copy starts. Producer and consumer must agree how the consumer knows that a file is ready [135].
- Many small files decrease query performance and increase transaction cost. For example, Microsoft recommends files of 256 MB to 100 GB for analytics on its data lake storage [186].
- Copy between clouds needs private network paths for sensitive data [184].
- Files do not show deletes. A log-based method captures deletes, but a file or query result does not [147, 150].

#### Composition

AQ1 with the full standard path. SP1 is optional. Use SP1 only for the event-triggered variant. Assembly instructions: Section 9.8.

#### Flow

1. CP3 starts the run by schedule or by an object-created notification.
2. AQ1 lists the objects in the source location.
3. AQ1 selects only complete objects. Use a control file, a manifest file or an atomic rename as the completion signal [56, 135].
4. AQ1 compares each key, version, size and modification time with the manifest in SP2. Keep this manifest in SP2, because vendor load state can expire [17, 65, 222].
5. AQ1 ignores objects that the manifest already contains [65].
6. AQ1 copies each new object over TLS. Private endpoints are an enterprise landing-zone control (PC7, B6). AQ1 calculates the SHA-256 hash during the copy.
7. SP3 writes the object unchanged to landing.
8. SP4 parses the object with the format settings in the contract. Then standard path steps 5 to 7 apply.
9. SP8 compares the trailer count or manifest count with the record count in the audit branch (D5) [5].
10. After publication, SP2 adds the object to the manifest [37].

#### Contract requirements

- File name convention, format, encoding, compression, delimiter and header rules
- Completion signal and arrival schedule
- Control totals: trailer record, manifest count or checksum file
- Load method: append, full replace of a partition or merge by key

#### Identity and security

- Give AQ1 read-only access to the source location. Give it no delete permission unless the contract requires a move after copy [143].
- Use a workload identity for the target storage. For a source in another cloud or system, keep the credential in the secrets vault and rotate it [12, 118, 143, 179].
- For sensitive data between clouds, use private connectivity. For example, AWS Direct Connect with Azure ExpressRoute keeps traffic off the public internet [184].
- Scan unstructured files for malware before SP4 reads them [143, 204].

#### Data integrity

| Property | Rule |
|---|---|
| Idempotency key | Source URI, object version (or ETag) and SHA-256 hash [85, 189]. The hash detects the same content under a new name. |
| Delivery | At least once for each object. The manifest and the merge key give an effectively-once result. |
| Order | Process objects in source time order when the contract states that later files replace earlier files (D15) [64]. |
| Deletes | Use full partition replace, or a delete indicator field in the contract. Do not infer deletes from absent rows without a contract rule. |

#### Failure modes

| Failure | Detection | Response |
|---|---|---|
| Incomplete file | No completion signal, or size changes between two lists | Do not copy. Examine the file in the next run [135]. |
| Corrupt copy | Hash mismatch against source checksum [6, 7] | Delete the landing object. Copy again (D7). |
| Interrupted bulk copy | Copy activity failure | Resume at file level from the last checkpoint [163, 166]. For example, Azure Data Factory resumes binary copies from Amazon S3 at the failure point [184]. |
| Schema drift | SP4 structural rule failure | Quarantine the file. Tell the owner. Do not publish [134]. |
| Late file | Freshness indicator above objective | OP2 sends an alert to the source owner [228]. |

#### Service level indicators

- Time from object arrival to publication
- Objects copied and bytes copied per run
- Quarantine rate for objects

#### Variants

- **Event-triggered.** An object-created notification starts the run. SP1 keeps the notifications.
- **Bulk migration.** Divide the source by prefix. Run copy jobs in parallel. For example, Microsoft recommends partitions for migrations of more than 100 TB [184].
- **Unstructured objects.** SP7 writes the object to a trusted object area and writes a metadata record to a trusted table.
- **Asynchronous bulk export.** AQ2 asks the source to make an export file. Then P1 copies the file. The pipeline that lands data is P1.

#### Consequences

Benefits: simple source integration and full replay from landing (DP2). Costs: batch latency, extra storage in landing and no native delete capture (see Forces).

### 8.2 P2 Request-Response Extraction

#### Intent

Request data from a source that answers queries. Read only the records that changed since the last run. Then make them trusted through the standard path.

#### Use when

- The source has a REST, GraphQL, OData or SOAP API, for example a SaaS application.
- The source is a database that permits read queries but not log access.
- The source is a SPARQL endpoint of a knowledge graph.
- An event tells the platform to fetch a record (fetch-before-process).

#### Do not use when

- The contract needs each intermediate change or all hard deletes. Log access is available. Use P4.
- The source pushes the full payload. Use P3.

#### Forces

- A short interval improves freshness but uses more of the source rate limit. A source can reject requests above its limit with status 429 [191].
- Timestamps from different clocks are not reliable for order. Thus a watermark field can be late or not monotonic [147].
- Offset pagination over data that changes can skip or repeat records. Cursor pagination keeps the page window stable [123].
- Hard deletes are not visible in a query result [147, 150].

#### Composition

AQ2 with the full standard path. SP1 is optional. Assembly instructions: Section 9.9.

#### Flow

1. CP3 starts the run.
2. CP4 gets a short-lived access token. Use the OAuth client credentials grant or mutual TLS [55, 155].
3. AQ2 reads the last watermark from SP2.
4. AQ2 sets the query window from the watermark minus an overlap to the current time minus a commit delay (D6) [1, 168].
5. AQ2 requests the first page. Use an opaque cursor or page token if the source supports it [120, 123].
6. AQ2 requests the next page until the source shows no more pages.
7. If the source sends status 429 or 503, AQ2 waits for the Retry-After time [85, 191].
8. If no Retry-After value exists, AQ2 uses exponential backoff with jitter. AQ2 retries only idempotent requests [54, 110].
9. SP3 writes each response page unchanged to landing, with request metadata and no secrets [205].
10. Standard path steps 5 to 12 apply. At step 11, SP2 sets the new watermark to the window end.

The overlap reads some records two times. This is intentional. The merge key in SP7 removes the duplicates (DP3).

#### Contract requirements

- Interface definition: OpenAPI or GraphQL schema for APIs [195]
- Watermark field, overlap and commit delay
- Rate limit and permitted request schedule
- Delete method: soft delete field, deleted-records endpoint or periodic key comparison

#### Identity and security

- Request only the scopes that the contract needs. Use sender-constrained tokens where the source supports them [155].
- Keep client secrets or certificates in the secrets vault. Rotate them by schedule [143].
- For database queries, use a read-only account on a replica [143].
- Do not write secrets, tokens or sensitive personal data to logs [143, 205].

#### Data integrity

| Property | Rule |
|---|---|
| Idempotency key | Business key and source version (or modification timestamp) |
| Delivery | At least once because of the overlap. SP7 merge gives an effectively-once result. |
| Order | Apply the record with the highest source version for each key. |
| Deletes | Apply the delete method in the contract. For key comparison, compare the full key set by schedule and mark absent keys as deleted. |

#### Failure modes

| Failure | Detection | Response |
|---|---|---|
| Token expiry | Status 401 with error invalid_token [144] | Get a new token one time. If it fails again, stop the run (D8) [124]. |
| Rate limit | Status 429 | Wait as in steps 7 and 8. Stop the run at the time limit. Do not advance the watermark [168, 191]. |
| Page drift | Duplicate or absent keys between pages | Use cursor pagination or a consistent snapshot read. Rely on the overlap and merge [123]. |
| Interface change | Response fails OpenAPI or contract rules | Quarantine the pages. Tell the owner. Do not publish [134, 195]. |
| Source outage | Connection errors after retries | Stop the run. The next run reads the same window again [37]. |

#### Service level indicators

- Time from source change to publication
- Use of the source rate limit, as a percentage
- Requests that fail after retries

#### Variants

- **Full snapshot.** For small reference data, read the full set each run (D9). Detect deletes by key comparison [87].
- **Database query.** Use an indexed watermark column and a consistent read on a read replica. A replica reduces the load on the primary database [30].
- **Fetch-before-process.** A P3 notification starts the run. AQ2 gets the current state of the record. Thus the order and duplicates of notifications do not change the result [139].
- **Graph query.** AQ2 sends SPARQL queries. SP4 uses SHACL shapes to examine the result [148].

#### Consequences

Benefits: works with any source that answers queries and has a simple position model. Costs: source load, rate limits and no direct delete capture (see Forces).

### 8.3 P3 Event and Message Intake

#### Intent

Receive messages that the source pushes and keep them durably. Then make them trusted through the standard path. The source controls the time and rate of delivery.

#### Use when

- The source sends webhooks.
- The source publishes to a message queue or event stream, for example Apache Kafka, Azure Event Hubs or Google Cloud Pub/Sub [32, 117, 181].
- The source sends device telemetry.

#### Do not use when

- The message is only a notification and the record must come from an API. Use P2 with the fetch-before-process variant.
- The events come from a database log. Use P4.

#### Forces

- Messages arrive in bursts. Direct processing in the request can cause timeouts and source retries [90].
- Sources and brokers deliver at least once, so duplicates occur [32, 135].
- Kafka keeps order only inside one partition. Thus order for each entity needs a partition key [32].
- Event schemas change over time. The reference code reads local ODCS YAML files. A Schema Registry is an enterprise target [59].

#### Composition

AQ3 with the full standard path. SP1 is required. Assembly instructions: Section 9.10.

#### Flow

1. AQ3 receives the HTTP request over TLS, or reads the message from the broker [90, 143].
2. AQ3 authenticates the message. For webhooks, examine the HMAC signature. Reject a timestamp outside the tolerance window [90, 149, 221].
3. If authentication fails, AQ3 rejects the message and sends a security event to OP1. AQ3 does not land the payload [221].
4. AQ3 writes the message to SP1. SP1 partitions messages by entity key to keep order for each key [32, 165].
5. After SP1 confirms the write, AQ3 sends the acknowledgement (D10). GitHub requires a 2xx response in 10 seconds [43, 90].
6. CP3 starts a micro-batch run by size or time. Micro-batches prevent many small landing files [186].
7. SP3 writes the batch to landing with the first and last offset.
8. SP4 examines each message against its registered schema version. Unknown versions go to SP6 [59, 134].
9. SP7 removes duplicates by message ID and applies the latest event for each key [137].
10. Standard path steps 8 to 12 apply. At step 11, SP2 commits the broker offset [37].

#### Contract requirements

- Message envelope with a unique ID, source, type, time and schema version. CloudEvents gives a standard envelope [58].
- Schema compatibility mode, for example backward compatible [59]
- Signature method, secret rotation and replay time tolerance
- Order key and the field that sets event order

#### Identity and security

- Publish the webhook endpoint only through a gateway with TLS. Do not put credentials in the endpoint URL [90].
- Use mutual TLS or OAuth for broker clients [55].
- Keep webhook secrets in the secrets vault. Accept two secrets during rotation (D11) [143, 206].
- Give consumers read access to their topic only [143].

#### Data integrity

| Property | Rule |
|---|---|
| Idempotency key | Message ID from the envelope. Keep processed IDs in SP2 for the replay period. |
| Delivery | At least once from source and broker. Kafka transactions give exactly once inside Kafka only. The idempotent trusted write gives the end-to-end result [32, 147]. |
| Order | Order is kept for each partition key. SP7 uses the event order field to discard older events. |
| Deletes | Apply delete events as the contract states. |

#### Failure modes

| Failure | Detection | Response |
|---|---|---|
| Burst | Buffer lag above objective | Add consumers. The buffer keeps the messages [32]. |
| Duplicate delivery | Message ID already in SP2 | Discard the message. Count it [137]. |
| Poison message | Delivery count above the retry limit [173] | Move it to the dead letter area in SP6. Hold later events for the same key (D14) [20, 134]. |
| Missed webhooks | Gap in source sequence or source delivery log | Ask the source to send the deliveries again, or run a P2 reconciliation [90]. |
| Signature failure | HMAC mismatch or timestamp outside tolerance [221] | Reject. Send a security alert. |

#### Service level indicators

- Buffer lag (time and count)
- Time from event time to publication
- Duplicate rate and dead letter rate

#### Variants

- **Webhook.** AQ3 is an HTTP endpoint behind a gateway.
- **Broker subscription.** AQ3 is a consumer group on the source topic.
- **Device telemetry.** Use larger micro-batches. Aggregation is not part of ingestion.
- **Large payload.** The message has a reference to a stored object (claim check). AQ3 gets the object and lands it with the message [135, 162].

For producers in the same organisation, recommend the transactional outbox. It makes the database change and the event publication atomic [217].

#### Consequences

Benefits: the source controls delivery time and the buffer gives protection from bursts [90, 135]. Costs: buffer infrastructure, schema governance for events and duplicate control (see Forces).

### 8.4 P4 Change Data Capture

#### Intent

Read inserts, updates and deletes from the transaction log or change stream of a database. Keep a trusted copy of the source tables with low latency and low source load.

#### Use when

- The contract needs deletes or each change.
- The source is a relational database or a document database with a log-based connector, for example PostgreSQL, MySQL, SQL Server, Oracle or MongoDB [71].
- The source owner permits log access for a replication identity.

#### Do not use when

- Log access is not permitted. Use P2.
- The source is a SaaS application without log access. Use P2 or P3.

#### Forces

- The initial snapshot and the log must join with no gap and no overlap error [31].
- A connector that stops for too long can lose its log position. Then it needs a new snapshot [72].
- An inactive PostgreSQL replication slot stops the removal of old write-ahead log files, so disk use increases [208].
- The contract must control schema changes (DDL) in the source (DP1).
- Change events contain the row before and after the change [70]. Thus they contain the personal data of the source row.

#### Composition

AQ4 with the full standard path. SP1 is required. Assembly instructions: Section 9.11.

#### Flow

1. Make a dedicated replication identity with the minimum privileges that the database needs for capture [70, 143].
2. AQ4 records the current log position [31].
3. AQ4 reads the tables in chunks with watermarks. It merges the chunks with log events and does not lock tables [31, 72].
4. AQ4 sends each change event to SP1, partitioned by primary key [32, 165].
5. Each event contains the operation, the before and after images and source metadata with the log position [70].
6. SP3 writes event batches to landing with the first and last log position.
7. SP4 examines events against the contract. If the source schema changed outside the contract, SP4 stops the table stream and quarantines events (D12) [59].
8. SP5 protects fields in the before and after images [70].
9. SP7 removes duplicate keys in the batch before the merge. Then it applies the latest event for each key by log position [66, 137]. It applies deletes as the contract states.
10. SP8 compares row counts or hashes for each partition with the source by schedule (D5) [5].
11. Standard path steps 9 to 12 apply. At step 11, SP2 records the log position.

#### Contract requirements

- Tables and primary keys in scope
- Delete method: hard delete or soft delete with a delete timestamp
- Schema change procedure: which DDL changes are compatible and which need a new contract version
- Log retention at the source and the maximum permitted connector stop time

#### Identity and security

- Give the replication identity no write access to business tables [143].
- Encrypt the database connection with TLS [143].
- Restrict access to the buffer topics, because they contain unprotected personal data [143].
- Set a short retention on the buffer topics. The landing zone keeps the replay copy (DP12).

#### Data integrity

| Property | Rule |
|---|---|
| Idempotency key | Primary key and log position |
| Delivery | Debezium gives at-least-once delivery by default. Exactly once in Kafka Connect needs specific settings and relies on Kafka transactions [71]. The merge by log position gives an effectively-once result. |
| Order | Order is kept for each primary key. Apply events in log position order. Keep transaction IDs for audit. |
| Deletes | Captured from the log. SP7 applies them by contract rule. |

#### Failure modes

| Failure | Detection | Response |
|---|---|---|
| Log purged before read | Connector error for absent position | Make a new snapshot of the affected tables [70, 72]. |
| Connector stop | Lag indicator above objective | Restart from the last committed position. Measure the slot status and safe WAL size at the source [208, 209]. |
| Incompatible DDL | SP4 schema rule failure | Stop the table stream (D12). Update the contract version. Then continue [59]. |

#### Service level indicators

- Replication lag (source commit time to publication)
- Source log retention margin
- Reconciliation pass rate for each table

#### Variants

- **Relational log.** For example PostgreSQL logical replication slots [70, 208].
- **Document change stream.** For example MongoDB [71].
- **Outbox capture.** AQ4 reads only an outbox table that the source application writes [217].

#### Consequences

Benefits: deletes come from the log and the source gets no repeated queries [147, 150]. Costs: database privileges, connector operation and schema change control (see Forces).

### 8.5 P5 Open Table Replication

#### Intent

Read the changes between committed snapshots of a source table in an open table format, or through an open sharing protocol. Make the changes trusted through the standard path.

#### Use when

- The provider keeps its data as Apache Iceberg or Delta Lake tables with snapshot history [36, 76].
- The provider shares tables through an open protocol, for example Delta Sharing [75].
- Another domain in the same organisation publishes a data product as open tables [73].

#### Do not use when

- The provider shares data files without table metadata. Use P1.
- The consumer only needs to query the data in place. That is federation and is out of scope.

#### Forces

- The provider can expire old snapshots [42]. The pipeline must read each snapshot before it expires.
- Compaction makes snapshots that replace files but do not change data [36].
- Row-level deletes and updates use delete files or change data files [36, 76].
- Provider schema evolution must agree with the contract.

#### Composition

AQ5 with the full standard path. SP1 is not used, because the source snapshot ID is a durable position. Assembly instructions: Section 9.12.

#### Flow

1. AQ5 reads the last processed snapshot ID from SP2.
2. AQ5 reads the table metadata from the source catalogue or sharing server [36, 75].
3. AQ5 lists the snapshots after the last processed snapshot.
4. AQ5 ignores snapshots that only replace files without a data change, for example compaction [36].
5. AQ5 reads the change set. Appends are new data files. Row changes are delete files or change data files [36, 76].
6. SP3 writes the change set to landing as Parquet with the source snapshot IDs.
7. Standard path steps 5 to 7 apply.
8. SP8 compares the record counts in the snapshot summary, where the provider writes them, with the audit branch [36].
9. Standard path steps 9 to 12 apply. At step 11, SP2 records the snapshot ID.

#### Contract requirements

- Table identifier, catalogue endpoint and table format version
- Minimum snapshot retention at the provider
- Change method: append only, change feed or full snapshot compare
- Partition specification and merge keys

#### Identity and security

- Use a read-only identity on the source catalogue and storage. For Delta Sharing, keep the bearer token in the secrets vault [143].
- Enterprise landing zones use private endpoints for storage access [28, 109, 182]. The reference Terraform does not create those endpoints.
- Examine the provider classification tags. SP5 still classifies the data again, because the platform is accountable for its own tags.

#### Data integrity

| Property | Rule |
|---|---|
| Idempotency key | Source snapshot ID and business key |
| Delivery | Snapshots are atomic and immutable at the source [36]. A re-run of the same snapshot range gives the same change set. |
| Order | Apply snapshots in commit order. |
| Deletes | Read deletes from the change feed or delete files. Without them, compare the full key set by schedule. |

#### Failure modes

| Failure | Detection | Response |
|---|---|---|
| Snapshot expired | Next expected snapshot not in metadata [42, 67] | Make a full snapshot compare (D13). Then continue from the current snapshot. |
| Schema change | SP4 contract rule failure | Quarantine the change set. Update the contract [59]. |
| Commit conflict in target | Optimistic concurrency failure at commit | Examine the assumptions of the commit against the new table state, then retry. The Iceberg specification requires this check [36, 74]. |

#### Service level indicators

- Snapshot lag (provider commit time to publication)
- Snapshot retention margin at the provider

#### Variants

- **Same platform.** Source and target tables are in the same catalogue. AQ5 reads the incremental changes directly.
- **Sharing protocol.** AQ5 is a Delta Sharing client [75].
- **Full compare.** For tables without change feeds, compare the full current snapshot with the trusted table.

#### Consequences

Benefits: atomic source snapshots and exact positions [36]. Costs: dependency on provider snapshot retention and table format version (see Forces).

## 9 Assembly instructions

### 9.1 How to use these instructions

These instructions build each pattern from the module library, in the same way as flat-pack furniture. There are three levels. You build each level one time. Then you use it again for all work at the next level.

![Figure 1. The three assembly levels](fig/levels.png)

*Figure 1. The three assembly levels*

| Level | What you build | How often | Section |
|---|---|---|---|
| Base | Zones, identities, shared modules, processing job, CI and operations | One time for each platform | 9.3 to 9.5 |
| Kit | One adapter, its settings and its tests | One time for each pattern | 9.8 to 9.12 |
| Instance | One data contract and one pipeline specification | One time for each source dataset | 9.13 |

**Rules for all steps:**

1. Do the steps in the given order.
2. Do the check at the end of each step.
3. Do not start the next step until the check passes.
4. Record each check result in the evidence store (GV1).
5. Make all changes through infrastructure as code and CI (Section 11.2).

**Before you start.** You need these items:

| Item | Content |
|---|---|
| People | Platform team (base and kits), data owner (contract and quarantine), source owner (source access), security reviewer (policy bundle) |
| Capabilities | PC1 to PC10 on the target platform (Section 2.3) |
| Products | One product for each module (Section 6.6) |
| Documents | Data contract and data product descriptor templates (Section 9.7) and pipeline specification template (Section 9.6) |

![Figure 2. The standard path that each kit uses (Section 7.1)](fig/spine.png)

*Figure 2. The standard path that each kit uses (Section 7.1)*

### 9.2 Names

Use one name convention on all platforms. The convention below is an example (D22). A fixed convention lets policies, alerts and lifecycle rules select items by name.

| Item | Example convention | Used by |
|---|---|---|
| Landing path | landing/{source_id}/{pipeline_id}/{yyyy}/{mm}/{dd}/{run_id}/ | SP3, GV3 |
| Quarantine path | quarantine/{pipeline_id}/{run_id}/{reason_code}/ | SP6, OP2 |
| Trusted table | trusted.{domain}.{dataset} | SP7, GV2 |
| Audit branch | audit_{run_id} | SP7 |
| Buffer topic | ingest.{source_id}.{dataset} | SP1, AQ3, AQ4 |
| Identity | id-{module_type}-{environment} | CP4 |
| Secret | {environment}/{source_id}/{secret_purpose} | CP4 |
| Run ID | A UUID, version 7 recommended. Use the same 128-bit value as the W3C trace ID. | All modules, OpenLineage run, OP1 trace ID (D19) [145, 197] |

### 9.3 Base assembly

Build the base one time for each platform and environment. Use the products in Section 6.6.

| Step | Do this | Parts | Check |
|---|---|---|---|
| B1 | Make three storage zones: landing, quarantine and trusted. Put them in the approved region. | PC1, SP3, SP6, SP7 | Each zone exists. Its region agrees with policy [143]. |
| B2 | Turn on write-once retention for the landing zone. Set the retention period from the retention policy. | PC2, SP3 | A test delete of a landing object fails [13, 98, 172]. |
| B3 | Make the table catalogue for the trusted zone. Turn on branches. | PC3, PC4 | You can make and remove a test branch [34, 212]. |
| B4 | Make one workload identity for each module type. Give the permissions in Section 9.4 only. | PC5, CP4 | Each identity fails a request outside its row in Section 9.4 [143]. |
| B5 | Make the secrets vault. Turn on rotation with an overlap period. | PC6, CP4 | During a test rotation, the old and new secret both work (D11) [206]. |
| B6 | Make private endpoints for storage, vault, catalogue and buffer. Turn off public access. This is an enterprise landing-zone control. The reference Terraform does not implement it. | PC7 | A request from outside the private network fails (D18). |
| B7 | Deploy the policy engine with the base policy bundle. | CP2 | All policy unit tests pass [193]. |
| B8 | Make the contract repository. Add the CI job for lint and compatibility. | CP1 | A test contract with a breaking change fails CI [63]. |
| B9 | Deploy the evidence store and an OpenLineage endpoint. | GV1 | A test OpenLineage COMPLETE event shows in the lineage view [197, 200]. |
| B10 | Deploy the catalogue. Make sure that it accepts ODPS descriptors and OpenLineage events and exports DCAT. | GV2 | A test ODPS descriptor shows as a product with its contract, owner and classification [52, 199, 232]. |
| B11 | Deploy the telemetry collector. Add the alert rules and routes. | OP1, OP2 | A test alert reaches the on-call route [228]. |
| B12 | Deploy the position store with conditional writes. | SP2 | An update with an old version number fails [15, 115, 176, 210]. |
| B13 | Build the processing job image with SP4, SP5, SP7 and SP8. Record its provenance and SBOM. | SP4, SP5, SP7, SP8 | The image has provenance and an SBOM [190, 194]. |
| B14 | Deploy the orchestrator. Add the run record schema. | CP3 | A test run completes and writes one run record [46]. |
| B15 | Deploy the lifecycle job. | GV3 | A dry run lists the expected expirations [45]. |
| B16 | Run the common acceptance tests in Section 9.14 with the test kit. | All | All tests pass. |

### 9.4 Access matrix

Give each identity only the access in its row [143]. A dash means no access.

| Identity | Source | Landing | Quarantine | Trusted | Buffer | Evidence |
|---|---|---|---|---|---|---|
| id-adapter | Read | Create | - | - | Write | Append |
| id-processor | - | Read | Create | Write audit branch, publish | Read | Append |
| id-lifecycle | - | Delete after retention | Delete after retention | Delete rows, expire snapshots | - | Append |
| id-catalogue | - | - | - | Read metadata | - | Read |
| id-consumer | - | - | - | Read main branch | - | - |
| id-auditor | - | - | Read | Read | - | Read |

Only id-lifecycle can delete. It deletes only after the retention period or for an erasure request (Section 11.4).

### 9.5 Run record

Each module reads and writes the run record (Section 6.4). This example shows the record after a complete run. Store it in the evidence store with its hash.

Section 10.3.7 gives a real run record from the reference implementation.

GV1 also sends the run as OpenLineage events: START when the run begins, then COMPLETE or FAIL [197]. The trustCriteria run facet is a custom facet of this document. The reference code writes the events to the evidence zone. OpenMetadata ingest is an enterprise target [200].

Section 10.3.8 gives a real COMPLETE event from the reference implementation.

### 9.6 Pipeline specification

The pipeline specification is the label on the box. It binds one kit to one source. The JSON schema schemas/pipeline-spec.schema.json in the reference implementation defines the fields. Gate G2 checks each specification against it. Section 10.3.2 gives a full P2 example. Sections 10.5 to 10.8 give the other patterns.

| Field | Required | Content | Used by |
|---|---|---|---|
| pipeline_id | Yes | Unique name of the pipeline | All modules |
| pattern_id | Yes | P1, P2, P3, P4 or P5 | CP3 |
| owner, cost_centre | Yes | Data owner contact and cost centre (D17) | GV2, OP2 |
| regions | Yes | Regions where the product may run. Each must be in the approved list (G7). T7 checks the region of each run against this list. | CP2 |
| source | Yes | source_id, adapter, endpoint or location, secret_ref (never a literal secret) | Adapter, CP4 |
| contract | Yes | path to the ODCS file and accepted major version | CP1, SP4 |
| product | Yes | path to the ODPS file and the output port name | GV2 (T2) |
| trigger | Yes | Trigger type (schedule, event or signal) with a time limit | CP3 |
| position | Yes | Position type and its settings, for example watermark field, overlap and commit delay | Adapter, SP2 |
| target | Yes | Table, merge keys, order field, delete method | SP7 |
| controls | Yes | Control total source and tolerance | SP8 |
| slo | Yes | Freshness and validity objectives | OP1, OP2, CP2 (T1) |
| kit | Pattern-specific | The kit settings in Sections 9.8 to 9.12 | Adapter |

### 9.7 Data contract and data product descriptor

Each instance needs a data contract. The table gives the minimum content and the ODCS area that holds it [51].

| Content | ODCS area | Used by |
|---|---|---|
| Dataset ID, version, status, domain | Fundamentals | CP1, GV2 |
| Owner and team | Team and roles | GV2, OP2 (T2) |
| Fields, types, keys, required fields | Schema | SP4 structural rules (T1) |
| Classification of each field | Schema properties | SP5, CP2 (T3, T4) |
| Quality rules | Data quality | SP4 (T1) |
| Latency, notification time, end of support, end of life | Service-level agreement | OP1, OP2, D20 |
| Delete method and retention class | Custom properties | SP7, GV3 (T7) |

Each trusted dataset is part of a data product. The data product descriptor uses ODPS [52]. Its output ports refer to the ODCS contracts by contractId. Its input ports refer to the contracts of the sources [53, 129]. Section 10.3.2 gives a real descriptor.

Put the usage terms of the product in ODRL [140]. Put the owner and support channels in the team and support sections of the descriptor [52].

### 9.8 Kit P1 File and Object Transfer

**Parts bag**

| Part | Setting | Example |
|---|---|---|
| AQ1 File Transfer Adapter | source_location, file_pattern | sftp://partner.example.org/out/, orders_*.csv.gz |
| AQ1 | completion_signal | control_file (orders_YYYYMMDD.ctl) |
| SP2 Position Store | manifest key | pipeline_id plus object key, version and SHA-256 |
| SP4 | format settings from contract | CSV, UTF-8, header row, comma delimiter, gzip |
| SP8 | total_source | trailer_record or control_file |
| SP7 | load_method | append, partition_replace or merge |
| SP1 (option) | object event topic | ingest.partner.orders.events |

**Assembly steps**

| Step | Do this | Check |
|---|---|---|
| K1 | Give id-adapter read access to the source location. | A list request passes. A delete request fails [143]. |
| K2 | Set the completion signal in the pipeline specification. | A test file without its signal is not copied [135]. |
| K3 | Set the file format in the contract. | SP4 parses a sample file with no structural failures. |
| K4 | Set the control total source. | SP8 reads the expected count from a sample file (D5). |
| K5 | Set the load method. | A second load of the same file adds no rows [65]. |
| K6 | If you use events, connect object-created events to SP1. | One new file starts one run. |

**Kit acceptance tests**

| Test | Input | Expected result |
|---|---|---|
| Same file again | Copy a processed file to the source again | No new rows. The run record shows the file as skipped. |
| Same content, new name | Rename a processed file | The hash agrees with the manifest. The file is skipped. |
| Damaged file | Remove the last 100 lines of a file | SP8 fails. The file goes to quarantine. Nothing is published. |
| Interrupted copy | Stop the copy at 50 percent | The next run resumes. Each file lands one time [163]. |
| Late file | Hold a file past its arrival time | OP2 sends a freshness alert. |

### 9.9 Kit P2 Request-Response Extraction

**Parts bag**

| Part | Setting | Example |
|---|---|---|
| AQ2 Request Adapter | endpoint, auth, secret_ref | REST endpoint, OAuth client credentials, vault reference |
| AQ2 | pagination, page_size | cursor, 500 |
| AQ2 | max_requests_per_minute, time_limit | 120, 30 minutes |
| SP2 Position Store | watermark field, overlap, commit delay | updated_at, 15 minutes, 5 minutes (D6) |
| SP7 | delete_method | soft_delete_field or key_comparison |

**Assembly steps**

| Step | Do this | Check |
|---|---|---|
| K1 | Register the API client at the source. Put the secret in the vault. | A token request passes. The token has only the contract scopes [155]. |
| K2 | Set the pagination type and page size. | Two reads of a fixed test window give the same keys [120]. |
| K3 | Set the request rate and the time limit. | A simulated status 429 causes a wait. The watermark does not move [191]. |
| K4 | Set the watermark field, overlap and commit delay. | A record that changes during a run arrives in the next run (D6). |
| K5 | Set the delete method. | A deleted test record shows as deleted after the key comparison [87]. |
| K6 | For a database source, connect to a read replica. | The primary database shows no extract queries [30]. |

**Kit acceptance tests**

| Test | Input | Expected result |
|---|---|---|
| Overlap duplicates | Run two times over the same window | No duplicate rows in the trusted table [137]. |
| Token expiry | Expire the token during a run | One refresh. The run continues (D8). |
| Token refused | Revoke the client | One refresh fails. The run stops. The watermark does not move (D8). |
| Rate limit | Return status 429 with Retry-After | The adapter waits for the given time [85]. |
| Hard delete | Delete a record at the source | The record shows as deleted after the next key comparison. |

### 9.10 Kit P3 Event and Message Intake

**Parts bag**

| Part | Setting | Example |
|---|---|---|
| AQ3 Event Receiver | endpoint path, signature method, secret_ref | /hooks/orders, HMAC-SHA256, vault reference |
| AQ3 | timestamp tolerance | 300 seconds [221] |
| SP1 Durable Buffer | topic, partitions, partition key, retention | ingest.shop.orders, 12, order_id, 7 days |
| CP3 | micro-batch size and time | 128 MB or 5 minutes |
| SP6 | retry limit, dead letter path | 10, quarantine/shop-orders-p3/ [173] |
| CP1 | event schema and compatibility mode | Registered schema, backward compatible [59] |

**Assembly steps**

| Step | Do this | Check |
|---|---|---|
| K1 | Make the buffer topic. Set partitions, partition key and retention. | Retention is longer than the longest permitted outage [32]. |
| K2 | Deploy the endpoint behind the gateway with TLS. | A request with a bad signature gets a rejection and is not landed [221]. |
| K3 | Connect the endpoint to the buffer. Acknowledge only after the buffer write (D10). | With the buffer stopped, the endpoint returns an error, so the source retries [90]. |
| K4 | Set the micro-batch size and time. | Landing files are near the target size [14]. |
| K5 | Set the retry limit, dead letter path and key hold (D14). | A bad event goes to quarantine. Later events for its key wait. |
| K6 | Register the event schema. | An event with an unknown schema version goes to quarantine [59]. |

**Kit acceptance tests**

| Test | Input | Expected result |
|---|---|---|
| Duplicate event | Send the same event ID two times | One row. The duplicate count increases [137]. |
| Order | Send events 2 and 1 for one key | The trusted row shows event 2. |
| Replay attack | Send a valid event with an old timestamp | Rejection. A security alert [221]. |
| Burst | Send ten times the normal rate for 10 minutes | No loss. The buffer lag goes back below the objective. |
| Poison event | Send an event that always fails | The event goes to quarantine after the retry limit (D14). |

### 9.11 Kit P4 Change Data Capture

**Parts bag**

| Part | Setting | Example |
|---|---|---|
| AQ4 Log Capture Adapter | connector, tables in scope | Debezium PostgreSQL connector, public.orders and public.customers |
| AQ4 | replication identity, secret_ref | Dedicated user with replication privilege only [70] |
| AQ4 | snapshot mode | Initial snapshot, then a new snapshot when the position is lost [70] |
| SP1 Durable Buffer | topic for each table, partition key | ingest.erp.orders, primary key |
| OP2 | slot and lag alerts | Alert before the slot status changes to lost [209] |
| SP7 | delete_method | hard_delete or soft_delete |

**Assembly steps**

| Step | Do this | Check |
|---|---|---|
| K1 | Make the replication identity with minimum privileges. | The identity cannot write to business tables [70, 143]. |
| K2 | Turn on log capture at the source database. | The connector reads the current log position. |
| K3 | Run the initial snapshot without table locks. | Row counts for each table agree with the source at the snapshot end [31]. |
| K4 | Start the change stream. | A test insert, update and delete arrive in the trusted table in the freshness objective. |
| K5 | Set the slot and lag alerts. | With the connector stopped, the alert comes before the slot is lost [209]. |
| K6 | Write the DDL procedure with the data owner. | A test column change stops the stream (D12). |

**Kit acceptance tests**

| Test | Input | Expected result |
|---|---|---|
| Restart | Stop the connector during a large transaction | After restart, no lost or duplicate rows after the merge [71]. |
| Lost position | Remove the stored position | The connector makes a new snapshot [70]. |
| Incompatible DDL | Rename a column at the source | The stream stops. The data owner gets a notice (D12). |
| Delete | Delete a source row | The row is deleted or marked deleted, as the contract states. |

### 9.12 Kit P5 Open Table Replication

**Parts bag**

| Part | Setting | Example |
|---|---|---|
| AQ5 Table Snapshot Reader | catalogue endpoint, table identifier | REST catalogue URL, sales.orders |
| AQ5 | secret_ref | Sharing token or catalogue credential in the vault |
| AQ5 | change method | append_only, change_data or full_compare |
| SP2 Position Store | last processed snapshot ID | Snapshot ID from the source table |
| OP2 | snapshot age alert | Alert at half of the provider snapshot retention (D13) |

**Assembly steps**

| Step | Do this | Check |
|---|---|---|
| K1 | Get read access to the source catalogue and storage. | A metadata read passes. A write fails [143]. |
| K2 | Record the start snapshot ID in SP2. | The first run reads only snapshots after this ID. |
| K3 | Set the change method. | A source append and a source row update arrive in the trusted table [36, 76]. |
| K4 | Set the adapter to ignore replace snapshots. | A compaction at the source causes no change in the trusted table [36]. |
| K5 | Set the snapshot age alert. | An old test position starts the alert (D13). |

**Kit acceptance tests**

| Test | Input | Expected result |
|---|---|---|
| Compaction | Compact the source table | No change in the trusted table. |
| Row delete | Delete a source row | The trusted row is deleted. |
| Expired snapshot | Expire the next snapshot at the source | Full compare (D13). The run then continues from the current snapshot. |
| Commit conflict | Write to the target during a run | The writer examines its assumptions again, then retries [36]. |

### 9.13 Instance assembly: add a new source

Use these steps for each new source dataset. You need a base and the kit for the pattern (Section 4.2).

| Step | Do this | Check |
|---|---|---|
| I1 | Select the pattern with the procedure in Section 4.2. | One pattern only. |
| I2 | Write the ODCS data contract (Section 9.7). | Contract lint passes in CI [63]. |
| I3 | Write or update the ODPS data product descriptor. Add the output port with the contract ID. | The descriptor passes the ODPS schema check in CI [52]. |
| I4 | Write the pipeline specification (Section 9.6). | The specification schema check passes in CI. |
| I5 | Ask the source owner for access for id-adapter. | Kit step K1 passes for this source. |
| I6 | Merge the change. CI runs the gates in Section 11.2. | All gates pass. |
| I7 | Deploy to test. Run with synthetic data that has duplicates, late, bad and deleted records. | The kit tests and the common tests pass [69, 223]. |
| I8 | Promote the same artefact to production [231]. | The first run publishes. The OpenLineage COMPLETE event has T1 to T8 results. The catalogue shows the product. |
| I9 | Send a test quarantine notice. | The data owner gets the notice (D19). |

### 9.14 Common acceptance tests

Run these tests for the base (step B16) and for each instance (step I7).

| Test | How | Pass condition |
|---|---|---|
| Crash before publication | Stop the processing job after standard path step 7 | The main branch does not change. The position does not move. The re-run publishes one time [226]. |
| Crash after publication | Stop the run after standard path step 10 | The re-run adds no duplicate rows. The position then moves [37, 137]. |
| Bad record | Add one record that fails a quality rule | The record is in quarantine with a reason code. Other records are published [134]. |
| Schema drift | Add a field that is not in the contract | The payload goes to quarantine. Nothing is published. |
| Sensitive field | Add a test personal data value | The field has a tag. Protection agrees with the policy decision [81]. |
| Erasure | Erase a test data subject | No rows on the main branch. Landing copies are removed or beyond use. Old snapshots are expired [42, 141]. |
| Evidence | Publish one run | The evidence record has eight criterion results and one lineage event [197]. |
| Least privilege | Use id-consumer to read the landing zone | Access is refused [143]. |

## 10 From business need to data product

### 10.1 What this chapter shows

This chapter follows one change from a business need to a published data product. The files, policies, gates, artefacts and outputs come from the reference implementation (repository mmccalla/Governed_Data_Ingestion_Patterns). A script copied them from the repository and from the GitHub Actions run of commit 437c2d6 on 8 November 2026. They are not drawings of a possible implementation.

| Stage | Who or what does it | Artefact | Section |
|---|---|---|---|
| 1 Business need | Data owner | A short statement of need and success | 10.3.1 |
| 2 Three files | Data owner and data engineer | ODCS contract, ODPS descriptor, pipeline specification | 10.3.2 |
| 3 Pull request | Data engineer | Branch and pull request | 10.3.3 |
| 4 Gates | GitHub Actions | Gates G0 to G14 and the end-to-end test. A failure blocks the merge. | 10.3.3, 10.3.4 |
| 5 Build | GitHub Actions (deploy.yml) | One container image for amd64 and arm64 with provenance and SBOM | 10.3.5 |
| 6 Assemble and deploy | deploy/app/deploy.sh | DAGs, receivers, Kafka topics and the connector Job, with the image digest | 10.3.5, 10.3.6 |
| 7 Run | Airflow, Kubernetes | The 12 steps of the standard path in a govingest pod (Section 7.1) | 10.3.7 |
| 8 Data product | GV1 and GV2 | Trusted Iceberg table, OpenLineage events, hash-chained run record, ODPS and DCAT entries | 10.3.8 |

**Where it runs.** One image and one set of manifests run in four places. Only the overlay and the environment file change (Section 10.10).

| Capability | Laptop and CI (kind) | GKE | EKS | AKS |
|---|---|---|---|---|
| Object storage, write-once | Silo (MinIO fork), Object Lock | GCS, retention lock | S3, Object Lock | Blob (ADLS), immutability |
| Buffer (SP1) | Apache Kafka, Strimzi | same | same | same |
| Change data capture (AQ4) | Debezium on Kafka Connect | same | same | same |
| Iceberg catalogue | Lakekeeper (REST) | same, GCS storage | same, S3 storage | same, ADLS storage |
| Positions, key holds | Postgres, CloudNativePG | same | same | same |
| Policy (CP2) | OPA service | same | same | same |
| Orchestrator (CP3) | Airflow, KubernetesPodOperator | same | same | same |
| Secrets (CP4) | Kubernetes Secret | Secret Manager | Secrets Manager | Key Vault |
| Pod identity | service account | Workload Identity | IAM roles for service accounts | Workload identity |

**Versions.**

| Component | Version | Role |
|---|---|---|
| Python | 3.13 | govingest modules and command line |
| Open Policy Agent | 1.23.3 (Rego v1) | CP2 Policy Engine, gates G1, G6 and G7 [193] |
| PyIceberg | 0.12 | SP7 Trusted Writer, write-audit-publish with branches [34, 44] |
| Lakekeeper | 0.14.3 | Iceberg REST catalogue [153] |
| Apache Kafka | 4.3.2 (Strimzi 1.3.1); 3.9.1 in gate G8 | SP1 Durable Buffer [32, 225] |
| Debezium | 3.1.0 | AQ4 Log Capture Adapter [70] |
| Silo (MinIO fork) | RELEASE.2026-09-03 | Local object storage with Object Lock [84] |
| CloudNativePG | chart 0.29.1, Postgres 17.6 | Platform and source Postgres [57] |
| Apache Airflow | 3.2.2 (chart 1.22.0) | CP3 Orchestrator [35, 41] |
| openlineage-python | 1.55.0 | GV1 lineage events [197] |
| obstore | 0.12 | Object zones with write-once create [78] |

**Known limits.**

- The cloud overlays and Terraform pass gate G14 (validation and misconfiguration scan). Nobody has applied them to a real GCP, AWS or Azure account in this project.
- Gate G8 and the end-to-end test run on GitHub-hosted runners. The P2 CRM API and the P3 payment provider are test doubles of external services (sim/). All platform services are the real products.
- Terraform pins google 6.x, aws 5.x, azurerm 4.x and the EKS module 20.x. Newer major versions exist.

### 10.2 Repository layout

One repository holds the modules, the policies, the products, the deployment and the CI workflows. A data team adds a product as one folder with three files. The platform team owns everything else.

```
Governed_Data_Ingestion_Patterns/
  Dockerfile                   one image: gates, tests, Airflow tasks, receivers (amd64, arm64)
  requirements*.lock           hashed dependency locks (pip --require-hashes)
  schemas/                     official ODCS 3.1.0 and ODPS 1.1.0 schemas, pipeline specification schema
  policies/                    data.json, spec.rego (G7), protect.rego, publish.rego (T1 to T8), *_test.rego (G6)
  src/govingest/               one Python module for each library module (Section 6), adapters AQ1 to AQ5
  products/<domain>/<product>/ three files for each data product (owned by the data team)
  build/                       assembled artefacts, committed, checked by gate G9
  deploy/
    platform/                  Kafka, Postgres, Debezium Connect, Lakekeeper, OPA; overlays local, gcp, aws, azure
    app/                       assembled application with identities; overlays local, gcp, aws, azure
    helm/airflow-values.yaml   Airflow chart values
    terraform/{gcp,aws,azure}/ cluster, write-once buckets, identities, secret manager
    demo/, e2e.sh              source systems and the end-to-end test on kind
  sim/                         test doubles of external sources (SFTP server, CRM API, payment webhooks, partner)
  tests/                       unit, kit and platform tests (gate G8), compose.yaml with the real services
  .github/workflows/           ci.yml, gates.yml, e2e.yml, deploy.yml
  Makefile                     gate targets g0 to g14: the same commands on a laptop and in CI
```

### 10.3 Full chain: P2 customer accounts from the CRM service

#### 10.3.1 Business need

The marketing and customer service teams need current customer accounts and marketing consent. The CRM service is a SaaS application with a REST API. Success means that a consent change is in the trusted table in 90 minutes or less. Success also means that no email address is visible in clear text in the trusted table.

The platform requests the payload from a query interface. The API does not push changes. Step 4 of the selection procedure (Section 4.2) applies. Thus the pattern is P2 Request-Response Extraction.

#### 10.3.2 The three files

The data contract states the schema, the quality rules, the classification and the protection of each field. The email field is personal data, so the contract tells SP5 to tokenise it. The full_name field is personal data with the DPV legal basis dpv:Contract, so SP5 keeps it [51, 229].

File products/crm/crm-accounts/accounts.odcs.yaml:

```
apiVersion: v3.1.0
kind: DataContract
id: crm-accounts
name: CRM accounts
version: 2.1.0
status: active
domain: crm
dataProduct: crm-accounts
description:
  purpose: Current customer accounts and marketing consent for marketing and customer service.
  limitations: Accounts closed in the CRM service are deleted from the trusted table by the nightly key comparison.
  usage: Join on account_id. The email column holds a token, not an address.
schema:
  - name: accounts
    physicalName: accounts
    physicalType: table
    businessName: Customer account
    properties:
      - name: account_id
        logicalType: string
        physicalType: varchar(36)
        primaryKey: true
        primaryKeyPosition: 1
        required: true
        classification: internal
      - name: full_name
        logicalType: string
        physicalType: varchar(200)
        required: true
        classification: restricted
        customProperties:
          - property: dpvCategory
            value: dpv-pd:Name
          - property: dpvLegalBasis
            value: dpv:Contract
      - name: email
        logicalType: string
        physicalType: varchar(320)
        classification: restricted
        quality:
          - metric: invalidValues
            arguments:
              pattern: '^[^@\s]+@[^@\s]+\.[^@\s]+$'
            mustBe: 0
            dimension: conformity
            severity: error
        customProperties:
          - property: dpvCategory
            value: dpv-pd:EmailAddress
          - property: protection
            value: tokenise
      - name: marketing_consent
        logicalType: boolean
        physicalType: boolean
        required: true
        classification: restricted
      - name: status
        logicalType: string
        physicalType: varchar(10)
        required: true
        classification: internal
        quality:
          - metric: invalidValues
            arguments:
              validValues: [active, closed]
            mustBe: 0
            dimension: conformity
            severity: error
      - name: updated_at
        logicalType: timestamp
        physicalType: timestamptz
        required: true
        classification: internal
    quality:
      - type: sql
        name: no_future_updates
        query: select count(*) from accounts where updated_at > now() + interval 5 minute
        mustBe: 0
        dimension: accuracy
        severity: error
slaProperties:
  - property: latency
    value: 120
    unit: m
  - property: timeToNotify
    value: 30
    unit: m
team:
  name: customer-data
  members:
    - username: head-of-customer-data
      role: Owner
    - username: crm-platform-team
      role: Source owner
support:
  - channel: customer-data
    url: mailto:customer-data@example.org
customProperties:
  - property: retentionClass
    value: R-7Y
```

The data product descriptor binds the output port to the contract by contractId. Gate G7 and criterion T2 check this binding [52].

File products/crm/crm-accounts/product.odps.yaml:

```
apiVersion: v1.1.0
kind: DataProduct
id: crm-accounts-product
name: CRM accounts
version: 2.1.0
status: active
domain: crm
description:
  purpose: Trusted customer accounts with marketing consent.
  usage: Marketing selections and customer service look-ups.
outputPorts:
  - name: trusted-accounts
    description: Trusted CRM accounts (Iceberg table trusted.crm.accounts)
    type: tables
    version: 2.1.0
    contractId: crm-accounts
team:
  name: customer-data
  members:
    - username: head-of-customer-data
      role: Owner
support:
  - channel: customer-data
    url: mailto:customer-data@example.org
```

The pipeline specification selects the kit and binds it to the source, the contract and the product. It holds no secret, only a reference to the secret (D10). The regions list states where the product may run. T7 compares it with the region of each run.

File products/crm/crm-accounts/accounts.pipeline.yaml:

```
apiVersion: govingest/v1
kind: Pipeline
pipeline_id: crm-accounts-p2
pattern_id: P2
owner: head-of-customer-data@example.org
cost_centre: CC-1234
regions: [local, europe-west2, eu-west-2, uksouth]   # data residency: where this product may run
source:
  source_id: crm
  adapter: AQ2
  endpoint: ${CRM_BASE_URL}/v2/accounts
  ids_endpoint: ${CRM_BASE_URL}/v2/accounts/ids
  token_url: ${CRM_BASE_URL}/oauth/token
  client_id: govingest-crm-reader
  secret_ref: prod/crm/api-client
contract: {path: accounts.odcs.yaml, major_version: 2}
product: {path: product.odps.yaml, output_port: trusted-accounts}
trigger: {type: schedule, cron: "5 * * * *", time_limit_minutes: 30}
position: {type: watermark, field: updated_at, overlap_minutes: 15, commit_delay_minutes: 5}
target:
  table: trusted.crm.accounts
  merge_keys: [account_id]
  order_field: updated_at
  delete_method: key_comparison
controls: {total_source: response_count, tolerance: 0, max_delete_fraction: 0.1}
slo: {freshness_minutes: 90, validity_pass_rate: 0.98}
kit:
  page_size: 500
  max_requests_per_minute: 120
  max_retries: 5
  key_comparison: true
```

#### 10.3.3 Pull request and gates

The data engineer opens a pull request. GitHub Actions runs ci.yml and e2e.yml. Each gate is one Makefile target, so a developer runs the same command on a laptop [92]. Each workflow action is pinned to a commit. Each job has only the permissions it needs. No job keeps a credential after checkout. A failed gate blocks the merge.

| Gate | What it checks | Tool | Result in the CI run |
|---|---|---|---|
| G0 | No secret in any file of the full git history | gitleaks [94, 206] | no leaks found |
| G1 | Policy format and strict compile | opa fmt, opa check [193] | pass |
| G2 to G4 | Each contract, descriptor and specification against its schema | jsonschema [51, 52] | 15 files, 0 errors |
| G5 | Contract compatibility with main (D20) | govingest compat [59, 211] | 5 PASS |
| G6 | Policy unit tests | opa test [193] | All Rego tests pass |
| G7 | Admission policy for each pipeline | OPA | 5 PASS |
| G8 | Tests on real Postgres, Kafka, Debezium, Silo, Lakekeeper and OPA | pytest, tests/compose.yaml | All pytest tests pass (0 skipped in G8) |
| G9 | build/ equals a new assembly | govingest assemble | pass |
| G10 | Software bill of materials | CycloneDX [61, 190] | 65 components |
| G11 | Static analysis of the code and the workflows | bandit, zizmor [214, 233] | no findings |
| G12 | Known vulnerabilities in the hashed lock files | pip-audit [215] | none found |
| G13 | Known vulnerabilities in the image | Trivy [47] | pass, 1 dated exception |
| G14 | Terraform validation; Kubernetes and Terraform misconfiguration | terraform, Trivy [47] | pass, 3 dated or scoped exceptions |
| e2e | All five patterns on a Kubernetes cluster | kind, deploy/e2e.sh [151] | E2E PASSED |

File Makefile:

```
# CI gates. GitHub Actions calls the same targets (.github/workflows/ci.yml), so "make ci" on a laptop gives
# the same result as the pull request check. Gate G8 needs Docker (tests/compose.yaml); g8-local runs the
# tests that need only Postgres and skips the rest.
BASE  ?= origin/main
PY    ?= python3
IMAGE ?= govingest:dev
TRIVY_SEVERITY ?= HIGH,CRITICAL

.PHONY: ci g0 g1 g2 g5 g6 g7 g8 g8-local g9 g10 g11 g12 g13 g14 image lock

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

g6:  ## G6 policy unit tests
    @echo "== G6 policy unit tests"
    opa test policies/ingest policies/data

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

g9:  ## G9 assembled artefacts are current: build/ must equal a new assembly
    @echo "== G9 assemble and compare"
    govingest assemble --out build > /dev/null
    git diff --exit-code --stat -- build/ && test -z "$$(git ls-files --others --exclude-standard build/)"

g10: ## G10 software bill of materials (CycloneDX) from the locked dependencies
    @echo "== G10 SBOM"
    mkdir -p dist && cyclonedx-py requirements requirements.lock --of JSON -o dist/sbom.cdx.json > /dev/null
    @$(PY) -c "import json; d=json.load(open('dist/sbom.cdx.json')); print('sbom components:', len(d.get('components', [])))"

g11: ## G11 static analysis: Python code (bandit) and GitHub Actions workflows (zizmor)
    @echo "== G11 static analysis"
    bandit -q -c pyproject.toml -r src sim
    zizmor --offline --min-severity low .github/workflows

g12: ## G12 dependency vulnerability scan of the hashed lock files (pip-audit, PyPI advisory data)
    @echo "== G12 dependency vulnerabilities"
    pip-audit -r requirements.lock --require-hashes --disable-pip --progress-spinner off --strict
    pip-audit -r requirements-dev.lock --require-hashes --disable-pip --progress-spinner off --strict

g13: image ## G13 container image scan: OS packages and Python packages in the image (Trivy)
    @echo "== G13 image scan $(IMAGE)"
    trivy image --scanners vuln --severity $(TRIVY_SEVERITY) --ignore-unfixed --ignorefile .trivyignore.yaml --exit-code 1 --no-progress $(IMAGE)

g14: ## G14 infrastructure as code: Terraform format and validate, Trivy misconfiguration scan of deploy/
    @echo "== G14 infrastructure as code"
    terraform fmt -check -recursive deploy/terraform
    for c in gcp aws azure; do (cd deploy/terraform/$$c && terraform init -backend=false -input=false > /dev/null && terraform validate) || exit 1; done
    for o in deploy/platform/overlays/* deploy/app/overlays/*; do \
      mkdir -p dist/rendered/$$o && kustomize build --load-restrictor LoadRestrictionsNone $$o > dist/rendered/$$o/all.yaml || exit 1; done
    trivy config --severity $(TRIVY_SEVERITY) --ignorefile .trivyignore.yaml --exit-code 1 dist/rendered
    trivy config --severity $(TRIVY_SEVERITY) --ignorefile .trivyignore.yaml --skip-dirs '**/examples' --exit-code 1 deploy/terraform

image:
    docker build -t $(IMAGE) .

lock: ## regenerate the hashed lock files after a change to pyproject.toml
    uv pip compile pyproject.toml --generate-hashes --python-version 3.13 --universal -q -o requirements.lock
    uv pip compile pyproject.toml --extra dev --generate-hashes --python-version 3.13 --universal -q -o requirements-dev.lock
```

File .github/workflows/ci.yml:

```
# Pull request check. Branch protection on main requires the jobs of this workflow.
name: ci
on:
  pull_request:
    branches: [main]
  workflow_dispatch: {}

permissions: {}

concurrency:
  group: ci-${{ github.ref }}
  cancel-in-progress: true

jobs:
  gates:
    permissions:
      contents: read
    uses: $/.github/workflows/gates.yml        # same commit as this run (self-repository syntax)
    with:
      base: main
```

ci.yml calls gates.yml, which runs the gates as five parallel jobs on the same commit (self-repository syntax [93]). The file is in the repository.

#### 10.3.4 What the gates stop

These logs come from three contract changes on the current code. Each change is in a branch of its own.

**Change A: add an optional phone field, tokenised, version 2.2.0.** This is a compatible change. All gates pass.

```
$ make g2 g5 g7 g9 BASE=main
== G2-G4 standards schemas
schema validation: 15 files, 0 errors
== G5 contract compatibility against main
PASS products/buying/supplier-costs/supplier_prices.odcs.yaml
PASS products/crm/crm-accounts/accounts.odcs.yaml
PASS products/oms/store-orders/orders.odcs.yaml
PASS products/partner/partner-sell-out/store_sales.odcs.yaml
PASS products/payments/payment-status/payment_events.odcs.yaml
== G7 admission policy
PASS supplier-prices-p1
PASS crm-accounts-p2
PASS store-orders-p4
PASS partner-sales-p5
PASS payment-events-p3
== G9 assemble and compare
exit=0
```

**Change B: remove the status field and keep version 2.2.0.** Consumers that read status break. Gate G5 stops the change.

```
$ make g5 BASE=main
== G5 contract compatibility against main
PASS products/buying/supplier-costs/supplier_prices.odcs.yaml
FAIL products/crm/crm-accounts/accounts.odcs.yaml
     breaking change without new major version (2.1.0 to 2.2.0): field removed: status
PASS products/oms/store-orders/orders.odcs.yaml
PASS products/partner/partner-sell-out/store_sales.odcs.yaml
PASS products/payments/payment-status/payment_events.odcs.yaml
make: *** [Makefile:29: g5] Error 1
exit=2
```

**Change C: add a phone field with a DPV category but no protection and no legal basis.** Gate G7 stops the change before any data moves.

```
$ make g7
== G7 admission policy
PASS supplier-prices-p1
FAIL crm-accounts-p2
     deny: personal data field phone needs a protection action or a DPV legal basis
PASS store-orders-p4
PASS partner-sales-p5
PASS payment-events-p3
make: *** [Makefile:37: g7] Error 1
exit=2
```

The gates also stopped defects during the development of the implementation. The table gives the real findings and the change that each one caused.

| Gate | Finding | Change |
|---|---|---|
| G12 | paramiko 4.0.0 had a known vulnerability (PYSEC-2026-2858) | paramiko 5.1.0 in the lock file |
| G13 | OPA 1.4.2 had 49 HIGH or CRITICAL findings in its Go libraries | OPA 1.22.2 everywhere |
| G13 | pip in the image held old copies of urllib3, msgpack and setuptools. G12 did not find them, because its advisory data did not have these CVEs yet. | No pip in the runtime image |
| G8 | Debezium did not stream after the snapshot: its heartbeat topic did not exist and broker auto-create is off | Kafka Connect creates the topics (KIP-158) [38] |
| G8 | The P3 key hold kept an event that came before the failure of its key | Hold only the later events of a failed key (D14) |
| G14 | Storage, Key Vault and the cluster APIs were open to all networks | Allow lists, network policy, KMS keys, default deny |
| e2e | Airflow pods waited for the DAG ConfigMap; the DAG processor read the ConfigMap links two times | Optional volume; generated .airflowignore |

#### 10.3.5 Image and deployment

One Dockerfile makes the image for every role. The build stage checks the OPA binary against its published SHA-256 and installs only hashed, locked dependencies. The runtime stage has no pip and runs as a non-root user. The test stage adds the tests and the source test doubles.

File Dockerfile:

```
# syntax=docker/dockerfile:1.7
# One image for every place govingest runs: CI gates, tests, Airflow tasks (KubernetesPodOperator) and the
# P3 webhook receivers, on a laptop (kind) or in GKE, EKS or AKS. Multi-architecture: linux/amd64, linux/arm64.
ARG PYTHON_IMAGE=python:3.13-slim-bookworm

FROM ${PYTHON_IMAGE} AS build
ARG TARGETARCH
ARG OPA_VERSION=1.22.2
ARG OPA_SHA256_amd64=24e344d1fc394cd93dc75666f584cfb97c6981f7255af25f8d2979834317317b
ARG OPA_SHA256_arm64=8fc1c524f93b4369eb207961aba213d990604205fc49fe3ba923dfc125c8a422
RUN apt-get update && apt-get install -y --no-install-recommends curl ca-certificates && rm -rf /var/lib/apt/lists/*
RUN set -eu; \
    sha="$( [ "$TARGETARCH" = arm64 ] && echo "$OPA_SHA256_arm64" || echo "$OPA_SHA256_amd64" )"; \
    curl -sSfL -o /usr/local/bin/opa "https://github.com/open-policy-agent/opa/releases/download/v${OPA_VERSION}/opa_linux_${TARGETARCH}_static"; \
    echo "${sha}  /usr/local/bin/opa" | sha256sum -c -; chmod 0755 /usr/local/bin/opa
ARG LOCK=requirements.lock
COPY requirements.lock requirements-dev.lock /tmp/
RUN python -m venv /venv && /venv/bin/pip install --no-cache-dir --require-hashes --no-deps -r /tmp/${LOCK}
COPY pyproject.toml /app/
COPY src /app/src
RUN /venv/bin/pip install --no-cache-dir --no-deps /app

FROM ${PYTHON_IMAGE} AS runtime
LABEL org.opencontainers.image.source="https://github.com/mmccalla/Governed_Data_Ingestion_Patterns" \
      org.opencontainers.image.description="govingest: governed data ingestion patterns P1 to P5" \
      org.opencontainers.image.licenses="Apache-2.0"
RUN groupadd --gid 10001 govingest && useradd --uid 10001 --gid 10001 --no-create-home --shell /usr/sbin/nologin govingest
COPY --from=build /venv /venv
COPY --from=build /usr/local/bin/opa /usr/local/bin/opa
RUN rm -rf /venv/lib/python3.13/site-packages/pip /venv/lib/python3.13/site-packages/pip-*.dist-info /venv/bin/pip* \
           /usr/local/lib/python3.13/site-packages/pip /usr/local/lib/python3.13/site-packages/pip-*.dist-info /usr/local/bin/pip* \
           /usr/local/lib/python3.13/ensurepip
COPY policies /app/policies
COPY schemas /app/schemas
COPY products /app/products
ENV PATH=/venv/bin:$PATH GOVINGEST_REPO=/app PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1
WORKDIR /app
USER 10001:10001
ENTRYPOINT ["govingest"]
CMD ["--help"]

# Test image: the runtime plus test tools, tests and source simulators. Built with --target test --build-arg LOCK=requirements-dev.lock
FROM runtime AS test
COPY tests /app/tests
COPY sim /app/sim
ENTRYPOINT []
CMD ["python", "-m", "pytest", "-q"]
```

After the merge, deploy.yml runs the gates and the end-to-end test again. Then it builds the image for amd64 and arm64. It pushes the image. Provenance attestation runs when the repository is public. Each cloud job runs on an ephemeral Actions Runner Controller pod inside that cluster. The runner uses a namespaced Role in govingest. Workload pods use cloud Workload Identity or IRSA. A cloud job runs only when the repository variables for that cloud exist. It also needs a person to approve the GitHub environment.

| Job | Identity | What it does |
|---|---|---|
| gates, e2e | read only | Gates G0 to G14 and the end-to-end test on kind |
| image | GITHUB_TOKEN (packages: write) | Build linux/amd64 and linux/arm64, push to ghcr.io, SBOM and provenance attestation |
| gcp | In-cluster ARC runner service account | install.sh gcp --skip-operators, then deploy.sh gcp <image digest> |
| aws | In-cluster ARC runner service account | install.sh aws --skip-operators, then deploy.sh aws <image digest> |
| azure | In-cluster ARC runner service account | install.sh azure --skip-operators, then deploy.sh azure <image digest> |

#### 10.3.6 Assembled artefacts

govingest assemble writes the Kubernetes artefacts from the specifications. They hold no environment values: the overlays set the image digest, the identity annotations and the endpoints.

| Artefact | Content |
|---|---|
| build/dags/<pipeline>.py | Airflow DAG with one KubernetesPodOperator task that runs the govingest image |
| build/k8s/receiver-<pipeline>.yaml | P3: Deployment, Service and PodDisruptionBudget of the webhook receiver |
| build/k8s/topics.yaml | P3 and P4: Strimzi KafkaTopic resources |
| build/connectors/<pipeline>.json | P4: Debezium connector configuration. Host names come from ${env:...} and the password from ${dir:...} at run time [39, 40] |
| build/k8s/register-connectors.yaml | P4: Job that sends each connector configuration to Kafka Connect |
| build/external-secret.yaml | Cloud: ExternalSecret for every secret reference in the specifications [83] |
| build/kustomization.yaml | kustomize entry point for the overlays [152] |

```
# GENERATED by govingest assemble from products/crm/crm-accounts/accounts.pipeline.yaml. Do not edit.
# spec sha256 40c09469ead4af90  contract crm-accounts 2.1.0  product crm-accounts-product
from datetime import timedelta

import pendulum
from airflow.providers.cncf.kubernetes.operators.pod import KubernetesPodOperator
from airflow.sdk import DAG
from kubernetes.client import models as k8s

SECRETS = k8s.V1Volume(name="govingest-secrets", secret=k8s.V1SecretVolumeSource(secret_name="govingest-secrets"))
SECRETS_MOUNT = k8s.V1VolumeMount(name="govingest-secrets", mount_path="/var/run/secrets/govingest", read_only=True)
TMP = k8s.V1Volume(name="tmp", empty_dir=k8s.V1EmptyDirVolumeSource())
TMP_MOUNT = k8s.V1VolumeMount(name="tmp", mount_path="/tmp")

with DAG(
    dag_id="crm-accounts-p2",
    schedule="5 * * * *",
    start_date=pendulum.datetime(2026, 1, 1, tz="UTC"),
    catchup=False,
    max_active_runs=1,
    tags=["govingest", "P2", "crm"],
    default_args={
        "owner": "head-of-customer-data@example.org",
        "retries": 2,
        "retry_delay": timedelta(minutes=2),
        "execution_timeout": timedelta(minutes=30),
    },
) as dag:
    KubernetesPodOperator(
        task_id="standard_path",
        name="crm-accounts-p2",
        namespace="govingest",
        image="{{ var.value.govingest_image }}",
        arguments=["run", "products/crm/crm-accounts/accounts.pipeline.yaml"],
        service_account_name="govingest-runner",
        env_from=[k8s.V1EnvFromSource(config_map_ref=k8s.V1ConfigMapEnvSource(name="govingest-platform")),
                  k8s.V1EnvFromSource(secret_ref=k8s.V1SecretEnvSource(name="govingest-platform-credentials"))],
        volumes=[SECRETS, TMP],
        volume_mounts=[SECRETS_MOUNT, TMP_MOUNT],
        security_context=k8s.V1PodSecurityContext(run_as_non_root=True, run_as_user=10001, fs_group=10001,
                                                  seccomp_profile=k8s.V1SeccompProfile(type="RuntimeDefault")),
        container_security_context=k8s.V1SecurityContext(allow_privilege_escalation=False, read_only_root_filesystem=True,
                                                         capabilities=k8s.V1Capabilities(drop=["ALL"])),
        container_resources=k8s.V1ResourceRequirements(requests={"cpu": "250m", "memory": "512Mi"},
                                                       limits={"memory": "1Gi"}),
        labels={"app.kubernetes.io/part-of": "govingest", "govingest/pipeline": "crm-accounts-p2",
                "azure.workload.identity/use": "true"},          # needed on AKS, no effect elsewhere
        on_finish_action="delete_succeeded_pod",
        get_logs=True,
    )
```

#### 10.3.7 Run

The end-to-end test created a kind cluster, installed the platform, started the source systems, deployed the application and let Airflow run each DAG. The key lines of the job log (https://github.com/mmccalla/Governed_Data_Ingestion_Patterns/actions/runs/42478471307):

```
######## 1 images
######## 2 platform
cluster.postgresql.cnpg.io/platform-pg condition met
kafka.kafka.strimzi.io/platform condition met
job.batch/lakekeeper-migrate-v0-14-3 condition met
job.batch/silo-buckets condition met
job.batch/lakekeeper-setup condition met
######## 3 source systems and their secrets
cluster.postgresql.cnpg.io/oms-db condition met
######## 4 deploy the assembled application
deployed govingest:e2e to local
job.batch/register-connectors-b25c3e1ba7 condition met
######## 5 sources send data
job.batch/demo-send-webhooks condition met
job.batch/demo-seed-partner condition met
webhook responses: {202: 301}
######## 6 Airflow runs every DAG
######## 7 every pipeline has a published run with evidence
E2E PASSED
```

The govingest pod did the 12 steps of the standard path. The table gives the module and the result for the P2 run below.

| Step | Module | Result in this run | Evidence |
|---|---|---|---|
| 1 | CP3 | Airflow started a KubernetesPodOperator pod with the image digest | Airflow task log |
| 2 | AQ2 | OAuth token, pages of 500 with a cursor, watermark with 15 minutes overlap | position_start, position_end |
| 3 to 4 | SP1, SP3 | Each page written one time to the Object Lock bucket, with SHA-256 | landing_uris, payload_hashes |
| 5 | SP4 | 1203 received, 1203 passed, 0 quarantined | dataQualityAssertions facet |
| 6 | SP5 | OPA protection decision: email tokenised, full_name kept (legal basis) | protect.rego |
| 7 | SP7 | Upsert on the branch audit_<run_id> in Lakekeeper | audit_snapshot_id |
| 8 | SP8 | 3 reconciliation checks passed | reconciliation |
| 9 | CP2 | OPA service allowed. T1 to T8 pass. | policy_decision_id (OPA decision log) |
| 10 | SP7 | main moved to the audit snapshot, branch removed | main_snapshot_id |
| 11 | SP2 | Watermark advanced with compare-and-set in Postgres | position_end |
| 12 | GV1, GV2 | Run record written once to the evidence bucket; OpenLineage COMPLETE; catalogue entries | records/, openlineage/, catalogue zone |

The run record is the evidence for the run. It is one object in the evidence bucket, written one time. It holds the hash of the record before it, so a change to an old record breaks the chain. The policy_decision_id is the ID in the OPA decision log.

```
{
  "sequence": 0,
  "prev_hash": "0000000000000000000000000000000000000000000000000000000000000000",
  "record_hash": "64a165e38089e0541e5f3e36a2caaa6e693c573268e48e93cbdf94d67f4984ea",
  "record": {
    "run_id": "01a1bb17-b56c-7828-93d9-34b2710d0212",
    "pipeline_id": "crm-accounts-p2",
    "pattern_id": "P2",
    "contract_id": "crm-accounts",
    "contract_version": "2.1.0",
    "start_time": "2026-11-08T12:17:35Z",
    "status": "published",
    "position_start": null,
    "landing_uris": [
      "s3://govingest-landing/crm/crm-accounts-p2/2026/11/08/01a1bb17-b56c-7828-93d9-34b2710d0212/page-0001.json",
      "s3://govingest-landing/crm/crm-accounts-p2/2026/11/08/01a1bb17-b56c-7828-93d9-34b2710d0212/page-0002.json",
      "s3://govingest-landing/crm/crm-accounts-p2/2026/11/08/01a1bb17-b56c-7828-93d9-34b2710d0212/page-0003.json"
    ],
    "payload_hashes": [
      "sha256:11078629d1f9206581cc7e1660053e793e411a3eafea0fd5c94837d14d650edf",
      "sha256:c64ad69412b6819905705380a955921e109020bdc7a1978093b761fecb56da7c",
      "sha256:bd23ea8e26f668e942249e225aeb9e490e9bcd45023f8ef90bd2b5b05c824bf6"
    ],
    "count_received": 1203,
    "count_passed": 1203,
    "count_quarantined": 0,
    "quarantine_reasons": {},
    "audit_snapshot_id": 7470717937902718959,
    "rows_upserted": 1203,
    "rows_deleted": 0,
    "reconciliation": {
      "success": true,
      "checks": [
        {
          "check": "source_total_equals_received",
          "expected": 1203,
          "actual": 1203,
          "success": true
        },
        {
          "check": "received_equals_passed_plus_quarantined",
          "expected": 1203,
          "actual": 1203,
          "success": true
        },
        {
          "check": "no_duplicate_keys_in_audit_branch",
          "expected": 0,
          "actual": 0,
          "success": true
        }
      ]
    },
    "policy_decision_id": "c9024a41-4d4f-44c9-b281-b9a3925ec647",
    "criterion_results": {
      "T1": "pass",
      "T2": "pass",
      "T3": "pass",
      "T4": "pass",
      "T5": "pass",
      "T6": "pass",
      "T7": "pass",
      "T8": "pass"
    },
    "main_snapshot_id": 7470717937902718959,
    "position_end": "2026-11-08T12:12:35.869116+00:00",
    "end_time": "2026-11-08T12:17:38Z"
  }
}
```

#### 10.3.8 Data product

GV1 wrote the OpenLineage COMPLETE event to the evidence bucket. The input facet holds each quality assertion. The output facets hold the schema and the row count. The run facet trustCriteria is a custom facet with the eight results and the OPA decision ID [196, 197]. An OpenLineage endpoint such as Marquez or OpenMetadata can receive the same event [200].

The listing removes the _producer and _schemaURL keys and 5 of the 8 assertions. Nothing else is changed.

```
{
 "eventTime": "2026-11-08T12:17:38Z",
 "eventType": "COMPLETE",
 "inputs": [
  {
   "facets": {},
   "inputFacets": {
    "dataQualityAssertions": {
     "assertions": [
      {
       "actual": "0",
       "assertion": "required",
       "column": "account_id",
       "params": {},
       "success": true
      },
      {
       "actual": "0",
       "assertion": "required",
       "column": "full_name",
       "params": {},
       "success": true
      },
      {
       "actual": "0",
       "assertion": "invalidValues",
       "column": "email",
       "params": {},
       "success": true
      },
      "... 5 more assertions, all success true"
     ]
    }
   },
   "name": "/crm/crm-accounts-p2",
   "namespace": "s3://govingest-landing"
  }
 ],
 "job": {
  "facets": {},
  "name": "crm-accounts-p2",
  "namespace": "ingest.local"
 },
 "outputs": [
  {
   "facets": {
    "schema": {
     "fields": [
      {
       "name": "account_id",
       "type": "varchar(36)"
      },
      {
       "name": "full_name",
       "type": "varchar(200)"
      },
      {
       "name": "email",
       "type": "varchar(320)"
      },
      {
       "name": "marketing_consent",
       "type": "boolean"
      },
      {
       "name": "status",
       "type": "varchar(10)"
      },
      {
       "name": "updated_at",
       "type": "timestamptz"
      }
     ]
    }
   },
   "name": "trusted.crm.accounts",
   "namespace": "iceberg://govingest",
   "outputFacets": {
    "outputStatistics": {
     "rowCount": 1203
    }
   }
  }
 ],
 "producer": "https://example.org/govingest/1.0.0",
 "run": {
  "facets": {
   "trustCriteria": {
    "criteria": {
     "T1": "pass",
     "T2": "pass",
     "T3": "pass",
     "T4": "pass",
     "T5": "pass",
     "T6": "pass",
     "T7": "pass",
     "T8": "pass"
    },
    "policy_decision_id": "c9024a41-4d4f-44c9-b281-b9a3925ec647"
   }
  },
  "runId": "01a1bb17-b56c-7828-93d9-34b2710d0212"
 },
 "schemaURL": "https://openlineage.io/spec/2-0-2/OpenLineage.json#/$defs/RunEvent"
}
```

GV2 wrote the catalogue entry, the ODPS descriptor and a DCAT 3 dataset description to the catalogue zone [232]:

```
{
  "table": "trusted.crm.accounts",
  "table_location": "s3://lakekeeper-warehouse/govingest/01a1bb17-be05-7fe2-a930-e5191df4515a",
  "product_id": "crm-accounts-product",
  "product_name": "CRM accounts",
  "output_port": "trusted-accounts",
  "contract_id": "crm-accounts",
  "contract_version": "2.1.0",
  "owner": "head-of-customer-data@example.org",
  "cost_centre": "CC-1234",
  "region": "local",
  "approved_regions": [
    "local",
    "europe-west2",
    "eu-west-2",
    "uksouth"
  ],
  "retention_class": "R-7Y",
  "classification": {
    "account_id": {
      "classification": "internal",
      "dpvCategory": null
    },
    "full_name": {
      "classification": "restricted",
      "dpvCategory": "dpv-pd:Name"
    },
    "email": {
      "classification": "restricted",
      "dpvCategory": "dpv-pd:EmailAddress"
    },
    "marketing_consent": {
      "classification": "restricted",
      "dpvCategory": null
    },
    "status": {
      "classification": "internal",
      "dpvCategory": null
    },
    "updated_at": {
      "classification": "internal",
      "dpvCategory": null
    }
  },
  "current_snapshot_id": 7470717937902718959,
  "last_run_id": "01a1bb18-0234-7984-90f9-22e48b6ddd90",
  "updated_at": "2026-11-08T12:17:56Z"
}
```

```
{
  "@context": {
    "dcat": "http://www.w3.org/ns/dcat#",
    "dct": "http://purl.org/dc/terms/"
  },
  "@id": "urn:govingest:dataset:trusted.crm.accounts",
  "@type": "dcat:Dataset",
  "dct:title": "CRM accounts (trusted-accounts)",
  "dct:identifier": "trusted.crm.accounts",
  "dct:publisher": "head-of-customer-data@example.org",
  "dct:conformsTo": {
    "@id": "urn:odcs:crm-accounts:2.1.0"
  },
  "dct:modified": "2026-11-08T12:17:56Z",
  "dcat:distribution": [
    {
      "@type": "dcat:Distribution",
      "dct:format": "Apache Iceberg",
      "dcat:accessURL": {
        "@id": "s3://lakekeeper-warehouse/govingest/01a1bb17-be05-7fe2-a930-e5191df4515a"
      }
    }
  ]
}
```

### 10.4 Policies

The same policy engine makes three decisions. The admission policy runs in CI (gate G7). The protection and publication policies run in the OPA service at run time (steps 6 and 9), with decision logs. The platform team owns the policies and the platform data. Each policy has unit tests (gate G6) [192, 193].

Platform data, policies/data/platform/data.json:

```
{
  "allowed_regions": ["local", "europe-west2", "uksouth", "eu-west-2"],
  "retention_classes": {
    "R-30D": {"days": 30},
    "R-1Y": {"days": 365},
    "R-7Y": {"days": 2555}
  },
  "protection_actions": ["keep", "remove", "tokenise", "truncate_postcode_district"],
  "legal_bases": ["dpv:Contract", "dpv:LegalObligation", "dpv:LegitimateInterest", "dpv:Consent"],
  "max_timestamp_tolerance_seconds": 300,
  "landing_retention_days": 30
}
```

Admission policy, policies/ingest/spec.rego:

```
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
    count(port) == 0
    msg := sprintf("product has no output port %q", [spec.product.output_port])
}

deny contains msg if {
    some p in port
    p.contractId != contract.id
    msg := sprintf("output port %q refers to contract %q, not %q", [p.name, p.contractId, contract.id])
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
    not data.platform.retention_classes[custom(contract).retentionClass]
    msg := sprintf("contract retentionClass %v is not an approved retention class", [custom(contract).retentionClass])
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
    c := custom(p)
    c.dpvCategory
    not c.protection
    not legal_basis_ok(c)
    msg := sprintf("personal data field %s needs a protection action or a DPV legal basis", [p.name])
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

# --- Pattern kits ---------------------------------------------------------------------------
deny contains "P1: kit.completion_signal is required" if {
    spec.pattern_id == "P1"
    not spec.kit.completion_signal
}

deny contains "P2: position.overlap_minutes must be 1 or more" if {
    spec.pattern_id == "P2"
    object.get(spec.position, "overlap_minutes", 0) < 1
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
    {c | some c in spec.kit.column_include_list} != contract_cols
    msg := sprintf("P4: column_include_list %v does not equal contract columns %v", [spec.kit.column_include_list, contract_cols])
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
```

Protection policy, policies/ingest/protect.rego:

```
# SP5 / CP2: one protection action for each contract field.
# Personal data (a field with a DPV category) is protected by default.
package ingest.protect

import rego.v1

default_action(f) := f.protection if {
    f.protection
    f.protection in data.platform.protection_actions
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

decision[f.name] := default_action(f) if some f in input.fields

has_legal_basis(f) if f.legalBasis in data.platform.legal_bases
```

Publication policy, policies/ingest/publish.rego:

```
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
    every _, f in input.protection {
        f.classification != ""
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

t4 if count(unprotected) == 0

# T5 Completeness: reconciliation passed.
default t5 := false

t5 if input.reconciliation.success == true

# T6 Lineage: the START event exists and each payload has a landing object.
default t6 := false

t6 if {
    input.lineage.start_emitted == true
    input.lineage.landing_uris > 0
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

decision := {"allow": count(deny) == 0, "criteria": criteria, "deny": sort(deny)}
```

Publication policy tests, policies/ingest/publish_test.rego:

```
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
    "lineage": {"start_emitted": true, "landing_uris": 2},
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
```

### 10.5 P1: supplier price files

**Business need.** The buyer team gets cost price files from suppliers each night. The pricing team must have correct cost prices by 06:00 to set shelf prices. The files contain a supplier contact email that the business does not need.

**Pattern.** The payload is a file at rest on a supplier SFTP server. Thus the pattern is P1 File and Object Transfer.

**Pattern controls.** AQ1 checks the SFTP host key against a known_hosts line from the secret store, so an unknown key stops the run. It copies a file only after its control file arrives. The trailer record gives the control total for SP8. A file with the same content under a new name is not copied two times. The same adapter reads s3://, gs:// and az:// locations. The contract removes contact_email.

File products/buying/supplier-costs/supplier_prices.pipeline.yaml:

```
apiVersion: govingest/v1
kind: Pipeline
pipeline_id: supplier-prices-p1
pattern_id: P1
owner: head-of-pricing@example.org
cost_centre: CC-2001
regions: [local, europe-west2, eu-west-2, uksouth]   # data residency: where this product may run
source:
  source_id: suppliers
  adapter: AQ1
  location: ${SUPPLIER_SFTP_URL}                 # for example sftp://govingest@sftp.suppliers.example.org/outbound
  secret_ref: prod/suppliers/sftp                 # password or OpenSSH private key
  host_key_ref: prod/suppliers/sftp-host-key      # known_hosts line: an unknown host key stops the run
contract: {path: supplier_prices.odcs.yaml, major_version: 1}
product: {path: product.odps.yaml, output_port: trusted-supplier-prices}
trigger: {type: schedule, cron: "*/15 2-5 * * *", time_limit_minutes: 20}
position: {type: manifest}
target:
  table: trusted.buying.supplier_prices
  merge_keys: [supplier_id, sku, effective_date]
  delete_method: not_applicable
controls: {total_source: trailer_record, tolerance: 0}
slo: {freshness_minutes: 240, validity_pass_rate: 0.99}
kit:
  file_pattern: "prices_*.csv.gz"
  completion_signal: control_file
  trailer_prefix: TRAILER
```

File products/buying/supplier-costs/supplier_prices.odcs.yaml:

```
apiVersion: v3.1.0
kind: DataContract
id: buying-supplier-prices
name: Supplier cost prices
version: 1.0.0
status: active
domain: buying
dataProduct: supplier-costs
description:
  purpose: Supplier cost prices for the nightly shelf price calculation.
  limitations: One file for each supplier each night. Prices apply from effective_date.
schema:
  - name: supplier_prices
    physicalType: table
    properties:
      - name: supplier_id
        logicalType: string
        physicalType: varchar(10)
        primaryKey: true
        primaryKeyPosition: 1
        required: true
        classification: internal
      - name: sku
        logicalType: string
        physicalType: varchar(20)
        primaryKey: true
        primaryKeyPosition: 2
        required: true
        classification: internal
      - name: effective_date
        logicalType: date
        physicalType: date
        primaryKey: true
        primaryKeyPosition: 3
        required: true
        classification: internal
      - name: cost_price
        logicalType: number
        physicalType: decimal(12,4)
        required: true
        classification: confidential
      - name: currency
        logicalType: string
        physicalType: varchar(3)
        required: true
        classification: internal
        quality:
          - metric: invalidValues
            arguments:
              validValues: [GBP, EUR, USD]
            mustBe: 0
            severity: error
      - name: contact_email
        logicalType: string
        physicalType: varchar(320)
        classification: restricted
        customProperties:
          - property: dpvCategory
            value: dpv-pd:EmailAddress
          - property: protection
            value: remove
    quality:
      - type: sql
        name: cost_price_positive
        query: select count(*) from supplier_prices where cost_price <= 0
        mustBe: 0
        dimension: accuracy
        severity: error
slaProperties:
  - property: latency
    value: 300
    unit: m
team:
  name: pricing
  members:
    - username: head-of-pricing
      role: Owner
customProperties:
  - property: retentionClass
    value: R-7Y
```

Tests in tests/test_p1_files.py. All passed in gate G8 on the real services:

```
test_nightly_files_publish_and_contact_email_is_removed
test_unknown_host_key_stops_the_run
test_file_without_control_file_is_not_copied
test_same_file_again_and_same_content_new_name_are_skipped
test_damaged_file_fails_reconciliation_and_nothing_publishes
test_negative_price_fails_t1
test_object_store_source_works_the_same
```

Result on the Kubernetes platform (end-to-end test):

```
pipeline             status        recv  pass  quar  T1-T8     decision
supplier-prices-p1   published      430   430     0  PPPPPPPP  e9bb9f27-54f6-430c-9859-2abfe3db9354
```

### 10.6 P3: payment status events

**Business need.** Finance operations need the payment status of each order in 5 minutes or less. The payment provider pushes signed webhooks. It sends again when it does not get a 2xx response, so duplicates occur.

**Pattern.** The source pushes each event to an endpoint. Thus the pattern is P3 Event and Message Intake.

**Pattern controls.** The receiver checks the HMAC signature and the timestamp. It sends 202 only after Kafka confirms the write to all in-sync replicas (acks=all). The Kafka key is the order ID, so the events of one order stay in order on one partition. When an event fails, SP6 holds the later events of the same order until the data owner releases the key (D14) [58, 149].

File products/payments/payment-status/payment_events.pipeline.yaml:

```
apiVersion: govingest/v1
kind: Pipeline
pipeline_id: payment-events-p3
pattern_id: P3
owner: finance-ops-data@example.org
cost_centre: CC-3100
regions: [local, europe-west2, eu-west-2, uksouth]   # data residency: where this product may run
source:
  source_id: payments
  adapter: AQ3
  endpoint_path: /hooks/payments
  signature: hmac-sha256
  secret_ref: prod/payments/webhook-current
  next_secret_ref: prod/payments/webhook-next
contract: {path: payment_events.odcs.yaml, major_version: 1}
product: {path: product.odps.yaml, output_port: trusted-payment-events}
trigger: {type: micro_batch, max_seconds: 60, max_mb: 64, time_limit_minutes: 5}
position: {type: offset}
target:
  table: trusted.payments.payment_events
  merge_keys: [event_id]
  order_field: event_time
  delete_method: not_applicable
controls: {total_source: event_count, tolerance: 0}
slo: {freshness_minutes: 5, validity_pass_rate: 0.99}
kit:
  topic: ingest-payments-events
  receiver_port: 8443
  timestamp_tolerance_seconds: 300
  partition_key: order_id
  key_hold: true
```

File products/payments/payment-status/payment_events.odcs.yaml:

```
apiVersion: v3.1.0
kind: DataContract
id: payments-payment-events
name: Payment events
version: 1.0.0
status: active
domain: payments
dataProduct: payment-status
description:
  purpose: Payment status of each order in near real time.
  limitations: No card number field is allowed. An event with an unknown field stops the batch.
schema:
  - name: payment_events
    physicalType: table
    properties:
      - name: event_id
        logicalType: string
        physicalType: varchar(64)
        primaryKey: true
        primaryKeyPosition: 1
        required: true
        classification: internal
      - name: event_type
        logicalType: string
        physicalType: varchar(32)
        required: true
        classification: internal
        quality:
          - metric: invalidValues
            arguments:
              validValues: [payment.succeeded, payment.failed, payment.refunded]
            mustBe: 0
            severity: error
      - name: order_id
        logicalType: string
        physicalType: varchar(32)
        required: true
        classification: internal
      - name: payment_id
        logicalType: string
        physicalType: varchar(64)
        required: true
        classification: internal
      - name: amount
        logicalType: number
        physicalType: decimal(12,2)
        required: true
        classification: confidential
      - name: currency
        logicalType: string
        physicalType: varchar(3)
        required: true
        classification: internal
      - name: event_time
        logicalType: timestamp
        physicalType: timestamptz
        required: true
        classification: internal
slaProperties:
  - property: latency
    value: 5
    unit: m
team:
  name: finance-operations
  members:
    - username: head-of-finance-operations
      role: Owner
customProperties:
  - property: retentionClass
    value: R-7Y
```

Assembled artefact build/k8s/receiver-payment-events-p3.yaml:

```
---
apiVersion: apps/v1
kind: Deployment
metadata:
  name: receiver-payment-events-p3
  labels: &id001
    app.kubernetes.io/name: receiver
    app.kubernetes.io/part-of: govingest
    govingest/pipeline: payment-events-p3
    azure.workload.identity/use: 'true'
spec:
  replicas: 2
  selector:
    matchLabels:
      app.kubernetes.io/name: receiver
      govingest/pipeline: payment-events-p3
  template:
    metadata:
      labels: *id001
    spec:
      serviceAccountName: govingest-receiver
      securityContext:
        runAsNonRoot: true
        runAsUser: 10001
        fsGroup: 10001
        seccompProfile:
          type: RuntimeDefault
      containers:
      - name: receiver
        image: govingest
        args:
        - receive
        - products/payments/payment-status/payment_events.pipeline.yaml
        - --host
        - 0.0.0.0
        - --port
        - '8443'
        ports:
        - name: http
          containerPort: 8443
        envFrom:
        - configMapRef:
            name: govingest-platform
        - secretRef:
            name: govingest-platform-credentials
        volumeMounts:
        - name: govingest-secrets
          mountPath: /var/run/secrets/govingest
          readOnly: true
        readinessProbe:
          httpGet:
            path: /healthz
            port: http
          periodSeconds: 5
        livenessProbe:
          httpGet:
            path: /healthz
            port: http
          periodSeconds: 10
        resources:
          requests:
            cpu: 100m
            memory: 128Mi
          limits:
            memory: 256Mi
        securityContext:
          allowPrivilegeEscalation: false
          readOnlyRootFilesystem: true
          capabilities:
            drop:
            - ALL
      volumes:
      - name: govingest-secrets
        secret:
          secretName: govingest-secrets
---
apiVersion: v1
kind: Service
metadata:
  name: receiver-payment-events-p3
  labels:
    app.kubernetes.io/name: receiver
    app.kubernetes.io/part-of: govingest
    govingest/pipeline: payment-events-p3
    azure.workload.identity/use: 'true'
spec:
  selector:
    app.kubernetes.io/name: receiver
    govingest/pipeline: payment-events-p3
  ports:
  - name: http
    port: 8443
    targetPort: http
---
apiVersion: policy/v1
kind: PodDisruptionBudget
metadata:
  name: receiver-payment-events-p3
  labels:
    app.kubernetes.io/name: receiver
    app.kubernetes.io/part-of: govingest
    govingest/pipeline: payment-events-p3
    azure.workload.identity/use: 'true'
spec:
  minAvailable: 1
  selector:
    matchLabels:
      app.kubernetes.io/name: receiver
      govingest/pipeline: payment-events-p3
```

Tests in tests/test_p3_events.py. All passed in gate G8 on the real services:

```
test_events_publish_with_one_row_for_a_duplicate_delivery
test_bad_signature_and_old_timestamp_are_rejected_and_not_buffered
test_unreachable_broker_gives_no_2xx
test_events_of_one_order_go_to_one_partition
test_low_validity_blocks_publication
test_key_hold_keeps_later_events_of_a_failed_order
```

Result on the Kubernetes platform (end-to-end test):

```
pipeline             status        recv  pass  quar  T1-T8     decision
payment-events-p3    published      301   301     0  PPPPPPPP  d0e2a719-5ca8-42b4-a021-3b007b54acf4
```

### 10.7 P4: orders from the order database

**Business need.** The supply chain team needs each order status change in 2 minutes or less. The order database is PostgreSQL. A full extract each hour puts too much load on it.

**Pattern.** The source is a database with a transaction log. Thus the pattern is P4 Change Data Capture.

**Pattern controls.** The connector captures only the contract columns (G7 rule). The table has REPLICA IDENTITY FULL, so a delete event has the full row and a soft delete passes validation. The contract truncates delivery_postcode to the district [70].

File products/oms/store-orders/orders.pipeline.yaml:

```
apiVersion: govingest/v1
kind: Pipeline
pipeline_id: store-orders-p4
pattern_id: P4
owner: fulfilment-data@example.org
cost_centre: CC-4200
regions: [local, europe-west2, eu-west-2, uksouth]   # data residency: where this product may run
source:
  source_id: oms
  adapter: AQ4
  connector: postgresql
  host: ${OMS_DB_HOST}            # Kafka Connect resolves ${env:...} at run time, so one artefact fits all environments
  port: ${OMS_DB_PORT}
  database: oms
  user: govingest_replication
  secret_ref: prod/oms/replication
contract: {path: orders.odcs.yaml, major_version: 1}
product: {path: product.odps.yaml, output_port: trusted-orders}
trigger: {type: micro_batch, max_seconds: 30, time_limit_minutes: 2}
position: {type: offset}
target:
  table: trusted.oms.orders
  merge_keys: [order_id]
  order_field: updated_at
  delete_method: soft_delete
controls: {total_source: event_count, tolerance: 0}
slo: {freshness_minutes: 2, validity_pass_rate: 0.999}
kit:
  topic: ingest-oms-orders
  table_include_list: [public.orders]
  column_include_list: [order_id, store_id, status, delivery_postcode, total_amount, updated_at]
  slot_name: govingest_oms_orders
  publication_name: govingest_oms
  snapshot_mode: initial
  replica_identity: full          # a delete event then has the full row, so a soft delete passes validation
```

File products/oms/store-orders/orders.odcs.yaml:

```
apiVersion: v3.1.0
kind: DataContract
id: oms-orders
name: Store orders
version: 1.0.0
status: active
domain: oms
dataProduct: store-orders
description:
  purpose: Current orders for the store fulfilment dashboard, with cancellations.
  limitations: A deleted source order keeps its row with deleted_at set.
servers:
  - server: oms-primary
    type: postgres
    host: oms-db.internal.example.org
    port: 5432
    database: oms
    schema: public
schema:
  - name: orders
    physicalName: public.orders
    physicalType: table
    properties:
      - name: order_id
        logicalType: integer
        physicalType: bigint
        primaryKey: true
        primaryKeyPosition: 1
        required: true
        classification: internal
      - name: store_id
        logicalType: integer
        physicalType: integer
        required: true
        classification: internal
      - name: status
        logicalType: string
        physicalType: varchar(16)
        required: true
        classification: internal
        quality:
          - metric: invalidValues
            arguments:
              validValues: [placed, picked, dispatched, cancelled]
            mustBe: 0
            severity: error
      - name: delivery_postcode
        logicalType: string
        physicalType: varchar(10)
        classification: restricted
        customProperties:
          - property: dpvCategory
            value: dpv-pd:Location
          - property: protection
            value: truncate_postcode_district
      - name: total_amount
        logicalType: number
        physicalType: decimal(12,2)
        required: true
        classification: confidential
      - name: updated_at
        logicalType: timestamp
        physicalType: timestamptz
        required: true
        classification: internal
      - name: deleted_at
        logicalType: timestamp
        physicalType: timestamptz
        classification: internal
slaProperties:
  - property: latency
    value: 2
    unit: m
team:
  name: fulfilment
  members:
    - username: head-of-fulfilment
      role: Owner
customProperties:
  - property: retentionClass
    value: R-1Y
```

Assembled artefact build/connectors/store-orders-p4.json:

```
{
  "name": "store-orders-p4",
  "config": {
    "connector.class": "io.debezium.connector.postgresql.PostgresConnector",
    "plugin.name": "pgoutput",
    "database.hostname": "${env:OMS_DB_HOST}",
    "database.port": "${env:OMS_DB_PORT}",
    "database.user": "govingest_replication",
    "database.password": "${dir:/opt/kafka/external-configuration/govingest-secrets:prod.oms.replication}",
    "database.dbname": "oms",
    "topic.prefix": "store-orders-p4",
    "table.include.list": "public.orders",
    "column.include.list": "public.orders.order_id,public.orders.store_id,public.orders.status,public.orders.delivery_postcode,public.orders.total_amount,public.orders.updated_at",
    "slot.name": "govingest_oms_orders",
    "publication.name": "govingest_oms",
    "publication.autocreate.mode": "filtered",
    "snapshot.mode": "initial",
    "decimal.handling.mode": "string",
    "time.precision.mode": "connect",
    "tombstones.on.delete": "false",
    "key.converter": "org.apache.kafka.connect.json.JsonConverter",
    "value.converter": "org.apache.kafka.connect.json.JsonConverter",
    "key.converter.schemas.enable": "false",
    "value.converter.schemas.enable": "false",
    "transforms": "route",
    "transforms.route.type": "org.apache.kafka.connect.transforms.RegexRouter",
    "transforms.route.regex": "store\\-orders\\-p4\\.(?:public\\.orders)",
    "transforms.route.replacement": "ingest-oms-orders",
    "heartbeat.interval.ms": "10000",
    "topic.creation.default.replication.factor": "-1",
    "topic.creation.default.partitions": "1"
  }
}
```

Tests in tests/test_p4_cdc.py. All passed in gate G8 on the real services:

```
test_snapshot_then_changes_with_soft_delete_and_postcode_district
test_events_after_the_position_are_read_once
test_assembled_connector_captures_only_contract_columns
```

Result on the Kubernetes platform (end-to-end test):

```
pipeline             status        recv  pass  quar  T1-T8     decision
store-orders-p4      published      500   500     0  PPPPPPPP  655ab0b9-c89f-4009-8e7f-a02e15d1b833
```

### 10.8 P5: sales data from a wholesale partner

**Business need.** The category team needs daily partner store sales. The partner publishes the data as an Iceberg table and shares it through an Iceberg REST catalogue.

**Pattern.** The source is an open table format with snapshots. Thus the pattern is P5 Open Table Replication.

**Pattern controls.** The reader ignores replace (compaction) snapshots. An overwrite or delete snapshot, or an expired position, starts a full compare (D13). The ODPS descriptor holds the ODRL usage terms of the partner [36, 140].

File products/partner/partner-sell-out/store_sales.pipeline.yaml:

```
apiVersion: govingest/v1
kind: Pipeline
pipeline_id: partner-sales-p5
pattern_id: P5
owner: category-data@example.org
cost_centre: CC-5300
regions: [local, europe-west2, eu-west-2, uksouth]   # data residency: where this product may run
source:
  source_id: partner
  adapter: AQ5
  catalog_name: partner        # Iceberg REST catalogue that the partner shares (PYICEBERG_CATALOG__PARTNER__*)
  table: retail_sales.store_sales
contract: {path: store_sales.odcs.yaml, major_version: 1}
product: {path: product.odps.yaml, output_port: trusted-partner-sales}
trigger: {type: schedule, cron: "0 5-7 * * *", time_limit_minutes: 45}
position: {type: table_snapshot}
target:
  table: trusted.partner.store_sales
  merge_keys: [partner_store_id, sku, sales_date]
  delete_method: key_comparison
controls: {total_source: snapshot_summary, tolerance: 0, max_delete_fraction: 0.1}
slo: {freshness_minutes: 180, validity_pass_rate: 1.0}
kit:
  ignore_replace_snapshots: true
  snapshot_age_alert_hours: 84
```

File products/partner/partner-sell-out/store_sales.odcs.yaml:

```
apiVersion: v3.1.0
kind: DataContract
id: partner-store-sales
name: Partner store sales
version: 1.0.0
status: active
domain: partner
dataProduct: partner-sell-out
description:
  purpose: Daily store sales from the wholesale partner for stock planning.
  usage: Internal planning use only. Do not share with third parties.
schema:
  - name: store_sales
    physicalType: table
    properties:
      - name: partner_store_id
        logicalType: string
        physicalType: varchar(12)
        primaryKey: true
        primaryKeyPosition: 1
        required: true
        classification: confidential
      - name: sku
        logicalType: string
        physicalType: varchar(20)
        primaryKey: true
        primaryKeyPosition: 2
        required: true
        classification: internal
      - name: sales_date
        logicalType: date
        physicalType: date
        primaryKey: true
        primaryKeyPosition: 3
        required: true
        classification: internal
      - name: units
        logicalType: integer
        physicalType: bigint
        required: true
        classification: confidential
      - name: revenue
        logicalType: number
        physicalType: decimal(12,2)
        required: true
        classification: confidential
    quality:
      - type: sql
        name: no_negative_units
        query: select count(*) from store_sales where units < 0 or revenue < 0
        mustBe: 0
        severity: error
slaProperties:
  - property: latency
    value: 180
    unit: m
team:
  name: category-management
  members:
    - username: head-of-category-management
      role: Owner
customProperties:
  - property: retentionClass
    value: R-1Y
```

Tests in tests/test_p5_tables.py. All passed in gate G8:

```
test_daily_appends_arrive_incrementally
test_partner_row_delete_starts_full_compare
test_no_new_snapshot_means_no_new_data
test_replace_snapshot_is_ignored
```

Note: `test_replace_snapshot_is_ignored` is a unit test of snapshot-operation filtering using a synthetic snapshot object because PyIceberg has no public compaction write API.

Result on the Kubernetes platform (end-to-end test):

```
pipeline             status        recv  pass  quar  T1-T8     decision
partner-sales-p5     published      300   300     0  PPPPPPPP  5e30f1c4-347c-4c4f-87b1-5538944498c8
```

### 10.9 All five patterns in one run

deploy/e2e.sh does the full chain for all five products on a kind cluster. It builds the images, installs the platform, starts the source systems, deploys the application, sends source data and lets Airflow run every DAG. Then it checks that each pipeline has a published run and that every evidence chain is intact. The same command runs on a laptop with Docker.

```
deploy/e2e.sh
```

The report of the CI run. A scheduled run that finds no new data writes a no_new_data record, which is also evidence.

```
pipeline             status        recv  pass  quar  T1-T8     decision
crm-accounts-p2      published     1203  1203     0  PPPPPPPP  c9024a41-4d4f-44c9-b281-b9a3925ec647
crm-accounts-p2      published        0     0     0  PPPPPPPP  ddd86994-fc3c-4598-822e-856b0595a518
partner-sales-p5     published      300   300     0  PPPPPPPP  5e30f1c4-347c-4c4f-87b1-5538944498c8
payment-events-p3    published      301   301     0  PPPPPPPP  d0e2a719-5ca8-42b4-a021-3b007b54acf4
payment-events-p3    no_new_data      0     0     0            
store-orders-p4      published      500   500     0  PPPPPPPP  655ab0b9-c89f-4009-8e7f-a02e15d1b833
store-orders-p4      no_new_data      0     0     0            
store-orders-p4      no_new_data      0     0     0            
supplier-prices-p1   published      430   430     0  PPPPPPPP  e9bb9f27-54f6-430c-9859-2abfe3db9354
supplier-prices-p1   no_new_data      0     0     0            

trusted.buying.supplier_prices     rows=430   product=supplier-costs contract=buying-supplier-prices 1.0.0
trusted.crm.accounts               rows=1203  product=crm-accounts-product contract=crm-accounts 2.1.0
trusted.oms.orders                 rows=500   product=store-orders contract=oms-orders 1.0.0
trusted.partner.store_sales        rows=300   product=partner-sell-out contract=partner-store-sales 1.0.0
trusted.payments.payment_events    rows=300   product=payment-status contract=payments-payment-events 1.0.0
intact  crm-accounts-p2
intact  partner-sales-p5
intact  payment-events-p3
intact  store-orders-p4
intact  supplier-prices-p1
evidence chains: intact
######## evidence for one run (crm-accounts-p2)
{
  "evidence": {
    "sequence": 0,
    "prev_hash": "0000000000000000000000000000000000000000000000000000000000000000",
    "record_hash": "64a165e38089e0541e5f3e36a2caaa6e693c573268e48e93cbdf94d67f4984ea",
    "record": {
      "run_id": "01a1bb17-b56c-7828-93d9-34b2710d0212",
      "pipeline_id": "crm-accounts-p2",
      "pattern_id": "P2",
      "contract_id": "crm-accounts",
      "contract_version": "2.1.0",
      "start_time": "2026-11-08T12:17:35Z",
      "status": "published",
      "position_start": null,
      "landing_uris": [
        "s3://govingest-landing/crm/crm-accounts-p2/2026/11/08/01a1bb17-b56c-7828-93d9-34b2710d0212/page-0001.json",
        "s3://govingest-landing/crm/crm-accounts-p2/2026/11/08/01a1bb17-b56c-7828-93d9-34b2710d0212/page-0002.json",
        "s3://govingest-landing/crm/crm-accounts-p2/2026/11/08/01a1bb17-b56c-7828-93d9-34b2710d0212/page-0003.json"
      ],
      "payload_hashes": [
        "sha256:11078629d1f9206581cc7e1660053e793e411a3eafea0fd5c94837d14d650edf",
        "sha256:c64ad69412b6819905705380a955921e109020bdc7a1978093b761fecb56da7c",
        "sha256:bd23ea8e26f668e942249e225aeb9e490e9bcd45023f8ef90bd2b5b05c824bf6"
      ],
      "count_received": 1203,
      "count_passed": 1203,
      "count_quarantined": 0,
      "quarantine_reasons": {},
      "audit_snapshot_id": 7470717937902718959,
      "rows_upserted": 1203,
      "rows_deleted": 0,
      "reconciliation": {
        "success": true,
        "checks": [
          {
            "check": "source_total_equals_received",
            "expected": 1203,
            "actual": 1203,
            "success": true
          },
          {
            "check": "received_equals_passed_plus_quarantined",
            "expected": 1203,
            "actual": 1203,
            "success": true
          },
          {
            "check": "no_duplicate_keys_in_audit_branch",
            "expected": 0,
            "actual": 0,
            "success": true
          }
        ]
      },
      "policy_decision_id": "c9024a41-4d4f-44c9-b281-b9a3925ec647",
      "criterion_results": {
        "T1": "pass",
        "T2": "pass",
        "T3": "pass",
        "T4": "pass",
        "T5": "pass",
        "T6": "pass",
        "T7": "pass",
        "T8": "pass"
      },
      "main_snapshot_id": 7470717937902718959,
      "position_end": "2026-11-08T12:12:35.869116+00:00",
      "end_time": "2026-11-08T12:17:38Z"
    }
  },
  "openlineage_complete": {
    "eventTime": "2026-11-08T12:17:38Z",
    "eventType": "COMPLETE",
    "inputs": [
      {
        "facets": {},
        "inputFacets": {
          "dataQualityAssertions": {
            "_producer": "https://github.com/OpenLineage/OpenLineage/tree/1.55.0/client/python",
            "_schemaURL": "https://openlineage.io/spec/facets/1-1-0/DataQualityAssertionsDatasetFacet.json#/$defs/DataQualityAssertionsDatasetFacet",
            "assertions": [
              {
                "actual": "0",
                "assertion": "required",
                "column": "account_id",
                "params": {},
                "success": true
              },
              {
                "actual": "0",
                "assertion": "required",
                "column": "full_name",
                "params": {},
                "success": true
              },
              {
                "actual": "0",
                "assertion": "invalidValues",
                "column": "email",
                "params": {},
                "success": true
              },
              {
                "actual": "0",
                "assertion": "required",
                "column": "marketing_consent",
                "params": {},
                "success": true
              },
              {
                "actual": "0",
                "assertion": "required",
                "column": "status",
                "params": {},
                "success": true
              },
              {
                "actual": "0",
                "assertion": "invalidValues",
                "column": "status",
                "params": {},
                "success": true
              },
              {
                "actual": "0",
                "assertion": "required",
                "column": "updated_at",
                "params": {},
                "success": true
              },
              {
                "actual": "0",
                "assertion": "no_future_updates",
                "params": {},
                "success": true
              }
            ]
          }
        },
        "name": "/crm/crm-accounts-p2",
        "namespace": "s3://govingest-landing"
      }
    ],
    "job": {
      "facets": {},
      "name": "crm-accounts-p2",
      "namespace": "ingest.local"
    },
    "outputs": [
      {
        "facets": {
          "schema": {
            "_producer": "https://github.com/OpenLineage/OpenLineage/tree/1.55.0/client/python",
            "_schemaURL": "https://openlineage.io/spec/facets/1-2-0/SchemaDatasetFacet.json#/$defs/SchemaDatasetFacet",
            "fields": [
              {
                "fields": [],
                "name": "account_id",
                "type": "varchar(36)"
              },
              {
                "fields": [],
                "name": "full_name",
                "type": "varchar(200)"
              },
              {
                "fields": [],
                "name": "email",
                "type": "varchar(320)"
              },
              {
                "fields": [],
                "name": "marketing_consent",
                "type": "boolean"
              },
              {
                "fields": [],
                "name": "status",
                "type": "varchar(10)"
              },
              {
                "fields": [],
                "name": "updated_at",
                "type": "timestamptz"
              }
            ]
          }
        },
        "name": "trusted.crm.accounts",
        "namespace": "iceberg://govingest",
        "outputFacets": {
          "outputStatistics": {
            "_producer": "https://github.com/OpenLineage/OpenLineage/tree/1.55.0/client/python",
            "_schemaURL": "https://openlineage.io/spec/facets/1-0-2/OutputStatisticsOutputDatasetFacet.json#/$defs/OutputStatisticsOutputDatasetFacet",
            "rowCount": 1203
          }
        }
      }
    ],
    "producer": "https://example.org/govingest/1.0.0",
    "run": {
      "facets": {
        "tags": {
          "_producer": "https://github.com/OpenLineage/OpenLineage/tree/1.55.0/client/python",
          "_schemaURL": "https://openlineage.io/spec/facets/1-0-0/TagsRunFacet.json#/$defs/TagsRunFacet",
          "tags": [
            {
              "key": "openlineage_client_version",
              "source": "OPENLINEAGE_CLIENT",
              "value": "1.55.0"
            }
          ]
        },
        "trustCriteria": {
          "_producer": "https://github.com/OpenLineage/OpenLineage/tree/1.55.0/client/python",
          "_schemaURL": "https://example.org/govingest/facets/TrustCriteriaRunFacet.json",
          "criteria": {
            "T1": "pass",
            "T2": "pass",
            "T3": "pass",
            "T4": "pass",
            "T5": "pass",
            "T6": "pass",
            "T7": "pass",
            "T8": "pass"
          },
          "policy_decision_id": "c9024a41-4d4f-44c9-b281-b9a3925ec647"
        }
      },
      "runId": "01a1bb17-b56c-7828-93d9-34b2710d0212"
    },
    "schemaURL": "https://openlineage.io/spec/2-0-2/OpenLineage.json#/$defs/RunEvent"
  },
  "catalogue_entry": {
    "table": "trusted.crm.accounts",
    "table_location": "s3://lakekeeper-warehouse/govingest/01a1bb17-be05-7fe2-a930-e5191df4515a",
    "product_id": "crm-accounts-product",
    "product_name": "CRM accounts",
    "output_port": "trusted-accounts",
    "contract_id": "crm-accounts",
    "contract_version": "2.1.0",
    "owner": "head-of-customer-data@example.org",
    "cost_centre": "CC-1234",
    "region": "local",
    "approved_regions": [
      "local",
      "europe-west2",
      "eu-west-2",
      "uksouth"
    ],
    "retention_class": "R-7Y",
    "classification": {
      "account_id": {
        "classification": "internal",
        "dpvCategory": null
      },
      "full_name": {
        "classification": "restricted",
        "dpvCategory": "dpv-pd:Name"
      },
      "email": {
        "classification": "restricted",
        "dpvCategory": "dpv-pd:EmailAddress"
      },
      "marketing_consent": {
        "classification": "restricted",
        "dpvCategory": null
      },
      "status": {
        "classification": "internal",
        "dpvCategory": null
      },
      "updated_at": {
        "classification": "internal",
        "dpvCategory": null
      }
    },
    "current_snapshot_id": 7470717937902718959,
    "last_run_id": "01a1bb18-0234-7984-90f9-22e48b6ddd90",
    "updated_at": "2026-11-08T12:17:56Z"
  },
  "dcat": {
    "@context": {
      "dcat": "http://www.w3.org/ns/dcat#",
      "dct": "http://purl.org/dc/terms/"
    },
    "@id": "urn:govingest:dataset:trusted.crm.accounts",
    "@type": "dcat:Dataset",
    "dct:title": "CRM accounts (trusted-accounts)",
    "dct:identifier": "trusted.crm.accounts",
    "dct:publisher": "head-of-customer-data@example.org",
    "dct:conformsTo": {
      "@id": "urn:odcs:crm-accounts:2.1.0"
    },
    "dct:modified": "2026-11-08T12:17:56Z",
    "dcat:distribution": [
      {
        "@type": "dcat:Distribution",
        "dct:format": "Apache Iceberg",
        "dcat:accessURL": {
          "@id": "s3://lakekeeper-warehouse/govingest/01a1bb17-be05-7fe2-a930-e5191df4515a"
        }
      }
    ]
  }
}
```

P3 received 301 deliveries and published 300 rows, because the provider sent one event two times. P4 published the 500 rows of the Debezium snapshot.

### 10.10 Deploy to GCP, AWS or Azure

The cloud deployment uses the same image and the same manifests. Terraform makes the cloud resources. Its output is the environment file that the overlays read.

| Resource | GCP | AWS | Azure |
|---|---|---|---|
| Cluster | GKE, Workload Identity, authorized networks, network policy | EKS, IAM roles for service accounts, endpoint allow list | AKS, workload identity, authorized IP ranges, network policy |
| Landing and evidence | GCS with retention policy (lock optional) | S3 Object Lock (GOVERNANCE or COMPLIANCE), KMS key | ADLS containers with immutability policy |
| Pod access to storage | objectCreator and objectViewer, no delete | PutObject and GetObject, no delete | Blob Data Contributor; immutability stops deletes |
| Secrets | Secret Manager, accessor for one identity | Secrets Manager, read for one role | Key Vault (RBAC), Secrets User for one identity |
| CI deploy identity | ARC runner in the cluster, namespaced Role in govingest | ARC runner in the cluster, namespaced Role in govingest | ARC runner in the cluster, namespaced Role in govingest |

1. terraform apply in deploy/terraform/<cloud>.
2. Put the secret values in the cloud secret manager. The names come from build/secret-refs.json.
3. terraform output -raw env_file > deploy/env/<cloud>.env, then add the source endpoints.
4. Create the GitHub environment <cloud> with required reviewers and the repository variables from terraform output github_variables.
5. Merge to main.

**Accepted exceptions.** Each exception is in .trivyignore.yaml with a reason. Dated exceptions fail gate G13 or G14 again after their end date.

| ID | End date | Reason |
|---|---|---|
| AWS-0040 | 2027-05-08 | The EKS API endpoint is public but only for var.admin_cidrs. CI does not use it. The deploy jobs run on a runner inside the cluster. |
| AWS-0104 | 2027-05-08 | EKS node groups keep the module default egress. Nodes pull images from public registries and call AWS APIs through the NAT gateway. |
| KSV-0014 | 2027-06-21 | Only the Debezium Connect container is left. Its entrypoint writes the generated worker configuration into the image at start. |
| KSV-0053 | 2027-06-21 | The ARC deploy runner needs pods/exec in namespace govingest for Airflow Helm privilege-escalation checks. |
| KSV-0056 | 2027-06-21 | The ARC deploy runner must manage Services and NetworkPolicies in namespace govingest. |
| KSV-0109 | 2027-06-21 | False positive. The rule matches the word SECRETS in GOVINGEST_SECRETS_DIR and in the volume names of the DAG code. |

**Open decision.** The allow lists on the cluster APIs stop GitHub-hosted runners, because their addresses change. The options are a self-hosted runner in each cloud network, the published GitHub address ranges, or the cluster gateway of each cloud. The data owner and the platform owner must choose.

## 11 Delivery and operations

### 11.1 Repository content

Keep these items in version control. Each change goes through review and CI [68, 224].

- Data contracts (ODCS) and data product descriptors (ODPS)
- Policy code and policy tests
- Pipeline specifications
- Infrastructure as code for zones, identities, networks and modules
- Module source code and module tests

### 11.2 CI and release gates

Run these gates for each change. A failed gate stops the change. The reference implementation has gates G0 to G14 (Section 10.3.3). The table shows the requirement, its source and the gate that meets it.

| Requirement | Source | Gate in the reference implementation |
|---|---|---|
| Examine contracts and descriptors against the ODCS and ODPS schemas | [51, 52] | G2 to G4 |
| Reject a breaking contract change without a new major version | [59, 60, 63, 211] | G5 |
| Run the policy unit tests | [193] | G1, G6 |
| Apply governance rules to each pipeline before deployment | [81, 218] | G7 |
| Run pipeline tests with synthetic data. Include duplicates, late records, bad records and deletes. | [69, 223] | G8 |
| Deploy the artefact that was built and checked. Do not build again for each environment. | [231] | G9 and deploy.yml |
| Make a software bill of materials in SPDX or CycloneDX format | [125, 190] | G10 |
| Scan code and history for secrets before merge | [94, 206] | G0 and a pre-commit hook |
| Analyse code and workflow definitions for security defects | [214, 224, 233] | G11 |
| Scan dependencies for known vulnerabilities | [215, 224] | G12 (lock files), G13 (image) |
| Scan the deployable image for known vulnerabilities | [47, 224] | G13 |
| Validate infrastructure as code and scan it for misconfiguration | [47, 224] | G14 |
| Test the deployed system end to end before release | [223] | e2e on kind |
| Make build provenance for each deployable artefact | [91, 194] | deploy.yml |
| Use short-lived credentials for deployment | [118, 119] | deploy.yml |

Measure delivery with the five DevOps Research and Assessment (DORA) metrics: change lead time, deployment frequency, failed deployment recovery time, change fail rate and deployment rework rate [79, 88].

For a breaking contract change, make a new major version. Run the old and new versions in parallel. Tell consumers. Then retire the old version as D20 states [121, 211, 220].

### 11.3 Service level indicators for all pipelines

Each pipeline specification sets objectives for these indicators. The contract states the service levels that the producer accepts [51]. Error budgets control the rate of change. When a pipeline is outside its objective, stop changes other than urgent fixes [50, 227].

| Indicator | Definition | Source module |
|---|---|---|
| Freshness | Time from source change or arrival to publication on the main branch. ISO/IEC 25012 characteristic: currentness [127, 223] | OP1 from run record times |
| Completeness | Percentage of runs where SP8 passes. ISO/IEC 25012 characteristic: completeness [62, 127] | SP8 |
| Validity | Percentage of received records that SP4 passes. Nearest ISO/IEC 25012 characteristic: compliance [62, 127] | SP4 |
| Run success | Percentage of runs that publish without manual action [50] | CP3 |
| Evidence completeness | Percentage of published runs with all eight criterion results [81] | GV1 |
| Cost per run | Cost of compute, storage and transfer for each run, by cost tag [86] | GV2 and platform billing |

### 11.4 Lifecycle and erasure

- Set a short retention on the landing zone (D16). Landing data is not protected by SP5, so access is limited to pipeline identities [143].
- Apply retention classes to trusted tables through GV3 [81].
- For an erasure request, delete the rows in the trusted table and the landing objects that contain them. Disposal applies to copies as well as originals. An immutable backup must be put beyond use [82, 141, 143].
- Expire old snapshots after a delete. Deleted data stays in old Iceberg snapshots until they expire. Then remove orphan files, because snapshot expiry does not remove them [42, 77].
- Run compaction by schedule on trusted tables [14, 167]. Run compaction on partitions that writers no longer change. Iceberg uses optimistic concurrency, so concurrent commits on the same files can fail [36, 42].

## 12 Anti-patterns

| Anti-pattern | Effect | Control in this catalogue |
|---|---|---|
| Write from the source directly to the trusted zone | No replay, no validation and no evidence [147] | DP2, SP3 single writer for landing |
| Process the payload inside the webhook request | Timeouts, source retries and duplicates [90] | DP5, AQ3 acknowledges after the buffer write |
| Advance the position before the commit | Data loss after a failure [32] | DP4, SP2 after publication |
| Infer the schema in production without a contract | Incompatible changes reach consumers [59] | DP1, SP4 |
| Long-lived keys in code or configuration | Credential exposure | DP6, CP4 workload identities [218] |
| Mutable landing objects | No proof of what the source sent [13, 98, 172] | DP2, write-once landing with hashes |
| Quarantine without an owner | Failed data has no owner to correct it [81] | SP6 notices, OP2 routes |
| Policy logic copied into pipelines | Inconsistent decisions [218] | DP7, CP2 only |
| Many small files in the trusted zone | Slow queries and high transaction cost [186] | Micro-batches, GV3 compaction |

## 13 References

[1] Airbyte. (n.d.). *Incremental syncs*. Airbyte documentation. https://docs.airbyte.com/platform/connector-development/config-based/understanding-the-yaml-file/incremental-syncs

[2] Alexander, C., Ishikawa, S., & Silverstein, M. (1977). *A pattern language: Towns, buildings, construction*. Oxford University Press.

[3] Amazon Web Services. (n.d.-a). *AWS DataSync documentation*. https://docs.aws.amazon.com/datasync/

[4] Amazon Web Services. (n.d.-b). *AWS Distro for OpenTelemetry*. https://aws-otel.github.io/docs/introduction

[5] Amazon Web Services. (n.d.-c). *AWS DMS data validation*. AWS Database Migration Service User Guide. https://docs.aws.amazon.com/dms/latest/userguide/CHAP_Validating.html

[6] Amazon Web Services. (n.d.-d). *Checking object integrity for data uploads in Amazon S3*. Amazon S3 User Guide. https://docs.aws.amazon.com/AmazonS3/latest/userguide/checking-object-integrity-upload.html

[7] Amazon Web Services. (n.d.-e). *Configuring how AWS DataSync verifies data integrity*. AWS DataSync User Guide. https://docs.aws.amazon.com/datasync/latest/userguide/configure-data-verification-options.html

[8] Amazon Web Services. (n.d.-f). *Creating tasks for ongoing replication using AWS DMS*. AWS Database Migration Service User Guide. https://docs.aws.amazon.com/dms/latest/userguide/CHAP_Task.CDC.html

[9] Amazon Web Services. (n.d.-g). *DQDL rule type reference*. AWS Glue Developer Guide. https://docs.aws.amazon.com/glue/latest/dg/dqdl-rule-types.html

[10] Amazon Web Services. (n.d.-h). *Expiring objects*. Amazon S3 User Guide. https://docs.aws.amazon.com/AmazonS3/latest/userguide/lifecycle-expire-general-considerations.html

[11] Amazon Web Services. (n.d.-i). *Getting started with schema registry*. AWS Glue Developer Guide. https://docs.aws.amazon.com/glue/latest/dg/schema-registry-gs.html

[12] Amazon Web Services. (n.d.-j). *IAM roles*. AWS Identity and Access Management User Guide. https://docs.aws.amazon.com/IAM/latest/UserGuide/id_roles.html

[13] Amazon Web Services. (n.d.-k). *Locking objects with Object Lock*. Amazon Simple Storage Service User Guide. https://docs.aws.amazon.com/AmazonS3/latest/userguide/object-lock.html

[14] Amazon Web Services. (n.d.-l). *Maintaining tables by using compaction*. AWS Prescriptive Guidance. https://docs.aws.amazon.com/prescriptive-guidance/latest/apache-iceberg-on-aws/best-practices-compaction.html

[15] Amazon Web Services. (n.d.-m). *Perform conditional operations on a table with DynamoDB using an AWS SDK*. AWS SDK Code Examples Code Library. https://docs.aws.amazon.com/code-library/latest/ug/dynamodb_example_dynamodb_Scenario_ConditionalOperations_section.html

[16] Amazon Web Services. (n.d.-n). *PostLineageEvent*. Amazon DataZone API Reference. https://docs.aws.amazon.com/datazone/latest/APIReference/API_PostLineageEvent.html

[17] Amazon Web Services. (n.d.-o). *Tracking processed data using job bookmarks*. AWS Glue Developer Guide. https://docs.aws.amazon.com/glue/latest/dg/monitor-continuations.html

[18] Amazon Web Services. (n.d.-p). *Using Amazon CloudWatch alarms*. Amazon CloudWatch User Guide. https://docs.aws.amazon.com/AmazonCloudWatch/latest/monitoring/CloudWatch_Alarms.html

[19] Amazon Web Services. (n.d.-q). *Using Apache Iceberg on AWS* [AWS Prescriptive Guidance]. https://docs.aws.amazon.com/prescriptive-guidance/latest/apache-iceberg-on-aws/introduction.html

[20] Amazon Web Services. (n.d.-r). *Using dead-letter queues in Amazon SQS*. Amazon SQS Developer Guide. https://docs.aws.amazon.com/AWSSimpleQueueService/latest/SQSDeveloperGuide/sqs-dead-letter-queues.html

[21] Amazon Web Services. (n.d.-s). *Welcome to the Amazon MSK Developer Guide*. https://docs.aws.amazon.com/msk/latest/developerguide/what-is-msk.html

[22] Amazon Web Services. (n.d.-t). *What is Amazon API Gateway?* Amazon API Gateway Developer Guide. https://docs.aws.amazon.com/apigateway/latest/developerguide/welcome.html

[23] Amazon Web Services. (n.d.-u). *What is Amazon DataZone?* Amazon DataZone User Guide. https://docs.aws.amazon.com/datazone/latest/userguide/what-is-datazone.html

[24] Amazon Web Services. (n.d.-v). *What is Amazon Macie?* Amazon Macie User Guide. https://docs.aws.amazon.com/macie/latest/user/what-is-macie.html

[25] Amazon Web Services. (n.d.-w). *What is Amazon Managed Workflows for Apache Airflow?* Amazon MWAA User Guide. https://docs.aws.amazon.com/mwaa/latest/userguide/what-is-mwaa.html

[26] Amazon Web Services. (n.d.-x). *What is Amazon S3?* Amazon Simple Storage Service User Guide. https://docs.aws.amazon.com/AmazonS3/latest/userguide/Welcome.html

[27] Amazon Web Services. (n.d.-y). *What is AWS Lambda?* AWS Lambda Developer Guide. https://docs.aws.amazon.com/lambda/latest/dg/welcome.html

[28] Amazon Web Services. (n.d.-z). *What is AWS PrivateLink?* Amazon Virtual Private Cloud documentation. https://docs.aws.amazon.com/vpc/latest/privatelink/what-is-privatelink.html

[29] Amazon Web Services. (n.d.-{). *What is AWS Secrets Manager?* AWS Secrets Manager User Guide. https://docs.aws.amazon.com/secretsmanager/latest/userguide/intro.html

[30] Amazon Web Services. (n.d.-|). *Working with DB instance read replicas*. Amazon RDS User Guide. https://docs.aws.amazon.com/AmazonRDS/latest/DeveloperGuide/USER_ReadRepl.html

[31] Andreakis, A., & Papapanagiotou, I. (2020). *DBLog: A watermark based change-data-capture framework* (arXiv:2010.12597). arXiv. https://doi.org/10.48550/arXiv.2010.12597

[32] Apache Software Foundation. (n.d.-a). *Apache Kafka documentation: Message delivery semantics*. Apache Kafka. https://kafka.apache.org/documentation/#semantics

[33] Apache Software Foundation. (n.d.-b). *Apache NiFi user guide*. https://nifi.apache.org/docs/nifi-docs/html/user-guide.html

[34] Apache Software Foundation. (n.d.-c). *Branching and tagging*. Apache Iceberg documentation. https://iceberg.apache.org/docs/latest/branching/

[35] Apache Software Foundation. (n.d.-d). *Helm chart for Apache Airflow*. https://airflow.apache.org/docs/helm-chart/stable/index.html

[36] Apache Software Foundation. (n.d.-e). *Iceberg table spec*. Apache Iceberg. https://iceberg.apache.org/spec/

[37] Apache Software Foundation. (n.d.-f). *KafkaConsumer* (Kafka 0.9.0 API documentation). https://kafka.apache.org/090/javadoc/org/apache/kafka/clients/consumer/KafkaConsumer.html

[38] Apache Software Foundation. (n.d.-g). *KIP-158: Kafka Connect should allow source connectors to set topic-specific settings for new topics*. https://cwiki.apache.org/confluence/spaces/KAFKA/pages/70255987/KIP-158+Kafka+Connect+should+allow+source+connectors+to+set+topic-specific+settings+for+new+topics

[39] Apache Software Foundation. (n.d.-h). *KIP-632: Add DirectoryConfigProvider*. https://cwiki.apache.org/confluence/display/KAFKA/KIP-632:+Add+DirectoryConfigProvider

[40] Apache Software Foundation. (n.d.-i). *KIP-887: Add ConfigProvider to make use of environment variables*. https://cwiki.apache.org/confluence/spaces/KAFKA/pages/231119063/KIP-887+Add+ConfigProvider+to+make+use+of+environment+variables

[41] Apache Software Foundation. (n.d.-j). *KubernetesPodOperator* (Apache Airflow provider cncf.kubernetes documentation). https://airflow.apache.org/docs/apache-airflow-providers-cncf-kubernetes/stable/operators.html

[42] Apache Software Foundation. (n.d.-k). *Maintenance*. Apache Iceberg documentation. https://iceberg.apache.org/docs/latest/maintenance/

[43] Apache Software Foundation. (n.d.-l). *Producer configs* (Kafka 2.8 documentation). https://kafka.apache.org/28/configuration/producer-configs

[44] Apache Software Foundation. (n.d.-m). *PyIceberg: Python API*. Apache Iceberg documentation. https://py.iceberg.apache.org/api/

[45] Apache Software Foundation. (n.d.-n). *Spark procedures*. Apache Iceberg documentation. https://iceberg.apache.org/docs/latest/spark-procedures/

[46] Apache Software Foundation. (2026). *Tasks* (Apache Airflow documentation, Version 3.3.2). https://airflow.apache.org/docs/apache-airflow/stable/core-concepts/tasks.html

[47] Aqua Security. (n.d.). *Trivy: Misconfiguration scanning*. Trivy documentation. https://trivy.dev/docs/latest/scanner/misconfiguration/config/config/

[48] Armbrust, M., Ghodsi, A., Xin, R., & Zaharia, M. (2021). Lakehouse: A new generation of open platforms that unify data warehousing and advanced analytics. In *Proceedings of the 11th Conference on Innovative Data Systems Research (CIDR 2021)*. https://www.cidrdb.org/cidr2021/papers/cidr2021_paper17.pdf

[49] Astronomer. (n.d.). *DAG writing best practices in Apache Airflow*. https://www.astronomer.io/docs/airflow/dag-best-practices

[50] Beyer, B., Jones, C., Petoff, J., & Murphy, N. R. (Eds.). (2016). *Site reliability engineering: How Google runs production systems*. O'Reilly Media. https://sre.google/sre-book/table-of-contents/

[51] Bitol. (2025a). *Open Data Contract Standard* (Version 3.1.0) [Technical standard]. Linux Foundation AI & Data. https://github.com/bitol-io/open-data-contract-standard

[52] Bitol. (2025b). *Open Data Product Standard* (Version 1.1.0) [Technical standard]. Linux Foundation AI & Data. https://bitol-io.github.io/open-data-product-standard/latest

[53] Bitol. (2025c). *Open Data Product Standard: Fundamentals and product information* (Version 1.0.0). Linux Foundation AI & Data. https://bitol-io.github.io/open-data-product-standard/v1.0.0

[54] Brooker, M. (2015, March 4). Exponential backoff and jitter. *AWS Architecture Blog*. https://aws.amazon.com/blogs/architecture/exponential-backoff-and-jitter/

[55] Campbell, B., Bradley, J., Sakimura, N., & Lodderstedt, T. (2020). *OAuth 2.0 mutual-TLS client authentication and certificate-bound access tokens* (RFC 8705). Internet Engineering Task Force. https://doi.org/10.17487/RFC8705

[56] Carbone, P., Ewen, S., Fóra, G., Haridi, S., Richter, S., & Tzoumas, K. (2017). State management in Apache Flink: Consistent stateful distributed stream processing. *Proceedings of the VLDB Endowment, 10*(12), 1718-1729. https://www.vldb.org/pvldb/vol10/p1718-carbone.pdf

[57] CloudNativePG. (n.d.). *CloudNativePG documentation*. https://cloudnative-pg.io/documentation/current/

[58] CNCF Serverless Working Group. (2022). *CloudEvents specification* (Version 1.0.2). Cloud Native Computing Foundation. https://github.com/cloudevents/spec

[59] Confluent. (n.d.-a). *Schema evolution and compatibility for Schema Registry on Confluent Platform*. Confluent documentation. https://docs.confluent.io/platform/current/schema-registry/fundamentals/schema-evolution.html

[60] Confluent. (n.d.-b). *Schema Registry Maven plugin for Confluent Platform*. Confluent documentation. https://docs.confluent.io/platform/current/schema-registry/develop/maven-plugin.html

[61] CycloneDX. (n.d.). *cyclonedx-python: Creates CycloneDX software bill of materials from Python projects and environments* [Computer software]. GitHub. https://github.com/CycloneDX/cyclonedx-python

[62] DAMA International. (2017). *DAMA-DMBOK: Data management body of knowledge* (2nd ed.). Technics Publications.

[63] Data Contract CLI contributors. (2026). *datacontract-cli* (Version 1.2.8) [Computer software]. PyPI. https://pypi.org/project/datacontract-cli

[64] Databricks. (n.d.-a). *Auto Loader FAQ*. Databricks documentation. https://docs.databricks.com/aws/en/ingestion/cloud-object-storage/auto-loader/faq

[65] Databricks. (n.d.-b). *Configure Auto Loader for production workloads*. Databricks documentation. https://docs.databricks.com/aws/en/ingestion/auto-loader/production.html

[66] Databricks. (n.d.-c). *MERGE INTO*. Databricks documentation. https://docs.databricks.com/sql/language-manual/delta-merge-into.html

[67] Databricks. (n.d.-d). *Use Delta Lake change data feed on Databricks*. Databricks documentation. https://docs.databricks.com/aws/en/delta/delta-change-data-feed

[68] DataOps Manifesto. (2017). *The DataOps manifesto*. https://dataopsmanifesto.org/en/

[69] dbt Labs. (n.d.). *Add data tests to your DAG*. dbt Developer Hub. https://docs.getdbt.com/docs/testing

[70] Debezium. (n.d.-a). *Debezium connector for PostgreSQL*. Debezium documentation. https://debezium.io/documentation/reference/connectors/postgresql

[71] Debezium. (n.d.-b). *Exactly-once delivery*. Debezium documentation. https://debezium.io/documentation/reference/configuration/eos.html

[72] Debezium. (n.d.-c). *Sending signals to a Debezium connector*. Debezium documentation. https://debezium.io/documentation/reference/configuration/signalling.html

[73] Dehghani, Z. (2022). *Data mesh: Delivering data-driven value at scale*. O'Reilly Media.

[74] Delta Lake Project. (n.d.-a). *Concurrency control*. Delta Lake documentation. https://docs.delta.io/concurrency-control/

[75] Delta Lake Project. (n.d.-b). *Delta Sharing protocol*. https://github.com/delta-io/delta-sharing/blob/main/PROTOCOL.md

[76] Delta Lake Project. (n.d.-c). *Delta transaction log protocol*. https://github.com/delta-io/delta/blob/master/PROTOCOL.md

[77] Delta Lake Project. (n.d.-d). *Table utility commands*. Delta Lake documentation. https://docs.delta.io/delta-utility/

[78] Development Seed. (n.d.). *obstore: put*. obstore documentation. https://developmentseed.org/obstore/latest/api/put

[79] DORA. (n.d.). *A history of DORA's software delivery metrics*. https://dora.dev/guides/dora-metrics/history/

[80] EDM Council. (2021). *Cloud Data Management Capabilities (CDMC) framework* (Version 1.1). EDM Council Inc. https://edmcouncil.org/frameworks/cdmc/

[81] EDM Council. (2023). *CDMC: 14 key controls & automations for managing sensitive data* [Fact sheet]. EDM Council Inc. https://edmcouncil.org/wp-content/uploads/2023/03/CDMC-14-Key-Controls-UPDATED.pdf

[82] European Parliament & Council of the European Union. (2016). *Regulation (EU) 2016/679 of 27 April 2016 on the protection of natural persons with regard to the processing of personal data and on the free movement of such data (General Data Protection Regulation)*. Official Journal of the European Union, L 119. https://eur-lex.europa.eu/eli/reg/2016/679/oj

[83] External Secrets. (n.d.). *External Secrets Operator documentation*. https://external-secrets.io/latest/

[84] Feng, R. (2026). *MinIO is dead, long live MinIO*. https://blog.vonng.com/en/db/minio-resurrect/

[85] Fielding, R., Nottingham, M., & Reschke, J. (Eds.). (2022). *HTTP semantics* (RFC 9110). Internet Engineering Task Force. https://doi.org/10.17487/RFC9110

[86] FinOps Foundation. (n.d.). *FinOps framework*. https://www.finops.org/framework/

[87] Fivetran. (n.d.). *How does Workday RaaS handle deletes when dynamic parameters are enabled?* Fivetran documentation. https://fivetran.com/docs/connectors/applications/workday-raas/troubleshooting/delete-handling-dynamic-parameters

[88] Forsgren, N., Humble, J., & Kim, G. (2018). *Accelerate: The science of lean software and DevOps: Building and scaling high performing technology organizations*. IT Revolution Press.

[89] Gamma, E., Helm, R., Johnson, R., & Vlissides, J. (1994). *Design patterns: Elements of reusable object-oriented software*. Addison-Wesley.

[90] GitHub. (n.d.-a). *Best practices for using webhooks*. GitHub Docs. https://docs.github.com/en/webhooks/using-webhooks/best-practices-for-using-webhooks

[91] GitHub. (n.d.-b). *Using artifact attestations to establish provenance for builds*. GitHub Docs. https://docs.github.com/en/actions/security-for-github-actions/using-artifact-attestations/using-artifact-attestations-to-establish-provenance-for-builds

[92] GitHub. (n.d.-c). *Workflow syntax for GitHub Actions*. GitHub Docs. https://docs.github.com/en/actions/writing-workflows/workflow-syntax-for-github-actions

[93] GitHub. (2026, July 30). *Reference same-repository actions with self-repository syntax*. GitHub Changelog. https://github.blog/changelog/2026-07-30-reference-same-repository-actions-with-self-repository-syntax

[94] Gitleaks. (n.d.). *Gitleaks: Find secrets with Gitleaks* [Computer software]. GitHub. https://github.com/gitleaks/gitleaks

[95] Google Cloud. (n.d.-a). *Alerting overview*. Cloud Monitoring documentation. https://cloud.google.com/monitoring/alerts

[96] Google Cloud. (n.d.-b). *API Gateway quickstarts*. API Gateway documentation. https://docs.cloud.google.com/api-gateway/docs/quickstarts

[97] Google Cloud. (n.d.-c). *Auto data quality overview*. Dataplex Universal Catalog documentation. https://cloud.google.com/dataplex/docs/auto-data-quality-overview

[98] Google Cloud. (n.d.-d). *Bucket Lock*. Cloud Storage documentation. https://cloud.google.com/storage/docs/bucket-lock

[99] Google Cloud. (n.d.-e). *Cloud Composer documentation*. https://cloud.google.com/composer/docs

[100] Google Cloud. (n.d.-f). *Cloud Run functions documentation*. https://cloud.google.com/functions/docs

[101] Google Cloud. (n.d.-g). *Cloud Storage documentation*. https://cloud.google.com/storage/docs

[102] Google Cloud. (n.d.-h). *Dataplex Universal Catalog documentation*. https://cloud.google.com/dataplex/docs

[103] Google Cloud. (n.d.-i). *Datastream documentation*. https://cloud.google.com/datastream/docs

[104] Google Cloud. (n.d.-j). *Handle message failures*. Pub/Sub documentation. https://cloud.google.com/pubsub/docs/handling-failures

[105] Google Cloud. (n.d.-k). *How BigLake works*. BigLake documentation. https://cloud.google.com/biglake/docs/biglake-basics

[106] Google Cloud. (n.d.-l). *Integrate with OpenLineage*. Dataplex Universal Catalog documentation. https://cloud.google.com/dataplex/docs/open-lineage

[107] Google Cloud. (n.d.-m). *Object Lifecycle Management*. Cloud Storage documentation. https://cloud.google.com/storage/docs/lifecycle

[108] Google Cloud. (n.d.-n). *Overview of the Google-Built OpenTelemetry Collector*. Google Cloud Observability documentation. https://cloud.google.com/stackdriver/docs/instrumentation/google-built-otel

[109] Google Cloud. (n.d.-o). *Private Service Connect*. Virtual Private Cloud documentation. https://cloud.google.com/vpc/docs/private-service-connect

[110] Google Cloud. (n.d.-p). *Retry strategy*. Cloud Storage documentation. https://cloud.google.com/storage/docs/retry-strategy

[111] Google Cloud. (n.d.-q). *Schema overview*. Pub/Sub documentation. https://cloud.google.com/pubsub/docs/schemas

[112] Google Cloud. (n.d.-r). *Secret Manager overview*. https://cloud.google.com/secret-manager/docs/overview

[113] Google Cloud. (n.d.-s). *Sensitive Data Protection overview*. https://cloud.google.com/sensitive-data-protection/docs/sensitive-data-protection-overview

[114] Google Cloud. (n.d.-t). *Storage Transfer Service overview*. https://cloud.google.com/storage-transfer/docs/overview

[115] Google Cloud. (n.d.-u). *Transactions and batched writes*. Firestore documentation. https://cloud.google.com/firestore/docs/manage-data/transactions

[116] Google Cloud. (n.d.-v). *Understand Dataproc key concepts*. Dataproc documentation. https://docs.cloud.google.com/dataproc/docs/overview/key-concepts

[117] Google Cloud. (n.d.-w). *What is Pub/Sub?* Pub/Sub documentation. https://cloud.google.com/pubsub/docs/pubsub_overview

[118] Google Cloud. (n.d.-x). *Workload Identity Federation*. Identity and Access Management documentation. https://cloud.google.com/iam/docs/workload-identity-federation

[119] Google GitHub Actions. (n.d.). *auth: Authenticate to Google Cloud from GitHub Actions* [Computer software]. GitHub. https://github.com/google-github-actions/auth

[120] Google. (n.d.-a). *AIP-158: Pagination*. API Improvement Proposals. https://google.aip.dev/158

[121] Google. (n.d.-b). *AIP-185: API versioning*. API Improvement Proposals. https://google.aip.dev/185

[122] Great Expectations. (n.d.). *GX overview*. GX Core documentation. https://docs.greatexpectations.io/docs/core/introduction/gx_overview

[123] Hahn, M. (2017, August 15). Evolving API pagination at Slack. *Slack Engineering*. https://slack.engineering/evolving-api-pagination-at-slack/

[124] Hardt, D. (Ed.). (2012). *The OAuth 2.0 authorization framework* (RFC 6749). Internet Engineering Task Force. https://doi.org/10.17487/RFC6749

[125] Harrer, S. (Ed.). (n.d.-a). *Data landscape for regulation*. Entropy Data. https://www.data-landscape.com/regulation.html

[126] Harrer, S. (Ed.). (n.d.-b). *DORA: Digital Operational Resilience Act*. In *Data landscape for regulation*. Entropy Data. https://www.data-landscape.com/regulation/dora/

[127] Harrer, S. (Ed.). (n.d.-c). *ISO/IEC 25012: Data quality model*. In *Data landscape for regulation*. Entropy Data. https://www.data-landscape.com/regulation/iso-25012/

[128] Harrer, S. (Ed.). (n.d.-d). *NIS2*. In *Data landscape for regulation*. Entropy Data. https://www.data-landscape.com/regulation/nis2/

[129] Harrer, S. (Ed.). (n.d.-e). *ODPS (BITOL)*. In *Data landscape*. Entropy Data. https://www.data-landscape.com/standards/odps/

[130] Harrer, S. (Ed.). (n.d.-f). *OORS: Open Observability Results Standard*. In *Data landscape*. Entropy Data. https://www.data-landscape.com/standards/oors/

[131] Harrer, S. (Ed.). (2026). *Data landscape*. Entropy Data. https://www.data-landscape.com/

[132] HashiCorp. (n.d.). *What is Vault?* Vault documentation. https://developer.hashicorp.com/vault/docs/what-is-vault

[133] Hohpe, G., & Woolf, B. (2003a). Channel adapter. In *Enterprise integration patterns*. Addison-Wesley. https://www.enterpriseintegrationpatterns.com/patterns/messaging/ChannelAdapter.html

[134] Hohpe, G., & Woolf, B. (2003b). Dead letter channel. In *Enterprise integration patterns*. Addison-Wesley. https://www.enterpriseintegrationpatterns.com/patterns/messaging/DeadLetterChannel.html

[135] Hohpe, G., & Woolf, B. (2003c). *Enterprise integration patterns: Designing, building, and deploying messaging solutions*. Addison-Wesley.

[136] Hohpe, G., & Woolf, B. (2003d). Envelope wrapper. In *Enterprise integration patterns*. Addison-Wesley. https://www.enterpriseintegrationpatterns.com/patterns/messaging/EnvelopeWrapper.html

[137] Hohpe, G., & Woolf, B. (2003e). Idempotent receiver. In *Enterprise integration patterns*. Addison-Wesley. https://www.enterpriseintegrationpatterns.com/patterns/messaging/IdempotentReceiver.html

[138] Hohpe, G., & Woolf, B. (2003f). Shared database. In *Enterprise integration patterns*. Addison-Wesley. https://www.enterpriseintegrationpatterns.com/patterns/messaging/SharedDataBaseIntegration.html

[139] Hookdeck. (2025). *Webhooks fetch before process pattern*. https://hookdeck.com/webhooks/guides/webhooks-fetch-before-process-pattern

[140] Iannella, R., & Villata, S. (Eds.). (2018). *ODRL information model 2.2* [W3C Recommendation]. World Wide Web Consortium. https://www.w3.org/TR/odrl-model/

[141] Information Commissioner's Office. (n.d.). *Right to erasure*. https://ico.org.uk/for-organisations/guide-to-dp/guide-to-the-uk-gdpr/individual-rights/right-to-erasure/

[142] International Organization for Standardization. (2008). *ISO/IEC 25012:2008 Software engineering: Software product Quality Requirements and Evaluation (SQuaRE): Data quality model*. https://www.iso.org/standard/35736.html

[143] Joint Task Force. (2020). *Security and privacy controls for information systems and organizations* (NIST Special Publication 800-53, Rev. 5). National Institute of Standards and Technology. https://doi.org/10.6028/NIST.SP.800-53r5

[144] Jones, M., & Hardt, D. (2012). *The OAuth 2.0 authorization framework: Bearer token usage* (RFC 6750). Internet Engineering Task Force. https://doi.org/10.17487/RFC6750

[145] Kanzhelev, S., McLean, M., Reitbauer, A., Drutu, B., Molnar, N., & Shkuro, Y. (Eds.). (2021, November 23). *Trace Context* [W3C Recommendation]. World Wide Web Consortium. https://www.w3.org/TR/trace-context/

[146] Keycloak. (n.d.). *Keycloak documentation*. https://www.keycloak.org/documentation

[147] Kleppmann, M. (2017). *Designing data-intensive applications: The big ideas behind reliable, scalable, and maintainable systems*. O'Reilly Media.

[148] Knublauch, H., & Kontokostas, D. (Eds.). (2017). *Shapes Constraint Language (SHACL)* [W3C Recommendation]. World Wide Web Consortium. https://www.w3.org/TR/shacl/

[149] Krawczyk, H., Bellare, M., & Canetti, R. (1997). *HMAC: Keyed-hashing for message authentication* (RFC 2104). Internet Engineering Task Force. https://doi.org/10.17487/RFC2104

[150] Kreps, J. (2013, December 16). The log: What every software engineer should know about real-time data's unifying abstraction. *LinkedIn Engineering*. https://engineering.linkedin.com/distributed-systems/log-what-every-software-engineer-should-know-about-real-time-datas-unifying

[151] Kubernetes SIGs. (n.d.-a). *kind: Kubernetes in Docker*. https://kind.sigs.k8s.io/

[152] Kubernetes SIGs. (n.d.-b). *Kustomize reference*. https://kubectl.docs.kubernetes.io/references/kustomize/

[153] Lakekeeper. (n.d.). *Lakekeeper: Apache Iceberg REST catalog* [Computer software]. GitHub. https://github.com/lakekeeper/lakekeeper

[154] Lebo, T., Sahoo, S., & McGuinness, D. (Eds.). (2013). *PROV-O: The PROV ontology* [W3C Recommendation]. World Wide Web Consortium. https://www.w3.org/TR/prov-o/

[155] Lodderstedt, T., Bradley, J., Labunets, A., & Fett, D. (2025). *Best current practice for OAuth 2.0 security* (RFC 9700). Internet Engineering Task Force. https://doi.org/10.17487/RFC9700

[156] Microsoft. (n.d.-a). *About Azure Key Vault*. Microsoft Learn. https://learn.microsoft.com/en-us/azure/key-vault/general/overview

[157] Microsoft. (n.d.-b). *Automatically apply classifications on assets in Data Map*. Microsoft Purview documentation. https://learn.microsoft.com/en-us/purview/apply-classifications

[158] Microsoft. (n.d.-c). *Azure Blob Storage lifecycle management overview*. Microsoft Learn. https://learn.microsoft.com/en-us/azure/storage/blobs/lifecycle-management-overview

[159] Microsoft. (n.d.-d). *Azure Functions overview*. Microsoft Learn. https://learn.microsoft.com/en-us/azure/azure-functions/functions-overview

[160] Microsoft. (n.d.-e). *Azure Schema Registry in Azure Event Hubs*. Microsoft Learn. https://learn.microsoft.com/en-us/azure/event-hubs/schema-registry-overview

[161] Microsoft. (n.d.-f). *Build large-scale data copy pipelines with metadata-driven approach in copy data tool*. Microsoft Learn. https://learn.microsoft.com/en-us/azure/data-factory/copy-data-tool-metadata-driven

[162] Microsoft. (n.d.-g). *Claim-Check pattern*. Azure Architecture Center. https://learn.microsoft.com/en-us/azure/architecture/patterns/claim-check

[163] Microsoft. (n.d.-h). *Copy activity in Azure Data Factory and Azure Synapse Analytics*. Microsoft Learn. https://learn.microsoft.com/en-us/azure/data-factory/copy-activity-overview

[164] Microsoft. (n.d.-i). *Enable Azure Monitor OpenTelemetry for .NET, Node.js, Python, and Java applications*. Microsoft Learn. https://learn.microsoft.com/en-us/azure/azure-monitor/app/opentelemetry-enable

[165] Microsoft. (n.d.-j). *Event Hubs features and terminology*. Azure documentation. https://docs.azure.cn/en-us/event-hubs/event-hubs-features

[166] Microsoft. (n.d.-k). *Find errors and resume jobs by using log and plan files in AzCopy*. Azure documentation. https://docs.azure.cn/en-us/storage/common/storage-use-azcopy-configure

[167] Microsoft. (n.d.-l). *Implement medallion lakehouse architecture in Microsoft Fabric*. Microsoft Learn. https://learn.microsoft.com/en-us/fabric/onelake/onelake-medallion-lakehouse-architecture

[168] Microsoft. (n.d.-m). *Incrementally load data from Azure SQL Database to Azure Blob storage using the Azure portal*. Microsoft Learn. https://learn.microsoft.com/en-us/azure/data-factory/tutorial-incremental-copy-portal

[169] Microsoft. (n.d.-n). *Integrate Apache Kafka Connect support on Azure Event Hubs with Debezium for change data capture*. Microsoft Learn. https://learn.microsoft.com/en-us/azure/event-hubs/event-hubs-kafka-connect-debezium

[170] Microsoft. (n.d.-o). *Introducing lineage tracking for Azure Databricks Unity Catalog in Microsoft Purview*. Microsoft Tech Community. https://techcommunity.microsoft.com/blog/microsoft-security-blog/introducing-lineage-tracking-for-azure-databricks-unity-catalog-in-microsoft-pur/4279185

[171] Microsoft. (n.d.-p). *Manage data quality with pipeline expectations*. Azure Databricks documentation. https://learn.microsoft.com/en-us/azure/databricks/ldp/expectations

[172] Microsoft. (n.d.-q). *Overview of immutable storage for blob data*. Microsoft Learn. https://learn.microsoft.com/en-us/azure/storage/blobs/immutable-storage-overview

[173] Microsoft. (n.d.-r). *Overview of Service Bus dead-letter queues*. Microsoft Learn. https://learn.microsoft.com/en-us/azure/service-bus-messaging/service-bus-dead-letter-queues

[174] Microsoft. (n.d.-s). *Pipeline execution and triggers in Azure Data Factory or Azure Synapse Analytics*. Microsoft Learn. https://learn.microsoft.com/en-us/azure/data-factory/concepts-pipeline-execution-triggers

[175] Microsoft. (n.d.-t). *Presidio: Data protection and de-identification SDK*. https://microsoft.github.io/presidio/

[176] Microsoft. (n.d.-u). *Transactions and optimistic concurrency control*. Azure Cosmos DB documentation. https://docs.azure.cn/en-us/cosmos-db/database-transactions-optimistic-concurrency

[177] Microsoft. (n.d.-v). *Unified Catalog*. Microsoft Purview documentation. https://learn.microsoft.com/en-us/purview/unified-catalog

[178] Microsoft. (n.d.-w). *What are Azure Monitor alerts?* Microsoft Learn. https://learn.microsoft.com/en-us/azure/azure-monitor/alerts/alerts-overview

[179] Microsoft. (n.d.-x). *What are managed identities for Azure resources?* Microsoft Learn. https://learn.microsoft.com/en-us/entra/identity/managed-identities-azure-resources/overview

[180] Microsoft. (n.d.-y). *What is Azure API Management?* Microsoft Learn. https://learn.microsoft.com/en-us/azure/api-management/api-management-key-concepts

[181] Microsoft. (n.d.-z). *What is Azure Event Hubs for Apache Kafka?* Microsoft Learn. https://learn.microsoft.com/en-us/azure/event-hubs/azure-event-hubs-apache-kafka-overview

[182] Microsoft. (n.d.-{). *What is Azure Private Link?* Microsoft Learn. https://learn.microsoft.com/en-us/azure/private-link/private-link-overview

[183] Microsoft. (n.d.-|). *What is Unity Catalog?* Azure Databricks documentation. https://learn.microsoft.com/en-us/azure/databricks/data-governance/unity-catalog/

[184] Microsoft. (2024). *Use Azure Data Factory to migrate data from Amazon S3 to Azure Storage*. Microsoft Learn. https://learn.microsoft.com/en-us/azure/data-factory/data-migration-guidance-s3-azure-storage

[185] Microsoft. (2025). *Allocation* (FinOps Framework). Microsoft Learn. https://learn.microsoft.com/en-us/cloud-computing/finops/framework/understand/allocation

[186] Microsoft. (2026). *Best practices for using Azure Data Lake Storage*. Microsoft Learn. https://learn.microsoft.com/en-us/azure/storage/blobs/data-lake-storage-best-practices

[187] MinIO. (n.d.). *Object locking and immutability*. MinIO documentation. https://docs.min.io/community/minio-object-store/administration/object-management/object-retention.html

[188] Moffatt, R. (2019, March 13). *Kafka Connect deep dive: Error handling and dead letter queues*. Confluent. https://www.confluent.io/blog/kafka-connect-deep-dive-error-handling-dead-letter-queues/

[189] National Institute of Standards and Technology. (2015). *Secure hash standard (SHS)* (FIPS PUB 180-4). https://doi.org/10.6028/NIST.FIPS.180-4

[190] National Telecommunications and Information Administration. (2021, July 12). *The minimum elements for a software bill of materials (SBOM)*. https://www.ntia.gov/report/2021/minimum-elements-software-bill-materials-sbom

[191] Nottingham, M., & Fielding, R. (2012). *Additional HTTP status codes* (RFC 6585). Internet Engineering Task Force. https://doi.org/10.17487/RFC6585

[192] Open Policy Agent. (n.d.-a). *Introduction*. Open Policy Agent documentation. https://www.openpolicyagent.org/docs/latest/

[193] Open Policy Agent. (n.d.-b). *Policy testing*. Open Policy Agent documentation. https://www.openpolicyagent.org/docs/latest/policy-testing/

[194] Open Source Security Foundation. (n.d.). *SLSA specification* (Version 1.2). https://slsa.dev/spec/v1.2/

[195] OpenAPI Initiative. (2021). *OpenAPI specification* (Version 3.1.0). https://spec.openapis.org/oas/v3.1.0

[196] OpenLineage. (n.d.-a). *Data quality assertions facet*. LF AI & Data Foundation. https://openlineage.io/docs/spec/facets/dataset-facets/data_quality_assertions

[197] OpenLineage. (n.d.-b). *OpenLineage object model*. LF AI & Data Foundation. https://openlineage.io/docs/spec/object-model

[198] OpenMetadata. (n.d.-a). *Getting started*. OpenMetadata documentation. https://docs.open-metadata.org/v1.12.x/quick-start/getting-started

[199] OpenMetadata. (n.d.-b). *Metadata standard*. OpenMetadata documentation. https://docs.open-metadata.org/latest/main-concepts/metadata-standard

[200] OpenMetadata. (n.d.-c). *OpenLineage* (OpenMetadata 2.0 documentation). https://docs.open-metadata.org/v2.0.x/how-to-guides/data-lineage/openlineage

[201] OpenTelemetry Authors. (n.d.-a). *Collector*. OpenTelemetry documentation. https://opentelemetry.io/docs/collector/

[202] OpenTelemetry Authors. (n.d.-b). *Context propagation*. OpenTelemetry documentation. https://opentelemetry.io/docs/concepts/context-propagation/

[203] OpenTelemetry Authors. (n.d.-c). *OpenTelemetry specification*. Cloud Native Computing Foundation. https://opentelemetry.io/docs/specs/otel/

[204] OWASP Foundation. (n.d.-a). *File upload cheat sheet*. OWASP Cheat Sheet Series. https://cheatsheetseries.owasp.org/cheatsheets/File_Upload_Cheat_Sheet.html

[205] OWASP Foundation. (n.d.-b). *Logging cheat sheet*. OWASP Cheat Sheet Series. https://cheatsheetseries.owasp.org/cheatsheets/Logging_Cheat_Sheet.html

[206] OWASP Foundation. (n.d.-c). *Secrets management cheat sheet*. OWASP Cheat Sheet Series. https://cheatsheetseries.owasp.org/cheatsheets/Secrets_Management_Cheat_Sheet.html

[207] Parnas, D. L. (1972). On the criteria to be used in decomposing systems into modules. *Communications of the ACM, 15*(12), 1053-1058. https://doi.org/10.1145/361598.361623

[208] PostgreSQL Global Development Group. (n.d.-a). *Log-shipping standby servers: Replication slots*. PostgreSQL documentation. https://www.postgresql.org/docs/current/warm-standby.html#STREAMING-REPLICATION-SLOTS

[209] PostgreSQL Global Development Group. (n.d.-b). *pg_replication_slots* (PostgreSQL 13 documentation). https://www.postgresql.org/docs/13/view-pg-replication-slots.html

[210] PostgreSQL Global Development Group. (n.d.-c). *Transactions* (PostgreSQL 18 documentation). https://www.postgresql.org/docs/18/tutorial-transactions.html

[211] Preston-Werner, T. (n.d.). *Semantic versioning 2.0.0*. https://semver.org/spec/v2.0.0.html

[212] Project Nessie. (n.d.). *Project Nessie: Transactional catalog for data lakes with Git-like semantics*. https://projectnessie.org/

[213] Prometheus Authors. (n.d.). *Alertmanager configuration*. Prometheus documentation. https://prometheus.io/docs/alerting/latest/configuration/

[214] PyCQA. (n.d.). *Bandit documentation*. https://bandit.readthedocs.io/

[215] Python Packaging Authority. (n.d.). *pip-audit* [Computer software]. GitHub. https://github.com/pypa/pip-audit

[216] Reis, J., & Housley, M. (2022). *Fundamentals of data engineering: Plan and build robust data systems*. O'Reilly Media.

[217] Richardson, C. (n.d.). *Pattern: Transactional outbox*. Microservices.io. https://microservices.io/patterns/data/transactional-outbox.html

[218] Rose, S., Borchert, O., Mitchell, S., & Connelly, S. (2020). *Zero trust architecture* (NIST Special Publication 800-207). National Institute of Standards and Technology. https://doi.org/10.6028/NIST.SP.800-207

[219] Sanders, C. (2026, April 7). *Principles of mechanical sympathy*. martinfowler.com. https://martinfowler.com/articles/mechanical-sympathy-principles.html

[220] Sato, D. (2014, May 13). *ParallelChange*. martinfowler.com. https://martinfowler.com/bliki/ParallelChange.html

[221] Slack. (n.d.). *Verifying requests from Slack*. Slack developer documentation. https://docs.slack.dev/authentication/verifying-requests-from-slack

[222] Snowflake. (n.d.). *Loading data*. Snowflake documentation. https://docs.snowflake.com/en/user-guide/data-load-considerations-load

[223] Sodt, R., & Maravić, I. (2018). Data processing pipelines. In B. Beyer, N. R. Murphy, D. K. Rensin, K. Kawahara, & S. Thorne (Eds.), *The site reliability workbook* (Chapter 13). O'Reilly Media. https://sre.google/workbook/data-processing/

[224] Souppaya, M., Scarfone, K., & Dodson, D. (2022). *Secure software development framework (SSDF) version 1.1: Recommendations for mitigating the risk of software vulnerabilities* (NIST Special Publication 800-218). National Institute of Standards and Technology. https://doi.org/10.6028/NIST.SP.800-218

[225] Strimzi. (n.d.). *Strimzi documentation*. https://strimzi.io/documentation/

[226] Tanaka, T., Hikita, S., & Sekiyama, N. (2024, December 9). Build Write-Audit-Publish pattern with Apache Iceberg branching and AWS Glue Data Quality. *AWS Big Data Blog*. https://aws.amazon.com/blogs/big-data/build-write-audit-publish-pattern-with-apache-iceberg-branching-and-aws-glue-data-quality

[227] Thurgood, S. (2018). Example error budget policy. In B. Beyer, N. R. Murphy, D. K. Rensin, K. Kawahara, & S. Thorne (Eds.), *The site reliability workbook* (Appendix B). O'Reilly Media. https://sre.google/workbook/error-budget-policy/

[228] Thurgood, S., Frame, J., Lenton, A., Quinito, C., Tolchanov, A., & Trdin, N. (2018). Alerting on SLOs. In B. Beyer, N. R. Murphy, D. K. Rensin, K. Kawahara, & S. Thorne (Eds.), *The site reliability workbook* (Chapter 5). O'Reilly Media. https://sre.google/workbook/alerting-on-slos/

[229] W3C Data Privacy Vocabularies and Controls Community Group. (2026). *Data Privacy Vocabulary (DPV)* (Version 2.3). https://w3c-cg.github.io/dpv/

[230] Wiggins, A. (n.d.-a). *III. Config*. The Twelve-Factor App. https://12factor.net/config

[231] Wiggins, A. (n.d.-b). *V. Build, release, run*. The Twelve-Factor App. https://12factor.net/build-release-run

[232] World Wide Web Consortium. (2024). *Data Catalog Vocabulary (DCAT): Version 3* [W3C Recommendation]. https://www.w3.org/TR/vocab-dcat-3/

[233] zizmor. (n.d.). *zizmor: Static analysis for GitHub Actions*. https://docs.zizmor.sh/
