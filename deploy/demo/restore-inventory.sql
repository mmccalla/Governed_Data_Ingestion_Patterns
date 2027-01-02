-- One statement, one MVCC snapshot. Hash every persistent field, and preserve
-- multiplicity. In particular a committed release's committed_at is material.
select jsonb_build_object(
  'release', (select coalesce(jsonb_agg(d order by d),'[]'::jsonb)
              from (select encode(sha256(convert_to(to_jsonb(r)::text,'UTF8')),'hex') d from govingest_release r) s),
  'evidence_head', (select coalesce(jsonb_agg(d order by d),'[]'::jsonb)
                    from (select encode(sha256(convert_to(to_jsonb(r)::text,'UTF8')),'hex') d from govingest_evidence_head r) s),
  'position', (select coalesce(jsonb_agg(d order by d),'[]'::jsonb)
               from (select encode(sha256(convert_to(to_jsonb(r)::text,'UTF8')),'hex') d from govingest_position r) s),
  'held_key', (select coalesce(jsonb_agg(d order by d),'[]'::jsonb)
               from (select encode(sha256(convert_to(to_jsonb(r)::text,'UTF8')),'hex') d from govingest_held_key r) s),
  'erasure_key', (select coalesce(jsonb_agg(d order by d),'[]'::jsonb)
                  from (select encode(sha256(convert_to(to_jsonb(r)::text,'UTF8')),'hex') d from govingest_erasure_key r) s),
  'erasure_work', (select coalesce(jsonb_agg(d order by d),'[]'::jsonb)
                   from (select encode(sha256(convert_to(to_jsonb(r)::text,'UTF8')),'hex') d from govingest_erasure_work r) s),
  'cdc_head', (select coalesce(jsonb_agg(d order by d),'[]'::jsonb)
               from (select encode(sha256(convert_to(to_jsonb(r)::text,'UTF8')),'hex') d from govingest_cdc_head r) s),
  'evidence_pending', (select coalesce(jsonb_agg(d order by d),'[]'::jsonb)
                      from (select encode(sha256(convert_to(to_jsonb(r)::text,'UTF8')),'hex') d from govingest_evidence_pending r) s),
  'committed_count', (select count(*) from govingest_release where state='committed'),
  'head_count', (select count(*) from govingest_evidence_head)) as inventory
