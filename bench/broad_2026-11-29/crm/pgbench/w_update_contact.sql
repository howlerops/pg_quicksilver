\set cn random_zipfian(1, :NCON, 1.1)
\set ls random(0, 100)
\set lc random(1, 6)
UPDATE crm.contacts
SET lead_score = :ls,
    lifecycle_stage = (ARRAY['subscriber','lead','mql','sql','opportunity','customer'])[:lc],
    custom = jsonb_set(custom, '{last_campaign}', to_jsonb(CAST('camp_' || :lc AS text))),
    updated_at = now()
WHERE id = (SELECT pk.id FROM crm.pick_contacts pk WHERE pk.n = :cn);
