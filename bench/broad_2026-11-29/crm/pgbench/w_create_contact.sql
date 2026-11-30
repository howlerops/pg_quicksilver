\set an random_zipfian(1, :NACC, 1.1)
\set fn random(1, 1000000)
WITH acc AS (
  SELECT pk.id AS account_id, a.owner_id
  FROM crm.pick_accounts pk JOIN crm.accounts a ON a.id = pk.id
  WHERE pk.n = :an
), ins AS (
  INSERT INTO crm.contacts (id, account_id, owner_id, first_name, last_name, email, phone, title, lifecycle_stage,
                            lead_score, last_contacted_at, unsubscribed, custom, created_at, updated_at)
  SELECT gen_random_uuid(), acc.account_id, acc.owner_id, 'Pgbench', 'Contact' || :fn,
         'pgb' || :fn || '@contacts.example.test', '+1555' || lpad(CAST(:fn AS text), 6, '0'), 'Buyer', 'lead',
         0, NULL, false, jsonb_build_object('source', 'pgbench'), now(), now()
  FROM acc
  RETURNING id
)
INSERT INTO crm.pick_contacts (n, id)
SELECT nextval('crm.pick_contacts_n_seq'), id FROM ins;
