\set cn random_zipfian(1, :NCON, 1.1)
BEGIN;
WITH c AS (
  SELECT pk.id AS contact_id, k.account_id, k.owner_id
  FROM crm.pick_contacts pk JOIN crm.contacts k ON k.id = pk.id
  WHERE pk.n = :cn
), ins AS (
  INSERT INTO crm.activities (id, account_id, contact_id, opportunity_id, owner_id, type, subject, body, due_at, completed_at, created_at, updated_at)
  SELECT gen_random_uuid(), c.account_id, c.contact_id, NULL, c.owner_id, 'call', 'Logged call',
         'Logged from the call console after the conversation', now() + interval '3 days', NULL, now(), now()
  FROM c
  RETURNING account_id, contact_id
), upc AS (
  UPDATE crm.contacts SET last_contacted_at = now(), updated_at = now()
  WHERE id IN (SELECT contact_id FROM ins)
)
UPDATE crm.accounts SET updated_at = now()
WHERE id IN (SELECT account_id FROM ins);
END;
