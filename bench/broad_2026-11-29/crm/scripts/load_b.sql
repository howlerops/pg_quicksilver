-- load part B: activities, 3,000,000 rows, in six chunks of 500,000 (one commit each). Each activity belongs to a skewed
-- contact and takes that contact's account and owner. About 35% also link the account's first opportunity (hash join).
\set ON_ERROR_STOP on
SET synchronous_commit = off;
SET maintenance_work_mem = '512MB';

CREATE TEMP TABLE first_opp ON COMMIT PRESERVE ROWS AS
  SELECT DISTINCT ON (account_id) account_id, id AS opp_id FROM crm.opportunities ORDER BY account_id, created_at;
CREATE INDEX ON first_opp (account_id);
ANALYZE first_opp;

WITH base AS MATERIALIZED (
  SELECT g,
         crm.skew_pick(600000, 2.5) AS cn,
         now() - random() * interval '3 years' AS created_at,
         random() AS r_opp,
         1 + floor(random() * 5)::int AS typ,
         50 + floor(random() * 351)::int AS blen,
         random() * 28 - 14 AS due_days,
         random() AS r_done,
         md5(random()::text) AS tag
  FROM generate_series(1, 500000) g
)
INSERT INTO crm.activities (id, account_id, contact_id, opportunity_id, owner_id, type, subject, body,
  due_at, completed_at, created_at, updated_at)
SELECT gen_random_uuid(),
  c.account_id,
  c.id,
  CASE WHEN b.r_opp < 0.35 THEN fo.opp_id END,
  c.owner_id,
  (ARRAY['call','email','meeting','task','note'])[b.typ],
  (ARRAY['Call','Email','Meeting','Task','Note'])[b.typ] || ' ' || left(b.tag, 8),
  left(repeat('Discussed next steps, pricing questions and the rollout timeline with the buyer. ', 8), b.blen),
  b.created_at + b.due_days * interval '1 day',
  CASE WHEN b.r_done < 0.6 THEN b.created_at + (b.r_done / 0.6) * (now() - b.created_at) END,
  b.created_at,
  COALESCE(CASE WHEN b.r_done < 0.6 THEN b.created_at + (b.r_done / 0.6) * (now() - b.created_at) END,
           b.created_at + b.r_opp * (now() - b.created_at))
FROM base b
JOIN crm.pick_contacts pc ON pc.n = b.cn
JOIN crm.contacts c ON c.id = pc.id
LEFT JOIN first_opp fo ON fo.account_id = c.account_id;

WITH base AS MATERIALIZED (
  SELECT g,
         crm.skew_pick(600000, 2.5) AS cn,
         now() - random() * interval '3 years' AS created_at,
         random() AS r_opp,
         1 + floor(random() * 5)::int AS typ,
         50 + floor(random() * 351)::int AS blen,
         random() * 28 - 14 AS due_days,
         random() AS r_done,
         md5(random()::text) AS tag
  FROM generate_series(500001, 1000000) g
)
INSERT INTO crm.activities (id, account_id, contact_id, opportunity_id, owner_id, type, subject, body,
  due_at, completed_at, created_at, updated_at)
SELECT gen_random_uuid(),
  c.account_id,
  c.id,
  CASE WHEN b.r_opp < 0.35 THEN fo.opp_id END,
  c.owner_id,
  (ARRAY['call','email','meeting','task','note'])[b.typ],
  (ARRAY['Call','Email','Meeting','Task','Note'])[b.typ] || ' ' || left(b.tag, 8),
  left(repeat('Discussed next steps, pricing questions and the rollout timeline with the buyer. ', 8), b.blen),
  b.created_at + b.due_days * interval '1 day',
  CASE WHEN b.r_done < 0.6 THEN b.created_at + (b.r_done / 0.6) * (now() - b.created_at) END,
  b.created_at,
  COALESCE(CASE WHEN b.r_done < 0.6 THEN b.created_at + (b.r_done / 0.6) * (now() - b.created_at) END,
           b.created_at + b.r_opp * (now() - b.created_at))
FROM base b
JOIN crm.pick_contacts pc ON pc.n = b.cn
JOIN crm.contacts c ON c.id = pc.id
LEFT JOIN first_opp fo ON fo.account_id = c.account_id;

WITH base AS MATERIALIZED (
  SELECT g,
         crm.skew_pick(600000, 2.5) AS cn,
         now() - random() * interval '3 years' AS created_at,
         random() AS r_opp,
         1 + floor(random() * 5)::int AS typ,
         50 + floor(random() * 351)::int AS blen,
         random() * 28 - 14 AS due_days,
         random() AS r_done,
         md5(random()::text) AS tag
  FROM generate_series(1000001, 1500000) g
)
INSERT INTO crm.activities (id, account_id, contact_id, opportunity_id, owner_id, type, subject, body,
  due_at, completed_at, created_at, updated_at)
SELECT gen_random_uuid(),
  c.account_id,
  c.id,
  CASE WHEN b.r_opp < 0.35 THEN fo.opp_id END,
  c.owner_id,
  (ARRAY['call','email','meeting','task','note'])[b.typ],
  (ARRAY['Call','Email','Meeting','Task','Note'])[b.typ] || ' ' || left(b.tag, 8),
  left(repeat('Discussed next steps, pricing questions and the rollout timeline with the buyer. ', 8), b.blen),
  b.created_at + b.due_days * interval '1 day',
  CASE WHEN b.r_done < 0.6 THEN b.created_at + (b.r_done / 0.6) * (now() - b.created_at) END,
  b.created_at,
  COALESCE(CASE WHEN b.r_done < 0.6 THEN b.created_at + (b.r_done / 0.6) * (now() - b.created_at) END,
           b.created_at + b.r_opp * (now() - b.created_at))
FROM base b
JOIN crm.pick_contacts pc ON pc.n = b.cn
JOIN crm.contacts c ON c.id = pc.id
LEFT JOIN first_opp fo ON fo.account_id = c.account_id;

WITH base AS MATERIALIZED (
  SELECT g,
         crm.skew_pick(600000, 2.5) AS cn,
         now() - random() * interval '3 years' AS created_at,
         random() AS r_opp,
         1 + floor(random() * 5)::int AS typ,
         50 + floor(random() * 351)::int AS blen,
         random() * 28 - 14 AS due_days,
         random() AS r_done,
         md5(random()::text) AS tag
  FROM generate_series(1500001, 2000000) g
)
INSERT INTO crm.activities (id, account_id, contact_id, opportunity_id, owner_id, type, subject, body,
  due_at, completed_at, created_at, updated_at)
SELECT gen_random_uuid(),
  c.account_id,
  c.id,
  CASE WHEN b.r_opp < 0.35 THEN fo.opp_id END,
  c.owner_id,
  (ARRAY['call','email','meeting','task','note'])[b.typ],
  (ARRAY['Call','Email','Meeting','Task','Note'])[b.typ] || ' ' || left(b.tag, 8),
  left(repeat('Discussed next steps, pricing questions and the rollout timeline with the buyer. ', 8), b.blen),
  b.created_at + b.due_days * interval '1 day',
  CASE WHEN b.r_done < 0.6 THEN b.created_at + (b.r_done / 0.6) * (now() - b.created_at) END,
  b.created_at,
  COALESCE(CASE WHEN b.r_done < 0.6 THEN b.created_at + (b.r_done / 0.6) * (now() - b.created_at) END,
           b.created_at + b.r_opp * (now() - b.created_at))
FROM base b
JOIN crm.pick_contacts pc ON pc.n = b.cn
JOIN crm.contacts c ON c.id = pc.id
LEFT JOIN first_opp fo ON fo.account_id = c.account_id;

WITH base AS MATERIALIZED (
  SELECT g,
         crm.skew_pick(600000, 2.5) AS cn,
         now() - random() * interval '3 years' AS created_at,
         random() AS r_opp,
         1 + floor(random() * 5)::int AS typ,
         50 + floor(random() * 351)::int AS blen,
         random() * 28 - 14 AS due_days,
         random() AS r_done,
         md5(random()::text) AS tag
  FROM generate_series(2000001, 2500000) g
)
INSERT INTO crm.activities (id, account_id, contact_id, opportunity_id, owner_id, type, subject, body,
  due_at, completed_at, created_at, updated_at)
SELECT gen_random_uuid(),
  c.account_id,
  c.id,
  CASE WHEN b.r_opp < 0.35 THEN fo.opp_id END,
  c.owner_id,
  (ARRAY['call','email','meeting','task','note'])[b.typ],
  (ARRAY['Call','Email','Meeting','Task','Note'])[b.typ] || ' ' || left(b.tag, 8),
  left(repeat('Discussed next steps, pricing questions and the rollout timeline with the buyer. ', 8), b.blen),
  b.created_at + b.due_days * interval '1 day',
  CASE WHEN b.r_done < 0.6 THEN b.created_at + (b.r_done / 0.6) * (now() - b.created_at) END,
  b.created_at,
  COALESCE(CASE WHEN b.r_done < 0.6 THEN b.created_at + (b.r_done / 0.6) * (now() - b.created_at) END,
           b.created_at + b.r_opp * (now() - b.created_at))
FROM base b
JOIN crm.pick_contacts pc ON pc.n = b.cn
JOIN crm.contacts c ON c.id = pc.id
LEFT JOIN first_opp fo ON fo.account_id = c.account_id;

WITH base AS MATERIALIZED (
  SELECT g,
         crm.skew_pick(600000, 2.5) AS cn,
         now() - random() * interval '3 years' AS created_at,
         random() AS r_opp,
         1 + floor(random() * 5)::int AS typ,
         50 + floor(random() * 351)::int AS blen,
         random() * 28 - 14 AS due_days,
         random() AS r_done,
         md5(random()::text) AS tag
  FROM generate_series(2500001, 3000000) g
)
INSERT INTO crm.activities (id, account_id, contact_id, opportunity_id, owner_id, type, subject, body,
  due_at, completed_at, created_at, updated_at)
SELECT gen_random_uuid(),
  c.account_id,
  c.id,
  CASE WHEN b.r_opp < 0.35 THEN fo.opp_id END,
  c.owner_id,
  (ARRAY['call','email','meeting','task','note'])[b.typ],
  (ARRAY['Call','Email','Meeting','Task','Note'])[b.typ] || ' ' || left(b.tag, 8),
  left(repeat('Discussed next steps, pricing questions and the rollout timeline with the buyer. ', 8), b.blen),
  b.created_at + b.due_days * interval '1 day',
  CASE WHEN b.r_done < 0.6 THEN b.created_at + (b.r_done / 0.6) * (now() - b.created_at) END,
  b.created_at,
  COALESCE(CASE WHEN b.r_done < 0.6 THEN b.created_at + (b.r_done / 0.6) * (now() - b.created_at) END,
           b.created_at + b.r_opp * (now() - b.created_at))
FROM base b
JOIN crm.pick_contacts pc ON pc.n = b.cn
JOIN crm.contacts c ON c.id = pc.id
LEFT JOIN first_opp fo ON fo.account_id = c.account_id;

CREATE TABLE crm.pick_activities (n integer PRIMARY KEY, id uuid NOT NULL);
INSERT INTO crm.pick_activities SELECT row_number() OVER (ORDER BY created_at, id), id FROM crm.activities;
ANALYZE crm.activities;
