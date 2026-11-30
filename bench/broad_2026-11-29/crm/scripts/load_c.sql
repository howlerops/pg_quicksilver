-- load part C: stage history (600,000), tags (500), account_tags (about 400,000 attempted), secondary indexes, ANALYZE.
\set ON_ERROR_STOP on
SET synchronous_commit = off;
SET maintenance_work_mem = '512MB';

WITH base AS MATERIALIZED (
  SELECT 1 + floor(random() * 300000)::int AS pn,
         1 + floor(random() * 6)::int AS k,
         random() AS r
  FROM generate_series(1, 600000) g
)
INSERT INTO crm.opportunity_stage_history (opportunity_id, from_stage, to_stage, changed_by, changed_at)
SELECT o.id,
  (ARRAY['Prospecting','Qualification','Needs Analysis','Proposal','Negotiation','Closed Won'])[b.k],
  (ARRAY['Qualification','Needs Analysis','Proposal','Negotiation','Closed Won','Closed Lost'])[b.k],
  o.owner_id,
  o.created_at + b.r * (now() - o.created_at)
FROM base b
JOIN crm.pick_opportunities po ON po.n = b.pn
JOIN crm.opportunities o ON o.id = po.id;

INSERT INTO crm.tags (name) SELECT 'tag-' || g FROM generate_series(1, 500) g;
CREATE TABLE crm.pick_tags (n integer PRIMARY KEY, id uuid NOT NULL);
INSERT INTO crm.pick_tags SELECT row_number() OVER (ORDER BY name), id FROM crm.tags;

WITH base AS MATERIALIZED (
  SELECT crm.skew_pick(200000, 3.0) AS an, 1 + floor(random() * 500)::int AS tn
  FROM generate_series(1, 400000) g
)
INSERT INTO crm.account_tags (account_id, tag_id)
SELECT pa.id, pt.id
FROM base b
JOIN crm.pick_accounts pa ON pa.n = b.an
JOIN crm.pick_tags pt ON pt.n = b.tn
ON CONFLICT (account_id, tag_id) DO NOTHING;

-- secondary indexes a CRM would have (built after the load)
CREATE INDEX accounts_owner_idx ON crm.accounts (owner_id);
CREATE INDEX accounts_updated_idx ON crm.accounts (updated_at);
CREATE INDEX contacts_account_idx ON crm.contacts (account_id);
CREATE INDEX contacts_owner_idx ON crm.contacts (owner_id);
CREATE INDEX contacts_email_idx ON crm.contacts (email);
CREATE INDEX contacts_updated_idx ON crm.contacts (updated_at);
CREATE INDEX contacts_last_contacted_idx ON crm.contacts (last_contacted_at);
CREATE INDEX opps_account_idx ON crm.opportunities (account_id);
CREATE INDEX opps_owner_idx ON crm.opportunities (owner_id);
CREATE INDEX opps_stage_idx ON crm.opportunities (stage);
CREATE INDEX opps_updated_idx ON crm.opportunities (updated_at);
CREATE INDEX activities_account_created_idx ON crm.activities (account_id, created_at);
CREATE INDEX activities_contact_idx ON crm.activities (contact_id);
CREATE INDEX activities_opp_idx ON crm.activities (opportunity_id);
CREATE INDEX activities_owner_due_open_idx ON crm.activities (owner_id, due_at) WHERE completed_at IS NULL;
CREATE INDEX activities_due_idx ON crm.activities (due_at);
CREATE INDEX activities_created_idx ON crm.activities (created_at);
CREATE INDEX history_opp_idx ON crm.opportunity_stage_history (opportunity_id);
CREATE INDEX history_changed_idx ON crm.opportunity_stage_history (changed_at);
CREATE INDEX account_tags_tag_idx ON crm.account_tags (tag_id);

ANALYZE;
