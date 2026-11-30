-- load part A: users, accounts, contacts, opportunities (+ their pick_ helpers). Created timestamps span the last 3 years.
\set ON_ERROR_STOP on
SET synchronous_commit = off;
SET maintenance_work_mem = '512MB';

INSERT INTO crm.users (email, name, role, team, created_at)
SELECT 'user' || g || '@crm.example.test',
       (ARRAY['Avery','Blake','Casey','Dana','Eli','Frankie','Gray','Harper','Jordan','Kai'])[1 + g % 10]
         || ' ' || (ARRAY['Adams','Brooks','Chen','Diaz','Evans','Foster','Garcia','Hughes','Ito','Jones'])[1 + (g * 7) % 10],
       CASE WHEN g % 20 = 0 THEN 'admin' WHEN g % 8 = 0 THEN 'manager' ELSE 'rep' END,
       (ARRAY['Enterprise','Mid-Market','SMB','Partner','Success'])[1 + g % 5],
       now() - random() * interval '3 years'
FROM generate_series(1, 200) g;

CREATE TABLE crm.pick_users (n integer PRIMARY KEY, id uuid NOT NULL);
INSERT INTO crm.pick_users SELECT row_number() OVER (ORDER BY created_at, id), id FROM crm.users;

-- accounts: 200,000; owners skewed (a few reps own many accounts)
WITH base AS MATERIALIZED (
  SELECT g, crm.skew_pick(200, 2.0) AS own, now() - random() * interval '3 years' AS created_at
  FROM generate_series(1, 200000) g
)
INSERT INTO crm.accounts (id, owner_id, name, industry, tier, region, employee_count, annual_revenue, status, custom,
  website, phone, billing_street, billing_city, billing_state, billing_country, postal_code, description,
  founded_year, fiscal_year_end, parent_account_id, is_partner, is_customer, do_not_call, last_activity_at,
  renewal_date, nps_score, health_score, source, created_at, updated_at)
SELECT gen_random_uuid(),
  pu.id,
  'Account ' || b.g || ' ' || (ARRAY['Holdings','Systems','Labs','Logistics','Partners','Group','Health','Foods','Energy','Media'])[1 + b.g % 10],
  (ARRAY['Software','Manufacturing','Healthcare','Financial Services','Retail','Logistics','Energy','Media','Education','Public Sector'])[1 + floor(random() * 10)::int],
  (ARRAY['Enterprise','Mid-Market','SMB','Startup'])[1 + floor(random() * 4)::int],
  (ARRAY['NA-East','NA-West','EMEA','APAC','LATAM'])[1 + floor(random() * 5)::int],
  (10 + floor(power(random(), 2) * 20000))::int,
  round((50000 + power(random(), 2) * 200000000)::numeric, 2),
  (ARRAY['active','active','active','prospect','churned'])[1 + floor(random() * 5)::int],
  jsonb_build_object('segment', (ARRAY['core','growth','strategic'])[1 + floor(random() * 3)::int],
    'csm', 'csm-' || floor(random() * 30)::int, 'billing_cycle', (ARRAY['monthly','annual','quarterly'])[1 + floor(random() * 3)::int],
    'health_flag', random() < 0.1, 'referral', random() < 0.2, 'legacy_id', b.g, 'last_review', to_char(now() - random() * interval '200 days', 'YYYY-MM-DD')),
  'https://www.account' || b.g || '.example.test',
  '+1555' || lpad((b.g % 10000)::text, 4, '0') || lpad((b.g % 997)::text, 3, '0'),
  (floor(random() * 9000) + 100)::int || ' Main Street',
  (ARRAY['Springfield','Riverton','Lakeside','Fairview','Oakdale','Millbrook'])[1 + floor(random() * 6)::int],
  (ARRAY['CA','NY','TX','WA','IL','MA','CO'])[1 + floor(random() * 7)::int],
  (ARRAY['US','US','US','CA','GB','DE','AU'])[1 + floor(random() * 7)::int],
  lpad((floor(random() * 99999))::int::text, 5, '0'),
  left(repeat('Account profile: revenue mix, buying committee, renewal history and current integration footprint. ', 6), 200 + floor(random() * 400)::int),
  (1950 + floor(random() * 70))::int,
  (date '2026-01-01' + (floor(random() * 365))::int),
  NULL,
  random() < 0.15, random() < 0.6, random() < 0.05,
  b.created_at + random() * (now() - b.created_at),
  (now() + random() * interval '365 days')::date,
  (floor(random() * 11))::int,
  (floor(random() * 101))::int,
  (ARRAY['web','referral','event','partner','outbound'])[1 + floor(random() * 5)::int],
  b.created_at,
  b.created_at + random() * (now() - b.created_at)
FROM base b
JOIN crm.pick_users pu ON pu.n = b.own;

CREATE TABLE crm.pick_accounts (n integer PRIMARY KEY, id uuid NOT NULL);
INSERT INTO crm.pick_accounts SELECT row_number() OVER (ORDER BY created_at, id), id FROM crm.accounts;

-- contacts: 600,000; accounts skewed so some accounts hold thousands of contacts
WITH base AS MATERIALIZED (
  SELECT g, crm.skew_pick(200000, 3.0) AS an, crm.skew_pick(200, 2.0) AS own, now() - random() * interval '3 years' AS created_at
  FROM generate_series(1, 600000) g
)
INSERT INTO crm.contacts (id, account_id, owner_id, first_name, last_name, email, phone, title, lifecycle_stage, lead_score,
  last_contacted_at, unsubscribed, custom, mobile_phone, department, linkedin_url, city, state, country, birthday,
  lead_source, do_not_email, mailing_street, created_at, updated_at)
SELECT gen_random_uuid(), pa.id, pu.id,
  (ARRAY['Alex','Sam','Priya','Mateo','Lena','Omar','Yuki','Noah','Ada','Ravi'])[1 + floor(random() * 10)::int],
  (ARRAY['Smith','Patel','Nguyen','Kowalski','Silva','Haddad','Tanaka','Moreau','Okafor','Berg'])[1 + floor(random() * 10)::int],
  'contact' || b.g || '@acct' || pa.n || '.example.test',
  '+1666' || lpad((b.g % 10000)::text, 4, '0') || lpad((b.g % 991)::text, 3, '0'),
  (ARRAY['VP Sales','Director of IT','CFO','Procurement Lead','Engineer','Marketing Manager','Analyst','COO'])[1 + floor(random() * 8)::int],
  (ARRAY['subscriber','lead','mql','sql','opportunity','customer'])[1 + floor(random() * 6)::int],
  floor(random() * 101)::int,
  CASE WHEN random() < 0.7 THEN b.created_at + random() * (now() - b.created_at) END,
  random() < 0.05,
  jsonb_build_object('title_norm', (ARRAY['exec','manager','ic'])[1 + floor(random() * 3)::int],
    'campaign', 'camp_' || floor(random() * 40)::int, 'utm', (ARRAY['google','linkedin','email','event'])[1 + floor(random() * 4)::int],
    'consent', random() < 0.8),
  '+1777' || lpad((b.g % 10000)::text, 4, '0') || lpad((b.g % 983)::text, 3, '0'),
  (ARRAY['Engineering','Finance','Operations','Sales','IT','Marketing'])[1 + floor(random() * 6)::int],
  'https://linkedin.example.test/in/c' || b.g,
  (ARRAY['Austin','Boston','Denver','Chicago','Seattle','Miami'])[1 + floor(random() * 6)::int],
  (ARRAY['TX','MA','CO','IL','WA','FL'])[1 + floor(random() * 6)::int],
  (ARRAY['US','US','CA','GB','DE'])[1 + floor(random() * 5)::int],
  (date '1960-01-01' + (floor(random() * 15000))::int),
  (ARRAY['web','referral','event','partner','outbound','import'])[1 + floor(random() * 6)::int],
  random() < 0.08,
  (floor(random() * 9000) + 100)::int || ' Office Park Dr, Suite ' || (floor(random() * 400))::int,
  b.created_at,
  b.created_at + random() * (now() - b.created_at)
FROM base b
JOIN crm.pick_accounts pa ON pa.n = b.an
JOIN crm.pick_users pu ON pu.n = b.own;

CREATE TABLE crm.pick_contacts (n integer PRIMARY KEY, id uuid NOT NULL);
INSERT INTO crm.pick_contacts SELECT row_number() OVER (ORDER BY created_at, id), id FROM crm.contacts;
CREATE SEQUENCE crm.pick_contacts_n_seq AS integer START WITH 600001;
ALTER SEQUENCE crm.pick_contacts_n_seq OWNED BY crm.pick_contacts.n;

-- opportunities: 300,000; seven stages; closed stages are the last two
WITH base AS MATERIALIZED (
  SELECT g, crm.skew_pick(200000, 3.0) AS an, crm.skew_pick(200, 2.0) AS own, 1 + floor(random() * 7)::int AS st,
         now() - random() * interval '3 years' AS created_at
  FROM generate_series(1, 300000) g
)
INSERT INTO crm.opportunities (id, account_id, owner_id, name, stage, amount, probability, close_date, forecast_category,
  is_closed, is_won, lead_source, next_step, description, opp_type, currency, loss_reason, competitor, region,
  last_stage_change_at, deal_size_band, created_at, updated_at)
SELECT gen_random_uuid(), pa.id, pu.id,
  'Opportunity ' || b.g || ' ' || (ARRAY['Renewal','Expansion','New Logo','Pilot','Upsell'])[1 + b.g % 5],
  (ARRAY['Prospecting','Qualification','Needs Analysis','Proposal','Negotiation','Closed Won','Closed Lost'])[b.st],
  round((1000 + power(random(), 2) * 400000)::numeric, 2),
  (ARRAY[10,25,40,60,75,100,0])[b.st],
  CASE WHEN b.st >= 6 THEN (b.created_at + random() * interval '120 days')::date
       ELSE (now() + random() * interval '200 days')::date END,
  (ARRAY['Pipeline','Best Case','Commit','Closed','Omitted'])[CASE WHEN b.st = 6 THEN 4 WHEN b.st = 7 THEN 5 ELSE 1 + floor(random() * 3)::int END],
  b.st >= 6,
  b.st = 6,
  (ARRAY['web','referral','event','partner','outbound'])[1 + floor(random() * 5)::int],
  'Schedule next meeting with the economic buyer',
  left(repeat('Opportunity narrative: current solution, pain points, success criteria and mutual action plan. ', 4), 100 + floor(random() * 300)::int),
  (ARRAY['Existing Business','New Business'])[1 + floor(random() * 2)::int],
  (ARRAY['USD','USD','USD','EUR','GBP'])[1 + floor(random() * 5)::int],
  CASE WHEN b.st = 7 THEN (ARRAY['Price','Timing','Competitor','No decision'])[1 + floor(random() * 4)::int] END,
  (ARRAY['Vendor A','Vendor B','Vendor C','None'])[1 + floor(random() * 4)::int],
  (ARRAY['NA-East','NA-West','EMEA','APAC','LATAM'])[1 + floor(random() * 5)::int],
  b.created_at + random() * (now() - b.created_at),
  (ARRAY['<10k','10-50k','50-250k','250k+'])[1 + floor(random() * 4)::int],
  b.created_at,
  b.created_at + random() * (now() - b.created_at)
FROM base b
JOIN crm.pick_accounts pa ON pa.n = b.an
JOIN crm.pick_users pu ON pu.n = b.own;

CREATE TABLE crm.pick_opportunities (n integer PRIMARY KEY, id uuid NOT NULL);
INSERT INTO crm.pick_opportunities SELECT row_number() OVER (ORDER BY created_at, id), id FROM crm.opportunities;

ANALYZE crm.users;
ANALYZE crm.accounts;
ANALYZE crm.contacts;
ANALYZE crm.opportunities;
