-- accounts by industry and tier with contact counts and open pipeline (3-table join; per-account sums first so nothing fans out)
WITH c AS (SELECT account_id, count(*) AS n FROM crm.contacts GROUP BY account_id),
     o AS (SELECT account_id, sum(amount) AS pipe FROM crm.opportunities WHERE NOT is_closed GROUP BY account_id)
SELECT a.industry, a.tier, count(*) AS accounts,
       sum(coalesce(c.n, 0)) AS contacts,
       sum(coalesce(o.pipe, 0)) AS open_pipeline
FROM crm.accounts a
LEFT JOIN c ON c.account_id = a.id
LEFT JOIN o ON o.account_id = a.id
GROUP BY a.industry, a.tier
ORDER BY a.industry, a.tier;
