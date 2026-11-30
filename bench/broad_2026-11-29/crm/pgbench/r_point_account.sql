\set an random_zipfian(1, :NACC, 1.1)
BEGIN;
SELECT a.id, a.name, a.industry, a.tier, a.region, a.employee_count, a.annual_revenue, a.status, a.updated_at
FROM crm.accounts a WHERE a.id = (SELECT pk.id FROM crm.pick_accounts pk WHERE pk.n = :an);
SELECT x.id, x.type, x.subject, x.created_at
FROM crm.activities x WHERE x.account_id = (SELECT pk.id FROM crm.pick_accounts pk WHERE pk.n = :an)
ORDER BY x.created_at DESC LIMIT 10;
SELECT o.id, o.name, o.stage, o.amount, o.close_date
FROM crm.opportunities o WHERE o.account_id = (SELECT pk.id FROM crm.pick_accounts pk WHERE pk.n = :an) AND NOT o.is_closed
ORDER BY o.close_date;
END;
