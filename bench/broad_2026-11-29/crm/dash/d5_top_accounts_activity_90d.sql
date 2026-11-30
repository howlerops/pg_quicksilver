-- top 50 accounts by activity count, last 90 days
SELECT a.id, a.name, count(*) AS activities
FROM crm.activities x
JOIN crm.accounts a ON a.id = x.account_id
WHERE x.created_at >= now() - interval '90 days'
GROUP BY a.id, a.name
ORDER BY activities DESC, a.id
LIMIT 50;
