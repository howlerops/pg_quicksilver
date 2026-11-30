-- activities per rep per week, last 12 weeks (timestamptz truncated to week)
SELECT u.name, date_trunc('week', a.created_at) AS week, count(*) AS activities
FROM crm.activities a
JOIN crm.users u ON u.id = a.owner_id
WHERE a.created_at >= now() - interval '12 weeks'
GROUP BY u.name, date_trunc('week', a.created_at)
ORDER BY u.name, week;
