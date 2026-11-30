-- open pipeline by stage and owner team
SELECT o.stage, u.team, count(*) AS opps, sum(o.amount) AS amount
FROM crm.opportunities o
JOIN crm.users u ON u.id = o.owner_id
WHERE NOT o.is_closed
GROUP BY o.stage, u.team
ORDER BY o.stage, u.team;
