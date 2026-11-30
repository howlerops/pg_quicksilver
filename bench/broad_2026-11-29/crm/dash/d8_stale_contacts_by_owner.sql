-- contacts not contacted in 90 days (or never), by owner
SELECT u.name AS owner,
       count(*) FILTER (WHERE c.last_contacted_at IS NULL OR c.last_contacted_at < now() - interval '90 days') AS not_contacted_90d,
       count(*) AS contacts
FROM crm.contacts c
JOIN crm.users u ON u.id = c.owner_id
GROUP BY u.name
ORDER BY not_contacted_90d DESC, owner;
