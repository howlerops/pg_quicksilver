\set un random_zipfian(1, :NUSERS, 1.1)
SELECT x.id, x.subject, x.type, x.due_at
FROM crm.activities x
WHERE x.owner_id = (SELECT pk.id FROM crm.pick_users pk WHERE pk.n = :un) AND x.completed_at IS NULL
ORDER BY x.due_at LIMIT 50;
