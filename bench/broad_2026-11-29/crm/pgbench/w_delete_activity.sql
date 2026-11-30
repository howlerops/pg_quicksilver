\set an random(1, :NACT)
DELETE FROM crm.activities
WHERE id = (SELECT pk.id FROM crm.pick_activities pk WHERE pk.n = :an)
  AND created_at < now() - interval '2 years';
