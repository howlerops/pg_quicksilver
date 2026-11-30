\set an random_zipfian(1, :NACT, 1.1)
UPDATE crm.activities
SET completed_at = now(), updated_at = now()
WHERE id = (SELECT pk.id FROM crm.pick_activities pk WHERE pk.n = :an);
