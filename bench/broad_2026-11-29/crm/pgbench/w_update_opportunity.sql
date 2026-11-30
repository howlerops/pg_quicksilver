\set opn random_zipfian(1, :NOPP, 1.1)
\set st random(1, 7)
WITH cur AS (
  SELECT o.id, o.stage AS from_stage, o.owner_id
  FROM crm.pick_opportunities pk JOIN crm.opportunities o ON o.id = pk.id
  WHERE pk.n = :opn
), upd AS (
  UPDATE crm.opportunities o
  SET stage = (ARRAY['Prospecting','Qualification','Needs Analysis','Proposal','Negotiation','Closed Won','Closed Lost'])[:st],
      probability = (ARRAY[10,25,40,60,75,100,0])[:st],
      is_closed = (:st >= 6),
      is_won = (:st = 6),
      updated_at = now()
  FROM cur
  WHERE o.id = cur.id
    AND o.stage <> (ARRAY['Prospecting','Qualification','Needs Analysis','Proposal','Negotiation','Closed Won','Closed Lost'])[:st]
  RETURNING o.id, cur.from_stage, o.stage AS to_stage, cur.owner_id
)
INSERT INTO crm.opportunity_stage_history (opportunity_id, from_stage, to_stage, changed_by, changed_at)
SELECT id, from_stage, to_stage, owner_id, now() FROM upd;
