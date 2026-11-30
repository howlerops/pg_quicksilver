-- won revenue by month, last 24 months: (a) month of the stage change to Closed Won (timestamptz), (b) month of close_date (date)
SELECT date_trunc('month', h.changed_at) AS won_month, count(*) AS wins, sum(o.amount) AS won_amount
FROM crm.opportunity_stage_history h
JOIN crm.opportunities o ON o.id = h.opportunity_id
WHERE h.to_stage = 'Closed Won' AND h.changed_at >= now() - interval '24 months'
GROUP BY 1 ORDER BY 1;
SELECT date_trunc('month', o.close_date) AS close_month, count(*) AS wins, sum(o.amount) AS won_amount
FROM crm.opportunities o
WHERE o.is_won AND o.close_date >= (now() - interval '24 months')::date
GROUP BY 1 ORDER BY 1;
