-- stage conversion counts from opportunity_stage_history (transitions and the number of distinct opportunities)
SELECT from_stage, to_stage, count(*) AS transitions, count(DISTINCT opportunity_id) AS opportunities
FROM crm.opportunity_stage_history
GROUP BY from_stage, to_stage
ORDER BY from_stage, to_stage;
