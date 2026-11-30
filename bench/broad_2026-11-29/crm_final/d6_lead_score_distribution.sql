-- lead-score distribution by lifecycle stage (10 buckets of 10 points)
SELECT lifecycle_stage, width_bucket(lead_score, 0, 101, 10) AS score_bucket,
       count(*) AS contacts, avg(lead_score) AS avg_score
FROM crm.contacts
GROUP BY lifecycle_stage, width_bucket(lead_score, 0, 101, 10)
ORDER BY lifecycle_stage, score_bucket;
