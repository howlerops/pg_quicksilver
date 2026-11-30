-- Time values folded at plan time, and dates against timestamps (docs/40, "Time values").
--
-- An expression whose operands are constants is evaluated by PostgreSQL, and the mirror is given the
-- value: now() - interval '1 month', timestamptz '...' - interval (a stable function of the session
-- TimeZone), date - interval (a timestamp), (now() - interval)::date, CURRENT_DATE. A value that came
-- from the clock or from the TimeZone is a parameter of the mirror statement, evaluated when the plan
-- starts, in that transaction and that zone (timereuse.sql): a plan run in another transaction or zone
-- is routed with the values it has then. A date against a timestamp, or a timestamptz
-- (at local midnight in the session zone, where "timezone_date" admits it), and a date under
-- date_trunc, are routed. Column arithmetic on timestamptz, date - date, extract and clock_timestamp()
-- stay on the heap, and say why. Each comparison runs routed and on the heap; the expected output
-- holds both, and the decisions.
\set last 'SELECT side, reason, left(detail, 160) AS detail FROM quicksilver.last_decision();'
SET search_path = ex, public;
SET client_min_messages = warning;
SELECT quicksilver.forget_last();
SET quicksilver.route = auto;
SET quicksilver.min_cost = 0;
SET quicksilver.min_rows = 0;

-- 1. now(), in UTC: one value for the transaction, folded; the answer is the heap's
SET TimeZone = 'UTC';
SELECT count(*) FROM t_time WHERE tz < now() + interval '1000 years';
:last
SET quicksilver.route = heap;
SELECT count(*) FROM t_time WHERE tz < now() + interval '1000 years';
SET quicksilver.route = auto;

-- 2. timestamptz +/- interval on constants, across the New York transitions: calendar days in the zone
SET TimeZone = 'America/New_York';
SELECT id, tz FROM t_time
  WHERE tz >= timestamptz '2024-03-09 12:00:00-05' + interval '1 day'
    AND tz < timestamptz '2024-03-11 12:00:00-04' ORDER BY id;
:last
SET quicksilver.route = heap;
SELECT id, tz FROM t_time
  WHERE tz >= timestamptz '2024-03-09 12:00:00-05' + interval '1 day'
    AND tz < timestamptz '2024-03-11 12:00:00-04' ORDER BY id;
SET quicksilver.route = auto;
SELECT id FROM t_time WHERE tz > timestamptz '2024-11-02 12:00:00-04' - interval '1 day 12 hours' ORDER BY id;
:last
SET quicksilver.route = heap;
SELECT id FROM t_time WHERE tz > timestamptz '2024-11-02 12:00:00-04' - interval '1 day 12 hours' ORDER BY id;
SET quicksilver.route = auto;

-- 3. a date column against a folded date - interval (a timestamp), at the leap day, the month end
--    and the infinite and NULL rows
SELECT id, d FROM t_time WHERE d >= date '2024-02-29' - interval '1 day' AND id BETWEEN 9001 AND 9016 ORDER BY id;
:last
SET quicksilver.route = heap;
SELECT id, d FROM t_time WHERE d >= date '2024-02-29' - interval '1 day' AND id BETWEEN 9001 AND 9016 ORDER BY id;
SET quicksilver.route = auto;
SELECT id, d FROM t_time WHERE d < timestamp '2024-12-31 23:59:59' + interval '1 day' AND id BETWEEN 9001 AND 9016 ORDER BY id;
:last

-- 4. date::timestamptz in three zones: the local midnight of each date, the 45-minute zone included;
--    the infinite dates and the NULL come through as they are
SET TimeZone = 'Asia/Kathmandu';
SELECT id, d::timestamptz AS dt FROM t_time WHERE id BETWEEN 9001 AND 9016 ORDER BY id;
:last
SET quicksilver.route = heap;
SELECT id, d::timestamptz AS dt FROM t_time WHERE id BETWEEN 9001 AND 9016 ORDER BY id;
SET quicksilver.route = auto;
SET TimeZone = 'America/New_York';
SELECT id, d::timestamptz AS dt FROM t_time WHERE id BETWEEN 9001 AND 9016 ORDER BY id;
:last
SET quicksilver.route = heap;
SELECT id, d::timestamptz AS dt FROM t_time WHERE id BETWEEN 9001 AND 9016 ORDER BY id;
SET quicksilver.route = auto;
SET TimeZone = 'UTC';
SELECT id, d::timestamptz AS dt FROM t_time WHERE id BETWEEN 9001 AND 9016 ORDER BY id;
:last
-- a zone with a midnight that does not exist (Santiago, 2024-09-08) and the dates around it
SET TimeZone = 'America/Santiago';
SELECT id, d::timestamptz AS dt FROM t_time WHERE d IN ('2024-02-29', '2024-03-10', '2024-11-03', '2000-02-29', '1900-03-01') OR id BETWEEN 9001 AND 9016 ORDER BY id;
:last
SET quicksilver.route = heap;
SELECT id, d::timestamptz AS dt FROM t_time WHERE d IN ('2024-02-29', '2024-03-10', '2024-11-03', '2000-02-29', '1900-03-01') OR id BETWEEN 9001 AND 9016 ORDER BY id;
SET quicksilver.route = auto;
-- a zone the table does not admit for dates (Sao Paulo's midnight of 1965-03-31 does not exist, and
-- the two engines disagree on it): the heap, and the reason says why
SET TimeZone = 'America/Sao_Paulo';
SELECT id, d::timestamptz AS dt FROM t_time WHERE id BETWEEN 9001 AND 9004 ORDER BY id;
:last
SET TimeZone = 'UTC';

-- 5. date_trunc of a date (the implicit date-to-timestamptz cast under it), and a date against a timestamptz
SET TimeZone = 'America/New_York';
SELECT date_trunc('month', d) AS m, count(*) FROM t_time GROUP BY 1 ORDER BY 1;
:last
SET quicksilver.route = heap;
SELECT date_trunc('month', d) AS m, count(*) FROM t_time GROUP BY 1 ORDER BY 1;
SET quicksilver.route = auto;
SELECT id FROM t_time WHERE d < tz AND id BETWEEN 9001 AND 9016 ORDER BY id;
:last
SET quicksilver.route = heap;
SELECT id FROM t_time WHERE d < tz AND id BETWEEN 9001 AND 9016 ORDER BY id;
SET quicksilver.route = auto;

-- 6. a plan with a folded now(), kept by a prepared statement, run in the next transaction: the mirror
--    answers with the value of the transaction that runs it, and the heap's answer is the same
SET TimeZone = 'UTC';
SET plan_cache_mode = force_generic_plan;
PREPARE tf_now AS SELECT count(*) FROM t_time WHERE tz < now() + interval '1000 years';
EXECUTE tf_now;
:last
EXECUTE tf_now;
:last
SET quicksilver.route = heap;
EXECUTE tf_now;
SET quicksilver.route = auto;
DEALLOCATE tf_now;

-- 7. a plan folded in UTC, run in New York: the value is evaluated again in New York, and routed
PREPARE tf_zone AS SELECT id FROM t_time
  WHERE tz >= timestamptz '2024-06-01 00:00:00+00' - interval '1 month' AND id BETWEEN 9001 AND 9016 ORDER BY id;
SET TimeZone = 'UTC';
EXECUTE tf_zone;
:last
SET TimeZone = 'America/New_York';
EXECUTE tf_zone;
:last
SET quicksilver.route = heap;
EXECUTE tf_zone;
SET quicksilver.route = auto;
DEALLOCATE tf_zone;
RESET plan_cache_mode;

-- 8. infinity and current_date: folded, and the answer is the heap's
SET TimeZone = 'UTC';
SELECT id, tz FROM t_time WHERE tz >= timestamptz 'infinity' - interval '1 day' ORDER BY id;
:last
SELECT count(*) FROM t_time WHERE d <= current_date AND id < 9000;
:last
SET quicksilver.route = heap;
SELECT count(*) FROM t_time WHERE d <= current_date AND id < 9000;
SET quicksilver.route = auto;

-- 9. what stays on the heap, and why: a column minus an interval, date minus date, extract, a volatile clock
SELECT count(*) FROM t_time WHERE tz - interval '1 day' < tz;
:last
SELECT count(*) FROM t_time WHERE d - d > 0 AND id < 9000;
:last
SELECT count(*) FROM t_time WHERE extract(year FROM d) = 2024;
:last
SELECT count(*) FROM t_time WHERE clock_timestamp() > tz AND id < 9000;
:last

SET search_path = public;
