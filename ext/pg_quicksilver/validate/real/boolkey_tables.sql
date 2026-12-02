-- A single-column boolean primary key: a singleton/config table, the one place a
-- boolean key occurs. Run in database app on the primary by boolkey.py.
DROP TABLE IF EXISTS public.cfg_flag;

CREATE TABLE public.cfg_flag (
    flag  boolean PRIMARY KEY,
    v     int NOT NULL
);

INSERT INTO public.cfg_flag (flag, v) VALUES (true, 1), (false, 2);
ANALYZE public.cfg_flag;
