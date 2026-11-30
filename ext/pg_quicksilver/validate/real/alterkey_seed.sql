-- Tables whose PRIMARY KEY or REPLICA IDENTITY is changed by ALTER TABLE, for
-- alterkey.py. Run in database app on the primary by alterkey.py.
DROP TABLE IF EXISTS public.k_pk, public.k_add, public.k_drop, public.k_ident, public.k_full, public.k_idx;

-- single key -> another single key
CREATE TABLE public.k_pk (id bigint PRIMARY KEY, other bigint NOT NULL UNIQUE, v text);
-- single key -> composite (a column joins the key; ids repeat once it does)
CREATE TABLE public.k_add (id bigint PRIMARY KEY, region text NOT NULL, v text);
-- composite -> single (the ids are unique, so the smaller key is valid)
CREATE TABLE public.k_drop (id bigint NOT NULL, region text NOT NULL, v text, PRIMARY KEY (id, region));
-- REPLICA IDENTITY NOTHING: no old tuple on UPDATE or DELETE
CREATE TABLE public.k_ident (id bigint PRIMARY KEY, v text);
-- REPLICA IDENTITY FULL: the old tuple carries every column
CREATE TABLE public.k_full (id bigint PRIMARY KEY, v text);
-- REPLICA IDENTITY USING INDEX on a unique index that is not the primary key
CREATE TABLE public.k_idx (id bigint PRIMARY KEY, code bigint NOT NULL UNIQUE, v text);

INSERT INTO public.k_pk SELECT i, 100000 + i, 'p' || i FROM generate_series(1, 1000) i;
INSERT INTO public.k_add SELECT i, 'r' || (i % 3), 'a' || i FROM generate_series(1, 1000) i;
INSERT INTO public.k_drop SELECT i, 'r' || (i % 3), 'd' || i FROM generate_series(1, 1000) i;
INSERT INTO public.k_ident SELECT i, 'i' || i FROM generate_series(1, 1000) i;
INSERT INTO public.k_full SELECT i, 'f' || i FROM generate_series(1, 1000) i;
INSERT INTO public.k_idx SELECT i, 500000 + i, 'x' || i FROM generate_series(1, 1000) i;
ANALYZE public.k_pk, public.k_add, public.k_drop, public.k_ident, public.k_full, public.k_idx;
