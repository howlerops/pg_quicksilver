-- A composite-primary-key table that carries a join-domain member: cpd_line is
-- keyed by (line, seq) and its owner column is a uuid that joins cpd_owner.id
-- through the domain "own" (QS_JOIN_DOMAINS, see cpdomain.py). Run in database
-- app on the primary by cpdomain.py.
DROP TABLE IF EXISTS public.cpd_line;
DROP TABLE IF EXISTS public.cpd_owner;

CREATE TABLE public.cpd_owner (
    id    uuid PRIMARY KEY,
    name  text NOT NULL
);

CREATE TABLE public.cpd_line (
    line   int    NOT NULL,
    seq    int    NOT NULL,
    owner  uuid   NOT NULL,
    qty    bigint,
    note   text,
    PRIMARY KEY (line, seq)
);

-- 2,000 owners; 50,000 lines over them (25 per line number, seq 1..2 each)
INSERT INTO public.cpd_owner (id, name)
SELECT md5('own-' || i::text)::uuid, 'owner ' || i FROM generate_series(1, 2000) i;

INSERT INTO public.cpd_line (line, seq, owner, qty, note)
SELECT l, s, md5('own-' || ((l * 7 + s) % 2000 + 1)::text)::uuid,
       (l * 3 + s)::bigint, 'n' || l::text || '-' || s::text
  FROM generate_series(1, 25000) l, generate_series(1, 2) s;

ANALYZE public.cpd_owner;
ANALYZE public.cpd_line;
