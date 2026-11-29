-- The composite-key tables composite.py mirrors: a link table keyed by (uuid,
-- int) and a lineitem-shaped table keyed by (bigint, int). Run in database app on
-- the primary, by composite.py, which seeds 200,000 rows of each.
DROP TABLE IF EXISTS public.cp_links;
DROP TABLE IF EXISTS public.cp_lineitem;

CREATE TABLE public.cp_links (
    a_id    uuid NOT NULL,
    tag_id  int  NOT NULL,
    note    text,
    qty     bigint,
    PRIMARY KEY (a_id, tag_id)
);

CREATE TABLE public.cp_lineitem (
    orderkey    bigint NOT NULL,
    linenumber  int    NOT NULL,
    quantity    numeric(12,2),
    status      text,
    comment     text,
    PRIMARY KEY (orderkey, linenumber)
);

-- 20,000 uuids x tags 1..10 = 200,000 links; 50,000 orders x lines 1..4 = 200,000 lines
INSERT INTO public.cp_links (a_id, tag_id, note, qty)
SELECT md5('cp-' || a::text)::uuid,
       t, 'n' || (a * 10 + t)::text, (a * 7 + t)::bigint
  FROM generate_series(1, 20000) a, generate_series(1, 10) t;

INSERT INTO public.cp_lineitem (orderkey, linenumber, quantity, status, comment)
SELECT o, l, (o % 500 + l)::numeric / 4, CASE WHEN o % 3 = 0 THEN 'F' WHEN o % 3 = 1 THEN 'O' ELSE 'P' END,
       'c' || o::text || '-' || l::text
  FROM generate_series(1, 50000) o, generate_series(1, 4) l;

ANALYZE public.cp_links;
ANALYZE public.cp_lineitem;
