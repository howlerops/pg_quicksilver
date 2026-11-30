\set ON_ERROR_STOP on
COPY region   FROM '/var/lib/postgresql/tpch/gen/region.csv'   (FORMAT csv, HEADER true);
COPY nation   FROM '/var/lib/postgresql/tpch/gen/nation.csv'   (FORMAT csv, HEADER true);
COPY supplier FROM '/var/lib/postgresql/tpch/gen/supplier.csv' (FORMAT csv, HEADER true);
COPY part     FROM '/var/lib/postgresql/tpch/gen/part.csv'     (FORMAT csv, HEADER true);
COPY partsupp FROM '/var/lib/postgresql/tpch/gen/partsupp.csv' (FORMAT csv, HEADER true);
COPY customer FROM '/var/lib/postgresql/tpch/gen/customer.csv' (FORMAT csv, HEADER true);
COPY orders   FROM '/var/lib/postgresql/tpch/gen/orders.csv'   (FORMAT csv, HEADER true);
COPY lineitem FROM '/var/lib/postgresql/tpch/gen/lineitem.csv' (FORMAT csv, HEADER true);
ANALYZE;
