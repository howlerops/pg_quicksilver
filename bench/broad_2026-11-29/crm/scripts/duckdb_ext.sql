-- register the two DuckDB extensions the lake needs (copied from the prof primary); a superuser lifts the confinement for this session only
SET duckdb.enable_external_access = on;
SET duckdb.allowed_directories = '';
SET client_min_messages = warning;
SELECT duckdb.install_extension('ducklake');
SELECT duckdb.install_extension('sqlite');
