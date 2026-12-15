CALL my_ducklake.set_option('data_inlining_row_limit', 10);

-- Inlined data across two schema versions
CREATE TABLE inlined (id BIGINT, name VARCHAR);
INSERT INTO inlined VALUES (1, 'a'), (2, 'b');
ALTER TABLE inlined ADD COLUMN value DOUBLE;
INSERT INTO inlined VALUES (3, 'c', 1.5);
DELETE FROM inlined WHERE id = 2;

-- Renamed nested field with a default
CREATE TABLE nested (id BIGINT, s STRUCT(a INTEGER));
ALTER TABLE nested ADD COLUMN s.b INTEGER DEFAULT 5;
ALTER TABLE nested RENAME COLUMN s.b TO c;
INSERT INTO nested VALUES (1, {'a': 1, 'c': 2});

-- Bounds of a float column that was retyped to double
CREATE TABLE retyped (f FLOAT);
INSERT INTO retyped SELECT CASE WHEN i = 0 THEN 0.5 ELSE i + 0.1 END FROM range(20) t(i);
ALTER TABLE retyped ALTER f SET DATA TYPE DOUBLE;

-- Bounds of an added file whose types differ from the column types
COPY (
    SELECT
        TIMESTAMP '2020-01-01 00:00:00.123456' + INTERVAL (i) SECOND AS ts,
        TIMESTAMPTZ '2020-01-01 00:00:00.5+00' AS tstz,
        (i + 0.1)::FLOAT AS f,
        TIMESTAMP '2020-01-01 00:00:00.123' AS ts_exact
    FROM range(20) t(i)
) TO 'added.parquet';
CREATE TABLE added (ts TIMESTAMP_MS, tstz TIMESTAMPTZ, f DOUBLE, ts_exact TIMESTAMP_MS);
CALL ducklake_add_data_files('my_ducklake', 'added', 'added.parquet');
