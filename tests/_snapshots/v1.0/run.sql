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
