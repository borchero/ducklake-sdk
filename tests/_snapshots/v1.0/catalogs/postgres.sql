--
-- PostgreSQL database dump
--

\restrict Sas6ByHkseU3xDuzG7mPOrvrRjqQSIuWh9TQvgvP9xteUqQfuIRXDffagwM6D5r

-- Dumped from database version 18.4
-- Dumped by pg_dump version 18.4

SET statement_timeout = 0;
SET lock_timeout = 0;
SET idle_in_transaction_session_timeout = 0;
SET transaction_timeout = 0;
SET client_encoding = 'UTF8';
SET standard_conforming_strings = on;
SELECT pg_catalog.set_config('search_path', '', false);
SET check_function_bodies = false;
SET xmloption = content;
SET client_min_messages = warning;
SET row_security = off;

SET default_tablespace = '';

SET default_table_access_method = heap;

--
-- Name: ducklake_column; Type: TABLE; Schema: public; Owner: postgres
--

CREATE TABLE public.ducklake_column (
    column_id bigint,
    begin_snapshot bigint,
    end_snapshot bigint,
    table_id bigint,
    column_order bigint,
    column_name character varying,
    column_type character varying,
    initial_default character varying,
    default_value character varying,
    nulls_allowed boolean,
    parent_column bigint,
    default_value_type character varying,
    default_value_dialect character varying
);


ALTER TABLE public.ducklake_column OWNER TO postgres;

--
-- Name: ducklake_column_mapping; Type: TABLE; Schema: public; Owner: postgres
--

CREATE TABLE public.ducklake_column_mapping (
    mapping_id bigint,
    table_id bigint,
    type character varying
);


ALTER TABLE public.ducklake_column_mapping OWNER TO postgres;

--
-- Name: ducklake_column_tag; Type: TABLE; Schema: public; Owner: postgres
--

CREATE TABLE public.ducklake_column_tag (
    table_id bigint,
    column_id bigint,
    begin_snapshot bigint,
    end_snapshot bigint,
    key character varying,
    value character varying
);


ALTER TABLE public.ducklake_column_tag OWNER TO postgres;

--
-- Name: ducklake_data_file; Type: TABLE; Schema: public; Owner: postgres
--

CREATE TABLE public.ducklake_data_file (
    data_file_id bigint NOT NULL,
    table_id bigint,
    begin_snapshot bigint,
    end_snapshot bigint,
    file_order bigint,
    path character varying,
    path_is_relative boolean,
    file_format character varying,
    record_count bigint,
    file_size_bytes bigint,
    footer_size bigint,
    row_id_start bigint,
    partition_id bigint,
    encryption_key character varying,
    mapping_id bigint,
    partial_max bigint
);


ALTER TABLE public.ducklake_data_file OWNER TO postgres;

--
-- Name: ducklake_delete_file; Type: TABLE; Schema: public; Owner: postgres
--

CREATE TABLE public.ducklake_delete_file (
    delete_file_id bigint NOT NULL,
    table_id bigint,
    begin_snapshot bigint,
    end_snapshot bigint,
    data_file_id bigint,
    path character varying,
    path_is_relative boolean,
    format character varying,
    delete_count bigint,
    file_size_bytes bigint,
    footer_size bigint,
    encryption_key character varying,
    partial_max bigint
);


ALTER TABLE public.ducklake_delete_file OWNER TO postgres;

--
-- Name: ducklake_file_column_stats; Type: TABLE; Schema: public; Owner: postgres
--

CREATE TABLE public.ducklake_file_column_stats (
    data_file_id bigint,
    table_id bigint,
    column_id bigint,
    column_size_bytes bigint,
    value_count bigint,
    null_count bigint,
    min_value character varying,
    max_value character varying,
    contains_nan boolean,
    extra_stats character varying
);


ALTER TABLE public.ducklake_file_column_stats OWNER TO postgres;

--
-- Name: ducklake_file_partition_value; Type: TABLE; Schema: public; Owner: postgres
--

CREATE TABLE public.ducklake_file_partition_value (
    data_file_id bigint,
    table_id bigint,
    partition_key_index bigint,
    partition_value character varying
);


ALTER TABLE public.ducklake_file_partition_value OWNER TO postgres;

--
-- Name: ducklake_file_variant_stats; Type: TABLE; Schema: public; Owner: postgres
--

CREATE TABLE public.ducklake_file_variant_stats (
    data_file_id bigint,
    table_id bigint,
    column_id bigint,
    variant_path character varying,
    shredded_type character varying,
    column_size_bytes bigint,
    value_count bigint,
    null_count bigint,
    min_value character varying,
    max_value character varying,
    contains_nan boolean,
    extra_stats character varying
);


ALTER TABLE public.ducklake_file_variant_stats OWNER TO postgres;

--
-- Name: ducklake_files_scheduled_for_deletion; Type: TABLE; Schema: public; Owner: postgres
--

CREATE TABLE public.ducklake_files_scheduled_for_deletion (
    data_file_id bigint,
    path character varying,
    path_is_relative boolean,
    schedule_start timestamp with time zone
);


ALTER TABLE public.ducklake_files_scheduled_for_deletion OWNER TO postgres;

--
-- Name: ducklake_inlined_data_1_1; Type: TABLE; Schema: public; Owner: postgres
--

CREATE TABLE public.ducklake_inlined_data_1_1 (
    row_id bigint,
    begin_snapshot bigint,
    end_snapshot bigint,
    id bigint,
    name bytea
);


ALTER TABLE public.ducklake_inlined_data_1_1 OWNER TO postgres;

--
-- Name: ducklake_inlined_data_1_2; Type: TABLE; Schema: public; Owner: postgres
--

CREATE TABLE public.ducklake_inlined_data_1_2 (
    row_id bigint,
    begin_snapshot bigint,
    end_snapshot bigint,
    id bigint,
    name bytea,
    value double precision
);


ALTER TABLE public.ducklake_inlined_data_1_2 OWNER TO postgres;

--
-- Name: ducklake_inlined_data_2_3; Type: TABLE; Schema: public; Owner: postgres
--

CREATE TABLE public.ducklake_inlined_data_2_3 (
    row_id bigint,
    begin_snapshot bigint,
    end_snapshot bigint,
    id bigint,
    s character varying
);


ALTER TABLE public.ducklake_inlined_data_2_3 OWNER TO postgres;

--
-- Name: ducklake_inlined_data_2_4; Type: TABLE; Schema: public; Owner: postgres
--

CREATE TABLE public.ducklake_inlined_data_2_4 (
    row_id bigint,
    begin_snapshot bigint,
    end_snapshot bigint,
    id bigint,
    s character varying
);


ALTER TABLE public.ducklake_inlined_data_2_4 OWNER TO postgres;

--
-- Name: ducklake_inlined_data_2_5; Type: TABLE; Schema: public; Owner: postgres
--

CREATE TABLE public.ducklake_inlined_data_2_5 (
    row_id bigint,
    begin_snapshot bigint,
    end_snapshot bigint,
    id bigint,
    s character varying
);


ALTER TABLE public.ducklake_inlined_data_2_5 OWNER TO postgres;

--
-- Name: ducklake_inlined_data_3_6; Type: TABLE; Schema: public; Owner: postgres
--

CREATE TABLE public.ducklake_inlined_data_3_6 (
    row_id bigint,
    begin_snapshot bigint,
    end_snapshot bigint,
    f real
);


ALTER TABLE public.ducklake_inlined_data_3_6 OWNER TO postgres;

--
-- Name: ducklake_inlined_data_3_7; Type: TABLE; Schema: public; Owner: postgres
--

CREATE TABLE public.ducklake_inlined_data_3_7 (
    row_id bigint,
    begin_snapshot bigint,
    end_snapshot bigint,
    f double precision
);


ALTER TABLE public.ducklake_inlined_data_3_7 OWNER TO postgres;

--
-- Name: ducklake_inlined_data_4_8; Type: TABLE; Schema: public; Owner: postgres
--

CREATE TABLE public.ducklake_inlined_data_4_8 (
    row_id bigint,
    begin_snapshot bigint,
    end_snapshot bigint,
    ts character varying,
    tstz character varying,
    f double precision,
    ts_exact character varying
);


ALTER TABLE public.ducklake_inlined_data_4_8 OWNER TO postgres;

--
-- Name: ducklake_inlined_data_tables; Type: TABLE; Schema: public; Owner: postgres
--

CREATE TABLE public.ducklake_inlined_data_tables (
    table_id bigint,
    table_name character varying,
    schema_version bigint
);


ALTER TABLE public.ducklake_inlined_data_tables OWNER TO postgres;

--
-- Name: ducklake_macro; Type: TABLE; Schema: public; Owner: postgres
--

CREATE TABLE public.ducklake_macro (
    schema_id bigint,
    macro_id bigint,
    macro_name character varying,
    begin_snapshot bigint,
    end_snapshot bigint
);


ALTER TABLE public.ducklake_macro OWNER TO postgres;

--
-- Name: ducklake_macro_impl; Type: TABLE; Schema: public; Owner: postgres
--

CREATE TABLE public.ducklake_macro_impl (
    macro_id bigint,
    impl_id bigint,
    dialect character varying,
    sql character varying,
    type character varying
);


ALTER TABLE public.ducklake_macro_impl OWNER TO postgres;

--
-- Name: ducklake_macro_parameters; Type: TABLE; Schema: public; Owner: postgres
--

CREATE TABLE public.ducklake_macro_parameters (
    macro_id bigint,
    impl_id bigint,
    column_id bigint,
    parameter_name character varying,
    parameter_type character varying,
    default_value character varying,
    default_value_type character varying
);


ALTER TABLE public.ducklake_macro_parameters OWNER TO postgres;

--
-- Name: ducklake_metadata; Type: TABLE; Schema: public; Owner: postgres
--

CREATE TABLE public.ducklake_metadata (
    key character varying NOT NULL,
    value character varying NOT NULL,
    scope character varying,
    scope_id bigint
);


ALTER TABLE public.ducklake_metadata OWNER TO postgres;

--
-- Name: ducklake_name_mapping; Type: TABLE; Schema: public; Owner: postgres
--

CREATE TABLE public.ducklake_name_mapping (
    mapping_id bigint,
    column_id bigint,
    source_name character varying,
    target_field_id bigint,
    parent_column bigint,
    is_partition boolean
);


ALTER TABLE public.ducklake_name_mapping OWNER TO postgres;

--
-- Name: ducklake_partition_column; Type: TABLE; Schema: public; Owner: postgres
--

CREATE TABLE public.ducklake_partition_column (
    partition_id bigint,
    table_id bigint,
    partition_key_index bigint,
    column_id bigint,
    transform character varying
);


ALTER TABLE public.ducklake_partition_column OWNER TO postgres;

--
-- Name: ducklake_partition_info; Type: TABLE; Schema: public; Owner: postgres
--

CREATE TABLE public.ducklake_partition_info (
    partition_id bigint,
    table_id bigint,
    begin_snapshot bigint,
    end_snapshot bigint
);


ALTER TABLE public.ducklake_partition_info OWNER TO postgres;

--
-- Name: ducklake_schema; Type: TABLE; Schema: public; Owner: postgres
--

CREATE TABLE public.ducklake_schema (
    schema_id bigint NOT NULL,
    schema_uuid uuid,
    begin_snapshot bigint,
    end_snapshot bigint,
    schema_name character varying,
    path character varying,
    path_is_relative boolean
);


ALTER TABLE public.ducklake_schema OWNER TO postgres;

--
-- Name: ducklake_schema_versions; Type: TABLE; Schema: public; Owner: postgres
--

CREATE TABLE public.ducklake_schema_versions (
    begin_snapshot bigint,
    schema_version bigint,
    table_id bigint
);


ALTER TABLE public.ducklake_schema_versions OWNER TO postgres;

--
-- Name: ducklake_snapshot; Type: TABLE; Schema: public; Owner: postgres
--

CREATE TABLE public.ducklake_snapshot (
    snapshot_id bigint NOT NULL,
    snapshot_time timestamp with time zone,
    schema_version bigint,
    next_catalog_id bigint,
    next_file_id bigint
);


ALTER TABLE public.ducklake_snapshot OWNER TO postgres;

--
-- Name: ducklake_snapshot_changes; Type: TABLE; Schema: public; Owner: postgres
--

CREATE TABLE public.ducklake_snapshot_changes (
    snapshot_id bigint NOT NULL,
    changes_made character varying,
    author character varying,
    commit_message character varying,
    commit_extra_info character varying
);


ALTER TABLE public.ducklake_snapshot_changes OWNER TO postgres;

--
-- Name: ducklake_sort_expression; Type: TABLE; Schema: public; Owner: postgres
--

CREATE TABLE public.ducklake_sort_expression (
    sort_id bigint,
    table_id bigint,
    sort_key_index bigint,
    expression character varying,
    dialect character varying,
    sort_direction character varying,
    null_order character varying
);


ALTER TABLE public.ducklake_sort_expression OWNER TO postgres;

--
-- Name: ducklake_sort_info; Type: TABLE; Schema: public; Owner: postgres
--

CREATE TABLE public.ducklake_sort_info (
    sort_id bigint,
    table_id bigint,
    begin_snapshot bigint,
    end_snapshot bigint
);


ALTER TABLE public.ducklake_sort_info OWNER TO postgres;

--
-- Name: ducklake_table; Type: TABLE; Schema: public; Owner: postgres
--

CREATE TABLE public.ducklake_table (
    table_id bigint,
    table_uuid uuid,
    begin_snapshot bigint,
    end_snapshot bigint,
    schema_id bigint,
    table_name character varying,
    path character varying,
    path_is_relative boolean
);


ALTER TABLE public.ducklake_table OWNER TO postgres;

--
-- Name: ducklake_table_column_stats; Type: TABLE; Schema: public; Owner: postgres
--

CREATE TABLE public.ducklake_table_column_stats (
    table_id bigint,
    column_id bigint,
    contains_null boolean,
    contains_nan boolean,
    min_value character varying,
    max_value character varying,
    extra_stats character varying
);


ALTER TABLE public.ducklake_table_column_stats OWNER TO postgres;

--
-- Name: ducklake_table_stats; Type: TABLE; Schema: public; Owner: postgres
--

CREATE TABLE public.ducklake_table_stats (
    table_id bigint,
    record_count bigint,
    next_row_id bigint,
    file_size_bytes bigint
);


ALTER TABLE public.ducklake_table_stats OWNER TO postgres;

--
-- Name: ducklake_tag; Type: TABLE; Schema: public; Owner: postgres
--

CREATE TABLE public.ducklake_tag (
    object_id bigint,
    begin_snapshot bigint,
    end_snapshot bigint,
    key character varying,
    value character varying
);


ALTER TABLE public.ducklake_tag OWNER TO postgres;

--
-- Name: ducklake_view; Type: TABLE; Schema: public; Owner: postgres
--

CREATE TABLE public.ducklake_view (
    view_id bigint,
    view_uuid uuid,
    begin_snapshot bigint,
    end_snapshot bigint,
    schema_id bigint,
    view_name character varying,
    dialect character varying,
    sql character varying,
    column_aliases character varying
);


ALTER TABLE public.ducklake_view OWNER TO postgres;

--
-- Data for Name: ducklake_column; Type: TABLE DATA; Schema: public; Owner: postgres
--

COPY public.ducklake_column (column_id, begin_snapshot, end_snapshot, table_id, column_order, column_name, column_type, initial_default, default_value, nulls_allowed, parent_column, default_value_type, default_value_dialect) FROM stdin;
1	1	\N	1	1	id	int64	\N	NULL	t	\N	literal	duckdb
2	1	\N	1	2	name	varchar	\N	NULL	t	\N	literal	duckdb
3	3	\N	1	3	value	float64	\N	NULL	t	\N	literal	duckdb
1	6	\N	2	1	id	int64	\N	NULL	t	\N	literal	duckdb
2	6	\N	2	2	s	struct	\N	NULL	t	\N		duckdb
3	6	\N	2	3	a	int32	\N	NULL	t	2	literal	duckdb
4	7	8	2	4	b	int32	5	5	f	2	literal	duckdb
4	8	\N	2	4	c	int32	\N	NULL	f	2		duckdb
1	10	12	3	1	f	float32	\N	NULL	t	\N	literal	duckdb
1	12	\N	3	1	f	float64	\N	NULL	t	\N	literal	duckdb
1	13	\N	4	1	ts	timestamp_ms	\N	NULL	t	\N	literal	duckdb
2	13	\N	4	2	tstz	timestamptz	\N	NULL	t	\N	literal	duckdb
3	13	\N	4	3	f	float64	\N	NULL	t	\N	literal	duckdb
4	13	\N	4	4	ts_exact	timestamp_ms	\N	NULL	t	\N	literal	duckdb
\.


--
-- Data for Name: ducklake_column_mapping; Type: TABLE DATA; Schema: public; Owner: postgres
--

COPY public.ducklake_column_mapping (mapping_id, table_id, type) FROM stdin;
4	4	map_by_name
\.


--
-- Data for Name: ducklake_column_tag; Type: TABLE DATA; Schema: public; Owner: postgres
--

COPY public.ducklake_column_tag (table_id, column_id, begin_snapshot, end_snapshot, key, value) FROM stdin;
\.


--
-- Data for Name: ducklake_data_file; Type: TABLE DATA; Schema: public; Owner: postgres
--

COPY public.ducklake_data_file (data_file_id, table_id, begin_snapshot, end_snapshot, file_order, path, path_is_relative, file_format, record_count, file_size_bytes, footer_size, row_id_start, partition_id, encryption_key, mapping_id, partial_max) FROM stdin;
3	3	11	\N	\N	ducklake-01a253ea-685e-7ecc-bda4-1192fed82f56.parquet	t	parquet	20	272	152	0	\N	\N	\N	\N
5	4	14	\N	\N	added.parquet	f	parquet	20	944	473	0	\N	\N	4	\N
\.


--
-- Data for Name: ducklake_delete_file; Type: TABLE DATA; Schema: public; Owner: postgres
--

COPY public.ducklake_delete_file (delete_file_id, table_id, begin_snapshot, end_snapshot, data_file_id, path, path_is_relative, format, delete_count, file_size_bytes, footer_size, encryption_key, partial_max) FROM stdin;
\.


--
-- Data for Name: ducklake_file_column_stats; Type: TABLE DATA; Schema: public; Owner: postgres
--

COPY public.ducklake_file_column_stats (data_file_id, table_id, column_id, column_size_bytes, value_count, null_count, min_value, max_value, contains_nan, extra_stats) FROM stdin;
3	3	1	108	20	0	0.5	19.1	f	\N
5	4	1	155	20	0	2020-01-01 00:00:00.123456	2020-01-01 00:00:19.123456	\N	\N
5	4	2	51	20	0	2020-01-01 00:00:00.5+00	2020-01-01 00:00:00.5+00	\N	\N
5	4	3	108	20	0	0.1	19.1	\N	\N
5	4	4	51	20	0	2020-01-01 00:00:00.123	2020-01-01 00:00:00.123	\N	\N
\.


--
-- Data for Name: ducklake_file_partition_value; Type: TABLE DATA; Schema: public; Owner: postgres
--

COPY public.ducklake_file_partition_value (data_file_id, table_id, partition_key_index, partition_value) FROM stdin;
\.


--
-- Data for Name: ducklake_file_variant_stats; Type: TABLE DATA; Schema: public; Owner: postgres
--

COPY public.ducklake_file_variant_stats (data_file_id, table_id, column_id, variant_path, shredded_type, column_size_bytes, value_count, null_count, min_value, max_value, contains_nan, extra_stats) FROM stdin;
\.


--
-- Data for Name: ducklake_files_scheduled_for_deletion; Type: TABLE DATA; Schema: public; Owner: postgres
--

COPY public.ducklake_files_scheduled_for_deletion (data_file_id, path, path_is_relative, schedule_start) FROM stdin;
\.


--
-- Data for Name: ducklake_inlined_data_1_1; Type: TABLE DATA; Schema: public; Owner: postgres
--

COPY public.ducklake_inlined_data_1_1 (row_id, begin_snapshot, end_snapshot, id, name) FROM stdin;
0	2	\N	1	\\x61
1	2	5	2	\\x62
\.


--
-- Data for Name: ducklake_inlined_data_1_2; Type: TABLE DATA; Schema: public; Owner: postgres
--

COPY public.ducklake_inlined_data_1_2 (row_id, begin_snapshot, end_snapshot, id, name, value) FROM stdin;
2	4	\N	3	\\x63	1.5
\.


--
-- Data for Name: ducklake_inlined_data_2_3; Type: TABLE DATA; Schema: public; Owner: postgres
--

COPY public.ducklake_inlined_data_2_3 (row_id, begin_snapshot, end_snapshot, id, s) FROM stdin;
\.


--
-- Data for Name: ducklake_inlined_data_2_4; Type: TABLE DATA; Schema: public; Owner: postgres
--

COPY public.ducklake_inlined_data_2_4 (row_id, begin_snapshot, end_snapshot, id, s) FROM stdin;
\.


--
-- Data for Name: ducklake_inlined_data_2_5; Type: TABLE DATA; Schema: public; Owner: postgres
--

COPY public.ducklake_inlined_data_2_5 (row_id, begin_snapshot, end_snapshot, id, s) FROM stdin;
0	9	\N	1	{'a': 1, 'c': 2}
\.


--
-- Data for Name: ducklake_inlined_data_3_6; Type: TABLE DATA; Schema: public; Owner: postgres
--

COPY public.ducklake_inlined_data_3_6 (row_id, begin_snapshot, end_snapshot, f) FROM stdin;
\.


--
-- Data for Name: ducklake_inlined_data_3_7; Type: TABLE DATA; Schema: public; Owner: postgres
--

COPY public.ducklake_inlined_data_3_7 (row_id, begin_snapshot, end_snapshot, f) FROM stdin;
\.


--
-- Data for Name: ducklake_inlined_data_4_8; Type: TABLE DATA; Schema: public; Owner: postgres
--

COPY public.ducklake_inlined_data_4_8 (row_id, begin_snapshot, end_snapshot, ts, tstz, f, ts_exact) FROM stdin;
\.


--
-- Data for Name: ducklake_inlined_data_tables; Type: TABLE DATA; Schema: public; Owner: postgres
--

COPY public.ducklake_inlined_data_tables (table_id, table_name, schema_version) FROM stdin;
1	ducklake_inlined_data_1_1	1
1	ducklake_inlined_data_1_2	2
2	ducklake_inlined_data_2_3	3
2	ducklake_inlined_data_2_4	4
2	ducklake_inlined_data_2_5	5
3	ducklake_inlined_data_3_6	6
3	ducklake_inlined_data_3_7	7
4	ducklake_inlined_data_4_8	8
\.


--
-- Data for Name: ducklake_macro; Type: TABLE DATA; Schema: public; Owner: postgres
--

COPY public.ducklake_macro (schema_id, macro_id, macro_name, begin_snapshot, end_snapshot) FROM stdin;
\.


--
-- Data for Name: ducklake_macro_impl; Type: TABLE DATA; Schema: public; Owner: postgres
--

COPY public.ducklake_macro_impl (macro_id, impl_id, dialect, sql, type) FROM stdin;
\.


--
-- Data for Name: ducklake_macro_parameters; Type: TABLE DATA; Schema: public; Owner: postgres
--

COPY public.ducklake_macro_parameters (macro_id, impl_id, column_id, parameter_name, parameter_type, default_value, default_value_type) FROM stdin;
\.


--
-- Data for Name: ducklake_metadata; Type: TABLE DATA; Schema: public; Owner: postgres
--

COPY public.ducklake_metadata (key, value, scope, scope_id) FROM stdin;
version	1.0	\N	\N
created_by	DuckDB 14eca11bd9	\N	\N
data_path	data_files_postgres/	\N	\N
encrypted	false	\N	\N
data_inlining_row_limit	10	\N	\N
\.


--
-- Data for Name: ducklake_name_mapping; Type: TABLE DATA; Schema: public; Owner: postgres
--

COPY public.ducklake_name_mapping (mapping_id, column_id, source_name, target_field_id, parent_column, is_partition) FROM stdin;
4	0	ts	1	\N	f
4	1	tstz	2	\N	f
4	2	f	3	\N	f
4	3	ts_exact	4	\N	f
\.


--
-- Data for Name: ducklake_partition_column; Type: TABLE DATA; Schema: public; Owner: postgres
--

COPY public.ducklake_partition_column (partition_id, table_id, partition_key_index, column_id, transform) FROM stdin;
\.


--
-- Data for Name: ducklake_partition_info; Type: TABLE DATA; Schema: public; Owner: postgres
--

COPY public.ducklake_partition_info (partition_id, table_id, begin_snapshot, end_snapshot) FROM stdin;
\.


--
-- Data for Name: ducklake_schema; Type: TABLE DATA; Schema: public; Owner: postgres
--

COPY public.ducklake_schema (schema_id, schema_uuid, begin_snapshot, end_snapshot, schema_name, path, path_is_relative) FROM stdin;
0	0af3896c-fb53-4d27-ae83-b9af9d106c29	0	\N	main	main/	t
\.


--
-- Data for Name: ducklake_schema_versions; Type: TABLE DATA; Schema: public; Owner: postgres
--

COPY public.ducklake_schema_versions (begin_snapshot, schema_version, table_id) FROM stdin;
1	1	1
3	2	1
6	3	2
7	4	2
8	5	2
10	6	3
12	7	3
13	8	4
\.


--
-- Data for Name: ducklake_snapshot; Type: TABLE DATA; Schema: public; Owner: postgres
--

COPY public.ducklake_snapshot (snapshot_id, snapshot_time, schema_version, next_catalog_id, next_file_id) FROM stdin;
0	2026-12-07 20:30:00.652438-08	0	1	0
1	2026-12-07 20:30:00.719976-08	1	2	0
2	2026-12-07 20:30:00.721473-08	1	2	1
3	2026-12-07 20:30:00.739127-08	2	2	1
4	2026-12-07 20:30:00.740689-08	2	2	2
5	2026-12-07 20:30:00.750886-08	2	2	2
6	2026-12-07 20:30:00.757217-08	3	3	2
7	2026-12-07 20:30:00.758932-08	4	3	2
8	2026-12-07 20:30:00.768258-08	5	3	2
9	2026-12-07 20:30:00.777766-08	5	3	3
10	2026-12-07 20:30:00.78936-08	6	4	3
11	2026-12-07 20:30:00.790504-08	6	4	4
12	2026-12-07 20:30:00.800155-08	7	4	4
13	2026-12-07 20:30:00.810072-08	8	5	4
14	2026-12-07 20:30:00.811465-08	8	5	6
\.


--
-- Data for Name: ducklake_snapshot_changes; Type: TABLE DATA; Schema: public; Owner: postgres
--

COPY public.ducklake_snapshot_changes (snapshot_id, changes_made, author, commit_message, commit_extra_info) FROM stdin;
0	created_schema:"main"	\N	\N	\N
1	created_table:"main"."inlined"	\N	\N	\N
2	inlined_insert:1	\N	\N	\N
3	altered_table:1	\N	\N	\N
4	inlined_insert:1	\N	\N	\N
5	inlined_delete:1	\N	\N	\N
6	created_table:"main"."nested"	\N	\N	\N
7	altered_table:2	\N	\N	\N
8	altered_table:2	\N	\N	\N
9	inlined_insert:2	\N	\N	\N
10	created_table:"main"."retyped"	\N	\N	\N
11	inserted_into_table:3	\N	\N	\N
12	altered_table:3	\N	\N	\N
13	created_table:"main"."added"	\N	\N	\N
14	inserted_into_table:4	\N	\N	\N
\.


--
-- Data for Name: ducklake_sort_expression; Type: TABLE DATA; Schema: public; Owner: postgres
--

COPY public.ducklake_sort_expression (sort_id, table_id, sort_key_index, expression, dialect, sort_direction, null_order) FROM stdin;
\.


--
-- Data for Name: ducklake_sort_info; Type: TABLE DATA; Schema: public; Owner: postgres
--

COPY public.ducklake_sort_info (sort_id, table_id, begin_snapshot, end_snapshot) FROM stdin;
\.


--
-- Data for Name: ducklake_table; Type: TABLE DATA; Schema: public; Owner: postgres
--

COPY public.ducklake_table (table_id, table_uuid, begin_snapshot, end_snapshot, schema_id, table_name, path, path_is_relative) FROM stdin;
1	01a253ea-6810-79bc-99b5-b1fdae5c78fd	1	\N	0	inlined	inlined/	t
2	01a253ea-6835-7902-9932-5487a51d76df	6	\N	0	nested	nested/	t
3	01a253ea-6855-708c-baa2-f623cdd768ca	10	\N	0	retyped	retyped/	t
4	01a253ea-686a-7d3f-a98c-88fcbab34811	13	\N	0	added	added/	t
\.


--
-- Data for Name: ducklake_table_column_stats; Type: TABLE DATA; Schema: public; Owner: postgres
--

COPY public.ducklake_table_column_stats (table_id, column_id, contains_null, contains_nan, min_value, max_value, extra_stats) FROM stdin;
1	1	f	\N	1	3	\N
1	2	f	\N	a	c	\N
2	1	f	\N	1	1	\N
2	3	f	\N	1	1	\N
2	4	f	\N	2	2	\N
3	1	f	f	0.5	19.1	\N
4	1	f	\N	2020-01-01 00:00:00.123456	2020-01-01 00:00:19.123456	\N
4	2	f	\N	2020-01-01 00:00:00.5+00	2020-01-01 00:00:00.5+00	\N
4	3	f	\N	0.1	19.1	\N
4	4	f	\N	2020-01-01 00:00:00.123	2020-01-01 00:00:00.123	\N
\.


--
-- Data for Name: ducklake_table_stats; Type: TABLE DATA; Schema: public; Owner: postgres
--

COPY public.ducklake_table_stats (table_id, record_count, next_row_id, file_size_bytes) FROM stdin;
1	3	3	0
2	1	1	0
3	20	20	272
4	20	20	944
\.


--
-- Data for Name: ducklake_tag; Type: TABLE DATA; Schema: public; Owner: postgres
--

COPY public.ducklake_tag (object_id, begin_snapshot, end_snapshot, key, value) FROM stdin;
\.


--
-- Data for Name: ducklake_view; Type: TABLE DATA; Schema: public; Owner: postgres
--

COPY public.ducklake_view (view_id, view_uuid, begin_snapshot, end_snapshot, schema_id, view_name, dialect, sql, column_aliases) FROM stdin;
\.


--
-- Name: ducklake_data_file ducklake_data_file_pkey; Type: CONSTRAINT; Schema: public; Owner: postgres
--

ALTER TABLE ONLY public.ducklake_data_file
    ADD CONSTRAINT ducklake_data_file_pkey PRIMARY KEY (data_file_id);


--
-- Name: ducklake_delete_file ducklake_delete_file_pkey; Type: CONSTRAINT; Schema: public; Owner: postgres
--

ALTER TABLE ONLY public.ducklake_delete_file
    ADD CONSTRAINT ducklake_delete_file_pkey PRIMARY KEY (delete_file_id);


--
-- Name: ducklake_schema ducklake_schema_pkey; Type: CONSTRAINT; Schema: public; Owner: postgres
--

ALTER TABLE ONLY public.ducklake_schema
    ADD CONSTRAINT ducklake_schema_pkey PRIMARY KEY (schema_id);


--
-- Name: ducklake_snapshot_changes ducklake_snapshot_changes_pkey; Type: CONSTRAINT; Schema: public; Owner: postgres
--

ALTER TABLE ONLY public.ducklake_snapshot_changes
    ADD CONSTRAINT ducklake_snapshot_changes_pkey PRIMARY KEY (snapshot_id);


--
-- Name: ducklake_snapshot ducklake_snapshot_pkey; Type: CONSTRAINT; Schema: public; Owner: postgres
--

ALTER TABLE ONLY public.ducklake_snapshot
    ADD CONSTRAINT ducklake_snapshot_pkey PRIMARY KEY (snapshot_id);


--
-- PostgreSQL database dump complete
--

\unrestrict Sas6ByHkseU3xDuzG7mPOrvrRjqQSIuWh9TQvgvP9xteUqQfuIRXDffagwM6D5r

