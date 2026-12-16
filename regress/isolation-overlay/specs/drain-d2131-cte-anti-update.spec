# drain (D2131, issue #198: Langfuse's backfill_manual_score_configs migration): a CTE whose plan is a Hash Right Anti Join
# (`WHERE NOT EXISTS` with the DISTINCT subquery hashed, score_configs probing) read by the statement's own UPDATE .. FROM.
# Gravity spools the anti join's drain into the CTE's store; the UPDATE reads only that store (its CTE Scan, the nested
# loop's outer) and takes its positions from its own scan of dca_scores. PostgreSQL runs such a CTE once: the UPDATE's
# EvalPlanQual hands the CTE Scan its stored row (ROW_MARK_COPY) and never runs the CTE again.
#  (a) a data-modifying CTE (INSERT .. RETURNING) as in the migration, and the controls: without the NOT EXISTS (no
#      drain), the same CTE read by a SELECT, and a VALUES INSERT read by a SELECT
#  (b) a read-only MATERIALIZED CTE holding the same anti join, read by the UPDATE
#  (c) s1 changes a dca_scores row the UPDATE then writes, before it runs: the UPDATE waits, and its recheck joins the newest
#      version with the CTE row it stored (a moved row no longer matches it and is skipped; the CTE is never run again:
#      no second config row, no row linked to another project's config)
# Expected output is PostgreSQL 18's (the C oracle).

setup
{
 CREATE TABLE dca_configs (id text PRIMARY KEY, project_id text NOT NULL, name text NOT NULL);
 CREATE TABLE dca_scores (id serial PRIMARY KEY, project_id text NOT NULL, name text NOT NULL, config_id text);
 INSERT INTO dca_scores (project_id, name)
 VALUES ('p1', 'manual-score'), ('p1', 'manual-score'), ('p2', 'manual-score'), ('p2', 'other'), ('p3', 'manual-score');
 INSERT INTO dca_configs VALUES ('cfg-p3', 'p3', 'manual-score');
}

teardown
{
 DROP TABLE dca_configs, dca_scores;
}

session s1
step s1b	{ BEGIN ISOLATION LEVEL READ COMMITTED; }
step s1name	{ UPDATE dca_scores SET name = 'other' WHERE id = 1; }
step s1move	{ UPDATE dca_scores SET project_id = 'p2' WHERE id = 1; }
step s1del	{ DELETE FROM dca_scores WHERE id = 2; }
step s1c	{ COMMIT; }

session s2
step s2plan
{
 EXPLAIN (COSTS OFF) WITH pc AS (
   INSERT INTO dca_configs (id, project_id, name)
   SELECT md5(random()::text || s.project_id), s.project_id, 'manual-score'
   FROM (SELECT DISTINCT project_id FROM dca_scores WHERE name = 'manual-score' AND config_id IS NULL) s
   WHERE NOT EXISTS (SELECT 1 FROM dca_configs sc WHERE sc.name = 'manual-score' AND sc.project_id = s.project_id)
   RETURNING id, project_id)
 UPDATE dca_scores SET config_id = pc.id FROM pc
 WHERE dca_scores.project_id = pc.project_id AND dca_scores.name = 'manual-score';
}
step s2a
{
 WITH pc AS (
   INSERT INTO dca_configs (id, project_id, name)
   SELECT md5(random()::text || s.project_id), s.project_id, 'manual-score'
   FROM (SELECT DISTINCT project_id FROM dca_scores WHERE name = 'manual-score' AND config_id IS NULL) s
   WHERE NOT EXISTS (SELECT 1 FROM dca_configs sc WHERE sc.name = 'manual-score' AND sc.project_id = s.project_id)
   RETURNING id, project_id)
 UPDATE dca_scores SET config_id = pc.id FROM pc
 WHERE dca_scores.project_id = pc.project_id AND dca_scores.name = 'manual-score';
}
step s2b
{
 WITH pc AS (
   INSERT INTO dca_configs (id, project_id, name)
   SELECT md5(random()::text || s.project_id), s.project_id, 'manual-score'
   FROM (SELECT DISTINCT project_id FROM dca_scores WHERE name = 'manual-score' AND config_id IS NULL) s
   RETURNING id, project_id)
 UPDATE dca_scores SET config_id = pc.id FROM pc
 WHERE dca_scores.project_id = pc.project_id AND dca_scores.name = 'manual-score';
}
step s2c
{
 WITH pc AS (
   INSERT INTO dca_configs (id, project_id, name)
   SELECT md5(random()::text || s.project_id), s.project_id, 'manual-score'
   FROM (SELECT DISTINCT project_id FROM dca_scores WHERE name = 'manual-score' AND config_id IS NULL) s
   WHERE NOT EXISTS (SELECT 1 FROM dca_configs sc WHERE sc.name = 'manual-score' AND sc.project_id = s.project_id)
   RETURNING id, project_id)
 SELECT count(*) FROM pc;
}
step s2d	{ WITH c AS (INSERT INTO dca_configs VALUES ('cfg-x', 'px', 'manual-score') RETURNING id) SELECT count(*) FROM c; }
step s2mat
{
 WITH pc AS MATERIALIZED (
   SELECT s.project_id
   FROM (SELECT DISTINCT project_id FROM dca_scores WHERE name = 'manual-score' AND config_id IS NULL) s
   WHERE NOT EXISTS (SELECT 1 FROM dca_configs sc WHERE sc.name = 'manual-score' AND sc.project_id = s.project_id))
 UPDATE dca_scores SET config_id = 'cfg-' || pc.project_id FROM pc
 WHERE dca_scores.project_id = pc.project_id AND dca_scores.name = 'manual-score';
}
step s2chk
{
 SELECT s.id, s.project_id, s.name, s.config_id IS NOT NULL AS has_config, s.config_id = c.id AS linked
 FROM dca_scores s LEFT JOIN dca_configs c ON c.project_id = s.project_id AND c.name = 'manual-score'
 ORDER BY s.id;
}
step s2cfg	{ SELECT project_id, name, count(*) FROM dca_configs GROUP BY project_id, name ORDER BY project_id; }
step s2mchk	{ SELECT id, project_id, name, config_id FROM dca_scores ORDER BY id; }

permutation s2plan
permutation s2a s2chk s2cfg
permutation s2b s2chk s2cfg
permutation s2c s2cfg
permutation s2d s2cfg
permutation s2mat s2mchk
permutation s1b s1name s2a s1c s2chk s2cfg
permutation s1b s1move s2a s1c s2chk s2cfg
permutation s1b s1del s2a s1c s2chk s2cfg
permutation s1b s1move s2mat s1c s2mchk
