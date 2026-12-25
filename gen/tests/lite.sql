Task.all: SELECT q0."id",q0."description",q0."note",q0."n",q0."rate",q0."done" FROM "tasks" AS q0
Task.find: SELECT q0."id",q0."description",q0."note",q0."n",q0."rate",q0."done" FROM "tasks" AS q0 WHERE q0."id" = ?1
Task.page: SELECT q0."id",q0."description" FROM "tasks" AS q0 WHERE q0."n" = ?1 AND q0."id" > ?2 ORDER BY q0."note" NULLS LAST,q0."id" DESC LIMIT 20 OFFSET ?2
Task.rest: SELECT q0."id",q0."description" FROM "tasks" AS q0 ORDER BY q0."id" LIMIT -1 OFFSET ?1
Task.search: SELECT q0."id" FROM "tasks" AS q0 WHERE ((?1 IS NULL) OR (q0."done" = ?1)) AND ((q0."description" = ?2) OR (?2 IS NULL)) AND q0."id" > ?3
Task.joined: SELECT q0."id",q0."description",q0."note",q0."n",q0."rate",q0."done",q1."id",q1."text" FROM "tasks" AS q0 LEFT JOIN "task_notes" AS q1 ON q0."id" = q1."id"
Task.sides: SELECT q0."id",q1."id",q2."id",q3."id" FROM "tasks" AS q0 RIGHT JOIN "tasks" AS q1 ON q0."id" = q1."id" FULL JOIN "tasks" AS q2 ON q1."id" = q2."id" RIGHT JOIN "tasks" AS q3 ON q2."id" = q3."id"
Task.groups: SELECT q0."note",COUNT(*),SUM(q0."n") FROM "tasks" AS q0 GROUP BY q0."note" HAVING COUNT(*) > 1
Task.sets: SELECT DISTINCT q0."id" FROM "tasks" AS q0 EXCEPT SELECT * FROM (SELECT q0."id" FROM "tasks" AS q0 INTERSECT SELECT * FROM (SELECT q0."id" FROM "tasks" AS q0 UNION ALL SELECT q0."id" FROM "tasks" AS q0) AS arm) AS arm ORDER BY 1 DESC NULLS LAST LIMIT 5
Task.known: WITH "one" AS (SELECT q0."id",q0."description",q0."note",q0."n",q0."rate",q0."done" FROM "tasks" AS q0 WHERE q0."id" = ?1) SELECT q0."id",EXISTS (SELECT q1."id" FROM "tasks" AS q1 WHERE q1."id" > q0."id") FROM "one" AS q0 UNION SELECT q0."id",q0."done" FROM "tasks" AS q0 ORDER BY 1
Task.is_known: SELECT EXISTS (SELECT 1 FROM "tasks" AS q0 WHERE q0."id" = ?1)
Edit.insert: INSERT INTO "tasks" AS q0 ("id","description","note","n","rate","done") VALUES (?1,?2,?3,?4,?5,?6)
Edit.put: INSERT INTO "tasks" AS q0 ("id","description","note","n","rate","done") VALUES (?1,'it''s',?2,-1,1.5e0,false) ON CONFLICT ("description","n") DO UPDATE SET "description" = EXCLUDED."description","n" = (q0."n" + 1) WHERE q0."description" <> EXCLUDED."description"
Edit.copy: INSERT INTO "tasks" AS q0 ("id","description","rate") SELECT (q0."id" + 10),q0."description",(q0."rate" * 2e0) FROM "tasks" AS q0 WHERE q0."id" >= ?1 ON CONFLICT DO NOTHING
Edit.twice: INSERT INTO "task_notes" AS q0 ("id") SELECT q0."id" FROM "tasks" AS q0 WHERE TRUE ON CONFLICT ("id") DO UPDATE SET "id" = EXCLUDED."id"
Edit.edit: UPDATE "tasks" AS q0 SET "description" = ?1,"done" = (NOT q0."done") WHERE q0."id" = (SELECT MAX(q1."id") FROM "tasks" AS q1 WHERE q1."id" < ?2) RETURNING "id","description"
Edit.take: UPDATE "tasks" AS q0 SET "note" = q1."text" FROM "task_notes" AS q1 WHERE q0."id" = q1."id"
Edit.drop: DELETE FROM "tasks" AS q0 WHERE q0."id" = ?1 RETURNING "id","description","note","n","rate","done"
Look.math: SELECT (((q0."n" + 1) * 2) - ?1),(q0."n" / 2),(q0."n" % 2),CAST(q0."n" AS bigint),(q0."n" <= 1),(((q0."n" >= 1) AND (q0."n" < 3)) OR q0."done"),((q0."n" <> 2) = q0."done") FROM "tasks" AS q0
Look.tests: SELECT (q0."note" IS NULL),(q0."note" IS NOT NULL),(q0."note" IS DISTINCT FROM ?1),(q0."note" IS NOT DISTINCT FROM ?1),((NOT (q0."n" = 1)) IS TRUE),(q0."done" IS FALSE),(q0."n" = (SELECT MAX(q1."n") FROM "tasks" AS q1)) FROM "tasks" AS q0 WHERE (q0."id" IN (SELECT q1."id" FROM "tasks" AS q1))
Look.folds: SELECT COUNT(*),COUNT(DISTINCT q0."note"),COUNT(q0."n") FILTER (WHERE (q0."n" > 1)),MIN(q0."n"),MAX(q0."n"),AVG(q0."rate") FROM "tasks" AS q0
Look.windows: SELECT ROW_NUMBER() OVER (PARTITION BY q0."done",q0."n" ORDER BY q0."id"),RANK() OVER (ORDER BY q0."note" DESC NULLS FIRST),DENSE_RANK() OVER (ORDER BY q0."note" ASC NULLS FIRST),LAG(q0."n") OVER (ORDER BY q0."id"),LEAD(q0."n",2) OVER (ORDER BY q0."note" NULLS LAST,q0."id"),COUNT(*) FILTER (WHERE q0."done") OVER () FROM "tasks" AS q0
Look.texts: SELECT coalesce(q0."note",'x'),concat(q0."description",'\'),abs(q0."n"),min(q0."n",4),max(4,q0."n") FROM "tasks" AS q0
Look.raw: SELECT id FROM tasks WHERE id = ?1 AND n = ?2
TaskNote.open: SELECT q0."id",q0."text" FROM "task_notes" AS q0 WHERE q0."state" = 'open'
Line.all: SELECT q0."type",q0."home_street",q0."home_city" FROM "main"."""log""" AS q0
Look.words: SELECT (q0."description" GLOB 'x*'),unixepoch() FROM "tasks" AS q0
