Data.reals: SELECT ceil(q0."n"),floor(q0."n"),power(q0."n",2),round(q0."n"),sqrt(q0."n") FROM "data" AS q0
Data.arrays: SELECT (q0."a")[1],array_length(q0."a",1),cardinality(q0."a"),(q0."a" @> ARRAY[q0."n",1]),(q0."a" && q0."a"),(q0."n" = ANY($1)),(q0."n" <> ALL($1)) FROM "data" AS q0
Data.words: SELECT lower(q0."s"),upper(q0."s"),trim(q0."s"),char_length(q0."s"),length(q0."s"),POSITION(q0."s" IN E'x'::text) FROM "data" AS q0
Data.edits: SELECT replace(q0."s",E'a'::text,E'b'::text),regexp_replace(q0."s",E'a'::text,E'b'::text),substring(q0."s",1,2),regexp_match(q0."s",E'a'::text) FROM "data" AS q0
Data.finds: SELECT (q0."s" LIKE E'a%'::text),(q0."s" ILIKE E'a%'::text),(q0."s" ~ E'a'::text),(NOT (q0."s" ~* E'a'::text)) FROM "data" AS q0
Data.search: SELECT (q0."s" @@ to_tsquery(E'a'::text)),(q0."s" @@ phraseto_tsquery(E'a'::text)),(q0."s" @@ plainto_tsquery(E'a'::text)),ts_rank(to_tsvector(q0."s"),websearch_to_tsquery(E'a'::text)) FROM "data" AS q0
Data.json: SELECT (q0."j" -> 'k'),(q0."j" #> ARRAY[q0."s",E'x'::text]),(q0."j" ->> 'k'),(q0."j" #>> ARRAY[q0."s"]) FROM "data" AS q0
Data.dates: SELECT CURRENT_DATE,CURRENT_TIMESTAMP,date_trunc(E'day'::text,(now() + INTERVAL '5 seconds')),date_part(E'hour'::text,CURRENT_TIME),date_part(E'year'::text,age(q0."day",CURRENT_DATE)),(q0."at" + INTERVAL '1 hour') FROM "data" AS q0
Part.first: SELECT DISTINCT ON (q0."n",q0."s") q0."n",q0."s" FROM "data" AS q0 ORDER BY q0."n",q0."s",q0."day"
Part.beside: SELECT q0."n",q1."n",q2.f0 FROM "data" AS q0 INNER JOIN LATERAL (SELECT q1."n",q1."s",q1."day" FROM "data" AS q1 WHERE q1."n" = q0."n" LIMIT 1) AS q1 ON true LEFT JOIN LATERAL (SELECT q2."n",q2."s" FROM "data" AS q2) AS q2(f0,f1) ON q2.f0 = q0."n"
Part.sets: SELECT q0."n" FROM "data" AS q0 EXCEPT ALL SELECT * FROM (SELECT q0."n" FROM "data" AS q0 INTERSECT ALL SELECT q0."n" FROM "data" AS q0) AS arm
Part.lend: SELECT q0."n",q0."s",q0."day" FROM "data" AS q0 WHERE q0."n" = $1 FOR UPDATE SKIP LOCKED
Part.hold: SELECT q0."n",q0."s",q0."day" FROM "data" AS q0 WHERE q0."n" = $1 FOR SHARE NOWAIT
Part.load: INSERT INTO "data" AS q0 ("n","s") SELECT * FROM UNNEST($1,$2)
Part.change: UPDATE "data" AS q0 SET "s" = input.f1 FROM UNNEST($1,$2) AS input(f0,f1) WHERE q0."n" = input.f0
Part.clean: DELETE FROM "data" AS q0 USING "data" AS q1 WHERE q0."n" > q1."n"
Part.moved: WITH "gone"(f0,f1) AS (DELETE FROM "data" AS q0 WHERE q0."n" = $1 RETURNING q0."n",q0."s") SELECT q0.f0,q0.f1 FROM "gone" AS q0
Part.clear: WITH gone AS (DELETE FROM data WHERE n = $1 RETURNING n) SELECT n FROM gone
Part.own: SELECT pay(1)
Kind.all: SELECT (((((((((q0."short" = '1'::int2) AND (q0."int" = -2)) AND (q0."long" = 3::int8)) AND (q0."long" = 3000000000)) AND (q0."real" = '0.1'::float4)) AND (q0."double" = '0.1'::float8)) AND (q0."real" = '0'::float4)) AND ('1'::int2 = q0."short")) AND (q0."long" = 5::int8)) FROM "kinds" AS q0
Data.values: SELECT coalesce(q0."s",E'it''s'::text),concat(q0."s",E'\\'::text),((least(q0."n",4) / 2) % 3),greatest(4,q0."n"),RANK() OVER (ORDER BY q0."s" DESC) FROM "data" AS q0
Part.page: SELECT q0."n" FROM "data" AS q0 ORDER BY q0."day" OFFSET $1
Part.edit: UPDATE "data" AS q0 SET "s" = E'a'::text WHERE q0."n" = $1 RETURNING q0."n"
