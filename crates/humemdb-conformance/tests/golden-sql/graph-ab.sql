-- case var.cycle (fixture toy)
-- query
SELECT "m26"."c8" AS "c27" FROM (SELECT "r13"."a" AS "c3", "r13"."b" AS "c8" FROM "knows" AS "r13" WHERE (("r13"."a" IS NOT NULL) AND ("r13"."b" IS NOT NULL)) UNION ALL SELECT "r17"."a" AS "c3", "r18"."b" AS "c8" FROM "knows" AS "r17" JOIN "knows" AS "r18" WHERE ((((("r17"."a" IS NOT NULL) AND ("r17"."b" IS NOT NULL)) AND ("r18"."a" = "r17"."b")) AND ("r18"."b" IS NOT NULL)) AND (NOT ("r17"."id" = "r18"."id"))) UNION ALL SELECT "r22"."a" AS "c3", "r25"."b" AS "c8" FROM "knows" AS "r22" JOIN "knows" AS "r24" JOIN "knows" AS "r25" WHERE ((((((((("r22"."a" IS NOT NULL) AND ("r22"."b" IS NOT NULL)) AND ("r24"."a" = "r22"."b")) AND ("r24"."b" IS NOT NULL)) AND ("r25"."a" = "r24"."b")) AND ("r25"."b" IS NOT NULL)) AND (NOT ("r22"."id" = "r24"."id"))) AND (NOT ("r22"."id" = "r25"."id"))) AND (NOT ("r24"."id" = "r25"."id")))) AS "m26" WHERE ("m26"."c3" = 1);

-- case var.undirected (fixture toy)
-- query
SELECT "m37"."c8" AS "c38" FROM (SELECT "r13"."a" AS "c3", "r13"."b" AS "c8" FROM "knows" AS "r13" WHERE (("r13"."a" IS NOT NULL) AND ("r13"."b" IS NOT NULL)) UNION ALL SELECT "r16"."b" AS "c3", "r16"."a" AS "c8" FROM "knows" AS "r16" WHERE ((("r16"."a" IS NOT NULL) AND ("r16"."b" IS NOT NULL)) AND (NOT ("r16"."a" = "r16"."b"))) UNION ALL SELECT "r20"."a" AS "c3", "r21"."b" AS "c8" FROM "knows" AS "r20" JOIN "knows" AS "r21" WHERE ((((("r20"."a" IS NOT NULL) AND ("r20"."b" IS NOT NULL)) AND ("r21"."a" = "r20"."b")) AND ("r21"."b" IS NOT NULL)) AND (NOT ("r20"."id" = "r21"."id"))) UNION ALL SELECT "r25"."a" AS "c3", "r26"."a" AS "c8" FROM "knows" AS "r25" JOIN "knows" AS "r26" WHERE (((((("r25"."a" IS NOT NULL) AND ("r25"."b" IS NOT NULL)) AND ("r26"."a" IS NOT NULL)) AND ("r26"."b" = "r25"."b")) AND (NOT ("r26"."a" = "r25"."b"))) AND (NOT ("r25"."id" = "r26"."id"))) UNION ALL SELECT "r30"."b" AS "c3", "r31"."b" AS "c8" FROM "knows" AS "r30" JOIN "knows" AS "r31" WHERE (((((("r30"."a" IS NOT NULL) AND ("r30"."b" IS NOT NULL)) AND (NOT ("r30"."a" = "r30"."b"))) AND ("r31"."a" = "r30"."a")) AND ("r31"."b" IS NOT NULL)) AND (NOT ("r30"."id" = "r31"."id"))) UNION ALL SELECT "r35"."b" AS "c3", "r36"."a" AS "c8" FROM "knows" AS "r35" JOIN "knows" AS "r36" WHERE ((((((("r35"."a" IS NOT NULL) AND ("r35"."b" IS NOT NULL)) AND (NOT ("r35"."a" = "r35"."b"))) AND ("r36"."a" IS NOT NULL)) AND ("r36"."b" = "r35"."a")) AND (NOT ("r36"."a" = "r35"."a"))) AND (NOT ("r35"."id" = "r36"."id")))) AS "m37" WHERE ("m37"."c3" = 3);

-- case var.unbounded (fixture toy)
-- query
SELECT count(*) AS "c21" FROM (SELECT "n11"."id" AS "c3" FROM "person" AS "n11" JOIN "person" AS "n12" JOIN (WITH RECURSIVE "humemdb_walk13"("s1", "t", "k1", "d", "u") AS (SELECT "n14"."id" AS "s1", 1 AS "t", "n14"."id" AS "k1", 0 AS "d", ',' AS "u" FROM "person" AS "n14" WHERE ("n14"."id" = 1) UNION ALL SELECT "w15"."s1" AS "s1", 1 AS "t", "r18"."b" AS "k1", ("w15"."d" + 1) AS "d", "w15"."u" || ('0:' || typeof("r18"."id") || hex("r18"."id")) || ',' AS "u" FROM "humemdb_walk13" AS "w15" JOIN "knows" AS "r18" WHERE ((((("w15"."t" = 1) AND ("r18"."a" = (+ "w15"."k1"))) AND ("r18"."a" IS NOT NULL)) AND ("r18"."b" IS NOT NULL)) AND instr("w15"."u", ',' || ('0:' || typeof("r18"."id") || hex("r18"."id")) || ',') = 0) ORDER BY 4 DESC) SELECT "s1", "k1", "d" FROM "humemdb_walk13" WHERE "t" = 1 AND "d" >= 1) AS "q19" WHERE (("n11"."id" = (+ "q19"."s1")) AND ("n12"."id" = (+ "q19"."k1")))) AS "m20" WHERE ("m20"."c3" = 1);

-- case var.zero (fixture toy)
-- query
SELECT "m16"."c8" AS "c17" FROM (SELECT "n11"."id" AS "c3", "n12"."id" AS "c8" FROM "person" AS "n11" JOIN "person" AS "n12" WHERE ("n11"."id" = "n12"."id") UNION ALL SELECT "r15"."a" AS "c3", "r15"."b" AS "c8" FROM "knows" AS "r15" WHERE (("r15"."a" IS NOT NULL) AND ("r15"."b" IS NOT NULL))) AS "m16" WHERE ("m16"."c3" = 5);

-- case var.rel_list (fixture toy)
-- refused: read.var_length.bounded

-- case var.long_chain (fixture chain)
-- query
SELECT count(*) AS "c17", coalesce(max("m16"."c6") FILTER (WHERE (NOT (typeof("m16"."c6") = 'text'))), max("m16"."c6")) AS "c18" FROM (SELECT "n7"."i" AS "c3", "n8"."i" AS "c6" FROM "step" AS "n7" JOIN "step" AS "n8" JOIN (WITH RECURSIVE "humemdb_walk9"("s1", "t", "k1", "d", "u") AS (SELECT "n10"."i" AS "s1", 0 AS "t", "n10"."i" AS "k1", 0 AS "d", ',' AS "u" FROM "step" AS "n10" WHERE ("n10"."i" = 0) UNION ALL SELECT "w11"."s1" AS "s1", 0 AS "t", "r14"."b" AS "k1", ("w11"."d" + 1) AS "d", "w11"."u" || ('0:' || typeof("r14"."rowid") || hex("r14"."rowid")) || ',' AS "u" FROM "humemdb_walk9" AS "w11" JOIN "next" AS "r14" WHERE ((((("w11"."t" = 0) AND ("r14"."a" = (+ "w11"."k1"))) AND ("r14"."a" IS NOT NULL)) AND ("r14"."b" IS NOT NULL)) AND instr("w11"."u", ',' || ('0:' || typeof("r14"."rowid") || hex("r14"."rowid")) || ',') = 0) ORDER BY 4 DESC) SELECT "s1", "k1", "d" FROM "humemdb_walk9" WHERE "t" = 0 AND "d" >= 1) AS "q15" WHERE (("n7"."i" = (+ "q15"."s1")) AND ("n8"."i" = (+ "q15"."k1")))) AS "m16" WHERE ("m16"."c3" = 0);

-- case uniq.one_pattern (fixture toy)
-- query
SELECT "m29"."c3" AS "c30", "m29"."c12" AS "c31", "m29"."c21" AS "c32" FROM (SELECT "r27"."a" AS "c3", "r27"."b" AS "c12", "r28"."a" AS "c21" FROM "knows" AS "r27" JOIN "knows" AS "r28" WHERE ((((("r27"."a" IS NOT NULL) AND ("r27"."b" IS NOT NULL)) AND ("r28"."a" IS NOT NULL)) AND ("r28"."b" = "r27"."b")) AND (NOT ("r27"."id" = "r28"."id")))) AS "m29";

-- case uniq.comma (fixture toy)
-- query
SELECT count(*) AS "c36" FROM (SELECT 1 FROM "knows" AS "r33" JOIN "knows" AS "r34" WHERE ((((("r33"."a" IS NOT NULL) AND ("r33"."b" IS NOT NULL)) AND ("r34"."a" IS NOT NULL)) AND ("r34"."b" IS NOT NULL)) AND (NOT ("r33"."id" = "r34"."id")))) AS "m35";

-- case uniq.two_clauses (fixture toy)
-- query
SELECT count(*) AS "c37" FROM (SELECT 1 FROM "knows" AS "r17" WHERE (("r17"."a" IS NOT NULL) AND ("r17"."b" IS NOT NULL))) AS "m18" JOIN (SELECT 1 FROM "knows" AS "r35" WHERE (("r35"."a" IS NOT NULL) AND ("r35"."b" IS NOT NULL))) AS "m36";

-- case uniq.nodes_repeat (fixture toy)
-- query
SELECT "m29"."c3" AS "c30", "m29"."c12" AS "c31", "m29"."c21" AS "c32" FROM (SELECT "r27"."a" AS "c3", "r27"."b" AS "c12", "r28"."b" AS "c21" FROM "knows" AS "r27" JOIN "knows" AS "r28" WHERE ((((("r27"."a" IS NOT NULL) AND ("r27"."b" IS NOT NULL)) AND ("r28"."a" = "r27"."b")) AND ("r28"."b" IS NOT NULL)) AND (NOT ("r27"."id" = "r28"."id")))) AS "m29";

-- case dir.selfloop (fixture toy)
-- query
SELECT "m31"."c8" AS "c32", "m31"."c22" AS "c33" FROM (SELECT "r27"."a" AS "c3", "r27"."id" AS "c8", "r27"."b" AS "c22" FROM "knows" AS "r27" WHERE (("r27"."a" IS NOT NULL) AND ("r27"."b" IS NOT NULL)) UNION ALL SELECT "r30"."b" AS "c3", "r30"."id" AS "c8", "r30"."a" AS "c22" FROM "knows" AS "r30" WHERE ((("r30"."a" IS NOT NULL) AND ("r30"."b" IS NOT NULL)) AND (NOT ("r30"."a" = "r30"."b")))) AS "m31" WHERE ("m31"."c3" = 3);

-- case dir.two_hop (fixture toy)
-- query
SELECT "m44"."c21" AS "c45" FROM (SELECT "r27"."a" AS "c3", "r28"."b" AS "c21" FROM "knows" AS "r27" JOIN "knows" AS "r28" WHERE ((((("r27"."a" IS NOT NULL) AND ("r27"."b" IS NOT NULL)) AND ("r28"."a" = "r27"."b")) AND ("r28"."b" IS NOT NULL)) AND (NOT ("r27"."id" = "r28"."id"))) UNION ALL SELECT "r32"."a" AS "c3", "r33"."a" AS "c21" FROM "knows" AS "r32" JOIN "knows" AS "r33" WHERE (((((("r32"."a" IS NOT NULL) AND ("r32"."b" IS NOT NULL)) AND ("r33"."a" IS NOT NULL)) AND ("r33"."b" = "r32"."b")) AND (NOT ("r33"."a" = "r32"."b"))) AND (NOT ("r32"."id" = "r33"."id"))) UNION ALL SELECT "r37"."b" AS "c3", "r38"."b" AS "c21" FROM "knows" AS "r37" JOIN "knows" AS "r38" WHERE (((((("r37"."a" IS NOT NULL) AND ("r37"."b" IS NOT NULL)) AND (NOT ("r37"."a" = "r37"."b"))) AND ("r38"."a" = "r37"."a")) AND ("r38"."b" IS NOT NULL)) AND (NOT ("r37"."id" = "r38"."id"))) UNION ALL SELECT "r42"."b" AS "c3", "r43"."a" AS "c21" FROM "knows" AS "r42" JOIN "knows" AS "r43" WHERE ((((((("r42"."a" IS NOT NULL) AND ("r42"."b" IS NOT NULL)) AND (NOT ("r42"."a" = "r42"."b"))) AND ("r43"."a" IS NOT NULL)) AND ("r43"."b" = "r42"."a")) AND (NOT ("r43"."a" = "r42"."a"))) AND (NOT ("r42"."id" = "r43"."id")))) AS "m44" WHERE ("m44"."c3" = 1);

-- case opt.whole (fixture toy)
-- query
SELECT "m7"."c3" AS "c33", "m32"."c19" AS "c34", "m32"."c26" AS "c35" FROM (SELECT "n6"."id" AS "c1", "n6"."id" AS "c3" FROM "person" AS "n6") AS "m7" LEFT JOIN (SELECT "r31"."a" AS "c8", "n29"."id" AS "c19", "n29"."city_id" AS "c26" FROM "person" AS "n29" JOIN "knows" AS "r31" WHERE ((("r31"."a" IS NOT NULL) AND ("r31"."b" = "n29"."id")) AND ("n29"."city_id" IS NOT NULL))) AS "m32" ON ("m7"."c1" = "m32"."c8");

-- case opt.where (fixture toy)
-- query
SELECT "m7"."c3" AS "c36", "m35"."c29" AS "c37" FROM (SELECT "n6"."id" AS "c1", "n6"."id" AS "c3" FROM "person" AS "n6") AS "m7" LEFT JOIN (SELECT "r34"."a" AS "c8", "r34"."since" AS "c16", "r34"."b" AS "c29" FROM "knows" AS "r34" WHERE (("r34"."a" IS NOT NULL) AND ("r34"."b" IS NOT NULL))) AS "m35" ON (("m7"."c1" = "m35"."c8") AND (("m35"."c16" > 2020) AND ((+ "m35"."c16") < '')));

-- case opt.count (fixture toy)
-- query
SELECT "m7"."c3" AS "c36", count("m35"."c13") AS "c37", count(*) AS "c38" FROM (SELECT "n6"."id" AS "c1", "n6"."id" AS "c3" FROM "person" AS "n6") AS "m7" LEFT JOIN (SELECT "r34"."a" AS "c8", "r34"."id" AS "c13" FROM "knows" AS "r34" WHERE (("r34"."a" IS NOT NULL) AND ("r34"."b" IS NOT NULL))) AS "m35" ON ("m7"."c1" = "m35"."c8") GROUP BY "m7"."c3";

-- case null.neq (fixture toy)
-- query
SELECT "m7"."c3" AS "c8" FROM (SELECT "n6"."id" AS "c3", "n6"."age" AS "c5" FROM "person" AS "n6") AS "m7" WHERE ("m7"."c5" <> 30);

-- case null.in (fixture toy)
-- query
SELECT "m7"."c3" AS "c8", ("m7"."c5" IN (30, NULL)) AS "c9" FROM (SELECT "n6"."id" AS "c3", "n6"."age" AS "c5" FROM "person" AS "n6") AS "m7";

-- case null.order (fixture toy)
-- query
SELECT "m7"."c3" AS "c8" FROM (SELECT "n6"."id" AS "c3", "n6"."age" AS "c5" FROM "person" AS "n6") AS "m7" ORDER BY CASE WHEN ("m7"."c5" < CAST('' AS BLOB)) THEN ("m7"."c5" < '') END DESC NULLS FIRST, "m7"."c5" DESC NULLS FIRST, CASE WHEN ("c8" < CAST('' AS BLOB)) THEN ("c8" < '') END ASC NULLS LAST, "c8" ASC NULLS LAST;

-- case null.literals (fixture toy)
-- query
SELECT (NULL = NULL) AS "c1", (NULL <> NULL) AS "c2", (1 < NULL) AS "c3";

-- case type.int_string (fixture toy)
-- query
SELECT "m7"."c3" AS "c8" FROM (SELECT "n6"."id" AS "c3", "n6"."age" AS "c5" FROM "person" AS "n6") AS "m7" WHERE CASE WHEN (("m7"."c5" IS NULL) OR ('30' IS NULL)) THEN NULL ELSE 0 END;

-- case type.cross (fixture toy)
-- refused: read.where

-- case num.arithmetic (fixture toy)
-- query
SELECT (7 / 2) AS "c1", (-7 / 2) AS "c2", humemdb_mod(-7, 3) AS "c3", (7.0 / 2) AS "c4", humemdb_pow(CAST(2 AS REAL), 3) AS "c5";

-- case num.div_zero (fixture toy)
-- error: ArithmeticError

-- case str.contains (fixture toy)
-- query
SELECT "m7"."c3" AS "c8" FROM (SELECT "n6"."id" AS "c3", "n6"."name" AS "c4" FROM "person" AS "n6") AS "m7" WHERE (instr("m7"."c4", '_100%') > 0);

-- case agg.empty (fixture toy)
-- query
SELECT coalesce(sum(humemdb_number_only("m7"."c5")), 0) AS "c8", avg(humemdb_number_only("m7"."c5")) AS "c9", count("m7"."c1") AS "c10", json_group_array("m7"."c5") FILTER (WHERE ("m7"."c5" IS NOT NULL)) AS "c11" FROM (SELECT "n6"."id" AS "c1", "n6"."id" AS "c3", "n6"."age" AS "c5" FROM "person" AS "n6") AS "m7" WHERE (("m7"."c3" > 99) AND ((+ "m7"."c3") < ''));

-- case unknown.label (fixture toy)
-- query
SELECT NULL AS "c4" FROM (SELECT 1 WHERE 0) AS "m3";

-- case unknown.type (fixture toy)
-- query
SELECT NULL AS "c8" FROM (SELECT 1 WHERE 0) AS "m7" WHERE (NULL = 1);

-- case unknown.property (fixture toy)
-- query
SELECT "m7"."c3" AS "c8" FROM (SELECT "n6"."id" AS "c3" FROM "person" AS "n6") AS "m7" WHERE (NULL > 1);

-- case param.list (fixture toy)
-- query, binds ?1=$ids (json)
SELECT "m7"."c3" AS "c8" FROM (SELECT "n6"."id" AS "c3" FROM "person" AS "n6") AS "m7" WHERE ("m7"."c3" IN (SELECT value FROM json_each(?1)));

-- case param.quote (fixture toy)
-- query, binds ?1=$n
SELECT "m7"."c3" AS "c8" FROM (SELECT "n6"."id" AS "c3", "n6"."name" AS "c4" FROM "person" AS "n6") AS "m7" WHERE ("m7"."c4" = ?1);

-- case param.missing (fixture toy)
-- query, binds ?1=$missing
SELECT "m7"."c3" AS "c8" FROM (SELECT "n6"."id" AS "c3" FROM "person" AS "n6") AS "m7" WHERE ("m7"."c3" = ?1);

-- case own.s12 (fixture memory0)
-- query
SELECT "m15"."c11" AS "c31", "m15"."c12" AS "c32" FROM (SELECT "n13"."name" AS "c4", "n14"."id" AS "c8", "n14"."predicate" AS "c11", "n14"."object" AS "c12", "n14"."superseded_by" AS "c8_superseded_by" FROM "person" AS "n13" JOIN "fact" AS "n14" WHERE ("n14"."subject_id" = "n13"."id")) AS "m15" WHERE (("m15"."c4" = 'Ada') AND (NOT (("m15"."c8" IS NOT NULL) AND ("m15"."c8_superseded_by" IS NOT NULL)))) ORDER BY "c31" ASC NULLS LAST, "c32" ASC NULLS LAST;

-- case own.s13 (fixture memory0)
-- query
SELECT "m31"."c7" AS "c32", CASE WHEN ("m31"."c20" IS NULL) THEN NULL ELSE json("m31"."c21") END AS "c33", coalesce(NULL, "m31"."c26", "m31"."c24") AS "c34" FROM (SELECT "n27"."name" AS "c4", 'AUTHOR' AS "c7", json_array('message', CASE typeof("n28"."id") WHEN 'blob' THEN json_object('blob', hex("n28"."id")) WHEN 'text' THEN ("n28"."id" || '') ELSE "n28"."id" END) AS "c20", '["Message"]' AS "c21", "n28"."text" AS "c24", NULL AS "c26" FROM "person" AS "n27" JOIN "message" AS "n28" WHERE ("n28"."author_id" = "n27"."id") UNION ALL SELECT "n29"."name" AS "c4", 'ABOUT' AS "c7", json_array('fact', CASE typeof("n30"."id") WHEN 'blob' THEN json_object('blob', hex("n30"."id")) WHEN 'text' THEN ("n30"."id" || '') ELSE "n30"."id" END) AS "c20", '["Fact"]' AS "c21", NULL AS "c24", "n30"."object" AS "c26" FROM "person" AS "n29" JOIN "fact" AS "n30" WHERE ("n30"."subject_id" = "n29"."id")) AS "m31" WHERE ("m31"."c4" = 'Ada');

-- case own.s14 (fixture memory0)
-- query
SELECT "m31"."c8" AS "c32", "m31"."c10" AS "c33" FROM (SELECT "n11"."id" AS "c3", "n12"."id" AS "c8", "n12"."object" AS "c10" FROM "fact" AS "n11" JOIN "fact" AS "n12" WHERE ("n11"."superseded_by" = "n12"."id") UNION ALL SELECT "n13"."id" AS "c3", "n14"."id" AS "c8", "n14"."object" AS "c10" FROM "fact" AS "n13" JOIN "fact" AS "n14" JOIN "fact" AS "n15" WHERE ((("n13"."superseded_by" = "n15"."id") AND ("n15"."superseded_by" = "n14"."id")) AND (NOT ("n13"."id" = "n15"."id"))) UNION ALL SELECT "n16"."id" AS "c3", "n17"."id" AS "c8", "n17"."object" AS "c10" FROM "fact" AS "n16" JOIN "fact" AS "n17" JOIN "fact" AS "n18" JOIN "fact" AS "n19" WHERE (((((("n16"."superseded_by" = "n18"."id") AND ("n18"."superseded_by" = "n19"."id")) AND ("n19"."superseded_by" = "n17"."id")) AND (NOT ("n16"."id" = "n18"."id"))) AND (NOT ("n16"."id" = "n19"."id"))) AND (NOT ("n18"."id" = "n19"."id"))) UNION ALL SELECT "n20"."id" AS "c3", "n21"."id" AS "c8", "n21"."object" AS "c10" FROM "fact" AS "n20" JOIN "fact" AS "n21" JOIN "fact" AS "n22" JOIN "fact" AS "n23" JOIN "fact" AS "n24" WHERE (((((((((("n20"."superseded_by" = "n22"."id") AND ("n22"."superseded_by" = "n23"."id")) AND ("n23"."superseded_by" = "n24"."id")) AND ("n24"."superseded_by" = "n21"."id")) AND (NOT ("n20"."id" = "n22"."id"))) AND (NOT ("n20"."id" = "n23"."id"))) AND (NOT ("n20"."id" = "n24"."id"))) AND (NOT ("n22"."id" = "n23"."id"))) AND (NOT ("n22"."id" = "n24"."id"))) AND (NOT ("n23"."id" = "n24"."id"))) UNION ALL SELECT "n25"."id" AS "c3", "n26"."id" AS "c8", "n26"."object" AS "c10" FROM "fact" AS "n25" JOIN "fact" AS "n26" JOIN "fact" AS "n27" JOIN "fact" AS "n28" JOIN "fact" AS "n29" JOIN "fact" AS "n30" WHERE ((((((((((((((("n25"."superseded_by" = "n27"."id") AND ("n27"."superseded_by" = "n28"."id")) AND ("n28"."superseded_by" = "n29"."id")) AND ("n29"."superseded_by" = "n30"."id")) AND ("n30"."superseded_by" = "n26"."id")) AND (NOT ("n25"."id" = "n27"."id"))) AND (NOT ("n25"."id" = "n28"."id"))) AND (NOT ("n25"."id" = "n29"."id"))) AND (NOT ("n25"."id" = "n30"."id"))) AND (NOT ("n27"."id" = "n28"."id"))) AND (NOT ("n27"."id" = "n29"."id"))) AND (NOT ("n27"."id" = "n30"."id"))) AND (NOT ("n28"."id" = "n29"."id"))) AND (NOT ("n28"."id" = "n30"."id"))) AND (NOT ("n29"."id" = "n30"."id")))) AS "m31" WHERE ("m31"."c3" = 4);

-- case own.used (fixture memory0)
-- query
SELECT "m27"."c3" AS "c28", "m27"."c22" AS "c29", "m27"."c8" AS "c30" FROM (SELECT "r26"."message_id" AS "c3", "r26"."ok" AS "c8", "n25"."name" AS "c22" FROM "tool" AS "n25" JOIN "message_tool" AS "r26" WHERE (("r26"."message_id" IS NOT NULL) AND ("r26"."tool_id" = "n25"."id"))) AS "m27";

-- case hunt.float_text (fixture toy)
-- query
SELECT humemdb_text((0.1 + 0.2)) AS "c1";

-- case hunt.case_simple_cross_type (fixture toy)
-- query
SELECT 'miss' AS "c8" FROM (SELECT "n6"."id" AS "c3" FROM "person" AS "n6") AS "m7" WHERE ("m7"."c3" = 1);

-- case hunt.union_distinct (fixture toy)
-- query
SELECT "m7"."c5" AS "c8" FROM (SELECT "n6"."age" AS "c5" FROM "person" AS "n6") AS "m7" WHERE ("m7"."c5" = 30) UNION SELECT "m17"."c15" AS "c18" FROM (SELECT "n16"."age" AS "c15" FROM "person" AS "n16") AS "m17" WHERE ("m17"."c15" = 30);

-- case hunt.collect_skips_null (fixture toy)
-- query
SELECT json_array_length(json_group_array("m7"."c5") FILTER (WHERE ("m7"."c5" IS NOT NULL))) AS "c8", json_array_length(json_group_array(DISTINCT "m7"."c5") FILTER (WHERE ("m7"."c5" IS NOT NULL))) AS "c9" FROM (SELECT "n6"."age" AS "c5" FROM "person" AS "n6") AS "m7";

-- case hunt.chained_comparison (fixture toy)
-- query
SELECT "m7"."c3" AS "c8" FROM (SELECT "n6"."id" AS "c3", "n6"."age" AS "c5" FROM "person" AS "n6") AS "m7" WHERE (((26 < "m7"."c5") AND ((+ "m7"."c5") < '')) AND (("m7"."c5" < 40) AND ((+ "m7"."c5") < '')));

-- case hunt2.undirected_self_loop (fixture toy)
-- query
SELECT "m31"."c8" AS "c32", "m31"."c22" AS "c33" FROM (SELECT "r27"."a" AS "c3", "r27"."id" AS "c8", "r27"."b" AS "c22" FROM "knows" AS "r27" WHERE (("r27"."a" IS NOT NULL) AND ("r27"."b" IS NOT NULL)) UNION ALL SELECT "r30"."b" AS "c3", "r30"."id" AS "c8", "r30"."a" AS "c22" FROM "knows" AS "r30" WHERE ((("r30"."a" IS NOT NULL) AND ("r30"."b" IS NOT NULL)) AND (NOT ("r30"."a" = "r30"."b")))) AS "m31" WHERE ("m31"."c3" = 3);

-- case hunt2.rel_unique_directed (fixture toy)
-- query
SELECT "m49"."c8" AS "c50", "m49"."c27" AS "c51" FROM (SELECT "r47"."a" AS "c3", "r47"."id" AS "c8", "r48"."id" AS "c27" FROM "knows" AS "r47" JOIN "knows" AS "r48" WHERE ((((("r47"."a" IS NOT NULL) AND ("r47"."b" IS NOT NULL)) AND ("r48"."a" IS NOT NULL)) AND ("r48"."b" = "r47"."b")) AND (NOT ("r47"."id" = "r48"."id")))) AS "m49" WHERE ("m49"."c3" = 1);

-- case hunt2.rel_unique_undirected (fixture toy)
-- query
SELECT "m64"."c8" AS "c65", "m64"."c27" AS "c66", "m64"."c41" AS "c67" FROM (SELECT "r47"."a" AS "c3", "r47"."id" AS "c8", "r48"."id" AS "c27", "r48"."b" AS "c41" FROM "knows" AS "r47" JOIN "knows" AS "r48" WHERE ((((("r47"."a" IS NOT NULL) AND ("r47"."b" IS NOT NULL)) AND ("r48"."a" = "r47"."b")) AND ("r48"."b" IS NOT NULL)) AND (NOT ("r47"."id" = "r48"."id"))) UNION ALL SELECT "r52"."a" AS "c3", "r52"."id" AS "c8", "r53"."id" AS "c27", "r53"."a" AS "c41" FROM "knows" AS "r52" JOIN "knows" AS "r53" WHERE (((((("r52"."a" IS NOT NULL) AND ("r52"."b" IS NOT NULL)) AND ("r53"."a" IS NOT NULL)) AND ("r53"."b" = "r52"."b")) AND (NOT ("r53"."a" = "r52"."b"))) AND (NOT ("r52"."id" = "r53"."id"))) UNION ALL SELECT "r57"."b" AS "c3", "r57"."id" AS "c8", "r58"."id" AS "c27", "r58"."b" AS "c41" FROM "knows" AS "r57" JOIN "knows" AS "r58" WHERE (((((("r57"."a" IS NOT NULL) AND ("r57"."b" IS NOT NULL)) AND (NOT ("r57"."a" = "r57"."b"))) AND ("r58"."a" = "r57"."a")) AND ("r58"."b" IS NOT NULL)) AND (NOT ("r57"."id" = "r58"."id"))) UNION ALL SELECT "r62"."b" AS "c3", "r62"."id" AS "c8", "r63"."id" AS "c27", "r63"."a" AS "c41" FROM "knows" AS "r62" JOIN "knows" AS "r63" WHERE ((((((("r62"."a" IS NOT NULL) AND ("r62"."b" IS NOT NULL)) AND (NOT ("r62"."a" = "r62"."b"))) AND ("r63"."a" IS NOT NULL)) AND ("r63"."b" = "r62"."a")) AND (NOT ("r63"."a" = "r62"."a"))) AND (NOT ("r62"."id" = "r63"."id")))) AS "m64" WHERE ("m64"."c3" = 4);

-- case hunt2.rel_unique_comma (fixture toy)
-- query
SELECT "m64"."c8" AS "c65", "m64"."c27" AS "c66" FROM (SELECT "r47"."a" AS "c3", "r47"."id" AS "c8", "r48"."id" AS "c27", "r48"."b" AS "c41" FROM "knows" AS "r47" JOIN "knows" AS "r48" WHERE ((((("r47"."a" IS NOT NULL) AND ("r47"."b" IS NOT NULL)) AND ("r48"."a" = "r47"."b")) AND ("r48"."b" IS NOT NULL)) AND (NOT ("r47"."id" = "r48"."id"))) UNION ALL SELECT "r52"."a" AS "c3", "r52"."id" AS "c8", "r53"."id" AS "c27", "r53"."a" AS "c41" FROM "knows" AS "r52" JOIN "knows" AS "r53" WHERE (((((("r52"."a" IS NOT NULL) AND ("r52"."b" IS NOT NULL)) AND ("r53"."a" IS NOT NULL)) AND ("r53"."b" = "r52"."b")) AND (NOT ("r53"."a" = "r52"."b"))) AND (NOT ("r52"."id" = "r53"."id"))) UNION ALL SELECT "r57"."b" AS "c3", "r57"."id" AS "c8", "r58"."id" AS "c27", "r58"."b" AS "c41" FROM "knows" AS "r57" JOIN "knows" AS "r58" WHERE (((((("r57"."a" IS NOT NULL) AND ("r57"."b" IS NOT NULL)) AND (NOT ("r57"."a" = "r57"."b"))) AND ("r58"."a" = "r57"."a")) AND ("r58"."b" IS NOT NULL)) AND (NOT ("r57"."id" = "r58"."id"))) UNION ALL SELECT "r62"."b" AS "c3", "r62"."id" AS "c8", "r63"."id" AS "c27", "r63"."a" AS "c41" FROM "knows" AS "r62" JOIN "knows" AS "r63" WHERE ((((((("r62"."a" IS NOT NULL) AND ("r62"."b" IS NOT NULL)) AND (NOT ("r62"."a" = "r62"."b"))) AND ("r63"."a" IS NOT NULL)) AND ("r63"."b" = "r62"."a")) AND (NOT ("r63"."a" = "r62"."a"))) AND (NOT ("r62"."id" = "r63"."id")))) AS "m64" WHERE (("m64"."c3" = 4) AND ("m64"."c41" = 4));

-- case hunt2.rel_separate_match (fixture toy)
-- query
SELECT "m31"."c8" AS "c63", "m62"."c39" AS "c64" FROM (SELECT "r27"."a" AS "c3", "r27"."id" AS "c8", "r27"."b" AS "c20" FROM "knows" AS "r27" WHERE (("r27"."a" IS NOT NULL) AND ("r27"."b" IS NOT NULL)) UNION ALL SELECT "r30"."b" AS "c3", "r30"."id" AS "c8", "r30"."a" AS "c20" FROM "knows" AS "r30" WHERE ((("r30"."a" IS NOT NULL) AND ("r30"."b" IS NOT NULL)) AND (NOT ("r30"."a" = "r30"."b")))) AS "m31" JOIN (SELECT "r58"."a" AS "c32", "r58"."id" AS "c39", "r58"."b" AS "c53" FROM "knows" AS "r58" WHERE (("r58"."a" IS NOT NULL) AND ("r58"."b" IS NOT NULL)) UNION ALL SELECT "r61"."b" AS "c32", "r61"."id" AS "c39", "r61"."a" AS "c53" FROM "knows" AS "r61" WHERE ((("r61"."a" IS NOT NULL) AND ("r61"."b" IS NOT NULL)) AND (NOT ("r61"."a" = "r61"."b")))) AS "m62" ON ("m31"."c20" = "m62"."c32") WHERE ("m31"."c3" = 4) AND ("m62"."c53" = 4);

-- case hunt2.optional_where (fixture toy)
-- query
SELECT "m7"."c3" AS "c26", "m25"."c19" AS "c27" FROM (SELECT "n6"."id" AS "c1", "n6"."id" AS "c3" FROM "person" AS "n6") AS "m7" LEFT JOIN (SELECT "r24"."a" AS "c8", "r24"."b" AS "c19" FROM "knows" AS "r24" WHERE (("r24"."a" IS NOT NULL) AND ("r24"."b" IS NOT NULL))) AS "m25" ON (("m7"."c1" = "m25"."c8") AND ("m25"."c19" = 2));

-- case hunt2.optional_count (fixture toy)
-- query
SELECT "m7"."c3" AS "c26", count("m25"."c17") AS "c27" FROM (SELECT "n6"."id" AS "c1", "n6"."id" AS "c3" FROM "person" AS "n6") AS "m7" LEFT JOIN (SELECT "r24"."a" AS "c8", "r24"."b" AS "c17" FROM "knows" AS "r24" WHERE (("r24"."a" IS NOT NULL) AND ("r24"."b" IS NOT NULL))) AS "m25" ON ("m7"."c1" = "m25"."c8") GROUP BY "m7"."c3";

-- case hunt2.optional_two (fixture toy)
-- query
SELECT "m7"."c3" AS "c40", "m21"."c18" AS "c41", "m39"."c33" AS "c42" FROM (SELECT "n6"."id" AS "c1", "n6"."id" AS "c3" FROM "person" AS "n6") AS "m7" LEFT JOIN (SELECT "n19"."id" AS "c8", "n20"."name" AS "c18" FROM "person" AS "n19" JOIN "city" AS "n20" WHERE ("n19"."city_id" = "n20"."id")) AS "m21" ON ("m7"."c1" = "m21"."c8") LEFT JOIN (SELECT "r38"."a" AS "c22", "r38"."b" AS "c33" FROM "knows" AS "r38" WHERE (("r38"."a" IS NOT NULL) AND ("r38"."b" IS NOT NULL))) AS "m39" ON (("m7"."c1" = "m39"."c22") AND ("m39"."c33" = 3));

-- case hunt2.optional_collect (fixture toy)
-- query
SELECT json_group_array("m25"."c19") FILTER (WHERE ("m25"."c19" IS NOT NULL)) AS "c26" FROM (SELECT "n6"."id" AS "c1", "n6"."id" AS "c3" FROM "person" AS "n6") AS "m7" LEFT JOIN (SELECT "r24"."a" AS "c8", "r24"."b" AS "c19" FROM "knows" AS "r24" WHERE (("r24"."a" IS NOT NULL) AND ("r24"."b" IS NOT NULL))) AS "m25" ON ("m7"."c1" = "m25"."c8") WHERE ("m7"."c3" = 5);

-- case hunt2.order_nulls_asc (fixture toy)
-- query
SELECT "m7"."c3" AS "c8", "m7"."c5" AS "c9" FROM (SELECT "n6"."id" AS "c3", "n6"."age" AS "c5" FROM "person" AS "n6") AS "m7" ORDER BY CASE WHEN ("c9" < CAST('' AS BLOB)) THEN ("c9" < '') END ASC NULLS LAST, "c9" ASC NULLS LAST, CASE WHEN ("c8" < CAST('' AS BLOB)) THEN ("c8" < '') END ASC NULLS LAST, "c8" ASC NULLS LAST;

-- case hunt2.order_nulls_desc (fixture toy)
-- query
SELECT "m7"."c3" AS "c8" FROM (SELECT "n6"."id" AS "c3", "n6"."age" AS "c5" FROM "person" AS "n6") AS "m7" ORDER BY CASE WHEN ("m7"."c5" < CAST('' AS BLOB)) THEN ("m7"."c5" < '') END DESC NULLS FIRST, "m7"."c5" DESC NULLS FIRST, CASE WHEN ("c8" < CAST('' AS BLOB)) THEN ("c8" < '') END ASC NULLS LAST, "c8" ASC NULLS LAST;

-- case hunt2.order_nulls_limit (fixture toy)
-- query
SELECT "m7"."c3" AS "c8" FROM (SELECT "n6"."id" AS "c3", "n6"."age" AS "c5" FROM "person" AS "n6") AS "m7" ORDER BY CASE WHEN ("m7"."c5" < CAST('' AS BLOB)) THEN ("m7"."c5" < '') END ASC NULLS LAST, "m7"."c5" ASC NULLS LAST LIMIT 1;

-- case hunt2.order_alias_nulls (fixture toy)
-- query
SELECT "m7"."c3" AS "c8", "m7"."c5" AS "c9" FROM (SELECT "n6"."id" AS "c3", "n6"."age" AS "c5" FROM "person" AS "n6") AS "m7" ORDER BY CASE WHEN ("c9" < CAST('' AS BLOB)) THEN ("c9" < '') END ASC NULLS LAST, "c9" ASC NULLS LAST, CASE WHEN ("c8" < CAST('' AS BLOB)) THEN ("c8" < '') END ASC NULLS LAST, "c8" ASC NULLS LAST;

-- case hunt2.with_order_limit_match (fixture toy)
-- query
SELECT "w13"."c10" AS "c32", "m31"."c25" AS "c33" FROM (SELECT "m7"."c1" AS "c8", "m7"."c3" AS "c10" FROM (SELECT "n6"."id" AS "c1", "n6"."id" AS "c3" FROM "person" AS "n6") AS "m7" ORDER BY CASE WHEN ("c10" < CAST('' AS BLOB)) THEN ("c10" < '') END ASC NULLS LAST, "c10" ASC NULLS LAST LIMIT 2) AS "w13" JOIN (SELECT "r30"."a" AS "c14", "r30"."b" AS "c25" FROM "knows" AS "r30" WHERE (("r30"."a" IS NOT NULL) AND ("r30"."b" IS NOT NULL))) AS "m31" ON ("w13"."c8" = "m31"."c14");

-- case hunt2.with_agg_where (fixture toy)
-- query
SELECT "w25"."c21" AS "c26", "w25"."c24" AS "c27" FROM (SELECT "m18"."c1" AS "c19", "m18"."c2" AS "c20", "m18"."c3" AS "c21", "m18"."c4" AS "c22", "m18"."c5" AS "c23", count("m18"."c10") AS "c24" FROM (SELECT "n15"."id" AS "c1", '["Person"]' AS "c2", "n15"."id" AS "c3", "n15"."name" AS "c4", "n15"."age" AS "c5", "r17"."b" AS "c10" FROM "person" AS "n15" JOIN "knows" AS "r17" WHERE (("r17"."a" = "n15"."id") AND ("r17"."b" IS NOT NULL))) AS "m18" GROUP BY "m18"."c1", "m18"."c2", "m18"."c3", "m18"."c4", "m18"."c5") AS "w25" WHERE (("w25"."c24" > 1) AND ((+ "w25"."c24") < ''));

-- case hunt2.with_distinct (fixture toy)
-- query
SELECT count(*) AS "c25" FROM (SELECT DISTINCT "m18"."c10" AS "c19", "m18"."c11" AS "c20", "m18"."c12" AS "c21", "m18"."c13" AS "c22", "m18"."c14" AS "c23" FROM (SELECT "n16"."id" AS "c10", '["Person"]' AS "c11", "n16"."id" AS "c12", "n16"."name" AS "c13", "n16"."age" AS "c14" FROM "person" AS "n16" JOIN "knows" AS "r17" WHERE (("r17"."a" IS NOT NULL) AND ("r17"."b" = "n16"."id"))) AS "m18") AS "w24";

-- case hunt2.with_shadow (fixture toy)
-- query
SELECT DISTINCT "w24"."c21" AS "c25" FROM (SELECT "m18"."c12" AS "c21" FROM (SELECT "r17"."a" AS "c3", "r17"."b" AS "c12" FROM "knows" AS "r17" WHERE (("r17"."a" IS NOT NULL) AND ("r17"."b" IS NOT NULL))) AS "m18" WHERE ("m18"."c3" = 1)) AS "w24";

-- case hunt2.varlen_zero (fixture toy)
-- query
SELECT "m16"."c8" AS "c17" FROM (SELECT "n11"."id" AS "c3", "n12"."id" AS "c8" FROM "person" AS "n11" JOIN "person" AS "n12" WHERE ("n11"."id" = "n12"."id") UNION ALL SELECT "r15"."a" AS "c3", "r15"."b" AS "c8" FROM "knows" AS "r15" WHERE (("r15"."a" IS NOT NULL) AND ("r15"."b" IS NOT NULL))) AS "m16" WHERE ("m16"."c3" = 5);

-- case hunt2.varlen_two_paths (fixture toy)
-- query
SELECT "m16"."c8" AS "c17" FROM (SELECT "r14"."a" AS "c3", "r15"."b" AS "c8" FROM "knows" AS "r14" JOIN "knows" AS "r15" WHERE ((((("r14"."a" IS NOT NULL) AND ("r14"."b" IS NOT NULL)) AND ("r15"."a" = "r14"."b")) AND ("r15"."b" IS NOT NULL)) AND (NOT ("r14"."id" = "r15"."id")))) AS "m16" WHERE ("m16"."c3" = 4);

-- case hunt2.varlen_self_loop (fixture toy)
-- query
SELECT "m16"."c8" AS "c17" FROM (SELECT "r14"."a" AS "c3", "r15"."b" AS "c8" FROM "knows" AS "r14" JOIN "knows" AS "r15" WHERE ((((("r14"."a" IS NOT NULL) AND ("r14"."b" IS NOT NULL)) AND ("r15"."a" = "r14"."b")) AND ("r15"."b" IS NOT NULL)) AND (NOT ("r14"."id" = "r15"."id")))) AS "m16" WHERE ("m16"."c3" = 3);

-- case hunt2.varlen_one_one (fixture toy)
-- query
SELECT "m14"."c8" AS "c15" FROM (SELECT "r13"."a" AS "c3", "r13"."b" AS "c8" FROM "knows" AS "r13" WHERE (("r13"."a" IS NOT NULL) AND ("r13"."b" IS NOT NULL))) AS "m14" WHERE ("m14"."c3" = 1);

-- case hunt2.varlen_undirected_loop (fixture toy)
-- query
SELECT "m17"."c8" AS "c18" FROM (SELECT "r13"."a" AS "c3", "r13"."b" AS "c8" FROM "knows" AS "r13" WHERE (("r13"."a" IS NOT NULL) AND ("r13"."b" IS NOT NULL)) UNION ALL SELECT "r16"."b" AS "c3", "r16"."a" AS "c8" FROM "knows" AS "r16" WHERE ((("r16"."a" IS NOT NULL) AND ("r16"."b" IS NOT NULL)) AND (NOT ("r16"."a" = "r16"."b")))) AS "m17" WHERE ("m17"."c3" = 3);

-- case hunt2.distinct_order_limit (fixture toy)
-- query
SELECT DISTINCT "m18"."c12" AS "c19" FROM (SELECT "r17"."b" AS "c12" FROM "knows" AS "r17" WHERE (("r17"."a" IS NOT NULL) AND ("r17"."b" IS NOT NULL))) AS "m18" ORDER BY CASE WHEN ("c19" < CAST('' AS BLOB)) THEN ("c19" < '') END DESC NULLS FIRST, "c19" DESC NULLS FIRST LIMIT 2;

-- case hunt2.agg_skip (fixture toy)
-- query
SELECT count(*) AS "c8" FROM (SELECT 1 FROM "person" AS "n6") AS "m7" LIMIT -1 OFFSET 1;

-- case hunt2.alias_quote (fixture toy)
-- query
SELECT "m7"."c4" AS "c8" FROM (SELECT "n6"."id" AS "c3", "n6"."name" AS "c4" FROM "person" AS "n6") AS "m7" WHERE ("m7"."c3" = 1);

-- case hunt2.undirected_any_count (fixture toy)
-- query
SELECT count(*) AS "c24" FROM (SELECT "r17"."a" AS "c3" FROM "knows" AS "r17" WHERE (("r17"."a" IS NOT NULL) AND ("r17"."b" IS NOT NULL)) UNION ALL SELECT "r20"."b" AS "c3" FROM "knows" AS "r20" WHERE ((("r20"."a" IS NOT NULL) AND ("r20"."b" IS NOT NULL)) AND (NOT ("r20"."a" = "r20"."b"))) UNION ALL SELECT "n21"."id" AS "c3" FROM "person" AS "n21" WHERE ("n21"."city_id" IS NOT NULL)) AS "m23" WHERE ("m23"."c3" = 3);

-- case hunt2.varlen_backward (fixture toy)
-- query
SELECT "m16"."c8" AS "c17" FROM (SELECT "r14"."b" AS "c3", "r15"."a" AS "c8" FROM "knows" AS "r14" JOIN "knows" AS "r15" WHERE ((((("r14"."a" IS NOT NULL) AND ("r14"."b" IS NOT NULL)) AND ("r15"."a" IS NOT NULL)) AND ("r15"."b" = "r14"."a")) AND (NOT ("r14"."id" = "r15"."id")))) AS "m16" WHERE ("m16"."c3" = 2);

-- case hunt2.varlen_undirected_two (fixture toy)
-- query
SELECT "m31"."c8" AS "c32" FROM (SELECT "r14"."a" AS "c3", "r15"."b" AS "c8" FROM "knows" AS "r14" JOIN "knows" AS "r15" WHERE ((((("r14"."a" IS NOT NULL) AND ("r14"."b" IS NOT NULL)) AND ("r15"."a" = "r14"."b")) AND ("r15"."b" IS NOT NULL)) AND (NOT ("r14"."id" = "r15"."id"))) UNION ALL SELECT "r19"."a" AS "c3", "r20"."a" AS "c8" FROM "knows" AS "r19" JOIN "knows" AS "r20" WHERE (((((("r19"."a" IS NOT NULL) AND ("r19"."b" IS NOT NULL)) AND ("r20"."a" IS NOT NULL)) AND ("r20"."b" = "r19"."b")) AND (NOT ("r20"."a" = "r19"."b"))) AND (NOT ("r19"."id" = "r20"."id"))) UNION ALL SELECT "r24"."b" AS "c3", "r25"."b" AS "c8" FROM "knows" AS "r24" JOIN "knows" AS "r25" WHERE (((((("r24"."a" IS NOT NULL) AND ("r24"."b" IS NOT NULL)) AND (NOT ("r24"."a" = "r24"."b"))) AND ("r25"."a" = "r24"."a")) AND ("r25"."b" IS NOT NULL)) AND (NOT ("r24"."id" = "r25"."id"))) UNION ALL SELECT "r29"."b" AS "c3", "r30"."a" AS "c8" FROM "knows" AS "r29" JOIN "knows" AS "r30" WHERE ((((((("r29"."a" IS NOT NULL) AND ("r29"."b" IS NOT NULL)) AND (NOT ("r29"."a" = "r29"."b"))) AND ("r30"."a" IS NOT NULL)) AND ("r30"."b" = "r29"."a")) AND (NOT ("r30"."a" = "r29"."a"))) AND (NOT ("r29"."id" = "r30"."id")))) AS "m31" WHERE ("m31"."c3" = 4);

-- case hunt2.varlen_undirected_loop_two (fixture toy)
-- query
SELECT "m31"."c8" AS "c32" FROM (SELECT "r14"."a" AS "c3", "r15"."b" AS "c8" FROM "knows" AS "r14" JOIN "knows" AS "r15" WHERE ((((("r14"."a" IS NOT NULL) AND ("r14"."b" IS NOT NULL)) AND ("r15"."a" = "r14"."b")) AND ("r15"."b" IS NOT NULL)) AND (NOT ("r14"."id" = "r15"."id"))) UNION ALL SELECT "r19"."a" AS "c3", "r20"."a" AS "c8" FROM "knows" AS "r19" JOIN "knows" AS "r20" WHERE (((((("r19"."a" IS NOT NULL) AND ("r19"."b" IS NOT NULL)) AND ("r20"."a" IS NOT NULL)) AND ("r20"."b" = "r19"."b")) AND (NOT ("r20"."a" = "r19"."b"))) AND (NOT ("r19"."id" = "r20"."id"))) UNION ALL SELECT "r24"."b" AS "c3", "r25"."b" AS "c8" FROM "knows" AS "r24" JOIN "knows" AS "r25" WHERE (((((("r24"."a" IS NOT NULL) AND ("r24"."b" IS NOT NULL)) AND (NOT ("r24"."a" = "r24"."b"))) AND ("r25"."a" = "r24"."a")) AND ("r25"."b" IS NOT NULL)) AND (NOT ("r24"."id" = "r25"."id"))) UNION ALL SELECT "r29"."b" AS "c3", "r30"."a" AS "c8" FROM "knows" AS "r29" JOIN "knows" AS "r30" WHERE ((((((("r29"."a" IS NOT NULL) AND ("r29"."b" IS NOT NULL)) AND (NOT ("r29"."a" = "r29"."b"))) AND ("r30"."a" IS NOT NULL)) AND ("r30"."b" = "r29"."a")) AND (NOT ("r30"."a" = "r29"."a"))) AND (NOT ("r29"."id" = "r30"."id")))) AS "m31" WHERE ("m31"."c3" = 3);

-- case hunt2.varlen_and_fixed_unique (fixture toy)
-- query
SELECT "m106"."c8" AS "c107" FROM (SELECT "r33"."a" AS "c3", "r33"."b" AS "c8", "r34"."b" AS "c27" FROM "knows" AS "r33" JOIN "knows" AS "r34" WHERE ((((("r33"."a" IS NOT NULL) AND ("r33"."b" IS NOT NULL)) AND ("r34"."a" = "r33"."b")) AND ("r34"."b" IS NOT NULL)) AND (NOT ("r33"."id" = "r34"."id"))) UNION ALL SELECT "r38"."a" AS "c3", "r38"."b" AS "c8", "r39"."a" AS "c27" FROM "knows" AS "r38" JOIN "knows" AS "r39" WHERE (((((("r38"."a" IS NOT NULL) AND ("r38"."b" IS NOT NULL)) AND ("r39"."a" IS NOT NULL)) AND ("r39"."b" = "r38"."b")) AND (NOT ("r39"."a" = "r38"."b"))) AND (NOT ("r38"."id" = "r39"."id"))) UNION ALL SELECT "r43"."b" AS "c3", "r43"."a" AS "c8", "r44"."b" AS "c27" FROM "knows" AS "r43" JOIN "knows" AS "r44" WHERE (((((("r43"."a" IS NOT NULL) AND ("r43"."b" IS NOT NULL)) AND (NOT ("r43"."a" = "r43"."b"))) AND ("r44"."a" = "r43"."a")) AND ("r44"."b" IS NOT NULL)) AND (NOT ("r43"."id" = "r44"."id"))) UNION ALL SELECT "r48"."b" AS "c3", "r48"."a" AS "c8", "r49"."a" AS "c27" FROM "knows" AS "r48" JOIN "knows" AS "r49" WHERE ((((((("r48"."a" IS NOT NULL) AND ("r48"."b" IS NOT NULL)) AND (NOT ("r48"."a" = "r48"."b"))) AND ("r49"."a" IS NOT NULL)) AND ("r49"."b" = "r48"."a")) AND (NOT ("r49"."a" = "r48"."a"))) AND (NOT ("r48"."id" = "r49"."id"))) UNION ALL SELECT "r54"."a" AS "c3", "r55"."b" AS "c8", "r56"."b" AS "c27" FROM "knows" AS "r54" JOIN "knows" AS "r55" JOIN "knows" AS "r56" WHERE ((((((((("r54"."a" IS NOT NULL) AND ("r54"."b" IS NOT NULL)) AND ("r55"."a" = "r54"."b")) AND ("r55"."b" IS NOT NULL)) AND ("r56"."a" = "r55"."b")) AND ("r56"."b" IS NOT NULL)) AND (NOT ("r54"."id" = "r55"."id"))) AND (NOT ("r54"."id" = "r56"."id"))) AND (NOT ("r55"."id" = "r56"."id"))) UNION ALL SELECT "r61"."a" AS "c3", "r62"."b" AS "c8", "r63"."a" AS "c27" FROM "knows" AS "r61" JOIN "knows" AS "r62" JOIN "knows" AS "r63" WHERE (((((((((("r61"."a" IS NOT NULL) AND ("r61"."b" IS NOT NULL)) AND ("r62"."a" = "r61"."b")) AND ("r62"."b" IS NOT NULL)) AND ("r63"."a" IS NOT NULL)) AND ("r63"."b" = "r62"."b")) AND (NOT ("r63"."a" = "r62"."b"))) AND (NOT ("r61"."id" = "r62"."id"))) AND (NOT ("r61"."id" = "r63"."id"))) AND (NOT ("r62"."id" = "r63"."id"))) UNION ALL SELECT "r68"."a" AS "c3", "r69"."a" AS "c8", "r70"."b" AS "c27" FROM "knows" AS "r68" JOIN "knows" AS "r69" JOIN "knows" AS "r70" WHERE (((((((((("r68"."a" IS NOT NULL) AND ("r68"."b" IS NOT NULL)) AND ("r69"."a" IS NOT NULL)) AND ("r69"."b" = "r68"."b")) AND (NOT ("r69"."a" = "r68"."b"))) AND ("r70"."a" = "r69"."a")) AND ("r70"."b" IS NOT NULL)) AND (NOT ("r68"."id" = "r69"."id"))) AND (NOT ("r68"."id" = "r70"."id"))) AND (NOT ("r69"."id" = "r70"."id"))) UNION ALL SELECT "r75"."a" AS "c3", "r76"."a" AS "c8", "r77"."a" AS "c27" FROM "knows" AS "r75" JOIN "knows" AS "r76" JOIN "knows" AS "r77" WHERE ((((((((((("r75"."a" IS NOT NULL) AND ("r75"."b" IS NOT NULL)) AND ("r76"."a" IS NOT NULL)) AND ("r76"."b" = "r75"."b")) AND (NOT ("r76"."a" = "r75"."b"))) AND ("r77"."a" IS NOT NULL)) AND ("r77"."b" = "r76"."a")) AND (NOT ("r77"."a" = "r76"."a"))) AND (NOT ("r75"."id" = "r76"."id"))) AND (NOT ("r75"."id" = "r77"."id"))) AND (NOT ("r76"."id" = "r77"."id"))) UNION ALL SELECT "r82"."b" AS "c3", "r83"."b" AS "c8", "r84"."b" AS "c27" FROM "knows" AS "r82" JOIN "knows" AS "r83" JOIN "knows" AS "r84" WHERE (((((((((("r82"."a" IS NOT NULL) AND ("r82"."b" IS NOT NULL)) AND (NOT ("r82"."a" = "r82"."b"))) AND ("r83"."a" = "r82"."a")) AND ("r83"."b" IS NOT NULL)) AND ("r84"."a" = "r83"."b")) AND ("r84"."b" IS NOT NULL)) AND (NOT ("r82"."id" = "r83"."id"))) AND (NOT ("r82"."id" = "r84"."id"))) AND (NOT ("r83"."id" = "r84"."id"))) UNION ALL SELECT "r89"."b" AS "c3", "r90"."b" AS "c8", "r91"."a" AS "c27" FROM "knows" AS "r89" JOIN "knows" AS "r90" JOIN "knows" AS "r91" WHERE ((((((((((("r89"."a" IS NOT NULL) AND ("r89"."b" IS NOT NULL)) AND (NOT ("r89"."a" = "r89"."b"))) AND ("r90"."a" = "r89"."a")) AND ("r90"."b" IS NOT NULL)) AND ("r91"."a" IS NOT NULL)) AND ("r91"."b" = "r90"."b")) AND (NOT ("r91"."a" = "r90"."b"))) AND (NOT ("r89"."id" = "r90"."id"))) AND (NOT ("r89"."id" = "r91"."id"))) AND (NOT ("r90"."id" = "r91"."id"))) UNION ALL SELECT "r96"."b" AS "c3", "r97"."a" AS "c8", "r98"."b" AS "c27" FROM "knows" AS "r96" JOIN "knows" AS "r97" JOIN "knows" AS "r98" WHERE ((((((((((("r96"."a" IS NOT NULL) AND ("r96"."b" IS NOT NULL)) AND (NOT ("r96"."a" = "r96"."b"))) AND ("r97"."a" IS NOT NULL)) AND ("r97"."b" = "r96"."a")) AND (NOT ("r97"."a" = "r96"."a"))) AND ("r98"."a" = "r97"."a")) AND ("r98"."b" IS NOT NULL)) AND (NOT ("r96"."id" = "r97"."id"))) AND (NOT ("r96"."id" = "r98"."id"))) AND (NOT ("r97"."id" = "r98"."id"))) UNION ALL SELECT "r103"."b" AS "c3", "r104"."a" AS "c8", "r105"."a" AS "c27" FROM "knows" AS "r103" JOIN "knows" AS "r104" JOIN "knows" AS "r105" WHERE (((((((((((("r103"."a" IS NOT NULL) AND ("r103"."b" IS NOT NULL)) AND (NOT ("r103"."a" = "r103"."b"))) AND ("r104"."a" IS NOT NULL)) AND ("r104"."b" = "r103"."a")) AND (NOT ("r104"."a" = "r103"."a"))) AND ("r105"."a" IS NOT NULL)) AND ("r105"."b" = "r104"."a")) AND (NOT ("r105"."a" = "r104"."a"))) AND (NOT ("r103"."id" = "r104"."id"))) AND (NOT ("r103"."id" = "r105"."id"))) AND (NOT ("r104"."id" = "r105"."id")))) AS "m106" WHERE (("m106"."c3" = 4) AND ("m106"."c27" = 4));

-- case hunt2.all_nodes_count_id (fixture toy)
-- refused: read.match.unlabeled

-- case hunt2.all_nodes_equal (fixture toy)
-- refused: read.match.unlabeled

-- case hunt2.all_nodes_order_limit (fixture toy)
-- refused: read.match.unlabeled

-- case hunt2.all_nodes_distinct_order (fixture toy)
-- refused: read.match.unlabeled

-- case hunt2.all_nodes_skip_limit (fixture toy)
-- refused: read.match.unlabeled

-- case hunt2.all_nodes_min_max (fixture toy)
-- refused: read.match.unlabeled

-- case hunt2.city_undirected_any (fixture toy)
-- query
SELECT "m14"."c9" AS "c15" FROM (SELECT "n13"."city_id" AS "c3", "n13"."id" AS "c9" FROM "person" AS "n13" WHERE ("n13"."city_id" IS NOT NULL)) AS "m14" WHERE ("m14"."c3" = 1);

-- case hunt2.optional_where_outer (fixture toy)
-- query
SELECT "m7"."c3" AS "c22", "m21"."c18" AS "c23" FROM (SELECT "n6"."id" AS "c1", "n6"."id" AS "c3", "n6"."age" AS "c5" FROM "person" AS "n6") AS "m7" LEFT JOIN (SELECT "n19"."id" AS "c8", "n20"."name" AS "c18" FROM "person" AS "n19" JOIN "city" AS "n20" WHERE ("n19"."city_id" = "n20"."id")) AS "m21" ON (("m7"."c1" = "m21"."c8") AND (("m7"."c5" > 30) AND ((+ "m7"."c5") < '')));

-- case hunt2.with_agg_order_limit (fixture toy)
-- query
SELECT "w25"."c21" AS "c26", "w25"."c24" AS "c27" FROM (SELECT "m18"."c10" AS "c19", "m18"."c11" AS "c20", "m18"."c12" AS "c21", "m18"."c13" AS "c22", "m18"."c14" AS "c23", count(*) AS "c24" FROM (SELECT "n16"."id" AS "c10", '["Person"]' AS "c11", "n16"."id" AS "c12", "n16"."name" AS "c13", "n16"."age" AS "c14" FROM "person" AS "n16" JOIN "knows" AS "r17" WHERE (("r17"."a" IS NOT NULL) AND ("r17"."b" = "n16"."id"))) AS "m18" GROUP BY "m18"."c10", "m18"."c11", "m18"."c12", "m18"."c13", "m18"."c14" ORDER BY CASE WHEN ("c24" < CAST('' AS BLOB)) THEN ("c24" < '') END DESC NULLS FIRST, "c24" DESC NULLS FIRST, CASE WHEN ("c21" < CAST('' AS BLOB)) THEN ("c21" < '') END ASC NULLS LAST, "c21" ASC NULLS LAST LIMIT 1) AS "w25";

-- case hunt2.same_node_directed (fixture toy)
-- query
SELECT "m22"."c8" AS "c23" FROM (SELECT "r21"."id" AS "c8" FROM "knows" AS "r21" WHERE (("r21"."a" IS NOT NULL) AND ("r21"."b" = "r21"."a"))) AS "m22";

-- case hunt2.same_node_undirected (fixture toy)
-- query
SELECT "m24"."c8" AS "c25" FROM (SELECT "r21"."id" AS "c8" FROM "knows" AS "r21" WHERE (("r21"."a" IS NOT NULL) AND ("r21"."b" = "r21"."a")) UNION ALL SELECT "r23"."id" AS "c8" FROM "knows" AS "r23" WHERE ((("r23"."a" IS NOT NULL) AND ("r23"."b" = "r23"."a")) AND (NOT ("r23"."a" = "r23"."a")))) AS "m24";

-- case hunt2.in_with_null (fixture toy)
-- query
SELECT (NULL IN (1, 2)) AS "c1", (3 IN (1, NULL)) AS "c2", (1 IN (1, NULL)) AS "c3";

-- case hunt2.optional_first (fixture toy)
-- query
SELECT "m7"."c3" AS "c8" FROM (SELECT 1) AS "unit" LEFT JOIN (SELECT "n6"."id" AS "c3" FROM "person" AS "n6") AS "m7" ON ("m7"."c3" = 99);

-- case hunt2.empty_agg_grouped (fixture toy)
-- query
SELECT "m7"."c3" AS "c8", count(*) AS "c9" FROM (SELECT "n6"."id" AS "c3" FROM "person" AS "n6") AS "m7" WHERE ("m7"."c3" = 99) GROUP BY "m7"."c3";

-- case hunt2.list_concat (fixture toy)
-- refused: read.map_list

-- case hunt2.pow_zero_null (fixture toy)
-- query
SELECT CASE WHEN ("m7"."c5" IS NULL) THEN NULL ELSE 1.0 END AS "c8" FROM (SELECT "n6"."id" AS "c3", "n6"."age" AS "c5" FROM "person" AS "n6") AS "m7" WHERE ("m7"."c3" = 2);

-- case hunt.pow_zero (fixture toy)
-- query
SELECT CASE WHEN ("m7"."c5" IS NULL) THEN NULL ELSE 1.0 END AS "c8", CASE WHEN (2 IS NULL) THEN NULL ELSE 1.0 END AS "c9" FROM (SELECT "n6"."id" AS "c3", "n6"."age" AS "c5" FROM "person" AS "n6") AS "m7" WHERE ("m7"."c3" = 1);

-- case hunt.trim_tab_literal (fixture toy)
-- query
SELECT trim('	x
', char(9, 10, 11, 12, 13, 28, 29, 30, 31, 32, 5760, 8192, 8193, 8194, 8195, 8196, 8197, 8198, 8200, 8201, 8202, 8232, 8233, 8287, 12288)) AS "c1";

-- case hunt.trim_tab_param (fixture toy)
-- query, binds ?1=$s
SELECT trim(?1, char(9, 10, 11, 12, 13, 28, 29, 30, 31, 32, 5760, 8192, 8193, 8194, 8195, 8196, 8197, 8198, 8200, 8201, 8202, 8232, 8233, 8287, 12288)) AS "c1";

-- case hunt.ltrim_tab (fixture toy)
-- query, binds ?1=$s
SELECT ltrim(?1, char(9, 10, 11, 12, 13, 28, 29, 30, 31, 32, 5760, 8192, 8193, 8194, 8195, 8196, 8197, 8198, 8200, 8201, 8202, 8232, 8233, 8287, 12288)) AS "c1";

-- case hunt.rtrim_newline (fixture toy)
-- query, binds ?1=$s
SELECT rtrim(?1, char(9, 10, 11, 12, 13, 28, 29, 30, 31, 32, 5760, 8192, 8193, 8194, 8195, 8196, 8197, 8198, 8200, 8201, 8202, 8232, 8233, 8287, 12288)) AS "c1";

-- case hunt.trim_unicode_space (fixture toy)
-- query, binds ?1=$s, ?2=$s, ?3=$s
SELECT trim(?1, char(9, 10, 11, 12, 13, 28, 29, 30, 31, 32, 5760, 8192, 8193, 8194, 8195, 8196, 8197, 8198, 8200, 8201, 8202, 8232, 8233, 8287, 12288)) AS "c1", ltrim(?2, char(9, 10, 11, 12, 13, 28, 29, 30, 31, 32, 5760, 8192, 8193, 8194, 8195, 8196, 8197, 8198, 8200, 8201, 8202, 8232, 8233, 8287, 12288)) AS "c2", rtrim(?3, char(9, 10, 11, 12, 13, 28, 29, 30, 31, 32, 5760, 8192, 8193, 8194, 8195, 8196, 8197, 8198, 8200, 8201, 8202, 8232, 8233, 8287, 12288)) AS "c3";

-- case hunt.where_integer (fixture toy)
-- error: TypeError

-- case hunt.lower_integer (fixture toy)
-- error: TypeError

-- case hunt.mul_string (fixture toy)
-- error: TypeError

-- case hunt.sum_strings (fixture toy)
-- error: TypeError

-- case hunt.neg_string (fixture toy)
-- error: TypeError

-- case hunt.abs_string (fixture toy)
-- error: TypeError

-- case hunt.lower_unicode (fixture toy)
-- query
SELECT humemdb_lower("m7"."c4") AS "c8" FROM (SELECT "n6"."id" AS "c3", "n6"."name" AS "c4" FROM "person" AS "n6") AS "m7" WHERE ("m7"."c3" = 3);

-- case hunt.upper_unicode (fixture toy)
-- query
SELECT humemdb_upper('émile') AS "c1";

-- case hunt.lower_filter (fixture toy)
-- query, binds ?1=$q
SELECT "m7"."c3" AS "c8" FROM (SELECT "n6"."id" AS "c3", "n6"."name" AS "c4" FROM "person" AS "n6") AS "m7" WHERE (humemdb_lower("m7"."c4") = humemdb_lower(?1));

-- case hunt.lower_final_sigma (fixture toy)
-- query
SELECT humemdb_lower('ΟΔΟΣ') AS "c1";

-- case hunt.upper_sharp_s (fixture toy)
-- query
SELECT humemdb_upper('straße') AS "c1";

-- case hunt.lower_dotted_capital_i (fixture toy)
-- query
SELECT humemdb_lower('İ') AS "c1";

-- case hunt.upper_dotless_i (fixture toy)
-- query
SELECT humemdb_upper('ı') AS "c1", humemdb_lower('I') AS "c2";

-- case hunt.mod_float (fixture toy)
-- query
SELECT humemdb_mod(5.5, 2) AS "c1";

-- case hunt.mod_signs (fixture toy)
-- query
SELECT humemdb_mod(humemdb_neg("m7"."c5"), 7) AS "c8", humemdb_mod("m7"."c5", -7) AS "c9", humemdb_mod((- ("m7"."c5" + 0.5)), 7) AS "c10", humemdb_mod(("m7"."c5" + 0.5), -7) AS "c11" FROM (SELECT "n6"."id" AS "c3", "n6"."age" AS "c5" FROM "person" AS "n6") AS "m7" WHERE ("m7"."c3" = 1);

-- case hunt.mod_null (fixture toy)
-- query
SELECT humemdb_mod("m7"."c5", 2) AS "c8" FROM (SELECT "n6"."id" AS "c3", "n6"."age" AS "c5" FROM "person" AS "n6") AS "m7" WHERE ("m7"."c3" = 2);

-- case hunt.mod_zero_column (fixture toy)
-- query
SELECT humemdb_mod("m7"."c5", humemdb_sub("m7"."c5", 30)) AS "c8" FROM (SELECT "n6"."id" AS "c3", "n6"."age" AS "c5" FROM "person" AS "n6") AS "m7" WHERE ("m7"."c3" = 1);

-- case hunt.mod_float_zero (fixture toy)
-- query
SELECT humemdb_mod(("m7"."c5" + 0.5), humemdb_sub("m7"."c5", 30)) AS "c8" FROM (SELECT "n6"."id" AS "c3", "n6"."age" AS "c5" FROM "person" AS "n6") AS "m7" WHERE ("m7"."c3" = 1);

-- case hunt.float_text_column (fixture toy)
-- query
SELECT humemdb_text(("m7"."c5" / 7.0)) AS "c8" FROM (SELECT "n6"."id" AS "c3", "n6"."age" AS "c5" FROM "person" AS "n6") AS "m7" WHERE ("m7"."c3" = 1);

-- case hunt.float_concat_column (fixture toy)
-- query
SELECT ('v' || humemdb_text(("m7"."c5" / 7.0))) AS "c8" FROM (SELECT "n6"."id" AS "c3", "n6"."age" AS "c5" FROM "person" AS "n6") AS "m7" WHERE ("m7"."c3" = 1);

-- case hunt.float_text_forms (fixture toy)
-- query
SELECT humemdb_text(0.1) AS "c1", humemdb_text(10000000000.0) AS "c2", humemdb_text(1e-5) AS "c3", humemdb_text(100.0) AS "c4", humemdb_text(1234567.0) AS "c5", humemdb_text(10000000.0) AS "c6", humemdb_text((- 0.001)) AS "c7";

-- case hunt.float_concat_large (fixture toy)
-- query
SELECT ('v' || humemdb_text(("m7"."c5" * 1000000000.0))) AS "c8", ('v' || "m7"."c5") AS "c9" FROM (SELECT "n6"."id" AS "c3", "n6"."age" AS "c5" FROM "person" AS "n6") AS "m7" WHERE ("m7"."c3" = 1);

-- case hunt.float_concat_param (fixture toy)
-- query, binds ?1=$f
SELECT ('v' || humemdb_text(?1)) AS "c1";

-- case hunt2.agg_with_literal (fixture toy)
-- query
SELECT count(*) AS "c8", 1 AS "c9" FROM (SELECT 1 FROM "person" AS "n6") AS "m7" GROUP BY CAST(1 AS INTEGER);

-- case hunt.agg_with_literals (fixture toy)
-- query
SELECT count(*) AS "c8", 1 AS "c9", -1 AS "c10" FROM (SELECT 1 FROM "person" AS "n6") AS "m7" GROUP BY CAST(1 AS INTEGER), CAST(-1 AS INTEGER);

-- case hunt.order_by_literal (fixture toy)
-- query
SELECT "m7"."c5" AS "c8", "m7"."c3" AS "c9" FROM (SELECT "n6"."id" AS "c3", "n6"."age" AS "c5" FROM "person" AS "n6") AS "m7" WHERE ("m7"."c5" IS NOT NULL) ORDER BY CAST(1 AS INTEGER) ASC NULLS LAST, CAST(-1 AS INTEGER) ASC NULLS LAST, CASE WHEN ("c9" < CAST('' AS BLOB)) THEN ("c9" < '') END ASC NULLS LAST, "c9" ASC NULLS LAST;

-- case hunt.int_overflow (fixture toy)
-- query
SELECT humemdb_add(9223372036854775807, 1) AS "c1";

-- case hunt.int_overflow_sub (fixture toy)
-- query
SELECT humemdb_sub(humemdb_sub("m7"."c5", 9223372036854775807), 1000) AS "c8" FROM (SELECT "n6"."id" AS "c3", "n6"."age" AS "c5" FROM "person" AS "n6") AS "m7" WHERE ("m7"."c3" = 1);

-- case hunt.int_overflow_mul (fixture toy)
-- query
SELECT humemdb_mul("m7"."c5", 922337203685477581) AS "c8" FROM (SELECT "n6"."id" AS "c3", "n6"."age" AS "c5" FROM "person" AS "n6") AS "m7" WHERE ("m7"."c3" = 1);

-- case hunt.int_plus_float_large (fixture toy)
-- query
SELECT (9223372036854775807 + 1.0) AS "c1", humemdb_sub(2, 5) AS "c2", humemdb_neg(humemdb_mul(3, 2)) AS "c3";

-- case hunt2.order_mixed_types (fixture toy)
-- query
SELECT CASE "w10"."j9" WHEN 'true' THEN json('true') WHEN 'false' THEN json('false') WHEN 'array' THEN json("w10"."c8") WHEN 'object' THEN json("w10"."c8") ELSE json_quote("w10"."c8") END AS "c11" FROM (SELECT CASE WHEN (CASE WHEN ("m7"."c5" IS NOT NULL) THEN 'integer' WHEN ("m7"."c4" IS NOT NULL) THEN 'text' ELSE 'null' END IN ('true', 'false', 'array', 'object')) THEN CASE WHEN ("m7"."c5" IS NOT NULL) THEN 'integer' WHEN ("m7"."c4" IS NOT NULL) THEN 'text' ELSE 'null' END END AS "j9", coalesce("m7"."c5", "m7"."c4") AS "c8" FROM (SELECT "n6"."name" AS "c4", "n6"."age" AS "c5" FROM "person" AS "n6") AS "m7" ORDER BY CASE WHEN ("c8" IS NULL) THEN NULL WHEN ("j9" = 'object') THEN 0 WHEN ("j9" = 'array') THEN 1 WHEN ("j9" = 'text') THEN 2 WHEN ("j9" = 'true') THEN 3 WHEN ("j9" = 'false') THEN 3 WHEN ("j9" = 'integer') THEN 4 WHEN ("j9" = 'real') THEN 4 WHEN ("c8" < '') THEN 4 ELSE 2 END ASC NULLS LAST, "c8" ASC NULLS LAST) AS "w10";

-- case hunt2.max_mixed_types (fixture toy)
-- query
SELECT CASE "w10"."j9" WHEN 'true' THEN json('true') WHEN 'false' THEN json('false') WHEN 'array' THEN json("w10"."c8") WHEN 'object' THEN json("w10"."c8") ELSE json_quote("w10"."c8") END AS "c11" FROM (SELECT CASE WHEN (CASE WHEN (max(coalesce("m7"."c5", "m7"."c4")) FILTER (WHERE ((CASE CASE WHEN ("m7"."c5" IS NOT NULL) THEN 'integer' WHEN ("m7"."c4" IS NOT NULL) THEN 'text' ELSE 'null' END WHEN 'true' THEN 'b' WHEN 'false' THEN 'b' WHEN 'integer' THEN 'n' WHEN 'real' THEN 'n' ELSE CASE WHEN ("m7"."c5" IS NOT NULL) THEN 'integer' WHEN ("m7"."c4" IS NOT NULL) THEN 'text' ELSE 'null' END END = 'n') AND (coalesce("m7"."c5", "m7"."c4") IS NOT NULL))) IS NOT NULL) THEN CASE WHEN (typeof(max(coalesce("m7"."c5", "m7"."c4")) FILTER (WHERE ((CASE CASE WHEN ("m7"."c5" IS NOT NULL) THEN 'integer' WHEN ("m7"."c4" IS NOT NULL) THEN 'text' ELSE 'null' END WHEN 'true' THEN 'b' WHEN 'false' THEN 'b' WHEN 'integer' THEN 'n' WHEN 'real' THEN 'n' ELSE CASE WHEN ("m7"."c5" IS NOT NULL) THEN 'integer' WHEN ("m7"."c4" IS NOT NULL) THEN 'text' ELSE 'null' END END = 'n') AND (coalesce("m7"."c5", "m7"."c4") IS NOT NULL)))) = 'integer') THEN 'integer' ELSE 'real' END WHEN (max(CASE WHEN (CASE WHEN ("m7"."c5" IS NOT NULL) THEN 'integer' WHEN ("m7"."c4" IS NOT NULL) THEN 'text' ELSE 'null' END = 'true') THEN 1 ELSE 0 END) FILTER (WHERE ((CASE CASE WHEN ("m7"."c5" IS NOT NULL) THEN 'integer' WHEN ("m7"."c4" IS NOT NULL) THEN 'text' ELSE 'null' END WHEN 'true' THEN 'b' WHEN 'false' THEN 'b' WHEN 'integer' THEN 'n' WHEN 'real' THEN 'n' ELSE CASE WHEN ("m7"."c5" IS NOT NULL) THEN 'integer' WHEN ("m7"."c4" IS NOT NULL) THEN 'text' ELSE 'null' END END = 'b') AND (coalesce("m7"."c5", "m7"."c4") IS NOT NULL))) IS NOT NULL) THEN CASE max(CASE WHEN (CASE WHEN ("m7"."c5" IS NOT NULL) THEN 'integer' WHEN ("m7"."c4" IS NOT NULL) THEN 'text' ELSE 'null' END = 'true') THEN 1 ELSE 0 END) FILTER (WHERE ((CASE CASE WHEN ("m7"."c5" IS NOT NULL) THEN 'integer' WHEN ("m7"."c4" IS NOT NULL) THEN 'text' ELSE 'null' END WHEN 'true' THEN 'b' WHEN 'false' THEN 'b' WHEN 'integer' THEN 'n' WHEN 'real' THEN 'n' ELSE CASE WHEN ("m7"."c5" IS NOT NULL) THEN 'integer' WHEN ("m7"."c4" IS NOT NULL) THEN 'text' ELSE 'null' END END = 'b') AND (coalesce("m7"."c5", "m7"."c4") IS NOT NULL))) WHEN 1 THEN 'true' ELSE 'false' END WHEN (max(coalesce("m7"."c5", "m7"."c4")) FILTER (WHERE ((CASE CASE WHEN ("m7"."c5" IS NOT NULL) THEN 'integer' WHEN ("m7"."c4" IS NOT NULL) THEN 'text' ELSE 'null' END WHEN 'true' THEN 'b' WHEN 'false' THEN 'b' WHEN 'integer' THEN 'n' WHEN 'real' THEN 'n' ELSE CASE WHEN ("m7"."c5" IS NOT NULL) THEN 'integer' WHEN ("m7"."c4" IS NOT NULL) THEN 'text' ELSE 'null' END END = 'text') AND (coalesce("m7"."c5", "m7"."c4") IS NOT NULL))) IS NOT NULL) THEN 'text' WHEN (max(coalesce("m7"."c5", "m7"."c4")) FILTER (WHERE ((CASE CASE WHEN ("m7"."c5" IS NOT NULL) THEN 'integer' WHEN ("m7"."c4" IS NOT NULL) THEN 'text' ELSE 'null' END WHEN 'true' THEN 'b' WHEN 'false' THEN 'b' WHEN 'integer' THEN 'n' WHEN 'real' THEN 'n' ELSE CASE WHEN ("m7"."c5" IS NOT NULL) THEN 'integer' WHEN ("m7"."c4" IS NOT NULL) THEN 'text' ELSE 'null' END END = 'array') AND (coalesce("m7"."c5", "m7"."c4") IS NOT NULL))) IS NOT NULL) THEN 'array' WHEN (max(coalesce("m7"."c5", "m7"."c4")) FILTER (WHERE ((CASE CASE WHEN ("m7"."c5" IS NOT NULL) THEN 'integer' WHEN ("m7"."c4" IS NOT NULL) THEN 'text' ELSE 'null' END WHEN 'true' THEN 'b' WHEN 'false' THEN 'b' WHEN 'integer' THEN 'n' WHEN 'real' THEN 'n' ELSE CASE WHEN ("m7"."c5" IS NOT NULL) THEN 'integer' WHEN ("m7"."c4" IS NOT NULL) THEN 'text' ELSE 'null' END END = 'object') AND (coalesce("m7"."c5", "m7"."c4") IS NOT NULL))) IS NOT NULL) THEN 'object' ELSE 'null' END IN ('true', 'false', 'array', 'object')) THEN CASE WHEN (max(coalesce("m7"."c5", "m7"."c4")) FILTER (WHERE ((CASE CASE WHEN ("m7"."c5" IS NOT NULL) THEN 'integer' WHEN ("m7"."c4" IS NOT NULL) THEN 'text' ELSE 'null' END WHEN 'true' THEN 'b' WHEN 'false' THEN 'b' WHEN 'integer' THEN 'n' WHEN 'real' THEN 'n' ELSE CASE WHEN ("m7"."c5" IS NOT NULL) THEN 'integer' WHEN ("m7"."c4" IS NOT NULL) THEN 'text' ELSE 'null' END END = 'n') AND (coalesce("m7"."c5", "m7"."c4") IS NOT NULL))) IS NOT NULL) THEN CASE WHEN (typeof(max(coalesce("m7"."c5", "m7"."c4")) FILTER (WHERE ((CASE CASE WHEN ("m7"."c5" IS NOT NULL) THEN 'integer' WHEN ("m7"."c4" IS NOT NULL) THEN 'text' ELSE 'null' END WHEN 'true' THEN 'b' WHEN 'false' THEN 'b' WHEN 'integer' THEN 'n' WHEN 'real' THEN 'n' ELSE CASE WHEN ("m7"."c5" IS NOT NULL) THEN 'integer' WHEN ("m7"."c4" IS NOT NULL) THEN 'text' ELSE 'null' END END = 'n') AND (coalesce("m7"."c5", "m7"."c4") IS NOT NULL)))) = 'integer') THEN 'integer' ELSE 'real' END WHEN (max(CASE WHEN (CASE WHEN ("m7"."c5" IS NOT NULL) THEN 'integer' WHEN ("m7"."c4" IS NOT NULL) THEN 'text' ELSE 'null' END = 'true') THEN 1 ELSE 0 END) FILTER (WHERE ((CASE CASE WHEN ("m7"."c5" IS NOT NULL) THEN 'integer' WHEN ("m7"."c4" IS NOT NULL) THEN 'text' ELSE 'null' END WHEN 'true' THEN 'b' WHEN 'false' THEN 'b' WHEN 'integer' THEN 'n' WHEN 'real' THEN 'n' ELSE CASE WHEN ("m7"."c5" IS NOT NULL) THEN 'integer' WHEN ("m7"."c4" IS NOT NULL) THEN 'text' ELSE 'null' END END = 'b') AND (coalesce("m7"."c5", "m7"."c4") IS NOT NULL))) IS NOT NULL) THEN CASE max(CASE WHEN (CASE WHEN ("m7"."c5" IS NOT NULL) THEN 'integer' WHEN ("m7"."c4" IS NOT NULL) THEN 'text' ELSE 'null' END = 'true') THEN 1 ELSE 0 END) FILTER (WHERE ((CASE CASE WHEN ("m7"."c5" IS NOT NULL) THEN 'integer' WHEN ("m7"."c4" IS NOT NULL) THEN 'text' ELSE 'null' END WHEN 'true' THEN 'b' WHEN 'false' THEN 'b' WHEN 'integer' THEN 'n' WHEN 'real' THEN 'n' ELSE CASE WHEN ("m7"."c5" IS NOT NULL) THEN 'integer' WHEN ("m7"."c4" IS NOT NULL) THEN 'text' ELSE 'null' END END = 'b') AND (coalesce("m7"."c5", "m7"."c4") IS NOT NULL))) WHEN 1 THEN 'true' ELSE 'false' END WHEN (max(coalesce("m7"."c5", "m7"."c4")) FILTER (WHERE ((CASE CASE WHEN ("m7"."c5" IS NOT NULL) THEN 'integer' WHEN ("m7"."c4" IS NOT NULL) THEN 'text' ELSE 'null' END WHEN 'true' THEN 'b' WHEN 'false' THEN 'b' WHEN 'integer' THEN 'n' WHEN 'real' THEN 'n' ELSE CASE WHEN ("m7"."c5" IS NOT NULL) THEN 'integer' WHEN ("m7"."c4" IS NOT NULL) THEN 'text' ELSE 'null' END END = 'text') AND (coalesce("m7"."c5", "m7"."c4") IS NOT NULL))) IS NOT NULL) THEN 'text' WHEN (max(coalesce("m7"."c5", "m7"."c4")) FILTER (WHERE ((CASE CASE WHEN ("m7"."c5" IS NOT NULL) THEN 'integer' WHEN ("m7"."c4" IS NOT NULL) THEN 'text' ELSE 'null' END WHEN 'true' THEN 'b' WHEN 'false' THEN 'b' WHEN 'integer' THEN 'n' WHEN 'real' THEN 'n' ELSE CASE WHEN ("m7"."c5" IS NOT NULL) THEN 'integer' WHEN ("m7"."c4" IS NOT NULL) THEN 'text' ELSE 'null' END END = 'array') AND (coalesce("m7"."c5", "m7"."c4") IS NOT NULL))) IS NOT NULL) THEN 'array' WHEN (max(coalesce("m7"."c5", "m7"."c4")) FILTER (WHERE ((CASE CASE WHEN ("m7"."c5" IS NOT NULL) THEN 'integer' WHEN ("m7"."c4" IS NOT NULL) THEN 'text' ELSE 'null' END WHEN 'true' THEN 'b' WHEN 'false' THEN 'b' WHEN 'integer' THEN 'n' WHEN 'real' THEN 'n' ELSE CASE WHEN ("m7"."c5" IS NOT NULL) THEN 'integer' WHEN ("m7"."c4" IS NOT NULL) THEN 'text' ELSE 'null' END END = 'object') AND (coalesce("m7"."c5", "m7"."c4") IS NOT NULL))) IS NOT NULL) THEN 'object' ELSE 'null' END END AS "j9", coalesce(max(coalesce("m7"."c5", "m7"."c4")) FILTER (WHERE ((CASE CASE WHEN ("m7"."c5" IS NOT NULL) THEN 'integer' WHEN ("m7"."c4" IS NOT NULL) THEN 'text' ELSE 'null' END WHEN 'true' THEN 'b' WHEN 'false' THEN 'b' WHEN 'integer' THEN 'n' WHEN 'real' THEN 'n' ELSE CASE WHEN ("m7"."c5" IS NOT NULL) THEN 'integer' WHEN ("m7"."c4" IS NOT NULL) THEN 'text' ELSE 'null' END END = 'n') AND (coalesce("m7"."c5", "m7"."c4") IS NOT NULL))), max(CASE WHEN (CASE WHEN ("m7"."c5" IS NOT NULL) THEN 'integer' WHEN ("m7"."c4" IS NOT NULL) THEN 'text' ELSE 'null' END = 'true') THEN 1 ELSE 0 END) FILTER (WHERE ((CASE CASE WHEN ("m7"."c5" IS NOT NULL) THEN 'integer' WHEN ("m7"."c4" IS NOT NULL) THEN 'text' ELSE 'null' END WHEN 'true' THEN 'b' WHEN 'false' THEN 'b' WHEN 'integer' THEN 'n' WHEN 'real' THEN 'n' ELSE CASE WHEN ("m7"."c5" IS NOT NULL) THEN 'integer' WHEN ("m7"."c4" IS NOT NULL) THEN 'text' ELSE 'null' END END = 'b') AND (coalesce("m7"."c5", "m7"."c4") IS NOT NULL))), max(coalesce("m7"."c5", "m7"."c4")) FILTER (WHERE ((CASE CASE WHEN ("m7"."c5" IS NOT NULL) THEN 'integer' WHEN ("m7"."c4" IS NOT NULL) THEN 'text' ELSE 'null' END WHEN 'true' THEN 'b' WHEN 'false' THEN 'b' WHEN 'integer' THEN 'n' WHEN 'real' THEN 'n' ELSE CASE WHEN ("m7"."c5" IS NOT NULL) THEN 'integer' WHEN ("m7"."c4" IS NOT NULL) THEN 'text' ELSE 'null' END END = 'text') AND (coalesce("m7"."c5", "m7"."c4") IS NOT NULL))), max(coalesce("m7"."c5", "m7"."c4")) FILTER (WHERE ((CASE CASE WHEN ("m7"."c5" IS NOT NULL) THEN 'integer' WHEN ("m7"."c4" IS NOT NULL) THEN 'text' ELSE 'null' END WHEN 'true' THEN 'b' WHEN 'false' THEN 'b' WHEN 'integer' THEN 'n' WHEN 'real' THEN 'n' ELSE CASE WHEN ("m7"."c5" IS NOT NULL) THEN 'integer' WHEN ("m7"."c4" IS NOT NULL) THEN 'text' ELSE 'null' END END = 'array') AND (coalesce("m7"."c5", "m7"."c4") IS NOT NULL))), max(coalesce("m7"."c5", "m7"."c4")) FILTER (WHERE ((CASE CASE WHEN ("m7"."c5" IS NOT NULL) THEN 'integer' WHEN ("m7"."c4" IS NOT NULL) THEN 'text' ELSE 'null' END WHEN 'true' THEN 'b' WHEN 'false' THEN 'b' WHEN 'integer' THEN 'n' WHEN 'real' THEN 'n' ELSE CASE WHEN ("m7"."c5" IS NOT NULL) THEN 'integer' WHEN ("m7"."c4" IS NOT NULL) THEN 'text' ELSE 'null' END END = 'object') AND (coalesce("m7"."c5", "m7"."c4") IS NOT NULL)))) AS "c8" FROM (SELECT "n6"."name" AS "c4", "n6"."age" AS "c5" FROM "person" AS "n6") AS "m7") AS "w10";

-- case hunt2.min_mixed_types (fixture toy)
-- query
SELECT CASE "w10"."j9" WHEN 'true' THEN json('true') WHEN 'false' THEN json('false') WHEN 'array' THEN json("w10"."c8") WHEN 'object' THEN json("w10"."c8") ELSE json_quote("w10"."c8") END AS "c11" FROM (SELECT CASE WHEN (CASE WHEN (min(coalesce("m7"."c5", "m7"."c4")) FILTER (WHERE ((CASE CASE WHEN ("m7"."c5" IS NOT NULL) THEN 'integer' WHEN ("m7"."c4" IS NOT NULL) THEN 'text' ELSE 'null' END WHEN 'true' THEN 'b' WHEN 'false' THEN 'b' WHEN 'integer' THEN 'n' WHEN 'real' THEN 'n' ELSE CASE WHEN ("m7"."c5" IS NOT NULL) THEN 'integer' WHEN ("m7"."c4" IS NOT NULL) THEN 'text' ELSE 'null' END END = 'object') AND (coalesce("m7"."c5", "m7"."c4") IS NOT NULL))) IS NOT NULL) THEN 'object' WHEN (min(coalesce("m7"."c5", "m7"."c4")) FILTER (WHERE ((CASE CASE WHEN ("m7"."c5" IS NOT NULL) THEN 'integer' WHEN ("m7"."c4" IS NOT NULL) THEN 'text' ELSE 'null' END WHEN 'true' THEN 'b' WHEN 'false' THEN 'b' WHEN 'integer' THEN 'n' WHEN 'real' THEN 'n' ELSE CASE WHEN ("m7"."c5" IS NOT NULL) THEN 'integer' WHEN ("m7"."c4" IS NOT NULL) THEN 'text' ELSE 'null' END END = 'array') AND (coalesce("m7"."c5", "m7"."c4") IS NOT NULL))) IS NOT NULL) THEN 'array' WHEN (min(coalesce("m7"."c5", "m7"."c4")) FILTER (WHERE ((CASE CASE WHEN ("m7"."c5" IS NOT NULL) THEN 'integer' WHEN ("m7"."c4" IS NOT NULL) THEN 'text' ELSE 'null' END WHEN 'true' THEN 'b' WHEN 'false' THEN 'b' WHEN 'integer' THEN 'n' WHEN 'real' THEN 'n' ELSE CASE WHEN ("m7"."c5" IS NOT NULL) THEN 'integer' WHEN ("m7"."c4" IS NOT NULL) THEN 'text' ELSE 'null' END END = 'text') AND (coalesce("m7"."c5", "m7"."c4") IS NOT NULL))) IS NOT NULL) THEN 'text' WHEN (min(CASE WHEN (CASE WHEN ("m7"."c5" IS NOT NULL) THEN 'integer' WHEN ("m7"."c4" IS NOT NULL) THEN 'text' ELSE 'null' END = 'true') THEN 1 ELSE 0 END) FILTER (WHERE ((CASE CASE WHEN ("m7"."c5" IS NOT NULL) THEN 'integer' WHEN ("m7"."c4" IS NOT NULL) THEN 'text' ELSE 'null' END WHEN 'true' THEN 'b' WHEN 'false' THEN 'b' WHEN 'integer' THEN 'n' WHEN 'real' THEN 'n' ELSE CASE WHEN ("m7"."c5" IS NOT NULL) THEN 'integer' WHEN ("m7"."c4" IS NOT NULL) THEN 'text' ELSE 'null' END END = 'b') AND (coalesce("m7"."c5", "m7"."c4") IS NOT NULL))) IS NOT NULL) THEN CASE min(CASE WHEN (CASE WHEN ("m7"."c5" IS NOT NULL) THEN 'integer' WHEN ("m7"."c4" IS NOT NULL) THEN 'text' ELSE 'null' END = 'true') THEN 1 ELSE 0 END) FILTER (WHERE ((CASE CASE WHEN ("m7"."c5" IS NOT NULL) THEN 'integer' WHEN ("m7"."c4" IS NOT NULL) THEN 'text' ELSE 'null' END WHEN 'true' THEN 'b' WHEN 'false' THEN 'b' WHEN 'integer' THEN 'n' WHEN 'real' THEN 'n' ELSE CASE WHEN ("m7"."c5" IS NOT NULL) THEN 'integer' WHEN ("m7"."c4" IS NOT NULL) THEN 'text' ELSE 'null' END END = 'b') AND (coalesce("m7"."c5", "m7"."c4") IS NOT NULL))) WHEN 1 THEN 'true' ELSE 'false' END WHEN (min(coalesce("m7"."c5", "m7"."c4")) FILTER (WHERE ((CASE CASE WHEN ("m7"."c5" IS NOT NULL) THEN 'integer' WHEN ("m7"."c4" IS NOT NULL) THEN 'text' ELSE 'null' END WHEN 'true' THEN 'b' WHEN 'false' THEN 'b' WHEN 'integer' THEN 'n' WHEN 'real' THEN 'n' ELSE CASE WHEN ("m7"."c5" IS NOT NULL) THEN 'integer' WHEN ("m7"."c4" IS NOT NULL) THEN 'text' ELSE 'null' END END = 'n') AND (coalesce("m7"."c5", "m7"."c4") IS NOT NULL))) IS NOT NULL) THEN CASE WHEN (typeof(min(coalesce("m7"."c5", "m7"."c4")) FILTER (WHERE ((CASE CASE WHEN ("m7"."c5" IS NOT NULL) THEN 'integer' WHEN ("m7"."c4" IS NOT NULL) THEN 'text' ELSE 'null' END WHEN 'true' THEN 'b' WHEN 'false' THEN 'b' WHEN 'integer' THEN 'n' WHEN 'real' THEN 'n' ELSE CASE WHEN ("m7"."c5" IS NOT NULL) THEN 'integer' WHEN ("m7"."c4" IS NOT NULL) THEN 'text' ELSE 'null' END END = 'n') AND (coalesce("m7"."c5", "m7"."c4") IS NOT NULL)))) = 'integer') THEN 'integer' ELSE 'real' END ELSE 'null' END IN ('true', 'false', 'array', 'object')) THEN CASE WHEN (min(coalesce("m7"."c5", "m7"."c4")) FILTER (WHERE ((CASE CASE WHEN ("m7"."c5" IS NOT NULL) THEN 'integer' WHEN ("m7"."c4" IS NOT NULL) THEN 'text' ELSE 'null' END WHEN 'true' THEN 'b' WHEN 'false' THEN 'b' WHEN 'integer' THEN 'n' WHEN 'real' THEN 'n' ELSE CASE WHEN ("m7"."c5" IS NOT NULL) THEN 'integer' WHEN ("m7"."c4" IS NOT NULL) THEN 'text' ELSE 'null' END END = 'object') AND (coalesce("m7"."c5", "m7"."c4") IS NOT NULL))) IS NOT NULL) THEN 'object' WHEN (min(coalesce("m7"."c5", "m7"."c4")) FILTER (WHERE ((CASE CASE WHEN ("m7"."c5" IS NOT NULL) THEN 'integer' WHEN ("m7"."c4" IS NOT NULL) THEN 'text' ELSE 'null' END WHEN 'true' THEN 'b' WHEN 'false' THEN 'b' WHEN 'integer' THEN 'n' WHEN 'real' THEN 'n' ELSE CASE WHEN ("m7"."c5" IS NOT NULL) THEN 'integer' WHEN ("m7"."c4" IS NOT NULL) THEN 'text' ELSE 'null' END END = 'array') AND (coalesce("m7"."c5", "m7"."c4") IS NOT NULL))) IS NOT NULL) THEN 'array' WHEN (min(coalesce("m7"."c5", "m7"."c4")) FILTER (WHERE ((CASE CASE WHEN ("m7"."c5" IS NOT NULL) THEN 'integer' WHEN ("m7"."c4" IS NOT NULL) THEN 'text' ELSE 'null' END WHEN 'true' THEN 'b' WHEN 'false' THEN 'b' WHEN 'integer' THEN 'n' WHEN 'real' THEN 'n' ELSE CASE WHEN ("m7"."c5" IS NOT NULL) THEN 'integer' WHEN ("m7"."c4" IS NOT NULL) THEN 'text' ELSE 'null' END END = 'text') AND (coalesce("m7"."c5", "m7"."c4") IS NOT NULL))) IS NOT NULL) THEN 'text' WHEN (min(CASE WHEN (CASE WHEN ("m7"."c5" IS NOT NULL) THEN 'integer' WHEN ("m7"."c4" IS NOT NULL) THEN 'text' ELSE 'null' END = 'true') THEN 1 ELSE 0 END) FILTER (WHERE ((CASE CASE WHEN ("m7"."c5" IS NOT NULL) THEN 'integer' WHEN ("m7"."c4" IS NOT NULL) THEN 'text' ELSE 'null' END WHEN 'true' THEN 'b' WHEN 'false' THEN 'b' WHEN 'integer' THEN 'n' WHEN 'real' THEN 'n' ELSE CASE WHEN ("m7"."c5" IS NOT NULL) THEN 'integer' WHEN ("m7"."c4" IS NOT NULL) THEN 'text' ELSE 'null' END END = 'b') AND (coalesce("m7"."c5", "m7"."c4") IS NOT NULL))) IS NOT NULL) THEN CASE min(CASE WHEN (CASE WHEN ("m7"."c5" IS NOT NULL) THEN 'integer' WHEN ("m7"."c4" IS NOT NULL) THEN 'text' ELSE 'null' END = 'true') THEN 1 ELSE 0 END) FILTER (WHERE ((CASE CASE WHEN ("m7"."c5" IS NOT NULL) THEN 'integer' WHEN ("m7"."c4" IS NOT NULL) THEN 'text' ELSE 'null' END WHEN 'true' THEN 'b' WHEN 'false' THEN 'b' WHEN 'integer' THEN 'n' WHEN 'real' THEN 'n' ELSE CASE WHEN ("m7"."c5" IS NOT NULL) THEN 'integer' WHEN ("m7"."c4" IS NOT NULL) THEN 'text' ELSE 'null' END END = 'b') AND (coalesce("m7"."c5", "m7"."c4") IS NOT NULL))) WHEN 1 THEN 'true' ELSE 'false' END WHEN (min(coalesce("m7"."c5", "m7"."c4")) FILTER (WHERE ((CASE CASE WHEN ("m7"."c5" IS NOT NULL) THEN 'integer' WHEN ("m7"."c4" IS NOT NULL) THEN 'text' ELSE 'null' END WHEN 'true' THEN 'b' WHEN 'false' THEN 'b' WHEN 'integer' THEN 'n' WHEN 'real' THEN 'n' ELSE CASE WHEN ("m7"."c5" IS NOT NULL) THEN 'integer' WHEN ("m7"."c4" IS NOT NULL) THEN 'text' ELSE 'null' END END = 'n') AND (coalesce("m7"."c5", "m7"."c4") IS NOT NULL))) IS NOT NULL) THEN CASE WHEN (typeof(min(coalesce("m7"."c5", "m7"."c4")) FILTER (WHERE ((CASE CASE WHEN ("m7"."c5" IS NOT NULL) THEN 'integer' WHEN ("m7"."c4" IS NOT NULL) THEN 'text' ELSE 'null' END WHEN 'true' THEN 'b' WHEN 'false' THEN 'b' WHEN 'integer' THEN 'n' WHEN 'real' THEN 'n' ELSE CASE WHEN ("m7"."c5" IS NOT NULL) THEN 'integer' WHEN ("m7"."c4" IS NOT NULL) THEN 'text' ELSE 'null' END END = 'n') AND (coalesce("m7"."c5", "m7"."c4") IS NOT NULL)))) = 'integer') THEN 'integer' ELSE 'real' END ELSE 'null' END END AS "j9", coalesce(min(coalesce("m7"."c5", "m7"."c4")) FILTER (WHERE ((CASE CASE WHEN ("m7"."c5" IS NOT NULL) THEN 'integer' WHEN ("m7"."c4" IS NOT NULL) THEN 'text' ELSE 'null' END WHEN 'true' THEN 'b' WHEN 'false' THEN 'b' WHEN 'integer' THEN 'n' WHEN 'real' THEN 'n' ELSE CASE WHEN ("m7"."c5" IS NOT NULL) THEN 'integer' WHEN ("m7"."c4" IS NOT NULL) THEN 'text' ELSE 'null' END END = 'object') AND (coalesce("m7"."c5", "m7"."c4") IS NOT NULL))), min(coalesce("m7"."c5", "m7"."c4")) FILTER (WHERE ((CASE CASE WHEN ("m7"."c5" IS NOT NULL) THEN 'integer' WHEN ("m7"."c4" IS NOT NULL) THEN 'text' ELSE 'null' END WHEN 'true' THEN 'b' WHEN 'false' THEN 'b' WHEN 'integer' THEN 'n' WHEN 'real' THEN 'n' ELSE CASE WHEN ("m7"."c5" IS NOT NULL) THEN 'integer' WHEN ("m7"."c4" IS NOT NULL) THEN 'text' ELSE 'null' END END = 'array') AND (coalesce("m7"."c5", "m7"."c4") IS NOT NULL))), min(coalesce("m7"."c5", "m7"."c4")) FILTER (WHERE ((CASE CASE WHEN ("m7"."c5" IS NOT NULL) THEN 'integer' WHEN ("m7"."c4" IS NOT NULL) THEN 'text' ELSE 'null' END WHEN 'true' THEN 'b' WHEN 'false' THEN 'b' WHEN 'integer' THEN 'n' WHEN 'real' THEN 'n' ELSE CASE WHEN ("m7"."c5" IS NOT NULL) THEN 'integer' WHEN ("m7"."c4" IS NOT NULL) THEN 'text' ELSE 'null' END END = 'text') AND (coalesce("m7"."c5", "m7"."c4") IS NOT NULL))), min(CASE WHEN (CASE WHEN ("m7"."c5" IS NOT NULL) THEN 'integer' WHEN ("m7"."c4" IS NOT NULL) THEN 'text' ELSE 'null' END = 'true') THEN 1 ELSE 0 END) FILTER (WHERE ((CASE CASE WHEN ("m7"."c5" IS NOT NULL) THEN 'integer' WHEN ("m7"."c4" IS NOT NULL) THEN 'text' ELSE 'null' END WHEN 'true' THEN 'b' WHEN 'false' THEN 'b' WHEN 'integer' THEN 'n' WHEN 'real' THEN 'n' ELSE CASE WHEN ("m7"."c5" IS NOT NULL) THEN 'integer' WHEN ("m7"."c4" IS NOT NULL) THEN 'text' ELSE 'null' END END = 'b') AND (coalesce("m7"."c5", "m7"."c4") IS NOT NULL))), min(coalesce("m7"."c5", "m7"."c4")) FILTER (WHERE ((CASE CASE WHEN ("m7"."c5" IS NOT NULL) THEN 'integer' WHEN ("m7"."c4" IS NOT NULL) THEN 'text' ELSE 'null' END WHEN 'true' THEN 'b' WHEN 'false' THEN 'b' WHEN 'integer' THEN 'n' WHEN 'real' THEN 'n' ELSE CASE WHEN ("m7"."c5" IS NOT NULL) THEN 'integer' WHEN ("m7"."c4" IS NOT NULL) THEN 'text' ELSE 'null' END END = 'n') AND (coalesce("m7"."c5", "m7"."c4") IS NOT NULL)))) AS "c8" FROM (SELECT "n6"."name" AS "c4", "n6"."age" AS "c5" FROM "person" AS "n6") AS "m7") AS "w10";

-- case hunt.order_mixed_types_desc (fixture toy)
-- query
SELECT CASE "w10"."j9" WHEN 'true' THEN json('true') WHEN 'false' THEN json('false') WHEN 'array' THEN json("w10"."c8") WHEN 'object' THEN json("w10"."c8") ELSE json_quote("w10"."c8") END AS "c11" FROM (SELECT CASE WHEN (CASE WHEN ("m7"."c5" IS NOT NULL) THEN 'integer' WHEN ("m7"."c4" IS NOT NULL) THEN 'text' ELSE 'null' END IN ('true', 'false', 'array', 'object')) THEN CASE WHEN ("m7"."c5" IS NOT NULL) THEN 'integer' WHEN ("m7"."c4" IS NOT NULL) THEN 'text' ELSE 'null' END END AS "j9", coalesce("m7"."c5", "m7"."c4") AS "c8" FROM (SELECT "n6"."name" AS "c4", "n6"."age" AS "c5" FROM "person" AS "n6") AS "m7" ORDER BY CASE WHEN ("c8" IS NULL) THEN NULL WHEN ("j9" = 'object') THEN 0 WHEN ("j9" = 'array') THEN 1 WHEN ("j9" = 'text') THEN 2 WHEN ("j9" = 'true') THEN 3 WHEN ("j9" = 'false') THEN 3 WHEN ("j9" = 'integer') THEN 4 WHEN ("j9" = 'real') THEN 4 WHEN ("c8" < '') THEN 4 ELSE 2 END DESC NULLS FIRST, "c8" DESC NULLS FIRST) AS "w10";

-- case hunt.in_literal_strings (fixture toy)
-- query
SELECT "m7"."c3" AS "c8" FROM (SELECT "n6"."id" AS "c3", "n6"."age" AS "c5" FROM "person" AS "n6") AS "m7" WHERE CASE WHEN ("m7"."c5" IS NULL) THEN NULL ELSE 0 END;

-- case hunt.in_bool_int (fixture toy)
-- query
SELECT CASE WHEN (1 IS NULL) THEN NULL ELSE 0 END AS "c1", CASE WHEN (1 IS NULL) THEN NULL ELSE 0 END AS "c2";

-- case hunt.param_add_strings (fixture toy)
-- query, binds ?1=$a, ?2=$b
SELECT (?1 || ?2) AS "c1";

-- case hunt.param_int_eq_string (fixture toy)
-- query, binds ?1=$x
SELECT "m7"."c3" AS "c8" FROM (SELECT "n6"."id" AS "c3", "n6"."age" AS "c5" FROM "person" AS "n6") AS "m7" WHERE CASE WHEN (("m7"."c5" IS NULL) OR (?1 IS NULL)) THEN NULL ELSE 0 END;

-- case hunt.param_int_lt_string (fixture toy)
-- refused: read.where

-- case hunt.param_string_gt_int (fixture toy)
-- refused: read.where

-- case hunt.param_list_strings (fixture toy)
-- query, binds ?1=$ids (json)
SELECT "m7"."c3" AS "c8" FROM (SELECT "n6"."id" AS "c3" FROM "person" AS "n6") AS "m7" WHERE ("m7"."c3" IN (SELECT value FROM json_each(?1) WHERE type IN ('integer', 'real', 'null')));

-- case hunt.param_bool_eq_int (fixture toy)
-- query, binds ?1=$x
SELECT "m7"."c3" AS "c8" FROM (SELECT "n6"."id" AS "c3" FROM "person" AS "n6") AS "m7" WHERE CASE WHEN (("m7"."c3" IS NULL) OR (?1 IS NULL)) THEN NULL ELSE 0 END;

-- case hunt.param_contains_int (fixture toy)
-- refused: read.where.string

-- case hunt.param_to_integer_text (fixture toy)
-- query, binds ?1=$s
SELECT humemdb_to_integer(?1) AS "c1";

-- case hunt.param_bool_roundtrip (fixture toy)
-- query, binds ?1=$x
SELECT ?1 AS "c1";

-- case hunt.param_list_roundtrip (fixture toy)
-- query, binds ?1=$x
SELECT ?1 AS "c1";

-- case hunt.param_unwind_bool (fixture toy)
-- refused: read.unwind

-- case hunt.param_add_int_string (fixture toy)
-- query, binds ?1=$s
SELECT ("m7"."c5" || ?1) AS "c8" FROM (SELECT "n6"."id" AS "c3", "n6"."age" AS "c5" FROM "person" AS "n6") AS "m7" WHERE ("m7"."c3" = 1);

-- case hunt.param_bool_text (fixture toy)
-- query, binds ?1=$b
SELECT CASE NOT ?1 WHEN 0 THEN 'true' WHEN 1 THEN 'false' END AS "c1";

-- case rows.collected_in (fixture toy)
-- query
SELECT "m16"."c12" AS "c17", CASE WHEN "w9"."c8" IS NULL THEN NULL WHEN EXISTS (SELECT 1 FROM json_each("w9"."c8") AS q1 WHERE (CASE WHEN (("q1"."value" IS NULL) OR ("m16"."c10" IS NULL)) THEN NULL ELSE ((("q1"."value" -> '$."﷐_labels"') = json("m16"."c11")) AND (json_extract("q1"."value", '$."id"') = "m16"."c12")) END)) THEN 1 WHEN EXISTS (SELECT 1 FROM json_each("w9"."c8") AS q1 WHERE (CASE WHEN (("q1"."value" IS NULL) OR ("m16"."c10" IS NULL)) THEN NULL ELSE ((("q1"."value" -> '$."﷐_labels"') = json("m16"."c11")) AND (json_extract("q1"."value", '$."id"') = "m16"."c12")) END) IS NULL) THEN NULL ELSE 0 END AS "c18" FROM (SELECT json_group_array(json(CASE WHEN ("m7"."c1" IS NULL) THEN NULL ELSE json_patch('{}', json_object('id', "m7"."c3", 'name', "m7"."c4", 'age', "m7"."c5", '﷐_labels', json("m7"."c2"))) END)) FILTER (WHERE ("m7"."c1" IS NOT NULL)) AS "c8" FROM (SELECT "n6"."id" AS "c1", '["Person"]' AS "c2", "n6"."id" AS "c3", "n6"."name" AS "c4", "n6"."age" AS "c5" FROM "person" AS "n6") AS "m7" WHERE (("m7"."c3" < 3) AND ((+ "m7"."c3") < ''))) AS "w9" JOIN (SELECT "n15"."id" AS "c10", '["Person"]' AS "c11", "n15"."id" AS "c12" FROM "person" AS "n15") AS "m16";

-- case rows.collected_not_in (fixture toy)
-- query
SELECT "m16"."c12" AS "c17" FROM (SELECT json_group_array(json(CASE WHEN ("m7"."c1" IS NULL) THEN NULL ELSE json_patch('{}', json_object('id', "m7"."c3", 'name', "m7"."c4", 'age', "m7"."c5", '﷐_labels', json("m7"."c2"))) END)) FILTER (WHERE ("m7"."c1" IS NOT NULL)) AS "c8" FROM (SELECT "n6"."id" AS "c1", '["Person"]' AS "c2", "n6"."id" AS "c3", "n6"."name" AS "c4", "n6"."age" AS "c5" FROM "person" AS "n6") AS "m7" WHERE (("m7"."c3" < 3) AND ((+ "m7"."c3") < ''))) AS "w9" JOIN (SELECT "n15"."id" AS "c10", '["Person"]' AS "c11", "n15"."id" AS "c12" FROM "person" AS "n15") AS "m16" WHERE (NOT CASE WHEN "w9"."c8" IS NULL THEN NULL WHEN EXISTS (SELECT 1 FROM json_each("w9"."c8") AS q1 WHERE (CASE WHEN (("q1"."value" IS NULL) OR ("m16"."c10" IS NULL)) THEN NULL ELSE ((("q1"."value" -> '$."﷐_labels"') = json("m16"."c11")) AND (json_extract("q1"."value", '$."id"') = "m16"."c12")) END)) THEN 1 WHEN EXISTS (SELECT 1 FROM json_each("w9"."c8") AS q1 WHERE (CASE WHEN (("q1"."value" IS NULL) OR ("m16"."c10" IS NULL)) THEN NULL ELSE ((("q1"."value" -> '$."﷐_labels"') = json("m16"."c11")) AND (json_extract("q1"."value", '$."id"') = "m16"."c12")) END) IS NULL) THEN NULL ELSE 0 END);

-- case rows.collected_unwind_eq (fixture toy)
-- query
SELECT "m17"."c13" AS "c18" FROM (SELECT json_group_array(json(CASE WHEN ("m7"."c1" IS NULL) THEN NULL ELSE json_patch('{}', json_object('id', "m7"."c3", 'name', "m7"."c4", 'age', "m7"."c5", '﷐_labels', json("m7"."c2"))) END)) FILTER (WHERE ("m7"."c1" IS NOT NULL)) AS "c8" FROM (SELECT "n6"."id" AS "c1", '["Person"]' AS "c2", "n6"."id" AS "c3", "n6"."name" AS "c4", "n6"."age" AS "c5" FROM "person" AS "n6") AS "m7" WHERE (("m7"."c3" < 3) AND ((+ "m7"."c3") < ''))) AS "w9" JOIN json_each("w9"."c8") AS "u10" JOIN (SELECT "n16"."id" AS "c11", '["Person"]' AS "c12", "n16"."id" AS "c13" FROM "person" AS "n16") AS "m17" WHERE CASE WHEN ((json("u10"."value") IS NULL) OR ("m17"."c11" IS NULL)) THEN NULL ELSE (((json("u10"."value") -> '$."﷐_labels"') = json("m17"."c12")) AND (json_extract(json("u10"."value"), '$."id"') = "m17"."c13")) END;

-- case rows.collected_unwind_ne (fixture toy)
-- query
SELECT CASE "w21"."j19" WHEN 'true' THEN json('true') WHEN 'false' THEN json('false') WHEN 'array' THEN json("w21"."c18") WHEN 'object' THEN json("w21"."c18") ELSE json_quote("w21"."c18") END AS "c22", "w21"."c20" AS "c23" FROM (SELECT CASE WHEN (json_type("u10"."value", '$."id"') IN ('true', 'false', 'array', 'object')) THEN json_type("u10"."value", '$."id"') END AS "j19", json_extract("u10"."value", '$."id"') AS "c18", "m17"."c13" AS "c20" FROM (SELECT json_group_array(json(CASE WHEN ("m7"."c1" IS NULL) THEN NULL ELSE json_patch('{}', json_object('id', "m7"."c3", 'name', "m7"."c4", 'age', "m7"."c5", '﷐_labels', json("m7"."c2"))) END)) FILTER (WHERE ("m7"."c1" IS NOT NULL)) AS "c8" FROM (SELECT "n6"."id" AS "c1", '["Person"]' AS "c2", "n6"."id" AS "c3", "n6"."name" AS "c4", "n6"."age" AS "c5" FROM "person" AS "n6") AS "m7" WHERE (("m7"."c3" < 3) AND ((+ "m7"."c3") < ''))) AS "w9" JOIN json_each("w9"."c8") AS "u10" JOIN (SELECT "n16"."id" AS "c11", '["Person"]' AS "c12", "n16"."id" AS "c13" FROM "person" AS "n16") AS "m17" WHERE (NOT CASE WHEN ((json("u10"."value") IS NULL) OR ("m17"."c11" IS NULL)) THEN NULL ELSE (((json("u10"."value") -> '$."﷐_labels"') = json("m17"."c12")) AND (json_extract(json("u10"."value"), '$."id"') = "m17"."c13")) END)) AS "w21";

-- case rows.collected_any (fixture toy)
-- query
SELECT "m16"."c12" AS "c17", CASE WHEN "w9"."c8" IS NULL THEN NULL WHEN EXISTS (SELECT 1 FROM json_each("w9"."c8") AS q1 WHERE (CASE WHEN ((json("q1"."value") IS NULL) OR ("m16"."c10" IS NULL)) THEN NULL ELSE (((json("q1"."value") -> '$."﷐_labels"') = json("m16"."c11")) AND (json_extract(json("q1"."value"), '$."id"') = "m16"."c12")) END)) THEN 1 WHEN EXISTS (SELECT 1 FROM json_each("w9"."c8") AS q1 WHERE (CASE WHEN ((json("q1"."value") IS NULL) OR ("m16"."c10" IS NULL)) THEN NULL ELSE (((json("q1"."value") -> '$."﷐_labels"') = json("m16"."c11")) AND (json_extract(json("q1"."value"), '$."id"') = "m16"."c12")) END) IS NULL) THEN NULL ELSE 0 END AS "c18", CASE WHEN "w9"."c8" IS NULL THEN NULL WHEN EXISTS (SELECT 1 FROM json_each("w9"."c8") AS q2 WHERE NOT (CASE WHEN ((json("q2"."value") IS NULL) OR ("m16"."c10" IS NULL)) THEN NULL ELSE (((json("q2"."value") -> '$."﷐_labels"') = json("m16"."c11")) AND (json_extract(json("q2"."value"), '$."id"') = "m16"."c12")) END)) THEN 0 WHEN EXISTS (SELECT 1 FROM json_each("w9"."c8") AS q2 WHERE (CASE WHEN ((json("q2"."value") IS NULL) OR ("m16"."c10" IS NULL)) THEN NULL ELSE (((json("q2"."value") -> '$."﷐_labels"') = json("m16"."c11")) AND (json_extract(json("q2"."value"), '$."id"') = "m16"."c12")) END) IS NULL) THEN NULL ELSE 1 END AS "c19", CASE WHEN "w9"."c8" IS NULL THEN NULL WHEN EXISTS (SELECT 1 FROM json_each("w9"."c8") AS q3 WHERE (CASE WHEN ((json("q3"."value") IS NULL) OR ("m16"."c10" IS NULL)) THEN NULL ELSE (((json("q3"."value") -> '$."﷐_labels"') = json("m16"."c11")) AND (json_extract(json("q3"."value"), '$."id"') = "m16"."c12")) END)) THEN 0 WHEN EXISTS (SELECT 1 FROM json_each("w9"."c8") AS q3 WHERE (CASE WHEN ((json("q3"."value") IS NULL) OR ("m16"."c10" IS NULL)) THEN NULL ELSE (((json("q3"."value") -> '$."﷐_labels"') = json("m16"."c11")) AND (json_extract(json("q3"."value"), '$."id"') = "m16"."c12")) END) IS NULL) THEN NULL ELSE 1 END AS "c20", CASE WHEN "w9"."c8" IS NULL THEN NULL WHEN (SELECT count(*) FROM json_each("w9"."c8") AS q4 WHERE (CASE WHEN ((json("q4"."value") IS NULL) OR ("m16"."c10" IS NULL)) THEN NULL ELSE (((json("q4"."value") -> '$."﷐_labels"') = json("m16"."c11")) AND (json_extract(json("q4"."value"), '$."id"') = "m16"."c12")) END)) > 1 THEN 0 WHEN EXISTS (SELECT 1 FROM json_each("w9"."c8") AS q4 WHERE (CASE WHEN ((json("q4"."value") IS NULL) OR ("m16"."c10" IS NULL)) THEN NULL ELSE (((json("q4"."value") -> '$."﷐_labels"') = json("m16"."c11")) AND (json_extract(json("q4"."value"), '$."id"') = "m16"."c12")) END) IS NULL) THEN NULL WHEN (SELECT count(*) FROM json_each("w9"."c8") AS q4 WHERE (CASE WHEN ((json("q4"."value") IS NULL) OR ("m16"."c10" IS NULL)) THEN NULL ELSE (((json("q4"."value") -> '$."﷐_labels"') = json("m16"."c11")) AND (json_extract(json("q4"."value"), '$."id"') = "m16"."c12")) END)) = 1 THEN 1 ELSE 0 END AS "c21" FROM (SELECT json_group_array(json(CASE WHEN ("m7"."c1" IS NULL) THEN NULL ELSE json_patch('{}', json_object('id', "m7"."c3", 'name', "m7"."c4", 'age', "m7"."c5", '﷐_labels', json("m7"."c2"))) END)) FILTER (WHERE ("m7"."c1" IS NOT NULL)) AS "c8" FROM (SELECT "n6"."id" AS "c1", '["Person"]' AS "c2", "n6"."id" AS "c3", "n6"."name" AS "c4", "n6"."age" AS "c5" FROM "person" AS "n6") AS "m7" WHERE (("m7"."c3" < 3) AND ((+ "m7"."c3") < ''))) AS "w9" JOIN (SELECT "n15"."id" AS "c10", '["Person"]' AS "c11", "n15"."id" AS "c12" FROM "person" AS "n15") AS "m16";

-- case rows.collected_index (fixture toy)
-- query
SELECT "m22"."c18" AS "c23", CASE WHEN ((json(json_extract("w15"."c14", '$[0]')) IS NULL) OR ("m22"."c16" IS NULL)) THEN NULL ELSE (((json(json_extract("w15"."c14", '$[0]')) -> '$."﷐_labels"') = json("m22"."c17")) AND (json_extract(json(json_extract("w15"."c14", '$[0]')), '$."id"') = "m22"."c18")) END AS "c24", CASE WHEN ((json(json_extract("w15"."c14", '$[1]')) IS NULL) OR ("m22"."c16" IS NULL)) THEN NULL ELSE (((json(json_extract("w15"."c14", '$[1]')) -> '$."﷐_labels"') = json("m22"."c17")) AND (json_extract(json(json_extract("w15"."c14", '$[1]')), '$."id"') = "m22"."c18")) END AS "c25", CASE WHEN ((json(json_extract("w15"."c14", '$[0]')) IS NULL) OR ("m22"."c16" IS NULL)) THEN NULL ELSE (((json(json_extract("w15"."c14", '$[0]')) -> '$."﷐_labels"') = json("m22"."c17")) AND (json_extract(json(json_extract("w15"."c14", '$[0]')), '$."id"') = "m22"."c18")) END AS "c26", CASE WHEN ((json(json_extract("w15"."c14", '$[#-1]')) IS NULL) OR ("m22"."c16" IS NULL)) THEN NULL ELSE (((json(json_extract("w15"."c14", '$[#-1]')) -> '$."﷐_labels"') = json("m22"."c17")) AND (json_extract(json(json_extract("w15"."c14", '$[#-1]')), '$."id"') = "m22"."c18")) END AS "c27" FROM (SELECT json_group_array(json(CASE WHEN ("w13"."c8" IS NULL) THEN NULL ELSE json_patch('{}', json_object('id', "w13"."c10", 'name', "w13"."c11", 'age', "w13"."c12", '﷐_labels', json("w13"."c9"))) END)) FILTER (WHERE ("w13"."c8" IS NOT NULL)) AS "c14" FROM (SELECT "m7"."c1" AS "c8", "m7"."c2" AS "c9", "m7"."c3" AS "c10", "m7"."c4" AS "c11", "m7"."c5" AS "c12" FROM (SELECT "n6"."id" AS "c1", '["Person"]' AS "c2", "n6"."id" AS "c3", "n6"."name" AS "c4", "n6"."age" AS "c5" FROM "person" AS "n6") AS "m7" ORDER BY CASE WHEN ("c10" < CAST('' AS BLOB)) THEN ("c10" < '') END ASC NULLS LAST, "c10" ASC NULLS LAST) AS "w13") AS "w15" JOIN (SELECT "n21"."id" AS "c16", '["Person"]' AS "c17", "n21"."id" AS "c18" FROM "person" AS "n21") AS "m22";

-- case rows.collected_distinct (fixture toy)
-- query
SELECT json_array_length("w20"."c19") AS "c21" FROM (SELECT json_group_array(DISTINCT json(CASE WHEN ("m18"."c10" IS NULL) THEN NULL ELSE json_patch('{}', json_object('id', "m18"."c12", 'name', "m18"."c13", 'age', "m18"."c14", '﷐_labels', json("m18"."c11"))) END)) FILTER (WHERE ("m18"."c10" IS NOT NULL)) AS "c19" FROM (SELECT "n16"."id" AS "c10", '["Person"]' AS "c11", "n16"."id" AS "c12", "n16"."name" AS "c13", "n16"."age" AS "c14" FROM "person" AS "n16" JOIN "knows" AS "r17" WHERE (("r17"."a" IS NOT NULL) AND ("r17"."b" = "n16"."id"))) AS "m18") AS "w20";

-- case rows.collected_rel_in (fixture toy)
-- query
SELECT "m58"."c38" AS "c59", CASE WHEN "w30"."c29" IS NULL THEN NULL WHEN EXISTS (SELECT 1 FROM json_each("w30"."c29") AS q1 WHERE (CASE WHEN (("q1"."value" IS NULL) OR ("m58"."c36" IS NULL)) THEN NULL ELSE ((json_extract("q1"."value", '$."﷐_type"') = "m58"."c37") AND (json_extract("q1"."value", '$."id"') = "m58"."c38")) END)) THEN 1 WHEN EXISTS (SELECT 1 FROM json_each("w30"."c29") AS q1 WHERE (CASE WHEN (("q1"."value" IS NULL) OR ("m58"."c36" IS NULL)) THEN NULL ELSE ((json_extract("q1"."value", '$."﷐_type"') = "m58"."c37") AND (json_extract("q1"."value", '$."id"') = "m58"."c38")) END) IS NULL) THEN NULL ELSE 0 END AS "c60" FROM (SELECT json_group_array(json(CASE WHEN ("m28"."c6" IS NULL) THEN NULL ELSE json_patch('{}', json_object('id', "m28"."c8", 'since', "m28"."c9", '﷐_type', "m28"."c7")) END)) FILTER (WHERE ("m28"."c6" IS NOT NULL)) AS "c29" FROM (SELECT "r27"."id" AS "c6", 'KNOWS' AS "c7", "r27"."id" AS "c8", "r27"."since" AS "c9" FROM "knows" AS "r27" WHERE (("r27"."a" IS NOT NULL) AND ("r27"."b" IS NOT NULL))) AS "m28" WHERE (("m28"."c8" < 12) AND ((+ "m28"."c8") < ''))) AS "w30" JOIN (SELECT "r57"."id" AS "c36", 'KNOWS' AS "c37", "r57"."id" AS "c38" FROM "knows" AS "r57" WHERE (("r57"."a" IS NOT NULL) AND ("r57"."b" IS NOT NULL))) AS "m58";

-- case rows.collected_other_label (fixture toy)
-- query
SELECT "m15"."c11" AS "c16", CASE WHEN "w8"."c7" IS NULL THEN NULL WHEN EXISTS (SELECT 1 FROM json_each("w8"."c7") AS q1 WHERE (CASE WHEN (("q1"."value" IS NULL) OR ("m15"."c9" IS NULL)) THEN NULL ELSE ((("q1"."value" -> '$."﷐_labels"') = json("m15"."c10")) AND (json_extract("q1"."value", '$."id"') = "m15"."c11")) END)) THEN 1 WHEN EXISTS (SELECT 1 FROM json_each("w8"."c7") AS q1 WHERE (CASE WHEN (("q1"."value" IS NULL) OR ("m15"."c9" IS NULL)) THEN NULL ELSE ((("q1"."value" -> '$."﷐_labels"') = json("m15"."c10")) AND (json_extract("q1"."value", '$."id"') = "m15"."c11")) END) IS NULL) THEN NULL ELSE 0 END AS "c17" FROM (SELECT json_group_array(json(CASE WHEN ("m6"."c1" IS NULL) THEN NULL ELSE json_patch('{}', json_object('id', "m6"."c3", 'name', "m6"."c4", '﷐_labels', json("m6"."c2"))) END)) FILTER (WHERE ("m6"."c1" IS NOT NULL)) AS "c7" FROM (SELECT "n5"."id" AS "c1", '["City"]' AS "c2", "n5"."id" AS "c3", "n5"."name" AS "c4" FROM "city" AS "n5") AS "m6") AS "w8" JOIN (SELECT "n14"."id" AS "c9", '["Person"]' AS "c10", "n14"."id" AS "c11" FROM "person" AS "n14") AS "m15";

-- case rows.case_mixed (fixture toy)
-- query
SELECT "w15"."c10" AS "c16", (("w15"."c13" <> 'keep') OR ((NOT ("w15"."j14" IN ('text'))) AND (("w15"."c13" IS NOT NULL) AND ('keep' IS NOT NULL)))) AS "c17", (("w15"."c13" = 'keep') AND (("w15"."j14" IN ('text')) OR (("w15"."c13" IS NULL) OR ('keep' IS NULL)))) AS "c18", (("w15"."c13" IN ('keep')) AND (("w15"."c13" IS NULL) OR (CASE "w15"."j14" WHEN 'true' THEN 'b' WHEN 'false' THEN 'b' WHEN 'integer' THEN 'n' WHEN 'real' THEN 'n' ELSE "w15"."j14" END = 'text'))) AS "c19", (("w15"."c13" = 0) AND (("w15"."j14" IN ('integer', 'real')) OR (("w15"."c13" IS NULL) OR (0 IS NULL)))) AS "c20" FROM (SELECT "m7"."c3" AS "c10", CASE CASE WHEN CASE WHEN ("m7"."c5" < '') THEN ("m7"."c5" > 35) END THEN 'integer' ELSE 'text' END WHEN 'integer' THEN 'real' WHEN 'null' THEN NULL ELSE CASE WHEN CASE WHEN ("m7"."c5" < '') THEN ("m7"."c5" > 35) END THEN 'integer' ELSE 'text' END END AS "j14", CASE WHEN CASE WHEN ("m7"."c5" < '') THEN ("m7"."c5" > 35) END THEN 0 ELSE 'keep' END AS "c13" FROM (SELECT "n6"."id" AS "c3", "n6"."age" AS "c5" FROM "person" AS "n6") AS "m7") AS "w15";

-- case rows.case_bool_first (fixture toy)
-- query
SELECT "w21"."c16" AS "c22", "w21"."c17" AS "c23", "w21"."c18" AS "c24", CASE "w21"."j20" WHEN 'true' THEN json('true') WHEN 'false' THEN json('false') WHEN 'array' THEN json("w21"."c19") WHEN 'object' THEN json("w21"."c19") ELSE json_quote("w21"."c19") END AS "c25" FROM (SELECT "w15"."c10" AS "c16", CASE WHEN (("w15"."c13" IS NULL) OR (1 IS NULL)) THEN NULL ELSE ("w15"."j14" = CASE WHEN (1 IS NULL) THEN NULL WHEN 1 THEN 'true' ELSE 'false' END) END AS "c17", (("w15"."c13" = 1) AND (("w15"."j14" IN ('integer', 'real')) OR (("w15"."c13" IS NULL) OR (1 IS NULL)))) AS "c18", CASE WHEN ("w15"."j14" IN ('true', 'false', 'array', 'object')) THEN "w15"."j14" END AS "j20", "w15"."c13" AS "c19" FROM (SELECT "m7"."c3" AS "c10", CASE CASE WHEN ("m7"."c3" = 1) THEN CASE WHEN (1 IS NULL) THEN 'null' WHEN 1 THEN 'true' ELSE 'false' END ELSE 'integer' END WHEN 'integer' THEN 'real' WHEN 'null' THEN NULL ELSE CASE WHEN ("m7"."c3" = 1) THEN CASE WHEN (1 IS NULL) THEN 'null' WHEN 1 THEN 'true' ELSE 'false' END ELSE 'integer' END END AS "j14", CASE WHEN ("m7"."c3" = 1) THEN 1 ELSE "m7"."c3" END AS "c13" FROM (SELECT "n6"."id" AS "c3" FROM "person" AS "n6") AS "m7") AS "w15") AS "w21";

-- case rows.case_bool_last (fixture toy)
-- query
SELECT "w21"."c16" AS "c22", "w21"."c17" AS "c23", "w21"."c18" AS "c24", CASE "w21"."j20" WHEN 'true' THEN json('true') WHEN 'false' THEN json('false') WHEN 'array' THEN json("w21"."c19") WHEN 'object' THEN json("w21"."c19") ELSE json_quote("w21"."c19") END AS "c25" FROM (SELECT "w15"."c10" AS "c16", CASE WHEN (("w15"."c13" IS NULL) OR (0 IS NULL)) THEN NULL ELSE ("w15"."j14" = CASE WHEN (0 IS NULL) THEN NULL WHEN 0 THEN 'true' ELSE 'false' END) END AS "c17", (("w15"."c13" = 1) AND (("w15"."j14" IN ('integer', 'real')) OR (("w15"."c13" IS NULL) OR (1 IS NULL)))) AS "c18", CASE WHEN ("w15"."j14" IN ('true', 'false', 'array', 'object')) THEN "w15"."j14" END AS "j20", "w15"."c13" AS "c19" FROM (SELECT "m7"."c3" AS "c10", CASE CASE WHEN ("m7"."c3" = 1) THEN 'integer' ELSE CASE WHEN (0 IS NULL) THEN 'null' WHEN 0 THEN 'true' ELSE 'false' END END WHEN 'integer' THEN 'real' WHEN 'null' THEN NULL ELSE CASE WHEN ("m7"."c3" = 1) THEN 'integer' ELSE CASE WHEN (0 IS NULL) THEN 'null' WHEN 0 THEN 'true' ELSE 'false' END END END AS "j14", CASE WHEN ("m7"."c3" = 1) THEN "m7"."c3" ELSE 0 END AS "c13" FROM (SELECT "n6"."id" AS "c3" FROM "person" AS "n6") AS "m7") AS "w15") AS "w21";

-- case rows.case_in_list (fixture toy)
-- query
SELECT "m7"."c3" AS "c8", ((CASE WHEN ("m7"."c3" = 1) THEN 1 ELSE 'a' END IN ('a')) AND ((CASE WHEN ("m7"."c3" = 1) THEN 1 ELSE 'a' END IS NULL) OR (CASE CASE WHEN ("m7"."c3" = 1) THEN 'integer' ELSE 'text' END WHEN 'true' THEN 'b' WHEN 'false' THEN 'b' WHEN 'integer' THEN 'n' WHEN 'real' THEN 'n' ELSE CASE WHEN ("m7"."c3" = 1) THEN 'integer' ELSE 'text' END END = 'text'))) AS "c9", ((CASE WHEN ("m7"."c3" = 1) THEN 1 ELSE 'a' END = 'a') AND ((CASE WHEN ("m7"."c3" = 1) THEN 'integer' ELSE 'text' END IN ('text')) OR ((CASE WHEN ("m7"."c3" = 1) THEN 1 ELSE 'a' END IS NULL) OR ('a' IS NULL)))) AS "c10" FROM (SELECT "n6"."id" AS "c3" FROM "person" AS "n6") AS "m7";

-- case rows.case_toint (fixture toy)
-- query
SELECT "m7"."c3" AS "c8", CASE WHEN ((CASE WHEN ("m7"."c3" = 1) THEN 'integer' ELSE 'text' END IS NULL) OR (CASE CASE WHEN ("m7"."c3" = 1) THEN 'integer' ELSE 'text' END WHEN 'true' THEN 'b' WHEN 'false' THEN 'b' WHEN 'integer' THEN 'n' WHEN 'real' THEN 'n' ELSE CASE WHEN ("m7"."c3" = 1) THEN 'integer' ELSE 'text' END END IN ('n', 'b', 'null'))) THEN CAST(CASE WHEN ("m7"."c3" = 1) THEN 1 ELSE '7' END AS INTEGER) WHEN (CASE CASE WHEN ("m7"."c3" = 1) THEN 'integer' ELSE 'text' END WHEN 'true' THEN 'b' WHEN 'false' THEN 'b' WHEN 'integer' THEN 'n' WHEN 'real' THEN 'n' ELSE CASE WHEN ("m7"."c3" = 1) THEN 'integer' ELSE 'text' END END = 'text') THEN humemdb_to_integer(CASE WHEN ("m7"."c3" = 1) THEN 1 ELSE '7' END) ELSE humemdb_type_fail('toInteger() and toFloat() take a number, a boolean, or a string') END AS "c9" FROM (SELECT "n6"."id" AS "c3" FROM "person" AS "n6") AS "m7";

-- case rows.case_num_mix (fixture toy)
-- query
SELECT "w12"."c8" AS "c13", CASE "w12"."j10" WHEN 'true' THEN json('true') WHEN 'false' THEN json('false') WHEN 'array' THEN json("w12"."c9") WHEN 'object' THEN json("w12"."c9") ELSE json_quote("w12"."c9") END AS "c14", "w12"."c11" AS "c15" FROM (SELECT "m7"."c3" AS "c8", CASE WHEN (CASE WHEN ("m7"."c3" = 1) THEN 'integer' ELSE 'real' END IN ('true', 'false', 'array', 'object')) THEN CASE WHEN ("m7"."c3" = 1) THEN 'integer' ELSE 'real' END END AS "j10", CASE WHEN ("m7"."c3" = 1) THEN 1 ELSE 2.5 END AS "c9", ((CASE WHEN ("m7"."c3" = 1) THEN 1 ELSE 2.5 END = 1) AND ((CASE WHEN ("m7"."c3" = 1) THEN 'integer' ELSE 'real' END IN ('integer', 'real')) OR ((CASE WHEN ("m7"."c3" = 1) THEN 1 ELSE 2.5 END IS NULL) OR (1 IS NULL)))) AS "c11" FROM (SELECT "n6"."id" AS "c3" FROM "person" AS "n6") AS "m7") AS "w12";

-- case rows.map_match_text (fixture toy)
-- query, binds ?1=$l (json)
SELECT "m8"."c4" AS "c9" FROM json_each(CASE WHEN (?1 = 'null') THEN NULL ELSE ?1 END) AS "u1" JOIN (SELECT "n7"."id" AS "c4" FROM "person" AS "n7") AS "m8" WHERE ((json_extract("u1"."value", '$."id"') = "m8"."c4") AND ((json_type("u1"."value", '$."id"') IN ('integer', 'real')) OR ((json_extract("u1"."value", '$."id"') IS NULL) OR ("m8"."c4" IS NULL))));

-- case rows.map_match_true (fixture toy)
-- query, binds ?1=$l (json)
SELECT "m8"."c4" AS "c9" FROM json_each(CASE WHEN (?1 = 'null') THEN NULL ELSE ?1 END) AS "u1" JOIN (SELECT "n7"."id" AS "c4" FROM "person" AS "n7") AS "m8" WHERE ((json_extract("u1"."value", '$."id"') = "m8"."c4") AND ((json_type("u1"."value", '$."id"') IN ('integer', 'real')) OR ((json_extract("u1"."value", '$."id"') IS NULL) OR ("m8"."c4" IS NULL))));

-- case rows.map_match_float (fixture toy)
-- query, binds ?1=$l (json)
SELECT "m8"."c4" AS "c9" FROM json_each(CASE WHEN (?1 = 'null') THEN NULL ELSE ?1 END) AS "u1" JOIN (SELECT "n7"."id" AS "c4" FROM "person" AS "n7") AS "m8" WHERE ((json_extract("u1"."value", '$."id"') = "m8"."c4") AND ((json_type("u1"."value", '$."id"') IN ('integer', 'real')) OR ((json_extract("u1"."value", '$."id"') IS NULL) OR ("m8"."c4" IS NULL))));

-- case rows.map_match_null (fixture toy)
-- query, binds ?1=$l (json)
SELECT "m8"."c4" AS "c9" FROM json_each(CASE WHEN (?1 = 'null') THEN NULL ELSE ?1 END) AS "u1" JOIN (SELECT "n7"."id" AS "c4" FROM "person" AS "n7") AS "m8" WHERE ((json_extract("u1"."value", '$."id"') = "m8"."c4") AND ((json_type("u1"."value", '$."id"') IN ('integer', 'real')) OR ((json_extract("u1"."value", '$."id"') IS NULL) OR ("m8"."c4" IS NULL))));

-- case rows.map_match_int (fixture toy)
-- query, binds ?1=$l (json)
SELECT "m8"."c4" AS "c9" FROM json_each(CASE WHEN (?1 = 'null') THEN NULL ELSE ?1 END) AS "u1" JOIN (SELECT "n7"."id" AS "c4" FROM "person" AS "n7") AS "m8" WHERE ((json_extract("u1"."value", '$."id"') = "m8"."c4") AND ((json_type("u1"."value", '$."id"') IN ('integer', 'real')) OR ((json_extract("u1"."value", '$."id"') IS NULL) OR ("m8"."c4" IS NULL))));

-- case rows.map_form_0 (fixture toy)
-- query, binds ?1=$m (json), ?2=$m (json)
SELECT "m7"."c3" AS "c8" FROM (SELECT "n6"."id" AS "c3" FROM "person" AS "n6") AS "m7" WHERE ((json_extract(?1, '$."id"') = "m7"."c3") AND ((json_type(?2, '$."id"') IN ('integer', 'real')) OR ((json_extract(?1, '$."id"') IS NULL) OR ("m7"."c3" IS NULL))));

-- case rows.map_form_1 (fixture toy)
-- query, binds ?1=$m (json), ?2=$m (json)
SELECT "m7"."c3" AS "c8" FROM (SELECT "n6"."id" AS "c3" FROM "person" AS "n6") AS "m7" WHERE ((json_extract(?1, '$."id"') = "m7"."c3") AND ((json_type(?2, '$."id"') IN ('integer', 'real')) OR ((json_extract(?1, '$."id"') IS NULL) OR ("m7"."c3" IS NULL))));

-- case rows.map_form_2 (fixture toy)
-- query
SELECT "m8"."c4" AS "c9" FROM json_each(json_array(2, '3')) AS "u1" JOIN (SELECT "n7"."id" AS "c4" FROM "person" AS "n7") AS "m8" WHERE (("u1"."value" = "m8"."c4") AND (("u1"."type" IN ('integer', 'real')) OR (("u1"."value" IS NULL) OR ("m8"."c4" IS NULL))));

-- case rows.map_form_3 (fixture toy)
-- query, binds ?1=$m (json), ?2=$m (json)
SELECT "m7"."c3" AS "c8" FROM (SELECT "n6"."id" AS "c3" FROM "person" AS "n6") AS "m7" WHERE ((json_extract(?1, '$."id"') = "m7"."c3") AND ((json_type(?2, '$."id"') IN ('integer', 'real')) OR ((json_extract(?1, '$."id"') IS NULL) OR ("m7"."c3" IS NULL))));

-- case rows.map_form_4 (fixture toy)
-- query, binds ?1=$m (json), ?2=$m (json)
SELECT "m7"."c3" AS "c8", CASE WHEN ((json_extract(?1, '$."x"') = "m7"."c3") AND ((json_type(?2, '$."x"') IN ('integer', 'real')) OR ((json_extract(?1, '$."x"') IS NULL) OR ("m7"."c3" IS NULL)))) THEN 'y' ELSE 'n' END AS "c9" FROM (SELECT "n6"."id" AS "c3" FROM "person" AS "n6") AS "m7";

-- case rows.map_form_5 (fixture toy)
-- refused: read.quantifier

-- case rows.map_form_6 (fixture toy)
-- query, binds ?1=$m (json), ?2=$m (json)
SELECT "m7"."c3" AS "c8" FROM (SELECT "n6"."id" AS "c3", "n6"."age" AS "c5" FROM "person" AS "n6") AS "m7" WHERE CASE WHEN ("m7"."c5" < '') THEN CASE WHEN (CASE json_type(?2, '$."x"') WHEN 'true' THEN 'b' WHEN 'false' THEN 'b' WHEN 'integer' THEN 'n' WHEN 'real' THEN 'n' ELSE json_type(?2, '$."x"') END = 'n') THEN ("m7"."c5" > json_extract(?1, '$."x"')) END END;

-- case rows.map_form_7 (fixture toy)
-- query, binds ?1=$m (json), ?2=$m (json)
SELECT "m7"."c3" AS "c8" FROM (SELECT "n6"."id" AS "c3", "n6"."name" AS "c4" FROM "person" AS "n6") AS "m7" WHERE CASE WHEN (CASE json_type(?2, '$."x"') WHEN 'true' THEN 'b' WHEN 'false' THEN 'b' WHEN 'integer' THEN 'n' WHEN 'real' THEN 'n' ELSE json_type(?2, '$."x"') END = 'text') THEN ("m7"."c4" > json_extract(?1, '$."x"')) END;

-- case rows.map_form_8 (fixture toy)
-- query, binds ?1=$m (json), ?2=$m (json)
SELECT "m7"."c3" AS "c8" FROM (SELECT "n6"."id" AS "c3", "n6"."age" AS "c5" FROM "person" AS "n6") AS "m7" WHERE CASE WHEN ("m7"."c5" < '') THEN CASE WHEN (CASE json_type(?2, '$."x"') WHEN 'true' THEN 'b' WHEN 'false' THEN 'b' WHEN 'integer' THEN 'n' WHEN 'real' THEN 'n' ELSE json_type(?2, '$."x"') END = 'n') THEN ("m7"."c5" >= json_extract(?1, '$."x"')) END END;

-- case rows.map_form_9 (fixture toy)
-- query, binds ?1=$m (json), ?2=$m (json)
SELECT "m7"."c3" AS "c8" FROM (SELECT "n6"."id" AS "c3", "n6"."age" AS "c5" FROM "person" AS "n6") AS "m7" WHERE CASE WHEN ("m7"."c5" < '') THEN CASE WHEN (CASE json_type(?2, '$."x"') WHEN 'true' THEN 'b' WHEN 'false' THEN 'b' WHEN 'integer' THEN 'n' WHEN 'real' THEN 'n' ELSE json_type(?2, '$."x"') END = 'n') THEN ("m7"."c5" < json_extract(?1, '$."x"')) END END;

-- case rows.unwind_null_param (fixture toy)
-- query, binds ?1=$l (json)
SELECT CASE "w4"."j3" WHEN 'true' THEN json('true') WHEN 'false' THEN json('false') WHEN 'array' THEN json("w4"."c2") WHEN 'object' THEN json("w4"."c2") ELSE json_quote("w4"."c2") END AS "c5" FROM (SELECT CASE WHEN ("u1"."type" IN ('true', 'false', 'array', 'object')) THEN "u1"."type" END AS "j3", "u1"."value" AS "c2" FROM json_each(CASE WHEN (?1 = 'null') THEN NULL ELSE ?1 END) AS "u1") AS "w4";

-- case rows.unwind_null_literal (fixture toy)
-- query
SELECT CASE "w4"."j3" WHEN 'true' THEN json('true') WHEN 'false' THEN json('false') WHEN 'array' THEN json("w4"."c2") WHEN 'object' THEN json("w4"."c2") ELSE json_quote("w4"."c2") END AS "c5" FROM (SELECT CASE WHEN ("u1"."type" IN ('true', 'false', 'array', 'object')) THEN "u1"."type" END AS "j3", "u1"."value" AS "c2" FROM json_each(NULL) AS "u1") AS "w4";

-- case rows.unwind_null_size (fixture toy)
-- query, binds ?1=$l (json)
SELECT json_array_length(CASE WHEN (?1 = 'null') THEN NULL ELSE ?1 END) AS "c1";

-- case rows.unwind_null_rows (fixture toy)
-- query, binds ?1=$l (json)
SELECT "m7"."c3" AS "c9" FROM (SELECT "n6"."id" AS "c3" FROM "person" AS "n6") AS "m7" JOIN json_each(CASE WHEN (?1 = 'null') THEN NULL ELSE ?1 END) AS "u8";

-- case rows.unwind_null_key (fixture toy)
-- query, binds ?1=$m (json), ?2=$m (json), ?3=$m (json)
SELECT CASE "w4"."j3" WHEN 'true' THEN json('true') WHEN 'false' THEN json('false') WHEN 'array' THEN json("w4"."c2") WHEN 'object' THEN json("w4"."c2") ELSE json_quote("w4"."c2") END AS "c5" FROM (SELECT CASE WHEN ("u1"."type" IN ('true', 'false', 'array', 'object')) THEN "u1"."type" END AS "j3", "u1"."value" AS "c2" FROM json_each(CASE WHEN ((json_type(?1, '$."l"') IS NULL) OR (json_type(?1, '$."l"') = 'null')) THEN NULL WHEN (json_type(?1, '$."l"') = 'array') THEN json_extract(?2, '$."l"') ELSE json_array((?3 -> '$."l"')) END) AS "u1") AS "w4";

-- case rows.in_null_literal (fixture toy)
-- query
SELECT "m7"."c3" AS "c8" FROM (SELECT "n6"."id" AS "c3" FROM "person" AS "n6") AS "m7" WHERE (NOT ("m7"."c3" IN (SELECT value FROM json_each(coalesce(NULL, '[null]')) WHERE type IN ('integer', 'real', 'null'))));

-- case rows.in_null_map_key (fixture toy)
-- query, binds ?1=$m (json)
SELECT "m7"."c3" AS "c8" FROM (SELECT "n6"."id" AS "c3" FROM "person" AS "n6") AS "m7" WHERE (NOT ("m7"."c3" IN (SELECT value FROM json_each(coalesce(json_extract(?1, '$."ids"'), '[null]')) WHERE type IN ('integer', 'real', 'null'))));

-- case rows.in_null_split (fixture toy)
-- query
SELECT "m7"."c3" AS "c8" FROM (SELECT "n6"."id" AS "c3" FROM "person" AS "n6") AS "m7" WHERE (NOT ('x' IN (SELECT value FROM json_each(coalesce(CASE WHEN NULL IS NULL OR ',' IS NULL THEN NULL ELSE (SELECT json_group_array(part) FROM (WITH RECURSIVE parts(i, part, rest) AS (SELECT 0, NULL, NULL || ',' UNION ALL SELECT i + 1, substr(rest, 1, instr(rest, ',') - 1), substr(rest, instr(rest, ',') + length(',')) FROM parts WHERE rest <> '') SELECT part FROM parts WHERE i > 0 ORDER BY i)) END, '[null]')))));

-- case rows.in_null_labels (fixture toy)
-- query
SELECT "m18"."c14" AS "c19" FROM (SELECT "m6"."c1" AS "c7", "m6"."c2" AS "c8" FROM (SELECT 1) AS "unit" LEFT JOIN (SELECT "n5"."id" AS "c1", '["City"]' AS "c2", "n5"."id" AS "c3" FROM "city" AS "n5") AS "m6" ON ("m6"."c3" = 99)) AS "w11" JOIN (SELECT "n17"."id" AS "c14" FROM "person" AS "n17") AS "m18" WHERE (NOT ('City' IN (SELECT value FROM json_each(coalesce(CASE WHEN ("w11"."c7" IS NULL) THEN NULL ELSE json("w11"."c8") END, '[null]')))));

-- case rows.in_null_param (fixture toy)
-- query, binds ?1=$l (json)
SELECT "m7"."c3" AS "c8" FROM (SELECT "n6"."id" AS "c3" FROM "person" AS "n6") AS "m7" WHERE (NOT ("m7"."c3" IN (SELECT value FROM json_each(?1) WHERE type IN ('integer', 'real', 'null'))));

-- case rows.in_null_empty (fixture toy)
-- query
SELECT "m7"."c3" AS "c8" FROM (SELECT "n6"."id" AS "c3" FROM "person" AS "n6") AS "m7" WHERE (NOT ("m7"."c3" IN ()));

-- case rows.in_null_empty_param (fixture toy)
-- query, binds ?1=$l (json)
SELECT "m7"."c3" AS "c8" FROM (SELECT "n6"."id" AS "c3" FROM "person" AS "n6") AS "m7" WHERE (NOT ("m7"."c3" IN (SELECT value FROM json_each(?1) WHERE type IN ('integer', 'real', 'null'))));

-- case rows.in_null_value (fixture toy)
-- query, binds ?1=$m (json), ?2=$m (json)
SELECT "m7"."c3" AS "c8", ("m7"."c3" IN (SELECT value FROM json_each(coalesce(json_extract(?1, '$."ids"'), '[null]')) WHERE type IN ('integer', 'real', 'null'))) AS "c9", (NOT ("m7"."c3" IN (SELECT value FROM json_each(coalesce(json_extract(?2, '$."ids"'), '[null]')) WHERE type IN ('integer', 'real', 'null')))) AS "c10" FROM (SELECT "n6"."id" AS "c3" FROM "person" AS "n6") AS "m7";

-- case reads.roundtrip_param (fixture toy)
-- query, binds ?1=$m (json), ?2=$m (json), ?3=$m (json), ?4=$m (json), ?5=$m (json), ?6=$m (json)
SELECT CASE "w7"."j2" WHEN 'true' THEN json('true') WHEN 'false' THEN json('false') WHEN 'array' THEN json("w7"."c1") WHEN 'object' THEN json("w7"."c1") ELSE json_quote("w7"."c1") END AS "c8", CASE "w7"."j4" WHEN 'true' THEN json('true') WHEN 'false' THEN json('false') WHEN 'array' THEN json("w7"."c3") WHEN 'object' THEN json("w7"."c3") ELSE json_quote("w7"."c3") END AS "c9", CASE "w7"."j6" WHEN 'true' THEN json('true') WHEN 'false' THEN json('false') WHEN 'array' THEN json("w7"."c5") WHEN 'object' THEN json("w7"."c5") ELSE json_quote("w7"."c5") END AS "c10" FROM (SELECT CASE WHEN (json_type(?1, '$."b"') IN ('true', 'false', 'array', 'object')) THEN json_type(?1, '$."b"') END AS "j2", json_extract(?2, '$."b"') AS "c1", CASE WHEN (json_type(?3, '$."l"') IN ('true', 'false', 'array', 'object')) THEN json_type(?3, '$."l"') END AS "j4", json_extract(?4, '$."l"') AS "c3", CASE WHEN (json_type(?5, '$."m"') IN ('true', 'false', 'array', 'object')) THEN json_type(?5, '$."m"') END AS "j6", json_extract(?6, '$."m"') AS "c5") AS "w7";

-- case reads.roundtrip_unwind (fixture toy)
-- query, binds ?1=$m (json)
SELECT CASE "w8"."j3" WHEN 'true' THEN json('true') WHEN 'false' THEN json('false') WHEN 'array' THEN json("w8"."c2") WHEN 'object' THEN json("w8"."c2") ELSE json_quote("w8"."c2") END AS "c9", CASE "w8"."j5" WHEN 'true' THEN json('true') WHEN 'false' THEN json('false') WHEN 'array' THEN json("w8"."c4") WHEN 'object' THEN json("w8"."c4") ELSE json_quote("w8"."c4") END AS "c10", CASE "w8"."j7" WHEN 'true' THEN json('true') WHEN 'false' THEN json('false') WHEN 'array' THEN json("w8"."c6") WHEN 'object' THEN json("w8"."c6") ELSE json_quote("w8"."c6") END AS "c11" FROM (SELECT CASE WHEN (json_type("u1"."value", '$."b"') IN ('true', 'false', 'array', 'object')) THEN json_type("u1"."value", '$."b"') END AS "j3", json_extract("u1"."value", '$."b"') AS "c2", CASE WHEN (json_type("u1"."value", '$."l"') IN ('true', 'false', 'array', 'object')) THEN json_type("u1"."value", '$."l"') END AS "j5", json_extract("u1"."value", '$."l"') AS "c4", CASE WHEN (json_type("u1"."value", '$."m"') IN ('true', 'false', 'array', 'object')) THEN json_type("u1"."value", '$."m"') END AS "j7", json_extract("u1"."value", '$."m"') AS "c6" FROM json_each(json_array(json(?1))) AS "u1") AS "w8";

-- case reads.roundtrip_with (fixture toy)
-- query, binds ?1=$m
SELECT CASE "w9"."j4" WHEN 'true' THEN json('true') WHEN 'false' THEN json('false') WHEN 'array' THEN json("w9"."c3") WHEN 'object' THEN json("w9"."c3") ELSE json_quote("w9"."c3") END AS "c10", CASE "w9"."j6" WHEN 'true' THEN json('true') WHEN 'false' THEN json('false') WHEN 'array' THEN json("w9"."c5") WHEN 'object' THEN json("w9"."c5") ELSE json_quote("w9"."c5") END AS "c11", CASE "w9"."j8" WHEN 'true' THEN json('true') WHEN 'false' THEN json('false') WHEN 'array' THEN json("w9"."c7") WHEN 'object' THEN json("w9"."c7") ELSE json_quote("w9"."c7") END AS "c12" FROM (SELECT CASE WHEN (json_type("w2"."c1", '$."b"') IN ('true', 'false', 'array', 'object')) THEN json_type("w2"."c1", '$."b"') END AS "j4", json_extract("w2"."c1", '$."b"') AS "c3", CASE WHEN (json_type("w2"."c1", '$."l"') IN ('true', 'false', 'array', 'object')) THEN json_type("w2"."c1", '$."l"') END AS "j6", json_extract("w2"."c1", '$."l"') AS "c5", CASE WHEN (json_type("w2"."c1", '$."m"') IN ('true', 'false', 'array', 'object')) THEN json_type("w2"."c1", '$."m"') END AS "j8", json_extract("w2"."c1", '$."m"') AS "c7" FROM (SELECT ?1 AS "c1") AS "w2") AS "w9";

-- case reads.roundtrip_literal (fixture toy)
-- query
SELECT CASE "w9"."j4" WHEN 'true' THEN json('true') WHEN 'false' THEN json('false') WHEN 'array' THEN json("w9"."c3") WHEN 'object' THEN json("w9"."c3") ELSE json_quote("w9"."c3") END AS "c10", CASE "w9"."j6" WHEN 'true' THEN json('true') WHEN 'false' THEN json('false') WHEN 'array' THEN json("w9"."c5") WHEN 'object' THEN json("w9"."c5") ELSE json_quote("w9"."c5") END AS "c11", CASE "w9"."j8" WHEN 'true' THEN json('true') WHEN 'false' THEN json('false') WHEN 'array' THEN json("w9"."c7") WHEN 'object' THEN json("w9"."c7") ELSE json_quote("w9"."c7") END AS "c12" FROM (SELECT CASE WHEN (json_type("w2"."c1", '$."b"') IN ('true', 'false', 'array', 'object')) THEN json_type("w2"."c1", '$."b"') END AS "j4", json_extract("w2"."c1", '$."b"') AS "c3", CASE WHEN (json_type("w2"."c1", '$."l"') IN ('true', 'false', 'array', 'object')) THEN json_type("w2"."c1", '$."l"') END AS "j6", json_extract("w2"."c1", '$."l"') AS "c5", CASE WHEN (json_type("w2"."c1", '$."m"') IN ('true', 'false', 'array', 'object')) THEN json_type("w2"."c1", '$."m"') END AS "j8", json_extract("w2"."c1", '$."m"') AS "c7" FROM (SELECT json_object('b', json(CASE NOT 1 WHEN 0 THEN 'true' WHEN 1 THEN 'false' END), 'l', json(json_array(1)), 'm', json(json_object('x', 1))) AS "c1") AS "w2") AS "w9";

-- case reads.roundtrip_head_collect (fixture toy)
-- query
SELECT CASE "w8"."j5" WHEN 'true' THEN json('true') WHEN 'false' THEN json('false') WHEN 'array' THEN json("w8"."c4") WHEN 'object' THEN json("w8"."c4") ELSE json_quote("w8"."c4") END AS "c9", CASE "w8"."j7" WHEN 'true' THEN json('true') WHEN 'false' THEN json('false') WHEN 'array' THEN json("w8"."c6") WHEN 'object' THEN json("w8"."c6") ELSE json_quote("w8"."c6") END AS "c10" FROM (SELECT CASE WHEN (json_type(json_extract("w3"."c2", '$[0]'), '$."b"') IN ('true', 'false', 'array', 'object')) THEN json_type(json_extract("w3"."c2", '$[0]'), '$."b"') END AS "j5", json_extract(json_extract("w3"."c2", '$[0]'), '$."b"') AS "c4", CASE WHEN (json_type(json_extract("w3"."c2", '$[#-1]'), '$."b"') IN ('true', 'false', 'array', 'object')) THEN json_type(json_extract("w3"."c2", '$[#-1]'), '$."b"') END AS "j7", json_extract(json_extract("w3"."c2", '$[#-1]'), '$."b"') AS "c6" FROM (SELECT json_group_array(json("u1"."value")) FILTER (WHERE ("u1"."value" IS NOT NULL)) AS "c2" FROM json_each(json_array(json(json_object('b', json(CASE NOT 1 WHEN 0 THEN 'true' WHEN 1 THEN 'false' END))), json(json_object('b', json(CASE NOT 0 WHEN 0 THEN 'true' WHEN 1 THEN 'false' END))))) AS "u1") AS "w3") AS "w8";

-- case reads.roundtrip_properties (fixture toy)
-- query
SELECT CASE "w14"."j11" WHEN 'true' THEN json('true') WHEN 'false' THEN json('false') WHEN 'array' THEN json("w14"."c10") WHEN 'object' THEN json("w14"."c10") ELSE json_quote("w14"."c10") END AS "c15", CASE "w14"."j13" WHEN 'true' THEN json('true') WHEN 'false' THEN json('false') WHEN 'array' THEN json("w14"."c12") WHEN 'object' THEN json("w14"."c12") ELSE json_quote("w14"."c12") END AS "c16" FROM (SELECT CASE WHEN (json_type("w9"."c8", '$."name"') IN ('true', 'false', 'array', 'object')) THEN json_type("w9"."c8", '$."name"') END AS "j11", json_extract("w9"."c8", '$."name"') AS "c10", CASE WHEN (json_type("w9"."c8", '$."age"') IN ('true', 'false', 'array', 'object')) THEN json_type("w9"."c8", '$."age"') END AS "j13", json_extract("w9"."c8", '$."age"') AS "c12" FROM (SELECT CASE WHEN ("m7"."c1" IS NULL) THEN NULL ELSE json_patch('{}', json_object('id', "m7"."c3", 'name', "m7"."c4", 'age', "m7"."c5")) END AS "c8" FROM (SELECT "n6"."id" AS "c1", "n6"."id" AS "c3", "n6"."name" AS "c4", "n6"."age" AS "c5" FROM "person" AS "n6") AS "m7" WHERE ("m7"."c3" = 1)) AS "w9") AS "w14";

-- case reads.roundtrip_list_index (fixture toy)
-- query
SELECT CASE "w4"."j2" WHEN 'true' THEN json('true') WHEN 'false' THEN json('false') WHEN 'array' THEN json("w4"."c1") WHEN 'object' THEN json("w4"."c1") ELSE json_quote("w4"."c1") END AS "c5", "w4"."c3" AS "c6" FROM (SELECT CASE WHEN (json_type(json_array(1, json(CASE NOT 1 WHEN 0 THEN 'true' WHEN 1 THEN 'false' END)), '$[1]') IN ('true', 'false', 'array', 'object')) THEN json_type(json_array(1, json(CASE NOT 1 WHEN 0 THEN 'true' WHEN 1 THEN 'false' END)), '$[1]') END AS "j2", json_extract(json_array(1, json(CASE NOT 1 WHEN 0 THEN 'true' WHEN 1 THEN 'false' END)), '$[1]') AS "c1", json_extract(json_array(json(CASE NOT 1 WHEN 0 THEN 'true' WHEN 1 THEN 'false' END), json(CASE NOT 0 WHEN 0 THEN 'true' WHEN 1 THEN 'false' END)), '$[0]') AS "c3") AS "w4";

-- case reads.roundtrip_coalesce (fixture toy)
-- query
SELECT "w11"."c8" AS "c12", CASE "w11"."j10" WHEN 'true' THEN json('true') WHEN 'false' THEN json('false') WHEN 'array' THEN json("w11"."c9") WHEN 'object' THEN json("w11"."c9") ELSE json_quote("w11"."c9") END AS "c13" FROM (SELECT "m7"."c3" AS "c8", CASE WHEN (CASE WHEN (CASE WHEN ("m7"."c5" < '') THEN ("m7"."c5" > 29) END IS NOT NULL) THEN CASE WHEN (CASE WHEN ("m7"."c5" < '') THEN ("m7"."c5" > 29) END IS NULL) THEN 'null' WHEN CASE WHEN ("m7"."c5" < '') THEN ("m7"."c5" > 29) END THEN 'true' ELSE 'false' END WHEN ('none' IS NOT NULL) THEN 'text' ELSE 'null' END IN ('true', 'false', 'array', 'object')) THEN CASE WHEN (CASE WHEN ("m7"."c5" < '') THEN ("m7"."c5" > 29) END IS NOT NULL) THEN CASE WHEN (CASE WHEN ("m7"."c5" < '') THEN ("m7"."c5" > 29) END IS NULL) THEN 'null' WHEN CASE WHEN ("m7"."c5" < '') THEN ("m7"."c5" > 29) END THEN 'true' ELSE 'false' END WHEN ('none' IS NOT NULL) THEN 'text' ELSE 'null' END END AS "j10", coalesce(CASE WHEN ("m7"."c5" < '') THEN ("m7"."c5" > 29) END, 'none') AS "c9" FROM (SELECT "n6"."id" AS "c3", "n6"."age" AS "c5" FROM "person" AS "n6") AS "m7") AS "w11";

-- case reads.distinct_types (fixture toy)
-- query
SELECT CASE "w4"."j3" WHEN 'true' THEN json('true') WHEN 'false' THEN json('false') WHEN 'array' THEN json("w4"."c2") WHEN 'object' THEN json("w4"."c2") ELSE json_quote("w4"."c2") END AS "c5" FROM (SELECT DISTINCT CASE WHEN (json_type("u1"."value", '$."b"') IN ('true', 'false', 'array', 'object')) THEN json_type("u1"."value", '$."b"') END AS "j3", json_extract("u1"."value", '$."b"') AS "c2" FROM json_each(json_array(json(json_object('b', json(CASE NOT 1 WHEN 0 THEN 'true' WHEN 1 THEN 'false' END))), json(json_object('b', 1)))) AS "u1") AS "w4";

-- case reads.distinct_types_param (fixture toy)
-- query, binds ?1=$l (json)
SELECT CASE "w4"."j3" WHEN 'true' THEN json('true') WHEN 'false' THEN json('false') WHEN 'array' THEN json("w4"."c2") WHEN 'object' THEN json("w4"."c2") ELSE json_quote("w4"."c2") END AS "c5" FROM (SELECT DISTINCT CASE WHEN (json_type("u1"."value", '$."b"') IN ('true', 'false', 'array', 'object')) THEN json_type("u1"."value", '$."b"') END AS "j3", json_extract("u1"."value", '$."b"') AS "c2" FROM json_each(CASE WHEN (?1 = 'null') THEN NULL ELSE ?1 END) AS "u1") AS "w4";

-- case reads.equals_boolean_one (fixture toy)
-- query, binds ?1=$l (json)
SELECT ((json_extract("u1"."value", '$."b"') = 1) AND ((json_type("u1"."value", '$."b"') IN ('integer', 'real')) OR ((json_extract("u1"."value", '$."b"') IS NULL) OR (1 IS NULL)))) AS "c2", CASE WHEN ((json_extract("u1"."value", '$."b"') IS NULL) OR (1 IS NULL)) THEN NULL ELSE (json_type("u1"."value", '$."b"') = CASE WHEN (1 IS NULL) THEN NULL WHEN 1 THEN 'true' ELSE 'false' END) END AS "c3" FROM json_each(CASE WHEN (?1 = 'null') THEN NULL ELSE ?1 END) AS "u1";

-- case reads.lists_equal_numbers (fixture toy)
-- query
SELECT "m7"."c3" AS "c8", humemdb_json_equal(json_array("m7"."c5"), json_array(30.0)) AS "c9", humemdb_json_equal(json_array("m7"."c5"), json_array("m7"."c5")) AS "c10", (NOT humemdb_json_equal(json_array("m7"."c4"), json_array('bob'))) AS "c11" FROM (SELECT "n6"."id" AS "c3", "n6"."name" AS "c4", "n6"."age" AS "c5" FROM "person" AS "n6") AS "m7";

-- case reads.lists_equal_params (fixture toy)
-- query, binds ?1=$x, ?2=$y, ?3=$x, ?4=$y
SELECT humemdb_json_equal(?1, ?2) AS "c1", (NOT humemdb_json_equal(?3, ?4)) AS "c2";

-- case reads.lists_equal_nulls (fixture toy)
-- query
SELECT NULL AS "c1", 0 AS "c2", NULL AS "c3", 1 AS "c4", 0 AS "c5";

-- case reads.maps_equal (fixture toy)
-- query
SELECT 1 AS "c1", NULL AS "c2", 0 AS "c3", 1 AS "c4";

-- case reads.node_coalesce (fixture toy)
-- refused: read.with

-- case reads.node_case (fixture toy)
-- refused: read.with

-- case reads.node_max (fixture toy)
-- refused: read.aggregation

-- case reads.date_year (fixture toy)
-- query, binds ?1=$humemdb.literal.date:2024-01-01
SELECT humemdb_date_part(?1, 'year') AS "c1";

-- case reads.date_year_with (fixture toy)
-- query, binds ?1=$humemdb.literal.date:2024-01-01
SELECT humemdb_date_part("w2"."c1", 'year') AS "c3", humemdb_date_part("w2"."c1", 'month') AS "c4" FROM (SELECT ?1 AS "c1") AS "w2";

-- case reads.add_text_boolean (fixture toy)
-- query
SELECT ('a' || CASE NOT 1 WHEN 0 THEN 'true' WHEN 1 THEN 'false' END) AS "c1", (CASE NOT 1 WHEN 0 THEN 'true' WHEN 1 THEN 'false' END || 'a') AS "c2";

-- case reads.add_boolean_number (fixture toy)
-- error: SyntaxError

-- case reads.string_op_types (fixture toy)
-- query, binds ?1=$l (json)
SELECT (substr(CASE WHEN (CASE "u1"."type" WHEN 'true' THEN 'b' WHEN 'false' THEN 'b' WHEN 'integer' THEN 'n' WHEN 'real' THEN 'n' ELSE "u1"."type" END = 'text') THEN "u1"."value" ELSE NULL END, 1, length('1')) = '1') AS "c2", (length(CASE WHEN (CASE "u1"."type" WHEN 'true' THEN 'b' WHEN 'false' THEN 'b' WHEN 'integer' THEN 'n' WHEN 'real' THEN 'n' ELSE "u1"."type" END = 'text') THEN "u1"."value" ELSE NULL END) >= length('a') AND substr(CASE WHEN (CASE "u1"."type" WHEN 'true' THEN 'b' WHEN 'false' THEN 'b' WHEN 'integer' THEN 'n' WHEN 'real' THEN 'n' ELSE "u1"."type" END = 'text') THEN "u1"."value" ELSE NULL END, length(CASE WHEN (CASE "u1"."type" WHEN 'true' THEN 'b' WHEN 'false' THEN 'b' WHEN 'integer' THEN 'n' WHEN 'real' THEN 'n' ELSE "u1"."type" END = 'text') THEN "u1"."value" ELSE NULL END) - length('a') + 1) = 'a') AS "c3", (instr(CASE WHEN (CASE "u1"."type" WHEN 'true' THEN 'b' WHEN 'false' THEN 'b' WHEN 'integer' THEN 'n' WHEN 'real' THEN 'n' ELSE "u1"."type" END = 'text') THEN "u1"."value" ELSE NULL END, '1') > 0) AS "c4" FROM json_each(CASE WHEN (?1 = 'null') THEN NULL ELSE ?1 END) AS "u1";

-- case reads.order_types (fixture toy)
-- refused: read.unwind

-- case reads.sum_text (fixture toy)
-- query, binds ?1=$l (json)
SELECT coalesce(sum(CASE WHEN ((("u1"."type" IS NULL) OR ("u1"."value" IS NULL)) OR (CASE "u1"."type" WHEN 'true' THEN 'b' WHEN 'false' THEN 'b' WHEN 'integer' THEN 'n' WHEN 'real' THEN 'n' ELSE "u1"."type" END IN ('n', 'null'))) THEN "u1"."value" ELSE humemdb_type_fail('sum() and avg() take numbers') END), humemdb_sum_nan(count(CASE WHEN ((("u1"."type" IS NULL) OR ("u1"."value" IS NULL)) OR (CASE "u1"."type" WHEN 'true' THEN 'b' WHEN 'false' THEN 'b' WHEN 'integer' THEN 'n' WHEN 'real' THEN 'n' ELSE "u1"."type" END IN ('n', 'null'))) THEN "u1"."value" ELSE humemdb_type_fail('sum() and avg() take numbers') END)), 0) AS "c2" FROM json_each(CASE WHEN (?1 = 'null') THEN NULL ELSE ?1 END) AS "u1";

-- case reads.avg_text (fixture toy)
-- query, binds ?1=$l (json)
SELECT humemdb_avg(avg(CASE WHEN ((("u1"."type" IS NULL) OR ("u1"."value" IS NULL)) OR (CASE "u1"."type" WHEN 'true' THEN 'b' WHEN 'false' THEN 'b' WHEN 'integer' THEN 'n' WHEN 'real' THEN 'n' ELSE "u1"."type" END IN ('n', 'null'))) THEN "u1"."value" ELSE humemdb_type_fail('sum() and avg() take numbers') END), count(CASE WHEN ((("u1"."type" IS NULL) OR ("u1"."value" IS NULL)) OR (CASE "u1"."type" WHEN 'true' THEN 'b' WHEN 'false' THEN 'b' WHEN 'integer' THEN 'n' WHEN 'real' THEN 'n' ELSE "u1"."type" END IN ('n', 'null'))) THEN "u1"."value" ELSE humemdb_type_fail('sum() and avg() take numbers') END)) AS "c2" FROM json_each(CASE WHEN (?1 = 'null') THEN NULL ELSE ?1 END) AS "u1";

-- case reads.sum_numbers (fixture toy)
-- query, binds ?1=$l (json)
SELECT coalesce(sum(CASE WHEN ((("u1"."type" IS NULL) OR ("u1"."value" IS NULL)) OR (CASE "u1"."type" WHEN 'true' THEN 'b' WHEN 'false' THEN 'b' WHEN 'integer' THEN 'n' WHEN 'real' THEN 'n' ELSE "u1"."type" END IN ('n', 'null'))) THEN "u1"."value" ELSE humemdb_type_fail('sum() and avg() take numbers') END), humemdb_sum_nan(count(CASE WHEN ((("u1"."type" IS NULL) OR ("u1"."value" IS NULL)) OR (CASE "u1"."type" WHEN 'true' THEN 'b' WHEN 'false' THEN 'b' WHEN 'integer' THEN 'n' WHEN 'real' THEN 'n' ELSE "u1"."type" END IN ('n', 'null'))) THEN "u1"."value" ELSE humemdb_type_fail('sum() and avg() take numbers') END)), 0) AS "c2", humemdb_avg(avg(CASE WHEN ((("u1"."type" IS NULL) OR ("u1"."value" IS NULL)) OR (CASE "u1"."type" WHEN 'true' THEN 'b' WHEN 'false' THEN 'b' WHEN 'integer' THEN 'n' WHEN 'real' THEN 'n' ELSE "u1"."type" END IN ('n', 'null'))) THEN "u1"."value" ELSE humemdb_type_fail('sum() and avg() take numbers') END), count(CASE WHEN ((("u1"."type" IS NULL) OR ("u1"."value" IS NULL)) OR (CASE "u1"."type" WHEN 'true' THEN 'b' WHEN 'false' THEN 'b' WHEN 'integer' THEN 'n' WHEN 'real' THEN 'n' ELSE "u1"."type" END IN ('n', 'null'))) THEN "u1"."value" ELSE humemdb_type_fail('sum() and avg() take numbers') END)) AS "c3" FROM json_each(CASE WHEN (?1 = 'null') THEN NULL ELSE ?1 END) AS "u1";

-- case reads.case_sum (fixture toy)
-- query
SELECT coalesce(sum(CASE WHEN (((CASE WHEN ("m7"."c3" = 1) THEN 'integer' ELSE 'text' END IS NULL) OR (CASE WHEN ("m7"."c3" = 1) THEN 1 ELSE 'z' END IS NULL)) OR (CASE CASE WHEN ("m7"."c3" = 1) THEN 'integer' ELSE 'text' END WHEN 'true' THEN 'b' WHEN 'false' THEN 'b' WHEN 'integer' THEN 'n' WHEN 'real' THEN 'n' ELSE CASE WHEN ("m7"."c3" = 1) THEN 'integer' ELSE 'text' END END IN ('n', 'null'))) THEN CASE WHEN ("m7"."c3" = 1) THEN 1 ELSE 'z' END ELSE humemdb_type_fail('sum() and avg() take numbers') END), humemdb_sum_nan(count(CASE WHEN (((CASE WHEN ("m7"."c3" = 1) THEN 'integer' ELSE 'text' END IS NULL) OR (CASE WHEN ("m7"."c3" = 1) THEN 1 ELSE 'z' END IS NULL)) OR (CASE CASE WHEN ("m7"."c3" = 1) THEN 'integer' ELSE 'text' END WHEN 'true' THEN 'b' WHEN 'false' THEN 'b' WHEN 'integer' THEN 'n' WHEN 'real' THEN 'n' ELSE CASE WHEN ("m7"."c3" = 1) THEN 'integer' ELSE 'text' END END IN ('n', 'null'))) THEN CASE WHEN ("m7"."c3" = 1) THEN 1 ELSE 'z' END ELSE humemdb_type_fail('sum() and avg() take numbers') END)), 0) AS "c8" FROM (SELECT "n6"."id" AS "c3" FROM "person" AS "n6") AS "m7";

-- case reads.toint_map_text (fixture toy)
-- query, binds ?1=$l (json)
SELECT CASE WHEN ((json_type("u1"."value", '$."x"') IS NULL) OR (CASE json_type("u1"."value", '$."x"') WHEN 'true' THEN 'b' WHEN 'false' THEN 'b' WHEN 'integer' THEN 'n' WHEN 'real' THEN 'n' ELSE json_type("u1"."value", '$."x"') END IN ('n', 'b', 'null'))) THEN CAST(json_extract("u1"."value", '$."x"') AS INTEGER) WHEN (CASE json_type("u1"."value", '$."x"') WHEN 'true' THEN 'b' WHEN 'false' THEN 'b' WHEN 'integer' THEN 'n' WHEN 'real' THEN 'n' ELSE json_type("u1"."value", '$."x"') END = 'text') THEN humemdb_to_integer(json_extract("u1"."value", '$."x"')) ELSE humemdb_type_fail('toInteger() and toFloat() take a number, a boolean, or a string') END AS "c2", CASE WHEN ((json_type("u1"."value", '$."x"') IS NULL) OR (CASE json_type("u1"."value", '$."x"') WHEN 'true' THEN 'b' WHEN 'false' THEN 'b' WHEN 'integer' THEN 'n' WHEN 'real' THEN 'n' ELSE json_type("u1"."value", '$."x"') END IN ('n', 'null'))) THEN CAST(json_extract("u1"."value", '$."x"') AS REAL) WHEN (CASE json_type("u1"."value", '$."x"') WHEN 'true' THEN 'b' WHEN 'false' THEN 'b' WHEN 'integer' THEN 'n' WHEN 'real' THEN 'n' ELSE json_type("u1"."value", '$."x"') END = 'text') THEN humemdb_to_float(json_extract("u1"."value", '$."x"')) ELSE humemdb_type_fail('toInteger() and toFloat() take a number, a boolean, or a string') END AS "c3" FROM json_each(CASE WHEN (?1 = 'null') THEN NULL ELSE ?1 END) AS "u1";

-- case reads.toint_text_map (fixture toy)
-- query, binds ?1=$l (json)
SELECT CASE WHEN ((json_type("u1"."value", '$."x"') IS NULL) OR (CASE json_type("u1"."value", '$."x"') WHEN 'true' THEN 'b' WHEN 'false' THEN 'b' WHEN 'integer' THEN 'n' WHEN 'real' THEN 'n' ELSE json_type("u1"."value", '$."x"') END IN ('n', 'b', 'null'))) THEN CAST(json_extract("u1"."value", '$."x"') AS INTEGER) WHEN (CASE json_type("u1"."value", '$."x"') WHEN 'true' THEN 'b' WHEN 'false' THEN 'b' WHEN 'integer' THEN 'n' WHEN 'real' THEN 'n' ELSE json_type("u1"."value", '$."x"') END = 'text') THEN humemdb_to_integer(json_extract("u1"."value", '$."x"')) ELSE humemdb_type_fail('toInteger() and toFloat() take a number, a boolean, or a string') END AS "c2" FROM json_each(CASE WHEN (?1 = 'null') THEN NULL ELSE ?1 END) AS "u1";

-- case reads.toint_list (fixture toy)
-- error: TypeError

-- case reads.tostring_list (fixture toy)
-- error: SyntaxError

-- case reads.size_integer (fixture toy)
-- error: SyntaxError

-- case reads.abs_list (fixture toy)
-- error: SyntaxError

-- case reads.head_text (fixture toy)
-- error: SyntaxError

-- case reads.round_half (fixture toy)
-- query
SELECT CAST(CASE WHEN abs((- 0.5) + 0.0) >= 4503599627370496 OR (- 0.5) = CAST((- 0.5) AS INTEGER) THEN (- 0.5) ELSE CAST((- 0.5) AS INTEGER) - ((- 0.5) < 0) + ((- 0.5) - (CAST((- 0.5) AS INTEGER) - ((- 0.5) < 0)) >= 0.5) END AS REAL) AS "c1", CAST(CASE WHEN abs(0.5 + 0.0) >= 4503599627370496 OR 0.5 = CAST(0.5 AS INTEGER) THEN 0.5 ELSE CAST(0.5 AS INTEGER) - (0.5 < 0) + (0.5 - (CAST(0.5 AS INTEGER) - (0.5 < 0)) >= 0.5) END AS REAL) AS "c2", CAST(CASE WHEN abs((- 1.5) + 0.0) >= 4503599627370496 OR (- 1.5) = CAST((- 1.5) AS INTEGER) THEN (- 1.5) ELSE CAST((- 1.5) AS INTEGER) - ((- 1.5) < 0) + ((- 1.5) - (CAST((- 1.5) AS INTEGER) - ((- 1.5) < 0)) >= 0.5) END AS REAL) AS "c3";

-- case reads.unwind_scalar (fixture toy)
-- query
SELECT CASE "w4"."j3" WHEN 'true' THEN json('true') WHEN 'false' THEN json('false') WHEN 'array' THEN json("w4"."c2") WHEN 'object' THEN json("w4"."c2") ELSE json_quote("w4"."c2") END AS "c5" FROM (SELECT CASE WHEN ("u1"."type" IN ('true', 'false', 'array', 'object')) THEN "u1"."type" END AS "j3", "u1"."value" AS "c2" FROM json_each(CASE WHEN ('abc' IS NULL) THEN NULL ELSE json_array('abc') END) AS "u1") AS "w4";

-- case reads.unwind_scalar_map (fixture toy)
-- query, binds ?1=$l (json)
SELECT CASE "w5"."j4" WHEN 'true' THEN json('true') WHEN 'false' THEN json('false') WHEN 'array' THEN json("w5"."c3") WHEN 'object' THEN json("w5"."c3") ELSE json_quote("w5"."c3") END AS "c6" FROM (SELECT CASE WHEN ("u2"."type" IN ('true', 'false', 'array', 'object')) THEN "u2"."type" END AS "j4", "u2"."value" AS "c3" FROM json_each(CASE WHEN (?1 = 'null') THEN NULL ELSE ?1 END) AS "u1" JOIN json_each(CASE WHEN ((json_type("u1"."value", '$."x"') IS NULL) OR (json_type("u1"."value", '$."x"') = 'null')) THEN NULL WHEN (json_type("u1"."value", '$."x"') = 'array') THEN json_extract("u1"."value", '$."x"') ELSE json_array(("u1"."value" -> '$."x"')) END) AS "u2") AS "w5";

-- case reads.size_map_text (fixture toy)
-- query, binds ?1=$l (json)
SELECT CASE WHEN (json_type("u1"."value", '$."x"') = 'text') THEN length(json_extract("u1"."value", '$."x"')) WHEN (json_type("u1"."value", '$."x"') IN ('array', 'object')) THEN json_array_length(json_extract("u1"."value", '$."x"')) WHEN ((json_type("u1"."value", '$."x"') IS NULL) OR (json_type("u1"."value", '$."x"') = 'null')) THEN NULL ELSE humemdb_type_fail('size() takes a string or a list') END AS "c2" FROM json_each(CASE WHEN (?1 = 'null') THEN NULL ELSE ?1 END) AS "u1";

-- case reads.size_nul (fixture toy)
-- query, binds ?1=$x
SELECT humemdb_text_length(?1) AS "c1";

-- case reads.nul_literal (fixture toy)
-- query
SELECT humemdb_text_length(('a' || char(0) || 'b')) AS "c1";

-- case reads.add_text_boolean_map (fixture toy)
-- query, binds ?1=$m (json), ?2=$m (json), ?3=$m (json), ?4=$m (json)
SELECT ('a' || humemdb_text(CASE WHEN (CASE json_type(?2, '$."b"') WHEN 'true' THEN 'b' WHEN 'false' THEN 'b' WHEN 'integer' THEN 'n' WHEN 'real' THEN 'n' ELSE json_type(?2, '$."b"') END = 'b') THEN CASE NOT json_extract(?1, '$."b"') WHEN 0 THEN 'true' WHEN 1 THEN 'false' END ELSE json_extract(?1, '$."b"') END)) AS "c1", (humemdb_text(CASE WHEN (CASE json_type(?4, '$."b"') WHEN 'true' THEN 'b' WHEN 'false' THEN 'b' WHEN 'integer' THEN 'n' WHEN 'real' THEN 'n' ELSE json_type(?4, '$."b"') END = 'b') THEN CASE NOT json_extract(?3, '$."b"') WHEN 0 THEN 'true' WHEN 1 THEN 'false' END ELSE json_extract(?3, '$."b"') END) || 'a') AS "c2";

-- case reads.add_text_boolean_unwind (fixture toy)
-- query, binds ?1=$l (json)
SELECT ('a' || humemdb_text(CASE WHEN (CASE json_type("u1"."value", '$."b"') WHEN 'true' THEN 'b' WHEN 'false' THEN 'b' WHEN 'integer' THEN 'n' WHEN 'real' THEN 'n' ELSE json_type("u1"."value", '$."b"') END = 'b') THEN CASE NOT json_extract("u1"."value", '$."b"') WHEN 0 THEN 'true' WHEN 1 THEN 'false' END ELSE json_extract("u1"."value", '$."b"') END)) AS "c2" FROM json_each(CASE WHEN (?1 = 'null') THEN NULL ELSE ?1 END) AS "u1";

-- case reads.arith_sub_mixed (fixture toy)
-- query, binds ?1=$l (json)
SELECT humemdb_sub(CASE WHEN ((("u1"."type" IS NULL) OR ("u1"."value" IS NULL)) OR (CASE "u1"."type" WHEN 'true' THEN 'b' WHEN 'false' THEN 'b' WHEN 'integer' THEN 'n' WHEN 'real' THEN 'n' ELSE "u1"."type" END IN ('n', 'null'))) THEN "u1"."value" ELSE humemdb_type_fail('-, *, /, % and ^ take numbers') END, 1) AS "c2" FROM json_each(CASE WHEN (?1 = 'null') THEN NULL ELSE ?1 END) AS "u1";

-- case reads.arith_mul_mixed (fixture toy)
-- query, binds ?1=$l (json)
SELECT humemdb_mul(CASE WHEN ((("u1"."type" IS NULL) OR ("u1"."value" IS NULL)) OR (CASE "u1"."type" WHEN 'true' THEN 'b' WHEN 'false' THEN 'b' WHEN 'integer' THEN 'n' WHEN 'real' THEN 'n' ELSE "u1"."type" END IN ('n', 'null'))) THEN "u1"."value" ELSE humemdb_type_fail('-, *, /, % and ^ take numbers') END, 2) AS "c2" FROM json_each(CASE WHEN (?1 = 'null') THEN NULL ELSE ?1 END) AS "u1";

-- case reads.arith_div_mixed (fixture toy)
-- query, binds ?1=$l (json)
SELECT (CASE WHEN ((("u1"."type" IS NULL) OR ("u1"."value" IS NULL)) OR (CASE "u1"."type" WHEN 'true' THEN 'b' WHEN 'false' THEN 'b' WHEN 'integer' THEN 'n' WHEN 'real' THEN 'n' ELSE "u1"."type" END IN ('n', 'null'))) THEN "u1"."value" ELSE humemdb_type_fail('-, *, /, % and ^ take numbers') END / 2) AS "c2" FROM json_each(CASE WHEN (?1 = 'null') THEN NULL ELSE ?1 END) AS "u1";

-- case reads.arith_neg_mixed (fixture toy)
-- query, binds ?1=$l (json)
SELECT humemdb_neg(CASE WHEN ((("u1"."type" IS NULL) OR ("u1"."value" IS NULL)) OR (CASE "u1"."type" WHEN 'true' THEN 'b' WHEN 'false' THEN 'b' WHEN 'integer' THEN 'n' WHEN 'real' THEN 'n' ELSE "u1"."type" END IN ('n', 'null'))) THEN "u1"."value" ELSE humemdb_type_fail('-x takes a number') END) AS "c2" FROM json_each(CASE WHEN (?1 = 'null') THEN NULL ELSE ?1 END) AS "u1";

-- case reads.arith_add_bool_mixed (fixture toy)
-- query, binds ?1=$l (json)
SELECT humemdb_add(CASE WHEN (((json_type("u1"."value", '$."x"') IS NULL) OR (json_extract("u1"."value", '$."x"') IS NULL)) OR (CASE json_type("u1"."value", '$."x"') WHEN 'true' THEN 'b' WHEN 'false' THEN 'b' WHEN 'integer' THEN 'n' WHEN 'real' THEN 'n' ELSE json_type("u1"."value", '$."x"') END IN ('array', 'null'))) THEN json_extract("u1"."value", '$."x"') ELSE humemdb_type_fail('+ does not add a boolean to a number: write a text with toString(x) to join it') END, 1) AS "c2" FROM json_each(CASE WHEN (?1 = 'null') THEN NULL ELSE ?1 END) AS "u1";

-- case reads.toint_texts (fixture toy)
-- query, binds ?1=$l (json)
SELECT CASE "w6"."j3" WHEN 'true' THEN json('true') WHEN 'false' THEN json('false') WHEN 'array' THEN json("w6"."c2") WHEN 'object' THEN json("w6"."c2") ELSE json_quote("w6"."c2") END AS "c7", "w6"."c4" AS "c8", "w6"."c5" AS "c9" FROM (SELECT CASE WHEN (json_type("u1"."value", '$."x"') IN ('true', 'false', 'array', 'object')) THEN json_type("u1"."value", '$."x"') END AS "j3", json_extract("u1"."value", '$."x"') AS "c2", CASE WHEN ((json_type("u1"."value", '$."x"') IS NULL) OR (CASE json_type("u1"."value", '$."x"') WHEN 'true' THEN 'b' WHEN 'false' THEN 'b' WHEN 'integer' THEN 'n' WHEN 'real' THEN 'n' ELSE json_type("u1"."value", '$."x"') END IN ('n', 'b', 'null'))) THEN CAST(json_extract("u1"."value", '$."x"') AS INTEGER) WHEN (CASE json_type("u1"."value", '$."x"') WHEN 'true' THEN 'b' WHEN 'false' THEN 'b' WHEN 'integer' THEN 'n' WHEN 'real' THEN 'n' ELSE json_type("u1"."value", '$."x"') END = 'text') THEN humemdb_to_integer(json_extract("u1"."value", '$."x"')) ELSE humemdb_type_fail('toInteger() and toFloat() take a number, a boolean, or a string') END AS "c4", CASE WHEN ((json_type("u1"."value", '$."x"') IS NULL) OR (CASE json_type("u1"."value", '$."x"') WHEN 'true' THEN 'b' WHEN 'false' THEN 'b' WHEN 'integer' THEN 'n' WHEN 'real' THEN 'n' ELSE json_type("u1"."value", '$."x"') END IN ('n', 'null'))) THEN CAST(json_extract("u1"."value", '$."x"') AS REAL) WHEN (CASE json_type("u1"."value", '$."x"') WHEN 'true' THEN 'b' WHEN 'false' THEN 'b' WHEN 'integer' THEN 'n' WHEN 'real' THEN 'n' ELSE json_type("u1"."value", '$."x"') END = 'text') THEN humemdb_to_float(json_extract("u1"."value", '$."x"')) ELSE humemdb_type_fail('toInteger() and toFloat() take a number, a boolean, or a string') END AS "c5" FROM json_each(CASE WHEN (?1 = 'null') THEN NULL ELSE ?1 END) AS "u1") AS "w6";

-- case reads.toint_text_literal (fixture toy)
-- query
SELECT humemdb_to_integer('42.9') AS "c1", humemdb_to_float(' 7 ') AS "c2", humemdb_to_integer('0x1A') AS "c3", humemdb_to_integer('12abc') AS "c4", humemdb_to_float('1d') AS "c5";

-- case reads.toint_text_property (fixture toy)
-- query
SELECT "m7"."c3" AS "c8", humemdb_to_integer("m7"."c4") AS "c9", humemdb_to_float("m7"."c4") AS "c10" FROM (SELECT "n6"."id" AS "c3", "n6"."name" AS "c4" FROM "person" AS "n6") AS "m7";

-- case reads.toint_out_of_range (fixture toy)
-- query, binds ?1=$l (json)
SELECT CASE WHEN ((json_type("u1"."value", '$."x"') IS NULL) OR (CASE json_type("u1"."value", '$."x"') WHEN 'true' THEN 'b' WHEN 'false' THEN 'b' WHEN 'integer' THEN 'n' WHEN 'real' THEN 'n' ELSE json_type("u1"."value", '$."x"') END IN ('n', 'b', 'null'))) THEN CAST(json_extract("u1"."value", '$."x"') AS INTEGER) WHEN (CASE json_type("u1"."value", '$."x"') WHEN 'true' THEN 'b' WHEN 'false' THEN 'b' WHEN 'integer' THEN 'n' WHEN 'real' THEN 'n' ELSE json_type("u1"."value", '$."x"') END = 'text') THEN humemdb_to_integer(json_extract("u1"."value", '$."x"')) ELSE humemdb_type_fail('toInteger() and toFloat() take a number, a boolean, or a string') END AS "c2" FROM json_each(CASE WHEN (?1 = 'null') THEN NULL ELSE ?1 END) AS "u1";

-- case reads.toint_boolean_map (fixture toy)
-- query, binds ?1=$l (json)
SELECT CASE WHEN ((json_type("u1"."value", '$."x"') IS NULL) OR (CASE json_type("u1"."value", '$."x"') WHEN 'true' THEN 'b' WHEN 'false' THEN 'b' WHEN 'integer' THEN 'n' WHEN 'real' THEN 'n' ELSE json_type("u1"."value", '$."x"') END IN ('n', 'b', 'null'))) THEN CAST(json_extract("u1"."value", '$."x"') AS INTEGER) WHEN (CASE json_type("u1"."value", '$."x"') WHEN 'true' THEN 'b' WHEN 'false' THEN 'b' WHEN 'integer' THEN 'n' WHEN 'real' THEN 'n' ELSE json_type("u1"."value", '$."x"') END = 'text') THEN humemdb_to_integer(json_extract("u1"."value", '$."x"')) ELSE humemdb_type_fail('toInteger() and toFloat() take a number, a boolean, or a string') END AS "c2" FROM json_each(CASE WHEN (?1 = 'null') THEN NULL ELSE ?1 END) AS "u1";

-- case reads.tofloat_boolean_map (fixture toy)
-- query, binds ?1=$l (json)
SELECT CASE WHEN ((json_type("u1"."value", '$."x"') IS NULL) OR (CASE json_type("u1"."value", '$."x"') WHEN 'true' THEN 'b' WHEN 'false' THEN 'b' WHEN 'integer' THEN 'n' WHEN 'real' THEN 'n' ELSE json_type("u1"."value", '$."x"') END IN ('n', 'null'))) THEN CAST(json_extract("u1"."value", '$."x"') AS REAL) WHEN (CASE json_type("u1"."value", '$."x"') WHEN 'true' THEN 'b' WHEN 'false' THEN 'b' WHEN 'integer' THEN 'n' WHEN 'real' THEN 'n' ELSE json_type("u1"."value", '$."x"') END = 'text') THEN humemdb_to_float(json_extract("u1"."value", '$."x"')) ELSE humemdb_type_fail('toInteger() and toFloat() take a number, a boolean, or a string') END AS "c2" FROM json_each(CASE WHEN (?1 = 'null') THEN NULL ELSE ?1 END) AS "u1";

-- case reads.int_real_big_equal (fixture toy)
-- query, binds ?1=$x, ?2=$y
SELECT 0 AS "c1", humemdb_json_equal(?1, ?2) AS "c2", 1 AS "c3";

-- case hunt.union_all (fixture toy)
-- query
SELECT "m7"."c4" AS "c8" FROM (SELECT "n6"."name" AS "c4" FROM "person" AS "n6") AS "m7" UNION ALL SELECT "m17"."c14" AS "c18" FROM (SELECT "n16"."name" AS "c14" FROM "person" AS "n16") AS "m17";

-- case hunt.union_three (fixture toy)
-- query
SELECT "m7"."c4" AS "c8" FROM (SELECT "n6"."name" AS "c4" FROM "person" AS "n6") AS "m7" UNION SELECT "m17"."c14" AS "c18" FROM (SELECT "n16"."name" AS "c14" FROM "person" AS "n16") AS "m17" UNION SELECT 'zed' AS "c21";

-- case hunt.union_part_order (fixture toy)
-- query
SELECT * FROM (SELECT "m7"."c4" AS "c8" FROM (SELECT "n6"."name" AS "c4" FROM "person" AS "n6") AS "m7" ORDER BY "c8" DESC NULLS FIRST LIMIT 2) AS "p" UNION ALL SELECT * FROM (SELECT "m17"."c14" AS "c18" FROM (SELECT "n16"."name" AS "c14" FROM "person" AS "n16") AS "m17" ORDER BY "c18" ASC NULLS LAST LIMIT 2 OFFSET 1) AS "p";

-- case hunt.union_columns_by_name (fixture toy)
-- query
SELECT "m7"."c4" AS "c8", "m7"."c5" AS "c9" FROM (SELECT "n6"."id" AS "c3", "n6"."name" AS "c4", "n6"."age" AS "c5" FROM "person" AS "n6") AS "m7" WHERE ("m7"."c3" = 1) UNION ALL SELECT "m19"."c16" AS "c20", "m19"."c17" AS "c21" FROM (SELECT "n18"."id" AS "c15", "n18"."name" AS "c16", "n18"."age" AS "c17" FROM "person" AS "n18") AS "m19" WHERE ("m19"."c15" = 2);

-- case hunt.union_null_and_numbers (fixture toy)
-- query
SELECT "u1"."value" AS "c2" FROM json_each(json_array(1, NULL)) AS "u1" UNION SELECT "u5"."value" AS "c6" FROM json_each(json_array(NULL, 1)) AS "u5";

-- case hunt.union_empty_part (fixture toy)
-- query
SELECT "m7"."c5" AS "c8" FROM (SELECT "n6"."age" AS "c5" FROM "person" AS "n6") AS "m7" WHERE (("m7"."c5" > 999) AND ((+ "m7"."c5") < '')) UNION ALL SELECT count(*) AS "c18" FROM (SELECT "n16"."age" AS "c15" FROM "person" AS "n16") AS "m17" WHERE (("m17"."c15" > 999) AND ((+ "m17"."c15") < ''));

-- case hunt.union_parameters (fixture toy)
-- query, binds ?1=$min, ?2=$min
SELECT "m7"."c4" AS "c8" FROM (SELECT "n6"."name" AS "c4", "n6"."age" AS "c5" FROM "person" AS "n6") AS "m7" WHERE (("m7"."c5" > ?1) AND ((+ "m7"."c5") < '')) UNION SELECT "m17"."c14" AS "c18" FROM (SELECT "n16"."name" AS "c14", "n16"."age" AS "c15" FROM "person" AS "n16") AS "m17" WHERE (("m17"."c15" <= ?2) AND ((+ "m17"."c15") < ''));

-- case hunt.union_mixed (fixture toy)
-- error: SyntaxError

-- case hunt.union_column_names (fixture toy)
-- error: SyntaxError

