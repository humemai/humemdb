-- case var.cycle (fixture toy)
-- query
SELECT "m26"."c8" AS "c27" FROM (SELECT "r13"."a" AS "c3", "r13"."b" AS "c8" FROM "knows" AS "r13" WHERE (("r13"."a" IS NOT NULL) AND ("r13"."b" IS NOT NULL)) UNION ALL SELECT "r17"."a" AS "c3", "r18"."b" AS "c8" FROM "knows" AS "r17" JOIN "knows" AS "r18" WHERE ((((("r17"."a" IS NOT NULL) AND ("r17"."b" IS NOT NULL)) AND ("r18"."a" = "r17"."b")) AND ("r18"."b" IS NOT NULL)) AND (NOT ("r17"."id" = "r18"."id"))) UNION ALL SELECT "r22"."a" AS "c3", "r25"."b" AS "c8" FROM "knows" AS "r22" JOIN "knows" AS "r24" JOIN "knows" AS "r25" WHERE ((((((((("r22"."a" IS NOT NULL) AND ("r22"."b" IS NOT NULL)) AND ("r24"."a" = "r22"."b")) AND ("r24"."b" IS NOT NULL)) AND ("r25"."a" = "r24"."b")) AND ("r25"."b" IS NOT NULL)) AND (NOT ("r22"."id" = "r24"."id"))) AND (NOT ("r22"."id" = "r25"."id"))) AND (NOT ("r24"."id" = "r25"."id")))) AS "m26" WHERE ("m26"."c3" = 1);

-- case var.undirected (fixture toy)
-- query
SELECT "m37"."c8" AS "c38" FROM (SELECT "r13"."a" AS "c3", "r13"."b" AS "c8" FROM "knows" AS "r13" WHERE (("r13"."a" IS NOT NULL) AND ("r13"."b" IS NOT NULL)) UNION ALL SELECT "r16"."b" AS "c3", "r16"."a" AS "c8" FROM "knows" AS "r16" WHERE ((("r16"."a" IS NOT NULL) AND ("r16"."b" IS NOT NULL)) AND (NOT ("r16"."a" = "r16"."b"))) UNION ALL SELECT "r20"."a" AS "c3", "r21"."b" AS "c8" FROM "knows" AS "r20" JOIN "knows" AS "r21" WHERE ((((("r20"."a" IS NOT NULL) AND ("r20"."b" IS NOT NULL)) AND ("r21"."a" = "r20"."b")) AND ("r21"."b" IS NOT NULL)) AND (NOT ("r20"."id" = "r21"."id"))) UNION ALL SELECT "r25"."a" AS "c3", "r26"."a" AS "c8" FROM "knows" AS "r25" JOIN "knows" AS "r26" WHERE (((((("r25"."a" IS NOT NULL) AND ("r25"."b" IS NOT NULL)) AND ("r26"."a" IS NOT NULL)) AND ("r26"."b" = "r25"."b")) AND (NOT ("r26"."a" = "r26"."b"))) AND (NOT ("r25"."id" = "r26"."id"))) UNION ALL SELECT "r30"."b" AS "c3", "r31"."b" AS "c8" FROM "knows" AS "r30" JOIN "knows" AS "r31" WHERE (((((("r30"."a" IS NOT NULL) AND ("r30"."b" IS NOT NULL)) AND (NOT ("r30"."a" = "r30"."b"))) AND ("r31"."a" = "r30"."a")) AND ("r31"."b" IS NOT NULL)) AND (NOT ("r30"."id" = "r31"."id"))) UNION ALL SELECT "r35"."b" AS "c3", "r36"."a" AS "c8" FROM "knows" AS "r35" JOIN "knows" AS "r36" WHERE ((((((("r35"."a" IS NOT NULL) AND ("r35"."b" IS NOT NULL)) AND (NOT ("r35"."a" = "r35"."b"))) AND ("r36"."a" IS NOT NULL)) AND ("r36"."b" = "r35"."a")) AND (NOT ("r36"."a" = "r36"."b"))) AND (NOT ("r35"."id" = "r36"."id")))) AS "m37" WHERE ("m37"."c3" = 3);

-- case var.unbounded (fixture toy)
-- refused: read.var_length.unbounded

-- case var.zero (fixture toy)
-- query
SELECT "m16"."c8" AS "c17" FROM (SELECT "n11"."id" AS "c3", "n12"."id" AS "c8" FROM "person" AS "n11" JOIN "person" AS "n12" WHERE ("n11"."id" = "n12"."id") UNION ALL SELECT "r15"."a" AS "c3", "r15"."b" AS "c8" FROM "knows" AS "r15" WHERE (("r15"."a" IS NOT NULL) AND ("r15"."b" IS NOT NULL))) AS "m16" WHERE ("m16"."c3" = 5);

-- case var.rel_list (fixture toy)
-- refused: read.list_comprehension

-- case var.long_chain (fixture chain)
-- refused: read.var_length.unbounded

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
SELECT "m44"."c21" AS "c45" FROM (SELECT "r27"."a" AS "c3", "r28"."b" AS "c21" FROM "knows" AS "r27" JOIN "knows" AS "r28" WHERE ((((("r27"."a" IS NOT NULL) AND ("r27"."b" IS NOT NULL)) AND ("r28"."a" = "r27"."b")) AND ("r28"."b" IS NOT NULL)) AND (NOT ("r27"."id" = "r28"."id"))) UNION ALL SELECT "r32"."a" AS "c3", "r33"."a" AS "c21" FROM "knows" AS "r32" JOIN "knows" AS "r33" WHERE (((((("r32"."a" IS NOT NULL) AND ("r32"."b" IS NOT NULL)) AND ("r33"."a" IS NOT NULL)) AND ("r33"."b" = "r32"."b")) AND (NOT ("r33"."a" = "r33"."b"))) AND (NOT ("r32"."id" = "r33"."id"))) UNION ALL SELECT "r37"."b" AS "c3", "r38"."b" AS "c21" FROM "knows" AS "r37" JOIN "knows" AS "r38" WHERE (((((("r37"."a" IS NOT NULL) AND ("r37"."b" IS NOT NULL)) AND (NOT ("r37"."a" = "r37"."b"))) AND ("r38"."a" = "r37"."a")) AND ("r38"."b" IS NOT NULL)) AND (NOT ("r37"."id" = "r38"."id"))) UNION ALL SELECT "r42"."b" AS "c3", "r43"."a" AS "c21" FROM "knows" AS "r42" JOIN "knows" AS "r43" WHERE ((((((("r42"."a" IS NOT NULL) AND ("r42"."b" IS NOT NULL)) AND (NOT ("r42"."a" = "r42"."b"))) AND ("r43"."a" IS NOT NULL)) AND ("r43"."b" = "r42"."a")) AND (NOT ("r43"."a" = "r43"."b"))) AND (NOT ("r42"."id" = "r43"."id")))) AS "m44" WHERE ("m44"."c3" = 1);

-- case opt.whole (fixture toy)
-- query
SELECT "m7"."c3" AS "c33", "m32"."c19" AS "c34", "m32"."c26" AS "c35" FROM (SELECT "n6"."id" AS "c1", "n6"."id" AS "c3" FROM "person" AS "n6") AS "m7" LEFT JOIN (SELECT "r31"."a" AS "c8", "n29"."id" AS "c19", "n29"."city_id" AS "c26" FROM "person" AS "n29" JOIN "knows" AS "r31" WHERE ((("r31"."a" IS NOT NULL) AND ("r31"."b" = "n29"."id")) AND ("n29"."city_id" IS NOT NULL))) AS "m32" ON ("m7"."c1" = "m32"."c8");

-- case opt.where (fixture toy)
-- query
SELECT "m7"."c3" AS "c36", "m35"."c29" AS "c37" FROM (SELECT "n6"."id" AS "c1", "n6"."id" AS "c3" FROM "person" AS "n6") AS "m7" LEFT JOIN (SELECT "r34"."a" AS "c8", "r34"."since" AS "c16", "r34"."b" AS "c29" FROM "knows" AS "r34" WHERE (("r34"."a" IS NOT NULL) AND ("r34"."b" IS NOT NULL))) AS "m35" ON (("m7"."c1" = "m35"."c8") AND ("m35"."c16" > 2020));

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
SELECT "m7"."c3" AS "c8" FROM (SELECT "n6"."id" AS "c3", "n6"."age" AS "c5" FROM "person" AS "n6") AS "m7" ORDER BY "m7"."c5" DESC NULLS FIRST, "c8" ASC NULLS LAST;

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
SELECT (7 / 2) AS "c1", ((- 7) / 2) AS "c2", ((- 7) % 3) AS "c3", (7.0 / 2) AS "c4", ((CAST(2 AS REAL) * 2) * 2) AS "c5";

-- case num.div_zero (fixture toy)
-- error: ArithmeticError

-- case str.contains (fixture toy)
-- query
SELECT "m7"."c3" AS "c8" FROM (SELECT "n6"."id" AS "c3", "n6"."name" AS "c4" FROM "person" AS "n6") AS "m7" WHERE (instr("m7"."c4", '_100%') > 0);

-- case agg.empty (fixture toy)
-- query
SELECT coalesce(sum("m7"."c5"), 0) AS "c8", avg("m7"."c5") AS "c9", count("m7"."c1") AS "c10", json_group_array("m7"."c5") FILTER (WHERE ("m7"."c5" IS NOT NULL)) AS "c11" FROM (SELECT "n6"."id" AS "c1", "n6"."id" AS "c3", "n6"."age" AS "c5" FROM "person" AS "n6") AS "m7" WHERE ("m7"."c3" > 99);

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
SELECT "m15"."c11" AS "c31", "m15"."c12" AS "c32" FROM (SELECT "n13"."name" AS "c4", "n14"."id" AS "c8", "n14"."predicate" AS "c11", "n14"."object" AS "c12" FROM "person" AS "n13" JOIN "fact" AS "n14" WHERE ("n14"."subject_id" = "n13"."id")) AS "m15" WHERE (("m15"."c4" = 'Ada') AND (NOT EXISTS (SELECT * FROM (SELECT "n28"."id" AS "c16" FROM "fact" AS "n28" WHERE ("n28"."superseded_by" IS NOT NULL)) AS "m30" WHERE ("m15"."c8" = "m30"."c16")))) ORDER BY "c31" ASC NULLS LAST, "c32" ASC NULLS LAST;

-- case own.s13 (fixture memory0)
-- query
SELECT "m31"."c7" AS "c32", CASE WHEN ("m31"."c20" IS NULL) THEN NULL ELSE json("m31"."c21") END AS "c33", coalesce(NULL, "m31"."c26", "m31"."c24") AS "c34" FROM (SELECT "n27"."name" AS "c4", 'AUTHOR' AS "c7", json_array('message', "n28"."id") AS "c20", '["Message"]' AS "c21", "n28"."text" AS "c24", NULL AS "c26" FROM "person" AS "n27" JOIN "message" AS "n28" WHERE ("n28"."author_id" = "n27"."id") UNION ALL SELECT "n29"."name" AS "c4", 'ABOUT' AS "c7", json_array('fact', "n30"."id") AS "c20", '["Fact"]' AS "c21", NULL AS "c24", "n30"."object" AS "c26" FROM "person" AS "n29" JOIN "fact" AS "n30" WHERE ("n30"."subject_id" = "n29"."id")) AS "m31" WHERE ("m31"."c4" = 'Ada');

-- case own.s14 (fixture memory0)
-- query
SELECT "m31"."c8" AS "c32", "m31"."c10" AS "c33" FROM (SELECT "n11"."id" AS "c3", "n12"."id" AS "c8", "n12"."object" AS "c10" FROM "fact" AS "n11" JOIN "fact" AS "n12" WHERE ("n11"."superseded_by" = "n12"."id") UNION ALL SELECT "n13"."id" AS "c3", "n14"."id" AS "c8", "n14"."object" AS "c10" FROM "fact" AS "n13" JOIN "fact" AS "n14" JOIN "fact" AS "n15" WHERE ((("n13"."superseded_by" = "n15"."id") AND ("n15"."superseded_by" = "n14"."id")) AND (NOT ("n13"."id" = "n15"."id"))) UNION ALL SELECT "n16"."id" AS "c3", "n17"."id" AS "c8", "n17"."object" AS "c10" FROM "fact" AS "n16" JOIN "fact" AS "n17" JOIN "fact" AS "n18" JOIN "fact" AS "n19" WHERE (((((("n16"."superseded_by" = "n18"."id") AND ("n18"."superseded_by" = "n19"."id")) AND ("n19"."superseded_by" = "n17"."id")) AND (NOT ("n16"."id" = "n18"."id"))) AND (NOT ("n16"."id" = "n19"."id"))) AND (NOT ("n18"."id" = "n19"."id"))) UNION ALL SELECT "n20"."id" AS "c3", "n21"."id" AS "c8", "n21"."object" AS "c10" FROM "fact" AS "n20" JOIN "fact" AS "n21" JOIN "fact" AS "n22" JOIN "fact" AS "n23" JOIN "fact" AS "n24" WHERE (((((((((("n20"."superseded_by" = "n22"."id") AND ("n22"."superseded_by" = "n23"."id")) AND ("n23"."superseded_by" = "n24"."id")) AND ("n24"."superseded_by" = "n21"."id")) AND (NOT ("n20"."id" = "n22"."id"))) AND (NOT ("n20"."id" = "n23"."id"))) AND (NOT ("n20"."id" = "n24"."id"))) AND (NOT ("n22"."id" = "n23"."id"))) AND (NOT ("n22"."id" = "n24"."id"))) AND (NOT ("n23"."id" = "n24"."id"))) UNION ALL SELECT "n25"."id" AS "c3", "n26"."id" AS "c8", "n26"."object" AS "c10" FROM "fact" AS "n25" JOIN "fact" AS "n26" JOIN "fact" AS "n27" JOIN "fact" AS "n28" JOIN "fact" AS "n29" JOIN "fact" AS "n30" WHERE ((((((((((((((("n25"."superseded_by" = "n27"."id") AND ("n27"."superseded_by" = "n28"."id")) AND ("n28"."superseded_by" = "n29"."id")) AND ("n29"."superseded_by" = "n30"."id")) AND ("n30"."superseded_by" = "n26"."id")) AND (NOT ("n25"."id" = "n27"."id"))) AND (NOT ("n25"."id" = "n28"."id"))) AND (NOT ("n25"."id" = "n29"."id"))) AND (NOT ("n25"."id" = "n30"."id"))) AND (NOT ("n27"."id" = "n28"."id"))) AND (NOT ("n27"."id" = "n29"."id"))) AND (NOT ("n27"."id" = "n30"."id"))) AND (NOT ("n28"."id" = "n29"."id"))) AND (NOT ("n28"."id" = "n30"."id"))) AND (NOT ("n29"."id" = "n30"."id")))) AS "m31" WHERE ("m31"."c3" = 4);

-- case own.used (fixture memory0)
-- query
SELECT "m27"."c3" AS "c28", "m27"."c22" AS "c29", "m27"."c8" AS "c30" FROM (SELECT "r26"."message_id" AS "c3", "r26"."ok" AS "c8", "n25"."name" AS "c22" FROM "tool" AS "n25" JOIN "message_tool" AS "r26" WHERE (("r26"."message_id" IS NOT NULL) AND ("r26"."tool_id" = "n25"."id"))) AS "m27";

