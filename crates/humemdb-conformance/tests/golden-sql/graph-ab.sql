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
SELECT "m7"."c3" AS "c36", "m35"."c29" AS "c37" FROM (SELECT "n6"."id" AS "c1", "n6"."id" AS "c3" FROM "person" AS "n6") AS "m7" LEFT JOIN (SELECT "r34"."a" AS "c8", "r34"."since" AS "c16", "r34"."b" AS "c29" FROM "knows" AS "r34" WHERE (("r34"."a" IS NOT NULL) AND ("r34"."b" IS NOT NULL))) AS "m35" ON (("m7"."c1" = "m35"."c8") AND CASE WHEN (typeof("m35"."c16") IN ('integer', 'real')) THEN ("m35"."c16" > 2020) END);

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
SELECT "m7"."c3" AS "c8" FROM (SELECT "n6"."id" AS "c3", "n6"."age" AS "c5" FROM "person" AS "n6") AS "m7" ORDER BY CASE typeof("m7"."c5") WHEN 'text' THEN 0 WHEN 'integer' THEN 1 WHEN 'real' THEN 1 END DESC NULLS FIRST, "m7"."c5" DESC NULLS FIRST, CASE typeof("c8") WHEN 'text' THEN 0 WHEN 'integer' THEN 1 WHEN 'real' THEN 1 END ASC NULLS LAST, "c8" ASC NULLS LAST;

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
SELECT (7 / 2) AS "c1", (-7 / 2) AS "c2", humemdb_mod(-7, 3) AS "c3", (7.0 / 2) AS "c4", ((CAST(2 AS REAL) * 2) * 2) AS "c5";

-- case num.div_zero (fixture toy)
-- error: ArithmeticError

-- case str.contains (fixture toy)
-- query
SELECT "m7"."c3" AS "c8" FROM (SELECT "n6"."id" AS "c3", "n6"."name" AS "c4" FROM "person" AS "n6") AS "m7" WHERE (instr("m7"."c4", '_100%') > 0);

-- case agg.empty (fixture toy)
-- query
SELECT coalesce(sum(humemdb_number_only("m7"."c5")), 0) AS "c8", avg(humemdb_number_only("m7"."c5")) AS "c9", count("m7"."c1") AS "c10", json_group_array("m7"."c5") FILTER (WHERE ("m7"."c5" IS NOT NULL)) AS "c11" FROM (SELECT "n6"."id" AS "c1", "n6"."id" AS "c3", "n6"."age" AS "c5" FROM "person" AS "n6") AS "m7" WHERE CASE WHEN (typeof("m7"."c3") IN ('integer', 'real')) THEN ("m7"."c3" > 99) END;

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
SELECT "m31"."c7" AS "c32", CASE WHEN ("m31"."c20" IS NULL) THEN NULL ELSE json("m31"."c21") END AS "c33", coalesce(NULL, "m31"."c26", "m31"."c24") AS "c34" FROM (SELECT "n27"."name" AS "c4", 'AUTHOR' AS "c7", json_array('message', "n28"."id") AS "c20", '["Message"]' AS "c21", "n28"."text" AS "c24", NULL AS "c26" FROM "person" AS "n27" JOIN "message" AS "n28" WHERE ("n28"."author_id" = "n27"."id") UNION ALL SELECT "n29"."name" AS "c4", 'ABOUT' AS "c7", json_array('fact', "n30"."id") AS "c20", '["Fact"]' AS "c21", NULL AS "c24", "n30"."object" AS "c26" FROM "person" AS "n29" JOIN "fact" AS "n30" WHERE ("n30"."subject_id" = "n29"."id")) AS "m31" WHERE ("m31"."c4" = 'Ada');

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
-- refused: read.union

-- case hunt.collect_skips_null (fixture toy)
-- query
SELECT json_array_length(json_group_array("m7"."c5") FILTER (WHERE ("m7"."c5" IS NOT NULL))) AS "c8", json_array_length(json_group_array(DISTINCT "m7"."c5") FILTER (WHERE ("m7"."c5" IS NOT NULL))) AS "c9" FROM (SELECT "n6"."age" AS "c5" FROM "person" AS "n6") AS "m7";

-- case hunt.chained_comparison (fixture toy)
-- query
SELECT "m7"."c3" AS "c8" FROM (SELECT "n6"."id" AS "c3", "n6"."age" AS "c5" FROM "person" AS "n6") AS "m7" WHERE (CASE WHEN (typeof("m7"."c5") IN ('integer', 'real')) THEN (26 < "m7"."c5") END AND CASE WHEN (typeof("m7"."c5") IN ('integer', 'real')) THEN ("m7"."c5" < 40) END);

-- case hunt2.undirected_self_loop (fixture toy)
-- query
SELECT "m31"."c8" AS "c32", "m31"."c22" AS "c33" FROM (SELECT "r27"."a" AS "c3", "r27"."id" AS "c8", "r27"."b" AS "c22" FROM "knows" AS "r27" WHERE (("r27"."a" IS NOT NULL) AND ("r27"."b" IS NOT NULL)) UNION ALL SELECT "r30"."b" AS "c3", "r30"."id" AS "c8", "r30"."a" AS "c22" FROM "knows" AS "r30" WHERE ((("r30"."a" IS NOT NULL) AND ("r30"."b" IS NOT NULL)) AND (NOT ("r30"."a" = "r30"."b")))) AS "m31" WHERE ("m31"."c3" = 3);

-- case hunt2.rel_unique_directed (fixture toy)
-- query
SELECT "m49"."c8" AS "c50", "m49"."c27" AS "c51" FROM (SELECT "r47"."a" AS "c3", "r47"."id" AS "c8", "r48"."id" AS "c27" FROM "knows" AS "r47" JOIN "knows" AS "r48" WHERE ((((("r47"."a" IS NOT NULL) AND ("r47"."b" IS NOT NULL)) AND ("r48"."a" IS NOT NULL)) AND ("r48"."b" = "r47"."b")) AND (NOT ("r47"."id" = "r48"."id")))) AS "m49" WHERE ("m49"."c3" = 1);

-- case hunt2.rel_unique_undirected (fixture toy)
-- query
SELECT "m64"."c8" AS "c65", "m64"."c27" AS "c66", "m64"."c41" AS "c67" FROM (SELECT "r47"."a" AS "c3", "r47"."id" AS "c8", "r48"."id" AS "c27", "r48"."b" AS "c41" FROM "knows" AS "r47" JOIN "knows" AS "r48" WHERE ((((("r47"."a" IS NOT NULL) AND ("r47"."b" IS NOT NULL)) AND ("r48"."a" = "r47"."b")) AND ("r48"."b" IS NOT NULL)) AND (NOT ("r47"."id" = "r48"."id"))) UNION ALL SELECT "r52"."a" AS "c3", "r52"."id" AS "c8", "r53"."id" AS "c27", "r53"."a" AS "c41" FROM "knows" AS "r52" JOIN "knows" AS "r53" WHERE (((((("r52"."a" IS NOT NULL) AND ("r52"."b" IS NOT NULL)) AND ("r53"."a" IS NOT NULL)) AND ("r53"."b" = "r52"."b")) AND (NOT ("r53"."a" = "r53"."b"))) AND (NOT ("r52"."id" = "r53"."id"))) UNION ALL SELECT "r57"."b" AS "c3", "r57"."id" AS "c8", "r58"."id" AS "c27", "r58"."b" AS "c41" FROM "knows" AS "r57" JOIN "knows" AS "r58" WHERE (((((("r57"."a" IS NOT NULL) AND ("r57"."b" IS NOT NULL)) AND (NOT ("r57"."a" = "r57"."b"))) AND ("r58"."a" = "r57"."a")) AND ("r58"."b" IS NOT NULL)) AND (NOT ("r57"."id" = "r58"."id"))) UNION ALL SELECT "r62"."b" AS "c3", "r62"."id" AS "c8", "r63"."id" AS "c27", "r63"."a" AS "c41" FROM "knows" AS "r62" JOIN "knows" AS "r63" WHERE ((((((("r62"."a" IS NOT NULL) AND ("r62"."b" IS NOT NULL)) AND (NOT ("r62"."a" = "r62"."b"))) AND ("r63"."a" IS NOT NULL)) AND ("r63"."b" = "r62"."a")) AND (NOT ("r63"."a" = "r63"."b"))) AND (NOT ("r62"."id" = "r63"."id")))) AS "m64" WHERE ("m64"."c3" = 4);

-- case hunt2.rel_unique_comma (fixture toy)
-- query
SELECT "m64"."c8" AS "c65", "m64"."c27" AS "c66" FROM (SELECT "r47"."a" AS "c3", "r47"."id" AS "c8", "r48"."id" AS "c27", "r48"."b" AS "c41" FROM "knows" AS "r47" JOIN "knows" AS "r48" WHERE ((((("r47"."a" IS NOT NULL) AND ("r47"."b" IS NOT NULL)) AND ("r48"."a" = "r47"."b")) AND ("r48"."b" IS NOT NULL)) AND (NOT ("r47"."id" = "r48"."id"))) UNION ALL SELECT "r52"."a" AS "c3", "r52"."id" AS "c8", "r53"."id" AS "c27", "r53"."a" AS "c41" FROM "knows" AS "r52" JOIN "knows" AS "r53" WHERE (((((("r52"."a" IS NOT NULL) AND ("r52"."b" IS NOT NULL)) AND ("r53"."a" IS NOT NULL)) AND ("r53"."b" = "r52"."b")) AND (NOT ("r53"."a" = "r53"."b"))) AND (NOT ("r52"."id" = "r53"."id"))) UNION ALL SELECT "r57"."b" AS "c3", "r57"."id" AS "c8", "r58"."id" AS "c27", "r58"."b" AS "c41" FROM "knows" AS "r57" JOIN "knows" AS "r58" WHERE (((((("r57"."a" IS NOT NULL) AND ("r57"."b" IS NOT NULL)) AND (NOT ("r57"."a" = "r57"."b"))) AND ("r58"."a" = "r57"."a")) AND ("r58"."b" IS NOT NULL)) AND (NOT ("r57"."id" = "r58"."id"))) UNION ALL SELECT "r62"."b" AS "c3", "r62"."id" AS "c8", "r63"."id" AS "c27", "r63"."a" AS "c41" FROM "knows" AS "r62" JOIN "knows" AS "r63" WHERE ((((((("r62"."a" IS NOT NULL) AND ("r62"."b" IS NOT NULL)) AND (NOT ("r62"."a" = "r62"."b"))) AND ("r63"."a" IS NOT NULL)) AND ("r63"."b" = "r62"."a")) AND (NOT ("r63"."a" = "r63"."b"))) AND (NOT ("r62"."id" = "r63"."id")))) AS "m64" WHERE (("m64"."c3" = 4) AND ("m64"."c41" = 4));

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
SELECT "m7"."c3" AS "c8", "m7"."c5" AS "c9" FROM (SELECT "n6"."id" AS "c3", "n6"."age" AS "c5" FROM "person" AS "n6") AS "m7" ORDER BY CASE typeof("c9") WHEN 'text' THEN 0 WHEN 'integer' THEN 1 WHEN 'real' THEN 1 END ASC NULLS LAST, "c9" ASC NULLS LAST, CASE typeof("c8") WHEN 'text' THEN 0 WHEN 'integer' THEN 1 WHEN 'real' THEN 1 END ASC NULLS LAST, "c8" ASC NULLS LAST;

-- case hunt2.order_nulls_desc (fixture toy)
-- query
SELECT "m7"."c3" AS "c8" FROM (SELECT "n6"."id" AS "c3", "n6"."age" AS "c5" FROM "person" AS "n6") AS "m7" ORDER BY CASE typeof("m7"."c5") WHEN 'text' THEN 0 WHEN 'integer' THEN 1 WHEN 'real' THEN 1 END DESC NULLS FIRST, "m7"."c5" DESC NULLS FIRST, CASE typeof("c8") WHEN 'text' THEN 0 WHEN 'integer' THEN 1 WHEN 'real' THEN 1 END ASC NULLS LAST, "c8" ASC NULLS LAST;

-- case hunt2.order_nulls_limit (fixture toy)
-- query
SELECT "m7"."c3" AS "c8" FROM (SELECT "n6"."id" AS "c3", "n6"."age" AS "c5" FROM "person" AS "n6") AS "m7" ORDER BY CASE typeof("m7"."c5") WHEN 'text' THEN 0 WHEN 'integer' THEN 1 WHEN 'real' THEN 1 END ASC NULLS LAST, "m7"."c5" ASC NULLS LAST LIMIT 1;

-- case hunt2.order_alias_nulls (fixture toy)
-- query
SELECT "m7"."c3" AS "c8", "m7"."c5" AS "c9" FROM (SELECT "n6"."id" AS "c3", "n6"."age" AS "c5" FROM "person" AS "n6") AS "m7" ORDER BY CASE typeof("c9") WHEN 'text' THEN 0 WHEN 'integer' THEN 1 WHEN 'real' THEN 1 END ASC NULLS LAST, "c9" ASC NULLS LAST, CASE typeof("c8") WHEN 'text' THEN 0 WHEN 'integer' THEN 1 WHEN 'real' THEN 1 END ASC NULLS LAST, "c8" ASC NULLS LAST;

-- case hunt2.with_order_limit_match (fixture toy)
-- query
SELECT "w13"."c10" AS "c32", "m31"."c25" AS "c33" FROM (SELECT "m7"."c1" AS "c8", "m7"."c3" AS "c10" FROM (SELECT "n6"."id" AS "c1", "n6"."id" AS "c3" FROM "person" AS "n6") AS "m7" ORDER BY CASE typeof("c10") WHEN 'text' THEN 0 WHEN 'integer' THEN 1 WHEN 'real' THEN 1 END ASC NULLS LAST, "c10" ASC NULLS LAST LIMIT 2) AS "w13" JOIN (SELECT "r30"."a" AS "c14", "r30"."b" AS "c25" FROM "knows" AS "r30" WHERE (("r30"."a" IS NOT NULL) AND ("r30"."b" IS NOT NULL))) AS "m31" ON ("w13"."c8" = "m31"."c14");

-- case hunt2.with_agg_where (fixture toy)
-- query
SELECT "w25"."c21" AS "c26", "w25"."c24" AS "c27" FROM (SELECT "m18"."c1" AS "c19", "m18"."c2" AS "c20", "m18"."c3" AS "c21", "m18"."c4" AS "c22", "m18"."c5" AS "c23", count("m18"."c10") AS "c24" FROM (SELECT "n15"."id" AS "c1", '["Person"]' AS "c2", "n15"."id" AS "c3", "n15"."name" AS "c4", "n15"."age" AS "c5", "r17"."b" AS "c10" FROM "person" AS "n15" JOIN "knows" AS "r17" WHERE (("r17"."a" = "n15"."id") AND ("r17"."b" IS NOT NULL))) AS "m18" GROUP BY "m18"."c1", "m18"."c2", "m18"."c3", "m18"."c4", "m18"."c5") AS "w25" WHERE CASE WHEN (typeof("w25"."c24") IN ('integer', 'real')) THEN ("w25"."c24" > 1) END;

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
SELECT "m18"."c12" AS "c19" FROM (SELECT "r17"."b" AS "c12" FROM "knows" AS "r17" WHERE (("r17"."a" IS NOT NULL) AND ("r17"."b" IS NOT NULL))) AS "m18" GROUP BY (CASE typeof("m18"."c12") WHEN 'text' THEN 0 WHEN 'integer' THEN 1 WHEN 'real' THEN 1 END IS NULL), CASE typeof("m18"."c12") WHEN 'text' THEN 0 WHEN 'integer' THEN 1 WHEN 'real' THEN 1 END, ("m18"."c12" IS NULL), "m18"."c12" ORDER BY (CASE typeof("m18"."c12") WHEN 'text' THEN 0 WHEN 'integer' THEN 1 WHEN 'real' THEN 1 END IS NULL) DESC, CASE typeof("m18"."c12") WHEN 'text' THEN 0 WHEN 'integer' THEN 1 WHEN 'real' THEN 1 END DESC, ("m18"."c12" IS NULL) DESC, "m18"."c12" DESC LIMIT 2;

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
SELECT "m31"."c8" AS "c32" FROM (SELECT "r14"."a" AS "c3", "r15"."b" AS "c8" FROM "knows" AS "r14" JOIN "knows" AS "r15" WHERE ((((("r14"."a" IS NOT NULL) AND ("r14"."b" IS NOT NULL)) AND ("r15"."a" = "r14"."b")) AND ("r15"."b" IS NOT NULL)) AND (NOT ("r14"."id" = "r15"."id"))) UNION ALL SELECT "r19"."a" AS "c3", "r20"."a" AS "c8" FROM "knows" AS "r19" JOIN "knows" AS "r20" WHERE (((((("r19"."a" IS NOT NULL) AND ("r19"."b" IS NOT NULL)) AND ("r20"."a" IS NOT NULL)) AND ("r20"."b" = "r19"."b")) AND (NOT ("r20"."a" = "r20"."b"))) AND (NOT ("r19"."id" = "r20"."id"))) UNION ALL SELECT "r24"."b" AS "c3", "r25"."b" AS "c8" FROM "knows" AS "r24" JOIN "knows" AS "r25" WHERE (((((("r24"."a" IS NOT NULL) AND ("r24"."b" IS NOT NULL)) AND (NOT ("r24"."a" = "r24"."b"))) AND ("r25"."a" = "r24"."a")) AND ("r25"."b" IS NOT NULL)) AND (NOT ("r24"."id" = "r25"."id"))) UNION ALL SELECT "r29"."b" AS "c3", "r30"."a" AS "c8" FROM "knows" AS "r29" JOIN "knows" AS "r30" WHERE ((((((("r29"."a" IS NOT NULL) AND ("r29"."b" IS NOT NULL)) AND (NOT ("r29"."a" = "r29"."b"))) AND ("r30"."a" IS NOT NULL)) AND ("r30"."b" = "r29"."a")) AND (NOT ("r30"."a" = "r30"."b"))) AND (NOT ("r29"."id" = "r30"."id")))) AS "m31" WHERE ("m31"."c3" = 4);

-- case hunt2.varlen_undirected_loop_two (fixture toy)
-- query
SELECT "m31"."c8" AS "c32" FROM (SELECT "r14"."a" AS "c3", "r15"."b" AS "c8" FROM "knows" AS "r14" JOIN "knows" AS "r15" WHERE ((((("r14"."a" IS NOT NULL) AND ("r14"."b" IS NOT NULL)) AND ("r15"."a" = "r14"."b")) AND ("r15"."b" IS NOT NULL)) AND (NOT ("r14"."id" = "r15"."id"))) UNION ALL SELECT "r19"."a" AS "c3", "r20"."a" AS "c8" FROM "knows" AS "r19" JOIN "knows" AS "r20" WHERE (((((("r19"."a" IS NOT NULL) AND ("r19"."b" IS NOT NULL)) AND ("r20"."a" IS NOT NULL)) AND ("r20"."b" = "r19"."b")) AND (NOT ("r20"."a" = "r20"."b"))) AND (NOT ("r19"."id" = "r20"."id"))) UNION ALL SELECT "r24"."b" AS "c3", "r25"."b" AS "c8" FROM "knows" AS "r24" JOIN "knows" AS "r25" WHERE (((((("r24"."a" IS NOT NULL) AND ("r24"."b" IS NOT NULL)) AND (NOT ("r24"."a" = "r24"."b"))) AND ("r25"."a" = "r24"."a")) AND ("r25"."b" IS NOT NULL)) AND (NOT ("r24"."id" = "r25"."id"))) UNION ALL SELECT "r29"."b" AS "c3", "r30"."a" AS "c8" FROM "knows" AS "r29" JOIN "knows" AS "r30" WHERE ((((((("r29"."a" IS NOT NULL) AND ("r29"."b" IS NOT NULL)) AND (NOT ("r29"."a" = "r29"."b"))) AND ("r30"."a" IS NOT NULL)) AND ("r30"."b" = "r29"."a")) AND (NOT ("r30"."a" = "r30"."b"))) AND (NOT ("r29"."id" = "r30"."id")))) AS "m31" WHERE ("m31"."c3" = 3);

-- case hunt2.varlen_and_fixed_unique (fixture toy)
-- query
SELECT "m106"."c8" AS "c107" FROM (SELECT "r33"."a" AS "c3", "r33"."b" AS "c8", "r34"."b" AS "c27" FROM "knows" AS "r33" JOIN "knows" AS "r34" WHERE ((((("r33"."a" IS NOT NULL) AND ("r33"."b" IS NOT NULL)) AND ("r34"."a" = "r33"."b")) AND ("r34"."b" IS NOT NULL)) AND (NOT ("r33"."id" = "r34"."id"))) UNION ALL SELECT "r38"."a" AS "c3", "r38"."b" AS "c8", "r39"."a" AS "c27" FROM "knows" AS "r38" JOIN "knows" AS "r39" WHERE (((((("r38"."a" IS NOT NULL) AND ("r38"."b" IS NOT NULL)) AND ("r39"."a" IS NOT NULL)) AND ("r39"."b" = "r38"."b")) AND (NOT ("r39"."a" = "r39"."b"))) AND (NOT ("r38"."id" = "r39"."id"))) UNION ALL SELECT "r43"."b" AS "c3", "r43"."a" AS "c8", "r44"."b" AS "c27" FROM "knows" AS "r43" JOIN "knows" AS "r44" WHERE (((((("r43"."a" IS NOT NULL) AND ("r43"."b" IS NOT NULL)) AND (NOT ("r43"."a" = "r43"."b"))) AND ("r44"."a" = "r43"."a")) AND ("r44"."b" IS NOT NULL)) AND (NOT ("r43"."id" = "r44"."id"))) UNION ALL SELECT "r48"."b" AS "c3", "r48"."a" AS "c8", "r49"."a" AS "c27" FROM "knows" AS "r48" JOIN "knows" AS "r49" WHERE ((((((("r48"."a" IS NOT NULL) AND ("r48"."b" IS NOT NULL)) AND (NOT ("r48"."a" = "r48"."b"))) AND ("r49"."a" IS NOT NULL)) AND ("r49"."b" = "r48"."a")) AND (NOT ("r49"."a" = "r49"."b"))) AND (NOT ("r48"."id" = "r49"."id"))) UNION ALL SELECT "r54"."a" AS "c3", "r55"."b" AS "c8", "r56"."b" AS "c27" FROM "knows" AS "r54" JOIN "knows" AS "r55" JOIN "knows" AS "r56" WHERE ((((((((("r54"."a" IS NOT NULL) AND ("r54"."b" IS NOT NULL)) AND ("r55"."a" = "r54"."b")) AND ("r55"."b" IS NOT NULL)) AND ("r56"."a" = "r55"."b")) AND ("r56"."b" IS NOT NULL)) AND (NOT ("r54"."id" = "r55"."id"))) AND (NOT ("r54"."id" = "r56"."id"))) AND (NOT ("r55"."id" = "r56"."id"))) UNION ALL SELECT "r61"."a" AS "c3", "r62"."b" AS "c8", "r63"."a" AS "c27" FROM "knows" AS "r61" JOIN "knows" AS "r62" JOIN "knows" AS "r63" WHERE (((((((((("r61"."a" IS NOT NULL) AND ("r61"."b" IS NOT NULL)) AND ("r62"."a" = "r61"."b")) AND ("r62"."b" IS NOT NULL)) AND ("r63"."a" IS NOT NULL)) AND ("r63"."b" = "r62"."b")) AND (NOT ("r63"."a" = "r63"."b"))) AND (NOT ("r61"."id" = "r62"."id"))) AND (NOT ("r61"."id" = "r63"."id"))) AND (NOT ("r62"."id" = "r63"."id"))) UNION ALL SELECT "r68"."a" AS "c3", "r69"."a" AS "c8", "r70"."b" AS "c27" FROM "knows" AS "r68" JOIN "knows" AS "r69" JOIN "knows" AS "r70" WHERE (((((((((("r68"."a" IS NOT NULL) AND ("r68"."b" IS NOT NULL)) AND ("r69"."a" IS NOT NULL)) AND ("r69"."b" = "r68"."b")) AND (NOT ("r69"."a" = "r69"."b"))) AND ("r70"."a" = "r69"."a")) AND ("r70"."b" IS NOT NULL)) AND (NOT ("r68"."id" = "r69"."id"))) AND (NOT ("r68"."id" = "r70"."id"))) AND (NOT ("r69"."id" = "r70"."id"))) UNION ALL SELECT "r75"."a" AS "c3", "r76"."a" AS "c8", "r77"."a" AS "c27" FROM "knows" AS "r75" JOIN "knows" AS "r76" JOIN "knows" AS "r77" WHERE ((((((((((("r75"."a" IS NOT NULL) AND ("r75"."b" IS NOT NULL)) AND ("r76"."a" IS NOT NULL)) AND ("r76"."b" = "r75"."b")) AND (NOT ("r76"."a" = "r76"."b"))) AND ("r77"."a" IS NOT NULL)) AND ("r77"."b" = "r76"."a")) AND (NOT ("r77"."a" = "r77"."b"))) AND (NOT ("r75"."id" = "r76"."id"))) AND (NOT ("r75"."id" = "r77"."id"))) AND (NOT ("r76"."id" = "r77"."id"))) UNION ALL SELECT "r82"."b" AS "c3", "r83"."b" AS "c8", "r84"."b" AS "c27" FROM "knows" AS "r82" JOIN "knows" AS "r83" JOIN "knows" AS "r84" WHERE (((((((((("r82"."a" IS NOT NULL) AND ("r82"."b" IS NOT NULL)) AND (NOT ("r82"."a" = "r82"."b"))) AND ("r83"."a" = "r82"."a")) AND ("r83"."b" IS NOT NULL)) AND ("r84"."a" = "r83"."b")) AND ("r84"."b" IS NOT NULL)) AND (NOT ("r82"."id" = "r83"."id"))) AND (NOT ("r82"."id" = "r84"."id"))) AND (NOT ("r83"."id" = "r84"."id"))) UNION ALL SELECT "r89"."b" AS "c3", "r90"."b" AS "c8", "r91"."a" AS "c27" FROM "knows" AS "r89" JOIN "knows" AS "r90" JOIN "knows" AS "r91" WHERE ((((((((((("r89"."a" IS NOT NULL) AND ("r89"."b" IS NOT NULL)) AND (NOT ("r89"."a" = "r89"."b"))) AND ("r90"."a" = "r89"."a")) AND ("r90"."b" IS NOT NULL)) AND ("r91"."a" IS NOT NULL)) AND ("r91"."b" = "r90"."b")) AND (NOT ("r91"."a" = "r91"."b"))) AND (NOT ("r89"."id" = "r90"."id"))) AND (NOT ("r89"."id" = "r91"."id"))) AND (NOT ("r90"."id" = "r91"."id"))) UNION ALL SELECT "r96"."b" AS "c3", "r97"."a" AS "c8", "r98"."b" AS "c27" FROM "knows" AS "r96" JOIN "knows" AS "r97" JOIN "knows" AS "r98" WHERE ((((((((((("r96"."a" IS NOT NULL) AND ("r96"."b" IS NOT NULL)) AND (NOT ("r96"."a" = "r96"."b"))) AND ("r97"."a" IS NOT NULL)) AND ("r97"."b" = "r96"."a")) AND (NOT ("r97"."a" = "r97"."b"))) AND ("r98"."a" = "r97"."a")) AND ("r98"."b" IS NOT NULL)) AND (NOT ("r96"."id" = "r97"."id"))) AND (NOT ("r96"."id" = "r98"."id"))) AND (NOT ("r97"."id" = "r98"."id"))) UNION ALL SELECT "r103"."b" AS "c3", "r104"."a" AS "c8", "r105"."a" AS "c27" FROM "knows" AS "r103" JOIN "knows" AS "r104" JOIN "knows" AS "r105" WHERE (((((((((((("r103"."a" IS NOT NULL) AND ("r103"."b" IS NOT NULL)) AND (NOT ("r103"."a" = "r103"."b"))) AND ("r104"."a" IS NOT NULL)) AND ("r104"."b" = "r103"."a")) AND (NOT ("r104"."a" = "r104"."b"))) AND ("r105"."a" IS NOT NULL)) AND ("r105"."b" = "r104"."a")) AND (NOT ("r105"."a" = "r105"."b"))) AND (NOT ("r103"."id" = "r104"."id"))) AND (NOT ("r103"."id" = "r105"."id"))) AND (NOT ("r104"."id" = "r105"."id")))) AS "m106" WHERE (("m106"."c3" = 4) AND ("m106"."c27" = 4));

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
SELECT "m7"."c3" AS "c22", "m21"."c18" AS "c23" FROM (SELECT "n6"."id" AS "c1", "n6"."id" AS "c3", "n6"."age" AS "c5" FROM "person" AS "n6") AS "m7" LEFT JOIN (SELECT "n19"."id" AS "c8", "n20"."name" AS "c18" FROM "person" AS "n19" JOIN "city" AS "n20" WHERE ("n19"."city_id" = "n20"."id")) AS "m21" ON (("m7"."c1" = "m21"."c8") AND CASE WHEN (typeof("m7"."c5") IN ('integer', 'real')) THEN ("m7"."c5" > 30) END);

-- case hunt2.with_agg_order_limit (fixture toy)
-- query
SELECT "w25"."c21" AS "c26", "w25"."c24" AS "c27" FROM (SELECT "m18"."c10" AS "c19", "m18"."c11" AS "c20", "m18"."c12" AS "c21", "m18"."c13" AS "c22", "m18"."c14" AS "c23", count(*) AS "c24" FROM (SELECT "n16"."id" AS "c10", '["Person"]' AS "c11", "n16"."id" AS "c12", "n16"."name" AS "c13", "n16"."age" AS "c14" FROM "person" AS "n16" JOIN "knows" AS "r17" WHERE (("r17"."a" IS NOT NULL) AND ("r17"."b" = "n16"."id"))) AS "m18" GROUP BY "m18"."c10", "m18"."c11", "m18"."c12", "m18"."c13", "m18"."c14" ORDER BY CASE typeof("c24") WHEN 'text' THEN 0 WHEN 'integer' THEN 1 WHEN 'real' THEN 1 END DESC NULLS FIRST, "c24" DESC NULLS FIRST, CASE typeof("c21") WHEN 'text' THEN 0 WHEN 'integer' THEN 1 WHEN 'real' THEN 1 END ASC NULLS LAST, "c21" ASC NULLS LAST LIMIT 1) AS "w25";

-- case hunt2.same_node_directed (fixture toy)
-- query
SELECT "m22"."c8" AS "c23" FROM (SELECT "r21"."id" AS "c8" FROM "knows" AS "r21" WHERE (("r21"."a" IS NOT NULL) AND ("r21"."b" = "r21"."a"))) AS "m22";

-- case hunt2.same_node_undirected (fixture toy)
-- query
SELECT "m24"."c8" AS "c25" FROM (SELECT "r21"."id" AS "c8" FROM "knows" AS "r21" WHERE (("r21"."a" IS NOT NULL) AND ("r21"."b" = "r21"."a")) UNION ALL SELECT "r23"."id" AS "c8" FROM "knows" AS "r23" WHERE ((("r23"."a" IS NOT NULL) AND ("r23"."b" = "r23"."a")) AND (NOT ("r23"."a" = "r23"."b")))) AS "m24";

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
SELECT "m7"."c5" AS "c8", "m7"."c3" AS "c9" FROM (SELECT "n6"."id" AS "c3", "n6"."age" AS "c5" FROM "person" AS "n6") AS "m7" WHERE ("m7"."c5" IS NOT NULL) ORDER BY CAST(1 AS INTEGER) ASC NULLS LAST, CAST(-1 AS INTEGER) ASC NULLS LAST, CASE typeof("c9") WHEN 'text' THEN 0 WHEN 'integer' THEN 1 WHEN 'real' THEN 1 END ASC NULLS LAST, "c9" ASC NULLS LAST;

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
SELECT coalesce("m7"."c5", "m7"."c4") AS "c8" FROM (SELECT "n6"."name" AS "c4", "n6"."age" AS "c5" FROM "person" AS "n6") AS "m7" ORDER BY CASE typeof("c8") WHEN 'text' THEN 0 WHEN 'integer' THEN 1 WHEN 'real' THEN 1 END ASC NULLS LAST, "c8" ASC NULLS LAST;

-- case hunt2.max_mixed_types (fixture toy)
-- query
SELECT coalesce(max(coalesce("m7"."c5", "m7"."c4")) FILTER (WHERE (NOT (typeof(coalesce("m7"."c5", "m7"."c4")) = 'text'))), max(coalesce("m7"."c5", "m7"."c4"))) AS "c8" FROM (SELECT "n6"."name" AS "c4", "n6"."age" AS "c5" FROM "person" AS "n6") AS "m7";

-- case hunt2.min_mixed_types (fixture toy)
-- query
SELECT coalesce(min(coalesce("m7"."c5", "m7"."c4")) FILTER (WHERE (typeof(coalesce("m7"."c5", "m7"."c4")) = 'text')), min(coalesce("m7"."c5", "m7"."c4"))) AS "c8" FROM (SELECT "n6"."name" AS "c4", "n6"."age" AS "c5" FROM "person" AS "n6") AS "m7";

-- case hunt.order_mixed_types_desc (fixture toy)
-- query
SELECT coalesce("m7"."c5", "m7"."c4") AS "c8" FROM (SELECT "n6"."name" AS "c4", "n6"."age" AS "c5" FROM "person" AS "n6") AS "m7" ORDER BY CASE typeof("c8") WHEN 'text' THEN 0 WHEN 'integer' THEN 1 WHEN 'real' THEN 1 END DESC NULLS FIRST, "c8" DESC NULLS FIRST;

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
-- refused: read.functions.scalar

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
SELECT CASE WHEN ?1 THEN 'true' WHEN NOT ?1 THEN 'false' END AS "c1";

