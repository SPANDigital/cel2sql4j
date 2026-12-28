# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## What This Is

cel2sql4j is a Java library that converts CEL (Common Expression Language) expressions into SQL WHERE clauses. It is a port of the Go library `github.com/spandigital/cel2sql/v3`. The Go source lives at `/Users/richardwooding/Code/SPAN/cel2sql` and can be used as a reference.

## Build & Test Commands

```bash
./gradlew build              # Full build (compile + test)
./gradlew compileJava        # Compile only
./gradlew test               # Run all tests
./gradlew test --rerun       # Force re-run (skip cache)

# Run a single test class
./gradlew test --tests "com.spandigital.cel2sql.Cel2SqlBasicTest"

# Run a single test method (use the display name or method name)
./gradlew test --tests "com.spandigital.cel2sql.Cel2SqlBasicTest.testBasicPostgres"
```

Gradle 8.12, Java 17 source/target (runs on any JDK 17+).

## Architecture

### Public API (`Cel2Sql.java`)

Three entry points, each with varargs-Consumer and pre-built-options overloads:
- `convert(ast, ...)` — inline literals in the SQL string
- `convertParameterized(ast, ...)` — placeholders + extracted parameter list
- `analyzeQuery(ast, ...)` — SQL + dialect-specific index recommendations

All default to PostgreSQL when no dialect is specified.

### Core Conversion (`Converter.java`)

Single-pass AST visitor (~1600 lines). Walks `CelExpr` nodes via `visit()` dispatch on `expr.getKind()` (CALL, COMPREHENSION, CONSTANT, IDENT, LIST, SELECT, STRUCT, MAP). Key internal concerns:

- **Operator precedence** — static `PRECEDENCE_MAP` drives parenthesization decisions
- **Parameterization** — booleans and nulls are always inlined (never parameterized) for query plan optimization
- **Double literals** — `DoubleLiterals.format` writes the suite's SPEC.md "Double literals" form (shortest digits; positional from 1e-4 to below 1e15, else `1e16`/`9.999e-5`); never `Double.toString`, which is not shortest before JDK 19 and gives `4.9E-324`
- **Depth/length guards** — `maxDepth` (default 100) and `maxOutputLength` (default 50000) prevent runaway queries
- **`SqlWriter` callback pattern** — dialect methods receive `SqlWriter` lambdas (closures that append to the shared `StringBuilder`) instead of pre-rendered strings, so dialect code controls output ordering

### Dialect System

`Dialect` interface (~35 methods) organized by: literals, operators, type casting, arrays, JSON, timestamps, string functions, comprehensions, structs, validation, regex, capabilities.

Each dialect package contains:
- `XxxDialect.java` — implements `Dialect` + `IndexAdvisor`
- `XxxValidation.java` — field name validation, reserved keyword set
- `XxxRegex.java` — RE2 → dialect-native regex conversion with ReDoS protection (except SQLite which doesn't support regex)

Key dialect differences to be aware of:
| Feature | PostgreSQL | MySQL | SQLite | DuckDB | BigQuery | Spark | OpenSearch |
|---|---|---|---|---|---|---|---|
| Param style | `$N` | `?` | `?` | `$N` | `@pN` | `?` | `?` |
| String literal escapes | `'` → `''` | `\` → `\\`, `'` → `''` | `'` → `''` | `'` → `''` | `\` → `\\`, `'` → `\'`, newline → `\n` | `\` → `\\`, `'` → `\'` | `\` → `\\`, `'` → `''` |
| String concat | `\|\|` | `CONCAT()` | `\|\|` | `\|\|` | `\|\|` | `concat()` | `CONCAT()` |
| Array type | native | JSON | JSON | native | native | native (`ARRAY<T>`) | none (literal `IN (…)` lists only) |
| Contains | `POSITION()` | `LOCATE()` | `INSTR()` | `CONTAINS()` | `STRPOS()` | `LOCATE()` | `LOCATE()` |
| Regex | `~` / `~*` | `REGEXP` / `REGEXP_LIKE(x, p, 'i')` | unsupported | `regexp_matches(x, p[, 'i'])` | `REGEXP_CONTAINS()`, `(?i)` kept in the pattern | `RLIKE` (Java regex) | `(x REGEXP '[\\s\\S]*(?:p)[\\s\\S]*') = 1`, `(?i)` kept in the pattern |
| Regex, pattern not a literal | `x ~ p` | `x REGEXP p` | unsupported | `regexp_matches(x, p)` | `REGEXP_CONTAINS(x, p)` | `x RLIKE p` | `(x REGEXP CONCAT('[\\s\\S]*(?:', p, ')[\\s\\S]*')) = 1` |
| List concatenation | `\|\|` | `JSON_MERGE_PRESERVE(a, b)` | throws | `\|\|` | `\|\|` | `\|\|` | throws |
| `reverse()` | `REVERSE` | `REVERSE` | throws | `REVERSE` | `REVERSE` | `REVERSE` | `REVERSE` |
| Substring position (`indexOf`) | `POSITION(n IN h)` | `POSITION` | `INSTR(h, n)` | `POSITION` | `STRPOS(h, n)` | `POSITION` | `POSITION` |
| Comprehension element | `x` (`UNNEST(..) AS x`) | `x.value` (`JSON_TABLE(..) AS x`) | `x.value` (`json_each(..) AS x`) | `x` (`AS _t(x)`) | `x` | `x` (the lambda's parameter, `x -> p`) | none: `exists()` only, as `field = v`, `(OR of literals)` or `nested(list.f, list) = v` |
| Comprehension over a JSON array | `jsonb_array_elements_text(a)` | `JSON_TABLE(a, ..)` | `json_each(a)` | `UNNEST(CAST(a AS VARCHAR[]))` | `UNNEST(JSON_VALUE_ARRAY(a))` | `from_json(a, 'ARRAY<STRING>')`, the list of `exists(L, x -> p)` | the field itself (`product.tags = 'a'`) |
| JSON number | `(v)::numeric` | `(v) + 0` | `(v) + 0` | `(v)::DOUBLE` | `CAST(v AS FLOAT64)` | `(v) + 0` | `(v)` |
| `split()` | `regexp_split_to_array(s, '***=' \|\| d)` | throws | throws | `STRING_SPLIT` | `SPLIT` | `split` | throws |
| `split(d, n)`, n ≥ 2 (`A` the split) | `CASE WHEN CARDINALITY(A) > n THEN (A)[1:n-1] \|\| ARRAY_TO_STRING((A)[n:], d) ELSE A END` | throws | throws | `CASE … A[1:n-1] \|\| [array_to_string(A[n:], d)] …` | `CASE … ARRAY_CONCAT(ARRAY_SLICE(A, 0, n-2), [ARRAY_TO_STRING(ARRAY_SLICE(A, n-1, -1), d)]) …` | `split(s, d, n)` | throws |
| Array length (`size()` of a `map()`/`filter()`) | `COALESCE(ARRAY_LENGTH(a, 1), 0)` | `COALESCE(JSON_LENGTH(a), 0)` | `COALESCE(json_array_length(a), 0)` | `COALESCE(array_length(a), 0)` | `ARRAY_LENGTH(a)` (no NULL arrays; 0 for empty) | `COALESCE(size(a), 0)` | throws |
| Length of a list column (`writeListColumnLength`; no `COALESCE`, NULL for a NULL list) | `CARDINALITY(a)` | `JSON_LENGTH(a)` | `json_array_length(a)` | `array_length(a)` | `ARRAY_LENGTH(a)` | `size(a)` | throws |
| `x != v`, `x` a column or element (`writeNullSafeNotEquals`) | `x IS DISTINCT FROM v` | `NOT (x <=> v)` | `x IS NOT v` | `IS DISTINCT FROM` | `IS DISTINCT FROM` | `NOT (x <=> v)` | `NOT x = v` |
| `x == v` below the top (`writeNullSafeEquals`) | `x IS NOT DISTINCT FROM v` | `x <=> v` | `x IS v` | `IS NOT DISTINCT FROM` | `IS NOT DISTINCT FROM` | `x <=> v` | `x IS NOT NULL AND x = v`, a conditional's condition only |
| `time ± interval` | `x + INTERVAL '1 HOUR'` | `x + INTERVAL 1 HOUR` | `time(x, modifier)` | `x + INTERVAL 1 HOUR` | `TIME_ADD(x, …)`/`TIME_SUB` | `x + INTERVAL 1 HOUR` | `CAST(DATE_ADD(x, …) AS TIME)` |
| Length of a `split()` (`writeSplitLength`; no `COALESCE`, the split of a NULL string is NULL) | `CARDINALITY(regexp_split_to_array(..))` (0 for empty, where `ARRAY_LENGTH(a, 1)` is NULL) | throws | throws | `array_length(STRING_SPLIT(..))` | `ARRAY_LENGTH(SPLIT(..))` | `size(split(..))` | throws |
| Modulo | `MOD(x, y)` | `MOD(x, y)` | `MOD(x, y)` | `MOD(x, y)` | `MOD(x, y)` | `MOD(x, y)` | `MOD(x, y)` |
| Negative interval | `INTERVAL '-30 MINUTE'` | `INTERVAL -30 MINUTE` | a `datetime()` modifier | `INTERVAL (-30) MINUTE` | `INTERVAL -30 MINUTE` | `INTERVAL -30 MINUTE` | `INTERVAL -30 MINUTE` |
| `interval(q, DAY)`, `q` not an integer literal (an expression or bound) | `(q) * INTERVAL '1 DAY'` | `INTERVAL q DAY` | `(q)\|\|' days'` | `INTERVAL (q) DAY` | `INTERVAL q DAY` | `(q) * INTERVAL 1 DAY` | `INTERVAL q DAY` |
| JSON access | `->>` | `->>'$.k'` | `json_extract` | `->>` | `JSON_VALUE` | `get_json_object` | dot path `c.k` |
| Nested JSON access | `c->'a'->>'b'` | `c->>'$.a.b'` | `json_extract(json_extract(c, '$.a'), '$.b')` | `(c->'a'->>'b')` | `JSON_VALUE(JSON_QUERY(c, '$.a'), '$.b')` | nested `get_json_object` | `c.a.b` |
| `int(bool)` | `CAST AS INTEGER` | `CAST AS SIGNED` | `CAST AS INTEGER` | `CAST AS BIGINT` | `CAST AS INT64` | `CAST AS BIGINT` | `CAST AS LONG` |
| `string(bool)` | `CAST AS TEXT` | `CASE WHEN x THEN 'true' WHEN NOT x THEN 'false' END` | same as MySQL | `CAST AS VARCHAR` | `CAST AS STRING` | `CAST AS STRING` | `CAST AS STRING` |
| String length | `LENGTH()` | `CHAR_LENGTH()` | `LENGTH()` | `LENGTH()` | `LENGTH()` | `LENGTH()` | throws (`LENGTH` counts bytes) |
| Bytes length | `LENGTH()` | `LENGTH()` | `LENGTH()` | `octet_length()` | `LENGTH()` | `LENGTH()` | `LENGTH()` |
| Bytes literal as `size()` operand | `'\xc3ab'::bytea` | `X'c3ab'` | `X'c3ab'` | `'\xC3\xAB'::BLOB` | `b"\303\253"` | `X'C3AB'` | throws (no bytes literal) |
| `getDayOfWeek` (0 = Sunday) | `EXTRACT(DOW …)` | `DAYOFWEEK(x) - 1` | `strftime('%w')` | `EXTRACT(DOW …)` | `(EXTRACT(DAYOFWEEK …) - 1)` | `(dayofweek(x) - 1)` | `DAYOFWEEK(x) - 1` |
| `getDayOfYear` (from 0) | `EXTRACT(DOY …) - 1` | `DAYOFYEAR(x) - 1` | `strftime('%j') - 1` | `EXTRACT(DOY …) - 1` | `EXTRACT(DAYOFYEAR …) - 1` | `EXTRACT(DOY …) - 1` | `DAYOFYEAR(x) - 1` |
| `getSeconds` (whole) | `FLOOR(EXTRACT(SECOND …))` | `EXTRACT(SECOND …)` | `strftime('%S')` | `EXTRACT(SECOND …)` | `EXTRACT(SECOND …)` | `second(x)` | `EXTRACT(SECOND …)` |
| `getMilliseconds` (0–999) | `FLOOR(EXTRACT(MILLISECONDS …)) % 1000` | `EXTRACT(MICROSECOND …) DIV 1000` | `substr(strftime('%f'), 4)` | `EXTRACT(MILLISECONDS …) % 1000` | `EXTRACT(MILLISECOND …)` | throws | `FLOOR(MICROSECOND(x) / 1000)` |
| Accessor with a zone | `AT TIME ZONE` | `CONVERT_TZ(x, '+00:00', tz)` | throws | `AT TIME ZONE` | `AT TIME ZONE` | `AT TIME ZONE` | throws |
| Index advisor | yes | yes | yes | yes | yes | n/a (storage-specific) | n/a (OpenSearch indexes every field) |

Every value that ends up inside quotes in the SQL text — string constants, `LIKE` patterns, regex patterns, format strings, JSON key names — must go through the dialect's `writeStringLiteral` (or its `escapeStringLiteral` helper), never through hand-written quote doubling. On MySQL, BigQuery and Spark a backslash is an escape character inside a quoted string, so a value ending in `\` would otherwise swallow the closing quote. Regex patterns and format strings are inlined in parameterized mode too.

Type-dependent conversions go through dialect hooks with a default, chosen in `Converter` by the checked CEL type of the argument: `writeBoolToIntCast` (PostgreSQL cannot cast boolean to `BIGINT`), `writeBoolToStringCast` (MySQL and SQLite have no boolean type, so a cast gives `'1'`), `writeStringLength` (MySQL's `LENGTH` counts bytes) and `writeBytesLength` (DuckDB has no `LENGTH` for a `BLOB`, so `octet_length`). Use `dialect.writeStringLength` wherever a string's length is emitted, never a literal `LENGTH(`. A bytes literal is written with `writeBytesLiteral`, which may be untyped (`'\x…'` on PostgreSQL and DuckDB is text unless a comparison with a bytes value types it), except where nothing else gives it a type, which today is only the direct operand of `size()`: there it is `writeTypedBytesLiteral` (`'\x…'::bytea` on PostgreSQL, `'\xHH\xHH'::BLOB` on DuckDB, the plain literal elsewhere). In parameterized mode a bytes literal is always a bound `byte[]`. `writeExtract` receives the time zone writer or null: a dialect that cannot convert between zones must throw, not ignore it.

Timestamp accessors follow the CEL language definition, not the SQL field of the same name: `getMonth`, `getDayOfMonth` and `getDayOfYear` count from 0, `getDate` from 1, `getDayOfWeek` has 0 for Sunday, `getSeconds` is a whole number and `getMilliseconds` is 0–999. `Dialect.writeExtract` documents the exact value each part must have; `Converter` appends ` - 1` for the three zero-based accessors. An accessor that is an operand of `+ - * / %` or unary minus is parenthesized if, and only if, its SQL is more than one term: the ` - 1` was appended, or the dialect's `isCompoundExtract(part)` says its form has an operator at its top level (`DAYOFWEEK(x) - 1`, `… % 1000`, `… DIV 1000`). A one-term form (`EXTRACT(DOW FROM x)`, `FLOOR(…)`, `CAST(… AS INTEGER)`) or one already in parentheses (BigQuery and Spark `getDayOfWeek`) gets none; a dialect that changes a form's shape must update `isCompoundExtract`. `string(bool)` on MySQL and SQLite must give NULL for NULL: only a boolean literal takes the `ELSE 'false'` form.

JSON columns from a schema: in `product.metadata.brand`, `product.metadata` is the column (written as it is) and `brand` is the first key. `shouldUseJSONPath(expr)` is true only for a step *into* JSON (its operand is the JSON column or a value inside it), never for the column itself. A select chain is written by `Dialect.writeJSONPathAccess` with all its keys at once; only the last step may be a text extraction. The default chains `writeJSONFieldAccess`; MySQL overrides it with one path (`->` is allowed only after a column) and DuckDB parenthesizes a chain of two or more steps (DuckDB 2.0 reads `a->'k'->>'j' = 'v'` as `a->('k'->>('j' = 'v'))`). On DuckDB before 2.0 `->`/`->>` bind more loosely than any operator to their left (`age > 30 AND page->>'title' = 'test'`, `'test' = page->>'title'` are misread), so an access that is an operand of a comparison (`=`, `!=`, `<`…, `IS NULL/TRUE`, `IN`, `= ANY`) goes through `Converter.visitComparisonOperand`, which calls `Dialect.writeJSONComparisonOperand` (DuckDB parenthesizes a single-step access; the default is `writeJSONPathAccess`) everywhere except as the left operand of a comparison that is the whole condition or a whole parenthesized group (`Converter.wholeExpr`: the root, the child that `visitMaybeNested` puts in parentheses, and the predicate in the `WHERE` of a comprehension's subquery, `Converter.visitConditionWithElement`). This is the rule of the suite's SPEC.md, "JSON access on DuckDB": `page->>'title' = 'test'` and `NOT (page->>'title' = 'test')` stay bare, `'test' = (page->>'title')`, `age > 30 AND (page->>'title') = 'test'` and both sides of an `OR` do not. The string that `LIKE` tests in `startsWith`/`endsWith` is such an operand too (`Converter.visitAffixTarget`: DuckDB `NOT (page->>'title') LIKE 'h%'`), and so is the right operand of the `RIGHT(…) = suffix` form of `endsWith`. The element of `in` always takes the comparison-operand form (DuckDB `(page->>'title') = ANY([...])`), and an operand of string concatenation goes through `Dialect.writeJSONConcatOperand` (PostgreSQL parenthesizes the right operand, since `->>` and `||` share a precedence; DuckDB uses its comparison-operand form).

JSON values (suite SPEC.md, "JSON numbers", "Lists on SQLite", "Limits"): a JSON access whose CEL type is numeric, or that meets a number, is written by `Dialect.writeJSONNumber` in comparisons and arithmetic (`Converter.visitNumericOperand`; parenthesized under `*`, `/`, `%`). A list held in JSON (`Converter.isJSONArrayValue`; as a comprehension range also a `dyn` value reached through a JSON column, `Converter.isJSONArrayRange`) is the source of a comprehension through `Dialect.writeJSONArrayComprehensionSource` and its `size()` is `writeJSONArrayLength`. The range is read as JSON (`->`; as text on MySQL, `Dialect.readsJSONArrayComprehensionRangeAsText`). Its elements are text unless the comprehension reads a field of its element (`Converter.jsonElementsOf`): then they are JSON values (the `asText=false` overload of `writeJSONArrayComprehensionSource`), the variable is in `Converter.jsonElementVars`, and a field or `has()` under it is a JSON access with the element in place of the column. A reference to a comprehension's element is written by `Dialect.writeComprehensionElement` (`Converter.iterVars` tracks the variables in scope); MySQL and SQLite name the table-function row (`x.value`). When `Dialect.writesComprehensionRangeAsDerivedTable()` (MySQL), a `map()`/`filter()` that is the range of another comprehension is a derived table `(SELECT … AS value FROM …) AS y`. At most three comprehensions nest (`MAX_COMPREHENSION_DEPTH`). `has()` of a nested JSON key is `Dialect.writeJSONExtractPath(w, isJSONB, …)`: `jsonb_extract_path(...) IS NOT NULL` on a PostgreSQL `jsonb` value (the `_text` form is NULL for JSON null) and a chain of `->` on a `json` one. startsWith with a non-literal prefix is `Dialect.writeStartsWithExpression` (LIKE with the prefix escaped by `writeEscapedLikePrefix`); string positions use `writeStringPosition`, reversal `writeReverse`. A start or length of `SUBSTRING` (the operand of `charAt`, both operands of `substring`, the offset of `indexOf` and `lastIndexOf`) goes through `writeSubstringIntArg`: PostgreSQL has `SUBSTRING(text, integer [, integer])` only and no implicit bigint→integer conversion, so it writes an integer literal as it is and casts anything else (a bound `long`, a BIGINT column) with `CAST(x AS INTEGER)`; the other dialects write it unchanged. A `substring()` start that is not a literal is subtracted in the length through `writeSubstringIntSubtrahend` (in parentheses; PostgreSQL's cast already keeps it whole). `indexOf(s, offset)` searches `SUBSTRING(str, offset + 1)` and adds the offset back; a literal offset is folded into the position (`SUBSTRING(str, 4)` for 3), as a literal start of `substring()` is. `lastIndexOf(s, offset)` searches `SUBSTRING(str, 1, offset + LENGTH(s))` and first tests `LENGTH(str) > offset`. For both, a literal negative offset is refused (`INVALID_ARGUMENTS`).

OpenSearch (`dialect/opensearch/`, from Go's `dialect/opensearch`): MySQL-flavoured SQL for the SQL plugin, with no arrays, no JSON functions and no subquery as a value. The SQL must run on the plugin's *current* engine (suite SPEC.md, "OpenSearch", settled on OpenSearch 3.5.0); `IS TRUE`/`IS FALSE`, `nested(path, condition)` and PartiQL `EXISTS` run on the legacy engine only. Each rule is a `Dialect` hook whose default leaves the other dialects unchanged:
- `writeConstantCondition`: `1 = 1`/`1 = 0` for a constant condition (`WHERE false` selects every row on the plugin).
- `writeBooleanFieldPredicate` (a boolean column used as a predicate, `Converter.visitPredicate`; OpenSearch `x = true`) and `writeBoolComparison` (`x == true/false`, default `IS [NOT] TRUE/FALSE`; OpenSearch `x = true`, `NOT x = true`).
- `pushesNegationDown()`: `NOT c` is a `must_not` query that selects documents whose field is missing, so `Converter.visitNegated` pushes `!` to the leaves: De Morgan (a disjunction that is an operand of `AND` is parenthesized; `Converter.andOperands`), the inverse comparison operator (the same node rebuilt with `CelExpr.ofCall`, so types are kept), `!(x in [a, b])` as `x != a AND x != b`, `!b` as `b = false`, and the negated forms `writeNegatedContains`, `writeStartsWith/EndsWith(negated)`, `writeNegatedRegexMatch[Expression]`; any other operand of `!` throws.
- `existsAsFieldPredicate()` (`Converter.writeExistsAsFieldPredicate`): only `exists()`, as one comparison of the element (field on the left, mirrored if needed) on a list of scalars, the `OR` of the predicate with each element substituted (`substituteIdent`) over a list literal, or `writeNestedField` (`nested(list.f, list)`) over a list of objects. Scalar vs object comes from the CEL element type (struct/map = object, primitive = scalar), then the schema (`elementType` json/jsonb/nested or a nested schema), else the predicate's shape. `all()`, `exists_one()`, `map()`, `filter()`, nested comprehensions and any other predicate throw.
- `supportsJSONKeyPresence()` false: `has()` on an operand typed map or `dyn`, and `"k" in map`, throw (OpenSearch does not index a JSON null).
- `affixMatchUsesLike()` false: `startsWith`/`endsWith` go to `writeStartsWith`/`writeEndsWith` (`LOCATE(p, s) = 1`, `LOCATE(REVERSE(q), REVERSE(s)) = 1`), the literal affix inlined through `writeStringLiteral` (`LIKE` ignores case there).
- `writeStringLength` throws (`LENGTH` counts bytes), so `size(string)` and `lastIndexOf` are refused; `writeSubstringIntArg` casts a non-literal bound `CAST(x AS INT)`, and `castsIndexOfOffsetSum()` casts the `indexOf` offset in the `CASE` sum too.
- `writeUnaryMinus` is `0 - x`, and `isCompoundUnaryMinus()` parenthesizes it as an operand of arithmetic or unary minus (`Converter.isCompoundUnaryMinusIn`).
- `writeRegexMatch` wraps the pattern in `[\s\S]*(?:p)[\s\S]*` (`REGEXP` is `Pattern.matches`), a column pattern via `CONCAT`.

`writeArrayMembership` accepts only a single parenthesised literal list. Every feature it cannot express throws `ConversionException("Unsupported dialect feature", …)`. `opensearch/OpenSearchTypeProvider` builds `Schema`s from `GET /<index>/_mapping` JSON (read by the package-private `opensearch/Json`, since the library has no JSON dependency) and is a cel-java `CelTypeProvider`: object fields are structs named by path (`products.dims`; an index name may hold dots, so `findSchema` takes the longest registered index name), nested fields lists of them.

The conformance rows checks run on OpenSearch when `CEL2SQL4J_OPENSEARCH_URL` names a node or `CEL2SQL4J_TEST_OPENSEARCH=1` starts `opensearchproject/opensearch:3.5.0` (`integration/OpenSearchEngine`, which fails a query whose `_explain` has no `root`, i.e. runs on the legacy engine); `OpenSearchFormsIntegrationTest` checks forms the suite does not reach against DuckDB.

Regex: `convertRegex` strips a leading `(?i)` and reports `caseInsensitive`; `writeRegexMatch` must make the match ignore case (PostgreSQL `~*`, MySQL `REGEXP_LIKE(x, p, 'i')` because `REGEXP` follows the column's collation, DuckDB `regexp_matches(x, p, 'i')`, BigQuery puts `(?i)` back, Spark keeps it in the pattern). A pattern that is not a literal goes to `Dialect.writeRegexMatchExpression` unchanged (default PostgreSQL's `~`). List `+` goes through `Dialect.writeListConcat` (default `||`; MySQL `JSON_MERGE_PRESERVE`, because `||` is logical OR there; SQLite throws `Unsupported operation`, since `||` joins JSON text).

Constant conditions (suite SPEC.md, "Empty lists", "OpenSearch" > "Constant conditions"): `Converter.constantCondition` is the value of a boolean literal, `x in []` (false), and `exists()`/`exists_one()` (false) or `all()` (true) over `[]`. Where it is a condition (`visitPredicate`: the root, operands of `AND`/`OR`/`NOT` via `visitPredicateOperand`, the condition of a conditional or a comprehension predicate) it goes to `Dialect.writeConstantCondition` (default `TRUE`/`FALSE`; OpenSearch `1 = 1`/`1 = 0`, as the plugin drops a literal condition), and `writeNegated` writes the other constant. Anywhere else (`visitCallIn`, `visitComprehension`) the empty-list forms are the literal `FALSE`/`TRUE`, so no `ARRAY[]` reaches PostgreSQL. A JSON value as the element of `in` (`Converter.isJSONValueElement`: a field or string-keyed index of a JSON column or variable) goes through `Dialect.writeJSONValueMembership` (a list not held in JSON) or `writeJSONValueInJSONArray` (a list held in JSON; `jsonFunc` null for a nested JSON list); both default to the plain hooks, and MySQL writes `v MEMBER OF(list)`, which is NULL for a missing key where `JSON_OVERLAPS(JSON_ARRAY(v), …)` is false (SPEC.md, "A JSON value in a list"). A column keeps `JSON_OVERLAPS`.

Missing keys and JSON null (suite SPEC.md, "Missing keys and JSON null"): the converter tracks which conditions are *at the top* (`Converter.topExprs`, by expression id: the root, operands of `AND`/`OR` that are, the argument of `@not_strictly_false`, and the predicate after a comprehension subquery's `WHERE`; `visitConditionWithElement(..., top=false)` for the `NOT (...)` of `all()`); only there do FALSE and NULL select the same rows. Away from the top: membership in a list read from a JSON key (`isJSONKeyList`: a step into JSON, not a JSON column itself) is `CASE WHEN <list> IS NOT NULL THEN ... END` (`writeJSONListGuarded`, `writeJSONKeyListGuard`, the list written as a comparison operand so DuckDB parenthesizes it, as `IS NOT NULL` binds more tightly than `->`), with `<value> IS NOT NULL AND` first for a JSON value, unless `Dialect.jsonArrayMembershipIsNullSafe()` (MySQL); `x in []` of a JSON value is `CASE WHEN x IS NOT NULL THEN FALSE END` (`conditionConstant` does not take it as a constant there; a pushed-down negation writes `x IS NOT NULL` and throws for a `dyn` value). `exists()` and `all()` go through `writeExistsOrAll`: `all()` over a JSON-key list is guarded everywhere, `exists()` away from the top; over a list of objects whose predicate reads a field of the element (`jsonElementsOf`), `exists()` away from the top is `TRUE IN (SELECT p FROM <source>)` and `all()` always `FALSE NOT IN (SELECT p FROM <source>)` (`visitSelectedPredicate`: not at the top, not a whole condition); as the operand of `NOT` (`notOperands`) a guarded or `IN` form is parenthesized. Where `Dialect.anyOfSubqueryNeedsTruthTest()` (MySQL: 8.0/8.4 make a semijoin of an `IN` subquery over `JSON_TABLE` that is a conjunct once `NOT` is pushed through, and lose the correlation) the `IN` form is `(<form>) = TRUE` except `FALSE NOT IN` at the top (`topExprs`), `TRUE IN` as the operand of a `NOT` at the top (`topNotOperands`), and inside the guard; so `!(!items.exists(...))` is `NOT NOT ((TRUE IN (...)) = TRUE)`. A `dyn` JSON value (`isDynJSONValue`: a field of a JSON column or of a JSON element whose CEL type is `dyn`; not a value of a `map<K,V>` variable) compared by `==` or `in` away from the top, or by `!=` anywhere, is `CASE WHEN <JSON null test> THEN FALSE|TRUE ELSE <comparison> END` (`writeJSONNullGuarded`, `Dialect.writeJSONNullTest(w, writeBase, path, isJSONB)`; the default throws, so OpenSearch refuses). A JSON value sought in a list of numbers not held in JSON is a JSON number (`isJSONNumberElement`). `writeJSONArrayLength` has no `COALESCE` (the `isJSONB` overload: PostgreSQL `json_array_length` for a `json` value); `size()` of a `dyn` JSON value is taken to be a JSON list's length (`callSize`), never a string length. `isEmptyListValue` is true for `[]` and `map()`/`filter()` of it.

Conditionals (suite SPEC.md, "Conditionals"): `c ? a : b` is `CASE c WHEN TRUE THEN a WHEN FALSE THEN b END` on every dialect (`visitCallConditional`), NULL where `c` is; `c` is written by `visitPredicate` below the top and not as a whole expression, so a dyn `==` is tested for JSON null, DuckDB parenthesizes a JSON access and MySQL compares an any-of with `TRUE`. `string(bool)` keeps `CASE WHEN x THEN 'true' WHEN NOT x THEN 'false' END`. On OpenSearch `Converter.valueDepth` counts the conditionals and comparison/arithmetic operands being written (`visitComparisonOperand`, `visitNumericOperand`); `writeExistsAsFieldPredicate` throws for an `exists()` over a list held in a field there, which has no value in the plugin's script (an `exists()` over a list literal is an `OR` of conditions and is kept).

SQL date and time types (suite SPEC.md, "The `sql-datetime` environment"; `sqltypes/SqlTypes`, the counterpart of Go's `sqltypes`): `SqlTypes.DATE`/`TIME`/`DATETIME`/`INTERVAL`/`DATE_PART` are cel-java `OpaqueType`s, and `SqlTypes.library()` (a `CelCompilerLibrary`) declares `YEAR`…`SECOND`, `date(s)`, `time(s)`, `datetime(s)`, `datetime(d, t)`, `timestamp(dt, tz)`, `interval(n, part)`, `current_date()`, `current_datetime(tz)`, `+`/`-` of each date/time type and an interval, ordering between two values of one type, and the accessors. The converter recognises them by checked type (`SqlTypes.dateTimeTypeName`, `isInterval`; a struct type of the same name counts too): `interval()` goes to the existing `Dialect.writeInterval` (the unit must be an ident in `SqlTypes.DATE_PARTS`; a date part anywhere else is refused in `visitIdent`); date/time ± interval to `Dialect.writeDateIntervalArithmetic` (default infix, as the suite expects; SQLite `date|time|datetime(v, modifier)`, OpenSearch `DATE_ADD`/`DATE_SUB` via `writeTimestampArithmetic`); the constructors to `Dialect.writeSqlTypeFunction` (default PostgreSQL's forms; `date(s)` is `DATE(s)` everywhere, as the suite expects); accessors to the timestamp accessor path (`writeExtract`, no zone). A function of those names not declared by the library (result type not a SQL type) is still refused. `DialectSemanticsIntegrationTest.sqlDateTimeTypes` runs the forms the suite does not cover on PostgreSQL, MySQL, SQLite and DuckDB.

NULL columns, NULL list columns, comparisons with true and false (suite SPEC.md, sections of those names; v0.16.0). Each is decided from the checked CEL type first, then the schema and `withJsonVariables`:
- A *column* (`Converter.isNullableColumn`) is an identifier that is not a comprehension's element or a JSON variable and has a scalar CEL type, or a select chain of struct-typed operands down to such a variable (`product.name`) that is not a JSON path; an *element* is a comprehension variable that is not in `jsonElementVars` (a list of scalars, `dyn` included). When one operand of `==`/`!=` is either and the other a non-null, non-bool literal or another such value (`nullSafeOperands`), `!=` goes to `Dialect.writeNullSafeNotEquals` everywhere and `==` to `writeNullSafeEquals` below the top (`topExprs`), or, where `nullSafeEqualsInConditionalOnly()` (OpenSearch), only as a conditional's condition (`conditionalConditions`). `in` a literal list below the top is `CASE WHEN x IS NULL THEN FALSE ELSE <membership> END` unless `literalListMembershipIsNullSafe()` (MySQL, OpenSearch). On OpenSearch the pushed-down `!(x in [a, b])` of a column is `NOT x = a AND NOT x = b`.
- A *native list column* (`isNativeListColumn`) is a list-typed identifier or struct field that no schema marks JSON. `size()` of one is `Dialect.writeListColumnLength`; `isNullableList` (it, where `listColumnsCanBeNull()`, false on BigQuery, or a JSON-key list) guards `all()` everywhere and `exists()`/`exists_one()` away from the top with `writeNullableListGuard`; membership away from the top is guarded where `listColumnMembershipNeedsGuard()` (SQLite, DuckDB). OpenSearch refuses `!` of `exists()` over one.
- A *condition expression* (`isConditionExpression`: a bool-typed call other than an index, or a comprehension) compared with a boolean literal is `Dialect.writeConditionBoolComparison`, `(e) != TRUE` everywhere and `(e) = TRUE` below the top, `e` a whole expression and a comparison operand (`visitWhole`, `valueDepth`); a boolean column keeps `writeBoolComparison`.
- `exists_one()` over a list of objects (`jsonElementsOf`) is `(SELECT CASE WHEN COUNT(*) = COUNT(p) THEN COUNT(CASE WHEN p THEN 1 END) = 1 END FROM …)`, `p` written twice by `visitSelectedPredicate`. Membership in a JSON-key list inside its guard is `COALESCE(<form>, FALSE)` where `jsonArrayMembershipNeedsCoalesce()` (PostgreSQL, BigQuery, Spark; Spark's `array_contains` is no longer `jsonArrayMembershipIsNullSafe`). An integer literal branch of a conditional next to a non-literal one goes through `writeConditionalIntLiteral` (OpenSearch `CAST(n AS LONG)`).

Suite v0.17.0 (SPEC.md, "Rewriting regular expressions", "has() on BigQuery and Spark", "double()", "Joining a list", "Splitting a string", "Timestamp literals", "Computed list indexes"): a regex pattern is passed as written, `(?:` included, on every dialect; only PostgreSQL rewrites, in `PostgresRegex.rewriteClassEscapes`, a scanner that copies other escapes, bracket expressions (a `]` first and `[:class:]` are members) and `\Q…\E` unchanged and rewrites `\d \D \w \W \s \S \b \B` elsewhere (`\B` is `\Y`). `RegexSafety`'s nested-quantifier check does not take the `?` right after a group's `(` for a quantifier, so `(?:ab)+` converts and `(?:a+)+` is refused. `has()` of a JSON key is `JSON_QUERY(x, '$.a.b') IS NOT NULL` on BigQuery and `array_contains(json_object_keys(x), 'k')` (`json_object_keys(get_json_object(x, '$.a'))` for a path) on Spark, through their `writeJSONExistence`/`writeJSONExtractPath`, so a JSON null is present. MySQL's `double` type name is `DOUBLE`, and its `writeJoin` throws. `Dialect.splitDelimiterIsRegex()` (Spark true): `Converter.callSplit` quotes a literal delimiter with `Converter.quoteJavaRegex` (inline and bound alike) and refuses one that is not a literal (unsupported dialect feature). `timestamp(s)` of a string literal goes to `Dialect.writeTimestampLiteralCast(w, literal, writeExpr)` (default `writeTimestampCast`): by `SqlEmitters.timestampFractionDigits` (trailing zeros not counted) MySQL writes `CAST(s AS DATETIME(6))` for a fraction and SQLite `strftime('%Y-%m-%d %H:%M:%f', s)` for one to three digits and throws for more. SQLite's computed list index is `'$[' || (i) || ']'`. `RegexSafety.maskLiterals` replaces each bracket expression, escape (with the braces of `\p{..}`/`\x{..}`) and `\Q…\E` by one `x`; `checkReDoS` and each dialect's lookahead/lookbehind/named-group/inline-flag checks read the masked pattern, so `([)*a]+)+b` is refused and `[(?=]x` converts. `RegexSafety.hasQuantifiedAlternation` keeps a stack over the masked pattern: a group holding a `|` at its own level, or a nested group that does, followed by `*`, `+`, `{n,}` or `{n,m}` (`unboundedRepeatAt`) is refused, so `(a|(?:aa))+b` and `(x(a|aa))+b` are; `{n}` and `?` are bounded and pass. SQLite's `writeTimestampArithmetic` and `writeDateIntervalArithmetic` share `writeModified`: `datetime(x, m)`, but `strftime('%Y-%m-%d %H:%M:%f', x, m)` when `x` is itself one `strftime('%Y-%m-%d %H:%M:%f', …)` call (a literal with a fraction, or arithmetic on one), so the fraction survives.

split() with a limit (suite SPEC.md, "Splitting a string"; `Converter.callSplit`): the limit must be an integer literal (else `UNSUPPORTED_EXPRESSION`) and is written as a number, never bound. A negative limit is `writeSplit`; 0 and 1 are written by the converter as `CASE WHEN s IS NOT NULL THEN <writeEmptyTypedArray(text) | writeArrayLiteralOpen s writeArrayLiteralClose> END` after a dry `writeSplit` into a scratch builder, so a dialect without split refuses them too; 2 or more is `Dialect.writeSplitWithLimit`, whose form keeps the rest of the string in the last piece and calls `writeDelim` each time the delimiter is written (bound five times on PostgreSQL, DuckDB and BigQuery).

Suite v0.18.0 (SPEC.md, "Timestamp comparisons on SQLite", "Durations", "Regular expression safety"): where `Dialect.comparesTimestampsByValue()` (SQLite true), `Converter.markTimestampComparisonOperands` marks both operands of a comparison (`==`, `!=`, `<`, `<=`, `>`, `>=`) of two timestamps, and `visit` writes a marked operand through `Dialect.writeTimestampComparisonOperand(w, TimestampOperand)` (`Converter.writeTimestampComparisonOperand` normalizes from the top down: `x ± d` gives a `TimestampMove` (`timestampMoveBase`, `timestampMove`) and an identity cast `timestamp(ts)` of a timestamp is stepped through (`identityTimestampCastArg`), each step `depth++` and `checkLimits()` as `visit` would, a duration written at its parent's depth; `timestampOperand` gives a `timestamp("…")` literal as its text with a writer of the bare string, `timestamp(x)` of a non-timestamp (a non-literal string, a `dyn` JSON value) as `x` alone, and anything else through `visitKind` at its own depth, so `visit`'s node is not counted twice; the mark is lifted while writing). SQLite writes `julianday(x)`, `julianday('…Z')` as written, `julianday(x, m1, m2, …)` (a `-` move through `negateModifier`), and refuses a literal finer than a millisecond; outside a comparison the `datetime()`/`strftime()` forms remain. `writeDuration`: MySQL writes `MILLISECOND` as `n*1000 MICROSECOND`; SQLite writes `MILLISECOND`/`MICROSECOND` as seconds with the fewest fraction digits (`'+0.1 seconds'`); outside a comparison SQLite's `writeTimestampArithmetic` is always `strftime('%Y-%m-%d %H:%M:%f', x, m)` (suite v0.19.0, below); `writeModified` serves `writeDateIntervalArithmetic` only (`date()`/`time()`/`datetime()` of `sql-datetime` values). Regex: `RegexSafety.checkReDoS(p, braces, SetMode)`; `SetMode.NESTED` (MySQL, Spark, OpenSearch) refuses a bracket expression holding an unescaped `[` (POSIX classes too) or `&&` (rule 8); every dialect ends with `checkCompilesAsRe2` (rule 9): a backslash and `1`–`9` anywhere is refused, then `Re2Syntax.error`, a port of Go's `regexp/syntax` checks (by way of pycel2sql's `_re2.py`), decides. DuckDB and BigQuery no longer compile with `java.util.regex`; MySQL, Spark and OpenSearch still do as well. `checkInlineFlags` refuses every flag but `i`.

Suite v0.19.0 (SPEC.md, "Comprehensions on Spark", "Durations", "Timestamp literals"): where `Dialect.writesComprehensionsAsHigherOrderFunctions()` (Spark true), `visitComprehension` goes to `Converter.writeHigherOrderComprehension` through `Dialect.writeHigherOrderFunction(w, fn, writeList, iterVar, writeBody)` (`fn(L, x -> body)`): `exists` (predicate at the top iff the `exists()` is, so away from it `x == v` is null-safe), `forall` (never at the top), `size(filter(L, x -> p)) = 1` for `exists_one()` (list guard away from the top, as `size(NULL)` is -1; over a list of objects whose predicate reads a field, `jsonElementsOf`, `CASE WHEN forall(L, x -> (p) IS NOT NULL) THEN size(filter(...)) = 1 END` everywhere, parenthesized as a `NOT` operand), `transform`, `filter`. `exists`/`forall`/`filter`/`transform` of a NULL array are NULL, so no list guard and no `TRUE IN`/`FALSE NOT IN` forms. `writeHigherOrderFunctionList` writes a JSON array by `Dialect.writeJSONArrayValue` (`from_json(x, 'ARRAY<STRING>')`), anything else (a column, a literal, another comprehension) as itself; `callSize` of a comprehension there is `writeSplitLength` (no `COALESCE`). `callDuration` refuses (unsupported dialect feature) a duration that is not a whole multiple of `Dialect.durationResolutionNanos()` (default 1000, a microsecond; SQLite 1000000, a millisecond), in a comparison or outside one. `callTimestampFromString` writes `timestamp(ts)` of a timestamp as `ts` alone on every dialect; an operator argument (binary or ternary, not `_[_]`, as Go's `isBinaryOrTernaryOperator`) keeps the call's grouping in parentheses, `created_at - (updated_at + INTERVAL '1 HOUR')` (the SQLite comparison path steps through the cast and is unaffected). MySQL `writeTimestampCast` (a value that is not a literal) is `CAST(x AS DATETIME(6))`; a whole-second literal keeps `DATETIME`. `visit` is `depth++`, `checkLimits()` (depth and output length), then `writeTimestampComparisonOperand` or `visitKind`.

Intervals (suite SPEC.md, "Intervals"): `writeInterval` decides by the text of the written quantity, so a bound quantity (`$1`, `?`) counts as an expression. PostgreSQL and Spark write an integer literal (signed) into the interval literal and multiply a one-unit interval by anything else; SQLite writes `'+'||n||' unit'` for an unsigned integer literal and `(q)||' unit'` otherwise, and its `negateModifier` (subtraction) flips the sign of the first form and prefixes `-` to the second, `-(q)||' days'`.

Other rules: the list being indexed is parenthesized when it is an operator expression (`(a || b)[1]`) or its SQL begins with `CASE ` (a split with a limit, `(CASE … END)[2]`, on every dialect), and on a dialect whose `parenthesizesListIndexOperand()` is true (PostgreSQL) when it is anything but a variable or a field (`(ARRAY[1, 2, 3])[1]`, but `string_list[1]`; `Converter.visitListIndexOperand`); a constant list index that is negative or `Long.MAX_VALUE` is rejected (`invalid-arguments`) on every dialect; `matches` is accepted in both the member form and CEL's function form `matches(s, re)`; `%` goes through `Dialect.writeModulo`, `MOD(x, y)` on every dialect (the suite's form; BigQuery has no `%` operator); DuckDB regex is `regexp_matches`, because its `~` must match the whole string before 2.0.

Spark notes: regex passes through unchanged (Spark's engine is `java.util.regex`, same as Java), array length uses `COALESCE(size(arr), 0)` so `size(null)` is 0, `getDayOfWeek` emits `(dayofweek(...) - 1)` to convert Spark's 1=Sunday convention to CEL's 0=Sunday convention, `getSeconds` emits `second(x)` because Spark's `EXTRACT(SECOND ...)` keeps the fraction of a second. Index analysis is intentionally a no-op on Spark — `analyzeQuery` returns an empty recommendations list because indexing on Spark is storage-layer-specific (Delta Z-order vs Iceberg sort vs plain Parquet) and not portable.

### Error Handling

`ConversionException` separates `userMessage` (safe for end users) from `internalDetails` (for logs only) — CWE-209 pattern. Factory methods: `ConversionException.of(userMsg, details)` and `ConversionException.wrap(userMsg, cause)`.

### Schema System

`FieldSchema` (record) and `Schema` describe table columns for JSON/JSONB field detection. Passed via `ConvertOptions.withSchemas()`. When schemas are absent, the converter treats all fields as plain columns.

`ConvertOptions.withJsonVariables(String...)` is an alternative for **flat JSONB columns** — when no nested table schema is available, mark a variable name as a JSONB column and any dot/bracket access on it emits `->>` text-extraction operators (e.g. `context.host` → `context->>'host'`). `withColumnAliases(Map)` rewrites CEL identifier names to differently-named DB columns at emit time (alias values are validated against the dialect's identifier rules). `withParamStartIndex(int)` shifts the placeholder counter so a generated CEL fragment can be embedded in a larger pre-parameterized query.

### Differences from upstream `cel2sql` (Go)

- **No name-based numeric cast heuristic.** Upstream removed (in v3.7.1) a heuristic that auto-cast identifiers like `score`, `value`, `count` to `numeric`. cel2sql4j has never had that heuristic — explicit `int(x)`/`double(x)` casts are required.
- **Single `ConversionException` instead of 16 sentinel errors.** Upstream exports `ErrUnsupportedExpression`, `ErrInvalidFieldName`, etc. for `errors.Is`. The Java port uses one exception class with `userMessage` (safe for end users) and `internalDetails` (for logs) — CWE-209 pattern.
- **No JDBC schema loaders.** Upstream ships per-dialect `*/provider.go` packages that introspect a live JDBC connection to build `Schema` objects. cel2sql4j users construct `Schema` directly from application metadata. The exception is OpenSearch: `OpenSearchTypeProvider` builds schemas from mapping JSON the caller fetches (Go's provider calls the OpenSearch client itself).
- **`format()` is dialect-restricted.** PostgreSQL/BigQuery use `FORMAT()`; SQLite/DuckDB use `printf()`; MySQL throws — it has no portable printf-style equivalent. Only `%s`, `%d`, `%f` are accepted.

## Test Patterns

Tests use JUnit 5 parameterized tests with `@MethodSource` providing `Stream<Arguments>`. The `CelHelper` utility class provides a `standardCompiler()` pre-loaded with common variable declarations (name:string, age:int, adult:bool, etc.) and `compile(celExpr)` to get a checked AST.

To add a new test case, add an `Arguments.of(testName, celExpression, expectedSql)` entry to the relevant `*Tests` method source stream.

## Conformance Suite

`conformance/` holds a pinned, verbatim copy of the shared suite
[cel2sql-conformance](https://github.com/SPANDigital/cel2sql-conformance) (`cases/`, `environments.yaml`,
`fixtures/`; the ref is in `conformance/VERSION`). Its `SPEC.md` is normative. The runner lives in
`src/test/java/com/spandigital/cel2sql/conformance/` (`Suite`, `Environments`, `Capabilities`,
`ConformanceRunner`, `ConformanceTest`) and `src/integrationTest/.../integration/ConformanceRowsIntegrationTest.java`.

- **Never edit the copied files.** Change cases in the suite's repository, then run
  `scripts/sync-conformance.sh <tag-or-commit>`. CI re-syncs and fails if the copy differs.
- **`conformance/gaps.yaml` is this repository's**: one entry per case this library fails, with
  `dialects` when it is not all of them and a `reason` quoting the observed SQL or database error.
  One case on one dialect is one unit (text, parameters and rows together).
- **An unlisted failure fails the build, and so does a listed case that passes** ("stale gap").
  When a change fixes a gap, remove its entry in the same change. Do not add an entry to make a
  regression pass.
- **Text checks run in `./gradlew test`, rows checks in `./gradlew integrationTest`.** A gap whose
  text matches but whose rows differ can only be confirmed, or found stale, by `integrationTest`.
- **Capabilities are probed.** `Capabilities.CLAIMED` lists what the library can do; `ConformanceTest`
  fails if a probe disagrees with the list. A missing capability or dialect is a skip, not a gap.
- A new SQL behaviour is tested by adding a case to the suite first, not only a test here.

## CI/CD

### CI (`ci.yml`)

Runs on push to `main` and on PRs targeting `main`:
- **Build matrix** — Java 17 and 21 (Temurin), runs `./gradlew build` (compile + unit tests)
- **Integration tests** — runs after build succeeds, executes `./gradlew integrationTest` with PostgreSQL and MySQL via Testcontainers (Docker required on runner)
- **Conformance** — the suite's text checks are part of the build job and its rows checks part of the integration job; both write the per-dialect summary to the job summary. A third job re-runs `scripts/sync-conformance.sh` and fails if `conformance/` is not the suite at `conformance/VERSION`
- Test results uploaded as artifacts (14-day retention)

### Release (`release.yml`)

Triggered by pushing a tag matching `v*` (e.g. `v0.1.0`, `v1.0.0-rc1`):
1. Validates tag format (`vX.Y.Z` or `vX.Y.Z-qualifier`)
2. Runs unit tests
3. Publishes to Maven Central via `com.vanniktech.maven.publish` plugin (`publishAndReleaseToMavenCentral`)
4. Creates a GitHub Release with auto-generated release notes (tags with qualifier are marked as prerelease)

Version is derived from the tag — the `v` prefix is stripped and passed as `ORG_GRADLE_PROJECT_VERSION_NAME`.

### Cutting a Release

```bash
git tag -a v0.2.0 -m "Release v0.2.0 - description"
git push origin v0.2.0
gh run watch   # monitor the release workflow
```

### Required Secrets (org-level)

| Secret | Purpose |
|---|---|
| `MAVEN_CENTRAL_USERNAME` | Sonatype Central Portal token username |
| `MAVEN_CENTRAL_PASSWORD` | Sonatype Central Portal token password |
| `GPG_SIGNING_KEY` | ASCII-armored GPG private key (RSA, not Ed25519 — Gradle's Bouncy Castle doesn't support newer key types) |
| `GPG_SIGNING_PASSWORD` | Passphrase for the GPG key |

## CEL Java API Essentials

The Java CEL library (`dev.cel`) differs from Go's `cel-go`:
- `CelExpr.getKind()` returns a `Kind` enum, not a protobuf oneof
- `ast.getType(expr.id())` returns `Optional<CelType>`
- Comprehension macros require `CelStandardMacro.STANDARD_MACROS` on the compiler builder
- `CelConstant.getKind()` returns a Kind enum for literal type dispatch
