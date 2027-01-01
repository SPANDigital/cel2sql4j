# cel2sql4j

A Java library that converts [CEL (Common Expression Language)](https://cel.dev/) expressions into SQL WHERE clauses. Write filter expressions once in CEL and target any supported SQL dialect.

cel2sql4j is a Java port of [cel2sql](https://github.com/SPANDigital/cel2sql), the original Go library, with the same API design, dialect coverage and test cases. See [The cel2sql family](#the-cel2sql-family) for the other implementations.

[![CI](https://github.com/SPANDigital/cel2sql4j/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/SPANDigital/cel2sql4j/actions/workflows/ci.yml)
[![Java 17+](https://img.shields.io/badge/Java-17%2B-blue)](https://openjdk.org/)
[![License: MIT](https://img.shields.io/badge/License-MIT-green.svg)](LICENSE)
[![Maven Central](https://img.shields.io/maven-central/v/com.spandigital/cel2sql4j)](https://central.sonatype.com/artifact/com.spandigital/cel2sql4j)

[![PostgreSQL](https://img.shields.io/badge/PostgreSQL-4169E1?logo=postgresql&logoColor=white)](https://www.postgresql.org/)
[![MySQL](https://img.shields.io/badge/MySQL-4479A1?logo=mysql&logoColor=white)](https://www.mysql.com/)
[![SQLite](https://img.shields.io/badge/SQLite-003B57?logo=sqlite&logoColor=white)](https://www.sqlite.org/)
[![DuckDB](https://img.shields.io/badge/DuckDB-FFF000?logo=duckdb&logoColor=black)](https://duckdb.org/)
[![BigQuery](https://img.shields.io/badge/BigQuery-669DF6?logo=googlebigquery&logoColor=white)](https://cloud.google.com/bigquery)
[![Spark](https://img.shields.io/badge/Apache%20Spark-E25A1C?logo=apachespark&logoColor=white)](https://spark.apache.org/)
[![OpenSearch](https://img.shields.io/badge/OpenSearch-005EB8?logo=opensearch&logoColor=white)](https://opensearch.org/)

## Features

- **7 SQL dialects** &mdash; PostgreSQL, MySQL, SQLite, DuckDB, BigQuery, Apache Spark, OpenSearch SQL
- **Parameterized queries** &mdash; literal values become bound parameters instead of SQL text
- **Index analysis** &mdash; dialect-specific index recommendations for your query patterns
- **JSON/JSONB support** &mdash; field access, existence checks, array operations
- **Array comprehensions** &mdash; `all`, `exists`, `exists_one`, `map`, `filter`
- **Timestamp arithmetic** &mdash; durations, intervals, EXTRACT, timezone handling
- **SQL date and time types** &mdash; `DATE`, `TIME`, `DATETIME` and `INTERVAL` columns and values (`SqlTypes`)
- **Regex with ReDoS protection** &mdash; RE2 pattern conversion per dialect
- **Security limits** &mdash; configurable max recursion depth and output length

## Quick Start

### Installation

**Gradle (Kotlin DSL)**

```kotlin
dependencies {
    implementation("com.spandigital:cel2sql4j:0.16.0")
}
```

**Gradle (Groovy)**

```groovy
dependencies {
    implementation 'com.spandigital:cel2sql4j:0.16.0'
}
```

**Maven**

```xml
<dependency>
    <groupId>com.spandigital</groupId>
    <artifactId>cel2sql4j</artifactId>
    <version>0.16.0</version>
</dependency>
```

### Basic Conversion

```java
import com.spandigital.cel2sql.Cel2Sql;
import dev.cel.compiler.CelCompiler;
import dev.cel.compiler.CelCompilerFactory;
import dev.cel.common.types.SimpleType;
import dev.cel.common.CelAbstractSyntaxTree;

// 1. Set up a CEL compiler with your variable declarations
CelCompiler compiler = CelCompilerFactory.standardCelCompilerBuilder()
    .addVar("name", SimpleType.STRING)
    .addVar("age", SimpleType.INT)
    .build();

// 2. Parse and check the CEL expression
CelAbstractSyntaxTree ast = compiler.compile("name == \"alice\" && age > 21")
    .getAst();

// 3. Convert to SQL (defaults to PostgreSQL)
String sql = Cel2Sql.convert(ast);
// => "name = 'alice' AND age > 21"
```

### Choosing a Dialect

```java
import com.spandigital.cel2sql.dialect.mysql.MySqlDialect;
import com.spandigital.cel2sql.dialect.sqlite.SqliteDialect;
import com.spandigital.cel2sql.dialect.duckdb.DuckDbDialect;
import com.spandigital.cel2sql.dialect.bigquery.BigQueryDialect;
import com.spandigital.cel2sql.dialect.postgres.PostgresDialect;
import com.spandigital.cel2sql.dialect.spark.SparkDialect;
import com.spandigital.cel2sql.dialect.opensearch.OpenSearchDialect;

// PostgreSQL (default)
String sql = Cel2Sql.convert(ast);

// MySQL
String sql = Cel2Sql.convert(ast, opts -> opts.withDialect(new MySqlDialect()));

// SQLite
String sql = Cel2Sql.convert(ast, opts -> opts.withDialect(new SqliteDialect()));

// DuckDB
String sql = Cel2Sql.convert(ast, opts -> opts.withDialect(new DuckDbDialect()));

// BigQuery
String sql = Cel2Sql.convert(ast, opts -> opts.withDialect(new BigQueryDialect()));

// Apache Spark
String sql = Cel2Sql.convert(ast, opts -> opts.withDialect(new SparkDialect()));

// OpenSearch SQL (the SQL plugin, POST _plugins/_sql)
String sql = Cel2Sql.convert(ast, opts -> opts.withDialect(new OpenSearchDialect()));
```

### Parameterized Queries

Literal values (strings, numbers, bytes) are replaced with placeholders and returned separately, so they never become SQL text:

```java
import com.spandigital.cel2sql.ConvertResult;

ConvertResult result = Cel2Sql.convertParameterized(ast);

String sql = result.sql();
// PostgreSQL: "name = $1 AND age > $2"
// MySQL:      "name = ? AND age > ?"

List<Object> params = result.parameters();
// ["alice", 21]
```

Not everything is a bound parameter. Booleans and `null` are always inlined, and so are
the string constants that the database needs as part of the statement: the regex pattern
of `matches()`, the format string of `format()`, a constant `startsWith()` / `endsWith()`
argument (written as a `LIKE` pattern) and JSON key names. All of these are written as
string literals with the dialect's own escaping: quotes everywhere, and backslashes too on
dialects where a backslash is an escape character inside a quoted string (MySQL, BigQuery,
Spark). The escaping assumes each database's default settings: MySQL without the
`NO_BACKSLASH_ESCAPES` SQL mode, Spark without `spark.sql.parser.escapedStringLiterals`,
and PostgreSQL with `standard_conforming_strings = on`.

### Index Analysis

Get dialect-specific index recommendations for your query patterns:

```java
import com.spandigital.cel2sql.AnalyzeResult;
import com.spandigital.cel2sql.dialect.IndexRecommendation;

AnalyzeResult result = Cel2Sql.analyzeQuery(ast,
    opts -> opts.withDialect(new PostgresDialect()));

System.out.println(result.sql());
// "name = 'alice' AND age > 21"

for (IndexRecommendation rec : result.recommendations()) {
    System.out.println(rec.column());     // "name", "age"
    System.out.println(rec.indexType());   // "BTREE"
    System.out.println(rec.expression());  // "CREATE INDEX idx_name ON table_name (name);"
    System.out.println(rec.reason());      // "Comparison operations on 'name' benefit from..."
}
```

### OpenSearch Index Mappings

OpenSearch is a search engine, not a relational database: its SQL has no arrays, no JSON
functions and no subqueries as values. Object fields are addressed by dot path. The SQL written is
what the SQL plugin's current engine runs (the rules of the conformance suite's SPEC.md,
"OpenSearch", checked on OpenSearch 3.5.0):

- A boolean field used as a condition is `active = true`; `x == true` is `x = true`, `x != true`
  is `NOT x = true` and `!active` is `active = false` (no `IS TRUE`/`IS FALSE`). Any other
  condition compared with a boolean is `(e) = false`, `(e) != true`.
- `x != v` of a column is `NOT x = v`, which selects a document with no `x`, as CEL's
  `null != v` is true; in the condition of a conditional, which runs as a script, `x == v` is
  `x IS NOT NULL AND x = v`. An integer literal branch next to a branch that is not one is
  `CAST(n AS LONG)` (the branches of a `CASE` must have one type).
- `NOT` is a `must_not` query that also selects documents whose field is missing, so `!` is pushed
  down to the leaves: `!(a && b)` is `NOT a OR NOT b`, a comparison takes the inverse operator
  (`page.title != 'test'`), `!(x in [a, b])` is `x != a AND x != b`; for a column `x = v` and
  `NOT x = v` are each other's negation, and `!(x in [a, b])` is `NOT x = a AND NOT x = b`. Any
  other operand of `!` is unsupported.
- The plugin drops a boolean literal used as a condition (`WHERE false` selects every row), so a
  constant condition is `1 = 1` or `1 = 0`: `age > 40 && false` is `age > 40 AND 1 = 0`, and
  `!true` is `1 = 0`.
- `exists()` is a predicate on the multi-valued field: `tags.exists(t, t == "a")` is
  `tags = 'a'`, `[17, 45].exists(a, a == age)` is `(17 = age OR 45 = age)`, and over a `nested`
  field (a list of objects) `p.variants.exists(v, v.sku == "A")` is
  `nested(p.variants.sku, p.variants) = 'A'`. Only one comparison of the element (or of one field
  of it) with a constant is translated.
- `startsWith`/`endsWith` are `LOCATE(p, s) = 1` and `LOCATE(REVERSE(q), REVERSE(s)) = 1`
  (`LIKE` ignores case); `matches` is `(s REGEXP '[\\s\\S]*(?:p)[\\s\\S]*') = 1`, since `REGEXP`
  matches the whole string; unary minus of a column is `0 - x`; a `SUBSTRING` bound that is not
  a literal is `CAST(x AS INT)`.

Bytes literals, `split()`/`join()`, list indexing, `size()` of a list or a string (`LENGTH`
counts bytes), `lastIndexOf()`, list `+`, `format()`, `all()`, `exists_one()`, `map()`,
`filter()`, any other `exists()`, `has()` on a JSON or map key (a JSON null is not indexed),
`!` of `exists()` over a list read from a JSON key or a list column, `exists()` over a list held in a field used
as a value (the condition of a conditional, an operand of a comparison), `==` or `in` of a `dyn` JSON value away from
the top of the condition and its `!=` anywhere (see "Missing keys and JSON null" below),
membership in anything but a literal list, and timestamp accessors with a time zone throw
`ConversionException("Unsupported dialect feature")`.

`OpenSearchTypeProvider` builds schemas from an index mapping (the body of
`GET /<index>/_mapping`) and declares them to the CEL compiler. It does not call OpenSearch
itself; fetch the mapping with the client you already use:

```java
import com.spandigital.cel2sql.opensearch.OpenSearchTypeProvider;

OpenSearchTypeProvider provider = new OpenSearchTypeProvider();
provider.loadTableSchema("products", mappingResponseJson);   // throws InvalidSchemaException

CelCompiler compiler = CelCompilerFactory.standardCelCompilerBuilder()
    .setStandardMacros(CelStandardMacro.STANDARD_MACROS)
    .setTypeProvider(provider)
    .addVar("p", provider.findType("products").orElseThrow())
    .build();

CelAbstractSyntaxTree ast = compiler.compile(
    "p.dims.width > 10.0 && p.variants.exists(v, v.sku == 'A')").getAst();
String sql = Cel2Sql.convert(ast, opts -> opts.withDialect(new OpenSearchDialect()));
// => "p.dims.width > 10.0 AND nested(p.variants.sku, p.variants) = 'A'"
```

Keyword and text fields are `string`, integer types `int`, floating-point types `double`,
`boolean` `bool`, `binary` `bytes`, `date` and `date_nanos` `timestamp`, and anything else
`dyn`. An `object` field (or one with `properties` and no type) is a struct named by its path
(`products.dims`, or `logs.2024.dims` for an index whose name holds dots); a `nested` field is a
list of such structs; a `flat_object` is a JSON field.
`OpenSearchTypeProvider.parseMapping(json)` turns just the `"mappings"` object into field schemas.

### JSON/JSONB Field Schemas

Define schemas to enable JSON field access and type-aware conversions. The schema map is keyed
by table name; a CEL variable typed as a row of that table (`product`) reaches the column as
`product.metadata`, and the keys after it are JSON:

```java
import com.spandigital.cel2sql.schema.Schema;
import com.spandigital.cel2sql.schema.FieldSchema;

Schema schema = new Schema(List.of(
    new FieldSchema("metadata", "jsonb", false, 0, null, true, true, null),
    new FieldSchema("tags", "jsonb", true, 1, null, true, true, "text")
));

String sql = Cel2Sql.convert(ast, opts -> opts
    .withDialect(new PostgresDialect())
    .withSchemas(Map.of("product", schema)));
```

| CEL | PostgreSQL | MySQL | DuckDB |
|---|---|---|---|
| `product.metadata.brand == "Acme"` | `product.metadata->>'brand' = 'Acme'` | `product.metadata->>'$.brand' = 'Acme'` | `product.metadata->>'brand' = 'Acme'` |
| `product.metadata.specs.color == "red"` | `product.metadata->'specs'->>'color' = 'red'` | `product.metadata->>'$.specs.color' = 'red'` | `(product.metadata->'specs'->>'color') = 'red'` |
| `has(product.metadata.brand)` | `product.metadata ? 'brand'` | `JSON_CONTAINS_PATH(product.metadata, 'one', '$.brand')` | `json_exists(product.metadata, '$.brand')` |
| `"sale" in product.tags` | `'sale' = ANY(ARRAY(SELECT jsonb_array_elements_text(product.tags)))` | `JSON_OVERLAPS(JSON_ARRAY('sale'), product.tags)` | `EXISTS (SELECT 1 FROM json_each(product.tags) WHERE json_extract_string(value, '$') = 'sale')` |

Only the last step of a nested access is extracted as text; the steps before it stay JSON.

On DuckDB before 2.0 the `->`/`->>` operators bind more loosely than an operator to their left:
`x AND product.metadata->>'brand' = 'Acme'` is read with `x AND product.metadata` as the left
operand of `->>`, and `'Acme' = product.metadata->>'brand'` as `('Acme' = product.metadata)->>'brand'`.
So on DuckDB a JSON access that is an operand of a comparison is parenthesized, except as the left
operand of a comparison that is the whole condition or a whole parenthesized group:

| CEL | DuckDB |
|---|---|
| `product.metadata.brand == "Acme"` | `product.metadata->>'brand' = 'Acme'` |
| `!(product.metadata.brand == "Acme")` | `NOT (product.metadata->>'brand' = 'Acme')` |
| `!product.metadata.brand.startsWith("A")` | `NOT (product.metadata->>'brand') LIKE 'A%' ESCAPE '\'` |
| `"Acme" == product.metadata.brand` | `'Acme' = (product.metadata->>'brand')` |
| `product.price > 1.5 && product.metadata.brand == "Acme"` | `product.price > 1.5 AND (product.metadata->>'brand') = 'Acme'` |
| `product.metadata.brand == "Acme" \|\| product.attributes.size == "M"` | `(product.metadata->>'brand') = 'Acme' OR (product.attributes->>'size') = 'M'` |
| `product.metadata.variants.exists(v, v.color == "red")` | `EXISTS (SELECT 1 FROM UNNEST(CAST(product.metadata->'variants' AS JSON[])) AS _t(v) WHERE v->>'color' = 'red')` |

The `WHERE` of a comprehension's subquery is a whole condition in this sense.

This applies to `=`, `!=`, `<`, `<=`, `>`, `>=` and `IS NULL`/`IS TRUE`. The element of `in`
(`IN`, `= ANY`) and an operand of string concatenation are parenthesized wherever they are:
`(page->>'title') = ANY(['home', 'test'])`, `'x' || (page->>'title')`. On PostgreSQL `->>` and
`||` have the same precedence, so a JSON access that is the right operand of `||` is
parenthesized there too. Other dialects read every form correctly and are unchanged.

**Lists and numbers held in JSON.** A list inside a JSON column or variable, or a JSON column the
schema marks as an array, is read as JSON and its elements as text: `doc.labels.exists(l, l == "x")`
is `EXISTS (SELECT 1 FROM jsonb_array_elements_text(doc->'labels') AS l WHERE l = 'x')` on
PostgreSQL, `UNNEST(CAST(doc->'labels' AS VARCHAR[])) AS _t(l)` on DuckDB,
`UNNEST(JSON_VALUE_ARRAY(...))` on BigQuery and `exists(from_json(..., 'ARRAY<STRING>'), l -> l = 'x')`
on Spark; `size(doc.labels)` is `jsonb_array_length(doc->'labels')`, NULL where the key is missing. A JSON value whose
CEL type is a number (a value of a `map<string,int>` variable) is converted wherever it is
compared or used in arithmetic: `(m->>'k')::numeric`, `(m->>'$.k') + 0` (MySQL, SQLite, Spark),
`(m->>'k')::DOUBLE` (DuckDB), `CAST(JSON_VALUE(m, '$.k') AS FLOAT64)` (BigQuery); as an operand of
`*`, `/` or `%` it is parenthesized; so is a JSON value sought in a list of numbers,
`(m->>'k')::numeric = ANY(ARRAY[1, 5])`. `has()` of a nested key is true when the key holds JSON
null (`jsonb_extract_path(...) IS NOT NULL` on PostgreSQL).

**Missing keys and JSON null.** A missing JSON key is an error in CEL, and a key holding JSON
null is the value `null`; SQL gives NULL for both. Where only `AND` and `OR` stand between a
condition and the top of the `WHERE` (or of a comprehension's `WHERE`), NULL and FALSE select the
same rows and the plain form is written. Elsewhere (under `NOT`, in a conditional, compared with a
boolean) the SQL is NULL exactly where CEL fails (the conformance suite's SPEC.md, "Missing keys
and JSON null"):

| CEL | PostgreSQL output |
|---|---|
| `!("new" in product.metadata.labels)` | `NOT (CASE jsonb_typeof(product.metadata->'labels') WHEN 'array' THEN COALESCE('new' = ANY(ARRAY(SELECT jsonb_array_elements_text(product.metadata->'labels'))), FALSE) WHEN 'object' THEN product.metadata->'labels'->'new' IS NOT NULL END)` (a `dyn` value may be a list or an object) |
| `product.metadata.labels.all(l, l != "new")` | `CASE WHEN product.metadata->'labels' IS NOT NULL THEN NOT EXISTS (...) END` |
| `!(page.title in [])` | `NOT (CASE WHEN page->>'title' IS NOT NULL THEN FALSE END)` |
| `!product.items.exists(i, i.qty > 5)` | `NOT (TRUE IN (SELECT (i->>'qty')::numeric > 5 FROM jsonb_array_elements(product.items) AS i))` |
| `product.items.all(i, i.qty < 10)` | `FALSE NOT IN (SELECT (i->>'qty')::numeric < 10 FROM jsonb_array_elements(product.items) AS i)` |
| `!(product.metadata.brand == "Acme")` | `NOT (CASE WHEN jsonb_typeof(product.metadata->'brand') = 'null' THEN FALSE ELSE product.metadata->>'brand' = 'Acme' END)` |
| `product.metadata.brand != "Acme"` | `CASE WHEN jsonb_typeof(product.metadata->'brand') = 'null' THEN TRUE ELSE product.metadata->>'brand' != 'Acme' END` |
| `(page.title == "home" ? 1 : 0) == 0` | `(CASE page->>'title' = 'home' WHEN TRUE THEN 1 WHEN FALSE THEN 0 END) = 0` |
| `size(product.metadata.labels) == 0` | `jsonb_array_length(product.metadata->'labels') = 0` |
| `!product.metadata.labels.exists_one(l, l == "new")` | `NOT (CASE WHEN product.metadata->'labels' IS NOT NULL THEN (SELECT COUNT(*) FROM ... WHERE l = 'new') = 1 END)` |
| `product.items.exists_one(i, i.qty > 5)` | `(SELECT CASE WHEN COUNT(*) = COUNT((i->>'qty')::numeric > 5) THEN COUNT(CASE WHEN (i->>'qty')::numeric > 5 THEN 1 END) = 1 END FROM jsonb_array_elements(product.items) AS i)`, wherever it is: NULL unless the predicate is known on every element |
| `!("old" in product.metadata.labels)` | `NOT (CASE WHEN ... IS NOT NULL THEN COALESCE('old' = ANY(...), FALSE) END)`: `= ANY` is NULL for a list holding a JSON null (also BigQuery, and Spark's `array_contains`, now guarded) |

**NULL columns and NULL list columns.** A NULL column is CEL's `null`: `null != "a"` is true,
`null == "a"` false and `null in ["a"]` false, where SQL's operators give NULL. So where an
operand is a column (a variable, or a field of a row-typed variable such as `product.name`) or an
element of a list of scalars, and the other a literal or another such value, `!=` is null-safe
wherever it is, and `==` and `in` a literal list below the top (the conformance suite's SPEC.md,
"NULL columns"). A list column that is NULL makes CEL fail, and its forms must be NULL there
("NULL list columns"). A condition that is not a column compared with `true` or `false` is NULL
only where CEL fails, and so is the comparison ("Comparisons with true and false"):

| CEL | PostgreSQL output | Other dialects |
|---|---|---|
| `age != 20` | `age IS DISTINCT FROM 20` | MySQL, Spark `NOT (age <=> 20)`; SQLite `age IS NOT 20`; OpenSearch `NOT age = 20` |
| `!(name == "a")` | `NOT (name IS NOT DISTINCT FROM 'a')` | MySQL, Spark `name <=> 'a'`; SQLite `name IS 'a'`; at the top `name = 'a'` everywhere |
| `!(name in ["a", "b"])` | `NOT (CASE WHEN name IS NULL THEN FALSE ELSE name = ANY(ARRAY['a', 'b']) END)` | MySQL's `JSON_OVERLAPS(JSON_ARRAY(name), ...)` is false for NULL already |
| `size(string_list) == 0` | `CARDINALITY(string_list) = 0` | no `COALESCE`: `JSON_LENGTH`, `json_array_length`, `array_length`, `ARRAY_LENGTH`, `array_size` (Spark's `size()` is -1 for a NULL array without ANSI mode) |
| `size(string_list.filter(x, x != "bad")) == 0` | `CASE WHEN string_list IS NOT NULL THEN COALESCE(ARRAY_LENGTH(ARRAY(SELECT x FROM UNNEST(string_list) AS x WHERE x IS DISTINCT FROM 'bad'), 1), 0) END = 0` | `size()` of `map()` or `filter()`, chained ones included, is guarded by the source list on MySQL, SQLite and DuckDB too, since the subquery over a NULL list is an empty list; Spark `array_size(filter(...))`. Any list that may be NULL is guarded: a repeated JSON column (`product.notes IS NOT NULL`), a JSON key and a split, on BigQuery too, where a list column is never |
| `size(adult ? string_list : tags) == 0`, `size(string_list + tags) == 0`, `size([]) == 0` | `CASE adult WHEN TRUE THEN CARDINALITY(string_list) WHEN FALSE THEN CARDINALITY(tags) END = 0`, `CARDINALITY(string_list \|\| tags) = 0`, `0 = 0` | The size of a conditional is the conditional of the sizes, each as on its own; a concatenation takes no `COALESCE`; `[]` is `0` everywhere. Up to cel2sql4j 0.20.0 they were `COALESCE(ARRAY_LENGTH(..., 1), 0)`, which made a NULL list 0 |
| `string_list.all(x, x != "bad")` | `CASE WHEN string_list IS NOT NULL THEN NOT EXISTS (SELECT 1 FROM UNNEST(string_list) AS x WHERE NOT (x IS DISTINCT FROM 'bad')) END` | `exists()` and `exists_one()` are guarded away from the top; BigQuery, which stores no NULL array, never |
| `!("a" in string_list)` | `NOT ('a' = ANY(string_list))` | SQLite and DuckDB, whose forms are false for a NULL list, guard it: `NOT (CASE WHEN string_list IS NOT NULL THEN 'a' = ANY(string_list) END)` |
| `(page.title == "home") != true` | `(page->>'title' = 'home') != TRUE` | `== true/false` too below the top; a boolean column keeps `IS [NOT] TRUE/FALSE` |

Up to cel2sql4j 0.15.0 these were the plain operators, `COALESCE(ARRAY_LENGTH(x, 1), 0)` and `IS [NOT]
TRUE`, which select rows CEL does not where a column or a list is NULL.

A conditional `c ? a : b` is `CASE c WHEN TRUE THEN a WHEN FALSE THEN b END` on every dialect, so
it is NULL where `c` is, as CEL fails there; `CASE WHEN c THEN a ELSE b END` would take the
`ELSE`. `size()` of a `dyn` value under a JSON column is the length of the JSON array, read as
membership reads it (`json_array_length` for a PostgreSQL `json` column, `JSON_LENGTH` on MySQL,
`json_array_length(json_extract(...))` on SQLite).

The list guard is not written on MySQL and Spark, whose membership is NULL for a NULL list
already. On MySQL 8.0 and 8.4 a `TRUE IN`/`FALSE NOT IN` subquery over `JSON_TABLE` selects
nothing where the optimizer makes it a semijoin, so it is written `(...) = TRUE` except
`FALSE NOT IN ...` at the top, `NOT (TRUE IN ...)` where that `NOT` is at the top, and inside a
list guard: `!product.items.all(...)` is `NOT ((FALSE NOT IN (...)) = TRUE)`, and
`!(!product.items.exists(...))` is `NOT NOT ((TRUE IN (...)) = TRUE)`. The JSON null test is for a `dyn` value only (a field of a
JSON column or of a JSON list element), not a value of a `map<K,V>` variable. OpenSearch cannot
tell a missing list from an empty one or a JSON null from a missing key, so there these forms
throw `ConversionException("Unsupported dialect feature")`.

### Configuration Options

```java
String sql = Cel2Sql.convert(ast, opts -> opts
    .withDialect(new PostgresDialect())               // SQL dialect (default: PostgreSQL)
    .withSchemas(schemas)                              // Schema map for JSON field detection
    .withJsonVariables("context", "tags")             // Flat JSONB columns (use ->> instead of .)
    .withColumnAliases(Map.of("name", "usr_name"))    // CEL identifier → SQL column rename
    .withVariables("name", "age", "context", "tags")   // Every variable of the CEL environment (default: those the expression uses)
    .withParamStartIndex(5)                            // Embed in larger query: starts at $5
    .withMaxDepth(100)                                 // Max AST recursion depth (default: 100)
    .withMaxOutputLength(50000)                        // Max SQL output length (default: 50,000)
    .withLogger(myLogger));                            // SLF4J logger for debugging
```

**Flat JSONB columns** &mdash; mark variables typed as JSONB columns so dot-access uses
JSON operators rather than plain SQL dot notation:

```java
// CEL: context.host == "web-1"
// Without:  context.host = 'web-1'
// With withJsonVariables("context"):
//           context->>'host' = 'web-1'
```

**Column aliases** &mdash; map user-facing CEL names to actual database column names
(e.g. when columns are prefixed):

```java
String sql = Cel2Sql.convert(ast, opts -> opts
    .withColumnAliases(Map.of("name", "usr_name", "active", "usr_active")));
// CEL: name == "Alice" → SQL: usr_name = 'Alice'
```

**Parameter start index** &mdash; useful when embedding the generated SQL into a
larger pre-parameterized query so placeholders don't clash:

```java
ConvertResult res = Cel2Sql.convertParameterized(ast, opts -> opts
    .withParamStartIndex(5));
// PostgreSQL: name = $5 AND age > $6
// Caller appends res.parameters() to their args at positions 5+.
```

### Supported CEL Functions

| Category | Functions |
|---|---|
| String predicates | `contains`, `startsWith`, `endsWith`, `matches`, `size` |
| String manipulation | `lowerAscii`, `upperAscii`, `trim`, `charAt`, `indexOf`, `lastIndexOf`, `substring`, `replace`, `reverse`, `split`, `join`, `format` |
| Type conversion | `bool`, `bytes`, `double`, `int`, `string`, `duration`, `timestamp` |
| Timestamp extraction | `getFullYear`, `getMonth`, `getDate`, `getDayOfMonth`, `getDayOfYear`, `getDayOfWeek`, `getHours`, `getMinutes`, `getSeconds`, `getMilliseconds` |
| Comprehensions | `all`, `exists`, `exists_one`, `map`, `filter` (at most three nested; a fourth throws `ConversionException`) |

> **Double literals** &mdash; a `double` literal is written the same on every dialect, from the
> shortest digits that read back as the same double: with a point for zero and for a magnitude of
> at least 1e-4 and less than 1e15 (`2.0`, `0.0001`, `10000000.0`, `999999999999999.0`), and
> otherwise with a lower-case exponent (`1e15`, `-1.5e16`, `9.999e-5`, `5e-324`), however the
> CEL source spells it (`1.0e7` is `10000000.0`, `1E21` is `1e21`). This is the rule of the
> conformance suite's `SPEC.md`, "Double literals"; up to cel2sql4j 0.8.0 the text was Java's
> `Double.toString`, as in `1.0E7`. A point makes the literal an exact `DECIMAL` on MySQL, DuckDB
> and Spark, so a product of two literals is decimal arithmetic there (see `SPEC.md`). With
> parameters a double is a bound `Double`, unchanged.

> **Note on `format()`** &mdash; supported on PostgreSQL (via `FORMAT()`), BigQuery (via `FORMAT()`),
> SQLite and DuckDB (via `printf()`). MySQL and OpenSearch throw because they have no printf-style FORMAT.
> Only `%s`, `%d`, `%f` specifiers are accepted; format strings are bounded to 1000 characters.

Some conversions are not the plain SQL form on every dialect, because the plain form means
something else there:

| CEL | Dialects | SQL | Why |
|---|---|---|---|
| `int(adult)` (a `bool`) | PostgreSQL | `CAST(adult AS INTEGER)` | PostgreSQL cannot cast boolean to `BIGINT` |
| `string(adult)` (a `bool`) | MySQL, SQLite | `CASE WHEN adult THEN 'true' WHEN NOT adult THEN 'false' END` | They have no boolean type; a cast gives `'1'` or `'0'`. NULL stays NULL. A literal, which cannot be NULL, is written `CASE WHEN TRUE THEN 'true' ELSE 'false' END` |
| `size(name)` (a `string`) | MySQL | `CHAR_LENGTH(name)` | MySQL's `LENGTH` counts bytes; `size()` of a `bytes` value still uses `LENGTH` |
| `size(data)` (a `bytes`) | DuckDB | `octet_length(data)` | DuckDB has no `LENGTH` for a `BLOB` |
| `size(b"\xc3\xab")` | PostgreSQL, DuckDB | `LENGTH('\xc3ab'::bytea)`, `octet_length('\xC3\xAB'::BLOB)` | An untyped `'\x…'` is text there. A bytes literal is typed only where nothing else types it, the operand of `size()`; compared with a bytes value it stays untyped. With parameters it is a bound `byte[]` |
| `created_at.getSeconds()` | Spark | `second(created_at)` | Spark's `EXTRACT(SECOND …)` keeps the fraction of a second |
| `created_at.getHours("Asia/Tokyo")` | MySQL | `EXTRACT(HOUR FROM CONVERT_TZ(created_at, '+00:00', 'Asia/Tokyo'))` | MySQL has no `AT TIME ZONE`. The timestamp is taken as UTC; a named zone needs the server's time zone tables |
| `created_at.getHours("Asia/Tokyo")` | SQLite | `ConversionException` | SQLite has no time zone data. Every timestamp accessor is refused when given a zone |
| `tags + string_list` (lists) | MySQL | `JSON_MERGE_PRESERVE(tags, string_list)` | Lists are JSON arrays there, and `\|\|` is logical OR |
| `name.matches("(?i)^alice$")` | MySQL, BigQuery | `REGEXP_LIKE(name, '^alice$', 'i')`, `REGEXP_CONTAINS(name, '(?i)^alice$')` | MySQL's `REGEXP` follows the column's collation, which may compare case-sensitively; `REGEXP_CONTAINS` has no match option and reads the flag in the pattern |
| `name.matches(pattern)` (not a literal) | all with regex | `name ~ pattern`, `name REGEXP pattern`, `regexp_matches(name, pattern)`, `REGEXP_CONTAINS(name, pattern)`, `name RLIKE pattern` | The pattern is passed unchanged, with the operator each dialect uses for a literal pattern; it cannot be checked or translated |
| `name.split(" ")` | PostgreSQL | `regexp_split_to_array(name, '***=' \|\| ' ')` | The director `***=` makes the delimiter a literal string. `STRING_TO_ARRAY` gives `{}` for an empty string and `{s}` for an empty delimiter, where CEL gives `[""]` and the characters; the delimiter is concatenated, so it is written and bound as elsewhere. Up to cel2sql4j 0.15.0 the split was `STRING_TO_ARRAY` |
| `name.split(" ").size()` | PostgreSQL, DuckDB, BigQuery, Spark | `CARDINALITY(regexp_split_to_array(name, '***=' \|\| ' '))`, `array_length(STRING_SPLIT(name, ' '))`, `ARRAY_LENGTH(SPLIT(name, ' '))`, `array_size(split(name, ' '))` | The split of a NULL string is NULL, and so is its length, as CEL fails on `null.split()`; unlike the length of a stored array, it takes no `COALESCE(..., 0)` (with a limit too). PostgreSQL's `ARRAY_LENGTH(a, 1)` is NULL for an empty array, `CARDINALITY` 0. Up to cel2sql4j 0.13.0 the length was wrapped in `COALESCE(..., 0)`, so `name.split(" ").size() == 0` selected a row whose name is NULL |
| `name.split(" ")` | MySQL, SQLite | `ConversionException` | Neither has a function that splits a string into an array |
| `name.split(" ", n)` | PostgreSQL, DuckDB, BigQuery, Spark | `n` < 0: the split without a limit; 0: `CASE WHEN name IS NOT NULL THEN ARRAY[]::text[] END`; 1: `CASE WHEN name IS NOT NULL THEN ARRAY[name] END`; 2 or more: `CASE WHEN CARDINALITY(A) > n THEN (A)[1:n-1] \|\| ARRAY_TO_STRING((A)[n:], ' ') ELSE A END`, `A` the split (DuckDB and BigQuery alike; Spark `split(name, ' ', n)`) | As CEL, the last piece holds the rest of the string and a negative limit is no limit. The limit must be an integer literal (anything else is refused) and is never bound; the delimiter is bound each time it is written. Indexed, the `CASE` is in parentheses. Up to cel2sql4j 0.14.0 the first `n` pieces were taken, `[1:n]` |
| `name.split(".")` | Spark | `split(name, '\\.')` (bound: `\.`) | Spark's `split` takes a Java regular expression, so a literal delimiter gets a backslash before each of `\^$.\|?*+()[]{}`; a delimiter that is not a literal cannot be escaped and is refused (`ConversionException`). Up to cel2sql4j 0.16.0 it was passed as it is, and `'.'` split at every character |
| `tags.join(",")` | MySQL | `ConversionException` | MySQL has no function that joins the elements of a JSON array: `JSON_UNQUOTE(tags)`, the form up to cel2sql4j 0.16.0, is the JSON text of the list whatever the delimiter |
| `double(x)` | MySQL | `CAST(x AS DOUBLE)` | `CAST(x AS DECIMAL)`, the form up to cel2sql4j 0.16.0, is `DECIMAL(10, 0)` and rounds: `CAST('1.65' AS DECIMAL)` is 2 |
| `timestamp("2024-03-08T15:25:07.123Z")` | MySQL, SQLite | `CAST(… AS DATETIME(6))`; `strftime('%Y-%m-%d %H:%M:%f', …)` | `DATETIME` rounds a fraction of a second and SQLite's `datetime()` drops it. A literal of whole seconds (trailing zeros do not count) keeps `CAST(… AS DATETIME)` and `datetime(…)`; on SQLite a fraction of four to six digits is refused (`%f` keeps milliseconds). A string that is not a literal is `CAST(x AS DATETIME(6))` on MySQL (up to cel2sql4j 0.18.0 `DATETIME`, which rounded its fraction) and `datetime(x)` on SQLite. On SQLite arithmetic on a timestamp is always `strftime('%Y-%m-%d %H:%M:%f', x, m)`, one call per move: `(updated_at + duration("1h")).getMilliseconds()` is `CAST(substr(strftime('%f', strftime('%Y-%m-%d %H:%M:%f', updated_at, '+1 hours')), 4) AS INTEGER)`, where `datetime(x, m)`, the form up to cel2sql4j 0.18.0 for a whole-unit move, dropped the column's fraction; dates, times and datetimes of `sql-datetime` keep `date()`, `time()` and `datetime()`. These are the forms outside a comparison, such as under an accessor; in a comparison SQLite compares `julianday()` (below) |
| `[10, 20, 30][i]` (`i` not a literal) | SQLite | `json_extract(json_array(10, 20, 30), '$[' \|\| (i) \|\| ']')` | `\|\|` binds more tightly than `+`, so `'$[' \|\| i + 1 \|\| ']'` is a number. Up to cel2sql4j 0.16.0 the index was not parenthesized |
| `has(product.metadata.brand)`, `has(product.metadata.specs.color)` | BigQuery, Spark | `JSON_QUERY(product.metadata, '$.brand') IS NOT NULL`; `array_contains(json_object_keys(product.metadata), 'brand')`, `array_contains(json_object_keys(get_json_object(product.metadata, '$.specs')), 'color')` | True for a key that holds JSON null, as in CEL. `JSON_VALUE` and `get_json_object`, the forms up to cel2sql4j 0.16.0, give SQL NULL for it |
| `name.matches("[\\d-]+(?:ab)+")` | all with regex | `name ~ '[\d-]+(?:ab)+'` (PostgreSQL) | The pattern is passed as written: `(?:` is no longer rewritten to `(`, and PostgreSQL rewrites a class escape (`\d` to `[[:digit:]]`, `\b` to `\y`, `\B` to `\Y`) only outside a bracket expression, another escape and `\Q…\E`. `(?:ab)+` converts on every dialect, and `(?:a+)+` is refused as a nested quantifier. Up to cel2sql4j 0.16.0 `[(?:]` became `[(]`, `\(?:` became `\(` and `[\d-]` `[[[:digit:]]-]`, and `(?:ab)+` was refused |
| `name.matches("([)*a]+)+b")` | all with regex | `ConversionException` (`Invalid pattern in expression`) | The ReDoS guard reads each bracket expression (a `]` first and `[:class:]` are members), escape (`\p{..}` and `\x{..}` with their braces) and `\Q…\E` as one character, so a `)`, `\|` or quantifier inside one is not syntax. Up to cel2sql4j 0.16.0 the `)` of the set closed the group and `([)*a]+)+b`, which is `([...]+)+b`, passed, as did `([^)]+)+b` and `(a\|[)a])*b`; `([+])+`, `(\p{L})+`, `\++` and `[(?=]x`, refused for a `+`, `(` or `{` that is not syntax, now convert |
| `name.matches("(a\|(?:aa))+b")` | all with regex | `ConversionException` (`Invalid pattern in expression`) | A group holding an alternation, at its own level or in a group nested in it, and followed by `*`, `+`, `{n,}` or `{n,m}` is refused: it tries every way of splitting a run of `a` among the alternatives. Up to cel2sql4j 0.16.0 the check saw a `\|` only in a group with no `)` before its end, so `(a\|(aa))+b`, `((aa)\|a)+b`, `(x(a\|aa))+b`, `(a\|(?:aa))+b`, `(?:a\|(?:aa))*b` and `(a\|aa){2,}b` passed. `(a\|b){3}`, `(a\|b)?`, `(?:a\|b)c+` and `a\|b+` still convert |
| `name.matches("(a+)(?i)+b")`, `name.matches("(?x)(a+){1, }b")`, `name.matches("(a{x}b)+")` | all with regex; the last on MySQL, Spark, OpenSearch | `ConversionException` (`Invalid pattern in expression`) | Constructs the engines read differently are refused: an inline flag group anywhere but at the start (RE2 attaches the `+` of `(a+)(?i)+b` to `(a+)`), extended mode `(?x)` on every dialect, a count with a leading zero or a space (`{01,2}`, `{1, }`) on every dialect, and a brace that opens no count (`{x}`, `{red,blue}`) where the engine rejects it: Java and ICU always, PostgreSQL before a digit (`{2,x}`). DuckDB and BigQuery (RE2) read such a brace as literal text and convert it, as does PostgreSQL before a non-digit. Up to cel2sql4j 0.16.0 `(?x)(a+){1, }b` converted, and so did `abc(?i)` |
| `updated_at < timestamp("2024-05-01T08:00:07.120Z")`, `created_at - duration("60m") < timestamp(…)`, `updated_at < created_at` | SQLite | `julianday(updated_at) < julianday('2024-05-01T08:00:07.120Z')`, `julianday(created_at, '-1 hours') < julianday('…')`, `julianday(updated_at) < julianday(created_at)` | SQLite holds a timestamp as text, which compares as time only when both sides have as many digits in their fraction (`07.1` is less than `07.100` as text), so a comparison of two timestamps compares `julianday()` of each side: a literal as written, a timestamp moved by durations as `julianday(x, m1, m2, …)`. `timestamp(x)` of a string that is not a literal, or of a `dyn` JSON value, is `julianday(x)`, as `julianday(datetime(x))` dropped its fraction; `timestamp(ts)` of a timestamp is stepped through while the moves are collected, so `timestamp(created_at + duration("1s")) == …` is `julianday(created_at, '+1 seconds') = …` (up to cel2sql4j 0.18.0 `julianday(datetime(created_at, '+1 seconds'))`). `julianday()` keeps milliseconds, so values in the same millisecond are equal. Outside a comparison the forms above remain. Up to cel2sql4j 0.17.0 the sides were compared as text (`updated_at = strftime('%Y-%m-%d %H:%M:%f', '…07.100Z')` missed a value stored as `07.1`) |
| `updated_at + duration("100ms")` | MySQL, SQLite | `updated_at + INTERVAL 100000 MICROSECOND`; `julianday(updated_at, '+0.1 seconds')` in a comparison | MySQL has no `MILLISECOND` unit and SQLite no millisecond modifier: a duration in milliseconds is microseconds on MySQL and seconds with a fraction on SQLite. Up to cel2sql4j 0.17.0 they were `INTERVAL 100 MILLISECOND`, a syntax error, and `'+100 milliseconds'`, which made `datetime()` NULL. Outside a comparison, such as under an accessor, SQLite arithmetic by such a duration is `strftime('%Y-%m-%d %H:%M:%f', updated_at, '+0.1 seconds')`: `datetime(x, m)` added the fraction and dropped it, so `(updated_at + duration("100ms")).getMilliseconds()` was 0 |
| `updated_at + duration("1ns")`, `updated_at + duration("1500us")` | all; the second on SQLite | `ConversionException` (unsupported dialect feature) | No dialect keeps less than a microsecond, so a duration that is not a whole number of microseconds is refused everywhere; SQLite computes a time to the millisecond, so there one that is not a whole number of milliseconds is refused too, in a comparison or outside one. Up to cel2sql4j 0.18.0 they were `INTERVAL '0 SECOND'`, which adds nothing, and `'+0.0015 seconds'`, which SQLite adds as 2 milliseconds |
| `timestamp(updated_at)` (of a timestamp), `created_at - timestamp(updated_at + duration("1h"))` | all | `updated_at`, `created_at - (updated_at + INTERVAL '1 HOUR')` (PostgreSQL) | The identity is written as its argument alone; an operator argument keeps the grouping the call gave it, in parentheses (as the Go library does). Up to cel2sql4j 0.18.0 it was a cast, and MySQL's `CAST(updated_at AS DATETIME)` rounded the fraction; in 0.19.0 an operator argument lost its grouping, so the second example was `created_at - updated_at + INTERVAL '1 HOUR'` |
| `xs.exists(x, p)`, `xs.all(x, p)`, `xs.exists_one(x, p)`, `xs.map(x, e)`, `xs.filter(x, p)` | Spark | `exists(xs, x -> p)`, `forall(xs, x -> p)`, `array_size(filter(xs, x -> p)) = 1`, `transform(xs, x -> e)`, `filter(xs, x -> p)` | Higher-order functions of the list (a list in JSON is `from_json(…, 'ARRAY<STRING>')`). `exists()` and `forall()` are NULL where CEL fails, so they take no list guard, and the predicate of `exists()` away from the top, of `forall()` and of every lambda inside one is null-safe, an element of any enclosing lambda compared with any expression by `==` included, and `!=` is `NOT (x <=> e)` in any lambda; beside an operand CEL may reject the comparison is `CASE WHEN F(e) THEN x <=> e END`, `F(e)` being `e IS NOT NULL`, or `c IS NOT NULL` for a conditional, and nothing for a literal, column or element (SPEC.md, "Comprehensions on Spark"; up to cel2sql4j 0.20.0 there was no test, so `!xs.exists(x, x == page.title)` selected rows without a title); `exists_one()` takes no list guard, as `array_size()` of a NULL array is NULL, and over a list of objects whose predicate reads a field is `CASE WHEN forall(xs, x -> (p) IS NOT NULL) THEN array_size(filter(xs, x -> p)) = 1 END`. Up to cel2sql4j 0.19.0 every Spark list length was `size()`, which is -1 for a NULL array without ANSI mode. Up to cel2sql4j 0.18.0 they were subqueries over `EXPLODE(xs) AS x`, which Spark does not run (`x` names the table, whose column is `col`) |
| `name.matches("(a)\\1")`, `name.matches("([a[b]c)]+)+b")`, `name.matches("a++")` | all with regex | `ConversionException` (`Invalid pattern in expression`) | A pattern must compile as RE2, whatever the engine: `Re2Syntax` ports the checks of Go's `regexp/syntax`, so backreferences (`\1` to `\9` anywhere, `\12` included), lookaround, atomic groups, possessive or doubled quantifiers, escapes RE2 lacks (`\Z`, `\G`, `\k<n>`, `\C`), unknown Unicode or POSIX classes, counts above 1000 and unbalanced parentheses are refused; a `[` in a set is a member, so `([a[b]c)]+)+b` is unbalanced. Up to cel2sql4j 0.17.0 the patterns were compiled with `java.util.regex`, which reads these, so `(a)\1` converted, and `^[[(]`, valid RE2, was refused on DuckDB and BigQuery |
| `timestamp(1704067200)`, `timestamp(age * 60)` (`timestamp()` of an int) | all | `to_timestamp(n)` (PostgreSQL, DuckDB), `TIMESTAMP '1970-01-01 00:00:00' + INTERVAL n SECOND` (MySQL), `FROM_UNIXTIME(n)` (OpenSearch), `datetime(n, 'unixepoch')` (SQLite; `julianday(n, 'unixepoch')` in a comparison), `TIMESTAMP_SECONDS(n)` (BigQuery), `CAST(n AS TIMESTAMP)` (Spark) | Seconds after the Unix epoch. A JSON int anywhere in `n`'s arithmetic is cast to the integer type, `CAST(string_int_map->>'one' AS BIGINT)`. Up to cel2sql4j 0.19.0 it was the cast of a string, which PostgreSQL and DuckDB reject, MySQL makes NULL and SQLite reads as a Julian day number; up to 0.20.0 MySQL wrote `FROM_UNIXTIME(n)`, which writes the instant in the session's `time_zone` and is NULL for a negative `n` |
| `age / 7`, `age % 7` (ints) | all | `age / 7` (PostgreSQL, SQLite, OpenSearch), `age DIV 7` (MySQL), `age // 7` (DuckDB), `DIV(age, 7)` (BigQuery), `age div 7` (Spark); `MOD(age, 7)`, `age % 7` on SQLite and OpenSearch | CEL's integer division truncates toward zero, where MySQL's `/` is a `DECIMAL` and DuckDB's, BigQuery's and Spark's a double; OpenSearch's `MOD` has the sign of the divisor, and SQLite's `MOD()` is a `REAL`, wrong above 2^53 (up to cel2sql4j 0.21.x SQLite wrote `MOD()`). A divisor that is not an int literal is `NULLIF(d, 0)`, NULL where CEL fails, and a literal `0` divisor is refused (invalid arguments). A JSON int operand is cast, `CAST(string_int_map->>'one' AS BIGINT) / 2`. Up to cel2sql4j 0.20.0 every dialect wrote `/` and `MOD()` |
| `created_at + interval(1, HOUR)` (a CEL timestamp and `interval()`, `SqlTypes`) | all | `created_at + INTERVAL '1 HOUR'` (PostgreSQL), `created_at + INTERVAL 1 HOUR` (MySQL, DuckDB, BigQuery, Spark), `DATE_ADD(created_at, INTERVAL 1 HOUR)` (OpenSearch), `strftime('%Y-%m-%d %H:%M:%f', created_at, '+'\|\|1\|\|' hours')` (SQLite; `julianday(created_at, '+'\|\|1\|\|' hours')` in a comparison) | `SqlTypes.library()` declares `+` and `-` of a `timestamp` and an `INTERVAL`; up to cel2sql4j 0.19.0 it did not, and the expression did not compile |
| `created_at - (duration("1h") + duration("1m"))`, `created_at + (age > 30 ? duration("1h") : duration("2h"))` | all | `created_at - INTERVAL '1 HOUR' - INTERVAL '1 MINUTE'` (PostgreSQL; `TIMESTAMP_SUB(TIMESTAMP_SUB(...), ...)` on BigQuery, `DATE_SUB(DATE_SUB(...), ...)` on OpenSearch, `julianday(created_at, '-1 hours', '-1 minutes')` on SQLite); `created_at + (CASE ... END)` (`DATE_ADD(created_at, (CASE ... END))` on OpenSearch, the `CASE` of modifiers on SQLite, refused on MySQL) | A sum of durations moves the timestamp by each in turn, with its sign. Up to cel2sql4j 0.20.0 the sum was one parenthesized interval, which MySQL, SQLite and OpenSearch refused, and BigQuery wrote `TIMESTAMP_ADD(x, (CASE ... END))`, which takes only `INTERVAL n unit` |
| `duration("10s") > duration("9s")`, `updated_at - created_at > duration("2904h")`, `duration("1h") in [duration("60m")]` (a duration outside timestamp arithmetic) | MySQL, SQLite, OpenSearch | `ConversionException` (unsupported dialect feature) | MySQL has no interval value, SQLite compared the modifiers as text, OpenSearch compares an interval of microseconds wrongly and has no `-` of two timestamps. PostgreSQL, DuckDB, BigQuery and Spark compare intervals: `updated_at - created_at > INTERVAL 2904 HOUR` |
| `mark.matches("^[[:alpha:]]")`, `mark.matches("^[a&&b]")`, `mark.matches("^[[(]")` | MySQL, Spark, OpenSearch | `ConversionException` (`Invalid pattern in expression`) | ICU and Java read a `[` in a set as a nested class and `&&` as an intersection, where RE2 and PostgreSQL read members (in Java `[[:alpha:]]` is the set of `:alph`), so a set holding either is refused there; `\[` converts. PostgreSQL, DuckDB and BigQuery convert them. Up to cel2sql4j 0.17.0 the first two converted |
| `size(string_list + ["x"])`, `"z" in string_list.map(x, x + "!") + ["z"]` (list concatenation) | PostgreSQL, MySQL, DuckDB | `CARDINALITY(CASE WHEN string_list IS NOT NULL THEN string_list \|\| ARRAY['x'] END)` (PostgreSQL); the `map()`/`filter()` operand `CASE WHEN string_list IS NOT NULL THEN … END`, inside `COALESCE(…, JSON_ARRAY())` on MySQL | CEL fails on a `null` list. PostgreSQL's `\|\|` takes a NULL array as empty, and a `map()`/`filter()` of a NULL list is an empty list, so each list's NULL test guards the concatenation (per branch for a conditional). `l + []` is `l` on every dialect. Up to cel2sql4j 0.21.x the concatenation was unguarded |
| `size(matrix)` (a `list<list<string>>`) | PostgreSQL, BigQuery | `COALESCE(ARRAY_LENGTH(matrix, 1), CARDINALITY(matrix))`; `ConversionException` on BigQuery | `CARDINALITY` counts every element of a 2-D array; BigQuery has no array of arrays |
| `string_uint_map.big == 9223372036854775809u` (a JSON uint) | all | `CAST(x->>'big' AS NUMERIC)` (PostgreSQL, BigQuery, with `NUMERIC '…'` literals above 2^63 - 1), `UNSIGNED` (MySQL), `UBIGINT` (DuckDB), `DECIMAL(20, 0)` (Spark); `ConversionException` on SQLite and OpenSearch | A uint may exceed a signed 64-bit integer and a double rounds it. `/` is `DIV(a, b)` on PostgreSQL and refused on Spark, whose `div` of a `DECIMAL` wraps around |
| `duration("90m").getMinutes()`, `(updated_at - created_at).getHours()` | all | `TRUNC(EXTRACT(EPOCH FROM d) / 60)` (PostgreSQL), `epoch_us(d) // 60000000` (DuckDB), `DIV(UNIX_MICROS(TIMESTAMP_MICROS(0) + d), 60000000)` (BigQuery), `unix_micros(timestamp_micros(0) + d) div 60000000` (Spark); `ConversionException` on MySQL, SQLite, OpenSearch | A duration's accessor is its total, truncated toward zero, not a field: `EXTRACT(MINUTE …)` of 90 minutes is 30. Up to cel2sql4j 0.21.x it was `EXTRACT`; up to suite v0.22 DuckDB's was `TRUNC(EXTRACT(EPOCH FROM d) / 60)`, whose seconds lose precision (1001ms gave 1000) |
| `doc.labels[0]` (a list in JSON) | all but OpenSearch | `CASE WHEN jsonb_typeof(doc->'labels') = 'array' THEN doc->'labels'->>0 END`, `CASE WHEN JSON_TYPE(doc->'$.labels') = 'ARRAY' THEN doc->>'$.labels[0]' END`, `json_extract(doc, '$.labels[0]')`, `(doc->'labels'->>0)`, `JSON_VALUE(doc, '$.labels[0]')`, `get_json_object(doc, '$.labels[0]')` | The index is a step of the JSON path. An index reads only a list: PostgreSQL's `jsonb` and MySQL read a scalar or an object at an index, so they test the list first (suite v0.34.0). A negative, fractional or too-large literal index reads nothing and is written `NULL`; a computed index is bounded, `CASE WHEN i BETWEEN 0 AND 2147483647 THEN i END` |
| `active == !adult` | all | `active = (NOT adult)`; `active = (adult = false)` on OpenSearch | `active = NOT adult` is a syntax error on MySQL and Spark |
| `string_list[0]`, `created_at.getHours("Asia/Tokyo")` | Spark | `get(string_list, 0)`, `EXTRACT(HOUR FROM from_utc_timestamp(created_at, 'Asia/Tokyo'))` | `L[i]` fails the whole query past the end under ANSI mode; Spark has no `AT TIME ZONE` (`from_utc_timestamp` needs a UTC session) |
| `size(string_list.filter(x, x != page.title)) == 0` | Spark | `array_size(aggregate(string_list, CAST(array() AS ARRAY<STRING>), (__result__, x) -> CASE p WHEN TRUE THEN concat(__result__, array(x)) WHEN FALSE THEN __result__ END)) = 0` | `filter()` drops an element whose predicate is NULL, where CEL fails; the single-pass `aggregate()` is NULL there instead. Up to suite v0.22 it was `CASE WHEN forall(L, x -> (p) IS NOT NULL) THEN filter(L, x -> p) END`, which wrote the list and predicate twice, so nested filters doubled at each level |
| `!product.notes.exists(n, n == "x")`, `!("x" in product.notes)` (a repeated field of a row-typed variable) | all but Spark | `NOT (CASE WHEN product.notes IS NOT NULL THEN … END)` (membership guarded on PostgreSQL, SQLite, DuckDB, BigQuery); `ConversionException` on OpenSearch | Every list that may be NULL is guarded as a list column is, whatever declares it |
| `tags + string_list` (lists) | SQLite | `ConversionException` | A list is JSON text there and SQLite has no function that joins two JSON arrays; `\|\|` would join the text, `[1][2,3]` |
| `name.reverse()`, `name.lastIndexOf(s)` | SQLite | `ConversionException` | SQLite has no `REVERSE` |
| `name.lastIndexOf("o", 3)` | all but SQLite | `CASE WHEN LENGTH(name) > 3 AND POSITION(REVERSE('o') IN REVERSE(SUBSTRING(name, 1, 3 + LENGTH('o')))) > 0 THEN LENGTH(SUBSTRING(…)) - POSITION(…) - LENGTH('o') + 1 ELSE -1 END` | The last match that starts at or before the offset, so the prefix searched runs on past it by the length of the substring; an offset at or past the end gives -1, as in CEL |
| `name.lastIndexOf("o", -1)` | all | `ConversionException` (invalid arguments) | A negative offset is an error in CEL. Up to cel2sql4j 0.6.0 it converted, to SQL that selected rows |
| `name.indexOf("o", 3)` | all | `CASE WHEN POSITION('o' IN SUBSTRING(name, 4)) > 0 THEN POSITION('o' IN SUBSTRING(name, 4)) + 3 - 1 ELSE -1 END` | The first match that starts at or after the offset. A literal offset is folded into the position; any other is `offset + 1` (PostgreSQL: `CAST(offset AS INTEGER) + 1`). An offset at or past the end gives -1 |
| `name.indexOf("o", -1)` | all | `ConversionException` (invalid arguments) | A negative offset is an error in CEL. Up to cel2sql4j 0.7.0 it converted, to SQL that selected rows |
| `name.substring(size(name) - 2, size(name))` | all | `SUBSTRING(name, LENGTH(name) - 2 + 1, LENGTH(name) - (LENGTH(name) - 2))` (PostgreSQL: each bound `CAST(… AS INTEGER)`) | A start that is not a literal is subtracted whole in the length |
| `name.indexOf("o")` | SQLite, BigQuery | `INSTR(name, 'o')`, `STRPOS(name, 'o')` inside the `CASE` | Neither has `POSITION(… IN …)` |
| `name.startsWith(p)` (not a literal) | all | `name LIKE REPLACE(REPLACE(REPLACE(p, '\', '\\'), '%', '\%'), '_', '\_') \|\| '%' ESCAPE …` (`CONCAT(…, '%')` on MySQL) | The prefix's `LIKE` metacharacters are escaped at run time; `POSITION` does not exist on SQLite |
| `xs.exists(x, …)` | MySQL, SQLite | `JSON_TABLE(xs, '$[*]' COLUMNS(value TEXT PATH '$')) AS x … x.value`, `json_each(xs) AS x … x.value` | The source names the row; the element is its `value` column. On MySQL a `map()` or `filter()` that is the range of another comprehension is a derived table, `(SELECT … AS value FROM … ) AS y`, because `JSON_TABLE` cannot take a subquery that refers to the outer row |
| `product.items.exists(i, has(i.sku.code))` (a JSON array of objects) | all | `jsonb_array_elements(product.items) AS i … jsonb_extract_path(i, 'sku', 'code') IS NOT NULL` (PostgreSQL), `COLUMNS(value JSON PATH '$')` (MySQL), `UNNEST(CAST(… AS JSON[])) AS _t(i)` (DuckDB) | When a comprehension over a list held in JSON reads a field of its element, the elements are JSON values, and a field of one is read as from a JSON column; otherwise they are text |
| `name in []`, `!(name in [])`, `[].exists(x, …)`, `[].all(x, …)`, `"a" in [].map(x, x)` | all | `FALSE`, `NOT FALSE`, `FALSE`, `TRUE`, `FALSE` (OpenSearch: `1 = 0`, `1 = 1`, `1 = 0`, `1 = 1`, `1 = 0`) | The value is the same for every row; `map()` and `filter()` of `[]` are `[]`. A JSON value that may be missing is not a constant away from the top: `!(page.title in [])` is `NOT (CASE WHEN page->>'title' IS NOT NULL THEN FALSE END)`, and on OpenSearch `page.title IS NOT NULL`. PostgreSQL cannot type an empty `ARRAY[]` without the element type, and MySQL's `JSON_TABLE` over `JSON_ARRAY()` meets a case-sensitive column with a collation error |
| `page.title in ["home", "test"]` (a JSON value) | MySQL | `page->>'$.title' MEMBER OF(JSON_ARRAY('home', 'test'))` | It must be NULL for a row without the key, so that `!` of it selects nothing either; `JSON_OVERLAPS(JSON_ARRAY(NULL), …)` is false. A column keeps `JSON_OVERLAPS(JSON_ARRAY(name), …)` |
| `product.metadata.labels.exists(l, …)` (`dyn` in a JSON column) | all | `jsonb_array_elements_text(product.metadata->'labels') AS l` | A list reached through a JSON column is read as JSON, as a list-typed one is. On PostgreSQL the `json_`/`jsonb_` functions follow the column, and `has()` of a path in a `json` column is `x->'a'->'b' IS NOT NULL` |

**Timestamp accessors** return what the CEL language definition says, whatever the database's
own field of the same name returns:

| Accessor | Result | PostgreSQL output |
|---|---|---|
| `getFullYear()` | the year | `EXTRACT(YEAR FROM created_at)` |
| `getMonth()` | 0 to 11, 0 for January | `EXTRACT(MONTH FROM created_at) - 1` |
| `getDate()` | day of the month, 1 to 31 | `EXTRACT(DAY FROM created_at)` |
| `getDayOfMonth()` | day of the month, 0 to 30 | `EXTRACT(DAY FROM created_at) - 1` |
| `getDayOfWeek()` | 0 to 6, 0 for Sunday | `EXTRACT(DOW FROM created_at)` |
| `getDayOfYear()` | 0 to 365 | `EXTRACT(DOY FROM created_at) - 1` |
| `getHours()`, `getMinutes()` | 0 to 23, 0 to 59 | `EXTRACT(HOUR FROM created_at)` |
| `getSeconds()` | 0 to 59; a fraction of a second is dropped | `FLOOR(EXTRACT(SECOND FROM created_at))` |
| `getMilliseconds()` | the milliseconds within the second, 0 to 999 | `FLOOR(EXTRACT(MILLISECONDS FROM created_at)) % 1000` |

Other dialects use their own functions where `EXTRACT` has no such field or counts differently
(`DAYOFWEEK(x) - 1`, `DAYOFYEAR(x) - 1` and `EXTRACT(MICROSECOND FROM x) DIV 1000` on MySQL, for
example). Each accessor also takes a time zone name, `created_at.getMonth("Asia/Tokyo")`. An
accessor whose SQL is more than one term is parenthesized as an operand of an arithmetic
operator or of unary minus: `created_at.getMonth() + 1` is `(EXTRACT(MONTH FROM created_at) - 1) + 1`.
One of a single term is not (`EXTRACT(DOW FROM created_at) * 2`), nor is one already in
parentheses (`(EXTRACT(DAYOFWEEK FROM created_at) - 1) * 2` on BigQuery). `getMilliseconds()` is
refused on Spark, whose `EXTRACT` has no millisecond field.

### SQL Date and Time Types

CEL has `timestamp` and `duration` but no date without a time, time of day, or date and time
without a zone. `SqlTypes` (package `com.spandigital.cel2sql.sqltypes`, the counterpart of the Go
library's `sqltypes`) declares them for the cel-java compiler: the types `SqlTypes.DATE`, `TIME`,
`DATETIME`, `INTERVAL` and `DATE_PART`, and, through `SqlTypes.library()`, the constants `YEAR`,
`MONTH`, `DAY`, `HOUR`, `MINUTE` and `SECOND` and the functions the converter translates.

```java
CelCompiler compiler = CelCompilerFactory.standardCelCompilerBuilder()
    .addLibraries(SqlTypes.library())
    .addVar("birthday", SqlTypes.DATE)          // a DATE column
    .addVar("fixed_time", SqlTypes.TIME)        // a TIME column
    .addVar("scheduled_at", SqlTypes.DATETIME)  // a DATETIME (PostgreSQL: TIMESTAMP) column
    .build();
Cel2Sql.convert(compiler.compile("birthday + interval(1, MONTH) > date(\"2000-01-01\")").getAst());
// birthday + INTERVAL '1 MONTH' > DATE('2000-01-01')
```

| CEL | PostgreSQL output | Elsewhere |
|---|---|---|
| `interval(1, MONTH)` | `INTERVAL '1 MONTH'` | `INTERVAL 1 MONTH`; SQLite `'+'\|\|1\|\|' months'` |
| `interval(-2, DAY)` | `INTERVAL '-2 DAY'` | `INTERVAL -2 DAY`; DuckDB `INTERVAL (-2) DAY`; SQLite `(-2)\|\|' days'` |
| `interval(age - 19, DAY)`, or any bound quantity | `(age - 19) * INTERVAL '1 DAY'` | MySQL, BigQuery, OpenSearch `INTERVAL age - 19 DAY`; DuckDB `INTERVAL (age - 19) DAY`; Spark `(age - 19) * INTERVAL 1 DAY`; SQLite `(age - 19)\|\|' days'` |
| `birthday + interval(1, MONTH)`, `-` | `birthday + INTERVAL '1 MONTH'` | SQLite `date(birthday, '+'\|\|1\|\|' months')` (`time()`, `datetime()` for those types), a subtraction negating the quantity: `'-'\|\|1\|\|' months'`, `-(age - 19)\|\|' days'`; OpenSearch `DATE_ADD(...)`, `DATE_SUB(...)` |
| `fixed_time + interval(1, HOUR)`, `-` | `fixed_time + INTERVAL '1 HOUR'` | BigQuery `TIME_ADD(fixed_time, INTERVAL 1 HOUR)`, `TIME_SUB(...)` (its interval operators take no `TIME`); OpenSearch `CAST(DATE_ADD(fixed_time, INTERVAL 1 HOUR) AS TIME)` (`DATE_ADD` of a `TIME` is a `TIMESTAMP`); SQLite `time(fixed_time, '+'\|\|1\|\|' hours')`. Spark needs 4.1 or later for a `TIME` |
| `birthday > date("2000-01-01")` (also `<`, `<=`, `>=`, `==`, `!=` between values of one type) | `birthday > DATE('2000-01-01')` | the same |
| `time("12:00:00")` | `CAST('12:00:00' AS TIME)` | SQLite `TIME('12:00:00')` |
| `datetime("2024-01-15 09:30:00")` | `CAST(... AS TIMESTAMP)` | MySQL, BigQuery `CAST(... AS DATETIME)`; Spark `AS TIMESTAMP_NTZ`; SQLite `DATETIME(...)` |
| `datetime(birthday, fixed_time)` | `(birthday + fixed_time)` | MySQL `TIMESTAMP(d, t)`; BigQuery `DATETIME(d, t)`; SQLite `DATETIME(d \|\| ' ' \|\| t)`; OpenSearch `TIMESTAMP(d, t)` |
| `current_date()` | `CURRENT_DATE` | the same |
| `current_datetime("UTC")` | `(CURRENT_TIMESTAMP AT TIME ZONE 'UTC')` | MySQL `CONVERT_TZ(UTC_TIMESTAMP(), '+00:00', tz)`; BigQuery `CURRENT_DATETIME(tz)`; refused on SQLite and OpenSearch |
| `timestamp(scheduled_at, "Asia/Tokyo")` (a `timestamp`) | `scheduled_at AT TIME ZONE 'Asia/Tokyo'` | MySQL `CONVERT_TZ(dt, tz, '+00:00')`; BigQuery `TIMESTAMP(dt, tz)`; Spark `to_utc_timestamp(dt, tz)`; refused on SQLite and OpenSearch |
| `birthday.getFullYear()`, `getMonth()`, `getDayOfMonth()` (`DATE`, `DATETIME`); `getHours()`, `getMinutes()`, `getSeconds()` (`TIME`, `DATETIME`) | as the timestamp accessors: `EXTRACT(MONTH FROM birthday) - 1` | as the timestamp accessors |

A date part is only the unit of `interval()`; anywhere else it is refused. A function of one of
these names that `SqlTypes.library()` did not declare is refused, as any unknown function is.
`Dialect.writeDateIntervalArithmetic` and `Dialect.writeSqlTypeFunction` are the hooks a custom
dialect overrides.

### Resource Limits

cel2sql4j enforces several caps to keep generated SQL safe and bounded:

| Limit | Default | Configurable | Purpose |
|---|---|---|---|
| Recursion depth | 100 | `withMaxDepth(int)` | Prevent stack overflow on deeply nested CEL: 200 deep fails with the limit on every dialect on a 512 KiB thread stack, half the JVM default |
| SQL output length | 50 000 chars | `withMaxOutputLength(int)` | Cap total generated SQL size; in the parameterized conversion the bound values count too (bytes excepted), so both conversions of one expression fail alike |
| Byte literal length (inline mode) | 10 000 bytes | constant | Prevent CWE-400 hex expansion (parameterized mode bypasses this — bytes go straight to JDBC) |
| `format()` string length | 1 000 chars | constant | Bound expansion in formatted SQL |

## Supported Dialects

| Dialect | Placeholders | Regex | Arrays | JSON | Index Types |
|---------|-------------|-------|--------|------|-------------|
| **PostgreSQL** | `$1, $2` | `~` / `~*` (POSIX) | `ANY()`, `UNNEST()` | `->`, `->>`, `jsonb_` | BTREE, GIN |
| **MySQL** | `?, ?` | `REGEXP` (ICU) | JSON functions | `->`, `->>`, `JSON_` | BTREE, FULLTEXT |
| **SQLite** | `?, ?` | Not supported | JSON functions | `->`, `->>`, `json_` | BTREE |
| **DuckDB** | `$1, $2` | `regexp_matches()` (RE2) | `ANY()`, `UNNEST()` | `->`, `->>`, `json_` | ART |
| **BigQuery** | `@p1, @p2` | `REGEXP_CONTAINS` | `UNNEST()`, arrays | `JSON_VALUE`, `JSON_QUERY` | CLUSTERING, SEARCH_INDEX |
| **Apache Spark** | `?, ?` | `RLIKE` (Java regex) | `array()`, `array_contains` | `get_json_object`, `from_json` | storage-specific (none emitted) |
| **OpenSearch** | `?, ?` | `(x REGEXP '[\\s\\S]*(?:p)[\\s\\S]*') = 1` (Java regex) | `IN (...)` of a literal list; `exists()` as `field = v` or `nested(list.f, list) = v` | dot path (`a.b.c`) | none (OpenSearch indexes every field) |

## CEL Expression Examples

| CEL Expression | PostgreSQL Output |
|---|---|
| `age > 21` | `age > 21` |
| `name == "alice"` | `name = 'alice'` |
| `active == true` | `active = TRUE` |
| `name == "a" && age > 18` | `name = 'a' AND age > 18` |
| `status == "active" \|\| role == "admin"` | `status = 'active' OR role = 'admin'` |
| `email.startsWith("admin")` | `email LIKE 'admin%' ESCAPE E'\\'` |
| `name.contains("test")` | `POSITION('test' IN name) > 0` |
| `name.matches("^a.*z$")` | `name ~ '^a.*z$'` |
| `"admin" in roles` | `'admin' = ANY(roles)` |
| `scores.all(s, s >= 60)` | `NOT EXISTS (SELECT 1 FROM UNNEST(scores) AS s WHERE NOT (s >= 60))` |
| `age > 18 ? "adult" : "minor"` | `CASE age > 18 WHEN TRUE THEN 'adult' WHEN FALSE THEN 'minor' END` |

## Building from Source

```bash
# Clone the repository
git clone https://github.com/SPANDigital/cel2sql4j.git
cd cel2sql4j

# Build
./gradlew build

# Run tests
./gradlew test

# Run a single test class
./gradlew test --tests "com.spandigital.cel2sql.Cel2SqlBasicTest"
```

**Requirements:** Java 17 or later.

## Conformance suite

cel2sql4j is tested against [cel2sql-conformance](https://github.com/SPANDigital/cel2sql-conformance),
the test cases it shares with the rest of [the cel2sql family](#the-cel2sql-family). Each case is a CEL
expression, the SQL it must become on each dialect, and the rows that SQL must select on a real
database. The suite's `SPEC.md` defines the format and what a runner must do.

| Path | Contents |
|---|---|
| `conformance/cases/`, `environments.yaml`, `fixtures/`, `SPEC.md` | A verbatim copy of the suite. Never edited here. |
| `conformance/VERSION` | The suite tag or commit that copy was taken from. |
| `conformance/gaps.yaml` | The cases cel2sql4j is known to fail, each with the reason. |
| `scripts/sync-conformance.sh [ref]` | Replaces the copy with the suite at `ref` (default: the ref in `VERSION`). |
| `scripts/sync-reserved-words.sh` | Regenerates each dialect's reserved words (`src/main/resources/.../dialect/reserved-words/`) from the appendix "Reserved words" of `conformance/SPEC.md`; `ReservedWordsSpecTest` fails when they differ. |

```bash
./gradlew test --tests "*ConformanceTest*"                 # SQL text, parameters and errors, all dialects
./gradlew integrationTest --tests "*ConformanceRows*"      # the same, plus rows, on PostgreSQL, MySQL, SQLite and DuckDB
CEL2SQL4J_TEST_OPENSEARCH=1 ./gradlew integrationTest     # also rows on OpenSearch 3.5.0 (a container)
CEL2SQL4J_OPENSEARCH_URL=http://localhost:9200 ./gradlew integrationTest   # or on a running node
```

Both are part of `./gradlew build` and `./gradlew integrationTest`, and both print a summary per
dialect. A case that fails without being listed in `gaps.yaml` fails the build, and so does a
listed case that passes: to close a gap, fix the library and remove its entry in the same change.
Listed cases are reported as skipped tests with the reason, never as passes. cel2sql4j has every
capability the suite defines, `sql-date-types` included (`SqlTypes`), so no case is skipped for a
missing one. The OpenSearch rows checks
are opt-in, since the node is large and slow to start: the suite's `fixtures/opensearch` indices are
loaded into it, and a query that the SQL plugin runs only on its legacy engine fails.

## Contributing

Issues and pull requests are welcome on [GitHub](https://github.com/SPANDigital/cel2sql4j). Run `./gradlew build` and `./gradlew integrationTest` before opening a pull request (see [Building from Source](#building-from-source) and [Conformance suite](#conformance-suite)). `conformance/cases/`, `environments.yaml`, `fixtures/` and `SPEC.md` are a copy of the suite and are never edited here: if a case looks wrong, report it to [cel2sql-conformance](https://github.com/SPANDigital/cel2sql-conformance).

## The cel2sql family

cel2sql is implemented in five languages. Every implementation converts CEL to SQL for the same seven dialects — PostgreSQL, MySQL, SQLite, DuckDB, BigQuery, Spark and OpenSearch — and is held to the same [conformance suite](https://github.com/SPANDigital/cel2sql-conformance): each case is a CEL expression, the SQL it must become on each dialect, and the rows that SQL must select on a real database.

| Language | Repository | Package | Install |
|---|---|---|---|
| Go (the original) | [cel2sql](https://github.com/SPANDigital/cel2sql) | [`github.com/spandigital/cel2sql/v4`](https://pkg.go.dev/github.com/spandigital/cel2sql/v4) | `go get github.com/spandigital/cel2sql/v4` |
| Python | [pycel2sql](https://github.com/SPANDigital/pycel2sql) | [`pycel2sql`](https://pypi.org/project/pycel2sql/) | `pip install pycel2sql` |
| Java — this library | [cel2sql4j](https://github.com/SPANDigital/cel2sql4j) | [`com.spandigital:cel2sql4j`](https://central.sonatype.com/artifact/com.spandigital/cel2sql4j) | Gradle or Maven, see the cel2sql4j README |
| .NET | [Cel2Sql.NET](https://github.com/SPANDigital/Cel2Sql.NET) | `Cel2Sql` (not yet on NuGet) | build from source |
| Rust | [cel2sql-rs](https://github.com/SPANDigital/cel2sql-rs) | [`cel2sql`](https://crates.io/crates/cel2sql) | `cargo add cel2sql` |

This library pins suite [v0.34.0](https://github.com/SPANDigital/cel2sql-conformance/releases/tag/v0.34.0) in `conformance/VERSION` and passes every case. See how every implementation does on each case on the [parity page](https://spandigital.github.io/cel2sql-conformance/parity.html), and this library's known gaps in [`conformance/gaps.yaml`](conformance/gaps.yaml).

## License

[MIT](LICENSE) &copy; Span Digital
