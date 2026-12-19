package com.spandigital.cel2sql.conformance;

import com.spandigital.cel2sql.Cel2Sql;
import com.spandigital.cel2sql.ConvertOptions;
import com.spandigital.cel2sql.ConvertResult;
import com.spandigital.cel2sql.dialect.Dialect;
import com.spandigital.cel2sql.dialect.bigquery.BigQueryDialect;
import com.spandigital.cel2sql.dialect.duckdb.DuckDbDialect;
import com.spandigital.cel2sql.dialect.mysql.MySqlDialect;
import com.spandigital.cel2sql.dialect.opensearch.OpenSearchDialect;
import com.spandigital.cel2sql.dialect.postgres.PostgresDialect;
import com.spandigital.cel2sql.dialect.spark.SparkDialect;
import com.spandigital.cel2sql.dialect.sqlite.SqliteDialect;
import com.spandigital.cel2sql.error.ConversionException;
import dev.cel.common.CelAbstractSyntaxTree;
import dev.cel.common.CelValidationException;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.DynamicContainer;
import org.junit.jupiter.api.DynamicNode;
import org.junit.jupiter.api.DynamicTest;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.function.Supplier;
import java.util.stream.Stream;

/**
 * Runs the shared cel2sql conformance suite against this library, following the suite's SPEC.md.
 *
 * <p>One case on one dialect is one unit: its text, parameter and rows checks pass or fail
 * together, and {@code gaps.yaml} lists units. They are not split because SPEC.md defines a gap
 * per case and dialect, and because the checks are not independent: a rows failure is nearly
 * always the same defect as a text difference seen from the other side.</p>
 *
 * <p>The runner is used twice. The unit tests run it over every dialect with no database, so the
 * rows checks are reported as not run. The integration tests run it over the four engines with
 * live databases, so there a unit also covers its rows checks.</p>
 */
public final class ConformanceRunner {

    /** The databases the rows checks run on. */
    public interface RowsEngines {
        /** Why rows checks cannot run on the engine, or null when they can. */
        String unavailable(String engine);

        /**
         * Runs {@code query} in the session that loaded the fixtures and returns the ids it
         * selects. {@code params} is null for inline SQL and the bound values otherwise.
         */
        List<Long> queryIds(String engine, String query, List<Object> params) throws Exception;
    }

    /** A {@link RowsEngines} that runs nothing, for the unit tests. */
    public static RowsEngines noEngines(String reason) {
        return new RowsEngines() {
            @Override
            public String unavailable(String engine) {
                return reason;
            }

            @Override
            public List<Long> queryIds(String engine, String query, List<Object> params) {
                throw new IllegalStateException(reason);
            }
        };
    }

    /** The dialects this library implements: all seven of the suite's. */
    private static final Map<String, Supplier<Dialect>> PORT_DIALECTS = Map.of(
        "postgresql", PostgresDialect::new,
        "mysql", MySqlDialect::new,
        "sqlite", SqliteDialect::new,
        "duckdb", DuckDbDialect::new,
        "bigquery", BigQueryDialect::new,
        "spark", SparkDialect::new,
        "opensearch", OpenSearchDialect::new);

    private static final String KIND_COMPILE_ERROR = "compile-error";
    private static final String SKIP_NOT_IMPLEMENTED = "dialect not implemented";
    private static final String SKIP_NOT_ASSERTED = "not asserted by the suite on this dialect";
    private static final String SKIP_UNSUPPORTED = "unsupported by the suite on this dialect";
    private static final String SKIP_GAP_UNVERIFIED = "listed in gaps.yaml, not verifiable without the rows check";

    private enum Outcome { PASSED, EXPECTED_FAILURE, SKIPPED, FAILED }

    private final String runName;
    private final Suite suite;
    private final List<String> dialects;
    private final RowsEngines engines;
    private final Map<String, List<Suite.Gap>> gapsById = new HashMap<>();
    private final Map<String, CompiledCase> compiled = new HashMap<>();
    private final Map<String, Environments.Built> environments = new HashMap<>();

    // Tally, per dialect.
    private final Map<String, Map<Outcome, Integer>> counts = new LinkedHashMap<>();
    private final Map<String, Map<String, Integer>> skipReasons = new LinkedHashMap<>();
    private final Map<String, Integer> rowsInline = new LinkedHashMap<>();
    private final Map<String, Integer> rowsParams = new LinkedHashMap<>();

    /**
     * @param runName  names the run in the summary and in the summary file
     * @param dialects the dialects to run, a subset of {@link Suite#DIALECTS}
     * @param engines  where rows checks run
     */
    public ConformanceRunner(String runName, Suite suite, List<String> dialects, RowsEngines engines) {
        this.runName = runName;
        this.suite = suite;
        this.dialects = List.copyOf(dialects);
        this.engines = engines;
        for (Suite.Gap gap : suite.gaps()) {
            gapsById.computeIfAbsent(gap.id(), k -> new ArrayList<>()).add(gap);
        }
        for (String d : dialects) {
            counts.put(d, new LinkedHashMap<>());
            skipReasons.put(d, new TreeMap<>());
        }
    }

    /**
     * The dynamic tests: a check of {@code gaps.yaml} itself, then
     * {@code <group> / <name> / <dialect>} for every unit, then a last test that fails for gap
     * entries that matched nothing and writes the summary.
     */
    public Stream<DynamicNode> tests() {
        List<DynamicNode> nodes = new ArrayList<>();
        nodes.add(DynamicTest.dynamicTest("gaps.yaml is well-formed", this::checkGapsFile));

        Map<String, List<Suite.Case>> byGroup = new LinkedHashMap<>();
        for (Suite.Case c : suite.cases()) {
            byGroup.computeIfAbsent(c.group(), k -> new ArrayList<>()).add(c);
        }
        byGroup.forEach((group, cases) -> nodes.add(DynamicContainer.dynamicContainer(group,
            cases.stream().map(c -> DynamicContainer.dynamicContainer(c.name(),
                dialects.stream().map(d -> DynamicTest.dynamicTest(d, () -> runUnit(c, d))))))));

        nodes.add(DynamicTest.dynamicTest("gaps.yaml entries all matched; summary", this::finishRun));
        return nodes.stream();
    }

    // ===== gaps.yaml =====

    private void checkGapsFile() {
        Set<String> known = new TreeSet<>();
        suite.cases().forEach(c -> known.add(c.id()));
        List<String> problems = new ArrayList<>();
        for (Suite.Gap gap : suite.gaps()) {
            if (gap.id() == null || !known.contains(gap.id())) {
                problems.add("\"" + gap.id() + "\" is not a case in the suite; remove the entry");
            }
            if (gap.reason().isBlank()) {
                problems.add("\"" + gap.id() + "\" has no reason");
            }
            for (String d : gap.dialects()) {
                if (!Suite.DIALECTS.contains(d)) {
                    problems.add("\"" + gap.id() + "\" lists unknown dialect \"" + d + "\"");
                }
            }
        }
        if (!problems.isEmpty()) {
            Assertions.fail("gaps.yaml:\n  " + String.join("\n  ", problems));
        }
    }

    private void finishRun() {
        String summary = summary();
        System.out.println(summary);
        writeSummary(summary);

        List<String> unmatched = new ArrayList<>();
        for (Suite.Gap gap : suite.gaps()) {
            // An entry that names only dialects outside this run cannot match here.
            boolean inScope = gap.dialects().isEmpty() || gap.dialects().stream().anyMatch(dialects::contains);
            if (inScope && gap.matched() == 0) {
                unmatched.add("the entry for \"" + gap.id() + "\" (dialects " + gap.dialects()
                    + ") matched no asserted case and dialect; remove it");
            }
        }
        if (!unmatched.isEmpty()) {
            Assertions.fail("gaps.yaml:\n  " + String.join("\n  ", unmatched));
        }
    }

    // ===== one unit =====

    /** What the checks for one case on one dialect found. */
    private static final class UnitResult {
        String skip;            // non-null: the unit is not asserted, and why
        String skipDetail;      // more about the skip, for the test report only
        final List<String> failures = new ArrayList<>();
        String rowsSkipped;     // non-null: a rows check applied but could not be executed, and why

        void fail(String message) {
            failures.add(message);
        }
    }

    private record CompiledCase(Environments.Built env, CelAbstractSyntaxTree ast, CelValidationException compileError) {}

    private void runUnit(Suite.Case c, String d) {
        UnitResult u = new UnitResult();
        try {
            check(u, c, d);
        } catch (Environments.UnknownTypeException e) {
            // A mistake in the suite or in this runner, never a gap: fail loudly.
            count(d, Outcome.FAILED);
            throw new AssertionError(c.id() + ": cannot build environment \"" + c.env() + "\": " + e.getMessage(), e);
        }
        finish(c, d, u);
    }

    private void check(UnitResult u, Suite.Case c, String d) {
        if (!PORT_DIALECTS.containsKey(d)) {
            u.skip = SKIP_NOT_IMPLEMENTED;
            return;
        }
        // A missing capability skips the case on every dialect. It is not a gap.
        Suite.Environment envSpec = suite.environments().get(c.env());
        List<String> needs = new ArrayList<>();
        if (envSpec != null) {
            needs.addAll(envSpec.requires());
        }
        needs.addAll(c.requires());
        for (String need : needs) {
            if (!Capabilities.CLAIMED.contains(need)) {
                u.skip = "missing capability: " + need;
                return;
            }
        }
        if (c.unsupported().containsKey(d)) {
            u.skip = SKIP_UNSUPPORTED;
            u.skipDetail = c.unsupported().get(d);
            return;
        }
        String wantSql = c.sql().get(d);
        String wantParamSql = c.params() == null ? null : c.params().sql().get(d);
        boolean wantError = c.error() != null && c.error().dialects().contains(d);
        if (wantError && (wantSql != null || wantParamSql != null)) {
            u.fail("malformed case: " + d + " is listed under error and under sql/params");
            return;
        }
        if (!wantError && wantSql == null && wantParamSql == null) {
            u.skip = SKIP_NOT_ASSERTED;
            return;
        }
        if (envSpec == null) {
            throw new Environments.UnknownTypeException("it is not in environments.yaml");
        }

        CompiledCase cc = compile(c, envSpec);
        if (wantError) {
            checkError(u, c, d, cc);
            return;
        }
        if (cc.compileError() != null) {
            u.fail("CEL compile failed: " + cc.compileError().getMessage());
            return;
        }

        String gotSql = null;
        if (wantSql != null) {
            try {
                gotSql = Cel2Sql.convert(cc.ast(), options(d, cc));
                if (!gotSql.equals(wantSql)) {
                    u.fail("sql: text differs\n    want: " + wantSql + "\n    got:  " + gotSql);
                }
            } catch (ConversionException e) {
                u.fail("sql: conversion failed: " + describe(e));
            } catch (RuntimeException e) {
                u.fail("sql: conversion threw " + e);
            }
        }

        ConvertResult gotParams = null;
        if (wantParamSql != null) {
            try {
                gotParams = Cel2Sql.convertParameterized(cc.ast(), options(d, cc));
                if (!gotParams.sql().equals(wantParamSql)) {
                    u.fail("params: text differs\n    want: " + wantParamSql + "\n    got:  " + gotParams.sql());
                }
                List<String> want = describeWant(c.params().values());
                List<String> got = describeGot(gotParams.parameters());
                if (!want.equals(got)) {
                    u.fail("params: values differ\n    want: " + want + "\n    got:  " + got);
                }
            } catch (ConversionException e) {
                u.fail("params: conversion failed: " + describe(e));
            } catch (RuntimeException e) {
                u.fail("params: conversion threw " + e);
            }
        }

        // rows: SPEC.md asserts it on each engine listed under sql and not under rows.except,
        // using the SQL this library generated, and again with the parameterized SQL when the
        // case has params for the engine.
        if (c.rows() == null || wantSql == null || !Suite.ENGINES.contains(d) || c.rows().except().containsKey(d)) {
            return;
        }
        if (!suite.datasets().contains(c.rows().dataset())) {
            u.fail("rows: dataset \"" + c.rows().dataset() + "\" is not in fixtures/datasets.yaml");
            return;
        }
        String unavailable = engines.unavailable(d);
        if (unavailable != null) {
            u.rowsSkipped = unavailable;
            return;
        }
        if (gotSql != null) {
            rowsInline.merge(d, 1, Integer::sum);
            checkRows(u, d, "rows", c.rows(), gotSql, null);
        }
        if (gotParams != null) {
            rowsParams.merge(d, 1, Integer::sum);
            checkRows(u, d, "rows (parameterized)", c.rows(), gotParams.sql(), gotParams.parameters());
        }
    }

    private CompiledCase compile(Suite.Case c, Suite.Environment envSpec) {
        return compiled.computeIfAbsent(c.id(), id -> {
            boolean stringsExt = c.requires().contains("strings-ext") || c.requires().contains("format");
            Environments.Built env = environments.computeIfAbsent(c.env() + "|" + stringsExt,
                k -> Environments.build(c.env(), envSpec, stringsExt));
            try {
                return new CompiledCase(env, env.compiler().compile(c.cel()).getAst(), null);
            } catch (CelValidationException e) {
                return new CompiledCase(env, null, e);
            }
        });
    }

    /** The port's default options, plus the dialect and what the environment consists of. */
    private static ConvertOptions options(String d, CompiledCase cc) {
        return cc.env().options(PORT_DIALECTS.get(d).get());
    }

    /**
     * Asserts that conversion fails, in both the inline and the parameterized API.
     *
     * <p>This library has one {@link ConversionException} and cannot tell kinds of failure
     * apart, so, as SPEC.md prescribes, a kind other than {@code compile-error} is checked only
     * as "conversion failed". A compile failure satisfies only {@code compile-error} or an absent
     * kind, and {@code compile-error} is satisfied by nothing but a cel-java compile failure.</p>
     */
    private void checkError(UnitResult u, Suite.Case c, String d, CompiledCase cc) {
        String kind = c.error().kind();
        if (cc.compileError() != null) {
            if (kind != null && !kind.equals(KIND_COMPILE_ERROR)) {
                u.fail("error: want kind " + kind + ", but the expression failed to compile: "
                    + cc.compileError().getMessage());
            }
            return;
        }
        if (KIND_COMPILE_ERROR.equals(kind)) {
            u.fail("error: want a compile error, but the expression compiled");
            return;
        }
        try {
            String sql = Cel2Sql.convert(cc.ast(), options(d, cc));
            u.fail("error: convert succeeded, want failure\n    got:  " + sql);
        } catch (ConversionException expected) {
            // conversion failed, as required
        } catch (RuntimeException e) {
            u.fail("error: convert threw " + e + ", which is not a ConversionException");
        }
        try {
            ConvertResult result = Cel2Sql.convertParameterized(cc.ast(), options(d, cc));
            u.fail("error: convertParameterized succeeded, want failure\n    got:  " + result.sql());
        } catch (ConversionException expected) {
            // conversion failed, as required
        } catch (RuntimeException e) {
            u.fail("error: convertParameterized threw " + e + ", which is not a ConversionException");
        }
    }

    private void checkRows(UnitResult u, String engine, String label, Suite.Rows rows, String where, List<Object> params) {
        // The dataset name was checked against fixtures/datasets.yaml, and the condition is the
        // output under test: it must run exactly as generated.
        // On OpenSearch the index is aliased to its own name, as SPEC.md prescribes: the plugin's
        // current engine resolves the qualifier of product.metadata.brand only when it is an alias.
        String table = "opensearch".equals(engine) ? rows.dataset() + " AS " + rows.dataset() : rows.dataset();
        String query = "SELECT id FROM " + table + " WHERE " + where;
        Set<Long> want = new TreeSet<>(rows.ids());
        try {
            Set<Long> got = new TreeSet<>(engines.queryIds(engine, query, params));
            if (!want.equals(got)) {
                u.fail(label + ": selected ids " + got + ", want " + want + "\n    query: " + query
                    + (params == null ? "" : "\n    bound: " + describeGot(params)));
            }
        } catch (Exception e) {
            u.fail(label + ": query failed: " + String.valueOf(e.getMessage()).strip() + "\n    query: " + query
                + (params == null ? "" : "\n    bound: " + describeGot(params)));
        }
    }

    /** Applies the gaps rule to one unit, records its outcome, and reports it to JUnit. */
    private void finish(Suite.Case c, String d, UnitResult u) {
        Suite.Gap gap = null;
        for (Suite.Gap entry : gapsById.getOrDefault(c.id(), List.of())) {
            if (entry.covers(d)) {
                gap = entry;
            }
        }
        String failures = String.join("\n", u.failures);

        if (u.skip != null) {
            // A gap is for behaviour. An entry naming a dialect on which the case is not run is
            // a mistake; one with no dialects simply does not apply here.
            if (gap != null && !gap.dialects().isEmpty()) {
                count(d, Outcome.FAILED);
                Assertions.fail("gaps.yaml lists " + c.id() + " on " + d + ", but the case is not run there ("
                    + u.skip + "); remove the entry");
            }
            skip(d, u.skip);
            Assumptions.abort("skipped: " + u.skip + (u.skipDetail == null ? "" : " (" + u.skipDetail + ")"));
        } else if (!u.failures.isEmpty() && gap != null) {
            gap.markMatched();
            count(d, Outcome.EXPECTED_FAILURE);
            Assumptions.abort("expected failure (gaps.yaml): " + gap.reason() + "\n" + failures);
        } else if (!u.failures.isEmpty()) {
            count(d, Outcome.FAILED);
            Assertions.fail(c.id() + " on " + d + " failed and is not listed in gaps.yaml:\n" + failures);
        } else if (gap != null && u.rowsSkipped != null) {
            // The text matched, but the rows check that may be what fails did not run, so the
            // gap can neither be confirmed nor called stale.
            gap.markMatched();
            skip(d, SKIP_GAP_UNVERIFIED);
            Assumptions.abort("skipped: " + SKIP_GAP_UNVERIFIED + " (" + u.rowsSkipped + ")");
        } else if (gap != null) {
            gap.markMatched();
            count(d, Outcome.FAILED);
            Assertions.fail("stale gap: " + c.id() + " on " + d + " is listed in gaps.yaml but passes; "
                + "remove the entry (reason given: " + gap.reason() + ")");
        } else {
            count(d, Outcome.PASSED);
        }
    }

    private void count(String d, Outcome o) {
        counts.get(d).merge(o, 1, Integer::sum);
    }

    private void skip(String d, String reason) {
        count(d, Outcome.SKIPPED);
        skipReasons.get(d).merge(reason, 1, Integer::sum);
    }

    private static String describe(ConversionException e) {
        String details = e.getInternalDetails();
        return details == null || details.equals(e.getMessage()) ? e.getMessage() : e.getMessage() + " (" + details + ")";
    }

    // ===== parameter values =====

    // describeWant and describeGot put parameter values in one comparable form,
    // "<type>:<value>", so that both the type and the value are compared. Every Java integer
    // type is "int" and every floating-point type is "double".

    static List<String> describeWant(List<Suite.ParamValue> values) {
        List<String> out = new ArrayList<>();
        for (Suite.ParamValue v : values) {
            out.add(switch (v.type()) {
                case "string" -> "string:" + quote(v.text());
                case "int" -> "int:" + new BigInteger(v.text());
                case "double" -> "double:" + Double.parseDouble(v.text());
                case "bool" -> "bool:" + parseBool(v.text());
                case "bytes_hex" -> "bytes_hex:" + v.text().toLowerCase(Locale.ROOT);
                default -> "unknown value type in the suite: " + v.type();
            });
        }
        return out;
    }

    static List<String> describeGot(List<Object> values) {
        List<String> out = new ArrayList<>();
        for (Object v : values) {
            if (v == null) {
                out.add("null");
            } else if (v instanceof String s) {
                out.add("string:" + quote(s));
            } else if (v instanceof Long || v instanceof Integer || v instanceof Short || v instanceof Byte
                || v instanceof BigInteger) {
                out.add("int:" + v);
            } else if (v instanceof Double || v instanceof Float || v instanceof BigDecimal) {
                out.add("double:" + ((Number) v).doubleValue());
            } else if (v instanceof Boolean b) {
                out.add("bool:" + b);
            } else if (v instanceof byte[] bytes) {
                out.add("bytes_hex:" + HexFormat.of().formatHex(bytes));
            } else {
                out.add(v.getClass().getName() + ":" + v);
            }
        }
        return out;
    }

    private static boolean parseBool(String text) {
        if (text.equals("true") || text.equals("false")) {
            return Boolean.parseBoolean(text);
        }
        throw new IllegalStateException("not a bool in the suite: " + text);
    }

    private static String quote(String s) {
        StringBuilder b = new StringBuilder("\"");
        for (int i = 0; i < s.length(); i++) {
            char ch = s.charAt(i);
            switch (ch) {
                case '"' -> b.append("\\\"");
                case '\\' -> b.append("\\\\");
                case '\n' -> b.append("\\n");
                case '\r' -> b.append("\\r");
                case '\t' -> b.append("\\t");
                default -> {
                    if (ch < 0x20) {
                        b.append(String.format("\\u%04x", (int) ch));
                    } else {
                        b.append(ch);
                    }
                }
            }
        }
        return b.append('"').toString();
    }

    // ===== summary =====

    /** The per-dialect summary of the run so far. */
    public String summary() {
        StringBuilder b = new StringBuilder();
        b.append(String.format("conformance suite %s - %d cases - %s%n", suite.version(), suite.cases().size(), runName));
        b.append(String.format("%-11s %7s %13s %8s %7s  %s%n", "dialect", "passed", "expected-fail", "skipped", "failed",
            "skipped by reason"));
        for (String d : dialects) {
            Map<Outcome, Integer> n = counts.get(d);
            List<String> reasons = new ArrayList<>();
            skipReasons.get(d).forEach((reason, k) -> reasons.add(k + " " + reason));
            b.append(String.format("%-11s %7d %13d %8d %7d  %s%n", d,
                n.getOrDefault(Outcome.PASSED, 0), n.getOrDefault(Outcome.EXPECTED_FAILURE, 0),
                n.getOrDefault(Outcome.SKIPPED, 0), n.getOrDefault(Outcome.FAILED, 0),
                String.join("; ", reasons)));
        }
        b.append("rows checks executed (inline SQL / bound parameters):\n");
        for (String e : Suite.ENGINES) {
            if (!dialects.contains(e)) {
                continue;
            }
            String unavailable = engines.unavailable(e);
            if (unavailable != null) {
                b.append(String.format("%-11s not run: %s%n", e, unavailable));
            } else {
                b.append(String.format("%-11s %d / %d%n", e, rowsInline.getOrDefault(e, 0), rowsParams.getOrDefault(e, 0)));
            }
        }
        return b.toString();
    }

    /** Writes the summary to the file named by the {@code conformance.summary} system property. */
    private void writeSummary(String summary) {
        String target = System.getProperty("conformance.summary");
        if (target == null || target.isBlank()) {
            return;
        }
        try {
            Path path = Path.of(target);
            Files.createDirectories(path.getParent());
            Files.writeString(path, summary, StandardCharsets.UTF_8);
        } catch (IOException e) {
            throw new UncheckedIOException("write " + target, e);
        }
    }
}
