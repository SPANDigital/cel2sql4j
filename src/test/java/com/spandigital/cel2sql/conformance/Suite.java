package com.spandigital.cel2sql.conformance;

import org.yaml.snakeyaml.LoaderOptions;
import org.yaml.snakeyaml.Yaml;
import org.yaml.snakeyaml.constructor.SafeConstructor;
import org.yaml.snakeyaml.representer.Representer;
import org.yaml.snakeyaml.DumperOptions;
import org.yaml.snakeyaml.resolver.Resolver;

import java.io.IOException;
import java.io.Reader;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Stream;

/**
 * The data of the shared cel2sql conformance suite, as pinned under {@code conformance/}.
 *
 * <p>{@code cases/}, {@code environments.yaml} and {@code fixtures/} are a verbatim copy of
 * <a href="https://github.com/SPANDigital/cel2sql-conformance">cel2sql-conformance</a> at the ref
 * recorded in {@code conformance/VERSION} (see {@code scripts/sync-conformance.sh}). The suite's
 * SPEC.md is normative. {@code gaps.yaml} belongs to this repository.</p>
 *
 * <p>Unknown fields are ignored on purpose: SPEC.md lets a minor release add optional fields
 * without breaking an older runner.</p>
 */
public final class Suite {

    /** Every dialect the suite defines, in reporting order. */
    public static final List<String> DIALECTS =
        List.of("postgresql", "mysql", "sqlite", "duckdb", "bigquery", "spark", "opensearch");

    /**
     * The dialects whose SQL the suite also executes. The first four load
     * {@code fixtures/ddl/<engine>.sql}; OpenSearch loads {@code fixtures/opensearch} and runs
     * only where a node is available.
     */
    public static final List<String> ENGINES = List.of("postgresql", "mysql", "sqlite", "duckdb", "opensearch");

    /** One test case. */
    public record Case(
        String id,
        String cel,
        String env,
        List<String> requires,
        Map<String, String> sql,
        Params params,
        ErrorSpec error,
        Map<String, String> unsupported,
        Rows rows
    ) {
        /** The part of the id before the slash: the case file's name. */
        public String group() {
            return id.substring(0, id.indexOf('/'));
        }

        /** The part of the id after the slash. */
        public String name() {
            return id.substring(id.indexOf('/') + 1);
        }
    }

    /** Expected output of the parameterized conversion. */
    public record Params(Map<String, String> sql, List<ParamValue> values) {}

    /** One expected parameter: a type name from SPEC.md and the value as written in the suite. */
    public record ParamValue(String type, String text) {}

    /** Dialects on which conversion must fail, and optionally the kind of failure. */
    public record ErrorSpec(String kind, List<String> dialects) {}

    /** The rows the generated SQL must select. */
    public record Rows(String dataset, List<Long> ids, Map<String, String> except) {}

    /** One entry of {@code environments.yaml}. */
    public record Environment(
        String dataset,
        List<String> requires,
        Map<String, String> variables,
        List<String> functions,
        Map<String, List<Map<String, String>>> schemas,
        Map<String, String> columnAliases
    ) {}

    /** One entry of {@code gaps.yaml}. */
    public static final class Gap {
        private final String id;
        private final List<String> dialects;
        private final String reason;
        private final String issue;
        private int matched;

        Gap(String id, List<String> dialects, String reason, String issue) {
            this.id = id;
            this.dialects = dialects;
            this.reason = reason;
            this.issue = issue;
        }

        public String id() { return id; }
        /** Empty when the gap covers every dialect. */
        public List<String> dialects() { return dialects; }
        public String reason() { return reason; }
        public String issue() { return issue; }

        public boolean covers(String dialect) {
            return dialects.isEmpty() || dialects.contains(dialect);
        }

        /** Records that this entry covered one case on one dialect in the run. */
        void markMatched() { matched++; }
        int matched() { return matched; }
    }

    private final Path dir;
    private final String version;
    private final List<Case> cases;
    private final Map<String, Environment> environments;
    private final Set<String> datasets;
    private final List<Gap> gaps;

    private Suite(Path dir, String version, List<Case> cases, Map<String, Environment> environments,
                  Set<String> datasets, List<Gap> gaps) {
        this.dir = dir;
        this.version = version;
        this.cases = cases;
        this.environments = environments;
        this.datasets = datasets;
        this.gaps = gaps;
    }

    public Path dir() { return dir; }
    public String version() { return version; }
    public List<Case> cases() { return cases; }
    public Map<String, Environment> environments() { return environments; }
    public Set<String> datasets() { return datasets; }
    public List<Gap> gaps() { return gaps; }

    /** The path of {@code fixtures/ddl/<engine>.sql}. */
    public Path ddl(String engine) {
        return dir.resolve("fixtures").resolve("ddl").resolve(engine + ".sql");
    }

    /**
     * The directory holding the pinned suite: the {@code conformance.dir} system property, which
     * the Gradle build sets, or {@code conformance} under the working directory.
     */
    public static Path defaultDir() {
        return Path.of(System.getProperty("conformance.dir", "conformance")).toAbsolutePath();
    }

    /** Loads the suite and this repository's gaps. Each call returns fresh {@link Gap} objects. */
    public static Suite load(Path dir) {
        List<Case> cases = loadCases(dir.resolve("cases"));
        Map<String, Environment> environments = loadEnvironments(dir.resolve("environments.yaml"));
        Set<String> datasets = asMap(readYaml(dir.resolve("fixtures").resolve("datasets.yaml")),
            "fixtures/datasets.yaml").keySet();
        List<Gap> gaps = loadGaps(dir.resolve("gaps.yaml"));
        String version;
        try {
            version = Files.readString(dir.resolve("VERSION"), StandardCharsets.UTF_8).strip();
        } catch (IOException e) {
            version = "(VERSION missing)";
        }
        return new Suite(dir, version, cases, environments, datasets, gaps);
    }

    // ===== YAML =====

    /**
     * A resolver that gives every plain scalar the string tag.
     *
     * <p>SnakeYAML implements YAML 1.1, whose implicit typing would turn an expected SQL text
     * such as {@code TRUE}, {@code 1} or {@code NULL} into a Boolean, an Integer or a null. Every
     * scalar is therefore read as the characters written, and the few typed fields ({@code int},
     * {@code double}, {@code bool}, {@code ids}) are parsed where they are used.</p>
     */
    private static final class StringsOnlyResolver extends Resolver {
        @Override
        protected void addImplicitResolvers() {
            // none: every plain scalar stays a string
        }
    }

    /** Parses one YAML document with SnakeYAML's safe constructor: no arbitrary Java types. */
    static Object parseYaml(Reader reader) {
        LoaderOptions loaderOptions = new LoaderOptions();
        loaderOptions.setAllowDuplicateKeys(false);
        DumperOptions dumperOptions = new DumperOptions();
        Yaml yaml = new Yaml(new SafeConstructor(loaderOptions), new Representer(dumperOptions),
            dumperOptions, loaderOptions, new StringsOnlyResolver());
        return yaml.load(reader);
    }

    private static Object readYaml(Path path) {
        try (Reader reader = Files.newBufferedReader(path, StandardCharsets.UTF_8)) {
            return parseYaml(reader);
        } catch (IOException e) {
            throw new UncheckedIOException("read " + path, e);
        } catch (RuntimeException e) {
            throw new IllegalStateException("parse " + path + ": " + e.getMessage(), e);
        }
    }

    private static List<Case> loadCases(Path casesDir) {
        List<Path> files;
        try (Stream<Path> stream = Files.list(casesDir)) {
            files = stream.filter(p -> p.getFileName().toString().endsWith(".yaml")).sorted().toList();
        } catch (IOException e) {
            throw new UncheckedIOException("list " + casesDir, e);
        }
        if (files.isEmpty()) {
            throw new IllegalStateException("no case files under " + casesDir);
        }
        List<Case> all = new ArrayList<>();
        Set<String> seen = new HashSet<>();
        for (Path file : files) {
            String fileName = file.getFileName().toString();
            String group = fileName.substring(0, fileName.length() - ".yaml".length());
            for (Object item : asList(readYaml(file), fileName)) {
                Map<String, Object> m = asMap(item, fileName);
                String id = string(m.get("id"), fileName + ": id");
                if (id == null || !id.startsWith(group + "/") || id.indexOf('/') != id.lastIndexOf('/')) {
                    throw new IllegalStateException(fileName + ": case id \"" + id + "\" is not " + group + "/<name>");
                }
                if (!seen.add(id)) {
                    throw new IllegalStateException(fileName + ": duplicate case id \"" + id + "\"");
                }
                all.add(parseCase(id, m));
            }
        }
        return List.copyOf(all);
    }

    private static Case parseCase(String id, Map<String, Object> m) {
        String cel = string(m.get("cel"), id + ": cel");
        String env = string(m.get("env"), id + ": env");
        if (cel == null || env == null) {
            throw new IllegalStateException(id + ": cel and env are required");
        }
        Params params = null;
        if (m.get("params") != null) {
            Map<String, Object> p = asMap(m.get("params"), id + ": params");
            List<ParamValue> values = new ArrayList<>();
            for (Object v : asList(p.get("values"), id + ": params.values")) {
                Map<String, Object> one = asMap(v, id + ": params.values");
                if (one.size() != 1) {
                    throw new IllegalStateException(id + ": a parameter value must be a one-entry map, got " + one);
                }
                Map.Entry<String, Object> e = one.entrySet().iterator().next();
                values.add(new ParamValue(e.getKey(), string(e.getValue(), id + ": params.values")));
            }
            params = new Params(stringMap(p.get("sql"), id + ": params.sql"), List.copyOf(values));
        }
        ErrorSpec error = null;
        if (m.get("error") != null) {
            Map<String, Object> e = asMap(m.get("error"), id + ": error");
            error = new ErrorSpec(string(e.get("kind"), id + ": error.kind"),
                stringList(e.get("dialects"), id + ": error.dialects"));
        }
        Rows rows = null;
        if (m.get("rows") != null) {
            Map<String, Object> r = asMap(m.get("rows"), id + ": rows");
            List<Long> ids = new ArrayList<>();
            for (String s : stringList(r.get("ids"), id + ": rows.ids")) {
                ids.add(Long.parseLong(s));
            }
            rows = new Rows(string(r.get("dataset"), id + ": rows.dataset"), List.copyOf(ids),
                stringMap(r.get("except"), id + ": rows.except"));
        }
        return new Case(id, cel, env,
            stringList(m.get("requires"), id + ": requires"),
            stringMap(m.get("sql"), id + ": sql"),
            params, error,
            stringMap(m.get("unsupported"), id + ": unsupported"),
            rows);
    }

    private static Map<String, Environment> loadEnvironments(Path path) {
        Map<String, Environment> out = new LinkedHashMap<>();
        asMap(readYaml(path), "environments.yaml").forEach((name, value) -> {
            String where = "environments.yaml: " + name;
            Map<String, Object> m = asMap(value, where);
            Map<String, List<Map<String, String>>> schemas = new LinkedHashMap<>();
            if (m.get("schemas") != null) {
                asMap(m.get("schemas"), where + ": schemas").forEach((table, fields) -> {
                    List<Map<String, String>> parsed = new ArrayList<>();
                    for (Object f : asList(fields, where + ": schemas." + table)) {
                        parsed.add(stringMap(f, where + ": schemas." + table));
                    }
                    schemas.put(table, List.copyOf(parsed));
                });
            }
            out.put(name, new Environment(
                string(m.get("dataset"), where + ": dataset"),
                stringList(m.get("requires"), where + ": requires"),
                stringMap(m.get("variables"), where + ": variables"),
                stringList(m.get("functions"), where + ": functions"),
                schemas,
                stringMap(m.get("column_aliases"), where + ": column_aliases")));
        });
        return out;
    }

    private static List<Gap> loadGaps(Path path) {
        Object doc = readYaml(path);
        List<Gap> gaps = new ArrayList<>();
        if (doc == null) {
            return gaps; // a file holding only comments: no known gaps
        }
        for (Object item : asList(doc, "gaps.yaml")) {
            Map<String, Object> m = asMap(item, "gaps.yaml");
            String reason = string(m.get("reason"), "gaps.yaml: reason");
            gaps.add(new Gap(
                string(m.get("id"), "gaps.yaml: id"),
                stringList(m.get("dialects"), "gaps.yaml: dialects"),
                reason == null ? "" : reason.strip(),
                string(m.get("issue"), "gaps.yaml: issue")));
        }
        return gaps;
    }

    // ===== typed access to the parsed document =====

    @SuppressWarnings("unchecked")
    private static Map<String, Object> asMap(Object o, String where) {
        if (o instanceof Map<?, ?> m) {
            return (Map<String, Object>) m;
        }
        throw new IllegalStateException(where + ": expected a mapping, got " + describe(o));
    }

    private static List<?> asList(Object o, String where) {
        if (o == null) {
            return List.of();
        }
        if (o instanceof List<?> l) {
            return l;
        }
        throw new IllegalStateException(where + ": expected a sequence, got " + describe(o));
    }

    private static String string(Object o, String where) {
        if (o == null) {
            return null;
        }
        if (o instanceof String s) {
            return s;
        }
        throw new IllegalStateException(where + ": expected a scalar, got " + describe(o));
    }

    private static List<String> stringList(Object o, String where) {
        List<String> out = new ArrayList<>();
        for (Object item : asList(o, where)) {
            out.add(string(item, where));
        }
        return List.copyOf(out);
    }

    private static Map<String, String> stringMap(Object o, String where) {
        Map<String, String> out = new LinkedHashMap<>();
        if (o != null) {
            asMap(o, where).forEach((k, v) -> out.put(k, string(v, where + "." + k)));
        }
        return out;
    }

    private static String describe(Object o) {
        return o == null ? "nothing" : o.getClass().getSimpleName();
    }
}
