package com.spandigital.cel2sql.conformance;

import com.spandigital.cel2sql.Cel2Sql;
import com.spandigital.cel2sql.ConvertOptions;
import com.spandigital.cel2sql.dialect.postgres.PostgresDialect;
import com.spandigital.cel2sql.error.ConversionException;
import dev.cel.common.CelAbstractSyntaxTree;
import dev.cel.common.CelFunctionDecl;
import dev.cel.common.CelOverloadDecl;
import dev.cel.common.CelValidationException;
import dev.cel.common.types.CelType;
import dev.cel.common.types.OpaqueType;
import dev.cel.common.types.SimpleType;
import dev.cel.compiler.CelCompiler;
import dev.cel.compiler.CelCompilerFactory;
import dev.cel.parser.CelStandardMacro;

import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Set;

/**
 * The suite capabilities (SPEC.md, "Capabilities") this library has, each with a probe that
 * proves the claim either way.
 *
 * <p>A probe is a CEL expression that must compile and convert for PostgreSQL to SQL holding a
 * given fragment (or, for {@code type-check}, must be rejected by the type checker).
 * {@code ConformanceTest} runs every probe and fails when a probe's result disagrees with
 * {@link #CLAIMED}: a claimed capability whose probe fails, or an unclaimed one whose probe
 * passes. So the list cannot drift from what the library does.</p>
 */
public final class Capabilities {

    private Capabilities() {}

    /**
     * What cel2sql4j can do.
     *
     * <p>Absent: {@code sql-date-types}. The Go library declares the SQL DATE, TIME, DATETIME and
     * INTERVAL types and the functions {@code date()}, {@code interval()}, {@code current_date()}
     * and so on in its own packages; cel2sql4j declares none of them and its converter does not
     * translate those functions.</p>
     */
    public static final Set<String> CLAIMED =
        Set.of("regex", "matches-function", "format", "strings-ext", "native-arrays", "json", "object-types",
            "type-check");

    /** A probe: see the class comment. */
    public interface Probe {
        /** Returns null when the library shows the capability, otherwise why it does not. */
        String run(Suite suite);
    }

    /** Every capability SPEC.md defines, with its probe. */
    public static final Map<String, Probe> PROBES = probes();

    private static Map<String, Probe> probes() {
        Map<String, Probe> p = new LinkedHashMap<>();
        p.put("regex", converts("default", false, "name.matches(\"a+\")", "name ~ 'a+'"));
        // SPEC.md defines this capability as *compiling* matches(string, string), which cel-java
        // does. Translating it is a separate matter: the converter rejects the function form,
        // and that difference is recorded in gaps.yaml (regex/function_style), not hidden by
        // leaving the capability out.
        p.put("matches-function", suite -> {
            try {
                Environments.build("default", suite.environments().get("default"), false)
                    .compiler().compile("matches(name, \"a+\")").getAst();
                return null;
            } catch (CelValidationException | RuntimeException e) {
                return "matches(name, \"a+\") does not compile: " + e.getMessage();
            }
        });
        p.put("format", converts("default", true, "\"%s!\".format([name]) == \"a!\"", "FORMAT("));
        p.put("strings-ext", converts("default", true,
            "name.lowerAscii() == \"a\" && name.split(\",\").join(\"-\") == \"a\"", "LOWER(name)"));
        p.put("native-arrays", converts("default", false,
            "\"a\" in string_list && string_list[0] == \"a\"", "ANY(string_list)"));
        p.put("json", Capabilities::json);
        p.put("object-types", suite -> {
            // The variable must be typed as the row: a column is found, and a name that is not
            // a column is rejected at compile time.
            String found = converts("product", false, "product.price > 1.0", "product.price > 1").run(suite);
            if (found != null) {
                return found;
            }
            return rejected("product", "product.no_such_column == 1").run(suite);
        });
        p.put("sql-date-types", Capabilities::sqlDateTypes);
        p.put("type-check", rejected("default", "name == 1"));
        return p;
    }

    private static Probe converts(String env, boolean stringsExt, String cel, String fragment) {
        return suite -> {
            Environments.Built built;
            CelAbstractSyntaxTree ast;
            try {
                built = Environments.build(env, suite.environments().get(env), stringsExt);
                ast = built.compiler().compile(cel).getAst();
            } catch (CelValidationException | RuntimeException e) {
                return cel + " does not compile in environment " + env + ": " + e.getMessage();
            }
            try {
                String sql = Cel2Sql.convert(ast, built.options(new PostgresDialect()));
                return sql.contains(fragment) ? null : cel + " converts to " + sql + ", which lacks " + fragment;
            } catch (ConversionException | RuntimeException e) {
                return cel + " does not convert: " + e.getMessage();
            }
        };
    }

    private static String convertsTo(CelAbstractSyntaxTree ast, Map<String, com.spandigital.cel2sql.schema.Schema> schemas,
                                     String cel, String fragment) {
        try {
            ConvertOptions opts = ConvertOptions.defaults().withDialect(new PostgresDialect());
            if (!schemas.isEmpty()) {
                opts.withSchemas(schemas);
            }
            String sql = Cel2Sql.convert(ast, opts);
            return sql.contains(fragment) ? null : cel + " converts to " + sql + ", which lacks " + fragment;
        } catch (ConversionException | RuntimeException e) {
            return cel + " does not convert: " + e.getMessage();
        }
    }

    private static Probe rejected(String env, String cel) {
        return suite -> {
            try {
                Environments.build(env, suite.environments().get(env), false).compiler().compile(cel).getAst();
                return cel + " compiled; the type checker should reject it";
            } catch (CelValidationException e) {
                return null;
            } catch (RuntimeException e) {
                return "environment " + env + " cannot be built: " + e.getMessage();
            }
        };
    }

    /**
     * JSON access, without a row-typed variable: a column marked as JSON through
     * {@code ConvertOptions.withJsonVariables}.
     */
    private static String json(Suite suite) {
        CelCompiler compiler = CelCompilerFactory.standardCelCompilerBuilder()
            .setStandardMacros(CelStandardMacro.STANDARD_MACROS)
            .addVar("metadata", SimpleType.DYN)
            .build();
        String cel = "metadata.brand == \"Acme\"";
        try {
            String sql = Cel2Sql.convert(compiler.compile(cel).getAst(),
                ConvertOptions.defaults().withDialect(new PostgresDialect()).withJsonVariables("metadata"));
            return sql.equals("metadata->>'brand' = 'Acme'") ? null : cel + " converts to " + sql;
        } catch (CelValidationException | ConversionException | RuntimeException e) {
            return cel + " does not convert: " + e.getMessage();
        }
    }

    /**
     * cel-java itself can declare opaque types and functions over them, so this probe declares
     * the smallest piece of the {@code sql-datetime} environment by hand and asks the converter
     * to translate it. The capability is present only if the library translates the result.
     */
    private static String sqlDateTypes(Suite suite) {
        CelType date = OpaqueType.create("DATE");
        CelType interval = OpaqueType.create("INTERVAL");
        CelType datePart = OpaqueType.create("date_part");
        CelCompiler compiler = CelCompilerFactory.standardCelCompilerBuilder()
            .setStandardMacros(CelStandardMacro.STANDARD_MACROS)
            .addVar("birthday", date)
            .addVar("MONTH", datePart)
            .addFunctionDeclarations(
                CelFunctionDecl.newFunctionDeclaration("date",
                    CelOverloadDecl.newGlobalOverload("date_string", date, SimpleType.STRING)),
                CelFunctionDecl.newFunctionDeclaration("interval",
                    CelOverloadDecl.newGlobalOverload("interval_int_date_part", interval, SimpleType.INT, datePart)),
                CelFunctionDecl.newFunctionDeclaration("_>_",
                    CelOverloadDecl.newGlobalOverload("greater_date", SimpleType.BOOL, date, date)),
                CelFunctionDecl.newFunctionDeclaration("_+_",
                    CelOverloadDecl.newGlobalOverload("add_date_interval", date, date, interval)))
            .build();
        String cel = "birthday + interval(1, MONTH) > date(\"2000-01-01\")";
        CelAbstractSyntaxTree ast;
        try {
            ast = compiler.compile(cel).getAst();
        } catch (CelValidationException e) {
            return cel + " does not compile: " + e.getMessage();
        }
        return convertsTo(ast, Map.of(), cel, "INTERVAL '1 MONTH'");
    }
}
