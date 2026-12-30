package com.spandigital.cel2sql.conformance;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableSet;
import com.spandigital.cel2sql.ConvertOptions;
import com.spandigital.cel2sql.dialect.Dialect;
import com.spandigital.cel2sql.schema.FieldSchema;
import com.spandigital.cel2sql.schema.Schema;
import com.spandigital.cel2sql.sqltypes.SqlTypes;
import dev.cel.common.CelFunctionDecl;
import dev.cel.common.CelOverloadDecl;
import dev.cel.common.types.CelType;
import dev.cel.common.types.CelTypeProvider;
import dev.cel.common.types.ListType;
import dev.cel.common.types.MapType;
import dev.cel.common.types.SimpleType;
import dev.cel.common.types.StructType;
import dev.cel.compiler.CelCompiler;
import dev.cel.compiler.CelCompilerBuilder;
import dev.cel.compiler.CelCompilerFactory;
import dev.cel.extensions.CelExtensions;
import dev.cel.parser.CelStandardMacro;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * Builds a cel-java compiler, and the conversion options that go with it, from an entry of the
 * suite's {@code environments.yaml}.
 */
public final class Environments {

    private Environments() {}

    /**
     * A CEL compiler, the schemas to pass to {@code ConvertOptions.withSchemas}, and the
     * {@code map<K,V>} and {@code dyn} variables to name to {@code ConvertOptions.withJsonVariables},
     * and every variable, to name to {@code ConvertOptions.withVariables}.
     */
    public record Built(CelCompiler compiler, Map<String, Schema> schemas, List<String> jsonVariables,
                        List<String> variables, Map<String, String> columnAliases) {

        /**
         * The library's default options plus what the environment itself consists of: the
         * dialect, the schemas, the JSON variables, the names of all its variables and its column
         * aliases. SPEC.md counts naming the map variables
         * as part of building the environment, not as a departure from the default options.
         */
        public ConvertOptions options(Dialect dialect) {
            ConvertOptions opts = ConvertOptions.defaults().withDialect(dialect);
            if (!schemas.isEmpty()) {
                opts.withSchemas(schemas);
            }
            if (!jsonVariables.isEmpty()) {
                opts.withJsonVariables(jsonVariables.toArray(String[]::new));
            }
            if (!variables.isEmpty()) {
                opts.withVariables(variables.toArray(String[]::new));
            }
            if (!columnAliases.isEmpty()) {
                // The environment's column_aliases, as they stand (SPEC.md, "Column aliases"); the
                // type checker and the options above keep the CEL names.
                opts.withColumnAliases(columnAliases);
            }
            return opts;
        }
    }

    /** Thrown when {@code environments.yaml} holds something this runner cannot build. */
    public static final class UnknownTypeException extends RuntimeException {
        private static final long serialVersionUID = 1L;

        UnknownTypeException(String message) {
            super(message);
        }
    }

    private static final Map<String, CelType> SCALARS = Map.of(
        "string", SimpleType.STRING,
        "int", SimpleType.INT,
        "uint", SimpleType.UINT,
        "double", SimpleType.DOUBLE,
        "bool", SimpleType.BOOL,
        "bytes", SimpleType.BYTES,
        "timestamp", SimpleType.TIMESTAMP,
        "duration", SimpleType.DURATION,
        "null", SimpleType.NULL_TYPE,
        "dyn", SimpleType.DYN);

    /** The {@code sql.*} types of the {@code sql-datetime} environment (SPEC.md). */
    private static final Map<String, CelType> SQL_TYPES = Map.of(
        "sql.date", SqlTypes.DATE,
        "sql.time", SqlTypes.TIME,
        "sql.datetime", SqlTypes.DATETIME,
        "sql.interval", SqlTypes.INTERVAL,
        "sql.date_part", SqlTypes.DATE_PART);

    /**
     * Builds an environment.
     *
     * <p>Each variable is declared with the cel-java type for its neutral type name. Each entry
     * of {@code functions} becomes a global overload. An {@code object<name>} variable becomes a
     * cel-java {@link StructType} whose fields are the columns of the table {@code name} under
     * {@code schemas}; the same schemas are returned for {@code ConvertOptions.withSchemas}.
     * A {@code map<K,V>} variable is one JSON column (SPEC.md, "Map variables are JSON columns"),
     * and so is a {@code dyn} variable (SPEC.md, "Environments"), so its name is returned for
     * {@code ConvertOptions.withJsonVariables}. An environment that
     * requires {@code sql-date-types} gets {@code SqlTypes.library()}.</p>
     *
     * @param stringsExt adds the CEL strings extension, for cases that require the
     *                   {@code strings-ext} or {@code format} capability
     * @throws UnknownTypeException if a type, a function signature or a schema column type is
     *                              not one this runner knows
     */
    public static Built build(String name, Suite.Environment spec, boolean stringsExt) {
        Map<String, Schema> schemas = new LinkedHashMap<>();
        Map<String, CelType> structs = new LinkedHashMap<>();
        spec.schemas().forEach((table, fields) -> {
            List<FieldSchema> fieldSchemas = new ArrayList<>();
            Map<String, CelType> fieldTypes = new LinkedHashMap<>();
            for (Map<String, String> f : fields) {
                String field = f.get("name");
                String sqlType = f.get("type");
                boolean repeated = Boolean.parseBoolean(f.get("repeated"));
                fieldSchemas.add(new FieldSchema(field, sqlType, repeated, repeated ? 1 : 0, null,
                    Boolean.parseBoolean(f.get("json")), Boolean.parseBoolean(f.get("jsonb")),
                    f.get("element_type")));
                CelType type = columnType(name, table, field, sqlType);
                fieldTypes.put(field, repeated ? ListType.create(type) : type);
            }
            schemas.put(table, new Schema(fieldSchemas));
            structs.put(table, StructType.create(table, ImmutableSet.copyOf(fieldTypes.keySet()),
                fieldName -> Optional.ofNullable(fieldTypes.get(fieldName))));
        });

        CelCompilerBuilder builder = CelCompilerFactory.standardCelCompilerBuilder()
            .setStandardMacros(CelStandardMacro.STANDARD_MACROS);
        if (!structs.isEmpty()) {
            builder.setTypeProvider(new CelTypeProvider() {
                @Override
                public ImmutableList<CelType> types() {
                    return ImmutableList.copyOf(structs.values());
                }

                @Override
                public Optional<CelType> findType(String typeName) {
                    return Optional.ofNullable(structs.get(typeName));
                }
            });
        }
        if (spec.requires().contains("sql-date-types")) {
            // The sql-datetime environment: the library's types, YEAR...SECOND and functions.
            builder.addLibraries(SqlTypes.library());
        }
        List<String> jsonVariables = new ArrayList<>();
        spec.variables().forEach((variable, typeName) -> {
            try {
                CelType type = celType(typeName, structs);
                builder.addVar(variable, type);
                // A map<K,V> variable is one JSON column, and so is a dyn variable (SPEC.md,
                // "Environments").
                if (type instanceof MapType || type == SimpleType.DYN) {
                    jsonVariables.add(variable);
                }
            } catch (UnknownTypeException e) {
                throw new UnknownTypeException("environment " + name + ", variable " + variable + ": " + e.getMessage());
            }
        });
        for (String signature : spec.functions()) {
            try {
                builder.addFunctionDeclarations(function(signature, structs));
            } catch (UnknownTypeException e) {
                throw new UnknownTypeException("environment " + name + ", function " + signature + ": " + e.getMessage());
            }
        }
        if (stringsExt) {
            builder.addLibraries(CelExtensions.strings());
            // cel-java's strings extension (0.13.1) has no format(). SPEC.md tells such a port
            // to declare the member function string.format(list<dyn>) -> string itself.
            builder.addFunctionDeclarations(CelFunctionDecl.newFunctionDeclaration("format",
                CelOverloadDecl.newMemberOverload("string_format_list", SimpleType.STRING,
                    SimpleType.STRING, ListType.create(SimpleType.DYN))));
        }
        return new Built(builder.build(), schemas, List.copyOf(jsonVariables),
            List.copyOf(spec.variables().keySet()), java.util.Collections.unmodifiableMap(new LinkedHashMap<>(spec.columnAliases())));
    }

    /** Maps a neutral type name from the suite to a cel-java type. */
    public static CelType celType(String name) {
        return celType(name, Map.of());
    }

    private static CelType celType(String rawName, Map<String, CelType> structs) {
        String name = rawName.strip();
        CelType scalar = SCALARS.get(name);
        if (scalar != null) {
            return scalar;
        }
        CelType sqlType = SQL_TYPES.get(name);
        if (sqlType != null) {
            return sqlType;
        }
        if (!name.endsWith(">")) {
            throw new UnknownTypeException("unknown type \"" + name + "\"");
        }
        String inner = name.substring(0, name.length() - 1);
        if (inner.startsWith("list<")) {
            return ListType.create(celType(inner.substring("list<".length()), structs));
        }
        if (inner.startsWith("map<")) {
            String args = inner.substring("map<".length());
            int comma = topLevelComma(args);
            if (comma < 0) {
                throw new UnknownTypeException("unknown type \"" + name + "\"");
            }
            return MapType.create(celType(args.substring(0, comma), structs),
                celType(args.substring(comma + 1), structs));
        }
        if (inner.startsWith("object<")) {
            String table = inner.substring("object<".length()).strip();
            CelType struct = structs.get(table);
            if (struct == null) {
                throw new UnknownTypeException("type \"" + name + "\" names table \"" + table
                    + "\", which is not under the environment's schemas");
            }
            return struct;
        }
        throw new UnknownTypeException("unknown type \"" + name + "\"");
    }

    /** The index of the comma in "K,V" that is not inside angle brackets, or -1. */
    private static int topLevelComma(String s) {
        int depth = 0;
        for (int i = 0; i < s.length(); i++) {
            switch (s.charAt(i)) {
                case '<' -> depth++;
                case '>' -> depth--;
                case ',' -> {
                    if (depth == 0) {
                        return i;
                    }
                }
                default -> { }
            }
        }
        return -1;
    }

    private static final Pattern SIGNATURE = Pattern.compile("^\\s*([A-Za-z_][A-Za-z0-9_]*)\\s*\\((.*)\\)\\s*->\\s*(.+?)\\s*$");

    /** Parses {@code name(argument types) -> result type} into a global function declaration. */
    private static CelFunctionDecl function(String signature, Map<String, CelType> structs) {
        Matcher m = SIGNATURE.matcher(signature);
        if (!m.matches()) {
            throw new UnknownTypeException("not of the form name(argument types) -> result type");
        }
        String name = m.group(1);
        List<CelType> args = new ArrayList<>();
        StringBuilder overloadId = new StringBuilder("conformance_").append(name);
        String rest = m.group(2).strip();
        while (!rest.isEmpty()) {
            int comma = topLevelComma(rest);
            String arg = (comma < 0 ? rest : rest.substring(0, comma)).strip();
            args.add(celType(arg, structs));
            overloadId.append('_').append(arg.replaceAll("[^A-Za-z0-9]+", "_"));
            rest = comma < 0 ? "" : rest.substring(comma + 1).strip();
        }
        return CelFunctionDecl.newFunctionDeclaration(name,
            CelOverloadDecl.newGlobalOverload(overloadId.toString(), celType(m.group(3), structs), args));
    }

    /**
     * The CEL type of a schema column, by the table in SPEC.md ("Row-typed variables"). A column
     * type outside that table is an error, so that a suite that adds one is noticed.
     */
    private static CelType columnType(String env, String table, String field, String sqlType) {
        String base = sqlType == null ? "" : sqlType.replaceAll("\\s*\\(.*\\)\\s*$", "").strip()
            .toLowerCase(java.util.Locale.ROOT);
        return switch (base) {
            // The text family (SPEC.md, "Addition and concatenation").
            case "string", "text", "varchar", "char", "character", "character varying", "bpchar",
                "tinytext", "mediumtext", "longtext", "keyword" -> SimpleType.STRING;
            case "bigint" -> SimpleType.INT;
            case "double precision" -> SimpleType.DOUBLE;
            case "json", "jsonb" -> SimpleType.DYN;
            default -> throw new UnknownTypeException("environment " + env + ", schema " + table + ", column "
                + field + ": unknown column type \"" + sqlType + "\"");
        };
    }
}
