package com.spandigital.cel2sql.sqltypes;

import com.google.common.collect.ImmutableList;
import dev.cel.checker.CelCheckerBuilder;
import dev.cel.common.CelFunctionDecl;
import dev.cel.common.CelOverloadDecl;
import dev.cel.common.CelVarDecl;
import dev.cel.common.types.CelKind;
import dev.cel.common.types.CelType;
import dev.cel.common.types.OpaqueType;
import dev.cel.common.types.SimpleType;
import dev.cel.compiler.CelCompilerLibrary;

import java.util.ArrayList;
import java.util.List;
import java.util.Set;

/**
 * SQL date and time types for CEL, which CEL itself does not have: {@code DATE}, {@code TIME},
 * {@code DATETIME} (a date and time with no time zone), {@code INTERVAL} and the unit of an
 * interval, {@code date_part}. The counterpart of the Go library's {@code sqltypes} package.
 *
 * <p>{@link #library()} declares them in a cel-java compiler, with the functions and operators
 * the converter translates:</p>
 *
 * <pre>{@code
 * CelCompiler compiler = CelCompilerFactory.standardCelCompilerBuilder()
 *     .addLibraries(SqlTypes.library())
 *     .addVar("birthday", SqlTypes.DATE)
 *     .build();
 * CelAbstractSyntaxTree ast = compiler
 *     .compile("birthday + interval(1, MONTH) > date(\"2000-01-01\")").getAst();
 * Cel2Sql.convert(ast);  // birthday + INTERVAL '1 MONTH' > DATE('2000-01-01')
 * }</pre>
 *
 * <p>The library declares:</p>
 * <ul>
 *   <li>the constants {@code YEAR}, {@code MONTH}, {@code DAY}, {@code HOUR}, {@code MINUTE} and
 *       {@code SECOND}, of type {@code date_part};</li>
 *   <li>{@code date(string)}, {@code time(string)}, {@code datetime(string)},
 *       {@code datetime(DATE, TIME)}, {@code timestamp(DATETIME, string)} (the date and time in
 *       the named time zone), {@code interval(int, date_part)}, {@code current_date()} and
 *       {@code current_datetime(string)} (now, in the named time zone);</li>
 *   <li>{@code +} and {@code -} of a {@code DATE}, {@code TIME}, {@code DATETIME} or CEL
 *       {@code timestamp} and an {@code INTERVAL}, and {@code <}, {@code <=}, {@code >}, {@code >=} between two values of
 *       the same one of those types ({@code ==} and {@code !=} are CEL's own);</li>
 *   <li>the accessors {@code getFullYear()}, {@code getMonth()} and {@code getDayOfMonth()} on
 *       {@code DATE} and {@code DATETIME}, and {@code getHours()}, {@code getMinutes()} and
 *       {@code getSeconds()} on {@code TIME} and {@code DATETIME}, counting as CEL's timestamp
 *       accessors do ({@code getMonth()} is 0 for January).</li>
 * </ul>
 *
 * <p>A variable of one of these types names a column of the matching SQL type. The functions
 * need no implementation: they exist for the type checker, and the converter translates them.</p>
 */
public final class SqlTypes {

    private SqlTypes() {}

    /** The SQL {@code DATE} type. */
    public static final OpaqueType DATE = OpaqueType.create("DATE");

    /** The SQL {@code TIME} type: a time of day. */
    public static final OpaqueType TIME = OpaqueType.create("TIME");

    /** The SQL {@code DATETIME} type: a date and time with no time zone ({@code TIMESTAMP} on PostgreSQL). */
    public static final OpaqueType DATETIME = OpaqueType.create("DATETIME");

    /** The SQL {@code INTERVAL} type: a number of one {@link #DATE_PART}, from {@code interval(n, part)}. */
    public static final OpaqueType INTERVAL = OpaqueType.create("INTERVAL");

    /** The unit of an interval: the type of the constants {@link #DATE_PARTS}. */
    public static final OpaqueType DATE_PART = OpaqueType.create("date_part");

    /** The constants of type {@link #DATE_PART} the library declares. */
    public static final List<String> DATE_PARTS = List.of("YEAR", "MONTH", "DAY", "HOUR", "MINUTE", "SECOND");

    private static final Set<String> DATE_TIME_NAMES = Set.of("DATE", "TIME", "DATETIME");

    private static final CelCompilerLibrary LIBRARY = new CelCompilerLibrary() {
        @Override
        public void setCheckerOptions(CelCheckerBuilder checkerBuilder) {
            checkerBuilder.addVarDeclarations(constants());
            checkerBuilder.addFunctionDeclarations(functions());
        }
    };

    /**
     * The cel-java compiler library that declares the types' constants, functions, operators and
     * accessors. Add it with {@code CelCompilerBuilder.addLibraries(SqlTypes.library())}.
     */
    public static CelCompilerLibrary library() {
        return LIBRARY;
    }

    /** The {@code date_part} constants, {@code YEAR} to {@code SECOND}. */
    public static List<CelVarDecl> constants() {
        List<CelVarDecl> decls = new ArrayList<>();
        for (String part : DATE_PARTS) {
            decls.add(CelVarDecl.newVarDeclaration(part, DATE_PART));
        }
        return List.copyOf(decls);
    }

    /** The functions, operators and accessors {@link #library()} declares. */
    public static List<CelFunctionDecl> functions() {
        List<CelFunctionDecl> f = new ArrayList<>();
        f.add(fn("date", global("sql_date_string", DATE, SimpleType.STRING)));
        f.add(fn("time", global("sql_time_string", TIME, SimpleType.STRING)));
        f.add(fn("datetime",
            global("sql_datetime_string", DATETIME, SimpleType.STRING),
            global("sql_datetime_date_time", DATETIME, DATE, TIME)));
        f.add(fn("timestamp", global("sql_timestamp_datetime_string", SimpleType.TIMESTAMP, DATETIME, SimpleType.STRING)));
        f.add(fn("interval", global("sql_interval_int_date_part", INTERVAL, SimpleType.INT, DATE_PART)));
        f.add(fn("current_date", global("sql_current_date", DATE)));
        f.add(fn("current_datetime", global("sql_current_datetime_string", DATETIME, SimpleType.STRING)));

        List<OpaqueType> dateTimes = List.of(DATE, TIME, DATETIME);
        List<CelOverloadDecl> add = new ArrayList<>();
        List<CelOverloadDecl> sub = new ArrayList<>();
        for (OpaqueType t : dateTimes) {
            String n = t.name().toLowerCase(java.util.Locale.ROOT);
            add.add(global("sql_add_" + n + "_interval", t, t, INTERVAL));
            sub.add(global("sql_subtract_" + n + "_interval", t, t, INTERVAL));
        }
        // A CEL timestamp and an interval, as Go's timestamp_add_interval and
        // timestamp_sub_interval (cel2sql-conformance SPEC.md, "The sql-datetime environment").
        add.add(global("sql_add_timestamp_interval", SimpleType.TIMESTAMP, SimpleType.TIMESTAMP, INTERVAL));
        sub.add(global("sql_subtract_timestamp_interval", SimpleType.TIMESTAMP, SimpleType.TIMESTAMP, INTERVAL));
        f.add(CelFunctionDecl.newFunctionDeclaration("_+_", add));
        f.add(CelFunctionDecl.newFunctionDeclaration("_-_", sub));
        for (String[] op : new String[][] {{"_<_", "less"}, {"_<=_", "less_equals"}, {"_>_", "greater"},
                {"_>=_", "greater_equals"}}) {
            List<CelOverloadDecl> overloads = new ArrayList<>();
            for (OpaqueType t : dateTimes) {
                String n = t.name().toLowerCase(java.util.Locale.ROOT);
                overloads.add(global("sql_" + op[1] + "_" + n, SimpleType.BOOL, t, t));
            }
            f.add(CelFunctionDecl.newFunctionDeclaration(op[0], overloads));
        }

        f.add(fn("getFullYear", member("sql_date_getFullYear", DATE), member("sql_datetime_getFullYear", DATETIME)));
        f.add(fn("getMonth", member("sql_date_getMonth", DATE), member("sql_datetime_getMonth", DATETIME)));
        f.add(fn("getDayOfMonth", member("sql_date_getDayOfMonth", DATE),
            member("sql_datetime_getDayOfMonth", DATETIME)));
        f.add(fn("getHours", member("sql_time_getHours", TIME), member("sql_datetime_getHours", DATETIME)));
        f.add(fn("getMinutes", member("sql_time_getMinutes", TIME), member("sql_datetime_getMinutes", DATETIME)));
        f.add(fn("getSeconds", member("sql_time_getSeconds", TIME), member("sql_datetime_getSeconds", DATETIME)));
        return List.copyOf(f);
    }

    /**
     * The name of the SQL date or time type {@code type} is, {@code "DATE"}, {@code "TIME"} or
     * {@code "DATETIME"}, or null for any other type. A type of that name declared as a struct,
     * not through this class, counts too.
     */
    public static String dateTimeTypeName(CelType type) {
        if (type == null || (type.kind() != CelKind.OPAQUE && type.kind() != CelKind.STRUCT)) {
            return null;
        }
        return DATE_TIME_NAMES.contains(type.name()) ? type.name() : null;
    }

    /** Whether {@code type} is the SQL {@code INTERVAL} type. */
    public static boolean isInterval(CelType type) {
        return type != null && (type.kind() == CelKind.OPAQUE || type.kind() == CelKind.STRUCT)
            && "INTERVAL".equals(type.name());
    }

    private static CelFunctionDecl fn(String name, CelOverloadDecl... overloads) {
        return CelFunctionDecl.newFunctionDeclaration(name, overloads);
    }

    private static CelOverloadDecl global(String id, CelType result, CelType... args) {
        return CelOverloadDecl.newGlobalOverload(id, result, ImmutableList.copyOf(args));
    }

    private static CelOverloadDecl member(String id, CelType target) {
        return CelOverloadDecl.newMemberOverload(id, SimpleType.INT, target);
    }
}
