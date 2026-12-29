package com.spandigital.cel2sql.sqltypes;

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
import dev.cel.common.CelValidationException;
import dev.cel.common.types.SimpleType;
import dev.cel.common.types.StructType;
import dev.cel.compiler.CelCompiler;
import dev.cel.compiler.CelCompilerFactory;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.List;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** {@link SqlTypes}: the declarations, and what the converter makes of them on each dialect. */
class SqlTypesTest {

    private static final CelCompiler COMPILER = CelCompilerFactory.standardCelCompilerBuilder()
        .addLibraries(SqlTypes.library())
        .addVar("birthday", SqlTypes.DATE)
        .addVar("fixed_time", SqlTypes.TIME)
        .addVar("scheduled_at", SqlTypes.DATETIME)
        .addVar("age", SimpleType.INT)
        .addVar("created_at", SimpleType.TIMESTAMP)
        .build();

    private static final Dialect PG = new PostgresDialect();
    private static final Dialect MYSQL = new MySqlDialect();
    private static final Dialect SQLITE = new SqliteDialect();
    private static final Dialect DUCKDB = new DuckDbDialect();
    private static final Dialect BQ = new BigQueryDialect();
    private static final Dialect SPARK = new SparkDialect();
    private static final Dialect OPENSEARCH = new OpenSearchDialect();

    private static String convert(String cel, Dialect dialect) throws Exception {
        return Cel2Sql.convert(COMPILER.compile(cel).getAst(), ConvertOptions.defaults().withDialect(dialect));
    }

    @Test
    void declaresTheTypesConstantsAndFunctions() {
        assertThat(SqlTypes.DATE.name()).isEqualTo("DATE");
        assertThat(SqlTypes.DATE_PART.name()).isEqualTo("date_part");
        assertThat(SqlTypes.constants()).extracting(d -> d.name())
            .containsExactly("YEAR", "MONTH", "DAY", "HOUR", "MINUTE", "SECOND");
        assertThat(SqlTypes.functions()).extracting(f -> f.name())
            .contains("date", "time", "datetime", "timestamp", "interval", "current_date", "current_datetime",
                "_+_", "_-_", "_>_", "getFullYear", "getMonth", "getDayOfMonth", "getMinutes");
        assertThat(SqlTypes.dateTimeTypeName(SqlTypes.DATETIME)).isEqualTo("DATETIME");
        assertThat(SqlTypes.dateTimeTypeName(SimpleType.TIMESTAMP)).isNull();
        assertThat(SqlTypes.dateTimeTypeName(StructType.create("DATE", com.google.common.collect.ImmutableSet.of(), n -> java.util.Optional.empty())))
            .isEqualTo("DATE");
        assertThat(SqlTypes.isInterval(SqlTypes.INTERVAL)).isTrue();
        assertThat(SqlTypes.isInterval(SimpleType.DURATION)).isFalse();
    }

    /** The checker rejects what the library does not declare. */
    @ParameterizedTest
    @ValueSource(strings = {
        "birthday > fixed_time",
        "birthday + 1 > birthday",
        "interval(1, 2) == interval(1, 2)",
        "birthday.getHours() == 1",
        "interval(1, WEEK) == interval(1, DAY)"})
    void rejectsWhatIsNotDeclared(String cel) {
        assertThatThrownBy(() -> COMPILER.compile(cel).getAst()).isInstanceOf(CelValidationException.class);
    }

    static Stream<Arguments> conversions() {
        String plus = "birthday + interval(1, MONTH) > date(\"2000-01-01\")";
        String minus = "scheduled_at - interval(2, HOUR) < datetime(\"2024-01-01 00:00:00\")";
        return Stream.of(
            Arguments.of(plus, PG, "birthday + INTERVAL '1 MONTH' > DATE('2000-01-01')"),
            Arguments.of(plus, MYSQL, "birthday + INTERVAL 1 MONTH > DATE('2000-01-01')"),
            Arguments.of(plus, SQLITE, "date(birthday, '+'||1||' months') > DATE('2000-01-01')"),
            Arguments.of(plus, DUCKDB, "birthday + INTERVAL 1 MONTH > DATE('2000-01-01')"),
            Arguments.of(plus, BQ, "birthday + INTERVAL 1 MONTH > DATE('2000-01-01')"),
            Arguments.of(plus, SPARK, "birthday + INTERVAL 1 MONTH > DATE('2000-01-01')"),
            Arguments.of(plus, OPENSEARCH, "DATE_ADD(birthday, INTERVAL 1 MONTH) > DATE('2000-01-01')"),
            Arguments.of(minus, PG, "scheduled_at - INTERVAL '2 HOUR' < CAST('2024-01-01 00:00:00' AS TIMESTAMP)"),
            Arguments.of(minus, MYSQL, "scheduled_at - INTERVAL 2 HOUR < CAST('2024-01-01 00:00:00' AS DATETIME)"),
            Arguments.of(minus, SQLITE, "datetime(scheduled_at, '-'||2||' hours') < DATETIME('2024-01-01 00:00:00')"),
            Arguments.of(minus, BQ, "scheduled_at - INTERVAL 2 HOUR < CAST('2024-01-01 00:00:00' AS DATETIME)"),
            Arguments.of(minus, SPARK, "scheduled_at - INTERVAL 2 HOUR < CAST('2024-01-01 00:00:00' AS TIMESTAMP_NTZ)"),
            Arguments.of(minus, OPENSEARCH,
                "DATE_SUB(scheduled_at, INTERVAL 2 HOUR) < CAST('2024-01-01 00:00:00' AS TIMESTAMP)"),
            // A CEL timestamp and an interval (suite SPEC.md, "The sql-datetime environment").
            Arguments.of("created_at + interval(1, HOUR) > created_at", PG, "created_at + INTERVAL '1 HOUR' > created_at"),
            Arguments.of("created_at + interval(1, HOUR) > created_at", MYSQL, "created_at + INTERVAL 1 HOUR > created_at"),
            Arguments.of("created_at + interval(1, HOUR) > created_at", SQLITE,
                "julianday(created_at, '+'||1||' hours') > julianday(created_at)"),
            Arguments.of("created_at - interval(age, HOUR) > created_at", SQLITE,
                "julianday(created_at, -(age)||' hours') > julianday(created_at)"),
            Arguments.of("(created_at - interval(1, HOUR)).getHours() == 1", SQLITE,
                "CAST(strftime('%H', strftime('%Y-%m-%d %H:%M:%f', created_at, '-'||1||' hours')) AS INTEGER) = 1"),
            Arguments.of("created_at + interval(1, HOUR) > created_at", DUCKDB, "created_at + INTERVAL 1 HOUR > created_at"),
            Arguments.of("created_at - interval(1, HOUR) > created_at", BQ, "created_at - INTERVAL 1 HOUR > created_at"),
            Arguments.of("created_at + interval(1, HOUR) > created_at", SPARK, "created_at + INTERVAL 1 HOUR > created_at"),
            Arguments.of("created_at - interval(1, HOUR) > created_at", OPENSEARCH,
                "DATE_SUB(created_at, INTERVAL 1 HOUR) > created_at"),
            // A count that is not a literal.
            Arguments.of("birthday + interval(age, DAY) > birthday", PG, "birthday + (age) * INTERVAL '1 DAY' > birthday"),
            Arguments.of("birthday + interval(age, DAY) > birthday", DUCKDB, "birthday + INTERVAL (age) DAY > birthday"),
            Arguments.of("birthday + interval(age, DAY) > birthday", SPARK, "birthday + (age) * INTERVAL 1 DAY > birthday"),
            // SQLite: a quantity that is not an unsigned literal is in parentheses, and a
            // subtraction negates it; a time takes time() (suite SPEC.md, "Intervals").
            Arguments.of("fixed_time - interval(age, MINUTE) < fixed_time", SQLITE,
                "time(fixed_time, -(age)||' minutes') < fixed_time"),
            Arguments.of("fixed_time + interval(-30, MINUTE) < fixed_time", SQLITE,
                "time(fixed_time, (-30)||' minutes') < fixed_time"),
            Arguments.of("fixed_time - interval(30, MINUTE) < fixed_time", SQLITE,
                "time(fixed_time, '-'||30||' minutes') < fixed_time"),
            // Accessors count as CEL's timestamp accessors do.
            Arguments.of("birthday.getFullYear() == 1994", SQLITE, "CAST(strftime('%Y', birthday) AS INTEGER) = 1994"),
            Arguments.of("scheduled_at.getMonth() == 0", PG, "EXTRACT(MONTH FROM scheduled_at) - 1 = 0"),
            Arguments.of("fixed_time.getMinutes() == 30", MYSQL, "EXTRACT(MINUTE FROM fixed_time) = 30"),
            // Constructors.
            Arguments.of("fixed_time > time(\"12:00:00\")", PG, "fixed_time > CAST('12:00:00' AS TIME)"),
            Arguments.of("fixed_time > time(\"12:00:00\")", SQLITE, "fixed_time > TIME('12:00:00')"),
            Arguments.of("datetime(birthday, fixed_time) == scheduled_at", PG, "(birthday + fixed_time) = scheduled_at"),
            Arguments.of("datetime(birthday, fixed_time) == scheduled_at", MYSQL, "TIMESTAMP(birthday, fixed_time) = scheduled_at"),
            Arguments.of("datetime(birthday, fixed_time) == scheduled_at", SQLITE,
                "DATETIME(birthday || ' ' || fixed_time) = scheduled_at"),
            Arguments.of("datetime(birthday, fixed_time) == scheduled_at", BQ, "DATETIME(birthday, fixed_time) = scheduled_at"),
            Arguments.of("birthday < current_date()", PG, "birthday < CURRENT_DATE"),
            Arguments.of("scheduled_at < current_datetime(\"UTC\")", PG,
                "scheduled_at < (CURRENT_TIMESTAMP AT TIME ZONE 'UTC')"),
            Arguments.of("scheduled_at < current_datetime(\"UTC\")", MYSQL,
                "scheduled_at < CONVERT_TZ(UTC_TIMESTAMP(), '+00:00', 'UTC')"),
            Arguments.of("scheduled_at < current_datetime(\"UTC\")", BQ, "scheduled_at < CURRENT_DATETIME('UTC')"),
            Arguments.of("timestamp(scheduled_at, \"Asia/Tokyo\") > timestamp(\"2024-01-01T00:00:00Z\")", PG,
                "scheduled_at AT TIME ZONE 'Asia/Tokyo' > CAST('2024-01-01T00:00:00Z' AS TIMESTAMP WITH TIME ZONE)"),
            Arguments.of("timestamp(scheduled_at, \"Asia/Tokyo\") > timestamp(\"2024-01-01T00:00:00Z\")", BQ,
                "TIMESTAMP(scheduled_at, 'Asia/Tokyo') > CAST('2024-01-01T00:00:00Z' AS TIMESTAMP)"));
    }

    @ParameterizedTest(name = "{1}: {0}")
    @MethodSource("conversions")
    void converts(String cel, Dialect dialect, String sql) throws Exception {
        assertThat(convert(cel, dialect)).isEqualTo(sql);
    }

    /**
     * SQLite cannot negate the modifier of a conditional interval, so subtracting one is refused,
     * in a comparison and outside one, for a timestamp as for a date.
     */
    @Test
    void sqliteRefusesSubtractingAConditionalInterval() {
        for (String cel : List.of(
                "created_at - (age > 1 ? interval(1, HOUR) : interval(2, HOUR)) < created_at",
                "(created_at - (age > 1 ? interval(1, HOUR) : interval(2, HOUR))).getHours() == 1",
                "birthday - (age > 1 ? interval(1, DAY) : interval(2, DAY)) < birthday")) {
            assertThatThrownBy(() -> convert(cel, SQLITE)).as(cel)
                .isInstanceOf(com.spandigital.cel2sql.error.ConversionException.class)
                .hasMessage("Unsupported dialect feature");
        }
    }

    @Test
    void intervalAloneMatchesTheSuite() throws Exception {
        assertThat(convert("interval(1, MONTH)", PG)).isEqualTo("INTERVAL '1 MONTH'");
        assertThat(convert("interval(1, MONTH)", SQLITE)).isEqualTo("'+'||1||' months'");
        assertThat(convert("interval(1, MONTH)", MYSQL)).isEqualTo("INTERVAL 1 MONTH");
    }

    @Test
    void parameterized() throws Exception {
        ConvertResult r = Cel2Sql.convertParameterized(
            COMPILER.compile("birthday + interval(1, MONTH) > date(\"2000-01-01\")").getAst(),
            ConvertOptions.defaults().withDialect(PG));
        assertThat(r.sql()).isEqualTo("birthday + ($1) * INTERVAL '1 MONTH' > DATE($2)");
        assertThat(r.parameters()).containsExactly(1L, "2000-01-01");
    }

    /** The quantity is bound, so SQLite writes it in parentheses and Spark multiplies by it. */
    @Test
    void parameterizedQuantityIsNotALiteral() throws Exception {
        String cel = "birthday - interval(1, MONTH) > date(\"2000-01-01\")";
        ConvertResult sqlite = Cel2Sql.convertParameterized(COMPILER.compile(cel).getAst(),
            ConvertOptions.defaults().withDialect(SQLITE));
        assertThat(sqlite.sql()).isEqualTo("date(birthday, -(?)||' months') > DATE(?)");
        ConvertResult spark = Cel2Sql.convertParameterized(COMPILER.compile(cel).getAst(),
            ConvertOptions.defaults().withDialect(SPARK));
        assertThat(spark.sql()).isEqualTo("birthday - (?) * INTERVAL 1 MONTH > DATE(?)");
        assertThat(spark.parameters()).containsExactly(1L, "2000-01-01");
    }

    /** A date part is only the unit of interval(), never a column. */
    @Test
    void datePartOutsideIntervalIsRejected() throws Exception {
        CelCompiler compiler = CelCompilerFactory.standardCelCompilerBuilder()
            .addLibraries(SqlTypes.library())
            .addVar("part", SqlTypes.DATE_PART)
            .build();
        for (String cel : List.of("YEAR == MONTH", "interval(1, part) == interval(1, DAY)")) {
            var ast = compiler.compile(cel).getAst();
            assertThatThrownBy(() -> Cel2Sql.convert(ast)).as(cel).isInstanceOf(ConversionException.class);
        }
    }

    /** Where there is no time zone data, the zone conversions are refused. */
    @Test
    void timeZonesRefusedWhereUnsupported() {
        for (Dialect d : List.of(SQLITE, OPENSEARCH)) {
            for (String cel : List.of("scheduled_at < current_datetime(\"UTC\")",
                    "timestamp(scheduled_at, \"UTC\") > timestamp(\"2024-01-01T00:00:00Z\")")) {
                assertThatThrownBy(() -> convert(cel, d)).as("%s on %s", cel, d.name())
                    .isInstanceOf(ConversionException.class);
            }
        }
    }

    /** Functions of the same names that the library did not declare are still refused. */
    @Test
    void undeclaredFunctionsAreRefused() throws Exception {
        CelCompiler compiler = CelCompilerFactory.standardCelCompilerBuilder()
            .addFunctionDeclarations(dev.cel.common.CelFunctionDecl.newFunctionDeclaration("date",
                dev.cel.common.CelOverloadDecl.newGlobalOverload("my_date", SimpleType.STRING, SimpleType.STRING)))
            .build();
        var ast = compiler.compile("date(\"x\") == \"y\"").getAst();
        assertThatThrownBy(() -> Cel2Sql.convert(ast)).isInstanceOf(ConversionException.class);
    }
}
