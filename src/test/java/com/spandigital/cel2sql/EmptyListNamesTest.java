package com.spandigital.cel2sql;

import com.spandigital.cel2sql.dialect.mysql.MySqlDialect;
import com.spandigital.cel2sql.dialect.opensearch.OpenSearchDialect;
import com.spandigital.cel2sql.dialect.postgres.PostgresDialect;
import com.spandigital.cel2sql.error.ConversionException;
import com.spandigital.cel2sql.testutil.CelHelper;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Over an empty literal list the iteration variables are checked before the constant is written
 * (cel2sql-conformance SPEC.md, "Empty lists", "Names come first"), in every place a constant is
 * written: a condition, its negation, membership, a chain of map()/filter(), and size().
 */
class EmptyListNamesTest {

    @ParameterizedTest
    @ValueSource(strings = {
        "[].exists(user, true)",
        "![].exists(user, true)",
        "[].all(user, false)",
        "[].exists_one(user, true)",
        "\"a\" in [].map(user, user + \"!\")",
        "!(\"a\" in [].map(user, user + \"!\"))",
        "[].map(user, user).exists(x, x == \"a\")",
        "[].filter(x, x != \"a\").exists(user, true)",
        "size([].map(user, user + \"!\")) == 0",
        "size([].map(x, x + \"!\").filter(user, true)) == 0",
        "size([] + [].map(user, user)) == 0",
    })
    void reservedNameFailsOverAnEmptyList(String cel) {
        assertThatThrownBy(() -> Cel2Sql.convert(CelHelper.compile(cel), o -> o.withDialect(new PostgresDialect())))
            .isInstanceOf(ConversionException.class)
            .hasMessageContaining("Invalid field name");
    }

    @ParameterizedTest
    @CsvSource(delimiter = '|', value = {
        "[].exists(user, true)                          | FALSE   | 1 = 0",
        "![].exists(user, true)                         | NOT FALSE | 1 = 1",
        "\"a\" in [].map(user, user + \"!\")            | FALSE   | 1 = 0",
        "size([].map(user, user + \"!\")) == 0          | 0 = 0   | 0 = 0",
        "[].filter(user, true).size() == 0              | 0 = 0   | 0 = 0",
    })
    void convertsToTheConstantWhereTheNameIsAllowed(String cel, String mysql, String opensearch) throws Exception {
        assertThat(Cel2Sql.convert(CelHelper.compile(cel), o -> o.withDialect(new MySqlDialect()))).isEqualTo(mysql);
        assertThat(Cel2Sql.convert(CelHelper.compile(cel), o -> o.withDialect(new OpenSearchDialect())))
            .isEqualTo(opensearch);
    }
}
