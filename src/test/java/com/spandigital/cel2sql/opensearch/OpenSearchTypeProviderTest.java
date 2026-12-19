package com.spandigital.cel2sql.opensearch;

import com.spandigital.cel2sql.Cel2Sql;
import com.spandigital.cel2sql.dialect.opensearch.OpenSearchDialect;
import com.spandigital.cel2sql.error.ConversionException;
import com.spandigital.cel2sql.schema.FieldSchema;
import com.spandigital.cel2sql.schema.Schema;
import dev.cel.common.CelAbstractSyntaxTree;
import dev.cel.common.types.CelType;
import dev.cel.common.types.ListType;
import dev.cel.common.types.SimpleType;
import dev.cel.common.types.StructType;
import dev.cel.compiler.CelCompiler;
import dev.cel.compiler.CelCompilerFactory;
import dev.cel.parser.CelStandardMacro;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.function.Function;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Ported from the Go {@code opensearch/provider_test.go}. */
class OpenSearchTypeProviderTest {

    private static String productsMapping() {
        try (InputStream in = OpenSearchTypeProviderTest.class.getResourceAsStream("/opensearch/mapping.json")) {
            return new String(in.readAllBytes(), StandardCharsets.UTF_8);
        } catch (IOException e) {
            throw new IllegalStateException(e);
        }
    }

    private static OpenSearchTypeProvider productsProvider() throws InvalidSchemaException {
        return new OpenSearchTypeProvider(Map.of("products", new Schema(OpenSearchTypeProvider.parseMapping(productsMapping()))));
    }

    private static FieldSchema field(String name, String type) {
        return new FieldSchema(name, type, false, 0, null, false, false, null);
    }

    @Test
    void newTypeProvider() {
        OpenSearchTypeProvider provider = new OpenSearchTypeProvider(Map.of("users",
            new Schema(List.of(field("id", "long"), field("name", "keyword")))));
        assertThat(provider.getSchemas()).containsKey("users");
    }

    @ParameterizedTest
    @ValueSource(strings = {"", "_hidden", "-leading", "Upper", "a/b", "idx; DROP", "logs-*", "a b", "a,b"})
    void loadTableSchemaRejectsInvalidNames(String name) {
        OpenSearchTypeProvider provider = new OpenSearchTypeProvider();
        assertThatThrownBy(() -> provider.loadTableSchema(name, "{\"x\": {\"mappings\": " + productsMapping() + "}}"))
            .isInstanceOf(InvalidSchemaException.class)
            .hasMessageContaining("invalid index name");
    }

    @Test
    void loadTableSchemaReadsAMappingResponse() throws Exception {
        OpenSearchTypeProvider provider = new OpenSearchTypeProvider();
        provider.loadTableSchema("products", "{\"products\": {\"mappings\": " + productsMapping() + "}}");
        assertThat(provider.getSchemas().get("products").findField("variants")).isPresent();

        // An alias: the response is keyed by the concrete index, and holds exactly one.
        provider.loadTableSchema("current", "{\"products-v2\": {\"mappings\": " + productsMapping() + "}}");
        assertThat(provider.getSchemas()).containsKeys("products", "current");
    }

    @Test
    void loadTableSchemaErrors() {
        OpenSearchTypeProvider provider = new OpenSearchTypeProvider();
        String m = "{\"mappings\": " + productsMapping() + "}";
        assertThatThrownBy(() -> provider.loadTableSchema("products", "{\"a\": " + m + ", \"b\": " + m + "}"))
            .isInstanceOf(InvalidSchemaException.class).hasMessageContaining("contains 2 indices");
        assertThatThrownBy(() -> provider.loadTableSchema("products", "{\"products\": {\"mappings\": {}}}"))
            .isInstanceOf(InvalidSchemaException.class).hasMessageContaining("no mapped fields");
        assertThatThrownBy(() -> provider.loadTableSchema("products", "{\"products\": {}}"))
            .isInstanceOf(InvalidSchemaException.class).hasMessageContaining("empty mapping");
        assertThatThrownBy(() -> provider.loadTableSchema("products", "{\"products\": "))
            .isInstanceOf(InvalidSchemaException.class).hasMessageContaining("malformed");
        assertThatThrownBy(() -> provider.loadTableSchema("products", "[]"))
            .isInstanceOf(InvalidSchemaException.class);
        assertThat(provider.getSchemas()).isEmpty();
    }

    @Test
    void parseMapping() throws Exception {
        List<FieldSchema> fields = OpenSearchTypeProvider.parseMapping(productsMapping());
        Map<String, FieldSchema> byName = fields.stream().collect(Collectors.toMap(FieldSchema::name, Function.identity()));
        assertThat(fields).extracting(FieldSchema::name)
            .containsExactly("active", "created_at", "description", "dims", "extra", "name", "price", "stock", "variants");

        assertThat(byName.get("name").type()).isEqualTo("keyword");
        assertThat(byName.get("description").type()).isEqualTo("text");
        assertThat(byName.get("description").schema()).as("multi-fields are not schema fields").isEmpty();
        assertThat(byName.get("price").type()).isEqualTo("double");
        assertThat(byName.get("stock").type()).isEqualTo("long");
        assertThat(byName.get("active").type()).isEqualTo("boolean");
        assertThat(byName.get("created_at").type()).isEqualTo("date");

        FieldSchema dims = byName.get("dims");
        assertThat(dims.type()).isEqualTo("object");
        assertThat(dims.repeated()).isFalse();
        assertThat(dims.schema()).extracting(FieldSchema::name).containsExactly("height", "width");

        FieldSchema variants = byName.get("variants");
        assertThat(variants.type()).isEqualTo("nested");
        assertThat(variants.repeated()).isTrue();
        assertThat(variants.dimensions()).isEqualTo(1);
        assertThat(variants.schema()).hasSize(3);
        FieldSchema attrs = variants.schema().get(0);
        assertThat(attrs.name()).isEqualTo("attrs");
        assertThat(attrs.type()).isEqualTo("object");
        assertThat(attrs.schema()).extracting(FieldSchema::name).containsExactly("color");

        assertThat(byName.get("extra").isJSON()).isTrue();
    }

    @Test
    void parseMappingErrors() throws Exception {
        assertThatThrownBy(() -> OpenSearchTypeProvider.parseMapping(null)).isInstanceOf(InvalidSchemaException.class);
        assertThatThrownBy(() -> OpenSearchTypeProvider.parseMapping("")).isInstanceOf(InvalidSchemaException.class);
        assertThatThrownBy(() -> OpenSearchTypeProvider.parseMapping("{\"properties\": "))
            .isInstanceOf(InvalidSchemaException.class);
        assertThatThrownBy(() -> OpenSearchTypeProvider.parseMapping("{\"properties\": {\"a\": {\"type\": 1}}}"))
            .isInstanceOf(InvalidSchemaException.class);
        assertThatThrownBy(() -> OpenSearchTypeProvider.parseMapping("{\"properties\": []}"))
            .isInstanceOf(InvalidSchemaException.class);
        assertThat(OpenSearchTypeProvider.parseMapping("{}")).isEmpty();
    }

    @Test
    void parseMappingCapsNesting() {
        String deep = "{\"type\": \"keyword\"}";
        for (int i = 0; i < OpenSearchTypeProvider.MAX_MAPPING_DEPTH + 2; i++) {
            deep = "{\"properties\": {\"f\": " + deep + "}}";
        }
        String mapping = deep;
        assertThatThrownBy(() -> OpenSearchTypeProvider.parseMapping(mapping))
            .isInstanceOf(InvalidSchemaException.class)
            .hasMessageContaining("nesting exceeds");
    }

    @Test
    void findStructType() throws Exception {
        OpenSearchTypeProvider provider = productsProvider();
        for (String name : List.of("products", "products.dims", "products.variants", "products.variants.attrs")) {
            Optional<CelType> type = provider.findType(name);
            assertThat(type).as(name).isPresent();
            assertThat(type.get().name()).isEqualTo(name);
        }
        for (String name : List.of("missing", "products.name", "products.dims.width", "products.nope")) {
            assertThat(provider.findType(name)).as(name).isEmpty();
        }
        assertThat(provider.types()).extracting(CelType::name)
            .containsExactlyInAnyOrder("products", "products.dims", "products.variants", "products.variants.attrs");
    }

    /** An index name may hold dots: the struct name resolves to the longest index name it begins with. */
    @Test
    void findStructTypeOfAnIndexNameWithDots() throws Exception {
        List<FieldSchema> mapping = OpenSearchTypeProvider.parseMapping(productsMapping());
        OpenSearchTypeProvider provider = new OpenSearchTypeProvider(Map.of(
            "logs", new Schema(List.of(field("id", "long"))),
            "logs.2024", new Schema(mapping)));
        StructType index = (StructType) provider.findType("logs.2024").orElseThrow();
        assertThat(index.name()).isEqualTo("logs.2024");
        assertThat(index.findField("dims")).isPresent();
        StructType dims = (StructType) provider.findType("logs.2024.dims").orElseThrow();
        assertThat(dims.findField("width").map(f -> f.type())).contains(SimpleType.DOUBLE);
        assertThat(provider.findType("logs")).isPresent();
        assertThat(provider.findType("logs.2025")).isEmpty();
        assertThat(provider.findType("logs.2024.missing")).isEmpty();
        assertThat(provider.findType("logs.2024x")).isEmpty();

        provider.loadTableSchema("app.logs.2024", "{\"app.logs.2024\": {\"mappings\": " + productsMapping() + "}}");
        CelCompiler compiler = CelCompilerFactory.standardCelCompilerBuilder()
            .setTypeProvider(provider)
            .addVar("l", provider.findType("app.logs.2024").orElseThrow())
            .build();
        CelAbstractSyntaxTree ast = compiler.compile("l.dims.width > 10.0").getAst();
        assertThat(Cel2Sql.convert(ast, opts -> opts.withDialect(new OpenSearchDialect()))).isEqualTo("l.dims.width > 10.0");
    }

    @Test
    void findStructFieldNames() throws Exception {
        StructType dims = (StructType) productsProvider().findType("products.dims").orElseThrow();
        assertThat(dims.fieldNames()).containsExactly("height", "width");
    }

    static Stream<Arguments> fieldTypes() {
        return Stream.of(
            Arguments.of("products", "name", "string"),
            Arguments.of("products", "description", "string"),
            Arguments.of("products", "price", "double"),
            Arguments.of("products", "stock", "int"),
            Arguments.of("products", "active", "bool"),
            Arguments.of("products", "created_at", "google.protobuf.Timestamp"),
            Arguments.of("products", "extra", "dyn"),
            Arguments.of("products", "dims", "products.dims"),
            Arguments.of("products", "variants", "list(products.variants)"),
            Arguments.of("products.dims", "width", "double"),
            Arguments.of("products.variants", "sku", "string"),
            Arguments.of("products.variants", "attrs", "products.variants.attrs"),
            Arguments.of("products.variants.attrs", "color", "string"));
    }

    @ParameterizedTest(name = "{0}.{1}")
    @MethodSource("fieldTypes")
    void findStructFieldType(String structType, String field, String want) throws Exception {
        StructType struct = (StructType) productsProvider().findType(structType).orElseThrow();
        assertThat(describe(struct.findField(field).orElseThrow().type())).isEqualTo(want);
    }

    @Test
    void findStructFieldTypeMissing() throws Exception {
        StructType products = (StructType) productsProvider().findType("products").orElseThrow();
        assertThat(products.findField("nope")).isEmpty();
        assertThat(productsProvider().findType("missing")).isEmpty();
    }

    @Test
    void otherTypes() {
        OpenSearchTypeProvider provider = new OpenSearchTypeProvider(Map.of("t", new Schema(List.of(
            field("ip", "ip"), field("b", "binary"), field("f", "half_float"), field("ts", "date_nanos"),
            field("geo", "geo_point"), new FieldSchema("tags", "keyword", true, 1, null, false, false, null)))));
        StructType t = (StructType) provider.findType("t").orElseThrow();
        Map<String, CelType> want = Map.of("ip", SimpleType.STRING, "b", SimpleType.BYTES, "f", SimpleType.DOUBLE,
            "ts", SimpleType.TIMESTAMP, "geo", SimpleType.DYN, "tags", ListType.create(SimpleType.STRING));
        want.forEach((name, type) -> assertThat(t.findField(name).orElseThrow().type()).as(name).isEqualTo(type));
    }

    // ===== end to end =====

    private static CelCompiler compiler() throws InvalidSchemaException {
        OpenSearchTypeProvider provider = productsProvider();
        return CelCompilerFactory.standardCelCompilerBuilder()
            .setStandardMacros(CelStandardMacro.STANDARD_MACROS)
            .setTypeProvider(provider)
            .addVar("p", provider.findType("products").orElseThrow())
            .build();
    }

    static Stream<Arguments> endToEnd() {
        return Stream.of(
            // A nested field is a list of objects (its CEL type is a list of structs): exists()
            // with one comparison of a field of the element is a comparison on nested().
            Arguments.of("p.dims.width > 10.0 && p.variants.exists(v, v.sku == \"A\")",
                "p.dims.width > 10.0 AND nested(p.variants.sku, p.variants) = 'A'"),
            Arguments.of("p.variants.exists(v, v.attrs.color == \"red\")",
                "nested(p.variants.attrs.color, p.variants) = 'red'"),
            Arguments.of("!p.active || p.stock == 0", "p.active = false OR p.stock = 0"),
            Arguments.of("p.name in [\"a\", \"b\"] && p.created_at < timestamp(\"2024-06-01T00:00:00Z\")",
                "p.name IN ('a', 'b') AND p.created_at < CAST('2024-06-01T00:00:00Z' AS TIMESTAMP)"),
            Arguments.of("has(p.dims.height)", "p.dims.height IS NOT NULL"));
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("endToEnd")
    void endToEndConversion(String cel, String want) throws Exception {
        CelAbstractSyntaxTree ast = compiler().compile(cel).getAst();
        assertThat(Cel2Sql.convert(ast, opts -> opts.withDialect(new OpenSearchDialect()))).isEqualTo(want);
    }

    /**
     * all(), two comparisons that may match two different elements, comparing an object element
     * as a whole, and the negation of exists() over a list of objects have no form on the
     * plugin's current engine.
     */
    @ParameterizedTest
    @ValueSource(strings = {
        "p.variants.all(v, v.qty > 0)",
        "p.variants.exists(v, v.qty > 0 && v.attrs.color == \"red\")",
        "p.variants.exists(v, v.qty != 0)",
        "!p.variants.exists(v, v.qty > 0)",
    })
    void unsupportedComprehensions(String cel) throws Exception {
        CelAbstractSyntaxTree ast = compiler().compile(cel).getAst();
        assertThatThrownBy(() -> Cel2Sql.convert(ast, opts -> opts.withDialect(new OpenSearchDialect())))
            .isInstanceOf(ConversionException.class);
    }

    /** The type in cel-go's notation, for comparing with the Go test's expectations. */
    private static String describe(CelType type) {
        if (type instanceof ListType list) {
            return "list(" + describe(list.elemType()) + ")";
        }
        return type.name();
    }
}
