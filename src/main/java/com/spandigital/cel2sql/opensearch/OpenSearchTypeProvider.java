package com.spandigital.cel2sql.opensearch;

import com.google.common.collect.ImmutableCollection;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableSet;
import com.spandigital.cel2sql.schema.FieldSchema;
import com.spandigital.cel2sql.schema.Schema;
import dev.cel.common.types.CelType;
import dev.cel.common.types.CelTypeProvider;
import dev.cel.common.types.ListType;
import dev.cel.common.types.SimpleType;
import dev.cel.common.types.StructType;

import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.TreeMap;
import java.util.regex.Pattern;

/**
 * Builds cel2sql schemas from OpenSearch index mappings and declares them to the CEL compiler.
 *
 * <p>A mapping, as returned by {@code GET /<index>/_mapping}, becomes a {@link Schema}: scalar
 * field types map to CEL scalars, {@code object} fields become nested schemas addressed by dot
 * path ({@code p.dims.width}) and {@code nested} fields become lists of nested schemas that CEL
 * comprehensions iterate ({@code p.variants.exists(v, v.sku == "A")}), which the OpenSearch
 * dialect writes as {@code EXISTS (SELECT * FROM p.variants AS v WHERE v.sku = 'A')}.</p>
 *
 * <p>The provider is a {@link CelTypeProvider}: each index is a struct type named after it, and
 * each object or nested field a struct type named by its dotted path ({@code products.dims},
 * {@code products.variants}). Pass it to {@code CelCompilerBuilder.setTypeProvider} and declare
 * a variable of the index's type:</p>
 *
 * <pre>{@code
 * OpenSearchTypeProvider provider = new OpenSearchTypeProvider();
 * provider.loadTableSchema("products", mappingResponseJson); // the body of GET /products/_mapping
 * CelCompiler compiler = CelCompilerFactory.standardCelCompilerBuilder()
 *     .setStandardMacros(CelStandardMacro.STANDARD_MACROS)
 *     .setTypeProvider(provider)
 *     .addVar("p", provider.findType("products").orElseThrow())
 *     .build();
 * String sql = Cel2Sql.convert(compiler.compile("p.dims.width > 10.0").getAst(),
 *     opts -> opts.withDialect(new OpenSearchDialect()));
 * }</pre>
 *
 * <p>The provider does not talk to OpenSearch: the caller fetches the mapping with whatever
 * client it already uses and passes the response body. It has no JSON dependency; mappings are
 * read with a built-in reader. Ported from the Go {@code opensearch/provider.go}.</p>
 */
public final class OpenSearchTypeProvider implements CelTypeProvider {

    /**
     * OpenSearch index naming rules: lowercase, must not start with {@code _}, {@code -} or
     * {@code +}, and none of {@code \ / * ? " < > | , # :} or whitespace. The name is validated
     * so that an alias pattern or wildcard is never accepted.
     */
    private static final Pattern VALID_INDEX_NAME = Pattern.compile("^[a-z0-9][a-z0-9_.+-]{0,254}$");

    /** The deepest nesting of object and nested properties accepted. */
    static final int MAX_MAPPING_DEPTH = 32;

    private final Map<String, Schema> schemas;

    /** Creates a provider with no schemas; add them with {@link #loadTableSchema}. */
    public OpenSearchTypeProvider() {
        this(Map.of());
    }

    /** Creates a provider over pre-defined schemas, keyed by index name. */
    public OpenSearchTypeProvider(Map<String, Schema> schemas) {
        this.schemas = new LinkedHashMap<>(schemas == null ? Map.of() : schemas);
    }

    /**
     * Registers the mapping of an index under the index name, from the body of a
     * {@code GET /<index>/_mapping} response: {@code {"<index>": {"mappings": {...}}}}. When the
     * name is an alias, the response is keyed by the concrete index, and a response with exactly
     * one index is accepted.
     *
     * @throws InvalidSchemaException if the index name is invalid, the response is malformed or
     *                                does not hold the index, or the index has no mapped fields
     */
    public void loadTableSchema(String indexName, String mappingResponseJson) throws InvalidSchemaException {
        if (indexName == null || !VALID_INDEX_NAME.matcher(indexName).matches()) {
            throw new InvalidSchemaException("invalid schema: invalid index name \"" + indexName + "\"");
        }
        Object response;
        try {
            response = Json.parse(mappingResponseJson == null ? "" : mappingResponseJson);
        } catch (Json.MalformedException e) {
            throw new InvalidSchemaException("invalid schema: malformed mapping response for \"" + indexName
                    + "\": " + e.getMessage(), e);
        }
        if (!(response instanceof Map<?, ?> indices)) {
            throw new InvalidSchemaException("invalid schema: mapping response for \"" + indexName
                    + "\" is not a JSON object");
        }
        Object entry = indices.get(indexName);
        if (entry == null) {
            if (indices.size() != 1) {
                throw new InvalidSchemaException("invalid schema: mapping response for \"" + indexName
                        + "\" contains " + indices.size() + " indices");
            }
            entry = indices.values().iterator().next();
        }
        if (!(entry instanceof Map<?, ?> entryMap)) {
            throw new InvalidSchemaException("invalid schema: index \"" + indexName + "\": malformed mapping");
        }
        List<FieldSchema> fields;
        try {
            fields = parseMapping(entryMap.get("mappings"));
        } catch (InvalidSchemaException e) {
            throw new InvalidSchemaException("invalid schema: index \"" + indexName + "\": " + e.getMessage(), e);
        }
        if (fields.isEmpty()) {
            throw new InvalidSchemaException("invalid schema: index \"" + indexName + "\" has no mapped fields");
        }
        schemas.put(indexName, new Schema(fields));
    }

    /** Returns the registered schemas, keyed by index name, for {@code ConvertOptions.withSchemas}. */
    public Map<String, Schema> getSchemas() {
        return Collections.unmodifiableMap(schemas);
    }

    // ===== mapping =====

    /**
     * Converts the {@code "mappings"} object of a {@code GET _mapping} response, given as JSON
     * text, into field schemas. Multi-fields ({@code "fields"}) are ignored, properties come in
     * name order, and nesting is capped at {@value #MAX_MAPPING_DEPTH} levels.
     *
     * @throws InvalidSchemaException if the text is empty or not a well-formed mapping
     */
    public static List<FieldSchema> parseMapping(String mappingsJson) throws InvalidSchemaException {
        if (mappingsJson == null || mappingsJson.isEmpty()) {
            throw new InvalidSchemaException("empty mapping");
        }
        Object root;
        try {
            root = Json.parse(mappingsJson);
        } catch (Json.MalformedException e) {
            throw new InvalidSchemaException("malformed mapping: " + e.getMessage(), e);
        }
        // A JSON null is a mapping with no properties, as in Go.
        return root == null ? List.of() : parseMapping(root);
    }

    private static List<FieldSchema> parseMapping(Object root) throws InvalidSchemaException {
        if (root == null) {
            throw new InvalidSchemaException("empty mapping");
        }
        return propertiesToFields(node(root).properties, 0);
    }

    /** The subset of an OpenSearch field mapping needed to build a schema. */
    private record MappingNode(String type, Map<String, Object> properties) {}

    @SuppressWarnings("unchecked")
    private static MappingNode node(Object value) throws InvalidSchemaException {
        if (value == null) {
            return new MappingNode("", Map.of());
        }
        if (!(value instanceof Map<?, ?> map)) {
            throw new InvalidSchemaException("malformed mapping: a field mapping is not a JSON object");
        }
        Object type = map.get("type");
        if (type != null && !(type instanceof String)) {
            throw new InvalidSchemaException("malformed mapping: \"type\" is not a string");
        }
        Object properties = map.get("properties");
        if (properties != null && !(properties instanceof Map)) {
            throw new InvalidSchemaException("malformed mapping: \"properties\" is not a JSON object");
        }
        return new MappingNode(type == null ? "" : (String) type,
                properties == null ? Map.of() : (Map<String, Object>) properties);
    }

    private static List<FieldSchema> propertiesToFields(Map<String, Object> props, int depth)
            throws InvalidSchemaException {
        if (depth > MAX_MAPPING_DEPTH) {
            throw new InvalidSchemaException("mapping nesting exceeds " + MAX_MAPPING_DEPTH + " levels");
        }
        List<FieldSchema> fields = new ArrayList<>(props.size());
        for (Map.Entry<String, Object> e : new TreeMap<>(props).entrySet()) {
            String name = e.getKey();
            MappingNode node = node(e.getValue());
            String type = node.type().toLowerCase(Locale.ROOT);
            switch (type) {
                case "nested" -> fields.add(new FieldSchema(name, type, true, 1,
                        propertiesToFields(node.properties(), depth + 1), false, false, "nested"));
                // A field with properties and no explicit type is an object.
                case "object", "" -> fields.add(new FieldSchema(name, "object", false, 0,
                        propertiesToFields(node.properties(), depth + 1), false, false, null));
                case "flat_object" -> fields.add(new FieldSchema(name, type, false, 0, null, true, false, null));
                default -> fields.add(new FieldSchema(name, type, false, 0, null, false, false, null));
            }
        }
        return fields;
    }

    // ===== CEL types =====

    /**
     * The CEL type of an OpenSearch field type name: {@code keyword}, {@code text} and other
     * string types are {@code string}; integer types {@code int}; floating-point types
     * {@code double}; {@code boolean} {@code bool}; {@code binary} {@code bytes};
     * {@code date} and {@code date_nanos} {@code timestamp}; anything else (an object without
     * known properties, {@code flat_object}, geo types) {@code dyn}.
     */
    public static CelType celType(String opensearchType) {
        return switch (opensearchType == null ? "" : opensearchType.toLowerCase(Locale.ROOT)) {
            case "keyword", "text", "ip", "constant_keyword", "wildcard", "match_only_text", "search_as_you_type" ->
                    SimpleType.STRING;
            case "byte", "short", "integer", "long", "unsigned_long" -> SimpleType.INT;
            case "float", "half_float", "scaled_float", "double" -> SimpleType.DOUBLE;
            case "boolean" -> SimpleType.BOOL;
            case "binary" -> SimpleType.BYTES;
            case "date", "date_nanos" -> SimpleType.TIMESTAMP;
            default -> SimpleType.DYN;
        };
    }

    /**
     * Resolves a dotted struct name (index, or index.field.subfield) to the schema at that path.
     * An index name may itself hold dots ({@code logs.2024}), so the index is the longest
     * registered name that the struct name is, or begins with followed by a dot; the rest are
     * field names.
     */
    private Optional<Schema> findSchema(String typeName) {
        String index = null;
        for (String name : schemas.keySet()) {
            boolean prefix = typeName.equals(name)
                    || (typeName.startsWith(name) && typeName.charAt(name.length()) == '.');
            if (prefix && (index == null || name.length() > index.length())) {
                index = name;
            }
        }
        if (index == null) {
            return Optional.empty();
        }
        Schema current = schemas.get(index);
        String rest = typeName.substring(index.length());
        String[] parts = rest.isEmpty() ? new String[] {""} : rest.split("\\.", -1);
        for (int i = 1; i < parts.length; i++) {
            Optional<FieldSchema> field = current.findField(parts[i]);
            if (field.isEmpty() || field.get().schema().isEmpty()) {
                return Optional.empty();
            }
            current = new Schema(field.get().schema());
        }
        return Optional.of(current);
    }

    /**
     * The struct type of an index or of an object or nested field, by its dotted path
     * ({@code products}, {@code products.dims}); empty for anything else.
     */
    @Override
    public Optional<CelType> findType(String typeName) {
        return findSchema(typeName).map(s -> structType(typeName, s));
    }

    /** Every struct type: each index and, recursively, each of its object and nested fields. */
    @Override
    public ImmutableCollection<CelType> types() {
        ImmutableList.Builder<CelType> out = ImmutableList.builder();
        schemas.forEach((name, schema) -> collectTypes(name, schema, out));
        return out.build();
    }

    private void collectTypes(String name, Schema schema, ImmutableList.Builder<CelType> out) {
        out.add(structType(name, schema));
        for (FieldSchema field : schema.fields()) {
            if (!field.schema().isEmpty()) {
                collectTypes(name + "." + field.name(), new Schema(field.schema()), out);
            }
        }
    }

    private static StructType structType(String name, Schema schema) {
        ImmutableSet.Builder<String> names = ImmutableSet.builder();
        schema.fields().forEach(f -> names.add(f.name()));
        return StructType.create(name, names.build(),
                fieldName -> schema.findField(fieldName).map(f -> fieldType(name, f)));
    }

    /**
     * The CEL type of a field of the struct {@code structType}: a field with a nested schema is
     * the struct {@code <structType>.<field>}, in a list when it is a nested (multi-valued)
     * mapping; any other field is {@link #celType}, in a list when it is repeated.
     */
    private static CelType fieldType(String structType, FieldSchema field) {
        CelType type = field.schema().isEmpty()
                ? celType(field.type())
                : structType(structType + "." + field.name(), new Schema(field.schema()));
        return field.repeated() ? ListType.create(type) : type;
    }
}
