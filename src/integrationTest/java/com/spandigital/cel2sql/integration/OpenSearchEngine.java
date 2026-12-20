package com.spandigital.cel2sql.integration;

import org.yaml.snakeyaml.LoaderOptions;
import org.yaml.snakeyaml.Yaml;
import org.yaml.snakeyaml.constructor.SafeConstructor;

import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Stream;

/**
 * The conformance suite's fixtures loaded into an OpenSearch node, queried through its SQL
 * plugin, as SPEC.md ("rows") prescribes and the suite's own runner does.
 *
 * <p>There is no SQL DDL: each dataset is an index created from
 * {@code fixtures/opensearch/<dataset>.json} and filled from {@code <dataset>.ndjson}. A query
 * goes to {@code POST /_plugins/_sql?format=jdbc}, bound values in its {@code parameters} array.
 * A query that the plugin's current engine cannot plan falls back to its legacy engine; SPEC.md
 * ("OpenSearch") requires the current engine, so such a query fails here, as a query error
 * does. The current engine answers {@code _explain} with its plan under {@code root}.</p>
 */
final class OpenSearchEngine {

    private static final Duration TIMEOUT = Duration.ofSeconds(60);

    private final String url;
    private final HttpClient http = HttpClient.newBuilder().connectTimeout(TIMEOUT).build();
    private final String version;

    /** Loads every index of {@code fixtures/opensearch} under {@code suiteDir} into the node at {@code url}. */
    OpenSearchEngine(String url, Path suiteDir) throws IOException, InterruptedException {
        this.url = url.replaceAll("/+$", "");
        // The plugin runs each condition it cannot turn into a query as a new script; the default
        // limit, 75 every five minutes, is less than the cases need. Each query also opens a point
        // in time that the plugin does not close, and a node allows 300 by default.
        request("PUT", "/_cluster/settings",
            "{\"persistent\":{\"script.context.filter.max_compilations_rate\":\"10000/1m\","
                + "\"search.max_open_pit_context\":10000}}",
            "application/json", Set.of(200));
        Path fixtures = suiteDir.resolve("fixtures").resolve("opensearch");
        List<Path> indexFiles;
        try (Stream<Path> files = Files.list(fixtures)) {
            indexFiles = files.filter(p -> p.getFileName().toString().endsWith(".json")).sorted().toList();
        }
        for (Path indexFile : indexFiles) {
            String file = indexFile.getFileName().toString();
            String index = file.substring(0, file.length() - ".json".length());
            request("DELETE", "/" + index, null, null, Set.of(200, 404));
            request("PUT", "/" + index, Files.readString(indexFile, StandardCharsets.UTF_8), "application/json", Set.of(200));
            String docs = Files.readString(indexFile.resolveSibling(index + ".ndjson"), StandardCharsets.UTF_8);
            Object result = request("POST", "/_bulk?refresh=true", docs, "application/x-ndjson", Set.of(200));
            if (result instanceof Map<?, ?> m && Boolean.TRUE.equals(m.get("errors"))) {
                throw new IOException("fixtures/opensearch/" + index + ".ndjson: bulk load failed");
            }
        }
        Object root = request("GET", "/", null, null, Set.of(200));
        this.version = String.valueOf(((Map<?, ?>) ((Map<?, ?>) root).get("version")).get("number"));
    }

    String version() {
        return version;
    }

    List<Long> queryIds(String query, List<Object> params) throws IOException, InterruptedException {
        Map<String, Object> body = new LinkedHashMap<>();
        body.put("query", query);
        if (params != null && !params.isEmpty()) {
            List<Map<String, Object>> parameters = new ArrayList<>();
            for (Object p : params) {
                parameters.add(parameter(p));
            }
            body.put("parameters", parameters);
        }
        String json = toJson(body);
        Object result = request("POST", "/_plugins/_sql?format=jdbc", json, "application/json", Set.of(200, 400, 500, 503));
        if (!(result instanceof Map<?, ?> m) || m.containsKey("error") || !(m.get("datarows") instanceof List<?> rows)) {
            Object error = result instanceof Map<?, ?> m2 ? m2.get("error") : result;
            if (error instanceof Map<?, ?> e) {
                error = e.get("type") + ": " + e.get("reason") + ": " + e.get("details");
            }
            throw new IOException(String.valueOf(error).replaceAll("\\s+", " "));
        }
        Object plan = request("POST", "/_plugins/_sql/_explain", json, "application/json", Set.of(200));
        if (!(plan instanceof Map<?, ?> p) || !p.containsKey("root")) {
            throw new IOException("the query runs on the SQL plugin's legacy engine only");
        }
        List<Long> ids = new ArrayList<>();
        for (Object row : rows) {
            ids.add(Long.parseLong(String.valueOf(((List<?>) row).get(0))));
        }
        return ids;
    }

    /** A bound value as an entry of the SQL plugin's {@code parameters} array. */
    private static Map<String, Object> parameter(Object value) {
        String type;
        if (value instanceof Boolean) {
            type = "boolean";
        } else if (value instanceof Long || value instanceof Integer) {
            type = "long";
        } else if (value instanceof Double || value instanceof Float) {
            type = "double";
        } else if (value instanceof String) {
            type = "string";
        } else {
            throw new IllegalArgumentException("no OpenSearch parameter type for " + value.getClass().getName());
        }
        Map<String, Object> p = new LinkedHashMap<>();
        p.put("type", type);
        p.put("value", value);
        return p;
    }

    private Object request(String method, String path, String body, String contentType, Set<Integer> ok)
        throws IOException, InterruptedException {
        HttpRequest.Builder b = HttpRequest.newBuilder(URI.create(url + path)).timeout(TIMEOUT);
        if (body == null) {
            b.method(method, HttpRequest.BodyPublishers.noBody());
        } else {
            b.header("Content-Type", contentType).method(method, HttpRequest.BodyPublishers.ofString(body, StandardCharsets.UTF_8));
        }
        HttpResponse<String> response = http.send(b.build(), HttpResponse.BodyHandlers.ofString(StandardCharsets.UTF_8));
        if (!ok.contains(response.statusCode())) {
            throw new IOException(method + " " + path + ": " + response.statusCode() + " "
                + response.body().replaceAll("\\s+", " "));
        }
        String payload = response.body();
        return payload.isBlank() ? null : parseJson(payload);
    }

    /** JSON is YAML too; SnakeYAML reads the responses without another test dependency. */
    private static Object parseJson(String json) {
        LoaderOptions options = new LoaderOptions();
        options.setCodePointLimit(Integer.MAX_VALUE);
        return new Yaml(new SafeConstructor(options)).load(json);
    }

    private static String toJson(Object value) {
        if (value == null) {
            return "null";
        }
        if (value instanceof Map<?, ?> m) {
            StringBuilder b = new StringBuilder("{");
            for (Map.Entry<?, ?> e : m.entrySet()) {
                if (b.length() > 1) {
                    b.append(',');
                }
                b.append(toJson(String.valueOf(e.getKey()))).append(':').append(toJson(e.getValue()));
            }
            return b.append('}').toString();
        }
        if (value instanceof List<?> l) {
            StringBuilder b = new StringBuilder("[");
            for (Object o : l) {
                if (b.length() > 1) {
                    b.append(',');
                }
                b.append(toJson(o));
            }
            return b.append(']').toString();
        }
        if (value instanceof Number || value instanceof Boolean) {
            return String.valueOf(value);
        }
        String s = String.valueOf(value);
        StringBuilder b = new StringBuilder("\"");
        for (int i = 0; i < s.length(); i++) {
            char c = s.charAt(i);
            switch (c) {
                case '"' -> b.append("\\\"");
                case '\\' -> b.append("\\\\");
                case '\n' -> b.append("\\n");
                case '\r' -> b.append("\\r");
                case '\t' -> b.append("\\t");
                default -> {
                    if (c < 0x20) {
                        b.append(String.format("\\u%04x", (int) c));
                    } else {
                        b.append(c);
                    }
                }
            }
        }
        return b.append('"').toString();
    }
}
