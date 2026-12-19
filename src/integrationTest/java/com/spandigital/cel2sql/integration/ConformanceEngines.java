package com.spandigital.cel2sql.integration;

import com.spandigital.cel2sql.conformance.ConformanceRunner;
import com.spandigital.cel2sql.conformance.Suite;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * The databases the conformance suite's rows checks run on: JDBC connections for the engines
 * with SQL fixtures, and an {@link OpenSearchEngine} when a node is available.
 *
 * <p>Each engine is a single JDBC connection, not a pool: the fixture SQL sets the session time
 * zone, so the suite's SPEC.md requires the queries to run in the session that loaded the
 * fixtures. For the in-memory engines it is also the only connection that sees the tables.</p>
 */
final class ConformanceEngines implements ConformanceRunner.RowsEngines, AutoCloseable {

    private static final int QUERY_TIMEOUT_SECONDS = 30;

    private final Suite suite;
    private final Map<String, Connection> connections = new LinkedHashMap<>();
    private OpenSearchEngine openSearch;
    private String openSearchUnavailable = "no OpenSearch node";

    ConformanceEngines(Suite suite) {
        this.suite = suite;
    }

    /**
     * Adds an engine: takes ownership of a connection to an empty database and loads
     * {@code fixtures/ddl/<engine>.sql} into it.
     */
    void add(String engine, Connection connection) throws SQLException, IOException {
        connections.put(engine, connection);
        loadFixtures(connection, suite.ddl(engine));
    }

    /**
     * Adds the OpenSearch engine: loads {@code fixtures/opensearch} into the node at {@code url},
     * replacing the indices of the suite's datasets.
     */
    void addOpenSearch(String url) throws IOException, InterruptedException {
        openSearch = new OpenSearchEngine(url, suite.dir());
    }

    /** Why the OpenSearch rows checks do not run, when no node was added. */
    void openSearchUnavailable(String reason) {
        openSearchUnavailable = reason;
    }

    /** The version of the OpenSearch node, or null without one. */
    String openSearchVersion() {
        return openSearch == null ? null : openSearch.version();
    }

    /**
     * Executes the fixture file one line at a time, skipping blank lines and lines that begin
     * with {@code --}, as SPEC.md prescribes.
     */
    private static void loadFixtures(Connection connection, Path path) throws SQLException, IOException {
        List<String> lines = Files.readAllLines(path, StandardCharsets.UTF_8);
        try (Statement stmt = connection.createStatement()) {
            // The lines are SQL, not JDBC escape syntax: the JSON values hold braces.
            stmt.setEscapeProcessing(false);
            for (int i = 0; i < lines.size(); i++) {
                String line = lines.get(i);
                if (line.isBlank() || line.startsWith("--")) {
                    continue;
                }
                try {
                    stmt.execute(line);
                } catch (SQLException e) {
                    throw new SQLException(path + ":" + (i + 1) + ": " + e.getMessage(), e);
                }
            }
        }
    }

    @Override
    public String unavailable(String engine) {
        if ("opensearch".equals(engine)) {
            return openSearch != null ? null : openSearchUnavailable;
        }
        return connections.containsKey(engine) ? null : "no connection to " + engine;
    }

    @Override
    public List<Long> queryIds(String engine, String query, List<Object> params) throws Exception {
        if ("opensearch".equals(engine)) {
            return openSearch.queryIds(query, params);
        }
        Connection connection = connections.get(engine);
        if (params == null) {
            try (Statement stmt = connection.createStatement()) {
                stmt.setEscapeProcessing(false);
                stmt.setQueryTimeout(QUERY_TIMEOUT_SECONDS);
                try (ResultSet rs = stmt.executeQuery(query)) {
                    return ids(rs);
                }
            }
        }
        try (PreparedStatement stmt = connection.prepareStatement(jdbcPlaceholders(query, params.size()))) {
            stmt.setQueryTimeout(QUERY_TIMEOUT_SECONDS);
            for (int i = 0; i < params.size(); i++) {
                Object param = params.get(i);
                if (param instanceof String s) {
                    stmt.setString(i + 1, s);
                } else if (param instanceof Long l) {
                    stmt.setLong(i + 1, l);
                } else if (param instanceof Double d) {
                    stmt.setDouble(i + 1, d);
                } else if (param instanceof Boolean b) {
                    stmt.setBoolean(i + 1, b);
                } else if (param instanceof byte[] bytes) {
                    stmt.setBytes(i + 1, bytes);
                } else {
                    stmt.setObject(i + 1, param);
                }
            }
            try (ResultSet rs = stmt.executeQuery()) {
                return ids(rs);
            }
        }
    }

    /** The first column of the first row of a query, as a string; for checks of the session itself. */
    String scalar(String engine, String query) throws SQLException {
        try (Statement stmt = connections.get(engine).createStatement(); ResultSet rs = stmt.executeQuery(query)) {
            return rs.next() ? rs.getString(1) : null;
        }
    }

    private static List<Long> ids(ResultSet rs) throws SQLException {
        List<Long> ids = new ArrayList<>();
        while (rs.next()) {
            ids.add(rs.getLong(1));
        }
        return ids;
    }

    /**
     * Rewrites the dialect's placeholders ({@code $1}, {@code @p1}) to JDBC's {@code ?}, as the
     * other integration tests do, but only outside quoted literals, and only when the
     * placeholders are numbered 1..n in order of appearance, which is what binding by position
     * assumes. A {@code ?} placeholder is left as it is.
     */
    static String jdbcPlaceholders(String sql, int paramCount) throws SQLException {
        StringBuilder out = new StringBuilder();
        int next = 1;
        int positional = 0;
        boolean numbered = false;
        for (int i = 0; i < sql.length(); ) {
            char ch = sql.charAt(i);
            if (ch == '\'') {
                // A quoted literal; '' is an escaped quote. Parameterized SQL from a dialect
                // with numbered placeholders has no backslash escapes.
                int end = i + 1;
                while (end < sql.length()) {
                    if (sql.charAt(end) == '\'') {
                        if (end + 1 < sql.length() && sql.charAt(end + 1) == '\'') {
                            end += 2;
                            continue;
                        }
                        break;
                    }
                    end++;
                }
                end = Math.min(end + 1, sql.length());
                out.append(sql, i, end);
                i = end;
                continue;
            }
            int prefix = ch == '$' ? 1 : (sql.startsWith("@p", i) ? 2 : 0);
            int digits = i + prefix;
            while (prefix > 0 && digits < sql.length() && Character.isDigit(sql.charAt(digits))) {
                digits++;
            }
            if (prefix > 0 && digits > i + prefix) {
                int number = Integer.parseInt(sql.substring(i + prefix, digits));
                if (number != next) {
                    throw new SQLException("cannot bind by position: placeholder " + sql.substring(i, digits)
                        + " appears where number " + next + " was expected in: " + sql);
                }
                next++;
                numbered = true;
                out.append('?');
                i = digits;
                continue;
            }
            if (ch == '?') {
                positional++;
            }
            out.append(ch);
            i++;
        }
        int found = numbered ? next - 1 : positional;
        if (numbered && positional > 0 || found != paramCount) {
            throw new SQLException("cannot bind by position: " + paramCount + " values for " + found
                + " placeholders in: " + sql);
        }
        return out.toString();
    }

    @Override
    public void close() throws SQLException {
        SQLException first = null;
        for (Connection connection : connections.values()) {
            try {
                connection.close();
            } catch (SQLException e) {
                if (first == null) {
                    first = e;
                }
            }
        }
        connections.clear();
        if (first != null) {
            throw first;
        }
    }
}
