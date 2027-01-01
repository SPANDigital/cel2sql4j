package com.spandigital.cel2sql.dialect;

import java.util.AbstractList;
import java.util.ArrayList;
import java.util.List;
import java.util.RandomAccess;

/**
 * The steps of a path inside a JSON value: keys, and the literal list indexes that more steps
 * follow (cel2sql-conformance SPEC.md, "JSON key chains", "A chain after a list index"). Each step
 * is its text, a key or an index's decimal digits, so the path is a {@code List<String>} where the
 * dialect methods take one; whether a step is a list index is recorded by position, never read
 * from its text ({@link #isIndex}, {@link Dialect#isJSONListIndexStep(List, int)}). So a key is
 * never taken for an index, whatever it holds: a plain {@code List<String>} holds keys only.
 *
 * <p>{@link #subList} and {@link #copy} keep which steps are indexes.</p>
 */
public final class JSONPath extends AbstractList<String> implements RandomAccess {

    private final List<String> steps;
    private final List<Boolean> indexes;

    /** An empty path. */
    public JSONPath() {
        this.steps = new ArrayList<>();
        this.indexes = new ArrayList<>();
    }

    private JSONPath(List<String> steps, List<Boolean> indexes) {
        this.steps = new ArrayList<>(steps);
        this.indexes = new ArrayList<>(indexes);
    }

    /** A path of the keys {@code keys}, none an index. */
    public static JSONPath ofKeys(List<String> keys) {
        JSONPath path = new JSONPath();
        for (String key : keys) {
            path.addKey(key);
        }
        return path;
    }

    /**
     * {@code path} as a JSONPath: itself if it is one, otherwise a path of its steps as keys.
     */
    public static JSONPath of(List<String> path) {
        return path instanceof JSONPath p ? p : ofKeys(path);
    }

    /** Adds the key {@code key} at the end. */
    public JSONPath addKey(String key) {
        steps.add(key);
        indexes.add(Boolean.FALSE);
        return this;
    }

    /** Adds the list index {@code index} (not negative) at the end. */
    public JSONPath addIndex(long index) {
        if (index < 0) {
            throw new IllegalArgumentException("a list index of a JSON path is not negative");
        }
        steps.add(Long.toString(index));
        indexes.add(Boolean.TRUE);
        return this;
    }

    /** Adds the key {@code key} at the start. */
    public JSONPath prependKey(String key) {
        steps.add(0, key);
        indexes.add(0, Boolean.FALSE);
        return this;
    }

    /** Adds the list index {@code index} (not negative) at the start. */
    public JSONPath prependIndex(long index) {
        if (index < 0) {
            throw new IllegalArgumentException("a list index of a JSON path is not negative");
        }
        steps.add(0, Long.toString(index));
        indexes.add(0, Boolean.TRUE);
        return this;
    }

    /** Whether step {@code i} is a list index rather than a key. */
    public boolean isIndex(int i) {
        return indexes.get(i);
    }

    /** Whether any step is a list index. */
    public boolean hasIndex() {
        return indexes.contains(Boolean.TRUE);
    }

    /** A copy that can be added to without changing this path. */
    public JSONPath copy() {
        return new JSONPath(steps, indexes);
    }

    @Override
    public String get(int i) {
        return steps.get(i);
    }

    @Override
    public int size() {
        return steps.size();
    }

    /** The steps from {@code from} to {@code to}, a copy that keeps which are indexes. */
    @Override
    public JSONPath subList(int from, int to) {
        return new JSONPath(steps.subList(from, to), indexes.subList(from, to));
    }
}
