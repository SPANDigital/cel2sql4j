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

    /** The text of a computed index step, never written: {@link #computedIndex} writes it. */
    private static final String COMPUTED_STEP = "[computed]";

    private final List<String> steps;
    private final List<Boolean> indexes;
    private final List<SqlWriter> computed;
    /** The writers of the computed steps that are literal indexes reading nothing, by identity. */
    private final java.util.Set<SqlWriter> nothingSteps;
    private boolean jsonb = true;

    /** An empty path. */
    public JSONPath() {
        this.steps = new ArrayList<>();
        this.indexes = new ArrayList<>();
        this.computed = new ArrayList<>();
        this.nothingSteps = java.util.Collections.newSetFromMap(new java.util.IdentityHashMap<>());
    }

    private JSONPath(List<String> steps, List<Boolean> indexes, List<SqlWriter> computed,
                     java.util.Set<SqlWriter> nothingSteps, boolean jsonb) {
        this.steps = new ArrayList<>(steps);
        this.indexes = new ArrayList<>(indexes);
        this.computed = new ArrayList<>(computed);
        this.nothingSteps = java.util.Collections.newSetFromMap(new java.util.IdentityHashMap<>());
        this.nothingSteps.addAll(nothingSteps);
        this.jsonb = jsonb;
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
        computed.add(null);
        return this;
    }

    /** Adds the list index {@code index} (not negative) at the end. */
    public JSONPath addIndex(long index) {
        if (index < 0) {
            throw new IllegalArgumentException("a list index of a JSON path is not negative");
        }
        steps.add(Long.toString(index));
        indexes.add(Boolean.TRUE);
        computed.add(null);
        return this;
    }

    /** Adds the key {@code key} at the start. */
    public JSONPath prependKey(String key) {
        steps.add(0, key);
        indexes.add(0, Boolean.FALSE);
        computed.add(0, null);
        return this;
    }

    /** Adds the list index {@code index} (not negative) at the start. */
    public JSONPath prependIndex(long index) {
        if (index < 0) {
            throw new IllegalArgumentException("a list index of a JSON path is not negative");
        }
        steps.add(0, Long.toString(index));
        indexes.add(0, Boolean.TRUE);
        computed.add(0, null);
        return this;
    }

    /**
     * Adds at the start a list index computed at run time: {@code writeIndex} writes the int
     * {@code K}, NULL wherever CEL fails on the index (cel2sql-conformance SPEC.md, "Computed list
     * indexes", "An index into a JSON list"). Its text is never written: a dialect writes it
     * with {@link #computedIndex}.
     */
    public JSONPath prependComputedIndex(SqlWriter writeIndex) {
        if (writeIndex == null) {
            throw new IllegalArgumentException("a computed list index needs its writer");
        }
        steps.add(0, COMPUTED_STEP);
        indexes.add(0, Boolean.TRUE);
        computed.add(0, writeIndex);
        return this;
    }

    /**
     * Adds at the start a literal list index that reads nothing, one that is negative, a fraction
     * or 2^31 or more: CEL fails on it on every list (SPEC.md, "JSON key chains", "List indexes
     * that read nothing"). The step is the computed index {@code NULL}, which makes every read
     * through it NULL, and {@link #readsNothing} is set so that a read can be written
     * {@code NULL} itself.
     */
    public JSONPath prependNothingIndex(SqlWriter writeNull) {
        prependComputedIndex(writeNull);
        nothingSteps.add(writeNull);
        return this;
    }

    /** Adds the steps of {@code other} at the end, keeping which are indexes, computed or read nothing. */
    public JSONPath append(JSONPath other) {
        steps.addAll(other.steps);
        indexes.addAll(other.indexes);
        computed.addAll(other.computed);
        nothingSteps.addAll(other.nothingSteps);
        return this;
    }

    /** Whether a step of this path is a literal list index that reads nothing. */
    public boolean readsNothing() {
        for (SqlWriter c : computed) {
            if (c != null && nothingSteps.contains(c)) {
                return true;
            }
        }
        return false;
    }

    /** The writer of step {@code i} if it is a computed list index, otherwise null. */
    public SqlWriter computedIndex(int i) {
        return computed.get(i);
    }

    /** Whether any step is a computed list index. */
    public boolean hasComputedIndex() {
        for (SqlWriter c : computed) {
            if (c != null) {
                return true;
            }
        }
        return false;
    }

    /**
     * Whether the value at the root of the path is {@code jsonb} rather than {@code json}, where a
     * dialect tells them apart (PostgreSQL). The default is true, as for a JSON variable.
     */
    public boolean isJSONB() {
        return jsonb;
    }

    /** Sets {@link #isJSONB}. */
    public JSONPath withJSONB(boolean isJSONB) {
        this.jsonb = isJSONB;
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
        return new JSONPath(steps, indexes, computed, nothingSteps, jsonb);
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
        return new JSONPath(steps.subList(from, to), indexes.subList(from, to), computed.subList(from, to),
                nothingSteps, jsonb);
    }
}
