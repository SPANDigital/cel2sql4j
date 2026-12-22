package com.spandigital.cel2sql.dialect;

import com.spandigital.cel2sql.error.ConversionException;

import java.util.regex.Pattern;

/**
 * Shared ReDoS-safety validation for the RE2-style regex dialects
 * (PostgreSQL, MySQL, DuckDB, BigQuery, Spark).
 *
 * <p>Every dialect that accepts regular expressions enforces the same structural
 * limits to prevent catastrophic-backtracking attacks (CWE-1333): a maximum
 * pattern length, capture-group count, and nesting depth, plus heuristics that
 * reject nested quantifiers and quantified alternation. Those checks are
 * dialect-agnostic — they operate on the RE2 source pattern before any
 * dialect-specific conversion — so they live here once instead of being copied
 * into each {@code XxxRegex} class.</p>
 *
 * <p>Dialect-specific concerns (unsupported-feature detection, the actual
 * RE2-to-native conversion) remain in the per-dialect classes. They read the
 * pattern through {@link #maskLiterals(String)}, as these checks do, so that a
 * {@code (?=} inside a bracket expression is not taken for a lookahead.</p>
 */
public final class RegexSafety {

    /** Maximum allowed regex pattern length. */
    public static final int MAX_PATTERN_LENGTH = 500;

    /** Maximum allowed capture groups in a pattern. */
    public static final int MAX_GROUPS = 20;

    /** Maximum allowed nesting depth of parenthesized groups. */
    public static final int MAX_NESTING_DEPTH = 10;

    private static final Pattern NESTED_QUANTIFIERS = Pattern.compile("[*+][*+]");

    private RegexSafety() {
    }

    /**
     * Enforces the maximum pattern-length limit.
     *
     * @param pattern the RE2 regex pattern
     * @throws ConversionException if the pattern exceeds {@link #MAX_PATTERN_LENGTH}
     */
    public static void checkLength(String pattern) throws ConversionException {
        if (pattern.length() > MAX_PATTERN_LENGTH) {
            throw new ConversionException(
                    "Invalid pattern in expression",
                    String.format("pattern length %d exceeds limit of %d characters",
                            pattern.length(), MAX_PATTERN_LENGTH));
        }
    }

    /**
     * Runs the shared structural ReDoS checks against a pattern, in order:
     * <ol>
     *   <li>simple back-to-back quantifiers ({@code a*+}, {@code a++})</li>
     *   <li>quantified groups that themselves contain inner quantifiers ({@code (a+)+})</li>
     *   <li>capture-group count limit</li>
     *   <li>quantified alternation ({@code (a|b)+}), also where the alternation is in a nested
     *       group ({@code (a|(?:aa))+}, {@code (x(a|aa))+})</li>
     *   <li>group nesting-depth limit</li>
     * </ol>
     *
     * <p>The checks read the pattern through {@link #maskLiterals(String)}: a {@code (},
     * {@code )}, {@code |} or quantifier inside a bracket expression, an escape or quoted text
     * is not syntax. Read as syntax it could close a group early and hide a nested quantifier:
     * {@code ([)*a]+)+b} is {@code ([...]+)+b}.</p>
     *
     * @param re2Pattern the RE2 regex pattern (after any case-insensitivity flag has been stripped)
     * @throws ConversionException if any limit is exceeded or a catastrophic construct is detected
     */
    public static void checkReDoS(String re2Pattern) throws ConversionException {
        String pattern = maskLiterals(re2Pattern);
        if (NESTED_QUANTIFIERS.matcher(pattern).find()) {
            throw new ConversionException(
                    "Invalid pattern in expression",
                    "regex contains catastrophic nested quantifiers that could cause ReDoS");
        }

        validateNoNestedQuantifiers(pattern);

        int groupCount = countUnescapedParens(pattern);
        if (groupCount > MAX_GROUPS) {
            throw new ConversionException(
                    "Invalid pattern in expression",
                    String.format("regex contains %d capture groups, exceeds limit of %d",
                            groupCount, MAX_GROUPS));
        }

        if (hasQuantifiedAlternation(pattern)) {
            throw new ConversionException(
                    "Invalid pattern in expression",
                    "regex contains quantified alternation that could cause ReDoS");
        }

        int maxDepth = computeMaxNestingDepth(pattern);
        if (maxDepth > MAX_NESTING_DEPTH) {
            throw new ConversionException(
                    "Invalid pattern in expression",
                    String.format("nesting depth %d exceeds limit of %d", maxDepth, MAX_NESTING_DEPTH));
        }
    }

    /**
     * Returns the pattern with each piece that matches one character, and holds no group,
     * alternation or quantifier, replaced by the single character {@code x}: a bracket
     * expression from {@code [} to the {@code ]} that closes it, an escape such as {@code \(}
     * or {@code \d} (with its braces, for {@code \p{Greek}} and {@code \x{41}}), and quoted
     * text from {@code \Q} to {@code \E} or the end. In a bracket expression a {@code ]} right
     * after the {@code [} or after {@code [^} is a member, and so are a class such as
     * {@code [:alpha:]} and an escaped character. The result has the groups, alternations and
     * quantifiers of the pattern and nothing else that the structural checks read as syntax.
     * An unterminated bracket expression is left as it stands, from its {@code [} to the end.
     *
     * @param pattern the regex pattern
     * @return the pattern with its literal pieces masked
     */
    public static String maskLiterals(String pattern) {
        StringBuilder out = new StringBuilder(pattern.length());
        int i = 0;
        while (i < pattern.length()) {
            char ch = pattern.charAt(i);
            if (ch == '\\') {
                if (i + 1 < pattern.length() && pattern.charAt(i + 1) == 'Q') {
                    int end = pattern.indexOf("\\E", i + 2);
                    i = end < 0 ? pattern.length() : end + 2;
                } else {
                    i = skipEscape(pattern, i);
                }
                out.append('x');
            } else if (ch == '[') {
                int end = bracketEnd(pattern, i);
                if (end < 0) {
                    out.append(pattern, i, pattern.length());
                    return out.toString();
                }
                out.append('x');
                i = end + 1;
            } else {
                out.append(ch);
                i++;
            }
        }
        return out.toString();
    }

    /**
     * Returns the offset just past the escape that begins with the backslash at
     * {@code pattern[i]}, including a braced argument: {@code \p{Greek}}, {@code \x{41}}.
     */
    private static int skipEscape(String pattern, int i) {
        if (i + 2 < pattern.length() && pattern.charAt(i + 2) == '{' && "pPx".indexOf(pattern.charAt(i + 1)) >= 0) {
            int end = pattern.indexOf('}', i + 2);
            if (end >= 0) {
                return end + 1;
            }
        }
        return Math.min(i + 2, pattern.length());
    }

    /**
     * Returns the offset of the {@code ]} that closes the bracket expression opening at
     * {@code pattern[start]}, or -1 if none does.
     */
    private static int bracketEnd(String pattern, int start) {
        int i = start + 1;
        if (i < pattern.length() && pattern.charAt(i) == '^') {
            i++;
        }
        if (i < pattern.length() && pattern.charAt(i) == ']') {
            i++; // a ] first in the set is a member
        }
        while (i < pattern.length()) {
            char ch = pattern.charAt(i);
            if (ch == '\\') {
                i = skipEscape(pattern, i);
            } else if (ch == ']') {
                return i;
            } else if (pattern.startsWith("[:", i)) {
                int end = pattern.indexOf(":]", i + 2);
                i = end < 0 ? i + 1 : end + 2;
            } else {
                i++;
            }
        }
        return -1;
    }

    /**
     * Validates that no quantified groups contain inner quantifiers (nested quantifiers).
     * This detects patterns like {@code (a+)+} and {@code (?:a+)+} that can cause catastrophic
     * backtracking. The {@code ?} right after a group's {@code (} is part of the group's opening,
     * not a quantifier, so {@code (?:ab)+} is accepted.
     */
    private static void validateNoNestedQuantifiers(String pattern) throws ConversionException {
        int depth = 0;
        boolean[] groupHasQuantifier = new boolean[pattern.length() + 1]; // oversized but safe
        int stackTop = -1;
        int lastGroupOpen = -2; // the index of the last unescaped '('

        for (int i = 0; i < pattern.length(); i++) {
            char ch = pattern.charAt(i);

            // Skip escaped characters
            if (i > 0 && pattern.charAt(i - 1) == '\\') {
                continue;
            }

            switch (ch) {
                case '(' -> {
                    lastGroupOpen = i;
                    depth++;
                    stackTop++;
                    groupHasQuantifier[stackTop] = false;
                }
                case ')' -> {
                    if (depth > 0) {
                        depth--;
                        if (quantifierAt(pattern, i + 1) && stackTop >= 0 && groupHasQuantifier[stackTop]) {
                            throw new ConversionException(
                                    "Invalid pattern in expression",
                                    "regex contains catastrophic nested quantifiers that could cause ReDoS");
                        }
                        if (stackTop > 0 && groupHasQuantifier[stackTop]) {
                            groupHasQuantifier[stackTop - 1] = true;
                        }
                        if (stackTop >= 0) {
                            stackTop--;
                        }
                    }
                }
                case '*', '+', '?', '{' -> {
                    // The ? of (?:, (?i) and the like opens a group; it is not a quantifier.
                    if (ch == '?' && lastGroupOpen == i - 1) {
                        continue;
                    }
                    if (stackTop >= 0 && quantifierAt(pattern, i)) {
                        groupHasQuantifier[stackTop] = true;
                    }
                }
            }
        }
    }

    /**
     * Reports whether a group that holds an alternation, at its own level or in a group nested
     * in it, repeats without bound: it is followed by {@code *}, {@code +} or a {@code {n,}} or
     * {@code {n,m}} repetition. {@code (a|aa)+b}, {@code (a|(?:aa))+b} and {@code (x(a|aa))+b}
     * each try every way of splitting a run of {@code a} among the alternatives. A {@code |}
     * outside every group, as in {@code a|b+}, and an alternation in a group that is not
     * repeated, {@code (?:a|b)c+}, are not refused; nor are {@code {n}} and {@code ?}, which
     * are bounded, and a brace that opens no counted repetition, {@code (a|b){red,blue}}, which
     * RE2 reads as literal text. The pattern is the one {@link #maskLiterals(String)} returns, so a {@code |}
     * in a bracket expression or after a backslash is no alternation.
     */
    private static boolean hasQuantifiedAlternation(String pattern) {
        boolean[] hasAlt = new boolean[pattern.length() + 1]; // per open group: holds an alternation
        int top = -1;
        for (int i = 0; i < pattern.length(); i++) {
            switch (pattern.charAt(i)) {
                case '\\' -> i++;
                case '(' -> hasAlt[++top] = false;
                case '|' -> {
                    if (top >= 0) {
                        hasAlt[top] = true;
                    }
                }
                case ')' -> {
                    if (top < 0) {
                        continue;
                    }
                    boolean alt = hasAlt[top--];
                    if (!alt) {
                        continue;
                    }
                    if (unboundedRepeatAt(pattern, i + 1)) {
                        return true;
                    }
                    if (top >= 0) {
                        hasAlt[top] = true;
                    }
                }
                default -> {
                }
            }
        }
        return false;
    }

    /**
     * Reports whether {@code pattern[i..]} opens with {@code *}, {@code +} or a counted
     * repetition with a comma, {@code {n,}} or {@code {n,m}}.
     */
    private static boolean unboundedRepeatAt(String pattern, int i) {
        if (i >= pattern.length()) {
            return false;
        }
        char ch = pattern.charAt(i);
        if (ch == '*' || ch == '+') {
            return true;
        }
        int end = countedRepeatEnd(pattern, i);
        return end > 0 && pattern.substring(i, end).indexOf(',') >= 0;
    }

    /**
     * Reports whether {@code pattern[i..]} opens with a quantifier: {@code *}, {@code +},
     * {@code ?} or a counted repetition, {@code {n}}, {@code {n,}} or {@code {n,m}}.
     */
    private static boolean quantifierAt(String pattern, int i) {
        if (i >= pattern.length()) {
            return false;
        }
        char ch = pattern.charAt(i);
        return ch == '*' || ch == '+' || ch == '?' || countedRepeatEnd(pattern, i) > 0;
    }

    /**
     * Returns the offset of the closing brace of the counted repetition, {@code {n}},
     * {@code {n,}} or {@code {n,m}}, opening at {@code pattern[i]}, or -1 if none opens there.
     * RE2 reads any other brace, such as {@code {red,blue}}, {@code {,3}} or {@code {2,x}}, as
     * literal text.
     */
    private static int countedRepeatEnd(String pattern, int i) {
        if (i >= pattern.length() || pattern.charAt(i) != '{') {
            return -1;
        }
        int j = skipDigits(pattern, i + 1);
        if (j == i + 1) {
            return -1;
        }
        if (j < pattern.length() && pattern.charAt(j) == ',') {
            j = skipDigits(pattern, j + 1);
        }
        return j < pattern.length() && pattern.charAt(j) == '}' ? j : -1;
    }

    private static int skipDigits(String pattern, int i) {
        while (i < pattern.length() && pattern.charAt(i) >= '0' && pattern.charAt(i) <= '9') {
            i++;
        }
        return i;
    }

    /**
     * Counts the number of unescaped opening parentheses in the pattern.
     */
    private static int countUnescapedParens(String pattern) {
        int count = 0;
        for (int i = 0; i < pattern.length(); i++) {
            if (pattern.charAt(i) == '(' && (i == 0 || pattern.charAt(i - 1) != '\\')) {
                count++;
            }
        }
        return count;
    }

    /**
     * Computes the maximum nesting depth of parenthesized groups in the pattern.
     */
    private static int computeMaxNestingDepth(String pattern) {
        int maxDepth = 0;
        int currentDepth = 0;
        for (int i = 0; i < pattern.length(); i++) {
            char ch = pattern.charAt(i);
            if (ch == '(' && (i == 0 || pattern.charAt(i - 1) != '\\')) {
                currentDepth++;
                if (currentDepth > maxDepth) {
                    maxDepth = currentDepth;
                }
            } else if (ch == ')' && (i == 0 || pattern.charAt(i - 1) != '\\')) {
                currentDepth--;
            }
        }
        return maxDepth;
    }
}
