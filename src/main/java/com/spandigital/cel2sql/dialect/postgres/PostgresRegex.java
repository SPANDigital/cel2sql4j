package com.spandigital.cel2sql.dialect.postgres;

import com.spandigital.cel2sql.dialect.RegexResult;
import com.spandigital.cel2sql.dialect.RegexSafety;
import com.spandigital.cel2sql.error.ConversionException;

/**
 * Converts RE2 regex patterns to POSIX ERE format for PostgreSQL.
 * Performs security validation to prevent ReDoS attacks (CWE-1333).
 *
 * <p>Ported from the Go {@code dialect/postgres/regex.go} implementation.</p>
 */
final class PostgresRegex {

    private PostgresRegex() {
    }

    /**
     * Converts an RE2 regex pattern to POSIX ERE format for PostgreSQL.
     *
     * <p>Security checks performed (in order):
     * <ol>
     *   <li>Pattern length limit</li>
     *   <li>Extract {@code (?i)} flag</li>
     *   <li>Detect unsupported features: lookahead, lookbehind, named groups, inline flags</li>
     *   <li>Detect catastrophic nested quantifiers</li>
     *   <li>Count and limit capture groups</li>
     *   <li>Detect exponential alternation</li>
     *   <li>Check nesting depth</li>
     * </ol>
     *
     * <p>Conversions performed (SPEC.md, "Rewriting regular expressions"): each Perl class
     * escape that is not inside a bracket expression, another escape or quoted text takes its POSIX form,
     * see {@link #rewriteClassEscapes(String)}. The rest of the pattern, {@code (?:} included, is
     * passed as written: PostgreSQL's ARE reads it.</p>
     *
     * @param re2Pattern the RE2 regex pattern
     * @return a {@link RegexResult} with the POSIX pattern and case sensitivity flag
     * @throws ConversionException if the pattern is invalid or contains unsupported features
     */
    static RegexResult convertRE2ToPOSIX(String re2Pattern) throws ConversionException {
        // 1. Check pattern length
        RegexSafety.checkLength(re2Pattern);

        // 2. Extract case-insensitive flag
        boolean caseInsensitive = false;
        String pattern = re2Pattern;
        if (pattern.startsWith("(?i)")) {
            caseInsensitive = true;
            pattern = pattern.substring(4);
        }

        // 3. Detect unsupported features
        // A (?= inside a bracket expression, an escape or \Q...\E is not a lookahead.
        String masked = RegexSafety.maskLiterals(pattern);
        if (masked.contains("(?=") || masked.contains("(?!")) {
            throw new ConversionException(
                    "Invalid pattern in expression",
                    "lookahead assertions (?=...), (?!...) are not supported in PostgreSQL POSIX regex");
        }
        if (masked.contains("(?<=") || masked.contains("(?<!")) {
            throw new ConversionException(
                    "Invalid pattern in expression",
                    "lookbehind assertions (?<=...), (?<!...) are not supported in PostgreSQL POSIX regex");
        }
        if (masked.contains("(?P<")) {
            throw new ConversionException(
                    "Invalid pattern in expression",
                    "named capture groups (?P<name>...) are not supported in PostgreSQL POSIX regex");
        }
        if (masked.contains("(?m") || masked.contains("(?s") || masked.contains("(?-")) {
            throw new ConversionException(
                    "Invalid pattern in expression",
                    "inline flags other than (?i) are not supported in PostgreSQL POSIX regex");
        }

        // 4-7. Shared ReDoS safety checks (nested quantifiers, group count,
        //      quantified alternation, nesting depth)
        RegexSafety.checkReDoS(pattern, RegexSafety.BraceMode.LITERAL_BEFORE_NON_DIGIT, RegexSafety.SetMode.FLAT);

        // 8. Rewrite the class escapes PostgreSQL's ARE reads differently
        String posix = rewriteClassEscapes(pattern);

        return new RegexResult(posix, caseInsensitive);
    }

    /**
     * Rewrites each Perl class escape of an RE2 pattern to its POSIX form: {@code \d}
     * {@code [[:digit:]]}, {@code \D} {@code [^[:digit:]]}, {@code \w} {@code [[:alnum:]_]},
     * {@code \W} {@code [^[:alnum:]_]}, {@code \s} {@code [[:space:]]}, {@code \S}
     * {@code [^[:space:]]}, {@code \b} {@code \y} and {@code \B} {@code \Y}.
     *
     * <p>The pattern is read from left to right, and three things are copied as they stand:
     * any other escape (a backslash and the character after it, so {@code \\d} stays a
     * backslash and then {@code d}); a bracket expression, from {@code [} to the {@code ]} that
     * closes it, where a {@code ]} right after {@code [} or {@code [^} is a member and so is a
     * class such as {@code [:alpha:]} (PostgreSQL reads a class escape inside one, so
     * {@code [\d-]} stays); and quoted text, from {@code \Q} to {@code \E} or the end of the
     * pattern.</p>
     */
    static String rewriteClassEscapes(String pattern) {
        StringBuilder out = new StringBuilder(pattern.length() + 16);
        int n = pattern.length();
        int i = 0;
        while (i < n) {
            char ch = pattern.charAt(i);
            if (ch == '\\' && i + 1 < n) {
                char next = pattern.charAt(i + 1);
                if (next == 'Q') {
                    int end = pattern.indexOf("\\E", i + 2);
                    end = end < 0 ? n : end + 2;
                    out.append(pattern, i, end);
                    i = end;
                    continue;
                }
                String posix = switch (next) {
                    case 'd' -> "[[:digit:]]";
                    case 'D' -> "[^[:digit:]]";
                    case 'w' -> "[[:alnum:]_]";
                    case 'W' -> "[^[:alnum:]_]";
                    case 's' -> "[[:space:]]";
                    case 'S' -> "[^[:space:]]";
                    case 'b' -> "\\y";
                    case 'B' -> "\\Y";
                    default -> null;
                };
                if (posix != null) {
                    out.append(posix);
                } else {
                    out.append(ch).append(next);
                }
                i += 2;
            } else if (ch == '[') {
                int j = i + 1;
                if (j < n && pattern.charAt(j) == '^') {
                    j++;
                }
                if (j < n && pattern.charAt(j) == ']') {
                    j++;
                }
                while (j < n && pattern.charAt(j) != ']') {
                    if (pattern.charAt(j) == '\\') {
                        j++;
                    } else if (pattern.charAt(j) == '[' && j + 1 < n && pattern.charAt(j + 1) == ':') {
                        int k = pattern.indexOf(":]", j + 2);
                        if (k >= 0) {
                            j = k + 1;
                        }
                    }
                    j++;
                }
                int end = Math.min(j + 1, n);
                out.append(pattern, i, end);
                i = end;
            } else {
                out.append(ch);
                i++;
            }
        }
        return out.toString();
    }
}
