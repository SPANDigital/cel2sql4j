package com.spandigital.cel2sql.dialect.opensearch;

import com.spandigital.cel2sql.dialect.RegexResult;
import com.spandigital.cel2sql.dialect.RegexSafety;
import com.spandigital.cel2sql.error.ConversionException;

import java.util.regex.Pattern;
import java.util.regex.PatternSyntaxException;

/**
 * Validates RE2 patterns for OpenSearch SQL's {@code REGEXP} operator.
 *
 * <p>The SQL plugin evaluates {@code REGEXP} with {@code java.util.regex.Pattern}, a superset
 * of the safe RE2 subset cel2sql accepts: {@code \d}, {@code \w}, {@code \s}, {@code \b},
 * {@code (?:...)} and an inline {@code (?i)} all work unchanged, so the pattern passes through
 * as it is. As on Spark, the {@code (?i)} flag stays inline (the Java engine honours it), so
 * {@code caseInsensitive} is always false; the flag is only stripped for validation.</p>
 *
 * <p>Ported from the Go {@code dialect/opensearch/regex.go} implementation.</p>
 */
final class OpenSearchRegex {

    private OpenSearchRegex() {}

    static RegexResult convertRE2ToOpenSearch(String re2Pattern) throws ConversionException {
        String toValidate = re2Pattern.startsWith("(?i)") ? re2Pattern.substring(4) : re2Pattern;

        RegexSafety.checkLength(toValidate);
        // A (?= inside a bracket expression, an escape or \Q...\E is not a lookahead.
        String masked = RegexSafety.maskLiterals(toValidate);
        if (masked.contains("(?=") || masked.contains("(?!")) {
            throw invalid("lookahead assertions (?=...), (?!...) are not supported");
        }
        if (masked.contains("(?<=") || masked.contains("(?<!")) {
            throw invalid("lookbehind assertions (?<=...), (?<!...) are not supported");
        }
        if (masked.contains("(?P<")) {
            throw invalid("named capture groups (?P<name>...) are not supported");
        }
        if (masked.contains("(?m") || masked.contains("(?s") || masked.contains("(?-")) {
            throw invalid("inline flags other than (?i) are not supported");
        }
        RegexSafety.checkReDoS(toValidate, RegexSafety.BraceMode.COUNT_ONLY, RegexSafety.SetMode.NESTED);
        try {
            Pattern.compile(toValidate);
        } catch (PatternSyntaxException e) {
            throw invalid("invalid regex pattern: " + e.getDescription());
        }
        return new RegexResult(re2Pattern, false);
    }

    private static ConversionException invalid(String details) {
        return new ConversionException("Invalid pattern in expression", details);
    }
}
