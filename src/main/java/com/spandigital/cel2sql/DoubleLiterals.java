package com.spandigital.cel2sql;

import java.math.BigDecimal;
import java.math.MathContext;
import java.math.RoundingMode;

/**
 * Writes a CEL double as SQL text, by the rule of the conformance suite's SPEC.md, "Double
 * literals":
 * <ol>
 *   <li>The digits are the shortest that read back as the same double, and of those the closest
 *       to it: the digits of Go's {@code strconv.FormatFloat(x, 'e', -1, 64)} and Python's
 *       {@code repr}. {@link Double#toString} is not used: it never gives a single digit
 *       ({@code Double.MIN_VALUE} is {@code 4.9E-324}, the rule's {@code 5e-324}), and before
 *       JDK 19 it does not always give the shortest digits.</li>
 *   <li>Zero, and a magnitude of at least 1e-4 and less than 1e15, is positional, with a point
 *       and at least one digit after it: {@code 2.0}, {@code 0.0001}, {@code 999999999999999.0}.</li>
 *   <li>Any other value has an exponent: the first digit, then a point and the rest if there are
 *       more, then {@code e} and the exponent with no plus sign or leading zeros:
 *       {@code 1e15}, {@code -1.5e16}, {@code 9.999e-5}, {@code 5e-324}.</li>
 *   <li>A negative value, {@code -0.0} included, begins with a minus sign.</li>
 * </ol>
 * NaN and the infinities, which a CEL literal cannot spell, keep {@link Double#toString}'s
 * {@code NaN}, {@code Infinity} and {@code -Infinity}.
 */
final class DoubleLiterals {

    private DoubleLiterals() {
    }

    /** Returns the SQL text of {@code x}. */
    static String format(double x) {
        if (Double.isNaN(x) || Double.isInfinite(x)) {
            return Double.toString(x);
        }
        boolean negative = Double.doubleToRawLongBits(x) < 0;
        double abs = Math.abs(x);
        StringBuilder sb = new StringBuilder(24);
        if (negative) {
            sb.append('-');
        }
        if (abs == 0) {
            return sb.append("0.0").toString();
        }
        BigDecimal shortest = shortest(abs);
        String digits = shortest.unscaledValue().toString();
        // shortest = digits * 10^-scale, so the value is d.ddd * 10^exponent.
        int exponent = digits.length() - 1 - shortest.scale();
        if (abs >= 1e-4 && abs < 1e15) {
            if (exponent < 0) {
                sb.append("0.");
                sb.append("0".repeat(-exponent - 1));
                sb.append(digits);
            } else if (digits.length() > exponent + 1) {
                sb.append(digits, 0, exponent + 1).append('.').append(digits, exponent + 1, digits.length());
            } else {
                sb.append(digits).append("0".repeat(exponent + 1 - digits.length())).append(".0");
            }
        } else {
            sb.append(digits.charAt(0));
            if (digits.length() > 1) {
                sb.append('.').append(digits, 1, digits.length());
            }
            sb.append('e').append(exponent);
        }
        return sb.toString();
    }

    /**
     * Returns the decimal with the fewest significant digits that reads back as {@code x}
     * (positive and finite), and of those the closest to it, without trailing zeros. For each
     * count of digits the candidates are {@code x} rounded down and rounded up to that many: the
     * doubles that read back as {@code x} form an interval around it, so if any decimal of that
     * many digits is in it, one of those two is. {@link Double#parseDouble} rounds correctly.
     */
    private static BigDecimal shortest(double x) {
        BigDecimal exact = new BigDecimal(x);
        for (int precision = 1; precision <= 17; precision++) {
            BigDecimal down = exact.round(new MathContext(precision, RoundingMode.FLOOR));
            BigDecimal up = exact.round(new MathContext(precision, RoundingMode.CEILING));
            boolean downOk = Double.parseDouble(down.toString()) == x;
            boolean upOk = Double.parseDouble(up.toString()) == x;
            if (downOk && upOk) {
                int cmp = exact.subtract(down).compareTo(up.subtract(exact));
                if (cmp < 0) {
                    return down.stripTrailingZeros();
                }
                if (cmp > 0) {
                    return up.stripTrailingZeros();
                }
                // Equally close: the one whose last digit is even.
                return (down.unscaledValue().testBit(0) ? up : down).stripTrailingZeros();
            }
            if (downOk) {
                return down.stripTrailingZeros();
            }
            if (upOk) {
                return up.stripTrailingZeros();
            }
        }
        // 17 significant digits always read back, so the loop has returned.
        throw new AssertionError("no decimal of 17 digits reads back as " + x);
    }
}
