package com.spandigital.cel2sql;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import java.math.BigDecimal;
import java.math.MathContext;
import java.math.RoundingMode;
import java.util.SplittableRandom;
import java.util.regex.Pattern;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * The text of a double literal, by the conformance suite's SPEC.md, "Double literals": the
 * shortest digits that read back as the double, positional with a point for zero and for a
 * magnitude of at least 1e-4 and less than 1e15, and otherwise {@code d[.ddd]e[-]X}.
 */
class DoubleLiteralsTest {

    static Stream<Arguments> edges() {
        return Stream.of(
            // Zero, and the sign of negative zero.
            Arguments.of(0.0, "0.0"),
            Arguments.of(-0.0, "-0.0"),
            // Whole numbers end in .0, never a bare integer, up to the 1e15 limit.
            Arguments.of(2.0, "2.0"),
            Arguments.of(-1.0, "-1.0"),
            Arguments.of(100000.0, "100000.0"),
            Arguments.of(1e6, "1000000.0"),
            Arguments.of(1e7, "10000000.0"),
            Arguments.of(123456789.5, "123456789.5"),
            Arguments.of(999999999999999.0, "999999999999999.0"),
            Arguments.of(Math.nextDown(1e15), "999999999999999.9"),
            // From 1e15 up, an exponent.
            Arguments.of(1e15, "1e15"),
            Arguments.of(Math.nextUp(1e15), "1.0000000000000001e15"),
            Arguments.of(1e16, "1e16"),
            Arguments.of(-1.5e16, "-1.5e16"),
            Arguments.of(1e21, "1e21"),
            Arguments.of(1e22, "1e22"),
            Arguments.of(Double.MAX_VALUE, "1.7976931348623157e308"),
            Arguments.of(-Double.MAX_VALUE, "-1.7976931348623157e308"),
            // From 1e-4 up, a point; below it, an exponent.
            Arguments.of(0.001, "0.001"),
            Arguments.of(0.0001, "0.0001"),
            Arguments.of(-0.0001, "-0.0001"),
            Arguments.of(0.00012345, "0.00012345"),
            Arguments.of(Math.nextDown(1e-4), "9.999999999999999e-5"),
            Arguments.of(9.999e-5, "9.999e-5"),
            Arguments.of(1e-5, "1e-5"),
            Arguments.of(1e-10, "1e-10"),
            // The smallest normal and subnormal doubles: one digit, where Double.toString gives 4.9E-324.
            Arguments.of(Double.MIN_NORMAL, "2.2250738585072014e-308"),
            Arguments.of(Double.MIN_VALUE, "5e-324"),
            Arguments.of(-Double.MIN_VALUE, "-5e-324"),
            Arguments.of(2 * Double.MIN_VALUE, "1e-323"),
            // Shortest digits, not the 17 of an exact conversion.
            Arguments.of(0.1, "0.1"),
            Arguments.of(0.1 + 0.2, "0.30000000000000004"),
            Arguments.of(1.0 / 3, "0.3333333333333333"),
            Arguments.of(2.0 / 3, "0.6666666666666666"),
            Arguments.of(5e-324 * 3, "1.5e-323"),
            // Doubles for which Double.toString on JDK 17 does not give the shortest digits:
            // 1.9999999999999998E23, 9.999999999999999E22, 8.409999999999999E21,
            // 2.82879384806159008E17, 1.38736413503775411E18, 1.45800632428664992E17.
            Arguments.of(2e23, "2e23"),
            Arguments.of(1e23, "1e23"),
            Arguments.of(8.41e21, "8.41e21"),
            Arguments.of(2.82879384806159e17, "2.82879384806159e17"),
            Arguments.of(1.387364135037754e18, "1.387364135037754e18"),
            Arguments.of(1.45800632428665e17, "1.45800632428665e17"),
            Arguments.of(0.002, "0.002"),
            Arguments.of(5.0E-324 * 1000, "4.94e-321"));
    }

    @ParameterizedTest(name = "{0} -> {1}")
    @MethodSource("edges")
    void edges(double x, String expected) {
        assertThat(DoubleLiterals.format(x)).isEqualTo(expected);
        assertThat(Double.parseDouble(expected)).isEqualTo(x);
    }

    @Test
    void nonFiniteKeepsDoubleToString() {
        assertThat(DoubleLiterals.format(Double.NaN)).isEqualTo("NaN");
        assertThat(DoubleLiterals.format(Double.POSITIVE_INFINITY)).isEqualTo("Infinity");
        assertThat(DoubleLiterals.format(Double.NEGATIVE_INFINITY)).isEqualTo("-Infinity");
    }

    private static final Pattern POSITIONAL = Pattern.compile("-?(0|[1-9][0-9]*)\\.[0-9]+");
    private static final Pattern EXPONENT = Pattern.compile("-?[1-9](\\.[0-9]*[1-9])?e(-?[1-9][0-9]*)");

    /**
     * Random doubles of every magnitude, as bit patterns, and random decimals of few digits: each
     * reads back as the same double, has the form its magnitude asks for, and has the fewest
     * digits. On JDK 19 and later, whose Double.toString gives the shortest digits (but at least
     * two), the digits are also compared with it.
     */
    @Test
    void randomRoundTrip() {
        SplittableRandom random = new SplittableRandom(20261218L);
        boolean shortestToString = Runtime.version().feature() >= 19;
        for (int i = 0; i < 200_000; i++) {
            double x;
            if (i % 2 == 0) {
                x = Double.longBitsToDouble(random.nextLong());
            } else {
                // A decimal of 1 to 17 digits at a random power of ten.
                int digits = 1 + random.nextInt(17);
                long mantissa = random.nextLong((long) Math.pow(10, Math.min(digits, 18)));
                x = new BigDecimal(mantissa).scaleByPowerOfTen(random.nextInt(-330, 310)).doubleValue();
                if (random.nextBoolean()) x = -x;
            }
            if (Double.isNaN(x) || Double.isInfinite(x)) continue;
            String s = DoubleLiterals.format(x);
            assertThat(Double.parseDouble(s)).as("round trip of %s", s).isEqualTo(x);
            double abs = Math.abs(x);
            if (abs == 0 || (abs >= 1e-4 && abs < 1e15)) {
                assertThat(s).as("%s", x).matches(POSITIONAL);
            } else {
                assertThat(s).as("%s", x).matches(EXPONENT);
            }
            BigDecimal value = new BigDecimal(s.replace("e", "E")).abs();
            int n = value.stripTrailingZeros().precision();
            if (n > 1) {
                // No decimal of one digit fewer reads back.
                BigDecimal exact = new BigDecimal(abs);
                for (RoundingMode mode : new RoundingMode[] {RoundingMode.FLOOR, RoundingMode.CEILING}) {
                    BigDecimal shorter = exact.round(new MathContext(n - 1, mode));
                    assertThat(Double.parseDouble(shorter.toString())).as("%s has a shorter form %s", s, shorter)
                        .isNotEqualTo(abs);
                }
            }
            if (shortestToString) {
                BigDecimal jdk = new BigDecimal(Double.toString(abs)).stripTrailingZeros();
                if (n > 1) {
                    assertThat(value.stripTrailingZeros()).as("%s vs Double.toString %s", s, jdk)
                        .isEqualByComparingTo(jdk);
                    assertThat(value.stripTrailingZeros().precision()).isEqualTo(jdk.precision());
                } else {
                    assertThat(jdk.precision()).as("%s vs Double.toString %s", s, jdk).isLessThanOrEqualTo(2);
                }
            }
        }
    }
}
