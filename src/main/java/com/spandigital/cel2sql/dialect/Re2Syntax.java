package com.spandigital.cel2sql.dialect;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

/**
 * Whether a pattern compiles as RE2.
 *
 * <p>A CEL pattern is RE2, and the conformance suite asks that a pattern that does not compile as
 * RE2 be refused on every dialect, whatever its engine (SPEC.md, "Regular expression safety",
 * rule 9): Go's {@code regexp/syntax}, which parses with the {@code syntax.Perl} flags. Java has
 * no RE2, and {@code java.util.regex} reads many patterns RE2 rejects, so {@link #error(String)}
 * is a port of that parser's checks (by way of the Python library's {@code pycel2sql._re2}): it
 * reads the pattern as {@code regexp/syntax.Parse} does and reports the first error it would
 * report, without building the program. So a backreference ({@code \1}: a single digit after a
 * backslash is no octal escape), lookaround and atomic groups ({@code (?=}, {@code (?<=},
 * {@code (?>}, ...), conditionals and comments ({@code (?(}, {@code (?#}), a possessive or
 * doubled quantifier ({@code a++}, {@code a**}), an escape RE2 does not know ({@code \Z},
 * {@code \G}, {@code \k<n>}, {@code \C}), an unknown Unicode class or POSIX class name, a count
 * above 1000, and unbalanced parentheses or brackets are errors. A {@code [} in a bracket
 * expression is a member, as in RE2: {@code ([a[b]c)]+)+b} ends its set at the first {@code ]}
 * and has an unbalanced {@code )}.</p>
 *
 * <p>The size and nesting limits of the compiled program are not checked: the pattern limits of
 * {@link RegexSafety} (500 characters, nesting depth 10) and its nested-quantifier refusal keep a
 * pattern far below them. The Unicode class names are those of Go 1.27's {@code unicode} package
 * (categories, scripts and category aliases), matched as {@code regexp/syntax} matches them,
 * ignoring case, {@code _}, {@code -} and spaces.</p>
 */
final class Re2Syntax {

    /** The canonical names ({@code regexp/syntax} canonicalName) that {@code \p{...}} accepts. */
    private static final Set<String> UNICODE_CLASS_NAMES = new HashSet<>(Arrays.asList((""
            + "Adlam Ahom Anatolianhieroglyphs Any Arabic Armenian Ascii Assigned Avestan Balinese Bamum "
            + "Bassavah Batak Bengali Beriaerfe Bhaiksuki Bopomofo Brahmi Braille Buginese Buhid C "
            + "Canadianaboriginal Carian Casedletter Caucasianalbanian Cc Cf Chakma Cham Cherokee "
            + "Chorasmian Closepunctuation Cn Cntrl Co Combiningmark Common Connectorpunctuation Control "
            + "Coptic Cs Cuneiform Currencysymbol Cypriot Cyprominoan Cyrillic Dashpunctuation "
            + "Decimalnumber Deseret Devanagari Digit Divesakuru Dogra Duployan Egyptianhieroglyphs Elbasan "
            + "Elymaic Enclosingmark Ethiopic Finalpunctuation Format Garay Georgian Glagolitic Gothic "
            + "Grantha Greek Gujarati Gunjalagondi Gurmukhi Gurungkhema Han Hangul Hanifirohingya Hanunoo "
            + "Hatran Hebrew Hiragana Imperialaramaic Inherited Initialpunctuation Inscriptionalpahlavi "
            + "Inscriptionalparthian Javanese Kaithi Kannada Katakana Kawi Kayahli Kharoshthi "
            + "Khitansmallscript Khmer Khojki Khudawadi Kiratrai L Lao Latin Lc Lepcha Letter Letternumber "
            + "Limbu Lineara Linearb Lineseparator Lisu Ll Lm Lo Lowercaseletter Lt Lu Lycian Lydian M "
            + "Mahajani Makasar Malayalam Mandaic Manichaean Marchen Mark Masaramgondi Mathsymbol Mc Me "
            + "Medefaidrin Meeteimayek Mendekikakui Meroiticcursive Meroitichieroglyphs Miao Mn Modi "
            + "Modifierletter Modifiersymbol Mongolian Mro Multani Myanmar N Nabataean Nagmundari "
            + "Nandinagari Nd Newa Newtailue Nko Nl No Nonspacingmark Number Nushu Nyiakengpuachuehmong "
            + "Ogham Olchiki Oldhungarian Olditalic Oldnortharabian Oldpermic Oldpersian Oldsogdian "
            + "Oldsoutharabian Oldturkic Olduyghur Olonal Openpunctuation Oriya Osage Osmanya Other "
            + "Otherletter Othernumber Otherpunctuation Othersymbol P Pahawhhmong Palmyrene "
            + "Paragraphseparator Paucinhau Pc Pd Pe Pf Phagspa Phoenician Pi Po Privateuse Ps "
            + "Psalterpahlavi Punct Punctuation Rejang Runic S Samaritan Saurashtra Sc Separator Sharada "
            + "Shavian Siddham Sidetic Signwriting Sinhala Sk Sm So Sogdian Sorasompeng Soyombo "
            + "Spaceseparator Spacingmark Sundanese Sunuwar Surrogate Sylotinagri Symbol Syriac Tagalog "
            + "Tagbanwa Taile Taitham Taiviet Taiyo Takri Tamil Tangsa Tangut Telugu Thaana Thai Tibetan "
            + "Tifinagh Tirhuta Titlecaseletter Todhri Tolongsiki Toto Tulutigalari Ugaritic Unassigned "
            + "Uppercaseletter Vai Vithkuqi Wancho Warangciti Yezidi Yi Z Zanabazarsquare Zl Zp Zs")
            .split(" ")));

    /** The POSIX classes RE2 reads in a bracket expression, negated or not. */
    private static final Set<String> POSIX_CLASSES = new HashSet<>();

    static {
        for (String name : List.of("alnum", "alpha", "ascii", "blank", "cntrl", "digit", "graph",
                "lower", "print", "punct", "space", "upper", "word", "xdigit")) {
            POSIX_CLASSES.add("[:" + name + ":]");
            POSIX_CLASSES.add("[:^" + name + ":]");
        }
    }

    private static final Set<String> PERL_CLASSES = Set.of("\\d", "\\D", "\\s", "\\S", "\\w", "\\W");

    private static final int MAX_RUNE = 0x10FFFF;
    private static final int MAX_REPEAT = 1000;

    private Re2Syntax() {
    }

    /**
     * The error Go's {@code regexp/syntax} reports for {@code pattern} parsed with the Perl flags
     * (RE2's syntax), or null if it compiles.
     */
    static String error(String pattern) {
        try {
            new Parser(pattern).parse();
            return null;
        } catch (SyntaxError e) {
            return e.getMessage();
        }
    }

    /** A pattern that {@code regexp/syntax} rejects; the message is its error. */
    private static final class SyntaxError extends Exception {
        private static final long serialVersionUID = 1L;

        SyntaxError(String message) {
            super(message, null, false, false);
        }
    }

    /** The kinds of item on the parse stack. */
    private enum Op { LPAREN, VBAR, ATOM, GROUP, STAR, PLUS, QUEST, REPEAT }

    /**
     * An item of the parse stack: an expression, or the pseudo-operator {@code (} or {@code |}.
     * Only what the checks read is kept: a counted repetition's bounds and the expressions under
     * a node.
     */
    private record Node(Op op, int min, int max, List<Node> subs) {
        Node(Op op) {
            this(op, 0, 0, List.of());
        }

        boolean pseudo() {
            return op == Op.LPAREN || op == Op.VBAR;
        }
    }

    /** {@code regexp/syntax} repeatIsValid: nested counted repetitions multiply to no more than 1000. */
    private static boolean repeatIsValid(Node node, int n) {
        if (node.op() == Op.REPEAT) {
            int m = node.max();
            if (m == 0) {
                return true;
            }
            if (m < 0) {
                m = node.min();
            }
            if (m > n) {
                return false;
            }
            if (m > 0) {
                n /= m;
            }
        }
        for (Node sub : node.subs()) {
            if (!repeatIsValid(sub, n)) {
                return false;
            }
        }
        return true;
    }

    /**
     * {@code regexp/syntax} canonicalName: the first letter upper case, the rest lower case,
     * without {@code _}, {@code -} and spaces (ASCII letters only).
     */
    private static String canonicalName(String name) {
        StringBuilder out = new StringBuilder(name.length());
        boolean first = true;
        for (int k = 0; k < name.length(); k++) {
            char c = name.charAt(k);
            if (c == '_' || c == '-' || c == ' ') {
                continue;
            }
            if (first) {
                first = false;
                if (c >= 'a' && c <= 'z') {
                    c = (char) (c - 'a' + 'A');
                }
            } else if (c >= 'A' && c <= 'Z') {
                c = (char) (c - 'A' + 'a');
            }
            out.append(c);
        }
        return out.toString();
    }

    private static int unhex(char c) {
        if (c >= '0' && c <= '9') {
            return c - '0';
        }
        if (c >= 'a' && c <= 'f') {
            return c - 'a' + 10;
        }
        if (c >= 'A' && c <= 'F') {
            return c - 'A' + 10;
        }
        return -1;
    }

    private static boolean isAsciiAlnum(char c) {
        return (c >= '0' && c <= '9') || (c >= 'A' && c <= 'Z') || (c >= 'a' && c <= 'z');
    }

    private static boolean isOctal(char c) {
        return c >= '0' && c <= '7';
    }

    private static boolean isDigit(char c) {
        return c >= '0' && c <= '9';
    }

    private static final class Parser {
        private final String s;
        private final int n;
        private final List<Node> stack = new ArrayList<>();
        /** The code point and the offset after it, set by the methods that read one. */
        private int rune;

        Parser(String pattern) {
            this.s = pattern;
            this.n = pattern.length();
        }

        private Node top() {
            return stack.get(stack.size() - 1);
        }

        // --- escapes and classes ---

        /**
         * Reads the escape at {@code s[i]} (a backslash) into {@link #rune} and returns the offset
         * after it ({@code regexp/syntax} parseEscape).
         */
        private int parseEscape(int i) throws SyntaxError {
            int t = i + 1;
            if (t >= n) {
                throw new SyntaxError("trailing backslash at end of expression");
            }
            char c = s.charAt(t);
            t++;
            if (c >= '1' && c <= '7') {
                // A single non-zero digit is a backreference, not supported.
                if (t >= n || !isOctal(s.charAt(t))) {
                    throw invalidEscape(i, t);
                }
            }
            if (isOctal(c)) {
                int r = c - '0';
                for (int k = 0; k < 2; k++) {
                    if (t >= n || !isOctal(s.charAt(t))) {
                        break;
                    }
                    r = r * 8 + s.charAt(t) - '0';
                    t++;
                }
                rune = r;
                return t;
            }
            if (c == 'x') {
                if (t < n) {
                    c = s.charAt(t);
                    t++;
                    if (c == '{') {
                        int nhex = 0;
                        int r = 0;
                        while (true) {
                            if (t >= n) {
                                throw invalidEscape(i, t);
                            }
                            c = s.charAt(t);
                            t++;
                            if (c == '}') {
                                break;
                            }
                            int v = unhex(c);
                            if (v < 0) {
                                throw invalidEscape(i, t);
                            }
                            r = r * 16 + v;
                            if (r > MAX_RUNE) {
                                throw invalidEscape(i, t);
                            }
                            nhex++;
                        }
                        if (nhex == 0) {
                            throw invalidEscape(i, t);
                        }
                        rune = r;
                        return t;
                    }
                    int x = unhex(c);
                    int y = -1;
                    if (t < n) {
                        y = unhex(s.charAt(t));
                        t++;
                    }
                    if (x >= 0 && y >= 0) {
                        rune = x * 16 + y;
                        return t;
                    }
                }
                throw invalidEscape(i, Math.min(t, n));
            }
            switch (c) {
                case 'a' -> rune = 7;
                case 'f' -> rune = '\f';
                case 'n' -> rune = '\n';
                case 'r' -> rune = '\r';
                case 't' -> rune = '\t';
                case 'v' -> rune = 0x0B;
                default -> {
                    if (c < 0x80 && !isAsciiAlnum(c)) {
                        rune = c; // an escaped punctuation character is itself
                    } else {
                        throw invalidEscape(i, t);
                    }
                }
            }
            return t;
        }

        private SyntaxError invalidEscape(int i, int t) {
            return new SyntaxError("invalid escape sequence: " + s.substring(i, Math.min(t, n)));
        }

        /**
         * The offset after the {@code \p} or {@code \P} class at {@code s[i]}, or -1 if there is
         * none there ({@code regexp/syntax} parseUnicodeClass).
         */
        private int parseUnicodeClass(int i) throws SyntaxError {
            if (n - i < 2 || s.charAt(i) != '\\' || (s.charAt(i + 1) != 'p' && s.charAt(i + 1) != 'P')) {
                return -1;
            }
            int t = i + 2;
            String name;
            int rest;
            if (t < n && s.charAt(t) == '{') {
                int end = s.indexOf('}', i);
                if (end < 0) {
                    throw new SyntaxError("invalid character class range: " + s.substring(i));
                }
                name = s.substring(i + 3, end);
                rest = end + 1;
            } else {
                rest = Math.min(t + 1, n);
                name = s.substring(Math.min(t, n), rest);
            }
            String seq = s.substring(i, rest);
            if (name.startsWith("^")) {
                name = name.substring(1);
            }
            if (!UNICODE_CLASS_NAMES.contains(canonicalName(name))) {
                throw new SyntaxError("invalid character class range: " + seq);
            }
            return rest;
        }

        /** Reads a character of a class into {@link #rune}; returns the offset after it. */
        private int parseClassChar(int i, int start) throws SyntaxError {
            if (i >= n) {
                throw new SyntaxError("missing closing ]: " + s.substring(start));
            }
            if (s.charAt(i) == '\\') {
                return parseEscape(i);
            }
            rune = s.codePointAt(i);
            return i + Character.charCount(rune);
        }

        /**
         * The offset after the bracket expression at {@code s[start]} ({@code regexp/syntax}
         * parseClass, Perl mode: {@code -} is a member anywhere).
         */
        private int parseClass(int start) throws SyntaxError {
            int i = start + 1;
            if (i < n && s.charAt(i) == '^') {
                i++;
            }
            boolean first = true;
            while (i >= n || s.charAt(i) != ']' || first) {
                first = false;
                if (n - i > 2 && s.charAt(i) == '[' && s.charAt(i + 1) == ':') {
                    int end = s.indexOf(":]", i + 2);
                    if (end >= 0) {
                        String name = s.substring(i, end + 2);
                        if (!POSIX_CLASSES.contains(name)) {
                            throw new SyntaxError("invalid character class range: " + name);
                        }
                        i = end + 2;
                        continue;
                    }
                }
                int rest = parseUnicodeClass(i);
                if (rest >= 0) {
                    i = rest;
                    continue;
                }
                if (i + 2 <= n && PERL_CLASSES.contains(s.substring(i, i + 2))) {
                    i += 2;
                    continue;
                }
                int rangeStart = i;
                i = parseClassChar(i, start);
                int lo = rune;
                if (n - i >= 2 && s.charAt(i) == '-' && s.charAt(i + 1) != ']') {
                    i = parseClassChar(i + 1, start);
                    if (rune < lo) {
                        throw new SyntaxError("invalid character class range: " + s.substring(rangeStart, i));
                    }
                }
            }
            return i + 1;
        }

        // --- groups and repetition ---

        /**
         * A group that opens with {@code (?} ({@code regexp/syntax} parsePerlFlags): a named
         * group, or flags and then {@code )} or {@code :}.
         */
        private int parsePerlFlags(int i) throws SyntaxError {
            String t = s.substring(i);
            boolean startsWithP = t.length() > 4 && t.charAt(2) == 'P' && t.charAt(3) == '<';
            boolean startsWithName = t.length() > 3 && t.charAt(2) == '<';
            if (startsWithP || startsWithName) {
                int nameStart = startsWithP ? 4 : 3;
                int end = t.indexOf('>');
                if (end < 0) {
                    throw new SyntaxError("invalid named capture: " + t);
                }
                String name = end >= nameStart ? t.substring(nameStart, end) : "";
                if (name.isEmpty() || !name.chars().allMatch(c -> c == '_' || isAsciiAlnum((char) c))) {
                    throw new SyntaxError("invalid named capture: " + t.substring(0, end + 1));
                }
                stack.add(new Node(Op.LPAREN));
                return i + end + 1;
            }
            int j = i + 2;
            boolean negated = false;
            boolean sawFlag = false;
            while (j < n) {
                char c = s.charAt(j);
                j++;
                if (c == 'i' || c == 'm' || c == 's' || c == 'U') {
                    sawFlag = true;
                } else if (c == '-') {
                    if (negated) {
                        break;
                    }
                    negated = true;
                    sawFlag = false;
                } else if (c == ':' || c == ')') {
                    if (negated && !sawFlag) {
                        break;
                    }
                    if (c == ':') {
                        stack.add(new Node(Op.LPAREN));
                    }
                    return j;
                } else {
                    break;
                }
            }
            throw new SyntaxError("invalid or unsupported Perl syntax: " + s.substring(i, j));
        }

        /**
         * Applies a repetition to the expression on top of the stack ({@code regexp/syntax}
         * repeat); returns the offset after it, a non-greedy {@code ?} included.
         */
        private int repeat(Op op, int lo, int hi, int before, int after, boolean lastRepeat) throws SyntaxError {
            if (after < n && s.charAt(after) == '?') {
                after++;
            }
            if (lastRepeat) {
                // Perl does not stack repetitions: a** is an error, and a++ is possessive,
                // which RE2 does not have.
                throw new SyntaxError("invalid nested repetition operator: " + s.substring(before, after));
            }
            if (stack.isEmpty() || top().pseudo()) {
                throw new SyntaxError("missing argument to repetition operator: " + s.substring(before, after));
            }
            Node node = new Node(op, lo, hi, List.of(top()));
            stack.set(stack.size() - 1, node);
            if (op == Op.REPEAT && (lo >= 2 || hi >= 2) && !repeatIsValid(node, MAX_REPEAT)) {
                throw new SyntaxError("invalid repeat count: " + s.substring(before, after));
            }
            return after;
        }

        /** The value of the count number at {@code s[i]} and the offset after it, or null. */
        private int[] parseInt(int i) {
            if (i >= n || !isDigit(s.charAt(i))) {
                return null;
            }
            if (n - i >= 2 && s.charAt(i) == '0' && isDigit(s.charAt(i + 1))) {
                return null; // a leading zero
            }
            int j = i;
            while (j < n && isDigit(s.charAt(j))) {
                j++;
            }
            int value = 0;
            for (int k = i; k < j; k++) {
                if (value >= 100_000_000) {
                    value = -1;
                    break;
                }
                value = value * 10 + s.charAt(k) - '0';
            }
            return new int[] {value, j};
        }

        /**
         * {@code {n}}, {@code {n,}} or {@code {n,m}} at {@code s[i]}: min, max (-1 for no
         * maximum) and the offset after it; null if it is no count, and so a literal {@code {}.
         */
        private int[] parseRepeat(int i) {
            int[] parsed = parseInt(i + 1);
            if (parsed == null) {
                return null;
            }
            int lo = parsed[0];
            int j = parsed[1];
            int hi;
            if (j >= n) {
                return null;
            }
            if (s.charAt(j) != ',') {
                hi = lo;
            } else {
                j++;
                if (j >= n) {
                    return null;
                }
                if (s.charAt(j) == '}') {
                    hi = -1;
                } else {
                    parsed = parseInt(j);
                    if (parsed == null) {
                        return null;
                    }
                    hi = parsed[0];
                    j = parsed[1];
                    if (hi < 0) {
                        lo = -1;
                    }
                }
            }
            if (j >= n || s.charAt(j) != '}') {
                return null;
            }
            return new int[] {lo, hi, j + 1};
        }

        private void closeGroup() throws SyntaxError {
            List<Node> items = new ArrayList<>();
            while (!stack.isEmpty() && top().op() != Op.LPAREN) {
                Node item = stack.remove(stack.size() - 1);
                if (!item.pseudo()) {
                    items.add(item);
                }
            }
            if (stack.isEmpty()) {
                throw new SyntaxError("unexpected ): " + s);
            }
            stack.remove(stack.size() - 1);
            stack.add(new Node(Op.GROUP, 0, 0, items));
        }

        void parse() throws SyntaxError {
            int i = 0;
            boolean lastRepeat = false;
            while (i < n) {
                boolean repeated = false;
                char c = s.charAt(i);
                switch (c) {
                    case '(' -> {
                        if (i + 1 < n && s.charAt(i + 1) == '?') {
                            i = parsePerlFlags(i);
                        } else {
                            stack.add(new Node(Op.LPAREN));
                            i++;
                        }
                    }
                    case '|' -> {
                        stack.add(new Node(Op.VBAR));
                        i++;
                    }
                    case ')' -> {
                        closeGroup();
                        i++;
                    }
                    case '[' -> {
                        i = parseClass(i);
                        stack.add(new Node(Op.ATOM));
                    }
                    case '*', '+', '?' -> {
                        Op op = c == '*' ? Op.STAR : c == '+' ? Op.PLUS : Op.QUEST;
                        i = repeat(op, 0, 0, i, i + 1, lastRepeat);
                        repeated = true;
                    }
                    case '{' -> {
                        int[] counted = parseRepeat(i);
                        if (counted == null) {
                            stack.add(new Node(Op.ATOM));
                            i++;
                        } else {
                            int lo = counted[0];
                            int hi = counted[1];
                            int after = counted[2];
                            if (lo < 0 || lo > MAX_REPEAT || hi > MAX_REPEAT || (hi >= 0 && lo > hi)) {
                                throw new SyntaxError("invalid repeat count: " + s.substring(i, after));
                            }
                            i = repeat(Op.REPEAT, lo, hi, i, after, lastRepeat);
                            repeated = true;
                        }
                    }
                    case '\\' -> i = parseBackslash(i);
                    default -> {
                        stack.add(new Node(Op.ATOM));
                        i += Character.charCount(s.codePointAt(i));
                    }
                }
                lastRepeat = repeated;
            }
            for (Node node : stack) {
                if (node.op() == Op.LPAREN) {
                    throw new SyntaxError("missing closing ): " + s);
                }
            }
        }

        private int parseBackslash(int i) throws SyntaxError {
            if (i + 1 < n) {
                char next = s.charAt(i + 1);
                if (next == 'A' || next == 'b' || next == 'B' || next == 'z') {
                    stack.add(new Node(Op.ATOM));
                    return i + 2;
                }
                if (next == 'C') {
                    throw new SyntaxError("invalid escape sequence: \\C");
                }
                if (next == 'Q') {
                    int end = s.indexOf("\\E", i + 2);
                    int stop = end < 0 ? n : end;
                    for (int k = i + 2; k < stop; k++) {
                        stack.add(new Node(Op.ATOM));
                    }
                    return end < 0 ? n : end + 2;
                }
            }
            int rest = parseUnicodeClass(i);
            if (rest >= 0) {
                stack.add(new Node(Op.ATOM));
                return rest;
            }
            if (i + 2 <= n && PERL_CLASSES.contains(s.substring(i, i + 2))) {
                stack.add(new Node(Op.ATOM));
                return i + 2;
            }
            rest = parseEscape(i);
            stack.add(new Node(Op.ATOM));
            return rest;
        }
    }
}
