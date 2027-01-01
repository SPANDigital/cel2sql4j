package com.spandigital.cel2sql;

import com.google.common.collect.ImmutableList;
import com.spandigital.cel2sql.dialect.Dialect;
import com.spandigital.cel2sql.dialect.JSONPath;
import com.spandigital.cel2sql.dialect.IndexAdvisor;
import com.spandigital.cel2sql.dialect.IndexPattern;
import com.spandigital.cel2sql.dialect.IndexRecommendation;
import com.spandigital.cel2sql.dialect.PatternType;
import com.spandigital.cel2sql.dialect.RegexResult;
import com.spandigital.cel2sql.dialect.SqlWriter;
import com.spandigital.cel2sql.error.ConversionException;
import com.spandigital.cel2sql.error.ErrorMessages;
import com.spandigital.cel2sql.schema.FieldSchema;
import com.spandigital.cel2sql.schema.Schema;
import com.spandigital.cel2sql.sqltypes.SqlTypes;
import dev.cel.common.CelAbstractSyntaxTree;
import dev.cel.common.ast.CelConstant;
import dev.cel.common.ast.CelExpr;
import dev.cel.common.ast.CelExpr.CelCall;
import dev.cel.common.ast.CelExpr.CelComprehension;
import dev.cel.common.ast.CelExpr.CelList;
import dev.cel.common.ast.CelExpr.CelMap;
import dev.cel.common.ast.CelExpr.CelSelect;
import dev.cel.common.ast.CelExpr.CelStruct;
import dev.cel.common.ast.CelExpr.ExprKind.Kind;
import dev.cel.common.types.CelKind;
import dev.cel.common.types.CelType;
import dev.cel.common.types.ListType;
import dev.cel.common.types.MapType;
import dev.cel.common.types.SimpleType;
import org.slf4j.Logger;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Deque;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * Core AST visitor that converts a checked CEL expression into a SQL WHERE clause.
 * This is the main workhorse of the cel2sql conversion process.
 *
 * <p>Ported from Go's {@code cel2sql.converter} struct in {@code cel2sql.go}.</p>
 *
 * <p>This class handles:
 * <ul>
 *   <li>All CEL expression kinds: calls, constants, identifiers, lists, selects, structs, maps, comprehensions</li>
 *   <li>Binary and unary operators with correct precedence and parenthesization</li>
 *   <li>String functions: contains, startsWith, endsWith, matches, size, charAt, indexOf, etc.</li>
 *   <li>Type casting: int(), string(), double(), bool(), etc.</li>
 *   <li>Timestamp/duration operations: getFullYear(), getMonth(), duration(), timestamp()</li>
 *   <li>JSON/JSONB field access and path building</li>
 *   <li>Array operations: indexing, size, in-operator</li>
 *   <li>Comprehensions: all, exists, exists_one, map, filter</li>
 *   <li>Parameterized query generation</li>
 * </ul>
 */
class Converter {

    // ========================================================================
    // CEL Operator Constants (from Go's cel-go operators package)
    // ========================================================================

    static final String CONDITIONAL = "_?_:_";
    static final String LOGICAL_AND = "_&&_";
    static final String LOGICAL_OR = "_||_";
    static final String LOGICAL_NOT = "!_";
    static final String NEGATE = "-_";
    static final String EQUALS = "_==_";
    static final String NOT_EQUALS = "_!=_";
    static final String LESS = "_<_";
    static final String LESS_EQUALS = "_<=_";
    static final String GREATER = "_>_";
    static final String GREATER_EQUALS = "_>=_";
    static final String ADD = "_+_";
    static final String SUBTRACT = "_-_";
    static final String MULTIPLY = "_*_";
    static final String DIVIDE = "_/_";
    static final String MODULO = "_%_";
    static final String INDEX = "_[_]";
    static final String IN = "@in";
    static final String OLD_IN = "_in_";
    static final String NOT_STRICTLY_FALSE = "@not_strictly_false";

    // ========================================================================
    // CEL Overload Constants (from Go's cel-go overloads package)
    // ========================================================================

    static final String CONTAINS = "contains";
    static final String STARTS_WITH = "startsWith";
    static final String ENDS_WITH = "endsWith";
    static final String MATCHES = "matches";
    static final String SIZE = "size";
    static final String TYPE_CONVERT_BOOL = "bool";
    static final String TYPE_CONVERT_BYTES = "bytes";
    static final String TYPE_CONVERT_DOUBLE = "double";
    static final String TYPE_CONVERT_INT = "int";
    static final String TYPE_CONVERT_STRING = "string";
    static final String TYPE_CONVERT_UINT = "uint";
    static final String TYPE_CONVERT_DURATION = "duration";
    static final String TYPE_CONVERT_TIMESTAMP = "timestamp";
    // The functions of SqlTypes.library().
    static final String SQL_INTERVAL = "interval";
    static final String SQL_DATE = "date";
    static final String SQL_TIME = "time";
    static final String SQL_DATETIME = "datetime";
    static final String SQL_CURRENT_DATE = "current_date";
    static final String SQL_CURRENT_DATETIME = "current_datetime";
    static final String TIME_GET_FULL_YEAR = "getFullYear";
    static final String TIME_GET_MONTH = "getMonth";
    static final String TIME_GET_DATE = "getDate";
    static final String TIME_GET_HOURS = "getHours";
    static final String TIME_GET_MINUTES = "getMinutes";
    static final String TIME_GET_SECONDS = "getSeconds";
    static final String TIME_GET_MILLISECONDS = "getMilliseconds";
    static final String TIME_GET_DAY_OF_YEAR = "getDayOfYear";
    static final String TIME_GET_DAY_OF_MONTH = "getDayOfMonth";
    static final String TIME_GET_DAY_OF_WEEK = "getDayOfWeek";

    // Additional string function overloads
    static final String LOWER_ASCII = "lowerAscii";
    static final String UPPER_ASCII = "upperAscii";
    static final String TRIM = "trim";
    static final String CHAR_AT = "charAt";
    static final String INDEX_OF = "indexOf";
    static final String LAST_INDEX_OF = "lastIndexOf";
    static final String SUBSTRING = "substring";
    static final String REPLACE = "replace";
    static final String REVERSE = "reverse";
    static final String SPLIT = "split";
    static final String JOIN = "join";
    static final String FORMAT = "format";

    // Format strings are bounded to keep generated SQL small. Mirrors upstream cel2sql.
    static final int MAX_FORMAT_STRING_LENGTH = 1000;

    // ========================================================================
    // Operator Precedence Map
    // ========================================================================

    private static final Map<String, Integer> PRECEDENCE_MAP;
    static {
        Map<String, Integer> m = new HashMap<>();
        m.put(CONDITIONAL, 8);
        m.put(LOGICAL_OR, 7);
        m.put(LOGICAL_AND, 6);
        m.put(EQUALS, 5);
        m.put(NOT_EQUALS, 5);
        m.put(LESS, 5);
        m.put(LESS_EQUALS, 5);
        m.put(GREATER, 5);
        m.put(GREATER_EQUALS, 5);
        m.put(IN, 5);
        m.put(OLD_IN, 5);
        m.put(ADD, 4);
        m.put(SUBTRACT, 4);
        m.put(MULTIPLY, 3);
        m.put(DIVIDE, 3);
        m.put(MODULO, 3);
        m.put(NEGATE, 2);
        m.put(INDEX, 1);
        PRECEDENCE_MAP = Collections.unmodifiableMap(m);
    }

    // ========================================================================
    // Reverse Binary Operator Map (CEL operator -> SQL symbol)
    // ========================================================================

    private static final Map<String, String> REVERSE_BINARY_OP_MAP;
    static {
        Map<String, String> m = new HashMap<>();
        m.put(ADD, "+");
        m.put(SUBTRACT, "-");
        m.put(MULTIPLY, "*");
        m.put(DIVIDE, "/");
        m.put(MODULO, "%");
        m.put(EQUALS, "=");
        m.put(NOT_EQUALS, "!=");
        m.put(LESS, "<");
        m.put(LESS_EQUALS, "<=");
        m.put(GREATER, ">");
        m.put(GREATER_EQUALS, ">=");
        REVERSE_BINARY_OP_MAP = Collections.unmodifiableMap(m);
    }

    // ========================================================================
    // Duration unit pattern for parsing Go-style duration strings
    // ========================================================================

    private static final Pattern DURATION_UNIT_PATTERN = Pattern.compile("(\\d+)(h|m(?!s)|s|ms|us|ns)");

    // ========================================================================
    // Maximum comprehension nesting depth
    // ========================================================================

    // Each level is a correlated subquery. The conformance suite's SPEC.md ("Limits") sets the
    // default at three, the limit of the Go library.
    private static final int MAX_COMPREHENSION_DEPTH = 3;

    // ========================================================================
    // Instance Fields
    // ========================================================================

    private final CelAbstractSyntaxTree ast;
    // The expression written: ast's, with each iteration variable that names, without regard to
    // case, a name read inside its comprehension renamed (renameCaseCollidingIterVars). Node ids,
    // and so the types of ast, are kept. convert() then reads each constant string key of a JSON
    // value by index as the field of that name (rewriteJSONKeyIndexes).
    private CelExpr root;
    // The types of the keys rewriteJSONKeyIndexes wrote as fields, by id: the type of the field
    // form, a field of a dyn value dyn, where the checker typed the index by its overload
    // (tree.a["b"] != "x" types the index string; tree.a.b is dyn).
    private final Map<Long, CelType> jsonKeyTypes = new HashMap<>();
    private final StringBuilder str = new StringBuilder();
    private final Map<String, Schema> schemas;
    private final Logger logger;
    private final Dialect dialect;
    private final int maxDepth;
    private final int maxOutputLength;
    private final boolean parameterize;
    private final Set<String> jsonVariables;
    private final Map<String, String> columnAliases;
    // The variables of the environment named by ConvertOptions.withVariables.
    private final Set<String> declaredVariables;
    // The free identifiers of the expression, the variables it uses; computed when first needed.
    private Set<String> freeIdents;
    // The names namesVariable counts as taken, in ASCII lower case; computed when first needed.
    private Set<String> takenVariableNames;
    private final List<Object> parameters = new ArrayList<>();
    private int depth = 0;
    private int comprehensionDepth = 0;
    // The element variables of the comprehensions being written, innermost first. A reference
    // to one is written by Dialect.writeComprehensionElement.
    private final Deque<String> iterVars = new ArrayDeque<>();
    // The element variables in scope whose elements are JSON values (objects of an array held in
    // JSON whose fields the comprehension reads), to whether they are jsonb. A field of one is
    // read as a JSON access, as from a JSON column.
    private final Map<String, Boolean> jsonElementVars = new HashMap<>();
    // The lambda variables of the higher-order functions whose bodies are being written
    // (Dialect.writesComprehensionsAsHigherOrderFunctions), innermost first, each with whether its
    // body is under the null-safe rule: the lambda of an exists() away from the top or of a
    // forall(), or any lambda inside one. There an element of any enclosing lambda compared by ==
    // with any expression is null-safe, and by != in any lambda (see nullSafeOperands).
    private final Deque<Map.Entry<String, Boolean>> lambdaBindings = new ArrayDeque<>();
    private int paramCount;
    // The ids of the operands of AND being written: a disjunction that a negation pushed down to
    // the leaves gives there is parenthesized (Dialect.pushesNegationDown).
    private final Set<Long> andOperands = new java.util.HashSet<>();
    // The expression that is a whole expression on its own: the condition, or the content of
    // a pair of parentheses that visitMaybeNested wrote. Nothing precedes its first token in
    // the same expression, which decides whether a JSON access may be left bare (see
    // Dialect.writeJSONComparisonOperand).
    private CelExpr wholeExpr;
    // The ids of the conditions at the top: nothing but AND and OR stands between them and the
    // top of the WHERE clause, or of the WHERE of a comprehension's subquery. There FALSE and
    // NULL select the same rows; anywhere else a condition must be NULL exactly where CEL fails
    // (cel2sql-conformance SPEC.md, "Missing keys and JSON null").
    private final Set<Long> topExprs = new java.util.HashSet<>();
    // The ids of the operands of NOT.
    private final Set<Long> notOperands = new java.util.HashSet<>();
    // The ids of the operands of a NOT that is at the top (topExprs). On MySQL TRUE IN (...) is
    // written bare only there (see Dialect.anyOfSubqueryNeedsTruthTest).
    private final Set<Long> topNotOperands = new java.util.HashSet<>();
    // The ids of the conditions of the conditionals being written. On OpenSearch == of a column
    // is null-safe there only (Dialect.nullSafeEqualsInConditionalOnly).
    private final Set<Long> conditionalConditions = new java.util.HashSet<>();
    // The operands, by id, of the comparisons of two timestamps on a dialect that compares
    // timestamps by value (Dialect.comparesTimestampsByValue); visit writes such an operand
    // through Dialect.writeTimestampComparisonOperand.
    private final Set<Long> timestampComparisonOperands = new java.util.HashSet<>();
    // The ids of the list concatenations that are operands of a concatenation guarded by its NULL
    // test (Dialect.concatenationTakesNullAsEmpty), which tests their operands already.
    private final Set<Long> guardedConcatOperands = new java.util.HashSet<>();
    // How many Spark failure tests F(e) (elementFailureTest), and JSON-null forms that are NULL
    // for a missing key (writeTwoNullableEquality, writeJSONNullGuarded beside an operand that may
    // fail), have been written, so that a filter() can tell whether its predicate can fail.
    private int failureTestsWritten;
    /**
     * True while an operand of integer {@code /} or {@code %}, or the argument of
     * {@code timestamp()} of an int, is written: a JSON int in the arithmetic that forms it is
     * cast to the dialect's integer type ({@link Dialect#writeJSONInt}; cel2sql-conformance
     * SPEC.md, "JSON numbers"). {@link #visit} clears it below anything but arithmetic.
     */
    private boolean jsonIntCast;
    /**
     * True while an operand of integer {@code /} or {@code %} is written: where the dialect's
     * accessors are not integers ({@link Dialect#accessorsAreIntegers}), an accessor in the
     * arithmetic that forms it is cast to the integer type ({@link #isCastAccessor}). Cleared by
     * {@link #visit} as {@link #jsonIntCast} is.
     */
    private boolean intDivisionOperand;
    // How many of the expressions being written, where the dialect writes exists() as a field
    // predicate (OpenSearch), have their value taken rather than run as a query: a conditional,
    // and an operand of a comparison or of arithmetic. The plugin runs them as a script, in
    // which an exists() over a list held in a field has no value (SPEC.md, "Conditionals").
    private int valueDepth;
    /** The length of the bound values, as text, that {@link #checkOutputLength} counts. */
    private long boundLength;

    // Maximum length of a byte literal that may be inlined into SQL. Each
    // byte expands to roughly 4 characters (e.g. \xDE), so 10 000 bytes ≈ 40 KB
    // of generated SQL. Mirrors upstream cel2sql's maxByteArrayLength constant
    // (CWE-400 — uncontrolled resource consumption). The check is bypassed in
    // parameterized mode since bytes are sent directly to the JDBC driver.
    static final int MAX_BYTE_ARRAY_LENGTH = 10_000;

    // ========================================================================
    // Constructor
    // ========================================================================

    Converter(CelAbstractSyntaxTree ast, ConvertOptions options, boolean parameterize) {
        this.ast = ast;
        this.schemas = options.schemas();
        this.logger = options.logger();
        this.dialect = options.dialect();
        this.maxDepth = options.maxDepth();
        this.maxOutputLength = options.maxOutputLength();
        this.parameterize = parameterize;
        this.jsonVariables = options.jsonVariables();
        this.columnAliases = options.columnAliases();
        this.declaredVariables = options.variables();
        // paramCount is incremented before use, so start one below the configured index.
        this.paramCount = options.paramStartIndex() - 1;
        this.root = renameCaseCollidingIterVars(ast.getExpr());
    }

    // ========================================================================
    // Public API
    // ========================================================================

    /**
     * Converts the AST to a SQL string.
     */
    String convert() throws ConversionException {
        root = rewriteJSONKeyIndexes(root, 1, Map.of()).expr();
        wholeExpr = root;
        topExprs.add(root.id());
        visitPredicate(root);
        // checkLimits runs as each node is entered, so the last term written, a long literal
        // for one, is checked here (cel2sql-conformance SPEC.md, "Limits").
        checkOutputLength();
        return str.toString();
    }

    /**
     * Returns the collected parameter values (for parameterized mode).
     */
    List<Object> getParameters() {
        return List.copyOf(parameters);
    }

    /**
     * Walks the AST to collect index recommendations without generating SQL.
     * This is used by the analysis engine.
     */
    List<IndexRecommendation> collectIndexRecommendations(IndexAdvisor advisor) {
        Map<String, IndexRecommendation> recommendations = new HashMap<>();
        analyzeExpr(root, advisor, recommendations);
        return List.copyOf(recommendations.values());
    }

    private void analyzeExpr(CelExpr expr, IndexAdvisor advisor, Map<String, IndexRecommendation> recommendations) {
        if (expr == null) return;
        Kind kind = expr.getKind();
        switch (kind) {
            case CALL -> {
                CelCall call = expr.call();
                String fn = call.function();
                // Analyze comparison operators for index recommendations
                if (fn.equals(EQUALS) || fn.equals(NOT_EQUALS) || fn.equals(LESS) || fn.equals(LESS_EQUALS)
                        || fn.equals(GREATER) || fn.equals(GREATER_EQUALS)) {
                    if (call.args().size() >= 2) {
                        String col = extractColumnName(call.args().get(0));
                        if (col != null) {
                            addRecommendation(recommendations, advisor, col, PatternType.COMPARISON);
                        }
                    }
                }
                // Analyze regex matches
                if (fn.equals(MATCHES)) {
                    CelExpr target = call.target().isPresent() ? call.target().get() : (call.args().size() >= 1 ? call.args().get(0) : null);
                    if (target != null) {
                        String col = extractColumnName(target);
                        if (col != null) {
                            addRecommendation(recommendations, advisor, col, PatternType.REGEX_MATCH);
                        }
                    }
                }
                // Analyze IN operators
                if (fn.equals(IN) || fn.equals(OLD_IN)) {
                    if (call.args().size() >= 2) {
                        String col = extractColumnName(call.args().get(1));
                        if (col != null) {
                            addRecommendation(recommendations, advisor, col, PatternType.ARRAY_MEMBERSHIP);
                        }
                    }
                }
                // Recurse into target and arguments
                call.target().ifPresent(t -> analyzeExpr(t, advisor, recommendations));
                for (CelExpr arg : call.args()) {
                    analyzeExpr(arg, advisor, recommendations);
                }
            }
            case COMPREHENSION -> {
                CelComprehension comp = expr.comprehension();
                String col = extractColumnName(comp.iterRange());
                if (col != null) {
                    addRecommendation(recommendations, advisor, col, PatternType.ARRAY_COMPREHENSION);
                }
                analyzeExpr(comp.iterRange(), advisor, recommendations);
                analyzeExpr(comp.accuInit(), advisor, recommendations);
                analyzeExpr(comp.loopCondition(), advisor, recommendations);
                analyzeExpr(comp.loopStep(), advisor, recommendations);
                analyzeExpr(comp.result(), advisor, recommendations);
            }
            case SELECT -> {
                CelSelect sel = expr.select();
                analyzeExpr(sel.operand(), advisor, recommendations);
            }
            case LIST -> {
                CelList list = expr.list();
                for (CelExpr elem : list.elements()) {
                    analyzeExpr(elem, advisor, recommendations);
                }
            }
            default -> { /* CONSTANT, IDENT, etc. - nothing to analyze */ }
        }
    }

    private String extractColumnName(CelExpr expr) {
        if (expr == null) return null;
        if (expr.getKind() == Kind.IDENT) {
            return expr.ident().name();
        }
        if (expr.getKind() == Kind.SELECT) {
            CelSelect sel = expr.select();
            String operandName = extractColumnName(sel.operand());
            if (operandName != null) {
                return operandName + "." + sel.field();
            }
            return sel.field();
        }
        return null;
    }

    private void addRecommendation(Map<String, IndexRecommendation> recommendations, IndexAdvisor advisor, String column, PatternType pattern) {
        IndexRecommendation rec = advisor.recommendIndex(new IndexPattern(column, pattern));
        if (rec == null) return;
        IndexRecommendation existing = recommendations.get(column);
        if (existing == null) {
            recommendations.put(column, rec);
        } else {
            // More specialized index types take priority over basic ones
            if (isBasicIndexType(existing.indexType()) && !isBasicIndexType(rec.indexType())) {
                recommendations.put(column, rec);
            }
        }
    }

    private static boolean isBasicIndexType(String indexType) {
        return "BTREE".equals(indexType) || "ART".equals(indexType) || "CLUSTERING".equals(indexType);
    }

    // ========================================================================
    // Core Visitor Dispatch
    // ========================================================================

    /**
     * Main visitor dispatch. Counts {@code expr} toward the depth limit, runs the checks of
     * {@link #checkLimits}, and writes it: a marked operand of a comparison of two timestamps by
     * {@link #writeTimestampComparisonOperand}, anything else by {@link #visitKind}.
     */
    private void visit(CelExpr expr) throws ConversionException {
        depth++;
        boolean cast = jsonIntCast;
        boolean division = intDivisionOperand;
        boolean castAccessor = isCastAccessor(expr);
        if (!(expr.getKind() == Kind.CALL && (ARITHMETIC_OPERATORS.contains(expr.call().function())
                || CONDITIONAL.equals(expr.call().function())))) {
            // A JSON int or an accessor is cast in the arithmetic that forms the
            // operand or argument, the branches of a conditional included, not in a function,
            // comprehension or condition below it (jsonIntCast).
            jsonIntCast = false;
            intDivisionOperand = false;
        }
        try {
            checkLimits();
            if (!dialect.supportsListsOfLists() && getType(expr) instanceof ListType listType
                    && isListType(listType.elemType())) {
                // BigQuery has no array of arrays (SPEC.md, "Lists of lists").
                throw unsupportedFeature("a list of lists is not supported by the " + dialect.name() + " dialect");
            }
            if (timestampComparisonOperands.contains(expr.id())) {
                writeTimestampComparisonOperand(expr);
                return;
            }
            if (castAccessor) {
                str.append("CAST(");
                visitKind(expr);
                str.append(" AS ");
                dialect.writeTypeName(str, TYPE_CONVERT_INT);
                str.append(')');
                return;
            }
            visitKind(expr);
        } finally {
            jsonIntCast = cast;
            intDivisionOperand = division;
            depth--;
        }
    }

    /** The checks of {@link #visit} at the current depth: the depth limit and the output length limit. */
    private void checkLimits() throws ConversionException {
        if (depth > maxDepth) {
            throw new ConversionException(
                    ErrorMessages.CONVERSION_FAILED,
                    "maximum recursion depth " + maxDepth + " exceeded");
        }
        checkOutputLength();
    }

    /**
     * Fails if the SQL written so far is longer than the output length limit. In the
     * parameterized conversion the bound values count as the text they replace, so that both
     * conversions of one expression meet the limit alike (cel2sql-conformance SPEC.md, "Limits",
     * and "error": both conversions must fail).
     */
    private void checkOutputLength() throws ConversionException {
        if (str.length() + boundLength > maxOutputLength) {
            throw new ConversionException(
                    ErrorMessages.CONVERSION_FAILED,
                    "output length exceeds maximum of " + maxOutputLength + " characters");
        }
    }

    /**
     * Writes {@code expr}, which {@link #visit} has entered (counted toward the depth limit and
     * checked), by its kind.
     */
    private void visitKind(CelExpr expr) throws ConversionException {
        Kind kind = expr.getKind();
        switch (kind) {
            case CALL -> visitCall(expr);
            case COMPREHENSION -> visitComprehension(expr);
            case CONSTANT -> visitConst(expr);
            case IDENT -> visitIdent(expr);
            case LIST -> visitList(expr);
            case SELECT -> visitSelect(expr);
            case STRUCT -> visitStruct(expr);
            case MAP -> visitStructMap(expr);
            default -> throw new ConversionException(
                    ErrorMessages.UNSUPPORTED_EXPRESSION,
                    "unsupported expression kind: " + kind);
        }
    }

    // ========================================================================
    // Type Helpers
    // ========================================================================

    /**
     * Gets the type of an expression from the AST type map.
     */
    private CelType getType(CelExpr expr) {
        CelType key = jsonKeyTypes.get(expr.id());
        if (key != null) {
            return key;
        }
        return ast.getType(expr.id()).orElse(null);
    }

    /**
     * Checks if a type represents a string.
     */
    private boolean isStringType(CelType type) {
        return type != null && type.kind() == CelKind.STRING;
    }

    /**
     * Checks if a type represents a boolean.
     */
    private boolean isBoolType(CelType type) {
        return type != null && type.kind() == CelKind.BOOL;
    }

    /**
     * Checks if a type represents a byte sequence.
     */
    private boolean isBytesType(CelType type) {
        return type != null && type.kind() == CelKind.BYTES;
    }

    /**
     * Checks if a type represents a list/array.
     */
    private boolean isListType(CelType type) {
        return type != null && type.kind() == CelKind.LIST;
    }

    /**
     * Checks if a type represents a map.
     */
    private boolean isMapType(CelType type) {
        return type != null && type.kind() == CelKind.MAP;
    }

    /** Whether a type is a map or {@code dyn}: the operand of a {@code has()} of a JSON or map key. */
    private boolean isMapOrDyn(CelType type) {
        return type != null && (type.kind() == CelKind.MAP || type.kind() == CelKind.DYN);
    }

    /**
     * Checks if a type represents a timestamp.
     */
    private boolean isTimestampType(CelType type) {
        return type != null && type.kind() == CelKind.TIMESTAMP;
    }

    /**
     * Checks if a type represents a duration.
     */
    private boolean isDurationType(CelType type) {
        return type != null && type.kind() == CelKind.DURATION;
    }

    /**
     * Checks if a type is numeric (int, uint, double).
     */
    private boolean isNumericType(CelType type) {
        if (type == null) return false;
        return type.kind() == CelKind.INT || type.kind() == CelKind.UINT || type.kind() == CelKind.DOUBLE;
    }

    /**
     * Checks if a comparison involves numeric types on both sides.
     */
    private boolean isNumericComparison(CelExpr lhs, CelExpr rhs) {
        CelType lhsType = getType(lhs);
        CelType rhsType = getType(rhs);
        return isNumericType(lhsType) && isNumericType(rhsType);
    }

    // ========================================================================
    // Literal Detection Helpers
    // ========================================================================

    /**
     * Checks if an expression is a null literal.
     */
    private boolean isNullLiteral(CelExpr expr) {
        return expr.getKind() == Kind.CONSTANT
                && expr.constant().getKind() == CelConstant.Kind.NULL_VALUE;
    }

    /**
     * Checks if an expression is a boolean literal (true or false).
     */
    private boolean isBoolLiteral(CelExpr expr) {
        return expr.getKind() == Kind.CONSTANT
                && expr.constant().getKind() == CelConstant.Kind.BOOLEAN_VALUE;
    }

    /**
     * Checks if an expression is a string literal.
     */
    private boolean isStringLiteral(CelExpr expr) {
        return expr.getKind() == Kind.CONSTANT
                && expr.constant().getKind() == CelConstant.Kind.STRING_VALUE;
    }

    /**
     * Checks if an expression is an int64 literal with value 0.
     */
    private boolean isIntZero(CelExpr expr) {
        return expr.getKind() == Kind.CONSTANT
                && expr.constant().getKind() == CelConstant.Kind.INT64_VALUE
                && expr.constant().int64Value() == 0;
    }

    /**
     * Checks if an expression is a boolean literal true.
     */
    private boolean isBoolTrue(CelExpr expr) {
        return isBoolLiteral(expr) && expr.constant().booleanValue();
    }

    /**
     * Checks if an expression is a boolean literal false.
     */
    private boolean isBoolFalse(CelExpr expr) {
        return isBoolLiteral(expr) && !expr.constant().booleanValue();
    }

    /**
     * Checks if an expression is an empty list literal.
     */
    private boolean isEmptyList(CelExpr expr) {
        return expr.getKind() == Kind.LIST && expr.list().elements().isEmpty();
    }

    /**
     * Checks if an expression is a field access (identifier or select).
     */
    private boolean isFieldAccessExpression(CelExpr expr) {
        return expr.getKind() == Kind.IDENT || expr.getKind() == Kind.SELECT;
    }

    // ========================================================================
    // visitConst - Constant Literals
    // ========================================================================

    /**
     * Visits a constant expression and writes the SQL literal.
     */
    private void visitConst(CelExpr expr) throws ConversionException {
        CelConstant c = expr.constant();
        switch (c.getKind()) {
            case BOOLEAN_VALUE -> str.append(c.booleanValue() ? "TRUE" : "FALSE");
            case NULL_VALUE -> str.append("NULL");
            case INT64_VALUE -> {
                if (parameterize) {
                    writeParam(c.int64Value());
                } else {
                    str.append(c.int64Value());
                }
            }
            case UINT64_VALUE -> {
                long val = c.uint64Value().longValue();
                if (parameterize) {
                    // A uint above the largest long is bound as a BigInteger, not wrapped around.
                    writeParam(val >= 0 ? (Object) val : new java.math.BigInteger(Long.toUnsignedString(val)));
                } else {
                    dialect.writeUintLiteral(str, Long.toUnsignedString(val));
                }
            }
            case DOUBLE_VALUE -> {
                if (parameterize) {
                    writeParam(c.doubleValue());
                } else {
                    str.append(DoubleLiterals.format(c.doubleValue()));
                }
            }
            case STRING_VALUE -> {
                if (parameterize) {
                    writeParam(c.stringValue());
                } else {
                    dialect.writeStringLiteral(str, c.stringValue());
                }
            }
            case BYTES_VALUE -> writeBytesConstant(c.bytesValue().toByteArray(), false);
            default -> throw new ConversionException(
                    ErrorMessages.UNSUPPORTED_TYPE,
                    "unsupported constant kind: " + c.getKind());
        }
    }

    /**
     * Writes a bytes constant: a bound parameter in parameterized mode, which the driver sends
     * as a binary value, and otherwise a literal. {@code typed} asks for a literal that is
     * binary by itself ({@link Dialect#writeTypedBytesLiteral}), for a place where nothing else
     * gives it a type; elsewhere, as in a comparison with a bytes value, the plain literal takes
     * its type from the other operand.
     */
    private void writeBytesConstant(byte[] bytes, boolean typed) throws ConversionException {
        if (parameterize) {
            writeParam(bytes);
            return;
        }
        if (bytes.length > MAX_BYTE_ARRAY_LENGTH) {
            throw new ConversionException(
                    ErrorMessages.CONVERSION_FAILED,
                    "byte literal length " + bytes.length
                            + " exceeds maximum of " + MAX_BYTE_ARRAY_LENGTH);
        }
        if (typed) {
            dialect.writeTypedBytesLiteral(str, bytes);
        } else {
            dialect.writeBytesLiteral(str, bytes);
        }
    }

    /**
     * Writes a parameter placeholder and records the value.
     */
    private void writeParam(Object value) {
        paramCount++;
        parameters.add(value);
        if (!(value instanceof byte[])) {
            // Bytes are exempt in this mode, as from MAX_BYTE_ARRAY_LENGTH: they are not text.
            boundLength += String.valueOf(value).length();
        }
        dialect.writeParamPlaceholder(str, paramCount);
    }

    // ========================================================================
    // visitIdent - Identifiers
    // ========================================================================

    /**
     * Visits an identifier expression, validates it, and writes the SQL identifier.
     * If the identifier matches a key in the column-alias map, the alias is
     * emitted instead (validated against the dialect's identifier rules).
     */
    private void visitIdent(CelExpr expr) throws ConversionException {
        String name = expr.ident().name();
        if (isDatePartType(getType(expr))) {
            // YEAR, MONTH and the rest are the unit of interval(n, part), not columns.
            throw new ConversionException(ErrorMessages.INVALID_ARGUMENTS,
                    "date part " + name + " is only valid as the unit of interval()");
        }
        if (iterVars.contains(name)) {
            // A loop variable is an alias, held to the dialect's alias limit (SPEC.md, "Limits").
            dialect.validateLoopVariableName(name);
            dialect.writeComprehensionElement(str, name);
            return;
        }
        String alias = columnAliases.get(name);
        if (alias != null) {
            dialect.validateFieldName(alias);
            str.append(alias);
            return;
        }
        dialect.validateFieldName(name);
        str.append(name);
    }

    // ========================================================================
    // visitSelect - Field Selection (including JSON paths)
    // ========================================================================

    /**
     * Visits a select (field access) expression. Handles:
     * - Regular field access: table.field
     * - has() macro: field presence test
     * - JSON path access: json_col->'field'->>'nested'
     */
    private void visitSelect(CelExpr expr) throws ConversionException {
        CelSelect sel = expr.select();

        // Handle has() macro
        if (sel.testOnly()) {
            visitHasField(expr);
            return;
        }

        // Check for JSON path access
        if (shouldUseJSONPath(expr)) {
            visitJSONSelect(expr);
            return;
        }

        // Regular field access: operand.field
        CelExpr operand = sel.operand();
        String field = sel.field();
        dialect.validateFieldName(field);

        // If the operand is an ident, this is table.field or simple field access
        if (operand.getKind() == Kind.IDENT) {
            visit(operand);
            str.append('.');
            str.append(field);
        } else {
            visit(operand);
            str.append('.');
            str.append(field);
        }
    }

    /**
     * Handles the has() macro which tests for field presence.
     * For JSON fields, generates: json_col ? 'field' (JSONB) or json_col->'field' IS NOT NULL (JSON)
     * For regular fields, generates: field IS NOT NULL
     */
    private void visitHasField(CelExpr expr) throws ConversionException {
        CelSelect sel = expr.select();
        CelExpr operand = sel.operand();
        String field = sel.field();

        if (!dialect.supportsJSONKeyPresence() && isMapOrDyn(getType(operand))) {
            throw unsupportedFeature("has() on a field of a JSON or map value is not supported by the "
                    + dialect.name() + " dialect");
        }

        // A key of a JSON value: a JSON variable, the element of a comprehension whose elements
        // are JSON values, or a column the schema marks as JSON, or a path under one, however
        // the chain is written (SPEC.md, "JSON key chains", "has() of a JSON null"). The keys of
        // a path are collected, not visited: each counts toward the depth limit, and a long
        // chain stops as soon as it passes it.
        JSONRead read = jsonRead(operand);
        JSONPath path = read.path();
        CelExpr base = read.root();
        boolean shadowed = base.getKind() == Kind.IDENT && iterVars.contains(base.ident().name())
                && !isJSONElementVar(base.ident().name());
        if (!shadowed && (!path.isEmpty() || isJSONRootValue(operand))) {
            CelExpr root = base;
            boolean isJSONB = isJSONBValue(operand);
            JSONPath keys = path.copy().addKey(field);
            boolean top = topExprs.contains(expr.id()) || !dialect.guardsJSONPresence();
            String element = base.getKind() == Kind.IDENT && isJSONElementVar(base.ident().name())
                    ? base.ident().name() : null;
            if (element != null && !dialect.supportsJSONPresenceOnComprehensionElement()) {
                throw unsupportedFeature("has() on the element of a comprehension over a JSON list is not "
                        + "supported by the " + dialect.name() + " dialect");
            }
            // A form that is a CASE expression is in parentheses under NOT.
            int start = str.length();
            StringBuilder elementTest = new StringBuilder();
            if (element != null && dialect.writeComprehensionElementObjectTest(elementTest, element)) {
                // The element of a comprehension may be any JSON value, which the dialect's path
                // reads only in an object: CASE WHEN r.type = 'object' THEN ... END, with the
                // object test of the parent away from the top (SPEC.md, "has() on a loop
                // element").
                withPathDepth(path.size(), () -> {
                    str.append("CASE WHEN ").append(elementTest);
                    if (!top && !path.isEmpty()) {
                        str.append(" AND ");
                        dialect.writeJSONObjectTest(str, () -> visit(root), path, isJSONB);
                    }
                    str.append(" THEN ");
                    if (path.isEmpty()) {
                        dialect.writeJSONKeyPresence(str, isJSONB, field, () -> visit(root));
                    } else {
                        dialect.writeJSONExtractPath(str, isJSONB, keys, () -> visit(root));
                    }
                    str.append(" END");
                });
                if (notOperands.contains(expr.id())) {
                    str.insert(start, '(').append(')');
                }
                return;
            }
            withPathDepth(path.size(), () -> {
                if (!top) {
                    // Away from the top the form is NULL where the parent is not an object, where
                    // has() is an error (SPEC.md, "JSON key chains", "has() where CEL fails").
                    dialect.writeGuardedJSONPresence(str, isJSONB, keys, () -> visit(root));
                } else if (path.isEmpty()) {
                    // At the top FALSE and NULL select the same rows, and the form is one or the
                    // other wherever CEL fails.
                    dialect.writeJSONKeyPresence(str, isJSONB, field, () -> visit(root));
                } else {
                    dialect.writeJSONExtractPath(str, isJSONB, keys, () -> visit(root));
                }
            });
            if (notOperands.contains(expr.id()) && str.length() >= start + 5
                    && "CASE ".contentEquals(str.subSequence(start, start + 5))) {
                str.insert(start, '(').append(')');
            }
            return;
        }

        // Regular has(): field IS NOT NULL
        dialect.validateFieldName(field);
        visit(operand);
        str.append('.');
        str.append(field);
        str.append(" IS NOT NULL");
    }

    /**
     * Visits a JSON field access, building the appropriate -> or ->> operator chain.
     */
    private void visitJSONSelect(CelExpr expr) throws ConversionException {
        visitJSONSelect(expr, isJSONTextExtraction(expr));
    }

    /**
     * Writes a JSON field access; {@code isFinal} asks for the last step as text, and false
     * keeps it JSON, as where the value is used as a JSON array.
     */
    private void visitJSONSelect(CelExpr expr, boolean isFinal) throws ConversionException {
        visitJSONSelect(expr, isFinal, false);
    }

    /**
     * Writes a JSON field access; {@code comparisonOperand} writes it with
     * {@link Dialect#writeJSONComparisonOperand}, as an operand of a comparison that something
     * may precede.
     */
    private void visitJSONSelect(CelExpr expr, boolean isFinal, boolean comparisonOperand)
            throws ConversionException {
        if (comparisonOperand) {
            visitJSONSelect(expr, (writeBase, path) -> dialect.writeJSONComparisonOperand(str, writeBase, path, isFinal));
        } else {
            visitJSONSelect(expr, (writeBase, path) -> dialect.writeJSONPathAccess(str, writeBase, path, isFinal));
        }
    }

    /** Writes a JSON access, given the writer of its base and its keys. */
    @FunctionalInterface
    private interface JSONAccessWriter {
        void write(SqlWriter writeBase, List<String> path) throws ConversionException;
    }

    /** Writes the JSON field access {@code expr} with {@code writer}. */
    private void visitJSONSelect(CelExpr expr, JSONAccessWriter writer) throws ConversionException {
        // Collect the keys from the JSON value (column or variable) down to this field, by
        // field or by a constant string index alike (doc.a.b, doc["a"]["b"], doc.a["b"]).
        // Every step but the last yields JSON; only the last may be extracted as text.
        JSONRead read = jsonRead(expr);
        JSONPath path = read.path();
        CelExpr root = read.root();
        if (path.readsNothing()) {
            // A literal list index that reads nothing makes the read NULL (SPEC.md, "JSON key
            // chains", "List indexes that read nothing").
            str.append("NULL");
            return;
        }
        // expr itself is counted by the visit that reached it; the steps below it are not.
        withPathDepth(path.size() - 1, () -> writer.write(() -> visit(root), path));
    }

    /**
     * Stops a path walk as soon as the path alone passes the depth limit, before the rest of a
     * long chain is walked: each step is an AST level, so such a chain fails {@link #withPathDepth}.
     */
    private void checkPathLength(List<String> path) throws ConversionException {
        if (path.size() > maxDepth) {
            throw new ConversionException(ErrorMessages.CONVERSION_FAILED,
                    "maximum recursion depth " + maxDepth + " exceeded");
        }
    }

    /**
     * Runs {@code writer}, which writes a JSON path whose steps are collected rather than
     * visited, with {@code levels} more AST levels counted toward the depth limit, as
     * {@link #visit} would count them: a chain of keys ({@code doc["a"]["a"]...} or
     * {@code doc.a.a...}) meets the limit as any other nesting does, and the dialect's path
     * writer, which recurses once per key, is bounded by it. The depth is restored after.
     */
    private void withPathDepth(int levels, SqlWriter writer) throws ConversionException {
        int outer = depth;
        depth += Math.max(0, levels);
        try {
            checkLimits();
            writer.write();
        } finally {
            depth = outer;
        }
    }

    /**
     * Whether {@code expr} is one step of a JSON path: a field of a JSON value
     * ({@code doc.a}), or a constant string key of one read by index ({@code doc["a"]}).
     */
    private boolean isJSONPathStep(CelExpr expr) {
        if (expr.getKind() == Kind.SELECT) {
            return !expr.select().testOnly() && shouldUseJSONPath(expr);
        }
        return isJSONListIndexStep(expr);
    }

    /**
     * Whether {@code expr} is {@code json[0]}, an element of a list held in JSON at a literal
     * index that is not negative, as a step of a JSON path (SPEC.md, "JSON key chains", "A chain
     * after a list index"). A path step is written as its key; this one as an index step of the
     * {@link JSONPath} ({@link #prependPathStep}), by type. The walks take it as a step only below another step,
     * so an element that ends a path keeps the forms of {@link #writeJSONListElement}.
     */
    private boolean isJSONListIndexStep(CelExpr expr) {
        if (expr.getKind() != Kind.CALL || !INDEX.equals(expr.call().function())
                || expr.call().args().size() != 2 || !isJSONListIndexOperand(expr.call().args().get(1))) {
            return false;
        }
        CelExpr list = expr.call().args().get(0);
        if (isMapType(getType(list))) {
            return false;
        }
        return isJSONPathStep(list) || isJSONRootValue(list);
    }

    /**
     * Whether {@code index} is a list index of a list held in JSON, told by its node and its CEL
     * type, never by its text: a literal int, uint or double, whatever its value, an expression
     * whose type is int, uint or double, or a value read from JSON (SPEC.md, "Computed list
     * indexes", "An index into a JSON list"; "JSON key chains", "List indexes that read
     * nothing"). A string is a key, never an index.
     */
    private boolean isJSONListIndexOperand(CelExpr index) {
        if (index.getKind() == Kind.CONSTANT) {
            CelConstant.Kind k = index.constant().getKind();
            return k == CelConstant.Kind.INT64_VALUE || k == CelConstant.Kind.UINT64_VALUE
                    || k == CelConstant.Kind.DOUBLE_VALUE;
        }
        CelType type = getType(index);
        if (type == null) {
            return false;
        }
        if (type.kind() == CelKind.INT || type.kind() == CelKind.UINT || type.kind() == CelKind.DOUBLE) {
            return true;
        }
        return type.kind() == CelKind.DYN && isJSONIndexValue(index);
    }

    /**
     * Whether {@code index}, of CEL type {@code dyn}, is a value read from JSON, a key of a JSON
     * value ({@code tree.n}), so that it is a list index when it is a number.
     */
    private boolean isJSONIndexValue(CelExpr index) {
        return index.getKind() == Kind.SELECT && !index.select().testOnly() && shouldUseJSONPath(index);
    }

    /** The largest list index a JSON path reads: PostgreSQL's {@code ->} takes an int4. */
    private static final long MAX_JSON_LIST_INDEX = 2147483647L;

    /**
     * The literal list index {@code index} is, or -1 where it reads nothing: a negative int, a
     * fraction, or 2^31 or more, as an int, a uint or a double (SPEC.md, "JSON key chains", "List
     * indexes that read nothing"). A uint and a whole double are the index of their value:
     * {@code [1u]} and {@code [1.0]} are {@code [1]}. Null where {@code index} is not a literal.
     */
    private static Long literalJSONListIndex(CelExpr index) {
        if (index.getKind() != Kind.CONSTANT) {
            return null;
        }
        CelConstant c = index.constant();
        switch (c.getKind()) {
            case INT64_VALUE -> {
                long v = c.int64Value();
                return v >= 0 && v <= MAX_JSON_LIST_INDEX ? v : -1L;
            }
            case UINT64_VALUE -> {
                // Compared unsigned: a uint above 2^63 - 1 is negative as a long.
                long v = c.uint64Value().longValue();
                return Long.compareUnsigned(v, MAX_JSON_LIST_INDEX) <= 0 ? v : -1L;
            }
            case DOUBLE_VALUE -> {
                double d = c.doubleValue();
                if (d >= 0 && d <= MAX_JSON_LIST_INDEX && d == Math.floor(d)) {
                    return (long) d;
                }
                return -1L;
            }
            default -> {
                return null;
            }
        }
    }

    /**
     * Whether {@code expr} is a JSON value at the root of a path: a JSON variable, the element of a
     * comprehension whose elements are JSON values, or a column the schema marks as JSON.
     */
    private boolean isJSONRootValue(CelExpr expr) {
        if (expr.getKind() == Kind.IDENT) {
            String name = expr.ident().name();
            return isJSONElementVar(name) || (jsonVariables.contains(name) && !iterVars.contains(name));
        }
        return isSchemaJSONValue(expr) && !shouldUseJSONPath(expr);
    }

    /**
     * Whether {@code expr} is a JSON access of a path of one or more steps written by
     * {@link #visitJSONSelect}: a field of a JSON value. A constant string key of a JSON value
     * read by index is such a field already ({@link #rewriteJSONKeyIndexes}).
     */
    private boolean isJSONFieldAccess(CelExpr expr) {
        return expr.getKind() == Kind.SELECT && !expr.select().testOnly() && shouldUseJSONPath(expr);
    }

    /**
     * Adds the JSON path step {@code step} at the start of {@code path}: a field as a key, a literal
     * list index as an index, told apart by the node, never by the text of the key.
     */
    private void prependPathStep(JSONPath path, CelExpr step) throws ConversionException {
        if (step.getKind() == Kind.SELECT) {
            path.prependKey(step.select().field());
            return;
        }
        prependPathStepIndex(path, step.call().args().get(1));
    }

    /** Adds the list index {@code index} at the start of {@code path}, as {@link #prependPathStep} says. */
    private void prependPathStepIndex(JSONPath path, CelExpr index) {
        Long literal = literalJSONListIndex(index);
        if (literal == null) {
            path.prependComputedIndex(() -> writeComputedJSONListIndex(index));
        } else if (literal < 0) {
            path.prependNothingIndex(() -> str.append("NULL"));
        } else {
            path.prependIndex(literal);
        }
    }

    /**
     * Writes the int {@code K} of the computed list index {@code index}, NULL wherever CEL fails on
     * the index itself (SPEC.md, "Computed list indexes", "An index into a JSON list"): an int is
     * bounded to 0..2147483647, a number read from JSON is tested for being a number, whole and in
     * that range, and only then cast. OpenSearch has no list index.
     */
    private void writeComputedJSONListIndex(CelExpr index) throws ConversionException {
        CelType type = getType(index);
        CelKind kind = type == null ? CelKind.DYN : type.kind();
        // A value read from JSON is JSON text on every dialect, whatever its checked type
        // (string_int_map.one is an int): it is read as a JSON number, never compared as text.
        if (isJSONIndexValue(index)) {
            writeJSONNumberListIndex(index);
            return;
        }
        if (kind == CelKind.INT || kind == CelKind.UINT) {
            dialect.writeComputedListIndex(str, null, () -> visitWhole(index), true);
            return;
        }
        if (kind == CelKind.DOUBLE) {
            dialect.writeComputedListIndex(str, null, () -> visitWhole(index), false);
            return;
        }
        throw unsupportedFeature("a list index of this type into a JSON list is not supported by the "
                + dialect.name() + " dialect");
    }

    /** The list index of a JSON value read by {@code index}, a number tested and bounded. */
    private void writeJSONNumberListIndex(CelExpr index) throws ConversionException {
        JSONRead read = jsonRead(index);
        if (read.path().readsNothing()) {
            str.append("NULL");
            return;
        }
        withPathDepth(read.path().size(), () -> dialect.writeComputedListIndex(str,
                dialect.jsonIndexNeedsNumberTest()
                        ? () -> dialect.writeJSONIndexNumberTest(str, () -> visit(read.root()), read.path())
                        : null,
                () -> dialect.writeJSONIndexValue(str, () -> visit(read.root()), read.path()), false));
    }

    /** A JSON read: the value at the root of a JSON path, and the path's steps below it. */
    private record JSONRead(CelExpr root, JSONPath path) { }

    /**
     * The JSON read {@code expr} is: its root, and the keys and list indexes down to it
     * ({@link #isJSONPathStep}), each checked against the depth limit as it is collected. The
     * path records whether the root is {@code jsonb} ({@link #isJSONBValue}).
     */
    private JSONRead jsonRead(CelExpr expr) throws ConversionException {
        JSONPath path = new JSONPath();
        CelExpr base = expr;
        while (isJSONPathStep(base)) {
            prependPathStep(path, base);
            checkPathLength(path);
            base = jsonPathStepOperand(base);
        }
        path.withJSONB(isJSONBValue(expr));
        if (path.hasIndex() && !dialect.supportsJSONListIndex()) {
            throw unsupportedFeature("a list index is not supported by the " + dialect.name() + " dialect");
        }
        return new JSONRead(base, path);
    }

    /** The value the JSON path step {@code step} reads from. */
    private static CelExpr jsonPathStepOperand(CelExpr step) {
        return step.getKind() == Kind.SELECT ? step.select().operand() : step.call().args().get(0);
    }

    // ========================================================================
    // visitCall - Function Calls and Operators
    // ========================================================================

    /**
     * Dispatches call expressions based on the function name.
     */
    private void visitCall(CelExpr expr) throws ConversionException {
        CelCall call = expr.call();
        String fun = call.function();

        switch (fun) {
            case CONDITIONAL -> visitCallConditional(expr);
            case LOGICAL_AND, LOGICAL_OR -> visitCallBinary(expr);
            case EQUALS, NOT_EQUALS -> visitCallEqualityOp(expr);
            case LESS, LESS_EQUALS, GREATER, GREATER_EQUALS -> visitCallComparisonOp(expr);
            case ADD -> visitCallAdd(expr);
            case SUBTRACT -> visitCallSubtract(expr);
            case MULTIPLY, DIVIDE, MODULO -> visitCallBinary(expr);
            case LOGICAL_NOT -> visitCallUnary(expr);
            case NEGATE -> visitCallNegate(expr);
            case INDEX -> visitCallIndex(expr);
            case IN, OLD_IN -> visitCallIn(expr);
            case NOT_STRICTLY_FALSE -> {
                // Unwrap @not_strictly_false - just visit the inner expression
                if (!call.args().isEmpty()) {
                    CelExpr arg = call.args().get(0);
                    if (wholeExpr == expr) {
                        wholeExpr = arg;
                    }
                    if (topExprs.contains(expr.id())) {
                        topExprs.add(arg.id());
                    }
                    if (notOperands.contains(expr.id())) {
                        notOperands.add(arg.id());
                    }
                    if (topNotOperands.contains(expr.id())) {
                        topNotOperands.add(arg.id());
                    }
                    visit(arg);
                }
            }
            default -> visitCallFunc(expr);
        }
    }

    // ========================================================================
    // visitCallBinary - Binary Operators
    // ========================================================================

    /**
     * Visits a binary operator call (AND, OR, arithmetic, comparison).
     * Handles parenthesization based on operator precedence.
     */
    private void visitCallBinary(CelExpr expr) throws ConversionException {
        CelCall call = expr.call();
        String fun = call.function();
        CelExpr lhs = call.args().get(0);
        CelExpr rhs = call.args().get(1);

        String sqlOp;
        switch (fun) {
            case LOGICAL_AND -> sqlOp = "AND";
            case LOGICAL_OR -> sqlOp = "OR";
            default -> {
                sqlOp = REVERSE_BINARY_OP_MAP.get(fun);
                if (sqlOp == null) {
                    throw new ConversionException(
                            ErrorMessages.INVALID_OPERATOR,
                            "unknown binary operator: " + fun);
                }
            }
        }

        if (MODULO.equals(fun) || (DIVIDE.equals(fun) && isIntDivision(expr, lhs, rhs))) {
            writeIntDivision(expr, lhs, rhs, MODULO.equals(fun));
            return;
        }

        if (LOGICAL_AND.equals(fun) || LOGICAL_OR.equals(fun)) {
            if (LOGICAL_AND.equals(fun)) {
                // A disjunction that a negation pushed down gives here is parenthesized.
                andOperands.add(lhs.id());
                andOperands.add(rhs.id());
            }
            if (topExprs.contains(expr.id())) {
                topExprs.add(lhs.id());
                topExprs.add(rhs.id());
            }
            visitPredicateOperand(expr, lhs);
            str.append(' ').append(sqlOp).append(' ');
            visitPredicateOperand(expr, rhs);
            return;
        }

        // Arithmetic: a JSON number is converted, as in a comparison
        boolean tight = MULTIPLY.equals(fun) || DIVIDE.equals(fun);
        visitNumericOperand(expr, lhs, rhs, tight);
        str.append(' ').append(sqlOp).append(' ');
        visitNumericOperand(expr, rhs, lhs, tight);
    }

    /**
     * Whether the {@code /} call {@code expr} divides ints: its checked type, or that of an
     * operand, is {@code int} or {@code uint}. CEL has no arithmetic between an int and a double,
     * so an int operand makes it integer division whatever the other's type (a {@code dyn} value).
     */
    private boolean isIntDivision(CelExpr expr, CelExpr lhs, CelExpr rhs) {
        return isIntegerType(getType(expr)) || isIntegerType(getType(lhs)) || isIntegerType(getType(rhs));
    }

    /**
     * Writes CEL's {@code /} between two ints, or {@code %}, in the dialect's form that truncates
     * toward zero (cel2sql-conformance SPEC.md, "Integer division"): an infix operator
     * ({@link Dialect#intDivisionOperator}, {@link Dialect#moduloOperator}), whose operands are
     * parenthesized as for {@code /}, or a function ({@link Dialect#writeIntDivision},
     * {@link Dialect#writeModulo}), whose operands are arguments. A divisor that is the literal 0
     * fails, as CEL does on every row; any divisor but an int literal is {@code NULLIF(d, 0)},
     * NULL where CEL fails. A JSON int in either operand, at any depth of its arithmetic, is cast
     * to the dialect's integer type ({@link #jsonIntCast}).
     */
    private void writeIntDivision(CelExpr expr, CelExpr lhs, CelExpr rhs, boolean modulo) throws ConversionException {
        Long divisor = intLiteralValue(rhs);
        if (divisor != null && divisor == 0) {
            throw new ConversionException(ErrorMessages.INVALID_ARGUMENTS,
                    "division by zero: the divisor of " + (modulo ? "%" : "/") + " is the literal 0");
        }
        boolean uint = containsJSONUint(lhs) || containsJSONUint(rhs);
        if (uint && !modulo && !dialect.supportsJSONUintDivision()) {
            throw unsupportedFeature("the division of a JSON uint is not supported by the "
                    + dialect.name() + " dialect, whose integer quotient of an exact type wraps around");
        }
        String op = modulo ? dialect.moduloOperator()
                : uint ? dialect.jsonUintDivisionOperator() : dialect.intDivisionOperator();
        boolean outer = jsonIntCast;
        boolean outerDivision = intDivisionOperand;
        jsonIntCast = true;
        intDivisionOperand = true;
        try {
            SqlWriter writeDivisor = divisor != null
                    ? (op != null ? () -> visitNumericOperand(expr, rhs, lhs, true)
                                  : () -> writeDivisionArgument(rhs, lhs))
                    : () -> {
                        str.append("NULLIF(");
                        writeDivisionArgument(rhs, lhs);
                        str.append(", 0)");
                    };
            if (op != null) {
                visitNumericOperand(expr, lhs, rhs, true);
                str.append(' ').append(op).append(' ');
                writeDivisor.write();
            } else if (modulo) {
                dialect.writeModulo(str, () -> writeDivisionArgument(lhs, rhs), writeDivisor);
            } else {
                dialect.writeIntDivision(str, () -> writeDivisionArgument(lhs, rhs), writeDivisor);
            }
        } finally {
            jsonIntCast = outer;
            intDivisionOperand = outerDivision;
        }
    }

    /** {@code "uint"} for an expression whose CEL type is {@code uint}, {@code "int"} otherwise. */
    private String integerTypeName(CelExpr expr) {
        CelType type = getType(expr);
        return type != null && type.kind() == CelKind.UINT ? TYPE_CONVERT_UINT : TYPE_CONVERT_INT;
    }

    /**
     * Whether {@code expr} is a timestamp accessor in the arithmetic of an operand of integer
     * division ({@link #intDivisionOperand}) on a dialect whose accessors are not integers
     * ({@link Dialect#accessorsAreIntegers}), or a duration accessor where the duration's total
     * is not ({@link Dialect#durationTotalIsInteger}): it is cast to the integer type, one term.
     */
    private boolean isCastAccessor(CelExpr expr) {
        if (!intDivisionOperand || expr.getKind() != Kind.CALL
                || !ACCESSORS.contains(expr.call().function()) || expr.call().target().isEmpty()) {
            return false;
        }
        // A duration accessor is a total (Dialect#writeDurationTotal), of its own type.
        return isDurationType(getType(expr.call().target().get()))
                ? !dialect.durationTotalIsInteger()
                : !dialect.accessorsAreIntegers();
    }

    /**
     * Writes an operand of integer {@code /} or {@code %} as a function argument
     * ({@code DIV(a, b)}, {@code MOD(a, b)}, {@code NULLIF(d, 0)}): a whole expression, without
     * parentheses of its own, a JSON value converted as in arithmetic.
     */
    private void writeDivisionArgument(CelExpr operand, CelExpr other) throws ConversionException {
        if ((jsonIntCast && isJSONInt(operand)) || isJSONUint(operand)) {
            valueDepth++;
            try {
                writeJSONIntValue(operand, () -> visit(operand));
            } finally {
                valueDepth--;
            }
            return;
        }
        if (isJSONFieldRequiringCast(operand, other)) {
            valueDepth++;
            try {
                dialect.writeJSONNumber(str, () -> visit(operand));
            } finally {
                valueDepth--;
            }
            return;
        }
        visitWhole(operand);
    }

    /** The value of {@code expr} if it is an int or uint literal, or unary minus of one; null otherwise. */
    private static Long intLiteralValue(CelExpr expr) {
        long sign = 1;
        CelExpr e = expr;
        if (e.getKind() == Kind.CALL && NEGATE.equals(e.call().function()) && e.call().args().size() == 1) {
            sign = -1;
            e = e.call().args().get(0);
        }
        if (e.getKind() != Kind.CONSTANT) {
            return null;
        }
        return switch (e.constant().getKind()) {
            case INT64_VALUE -> sign * e.constant().int64Value();
            case UINT64_VALUE -> sign * e.constant().uint64Value().longValue();
            default -> null;
        };
    }

    /**
     * Whether {@code expr} is a JSON value whose CEL type is {@code uint}, a value of a
     * {@code map<string, uint>} variable ({@link #isJSONInt}): it may exceed the largest signed
     * 64-bit integer, and is cast to an exact type wherever it is ({@link Dialect#writeJSONUint};
     * cel2sql-conformance SPEC.md, "JSON uints").
     */
    private boolean isJSONUint(CelExpr expr) {
        CelType type = getType(expr);
        return type != null && type.kind() == CelKind.UINT && isJSONInt(expr);
    }

    /** Memo of {@link #containsJSONUint}, by expression id, so that it is linear overall. */
    private final Map<Long, Boolean> jsonUintArithmetic = new HashMap<>();

    /**
     * Whether {@code expr} is a JSON uint ({@link #isJSONUint}) or {@code +}, {@code -} or
     * {@code *} of uints with one in an operand: a JSON uint keeps its exact type through that
     * arithmetic, so a division of it is the exact one (cel2sql-conformance SPEC.md, "JSON
     * uints", Through arithmetic).
     */
    private boolean containsJSONUint(CelExpr expr) {
        if (isJSONUint(expr)) return true;
        CelType type = getType(expr);
        if (type == null || type.kind() != CelKind.UINT || expr.getKind() != Kind.CALL) return false;
        String fun = expr.call().function();
        if (!ADD.equals(fun) && !SUBTRACT.equals(fun) && !MULTIPLY.equals(fun)) return false;
        Boolean known = jsonUintArithmetic.get(expr.id());
        if (known != null) return known;
        boolean found = false;
        for (CelExpr arg : expr.call().args()) {
            if (containsJSONUint(arg)) {
                found = true;
                break;
            }
        }
        jsonUintArithmetic.put(expr.id(), found);
        return found;
    }

    /**
     * Writes the JSON int {@code operand} where an integer is needed: a uint by
     * {@link Dialect#writeJSONUint}, an int by {@link Dialect#writeJSONInt}.
     */
    private void writeJSONIntValue(CelExpr operand, SqlWriter writeValue) throws ConversionException {
        if (isJSONUint(operand)) {
            dialect.writeJSONUint(str, writeValue);
        } else {
            dialect.writeJSONInt(str, writeValue, integerTypeName(operand));
        }
    }

    /**
     * Whether {@code expr} is a JSON value whose CEL type is {@code int} or {@code uint}, such as
     * a value of a {@code map<string, int>} variable: a field or string-keyed index of a JSON
     * value.
     */
    private boolean isJSONInt(CelExpr expr) {
        if (!isIntegerType(getType(expr))) {
            return false;
        }
        boolean access = (expr.getKind() == Kind.SELECT && !expr.select().testOnly())
                || (expr.getKind() == Kind.CALL && INDEX.equals(expr.call().function()));
        return access && shouldUseJSONPath(expr);
    }

    // ========================================================================
    // Equality Operators (==, !=) with IS NULL / IS TRUE / IS FALSE handling
    // ========================================================================

    /**
     * Handles equality/inequality with special cases for NULL, TRUE, FALSE.
     */
    private void visitCallEqualityOp(CelExpr expr) throws ConversionException {
        CelCall call = expr.call();
        String fun = call.function();
        CelExpr lhs = call.args().get(0);
        CelExpr rhs = call.args().get(1);
        boolean isEquals = EQUALS.equals(fun);
        checkDurationComparison(lhs, rhs);
        markTimestampComparisonOperands(lhs, rhs);

        // Handle NULL comparisons: IS NULL / IS NOT NULL
        if (isNullLiteral(rhs)) {
            visitComparisonOperand(expr, lhs, true);
            str.append(isEquals ? " IS NULL" : " IS NOT NULL");
            return;
        }
        if (isNullLiteral(lhs)) {
            visitComparisonOperand(expr, rhs, true);
            str.append(isEquals ? " IS NULL" : " IS NOT NULL");
            return;
        }

        // Two columns: a missing field on either side cannot be told from a value where the
        // dialect has no null-safe form for them (SPEC.md, "NULL columns"), wherever it is.
        if (!dialect.supportsTwoColumnEquality() && isColumn(lhs) && isColumn(rhs)) {
            throw unsupportedFeature("comparing two columns by == or != is not supported by the "
                    + dialect.name() + " dialect");
        }

        // Handle boolean comparisons: IS TRUE / IS NOT TRUE / IS FALSE / IS NOT FALSE
        boolean top = topExprs.contains(expr.id());
        if (isBoolLiteral(rhs) || isBoolLiteral(lhs)) {
            CelExpr operand = isBoolLiteral(rhs) ? lhs : rhs;
            boolean value = (isBoolLiteral(rhs) ? rhs : lhs).constant().booleanValue();
            if (isConditionExpression(operand) && (!isEquals || !top)) {
                // A condition that is not a column is NULL only where CEL fails, and so must the
                // comparison be: (e) != TRUE wherever it is, (e) = TRUE below the top (SPEC.md,
                // "Comparisons with true and false"). e is the whole of its parentheses.
                dialect.writeConditionBoolComparison(str, () -> visitWhole(operand), value, !isEquals);
                return;
            }
            dialect.writeBoolComparison(str, () -> visitComparisonOperand(expr, operand, true), value, !isEquals);
            return;
        }

        // == of a dyn JSON value away from the top, and its != everywhere, test for JSON null
        // first (SPEC.md, "Missing keys and JSON null"): CEL's null == "x" is false and
        // null != "x" true, where SQL gives NULL.
        boolean lhsDyn = isDynJSONValue(lhs);
        boolean rhsDyn = isDynJSONValue(rhs);
        if (lhsDyn || rhsDyn) {
            CelExpr other = lhsDyn ? rhs : lhs;
            if (lhsDyn == rhsDyn || isNullableColumn(other)) {
                // Two values that can be null: the nulls are compared before the values, wherever
                // the comparison is (SPEC.md, "Two values that can be null").
                writeTwoNullableEquality(expr, lhs, rhs, isEquals);
                return;
            }
            if (!isEquals || !top) {
                // Beside an operand that is never null but may fail, the null branch is taken
                // only where that operand is present ("Beside an operand that may fail").
                SqlWriter present = other.getKind() == Kind.CONSTANT ? null : () -> {
                    visitComparisonOperand(expr, other, false);
                    str.append(" IS NOT NULL");
                };
                writeJSONNullGuarded(lhsDyn ? lhs : rhs, !isEquals, present,
                        () -> writeEquality(expr, lhs, rhs, isEquals));
                return;
            }
        }

        // A column or an element of a list of scalars, whose NULL is CEL's null, compared with a
        // literal or another such value: != is null-safe wherever it is, and == below the top
        // (SPEC.md, "NULL columns"), where FALSE and NULL do not select the same rows. == of two
        // such values is null-safe at the top too, since CEL's null == null is true: two columns,
        // an element and a column, two elements (SPEC.md, "NULL columns").
        if (nullSafeOperands(lhs, rhs, !isEquals)) {
            SqlWriter writeLHS = () -> visitComparisonOperand(expr, lhs, true);
            SqlWriter writeRHS = () -> visitComparisonOperand(expr, rhs, false);
            boolean below = !isEquals || (dialect.nullSafeEqualsInConditionalOnly()
                    ? conditionalConditions.contains(expr.id())
                    : !top || (isNullableColumn(lhs) && isNullableColumn(rhs)));
            if (below) {
                // Beside an operand that CEL may reject, a lambda element's comparison is NULL
                // where that operand fails: CASE WHEN F(e) THEN x <=> e END (SPEC.md,
                // "Comprehensions on Spark").
                SqlWriter test = elementFailureTest(expr, lhs, rhs);
                if (test != null) {
                    failureTestsWritten++;
                    str.append("CASE WHEN ");
                    test.write();
                    str.append(" THEN ");
                }
                if (isEquals) {
                    dialect.writeNullSafeEquals(str, writeLHS, writeRHS);
                } else {
                    dialect.writeNullSafeNotEquals(str, writeLHS, writeRHS);
                }
                if (test != null) {
                    str.append(" END");
                }
                return;
            }
        }
        writeEquality(expr, lhs, rhs, isEquals);
    }

    /**
     * Writes {@code expr}, an operand of a comparison ({@link #valueDepth}), as a whole expression
     * ({@link #wholeExpr}): nothing precedes it inside the parentheses the dialect writes.
     */
    private void visitWhole(CelExpr expr) throws ConversionException {
        CelExpr outer = wholeExpr;
        wholeExpr = expr;
        valueDepth++;
        try {
            visit(expr);
        } finally {
            valueDepth--;
            wholeExpr = outer;
        }
    }

    /**
     * Whether {@code expr} is a condition that is not a column: a comparison, a logical operator,
     * a function or method of type {@code bool}, a comprehension or a conditional. It is NULL only
     * where CEL fails (SPEC.md, "Comparisons with true and false"). A boolean column, a JSON value
     * and an index are not.
     */
    private boolean isConditionExpression(CelExpr expr) {
        if (expr.getKind() == Kind.COMPREHENSION) {
            return true;
        }
        if (expr.getKind() == Kind.SELECT && expr.select().testOnly()) {
            // has() of a key of a JSON value takes its guarded form away from the top, NULL where
            // CEL fails (SPEC.md, "JSON key chains", "has() inside an expression").
            return isMapOrDyn(getType(expr.select().operand()));
        }
        return expr.getKind() == Kind.CALL && !INDEX.equals(expr.call().function()) && isBoolType(getType(expr));
    }

    /**
     * Whether {@code expr} is a value whose NULL is CEL's {@code null} (SPEC.md, "NULL columns"): a
     * column, that is a variable of the environment or a field of a row-typed variable
     * ({@code product.name}) that is not JSON, or the element of a comprehension over a list of
     * scalars (one whose elements are not JSON values, {@link #jsonElementVars}). Decided by the
     * CEL type first: a column has a scalar type, a row-typed variable a struct type; then by the
     * schema and the JSON variables, which make a field a JSON value.
     */
    private boolean isNullableColumn(CelExpr expr) {
        if (expr.getKind() == Kind.IDENT) {
            String name = expr.ident().name();
            if (iterVars.contains(name)) {
                if (isJSONElementVar(name)) {
                    return false;
                }
                CelType type = getType(expr);
                return type == null || type.kind() == CelKind.DYN || isScalarType(type);
            }
            return !jsonVariables.contains(name) && isScalarType(getType(expr)) && !isSchemaJSONColumn(name);
        }
        if (expr.getKind() != Kind.SELECT || expr.select().testOnly() || !isScalarType(getType(expr))) {
            return false;
        }
        if (shouldUseJSONPath(expr) || isSchemaJSONValue(expr)) {
            return false;
        }
        return isFieldOfRowVariable(expr);
    }

    /**
     * Whether {@code expr} is a column ({@link #isNullableColumn}) and not the element of a
     * comprehension: a variable of the environment or a field of a row-typed variable.
     */
    private boolean isColumn(CelExpr expr) {
        return isNullableColumn(expr)
                && !(expr.getKind() == Kind.IDENT && iterVars.contains(expr.ident().name()));
    }

    /**
     * Whether the select chain {@code expr} is a field of a row-typed variable: every operand down
     * to the root is of a struct type, and the root is a variable, not a comprehension's element
     * or a JSON variable.
     */
    private boolean isFieldOfRowVariable(CelExpr expr) {
        CelExpr cur = expr;
        while (cur.getKind() == Kind.SELECT) {
            CelExpr operand = cur.select().operand();
            CelType operandType = getType(operand);
            if (operandType == null || operandType.kind() != CelKind.STRUCT) {
                return false;
            }
            cur = operand;
        }
        return cur.getKind() == Kind.IDENT && !iterVars.contains(cur.ident().name())
                && !jsonVariables.contains(cur.ident().name());
    }

    /** Whether a schema declares a column {@code name} as JSON (a variable that is a JSON column). */
    private boolean isSchemaJSONColumn(String name) {
        if (schemas == null) {
            return false;
        }
        for (Schema schema : schemas.values()) {
            Optional<FieldSchema> field = schema.findField(name);
            if (field.isPresent()) {
                return field.get().isJSON() || field.get().isJSONB();
            }
        }
        return false;
    }

    /** Whether {@code type} is a scalar CEL type: a string, a number, bytes, a bool, a timestamp or a duration. */
    private static boolean isScalarType(CelType type) {
        if (type == null) {
            return false;
        }
        return switch (type.kind()) {
            case STRING, INT, UINT, DOUBLE, BYTES, BOOL, TIMESTAMP, DURATION -> true;
            default -> false;
        };
    }

    /**
     * Whether a comparison of {@code lhs} and {@code rhs} is written null-safe (SPEC.md, "NULL
     * columns"): one is a column or an element ({@link #isNullableColumn}) and the other a literal
     * other than {@code null} or a boolean, or another such value. On Spark a lambda element
     * ({@link #isLambdaElement}) compared with any expression but a {@code null} or boolean
     * literal is null-safe as well (SPEC.md, "Comprehensions on Spark"), for {@code ==} under the
     * null-safe rule and for {@code !=} ({@code ne}) in any lambda: {@code l = concat(...)} is
     * NULL on a NULL element, where CEL gives false.
     */
    private boolean nullSafeOperands(CelExpr lhs, CelExpr rhs, boolean ne) {
        boolean lhsColumn = isNullableColumn(lhs);
        boolean rhsColumn = isNullableColumn(rhs);
        if ((lhsColumn && (rhsColumn || isValueLiteral(rhs))) || (rhsColumn && isValueLiteral(lhs))) {
            return true;
        }
        return (isLambdaElement(lhs, ne) && !isNullLiteral(rhs) && !isBoolLiteral(rhs))
                || (isLambdaElement(rhs, ne) && !isNullLiteral(lhs) && !isBoolLiteral(lhs));
    }

    /**
     * Whether {@code expr} is an element compared null-safely with any expression on Spark: the
     * variable of a higher-order lambda around it ({@link #isLambdaVariable}), of a scalar or list
     * type, for {@code !=} ({@code ne}) wherever it is and for {@code ==} where the innermost
     * lambda being written is under the null-safe rule ({@link #lambdaBindings}): an
     * {@code exists()} away from the top, a {@code forall()}, or any lambda inside one.
     */
    private boolean isLambdaElement(CelExpr expr, boolean ne) {
        if (!isLambdaVariable(expr)) {
            return false;
        }
        return ne || lambdaBindings.peek().getValue();
    }

    /**
     * Whether {@code expr} is the variable of a higher-order lambda whose body is being written
     * ({@link #lambdaBindings}), an element of a list of scalars or of lists, not of objects whose
     * fields the comprehension reads ({@link #jsonElementVars}).
     */
    private boolean isLambdaVariable(CelExpr expr) {
        if (lambdaBindings.isEmpty() || expr.getKind() != Kind.IDENT) {
            return false;
        }
        String name = expr.ident().name();
        if (isJSONElementVar(name)) {
            return false;
        }
        for (Map.Entry<String, Boolean> binding : lambdaBindings) {
            if (binding.getKey().equals(name)) {
                return true;
            }
        }
        return false;
    }

    /**
     * The writer of the failure test {@code F(e)} of the operand {@code e} that a lambda element
     * ({@link #isLambdaVariable}) is compared with by {@code comparison} on Spark, or null where
     * {@code e} needs none or neither operand is such an element ({@link #failureTest}).
     */
    private SqlWriter elementFailureTest(CelExpr comparison, CelExpr lhs, CelExpr rhs) throws ConversionException {
        if (!dialect.writesComprehensionsAsHigherOrderFunctions()) {
            return null;
        }
        if (isLambdaVariable(lhs)) {
            return failureTest(comparison, rhs);
        }
        if (isLambdaVariable(rhs)) {
            return failureTest(comparison, lhs);
        }
        return null;
    }

    /**
     * The failure test {@code F(e)} of SPEC.md's "Comprehensions on Spark": a condition TRUE where
     * CEL evaluates {@code e} without error and NULL where it fails, read from the form of
     * {@code e}. Null for a literal, a variable of the environment or an element, or a field of a
     * row-typed variable ({@link #hasNoFailureTest}); for a conditional {@code c ? a : b},
     * {@code c IS NOT NULL} where neither branch has a test, otherwise
     * {@code CASE c WHEN TRUE THEN F(a) WHEN FALSE THEN F(b) END} with {@code TRUE} for a branch
     * that has none; for a field of a row that is a lambda element ({@link #isFieldOfRowElement}),
     * {@code r IS NOT NULL} of the row it is read from, as CEL fails on a field of a null row but a
     * NULL field of a row that is present is CEL's {@code null}; for anything else
     * {@code e IS NOT NULL}. {@code e} is written as an operand of
     * {@code comparison} is, its parameters bound again. Each conditional is read once.
     */
    private SqlWriter failureTest(CelExpr comparison, CelExpr e) {
        if (hasNoFailureTest(e)) {
            return null;
        }
        if (e.getKind() == Kind.CALL && CONDITIONAL.equals(e.call().function())) {
            CelExpr condition = e.call().args().get(0);
            SqlWriter testA = failureTest(comparison, e.call().args().get(1));
            SqlWriter testB = failureTest(comparison, e.call().args().get(2));
            SqlWriter writeCondition = () -> {
                conditionalConditions.add(condition.id());
                visitPredicate(condition);
            };
            return () -> {
                // The conditional counts one level toward the depth limit, as visiting it would.
                depth++;
                valueDepth++;
                try {
                    checkLimits();
                    if (testA == null && testB == null) {
                        boolean parens = !hasNoFailureTest(condition);
                        if (parens) {
                            str.append('(');
                        }
                        writeCondition.write();
                        if (parens) {
                            str.append(')');
                        }
                        str.append(" IS NOT NULL");
                        return;
                    }
                    str.append("CASE ");
                    writeCondition.write();
                    str.append(" WHEN TRUE THEN ");
                    if (testA == null) {
                        str.append("TRUE");
                    } else {
                        testA.write();
                    }
                    str.append(" WHEN FALSE THEN ");
                    if (testB == null) {
                        str.append("TRUE");
                    } else {
                        testB.write();
                    }
                    str.append(" END");
                } finally {
                    valueDepth--;
                    depth--;
                }
            };
        }
        if (e.getKind() == Kind.SELECT && !e.select().testOnly() && !shouldUseJSONPath(e)
                && isFieldOfRowElement(e)) {
            CelExpr row = e.select().operand();
            return () -> {
                visit(row);
                str.append(" IS NOT NULL");
            };
        }
        return () -> {
            visitComparisonOperand(comparison, e, false);
            str.append(" IS NOT NULL");
        };
    }

    /**
     * Whether {@code e} needs no failure test ({@link #failureTest}): it does not fail in CEL, and
     * its NULL is CEL's {@code null}. A literal (a parameter in the parameterized conversion), a
     * variable of the environment or an element, or a field of a row-typed variable
     * ({@code product.name}) that is not a step into JSON.
     */
    private boolean hasNoFailureTest(CelExpr e) {
        return switch (e.getKind()) {
            case CONSTANT, IDENT -> true;
            case SELECT -> !e.select().testOnly() && !shouldUseJSONPath(e)
                    && isFieldOfRowVariable(e);
            default -> false;
        };
    }

    /**
     * Whether the select chain {@code expr} is a field of a native row-typed lambda element: every
     * operand down to the root is of a struct type, and the root is a lambda variable
     * ({@link #isLambdaVariable}), not an element of JSON objects. Its NULL is CEL's {@code null}.
     */
    private boolean isFieldOfRowElement(CelExpr expr) {
        CelExpr cur = expr;
        while (cur.getKind() == Kind.SELECT) {
            CelExpr operand = cur.select().operand();
            CelType operandType = getType(operand);
            if (operandType == null || operandType.kind() != CelKind.STRUCT) {
                return false;
            }
            cur = operand;
        }
        return isLambdaVariable(cur);
    }

    /**
     * Writes the body of a higher-order function's lambda with {@code iterVar} bound
     * ({@link #lambdaBindings}) while it is written, and only then: the function's list is written
     * outside the binding. The body is under the null-safe rule where {@code nullSafe} says so (an
     * {@code exists()} away from the top, a {@code forall()}) or the lambda is inside one that is.
     */
    private SqlWriter lambdaBody(String iterVar, boolean nullSafe, SqlWriter body) {
        return () -> {
            boolean inherited = !lambdaBindings.isEmpty() && lambdaBindings.peek().getValue();
            lambdaBindings.push(Map.entry(iterVar, nullSafe || inherited));
            try {
                body.write();
            } finally {
                lambdaBindings.pop();
            }
        };
    }

    /** Whether {@code expr} is a literal other than {@code null} or a boolean. */
    private boolean isValueLiteral(CelExpr expr) {
        return expr.getKind() == Kind.CONSTANT && !isNullLiteral(expr) && !isBoolLiteral(expr);
    }

    /** {@code lhs = rhs} or {@code lhs != rhs}, a JSON number converted. */
    private void writeEquality(CelExpr expr, CelExpr lhs, CelExpr rhs, boolean isEquals) throws ConversionException {
        // Handle JSON field comparison with numeric cast
        if (isJSONFieldRequiringCast(lhs, rhs) || isJSONFieldRequiringCast(rhs, lhs)) {
            visitJSONComparisonWithCast(expr, lhs, rhs, isEquals ? "=" : "!=");
            return;
        }

        // Regular equality
        visitComparisonOperand(expr, lhs, true);
        str.append(isEquals ? " = " : " != ");
        visitComparisonOperand(expr, rhs, false);
    }

    /**
     * Whether {@code expr} is a value read from a JSON key whose CEL type is {@code dyn}: a field
     * of a JSON column or of an element of a JSON list, which may be JSON null. A value of a
     * {@code map<K,V>} variable has the type {@code V} and is not one.
     */
    private boolean isDynJSONValue(CelExpr expr) {
        CelType type = getType(expr);
        if (type == null || type.kind() != CelKind.DYN) {
            return false;
        }
        return isJSONFieldAccess(expr) || isDynJSONListElement(expr);
    }

    /**
     * Whether {@code expr} is an element, at an integer literal index, of a list held in JSON whose
     * type says nothing of its elements, read as a step of the path ({@link #writeJSONListElement}):
     * a {@code dyn} JSON variable or value ({@code slots[0]}) or a repeated JSON column. Such an
     * element may be JSON null (SPEC.md, "Missing keys and JSON null").
     */
    /**
     * Whether {@code expr} is {@code x[i]}, an element at a list index of a list held in JSON under
     * a JSON column or {@code dyn} variable: {@code tree.grid[0]}.
     */
    private boolean isJSONListElementRead(CelExpr expr) {
        if (expr.getKind() != Kind.CALL || !INDEX.equals(expr.call().function())
                || expr.call().args().size() != 2) {
            return false;
        }
        CelExpr operand = expr.call().args().get(0);
        // A string element (map<string, list<string>>) keeps the length of its text.
        CelType element = getType(expr);
        boolean listOrDyn = element == null || element.kind() == CelKind.DYN || isListType(element);
        return listOrDyn && isJSONListIndexOperand(expr.call().args().get(1)) && !isMapType(getType(operand))
                && (isJSONFieldAccess(operand) || isDynJSONVariable(operand));
    }

    private boolean isDynJSONListElement(CelExpr expr) {
        if (expr.getKind() != Kind.CALL || !INDEX.equals(expr.call().function())
                || expr.call().args().size() != 2) {
            return false;
        }
        CelExpr operand = expr.call().args().get(0);
        CelExpr index = expr.call().args().get(1);
        if (!isJSONListIndexOperand(index)) {
            return false;
        }
        CelType operandType = getType(operand);
        if (isListType(operandType)) {
            TableAndField tf = getTableAndFieldFromSelectChain(operand);
            FieldSchema fieldSchema = tf == null ? null : findFieldSchema(tf.table, tf.field);
            return fieldSchema != null && (fieldSchema.isJSON() || fieldSchema.isJSONB());
        }
        return !isMapType(operandType) && shouldUseJSONPath(operand);
    }

    /**
     * Writes {@code CASE WHEN <value is JSON null>[ AND e IS NOT NULL] THEN <ifNull> ELSE
     * <comparison> END} (SPEC.md, "Missing keys and JSON null") for the dyn JSON value
     * {@code value}. A missing key gives a NULL type, so the {@code ELSE}, and NULL, as CEL fails
     * there. {@code present}, where not null, writes {@code e IS NOT NULL} for the other operand,
     * one that is never null in CEL but may fail ("Beside an operand that may fail"). The test is
     * {@link Dialect#writeJSONNullTest}, which fails where the dialect has none (OpenSearch). The
     * comparison is not at the start of a condition ({@link #wholeExpr}).
     */
    private void writeJSONNullGuarded(CelExpr value, boolean ifNull, SqlWriter present, SqlWriter writeComparison)
            throws ConversionException {
        str.append("CASE WHEN ");
        writeDynNullTest(value, false);
        if (present != null) {
            // NULL where the key is missing: a predicate that can fail inside a Spark filter().
            failureTestsWritten++;
            str.append(" AND ");
            notAtStart(present);
            // The operand is written twice, so a chain of them doubles the output at each step:
            // the limit is checked as it grows, before the second copy.
            checkOutputLength();
        }
        str.append(ifNull ? " THEN TRUE ELSE " : " THEN FALSE ELSE ");
        notAtStart(writeComparison);
        str.append(" END");
    }

    /** Runs {@code writer} with no whole expression ({@link #wholeExpr}): something precedes it. */
    private void notAtStart(SqlWriter writer) throws ConversionException {
        CelExpr outer = wholeExpr;
        wholeExpr = null;
        try {
            writer.write();
        } finally {
            wholeExpr = outer;
        }
    }

    /**
     * Writes the JSON null test of the dyn JSON value {@code value} ({@link #isDynJSONValue}).
     * Where {@code valueTest}, it is the null test of a value beside another value that can be
     * null, NULL for a missing key on every dialect ({@link Dialect#writeJSONNullValueTest}).
     */
    private void writeDynNullTest(CelExpr value, boolean valueTest) throws ConversionException {
        // An index is a step of the path, as a key is.
        JSONRead read = jsonRead(value);
        JSONPath path = read.path();
        CelExpr root = read.root();
        if (path.readsNothing()) {
            // The JSON of a read through an index that reads nothing is NULL (SPEC.md, "JSON key
            // chains", "List indexes that read nothing").
            dialect.writeJSONNullTestOf(str, () -> str.append("NULL"), path.isJSONB());
            return;
        }
        withPathDepth(path.size(), () -> {
            if (valueTest) {
                dialect.writeJSONNullValueTest(str, () -> visit(root), path, path.isJSONB());
            } else {
                dialect.writeJSONNullTest(str, () -> visit(root), path, path.isJSONB());
            }
        });
    }

    /**
     * Writes the null test of {@code operand}, a value that can be null: the JSON null test of a
     * dyn JSON value ({@link #writeDynNullTest}), {@code c IS NULL} of a column.
     */
    private void writeNullTestOf(CelExpr comparison, CelExpr operand) throws ConversionException {
        if (isDynJSONValue(operand)) {
            writeDynNullTest(operand, true);
        } else {
            visitComparisonOperand(comparison, operand, false);
            str.append(" IS NULL");
        }
    }

    /**
     * Writes {@code ==} or {@code !=} of two values that can be null, one of them a dyn JSON value
     * (SPEC.md, "Missing keys and JSON null", "Two values that can be null"), wherever it is:
     * {@code CASE WHEN Na OR Nb THEN Na AND Nb ELSE a = b END} and
     * {@code CASE WHEN Na OR Nb THEN NOT (Na AND Nb) ELSE a != b END}. A missing key makes its
     * null test NULL, and so the result NULL, as CEL fails there. The {@code ELSE} compares with
     * the plain operators. Each operand is written three times.
     */
    private void writeTwoNullableEquality(CelExpr expr, CelExpr lhs, CelExpr rhs, boolean isEquals)
            throws ConversionException {
        // NULL where a key is missing: a predicate that can fail inside a Spark filter().
        failureTestsWritten++;
        str.append("CASE WHEN ");
        notAtStart(() -> {
            writeNullTestOf(expr, lhs);
            str.append(" OR ");
            writeNullTestOf(expr, rhs);
            str.append(isEquals ? " THEN " : " THEN NOT (");
            writeNullTestOf(expr, lhs);
            str.append(" AND ");
            writeNullTestOf(expr, rhs);
            str.append(isEquals ? " ELSE " : ") ELSE ");
            writeEquality(expr, lhs, rhs, isEquals);
        });
        str.append(" END");
    }

    /**
     * Handles comparison operators (<, <=, >, >=) with numeric cast for JSON fields.
     */
    private void visitCallComparisonOp(CelExpr expr) throws ConversionException {
        CelCall call = expr.call();
        String fun = call.function();
        CelExpr lhs = call.args().get(0);
        CelExpr rhs = call.args().get(1);
        String sqlOp = REVERSE_BINARY_OP_MAP.get(fun);
        checkDurationComparison(lhs, rhs);
        markTimestampComparisonOperands(lhs, rhs);

        // Handle JSON field comparison with numeric cast
        if (isJSONFieldRequiringCast(lhs, rhs) || isJSONFieldRequiringCast(rhs, lhs)) {
            visitJSONComparisonWithCast(expr, lhs, rhs, sqlOp);
            return;
        }

        visitComparisonOperand(expr, lhs, true);
        str.append(' ').append(sqlOp).append(' ');
        visitComparisonOperand(expr, rhs, false);
    }

    /**
     * Fails where the dialect has no duration value ({@link Dialect#supportsDurationValues}) and
     * {@code lhs} or {@code rhs} is a duration: a duration outside timestamp arithmetic, such as
     * either side of {@code duration("10s") > duration("9s")} or {@code updated_at - created_at}
     * (cel2sql-conformance SPEC.md, "Durations outside timestamp arithmetic").
     */
    private void checkDurationComparison(CelExpr lhs, CelExpr rhs) throws ConversionException {
        if (!dialect.supportsDurationValues()
                && (isDurationType(getType(lhs)) || isDurationType(getType(rhs)))) {
            throw unsupportedFeature("a duration outside timestamp arithmetic is not supported by the "
                    + dialect.name() + " dialect, which has no interval value that compares by length");
        }
    }

    /**
     * Checks if a JSON field access is a number: its CEL type is numeric (a value of a
     * {@code map<string,int>} variable), or it meets a number (cel2sql-conformance SPEC.md,
     * "JSON numbers").
     */
    private boolean isJSONFieldRequiringCast(CelExpr field, CelExpr other) {
        if (!shouldUseJSONPath(field)) return false;
        return isNumericType(getType(field)) || isNumericType(getType(other));
    }

    /**
     * Writes a JSON comparison, each JSON number side converted by {@link Dialect#writeJSONNumber}.
     */
    private void visitJSONComparisonWithCast(CelExpr parent, CelExpr lhs, CelExpr rhs, String op) throws ConversionException {
        visitNumericOperand(parent, lhs, rhs, false);
        str.append(' ').append(op).append(' ');
        visitNumericOperand(parent, rhs, lhs, false);
    }

    /**
     * Writes an operand of a comparison or of arithmetic, converted by
     * {@link Dialect#writeJSONNumber} when it is a JSON number ({@link #isJSONFieldRequiringCast}).
     * {@code tight} is true for an operand of {@code *}, {@code /} or {@code %}, where the
     * converted number is parenthesized: the form may be a sum, {@code (x->>'$.k') + 0} on MySQL.
     */
    private void visitNumericOperand(CelExpr parent, CelExpr operand, CelExpr other, boolean tight)
            throws ConversionException {
        valueDepth++;
        try {
            writeNumericOperand(parent, operand, other, tight);
        } finally {
            valueDepth--;
        }
    }

    private void writeNumericOperand(CelExpr parent, CelExpr operand, CelExpr other, boolean tight)
            throws ConversionException {
        if (isJSONUint(operand)) {
            // A JSON uint is cast to an exact type wherever it is, one term (SPEC.md, "JSON uints").
            dialect.writeJSONUint(str, () -> visitMaybeNested(parent, operand));
            return;
        }
        if (jsonIntCast && isJSONInt(operand)) {
            // In integer division or timestamp(): the dialect's integer type, one term
            // (CAST(x->>'k' AS BIGINT) / 2) unless the dialect says otherwise.
            boolean parens = tight && !dialect.jsonIntIsOneTerm();
            if (parens) {
                str.append('(');
            }
            writeJSONIntValue(operand, () -> visitMaybeNested(parent, operand));
            if (parens) {
                str.append(')');
            }
            return;
        }
        if (!isJSONFieldRequiringCast(operand, other)) {
            visitMaybeNested(parent, operand);
            return;
        }
        if (tight) {
            str.append('(');
        }
        dialect.writeJSONNumber(str, () -> visitMaybeNested(parent, operand));
        if (tight) {
            str.append(')');
        }
    }

    // ========================================================================
    // Add operator (handles string concat and timestamp arithmetic)
    // ========================================================================

    /**
     * Handles the + operator. Dispatches to string concat, timestamp arithmetic, or regular add.
     */
    private void visitCallAdd(CelExpr expr) throws ConversionException {
        CelCall call = expr.call();
        CelExpr lhs = call.args().get(0);
        CelExpr rhs = call.args().get(1);

        CelType lhsType = getType(lhs);
        CelType rhsType = getType(rhs);

        // String concatenation. A dyn operand, such as the element of a list read from JSON,
        // plus a string checks as a string: the call's own type says so.
        if ((isStringType(lhsType) && isStringType(rhsType)) || isStringType(getType(expr))) {
            dialect.writeStringConcat(str,
                    () -> visitConcatOperand(expr, lhs, true),
                    () -> visitConcatOperand(expr, rhs, false));
            return;
        }

        checkDurationArithmetic(lhsType, rhsType);

        // Timestamp + duration
        if (isTimestampType(lhsType) && isDurationType(rhsType)) {
            callTimestampOperation(expr, lhs, rhs, "+");
            return;
        }

        // SQL date or time + interval
        if (SqlTypes.dateTimeTypeName(lhsType) != null && SqlTypes.isInterval(rhsType)) {
            callDateIntervalOperation(expr, lhs, rhs, "+");
            return;
        }

        // CEL timestamp + interval (SPEC.md, "The sql-datetime environment")
        if (isTimestampType(lhsType) && SqlTypes.isInterval(rhsType)) {
            callTimestampIntervalOperation(expr, lhs, rhs, "+");
            return;
        }

        // Duration + timestamp, written timestamp + duration: each operand is grouped by the
        // side it is written on.
        if (isDurationType(lhsType) && isTimestampType(rhsType)) {
            writeTimestampMoves(expr, () -> visitMaybeNested(expr, rhs, false), lhs, "+");
            return;
        }

        // List concatenation
        if (isListType(lhsType) && isListType(rhsType)) {
            writeListConcat(expr, lhs, rhs);
            return;
        }
        // A list and a JSON list whose type says nothing of its elements (a dyn JSON variable or
        // a dyn value under a JSON column): a concatenation, refused where the dialect converts a
        // JSON list to a native array, which needs an element type (SPEC.md, "JSON lists").
        if ((isListType(lhsType) && isUntypedJSONList(rhs)) || (isListType(rhsType) && isUntypedJSONList(lhs))) {
            if (dialect.jsonArrayInConcatIsText()) {
                throw unsupportedFeature("a concatenation with a JSON list whose elements have no declared type "
                        + "is not supported by the " + dialect.name() + " dialect");
            }
            writeListConcat(expr, lhs, rhs);
            return;
        }

        // Regular arithmetic addition
        visitCallBinary(expr);
    }

    /**
     * Writes the list concatenation {@code lhs + rhs} (SPEC.md, "NULL lists in a concatenation").
     * An empty literal operand is left out, {@code l + []} being {@code l}. Where
     * {@link Dialect#concatenationTakesNullAsEmpty} (PostgreSQL, whose {@code ||} takes a NULL
     * array as an empty one) it is {@code CASE WHEN T(a) AND T(b) THEN a || b END}, {@code T} the
     * NULL test of {@link #nullTest}, unless neither operand has one or a guarded concatenation
     * around it tests its operands already ({@link #guardedConcatOperands}).
     */
    private void writeListConcat(CelExpr expr, CelExpr lhs, CelExpr rhs) throws ConversionException {
        if (isEmptyListLiteral(rhs)) {
            visitMaybeNested(expr, lhs);
            return;
        }
        if (isEmptyListLiteral(lhs)) {
            visitMaybeNested(expr, rhs);
            return;
        }
        SqlWriter test = dialect.concatenationTakesNullAsEmpty() && !guardedConcatOperands.contains(expr.id())
                ? nullTest(expr) : null;
        SqlWriter writeConcat = () -> dialect.writeListConcat(str,
                () -> visitListConcatOperand(expr, lhs),
                () -> visitListConcatOperand(expr, rhs));
        if (test == null) {
            writeConcat.write();
            return;
        }
        // The operands' own concatenations are covered by this test.
        for (CelExpr operand : List.of(lhs, rhs)) {
            if (operand.getKind() == Kind.CALL && ADD.equals(operand.call().function())) {
                guardedConcatOperands.add(operand.id());
            }
        }
        str.append("CASE WHEN ");
        test.write();
        str.append(" THEN ");
        writeConcat.write();
        str.append(" END");
    }

    /**
     * {@code expr} with every empty literal operand of list concatenation left out, as
     * {@link #writeListConcat} leaves it out: {@code l + []} is {@code l}, {@code [] + []} is
     * {@code []}.
     */
    private CelExpr withoutEmptyListOperands(CelExpr expr) {
        CelExpr cur = expr;
        while (cur.getKind() == Kind.CALL && ADD.equals(cur.call().function()) && isListType(getType(cur))) {
            if (isEmptyListLiteral(cur.call().args().get(1))) {
                cur = cur.call().args().get(0);
            } else if (isEmptyListLiteral(cur.call().args().get(0))) {
                cur = cur.call().args().get(1);
            } else {
                break;
            }
        }
        return cur;
    }

    /** Whether {@code expr} is the empty list literal {@code []}. */
    private static boolean isEmptyListLiteral(CelExpr expr) {
        return expr.getKind() == Kind.LIST && expr.list().elements().isEmpty();
    }

    /**
     * Writes an operand of list concatenation. Where {@link Dialect#guardsConcatenationAggregates}
     * (MySQL, DuckDB), a {@code map()} or {@code filter()} operand, or such a branch of a
     * conditional operand, is guarded in place, {@code CASE WHEN T(r) THEN <form> END}, {@code r}
     * its source list, as its subquery over a NULL list gives an empty list; where
     * {@link Dialect#emptyListAggregateIsNull} (MySQL's {@code JSON_ARRAYAGG}) its form is
     * {@code COALESCE(<result>, JSON_ARRAY())}, so that an empty result is {@code []}. Where
     * {@link Dialect#listConcatIsFunction} (MySQL's {@code JSON_MERGE_PRESERVE}) an operand is an
     * argument, written without parentheses of its own.
     */
    private void visitListConcatOperand(CelExpr concat, CelExpr operand) throws ConversionException {
        // An empty literal operand is left out before the operand is classified:
        // (l.filter(...) + []) + r is guarded as l.filter(...) + r is.
        CelExpr kept = withoutEmptyListOperands(operand);
        if (dialect.guardsConcatenationAggregates() && containsAggregateBranch(kept)) {
            writeGuardedConcatOperand(kept);
            return;
        }
        if (isJSONArrayValue(kept)) {
            // A list held in JSON is the dialect's native list of its elements (PostgreSQL has no
            // jsonb || text[]); the concatenation's NULL test guards it. Those elements are text:
            // a list of numbers would be text[] || integer[], so it is refused where the dialect
            // converts the list.
            String typed = typedJSONArrayElement(kept);
            if (typed != null) {
                // A JSON list of numbers is a native array of its type (SPEC.md, "JSON lists").
                if (repeatedJSONColumnElementType(kept) != null) {
                    // A column is one operand already, with no JSON operator to group.
                    dialect.writeTypedJSONArray(str, () -> visitJSONArray(kept), isJSONBValue(kept), typed);
                } else {
                    dialect.writeTypedJSONArrayInConcat(str, () -> visitJSONArray(kept), isJSONBValue(kept), typed);
                }
                return;
            }
            if (dialect.jsonArrayInConcatIsText() && "".equals(repeatedJSONColumnElementType(kept))) {
                // A repeated JSON column whose schema gives no element type has no type for a
                // native array, as a dyn JSON list has none (SPEC.md, "JSON lists").
                throw unsupportedFeature("a concatenation with a JSON list whose elements have no declared type "
                        + "is not supported by the " + dialect.name() + " dialect");
            }
            if (dialect.jsonArrayInConcatIsText() && getType(kept) instanceof ListType listType
                    && listType.elemType().kind() != CelKind.STRING && listType.elemType().kind() != CelKind.DYN) {
                throw unsupportedFeature("a concatenation with a list of " + listType.elemType().name()
                        + " held in JSON is not supported by the " + dialect.name()
                        + " dialect, which reads its elements as text");
            }
            dialect.writeJSONArrayInConcat(str, () -> visitJSONArray(kept), isJSONBValue(kept));
            return;
        }
        if (dialect.listConcatIsFunction()) {
            visitWhole(operand);
        } else {
            visitMaybeNested(concat, operand);
        }
    }

    /**
     * The native element type, {@code BIGINT} or {@code DOUBLE}, of a list held in JSON whose
     * declared element type is a number ({@code map<string,list<int>>}), where the dialect reads
     * such a list as a native array ({@link Dialect#supportsTypedJSONArrays}); else null.
     */
    private String typedJSONArrayElement(CelExpr list) {
        if (!dialect.supportsTypedJSONArrays() || !isJSONArrayValue(list)
                || !(getType(list) instanceof ListType listType)) {
            return null;
        }
        return switch (listType.elemType().kind()) {
            case INT -> "BIGINT";
            case DOUBLE -> "DOUBLE";
            case DYN -> {
                // A repeated JSON column whose schema declares a numeric element type
                // (element_type: bigint) is read as a native array of that type too.
                String declared = repeatedJSONColumnElementType(list);
                yield declared == null ? null : switch (declared) {
                    case "bigint", "int", "integer", "int8", "int64" -> "BIGINT";
                    case "double precision", "double", "float8", "float64" -> "DOUBLE";
                    default -> null;
                };
            }
            default -> null;
        };
    }

    /**
     * The declared element type of the repeated JSON column {@code expr} reads directly
     * ({@code product.codes}), lower case and without a parenthesized argument, {@code ""} where
     * the schema gives none ({@code product.keywords}); null for anything else.
     */
    private String repeatedJSONColumnElementType(CelExpr expr) {
        if (expr.getKind() != Kind.SELECT || expr.select().testOnly()
                || expr.select().operand().getKind() != Kind.IDENT
                || iterVars.contains(expr.select().operand().ident().name())) {
            return null;
        }
        FieldSchema fieldSchema = findFieldSchema(expr.select().operand().ident().name(), expr.select().field());
        if (fieldSchema == null || !fieldSchema.repeated() || !fieldSchema.isJSON()) {
            return null;
        }
        return fieldSchema.elementType().replaceAll("\\s*\\(.*\\)\\s*$", "").strip()
                .toLowerCase(java.util.Locale.ROOT);
    }

    /**
     * Whether {@code written}, its empty literal operands left out ({@link #withoutEmptyListOperands}),
     * is a {@code map()}/{@code filter()}, or a conditional with one as a branch.
     */
    private boolean containsAggregateBranch(CelExpr written) {
        CelExpr operand = withoutEmptyListOperands(written);
        if (operand.getKind() == Kind.COMPREHENSION) {
            return true;
        }
        return operand.getKind() == Kind.CALL && CONDITIONAL.equals(operand.call().function())
                && (containsAggregateBranch(operand.call().args().get(1))
                    || containsAggregateBranch(operand.call().args().get(2)));
    }

    /**
     * Writes a concatenation operand that {@link #containsAggregateBranch}: a comprehension guarded
     * in place (and coalesced), or a conditional, in parentheses unless the concatenation is a
     * function, whose branches are written so. The conditional counts one level toward the depth
     * limit, as visiting it would.
     */
    private void writeGuardedConcatOperand(CelExpr written) throws ConversionException {
        // A branch's empty literal operands are left out, as the operand's are.
        CelExpr operand = withoutEmptyListOperands(written);
        if (operand.getKind() == Kind.COMPREHENSION) {
            CelExpr source = comprehensionSourceList(operand);
            SqlWriter test = source == null ? null : nullTest(source);
            if (test != null) {
                str.append("CASE WHEN ");
                test.write();
                str.append(" THEN ");
            }
            if (dialect.emptyListAggregateIsNull()) {
                str.append("COALESCE(");
                visit(operand);
                str.append(", ");
                dialect.writeArrayLiteralOpen(str);
                dialect.writeArrayLiteralClose(str);
                str.append(')');
            } else {
                visit(operand);
            }
            if (test != null) {
                str.append(" END");
            }
            return;
        }
        if (operand.getKind() != Kind.CALL || !CONDITIONAL.equals(operand.call().function())) {
            visitWhole(operand);
            return;
        }
        CelCall call = operand.call();
        CelExpr condition = call.args().get(0);
        boolean parens = !dialect.listConcatIsFunction();
        depth++;
        valueDepth++;
        try {
            checkLimits();
            if (parens) {
                str.append('(');
            }
            conditionalConditions.add(condition.id());
            str.append("CASE ");
            visitPredicate(condition);
            str.append(" WHEN TRUE THEN ");
            writeGuardedConcatOperand(call.args().get(1));
            str.append(" WHEN FALSE THEN ");
            writeGuardedConcatOperand(call.args().get(2));
            str.append(" END");
            if (parens) {
                str.append(')');
            }
        } finally {
            valueDepth--;
            depth--;
        }
    }

    /**
     * The NULL test {@code T(l)} of the list {@code l}, a condition TRUE where {@code l} is not
     * NULL in CEL and NULL or FALSE where it is, or null where {@code l} has none (SPEC.md, "NULL
     * lists in a concatenation"): none for a literal; {@code <l> IS NOT NULL} for a list that may
     * be NULL as its comprehension reads it ({@link #isNullableSizeSource}: a list column where the
     * dialect stores NULL lists, a repeated field of a row-typed variable, a list read from a JSON
     * key, a split); {@code T(r)} for {@code map()} or {@code filter()} of {@code r};
     * {@code T(a) AND T(b)} for {@code a + b}, leaving out an operand with none; for
     * {@code c ? a : b}, {@code c IS NOT NULL} when neither branch has a test, otherwise
     * {@code CASE c WHEN TRUE THEN T(a) WHEN FALSE THEN T(b) END} with {@code TRUE} for a branch
     * that has none. Each node is read once, so the test is linear in the list's size; a
     * conditional counts one level toward the depth limit when written.
     */
    private SqlWriter nullTest(CelExpr list) {
        if (list.getKind() == Kind.LIST) {
            return null;
        }
        if (list.getKind() == Kind.COMPREHENSION) {
            CelExpr source = comprehensionSourceList(list);
            return source == null ? null : nullTest(source);
        }
        if (list.getKind() == Kind.CALL && ADD.equals(list.call().function())
                && isListType(getType(list))) {
            SqlWriter a = nullTest(list.call().args().get(0));
            SqlWriter b = nullTest(list.call().args().get(1));
            if (a == null || b == null) {
                return a == null ? b : a;
            }
            return () -> {
                a.write();
                str.append(" AND ");
                b.write();
            };
        }
        if (list.getKind() == Kind.CALL && CONDITIONAL.equals(list.call().function())) {
            CelExpr condition = list.call().args().get(0);
            SqlWriter a = nullTest(list.call().args().get(1));
            SqlWriter b = nullTest(list.call().args().get(2));
            return () -> {
                depth++;
                valueDepth++;
                try {
                    checkLimits();
                    conditionalConditions.add(condition.id());
                    if (a == null && b == null) {
                        boolean parens = !hasNoFailureTest(condition);
                        if (parens) {
                            str.append('(');
                        }
                        visitPredicate(condition);
                        if (parens) {
                            str.append(')');
                        }
                        str.append(" IS NOT NULL");
                        return;
                    }
                    str.append("CASE ");
                    visitPredicate(condition);
                    str.append(" WHEN TRUE THEN ");
                    if (a == null) {
                        str.append("TRUE");
                    } else {
                        a.write();
                    }
                    str.append(" WHEN FALSE THEN ");
                    if (b == null) {
                        str.append("TRUE");
                    } else {
                        b.write();
                    }
                    str.append(" END");
                } finally {
                    valueDepth--;
                    depth--;
                }
            };
        }
        if (isNullableSizeSource(list)) {
            return () -> writeNullableListGuard(list);
        }
        return null;
    }

    /**
     * Handles the - operator. Dispatches to timestamp arithmetic or regular subtract.
     */
    private void visitCallSubtract(CelExpr expr) throws ConversionException {
        CelCall call = expr.call();
        CelExpr lhs = call.args().get(0);
        CelExpr rhs = call.args().get(1);

        CelType lhsType = getType(lhs);
        CelType rhsType = getType(rhs);

        checkDurationArithmetic(lhsType, rhsType);

        // Timestamp - duration
        if (isTimestampType(lhsType) && isDurationType(rhsType)) {
            callTimestampOperation(expr, lhs, rhs, "-");
            return;
        }

        // SQL date or time - interval
        if (SqlTypes.dateTimeTypeName(lhsType) != null && SqlTypes.isInterval(rhsType)) {
            callDateIntervalOperation(expr, lhs, rhs, "-");
            return;
        }

        // CEL timestamp - interval (SPEC.md, "The sql-datetime environment")
        if (isTimestampType(lhsType) && SqlTypes.isInterval(rhsType)) {
            callTimestampIntervalOperation(expr, lhs, rhs, "-");
            return;
        }

        // Timestamp - timestamp is a duration, an interval where the dialect has one
        // (cel2sql-conformance SPEC.md, "Durations outside timestamp arithmetic").
        if (isTimestampType(lhsType) && isTimestampType(rhsType) && !dialect.supportsDurationValues()) {
            throw unsupportedFeature("the difference of two timestamps is not supported by the "
                    + dialect.name() + " dialect, which has no interval value");
        }

        // Regular arithmetic subtraction
        visitCallBinary(expr);
    }

    // ========================================================================
    // Conditional (ternary) operator
    // ========================================================================

    /**
     * Converts CEL ternary {@code c ? a : b} to SQL {@code CASE c WHEN TRUE THEN a WHEN FALSE THEN b END}
     * (cel2sql-conformance SPEC.md, "Conditionals"). CEL fails where {@code c} fails or is null,
     * and the simple {@code CASE} is NULL there, where {@code CASE WHEN c THEN a ELSE b END} would
     * take the {@code ELSE}. {@code c} is written once, as a condition below the top: neither at
     * the top ({@link #topExprs}) nor a whole expression ({@link #wholeExpr}).
     */
    private void visitCallConditional(CelExpr expr) throws ConversionException {
        CelCall call = expr.call();
        CelExpr condition = call.args().get(0);
        CelExpr trueExpr = call.args().get(1);
        CelExpr falseExpr = call.args().get(2);

        valueDepth++;
        try {
            conditionalConditions.add(condition.id());
            str.append("CASE ");
            visitPredicate(condition);
            str.append(" WHEN TRUE THEN ");
            visitConditionalBranch(trueExpr, falseExpr);
            str.append(" WHEN FALSE THEN ");
            visitConditionalBranch(falseExpr, trueExpr);
            str.append(" END");
        } finally {
            valueDepth--;
        }
    }

    /**
     * Writes a branch of a conditional. An integer literal next to a branch that is not one goes
     * through {@link Dialect#writeConditionalIntLiteral} ({@code CAST(n AS LONG)} on OpenSearch;
     * SPEC.md, "Conditionals").
     */
    private void visitConditionalBranch(CelExpr branch, CelExpr other) throws ConversionException {
        if (jsonIntCast && isJSONInt(branch)) {
            // A branch in integer division or timestamp(): the dialect's integer type.
            writeJSONIntValue(branch, () -> visit(branch));
            return;
        }
        if (isIntLiteral(branch) && !isIntLiteral(other)) {
            dialect.writeConditionalIntLiteral(str, () -> visit(branch));
            return;
        }
        if (isEmptyListLiteral(branch) && !isEmptyListLiteral(other)) {
            // Typed by the other branch: '{}' on PostgreSQL, [] elsewhere (SPEC.md, "NULL lists
            // in a concatenation").
            dialect.writeEmptyBranchArray(str);
            return;
        }
        visit(branch);
    }

    /** Whether {@code expr} is an int or uint literal. */
    private static boolean isIntLiteral(CelExpr expr) {
        return expr.getKind() == Kind.CONSTANT
                && (expr.constant().getKind() == CelConstant.Kind.INT64_VALUE
                    || expr.constant().getKind() == CelConstant.Kind.UINT64_VALUE);
    }

    // ========================================================================
    // Unary Operators
    // ========================================================================

    /**
     * Converts CEL logical not {@code !x} to SQL {@code NOT x}.
     */
    private void visitCallUnary(CelExpr expr) throws ConversionException {
        CelCall call = expr.call();
        CelExpr arg = call.args().get(0);
        if (dialect.pushesNegationDown()) {
            visitNegated(arg, andOperands.contains(expr.id()));
            return;
        }
        notOperands.add(arg.id());
        if (topExprs.contains(expr.id())) {
            topNotOperands.add(arg.id());
        }
        str.append("NOT ");
        if (isJSONObjectMembershipCall(arg)) {
            // One function call, map_contains_key(...) on Spark: no parentheses.
            visit(arg);
            return;
        }
        visitPredicateOperand(expr, arg);
    }

    /**
     * Whether {@code expr} is membership in a map held in JSON that the dialect writes as one
     * function call ({@link Dialect#writesJSONObjectMembershipAsCall}).
     */
    private boolean isJSONObjectMembershipCall(CelExpr expr) {
        if (expr.getKind() != Kind.CALL || !dialect.writesJSONObjectMembershipAsCall()) {
            return false;
        }
        CelCall call = expr.call();
        return (IN.equals(call.function()) || OLD_IN.equals(call.function())) && call.args().size() == 2
                && isJSONMapValue(call.args().get(1)) && !hasIndexStep(call.args().get(1));
    }

    /** Whether the JSON path of {@code expr} has an index step (a call), by the AST. */
    private boolean hasIndexStep(CelExpr expr) {
        CelExpr e = expr;
        for (int n = 0; isJSONPathStep(e) && n <= maxDepth; n++) {
            if (e.getKind() == Kind.CALL) {
                return true;
            }
            e = jsonPathStepOperand(e);
        }
        return false;
    }

    /**
     * Converts CEL negation {@code -x} to SQL by {@link Dialect#writeUnaryMinus}: {@code -x}, or
     * {@code 0 - x} on OpenSearch. A negative number literal is a constant, never a negation.
     */
    private void visitCallNegate(CelExpr expr) throws ConversionException {
        CelCall call = expr.call();
        CelExpr arg = call.args().get(0);
        dialect.writeUnaryMinus(str, () -> visitMaybeNested(expr, arg));
    }

    // ========================================================================
    // Negation pushed down to the leaves (Dialect.pushesNegationDown)
    // ========================================================================

    /** The operator of the negation of each comparison. */
    private static final Map<String, String> INVERSE_COMPARISONS = Map.of(
            EQUALS, NOT_EQUALS, NOT_EQUALS, EQUALS,
            LESS, GREATER_EQUALS, GREATER_EQUALS, LESS,
            GREATER, LESS_EQUALS, LESS_EQUALS, GREATER);

    /** The operator of each comparison with its operands swapped. */
    private static final Map<String, String> MIRRORED_COMPARISONS = Map.of(
            EQUALS, EQUALS, LESS, GREATER, GREATER, LESS, LESS_EQUALS, GREATER_EQUALS,
            GREATER_EQUALS, LESS_EQUALS);

    private static ConversionException unsupportedFeature(String details) {
        return ConversionException.of("Unsupported dialect feature", details);
    }

    /**
     * Writes the negation of the predicate {@code expr} where the dialect
     * {@link Dialect#pushesNegationDown}: De Morgan's laws for {@code AND} and {@code OR}, the
     * inverse operator for a comparison, and the negated form of the other leaves it knows
     * (cel2sql-conformance SPEC.md, "OpenSearch", "Negation"). {@code inAnd} is true when the
     * result is an operand of {@code AND}, where a disjunction is put in parentheses. Anything
     * else fails with "Unsupported dialect feature".
     */
    private void visitNegated(CelExpr expr, boolean inAnd) throws ConversionException {
        depth++;
        try {
            if (depth > maxDepth) {
                throw new ConversionException(ErrorMessages.CONVERSION_FAILED,
                        "maximum recursion depth " + maxDepth + " exceeded");
            }
            writeNegated(expr, inAnd);
        } finally {
            depth--;
        }
    }

    private void writeNegated(CelExpr expr, boolean inAnd) throws ConversionException {
        if (isJSONValueInEmptyList(expr)) {
            // !(x in []) fails in CEL only where x is missing: x IS NOT NULL. A dyn value may be
            // JSON null, which no test of the field tells from a missing key (SPEC.md, "Missing
            // keys and JSON null").
            CelExpr elem = expr.call().args().get(0);
            checkEmptyListNames(expr.call().args().get(1));
            if (isDynJSONValue(elem)) {
                throw unsupportedFeature("the " + dialect.name() + " dialect cannot tell a JSON null from a "
                        + "missing key");
            }
            visitInElement(expr, elem);
            str.append(" IS NOT NULL");
            return;
        }
        Boolean constant = constantCondition(expr);
        if (constant != null) {
            // A constant condition is negated as the other constant.
            checkConstantNames(expr);
            dialect.writeConstantCondition(str, !constant);
            return;
        }
        if (isBooleanField(expr)) {
            dialect.writeBoolComparison(str, () -> visit(expr), false, false);
            return;
        }
        if (expr.getKind() == Kind.COMPREHENSION) {
            visitComprehension(expr, true);
            return;
        }
        if (expr.getKind() == Kind.CALL) {
            CelCall call = expr.call();
            String fun = call.function();
            switch (fun) {
                case NOT_STRICTLY_FALSE -> {
                    writeNegated(call.args().get(0), inAnd);
                    return;
                }
                case LOGICAL_NOT -> {
                    // NOT NOT a is a.
                    CelExpr operand = call.args().get(0);
                    boolean parens = inAnd && operand.getKind() == Kind.CALL
                            && LOGICAL_OR.equals(operand.call().function());
                    if (parens) {
                        str.append('(');
                    }
                    visitPredicate(operand);
                    if (parens) {
                        str.append(')');
                    }
                    return;
                }
                case LOGICAL_AND -> {
                    // NOT (a AND b) is NOT a OR NOT b.
                    if (inAnd) {
                        str.append('(');
                    }
                    visitNegated(call.args().get(0), false);
                    str.append(" OR ");
                    visitNegated(call.args().get(1), false);
                    if (inAnd) {
                        str.append(')');
                    }
                    return;
                }
                case LOGICAL_OR -> {
                    // NOT (a OR b) is NOT a AND NOT b.
                    visitNegated(call.args().get(0), true);
                    str.append(" AND ");
                    visitNegated(call.args().get(1), true);
                    return;
                }
                case EQUALS, NOT_EQUALS, LESS, LESS_EQUALS, GREATER, GREATER_EQUALS -> {
                    // The comparison with the inverse operator; the same node otherwise, so its
                    // operands keep their types.
                    CelExpr inverse = CelExpr.ofCall(expr.id(), call.target(), INVERSE_COMPARISONS.get(fun), call.args());
                    CelExpr outer = wholeExpr;
                    if (wholeExpr == expr) {
                        wholeExpr = inverse;
                    }
                    try {
                        visit(inverse);
                    } finally {
                        wholeExpr = outer;
                    }
                    return;
                }
                case IN, OLD_IN -> {
                    writeNegatedIn(expr);
                    return;
                }
                case CONTAINS -> {
                    callContains(expr, true);
                    return;
                }
                case STARTS_WITH -> {
                    callStartsWith(expr, true);
                    return;
                }
                case ENDS_WITH -> {
                    callEndsWith(expr, true);
                    return;
                }
                case MATCHES -> {
                    callMatches(expr, true);
                    return;
                }
                default -> { }
            }
        }
        throw unsupportedFeature("the " + dialect.name() + " dialect pushes NOT down to the leaves of its "
                + "operand and has no negated form of this one");
    }

    /**
     * Writes {@code !(x in [a, b])} as {@code x != a AND x != b}: a negated membership test
     * against a non-empty list literal of numbers or strings only.
     */
    private void writeNegatedIn(CelExpr in) throws ConversionException {
        CelExpr elem = in.call().args().get(0);
        CelExpr collection = in.call().args().get(1);
        if (collection.getKind() != Kind.LIST || collection.list().elements().isEmpty()
                || !collection.list().elements().stream().allMatch(this::isNumberOrStringLiteral)) {
            throw unsupportedFeature("a negated membership test needs a non-empty list literal of numbers "
                    + "or strings on the " + dialect.name() + " dialect");
        }
        List<CelExpr> elements = collection.list().elements();
        boolean column = isNullableColumn(elem);
        SqlWriter writeConjunction = () -> {
            for (int i = 0; i < elements.size(); i++) {
                if (i > 0) {
                    str.append(" AND ");
                }
                CelExpr element = elements.get(i);
                if (column) {
                    // NOT x = a selects a missing x, as CEL's null != a is true (SPEC.md, "NULL
                    // columns").
                    dialect.writeNullSafeNotEquals(str, () -> visitInElement(in, elem), () -> visit(element));
                    continue;
                }
                visitInElement(in, elem);
                str.append(" != ");
                visit(element);
            }
        };
        if (isDynJSONValue(elem)) {
            // CEL's !(null in [...]) is true.
            writeJSONNullGuarded(elem, true, null, writeConjunction);
            return;
        }
        writeConjunction.write();
    }

    /** Whether {@code expr} is a string, int, uint or double literal. */
    private boolean isNumberOrStringLiteral(CelExpr expr) {
        if (expr.getKind() != Kind.CONSTANT) {
            return false;
        }
        return switch (expr.constant().getKind()) {
            case STRING_VALUE, INT64_VALUE, UINT64_VALUE, DOUBLE_VALUE -> true;
            default -> false;
        };
    }

    // ========================================================================
    // Index Operator (array[i] and map["key"])
    // ========================================================================

    /**
     * Handles the index operator: arr[i] or map["key"].
     * Routes to list index or map index based on the operand type.
     */
    private void visitCallIndex(CelExpr expr) throws ConversionException {
        CelCall call = expr.call();
        CelExpr operand = call.args().get(0);
        CelExpr index = call.args().get(1);

        CelType operandType = getType(operand);

        if (isListType(operandType)) {
            visitCallListIndex(operand, index);
        } else if (isMapType(operandType)) {
            visitCallMapIndex(expr, operand, index);
        } else {
            // Check for JSON array access
            if (shouldUseJSONPath(operand)) {
                if (writeJSONListElement(operand, index)) {
                    return;
                }
                // An index that is neither a key nor a number this library reads (SPEC.md,
                // "Computed list indexes"), such as an element of a JSON list: no SQL reads it.
                throw unsupportedFeature("this index into a JSON value is not supported by the "
                        + dialect.name() + " dialect");
            }
            // Default: treat as list index
            visitCallListIndex(operand, index);
        }
    }

    /**
     * Writes a list (array) index expression. Uses dialect-specific 0-to-1 index conversion.
     */
    private void visitCallListIndex(CelExpr operand, CelExpr index) throws ConversionException {
        // Check for JSON array field
        TableAndField tf = getTableAndFieldFromSelectChain(operand);
        if (tf != null) {
            FieldSchema fieldSchema = findFieldSchema(tf.table, tf.field);
            if (fieldSchema != null && (fieldSchema.isJSON() || fieldSchema.isJSONB())) {
                if (writeJSONListElement(operand, index)) {
                    return;
                }
                throw unsupportedFeature("this index into a JSON column is not supported by the "
                        + dialect.name() + " dialect");
            }
        }

        // An index into a list held in JSON is a step of the path, read as text:
        // doc->'labels'->>0 (cel2sql-conformance SPEC.md, "JSON lists").
        if (isJSONFieldAccess(operand) && writeJSONListElement(operand, index)) {
            return;
        }

        // Check if index is a constant int for optimized output
        if (index.getKind() == Kind.CONSTANT && index.constant().getKind() == CelConstant.Kind.INT64_VALUE) {
            long idx = index.constant().int64Value();
            // CEL has no element at a negative index, and on a 1-based dialect the largest
            // int would overflow when converted. Reject both instead of emitting wrong SQL.
            if (idx < 0) {
                throw new ConversionException(ErrorMessages.INVALID_ARGUMENTS,
                        "negative list index " + idx + " is not supported");
            }
            if (idx == Long.MAX_VALUE) {
                throw new ConversionException(ErrorMessages.INVALID_ARGUMENTS,
                        "list index overflow: " + idx + " cannot be converted to a 1-based index");
            }
            if (hasTextElements(operand)) {
                dialect.writeTextListIndex(str, () -> visitListIndexOperand(operand), null, idx,
                        operand.getKind() == Kind.IDENT || operand.getKind() == Kind.SELECT);
                return;
            }
            dialect.writeListIndexConst(str, () -> visitListIndexOperand(operand), idx);
        } else if (hasTextElements(operand)) {
            dialect.writeTextListIndex(str, () -> visitListIndexOperand(operand), () -> visit(index), 0,
                    operand.getKind() == Kind.IDENT || operand.getKind() == Kind.SELECT);
        } else {
            dialect.writeListIndex(str, () -> visitListIndexOperand(operand), () -> visit(index));
        }
    }

    /**
     * Whether the elements of the list {@code operand} are strings, or of unknown type ({@code dyn},
     * as of a {@code map()} over a JSON list), so that an element is read as text (SPEC.md,
     * "Indexes into lists of strings on MySQL"). An element that is a list, or a number, is not.
     */
    private boolean hasTextElements(CelExpr operand) {
        if (!(getType(operand) instanceof ListType listType)) return false;
        CelKind kind = listType.elemType().kind();
        return kind == CelKind.STRING || kind == CelKind.DYN;
    }

    /**
     * Writes {@code operand[index]} for a list held in JSON whose type says nothing of its
     * elements (a {@code dyn} JSON variable, a repeated JSON column, a {@code dyn} value under a
     * JSON column) and an integer literal index: a step of the path, read as text, by
     * {@link Dialect#writeJSONListIndex}, {@code labels->>0}; compared with a number it is made a
     * number by the comparison (cel2sql-conformance SPEC.md, "JSON lists"). Returns false, having
     * written nothing, for any other index.
     */
    private boolean writeJSONListElement(CelExpr operand, CelExpr index) throws ConversionException {
        if (!isJSONListIndexOperand(index)) {
            return false;
        }
        JSONRead read = jsonReadOfElement(operand, index);
        JSONPath path = read.path();
        CelExpr root = read.root();
        if (path.readsNothing()) {
            // SPEC.md, "JSON key chains", "List indexes that read nothing".
            str.append("NULL");
            return true;
        }
        withPathDepth(path.size() - 1, () -> dialect.writeJSONPathAccess(str, () -> visit(root), path, true));
        return true;
    }

    /**
     * The JSON read of {@code operand[index]}, an element of a list held in JSON: the read of
     * {@code operand} with the index as its last step ({@link #prependPathStep}).
     */
    private JSONRead jsonReadOfElement(CelExpr operand, CelExpr index) throws ConversionException {
        JSONRead list = jsonRead(operand);
        JSONPath step = new JSONPath();
        prependPathStepIndex(step, index);
        JSONPath path = list.path().copy();
        path.append(step);
        checkPathLength(path);
        if (path.hasIndex() && !dialect.supportsJSONListIndex()) {
            throw unsupportedFeature("a list index is not supported by the " + dialect.name() + " dialect");
        }
        return new JSONRead(list.root(), path);
    }

    /**
     * Writes the list being indexed, in parentheses if it is an operator expression, or, where
     * {@link Dialect#parenthesizesListIndexOperand()}, anything but a variable or a field. An
     * operand whose SQL is a {@code CASE} expression, such as a split with a limit, is in
     * parentheses on every dialect, {@code (CASE ... END)[2]}, as the index would otherwise
     * follow {@code END}.
     */
    private void visitListIndexOperand(CelExpr operand) throws ConversionException {
        boolean operator = operand.getKind() == Kind.CALL && !INDEX.equals(operand.call().function())
                && isBinaryOrTernaryOperator(operand.call().function());
        // An index of an index takes its subscript after the first: (ARRAY[ARRAY['a']])[1][1],
        // as (...)[1] of a two-dimensional array is NULL on PostgreSQL (SPEC.md, "Lists of lists").
        boolean subscript = operand.getKind() == Kind.CALL && INDEX.equals(operand.call().function());
        boolean parens = operator || (dialect.parenthesizesListIndexOperand() && !subscript
                && operand.getKind() != Kind.IDENT && operand.getKind() != Kind.SELECT);
        if (!parens) {
            int start = str.length();
            visit(operand);
            if (str.length() >= start + 5 && "CASE ".contentEquals(str.subSequence(start, start + 5))) {
                str.insert(start, '(').append(')');
            }
            return;
        }
        CelExpr outer = wholeExpr;
        wholeExpr = operand;
        try {
            str.append('(');
            visit(operand);
            str.append(')');
        } finally {
            wholeExpr = outer;
        }
    }

    /**
     * Writes a map index expression, converting to JSON field access if needed.
     */
    private void visitCallMapIndex(CelExpr expr, CelExpr operand, CelExpr index) throws ConversionException {
        // For map types, we treat map["key"] as a JSON field access if applicable
        if (isStringLiteral(index)) {
            String key = index.constant().stringValue();
            dialect.validateJSONKey(key);
            // If operand is a JSON field, use JSON access syntax
            if (shouldUseJSONPath(operand)) {
                boolean isFinal = isJSONTextExtraction(expr);
                dialect.writeJSONFieldAccess(str, () -> visit(operand), key, isFinal);
                return;
            }
        }
        // Default: array-style index
        visit(operand);
        str.append('[');
        visit(index);
        str.append(']');
    }

    // ========================================================================
    // IN Operator
    // ========================================================================

    /**
     * Handles the 'in' operator: elem in list.
     * Supports: regular arrays, JSON arrays, and literal lists.
     */
    private void visitCallIn(CelExpr expr) throws ConversionException {
        CelCall call = expr.call();
        CelExpr elem = call.args().get(0);
        CelExpr collection = call.args().get(1);
        // A duration in a list is a duration outside timestamp arithmetic (SPEC.md, "Durations").
        checkDurationComparison(elem, collection);
        boolean top = topExprs.contains(expr.id());
        if (!top && isDynJSONValue(elem)) {
            // x in list is false for a JSON null x (SPEC.md, "Missing keys and JSON null").
            writeJSONNullGuarded(elem, false, null, () -> writeIn(expr, elem, collection, false));
            return;
        }
        writeIn(expr, elem, collection, top);
    }

    /** Writes {@code elem in collection}; {@code top} when it is at the top ({@link #topExprs}). */
    private void writeIn(CelExpr expr, CelExpr elem, CelExpr written, boolean top) throws ConversionException {
        // x in l + [] is x in l: the empty literal operands are left out before the list is
        // classified, so that it keeps the guard of a NULL list (SPEC.md, "NULL list columns").
        CelExpr collection = withoutEmptyListOperands(written);
        CelType collectionType = getType(collection);

        // x in [] is false whatever x is (SPEC.md, "Empty lists"); where it is a condition at
        // the top, visitPredicate has written it already. Away from the top a JSON value that may
        // be missing is not: CEL fails on it ("Missing keys and JSON null").
        if (isEmptyListValue(collection)) {
            checkEmptyListNames(collection);
            if (!top && isJSONValueElement(elem)) {
                str.append("CASE WHEN ");
                visitInElement(expr, elem);
                str.append(" IS NOT NULL THEN FALSE END");
                return;
            }
            str.append("FALSE");
            return;
        }

        // A dyn JSON value is a list or a map only when the expression runs, and a map held in
        // JSON an object: a CASE on its JSON type (SPEC.md, "JSON lists", "Membership in a dyn
        // value").
        boolean jsonMap = isJSONMapValue(collection);
        if (jsonMap || isDynJSONCollection(collection)) {
            writeDynJSONIn(expr, elem, collection, top, jsonMap);
            return;
        }

        // Check if the collection is a JSON array field
        if (shouldUseJSONPath(collection)) {
            visitInJSONArray(expr, elem, collection, top);
            return;
        }

        // A column or an element in a literal list below the top: CEL's null in [...] is false,
        // where SQL's membership is NULL (SPEC.md, "NULL columns").
        if (!top && collection.getKind() == Kind.LIST && isNullableColumn(elem)
                && !dialect.literalListMembershipIsNullSafe()) {
            str.append("CASE WHEN ");
            visitInElement(expr, elem);
            str.append(" IS NULL THEN FALSE ELSE ");
            writeIn(expr, elem, collection, true);
            str.append(" END");
            return;
        }

        // Membership in a native list column away from the top, where the dialect's form is
        // false, not NULL, for a NULL list (SPEC.md, "NULL list columns").
        if (!top && dialect.listColumnMembershipNeedsGuard() && isNativeListColumn(collection)) {
            str.append("CASE WHEN ");
            visit(collection);
            str.append(" IS NOT NULL THEN ");
            writeIn(expr, elem, collection, true);
            str.append(" END");
            return;
        }

        // Membership in a concatenation away from the top, where the dialect's form is false for
        // a NULL list (DuckDB's = ANY(NULL)), and its || takes a NULL list to NULL: guarded by
        // the concatenation's NULL test, as a list column is.
        if (!top && dialect.concatenationMembershipNeedsGuard() && collection.getKind() == Kind.CALL
                && ADD.equals(collection.call().function()) && isListType(collectionType)) {
            // A native list column has no test where the dialect stores no NULL list (BigQuery):
            // there only the conditions are tested.
            SqlWriter test = nullTest(collection);
            if (test != null) {
                str.append("CASE WHEN ");
                test.write();
                str.append(" THEN ");
                writeIn(expr, elem, collection, true);
                str.append(" END");
                return;
            }
        }

        // Check if the collection is a regular array field
        if (isListType(collectionType)) {
            // Check for JSON array in schema
            TableAndField tf = getTableAndFieldFromSelectChain(collection);
            if (tf != null) {
                FieldSchema fieldSchema = findFieldSchema(tf.table, tf.field);
                if (fieldSchema != null && (fieldSchema.isJSON() || fieldSchema.isJSONB())) {
                    visitInJSONArray(expr, elem, collection, top);
                    return;
                }
            }

            // Regular array: elem = ANY(array)
            writeArrayMembership(expr, elem, () -> visitMembershipList(collection));
            return;
        }

        // Map: check key existence via ? operator or similar
        if (isMapType(collectionType)) {
            if (!dialect.supportsJSONKeyPresence()) {
                throw unsupportedFeature("a key of a map is not supported by the " + dialect.name() + " dialect");
            }
            // For maps, "key in map" becomes: map ? 'key'
            if (shouldUseJSONPath(collection) || isJSONObjectFieldAccess(collection)) {
                dialect.writeJSONExistence(str, true, getStringValue(elem), () -> visit(collection));
                return;
            }
        }

        // Inline list: elem IN (val1, val2, ...)
        if (collection.getKind() == Kind.LIST) {
            CelList list = collection.list();
            ImmutableList<CelExpr> elements = list.elements();
            visitInElement(expr, elem);
            str.append(" IN (");
            for (int i = 0; i < elements.size(); i++) {
                if (i > 0) str.append(", ");
                visit(elements.get(i));
            }
            str.append(')');
            return;
        }

        // Default: use = ANY()
        writeArrayMembership(expr, elem, () -> visitMembershipList(collection));
    }

    /**
     * Whether {@code collection} is a JSON value whose CEL type is {@code dyn}, a list or a map only
     * when the expression runs: a {@code dyn} JSON variable, a key of a JSON column or of a
     * {@code dyn} value, a JSON column of a row-typed variable, an element read at a list index, or
     * the element of a comprehension over a JSON list.
     */
    private boolean isDynJSONCollection(CelExpr collection) {
        CelType type = declaredJSONType(collection);
        if (type == null || type.kind() != CelKind.DYN) {
            return false;
        }
        return isDynJSONVariable(collection) || isJSONFieldAccess(collection) || isDynJSONListElement(collection)
                || isJSONRootValue(collection);
    }

    /**
     * Whether {@code collection} is a {@code map} with string keys held in JSON, a {@code map}
     * variable or a map under a JSON value, which is an object or NULL.
     */
    private boolean isJSONMapValue(CelExpr collection) {
        if (!(declaredJSONType(collection) instanceof MapType map) || map.keyType().kind() != CelKind.STRING) {
            return false;
        }
        return isJSONRootValue(collection) || isJSONFieldAccess(collection);
    }

    /**
     * The type a JSON value has by the declarations, not by what the checker inferred: the type of
     * the root of its path, a variable, a column or an iteration variable, followed down each step,
     * a key to the value type of a map and an index to the element type of a list, and {@code dyn}
     * below a {@code dyn}. The checker may infer a narrower type for a {@code dyn} value from how it
     * is used: {@code "q" in tree["rows"][0]["a"]["labels"]} makes the last key a
     * {@code list<string>}, where it is a {@code dyn} JSON value that may be a map.
     */
    private CelType declaredJSONType(CelExpr expr) {
        List<CelExpr> steps = new ArrayList<>();
        CelExpr base = expr;
        while (isJSONPathStep(base)) {
            steps.add(base);
            base = jsonPathStepOperand(base);
            if (steps.size() > maxDepth) {
                return getType(expr);
            }
        }
        CelType type = getType(base);
        for (int i = steps.size() - 1; i >= 0 && type != null; i--) {
            if (type.kind() == CelKind.DYN) {
                return type;
            }
            if (steps.get(i).getKind() == Kind.SELECT) {
                type = type instanceof MapType map ? map.valueType() : null;
            } else {
                type = type instanceof ListType list ? list.elemType() : null;
            }
        }
        return type == null ? getType(expr) : type;
    }

    /**
     * Writes {@code elem in collection} for a {@code dyn} JSON value, or, with {@code objectOnly},
     * a map held in JSON, by {@link Dialect#writeDynJSONMembership}. The value sought is a value,
     * never a step of a path, so it need not be a plain name. A read through a list index that
     * reads nothing is NULL.
     */
    private void writeDynJSONIn(CelExpr in, CelExpr elem, CelExpr collection, boolean top, boolean objectOnly)
            throws ConversionException {
        JSONRead read = jsonRead(collection);
        JSONPath path = read.path();
        if (path.readsNothing()) {
            str.append("NULL");
            return;
        }
        boolean coalesce = !top && dialect.jsonArrayMembershipNeedsCoalesce();
        boolean literal = elem.getKind() == Kind.CONSTANT;
        CelExpr root = read.root();
        // A value sought that is not a literal is FALSE where it is NULL as a column, and the
        // dialects coalesce to it; read from JSON where it is missing it stays NULL, as CEL fails,
        // so away from the top it is guarded. The guard writes the value twice, so a value that
        // holds a membership test or a comprehension is not guarded, and conversion stays linear.
        boolean guard = !top && !literal && isJSONValueElement(elem) && !holdsMembershipOrLoop(elem);
        if (guard) {
            str.append("CASE WHEN ");
            visitInElement(in, elem);
            str.append(" IS NOT NULL THEN ");
        }
        if (root.getKind() == Kind.IDENT && path.isEmpty() && mixedElementVars.contains(root.ident().name())
                && isJSONElementVar(root.ident().name())) {
            throw ConversionException.of("Unsupported dialect feature", "membership in the element of a "
                    + "comprehension that is also used as a scalar is not supported");
        }
        if (path.isEmpty() && !objectOnly && root.getKind() == Kind.IDENT && isJSONElementVar(root.ident().name())) {
            // Membership in the element of a comprehension itself (SPEC.md, "has() on a loop element").
            dialect.writeDynJSONElementMembership(str, () -> visitInElement(in, elem), literal,
                    root.ident().name(), () -> visit(root), coalesce);
        } else {
            withPathDepth(path.size(), () -> dialect.writeDynJSONMembership(str, () -> visitInElement(in, elem),
                    literal, () -> visit(root), path, coalesce, objectOnly));
        }
        if (guard) {
            str.append(" END");
        }
    }

    /** The columns of {@code json_each} on SQLite and DuckDB, the rowid aliases among them. */
    private static final Set<String> SUBQUERY_COLUMNS = Set.of("key", "value", "type", "atom", "id", "parent",
            "fullkey", "path", "json", "root", "rowid", "_rowid_", "oid");

    /**
     * Whether {@code expr} names, by an identifier of the AST at any depth, a column that a
     * subquery over {@code json_each} would capture.
     */
    private static boolean namesSubqueryColumn(CelExpr expr) {
        return switch (expr.getKind()) {
            case IDENT -> SUBQUERY_COLUMNS.contains(expr.ident().name().toLowerCase(java.util.Locale.ROOT));
            case SELECT -> namesSubqueryColumn(expr.select().operand());
            case CALL -> (expr.call().target().isPresent() && namesSubqueryColumn(expr.call().target().get()))
                    || expr.call().args().stream().anyMatch(Converter::namesSubqueryColumn);
            case LIST -> expr.list().elements().stream().anyMatch(Converter::namesSubqueryColumn);
            case COMPREHENSION -> true;
            default -> false;
        };
    }

    /** Whether {@code expr} holds a membership test or a comprehension, at any depth. */
    private static boolean holdsMembershipOrLoop(CelExpr expr) {
        return switch (expr.getKind()) {
            case COMPREHENSION -> true;
            case SELECT -> holdsMembershipOrLoop(expr.select().operand());
            case CALL -> {
                CelCall call = expr.call();
                if (IN.equals(call.function()) || OLD_IN.equals(call.function())) {
                    yield true;
                }
                if (call.target().isPresent() && holdsMembershipOrLoop(call.target().get())) {
                    yield true;
                }
                for (CelExpr arg : call.args()) {
                    if (holdsMembershipOrLoop(arg)) {
                        yield true;
                    }
                }
                yield false;
            }
            case LIST -> expr.list().elements().stream().anyMatch(Converter::holdsMembershipOrLoop);
            case MAP -> expr.map().entries().stream()
                    .anyMatch(e -> holdsMembershipOrLoop(e.key()) || holdsMembershipOrLoop(e.value()));
            case STRUCT -> expr.struct().entries().stream().anyMatch(e -> holdsMembershipOrLoop(e.value()));
            default -> false;
        };
    }

    /**
     * Writes the list of a membership test. A conditional is in parentheses, its branches
     * written as they stand: {@code 'a' = ANY((CASE c WHEN TRUE THEN ... END))}
     * (cel2sql-conformance SPEC.md, "Limits"; {@code limits/nested_list_conditionals_converts}).
     */
    private void visitMembershipList(CelExpr collection) throws ConversionException {
        if (collection.getKind() == Kind.CALL && CONDITIONAL.equals(collection.call().function())) {
            if (!dialect.supportsConditionalListMembership()) {
                // Written first, so that a conditional nested too deep fails with the limit.
                visit(collection);
                throw unsupportedFeature("membership in a conditional of lists is not supported by the "
                    + dialect.name() + " dialect");
            }
            str.append('(');
            visit(collection);
            str.append(')');
            return;
        }
        visit(collection);
    }

    /**
     * Writes {@code elem in list} for a list not held in JSON: by
     * {@link Dialect#writeJSONValueMembership} when the element is a JSON value
     * ({@link #isJSONValueElement}), else by {@link Dialect#writeArrayMembership}.
     */
    private void writeArrayMembership(CelExpr in, CelExpr elem, SqlWriter writeArray) throws ConversionException {
        if (isJSONValueElement(elem)) {
            dialect.writeJSONValueMembership(str, () -> visitInElement(in, elem), writeArray);
        } else {
            dialect.writeArrayMembership(str, () -> visitInElement(in, elem), writeArray);
        }
    }

    /**
     * Whether the element of a membership test is a JSON value: a field of a JSON column or
     * variable, or a key of one, which is NULL where the key is missing (cel2sql-conformance
     * SPEC.md, "A JSON value in a list").
     */
    private boolean isJSONValueElement(CelExpr elem) {
        if (elem.getKind() == Kind.SELECT) {
            return !elem.select().testOnly() && shouldUseJSONPath(elem);
        }
        return elem.getKind() == Kind.CALL && INDEX.equals(elem.call().function())
                && elem.call().args().size() == 2 && isStringLiteral(elem.call().args().get(1))
                && shouldUseJSONPath(elem.call().args().get(0));
    }

    /**
     * Handles IN for JSON arrays: elem = ANY(ARRAY(SELECT jsonb_array_elements_text(...))).
     * Away from the {@code top}, membership in a list read from a JSON key ({@link #isJSONKeyList})
     * is guarded, as the list is NULL where the key is missing: {@code CASE WHEN <list> IS NOT
     * NULL THEN ... END}, with {@code <value> IS NOT NULL AND} first for a JSON value (SPEC.md,
     * "Missing keys and JSON null"), unless the dialect's form is NULL for a NULL list or value
     * already ({@link Dialect#jsonArrayMembershipIsNullSafe}).
     */
    private void visitInJSONArray(CelExpr in, CelExpr elem, CelExpr collection, boolean top)
            throws ConversionException {
        TableAndField tf = getTableAndFieldFromSelectChain(collection);
        if (tf != null) {
            FieldSchema fieldSchema = findFieldSchema(tf.table, tf.field);
            if (fieldSchema != null) {
                boolean isJSONB = fieldSchema.isJSONB();
                String jsonFunc = getJSONArrayFunction(isJSONB, true);
                // An array inside a JSON column is reached as JSON, not as text.
                SqlWriter writeArray = shouldUseJSONPath(collection) && collection.getKind() == Kind.SELECT
                        ? () -> visitJSONSelect(collection, false)
                        : () -> visit(collection);
                String typed = typedJSONArrayElement(collection);
                SqlWriter writeForm = () -> writeJSONListGuarded(in, elem, collection, top, () -> {
                    if (typed != null) {
                        writeArrayMembership(in, elem,
                                () -> dialect.writeTypedJSONArray(str, writeArray, isJSONB, typed));
                    } else if (isJSONValueElement(elem)) {
                        dialect.writeJSONValueInJSONArray(str, jsonFunc, () -> visitInElement(in, elem),
                                namesSubqueryColumn(elem), writeArray);
                    } else {
                        dialect.writeJSONArrayMembership(str, jsonFunc, () -> visitInElement(in, elem),
                                elem.getKind() == Kind.CONSTANT, writeArray);
                    }
                });
                if (!top && isRepeatedJSONField(collection) && dialect.jsonColumnMembershipNeedsGuard()) {
                    // Membership in a NULL repeated JSON field is false, not NULL, on these
                    // dialects (SPEC.md, "NULL list columns").
                    str.append("CASE WHEN ");
                    writeNullableListGuard(collection);
                    str.append(" THEN ");
                    writeForm.write();
                    str.append(" END");
                } else {
                    writeForm.write();
                }
                return;
            }
        }

        // If no schema found, try nested JSON access, or a dyn JSON variable that holds a list,
        // read as a list under a key is with the column in place of the path (SPEC.md, "JSON
        // lists").
        if (isNestedJSONAccess(collection) || isDynJSONVariable(collection)) {
            String typed = typedJSONArrayElement(collection);
            writeJSONListGuarded(in, elem, collection, top, () -> {
                if (typed != null) {
                    writeArrayMembership(in, elem, () -> dialect.writeTypedJSONArray(str,
                            () -> visitJSONSelect(collection, false), isJSONBValue(collection), typed));
                } else if (isJSONValueElement(elem)) {
                    dialect.writeJSONValueInJSONArray(str, null, () -> visitInElement(in, elem),
                            namesSubqueryColumn(elem), () -> visitJSONArray(collection));
                } else {
                    // The list is read as JSON at every step, its last key too:
                    // tree->'a'->'labels', not tree->'a'->>'labels' (SPEC.md, "JSON key chains").
                    dialect.writeNestedJSONArrayMembership(str, () -> visitInElement(in, elem),
                            elem.getKind() == Kind.CONSTANT, () -> visitJSONArray(collection));
                }
            });
            return;
        }

        // Fallback to standard array membership
        writeArrayMembership(in, elem, () -> visit(collection));
    }

    /** Writes the membership {@code writeForm} writes, guarded as {@link #visitInJSONArray} says. */
    private void writeJSONListGuarded(CelExpr in, CelExpr elem, CelExpr collection, boolean top, SqlWriter writeForm)
            throws ConversionException {
        if (top || dialect.jsonArrayMembershipIsNullSafe() || !isJSONKeyList(collection)) {
            writeForm.write();
            return;
        }
        str.append("CASE WHEN ");
        if (isJSONValueElement(elem) && !holdsMembershipOrLoop(elem)) {
            visitInElement(in, elem);
            str.append(" IS NOT NULL AND ");
        }
        writeJSONKeyListGuard(collection);
        str.append(" THEN ");
        if (dialect.jsonArrayMembershipNeedsCoalesce()) {
            // NULL for a list that holds a JSON null and not the value, where CEL gives false
            // (SPEC.md, "NULL columns").
            str.append("COALESCE(");
            writeForm.write();
            str.append(", FALSE)");
        } else {
            writeForm.write();
        }
        str.append(" END");
    }

    /**
     * Whether {@code expr} is a list read from a JSON key ({@code doc.labels},
     * {@code product.metadata.labels}, a field of a JSON element), which is NULL where the key is
     * missing; not a JSON column itself ({@code product.tags}).
     */
    private boolean isJSONKeyList(CelExpr expr) {
        return isJSONFieldAccess(expr) || isDynJSONVariable(expr);
    }

    /**
     * Whether {@code expr} is a JSON value of CEL type {@code dyn} that may be a list: a
     * {@code dyn} JSON variable ({@link #isDynJSONVariable}) or a {@code dyn} value reached
     * through a JSON column or variable.
     */
    private boolean isUntypedJSONList(CelExpr expr) {
        CelType type = getType(expr);
        if (type == null || type.kind() != CelKind.DYN) return false;
        return isDynJSONVariable(expr) || (expr.getKind() == Kind.SELECT && shouldUseJSONPath(expr));
    }

    /**
     * Whether {@code expr} is a {@code dyn} JSON variable (an identifier named to
     * {@code withJsonVariables} whose CEL type is {@code dyn}) not hidden by an iteration
     * variable. As a list it is read as a list under a key is, the column in place of the path,
     * and it may be NULL (cel2sql-conformance SPEC.md, "JSON lists").
     */
    private boolean isDynJSONVariable(CelExpr expr) {
        if (expr.getKind() != Kind.IDENT) return false;
        String name = expr.ident().name();
        CelType type = getType(expr);
        return jsonVariables.contains(name) && !iterVars.contains(name)
                && type != null && type.kind() == CelKind.DYN;
    }

    /**
     * Writes {@code <list> IS NOT NULL} for a list read from a JSON key, the list read as JSON.
     * On DuckDB {@code IS NOT NULL} binds more tightly than {@code ->}, so the access is written
     * as a comparison operand, in parentheses.
     */
    private void writeJSONKeyListGuard(CelExpr list) throws ConversionException {
        if (list.getKind() == Kind.IDENT) {
            visit(list);
        } else {
            visitJSONSelect(list, false, true);
        }
        str.append(" IS NOT NULL");
    }

    // ========================================================================
    // visitCallFunc - Named Function Calls
    // ========================================================================

    /**
     * Dispatches named function calls (contains, startsWith, size, int, string, etc.)
     */
    private void visitCallFunc(CelExpr expr) throws ConversionException {
        CelCall call = expr.call();
        String fun = call.function();

        switch (fun) {
            case CONTAINS -> callContains(expr);
            case STARTS_WITH -> callStartsWith(expr);
            case ENDS_WITH -> callEndsWith(expr);
            case MATCHES -> callMatches(expr);
            case SIZE -> callSize(expr);
            case LOWER_ASCII -> callLowerAscii(expr);
            case UPPER_ASCII -> callUpperAscii(expr);
            case TRIM -> callTrim(expr);
            case CHAR_AT -> callCharAt(expr);
            case INDEX_OF -> callIndexOf(expr);
            case LAST_INDEX_OF -> callLastIndexOf(expr);
            case SUBSTRING -> callSubstring(expr);
            case REPLACE -> callReplace(expr);
            case REVERSE -> callReverse(expr);
            case SPLIT -> callSplit(expr);
            case JOIN -> callJoin(expr);
            case FORMAT -> callFormat(expr);
            case TYPE_CONVERT_BOOL, TYPE_CONVERT_BYTES, TYPE_CONVERT_DOUBLE,
                 TYPE_CONVERT_INT, TYPE_CONVERT_STRING, TYPE_CONVERT_UINT -> callCasting(expr);
            case TYPE_CONVERT_DURATION -> callDuration(expr);
            case TYPE_CONVERT_TIMESTAMP -> callTimestampFromString(expr);
            case SQL_INTERVAL -> callInterval(expr);
            case SQL_DATE, SQL_TIME, SQL_DATETIME, SQL_CURRENT_DATE, SQL_CURRENT_DATETIME -> callSqlTypeFunction(expr);
            case TIME_GET_FULL_YEAR, TIME_GET_MONTH, TIME_GET_DATE,
                 TIME_GET_HOURS, TIME_GET_MINUTES, TIME_GET_SECONDS,
                 TIME_GET_MILLISECONDS, TIME_GET_DAY_OF_YEAR,
                 TIME_GET_DAY_OF_MONTH, TIME_GET_DAY_OF_WEEK -> callExtractFromTimestamp(expr);
            default -> throw new ConversionException(
                    ErrorMessages.UNSUPPORTED_EXPRESSION,
                    "unsupported function: " + fun);
        }
    }

    // ========================================================================
    // String Functions
    // ========================================================================

    /**
     * Converts str.contains(substr) to POSITION(substr IN str) > 0.
     */
    private void callContains(CelExpr expr) throws ConversionException {
        callContains(expr, false);
    }

    /** {@code negated} (only where the dialect pushes negation down) writes its negation. */
    private void callContains(CelExpr expr, boolean negated) throws ConversionException {
        CelCall call = expr.call();
        CelExpr target = call.target().orElseThrow(() ->
                new ConversionException(ErrorMessages.INVALID_ARGUMENTS, "contains() requires a target"));
        CelExpr needle = call.args().get(0);

        if (negated) {
            dialect.writeNegatedContains(str, () -> visit(target), () -> visit(needle));
            return;
        }
        dialect.writeContains(str,
                () -> visit(target),
                () -> visit(needle));
    }

    /**
     * Writes {@code startsWith()} ({@code prefix}) or {@code endsWith()} with the dialect's own
     * form where it does not use {@code LIKE} ({@link Dialect#affixMatchUsesLike}). The affix is
     * taken as it is: a literal is written by {@link Dialect#writeStringLiteral}, inline also in
     * parameterized mode, as a {@code LIKE} pattern is.
     */
    private void writeAffixMatch(CelExpr target, CelExpr affix, boolean prefix, boolean negated)
            throws ConversionException {
        SqlWriter writeAffix = isStringLiteral(affix)
                ? () -> dialect.writeStringLiteral(str, affix.constant().stringValue())
                : () -> visit(affix);
        if (prefix) {
            dialect.writeStartsWith(str, () -> visit(target), writeAffix, negated);
        } else {
            dialect.writeEndsWith(str, () -> visit(target), writeAffix, negated);
        }
    }

    /** Fails for a negated {@code LIKE} affix match: no dialect that pushes negation down uses one. */
    private void refuseNegatedLikeAffix(String name) throws ConversionException {
        throw unsupportedFeature("a negated " + name + "() is not supported by the " + dialect.name()
                + " dialect, which pushes NOT down but writes it with LIKE");
    }

    /**
     * Converts str.startsWith(prefix) to str LIKE 'prefix%' ESCAPE.
     */
    private void callStartsWith(CelExpr expr) throws ConversionException {
        callStartsWith(expr, false);
    }

    private void callStartsWith(CelExpr expr, boolean negated) throws ConversionException {
        CelCall call = expr.call();
        CelExpr target = call.target().orElseThrow(() ->
                new ConversionException(ErrorMessages.INVALID_ARGUMENTS, "startsWith() requires a target"));
        CelExpr prefix = call.args().get(0);

        if (!dialect.affixMatchUsesLike()) {
            writeAffixMatch(target, prefix, true, negated);
            return;
        }
        if (negated) {
            refuseNegatedLikeAffix("startsWith");
        }

        if (isStringLiteral(prefix)) {
            String pattern = escapeLikePattern(prefix.constant().stringValue());
            visitAffixTarget(expr, target);
            str.append(" LIKE ");
            dialect.writeStringLiteral(str, pattern + "%");
            dialect.writeLikeEscape(str);
        } else {
            // A prefix that is not a literal: LIKE with its metacharacters escaped in SQL
            dialect.writeStartsWithExpression(str, () -> visitAffixTarget(expr, target),
                    () -> visit(prefix));
        }
    }

    /**
     * Converts str.endsWith(suffix) to str LIKE '%suffix' ESCAPE.
     */
    private void callEndsWith(CelExpr expr) throws ConversionException {
        callEndsWith(expr, false);
    }

    private void callEndsWith(CelExpr expr, boolean negated) throws ConversionException {
        CelCall call = expr.call();
        CelExpr target = call.target().orElseThrow(() ->
                new ConversionException(ErrorMessages.INVALID_ARGUMENTS, "endsWith() requires a target"));
        CelExpr suffix = call.args().get(0);

        if (!dialect.affixMatchUsesLike()) {
            writeAffixMatch(target, suffix, false, negated);
            return;
        }
        if (negated) {
            refuseNegatedLikeAffix("endsWith");
        }

        if (isStringLiteral(suffix)) {
            String pattern = escapeLikePattern(suffix.constant().stringValue());
            visitAffixTarget(expr, target);
            str.append(" LIKE ");
            dialect.writeStringLiteral(str, "%" + pattern);
            dialect.writeLikeEscape(str);
        } else {
            // Dynamic pattern: use RIGHT() comparison
            str.append("RIGHT(");
            visit(target);
            str.append(", ");
            dialect.writeStringLength(str, () -> visit(suffix));
            str.append(") = ");
            if (!visitJSONComparisonOperand(expr, suffix, false)) {
                visit(suffix);
            }
        }
    }

    /**
     * Writes the string that {@code LIKE} tests, an operand of a comparison: a JSON access is
     * written by {@link Dialect#writeJSONComparisonOperand} unless the match is the whole
     * condition, as for {@code =} (DuckDB {@code NOT (page->>'title') LIKE 'h%'};
     * cel2sql-conformance SPEC.md, "JSON access on DuckDB").
     */
    private void visitAffixTarget(CelExpr match, CelExpr target) throws ConversionException {
        if (!visitJSONComparisonOperand(match, target, true)) {
            visit(target);
        }
    }

    /**
     * Converts str.matches(regex) to dialect-specific regex match.
     */
    private void callMatches(CelExpr expr) throws ConversionException {
        callMatches(expr, false);
    }

    /** {@code negated} (only where the dialect pushes negation down) writes its negation. */
    private void callMatches(CelExpr expr, boolean negated) throws ConversionException {
        CelCall call = expr.call();
        // CEL defines both the member form name.matches(re) and the function form matches(name, re).
        CelExpr target;
        CelExpr pattern;
        if (call.target().isPresent() && call.args().size() == 1) {
            target = call.target().get();
            pattern = call.args().get(0);
        } else if (call.target().isEmpty() && call.args().size() == 2) {
            target = call.args().get(0);
            pattern = call.args().get(1);
        } else {
            throw new ConversionException(ErrorMessages.INVALID_ARGUMENTS,
                    "matches() requires a string and a pattern");
        }

        if (!dialect.supportsRegex()) {
            throw new ConversionException(
                    ErrorMessages.UNSUPPORTED_EXPRESSION,
                    "regex matching is not supported by dialect " + dialect.name());
        }

        if (isStringLiteral(pattern)) {
            String re2Pattern = pattern.constant().stringValue();
            RegexResult result = dialect.convertRegex(re2Pattern);
            if (negated) {
                dialect.writeNegatedRegexMatch(str, () -> visit(target), result.pattern(), result.caseInsensitive());
            } else {
                dialect.writeRegexMatch(str, () -> visit(target), result.pattern(), result.caseInsensitive());
            }
        } else if (negated) {
            dialect.writeNegatedRegexMatchExpression(str, () -> visit(target), () -> visit(pattern));
        } else {
            // A pattern that is not a literal is passed to the engine unchanged.
            dialect.writeRegexMatchExpression(str, () -> visit(target), () -> visit(pattern));
        }
    }

    /**
     * Converts size(x) or x.size() to the dialect's character length for strings, LENGTH(x)
     * for bytes, or ARRAY_LENGTH for arrays.
     */
    private void callSize(CelExpr expr) throws ConversionException {
        CelCall call = expr.call();
        CelExpr target;
        if (call.target().isPresent()) {
            target = call.target().get();
        } else if (!call.args().isEmpty()) {
            target = call.args().get(0);
        } else {
            throw new ConversionException(ErrorMessages.INVALID_ARGUMENTS, "size() requires an argument");
        }
        writeSize(target);
    }

    /**
     * Writes {@code size(target)} (SPEC.md, "NULL list columns"). {@code size([])} is {@code 0};
     * {@code size(c ? a : b)} is the conditional of the two sizes, each written as on its own;
     * {@code size(a + b)} of two lists has no {@code COALESCE}.
     */
    private void writeSize(CelExpr written) throws ConversionException {
        CelExpr target = withoutEmptyListOperands(written);
        CelType targetType = getType(target);

        if (isEmptyListValue(target)) {
            // The length of an empty literal list is the number 0, on every dialect: PostgreSQL
            // cannot type ARRAY[], and OpenSearch has no array length. So is the length of map()
            // or filter() of one, once its iteration variables have passed the rules for a name
            // (SPEC.md, "Empty lists", "Names come first").
            checkEmptyListNames(target);
            str.append('0');
            return;
        }
        if (isListType(targetType) && target.getKind() == Kind.CALL && CONDITIONAL.equals(target.call().function())) {
            writeConditionalSize(target);
            return;
        }

        // JSON array size: a column the schema marks as a repeated JSON column, or a list
        // inside a JSON column or variable, which is read as JSON, not as text. A dyn value under
        // a JSON column is taken to be a list, as membership and comprehensions over it take it
        // (SPEC.md, "JSON lists", size()).
        if ((isSchemaJSONValue(target) && isJSONArrayField(target))
                || (isListType(targetType) && shouldUseJSONPath(target))) {
            dialect.writeJSONArrayLength(str, isJSONBValue(target), () -> visitJSONArray(target));
            return;
        }
        if (isDynJSONValue(target) && target.getKind() == Kind.SELECT) {
            dialect.writeJSONArrayLength(str, isJSONBValue(target), () -> visitJSONSelect(target, false));
            return;
        }
        if (isJSONListElementRead(target)) {
            // An element of a list held in JSON, read as JSON (SPEC.md, "JSON lists", size()).
            CelExpr operand = target.call().args().get(0);
            JSONRead read = jsonReadOfElement(operand, target.call().args().get(1));
            JSONPath path = read.path();
            dialect.writeJSONArrayLength(str, path.isJSONB(), () -> {
                if (path.readsNothing()) {
                    str.append("NULL");
                    return;
                }
                withPathDepth(path.size() - 1,
                        () -> dialect.writeJSONPathAccess(str, () -> visit(read.root()), path, false));
            });
            return;
        }

        // Array size
        if (target.getKind() == Kind.COMPREHENSION && dialect.writesComprehensionsAsHigherOrderFunctions()) {
            // transform() or filter() of a NULL list is NULL, and so is its size, as CEL fails
            // (SPEC.md, "Comprehensions on Spark"): no COALESCE.
            dialect.writeSplitLength(str, () -> visit(target));
            return;
        }
        if (isListType(targetType) && target.getKind() == Kind.CALL && SPLIT.equals(target.call().function())) {
            dialect.writeSplitLength(str, () -> visit(target));
            return;
        }
        CelExpr sourceList = isListType(targetType) ? comprehensionSourceList(target) : null;
        SqlWriter sourceTest = sourceList == null ? null : nullTest(sourceList);
        if (sourceTest != null) {
            // map() or filter() of a NULL list is a subquery over no rows, an empty list whose
            // length is 0, where CEL fails: the length is NULL for a NULL list (SPEC.md, "NULL
            // list columns"). A chain, L.filter(...).map(...), is guarded by its source list,
            // and a computed list by its NULL test ("NULL lists in a concatenation").
            str.append("CASE WHEN ");
            sourceTest.write();
            str.append(" THEN ");
            dialect.writeArrayLength(str, getArrayDimension(target), () -> visit(target));
            str.append(" END");
            return;
        }
        if (isListType(targetType) && target.getKind() == Kind.CALL && ADD.equals(target.call().function())) {
            // The length of a concatenation, NULL where a list is: no COALESCE, which made two
            // NULL lists 0 (SPEC.md, "NULL list columns"). A list of lists counts its elements,
            // not every scalar (PostgreSQL's CARDINALITY).
            if (targetType instanceof ListType listType && isListType(listType.elemType())) {
                dialect.writeNestedListLength(str, () -> visit(target));
            } else {
                dialect.writeListColumnLength(str, () -> visit(target));
            }
            return;
        }
        if (isListType(targetType)) {
            int dimension = getArrayDimension(target);
            if (dimension == 1 && isNativeListColumn(target)) {
                // NULL for a NULL list, as CEL fails on size(null) (SPEC.md, "NULL list columns").
                // A list of lists counts its inner lists (SPEC.md, "Lists of lists").
                if (targetType instanceof ListType listType && isListType(listType.elemType())) {
                    dialect.writeNestedListLength(str, () -> visit(target));
                } else {
                    dialect.writeListColumnLength(str, () -> visit(target));
                }
                return;
            }
            dialect.writeArrayLength(str, dimension, () -> visit(target));
            return;
        }

        // Map size
        if (isMapType(targetType)) {
            // For maps/JSON objects: use json_object_keys count
            str.append("(SELECT COUNT(*) FROM jsonb_object_keys(");
            visit(target);
            str.append("))");
            return;
        }

        // Bytes: the size is the length in bytes, chosen by the checked type. A bytes literal
        // here has nothing else to give it a type, so it is written as a binary value by itself.
        if (isBytesType(targetType)) {
            if (target.getKind() == Kind.CONSTANT
                    && target.constant().getKind() == CelConstant.Kind.BYTES_VALUE) {
                byte[] bytes = target.constant().bytesValue().toByteArray();
                dialect.writeBytesLength(str, () -> writeBytesConstant(bytes, true));
            } else {
                dialect.writeBytesLength(str, () -> visit(target));
            }
            return;
        }

        // String length, in characters
        dialect.writeStringLength(str, () -> visit(target));
    }

    /**
     * Converts str.lowerAscii() to LOWER(str).
     */
    private void callLowerAscii(CelExpr expr) throws ConversionException {
        CelCall call = expr.call();
        CelExpr target = call.target().orElseThrow(() ->
                new ConversionException(ErrorMessages.INVALID_ARGUMENTS, "lowerAscii() requires a target"));
        str.append("LOWER(");
        visit(target);
        str.append(')');
    }

    /**
     * Converts str.upperAscii() to UPPER(str).
     */
    private void callUpperAscii(CelExpr expr) throws ConversionException {
        CelCall call = expr.call();
        CelExpr target = call.target().orElseThrow(() ->
                new ConversionException(ErrorMessages.INVALID_ARGUMENTS, "upperAscii() requires a target"));
        str.append("UPPER(");
        visit(target);
        str.append(')');
    }

    /**
     * Converts str.trim() to TRIM(str).
     */
    private void callTrim(CelExpr expr) throws ConversionException {
        CelCall call = expr.call();
        CelExpr target = call.target().orElseThrow(() ->
                new ConversionException(ErrorMessages.INVALID_ARGUMENTS, "trim() requires a target"));
        str.append("TRIM(");
        visit(target);
        str.append(')');
    }

    /**
     * Converts str.charAt(idx) to SUBSTRING(str, idx+1, 1).
     */
    private void callCharAt(CelExpr expr) throws ConversionException {
        CelCall call = expr.call();
        CelExpr target = call.target().orElseThrow(() ->
                new ConversionException(ErrorMessages.INVALID_ARGUMENTS, "charAt() requires a target"));
        CelExpr index = call.args().get(0);

        str.append("SUBSTRING(");
        visit(target);
        str.append(", ");
        if (index.getKind() == Kind.CONSTANT && index.constant().getKind() == CelConstant.Kind.INT64_VALUE) {
            str.append(index.constant().int64Value() + 1);
        } else {
            dialect.writeSubstringIntArg(str, () -> visit(index));
            str.append(" + 1");
        }
        str.append(", 1)");
    }

    /**
     * Converts str.indexOf(substr) to a CASE WHEN POSITION expression.
     * Returns -1 if not found, otherwise the 0-based index.
     */
    private void callIndexOf(CelExpr expr) throws ConversionException {
        CelCall call = expr.call();
        CelExpr target = call.target().orElseThrow(() ->
                new ConversionException(ErrorMessages.INVALID_ARGUMENTS, "indexOf() requires a target"));
        CelExpr needle = call.args().get(0);

        if (call.args().size() == 1) {
            // indexOf(substr) with no offset
            SqlWriter position = () -> dialect.writeStringPosition(str, () -> visit(needle), () -> visit(target));
            str.append("CASE WHEN ");
            position.write();
            str.append(" > 0 THEN ");
            position.write();
            str.append(" - 1 ELSE -1 END");
        } else {
            // indexOf(substr, offset): the first match that starts at or after offset, found in
            // SUBSTRING(str, offset + 1), with the offset added back. A literal offset is folded
            // into the position, as substring() folds a literal start; a negative one is an error
            // in CEL, so conversion fails rather than emit SQL that finds matches CEL never does.
            CelExpr offset = call.args().get(1);
            boolean literalOffset = offset.getKind() == Kind.CONSTANT
                    && offset.constant().getKind() == CelConstant.Kind.INT64_VALUE;
            if (literalOffset && offset.constant().int64Value() < 0) {
                throw new ConversionException(ErrorMessages.INVALID_ARGUMENTS,
                        "indexOf() offset must not be negative: " + offset.constant().int64Value());
            }
            SqlWriter position = () -> dialect.writeStringPosition(str, () -> visit(needle), () -> {
                str.append("SUBSTRING(");
                visit(target);
                str.append(", ");
                if (literalOffset) {
                    str.append(offset.constant().int64Value() + 1);
                } else {
                    dialect.writeSubstringIntArg(str, () -> visit(offset));
                    str.append(" + 1");
                }
                str.append(')');
            });
            str.append("CASE WHEN ");
            position.write();
            str.append(" > 0 THEN ");
            position.write();
            str.append(" + ");
            if (!literalOffset && dialect.castsIndexOfOffsetSum()) {
                dialect.writeSubstringIntArg(str, () -> visit(offset));
            } else {
                visit(offset);
            }
            str.append(" - 1 ELSE -1 END");
        }
    }

    /**
     * Converts str.lastIndexOf(substr) using REVERSE and the position of the reversed needle.
     */
    private void callLastIndexOf(CelExpr expr) throws ConversionException {
        CelCall call = expr.call();
        CelExpr target = call.target().orElseThrow(() ->
                new ConversionException(ErrorMessages.INVALID_ARGUMENTS, "lastIndexOf() requires a target"));
        CelExpr needle = call.args().get(0);

        SqlWriter reversedNeedle = () -> dialect.writeReverse(str, () -> visit(needle));
        if (call.args().size() == 1) {
            // lastIndexOf(substr) with no offset
            SqlWriter position = () -> dialect.writeStringPosition(str, reversedNeedle,
                    () -> dialect.writeReverse(str, () -> visit(target)));
            str.append("CASE WHEN ");
            position.write();
            str.append(" > 0 THEN ");
            dialect.writeStringLength(str, () -> visit(target));
            str.append(" - ");
            position.write();
            str.append(" - ");
            dialect.writeStringLength(str, () -> visit(needle));
            str.append(" + 1 ELSE -1 END");
        } else {
            // lastIndexOf(substr, offset): the last match that starts at or before offset. The
            // prefix searched ends where a match starting at offset would end,
            // SUBSTRING(str, 1, offset + LENGTH(substr)), and an offset at or past the end of
            // the string gives -1, as in CEL.
            CelExpr offset = call.args().get(1);
            if (offset.getKind() == Kind.CONSTANT && offset.constant().getKind() == CelConstant.Kind.INT64_VALUE
                    && offset.constant().int64Value() < 0) {
                throw new ConversionException(ErrorMessages.INVALID_ARGUMENTS,
                        "lastIndexOf() offset must not be negative: " + offset.constant().int64Value());
            }
            SqlWriter prefix = () -> {
                str.append("SUBSTRING(");
                visit(target);
                str.append(", 1, ");
                dialect.writeSubstringIntArg(str, () -> visit(offset));
                str.append(" + ");
                dialect.writeStringLength(str, () -> visit(needle));
                str.append(')');
            };
            SqlWriter position = () -> dialect.writeStringPosition(str, reversedNeedle,
                    () -> dialect.writeReverse(str, prefix));
            str.append("CASE WHEN ");
            dialect.writeStringLength(str, () -> visit(target));
            str.append(" > ");
            visit(offset);
            str.append(" AND ");
            position.write();
            str.append(" > 0 THEN ");
            dialect.writeStringLength(str, prefix);
            str.append(" - ");
            position.write();
            str.append(" - ");
            dialect.writeStringLength(str, () -> visit(needle));
            str.append(" + 1 ELSE -1 END");
        }
    }

    /**
     * Converts str.substring(start) or str.substring(start, end) to SUBSTRING.
     * CEL uses 0-based indexing; SQL uses 1-based.
     */
    private void callSubstring(CelExpr expr) throws ConversionException {
        CelCall call = expr.call();
        CelExpr target = call.target().orElseThrow(() ->
                new ConversionException(ErrorMessages.INVALID_ARGUMENTS, "substring() requires a target"));
        CelExpr start = call.args().get(0);

        str.append("SUBSTRING(");
        visit(target);
        str.append(", ");

        if (start.getKind() == Kind.CONSTANT && start.constant().getKind() == CelConstant.Kind.INT64_VALUE) {
            str.append(start.constant().int64Value() + 1);
        } else {
            dialect.writeSubstringIntArg(str, () -> visit(start));
            str.append(" + 1");
        }

        if (call.args().size() > 1) {
            CelExpr end = call.args().get(1);
            str.append(", ");
            // Length = end - start
            if (start.getKind() == Kind.CONSTANT && start.constant().getKind() == CelConstant.Kind.INT64_VALUE
                    && end.getKind() == Kind.CONSTANT && end.constant().getKind() == CelConstant.Kind.INT64_VALUE) {
                str.append(end.constant().int64Value() - start.constant().int64Value());
            } else {
                dialect.writeSubstringIntArg(str, () -> visit(end));
                str.append(" - ");
                if (start.getKind() == Kind.CONSTANT && start.constant().getKind() == CelConstant.Kind.INT64_VALUE) {
                    dialect.writeSubstringIntArg(str, () -> visit(start));
                } else {
                    // Subtracted whole: LENGTH(name) - (LENGTH(name) - 2), not ... - LENGTH(name) - 2.
                    dialect.writeSubstringIntSubtrahend(str, () -> visit(start));
                }
            }
        }

        str.append(')');
    }

    /**
     * Converts str.replace(old, new) to REPLACE(str, old, new).
     */
    private void callReplace(CelExpr expr) throws ConversionException {
        CelCall call = expr.call();
        CelExpr target = call.target().orElseThrow(() ->
                new ConversionException(ErrorMessages.INVALID_ARGUMENTS, "replace() requires a target"));

        if (call.args().size() < 2) {
            throw new ConversionException(ErrorMessages.INVALID_ARGUMENTS,
                    "replace() requires two arguments (old, new)");
        }

        CelExpr oldStr = call.args().get(0);
        CelExpr newStr = call.args().get(1);

        // Check for optional maxReplacements argument
        if (call.args().size() > 2) {
            CelExpr maxReplacements = call.args().get(2);
            if (maxReplacements.getKind() == Kind.CONSTANT
                    && maxReplacements.constant().getKind() == CelConstant.Kind.INT64_VALUE
                    && maxReplacements.constant().int64Value() == -1) {
                // -1 means replace all, which is the default
                str.append("REPLACE(");
                visit(target);
                str.append(", ");
                visit(oldStr);
                str.append(", ");
                visit(newStr);
                str.append(')');
                return;
            }
            // Limited replacement not easily supported in SQL, fall through to REPLACE
        }

        str.append("REPLACE(");
        visit(target);
        str.append(", ");
        visit(oldStr);
        str.append(", ");
        visit(newStr);
        str.append(')');
    }

    /**
     * Converts str.reverse() to REVERSE(str).
     */
    private void callReverse(CelExpr expr) throws ConversionException {
        CelCall call = expr.call();
        CelExpr target;
        if (call.target().isPresent()) {
            target = call.target().get();
        } else if (!call.args().isEmpty()) {
            target = call.args().get(0);
        } else {
            throw new ConversionException(ErrorMessages.INVALID_ARGUMENTS, "reverse() requires a target");
        }

        dialect.writeReverse(str, () -> visit(target));
    }

    /** {@code text} as a Java regular expression that matches it literally: a backslash before each of {@code \^$.|?*+()[]{}}. */
    static String quoteJavaRegex(String text) {
        StringBuilder out = new StringBuilder(text.length() + 4);
        for (int i = 0; i < text.length(); i++) {
            char ch = text.charAt(i);
            if ("\\^$.|?*+()[]{}".indexOf(ch) >= 0) {
                out.append('\\');
            }
            out.append(ch);
        }
        return out.toString();
    }

    /**
     * Converts {@code str.split(delim)} to the dialect's split ({@code regexp_split_to_array(str, '***=' || delim)}
     * on PostgreSQL), and {@code str.split(delim, n)} as the conformance suite's SPEC.md,
     * "Splitting a string", says: the limit decides the form, so it must be an integer literal,
     * written as a number and never bound. A negative limit is no limit; 0 is the empty list and
     * 1 the string as the only element, each {@code CASE WHEN str IS NOT NULL THEN ... END}, as
     * CEL fails on {@code null.split()}; 2 or more is {@link Dialect#writeSplitWithLimit}.
     */
    private void callSplit(CelExpr expr) throws ConversionException {
        CelCall call = expr.call();
        CelExpr target = call.target().orElseThrow(() ->
                new ConversionException(ErrorMessages.INVALID_ARGUMENTS, "split() requires a target"));
        CelExpr delim = call.args().get(0);
        SqlWriter writeStr = () -> visit(target);
        SqlWriter writeDelim = () -> visit(delim);
        if (dialect.splitDelimiterIsRegex()) {
            // The delimiter is read as a Java regular expression: a literal one is quoted, and
            // one known only at run time cannot be.
            if (!isStringLiteral(delim)) {
                throw unsupportedFeature("split() with a delimiter that is not a string literal is not supported by the "
                        + dialect.name() + " dialect, whose split takes a regular expression");
            }
            String quoted = quoteJavaRegex(delim.constant().stringValue());
            writeDelim = () -> {
                if (parameterize) {
                    writeParam(quoted);
                } else {
                    dialect.writeStringLiteral(str, quoted);
                }
            };
        }

        if (call.args().size() < 2) {
            dialect.writeSplit(str, writeStr, writeDelim);
            return;
        }
        CelExpr limitExpr = call.args().get(1);
        if (limitExpr.getKind() != Kind.CONSTANT || limitExpr.constant().getKind() != CelConstant.Kind.INT64_VALUE) {
            // A limit known only at run time cannot choose between the forms.
            throw new ConversionException(ErrorMessages.UNSUPPORTED_EXPRESSION,
                    "split() with a limit that is not an integer literal is not supported");
        }
        long limit = limitExpr.constant().int64Value();
        if (limit < 0) {
            dialect.writeSplit(str, writeStr, writeDelim);
            return;
        }
        if (limit >= 2) {
            dialect.writeSplitWithLimit(str, writeStr, writeDelim, limit);
            return;
        }
        // 0 and 1 do not split, but a dialect with no split has no list to give either, so it
        // refuses them as it refuses any split.
        dialect.writeSplit(new StringBuilder(), () -> { }, () -> { });
        str.append("CASE WHEN ");
        writeStr.write();
        str.append(" IS NOT NULL THEN ");
        if (limit == 0) {
            dialect.writeEmptyTypedArray(str, "text");
        } else {
            dialect.writeArrayLiteralOpen(str);
            writeStr.write();
            dialect.writeArrayLiteralClose(str);
        }
        str.append(" END");
    }

    /**
     * Converts list.join() or list.join(delim) to ARRAY_TO_STRING.
     */
    private void callJoin(CelExpr expr) throws ConversionException {
        CelCall call = expr.call();
        CelExpr target = call.target().orElseThrow(() ->
                new ConversionException(ErrorMessages.INVALID_ARGUMENTS, "join() requires a target"));

        if (call.args().isEmpty()) {
            dialect.writeJoin(str, () -> visit(target), null);
        } else {
            CelExpr delim = call.args().get(0);
            dialect.writeJoin(str, () -> visit(target), () -> visit(delim));
        }
    }

    /**
     * Converts {@code "fmt".format([args...])} to the dialect's format function.
     * Mirrors upstream cel2sql: format string must be a constant, args must be a
     * list literal, only %s/%d/%f are supported, length is bounded.
     */
    private void callFormat(CelExpr expr) throws ConversionException {
        CelCall call = expr.call();
        CelExpr formatExpr;
        CelExpr argsExpr;
        if (call.target().isPresent()) {
            // Member form: "fmt".format(argsList) — exactly one argument expected.
            formatExpr = call.target().get();
            if (call.args().size() != 1) {
                throw new ConversionException(ErrorMessages.INVALID_ARGUMENTS,
                        "format() requires exactly one argument list, got " + call.args().size());
            }
            argsExpr = call.args().get(0);
        } else if (call.args().size() == 2) {
            // Free form: format(fmt, argsList) — exactly two arguments expected.
            formatExpr = call.args().get(0);
            argsExpr = call.args().get(1);
        } else {
            throw new ConversionException(ErrorMessages.INVALID_ARGUMENTS,
                    "format() requires a format string and exactly one arguments list");
        }

        if (!isStringLiteral(formatExpr)) {
            throw new ConversionException(ErrorMessages.UNSUPPORTED_EXPRESSION,
                    "format() requires a constant format string");
        }
        String formatString = formatExpr.constant().stringValue();
        if (formatString.length() > MAX_FORMAT_STRING_LENGTH) {
            throw new ConversionException(ErrorMessages.INVALID_ARGUMENTS,
                    "format() format string exceeds maximum length of " + MAX_FORMAT_STRING_LENGTH);
        }

        // Validate that every '%' begins a supported specifier (%%, %s, %d, %f).
        int placeholderCount = countAndValidateSpecifiers(formatString);

        if (argsExpr.getKind() != Kind.LIST) {
            throw new ConversionException(ErrorMessages.UNSUPPORTED_EXPRESSION,
                    "format() requires a constant list of arguments");
        }
        List<CelExpr> argElements = argsExpr.list().elements();
        if (argElements.size() != placeholderCount) {
            throw new ConversionException(ErrorMessages.INVALID_ARGUMENTS,
                    "format() argument count mismatch: format has " + placeholderCount
                            + " placeholders but got " + argElements.size() + " arguments");
        }

        List<com.spandigital.cel2sql.dialect.SqlWriter> writers = new ArrayList<>(argElements.size());
        for (CelExpr arg : argElements) {
            writers.add(() -> visit(arg));
        }
        dialect.writeFormat(str, formatString, writers);
    }

    private static int countAndValidateSpecifiers(String fmt) throws ConversionException {
        int count = 0;
        for (int i = 0; i < fmt.length(); i++) {
            char c = fmt.charAt(i);
            if (c != '%') continue;
            if (i + 1 >= fmt.length()) {
                throw new ConversionException(ErrorMessages.INVALID_ARGUMENTS,
                        "format() format string ends with '%'");
            }
            char next = fmt.charAt(i + 1);
            if (next == '%') {
                i++;  // literal percent
                continue;
            }
            if (next != 's' && next != 'd' && next != 'f') {
                throw new ConversionException(ErrorMessages.INVALID_ARGUMENTS,
                        "format() unsupported specifier '%" + next + "': only %s, %d, %f are allowed");
            }
            count++;
            i++;
        }
        return count;
    }

    // ========================================================================
    // Type Casting Functions
    // ========================================================================

    /**
     * Converts int(x), string(x), double(x), etc. to CAST(x AS TYPE).
     * Special handling for int(timestamp) -> EXTRACT(EPOCH FROM x), and for a boolean
     * argument, whose conversion to int and to string is not a plain cast on every dialect.
     */
    private void callCasting(CelExpr expr) throws ConversionException {
        CelCall call = expr.call();
        String fun = call.function();
        CelExpr arg = call.args().get(0);

        CelType argType = getType(arg);

        // Special case: int(timestamp) -> extract epoch
        if (TYPE_CONVERT_INT.equals(fun) || TYPE_CONVERT_UINT.equals(fun)) {
            if (isTimestampType(argType)) {
                dialect.writeEpochExtract(str, () -> visit(arg));
                return;
            }
        }

        // Special cases: int(bool) and string(bool), by the checked type of the argument
        if (isBoolType(argType)) {
            if (TYPE_CONVERT_INT.equals(fun)) {
                dialect.writeBoolToIntCast(str, () -> visit(arg));
                return;
            }
            if (TYPE_CONVERT_STRING.equals(fun)) {
                // A boolean literal cannot be NULL; anything else can, and its negation is
                // handed to the dialect so that NULL stays NULL.
                com.spandigital.cel2sql.dialect.SqlWriter writeNot = arg.getKind() == Kind.CONSTANT ? null : () -> {
                    str.append("NOT ");
                    boolean parens = isComplexOperator(arg);
                    if (parens) {
                        str.append('(');
                    }
                    visit(arg);
                    if (parens) {
                        str.append(')');
                    }
                };
                dialect.writeBoolToStringCast(str, () -> visit(arg), writeNot);
                return;
            }
        }

        str.append("CAST(");
        visit(arg);
        str.append(" AS ");
        dialect.writeTypeName(str, fun);
        str.append(')');
    }

    // ========================================================================
    // Duration Functions
    // ========================================================================

    /**
     * Converts duration("10s") to INTERVAL 10 SECOND.
     * Parses Go-style duration strings: h, m, s, ms, us, ns.
     */
    private void callDuration(CelExpr expr) throws ConversionException {
        CelCall call = expr.call();
        CelExpr arg = call.args().get(0);

        if (!isStringLiteral(arg)) {
            throw new ConversionException(ErrorMessages.INVALID_DURATION,
                    "duration() requires a string literal argument");
        }

        String durStr = arg.constant().stringValue();
        DurationComponents dc = parseDurationString(durStr);
        if (dc.nanos() % dialect.durationResolutionNanos() != 0) {
            // INTERVAL '0 MICROSECOND' would add nothing, and SQLite adds '+0.0015 seconds' as
            // 2 milliseconds (SPEC.md, "Durations finer than a dialect keeps").
            throw unsupportedFeature("duration(\"" + durStr + "\") is finer than the "
                    + dialect.name() + " dialect keeps: it must be a whole number of "
                    + (dialect.durationResolutionNanos() == 1_000L ? "microseconds" : "milliseconds"));
        }

        dialect.writeDuration(str, dc.value, dc.unit);
    }

    /**
     * Represents parsed duration components: {@code value} in the largest {@code unit} that
     * divides the duration, of {@code nanos} nanoseconds, evenly.
     */
    private record DurationComponents(long value, String unit, long nanos) {}

    /**
     * Parses a Go-style duration string like "10s", "1h30m", "500ms".
     * Converts to the largest unit that divides evenly.
     */
    private DurationComponents parseDurationString(String durStr) throws ConversionException {
        if (durStr == null || durStr.isEmpty()) {
            throw new ConversionException(ErrorMessages.INVALID_DURATION,
                    "empty duration string");
        }

        // Handle negative durations
        boolean negative = false;
        String input = durStr;
        if (input.startsWith("-")) {
            negative = true;
            input = input.substring(1);
        }

        long totalNanos = 0;
        Matcher matcher = DURATION_UNIT_PATTERN.matcher(input);
        boolean found = false;

        while (matcher.find()) {
            found = true;
            long val = Long.parseLong(matcher.group(1));
            String unit = matcher.group(2);
            switch (unit) {
                case "h" -> totalNanos += val * 3_600_000_000_000L;
                case "m" -> totalNanos += val * 60_000_000_000L;
                case "s" -> totalNanos += val * 1_000_000_000L;
                case "ms" -> totalNanos += val * 1_000_000L;
                case "us" -> totalNanos += val * 1_000L;
                case "ns" -> totalNanos += val;
            }
        }

        if (!found) {
            throw new ConversionException(ErrorMessages.INVALID_DURATION,
                    "cannot parse duration: " + durStr);
        }

        if (negative) {
            totalNanos = -totalNanos;
        }

        // Find the best unit
        if (totalNanos % 3_600_000_000_000L == 0) {
            return new DurationComponents(totalNanos / 3_600_000_000_000L, "HOUR", totalNanos);
        }
        if (totalNanos % 60_000_000_000L == 0) {
            return new DurationComponents(totalNanos / 60_000_000_000L, "MINUTE", totalNanos);
        }
        if (totalNanos % 1_000_000_000L == 0) {
            return new DurationComponents(totalNanos / 1_000_000_000L, "SECOND", totalNanos);
        }
        if (totalNanos % 1_000_000L == 0) {
            return new DurationComponents(totalNanos / 1_000_000L, "MILLISECOND", totalNanos);
        }
        // Not a whole number of microseconds: callDuration refuses it on every dialect.
        return new DurationComponents(totalNanos / 1_000L, "MICROSECOND", totalNanos);
    }

    // ========================================================================
    // Timestamp Functions
    // ========================================================================

    /**
     * Converts timestamp("2024-01-01T00:00:00Z") to CAST(expr AS TIMESTAMP WITH TIME ZONE).
     */
    private void callTimestampFromString(CelExpr expr) throws ConversionException {
        CelCall call = expr.call();
        CelExpr arg = call.args().get(0);
        if (call.args().size() == 2 && "DATETIME".equals(SqlTypes.dateTimeTypeName(getType(arg)))) {
            // timestamp(datetime, tz): the date and time in that time zone (SqlTypes).
            callSqlTypeFunction(expr);
            return;
        }

        if (isStringLiteral(arg)) {
            dialect.writeTimestampLiteralCast(str, arg.constant().stringValue(), () -> visit(arg));
            return;
        }
        if (isTimestampType(getType(arg))) {
            // timestamp(ts) of a timestamp is ts, written alone on every dialect: a cast is not the
            // identity everywhere, as MySQL's CAST(x AS DATETIME) rounds the fraction and SQLite's
            // datetime(x) drops it (SPEC.md, "Timestamp literals"). The call grouped its argument,
            // so an operator keeps that grouping in parentheses, as the Go library does:
            // created_at - timestamp(updated_at + d) is created_at - (updated_at + d).
            boolean grouped = arg.getKind() == Kind.CALL && !INDEX.equals(arg.call().function())
                    && isBinaryOrTernaryOperator(arg.call().function());
            if (!grouped) {
                visit(arg);
                return;
            }
            CelExpr outer = wholeExpr;
            wholeExpr = arg;
            try {
                str.append('(');
                visit(arg);
                str.append(')');
            } finally {
                wholeExpr = outer;
            }
            return;
        }
        if (isIntegerType(getType(arg))) {
            // timestamp(n) of an int is n seconds after the Unix epoch (SPEC.md, "Timestamps from
            // numbers"), written as the argument of a function.
            dialect.writeTimestampFromUnixSeconds(str, () -> writeUnixSeconds(arg));
            return;
        }
        dialect.writeTimestampCast(str, () -> visit(arg));
    }

    /**
     * Writes {@code n}, the int argument of {@code timestamp(n)}, as a whole expression. A JSON
     * int anywhere in its arithmetic, such as a value of a {@code map<string, int>} JSON
     * variable, is cast to the dialect's integer type ({@link Dialect#writeJSONInt},
     * {@link #jsonIntCast}), {@code CAST(string_int_map->>'one' AS BIGINT)}: BigQuery's
     * {@code TIMESTAMP_SECONDS} takes an {@code INT64} only (cel2sql-conformance SPEC.md, "JSON
     * numbers").
     */
    private void writeUnixSeconds(CelExpr arg) throws ConversionException {
        boolean outer = jsonIntCast;
        jsonIntCast = true;
        try {
            if (isJSONInt(arg)) {
                valueDepth++;
                try {
                    writeJSONIntValue(arg, () -> visit(arg));
                } finally {
                    valueDepth--;
                }
                return;
            }
            visitWhole(arg);
        } finally {
            jsonIntCast = outer;
        }
    }

    /** Whether {@code type} is an int or a uint. */
    private static boolean isIntegerType(CelType type) {
        return type != null && (type.kind() == CelKind.INT || type.kind() == CelKind.UINT);
    }

    /**
     * Converts {@code interval(n, PART)} (declared by {@link SqlTypes#library()}) to the dialect's
     * interval of {@code n} units. The unit must be one of {@link SqlTypes#DATE_PARTS}.
     */
    private void callInterval(CelExpr expr) throws ConversionException {
        CelCall call = expr.call();
        if (!SqlTypes.isInterval(getType(expr)) || call.args().size() != 2) {
            throw new ConversionException(ErrorMessages.UNSUPPORTED_EXPRESSION,
                    "unsupported function: interval");
        }
        CelExpr part = call.args().get(1);
        if (part.getKind() != Kind.IDENT || !isDatePartType(getType(part))
                || !SqlTypes.DATE_PARTS.contains(part.ident().name())) {
            throw new ConversionException(ErrorMessages.INVALID_ARGUMENTS,
                    "the unit of interval() must be one of " + SqlTypes.DATE_PARTS);
        }
        CelExpr count = call.args().get(0);
        dialect.writeInterval(str, () -> visit(count), part.ident().name());
    }

    /**
     * Converts the functions of {@link SqlTypes#library()} that build a date or time value:
     * {@code date()}, {@code time()}, {@code datetime()}, {@code current_date()},
     * {@code current_datetime()} and {@code timestamp(datetime, tz)}.
     */
    private void callSqlTypeFunction(CelExpr expr) throws ConversionException {
        CelCall call = expr.call();
        String fun = call.function();
        CelType result = getType(expr);
        boolean declared = TYPE_CONVERT_TIMESTAMP.equals(fun)
                ? isTimestampType(result)
                : SqlTypes.dateTimeTypeName(result) != null;
        if (!declared || call.target().isPresent()) {
            throw new ConversionException(ErrorMessages.UNSUPPORTED_EXPRESSION, "unsupported function: " + fun);
        }
        List<SqlWriter> args = new ArrayList<>();
        for (CelExpr arg : call.args()) {
            args.add(() -> visit(arg));
        }
        dialect.writeSqlTypeFunction(str, fun, args);
    }

    /**
     * Converts a SQL date or time value plus or minus an interval, each operand in parentheses
     * if it needs them beside {@code op}.
     */
    private void callDateIntervalOperation(CelExpr expr, CelExpr value, CelExpr interval, String op)
            throws ConversionException {
        dialect.writeDateIntervalArithmetic(str, op, SqlTypes.dateTimeTypeName(getType(value)),
                () -> visitMaybeNested(expr, value),
                () -> visitMaybeNested(expr, interval));
    }

    /** Converts a CEL timestamp plus or minus {@code interval(n, part)} ({@link Dialect#writeTimestampIntervalArithmetic}). */
    private void callTimestampIntervalOperation(CelExpr expr, CelExpr timestamp, CelExpr interval, String op)
            throws ConversionException {
        dialect.writeTimestampIntervalArithmetic(str, op,
                () -> visitMaybeNested(expr, timestamp),
                () -> visitMaybeNested(expr, interval));
    }

    private static boolean isDatePartType(CelType type) {
        return type != null && type.kind() == CelKind.OPAQUE && SqlTypes.DATE_PART.name().equals(type.name());
    }

    /**
     * Converts timestamp +/- duration to dialect timestamp arithmetic ({@link #writeTimestampMoves}).
     * A timestamp that is itself an operator expression keeps its grouping.
     */
    private void callTimestampOperation(CelExpr expr, CelExpr timestamp, CelExpr duration, String op)
            throws ConversionException {
        writeTimestampMoves(expr, () -> visitMaybeNested(expr, timestamp), duration, op);
    }

    /**
     * Writes the timestamp {@code writeTimestamp} writes, an operand of {@code expr}, moved by
     * {@code duration} with {@code op}. A sum or difference of durations moves it by each in turn,
     * with the sign each has in the whole ({@link #durationSteps}; cel2sql-conformance SPEC.md,
     * "Durations"): {@code x - (d1 + d2)} is {@code x - d1 - d2}, and the calls nest where the
     * dialect writes a function, {@code TIMESTAMP_SUB(TIMESTAMP_SUB(x, d1), d2)}. A duration
     * literal is a move by {@link Dialect#writeTimestampArithmetic}; any other duration, such as a
     * conditional, by {@link Dialect#writeTimestampMoveByValue}, in parentheses if it is an
     * operator expression.
     */
    private void writeTimestampMoves(CelExpr expr, SqlWriter writeTimestamp, CelExpr duration, String op)
            throws ConversionException {
        List<DurationStep> steps = new ArrayList<>();
        durationSteps(duration, op, depth, steps);
        SqlWriter moved = writeTimestamp;
        for (DurationStep step : steps) {
            SqlWriter base = moved;
            SqlWriter writeDuration = () -> {
                int saved = depth;
                depth = step.depth();
                try {
                    visitMaybeNested(expr, step.duration(), true);
                } finally {
                    depth = saved;
                }
            };
            moved = isDurationLiteral(step.duration())
                    ? () -> dialect.writeTimestampArithmetic(str, step.op(), base, writeDuration)
                    : () -> dialect.writeTimestampMoveByValue(str, step.op(), base, writeDuration);
        }
        moved.write();
    }

    /**
     * A duration a timestamp is moved by, with its sign in the whole, visited at {@code depth}
     * (the depth of its parent node, which {@link #visit} counts one more than).
     */
    private record DurationStep(String op, CelExpr duration, int depth) {
    }

    /**
     * Adds to {@code out} the durations that {@code duration}, at the depth {@code at} of its
     * parent, moves a timestamp by with {@code op}: a sum or difference of two durations gives
     * those of each operand in turn, the right operand of a difference with the other sign;
     * anything else is one step. Each sum entered counts one level toward the depth limit and runs
     * the checks of {@link #visit} ({@link #checkLimits}), as visiting it would.
     */
    private void durationSteps(CelExpr duration, String op, int at, List<DurationStep> out)
            throws ConversionException {
        if (!isDurationSum(duration)) {
            out.add(new DurationStep(op, duration, at));
            return;
        }
        int saved = depth;
        depth = at + 1;
        try {
            checkLimits();
        } finally {
            depth = saved;
        }
        CelCall call = duration.call();
        durationSteps(call.args().get(0), op, at + 1, out);
        String rhsOp = SUBTRACT.equals(call.function()) ? ("+".equals(op) ? "-" : "+") : op;
        durationSteps(call.args().get(1), rhsOp, at + 1, out);
    }

    /** Whether {@code expr} is {@code d1 + d2} or {@code d1 - d2} of two durations. */
    private boolean isDurationSum(CelExpr expr) {
        if (expr.getKind() != Kind.CALL || expr.call().args().size() != 2) {
            return false;
        }
        String fun = expr.call().function();
        return (ADD.equals(fun) || SUBTRACT.equals(fun))
                && isDurationType(getType(expr.call().args().get(0)))
                && isDurationType(getType(expr.call().args().get(1)));
    }

    /** Whether {@code expr} is {@code duration(s)} of a string literal. */
    private boolean isDurationLiteral(CelExpr expr) {
        return expr.getKind() == Kind.CALL && "duration".equals(expr.call().function())
                && expr.call().target().isEmpty() && expr.call().args().size() == 1
                && isStringLiteral(expr.call().args().get(0));
    }

    /**
     * Fails where the dialect has no duration value ({@link Dialect#supportsDurationValues}) and
     * {@code lhs} and {@code rhs} are both durations: {@code duration("10s") + duration("1s")} is
     * not a value there, so neither it nor a shift by it can be written (cel2sql-conformance
     * SPEC.md, "Durations outside timestamp arithmetic").
     */
    private void checkDurationArithmetic(CelType lhsType, CelType rhsType) throws ConversionException {
        if (!dialect.supportsDurationValues() && isDurationType(lhsType) && isDurationType(rhsType)) {
            throw unsupportedFeature("arithmetic on two durations is not supported by the " + dialect.name()
                    + " dialect, which has no interval value");
        }
    }

    /**
     * Marks {@code lhs} and {@code rhs}, the operands of a comparison, to be written through
     * {@link Dialect#writeTimestampComparisonOperand} where both are timestamps and the dialect
     * compares timestamps by value (cel2sql-conformance SPEC.md, "Timestamp comparisons on
     * SQLite"). {@link #visit} writes a marked operand wherever the comparison writes it.
     */
    private void markTimestampComparisonOperands(CelExpr lhs, CelExpr rhs) {
        if (dialect.comparesTimestampsByValue() && isTimestampType(getType(lhs)) && isTimestampType(getType(rhs))) {
            timestampComparisonOperands.add(lhs.id());
            timestampComparisonOperands.add(rhs.id());
        }
    }

    /**
     * Writes {@code expr}, a marked operand of a comparison of two timestamps, through
     * {@link Dialect#writeTimestampComparisonOperand}. {@link #visit} has entered {@code expr}.
     *
     * <p>The operand is normalized from the top down: a timestamp moved by a duration,
     * {@code x + d}, {@code x - d} or {@code d + x}, or by an interval, {@code x + i} or
     * {@code x - i}, gives a move and goes on with {@code x}, and
     * {@code timestamp(ts)} of a timestamp, an identity cast, goes on with {@code ts}, in any
     * order ({@code timestamp(created_at + d) - e}). Each step enters a child of the node before
     * it, so it counts one level toward the depth limit and runs the checks of {@link #visit}
     * ({@link #checkLimits}), as visiting that child would; a duration is written at the depth of
     * its own parent. What is left is described by {@link #timestampOperand}.</p>
     *
     * <p>The mark is lifted while {@code expr} is written, so that writing it as it otherwise is
     * does not come back here, and put back after, as an operand may be written more than
     * once.</p>
     */
    private void writeTimestampComparisonOperand(CelExpr expr) throws ConversionException {
        timestampComparisonOperands.remove(expr.id());
        int start = depth;
        try {
            List<Dialect.TimestampMove> moves = new ArrayList<>();
            CelExpr ts = expr;
            while (true) {
                CelExpr next = timestampMoveBase(ts);
                if (next != null) {
                    moves.addAll(0, timestampMoves(ts, next));
                } else {
                    next = identityTimestampCastArg(ts);
                    if (next == null) {
                        break;
                    }
                }
                ts = next;
                depth++;
                checkLimits();
            }
            dialect.writeTimestampComparisonOperand(str, timestampOperand(ts, moves));
        } finally {
            depth = start;
            timestampComparisonOperands.add(expr.id());
        }
    }

    /**
     * The timestamp {@code x} that {@code expr} moves, where it is a timestamp plus or minus a
     * duration, {@code x + d}, {@code x - d} or {@code d + x}; null otherwise.
     */
    private CelExpr timestampMoveBase(CelExpr expr) {
        if (expr.getKind() != Kind.CALL || expr.call().args().size() != 2) {
            return null;
        }
        String fun = expr.call().function();
        if (!ADD.equals(fun) && !SUBTRACT.equals(fun)) {
            return null;
        }
        CelExpr lhs = expr.call().args().get(0);
        CelExpr rhs = expr.call().args().get(1);
        if (isTimestampType(getType(lhs)) && (isDurationType(getType(rhs)) || SqlTypes.isInterval(getType(rhs)))) {
            return lhs;
        }
        if (ADD.equals(fun) && isDurationType(getType(lhs)) && isTimestampType(getType(rhs))) {
            return rhs;
        }
        return null;
    }

    /**
     * The moves of {@code expr}, the timestamp {@code base} plus or minus a duration
     * ({@link #timestampMoveBase}): one, or one for each duration of a sum or difference of
     * durations, in turn ({@link #durationSteps}). The duration is a child of {@code expr}, and is
     * visited at the depth of {@code expr} (a duration of a sum, at the depth of its sum),
     * whatever depth the normalization has reached when it is written. An operator expression,
     * such as a conditional, is in parentheses: SQLite's {@code julianday(x, (CASE ... END))}.
     */
    private List<Dialect.TimestampMove> timestampMoves(CelExpr expr, CelExpr base) throws ConversionException {
        CelExpr lhs = expr.call().args().get(0);
        CelExpr duration = lhs == base ? expr.call().args().get(1) : lhs;
        String op = ADD.equals(expr.call().function()) ? "+" : "-";
        if (SqlTypes.isInterval(getType(duration))) {
            return List.of(new Dialect.TimestampMove(op, writeAtDepth(duration, depth), true));
        }
        List<DurationStep> steps = new ArrayList<>();
        durationSteps(duration, op, depth, steps);
        List<Dialect.TimestampMove> moves = new ArrayList<>();
        for (DurationStep step : steps) {
            moves.add(new Dialect.TimestampMove(step.op(), writeAtDepth(step.duration(), step.depth()), false));
        }
        return moves;
    }

    /**
     * A writer of {@code expr} visited at the depth {@code at} of its parent, in parentheses if it
     * is an operator expression.
     */
    private SqlWriter writeAtDepth(CelExpr expr, int at) {
        return () -> {
            int saved = depth;
            depth = at;
            CelExpr outer = wholeExpr;
            try {
                if (isComplexOperator(expr)) {
                    wholeExpr = expr;
                    str.append('(');
                    visit(expr);
                    str.append(')');
                } else {
                    visit(expr);
                }
            } finally {
                wholeExpr = outer;
                depth = saved;
            }
        };
    }

    /** The argument {@code ts} of {@code expr}, where it is {@code timestamp(ts)} of a timestamp; null otherwise. */
    private CelExpr identityTimestampCastArg(CelExpr expr) {
        if (!isTimestampCall(expr)) {
            return null;
        }
        CelExpr arg = expr.call().args().get(0);
        return isTimestampType(getType(arg)) ? arg : null;
    }

    /** Whether {@code expr} is {@code timestamp(x)}, one argument and no target. */
    private static boolean isTimestampCall(CelExpr expr) {
        return expr.getKind() == Kind.CALL && TYPE_CONVERT_TIMESTAMP.equals(expr.call().function())
                && expr.call().target().isEmpty() && expr.call().args().size() == 1;
    }

    /**
     * Describes the timestamp {@code expr}, moved by {@code moves}, for
     * {@link Dialect#writeTimestampComparisonOperand}. {@code timestamp(x)} that is not of a
     * timestamp is written as {@code x} alone: a literal, with its text, and any other value, a
     * string that is not a literal or a {@code dyn} JSON value such as {@code page.seen}, since
     * the dialect's cast of one, SQLite's {@code datetime(x)}, drops its fraction of a second
     * before the comparison reads it (cel2sql-conformance SPEC.md, "Timestamp comparisons on
     * SQLite"). Anything else, entered already by {@link #visit} or by
     * {@link #writeTimestampComparisonOperand}, is written by {@link #visitKind} at its own depth,
     * without being counted again.
     */
    private Dialect.TimestampOperand timestampOperand(CelExpr expr, List<Dialect.TimestampMove> moves) {
        if (isTimestampCall(expr)) {
            CelExpr arg = expr.call().args().get(0);
            if (isStringLiteral(arg)) {
                return new Dialect.TimestampOperand(() -> visit(arg), arg.constant().stringValue(), moves);
            }
            if (isIntegerType(getType(arg))) {
                return new Dialect.TimestampOperand(() -> writeUnixSeconds(arg), null, moves, true);
            }
            if (!isTimestampType(getType(arg))) {
                return new Dialect.TimestampOperand(() -> visit(arg), null, moves);
            }
        }
        int at = depth;
        return new Dialect.TimestampOperand(() -> {
            int saved = depth;
            depth = at;
            try {
                visitKind(expr);
            } finally {
                depth = saved;
            }
        }, null, moves);
    }

    /**
     * Writes the timestamp of an accessor given a time zone. An operator expression, such as a
     * timestamp moved by a duration or an interval, is in parentheses, as the zone the dialect
     * writes after it ({@code AT TIME ZONE}) would otherwise apply to its last operand only.
     */
    private void visitZonedTarget(CelExpr target) throws ConversionException {
        boolean grouped = target.getKind() == Kind.CALL && !INDEX.equals(target.call().function())
                && isBinaryOrTernaryOperator(target.call().function());
        if (!grouped) {
            visit(target);
            return;
        }
        CelExpr outer = wholeExpr;
        wholeExpr = target;
        try {
            str.append('(');
            visit(target);
            str.append(')');
        } finally {
            wholeExpr = outer;
        }
    }

    /**
     * Converts getFullYear(), getMonth(), etc. to EXTRACT(PART FROM expr).
     */
    private void callExtractFromTimestamp(CelExpr expr) throws ConversionException {
        CelCall call = expr.call();
        String fun = call.function();
        CelExpr target = call.target().orElseThrow(() ->
                new ConversionException(ErrorMessages.INVALID_ARGUMENTS,
                        fun + "() requires a target"));

        String part = mapTimeFunctionToPart(fun);

        if (isDurationType(getType(target))) {
            writeDurationTotal(target, part);
            return;
        }

        // Check for timezone argument
        if (!call.args().isEmpty()) {
            CelExpr tz = call.args().get(0);
            // AT TIME ZONE binds more tightly than any binary operator: an infix shift is
            // grouped, (created_at + INTERVAL '1 HOUR') AT TIME ZONE 'UTC'.
            dialect.writeExtract(str, part, () -> visitZonedTarget(target), () -> visit(tz));
        } else {
            dialect.writeExtract(str, part, () -> visit(target), null);
        }

        // CEL counts these three from zero; SQL counts them from one.
        if (ZERO_BASED_ACCESSORS.contains(fun)) {
            str.append(" - 1");
        }
    }

    /**
     * Writes {@code getHours()}, {@code getMinutes()}, {@code getSeconds()} or
     * {@code getMilliseconds()} of a duration: the whole number of the unit in it, truncated
     * toward zero, by {@link Dialect#writeDurationTotal} (cel2sql-conformance SPEC.md, "Duration
     * accessors"). It reads a duration as a value, and fails where the dialect has none
     * ({@link Dialect#supportsDurationValues}).
     */
    private void writeDurationTotal(CelExpr duration, String part) throws ConversionException {
        if (!dialect.supportsDurationValues()) {
            throw unsupportedFeature("an accessor of a duration is not supported by the "
                    + dialect.name() + " dialect, which has no duration value");
        }
        boolean compound = duration.getKind() == Kind.CALL
                && isBinaryOrTernaryOperator(duration.call().function())
                && !INDEX.equals(duration.call().function());
        dialect.writeDurationTotal(str, part, () -> visitWhole(duration), compound);
    }

    /** The accessors whose CEL result is one less than the SQL field: 0 for January, and so on. */
    private static final Set<String> ZERO_BASED_ACCESSORS =
            Set.of(TIME_GET_MONTH, TIME_GET_DAY_OF_MONTH, TIME_GET_DAY_OF_YEAR);

    /** Every timestamp accessor: the functions {@link #callExtractFromTimestamp} converts. */
    private static final Set<String> ACCESSORS = Set.of(
            TIME_GET_FULL_YEAR, TIME_GET_MONTH, TIME_GET_DATE, TIME_GET_HOURS, TIME_GET_MINUTES,
            TIME_GET_SECONDS, TIME_GET_MILLISECONDS, TIME_GET_DAY_OF_YEAR, TIME_GET_DAY_OF_MONTH,
            TIME_GET_DAY_OF_WEEK);

    private static final Set<String> ARITHMETIC_OPERATORS = Set.of(ADD, SUBTRACT, MULTIPLY, DIVIDE, MODULO, NEGATE);

    /**
     * Reports whether {@code child} is an accessor that must be parenthesized as an operand of
     * {@code parent}: one whose SQL is more than one term, as an operand of an arithmetic
     * operator. {@code created_at.getMonth() * 2} is {@code (EXTRACT(MONTH FROM created_at) - 1) * 2}.
     * It depends on the SQL written, not on the accessor's name: the {@code - 1} this converter
     * appends, or a form the dialect reports compound ({@link Dialect#isCompoundExtract}). An
     * accessor of one term, or one the dialect writes in parentheses already, gets none, and
     * beside a comparison no accessor needs them.
     */
    private boolean isCompoundAccessorIn(CelExpr parent, CelExpr child) throws ConversionException {
        if (parent.getKind() != Kind.CALL || child.getKind() != Kind.CALL) return false;
        if (!ARITHMETIC_OPERATORS.contains(parent.call().function())) return false;
        CelCall call = child.call();
        String fun = call.function();
        if (!ACCESSORS.contains(fun) || call.target().isEmpty()) return false;
        if (isCastAccessor(child)) return false;
        if (isDurationType(getType(call.target().get()))) return dialect.isCompoundDurationTotal();
        return ZERO_BASED_ACCESSORS.contains(fun) || dialect.isCompoundExtract(mapTimeFunctionToPart(fun));
    }

    /**
     * Maps CEL time function names to SQL EXTRACT parts.
     */
    private String mapTimeFunctionToPart(String fun) throws ConversionException {
        return switch (fun) {
            case TIME_GET_FULL_YEAR -> "YEAR";
            case TIME_GET_MONTH -> "MONTH";
            case TIME_GET_DATE, TIME_GET_DAY_OF_MONTH -> "DAY";
            case TIME_GET_HOURS -> "HOUR";
            case TIME_GET_MINUTES -> "MINUTE";
            case TIME_GET_SECONDS -> "SECOND";
            case TIME_GET_MILLISECONDS -> "MILLISECOND";
            case TIME_GET_DAY_OF_YEAR -> "DOY";
            case TIME_GET_DAY_OF_WEEK -> "DOW";
            default -> throw new ConversionException(
                    ErrorMessages.INVALID_TIMESTAMP_OP,
                    "unsupported time function: " + fun);
        };
    }

    // ========================================================================
    // visitList - List (Array) Literals
    // ========================================================================

    /**
     * Converts a CEL list literal [a, b, c] to SQL ARRAY[a, b, c].
     */
    private void visitList(CelExpr expr) throws ConversionException {
        CelList list = expr.list();
        ImmutableList<CelExpr> elements = list.elements();

        if (elements.isEmpty()) {
            // Empty list: need to check type for typed empty array
            CelType type = getType(expr);
            if (isListType(type) && type instanceof ListType lt && lt.hasElemType()) {
                String elemTypeName = celTypeToSqlTypeName(lt.elemType());
                dialect.writeEmptyTypedArray(str, elemTypeName);
            } else {
                dialect.writeArrayLiteralOpen(str);
                dialect.writeArrayLiteralClose(str);
            }
            return;
        }

        dialect.writeArrayLiteralOpen(str);
        for (int i = 0; i < elements.size(); i++) {
            if (i > 0) {
                str.append(", ");
            }
            visit(elements.get(i));
        }
        dialect.writeArrayLiteralClose(str);
    }

    /**
     * Maps a CelType to a SQL type name for empty array creation.
     */
    private String celTypeToSqlTypeName(CelType type) {
        if (type == null) return "TEXT";
        return switch (type.kind()) {
            case BOOL -> "BOOLEAN";
            case INT -> "BIGINT";
            case UINT -> "BIGINT";
            case DOUBLE -> "DOUBLE PRECISION";
            case STRING -> "TEXT";
            case BYTES -> "BYTEA";
            case TIMESTAMP -> "TIMESTAMP WITH TIME ZONE";
            default -> "TEXT";
        };
    }

    // ========================================================================
    // visitStruct - Struct (Message) Literals
    // ========================================================================

    /**
     * Converts a struct/message literal to SQL ROW(...).
     */
    private void visitStruct(CelExpr expr) throws ConversionException {
        CelStruct s = expr.struct();
        visitStructMsg(s);
    }

    /**
     * Writes a struct message as SQL ROW(field1, field2, ...).
     */
    private void visitStructMsg(CelStruct s) throws ConversionException {
        dialect.writeStructOpen(str);
        ImmutableList<CelStruct.Entry> entries = s.entries();
        for (int i = 0; i < entries.size(); i++) {
            if (i > 0) {
                str.append(", ");
            }
            visit(entries.get(i).value());
        }
        dialect.writeStructClose(str);
    }

    // ========================================================================
    // visitStructMap - Map Literals
    // ========================================================================

    /**
     * Converts a map literal {k1: v1, k2: v2} to a SQL expression.
     * For PostgreSQL, this generates jsonb_build_object(k1, v1, k2, v2).
     */
    private void visitStructMap(CelExpr expr) throws ConversionException {
        CelMap m = expr.map();
        ImmutableList<CelMap.Entry> entries = m.entries();

        if (entries.isEmpty()) {
            str.append("'{}'::jsonb");
            return;
        }

        str.append("jsonb_build_object(");
        for (int i = 0; i < entries.size(); i++) {
            if (i > 0) {
                str.append(", ");
            }
            visit(entries.get(i).key());
            str.append(", ");
            visit(entries.get(i).value());
        }
        str.append(')');
    }

    // ========================================================================
    // visitComprehension - Comprehensions (all, exists, exists_one, map, filter)
    // ========================================================================

    /**
     * Visits a comprehension expression. Identifies the comprehension pattern and
     * dispatches to the appropriate handler.
     */
    private void visitComprehension(CelExpr expr) throws ConversionException {
        visitComprehension(expr, false);
    }

    /**
     * Visits a comprehension; {@code negated} (only where the dialect pushes negation down)
     * writes the negation of an {@code exists()} that the dialect writes as a field predicate.
     */
    private void visitComprehension(CelExpr expr, boolean negated) throws ConversionException {
        enterComprehension();
        try {
            CelComprehension comp = expr.comprehension();
            ComprehensionKind kind = identifyComprehension(comp);

            // Over [] exists(), exists_one() and all() are constants (SPEC.md, "Empty lists");
            // where one is a condition, visitPredicate has written it already.
            Boolean constant = emptyListComprehensionValue(comp);
            if (constant != null) {
                checkConstantNames(expr);
                str.append(constant ^ negated ? "TRUE" : "FALSE");
                return;
            }
            // The binding is written even where the body never reads it, so it meets the alias
            // limit too (SPEC.md, "Limits", "Identifier length").
            dialect.validateLoopVariableName(comp.iterVar());

            if (dialect.existsAsFieldPredicate()) {
                if (kind != ComprehensionKind.EXISTS) {
                    throw unsupportedComprehension(kind.name().toLowerCase(java.util.Locale.ROOT)
                            + "() has no form without a subquery");
                }
                writeExistsAsFieldPredicate(comp, negated, topExprs.contains(expr.id()));
                return;
            }
            if (negated) {
                throw unsupportedComprehension("a negated comprehension");
            }
            if (dialect.writesComprehensionsAsHigherOrderFunctions()) {
                withElementMode(comp, () -> writeHigherOrderComprehension(comp, kind, expr.id()));
                return;
            }

            withElementMode(comp, () -> {
                if (!dialect.supportsSubqueryExpressions()
                        && (kind == ComprehensionKind.EXISTS_ONE || kind == ComprehensionKind.MAP
                            || kind == ComprehensionKind.FILTER)) {
                    throw ConversionException.of("Unsupported dialect feature",
                            kind.name().toLowerCase(java.util.Locale.ROOT) + " comprehension requires a subquery "
                                    + "expression, which the " + dialect.name() + " dialect does not support");
                }
                switch (kind) {
                    case ALL -> writeExistsOrAll(comp, true, expr.id());
                    case EXISTS -> writeExistsOrAll(comp, false, expr.id());
                    case EXISTS_ONE -> visitComprehensionExistsOne(comp, expr.id());
                    case MAP -> visitComprehensionMap(comp);
                    case FILTER -> visitComprehensionFilter(comp);
                    default -> throw new ConversionException(
                            ErrorMessages.UNSUPPORTED_COMPREHENSION,
                            "unsupported comprehension pattern");
                }
            });
        } finally {
            comprehensionDepth--;
        }
    }

    // ========================================================================
    // exists() without a subquery (Dialect.existsAsFieldPredicate)
    // ========================================================================

    private ConversionException unsupportedComprehension(String what) {
        return unsupportedFeature(what + " is not supported by the " + dialect.name() + " dialect");
    }

    /** What the elements of a list are, for {@link #writeExistsAsFieldPredicate}. */
    private enum ElementKind { SCALAR, OBJECT, UNKNOWN }

    /**
     * One comparison of the element of a comprehension, or of a field path of it ({@code keys}),
     * with a constant; {@code function} is the operator with the element on the left.
     */
    private record ElementComparison(String function, List<String> keys, CelExpr constant) {}

    /**
     * Writes {@code exists()} as a predicate on the list itself (cel2sql-conformance SPEC.md,
     * "OpenSearch", "Comprehensions"):
     * <ul>
     *   <li>over a list literal, the {@code OR} of the predicate with each element in place of
     *       the variable, in parentheses;</li>
     *   <li>over a list of scalars (a field), one comparison of the element with a constant: that
     *       comparison on the field, the field on the left; {@code NOT} before it when
     *       {@code negated};</li>
     *   <li>over a list of objects (a field), one comparison of a field of the element with a
     *       constant: that comparison on {@link Dialect#writeNestedField}.</li>
     * </ul>
     * A list held in JSON compared with a number is a JSON number ({@link Dialect#writeJSONNumber}).
     * Anything else fails with "Unsupported dialect feature".
     */
    private void writeExistsAsFieldPredicate(CelComprehension comp, boolean negated, boolean top)
            throws ConversionException {
        CelExpr range = comp.iterRange();
        String iterVar = comp.iterVar();
        CelExpr predicate = extractComprehensionPredicate(comp.loopCondition(), comp.loopStep());
        if (containsComprehension(predicate)) {
            throw unsupportedComprehension("a comprehension inside another");
        }
        if (range.getKind() == Kind.LIST) {
            if (negated) {
                throw unsupportedComprehension("a negated exists() over a list literal");
            }
            List<CelExpr> elements = range.list().elements();
            if (elements.isEmpty()) {
                throw unsupportedComprehension("exists() over an empty list");
            }
            if (top) {
                // Operands of OR: at the top if the exists() is.
                topExprs.add(predicate.id());
            }
            str.append('(');
            for (int i = 0; i < elements.size(); i++) {
                if (i > 0) {
                    str.append(" OR ");
                }
                visitPredicate(substituteIdent(predicate, iterVar, elements.get(i)));
            }
            str.append(')');
            return;
        }
        if (valueDepth > 0) {
            // Over a list held in a field, exists() is a query on a multi-valued or nested field,
            // and has no value in the script a conditional or a comparison runs as (SPEC.md,
            // "Conditionals").
            throw unsupportedComprehension("exists() over a list held in a field used as a value");
        }
        if (negated && isJSONKeyList(range)) {
            // A missing list and an empty one both have no values, and the must_not of NOT
            // selects both (SPEC.md, "Missing keys and JSON null").
            throw unsupportedComprehension("a negated exists() over a list read from a JSON key");
        }
        if (negated && (isNativeListColumn(range) || isRepeatedJSONField(range))) {
            // A NULL list and an empty one both have no values, and the must_not of NOT selects
            // both (SPEC.md, "NULL list columns").
            throw unsupportedComprehension("a negated exists() over a list column");
        }
        ElementComparison comparison = elementComparison(iterVar, predicate);
        if (comparison == null || !isFieldPath(range)) {
            throw unsupportedComprehension("exists() other than one comparison of the element, or of a field of "
                    + "it, with a constant over a field");
        }
        ElementKind kind = elementKind(range);
        SqlWriter writeField;
        if (comparison.keys().isEmpty()) {
            if (kind == ElementKind.OBJECT) {
                throw unsupportedComprehension("exists() comparing an object element as a whole");
            }
            writeField = () -> visit(range);
            if (negated) {
                str.append("NOT ");
            }
        } else {
            if (kind == ElementKind.SCALAR) {
                throw unsupportedComprehension("exists() reading a field of a scalar element");
            }
            if (negated) {
                // The must_not of NOT selects a document with an element that lacks the field.
                throw unsupportedComprehension("a negated exists() over a list of objects");
            }
            for (String key : comparison.keys()) {
                dialect.validateJSONKey(key);
            }
            SqlWriter writePath = () -> {
                visit(range);
                for (String key : comparison.keys()) {
                    str.append('.').append(key);
                }
            };
            writeField = () -> dialect.writeNestedField(str, writePath, () -> visit(range));
        }
        CelExpr constant = comparison.constant();
        boolean number = constant.constant().getKind() != CelConstant.Kind.STRING_VALUE;
        if (number && isJSONArrayRange(range)) {
            dialect.writeJSONNumber(str, writeField);
        } else {
            writeField.write();
        }
        str.append(' ').append(REVERSE_BINARY_OP_MAP.get(comparison.function())).append(' ');
        visit(constant);
    }

    /**
     * For a predicate that is one comparison ({@code == < <= > >=}) of the element
     * {@code iterVar}, or of a field path of it, with a string or number literal: the operator
     * with the element on the left ({@code 5 < x} is {@code x > 5}), the keys and the literal.
     * Null for anything else.
     */
    private ElementComparison elementComparison(String iterVar, CelExpr predicate) {
        if (predicate.getKind() != Kind.CALL || predicate.call().args().size() != 2) {
            return null;
        }
        String fun = predicate.call().function();
        if (!MIRRORED_COMPARISONS.containsKey(fun)) {
            return null;
        }
        CelExpr lhs = predicate.call().args().get(0);
        CelExpr rhs = predicate.call().args().get(1);
        List<String> keys = elementKeys(lhs, iterVar);
        if (keys != null && isNumberOrStringLiteral(rhs)) {
            return new ElementComparison(fun, keys, rhs);
        }
        keys = elementKeys(rhs, iterVar);
        if (keys != null && isNumberOrStringLiteral(lhs)) {
            return new ElementComparison(MIRRORED_COMPARISONS.get(fun), keys, lhs);
        }
        return null;
    }

    /** No keys for the variable {@code iterVar} itself, its field names for {@code iterVar.a.b}, else null. */
    private static List<String> elementKeys(CelExpr expr, String iterVar) {
        List<String> keys = new ArrayList<>();
        CelExpr cur = expr;
        while (cur.getKind() == Kind.SELECT && !cur.select().testOnly()) {
            keys.add(0, cur.select().field());
            cur = cur.select().operand();
        }
        return cur.getKind() == Kind.IDENT && cur.ident().name().equals(iterVar) ? keys : null;
    }

    /** Whether {@code expr} is an identifier, or a chain of field selections on one: a field. */
    private boolean isFieldPath(CelExpr expr) {
        CelExpr cur = expr;
        while (cur.getKind() == Kind.SELECT && !cur.select().testOnly()) {
            cur = cur.select().operand();
        }
        return cur.getKind() == Kind.IDENT && !iterVars.contains(cur.ident().name());
    }

    /**
     * What the elements of the list {@code range} are: from its CEL element type (a struct or a
     * map is an object, a primitive a scalar), then for a column from its schema
     * ({@code elementType} json, jsonb or nested, or a nested schema, is an object; another
     * {@code elementType} a scalar), and {@link ElementKind#UNKNOWN} where nothing says, as for a
     * list in JSON, typed {@code dyn}. A map is no list: its {@code exists()} ranges over keys.
     */
    private ElementKind elementKind(CelExpr range) throws ConversionException {
        CelType type = getType(range);
        if (type != null && type.kind() == CelKind.MAP) {
            throw unsupportedComprehension("exists() over the keys of a map");
        }
        if (type instanceof ListType listType) {
            switch (listType.elemType().kind()) {
                case STRUCT, MAP -> {
                    return ElementKind.OBJECT;
                }
                case BOOL, INT, UINT, DOUBLE, STRING, BYTES, TIMESTAMP, DURATION -> {
                    return ElementKind.SCALAR;
                }
                default -> { }
            }
        }
        if (!shouldUseJSONPath(range)) {
            TableAndField tf = getTableAndFieldFromSelectChain(range);
            boolean column = range.getKind() == Kind.IDENT
                    || (range.getKind() == Kind.SELECT && range.select().operand().getKind() == Kind.IDENT);
            FieldSchema fieldSchema = column && tf != null ? findFieldSchema(tf.table, tf.field) : null;
            if (fieldSchema != null && fieldSchema.repeated()) {
                String elementType = fieldSchema.elementType().strip().toLowerCase(java.util.Locale.ROOT);
                if (!fieldSchema.schema().isEmpty() || elementType.equals("json") || elementType.equals("jsonb")
                        || elementType.equals("nested")) {
                    return ElementKind.OBJECT;
                }
                if (!elementType.isEmpty()) {
                    return ElementKind.SCALAR;
                }
            }
        }
        return ElementKind.UNKNOWN;
    }

    /** Whether {@code expr} holds a comprehension anywhere in it. */
    private static boolean containsComprehension(CelExpr expr) {
        return switch (expr.getKind()) {
            case COMPREHENSION -> true;
            case SELECT -> containsComprehension(expr.select().operand());
            case CALL -> (expr.call().target().isPresent() && containsComprehension(expr.call().target().get()))
                    || expr.call().args().stream().anyMatch(Converter::containsComprehension);
            case LIST -> expr.list().elements().stream().anyMatch(Converter::containsComprehension);
            case MAP -> expr.map().entries().stream()
                    .anyMatch(e -> containsComprehension(e.key()) || containsComprehension(e.value()));
            case STRUCT -> expr.struct().entries().stream().anyMatch(e -> containsComprehension(e.value()));
            default -> false;
        };
    }

    /**
     * A copy of {@code expr} with every identifier {@code name} replaced by {@code replacement}.
     * Each node keeps its id, so its checked type is unchanged. A comprehension is never inside
     * (see {@link #containsComprehension}); a map or struct literal that uses the name fails.
     */
    private static CelExpr substituteIdent(CelExpr expr, String name, CelExpr replacement) throws ConversionException {
        switch (expr.getKind()) {
            case IDENT -> {
                return expr.ident().name().equals(name) ? replacement : expr;
            }
            case SELECT -> {
                CelSelect sel = expr.select();
                return expr.toBuilder().setSelect(sel.toBuilder()
                        .setOperand(substituteIdent(sel.operand(), name, replacement)).build()).build();
            }
            case CALL -> {
                CelCall call = expr.call();
                Optional<CelExpr> target = call.target().isPresent()
                        ? Optional.of(substituteIdent(call.target().get(), name, replacement))
                        : Optional.empty();
                ImmutableList.Builder<CelExpr> args = ImmutableList.builder();
                for (CelExpr arg : call.args()) {
                    args.add(substituteIdent(arg, name, replacement));
                }
                return CelExpr.ofCall(expr.id(), target, call.function(), args.build());
            }
            case LIST -> {
                CelList.Builder list = expr.list().toBuilder();
                for (int i = 0; i < expr.list().elements().size(); i++) {
                    list.setElement(i, substituteIdent(expr.list().elements().get(i), name, replacement));
                }
                return expr.toBuilder().setList(list.build()).build();
            }
            case CONSTANT -> {
                return expr;
            }
            default -> {
                if (mentionsIdent(expr, name)) {
                    throw ConversionException.of("Unsupported dialect feature",
                            "exists() over a list literal whose predicate uses the element in a " + expr.getKind());
                }
                return expr;
            }
        }
    }

    /** Whether the identifier {@code name} appears anywhere in {@code expr}. */
    private static boolean mentionsIdent(CelExpr expr, String name) {
        return switch (expr.getKind()) {
            case IDENT -> expr.ident().name().equals(name);
            case SELECT -> mentionsIdent(expr.select().operand(), name);
            case CALL -> (expr.call().target().isPresent() && mentionsIdent(expr.call().target().get(), name))
                    || expr.call().args().stream().anyMatch(a -> mentionsIdent(a, name));
            case LIST -> expr.list().elements().stream().anyMatch(e -> mentionsIdent(e, name));
            case MAP -> expr.map().entries().stream()
                    .anyMatch(e -> mentionsIdent(e.key(), name) || mentionsIdent(e.value(), name));
            case STRUCT -> expr.struct().entries().stream().anyMatch(e -> mentionsIdent(e.value(), name));
            case COMPREHENSION -> true;
            default -> false;
        };
    }

    /**
     * Writes a comprehension with its element variable recorded in {@link #jsonElementVars} when
     * its elements are JSON values, and not recorded otherwise (an outer variable of the same
     * name is hidden), then restores what was recorded before.
     */
    private void withElementMode(CelComprehension comp, SqlWriter body) throws ConversionException {
        String iterVar = comp.iterVar();
        boolean had = jsonElementVars.containsKey(iterVar);
        Boolean before = jsonElementVars.get(iterVar);
        Boolean jsonb = jsonElementsOf(comp);
        if (jsonb != null) {
            jsonElementVars.put(iterVar, jsonb);
        } else {
            jsonElementVars.remove(iterVar);
        }
        try {
            body.write();
        } finally {
            if (had) {
                jsonElementVars.put(iterVar, before);
            } else {
                jsonElementVars.remove(iterVar);
            }
        }
    }

    /**
     * Whether the elements of a comprehension are JSON values: it ranges over an array held in
     * JSON and reads a field of its element ({@code items.exists(i, has(i.sku.code))}), so the
     * elements are objects. Returns whether the array is jsonb, or null when the elements are
     * not JSON values; elements compared as they are, such as strings, are taken as text.
     */
    private Boolean jsonElementsOf(CelComprehension comp) {
        CelExpr range = comp.iterRange();
        if (!isJSONArrayRange(range) || !selectsFieldOf(comp.loopStep(), comp.iterVar())) {
            return null;
        }
        if (usesElementBare(comp.loopStep(), comp.iterVar())) {
            // The element is read as JSON for a membership test in it, and is also compared or
            // used as a scalar: refused (mixedElementVars), as the scalar needs its text.
            mixedElementVars.add(comp.iterVar());
        }
        return isJSONBValue(range);
    }

    /**
     * Names of comprehension elements that a membership test reads as JSON ({@code "q" in r})
     * and that are also used as a scalar ({@code r == "x"}); the membership test is refused.
     */
    private final Set<String> mixedElementVars = new java.util.HashSet<>();

    /**
     * Whether {@code expr} holds a membership test in {@code name} itself and also uses
     * {@code name} other than as the root of a field or index read, the collection of a
     * membership test, the argument of {@code size} or the range of a comprehension.
     */
    private static boolean usesElementBare(CelExpr expr, String name) {
        boolean[] found = new boolean[2]; // [membership in name, bare use of name]
        Deque<CelExpr> todo = new ArrayDeque<>();
        todo.push(expr);
        while (!todo.isEmpty()) {
            CelExpr e = todo.pop();
            switch (e.getKind()) {
                case IDENT -> {
                    if (e.ident().name().equals(name)) {
                        found[1] = true;
                    }
                }
                case SELECT -> {
                    if (!isIdentNamed(e.select().operand(), name)) {
                        todo.push(e.select().operand());
                    }
                }
                case CALL -> {
                    CelCall call = e.call();
                    String fn = call.function();
                    boolean in = (IN.equals(fn) || OLD_IN.equals(fn)) && call.args().size() == 2;
                    if (in && isIdentNamed(call.args().get(1), name)) {
                        found[0] = true;
                    }
                    call.target().ifPresent(t -> {
                        if (!("size".equals(fn) && isIdentNamed(t, name))) {
                            todo.push(t);
                        }
                    });
                    for (int i = 0; i < call.args().size(); i++) {
                        CelExpr arg = call.args().get(i);
                        boolean root = (in && i == 1) || (INDEX.equals(fn) && i == 0) || "size".equals(fn);
                        if (!(root && isIdentNamed(arg, name))) {
                            todo.push(arg);
                        }
                    }
                }
                case LIST -> e.list().elements().forEach(todo::push);
                case MAP -> e.map().entries().forEach(en -> {
                    todo.push(en.key());
                    todo.push(en.value());
                });
                case STRUCT -> e.struct().entries().forEach(en -> todo.push(en.value()));
                case COMPREHENSION -> {
                    CelComprehension c = e.comprehension();
                    if (!isIdentNamed(c.iterRange(), name)) {
                        todo.push(c.iterRange());
                    }
                    if (!name.equals(c.iterVar()) && !name.equals(c.accuVar())) {
                        todo.push(c.loopCondition());
                        todo.push(c.loopStep());
                        todo.push(c.result());
                    }
                    todo.push(c.accuInit());
                }
                default -> { }
            }
        }
        return found[0] && found[1];
    }


    /**
     * Whether the predicate of a comprehension over a list of scalars ({@link #jsonElementsOf} is
     * null) can be NULL where CEL fails as one that reads a field of an element can (SPEC.md,
     * "Elements that lack a field"): it compares the element with a dyn JSON value
     * ({@link #isDynJSONValue}) by {@code ==} or {@code !=}, which takes the form for two values
     * that can be null, NULL where the value is missing. A comprehension inside the predicate that
     * binds the same name hides the element.
     */
    private boolean comparesElementWithDynValue(CelComprehension comp) {
        return jsonElementsOf(comp) == null && comparesWithDynValue(comp.loopStep(), comp.iterVar());
    }

    /**
     * Whether {@code expr} holds {@code name == v} or {@code name != v} of a dyn JSON value
     * {@code v} where {@code name} is not hidden. Walked without recursion.
     */
    private boolean comparesWithDynValue(CelExpr expr, String name) {
        Deque<CelExpr> todo = new ArrayDeque<>();
        todo.push(expr);
        while (!todo.isEmpty()) {
            CelExpr e = todo.pop();
            switch (e.getKind()) {
                case CALL -> {
                    CelCall call = e.call();
                    if ((EQUALS.equals(call.function()) || NOT_EQUALS.equals(call.function()))
                            && call.args().size() == 2) {
                        CelExpr a = call.args().get(0);
                        CelExpr b = call.args().get(1);
                        if ((isIdentNamed(a, name) && isDynJSONValue(b)) || (isIdentNamed(b, name) && isDynJSONValue(a))) {
                            return true;
                        }
                    }
                    call.target().ifPresent(todo::push);
                    call.args().forEach(todo::push);
                }
                case SELECT -> todo.push(e.select().operand());
                case LIST -> e.list().elements().forEach(todo::push);
                case MAP -> e.map().entries().forEach(en -> {
                    todo.push(en.key());
                    todo.push(en.value());
                });
                case STRUCT -> e.struct().entries().forEach(en -> todo.push(en.value()));
                case COMPREHENSION -> {
                    CelComprehension c = e.comprehension();
                    todo.push(c.iterRange());
                    if (!c.iterVar().equals(name) && !c.accuVar().equals(name)) {
                        todo.push(c.loopCondition());
                        todo.push(c.loopStep());
                        todo.push(c.result());
                    }
                }
                default -> { }
            }
        }
        return false;
    }

    private static boolean isIdentNamed(CelExpr expr, String name) {
        return expr.getKind() == Kind.IDENT && expr.ident().name().equals(name);
    }

    /**
     * True for the range of a comprehension that is an array held in JSON: a list-typed one
     * ({@link #isJSONArrayValue}), or a value reached through a JSON column or variable whose
     * CEL type is {@code dyn} ({@code product.metadata.labels}). A comprehension can range only
     * over a list or a map, and a JSON value is not a map here, so such a value is a list.
     */
    private boolean isJSONArrayRange(CelExpr range) {
        if (isJSONArrayValue(range)) {
            return true;
        }
        CelType type = getType(range);
        return type != null && type.kind() == CelKind.DYN
                && (range.getKind() == Kind.SELECT && shouldUseJSONPath(range)
                        || isDynJSONVariable(range));
    }

    /** Whether {@code expr} selects a field of the variable {@code name}, {@code name.f}, anywhere in it. */
    private static boolean selectsFieldOf(CelExpr expr, String name) {
        switch (expr.getKind()) {
            case SELECT -> {
                CelExpr operand = expr.select().operand();
                if (operand.getKind() == Kind.IDENT && operand.ident().name().equals(name)) {
                    return true;
                }
                return selectsFieldOf(operand, name);
            }
            case CALL -> {
                CelCall call = expr.call();
                if ((IN.equals(call.function()) || OLD_IN.equals(call.function())) && call.args().size() == 2
                        && call.args().get(1).getKind() == Kind.IDENT
                        && call.args().get(1).ident().name().equals(name)) {
                    // "q" in r: the element is a list or an object, read as JSON.
                    return true;
                }
                if (call.target().isPresent() && selectsFieldOf(call.target().get(), name)) {
                    return true;
                }
                return call.args().stream().anyMatch(a -> selectsFieldOf(a, name));
            }
            case LIST -> {
                return expr.list().elements().stream().anyMatch(e -> selectsFieldOf(e, name));
            }
            case MAP -> {
                return expr.map().entries().stream()
                        .anyMatch(e -> selectsFieldOf(e.key(), name) || selectsFieldOf(e.value(), name));
            }
            case COMPREHENSION -> {
                CelComprehension c = expr.comprehension();
                return selectsFieldOf(c.iterRange(), name) || selectsFieldOf(c.loopStep(), name)
                        || selectsFieldOf(c.loopCondition(), name) || selectsFieldOf(c.result(), name);
            }
            default -> {
                return false;
            }
        }
    }

    /**
     * Counts one more level of comprehension nesting, and fails when there are more than
     * {@link #MAX_COMPREHENSION_DEPTH}. The caller decrements {@link #comprehensionDepth} when
     * the level is written.
     */
    private void enterComprehension() throws ConversionException {
        comprehensionDepth++;
        if (comprehensionDepth > MAX_COMPREHENSION_DEPTH) {
            comprehensionDepth--;
            throw new ConversionException(
                    ErrorMessages.COMPREHENSION_DEPTH_EXCEEDED,
                    "comprehension nesting depth " + (comprehensionDepth + 1) + " exceeds maximum of "
                            + MAX_COMPREHENSION_DEPTH);
        }
    }

    /**
     * Enumeration of comprehension kinds.
     */
    private enum ComprehensionKind {
        ALL, EXISTS, EXISTS_ONE, MAP, FILTER, UNKNOWN
    }

    /**
     * Identifies the type of comprehension by examining its structure.
     * Based on the Go cel2sql comprehension pattern matching.
     */
    private ComprehensionKind identifyComprehension(CelComprehension comp) {
        // all: accuInit = true, loopCondition = @not_strictly_false(accuVar) && step, result = accuVar
        // exists: accuInit = false, loopCondition = @not_strictly_false(!accuVar) && step, result = accuVar
        // exists_one: accuInit = 0, step = conditional adding, result = accuVar == 1
        // map: accuInit = [], step = accuVar + [elem], result = accuVar
        // filter: accuInit = [], step = conditional append, result = accuVar

        CelExpr accuInit = comp.accuInit();
        CelExpr result = comp.result();
        CelExpr loopStep = comp.loopStep();

        // Check for all(): accuInit = true, result = accuVar
        if (isBoolTrue(accuInit) && isAccuVarRef(result, comp.accuVar())) {
            return ComprehensionKind.ALL;
        }

        // Check for exists(): accuInit = false, result = accuVar
        if (isBoolFalse(accuInit) && isAccuVarRef(result, comp.accuVar())) {
            return ComprehensionKind.EXISTS;
        }

        // Check for exists_one(): accuInit = 0, result = accuVar == 1
        if (isIntZero(accuInit) && isAccuEqualsOne(result, comp.accuVar())) {
            return ComprehensionKind.EXISTS_ONE;
        }

        // Check for map() or filter(): accuInit = []
        if (isEmptyList(accuInit)) {
            if (isMapStep(loopStep, comp.accuVar())) {
                return ComprehensionKind.MAP;
            }
            if (isFilterStep(loopStep, comp.accuVar())) {
                return ComprehensionKind.FILTER;
            }
            // Could also be a map without transform (just the element)
            return ComprehensionKind.MAP;
        }

        return ComprehensionKind.UNKNOWN;
    }

    /**
     * Checks if an expression is a reference to the accumulator variable.
     */
    private boolean isAccuVarRef(CelExpr expr, String accuVar) {
        return expr.getKind() == Kind.IDENT && expr.ident().name().equals(accuVar);
    }

    /**
     * Checks if result == (accuVar == 1) for exists_one detection.
     */
    private boolean isAccuEqualsOne(CelExpr expr, String accuVar) {
        if (expr.getKind() != Kind.CALL) return false;
        CelCall call = expr.call();
        if (!EQUALS.equals(call.function())) return false;
        if (call.args().size() != 2) return false;
        CelExpr lhs = call.args().get(0);
        CelExpr rhs = call.args().get(1);
        return isAccuVarRef(lhs, accuVar)
                && rhs.getKind() == Kind.CONSTANT
                && rhs.constant().getKind() == CelConstant.Kind.INT64_VALUE
                && rhs.constant().int64Value() == 1;
    }

    /**
     * Checks if the loop step represents a map comprehension pattern.
     * Map step: accuVar + [transform_expr] (unconditional)
     */
    private boolean isMapStep(CelExpr step, String accuVar) {
        if (step.getKind() != Kind.CALL) return false;
        CelCall call = step.call();
        if (!ADD.equals(call.function())) return false;
        if (call.args().size() != 2) return false;
        CelExpr lhs = call.args().get(0);
        CelExpr rhs = call.args().get(1);
        return isAccuVarRef(lhs, accuVar) && rhs.getKind() == Kind.LIST;
    }

    /**
     * Checks if the loop step represents a filter comprehension pattern.
     * Filter step: conditional(predicate, accuVar + [elem], accuVar)
     */
    private boolean isFilterStep(CelExpr step, String accuVar) {
        if (step.getKind() != Kind.CALL) return false;
        CelCall call = step.call();
        if (!CONDITIONAL.equals(call.function())) return false;
        if (call.args().size() != 3) return false;
        CelExpr trueExpr = call.args().get(1);
        CelExpr falseExpr = call.args().get(2);
        return isAccuVarRef(falseExpr, accuVar)
                && trueExpr.getKind() == Kind.CALL
                && ADD.equals(trueExpr.call().function());
    }

    // ========================================================================
    // Comprehension Visitors
    // ========================================================================

    /**
     * Writes {@code all()} or {@code exists()} (SPEC.md, "Missing keys and JSON null"); {@code id}
     * is the comprehension's.
     *
     * <p>At the top ({@link #topExprs}), {@code exists()} is
     * {@code EXISTS (SELECT 1 FROM <source> WHERE p)}; {@code all()} is
     * {@code NOT EXISTS (SELECT 1 FROM <source> WHERE NOT (p))}, each in the dialect's form. Over a
     * list of objects whose predicate reads a field of the element ({@link #jsonElementsOf}), NULL
     * where the element lacks the field, {@code exists()} away from the top is
     * {@code TRUE IN (SELECT p FROM <source>)} and {@code all()} always
     * {@code FALSE NOT IN (SELECT p FROM <source>)}: SQL's {@code IN} is NULL where no element
     * decides and one is NULL, as CEL fails there. So too over a list of scalars whose predicate
     * compares the element with a dyn value ({@link #comparesElementWithDynValue}). Over a list
     * read from a JSON key ({@link #isJSONKeyList}), NULL where the key is missing, {@code all()},
     * and {@code exists()} away from the top, are guarded: {@code CASE WHEN <list> IS NOT NULL THEN ... END}. The
     * operand of {@code NOT} is then parenthesized.</p>
     *
     * <p>Where {@link Dialect#anyOfSubqueryNeedsTruthTest} (MySQL), an {@code IN} form is written
     * {@code (<form>) = TRUE} except {@code FALSE NOT IN} at the top, {@code TRUE IN} as the
     * operand of a {@code NOT} at the top ({@link #topNotOperands}), and either inside the
     * guard.</p>
     */
    private void writeExistsOrAll(CelComprehension comp, boolean isAll, long id) throws ConversionException {
        CelExpr iterRange = comp.iterRange();
        String iterVar = comp.iterVar();
        CelExpr predicate = extractComprehensionPredicate(comp.loopCondition(), comp.loopStep());
        boolean top = !isAll && topExprs.contains(id);
        boolean anyOf = !top && (jsonElementsOf(comp) != null || comparesElementWithDynValue(comp));
        // Over a map() or filter() the guard is that of the list it reads, whose subquery gives
        // no rows for a NULL list (SPEC.md, "Missing keys and JSON null").
        CelExpr guardList = rangeSourceList(iterRange);
        boolean guard = !top && isNullableList(guardList);
        boolean parens = notOperands.contains(id) && (anyOf || guard);
        if (parens) {
            str.append('(');
        }
        if (guard) {
            str.append("CASE WHEN ");
            writeNullableListGuard(guardList);
            str.append(" THEN ");
        }
        if (anyOf) {
            boolean plain = guard || (isAll ? topExprs.contains(id) : topNotOperands.contains(id));
            boolean truthTest = !plain && dialect.anyOfSubqueryNeedsTruthTest();
            if (truthTest) {
                str.append('(');
            }
            str.append(isAll ? "FALSE NOT IN (SELECT " : "TRUE IN (SELECT ");
            visitSelectedPredicate(iterVar, predicate);
            str.append(" FROM ");
            writeComprehensionSource(iterRange, iterVar);
            str.append(')');
            if (truthTest) {
                str.append(") = TRUE");
            }
        } else if (isAll) {
            dialect.writeComprehensionNotExists(str, () -> {
                writeComprehensionSource(iterRange, iterVar);
                str.append(" WHERE NOT (");
                visitConditionWithElement(iterVar, predicate, false);
                str.append(')');
            });
        } else {
            dialect.writeComprehensionExists(str, () -> {
                writeComprehensionSource(iterRange, iterVar);
                str.append(" WHERE ");
                visitConditionWithElement(iterVar, predicate, true);
            });
        }
        if (guard) {
            str.append(" END");
        }
        if (parens) {
            str.append(')');
        }
    }

    /**
     * Writes a comprehension as a higher-order function of its list, for a dialect that
     * {@link Dialect#writesComprehensionsAsHigherOrderFunctions} (cel2sql-conformance SPEC.md,
     * "Comprehensions on Spark"); {@code id} is the comprehension's.
     *
     * <ul>
     *   <li>{@code exists(L, x -> p)}: {@code p} is at the top ({@link #topExprs}) when the
     *       {@code exists()} is. Away from it {@code exists()} is NULL where {@code p} is NULL on an
     *       element and true on none, as CEL fails there, so {@code x == v} is null-safe.</li>
     *   <li>{@code forall(L, x -> p)}: {@code p} is never at the top.</li>
     *   <li>{@code array_size(filter(L, x -> p)) = 1} for {@code exists_one()}, the length written by
     *       {@link Dialect#writeSplitLength}, with no list guard: {@code array_size()} of a NULL array
     *       is NULL ({@code size()} would be -1 without ANSI mode). Over a list of objects whose predicate reads a field of the element
     *       ({@link #jsonElementsOf}) it is, wherever it is,
     *       {@code CASE WHEN forall(L, x -> (p) IS NOT NULL) THEN array_size(filter(L, x -> p)) = 1 END},
     *       NULL unless {@code p} is not NULL on every element; the {@code forall()} is NULL for a
     *       NULL list, so it takes no guard.</li>
     *   <li>{@code transform(L, x -> e)} and {@code filter(L, x -> p)}; a {@code filter()}
     *       whose predicate has a failure test, or reads a field of an element of a list of
     *       objects, is {@link Dialect#writeFilterAggregate}, the list and the predicate each
     *       written once.</li>
     * </ul>
     *
     * <p>{@code exists()}, {@code forall()}, {@code filter()} and {@code transform()} of a NULL
     * array are NULL, so neither a list read from a JSON key nor a list column is guarded for
     * them. A {@code CASE} form is parenthesized as the operand of {@code NOT}, and
     * {@code array_size(...) = 1} wherever it is not at the top or a whole expression.</p>
     */
    private void writeHigherOrderComprehension(CelComprehension comp, ComprehensionKind kind, long id)
            throws ConversionException {
        CelExpr range = comp.iterRange();
        String iterVar = comp.iterVar();
        SqlWriter writeList = () -> writeHigherOrderFunctionList(range);
        switch (kind) {
            case EXISTS -> {
                CelExpr predicate = extractComprehensionPredicate(comp.loopCondition(), comp.loopStep());
                boolean top = topExprs.contains(id);
                dialect.writeHigherOrderFunction(str, "exists", writeList, iterVar,
                        lambdaBody(iterVar, !top, () -> visitConditionWithElement(iterVar, predicate, top)));
            }
            case ALL -> {
                CelExpr predicate = extractComprehensionPredicate(comp.loopCondition(), comp.loopStep());
                dialect.writeHigherOrderFunction(str, "forall", writeList, iterVar,
                        lambdaBody(iterVar, true, () -> visitConditionWithElement(iterVar, predicate, false)));
            }
            case EXISTS_ONE -> {
                CelExpr predicate = extractExistsOnePredicate(comp.loopStep());
                // The count is guarded wherever its predicate can be NULL where CEL fails, as a
                // filter() is (predicateCannotBeNull), or reads a field of an element of a list of
                // objects: filter() drops an element on which the predicate is NULL.
                if (jsonElementsOf(comp) != null || !predicateCannotBeNull(predicate, iterVar)) {
                    boolean parens = notOperands.contains(id);
                    if (parens) {
                        str.append('(');
                    }
                    str.append("CASE WHEN ");
                    dialect.writeHigherOrderFunction(str, "forall", writeList, iterVar, lambdaBody(iterVar, false, () -> {
                        str.append('(');
                        visitSelectedPredicate(iterVar, predicate);
                        str.append(") IS NOT NULL");
                    }));
                    str.append(" THEN ");
                    dialect.writeSplitLength(str, () -> dialect.writeHigherOrderFunction(str, "filter", writeList,
                            iterVar, lambdaBody(iterVar, false, () -> visitSelectedPredicate(iterVar, predicate))));
                    str.append(" = 1 END");
                    if (parens) {
                        str.append(')');
                    }
                    return;
                }
                // array_size(...) = 1 is a comparison: parenthesized wherever it is an operand,
                // as of NOT or of another comparison (active = (array_size(...) = 1)), and bare
                // only at the top or as a whole expression.
                boolean parens = !topExprs.contains(id) && (wholeExpr == null || wholeExpr.id() != id);
                if (parens) {
                    str.append('(');
                }
                // The count is the dialect's NULL-preserving list length (writeSplitLength), as for
                // size() of a filter(): array_size() on Spark.
                dialect.writeSplitLength(str, () -> dialect.writeHigherOrderFunction(str, "filter", writeList,
                        iterVar, lambdaBody(iterVar, false, () -> visitConditionWithElement(iterVar, predicate, true))));
                str.append(" = 1");
                if (parens) {
                    str.append(')');
                }
            }
            case MAP -> {
                CelExpr transform = extractMapTransform(comp.loopStep(), comp.accuVar());
                dialect.writeHigherOrderFunction(str, "transform", writeList, iterVar,
                        lambdaBody(iterVar, false, () -> visitWithElement(iterVar, transform)));
            }
            case FILTER -> {
                CelExpr predicate = extractFilterPredicate(comp.loopStep());
                // Only the failure tests written in the predicate count: those of the list it
                // filters (an inner filter()) do not. The list and the predicate are written
                // once, and their text kept, so that nested filters are written in linear time.
                int[] predicateTests = {0};
                int[] at = new int[4];
                int start = str.length();
                dialect.writeHigherOrderFunction(str, "filter", () -> {
                    at[0] = str.length();
                    writeList.write();
                    at[1] = str.length();
                }, iterVar, lambdaBody(iterVar, false, () -> {
                    int before = failureTestsWritten;
                    at[2] = str.length();
                    visitConditionWithElement(iterVar, predicate, true);
                    at[3] = str.length();
                    predicateTests[0] += failureTestsWritten - before;
                }));
                // filter() drops an element on which the predicate is NULL, where CEL fails: unless
                // the predicate cannot be NULL there (predicateCannotBeNull), and writes no failure
                // test and no JSON-null form that is NULL for a missing key, and reads no field of
                // an element of a list of objects, the filter is the single-pass aggregate() that
                // is NULL unless the predicate is decided on every element (SPEC.md,
                // "Comprehensions on Spark").
                if (jsonElementsOf(comp) == null && predicateTests[0] == 0
                        && predicateCannotBeNull(predicate, iterVar)) {
                    return;
                }
                String listSql = str.substring(at[0], at[1]);
                String predicateSql = str.substring(at[2], at[3]);
                str.setLength(start);
                // The start is an empty array of the element type, or, where nothing declares
                // it (a dyn JSON list, a repeated JSON column without an element type), an empty
                // array of the list's own type (SPEC.md, "Comprehensions on Spark").
                SqlWriter emptyArray;
                if (isJSONArrayRange(range) && !declaresJSONElementType(range)) {
                    emptyArray = () -> dialect.writeEmptyArrayLike(str, () -> str.append(listSql));
                } else {
                    String elemType = isJSONArrayRange(range) ? "TEXT"
                            : getType(range) instanceof ListType lt ? celTypeToSqlTypeName(lt.elemType()) : "TEXT";
                    emptyArray = () -> dialect.writeEmptyTypedArray(str, elemType);
                }
                dialect.writeFilterAggregate(str, () -> str.append(listSql), emptyArray,
                        accumulatorName(iterVar, range, predicate), iterVar, () -> str.append(predicateSql));
            }
            default -> throw new ConversionException(
                    ErrorMessages.UNSUPPORTED_COMPREHENSION, "unsupported comprehension pattern");
        }
    }

    /**
     * Whether the predicate {@code p} of a Spark {@code filter()} or {@code exists_one()} over the
     * element {@code iterVar} cannot be NULL where CEL fails (cel2sql-conformance SPEC.md,
     * "Comprehensions on Spark"): a boolean literal; {@code ==} or {@code !=} whose operands are
     * each a literal ({@code null} included), a column (a variable, or a field of a row-typed
     * variable, {@link #isColumn}) or an element (the iteration variable of this or an enclosing
     * comprehension of scalars); and {@code !}, {@code &&} and {@code ||} of these. Anything else,
     * a bare boolean column and an ordering comparison included, may be NULL there. Decided on the
     * form, not the data, by a walk of the predicate's logical operators with an explicit stack: it
     * stops at the first other node, so it never descends into a nested comprehension, and the
     * walks of nested comprehensions stay linear together.
     */
    private boolean predicateCannotBeNull(CelExpr p, String iterVar) {
        Deque<CelExpr> pending = new ArrayDeque<>();
        pending.push(p);
        while (!pending.isEmpty()) {
            CelExpr e = pending.pop();
            if (isBoolLiteral(e)) {
                continue;
            }
            if (e.getKind() != Kind.CALL) {
                return false;
            }
            String fn = e.call().function();
            List<CelExpr> args = e.call().args();
            switch (fn) {
                case LOGICAL_NOT, LOGICAL_AND, LOGICAL_OR -> args.forEach(pending::push);
                case EQUALS, NOT_EQUALS -> {
                    if (args.size() != 2 || !isPlainPredicateOperand(args.get(0), iterVar)
                            || !isPlainPredicateOperand(args.get(1), iterVar)) {
                        return false;
                    }
                }
                default -> {
                    return false;
                }
            }
        }
        return true;
    }

    /**
     * Whether {@code e} is an operand of {@code ==} or {@code !=} that keeps a Spark predicate
     * from being NULL where CEL fails ({@link #predicateCannotBeNull}): a literal, an element (the
     * iteration variable {@code iterVar}, or that of an enclosing comprehension, not of a list of
     * objects whose fields it reads), or a column.
     */
    private boolean isPlainPredicateOperand(CelExpr e, String iterVar) {
        if (e.getKind() == Kind.CONSTANT) {
            return true;
        }
        if (e.getKind() == Kind.IDENT) {
            String name = e.ident().name();
            if (name.equals(iterVar)) {
                return true;
            }
            if (iterVars.contains(name)) {
                return !isJSONElementVar(name);
            }
        }
        if (e.getKind() == Kind.SELECT && iterVar.equals(getRootIdentName(e))) {
            // A field of the element: the element is not a column.
            return false;
        }
        return isColumn(e);
    }

    /**
     * Whether the element type of the list held in JSON {@code range} is declared: by its CEL
     * type ({@code map<string,list<string>>}) or by the schema of a repeated JSON column
     * ({@code element_type: text}). A {@code dyn} list and a column without one say nothing.
     */
    private boolean declaresJSONElementType(CelExpr range) {
        if (getType(range) instanceof ListType lt && lt.elemType().kind() != CelKind.DYN) {
            return true;
        }
        String declared = repeatedJSONColumnElementType(range);
        return declared != null && !declared.isEmpty();
    }

    /**
     * The name of the accumulator of a {@code filter()} written as {@code aggregate()}
     * (SPEC.md, "The name of the accumulator"): {@code __result__}, or the first of
     * {@code __result_1__}, {@code __result_2__}, ... that is not taken. A name is taken by the
     * iteration variable, by a parameter of a lambda around the aggregate, and by an identifier
     * that the SQL of the list or the predicate references, a column or a field of a row; a
     * name that a comprehension inside them binds is not. Names are compared without regard to
     * ASCII case: {@code __RESULT__} takes {@code __result__}. Only names of that form matter, so the
     * expression is searched for them once, and the list and predicate only where it has one.
     */
    private String accumulatorName(String iterVar, CelExpr range, CelExpr predicate) {
        // Spark resolves lambda parameters and columns without regard to case, so the names are
        // compared in ASCII lower case (SPEC.md, "Comprehensions on Spark").
        Set<String> taken = new java.util.HashSet<>();
        taken.add(asciiLower(iterVar));
        for (Map.Entry<String, Boolean> binding : lambdaBindings) {
            taken.add(asciiLower(binding.getKey()));
        }
        if (!resultLikeNames().isEmpty()) {
            referencedNames(range, true).forEach(n -> taken.add(asciiLower(n)));
            referencedNames(predicate, true).forEach(n -> taken.add(asciiLower(n)));
        }
        String name = "__result__";
        for (int i = 1; taken.contains(name); i++) {
            name = "__result_" + i + "__";
        }
        return name;
    }

    private static final java.util.regex.Pattern RESULT_LIKE = java.util.regex.Pattern.compile("__result(_\\d+)?__",
            java.util.regex.Pattern.CASE_INSENSITIVE);

    // The identifiers and field names of the expression that have the form of an accumulator's
    // name (accumulatorName); computed when first needed.
    private Set<String> resultLikeNames;

    private Set<String> resultLikeNames() {
        if (resultLikeNames == null) {
            Set<String> names = new java.util.HashSet<>();
            for (String name : referencedNames(root, true)) {
                if (RESULT_LIKE.matcher(name).matches()) {
                    names.add(name);
                }
            }
            resultLikeNames = names;
        }
        return resultLikeNames;
    }

    /**
     * The identifiers of {@code root} that no comprehension inside it binds where they are; with
     * {@code sqlNames}, the names its SQL references instead: each such identifier by its column
     * name ({@code withColumnAliases}), and the field of each select that is not a JSON key.
     * Walked once, without recursion, so that it is linear and safe at any depth.
     */
    private Set<String> referencedNames(CelExpr root, boolean sqlNames) {
        Set<String> names = new java.util.HashSet<>();
        Deque<Map.Entry<CelExpr, Set<String>>> todo = new ArrayDeque<>();
        todo.push(Map.entry(root, Set.of()));
        while (!todo.isEmpty()) {
            Map.Entry<CelExpr, Set<String>> next = todo.pop();
            CelExpr e = next.getKey();
            Set<String> bound = next.getValue();
            switch (e.getKind()) {
                case IDENT -> {
                    String name = e.ident().name();
                    if (!bound.contains(name)) {
                        names.add(sqlNames ? columnAliases.getOrDefault(name, name) : name);
                    }
                }
                case SELECT -> {
                    if (sqlNames && !shouldUseJSONPath(e)) {
                        names.add(e.select().field());
                    }
                    todo.push(Map.entry(e.select().operand(), bound));
                }
                case CALL -> {
                    e.call().target().ifPresent(t -> todo.push(Map.entry(t, bound)));
                    e.call().args().forEach(a -> todo.push(Map.entry(a, bound)));
                }
                case LIST -> e.list().elements().forEach(a -> todo.push(Map.entry(a, bound)));
                case MAP -> e.map().entries().forEach(en -> {
                    todo.push(Map.entry(en.key(), bound));
                    todo.push(Map.entry(en.value(), bound));
                });
                case STRUCT -> e.struct().entries().forEach(en -> todo.push(Map.entry(en.value(), bound)));
                case COMPREHENSION -> {
                    CelComprehension c = e.comprehension();
                    todo.push(Map.entry(c.iterRange(), bound));
                    todo.push(Map.entry(c.accuInit(), bound));
                    Set<String> inner = new java.util.HashSet<>(bound);
                    inner.add(c.accuVar());
                    todo.push(Map.entry(c.result(), Set.copyOf(inner)));
                    inner.add(c.iterVar());
                    Set<String> loop = Set.copyOf(inner);
                    todo.push(Map.entry(c.loopCondition(), loop));
                    todo.push(Map.entry(c.loopStep(), loop));
                }
                default -> { }
            }
        }
        return names;
    }

    /**
     * Writes the list of a higher-order function ({@link #writeHigherOrderComprehension}) as
     * membership reads it: an array held in JSON ({@link #isJSONArrayRange}) by
     * {@link Dialect#writeJSONArrayValue}, anything else (a column, a literal, another
     * comprehension) as itself.
     */
    private void writeHigherOrderFunctionList(CelExpr range) throws ConversionException {
        if (isJSONArrayRange(range)) {
            dialect.writeJSONArrayValue(str, () -> {
                if (range.getKind() == Kind.SELECT && shouldUseJSONPath(range)) {
                    visitJSONSelect(range, dialect.readsJSONArrayComprehensionRangeAsText());
                } else {
                    visit(range);
                }
            });
            return;
        }
        visit(range);
    }

    /**
     * Converts list.exists_one(x, predicate) to
     * {@code (SELECT COUNT(*) FROM UNNEST(list) AS x WHERE predicate) = 1}; {@code id} is the
     * comprehension's.
     *
     * <p>Over a list of objects whose predicate reads a field of the element
     * ({@link #jsonElementsOf}), wherever it is, {@code (SELECT CASE WHEN COUNT(*) = COUNT(p) THEN
     * COUNT(CASE WHEN p THEN 1 END) = 1 END FROM <source>)}: NULL unless {@code p} is not NULL on
     * every element, as CEL fails if it fails on any; {@code p} is written, and its parameters
     * bound, twice. Away from the top a list that may be NULL ({@link #isNullableList}), or the list
     * a {@code map()} or {@code filter()} range reads ({@link #rangeSourceList}), is guarded as
     * {@code exists()} is (SPEC.md, "Missing keys and JSON null", "NULL list columns").</p>
     */
    private void visitComprehensionExistsOne(CelComprehension comp, long id) throws ConversionException {
        CelExpr iterRange = comp.iterRange();
        String iterVar = comp.iterVar();
        CelExpr predicate = extractExistsOnePredicate(comp.loopStep());
        // Over a map() or filter() the guard is that of the list it reads, whose subquery gives
        // no rows when it is NULL (SPEC.md, "NULL list columns").
        CelExpr guardList = rangeSourceList(iterRange);
        boolean guard = !topExprs.contains(id) && isNullableList(guardList);
        boolean parens = guard && notOperands.contains(id);
        if (parens) {
            str.append('(');
        }
        if (guard) {
            str.append("CASE WHEN ");
            writeNullableListGuard(guardList);
            str.append(" THEN ");
        }
        if (jsonElementsOf(comp) != null || comparesElementWithDynValue(comp)) {
            str.append("(SELECT CASE WHEN COUNT(*) = COUNT(");
            visitSelectedPredicate(iterVar, predicate);
            str.append(") THEN COUNT(CASE WHEN ");
            visitSelectedPredicate(iterVar, predicate);
            str.append(" THEN 1 END) = 1 END FROM ");
            writeComprehensionSource(iterRange, iterVar);
            str.append(')');
        } else {
            str.append("(SELECT COUNT(*) FROM ");
            writeComprehensionSource(iterRange, iterVar);
            str.append(" WHERE ");
            visitConditionWithElement(iterVar, predicate, true);
            str.append(") = 1");
        }
        if (guard) {
            str.append(" END");
        }
        if (parens) {
            str.append(')');
        }
    }

    /**
     * The list that the range of a comprehension reads at its source: the range itself, or, for
     * a range that is a comprehension or a chain of them such as {@code L.filter(x, p).map(y, e)},
     * {@code L}, following each comprehension's range back while it is itself a comprehension.
     */
    private static CelExpr rangeSourceList(CelExpr range) {
        return range.getKind() == Kind.COMPREHENSION ? comprehensionSourceList(range) : range;
    }

    /**
     * The list a comprehension, or a chain of them, iterates over at its source, as
     * {@link #rangeSourceList}; null when {@code expr} is not a comprehension.
     */
    private static CelExpr comprehensionSourceList(CelExpr expr) {
        if (expr.getKind() != Kind.COMPREHENSION) {
            return null;
        }
        CelExpr range = expr.comprehension().iterRange();
        while (range.getKind() == Kind.COMPREHENSION) {
            range = range.comprehension().iterRange();
        }
        return range;
    }

    /**
     * Whether {@code list} is NULL where CEL fails: a list read from a JSON key
     * ({@link #isJSONKeyList}; SPEC.md, "Missing keys and JSON null"), a repeated JSON field of a
     * row-typed variable ({@link #isRepeatedJSONField}), a JSON variable of list type
     * ({@link #isJSONListVariable}), or a native list column or field
     * ({@link #isNativeListColumn}) where the dialect stores NULL lists
     * ({@link Dialect#listColumnsCanBeNull}). SPEC.md, "NULL list columns": every list that may
     * be NULL is guarded, whatever declares it.
     */
    private boolean isNullableList(CelExpr written) {
        // l + [] is l: its empty literal operands are left out before it is classified.
        CelExpr list = withoutEmptyListOperands(written);
        return isJSONKeyList(list) || isRepeatedJSONField(list) || isJSONListVariable(list)
                || (isNativeListColumn(list) && dialect.listColumnsCanBeNull());
    }

    /**
     * Whether {@code list} is a JSON variable of list type ({@code labels: list<string>} named by
     * {@link ConvertOptions#withJsonVariables}): a JSON column, which may be SQL NULL.
     */
    private boolean isJSONListVariable(CelExpr list) {
        return list.getKind() == Kind.IDENT && jsonVariables.contains(list.ident().name())
                && !iterVars.contains(list.ident().name()) && isListType(getType(list));
    }

    /**
     * Whether {@code list} is a repeated JSON field of a row-typed variable ({@code product.notes}):
     * a JSON column the schema declares repeated, which may be NULL, on BigQuery too.
     */
    private boolean isRepeatedJSONField(CelExpr list) {
        return list.getKind() == Kind.SELECT && !list.select().testOnly() && !shouldUseJSONPath(list)
                && isSchemaJSONValue(list) && isJSONArrayField(list);
    }

    /**
     * Writes {@code size(c ? a : b)} as {@code CASE c WHEN TRUE THEN size(a) WHEN FALSE THEN
     * size(b) END}, each size as on its own, so that a NULL list in a branch gives NULL and a
     * {@code filter()} in a branch is guarded there (SPEC.md, "NULL list columns"). {@code c} is
     * written as the conditional's condition is ({@link #visitCallConditional}). The conditional
     * counts one level toward the depth limit, as visiting it would.
     */
    private void writeConditionalSize(CelExpr conditional) throws ConversionException {
        CelCall call = conditional.call();
        CelExpr condition = call.args().get(0);
        depth++;
        valueDepth++;
        try {
            checkLimits();
            conditionalConditions.add(condition.id());
            str.append("CASE ");
            visitPredicate(condition);
            str.append(" WHEN TRUE THEN ");
            writeSize(call.args().get(1));
            str.append(" WHEN FALSE THEN ");
            writeSize(call.args().get(2));
            str.append(" END");
        } finally {
            valueDepth--;
            depth--;
        }
    }

    /**
     * Whether {@code list}, the source of a {@code map()} or {@code filter()} whose size is taken,
     * may be NULL where CEL fails (SPEC.md, "NULL list columns"): a list that
     * {@link #isNullableList}, a repeated JSON column of a row-typed variable
     * ({@code product.notes}), or a split, whose string may be NULL. The last two are guarded on
     * BigQuery too, which stores no NULL array but may hold a NULL JSON value or string.
     */
    private boolean isNullableSizeSource(CelExpr list) {
        return isNullableList(list) || (list.getKind() == Kind.CALL && SPLIT.equals(list.call().function()));
    }

    /** Writes {@code <list> IS NOT NULL} for a list that {@link #isNullableList}. */
    private void writeNullableListGuard(CelExpr written) throws ConversionException {
        CelExpr list = withoutEmptyListOperands(written);
        if (isJSONKeyList(list)) {
            writeJSONKeyListGuard(list);
            return;
        }
        visit(list);
        str.append(" IS NOT NULL");
    }

    /**
     * Whether {@code expr} is a column of a native list type (SPEC.md, "NULL list columns"): a
     * variable of list type that is not a comprehension's element or a JSON variable, or a field of
     * a row-typed variable, of list type, that the schema does not declare JSON. A repeated JSON
     * column ({@code product.tags}) is not one.
     */
    private boolean isNativeListColumn(CelExpr expr) {
        if (!isListType(getType(expr))) {
            return false;
        }
        if (expr.getKind() == Kind.IDENT) {
            String name = expr.ident().name();
            return !iterVars.contains(name) && !jsonVariables.contains(name) && !isSchemaJSONColumn(name);
        }
        if (expr.getKind() != Kind.SELECT || expr.select().testOnly()
                || shouldUseJSONPath(expr) || isSchemaJSONValue(expr)) {
            return false;
        }
        return isFieldOfRowVariable(expr);
    }

    /**
     * Converts list.map(x, transform) to:
     * ARRAY(SELECT transform FROM UNNEST(list) AS x)
     */
    private void visitComprehensionMap(CelComprehension comp) throws ConversionException {
        CelExpr iterRange = comp.iterRange();
        String iterVar = comp.iterVar();
        CelExpr transform = extractMapTransform(comp.loopStep(), comp.accuVar());

        dialect.writeArraySubqueryOpen(str);
        visitWithElement(iterVar, transform);
        dialect.writeArraySubqueryExprClose(str);
        str.append(" FROM ");
        writeComprehensionSource(iterRange, iterVar);
        str.append(')');
    }

    /**
     * Converts list.filter(x, predicate) to:
     * ARRAY(SELECT x FROM UNNEST(list) AS x WHERE predicate)
     */
    private void visitComprehensionFilter(CelComprehension comp) throws ConversionException {
        CelExpr iterRange = comp.iterRange();
        String iterVar = comp.iterVar();
        CelExpr predicate = extractFilterPredicate(comp.loopStep());

        dialect.writeArraySubqueryOpen(str);
        dialect.writeComprehensionElement(str, iterVar);
        dialect.writeArraySubqueryExprClose(str);
        str.append(" FROM ");
        writeComprehensionSource(iterRange, iterVar);
        str.append(" WHERE ");
        visitConditionWithElement(iterVar, predicate, true);
        str.append(')');
    }

    /**
     * Writes the predicate of a comprehension, the condition of the {@code WHERE} of its
     * subquery, as {@link #visitWithElement} does. That condition is a whole expression
     * ({@link #wholeExpr}): nothing precedes its first token, so a JSON access that begins it is
     * left bare on DuckDB, {@code ... AS _t(v) WHERE v->>'color' = 'red'}.
     */
    private void visitConditionWithElement(String iterVar, CelExpr predicate, boolean top)
            throws ConversionException {
        // After WHERE the predicate is at the top; inside the NOT (...) of all() it is not.
        if (top) {
            topExprs.add(predicate.id());
        }
        CelExpr outer = wholeExpr;
        wholeExpr = predicate;
        iterVars.push(iterVar);
        try {
            visitPredicate(predicate);
        } finally {
            iterVars.pop();
            wholeExpr = outer;
        }
    }

    /**
     * Writes the predicate of a comprehension as the value selected by
     * {@code TRUE IN (SELECT p FROM ...)}: not at the top, and not at the start of a condition
     * ({@link #wholeExpr}).
     */
    private void visitSelectedPredicate(String iterVar, CelExpr predicate) throws ConversionException {
        CelExpr outer = wholeExpr;
        wholeExpr = null;
        iterVars.push(iterVar);
        try {
            visitPredicate(predicate);
        } finally {
            iterVars.pop();
            wholeExpr = outer;
        }
    }

    /**
     * Writes the predicate or transform of a comprehension, in which {@code iterVar} names the
     * element: a reference to it is written by {@link Dialect#writeComprehensionElement}.
     */
    private void visitWithElement(String iterVar, CelExpr expr) throws ConversionException {
        iterVars.push(iterVar);
        try {
            visit(expr);
        } finally {
            iterVars.pop();
        }
    }

    /**
     * Writes the source of a comprehension, what follows {@code FROM}, naming its element
     * {@code iterVar}:
     * <ul>
     *   <li>an array held in JSON ({@link #isJSONArrayRange}) by
     *       {@link Dialect#writeJSONArrayComprehensionSource}, which gives the elements as text,
     *       or as JSON values when the comprehension reads fields of them
     *       ({@link #jsonElementsOf});</li>
     *   <li>a {@code map()} or {@code filter()}, where the dialect asks for it
     *       ({@link Dialect#writesComprehensionRangeAsDerivedTable}), as the derived table
     *       {@code (SELECT <element> AS value FROM <source> [WHERE <predicate>]) AS iterVar};</li>
     *   <li>anything else by {@link Dialect#writeComprehensionSource}.</li>
     * </ul>
     */
    private void writeComprehensionSource(CelExpr iterRange, String iterVar) throws ConversionException {
        if (dialect.writesComprehensionRangeAsDerivedTable() && iterRange.getKind() == Kind.COMPREHENSION) {
            CelComprehension inner = iterRange.comprehension();
            ComprehensionKind kind = identifyComprehension(inner);
            if (kind == ComprehensionKind.MAP || kind == ComprehensionKind.FILTER) {
                enterComprehension();
                try {
                    withElementMode(inner, () -> writeDerivedTableRange(inner, kind));
                    str.append(" AS ").append(iterVar);
                } finally {
                    comprehensionDepth--;
                }
                return;
            }
        }
        if (isJSONArrayRange(iterRange)) {
            // The array is read as JSON, and its elements as text unless they are JSON values.
            SqlWriter writeArray = () -> {
                if (iterRange.getKind() == Kind.SELECT && shouldUseJSONPath(iterRange)) {
                    visitJSONSelect(iterRange, dialect.readsJSONArrayComprehensionRangeAsText());
                } else {
                    visit(iterRange);
                }
            };
            Boolean jsonb = jsonElementVars.get(iterVar);
            // Where the iteration variable has the name of a variable, the alias names the
            // column of the table function too, jsonb_array_elements_text(...) AS page(page), as
            // page would otherwise find the outer page (SPEC.md, "JSON lists").
            String alias = dialect.namesJSONElementColumn() && namesVariable(iterVar)
                    ? iterVar + "(" + iterVar + ")" : iterVar;
            if (jsonb != null) {
                dialect.writeJSONArrayComprehensionSource(str, writeArray, jsonb, false, alias);
            } else {
                dialect.writeJSONArrayComprehensionSource(str, writeArray, isJSONBValue(iterRange), alias);
            }
            return;
        }
        dialect.writeComprehensionSource(str, () -> visit(iterRange), iterVar);
    }

    /**
     * Whether {@code name} is the name of a variable this converter knows of, compared without
     * regard to ASCII case, as PostgreSQL folds an unquoted name to lower case (SPEC.md, "JSON
     * lists", "Names that differ only in case"): one the expression uses ({@link #freeIdents}), the
     * iteration variable of an enclosing comprehension, and, where
     * {@code ConvertOptions.withVariables} names the variables of the environment, those, the JSON
     * variables and the row-typed variables of the schemas. Without declared names only the
     * expression's own names count, so that the SQL depends only on the expression and the
     * schemas it reads (SPEC.md, "Environments", "Variable names").
     */
    private boolean namesVariable(String name) {
        String key = asciiLower(name);
        for (String iterVar : iterVars) {
            if (asciiLower(iterVar).equals(key)) {
                return true;
            }
        }
        return takenVariableNames().contains(key);
    }

    /**
     * The names of the variables of the environment, in ASCII lower case, as
     * {@link #namesVariable} counts them: the expression's own ({@link #freeIdents}) and, where
     * {@code ConvertOptions.withVariables} names the variables, those, the JSON variables and the
     * row-typed variables of the schemas.
     */
    private Set<String> takenVariableNames() {
        if (takenVariableNames == null) {
            Set<String> names = new java.util.HashSet<>();
            if (!declaredVariables.isEmpty()) {
                declaredVariables.forEach(n -> names.add(asciiLower(n)));
                jsonVariables.forEach(n -> names.add(asciiLower(n)));
                if (schemas != null) {
                    schemas.keySet().forEach(n -> names.add(asciiLower(n)));
                }
            }
            freeIdents().forEach(n -> names.add(asciiLower(n)));
            // A variable is written with its column name (withColumnAliases), which is then a
            // name of the SQL too (SPEC.md, "JSON lists", "Column names").
            for (Map.Entry<String, String> alias : columnAliases.entrySet()) {
                if (declaredVariables.contains(alias.getKey()) || freeIdents().contains(alias.getKey())) {
                    names.add(asciiLower(alias.getValue()));
                }
            }
            takenVariableNames = names;
        }
        return takenVariableNames;
    }

    /**
     * {@code expr} with each iteration variable that equals, ignoring ASCII case and not exactly,
     * a name referenced inside its comprehension (in its loop condition, step or result, any
     * comprehension within them included: an outer iteration variable or a variable of the
     * environment) renamed to the first free generated name, {@code y_1}, {@code y_2}, ...
     * (SPEC.md, "JSON lists", "Two names that differ only in case, both read"). A name is free
     * when it equals, ignoring ASCII case, no variable of the environment
     * ({@link #takenVariableNames}), no iteration variable of the expression and no name
     * generated before it, in the order the comprehensions are written. SQLite resolves table
     * aliases, and PostgreSQL, DuckDB, BigQuery and Spark column or lambda names, without regard
     * to case, so the CEL names would be one name there. The rename is of the CEL variable, its
     * references in the body and its binding, so every dialect writes the new name everywhere.
     *
     * <p>Walked once without recursion; a comprehension's body is searched again only where its
     * variable has another spelling in the expression, and the tree is rebuilt only where a
     * variable is renamed. Node ids are kept.</p>
     */
    private CelExpr renameCaseCollidingIterVars(CelExpr expr) {
        Map<String, Set<String>> spellings = new HashMap<>();
        List<CelComprehension> comprehensions = new ArrayList<>();
        List<Long> comprehensionIds = new ArrayList<>();
        // The iteration variables bound around each comprehension, innermost first: a name they
        // bind is an element there, not a variable written by its column name.
        List<IterScope> enclosing = new ArrayList<>();
        Deque<Map.Entry<CelExpr, Optional<IterScope>>> todo = new ArrayDeque<>();
        todo.push(Map.entry(expr, Optional.empty()));
        while (!todo.isEmpty()) {
            Map.Entry<CelExpr, Optional<IterScope>> next = todo.pop();
            CelExpr e = next.getKey();
            Optional<IterScope> scope = next.getValue();
            Optional<IterScope> bodyScope = scope;
            List<CelExpr> children = new ArrayList<>();
            int bodyFrom = Integer.MAX_VALUE;
            switch (e.getKind()) {
                case IDENT -> spellings.computeIfAbsent(asciiLower(e.ident().name()), k -> new java.util.HashSet<>())
                        .add(e.ident().name());
                case SELECT -> children.add(e.select().operand());
                case CALL -> {
                    e.call().target().ifPresent(children::add);
                    children.addAll(e.call().args());
                }
                case LIST -> children.addAll(e.list().elements());
                case MAP -> e.map().entries().forEach(en -> {
                    children.add(en.key());
                    children.add(en.value());
                });
                case STRUCT -> e.struct().entries().forEach(en -> children.add(en.value()));
                case COMPREHENSION -> {
                    CelComprehension c = e.comprehension();
                    comprehensions.add(c);
                    comprehensionIds.add(e.id());
                    enclosing.add(scope.orElse(null));
                    spellings.computeIfAbsent(asciiLower(c.iterVar()), k -> new java.util.HashSet<>()).add(c.iterVar());
                    bodyScope = Optional.of(new IterScope(c.iterVar(), scope.orElse(null)));
                    children.add(c.iterRange());
                    children.add(c.accuInit());
                    bodyFrom = children.size();
                    children.add(c.loopCondition());
                    children.add(c.loopStep());
                    children.add(c.result());
                }
                default -> { }
            }
            // Pushed in reverse, so that the walk is in the order the expression is written. A
            // comprehension's loop condition, step and result are in the scope of its variable.
            for (int i = children.size() - 1; i >= 0; i--) {
                todo.push(Map.entry(children.get(i), i >= bodyFrom ? bodyScope : scope));
            }
        }
        // The column names of the variables (withColumnAliases), in ASCII lower case: an
        // iteration variable equal to one of them, exactly too, collides with that variable.
        Set<String> aliasKeys = new java.util.HashSet<>();
        columnAliases.values().forEach(v -> aliasKeys.add(asciiLower(v)));
        int limit = dialect.maxGeneratedNameLength();
        Map<Long, String> renames = new HashMap<>();
        Set<String> taken = null;
        for (int i = 0; i < comprehensions.size(); i++) {
            CelComprehension c = comprehensions.get(i);
            String name = c.iterVar();
            String key = asciiLower(name);
            if ((spellings.get(key).size() < 2 && !aliasKeys.contains(key))
                    || !readsOtherSpelling(c, name, key, enclosing.get(i))) {
                continue;
            }
            if (taken == null) {
                freeIdents = referencedNames(expr, false);
                taken = new java.util.HashSet<>(takenVariableNames());
                for (CelComprehension each : comprehensions) {
                    taken.add(asciiLower(each.iterVar()));
                }
            }
            String generated = null;
            // A name longer than the dialect's limit has its base truncated to leave room for the
            // suffix; a CEL identifier is ASCII, so it is cut at a character (SPEC.md, "JSON
            // lists"). A shortened name must still be free, else the next suffix is tried.
            for (int n = 1; generated == null || taken.contains(asciiLower(generated)); n++) {
                String suffix = "_" + n;
                String base = limit > 0 && name.length() + suffix.length() > limit
                        ? name.substring(0, Math.max(0, limit - suffix.length())) : name;
                generated = base + suffix;
            }
            taken.add(asciiLower(generated));
            renames.put(comprehensionIds.get(i), generated);
        }
        if (renames.isEmpty()) {
            return expr;
        }
        return renameIterVars(expr, Map.of(), renames);
    }

    /**
     * Whether the loop condition, step or result of {@code c} reads a name other than its
     * iteration variable {@code name} that equals it ignoring ASCII case ({@code key}): one that no
     * comprehension inside binds, other than the accumulator. A variable written with a column
     * name (withColumnAliases) is compared by that name, ignoring ASCII case and exactly too
     * (SPEC.md, "JSON lists", "Column names").
     */
    private boolean readsOtherSpelling(CelComprehension c, String name, String key, IterScope enclosing) {
        for (CelExpr part : List.of(c.loopCondition(), c.loopStep(), c.result())) {
            for (String read : referencedNames(part, false)) {
                if (read.equals(name) || read.equals(c.accuVar())) {
                    continue;
                }
                // An outer element is written by its own name; a variable by its column name.
                String column = columnAliases.isEmpty() || IterScope.binds(enclosing, read)
                        ? null : columnAliases.get(read);
                if (asciiLower(column != null ? column : read).equals(key)) {
                    return true;
                }
            }
        }
        return false;
    }

    /** An iteration variable in scope, and the scope around its comprehension (null at the top). */
    private record IterScope(String name, IterScope parent) {
        /** Whether {@code scope} or a scope around it binds {@code name}. */
        static boolean binds(IterScope scope, String name) {
            for (IterScope s = scope; s != null; s = s.parent) {
                if (s.name.equals(name)) {
                    return true;
                }
            }
            return false;
        }
    }

    /**
     * {@code e} with the iteration variable of each comprehension in {@code renames}, by id,
     * renamed, in its binding and in every reference to it; {@code scope} maps the names of the
     * renamed variables in scope to their new names. Run only where a variable is renamed.
     */
    private static CelExpr renameIterVars(CelExpr e, Map<String, String> scope, Map<Long, String> renames) {
        switch (e.getKind()) {
            case IDENT -> {
                String to = scope.get(e.ident().name());
                return to == null ? e : CelExpr.ofIdent(e.id(), to);
            }
            case SELECT -> {
                CelSelect sel = e.select();
                return CelExpr.ofSelect(e.id(), renameIterVars(sel.operand(), scope, renames), sel.field(),
                        sel.testOnly());
            }
            case CALL -> {
                CelCall call = e.call();
                ImmutableList.Builder<CelExpr> args = ImmutableList.builder();
                for (CelExpr arg : call.args()) {
                    args.add(renameIterVars(arg, scope, renames));
                }
                return CelExpr.ofCall(e.id(), call.target().map(t -> renameIterVars(t, scope, renames)),
                        call.function(), args.build());
            }
            case LIST -> {
                ImmutableList.Builder<CelExpr> elements = ImmutableList.builder();
                for (CelExpr element : e.list().elements()) {
                    elements.add(renameIterVars(element, scope, renames));
                }
                return CelExpr.ofList(e.id(), elements.build(), e.list().optionalIndices());
            }
            case MAP -> {
                ImmutableList.Builder<CelMap.Entry> entries = ImmutableList.builder();
                for (CelMap.Entry en : e.map().entries()) {
                    entries.add(CelExpr.ofMapEntry(en.id(), renameIterVars(en.key(), scope, renames),
                            renameIterVars(en.value(), scope, renames), en.optionalEntry()));
                }
                return CelExpr.ofMap(e.id(), entries.build());
            }
            case STRUCT -> {
                ImmutableList.Builder<CelStruct.Entry> entries = ImmutableList.builder();
                for (CelStruct.Entry en : e.struct().entries()) {
                    entries.add(CelExpr.ofStructEntry(en.id(), en.fieldKey(),
                            renameIterVars(en.value(), scope, renames), en.optionalEntry()));
                }
                return CelExpr.ofStruct(e.id(), e.struct().messageName(), entries.build());
            }
            case COMPREHENSION -> {
                CelComprehension c = e.comprehension();
                CelExpr range = renameIterVars(c.iterRange(), scope, renames);
                CelExpr init = renameIterVars(c.accuInit(), scope, renames);
                Map<String, String> inner = new HashMap<>(scope);
                inner.remove(c.accuVar());
                CelExpr result = renameIterVars(c.result(), inner, renames);
                String iterVar = renames.getOrDefault(e.id(), c.iterVar());
                if (iterVar.equals(c.iterVar())) {
                    inner.remove(c.iterVar());
                } else {
                    inner.put(c.iterVar(), iterVar);
                }
                if (!c.iterVar2().isEmpty()) {
                    inner.remove(c.iterVar2());
                }
                CelExpr condition = renameIterVars(c.loopCondition(), inner, renames);
                CelExpr step = renameIterVars(c.loopStep(), inner, renames);
                return e.toBuilder().setComprehension(c.toBuilder()
                        .setIterVar(iterVar).setIterRange(range).setAccuInit(init)
                        .setLoopCondition(condition).setLoopStep(step).setResult(result).build()).build();
            }
            default -> {
                return e;
            }
        }
    }

    /** {@code name} with {@code A} to {@code Z} turned to {@code a} to {@code z}, and nothing else. */
    static String asciiLower(String name) {
        char[] chars = null;
        for (int i = 0; i < name.length(); i++) {
            char c = name.charAt(i);
            if (c >= 'A' && c <= 'Z') {
                if (chars == null) {
                    chars = name.toCharArray();
                }
                chars[i] = (char) (c + ('a' - 'A'));
            }
        }
        return chars == null ? name : new String(chars);
    }

    /**
     * The identifiers of the expression that no comprehension binds where they are: the
     * variables of the environment it uses. Walked once, without recursion, so that it is linear
     * and safe at any depth.
     */
    private Set<String> freeIdents() {
        if (freeIdents == null) {
            freeIdents = referencedNames(root, false);
        }
        return freeIdents;
    }

    /**
     * Writes a {@code map()} or {@code filter()} that is the range of another comprehension as
     * the body of a derived table, {@code (SELECT <element> AS value FROM <source> [WHERE ...])}.
     */
    private void writeDerivedTableRange(CelComprehension inner, ComprehensionKind kind) throws ConversionException {
        str.append("(SELECT ");
        if (kind == ComprehensionKind.MAP) {
            visitWithElement(inner.iterVar(), extractMapTransform(inner.loopStep(), inner.accuVar()));
        } else {
            dialect.writeComprehensionElement(str, inner.iterVar());
        }
        str.append(" AS value FROM ");
        writeComprehensionSource(inner.iterRange(), inner.iterVar());
        if (kind == ComprehensionKind.FILTER) {
            str.append(" WHERE ");
            visitConditionWithElement(inner.iterVar(), extractFilterPredicate(inner.loopStep()), true);
        }
        str.append(')');
    }

    // ========================================================================
    // Comprehension Predicate Extraction
    // ========================================================================

    /**
     * Extracts the predicate from an all/exists comprehension.
     * The loopCondition is typically: @not_strictly_false(accuVar) && step (for all)
     * or @not_strictly_false(!accuVar) && step (for exists).
     * The actual predicate is in the loopStep.
     */
    private CelExpr extractComprehensionPredicate(CelExpr loopCondition, CelExpr loopStep) {
        // For all: step is the predicate (AND'd with current accu)
        // For exists: step is the predicate (OR'd with current accu)
        // The loopStep is typically: accuVar && predicate (all) or accuVar || predicate (exists)
        if (loopStep.getKind() == Kind.CALL) {
            CelCall call = loopStep.call();
            if (LOGICAL_OR.equals(call.function()) || LOGICAL_AND.equals(call.function())) {
                // The predicate is the second argument (first is the accu var ref)
                if (call.args().size() == 2) {
                    CelExpr second = call.args().get(1);
                    return second;
                }
            }
        }
        return loopStep;
    }

    /**
     * Extracts the predicate from an exists_one comprehension step.
     * Step is: conditional(predicate, accuVar + 1, accuVar)
     */
    private CelExpr extractExistsOnePredicate(CelExpr loopStep) {
        if (loopStep.getKind() == Kind.CALL) {
            CelCall call = loopStep.call();
            if (CONDITIONAL.equals(call.function()) && call.args().size() == 3) {
                return call.args().get(0); // The condition of the ternary
            }
        }
        return loopStep;
    }

    /**
     * Extracts the transform expression from a map comprehension step.
     * Step is: accuVar + [transform_expr]
     */
    private CelExpr extractMapTransform(CelExpr loopStep, String accuVar) {
        if (loopStep.getKind() == Kind.CALL) {
            CelCall call = loopStep.call();
            if (ADD.equals(call.function()) && call.args().size() == 2) {
                CelExpr rhs = call.args().get(1);
                if (rhs.getKind() == Kind.LIST) {
                    CelList list = rhs.list();
                    if (!list.elements().isEmpty()) {
                        return list.elements().get(0);
                    }
                }
            }
            // Filter step wrapped in conditional
            if (CONDITIONAL.equals(call.function()) && call.args().size() == 3) {
                CelExpr trueExpr = call.args().get(1);
                return extractMapTransform(trueExpr, accuVar);
            }
        }
        return loopStep;
    }

    /**
     * Extracts the predicate from a filter comprehension step.
     * Step is: conditional(predicate, accuVar + [iterVar], accuVar)
     */
    private CelExpr extractFilterPredicate(CelExpr loopStep) {
        if (loopStep.getKind() == Kind.CALL) {
            CelCall call = loopStep.call();
            if (CONDITIONAL.equals(call.function()) && call.args().size() == 3) {
                return call.args().get(0);
            }
        }
        return loopStep;
    }

    // ========================================================================
    // JSON Helpers
    // ========================================================================

    /**
     * Determines if a select expression should use JSON path access.
     * Returns true when:
     * <ul>
     *   <li>the chain's root identifier was declared as a flat JSONB variable
     *       via {@link ConvertOptions#withJsonVariables(String...)}, or</li>
     *   <li>the expression accesses a field declared as JSON/JSONB in the schema.</li>
     * </ul>
     */
    private boolean shouldUseJSONPath(CelExpr expr) {
        // Flat JSONB variables: any access whose root ident is in jsonVariables.
        // Covers both dot-notation (SELECT) and bracket-notation (CALL with @index).
        String root = getRootIdentName(expr);
        if (root != null && jsonVariables.contains(root)) {
            return true;
        }
        // A field of the element of a comprehension whose elements are JSON values.
        if (root != null && isJSONElementVar(root)) {
            return true;
        }
        if (schemas == null || schemas.isEmpty()) return false;
        if (expr.getKind() != Kind.SELECT) return false;

        // A step into JSON: the operand is the JSON column itself or a value inside it.
        // table.column is the column, not a key of a JSON value called table. A key after a
        // list index continues the path (product.tree_json.rows[0].a).
        CelExpr operand = expr.select().operand();
        while (operand.getKind() == Kind.CALL && INDEX.equals(operand.call().function())
                && operand.call().args().size() == 2 && isJSONListIndexOperand(operand.call().args().get(1))) {
            operand = operand.call().args().get(0);
        }
        return isSchemaJSONValue(operand);
    }

    /**
     * True when the expression is a column that the schema marks as JSON
     * ({@code table.column}), or a field reached through one
     * ({@code table.column.key...}).
     */
    private boolean isSchemaJSONValue(CelExpr expr) {
        if (expr.getKind() != Kind.SELECT || expr.select().testOnly()) return false;
        CelExpr operand = expr.select().operand();
        // A key after a list index is still inside the column (product.tree_json.rows[0].a).
        while (operand.getKind() == Kind.CALL && INDEX.equals(operand.call().function())
                && operand.call().args().size() == 2 && isJSONListIndexOperand(operand.call().args().get(1))) {
            operand = operand.call().args().get(0);
        }
        if (operand.getKind() == Kind.IDENT) {
            FieldSchema fieldSchema = findFieldSchema(operand.ident().name(), expr.select().field());
            return fieldSchema != null && fieldSchema.isJSON();
        }
        return isSchemaJSONValue(operand);
    }

    /** An expression as {@link #rewriteJSONKeyIndexes} leaves it, and whether it is a JSON value. */
    private record KeyRewrite(CelExpr expr, boolean json) { }

    /**
     * {@code e} with each constant string key of a JSON value read by index written as the field
     * of that name: {@code tree["a"]["b"]}, {@code tree.a["b"]} and {@code tree["a"].b} become
     * {@code tree.a.b}, and {@code product.metadata["specs"].color} becomes
     * {@code product.metadata.specs.color} (cel2sql-conformance SPEC.md, "JSON key chains"). The two
     * forms are one step, so every form of a chain is written by the field chain's path, in every
     * context. Each key so read must be a plain name ({@link Dialect#validateJSONKey}). A JSON
     * value is a JSON variable ({@link ConvertOptions#withJsonVariables}) not shadowed by an
     * iteration variable ({@code bound}), a column the schema marks as JSON, or a field or key of
     * one; a list element of one is not, so {@code t.rows[0]["a"]} is left as it is.
     *
     * <p>Node ids, and so the types of the AST, are kept; the tree is rebuilt only above a
     * rewritten key. Each node is classified once, bottom up. The walk stops below
     * {@code maxDepth + 1} levels ({@code level} is the depth of {@code e}): nothing deeper
     * converts, and the visit that reaches it fails with the depth limit, so a long chain costs no
     * more than the limit.</p>
     */
    private KeyRewrite rewriteJSONKeyIndexes(CelExpr e, int level, Map<String, Boolean> bound)
            throws ConversionException {
        if (level > maxDepth + 1) {
            return new KeyRewrite(e, false);
        }
        checkChainLength(e);
        switch (e.getKind()) {
            case IDENT -> {
                String name = e.ident().name();
                Boolean element = bound.get(name);
                return new KeyRewrite(e, element != null ? element : jsonVariables.contains(name));
            }
            case SELECT -> {
                CelSelect sel = e.select();
                KeyRewrite operand = rewriteJSONKeyIndexes(sel.operand(), level + 1, bound);
                CelExpr out = operand.expr() == sel.operand() ? e
                        : CelExpr.ofSelect(e.id(), operand.expr(), sel.field(), sel.testOnly());
                if (operand.json() || isMapOrDyn(ast.getType(sel.operand().id()).orElse(null))) {
                    // A key read as a field is a key like one read by index: CEL's backquoted
                    // identifiers (tree.`a.b`, tree.`0`) need not be plain names, and a key
                    // that is not fails (SPEC.md, "JSON key chains", "Keys that are not plain
                    // names"). That holds of a field of any map or dyn value, so of one under a
                    // computed index (tree.rows[0 + 0].`a.b`), which this pass does not take
                    // as a step of a JSON path.
                    dialect.validateJSONKey(sel.field());
                }
                if (sel.testOnly()) {
                    return new KeyRewrite(out, false);
                }
                boolean json = operand.json();
                if (!json && sel.operand().getKind() == Kind.IDENT && !bound.containsKey(sel.operand().ident().name())) {
                    FieldSchema column = findFieldSchema(sel.operand().ident().name(), sel.field());
                    json = column != null && column.isJSON();
                }
                return new KeyRewrite(out, json);
            }
            case CALL -> {
                CelCall call = e.call();
                boolean changed = false;
                Optional<CelExpr> target = call.target();
                if (target.isPresent()) {
                    CelExpr t = rewriteJSONKeyIndexes(target.get(), level + 1, bound).expr();
                    changed = t != target.get();
                    target = Optional.of(t);
                }
                List<KeyRewrite> args = new ArrayList<>(call.args().size());
                for (CelExpr arg : call.args()) {
                    KeyRewrite r = rewriteJSONKeyIndexes(arg, level + 1, bound);
                    changed |= r.expr() != arg;
                    args.add(r);
                }
                if (INDEX.equals(call.function()) && args.size() == 2 && args.get(0).json()
                        && isStringLiteral(call.args().get(1))) {
                    String key = call.args().get(1).constant().stringValue();
                    dialect.validateJSONKey(key);
                    CelType operandType = getType(args.get(0).expr());
                    if (operandType == null || operandType.kind() == CelKind.DYN) {
                        jsonKeyTypes.put(e.id(), SimpleType.DYN);
                    } else if (operandType instanceof MapType map) {
                        jsonKeyTypes.put(e.id(), map.valueType());
                    }
                    return new KeyRewrite(CelExpr.ofSelect(e.id(), args.get(0).expr(), key, false), true);
                }
                // An element of a JSON list at a literal index is a JSON value, a step of the path
                // (SPEC.md, "JSON key chains", "A chain after a list index"): tree["rows"][0]["a"]
                // is tree.rows[0].a.
                boolean json = INDEX.equals(call.function()) && args.size() == 2 && args.get(0).json()
                        && isJSONListIndexOperand(args.get(1).expr()) && !isMapType(getType(call.args().get(0)));
                if (!changed) {
                    return new KeyRewrite(e, json);
                }
                ImmutableList.Builder<CelExpr> built = ImmutableList.builder();
                args.forEach(r -> built.add(r.expr()));
                return new KeyRewrite(CelExpr.ofCall(e.id(), target, call.function(), built.build()), json);
            }
            case LIST -> {
                boolean changed = false;
                ImmutableList.Builder<CelExpr> elements = ImmutableList.builder();
                for (CelExpr element : e.list().elements()) {
                    CelExpr r = rewriteJSONKeyIndexes(element, level + 1, bound).expr();
                    changed |= r != element;
                    elements.add(r);
                }
                return new KeyRewrite(changed ? CelExpr.ofList(e.id(), elements.build(), e.list().optionalIndices()) : e,
                        false);
            }
            case MAP -> {
                boolean changed = false;
                ImmutableList.Builder<CelMap.Entry> entries = ImmutableList.builder();
                for (CelMap.Entry en : e.map().entries()) {
                    CelExpr k = rewriteJSONKeyIndexes(en.key(), level + 2, bound).expr();
                    CelExpr v = rewriteJSONKeyIndexes(en.value(), level + 2, bound).expr();
                    changed |= k != en.key() || v != en.value();
                    entries.add(CelExpr.ofMapEntry(en.id(), k, v, en.optionalEntry()));
                }
                return new KeyRewrite(changed ? CelExpr.ofMap(e.id(), entries.build()) : e, false);
            }
            case STRUCT -> {
                boolean changed = false;
                ImmutableList.Builder<CelStruct.Entry> entries = ImmutableList.builder();
                for (CelStruct.Entry en : e.struct().entries()) {
                    CelExpr v = rewriteJSONKeyIndexes(en.value(), level + 2, bound).expr();
                    changed |= v != en.value();
                    entries.add(CelExpr.ofStructEntry(en.id(), en.fieldKey(), v, en.optionalEntry()));
                }
                return new KeyRewrite(changed ? CelExpr.ofStruct(e.id(), e.struct().messageName(), entries.build()) : e,
                        false);
            }
            case COMPREHENSION -> {
                CelComprehension c = e.comprehension();
                KeyRewrite rangeRewrite = rewriteJSONKeyIndexes(c.iterRange(), level + 1, bound);
                CelExpr range = rangeRewrite.expr();
                Map<String, Boolean> accu = new HashMap<>(bound);
                accu.put(c.accuVar(), false);
                CelExpr init = rewriteJSONKeyIndexes(c.accuInit(), level + 1, bound).expr();
                CelExpr result = rewriteJSONKeyIndexes(c.result(), level + 1, accu).expr();
                // The element of a list held in JSON is a JSON value, and a key of it read by
                // index is the field of that name, as from a column (SPEC.md, "JSON key chains",
                // "Chains on loop elements"). An element of a list of strings takes no key, so
                // it is never read so.
                Map<String, Boolean> inner = new HashMap<>(accu);
                inner.put(c.iterVar(), c.iterVar2().isEmpty() && rangeRewrite.json());
                if (!c.iterVar2().isEmpty()) {
                    inner.put(c.iterVar2(), false);
                }
                CelExpr condition = rewriteJSONKeyIndexes(c.loopCondition(), level + 1, inner).expr();
                CelExpr step = rewriteJSONKeyIndexes(c.loopStep(), level + 1, inner).expr();
                if (range == c.iterRange() && init == c.accuInit() && result == c.result()
                        && condition == c.loopCondition() && step == c.loopStep()) {
                    return new KeyRewrite(e, false);
                }
                return new KeyRewrite(e.toBuilder().setComprehension(c.toBuilder().setIterRange(range)
                        .setAccuInit(init).setLoopCondition(condition).setLoopStep(step).setResult(result)
                        .build()).build(), false);
            }
            default -> {
                return new KeyRewrite(e, false);
            }
        }
    }


    /**
     * Fails with the depth limit if {@code e} starts a chain of more field and index steps than
     * the limit: each step is a level (cel2sql-conformance SPEC.md, "Limits", "Steps of a chain"),
     * so such a chain never converts, and it fails here, before any of it is written or
     * classified. The walk stops as soon as the limit is passed, so a chain of 10,000 keys costs
     * no more than one at the limit.
     */
    private void checkChainLength(CelExpr e) throws ConversionException {
        int steps = 0;
        CelExpr cur = e;
        while (true) {
            if (cur.getKind() == Kind.SELECT) {
                cur = cur.select().operand();
            } else if (cur.getKind() == Kind.CALL && INDEX.equals(cur.call().function())
                    && cur.call().args().size() == 2) {
                cur = cur.call().args().get(0);
            } else {
                return;
            }
            if (++steps > maxDepth) {
                throw new ConversionException(ErrorMessages.CONVERSION_FAILED,
                        "maximum recursion depth " + maxDepth + " exceeded");
            }
        }
    }

    /** Whether {@code name} is the element variable of a comprehension whose elements are JSON values. */
    private boolean isJSONElementVar(String name) {
        return jsonElementVars.containsKey(name) && iterVars.contains(name);
    }

    /**
     * Walks the access chain (SELECT operand or @index args[0]) up to the
     * root identifier and returns its name, or null if the root isn't an ident.
     */
    private String getRootIdentName(CelExpr expr) {
        CelExpr cur = expr;
        while (cur != null) {
            switch (cur.getKind()) {
                case IDENT -> { return cur.ident().name(); }
                case SELECT -> cur = cur.select().operand();
                case CALL -> {
                    CelCall call = cur.call();
                    if (INDEX.equals(call.function()) && !call.args().isEmpty()) {
                        cur = call.args().get(0);
                    } else {
                        return null;
                    }
                }
                default -> { return null; }
            }
        }
        return null;
    }

    /**
     * Checks if the JSON extraction is the final (text) extraction.
     * Used to determine whether to use -> (JSON) or ->> (text) operator.
     */
    private boolean isJSONTextExtraction(CelExpr expr) {
        // If this expression's result is used in a comparison or string context, extract as text
        // For now, the default is to extract as text (->>) for the final access
        // A non-final access (intermediate) uses -> to preserve JSON type
        CelType type = getType(expr);
        return type != null && type.kind() != CelKind.MAP && type.kind() != CelKind.LIST;
    }

    /**
     * Checks if a field in a select chain is a JSON array field.
     */
    private boolean isJSONArrayField(CelExpr expr) {
        TableAndField tf = getTableAndFieldFromSelectChain(expr);
        if (tf == null) return false;
        FieldSchema fieldSchema = findFieldSchema(tf.table, tf.field);
        return fieldSchema != null && (fieldSchema.isJSON() || fieldSchema.isJSONB()) && fieldSchema.repeated();
    }

    /**
     * Checks if an expression is a JSON object field access.
     */
    private boolean isJSONObjectFieldAccess(CelExpr expr) {
        if (expr.getKind() != Kind.SELECT) return false;
        return shouldUseJSONPath(expr.select().operand());
    }

    /**
     * Checks if an expression is a nested JSON access (operand is also a JSON select).
     */
    private boolean isNestedJSONAccess(CelExpr expr) {
        if (expr.getKind() != Kind.SELECT) return false;
        return shouldUseJSONPath(expr);
    }

    /**
     * True for a list held in JSON: a JSON column the schema marks as holding an array, or a
     * list-typed value inside a JSON column or variable ({@code doc.labels}).
     */
    private boolean isJSONArrayValue(CelExpr expr) {
        if (!isListType(getType(expr))) return false;
        return shouldUseJSONPath(expr) || isSchemaJSONValue(expr);
    }

    /** Writes a list held in JSON as JSON, not as text: {@code doc->'labels'}. */
    private void visitJSONArray(CelExpr expr) throws ConversionException {
        if (expr.getKind() == Kind.SELECT && shouldUseJSONPath(expr)) {
            visitJSONSelect(expr, false);
        } else {
            visit(expr);
        }
    }

    /**
     * Whether a JSON value is {@code jsonb}: what the schema says of its column, and true for a
     * JSON variable, which has no schema.
     */
    private boolean isJSONBValue(CelExpr expr) {
        String root = getRootIdentName(expr);
        if (root != null && isJSONElementVar(root)) {
            return jsonElementVars.get(root);
        }
        // A constant key read by index is a step of the path as a field is
        // (product.attributes.a["b"]): the column is found below every such step.
        CelExpr cur = expr;
        while (cur.getKind() == Kind.CALL || cur.getKind() == Kind.SELECT) {
            if (cur.getKind() == Kind.CALL) {
                if (!INDEX.equals(cur.call().function()) || cur.call().args().size() != 2
                        || !(isStringLiteral(cur.call().args().get(1))
                                || isJSONListIndexOperand(cur.call().args().get(1)))) {
                    break;
                }
                cur = cur.call().args().get(0);
            } else if (cur.select().operand().getKind() == Kind.IDENT) {
                break;
            } else {
                cur = cur.select().operand();
            }
        }
        TableAndField tf = getTableAndFieldFromSelectChain(cur);
        if (tf != null) {
            FieldSchema fieldSchema = findFieldSchema(tf.table, tf.field);
            if (fieldSchema != null) {
                return fieldSchema.isJSONB();
            }
        }
        return true;
    }

    /**
     * Gets the JSON array function name based on the JSON type.
     */
    private String getJSONArrayFunction(boolean isJSONB, boolean asText) {
        if (isJSONB) {
            return asText ? "jsonb_array_elements_text" : "jsonb_array_elements";
        } else {
            return asText ? "json_array_elements_text" : "json_array_elements";
        }
    }

    // ========================================================================
    // Schema Helpers
    // ========================================================================

    /**
     * Extracts table and field name from a select chain like table.field or field.
     */
    private TableAndField getTableAndFieldFromSelectChain(CelExpr expr) {
        if (expr.getKind() == Kind.SELECT) {
            CelSelect sel = expr.select();
            CelExpr operand = sel.operand();

            // Check if operand is an ident (direct field access or table.field)
            if (operand.getKind() == Kind.IDENT) {
                String table = operand.ident().name();
                String field = sel.field();
                return new TableAndField(table, field);
            }

            // Walk up the chain to find the root
            if (operand.getKind() == Kind.SELECT) {
                return getTableAndFieldFromSelectChain(operand);
            }
        }

        // For ident expressions, there's no table prefix
        if (expr.getKind() == Kind.IDENT) {
            return new TableAndField("", expr.ident().name());
        }

        return null;
    }

    /**
     * Finds a field schema by table name and field name.
     */
    private FieldSchema findFieldSchema(String table, String field) {
        if (schemas == null) return null;

        // Try table-specific lookup first
        if (table != null && !table.isEmpty()) {
            Schema schema = schemas.get(table);
            if (schema != null) {
                Optional<FieldSchema> fs = schema.findField(field);
                if (fs.isPresent()) return fs.get();
            }
        }

        // Try all schemas
        for (Schema schema : schemas.values()) {
            Optional<FieldSchema> fs = schema.findField(field);
            if (fs.isPresent()) return fs.get();
        }

        return null;
    }

    /**
     * Gets the array dimension for a field.
     */
    private int getArrayDimension(CelExpr expr) {
        TableAndField tf = getTableAndFieldFromSelectChain(expr);
        if (tf != null) {
            FieldSchema fieldSchema = findFieldSchema(tf.table, tf.field);
            if (fieldSchema != null && fieldSchema.dimensions() > 0) {
                return fieldSchema.dimensions();
            }
        }
        return 1;
    }

    /**
     * Simple record to hold table and field names from a select chain.
     */
    private record TableAndField(String table, String field) {}

    // ========================================================================
    // Utility Helpers
    // ========================================================================

    /**
     * Escapes the characters that are special inside a LIKE pattern:
     * {@code %} (any sequence), {@code _} (any single character) and
     * {@code \} (the escape).
     *
     * <p>It returns the pattern's value, not SQL text. Quoting it as a string
     * literal is the dialect's job ({@code writeStringLiteral}), because the
     * rules for quotes and backslashes inside a literal differ between
     * databases.</p>
     */
    private String escapeLikePattern(String value) {
        StringBuilder sb = new StringBuilder(value.length());
        for (int i = 0; i < value.length(); i++) {
            char c = value.charAt(i);
            switch (c) {
                case '%' -> sb.append("\\%");
                case '_' -> sb.append("\\_");
                case '\\' -> sb.append("\\\\");
                default -> sb.append(c);
            }
        }
        return sb.toString();
    }

    /**
     * Gets the string value from a string literal expression.
     */
    private String getStringValue(CelExpr expr) {
        if (isStringLiteral(expr)) {
            return expr.constant().stringValue();
        }
        return "";
    }

    // ========================================================================
    // Parenthesization / Precedence Helpers
    // ========================================================================

    /**
     * Visits an expression that is used as a boolean predicate: the whole condition, an operand
     * of {@code AND}/{@code OR}/{@code NOT}, the condition of a conditional, or a comprehension's
     * predicate. A constant condition ({@link #constantCondition}) is handed to
     * {@link Dialect#writeConstantCondition} ({@code 1 = 0} on OpenSearch), and a bare boolean
     * column to {@link Dialect#writeBooleanFieldPredicate}, which may have to spell it out as a
     * comparison ({@code active = true} on OpenSearch).
     */
    private void visitPredicate(CelExpr expr) throws ConversionException {
        Boolean constant = conditionConstant(expr);
        if (constant != null) {
            checkConstantNames(expr);
            dialect.writeConstantCondition(str, constant);
            return;
        }
        if (!isBooleanField(expr)) {
            visit(expr);
            return;
        }
        dialect.writeBooleanFieldPredicate(str, () -> visit(expr));
    }

    /**
     * Visits an operand of {@code AND}, {@code OR} or {@code NOT}: a bare boolean column or a
     * constant condition by {@link #visitPredicate}, which never needs parentheses, anything else by
     * {@link #visitMaybeNested}.
     */
    private void visitPredicateOperand(CelExpr parent, CelExpr child) throws ConversionException {
        if (isBooleanField(child) || conditionConstant(child) != null) {
            visitPredicate(child);
            return;
        }
        visitMaybeNested(parent, child);
    }

    /**
     * The value of {@code expr} if it is a condition that is constant whatever the row, else
     * null: a boolean literal, membership in an empty list literal ({@code x in []}, false), or
     * {@code exists()}/{@code exists_one()} (false) or {@code all()} (true) over one
     * (cel2sql-conformance SPEC.md, "Empty lists").
     */
    private Boolean constantCondition(CelExpr expr) {
        switch (expr.getKind()) {
            case CONSTANT -> {
                return isBoolLiteral(expr) ? expr.constant().booleanValue() : null;
            }
            case CALL -> {
                CelCall call = expr.call();
                if ((IN.equals(call.function()) || OLD_IN.equals(call.function())) && call.args().size() == 2
                        && isEmptyListValue(call.args().get(1))) {
                    return false;
                }
                return null;
            }
            case COMPREHENSION -> {
                return emptyListComprehensionValue(expr.comprehension());
            }
            default -> {
                return null;
            }
        }
    }

    /**
     * The value of {@code exists()}, {@code exists_one()} (false) or {@code all()} (true) over an
     * empty list literal, else null.
     */
    private Boolean emptyListComprehensionValue(CelComprehension comp) {
        if (!isEmptyListValue(comp.iterRange())) {
            return null;
        }
        return switch (identifyComprehension(comp)) {
            case EXISTS, EXISTS_ONE -> false;
            case ALL -> true;
            default -> null;
        };
    }

    /**
     * Checks the names of a constant condition ({@link #constantCondition}) before it is written:
     * the iteration variables of {@code exists()}, {@code exists_one()} or {@code all()} over an
     * empty list, and of the {@code map()} and {@code filter()} that make the empty list, as of
     * {@code x in [].map(y, ...)}. Whether an expression converts does not depend on whether its
     * list is empty (SPEC.md, "Empty lists", "Names come first"). A boolean literal has none.
     */
    private void checkConstantNames(CelExpr expr) throws ConversionException {
        switch (expr.getKind()) {
            case COMPREHENSION -> checkEmptyListNames(expr);
            case CALL -> {
                CelCall call = expr.call();
                if ((IN.equals(call.function()) || OLD_IN.equals(call.function())) && call.args().size() == 2) {
                    checkEmptyListNames(call.args().get(1));
                }
            }
            default -> { }
        }
    }

    /**
     * Checks the iteration variables of the comprehensions of an empty list value
     * ({@link #isEmptyListValue}) or of a comprehension over one, outermost first, against the
     * rules for a loop variable's name ({@link Dialect#validateLoopVariableName}). Linear in the
     * chain, which the expression's depth limit bounds.
     */
    private void checkEmptyListNames(CelExpr written) throws ConversionException {
        CelExpr expr = withoutEmptyListOperands(written);
        while (expr.getKind() == Kind.COMPREHENSION) {
            CelComprehension comp = expr.comprehension();
            dialect.validateLoopVariableName(comp.iterVar());
            if (!comp.iterVar2().isEmpty()) {
                dialect.validateLoopVariableName(comp.iterVar2());
            }
            expr = withoutEmptyListOperands(comp.iterRange());
        }
    }

    /**
     * Whether {@code expr} is the empty list: the literal {@code []}, or {@code map()} or
     * {@code filter()} of one (SPEC.md, "Empty lists").
     */
    private boolean isEmptyListValue(CelExpr written) {
        // [] + [] is []: empty literal operands of a concatenation are left out first.
        CelExpr expr = withoutEmptyListOperands(written);
        if (expr.getKind() == Kind.LIST) {
            return expr.list().elements().isEmpty();
        }
        if (expr.getKind() != Kind.COMPREHENSION) {
            return false;
        }
        ComprehensionKind kind = identifyComprehension(expr.comprehension());
        return (kind == ComprehensionKind.MAP || kind == ComprehensionKind.FILTER)
                && isEmptyListValue(expr.comprehension().iterRange());
    }

    /**
     * {@link #constantCondition}, except for {@code x in []} away from the top ({@link #topExprs})
     * where {@code x} is a JSON value that may be missing: CEL fails on it there, and the SQL must
     * be NULL (SPEC.md, "Missing keys and JSON null").
     */
    private Boolean conditionConstant(CelExpr expr) {
        Boolean constant = constantCondition(expr);
        if (constant != null && !topExprs.contains(expr.id()) && isJSONValueInEmptyList(expr)) {
            return null;
        }
        return constant;
    }

    /** Whether {@code expr} is {@code x in []} where {@code x} is a JSON value ({@link #isJSONValueElement}). */
    private boolean isJSONValueInEmptyList(CelExpr expr) {
        if (expr.getKind() != Kind.CALL) {
            return false;
        }
        CelCall call = expr.call();
        return (IN.equals(call.function()) || OLD_IN.equals(call.function())) && call.args().size() == 2
                && isEmptyListValue(call.args().get(1)) && isJSONValueElement(call.args().get(0));
    }

    /**
     * Whether {@code expr} is a boolean column: an identifier, or a field selection that is not a
     * {@code has()} test, whose CEL type is {@code bool}.
     */
    private boolean isBooleanField(CelExpr expr) {
        if (expr.getKind() == Kind.SELECT) {
            if (expr.select().testOnly()) {
                return false;
            }
        } else if (expr.getKind() != Kind.IDENT) {
            return false;
        }
        return isBoolType(getType(expr));
    }

    /**
     * Visits a child expression, wrapping it in parentheses if needed based on
     * operator precedence.
     */
    private void visitMaybeNested(CelExpr parent, CelExpr child) throws ConversionException {
        visitMaybeNested(parent, child, isLeftRecursive(parent, child));
    }

    /**
     * {@link #visitMaybeNested(CelExpr, CelExpr)} for an operand the SQL writes on the side
     * {@code writtenRight} says, which may not be its side in the CEL call: {@code d + ts} is
     * written {@code ts + d}, so {@code (updated_at - created_at) + created_at} is
     * {@code created_at + (updated_at - created_at)}.
     */
    private void visitMaybeNested(CelExpr parent, CelExpr child, boolean writtenRight) throws ConversionException {
        boolean needsParens = isComplexOperatorWithRespectTo(parent, child, writtenRight)
                || isCompoundAccessorIn(parent, child) || isCompoundUnaryMinusIn(parent, child)
                || isNegationOperandOfComparison(parent, child);
        if (!needsParens) {
            visit(child);
            return;
        }
        CelExpr outer = wholeExpr;
        wholeExpr = child;
        try {
            str.append('(');
            visit(child);
            str.append(')');
        } finally {
            wholeExpr = outer;
        }
    }

    /**
     * Writes an operand of a comparison. {@code first} is true for the operand written first;
     * it begins the expression when the comparison is a whole expression ({@link #wholeExpr}).
     * Anywhere else, a JSON access is written by {@link Dialect#writeJSONComparisonOperand},
     * which DuckDB parenthesizes because its {@code ->>} binds more loosely than an operator
     * to its left before 2.0.
     */
    private void visitComparisonOperand(CelExpr comparison, CelExpr operand, boolean first)
            throws ConversionException {
        valueDepth++;
        try {
            if (!visitJSONComparisonOperand(comparison, operand, first)) {
                visitMaybeNested(comparison, operand);
            }
        } finally {
            valueDepth--;
        }
    }

    /**
     * Writes {@code operand} if it is a JSON access that something may precede, and answers
     * whether it did; see {@link #visitComparisonOperand}.
     */
    private boolean visitJSONComparisonOperand(CelExpr comparison, CelExpr operand, boolean first)
            throws ConversionException {
        if (first && comparison == wholeExpr) {
            return false;
        }
        if (isJSONFieldAccess(operand)) {
            visitJSONSelect(operand, isJSONTextExtraction(operand), true);
            return true;
        }
        if (isDynJSONListElement(operand)) {
            dialect.writeJSONListIndexComparisonOperand(str, () -> visit(operand));
            return true;
        }
        return false;
    }

    /**
     * Writes the element of {@code elem in list}, an operand of a comparison. A JSON access is
     * written by {@link Dialect#writeJSONComparisonOperand} even when the membership test is the
     * whole condition: on DuckDB {@code (page->>'title') = ANY([...])}
     * (cel2sql-conformance {@code json/json_in_list}).
     */
    private void visitInElement(CelExpr in, CelExpr elem) throws ConversionException {
        if (isJSONUint(elem)) {
            dialect.writeJSONUint(str, () -> visit(elem));
            return;
        }
        if (isJSONNumberElement(in, elem)) {
            dialect.writeJSONNumber(str, () -> visit(elem));
            return;
        }
        if (!visitJSONComparisonOperand(in, elem, false)) {
            visit(elem);
        }
    }

    /**
     * Whether the element of {@code elem in list} is a JSON number: a JSON value whose CEL type
     * is a number, or that is sought in a list of numbers not held in JSON (SPEC.md, "JSON
     * numbers"): {@code (x->>'k')::numeric = ANY(ARRAY[1, 5])}.
     */
    private boolean isJSONNumberElement(CelExpr in, CelExpr elem) {
        if (in.getKind() != Kind.CALL || in.call().args().size() != 2 || !isJSONValueElement(elem)) {
            return false;
        }
        CelExpr collection = in.call().args().get(1);
        if (shouldUseJSONPath(collection) || isJSONArrayValue(collection)) {
            return false;
        }
        if (isNumericType(getType(elem))) {
            return true;
        }
        return getType(collection) instanceof ListType listType && isNumericType(listType.elemType());
    }

    /**
     * Writes an operand of string concatenation; a JSON access is written by
     * {@link Dialect#writeJSONConcatOperand}.
     */
    private void visitConcatOperand(CelExpr concat, CelExpr operand, boolean leftOperand)
            throws ConversionException {
        if (isJSONFieldAccess(operand)) {
            boolean isFinal = isJSONTextExtraction(operand);
            visitJSONSelect(operand, (writeBase, path) ->
                    dialect.writeJSONConcatOperand(str, writeBase, path, isFinal, leftOperand));
            return;
        }
        if (isJSONListElement(operand)) {
            dialect.writeJSONListIndexConcatOperand(str, () -> visit(operand), leftOperand);
            return;
        }
        visitMaybeNested(concat, operand);
    }

    /**
     * Whether {@code expr} is {@code doc.labels[0]}: a constant index into a list held in JSON,
     * which {@link #visitCallListIndex} writes as a step of the path ({@link Dialect#writeJSONListIndex}).
     */
    private boolean isJSONListElement(CelExpr expr) {
        if (expr.getKind() != Kind.CALL || !INDEX.equals(expr.call().function()) || expr.call().args().size() != 2) {
            return false;
        }
        CelExpr list = expr.call().args().get(0);
        CelExpr index = expr.call().args().get(1);
        return index.getKind() == Kind.CONSTANT && index.constant().getKind() == CelConstant.Kind.INT64_VALUE
                && isJSONFieldAccess(list) && isListType(getType(list));
    }

    /**
     * Whether {@code child} is a unary minus whose SQL is more than one term
     * ({@link Dialect#isCompoundUnaryMinus}, OpenSearch's {@code 0 - x}) and {@code parent} an
     * arithmetic operator or unary minus, where it must be parenthesized:
     * {@code a - (0 - x)}, {@code (0 - x) * 2}.
     */
    private boolean isCompoundUnaryMinusIn(CelExpr parent, CelExpr child) {
        if (!dialect.isCompoundUnaryMinus() || child.getKind() != Kind.CALL
                || !NEGATE.equals(child.call().function()) || parent.getKind() != Kind.CALL) {
            return false;
        }
        return switch (parent.call().function()) {
            case ADD, SUBTRACT, MULTIPLY, DIVIDE, MODULO, NEGATE -> true;
            default -> false;
        };
    }

    /**
     * Whether {@code child} is {@code !x}, an operand of the comparison {@code parent}: it is
     * parenthesized, {@code active = (NOT adult)}, as {@code NOT} binds less tightly than a
     * comparison and {@code active = NOT adult} is a syntax error on MySQL and Spark
     * (cel2sql-conformance SPEC.md, "Negation as an operand"). On OpenSearch it is
     * {@code active = (adult = false)}.
     */
    private boolean isNegationOperandOfComparison(CelExpr parent, CelExpr child) {
        if (child.getKind() != Kind.CALL || !LOGICAL_NOT.equals(child.call().function())
                || parent.getKind() != Kind.CALL) {
            return false;
        }
        return switch (parent.call().function()) {
            case EQUALS, NOT_EQUALS, LESS, LESS_EQUALS, GREATER, GREATER_EQUALS -> true;
            default -> false;
        };
    }

    /**
     * Checks if the child expression is a complex operator that needs parenthesization
     * with respect to the parent expression.
     */
    private boolean isComplexOperatorWithRespectTo(CelExpr parent, CelExpr child) {
        return isComplexOperatorWithRespectTo(parent, child, isLeftRecursive(parent, child));
    }

    /** {@link #isComplexOperatorWithRespectTo(CelExpr, CelExpr)}, the child written on the right iff {@code writtenRight}. */
    private boolean isComplexOperatorWithRespectTo(CelExpr parent, CelExpr child, boolean writtenRight) {
        if (!isComplexOperator(child)) return false;
        if (!isComplexOperator(parent)) return false;

        String parentOp = getOperator(parent);
        String childOp = getOperator(child);

        if (parentOp == null || childOp == null) return false;

        // If same precedence, check for left-recursiveness
        if (isSamePrecedence(parentOp, childOp)) {
            // The right-hand side of a left-associative operator needs parens: a - (b - c).
            // AND and OR are associative, so a AND (b AND c) is written a AND b AND c, as
            // upstream does; CEL's parser nests a chain of 5 or more of them on the right.
            if (LOGICAL_AND.equals(parentOp) || LOGICAL_OR.equals(parentOp)) return false;
            return writtenRight;
        }

        // If child has lower precedence than parent, needs parens
        return isLowerPrecedence(childOp, parentOp);
    }

    /**
     * Checks if an expression is a complex operator (binary, unary, or ternary).
     */
    private boolean isComplexOperator(CelExpr expr) {
        if (expr.getKind() != Kind.CALL) return false;
        String op = expr.call().function();
        return isBinaryOrTernaryOperator(op) || LOGICAL_NOT.equals(op) || NEGATE.equals(op);
    }

    /**
     * Gets the operator name from a call expression.
     */
    private String getOperator(CelExpr expr) {
        if (expr.getKind() != Kind.CALL) return null;
        return expr.call().function();
    }

    /**
     * Checks if two operators have the same precedence.
     */
    private boolean isSamePrecedence(String op1, String op2) {
        return getPrecedence(op1) == getPrecedence(op2);
    }

    /**
     * Checks if op1 has lower precedence than op2.
     */
    private boolean isLowerPrecedence(String op1, String op2) {
        return getPrecedence(op1) > getPrecedence(op2);
    }

    /**
     * Gets the precedence level for an operator. Higher number = lower precedence (binds less tightly).
     */
    private int getPrecedence(String op) {
        return PRECEDENCE_MAP.getOrDefault(op, 0);
    }

    /**
     * Checks if a child expression is the right-hand side operand of a binary parent,
     * making it potentially need parenthesization for left-recursive operators.
     */
    private boolean isLeftRecursive(CelExpr parent, CelExpr child) {
        if (parent.getKind() != Kind.CALL) return false;
        CelCall call = parent.call();
        if (call.args().size() != 2) return false;
        // Child is left-recursive if it's the RHS of the parent
        return call.args().get(1).id() == child.id();
    }

    /**
     * Checks if an operator name represents a binary or ternary operator.
     */
    private boolean isBinaryOrTernaryOperator(String op) {
        return switch (op) {
            case CONDITIONAL, LOGICAL_AND, LOGICAL_OR, EQUALS, NOT_EQUALS,
                 LESS, LESS_EQUALS, GREATER, GREATER_EQUALS,
                 ADD, SUBTRACT, MULTIPLY, DIVIDE, MODULO,
                 IN, OLD_IN, INDEX -> true;
            default -> false;
        };
    }
}
