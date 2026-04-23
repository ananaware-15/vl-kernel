package com.tracelink.dnp.sdk.context.worldview.utils;

import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.stream.Collectors;

import static com.tracelink.dnp.sdk.context.worldview.utils.LakehouseQueryUtils.quoteIdentifier;

public class LuceneFilterConversion {
    public static final String INDEX_LUCENE_SUBTYPE = "indexLuceneSubType";

    private final String luceneFilter;
    private final Map<String, String> fieldTypes;
    private final Node ast;

    public LuceneFilterConversion(String luceneFilter, Map<String, String> fieldTypes) {
        this.luceneFilter = Objects.requireNonNull(luceneFilter, "luceneFilter cannot be null");
        this.fieldTypes = Objects.requireNonNull(fieldTypes, "fieldTypes cannot be null");

        Parser parser = new Parser(luceneFilter);
        Node parsed = parser.parseExpression();
        parser.ensureComplete();
        this.ast = removeIndexLuceneSubType(parsed);
    }

    public String getSqlClause() {
        if (ast == null) {
            return "";
        }
        return ast.toSql(fieldTypes);
    }

    private Node removeIndexLuceneSubType(Node node) {
        if (node == null) {
            return null;
        }

        if (node instanceof ComparisonNode) {
            ComparisonNode comparisonNode = (ComparisonNode) node;
            return INDEX_LUCENE_SUBTYPE.equals(comparisonNode.field) ? null : comparisonNode;
        }

        if (node instanceof NotNode) {
            Node child = removeIndexLuceneSubType(((NotNode) node).child);
            return child == null ? null : new NotNode(child);
        }

        if (node instanceof BinaryNode) {
            BinaryNode binaryNode = (BinaryNode) node;
            Node left = removeIndexLuceneSubType(binaryNode.left);
            Node right = removeIndexLuceneSubType(binaryNode.right);

            if (left == null) {
                return right;
            }
            if (right == null) {
                return left;
            }

            if (binaryNode instanceof AndNode) {
                return new AndNode(left, right);
            }
            return new OrNode(left, right);
        }

        return node;
    }

    private interface Node {
        String toSql(Map<String, String> fieldTypes);
    }

    private abstract static class BinaryNode implements Node {
        protected final Node left;
        protected final Node right;

        protected BinaryNode(Node left, Node right) {
            this.left = left;
            this.right = right;
        }
    }

    private static final class AndNode extends BinaryNode {
        private AndNode(Node left, Node right) {
            super(left, right);
        }

        @Override
        public String toSql(Map<String, String> fieldTypes) {
            return "(" + left.toSql(fieldTypes) + " AND " + right.toSql(fieldTypes) + ")";
        }
    }

    private static final class OrNode extends BinaryNode {
        private OrNode(Node left, Node right) {
            super(left, right);
        }

        @Override
        public String toSql(Map<String, String> fieldTypes) {
            return "(" + left.toSql(fieldTypes) + " OR " + right.toSql(fieldTypes) + ")";
        }
    }

    private static final class NotNode implements Node {
        private final Node child;

        private NotNode(Node child) {
            this.child = child;
        }

        @Override
        public String toSql(Map<String, String> fieldTypes) {
            return "(NOT " + child.toSql(fieldTypes) + ")";
        }
    }

    private static final class ComparisonNode implements Node {
        private final String field;
        private final String operator;
        private final String value;
        private final String secondValue;

        private ComparisonNode(String field, String operator, String value, String secondValue) {
            this.field = field;
            this.operator = operator;
            this.value = value;
            this.secondValue = secondValue;
        }

        @Override
        public String toSql(Map<String, String> fieldTypes) {
            String fieldType = fieldTypes.get(field);
            String quotedField = quoteIdentifier(field);
            if (fieldType == null) {
                throw new IllegalArgumentException("Unknown field in Lucene filter: " + field);
            }

            switch (operator) {
                case "=":
                    return quotedField + " = " + formatValue(value, fieldType);
                case "!=":
                    return quotedField + " <> " + formatValue(value, fieldType);
                case ">":
                case ">=":
                case "<":
                case "<=":
                    return quotedField + " " + operator + " " + formatValue(value, fieldType);
                case "LIKE":
                    return quotedField + " LIKE " + formatValue(toSqlWildcard(value), fieldType);
                case "RANGE_CLOSED":
                    return "(" + quotedField + " >= " + formatValue(value, fieldType)
                            + " AND " + quotedField + " <= " + formatValue(secondValue, fieldType) + ")";
                case "RANGE_OPEN":
                    return "(" + quotedField + " > " + formatValue(value, fieldType)
                            + " AND " + quotedField + " < " + formatValue(secondValue, fieldType) + ")";
                case "RANGE_OPEN_CLOSED":
                    return "(" + quotedField + " > " + formatValue(value, fieldType)
                            + " AND " + quotedField + " <= " + formatValue(secondValue, fieldType) + ")";
                case "RANGE_CLOSED_OPEN":
                    return "(" + quotedField + " >= " + formatValue(value, fieldType)
                            + " AND " + quotedField + " < " + formatValue(secondValue, fieldType) + ")";
                default:
                    throw new IllegalArgumentException("Unsupported operator: " + operator);
            }
        }

        private static String toSqlWildcard(String raw) {
            return raw.replace("*", "%").replace("?", "_");
        }

        private static String formatValue(String raw, String fieldType) {
            if (isNumeric(fieldType)) {
                return stripQuotes(raw);
            }
            if (isBoolean(fieldType)) {
                return stripQuotes(raw).toLowerCase(Locale.ROOT);
            }
            return "'" + stripQuotes(raw).replace("'", "''") + "'";
        }

        private static boolean isNumeric(String fieldType) {
            String normalized = fieldType.toLowerCase(Locale.ROOT);
            return normalized.contains("number")
                    || normalized.contains("int")
                    || normalized.contains("long")
                    || normalized.contains("double")
                    || normalized.contains("float")
                    || normalized.contains("decimal")
                    || normalized.contains("percent");
        }

        private static boolean isBoolean(String fieldType) {
            return fieldType.toLowerCase(Locale.ROOT).contains("boolean");
        }

        private static String stripQuotes(String raw) {
            if (raw == null || raw.length() < 2) {
                return raw;
            }
            if ((raw.startsWith("\"") && raw.endsWith("\""))
                    || (raw.startsWith("'") && raw.endsWith("'"))) {
                return raw.substring(1, raw.length() - 1);
            }
            return raw;
        }
    }

    private enum TokenType {
        LPAREN,
        RPAREN,
        COLON,
        AND,
        OR,
        NOT,
        WORD,
        EOF
    }

    private static final class Token {
        private final TokenType type;
        private final String text;

        private Token(TokenType type, String text) {
            this.type = type;
            this.text = text;
        }
    }

    private static final class Parser {
        private final List<Token> tokens;
        private int index;

        private Parser(String input) {
            this.tokens = new Tokenizer(input).tokenize();
        }

        private Node parseExpression() {
            return parseOr();
        }

        private Node parseOr() {
            Node node = parseAnd();
            while (match(TokenType.OR)) {
                node = new OrNode(node, parseAnd());
            }
            return node;
        }

        private Node parseAnd() {
            Node node = parseUnary();
            while (match(TokenType.AND)) {
                node = new AndNode(node, parseUnary());
            }
            return node;
        }

        private Node parseUnary() {
            if (match(TokenType.NOT)) {
                return new NotNode(parseUnary());
            }

            if (match(TokenType.LPAREN)) {
                Node inner = parseExpression();
                expect(TokenType.RPAREN);
                return inner;
            }

            return parseComparison();
        }

        private Node parseComparison() {
            String field = expect(TokenType.WORD).text;
            expect(TokenType.COLON);
            String value = expect(TokenType.WORD).text;

            if (value.startsWith("[") || value.startsWith("{")) {
                return parseRange(field, value);
            }
            if (value.startsWith(">=")) {
                return new ComparisonNode(field, ">=", value.substring(2), null);
            }
            if (value.startsWith("<=")) {
                return new ComparisonNode(field, "<=", value.substring(2), null);
            }
            if (value.startsWith(">")) {
                return new ComparisonNode(field, ">", value.substring(1), null);
            }
            if (value.startsWith("<")) {
                return new ComparisonNode(field, "<", value.substring(1), null);
            }
            if (value.startsWith("!")) {
                return new ComparisonNode(field, "!=", value.substring(1), null);
            }
            if (value.contains("*") || value.contains("?")) {
                return new ComparisonNode(field, "LIKE", value, null);
            }
            return new ComparisonNode(field, "=", value, null);
        }

        private Node parseRange(String field, String token) {
            boolean leftInclusive = token.startsWith("[");
            boolean rightInclusive = token.endsWith("]");

            String content = token.substring(1, token.length() - 1).trim();
            int splitIndex = content.toUpperCase(Locale.ROOT).indexOf(" TO ");
            if (splitIndex < 0) {
                throw new IllegalArgumentException("Invalid Lucene range: " + token);
            }

            String start = content.substring(0, splitIndex).trim();
            String end = content.substring(splitIndex + 4).trim();

            if (leftInclusive && rightInclusive) {
                return new ComparisonNode(field, "RANGE_CLOSED", start, end);
            }
            if (!leftInclusive && !rightInclusive) {
                return new ComparisonNode(field, "RANGE_OPEN", start, end);
            }
            if (!leftInclusive) {
                return new ComparisonNode(field, "RANGE_OPEN_CLOSED", start, end);
            }
            return new ComparisonNode(field, "RANGE_CLOSED_OPEN", start, end);
        }

        private boolean match(TokenType type) {
            if (peek().type == type) {
                index++;
                return true;
            }
            return false;
        }

        private Token expect(TokenType type) {
            Token token = peek();
            if (token.type != type) {
                throw new IllegalArgumentException("Expected " + type + " but found " + token.text);
            }
            index++;
            return token;
        }

        private Token peek() {
            return tokens.get(index);
        }

        private void ensureComplete() {
            if (peek().type != TokenType.EOF) {
                throw new IllegalArgumentException("Unexpected trailing token: " + peek().text);
            }
        }
    }

    private static final class Tokenizer {
        private final String input;
        private int index;

        private Tokenizer(String input) {
            this.input = input == null ? "" : input.trim();
        }

        private List<Token> tokenize() {
            List<Token> tokens = new ArrayList<>();

            while (index < input.length()) {
                char character = input.charAt(index);

                if (Character.isWhitespace(character)) {
                    index++;
                    continue;
                }

                if (character == '(') {
                    tokens.add(new Token(TokenType.LPAREN, "("));
                    index++;
                    continue;
                }
                if (character == ')') {
                    tokens.add(new Token(TokenType.RPAREN, ")"));
                    index++;
                    continue;
                }
                if (character == ':') {
                    tokens.add(new Token(TokenType.COLON, ":"));
                    index++;
                    continue;
                }

                String word = readWord();
                String upper = word.toUpperCase(Locale.ROOT);

                if ("AND".equals(upper)) {
                    tokens.add(new Token(TokenType.AND, word));
                } else if ("OR".equals(upper)) {
                    tokens.add(new Token(TokenType.OR, word));
                } else if ("NOT".equals(upper)) {
                    tokens.add(new Token(TokenType.NOT, word));
                } else {
                    tokens.add(new Token(TokenType.WORD, word));
                }
            }

            tokens.add(new Token(TokenType.EOF, ""));
            return tokens;
        }

        private String readWord() {
            char current = input.charAt(index);

            if (current == '"' || current == '\'') {
                return readQuoted(current);
            }

            if (current == '[' || current == '{') {
                return readRange();
            }

            StringBuilder sb = new StringBuilder();
            while (index < input.length()) {
                char character = input.charAt(index);
                if (Character.isWhitespace(character) || character == '(' || character == ')' || character == ':') {
                    break;
                }
                sb.append(character);
                index++;
            }
            return sb.toString();
        }

        private String readQuoted(char quote) {
            StringBuilder sb = new StringBuilder();
            sb.append(quote);
            index++;

            while (index < input.length()) {
                char character = input.charAt(index++);
                sb.append(character);
                if (character == quote) {
                    break;
                }
            }
            return sb.toString();
        }

        private String readRange() {
            StringBuilder sb = new StringBuilder();
            char start = input.charAt(index);
            char end = start == '[' ? ']' : '}';
            sb.append(start);
            index++;

            while (index < input.length()) {
                char character = input.charAt(index++);
                sb.append(character);
                if (character == end) {
                    break;
                }
            }
            return sb.toString();
        }
    }
}
