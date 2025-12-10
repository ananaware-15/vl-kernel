package com.tracelink.dnp.sdk.context.worldview.utils;

import org.opensearch.common.unit.Fuzziness;
import org.opensearch.index.query.BoolQueryBuilder;
import org.opensearch.index.query.FuzzyQueryBuilder;
import org.opensearch.index.query.MatchPhraseQueryBuilder;
import org.opensearch.index.query.MultiMatchQueryBuilder;
import org.opensearch.index.query.QueryBuilder;
import org.opensearch.index.query.QueryBuilders;
import org.opensearch.index.query.MatchQueryBuilder;
import org.opensearch.index.query.QueryStringQueryBuilder;
import org.opensearch.index.query.RangeQueryBuilder;
import org.opensearch.index.query.RegexpQueryBuilder;
import org.opensearch.index.query.TermQueryBuilder;
import org.opensearch.index.query.TermsQueryBuilder;
import org.opensearch.index.query.WildcardQueryBuilder;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * Parses OpenSearch query string syntax and converts to DSL JSON format
 * with mapping-aware query type selection and parenthesis support
 */
public class QueryStringQueryToDSLConverter {

    private static final Pattern QUOTED_PHRASE = Pattern.compile("\"([^\"]+)\"");
    // Updated to match field names with escaped colons followed by unescaped colon
    // Pattern explanation: Match word chars, dots, dashes, hashes, or (\:) then an unescaped : then range syntax
    private static final Pattern RANGE_QUERY = Pattern.compile(
            "((?:[\\w.\\-#]|\\\\:)+):([\\[{])(.*?)\\s+TO\\s+(.*?)([\\]}])");
    // Comparison operators for one-sided ranges: >, >=, <, <=
    private static final Pattern COMPARISON_QUERY = Pattern.compile(
            "((?:[\\w.\\-#]|\\\\:)+):(>=|>|<=|<)(.+)");
    private static final Pattern IN_QUERY = Pattern.compile(
            "((?:[\\w.\\-#]|\\\\:)+)\\s+IN\\s+\\(([^)]+)\\)", Pattern.CASE_INSENSITIVE);
    private static final Pattern FUZZY_QUERY = Pattern.compile("((?:[\\w.\\-#]|\\\\:)+)~(\\d*)");
    private static final Pattern WILDCARD_QUERY = Pattern.compile(".*[*?].*");
    private static final Pattern REGEXP_QUERY = Pattern.compile("^\\/(.+)\\/$");
    // _exists_ patterns: _exists_:field or !_exists_:field
    private static final Pattern EXISTS_QUERY = Pattern.compile("_exists_:((?:[\\w.\\-#]|\\\\:)+)");
    private static final Pattern NOT_EXISTS_QUERY = Pattern.compile("!_exists_:((?:[\\w.\\-#]|\\\\:)+)");

    private final FieldDataTypeProvider mappingProvider;

    /**
     * Field mapping provider interface
     */
    public interface FieldDataTypeProvider {
        String getFieldType(String fieldName);

        /**
         * Get all field names that start with the given prefix.
         * This is used for wildcard object field expansion (e.g., "object.*")
         *
         * @param prefix The field prefix to search for
         * @return List of field names that start with the prefix, or empty list if none found
         */
        default List<String> getFieldsWithPrefix(String prefix) {
            return Collections.emptyList();
        }
    }

    public QueryStringQueryToDSLConverter(FieldDataTypeProvider mappingProvider) {
        this.mappingProvider = mappingProvider;
    }

    /**
     * Constructor of the convertor that takes a single or multiple OpenSearch mappings
     *
     * @param mappingProviders  List of OpenSearch mapping(s)
     */
    public QueryStringQueryToDSLConverter(List<FieldDataTypeProvider> mappingProviders) {
        if (mappingProviders.size() == 1) {
            this.mappingProvider = mappingProviders.get(0);
        } else {
            this.mappingProvider = new CompositeDataTypeMapping(mappingProviders);
        }
    }

    public static class FieldDataTypeMapping implements FieldDataTypeProvider {
        private final Map<String, String> fieldTypes;

        public FieldDataTypeMapping() {
            this.fieldTypes = new HashMap<>();
        }

        public FieldDataTypeMapping(Map<String, String> fieldTypes) {
            this.fieldTypes = fieldTypes;
        }

        public FieldDataTypeMapping addField(String field, String type) {
            fieldTypes.put(field, type);
            return this;
        }

        @Override
        public String getFieldType(String fieldName) {
            return fieldTypes.get(fieldName);  // Returns null if not in map
        }

        @Override
        public List<String> getFieldsWithPrefix(String prefix) {
            List<String> matchingFields = new ArrayList<>();
            for (String fieldName : fieldTypes.keySet()) {
                if (fieldName.startsWith(prefix)) {
                    // Include all fields that start with the prefix, regardless of depth
                    // Only include fields that are keyword or text type
                    String fieldType = fieldTypes.get(fieldName);
                    if ("keyword".equals(fieldType) || "text".equals(fieldType)) {
                        matchingFields.add(fieldName);
                    }
                }
            }
            return matchingFields;
        }

        /**
         * Get all field types (for testing/debugging)
         * @return Map of all field types
         */
        public Map<String, String> getAllFieldTypes() {
            return new HashMap<>(fieldTypes);
        }
    }

    public static class CompositeDataTypeMapping implements FieldDataTypeProvider {
        private final List<FieldDataTypeProvider> providers;

        public CompositeDataTypeMapping(FieldDataTypeMapping... providers) {
            this.providers = new ArrayList<>(Arrays.asList(providers));
        }

        public CompositeDataTypeMapping(List<FieldDataTypeProvider> providers) {
            this.providers = new ArrayList<>(providers);
        }

        public void addProvider(FieldDataTypeProvider provider) {
            this.providers.add(provider);
        }

        @Override
        public String getFieldType(String fieldName) {
            // Check each provider in order, return first non-null result
            for (FieldDataTypeProvider provider : providers) {
                String type = provider.getFieldType(fieldName);
                if (type != null) {
                    return type;
                }
            }
            // Return null if no provider has this field (unmapped field)
            // This allows unmapped fields to default to term query behavior
            return null;
        }

        @Override
        public List<String> getFieldsWithPrefix(String prefix) {
            List<String> allMatchingFields = new ArrayList<>();
            for (FieldDataTypeProvider provider : providers) {
                List<String> fields = provider.getFieldsWithPrefix(prefix);
                // Add only unique fields
                for (String field : fields) {
                    if (!allMatchingFields.contains(field)) {
                        allMatchingFields.add(field);
                    }
                }
            }
            return allMatchingFields;
        }
    }

    /**
     * Main parsing method - converts query string to DSL
     * @param   queryString   OpenSearch query in the format of Query String Query
     * @return  OpenSearch DQL in the format of Java map
     *
     */
    public Map<String, Object> parse(String queryString) {
        if (queryString == null || queryString.trim().isEmpty()) {
            return createMatchAllQuery();
        }

        queryString = queryString.trim();
        return parseExpression(queryString);
    }

    private Map<String, Object> parseExpression(String query) {
        query = query.trim();

        // Check for top-level explicit operators FIRST (BEFORE prefix operators)
        // This ensures that explicit AND/OR/NOT have higher priority than +/- prefix operators
        // This handles cases like: (A AND B) OR (C AND D) or (+A AND B)
        if (containsTopLevelOperator(query, " OR ")) {
            return parseBooleanQuery(query, "OR");
        } else if (containsTopLevelOperator(query, " AND ")) {
            return parseBooleanQuery(query, "AND");
        } else if (query.startsWith("NOT ") || containsTopLevelOperator(query, " NOT ")) {
            return parseNotQuery(query);
        }

        // Handle +/- prefix operators (only if no explicit boolean operators found)
        if (hasPrefixOperators(query)) {
            return parsePrefixOperators(query);
        }

        // Strip outer parentheses and recursively parse
        // This handles cases like: (A AND B) where we need to parse A AND B
        if (query.startsWith("(") && query.endsWith(")") && hasMatchingParenthesis(query)) {
            String inner = query.substring(1, query.length() - 1).trim();
            return parseExpression(inner);
        }

        // Single query parsing
        return parseSingleQuery(query);
    }

    /**
     * Tokenizer for handling parentheses and operators
     */
    private static class Token {
        enum Type { LPAREN, RPAREN, AND, OR, NOT, TERM }

        Type type;
        String value;

        Token(Type type, String value) {
            this.type = type;
            this.value = value;
        }

        @Override
        public String toString() {
            return type + ":" + value;
        }
    }

    private List<Token> tokenize(String query) {
        List<Token> tokens = new ArrayList<>();
        int tokenCounter = 0;

        while (tokenCounter < query.length()) {
            char character = query.charAt(tokenCounter);

            // Skip whitespace
            if (Character.isWhitespace(character)) {
                tokenCounter++;
                continue;
            }

            // Parentheses
            if (character == '(') {
                tokens.add(new Token(Token.Type.LPAREN, "("));
                tokenCounter++;
                continue;
            }
            if (character == ')') {
                tokens.add(new Token(Token.Type.RPAREN, ")"));
                tokenCounter++;
                continue;
            }

            // Extract term (field:value, quoted string, or word)
            StringBuilder term = new StringBuilder();
            boolean inQuotes = false;

            while (tokenCounter < query.length()) {
                character = query.charAt(tokenCounter);

                if (character == '"') {
                    inQuotes = !inQuotes;
                    term.append(character);
                    tokenCounter++;
                } else if (!inQuotes && (character == '(' || character == ')')) {
                    break;
                } else if (!inQuotes && Character.isWhitespace(character)) {
                    // Check if next is an operator
                    String remaining = query.substring(tokenCounter).trim();
                    if (remaining.startsWith("AND ") || remaining.startsWith("OR ") || remaining.startsWith("NOT ")) {
                        break;
                    }
                    term.append(character);
                    tokenCounter++;
                } else {
                    term.append(character);
                    tokenCounter++;
                }
            }

            String termStr = term.toString().trim();
            if (!termStr.isEmpty()) {
                // Check if it's an operator
                if (termStr.equals("AND")) {
                    tokens.add(new Token(Token.Type.AND, "AND"));
                } else if (termStr.equals("OR")) {
                    tokens.add(new Token(Token.Type.OR, "OR"));
                } else if (termStr.equals("NOT")) {
                    tokens.add(new Token(Token.Type.NOT, "NOT"));
                } else {
                    tokens.add(new Token(Token.Type.TERM, termStr));
                }
            }
        }

        return tokens;
    }

    private Map<String, Object> parseTokens(List<Token> tokens) {
        return parseOr(tokens, new int[]{0});
    }

    private Map<String, Object> parseOr(List<Token> tokens, int[] pos) {
        Map<String, Object> left = parseAnd(tokens, pos);

        while (pos[0] < tokens.size() && tokens.get(pos[0]).type == Token.Type.OR) {
            pos[0]++; // consume OR
            Map<String, Object> right = parseAnd(tokens, pos);

            // Combine with OR
            Map<String, Object> bool = new HashMap<>();
            List<Map<String, Object>> should = new ArrayList<>();
            should.add(left);
            should.add(right);
            bool.put("should", should);
            bool.put("minimum_should_match", 1);

            Map<String, Object> boolQuery = new HashMap<>();
            boolQuery.put("bool", bool);
            left = boolQuery;
        }

        return left;
    }

    private Map<String, Object> parseAnd(List<Token> tokens, int[] pos) {
        Map<String, Object> left = parseNot(tokens, pos);

        while (pos[0] < tokens.size() && tokens.get(pos[0]).type == Token.Type.AND) {
            pos[0]++; // consume AND
            Map<String, Object> right = parseNot(tokens, pos);

            // Combine with AND
            Map<String, Object> bool = new HashMap<>();
            List<Map<String, Object>> must = new ArrayList<>();
            must.add(left);
            must.add(right);
            bool.put("must", must);

            Map<String, Object> boolQuery = new HashMap<>();
            boolQuery.put("bool", bool);
            left = boolQuery;
        }

        return left;
    }

    private Map<String, Object> parseNot(List<Token> tokens, int[] pos) {
        if (pos[0] < tokens.size() && tokens.get(pos[0]).type == Token.Type.NOT) {
            pos[0]++; // consume NOT
            Map<String, Object> operand = parsePrimary(tokens, pos);

            Map<String, Object> boolQuery = new HashMap<>();
            Map<String, Object> bool = new HashMap<>();
            bool.put("must_not", Collections.singletonList(operand));
            boolQuery.put("bool", bool);
            return boolQuery;
        }

        return parsePrimary(tokens, pos);
    }

    private Map<String, Object> parsePrimary(List<Token> tokens, int[] pos) {
        if (pos[0] >= tokens.size()) {
            return createMatchAllQuery();
        }

        Token token = tokens.get(pos[0]);

        if (token.type == Token.Type.LPAREN) {
            pos[0]++; // consume (
            Map<String, Object> result = parseOr(tokens, pos);
            if (pos[0] < tokens.size() && tokens.get(pos[0]).type == Token.Type.RPAREN) {
                pos[0]++; // consume )
            }
            return result;
        } else if (token.type == Token.Type.TERM) {
            pos[0]++; // consume term
            return parseSingleQuery(token.value);
        }

        return createMatchAllQuery();
    }

    private boolean hasMatchingParenthesis(String query) {
        int count = 0;
        boolean inQuotes = false;

        for (char character : query.toCharArray()) {
            if (character == '"') {
                inQuotes = !inQuotes;
            } else if (!inQuotes) {
                if (character == '(') {
                    count++;
                } else if (character == ')') {
                    count--;
                }
            }
        }

        return count == 0;
    }

    private boolean containsTopLevelOperator(String query, String operator) {
        int parenDepth = 0;
        boolean inQuotes = false;

        for (int i = 0; i < query.length(); i++) {
            char character = query.charAt(i);

            if (character == '"') {
                inQuotes = !inQuotes;
            } else if (!inQuotes) {
                if (character == '(') {
                    parenDepth++;
                } else if (character == ')') {
                    parenDepth--;
                } else if (parenDepth == 0 && query.substring(i).startsWith(operator)) {
                    return true;
                }
            }
        }

        return false;
    }

    private boolean hasPrefixOperators(String query) {
        // Check if query contains + or - prefix operators (not in quotes or as part of ranges)
        String[] terms = query.split("\\s+");
        for (String term : terms) {
            if ((term.startsWith("+") || term.startsWith("-"))
                    && !term.matches(".*TO.*")
                    // Not part of a range
                    && term.length() > 1) {
                return true;
            }
        }
        return false;
    }

    private Map<String, Object> parsePrefixOperators(String query) {
        List<String> mustTerms = new ArrayList<>();
        List<String> mustNotTerms = new ArrayList<>();
        List<String> shouldTerms = new ArrayList<>();

        StringBuilder currentTerm = new StringBuilder();
        boolean inQuotes = false;
        boolean inParens = false;
        int parenDepth = 0;

        for (int i = 0; i < query.length(); i++) {
            char character = query.charAt(i);

            if (character == '"') {
                inQuotes = !inQuotes;
                currentTerm.append(character);
            } else if (character == '(') {
                parenDepth++;
                inParens = true;
                currentTerm.append(character);
            } else if (character == ')') {
                parenDepth--;
                if (parenDepth == 0) {
                    inParens = false;
                }
                currentTerm.append(character);
            } else if (Character.isWhitespace(character) && !inQuotes && parenDepth == 0) {
                String term = currentTerm.toString().trim();
                if (!term.isEmpty()) {
                    classifyTerm(term, mustTerms, mustNotTerms, shouldTerms);
                }
                currentTerm = new StringBuilder();
            } else {
                currentTerm.append(character);
            }
        }

        // Handle last term
        String term = currentTerm.toString().trim();
        if (!term.isEmpty()) {
            classifyTerm(term, mustTerms, mustNotTerms, shouldTerms);
        }

        // Build bool query
        Map<String, Object> bool = new HashMap<>();

        if (!mustTerms.isEmpty()) {
            List<Map<String, Object>> mustClauses = new ArrayList<>();
            for (String t : mustTerms) {
                mustClauses.add(parseSingleQuery(t));
            }
            bool.put("must", mustClauses);
        }

        if (!mustNotTerms.isEmpty()) {
            List<Map<String, Object>> mustNotClauses = new ArrayList<>();
            for (String t : mustNotTerms) {
                mustNotClauses.add(parseSingleQuery(t));
            }
            bool.put("must_not", mustNotClauses);
        }

        if (!shouldTerms.isEmpty()) {
            List<Map<String, Object>> shouldClauses = new ArrayList<>();
            for (String t : shouldTerms) {
                shouldClauses.add(parseSingleQuery(t));
            }
            bool.put("should", shouldClauses);
        }

        Map<String, Object> boolQuery = new HashMap<>();
        boolQuery.put("bool", bool);
        return boolQuery;
    }

    private void classifyTerm(String term, List<String> mustTerms,
                              List<String> mustNotTerms, List<String> shouldTerms) {
        if (term.startsWith("+")) {
            mustTerms.add(term.substring(1));
        } else if (term.startsWith("-")) {
            mustNotTerms.add(term.substring(1));
        } else {
            shouldTerms.add(term);
        }
    }

    private Map<String, Object> parseSingleQuery(String query) {
        query = query.trim();

        // _exists_ query: _exists_:field
        Matcher existsMatcher = EXISTS_QUERY.matcher(query);
        if (existsMatcher.matches()) {
            String field = unescapeFieldName(existsMatcher.group(1));
            return createExistsQuery(field);
        }

        // NOT _exists_ query: !_exists_:field
        Matcher notExistsMatcher = NOT_EXISTS_QUERY.matcher(query);
        if (notExistsMatcher.matches()) {
            String field = unescapeFieldName(notExistsMatcher.group(1));
            return createNotExistsQuery(field);
        }

        // IN query: field IN (value1, value2, value3)
        Matcher inMatcher = IN_QUERY.matcher(query);
        if (inMatcher.matches()) {
            String field = unescapeFieldName(inMatcher.group(1));
            String values = inMatcher.group(2);
            return createInQuery(field, values);
        }

        // Range query: field:[start TO end] or field:{start TO end}
        Matcher rangeMatcher = RANGE_QUERY.matcher(query);
        if (rangeMatcher.matches()) {
            String field = unescapeFieldName(rangeMatcher.group(1));
            String openBracket = rangeMatcher.group(2);
            String from = rangeMatcher.group(3);
            String to = rangeMatcher.group(4);
            String closeBracket = rangeMatcher.group(5);
            return createRangeQuery(field, from, to, openBracket.equals("["), closeBracket.equals("]"));
        }

        // Comparison operators: field:>value, field:>=value, field:<value, field:<=value
        Matcher comparisonMatcher = COMPARISON_QUERY.matcher(query);
        if (comparisonMatcher.matches()) {
            String field = unescapeFieldName(comparisonMatcher.group(1));
            String operator = comparisonMatcher.group(2);
            String value = comparisonMatcher.group(3).trim();
            return createComparisonQuery(field, operator, value);
        }

        // Field-specific query: field:value or field:"phrase" or field:("phrase")
        // Use findFirstUnescapedColon to properly handle escaped colons
        int colonPos = findFirstUnescapedColon(query);
        if (colonPos > 0) {
            String field = query.substring(0, colonPos);
            String rawValue = query.substring(colonPos + 1).trim();

            // Check for wildcard field name pattern BEFORE unescaping
            // This allows us to distinguish between escaped wildcards (\*) and unescaped (*)
            final boolean hasWildcards = hasUnescapedWildcards(field);

            // Check for dynamic field pattern _\*_ which should use query_string
            // Example: field.e45b8bd8-1b95-4b4e-9f7e-da1071ac3b0a_\*_ext_CustAttrKeyword
            // The _\*_ pattern (underscore-backslash-asterisk-underscore) indicates a
            // dynamic/placeholder segment that should be passed directly to OpenSearch
            boolean hasDynamicPattern = field.contains("_\\*_");

            // Unescape the field name (convert \: to :, \* to *, \? to ?)
            field = unescapeFieldName(field);

            // If field has dynamic pattern _\*_, use query_string directly
            // This pattern typically represents dynamic fields that won't match the mapping
            if (hasDynamicPattern) {
                // Re-escape the field name to preserve escaped colons
                return createQueryStringQuery(escapeFieldName(field) + ":" + rawValue);
            }

            // Handle empty value after colon
            if (rawValue.isEmpty()) {
                return createMultiMatchQuery(field + ":");
            }

            // Check for wildcard object field pattern (e.g., "object.*:value")
            // This expands to a bool query with should clauses for each field under the object
            if (field.endsWith(".*") || field.endsWith(".\\*")) {
                // Remove the .* or .\* suffix
                String objectPrefix = field.endsWith(".*")
                        ? field.substring(0, field.length() - 2)
                        : field.substring(0, field.length() - 3);

                // Get all fields that start with this prefix
                List<String> matchingFields = mappingProvider.getFieldsWithPrefix(objectPrefix + ".");

                if (!matchingFields.isEmpty()) {
                    // Create a bool query with should clauses for each field
                    return createWildcardObjectQuery(matchingFields, rawValue);
                } else {
                    // No matching fields found, use query_string with the original pattern
                    // This allows the query to be passed as-is to OpenSearch
                    // Re-escape the field name to preserve escaped colons
                    return createQueryStringQuery(escapeFieldName(field) + ":" + rawValue);
                }
            }

            // Check for wildcard field name pattern (e.g., "name*:value", "*name:value", "*name*:value")
            // This should have lower precedence than object.* expansion
            // Use the pre-computed hasWildcards flag (checked before unescaping)
            if (hasWildcards) {
                List<String> matchingFields = findMatchingFieldsByWildcard(field);

                if (!matchingFields.isEmpty()) {
                    // Create multi_match or match query for matching fields
                    return createWildcardFieldNameQuery(matchingFields, rawValue);
                } else {
                    // No matching fields found, use query_string with the original pattern
                    // Re-escape the field name to preserve escaped colons
                    return createQueryStringQuery(escapeFieldName(field) + ":" + rawValue);
                }
            }

            // Check for terms query pattern: field:("value1" OR "value2" OR "value3")
            // This is optimized for non-text fields with multiple values using OR
            if (rawValue.startsWith("(") && rawValue.endsWith(")") && rawValue.contains(" OR ")) {
                String innerValue = rawValue.substring(1, rawValue.length() - 1).trim();

                // Check if this is a simple OR pattern (no AND, NOT, or nested parentheses)
                if (!innerValue.contains(" AND ") && !innerValue.contains(" NOT ")
                        && !innerValue.contains("(") && !innerValue.contains(")")) {

                    // Get field type to determine if we should use terms query
                    String fieldType = mappingProvider.getFieldType(field);

                    // Split by OR and extract values
                    String[] values = innerValue.split("\\s+OR\\s+");

                    if (!isTextField(fieldType) && !isSearchAsYouTypeField(fieldType)) {
                        // For non-text fields: use terms query (optimized)
                        List<Object> termValues = new ArrayList<>();

                        for (String val : values) {
                            // Remove quotes from each value
                            String cleanValue = val.trim().replaceAll("^[\"']|[\"']$", "");
                            // Unescape colons
                            cleanValue = unescapeFieldName(cleanValue);
                            // Convert to appropriate type
                            termValues.add(convertValue(cleanValue, fieldType));
                        }

                        // Create terms query with all values
                        return createTermsQuery(field, termValues);
                    } else {
                        // For text fields: use bool query with should clauses containing match queries
                        List<Map<String, Object>> shouldClauses = new ArrayList<>();

                        for (String val : values) {
                            // Remove quotes from each value
                            String cleanValue = val.trim().replaceAll("^[\"']|[\"']$", "");
                            // Unescape colons
                            cleanValue = unescapeFieldName(cleanValue);

                            // Check if value is quoted in original (for phrase vs term matching)
                            boolean wasQuoted = val.trim().startsWith("\"") || val.trim().startsWith("'");

                            if (wasQuoted) {
                                // Quoted text → match_phrase
                                shouldClauses.add(createMatchPhraseQuery(field, cleanValue));
                            } else {
                                // Unquoted text → match
                                shouldClauses.add(createMatchQuery(field, cleanValue));
                            }
                        }

                        // Create bool query with should clauses
                        Map<String, Object> bool = new HashMap<>();
                        bool.put("should", shouldClauses);
                        bool.put("minimum_should_match", 1);
                        return Collections.singletonMap("bool", bool);
                    }
                }
            }

            // Check for implicit OR pattern: field:("value1" "value2" "value3")
            // Multiple quoted values without explicit OR keyword should be treated as OR
            if (rawValue.startsWith("(") && rawValue.endsWith(")")) {
                String innerValue = rawValue.substring(1, rawValue.length() - 1).trim();

                // Check if this contains multiple values (no explicit OR/AND/NOT)
                if (!innerValue.contains(" OR ") && !innerValue.contains(" AND ")
                        && !innerValue.contains(" NOT ") && !innerValue.contains("(")
                        && !innerValue.contains(")")) {

                    // Count quotes to detect quoted values
                    int quoteCount = 0;
                    for (char c : innerValue.toCharArray()) {
                        if (c == '"') {
                            quoteCount++;
                        }
                    }

                    // Check for multiple quoted values (at least 4 quotes for 2 values)
                    if (quoteCount >= 4 && quoteCount % 2 == 0) {
                        // Extract quoted values
                        List<String> quotedValues = new ArrayList<>();
                        java.util.regex.Pattern quotedPattern =
                                java.util.regex.Pattern.compile("\"([^\"]*)\"");
                        java.util.regex.Matcher quotedMatcher = quotedPattern.matcher(innerValue);

                        while (quotedMatcher.find()) {
                            quotedValues.add(quotedMatcher.group(1));
                        }

                        // If we found multiple quoted values, treat as implicit OR
                        if (quotedValues.size() >= 2) {
                            String fieldType = mappingProvider.getFieldType(field);

                            if (!isTextField(fieldType) && !isSearchAsYouTypeField(fieldType)) {
                                // For non-text fields: use terms query (optimized)
                                List<Object> termValues = new ArrayList<>();
                                for (String val : quotedValues) {
                                    termValues.add(convertValue(val, fieldType));
                                }
                                return createTermsQuery(field, termValues);
                            } else {
                                // For text fields: create bool query with should clauses
                                List<Map<String, Object>> shouldClauses = new ArrayList<>();
                                for (String val : quotedValues) {
                                    if (isSearchAsYouTypeField(fieldType)) {
                                        shouldClauses.add(createSearchAsYouTypePhraseQuery(field, val));
                                    } else {
                                        shouldClauses.add(createMatchPhraseQuery(field, val));
                                    }
                                }

                                Map<String, Object> bool = new HashMap<>();
                                bool.put("should", shouldClauses);
                                bool.put("minimum_should_match", 1);
                                return Collections.singletonMap("bool", bool);
                            }
                        }
                    }
                    // Check for multiple unquoted values (implicit OR without quotes)
                    // Example: status:(active pending) or status:(active pending completed)
                    else if (quoteCount == 0 && innerValue.contains(" ")) {
                        // Split by whitespace to get individual values
                        String[] values = innerValue.trim().split("\\s+");

                        // If we have at least 2 values, treat as implicit OR
                        if (values.length >= 2) {
                            String fieldType = mappingProvider.getFieldType(field);

                            if (!isTextField(fieldType) && !isSearchAsYouTypeField(fieldType)) {
                                // For non-text fields: use terms query (optimized)
                                List<Object> termValues = new ArrayList<>();
                                for (String val : values) {
                                    String cleanValue = val.trim();
                                    if (!cleanValue.isEmpty()) {
                                        termValues.add(convertValue(cleanValue, fieldType));
                                    }
                                }
                                if (!termValues.isEmpty()) {
                                    return createTermsQuery(field, termValues);
                                }
                            } else {
                                // For text fields: create bool query with should clauses
                                List<Map<String, Object>> shouldClauses = new ArrayList<>();
                                for (String val : values) {
                                    String cleanValue = val.trim();
                                    if (!cleanValue.isEmpty()) {
                                        if (isSearchAsYouTypeField(fieldType)) {
                                            shouldClauses.add(createSearchAsYouTypeQuery(field, cleanValue));
                                        } else {
                                            shouldClauses.add(createMatchQuery(field, cleanValue));
                                        }
                                    }
                                }

                                if (!shouldClauses.isEmpty()) {
                                    Map<String, Object> bool = new HashMap<>();
                                    bool.put("should", shouldClauses);
                                    bool.put("minimum_should_match", 1);
                                    return Collections.singletonMap("bool", bool);
                                }
                            }
                        }
                    }
                }
            }

            // Remove outer parentheses: ("value") -> "value" or ('value') -> 'value'
            while (rawValue.startsWith("(") && rawValue.endsWith(")")) {
                String inner = rawValue.substring(1, rawValue.length() - 1).trim();
                if (!inner.isEmpty()) {
                    rawValue = inner;
                } else {
                    break;
                }
            }

            // Extract the actual value by removing quotes
            String value = rawValue.replaceAll("^[\"']|[\"']$", "");

            // Unescape the field value (convert \: to :)
            value = unescapeFieldName(value);

            // Handle null value - create must_not exists query (only for subType field)
            if ("subType".equals(field) && "null".equalsIgnoreCase(value)) {
                return createNotExistsQuery(field);
            }

            // Check for regexp queries FIRST (value wrapped in forward slashes: /pattern/)
            // Must check before wildcards since regexp patterns may contain * or ?
            Matcher regexpMatcher = REGEXP_QUERY.matcher(value);
            if (regexpMatcher.matches()) {
                String pattern = regexpMatcher.group(1);
                return createRegexpQuery(field, pattern);
            }

            // Check for wildcards - but only use wildcard query for keyword/text fields
            // For other field types, fall back to query_string
            if (WILDCARD_QUERY.matcher(value).matches()) {
                String fieldType = mappingProvider.getFieldType(field);

                // TODO: Uncomment the logic of WildcardQuery once we figure out why this is not working on
                //  OS but works on ES
//                if (isTextField(fieldType) || "keyword".equals(fieldType)) {
//                    return createWildcardQuery(field, value);
//                } else {
                    // For non-keyword/non-text fields (integer, date, boolean, etc.),
                    // fall back to query_string to let OpenSearch handle it
                    // Re-escape the field name to preserve colons in query_string
                return createQueryStringQuery(escapeFieldName(field) + ":" + rawValue);
//                }
            }

            // Check for fuzzy queries
            Matcher fuzzyMatcher = FUZZY_QUERY.matcher(value);
            if (fuzzyMatcher.matches()) {
                String fuzzyValue = fuzzyMatcher.group(1);
                String fuzziness = fuzzyMatcher.group(2);

                // Check if field is search_as_you_type
                String fieldType = mappingProvider.getFieldType(field);
                if (isSearchAsYouTypeField(fieldType)) {
                    // Use multi_match with fuzziness for search_as_you_type fields
                    return createSearchAsYouTypeFuzzyQuery(field, fuzzyValue, fuzziness);
                }

                // Regular fuzzy query for other field types
                return createFuzzyQuery(field, fuzzyValue, fuzziness);
            }

            // Check if field is a keyword subfield (.keyword or .normalized)
            // These should always use term query regardless of mapping
            if (isKeywordSubfield(field)) {
                return createTermQuery(field, value);
            }

            String fieldType = mappingProvider.getFieldType(field);

            // Handle search_as_you_type fields with specialized queries
            if (isSearchAsYouTypeField(fieldType)) {
                // Use phrase_prefix for quoted values, bool_prefix for unquoted
                if (rawValue.startsWith("\"") && rawValue.endsWith("\"")) {
                    return createSearchAsYouTypePhraseQuery(field, value);
                } else {
                    return createSearchAsYouTypeQuery(field, value);
                }
            }

            // Use term query for non-text fields (keyword, integer, long, date, boolean, etc.)
            // This includes quoted values for keyword fields
            if (!isTextField(fieldType)) {
                return createTermQuery(field, convertValue(value, fieldType));
            }

            // Text fields: use match or match_phrase based on quotes
            // Only text fields should use match_phrase for quoted values
            if (rawValue.startsWith("\"") && rawValue.endsWith("\"")) {
                return createMatchPhraseQuery(field, value);
            } else {
                return createMatchQuery(field, value);
            }
        }

        // Quoted phrase (searches all fields)
        Matcher phraseMatcher = QUOTED_PHRASE.matcher(query);
        if (phraseMatcher.matches()) {
            return createMultiMatchPhraseQuery(phraseMatcher.group(1));
        }

        // Wildcard query (no field specified)
        if (WILDCARD_QUERY.matcher(query).matches()) {
            return createQueryStringQuery(query);
        }

        // Simple term(s) - search all fields
        return createMultiMatchQuery(query);
    }

    /**
     * Unescape field names and values - converts \: back to :
     */
    private String unescapeFieldName(String fieldName) {
        if (fieldName == null) {
            return null;
        }
        return fieldName.replace("\\:", ":").replace("\\?", "?").replace("\\*", "*");
    }

    /**
     * Escape field names for use in query_string - converts : to \:, * to \*, ? to \?
     * This is needed when passing field names to query_string to preserve literal characters
     */
    private String escapeFieldName(String fieldName) {
        if (fieldName == null) {
            return null;
        }
        return fieldName.replace(":", "\\:")
                .replace("*", "\\*")
                .replace("?", "\\?");
    }

    /**
     * Checks if a field name contains unescaped wildcard characters (* or ?)
     * Escaped wildcards (\* or \?) are not considered wildcards.
     *
     * @param fieldName The field name to check
     * @return true if field contains unescaped * or ?, false otherwise
     */
    private boolean hasUnescapedWildcards(String fieldName) {
        if (fieldName == null) {
            return false;
        }

        // Check for unescaped * or ?
        // An unescaped wildcard is one that is not preceded by a backslash
        for (int i = 0; i < fieldName.length(); i++) {
            char character = fieldName.charAt(i);
            if (character == '*' || character == '?') {
                // Check if it's escaped (preceded by \)
                if (i == 0 || fieldName.charAt(i - 1) != '\\') {
                    return true;  // Found unescaped wildcard
                }
            }
        }

        return false;
    }

    /**
     * Find the position of the first unescaped colon in the query string.
     * Returns -1 if no unescaped colon is found.
     * An escaped colon is preceded by a backslash (\:)
     */
    private int findFirstUnescapedColon(String query) {
        if (query == null || query.isEmpty()) {
            return -1;
        }

        boolean inQuotes = false;
        for (int i = 0; i < query.length(); i++) {
            char character = query.charAt(i);

            // Track quote state
            if (character == '"') {
                inQuotes = !inQuotes;
                continue;
            }

            // Skip if we're inside quotes
            if (inQuotes) {
                continue;
            }

            // Check for colon
            if (character == ':') {
                // Check if it's escaped (preceded by backslash)
                if (i > 0 && query.charAt(i - 1) == '\\') {
                    // This is an escaped colon, skip it
                    continue;
                }
                // Found an unescaped colon
                return i;
            }
        }

        return -1;
    }

    private Map<String, Object> parseBooleanQuery(String query, String operator) {
        String[] parts = splitByTopLevelOperator(query, " " + operator + " ");
        List<Map<String, Object>> clauses = new ArrayList<>();

        for (String part : parts) {
            clauses.add(parseExpression(part.trim()));
        }

        Map<String, Object> boolQuery = new HashMap<>();
        Map<String, Object> bool = new HashMap<>();

        if (operator.equals("OR")) {
            bool.put("should", clauses);
            bool.put("minimum_should_match", 1);
        } else {
            bool.put("must", clauses);
        }

        boolQuery.put("bool", bool);
        return boolQuery;
    }

    private Map<String, Object> parseNotQuery(String query) {
        Map<String, Object> boolQuery = new HashMap<>();
        Map<String, Object> bool = new HashMap<>();

        if (query.startsWith("NOT ")) {
            String notPart = query.substring(4).trim();
            bool.put("must_not", Collections.singletonList(parseExpression(notPart)));
        } else {
            String[] parts = splitByTopLevelOperator(query, " NOT ");
            List<Map<String, Object>> mustClauses = new ArrayList<>();
            List<Map<String, Object>> mustNotClauses = new ArrayList<>();

            mustClauses.add(parseExpression(parts[0].trim()));
            for (int i = 1; i < parts.length; i++) {
                mustNotClauses.add(parseExpression(parts[i].trim()));
            }

            bool.put("must", mustClauses);
            bool.put("must_not", mustNotClauses);
        }

        boolQuery.put("bool", bool);
        return boolQuery;
    }

    private String[] splitByTopLevelOperator(String query, String operator) {
        List<String> parts = new ArrayList<>();
        int parenDepth = 0;
        boolean inQuotes = false;
        int lastSplit = 0;

        for (int i = 0; i < query.length(); i++) {
            char character = query.charAt(i);

            if (character == '"') {
                inQuotes = !inQuotes;
            } else if (!inQuotes) {
                if (character == '(') {
                    parenDepth++;
                } else if (character == ')') {
                    parenDepth--;
                } else if (parenDepth == 0 && query.substring(i).startsWith(operator)) {
                    parts.add(query.substring(lastSplit, i));
                    lastSplit = i + operator.length();
                    i += operator.length() - 1;
                }
            }
        }

        parts.add(query.substring(lastSplit));
        return parts.toArray(new String[0]);
    }

    // Field Type Helpers

    /**
     * Checks if a field is a text field.
     * Returns false for unmapped fields (null) - they will use term query by default.
     *
     * @param fieldType The field type from mapping
     * @return true if the field is a text field, false otherwise
     */
    private boolean isTextField(String fieldType) {
        return "text".equals(fieldType);
    }

    private boolean isSearchAsYouTypeField(String fieldType) {
        return "search_as_you_type".equals(fieldType);
    }

    private boolean isKeywordSubfield(String fieldName) {
        // Check if field name ends with .keyword or .normalized
        if (fieldName != null && (fieldName.endsWith(".keyword") || fieldName.endsWith(".normalized"))) {
            return true;
        }
        return false;
    }

    private Object convertValue(String value, String fieldType) {
        if (fieldType == null) {
            return value;
        }

        switch (fieldType.toLowerCase()) {
            case "integer":
            case "long":
            case "short":
            case "byte":
                try {
                    return Long.parseLong(value);
                } catch (NumberFormatException e) {
                    return value;
                }
            case "float":
            case "double":
            case "half_float":
            case "scaled_float":
                try {
                    return Double.parseDouble(value);
                } catch (NumberFormatException e) {
                    return value;
                }
            case "boolean":
                return Boolean.parseBoolean(value);
            default:
                return value;
        }
    }

    // DSL Query Builders

    private static Map<String, Object> createMatchAllQuery() {
        return Collections.singletonMap("match_all", Collections.emptyMap());
    }

    private static Map<String, Object> createTermQuery(String field, Object value) {
        Map<String, Object> term = new HashMap<>();
        term.put(field, value);
        return Collections.singletonMap("term", term);
    }

    /**
     * Creates a terms query for matching multiple values in a single field.
     * This is more efficient than multiple term queries combined with OR.
     *
     * Example: field:("A" OR "B" OR "C") → {"terms": {"field": ["A", "B", "C"]}}
     *
     * @param field The field name
     * @param values List of values to match
     * @return A map representing the terms query
     */
    private static Map<String, Object> createTermsQuery(String field, List<Object> values) {
        Map<String, Object> terms = new HashMap<>();
        terms.put(field, values);
        return Collections.singletonMap("terms", terms);
    }

    private Map<String, Object> createInQuery(String field, String valuesStr) {
        // Parse comma-separated values
        String[] valueArray = valuesStr.split(",");
        List<Object> values = new ArrayList<>();
        String fieldType = mappingProvider.getFieldType(field);

        for (String val : valueArray) {
            val = val.trim().replaceAll("^[\"']|[\"']$", "");
            if (!val.isEmpty()) {
                values.add(convertValue(val, fieldType));
            }
        }

        // Use terms query for IN clause
        Map<String, Object> terms = new HashMap<>();
        terms.put(field, values);
        return Collections.singletonMap("terms", terms);
    }

    private static Map<String, Object> createMatchQuery(String field, String value) {
        Map<String, Object> match = new HashMap<>();
        match.put(field, value);
        return Collections.singletonMap("match", match);
    }

    private static Map<String, Object> createMatchPhraseQuery(String field, String phrase) {
        Map<String, Object> matchPhrase = new HashMap<>();
        matchPhrase.put(field, phrase);
        return Collections.singletonMap("match_phrase", matchPhrase);
    }

    private static Map<String, Object> createMultiMatchQuery(String query) {
        Map<String, Object> multiMatch = new HashMap<>();
        multiMatch.put("query", query);
        multiMatch.put("type", "best_fields");
        return Collections.singletonMap("multi_match", multiMatch);
    }

    private static Map<String, Object> createMultiMatchPhraseQuery(String phrase) {
        Map<String, Object> multiMatch = new HashMap<>();
        multiMatch.put("query", phrase);
        multiMatch.put("type", "phrase");
        return Collections.singletonMap("multi_match", multiMatch);
    }

    /**
     * Creates a multi_match query optimized for search_as_you_type fields.
     * Uses bool_prefix type which matches terms in any order and supports prefix matching on the last term.
     * This is ideal for autocomplete and search-as-you-type functionality.
     *
     * search_as_you_type fields automatically create subfields for different ngram sizes:
     * - field (root field)
     * - field._2gram (bigrams)
     * - field._3gram (trigrams)
     *
     * By querying all these subfields, we get optimal prefix matching behavior.
     *
     * @param field The search_as_you_type field name
     * @param value The search value
     * @return A map representing the multi_match query
     */
    private static Map<String, Object> createSearchAsYouTypeQuery(String field, String value) {
        Map<String, Object> multiMatch = new HashMap<>();
        multiMatch.put("query", value);
        multiMatch.put("type", "bool_prefix");

        // Include the base field and its ngram subfields
        List<String> fields = new ArrayList<>();
        fields.add(field);
        fields.add(field + "._2gram");
        fields.add(field + "._3gram");

        multiMatch.put("fields", fields);
        return Collections.singletonMap("multi_match", multiMatch);
    }

    /**
     * Creates a multi_match phrase query for search_as_you_type fields.
     * Uses phrase_prefix type for phrase matching with prefix on the last term.
     *
     * search_as_you_type fields automatically create subfields for different ngram sizes:
     * - field (root field)
     * - field._2gram (bigrams)
     * - field._3gram (trigrams)
     *
     * @param field The search_as_you_type field name
     * @param phrase The search phrase
     * @return A map representing the multi_match query
     */
    private static Map<String, Object> createSearchAsYouTypePhraseQuery(String field, String phrase) {
        Map<String, Object> multiMatch = new HashMap<>();
        multiMatch.put("query", phrase);
        multiMatch.put("type", "phrase_prefix");

        // Include the base field and its ngram subfields
        List<String> fields = new ArrayList<>();
        fields.add(field);
        fields.add(field + "._2gram");
        fields.add(field + "._3gram");

        multiMatch.put("fields", fields);
        return Collections.singletonMap("multi_match", multiMatch);
    }

    /**
     * Creates a bool query for fuzzy search on search_as_you_type fields.
     * Combines:
     * 1. Match query with fuzziness on the base field
     * 2. Multi_match query on ngram subfields (no fuzziness)
     *
     * This structure provides better results than applying fuzziness to all fields,
     * as the ngram fields handle partial matching while the base field handles typos.
     *
     * search_as_you_type fields automatically create subfields for different ngram sizes:
     * - field (root field) - used with fuzziness
     * - field._2gram (bigrams) - used without fuzziness
     * - field._3gram (trigrams) - used without fuzziness
     *
     * @param field The search_as_you_type field name
     * @param value The search value
     * @param fuzziness The fuzziness parameter (e.g., "1", "2", or empty for AUTO)
     * @return A map representing the bool query with should clauses
     */
    private static Map<String, Object> createSearchAsYouTypeFuzzyQuery(String field, String value, String fuzziness) {
        // Create match query with fuzziness on base field
        Map<String, Object> matchParams = new HashMap<>();
        matchParams.put("query", value);

        // Set fuzziness
        if (fuzziness != null && !fuzziness.isEmpty()) {
            matchParams.put("fuzziness", fuzziness);
        } else {
            matchParams.put("fuzziness", "AUTO");
        }

        // Create bool query with should clauses
        List<Map<String, Object>> shouldClauses = new ArrayList<>();

        Map<String, Object> matchQuery = new HashMap<>();
        matchQuery.put(field, matchParams);
        Map<String, Object> match = Collections.singletonMap("match", matchQuery);

        shouldClauses.add(match);

        // Create multi_match query on ngram subfields (no fuzziness)
        Map<String, Object> multiMatch = new HashMap<>();
        multiMatch.put("query", value);
        multiMatch.put("type", "best_fields");

        // Only include ngram subfields (not the base field)
        List<String> fields = new ArrayList<>();
        fields.add(field + "._2gram");
        fields.add(field + "._3gram");

        multiMatch.put("fields", fields);
        Map<String, Object> multiMatchQuery = Collections.singletonMap("multi_match", multiMatch);

        shouldClauses.add(multiMatchQuery);

        Map<String, Object> bool = new HashMap<>();
        bool.put("should", shouldClauses);
        bool.put("minimum_should_match", 1);

        return Collections.singletonMap("bool", bool);
    }

    private static Map<String, Object> createQueryStringQuery(String query) {
        Map<String, Object> queryString = new HashMap<>();
        queryString.put("query", query);
        return Collections.singletonMap("query_string", queryString);
    }

    private static Map<String, Object> createWildcardQuery(String field, String value) {
        Map<String, Object> wildcard = new HashMap<>();
        Map<String, Object> fieldValue = new HashMap<>();
        fieldValue.put("value", value);
        wildcard.put(field, fieldValue);
        return Collections.singletonMap("wildcard", wildcard);
    }

    private static Map<String, Object> createFuzzyQuery(String field, String value, String fuzziness) {
        Map<String, Object> fuzzy = new HashMap<>();
        Map<String, Object> fieldParams = new HashMap<>();
        fieldParams.put("value", value);
        if (!fuzziness.isEmpty()) {
            fieldParams.put("fuzziness", fuzziness);
        } else {
            fieldParams.put("fuzziness", "AUTO");
        }
        fuzzy.put(field, fieldParams);
        return Collections.singletonMap("fuzzy", fuzzy);
    }

    private static Map<String, Object> createRegexpQuery(String field, String pattern) {
        Map<String, Object> regexp = new HashMap<>();
        Map<String, Object> fieldValue = new HashMap<>();
        fieldValue.put("value", pattern);
        regexp.put(field, fieldValue);
        return Collections.singletonMap("regexp", regexp);
    }

    private static Map<String, Object> createRangeQuery(String field, String from, String to,
                                                        boolean fromInclusive, boolean toInclusive) {
        Map<String, Object> range = new HashMap<>();
        Map<String, Object> fieldRange = new HashMap<>();

        if (!from.equals("*")) {
            fieldRange.put(fromInclusive ? "gte" : "gt", from);
        }
        if (!to.equals("*")) {
            fieldRange.put(toInclusive ? "lte" : "lt", to);
        }

        range.put(field, fieldRange);
        return Collections.singletonMap("range", range);
    }

    /**
     * Creates a range query for comparison operators (>, >=, <, <=)
     *
     * @param field     Field name
     * @param operator  Comparison operator (>, >=, <, <=)
     * @param value     Value to compare against
     * @return Range query map
     */
    private static Map<String, Object> createComparisonQuery(String field, String operator, String value) {
        Map<String, Object> range = new HashMap<>();
        Map<String, Object> fieldRange = new HashMap<>();

        // Convert value to appropriate type (try numeric first, fall back to string)
        Object typedValue;
        try {
            // Try integer first
            typedValue = Integer.parseInt(value);
        } catch (NumberFormatException e1) {
            try {
                // Try double
                typedValue = Double.parseDouble(value);
            } catch (NumberFormatException e2) {
                // Keep as string
                typedValue = value;
            }
        }

        // Map operator to OpenSearch range parameter
        switch (operator) {
            case ">":
                fieldRange.put("gt", typedValue);
                break;
            case ">=":
                fieldRange.put("gte", typedValue);
                break;
            case "<":
                fieldRange.put("lt", typedValue);
                break;
            case "<=":
                fieldRange.put("lte", typedValue);
                break;
            default:
                throw new IllegalArgumentException("Unknown comparison operator: " + operator);
        }

        range.put(field, fieldRange);
        return Collections.singletonMap("range", range);
    }

    private static Map<String, Object> createExistsQuery(String field) {
        Map<String, Object> existsField = new HashMap<>();
        existsField.put("field", field);
        return Collections.singletonMap("exists", existsField);
    }

    private static Map<String, Object> createNotExistsQuery(String field) {
        Map<String, Object> boolQuery = new HashMap<>();
        Map<String, Object> bool = new HashMap<>();
        Map<String, Object> existsField = new HashMap<>();
        existsField.put("field", field);

        Map<String, Object> exists = Collections.singletonMap("exists", existsField);

        // must_not as an object (not array)
        bool.put("must_not", exists);

        boolQuery.put("bool", bool);
        return boolQuery;
    }

    /**
     * Creates a bool query with should clauses for wildcard object field patterns.
     * For example: "object.*:value" expands to a bool query searching all fields under "object"
     *
     * @param matchingFields List of field names that match the object prefix
     * @param rawValue The search value (may be quoted or have other modifiers)
     * @return Bool query with should clauses for each matching field
     */
    private Map<String, Object> createWildcardObjectQuery(List<String> matchingFields, String rawValue) {
        List<Map<String, Object>> shouldClauses = new ArrayList<>();

        // Remove outer parentheses from rawValue
        String processedValue = rawValue;
        while (processedValue.startsWith("(") && processedValue.endsWith(")")) {
            String inner = processedValue.substring(1, processedValue.length() - 1).trim();
            if (!inner.isEmpty()) {
                processedValue = inner;
            } else {
                break;
            }
        }

        // Check if it's a quoted phrase
        boolean isPhrase = processedValue.startsWith("\"") && processedValue.endsWith("\"");

        // Extract the actual value by removing quotes
        String value = processedValue.replaceAll("^[\"']|[\"']$", "");

        // Unescape the field value (convert \: to :)
        value = unescapeFieldName(value);

        // Check for wildcards in the value
        boolean hasWildcard = WILDCARD_QUERY.matcher(value).matches();

        // Check for fuzzy in the value
        Matcher fuzzyMatcher = FUZZY_QUERY.matcher(value);
        boolean hasFuzzy = fuzzyMatcher.matches();
        String fuzzyValue = hasFuzzy ? fuzzyMatcher.group(1) : null;
        String fuzziness = hasFuzzy ? fuzzyMatcher.group(2) : null;

        // Create appropriate query for each field based on its type
        for (String field : matchingFields) {
            String fieldType = mappingProvider.getFieldType(field);

            Map<String, Object> fieldQuery;

            // Handle different value patterns
            if (hasFuzzy) {
                // Fuzzy query
                fieldQuery = createFuzzyQuery(field, fuzzyValue, fuzziness);
            } else if (hasWildcard) {
                // Wildcard query
                fieldQuery = createWildcardQuery(field, value);
            } else if (isSearchAsYouTypeField(fieldType)) {
                // search_as_you_type field: use multi_match with bool_prefix or phrase_prefix
                if (isPhrase) {
                    fieldQuery = createSearchAsYouTypePhraseQuery(field, value);
                } else {
                    fieldQuery = createSearchAsYouTypeQuery(field, value);
                }
            } else if (!isTextField(fieldType)) {
                // Non-text field: use term query
                fieldQuery = createTermQuery(field, convertValue(value, fieldType));
            } else {
                // Text field: use match or match_phrase
                if (isPhrase) {
                    fieldQuery = createMatchPhraseQuery(field, value);
                } else {
                    fieldQuery = createMatchQuery(field, value);
                }
            }

            shouldClauses.add(fieldQuery);
        }

        // Build bool query with should clauses
        Map<String, Object> bool = new HashMap<>();
        bool.put("should", shouldClauses);
        bool.put("minimum_should_match", 1);

        Map<String, Object> boolQuery = new HashMap<>();
        boolQuery.put("bool", bool);
        return boolQuery;
    }

    /**
     * Finds all fields matching a wildcard pattern (e.g., "name*", "*name", "*name*")
     * Note: This method receives an already-unescaped field name, so all * and ? are wildcards
     *
     * @param fieldPattern Field name with wildcards (* or ?)
     * @return List of field names that match the pattern
     */
    private List<String> findMatchingFieldsByWildcard(String fieldPattern) {
        List<String> matchingFields = new ArrayList<>();

        // Build regex pattern
        // Field has already been unescaped, so all * and ? are actual wildcards
        StringBuilder regexPattern = new StringBuilder();

        for (int i = 0; i < fieldPattern.length(); i++) {
            char character = fieldPattern.charAt(i);

            if (character == '*') {
                // Wildcard * becomes .*
                regexPattern.append(".*");
            } else if (character == '?') {
                // Wildcard ? becomes .
                regexPattern.append(".");
            } else {
                // Escape regex special characters, or append literal
                switch (character) {
                    case '.':
                    case '(':
                    case ')':
                    case '[':
                    case ']':
                    case '{':
                    case '}':
                    case '+':
                    case '^':
                    case '$':
                    case '|':
                    case '\\':
                        regexPattern.append("\\").append(character);
                        break;
                    default:
                        regexPattern.append(character);
                }
            }
        }

        // Get all available fields and check against pattern
        List<String> allFields = mappingProvider.getFieldsWithPrefix("");

        java.util.regex.Pattern pattern = java.util.regex.Pattern.compile("^" + regexPattern.toString() + "$");
        for (String field : allFields) {
            if (pattern.matcher(field).matches()) {
                matchingFields.add(field);
            }
        }

        return matchingFields;
    }

    /**
     * Creates a query for wildcard field names matching multiple fields
     * If only one field matches, uses match or term query
     * If multiple fields match, uses multi_match query
     *
     * @param matchingFields List of field names that matched the wildcard pattern
     * @param rawValue The search value
     * @return Match, term, or multi_match query
     */
    private Map<String, Object> createWildcardFieldNameQuery(List<String> matchingFields, String rawValue) {
        // Remove outer parentheses
        String processedValue = rawValue;
        while (processedValue.startsWith("(") && processedValue.endsWith(")")) {
            String inner = processedValue.substring(1, processedValue.length() - 1).trim();
            if (!inner.isEmpty()) {
                processedValue = inner;
            } else {
                break;
            }
        }

        // Check if it's a quoted phrase
        boolean isQuoted = processedValue.startsWith("\"") && processedValue.endsWith("\"");

        // Extract the actual value
        String value = processedValue.replaceAll("^[\"']|[\"']$", "");
        value = unescapeFieldName(value);

        // Check if value contains wildcards (before unescaping was already done)
        // We need to check the processed value before quotes were removed
        String valueToCheck = processedValue.replaceAll("^[\"']|[\"']$", "");
        boolean valueHasWildcards = hasUnescapedWildcards(valueToCheck);

        // If value contains wildcards, we cannot use term/match queries
        // Instead, build query_string queries for each matching field and combine in bool query
        if (valueHasWildcards) {
            if (matchingFields.size() == 1) {
                // Single field with wildcard value - use wildcard query or query_string
                String field = matchingFields.get(0);
                String fieldType = mappingProvider.getFieldType(field);

                // Only use wildcard query for text/keyword fields
                if (isTextField(fieldType) || "keyword".equals(fieldType)) {
                    return createWildcardQuery(field, value);
                } else {
                    // Fall back to query_string for other field types
                    // Use processedValue to preserve original escaping
                    return createQueryStringQuery(escapeFieldName(field) + ":" + processedValue);
                }
            } else {
                // Multiple fields with wildcard value - use bool query with should clauses
                List<Map<String, Object>> shouldClauses = new ArrayList<>();

                for (String field : matchingFields) {
                    String fieldType = mappingProvider.getFieldType(field);

                    // Create appropriate query based on field type
                    if (isTextField(fieldType) || "keyword".equals(fieldType)) {
                        shouldClauses.add(createWildcardQuery(field, value));
                    } else {
                        // For non-text/non-keyword, use query_string
                        // Use processedValue to preserve original escaping
                        shouldClauses.add(createQueryStringQuery(escapeFieldName(field) + ":" + processedValue));
                    }
                }

                // Create bool query with should clauses
                Map<String, Object> bool = new HashMap<>();
                bool.put("should", shouldClauses);
                bool.put("minimum_should_match", 1);

                return Collections.singletonMap("bool", bool);
            }
        }

        // No wildcards in value - use regular term/match queries

        // If only one field matches, create a simple match or term query
        if (matchingFields.size() == 1) {
            String field = matchingFields.get(0);
            String fieldType = mappingProvider.getFieldType(field);

            // Use term query for non-text fields
            if (!isTextField(fieldType)) {
                return createTermQuery(field, convertValue(value, fieldType));
            }

            // Use match_phrase for quoted text, match for unquoted
            if (isQuoted) {
                return createMatchPhraseQuery(field, value);
            } else {
                return createMatchQuery(field, value);
            }
        }

        // Multiple fields matched - use multi_match
        Map<String, Object> multiMatch = new HashMap<>();
        multiMatch.put("query", value);
        multiMatch.put("fields", matchingFields);

        // Use phrase type for quoted values
        if (isQuoted) {
            multiMatch.put("type", "phrase");
        }

        return Collections.singletonMap("multi_match", multiMatch);
    }

    /**
     * Converts the DSL map to pretty JSON string
     * @param dsl OpenSearch DSL stored in a Java map
     * @return  OpenSearch DSL in JSON format
     */
    public static String toJson(Map<String, Object> dsl) {
        return toJsonHelper(dsl, 0);
    }

    /**
     * Converts the DSL map to a compact JSON string suitable for wrapperQuery
     * @param dsl OpenSearch DSL stored in a Java map
     * @return  OpenSearch DSL in JSON format
     */
    public static String toCompactJson(Map<String, Object> dsl) {
        return toCompactJsonHelper(dsl);
    }

    /**
     * Builds an actual QueryBuilder object from the DSL map
     * @param dsl OpenSearch DSL stored in a Java map
     * @return QueryBuild object that contains the OpenSearch DSL
     */
    public static QueryBuilder buildQueryBuilder(Map<String, Object> dsl) {
        return buildQueryBuilderObject(dsl);
    }

    private static QueryBuilder buildQueryBuilderObject(Object obj) {
        if (obj instanceof Map) {
            Map<?, ?> map = (Map<?, ?>) obj;
            if (map.isEmpty()) {
                return QueryBuilders.matchAllQuery();
            }

            // Get the query type (the single key in the map)
            String queryType = (String) map.keySet().iterator().next();
            Object queryParams = map.get(queryType);

            switch (queryType) {
                case "match_all":
                    return QueryBuilders.matchAllQuery();

                case "match":
                    return buildMatchQueryObject(queryParams);

                case "match_phrase":
                    return buildMatchPhraseQueryObject(queryParams);

                case "multi_match":
                    return buildMultiMatchQueryObject(queryParams);

                case "term":
                    return buildTermQueryObject(queryParams);

                case "terms":
                    return buildTermsQueryObject(queryParams);

                case "range":
                    return buildRangeQueryObject(queryParams);

                case "wildcard":
                    return buildWildcardQueryObject(queryParams);

                case "fuzzy":
                    return buildFuzzyQueryObject(queryParams);

                case "regexp":
                    return buildRegexpQueryObject(queryParams);

                case "bool":
                    return buildBoolQueryObject(queryParams);

                case "query_string":
                    return buildQueryStringQueryObject(queryParams);

                case "exists":
                    return buildExistsQueryObject(queryParams);

                default:
                    throw new IllegalArgumentException("Unknown query type: " + queryType);
            }
        }

        throw new IllegalArgumentException("Invalid query structure");
    }

    private static QueryBuilder buildExistsQueryObject(Object params) {
        if (params instanceof Map) {
            Map<?, ?> map = (Map<?, ?>) params;
            String field = (String) map.get("field");
            return QueryBuilders.existsQuery(field);
        }
        throw new IllegalArgumentException("Invalid exists query parameters");
    }

    private static MatchQueryBuilder buildMatchQueryObject(Object params) {
        if (params instanceof Map) {
            Map<?, ?> map = (Map<?, ?>) params;
            Map.Entry<?, ?> entry = map.entrySet().iterator().next();
            String field = (String) entry.getKey();
            Object value = entry.getValue();

            // If value is a Map, it may contain additional parameters like fuzziness
            if (value instanceof Map) {
                Map<?, ?> valueMap = (Map<?, ?>) value;
                Object queryValue = valueMap.get("query");

                MatchQueryBuilder builder = QueryBuilders.matchQuery(field, queryValue);

                // Add fuzziness if present
                Object fuzzinessObj = valueMap.get("fuzziness");
                if (fuzzinessObj != null && !String.valueOf(fuzzinessObj).equals("null")) {
                    String fuzzinessValue = String.valueOf(fuzzinessObj);
                    if ("AUTO".equalsIgnoreCase(fuzzinessValue)) {
                        builder.fuzziness(Fuzziness.AUTO);
                    } else {
                        // For numeric fuzziness like "1", "2", etc.
                        try {
                            int distance = Integer.parseInt(fuzzinessValue);
                            builder.fuzziness(Fuzziness.fromEdits(distance));
                        } catch (NumberFormatException e) {
                            // If not a number, use as-is (e.g., "AUTO:3,6")
                            builder.fuzziness(Fuzziness.build(fuzzinessValue));
                        }
                    }
                }

                return builder;
            } else {
                // Simple match query without extra parameters
                return QueryBuilders.matchQuery(field, value);
            }
        }
        throw new IllegalArgumentException("Invalid match query parameters");
    }

    private static MatchPhraseQueryBuilder buildMatchPhraseQueryObject(Object params) {
        if (params instanceof Map) {
            Map<?, ?> map = (Map<?, ?>) params;
            Map.Entry<?, ?> entry = map.entrySet().iterator().next();
            return QueryBuilders.matchPhraseQuery((String) entry.getKey(), entry.getValue());
        }
        throw new IllegalArgumentException("Invalid match_phrase query parameters");
    }

    private static MultiMatchQueryBuilder buildMultiMatchQueryObject(Object params) {
        if (params instanceof Map) {
            Map<?, ?> map = (Map<?, ?>) params;
            String query = String.valueOf(map.get("query"));
            String type = String.valueOf(map.get("type"));

            MultiMatchQueryBuilder builder = QueryBuilders.multiMatchQuery(query);

            // Set the multi_match type
            if (type != null && !type.equals("null")) {
                switch (type.toLowerCase()) {
                    case "best_fields":
                        builder.type(MultiMatchQueryBuilder.Type.BEST_FIELDS);
                        break;
                    case "phrase":
                        builder.type(MultiMatchQueryBuilder.Type.PHRASE);
                        break;
                    case "phrase_prefix":
                        builder.type(MultiMatchQueryBuilder.Type.PHRASE_PREFIX);
                        break;
                    case "bool_prefix":
                        builder.type(MultiMatchQueryBuilder.Type.BOOL_PREFIX);
                        break;
                    case "most_fields":
                        builder.type(MultiMatchQueryBuilder.Type.MOST_FIELDS);
                        break;
                    case "cross_fields":
                        builder.type(MultiMatchQueryBuilder.Type.CROSS_FIELDS);
                        break;
                    default:
                        builder.type(MultiMatchQueryBuilder.DEFAULT_TYPE);
                }
            }

            // Add fields if present
            Object fieldsObj = map.get("fields");
            if (fieldsObj instanceof List) {
                List<?> fieldsList = (List<?>) fieldsObj;
                for (Object field : fieldsList) {
                    builder.field(String.valueOf(field));
                }
            }

            // Add fuzziness if present
            Object fuzzinessObj = map.get("fuzziness");
            if (fuzzinessObj != null && !String.valueOf(fuzzinessObj).equals("null")) {
                String fuzzinessValue = String.valueOf(fuzzinessObj);
                if ("AUTO".equalsIgnoreCase(fuzzinessValue)) {
                    builder.fuzziness(Fuzziness.AUTO);
                } else {
                    // For numeric fuzziness like "1", "2", etc.
                    try {
                        int distance = Integer.parseInt(fuzzinessValue);
                        builder.fuzziness(Fuzziness.fromEdits(distance));
                    } catch (NumberFormatException e) {
                        // If not a number, use as-is (e.g., "AUTO:3,6")
                        builder.fuzziness(Fuzziness.build(fuzzinessValue));
                    }
                }
            }

            return builder;
        }
        throw new IllegalArgumentException("Invalid multi_match query parameters");
    }

    private static TermQueryBuilder buildTermQueryObject(Object params) {
        if (params instanceof Map) {
            Map<?, ?> map = (Map<?, ?>) params;
            Map.Entry<?, ?> entry = map.entrySet().iterator().next();
            return QueryBuilders.termQuery((String) entry.getKey(), entry.getValue());
        }
        throw new IllegalArgumentException("Invalid term query parameters");
    }

    private static TermsQueryBuilder buildTermsQueryObject(Object params) {
        if (params instanceof Map) {
            Map<?, ?> map = (Map<?, ?>) params;
            Map.Entry<?, ?> entry = map.entrySet().iterator().next();
            List<?> values = (List<?>) entry.getValue();
            return QueryBuilders.termsQuery((String) entry.getKey(), values);
        }
        throw new IllegalArgumentException("Invalid terms query parameters");
    }

    private static RangeQueryBuilder buildRangeQueryObject(Object params) {
        if (params instanceof Map) {
            Map<?, ?> map = (Map<?, ?>) params;
            Map.Entry<?, ?> entry = map.entrySet().iterator().next();
            String field = (String) entry.getKey();
            Map<?, ?> rangeParams = (Map<?, ?>) entry.getValue();

            RangeQueryBuilder builder = QueryBuilders.rangeQuery(field);

            for (Map.Entry<?, ?> param : rangeParams.entrySet()) {
                String op = (String) param.getKey();
                Object value = param.getValue();

                switch (op) {
                    case "gte":
                        builder.gte(value);
                        break;
                    case "gt":
                        builder.gt(value);
                        break;
                    case "lte":
                        builder.lte(value);
                        break;
                    case "lt":
                        builder.lt(value);
                        break;
                    default:
                        throw new IllegalArgumentException("Invalid range query parameters");
                }
            }

            return builder;
        }
        throw new IllegalArgumentException("Invalid range query parameters");
    }

    private static WildcardQueryBuilder buildWildcardQueryObject(Object params) {
        if (params instanceof Map) {
            Map<?, ?> map = (Map<?, ?>) params;
            Map.Entry<?, ?> entry = map.entrySet().iterator().next();
            String field = (String) entry.getKey();
            Map<?, ?> valueMap = (Map<?, ?>) entry.getValue();
            String value = String.valueOf(valueMap.get("value"));

            // Note: WildcardQueryBuilder uses wildcard() method internally
            // which sets the "value" parameter correctly in newer versions,
            // but we can also use the rewrite method if available
            WildcardQueryBuilder builder = QueryBuilders.wildcardQuery(field, value);
            return builder;
        }
        throw new IllegalArgumentException("Invalid wildcard query parameters");
    }

    private static FuzzyQueryBuilder buildFuzzyQueryObject(Object params) {
        if (params instanceof Map) {
            Map<?, ?> map = (Map<?, ?>) params;
            Map.Entry<?, ?> entry = map.entrySet().iterator().next();
            String field = (String) entry.getKey();
            Map<?, ?> fuzzyParams = (Map<?, ?>) entry.getValue();
            String value = String.valueOf(fuzzyParams.get("value"));
            String fuzziness = String.valueOf(fuzzyParams.get("fuzziness"));

            FuzzyQueryBuilder builder = QueryBuilders.fuzzyQuery(field, value);
            if (fuzziness != null && !fuzziness.equals("null")) {
                // Convert fuzziness string to appropriate Fuzziness object
                if ("AUTO".equals(fuzziness)) {
                    builder.fuzziness(Fuzziness.AUTO);
                } else {
                    // For numeric fuzziness like "1", "2", etc.
                    try {
                        int fuzz = Integer.parseInt(fuzziness);
                        if (fuzz == 0) {
                            builder.fuzziness(Fuzziness.ZERO);
                        } else if (fuzz == 1) {
                            builder.fuzziness(Fuzziness.ONE);
                        } else if (fuzz == 2) {
                            builder.fuzziness(Fuzziness.TWO);
                        } else {
                            // For other values, use AUTO as fallback
                            builder.fuzziness(Fuzziness.AUTO);
                        }
                    } catch (NumberFormatException e) {
                        // If not a number, use AUTO as default
                        builder.fuzziness(Fuzziness.AUTO);
                    }
                }
            }
            return builder;
        }
        throw new IllegalArgumentException("Invalid fuzzy query parameters");
    }

    private static RegexpQueryBuilder buildRegexpQueryObject(Object params) {
        if (params instanceof Map) {
            Map<?, ?> map = (Map<?, ?>) params;
            Map.Entry<?, ?> entry = map.entrySet().iterator().next();
            String field = (String) entry.getKey();
            Map<?, ?> regexpParams = (Map<?, ?>) entry.getValue();
            String pattern = String.valueOf(regexpParams.get("value"));

            return QueryBuilders.regexpQuery(field, pattern);
        }
        throw new IllegalArgumentException("Invalid regexp query parameters");
    }

    @SuppressWarnings("unchecked")
    private static BoolQueryBuilder buildBoolQueryObject(Object params) {
        if (params instanceof Map) {
            Map<?, ?> map = (Map<?, ?>) params;
            BoolQueryBuilder builder = QueryBuilders.boolQuery();

            if (map.containsKey("must")) {
                Object mustValue = map.get("must");
                if (mustValue instanceof List) {
                    List<Map<String, Object>> mustClauses = (List<Map<String, Object>>) mustValue;
                    for (Map<String, Object> clause : mustClauses) {
                        builder.must(buildQueryBuilderObject(clause));
                    }
                } else if (mustValue instanceof Map) {
                    // Single must clause as object
                    builder.must(buildQueryBuilderObject(mustValue));
                }
            }

            if (map.containsKey("should")) {
                Object shouldValue = map.get("should");
                if (shouldValue instanceof List) {
                    List<Map<String, Object>> shouldClauses = (List<Map<String, Object>>) shouldValue;
                    for (Map<String, Object> clause : shouldClauses) {
                        builder.should(buildQueryBuilderObject(clause));
                    }
                } else if (shouldValue instanceof Map) {
                    // Single should clause as object
                    builder.should(buildQueryBuilderObject(shouldValue));
                }
                if (map.containsKey("minimum_should_match")) {
                    builder.minimumShouldMatch(((Number) map.get("minimum_should_match")).intValue());
                }
            }

            if (map.containsKey("must_not")) {
                Object mustNotValue = map.get("must_not");
                if (mustNotValue instanceof List) {
                    List<Map<String, Object>> mustNotClauses = (List<Map<String, Object>>) mustNotValue;
                    for (Map<String, Object> clause : mustNotClauses) {
                        builder.mustNot(buildQueryBuilderObject(clause));
                    }
                } else if (mustNotValue instanceof Map) {
                    // Single must_not clause as object (like exists query)
                    builder.mustNot(buildQueryBuilderObject(mustNotValue));
                }
            }

            return builder;
        }
        throw new IllegalArgumentException("Invalid bool query parameters");
    }

    private static QueryStringQueryBuilder buildQueryStringQueryObject(Object params) {
        if (params instanceof Map) {
            Map<?, ?> map = (Map<?, ?>) params;
            String query = String.valueOf(map.get("query"));
            return QueryBuilders.queryStringQuery(query);
        }
        throw new IllegalArgumentException("Invalid query_string parameters");
    }

    private static String toCompactJsonHelper(Object obj) {
        if (obj instanceof Map) {
            Map<?, ?> map = (Map<?, ?>) obj;
            if (map.isEmpty()) {
                return "{}";
            }

            StringBuilder sb = new StringBuilder("{");
            List<Map.Entry<?, ?>> entries = new ArrayList<>(map.entrySet());
            for (int i = 0; i < entries.size(); i++) {
                Map.Entry<?, ?> entry = entries.get(i);
                sb.append("\"").append(entry.getKey()).append("\":");
                sb.append(toCompactJsonHelper(entry.getValue()));
                if (i < entries.size() - 1) {
                    sb.append(",");
                }
            }
            sb.append("}");
            return sb.toString();
        } else if (obj instanceof List) {
            List<?> list = (List<?>) obj;
            if (list.isEmpty()) {
                return "[]";
            }

            StringBuilder sb = new StringBuilder("[");
            for (int i = 0; i < list.size(); i++) {
                sb.append(toCompactJsonHelper(list.get(i)));
                if (i < list.size() - 1) {
                    sb.append(",");
                }
            }
            sb.append("]");
            return sb.toString();
        } else if (obj instanceof String) {
            return "\"" + obj + "\"";
        } else {
            return String.valueOf(obj);
        }
    }

    private static String toJsonHelper(Object obj, int indent) {
        String indentStr = "  ".repeat(indent);
        String nextIndentStr = "  ".repeat(indent + 1);

        if (obj instanceof Map) {
            Map<?, ?> map = (Map<?, ?>) obj;
            if (map.isEmpty()) {
                return "{}";
            }

            StringBuilder sb = new StringBuilder("{\n");
            List<Map.Entry<?, ?>> entries = new ArrayList<>(map.entrySet());
            for (int i = 0; i < entries.size(); i++) {
                Map.Entry<?, ?> entry = entries.get(i);
                sb.append(nextIndentStr).append("\"").append(entry.getKey()).append("\": ");
                sb.append(toJsonHelper(entry.getValue(), indent + 1));
                if (i < entries.size() - 1) {
                    sb.append(",");
                }
                sb.append("\n");
            }
            sb.append(indentStr).append("}");
            return sb.toString();
        } else if (obj instanceof List) {
            List<?> list = (List<?>) obj;
            if (list.isEmpty()) {
                return "[]";
            }

            StringBuilder sb = new StringBuilder("[\n");
            for (int i = 0; i < list.size(); i++) {
                sb.append(nextIndentStr).append(toJsonHelper(list.get(i), indent + 1));
                if (i < list.size() - 1) {
                    sb.append(",");
                }
                sb.append("\n");
            }
            sb.append(indentStr).append("]");
            return sb.toString();
        } else if (obj instanceof String) {
            return "\"" + obj + "\"";
        } else {
            return String.valueOf(obj);
        }
    }


}
