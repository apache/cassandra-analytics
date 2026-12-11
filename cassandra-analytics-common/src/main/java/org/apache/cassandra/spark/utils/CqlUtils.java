/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */

package org.apache.cassandra.spark.utils;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Collectors;

import com.google.common.annotations.VisibleForTesting;

import com.fasterxml.jackson.core.JsonParser;
import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.cassandra.spark.data.ReplicationFactor;
import org.apache.cassandra.spark.data.SaiIndex;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;

/**
 * CQL-related utility methods
 */
public final class CqlUtils
{
    // Properties to be overridden when extracted from the table schema
    private static final List<String> TABLE_PROPERTY_OVERRIDE_ALLOWLIST = Arrays.asList("bloom_filter_fp_chance",
                                                                                        "compression",
                                                                                        "default_time_to_live",
                                                                                        "min_index_interval",
                                                                                        "max_index_interval"
                                                                                        );
    private static final Pattern REPLICATION_FACTOR_PATTERN = Pattern.compile("WITH REPLICATION = (\\{[^\\}]*\\})", Pattern.CASE_INSENSITIVE);
    // Initialize a mapper allowing single quotes to process the RF string from the CREATE KEYSPACE statement
    private static final ObjectMapper MAPPER = new ObjectMapper().configure(JsonParser.Feature.ALLOW_SINGLE_QUOTES, true);
    private static final Pattern COMPACTION_STRATEGY_PATTERN = Pattern.compile("compaction\\s*=\\s*\\{\\s*'class'\\s*:\\s*'([^']+)'");
    private static final String QUOTED_IDENTIFIER_PATTERN = "\"(?:[^\"]++|\"\")*+\"";
    private static final Pattern QUOTED_TEXT_PATTERN = Pattern.compile(QUOTED_IDENTIFIER_PATTERN + "|'(?:[^']++|'')*+'");
    private static final String ESCAPED_QUOTE = Pattern.quote("\\\"");
    private static final String ESCAPED_IDENTIFIER_PATTERN = ESCAPED_QUOTE
                                                             + "(?:[^\"\\\\]++|\\\\(?!\")|"
                                                             + ESCAPED_QUOTE + ESCAPED_QUOTE + ")*+"
                                                             + ESCAPED_QUOTE;
    private static final Pattern CQL_NORMALIZATION_PATTERN = Pattern.compile(QUOTED_TEXT_PATTERN.pattern()
                                                                             + "|" + ESCAPED_IDENTIFIER_PATTERN
                                                                             + "|\\\\[rn]");
    // single-quoted literals have already been masked; consume quoted identifiers atomically
    private static final String STATEMENT_TAIL_PATTERN = "(?:[^;\"]++|" + QUOTED_IDENTIFIER_PATTERN + ")*+;";

    private CqlUtils()
    {
        throw new IllegalStateException(getClass() + " is static utility class and shall not be instantiated");
    }

    public static String cleanCql(@NotNull String cql)
    {
        // decode legacy escaped identifiers and newlines only outside raw quoted text
        Matcher matcher = CQL_NORMALIZATION_PATTERN.matcher(cql);
        StringBuilder result = new StringBuilder(cql.length());
        while (matcher.find())
        {
            String token = matcher.group();
            if (token.startsWith("\\\""))
            {
                matcher.appendReplacement(result, Matcher.quoteReplacement(token.replace("\\\"", "\"")));
            }
            else if (token.charAt(0) == '\\')
            {
                matcher.appendReplacement(result, "");
            }
        }
        matcher.appendTail(result);
        return result.toString().replace("\n", "");
    }

    /**
     * Mask single-quoted literals without changing offsets into the original CQL.
     * Double-quoted identifiers are skipped, including doubled double quotes.
     */
    private static String maskStringLiterals(String cql)
    {
        return maskQuotedText(cql, false);
    }

    private static String maskQuotedText(String cql, boolean maskIdentifiers)
    {
        char[] masked = cql.toCharArray();
        Matcher matcher = QUOTED_TEXT_PATTERN.matcher(cql);
        while (matcher.find())
        {
            if (maskIdentifiers || cql.charAt(matcher.start()) == '\'')
            {
                Arrays.fill(masked, matcher.start(), matcher.end(), ' ');
            }
        }
        return new String(masked);
    }

    private static String identifierPattern(String identifier)
    {
        String quoted = "\"" + identifier.replace("\"", "\"\"") + "\"";
        return "(?:" + Pattern.quote(quoted) + "|" + Pattern.quote(identifier) + ")";
    }

    private static String removeTableProps(@NotNull String schema)
    {
        String masked = maskQuotedText(schema, true);
        int index = masked.indexOf('(');
        int count = 1;
        if (index < 0)
        {
            throw new RuntimeException("Missing parentheses in table schema " + schema);
        }
        while (++index < masked.length())  // Find closing bracket
        {
            if (masked.charAt(index) == ')')
            {
                count--;
            }
            else if (masked.charAt(index) == '(')
            {
                count++;
            }
            if (count == 0)
            {
                break;
            }
        }
        if (count > 0)
        {
            throw new RuntimeException("Found unbalanced parentheses in table schema " + schema);
        }
        return schema.substring(0, index + 1);
    }

    public static Set<String> extractKeyspaceNames(@NotNull String schemaStr)
    {
        String cleaned = cleanCql(schemaStr);
        Pattern pattern = Pattern.compile("CREATE KEYSPACE \"?(\\w+)?\"? [^;]*;");
        Matcher matcher = pattern.matcher(cleaned);

        Set<String> keyspaces = new HashSet<>();
        while (matcher.find())
        {
            String keyspace = matcher.group(1);
            if (!keyspace.startsWith("system_") && !keyspace.startsWith("cie_"))
            {
                keyspaces.add(keyspace);
            }
        }
        return keyspaces;
    }

    public static String extractKeyspaceSchema(@NotNull String schemaStr, @NotNull String keyspace)
    {
        String cleaned = cleanCql(schemaStr);
        Pattern pattern = Pattern.compile(String.format("CREATE KEYSPACE \"?%s?\"? [^;]*;", keyspace));
        Matcher matcher = pattern.matcher(cleaned);

        if (!matcher.find())
        {
            throw new RuntimeException(String.format("Could not find schema for keyspace: %s", keyspace));
        }

        return cleaned.substring(matcher.start(0), matcher.end(0));
    }

    /**
     * @param schemaStr full cluster schema text.
     * @return map of keyspace/table identifier to table create statements.
     */
    public static Map<TableIdentifier, String> extractCdcTables(@NotNull final String schemaStr)
    {
        String cleaned = cleanCql(schemaStr);
        Pattern pattern = Pattern.compile("CREATE TABLE \"?(\\w+)\"?\\.\"?(\\w+)\"?[^;]*cdc = true[^;]*;");
        Matcher matcher = pattern.matcher(cleaned);
        Map<TableIdentifier, String> createStmts = new HashMap<>();
        while (matcher.find())
        {
            String keyspace = matcher.group(1);
            String table = matcher.group(2);
            createStmts.put(TableIdentifier.of(keyspace, table), extractCleanedTableSchema(cleaned, keyspace, table, false));
        }
        return createStmts;
    }

    public static ReplicationFactor extractReplicationFactor(@NotNull String schemaStr, @NotNull String keyspace)
    {
        String createKeyspaceSchema = extractKeyspaceSchema(schemaStr, keyspace);
        Matcher matcher = REPLICATION_FACTOR_PATTERN.matcher(createKeyspaceSchema);

        if (!matcher.find())
        {
            throw new RuntimeException(String.format("Could not find replication factor for keyspace: %s", keyspace));
        }

        Map<String, String> map;
        try
        {
            map = MAPPER.readValue(matcher.group(1), new TypeReference<Map<String, String>>() {});  // CHECKSTYLE IGNORE: Empty anonymous inner class
        }
        catch (IOException exception)
        {
            throw new RuntimeException(String.format("Unable to parse replication factor for keyspace: %s", keyspace), exception);
        }

        String className = map.remove("class");
        ReplicationFactor.ReplicationStrategy strategy = ReplicationFactor.ReplicationStrategy.getEnum(className);
        return new ReplicationFactor(strategy, map.entrySet().stream().collect(Collectors.toMap(Map.Entry::getKey, v -> Integer.parseInt(v.getValue()))));
    }

    public static String extractTableSchema(@NotNull String schemaStr, @NotNull String keyspace, @NotNull String table)
    {
        return extractCleanedTableSchema(cleanCql(schemaStr), keyspace, table, false);
    }

    public static String extractCleanedTableSchema(@NotNull String createStatementToClean,
                                                   @NotNull String keyspace,
                                                   @NotNull String table,
                                                   boolean withTableProps)
    {
        Pattern pattern = Pattern.compile("CREATE TABLE\\s+(?:IF NOT EXISTS\\s+)?"
                                          + identifierPattern(keyspace) + "\\." + identifierPattern(table) + "\\s*\\(" + STATEMENT_TAIL_PATTERN);
        Matcher matcher = pattern.matcher(maskStringLiterals(createStatementToClean));
        if (matcher.find())
        {
            String fullSchema = createStatementToClean.substring(matcher.start(0), matcher.end(0));
            String redactedSchema = withTableProps ? fullSchema : removeTableProps(fullSchema);
            String clustering = extractClustering(fullSchema);
            String separator = " WITH ";
            if (clustering != null)
            {
                redactedSchema = redactedSchema + separator + clustering;
                separator = " AND ";
            }

            List<String> propStrings = extractOverrideProperties(fullSchema, TABLE_PROPERTY_OVERRIDE_ALLOWLIST);
            if (!propStrings.isEmpty())
            {
                redactedSchema = redactedSchema + separator + String.join(" AND ", propStrings);
                separator = " AND ";  // For completeness
            }

            return redactedSchema + ";";
        }
        throw new RuntimeException(String.format("Could not find schema for table: %s.%s", keyspace, table));
    }

    @VisibleForTesting
    static List<String> extractOverrideProperties(String schemaStr, List<String> properties)
    {

        List<String> overrideTableProps = new ArrayList<>();
        if (properties.isEmpty())
        {
            return overrideTableProps;
        }
        Pattern pattern = Pattern.compile("(" + properties.stream().collect(Collectors.joining("|")) + ") = (([\\w|.]+)|(\\{[^}]+}))");
        Matcher matcher = pattern.matcher(maskStringLiterals(schemaStr));

        while (matcher.find())
        {
            String parsedProp = schemaStr.substring(matcher.start(), matcher.end());
            overrideTableProps.add(parsedProp);
        }
        return overrideTableProps;
    }

    @VisibleForTesting
    static String extractClustering(String schemaStr)
    {
        Pattern pattern = Pattern.compile("CLUSTERING ORDER BY \\([^)]*\\)");
        Matcher matcher = pattern.matcher(maskQuotedText(schemaStr, true));
        if (matcher.find())
        {
            return schemaStr.substring(matcher.start(0), matcher.end(0));
        }
        return null;
    }

    public static Set<String> extractUdts(@NotNull String schemaStr, @NotNull String keyspace)
    {
        String cleaned = cleanCql(schemaStr);
        Pattern pattern = Pattern.compile("CREATE TYPE\\s+(?:IF NOT EXISTS\\s+)?"
                                          + identifierPattern(keyspace) + "\\." + STATEMENT_TAIL_PATTERN);
        Matcher matcher = pattern.matcher(maskStringLiterals(cleaned));
        Set<String> result = new HashSet<>();
        while (matcher.find())
        {
            result.add(cleaned.substring(matcher.start(), matcher.end()));
        }
        return result;
    }

    public static int extractIndexCount(@NotNull String schemaStr, @NotNull String keyspace, @NotNull String table)
    {
        String cleaned = cleanCql(schemaStr);
        Pattern pattern = Pattern.compile("CREATE (?:CUSTOM )?INDEX\\s+(?:IF NOT EXISTS\\s+)?"
                                          + "(?:(?:\"(?:[^\"]|\"\")*\"|\\w+)\\s+)?ON\\s+"
                                          + identifierPattern(keyspace) + "\\." + identifierPattern(table) + "\\s*\\(" + STATEMENT_TAIL_PATTERN);
        Matcher matcher = pattern.matcher(maskStringLiterals(cleaned));
        int indexCount = 0;
        while (matcher.find())
        {
            indexCount++;
        }
        return indexCount;
    }

    /**
     * Extracts simple scalar Storage-Attached-Index definitions for the requested table.
     *
     * Collection targets such as {@code keys(m)} and {@code values(m)} are intentionally
     * ignored for now. The SSTable SAI pruning path currently supports scalar predicates only.
     */
    public static List<SaiIndex> extractSaiIndexes(@NotNull String schemaStr,
                                                   @NotNull String keyspace,
                                                   @NotNull String table)
    {
        String cleaned = cleanCql(schemaStr);

        String identifier = "(?:\\\"[^\\\"]+\\\"|[A-Za-z_][A-Za-z0-9_]*)";
        Pattern pattern = Pattern.compile("CREATE\\s+(?:CUSTOM\\s+)?INDEX\\s+(?:IF\\s+NOT\\s+EXISTS\\s+)?(" + identifier + ")\\s+"
                                          + "ON\\s+\\\"?" + Pattern.quote(keyspace) + "\\\"?\\.\\\"?" + Pattern.quote(table) + "\\\"?\\s*"
                                          + "\\(([^)]*)\\)\\s+USING\\s+'([^']+)'"
                                          + "(?:\\s+WITH\\s+OPTIONS\\s*=\\s*(\\{[^}]*\\}))?\\s*;", Pattern.CASE_INSENSITIVE);

        Matcher matcher = pattern.matcher(cleaned);
        List<SaiIndex> indexes = new ArrayList<>();
        while (matcher.find())
        {
            String indexClass = matcher.group(3);
            if (!isSaiIndexClass(indexClass))
            {
                continue;
            }

            String target = matcher.group(2).trim();
            String column = scalarIndexColumn(target);
            boolean columnQuoted = isQuoteIdentifier(target);
            if (column == null)
            {
                continue;
            }

            Map<String, String> options = parseIndexOptions(matcher.group(4));
            indexes.add(new SaiIndex(unquoteIdentifier(matcher.group(1)), column, columnQuoted, options));
        }
        return indexes;
    }

    private static boolean isSaiIndexClass(String indexClass)
    {
        return "sai".equalsIgnoreCase(indexClass)
               || "StorageAttachedIndex".equalsIgnoreCase(indexClass)
               || indexClass.endsWith(".StorageAttachedIndex");
    }

    @Nullable
    private static String scalarIndexColumn(String target)
    {
        String trimmed = target.trim();
        if (trimmed.matches("[A-Za-z_][A-Za-z0-9_]*") || trimmed.matches("\\\"[^\\\"]+\\\""))
        {
            return unquoteIdentifier(trimmed);
        }
        return null;
    }

    private static String unquoteIdentifier(String identifier)
    {
        String trimmed = identifier.trim();
        if (isQuoteIdentifier(trimmed))
        {
            return trimmed.substring(1, trimmed.length() - 1)
                          .replace("\"\"", "\"");
        }
        return trimmed;
    }

    private static boolean isQuoteIdentifier(String identifier)
    {
        String trimmed = identifier.trim();
        return trimmed.length() >= 2 && trimmed.charAt(0) == '"' && trimmed.charAt(trimmed.length() - 1) == '"';
    }

    private static Map<String, String> parseIndexOptions(@Nullable String options)
    {
        if (options == null)
        {
            return Collections.emptyMap();
        }
        try
        {
            return MAPPER.readValue(options, new TypeReference<Map<String, String>>() {});  // CHECKSTYLE IGNORE: Empty anonymous inner class
        }
        catch (IOException exception)
        {
            throw new RuntimeException("Unable to parse index options: " + options, exception);
        }
    }

    /**
     * Extracts the compaction strategy used from table schema.
     *
     * @param tableSchema table schema
     * @return the compaction strategy, or null if not found
     */
    public static String extractCompactionStrategy(@NotNull String tableSchema)
    {
        Matcher matcher = COMPACTION_STRATEGY_PATTERN.matcher(tableSchema);
        if (matcher.find())
        {
            return matcher.group(1);
        }
        return null;
    }

    /**
     * Time range filter is only supported for TimeWindowCompactionStrategy.
     *
     * @return true if the strategy is TimeWindowCompactionStrategy, false otherwise
     */
    public static boolean isTimeRangeFilterSupported(String compactionStrategy)
    {
        return compactionStrategy == null || compactionStrategy.endsWith("TimeWindowCompactionStrategy");
    }
}
