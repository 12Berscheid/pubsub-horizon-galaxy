// Copyright 2024 Deutsche Telekom IT GmbH
//
// SPDX-License-Identifier: Apache-2.0

package de.telekom.horizon.galaxy.filters;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import de.telekom.jsonfilter.operator.EvaluationResult;
import de.telekom.jsonfilter.operator.Operator;
import de.telekom.jsonfilter.operator.comparison.EqualsOperator;
import org.junit.jupiter.api.Test;

import java.lang.reflect.Method;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Unit tests for the private {@code Filters.applySelectionFilter} method,
 * covering the legacy {@code Map<String, String>} selection filter code path
 * that is never exercised by existing tests.
 * <p>
 * Tested paths:
 * <ul>
 *   <li>Advanced selection filter takes precedence over legacy filter</li>
 *   <li>Legacy filter: all entries match → valid result</li>
 *   <li>Legacy filter: value at path does not match → error result</li>
 *   <li>Legacy filter: path not found in JSON → error result</li>
 *   <li>Neither filter set → valid result</li>
 *   <li>Legacy filter with multiple entries: partial match → error on first mismatch</li>
 * </ul>
 */
class SelectionFilterUnitTest {

    private static final ObjectMapper objectMapper = new ObjectMapper();

    /**
     * Invokes the private static method {@code Filters.applySelectionFilter}
     * via reflection (following the pattern used in {@link FiltersTest}).
     */
    private static EvaluationResult invokeApplySelectionFilter(
            Map<String, String> selectionFilter,
            Operator advancedSelectionFilter,
            JsonNode jsonEventData) throws Exception {

        Method method = Filters.class.getDeclaredMethod(
                "applySelectionFilter", Map.class, Operator.class, JsonNode.class);
        method.setAccessible(true);
        return (EvaluationResult) method.invoke(null, selectionFilter, advancedSelectionFilter, jsonEventData);
    }

    // ── advanced filter precedence ──────────────────────────────────────

    @Test
    void advancedFilterShouldTakePrecedenceOverLegacyFilter() throws Exception {
        // Advanced filter matches; legacy filter would NOT match if evaluated
        var advancedFilter = new EqualsOperator<>("$.name", "Alice");
        Map<String, String> legacyFilter = Map.of("name", "Bob");

        JsonNode data = objectMapper.readTree("{\"name\":\"Alice\"}");
        EvaluationResult result = invokeApplySelectionFilter(legacyFilter, advancedFilter, data);

        assertTrue(result.isMatch(), "Advanced filter should win even though legacy would fail");
    }

    @Test
    void advancedFilterMismatchShouldReturnError() throws Exception {
        var advancedFilter = new EqualsOperator<>("$.status", "active");
        JsonNode data = objectMapper.readTree("{\"status\":\"inactive\"}");

        EvaluationResult result = invokeApplySelectionFilter(null, advancedFilter, data);

        assertFalse(result.isMatch());
    }

    // ── legacy Map<String,String> filter ────────────────────────────────

    @Test
    void legacyFilterShouldMatchWhenAllEntriesMatch() throws Exception {
        Map<String, String> filter = Map.of("user.name", "John", "user.role", "admin");
        JsonNode data = objectMapper.readTree("{\"user\":{\"name\":\"John\",\"role\":\"admin\"}}");

        EvaluationResult result = invokeApplySelectionFilter(filter, null, data);

        assertTrue(result.isMatch());
    }

    @Test
    void legacyFilterShouldReturnErrorWhenValueDoesNotMatch() throws Exception {
        Map<String, String> filter = Map.of("status", "active");
        JsonNode data = objectMapper.readTree("{\"status\":\"inactive\"}");

        EvaluationResult result = invokeApplySelectionFilter(filter, null, data);

        assertFalse(result.isMatch());
    }

    @Test
    void legacyFilterShouldReturnErrorWhenPathNotFound() throws Exception {
        Map<String, String> filter = Map.of("missing.path", "value");
        JsonNode data = objectMapper.readTree("{\"other\":\"data\"}");

        EvaluationResult result = invokeApplySelectionFilter(filter, null, data);

        assertFalse(result.isMatch());
    }

    @Test
    void legacyFilterWithMultipleEntriesShouldFailOnFirstMismatch() throws Exception {
        // "a" matches but "b" does not
        Map<String, String> filter = Map.of("a", "1", "b", "wrong");
        JsonNode data = objectMapper.readTree("{\"a\":\"1\",\"b\":\"2\"}");

        EvaluationResult result = invokeApplySelectionFilter(filter, null, data);

        assertFalse(result.isMatch());
    }

    // ── no filter ───────────────────────────────────────────────────────

    @Test
    void noFilterSetShouldReturnValidResult() throws Exception {
        JsonNode data = objectMapper.readTree("{\"any\":\"data\"}");

        EvaluationResult result = invokeApplySelectionFilter(null, null, data);

        assertTrue(result.isMatch());
    }

    // ── edge: nested dot-path ───────────────────────────────────────────

    @Test
    void legacyFilterShouldResolveDottedPathsCorrectly() throws Exception {
        Map<String, String> filter = Map.of("a.b.c", "deep");
        JsonNode data = objectMapper.readTree("{\"a\":{\"b\":{\"c\":\"deep\"}}}");

        EvaluationResult result = invokeApplySelectionFilter(filter, null, data);

        assertTrue(result.isMatch());
    }
}
