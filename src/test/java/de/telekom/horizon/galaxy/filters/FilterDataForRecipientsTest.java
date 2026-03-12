// Copyright 2024 Deutsche Telekom IT GmbH
//
// SPDX-License-Identifier: Apache-2.0

package de.telekom.horizon.galaxy.filters;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import de.telekom.eni.pandora.horizon.kubernetes.resource.Subscription;
import de.telekom.eni.pandora.horizon.kubernetes.resource.SubscriptionResource;
import de.telekom.eni.pandora.horizon.kubernetes.resource.SubscriptionResourceSpec;
import de.telekom.eni.pandora.horizon.kubernetes.resource.SubscriptionTrigger;
import de.telekom.horizon.galaxy.config.GalaxyConfig;
import de.telekom.horizon.galaxy.model.EvaluationResultStatus;
import de.telekom.jsonfilter.operator.comparison.EqualsOperator;
import de.telekom.jsonfilter.operator.logic.AndOperator;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Unit tests for {@link Filters#filterDataForRecipients}, covering the full
 * filter evaluation pipeline:
 * <ul>
 *   <li>No filter present → NO_FILTER</li>
 *   <li>Null JSON payload with filter → INVALID_PAYLOAD_ERROR</li>
 *   <li>Scope filter mismatch → SCOPE_FILTER_ERROR</li>
 *   <li>Consumer filter mismatch → CONSUMER_FILTER_ERROR</li>
 *   <li>All filters match → MATCH with filtered payload</li>
 *   <li>Multiple recipients demultiplexed independently</li>
 * </ul>
 */
class FilterDataForRecipientsTest {

    private static final ObjectMapper objectMapper = new ObjectMapper();
    private GalaxyConfig galaxyConfig;

    @BeforeEach
    void setUp() {
        galaxyConfig = new GalaxyConfig();
        galaxyConfig.setFeatureJsonPathFilteringEnabled(false);
        galaxyConfig.setFeatureJsonPathFilteringEventTypes(List.of());
    }

    // ── helpers ──────────────────────────────────────────────────────────

    private static SubscriptionResource buildRecipient(Subscription subscription) {
        var spec = new SubscriptionResourceSpec();
        spec.setSubscription(subscription);
        spec.setEnvironment("test");
        var resource = new SubscriptionResource();
        resource.setSpec(spec);
        return resource;
    }

    private static Subscription baseSubscription() {
        var sub = new Subscription();
        sub.setSubscriptionId(UUID.randomUUID().toString());
        sub.setSubscriberId(UUID.randomUUID().toString());
        sub.setType("test.event");
        sub.setDeliveryType("callback");
        sub.setCallback("https://example.com/cb");
        sub.setPublisherId(UUID.randomUUID().toString());
        return sub;
    }

    // ── tests ───────────────────────────────────────────────────────────

    @Test
    void shouldReturnNoFilterWhenSubscriptionHasNoFilters() throws Exception {
        var sub = baseSubscription();
        // No trigger, no publisherTrigger → no filter
        var recipient = buildRecipient(sub);

        JsonNode payload = objectMapper.readTree("{\"key\":\"value\"}");
        Map<String, FilterEventMessageWrapper> result =
                Filters.filterDataForRecipients(List.of(recipient), payload, galaxyConfig);

        var wrapper = result.get(sub.getSubscriptionId());
        assertNotNull(wrapper);
        assertEquals(EvaluationResultStatus.NO_FILTER, wrapper.getEvaluationResultStatus());
        assertTrue(wrapper.isSuccessful());
    }

    @Test
    void shouldReturnInvalidPayloadErrorWhenPayloadIsNullAndFilterPresent() {
        var sub = baseSubscription();
        var trigger = new SubscriptionTrigger();
        trigger.setSelectionFilter(Map.of("foo", "bar"));
        sub.setTrigger(trigger);

        var recipient = buildRecipient(sub);

        Map<String, FilterEventMessageWrapper> result =
                Filters.filterDataForRecipients(List.of(recipient), null, galaxyConfig);

        var wrapper = result.get(sub.getSubscriptionId());
        assertNotNull(wrapper);
        assertEquals(EvaluationResultStatus.INVALID_PAYLOAD_ERROR, wrapper.getEvaluationResultStatus());
        assertFalse(wrapper.isSuccessful());
    }

    @Test
    void shouldReturnScopeFilterErrorWhenPublisherTriggerDoesNotMatch() throws Exception {
        var sub = baseSubscription();
        // Publisher trigger with advanced selection filter that won't match
        var publisherTrigger = new SubscriptionTrigger();
        publisherTrigger.setAdvancedSelectionFilter(
                new EqualsOperator<>("$.missing", "expected"));
        sub.setPublisherTrigger(publisherTrigger);

        var recipient = buildRecipient(sub);
        JsonNode payload = objectMapper.readTree("{\"other\":\"data\"}");

        Map<String, FilterEventMessageWrapper> result =
                Filters.filterDataForRecipients(List.of(recipient), payload, galaxyConfig);

        var wrapper = result.get(sub.getSubscriptionId());
        assertNotNull(wrapper);
        assertEquals(EvaluationResultStatus.SCOPE_FILTER_ERROR, wrapper.getEvaluationResultStatus());
        assertFalse(wrapper.isSuccessful());
    }

    @Test
    void shouldReturnConsumerFilterErrorWhenTriggerDoesNotMatch() throws Exception {
        var sub = baseSubscription();
        // Consumer trigger with selection filter that won't match
        var trigger = new SubscriptionTrigger();
        trigger.setSelectionFilter(Map.of("status", "active"));
        sub.setTrigger(trigger);

        var recipient = buildRecipient(sub);
        JsonNode payload = objectMapper.readTree("{\"status\":\"inactive\"}");

        Map<String, FilterEventMessageWrapper> result =
                Filters.filterDataForRecipients(List.of(recipient), payload, galaxyConfig);

        var wrapper = result.get(sub.getSubscriptionId());
        assertNotNull(wrapper);
        assertEquals(EvaluationResultStatus.CONSUMER_FILTER_ERROR, wrapper.getEvaluationResultStatus());
        assertFalse(wrapper.isSuccessful());
    }

    @Test
    void shouldReturnMatchWhenConsumerSelectionFilterMatches() throws Exception {
        var sub = baseSubscription();
        var trigger = new SubscriptionTrigger();
        trigger.setSelectionFilter(Map.of("status", "active"));
        sub.setTrigger(trigger);

        var recipient = buildRecipient(sub);
        JsonNode payload = objectMapper.readTree("{\"status\":\"active\",\"extra\":\"data\"}");

        Map<String, FilterEventMessageWrapper> result =
                Filters.filterDataForRecipients(List.of(recipient), payload, galaxyConfig);

        var wrapper = result.get(sub.getSubscriptionId());
        assertNotNull(wrapper);
        assertEquals(EvaluationResultStatus.MATCH, wrapper.getEvaluationResultStatus());
        assertTrue(wrapper.isSuccessful());
    }

    @Test
    void shouldReturnMatchWithResponseFilteredPayload() throws Exception {
        var sub = baseSubscription();
        // Consumer trigger with matching selection filter + response filter
        var trigger = new SubscriptionTrigger();
        trigger.setSelectionFilter(Map.of("status", "active"));
        trigger.setResponseFilter(List.of("status"));
        trigger.setResponseFilterMode(SubscriptionTrigger.ResponseFilterMode.INCLUDE);
        sub.setTrigger(trigger);

        var recipient = buildRecipient(sub);
        JsonNode payload = objectMapper.readTree("{\"status\":\"active\",\"secret\":\"hidden\"}");

        Map<String, FilterEventMessageWrapper> result =
                Filters.filterDataForRecipients(List.of(recipient), payload, galaxyConfig);

        var wrapper = result.get(sub.getSubscriptionId());
        assertNotNull(wrapper);
        assertEquals(EvaluationResultStatus.MATCH, wrapper.getEvaluationResultStatus());
        assertTrue(wrapper.isSuccessful());
        // The response filter should have stripped the "secret" field
        assertNotNull(wrapper.getFilteredPayload());
        assertFalse(wrapper.getFilteredPayload().has("secret"));
        assertTrue(wrapper.getFilteredPayload().has("status"));
    }

    @Test
    void shouldDemultiplexMultipleRecipientsIndependently() throws Exception {
        // Recipient 1: no filter
        var sub1 = baseSubscription();
        var recipient1 = buildRecipient(sub1);

        // Recipient 2: consumer filter that matches
        var sub2 = baseSubscription();
        var trigger2 = new SubscriptionTrigger();
        trigger2.setSelectionFilter(Map.of("status", "active"));
        sub2.setTrigger(trigger2);
        var recipient2 = buildRecipient(sub2);

        // Recipient 3: consumer filter that does NOT match
        var sub3 = baseSubscription();
        var trigger3 = new SubscriptionTrigger();
        trigger3.setSelectionFilter(Map.of("status", "deleted"));
        sub3.setTrigger(trigger3);
        var recipient3 = buildRecipient(sub3);

        JsonNode payload = objectMapper.readTree("{\"status\":\"active\"}");

        Map<String, FilterEventMessageWrapper> result =
                Filters.filterDataForRecipients(List.of(recipient1, recipient2, recipient3), payload, galaxyConfig);

        assertEquals(3, result.size());
        assertEquals(EvaluationResultStatus.NO_FILTER, result.get(sub1.getSubscriptionId()).getEvaluationResultStatus());
        assertEquals(EvaluationResultStatus.MATCH, result.get(sub2.getSubscriptionId()).getEvaluationResultStatus());
        assertEquals(EvaluationResultStatus.CONSUMER_FILTER_ERROR, result.get(sub3.getSubscriptionId()).getEvaluationResultStatus());
    }

    @Test
    void shouldPassThroughScopeFilterWhenPublisherTriggerIsNull() throws Exception {
        var sub = baseSubscription();
        // publisherTrigger is null, consumer trigger with matching filter
        var trigger = new SubscriptionTrigger();
        trigger.setAdvancedSelectionFilter(
                new AndOperator(List.of(new EqualsOperator<>("$.foo", "bar"))));
        sub.setTrigger(trigger);
        sub.setPublisherTrigger(null);

        var recipient = buildRecipient(sub);
        JsonNode payload = objectMapper.readTree("{\"foo\":\"bar\"}");

        Map<String, FilterEventMessageWrapper> result =
                Filters.filterDataForRecipients(List.of(recipient), payload, galaxyConfig);

        var wrapper = result.get(sub.getSubscriptionId());
        assertEquals(EvaluationResultStatus.MATCH, wrapper.getEvaluationResultStatus());
    }

    @Test
    void shouldMatchScopeFilterThenFailConsumerFilter() throws Exception {
        var sub = baseSubscription();

        // Scope filter matches
        var publisherTrigger = new SubscriptionTrigger();
        publisherTrigger.setAdvancedSelectionFilter(
                new EqualsOperator<>("$.type", "order"));
        sub.setPublisherTrigger(publisherTrigger);

        // Consumer filter does NOT match
        var consumerTrigger = new SubscriptionTrigger();
        consumerTrigger.setSelectionFilter(Map.of("status", "completed"));
        sub.setTrigger(consumerTrigger);

        var recipient = buildRecipient(sub);
        JsonNode payload = objectMapper.readTree("{\"type\":\"order\",\"status\":\"pending\"}");

        Map<String, FilterEventMessageWrapper> result =
                Filters.filterDataForRecipients(List.of(recipient), payload, galaxyConfig);

        var wrapper = result.get(sub.getSubscriptionId());
        assertEquals(EvaluationResultStatus.CONSUMER_FILTER_ERROR, wrapper.getEvaluationResultStatus());
        assertFalse(wrapper.isSuccessful());
    }
}
