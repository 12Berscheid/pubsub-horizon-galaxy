// Copyright 2024 Deutsche Telekom IT GmbH
//
// SPDX-License-Identifier: Apache-2.0

package de.telekom.horizon.galaxy.kafka;

import brave.Span;
import de.telekom.eni.pandora.horizon.tracing.ScopedDebugSpanWrapper;
import com.fasterxml.jackson.databind.ObjectMapper;
import de.telekom.eni.pandora.horizon.cache.service.DeDuplicationService;
import de.telekom.eni.pandora.horizon.kafka.event.EventWriter;
import de.telekom.eni.pandora.horizon.kubernetes.resource.SubscriptionResource;
import de.telekom.eni.pandora.horizon.metrics.HorizonMetricsHelper;
import de.telekom.eni.pandora.horizon.model.event.PublishedEventMessage;
import de.telekom.eni.pandora.horizon.tracing.HorizonTracer;
import de.telekom.horizon.galaxy.cache.PayloadSizeHistogramCache;
import de.telekom.horizon.galaxy.cache.SubscriberCache;
import de.telekom.horizon.galaxy.config.GalaxyConfig;
import de.telekom.horizon.galaxy.model.PublishedMessageTaskResult;
import de.telekom.horizon.galaxy.utils.HorizonTestHelper;
import io.micrometer.core.instrument.Tags;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.scheduling.concurrent.ThreadPoolTaskExecutor;

import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.*;

/**
 * Unit tests for {@link PublishedMessageTask#call()}, covering the core
 * demultiplexing orchestration without requiring Kafka or Spring context.
 * <p>
 * Tested paths:
 * <ul>
 *   <li>Unparseable consumer record → returns successful (message destined for DLQ)</li>
 *   <li>No recipients for the event → returns successful (skip)</li>
 *   <li>Single recipient, no filters → message multiplexed and sent</li>
 *   <li>Multiple recipients → each gets an independent SubscriptionEventMessage</li>
 * </ul>
 */
class PublishedMessageTaskTest {

    private static final String TEST_ENV = "playground";
    private static final String EVENT_TYPE = "test.event.type";
    private static final ObjectMapper objectMapper = new ObjectMapper();

    private PublishedMessageTaskFactory factory;
    private HorizonTracer tracer;
    private EventWriter eventWriter;
    private SubscriberCache subscriberCache;
    private DeDuplicationService deDuplicationService;
    private HorizonMetricsHelper metricsHelper;
    private PayloadSizeHistogramCache incomingPayloadSizeCache;
    private PayloadSizeHistogramCache outgoingPayloadSizeCache;
    private GalaxyConfig galaxyConfig;
    private ThreadPoolTaskExecutor subscriptionTaskExecutor;

    @BeforeEach
    void setUp() {
        factory = mock(PublishedMessageTaskFactory.class);
        tracer = mock(HorizonTracer.class);
        eventWriter = mock(EventWriter.class);
        subscriberCache = mock(SubscriberCache.class);
        deDuplicationService = mock(DeDuplicationService.class);
        metricsHelper = mock(HorizonMetricsHelper.class);
        incomingPayloadSizeCache = mock(PayloadSizeHistogramCache.class);
        outgoingPayloadSizeCache = mock(PayloadSizeHistogramCache.class);

        galaxyConfig = new GalaxyConfig();
        galaxyConfig.setFeatureJsonPathFilteringEnabled(false);
        galaxyConfig.setFeatureJsonPathFilteringEventTypes(List.of());
        galaxyConfig.setSubscriptionCoreThreadPoolSize(2);
        galaxyConfig.setSubscriptionMaxThreadPoolSize(2);
        galaxyConfig.setSubscriptionQueueCapacity(10);

        subscriptionTaskExecutor = new ThreadPoolTaskExecutor();
        subscriptionTaskExecutor.setCorePoolSize(2);
        subscriptionTaskExecutor.setMaxPoolSize(4);
        subscriptionTaskExecutor.setQueueCapacity(10);
        subscriptionTaskExecutor.afterPropertiesSet();

        // Wire up factory mock to return dependencies
        when(factory.getTracer()).thenReturn(tracer);
        when(factory.getEventWriter()).thenReturn(eventWriter);
        when(factory.getMetricsHelper()).thenReturn(metricsHelper);
        when(factory.getSubscriptionCache()).thenReturn(subscriberCache);
        when(factory.getDeDuplicationService()).thenReturn(deDuplicationService);
        when(factory.getIncomingPayloadSizeCache()).thenReturn(incomingPayloadSizeCache);
        when(factory.getOutgoingPayloadSizeHistogramCache()).thenReturn(outgoingPayloadSizeCache);
        when(factory.getObjectMapper()).thenReturn(objectMapper);
        when(factory.getGalaxyConfig()).thenReturn(galaxyConfig);
        when(factory.getSubscriptionTaskExecutor()).thenReturn(subscriptionTaskExecutor);

        // Tracer stubs: return no-op spans
        var scopedDebugSpan = mock(ScopedDebugSpanWrapper.class);
        var span = mock(Span.class);
        when(tracer.startSpanFromKafkaHeaders(anyString(), any())).thenReturn(span);
        when(tracer.withSpanInScope(any(Span.class))).thenReturn(mock(brave.Tracer.SpanInScope.class));
        when(tracer.startScopedSpan(anyString())).thenReturn(mock(brave.ScopedSpan.class));
        when(tracer.startScopedDebugSpan(anyString())).thenReturn(scopedDebugSpan);
        when(tracer.getCurrentTracingHeaders()).thenReturn(Collections.emptyMap());
        when(tracer.withCurrentTraceContext(any(Runnable.class))).thenAnswer(inv -> inv.getArgument(0));

        // Metrics stubs
        var simpleMeterRegistry = new SimpleMeterRegistry();
        when(metricsHelper.getRegistry()).thenReturn(simpleMeterRegistry);
        when(metricsHelper.buildTagsFromSubscriptionEventMessage(any())).thenReturn(Tags.empty());
    }

    @AfterEach
    void tearDown() {
        subscriptionTaskExecutor.shutdown();
    }

    // ── helpers ──────────────────────────────────────────────────────────

    private ConsumerRecord<String, String> consumerRecord(String value) {
        return new ConsumerRecord<>("published", 0, 0L, "key", value);
    }

    private String validPublishedEventJson(Object eventData) throws Exception {
        var msg = new PublishedEventMessage();
        msg.setUuid("uuid-123");
        msg.setEnvironment(TEST_ENV);

        var event = new de.telekom.eni.pandora.horizon.model.event.Event();
        event.setId("event-id-1");
        event.setType(EVENT_TYPE);
        event.setData(eventData);
        msg.setEvent(event);

        return objectMapper.writeValueAsString(msg);
    }

    // ── tests ───────────────────────────────────────────────────────────

    @Test
    void shouldReturnSuccessfulWhenConsumerRecordIsNotValidJson() {
        var record = consumerRecord("this-is-not-json");
        var task = new PublishedMessageTask(record, factory);

        PublishedMessageTaskResult result = task.call();

        assertTrue(result.isSuccessful(), "Unparseable records should return success (destined for DLQ)");
        verifyNoInteractions(subscriberCache);
    }

    @Test
    void shouldReturnSuccessfulWhenNoRecipientsFound() throws Exception {
        String json = validPublishedEventJson(Map.of("key", "value"));
        var record = consumerRecord(json);

        when(subscriberCache.getSubscriptionsForEnvironmentAndEventType(TEST_ENV, EVENT_TYPE))
                .thenReturn(Collections.emptyList());

        var task = new PublishedMessageTask(record, factory);
        PublishedMessageTaskResult result = task.call();

        assertTrue(result.isSuccessful());
        verifyNoInteractions(eventWriter);
    }

    @Test
    void shouldMultiplexToSingleRecipientAndSendToKafka() throws Exception {
        String json = validPublishedEventJson(Map.of("foo", "bar"));
        var record = consumerRecord(json);

        var recipient = HorizonTestHelper.createDefaultSubscriptionResource(TEST_ENV, EVENT_TYPE);
        when(subscriberCache.getSubscriptionsForEnvironmentAndEventType(TEST_ENV, EVENT_TYPE))
                .thenReturn(List.of(recipient));
        when(deDuplicationService.isDuplicate(any(PublishedEventMessage.class), anyString())).thenReturn(false);
        when(eventWriter.send(anyString(), any(), any())).thenReturn(CompletableFuture.completedFuture(null));

        var task = new PublishedMessageTask(record, factory);
        PublishedMessageTaskResult result = task.call();

        assertTrue(result.isSuccessful());
        verify(eventWriter, timeout(5000).atLeastOnce()).send(anyString(), any(), any());
    }

    @Test
    void shouldMultiplexToMultipleRecipientsIndependently() throws Exception {
        String json = validPublishedEventJson(Map.of("data", "payload"));
        var record = consumerRecord(json);

        var recipient1 = HorizonTestHelper.createDefaultSubscriptionResource(TEST_ENV, EVENT_TYPE);
        var recipient2 = HorizonTestHelper.createDefaultSubscriptionResourceWithSubscriberId(TEST_ENV, EVENT_TYPE, "subscriber-2");

        when(subscriberCache.getSubscriptionsForEnvironmentAndEventType(TEST_ENV, EVENT_TYPE))
                .thenReturn(List.of(recipient1, recipient2));
        when(deDuplicationService.isDuplicate(any(PublishedEventMessage.class), anyString())).thenReturn(false);
        when(eventWriter.send(anyString(), any(), any())).thenReturn(CompletableFuture.completedFuture(null));

        var task = new PublishedMessageTask(record, factory);
        PublishedMessageTaskResult result = task.call();

        assertTrue(result.isSuccessful());
        // Two recipients → at least 2 sends
        verify(eventWriter, timeout(5000).atLeast(2)).send(anyString(), any(), any());
    }

    @Test
    void shouldSkipDuplicateRecipients() throws Exception {
        String json = validPublishedEventJson(Map.of("key", "val"));
        var record = consumerRecord(json);

        var recipient1 = HorizonTestHelper.createDefaultSubscriptionResource(TEST_ENV, EVENT_TYPE);
        var recipient2 = HorizonTestHelper.createDefaultSubscriptionResource(TEST_ENV, EVENT_TYPE);

        when(subscriberCache.getSubscriptionsForEnvironmentAndEventType(TEST_ENV, EVENT_TYPE))
                .thenReturn(List.of(recipient1, recipient2));
        // First not duplicate, second is duplicate
        when(deDuplicationService.isDuplicate(any(PublishedEventMessage.class), eq(recipient1.getSpec().getSubscription().getSubscriptionId())))
                .thenReturn(false);
        when(deDuplicationService.isDuplicate(any(PublishedEventMessage.class), eq(recipient2.getSpec().getSubscription().getSubscriptionId())))
                .thenReturn(true);
        when(eventWriter.send(anyString(), any(), any())).thenReturn(CompletableFuture.completedFuture(null));

        var task = new PublishedMessageTask(record, factory);
        PublishedMessageTaskResult result = task.call();

        assertTrue(result.isSuccessful());
        // Only one recipient after deduplication → exactly 1 send
        verify(eventWriter, timeout(5000).times(1)).send(anyString(), any(), any());
    }

    @Test
    void shouldReturnSuccessfulWhenRecipientsListIsNull() throws Exception {
        String json = validPublishedEventJson(Map.of("key", "value"));
        var record = consumerRecord(json);

        when(subscriberCache.getSubscriptionsForEnvironmentAndEventType(TEST_ENV, EVENT_TYPE))
                .thenReturn(null);

        var task = new PublishedMessageTask(record, factory);
        PublishedMessageTaskResult result = task.call();

        assertTrue(result.isSuccessful());
        verifyNoInteractions(eventWriter);
    }
}
