package com.babelqueue.sqs;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.babelqueue.Envelope;
import com.babelqueue.EnvelopeCodec;
import com.babelqueue.UnknownUrnStrategy;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;

/**
 * ADR-0044: the {@code dead_letter} strategy with no DLQ queue URL deletes and drops with exactly one warning; every
 * path the broker owns (exhaustion, {@code fail}, poison, version gate with no DLQ) is untouched and silent.
 */
class TerminalDropTest {

    private static final String URL = "https://sqs.eu-central-1.amazonaws.com/123456789012/orders";
    private static final String DLQ_URL = "https://sqs.eu-central-1.amazonaws.com/123456789012/orders-dlq";
    private static final String URN = "urn:babel:orders:created";

    private final List<String> warnings = new ArrayList<>();

    private static Envelope envelope() {
        return EnvelopeCodec.make(URN, Map.of("order_id", 7), "orders", "trace-1");
    }

    private void assertOneWarning(String... fragments) {
        assertEquals(1, warnings.size(), warnings.toString());
        for (String fragment : fragments) {
            assertTrue(warnings.get(0).contains(fragment), fragment + " missing in: " + warnings.get(0));
        }
    }

    @Test
    void deadLetterStrategyWithNoDlqDeletesAndLogsDeadLetterDisabled() {
        FakeSqsClient sqs = new FakeSqsClient();
        Envelope env = envelope();
        sqs.seed(URL, EnvelopeCodec.encode(env), 3);

        SqsConsumer.builder(sqs, URL).unknownUrnStrategy(UnknownUrnStrategy.DEAD_LETTER).warnSink(warnings::add)
            .build().poll();

        assertEquals(1, sqs.deleted.size());
        assertTrue(sqs.sent.isEmpty(), "nothing is ever written while the DLQ is off");
        assertOneWarning("Terminal drop:", "reason=dead_letter_disabled", "meta_id=" + env.meta().id(),
            "trace_id=trace-1", "queue=orders", "attempts=3");
    }

    @Test
    void deadLetterStrategyWithADlqWritesAndDoesNotWarn() {
        FakeSqsClient sqs = new FakeSqsClient();
        sqs.seed(URL, EnvelopeCodec.encode(envelope()), 1);

        SqsConsumer.builder(sqs, URL).unknownUrnStrategy(UnknownUrnStrategy.DEAD_LETTER).deadLetterQueueUrl(DLQ_URL)
            .warnSink(warnings::add).build().poll();

        assertEquals(1, sqs.sent.size());
        assertEquals(1, sqs.deleted.size());
        assertTrue(warnings.isEmpty(), warnings.toString());
    }

    @Test
    void theWarningIsWrittenOnlyAfterTheDeleteSucceeded() {
        FakeSqsClient sqs = new FakeSqsClient();
        sqs.deleteError = new IllegalStateException("throttled");
        sqs.seed(URL, EnvelopeCodec.encode(envelope()), 1);

        SqsConsumer.builder(sqs, URL).unknownUrnStrategy(UnknownUrnStrategy.DEAD_LETTER).warnSink(warnings::add)
            .build().poll();

        assertTrue(warnings.isEmpty(), warnings.toString());
    }

    @Test
    void explicitDeleteDoesNotWarn() {
        FakeSqsClient sqs = new FakeSqsClient();
        sqs.seed(URL, EnvelopeCodec.encode(envelope()), 1);

        SqsConsumer.builder(sqs, URL).unknownUrnStrategy(UnknownUrnStrategy.DELETE).warnSink(warnings::add)
            .build().poll();

        assertEquals(1, sqs.deleted.size());
        assertTrue(warnings.isEmpty(), warnings.toString());
    }

    @Test
    void brokerOwnedPathsStaySilentAndUndeleted() {
        // fail (unmapped URN), exhausted handler failure, poison body: no DeleteMessage, no warning (native redrive).
        FakeSqsClient sqs = new FakeSqsClient();
        sqs.seed(URL, EnvelopeCodec.encode(envelope()), 9);
        sqs.seed(URL, "not-json", 9);

        SqsConsumer.builder(sqs, URL).warnSink(warnings::add)
            .handler("urn:babel:other:thing", (e, m) -> { throw new IllegalStateException("boom"); })
            .build().poll();
        sqs.seed(URL, EnvelopeCodec.encode(EnvelopeCodec.make("urn:babel:other:thing", Map.of(), "orders", "t")), 9);
        SqsConsumer.builder(sqs, URL).warnSink(warnings::add)
            .handler("urn:babel:other:thing", (e, m) -> { throw new IllegalStateException("boom"); })
            .build().poll();

        assertTrue(sqs.deleted.isEmpty(), sqs.deleted.toString());
        assertTrue(warnings.isEmpty(), warnings.toString());
    }

    @Test
    void aThrowingWarnSinkNeverReachesThePollLoop() {
        FakeSqsClient sqs = new FakeSqsClient();
        sqs.seed(URL, EnvelopeCodec.encode(envelope()), 1);

        int n = SqsConsumer.builder(sqs, URL).unknownUrnStrategy(UnknownUrnStrategy.DEAD_LETTER)
            .warnSink(line -> { throw new IllegalStateException("sink down"); }).build().poll();

        assertEquals(1, n);
        assertEquals(1, sqs.deleted.size());
    }
}
