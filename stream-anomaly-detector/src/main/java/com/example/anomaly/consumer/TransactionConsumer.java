package com.example.anomaly.consumer;

import com.example.anomaly.model.ScoredEvent;
import com.example.anomaly.model.TransactionEvent;
import com.example.anomaly.service.AnomalyScoringService;
import com.example.anomaly.service.EventStore;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;

@Slf4j
@Component
public class TransactionConsumer {

    private final AnomalyScoringService anomalyScoringService;
    private final KafkaTemplate<String, ScoredEvent> scoredEventKafkaTemplate;
    private final EventStore eventStore;
    private final String anomalyResultsTopic;

    public TransactionConsumer(
            AnomalyScoringService anomalyScoringService,
            KafkaTemplate<String, ScoredEvent> scoredEventKafkaTemplate,
            EventStore eventStore,
            @Qualifier("anomalyResultsTopic") String anomalyResultsTopic) {
        this.anomalyScoringService = anomalyScoringService;
        this.scoredEventKafkaTemplate = scoredEventKafkaTemplate;
        this.eventStore = eventStore;
        this.anomalyResultsTopic = anomalyResultsTopic;
    }

    @KafkaListener(
            topics = "#{@rawTransactionsTopic}",
            containerFactory = "rawTransactionKafkaListenerContainerFactory")
    public void onRawTransaction(TransactionEvent event) {
        ScoredEvent scored = anomalyScoringService.score(event);

        scoredEventKafkaTemplate
                .send(anomalyResultsTopic, event.getUserId(), scored)
                .whenComplete(
                        (result, ex) -> {
                            if (ex != null) {
                                log.error(
                                        "Publish failed | topic={} | txId={} | err={}",
                                        anomalyResultsTopic,
                                        event.getTransactionId(),
                                        ex.toString());
                            }
                        });

        if (scored.isAnomaly()) {
            eventStore.appendAnomalyAlert(scored);
            log.warn(
                    "ANOMALY | user={} | score={} | amount={} | loc={} | txId={} | reasons={}",
                    event.getUserId(),
                    scored.getAnomalyScore(),
                    event.getAmount(),
                    event.getLocation(),
                    event.getTransactionId(),
                    scored.getReasons());
        } else if (log.isDebugEnabled()) {
            log.debug(
                    "scored | user={} | score={} | txId={}",
                    event.getUserId(),
                    scored.getAnomalyScore(),
                    event.getTransactionId());
        }
    }
}
