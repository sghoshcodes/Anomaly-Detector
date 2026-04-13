package com.example.anomaly.api;

import com.example.anomaly.api.dto.DashboardMetrics;
import com.example.anomaly.model.ScoredEvent;
import com.example.anomaly.model.TransactionEvent;
import com.example.anomaly.service.EventStore;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import org.springframework.http.MediaType;
import org.springframework.web.bind.annotation.CrossOrigin;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

@RestController
@CrossOrigin(origins = {"http://localhost:5173", "http://127.0.0.1:5173", "http://localhost:3000"})
@RequestMapping(
        path = "/api",
        produces = MediaType.APPLICATION_JSON_VALUE)
public class DashboardController {

    private final EventStore eventStore;

    public DashboardController(EventStore eventStore) {
        this.eventStore = eventStore;
    }

    @GetMapping("/metrics")
    public DashboardMetrics metrics() {
        long totalEvents = eventStore.getTotalEventCount();
        long totalAnomalies = eventStore.getTotalAnomalyCount();
        double anomalyRate = totalEvents == 0 ? 0.0 : (double) totalAnomalies / (double) totalEvents;
        return new DashboardMetrics(totalEvents, totalAnomalies, anomalyRate);
    }

    @GetMapping("/events")
    public List<TransactionEvent> latestEvents() {
        List<TransactionEvent> copy = new ArrayList<>(eventStore.getLatestRawEvents());
        Collections.reverse(copy);
        return copy;
    }

    @GetMapping("/alerts")
    public List<ScoredEvent> latestAlerts() {
        List<ScoredEvent> copy = new ArrayList<>(eventStore.getLatestAnomalyAlerts());
        Collections.reverse(copy);
        return copy;
    }
}
