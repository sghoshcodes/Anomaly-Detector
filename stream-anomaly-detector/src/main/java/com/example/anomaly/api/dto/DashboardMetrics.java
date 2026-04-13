package com.example.anomaly.api.dto;

/** Snapshot for dashboard polling (GET /api/metrics). */
public record DashboardMetrics(long totalEvents, long totalAnomalies, double anomalyRate) {}
