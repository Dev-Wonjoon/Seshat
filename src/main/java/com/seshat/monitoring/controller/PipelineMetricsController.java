package com.seshat.monitoring.controller;

import com.seshat.kafka.PipelineStageMetrics;
import com.seshat.kafka.PipelineStageMetrics.PipelineMetricsSnapshot;
import org.springframework.http.CacheControl;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequestMapping(
        value = "/api/system",
        produces = MediaType.APPLICATION_JSON_VALUE
)
public class PipelineMetricsController {

    private final PipelineStageMetrics metrics;

    public PipelineMetricsController(PipelineStageMetrics metrics) {
        this.metrics = metrics;
    }

    @GetMapping("/pipeline-metrics")
    public ResponseEntity<PipelineMetricsSnapshot> pipelineMetrics() {
        return ResponseEntity.ok()
                .cacheControl(CacheControl.noStore())
                .body(metrics.snapshot());
    }
}
