package com.seshat.ingestion.controller;

import com.seshat.ingestion.dto.LogBatchRequest;
import com.seshat.ingestion.dto.LogBatchResponse;
import com.seshat.ingestion.service.KafkaLogBatchIngestionService;
import jakarta.validation.Valid;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequestMapping("/api/logs/batches")
public class LogBatchController {

    private final KafkaLogBatchIngestionService ingestionService;

    public LogBatchController(KafkaLogBatchIngestionService ingestionService) {
        this.ingestionService = ingestionService;
    }

    @PostMapping(
            consumes = MediaType.APPLICATION_JSON_VALUE,
            produces = MediaType.APPLICATION_JSON_VALUE
    )
    public ResponseEntity<LogBatchResponse> receive(
            @Valid @RequestBody LogBatchRequest request
    ) {
        int acceptedCount = ingestionService.ingest(request);

        return ResponseEntity.status(HttpStatus.ACCEPTED)
                .body(new LogBatchResponse(acceptedCount));
    }
}
