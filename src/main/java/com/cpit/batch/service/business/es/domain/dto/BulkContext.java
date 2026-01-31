package com.cpit.batch.service.business.es.domain.dto;

import java.util.Optional;

/**
 * bulk ingester context
 */
public record BulkContext(Long lastDbId, Long taskId) {

    public Optional<Long> taskIdOpt() {
        return Optional.ofNullable(taskId);
    }

    public BulkContext(Long lastDbId) {
        this(lastDbId, null);
    }
}
