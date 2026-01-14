package com.cpit.batch.service.business.es.processor;

import lombok.Data;

import java.util.concurrent.atomic.LongAdder;

@Data
public class SyncStats {

    private final LongAdder successCount = new LongAdder();
    private final LongAdder failCount = new LongAdder();

    public void addSuccess(long countAdd) {
        successCount.add(countAdd);
    }

    public void addFailed(long count) {
        failCount.add(count);
    }

    public long getSuccessTotal() {
        return successCount.sum();
    }

    public long getFailTotal() {
        return failCount.sum();
    }
}
