package com.cpit.batch.service.business.es.processor;

import lombok.Data;

import java.util.concurrent.atomic.LongAdder;

/**
 * 同步统计信息
 * @author huangshihao
 */
@Data
public class SyncStats {

    // 成功数
    private final LongAdder successCount = new LongAdder();
    // 失败数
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
