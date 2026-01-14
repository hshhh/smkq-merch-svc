package com.cpit.batch.service.business.es.processor;

import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * 同步任务上下文
 */
public class TaskStatusContext {
    private final Map<Integer, AtomicBoolean> partitionFinishiMap = new ConcurrentHashMap<>();
    private final AtomicInteger activeCount = new AtomicInteger(0);

    public TaskStatusContext(int totalPartitions) {
        for (int i = 0; i < totalPartitions; i++) {
            partitionFinishiMap.put(i, new AtomicBoolean(false));
        }
        activeCount.set(totalPartitions);
    }

    public void markPartitionDone(int partitionId) {
        AtomicBoolean alreadyDone = partitionFinishiMap.get(partitionId);
        // 核心加固 CAS 保证每个分区的减法在生命周期内只发生一次
        if (alreadyDone != null && alreadyDone.compareAndSet(false, true)) {
            activeCount.decrementAndGet();
        }
    }

    /**
     * 分区work是否全都完成
     * @return
     */
    public boolean isAllMainWorkersDone() {
        return activeCount.get() <= 0;
    }

}
