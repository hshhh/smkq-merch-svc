package com.cpit.batch.service.business.es.processor;

import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * 同步任务上下文
 *
 * @author huangshihao
 */
public class TaskStatusContext {
    // 分区是否完成
    private final Map<Integer, AtomicBoolean> partitionFinishiMap = new ConcurrentHashMap<>();
    // 活跃分区数
    private final AtomicInteger activeCount = new AtomicInteger(0);

    /**
     * 初始化分区上下文
     * @param totalPartitions 总分区数
     */
    public TaskStatusContext(int totalPartitions) {
        for (int i = 0; i < totalPartitions; i++) {
            partitionFinishiMap.put(i, new AtomicBoolean(false));
        }
        activeCount.set(totalPartitions);
    }

    /**
     * 标记分区完成
     * 有且仅当分区未完成时，才会将其标记为完成，不会重复标记
     * @param partitionId 分区 id
     */
    public void markPartitionDone(int partitionId) {
        // 获取分区是否完成的原子布尔值
        AtomicBoolean alreadyDone = partitionFinishiMap.get(partitionId);
        // 原子化操作，核心加固 CAS 保证每个分区的减法在生命周期内只发生一次
        if (alreadyDone != null && alreadyDone.compareAndSet(false, true)) {
            activeCount.decrementAndGet();
        }
    }

    /**
     * 分区 work 是否全都完成
     * @return 布尔值
     */
    public boolean isAllMainWorkersDone() {
        // 活跃分区数小于等于 0 时，所有分区 work 都完成
        return activeCount.get() <= 0;
    }

}
