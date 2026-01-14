package com.cpit.batch.service.business.es.processor;

import cn.hutool.core.collection.CollectionUtil;
import com.cpit.batch.service.business.es.callback.BulkBatchCallback;
import com.cpit.batch.service.business.es.domain.dto.BulkResultContext;
import com.cpit.batch.service.business.es.domain.dto.FailedItem;
import com.cpit.batch.service.business.es.entity.MerchantShort;
import com.cpit.batch.service.business.es.service.MerchDataService;
import com.cpit.batch.service.business.es.service.RetryService;
import com.google.common.util.concurrent.RateLimiter;
import lombok.extern.slf4j.Slf4j;
import org.elasticsearch.action.bulk.BulkProcessor;
import org.elasticsearch.action.index.IndexRequest;
import org.springframework.util.StopWatch;

import java.util.List;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;

@Slf4j
public class PartitionWorker implements Runnable {
    private final long taskId;
    private final int partitionId;
    private final int totalPartitions;
    private final String targetIndexName;
    private final MerchDataService merchDataService;
    private final RetryService retryService;
    private final BulkProcessor processor;
    private final Semaphore semaphore;
    private final RateLimiter rateLimiter;
    private final TaskStatusContext context;
    private int chunkSize = 10000;
    private final SyncStats stats = new SyncStats();

    private volatile boolean running = true;

    public PartitionWorker(long taskId, int partitionId, int totalPartitions, int chunkSize, String targetIndexName, BulkProcessorFactory factory, MerchDataService merchDataService, RetryService rs, TaskStatusContext context, BulkBatchCallback callback) {
        this.taskId = taskId;
        this.partitionId = partitionId;
        this.totalPartitions = totalPartitions;
        this.chunkSize = chunkSize;
        this.targetIndexName = targetIndexName;
        this.merchDataService = merchDataService;
        this.retryService = rs;
        this.semaphore = factory.getGlobalPermits();
        this.rateLimiter = factory.getGlobalRateLimiter();
        this.context = context;
        BulkBatchCallback mainCallback = this::handleBatchResult;
        // 优先使用传入的callBack
        if (callback != null) {
            mainCallback = callback;
        }
        this.processor = factory.getOrCreateProcessor(taskId, partitionId, mainCallback);
    }

    @Override
    public void run() {
        StopWatch stopWatch = new StopWatch("hash分区同步耗时测试-分区" + partitionId);
        // 获取断点
        long lastProcessedId = this.merchDataService.queryLastId(taskId, partitionId);
        log.info("taskId = {}, 分区 {} 启动，从 ID {} 开始同步", taskId, partitionId, lastProcessedId);
        try {
            while (running) {
                stopWatch.start("从数据库查询 lastProcessedId = " + lastProcessedId);
                List<MerchantShort> batch = fetchNextBatch(partitionId, lastProcessedId);

                if (batch == null || batch.isEmpty()) {
                    break;
                }
                stopWatch.stop();
                stopWatch.start("写入bulk处理器 lastProcessedId = " + lastProcessedId);
                rateLimiter.acquire(batch.size());
                for (MerchantShort m : batch) {
                    try {
                        semaphore.acquire();
                    } catch (InterruptedException e) {
                        log.error("获取信号量失败：", e);
                    }
//                    MerchantInfo merchantInfo = BeanUtil.copyProperties(m, MerchantInfo.class);
//                    String json = objectMapper.writeValueAsString(merchantInfo);
                    IndexRequest request = new IndexRequest(targetIndexName)
                            .id(m.getMerchNo()).source(m.buildMapWithoutId());
                    //.source(json, XContentType.JSON);
                    processor.add(request);
                }
                lastProcessedId = batch.get(batch.size() - 1).getId();
                stopWatch.stop();
            }
        } catch (Exception e) {
            log.error("taskId = {}, partition {} failed, error!", taskId, partitionId, e);
            throw new RuntimeException("taskId {" + taskId + "} Partition {" + partitionId + "}  sync failed", e);
        } finally {
            try {
                processor.flush();
            } catch (Exception e) {
                log.error("taskId = {}, Partition {} BulkProcessor flush failed", taskId, partitionId, e);
            }
            context.markPartitionDone(partitionId);
            log.info("taskId = {}, Partition {} finished, waiting retry worker finished...", taskId, partitionId);
        }
        log.info("taskId:{}, hash分区向【{}】同步耗时测试-分区{}: \n {} \n 小计:\n{}",
                taskId, targetIndexName, partitionId, stopWatch.prettyPrint(), stopWatch.shortSummary());
    }


    /**
     * 获取统计信息
     *
     * @return
     */
    public SyncStats getStats() {
        return this.stats;
    }

    /**
     * 停止任务
     */
    public void stop() {
        this.running = false;
    }


    /**
     * 游标分页查询
     *
     * @param index  分区id
     * @param lastId 游标
     * @return
     */
    private List<MerchantShort> fetchNextBatch(int index, long lastId) {
        return this.merchDataService.selectByPartitionAndPage(totalPartitions, index, chunkSize, lastId);
    }

    // TODO 更新检查点
    private void handleBatchResult(BulkResultContext context) {
        if (context == null) {
            return;
        }
        Long lastId = context.getLastDbId();
        if (lastId == null) {
            log.error("任务 {} 分区 {}: 获取最后处理的ID失败", context.getTaskId(), context.getPartitionId());
            return;
        }
        List<FailedItem> failedItems = context.getFailedItems();
        if (CollectionUtil.isNotEmpty(failedItems)) {
            List<String> merchNoList = failedItems.stream().map(FailedItem::getMerchNo).collect(Collectors.toList());
            this.retryService.enqueueRetryList(merchNoList, context.getGlobalErrorMessage(), targetIndexName);
            log.info("[partitionWorker {}] taskId = {} , " + "{} merchNos process failed", partitionId, taskId, failedItems.size());
            // 失败统计
            stats.addFailed(failedItems.size());
        }
        List<String> successList = context.getSuccessNos();
        if (CollectionUtil.isNotEmpty(successList)) {
            log.debug("[partitionWorker {}] taskId = {} , " + "{} merchNos process success",
                    partitionId, taskId, successList.size());
            // 成功统计
            stats.addSuccess(successList.size());
        }
        // 进入重试表后，更新断点 Update the checkpoint with the last processed id
        this.merchDataService.updatePartitionCheckpoint(taskId, partitionId, lastId);
    }
}
