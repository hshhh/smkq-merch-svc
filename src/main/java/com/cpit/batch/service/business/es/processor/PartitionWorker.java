package com.cpit.batch.service.business.es.processor;

import cn.hutool.core.collection.CollectionUtil;
import co.elastic.clients.elasticsearch._helpers.bulk.BulkIngester;
import co.elastic.clients.elasticsearch.core.bulk.BulkOperation;
import com.cpit.batch.service.business.es.callback.BulkBatchCallback;
import com.cpit.batch.service.business.es.domain.dto.BulkContext;
import com.cpit.batch.service.business.es.domain.dto.BulkResultContext;
import com.cpit.batch.service.business.es.domain.dto.FailedItem;
import com.cpit.batch.service.business.es.entity.MerchantShort;
import com.cpit.batch.service.business.es.service.MerchDataService;
import com.cpit.batch.service.business.es.service.RetryService;
import com.google.common.util.concurrent.RateLimiter;
import lombok.Getter;
import lombok.extern.slf4j.Slf4j;
import org.springframework.util.StopWatch;

import java.util.List;
import java.util.concurrent.Semaphore;
import java.util.stream.Collectors;

/**
 * 分区 worker 负责处理一个特定的分区数据
 * @author huangshihao
 */
@Slf4j
public class PartitionWorker implements Runnable {

    // 任务 id
    private final long taskId;

    // 分区 id
    private final int partitionId;

    // 总分区数
    private final int totalPartitions;

    // 目标索引名
    private final String targetIndexName;

    // 商户数据服务
    private final MerchDataService merchDataService;

    // 重试服务
    private final RetryService retryService;

    // 批量处理器
    private final BulkIngester<BulkContext> processor;

    // 信号量
    private final Semaphore semaphore;

    // 速率限制器
    private final RateLimiter rateLimiter;

    // 任务状态上下文
    private final TaskStatusContext context;

    // 批量处理大小
    private int chunkSize = 10000;

    /**
     * -- GETTER --
     *  获取统计信息
     *
     * @return
     */
    // 同步统计信息
    @Getter
    private final SyncStats stats = new SyncStats();

    // 可见性，用于线程是否继续运行, volatile 关键字确保在多线程环境下，
    // running 的值对所有线程都是可见的。
    private volatile boolean running = true;

    /**
     * 分区 worker 构造函数
     * @param taskId            任务 id
     * @param partitionId       分区 id
     * @param totalPartitions   总分区数
     * @param chunkSize         批量处理大小
     * @param targetIndexName   目标索引名
     * @param factory           批量处理器工厂
     * @param merchDataService  商户数据服务
     * @param rs                重试服务
     * @param context           任务全局状态上下文
     * @param callback          批量处理回调
     */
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
        // 如果传入了回调，优先使用传入的回调
        if (callback != null) {
            mainCallback = callback;
        }
        // 创建批量处理器, 并注册回调
        this.processor = factory.getOrCreateProcessor(partitionId, mainCallback);
    }

    /**
     * 分区 worker 运行方法
     */
    @Override
    public void run() {
        // Start StopWatch
        StopWatch stopWatch = new StopWatch("hash分区同步耗时测试-分区" + partitionId);

        // 获取断点
        long lastProcessedId = this.merchDataService.queryLastId(taskId, partitionId);

        log.info("taskId = {}, 分区 {} 启动，从 ID {} 开始同步", taskId, partitionId, lastProcessedId);

        try {
            while (running) {
                stopWatch.start("从数据库查询 lastProcessedId = " + lastProcessedId);

                // 查询下一个批次数据
                List<MerchantShort> batch = fetchNextBatch(partitionId, lastProcessedId);

                // 如果批次为空，跳出循环
                if (batch == null || batch.isEmpty()) {
                    break;
                }

                stopWatch.stop();
                stopWatch.start("写入bulk处理器 lastProcessedId = " + lastProcessedId);

                // 速率控制，确保不超过最大处理速率
                rateLimiter.acquire(batch.size());

                // 构建索引请求并添加到批量处理器
                for (MerchantShort m : batch) {
                    // 信号量控制，确保不超过最大并发请求数
                    try {
                        semaphore.acquire();
                    } catch (InterruptedException e) {
                        log.error("获取信号量失败：", e);
                    }
                    // 设置上下文并构建索引请求最后添加到批量处理器
                    BulkContext bulkContext = new BulkContext(m.getId(), taskId);
                    BulkOperation bulkOperation = BulkOperation.of(op -> op
                            .index(idx -> idx
                                    .index(targetIndexName)
                                    .id(m.getMerchNo())
                                    .document(m.buildMapWithoutId())
                            )
                    );
                    processor.add(bulkOperation, bulkContext);
                }
                // 更新最后处理的 ID
                lastProcessedId = batch.getLast().getId();

                // Stop StopWatch
                stopWatch.stop();
            }
        } catch (Exception e) {
            // 处理异常，记录日志并抛出运行时异常
            log.error("taskId = {}, partition {} failed, error!", taskId, partitionId, e);
            throw new RuntimeException("taskId {" + taskId + "} Partition {" + partitionId + "}  sync failed", e);
        } finally {
            // 强制清空管道，确保所有请求都被处理
            try {
                processor.flush();
            } catch (Exception e) {
                log.error("taskId = {}, Partition {} BulkProcessor flush failed", taskId, partitionId, e);
            }

            // 标记当前分区为完成
            context.markPartitionDone(partitionId);

            log.info("taskId = {}, Partition {} finished, waiting retry worker finished...", taskId, partitionId);
        }

        // 打印耗时统计信息
        log.info("taskId:{}, hash分区向【{}】同步耗时测试-分区{}: \n {} \n 小计:\n{}",
                taskId, targetIndexName, partitionId,
                stopWatch.prettyPrint(), stopWatch.shortSummary());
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

    /**
     * 更新检查点
     *
     * @param context 批量处理上下文，包含任务ID、分区ID、最后处理的数据库ID、成功和失败列表等信息
     */
    private void handleBatchResult(BulkResultContext context) {
        if (context == null) {
            return;
        }
        // 从上下文获取任务id和断点id
        log.info("taskId = {}, lastDbId = {}, success num = {}, fail num = {}",
                context.getTaskId(), context.getLastDbId(), context.getSuccessNos().size(),
                context.getFailedItems().size());

        Long lastId = context.getLastDbId();
        if (lastId == null) {
            log.error("任务 {} 分区 {}: 获取最后处理的ID失败", context.getTaskId(), context.getPartitionId());
            return;
        }
        List<FailedItem> failedItems = context.getFailedItems();

        if (CollectionUtil.isNotEmpty(failedItems)) {
            // 失败的商户号列表进入重试表
            List<String> merchNoList = failedItems.stream().map(FailedItem::getMerchNo).collect(Collectors.toList());
            this.retryService.enqueueRetryList(merchNoList, context.getGlobalErrorMessage(), targetIndexName);

            log.info("[partitionWorker {}] taskId = {} , " + "{} merchNos process failed",
                    partitionId, context.getTaskId(), failedItems.size());

            // 失败统计
            stats.addFailed(failedItems.size());
        }
        List<String> successList = context.getSuccessNos();
        if (CollectionUtil.isNotEmpty(successList)) {
            log.debug("[partitionWorker {}] taskId = {} , " + "{} merchNos process success",
                    partitionId, context.getTaskId(), successList.size());

            // 成功统计
            stats.addSuccess(successList.size());
        }

        // 进入重试表后，更新断点 Update the checkpoint with the last processed id
        this.merchDataService.updatePartitionCheckpoint(context.getTaskId(), partitionId, lastId);
    }
}
