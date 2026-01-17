package com.cpit.batch.service.business.es.processor;


import cn.hutool.core.collection.CollectionUtil;
import co.elastic.clients.elasticsearch._helpers.bulk.BulkIngester;
import com.cpit.batch.service.business.es.domain.dto.BulkContext;
import com.cpit.batch.service.business.es.domain.dto.BulkResultContext;
import com.cpit.batch.service.business.es.domain.dto.FailedItem;
import com.cpit.batch.service.business.es.domain.enumeration.SyncRetryStatusEnum;
import com.cpit.batch.service.business.es.service.MerchDataService;
import com.cpit.batch.service.business.es.service.RetryService;
import lombok.extern.slf4j.Slf4j;

import java.util.List;
import java.util.stream.Collectors;

/**
 * 重试 worker
 *
 * @author huangshihao
 */
@Slf4j
public class RetryWorker implements Runnable {

    // 任务 id
    private final Long taskId;

    // 目标索引
    private final String targetIndexName;

    // 重试服务
    private final RetryService retryService;

    // 商户数据服务
    private final MerchDataService merchDataService;

    // 任务状态上下文
    private final TaskStatusContext context;

    // 批量处理器
    private final BulkIngester<BulkContext> processor;

    // 是否运行, 可见性保障，volatile 关键字确保在多线程环境下，isRunning 的值对所有线程都是可见的。
    private volatile boolean isRunning = true;

    /**
     * 重试 worker 构造函数
     *
     * @param taskId               任务 id
     * @param targetIndexName      目标索引名
     * @param retryService         重试服务
     * @param merchDataService     商户数据服务
     * @param context              任务全局状态上下文
     * @param bulkProcessorFactory 批量处理器工厂
     */
    public RetryWorker(Long taskId, String targetIndexName,
                       RetryService retryService,
                       MerchDataService merchDataService,
                       TaskStatusContext context,
                       BulkProcessorFactory bulkProcessorFactory) {

        this.taskId = taskId;
        this.targetIndexName = targetIndexName;
        this.merchDataService = merchDataService;
        this.retryService = retryService;
        this.context = context;

        // 创建批量处理器 分区id为999, 处理回调为 handleBatchResult
        processor = bulkProcessorFactory.getOrCreateProcessor(taskId, 999, this::handleBatchResult);
    }

    /**
     * 重试 worker 运行方法
     */
    @Override
    public void run() {
        while (isRunning) {
            // 获取排队的记录
            Long pendingCount = this.merchDataService.queryRetryCount(targetIndexName, SyncRetryStatusEnum.PENDING.getCode());

            // 重试逻辑,调用 retryService的重试方法
            if (pendingCount > 0) {
                log.info("[retryWork] taskId = {}, retry merchNos size {}", taskId, pendingCount);
                this.retryService.retryFailedMerchant(this.processor, targetIndexName);
            }

            // 检查是否所有主 worker 都完成
            if (context.isAllMainWorkersDone()) {
                // 检查重试表是否为空
                Long existCount = this.merchDataService.queryRetryCount(targetIndexName,
                        SyncRetryStatusEnum.PENDING.getCode());
                // 如果重试表为空，结束重试worker
                if (existCount == 0L) {
                    log.info("[retryWork] taskId = {} >>> [EXIT] 所有分区已完成且重试表清空，重试使命完成，准备关闭。", taskId);
                    break;
                }
            }

            // 检查重试表是否为空
            pendingCount = this.merchDataService.queryRetryCount(targetIndexName, SyncRetryStatusEnum.PENDING.getCode());

            // 如果重试表不为空，等待 500ms, 否则等待 10s
            try {
                long sleepTime;
                if (pendingCount > 0) {
                    sleepTime = 500L;
                } else {
                    sleepTime = context.isAllMainWorkersDone() ? 10000L : 5000L;
                }
                // 在循环调用，可能处于忙等待状态
                log.info("[retryWork] taskId = {} 重试表中还有 {} 条记录，等待 {}ms 后重试...", taskId, pendingCount, sleepTime);
                Thread.sleep(sleepTime);
            } catch (InterruptedException e) {
                // 捕获中断异常，记录日志并中断线程
                log.error("[retryWork] taskId = {} 重试线程被中断!", taskId, e);
                Thread.currentThread().interrupt();
                break;
            }
        }
    }


    /**
     * 处理成功的，从失败表里删除
     *
     * @param context 批量处理结果上下文
     */
    private void handleBatchResult(BulkResultContext context) {

        // 上下文为空，忽略
        if (context == null) {
            log.info("[retryWork] taskId = {}, 上下文为空... 忽略", taskId);
            return;
        }

        // 失败列表如果不为空，重新进入重试表
        List<FailedItem> failedItems = context.getFailedItems();
        if (CollectionUtil.isNotEmpty(failedItems)) {
            // 从失败列表中提取商户号
            List<String> merchNoList = failedItems.stream().map(FailedItem::getMerchNo).collect(Collectors.toList());
            this.retryService.enqueueRetryList(merchNoList, context.getGlobalErrorMessage(), targetIndexName);

            log.info("[retryWork] taskId = {} , {} merchNos retry failed", taskId, failedItems.size());
        }

        // 成功列表如果不为空，从失败表中删除
        List<String> successMerchNos = context.getSuccessNos();
        if (CollectionUtil.isNotEmpty(successMerchNos)) {
            // 失败表中删除
            this.retryService.deleteBatchFail(successMerchNos, targetIndexName);

            log.info("[retryWork] taskId = {} , {} merchNos retry success", taskId, successMerchNos.size());
        }
    }


    /**
     * 停止重试 worker
     */
    public void stop() {
        this.isRunning = false;
    }

}
