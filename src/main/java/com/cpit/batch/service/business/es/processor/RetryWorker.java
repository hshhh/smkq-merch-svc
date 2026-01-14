package com.cpit.batch.service.business.es.processor;


import cn.hutool.core.collection.CollectionUtil;
import com.cpit.batch.service.business.es.domain.dto.BulkResultContext;
import com.cpit.batch.service.business.es.domain.dto.FailedItem;
import com.cpit.batch.service.business.es.domain.enumeration.SyncRetryStatusEnum;
import com.cpit.batch.service.business.es.service.MerchDataService;
import com.cpit.batch.service.business.es.service.RetryService;
import lombok.extern.slf4j.Slf4j;
import org.elasticsearch.action.bulk.BulkProcessor;

import java.util.List;
import java.util.stream.Collectors;

@Slf4j
public class RetryWorker implements Runnable {

    // 任务id
    private final Long taskId;

    // 目标索引
    private final String targetIndexName;

    // 重试服务
    private final RetryService retryService;

    // 商户数据服务
    private final MerchDataService merchDataService;

    // 上下文
    private final TaskStatusContext context;

    // 批量处理器
    private final BulkProcessor processor;

    // 是否运行
    private volatile boolean isRunning = true;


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

        processor = bulkProcessorFactory.getOrCreateProcessor(taskId, 999, this::handleBatchResult);
    }

    /**
     *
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

            if (context.isAllMainWorkersDone()) {
                Long existCount = this.merchDataService.queryRetryCount(targetIndexName,
                        SyncRetryStatusEnum.PENDING.getCode());
                if (existCount == 0L) {
                    log.info(">>> [EXIT] 所有分区已完成且重试表清空，重试使命完成，准备关闭。");
                    break;
                }
            }

            pendingCount = this.merchDataService.queryRetryCount(targetIndexName, SyncRetryStatusEnum.PENDING.getCode());

            try {
                long sleepTime;
                if (pendingCount > 0) {
                    sleepTime = 500L;
                } else {
                    sleepTime = context.isAllMainWorkersDone() ? 10000L : 5000L;
                }
                // 在循环调用，可能处于忙等待
                Thread.sleep(sleepTime);
            } catch (InterruptedException e) {
                log.error("重试线程被中断", e);
                Thread.currentThread().interrupt();
                break;
            }
        }
    }


    /**
     * 处理成功的，从失败表里删除
     *
     * @param context
     */
    private void handleBatchResult(BulkResultContext context) {
        if (context == null) {
            log.info("没有上下文... 忽略");
            return;
        }
        List<FailedItem> failedItems = context.getFailedItems();
        if (CollectionUtil.isNotEmpty(failedItems)) {
            List<String> merchNoList = failedItems.stream().map(FailedItem::getMerchNo).collect(Collectors.toList());
            this.retryService.enqueueRetryList(merchNoList, context.getGlobalErrorMessage(), targetIndexName);
            log.info("[retryWork] taskId = {} , {} merchNos retry failed", taskId, failedItems.size());
        }

        List<String> successMerchNos = context.getSuccessNos();
        // 根据索引和商户号批量删除或者更改状态
        if (CollectionUtil.isNotEmpty(successMerchNos)) {
            log.info("[retryWork] taskId = {} , {} merchNos retry success", taskId, successMerchNos.size());
            this.retryService.deleteBatchFail(successMerchNos, targetIndexName);
        }
    }


    public void stop() {
        this.isRunning = false;
    }
}
