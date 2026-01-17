package com.cpit.batch.service.business.es.service;

import cn.hutool.core.collection.CollectionUtil;
import cn.hutool.core.util.StrUtil;

import com.cpit.batch.service.business.es.entity.MerchSyncTask;
import com.cpit.batch.service.business.es.config.MerchantSyncProperties;
import com.cpit.batch.service.business.es.processor.BulkProcessorFactory;
import com.cpit.batch.service.business.es.processor.PartitionWorker;
import com.cpit.batch.service.business.es.processor.RetryWorker;
import com.cpit.batch.service.business.es.processor.TaskStatusContext;
import jakarta.annotation.PreDestroy;
import lombok.extern.slf4j.Slf4j;
import org.apache.commons.lang3.exception.ExceptionUtils;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.scheduling.concurrent.ThreadPoolTaskExecutor;
import org.springframework.stereotype.Service;

import java.time.Duration;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.Future;

/**
 * 同步管理服务
 * @author huangshihao
 */
@Service
@Slf4j
public class SyncManagerService {

    @Autowired
    private MerchantSyncProperties syncProps;

    @Autowired
    private MerchDataService merchDataService;

    @Autowired
    private BulkProcessorFactory bulkProcessorFactory;

    @Autowired
    private RetryService retryService;

    @Qualifier("esTaskExecutor")
    @Autowired
    private ThreadPoolTaskExecutor taskExecutor;

    private final List<PartitionWorker> workers = new ArrayList<>();

    private RetryWorker curRetryWorker;

    public boolean startSync(String indexName, LocalDate merchDataDate) {
        log.info("---------Starting data synchronization with {} partitions---------", syncProps.getTotalPartitions());

        // 获取同步总数
        Long totalRecords = this.merchDataService.queryMerchInfoTotal();

        MerchSyncTask task = new MerchSyncTask();
        // 任务名称
        task.setTaskName("merchant_full_sync_to_[" + indexName + "]");
        // 目标索引
        task.setTargetIndex(indexName);
        // 商户信息表日期
        task.setMerchDataDate(merchDataDate);
        task.setTotalRecords(totalRecords);
        task.setTotalPartitions(syncProps.getTotalPartitions());
        // 状态为进行中
        task.setTaskStatus(1);
        // 时间设置
        task.setStartTime(LocalDateTime.now());
        task.setCreateTime(LocalDateTime.now());
        task.setUpdateTime(LocalDateTime.now());

        // 保存任务并获取 taskId
        this.merchDataService.saveTask(task);
        long taskId = task.getTaskId();

        log.info("---------The sync task with ID: {}, partitions = {} started!---------",
                taskId, task.getTotalPartitions());

        // 暂停重试服务
        retryService.pause();
        // 初始化上下文
        TaskStatusContext context = new TaskStatusContext(task.getTotalPartitions());

        try {
            List<Future<?>> futures = new ArrayList<>();

            // 重试worker 先运行
            RetryWorker retryWorker = new RetryWorker(taskId,
                    indexName, retryService, merchDataService, context, bulkProcessorFactory);
            this.curRetryWorker = retryWorker;
            Future<?> retryFuture = taskExecutor.submit(retryWorker);
            futures.add(retryFuture);

            // 初始化分区worker 并运行
            for (int i = 0; i < syncProps.getTotalPartitions(); i++) {
                // 初始化同步分区表
                this.merchDataService.initPartitionIfAbsent(taskId, i, 0L);
                // 初始化分区worker, 逻辑分区，互不干扰
                PartitionWorker worker = new PartitionWorker(
                        taskId,
                        i,
                        syncProps.getTotalPartitions(),
                        syncProps.getBatchSize(),
                        indexName,
                        bulkProcessorFactory,
                        merchDataService,
                        retryService,
                        context,
                        null
                );

                workers.add(worker);
                // 加入线程池
                Future<?> future = taskExecutor.submit(worker);
                futures.add(future);
            }
            // 阻塞完成
            for (Future<?> future : futures) {
                future.get();
            }
        } catch (Exception e) {
            // 清理 workers
            stop();
            // 打印错误信息
            log.error("taskId = {} 执行出错，", taskId, e);

            // 设置异常信息
            task.setEndTime(LocalDateTime.now());
            task.setTaskStatus(3);
            task.setUpdateTime(LocalDateTime.now());
            String stackError = StrUtil.sub(ExceptionUtils.getStackTrace(e), 0, 20_000);
            task.setTaskRemark(stackError);
            // 持久化保存
            this.merchDataService.updateTask(task);
            // 返回同步结果 失败
            return false;
        } finally {
            // 恢复重试服务
            retryService.restore();
        }

        // 设置结束时间
        task.setEndTime(LocalDateTime.now());
        // 执行成功
        task.setTaskStatus(2);
        task.setUpdateTime(LocalDateTime.now());
        // 获取 分区worker 的成功汇总数
        Long successTotal = workers.stream().mapToLong(r -> r.getStats().getSuccessTotal()).sum();
        task.setSyncedRecords(successTotal);
        // 持久化保存
        this.merchDataService.updateTask(task);

        // 清理 workers
        stop();

        Duration duration = Duration.between(task.getStartTime(), task.getEndTime());
        long totalSeconds = Math.abs(duration.getSeconds());
        long minutes = totalSeconds / 60;
        long seconds = totalSeconds % 60;
        String timeStat = String.format("%s%d分钟 %d秒", "", minutes, seconds);

        log.debug("taskId: {}, start time = {}, end time = {}, cost time = {}, total = {}, processed={}", taskId,
                task.getStartTime().format(DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss")),
                task.getEndTime().format(DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss")),
                timeStat,
                task.getTotalRecords(),
                successTotal);

        log.info("---------All partition workers completed! taskId = {}, cost = {}---------", taskId, timeStat);
        // 返回结果
        return true;
    }


    public void regainTask(Long taskId) {
        MerchSyncTask task = this.merchDataService.queryOneTask(taskId);

        String indexName = task.getTargetIndex();
        Integer totalPartitions = task.getTotalPartitions();

        log.info("---------The sync task with ID: {}, partitions = {} 断点重试!---------",
                taskId, totalPartitions);

        List<Future<?>> futureList = new ArrayList<>();
        for (int i = 0; i < totalPartitions; i++) {
            this.merchDataService.initPartitionIfAbsent(taskId, i, 0L);
            PartitionWorker worker = new PartitionWorker(taskId, i,
                    totalPartitions,
                    syncProps.getBatchSize(),
                    indexName,
                    bulkProcessorFactory,
                    merchDataService,
                    retryService, null, null);
            workers.add(worker);
            Future<?> future = this.taskExecutor.submit(worker);
            futureList.add(future);
        }
        try {
            for (Future<?> future : futureList) {
                future.get();
            }
        } catch (Exception e) {
            log.error("taskId = {} 执行出错，", taskId, e);
            task.setEndTime(LocalDateTime.now());
            task.setTaskStatus(3);
            task.setUpdateTime(LocalDateTime.now());
            this.merchDataService.updateTask(task);
            stop();
            return;
        }
        task.setEndTime(LocalDateTime.now());
        task.setTaskStatus(2);
        task.setUpdateTime(LocalDateTime.now());
        Long successTotal = workers.stream().mapToLong(r -> r.getStats().getSuccessTotal()).sum();
        task.setSyncedRecords(successTotal);
        this.merchDataService.updateTask(task);
        // 清理 workers
        stop();

        // 统计信息
        Duration duration = Duration.between(task.getStartTime(), task.getEndTime());
        long totalSeconds = Math.abs(duration.getSeconds());
        long minutes = totalSeconds / 60;
        long seconds = totalSeconds % 60;
        String timeStat = String.format("%s%d分钟 %d秒", "", minutes, seconds);

        log.debug("taskId: {}, start time = {}, end time = {}, cost time = {}, total = {}, processed={}", taskId,
                task.getStartTime().format(DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss")),
                task.getEndTime().format(DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss")),
                timeStat,
                task.getTotalRecords(),
                successTotal);

        log.info("---------All partition regain workers 断点重试完成---------");
    }


    public String getStat() {
        Long successTotal = workers.stream().mapToLong(r -> r.getStats().getSuccessTotal()).sum();
        Long failTotal = workers.stream().mapToLong(r -> r.getStats().getFailTotal()).sum();
        Long totalRecords = this.merchDataService.queryMerchInfoTotal();
        Long retryCount = this.merchDataService.queryRetryTotal();
        totalRecords = Math.max(1, totalRecords);
        String progress = "";
        Long processed = successTotal + failTotal - retryCount;
        progress = ((double) processed / totalRecords) * 100 + "%";
        double rate = bulkProcessorFactory.getGlobalRateLimiter().getRate();
        int availablePermits = bulkProcessorFactory.getGlobalPermits().availablePermits();
        return "totalRecords: " + totalRecords +
                ", successTotal: " + successTotal +
                ", failTotal: " + failTotal +
                ", retryCount: " + retryCount +
                ", progress: " + progress +
                ", rate: " + rate +
                ", availablePermits: " + availablePermits
                ;
    }


    /**
     * 停止全量同步任务
     */
    public void stop() {
        log.warn("------------[SyncManagerService]停止全量同步任务开始...------------");
        // 停止所有分区执行任务
        if (CollectionUtil.isNotEmpty(workers)) {
            workers.forEach(PartitionWorker::stop);
            workers.clear();
        }
        // 停止重试 worker
        if (curRetryWorker != null) {
            curRetryWorker.stop();
        }
        log.warn("------------[SyncManagerService]停止全量同步结束!------------");
    }

    /**
     * 程序退出时，优雅关闭
     */
    @PreDestroy
    public void shutdown() {
        stop();
    }
}
