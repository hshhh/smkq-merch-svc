package com.cpit.batch.service.business.es.service;

import cn.hutool.core.collection.CollectionUtil;
import cn.hutool.core.util.StrUtil;
import co.elastic.clients.elasticsearch.ElasticsearchClient;
import co.elastic.clients.elasticsearch._helpers.bulk.BulkIngester;
import co.elastic.clients.elasticsearch.core.bulk.BulkOperation;
import com.cpit.batch.service.business.es.data.MerchantInfo;
import com.cpit.batch.service.business.es.domain.dto.BulkContext;
import com.cpit.batch.service.business.es.domain.dto.MerchantFailDTO;
import com.cpit.batch.service.business.es.domain.enumeration.SyncRetryStatusEnum;
import com.cpit.batch.service.business.es.entity.MerchSyncFailedDoc;
import com.cpit.batch.service.business.es.entity.MerchantShort;
import com.cpit.batch.service.business.es.processor.EsBulkProcessor;
import com.cpit.batch.service.business.es.mapper.MerchSyncFailedDocRepository;
import jakarta.annotation.PostConstruct;
import jakarta.annotation.PreDestroy;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;

import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.List;
import java.util.stream.Collectors;

@Service
@Slf4j
public class RetryService {

    @Autowired
    private ElasticsearchClient elasticsearchClient;

    @Autowired
    private MerchSyncFailedDocRepository merchSyncFailedDocRepository;

    // 内部实例
    private BulkIngester<BulkContext> retryBulkProcessor;

    // 最大重试次数
    @Value("${es.merchant.retry.max-attempts:5}")
    private Integer maxAttempts;

    @Value("${es.merchant.retry.init-delay:5}")
    private Integer initDelaySeconds;

    @Value("${es.merchant.retry.backoff-multiplier:2}")
    private Integer backoffMultiplier;

    @Value("${es.merchant.retry.max-delay:2}")
    private Integer maxDelaySeconds;

    @Value("${es.merchant.retry.query-batch-size:10000}")
    private Integer queryBatchSize;

    private volatile boolean isRunning = true;

    @PostConstruct
    public void init() {
        this.retryBulkProcessor = EsBulkProcessor.createBulkProcessor(elasticsearchClient,
                this::enqueueList, this::deleteBatchFailDefaultIndexName);
        log.info("[RetryService] initialized with maxAttempts = {}, initialDelay = {}s, backoffMultiplier={}, maxDelay={}s",
                maxAttempts, initDelaySeconds, backoffMultiplier, maxDelaySeconds);
    }

    @Transactional
    public void enqueueList(List<String> docIdList, String err) {
        enqueueRetryList(docIdList, err, MerchantInfo.ALIAS_INDEX_NAME);
    }


    /**
     * 入队重试列表
     * @param merchNoList 商户号列表
     * @param err 错误信息
     * @param targetIndexName 目标索引名称
     */
    @Transactional(propagation = Propagation.REQUIRES_NEW, rollbackFor = Exception.class)
    public void enqueueRetryList(List<String> merchNoList, String err, String targetIndexName) {
        // 校验商户号列表是否为空
        if (CollectionUtil.isEmpty(merchNoList)) {
            log.info("No merchants to enqueue in batch, so skip.");
            return;
        }

        // 处理成功数和略过数统计
        int processedCount = 0;
        int skippedCount = 0;
        // 当前时间
        LocalDateTime now = LocalDateTime.now();

        int batchSize = 3000;
        int totalBatch = (int) Math.ceil((double) merchNoList.size() / batchSize);

        // 分批次处理
        for (int i = 0; i < totalBatch; i++) {
            // 计算当前批次的索引范围
            int fromIndex = i * batchSize;
            int toIndex = Math.min((i + 1) * batchSize, merchNoList.size());

            // 截取当前批次的商户号列表
            List<String> pendMerchNoList = merchNoList.subList(fromIndex, toIndex);
            List<MerchSyncFailedDoc> toSaveFailList = new ArrayList<>();

            // 返回的merch_no列表不为空
            List<MerchSyncFailedDoc> records = this.merchSyncFailedDocRepository.selectByMerchNosAndIndexName(pendMerchNoList, targetIndexName);

            // 遍历记录，更新重试次数和下一次重试时间
            for (MerchSyncFailedDoc record : records) {
                // 跳过空记录
                if (record == null || StrUtil.isBlank(record.getMerchNo())) {
                    continue;
                }
                // 重试次数计算，新增记录时为1，否则累加
                int attempts = record.getId() != null ? record.getAttempts() + 1 : 1;

                if (attempts > maxAttempts) {

                    log.debug("Max attempts ({}) exceeded for merchNo {}. Document will be permanently recorded in database!",
                            maxAttempts, record.getMerchNo());

                    // 略过数统计
                    skippedCount++;

                    // 超过最大重试次数，标记为死信
                    if (record.getId() != null) {
                        record.setRetryStatus(SyncRetryStatusEnum.DEAD.getCode());
                        toSaveFailList.add(record);
                    }
                    continue;
                }

                // 已处理数统计
                processedCount++;

                // 指数退避，计算下次重试时间
                long delaySeconds = Math.min(initDelaySeconds * (long) Math.pow(backoffMultiplier, attempts - 1), maxDelaySeconds);
                LocalDateTime nextRetryTime = now.plusSeconds(delaySeconds);

                // 重试状态默认为 待重试
                int retryStatus = SyncRetryStatusEnum.PENDING.getCode();
                // 新增记录时，设置重试次数和错误信息
                if (record.getId() == null) {
                    // 默认有商户号，无需设置
                    record.setAttempts(attempts);
                    record.setErrorMessage(err);
                    record.setLastUpdated(LocalDateTime.now());
                    record.setNextRetryTime(nextRetryTime);
                    // 只在新增的时候指定
                    record.setIndexName(targetIndexName);
                } else {
                    // 更新重试次数和下一次重试时间
                    record.setAttempts(attempts);
                    record.setLastUpdated(LocalDateTime.now());
                    record.setNextRetryTime(nextRetryTime);
                }
                // 设置重试状态
                record.setRetryStatus(retryStatus);
                // 新增或更新记录
                toSaveFailList.add(record);
            }
            // 批量保存或更新记录
            if (CollectionUtil.isNotEmpty(toSaveFailList)) {
                this.merchSyncFailedDocRepository.saveBatch(toSaveFailList);
            }
        }

        // 打印重试记录信息
        log.info("Merchant's size {} recorded for retry, {} merchNos have max attempts skipped", processedCount, skippedCount);
    }




    //@Scheduled(fixedRateString = "${retry.check-interval:30000}")
    public void retryFailedMerch() {
        if (isRunning) {
            log.info("[RetryService] Retry fail merch whose index name is merchant_info started...");
            retryFailedMerchant(null, MerchantInfo.ALIAS_INDEX_NAME);
            log.info("[RetryService] Retry fail merch whose index name is merchant_info end...");
        }
    }

    public void retryFailedMerchant(BulkIngester<BulkContext> processor, String indexName) {
        // 优先使用传入的 processor
        if (processor == null) {
            processor = this.retryBulkProcessor;
        }
        try {
            LocalDateTime now = LocalDateTime.now();

            Long lastId = Long.MAX_VALUE;
            int totalProcessed = 0;
            int batchCount = 0;
            while (true) {

                List<MerchantFailDTO> batchRecords = this.merchSyncFailedDocRepository
                        .findRetryMerchantByIndexName(lastId, queryBatchSize, indexName);

                if (CollectionUtil.isEmpty(batchRecords)) {
                    break;
                }

                batchCount++;

                log.debug("Processing retry batch {}. Records in batch: {}", batchCount, batchRecords.size());

                lastId = batchRecords.get(batchRecords.size() - 1).getFailId();

                List<MerchantFailDTO> needRetryRecords = new ArrayList<>();
                for (MerchantFailDTO record : batchRecords) {
                    LocalDateTime nextRetryTime = record.getNextRetryTime();
                    log.debug("nextRetryTime = {}", nextRetryTime);
                    // 下次重试时间早于或等于现在
                    if (nextRetryTime != null && !nextRetryTime.isAfter(now)) {
                        needRetryRecords.add(record);
                    }
                }

                for (MerchantFailDTO failMerchant : needRetryRecords) {
                    String targetIndexName = failMerchant.getIndexName();

                    if (StrUtil.isBlank(targetIndexName)) {
                        targetIndexName = MerchantInfo.ALIAS_INDEX_NAME;
                    }

                    String finalTargetIndexName = targetIndexName;
                    BulkOperation bulkOperation =  BulkOperation.of(op -> op
                            .index(idx -> idx
                                    .index(finalTargetIndexName)
                                    .id(failMerchant.getMerchNo())
                                    .document(failMerchant.buildMapWithoutId())
                            )
                    );
                    processor.add(bulkOperation);
                }

                totalProcessed += needRetryRecords.size();
            }

            log.info("Processed retry batches {}, total: {}", batchCount, totalProcessed);

        } catch (Exception e) {
            log.error("失败商户重试没有成功...", e);
        } finally {
            try {
                processor.flush();
            } catch (Exception e) {
                log.error("Failed to flush bulk processor after retry processing", e);
            }
        }
    }


    public void addToBulkProcessor(List<MerchantShort> merchList, boolean isFlushNow) {
        if (CollectionUtil.isEmpty(merchList)) {
            return;
        }
        try {
            // this.restHighLevelClient
            for (MerchantShort merch : merchList) {
               BulkOperation bulkOperation =  BulkOperation.of(op -> op
                        .index(idx -> idx
                                .index(MerchantInfo.ALIAS_INDEX_NAME)
                                .id(merch.getMerchNo())
                                .document(merch.buildMapWithoutId())
                        )
                );
                this.retryBulkProcessor.add(bulkOperation);
            }
            // 加入后立即刷新
            if (isFlushNow) {
                this.retryBulkProcessor.flush();
            }
        } catch (Exception e) {
            log.error("add to bulk processor failed, merchList size = {}", merchList.size(), e);
            // 入队处理
            this.enqueueList(merchList.stream().map(MerchantShort::getMerchNo).collect(Collectors.toList()), "add to bulk processor failed");
        }
    }



    @Transactional(propagation = Propagation.REQUIRES_NEW, rollbackFor = Exception.class)
    public void deleteBatchFail(List<String> merchNos, String indexName) {
        if (merchNos == null || merchNos.isEmpty()) {
            log.info("No merchant, so ignore....");
            return;
        }

        final int batchSize = 5000;
        final int totalBatch = (int) Math.ceil((double) merchNos.size() / batchSize);

        for (int i = 0; i < totalBatch; i++) {
            int fromIndex = i * batchSize;
            int toIndex = Math.min((i + 1) * batchSize, merchNos.size());
            List<String> deleteBatch = merchNos.subList(fromIndex, toIndex);

            if (CollectionUtil.isNotEmpty(deleteBatch)) {
                this.merchSyncFailedDocRepository.deleteBatchByIndexName(deleteBatch, indexName);
                log.debug("[Retry Service] Deleted batch {}/{} of {} records", i + 1, totalBatch, deleteBatch.size());
            }
        }
        log.info("[Retry Service] Successfully deleted {} retry records in batch ({} batches)", merchNos.size(), totalBatch);
    }


    /**
     * 删除默认为别名的失败记录
     *
     * @param merchNos 商户号集合
     */
    @Transactional
    public void deleteBatchFailDefaultIndexName(List<String> merchNos) {
        this.deleteBatchFail(merchNos, MerchantInfo.ALIAS_INDEX_NAME);
    }





    /**
     * 恢复重试服务
     */
    public void restore() {
        log.info("恢复重试服务.....");
        this.isRunning = true;
    }

    /**
     * 暂停重试服务
     */
    public void pause() {
        log.info("暂停重试服务......");
        this.isRunning = false;
    }


    @PreDestroy
    public void shutdown() {
        // 应用关闭时刷新批量处理器
        try {
            log.info("停止重试服务...");
            this.isRunning = false;
            retryBulkProcessor.flush();
            retryBulkProcessor.close();
            log.info("Flushed bulk processor during shutdown");
        } catch (Exception e) {
            log.error("Failed to flush bulk processor during shutdown", e);
        }
        log.info("RetryService shutdown completed");
    }
}
