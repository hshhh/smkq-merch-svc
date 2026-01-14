package com.cpit.batch.service.business.es.service;

import cn.hutool.core.collection.CollectionUtil;
import cn.hutool.core.util.StrUtil;
import cn.hutool.json.JSONUtil;
import com.cpit.batch.service.business.es.data.MerchantInfo;
import com.cpit.batch.service.business.es.domain.dto.MerchantFailDTO;
import com.cpit.batch.service.business.es.domain.enumeration.SyncRetryStatusEnum;
import com.cpit.batch.service.business.es.entity.MerchSyncFailedDoc;
import com.cpit.batch.service.business.es.entity.MerchantShort;
import com.cpit.batch.service.business.es.processor.EsBulkProcessor;
import com.cpit.batch.service.business.es.repository.MerchSyncFailedDocRepository;
import com.cpit.batch.service.business.es.repository.MerchDataRepository;
import lombok.extern.slf4j.Slf4j;
import org.elasticsearch.action.bulk.BulkProcessor;
import org.elasticsearch.action.index.IndexRequest;
import org.elasticsearch.client.RestHighLevelClient;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.data.elasticsearch.core.ElasticsearchRestTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;

import javax.annotation.PostConstruct;
import javax.annotation.PreDestroy;
import java.time.LocalDateTime;
import java.util.*;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;

@SuppressWarnings("deprecation")
@Service
@Slf4j
public class RetryService {

    @Autowired
    private RestHighLevelClient restHighLevelClient;

    @Autowired
    private ElasticsearchRestTemplate elasticsearchRestTemplate;

    @Autowired
    private MerchDataRepository merchDataRepository;

    @Autowired
    private MerchSyncFailedDocRepository merchSyncFailedDocRepository;

    // 内部实例
    private BulkProcessor retryBulkProcessor;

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
        this.retryBulkProcessor = EsBulkProcessor.createBulkProcessor(restHighLevelClient, this::enqueueList, this::deleteBatchFailDefaultIndexName);
        log.info("RetryService initialized with maxAttempts={}, initialDelay={}s, backoffMultiplier={}, maxDelay={}s", maxAttempts, initDelaySeconds, backoffMultiplier, maxDelaySeconds);
    }

    @Transactional
    public void enqueueList(List<String> docIdList, String err) {
        enqueueList(docIdList, err, MerchantInfo.ALIAS_INDEX_NAME);
    }


    @Transactional(propagation = Propagation.REQUIRES_NEW, rollbackFor = Exception.class)
    public void enqueueRetryList(List<String> merchNoList, String err, String targetIndexName) {
        if (CollectionUtil.isEmpty(merchNoList)) {
            log.info("No merchants to enqueue in batch");
            return;
        }

        int processedCount = 0;
        int skippedCount = 0;
        LocalDateTime now = LocalDateTime.now();

        int batchSize = 3000;
        int totalBatch = (int) Math.ceil((double) merchNoList.size() / batchSize);

        // 分批次处理
        for (int i = 0; i < totalBatch; i++) {
            int fromIndex = i * batchSize;
            int toIndex = Math.min((i + 1) * batchSize, merchNoList.size());
            List<String> pendMerchNoList = merchNoList.subList(fromIndex, toIndex);
            List<MerchSyncFailedDoc> toSaveFailList = new ArrayList<>();
            // 返回的merch_no不为空
            List<MerchSyncFailedDoc> records = this.merchSyncFailedDocRepository.selectByMerchNos(pendMerchNoList);
            //System.out.println(JSONUtil.toJsonStr(records));
            for (MerchSyncFailedDoc record : records) {
                if (record == null || StrUtil.isBlank(record.getMerchNo())) {
                    continue;
                }
                int attempts = record.getId() != null ? record.getAttempts() + 1 : 1;

                if (attempts > maxAttempts) {
                    log.debug("Max attempts ({}) exceeded for merchNo {}." + " Document will be permanently recorded in database.", maxAttempts, record.getMerchNo());
                    skippedCount++;
                    if (record.getId() != null) {
                        record.setRetryStatus(SyncRetryStatusEnum.DEAD.getCode());
                        toSaveFailList.add(record);
                    }
                    continue;
                }

                processedCount++;

                // 指数退避
                long delaySeconds = Math.min(initDelaySeconds * (long) Math.pow(backoffMultiplier, attempts - 1), maxDelaySeconds);
                LocalDateTime nextRetryTime = now.plusSeconds(delaySeconds);

                // 重试状态默认为 待重试
                int retryStatus = SyncRetryStatusEnum.PENDING.getCode();
                if (record.getId() == null) {
                    //record.setMerchNo(merchNo); // 默认有商户号
                    record.setAttempts(attempts);
                    record.setErrorMessage(err);
                    record.setLastUpdated(LocalDateTime.now());
                    record.setNextRetryTime(nextRetryTime);
                    // 只在新增的时候指定
                    record.setIndexName(targetIndexName);
                } else {
                    record.setAttempts(attempts);
                    record.setLastUpdated(LocalDateTime.now());
                    record.setNextRetryTime(nextRetryTime);
                }
                record.setRetryStatus(retryStatus);
                toSaveFailList.add(record);
            }
            if (CollectionUtil.isNotEmpty(toSaveFailList)) {
                this.merchSyncFailedDocRepository.saveBatch(toSaveFailList);
            }
        }
        log.info("Merchant's size {} recorded for retry, {} merchNos have max attempts skipped", processedCount, skippedCount);
    }


    @Transactional
    public void enqueueList(List<String> docIdList, String err, String targetIndexName) {
        if (CollectionUtil.isEmpty(docIdList)) {
            log.info("No merchants to enqueue in batch");
            return;
        }

        LocalDateTime now = LocalDateTime.now();
        List<MerchSyncFailedDoc> recordsToSave = new ArrayList<>();
        int processedCount = 0;
        int skippedCount = 0;


        for (String docId : docIdList) {
            MerchSyncFailedDoc record = merchSyncFailedDocRepository.selectByMerchNo(docId);
            int attempts = record != null ? record.getAttempts() + 1 : 1;

            if (attempts > maxAttempts) {
                log.debug("Max attempts ({}) exceeded for merchNo {}." + " Document will be permanently recorded in database.", maxAttempts, docId);
                skippedCount++;
                continue;
            }
            // 指数退避
            long delaySeconds = Math.min(initDelaySeconds * (long) Math.pow(backoffMultiplier, attempts - 1), maxDelaySeconds);

            LocalDateTime nextRetryTime = now.plusSeconds(delaySeconds);

            if (record == null) {
                record = new MerchSyncFailedDoc();
                record.setMerchNo(docId);
                record.setAttempts(attempts);
                record.setErrorMessage(err);
                record.setLastUpdated(LocalDateTime.now());
                record.setNextRetryTime(nextRetryTime);
                // 只在新增的时候指定
                record.setIndexName(targetIndexName);
            } else {
                record.setAttempts(attempts);
                record.setLastUpdated(LocalDateTime.now());
                record.setNextRetryTime(nextRetryTime);
            }
            recordsToSave.add(record);
        }

        if (CollectionUtil.isEmpty(recordsToSave)) {
            log.info("No Merchant to recorded for retry");
            return;
        }

        int batchSize = 5000;
        int totalBatch = (int) Math.ceil((double) recordsToSave.size() / batchSize);

        for (int i = 0; i < totalBatch; i++) {
            int fromIndex = i * batchSize;
            int toIndex = Math.min((i + 1) * batchSize, recordsToSave.size());
            List<MerchSyncFailedDoc> saveBatch = recordsToSave.subList(fromIndex, toIndex);
            if (CollectionUtil.isNotEmpty(saveBatch)) {
                this.merchSyncFailedDocRepository.saveBatch(saveBatch);
            }
        }

        log.info("Merchant's size {} recorded for retry", recordsToSave.size());
    }

    @Transactional(rollbackFor = Exception.class)
    public void enqueue(String id, String msg) {
        try {
            MerchantShort merchant = this.merchDataRepository.selectMerchShort(id);
            if (merchant == null) {
                log.info("没有查询到商户信息忽略，merchNo = {}", id);
                return;
            }
            MerchSyncFailedDoc record = merchSyncFailedDocRepository.selectByMerchNo(id);
            int attempts = record != null ? record.getAttempts() + 1 : 1;

            if (attempts > maxAttempts) {
                log.info("Max attempts ({}) exceeded for merchNo {}." + " Document will be permanently recorded in database.", maxAttempts, merchant);
                return;
            }

            long delaySeconds = Math.min(initDelaySeconds * (long) Math.pow(backoffMultiplier, attempts - 1), maxDelaySeconds);

            LocalDateTime nextRetryTime = LocalDateTime.now().plusSeconds(delaySeconds);

            if (record == null) {
                record = new MerchSyncFailedDoc();
                record.setMerchNo(id);
                record.setAttempts(attempts);
                record.setErrorMessage(msg);
                record.setLastUpdated(LocalDateTime.now());
                record.setNextRetryTime(nextRetryTime);
                this.merchSyncFailedDocRepository.insert(record);
            } else {
                record.setAttempts(attempts);
                record.setLastUpdated(LocalDateTime.now());
                record.setNextRetryTime(nextRetryTime);
                this.merchSyncFailedDocRepository.updateById(record);
            }

        } catch (Exception e) {
            // 应该发送邮E连
            log.error("Failed to process document JSON for retry", e);
        }
    }


    public void retryFailed() {
        // TODO 执行删除不存在对应商户的记录
        try {
            LocalDateTime now = LocalDateTime.now();

            Long lastId = Long.MAX_VALUE;
            int totalProcessed = 0;
            int batchCount = 0;

            while (true) {
                List<MerchSyncFailedDoc> batchRecords = this.merchSyncFailedDocRepository.findNeedRetryBatch(lastId, queryBatchSize);
                if (CollectionUtil.isEmpty(batchRecords)) {
                    break;
                }

                batchCount++;
                log.debug("Processing retry batch {}. Records in batch: {}", batchCount, batchRecords.size());

                lastId = batchRecords.get(batchRecords.size() - 1).getId();

                List<MerchSyncFailedDoc> needRetryRecords = new ArrayList<>();
                for (MerchSyncFailedDoc record : batchRecords) {
                    LocalDateTime nextRetryTime = record.getNextRetryTime();
                    log.debug("nextRetryTime = {}", nextRetryTime);
                    // 下次重试时间早于或等于现在
                    if (nextRetryTime != null && !nextRetryTime.isAfter(now)) {
                        needRetryRecords.add(record);
                    }
                }

                List<String> needTryMerchNos = needRetryRecords.stream().map(MerchSyncFailedDoc::getMerchNo).distinct().collect(Collectors.toList());
                Map<String, String> needTryMap = needRetryRecords.stream().collect(Collectors.toMap(MerchSyncFailedDoc::getMerchNo, MerchSyncFailedDoc::getIndexName, (oldVal, newVal) -> newVal));

                totalProcessed += addToBulkProcessorByMerchNos(needTryMerchNos);
            }
            log.info("Processed retry batches {}, total: {}", batchCount, totalProcessed);
        } catch (Exception e) {
            log.error("失败商户重试没有成功", e);
        } finally {
            try {
                retryBulkProcessor.flush();
            } catch (Exception e) {
                log.error("Failed to flush bulk processor after retry processing", e);
            }
        }
    }

    public void retryFailedMerchant() {
        try {
            LocalDateTime now = LocalDateTime.now();

            Long lastId = Long.MAX_VALUE;
            int totalProcessed = 0;
            int batchCount = 0;

            while (isRunning) {
                List<MerchantFailDTO> batchRecords = this.merchSyncFailedDocRepository.findNeedRetryMerchant(lastId, queryBatchSize);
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
                    IndexRequest request = new IndexRequest(targetIndexName).id(failMerchant.getMerchNo()).source(failMerchant.buildMapWithoutId());
                    this.retryBulkProcessor.add(request);
                }
                totalProcessed += needRetryRecords.size();
            }
            log.info("Processed retry batches {}, total: {}", batchCount, totalProcessed);
        } catch (Exception e) {
            log.error("失败商户重试没有成功", e);
        } finally {
            try {
                retryBulkProcessor.flush();
            } catch (Exception e) {
                log.error("Failed to flush bulk processor after retry processing", e);
            }
        }
    }

    @Scheduled(fixedRateString = "${retry.check-interval:30000}")
    public void retryFailedMerch() {
        if (isRunning) {
            log.info("[RetryService] Retry fail merch whose index name is merchant_info started...");
            retryFailedMerchant(retryBulkProcessor, MerchantInfo.ALIAS_INDEX_NAME);
            log.info("[RetryService] Retry fail merch whose index name is merchant_info end...");
        }
    }

    @Transactional(readOnly = true)
    public void retryFailedMerchant(BulkProcessor processor,
                                    String indexName) {
        // 优先使用传入的processor
        if (processor == null) {
            processor = this.retryBulkProcessor;
        }
        try {
            LocalDateTime now = LocalDateTime.now();

            Long lastId = Long.MAX_VALUE;
            int totalProcessed = 0;
            int batchCount = 0;
            while(true) {
                List<MerchantFailDTO> batchRecords = this.merchSyncFailedDocRepository.findRetryMerchantByIndexName(lastId,
                        queryBatchSize,
                        indexName);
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
                    IndexRequest request = new IndexRequest(targetIndexName).id(failMerchant.getMerchNo()).source(failMerchant.buildMapWithoutId());
                    processor.add(request);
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

    /**
     * 跟据商户号集合添加到bulkProcessor
     *
     * @param merchNos
     * @return
     */
    public int addToBulkProcessorByMerchNos(List<String> merchNos) {
        if (CollectionUtil.isEmpty(merchNos)) {
            log.info("No merchant add to bulkProcessor.");
            return 0;
        }
        int totalProcessed = 0;
        int batchSize = 5000;
        int totalBatch = (int) Math.ceil((double) merchNos.size() / batchSize);
        for (int i = 0; i < totalBatch; i++) {
            int fromIndex = i * batchSize;
            int toIndex = Math.min((i + 1) * batchSize, merchNos.size());
            List<String> merchNoBatch = merchNos.subList(fromIndex, toIndex);
            if (CollectionUtil.isEmpty(merchNoBatch)) {
                continue;
            }
            List<MerchantShort> merchantList = this.merchDataRepository.selectMerchShortBatch(merchNoBatch);
            addToBulkProcessor(merchantList, false);
            totalProcessed += merchantList.size();
        }
        return totalProcessed;
    }

    public void addToBulkProcessor(List<MerchantShort> merchList, boolean isFlushNow) {
        if (CollectionUtil.isEmpty(merchList)) {
            return;
        }
        try {
            // this.restHighLevelClient
            for (MerchantShort merch : merchList) {
//                Map<String, Object> updateMap = new HashMap<>();
//                updateMap.put("tag_ids", merch.getTagIds());
//                UpdateRequest updateRequest = new UpdateRequest("merchant_info", merch.getMerchNo()).
//                        doc(updateMap);
//                this.retryBulkProcessor.add(updateRequest);
                IndexRequest request = new IndexRequest("merchant_info").id(merch.getMerchNo()).source(merch.buildMapWithoutId());
                this.retryBulkProcessor.add(request);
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


    @Transactional
    public void deleteFailByMerchNo(String merchNo) {
        try {
            this.merchSyncFailedDocRepository.deleteByMerchNo(merchNo);
        } catch (Exception e) {
            log.error("Error deleting retry record from database for merchant: {}", merchNo, e);
        }
    }

    @Transactional(propagation = Propagation.REQUIRES_NEW, rollbackFor = Exception.class)
    public void deleteBatchFail(List<String> merchNos, String indexName) {
        if (merchNos == null || merchNos.isEmpty()) {
            log.info("No merchant, so ignore....");
            return;
        }

        final int batchSize = 5000;
        final int totalBatch = (int)Math.ceil((double) merchNos.size()/batchSize);
        for (int i = 0; i < totalBatch; i++) {
            int fromIndex = i * batchSize;
            int toIndex = Math.min((i+1)*batchSize, merchNos.size());
            List<String> deleteBatch = merchNos.subList(fromIndex, toIndex);
            if (CollectionUtil.isNotEmpty(deleteBatch)) {
                this.merchSyncFailedDocRepository.deleteBatchByIndexName(deleteBatch, indexName);
                log.debug("Deleted batch {}/{} of {} records", i + 1, totalBatch, deleteBatch.size());
            }
        }
        log.info("Successfully deleted {} retry records in batch ({} batches)", merchNos.size(), totalBatch);
    }


    /**
     * 删除默认为别名的失败记录
     * @param merchNos
     */
    @Transactional
    public void deleteBatchFailDefaultIndexName(List<String> merchNos) {
        this.deleteBatchFail(merchNos, MerchantInfo.ALIAS_INDEX_NAME);
    }


    @Transactional
    public void deleteBatchFailByMerchNo(List<String> merchNos) {
        if (merchNos == null || merchNos.isEmpty()) {
            log.info("No merchant numbers to delete in batch");
            return;
        }

        int batchSize = 5000;
        int totalBatch = (int) Math.ceil((double) merchNos.size() / batchSize);
        for (int i = 0; i < totalBatch; i++) {
            int fromIndex = i * batchSize;
            int toIndex = Math.min((i + 1) * batchSize, merchNos.size());
            List<String> deleteBath = merchNos.subList(fromIndex, toIndex);
            if (CollectionUtil.isNotEmpty(deleteBath)) {
                this.merchSyncFailedDocRepository.deleteBatchByMerchNo(merchNos);
            }
            log.debug("Deleted batch {}/{} of {} records", i + 1, totalBatch, deleteBath.size());
        }
        log.info("Successfully deleted {} retry records in batch ({} batches)", merchNos.size(), totalBatch);
    }

    /**
     * 删除不存在对应商户的记录
     */
    @Transactional
    public void deleteNotExist() {
        this.merchSyncFailedDocRepository.deleteFailNoExist();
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
            retryBulkProcessor.awaitClose(30, TimeUnit.SECONDS);
            log.info("Flushed bulk processor during shutdown");
        } catch (Exception e) {
            log.error("Failed to flush bulk processor during shutdown", e);
        }
        log.info("RetryService shutdown completed");
    }
}
