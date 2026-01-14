package com.cpit.batch.service.business.es.service.impl;

import cn.hutool.core.collection.CollectionUtil;

import com.cpit.batch.service.business.es.data.MerchantInfo;
import com.cpit.batch.service.business.es.entity.MerchantShort;
import com.cpit.batch.service.business.es.processor.EsBulkProcessor;
import com.cpit.batch.service.business.es.repository.MerchantInfoRepository;
import com.cpit.batch.service.business.es.repository.MerchDataRepository;
import com.cpit.batch.service.business.es.service.MerchDataService;
import com.cpit.batch.service.business.es.service.MerchantInfoService;
import com.cpit.batch.service.business.es.service.RetryService;
import com.cpit.batch.service.business.es.service.SyncManagerService;
import com.cpit.batch.service.business.es.util.IndexUtil;


import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.PropertyNamingStrategy;
import lombok.extern.slf4j.Slf4j;

import org.elasticsearch.action.admin.cluster.health.ClusterHealthRequest;
import org.elasticsearch.action.admin.indices.refresh.RefreshRequest;
import org.elasticsearch.action.bulk.BulkProcessor;
import org.elasticsearch.action.index.IndexRequest;
import org.elasticsearch.client.RequestOptions;
import org.elasticsearch.client.RestHighLevelClient;
import org.elasticsearch.common.lucene.search.function.CombineFunction;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.index.query.QueryBuilder;
import org.elasticsearch.index.query.QueryBuilders;
import org.elasticsearch.index.query.functionscore.FunctionScoreQueryBuilder;
import org.elasticsearch.index.query.functionscore.ScoreFunctionBuilders;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;

import org.springframework.data.elasticsearch.core.ElasticsearchOperations;

import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.util.StopWatch;

import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;
import java.util.*;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

@Slf4j
@Service
public class MerchantInfoServiceImpl implements MerchantInfoService {


    public static final int THRESHOLD = 10_000;

    @Autowired
    private ElasticsearchOperations elasticsearchOperations;

    @Autowired
    private MerchDataRepository merchDataRepository;

    @Autowired
    private MerchDataService merchDataService;

    @Autowired
    private MerchantInfoRepository merchantInfoRepository;

    @Autowired
    private RestHighLevelClient restHighLevelClient;

    @Autowired
    private RetryService retryService;

    @Autowired
    private IndexUtil indexUtil;

    

    private static final int PAGE_SIZE = 30_000; // 分页批次大小

    private final ObjectMapper objectMapper = new ObjectMapper().setPropertyNamingStrategy(PropertyNamingStrategy.SNAKE_CASE);

    @Value("${es.merchant.sync.partitions:12}")
    private int partitions;

    @Autowired
    private SyncManagerService syncManagerService;


    private FunctionScoreQueryBuilder createScoreQuery(QueryBuilder queryBuilder, int page) {
        return QueryBuilders.functionScoreQuery(queryBuilder, ScoreFunctionBuilders.scriptFunction("")).boostMode(CombineFunction.REPLACE);
    }


    @Override
    @Transactional(readOnly = true)
    public void syncPartition() {
    }

    @Override
    @Transactional(readOnly = true, propagation = Propagation.REQUIRES_NEW)
    public void syncPartitionByIndex(int index) {

    }

    @Override
    @Transactional(readOnly = true, propagation = Propagation.REQUIRES_NEW)
    public void syncPartitionByIndexAndPage(int index, String indexName) {
        StopWatch stopWatch = new StopWatch("hash分区同步耗时测试-分区" + index);
        BulkProcessor bulkProcessor = EsBulkProcessor.createBulkProcessor(this.restHighLevelClient, (docIdList, errorMessage) -> retryService.enqueueList(docIdList, errorMessage, indexName), null);
        long lastProcessedId = 0L;
        long recordsProcessed = 0L;
        try {
            while (true) {
                stopWatch.start("从数据库查询 lastProcessedId = " + lastProcessedId);
                List<MerchantShort> batch = fetchNextBatch(index, lastProcessedId);

                if (batch == null || batch.isEmpty()) {
                    break;
                }
                stopWatch.stop();

                stopWatch.start("写入bulk处理器 lastProcessedId = " + lastProcessedId);
                for (MerchantShort m : batch) {
//                    MerchantInfo merchantInfo = BeanUtil.copyProperties(m, MerchantInfo.class);
//                    String json = objectMapper.writeValueAsString(merchantInfo);
                    IndexRequest request = new IndexRequest(indexName).id(m.getMerchNo()).source(m.buildMapWithoutId());
                    //.source(json, XContentType.JSON);
                    bulkProcessor.add(request);
                    recordsProcessed++;
                }
                // 当前集合最后一个
                lastProcessedId = batch.get(batch.size() - 1).getId();
                stopWatch.stop();
            }
            log.info("Partition {} processed batch. Last ID: {}. Total: {}", index, lastProcessedId, recordsProcessed);
        } catch (Exception e) {
            log.error("partition {} failed, error ", index, e);
            throw new RuntimeException("Partition sync failed", e);
        } finally {
            try {
                bulkProcessor.flush();
                bulkProcessor.awaitClose(30, TimeUnit.SECONDS);
            } catch (InterruptedException e) {
                log.error("Partition {} BulkProcessor closing failed", index, e);
            }
        }
        log.info("hash分区向【{}】同步耗时测试-分区{}: \n {} \n 总结:\n{}", indexName, index, stopWatch.prettyPrint(), stopWatch.shortSummary());
    }

    @Override
    public void syncAllMerchInfoByParallel(String indexName) {
        ExecutorService executorService = Executors.newFixedThreadPool(partitions);
        for (int i = 0; i < partitions; i++) {
            final int partitionIndex = i;
            executorService.execute(() -> syncPartitionByIndexAndPage(partitionIndex, indexName));
        }
        executorService.shutdown();
        try {
            if (!executorService.awaitTermination(120, TimeUnit.MINUTES)) {
                log.error("Sync job timed out after 120 minutes");
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    /**
     * 加工商户简表并同步至ES
     */
    @Override
    // @Transactional(rollbackFor = {Exception.class}, propagation = Propagation.REQUIRES_NEW)
    public void handleMerchantInfo() {
        log.info("商户简表加工开始....");
        processMerchantInfo();
        log.info("商户简表加工结束....");
        // 零停机切换
        rollingUpdate();
    }

    @Transactional(rollbackFor = {Exception.class}, propagation = Propagation.REQUIRES_NEW)
    public void processMerchantInfo() {
        // This method would normally process merchant info from the subsidyMonthRepository
        // but that repository doesn't exist in this project
        log.info("processMerchantInfo method called");
    }


    /**
     * 滚动式更新
     */
    @Override
    // @Transactional(propagation = Propagation.NOT_SUPPORTED)
    public void rollingUpdate() {
        String timestamp = LocalDateTime.now().format(DateTimeFormatter.ofPattern("yyyyMMddHHmmss"));
        String newIndexName = MerchantInfo.ALIAS_INDEX_NAME + "_" + timestamp;
        log.info("---------[MerchantInfoService] Creating new index name[{}] and start sync all merchant info to ES!---------", newIndexName);

        boolean isCreated = indexUtil.createIndexWithCustomName(MerchantInfo.class, newIndexName, 8, 1);
        if (!isCreated) {
            return;
        }

        // 传入同步任务里，向新索引写入全量数据
        boolean isSuccess = this.syncManagerService.startSync(newIndexName, LocalDate.now());
        if (!isSuccess) {
            log.error("[MerchantInfoService] 向新索引[{}]同步全量数据失败! 请在商户同步任务表查看失败原因", newIndexName);
            return;
        }

        // 恢复副本和刷新, 为检查数据做好准备
        indexUtil.restoreReplicaAndRefresh(newIndexName, 1);

        // 检验数据是否一致，不一致禁止切换别名 important!
        if (verifySimple(newIndexName)) {
            log.info("[MerchantInfoService] ES新索引[{}]和数据库表[merchant_info]数量核对一致，使用别名={}原子化切换索引开始...",
                    newIndexName, MerchantInfo.ALIAS_INDEX_NAME);
            // 原子化切换索引别名
            boolean isAliasSuccess = indexUtil.forceSingleAlias(MerchantInfo.ALIAS_INDEX_NAME, newIndexName);
            log.info("[MerchantInfoService] 原子化切换索引结束, 执行结果 = {}!", isAliasSuccess);
            log.info("---------[MerchantInfoService] 滚动式同步merchant_info全量数据 to 新索引[{}] 是否成功 = {}!---------", newIndexName, isAliasSuccess);
        } else {
            // TODO 启动分桶对账定位具体差异
            log.info("[MerchantInfoService] ES新索引[{}]和数据库表[merchant_info], 不切换索引", newIndexName);
            log.info("---------[MerchantInfoService] 滚动式同步merchant_info全量数据 to 新索引[{}] 失败!---------", newIndexName);
        }
    }

    /**
     * 校验数据一致性
     *
     * @param indexName
     * @return
     */
    @Override
    public boolean verifySimple(String indexName) {
        try {
            // Skip health check for ES 9.x compatibility
            // Instead, just wait a short time for index to be ready
            Thread.sleep(2000);

            // 刷新索引 important!
            RefreshRequest refreshRequest = new RefreshRequest(indexName);
            this.restHighLevelClient.indices().refresh(refreshRequest, RequestOptions.DEFAULT);

            long totalDbCount = this.merchDataService.queryMerchInfoTotal();
            long totalEsCount = indexUtil.getAllCount(indexName);
            log.info("核对数据是否一致...，DbCount = {}, EsCount = {}", totalDbCount, totalEsCount);
            return totalDbCount == totalEsCount;
        } catch (Exception e) {
            log.error("新索引[{}]核对数据发生异常...", indexName, e);
            return false;
        }
    }


    private List<MerchantShort> fetchNextBatch(int index, long lastId) {
        return this.merchDataRepository.selectByPartitionAndPage(partitions, index, PAGE_SIZE, lastId);
    }
}
