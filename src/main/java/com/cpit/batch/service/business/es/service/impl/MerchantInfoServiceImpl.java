package com.cpit.batch.service.business.es.service.impl;


import com.cpit.batch.service.business.es.data.MerchantInfo;
import com.cpit.batch.service.business.es.repository.MerchantInfoRepository;
import com.cpit.batch.service.business.es.mapper.MerchDataRepository;
import com.cpit.batch.service.business.es.service.MerchDataService;
import com.cpit.batch.service.business.es.service.MerchantInfoService;
import com.cpit.batch.service.business.es.service.RetryService;
import com.cpit.batch.service.business.es.service.SyncManagerService;
import com.cpit.batch.service.business.es.util.IndexUtil;


import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.PropertyNamingStrategy;
import lombok.extern.slf4j.Slf4j;


import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.beans.factory.annotation.Value;

import org.springframework.data.elasticsearch.core.ElasticsearchOperations;

import org.springframework.stereotype.Service;


import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;


/**
 * @author huangshihao
 */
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
    private RetryService retryService;

    @Autowired
    private IndexUtil indexUtil;

    // 分页批次大小
    private static final int PAGE_SIZE = 30_000;

    private final ObjectMapper objectMapper = new ObjectMapper().setPropertyNamingStrategy(PropertyNamingStrategy.SNAKE_CASE);

    @Value("${es.merchant.sync.partitions:12}")
    private int partitions;

    @Autowired
    private SyncManagerService syncManagerService;


    /**
     * 加工商户简表并同步至 ES
     */
    @Override
    public void handleMerchantInfo() {
        log.info("商户简表加工开始....");
        processMerchantInfo();
        log.info("商户简表加工结束....");
        // 零停机切换
        rollingUpdate();
    }


    public void processMerchantInfo() {
        // This method would normally process merchant info from the subsidyMonthRepository
        // but that repository doesn't exist in this project
        log.info("processMerchantInfo method called");
    }


    /**
     * 滚动式更新
     */
    @Override
    public void rollingUpdate() {
        String timestamp = LocalDateTime.now().format(DateTimeFormatter.ofPattern("yyyyMMddHHmmss"));
        String newIndexName = MerchantInfo.ALIAS_INDEX_NAME + "_" + timestamp;
        log.info("---------[MerchantInfoService] Creating new index name[{}] and start sync all merchant info to ES!---------",
                newIndexName);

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
            // 1.等待索引就绪
            indexUtil.checkIndexHealth(indexName);
            // 2.刷新索引
            indexUtil.refreshIndex(indexName);
            // 3.获取数据库总数
            long totalDbCount = merchDataService.queryMerchInfoTotal();
            // 4.获取 ES 文档总量
            long totalEsCount = indexUtil.getAllCount(indexName);

            log.info("核对数据是否一致...，DbCount = {}, EsCount = {}", totalDbCount, totalEsCount);

            return totalDbCount == totalEsCount;
        } catch (Exception e) {
            log.error("新索引[{}]核对数据发生异常...", indexName, e);
            return false;
        }
    }

}
