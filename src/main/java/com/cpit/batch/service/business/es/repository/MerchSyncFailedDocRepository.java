package com.cpit.batch.service.business.es.repository;

import com.baomidou.mybatisplus.core.mapper.BaseMapper;
import com.cpit.batch.service.business.es.domain.dto.MerchantFailDTO;
import com.cpit.batch.service.business.es.entity.MerchSyncFailedDoc;
import org.apache.ibatis.annotations.Param;
import org.springframework.stereotype.Repository;

import java.util.List;

@Repository
public interface MerchSyncFailedDocRepository extends BaseMapper<MerchSyncFailedDoc> {

    MerchSyncFailedDoc selectByMerchNo(@Param("merchNo") String merchNo);

    /**
     * 批量查询失败表
     *
     * @param merchNoList 商户号列表
     * @return
     */
    List<MerchSyncFailedDoc> selectByMerchNos(@Param("merchNoList") List<String> merchNoList);

    void deleteByMerchNo(@Param("merchNo") String merchNo);

    List<MerchSyncFailedDoc> findNeedRetryBatch(@Param("lastId") Long lastId,
                                                @Param("batchSize") Integer batchSize);

    List<MerchantFailDTO> findNeedRetryMerchant(@Param("lastId") Long lastFailId,
                                                @Param("batchSize") Integer batchSize);


    /**
     * 根据索引名查找需要更新的商户
     *
     * @param lastFailId
     * @param batchSize
     * @param indexName
     * @return
     */
    List<MerchantFailDTO> findRetryMerchantByIndexName(@Param("lastId") Long lastFailId,
                                                       @Param("batchSize") Integer batchSize,
                                                       @Param("indexName") String indexName);

    /**
     * 批量保存，有冲突的就更新
     *
     * @param records
     * @return
     */
    List<?> saveBatch(@Param("records") List<MerchSyncFailedDoc> records);

    int deleteBatchByMerchNo(@Param("merchNos") List<String> merchNos);

    int deleteBatchByIndexName(@Param("merchNos") List<String> merchNos, @Param("indexName") String indexName);
    /**
     * 删除不存在对应商户的失败记录
     *
     * @return
     */
    int deleteFailNoExist();
}
