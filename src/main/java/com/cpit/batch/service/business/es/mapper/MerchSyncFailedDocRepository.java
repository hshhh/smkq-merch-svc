package com.cpit.batch.service.business.es.mapper;

import com.baomidou.mybatisplus.core.mapper.BaseMapper;
import com.cpit.batch.service.business.es.domain.dto.MerchantFailDTO;
import com.cpit.batch.service.business.es.entity.MerchSyncFailedDoc;
import org.apache.ibatis.annotations.Mapper;
import org.apache.ibatis.annotations.Param;
import org.springframework.stereotype.Repository;

import java.util.List;

/**
 * 商户同步失败文档数据访问层
 *
 * @author huangshihao
 */
@Mapper
public interface MerchSyncFailedDocRepository extends BaseMapper<MerchSyncFailedDoc> {

    /**
     * 根据商户号查询失败记录
     *
     * @param merchNo 商户号
     * @return 商户同步失败文档
     */
    MerchSyncFailedDoc selectByMerchNo(@Param("merchNo") String merchNo);

    /**
     * 批量查询失败表
     *
     * @param merchNoList 商户号列表
     * @return
     */
    List<MerchSyncFailedDoc> selectByMerchNos(@Param("merchNoList") List<String> merchNoList);

    /**
     * 批量查询失败比啊
     * @param merchNoList 商户号列表
     * @param indexName 索引名
     * @return
     */
    List<MerchSyncFailedDoc> selectByMerchNosAndIndexName(@Param("merchNoList") List<String> merchNoList,
                                                          @Param("indexName") String indexName);

    /**
     * 根据商户号删除失败记录
     *
     * @param merchNo 商户号
     */
    void deleteByMerchNo(@Param("merchNo") String merchNo);

    /**
     * 分页查询需要重试的失败记录
     *
     * @param lastId    上次查询的最大 id
     * @param batchSize 批次大小
     * @return 商户同步失败文档列表
     */
    List<MerchSyncFailedDoc> findNeedRetryBatch(@Param("lastId") Long lastId,
                                                @Param("batchSize") Integer batchSize);

    /**
     * 分页查询需要重试的商户
     *
     * @param lastFailId 上次查询的最大 id
     * @param batchSize  批次大小
     * @return 商户失败 dto 列表
     */
    List<MerchantFailDTO> findNeedRetryMerchant(@Param("lastId") Long lastFailId,
                                                @Param("batchSize") Integer batchSize);

    /**
     * 根据索引名查找需要更新的商户
     *
     * @param lastFailId 上次查询的最大 id
     * @param batchSize  批次大小
     * @param indexName  索引名
     * @return 商户失败 dto 列表
     */
    List<MerchantFailDTO> findRetryMerchantByIndexName(@Param("lastId") Long lastFailId,
                                                       @Param("batchSize") Integer batchSize,
                                                       @Param("indexName") String indexName);

    /**
     * 批量保存，有冲突的就更新
     *
     * @param records 商户同步失败文档列表
     * @return 影响行数
     */
    int saveBatch(@Param("records") List<MerchSyncFailedDoc> records);

    /**
     * 批量删除失败记录
     *
     * @param merchNos 商户号列表
     * @return 影响行数
     */
    int deleteBatchByMerchNo(@Param("merchNos") List<String> merchNos);

    /**
     * 批量删除失败记录
     *
     * @param merchNos  商户号列表
     * @param indexName 索引名
     * @return 影响行数
     */
    int deleteBatchByIndexName(@Param("merchNos") List<String> merchNos, @Param("indexName") String indexName);

    /**
     * 删除不存在对应商户的失败记录
     *
     * @return 影响行数
     */
    int deleteFailNoExist();
}
