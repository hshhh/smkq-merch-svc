package com.cpit.batch.service.business.es.repository;

import com.baomidou.mybatisplus.core.mapper.BaseMapper;
import com.cpit.batch.service.business.es.entity.MerchantShort;
import org.apache.ibatis.annotations.Param;

import java.util.List;

public interface MerchDataRepository extends BaseMapper<MerchantShort> {

    List<MerchantShort> selectByPartitionAndPage(@Param("partitions") int partitions, @Param("index") int index,
                                                 @Param("limit") int limit, @Param("lastId") long lastId);

    /**
     * 查找单个商户简单信息
     * @param merchNo
     * @return
     */
    MerchantShort selectMerchShort(@Param("merchNo") String merchNo);


    /**
     * 批量查询
     * @param merchNos
     * @return
     */
    List<MerchantShort> selectMerchShortBatch(@Param("merchNos") List<String> merchNos);

}
