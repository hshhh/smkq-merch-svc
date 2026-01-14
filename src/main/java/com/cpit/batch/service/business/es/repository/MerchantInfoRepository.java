package com.cpit.batch.service.business.es.repository;

import com.cpit.batch.service.business.es.data.MerchantInfo;
import org.springframework.data.elasticsearch.repository.ElasticsearchRepository;
import org.springframework.stereotype.Repository;

@Repository
public interface MerchantInfoRepository extends ElasticsearchRepository<MerchantInfo, String> {

}
