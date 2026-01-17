package com.cpit.batch.service.business.es.data;

import com.fasterxml.jackson.annotation.JsonIgnore;
import io.swagger.annotations.ApiModelProperty;
import lombok.Data;
import org.springframework.data.annotation.Id;
import org.springframework.data.annotation.Transient;
import org.springframework.data.elasticsearch.annotations.*;

import java.util.List;

/**
 * 商户信息 Elasticsearch 实体
 * @author huangshihao
 */
@Document(indexName = "merchant_info", createIndex = false)
@Setting(shards = 8, replicas = 1)
@Data
public class MerchantInfo {

    // 实体对应的别名
    public static final String ALIAS_INDEX_NAME = "merchant_info";

    @Field(name="id", type = FieldType.Long)
    private Long id;

    // 商户号 筛选
    @Id
    @Field(name = "merch_no", type = FieldType.Keyword, store = true)
    private String merchNo;

     // 商户名，中文分词，模糊查询，筛选
    @MultiField(
            mainField = @Field(type = FieldType.Text, searchAnalyzer = "ik_smart",analyzer = "ik_smart", name = "merch_nm"), // 中文分词
            otherFields = {
                    @InnerField(suffix = "keyword", type = FieldType.Keyword, ignoreAbove = 256) // 用于精确匹配商户名
            }
    )
    private String merchNm;

    // MCC 一类目名
    @Field(name="mcc_lev1_category_nm", type = FieldType.Keyword, index = false)
    private String mccLev1CategoryNm;

    // MCC 二类目名
    @Field(name="mcc_lev2_category_nm", type = FieldType.Keyword, index = false)
    private String mccLev2CategoryNm;

    // 标签id数组，与、或、非筛选
    @Field(name = "tag_ids", type = FieldType.Keyword, eagerGlobalOrdinals = true)
    private List<String> tagIds;

    // 标签名数组，展示
    @Field(name = "tag_names", type = FieldType.Keyword, index = false)
    private List<String> tagNames;

    // 星级名
    @Field(name = "star_lev_nm", type = FieldType.Keyword, index = false)
    private String starLevNm;

    // 机构名（简称 xx营业所）
    @Field(name = "inst_nm", type = FieldType.Text, index = false)
    private String instNm;

    // 银行机构号
    @Field(name = "inst_no", type = FieldType.Keyword)
    private String instNo;

    // 邮务机构号
    @Field(name = "inst_code", type = FieldType.Keyword)
    private String instCode;

    // 区县分公司简称
    @Field(name = "district_name", type = FieldType.Text, index = false)
    private String districtName;

    // 地市分公司简称
    @Field(name = "city_name", type = FieldType.Text, index = false)
    private String cityName;

    // 省分公司简称
    @Field(name = "province_name", type = FieldType.Text, index = false)
    private String provinceName;

    // MCC 一级类目代码
    @Field(name = "mcc_lev1_category_cd", type = FieldType.Keyword)
    private String mccLev1CategoryCd;

    // MCC 二级类目代码，筛选
    @Field(name = "mcc_lev2_category_cd", type = FieldType.Keyword)
    private String mccLev2CategoryCd;

    // 机构祖先链数组 - 邮务机构号数组，聚合
    @Field(name = "ancestor_chain", type = FieldType.Keyword)
    private List<String> ancestorChain;

    // 版本号
    @Field(name = "tag_version", type = FieldType.Integer, index = false)
    private Integer tagVersion;
}
