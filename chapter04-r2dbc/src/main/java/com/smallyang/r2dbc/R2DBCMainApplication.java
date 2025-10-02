package com.smallyang.r2dbc;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;

/**
 * 程式資訊摘要: AFAP<P>
 * 程式內容說明: <P>
 * 程式修改紀錄:<P>
 * SpringBoot 對r2dbc的自動配置
 * 1、R2dbcAutoConfiguration:   主要配置連接工廠、連接池
 *
 * 2、R2dbcDataAutoConfiguration： 主要給用戶提供了 R2dbcEntityTemplate 可以進行CRUD操作
 *      xxxxTemplate：就是針對xxx進行操作的模板
 *      R2dbcEntityTemplate: 操作數據庫的響應式客戶端；提供CruD api ; RedisTemplate XxxTemplate
 *      數據類型映射關系、轉換器、自定義R2dbcCustomConversions 轉換器組件
 *      數據類型轉換：int，Integer；  varchar，String；  datetime，Instant
 *
 *
 *
 * 3、R2dbcRepositoriesAutoConfiguration： 開啟Spring Data聲明式接口方式的CRUD；
 *      mybatis-plus： 提供了 BaseMapper，IService；自帶了CRUD功能；
 *      Spring Data：  提供了基礎的CRUD接口，不用寫任何實現的情況下，可以直接具有CRUD功能；
 *
 *
 * 4、R2dbcTransactionManagerAutoConfiguration： 事務管理
 * @author Eric Yang
 * @version 1.0
 * @date 2025/6/23 下午 03:04
 */
@SpringBootApplication
public class R2DBCMainApplication {

    public static void main(String[] args) {
        SpringApplication.run(R2DBCMainApplication.class,args);
    }
}
