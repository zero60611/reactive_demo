package com.smallyang.r2dbc.config;

import com.smallyang.r2dbc.config.converter.BookConverter;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.data.r2dbc.convert.R2dbcCustomConversions;
import org.springframework.data.r2dbc.dialect.MySqlDialect;
import org.springframework.data.r2dbc.repository.config.EnableR2dbcRepositories;

/**
 * 程式資訊摘要: AFAP<P>
 * 程式內容說明: <P>
 * 程式修改紀錄:<P>
 *
 * 1、寫 AuthorRepositories 接口
 *
 *
 * @author Eric Yang
 * @version 1.0
 * @date 2025/6/23 下午 02:52
 */
@EnableR2dbcRepositories //開啟 R2dbc 倉庫功能；jpa
@Configuration
public class R2DbcConfiguration {


    // R2dbcDataAutoConfiguration裡面的R2dbcCustomConversions，R2dbcCustomConversions這邊給他添加進去BookConverter
    @Bean //替換容器中原來的
    @ConditionalOnMissingBean
    public R2dbcCustomConversions conversions(){

        //把我們的轉換器加入進去； 效果新增了我們的 Converter
        return R2dbcCustomConversions.of(MySqlDialect.INSTANCE,new BookConverter());
    }
}
