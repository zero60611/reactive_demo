package com.smallyang.r2dbc.repositories;

import com.smallyang.r2dbc.entity.TAuthor;
import org.springframework.data.r2dbc.repository.Query;
import org.springframework.data.r2dbc.repository.R2dbcRepository;
import org.springframework.stereotype.Repository;
import reactor.core.publisher.Flux;

import java.util.Collection;

/**
 * 程式資訊摘要: AFAP<P>
 * 程式內容說明: <P>
 * 程式修改紀錄:<P>
 *
 * @author Eric Yang
 * @version 1.0
 * @date 2025/6/23 下午 03:00
 */
@Repository
public interface AuthorRepositories extends R2dbcRepository<TAuthor,Long> {

    //默認繼承了一堆CRUD方法； 像mybatis-plus

    //QBC： Query By Criteria
    //QBE： Query By Example

    //成為一個起名工程師  where id In () and name like ?
    //僅限單表覆雜條件查詢
    Flux<TAuthor> findAllByIdInAndNameLike(Collection<Long> id, String name);

    // 會R2DBC了，就可以整呵postgresql、redis、elasticSearch，如果是ES那些檢索，自己寫DSL
    //多表覆雜查詢
    @Query("select * from t_author") //自定義query注解，指定sql語句
    Flux<TAuthor> findHaha();


    // 1-1：關聯
    // 1-N：關聯
    //場景：
    // 1、一個圖書有唯一作者； 1-1
    // 2、一個作者可以有很多圖書： 1-N



}