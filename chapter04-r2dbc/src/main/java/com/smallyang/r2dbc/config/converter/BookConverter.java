package com.smallyang.r2dbc.config.converter;

import com.smallyang.r2dbc.entity.TAuthor;
import com.smallyang.r2dbc.entity.TBookAuthor;
import io.r2dbc.spi.Row;
import org.springframework.core.convert.converter.Converter;
import org.springframework.data.convert.ReadingConverter;

import java.time.Instant;

/**
 * 程式資訊摘要: AFAP<P>
 * 程式內容說明: <P>
 * 程式修改紀錄:<P>
 *
 *
 *  告訴Spring Data 怎麽封裝Book對象
 *
 *
 * @author Eric Yang
 * @version 1.0
 * @date 2025/6/23 下午 02:52
 */
@ReadingConverter //讀取數據庫數據的時候,把row轉成 TBook
public class BookConverter implements Converter<Row, TBookAuthor> {

    //1）、@Query 指定了 sql如何發送
    //2）、自定義 BookConverter 指定了 數據庫返回的一 Row 數據，怎麽封裝成 TBook
    //3）、配置 R2dbcCustomConversions 組件，讓 BookConverter 加入其中生效
    @Override
    public TBookAuthor convert(Row source) {
        if(source == null) return null;
        //自定義結果集的封裝
        TBookAuthor tBook = new TBookAuthor();

        tBook.setId(source.get("id", Long.class));
        tBook.setTitle(source.get("title", String.class));

        Long author_id = source.get("author_id", Long.class);
        tBook.setAuthorId(author_id);
        tBook.setPublishTime(source.get("publish_time", Instant.class));


        //讓 converter兼容更多的表結構處理
        // 有多個表舅用多個方式處理
        if (source.getMetadata().contains("name")) {
            TAuthor tAuthor = new TAuthor();
            tAuthor.setId(author_id);
            tAuthor.setName(source.get("name", String.class));

            tBook.setAuthor(tAuthor);
        }



        return tBook;
    }
}
