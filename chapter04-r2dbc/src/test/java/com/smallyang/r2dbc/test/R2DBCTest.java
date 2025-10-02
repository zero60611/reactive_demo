package com.smallyang.r2dbc.test;

import com.smallyang.r2dbc.entity.TAuthor;
import com.smallyang.r2dbc.entity.TBook;
import com.smallyang.r2dbc.repositories.AuthorRepositories;
import com.smallyang.r2dbc.repositories.BookAuthorRepostory;
import com.smallyang.r2dbc.repositories.BookRepostory;
import io.asyncer.r2dbc.mysql.MySqlConnectionConfiguration;
import io.asyncer.r2dbc.mysql.MySqlConnectionFactory;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.data.r2dbc.convert.R2dbcCustomConversions;
import org.springframework.data.r2dbc.core.R2dbcEntityTemplate;
import org.springframework.data.relational.core.query.Criteria;
import org.springframework.data.relational.core.query.Query;
import org.springframework.r2dbc.core.DatabaseClient;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

import java.io.IOException;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

/**
 * 程式資訊摘要: AFAP<P>
 * 程式內容說明: <P>
 * 程式修改紀錄:<P>
 *
 * @author Eric Yang
 * @version 1.0
 * @date 2025/6/23 下午 03:05
 */
@SpringBootTest
public class R2DBCTest {
    //最佳實踐：  提升生產效率的做法
    //1、Spring Data R2DBC，基礎的CRUD用 R2dbcRepository 提供好了
    //2、自定義覆雜的SQL（單表）： @Query；
    //3、多表查詢覆雜結果集： DatabaseClient 自定義SQL及結果封裝；


    //Spring Data 提供的兩個核心底層組件

    @Autowired  // join查詢不好做； 單表查詢用
    R2dbcEntityTemplate r2dbcEntityTemplate; //CRUD API； 更多API操作示例： https://docs.spring.io/spring-data/relational/reference/r2dbc/entity-persistence.html


    @Autowired  //貼近底層，join操作好做； 覆雜查詢好用
    DatabaseClient databaseClient; //數據庫客戶端


    @Autowired
    AuthorRepositories authorRepositories;

    @Autowired
    BookRepostory bookRepostory;

    @Autowired
    BookAuthorRepostory bookAuthorRepostory;

    @Autowired
    R2dbcCustomConversions r2dbcCustomConversions;


    @Test
    void oneToN() throws IOException {

//        databaseClient.sql("select a.id aid,a.name,b.* from t_author a  " +
//                "left join t_book b on a.id = b.author_id " +
//                "order by a.id")
//                .fetch()
//                .all(row -> {
//
//                })


        // 1~6
        // 1：false 2：false 3:false 4: true 8:true 5:false 6:false 7:false 8:true 9:false 10:false
        // [1,2,3]
        // [4,8]
        // [5,6,7]
        // [8]
        // [9,10]
        // bufferUntilChanged：
        // 如果下一個判定值比起上一個發生了變化就開一個新buffer保存，如果沒有變化就保存到原buffer中
        // group = sort + buffer 變相意義，但group by允許亂序,buffer只能順序
//        Flux.just(1,2,3,4,8,5,6,7,8,9,10)
//                .bufferUntilChanged(integer -> integer%4==0 )
//                .subscribe(list-> System.out.println("list = " + list));
        ; //自帶分組


        Flux<TAuthor> flux = databaseClient.sql("select a.id aid,a.name,b.* from t_author a  " +
                        "left join t_book b on a.id = b.author_id " +
                        "order by a.id")
                .fetch()
                .all()
                .bufferUntilChanged(rowMap -> Long.parseLong(rowMap.get("aid").toString()))
                .map(list -> {
                    TAuthor tAuthor = new TAuthor();
                    Map<String, Object> map = list.get(0);
                    tAuthor.setId(Long.parseLong(map.get("aid").toString()));
                    tAuthor.setName(map.get("name").toString());
                    //查到的所有圖書
                    List<TBook> tBooks = list.stream()
                            .map(ele -> {
                                TBook tBook = new TBook();

                                tBook.setId(Long.parseLong(ele.get("id").toString()));
                                tBook.setAuthorId(Long.parseLong(ele.get("author_id").toString()));
                                tBook.setTitle(ele.get("title").toString());
                                return tBook;
                            })
                            .collect(Collectors.toList());

                    tAuthor.setBooks(tBooks);
                    return tAuthor;
                });//Long 數字緩存 -127 ~ 127；

                // 如果是對象比較，需要自己寫好equals方法，才能分組分類



        flux.subscribe(tAuthor -> System.out.println("tAuthor = " + tAuthor));

        System.in.read();


    }


    @Test
    void author() throws IOException {
        authorRepositories.findById(1L)
                .subscribe(tAuthor -> System.out.println("tAuthor = " + tAuthor));

        System.in.read();
    }

    @Test
    void book() throws IOException {
//        bookRepostory.findAll()
//                .subscribe(tBook -> System.out.println("tBook = " + tBook));

//        bookRepostory.findBookAndAuthor(1L)
//                .map(book-> {
//                    Long authorId = book.getAuthorId();
//                    TAuthor block = authorRepositories.findById(authorId).block();
//                    book.setAuthor(block);
//                    return book;
//                });


        //1-1： 第一種方式:  自定義轉換器封裝
//        bookRepostory.hahaBook(1L)
//                .subscribe(tBook -> System.out.println("tBook = " + tBook));


        //自定義轉換器  Converter<Row, TBook> ： 把數據庫的row轉成 TBook； 所有TBook的結果封裝都用這個
        //工作時機： Spring Data 發現方法簽名只要是返回 TBook。 利用自定義轉換器進行工作

        //對以前的CRUD產生影響; 錯誤：Column name 'name' does not exist
        //解決辦法：
        //  1）、新VO+新的Repository+自定義類型轉化器
        //  2）、自定義類型轉化器 多寫判斷。兼容更多表類型
        System.out.println("bookRepostory.findById(1L).block() = "
                + bookRepostory.findById(1L).block());

        System.out.println("================");

        System.out.println("bookAuthorRepostory.hahaBook(1L).block() = " + bookAuthorRepostory.hahaBook(1L)
                .block());
        //1-1：第二種方式
//        databaseClient.sql("select b.*,t.name as name from t_book b " +
//                        "LEFT JOIN t_author t on b.author_id = t.id " +
//                        "WHERE b.id = ?")
//                .bind(0, 1L)
//                .fetch()
//                .all()
//                .map(row-> {
//                    String id = row.get("id").toString();
//                    String title = row.get("title").toString();
//                    String author_id = row.get("author_id").toString();
//                    String name = row.get("name").toString();
//                    TBook tBook = new TBook();
//
//                    tBook.setId(Long.parseLong(id));
//                    tBook.setTitle(title);
//
//                    TAuthor tAuthor = new TAuthor();
//                    tAuthor.setName(name);
//                    tAuthor.setId(Long.parseLong(author_id));
//
//                    tBook.setAuthor(tAuthor);
//
//                    return tBook;
//                })
//                .subscribe(tBook -> System.out.println("tBook = " + tBook));

        // buffer api: 實現一對N；

        //兩種辦法：
        //1、一次查詢出來，封裝好
        //2、兩次查詢

        // 1-N： 一個作者；可以查詢到很多圖書


        System.in.read();
    }

    //簡單查詢： 人家直接提供好接口
    //覆雜條件查詢：
    //    1、QBE API
    //    2、自定義方法
    //    3、自定義SQL

    @Test
    void authorRepositories() throws IOException {
//        authorRepositories.findAll()
//                .subscribe(tAuthor -> System.out.println("tAuthor = " + tAuthor));


        //statement
        // [SELECT t_author.id, t_author.name FROM t_author WHERE t_author.id IN (?, ?)
        // AND (t_author.name LIKE ?)]


        //方法起名
//        authorRepositories.findAllByIdInAndNameLike(
//                Arrays.asList(1L,2L),
//                "small%"
//        ).subscribe(tAuthor -> System.out.println("tAuthor = " + tAuthor));


        //自定義@Query注解
        authorRepositories.findHaha()
                .subscribe(tAuthor -> System.out.println("tAuthor = " + tAuthor));

        System.in.read();
    }


    @Test
    void databaseClient() throws IOException {

        // 底層操作
        databaseClient
                .sql("select * from t_author")
//                .bind(0,2L)
                .fetch() //抓取數據
                .all()//返回所有
//                .log()
                .take(1)
//                .log()
                .map(map -> {  //map == bean  屬性=值
                    System.out.println("map = " + map);
                    String id = map.get("id").toString();
                    String name = map.get("name").toString();
                    return new TAuthor(Long.parseLong(id), name, null);
                })
                .log()
                .subscribe(tAuthor -> System.out.println("tAuthor = " + tAuthor));
        System.in.read();
    }


    @Test
    void r2dbcEntityTemplate() throws IOException {

        // Query By Criteria: QBC

        //1、Criteria構造查詢條件  where id=1 and name=張三
        Criteria criteria = Criteria
                .empty()
                .and("id").is(1L)
                .and("name").is("smallyang");

        //2、封裝為 Query 對象
        Query query = Query.query(criteria);


        r2dbcEntityTemplate
                .select(query, TAuthor.class)
                .subscribe(tAuthor -> System.out.println("tAuthor = " + tAuthor));

        System.in.read();
    }


    //思想：
    // 1、有了r2dbc，我們的應用在數據庫層面天然支持高並發、高吞吐量。
    // 2、並不能提升開發效率

    @Test
    void connection() throws IOException {

        // r2dbc基於全異步、響應式、消息驅動
        // jdbc:mysql://localhost:3306/test
        // r2dbc:mysql://localhost:3306/test

        //0、MySQL配置
        MySqlConnectionConfiguration configuration =
                MySqlConnectionConfiguration.builder()
                .host("localhost")
                .port(3306)
                .username("root")
                .password("123456")
                .database("test")
                .build();

        //1、獲取連接工廠
        MySqlConnectionFactory connectionFactory = MySqlConnectionFactory.from(configuration);


        //2、獲取到連接，發送sql

        // JDBC： Statement： 封裝sql的
        // mysql的一次連接，等同於一次會話
        //3、數據發布者
        Mono.from(connectionFactory.create())
                .flatMapMany(connection ->
                        connection
                                .createStatement("select * from t_author where id=?id and name=?name")
                                .bind("id", 1L) //具名參數
                                .bind("name", "smallyang")
                                .execute()
                )
//                .map(result -> { // map返回的是一個發布者，為了要解包一層
//                    result.map(readable -> {// readable:獲得可讀取的東西
//                        Long id = readable.get("id", Long.class);
//                        String name = readable.get("name", String.class);
//                        return new TAuthor(id, name, null);
//                    });
//                })
                .flatMap(result -> {
                    // map 對 result進行映射
                    Flux<TAuthor> map = result.map(readable -> {// readable:獲得可讀取的東西
                        Long id = readable.get("id", Long.class);
                        String name = readable.get("name", String.class);
                        return new TAuthor(id, name, null);
                    });
                    return map;
                })
//                .take(5)//背壓模式
                .subscribe(tAuthor -> System.out.println("tAuthor = " + tAuthor))
        ;

        //背壓； 不用返回所有東西，基於請求量返回；

        System.in.read();


    }
}
