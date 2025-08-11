package com.smallyang.lambda;

import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.util.*;
import java.util.stream.Collectors;
import java.util.stream.Stream;

/**
 * 程式資訊摘要: AFAP<P>
 * 程式內容說明: <P>
 * 程式修改紀錄:<P>
 *
 * @author Eric Yang
 * @version 1.0
 * @date 2025/6/23 上午 11:25
 */
public class StreamDemo {

    private static String[] buffer = new String[1];

    public static void main(String[] args) {
        StreamDemo demo = new StreamDemo();
        System.out.println("1111");
        demo.a();

    // A 不等 B  B 不等 A
        // A把消息放在消息隊列，別人要用直接拿出來就行了，誰也不影響誰
        // 只要引入一個緩衝區 引入一個消息隊列(緩衝區就是消息對列)，就可以實現全系統全異步 無阻塞 不等待

        //b要消費數據
        new Thread(() -> {
            demo.b("aaa"); //b也可以進行失敗重試
        }).start();

        System.out.println("2222");


    }


    public void a() {
        String a = "aaaa";
        System.out.println("a做完事....");
        buffer[0] = a; //消息隊列

        //引入一個緩存區，引入消息隊列，就能實現全系統、全異步、不阻塞、不等待、實時響應
    }


    public void b(String arg) {
        arg = buffer[0];
        try {

            Thread.sleep(2000);
        } catch (InterruptedException e) {
            throw new RuntimeException(e);
        }
        System.out.println("哈哈：" + arg);
    }

    @NoArgsConstructor
    @AllArgsConstructor
    @Data
    static class Person {
        private String name;
        private String gender;
        private Integer age;
    }


    public static void mainaaa(String[] args) {
        List<Person> list = List.of(
                new Person("雷 豐陽", "男", 16),
                new Person("王 五", "女", 20),
                new Person("趙 六", "男", 22),
                new Person("王 七", "女", 33),
                new Person("雷 二", "女", 18));

        //叠代器模式；
        for (Person person : list) {
            //1、叠代速度取決於數據量
            //2、數據還得有容器緩存
        }

        //背壓：
        //正壓：正向壓力：數據的生產者給消費者壓力；
//        list.stream()
//                .filter(a->{
//                    System.out.println("aaaa");
//                })


        //數據是自流動的，而不是靠叠代被動流動；
        //推拉模型：
        //推：流模式；上遊有數據，自動推給下遊；
        //拉：叠代器；自己遍歷，自己拉取；
        Map<String, List<Person>> collect =
                list.stream()
                        .parallel()
                        .filter(s -> s.age > 15)
                        .collect(Collectors.groupingBy(t -> t.gender));


        //Flow
        System.out.println(collect);


    }


    public static void mainbbbb(String[] args) {

        List<Person> list = List.of(
                new Person("雷 豐陽", "男", 16),
                new Person("王 五", "女", 20),
                new Person("趙 六", "男", 22),
                new Person("王 七", "女", 33),
                new Person("雷 二", "女", 18));


        //1、挑出 年齡大於 18歲的人  拿到集合流其實就是拿到集合的深拷貝的值，流的所有操作都是流的元素引用
        //filter、map、flatMap； 流里面的每一個元素都完整走一個流水線，才能輪到下一個元素；
        //第一個元素流經所有管道處理後，下一個元素才能繼續執行完整管道流程
        //聲明式：基於事件機制的回調
        // 簡單來說，流到filter的時候，不是由我們去顯示調用filter裡面的方法，而是由JVM底層觸發去調用那個lambda
        Stream<String> sorted = list.stream()
                .limit(3)
                .filter(person -> { //程序員不自己調用，發生這個事情的時候系統調用
//                    System.out.println("filter："+person.hashCode());
                    return person.age > 18;
                }) //挑出大於18； person流
                .peek(person -> System.out.println("filter peek:" + person))
                .map(person -> {
//                    System.out.println("Person："+person.hashCode());
                    return person.getName();
                })//拿到所有人的姓名
                .peek(s -> System.out.println("map peek:" + s))
                .flatMap(ele -> {
                    String[] s = ele.split(" ");
                    return Arrays.stream(s);
                })
                .distinct()
                .sorted(String::compareTo);


//        long count = sorted.count();

//                .forEach(e->{
//                    System.out.println("元素："+e);
//                    try {
//                        Thread.sleep(2000);
//                    } catch (InterruptedException ex) {
//                        throw new RuntimeException(ex);
//                    }
//
//                });


        //distinct、sorted、peek、limit、skip、takeWhile
        System.out.println("==================");


        List<Integer> collect = List.of(1, 2, 3, 4, 5, 6)
                .stream()
                .filter(i -> i > 2) //無條件遍歷流中的每一個元素
                .collect(Collectors.toList());
        System.out.println(collect);


        List<Integer> collect1 = List.of(1, 2, 3, 4, 5, 6)
                .stream()
                .takeWhile(i -> i < 2) //當滿足條件，拿到這個元素，不滿足直接結束流操作
                .collect(Collectors.toList());

        System.out.println(collect1);


        //filter、map、flatMap、takeWhile.....


    }


    public static void aaaaa(String[] args) {

        //1、挑出最大偶數
        List<Integer> list = List.of(1, 2, 3, 4, -2, 6, 7, 8, 9);


        //for循環，挨個遍歷找到偶數，temp = i; 下次找到的偶數和臨時遍歷比較
        int max = 0;
        for (Integer integer : list) {
            if (integer % 2 == 0) {
                //是偶數，和max進行比較交換
                max = integer >= max ? integer : max;
            }
        }

        System.out.println("最大偶數：" + max);

        //流特性：
        //1）、流是lazy的，不用，方法就不會被調用，只有有終止操作的情況下，所有的中間操作才會運行處理且有效。

        //2、StreamAPI；
        //1）、把數據封裝成流；要到數據流； 集合類.stream
        //2)、定義流式操作
        //3）、獲取最終結果
        list.stream()
                .filter(ele -> {//過濾出我們想要值，如果Predicate斷言返回true就是我們要的
                    System.out.println("正在filter：" + ele);
                    return ele % 2 == 0;
                }) // intermediate operation.中間操作
                .max(Integer::compareTo)
                .ifPresent(System.out::println); // terminal operation. 終止操作
            // println屬於System.out這個對象的方法
            // System.out -> 全類名 再加上:: 雙冒號 跟方法
        //全類名::方法 --> 這就是方法引用

        //流的三大部部分：
        //1、數據流    2、N個中間操作  3、一個終止操作
        //1、數據流：
        //   1）、創建流
        Stream<Integer> stream = Stream.of(1, 2, 3);
        Stream<Integer> concat = Stream.concat(Stream.of(2, 3, 4), stream);
        Stream<Object> build = Stream.builder().add("11").add("22").build();

        //   2）、從集合容器中獲取這個流，List、Set、Map
        List<Integer> integers = List.of(1, 2);
        Stream<Integer> stream1 = integers.stream();

        Set<Integer> integers1 = Set.of(1, 2);
        integers1.stream();

        Map<Object, Object> of = Map.of();
        of.keySet().stream();
        of.values().stream();


        System.out.println("主線程：" + Thread.currentThread());

        //流是並發還是不並發？和for有啥區別？ 流也是用for循環挨個處理； 默認不並發，也可以並發；
        //並發以後，你要自行解決多線程安全問題
//        List aaa = new ();

        List<Object> objectList = Collections.synchronizedList(new ArrayList<>());

        //有狀態數據將產生並發安全問題。千萬不要這麽寫？
        //流的所有操作都是無狀態；數據狀態僅在此函數內有效，不溢出至函數外
        // 自定義線程池要用StreamSupport麻煩
        long count = Stream.of(1, 2, 3, 4, 5)
                .parallel() //intermediate operation. 並發流
                .filter(i -> {
//                    objectList.add(i);
                    System.out.println("filter線程：" + Thread.currentThread());
                    System.out.println("正在filter：" + i);
                    return i > 2;
                }) // intermediate operation.
                .count(); // terminal operation.


        System.out.println(count);


    }

}
