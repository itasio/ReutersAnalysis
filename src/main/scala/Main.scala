import org.apache.hadoop.fs.{FileSystem, Path}
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._

import java.net.URI

object ReutersAnalysis extends App{
    
    //    configuration for local development
    val spark = SparkSession.builder
        .master("local[*]")
        .appName("ReutersAnalysis")
        .getOrCreate()

    val hadoopConf = spark.sparkContext.hadoopConfiguration
    val fs = FileSystem.get(new URI("hdfs://localhost:9000/"), hadoopConf)

    val categoriesDocsFile = "hdfs://localhost:9000/Reuters/rcv1-v2.topics.qrels"
    val documentTermIdsFiles = "hdfs://localhost:9000/Reuters/*.dat"
    val stemTermidFile =  "hdfs://localhost:9000/Reuters/stem.termid.idf.map.txt"

    val outputPath = "hdfs://localhost:9000/Reuters/statistic"




 
/**
* 1. calculate DOC(C) for each and every category
*/
  val catDidPairs = spark.sparkContext.textFile(categoriesDocsFile)
      .flatMap(_.split("\\n+"))         //split each line
      .map{line =>
          val parts = line.split(" ")
          (parts(0), parts(1))          //for each line take the 1st and 2nd token ==> (CATEG, DOC_ID)
      }
//  val catDidGrouped = catDidPairs.groupByKey()      //group  by category

  val catDidOccurences = catDidPairs.countByKey()   //[Category, Occurences] a.k.a. DOC(C)
 
/**
* 2. Calculate DOC(T) for each and every term
*/

  val termidStemList = spark.sparkContext.textFile(stemTermidFile)
      .flatMap(_.split("\\n+"))                     //split each line
      .map{line =>
          val parts = line.split(" ")
          (parts(1), parts(0))                      //for each line take the 2nd and 1st token ==> (TERM_ID, STEM)
      }
  
  val termDidPairs = spark.sparkContext.textFile(documentTermIdsFiles)
      .flatMap(_.split("\\n+"))                     //split each line
      .map{ line =>
          val items = line.split("  ")              //split in two spaces -> (doc_id  term_id, weight term_id, weight)
          val termId_weight_list = items(1).split(" ").toList      //split in one space ->take each term_id,weight as a list
          //split each element in colon (:) , assign indices in each element
          //("term_id",0), (weight, 1) and from them take only the term_id
          //filter the indice % 2 == 0 i.e. only the ("term_id",0) satisfy the predicate, and after take the 1st item i.e. the term_id
          val term_id = termId_weight_list.flatMap(_.split(":")).zipWithIndex.filter(_._2 % 2 == 0).map(_._1)

          (items(0),term_id)        //doc_id , List(term_id)
      }.flatMap{line =>
          val doc_id = line._1
          val  myList = line._2
          val pair = myList.map(term_ID => (term_ID, doc_id))
          (pair)
      }
  //val termDidGrouped = termDidPairs.groupByKey()    //group by term_id
  
  val termDidOccurences = termDidPairs.countByKey() // [Term_id, Occurences] a.k.a. DOC(T) of term_id
  
//    val catTermIntersected1 = catDidGrouped.map{
//        elem =>
//            val catDids = elem._2.toSet
//            val termDids = termDidGrouped.map( pair  => pair._2)
//            val tsi2 = termDidGrouped.map( pair  => pair._1)
//            val tsi1 = termDids.foreach(x => x.toSet.intersect(catDids))
//            (elem._1, tsi2, tsi1)
//         //   val tsi = catDids.map(x => x.intersect(termDids))
//    }
//

/**
* 3. Calculate DOC(T) Λ DOC(C)
*/
  
    //swap into did, cat
    //swap into did, term
    //join -> did, (cat, term)
    //swap into (cat, term_id), did
    //[(cat, term_id), Occurrences] a.k.a. DOC(T) Λ DOC(C)
  val catTermIntersected = catDidPairs.map(_.swap).join(termDidPairs.map(_.swap)).map(_.swap).countByKey()
  
/**
*  4. Calculate Jaccard Index for each (category, term)
*/
  
  val termidStemMap = termidStemList.collectAsMap()  //turn this rdd into  key -> value
  
  val jaccardIndex = catTermIntersected.map{
      item =>                                       //each item (cat, term_id), Occurrences
          val cat = catDidOccurences(item._1._1)    //DOC(C)
          val term = termDidOccurences(item._1._2)  //DOC(T)
          val common = item._2                      //DOC(T) Λ DOC(C)
          val stem = termidStemMap(item._1._2)
//            val stem = termStemMap.filter(x => x._1 == item._1._2).map(x => x._2)
          val res: Float = common.toFloat / (cat + term - common)
//          (item._1._1, cat, item._1._2, stem, res)  //category, DOC(C), term_id, stem, jacc_index
          (item._1._1, stem, res)  //category, stem, jacc_index
  }
  
    val rdd_to_save = spark.sparkContext.parallelize(jaccardIndex.toSeq)
    
    val path = new Path(outputPath)
    
    if (fs.exists(path)) {
        fs.delete(path, true)
    }
    rdd_to_save.saveAsTextFile(outputPath)
    
    
//
//    val firstElements = termDidPairs.take(2)
//    firstElements.foreach(println)
//
//    val firstElements2 = termDidGrouped.take(2)
//    firstElements2.foreach(println)
//    val firstElements3 = catDidOccurences.take(2)
//    firstElements3.foreach(println)
//
//  val firstElements4 = termDidOccurences.take(2)
//  firstElements4.foreach(println)
//  val firstElements5 = termidStemMap.take(3)
//  firstElements5.foreach(println)
//  val firstElements6 = jaccardIndex.toList.sortBy(-_._3).take(30)
//  firstElements6.foreach(println)
  
  // Stop SparkSession
  spark.stop()
}