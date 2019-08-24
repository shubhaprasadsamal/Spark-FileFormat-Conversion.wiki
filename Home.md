Welcome to the Spark-FileFormat-Conversion wiki!




### Assignment -1 (saveAsSequenceFile format)

#### Save the RDD as sequence file :

import org.apache.hadoop.io._ (optional in ItVersity Lab)

val ordersRDD = sc.textFile("file:///home/shubhaprasadsamal/data/retail_db/orders")

val ordersRDDMapSeq = ordersRDDMap.saveAsTextFile("/user/shubhaprasadsamal/data/RDDText/orders")

* create Key,value pair of RDD in order to save as sequence file:

val ordersRDDMap = ordersRDD.map(x => (x.split(",")(0).toInt,x))

val ordersRDDMapSeq = ordersRDDMap.saveAsSequenceFile("/user/shubhaprasadsamal/data/RDDSeq/orders")



### Assignment - 2 (SequenceFile format)

* int -> classOf[IntWritable], float -> classOf[FloatWritable], long -> classOf[LongWritable],text -> classOf[Text]

#### read the Sequencefile:

import org.apache.hadoop.io._

val ordersseqRDD = sc.sequenceFile("/user/shubhaprasadsamal/data/RDDSeq/orders", classOf[IntWritable], classOf[Text])

Try see the result



### Assignment - 3 (SequenceFile format)

#### write the file into sequence file without key

import org.apache.hadoop.io._

val ordersRDD = sc.textFile("file:///home/shubhaprasadsamal/data/retail_db/orders")

val ordersRDDMap = ordersRDD.map(rec => (NullWritable.get(),rec))

val ordersRDDMapSeq = ordersRDDMap.saveAsSequenceFile("/user/shubhaprasadsamal/data/RDDSeq/OrdersNoKey")


### Assignment - 4 (SequenceFile format)

#### Read the sequence file which has no Key:

import org.apache.hadoop.io._

val ordersRDD = sc.textFile("file:///home/shubhaprasadsamal/data/retail_db/orders")

val ordersRDDMap = ordersRDD.map(rec => (NullWritable.get(),rec))

val ordersRDDMapSeq = ordersRDDMap.saveAsSequenceFile("/user/shubhaprasadsamal/data/RDDSeq/OrdersNoKey")

val ordersSeqRDD = sc.sequenceFile("/user/shubhaprasadsamal/data/RDDSeq/OrdersNoKey",classOf[NullWritable],classOf[Text])

val ordersSeqRDDMap = ordersSeqRDD.map(rec => rec._2.toString())

ordersSeqRDDMap.take(10).foreach(println)



### Assignment - 5 (SequenceFile using saveAsHadoopFile) - Created a ticket for this request

#### Write sequence file by using saveAsHadoopFile:


val ordersRDD = sc.textFile("file:///home/shubhaprasadsamal/data/retail_db/orders")

import org.apache.hadoop.io._

val ordersRDDMap = ordersRDD.map(x => (new IntWritable(x.split(",")(0).toInt),new Text(x)))

ordersRDDMap.saveAsNewAPIHadoopFile("/user/shubhaprasadsamal/data/RDDHadoopFile/orders")


### Assignment - 6 (SequenceFile using saveAsHadoopFile) - Created a ticket for this request

#### Read the sequence file by using saveAsHadoopFile:





CCA 175 Preparation:
***





**1) Avro Format:  Compression**
        Import com.databricks.spark.avro._   //Only for scala

Scala Read an avro: sqlContext.read.avro(“/user/cloudera/avroFile”)
Python  Read an avro: sqlContext.read.format("com.databricks.spark.avro").load("filePath")


            Supported compression: uncompressed, snappy, deflate (a -> USD)

sqlContext.setConf("spark.sql.avro.compression.codec","uncompressed")

sqlContext.setConf("spark.sql.avro.compression.codec","snappy")


sqlContext.setConf("spark.sql.avro.compression.codec","deflate")

sqlContext.setConf(“spark.sql.avro.deflate.level”, “5”)


Python/Scala Write an avro:
df.write.format("com.databricks.spark.avro").save("output dir")


To Verify output data:
For avro format: 1) avro-tools getmeta fullPathOfAvroFileInHDFS

//OR download the file and provide local file system path

2) Hadoop fs -cat <file in hdfs> | head



Note: 1) Gzip is not supported. 2) Cloudera: No default compression defined for avro.  

3) example full hdfs path for avro file : hdfs://quickstart.cloudera:8020/practice/order_items_avro/part-r-00001-d1ab8124-ec3d-4673-a119-2c2f24f626c2.avro

4) Verify compression using: sqlContext.getConf(“spark.sql.avro.compression.codec”)  



**2) ORC Format:  Compression**


Supported compression: none, zlib, snappy (o -> ZNS)

none, zlib, snappy

We have to use a create table approach if we need to have specific compression apart from ZLIB for ORC file format while writing.


Scala/Python read an ORC: sqlContext.read.orc(“path to location”)

sqlContext.sql(“CREATE TABLE orders_orc_hive STORED AS orc LOCATION ‘/user/hive/warehouse/tableName’ TBLPROPERTIES(‘orc.compress’=’SNAPPY’) as SELECT * from order_orc”) //where order_orc is a table created via registerTempTable(“order_orc”)

Scala write ORC table without compression:
import org.apache.spark.sql.SaveMode

            productDF.write.mode(SaveMode.Overwrite).format(“orc”).saveAsTable(“prd_orc_table”)


Scala Write an RDD to ORC format:
dataRDD.toDF().write.format("orc").save("/path/to/save/file")



To Verify output data:
For ORC format: 1)  hive --orcfiledump pathoforcfile

//OR download the file and provide local file system path

2) Hadoop fs -cat <file in hdfs> | head


Note: 1) default compression for ORC :  zlib.

          2) As of now, Compression only works with SparkSQL create query.


**3) Parquet Format:  Compression**


Read parquet in scala: val df = sqlContext.read.parquet("hdfspath/file/")
Read parquet in python: df = spark.read.parquet("hdfspath/file/")


Supported compression: uncompressed, snappy, gzip (p -> SGU)


sqlContext.setConf("spark.sql.parquet.compression.codec", "uncompressed");

sqlContext.setConf("spark.sql.parquet.compression.codec", "snappy");

sqlContext.setConf("spark.sql.parquet.compression.codec", "gzip");



Scala write a parquet file:
resultDF.write.parquet(“output_file_location_in_hdfs”)

resultDF.write.mode(SaveMode.Overwrite).parquet(“result_parquet_file”)


Scala write a parquet table
import org.apache.spark.sql.SaveMode

resultDF.write.mode(SaveMode.Overwrite).format(“parquet”).saveAsTable(“parquet_tbl”)


Python write a parquet file: resultDF.mode(“overwrite”).parquet(“output_file_location_in_hdfs”)
resultDF.write.parquet(““output_file_location_in_hdfs”)


To Verify output data:
For Parquet format: 1) hadoop parquet.tools.Main meta pathToParquetFileInHDFS

2) Hadoop fs -cat <file in hdfs> | head



Note: 1) default compression for parquet: gzip.

 2) Verify using: sqlContext.getConf(“spark.sql.parquet.compression.codec”)  


**4) Text file type:**


Python/Scala read text file:
sc.textFile(“/user/cloudera/Problem/file1.txt”)


Python/Scala write text file:
resRDD.saveAsTextFile("/user/cloudera/Problem/resText")


Scala write text file with compression:
import org.apache.hadoop.io.compress.GzipCodec

resRDD.saveAsTextFile("/user/cloudera/Problem/resTextCompressed",classOf[GzipCodec])


Scala write dataframe to text file: (delim comma (,) )
resDF.rdd.map(x => x.mkString(“,”)).saveAsTextFile("/user/cloudera/Problem/DFtoText")


Using Databricks package: (won’t work without this package)

spark-shell --packages com.databricks:spark-csv_2.10:1.4.0

resDF.write.format(“com.databricks.spark.csv”).option(“header”, “true”).save(“filePath”)


Python write dataframe to text file: (delim comma (,) )
jsonFile.rdd.map(lambda x: ",".join(map(str, x))).saveAsTextFile("/user/cloudera/DFtoText")

        

Using Databricks package: (won’t work without this package)

pyspark --packages com.databricks:spark-csv_2.10:1.4.0

resDF.write.format(“com.databricks.spark.csv”).option(“header”, “true”).save(“filePath”)

jsonFile.write.format('com.databricks.spark.csv').save("/user/cloudera/tempFile/Exp")


To Verify output data:
1) Hadoop fs -cat <file in hdfs> | head


**5) Sequence file type (Only works with Pair RDD):**


Python/Scala read sequence file:
Read: sc.sequenceFile(“hadoopCca175/problem”)


Python write sequence file:
nonEmpty_lines.map(lambda line: (None, line)).saveAsSequenceFile(“Cca175/seqEx”, "org.apache.hadoop.io.compress.GzipCodec")


Scala write sequence file:
val v = sc.parallelize(Array(("owl",3), ("gnu",4), ("dog",1), ("cat",2), ("ant",5)), 2)

v.saveAsSequenceFile("hd_seq_file", Some(classOf[org.apache.hadoop.io.compress.SnappyCodec])

Or

just use: classOf[org.apache.hadoop.io.compress.SnappyCodec]


To Verify output data:
1) Hadoop fs -cat <file in hdfs> | head



**6) JSON file type:**


Python/Scala Read Json:-  
employeeDF = sqlContext.read.json(“employee.json”)


Python Write a JSON:-
employeeDF.toJSON().saveAsTextFile(“employee1”)


Scala Write a JSON :-
empoyeeDF.write.json("employee2")


Scala write Json with Compression :-

import org.apache.hadoop.io.compress.GzipCodec

            empoyeeDF.toJSON.saveAsTextFile("/tmp/jsonRecords", classOf[GzipCodec])


Python write Json with Compression

empJSON.toJSON().saveAsTextFile("/user/cloudera/jsonGzip",compressionCodecClass="org.apache.hadoop.io.compress.GzipCodec")


To Verify output data:
1) Hadoop fs -cat <file in hdfs> | head