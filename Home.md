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