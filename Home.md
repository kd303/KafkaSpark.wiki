#Kafka and Spark Streaming Tunning
These are my random observation from multiple articles, reading, thinking and experimenting with actual stuff.
I am novice and don't claim to be expert, by any means if you come across this page and think that somethings are wrong, clarification needed - by all means please reach out!

## Kafka-Spark tuning parameters 

following are the basics if you are using Direct approach for consuming the streams:

1. **BlockInterval (spark.streaming.blockInterval)**:
   - Time in sec or miliseconds - basically Interval in which data is received. On its own this parameter may or may not have any impact - its tells you at what interval the data should be read off the stream.

2. **spark.streaming.kafka.maxRatePerPartition**
 - Control number of messages in a partition, for a mutli-partition RDD it is important if your partitions are of similiar size for obvious reason. This is basically number of messages per second.
   so total number of messages in a partition = maxRate * (blockInterval in sec)
Depending on your size of messages and complexity in processing set this interval. Ofcourse not of forget memory requirements etc.
- spark.streaming.backpressure.enabled - backpressure controlls the rate directly received and it is capped by maxRatePerPartition 
 
3. **Total cores/executors**
 - with Yarn you need to provide total cores with _spark.executor.instances_ and disables dynamic allocation _(spark.dynamicAllocation.enabled )_
 - Parameters _num-executors_ and _executor-cores_ specifies total number of executor cores available to the job (num-executors * executor-cores)

Job Tuning Tips:

- look at Spark UI, look at the time taken for each stage
- Time taken for completing each stage should be lower then blockInterval, so typically keep stagetime < 90% batchInterval to keep some room for processing issues 



Things to remember(Direct approach):
* Spark Streaming will create as many RDD partitions as there are Kafka partitions to consume, which will all read data from Kafka in parallel. So there is a one-to-one mapping between Kafka and RDD partitions, which is easier to understand and tune.
* Better for message retention as no WAL required based on Receiver approach.
* Direct approach there is a small chance some records may get consumed twice under some failures. This occurs because of inconsistencies between data reliably received by Spark Streaming and offsets tracked by Zookeeper. 
* Note that one disadvantage of this approach is that it does not update offsets in Zookeeper, hence Zookeeper-based Kafka monitoring tools will not show progress. However, you can access the offsets processed by this approach in each batch and update Zookeeper yourself 
