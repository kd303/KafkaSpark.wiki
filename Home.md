# Kafka and Spark Streaming Tuning
These are my random observation from multiple articles, reading, thinking and experimenting with actual stuff. Some things are shamelessly lifted from some articles - so if you want to do the same - please feel free.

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

4.  spark.executor.heartbeatInterval 
- due to high disk utilisation by Kafka, Spark, GC pauses a RPCTimeout exception occurs, increase the timeout to 10-20secs as workaround.(SPARK-14140)

##Tips for setting numOfExecutors and Cores

1. **noOfCores** - number of cores available is equivalent to number of task an executor can run.
So we might think, more concurrent tasks for each executor will give better performance.  HDFS client has trouble with tons of concurrent threads. A rough guess is that at most five tasks per executor can achieve full write throughput, so it’s good to keep the number of cores per executor below that number. So stick this to 5.

This number came from the ability of executor and not from how many cores a system has. So the number 5 stays same
even if you have double(32) cores in the CPU.

2. **No of executors**

max number of executors per node = (total available cores per node - total number of cores available per executor )
If you are using 
for a 16 core node,
3 executors are max (5 can be max)
Total executor = max executor * number of nodes in cluster
 - 1 executor is assigned to Yarn AM (application manager)
 - 1 executor is assigned kafka receiver (if you are not using direct approach)

_Kafka perspective_ 
number of possible parallel RDD partition can be processed in parallel = (number of topics * number of partition per topic)

_No of executors_ 

Check number of task you have in executor, ideally number of parallel task is equivalent to number of cores. and number of partitions will decide number of task can be run in parallel.

_Kafka perspective_
Num of partitions = topic * number of partition 
number of partitions can be equivalent to number of task and hence that number of cores available to the job.

3. **Total memory for executors**

Total available memory per executor(spark.executor.memory) = Total memory per node / max executor per node

Overhead memory required by Yarn when requesting full memory. Calculated as following:
overhead memory per executor = max(384, .07{spark.memory.fraction} * spark.executor.memory)
total available memory per executor (spark.executor.memory) = spark.executor.memory - overhead memory per executor

The memory available to each task is (spark.executor.memory * spark.shuffle.memoryFraction * spark.shuffle.safetyFraction)/spark.executor.cores. 

##Job Tuning Tips:

- look at Spark UI, look at the time taken for each stage
- Time taken for completing each stage should be lower then blockInterval, so typically keep stagetime < 90% batchInterval to keep some room for processing issues 



Things to remember(Direct approach):
* Spark Streaming will create as many RDD partitions as there are Kafka partitions to consume, which will all read data from Kafka in parallel. So there is a one-to-one mapping between Kafka and RDD partitions, which is easier to understand and tune.
* Better for message retention as no WAL required based on Receiver approach.
* Direct approach there is a small chance some records may get consumed twice under some failures. This occurs because of inconsistencies between data reliably received by Spark Streaming and offsets tracked by Zookeeper. 
* Note that one disadvantage of this approach is that it does not update offsets in Zookeeper, hence Zookeeper-based Kafka monitoring tools will not show progress. However, you can access the offsets processed by this approach in each batch and update Zookeeper yourself 
