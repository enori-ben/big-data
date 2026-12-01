# TP07 - Hadoop MapReduce and Streaming
## Practical Work Report

### 1. Introduction

The objective of this practical work was to understand Apache Hadoop, HDFS, YARN, MapReduce, and Hadoop Streaming. Python mapper and reducer scripts were used to process text and CSV datasets.

### 2. Task 2 - WordCount

The WordCount application was implemented using Python mapper and reducer scripts with Hadoop Streaming.

The mapper tokenizes each line, converts words to lowercase, and emits key-value pairs in the form (word, 1). The reducer groups identical words and calculates their total frequency.

The Streaming job completed successfully with:
- 5 input lines.
- 33 mapper output records.
- 19 final output records.
- 1 map task and 1 reduce task.
- 0 failed shuffles.

The Streaming implementation converts words to lowercase, so words such as "Big" and "big" are counted together.

### 3. Task 3 - Campus Event Analytics

A CSV dataset containing 12 event records was processed.

**A. Check-ins by department**

| Department | Check-ins |
|---|---:|
| Computer Science | 3 |
| Mathematics | 3 |
| Physics | 3 |

**B. Events by type**

| Event type | Count |
|---|---:|
| check-in | 9 |
| library-entry | 1 |
| open-course | 2 |

**C. Late check-ins**

Four check-ins occurred after 08:15 UTC:
- S204 - Mathematics - 08:20
- S411 - Computer Science - 08:22
- S204 - Mathematics - 08:30
- S204 - Mathematics - 08:40

The late check-in task used map-only processing with zero reducers.

### 4. Task 4 - MapReduce Experiments

#### Experiment A: One reducer vs. two reducers

The department aggregation was executed with one reducer and then with two reducers.

Both configurations produced the same final counts:
- Computer Science: 3
- Mathematics: 3
- Physics: 3

The two-reducer execution created two output part files. Since the dataset was very small, using two reducers did not necessarily improve execution time because additional task and shuffle overhead can outweigh parallelism benefits.

#### Experiment B: Combiner

The reducer logic was also used as a combiner because it performs addition, which is associative and commutative.

Observed counters:

| Counter | Without combiner | With combiner |
|---|---:|---:|
| Map output records | 9 | 9 |
| Combine output records | Not used | 3 |
| Reduce input records | 9 | 3 |
| Reduce output records | 3 | 3 |
| Reduce shuffle bytes | 159 | 55 |

The combiner reduced the records sent to the reducer from 9 to 3 and reduced shuffle bytes from 159 to 55. This demonstrates how a combiner can reduce network traffic.

#### Experiment C: Map-only processing

The late check-in extraction was executed with zero reducers.

The job used one mapper and produced four records. No reducer-side grouping or aggregation was performed. Map-only processing is useful when each input record can be filtered or transformed independently.

#### Experiment D: Large dataset

A synthetic CSV dataset containing 10,000 data records and one header row was generated and processed.

- Local input size: approximately 548 KB.
- HDFS input size: approximately 545.2 KB.
- Input records reported by Hadoop: 10,001, including the header.
- Map tasks: 1.
- Reduce tasks: 1.
- Map output records: 6,000.
- Reduce output records: 3.
- Elapsed time: approximately 17.8 seconds.

Final results:

| Department | Check-ins |
|---|---:|
| Computer Science | 2001 |
| Mathematics | 1999 |
| Physics | 2000 |

The output counts sum to 6,000, matching the number of check-in records. The execution time is specific to this environment and dataset; it should not be treated as a general performance benchmark.

### 5. Task 5 - YARN Monitoring

YARN was used to monitor MapReduce applications.

The large dataset application was inspected using its application ID. Its final status was:
- State: FINISHED
- Final state: SUCCEEDED
- Progress: 100%

The application list showed zero currently running applications because the submitted jobs had already completed.

### 6. Report Questions

**1. What are the differences between HDFS, YARN, and MapReduce?**

- HDFS stores data across the Hadoop cluster.
- YARN manages cluster resources and schedules applications.
- MapReduce processes data using map and reduce operations.

**2. Describe the MapReduce data flow.**

Input data is read from HDFS and divided into input splits. Mappers process records and emit intermediate key-value pairs. Hadoop partitions, shuffles, and sorts these pairs before sending each key and its values to a reducer. Reducers aggregate the values and write the final output to HDFS.

**3. What are the input and intermediate key-value types in Hadoop Streaming?**

Hadoop Streaming passes input records to the mapper through standard input as text lines. The mapper writes tab-separated text key-value pairs to standard output. In WordCount, an example intermediate pair is:

`hadoop    1`

The reducer receives grouped keys and their values as text.

**4. What is Shuffle and Sort?**

Shuffle and Sort transfers mapper output to reducers, groups records by key, and sorts the keys. All values associated with the same key are sent to the same reducer.

**5. What is the role of the Partitioner?**

The partitioner determines which reducer receives each key. It ensures that identical keys are assigned to the same reducer. If the same key were sent to different reducers, its aggregation could be split and the final result could be incorrect.

**6. Why does a Combiner reduce network traffic?**

A combiner performs local aggregation on mapper output before data is transferred to reducers. This reduces the number of intermediate records sent over the network. It is safe when the operation is suitable for repeated local aggregation, such as sum or count, and is associative and commutative.

**7. Compare one reducer, two reducers, and map-only processing.**

- One reducer: all grouped keys are processed by a single reducer.
- Two reducers: keys are partitioned between two reducers, allowing parallel processing.
- Map-only: no reducer is launched; mapper output is written directly.

In this practical work, one and two reducers produced identical department counts. Map-only processing extracted four late check-ins without grouping.

**8. Why does Hadoop reject an existing output directory?**

Hadoop avoids overwriting existing output because doing so could destroy previous results. Each job must use a new output directory, or the old directory must be removed deliberately before rerunning the job.

**9. How are input splits related to mapper tasks?**

Input splits determine the logical portions of input processed by mappers. Hadoop generally launches one map task per input split, not necessarily one mapper per file. A file can produce multiple splits, and small files may be combined depending on the input format and configuration.

**10. Compare TP06 Spark Structured Streaming with TP07 Hadoop MapReduce.**

- Processing model: Spark Structured Streaming processes continuously arriving data in micro-batches or supported continuous modes, while this TP07 implementation uses batch MapReduce jobs.
- Input source: TP06 used Kafka; TP07 used files stored in HDFS.
- Latency: Streaming is designed for lower-latency processing; batch MapReduce is more suitable for scheduled historical processing.
- State: Streaming queries can maintain state across batches, while the MapReduce jobs here process finite input datasets.
- Use cases: Streaming supports live monitoring and alerts; batch processing supports historical aggregation and large-scale analysis.

**11. Which system is more suitable for continuous campus alerts or nightly historical analysis?**

Spark Structured Streaming is more suitable for continuous campus alerts because it can process incoming events with lower latency. Hadoop MapReduce is suitable for nightly historical analysis because it processes stored datasets in batch jobs.

**12. Describe two problems encountered and their solutions.**

- CSV header and input splits: The small CSV file was initially divided into multiple input splits. A split without the header caused the CSV mapper to fail. The issue was resolved by setting `mapreduce.input.fileinputformat.split.minsize=10000000` for this small dataset, resulting in one split.
- Existing output directories: Hadoop rejected jobs that attempted to write to an output directory that already existed. The solution was to use a fresh output directory for each execution.

### 7. Conclusion

This practical work demonstrated how Hadoop stores and processes data using HDFS, YARN, and MapReduce. Hadoop Streaming allowed Python scripts to perform WordCount and campus event analytics. The experiments also demonstrated reducer parallelism, combiner optimization, map-only processing, large dataset aggregation, and YARN application monitoring.

