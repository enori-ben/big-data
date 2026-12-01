# TP07 - Hadoop MapReduce and Streaming

## Overview
This practical work explores Apache Hadoop, HDFS, YARN, MapReduce, and Hadoop Streaming with Python.

The project includes:
- WordCount using Hadoop Streaming.
- Campus event analytics using CSV data.
- Comparison of one reducer and two reducers.
- Combiner experiment.
- Map-only processing.
- Large dataset processing with 10,000 records.
- YARN application monitoring.

## Requirements
- Ubuntu on WSL2
- Java 17
- Hadoop 3.5.0
- Python 3
- Hadoop Streaming JAR

## Project Structure
```text
TP07/
├── data/
│   ├── wordcount.txt
│   ├── campus_events.csv
│   └── campus_events_large.csv
├── src/
│   ├── wc_mapper.py
│   ├── wc_reducer.py
│   ├── campus_mapper.py
│   └── campus_reducer.py
├── report/
│   ├── main.tex
│   └── screenshots/
├── TP07_report.pdf
├── report.md
├── TP07-report.zip
└── README.md
```

## Environment Setup
Start Hadoop services:

```bash
start-dfs.sh
start-yarn.sh
```

Set the Streaming JAR path:

```bash
export STREAMING_JAR="$HADOOP_HOME/share/hadoop/tools/lib/hadoop-streaming-3.5.0.jar"
```

Create the HDFS project directory:

```bash
hdfs dfs -mkdir -p /user/$USER/tp07
```

## Task 2 - WordCount

Upload the input file:

```bash
hdfs dfs -mkdir -p /user/$USER/tp07/input
hdfs dfs -put -f data/wordcount.txt /user/$USER/tp07/input/
```

Run WordCount with Hadoop Streaming:

```bash
hadoop jar "$STREAMING_JAR" \
  -files src/wc_mapper.py,src/wc_reducer.py \
  -mapper "python3 wc_mapper.py" \
  -reducer "python3 wc_reducer.py" \
  -input /user/$USER/tp07/input/wordcount.txt \
  -output /user/$USER/tp07/wordcount-streaming-output
```

Display the result:

```bash
hdfs dfs -cat /user/$USER/tp07/wordcount-streaming-output/part-*
```

## Task 3 - Campus Event Analytics

Upload the CSV file:

```bash
hdfs dfs -mkdir -p /user/$USER/tp07/campus-input
hdfs dfs -put -f data/campus_events.csv /user/$USER/tp07/campus-input/
```

The CSV mapper uses a header, so the small input is processed as one split using:

```bash
-D mapreduce.input.fileinputformat.split.minsize=10000000
```

### A. Check-ins by department

```bash
hadoop jar "$STREAMING_JAR" \
  -D mapreduce.input.fileinputformat.split.minsize=10000000 \
  -files src/campus_mapper.py,src/campus_reducer.py \
  -mapper "python3 campus_mapper.py --mode department" \
  -reducer "python3 campus_reducer.py" \
  -input /user/$USER/tp07/campus-input/campus_events.csv \
  -output /user/$USER/tp07/campus-dept-output
```

### B. Events by type

Use the same command, replacing the mapper argument with:

```bash
-mapper "python3 campus_mapper.py --mode event_type"
```

Use a new output directory for this run.

### C. Late check-ins

```bash
hadoop jar "$STREAMING_JAR" \
  -D mapreduce.input.fileinputformat.split.minsize=10000000 \
  -D mapreduce.job.reduces=0 \
  -files src/campus_mapper.py \
  -mapper "python3 campus_mapper.py --mode late" \
  -input /user/$USER/tp07/campus-input/campus_events.csv \
  -output /user/$USER/tp07/campus-late-output
```

## Task 4 - MapReduce Experiments

The following experiments were completed:

- **Experiment A:** Compared one reducer with two reducers.
- **Experiment B:** Added a combiner and compared MapReduce counters.
- **Experiment C:** Ran late check-in extraction with zero reducers.
- **Experiment D:** Processed a generated CSV dataset containing 10,000 data records.

The large dataset was uploaded to:

`/user/enori/tp07/campus-large-input/campus_events_large.csv`

The aggregation output was:

```text
Computer Science    2001
Mathematics         1999
Physics             2000
```

The job used one mapper and one reducer. The measured elapsed time was approximately 17.8 seconds.

## Task 5 - YARN Monitoring

Applications can be monitored with:

```bash
yarn application -list
yarn application -status APPLICATION_ID
```

HDFS output directories can be inspected with:

```bash
hdfs dfs -ls /user/$USER/tp07
```

## Notes
- Each MapReduce job must use a new output directory because Hadoop does not overwrite existing output directories.
- The small campus CSV file was processed as one input split to ensure the CSV header was available to the mapper.
- The campus department counts from the provided dataset are 3, 3, and 3.
- The combiner reduced the records sent to the reducer in the experiment.
- The two-reducer experiment produced the same final department counts as the one-reducer experiment.
- The map-only job performed filtering without reducer-side grouping.

## Report and Screenshots
The final report is available as `TP07_report.pdf`.
The LaTeX source is `report/main.tex`, and execution screenshots are stored in `report/screenshots/`.

## Author
Hadoop MapReduce Practical Work - TP07
