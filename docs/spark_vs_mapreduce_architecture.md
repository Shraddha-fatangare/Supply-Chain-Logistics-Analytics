# Apache Spark vs. Hadoop MapReduce: Architectural Benchmark & Interview Guide

**Platform:** Apple Silicon macOS (M4)  
**Workload:** Multi-Metric Logistics Pipeline (10.6M Records, 5 Metropolitan Zones)  
**Target Roles:** Data Engineer, Big Data Developer, Platform Engineer

---

## 1. Architectural Comparison Summary

| Dimension | Hadoop MapReduce | Apache Spark (PySpark) | Engineering Implication |
| :--- | :--- | :--- | :--- |
| **Execution Model** | Two-phase sequential processing (`Map -> Shuffle -> Reduce`). | Multi-stage DAG (Directed Acyclic Graph) of pipelined transformations. | Spark evaluates stages lazily, combining transformations in memory without intermediate materialization. |
| **Intermediate Data Storage** | Forces intermediate map outputs to be serialized and written to physical disk. | Keeps intermediate data in RAM across worker executor partitions (spills to disk only if RAM is exhausted). | Eliminates 80%+ of disk read/write and serialization overhead in iterative workflows. |
| **Optimization Engine** | None. Execution plan is static and determined strictly by mapper/reducer code. | **Catalyst Optimizer** & **Tungsten Engine**. | Automatically pushes predicates down, prunes unused columns, and compiles JVM bytecode on the fly. |
| **Fault Tolerance** | Re-executes failed tasks from disk checkpoints. | Recomputes lost partition lineage from the DAG graph without restarting the whole job. | Minimizes failure recovery overhead in large distributed clusters. |
| **Data Partitioning** | Fixed partitioners (`HashPartitioner`). | Dynamic partitioning (`repartition()`, `coalesce()`, and `partitionBy()`). | Enables physical directory partitioning on disk (`partitionBy("origin_city")`) for instant predicate pruning. |

---

## 2. Key PySpark Optimization Techniques Used in This Project

### 1. Partitioning Strategy (`partitionBy("origin_city")`)
By physically partitioning parquet files by metropolitan area:
```python
df.write.partitionBy("origin_city").parquet("data/processed/spark_partitioned_orders/")
```
Downstream analytical queries filtering for `origin_city = 'Hangzhou'` skip reading the other 4 cities entirely (**partition pruning**), reducing I/O by 60-80%.

### 2. Broadcast Joins (`F.broadcast(dim_city)`)
When joining the large shipment fact table (4.3M rows) with the small city dimension table (5 rows):
* A regular **Shuffle Hash Join** sends data over the network, causing expensive network shuffle latency.
* A **Broadcast Join** copies the tiny 5-row table to all worker nodes once, turning the join into a fast, local in-memory lookup with **zero network shuffle**.

### 3. Avoiding Wide Dependency Shuffles
Transformations like `map()`, `filter()`, and `withColumn()` are **Narrow Transformations** (each input partition contributes to at most one output partition). Wide transformations (`groupBy()`, `join()`, `distinct()`) require data shuffling across the network. We tuned `spark.sql.shuffle.partitions = 8` to match the 8 CPU cores of the Apple Silicon M4 processor, avoiding partition starvation.

---

## 3. High-Frequency Interview Q&A for Data Engineers

### Q1: Why is Apache Spark faster than Hadoop MapReduce?
**Answer:**
1. **In-Memory Computing:** MapReduce writes intermediate map spill partitions to local disk and reads them back across the network during the reduce phase. Spark pipelines transformations in memory via Tungsten binary storage.
2. **DAG Pipelining:** Spark chains multiple operations (e.g. `filter ➔ map ➔ project`) into a single execution stage without materializing intermediate results.
3. **Catalyst Optimization:** Spark inspects the entire SQL/DataFrame query plan to reorder operations, push filters down to storage (Parquet column pruning), and eliminate unnecessary computations.

### Q2: What is the difference between `repartition()` and `coalesce()` in Spark?
**Answer:**
* `repartition(N)` triggers a full shuffle across the cluster to evenly redistribute data into $N$ partitions (useful when scaling up or fixing partition data skew).
* `coalesce(N)` decreases the number of partitions without a full shuffle by merging adjacent partitions together on existing executors (dramatically faster when reducing output file count).

### Q3: When should you still use Hadoop MapReduce instead of Spark?
**Answer:**
MapReduce remains viable for batch archiving, cold storage data migrations, or massive linear batch scans where dataset size vastly exceeds available cluster RAM and in-memory DAG caching provides no iterative benefit. In our project, MapReduce serves as the foundational baseline against which Spark's performance gains are measured.
