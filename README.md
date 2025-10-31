# 🧩 MongoDB Record Processor

A robust and resumable **batch record processor** built on Node.js and MongoDB — designed to handle **10 millions+ documents safely and efficiently**.  
It processes records in chunks, updates them in bulk, and maintains progress checkpoints to allow recovery after crashes or restarts.

---

## 🚀 Summary

This project demonstrates how to:

- Process **large datasets (10M+)** using MongoDB cursors

- Use **bulkWrite()** efficiently with controlled concurrency

- Implement **checkpoint-based resume capability** in MongoDB

- Track **memory usage, GC activity, and system stability**

- Avoid cursor timeouts, memory leaks, and database lock issues

---

## 🧠 Major Challenges & How We Solved Them

### 1. Handling Massive Data (10M+ Documents)

**Problem:** Full scans or large writes caused memory pressure and slowdowns.  
**Solution:**

- Used **MongoDB cursors** with `.batchSize()` and `.limit()` to stream data efficiently.
- Wrote in **bulk batches** (1K at a time) with `{ ordered: false }` to maximize parallelism.

---

### 2. Ensuring Crash Recovery

**Problem:** If the process stopped midway, it restarted from zero.  
**Solution:**

- Introduced **checkpointing** in a separate collection.
- Each run reads `lastProcessedId` and resumes exactly where it left off.

---

### 3. Avoiding Cursor Expiry

**Problem:** MongoDB kills idle cursors after ~10 minutes.  
**Solution:**

- Explicitly closed cursors using `await cursor.close()` after each chunk.
- Prevented stale cursors from consuming server memory.

---

### 4. Preventing Memory Leaks

**Problem:** Long-running batch jobs can slowly grow heap usage.  
**Solution:**

- Added periodic memory checks:

  ```js
  if (growth > this.GC_THRESHOLD_MB && global.gc) global.gc();
  ```

  5. Reducing DB Load

Problem: Continuous writes caused performance dips.
Solution:

Added small “breather pauses” (await this.sleep(this.BREATHER_MS)) between chunks to give MongoDB time to flush writes.

## ⚙️ How It Works

1. Fetches records in chunks (`CHUNK_SIZE`, e.g. 100K)

2. Processes updates in small batches (`BATCH_SIZE`, e.g. 1K)

3. Saves progress to a `checkpoints` collection after each chunk:
   ```js
   {
     jobName: "recordProcessor",
     lastProcessedId: "671f3a0c4a9f8b5d0e3c1234",
     updatedAt: ISODate(...),
     processedCount: 120000,
     chunksCompleted: 12
   }
   ```
   On restart, resumes automatically from the last saved \_id.

⚡ Key Features

✅ Resumable Execution — restarts from the last checkpoint

⚙️ Bulk Updates with Backpressure — prevents DB overload

💾 Memory-Aware Processing — periodic GC and monitoring

🧱 Cursor Management — avoids 10-min timeout and leaks

📊 Real-time Progress Logging — shows rate, chunks, and memory

🧠 What We Learned

ordered: false in bulkWrite allows parallel write execution and prevents single-document failure from stopping the batch.

Using writeConcern: { w: 1 } balances speed and durability by waiting only for primary acknowledgment.

Explicitly closing cursors and chunking operations prevents \*\*cursor timeouts

---

Other points :

Cursors are not simple iterators — they have lifecycles, idle timers, and server memory footprints.

Bulk operations with { ordered: false, writeConcern: { w: 1 } } balance performance and safety.

Checkpoints transform long-running ETL tasks into resumable, fault-tolerant jobs.

Memory observation in Node.js is crucial for large-scale data processing.

MongoDB’s strength lies in streaming and batching, not single massive queries.
