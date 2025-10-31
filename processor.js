// recordProcessor.js
const { MongoClient, ObjectId } = require('mongodb');
const { getLastProcessedId, saveLastProcessedId, clearCheckpoint } = require('./checkpoint');

class RecordProcessor {
    constructor(uri, dbName, collectionName, jobName, opts = {}) {
        this.uri = uri;
        this.dbName = dbName;
        this.collectionName = collectionName;
        this.jobName = jobName;

        // Tunables (override via opts)
        this.CHUNK_SIZE = opts.CHUNK_SIZE || 100000;   // how many docs to consume per chunk
        this.BATCH_SIZE = opts.BATCH_SIZE || 1000;     // how many updates in one bulkWrite
        this.CHECKPOINT_EVERY_CHUNKS = opts.CHECKPOINT_EVERY_CHUNKS || 1; // persist checkpoint after each chunk
        this.RETRY_ATTEMPTS = opts.RETRY_ATTEMPTS || 3;
        this.RETRY_DELAY_MS = opts.RETRY_DELAY_MS || 500; // backoff base
        this.BREATHER_MS = opts.BREATHER_MS || 1000; // delay between chunks
        this.GC_THRESHOLD_MB = opts.GC_THRESHOLD_MB || 200; // memory growth threshold to force gc if available

        this.stats = {
            totalProcessed: 0,
            chunksCompleted: 0,
            startTime: null,
            lastMemoryCheckMB: null
        };
    }

    async connect() {
        this.client = await MongoClient.connect(this.uri, {
            // tune pool size if you will parallelize
            // maxPoolSize: 50
        });
        this.db = this.client.db(this.dbName);
        this.collection = this.db.collection(this.collectionName);

        // Ensure checkpoints collection has an index for quick lookups
        await this.db.collection('checkpoints').createIndex({ jobName: 1 }, { unique: true });

        console.log('✅ Connected to MongoDB');
    }

    async disconnect() {
        if (this.client) {
            await this.client.close();
            console.log('✅ Disconnected from MongoDB');
        }
    }

    logProgress(chunkCount) {
        const elapsedSec = Math.max(1, (Date.now() - this.stats.startTime) / 1000);
        const rate = (this.stats.totalProcessed / elapsedSec).toFixed(2);
        const memoryMB = (process.memoryUsage().heapUsed / 1024 / 1024).toFixed(2);

        console.log(`📊 Progress: Chunk processed: ${chunkCount}
            Total processed: ${this.stats.totalProcessed}
            Rate: ${rate} rec/s
            Memory: ${memoryMB} MB
            Chunks completed: ${this.stats.chunksCompleted}`);
    }

    // Helper: sleep
    sleep(ms) {
        return new Promise((res) => setTimeout(res, ms));
    }

    // Helper: robust bulkWrite with simple retry/backoff
    async safeBulkWrite(ops) {

        // it can be a reason bulk write can fail so trying it few times 


        for (let attempt = 1; attempt <= this.RETRY_ATTEMPTS; attempt++) {
            try {
                const start = Date.now();
                const res = await this.collection.bulkWrite(ops, {
                    ordered: false,   // making possible bulk write operation can perform in any order 
                    writeConcern: { w: 1 }   // writting only to primary node 
                    // ! Need to check how to create and secondary mongodb nodes 
                });
                const dur = Date.now() - start;
                return res;
            } catch (err) {
                console.warn(`bulkWrite failed (attempt ${attempt}):`, err.message || err);
                if (attempt < this.RETRY_ATTEMPTS) {
                    await this.sleep(this.RETRY_DELAY_MS * attempt);
                    continue;
                }
                // After retries fail, rethrow
                throw err;
            }
        }
    }

    async processChunk(lastId) {
        const query = lastId ? { _id: { $gt: lastId } } : {};

        // pointer in the collection -----
        const cursor = this.collection
            .find(query)
            .sort({ _id: 1 })
            .limit(this.CHUNK_SIZE)
            .batchSize(this.BATCH_SIZE);

        let batch = [];
        let chunkCount = 0;
        let currentLastId = lastId;

        const startMemory = process.memoryUsage().heapUsed;
        this.stats.lastMemoryCheckMB = startMemory / 1024 / 1024;

        try {
            while (await cursor.hasNext()) {
                const record = await cursor.next();


                // operation which we are going to perform 

                // i think than batch is array which have the number of operations which we are going to perform so 
                // if there are 10M records then batch will not have 10M operation 
                // it will have only 100k operations in 1 batch 
                batch.push({
                    updateOne: {
                        filter: { _id: record._id },
                        update: {
                            $set: {
                                processed: true,
                                processedAt: new Date()
                            }
                        }
                    }
                });



                currentLastId = record._id; // Smartly using _id key 

                if (batch.length === this.BATCH_SIZE) {
                    await this.safeBulkWrite(batch);
                    batch = []; // free memory
                    chunkCount += this.BATCH_SIZE;
                    this.stats.totalProcessed += this.BATCH_SIZE;

                    // memory check + optional GC

                    // NODEJS used to run GC manually sometime can lead up to high memory storage in memory 

                    // it can be because of internal cursor buffers 
                    // promise queues waiting for to resolve 


                    // checking after each 1 batch operation i.e 100K writes 
                    if (this.stats.totalProcessed % 100000 === 0) {
                        const currentMemoryMB = process.memoryUsage().heapUsed / 1024 / 1024;
                        const growth = currentMemoryMB - this.stats.lastMemoryCheckMB;
                        console.log(`Memory check: ${currentMemoryMB.toFixed(2)} MB (growth ${growth.toFixed(2)} MB)`);

                        // if it's exceed the limit force to do it manually
                        if (global.gc && growth > this.GC_THRESHOLD_MB) {
                            console.log('Forcing GC due to memory growth');
                            global.gc();
                        }
                        this.stats.lastMemoryCheckMB = currentMemoryMB;
                    }

                    if (chunkCount % 10000 === 0) {
                        console.log(`  ... ${chunkCount} records in current chunk`);
                    }
                }
            }

            // remaining items
            if (batch.length > 0) {
                await this.safeBulkWrite(batch);
                this.stats.totalProcessed += batch.length;
                chunkCount += batch.length;
                batch = [];
            }
        } finally {

            try { await cursor.close(); } catch (e) { /* ignore */ }

            // in end finally manually closing the cursor 
        }

        return { chunkCount, lastId: currentLastId };
    }

    // main runner
    async run() {
        try {

            // Connecting to db 
            await this.connect();
            this.stats.startTime = Date.now();


            // finding the last id can be something in case of ''
            let lastId = await getLastProcessedId(this.db, this.jobName);
            if (lastId) {
                console.log(` Resuming from ID: ${lastId}`);
            } else {
                console.log('Starting from beginning');
            }

            while (true) {
                console.log(`--- Processing chunk ${this.stats.chunksCompleted + 1} ---`);
                const { chunkCount, lastId: newLastId } = await this.processChunk(lastId);

                // Save checkpoint after each chunk (or based on config)
                if (newLastId) {
                    await saveLastProcessedId(this.db, newLastId, this.jobName, this.collectionName, {
                        totalProcessed: this.stats.totalProcessed,
                        chunksCompleted: this.stats.chunksCompleted + 1
                    });
                }

                this.stats.chunksCompleted++;

                // For  logging 
                this.logProgress(chunkCount);

                // done if chunk smaller than CHUNK_SIZE (no more docs)
                if (chunkCount < this.CHUNK_SIZE) {
                    console.log(' All records processed!');
                    break;
                }

                lastId = newLastId;

                // small pause to let DB breathe 

                // to reduce the db stress because bulk write is heavy operation ideal around 1s 

                // saving mongodb from going to high-write pressure state 

                await this.sleep(this.BREATHER_MS);
            }

            const totalTimeMin = ((Date.now() - this.stats.startTime) / 1000 / 60).toFixed(2);
            console.log(`Complete! Processed ${this.stats.totalProcessed} records in ${totalTimeMin} minutes`);
        } catch (err) {
            console.error(' Processing failed:', err);
            throw err;
        } finally {

            // disconnecting the connection 
            await this.disconnect();
        }
    }
}

module.exports = RecordProcessor;
