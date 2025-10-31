// checkpoint.js
const { ObjectId } = require('mongodb');

/**
 * Get the last processed _id for a given job.
 * @param {Db} db - The MongoDB database instance.
 * @param {string} jobName - The job identifier.
 * @returns {Promise<ObjectId|null>}
 */
async function getLastProcessedId(db, jobName = 'default') {
    const checkpoint = await db.collection('checkpoints').findOne({ jobName });

    if (checkpoint && checkpoint.lastProcessedId) {
        return new ObjectId(checkpoint.lastProcessedId);
    }

    return null; // No checkpoint yet
}

/**
 * Save the latest processed _id for a given job.
 * Also stores stats such as updatedAt and cumulative count.
 * @param {Db} db - The MongoDB database instance.
 * @param {ObjectId} lastId - The last processed document _id.
 * @param {string} jobName - The job identifier.
 * @param {string} targetCollectionName - The name of the collection being processed.
 * @param {object} extraStats - Optional stats like processedCount, batchSize, etc.
 */
async function saveLastProcessedId(db, lastId, jobName = 'default', targetCollectionName, extraStats = {}) {
    const targetCollection = db.collection(targetCollectionName);

    const processedCount = await targetCollection.countDocuments({ _id: { $lte: lastId } });

    await db.collection('checkpoints').updateOne(
        { jobName },
        {
            $set: {
                lastProcessedId: lastId.toString(),
                updatedAt: new Date(),
                processedCount,
                ...extraStats
            }
        },
        { upsert: true }
    );
}

/**
 * Clear checkpoint for a given job.
 * Useful when you want to reprocess everything from the start.
 * @param {Db} db - The MongoDB database instance.
 * @param {string} jobName - The job identifier.
 */
async function clearCheckpoint(db, jobName = 'default') {
    const result = await db.collection('checkpoints').deleteOne({ jobName });
    if (result.deletedCount > 0) {
        console.log(`✅ Cleared checkpoint for job: ${jobName}`);
    } else {
        console.log(`ℹ️ No checkpoint found for job: ${jobName}`);
    }
}

module.exports = {
    getLastProcessedId,
    saveLastProcessedId,
    clearCheckpoint
};
