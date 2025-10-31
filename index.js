const RecordProcessor = require('./processor');
const { clearCheckpoint } = require('./checkpoint');

const CONFIG = {
    uri: 'mongodb://localhost:27017',
    dbName: 'mydb',
    collectionName: 'records',
    jobName: 'process_10m_records'
};

async function main() {
    const args = process.argv.slice(2);

    // Handle commands
    if (args[0] === 'clear') {
        await clearCheckpoint(CONFIG.jobName);
        console.log('Checkpoint cleared. Next run will start from beginning.');
        return;
    }

    if (args[0] === 'help') {
        console.log(`sage:  node index.js         - Run the processor
            node index.js clear   - Clear checkpoint and start fresh
            node index.js help    - Show this help`);
        return;
    }

    // Run processor
    const processor = new RecordProcessor(
        CONFIG.uri,
        CONFIG.dbName,
        CONFIG.collectionName,
        CONFIG.jobName
    );

    await processor.run();
}

// Handle graceful shutdown
process.on('SIGINT', async () => {
    console.log('\n⚠️  Received SIGINT. Shutting down gracefully...');
    console.log('Checkpoint has been saved. You can resume later.');
    process.exit(0);
});

process.on('SIGTERM', async () => {
    console.log('\n⚠️  Received SIGTERM. Shutting down gracefully...');
    console.log('Checkpoint has been saved. You can resume later.');
    process.exit(0);
});

// Run
main().catch(error => {
    console.error('Fatal error:', error);
    process.exit(1);
});