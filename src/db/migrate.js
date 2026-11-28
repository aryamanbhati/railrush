const fs = require('fs');
const path = require('path');
const pool = require('./pool');
const logger = require('../logger');

async function migrate() {
  const sql = fs.readFileSync(path.join(__dirname, 'schema.sql'), 'utf8');
  await pool.query(sql);
  logger.info('schema applied');
  await pool.end();
}

if (require.main === module) {
  migrate().catch((err) => {
    logger.error({ err }, 'migration failed');
    process.exit(1);
  });
}

module.exports = migrate;
