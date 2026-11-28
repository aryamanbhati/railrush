const { Pool } = require('pg');
const { postgres } = require('../config');

const pool = new Pool({
  connectionString: postgres.connectionString,
  max: 20,
});

module.exports = pool;
