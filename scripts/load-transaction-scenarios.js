'use strict';

// Concurrent settlement-style load: every request runs one transaction with
// two DML statements (deduct stock + write flow row). Reports latency
// percentiles and throughput so the implicit-commit guard can be compared
// against a baseline build.
const knex = require('../knex');

const dialect = process.argv[2] || 'mysql2';
const totalRequests = Number(process.argv[3] || 2000);
const concurrency = Number(process.argv[4] || 32);

const ports = { mysql: 33060, mysql2: 33060, mariadb: 33060 };
const db = knex({
  client: dialect === 'postgres' ? 'postgres' : dialect,
  connection:
    dialect === 'postgres'
      ? {
          port: 5432,
          host: '127.0.0.1',
          database: 'knex_test',
          user: 'testuser',
          password: 'knextest',
        }
      : {
          port: ports[dialect] || 33060,
          host: '127.0.0.1',
          database: 'knex_test',
          user: 'testuser',
          password: 'testpassword',
          charset: 'utf8',
        },
  pool: { min: 0, max: concurrency + 4 },
});

function percentile(sorted, p) {
  const index = Math.min(
    sorted.length - 1,
    Math.floor((p / 100) * sorted.length)
  );
  return sorted[index];
}

async function main() {
  await db.schema.dropTableIfExists('settle_load_main');
  await db.schema.dropTableIfExists('settle_load_flow');
  await db.schema.createTable('settle_load_main', (t) => {
    t.integer('id').primary();
    t.integer('stock');
  });
  await db.schema.createTable('settle_load_flow', (t) => {
    t.integer('id');
    t.integer('amount');
  });
  await db('settle_load_main').insert({ id: 1, stock: totalRequests + 1000 });

  let nextId = 0;
  const latencies = [];
  let ok = 0;

  async function worker() {
    for (;;) {
      const id = nextId++;
      if (id >= totalRequests) return;
      const started = process.hrtime.bigint();
      await db.transaction(async (trx) => {
        await trx('settle_load_main').where('id', 1).decrement('stock', 1);
        await trx('settle_load_flow').insert({ id, amount: 1 });
      });
      latencies.push(Number(process.hrtime.bigint() - started) / 1e6);
      ok++;
    }
  }

  const workers = Array.from({ length: concurrency }, () => worker());
  const wallStart = process.hrtime.bigint();
  await Promise.all(workers);
  const wallMs = Number(process.hrtime.bigint() - wallStart) / 1e6;

  latencies.sort((a, b) => a - b);
  const flowCount = (await db('settle_load_flow').count('* as c'))[0].c;
  const mainRow = await db('settle_load_main').where('id', 1).first();

  console.log(
    JSON.stringify(
      {
        dialect,
        totalRequests,
        concurrency,
        successful: ok,
        flowRows: Number(flowCount),
        remainingStock: mainRow.stock,
        wallMs: Number(wallMs.toFixed(1)),
        throughputRps: Number(((ok / wallMs) * 1000).toFixed(0)),
        p50Ms: Number(percentile(latencies, 50).toFixed(2)),
        p95Ms: Number(percentile(latencies, 95).toFixed(2)),
        p99Ms: Number(percentile(latencies, 99).toFixed(2)),
        maxMs: Number(latencies[latencies.length - 1].toFixed(2)),
      },
      null,
      2
    )
  );

  await db.schema.dropTableIfExists('settle_load_main');
  await db.schema.dropTableIfExists('settle_load_flow');
  await db.destroy();
}

main().catch((err) => {
  console.error(err);
  process.exit(1);
});
