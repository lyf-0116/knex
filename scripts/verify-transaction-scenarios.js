'use strict';

// End-to-end, real-database verification of the three settlement-service
// requirements. Run with: node scripts/verify-transaction-scenarios.js <dialect>
const knex = require('../knex');

const dialect = process.argv[2];

const configs = {
  postgres: {
    client: 'postgres',
    connection: {
      port: 5432,
      host: '127.0.0.1',
      database: 'knex_test',
      user: 'testuser',
      password: 'knextest',
    },
  },
  mysql: {
    client: 'mysql',
    connection: {
      port: 33060,
      host: '127.0.0.1',
      database: 'knex_test',
      user: 'testuser',
      password: 'testpassword',
      charset: 'utf8',
    },
  },
  mysql2: {
    client: 'mysql2',
    connection: {
      port: 33060,
      host: '127.0.0.1',
      database: 'knex_test',
      user: 'testuser',
      password: 'testpassword',
      charset: 'utf8',
    },
  },
  mariadb: {
    client: 'mariadb',
    connection: {
      port: 33060,
      host: '127.0.0.1',
      database: 'knex_test',
      user: 'testuser',
      password: 'testpassword',
      charset: 'utf8',
    },
  },
};

const assertions = [];
function check(name, condition) {
  assertions.push({ name, ok: Boolean(condition) });
  console.log(`${condition ? 'PASS' : 'FAIL'}  ${name}`);
}

async function main() {
  const db = knex(configs[dialect]);
  const isPg = dialect === 'postgres';
  const ddlTable = `settle_ddl_${dialect.replace(/[^a-z0-9]/gi, '_')}`;

  await db.schema.dropTableIfExists('settle_main');
  await db.schema.dropTableIfExists('settle_flow');
  await db.schema.dropTableIfExists('settle_sp');
  await db.schema.dropTableIfExists(ddlTable);
  await db.schema.createTable('settle_main', (t) => {
    t.integer('id').primary();
    t.integer('stock');
  });
  await db.schema.createTable('settle_flow', (t) => {
    t.integer('id');
    t.string('note');
  });
  await db.schema.createTable('settle_sp', (t) => {
    t.integer('id');
  });
  await db('settle_main').insert({ id: 1, stock: 100 });

  // Scenario 1: healthy savepoint rollback must keep the outer transaction
  // alive; legal writes afterwards must commit with the outer transaction.
  await db.transaction(async (trx) => {
    await trx('settle_main').where({ id: 1 }).update({ stock: 90 });
    try {
      await trx.transaction(async (inner) => {
        await inner('settle_sp').insert({ id: 7 });
        throw new Error('inner rule failure');
      });
    } catch (err) {
      check(
        'savepoint rollback surfaces the inner error',
        err.message === 'inner rule failure'
      );
    }
    check(
      'outer transaction still alive after savepoint rollback',
      !trx.isCompleted()
    );
    await trx('settle_flow').insert({ id: 1, note: 'outer-legal-write' });
  });
  const mainRow = await db('settle_main').where({ id: 1 }).first();
  const flowRows = await db('settle_flow').select();
  const spRows = await db('settle_sp').select();
  check('outer write committed, inner write rolled back', mainRow.stock === 90);
  check(
    'flow row landed together with the main-table update',
    flowRows.length === 1
  );
  check('savepoint-rolled-back insert did not land', spRows.length === 0);

  // Scenario 2: DDL inside a transaction. The MySQL family would implicitly
  // commit (breaking atomicity), so knex hard-fails instead of faking success.
  // PostgreSQL's DDL is natively transactional, so it simply commits
  // atomically together with the surrounding writes.
  let implicitFailure;
  try {
    await db.transaction(async (trx) => {
      await trx('settle_main').where({ id: 1 }).update({ stock: 80 });
      await trx.schema.createTable(ddlTable, (t) => t.integer('id'));
      await trx('settle_flow').insert({ id: 2, note: 'after-ddl' });
    });
  } catch (err) {
    implicitFailure = err;
  }
  const mainRowAfter = await db('settle_main').where({ id: 1 }).first();
  const flowAfter = await db('settle_flow').where({ id: 2 }).select();
  if (isPg) {
    check(
      'postgres commits transactional DDL atomically with surrounding writes',
      !implicitFailure
    );
    check('postgres applied the pre-DDL update', mainRowAfter.stock === 80);
    check('postgres applied the post-DDL flow write', flowAfter.length === 1);
  } else {
    check(
      'mysql-family rejects implicitly committing DDL with ImplicitCommitTransactionError',
      implicitFailure &&
        implicitFailure.name === 'ImplicitCommitTransactionError'
    );
    // The pre-DDL write was already auto-committed by the database; the caller
    // now receives a hard failure so the settlement service can compensate
    // instead of trusting a fake 200.
    check(
      'mysql-family surfaces the partial commit loudly for compensation',
      mainRowAfter.stock === 80
    );
    check(
      'no write after the poisoned point is accepted',
      flowAfter.length === 0
    );
  }

  // Scenario 3: ordinary all-or-nothing rollback still works and stays silent
  // by default (doNotRejectOnRollback default behavior must not change).
  await db
    .transaction(async (trx) => {
      await trx('settle_flow').insert({ id: 3, note: 'will-rollback' });
      await trx.rollback();
    })
    .then(
      () => check('rollback() without error keeps resolving by default', true),
      () => check('rollback() without error keeps resolving by default', false)
    );
  const rolledBack = await db('settle_flow').where({ id: 3 }).select();
  check('rolled-back flow row did not land', rolledBack.length === 0);

  // Scenario 4: isolation level / read-only validation is untouched.
  let invalidIsolationError;
  try {
    await db.transaction(async () => {}, { isolationLevel: 'nonsense' });
  } catch (err) {
    invalidIsolationError = err;
  }
  check(
    'invalid isolation level is still rejected synchronously',
    /Invalid isolationLevel/.test(
      invalidIsolationError && invalidIsolationError.message
    )
  );

  await db.schema.dropTableIfExists('settle_main');
  await db.schema.dropTableIfExists('settle_flow');
  await db.schema.dropTableIfExists('settle_sp');
  await db.schema.dropTableIfExists(ddlTable);
  await db.destroy();

  const failed = assertions.filter((item) => !item.ok);
  if (failed.length) {
    console.error(`\n${dialect}: ${failed.length} assertion(s) failed`);
    process.exitCode = 1;
  } else {
    console.log(`\n${dialect}: all ${assertions.length} assertions passed`);
  }
}

main().catch((err) => {
  console.error(err);
  process.exit(1);
});
