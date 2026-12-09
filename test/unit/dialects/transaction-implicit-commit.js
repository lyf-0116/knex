'use strict';

const { expect } = require('chai');
const { EventEmitter } = require('events');
const uniqueId = require('lodash/uniqueId');

const BaseTransaction = require('../../../lib/execution/transaction');
const MySqlTransaction = require('../../../lib/dialects/mysql/transaction');
const MySql2Transaction = require('../../../lib/dialects/mysql2/transaction');
const MariaDbTransaction = require('../../../lib/dialects/mariadb/transaction');
const PgTransaction = require('../../../lib/dialects/postgres/execution/pg-transaction');
const {
  ImplicitCommitTransactionError,
} = require('../../../lib/execution/internal/implicit-commit');

// A scripted in-memory connection. Every dialect runs the same sequence of
// statements so we can assert that MySQL and PostgreSQL reach the same
// success / failure conclusion for the same script.
function createConnection(scriptedErrors = {}) {
  const connection = new EventEmitter();
  connection.__knexUid = uniqueId('conn');
  connection.queries = [];

  connection.query = function (sql) {
    connection.queries.push(sql);
    const error =
      scriptedErrors[sql] || scriptedErrors[connection.queries.length];
    if (error) {
      return Promise.reject(error);
    }
    return Promise.resolve({ sql });
  };

  return connection;
}

function createClient(TransactionClass, options = {}) {
  const client = new EventEmitter();
  const connection = options.connection || createConnection(options.errors);

  client.constructor = {
    // Used by makeTxClient via Object.create(client.constructor.prototype)
    prototype: {
      transacting: true,
      query(conn, obj) {
        const sql = typeof obj === 'string' ? obj : obj.sql;
        return conn.query(sql);
      },
      stream() {
        return Promise.reject(new Error('stream not supported in test'));
      },
      on() {},
      emit() {},
    },
  };
  client.constructor.prototype.transaction = function (
    container,
    config,
    outerTx
  ) {
    // Mirror the real runtime: a nested transaction is constructed with the
    // outer transaction's trxClient, which carries its own `transacting` flag.
    const effectiveClient = outerTx
      ? Object.assign(Object.create(client.constructor.prototype), client, {
          transacting: true,
        })
      : client;
    return new TransactionClass(effectiveClient, container, config, outerTx);
  };
  client.warnings = [];
  client.logger = {
    warn: (...args) => client.warnings.push(args.join(' ')),
    debug() {},
    error() {},
  };
  client.config = {};
  client.transacting = false;
  client.detectImplicitCommits = options.detectImplicitCommits === true;
  client.acquireConnection = () => Promise.resolve(connection);
  client.releaseConnection = () => Promise.resolve();

  return {
    client,
    connection,
    runTransaction(container, config, outerTx = null) {
      return new TransactionClass(client, container, config, outerTx);
    },
  };
}

const dialects = [
  {
    name: 'mysql',
    TransactionClass: MySqlTransaction,
    detectImplicitCommits: true,
    missingSavepointError: { errno: 1305, code: 'ER_SP_DOES_NOT_EXIST' },
  },
  {
    name: 'mysql2',
    TransactionClass: MySql2Transaction,
    detectImplicitCommits: true,
    missingSavepointError: { errno: 1305, code: 'ER_SP_DOES_NOT_EXIST' },
  },
  {
    name: 'mariadb',
    TransactionClass: MariaDbTransaction,
    detectImplicitCommits: true,
    missingSavepointError: { errno: 1305, code: 'ER_SP_DOES_NOT_EXIST' },
  },
  {
    name: 'postgres',
    TransactionClass: PgTransaction,
    // PostgreSQL DDL is fully transactional and never implicitly commits, so
    // the dialect deliberately stays on the native, atomic path.
    detectImplicitCommits: false,
  },
];

describe('Transaction implicit-commit and savepoint handling', function () {
  dialects.forEach((dialect) => {
    describe(dialect.name, function () {
      it('commits ordinary DML inside a transaction', async function () {
        const harness = createClient(dialect.TransactionClass, {
          detectImplicitCommits: dialect.detectImplicitCommits,
        });

        await harness.runTransaction(async (trx) => {
          await trx.client.query(harness.connection, {
            sql: 'insert into ledger (id) values (1)',
          });
        });

        expect(harness.connection.queries).to.include('COMMIT;');
      });

      const implicitCommitExpected = dialect.detectImplicitCommits === true;

      it('reaches the documented conclusion for DDL inside a transaction', async function () {
        const harness = createClient(dialect.TransactionClass, {
          detectImplicitCommits: dialect.detectImplicitCommits,
        });

        if (implicitCommitExpected) {
          let failure;
          try {
            await harness.runTransaction(async (trx) => {
              await trx.client.query(harness.connection, {
                sql: 'create table ages (id integer)',
              });
              // The transaction must no longer accept writes once the database
              // has auto-committed part of the work.
              await trx.client.query(harness.connection, {
                sql: 'insert into ledger (id) values (1)',
              });
            });
          } catch (err) {
            failure = err;
          }

          expect(failure).to.be.instanceOf(ImplicitCommitTransactionError);
        } else {
          // PostgreSQL keeps DDL inside the transaction and commits it
          // atomically with every surrounding write.
          await harness.runTransaction(async (trx) => {
            await trx.client.query(harness.connection, {
              sql: 'create table ages (id integer)',
            });
            await trx.client.query(harness.connection, {
              sql: 'insert into ledger (id) values (1)',
            });
          });

          expect(harness.connection.queries).to.include('COMMIT;');
        }
      });

      it('does not treat CREATE TEMPORARY TABLE as an implicit commit', async function () {
        const harness = createClient(dialect.TransactionClass, {
          detectImplicitCommits: dialect.detectImplicitCommits,
        });

        await harness.runTransaction(async (trx) => {
          await trx.client.query(harness.connection, {
            sql: 'create temporary table temp_ages (id integer)',
          });
          await trx.client.query(harness.connection, {
            sql: 'insert into temp_ages (id) values (1)',
          });
        });

        expect(harness.connection.queries).to.include('COMMIT;');
      });

      it('keeps the outer transaction alive after an explicit rollback to a healthy savepoint', async function () {
        const harness = createClient(dialect.TransactionClass, {
          detectImplicitCommits: dialect.detectImplicitCommits,
        });

        await harness.runTransaction(async (outerTrx) => {
          await outerTrx.client.query(harness.connection, {
            sql: 'insert into accounts (id) values (1)',
          });

          let innerRejected = false;
          try {
            await outerTrx.transaction(async (innerTrx) => {
              await innerTrx.client.query(harness.connection, {
                sql: 'insert into accounts (id) values (2)',
              });
              throw new Error('inner business rule failure');
            });
          } catch (err) {
            innerRejected = true;
            expect(err.message).to.equal('inner business rule failure');
          }

          expect(innerRejected).to.equal(true);
          expect(outerTrx.isCompleted()).to.equal(false);

          // Writes after the savepoint rollback are still legal and must land
          // with the outer commit instead of being rolled away wholesale.
          await outerTrx.client.query(harness.connection, {
            sql: 'insert into accounts (id) values (3)',
          });
        });

        expect(harness.connection.queries).to.include('COMMIT;');
        const rolledBackToSavepoint = harness.connection.queries.some((sql) =>
          /^ROLLBACK TO SAVEPOINT/.test(sql)
        );
        expect(rolledBackToSavepoint).to.equal(true);
      });
    });
  });

  describe('MySQL family missing-savepoint hardening', function () {
    dialects
      .filter((dialect) => dialect.missingSavepointError)
      .forEach((dialect) => {
        it(`${dialect.name}: a savepoint destroyed by an implicit commit rejects the outer transaction`, async function () {
          const connection = createConnection({
            ROLLBACK: dialect.missingSavepointError,
          });
          const harness = createClient(dialect.TransactionClass, {
            connection,
            detectImplicitCommits: true,
          });

          let failure;
          try {
            await harness.runTransaction(async (trx) => {
              await trx.client.query(connection, {
                sql: 'insert into ledger (id) values (1)',
              });
              throw new Error('business failure triggers rollback');
            });
          } catch (err) {
            failure = err;
          }

          expect(failure).to.be.instanceOf(ImplicitCommitTransactionError);
          expect(connection.queries).to.include('ROLLBACK');
        });
      });
  });

  it('leaves dialects without implicit-commit tracking on the legacy path', function () {
    const harness = createClient(BaseTransaction, {
      detectImplicitCommits: false,
    });

    return harness
      .runTransaction(async (trx) => {
        await trx.client.query(harness.connection, {
          sql: 'create table ages (id integer)',
        });
      })
      .then(() => {
        expect(harness.connection.queries).to.include('COMMIT;');
      });
  });
});
