const Transaction = require('../../execution/transaction');
const Debug = require('debug');
const {
  isMissingSavepointError,
} = require('../../execution/internal/implicit-commit');

const debug = Debug('knex:tx');

class Transaction_MySQL extends Transaction {
  query(conn, sql, status, value) {
    const t = this;
    const q = this.trxClient
      .query(conn, sql)
      .catch((err) => {
        if (isMissingSavepointError(err)) {
          // The savepoint (or transaction) no longer exists because an
          // implicitly committing statement tore it down. Swallowing this used
          // to leave the caller with a resolved promise while the work was
          // already partially committed; poison the whole chain instead so
          // both MySQL and PostgreSQL surface the same hard failure.
          this.trxClient.logger.warn(
            'Transaction was implicitly committed, do not mix transactions and ' +
              'DDL with MySQL (#805)'
          );
          status = 2;
          value = t.markImplicitlyCommitted(sql);
          return;
        }

        status = 2;
        value = err;
        t._completed = true;
        debug('%s error running transaction query', t.txid);
      })
      .then(function (res) {
        if (status === 1) t._resolver(value);
        if (status === 2) {
          if (value === undefined) {
            if (t.doNotRejectOnRollback && /^ROLLBACK\b/i.test(sql)) {
              t._resolver();
              return;
            }
            value = new Error(`Transaction rejected with non-error: ${value}`);
          }
          t._rejecter(value);
        }
        return res;
      });
    if (status === 1 || status === 2) {
      t._completed = true;
    }
    return q;
  }
}

module.exports = Transaction_MySQL;
