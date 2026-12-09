// Helpers shared by every dialect for detecting statements that the database
// is allowed to auto-commit in the middle of a transaction and for handling
// the broken-transaction errors that surface once that has happened.

// DDL statements that cause an implicit COMMIT in MySQL / MariaDB (and that
// therefore cannot be rolled back). CREATE TEMPORARY TABLE is intentionally
// excluded because it does not implicitly commit on MySQL and is fully
// transactional on PostgreSQL.
const IMPLICIT_COMMIT_STATEMENTS =
  /^\s*(?:CREATE\s+(?!TEMPORARY\s+TABLE)|ALTER\s+TABLE|RENAME\s+TABLE|DROP\s+(?:TABLE|DATABASE|INDEX)|TRUNCATE|CREATE\s+INDEX|DROP\s+INDEX|CREATE\s+(?:DATABASE|SCHEMA|VIEW|TRIGGER|PROCEDURE|FUNCTION|EVENT|SPATIAL\s+REFERENCE\s+SYSTEM)|ALTER\s+(?:DATABASE|SCHEMA|VIEW|PROCEDURE|FUNCTION|EVENT)|DROP\s+(?:DATABASE|SCHEMA|VIEW|TRIGGER|PROCEDURE|FUNCTION|EVENT))/i;

// Error raised by the MySQL family when a ROLLBACK / ROLLBACK TO SAVEPOINT
// targets a savepoint that no longer exists because an implicit commit tore
// the transaction (and every savepoint in it) down.
function isMissingSavepointError(err) {
  if (!err) {
    return false;
  }
  return (
    err.errno === 1305 ||
    err.code === 'ER_SP_DOES_NOT_EXIST' ||
    err.code === 1305
  );
}

class ImplicitCommitTransactionError extends Error {
  constructor(message) {
    super(
      message ||
        'Transaction cannot be committed atomically: an implicitly ' +
          'committing statement (e.g. DDL) was executed inside it, so the ' +
          'database has already committed part of the work. Move such ' +
          'statements outside of the transaction.'
    );
    this.name = 'ImplicitCommitTransactionError';
  }
}

function causesImplicitCommit(sql, detectImplicitCommits) {
  if (!detectImplicitCommits || typeof sql !== 'string') {
    return false;
  }
  return IMPLICIT_COMMIT_STATEMENTS.test(sql);
}

module.exports = {
  IMPLICIT_COMMIT_STATEMENTS,
  ImplicitCommitTransactionError,
  isMissingSavepointError,
  causesImplicitCommit,
};
