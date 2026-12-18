/*
 * SPDX-License-Identifier: Apache-2.0
 * Copyright Red Hat Inc. and Hibernate Authors
 */
package org.hibernate.reactive.pool;

import java.sql.ResultSet;
import java.util.Iterator;
import java.util.List;
import java.util.concurrent.CompletionStage;

import org.hibernate.Incubating;

import io.vertx.sqlclient.spi.DatabaseMetadata;

/**
 * Abstracts over reactive database connections, defining
 * operations that allow queries to be executed asynchronously
 * via {@link CompletionStage}.
 * <p>
 * It is illegal to perform two non-blocking operations concurrently
 * with a single {@code ReactiveConnection}. Instead, the second
 * operation must be chained on completion of the first operation.
 * This restriction might be relaxed in future, and is due to the
 * implementation of the {@code ProxyConnection}.
 *
 * @see ReactiveConnectionPool
 */
@Incubating(since = "1.0")
public interface ReactiveConnection {

	boolean isTransactionInProgress();

	/**
	 * Returns an opaque identifier for the current transaction, or {@code null}
	 * if no transaction is in progress. The returned object must have stable
	 * identity ({@code ==}) for the lifetime of a single transaction, and must
	 * differ (by identity) across distinct transactions on the same connection.
	 * <p>
	 * This is used by {@link org.hibernate.reactive.session.internal.CurrentTransaction}
	 * to detect when the underlying connection has cycled to a new external
	 * transaction, so that cached state (e.g. {@code markedForRollback}) is
	 * not carried over from a previous transaction.
	 */
	default Object currentTransactionId() {
		return null;
	}

	@FunctionalInterface
	interface Expectation {
		void verifyOutcome(int rowCount, int batchPosition, String sql);
	}

	DatabaseMetadata getDatabaseMetadata();

	CompletionStage<Void> execute(String sql);

	CompletionStage<Void> executeOutsideTransaction(String sql);

	/**
	 * Run sql as statement (instead of preparedStatement)
	 */
	CompletionStage<Void> executeUnprepared(String sql);

	CompletionStage<Integer> update(String sql);

	CompletionStage<Integer> update(String sql, Object[] paramValues);

	/**
	 * Execute a batch that contains a single set of parameters.
	 * <p>
	 * The statement isn't batched: by default, this is the same as {@link #update(String, Object[])}.
	 * A connection that notifies a {@link org.hibernate.StatementObserver} uses it to report
	 * the batch position {@code 1}, like Hibernate ORM does for a batch with a single row.
	 */
	default CompletionStage<Integer> updateSingleRowBatch(String sql, Object[] paramValues) {
		return update( sql, paramValues );
	}

	CompletionStage<Void> update(String sql, Object[] paramValues, boolean allowBatching, Expectation expectation);

	CompletionStage<int[]> update(String sql, List<Object[]> paramValues);

	CompletionStage<Result> select(String sql);

	CompletionStage<Result> select(String sql, Object[] paramValues);

	CompletionStage<ResultSet> selectJdbc(String sql, Object[] paramValues);

	/**
	 * @deprecated without substitution
	 */
	@Deprecated
	<T> CompletionStage<T> insertAndSelectIdentifier(String sql, Object[] paramValues, Class<T> idClass, String idColumnName);

	/**
	 * @deprecated use {@link #executeAndSelectGeneratedValues(String, Object[], List, List)}
	 */
	@Deprecated
	CompletionStage<ResultSet> insertAndSelectIdentifierAsResultSet(String sql, Object[] paramValues, Class<?> idClass, String idColumnName);


	CompletionStage<ResultSet> selectJdbc(String sql);

	CompletionStage<ResultSet> executeAndSelectGeneratedValues(String sql, Object[] paramValues, List<Class<?>> idClass, List<String> generatedColumnName);

	<T> CompletionStage<T> selectIdentifier(String sql, Object[] paramValues, Class<T> idClass);

	interface Result extends Iterator<Object[]> {
		int size();
	}

	CompletionStage<Void> beginTransaction();

	CompletionStage<Void> commitTransaction();

	CompletionStage<Void> rollbackTransaction();

	ReactiveConnection withBatchSize(int batchSize);

	CompletionStage<Void> executeBatch();

	CompletionStage<Void> close();
}
