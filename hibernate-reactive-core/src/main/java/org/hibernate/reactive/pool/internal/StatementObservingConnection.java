/*
 * SPDX-License-Identifier: Apache-2.0
 * Copyright Red Hat Inc. and Hibernate Authors
 */
package org.hibernate.reactive.pool.internal;

import java.sql.ResultSet;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.CompletionStage;
import java.util.function.Supplier;

import org.hibernate.StatementObserver;
import org.hibernate.internal.IgnoredStatementObserver;
import org.hibernate.reactive.pool.BatchingConnection;
import org.hibernate.reactive.pool.ReactiveConnection;

import io.vertx.sqlclient.spi.DatabaseMetadata;

import static org.hibernate.reactive.util.internal.CompletionStages.failedFuture;

/**
 * A {@link ReactiveConnection} wrapper that notifies a {@link StatementObserver}
 * before delegating the execution of each SQL command to the underlying connection.
 * <p>
 * Like in Hibernate ORM, the observer receives {@code -1} as the batch position
 * for a statement that isn't batched, and the position of each set of parameters,
 * starting from {@code 1}, for a batched statement.
 */
public class StatementObservingConnection implements ReactiveConnection {

	private static final int NOT_BATCHED = -1;

	private final ReactiveConnection delegate;
	private final StatementObserver statementObserver;

	public StatementObservingConnection(ReactiveConnection delegate, StatementObserver statementObserver) {
		this.delegate = Objects.requireNonNull( delegate, "Delegate connection cannot be null" );
		this.statementObserver = Objects.requireNonNull( statementObserver, "StatementObserver cannot be null" );
	}

	/**
	 * Wraps the given connection with a {@link StatementObservingConnection}
	 * when an active {@link StatementObserver} is configured.
	 */
	public static ReactiveConnection wrap(ReactiveConnection connection, StatementObserver statementObserver) {
		if ( connection == null
				|| statementObserver == null
				|| statementObserver == IgnoredStatementObserver.IGNORE ) {
			return connection;
		}
		return new StatementObservingConnection( connection, statementObserver );
	}

	private <T> CompletionStage<T> observed(String sql, Supplier<CompletionStage<T>> action) {
		try {
			statementObserver.performingSql( sql, NOT_BATCHED );
		}
		catch (RuntimeException e) {
			return failedFuture( e );
		}
		return action.get();
	}

	private <T> CompletionStage<T> observedBatch(String sql, int batchSize, Supplier<CompletionStage<T>> action) {
		try {
			for ( int position = 1; position <= batchSize; position++ ) {
				statementObserver.performingSql( sql, position );
			}
		}
		catch (RuntimeException e) {
			return failedFuture( e );
		}
		return action.get();
	}

	@Override
	public boolean isTransactionInProgress() {
		return delegate.isTransactionInProgress();
	}

	@Override
	public Object currentTransactionId() {
		return delegate.currentTransactionId();
	}

	@Override
	public DatabaseMetadata getDatabaseMetadata() {
		return delegate.getDatabaseMetadata();
	}

	@Override
	public CompletionStage<Void> execute(String sql) {
		return observed( sql, () -> delegate.execute( sql ) );
	}

	@Override
	public CompletionStage<Void> executeOutsideTransaction(String sql) {
		return observed( sql, () -> delegate.executeOutsideTransaction( sql ) );
	}

	@Override
	public CompletionStage<Void> executeUnprepared(String sql) {
		return observed( sql, () -> delegate.executeUnprepared( sql ) );
	}

	@Override
	public CompletionStage<Integer> update(String sql) {
		return observed( sql, () -> delegate.update( sql ) );
	}

	@Override
	public CompletionStage<Integer> update(String sql, Object[] paramValues) {
		return observed( sql, () -> delegate.update( sql, paramValues ) );
	}

	@Override
	public CompletionStage<Integer> updateSingleRowBatch(String sql, Object[] paramValues) {
		return observedBatch( sql, 1, () -> delegate.update( sql, paramValues ) );
	}

	@Override
	public CompletionStage<Void> update(String sql, Object[] paramValues, boolean allowBatching, Expectation expectation) {
		return observed( sql, () -> delegate.update( sql, paramValues, allowBatching, expectation ) );
	}

	@Override
	public CompletionStage<int[]> update(String sql, List<Object[]> paramValues) {
		return observedBatch( sql, paramValues.size(), () -> delegate.update( sql, paramValues ) );
	}

	@Override
	public CompletionStage<Result> select(String sql) {
		return observed( sql, () -> delegate.select( sql ) );
	}

	@Override
	public CompletionStage<Result> select(String sql, Object[] paramValues) {
		return observed( sql, () -> delegate.select( sql, paramValues ) );
	}

	@Override
	public CompletionStage<ResultSet> selectJdbc(String sql, Object[] paramValues) {
		return observed( sql, () -> delegate.selectJdbc( sql, paramValues ) );
	}

	@Override
	public CompletionStage<ResultSet> selectJdbc(String sql) {
		return observed( sql, () -> delegate.selectJdbc( sql ) );
	}

	@Override
	@Deprecated
	@SuppressWarnings("deprecation")
	public <T> CompletionStage<T> insertAndSelectIdentifier(String sql, Object[] paramValues, Class<T> idClass, String idColumnName) {
		return observed( sql, () -> delegate.insertAndSelectIdentifier( sql, paramValues, idClass, idColumnName ) );
	}

	@Override
	@Deprecated
	@SuppressWarnings("deprecation")
	public CompletionStage<ResultSet> insertAndSelectIdentifierAsResultSet(String sql, Object[] paramValues, Class<?> idClass, String idColumnName) {
		return observed( sql, () -> delegate.insertAndSelectIdentifierAsResultSet( sql, paramValues, idClass, idColumnName ) );
	}

	@Override
	public CompletionStage<ResultSet> executeAndSelectGeneratedValues(
			String sql,
			Object[] paramValues,
			List<Class<?>> idClass,
			List<String> generatedColumnName) {
		return observed( sql, () -> delegate.executeAndSelectGeneratedValues( sql, paramValues, idClass, generatedColumnName ) );
	}

	@Override
	public <T> CompletionStage<T> selectIdentifier(String sql, Object[] paramValues, Class<T> idClass) {
		return observed( sql, () -> delegate.selectIdentifier( sql, paramValues, idClass ) );
	}

	@Override
	public CompletionStage<Void> beginTransaction() {
		return delegate.beginTransaction();
	}

	@Override
	public CompletionStage<Void> commitTransaction() {
		return delegate.commitTransaction();
	}

	@Override
	public CompletionStage<Void> rollbackTransaction() {
		return delegate.rollbackTransaction();
	}

	@Override
	public ReactiveConnection withBatchSize(int batchSize) {
		return batchSize <= 1
				? this
				: new BatchingConnection( this, batchSize );
	}

	@Override
	public CompletionStage<Void> executeBatch() {
		return delegate.executeBatch();
	}

	@Override
	public CompletionStage<Void> close() {
		return delegate.close();
	}
}
