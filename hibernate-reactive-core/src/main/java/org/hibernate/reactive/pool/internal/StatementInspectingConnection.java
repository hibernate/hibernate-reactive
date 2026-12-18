/*
 * SPDX-License-Identifier: Apache-2.0
 * Copyright Red Hat Inc. and Hibernate Authors
 */
package org.hibernate.reactive.pool.internal;

import java.sql.ResultSet;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.CompletionStage;
import java.util.function.Function;

import org.hibernate.reactive.pool.BatchingConnection;
import org.hibernate.reactive.pool.ReactiveConnection;
import org.hibernate.resource.jdbc.internal.EmptyStatementInspector;
import org.hibernate.resource.jdbc.spi.StatementInspector;

import io.vertx.sqlclient.spi.DatabaseMetadata;

import static org.hibernate.reactive.util.internal.CompletionStages.failedFuture;

/**
 * A {@link ReactiveConnection} wrapper that passes each SQL command through
 * a {@link StatementInspector} before delegating execution to the underlying
 * connection.
 */
public class StatementInspectingConnection implements ReactiveConnection {

	private final ReactiveConnection delegate;
	private final StatementInspector statementInspector;

	public StatementInspectingConnection(ReactiveConnection delegate, StatementInspector statementInspector) {
		this.delegate = Objects.requireNonNull( delegate, "Delegate connection cannot be null" );
		this.statementInspector = Objects.requireNonNull( statementInspector, "StatementInspector cannot be null" );
	}

	/**
	 * Wraps the given connection with a {@link StatementInspectingConnection}
	 * when an active {@link StatementInspector} is configured.
	 */
	public static ReactiveConnection wrap(ReactiveConnection connection, StatementInspector statementInspector) {
		if ( connection == null
				|| statementInspector == null
				|| statementInspector == EmptyStatementInspector.INSTANCE
				|| statementInspector == StatementInspector.NONE ) {
			return connection;
		}
		return new StatementInspectingConnection( connection, statementInspector );
	}

	private <T> CompletionStage<T> withInspectedSql(String sql, Function<String, CompletionStage<T>> action) {
		final String inspectedSql;
		try {
			final String result = statementInspector.inspect( sql );
			inspectedSql = result == null ? sql : result;
		}
		catch (RuntimeException e) {
			return failedFuture( e );
		}
		return action.apply( inspectedSql );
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
		return withInspectedSql( sql, delegate::execute );
	}

	@Override
	public CompletionStage<Void> executeOutsideTransaction(String sql) {
		return withInspectedSql( sql, delegate::executeOutsideTransaction );
	}

	@Override
	public CompletionStage<Void> executeUnprepared(String sql) {
		return withInspectedSql( sql, delegate::executeUnprepared );
	}

	@Override
	public CompletionStage<Integer> update(String sql) {
		return withInspectedSql( sql, delegate::update );
	}

	@Override
	public CompletionStage<Integer> update(String sql, Object[] paramValues) {
		return withInspectedSql( sql, inspected -> delegate.update( inspected, paramValues ) );
	}

	@Override
	public CompletionStage<Integer> updateSingleRowBatch(String sql, Object[] paramValues) {
		return withInspectedSql( sql, inspected -> delegate.updateSingleRowBatch( inspected, paramValues ) );
	}

	@Override
	public CompletionStage<Void> update(String sql, Object[] paramValues, boolean allowBatching, Expectation expectation) {
		return withInspectedSql( sql, inspected -> delegate.update( inspected, paramValues, allowBatching, expectation ) );
	}

	@Override
	public CompletionStage<int[]> update(String sql, List<Object[]> paramValues) {
		return withInspectedSql( sql, inspected -> delegate.update( inspected, paramValues ) );
	}

	@Override
	public CompletionStage<Result> select(String sql) {
		return withInspectedSql( sql, delegate::select );
	}

	@Override
	public CompletionStage<Result> select(String sql, Object[] paramValues) {
		return withInspectedSql( sql, inspected -> delegate.select( inspected, paramValues ) );
	}

	@Override
	public CompletionStage<ResultSet> selectJdbc(String sql, Object[] paramValues) {
		return withInspectedSql( sql, inspected -> delegate.selectJdbc( inspected, paramValues ) );
	}

	@Override
	public CompletionStage<ResultSet> selectJdbc(String sql) {
		return withInspectedSql( sql, delegate::selectJdbc );
	}

	@Override
	@Deprecated
	@SuppressWarnings("deprecation")
	public <T> CompletionStage<T> insertAndSelectIdentifier(String sql, Object[] paramValues, Class<T> idClass, String idColumnName) {
		return withInspectedSql( sql, inspected -> delegate.insertAndSelectIdentifier( inspected, paramValues, idClass, idColumnName ) );
	}

	@Override
	@Deprecated
	@SuppressWarnings("deprecation")
	public CompletionStage<ResultSet> insertAndSelectIdentifierAsResultSet(String sql, Object[] paramValues, Class<?> idClass, String idColumnName) {
		return withInspectedSql( sql, inspected -> delegate.insertAndSelectIdentifierAsResultSet( inspected, paramValues, idClass, idColumnName ) );
	}

	@Override
	public CompletionStage<ResultSet> executeAndSelectGeneratedValues(
			String sql,
			Object[] paramValues,
			List<Class<?>> idClass,
			List<String> generatedColumnName) {
		return withInspectedSql( sql, inspected -> delegate.executeAndSelectGeneratedValues( inspected, paramValues, idClass, generatedColumnName ) );
	}

	@Override
	public <T> CompletionStage<T> selectIdentifier(String sql, Object[] paramValues, Class<T> idClass) {
		return withInspectedSql( sql, inspected -> delegate.selectIdentifier( inspected, paramValues, idClass ) );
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
