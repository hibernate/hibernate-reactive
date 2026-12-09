/*
 * SPDX-License-Identifier: Apache-2.0
 * Copyright Red Hat Inc. and Hibernate Authors
 */
package org.hibernate.reactive.pool.internal;

import java.sql.ResultSet;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.atomic.AtomicInteger;

import org.hibernate.reactive.pool.BatchingConnection;
import org.hibernate.reactive.pool.ReactiveConnection;
import org.hibernate.resource.jdbc.internal.EmptyStatementInspector;
import org.hibernate.resource.jdbc.spi.StatementInspector;

import org.junit.jupiter.api.Test;

import io.vertx.sqlclient.spi.DatabaseMetadata;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.hibernate.reactive.util.internal.CompletionStages.completedFuture;
import static org.hibernate.reactive.util.internal.CompletionStages.voidFuture;

/**
 * Unit tests for {@link StatementInspectingConnection}.
 */
public class StatementInspectingConnectionTest {

	@Test
	public void wrapSkipsNoOpInspectorsAndNullConnection() {
		RecordingConnection delegate = new RecordingConnection();

		assertThat( StatementInspectingConnection.wrap( null, sql -> "/* x */ " + sql ) ).isNull();
		assertThat( StatementInspectingConnection.wrap( delegate, null ) ).isSameAs( delegate );
		assertThat( StatementInspectingConnection.wrap( delegate, EmptyStatementInspector.INSTANCE ) ).isSameAs( delegate );
		assertThat( StatementInspectingConnection.wrap( delegate, StatementInspector.NONE ) ).isSameAs( delegate );

		ReactiveConnection wrapped = StatementInspectingConnection.wrap( delegate, sql -> "/* x */ " + sql );
		assertThat( wrapped ).isInstanceOf( StatementInspectingConnection.class );
	}

	@Test
	@SuppressWarnings("deprecation")
	public void inspectsAllSqlMethods() {
		RecordingConnection delegate = new RecordingConnection();
		ReactiveConnection conn = StatementInspectingConnection.wrap( delegate, sql -> "/* i */ " + sql );

		conn.execute( "s1" );
		conn.executeOutsideTransaction( "s2" );
		conn.executeUnprepared( "s3" );
		conn.update( "s4" );
		conn.update( "s5", new Object[0] );
		conn.update( "s6", new Object[0], false, (r, b, s) -> {} );
		conn.update( "s7", List.<Object[]>of( new Object[0] ) );
		conn.select( "s8" );
		conn.select( "s9", new Object[0] );
		conn.selectJdbc( "s10" );
		conn.selectJdbc( "s11", new Object[0] );
		conn.insertAndSelectIdentifier( "s12", new Object[0], Long.class, "id" );
		conn.insertAndSelectIdentifierAsResultSet( "s13", new Object[0], Long.class, "id" );
		conn.executeAndSelectGeneratedValues( "s14", new Object[0], List.of( Long.class ), List.of( "id" ) );
		conn.selectIdentifier( "s15", new Object[0], Long.class );

		assertThat( delegate.executedSqls ).containsExactly(
				"/* i */ s1", "/* i */ s2", "/* i */ s3", "/* i */ s4", "/* i */ s5",
				"/* i */ s6", "/* i */ s7", "/* i */ s8", "/* i */ s9", "/* i */ s10",
				"/* i */ s11", "/* i */ s12", "/* i */ s13", "/* i */ s14", "/* i */ s15"
		);
	}

	@Test
	public void nullInspectorReturnFallsBackToOriginalSql() {
		RecordingConnection delegate = new RecordingConnection();
		ReactiveConnection conn = StatementInspectingConnection.wrap( delegate, sql -> null );

		conn.select( "select 1" );

		assertThat( delegate.executedSqls ).containsExactly( "select 1" );
	}

	@Test
	public void inspectorExceptionReturnsFailedCompletionStage() {
		RecordingConnection delegate = new RecordingConnection();
		IllegalStateException failure = new IllegalStateException( "rejected" );
		ReactiveConnection conn = StatementInspectingConnection.wrap( delegate, sql -> {
			throw failure;
		} );

		CompletionStage<ReactiveConnection.Result> stage = conn.select( "select 1" );

		assertThat( stage.toCompletableFuture() ).isCompletedExceptionally();
		assertThatThrownBy( () -> stage.toCompletableFuture().join() )
				.isInstanceOf( CompletionException.class )
				.hasCause( failure );
		assertThat( delegate.executedSqls ).isEmpty();
	}

	@Test
	public void delegatesNonSqlLifecycleMethods() {
		RecordingConnection delegate = new RecordingConnection();
		ReactiveConnection conn = StatementInspectingConnection.wrap( delegate, sql -> sql );

		assertThat( conn.isTransactionInProgress() ).isTrue();
		assertThat( conn.currentTransactionId() ).isSameAs( delegate.txId );
		assertThat( conn.getDatabaseMetadata() ).isNull();

		conn.beginTransaction();
		conn.commitTransaction();
		conn.rollbackTransaction();
		conn.executeBatch();
		conn.close();

		assertThat( delegate.lifecycleCalls ).containsExactly(
				"begin", "commit", "rollback", "executeBatch", "close"
		);
	}

	@Test
	public void withBatchSizePreservesWrapperAndInspectsOncePerBatch() {
		RecordingConnection delegate = new RecordingConnection();
		AtomicInteger inspectCount = new AtomicInteger();
		ReactiveConnection conn = StatementInspectingConnection.wrap( delegate, sql -> {
			inspectCount.incrementAndGet();
			return "/* b */ " + sql;
		} );

		assertThat( conn.withBatchSize( 1 ) ).isSameAs( conn );
		assertThat( conn.withBatchSize( 0 ) ).isSameAs( conn );

		ReactiveConnection batched = conn.withBatchSize( 5 );
		assertThat( batched ).isInstanceOf( BatchingConnection.class );
		assertThat( batched.withBatchSize( 1 ) ).isSameAs( conn );

		batched.update( "insert into t values (?)", new Object[] { 1 }, true, (r, b, s) -> {} );
		batched.update( "insert into t values (?)", new Object[] { 2 }, true, (r, b, s) -> {} );
		assertThat( inspectCount.get() ).isEqualTo( 0 );

		batched.executeBatch().toCompletableFuture().join();
		assertThat( inspectCount.get() ).isEqualTo( 1 );
		assertThat( delegate.executedSqls ).containsExactly( "/* b */ insert into t values (?)" );
	}

	private static class RecordingConnection implements ReactiveConnection {
		final List<String> executedSqls = new ArrayList<>();
		final List<String> lifecycleCalls = new ArrayList<>();
		final Object txId = new Object();

		@Override
		public boolean isTransactionInProgress() {
			return true;
		}

		@Override
		public Object currentTransactionId() {
			return txId;
		}

		@Override
		public DatabaseMetadata getDatabaseMetadata() {
			return null;
		}

		@Override
		public CompletionStage<Void> execute(String sql) {
			executedSqls.add( sql );
			return voidFuture();
		}

		@Override
		public CompletionStage<Void> executeOutsideTransaction(String sql) {
			executedSqls.add( sql );
			return voidFuture();
		}

		@Override
		public CompletionStage<Void> executeUnprepared(String sql) {
			executedSqls.add( sql );
			return voidFuture();
		}

		@Override
		public CompletionStage<Integer> update(String sql) {
			executedSqls.add( sql );
			return completedFuture( 0 );
		}

		@Override
		public CompletionStage<Integer> update(String sql, Object[] paramValues) {
			executedSqls.add( sql );
			return completedFuture( 0 );
		}

		@Override
		public CompletionStage<Void> update(String sql, Object[] paramValues, boolean allowBatching, Expectation expectation) {
			executedSqls.add( sql );
			return voidFuture();
		}

		@Override
		public CompletionStage<int[]> update(String sql, List<Object[]> paramValues) {
			executedSqls.add( sql );
			return completedFuture( new int[paramValues.size()] );
		}

		@Override
		public CompletionStage<Result> select(String sql) {
			executedSqls.add( sql );
			return completedFuture( null );
		}

		@Override
		public CompletionStage<Result> select(String sql, Object[] paramValues) {
			executedSqls.add( sql );
			return completedFuture( null );
		}

		@Override
		public CompletionStage<ResultSet> selectJdbc(String sql, Object[] paramValues) {
			executedSqls.add( sql );
			return completedFuture( null );
		}

		@Override
		@Deprecated
		public <T> CompletionStage<T> insertAndSelectIdentifier(String sql, Object[] paramValues, Class<T> idClass, String idColumnName) {
			executedSqls.add( sql );
			return completedFuture( null );
		}

		@Override
		@Deprecated
		public CompletionStage<ResultSet> insertAndSelectIdentifierAsResultSet(String sql, Object[] paramValues, Class<?> idClass, String idColumnName) {
			executedSqls.add( sql );
			return completedFuture( null );
		}

		@Override
		public CompletionStage<ResultSet> selectJdbc(String sql) {
			executedSqls.add( sql );
			return completedFuture( null );
		}

		@Override
		public CompletionStage<ResultSet> executeAndSelectGeneratedValues(
				String sql,
				Object[] paramValues,
				List<Class<?>> idClass,
				List<String> generatedColumnName) {
			executedSqls.add( sql );
			return completedFuture( null );
		}

		@Override
		public <T> CompletionStage<T> selectIdentifier(String sql, Object[] paramValues, Class<T> idClass) {
			executedSqls.add( sql );
			return completedFuture( null );
		}

		@Override
		public CompletionStage<Void> beginTransaction() {
			lifecycleCalls.add( "begin" );
			return voidFuture();
		}

		@Override
		public CompletionStage<Void> commitTransaction() {
			lifecycleCalls.add( "commit" );
			return voidFuture();
		}

		@Override
		public CompletionStage<Void> rollbackTransaction() {
			lifecycleCalls.add( "rollback" );
			return voidFuture();
		}

		@Override
		public ReactiveConnection withBatchSize(int batchSize) {
			return batchSize <= 1 ? this : new BatchingConnection( this, batchSize );
		}

		@Override
		public CompletionStage<Void> executeBatch() {
			lifecycleCalls.add( "executeBatch" );
			return voidFuture();
		}

		@Override
		public CompletionStage<Void> close() {
			lifecycleCalls.add( "close" );
			return voidFuture();
		}
	}
}
