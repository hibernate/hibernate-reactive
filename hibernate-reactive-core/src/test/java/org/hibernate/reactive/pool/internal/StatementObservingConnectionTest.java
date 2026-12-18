/*
 * SPDX-License-Identifier: Apache-2.0
 * Copyright Red Hat Inc. and Hibernate Authors
 */
package org.hibernate.reactive.pool.internal;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CompletionStage;

import org.hibernate.StatementObserver;
import org.hibernate.internal.IgnoredStatementObserver;
import org.hibernate.reactive.pool.BatchingConnection;
import org.hibernate.reactive.pool.ReactiveConnection;
import org.hibernate.reactive.pool.internal.StatementInspectingConnectionTest.RecordingConnection;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Unit tests for {@link StatementObservingConnection}.
 */
public class StatementObservingConnectionTest {

	@Test
	public void wrapSkipsNoOpObserversAndNullConnection() {
		RecordingConnection delegate = new RecordingConnection();
		RecordingObserver observer = new RecordingObserver();

		assertThat( StatementObservingConnection.wrap( null, observer ) ).isNull();
		assertThat( StatementObservingConnection.wrap( delegate, null ) ).isSameAs( delegate );
		assertThat( StatementObservingConnection.wrap( delegate, IgnoredStatementObserver.IGNORE ) ).isSameAs( delegate );
		assertThat( StatementObservingConnection.wrap( delegate, observer ) ).isInstanceOf( StatementObservingConnection.class );
	}

	@Test
	@SuppressWarnings("deprecation")
	public void observesAllSqlMethodsAsNotBatched() {
		RecordingConnection delegate = new RecordingConnection();
		RecordingObserver observer = new RecordingObserver();
		ReactiveConnection conn = StatementObservingConnection.wrap( delegate, observer );

		conn.execute( "s1" );
		conn.executeOutsideTransaction( "s2" );
		conn.executeUnprepared( "s3" );
		conn.update( "s4" );
		conn.update( "s5", new Object[0] );
		conn.update( "s6", new Object[0], false, (r, b, s) -> {} );
		conn.select( "s8" );
		conn.select( "s9", new Object[0] );
		conn.selectJdbc( "s10" );
		conn.selectJdbc( "s11", new Object[0] );
		conn.insertAndSelectIdentifier( "s12", new Object[0], Long.class, "id" );
		conn.insertAndSelectIdentifierAsResultSet( "s13", new Object[0], Long.class, "id" );
		conn.executeAndSelectGeneratedValues( "s14", new Object[0], List.of( Long.class ), List.of( "id" ) );
		conn.selectIdentifier( "s15", new Object[0], Long.class );

		assertThat( observer.performed ).containsExactly(
				"-1 s1", "-1 s2", "-1 s3", "-1 s4", "-1 s5", "-1 s6", "-1 s8", "-1 s9",
				"-1 s10", "-1 s11", "-1 s12", "-1 s13", "-1 s14", "-1 s15"
		);
		assertThat( delegate.executedSqls ).containsExactly(
				"s1", "s2", "s3", "s4", "s5", "s6", "s8", "s9", "s10", "s11", "s12", "s13", "s14", "s15"
		);
	}

	@Test
	public void observesEachSetOfParametersOfABatch() {
		RecordingConnection delegate = new RecordingConnection();
		RecordingObserver observer = new RecordingObserver();
		ReactiveConnection conn = StatementObservingConnection.wrap( delegate, observer );

		conn.update( "insert", List.of( new Object[] { 1 }, new Object[] { 2 }, new Object[] { 3 } ) );

		assertThat( observer.performed ).containsExactly( "1 insert", "2 insert", "3 insert" );
		assertThat( delegate.executedSqls ).containsExactly( "insert" );
	}

	@Test
	public void observesTheBatchesOfABatchingConnection() {
		RecordingConnection delegate = new RecordingConnection();
		RecordingObserver observer = new RecordingObserver();
		ReactiveConnection conn = StatementObservingConnection.wrap( delegate, observer );

		ReactiveConnection batched = conn.withBatchSize( 2 );
		assertThat( conn.withBatchSize( 1 ) ).isSameAs( conn );
		assertThat( batched ).isInstanceOf( BatchingConnection.class );

		batched.update( "insert", new Object[] { 1 }, true, (r, b, s) -> {} );
		batched.update( "insert", new Object[] { 2 }, true, (r, b, s) -> {} );
		batched.update( "insert", new Object[] { 3 }, true, (r, b, s) -> {} );
		assertThat( observer.performed ).containsExactly( "1 insert", "2 insert" );

		batched.executeBatch().toCompletableFuture().join();
		// A batch with a single set of parameters is executed as a statement that isn't batched,
		// but it's still observed as a batch
		assertThat( observer.performed ).containsExactly( "1 insert", "2 insert", "1 insert" );
		assertThat( delegate.executedSqls ).containsExactly( "insert", "insert" );
	}

	// Like observesTheBatchesOfABatchingConnection, with the StatementInspectingConnection in between,
	// as in a session
	@Test
	public void observesASingleRowBatchThroughTheInspectingConnection() {
		RecordingConnection delegate = new RecordingConnection();
		RecordingObserver observer = new RecordingObserver();
		ReactiveConnection batched = new BatchingConnection(
				StatementInspectingConnection.wrap(
						StatementObservingConnection.wrap( delegate, observer ),
						sql -> "/* i */ " + sql
				),
				2
		);

		batched.update( "insert", new Object[] { 1 }, true, (r, b, s) -> {} );
		batched.executeBatch().toCompletableFuture().join();

		assertThat( observer.performed ).containsExactly( "1 /* i */ insert" );
		assertThat( delegate.executedSqls ).containsExactly( "/* i */ insert" );
	}

	@Test
	public void observesTheInspectedSql() {
		RecordingConnection delegate = new RecordingConnection();
		RecordingObserver observer = new RecordingObserver();
		ReactiveConnection conn = StatementInspectingConnection.wrap(
				StatementObservingConnection.wrap( delegate, observer ),
				sql -> "/* i */ " + sql
		);

		conn.select( "select 1" );

		assertThat( observer.performed ).containsExactly( "-1 /* i */ select 1" );
		assertThat( delegate.executedSqls ).containsExactly( "/* i */ select 1" );
	}

	@Test
	public void observerExceptionReturnsFailedCompletionStage() {
		RecordingConnection delegate = new RecordingConnection();
		IllegalStateException failure = new IllegalStateException( "rejected" );
		ReactiveConnection conn = StatementObservingConnection.wrap( delegate, (sql, batchPosition) -> {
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
	public void doesNotObserveNonSqlLifecycleMethods() {
		RecordingConnection delegate = new RecordingConnection();
		RecordingObserver observer = new RecordingObserver();
		ReactiveConnection conn = StatementObservingConnection.wrap( delegate, observer );

		assertThat( conn.isTransactionInProgress() ).isTrue();
		assertThat( conn.currentTransactionId() ).isSameAs( delegate.txId );

		conn.beginTransaction();
		conn.commitTransaction();
		conn.rollbackTransaction();
		conn.executeBatch();
		conn.close();

		assertThat( delegate.lifecycleCalls ).containsExactly( "begin", "commit", "rollback", "executeBatch", "close" );
		assertThat( observer.performed ).isEmpty();
	}

	private static class RecordingObserver implements StatementObserver {
		final List<String> performed = new ArrayList<>();

		@Override
		public void performingSql(String sql, int batchPosition) {
			performed.add( batchPosition + " " + sql );
		}
	}
}
