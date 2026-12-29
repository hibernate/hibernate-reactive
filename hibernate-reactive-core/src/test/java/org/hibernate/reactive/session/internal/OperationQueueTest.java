/*
 * SPDX-License-Identifier: Apache-2.0
 * Copyright Red Hat Inc. and Hibernate Authors
 */
package org.hibernate.reactive.session.internal;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.hibernate.reactive.util.internal.CompletionStages.failedFuture;

/**
 * The queue on its own, with operations completed by hand.
 */
public class OperationQueueTest {

	private final OperationQueue queue = new OperationQueue();
	private final List<String> started = new ArrayList<>();

	/**
	 * An operation that starts when the queue runs it and finishes when the test completes the future.
	 */
	private CompletableFuture<String> operation(String name) {
		CompletableFuture<String> future = new CompletableFuture<>();
		queue.enqueue( () -> {
			started.add( name );
			return future;
		} );
		return future;
	}

	@Test
	public void testOperationsStartOneAfterTheOther() {
		CompletableFuture<String> first = operation( "first" );
		operation( "second" );
		assertThat( started ).containsExactly( "first" );

		first.complete( "done" );
		assertThat( started ).containsExactly( "first", "second" );
	}

	@Test
	public void testFailedOperationDoesNotBlockTheNextOne() {
		CompletableFuture<String> first = operation( "first" );
		operation( "second" );

		first.completeExceptionally( new RuntimeException( "failed" ) );
		assertThat( started ).containsExactly( "first", "second" );
	}

	@Test
	public void testOperationThrowingDoesNotBlockTheNextOne() {
		CompletionStage<Object> thrown = queue.enqueue( () -> {
			throw new RuntimeException( "thrown" );
		} );
		operation( "second" );

		assertThat( thrown.toCompletableFuture() ).isCompletedExceptionally();
		assertThat( started ).containsExactly( "second" );
	}

	@Test
	public void testCancellingTheReturnedStageDoesNotReleaseTheQueue() {
		CompletableFuture<String> first = new CompletableFuture<>();
		CompletionStage<String> returned = queue.enqueue( () -> {
			started.add( "first" );
			return first;
		} );
		operation( "second" );

		// The caller gives up, but the operation is still running
		returned.toCompletableFuture().cancel( false );
		assertThat( started ).containsExactly( "first" );

		first.complete( "done" );
		assertThat( started ).containsExactly( "first", "second" );
	}

	@Test
	public void testNestedOperationRunsDirectly() {
		// An operation that calls another operation of the session while it runs
		CompletableFuture<String> inner = new CompletableFuture<>();
		CompletableFuture<String> blocking = operation( "blocking" );
		queue.enqueue( () -> {
			started.add( "outer" );
			return queue.enqueue( () -> {
				started.add( "nested" );
				return inner;
			} );
		} );
		assertThat( started ).containsExactly( "blocking" );

		// The outer operation waited for the queue, the nested one must not wait for the outer one
		blocking.complete( "done" );
		assertThat( started ).containsExactly( "blocking", "outer", "nested" );
	}

	@Test
	public void testFailedQueuedOperationReportsItsOwnFailure() {
		CompletionStage<String> first = queue.enqueue( () -> failedFuture( new RuntimeException( "first" ) ) );
		CompletionStage<String> second = queue.enqueue( () -> CompletableFuture.completedFuture( "second" ) );

		assertThat( first.toCompletableFuture() ).isCompletedExceptionally();
		assertThat( second.toCompletableFuture() ).isCompletedWithValue( "second" );
	}
}
