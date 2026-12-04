/*
 * SPDX-License-Identifier: Apache-2.0
 * Copyright Red Hat Inc. and Hibernate Authors
 */
package org.hibernate.reactive.session.internal;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.function.Supplier;

import static org.hibernate.reactive.util.internal.CompletionStages.supplyStage;
import static org.hibernate.reactive.util.internal.CompletionStages.voidFuture;

/**
 * The operations of a session, started one after the other.
 * <p>
 * Each operation starts when the previous one has finished, in the order of the calls,
 * including the commit or rollback of the transaction and the close of the session.
 * There are no locks: a session is used from a single thread.
 * <p>
 * Like in Hibernate ORM, a failed operation doesn't prevent the following ones from running:
 * the failure is reported to the caller of that operation only, and the exception converter
 * marks the transaction for rollback when needed. A failure can be an expected outcome,
 * for example the {@code NoResultException} of a query that expected a single result,
 * and the application can recover from it and keep using the session:
 * <pre>
 * session.createSelectionQuery( "from Book where isbn = :isbn", Book.class )
 *        .getSingleResult()                        // fails with NoResultException
 *        .handle( (book, e) -> book )              // the application recovers
 *        .thenCompose( book -> book == null
 *                ? session.persist( new Book( isbn ) )
 *                : session.merge( book ) );        // must still run
 * </pre>
 * The following operation also can't start before the operation itself is over:
 * it waits for the stage returned by the operation, not for the one returned to the caller,
 * which the caller can cancel or complete.
 * <p>
 * An operation often calls other operations of the session, for example a {@code find()}
 * runs the custom loader query of an entity with {@code @SQLSelect}. While an operation
 * runs, the nested operations run directly, otherwise they would wait for it to finish.
 * This only works until the operation waits for the database: afterwards, the nested
 * operations have to bypass the queue, see {@link ReactiveSessionInternals}.
 */
public final class OperationQueue {

	private CompletionStage<Void> previousOperation = voidFuture();

	/**
	 * Greater than zero while an operation runs (until it waits for the database)
	 */
	private int running;

	public <T> CompletionStage<T> enqueue(Supplier<CompletionStage<T>> operation) {
		if ( running > 0 ) {
			// A nested operation: run it now, it's part of the operation that is running
			return supplyStage( operation );
		}
		final CompletableFuture<Void> finished = new CompletableFuture<>();
		final CompletionStage<T> result = previousOperation.thenCompose( ignored -> {
			final CompletionStage<T> stage = run( operation );
			// The next operation starts when this one is over, whatever its outcome
			stage.whenComplete( (v, e) -> finished.complete( null ) );
			return stage;
		} );
		previousOperation = finished;
		return result;
	}

	/**
	 * @return false while an operation is running or waiting to run
	 */
	public boolean isIdle() {
		return previousOperation.toCompletableFuture().isDone();
	}

	private <T> CompletionStage<T> run(Supplier<CompletionStage<T>> operation) {
		running++;
		try {
			// supplyStage() returns a failed stage if the operation throws
			return supplyStage( operation );
		}
		finally {
			running--;
		}
	}
}
