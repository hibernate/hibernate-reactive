/*
 * SPDX-License-Identifier: Apache-2.0
 * Copyright Red Hat Inc. and Hibernate Authors
 */
package org.hibernate.reactive.stage.internal;

import org.hibernate.LockMode;
import org.hibernate.graph.spi.RootGraphImplementor;
import org.hibernate.query.criteria.JpaCriteriaInsert;
import org.hibernate.reactive.common.AffectedEntities;
import org.hibernate.reactive.common.ResultSetMapping;
import org.hibernate.reactive.pool.ReactiveConnection;
import org.hibernate.reactive.session.ReactiveStatelessSession;
import org.hibernate.reactive.session.internal.CurrentTransaction;
import org.hibernate.reactive.session.internal.ExecutableTransaction;
import org.hibernate.reactive.stage.Stage;
import org.hibernate.reactive.stage.Stage.MutationQuery;
import org.hibernate.reactive.stage.Stage.Query;
import org.hibernate.reactive.stage.Stage.SelectionQuery;

import jakarta.persistence.EntityGraph;
import jakarta.persistence.StatementReference;
import jakarta.persistence.TypedQueryReference;
import jakarta.persistence.criteria.CriteriaBuilder;
import jakarta.persistence.criteria.CriteriaDelete;
import jakarta.persistence.criteria.CriteriaQuery;
import jakarta.persistence.criteria.CriteriaUpdate;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.function.Function;

import static org.hibernate.reactive.session.internal.RollbackOnlyTransactions.clearMarkedForRollbackOnly;
import static org.hibernate.reactive.session.internal.RollbackOnlyTransactions.commitFailure;
import static org.hibernate.reactive.session.internal.RollbackOnlyTransactions.isMarkedForRollbackOnly;
import static org.hibernate.reactive.session.internal.ReactiveSessionInternals.afterOperations;
import static org.hibernate.reactive.session.internal.RollbackOnlyTransactions.rollbackOnCommit;
import static org.hibernate.reactive.util.internal.CompletionStages.failedFuture;
import static org.hibernate.reactive.util.internal.CompletionStages.returnOrRethrow;
import static org.hibernate.reactive.util.internal.CompletionStages.voidFuture;

/**
 * Implements the {@link Stage.StatelessSession} API. This delegating
 * class is needed to avoid name clashes when implementing both
 * {@code StatelessSession} and {@link org.hibernate.StatelessSession}.
 */
public class StageStatelessSessionImpl implements Stage.StatelessSession {

	private final ReactiveStatelessSession delegate;

	public StageStatelessSessionImpl(ReactiveStatelessSession delegate) {
		this.delegate = delegate;
	}

	public ReactiveConnection getReactiveConnection() {
		return delegate.getReactiveConnection();
	}

	@Override
	public <T> CompletionStage<T> find(Class<T> entityClass, Object id) {
		return delegate.reactiveFind( entityClass, id );
	}

	@Override
	public <T> CompletionStage<List<T>> find(Class<T> entityClass, Object... ids) {
		return delegate.reactiveFind( entityClass, ids );
	}

	@Override
	public <T> CompletionStage<T> find(Class<T> entityClass, Object id, LockMode lockMode) {
		return delegate.reactiveFind( entityClass, id, lockMode, null );
	}

	@Override
	public CompletionStage<Void> insert(Object entity) {
		return delegate.reactiveInsert( entity );
	}

	@Override
	public CompletionStage<Void> insert(Object... entities) {
		return delegate.reactiveInsertAll( entities.length, entities );
	}

	@Override
	public CompletionStage<Void> insert(int batchSize, Object... entities) {
		return delegate.reactiveInsertAll( batchSize, entities );
	}

	@Override
	public CompletionStage<Void> insertMultiple(List<?> entities) {
		return delegate.reactiveInsertAll( entities.size(), entities.toArray() );
	}

	@Override
	public CompletionStage<Void> delete(Object entity) {
		return delegate.reactiveDelete( entity );
	}

	@Override
	public CompletionStage<Void> delete(Object... entities) {
		return delegate.reactiveDeleteAll( entities.length, entities );
	}

	@Override
	public CompletionStage<Void> delete(int batchSize, Object... entities) {
		return delegate.reactiveDeleteAll( batchSize, entities );
	}

	@Override
	public CompletionStage<Void> deleteMultiple(List<?> entities) {
		return delegate.reactiveDeleteAll( entities.size(), entities.toArray() );
	}

	@Override
	public CompletionStage<Void> update(Object entity) {
		return delegate.reactiveUpdate( entity );
	}

	@Override
	public CompletionStage<Void> update(Object... entities) {
		return delegate.reactiveUpdateAll( entities.length, entities );
	}

	@Override
	public CompletionStage<Void> update(int batchSize, Object... entities) {
		return delegate.reactiveUpdateAll( batchSize, entities );
	}

	@Override
	public CompletionStage<Void> updateMultiple(List<?> entities) {
		return delegate.reactiveUpdateAll( entities.size(), entities.toArray() );
	}

	@Override
	public CompletionStage<Void> refresh(Object entity) {
		return delegate.reactiveRefresh( entity );
	}

	@Override
	public CompletionStage<Void> refresh(Object... entities) {
		return delegate.reactiveRefreshAll( entities.length, entities );
	}

	@Override
	public CompletionStage<Void> refresh(int batchSize, Object... entities) {
		return delegate.reactiveRefreshAll( batchSize, entities );
	}

	@Override
	public CompletionStage<Void> refreshMultiple(List<?> entities) {
		return delegate.reactiveRefreshAll( entities.size(), entities.toArray() );
	}

	@Override
	public CompletionStage<Void> refresh(Object entity, LockMode lockMode) {
		return delegate.reactiveRefresh( entity, lockMode );
	}

	@Override
	public CompletionStage<Void> upsert(Object entity) {
		return delegate.reactiveUpsert( entity );
	}

	@Override
	public CompletionStage<Void> upsert(Object... entities) {
		return delegate.reactiveUpsertAll( entities.length, entities );
	}

	@Override
	public CompletionStage<Void> upsert(int batchSize, Object... entities) {
		return delegate.reactiveUpsertAll( batchSize, entities );
	}

	@Override @Deprecated(forRemoval = true)
	public CompletionStage<Void> upsertAll(Object... entities) {
		return upsert( entities );
	}

	@Override @Deprecated(forRemoval = true)
	public CompletionStage<Void> upsertAll(int batchSize, Object... entities) {
		return upsert( batchSize, entities );
	}

	@Override
	public CompletionStage<Void> upsertMultiple(List<?> entities) {
		return delegate.reactiveUpsertAll( entities.size(), entities.toArray() );
	}

	@Override
	public <T> CompletionStage<T> fetch(T association) {
		return delegate.reactiveFetch( association, false );
	}

	@Override
	public Object getIdentifier(Object entity) {
		return delegate.getIdentifier(entity);
	}

	@Override
	public <T> CompletionStage<T> withTransaction(Function<Stage.Transaction, CompletionStage<T>> work) {
		return transactionState().execute( work, InternalTransaction<T>::new );
	}

	@Override
	public CompletionStage<Void> close() {
		CompletableFuture<Void> closing = new CompletableFuture<>();
		delegate.close( closing );
		return closing;
	}

	@Override
	public boolean isOpen() {
		return delegate.isOpen();
	}

	@Override
	public Stage.SessionFactory getFactory() {
		return delegate.getFactory().unwrap( Stage.SessionFactory.class );
	}

	@Override
	public CriteriaBuilder getCriteriaBuilder() {
		return getFactory().getCriteriaBuilder();
	}

	private CurrentTransaction<Stage.Transaction> transactionState;

	private CurrentTransaction<Stage.Transaction> transactionState() {
		if ( transactionState == null ) {
			transactionState = new CurrentTransaction<>( delegate.getReactiveConnection() );
		}
		return transactionState;
	}

	@Override
	public Stage.Transaction currentTransaction() {
		return transactionState().get();
	}

	private class InternalTransaction<R> implements Stage.Transaction, ExecutableTransaction<Stage.Transaction, CompletionStage<R>> {
		boolean rollback;
		// The transaction was rolled back because an operation marked it for rollback only
		boolean rolledBackOnly;
		Throwable error;

		@Override
		public CompletionStage<R> execute(Function<Stage.Transaction, CompletionStage<R>> work, Runnable cleanup) {
			return begin()
					.thenCompose( v -> executeInTransaction( work ) )
					.whenComplete( (t, x) -> cleanup.run() );
		}

		/**
		 * Run the code assuming that a transaction has already started so that we can
		 * differentiate an error starting a transaction (and therefore doesn't need to rollback)
		 * and an error thrown by the work.
		 */
		CompletionStage<R> executeInTransaction(Function<Stage.Transaction, CompletionStage<R>> work) {
			return voidFuture()
					.thenCompose( v -> work.apply( this ) )
					// have to capture the error here and pass it along,
					// since we can't just return a CompletionStage that
					// rolls back the transaction from the handle() function
					.handle( this::processError )
					// finally, commit or rollback the transaction, and
					// then rethrow the caught error if necessary
					.thenCompose( result -> end()
							// make sure that if rollback() throws,
							// the original error doesn't get swallowed
							.handle( this::processError )
							// finally, rethrow the original error, if any
							.thenApply( v -> returnOrRethrow( error, result ) )
					);
		}

		CompletionStage<Void> begin() {
			return afterOperations( delegate.getSharedContract(), () -> {
				clearMarkedForRollbackOnly( delegate );
				return delegate.getReactiveConnection().beginTransaction();
			} );
		}

		CompletionStage<Void> end() {
			// After the operations that were started without waiting for them
			return afterOperations( delegate.getSharedContract(), () -> {
				checkRollbackOnly();
				ReactiveConnection c = delegate.getReactiveConnection();
				return ( rollback ? c.rollbackTransaction() : c.commitTransaction() )
						.thenCompose( v -> failIfRolledBackOnly() );
			} );
		}

		void checkRollbackOnly() {
			if ( !rollback && rollbackOnCommit( delegate ) ) {
				rollback = true;
				rolledBackOnly = true;
			}
		}

		CompletionStage<Void> failIfRolledBackOnly() {
			final RuntimeException failure = rolledBackOnly ? commitFailure( delegate.getFactory() ) : null;
			return failure == null ? voidFuture() : failedFuture( failure );
		}

		<E> E processError(E result, Throwable e) {
			if ( e != null ) {
				rollback = true;
				if ( error == null ) {
					error = e;
				}
				else {
					error.addSuppressed( e );
				}
			}
			return result;
		}

		@Override
		public void markForRollback() {
			rollback = true;
		}

		@Override
		public boolean isMarkedForRollback() {
			// Same as Transaction#getRollbackOnly() in Hibernate ORM
			return rollback || isMarkedForRollbackOnly( delegate );
		}
	}

	@Override
	public <T> CompletionStage<T> find(EntityGraph<T> entityGraph, Object id) {
		Class<T> entityClass = ( (RootGraphImplementor<T>) entityGraph ).getGraphedType().getJavaType();
		return delegate.reactiveFind( entityClass, id, null, entityGraph );
	}

	@Override @Deprecated
	public <R> Query<R> createQuery(String queryString) {
		return new StageQueryImpl<>( delegate.createReactiveQuery( queryString ) );
	}

	@Override
	public <R> SelectionQuery<R> createQuery(TypedQueryReference<R> typedQueryReference) {
		return new StageSelectionQueryImpl<>( delegate.createReactiveSelectionQuery( typedQueryReference ) );
	}

	@Override
	public <R> SelectionQuery<R> createSelectionQuery(String queryString, Class<R> resultType) {
		return new StageSelectionQueryImpl<>( delegate.createReactiveSelectionQuery( queryString, resultType ) );
	}

	@Override
	public MutationQuery createMutationQuery(String queryString) {
		return new StageMutationQueryImpl<>( delegate.createReactiveMutationQuery( queryString ) );
	}

	@Override
	public MutationQuery createMutationQuery(CriteriaUpdate<?> updateQuery) {
		return new StageMutationQueryImpl<>( delegate.createReactiveMutationQuery( updateQuery ) );
	}

	@Override
	public MutationQuery createMutationQuery(CriteriaDelete<?> deleteQuery) {
		return new StageMutationQueryImpl<>( delegate.createReactiveMutationQuery( deleteQuery )  );
	}

	@Override
	public MutationQuery createMutationQuery(JpaCriteriaInsert<?> insert) {
		return new StageMutationQueryImpl<>( delegate.createReactiveMutationQuery( insert ) );
	}

	@Override
	public MutationQuery createNativeMutationQuery(String sqlString) {
		return new StageMutationQueryImpl<>( delegate.createReactiveNativeMutationQuery( sqlString ) );
	}

	@Override
	public MutationQuery createStatement(StatementReference statementReference) {
		return new StageMutationQueryImpl<>( delegate.createReactiveStatement( statementReference ) );
	}

	@Override
	public <R> SelectionQuery<R> createQuery(String queryString, Class<R> resultType) {
		return new StageSelectionQueryImpl<>( delegate.createReactiveSelectionQuery( queryString, resultType ) );
	}

	@Override
	public <R> Query<R> createNativeQuery(String queryString) {
		return new StageQueryImpl<>( delegate.createReactiveNativeQuery( queryString ) );
	}

	@Override
	public <R> Query<R> createNativeQuery(String queryString, AffectedEntities affectedEntities) {
		return new StageQueryImpl<>( delegate.createReactiveNativeQuery( queryString, affectedEntities ) );
	}

	@Override
	public <R> Query<R> createNamedQuery(String queryName) {
		return new StageQueryImpl<>( delegate.createReactiveNamedQuery( queryName ) );
	}

	@Override
	public <R> SelectionQuery<R> createNamedQuery(String queryName, Class<R> resultType) {
		return new StageSelectionQueryImpl<>( delegate.createReactiveNamedQuery( queryName, resultType ) );
	}

	@Override
	public <R> SelectionQuery<R> createNativeQuery(String queryString, Class<R> resultType) {
		return new StageSelectionQueryImpl<>( delegate.createReactiveNativeQuery( queryString, resultType ) );
	}

	@Override
	public <R> SelectionQuery<R> createNativeQuery(String queryString, Class<R> resultType, AffectedEntities affectedEntities) {
		return new StageSelectionQueryImpl<>( delegate.createReactiveNativeQuery( queryString, resultType, affectedEntities ) );
	}

	@Override
	public <R> SelectionQuery<R> createNativeQuery(String queryString, ResultSetMapping<R> resultSetMapping) {
		return new StageSelectionQueryImpl<>( delegate.createReactiveNativeQuery( queryString, resultSetMapping ) );
	}

	@Override
	public <R> SelectionQuery<R> createNativeQuery(String queryString, ResultSetMapping<R> resultSetMapping, AffectedEntities affectedEntities) {
		return new StageSelectionQueryImpl<>( delegate.createReactiveNativeQuery( queryString, resultSetMapping, affectedEntities) );
	}

	@Override
	public <R> SelectionQuery<R> createQuery(CriteriaQuery<R> criteriaQuery) {
		return new StageSelectionQueryImpl<>( delegate.createReactiveSelectionQuery( criteriaQuery ) );
	}

	@Override
	public <R> MutationQuery createQuery(CriteriaUpdate<R> criteriaUpdate) {
		return new StageMutationQueryImpl<>( delegate.createReactiveMutationQuery( criteriaUpdate ) );
	}

	@Override
	public <R> MutationQuery createQuery(CriteriaDelete<R> criteriaDelete) {
		return new StageMutationQueryImpl<>( delegate.createReactiveMutationQuery( criteriaDelete ) );
	}

	@Override
	public <T> ResultSetMapping<T> getResultSetMapping(Class<T> resultType, String mappingName) {
		return delegate.getResultSetMapping( resultType, mappingName );
	}

	@Override
	public <T> EntityGraph<T> getEntityGraph(Class<T> rootType, String graphName) {
		return delegate.getEntityGraph( rootType, graphName );
	}

	@Override
	public <T> EntityGraph<T> createEntityGraph(Class<T> rootType) {
		return delegate.createEntityGraph( rootType );
	}

	@Override
	public <T> EntityGraph<T> createEntityGraph(Class<T> rootType, String graphName) {
		return delegate.createEntityGraph( rootType, graphName );
	}
}
