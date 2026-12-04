/*
 * SPDX-License-Identifier: Apache-2.0
 * Copyright Red Hat Inc. and Hibernate Authors
 */
package org.hibernate.reactive.session.internal;

import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.function.BiConsumer;
import java.util.function.Supplier;

import org.hibernate.FindMultipleOption.OrderingMode;
import org.hibernate.FindMultipleOption.RemovalsMode;
import org.hibernate.FindMultipleOption.SessionCheckMode;
import org.hibernate.HibernateException;
import org.hibernate.LockMode;
import org.hibernate.LockOptions;
import org.hibernate.SessionException;
import org.hibernate.UnknownEntityTypeException;
import org.hibernate.UnresolvableObjectException;
import org.hibernate.bytecode.enhance.spi.interceptor.EnhancementAsProxyLazinessInterceptor;
import org.hibernate.cache.spi.access.EntityDataAccess;
import org.hibernate.collection.spi.PersistentCollection;
import org.hibernate.dialect.Dialect;
import org.hibernate.engine.creation.internal.options.StatelessOptions;
import org.hibernate.engine.internal.TenantIdHelper;
import org.hibernate.engine.spi.CollectionEntry;
import org.hibernate.engine.spi.PersistenceContext;
import org.hibernate.engine.spi.SessionImplementor;
import org.hibernate.engine.spi.SharedSessionContractImplementor;
import org.hibernate.event.monitor.spi.DiagnosticEvent;
import org.hibernate.event.monitor.spi.EventMonitor;
import org.hibernate.generator.BeforeExecutionGenerator;
import org.hibernate.generator.Generator;
import org.hibernate.graph.GraphSemantic;
import org.hibernate.graph.internal.RootGraphImpl;
import org.hibernate.graph.spi.RootGraphImplementor;
import org.hibernate.id.IdentifierGenerationException;
import org.hibernate.internal.SessionFactoryImpl;
import org.hibernate.internal.StatelessSessionImpl;
import org.hibernate.jpa.spi.NativeQueryTupleTransformer;
import org.hibernate.loader.ast.spi.CascadingFetchProfile;
import org.hibernate.loader.ast.spi.MultiIdLoadOptions;
import org.hibernate.persister.entity.EntityPersister;
import org.hibernate.proxy.HibernateProxy;
import org.hibernate.proxy.LazyInitializer;
import org.hibernate.query.IllegalMutationQueryException;
import org.hibernate.query.IllegalSelectQueryException;
import org.hibernate.query.MutationQuery;
import org.hibernate.query.UnknownNamedQueryException;
import org.hibernate.query.criteria.JpaCriteriaInsert;
import org.hibernate.query.named.spi.NamedNativeQueryMemento;
import org.hibernate.query.named.spi.NamedResultSetMappingMemento;
import org.hibernate.query.named.spi.NamedSqmQueryMemento;
import org.hibernate.query.named.spi.NamedQueryMemento;
import org.hibernate.query.named.spi.NamedSelectionMemento;
import org.hibernate.query.specification.MutationSpecification;
import org.hibernate.query.specification.internal.MutationSpecificationImpl;
import org.hibernate.query.specification.internal.SelectionSpecificationImpl;
import org.hibernate.query.spi.HqlInterpretation;
import org.hibernate.query.SelectionQuery;
import org.hibernate.query.spi.QueryImplementor;
import org.hibernate.query.sql.spi.NativeQueryImplementor;
import org.hibernate.query.sqm.internal.SqmUtil;
import org.hibernate.query.sqm.spi.SqmStatementAccess;
import org.hibernate.query.sqm.tree.spi.SqmDmlStatement;
import org.hibernate.query.sqm.tree.spi.SqmStatement;
import org.hibernate.query.sqm.tree.spi.delete.SqmDeleteStatement;
import org.hibernate.query.sqm.tree.spi.insert.SqmInsertStatement;
import org.hibernate.query.sqm.tree.spi.select.SqmQueryGroup;
import org.hibernate.query.sqm.tree.spi.select.SqmQuerySpec;
import org.hibernate.query.sqm.tree.spi.select.SqmSelectStatement;
import org.hibernate.query.sqm.tree.spi.update.SqmUpdateStatement;
import org.hibernate.reactive.common.AffectedEntities;
import org.hibernate.reactive.common.InternalStateAssertions;
import org.hibernate.reactive.common.ResultSetMapping;
import org.hibernate.reactive.engine.internal.ReactivePersistenceContextAdapter;
import org.hibernate.reactive.id.ReactiveIdentifierGenerator;
import org.hibernate.reactive.logging.internal.Log;
import org.hibernate.reactive.persister.collection.internal.ReactiveCollectionPersister;
import org.hibernate.reactive.persister.entity.internal.ReactiveEntityPersister;
import org.hibernate.reactive.pool.BatchingConnection;
import org.hibernate.reactive.pool.ReactiveConnection;
import org.hibernate.reactive.pool.internal.StatementInspectingConnection;
import org.hibernate.reactive.pool.internal.StatementObservingConnection;
import org.hibernate.reactive.query.ReactiveMutationQuery;
import org.hibernate.reactive.query.ReactiveNativeQuery;
import org.hibernate.reactive.query.ReactiveQuery;
import org.hibernate.reactive.query.ReactiveQueryImplementor;
import org.hibernate.reactive.query.ReactiveSelectionQuery;
import org.hibernate.reactive.query.sql.internal.ReactiveNativeQueryImpl;
import org.hibernate.reactive.query.sql.spi.ReactiveNativeQueryImplementor;
import org.hibernate.reactive.query.sql.spi.ReactiveNamedSqmQueryMemento;
import org.hibernate.reactive.query.sqm.internal.ReactiveMutationQueryImpl;
import org.hibernate.reactive.query.sqm.internal.ReactiveSelectionQueryImpl;
import org.hibernate.reactive.session.ReactiveConnectionSupplier;
import org.hibernate.reactive.session.ReactiveStatelessSession;
import org.hibernate.reactive.util.internal.CompletionStages.Completable;
import org.hibernate.stat.spi.StatisticsImplementor;

import jakarta.persistence.EntityGraph;
import jakarta.persistence.StatementReference;
import jakarta.persistence.Tuple;
import jakarta.persistence.TypedQueryReference;
import jakarta.persistence.criteria.CommonAbstractCriteria;
import jakarta.persistence.criteria.CriteriaDelete;
import jakarta.persistence.criteria.CriteriaQuery;
import jakarta.persistence.criteria.CriteriaSelect;
import jakarta.persistence.criteria.CriteriaStatement;
import jakarta.persistence.criteria.CriteriaUpdate;

import static org.hibernate.internal.util.ArgumentsHelper.bindReferenceArguments;
import static org.hibernate.jpa.SpecHints.HINT_SPEC_LOAD_GRAPH;
import static java.lang.Boolean.TRUE;
import static java.lang.invoke.MethodHandles.lookup;
import static java.util.function.Function.identity;
import static org.hibernate.engine.internal.ManagedTypeHelper.asPersistentAttributeInterceptable;
import static org.hibernate.engine.internal.ManagedTypeHelper.isPersistentAttributeInterceptable;
import static org.hibernate.engine.internal.TenantIdHelper.MissingRowPolicy.ALLOW;
import static org.hibernate.engine.internal.TenantIdHelper.MissingRowPolicy.THROW;
import static org.hibernate.engine.internal.Versioning.incrementVersion;
import static org.hibernate.engine.internal.Versioning.seedVersion;
import static org.hibernate.engine.internal.Versioning.setVersion;
import static org.hibernate.event.internal.DefaultInitializeCollectionEventListener.handlePotentiallyEmptyCollection;
import static org.hibernate.generator.EventType.INSERT;
import static org.hibernate.internal.util.NullnessUtil.castNonNull;
import static org.hibernate.internal.util.StringHelper.isEmpty;
import static org.hibernate.internal.util.StringHelper.isNotEmpty;
import static org.hibernate.loader.ast.spi.CascadingFetchProfile.REFRESH;
import static org.hibernate.loader.internal.CacheLoadHelper.initializeCollectionFromCache;
import static org.hibernate.pretty.MessageHelper.collectionInfoString;
import static org.hibernate.pretty.MessageHelper.infoString;
import static org.hibernate.proxy.HibernateProxy.extractLazyInitializer;
import static org.hibernate.reactive.engine.internal.ReactiveTenantIdHelper.checkStoredTenantOwnership;
import static org.hibernate.reactive.id.internal.IdentifierGeneration.castToIdentifierType;
import static org.hibernate.reactive.logging.internal.LoggerFactory.make;
import static org.hibernate.reactive.persister.entity.internal.ReactiveEntityPersister.forceInitialize;
import static org.hibernate.reactive.session.internal.SessionUtil.checkEntityFound;
import static org.hibernate.reactive.util.internal.CompletionStages.completedFuture;
import static org.hibernate.reactive.util.internal.CompletionStages.failedFuture;
import static org.hibernate.reactive.util.internal.CompletionStages.loop;
import static org.hibernate.reactive.util.internal.CompletionStages.nullFuture;
import static org.hibernate.reactive.util.internal.CompletionStages.supplyStage;
import static org.hibernate.reactive.util.internal.CompletionStages.voidFuture;

/**
 * An {@link ReactiveStatelessSession} implemented by extension of
 * the {@link StatelessSessionImpl} in Hibernate core. Extension was
 * preferred to delegation because there are places where
 * Hibernate core compares the identity of session instances.
 */
public class ReactiveStatelessSessionImpl extends StatelessSessionImpl implements ReactiveStatelessSession {

	private static final Log LOG = make( Log.class, lookup() );

	private static final MultiIdLoadOptions STATELESS_MULTI_ID_LOAD_OPTIONS = new MultiIdLoadOptions() {
		@Override
		public SessionCheckMode getSessionCheckMode() {
			return SessionCheckMode.DISABLED;
		}

		@Override
		public boolean isSecondLevelCacheCheckingEnabled() {
			return false;
		}

		@Override
		public Boolean getReadOnly(SessionImplementor session) {
			return true;
		}

		@Override
		public RemovalsMode getRemovalsMode() {
			return RemovalsMode.EXCLUDE;
		}

		@Override
		public OrderingMode getOrderingMode() {
			return OrderingMode.ORDERED;
		}

		@Override
		public LockOptions getLockOptions() {
			return LockOptions.NONE;
		}

		@Override
		public boolean isRefreshSession() {
			return false;
		}

		@Override
		public Integer getBatchSize() {
			return null;
		}
	};

	private final ReactiveConnection reactiveConnection;
	private final ReactiveStatelessSessionImpl batchingHelperSession;
	private final PersistenceContext persistenceContext;
	private final boolean connectionProvided;
	private boolean markedForRollbackOnly;
	private final Thread associatedWorkThread;
	private final OperationQueue operationQueue = new OperationQueue();

	public ReactiveStatelessSessionImpl(SessionFactoryImpl factory, StatelessOptions options, ReactiveConnection connection) {
		super( factory, options );
		associatedWorkThread = Thread.currentThread();
		connectionProvided = options.getConnection() != null;
		// The observer is called after the inspection, so that it sees the SQL that is executed
		reactiveConnection = StatementInspectingConnection.wrap(
				StatementObservingConnection.wrap( connection, getJdbcSessionContext().getStatementObserver() ),
				getJdbcSessionContext().getStatementInspector()
		);
		persistenceContext = new ReactivePersistenceContextAdapter( super.getPersistenceContext() );
		batchingHelperSession = new ReactiveStatelessSessionImpl( factory, options, reactiveConnection, persistenceContext );
	}

	/**
	 * Create a helper instance with an underling {@link BatchingConnection}
	 */
	private ReactiveStatelessSessionImpl(
			SessionFactoryImpl factory,
			StatelessOptions options,
			ReactiveConnection connection,
			PersistenceContext persistenceContext) {
		super( factory, options );
		associatedWorkThread = Thread.currentThread();
		connectionProvided = options.getConnection() != null;
		this.persistenceContext = persistenceContext;
		// StatelessSession should not allow JDBC batching, because that would change
		// its "immediate synchronous execution" model into something more like transactional
		// write-behind and be confusing. For this reason, the default batch size is always set to 0.
		// When a user calls the CRUD operations for batching, we set the batch size to the same number of
		// objects to process, therefore, there is no write-behind behavior.
		reactiveConnection = new BatchingConnection( connection, 0 );
		batchingHelperSession = this;
	}

	private LockMode getNullSafeLockMode(LockMode lockMode) {
		return lockMode == null ? LockMode.NONE : lockMode;
	}

	@Override
	public PersistenceContext getPersistenceContext() {
		return persistenceContext;
	}

	@Override
	public void checkOpen() {
		//The checkOpen check is invoked on all most used public API, making it an
		//excellent hook to also check for the right thread to be used
		//(which is an assertion so costs us nothing in terms of performance, after inlining).
		threadCheck();
		super.checkOpen();
	}

	private void threadCheck() {
		InternalStateAssertions.assertCurrentThreadMatches( associatedWorkThread );
	}

	/**
	 * Run an operation after the ones already started on this session.
	 *
	 * @see OperationQueue
	 */
	public <T> CompletionStage<T> enqueue(Supplier<CompletionStage<T>> operation) {
		// Throw directly instead of failing the returned stage
		// (this also checks that we are on the right thread)
		checkOpen();
		return operationQueue.enqueue( operation );
	}

	/**
	 * Run an operation after the ones already started, even if the session is closed.
	 *
	 * @see ReactiveSessionInternals#afterOperations
	 */
	public <T> CompletionStage<T> afterOperations(Supplier<CompletionStage<T>> operation) {
		return operationQueue.enqueue( operation );
	}

	@Override
	public Dialect getDialect() {
		return getJdbcServices().getDialect();
	}

	@Override
	public SharedSessionContractImplementor getSharedContract() {
		return this;
	}

	@Override
	public PersistenceContext getPersistenceContextInternal() {
		return persistenceContext;
	}

	@Override
	public ReactiveConnection getReactiveConnection() {
		return reactiveConnection;
	}

	@Override
	public void checkTransactionNeededForUpdateOperation(String exceptionMessage) {
		//no-op because we don't support transactions
	}

	@Override
	public <T> CompletionStage<T> reactiveGet(Class<T> entityClass, Object id) {
		return enqueue( () -> doReactiveGet( entityClass.getName(), id, LockMode.NONE, null ) );
	}

	@Override
	public <T> CompletionStage<List<T>> reactiveGet(Class<T> entityClass, Object... ids) {
		return enqueue( () -> {
			for ( Object id : ids ) {
				if ( id == null ) {
					return failedFuture( new IllegalArgumentException( "Null id" ) );
				}
			}

			Object[] sids = new Object[ids.length];
			System.arraycopy( ids, 0, sids, 0, ids.length );

			return getEntityPersister( entityClass.getName() )
					.reactiveMultiLoad( sids, this, STATELESS_MULTI_ID_LOAD_OPTIONS )
					.whenComplete( (list, e) -> {
						if ( getPersistenceContext().isLoadFinished() ) {
							getPersistenceContext().clear();
						}
					} )
					.thenApply( list -> (List<T>) list );
		} );
	}

	@Override
	public <T> CompletionStage<T> reactiveGet(String entityName, Object id) {
		return enqueue( () -> doReactiveGet( entityName, id, LockMode.NONE, null ) );
	}

	@Override
	public <T> CompletionStage<T> reactiveGet(Class<T> entityClass, Object id, LockMode lockMode, EntityGraph<T> fetchGraph) {
		return enqueue( () -> doReactiveGet( entityClass.getName(), id, lockMode, fetchGraph ) );
	}

	@Override
	public <T> CompletionStage<T> reactiveGet(String entityName, Object id, LockMode lockMode, EntityGraph<T> fetchGraph) {
		return enqueue( () -> doReactiveGet( entityName, id, lockMode, fetchGraph ) );
	}

	private <T> CompletionStage<T> doReactiveGet(String entityName, Object id, LockMode lockMode, EntityGraph<T> fetchGraph) {
		checkOpen();

		// differs from core, because core doesn't let us pass an EntityGraph
		if ( fetchGraph != null ) {
			getLoadQueryInfluencers()
					.getEffectiveEntityGraph()
					.applyGraph( (RootGraphImplementor<T>) fetchGraph, GraphSemantic.FETCH );
		}

		ReactiveEntityPersister persister = getEntityPersister( entityName );
		if ( persister.canReadFromCache() ) {
			final Object cachedEntity = loadFromSecondLevelCache( persister, generateEntityKey( id, persister ), null, lockMode );
			if ( cachedEntity != null ) {
				getPersistenceContext().clear();
				return completedFuture( (T) cachedEntity );
			}
		}
		return persister
				.reactiveLoad( id, null, getNullSafeLockMode( lockMode ), this )
				.whenComplete( (v, e) -> {
					if ( getPersistenceContext().isLoadFinished() ) {
						getPersistenceContext().clear();
					}
					getLoadQueryInfluencers().getEffectiveEntityGraph().clear();
				} )
				.thenApply( entity -> (T) entity );
	}

	private ReactiveEntityPersister getEntityPersister(String entityName) {
		return (ReactiveEntityPersister) getFactory().getMappingMetamodel()
				.getEntityDescriptor( entityName );
	}

	@Override
	public ReactiveEntityPersister getEntityPersister(String entityName, Object object) throws HibernateException {
		return (ReactiveEntityPersister) super.getEntityPersister( entityName, object );
	}

	@Override
	public CompletionStage<Void> reactiveInsert(Object entity) {
		return enqueue( () -> {
			final ReactiveEntityPersister persister = getEntityPersister( null, entity );
			final Object[] state = persister.getValues( entity );
			return reactiveInsert( entity, state, persister )
					.thenCompose( id -> recreateCollections( entity, id, persister ) )
					.thenAccept( id -> {
						firePostInsert( entity, id, state, persister );
						final StatisticsImplementor statistics = getFactory().getStatistics();
						if ( statistics.isStatisticsEnabled() ) {
							statistics.insertEntity( persister.getEntityName() );
						}
					} );
		} );
	}

	private static class Loop {
		private CompletionStage<Void> loop = voidFuture();

		public void then(Supplier<CompletionStage<Void>> step) {
			loop = loop.thenCompose( v -> step.get() );
		}

		public void whenComplete(BiConsumer<Void, Throwable> consumer) {
			loop = loop.whenComplete( consumer );
		}
	}

	private CompletionStage<Void> recreateCollections(Object entity, Object id, EntityPersister persister) {
		final Completable<Void> stage = new Completable<>();
		final String entityName = persister.getEntityName();
		final EventMonitor eventMonitor = getEventMonitor();
		final Loop loop = new Loop();
		forEachOwnedCollection(
				entity, id, persister, (descriptor, collection) -> {
					firePreRecreate( descriptor, collection, id, entityName, entity );
					final DiagnosticEvent event = eventMonitor.beginCollectionRecreateEvent();
					loop.then( () -> supplyStage( () -> ( (ReactiveCollectionPersister) descriptor )
							.reactiveRecreate( collection, id, this ) )
							.whenComplete( (t, throwable) -> eventMonitor
									.completeCollectionRecreateEvent( event, id, descriptor.getRole(), throwable != null, this )
							)
							.thenAccept( unused -> {
								final StatisticsImplementor statistics = getFactory().getStatistics();
								if ( statistics.isStatisticsEnabled() ) {
									statistics.recreateCollection( descriptor.getRole() );
								}
								firePostRecreate( descriptor, collection, id, entityName, entity );
							} )
					);
				}
		);
		loop.whenComplete( stage::complete );
		return stage.getStage();
	}

	private CompletionStage<?> reactiveInsert(Object entity, Object[] state, ReactiveEntityPersister persister) {
		if ( persister.isVersioned() && seedVersion( entity, state, persister, this ) ) {
			persister.setValues( entity, state );
		}
		final Generator generator = persister.getGenerator();
		if ( generator.generatedBeforeExecution( entity, this ) ) {
			return generatedIdBeforeInsert( entity, persister, generator, state );
		}
		if ( generator.generatedOnExecution( entity, this ) ) {
			return generateIdOnInsert( entity, persister, generator, state );
		}
		return applyAssignedIdentifierInsert( entity, persister, state );
	}

	private CompletionStage<?> applyAssignedIdentifierInsert(Object entity, ReactiveEntityPersister persister, Object[] state) {
		Object id = persister.getIdentifier( entity, this );
		if ( id == null ) {
			return failedFuture( new IdentifierGenerationException( "Identifier of entity '" + persister.getEntityName() + "' must be manually assigned before calling 'insert()'" ) );
		}
		if ( firePreInsert( entity, id, state, persister ) ) {
			return completedFuture( id );
		}
		getInterceptor().onInsert( entity, id, state, persister.getPropertyNames(), persister.getPropertyTypes() );
		final EventMonitor eventMonitor = getEventMonitor();
		final DiagnosticEvent event = eventMonitor.beginEntityInsertEvent();
		// try-block
		return supplyStage( () -> persister.insertReactive( id, state, entity, this ) )
				// finally: catches error in case insertReactive fails before returning a CompletionStage
				.whenComplete( (generatedValues, throwable) -> eventMonitor
						.completeEntityInsertEvent( event, id, persister.getEntityName(), throwable != null, this )
				);
	}

	private CompletionStage<?> generateIdOnInsert(
			Object entity,
			ReactiveEntityPersister persister,
			Generator generator,
			Object[] state) {
		if ( !generator.generatesOnInsert() ) {
			throw new IdentifierGenerationException( "Identifier generator must generate on insert" );
		}
		if ( firePreInsert( entity, null, state, persister ) ) {
			return nullFuture();
		}
		getInterceptor().onInsert( entity, null, state, persister.getPropertyNames(), persister.getPropertyTypes() );
		final EventMonitor eventMonitor = getEventMonitor();
		final DiagnosticEvent event = eventMonitor.beginEntityInsertEvent();
		// try-block
		return supplyStage( () -> persister
				.insertReactive( state, entity, this )
				.thenApply( generatedValues -> castNonNull( generatedValues )
						.getGeneratedValue( persister.getIdentifierMapping() )
				) )
				// finally-block: catch the exceptions from insertReactive and getGeneratedValues
				.whenComplete( (id, throwable) -> eventMonitor
						.completeEntityInsertEvent( event, id, persister.getEntityName(), throwable != null, this )
				)
				.thenApply( id -> {
					persister.setIdentifier( entity, id, this );
					return id;
				} );
	}

	private CompletionStage<?> generatedIdBeforeInsert(
			Object entity,
			ReactiveEntityPersister persister,
			Generator generator,
			Object[] state) {
		if ( !generator.generatesOnInsert() ) {
			return failedFuture( new IdentifierGenerationException( "Identifier generator must generate on insert" ) );
		}
		return generateIdForInsert( entity, generator, persister )
				.thenCompose( id -> {
					persister.setIdentifier( entity, id, this );
					if ( firePreInsert( entity, id, state, persister ) ) {
						return completedFuture( id );
					}
					getInterceptor().onInsert( entity, id, state, persister.getPropertyNames(), persister.getPropertyTypes() );
					final EventMonitor eventMonitor = getEventMonitor();
					final DiagnosticEvent event = eventMonitor.beginEntityInsertEvent();
					// try-block
					return supplyStage( () -> persister.insertReactive( id, state, entity, this ) )
							// finally: catches error in case insertReactive fails before returning a CompletionStage
							.whenComplete( (generatedValues, throwable) -> eventMonitor
									.completeEntityInsertEvent( event, id, persister.getEntityName(), throwable != null, this )
							)
							.thenApply( identity() );
				} );
	}

	private CompletionStage<?> generateIdForInsert(Object entity, Generator generator, ReactiveEntityPersister persister) {
		final Object currentValue = generator.allowAssignedIdentifiers() ? persister.getIdentifier( entity ) : null;
		if ( generator instanceof ReactiveIdentifierGenerator<?> reactiveGenerator ) {
			return reactiveGenerator.generate( (ReactiveConnectionSupplier) this, entity, currentValue, INSERT )
					.thenApply( id -> castToIdentifierType( id, persister ) );
		}

		return completedFuture( ( (BeforeExecutionGenerator) generator ).generate( this, entity, currentValue, INSERT ) );
	}

	@Override
	public CompletionStage<Void> reactiveDelete(Object entity) {
		return enqueue( () -> {
			final ReactiveEntityPersister persister = getEntityPersister( null, entity );
			final Object id = persister.getIdentifier( entity, this );
			TenantIdHelper.validateAssignedTenantId( entity, id, persister, this );
			return changesOtherTables( persister )
					? checkStoredTenantOwnership( id, persister, this, THROW ).thenCompose( v -> executeReactiveDelete( entity, id, persister ) )
					: executeReactiveDelete( entity, id, persister );
		} );
	}

	/**
	 * Without the tenant column, the changes to secondary tables and collection tables are not restricted to the tenant
	 */
	private static boolean changesOtherTables(EntityPersister persister) {
		return persister.hasMultipleTables() || persister.hasOwnedCollections();
	}

	private CompletionStage<Void> executeReactiveDelete(Object entity, Object id, ReactiveEntityPersister persister) {
		final Object version = persister.getVersion( entity );
		if ( firePreDelete( entity, id, persister ) ) {
			return voidFuture();
		}

		getInterceptor().onDelete( entity, id, persister.getPropertyNames(), persister.getPropertyTypes() );
		return removeCollections( entity, id, persister )
				.thenCompose( v -> {
					final Object ck = lockCacheItem( id, version, persister );
					final EventMonitor eventMonitor = getEventMonitor();
					final DiagnosticEvent event = eventMonitor.beginEntityDeleteEvent();
					// try-block
					return supplyStage( () -> persister.deleteReactive( id, version, entity, this ) )
							// finally-block
							.whenComplete( (unused, throwable) -> eventMonitor
									.completeEntityDeleteEvent( event, id, persister.getEntityName(), throwable != null, this )
							)
							.thenAccept( unused -> removeCacheItem( ck, persister ) );
				} )
				.thenAccept( v -> {
					firePostDelete( entity, id, persister );
					final StatisticsImplementor statistics = getFactory().getStatistics();
					if ( statistics.isStatisticsEnabled() ) {
						statistics.deleteEntity( persister.getEntityName() );
					}
				} );
	}

	private CompletionStage<Void> removeCollections(Object entity, Object id, EntityPersister persister) {
		if ( persister.hasOwnedCollections() ) {
			final Loop loop = new Loop();
			final Completable<Void> stage = new Completable<>();
			final String entityName = persister.getEntityName();
			forEachOwnedCollection(
					entity, id, persister,
					(descriptor, collection) -> {
						firePreRemove( descriptor, collection, id, entityName, entity );
						final EventMonitor eventMonitor = getEventMonitor();
						final DiagnosticEvent event = eventMonitor.beginCollectionRemoveEvent();
						loop.then( () -> supplyStage( () -> ( (ReactiveCollectionPersister) descriptor )
								.reactiveRemove( id, this ) )
								.whenComplete( (unused, throwable) -> eventMonitor
										.completeCollectionRemoveEvent( event, id, descriptor.getRole(), throwable != null, this )
								)
								.thenAccept( v -> {
									firePostRemove( descriptor, collection, id, entityName, entity );
									final StatisticsImplementor statistics = getFactory().getStatistics();
									if ( statistics.isStatisticsEnabled() ) {
										statistics.removeCollection( descriptor.getRole() );
									}
								} )
						);
					}
			);
			loop.whenComplete( stage::complete );
			return stage.getStage();
		}
		return voidFuture();
	}

	@Override
	public CompletionStage<Void> reactiveUpdate(Object entity) {
		return enqueue( () -> {
			if ( entity instanceof HibernateProxy proxy ) {
				final LazyInitializer hibernateLazyInitializer = proxy.getHibernateLazyInitializer();
				return hibernateLazyInitializer.isUninitialized()
						? failedFuture( LOG.uninitializedProxyUpdate( entity.getClass() ) )
						: executeReactiveUpdate( hibernateLazyInitializer.getImplementation() );
			}

			return executeReactiveUpdate( entity );
		} );
	}

	/**
	 * @param entity a detached entity or initialized proxy
	 *
	 * @return a void stage
	 */
	private CompletionStage<Void> executeReactiveUpdate(Object entity) {
		final ReactiveEntityPersister persister = getEntityPersister( null, entity );
		final Object id = persister.getIdentifier( entity, this );
		TenantIdHelper.validateAssignedTenantId( entity, id, persister, this );
		return changesOtherTables( persister )
				? checkStoredTenantOwnership( id, persister, this, THROW ).thenCompose( v -> executeReactiveUpdate( entity, id, persister ) )
				: executeReactiveUpdate( entity, id, persister );
	}

	private CompletionStage<Void> executeReactiveUpdate(Object entity, Object id, ReactiveEntityPersister persister) {
		final Object[] state = persister.getValues( entity );
		final Object oldVersion = persister.isVersioned() ? persister.getVersion( entity ) : null;
		if ( persister.isVersioned() ) {
			final Object newVersion = incrementVersion( entity, oldVersion, persister, this );
			setVersion( state, newVersion, persister );
			persister.setValues( entity, state );
		}

		if ( firePreUpdate(entity, id, state, persister) ) {
			return voidFuture();
		}

		getInterceptor().onUpdate( entity, id, state, persister.getPropertyNames(), persister.getPropertyTypes() );
		final Object ck = lockCacheItem( id, oldVersion, persister );
		final EventMonitor eventMonitor = getEventMonitor();
		final DiagnosticEvent event = eventMonitor.beginEntityUpdateEvent();
		// try-block
		return supplyStage( () -> persister
				.updateReactive( id, state, null, false, null, oldVersion, entity, null, this ) )
				// finally-block
				.whenComplete( (generatedValues, throwable) -> eventMonitor
						.completeEntityUpdateEvent( event, id, persister.getEntityName(), throwable != null, this )
				)
				.thenAccept( generatedValues -> removeCacheItem( ck, persister ) )
				.thenCompose( v -> removeAndRecreateCollections( entity, id, persister ) )
				.thenAccept( v -> {
					firePostUpdate( entity, id, state, persister );
					final StatisticsImplementor statistics = getFactory().getStatistics();
					if ( statistics.isStatisticsEnabled() ) {
						statistics.updateEntity( persister.getEntityName() );
					}
				} );
	}

	private CompletionStage<Void> removeAndRecreateCollections(Object entity, Object id, EntityPersister persister) {
		if ( persister.hasOwnedCollections() ) {
			final String entityName = persister.getEntityName();
			final Completable<Void> stage = new Completable<>();
			final Loop loop = new Loop();
			forEachOwnedCollection(
					entity, id, persister,
					(descriptor, collection) -> {
						firePreUpdate( descriptor, collection, id, entityName, entity );
						final EventMonitor eventMonitor = getEventMonitor();
						final DiagnosticEvent event = eventMonitor.beginCollectionRemoveEvent();
						ReactiveCollectionPersister reactivePersister = (ReactiveCollectionPersister) descriptor;
						loop.then( () -> supplyStage( () -> reactivePersister
								.reactiveRemove( id, this )
								.thenCompose( v -> reactivePersister.reactiveRecreate( collection, id, this ) ) )
								.whenComplete( (unused, throwable) -> eventMonitor
										.completeCollectionRemoveEvent( event, id, descriptor.getRole(), throwable != null, this )
								)
								.thenAccept( v -> {
									firePostUpdate( descriptor, collection, id, entityName, entity);
									final StatisticsImplementor statistics = getFactory().getStatistics();
									if ( statistics.isStatisticsEnabled() ) {
										statistics.updateCollection( descriptor.getRole() );
									}
								} )
						);
					}
			);
			loop.whenComplete( stage::complete );
			return stage.getStage();
		}
		return voidFuture();
	}

	@Override
	public CompletionStage<Void> reactiveRefresh(Object entity) {
		return enqueue( () -> doReactiveRefresh( bestGuessEntityName( entity ), entity, LockMode.NONE ) );
	}

	@Override
	public CompletionStage<Void> reactiveRefresh(Object entity, LockMode lockMode) {
		return enqueue( () -> doReactiveRefresh( bestGuessEntityName( entity ), entity, lockMode ) );
	}

	private CompletionStage<Void> doReactiveRefresh(String entityName, Object entity, LockMode lockMode) {
		checkOpen();
		final ReactiveEntityPersister persister = getEntityPersister( entityName, entity );
		final Object id = persister.getIdentifier( entity, this );

		if ( LOG.isTraceEnabled() ) {
			LOG.tracev( "Refreshing transient {0}", infoString( persister, id, getFactory() ) );
		}

		if ( persister.canWriteToCache() ) {
			final EntityDataAccess cacheAccess = persister.getCacheAccessStrategy();
			if ( cacheAccess != null ) {
				final Object ck = cacheAccess.generateCacheKey( id, persister, getFactory(), getTenantIdentifier() );
				cacheAccess.evict( ck );
			}
		}

		return fromInternalFetchProfile( REFRESH, () -> persister.reactiveLoad( id, entity, getNullSafeLockMode( lockMode ), this ) )
				.thenAccept( result -> {
					UnresolvableObjectException.throwIfNull( result, id, persister.getEntityName() );
					if ( getPersistenceContext().isLoadFinished() ) {
						getPersistenceContext().clear();
					}
				} );
	}

	private CompletionStage<?> fromInternalFetchProfile(CascadingFetchProfile cascadingFetchProfile, Supplier<CompletionStage<?>> supplier) {
		CascadingFetchProfile previous = getLoadQueryInfluencers().getEnabledCascadingFetchProfile();
		return supplyStage( () -> {
					getLoadQueryInfluencers().setEnabledCascadingFetchProfile( cascadingFetchProfile );
					return supplier.get();
				} )
				.whenComplete( (o, throwable) -> getLoadQueryInfluencers().setEnabledCascadingFetchProfile( previous ) );
	}

	/**
	 * @see StatelessSessionImpl#upsert(Object)
	 */
	@Override
	public CompletionStage<Void> reactiveUpsert(Object entity) {
		return enqueue( () -> {
			final ReactiveEntityPersister persister = getEntityPersister( null, entity );
			TenantIdHelper.initializeIdentifierTenant( entity, persister, this );
			final Object id = idToUpsert( entity, persister );
			TenantIdHelper.validateIdentifierTenant( id, persister, this );
			final Object[] state = persister.getValues( entity );
			TenantIdHelper.initializeTenantId( entity, state, persister, this );
			return changesOtherTables( persister )
					// A missing row is not an error: the upsert inserts it
					? checkStoredTenantOwnership( id, persister, this, ALLOW )
							.thenCompose( v -> executeReactiveUpsert( entity, id, state, persister ) )
					: executeReactiveUpsert( entity, id, state, persister );
		} );
	}

	private CompletionStage<Void> executeReactiveUpsert(Object entity, Object id, Object[] state, ReactiveEntityPersister persister) {
		if ( firePreUpsert( entity, id, state, persister ) ) {
			return voidFuture();
		}
		getInterceptor().onUpsert( entity, id, state, persister.getPropertyNames(), persister.getPropertyTypes() );
		final Object oldVersion = versionToUpsert( entity, persister, state );
		final Object ck = lockCacheItem( id, oldVersion, persister );
		final EventMonitor eventMonitor = getEventMonitor();
		final DiagnosticEvent event = eventMonitor.beginEntityUpsertEvent();
		return supplyStage( () -> persister
				.mergeReactive( id, state, null, false, null, oldVersion, entity, null, this ) )
				.whenComplete( (v, throwable) -> eventMonitor
						.completeEntityUpsertEvent( event, id, persister.getEntityName(), throwable != null, this )
				)
				.thenAccept( v -> {
					removeCacheItem( ck, persister );
					final StatisticsImplementor statistics = getFactory().getStatistics();
					if ( statistics.isStatisticsEnabled() ) {
						statistics.upsertEntity( persister.getEntityName() );
					}
				} )
				.thenCompose( v -> removeAndRecreateCollections( entity, id, persister ) )
				.thenAccept( v -> firePostUpsert( entity, id, state, persister ) );
	}

	@Override
	public CompletionStage<Void> reactiveUpsertAll(int batchSize, Object... entities) {
		return enqueue( () -> {
			final Integer jdbcBatchSize = batchingHelperSession.getJdbcBatchSize();
			batchingHelperSession.setJdbcBatchSize( batchSize );
			final ReactiveConnection connection = batchingConnection( batchSize );
			return loop( entities, batchingHelperSession::reactiveUpsert )
					.thenCompose( v -> connection.executeBatch() )
					.whenComplete( (v, throwable) -> batchingHelperSession.setJdbcBatchSize( jdbcBatchSize ) );
		} );
	}

	@Override
	public CompletionStage<Void> reactiveInsertAll(Object... entities) {
		return enqueue( () -> loop( entities, batchingHelperSession::reactiveInsert )
				.thenCompose( v -> batchingHelperSession.getReactiveConnection().executeBatch() ) );
	}

	@Override
	public CompletionStage<Void> reactiveInsertAll(int batchSize, Object... entities) {
		return enqueue( () -> {
			final Integer jdbcBatchSize = batchingHelperSession.getJdbcBatchSize();
			batchingHelperSession.setJdbcBatchSize( batchSize );
			final ReactiveConnection connection = batchingConnection( batchSize );
			return loop( entities, batchingHelperSession::reactiveInsert )
					.thenCompose( v -> connection.executeBatch() )
					.whenComplete( (v, throwable) -> batchingHelperSession.setJdbcBatchSize( jdbcBatchSize ) );
		} );
	}

	@Override
	public CompletionStage<Void> reactiveUpdateAll(Object... entities) {
		return enqueue( () -> loop( entities, batchingHelperSession::reactiveUpdate )
				.thenCompose( v -> batchingHelperSession.getReactiveConnection().executeBatch() ) );
	}

	@Override
	public CompletionStage<Void> reactiveUpdateAll(int batchSize, Object... entities) {
		return enqueue( () -> {
			final Integer jdbcBatchSize = batchingHelperSession.getJdbcBatchSize();
			batchingHelperSession.setJdbcBatchSize( batchSize );
			final ReactiveConnection connection = batchingConnection( batchSize );
			return loop( entities, batchingHelperSession::reactiveUpdate )
					.thenCompose( v -> connection.executeBatch() )
					.whenComplete( (v, throwable) -> batchingHelperSession.setJdbcBatchSize( jdbcBatchSize ) );
		} );
	}

	@Override
	public CompletionStage<Void> reactiveDeleteAll(Object... entities) {
		return enqueue( () -> loop( entities, batchingHelperSession::reactiveDelete )
				.thenCompose( v -> batchingHelperSession.getReactiveConnection().executeBatch() ) );
	}

	@Override
	public CompletionStage<Void> reactiveDeleteAll(int batchSize, Object... entities) {
		return enqueue( () -> {
			final Integer jdbcBatchSize = batchingHelperSession.getJdbcBatchSize();
			batchingHelperSession.setJdbcBatchSize( batchSize );
			final ReactiveConnection connection = batchingConnection( batchSize );
			return loop( entities, batchingHelperSession::reactiveDelete )
					.thenCompose( v -> connection.executeBatch() )
					.whenComplete( (v, throwable) -> batchingHelperSession.setJdbcBatchSize( jdbcBatchSize ) );
		} );
	}

	@Override
	public CompletionStage<Void> reactiveRefreshAll(Object... entities) {
		return enqueue( () -> loop( entities, batchingHelperSession::reactiveRefresh )
				.thenCompose( v -> batchingHelperSession.getReactiveConnection().executeBatch() ) );
	}

	@Override
	public CompletionStage<Void> reactiveRefreshAll(int batchSize, Object... entities) {
		return enqueue( () -> {
			final Integer jdbcBatchSize = batchingHelperSession.getJdbcBatchSize();
			batchingHelperSession.setJdbcBatchSize( batchSize );
			final ReactiveConnection connection = batchingConnection( batchSize );
			return loop( entities, batchingHelperSession::reactiveRefresh )
					.thenCompose( v -> connection.executeBatch() )
					.whenComplete( (v, throwable) -> batchingHelperSession.setJdbcBatchSize( jdbcBatchSize ) );
		} );
	}

	private ReactiveConnection batchingConnection(int batchSize) {
		return batchingHelperSession.getReactiveConnection()
				.withBatchSize( batchSize );
	}

	@Override
	public CompletionStage<Object> reactiveInternalLoad(String entityName, Object id, boolean eager, boolean nullable) {
		Object object = super.internalLoad( entityName, id, eager, nullable );
		return object instanceof CompletionStage<?>
				? (CompletionStage<Object>) object
				: completedFuture( object );
	}

	@Override
	public CompletionStage<Object> reactiveImmediateLoad(String entityName, Object id) {
		if ( persistenceContext.isLoadFinished() ) {
			throw new SessionException( "proxies cannot be fetched by a stateless session" );
		}
		// unless we are still in the process of handling a top-level load
		return doReactiveGet( entityName, id, LockMode.NONE, null );
	}

	@Override
	protected Object internalLoadGet(String entityName, Object id, PersistenceContext persistenceContext) {
		// otherwise immediately materialize it

		// IMPLEMENTATION NOTE: increment/decrement the load count before/after getting the value
		//                      to ensure that #get does not clear the PersistenceContext.
		persistenceContext.beforeLoad();
		return this.doReactiveGet( entityName, id, LockMode.NONE, null )
				.whenComplete( (r, e) -> persistenceContext.afterLoad() );
	}

	@Override
	public CompletionStage<Void> reactiveInitializeCollection(PersistentCollection<?> collection, boolean writing) {
		checkOpen();
		final CollectionEntry ce = persistenceContext.getCollectionEntry( collection );
		if ( ce == null ) {
			throw new HibernateException( "no entry for collection" );
		}
        if ( collection.wasInitialized() ) {
            return voidFuture();
        }
		else {
            final ReactiveCollectionPersister loadedPersister =
                    (ReactiveCollectionPersister) ce.getLoadedPersister();
            final Object loadedKey = ce.getLoadedKey();
            if ( LOG.isTraceEnabled() ) {
                LOG.trace( "Initializing collection "
                        + collectionInfoString( loadedPersister, collection, loadedKey, this ) );
            }
            final boolean foundInCache =
                    initializeCollectionFromCache( loadedKey, loadedPersister, collection, this );
            if ( foundInCache ) {
                LOG.trace( "Collection initialized from cache" );
                return voidFuture();
            }
            else {
                return loadedPersister.reactiveInitialize( loadedKey, this )
                        .thenAccept( v -> {
                            handlePotentiallyEmptyCollection( collection, persistenceContext, loadedKey, loadedPersister );
                            LOG.trace( "Collection initialized" );
                            final StatisticsImplementor statistics = getFactory().getStatistics();
                            if ( statistics.isStatisticsEnabled() ) {
                                statistics.fetchCollection( loadedPersister.getRole() );
                            }
                        } );
            }
        }
    }

	@Override
	public <T> CompletionStage<T> reactiveFetch(T association, boolean unproxy) {
		return enqueue( () -> doReactiveFetch( association, unproxy ) );
	}

	public <T> CompletionStage<T> internalReactiveFetch(T association, boolean unproxy) {
		checkOpen();
		return doReactiveFetch( association, unproxy );
	}

	private <T> CompletionStage<T> doReactiveFetch(T association, boolean unproxy) {
		if ( association == null ) {
			return nullFuture();
		}

		final PersistenceContext persistenceContext = getPersistenceContext();
		final LazyInitializer initializer = extractLazyInitializer( association );
		if ( initializer != null ) {
			return initializer.isUninitialized()
					? fetchUninitialized( association, unproxy, initializer, persistenceContext )
					: completedFuture( unproxy ? (T) initializer.getImplementation() : association );
		}
		else if ( isPersistentAttributeInterceptable( association ) ) {
			if ( asPersistentAttributeInterceptable( association ).$$_hibernate_getInterceptor()
					instanceof EnhancementAsProxyLazinessInterceptor proxyInterceptor ) {
				proxyInterceptor.setSession( this );
				return forceInitialize( association, null, proxyInterceptor.getIdentifier(), proxyInterceptor.getEntityName(), this )
						.whenComplete( (i,e) -> {
							proxyInterceptor.unsetSession();
							if ( persistenceContext.isLoadFinished() ) {
								persistenceContext.clear();
							}
						} )
						.thenApply( i -> association );
			}
		}
		else if ( association instanceof PersistentCollection<?> collection && !collection.wasInitialized() ) {
			final ReactiveCollectionPersister collectionDescriptor = (ReactiveCollectionPersister) getFactory()
					.getMappingMetamodel().getCollectionDescriptor( collection.getRole() );

			final Object key = collection.getKey();
			persistenceContext.addUninitializedCollection( collectionDescriptor, collection, key );
			collection.setCurrentSession( this );
			return supplyStage( () -> {
				if ( initializeCollectionFromCache( key, collectionDescriptor, collection, this ) ) {
					LOG.trace( "Collection fetched from cache" );
					return completedFuture( association );
				}
				else {
					return collectionDescriptor
							.reactiveInitialize( key, this )
							.thenApply( v -> {
								handlePotentiallyEmptyCollection( collection, getPersistenceContextInternal(), key, collectionDescriptor );
								LOG.trace( "Collection fetched" );
								final StatisticsImplementor statistics = getFactory().getStatistics();
								if ( statistics.isStatisticsEnabled() ) {
									statistics.fetchCollection( collectionDescriptor.getRole() );
								}
								return association;
							} );
				}
			} ).whenComplete( (t, throwable) -> {
				collection.$$_hibernate_setInstanceId( 0 );
				collection.unsetSession( this );
				if ( persistenceContext.isLoadFinished() ) {
					persistenceContext.clear();
				}
			} );
		}

		return completedFuture( association );
	}

	private <T> CompletionStage<T> fetchUninitialized(
			T association,
			boolean unproxy,
			LazyInitializer initializer,
			PersistenceContext persistenceContext) {
		final String entityName = initializer.getEntityName();
		final Object id = initializer.getIdentifier();
		initializer.setSession( this );
		persistenceContext.beforeLoad();
		return reactiveImmediateLoad( entityName, id )
				.thenApply( entity -> {
					checkEntityFound( this, entityName, id, entity );
					initializer.setImplementation( entity );
					return unproxy ? (T) entity : association;
				} )
				.whenComplete( (v, e) -> {
					initializer.unsetSession();
					persistenceContext.afterLoad();
					if ( persistenceContext.isLoadFinished() ) {
						persistenceContext.clear();
					}
				} );
	}

	@Override
	public <T> RootGraphImplementor<T> createEntityGraph(Class<T> entity) {
		return new RootGraphImpl<>( null, getFactory().getJpaMetamodel().entity( entity ) );
	}

	@Override
	@SuppressWarnings("unchecked")
	public <T> RootGraphImplementor<T> createEntityGraph(Class<T> entity, String name) {
		RootGraphImplementor<?> entityGraph = createEntityGraph( name );
		if ( !entityGraph.getGraphedType().getJavaType().equals( entity ) ) {
			throw LOG.wrongEntityType();
		}
		return (RootGraphImplementor<T>) entityGraph;
	}

	@Override
	@SuppressWarnings("unchecked")
	public <T> RootGraphImplementor<T> getEntityGraph(Class<T> entity, String name) {
		RootGraphImplementor<?> entityGraph = getEntityGraph( name );
		if ( !entityGraph.getGraphedType().getJavaType().equals( entity ) ) {
			throw LOG.wrongEntityType();
		}
		return (RootGraphImplementor<T>) entityGraph;
	}

	@Override
	public <R> ReactiveQuery<R> createReactiveQuery(TypedQueryReference<R> typedQueryReference) {
		checksBeforeQueryCreation();
		if ( typedQueryReference instanceof SelectionSpecificationImpl<R> specification ) {
			final CriteriaQuery<R> query = specification.buildCriteria( getCriteriaBuilder() );
			return new ReactiveSelectionQueryImpl<>( (SqmSelectStatement<R>) query, specification.getResultType(), this );
		}
		if ( typedQueryReference instanceof MutationSpecificationImpl<?> specification ) {
			final CommonAbstractCriteria query = specification.buildCriteria( getCriteriaBuilder() );
			return new ReactiveMutationQueryImpl<>( (SqmDmlStatement<R>) query, this );
		}
		@SuppressWarnings("unchecked")
		// this cast is fine because of all our impls of TypedQueryReference return Class<R>
		final Class<R> resultType = (Class<R>) typedQueryReference.getResultType();
		try {
			final ReactiveQueryImplementor<R> query = createReactiveNamedQuery( typedQueryReference.getName(), resultType );
			if ( !( query instanceof SelectionQuery<?> selectionQuery ) ) {
				throw new IllegalSelectQueryException( "Named query '" + typedQueryReference.getName() + "' is not a selection query" );
			}
			bindReferenceArguments( (QueryImplementor<?>) query, typedQueryReference );
			typedQueryReference.getHints().forEach( query::setHint );
			if ( !isEmpty( typedQueryReference.getEntityGraphName() ) ) {
				query.setHint( HINT_SPEC_LOAD_GRAPH, typedQueryReference.getEntityGraphName() );
			}
			typedQueryReference.getOptions().forEach( selectionQuery::addOption );
			return query;
		}
		catch (RuntimeException e) {
			markForRollbackOnly();
			throw e;
		}
	}

	@Override
	@SuppressWarnings("unchecked")
	public <R> ReactiveQuery<R> createReactiveQuery(String queryString) {
		checksBeforeQueryCreation();
		try {
			final HqlInterpretation<?> interpretation = interpretHql( queryString, null );
			if ( interpretation.getSqmStatement() instanceof SqmSelectStatement ) {
				return buildReactiveHqlSelectionQuery( queryString, interpretation, null );
			}
			else {
				final ReactiveMutationQueryImpl<R> mutationQuery =
						new ReactiveMutationQueryImpl<>( queryString, (HqlInterpretation<R>) interpretation, null, this );
				applyQuerySettingsAndHints( mutationQuery );
				mutationQuery.setComment( queryString );
				return mutationQuery;
			}
		}
		catch (RuntimeException e) {
			markForRollbackOnly();
			throw getExceptionConverter().convert( e );
		}
	}

	private <R> ReactiveQuery<R> buildReactiveHqlSelectionQuery(
			String queryString,
			HqlInterpretation<?> interpretation,
			Class<R> expectedResultType) {
		final ReactiveSelectionQueryImpl<R> selectionQuery =
				new ReactiveSelectionQueryImpl<>( queryString, interpretation, expectedResultType, this );
		applyQuerySettingsAndHints( selectionQuery );
		selectionQuery.setComment( queryString );
		return selectionQuery;
	}

	@Override
	public <R> ReactiveQuery<R> createReactiveQuery(CriteriaQuery<R> criteriaQuery) {
		checkOpen();

		try {
			final SqmSelectStatement<R> selectStatement = (SqmSelectStatement<R>) criteriaQuery;
			if ( ! ( selectStatement.getQueryPart() instanceof SqmQueryGroup ) ) {
				final SqmQuerySpec<R> querySpec = selectStatement.getQuerySpec();
				if ( querySpec.getSelectClause().getSelections().isEmpty() && querySpec.getFromClause().getRoots().size() == 1 ) {
					querySpec.getSelectClause().setSelection( querySpec.getFromClause().getRoots().get(0) );
				}
			}

			final ReactiveSelectionQueryImpl<R> selectionQuery = new ReactiveSelectionQueryImpl<>( selectStatement, criteriaQuery.getResultType(), this );
			applyQuerySettingsAndHints( selectionQuery );
			return selectionQuery;
		}
		catch (RuntimeException e) {
			if ( getSessionFactory().getSessionFactoryOptions().getJpaCompliance().isJpaTransactionComplianceEnabled() ) {
				markForRollbackOnly();
			}
			throw getExceptionConverter().convert( e );
		}
	}

	private <T> ReactiveQuery<T> createReactiveCriteriaQuery(SqmStatement<T> criteria, Class<T> resultType) {
		final ReactiveMutationQueryImpl<T> query = new ReactiveMutationQueryImpl<>( (SqmDmlStatement<T>) criteria, this );
		applyQuerySettingsAndHints( query );
		return query;
	}

	@Override
	public void prepareForQueryExecution(boolean requiresTxn) {
		checkOpen();

		// FIXME: this does not work at the moment
//		if ( requiresTxn && !isTransactionInProgress() ) {
//			throw new TransactionRequiredException(
//					"Query requires transaction be in progress, but no transaction is known to be in progress"
//			);
//		}
	}

	@Override
	public boolean isTransactionInProgress() {
		return connectionProvided || ( isOpenOrWaitingForAutoClose()
				&& reactiveConnection.isTransactionInProgress() );
	}

	@Override
	public void markForRollbackOnly() {
		super.markForRollbackOnly();
		// Same as Hibernate ORM: only an active transaction can be marked for rollback
		if ( isTransactionInProgress() ) {
			markedForRollbackOnly = true;
		}
	}

	/**
	 * @see RollbackOnlyTransactions#isMarkedForRollbackOnly
	 */
	boolean isMarkedForRollbackOnly() {
		return markedForRollbackOnly;
	}

	/**
	 * @see RollbackOnlyTransactions#clearMarkedForRollbackOnly
	 */
	void clearMarkedForRollbackOnly() {
		markedForRollbackOnly = false;
	}

	@Override
	public <R> ReactiveQuery<R> createReactiveQuery(String queryString, Class<R> expectedResultType) {
		return buildReactiveHqlSelectionQuery(
				queryString,
				interpretHql( queryString, expectedResultType ),
				expectedResultType
		);
	}

	@Override
	public <R> ReactiveNativeQueryImplementor<R> createReactiveNativeQuery(String sqlString) {
		checksBeforeQueryCreation();
		try {
			final ReactiveNativeQueryImpl<R> query = new ReactiveNativeQueryImpl<>( sqlString, this);
			if ( isEmpty( query.getComment() ) ) {
				query.setComment( "dynamic native SQL query" );
			}
			applyQuerySettingsAndHints( query );
			return query;
		}
		catch (RuntimeException he) {
			throw getExceptionConverter().convert( he );
		}
	}

	@Override
	public <R> ReactiveNativeQuery<R> createReactiveNativeQuery(String sqlString, Class<R> resultClass) {
		final ReactiveNativeQuery<R> query = createReactiveNativeQuery( sqlString );
		handleTupleResultType( resultClass, query );
		addEntityOrResultType( resultClass, query );
		return query;
	}

	private <R> void addEntityOrResultType(Class<R> resultClass, ReactiveNativeQuery<R> query) {
		if ( getFactory().getMappingMetamodel().isEntityClass( resultClass ) ) {
			query.addEntity( "alias1", resultClass.getName(), LockMode.READ );
		}
		else if ( resultClass != Object.class && resultClass != Object[].class && resultClass != Tuple.class ) {
			query.addResultTypeClass( resultClass );
		}
	}

	@Override @Deprecated(forRemoval = true)
	public <R> ReactiveNativeQuery<R> createReactiveNativeQuery(
			String sqlString,
			Class<R> resultClass,
			String tableAlias) {
		final ReactiveNativeQuery<R> query = createReactiveNativeQuery( sqlString );
		if ( getFactory().getMappingMetamodel().isEntityClass( resultClass ) ) {
			query.addEntity( tableAlias, resultClass.getName(), LockMode.READ );
			return query;
		}
		else {
			throw new UnknownEntityTypeException( "unable to locate persister: " + resultClass.getName() );
		}
	}

	@Override @Deprecated(forRemoval = true)
	public <R> ReactiveNativeQuery<R> createReactiveNativeQuery(String sqlString, String resultSetMappingName) {
		checksBeforeQueryCreation();
		try {
			if ( isNotEmpty( resultSetMappingName ) ) {
				final NamedResultSetMappingMemento resultSetMappingMemento = getFactory().getQueryEngine()
						.getNamedObjectRepository()
						.getResultSetMappingMemento( resultSetMappingName );

				if ( resultSetMappingMemento == null ) {
					throw new HibernateException( "Could not resolve specified result-set mapping name : " + resultSetMappingName );
				}
				return new ReactiveNativeQueryImpl<>( sqlString, resultSetMappingMemento, null, this );
			}
			else {
				return new ReactiveNativeQueryImpl<>( sqlString, this );
			}
			//TODO: why no applyQuerySettingsAndHints( query ); ???
		}
		catch (RuntimeException he) {
			throw getExceptionConverter().convert( he );
		}
	}



	@Override
	public <R> ReactiveSelectionQuery<R> createReactiveSelectionQuery(String hqlString, Class<R> resultType) {
		return interpretAndCreateSelectionQuery( hqlString, resultType );
	}

	private <R> ReactiveSelectionQuery<R> interpretAndCreateSelectionQuery(String hql, Class<R> resultType) {
		checksBeforeQueryCreation();
		try {
			final HqlInterpretation<?> interpretation = interpretHql( hql, resultType );
			checkSelectionQuery( hql, interpretation );
			return createSelectionQuery( hql, resultType, interpretation );
		}
		catch (RuntimeException e) {
			markForRollbackOnly();
			throw e;
		}
	}

	private <R> ReactiveSelectionQuery<R> createSelectionQuery(String hql, Class<R> resultType, HqlInterpretation<?> interpretation) {
		final ReactiveSelectionQueryImpl<R> query = new ReactiveSelectionQueryImpl<>( hql, interpretation, resultType, this );
		if ( resultType != null ) {
			checkResultType( resultType, query );
		}
		query.setComment( hql );
		applyQuerySettingsAndHints( query );
		return query;
	}

	@Override
	public <R> ReactiveSelectionQuery<R> createReactiveSelectionQuery(String hqlString, EntityGraph<R> resultGraph) {
		final Class<R> resultType = resultGraph.getGraphedType().getJavaType();
		checksBeforeQueryCreation();
		try {
			final HqlInterpretation<?> interpretation = interpretHql( hqlString, resultType );
			checkSelectionQuery( hqlString, interpretation );
			return createSelectionQuery( hqlString, resultType, interpretation );
		}
		catch (RuntimeException e) {
			markForRollbackOnly();
			throw e;
		}
	}

	@Override
	public <R> ReactiveSelectionQuery<R> createReactiveSelectionQuery(CriteriaQuery<R> criteria) {
		SqmUtil.verifyIsSelectStatement( (SqmStatement<R>) criteria, null );
		return new ReactiveSelectionQueryImpl<>( (SqmSelectStatement<R>) criteria, criteria.getResultType(), this );
	}

	@Override
	public <R> ReactiveSelectionQuery<R> createReactiveSelectionQuery(CriteriaSelect<R> criteria) {
		return createReactiveSelectionQuery( (CriteriaQuery<R>) criteria );
	}

	@Override
	public <R> ReactiveSelectionQuery<R> createReactiveSelectionQuery(TypedQueryReference<R> typedQueryReference) {
		checkOpen();
		if ( typedQueryReference instanceof SelectionSpecificationImpl<R> specification ) {
			final CriteriaQuery<R> query = specification.buildCriteria( getCriteriaBuilder() );
			final Class<R> resultType = specification.getResultType();
			return new ReactiveSelectionQueryImpl<>( (SqmSelectStatement<R>) query, resultType, this );
		}
		// Fall back to createReactiveQuery for named queries
		return createReactiveQuery( typedQueryReference );
	}

	@Override
	public <R> ReactiveMutationQuery<R> createReactiveMutationQuery(String hqlString) {
		final MutationQuery query = createMutationQuery( hqlString );
		final SqmStatement<R> sqmStatement = ( (SqmStatementAccess<R>) query ).getSqmStatement();
		SqmUtil.verifyIsNonSelectStatement( sqmStatement, hqlString );
		return new ReactiveMutationQueryImpl<>( (SqmDmlStatement<R>) sqmStatement, this );
	}

	@Override
	public <R> ReactiveMutationQuery<R> createReactiveMutationQuery(CriteriaUpdate<R> updateQuery) {
		checkOpen();
		try {
			return createReactiveCriteriaQuery( (SqmUpdateStatement<R>) updateQuery, null );
		}
		catch ( RuntimeException e ) {
			throw getExceptionConverter().convert( e );
		}
	}

	@Override
	public <R> ReactiveMutationQuery<R> createReactiveMutationQuery(CriteriaDelete<R> deleteQuery) {
		checkOpen();
		try {
			return createReactiveCriteriaQuery( (SqmDeleteStatement<R>) deleteQuery, null );
		}
		catch ( RuntimeException e ) {
			throw getExceptionConverter().convert( e );
		}
	}

	@Override
	public <R> ReactiveMutationQuery<R> createReactiveMutationQuery(JpaCriteriaInsert<R> insert) {
		checkOpen();
		try {
			return createReactiveCriteriaQuery( (SqmInsertStatement<R>) insert, null );
		}
		catch ( RuntimeException e ) {
			throw getExceptionConverter().convert( e );
		}
	}

	@Override
	@SuppressWarnings("unchecked")
	public <R> ReactiveMutationQuery<R> createReactiveNamedMutationQuery(String queryName) {
		checksBeforeQueryCreation();
		final NamedQueryMemento<?> memento;
		try {
			memento = getFactory().getQueryEngine().getNamedObjectRepository().getQueryMementoByName( queryName, false );
		}
		catch (RuntimeException e) {
			throw convertNamedQueryException( e );
		}
		if ( memento instanceof NamedSelectionMemento<?> ) {
			throw new IllegalMutationQueryException( "Named query '" + queryName + "' is not a mutation query" );
		}
		if ( memento instanceof NamedSqmQueryMemento<?> sqmMemento ) {
			// The ORM mementos create a blocking MutationQueryImpl, the reactive one keeps the options of the memento
			final ReactiveNamedSqmQueryMemento<?> reactiveMemento = sqmMemento instanceof ReactiveNamedSqmQueryMemento<?> wrapped
					? wrapped
					: new ReactiveNamedSqmQueryMemento<>( sqmMemento );
			return (ReactiveMutationQuery<R>) reactiveMemento.toMutationQuery( this );
		}
		return createReactiveNamedQuery( queryName );
	}

	@Override
	@SuppressWarnings("unchecked")
	public <R> ReactiveMutationQuery<R> createReactiveStatement(StatementReference statementReference) {
		checksBeforeQueryCreation();
		if ( statementReference instanceof MutationSpecificationImpl<?> specification ) {
			final CriteriaStatement<?> criteriaStatement = specification.buildCriteria( getCriteriaBuilder() );
			return new ReactiveMutationQueryImpl<>( (SqmDmlStatement<R>) criteriaStatement, this );
		}
		if ( statementReference instanceof MutationSpecification<?> specification ) {
			final CriteriaStatement<?> criteriaStatement = specification.buildCriteria( getCriteriaBuilder() );
			return new ReactiveMutationQueryImpl<>( (SqmDmlStatement<R>) criteriaStatement, this );
		}
		final ReactiveMutationQuery<R> query = createReactiveNamedMutationQuery( statementReference.getName() );
		bindReferenceArguments( (QueryImplementor<?>) query, statementReference );
		statementReference.getHints().forEach( query::setHint );
		statementReference.getOptions().forEach( ( (MutationQuery) query )::addOption );
		return query;
	}

	@Override
	@SuppressWarnings("unchecked")
	public  <R> ReactiveQueryImplementor<R> createReactiveNamedQuery(String queryName) {
		checksBeforeQueryCreation();
		try {
			final var memento = getFactory().getQueryEngine().getNamedObjectRepository().getQueryMementoByName( queryName, false );
			if ( memento instanceof NamedSqmQueryMemento<?> sqmMemento ) {
				return createReactiveMutationQueryImplementorFromMemento( sqmMemento );
			}
			else if ( memento instanceof NamedNativeQueryMemento<?> nativeMemento ) {
				return createReactiveNativeQueryImplementorNoResultType( (NamedNativeQueryMemento<R>) nativeMemento );
			}
			else {
				throw new UnknownNamedQueryException( queryName );
			}
		}
		catch (RuntimeException e) {
			throw convertNamedQueryException( e );
		}
	}

	@SuppressWarnings("unchecked")
	private <T> ReactiveQueryImplementor<T> createReactiveMutationQueryImplementorFromMemento(NamedSqmQueryMemento<?> memento) {
		final String hqlString = memento.getHqlString();
		final HqlInterpretation<T> interpretation = interpretHql( hqlString, null );
		if ( interpretation.getSqmStatement() instanceof SqmSelectStatement<?> sqmSelectStatement ) {
			final SqmSelectStatement<T> typedStatement = (SqmSelectStatement<T>) sqmSelectStatement;
			final Class<T> resultType = typedStatement.getResultType();
			final ReactiveSelectionQueryImpl<T> selectionQuery = new ReactiveSelectionQueryImpl<>( hqlString, interpretation, resultType, this );
			if ( isEmpty( selectionQuery.getComment() ) ) {
				selectionQuery.setComment( hqlString );
			}
			applyQuerySettingsAndHints( selectionQuery );
			return selectionQuery;
		}
		// DML named query - create reactive mutation query directly from HQL interpretation
		final ReactiveMutationQueryImpl<T> dmlQuery =
				new ReactiveMutationQueryImpl<>( hqlString, interpretation, null, this );
		if ( isEmpty( dmlQuery.getComment() ) ) {
			dmlQuery.setComment( hqlString );
		}
		applyQuerySettingsAndHints( dmlQuery );
		return dmlQuery;
	}

	@Override
	@SuppressWarnings("unchecked")
	public <R> ReactiveQueryImplementor<R> createReactiveNamedQuery(String queryName, Class<R> resultType) {
		checksBeforeQueryCreation();
		if ( resultType == null ) {
			throw new IllegalArgumentException( "Result class is null" );
		}
		try {
			final var memento = getFactory().getQueryEngine().getNamedObjectRepository().getQueryMementoByName( queryName, false );
			if ( memento instanceof NamedSqmQueryMemento<?> sqmMemento ) {
				return createReactiveMutationQueryImplementor( resultType, (NamedSqmQueryMemento<R>) sqmMemento );
			}
			else if ( memento instanceof NamedNativeQueryMemento<?> nativeMemento ) {
				return createReactiveNativeQueryImplementor( resultType, (NamedNativeQueryMemento<R>) nativeMemento );
			}
			else {
				throw new UnknownNamedQueryException( queryName );
			}
		}
		catch (RuntimeException e) {
			throw convertNamedQueryException( e );
		}
	}

	@SuppressWarnings("unchecked")
	private <T> ReactiveQueryImplementor<T> createReactiveMutationQueryImplementor(Class<T> resultType, NamedSqmQueryMemento<?> memento) {
		final String hqlString = memento.getHqlString();
		final HqlInterpretation<T> interpretation = interpretHql( hqlString, resultType );
		if ( interpretation.getSqmStatement() instanceof SqmSelectStatement<?> ) {
			final ReactiveSelectionQueryImpl<T> selectionQuery = new ReactiveSelectionQueryImpl<>( hqlString, interpretation, resultType, this );
			if ( resultType != null ) {
				checkResultType( resultType, selectionQuery );
			}
			if ( isEmpty( selectionQuery.getComment() ) ) {
				selectionQuery.setComment( hqlString );
			}
			applyQuerySettingsAndHints( selectionQuery );
			return selectionQuery;
		}
		// DML named query - create reactive mutation query directly from HQL interpretation
		final ReactiveMutationQueryImpl<T> dmlQuery = new ReactiveMutationQueryImpl<>( hqlString, interpretation, resultType, this );
		if ( isEmpty( dmlQuery.getComment() ) ) {
			dmlQuery.setComment( hqlString );
		}
		applyQuerySettingsAndHints( dmlQuery );
		return dmlQuery;
	}

	@SuppressWarnings("unchecked")
	private <T> ReactiveNativeQueryImpl<T> createReactiveNativeQueryImplementor(Class<T> resultType, NamedNativeQueryMemento<?> memento) {
		final ReactiveNativeQueryImpl<T> query = new ReactiveNativeQueryImpl<>( (NamedNativeQueryMemento<T>) memento, resultType, this );
		if ( isEmpty( query.getComment() ) ) {
			query.setComment( "dynamic native SQL query" );
		}
		applyQuerySettingsAndHints( query );
		return query;
	}

	private <T> ReactiveNativeQueryImpl<T> createReactiveNativeQueryImplementorNoResultType(NamedNativeQueryMemento<T> memento) {
		final ReactiveNativeQueryImpl<T> query = new ReactiveNativeQueryImpl<>( memento, this );
		if ( isEmpty( query.getComment() ) ) {
			query.setComment( "dynamic native SQL query" );
		}
		applyQuerySettingsAndHints( query );
		return query;
	}

	private RuntimeException convertNamedQueryException(RuntimeException e) {
		if ( e instanceof UnknownNamedQueryException ) {
			// JPA expects this to mark the transaction for rollback only
			getTransactionCoordinator().getTransactionDriverControl().markRollbackOnly();
			// it also expects an IllegalArgumentException, so wrap UnknownNamedQueryException
			return new IllegalArgumentException( e.getMessage(), e );
		}
		else if ( e instanceof IllegalArgumentException ) {
			return e;
		}
		else {
			return getExceptionConverter().convert( e );
		}
	}

	@Override
	public <R> ReactiveSelectionQuery<R> createReactiveNamedSelectionQuery(String queryName, Class<R> expectedResultType) {
		return (ReactiveSelectionQuery<R>) createNamedSelectionQuery( queryName , expectedResultType );
	}

	@Override
	protected void checksBeforeQueryCreation() {
		checkOpen();
	}

	@Override
	public <R> ReactiveMutationQuery<R> createReactiveNativeMutationQuery(String sqlString) {
		final ReactiveNativeQueryImplementor<R> query = createReactiveNativeQuery( sqlString );
		if ( query.isSelectQuery() == TRUE ) {
			throw new IllegalMutationQueryException( "Expecting a native mutation query, but found `" + sqlString + "`" );
		}
		return query;
	}

	@Override
	public <R> ReactiveNativeQuery<R> createReactiveNativeQuery(String queryString, AffectedEntities affectedEntities) {
		checkOpen();
		pulseTransactionCoordinator();
		delayedAfterCompletion();

		try {
			final ReactiveNativeQueryImpl<R> query = new ReactiveNativeQueryImpl<>( queryString, this );
			addAffectedEntities( affectedEntities, query );
			if ( isEmpty( query.getComment() ) ) {
				query.setComment( "dynamic native SQL query" );
			}
			applyQuerySettingsAndHints( query );
			return query;
		}
		catch (RuntimeException he) {
			throw getExceptionConverter().convert( he );
		}
	}

	@Override
	public <R> ReactiveNativeQuery<R> createReactiveNativeQuery(
			String queryString,
			Class<R> resultType,
			AffectedEntities affectedEntities) {
		final ReactiveNativeQuery<R> query = createReactiveNativeQuery( queryString, affectedEntities );
		handleTupleResultType( resultType, query );
		addEntityOrResultType( resultType, query );
		return query;
	}

	private static <R> void handleTupleResultType(Class<R> resultType, ReactiveNativeQuery<R> query) {
		if ( Tuple.class.equals(resultType) ) {
			query.setTupleTransformer( NativeQueryTupleTransformer.INSTANCE );
		}
	}

	@Override
	public <R> ReactiveNativeQueryImpl<R> createReactiveNativeQuery(String queryString, ResultSetMapping<R> resultSetMapping) {
		checkOpen();
		pulseTransactionCoordinator();
		delayedAfterCompletion();

		if ( resultSetMapping == null ) {
			throw new IllegalArgumentException( "Result set mapping was not specified" );
		}

		try {
			final NamedResultSetMappingMemento memento = getResultSetMappingMemento( resultSetMapping.getName() );
			final ReactiveNativeQueryImpl<R> nativeQuery = new ReactiveNativeQueryImpl<>( queryString, memento, null, this );
			applyQuerySettingsAndHints( nativeQuery );
			return nativeQuery;
		}
		catch ( RuntimeException he ) {
			throw getExceptionConverter().convert( he );
		}
	}

	@Override
	public <R> ReactiveNativeQuery<R> createReactiveNativeQuery(
			String queryString,
			ResultSetMapping<R> resultSetMapping,
			AffectedEntities affectedEntities) {
		final ReactiveNativeQueryImpl<R> nativeQuery = createReactiveNativeQuery( queryString, resultSetMapping );
		addAffectedEntities( affectedEntities, nativeQuery );
		return nativeQuery;
	}

	@Override
	public <T> ResultSetMapping<T> getResultSetMapping(Class<T> resultType, String mappingName) {
		return new ResultSetMapping<>() {
			@Override
			public String getName() {
				return mappingName;
			}
			@Override
			public Class<T> getResultType() {
				return resultType;
			}
		};
	}

	private void addAffectedEntities(AffectedEntities affectedEntities, NativeQueryImplementor<?> query) {
		for ( String space : affectedEntities.getAffectedSpaces( getFactory() ) ) {
			query.addSynchronizedQuerySpace( space );
		}
	}

	@Override
	public void close() {
		throw LOG.nonReactiveMethodCall( "close(CompletableFuture<Void> closing)" );
	}

	@Override
	public void close(CompletableFuture<Void> closing) {
		afterOperations( () -> reactiveConnection.close().thenAccept( v -> super.close() ) )
				.whenComplete( (unused, throwable) -> {
					if ( throwable != null ) {
						closing.completeExceptionally( throwable );
					}
					else {
						closing.complete( null );
					}
				} );
	}
}
