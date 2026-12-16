/*
 * SPDX-License-Identifier: Apache-2.0
 * Copyright Red Hat Inc. and Hibernate Authors
 */
package org.hibernate.reactive.session;

import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletionStage;

import org.hibernate.CacheMode;
import org.hibernate.Filter;
import org.hibernate.FlushMode;
import org.hibernate.Incubating;
import org.hibernate.LockMode;
import org.hibernate.LockOptions;
import org.hibernate.UnknownProfileException;
import org.hibernate.engine.spi.EntityEntry;
import org.hibernate.engine.spi.SessionImplementor;
import org.hibernate.event.spi.DeleteContext;
import org.hibernate.event.spi.LoadEventListener;
import org.hibernate.event.spi.MergeContext;
import org.hibernate.event.spi.PersistContext;
import org.hibernate.event.spi.RefreshContext;
import org.hibernate.reactive.engine.ReactiveActionQueue;
import org.hibernate.reactive.engine.spi.ReactiveSharedSessionContractImplementor;

import jakarta.persistence.EntityGraph;
import jakarta.persistence.metamodel.Attribute;

/**
 * A contract with the Hibernate session backing the user-visible
 * {@link org.hibernate.reactive.stage.Stage.Session reactive session}.
 * <p>
 * This is primarily an internal contract between the various subsystems
 * of Hibernate Reactive.
 *
 *  @see org.hibernate.reactive.stage.Stage.Session
 *  @see org.hibernate.reactive.mutiny.Mutiny.Session
 */
@Incubating(since = "1.0")
public interface ReactiveSession extends ReactiveQueryProducer, ReactiveSharedSessionContractImplementor {

	ReactiveActionQueue getReactiveActionQueue();

	@Override
	SessionImplementor getSharedContract();

	<E,T> CompletionStage<T> reactiveFetch(E entity, Attribute<E,T> field);

	CompletionStage<Void> reactivePersist(Object entity);

	CompletionStage<Void> reactivePersist(String entityName, Object object);

	/**
	 * Persist multiple entities as a single operation: an entity may reference,
	 * via a non-nullable association, another entity that comes later in the array.
	 */
	CompletionStage<Void> reactivePersistAll(Object... entities);

	CompletionStage<Void> reactivePersist(Object object, PersistContext copiedAlready);

	CompletionStage<Void> reactivePersistOnFlush(Object entity, PersistContext copiedAlready);

	CompletionStage<Void> reactiveRemove(Object entity);

	CompletionStage<Void> reactiveRemove(String entityName, Object child, boolean isCascadeDeleteEnabled, DeleteContext transientEntities);

	<T> CompletionStage<T> reactiveMerge(T object);

	CompletionStage<Void> reactiveMerge(Object object, MergeContext copiedAlready);

	CompletionStage<Object> reactiveLoad(LoadEventListener.LoadType loadType, Object id, String entityName, LockOptions lockOptions, Boolean readOnly);

	CompletionStage<Void> reactiveFlush();

	CompletionStage<Void> reactiveAutoflush();

	CompletionStage<Void> reactiveForceFlush(EntityEntry entry);

	CompletionStage<Void> reactiveRefresh(Object entity, LockOptions lockMode);

	default CompletionStage<Void> reactiveRefresh(Object entity, LockMode lockMode) {
		return reactiveRefresh( entity, new LockOptions( lockMode ) );
	}

	CompletionStage<Void> reactiveRefresh(Object child, RefreshContext refreshedAlready);

	CompletionStage<Void> reactiveLock(Object entity, LockOptions lockMode);

	default CompletionStage<Void> reactiveLock(Object entity, LockMode lockMode){
		return reactiveLock( entity, new LockOptions( lockMode ) );
	}

	CompletionStage<Void> reactiveLock(String entityName, Object entity, LockOptions lockMode);

	<T> CompletionStage<T> reactiveGet(Class<T> entityClass, Object id);

	// Not a default in ReactiveQueryProducer: ReactiveStatelessSession implements reactiveFind() with reactiveGet()
	default <T> CompletionStage<List<T>> reactiveGet(Class<T> entityClass, Object... ids) {
		return reactiveFind( entityClass, ids );
	}

	<T> CompletionStage<T> reactiveFind(Class<T> entityClass, Object id, LockOptions lockOptions, EntityGraph<T> fetchGraph);

	@Override
	default <T> CompletionStage<T> reactiveFind(Class<T> entityClass, Object id, LockMode lockMode, EntityGraph<T> fetchGraph) {
		return reactiveFind( entityClass, id, lockMode == null ? null : new LockOptions( lockMode ), fetchGraph );
	}

	<T> CompletionStage<List<T>> reactiveFind(Class<T> entityClass, Object... ids);

	<T> CompletionStage<T> reactiveFind(Class<T> entityClass, Map<String,Object> naturalIds);

	CompletionStage<Void> reactiveRemoveOrphanBeforeUpdates(String entityName, Object child);

	void setHibernateFlushMode(FlushMode flushMode);
	FlushMode getHibernateFlushMode();

	void setCacheMode(CacheMode cacheMode);
	CacheMode getCacheMode();

	Integer getBatchSize();
	void setBatchSize(Integer batchSize);

	<T> T getReference(Class<T> entityClass, Object id);

	void detach(Object entity);

	boolean isDefaultReadOnly();
	void setDefaultReadOnly(boolean readOnly);

	void setReadOnly(Object entityOrProxy, boolean readOnly);
	boolean isReadOnly(Object entityOrProxy);

	String getEntityName(Object entity);
	Object getIdentifier(Object entity);
	boolean contains(Object entity);

	<T> Class<? extends T> getEntityClass(T entity);
	Object getEntityId(Object entity);

	LockMode getCurrentLockMode(Object entity);

	Filter enableFilter(String filterName);
	void disableFilter(String filterName);
	Filter getEnabledFilter(String filterName);

//	SessionStatistics getStatistics();

	boolean isFetchProfileEnabled(String name) throws UnknownProfileException;
	void enableFetchProfile(String name) throws UnknownProfileException;
	void disableFetchProfile(String name) throws UnknownProfileException;

	int getFetchBatchSize();
	void setFetchBatchSize(int batchSize);
	boolean isSubselectFetchingEnabled();
	void setSubselectFetchingEnabled(boolean enabled);

	void clear();

	boolean isDirty();
	boolean isOpen();

	// Different approach so that we can overload the method in SessionImpl
	CompletionStage<Void> reactiveClose();
}
