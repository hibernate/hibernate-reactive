/*
 * SPDX-License-Identifier: Apache-2.0
 * Copyright Red Hat Inc. and Hibernate Authors
 */
package org.hibernate.reactive.metamodel.mapping.internal;

import java.lang.invoke.MethodHandles;

import org.hibernate.engine.FetchTiming;
import org.hibernate.metamodel.mapping.AttributeMetadata;
import org.hibernate.metamodel.mapping.ManagedMappingType;
import org.hibernate.metamodel.mapping.internal.ToOneAttributeMapping;
import org.hibernate.proxy.LazyInitializer;
import org.hibernate.reactive.logging.internal.Log;
import org.hibernate.reactive.logging.internal.LoggerFactory;
import org.hibernate.reactive.sql.results.graph.embeddable.internal.ReactiveEmbeddableForeignKeyResultImpl;
import org.hibernate.reactive.sql.results.graph.entity.internal.ReactiveEntityFetchJoinedImpl;
import org.hibernate.reactive.sql.results.graph.entity.internal.ReactiveEntityFetchSelectImpl;
import org.hibernate.reactive.sql.results.internal.ReactiveEntityDelayedFetchImpl;
import org.hibernate.reactive.sql.results.internal.domain.ReactiveCircularFetchImpl;
import org.hibernate.spi.NavigablePath;
import org.hibernate.sql.ast.spi.query.from.TableGroup;
import org.hibernate.sql.ast.spi.query.from.TableGroupProducer;
import org.hibernate.sql.results.graph.DomainResult;
import org.hibernate.sql.results.graph.DomainResultCreationState;
import org.hibernate.sql.results.graph.Fetch;
import org.hibernate.sql.results.graph.FetchParent;
import org.hibernate.sql.results.graph.embeddable.internal.EmbeddableForeignKeyResultImpl;
import org.hibernate.sql.results.graph.entity.EntityFetch;
import org.hibernate.sql.results.graph.entity.internal.EntityFetchJoinedImpl;
import org.hibernate.sql.results.graph.entity.internal.EntityFetchSelectImpl;
import org.hibernate.sql.results.internal.domain.CircularFetchImpl;

import static java.util.Objects.requireNonNull;
import static org.hibernate.proxy.HibernateProxy.extractLazyInitializer;

public class ReactiveToOneAttributeMapping extends ToOneAttributeMapping {

	private static final Log LOG = LoggerFactory.make( Log.class, MethodHandles.lookup() );

	public ReactiveToOneAttributeMapping(ToOneAttributeMapping delegate) {
		super( requireNonNull( delegate ) );
	}

	@Override
	protected EntityFetch buildEntityFetchSelect(
			FetchParent fetchParent,
			ToOneAttributeMapping fetchedAttribute,
			NavigablePath navigablePath,
			DomainResult<?> keyResult,
			boolean selectByUniqueKey,
			boolean affectedByFilter,
			DomainResultCreationState creationState) {
		return new ReactiveEntityFetchSelectImpl(
				(EntityFetchSelectImpl) super.buildEntityFetchSelect(
						fetchParent, fetchedAttribute, navigablePath,
						keyResult, selectByUniqueKey, affectedByFilter, creationState
				)
		);
	}

	@Override
	protected EntityFetch buildEntityFetchJoined(
			FetchParent fetchParent,
			ToOneAttributeMapping fetchedAttribute,
			TableGroup tableGroup,
			DomainResult<?> keyResult,
			boolean affectedByFilter,
			NavigablePath navigablePath,
			DomainResultCreationState creationState) {
		return new ReactiveEntityFetchJoinedImpl(
				(EntityFetchJoinedImpl) super.buildEntityFetchJoined(
						fetchParent, fetchedAttribute, tableGroup,
						keyResult, affectedByFilter, navigablePath, creationState
				)
		);
	}

	@Override
	public EntityFetch generateFetch(
			FetchParent fetchParent,
			NavigablePath fetchablePath,
			FetchTiming fetchTiming,
			boolean selected,
			String resultVariable,
			DomainResultCreationState creationState) {
		return super.generateFetch(
				fetchParent,
				fetchablePath,
				fetchTiming,
				selected,
				resultVariable,
				creationState
		);
	}

	@Override
	public AttributeMetadata getAttributeMetadata() {
		return super.getAttributeMetadata();
	}

	@Override
	public Fetch resolveCircularFetch(
			NavigablePath fetchablePath,
			FetchParent fetchParent,
			FetchTiming fetchTiming,
			DomainResultCreationState creationState) {
		Fetch fetch = super.resolveCircularFetch( fetchablePath, fetchParent, fetchTiming, creationState );
		if ( fetch instanceof CircularFetchImpl circularFetch ) {
			return new ReactiveCircularFetchImpl( circularFetch );
		}
		return fetch;
	}

	@Override
	protected EntityFetch buildEntityDelayedFetch(
			FetchParent fetchParent,
			ToOneAttributeMapping fetchedAttribute,
			NavigablePath navigablePath,
			DomainResult<?> keyResult,
			boolean selectByUniqueKey,
			DomainResultCreationState creationState) {
		return new ReactiveEntityDelayedFetchImpl(
				fetchParent,
				fetchedAttribute,
				navigablePath,
				convert( keyResult ),
				selectByUniqueKey,
				creationState
		);
	}

	private static DomainResult<?> convert(DomainResult<?> keyResult) {
		if ( keyResult instanceof EmbeddableForeignKeyResultImpl ) {
			return new ReactiveEmbeddableForeignKeyResultImpl<>( (EmbeddableForeignKeyResultImpl<?>) keyResult );
		}
		return keyResult;
	}

	@Override
	public ReactiveToOneAttributeMapping copy(
			ManagedMappingType declaringType,
			TableGroupProducer declaringTableGroupProducer) {
		return new ReactiveToOneAttributeMapping( super.copy( declaringType, declaringTableGroupProducer ) );
	}

	/**
	 * Hibernate ORM initializes the proxy, because it needs the value of the referenced
	 * unique key. We can't do that here, so we expect the proxy to be already fetched.
	 *
	 * @see org.hibernate.reactive.engine.internal.UniqueKeyAssociations
	 */
	@Override
	protected Object lazyInitialize(Object domainValue) {
		final LazyInitializer lazyInitializer = extractLazyInitializer( domainValue );
		if ( lazyInitializer == null ) {
			return domainValue;
		}
		if ( lazyInitializer.isUninitialized() ) {
			throw LOG.lazyInitializationException( lazyInitializer.getEntityName(), lazyInitializer.getInternalIdentifier() );
		}
		return lazyInitializer.getImplementation();
	}
}
