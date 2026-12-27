/*
 * SPDX-License-Identifier: Apache-2.0
 * Copyright Red Hat Inc. and Hibernate Authors
 */
package org.hibernate.reactive.sql.results.graph.entity.internal;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletionStage;

import org.hibernate.FetchNotFoundException;
import org.hibernate.annotations.NotFoundAction;
import org.hibernate.engine.spi.EntityKey;
import org.hibernate.engine.spi.FetchOptions;
import org.hibernate.engine.spi.SharedSessionContractImplementor;
import org.hibernate.metamodel.mapping.AttributeMapping;
import org.hibernate.metamodel.mapping.internal.ToOneAttributeMapping;
import org.hibernate.persister.entity.EntityPersister;
import org.hibernate.reactive.session.ReactiveQueryProducer;
import org.hibernate.reactive.sql.results.graph.entity.internal.ReactiveBatchEntitySelectFetchInitializer.BatchData;
import org.hibernate.spi.NavigablePath;
import org.hibernate.sql.results.graph.AssemblerCreationState;
import org.hibernate.sql.results.graph.DomainResult;
import org.hibernate.sql.results.graph.Initializer;
import org.hibernate.sql.results.graph.InitializerData;
import org.hibernate.sql.results.graph.InitializerParent;
import org.hibernate.sql.results.graph.entity.EntityInitializer;
import org.hibernate.sql.results.jdbc.spi.RowProcessingState;

import static org.hibernate.reactive.util.internal.CompletionStages.loop;
import static org.hibernate.reactive.util.internal.CompletionStages.voidFuture;
import static org.hibernate.sql.results.graph.entity.internal.BatchEntityInsideEmbeddableSelectFetchInitializer.BATCH_PROPERTY;

/**
 * Collect keys while reading rows, then let the reactive batch loader fetch the
 * associations before post-load callbacks see their owners.
 */
final class ReactiveBatchEntitySelectFetchInitializer extends ReactiveEntitySelectFetchInitializer<BatchData> {

	private final boolean initializeProxies;
	private final EntityInitializer<?> owner;
	private final AttributeMapping ownerAttribute;

	static class BatchData extends ReactiveEntitySelectFetchInitializerData {
		final Map<EntityKey, List<Parent>> pending = new LinkedHashMap<>();
		EntityKey key;

		BatchData(ReactiveBatchEntitySelectFetchInitializer initializer, RowProcessingState state) {
			super( initializer, state );
		}
	}

	private record Parent(Object entity, Object container) {}

	ReactiveBatchEntitySelectFetchInitializer(
			boolean initializeProxies,
			InitializerParent<?> parent,
			ToOneAttributeMapping mapping,
			NavigablePath path,
			EntityPersister descriptor,
			DomainResult<?> keyResult,
			boolean affectedByFilter,
			FetchOptions fetchOptions,
			AssemblerCreationState creationState) {
		super( parent, mapping, path, descriptor, keyResult, affectedByFilter, fetchOptions, creationState );
		this.initializeProxies = initializeProxies;
		owner = Initializer.findOwningEntityInitializer( parent );
		ownerAttribute = initializeProxies ? null : ownerAttribute( parent, mapping );
	}

	private static AttributeMapping ownerAttribute(InitializerParent<?> parent, ToOneAttributeMapping mapping) {
		AttributeMapping attribute = mapping;
		while ( parent != null && parent.isEmbeddableInitializer() ) {
			attribute = parent.getInitializedPart().asAttributeMapping();
			parent = parent.getParent();
		}
		return attribute;
	}

	@Override
	protected InitializerData createInitializerData(RowProcessingState state) {
		return new BatchData( this, state );
	}

	@Override
	protected CompletionStage<Void> reactiveInitialize(EntitySelectFetchInitializerData original) {
		final BatchData data = (BatchData) original;
		final var state = data.getRowProcessingState();
		final var session = state.getSession();
		if ( ( !initializeProxies && owner == null )
				|| ( fetchOptions == null || fetchOptions.batchSize() == null )
						&& !state.getLoadQueryInfluencers().effectivelyBatchLoadable( concreteDescriptor ) ) {
			return super.reactiveInitialize( data );
		}

		final EntityKey key = session.generateEntityKey( data.getEntityIdentifier(), concreteDescriptor );
		final var context = session.getPersistenceContextInternal();
		final var holder = context.getEntityHolder( key );
		if ( holder != null && holder.getEntity() != null && holder.isEventuallyInitialized() ) {
			data.setInstance( holder.getEntity() );
			return voidFuture();
		}

		final var parents = data.pending.computeIfAbsent( key, k -> withFetchOptions( session, () -> {
			context.getBatchFetchQueue().addBatchLoadableEntityKey( k );
			return initializeProxies ? List.of() : new ArrayList<>();
		} ) );
		if ( initializeProxies ) {
			return load( session, key, false )
					.thenAccept( data::setInstance );
		}

		if ( parent.isEmbeddableInitializer() ) {
			// Keep an otherwise empty embeddable alive until its association can be set.
			data.key = key;
			data.setInstance( BATCH_PROPERTY );
			data.setState( State.RESOLVED );
		}
		else if ( owner.getData( state ).getState() != State.INITIALIZED ) {
			final Object entity = owner.getTargetInstance( state );
			parents.add( new Parent( entity, entity ) );
		}
		return voidFuture();
	}

	@Override
	public CompletionStage<Void> reactiveInitializeInstance(BatchData data) {
		if ( data.getInstance() == BATCH_PROPERTY ) {
			final var state = data.getRowProcessingState();
			data.pending.get( data.key ).add( new Parent( owner.getTargetInstance( state ), parent.getResolvedInstance( state ) ) );
			data.setState( State.INITIALIZED );
			return voidFuture();
		}
		return super.reactiveInitializeInstance( data );
	}

	@Override
	public CompletionStage<Void> reactiveEndLoading(BatchData data) {
		if ( data.pending.isEmpty() ) {
			return voidFuture();
		}
		final var session = data.getRowProcessingState().getSession();
		return loop( data.pending.entrySet(), entry -> {
			final var key = entry.getKey();
			return load( session, key, true )
					.thenAccept( instance -> {
						if ( instance == null && !affectedByFilter && toOneMapping.getNotFoundAction() == NotFoundAction.EXCEPTION ) {
							throw new FetchNotFoundException( key.getEntityName(), key.getIdentifier() );
						}
						for ( Parent target : entry.getValue() ) {
							setAssociation( session, target, instance );
						}
					} );
		} ).whenComplete( (v, error) -> data.pending.clear() );
	}

	private CompletionStage<Object> load(SharedSessionContractImplementor session, EntityKey key, boolean eager) {
		return session.getLoadQueryInfluencers().withCapturedTemporalIdentifier( key.getChangesetId(),
				() -> withFetchOptions( session, () -> ( (ReactiveQueryProducer) session ).reactiveInternalLoad(
						key.getEntityName(), key.getIdentifier(), eager, eager && toOneMapping.isInternalLoadNullable()
				) ) );
	}

	private void setAssociation(SharedSessionContractImplementor session, Parent target, Object instance) {
		toOneMapping.setValue( target.container(), instance );
		final var entry = session.getPersistenceContextInternal().getEntry( target.entity() );
		final Object[] loadedState = entry.getLoadedState();
		if ( loadedState != null ) {
			// Dirty checking compares the entire root embeddable with its snapshot.
			final int index = ownerAttribute.getStateArrayPosition();
			final Object value = parent.isEmbeddableInitializer() ? ownerAttribute.getValue( target.entity() ) : instance;
			loadedState[index] = entry.getPersister().getPropertyTypes()[index].deepCopy( value, session.getFactory() );
		}
	}
}
