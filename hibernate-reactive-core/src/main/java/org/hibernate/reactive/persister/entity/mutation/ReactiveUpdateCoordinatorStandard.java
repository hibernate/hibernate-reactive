/*
 * SPDX-License-Identifier: Apache-2.0
 * Copyright Red Hat Inc. and Hibernate Authors
 */
package org.hibernate.reactive.persister.entity.mutation;

import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Supplier;

import org.hibernate.engine.jdbc.batch.spi.BatchKey;
import org.hibernate.engine.jdbc.mutation.ParameterUsage;
import org.hibernate.engine.jdbc.mutation.TableInclusionChecker;
import org.hibernate.engine.jdbc.mutation.spi.MutationExecutorService;
import org.hibernate.engine.internal.FilteredAssociationMutation;
import org.hibernate.engine.spi.EntityEntry;
import org.hibernate.engine.spi.SessionFactoryImplementor;
import org.hibernate.engine.internal.TenantIdHelper;
import org.hibernate.engine.spi.SessionImplementor;
import org.hibernate.engine.spi.SharedSessionContractImplementor;
import org.hibernate.generator.BeforeExecutionGenerator;
import org.hibernate.generator.Generator;
import org.hibernate.generator.values.GeneratedValues;
import org.hibernate.metamodel.mapping.EntityVersionMapping;
import org.hibernate.metamodel.mapping.SingularAttributeMapping;
import org.hibernate.persister.entity.EntityPersister;
import org.hibernate.persister.entity.mutation.PartitionKeyValue;
import org.hibernate.persister.entity.mutation.AttributeAnalysis;
import org.hibernate.persister.entity.mutation.AttributeInclusionChecker;
import org.hibernate.persister.entity.mutation.EntityTableMapping;
import org.hibernate.persister.entity.mutation.UpdateCoordinatorStandard;
import org.hibernate.reactive.engine.internal.ReactiveTenantIdHelper;
import org.hibernate.reactive.engine.jdbc.env.internal.ReactiveMutationExecutor;
import org.hibernate.reactive.session.ReactiveConnectionSupplier;
import org.hibernate.sql.ast.spi.model.MutationGroup;
import org.hibernate.sql.ast.spi.model.TableMutation;
import org.hibernate.sql.model.MutationOperationGroup;
import org.hibernate.sql.spi.mutation.MutationOperation;
import org.hibernate.sql.spi.mutation.ValuesAnalysis;

import static org.hibernate.engine.internal.TenantIdHelper.MissingRowPolicy.THROW;
import static org.hibernate.engine.jdbc.mutation.internal.ModelMutationHelper.identifiedResultsCheck;
import static org.hibernate.generator.EventType.UPDATE;
import static org.hibernate.internal.util.collections.ArrayHelper.EMPTY_INT_ARRAY;
import static org.hibernate.internal.util.collections.ArrayHelper.trim;
import static org.hibernate.reactive.engine.internal.UniqueKeyAssociations.fetchUnfetchedProxies;
import static org.hibernate.reactive.persister.entity.mutation.GeneratorValueUtil.generateValue;
import static org.hibernate.reactive.util.internal.CompletionStages.completedFuture;
import static org.hibernate.reactive.util.internal.CompletionStages.nullFuture;
import static org.hibernate.reactive.util.internal.CompletionStages.voidFuture;

/**
 * Reactive version of {@link UpdateCoordinatorStandard}, but it cannot be shared between multiple update operations.
 */
public class ReactiveUpdateCoordinatorStandard extends UpdateCoordinatorStandard implements ReactiveScopedUpdateCoordinator {

	private CompletableFuture<GeneratedValues> updateResultStage;

	// The dirty attributes of the update, see analyzeUpdateValues()
	private int[] dirtyAttributeIndexes;

	public ReactiveUpdateCoordinatorStandard(
			EntityPersister entityPersister,
			SessionFactoryImplementor factory,
			MutationOperationGroup staticUpdateGroup,
			BatchKey batchKey,
			MutationOperationGroup versionUpdateGroup,
			BatchKey versionUpdateBatchkey) {
		super( entityPersister, factory, staticUpdateGroup, batchKey, versionUpdateGroup, versionUpdateBatchkey );
	}

	@Override
	protected MutationOperationGroup createOperationGroup(ValuesAnalysis valuesAnalysis, MutationGroup mutationGroup) {
		return ReactiveMutationOperations.createOperationGroup( entityPersister(), factory(), valuesAnalysis, mutationGroup );
	}

	@Override
	protected MutationOperation createOperation(ValuesAnalysis valuesAnalysis, TableMutation<?> singleTableMutation) {
		return ReactiveMutationOperations.createOperation( factory(), valuesAnalysis, singleTableMutation );
	}

	/**
	 * Keep the dirty attributes: Hibernate ORM reads them from the values analysis,
	 * but they are not accessible from here.
	 */
	@Override
	protected UpdateValuesAnalysisImpl analyzeUpdateValues(
			Object entity,
			Object[] values,
			Object oldVersion,
			Object[] oldValues,
			int[] dirtyAttributeIndexes,
			AttributeInclusionChecker inclusionChecker,
			AttributeInclusionChecker lockingChecker,
			AttributeInclusionChecker dirtinessChecker,
			boolean restrictToTemporalExcluded,
			Object rowId,
			boolean forceDynamicUpdate,
			boolean databaseDirtinessCheck,
			SharedSessionContractImplementor session,
			FilteredAssociationMutation filteredAssociations) {
		this.dirtyAttributeIndexes = dirtyAttributeIndexes;
		return super.analyzeUpdateValues(
				entity,
				values,
				oldVersion,
				oldValues,
				dirtyAttributeIndexes,
				inclusionChecker,
				lockingChecker,
				dirtinessChecker,
				restrictToTemporalExcluded,
				rowId,
				forceDynamicUpdate,
				databaseDirtinessCheck,
				session,
				filteredAssociations
		);
	}

	// Utility method to use method reference
	private void complete(final GeneratedValues generatedValues, final Throwable throwable) {
		if ( throwable != null ) {
			fail( throwable );
		}
		else {
			updateResultStage.complete( generatedValues );
		}
	}

	private void fail(Throwable throwable) {
		updateResultStage.completeExceptionally( throwable );
	}

	@Override
	public CompletionStage<GeneratedValues> reactiveUpdate(
			Object entity,
			Object id,
			Object rowId,
			Object[] values,
			Object oldVersion,
			Object[] incomingOldValues,
			int[] incomingDirtyAttributeIndexes,
			boolean hasDirtyCollection,
			SharedSessionContractImplementor session) {
		TenantIdHelper.validateIdentifierTenant( id, entityPersister(), session );
		final EntityVersionMapping versionMapping = entityPersister().getVersionMapping();
		if ( versionMapping != null ) {
			final Supplier<GeneratedValues> generatedValuesAccess = handlePotentialImplicitForcedVersionIncrement(
					entity,
					id,
					values,
					incomingOldValues,
					oldVersion,
					incomingDirtyAttributeIndexes,
					session,
					versionMapping
			);
			if ( generatedValuesAccess != null ) {
				// FIXME: I think it needs to be reactive
				return completedFuture( generatedValuesAccess.get() );
			}
		}

		final EntityEntry entry = session.getPersistenceContextInternal().getEntry( entity );

		// Ensure that an immutable or non-modifiable entity is not being updated unless it is
		// in the process of being deleted.
		if ( entry == null && !entityPersister().isMutable() ) {
			fail( new IllegalStateException( "Updating immutable entity that is not in session yet" ) );
			return updateResultStage;
		}


		// Updates in a stateless session don't happen during a flush
		return fetchUnfetchedProxies( entityPersister(), values, session )
				.thenCompose( v -> reactivePreUpdateInMemoryValueGeneration( entity, values, session ) )
				.thenCompose( preUpdateGeneratedAttributeIndexes -> {

					final int[] dirtyAttributeIndexes = dirtyAttributeIndexes( incomingDirtyAttributeIndexes, preUpdateGeneratedAttributeIndexes );
					final boolean temporalExcludedUpdate =
							entityPersister().excludedFromTemporalVersioning( dirtyAttributeIndexes, hasDirtyCollection );

					final boolean[] attributeUpdateability;
					boolean forceDynamicUpdate;
					if ( temporalExcludedUpdate ) {
						attributeUpdateability = getPropertiesToUpdate( dirtyAttributeIndexes, hasDirtyCollection );
						for ( int i = 0; i < attributeUpdateability.length; i++ ) {
							if ( attributeUpdateability[i] && !entityPersister().isPropertyTemporalExcluded( i ) ) {
								attributeUpdateability[i] = false;
							}
						}
						forceDynamicUpdate = true;
					}
					else if ( entityPersister().isDynamicUpdate() && dirtyAttributeIndexes != null ) {
						attributeUpdateability = getPropertiesToUpdate( dirtyAttributeIndexes, hasDirtyCollection );
						forceDynamicUpdate = true;
					}
					else if ( !isModifiableEntity( entry ) ) {
						// either the entity is mapped as immutable or has been marked as read-only within the Session
						attributeUpdateability = getPropertiesToUpdate(
								dirtyAttributeIndexes == null ? EMPTY_INT_ARRAY : dirtyAttributeIndexes,
								hasDirtyCollection
						);
						forceDynamicUpdate = true;
					}
					else if ( dirtyAttributeIndexes != null
							&& entityPersister().hasUninitializedLazyProperties( entity )
							&& hasLazyDirtyFields( entityPersister(), dirtyAttributeIndexes ) ) {
						// we have an entity with dirty lazy attributes.  we need to use dynamic
						// delete and add the dirty, lazy attributes plus the non-lazy attributes
						forceDynamicUpdate = true;
						attributeUpdateability = getPropertiesToUpdate( dirtyAttributeIndexes, hasDirtyCollection );

						final boolean[] propertyLaziness = entityPersister().getPropertyLaziness();
						for ( int i = 0; i < propertyLaziness.length; i++ ) {
							// add also all the non-lazy properties because dynamic update is false
							if ( !propertyLaziness[i] ) {
								attributeUpdateability[i] = true;
							}
						}
					}
					else {
						attributeUpdateability = getPropertyUpdateability( entity );
						forceDynamicUpdate = entityPersister().hasUninitializedLazyProperties( entity );
					}

					final var filteredAssociations = FilteredAssociationMutation.forUpdate( entry, values );
					forceDynamicUpdate |= filteredAssociations.isActive();

					performUpdate(
							entity,
							id,
							rowId,
							filteredAssociations.physicalState( values ),
							oldVersion,
							filteredAssociations.physicalState( incomingOldValues ),
							hasDirtyCollection,
							session,
							versionMapping,
							dirtyAttributeIndexes,
							attributeUpdateability,
							forceDynamicUpdate,
							false,
							temporalExcludedUpdate,
							filteredAssociations,
							// The cache of filtered update groups is only used by UpdateCoordinatorStandard itself
							false
					);

					// doDynamicUpdate, doVersionUpdate, or doStaticUpdate will initialize the stage,
					// if an update is necessary.
					// Otherwise, updateResultStage could be null.
					return updateResultStage != null ? updateResultStage : nullFuture();
				});
	}

	private CompletionStage<int[]> reactivePreUpdateInMemoryValueGeneration(
			Object entity,
			Object[] currentValues,
			SharedSessionContractImplementor session) {
		final EntityPersister persister = entityPersister();
		if ( !persister.hasPreUpdateGeneratedProperties() ) {
			return completedFuture(EMPTY_INT_ARRAY);
		}

		CompletionStage<Void> result = voidFuture();

		final Generator[] generators = persister.getGenerators();
		if ( generators.length != 0 ) {
			final int[] fieldsPreUpdateNeeded = new int[generators.length];

			AtomicInteger count = new AtomicInteger(0);
			for ( int i = 0; i < generators.length; i++ ) {
				final int index = i;
				final Generator generator = generators[i];
				if ( generator != null
						&& !generator.generatedOnExecution()
						&& generator.generatesOnUpdate() ) {
					final Object currentValue = currentValues[i];
					final BeforeExecutionGenerator beforeGenerator = (BeforeExecutionGenerator) generator;
					result = result.thenCompose( v -> generateValue( session, entity, currentValue, beforeGenerator, UPDATE )
							.thenAccept( generatedValue -> {
								currentValues[index] = generatedValue;
								entityPersister().setValue( entity, index, generatedValue );
								fieldsPreUpdateNeeded[count.getAndIncrement()] = index;
							} ) );
				}
			}

			return result.thenApply(v -> {
				if (count.get() > 0) {
					return trim( fieldsPreUpdateNeeded, count.get() );
				} else {
					return EMPTY_INT_ARRAY;
				}
			});
		}

		return completedFuture(EMPTY_INT_ARRAY);
	}

	@Override
	protected GeneratedValues doVersionUpdate(
			Object entity,
			Object id,
			Object version,
			Object oldVersion,
			Object[] loadedState,
			SharedSessionContractImplementor session) {
		assert getVersionUpdateGroup() != null;
		this.updateResultStage = new CompletableFuture<>();

		final EntityTableMapping mutatingTableDetails = (EntityTableMapping) getVersionUpdateGroup()
				.getSingleOperation().getTableDetails();
		final ReactiveMutationExecutor mutationExecutor = mutationExecutor( session, getVersionUpdateGroup() );
		final EntityVersionMapping versionMapping = entityPersister().getVersionMapping();

		// set the new version
		mutationExecutor.getJdbcValueBindings().bindValue(
				version,
				mutatingTableDetails.getTableName(),
				versionMapping.getSelectionExpression(),
				ParameterUsage.SET
		);

		PartitionKeyValue.bindRestrictions( PartitionKeyValue.fromState( entityPersister(), loadedState, session ),
				mutationExecutor.getJdbcValueBindings(), getVersionUpdateGroup()::getOperation );
		bindTenantRestriction( session, mutationExecutor.getJdbcValueBindings(), getVersionUpdateGroup() );

		// restrict the key
		mutatingTableDetails.getKeyMapping().breakDownKeyJdbcValues(
				id,
				(jdbcValue, columnMapping) -> mutationExecutor.getJdbcValueBindings().bindValue(
						jdbcValue,
						mutatingTableDetails.getTableName(),
						columnMapping.getColumnName(),
						ParameterUsage.RESTRICT
				),
				session
		);

		// restrict the old-version
		mutationExecutor.getJdbcValueBindings().bindValue(
				oldVersion,
				mutatingTableDetails.getTableName(),
				versionMapping.getSelectionExpression(),
				ParameterUsage.RESTRICT
		);

		mutationExecutor.executeReactive(
						entity,
						null,
						tableMapping -> tableMapping.getTableName().equals( entityPersister().getIdentifierTableName() ),
						(statementDetails, affectedRowCount, batchPosition) -> identifiedResultsCheck(
								statementDetails,
								affectedRowCount,
								batchPosition,
								entityPersister(),
								id,
								factory()
						),
						session
				)
				.whenComplete( (o, t) -> mutationExecutor.release() )
				.whenComplete( this::complete );
		return null;
	}

	private ReactiveMutationExecutor mutationExecutor(
			SharedSessionContractImplementor session,
			MutationOperationGroup operationGroup) {
		final MutationExecutorService mutationExecutorService = session.getSessionFactory()
				.getServiceRegistry()
				.getService( MutationExecutorService.class );
		return (ReactiveMutationExecutor) mutationExecutorService.createExecutor( this::getBatchKey, operationGroup, session );
	}

	@Override
	protected GeneratedValues doDynamicUpdate(
			Object entity,
			Object id,
			Object rowId,
			Object[] values,
			Object[] oldValues,
			AttributeInclusionChecker dirtinessChecker,
			UpdateCoordinatorStandard.UpdateValuesAnalysisImpl valuesAnalysis,
			SharedSessionContractImplementor session) {
		this.updateResultStage = new CompletableFuture<>();
		// Create the JDBC operation descriptors
		final MutationOperationGroup dynamicUpdateGroup = generateDynamicUpdateGroup(
				entity,
				id,
				rowId,
				oldValues,
				valuesAnalysis,
				session
		);

		final ReactiveMutationExecutor mutationExecutor = mutationExecutor( session, dynamicUpdateGroup );

		decomposeForUpdate(
				entity,
				id,
				rowId,
				values,
				valuesAnalysis,
				mutationExecutor,
				dynamicUpdateGroup,
				(attributeIndex, attribute) -> dirtinessChecker.include( attributeIndex, (SingularAttributeMapping) attribute )
						? AttributeAnalysis.DirtynessStatus.CONSIDER_LIKE_DIRTY
						: AttributeAnalysis.DirtynessStatus.NOT_DIRTY,
				session
		);
		PartitionKeyValue.bindRestrictions( partitionKeys( values, oldValues, session ),
				mutationExecutor.getJdbcValueBindings(), dynamicUpdateGroup::getOperation );
		bindTenantRestriction( session, mutationExecutor.getJdbcValueBindings(), dynamicUpdateGroup );

		// Like UpdateCoordinatorStandard#doDynamicUpdate: an optional table with only null values
		// is included when it's dirty, so that its operation deletes the row
		final TableInclusionChecker inclusionChecker = tableMapping -> tableMapping.isOptional()
				&& !valuesAnalysis.getTablesWithNonNullValues().contains( tableMapping )
				? dirtyAttributeIndexes == null || dirtyAttributeIndexes.length > 0
				: valuesAnalysis.getTablesNeedingUpdate().contains( tableMapping );

		checkTenantIdBeforeUpdate( id, dynamicUpdateGroup, inclusionChecker, session )
				.thenCompose( v -> mutationExecutor.executeReactive(
						entity,
						valuesAnalysis,
						inclusionChecker,
						(statementDetails, affectedRowCount, batchPosition) -> identifiedResultsCheck(
								statementDetails,
								affectedRowCount,
								batchPosition,
								entityPersister(),
								id,
								factory()
						),
						session
				) )
				.whenComplete( (o, throwable) -> mutationExecutor.release() )
				.whenComplete( this::complete );
		return null;
	}

	@Override
	protected GeneratedValues doStaticUpdate(
			Object entity,
			Object id,
			Object rowId,
			Object[] values,
			Object[] oldValues,
			UpdateValuesAnalysisImpl valuesAnalysis,
			SharedSessionContractImplementor session) {
		this.updateResultStage = new CompletableFuture<>();
		final MutationOperationGroup staticUpdateGroup = getStaticMutationOperationGroup();
		final ReactiveMutationExecutor mutationExecutor = mutationExecutor( session, staticUpdateGroup );

		decomposeForUpdate(
				entity,
				id,
				rowId,
				values,
				valuesAnalysis,
				mutationExecutor,
				staticUpdateGroup,
				(position, attribute) -> AttributeAnalysis.DirtynessStatus.CONSIDER_LIKE_DIRTY,
				session
		);
		PartitionKeyValue.bindRestrictions( partitionKeys( values, oldValues, session ),
				mutationExecutor.getJdbcValueBindings(), staticUpdateGroup::getOperation );
		bindTenantRestriction( session, mutationExecutor.getJdbcValueBindings(), staticUpdateGroup );

		final TableInclusionChecker inclusionChecker = valuesAnalysis.getTablesNeedingUpdate()::contains;
		checkTenantIdBeforeUpdate( id, staticUpdateGroup, inclusionChecker, session )
				.thenCompose( v -> mutationExecutor.executeReactive(
						entity,
						valuesAnalysis,
						inclusionChecker,
						(statementDetails, affectedRowCount, batchPosition)
								-> identifiedResultsCheck( statementDetails, affectedRowCount, batchPosition, entityPersister(), id, factory() ),
						session
				) )
				.whenComplete( (o, throwable) -> mutationExecutor.release() )
				.whenComplete( this::complete );
		return null;
	}

	/**
	 * The updates of the tables without the tenant column are not restricted to the tenant:
	 * check the stored row first, unless the update of the identifier table already does it.
	 *
	 * @see UpdateCoordinatorStandard
	 */
	private CompletionStage<Void> checkTenantIdBeforeUpdate(
			Object id,
			MutationOperationGroup group,
			TableInclusionChecker inclusionChecker,
			SharedSessionContractImplementor session) {
		final EntityPersister persister = entityPersister();
		// The stateless session checks the stored row before it calls the coordinator
		if ( !( session instanceof SessionImplementor ) || !TenantIdHelper.needsMultiTableUpdateCheck( persister, session ) ) {
			return voidFuture();
		}
		final String tenantTable = persister.physicalTableNameForMutation(
				TenantIdHelper.tenantIdAttribute( persister ).getSelectable( 0 )
		);
		boolean updatesOtherTable = false;
		for ( int i = 0; i < group.getNumberOfOperations(); i++ ) {
			final MutationOperation operation = group.getOperation( i );
			if ( inclusionChecker.include( operation.getTableDetails() ) ) {
				// The executor runs and checks the update of the identifier table before the others
				if ( operation.getTableDetails().isIdentifierTable() && TenantIdHelper.checksTenantId( persister, operation ) ) {
					return voidFuture();
				}
				updatesOtherTable |= !tenantTable.equals( operation.getTableDetails().getTableName() );
			}
		}
		// The pending batch could contain changes to the row we have to check
		return updatesOtherTable
				? ( (ReactiveConnectionSupplier) session ).getReactiveConnection().executeBatch()
						.thenCompose( v -> ReactiveTenantIdHelper.checkStoredTenantOwnership( id, persister, session, THROW ) )
				: voidFuture();
	}

	/**
	 * The partition key of the row which is updated. There is no snapshot
	 * when called from {@code StatelessSession.update()}.
	 */
	private List<PartitionKeyValue> partitionKeys(Object[] values, Object[] oldValues, SharedSessionContractImplementor session) {
		return PartitionKeyValue.fromState( entityPersister(), oldValues == null ? values : oldValues,
				this::isRestrictedByPartitionKey, session );
	}
}
