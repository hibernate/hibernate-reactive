/*
 * SPDX-License-Identifier: Apache-2.0
 * Copyright Red Hat Inc. and Hibernate Authors
 */
package org.hibernate.reactive.sql.model;

import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CompletionStage;

import org.hibernate.StaleStateException;
import org.hibernate.dialect.sql.ast.spi.SqlAstTranslationRequest;
import org.hibernate.engine.jdbc.mutation.JdbcValueBindings;
import org.hibernate.engine.jdbc.mutation.ParameterUsage;
import org.hibernate.engine.jdbc.mutation.internal.MutationQueryOptions;
import org.hibernate.engine.jdbc.mutation.spi.BindingGroup;
import org.hibernate.engine.spi.SharedSessionContractImplementor;
import org.hibernate.exception.ConstraintViolationException;
import org.hibernate.metamodel.mapping.SelectableMapping;
import org.hibernate.persister.entity.mutation.UpdateValuesAnalysis;
import org.hibernate.reactive.adaptor.internal.PreparedStatementAdaptor;
import org.hibernate.reactive.logging.internal.Log;
import org.hibernate.reactive.session.ReactiveConnectionSupplier;
import org.hibernate.sql.ast.spi.model.AbstractTableUpdate;
import org.hibernate.sql.ast.spi.model.ColumnValueBinding;
import org.hibernate.sql.ast.spi.model.ColumnValueParameter;
import org.hibernate.sql.ast.spi.model.ColumnWriteFragment;
import org.hibernate.sql.ast.spi.model.MutatingTableReference;
import org.hibernate.sql.ast.spi.model.OptionalTableUpdate;
import org.hibernate.sql.ast.spi.model.TableUpdateCustomSql;
import org.hibernate.sql.ast.spi.model.TableUpdateStandard;
import org.hibernate.sql.ast.spi.model.TenantIdColumnValueBinding;
import org.hibernate.sql.spi.mutation.MutationTarget;
import org.hibernate.sql.spi.mutation.ValuesAnalysis;
import org.hibernate.sql.spi.mutation.jdbc.JdbcMutationOperation;
import org.hibernate.sql.spi.mutation.jdbc.OptionalTableUpdateOperation;

import static java.lang.invoke.MethodHandles.lookup;
import static java.util.stream.Collectors.joining;
import static org.hibernate.exception.ConstraintViolationException.ConstraintKind.UNIQUE;
import static org.hibernate.internal.util.collections.CollectionHelper.arrayList;
import static org.hibernate.reactive.logging.internal.LoggerFactory.make;
import static org.hibernate.reactive.util.internal.CompletionStages.completedFuture;
import static org.hibernate.reactive.util.internal.CompletionStages.failedFuture;
import static org.hibernate.reactive.util.internal.CompletionStages.voidFuture;
import static org.hibernate.sql.model.ModelMutationLogging.MODEL_MUTATION_LOGGER;

/**
 * Reactive version of {@link OptionalTableUpdateOperation}.
 * <p>
 * It follows the same steps as {@link OptionalTableUpdateOperation#performMutation},
 * and binds the values to the statements the same way, by position.
 */
public class ReactiveOptionalTableUpdateOperation extends OptionalTableUpdateOperation
		implements ReactiveSelfExecutingUpdateOperation {
	private static final Log LOG = make( Log.class, lookup() );

	private final OptionalTableUpdate upsert;
	private final boolean requiresExistingRowForOptimisticLock;
	private final List<String> unassignedColumns;
	private final List<ColumnValueBinding> insertableStateBindings;
	private final int bindingCount;

	private StatementPlan translatedUpdate;
	private StatementPlan translatedUpdateWithStoredValues;
	private StatementPlan translatedInsert;
	private StatementPlan translatedDelete;

	public ReactiveOptionalTableUpdateOperation(MutationTarget mutationTarget, OptionalTableUpdate upsert) {
		super( mutationTarget, upsert );
		this.upsert = upsert;
		this.requiresExistingRowForOptimisticLock = upsert.requiresExistingRowForOptimisticLock();
		final var tableMapping = getTableDetails();
		final var deleteDetails = tableMapping.getDeleteDetails();
		final boolean customDelete = deleteDetails != null && deleteDetails.getCustomSql() != null;
		final var updateDetails = tableMapping.getUpdateDetails();
		this.unassignedColumns = !customDelete && ( updateDetails == null || updateDetails.getCustomSql() == null )
				? upsert.getUnassignedColumns()
				: List.of();
		this.insertableStateBindings = unassignedColumns.isEmpty() ? List.of() : upsert.getInsertableStateBindings();
		int count = getParameters().size();
		for ( var binding : getValueBindings() ) {
			if ( binding.isUpdateConditional() ) {
				for ( var parameter : binding.forUpdate( null ).getValueExpression().getParameters() ) {
					if ( parameter.getUsage() == ParameterUsage.RESTRICT ) {
						count++;
					}
				}
			}
		}
		this.bindingCount = count;
	}

	@Override
	public void performMutation(
			JdbcValueBindings jdbcValueBindings,
			ValuesAnalysis valuesAnalysis,
			SharedSessionContractImplementor session) {
		throw LOG.nonReactiveMethodCall( "performReactiveMutation" );
	}

	@Override
	public CompletionStage<Void> performReactiveMutation(
			JdbcValueBindings jdbcValueBindings,
			ValuesAnalysis incomingValuesAnalysis,
			SharedSessionContractImplementor session) {
		final var valuesAnalysis = (UpdateValuesAnalysis) incomingValuesAnalysis;
		final var tableMapping = getTableDetails();
		if ( !valuesAnalysis.getTablesNeedingUpdate().contains( tableMapping )
				&& !valuesAnalysis.getTablesNeedingDynamicUpdate().contains( tableMapping ) ) {
			return voidFuture();
		}

		final CompletionStage<Void> mutation;
		if ( !unassignedColumns.isEmpty() || valuesAnalysis.getTablesWithNonNullValues().contains( tableMapping ) ) {
			mutation = performUpdateOrInsert( jdbcValueBindings, session, valuesAnalysis );
		}
		else if ( valuesAnalysis.getTablesWithPreviousNonNullValues().contains( tableMapping ) ) {
			// all the new values for this table were null - delete the row
			mutation = performDelete( jdbcValueBindings, session )
					.thenAccept( deleted -> {
						if ( !deleted ) {
							checkOptimisticLock();
						}
					} );
		}
		else {
			mutation = voidFuture();
		}
		return mutation.whenComplete( (v, e) -> jdbcValueBindings.afterStatement( tableMapping ) );
	}

	private CompletionStage<Void> performUpdateOrInsert(
			JdbcValueBindings jdbcValueBindings,
			SharedSessionContractImplementor session,
			UpdateValuesAnalysis valuesAnalysis) {
		final var tableMapping = getTableDetails();
		final boolean needsUpdate = valuesAnalysis.getTablesWithPreviousNonNullValues().contains( tableMapping );
		final var bindings = jdbcValueBindings.getBindingGroup( tableMapping.getTableName() );
		final boolean needsStoredValues = needsUpdate && !unassignedColumns.isEmpty()
				&& getValueBindings().stream().filter( ColumnValueBinding::isAttributeUpdatable )
						.noneMatch( binding -> hasValue( binding, bindings ) );

		// true when the row has been written, and there is nothing to insert
		final CompletionStage<Boolean> written;
		if ( needsUpdate ) {
			// If the managed state is empty, try the guarded delete first:
			// an omitted column may have changed since the entity was loaded
			final boolean deleteFirst = needsStoredValues && !session.isStateless()
					&& !valuesAnalysis.getTablesWithNonNullValues().contains( tableMapping );
			written = ( deleteFirst ? performDelete( jdbcValueBindings, session ) : completedFuture( false ) )
					.thenCompose( deleted -> deleted
							? completedFuture( true )
							: performUpdate( jdbcValueBindings, session, needsStoredValues ) )
					.thenCompose( updated -> updated || !needsStoredValues || deleteFirst
							? completedFuture( updated )
							: performDelete( jdbcValueBindings, session ) )
					.thenApply( done -> {
						if ( !done ) {
							checkOptimisticLock();
						}
						return done;
					} );
		}
		else {
			written = completedFuture( false );
		}

		return written.thenCompose( done -> {
			if ( done || !unassignedColumns.isEmpty()
					&& insertableStateBindings.stream().noneMatch( binding -> hasValue( binding, bindings ) ) ) {
				return voidFuture();
			}
			return performInsertWithRetry( jdbcValueBindings, session, needsUpdate, needsStoredValues );
		} );
	}

	private void checkOptimisticLock() {
		if ( requiresExistingRowForOptimisticLock ) {
			throw new StaleStateException( getMutationTarget().getRolePath() );
		}
	}

	private CompletionStage<Void> performInsertWithRetry(
			JdbcValueBindings jdbcValueBindings,
			SharedSessionContractImplementor session,
			boolean needsUpdate,
			boolean needsStoredValues) {
		MODEL_MUTATION_LOGGER.upsertUpdateNoRowsPerformingInsert( getTableDetails().getTableName() );
		return performInsert( jdbcValueBindings, session )
				.thenCompose( retryUpdate -> needsUpdate && retryUpdate
						// In a concurrent insert-or-update scenario, the insert can be skipped,
						// so we need to retry the update one last time
						? retryUpdate( jdbcValueBindings, session, needsStoredValues, null )
						: voidFuture() )
				.handle( (v, e) -> e )
				.thenCompose( e -> {
					if ( e == null ) {
						return voidFuture();
					}
					final Throwable cause = e instanceof CompletionException ? e.getCause() : e;
					if ( cause instanceof ConstraintViolationException cve && cve.getKind() == UNIQUE ) {
						// Ignore the violation if the insert is composed of just the primary key,
						// or if we skipped the update because no columns were updatable
						if ( getValueBindings().stream().anyMatch( ColumnValueBinding::isAttributeUpdatable ) ) {
							if ( getOptimisticLockBindings().isEmpty() && !getTableDetails().isOptional() ) {
								// In a concurrent insert-or-update scenario, the insert can fail,
								// so we need to retry the update one last time
								return retryUpdate( jdbcValueBindings, session, needsStoredValues, cve );
							}
							// assume it was the primary key constraint which was violated,
							// due to a new version of the row existing in the database
							return failedFuture( new StaleStateException( getMutationTarget().getRolePath(), cve ) );
						}
						return voidFuture();
					}
					return failedFuture( cause );
				} );
	}

	private CompletionStage<Void> retryUpdate(
			JdbcValueBindings jdbcValueBindings,
			SharedSessionContractImplementor session,
			boolean needsStoredValues,
			ConstraintViolationException cve) {
		return performUpdate( jdbcValueBindings, session, needsStoredValues )
				.thenAccept( updated -> {
					if ( !updated ) {
						// The row might have been deleted again in the meantime,
						// so report a stale state instead of trying again
						throw cve == null
								? new StaleStateException( getMutationTarget().getRolePath() )
								: new StaleStateException( getMutationTarget().getRolePath(), cve );
					}
				} );
	}

	private static boolean hasValue(ColumnValueBinding binding, BindingGroup bindings) {
		final var expression = binding.getValueExpression();
		if ( expression == null ) {
			return false;
		}
		if ( expression.getParameters().isEmpty() ) {
			return !"null".equalsIgnoreCase( expression.getFragment() );
		}
		for ( var parameter : expression.getParameters() ) {
			if ( bindings.getBinding( parameter.getColumnReference().getColumnExpression(), parameter.getUsage() )
					.getValue() != null ) {
				return true;
			}
		}
		return false;
	}

	private CompletionStage<Boolean> performDelete(
			JdbcValueBindings jdbcValueBindings,
			SharedSessionContractImplementor session) {
		if ( translatedDelete == null ) {
			translatedDelete = createStatementPlan( createJdbcDelete( session ) );
		}
		return execute( translatedDelete, jdbcValueBindings, session )
				.thenApply( rowCount -> rowCount > 0 );
	}

	private CompletionStage<Boolean> performUpdate(
			JdbcValueBindings jdbcValueBindings,
			SharedSessionContractImplementor session,
			boolean needsStoredValues) {
		MODEL_MUTATION_LOGGER.performingUpdate( getTableDetails().getTableName() );
		final StatementPlan plan = translatedUpdate( session, needsStoredValues );
		return execute( plan, jdbcValueBindings, session )
				.thenApply( rowCount -> {
					if ( rowCount == 0 ) {
						return false;
					}
					verifyOutcome( rowCount, plan, session );
					return true;
				} );
	}

	private StatementPlan translatedUpdate(SharedSessionContractImplementor session, boolean needsStoredValues) {
		StatementPlan update = needsStoredValues ? translatedUpdateWithStoredValues : translatedUpdate;
		if ( update == null ) {
			final String where = needsStoredValues
					? unassignedColumns.stream().map( column -> column + " is not null" ).collect( joining( " or " ) )
					: null;
			update = createStatementPlan( createJdbcUpdate( session, where ) );
			if ( needsStoredValues ) {
				translatedUpdateWithStoredValues = update;
			}
			else {
				translatedUpdate = update;
			}
		}
		return update;
	}

	/**
	 * @return true if the insert didn't insert the row, and the update must be tried again
	 */
	private CompletionStage<Boolean> performInsert(
			JdbcValueBindings jdbcValueBindings,
			SharedSessionContractImplementor session) {
		if ( translatedInsert == null ) {
			final JdbcMutationOperation operation = createJdbcOptionalInsert( session );
			translatedInsert = getValueBindings().stream().allMatch( ColumnValueBinding::isAttributeInsertable )
					? new StatementPlan( operation, null )
					: createStatementPlan( operation, 0 );
		}
		final StatementPlan plan = translatedInsert;
		return execute( plan, jdbcValueBindings, session )
				.thenApply( rowCount -> {
					if ( rowCount == 0 && isRetryUpdateAfterInsert() ) {
						return true;
					}
					verifyOutcome( rowCount, plan, session );
					return false;
				} );
	}

	private CompletionStage<Integer> execute(
			StatementPlan plan,
			JdbcValueBindings jdbcValueBindings,
			SharedSessionContractImplementor session) {
		final String sql = plan.operation().getSqlString();
		session.getJdbcServices().getSqlStatementLogger().logStatement( sql );
		final BindingGroup bindings = jdbcValueBindings.getBindingGroup( getTableDetails().getTableName() );
		final Object[] params = PreparedStatementAdaptor.bind( statement -> plan.bind( bindings, statement, session ) );
		return ( (ReactiveConnectionSupplier) session ).getReactiveConnection().update( sql, params );
	}

	private void verifyOutcome(int rowCount, StatementPlan plan, SharedSessionContractImplementor session) {
		final String sql = plan.operation().getSqlString();
		try {
			upsert.getExpectation().verifyOutcome( rowCount, null, -1, sql );
		}
		catch (SQLException e) {
			throw session.getJdbcServices().getSqlExceptionHelper().convert(
					e,
					"Unable to execute mutation PreparedStatement against table '" + getTableDetails().getTableName() + "'",
					sql
			);
		}
	}

	/**
	 * A statement, and the positions of its parameters for each value bound for the table
	 *
	 * @see OptionalTableUpdateOperation
	 */
	// The plans are never compared: the default equals() of a record, comparing the arrays by reference, is fine
	@SuppressWarnings("java:S6218")
	private record StatementPlan(JdbcMutationOperation operation, int[][] jdbcPositions) {
		void bind(BindingGroup group, PreparedStatement statement, SharedSessionContractImplementor session)
				throws SQLException {
			int bound = 0;
			if ( group != null ) {
				for ( var binding : group.getBindings() ) {
					final int position = binding.getPosition();
					if ( jdbcPositions == null ) {
						if ( position <= operation.getParameterBinders().size() ) {
							binding.getValueBinder().bind( statement, binding.getValue(), position, session );
							bound++;
						}
						continue;
					}
					final int[] destinations = jdbcPositions[position];
					if ( destinations != null ) {
						for ( int destination : destinations ) {
							binding.getValueBinder().bind( statement, binding.getValue(), destination, session );
							bound++;
						}
					}
				}
			}
			if ( jdbcPositions != null && bound != operation.getParameterBinders().size() ) {
				throw new IllegalStateException( "Missing parameter binding for " + operation.getSqlString() );
			}
		}
	}

	private StatementPlan createStatementPlan(JdbcMutationOperation operation) {
		return createStatementPlan( operation, operation.getExpectation().getNumberOfParametersUsed() );
	}

	// Index the translated placeholders by the position of their value in the binding group of the table
	private StatementPlan createStatementPlan(JdbcMutationOperation operation, int parameterOffset) {
		final int[][] positions = new int[bindingCount + 1][];
		int destination = parameterOffset;
		for ( var binder : operation.getParameterBinders() ) {
			final var parameter = (ColumnValueParameter) binder;
			final String column = parameter.getColumnReference().getColumnExpression();
			final var descriptor = findValueDescriptor( column, parameter.getUsage() );
			if ( descriptor == null ) {
				throw new IllegalStateException( "Missing value descriptor for " + column + " in " + operation.getSqlString() );
			}
			final int source = descriptor.getJdbcPosition();
			// A dialect may render the same parameter more than once
			final int[] previous = positions[source];
			final int length = previous == null ? 0 : previous.length;
			final int[] destinations = previous == null ? new int[1] : Arrays.copyOf( previous, length + 1 );
			destinations[length] = ++destination;
			positions[source] = destinations;
		}
		return new StatementPlan( operation, positions );
	}

	// Like the private OptionalTableUpdateOperation#createJdbcUpdate(SharedSessionContractImplementor, String)
	private JdbcMutationOperation createJdbcUpdate(SharedSessionContractImplementor session, String whereFragment) {
		final var tableMapping = getTableDetails();
		final var updateValueBindings = getUpdatableValueBindings();
		final var updateParameters = AbstractTableUpdate.collectParameters(
				updateValueBindings, getKeyBindings(), getOptimisticLockBindings() );
		final var updateDetails = tableMapping.getUpdateDetails();
		final String comment = "upsert update for " + getMutationTarget().getRolePath();
		final var table = new MutatingTableReference( tableMapping );
		final var tableUpdate = updateDetails != null && updateDetails.getCustomSql() != null
				? new TableUpdateCustomSql( table, getMutationTarget(), comment, updateValueBindings,
						getKeyBindings(), getOptimisticLockBindings(), updateParameters )
				: new TableUpdateStandard( table, getMutationTarget(), comment, updateValueBindings,
						getKeyBindings(), getOptimisticLockBindings(), updateParameters, whereFragment, null );
		return session.getJdbcServices().getJdbcEnvironment().getSqlAstTranslatorFactory()
				.buildTranslator( new SqlAstTranslationRequest.ModelMutation<>( session.getFactory(), tableUpdate ) )
				.translate( null, MutationQueryOptions.INSTANCE );
	}

	private List<ColumnValueBinding> getUpdatableValueBindings() {
		final var valueBindings = getValueBindings();
		// when there is nothing to assign, the update still tells us whether the row exists
		if ( !valueBindings.isEmpty() && !needsSeparateUpdateBindings() ) {
			return valueBindings;
		}
		final List<ColumnValueBinding> updateBindings = arrayList( valueBindings.size() );
		for ( var binding : valueBindings ) {
			if ( binding.isAttributeUpdatable() ) {
				updateBindings.add( binding.forUpdate( null ) );
			}
		}
		if ( updateBindings.isEmpty() ) {
			final var noOpBinding = buildNoOpBinding();
			if ( noOpBinding != null ) {
				updateBindings.add( noOpBinding );
			}
		}
		return updateBindings;
	}

	private boolean needsSeparateUpdateBindings() {
		for ( var binding : getValueBindings() ) {
			if ( !binding.isAttributeUpdatable() || binding.isUpdateConditional() ) {
				return true;
			}
		}
		return false;
	}

	private ColumnValueBinding buildNoOpBinding() {
		final var referenceBinding = getReferenceBinding();
		if ( referenceBinding != null ) {
			final var referenceExpression = referenceBinding.getValueExpression();
			if ( referenceExpression != null
					&& referenceExpression.getSqlTypedMapping() instanceof SelectableMapping selectableMapping ) {
				final var columnReference = referenceBinding.getColumnReference();
				return new ColumnValueBinding(
						columnReference,
						new ColumnWriteFragment( columnReference.getColumnExpression(), selectableMapping )
				);
			}
		}
		return null;
	}

	private ColumnValueBinding getReferenceBinding() {
		for ( var binding : getOptimisticLockBindings() ) {
			if ( binding instanceof TenantIdColumnValueBinding ) {
				// Spanner rejects assignments to primary keys, even key=key
				return binding;
			}
		}
		if ( !getKeyBindings().isEmpty() ) {
			return getKeyBindings().get( 0 );
		}
		if ( !getValueBindings().isEmpty() ) {
			return getValueBindings().get( 0 );
		}
		return null;
	}
}
