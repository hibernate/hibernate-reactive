/*
 * SPDX-License-Identifier: Apache-2.0
 * Copyright Red Hat Inc. and Hibernate Authors
 */
package org.hibernate.reactive.persister.entity.mutation;

import org.hibernate.engine.spi.SessionFactoryImplementor;
import org.hibernate.persister.entity.EntityPersister;
import org.hibernate.reactive.sql.model.ReactiveDeleteOrUpsertOperation;
import org.hibernate.reactive.sql.model.ReactiveOptionalTableUpdateOperation;
import org.hibernate.sql.ast.spi.model.MutationGroup;
import org.hibernate.sql.ast.spi.model.OptionalTableUpdate;
import org.hibernate.sql.ast.spi.model.TableMutation;
import org.hibernate.sql.model.MutationOperationGroup;
import org.hibernate.sql.spi.mutation.MutationOperation;
import org.hibernate.sql.spi.mutation.ValuesAnalysis;
import org.hibernate.sql.spi.mutation.jdbc.DeleteOrUpsertOperation;
import org.hibernate.sql.spi.mutation.jdbc.OptionalTableUpdateOperation;

import static java.util.Arrays.copyOf;
import static org.hibernate.sql.model.internal.MutationOperationGroupFactory.manyOperations;
import static org.hibernate.sql.model.internal.MutationOperationGroupFactory.noOperations;
import static org.hibernate.sql.model.internal.MutationOperationGroupFactory.singleOperation;

/**
 * Create the operations of the update and merge coordinators, replacing the operations
 * of Hibernate ORM that execute themselves with JDBC by their reactive versions.
 * <p>
 * Hibernate ORM uses these operations for the optional tables of an entity,
 * for example a {@link jakarta.persistence.SecondaryTable}, when it can't use a single
 * merge statement: on databases without merge, and when the update has optimistic
 * lock restrictions or custom SQL.
 */
public final class ReactiveMutationOperations {

	private ReactiveMutationOperations() {
	}

	/**
	 * Like {@code AbstractMutationCoordinator#createOperationGroup}, but it replaces the operations
	 * of every table, not only when there's a single table mutation.
	 */
	public static MutationOperationGroup createOperationGroup(
			EntityPersister entityPersister,
			SessionFactoryImplementor factory,
			ValuesAnalysis valuesAnalysis,
			MutationGroup mutationGroup) {
		final int numberOfTableMutations = mutationGroup.getNumberOfTableMutations();
		if ( numberOfTableMutations == 0 ) {
			return noOperations( mutationGroup );
		}
		if ( numberOfTableMutations == 1 ) {
			final MutationOperation operation = createOperation( factory, valuesAnalysis, mutationGroup.getSingleTableMutation() );
			return operation == null
					? noOperations( mutationGroup )
					: singleOperation( mutationGroup, operation );
		}
		final MutationOperation[] operations = new MutationOperation[numberOfTableMutations];
		int outputIndex = 0;
		for ( int i = 0; i < numberOfTableMutations; i++ ) {
			final MutationOperation operation = createOperation( factory, valuesAnalysis, mutationGroup.getTableMutation( i ) );
			if ( operation != null ) {
				operations[outputIndex++] = operation;
			}
		}
		return manyOperations( mutationGroup.getMutationType(), entityPersister, copyOf( operations, outputIndex ) );
	}

	public static MutationOperation createOperation(
			SessionFactoryImplementor factory,
			ValuesAnalysis valuesAnalysis,
			TableMutation<?> singleTableMutation) {
		final MutationOperation operation = singleTableMutation.createMutationOperation( valuesAnalysis, factory );
		if ( operation instanceof OptionalTableUpdateOperation ) {
			return new ReactiveOptionalTableUpdateOperation( operation.getMutationTarget(), (OptionalTableUpdate) singleTableMutation );
		}
		if ( operation instanceof DeleteOrUpsertOperation deleteOrUpsertOperation ) {
			return new ReactiveDeleteOrUpsertOperation( deleteOrUpsertOperation );
		}
		return operation;
	}
}
