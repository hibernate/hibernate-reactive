/*
 * SPDX-License-Identifier: Apache-2.0
 * Copyright Red Hat Inc. and Hibernate Authors
 */
package org.hibernate.reactive.persister.entity.internal;

import org.hibernate.engine.spi.SessionFactoryImplementor;
import org.hibernate.persister.entity.EntityPersister;
import org.hibernate.persister.entity.mutation.UpdateCoordinatorStandard;
import org.hibernate.reactive.persister.entity.mutation.ReactiveScopedUpdateCoordinator;
import org.hibernate.reactive.persister.entity.mutation.ReactiveUpdateCoordinator;
import org.hibernate.reactive.persister.entity.mutation.ReactiveMutationOperations;
import org.hibernate.reactive.persister.entity.mutation.ReactiveUpdateCoordinatorStandard;
import org.hibernate.sql.ast.spi.model.MutationGroup;
import org.hibernate.sql.ast.spi.model.TableMutation;
import org.hibernate.sql.model.MutationOperationGroup;
import org.hibernate.sql.spi.mutation.MutationOperation;
import org.hibernate.sql.spi.mutation.ValuesAnalysis;

public final class ReactiveUpdateCoordinatorStandardScopeFactory extends UpdateCoordinatorStandard implements ReactiveUpdateCoordinator {

	public ReactiveUpdateCoordinatorStandardScopeFactory(
			EntityPersister entityPersister,
			SessionFactoryImplementor factory) {
		super( entityPersister, factory );
	}

	@Override
	public ReactiveScopedUpdateCoordinator makeScopedCoordinator() {
		return new ReactiveUpdateCoordinatorStandard(
				entityPersister(),
				factory(),
				this.getStaticMutationOperationGroup(),
				this.getBatchKey(),
				this.getVersionUpdateGroup(),
				this.getVersionUpdateBatchkey()
		);
	}

	@Override
	protected MutationOperationGroup createOperationGroup(ValuesAnalysis valuesAnalysis, MutationGroup mutationGroup) {
		return ReactiveMutationOperations.createOperationGroup( entityPersister(), factory(), valuesAnalysis, mutationGroup );
	}

	@Override
	protected MutationOperation createOperation(ValuesAnalysis valuesAnalysis, TableMutation<?> singleTableMutation) {
		return ReactiveMutationOperations.createOperation( factory(), valuesAnalysis, singleTableMutation );
	}
}
