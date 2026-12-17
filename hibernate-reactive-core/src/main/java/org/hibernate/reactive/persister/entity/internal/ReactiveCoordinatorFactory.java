/*
 * SPDX-License-Identifier: Apache-2.0
 * Copyright Red Hat Inc. and Hibernate Authors
 */
package org.hibernate.reactive.persister.entity.internal;

import org.hibernate.engine.spi.SessionFactoryImplementor;
import org.hibernate.metamodel.mapping.SoftDeleteMapping;
import org.hibernate.persister.entity.AbstractEntityPersister;
import org.hibernate.persister.entity.EntityPersister;
import org.hibernate.persister.entity.mutation.DeleteCoordinator;
import org.hibernate.reactive.persister.entity.mutation.ReactiveInsertCoordinatorStandard;
import org.hibernate.reactive.persister.entity.mutation.ReactiveUpdateCoordinator;
import org.hibernate.reactive.persister.state.internal.ReactiveStandardStateManagement;

public final class ReactiveCoordinatorFactory {

	private ReactiveCoordinatorFactory() {
	}

	public static ReactiveInsertCoordinatorStandard buildInsertCoordinator(EntityPersister entityPersister) {
		return ReactiveStandardStateManagement.INSTANCE.createInsertCoordinator( entityPersister );
	}

	public static ReactiveUpdateCoordinator buildUpdateCoordinator(EntityPersister entityPersister) {
		return ReactiveStandardStateManagement.INSTANCE.createUpdateCoordinator( entityPersister );
	}

	public static DeleteCoordinator buildDeleteCoordinator(SoftDeleteMapping softDeleteMapping, AbstractEntityPersister entityPersister, SessionFactoryImplementor factory) {
		return softDeleteMapping != null
				? new ReactiveDeleteCoordinatorSoftScopeFactory( entityPersister, factory )
				: new ReactiveDeleteCoordinatorStandardScopeFactory( entityPersister, factory );
	}

	public static ReactiveUpdateCoordinator buildMergeCoordinator(AbstractEntityPersister entityPersister) {
		return ReactiveStandardStateManagement.INSTANCE.createMergeCoordinator( entityPersister );
	}
}
