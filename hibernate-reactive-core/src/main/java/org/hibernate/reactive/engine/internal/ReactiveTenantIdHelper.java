/*
 * SPDX-License-Identifier: Apache-2.0
 * Copyright Red Hat Inc. and Hibernate Authors
 */
package org.hibernate.reactive.engine.internal;

import java.util.concurrent.CompletionStage;

import org.hibernate.StaleObjectStateException;
import org.hibernate.engine.internal.TenantIdHelper;
import org.hibernate.engine.internal.TenantIdHelper.MissingRowPolicy;
import org.hibernate.engine.spi.SharedSessionContractImplementor;
import org.hibernate.persister.entity.EntityPersister;
import org.hibernate.reactive.loader.ast.internal.ReactiveTenantIdLoader;
import org.hibernate.reactive.persister.entity.internal.ReactiveAbstractEntityPersister;

import static org.hibernate.reactive.util.internal.CompletionStages.completedFuture;
import static org.hibernate.reactive.util.internal.CompletionStages.voidFuture;

/**
 * Reactive version of the checks in {@link TenantIdHelper} that need to query the database.
 */
public final class ReactiveTenantIdHelper {

	private ReactiveTenantIdHelper() {
	}

	/**
	 * Check that the stored row belongs to the tenant of the session, before changing the tables
	 * without the tenant column: secondary tables and collection tables.
	 * The state of the entity cannot establish the ownership of a row.
	 *
	 * @see TenantIdHelper#checkStoredTenantOwnership(Object, EntityPersister, SharedSessionContractImplementor, MissingRowPolicy)
	 */
	public static CompletionStage<Void> checkStoredTenantOwnership(
			Object id,
			EntityPersister persister,
			SharedSessionContractImplementor session,
			MissingRowPolicy missingRowPolicy) {
		TenantIdHelper.validateIdentifierTenant( id, persister, session );
		final ReactiveTenantIdLoader loader = ( (ReactiveAbstractEntityPersister) persister ).getReactiveTenantIdLoader();
		if ( loader == null || session.isRootTenant() ) {
			return voidFuture();
		}
		final boolean lock = session.isTransactionInProgress()
				&& ( persister.hasMultipleTables() || persister.hasOwnedCollections() );
		return loader.reactiveBelongsToTenant( id, lock, session )
				.thenCompose( belongsToTenant -> belongsToTenant || missingRowPolicy == MissingRowPolicy.THROW
						? completedFuture( belongsToTenant )
						// The first query cannot distinguish a missing row from the row of another tenant
						: loader.reactiveRowExists( id, session ).thenApply( rowExists -> !rowExists ) )
				.thenAccept( allowed -> {
					if ( !allowed ) {
						throw new StaleObjectStateException( persister.getEntityName(), id );
					}
				} );
	}
}
