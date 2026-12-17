/*
 * SPDX-License-Identifier: Apache-2.0
 * Copyright Red Hat Inc. and Hibernate Authors
 */
package org.hibernate.reactive.persister.entity.mutation;

import static org.hibernate.reactive.util.internal.CompletionStages.completedFuture;

import java.util.concurrent.CompletionStage;

import org.hibernate.engine.spi.SharedSessionContractImplementor;
import org.hibernate.generator.BeforeExecutionGenerator;
import org.hibernate.generator.EventType;
import org.hibernate.internal.SessionFactoryImpl;
import org.hibernate.reactive.mutiny.Mutiny;
import org.hibernate.reactive.mutiny.internal.MutinySessionFactoryImpl;
import org.hibernate.reactive.mutiny.internal.MutinySessionImpl;
import org.hibernate.reactive.session.ReactiveSession;
import org.hibernate.reactive.stage.Stage;
import org.hibernate.reactive.stage.internal.StageSessionImpl;
import org.hibernate.reactive.tuple.MutinyGenerator;
import org.hibernate.reactive.tuple.StageGenerator;

final class GeneratorValueUtil {

	private GeneratorValueUtil() {
	}

	static CompletionStage<?> generateValue(
			SharedSessionContractImplementor session, Object entity, Object currentValue,
			BeforeExecutionGenerator generator, EventType eventType) {
		if ( generator instanceof StageGenerator stageGenerator ) {
			final Stage.Session stageSession = new StageSessionImpl( (ReactiveSession) session );
			return stageGenerator.generate( stageSession, entity, currentValue, eventType );
		}

		if ( generator instanceof MutinyGenerator mutinyGenerator ) {
			MutinySessionFactoryImpl mutinyFactory = new MutinySessionFactoryImpl( (SessionFactoryImpl) session.getFactory() );
			Mutiny.Session mutinySession = new MutinySessionImpl( (ReactiveSession) session, mutinyFactory );
			return mutinyGenerator.generate( mutinySession, entity, currentValue, eventType )
					.subscribeAsCompletionStage();
		}

		// We should throw an exception, but I don't want to break things for people using @CreationTimestamp or similar
		// annotations. We need an alternative for Hibernate Reactive.
		return completedFuture( generator.generate( session, entity, currentValue, eventType ) );
	}
}
