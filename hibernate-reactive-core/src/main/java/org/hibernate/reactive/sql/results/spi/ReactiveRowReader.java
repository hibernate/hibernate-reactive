/*
 * SPDX-License-Identifier: Apache-2.0
 * Copyright Red Hat Inc. and Hibernate Authors
 */
package org.hibernate.reactive.sql.results.spi;

import java.util.concurrent.CompletionStage;

import org.hibernate.reactive.sql.exec.spi.ReactiveRowProcessingState;
import org.hibernate.sql.results.jdbc.spi.JdbcValuesSourceProcessingOptions;
import org.hibernate.sql.results.jdbc.spi.RowProcessingState;
import org.hibernate.sql.results.spi.RowReader;

import static org.hibernate.reactive.util.internal.CompletionStages.voidFuture;

public interface ReactiveRowReader<R> extends RowReader<R> {

	CompletionStage<R> reactiveReadRow(ReactiveRowProcessingState processingState, JdbcValuesSourceProcessingOptions options);

	default CompletionStage<Void> reactiveFinishUp(RowProcessingState rowProcessingState) {
		finishUp( rowProcessingState );
		return voidFuture();
	}
}
