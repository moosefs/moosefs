/*
 * Copyright (C) 2026 Jakub Kruszona-Zawadzki, Saglabs SA
 *
 * This file is part of MooseFS.
 *
 * MooseFS is free software; you can redistribute it and/or modify
 * it under the terms of the GNU General Public License as published by
 * the Free Software Foundation, version 2 (only).
 *
 * MooseFS is distributed in the hope that it will be useful,
 * but WITHOUT ANY WARRANTY; without even the implied warranty of
 * MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE. See the
 * GNU General Public License for more details.
 *
 * You should have received a copy of the GNU General Public License
 * along with this program; if not, see
 * <https://www.gnu.org/licenses/>.
 */

#include <pthread.h>
#include <stdint.h>

#include "nbdreq.h"

#include "mfstest.h"

#define THREADS 8
#define PER_THREAD 20000

static nbdreqtrack track;

// Each worker mirrors the mfsbdev request lifecycle: dispatch (begin) then
// consume (end), racing every other worker on the shared tracker.
static void* churn(void *arg) {
	uint32_t i;
	(void)arg;
	for (i=0 ; i<PER_THREAD ; i++) {
		nbdreq_begin(&track);
		nbdreq_end(&track);
	}
	return NULL;
}

int main(void) {
	pthread_t th[THREADS];
	uint32_t i,g;

	mfstest_init();
	mfstest_start(nbdreq);

	nbdreq_init(&track);

	// Fresh tracker: nothing outstanding, generation zero.
	mfstest_assert_uint32_eq(nbdreq_outstanding(&track),0);
	mfstest_assert_uint32_eq(nbdreq_generation(&track),0);

	// begin returns the current generation and raises the outstanding count;
	// end lowers it back.
	g = nbdreq_begin(&track);
	mfstest_assert_uint32_eq(g,0);
	mfstest_assert_uint32_eq(nbdreq_outstanding(&track),1);
	nbdreq_end(&track);
	mfstest_assert_uint32_eq(nbdreq_outstanding(&track),0);

	// A new generation bumps the stamp begin hands out.
	nbdreq_newgeneration(&track);
	mfstest_assert_uint32_eq(nbdreq_generation(&track),1);
	g = nbdreq_begin(&track);
	mfstest_assert_uint32_eq(g,1);
	nbdreq_end(&track);

	// Under contention every begin must be matched by exactly one end: the
	// count must return to zero with no lost or double decrements. This is the
	// invariant the controller's drain barrier relies on.
	for (i=0 ; i<THREADS ; i++) {
		pthread_create(&th[i],NULL,churn,NULL);
	}
	for (i=0 ; i<THREADS ; i++) {
		pthread_join(th[i],NULL);
	}
	mfstest_assert_uint32_eq(nbdreq_outstanding(&track),0);

	nbdreq_term(&track);

	mfstest_end();
	mfstest_return();
}
