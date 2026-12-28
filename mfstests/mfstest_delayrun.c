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

#include <sys/types.h>
#include <sys/select.h>
#include <sys/time.h>
#include <stdlib.h>
#include <pthread.h>

#include "delayrun.h"
#include "portable.h"
#include "clocks.h"

#include "mfstest.h"

/*
 * Checks what delay_run guarantees: functions are executed in the order of their fire times
 * and never before their time. It does not check how soon after that time they are executed -
 * on a loaded machine (e.g. many parallel package builds) the delay thread can get the CPU
 * tens of milliseconds late, so fixed time windows make this test fail randomly.
 *
 * STEP is the distance between fire times. The order can change only if this thread is
 * stalled for more than 2*STEP between two delay_run calls.
 */

#define STEP 200000		/* 200ms */
#define TIMEOUT 10000000	/* 10s - treat as "never executed" */
#define MAXEVENTS 16

typedef struct _event {
	uint32_t value;
	uint64_t notbefore;
} event;

static pthread_mutex_t elock = PTHREAD_MUTEX_INITIALIZER;
static uint32_t order[MAXEVENTS];
static uint32_t executed;
static uint32_t tooearly;

void record_event(void *arg) {
	event *e = (event*)arg;
	uint64_t now = monotonic_useconds();
#ifdef DEBUG
	printf("%.6lf ; event %"PRIu32"\n",monotonic_seconds(),e->value);
#endif
	pthread_mutex_lock(&elock);
	if (now < e->notbefore) {
		tooearly++;
	}
	if (executed < MAXEVENTS) {
		order[executed] = e->value;
	}
	executed++;
	pthread_mutex_unlock(&elock);
}

void schedule_event(event *e,uint32_t value,uint64_t useconds) {
	e->value = value;
	e->notbefore = monotonic_useconds()+useconds;	// delay_run computes its fire time later, so it is >= notbefore
	delay_run(record_event,e,useconds);
}

// waits until at least 'count' events have been executed (or TIMEOUT), returns the number of executed events
uint32_t wait_for_events(uint32_t count) {
	uint64_t st;
	uint32_t e;
	st = monotonic_useconds();
	for (;;) {
		pthread_mutex_lock(&elock);
		e = executed;
		pthread_mutex_unlock(&elock);
		if (e >= count || monotonic_useconds() >= st + TIMEOUT) {
			return e;
		}
		portable_usleep(1000);
	}
}

int main(void) {
	event ev[7];
	uint32_t i;
	mfstest_init();

	mfstest_start(delay_run);

	delay_init();

	// single event
	schedule_event(ev+0,0,STEP);
	mfstest_assert_uint32_eq(wait_for_events(1),1);

	// events added out of order are executed by their fire times: 1, 2, 3
	schedule_event(ev+2,2,3*STEP);
	schedule_event(ev+3,3,5*STEP);
	schedule_event(ev+1,1,STEP);
	mfstest_assert_uint32_eq(wait_for_events(4),4);

	// events added while a later one (6) is already waiting are executed before it: 4, 5, 6
	schedule_event(ev+6,6,6*STEP);
	schedule_event(ev+4,4,STEP);
	mfstest_assert_uint32_eq(wait_for_events(5),5);
	schedule_event(ev+5,5,STEP);
	mfstest_assert_uint32_eq(wait_for_events(7),7);

	for (i=0 ; i<7 ; i++) {
		mfstest_assert_uint32_eq(order[i],i);
	}
	mfstest_assert_uint32_eq(tooearly,0);

	delay_term();

	mfstest_end();
	mfstest_return();
}
