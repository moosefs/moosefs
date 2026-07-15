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

#include "nbdreq.h"
#include "massert.h"

void nbdreq_init(nbdreqtrack *t) {
	zassert(pthread_mutex_init(&(t->lock),NULL));
	t->outstanding = 0;
	t->generation = 0;
}

void nbdreq_term(nbdreqtrack *t) {
	zassert(pthread_mutex_destroy(&(t->lock)));
}

uint32_t nbdreq_begin(nbdreqtrack *t) {
	uint32_t g;
	zassert(pthread_mutex_lock(&(t->lock)));
	t->outstanding++;
	g = t->generation;
	zassert(pthread_mutex_unlock(&(t->lock)));
	return g;
}

void nbdreq_end(nbdreqtrack *t) {
	zassert(pthread_mutex_lock(&(t->lock)));
	massert(t->outstanding>0,"nbd request counter underflow");
	t->outstanding--;
	zassert(pthread_mutex_unlock(&(t->lock)));
}

uint32_t nbdreq_outstanding(nbdreqtrack *t) {
	uint32_t o;
	zassert(pthread_mutex_lock(&(t->lock)));
	o = t->outstanding;
	zassert(pthread_mutex_unlock(&(t->lock)));
	return o;
}

uint32_t nbdreq_generation(nbdreqtrack *t) {
	uint32_t g;
	zassert(pthread_mutex_lock(&(t->lock)));
	g = t->generation;
	zassert(pthread_mutex_unlock(&(t->lock)));
	return g;
}

void nbdreq_newgeneration(nbdreqtrack *t) {
	zassert(pthread_mutex_lock(&(t->lock)));
	t->generation++;
	zassert(pthread_mutex_unlock(&(t->lock)));
}
