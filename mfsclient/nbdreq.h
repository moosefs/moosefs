#ifndef _NBDREQ_H_
#define _NBDREQ_H_

#include <inttypes.h>
#include <pthread.h>

// Per-device tracker for requests handed to the shared worker pool. Lets the
// controller drain in-flight requests before a connection is reused or the
// device is freed, and stamps each request with the connection generation so a
// stale reply is never written to the kernel.
typedef struct nbdreqtrack {
	pthread_mutex_t lock;
	uint32_t outstanding;
	uint32_t generation;
} nbdreqtrack;

void nbdreq_init(nbdreqtrack *t);
void nbdreq_term(nbdreqtrack *t);
uint32_t nbdreq_begin(nbdreqtrack *t);       // outstanding++, returns current generation
void nbdreq_end(nbdreqtrack *t);             // outstanding--
uint32_t nbdreq_outstanding(nbdreqtrack *t);
uint32_t nbdreq_generation(nbdreqtrack *t);
void nbdreq_newgeneration(nbdreqtrack *t);   // generation++, call once outstanding==0

#endif
