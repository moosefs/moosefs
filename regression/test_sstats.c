/* SPDX-License-Identifier: GPL-2.0-only
 * Real source and locking; replace only clock/sleep/thread scheduling.
 */
#include "config.h"
#include <assert.h>
#include <stdio.h>
#include "portable.h"
#include "clocks.h"
#include "lwthread.h"
static double clock_now=100.0;
static unsigned ticks, limit;
static double test_clock(void) { return clock_now; }
static void test_sleep(uint64_t us);
#define monotonic_seconds test_clock
#define portable_usleep test_sleep
#include "../mfsclient/sustained_stats.c"
#undef portable_usleep
#undef monotonic_seconds
int lwt_minthread_create(pthread_t *th,uint8_t detached,void *(*fn)(void *),void *arg) {
    (void)th; (void)detached; (void)fn; (void)arg; return 0;
}
static void test_sleep(uint64_t us) {
    assert(us == 100000);
    clock_now += us/1000000.0;
    if (++ticks >= limit) term=1;
}
static void run(unsigned n) { ticks=0; limit=n; term=0; sstats_thread(NULL); }
static unsigned count(void) {
    unsigned n=0;
    for (unsigned i=0;i<HASHSIZE;i++) for(inode_stats *p=ishash[i];p;p=p->next) n++;
    return n;
}
int main(void) {
    uint8_t attr[35]={1}, out[35];
    sstats_init();
    for(unsigned i=0;i<HASHSIZE;i++) sstats_set(i,attr,1);
    sstats_set(HASHSIZE,attr,1); /* bucket-zero collision */
    clock_now=158.0;
    assert(sstats_get(0,out,0)==MFS_STATUS_OK);
    assert(out[0]==1);
    run(610); /* two rotations: entries visited before expiry must be revisited */
    unsigned n=count();
    printf("all-bucket expiry after two rotations: retained=%u (expected 0)\n",n);
    if(n!=0) return 1;
    /* Check strict timeout boundary and refresh semantics independently. */
    clock_now=300.0; sstats_set(0,attr,1);
    clock_now=360.0; run(1); assert(ishash[0] != NULL);
    clock_now=360.001; run(1); assert(ishash[0] == NULL);
    clock_now=400.0; sstats_set(HASHSIZE-1,attr,1);
    clock_now=450.0; assert(sstats_get(HASHSIZE-1,out,0)==MFS_STATUS_OK);
    run(310); assert(ishash[HASHSIZE-1] != NULL);
    clock_now=511.0; run(310); assert(count()==0);
    /* Unlink an expired tail without discarding a fresh colliding head. */
    clock_now=600.0; sstats_set(0,attr,1);
    clock_now=650.0; sstats_set(HASHSIZE,attr,1);
    clock_now=661.0; run(1);
    assert(count()==1 && ishash[0]->inode==HASHSIZE);
    clock_now=711.0; run(1); assert(count()==0);
    for(unsigned i=0;i<HASHSIZE;i++) pthread_mutex_destroy(locktab+i);
    free(locktab); free(ishash);
#ifndef HAVE___SYNC_FETCH_AND_OP
    pthread_mutex_destroy(&glock);
#endif
    puts("PASS: all buckets, collisions, wrap, strict boundary, get refresh");
    return 0;
}
