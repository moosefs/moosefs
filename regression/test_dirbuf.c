/* SPDX-License-Identifier: GPL-2.0-only
 * Compile the real implementation, not a copied lifecycle excerpt.
 */
#include <stdlib.h>
#include <assert.h>
#include <stdio.h>
static void *tracked[4096];
static unsigned live, allocations, frees;
static void *group_alloc(size_t size) {
    void *p = malloc(size);
    assert(p && live < 4096);
    tracked[live++] = p; allocations++;
    return p;
}
static void observed_free(void *p) {
    for (unsigned i=0; i<live; i++) {
        if (tracked[i] == p) { tracked[i]=tracked[--live]; frees++; break; }
    }
    free(p);
}
#define free observed_free
#include "../mfsclient/mfs_fuse.c"
#undef free
void dcache_release(void *p) { assert(p == NULL); }
int main(void) {
    /* Rewind must retain credentials; release must drop ownership before reuse.
     * The same release function handles a cancelled fuse_reply_open. */
    for (unsigned n=0; n<1000; n++) {
        uint32_t id=dirbuf_new();
        dirbuf *d=dirbuf_get(id);
        assert(d && id == 1);
        d->gidcnt=n%8+1;
        d->gidtab=group_alloc(d->gidcnt*sizeof(uint32_t));
        for (unsigned j=0;j<d->gidcnt;j++) d->gidtab[j]=100+j;
        void *credentials=d->gidtab;
        pthread_mutex_lock(&d->lock);
        dirbuf_cleardata(d);
        assert(d->gidtab == credentials && d->gidtab[d->gidcnt-1] == 99+d->gidcnt);
        pthread_mutex_unlock(&d->lock);
        dirbuf_release(id);
    }
    printf("reuse: allocations=%u frees=%u retained=%u\n",allocations,frees,live);
    if (live) return 1;
    /* Empty/sustained/default-permissions handles and shutdown with open handles. */
    uint32_t empty=dirbuf_new();
    assert(dirbuf_get(empty)->gidtab == NULL && dirbuf_get(empty)->gidcnt == 0);
    dirbuf_release(empty);
    for (unsigned n=0;n<64;n++) {
        dirbuf *d=dirbuf_get(dirbuf_new());
        d->gidcnt=2; d->gidtab=group_alloc(2*sizeof(uint32_t));
    }
    dirbuf_freeall();
    dirbuf_freeall();
    printf("shutdown: allocations=%u frees=%u retained=%u\n",allocations,frees,live);
    return live != 0;
}
