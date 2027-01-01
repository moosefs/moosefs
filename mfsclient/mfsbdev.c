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

#ifdef HAVE_CONFIG_H
#include "config.h"
#endif

#include <stdio.h>
#include <stdlib.h>
#include <stddef.h>
#include <string.h>
#include <unistd.h>
#include <netinet/in.h>
#include <sys/socket.h>
#include <sys/types.h>
#include <sys/wait.h>
#include <sys/stat.h>
#include <sys/sysmacros.h>
#include <sys/ioctl.h>
#include <sys/file.h>
#include <fcntl.h>
#include <signal.h>
#include <errno.h>
#include <inttypes.h>
#include <pthread.h>

#ifdef HAVE_LINUX_NBD_H
#include <linux/nbd.h>
#else
#define NBD_REQUEST_MAGIC 0x25609513
#define NBD_REPLY_MAGIC 0x67446698
enum {
	NBD_CMD_READ = 0,
	NBD_CMD_WRITE = 1,
	NBD_CMD_DISC = 2,
	NBD_CMD_FLUSH = 3,
	NBD_CMD_TRIM = 4
};
// NBD_CMD_* are enum constants (in linux/nbd.h too), so their presence can't be tested
// with '#ifdef' - configure checks them (AC_CHECK_DECLS) and sets HAVE_DECL_NBD_CMD_*;
// here we have our own definitions, so mark them as available
#undef HAVE_DECL_NBD_CMD_FLUSH
#define HAVE_DECL_NBD_CMD_FLUSH 1
#undef HAVE_DECL_NBD_CMD_TRIM
#define HAVE_DECL_NBD_CMD_TRIM 1
#define NBD_SET_SOCK    _IO( 0xab, 0 )
#define NBD_SET_BLKSIZE _IO( 0xab, 1 )
#define NBD_SET_SIZE    _IO( 0xab, 2 )
#define NBD_DO_IT       _IO( 0xab, 3 )
#define NBD_CLEAR_SOCK  _IO( 0xab, 4 )
#define NBD_CLEAR_QUE   _IO( 0xab, 5 )
#define NBD_PRINT_DEBUG _IO( 0xab, 6 )
#define NBD_SET_SIZE_BLOCKS     _IO( 0xab, 7 )
#define NBD_DISCONNECT  _IO( 0xab, 8 )
#define NBD_SET_TIMEOUT _IO( 0xab, 9 )
#define NBD_SET_FLAGS   _IO( 0xab, 10)
#define NBD_FLAG_SEND_FLUSH (1 << 2)
#endif

#ifdef HAVE_LINUX_FS_H
#include <linux/fs.h>
#else
#define BLKGETSIZE64 _IOR(0x12,114,size_t)
#endif

#include "mfsio.h"
#include "lwthread.h"
#include "datapack.h"
#include "portable.h"
#include "squeue.h"
#include "workers.h"
#include "strerr.h"
#include "massert.h"
#include "sizestr.h"
#include "sockets.h"
#include "processname.h"
// #include "idstr.h"

#define READ_TOMS 1000
#define WRITE_TOMS 1000

enum {
	MFSNBD_NOP,
	MFSNBD_STOP,
	MFSNBD_ADD,
	MFSNBD_REMOVE,
	MFSNBD_LIST,
	MFSNBD_RESIZE
};

enum {
	MFSNBD_OK,
	MFSNBD_ERROR
};

#define NBD_LINK_PREFIX "/dev/mfs/"
#define NBD_LINK_PREFIX_LENG 9

#define NBD_ERR_SIZE 200

// pending client connections on the control socket - clients connect non-blocking, so when
// the queue is full connect() fails immediately with EAGAIN (seen with >7 parallel "map")
#define NBD_LISTEN_BACKLOG 64

static int NbdTimeout = 1800;

/*

NAME:
	leng:8 data:8*leng
PATH:
	leng:16 data:8*leng

MFSNBD_STOP:
-> -
<- status:8

MFSNBD_ADD:
-> mfspath:PATH device:NAME linkname:NAME size:64
<- status:8 answer:NAME

MFSNBD_REMOVE:
-> mfspath:PATH device:NAME linkname:NAME
<- status:8 answer:NAME

MFSNBD_LIST:
-> -
<- devices:8 devices * [ mfspath:PATH device:NAME linkname:NAME size:64 blocksize:32 flags:32 ] devices * [ inode:64 ]
   (inodes come after all device records, so older clients ignore them; older daemons don't send them)

MFSNBD_RESIZE:
-> mfspath:PATH device:NAME linkname:NAME size:64
<- status:8

*/

#define FLAG_READONLY 1
#define FLAG_IGNORELOCK 2

typedef struct nbdcommon {
	char *linkname;
	char *nbddevice;
	char *mfsfile;
	uint64_t fsize;
	uint32_t bsize;
	uint32_t flags;
	int sp[2];
	int mfsfd;
	uint64_t inode; // inode of the file opened as mfsfd (may differ from the one at mfsfile path if the file was replaced)
	int nbdfd; // -1 while the controller thread is reconnecting
	int lockfd; // flock-ed lock file reserving the nbd device for this mapping (see nbd_lock_device)
	pthread_mutex_t nbdfd_lock; // guards close/reopen of nbdfd (controller) against ioctls on it from the main thread (unmap/resize)
	pthread_t ctrl_thread;
	int active;
	void *aqueue; // per bdev answer queues
	uint32_t inflight; // worker jobs submitted for this device but not yet completed by a worker
	pthread_mutex_t inflight_lock;
	pthread_cond_t inflight_cond;
} nbdcommon;

typedef struct nbdrequest {
	nbdcommon *nbdcp;
	uint8_t handle[8];
	uint64_t offset;
	uint32_t length;
	uint16_t cmd;
	uint16_t cmdflags;
	uint32_t status;
	uint8_t data[1];
} nbdrequest;

typedef struct _bdlist {
	nbdcommon *nbdcp;
	struct _bdlist *next;
} bdlist;

static void *workers_set;

static bdlist *bdhead;

static mfscfg *mcfg;

// libmfsio 4.x compatibility: 4.x has only mfs_set_defaults() on a caller-provided structure,
// 5.x has mfs_make_cfg()/mfs_free_cfg(). Local equivalents keep the rest of this file identical
// to the 5.x version (makes future syncing easier).
static mfscfg mcfg_storage;

static mfscfg* mfs_make_cfg(void) {
	mfs_set_defaults(&mcfg_storage);
	return &mcfg_storage;
}

static void mfs_free_cfg(mfscfg *cfg) {
	if (cfg->masterhost!=NULL) {
		free(cfg->masterhost);
	}
	if (cfg->masterport!=NULL) {
		free(cfg->masterport);
	}
	if (cfg->masterpath!=NULL) {
		free(cfg->masterpath);
	}
	if (cfg->masterbind!=NULL) {
		free(cfg->masterbind);
	}
	if (cfg->masterpassword!=NULL) {
		free(cfg->masterpassword);
	}
	if (cfg->mastermd5pass!=NULL) {
		free(cfg->mastermd5pass);
	}
	if (cfg->mountpoint!=NULL) {
		free(cfg->mountpoint);
	}
	if (cfg->preferedlabels!=NULL) {
		free(cfg->preferedlabels);
	}
	if (cfg->logident!=NULL) {
		free(cfg->logident);
	}
	memset(cfg,0,sizeof(mfscfg));
}

#ifdef NBD_DEBUG
static const char* nbd_cmd_str(uint32_t cmd) {
	switch (cmd) {
		case NBD_CMD_READ:
			return "READ";
		case NBD_CMD_WRITE:
			return "WRITE";
		case NBD_CMD_DISC:
			return "DISC";
#if HAVE_DECL_NBD_CMD_FLUSH
		case NBD_CMD_FLUSH:
			return "FLUSH";
#endif
#if HAVE_DECL_NBD_CMD_TRIM
		case NBD_CMD_TRIM:
			return "TRIM";
#endif
	}
	return "???";
}
#endif

int32_t writeall(int sock,uint8_t *buff,uint32_t leng) {
	uint32_t bsent;
	int res;
	bsent = 0;
	while (bsent<leng) {
		res = write(sock,buff+bsent,leng-bsent);
		if (res<0) {
			return -1;
		}
		bsent += res;
	}
	return bsent;
}

int32_t readall(int sock,uint8_t *buf,uint32_t leng) {
	uint32_t brecv;
	int res;
	brecv = 0;
	while (brecv<leng) {
		res = read(sock,buf+brecv,leng-brecv);
		if (res<=0) {
			return -1;
		}
		brecv += res;
	}
	return brecv;
}

int32_t skipall(int sock,uint32_t leng) {
	static uint8_t skipbuff[16384];
	uint32_t brecv;
	int res;
	brecv = 0;
	while (brecv<leng) {
		if (leng-brecv>16384) {
			res = read(sock,skipbuff,16384);
		} else {
			res = read(sock,skipbuff,leng-brecv);
		}
		if (res<=0) {
			return -1;
		}
		brecv += res;
	}
	return brecv;
}

void nbd_worker_fn(void *data,uint32_t workerscnt) {
	nbdrequest *r = (nbdrequest*)data;
	nbdcommon *nbdcp = r->nbdcp;

//	mfs_log(MFSLOG_SYSLOG,MFSLOG_DEBUG,"worker function for %s got request (cmd:%s)",nbdcp->nbddevice,nbd_cmd_str(r->cmd));
	(void)workerscnt;
	switch (r->cmd) {
		case NBD_CMD_READ:
			if (r->offset + r->length > nbdcp->fsize) {
				r->status = EOVERFLOW;
			} else {
				if (mfs_pread(nbdcp->mfsfd,r->data,r->length,r->offset)<0) {
					r->status = errno;
				} else {
					r->status = 0;
				}
			}
			break;
		case NBD_CMD_WRITE:
			if (nbdcp->flags & FLAG_READONLY) {
				r->status = EROFS;
			} else if (r->offset + r->length > nbdcp->fsize) {
				r->status = EOVERFLOW;
			} else {
				if (mfs_pwrite(nbdcp->mfsfd,r->data,r->length,r->offset)<0) {
					r->status = errno;
				} else {
					r->status = 0;
				}
			}
			break;
		case NBD_CMD_DISC:
			mfs_fsync(nbdcp->mfsfd);
			r->status = 0;
			break;
#if HAVE_DECL_NBD_CMD_FLUSH
		case NBD_CMD_FLUSH:
			if (nbdcp->flags & FLAG_READONLY) {
				r->status = EROFS;
			} else if (mfs_fsync(nbdcp->mfsfd)<0) {
				r->status = errno;
			} else {
				r->status = 0;
			}
			break;
#endif
		default:
			// ignore other commands
			r->status = 0;
	}
//	mfs_log(MFSLOG_SYSLOG,MFSLOG_DEBUG,"worker function for %s enqueue status %u (cmd:%s)",nbdcp->nbddevice,r->status,nbd_cmd_str(r->cmd));
	squeue_put(nbdcp->aqueue,r);
	// job is done - after squeue_put the worker no longer touches 'nbdcp';
	// releasing the last in-flight job unblocks a device teardown waiting in nbd_stop().
	// 'nbdcp' is guaranteed to be still alive here because teardown won't free it
	// (or the answer queue / mfs fd) until 'inflight' drops to zero.
	zassert(pthread_mutex_lock(&(nbdcp->inflight_lock)));
	nbdcp->inflight--;
	if (nbdcp->inflight==0) {
		zassert(pthread_cond_signal(&(nbdcp->inflight_cond)));
	}
	zassert(pthread_mutex_unlock(&(nbdcp->inflight_lock)));
}

void* receive_thread(void *arg) {
	uint8_t commbuff[28];
	const uint8_t *rptr;
	const uint8_t *handleptr;
	uint8_t *wptr;
	uint32_t bytesread;
	uint32_t magic;
	uint16_t cmdflags;
	uint32_t cmd;
	uint64_t offset;
	uint32_t length;
	int res;
	nbdrequest *r;
	nbdcommon *nbdcp = (nbdcommon*)arg;

//	mfs_log(MFSLOG_SYSLOG,MFSLOG_DEBUG,"receive thread for %s started",nbdcp->nbddevice);
	bytesread = 0;
	for (;;) {
		res = read(nbdcp->sp[0],commbuff+bytesread,28-bytesread);
		if (res<=0) {
			// disconnect - simulate NBD_CMD_DISC
			wptr = commbuff;
			put32bit(&wptr,NBD_REQUEST_MAGIC);
			put32bit(&wptr,NBD_CMD_DISC);
			memset(wptr,0,20);
			bytesread = 28;
		} else {
			bytesread += res;
		}
		if (bytesread<28) {
			continue;
		}
		bytesread = 0;
		rptr = commbuff;
		magic = get32bit(&rptr);
		cmdflags = get16bit(&rptr);
		cmd = get16bit(&rptr);
		handleptr = rptr;
		rptr += 8; // skip handle
		offset = get64bit(&rptr);
		length = get32bit(&rptr);
		if (magic!=NBD_REQUEST_MAGIC) { // desync - simulate NBD_CMD_DISC
			cmd = NBD_CMD_DISC;
		}
//		mfs_log(MFSLOG_SYSLOG,MFSLOG_DEBUG,"receive thread for %s got request (cmd:%s)",nbdcp->nbddevice,nbd_cmd_str(cmd));
		if (cmd==NBD_CMD_WRITE || cmd==NBD_CMD_READ) {
			r = (nbdrequest*)malloc(offsetof(nbdrequest,data)+length);
		} else {
			// r = (nbdrequest*)malloc(offsetof(nbdrequest,data)); <- this is how this line should look like, but compilers "know" better than programmers how to create good code nowadays
			r = (nbdrequest*)malloc(sizeof(nbdrequest)); // seriously - dynamic field in data structure is too hard to grasp for you (compiler makers) ???
		}
		passert(r);
		r->nbdcp = nbdcp;
		memcpy(r->handle,handleptr,8);
		r->offset = offset;
		r->length = length;
		r->cmd = cmd;
		r->cmdflags = cmdflags;
		if (cmd==NBD_CMD_WRITE) {
			if (readall(nbdcp->sp[0],r->data,length)<0) {
				// channel broke while reading the write payload - don't submit a job
				// with incomplete/garbage data; behave as a disconnect instead
				cmd = NBD_CMD_DISC;
				r->cmd = cmd;
			}
		}
//		nbd_worker_fn(r,0);
		// account for the job before it is handed to the (shared) worker pool, so a
		// worker can never decrement 'inflight' before it has been counted here
		zassert(pthread_mutex_lock(&(nbdcp->inflight_lock)));
		nbdcp->inflight++;
		zassert(pthread_mutex_unlock(&(nbdcp->inflight_lock)));
		if (cmd==NBD_CMD_DISC) {
			// Half-close our end of the socketpair BEFORE queuing the DISC job. Two effects:
			// (1) the kernel's recv on sp[1] sees EOF, so ioctl(NBD_DO_IT) in the controller
			//     returns (replaces the old escape mechanism of replying to DISC);
			// (2) the (pointless) DISC reply that send_thread will write then lands on a dead
			//     socket and never reaches the kernel, so the cosmetic "Unexpected reply (0)"
			//     is gone. Doing this BEFORE workers_newjob is essential: if we shut down
			//     AFTER queuing, a fast worker (mfs_fsync returning immediately) can let
			//     send_thread write the reply first and the kernel still logs it occasionally.
			// Harmless if sp[0] is already dead (fabricated DISC) - shutdown() just errors.
			shutdown(nbdcp->sp[0],SHUT_RDWR);
		}
		workers_newjob(workers_set,r);
		if (cmd==NBD_CMD_DISC) {
			mfs_log(MFSLOG_SYSLOG,MFSLOG_INFO,"receive thread for %s ending (cmd:DISC)",nbdcp->nbddevice);
			return NULL;
		}
	}
}

void* send_thread(void *arg) {
	uint8_t commbuff[16];
	uint8_t *wptr;
	nbdrequest *r;
	void *data;
	nbdcommon *nbdcp = (nbdcommon*)arg;

//	mfs_log(MFSLOG_SYSLOG,MFSLOG_DEBUG,"send thread for %s started",nbdcp->nbddevice);
	wptr = commbuff;
	put32bit(&wptr,NBD_REPLY_MAGIC);
	for (;;) {
		squeue_get(nbdcp->aqueue,&data);
		if (data==NULL) {
			mfs_log(MFSLOG_SYSLOG,MFSLOG_WARNING,"send thread for %s ending (data==NULL)",nbdcp->nbddevice);
			return NULL;
		}
		r = (nbdrequest*)data;
//		mfs_log(MFSLOG_SYSLOG,MFSLOG_DEBUG,"send thread for %s got status %u for request (cmd:%s)",nbdcp->nbddevice,r->status,nbd_cmd_str(r->cmd));
		wptr = commbuff+4;
		put32bit(&wptr,r->status);
		memcpy(wptr,r->handle,8);
		// NOTE: we intentionally send a reply even for NBD_CMD_DISC. Per the NBD protocol
		// DISC expects no reply (and the kernel logs a cosmetic "Unexpected reply (0) ..."),
		// but in this teardown design that reply is load-bearing: it is what makes the
		// kernel's recv loop error out so ioctl(NBD_DO_IT) in nbd_controller_thread returns.
		// Dropping it deadlocks unmap (NBD_DO_IT never returns -> pthread_join(ctrl) hangs ->
		// the whole daemon control loop wedges). Removing it safely would require restructuring
		// teardown to close the socket / break NBD_DO_IT another way (cf. upstream PR #754).
		writeall(nbdcp->sp[0],commbuff,16);
		if (r->cmd==NBD_CMD_READ && r->status==0) {
			writeall(nbdcp->sp[0],r->data,r->length);
		}
		if (r->cmd==NBD_CMD_DISC) {
			mfs_log(MFSLOG_SYSLOG,MFSLOG_INFO,"send thread for %s ending (cmd:DISC)",nbdcp->nbddevice);
			free(r);
			return NULL;
		}
		free(r);
	}
}

int nbd_open_device(nbdcommon *nbdcp,char errmsg[NBD_ERR_SIZE]) {
	uint64_t size;
	int err;

#define nbd_opendev_err_msg(format, ...) {\
	mfs_log(MFSLOG_SYSLOG,MFSLOG_ERR,(format), __VA_ARGS__); \
	if (errmsg!=NULL) { \
		snprintf(errmsg,NBD_ERR_SIZE,(format), __VA_ARGS__); \
	} \
}

	nbdcp->nbdfd = open(nbdcp->nbddevice,O_RDWR);
	if (nbdcp->nbdfd<0) {
		nbd_opendev_err_msg("error opening %s: %s",nbdcp->nbddevice,strerror(errno));
		return -1;
	}

#ifdef IOCTL_INTOP
	err = ioctl(nbdcp->nbdfd,(int)BLKGETSIZE64,&size);
#else
	err = ioctl(nbdcp->nbdfd,BLKGETSIZE64,&size);
#endif
	if (err<0) {
		nbd_opendev_err_msg("can't obtain size of block device (%s): %s",nbdcp->nbddevice,strerror(errno));
		close(nbdcp->nbdfd);
		return -1;
	}
	if (size>0) {
		nbd_opendev_err_msg("it seems that block device (%s) is already mapped",nbdcp->nbddevice);
		close(nbdcp->nbdfd);
		return -1;
	}

	err = ioctl(nbdcp->nbdfd, NBD_SET_BLKSIZE, nbdcp->bsize);
	if (err<0) {
		nbd_opendev_err_msg("error setting block device block size (%s): %s",nbdcp->nbddevice,strerror(errno));
		close(nbdcp->nbdfd);
		return -1;
	}

	err = ioctl(nbdcp->nbdfd, NBD_SET_SIZE_BLOCKS, nbdcp->fsize / nbdcp->bsize);
	if (err<0) {
		nbd_opendev_err_msg("error setting block device number of blocks (%s): %s",nbdcp->nbddevice,strerror(errno));
		close(nbdcp->nbdfd);
		return -1;
	}

	err = ioctl(nbdcp->nbdfd, NBD_CLEAR_SOCK);
	if (err<0) {
		nbd_opendev_err_msg("error clearing socket for NBD device (%s): %s",nbdcp->nbddevice,strerror(errno));
		close(nbdcp->nbdfd);
		return -1;
	}

	err = ioctl(nbdcp->nbdfd, NBD_SET_TIMEOUT, NbdTimeout);
	if (err<0) {
		mfs_log(MFSLOG_SYSLOG,MFSLOG_WARNING,"error setting timeout for NBD device (%s): %s",nbdcp->nbddevice,strerror(errno));
	}

	err = socketpair(AF_UNIX, SOCK_STREAM, 0, nbdcp->sp);

	if (err<0) {
		nbd_opendev_err_msg("can't create socket pair: %s",strerror(errno));
		close(nbdcp->nbdfd);
		return -1;
	}

	err = ioctl(nbdcp->nbdfd, NBD_SET_SOCK, nbdcp->sp[1]);

	if (err<0) {
		nbd_opendev_err_msg("can't connect socket pair to nbd (%s): %s",nbdcp->nbddevice,strerror(errno));
		close(nbdcp->nbdfd);
		close(nbdcp->sp[0]);
		close(nbdcp->sp[1]);
		return -1;
	}

// advertise flush only if we can handle NBD_CMD_FLUSH
#if defined NBD_SET_FLAGS && defined NBD_FLAG_SEND_FLUSH && HAVE_DECL_NBD_CMD_FLUSH
	err = ioctl(nbdcp->nbdfd, NBD_SET_FLAGS, NBD_FLAG_SEND_FLUSH);

	if (err<0) {
		nbd_opendev_err_msg("can't set SEND_FLUSH flag in nbd (%s): %s",nbdcp->nbddevice,strerror(errno));
		close(nbdcp->nbdfd);
		close(nbdcp->sp[0]);
		close(nbdcp->sp[1]);
		return -1;
	}
#endif

	return 0;
}

// wait until every worker job that still references this device has finished.
// Must be called only when receive_thread is not running (so 'inflight' can only
// decrease), otherwise it may wait forever / miss newly submitted jobs.
static void nbd_wait_inflight(nbdcommon *nbdcp) {
	zassert(pthread_mutex_lock(&(nbdcp->inflight_lock)));
	while (nbdcp->inflight>0) {
		zassert(pthread_cond_wait(&(nbdcp->inflight_cond),&(nbdcp->inflight_lock)));
	}
	zassert(pthread_mutex_unlock(&(nbdcp->inflight_lock)));
}

// drop (free) any answers still sitting in the queue. Must be called only when
// send_thread is not running and after nbd_wait_inflight(), so the queue is stable.
static void nbd_flush_answers(nbdcommon *nbdcp) {
	void *data;
	while (squeue_tryget(nbdcp->aqueue,&data)==0) {
		free(data);
	}
}

void* nbd_controller_thread(void *arg) {
	nbdcommon *nbdcp = ((nbdcommon*)(arg));
	pthread_t recv_th;
	pthread_t send_th;
	uint8_t thflags;

	thflags = 0;

	while (nbdcp->active) {
		// run send thread
		while (nbdcp->active) {
			if (lwt_minthread_create(&send_th,0,send_thread,nbdcp)<0) {
				sleep(1);
			} else {
				thflags |= 1;
				break;
			}
		}
		// run receive thread - always when send thread is running, even if we are being stopped:
		// send thread ends only after receive thread (via simulated DISC) feeds it the last answer,
		// without receive thread pthread_join(send_th) below would hang forever
		while (thflags&1) {
			if (lwt_minthread_create(&recv_th,0,receive_thread,nbdcp)<0) {
				sleep(1);
			} else {
				thflags |= 2;
				break;
			}
		}
		// start working loop
		if (nbdcp->active) {
			ioctl(nbdcp->nbdfd, NBD_DO_IT); // this will wait
			if (nbdcp->active) {
				mfs_log(MFSLOG_SYSLOG,MFSLOG_INFO,"controller thread for %s: disconnected",nbdcp->nbddevice);
			}
		}

		ioctl(nbdcp->nbdfd, NBD_CLEAR_QUE);
		// Wake any receive/send thread still blocked on the socketpair so the joins below
		// can't hang. We used to call ioctl(NBD_DISCONNECT) here "just in case", but at this
		// point NBD_DO_IT has already returned (device already disconnected), so that ioctl
		// always failed and made the kernel log a cosmetic "Send disconnect failed -32"
		// (EPIPE). shutdown() does the same wake-up (a plain close() does NOT unblock a
		// thread sitting in read()) without invoking the kernel's disconnect path, so the
		// log line is gone. Harmless if the socket is already shut down / threads already exited.
		shutdown(nbdcp->sp[0], SHUT_RDWR);
		ioctl(nbdcp->nbdfd, NBD_CLEAR_SOCK);

		if (thflags&2) {
			pthread_join(recv_th,NULL);
		}
		if (thflags&1) {
			pthread_join(send_th,NULL);
		}
		thflags = 0;
		// close the socketpair only after both threads are gone - send thread still writes the
		// DISC reply to sp[0]; closing earlier lets that write hit a reused descriptor number
		// (e.g. a master/chunkserver connection or the control socket)
		close(nbdcp->sp[0]);
		close(nbdcp->sp[1]);
		zassert(pthread_mutex_lock(&(nbdcp->nbdfd_lock)));
		close(nbdcp->nbdfd);
		nbdcp->nbdfd = -1;
		zassert(pthread_mutex_unlock(&(nbdcp->nbdfd_lock)));

		// This connection's receive/send threads are gone, but the shared worker pool
		// may still be processing requests that were submitted for it. Wait for them to
		// finish before reusing the answer queue / opening a new socket, then discard any
		// answers left over from the dropped connection - otherwise, on reconnect, stale
		// replies (carrying handles the freshly reconnected kernel never issued) would be
		// written to the new socket and desynchronize/hang the nbd device in the kernel.
		nbd_wait_inflight(nbdcp);
		nbd_flush_answers(nbdcp);

		// reopen under nbdfd_lock, so the main thread never sees a half-opened / already closed
		// descriptor (nbd_open_device closes nbdfd on its error paths)
		zassert(pthread_mutex_lock(&(nbdcp->nbdfd_lock)));
		while (nbdcp->active) {
			if (nbd_open_device(nbdcp,NULL)<0) {
				nbdcp->nbdfd = -1;
				zassert(pthread_mutex_unlock(&(nbdcp->nbdfd_lock)));
				sleep(1);
				zassert(pthread_mutex_lock(&(nbdcp->nbdfd_lock)));
			} else {
				thflags |= 4;
				break;
			}
		}
		zassert(pthread_mutex_unlock(&(nbdcp->nbdfd_lock)));
	}

	if (thflags&4) {
		ioctl(nbdcp->nbdfd, NBD_CLEAR_QUE);
		ioctl(nbdcp->nbdfd, NBD_CLEAR_SOCK);
		close(nbdcp->sp[0]);
		close(nbdcp->sp[1]);
		zassert(pthread_mutex_lock(&(nbdcp->nbdfd_lock)));
		close(nbdcp->nbdfd);
		nbdcp->nbdfd = -1;
		zassert(pthread_mutex_unlock(&(nbdcp->nbdfd_lock)));
	}
	return NULL;
}

static uint8_t term;

void termhandle(int signo) {
	term = 1;
	(void)signo;
}

void set_signals(void) {
	struct sigaction sa;

#ifdef SA_RESTART
	sa.sa_flags = SA_RESTART;
#else
	sa.sa_flags = 0;
#endif
	sigemptyset(&sa.sa_mask);
	sa.sa_handler = termhandle;
	sigaction(SIGTERM,&sa,(struct sigaction *)0);
	sigaction(SIGINT,&sa,(struct sigaction *)0);
	sa.sa_handler = SIG_IGN;
	sigaction(SIGPIPE,&sa,(struct sigaction *)0);
}

void make_daemon(void) {
	int f;
	int pipefd[2];

	fflush(stdout);
	fflush(stderr);

	if (pipe(pipefd)<0) {
		mfs_log(MFSLOG_SYSLOG_STDERR,MFSLOG_ERR,"daemonize, pipe error: %s",strerror(errno));
		exit(1);
	}

	f = fork();
	if (f<0) {
		mfs_log(MFSLOG_SYSLOG_STDERR,MFSLOG_ERR,"daemonize, first fork error: %s",strerror(errno));
		exit(1);
	}
	if (f>0) {
		int status;
		char buf;
		close(pipefd[1]); // close unused write end
		while (read(pipefd[0], &buf, 1) > 0) {
			status = write(STDOUT_FILENO, &buf, 1); // ignore status
		}
		waitpid(f,&status,0);
		exit(0);
	}
	if (chdir("/")<0) {
		mfs_log(MFSLOG_SYSLOG_STDERR,MFSLOG_WARNING,"can't change working directory to '/': %s",strerror(errno));
	}
	setsid();
	setpgid(0,getpid());
	f = fork();
	if (f<0) {
		mfs_log(MFSLOG_SYSLOG_STDERR,MFSLOG_ERR,"daemonize, second fork error: %s",strerror(errno));
		exit(1);
	}
	if (f>0) {
		close(pipefd[0]);
		close(pipefd[1]);
		exit(0);
	}

	set_signals();
	close(pipefd[0]);

	f = open("/dev/null", O_RDWR, 0);
	massert(f>=0,"cannot open /dev/null");
	close(STDIN_FILENO);
	sassert(dup(f)==STDIN_FILENO);
	close(STDOUT_FILENO);
	sassert(dup(f)==STDOUT_FILENO);
	close(STDERR_FILENO);
	sassert(dup(pipefd[1])==STDERR_FILENO);
	close(f);
	close(pipefd[1]);
}

static inline char charconv(char c) {
	if ((c>='0' && c<='9') || (c>='A' && c<='Z') || (c>='a' && c<='z') || (c=='.') || (c=='-')) {
		return c;
	} else {
		return '_';
	}
}

char* linkname_generate(char *linkname,const char *masterhost,const char *masterport,const char *filename) {
	uint32_t mhl,mpl,fnl,l,i;
	char *ln;

	if (linkname!=NULL) {
		fnl = strlen(linkname);

		ln = malloc(fnl+NBD_LINK_PREFIX_LENG+1);
		passert(ln);

		memcpy(ln,NBD_LINK_PREFIX,NBD_LINK_PREFIX_LENG);
		l = 9;
		for (i=0 ; i<fnl ; i++) {
			ln[l++] = charconv(linkname[i]);
		}
		free(linkname);
	} else {
		mhl = strlen(masterhost);
		mpl = strlen(masterport);
		fnl = strlen(filename);

		ln = malloc(mhl+mpl+fnl+3+1+NBD_LINK_PREFIX_LENG);
		passert(ln);

		memcpy(ln,NBD_LINK_PREFIX,NBD_LINK_PREFIX_LENG);
		l=9;
		for (i=0 ; i<mhl ; i++) {
			ln[l++] = charconv(masterhost[i]);
		}
		ln[l++] = '_';
		for (i=0 ; i<mpl ; i++) {
			ln[l++] = charconv(masterport[i]);
		}
		ln[l++] = '_';
		for (i=0 ; i<fnl ; i++) {
			ln[l++] = charconv(filename[i]);
		}
	}
	ln[l++] = '\0';
	if (l>256+NBD_LINK_PREFIX_LENG) { // we don't want names longer than 255 chars
		ln[256+NBD_LINK_PREFIX_LENG]='\0';
	}
	return ln;
}

// Returns 1 if the given nbd device is already used by one of our mappings.
// Kernel reports a non-zero size (BLKGETSIZE64) only after NBD_DO_IT has been
// called in the controller thread, so a device that has just been mapped may
// still look "free" to the kernel - our own list is the authoritative source.
// bdhead is modified only by the main thread (requests are handled serially),
// so no locking is needed here.
static int nbd_device_in_use(const char *devname) {
	bdlist *bdl;
	struct stat st1,st2;
	int st1ok;

	st1ok = (stat(devname,&st1)==0 && S_ISBLK(st1.st_mode));
	for (bdl=bdhead ; bdl!=NULL ; bdl=bdl->next) {
		if (bdl->nbdcp->nbddevice==NULL) {
			continue;
		}
		if (strcmp(bdl->nbdcp->nbddevice,devname)==0) {
			return 1;
		}
		// the same device may be given by a different path (e.g. a symlink)
		if (st1ok && stat(bdl->nbdcp->nbddevice,&st2)==0 && S_ISBLK(st2.st_mode) && st1.st_rdev==st2.st_rdev) {
			return 1;
		}
	}
	return 0;
}

// Reservation of nbd devices between independent mfsbdev daemons on one machine (e.g. one daemon
// per MooseFS instance). bdhead (nbd_device_in_use) only covers our own mappings, and the kernel
// reports size 0 both before NBD_DO_IT and while a mapping reconnects, so another daemon could
// grab such a device. Each mapping therefore holds flock(LOCK_EX) on a lock file named after the
// device number for its whole life (including reconnects).
// - the block device itself is never locked or kept open: LOCK_EX on a block device tells udev
//   to skip its events, and an open descriptor prevents the kernel from resetting the device
//   after disconnect (reconnect would then fail)
// - lock files are never removed - otherwise two daemons could hold locks on different inodes
//   of "the same" file
// - the kernel drops flock locks when the process dies, so there are no stale reservations
// - lock files live in NBD_LINK_PREFIX (/dev/mfs) as hidden files: it is shared by all daemons
//   (fixed path), exists on every udev system incl. very old ones (no /run there), and /dev is
//   in memory, so the files disappear on reboot

// returns lock fd (>=0) or -1 with errno set: EWOULDBLOCK means the device is reserved by another
// mapping (another daemon, or another mapping of ours); lockname (if not NULL) gets the lock file path
static int nbd_lock_device(const char *device,char *lockname,uint32_t lnsize) {
	char lname[64];
	struct stat st;
	int fd,err,oflags;

	if (stat(device,&st)<0) {
		return -1;
	}
	if (!S_ISBLK(st.st_mode)) {
		errno = ENOTBLK;
		return -1;
	}
	snprintf(lname,sizeof(lname),NBD_LINK_PREFIX ".lock-nbd-%u:%u",(unsigned)major(st.st_rdev),(unsigned)minor(st.st_rdev));
	lname[sizeof(lname)-1] = 0;
	if (lockname!=NULL && lnsize>0) {
		snprintf(lockname,lnsize,"%s",lname);
		lockname[lnsize-1] = 0;
	}
	if (mkdir(NBD_LINK_PREFIX,0777)<0 && errno!=EEXIST) {
		return -1;
	}
	oflags = O_RDWR|O_CREAT;
#ifdef O_CLOEXEC
	oflags |= O_CLOEXEC; // never let forked children (partition reread) inherit the reservation
#endif
#ifdef O_NOFOLLOW
	oflags |= O_NOFOLLOW;
#endif
	fd = open(lname,oflags,0600);
	if (fd<0) {
		return -1;
	}
#ifndef O_CLOEXEC
	fcntl(fd,F_SETFD,FD_CLOEXEC);
#endif
	if (flock(fd,LOCK_EX|LOCK_NB)<0) {
		err = errno;
		close(fd);
		errno = (err==EAGAIN)?EWOULDBLOCK:err;
		return -1;
	}
	return fd;
}

// device is connected according to the kernel (sysfs 'pid' exists while NBD_DO_IT runs) -
// catches devices used by other nbd tools (nbd-client, qemu-nbd); missing sysfs = no information
static int nbd_sysfs_connected(const char *device) {
	struct stat st;
	char path[96];
	if (stat(device,&st)<0 || !S_ISBLK(st.st_mode)) {
		return 0;
	}
	snprintf(path,sizeof(path),"/sys/dev/block/%u:%u/pid",(unsigned)major(st.st_rdev),(unsigned)minor(st.st_rdev));
	path[sizeof(path)-1] = 0;
	return (access(path,F_OK)==0)?1:0;
}

// lockfd==NULL: only check that some free device exists (no reservation) - used at daemon start
// lockfd!=NULL: on success *lockfd holds the reservation of returned device
// on failure errno: ENOENT/EACCES (no devices / no permission), other = lock file problem
static char* find_free_nbddevice(int *lockfd,char *errmsg,uint32_t errsize) {
	int nbdfd,lfd,err;
	char devicename[50];
	char lockname[64];
	uint64_t size;
	uint32_t i;

	for (i=0;;i++) {
		snprintf(devicename,50,"/dev/nbd%u",i);
		devicename[49] = 0;
		if (nbd_device_in_use(devicename)) {
			continue;
		}
		lfd = -1;
		if (lockfd!=NULL) {
			// reserve first, check afterwards - otherwise another daemon could take it in between
			lockname[0] = 0;
			lfd = nbd_lock_device(devicename,lockname,sizeof(lockname));
			if (lfd<0) {
				if (errno==EWOULDBLOCK) {
					continue; // reserved by another mapping
				}
				if (errno==ENOENT && access(devicename,F_OK)<0) {
					errno = ENOENT;
					return NULL; // no more /dev/nbdX devices
				}
				err = errno;
				if (errmsg!=NULL) {
					snprintf(errmsg,errsize,"can't reserve NBD device %s (lock file %s): %s",devicename,lockname,strerror(err));
				}
				errno = err;
				return NULL;
			}
		}
		if (nbd_sysfs_connected(devicename)) {
			if (lfd>=0) {
				close(lfd);
			}
			continue;
		}
		nbdfd = open(devicename,O_RDWR);
		if (nbdfd<0) {
			err = errno;
			if (lfd>=0) {
				close(lfd);
			}
			if (err==ENOENT || err==EACCES) {
				errno = err;
				return NULL;
			}
		} else {
#ifdef IOCTL_INTOP
			err = ioctl(nbdfd,(int)BLKGETSIZE64,&size);
#else
			err = ioctl(nbdfd,BLKGETSIZE64,&size);
#endif
			close(nbdfd);
			if (err==0 && size==0) {
				if (lockfd!=NULL) {
					*lockfd = lfd;
				}
				return strdup(devicename);
			}
			if (lfd>=0) {
				close(lfd);
			}
			if (err<0) {
				return NULL;
			}
		}
	}
	return NULL;
}

int nbd_linktest(nbdcommon *nbdcp) {
	uint64_t size;
	int err,fd;

	fd = open(nbdcp->linkname,O_RDWR);
	if (fd>=0) {
#ifdef IOCTL_INTOP
		err = ioctl(fd,(int)BLKGETSIZE64,&size);
#else
		err = ioctl(fd,BLKGETSIZE64,&size);
#endif
		close(fd);
		if (err>=0 && size>0) {
			return -1;
		}
	}
	return 0;
}

char* nbd_packet_to_str(const uint8_t *pstr,uint32_t pleng) {
	char *r;
	if (pleng==0) {
		return NULL;
	}
	r = malloc(pleng+1);
	passert(r);
	memcpy(r,pstr,pleng);
	r[pleng]=0;
	return r;
}

void nbd_force_partition_reread(nbdcommon *nbdcp) {
	int err,status;
	err = fork(); // reread partition tables - needs to be done in separate process
	if (err<0) {
		mfs_log(MFSLOG_SYSLOG,MFSLOG_WARNING,"fork error: %s",strerror(errno)); // ignore this
	} else {
		if (err==0) { // child
			err = open(nbdcp->nbddevice,O_RDONLY);
			if (err<0) {
				mfs_log(MFSLOG_SYSLOG,MFSLOG_ERR,"error opening %s: %s",nbdcp->nbddevice,strerror(errno));
			} else {
				close(err);
			}
			exit(0);
		} else {
			waitpid(err,&status,0);
		}
	}
}

#define NBD_READY_TIMEOUT_MS 2000 // must stay well below client answer timeout (5s in nbd_add_mapping)
#define NBD_READY_POLL_MS 10

// Wait until the kernel considers the device connected (controller thread has
// entered NBD_DO_IT): sysfs 'pid' attribute exists and size is non-zero.
// Checked via /sys/dev/block/MAJ:MIN to avoid touching nbdfd (which is owned
// by the controller thread) and to avoid opening the device itself.
// If sysfs is not available, falls back to BLKGETSIZE64 on a fresh fd.
// Returns 0 when ready, -1 on timeout.
static int nbd_wait_ready(nbdcommon *nbdcp) {
	struct stat st;
	char sysdir[64],path[96];
	uint32_t waited;
	int havesys;

	havesys = 0;
	if (stat(nbdcp->nbddevice,&st)==0 && S_ISBLK(st.st_mode)) {
		snprintf(sysdir,sizeof(sysdir),"/sys/dev/block/%u:%u",(unsigned)major(st.st_rdev),(unsigned)minor(st.st_rdev));
		sysdir[sizeof(sysdir)-1] = 0;
		havesys = (access(sysdir,F_OK)==0);
	}

	for (waited=0 ; waited<NBD_READY_TIMEOUT_MS ; waited+=NBD_READY_POLL_MS) {
		uint64_t size = 0;
		if (havesys) {
			FILE *f;
			unsigned long long sectors;
			snprintf(path,sizeof(path),"%s/pid",sysdir);
			path[sizeof(path)-1] = 0;
			if (access(path,F_OK)==0) {
				snprintf(path,sizeof(path),"%s/size",sysdir);
				path[sizeof(path)-1] = 0;
				f = fopen(path,"r");
				if (f!=NULL) {
					if (fscanf(f,"%llu",&sectors)==1) {
						size = sectors * 512ULL;
					}
					fclose(f);
				}
			}
		} else {
			int fd = open(nbdcp->nbddevice,O_RDONLY);
			if (fd>=0) {
#ifdef IOCTL_INTOP
				if (ioctl(fd,(int)BLKGETSIZE64,&size)<0) {
#else
				if (ioctl(fd,BLKGETSIZE64,&size)<0) {
#endif
					size = 0;
				}
				close(fd);
			}
		}
		if (size>0) {
			return 0;
		}
		usleep(NBD_READY_POLL_MS*1000);
	}
	return -1;
}

int nbd_start(nbdcommon *nbdcp,char errmsg[NBD_ERR_SIZE]) {
	int omode,lmode;
	int err;
	struct stat stbuf;

#define nbd_start_err_msg(format, ...) {\
	mfs_log(MFSLOG_SYSLOG,MFSLOG_ERR,(format), __VA_ARGS__); \
	snprintf(errmsg,NBD_ERR_SIZE,(format), __VA_ARGS__); \
}

	errmsg[0] = 0;
	nbdcp->lockfd = -1;

	if (nbdcp->nbddevice==NULL) {
		char ffmsg[NBD_ERR_SIZE];
		ffmsg[0] = 0;
		nbdcp->nbddevice = find_free_nbddevice(&(nbdcp->lockfd),ffmsg,NBD_ERR_SIZE);
		if (nbdcp->nbddevice==NULL) {
			if (ffmsg[0]) {
				nbd_start_err_msg("%s",ffmsg);
			} else {
				nbd_start_err_msg("%s","can't find free NBD device");
			}
			goto err1;
		}
	} else {
		char lockname[64];
		if (nbd_device_in_use(nbdcp->nbddevice)) {
			nbd_start_err_msg("NBD device %s is already mapped",nbdcp->nbddevice);
			goto err1;
		}
		lockname[0] = 0;
		nbdcp->lockfd = nbd_lock_device(nbdcp->nbddevice,lockname,sizeof(lockname));
		if (nbdcp->lockfd<0) {
			if (errno==EWOULDBLOCK) {
				nbd_start_err_msg("NBD device %s is used by another mfsbdev daemon",nbdcp->nbddevice);
			} else if (lockname[0]) {
				nbd_start_err_msg("can't reserve NBD device %s (lock file %s): %s",nbdcp->nbddevice,lockname,strerror(errno));
			} else {
				nbd_start_err_msg("can't reserve NBD device %s: %s",nbdcp->nbddevice,strerror(errno));
			}
			goto err1;
		}
	}

	if (nbdcp->flags & FLAG_READONLY) {
		omode = O_RDONLY;
		lmode = LOCK_SH;
	} else {
		omode = O_RDWR;
		lmode = LOCK_EX;
	}
	if (nbdcp->fsize!=0) {
		omode |= O_CREAT;
	}
	nbdcp->mfsfd = mfs_open(nbdcp->mfsfile,omode,0666);
	if (nbdcp->mfsfd<0) {
		nbd_start_err_msg("error opening MFS file %s: %s",nbdcp->mfsfile,strerror(errno));
		goto err1;
	}
	// mfsfd opened
	if (mfs_flock(nbdcp->mfsfd,lmode|LOCK_NB)<0) {
		if ((nbdcp->flags & FLAG_IGNORELOCK) == 0) {
			if (errno==EROFS) {
				nbd_start_err_msg("%s","master server is in read-only mode (deputy) - only read-only devices can be used and lock ignoring must be on (options -r and -i)");
			} else {
				nbd_start_err_msg("MFS file %s is locked (likely mapped elsewhere)",nbdcp->mfsfile);
			}
			goto err2;
		}
	}

	// mfs locked
	if (mfs_fstat(nbdcp->mfsfd,&stbuf)<0) {
		nbd_start_err_msg("can't stat MFS file '%s': %s",nbdcp->mfsfile,strerror(errno));
		goto err3;
	}
	nbdcp->inode = stbuf.st_ino;
	if (nbdcp->fsize==0) {
		nbdcp->fsize = stbuf.st_size;
	}

	nbdcp->fsize = nbdcp->bsize * (nbdcp->fsize/nbdcp->bsize);

	if (nbdcp->fsize==0) {
		nbd_start_err_msg("%s","file size too low (less than one 4k block)");
		goto err3;
	}

	if (nbd_open_device(nbdcp,errmsg)<0) {
		goto err3;
	}

	nbdcp->aqueue = squeue_new(0);
	if (nbdcp->aqueue==NULL) {
		nbd_start_err_msg("%s","can't create queue");
		goto err4;
	}

	nbdcp->inflight = 0;
	zassert(pthread_mutex_init(&(nbdcp->inflight_lock),NULL));
	zassert(pthread_cond_init(&(nbdcp->inflight_cond),NULL));
	zassert(pthread_mutex_init(&(nbdcp->nbdfd_lock),NULL));

	nbdcp->active = 1;

	err = lwt_minthread_create(&(nbdcp->ctrl_thread),0,nbd_controller_thread,nbdcp);
	if (err<0) {
		nbd_start_err_msg("can't create controller thread: %s",strerror(errno));
		goto err5;
	}

	// don't report success before the kernel actually sees the device as connected -
	// otherwise a following 'map' (or another nbd user) could still see it as free,
	// and partition reread could happen before NBD_DO_IT
	if (nbd_wait_ready(nbdcp)<0) {
		mfs_log(MFSLOG_SYSLOG,MFSLOG_WARNING,"%s: device not ready after %u ms (continuing anyway)",nbdcp->nbddevice,(unsigned)NBD_READY_TIMEOUT_MS);
	}

	err = mkdir(NBD_LINK_PREFIX,0777); // ignore status
	err = unlink(nbdcp->linkname); // ignore status
	err = symlink(nbdcp->nbddevice,nbdcp->linkname);
	if (err<0) {
		mfs_log(MFSLOG_SYSLOG,MFSLOG_WARNING,"can't create nbd device symlink %s->%s: %s",nbdcp->linkname,nbdcp->nbddevice,strerror(errno));
	}
	return 0;

err5:
	zassert(pthread_mutex_destroy(&(nbdcp->nbdfd_lock)));
	zassert(pthread_cond_destroy(&(nbdcp->inflight_cond)));
	zassert(pthread_mutex_destroy(&(nbdcp->inflight_lock)));
	squeue_delete(nbdcp->aqueue);
err4:
	ioctl(nbdcp->nbdfd, NBD_CLEAR_QUE);
	ioctl(nbdcp->nbdfd, NBD_CLEAR_SOCK);
	close(nbdcp->sp[0]);
	close(nbdcp->sp[1]);
	close(nbdcp->nbdfd);
err3:
	mfs_flock(nbdcp->mfsfd,LOCK_UN); // just in case
err2:
	mfs_close(nbdcp->mfsfd);
err1:
	if (nbdcp->lockfd>=0) {
		close(nbdcp->lockfd);
		nbdcp->lockfd = -1;
	}
	return -1;
}

void nbd_stop(nbdcommon *nbdcp) {
	int err;

	// controller thread may be just closing/reopening nbdfd (reconnect) - never ioctl a stale
	// descriptor (its number could already belong to another mapping)
	zassert(pthread_mutex_lock(&(nbdcp->nbdfd_lock)));
	nbdcp->active = 0;
	if (nbdcp->nbdfd>=0) {
		err = ioctl(nbdcp->nbdfd, NBD_CLEAR_QUE);
		if (err<0) {
			mfs_log(MFSLOG_SYSLOG,MFSLOG_WARNING,"%s: ioctl (NBD_CLEAR_QUE) failed: %s",nbdcp->nbddevice,strerror(errno));
		}
		err = ioctl(nbdcp->nbdfd, NBD_DISCONNECT);
		if (err<0) {
			mfs_log(MFSLOG_SYSLOG,MFSLOG_WARNING,"%s: ioctl (NBD_DISCONNECT) failed: %s",nbdcp->nbddevice,strerror(errno));
		}
	}
	zassert(pthread_mutex_unlock(&(nbdcp->nbdfd_lock)));

//	err = ioctl(nbdcp->nbdfd, NBD_CLEAR_SOCK);
//	if (err<0) {
//		mfs_log(MFSLOG_SYSLOG,MFSLOG_WARNING,"%s: ioctl (NBD_CLEAR_SOCK) failed: %s",nbdcp->nbddevice,strerror(errno));
//	}

	pthread_join(nbdcp->ctrl_thread,NULL);

	// ctrl_thread has exited, which means it already joined receive_thread/send_thread
	// and drained the shared worker pool (nbd_wait_inflight) for its last connection.
	// Repeat the wait here so that freeing the answer queue / mfs fd / nbdcp can never
	// race a still-running worker - a late worker would otherwise squeue_put()/mfs_pread()
	// on freed or reused resources (use-after-free, I/O to a wrong fd, or a stale reply
	// injected into a freshly mapped device's queue, which hangs its nbd device in the kernel).
	nbd_wait_inflight(nbdcp);

	zassert(pthread_cond_destroy(&(nbdcp->inflight_cond)));
	zassert(pthread_mutex_destroy(&(nbdcp->inflight_lock)));
	zassert(pthread_mutex_destroy(&(nbdcp->nbdfd_lock)));

	squeue_delete(nbdcp->aqueue);

	mfs_flock(nbdcp->mfsfd,LOCK_UN); // just in case
	mfs_close(nbdcp->mfsfd);

	err = unlink(nbdcp->linkname);
	if (err<0) {
		mfs_log(MFSLOG_SYSLOG,MFSLOG_WARNING,"can't remove nbd device symlink %s->%s: %s",nbdcp->linkname,nbdcp->nbddevice,strerror(errno));
	}

	// release the device reservation only now - the controller thread is gone and the device
	// is disconnected, so another daemon can safely take it
	if (nbdcp->lockfd>=0) {
		close(nbdcp->lockfd);
		nbdcp->lockfd = -1;
	}
}

void nbd_free(nbdcommon *nbdcp) {
	if (nbdcp->linkname) {
		free(nbdcp->linkname);
	}
	if (nbdcp->nbddevice) {
		free(nbdcp->nbddevice);
	}
	if (nbdcp->mfsfile) {
		free(nbdcp->mfsfile);
	}
	free(nbdcp);
}

static uint8_t nbd_match(nbdcommon *nbdcp,uint32_t pleng,const uint8_t *path,uint32_t dleng,const uint8_t *device,uint32_t nleng,const uint8_t *name) {
	if (pleng>0 && (pleng!=strlen(nbdcp->mfsfile) || memcmp(nbdcp->mfsfile,path,pleng))) {
		return 0;
	} else if (dleng>0 && (dleng!=strlen(nbdcp->nbddevice) || memcmp(nbdcp->nbddevice,device,dleng))) {
		return 0;
	} else if (nleng>0 && (nleng!=strlen(nbdcp->linkname+NBD_LINK_PREFIX_LENG) || memcmp(nbdcp->linkname+NBD_LINK_PREFIX_LENG,name,nleng))) {
		return 0;
	}
	return 1;
}

static uint8_t nbd_auto_maps(const char *cfgfname) {
	const uint8_t *path,*device,*name;
	uint16_t pleng;
	uint8_t dleng,nleng;
	uint64_t size;
	uint32_t bsize;
	uint32_t flags;
	static bdlist *bdl;
	char *ptr;
	const char *eptr;
	char *flagstr;
	char *lbuff;
	size_t lbsize;
	char ans[NBD_ERR_SIZE];
	FILE *cfd;

	cfd = fopen(cfgfname,"r");
	if (cfd==NULL) {
		fprintf(stderr,"can't open auto mappings file: %s\n",cfgfname);
		return 0;
	}

	lbsize = 10000;
	lbuff = malloc(lbsize);
	// <path> [ (<device> | '*') [ (<linkname> | '*') [ (<size> | '*') [ (<bsize> | '*') [ ('ro' | 'rw') ]]]]]
	while (getline(&lbuff,&lbsize,cfd)!=-1) {
		for (ptr=lbuff ; ptr[0]!='\r' && ptr[0]!='\n' && ptr[0] ; ptr++) {}
		ptr[0] = 0;
		if (lbuff[0]==';' || lbuff[0]=='#' || lbuff[0]==0) {
			continue;
		}
		ptr = lbuff;

		size = 0;
		bsize = 4096;
		flags = 0;

		// mfs file name
		path = (uint8_t *)ptr;
		pleng = 0;
		while (*ptr!=' ' && *ptr!='\t' && *ptr) {
			ptr++;
			pleng++;
		}
		while (*ptr==' ' || *ptr=='\t') {
			ptr++;
		}

		// device name
		device = (uint8_t *)ptr;
		dleng = 0;
		while (*ptr!=' ' && *ptr!='\t' && *ptr) {
			ptr++;
			dleng++;
		}
		while (*ptr==' ' || *ptr=='\t') {
			ptr++;
		}
		if (dleng==1 && device[0]=='*') {
			dleng = 0;
		}

		// link name
		name = (uint8_t*)ptr;
		nleng = 0;
		while (*ptr!=' ' && *ptr!='\t' && *ptr) {
			ptr++;
			nleng++;
		}
		while (*ptr==' ' || *ptr=='\t') {
			ptr++;
		}
		if (nleng==1 && name[0]=='*') {
			nleng = 0;
		}

		// size
		if (*ptr) {
			if (*ptr=='*' && (ptr[1]==' ' || ptr[1]=='\t' || ptr[1]==0)) {
				ptr = ptr+1;
			} else {
				size = sizestrtod(ptr,&eptr);
				ptr = (char*)eptr;
				if (*ptr=='B') {
					ptr++;
				}
			}
			if (*ptr!=' ' && *ptr!='\t' && *ptr) {
				fprintf(stderr,"error parsing device size\n");
				free(lbuff);
				fclose(cfd);
				return 0;
			}
			while (*ptr==' ' || *ptr=='\t') {
				ptr++;
			}
		}

		// bsize
		if (*ptr) {
			if (*ptr=='*' && (ptr[1]==' ' || ptr[1]=='\t' || ptr[1]==0)) {
				ptr = ptr+1;
			} else {
				bsize = sizestrtod(ptr,&eptr);
				ptr = (char*)eptr;
				if (*ptr=='B') {
					ptr++;
				}
			}
			if (*ptr!=' ' && *ptr!='\t' && *ptr) {
				fprintf(stderr,"error parsing block size\n");
				free(lbuff);
				fclose(cfd);
				return 0;
			}
			while (*ptr==' ' || *ptr=='\t') {
				ptr++;
			}
		}

		// flags (ro/rw ; lock/nolock)
		while ((flagstr = strsep(&ptr,", \t")) != NULL) {
			if (flagstr[0]) {
				if (strcmp(flagstr,"ro")==0) {
					flags |= FLAG_READONLY;
				} else if (strcmp(flagstr,"rw")==0) {
					flags &= ~FLAG_READONLY;
				} else if (strcmp(flagstr,"nolock")==0) {
					flags |= FLAG_IGNORELOCK;
				} else if (strcmp(flagstr,"lock")==0) {
					flags &= ~FLAG_IGNORELOCK;
				} else {
					fprintf(stderr,"unknown flag: %s - ignored\n",flagstr);
				}
			}
		}

		bdl = malloc(sizeof(bdlist));
		passert(bdl);
		bdl->nbdcp = malloc(sizeof(nbdcommon));
		passert(bdl->nbdcp);
		bdl->nbdcp->mfsfile = nbd_packet_to_str(path,pleng);
		bdl->nbdcp->nbddevice = nbd_packet_to_str(device,dleng);
		bdl->nbdcp->linkname = nbd_packet_to_str(name,nleng);
		bdl->nbdcp->fsize = size;
		bdl->nbdcp->bsize = bsize;
		bdl->nbdcp->flags = flags;
		bdl->nbdcp->linkname = linkname_generate(bdl->nbdcp->linkname,mcfg->masterhost,mcfg->masterport,bdl->nbdcp->mfsfile);
		if (nbd_linktest(bdl->nbdcp)<0) {
			fprintf(stderr,"link exists\n");
			nbd_free(bdl->nbdcp);
			free(bdl);
			free(lbuff);
			fclose(cfd);
			return 0;
		} else {
			if (nbd_start(bdl->nbdcp,ans)<0) {
				ans[NBD_ERR_SIZE-1]=0;
				fprintf(stderr,"%s\n",ans);
				nbd_free(bdl->nbdcp);
				free(bdl);
				free(lbuff);
				fclose(cfd);
				return 0;
			} else {
				fprintf(stderr,"started block device: (%s->%s : MFS:/%s : %.3lfGiB)\n",bdl->nbdcp->linkname,bdl->nbdcp->nbddevice,bdl->nbdcp->mfsfile,bdl->nbdcp->fsize/(1024.0*1024.0*1024.0));
				bdl->next = bdhead;
				bdhead = bdl;
			}
		}
	}

	free(lbuff);
	fclose(cfd);

	for (bdl=bdhead ; bdl!=NULL ; bdl=bdl->next) {
		nbd_force_partition_reread(bdl->nbdcp);
	}

	return 1;
}

/* cli <-> daemon communication */

/* daemon handlers */

void nbd_handle_nop(int sock,const uint8_t *buff,uint32_t leng) {
	uint8_t ans[8],*wptr;

	(void)buff;
	(void)leng;
	wptr = ans;
	put32bit(&wptr,MFSNBD_NOP);
	put32bit(&wptr,0);
	unixtowrite(sock,ans,8,1000,1000); // ignore status
}

void nbd_handle_stop_daemon(int sock,const uint8_t *buff,uint32_t leng) {
	uint8_t ans[9],*wptr;

	(void)buff;
	(void)leng;
	term = 1;
	wptr = ans;
	put32bit(&wptr,MFSNBD_STOP);
	put32bit(&wptr,1);
	put8bit(&wptr,(leng==0)?MFSNBD_OK:MFSNBD_ERROR);
	unixtowrite(sock,ans,9,1000,1000); // ignore status
}

void nbd_handle_add_device(int sock,const uint8_t *buff,uint32_t leng) {
	const uint8_t *rptr;
	uint8_t ans[10+NBD_ERR_SIZE],*wptr;
	uint32_t msglen;
	uint8_t status;
	const uint8_t *path,*device,*name;
	uint16_t pleng;
	uint8_t dleng,nleng;
	uint64_t size;
	uint32_t bsize;
	uint32_t flags;
	static bdlist *bdl;

	wptr = ans;
	put32bit(&wptr,MFSNBD_ADD);
	put32bit(&wptr,0);
	rptr = buff;
	if (leng<20U) {
		unixtowrite(sock,ans,8,1000,1000);
		return;
	}
	pleng = get16bit(&rptr);
	path = rptr;
	rptr += pleng;
	if (leng<20U+pleng) {
		unixtowrite(sock,ans,8,1000,1000);
		return;
	}
	dleng = get8bit(&rptr);
	device = rptr;
	rptr += dleng;
	if (leng<20U+pleng+dleng) {
		unixtowrite(sock,ans,8,1000,1000);
		return;
	}
	nleng = get8bit(&rptr);
	name = rptr;
	rptr += nleng;
	if (leng!=20U+pleng+dleng+nleng) {
		unixtowrite(sock,ans,8,1000,1000);
		return;
	}
	size = get64bit(&rptr);
	bsize = get32bit(&rptr);
	flags = get32bit(&rptr);
	if (pleng==0) {
		msglen = snprintf((char*)(ans+10),NBD_ERR_SIZE,"empty filename");
		status = MFSNBD_ERROR;
	} else {
		bdl = malloc(sizeof(bdlist));
		passert(bdl);
		bdl->nbdcp = malloc(sizeof(nbdcommon));
		passert(bdl->nbdcp);
		bdl->nbdcp->mfsfile = nbd_packet_to_str(path,pleng);
		bdl->nbdcp->nbddevice = nbd_packet_to_str(device,dleng);
		bdl->nbdcp->linkname = nbd_packet_to_str(name,nleng);
		bdl->nbdcp->fsize = size;
		bdl->nbdcp->bsize = bsize;
		bdl->nbdcp->flags = flags;
		bdl->nbdcp->linkname = linkname_generate(bdl->nbdcp->linkname,mcfg->masterhost,mcfg->masterport,bdl->nbdcp->mfsfile);
		if (nbd_linktest(bdl->nbdcp)<0) {
			msglen = snprintf((char*)(ans+10),NBD_ERR_SIZE,"link exists");
			status = MFSNBD_ERROR;
			nbd_free(bdl->nbdcp);
			free(bdl);
		} else {
			if (nbd_start(bdl->nbdcp,(char*)(ans+10))<0) {
				ans[9+NBD_ERR_SIZE]=0;
				msglen = strlen((char*)(ans+10));
				status = MFSNBD_ERROR;
				nbd_free(bdl->nbdcp);
				free(bdl);
			} else {
				nbd_force_partition_reread(bdl->nbdcp);
				msglen = snprintf((char*)(ans+10),NBD_ERR_SIZE,"started block device: (%s->%s : MFS:/%s : %.3lfGiB)",bdl->nbdcp->linkname,bdl->nbdcp->nbddevice,bdl->nbdcp->mfsfile,bdl->nbdcp->fsize/(1024.0*1024.0*1024.0));
				status = MFSNBD_OK;
				bdl->next = bdhead;
				bdhead = bdl;
			}
		}
	}
	wptr = ans+4;
	if (msglen>NBD_ERR_SIZE) {
		msglen=NBD_ERR_SIZE;
	}
	put32bit(&wptr,msglen+2);
	put8bit(&wptr,status);
	put8bit(&wptr,msglen);
	unixtowrite(sock,ans,10+msglen,1000,1000);
	return;
}

void nbd_handle_remove_device(int sock,const uint8_t *buff,uint32_t leng) {
	const uint8_t *rptr;
	uint8_t ans[10+NBD_ERR_SIZE],*wptr;
	uint32_t msglen;
	const uint8_t *path,*device,*name;
	uint16_t pleng;
	uint8_t dleng,nleng;
	static bdlist *bdl,**bdlp;
	uint8_t found;

	wptr = ans;
	put32bit(&wptr,MFSNBD_REMOVE);
	put32bit(&wptr,0);
	rptr = buff;
	if (leng<4U) {
		unixtowrite(sock,ans,8,1000,1000);
		return;
	}
	pleng = get16bit(&rptr);
	path = rptr;
	rptr += pleng;
	if (leng<4U+pleng) {
		unixtowrite(sock,ans,8,1000,1000);
		return;
	}
	dleng = get8bit(&rptr);
	device = rptr;
	rptr += dleng;
	if (leng<4U+pleng+dleng) {
		unixtowrite(sock,ans,8,1000,1000);
		return;
	}
	nleng = get8bit(&rptr);
	name = rptr;
	rptr += nleng;
	if (leng!=4U+pleng+dleng+nleng) {
		unixtowrite(sock,ans,8,1000,1000);
		return;
	}
	found = 0;
	msglen = 0;
	bdlp = &bdhead;
	while (found==0 && (bdl=*bdlp)!=NULL) {
		if (nbd_match(bdl->nbdcp,pleng,path,dleng,device,nleng,name)) {
			msglen = snprintf((char*)(ans+10),NBD_ERR_SIZE,"stop block device: (%s->%s : MFS:/%s : %.3lfGiB)",bdl->nbdcp->linkname,bdl->nbdcp->nbddevice,bdl->nbdcp->mfsfile,bdl->nbdcp->fsize/(1024.0*1024.0*1024.0));
			nbd_stop(bdl->nbdcp);
			nbd_free(bdl->nbdcp);
			*bdlp = bdl->next;
			free(bdl);
			found = 1;
		} else {
			bdlp = &(bdl->next);
		}
	}
	if (found==0) {
		msglen = snprintf((char*)(ans+10),NBD_ERR_SIZE,"device not found");
	}
	wptr = ans+4;
	if (msglen>NBD_ERR_SIZE) {
		msglen=NBD_ERR_SIZE;
	}
	put32bit(&wptr,msglen+2);
	put8bit(&wptr,(found)?MFSNBD_OK:MFSNBD_ERROR);
	put8bit(&wptr,msglen);
	unixtowrite(sock,ans,10+msglen,1000,1000);
	return;
}

void nbd_handle_list_devices(int sock,const uint8_t *buff,uint32_t leng) {
	uint8_t dcnt;
	uint32_t dsize;
	uint32_t pleng,dleng,nleng;
	static bdlist *bdl;
	uint8_t *ans,*wptr;

	(void)buff;
	if (leng!=0) {
		ans = malloc(8);
		passert(ans);
		wptr = ans;
		put32bit(&wptr,MFSNBD_LIST);
		put32bit(&wptr,0);
		unixtowrite(sock,ans,8,1000,1000);
		free(ans);
		return;
	}
	dcnt = 0;
	dsize = 1;
	for (bdl=bdhead ; bdl!=NULL ; bdl=bdl->next) {
		pleng = strlen(bdl->nbdcp->mfsfile);
		dleng = strlen(bdl->nbdcp->nbddevice);
		nleng = strlen(bdl->nbdcp->linkname+NBD_LINK_PREFIX_LENG);
		if (pleng>65535) {
			pleng = 65535;
		}
		if (dleng>255) {
			dleng = 255;
		}
		if (nleng>255) {
			nleng = 255;
		}
		dsize += pleng + dleng + nleng + 20 + 8; // + 8 = inode (sent after all records)
		dcnt++;
	}
	ans = malloc(8+dsize);
	passert(ans);
	wptr = ans;
	put32bit(&wptr,MFSNBD_LIST);
	put32bit(&wptr,dsize);
	put8bit(&wptr,dcnt);
	for (bdl=bdhead ; bdl!=NULL ; bdl=bdl->next) {
		pleng = strlen(bdl->nbdcp->mfsfile);
		dleng = strlen(bdl->nbdcp->nbddevice);
		nleng = strlen(bdl->nbdcp->linkname+NBD_LINK_PREFIX_LENG);
		if (pleng>65535) {
			pleng = 65535;
		}
		if (dleng>255) {
			dleng = 255;
		}
		if (nleng>255) {
			nleng = 255;
		}
		put16bit(&wptr,pleng);
		memcpy(wptr,bdl->nbdcp->mfsfile,pleng);
		wptr+=pleng;
		put8bit(&wptr,dleng);
		memcpy(wptr,bdl->nbdcp->nbddevice,dleng);
		wptr+=dleng;
		put8bit(&wptr,nleng);
		memcpy(wptr,bdl->nbdcp->linkname+NBD_LINK_PREFIX_LENG,nleng);
		wptr+=nleng;
		put64bit(&wptr,bdl->nbdcp->fsize);
		put32bit(&wptr,bdl->nbdcp->bsize);
		put32bit(&wptr,bdl->nbdcp->flags);
	}
	// inodes go after all records, so older clients (which stop after 'dcnt' records) ignore them
	for (bdl=bdhead ; bdl!=NULL ; bdl=bdl->next) {
		put64bit(&wptr,bdl->nbdcp->inode);
	}
	unixtowrite(sock,ans,8+dsize,1000,1000);
	free(ans);
	return;
}

void nbd_handle_resize_device(int sock,const uint8_t *buff,uint32_t leng) {
	const uint8_t *rptr;
	uint8_t ans[10+NBD_ERR_SIZE],*wptr;
	uint32_t msglen;
	const uint8_t *path,*device,*name;
	uint16_t pleng;
	uint8_t dleng,nleng;
	uint64_t size,tsize;
	static bdlist *bdl;
	uint8_t found;

	wptr = ans;
	put32bit(&wptr,MFSNBD_RESIZE);
	put32bit(&wptr,0);
	rptr = buff;
	if (leng<12U) {
		unixtowrite(sock,ans,8,1000,1000);
		return;
	}
	pleng = get16bit(&rptr);
	path = rptr;
	rptr += pleng;
	if (leng<12U+pleng) {
		unixtowrite(sock,ans,8,1000,1000);
		return;
	}
	dleng = get8bit(&rptr);
	device = rptr;
	rptr += dleng;
	if (leng<12U+pleng+dleng) {
		unixtowrite(sock,ans,8,1000,1000);
		return;
	}
	nleng = get8bit(&rptr);
	name = rptr;
	rptr += nleng;
	if (leng!=12U+pleng+dleng+nleng) {
		unixtowrite(sock,ans,8,1000,1000);
		return;
	}
	size = get64bit(&rptr);
	found = 0;
	msglen = 0;
	for (bdl=bdhead ; found==0 && bdl!=NULL ; bdl=bdl->next) {
		if (nbd_match(bdl->nbdcp,pleng,path,dleng,device,nleng,name)) {
			if (size==0) {
				struct stat stbuf;
				if (mfs_fstat(bdl->nbdcp->mfsfd,&stbuf)<0) {
					msglen = snprintf((char*)(ans+10),NBD_ERR_SIZE,"can't stat MFS file '%s': %s",bdl->nbdcp->mfsfile,strerror(errno));
				} else {
					size = stbuf.st_size;
				}
			}
			if (size>0) {
				size = bdl->nbdcp->bsize * (size/bdl->nbdcp->bsize);
				if (size==0) {
					msglen = snprintf((char*)(ans+10),NBD_ERR_SIZE,"file size too low (less than block size (%uB))",bdl->nbdcp->bsize);
				}
			}
			if (size>0) {
				// hold nbdfd_lock - controller thread may be closing/reopening nbdfd (reconnect);
				// this also keeps fsize consistent with a concurrent nbd_open_device()
				zassert(pthread_mutex_lock(&(bdl->nbdcp->nbdfd_lock)));
				if (bdl->nbdcp->nbdfd<0) {
					msglen = snprintf((char*)(ans+10),NBD_ERR_SIZE,"block device (%s) is reconnecting - try again later",bdl->nbdcp->nbddevice);
				} else if (ioctl(bdl->nbdcp->nbdfd, NBD_SET_SIZE_BLOCKS, size / bdl->nbdcp->bsize)<0) {
					msglen = snprintf((char*)(ans+10),NBD_ERR_SIZE,"error setting block device number of blocks (%s): %s",bdl->nbdcp->nbddevice,strerror(errno));
				} else {
#ifdef IOCTL_INTOP
					if (ioctl(bdl->nbdcp->nbdfd,(int)BLKGETSIZE64,&tsize)<0) {
#else
					if (ioctl(bdl->nbdcp->nbdfd,BLKGETSIZE64,&tsize)<0) {
#endif
						msglen = snprintf((char*)(ans+10),NBD_ERR_SIZE,"error testing block device size (%s): %s",bdl->nbdcp->nbddevice,strerror(errno));
					} else {
						if (tsize != size) {
							msglen = snprintf((char*)(ans+10),NBD_ERR_SIZE,"can't resize block device - kernel 4.18+ is needed");
						} else {
							msglen = snprintf((char*)(ans+10),NBD_ERR_SIZE,"change size of block device: (%s->%s : MFS:/%s : %.3lfGiB) -> %.3lfGiB",bdl->nbdcp->linkname,bdl->nbdcp->nbddevice,bdl->nbdcp->mfsfile,bdl->nbdcp->fsize/(1024.0*1024.0*1024.0),size/(1024.0*1024.0*1024.0));
							bdl->nbdcp->fsize = size;
						}
					}
				}
				zassert(pthread_mutex_unlock(&(bdl->nbdcp->nbdfd_lock)));
			}
			found = 1;
		}
	}
	if (found==0) {
		msglen = snprintf((char*)(ans+10),NBD_ERR_SIZE,"device not found");
	}
	wptr = ans+4;
	if (msglen>NBD_ERR_SIZE) {
		msglen=NBD_ERR_SIZE;
	}
	put32bit(&wptr,msglen+2);
	put8bit(&wptr,(found)?MFSNBD_OK:MFSNBD_ERROR);
	put8bit(&wptr,msglen);
	unixtowrite(sock,ans,10+msglen,1000,1000);
	return;
}

void nbd_handle_request(int sock) {
	uint32_t cmd,leng;
	uint8_t hdr[8];
	uint8_t *buff;
	const uint8_t *rptr;

	buff = NULL;
	if (unixtoread(sock,hdr,8,READ_TOMS,READ_TOMS)!=8) {
		goto err;
	}
	rptr = hdr;
	cmd = get32bit(&rptr);
	leng = get32bit(&rptr);
	if (leng>100000) {
		goto err;
	}
	if (leng>0) {
		buff = malloc(leng);
		if (buff==NULL) {
			goto err;
		}
	} else {
		buff = NULL;
	}
	if (unixtoread(sock,buff,leng,READ_TOMS,READ_TOMS)!=(int32_t)leng) {
		goto err;
	}
	switch (cmd) {
		case MFSNBD_NOP:
			nbd_handle_nop(sock,buff,leng);
			break;
		case MFSNBD_STOP:
			nbd_handle_stop_daemon(sock,buff,leng);
			break;
		case MFSNBD_ADD:
			nbd_handle_add_device(sock,buff,leng);
			break;
		case MFSNBD_REMOVE:
			nbd_handle_remove_device(sock,buff,leng);
			break;
		case MFSNBD_LIST:
			nbd_handle_list_devices(sock,buff,leng);
			break;
		case MFSNBD_RESIZE:
			nbd_handle_resize_device(sock,buff,leng);
			break;
	}
err:
	if (buff!=NULL) {
		free(buff);
	}
	return;
}


/* daemon main loop */


void nbd_stop_all_devices(void) {
	static bdlist *bdl,**bdlp;
	bdlp = &bdhead;
	while ((bdl=*bdlp)!=NULL) {
		nbd_stop(bdl->nbdcp);
		nbd_free(bdl->nbdcp);
		*bdlp = bdl->next;
		free(bdl);
	}
}

char* password_read(const char *filename) {
	FILE *fd;
	char *passwordbuff;
	size_t pbsize;
	int i;

	fd = fopen(filename,"r");
	if (fd==NULL) {
		fprintf(stderr,"error opening password file: %s\n",filename);
		return NULL;
	}
	passwordbuff = NULL;
	pbsize = 0;
	if (getline(&passwordbuff,&pbsize,fd)==-1) {
		fprintf(stderr,"password file (%s) is empty\n",filename);
		if (passwordbuff!=NULL) {
			free(passwordbuff);
		}
		fclose(fd);
		return NULL;
	}
	fclose(fd);
	i = strlen(passwordbuff);
	while (i>0) {
		i--;
		if (passwordbuff[i]=='\n' || passwordbuff[i]=='\r') {
			passwordbuff[i]=0;
		} else {
			break;
		}
	}
	if (i==0) {
		fprintf(stderr,"first line in password file (%s) is empty\n",filename);
		free(passwordbuff);
		return NULL;
	}
	return passwordbuff;
}

int parse_option(const char *oname,const char *ovalue) {
	if (strcmp(oname,"mfsmaster")==0) {
		if (mcfg->masterport!=NULL) {
			free(mcfg->masterhost);
		}
		mcfg->masterhost = strdup(ovalue);
	} else if (strcmp(oname,"mfsport")==0) {
		if (mcfg->masterport!=NULL) {
			free(mcfg->masterport);
		}
		mcfg->masterport = strdup(ovalue);
	} else if (strcmp(oname,"mfsbind")==0) {
		if (mcfg->masterbind!=NULL) {
			free(mcfg->masterbind);
		}
		mcfg->masterbind = strdup(ovalue);
	} else if (strcmp(oname,"mfspassword")==0) {
		if (mcfg->masterpassword!=NULL) {
			free(mcfg->masterpassword);
		}
		mcfg->masterpassword = strdup(ovalue);
	} else if (strcmp(oname,"mfsdonotrememberpassword")==0) {
		if (*ovalue) {
			printf("value %s not used in option mfsdonotrememberpassword\n",ovalue);
		}
		mcfg->donotrememberpassword = 1;
	} else if (strcmp(oname,"mfssubfolder")==0) {
		if (mcfg->masterpath!=NULL) {
			free(mcfg->masterpath);
		}
		mcfg->masterpath = strdup(ovalue);
	} else if (strcmp(oname,"mfsioretries")==0) {
		mcfg->io_try_cnt = strtoul(ovalue,NULL,0);
	} else if (strcmp(oname,"mfstimeout")==0) {
		mcfg->io_timeout = strtoul(ovalue,NULL,0);
	} else if (strcmp(oname,"mfslogretry")==0) {
		mcfg->min_log_entry = strtoul(ovalue,NULL,0);
	} else if (strcmp(oname,"mfswritecachesize")==0) {
		mcfg->write_cache_mb = strtoul(ovalue,NULL,0);
	} else if (strcmp(oname,"mfsreadaheadsize")==0) {
		mcfg->read_cache_mb = strtoul(ovalue,NULL,0);
	} else if (strcmp(oname,"mfsreadaheadleng")==0) {
		mcfg->readahead_leng = strtoul(ovalue,NULL,0);
	} else if (strcmp(oname,"mfsreadaheadtrigger")==0) {
		mcfg->readahead_trigger = strtoul(ovalue,NULL,0);
	} else if (strcmp(oname,"mfserroronlostchunk")==0) {
		if (*ovalue) {
			printf("value %s not used in option mfserroronlostchunk\n",ovalue);
		}
		mcfg->error_on_lost_chunk = 1;
	} else if (strcmp(oname,"mfserroronnospace")==0) {
		if (*ovalue) {
			printf("value %s not used in option mfserroronnospace\n",ovalue);
		}
		mcfg->error_on_no_space = 1;
	} else if (strcmp(oname,"mfspreflabels")==0) {
		if (mcfg->preferedlabels!=NULL) {
			free(mcfg->preferedlabels);
		}
		mcfg->preferedlabels = strdup(ovalue);
	} else if (strcmp(oname,"mfsnbdtimeout")==0) {
		NbdTimeout = strtoul(ovalue,NULL,0);
	} else {
		fprintf(stderr,"unrecognized option: %s\n",oname);
		return -1;
	}
	return 0;
}

int parse_options(const char *optstring) {
	char *ostrcopy,*option,*osptr;
	char *optr;
	char *oname,*ovalue;
	char *onend,*ovend;

	ostrcopy = strdup(optstring);
	osptr = ostrcopy;

	while ((option = strsep(&osptr,","))!=NULL) {
		optr = option;
		while (*optr==' ' || *optr=='\t') {
			optr++;
		}
		oname = optr;
		while (*optr && *optr!=' ' && *optr!='\t' && *optr!='=') {
			optr++;
		}
		onend = optr;
		while (*optr==' ' || *optr=='\t') {
			optr++;
		}
		if (*optr=='=') {
			optr++;
			while (*optr==' ' || *optr=='\t') {
				optr++;
			}
			ovalue = optr;
			while (*optr && *optr!=' ' && *optr!='\t') {
				optr++;
			}
			ovend = optr;
			while (*optr==' ' || *optr=='\t') {
				optr++;
			}
		} else {
			ovalue = optr;
			ovend = optr;
		}
		if (*optr!=0) {
			printf("option malformed: %s\n",option);
			free(ostrcopy);
			return -1;
		}
		if (oname==onend) { // empty option - just ignore
			continue;
		}
		*onend = 0;
		*ovend = 0;
		if (parse_option(oname,ovalue)<0) {
			free(ostrcopy);
			return -1;
		}
	}

	free(ostrcopy);
	return 0;
}

void usage(const char *appname) {
	fprintf(stderr,"usage:\n");
	fprintf(stderr,"\tstart daemon:   %s start [ -H masterhost ] [ -P masterport ] [ -B masterbind ] [ -S masterpath ] [ -p masterpassword | -x passwordfile ] [ -l link_socket_name ] [ -i init_mappings_file ] [ -o options ]\n",appname);
	fprintf(stderr,"\tstop daemon:    %s stop [ -l link_socket_name ]\n",appname);
	fprintf(stderr,"\tadd mapping:    %s map [ -l link_socket_name ] -f mfsfile [ -d /dev/nbdX ] [ -n linkname ] [ -s bdevsize ] [ -b blocksize | -5 | -1 | -2 | -4 ] [-r] [-i]\n",appname);
	fprintf(stderr,"\tdelete mapping: %s unmap [ -l link_socket_name ] ( -f mfsfile | -d /dev/nbdX | -n linkname )\n",appname);
	fprintf(stderr,"\tchange size:    %s resize [ -l link_socket_name ] ( -f mfsfile | -d /dev/nbdX | -n linkname ) [ -s bdevsize ]\n",appname);
	fprintf(stderr,"\tlist mappings:  %s list [ -l link_socket_name ] [ -t m|u|i ]\n",appname);
	fprintf(stderr,"\noptions:\n");
	fprintf(stderr,"\tmfswritecachesize=N      define size of write cache in MiB (default: 128)\n");
	fprintf(stderr,"\tmfsreadaheadsize=N       define size of all read ahead buffers in MiB (default: 128)\n");
	fprintf(stderr,"\tmfsreadaheadleng=N       define amount of bytes to be additionally read (default: 2097152 = 2MiB)\n");
	fprintf(stderr,"\tmfsreadaheadtrigger=N    define amount of bytes read sequentially that turns on read ahead (default: 20971520)\n");
	fprintf(stderr,"\tmfserroronlostchunk      when all known chunkservers are connected to the master and the required chunk is missing then immediately finish I/O and return an error\n");
	fprintf(stderr,"\tmfserroronnospace        when all known chunkservers are connected to the master and there is no free space then immediately finish I/O and return an error\n");
	fprintf(stderr,"\tmfsioretries=N           define number of retries before I/O error is returned (default: 30)\n");
	fprintf(stderr,"\tmfstimeout=N             define maximum timeout in seconds before I/O error is returned (default: 0 - which means no timeout)\n");
	fprintf(stderr,"\tmfslogretry=N            define minimal retry counter on which system will start log I/O messages (default: 5)\n");
	fprintf(stderr,"\tmfsmaster=HOST           define mfsmaster location (default: " DEFAULT_MASTERNAME ")\n");
	fprintf(stderr,"\tmfsport=PORT             define mfsmaster port number (default: " DEFAULT_MASTER_CLIENT_PORT ")\n");
	fprintf(stderr,"\tmfsbind=IP               define source ip address for connections (default: NOT DEFINED - chosen automatically by OS)\n");
	fprintf(stderr,"\tmfssubfolder=PATH        define subfolder to mount as root (default: /)\n");
	fprintf(stderr,"\tmfspassword=PASSWORD     authenticate to mfsmaster with given password\n");
	fprintf(stderr,"\tmfsdonotrememberpassword do not remember password in memory - more secure, but when session is lost then new session is created without password\n");
	fprintf(stderr,"\tmfspreflabels=LABELEXPR  specify preferred labels for choosing chunkservers during I/O\n");
	fprintf(stderr,"\tmfsnbdtimeout=N          define maximum timeout in seconds before kernel gives up (default: 1800)\n");
//	exit(1);
}

int nbd_start_daemon(const char *appname,int argc,char *argv[]) {
	char *passfile;
	char *lsockname;
	char *initfname;
	char *freedev;
	int fg,ch;
	int lsock;

	int argc_back;
	char **argv_back;

	argc_back = argc;
	argv_back = argv;

	argc--;
	argv++;

	mcfg = mfs_make_cfg();
	// don't cache path lookups: mfsbdev uses paths only to open a file when mapping it, and with
	// the default 1s cache a file replaced at the same path (rm+create, 'mfsmakesnapshot -o' - e.g.
	// VM rollback) and mapped again within that second would map the OLD (possibly deleted) inode
	mcfg->lcache_retention = 0.0;
	passfile = NULL;
	lsockname = NULL;
	initfname = NULL;
	fg = 0;
	bdhead = NULL;

	while ((ch = getopt(argc, argv, "H:P:B:S:p:x:l:i:o:Fh?")) != -1) {
		switch (ch) {
			case 'H':
				if (mcfg->masterhost!=NULL) {
					free(mcfg->masterhost);
				}
				mcfg->masterhost = strdup(optarg);
				break;
			case 'P':
				if (mcfg->masterport!=NULL) {
					free(mcfg->masterport);
				}
				mcfg->masterport = strdup(optarg);
				break;
			case 'B':
				if (mcfg->masterbind!=NULL) {
					free(mcfg->masterbind);
				}
				mcfg->masterbind = strdup(optarg);
				break;
			case 'S':
				if (mcfg->masterpath!=NULL) {
					free(mcfg->masterpath);
				}
				mcfg->masterpath = strdup(optarg);
				break;
			case 'p':
				if (mcfg->masterpassword!=NULL) {
					free(mcfg->masterpassword);
				}
				mcfg->masterpassword = strdup(optarg);
				break;
			case 'x':
				if (passfile!=NULL) {
					free(passfile);
				}
				passfile = strdup(optarg);
				break;
			case 'l':
				if (lsockname!=NULL) {
					free(lsockname);
				}
				lsockname = strdup(optarg);
				break;
			case 'i':
				if (initfname!=NULL) {
					free(initfname);
				}
				initfname = strdup(optarg);
				break;
			case 'o':
				if (parse_options(optarg)<0) {
					usage(appname);
					mfs_free_cfg(mcfg);
					return 1;
				}
				break;
			case 'F':
				fg = 1;
				break;
			case 'h':
			default:
				usage(appname);
				mfs_free_cfg(mcfg);
				return 0;
		}
	}

	freedev = find_free_nbddevice(NULL,NULL,0);
	if (freedev==NULL) {
		if (errno==ENOENT) {
			fprintf(stderr,"no /dev/nbdX devices present - likely nbd kernel module should be loaded (try: modprobe nbd)\n");
		} else if (errno==EACCES) {
			fprintf(stderr,"permission denied accessing /dev/nbdX - try to start with root privileges\n");
		} else {
			fprintf(stderr,"can't find free NBD device\n");
		}
		mfs_free_cfg(mcfg);
		return 1;
	}
	free(freedev);

	if (passfile!=NULL) {
		if (mcfg->masterpassword!=NULL) {
			fprintf(stderr,"options '-p' and '-x' are mutually exclusive\n");
			mfs_free_cfg(mcfg);
			return 1;
		}
		mcfg->masterpassword = password_read(passfile);
		if (mcfg->masterpassword==NULL) {
			mfs_free_cfg(mcfg);
			return 1;
		}
	}

	if (mcfg->write_cache_mb<16) {
		fprintf(stderr,"write cache size too low (%u MiB) - increased to 16 MiB\n",mcfg->write_cache_mb);
		mcfg->write_cache_mb=16;
	}
	if (mcfg->write_cache_mb>2048) {
		fprintf(stderr,"write cache size too big (%u MiB) - decresed to 2048 MiB\n",mcfg->write_cache_mb);
		mcfg->write_cache_mb=2048;
	}
	if (mcfg->read_cache_mb<16) {
		fprintf(stderr,"read ahead size too low (%u MiB) - increased to 16 MiB\n",mcfg->read_cache_mb);
		mcfg->read_cache_mb=16;
	}
	if (mcfg->read_cache_mb>2048) {
		fprintf(stderr,"read ahead size too big (%u MiB) - decresed to 2048 MiB\n",mcfg->read_cache_mb);
		mcfg->read_cache_mb=2048;
	}
	if (mcfg->readahead_leng<0x20000) {
		fprintf(stderr,"read ahead length too low (%u B) - increased to 128 KiB\n",mcfg->readahead_leng);
		mcfg->readahead_leng=0x20000;
	}
	if (mcfg->readahead_leng>0x200000) {
		fprintf(stderr,"read ahead length too big (%u B) - decresed to 2 MiB\n",mcfg->readahead_leng);
		mcfg->readahead_leng=0x200000;
	}

	processname_init(argc_back,argv_back); // prepare everything for 'processname_set'

	if (mcfg->logident!=NULL) {
		free(mcfg->logident);
	}
	mcfg->logident = strdup("mfsblockdev");
	mcfg->logdaemon = 1;

	if (mcfg->mountpoint!=NULL) {
		free(mcfg->mountpoint);
	}
	mcfg->mountpoint = strdup("[NBD]");

	if (lsockname==NULL) {
		lsockname = strdup(NBD_LINK_PREFIX "nbdsock");
		mkdir(NBD_LINK_PREFIX,0777);
	}

	lsock = unixsocket();
	if (unixlisten(lsock,lsockname,NBD_LISTEN_BACKLOG)<0) {
		if (errno==EADDRINUSE) {
			int csock;
			csock = unixsocket();
			if (unixconnect(csock,lsockname)<0) {
				if (errno==ECONNREFUSED) {
					unlink(lsockname);
				}
			} else {
				unixclose(csock);
			}
		}
		if (unixlisten(lsock,lsockname,NBD_LISTEN_BACKLOG)<0) {
			fprintf(stderr,"error creating unix socket '%s': %s\n",lsockname,strerror(errno));
			free(lsockname);
			mfs_free_cfg(mcfg);
			return 1;
		}
	}

	if (mfs_init(mcfg,1)<0) {
		fprintf(stderr,"can't connect to master\n");
		unixclose(lsock);
		unlink(lsockname);
		mfs_free_cfg(mcfg);
		return 1;
	}

	term = 0;
	if (fg==0) {
		make_daemon();
	} else {
		set_signals();
	}

	if (mfs_init(mcfg,2)<0) {
		mfs_log(MFSLOG_SYSLOG_STDERR,MFSLOG_ERR,"can't initialize MFS");
		unixclose(lsock);
		unlink(lsockname);
		free(lsockname);
		mfs_free_cfg(mcfg);
		return 1;
	}

	workers_set = workers_init(150,30,0,"nbd",nbd_worker_fn);

	if (initfname!=NULL) {
		if (nbd_auto_maps(initfname)==0) {
			term = 1;
		}
	}

	if (fg==0) {
		int f;
		f = open("/dev/null", O_RDWR, 0);
		massert(f>=0,"cannot open /dev/null");
		if (dup2(f,STDERR_FILENO)<0) {
			mfs_log(MFSLOG_SYSLOG,MFSLOG_ERR,"dup2 error: %s",strerror(errno));
			term = 1;
		}
		close(f);
	}

	if (term==0) {
		char pname[256];
		mfs_log(MFSLOG_SYSLOG,MFSLOG_INFO,"main loop start");
		snprintf(pname,256,"mfsbdev (daemon cmdlink:%s)",lsockname);
		pname[255] = 0;
		processname_set(pname); // removes password from 'ps'
	}

	while (term==0) {
		int csock;
		csock = unixtoaccept(lsock,100);
		if (csock>=0) {
			nbd_handle_request(csock);
			unixclose(csock);
		} else {
			if (errno!=ETIMEDOUT) {
				mfs_log(MFSLOG_SYSLOG,MFSLOG_WARNING,"accept returned: %s",strerror(errno));
			}
		}
	}

	mfs_log(MFSLOG_SYSLOG,MFSLOG_INFO,"got term signal - closing nbd devices");

	nbd_stop_all_devices();
	massert(bdhead==NULL,"structures not cleared properly");

	workers_term(workers_set);
	mfs_term();

	unixclose(lsock);
	mfs_log(MFSLOG_SYSLOG,MFSLOG_INFO,"removing socket file '%s'",lsockname);
	if (unlink(lsockname)<0) {
		mfs_log(MFSLOG_SYSLOG,MFSLOG_WARNING,"can't unlink socket '%s': %s",lsockname,strerror(errno));
	}
	mfs_log(MFSLOG_SYSLOG,MFSLOG_INFO,"socket file '%s' removed",lsockname);
	free(lsockname);

	mfs_free_cfg(mcfg);

	return 0;
}


/* cli dispatchers */


int nbd_stop_daemon(const char *appname,int argc,char *argv[]) {
	uint8_t buff[8];
	uint8_t *wptr;
	const uint8_t *rptr;
	char *lsockname;
	int ch;
	int csock;
	uint32_t cmd,leng;
	int res;
	int cnt;
	struct stat st;

	csock = -1;
	lsockname = NULL;
	res = 1;

	while ((ch = getopt(argc, argv, "l:?")) != -1) {
		switch (ch) {
			case 'l':
				if (lsockname!=NULL) {
					free(lsockname);
				}
				lsockname = strdup(optarg);
				break;
			case 'h':
			default:
				usage(appname);
				res = 0;
				goto err;
		}
	}

	if (lsockname==NULL) {
		lsockname = strdup(NBD_LINK_PREFIX "nbdsock");
	}

	csock = unixsocket();
	if (unixtoconnect(csock,lsockname,1000)<0) {
		fprintf(stderr,"can't connect to socket '%s': %s\n",lsockname,strerror(errno));
		goto err;
	}

	wptr = buff;
	put32bit(&wptr,MFSNBD_STOP);
	put32bit(&wptr,0);
	if (unixtowrite(csock,buff,8,1000,1000)!=8) {
		fprintf(stderr,"unable to send data to '%s': %s\n",lsockname,strerror(errno));
		goto err;
	}

	memset(buff,0,8);

	if (unixtoread(csock,buff,8,5000,5000)!=8) {
		fprintf(stderr,"error receiving data from '%s': %s\n",lsockname,strerror(errno));
		goto err;
	}

	rptr = buff;
	cmd = get32bit(&rptr);
	leng = get32bit(&rptr);

	if (cmd!=MFSNBD_STOP) {
		fprintf(stderr,"got wrong answer from '%s': Bad Command\n",lsockname);
		goto err;
	}

	if (leng!=1) {
		fprintf(stderr,"got wrong answer from '%s': Wrong Size\n",lsockname);
		goto err;
	}

	if (unixtoread(csock,buff,1,1000,1000)!=1) {
		fprintf(stderr,"error receiving data from '%s': %s\n",lsockname,strerror(errno));
		goto err;
	}
	unixclose(csock);
	csock = -1;

	if (buff[0]!=MFSNBD_OK) {
		fprintf(stderr,"error stopping daemon on '%s'\n",lsockname);
		goto err;
	}

	printf("daemon received STOP command\n");
	printf("waiting for daemon ...");
	fflush(stdout);
	cnt=0;
	while (stat(lsockname,&st)==0) {
		usleep(10000);
		cnt++;
		if ((cnt%100)==0) {
			printf(".");
			fflush(stdout);
		}
		if (cnt>1000) {
			printf(" giving up\n");
			goto err;
		}
	}
	printf(" ok\n");

	res = 0;
err:
	if (csock>=0) {
		unixclose(csock);
	}
	if (lsockname!=NULL) {
		free(lsockname);
	}
	return res;
}

int nbd_add_mapping(const char *appname,int argc,char *argv[]) {
	uint8_t *buff;
	uint8_t *wptr;
	const uint8_t *rptr;
	char *filename,*device,*linkname;
	uint64_t size;
	uint32_t flags;
	uint32_t bsize;
	uint32_t dsize,pleng,dleng,nleng;
	uint8_t aleng,status;
	char *answer;
	char *lsockname;
	int ch;
	int csock;
	int res;
	uint32_t cmd,leng;

	csock = -1;
	buff = NULL;
	lsockname = NULL;
	filename = NULL;
	device = NULL;
	linkname = NULL;
	answer = NULL;
	size = 0;
	bsize = 4096;
	flags = 0;
	res = 1;

	while ((ch = getopt(argc, argv, "l:f:d:n:s:b:5124ri?")) != -1) {
		switch (ch) {
			case 'l':
				if (lsockname!=NULL) {
					free(lsockname);
				}
				lsockname = strdup(optarg);
				break;
			case 'f':
				if (filename!=NULL) {
					free(filename);
				}
				filename = strdup(optarg);
				break;
			case 'd':
				if (device!=NULL) {
					free(device);
				}
				device = strdup(optarg);
				break;
			case 'n':
				if (linkname!=NULL) {
					free(linkname);
				}
				if (strlen(optarg)>NBD_LINK_PREFIX_LENG && memcmp(optarg,NBD_LINK_PREFIX,NBD_LINK_PREFIX_LENG)==0) {
					linkname = strdup(optarg+NBD_LINK_PREFIX_LENG);
				} else {
					linkname = strdup(optarg);
				}
				break;
			case 's':
				size = sizestrtod(optarg,NULL);
				break;
			case 'b':
				bsize = sizestrtod(optarg,NULL);
				break;
			case '5':
				bsize = 512;
				break;
			case '1':
				bsize = 1024;
				break;
			case '2':
				bsize = 2048;
				break;
			case '4':
				bsize = 4096;
				break;
			case 'r':
				flags |= FLAG_READONLY;
				break;
			case 'i':
				flags |= FLAG_IGNORELOCK;
				break;
			case 'h':
			default:
				usage(appname);
				res = 0;
				goto err;
		}
	}

	if (filename==NULL) {
		fprintf(stderr,"MFS file name (option -f) not specified\n");
		goto err;
	}
	if (lsockname==NULL) {
		lsockname = strdup(NBD_LINK_PREFIX "nbdsock");
	}

	csock = unixsocket();
	if (unixtoconnect(csock,lsockname,1000)<0) {
		fprintf(stderr,"can't connect to socket '%s': %s\n",lsockname,strerror(errno));
		goto err;
	}

	pleng = strlen(filename);
	if (pleng>65535) {
		fprintf(stderr,"MFS file name too long\n");
		goto err;
	}
	if (device!=NULL) {
		dleng = strlen(device);
		if (dleng>255) {
			fprintf(stderr,"device name too long\n");
			goto err;
		}
	} else {
		dleng = 0;
	}
	if (linkname!=NULL) {
		nleng = strlen(linkname);
		if (nleng>255) {
			fprintf(stderr,"link name too long\n");
			goto err;
		}
	} else {
		nleng = 0;
	}
	dsize = 20 + pleng + dleng + nleng;

	buff = malloc(8+dsize);
	passert(buff);
	wptr = buff;
	put32bit(&wptr,MFSNBD_ADD);
	put32bit(&wptr,dsize);

	put16bit(&wptr,pleng);
	memcpy(wptr,filename,pleng);
	wptr+=pleng;
	put8bit(&wptr,dleng);
	if (dleng>0) {
		memcpy(wptr,device,dleng);
		wptr+=dleng;
	}
	put8bit(&wptr,nleng);
	if (nleng>0) {
		memcpy(wptr,linkname,nleng);
		wptr+=nleng;
	}
	put64bit(&wptr,size);
	put32bit(&wptr,bsize);
	put32bit(&wptr,flags);

	if (unixtowrite(csock,buff,8+dsize,1000,1000)!=(ssize_t)(8+dsize)) {
		fprintf(stderr,"unable to send data to '%s': %s\n",lsockname,strerror(errno));
		goto err;
	}

	memset(buff,0,8);

	if (unixtoread(csock,buff,8,5000,5000)!=8) {
		fprintf(stderr,"error receiving data from '%s': %s\n",lsockname,strerror(errno));
		goto err;
	}

	rptr = buff;
	cmd = get32bit(&rptr);
	leng = get32bit(&rptr);

	if (cmd!=MFSNBD_ADD) {
		fprintf(stderr,"got wrong answer from '%s': Bad Command\n",lsockname);
		goto err;
	}

	if (leng<2 || leng>2+NBD_ERR_SIZE) {
		fprintf(stderr,"got wrong answer from '%s': Wrong Size\n",lsockname);
		goto err;
	}

	free(buff);
	buff = malloc(leng);
	passert(buff);

	if (unixtoread(csock,buff,leng,1000,1000)!=(ssize_t)leng) {
		fprintf(stderr,"error receiving data from '%s': %s\n",lsockname,strerror(errno));
		goto err;
	}
	unixclose(csock);
	csock = -1;

	rptr = buff;
	status = get8bit(&rptr);
	aleng = get8bit(&rptr);
	answer = nbd_packet_to_str(rptr,aleng);

	if (answer!=NULL) {
		if (status==MFSNBD_OK) {
			printf("%s\n",answer);
		} else {
			fprintf(stderr,"%s\n",answer);
			goto err;
		}
	}

	res = 0;
err:
	if (csock>=0) {
		unixclose(csock);
	}
	if (lsockname!=NULL) {
		free(lsockname);
	}
	if (filename!=NULL) {
		free(filename);
	}
	if (device!=NULL) {
		free(device);
	}
	if (linkname!=NULL) {
		free(linkname);
	}
	if (answer!=NULL) {
		free(answer);
	}
	if (buff!=NULL) {
		free(buff);
	}
	return res;
}

int nbd_remove_mapping(const char *appname,int argc,char *argv[]) {
	uint8_t *buff;
	uint8_t *wptr;
	const uint8_t *rptr;
	char *filename,*device,*linkname;
	uint32_t dsize,pleng,dleng,nleng;
	uint8_t aleng,status;
	char *answer;
	char *lsockname;
	int ch;
	int csock;
	int res;
	uint32_t cmd,leng;

	csock = -1;
	buff = NULL;
	lsockname = NULL;
	filename = NULL;
	device = NULL;
	linkname = NULL;
	answer = NULL;
	res = 1;

	while ((ch = getopt(argc, argv, "l:f:d:n:?")) != -1) {
		switch (ch) {
			case 'l':
				if (lsockname!=NULL) {
					free(lsockname);
				}
				lsockname = strdup(optarg);
				break;
			case 'f':
				if (filename!=NULL) {
					free(filename);
				}
				filename = strdup(optarg);
				break;
			case 'd':
				if (device!=NULL) {
					free(device);
				}
				device = strdup(optarg);
				break;
			case 'n':
				if (linkname!=NULL) {
					free(linkname);
				}
				if (strlen(optarg)>NBD_LINK_PREFIX_LENG && memcmp(optarg,NBD_LINK_PREFIX,NBD_LINK_PREFIX_LENG)==0) {
					linkname = strdup(optarg+NBD_LINK_PREFIX_LENG);
				} else {
					linkname = strdup(optarg);
				}
				break;
			case 'h':
			default:
				usage(appname);
				res = 0;
				goto err;
		}
	}

	if (filename==NULL && device==NULL && linkname==NULL) {
		fprintf(stderr,"device not specified\n");
		goto err;
	}
	if ((filename!=NULL && device!=NULL) || (filename!=NULL && linkname!=NULL) || (device!=NULL && linkname!=NULL)) {
		fprintf(stderr,"options '-f', '-d' and '-n' are mutually exclusive\n");
		goto err;
	}
	if (lsockname==NULL) {
		lsockname = strdup(NBD_LINK_PREFIX "nbdsock");
	}

	csock = unixsocket();
	if (unixtoconnect(csock,lsockname,1000)<0) {
		fprintf(stderr,"can't connect to socket '%s': %s\n",lsockname,strerror(errno));
		goto err;
	}

	if (filename!=NULL) {
		pleng = strlen(filename);
		if (pleng>65535) {
			fprintf(stderr,"MFS file name too long\n");
			goto err;
		}
	} else {
		pleng = 0;
	}
	if (device!=NULL) {
		dleng = strlen(device);
		if (dleng>255) {
			fprintf(stderr,"device name too long\n");
			goto err;
		}
	} else {
		dleng = 0;
	}
	if (linkname!=NULL) {
		nleng = strlen(linkname);
		if (nleng>255) {
			fprintf(stderr,"link name too long\n");
			goto err;
		}
	} else {
		nleng = 0;
	}
	dsize = 4 + pleng + dleng + nleng;

	buff = malloc(8+dsize);
	passert(buff);
	wptr = buff;
	put32bit(&wptr,MFSNBD_REMOVE);
	put32bit(&wptr,dsize);

	put16bit(&wptr,pleng);
	if (pleng>0) {
		memcpy(wptr,filename,pleng);
		wptr+=pleng;
	}
	put8bit(&wptr,dleng);
	if (dleng>0) {
		memcpy(wptr,device,dleng);
		wptr+=dleng;
	}
	put8bit(&wptr,nleng);
	if (nleng>0) {
		memcpy(wptr,linkname,nleng);
		wptr+=nleng;
	}

	if (unixtowrite(csock,buff,8+dsize,1000,1000)!=(ssize_t)(8+dsize)) {
		fprintf(stderr,"unable to send data to '%s': %s\n",lsockname,strerror(errno));
		goto err;
	}

	memset(buff,0,8);

	if (unixtoread(csock,buff,8,5000,5000)!=8) {
		fprintf(stderr,"error receiving data from '%s': %s\n",lsockname,strerror(errno));
		goto err;
	}

	rptr = buff;
	cmd = get32bit(&rptr);
	leng = get32bit(&rptr);

	if (cmd!=MFSNBD_REMOVE) {
		fprintf(stderr,"got wrong answer from '%s': Bad Command\n",lsockname);
		goto err;
	}

	if (leng<2 || leng>2+NBD_ERR_SIZE) {
		fprintf(stderr,"got wrong answer from '%s': Wrong Size\n",lsockname);
		goto err;
	}

	free(buff);
	buff = malloc(leng);
	passert(buff);

	if (unixtoread(csock,buff,leng,1000,1000)!=(ssize_t)leng) {
		fprintf(stderr,"error receiving data from '%s': %s\n",lsockname,strerror(errno));
		goto err;
	}
	unixclose(csock);
	csock = -1;

	rptr = buff;
	status = get8bit(&rptr);
	aleng = get8bit(&rptr);
	answer = nbd_packet_to_str(rptr,aleng);

	if (answer!=NULL) {
		if (status==MFSNBD_OK) {
			printf("%s\n",answer);
		} else {
			fprintf(stderr,"%s\n",answer);
			goto err;
		}
	}

	res = 0;
err:
	if (csock>=0) {
		unixclose(csock);
	}
	if (lsockname!=NULL) {
		free(lsockname);
	}
	if (filename!=NULL) {
		free(filename);
	}
	if (device!=NULL) {
		free(device);
	}
	if (linkname!=NULL) {
		free(linkname);
	}
	if (answer!=NULL) {
		free(answer);
	}
	if (buff!=NULL) {
		free(buff);
	}
	return res;
}

int nbd_resize_bdev(const char *appname,int argc,char *argv[]) {
	uint8_t *buff;
	uint8_t *wptr;
	const uint8_t *rptr;
	char *filename,*device,*linkname;
	uint64_t size;
	uint32_t dsize,pleng,dleng,nleng;
	uint8_t aleng,status;
	char *answer;
	char *lsockname;
	int ch;
	int csock;
	int res;
	uint32_t cmd,leng;

	csock = -1;
	buff = NULL;
	lsockname = NULL;
	filename = NULL;
	device = NULL;
	linkname = NULL;
	answer = NULL;
	size = 0;
	res = 1;

	while ((ch = getopt(argc, argv, "l:f:d:n:s:?")) != -1) {
		switch (ch) {
			case 'l':
				if (lsockname!=NULL) {
					free(lsockname);
				}
				lsockname = strdup(optarg);
				break;
			case 'f':
				if (filename!=NULL) {
					free(filename);
				}
				filename = strdup(optarg);
				break;
			case 'd':
				if (device!=NULL) {
					free(device);
				}
				device = strdup(optarg);
				break;
			case 'n':
				if (linkname!=NULL) {
					free(linkname);
				}
				if (strlen(optarg)>NBD_LINK_PREFIX_LENG && memcmp(optarg,NBD_LINK_PREFIX,NBD_LINK_PREFIX_LENG)==0) {
					linkname = strdup(optarg+NBD_LINK_PREFIX_LENG);
				} else {
					linkname = strdup(optarg);
				}
				break;
			case 's':
				size = sizestrtod(optarg,NULL);
				break;
			case 'h':
			default:
				usage(appname);
				res = 0;
				goto err;
		}
	}

	if (filename==NULL && device==NULL && linkname==NULL) {
		fprintf(stderr,"device not specified\n");
		goto err;
	}
	if ((filename!=NULL && device!=NULL) || (filename!=NULL && linkname!=NULL) || (device!=NULL && linkname!=NULL)) {
		fprintf(stderr,"options '-f', '-d' and '-n' are mutually exclusive\n");
		goto err;
	}
	if (lsockname==NULL) {
		lsockname = strdup(NBD_LINK_PREFIX "nbdsock");
	}

	csock = unixsocket();
	if (unixtoconnect(csock,lsockname,1000)<0) {
		fprintf(stderr,"can't connect to socket '%s': %s\n",lsockname,strerror(errno));
		goto err;
	}

	if (filename!=NULL) {
		pleng = strlen(filename);
		if (pleng>65535) {
			fprintf(stderr,"MFS file name too long\n");
			goto err;
		}
	} else {
		pleng = 0;
	}
	if (device!=NULL) {
		dleng = strlen(device);
		if (dleng>255) {
			fprintf(stderr,"device name too long\n");
			goto err;
		}
	} else {
		dleng = 0;
	}
	if (linkname!=NULL) {
		nleng = strlen(linkname);
		if (nleng>255) {
			fprintf(stderr,"link name too long\n");
			goto err;
		}
	} else {
		nleng = 0;
	}
	dsize = 12 + pleng + dleng + nleng;

	buff = malloc(8+dsize);
	passert(buff);
	wptr = buff;
	put32bit(&wptr,MFSNBD_RESIZE);
	put32bit(&wptr,dsize);

	put16bit(&wptr,pleng);
	if (pleng>0) {
		memcpy(wptr,filename,pleng);
		wptr+=pleng;
	}
	put8bit(&wptr,dleng);
	if (dleng>0) {
		memcpy(wptr,device,dleng);
		wptr+=dleng;
	}
	put8bit(&wptr,nleng);
	if (nleng>0) {
		memcpy(wptr,linkname,nleng);
		wptr+=nleng;
	}
	put64bit(&wptr,size);

	if (unixtowrite(csock,buff,8+dsize,1000,1000)!=(ssize_t)(8+dsize)) {
		fprintf(stderr,"unable to send data to '%s': %s\n",lsockname,strerror(errno));
		goto err;
	}

	memset(buff,0,8);

	if (unixtoread(csock,buff,8,5000,5000)!=8) {
		fprintf(stderr,"error receiving data from '%s': %s\n",lsockname,strerror(errno));
		goto err;
	}

	rptr = buff;
	cmd = get32bit(&rptr);
	leng = get32bit(&rptr);

	if (cmd!=MFSNBD_RESIZE) {
		fprintf(stderr,"got wrong answer from '%s': Bad Command\n",lsockname);
		goto err;
	}

	if (leng<2 || leng>2+NBD_ERR_SIZE) {
		fprintf(stderr,"got wrong answer from '%s': Wrong Size\n",lsockname);
		goto err;
	}

	free(buff);
	buff = malloc(leng);
	passert(buff);

	if (unixtoread(csock,buff,leng,1000,1000)!=(ssize_t)leng) {
		fprintf(stderr,"error receiving data from '%s': %s\n",lsockname,strerror(errno));
		goto err;
	}
	unixclose(csock);
	csock = -1;

	rptr = buff;
	status = get8bit(&rptr);
	aleng = get8bit(&rptr);
	answer = nbd_packet_to_str(rptr,aleng);

	if (answer!=NULL) {
		if (status==MFSNBD_OK) {
			printf("%s\n",answer);
		} else {
			fprintf(stderr,"%s\n",answer);
			goto err;
		}
	}

	res = 0;
err:
	if (csock>=0) {
		unixclose(csock);
	}
	if (lsockname!=NULL) {
		free(lsockname);
	}
	if (filename!=NULL) {
		free(filename);
	}
	if (device!=NULL) {
		free(device);
	}
	if (linkname!=NULL) {
		free(linkname);
	}
	if (answer!=NULL) {
		free(answer);
	}
	if (buff!=NULL) {
		free(buff);
	}
	return res;
}

int nbd_list_mappings(const char *appname,int argc,char *argv[]) {
	uint8_t cbuff[8],*buff;
	uint8_t *wptr;
	const uint8_t *rptr,*iptr;
	uint8_t dcnt,icnt;
	uint16_t pleng;
	uint8_t dleng,nleng;
	uint16_t maxpleng;
	uint8_t maxdleng,maxnleng;
	uint64_t size;
	uint64_t maxsize;
	uint32_t bsize;
	uint32_t maxbsize;
	uint32_t flags;
	uint8_t displaymode;
	char formatbuff[100];
	char *path,*device,*linkname;
	char *lsockname;
	uint8_t lsockcustom;
	int ch;
	int csock;
	uint32_t cmd,leng;
	int res;

	csock = -1;
	lsockname = NULL;
	lsockcustom = 0;
	displaymode = 0;
	buff = NULL;
	res = 1;

	while ((ch = getopt(argc, argv, "l:t:?")) != -1) {
		switch (ch) {
			case 'l':
				if (lsockname!=NULL) {
					free(lsockname);
				}
				lsockname = strdup(optarg);
				lsockcustom = 1;
				break;
			case 't':
				if (optarg[0]=='A' || optarg[0]=='a' || optarg[0]=='M' || optarg[0]=='m') {
					displaymode = 1;
				} else if (optarg[0]=='R' || optarg[0]=='r' || optarg[0]=='D' || optarg[0]=='d' || optarg[0]=='U' || optarg[0]=='u') {
					displaymode = 2;
				} else if (optarg[0]=='C' || optarg[0]=='c' || optarg[0]=='I' || optarg[0]=='i') {
					displaymode = 3;
				} else {
					fprintf(stderr,"unknown display mode: %s\n",optarg);
					usage(appname);
					goto err;
				}
				break;
			case 'h':
			default:
				usage(appname);
				res = 0;
				goto err;
		}
	}

	if (lsockname==NULL) {
		lsockname = strdup(NBD_LINK_PREFIX "nbdsock");
	}

	csock = unixsocket();
	if (unixtoconnect(csock,lsockname,1000)<0) {
		fprintf(stderr,"can't connect to socket '%s': %s\n",lsockname,strerror(errno));
		goto err;
	}

	wptr = cbuff;
	put32bit(&wptr,MFSNBD_LIST);
	put32bit(&wptr,0);
	if (unixtowrite(csock,cbuff,8,1000,1000)!=8) {
		fprintf(stderr,"unable to send data to '%s': %s\n",lsockname,strerror(errno));
		goto err;
	}

	memset(cbuff,0,8);

	if (unixtoread(csock,cbuff,8,5000,5000)!=8) {
		fprintf(stderr,"error receiving data from '%s': %s\n",lsockname,strerror(errno));
		goto err;
	}

	rptr = cbuff;
	cmd = get32bit(&rptr);
	leng = get32bit(&rptr);

	if (cmd!=MFSNBD_LIST) {
		fprintf(stderr,"got wrong answer from '%s': Bad Command\n",lsockname);
		goto err;
	}

	buff = malloc(leng);
	passert(buff);

	if (unixtoread(csock,buff,leng,1000,1000)!=(ssize_t)leng) {
		fprintf(stderr,"error receiving data from '%s': %s\n",lsockname,strerror(errno));
		goto err;
	}

	unixclose(csock);
	csock = -1;

	// inodes (if sent) follow all device records - older daemons don't send them
	iptr = NULL;
	if (leng>0) {
		rptr = buff;
		dcnt = get8bit(&rptr);
		icnt = dcnt;
		while (dcnt>0 && (uint32_t)(rptr-buff)+3<=leng) {
			pleng = get16bit(&rptr);
			rptr += pleng;
			dleng = get8bit(&rptr);
			rptr += dleng;
			nleng = get8bit(&rptr);
			rptr += nleng + 16; // skip size, blocksize and flags
			dcnt--;
		}
		if (dcnt==0 && (uint32_t)(rptr-buff) + icnt*8U == leng) {
			iptr = rptr;
		}
	}

	maxpleng = 0;
	maxdleng = 0;
	maxnleng = 0;
	maxsize = 0;
	maxbsize = 0;
	formatbuff[0]='\n';
	formatbuff[1]=0;
	if (displaymode==3) { // calc max path, max device, max link name
		rptr = buff;
		dcnt = get8bit(&rptr);
		while (dcnt>0) {
			pleng = get16bit(&rptr);
			rptr += pleng;
			dleng = get8bit(&rptr);
			rptr += dleng;
			nleng = get8bit(&rptr);
			rptr += nleng;
			size = get64bit(&rptr);
			bsize = get32bit(&rptr);
			rptr += 4; // ship flags
			dcnt--;
			if (pleng > maxpleng) {
				maxpleng = pleng;
			}
			if (dleng > maxdleng) {
				maxdleng = dleng;
			}
			if (nleng > maxnleng) {
				maxnleng = nleng;
			}
			if (size > maxsize) {
				maxsize = size;
			}
			if (bsize > maxbsize) {
				maxbsize = bsize;
			}
		}
		snprintf(formatbuff,100,"%"PRIu64,maxsize);
		formatbuff[99]=0;
		maxsize = strlen(formatbuff);
		snprintf(formatbuff,100,"%"PRIu32,maxbsize);
		formatbuff[99]=0;
		maxbsize = strlen(formatbuff);
		snprintf(formatbuff,100,"%%%u"PRIu64" %%%u"PRIu32" %%s,%%s\n",(unsigned int)maxsize,(unsigned int)maxbsize);
	}

	rptr = buff;
	dcnt = get8bit(&rptr);
	while (dcnt>0) {
		pleng = get16bit(&rptr);
		path = nbd_packet_to_str(rptr,pleng);
		rptr += pleng;
		dleng = get8bit(&rptr);
		device = nbd_packet_to_str(rptr,dleng);
		rptr += dleng;
		nleng = get8bit(&rptr);
		linkname = nbd_packet_to_str(rptr,nleng);
		rptr += nleng;
		size = get64bit(&rptr);
		bsize = get32bit(&rptr);
		flags = get32bit(&rptr);
		if (displaymode!=0) {
			if (displaymode==3) {
				printf("%s",path);
				while (pleng <= maxpleng) {
					putchar(' ');
					pleng++;
				}
				printf("%s",device);
				while (dleng <= maxdleng) {
					putchar(' ');
					dleng++;
				}
				printf("%s",linkname);
				while (nleng <= maxnleng) {
					putchar(' ');
					nleng++;
				}
				printf(formatbuff,size,bsize,(flags & FLAG_READONLY)?"ro":"rw",(flags & FLAG_IGNORELOCK)?"nolock":"lock");
			} else {
				if (displaymode==1) {
					printf("%s map",appname);
				} else {
					printf("%s unmap",appname);
				}
				if (lsockcustom) {
					printf(" -l '%s'",lsockname);
				}
				if (path!=NULL) {
					printf(" -f '%s'",path);
				}
				if ((displaymode==1 || path==NULL) && device!=NULL) {
					printf(" -d '%s'",device);
				}
				if ((displaymode==1 || (path==NULL && device==NULL)) && linkname!=NULL) {
					printf(" -n '%s'",linkname);
				}
				if (displaymode==1) {
					printf(" -s %"PRIu64,size);
					printf(" -b %"PRIu32,bsize);
					if (flags & FLAG_READONLY) {
						printf(" -r");
					}
					if (flags & FLAG_IGNORELOCK) {
						printf(" -i");
					}
				}
				printf("\n");
			}
		} else {
			printf("file: %s ; device: %s ; link: %s ; size: %"PRIu64" (%.3lfGiB) ; blocksize: %"PRIu32" ; rwmode: %s ; ignore_locks:%s",(path==NULL)?"":path,(device==NULL)?"":device,(linkname==NULL)?"":linkname,size,size/(1024.0*1024.0*1024.0),bsize,(flags & FLAG_READONLY)?"ro":"rw",(flags & FLAG_IGNORELOCK)?"yes":"no");
			if (iptr!=NULL) {
				printf(" ; inode: %"PRIu64,get64bit(&iptr));
			}
			printf("\n");
		}
		if (path!=NULL) {
			free(path);
		}
		if (device!=NULL) {
			free(device);
		}
		if (linkname!=NULL) {
			free(linkname);
		}
		dcnt--;
	}

	res = 0;
err:
	if (csock>=0) {
		unixclose(csock);
	}
	if (lsockname!=NULL) {
		free(lsockname);
	}
	if (buff!=NULL) {
		free(buff);
	}
	return res;
}

int main(int argc,char *argv[]) {
	char *appname;
	int res;

	appname = strdup(argv[0]);

	strerr_init();

	if (argc<2) {
		usage(appname);
		res = 1;
	} else if (strcmp(argv[1],"start")==0) {
		res = nbd_start_daemon(appname,argc,argv);
	} else if (strcmp(argv[1],"stop")==0) {
		res = nbd_stop_daemon(appname,argc-1,argv+1);
	} else if (strcmp(argv[1],"map")==0 || strcmp(argv[1],"add")==0) {
		res = nbd_add_mapping(appname,argc-1,argv+1);
	} else if (strcmp(argv[1],"unmap")==0 || strcmp(argv[1],"remove")==0 || strcmp(argv[1],"delete")==0 || strcmp(argv[1],"del")==0 || strcmp(argv[1],"rm")==0) {
		res = nbd_remove_mapping(appname,argc-1,argv+1);
	} else if (strcmp(argv[1],"resize")==0) {
		res = nbd_resize_bdev(appname,argc-1,argv+1);
	} else if (strcmp(argv[1],"list")==0) {
		res = nbd_list_mappings(appname,argc-1,argv+1);
	} else {
		usage(appname);
		res = 1;
	}
	free(appname);
	return res;
}
