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

#if defined(HAVE_MLOCKALL)
#  if defined(HAVE_SYS_MMAN_H)
#    include <sys/mman.h>
#  endif
#  if defined(HAVE_SYS_RESOURCE_H)
#    include <sys/resource.h>
#  endif
#  if defined(RLIMIT_MEMLOCK) && defined(MCL_CURRENT) && defined(MCL_FUTURE)
#    define MFS_USE_MEMLOCK 1
#  endif
#endif

#if defined(HAVE_MALLOC_H)
#  include <malloc.h>
#endif
#if defined(M_ARENA_MAX) && defined(M_ARENA_TEST) && defined(HAVE_MALLOPT)
#  define MFS_USE_MALLOPT 1
#endif

#if defined(HAVE_LINUX_OOM_H)
#  include <linux/oom.h>
#  if defined(OOM_DISABLE) || defined(OOM_SCORE_ADJ_MIN)
#    define OOM_ADJUSTABLE 1
#  endif
#endif

#if defined(HAVE_SYS_UTSNAME_H)
#  include <sys/utsname.h>
#  define MFS_GET_KERNEL_VERSION 1
#endif

#include "fusecommon.h"

#include <fuse.h>
#include <fuse_opt.h>
#include <sys/time.h>
#include <sys/resource.h>
#include <sys/stat.h>
#include <dirent.h>
#include <unistd.h>
#include <fcntl.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <strings.h>
#include <stddef.h>
#include <unistd.h>
#include <signal.h>
#include <errno.h>
#include <pthread.h>

#include "mfs_fuse.h"
#include "mfs_meta_fuse.h"

#include "MFSCommunication.h"
#include "clocks.h"
#include "massert.h"
#include "portable.h"
#include "md5.h"
#include "mastercomm.h"
#include "masterproxy.h"
#include "csorder.h"
#include "sustained_parents.h"
#include "sustained_inodes.h"
#include "sustained_stats.h"
#include "symlinkcache.h"
#include "negentrycache.h"
//#include "dircache.h"
#include "chunksdatacache.h"
#include "inoleng.h"
#include "conncache.h"
#include "chunkrwlock.h"
#include "readdata.h"
#include "writedata.h"
#include "delayrun.h"
#include "csdb.h"
#include "stats.h"
#include "strerr.h"
#include "crc.h"
#include "processname.h"
#include "idstr.h"

#define STR_AUX(x) #x
#define STR(x) STR_AUX(x)

#if defined(__APPLE__)
#define DEFAULT_OPTIONS "allow_other,daemon_timeout=600,novncache"
// #define DEFAULT_OPTIONS "allow_other,daemon_timeout=600,novncache"
// #define DEFAULT_OPTIONS "allow_other,default_permissions,daemon_timeout=600,iosize=65536,novncache"
#else
#define DEFAULT_OPTIONS "allow_other"
#endif

#if FUSE_VERSION >= 30 || defined(__APPLE__) || defined(__FreeBSD__)
#define FUSE_ALLOWS_NOT_EMPTY_DIRS 1
#endif

static void mfs_fsinit (void *userdata, struct fuse_conn_info *conn);

static struct fuse_lowlevel_ops mfs_meta_oper = {
	.init           = mfs_fsinit,
	.statfs         = mfs_meta_statfs,
	.lookup         = mfs_meta_lookup,
	.getattr        = mfs_meta_getattr,
	.setattr        = mfs_meta_setattr,
	.unlink         = mfs_meta_unlink,
	.rename         = mfs_meta_rename,
	.opendir        = mfs_meta_opendir,
	.readdir        = mfs_meta_readdir,
	.releasedir     = mfs_meta_releasedir,
	.open           = mfs_meta_open,
	.release        = mfs_meta_release,
	.read           = mfs_meta_read,
	.write          = mfs_meta_write,
//	.access         = mfs_meta_access,
};

static struct fuse_lowlevel_ops mfs_oper = {
	.init           = mfs_fsinit,
	.statfs         = mfs_statfs,
	.lookup         = mfs_lookup,
	.getattr        = mfs_getattr,
	.setattr        = mfs_setattr,
	.mknod          = mfs_mknod,
	.unlink         = mfs_unlink,
	.mkdir          = mfs_mkdir,
	.rmdir          = mfs_rmdir,
	.symlink        = mfs_symlink,
	.readlink       = mfs_readlink,
	.rename         = mfs_rename,
	.link           = mfs_link,
	.opendir        = mfs_opendir,
	.readdir        = mfs_readdir,
	.releasedir     = mfs_releasedir,
	.create         = mfs_create,
	.open           = mfs_open,
	.release        = mfs_release,
	.flush          = mfs_flush,
	.fsync          = mfs_fsync,
	.read           = mfs_read,
	.write          = mfs_write,
	.access         = mfs_access,
	.getxattr       = mfs_getxattr,
	.setxattr       = mfs_setxattr,
	.listxattr      = mfs_listxattr,
	.removexattr    = mfs_removexattr,
#if FUSE_VERSION >= 26
	.getlk		= mfs_getlk,
	.setlk		= mfs_setlk,
#endif
#if FUSE_VERSION >= 29
	.flock		= mfs_flock,
#endif
#if FUSE_VERSION >= 30
	.readdirplus	= mfs_readdirplus,
#endif
};

struct mfsopts {
	char *masterhost;
	char *masterport;
	char *bindhost;
	char *proxyhost;
	char *subfolder;
	char *password;
	char *passfile;
	char *md5pass;
	char *preferedlabels;
	unsigned nofile;
	signed nice;
	int mfssuid;
	int mfsdev;
#ifdef MFS_USE_MEMLOCK
	int memlock;
#endif
#ifdef MFS_USE_MALLOPT
	int limitarenas;
#endif
#if defined(__linux__) && defined(OOM_ADJUSTABLE)
	int allowoomkiller;
#endif
#ifdef FUSE_ALLOWS_NOT_EMPTY_DIRS
	int nonempty;
#endif
	char *logminlevelstr;
	int logminlevel;
	char *logelevatetostr;
	int logelevateto;
	int nostdmountoptions;
	int meta;
	int debug;
	int flattrash;
	int delayedinit;
	unsigned int mkdircopysgid;
	char *sugidclearmodestr;
	int sugidclearmode;
	char *cachemode;
	int cachefiles;
	int keepcache;
	int passwordask;
	int noxattrs;
	int noposixlocks;
	int nobsdlocks;
	int donotrememberpassword;
//	int xattraclsupport;
	unsigned writecachesize;
	unsigned readaheadsize;
	unsigned readaheadleng;
	unsigned readaheadtrigger;
	int erroronlostchunk;
	int erroronnospace;
	unsigned ioretries;
	unsigned timeout;
	unsigned logretry;
	double readdirplusminto;
	double attrcacheto;
	double xattrcacheto;
	double entrycacheto;
	double direntrycacheto;
	double negentrycacheto;
	double symlinkcacheto;
	double groupscacheto;
	double fsyncmintime;
	int fsyncbeforeclose;
	int netdev; // only for ignoring '_netdev' option
};

static struct mfsopts mfsopts;
static char *defaultmountpoint = NULL;

static int fuse_cfg_clone_fd = 0;
static int fuse_cfg_max_idle_threads = -1;
#if FUSE_USE_VERSION >= FUSE_MAKE_VERSION(3, 12)
static int fuse_cfg_max_threads = -1;
#endif

static int custom_cfg;

enum {
	KEY_CFGFILE,
	KEY_META,
	KEY_HOST,
	KEY_PORT,
	KEY_BIND,
	KEY_PROXY,
	KEY_PATH,
	KEY_PASSWORDASK,
	KEY_NOSTDMOUNTOPTIONS,
	KEY_HELP,
	KEY_VERSION,
};

#define MFS_OPT(t, p, v) { t, offsetof(struct mfsopts, p), v }

static struct fuse_opt mfs_opts_stage1[] = {
	FUSE_OPT_KEY("mfscfgfile=",    KEY_CFGFILE),
	FUSE_OPT_KEY("-c ",            KEY_CFGFILE),
	FUSE_OPT_END
};

static struct fuse_opt mfs_opts_stage2[] = {
	MFS_OPT("mfsmaster=%s", masterhost, 0),
	MFS_OPT("mfsport=%s", masterport, 0),
	MFS_OPT("mfsbind=%s", bindhost, 0),
	MFS_OPT("mfsproxy=%s", proxyhost, 0),
	MFS_OPT("mfssubfolder=%s", subfolder, 0),
	MFS_OPT("mfspassword=%s", password, 0),
	MFS_OPT("mfspassfile=%s", passfile, 0),
	MFS_OPT("mfsmd5pass=%s", md5pass, 0),
	MFS_OPT("mfspreflabels=%s", preferedlabels, 0),
	MFS_OPT("mfsrlimitnofile=%u", nofile, 0),
	MFS_OPT("mfsnice=%d", nice, 0),
	MFS_OPT("mfssuid", mfssuid, 1),
	MFS_OPT("mfsdev", mfsdev, 1),
#ifdef MFS_USE_MEMLOCK
	MFS_OPT("mfsmemlock", memlock, 1),
#endif
#ifdef MFS_USE_MALLOPT
	MFS_OPT("mfslimitarenas=%u", limitarenas, 0),
#endif
#if defined(__linux__) && defined(OOM_ADJUSTABLE)
	MFS_OPT("mfsallowoomkiller", allowoomkiller, 1),
#endif
	MFS_OPT("mfslogminlevel=%s", logminlevelstr, 0),
	MFS_OPT("mfslogelevateto=%s", logelevatetostr, 0),
#ifdef FUSE_ALLOWS_NOT_EMPTY_DIRS
	MFS_OPT("nonempty", nonempty, 1),
#endif
	MFS_OPT("mfswritecachesize=%u", writecachesize, 0),
	MFS_OPT("mfsreadaheadsize=%u", readaheadsize, 0),
	MFS_OPT("mfsreadaheadleng=%u", readaheadleng, 0),
	MFS_OPT("mfsreadaheadtrigger=%u", readaheadtrigger, 0),
	MFS_OPT("mfserroronlostchunk", erroronlostchunk, 1),
	MFS_OPT("mfserroronnospace", erroronnospace, 1),
	MFS_OPT("mfsioretries=%u", ioretries, 0),
	MFS_OPT("mfstimeout=%u", timeout, 0),
	MFS_OPT("mfslogretry=%u", logretry, 0),
	MFS_OPT("mfsdebug", debug, 1),
	MFS_OPT("mfsmeta", meta, 1),
	MFS_OPT("mfsflattrash", flattrash, 1),
	MFS_OPT("mfsdelayedinit", delayedinit, 1),
	MFS_OPT("mfsdonotrememberpassword", donotrememberpassword, 1),
	MFS_OPT("mfscachefiles", cachefiles, 1),
	MFS_OPT("mfsnoxattr", noxattrs, 1),
	MFS_OPT("mfsnoxattrs", noxattrs, 1),
	MFS_OPT("mfsnoposixlock", noposixlocks, 1),
	MFS_OPT("mfsnoposixlocks", noposixlocks, 1),
	MFS_OPT("mfsnobsdlock", nobsdlocks, 1),
	MFS_OPT("mfsnobsdlocks", nobsdlocks, 1),
	MFS_OPT("mfscachemode=%s", cachemode, 0),
	MFS_OPT("mfsmkdircopysgid=%u", mkdircopysgid, 0),
	MFS_OPT("mfssugidclearmode=%s", sugidclearmodestr, 0),
	MFS_OPT("mfsreaddirplusminto=%lf", readdirplusminto, 0),
	MFS_OPT("mfsattrcacheto=%lf", attrcacheto, 0),
	MFS_OPT("mfsxattrcacheto=%lf", xattrcacheto, 0),
	MFS_OPT("mfsentrycacheto=%lf", entrycacheto, 0),
	MFS_OPT("mfsdirentrycacheto=%lf", direntrycacheto, 0),
	MFS_OPT("mfsnegentrycacheto=%lf", negentrycacheto, 0),
	MFS_OPT("mfssymlinkcacheto=%lf", symlinkcacheto, 0),
	MFS_OPT("mfsgroupscacheto=%lf", groupscacheto, 0),
//	MFS_OPT("mfsaclsupport", xattraclsupport, 1),
	MFS_OPT("mfsfsyncmintime=%lf", fsyncmintime, 0),
	MFS_OPT("mfsfsyncbeforeclose", fsyncbeforeclose, 1),
	MFS_OPT("_netdev", netdev, 1),

	FUSE_OPT_KEY("-m",             KEY_META),
	FUSE_OPT_KEY("--meta",         KEY_META),
	FUSE_OPT_KEY("-H ",            KEY_HOST),
	FUSE_OPT_KEY("-P ",            KEY_PORT),
	FUSE_OPT_KEY("-B ",            KEY_BIND),
	FUSE_OPT_KEY("-L ",            KEY_PROXY),
	FUSE_OPT_KEY("-S ",            KEY_PATH),
	FUSE_OPT_KEY("-p",             KEY_PASSWORDASK),
	FUSE_OPT_KEY("--password",     KEY_PASSWORDASK),
	FUSE_OPT_KEY("-n",             KEY_NOSTDMOUNTOPTIONS),
	FUSE_OPT_KEY("--nostdopts",    KEY_NOSTDMOUNTOPTIONS),
	FUSE_OPT_KEY("-V",             KEY_VERSION),
	FUSE_OPT_KEY("--version",      KEY_VERSION),
	FUSE_OPT_KEY("-h",             KEY_HELP),
	FUSE_OPT_KEY("--help",         KEY_HELP),
	FUSE_OPT_END
};

static void usage(const char *progname) {
	FILE *fd;

#if FUSE_VERSION >= 30
	fd = stdout;
#else /* FUSE2 */
	fd = stderr;
#endif

	fprintf(fd,"usage: %s [HOST[:PORT]:[PATH]] [options] mountpoint\n",progname);
	fprintf(fd,"\n");
	fprintf(fd,"general options:\n");
	fprintf(fd,"    -o opt,[opt...]         mount options\n");
#if FUSE_USE_VERSION >= FUSE_MAKE_VERSION(3, 12)
	fprintf(fd,"    -h   --help             print help\n");
	fprintf(fd,"    -V   --version          print version\n");
	fprintf(fd,"    -d   -o debug           enable debug output (implies -f)\n");
	fprintf(fd,"    -f                      foreground operation\n");
	fprintf(fd,"    -s                      disable multi-threaded operation\n");
	fprintf(fd,"    -o clone_fd             use separate fuse device fd for each thread\n");
	fprintf(fd,"                            (may improve performance)\n");
	fprintf(fd,"    -o max_idle_threads     the maximum number of idle worker threads\n");
	fprintf(fd,"                            allowed (default: -1)\n");
	fprintf(fd,"    -o max_threads          the maximum number of worker threads\n");
	fprintf(fd,"                            allowed (default: 250)\n");
#else
#  if FUSE_VERSION >= 30
	fuse_cmdline_help();
#  else /* FUSE2 */
	fprintf(fd,"    -h   --help             print help\n");
	fprintf(fd,"    -V   --version          print version\n");
#  endif
#endif
	fprintf(fd,"\n");
	fprintf(fd,"MFS options:\n");
	fprintf(fd,"    -c CFGFILE                  equivalent to '-o mfscfgfile=CFGFILE'\n");
	fprintf(fd,"    -m   --meta                 equivalent to '-o mfsmeta'\n");
	fprintf(fd,"    -H HOST                     equivalent to '-o mfsmaster=HOST'\n");
	fprintf(fd,"    -P PORT                     equivalent to '-o mfsport=PORT'\n");
	fprintf(fd,"    -B IP                       equivalent to '-o mfsbind=IP'\n");
	fprintf(fd,"    -L IP                       equivalent to '-o mfsproxy=IP'\n");
	fprintf(fd,"    -S PATH                     equivalent to '-o mfssubfolder=PATH'\n");
	fprintf(fd,"    -p   --password             similar to '-o mfspassword=PASSWORD', but show prompt and ask user for password\n");
	fprintf(fd,"    -n   --nostdopts            do not add standard MFS mount options: '-o " DEFAULT_OPTIONS "'\n");
#ifdef FUSE_ALLOWS_NOT_EMPTY_DIRS
	fprintf(fd,"    -o nonempty                 allow to mount MFS in nonempty directory\n");
#endif
	fprintf(fd,"    -o mfscfgfile=CFGFILE       load some mount options from external file (if not specified then use default file: " ETC_PATH "/mfs/mfsmount.cfg or " ETC_PATH "/mfsmount.cfg)\n");
	fprintf(fd,"    -o mfsdebug                 print some debugging information\n");
	fprintf(fd,"    -o mfsmeta                  mount meta filesystem (trash etc.)\n");
	fprintf(fd,"    -o mfsflattrash             use flat trash structure in meta\n");
	fprintf(fd,"    -o mfsdelayedinit           connection with master is done in background - with this option mount can be run without network (good for being run from fstab / init scripts etc.)\n");
#if defined(__linux__)
	fprintf(fd,"    -o mfsmkdircopysgid=N       sgid bit should be copied during mkdir operation (default: 1)\n");
#else
	fprintf(fd,"    -o mfsmkdircopysgid=N       sgid bit should be copied during mkdir operation (default: 0)\n");
#endif
#if defined(DEFAULT_SUGID_CLEAR_MODE_EXT)
	fprintf(fd,"    -o mfssugidclearmode=SMODE  set sugid clear mode (see below ; default: EXT)\n");
#elif defined(DEFAULT_SUGID_CLEAR_MODE_BSD)
	fprintf(fd,"    -o mfssugidclearmode=SMODE  set sugid clear mode (see below ; default: BSD)\n");
#elif defined(DEFAULT_SUGID_CLEAR_MODE_OSX)
	fprintf(fd,"    -o mfssugidclearmode=SMODE  set sugid clear mode (see below ; default: OSX)\n");
#else
	fprintf(fd,"    -o mfssugidclearmode=SMODE  set sugid clear mode (see below ; default: NEVER)\n");
#endif
#if defined(__FreeBSD__)
	fprintf(fd,"    -o mfscachemode=CMODE       set cache mode (see below ; default: FBSDAUTO)\n");
#else
	fprintf(fd,"    -o mfscachemode=CMODE       set cache mode (see below ; default: AUTO)\n");
#endif
	fprintf(fd,"    -o mfscachefiles            (deprecated) equivalent to '-o mfscachemode=YES'\n");
	fprintf(fd,"    -o mfsreaddirplusminto=SEC  set minimal entry/attributes cache timeout for readdirplus in seconds (default: 0.0001)\n");
	fprintf(fd,"    -o mfsattrcacheto=SEC       set attributes cache timeout in seconds (default: 1.0)\n");
	fprintf(fd,"    -o mfsxattrcacheto=SEC      set extended attributes (xattr) cache timeout in seconds (default: 30.0)\n");
	fprintf(fd,"    -o mfsentrycacheto=SEC      set file entry cache timeout in seconds (default: 0.0)\n");
	fprintf(fd,"    -o mfsdirentrycacheto=SEC   set directory entry cache timeout in seconds (default: 1.0)\n");
	fprintf(fd,"    -o mfsnegentrycacheto=SEC   set negative entry cache timeout in seconds (default: 0.0)\n");
	fprintf(fd,"    -o mfssymlinkcacheto=SEC    set symbolic link cache timeout in seconds (default: 300.0)\n");
	fprintf(fd,"    -o mfsgroupscacheto=SEC     set supplementary groups cache timeout in seconds (default: 300.0)\n");
	fprintf(fd,"    -o mfsrlimitnofile=N        on startup mfsmount tries to change number of descriptors it can simultaneously open (default: 100000)\n");
	fprintf(fd,"    -o mfsnice=N                on startup mfsmount tries to change his 'nice' value (default: -19)\n");
#ifdef MFS_USE_MEMLOCK
	fprintf(fd,"    -o mfsmemlock               try to lock memory\n");
#endif
#ifdef MFS_USE_MALLOPT
	fprintf(fd,"    -o mfslimitarenas=N         if N>0 then limit glibc malloc arenas (default: 4)\n");
#endif
#if defined(__linux__) && defined(OOM_ADJUSTABLE)
	fprintf(fd,"    -o mfsallowoomkiller        do not disable out of memory killer\n");
#endif
	fprintf(fd,"    -o mfslogminlevel=LEVEL     minimal message level to log ([D]EBUG,[I]NFO,[N]OTICE,[W]ARNING or [E]RROR - default is INFO)\n");
	fprintf(fd,"    -o mfslogelevateto=LEVEL    send messages with log level lower than LEVEL to syslog as LEVEL (levels as above - default in NOTICE)\n");
	fprintf(fd,"    -o mfsfsyncmintime=SEC      force fsync before last file close when file was opened/created at least SEC seconds earlier (default: 0.0 - always do fsync before close)\n");
	fprintf(fd,"    -o mfswritecachesize=N      define size of write cache in MiB (default: 256)\n");
	fprintf(fd,"    -o mfsreadaheadsize=N       define size of all read ahead buffers in MiB (default: 256)\n");
	fprintf(fd,"    -o mfsreadaheadleng=N       define amount of bytes to be additionally read (default: 1048576)\n");
	fprintf(fd,"    -o mfsreadaheadtrigger=N    define amount of bytes read sequentially that turns on read ahead (default: 10 * mfsreadaheadleng)\n");
	fprintf(fd,"    -o mfserroronlostchunk      when all known chunkservers are connected to the master and the required chunk is missing then immediately finish I/O and return an error\n");
	fprintf(fd,"    -o mfserroronnospace        when all known chunkservers are connected to the master and there is no free space then immediately finish I/O and return an error\n");
	fprintf(fd,"    -o mfsioretries=N           define number of retries before I/O error is returned (default: 30)\n");
	fprintf(fd,"    -o mfstimeout=N             define maximum timeout in seconds before I/O error is returned (default: 0 - which means no timeout)\n");
	fprintf(fd,"    -o mfslogretry=N            define minimal retry counter on which system will start log I/O messages (default: 5)\n");
	fprintf(fd,"    -o mfsmaster=HOST           define mfsmaster location (default: " DEFAULT_MASTERNAME ")\n");
	fprintf(fd,"    -o mfsport=PORT             define mfsmaster port number (default: " DEFAULT_MASTER_CLIENT_PORT ")\n");
	fprintf(fd,"    -o mfsbind=IP               define source ip address for connections (default: NOT DEFINED - chosen automatically by OS)\n");
	fprintf(fd,"    -o mfsproxy=IP              define listen ip address of local master proxy for communication with tools (default: 127.0.0.1)\n");
	fprintf(fd,"    -o mfssubfolder=PATH        define subfolder to mount as root (default: /)\n");
	fprintf(fd,"    -o mfspassword=PASSWORD     authenticate to mfsmaster with given password\n");
	fprintf(fd,"    -o mfspassfile=FILENAME     authenticate to mfsmaster with password from given file\n");
	fprintf(fd,"    -o mfsmd5pass=MD5           authenticate to mfsmaster using directly given md5 (only if mfspassword is not defined)\n");
	fprintf(fd,"    -o mfsdonotrememberpassword do not remember password in memory - more secure, but when session is lost then new session is created without password\n");
	fprintf(fd,"    -o mfspreflabels=LABELEXPR  specify preferred labels for choosing chunkservers during I/O\n");
	fprintf(fd,"    -o mfsnoxattrs              turn off xattr support\n");
#if FUSE_VERSION >= 26
	fprintf(fd,"    -o mfsnoposixlocks          turn off support for global posix locks (lockf + ioctl) - locks will work locally\n");
#endif
#if FUSE_VERSION >= 29
	fprintf(fd,"    -o mfsnobsdlocks            turn off support for global BSD locks (flock) - locks will work locally\n");
#endif
	fprintf(fd,"\n");
	fprintf(fd,"CMODE can be set to:\n");
	fprintf(fd,"    DIRECT                      forces direct io (bypasses cache)\n");
	fprintf(fd,"    NO,NONE or NEVER            never allow files data to be kept in cache (safest but can reduce efficiency)\n");
	fprintf(fd,"    YES or ALWAYS               always allow files data to be kept in cache (dangerous)\n");
	fprintf(fd,"    AUTO                        file cache is managed by mfsmaster automatically (should be very safe and efficient)\n");
#if defined(__FreeBSD__)
	fprintf(fd,"    FBSDAUTO                    AUTO, but if the system detects a kernel that might have problems with AUTO mode it falls back to DIRECT mode\n");
#endif
	fprintf(fd,"\n");
	fprintf(fd,"SMODE can be set to:\n");
	fprintf(fd,"    NEVER                       MFS will not change suid and sgid bit on chown\n");
	fprintf(fd,"    ALWAYS                      clear suid and sgid on every chown - safest operation\n");
	fprintf(fd,"    OSX                         standard behavior in OS X and Solaris (chown made by unprivileged user clear suid and sgid)\n");
	fprintf(fd,"    BSD                         standard behavior in *BSD systems (like in OSX, but only when something is really changed)\n");
	fprintf(fd,"    EXT                         standard behavior in most file systems on Linux (directories not changed, others: suid cleared always, sgid only when group exec bit is set)\n");
	fprintf(fd,"    XFS                         standard behavior in XFS on Linux (like EXT but directories are changed by unprivileged users)\n");
	fprintf(fd,"SMODE extra info:\n");
	fprintf(fd,"    btrfs,ext2,ext3,ext4,hfs[+],jfs,ntfs and reiserfs on Linux work as 'EXT'.\n");
	fprintf(fd,"    Only xfs on Linux works a little different. Beware that there is a strange\n");
	fprintf(fd,"    operation - chown(-1,-1) which is usually converted by a kernel into something\n");
	fprintf(fd,"    like 'chmod ug-s', and therefore can't be controlled by MFS as 'chown'\n");
	fprintf(fd,"\n");
	fprintf(fd,"LABELEXPR grammar:\n");
	fprintf(fd,"    LABELEXPR -> S ';' LABELEXPR | S\n");
	fprintf(fd,"    S -> S '+' M | M\n");
	fprintf(fd,"    M -> M L | L\n");
	fprintf(fd,"    L -> 'a' .. 'z' | 'A' .. 'Z' | '(' S ')' | '[' S ']'\n");
	fprintf(fd,"\n");
	fprintf(fd,"    Subexpressions should be placed in priority order.\n");
	fprintf(fd,"    Up to nine subexpressions (priorities) can be specified.\n");
	fprintf(fd,"\n");
}

static void mfs_opt_parse_cfg_file(const char *filename,int optional,struct fuse_args *outargs) {
	FILE *fd;
	char *lbuff,*p;
	size_t lbsize;

	fd = fopen(filename,"r");
	if (fd==NULL) {
		if (optional==0) {
			if (errno==ENOENT) {
				fprintf(stderr,"cfg file (%s) doesn't exist\n",filename);
			} else {
				fprintf(stderr,"can't open cfg file (%s), error: %s\n",filename,strerr(errno));
			}
			abort();
		}
		return;
	}
	lbsize = 1000;
	lbuff = malloc(lbsize);
	custom_cfg = 1;
	while (getline(&lbuff,&lbsize,fd)!=-1) {
		if (lbuff[0]!='#' && lbuff[0]!=';') {
			lbuff[999]=0;
			for (p = lbuff ; *p ; p++) {
				if (*p=='\r' || *p=='\n') {
					*p=0;
					break;
				}
			}
			p--;
			while (p>=lbuff && (*p==' ' || *p=='\t')) {
				*p=0;
				p--;
			}
			p = lbuff;
			while (*p==' ' || *p=='\t') {
				p++;
			}
			if (*p) {
//				printf("add option: %s\n",p);
				if (*p=='-') {
					fuse_opt_add_arg(outargs,p);
				} else if (*p=='/') {
					if (defaultmountpoint) {
						free(defaultmountpoint);
					}
					defaultmountpoint = strdup(p);
				} else {
					fuse_opt_add_arg(outargs,"-o");
					fuse_opt_add_arg(outargs,p);
				}
			}
		}
	}
	free(lbuff);
	fclose(fd);
}

static int mfs_opt_proc_stage1(void *data, const char *arg, int key, struct fuse_args *outargs) {
	struct fuse_args *defargs = (struct fuse_args*)data;
	(void)outargs;

	if (key==KEY_CFGFILE) {
		if (memcmp(arg,"mfscfgfile=",11)==0) {
			mfs_opt_parse_cfg_file(arg+11,0,defargs);
		} else if (arg[0]=='-' && arg[1]=='c') {
			mfs_opt_parse_cfg_file(arg+2,0,defargs);
		}
		return 0;
	}
	return 1;
}

// return value:
//   0 - discard this arg
//   1 - keep this arg for future processing
static int mfs_opt_proc_stage2(void *data, const char *arg, int key, struct fuse_args *outargs) {
	(void)data;

	switch (key) {
	case FUSE_OPT_KEY_OPT:
		return 1;
	case FUSE_OPT_KEY_NONOPT:
		return 1;
	case KEY_HOST:
		if (mfsopts.masterhost!=NULL) {
			free(mfsopts.masterhost);
		}
		mfsopts.masterhost = strdup(arg+2);
		return 0;
	case KEY_PORT:
		if (mfsopts.masterport!=NULL) {
			free(mfsopts.masterport);
		}
		mfsopts.masterport = strdup(arg+2);
		return 0;
	case KEY_BIND:
		if (mfsopts.bindhost!=NULL) {
			free(mfsopts.bindhost);
		}
		mfsopts.bindhost = strdup(arg+2);
		return 0;
	case KEY_PROXY:
		if (mfsopts.proxyhost!=NULL) {
			free(mfsopts.proxyhost);
		}
		mfsopts.proxyhost = strdup(arg+2);
		return 0;
	case KEY_PATH:
		if (mfsopts.subfolder!=NULL) {
			free(mfsopts.subfolder);
		}
		mfsopts.subfolder = strdup(arg+2);
		return 0;
	case KEY_PASSWORDASK:
		mfsopts.passwordask = 1;
		return 0;
	case KEY_META:
		mfsopts.meta = 1;
		return 0;
	case KEY_NOSTDMOUNTOPTIONS:
		mfsopts.nostdmountoptions = 1;
		return 0;
	case KEY_VERSION:
		fprintf(stderr, "MFS version: %s ; build: %s\n",VERSSTR,STR(BUILDNO));
#if FUSE_VERSION >= 30
		fuse_lowlevel_version();
#else
		{
			struct fuse_args helpargs = FUSE_ARGS_INIT(0, NULL);

			fuse_opt_add_arg(&helpargs,outargs->argv[0]);
			fuse_opt_add_arg(&helpargs,"--version");
			fuse_parse_cmdline(&helpargs,NULL,NULL,NULL);
			fuse_mount("",&helpargs);
		}
#endif
		exit(0);
	case KEY_HELP:
		usage(outargs->argv[0]);
#if FUSE_VERSION >= 30
		printf("fuse lowlevel options:\n");
		fuse_lowlevel_help();
#else
		{
			struct fuse_args helpargs = FUSE_ARGS_INIT(0, NULL);

			fuse_opt_add_arg(&helpargs,outargs->argv[0]);
			fuse_opt_add_arg(&helpargs,"-ho");
			fuse_parse_cmdline(&helpargs,NULL,NULL,NULL);
			fuse_mount("",&helpargs);
		}
#endif
		exit(1);
	default:
		fprintf(stderr, "internal error\n");
		abort();
	}
}

static uint8_t fuse_init_set = 0;
static uint32_t fuse_proto_major = 0;
static uint32_t fuse_proto_minor = 0;
#if FUSE_VERSION >= 28
static uint32_t fuse_capable = 0;
static uint32_t fuse_defaults = 0;
static uint32_t fuse_want = 0;
#endif

static void mfs_fsinit (void *userdata, struct fuse_conn_info *conn) {
	int *piped = (int*)userdata;
	char s;

#if FUSE_VERSION >= 28
	fuse_defaults = conn->want;
#endif
#if FUSE_VERSION >= 30

//	conn->max_write - default should be set to maximum value, so we don't want to decrease it
	conn->max_read = 0; // we do not have limit
//	conn->max_readahead - same as with max_write

// FUSE_CAP_ASYNC_READ (on)
// FUSE_CAP_POSIX_LOCKS (on)
// FUSE_CAP_ATOMIC_O_TRUNC (on)
// FUSE_CAP_EXPORT_SUPPORT (off)
// FUSE_CAP_DONT_MASK (off)
// FUSE_CAP_SPLICE_WRITE (off)
// FUSE_CAP_SPLICE_MOVE (off)
// FUSE_CAP_SPLICE_READ (on)
// FUSE_CAP_FLOCK_LOCKS (on)
// FUSE_CAP_IOCTL_DIR (on)
// FUSE_CAP_AUTO_INVAL_DATA (on)
// FUSE_CAP_READDIRPLUS (on)
// FUSE_CAP_READDIRPLUS_AUTO (on)
// FUSE_CAP_ASYNC_DIO (on)
// FUSE_CAP_WRITEBACK_CACHE (off)
// FUSE_CAP_NO_OPEN_SUPPORT (doesn't matter)
// FUSE_CAP_PARALLEL_DIROPS (on)
// FUSE_CAP_POSIX_ACL (off)
// FUSE_CAP_HANDLE_KILLPRIV (on)

// ensure that FUSE_CAP_ASYNC_READ is on
#ifdef FUSE_CAP_ASYNC_READ
	conn->want |= FUSE_CAP_ASYNC_READ;
#endif
// turn on FUSE_CAP_ATOMIC_O_TRUNC
#ifdef FUSE_CAP_ATOMIC_O_TRUNC
	conn->want |= FUSE_CAP_ATOMIC_O_TRUNC;
#endif
// turn on FUSE_CAP_EXPORT_SUPPORT (we do support lookups of "." and "..")
#ifdef FUSE_CAP_EXPORT_SUPPORT
	conn->want |= FUSE_CAP_EXPORT_SUPPORT;
#endif
// turn on CAP_DONT_MASK
#ifdef FUSE_CAP_DONT_MASK
	conn->want |= FUSE_CAP_DONT_MASK;
#endif
// turn off SPLICE flags - as for now we don't support them
#ifdef FUSE_CAP_SPLICE_WRITE
	conn->want &= ~FUSE_CAP_SPLICE_WRITE;
#endif
#ifdef FUSE_CAP_SPLICE_MOVE
	conn->want &= ~FUSE_CAP_SPLICE_MOVE;
#endif
#ifdef FUSE_CAP_SPLICE_READ
	conn->want &= ~FUSE_CAP_SPLICE_READ;
#endif
// ignore FUSE_CAP_IOCTL_DIR - we do not use ioctl's, so leave default
// turn off FUSE_CAP_AUTO_INVAL_DATA - we have to check it later, but likely it will highly decrease efficiency
#ifdef FUSE_CAP_AUTO_INVAL_DATA
	conn->want &= ~FUSE_CAP_AUTO_INVAL_DATA;
#endif
// turn on FUSE_CAP_READDIRPLUS and FUSE_CAP_READDIRPLUS_AUTO, but not for "meta" filesystem
	if (mfsopts.meta) {
#ifdef FUSE_CAP_READDIRPLUS
		conn->want &= ~FUSE_CAP_READDIRPLUS;
#endif
#ifdef FUSE_CAP_READDIRPLUS_AUTO
		conn->want &= ~FUSE_CAP_READDIRPLUS_AUTO;
#endif
	} else {
#ifdef FUSE_CAP_READDIRPLUS
		conn->want |= FUSE_CAP_READDIRPLUS;
#endif
#ifdef FUSE_CAP_READDIRPLUS_AUTO
		conn->want |= FUSE_CAP_READDIRPLUS_AUTO;
#endif
	}
// turn on async direct requests
#ifdef FUSE_CAP_ASYNC_DIO
	conn->want |= FUSE_CAP_ASYNC_DIO;
#endif
// turn off write back cache - we do that on our side, and it introduces posix incompatibilities in the kernel
#ifdef FUSE_CAP_WRITEBACK_CACHE
	conn->want &= ~FUSE_CAP_WRITEBACK_CACHE;
#endif
// turn on parallel directory ops
#ifdef FUSE_CAP_PARALLEL_DIROPS
	conn->want |= FUSE_CAP_PARALLEL_DIROPS;
#endif
// turn off FUSE_CAP_POSIX_ACL - we are doing all checks on our side
#ifdef FUSE_CAP_POSIX_ACL
	conn->want &= ~FUSE_CAP_POSIX_ACL;
#endif
// turn off FUSE_CAP_HANDLE_KILLPRIV - we have to implement it first
#ifdef FUSE_CAP_HANDLE_KILLPRIV
	conn->want &= ~FUSE_CAP_HANDLE_KILLPRIV;
#endif
// locks
#ifdef FUSE_CAP_FLOCK_LOCKS
	if (mfsopts.nobsdlocks==0) {
		conn->want |= FUSE_CAP_FLOCK_LOCKS;
	} else {
		conn->want &= ~FUSE_CAP_FLOCK_LOCKS;
	}
#endif
#ifdef FUSE_CAP_POSIX_LOCKS
	if (mfsopts.noposixlocks==0) {
		conn->want |= FUSE_CAP_POSIX_LOCKS;
	} else {
		conn->want &= ~FUSE_CAP_POSIX_LOCKS;
	}
#endif
	conn->want &= conn->capable; // we don't want to request things that kernel can't do
//	conn->max_background - leave default
//	conn->congestion_threshold - leave default
	conn->time_gran = 1000000000;

#else /* FUSE2 */

	conn->max_write = 131072;
	conn->max_readahead = 131072;
#if defined(FUSE_CAP_BIG_WRITES) || defined(FUSE_CAP_DONT_MASK) || defined(FUSE_CAP_FLOCK_LOCKS) || defined(FUSE_CAP_POSIX_LOCKS)
	conn->want = 0;
#endif
#ifdef FUSE_CAP_BIG_WRITES
	conn->want |= FUSE_CAP_BIG_WRITES;
#endif
#ifdef FUSE_CAP_DONT_MASK
	conn->want |= FUSE_CAP_DONT_MASK;
#endif
#ifdef FUSE_CAP_FLOCK_LOCKS
	if (mfsopts.nobsdlocks==0) {
		conn->want |= FUSE_CAP_FLOCK_LOCKS;
	}
#endif
#ifdef FUSE_CAP_POSIX_LOCKS
	if (mfsopts.noposixlocks==0) {
		conn->want |= FUSE_CAP_POSIX_LOCKS;
	}
#endif
#endif /* FUSE2/3 */

#if defined(__FreeBSD__)
	if (conn->proto_major>7 || (conn->proto_major==7 && conn->proto_minor>=23)) { // This is "New" Fuse introduced in FBSD 12.1 with many fixes - we want to change our default behaviour
		mfs_freebsd_workarounds(0);
//		fs_set_working_flags(WFLAG_INVALIDATE_CACHE);
	} else {
		mfs_freebsd_workarounds(1);
//		fs_clr_working_flags(WFLAG_INVALIDATE_CACHE);
	}
#endif
	fuse_proto_major = conn->proto_major;
	fuse_proto_minor = conn->proto_minor;
#if FUSE_VERSION >= 28
	fuse_capable = conn->capable;
	fuse_want = conn->want;
#endif
	fuse_init_set = 1;

#if FUSE_VERSION >= 28
# if defined(__FreeBSD__)
	if (conn->proto_major>7 || (conn->proto_major==7 && conn->proto_minor>=23)) {
		fs_set_working_flags(WFLAG_INVALIDATE_CACHE);
	} else {
		fs_clr_working_flags(WFLAG_INVALIDATE_CACHE);
	}
# else
#  if defined(__linux__)
	fs_set_working_flags(WFLAG_INVALIDATE_CACHE);
#  else /* apple - assumed that cache invalidation doesn't work well in macos fuse implementation */
	fs_clr_working_flags(WFLAG_INVALIDATE_CACHE);
#  endif
# endif
#else
	fs_clr_working_flags(WFLAG_INVALIDATE_CACHE);
#endif

	if (piped[1]>=0) {
		s=0;
		if (write(piped[1],&s,1)!=1) {
			mfs_log(MFSLOG_SYSLOG,MFSLOG_WARNING,"pipe write error: %s",strerr(errno));
		}
		close(piped[1]);
	}
}

static uint8_t params_sesflags = 0;
static uint16_t params_umaskval = 0;
static uint32_t params_maprootuid = 0;
static uint32_t params_maprootgid = 0;
static uint32_t params_mapalluid = 0;
static uint32_t params_mapallgid = 0;
static int32_t params_sclassgroups = -1;
static uint8_t params_mingoal = 0;
static uint8_t params_maxgoal = 0;
static uint32_t params_mintrashretention = 0;
static uint32_t params_maxtrashretention = 0;
static uint32_t params_disables = 0;

void main_setparams(uint8_t sesflags,uint16_t umaskval,uint32_t maprootuid,uint32_t maprootgid,uint32_t mapalluid,uint32_t mapallgid,int32_t sclassgroups,uint8_t mingoal,uint8_t maxgoal,uint32_t mintrashretention,uint32_t maxtrashretention,uint32_t disables) {
	params_sesflags = sesflags;
	params_umaskval = umaskval;
	params_maprootuid = maprootuid;
	params_maprootgid = maprootgid;
	params_mapalluid = mapalluid;
	params_mapallgid = mapallgid;
	params_sclassgroups = sclassgroups;
	params_mingoal = mingoal;
	params_maxgoal = maxgoal;
	params_mintrashretention = mintrashretention;
	params_maxtrashretention = maxtrashretention;
	params_disables = disables;
}

uint32_t main_snprint_parameters(char *buff,uint32_t size) {
	uint32_t leng = 0;

#define bprintf(...) { if (leng<size) leng+=snprintf(buff+leng,size-leng,__VA_ARGS__); }
#define NOTNULL(a) (((a)==NULL)?"(not defined)":(a))
#define DIRECTOPT(name,string) bprintf(name ": %s\n",string);
#define BOOLOPT(name,opt) bprintf(name ": %s\n",(mfsopts.opt)?"TRUE":"FALSE");
#define STROPT(name,opt) bprintf(name ": %s\n",NOTNULL(mfsopts.opt));
#define NUMOPT(name,format,opt) bprintf(name ": %" format "\n",(mfsopts.opt));

	STROPT("mfsmaster",masterhost);
	DIRECTOPT("working_masterip",fs_get_current_masterstrip());
	STROPT("mfsport",masterport);
	bprintf("working_masterport: %"PRIu16"\n",fs_get_current_masterport());
	STROPT("mfsbind",bindhost);
	DIRECTOPT("working_bindip",fs_get_current_srcstrip());
	STROPT("mfsproxy",proxyhost);
	STROPT("mfssubfolder",subfolder);
	STROPT("mfspassword",password);
	STROPT("mfspassfile",passfile);
	STROPT("mfsmd5pass",md5pass);
	STROPT("mfspreflabels",preferedlabels);
	NUMOPT("mfsrlimitnofile","u",nofile);
	NUMOPT("mfsnice","d",nice);
	BOOLOPT("mfssuid",mfssuid);
	BOOLOPT("mfsdev",mfsdev);
#ifdef MFS_USE_MEMLOCK
	BOOLOPT("mfsmemlock",memlock);
#endif
#ifdef MFS_USE_MALLOPT
	NUMOPT("mfslimitarenas","u",limitarenas);
#endif
#if defined(__linux__) && defined(OOM_ADJUSTABLE)
	BOOLOPT("mfsallowoomkiller",allowoomkiller);
#endif
	DIRECTOPT("mfslogminlevel",
			(mfsopts.logminlevel==MFSLOG_DEBUG)?"DEBUG":
			(mfsopts.logminlevel==MFSLOG_INFO)?"INFO":
			(mfsopts.logminlevel==MFSLOG_NOTICE)?"NOTICE":
			(mfsopts.logminlevel==MFSLOG_WARNING)?"WARNING":
			(mfsopts.logminlevel==MFSLOG_ERR)?"ERROR":
			"(unknown value)");
	DIRECTOPT("mfslogelevateto",
			(mfsopts.logelevateto==MFSLOG_DEBUG)?"DEBUG":
			(mfsopts.logelevateto==MFSLOG_INFO)?"INFO":
			(mfsopts.logelevateto==MFSLOG_NOTICE)?"NOTICE":
			(mfsopts.logelevateto==MFSLOG_WARNING)?"WARNING":
			(mfsopts.logelevateto==MFSLOG_ERR)?"ERROR":
			"(unknown value)");
#ifdef FUSE_ALLOWS_NOT_EMPTY_DIRS
	BOOLOPT("nonempty",nonempty);
#endif
	NUMOPT("mfswritecachesize","u",writecachesize);
	NUMOPT("mfsreadaheadsize","u",readaheadsize);
	NUMOPT("mfsreadaheadleng","u",readaheadleng);
	NUMOPT("mfsreadaheadtrigger","u",readaheadtrigger);
	BOOLOPT("mfserroronlostchunk",erroronlostchunk);
	BOOLOPT("mfserroronnospace",erroronnospace);
	NUMOPT("mfsioretries","u",ioretries);
	NUMOPT("mfstimeout","u",timeout);
	NUMOPT("mfslogretry","u",logretry);
	BOOLOPT("mfsdebug",debug);
	BOOLOPT("mfsmeta",meta);
	BOOLOPT("mfsflattrash",flattrash);
	BOOLOPT("mfsdelayedinit",delayedinit);
	BOOLOPT("mfsdonotrememberpassword",donotrememberpassword);
	BOOLOPT("mfscachefiles",cachefiles);
	BOOLOPT("mfsnoxattrs",noxattrs);
	BOOLOPT("mfsnoposixlocks",noposixlocks);
	BOOLOPT("mfsnobsdlocks",nobsdlocks);
	NUMOPT("mfsmkdircopysgid","u",mkdircopysgid);
	NUMOPT("mfsreaddirplusminto",".3lf",readdirplusminto);
	NUMOPT("mfsattrcacheto",".3lf",attrcacheto);
	NUMOPT("mfsxattrcacheto",".3lf",xattrcacheto);
	NUMOPT("mfsentrycacheto",".3lf",entrycacheto);
	NUMOPT("mfsdirentrycacheto",".3lf",direntrycacheto);
	NUMOPT("mfsnegentrycacheto",".3lf",negentrycacheto);
	NUMOPT("mfssymlinkcacheto",".3lf",symlinkcacheto);
	NUMOPT("mfsgroupscacheto",".3lf",groupscacheto);
	NUMOPT("mfsfsyncmintime",".3lf",fsyncmintime);
	BOOLOPT("mfsfsyncbeforeclose",fsyncbeforeclose);
	STROPT("mfscachemode",cachemode);
	DIRECTOPT("working_keep_cache_mode",
			(mfsopts.keepcache==0)?"AUTO":
			(mfsopts.keepcache==1)?"YES":
			(mfsopts.keepcache==2)?"NO":
			(mfsopts.keepcache==3)?"DIRECT":
			(mfsopts.keepcache==4)?"FBSDAUTO":
			"(unknown value)");
	STROPT("mfssugidclearmode",sugidclearmodestr);
	DIRECTOPT("working_sugid_clear_mode",
			(mfsopts.sugidclearmode==SUGID_CLEAR_MODE_NEVER)?"NEVER":
			(mfsopts.sugidclearmode==SUGID_CLEAR_MODE_ALWAYS)?"ALWAYS":
			(mfsopts.sugidclearmode==SUGID_CLEAR_MODE_OSX)?"OSX":
			(mfsopts.sugidclearmode==SUGID_CLEAR_MODE_BSD)?"BSD":
			(mfsopts.sugidclearmode==SUGID_CLEAR_MODE_EXT)?"EXT":
			(mfsopts.sugidclearmode==SUGID_CLEAR_MODE_XFS)?"XFS":
			"(unknown value)");
	DIRECTOPT("no_std_mount_options",(mfsopts.nostdmountoptions)?"TRUE":"FALSE");
	bprintf("master_sesflags: %"PRIu8"\n",params_sesflags);
	bprintf("master_umaskval: 0%03"PRIo16"\n",params_umaskval);
	bprintf("master_maproot: %"PRIu32":%"PRIu32"\n",params_maprootuid,params_maprootgid);
	bprintf("master_mapall: %"PRIu32":%"PRIu32"\n",params_mapalluid,params_mapallgid);
	if (params_sclassgroups>=0) {
		bprintf("master_sclassgroups: 0x%04"PRIX16"\n",(uint16_t)params_sclassgroups);
	} else {
		bprintf("master_goallimit: %"PRIu8":%"PRIu8"\n",params_mingoal,params_maxgoal);
	}
	bprintf("master_trashlimit: %"PRIu32":%"PRIu32"\n",params_mintrashretention,params_maxtrashretention);
	bprintf("master_disables: 0x%08"PRIX32"\n",params_disables);
	{
		uint32_t mver = master_version();
		if (mver>0) {
			bprintf("moosefs_master_version: %u.%u.%u%s\n",(mver>>16),(mver>>8)&0xFF,(mver>>1)&0x7F,(mver&1)?"-pro":"");
		}
	}
	bprintf("moosefs_mount_version: %s\n",VERSSTR);
	bprintf("moosefs_mount_build: %u\n",BUILDNO);
#if FUSE_VERSION>=100
	bprintf("compiled_with_fuse: %u.%u\n",((FUSE_VERSION)/100),((FUSE_VERSION)%100));
#else
	bprintf("compiled_with_fuse: %u.%u\n",((FUSE_VERSION)/10),((FUSE_VERSION)%10));
#endif
#if HAVE_FUSE_VERSION
	{
		int libver = fuse_version();
		if (libver>=100) {
			bprintf("fuse_library_version: %"PRId32".%"PRId32"\n",libver/100,libver%100);
		} else {
			bprintf("fuse_library_version: %"PRId32".%"PRId32"\n",libver/10,libver%10);
		}
	}
#endif
	if (fuse_init_set) {
		bprintf("kernel_fuse_protocol: %"PRIu32".%"PRIu32"\n",fuse_proto_major,fuse_proto_minor);
#if FUSE_VERSION >= 28
		bprintf("kernel_capability_mask: 0x%"PRIX32"\n",fuse_capable);
		bprintf("kernel_defaults_mask: 0x%"PRIX32"\n",fuse_defaults);
		bprintf("kernel_working_mask: 0x%"PRIX32"\n",fuse_want);
#endif
	}
	bprintf("fuse_cfg_clone_fd: %d\n",fuse_cfg_clone_fd);
	bprintf("fuse_cfg_max_idle_threads: %d\n",fuse_cfg_max_idle_threads);
#if FUSE_USE_VERSION >= FUSE_MAKE_VERSION(3, 12)
	bprintf("fuse_cfg_max_threads: %d\n",fuse_cfg_max_threads);
#endif
	return leng;
}

uint32_t main_kernelversion(void) {
#ifdef MFS_GET_KERNEL_VERSION
	uint32_t maj,min;
	const char *r;
	struct utsname utsn;

	maj = 0;
	min = 0;
	if (uname(&utsn)<0) {
		fprintf(stderr,"uname error: %s\n",strerr(errno));
		return 0;
	}
	r = utsn.release;
	if (r==NULL) {
		fprintf(stderr,"uname error: (release is NULL)\n");
		return 0;
	}
	while (*r>='0' && *r<='9') {
		maj *= 10;
		maj += (*r)-'0';
		r++;
	}
	if (*r=='.') {
		r++;
		while (*r>='0' && *r<='9') {
			min *= 10;
			min += (*r)-'0';
			r++;
		}
	}
	if (maj>0xFFFF) {
		maj = 0xFFFF;
	}
	if (min>0xFFFF) {
		min = 0xFFFF;
	}
	return maj * 0x10000 + min;
#else
	return 0;
#endif
}

#if FUSE_VERSION >= 30
int mainloop(struct fuse_args *args,struct fuse_cmdline_opts *cmdopts) {
#else
int mainloop(struct fuse_args *args,const char* mp,int mt,int fg) {
#endif
	struct fuse_session *se;
#if FUSE_VERSION < 30
	/* FUSE2 */
	struct fuse_chan *ch;
#endif
	struct rlimit rls;
	int piped[2];
	char s;
	int err;
	int i;
	md5ctx ctx;
	uint8_t md5pass[16];


	if (mfsopts.passwordask && mfsopts.password==NULL && mfsopts.md5pass==NULL) {
		mfsopts.password = getpass("MFS Password:");
	}
	if (mfsopts.password) {
		md5_init(&ctx);
		md5_update(&ctx,(uint8_t*)(mfsopts.password),strlen(mfsopts.password));
		md5_final(md5pass,&ctx);
		memset(mfsopts.password,0,strlen(mfsopts.password));
	} else if (mfsopts.md5pass) {
		uint8_t *p = (uint8_t*)(mfsopts.md5pass);
		for (i=0 ; i<16 ; i++) {
			if (*p>='0' && *p<='9') {
				md5pass[i]=(*p-'0')<<4;
			} else if (*p>='a' && *p<='f') {
				md5pass[i]=(*p-'a'+10)<<4;
			} else if (*p>='A' && *p<='F') {
				md5pass[i]=(*p-'A'+10)<<4;
			} else {
				fprintf(stderr,"bad md5 definition (md5 should be given as 32 hex digits)\n");
				return 1;
			}
			p++;
			if (*p>='0' && *p<='9') {
				md5pass[i]+=(*p-'0');
			} else if (*p>='a' && *p<='f') {
				md5pass[i]+=(*p-'a'+10);
			} else if (*p>='A' && *p<='F') {
				md5pass[i]+=(*p-'A'+10);
			} else {
				fprintf(stderr,"bad md5 definition (md5 should be given as 32 hex digits)\n");
				return 1;
			}
			p++;
		}
		if (*p) {
			fprintf(stderr,"bad md5 definition (md5 should be given as 32 hex digits)\n");
			return 1;
		}
		memset(mfsopts.md5pass,0,strlen(mfsopts.md5pass));
	}

	if (mfsopts.delayedinit) {
#if FUSE_VERSION >= 30
		fs_init_master_connection(mfsopts.bindhost,mfsopts.masterhost,mfsopts.masterport,mfsopts.meta,cmdopts->mountpoint,mfsopts.subfolder,(mfsopts.password||mfsopts.md5pass)?md5pass:NULL,mfsopts.donotrememberpassword,1,0);
#else /* FUSE2 */
		fs_init_master_connection(mfsopts.bindhost,mfsopts.masterhost,mfsopts.masterport,mfsopts.meta,mp,mfsopts.subfolder,(mfsopts.password||mfsopts.md5pass)?md5pass:NULL,mfsopts.donotrememberpassword,1,0);
#endif
	} else {
#if FUSE_VERSION >= 30
		if (fs_init_master_connection(mfsopts.bindhost,mfsopts.masterhost,mfsopts.masterport,mfsopts.meta,cmdopts->mountpoint,mfsopts.subfolder,(mfsopts.password||mfsopts.md5pass)?md5pass:NULL,mfsopts.donotrememberpassword,0,0)<0) {
#else /* FUSE2 */
		if (fs_init_master_connection(mfsopts.bindhost,mfsopts.masterhost,mfsopts.masterport,mfsopts.meta,mp,mfsopts.subfolder,(mfsopts.password||mfsopts.md5pass)?md5pass:NULL,mfsopts.donotrememberpassword,0,0)<0) {
#endif
			return 1;
		}
	}
	memset(md5pass,0,16);


#if FUSE_VERSION >= 30
	mfs_log_init(STR(APPNAME),(cmdopts->foreground==0)?1:0);
#else /* FUSE2 */
	mfs_log_init(STR(APPNAME),(fg==0)?1:0);
#endif
	mfs_log_set_min_level(mfsopts.logminlevel);
	mfs_log_set_elevate_to(mfsopts.logelevateto);

	i = mfsopts.nofile;
	while (1) {
		rls.rlim_cur = i;
		rls.rlim_max = i;
		if (setrlimit(RLIMIT_NOFILE,&rls)<0) {
			i /= 2;
			if (i<1000) {
				break;
			}
		} else {
			break;
		}
	}
	if (i != (int)(mfsopts.nofile)) {
		fprintf(stderr,"can't set open file limit to %u\n",mfsopts.nofile);
		if (i>=1000) {
			fprintf(stderr,"open file limit set to: %d\n",i);
		}
	}

	setpriority(PRIO_PROCESS,getpid(),mfsopts.nice);
#ifdef MFS_USE_MEMLOCK
	if (mfsopts.memlock) {
		rls.rlim_cur = RLIM_INFINITY;
		rls.rlim_max = RLIM_INFINITY;
		if (setrlimit(RLIMIT_MEMLOCK,&rls)<0) {
			mfsopts.memlock=0;
		}
	}
#endif

	piped[0] = piped[1] = -1;
#if FUSE_VERSION >= 30
	if (cmdopts->foreground==0) {
#else /* FUSE2 */
	if (fg==0) {
#endif
		if (pipe(piped)<0) {
			fprintf(stderr,"pipe error\n");
			return 1;
		}
		err = fork();
		if (err<0) {
			fprintf(stderr,"fork error\n");
			return 1;
		} else if (err>0) {
			close(piped[1]);
			err = read(piped[0],&s,1);
			if (err==0) {
				s=1;
			}
			return s;
		}
		close(piped[0]);
		s=1;

		if (chdir("/")<0) {
			fprintf(stderr,"chdir error\n");
		}
	}


#ifdef MFS_USE_MEMLOCK
	if (mfsopts.memlock) {
		if (mlockall(MCL_CURRENT|MCL_FUTURE)==0) {
			mfs_log(MFSLOG_SYSLOG,MFSLOG_INFO,"process memory was successfully locked in RAM");
		}
	}
#endif

/* glibc malloc tuning */
#ifdef MFS_USE_MALLOPT
	if (mfsopts.limitarenas) {
		if (!getenv("MALLOC_ARENA_MAX")) {
			mfs_log(MFSLOG_SYSLOG,MFSLOG_INFO,"setting glibc malloc arena max to %u",mfsopts.limitarenas);
			mallopt(M_ARENA_MAX, mfsopts.limitarenas);
		}
		if (!getenv("MALLOC_ARENA_TEST")) {
			mfs_log(MFSLOG_SYSLOG,MFSLOG_INFO,"setting glibc malloc arena test to %u",mfsopts.limitarenas);
			mallopt(M_ARENA_TEST, mfsopts.limitarenas);
		}
	} else {
		mfs_log(MFSLOG_SYSLOG,MFSLOG_INFO,"setting glibc malloc arenas turned off");
	}
#endif /* glibc malloc tuning */

#if defined(__linux__) && defined(OOM_ADJUSTABLE)
	if (mfsopts.allowoomkiller==0) {
		FILE *fd;
		int dis;
		dis = 0;
#  if defined(OOM_SCORE_ADJ_MIN)
		fd = fopen("/proc/self/oom_score_adj","w");
		if (fd!=NULL) {
			fprintf(fd,"%d\n",OOM_SCORE_ADJ_MIN);
			fclose(fd);
			dis = 1;
#    if defined(OOM_DISABLE)
		} else {
			fd = fopen("/proc/self/oom_adj","w");
			if (fd!=NULL) {
				fprintf(fd,"%d\n",OOM_DISABLE);
				fclose(fd);
				dis = 1;
			}
#    endif
		}
#  elif defined(OOM_DISABLE)
		fd = fopen("/proc/self/oom_adj","w");
		if (fd!=NULL) {
			fprintf(fd,"%d\n",OOM_DISABLE);
			fclose(fd);
			dis = 1;
		}
#  endif
		if (dis) {
			mfs_log(MFSLOG_SYSLOG,MFSLOG_INFO,"out of memory killer disabled");
		} else {
			mfs_log(MFSLOG_SYSLOG,MFSLOG_WARNING,"can't disable out of memory killer");
		}
	}
#endif

	mfs_log(MFSLOG_SYSLOG,MFSLOG_INFO,"monotonic clock function: %s",monotonic_method());
	mfs_log(MFSLOG_SYSLOG,MFSLOG_INFO,"monotonic clock speed: %"PRIu32" ops / 10 mili seconds",monotonic_speed());

	inoleng_init();
	conncache_init(200);
	chunkrwlock_init();
	chunksdatacache_init();
	symlink_cache_init(mfsopts.symlinkcacheto);
	negentry_cache_init(mfsopts.negentrycacheto);
//	dir_cache_init();
	read_init();
	write_init();
	fs_init_threads(mfsopts.ioretries,mfsopts.timeout);
	if (masterproxy_init(mfsopts.proxyhost)<0) {
		err = 1;
		goto exit2;
	}

#if FUSE_VERSION < 30
	/* FUSE2 */
 	ch = fuse_mount(mp, args);
	if (ch==NULL) {
		fprintf(stderr,"error in fuse_mount\n");
		if (piped[1]>=0) {
			if (write(piped[1],&s,1)!=1) {
				fprintf(stderr,"pipe write error\n");
			}
			close(piped[1]);
		}
		err = 1;
		goto exit2;
	}
#endif
	if (mfsopts.meta) {
		mfs_meta_init(mfsopts.debug,mfsopts.entrycacheto,mfsopts.attrcacheto,mfsopts.flattrash);
#if FUSE_VERSION >= 30
		se = fuse_session_new(args, &mfs_meta_oper, sizeof(mfs_meta_oper), (void*)piped);
#else /* FUSE2 */
		se = fuse_lowlevel_new(args, &mfs_meta_oper, sizeof(mfs_meta_oper), (void*)piped);
#endif
	} else {
		csdb_init();
		delay_init();
		read_data_init(mfsopts.readaheadsize*1024*1024,mfsopts.readaheadleng,mfsopts.readaheadtrigger,mfsopts.ioretries,mfsopts.timeout,mfsopts.logretry,mfsopts.erroronlostchunk,mfsopts.erroronnospace);
		write_data_init(mfsopts.writecachesize*1024*1024,mfsopts.ioretries,mfsopts.timeout,mfsopts.logretry,mfsopts.erroronlostchunk,mfsopts.erroronnospace);
#if FUSE_VERSION >= 30
		mfs_init(mfsopts.debug,mfsopts.keepcache,mfsopts.readdirplusminto,mfsopts.direntrycacheto,mfsopts.entrycacheto,mfsopts.attrcacheto,mfsopts.xattrcacheto,mfsopts.groupscacheto,mfsopts.mkdircopysgid,mfsopts.sugidclearmode,1,mfsopts.fsyncmintime,mfsopts.noxattrs,mfsopts.noposixlocks,mfsopts.nobsdlocks); //mfsopts.xattraclsupport);
		se = fuse_session_new(args, &mfs_oper, sizeof(mfs_oper), (void*)piped);
		mfs_setsession(se);
#else /* FUSE2 */
		mfs_init(mfsopts.debug,mfsopts.keepcache,mfsopts.readdirplusminto,mfsopts.direntrycacheto,mfsopts.entrycacheto,mfsopts.attrcacheto,mfsopts.xattrcacheto,mfsopts.groupscacheto,mfsopts.mkdircopysgid,mfsopts.sugidclearmode,1,mfsopts.fsyncmintime,mfsopts.noxattrs,mfsopts.noposixlocks,mfsopts.nobsdlocks); //mfsopts.xattraclsupport);
		se = fuse_lowlevel_new(args, &mfs_oper, sizeof(mfs_oper), (void*)piped);
#endif
	}
	if (se==NULL) {
#if FUSE_VERSION >= 30
		fprintf(stderr,"error in fuse_session_new\n");
#else /* FUSE2 */
		fuse_unmount(mp,ch);
		fprintf(stderr,"error in fuse_lowlevel_new\n");
#endif
		portable_usleep(100000);	// time for print other error messages by FUSE
		if (piped[1]>=0) {
			if (write(piped[1],&s,1)!=1) {
				fprintf(stderr,"pipe write error\n");
			}
			close(piped[1]);
		}
		err = 1;
		goto exit1;
	}

//	fprintf(stderr,"check\n");

	if (fuse_set_signal_handlers(se)<0) {
		fprintf(stderr,"error in fuse_set_signal_handlers\n");
#if FUSE_VERSION >= 30
		fuse_session_destroy(se);
#else
		fuse_session_remove_chan(ch);
		fuse_session_destroy(se);
		fuse_unmount(mp,ch);
#endif
		if (piped[1]>=0) {
			if (write(piped[1],&s,1)!=1) {
				fprintf(stderr,"pipe write error\n");
			}
			close(piped[1]);
		}
		err = 1;
		goto exit1;
	}

#if FUSE_VERSION >= 30
	if (fuse_session_mount(se,cmdopts->mountpoint)<0) {
		fprintf(stderr,"error in fuse_session_mount\n");
		fuse_session_destroy(se);
		if (piped[1]>=0) {
			if (write(piped[1],&s,1)!=1) {
				fprintf(stderr,"pipe write error\n");
			}
			close(piped[1]);
		}
		err = 1;
		goto exit1;
	}
#else /* FUSE2 */
	fuse_session_add_chan(se, ch);
	mfs_setchan(ch);
#endif

#if FUSE_VERSION >= 30
	if (mfsopts.debug==0 && cmdopts->foreground==0) {
#else
	if (mfsopts.debug==0 && fg==0) {
#endif
		setsid();
		setpgid(0,getpid());
		if ((i = open("/dev/null", O_RDWR, 0)) != -1) {
			(void)dup2(i, STDIN_FILENO);
			(void)dup2(i, STDOUT_FILENO);
			(void)dup2(i, STDERR_FILENO);
			if (i>2) close (i);
		}
	}

	sparents_init();
#if FUSE_VERSION >= 30
	sinodes_init(cmdopts->mountpoint);
#else /* FUSE2 */
	sinodes_init(mp);
#endif
	sstats_init();

	{
		char pname[256];
#if FUSE_VERSION >= 30
		snprintf(pname,256,"mfsmount (mounted on: %s)",cmdopts->mountpoint);
#else /* FUSE2 */
		snprintf(pname,256,"mfsmount (mounted on: %s)",mp);
#endif
		pname[255] = 0;
		processname_set(pname);
	}

#if FUSE_VERSION >= 30
	if (cmdopts->singlethread==0) {
#if FUSE_USE_VERSION >= FUSE_MAKE_VERSION(3, 12)
		struct fuse_loop_config *lopts;
		lopts = fuse_loop_cfg_create();
		fuse_loop_cfg_set_clone_fd(lopts,cmdopts->clone_fd);
		fuse_loop_cfg_set_idle_threads(lopts,cmdopts->max_idle_threads);
		fuse_loop_cfg_set_max_threads(lopts,cmdopts->max_threads);

		fuse_cfg_clone_fd = cmdopts->clone_fd;
		fuse_cfg_max_idle_threads = cmdopts->max_idle_threads;
		fuse_cfg_max_threads = cmdopts->max_threads;

		err = fuse_session_loop_mt(se,lopts);
		fuse_loop_cfg_destroy(lopts);
#else
		struct fuse_loop_config lopts;
		memset(&lopts,0,sizeof(lopts));
		lopts.clone_fd = cmdopts->clone_fd;
		lopts.max_idle_threads = cmdopts->max_idle_threads;

		fuse_cfg_clone_fd = cmdopts->clone_fd;
		fuse_cfg_max_idle_threads = cmdopts->max_idle_threads;

		err = fuse_session_loop_mt(se,&lopts);
#endif
#else
	if (mt) {
		err = fuse_session_loop_mt(se);
#endif
	} else {
		err = fuse_session_loop(se);
	}
	if (err) {
		if (piped[1]>=0) {
			if (write(piped[1],&s,1)!=1) {
				mfs_log(MFSLOG_SYSLOG,MFSLOG_WARNING,"pipe write error: %s",strerr(errno));
			}
			close(piped[1]);
		}
	}

	sstats_term();
	sinodes_term();
	sparents_term();

	fuse_remove_signal_handlers(se);
#if FUSE_VERSION >= 30
	fuse_session_unmount(se);
	fuse_session_destroy(se);
#else /* FUSE2 */
	fuse_session_remove_chan(ch);
	fuse_session_destroy(se);
	fuse_unmount(mp,ch);
#endif
exit1:
	if (mfsopts.meta==0) {
		mfs_term();
		write_data_term();
		read_data_term();
		delay_term();
		csdb_term();
	}
	masterproxy_term();
exit2:
	fs_term();
	write_term();
	read_term();
//	dir_cache_term();
	negentry_cache_term();
	symlink_cache_term();
	chunksdatacache_term();
	chunkrwlock_term();
	conncache_term();
	inoleng_term();
	mfs_log_term();
	return err ? 1 : 0;
}

#if FUSE_VERSION == 25
static int fuse_opt_insert_arg(struct fuse_args *args, int pos, const char *arg) {
	assert(pos <= args->argc);
	if (fuse_opt_add_arg(args, arg) == -1) {
		return -1;
	}
	if (pos != args->argc - 1) {
		char *newarg = args->argv[args->argc - 1];
		memmove(&args->argv[pos + 1], &args->argv[pos], sizeof(char *) * (args->argc - pos - 1));
		args->argv[pos] = newarg;
	}
	return 0;
}
#endif

static unsigned int strncpy_remove_commas(char *dstbuff, unsigned int dstsize,char *src) {
	char c;
	unsigned int l;
	l=0;
	while ((c=*src++) && l+1<dstsize) {
		if (c!=',') {
			*dstbuff++ = c;
			l++;
		}
	}
	*dstbuff=0;
	return l;
}

#if HAVE_FUSE_VERSION
static unsigned int strncpy_escape_commas(char *dstbuff, unsigned int dstsize,char *src) {
	char c;
	unsigned int l;
	l=0;
	while ((c=*src++) && l+1<dstsize) {
		if (c!=',' && c!='\\') {
			*dstbuff++ = c;
			l++;
		} else {
			if (l+2<dstsize) {
				*dstbuff++ = '\\';
				*dstbuff++ = c;
				l+=2;
			} else {
				*dstbuff=0;
				return l;
			}
		}
	}
	*dstbuff=0;
	return l;
}
#endif

void remove_mfsmount_magic(struct fuse_args *args) {
	int i;
	for (i=1 ; i<args->argc ; i++) {
		if (strcmp(args->argv[i],"mfsmount_magic")==0) {
			if (i+1 < args->argc) {
				memmove(&args->argv[i],&args->argv[i+1],sizeof(char *)*(args->argc - i - 1));
			}
			args->argc--;
			return;
		}
	}
}

void make_fsname(struct fuse_args *args) {
	char fsnamearg[256];
	unsigned int l;
#if HAVE_FUSE_VERSION
	int libver;
	libver = fuse_version();
	if (libver >= 27) {
		l = snprintf(fsnamearg,256,"-osubtype=mfs%s,fsname=",(mfsopts.meta)?"meta":"");
		if (libver >= 28) {
			l += strncpy_escape_commas(fsnamearg+l,256-l,mfsopts.masterhost);
			if (l<255) {
				fsnamearg[l++]=':';
			}
			l += strncpy_escape_commas(fsnamearg+l,256-l,mfsopts.masterport);
			if (mfsopts.subfolder[0]!='/') {
				if (l<255) {
					fsnamearg[l++]='/';
				}
			}
			if (mfsopts.subfolder[0]!='/' || mfsopts.subfolder[1]!=0) {
				l += strncpy_escape_commas(fsnamearg+l,256-l,mfsopts.subfolder);
			}
			if (l>255) {
				l=255;
			}
			fsnamearg[l]=0;
		} else {
			l += strncpy_remove_commas(fsnamearg+l,256-l,mfsopts.masterhost);
			if (l<255) {
				fsnamearg[l++]=':';
			}
			l += strncpy_remove_commas(fsnamearg+l,256-l,mfsopts.masterport);
			if (mfsopts.subfolder[0]!='/') {
				if (l<255) {
					fsnamearg[l++]='/';
				}
			}
			if (mfsopts.subfolder[0]!='/' || mfsopts.subfolder[1]!=0) {
				l += strncpy_remove_commas(fsnamearg+l,256-l,mfsopts.subfolder);
			}
			if (l>255) {
				l=255;
			}
			fsnamearg[l]=0;
		}
	} else {
#else
		l = snprintf(fsnamearg,256,"-ofsname=mfs%s#",(mfsopts.meta)?"meta":"");
		l += strncpy_remove_commas(fsnamearg+l,256-l,mfsopts.masterhost);
		if (l<255) {
			fsnamearg[l++]=':';
		}
		l += strncpy_remove_commas(fsnamearg+l,256-l,mfsopts.masterport);
		if (mfsopts.subfolder[0]!='/') {
			if (l<255) {
				fsnamearg[l++]='/';
			}
		}
		if (mfsopts.subfolder[0]!='/' || mfsopts.subfolder[1]!=0) {
			l += strncpy_remove_commas(fsnamearg+l,256-l,mfsopts.subfolder);
		}
		if (l>255) {
			l=255;
		}
		fsnamearg[l]=0;
#endif
#if HAVE_FUSE_VERSION
	}
#endif
	fuse_opt_insert_arg(args, 1, fsnamearg);
}

// #define ARGS_DEBUG 1
#ifdef ARGS_DEBUG
void dump_args(const char *prfx,struct fuse_args *args) {
	int i;
	for (i=0 ; i<args->argc ; i++) {
		printf("%s [%d]: %s\n",prfx,i,args->argv[i]);
	}
}
#endif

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
	pbsize = 0;
	passwordbuff = NULL;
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

#ifdef FUSE_ALLOWS_NOT_EMPTY_DIRS
int check_if_dir_is_empty(const char *mp) {
	DIR *dd = NULL;
	struct stat st;
	struct dirent *de;
#if !defined(__GLIBC__) || (__GLIBC__ < 2) || ((__GLIBC__ == 2) && (__GLIBC_MINOR__ < 23))
	struct dirent *destorage = NULL;
#endif
	int res = 0;

	if (stat(mp,&st)<0) {
		fprintf(stderr,"stat mountpoint '%s': %s\n",mp,strerr(errno));
		goto err;
	}
	if ((st.st_mode & S_IFMT) != S_IFDIR) {
		fprintf(stderr,"given mountpoint '%s' is not a directory\n",mp);
		goto err;
	}

#if !defined(__GLIBC__) || (__GLIBC__ < 2) || ((__GLIBC__ == 2) && (__GLIBC_MINOR__ < 23))
	destorage = (struct dirent*)malloc(sizeof(struct dirent)+pathconf(mp,_PC_NAME_MAX)+1);
	passert(destorage);
#endif

	dd = opendir(mp);
	if (dd==NULL) {
		fprintf(stderr,"error opening '%s': %s\n",mp,strerr(errno));
		goto err;
	}
#if !defined(__GLIBC__) || (__GLIBC__ < 2) || ((__GLIBC__ == 2) && (__GLIBC_MINOR__ < 23))
	while (readdir_r(dd,destorage,&de)==0 && de!=NULL) {
#else
	while ((de = readdir(dd)) != NULL) {
#endif
		if (de->d_name[0]=='.') {
			if (de->d_name[1]==0) {
				continue;
			}
			if (de->d_name[1]=='.' && de->d_name[2]==0) {
				continue;
			}
		}
		fprintf(stderr,"mountpoint '%s' is not empty\n",mp);
		goto err;
	}
	res = 1;
err:
	if (dd!=NULL) {
		closedir(dd);
	}
#if !defined(__GLIBC__) || (__GLIBC__ < 2) || ((__GLIBC__ == 2) && (__GLIBC_MINOR__ < 23))
	if (destorage!=NULL) {
		free(destorage);
	}
#endif
	return res;
}
#endif

int main(int argc, char *argv[]) {
	int res;
	int i;
#if FUSE_VERSION >= 30
	struct fuse_cmdline_opts cmdopts;
#else
	int mt,fg;
	char *mountpoint;
#endif
	struct fuse_args args = FUSE_ARGS_INIT(argc, argv);
	struct fuse_args defaultargs = FUSE_ARGS_INIT(0, NULL);

	processname_init(argc,argv);

#if defined(SIGPIPE) && defined(SIG_IGN)
	signal(SIGPIPE,SIG_IGN);
#endif
	strerr_init();
	mycrc32_init();

	setenv("FUSE_THREAD_STACK","524288",0); // works good with 262144 but not 131072, so for safety we will use 524288

	memset(&mfsopts,0,sizeof(mfsopts));
	mfsopts.masterhost = NULL;
	mfsopts.masterport = NULL;
	mfsopts.bindhost = NULL;
	mfsopts.proxyhost = NULL;
	mfsopts.subfolder = NULL;
	mfsopts.password = NULL;
	mfsopts.passfile = NULL;
	mfsopts.md5pass = NULL;
	mfsopts.preferedlabels = NULL;
	mfsopts.nofile = 0;
	mfsopts.nice = -19;
	mfsopts.mfssuid = 0;
	mfsopts.mfsdev = 0;
#ifdef MFS_USE_MEMLOCK
	mfsopts.memlock = 0;
#endif
#ifdef MFS_USE_MALLOPT
	mfsopts.limitarenas = 4;
#endif
#if defined(__linux__) && defined(OOM_DISABLE)
	mfsopts.allowoomkiller = 0;
#endif
	mfsopts.nostdmountoptions = 0;
	mfsopts.meta = 0;
	mfsopts.flattrash = 0;
	mfsopts.debug = 0;
	mfsopts.delayedinit = 0;
#ifdef __linux__
	mfsopts.mkdircopysgid = 1;
#else
	mfsopts.mkdircopysgid = 0;
#endif
	mfsopts.sugidclearmodestr = NULL;
	mfsopts.donotrememberpassword = 0;
//	mfsopts.xattraclsupport = 0;
	mfsopts.cachefiles = 0;
	mfsopts.noxattrs = 0;
	mfsopts.noposixlocks = 0;
	mfsopts.nobsdlocks = 0;
	mfsopts.cachemode = NULL;
	mfsopts.writecachesize = 0;
	mfsopts.readaheadsize = 0;
	mfsopts.readaheadleng = 0;
	mfsopts.readaheadtrigger = 0;
	mfsopts.erroronlostchunk = 0;
	mfsopts.erroronnospace = 0;
	mfsopts.ioretries = 30;
	mfsopts.timeout = 0;
	mfsopts.logretry = 5;
	mfsopts.passwordask = 0;
	mfsopts.readdirplusminto = 0.0001;
	mfsopts.attrcacheto = 1.0;
	mfsopts.xattrcacheto = 30.0;
	mfsopts.entrycacheto = 0.0;
	mfsopts.direntrycacheto = 1.0;
	mfsopts.negentrycacheto = 0.0;
	mfsopts.symlinkcacheto = 300.0;
	mfsopts.groupscacheto = 300.0;
	mfsopts.fsyncbeforeclose = 0;
	mfsopts.fsyncmintime = 0.0;

	custom_cfg = 0;

#ifdef ARGS_DEBUG
	dump_args("input_args",&args);
#endif

	if (args.argc>1) {
		uint32_t hostlen,portlen,colons;
		char *c,*portbegin;
		int optpos;
		// skip options in format '-o XXXX' and '-oXXXX'
		optpos = 1;
		while (optpos<args.argc) {
			c = args.argv[optpos];
			if (c[0]=='-' && c[1]=='o') {
				if (c[2]) {
					optpos++;
				} else {
					optpos+=2;
				}
			} else {
				break;
			}
		}
		if (optpos<args.argc) {
			// check if next arg matches to HOST[:PORT]:[PATH]
			c = args.argv[optpos];
			colons = 0;
			for (i=0 ; c[i] ; i++) {
				if (c[i]==':') {
					colons++;
				}
			}
			if (colons>0) {
				hostlen = 0;
				portlen = 0;
				portbegin = NULL;
				while (((*c)>='a' && (*c)<='z') || ((*c)>='A' && (*c)<='Z') || ((*c)>='0' && (*c)<='9') || (*c)=='-' || (*c)=='.') { // DNS chars
					c++;
					hostlen++;
				}
				if (hostlen>0) {
					if ((*c)==':' && colons>1) {
						c++;
						portbegin = c;
						while ((*c)>='0' && ((*c)<='9')) {
							c++;
							portlen++;
						}
					}
					if ((*c)==':') { // match found
						c++;
						if (*c) {
							mfsopts.subfolder = strdup(c);
						}
						mfsopts.masterhost = malloc(hostlen+1);
						memcpy(mfsopts.masterhost,args.argv[optpos],hostlen);
						mfsopts.masterhost[hostlen]=0;
						if (portbegin!=NULL && portlen>0) {
							mfsopts.masterport = malloc(portlen+1);
							memcpy(mfsopts.masterport,portbegin,portlen);
							mfsopts.masterport[portlen]=0;
						}
						for (i=optpos+1 ; i<args.argc ; i++) {
							args.argv[i-1] = args.argv[i];
						}
						args.argc--;
					}
				}
			}
		}
	}

#ifdef ARGS_DEBUG
	dump_args("after_first_filter",&args);
#endif

	if (fuse_opt_parse(&args, &defaultargs, mfs_opts_stage1, mfs_opt_proc_stage1)<0) {
		exit(1);
	}

	if (custom_cfg==0) {
		int cfgfd;
		char *cfgfile;

		cfgfile=strdup(ETC_PATH "/mfs/mfsmount.cfg");
		if ((cfgfd = open(cfgfile,O_RDONLY))<0 && errno==ENOENT) {
			free(cfgfile);
			cfgfile=strdup(ETC_PATH "/mfsmount.cfg");
			if ((cfgfd = open(cfgfile,O_RDONLY))>=0) {
				fprintf(stderr,"default sysconf path has changed - please move mfsmount.cfg from "ETC_PATH"/ to "ETC_PATH"/mfs/\n");
			}
		}
		if (cfgfd>=0) {
			close(cfgfd);
		}
		mfs_opt_parse_cfg_file(cfgfile,1,&defaultargs);
		free(cfgfile);
	}

#ifdef ARGS_DEBUG
	dump_args("parsed_defaults",&defaultargs);
	dump_args("changed_args",&args);
#endif

//	for (i=0 ; i<defaultargs.argc ; i++) {
//		fuse_opt_add_arg(&args,defaultargs.argv[i]);
//	}
	for (i=defaultargs.argc ; i>0 ; i--) {
		fuse_opt_insert_arg(&args, 1, defaultargs.argv[i-1]);
	}

#ifdef ARGS_DEBUG
	dump_args("combined_args",&args);
#endif

	if (fuse_opt_parse(&args, &mfsopts, mfs_opts_stage2, mfs_opt_proc_stage2)<0) {
		exit(1);
	}

#ifdef ARGS_DEBUG
	dump_args("combined_args_after_parse",&args);
#endif

	if (mfsopts.cachemode!=NULL && mfsopts.cachefiles) {
		fprintf(stderr,"mfscachemode and mfscachefiles options are exclusive - use only mfscachemode\nsee: %s -h for help\n",argv[0]);
		return 1;
	}

	if (mfsopts.cachemode==NULL) {
#if defined(__FreeBSD__)
		mfsopts.keepcache = 4;
#else
		mfsopts.keepcache = (mfsopts.cachefiles)?1:0;
#endif
	} else if (strcasecmp(mfsopts.cachemode,"AUTO")==0) {
		mfsopts.keepcache=0;
	} else if (strcasecmp(mfsopts.cachemode,"YES")==0 || strcasecmp(mfsopts.cachemode,"ALWAYS")==0) {
		mfsopts.keepcache=1;
	} else if (strcasecmp(mfsopts.cachemode,"NO")==0 || strcasecmp(mfsopts.cachemode,"NONE")==0 || strcasecmp(mfsopts.cachemode,"NEVER")==0) {
		mfsopts.keepcache=2;
	} else if (strcasecmp(mfsopts.cachemode,"DIRECT")==0) {
		mfsopts.keepcache=3;
#if defined(__FreeBSD__)
	} else if (strcasecmp(mfsopts.cachemode,"FBSDAUTO")==0) {
		mfsopts.keepcache=4;
#endif
	} else {
		fprintf(stderr,"unrecognized cachemode option\nsee: %s -h for help\n",argv[0]);
		return 1;
	}
	if (mfsopts.sugidclearmodestr==NULL) {
#if defined(DEFAULT_SUGID_CLEAR_MODE_EXT)
		mfsopts.sugidclearmode = SUGID_CLEAR_MODE_EXT;
#elif defined(DEFAULT_SUGID_CLEAR_MODE_BSD)
		mfsopts.sugidclearmode = SUGID_CLEAR_MODE_BSD;
#elif defined(DEFAULT_SUGID_CLEAR_MODE_OSX)
		mfsopts.sugidclearmode = SUGID_CLEAR_MODE_OSX;
#else
		mfsopts.sugidclearmode = SUGID_CLEAR_MODE_NEVER;
#endif
	} else if (strcasecmp(mfsopts.sugidclearmodestr,"NEVER")==0) {
		mfsopts.sugidclearmode = SUGID_CLEAR_MODE_NEVER;
	} else if (strcasecmp(mfsopts.sugidclearmodestr,"ALWAYS")==0) {
		mfsopts.sugidclearmode = SUGID_CLEAR_MODE_ALWAYS;
	} else if (strcasecmp(mfsopts.sugidclearmodestr,"OSX")==0) {
		mfsopts.sugidclearmode = SUGID_CLEAR_MODE_OSX;
	} else if (strcasecmp(mfsopts.sugidclearmodestr,"BSD")==0) {
		mfsopts.sugidclearmode = SUGID_CLEAR_MODE_BSD;
	} else if (strcasecmp(mfsopts.sugidclearmodestr,"EXT")==0) {
		mfsopts.sugidclearmode = SUGID_CLEAR_MODE_EXT;
	} else if (strcasecmp(mfsopts.sugidclearmodestr,"XFS")==0) {
		mfsopts.sugidclearmode = SUGID_CLEAR_MODE_XFS;
	} else {
		fprintf(stderr,"unrecognized sugidclearmode option\nsee: %s -h for help\n",argv[0]);
		return 1;
	}
	if (mfsopts.logminlevelstr==NULL) {
		mfsopts.logminlevel = MFSLOG_INFO;
	} else {
		mfsopts.logminlevel = mfs_log_str_to_pri(mfsopts.logminlevelstr);
		if (mfsopts.logminlevel<0) {
			fprintf(stderr,"mfslogminlevel: unrecognized log level, valid levels: [D]EBUG,[I]NFO,[N]OTICE,[W]ARNING,[E]RROR\n");
			return 1;
		}
	}
	if (mfsopts.logelevatetostr==NULL) {
		mfsopts.logelevateto = MFSLOG_NOTICE;
	} else {
		mfsopts.logelevateto = mfs_log_str_to_pri(mfsopts.logelevatetostr);
		if (mfsopts.logelevateto<0) {
			fprintf(stderr,"mfslogelevateto: unrecognized log level, valid levels: [D]EBUG,[I]NFO,[N]OTICE,[W]ARNING,[E]RROR\n");
			return 1;
		}
	}
	if (mfsopts.masterhost==NULL) {
		mfsopts.masterhost = strdup(DEFAULT_MASTERNAME);
	}
	if (mfsopts.masterport==NULL) {
		mfsopts.masterport = strdup(DEFAULT_MASTER_CLIENT_PORT);
	}
	if (mfsopts.proxyhost==NULL) {
		mfsopts.proxyhost = strdup("127.0.0.1");
	}
	if (mfsopts.subfolder==NULL) {
		mfsopts.subfolder = strdup("/");
	}
	if (mfsopts.passfile!=NULL) {
		if (mfsopts.password!=NULL||mfsopts.md5pass!=NULL) {
			fprintf(stderr,"mfspassfile option is mutually exclusive with mfspassword and mfsmd5pass\nsee: %s -h for help\n",argv[0]);
			return 1;
		}
		mfsopts.password = password_read(mfsopts.passfile);
		if (mfsopts.password==NULL) {
			return 1;
		}
	}
	if (mfsopts.nofile==0) {
		mfsopts.nofile=100000;
	}
	if (mfsopts.writecachesize==0) {
		mfsopts.writecachesize=256;
	}
	if (mfsopts.writecachesize<16) {
		fprintf(stderr,"write cache size too low (%u MiB) - increased to 16 MiB\n",mfsopts.writecachesize);
		mfsopts.writecachesize=16;
	}
	if (mfsopts.writecachesize>2048) {
		fprintf(stderr,"write cache size too big (%u MiB) - decresed to 2048 MiB\n",mfsopts.writecachesize);
		mfsopts.writecachesize=2048;
	}
	if (mfsopts.readaheadsize==0) {
		mfsopts.readaheadsize=256;
	}
	if (mfsopts.readaheadsize<16) {
		fprintf(stderr,"read ahead size too low (%u MiB) - increased to 16 MiB\n",mfsopts.readaheadsize);
		mfsopts.readaheadsize=16;
	}
	if (mfsopts.readaheadsize>2048) {
		fprintf(stderr,"read ahead size too big (%u MiB) - decresed to 2048 MiB\n",mfsopts.readaheadsize);
		mfsopts.readaheadsize=2048;
	}
	if (mfsopts.readaheadleng==0) {
		mfsopts.readaheadleng=0x100000;
	}
	if (mfsopts.readaheadleng<0x20000) {
		fprintf(stderr,"read ahead length too low (%u B) - increased to 128 KiB\n",mfsopts.readaheadleng);
		mfsopts.readaheadleng=0x20000;
	}
	if (mfsopts.readaheadleng>0x200000) {
		fprintf(stderr,"read ahead length too big (%u B) - decresed to 2 MiB\n",mfsopts.readaheadleng);
		mfsopts.readaheadleng=0x200000;
	}
	if (mfsopts.readaheadtrigger==0) {
		mfsopts.readaheadtrigger=mfsopts.readaheadleng*10;
	}

	if (mfsopts.nostdmountoptions==0) {
		fuse_opt_add_arg(&args, "-o" DEFAULT_OPTIONS);
	}

	if (mfsopts.fsyncbeforeclose) {
		mfsopts.fsyncmintime=0.0;
	}

#define TIMEOUT_CLAMP(option,name,max) \
	if ((option) > (max)) { \
		fprintf(stderr,name " cache timeout too big (%.2lf) - decreased to %.2lf\n",(option),(max)); \
		(option) = (max); \
	} \
	if ((option) < 0.0) { \
		fprintf(stderr,"negative value of " name " cache timeout - set to 0\n"); \
		(option) = 0.0; \
	}

	TIMEOUT_CLAMP(mfsopts.attrcacheto,"attribute",86400.0);
	TIMEOUT_CLAMP(mfsopts.xattrcacheto,"xattr",86400.0);
	TIMEOUT_CLAMP(mfsopts.entrycacheto,"entry",86400.0);
	TIMEOUT_CLAMP(mfsopts.readdirplusminto,"readdir plus",60.0);
	TIMEOUT_CLAMP(mfsopts.direntrycacheto,"directory entry",86400.0);
	TIMEOUT_CLAMP(mfsopts.negentrycacheto,"non existing entry",86400.0);
	TIMEOUT_CLAMP(mfsopts.symlinkcacheto,"symbolic link",86400.0);
	TIMEOUT_CLAMP(mfsopts.groupscacheto,"auxiliary groups",86400.0);

	if (csorder_init(mfsopts.preferedlabels)<0) {
		fprintf(stderr,"error parsing preferred labels expression\nsee: %s -h for help\n",argv[0]);
		return 1;
	}

	make_fsname(&args);
	if (mfsopts.mfssuid) {
		fuse_opt_insert_arg(&args, 1, "-osuid");
	}
	if (mfsopts.mfsdev) {
		fuse_opt_insert_arg(&args, 1, "-odev");
	}
	remove_mfsmount_magic(&args);
#if FUSE_USE_VERSION >= FUSE_MAKE_VERSION(3, 12)
	fuse_opt_insert_arg(&args, 1, "-omax_threads=250");
#endif

#ifdef ARGS_DEBUG
	dump_args("combined_args_before_fuse_parse_cmdline",&args);
#endif

#if FUSE_VERSION >= 30
	if (fuse_parse_cmdline(&args,&cmdopts)<0) {
#else
	if (fuse_parse_cmdline(&args,&mountpoint,&mt,&fg)<0) {
#endif
		fprintf(stderr,"see: %s -h for help\n",argv[0]);
		return 1;
	}

#if FUSE_VERSION >= 30
	if (!cmdopts.mountpoint) {
		if (defaultmountpoint) {
			cmdopts.mountpoint = defaultmountpoint;
#else
	if (!mountpoint) {
		if (defaultmountpoint) {
			mountpoint = defaultmountpoint;
#endif
		} else {
			fprintf(stderr,"no mount point\nsee: %s -h for help\n",argv[0]);
			return 1;
		}
	}

#ifdef FUSE_ALLOWS_NOT_EMPTY_DIRS
	if (mfsopts.nonempty==0) {
#if FUSE_VERSION >= 30
		if (check_if_dir_is_empty(cmdopts.mountpoint)==0) {
#else
		if (check_if_dir_is_empty(mountpoint)==0) {
#endif
			return 1;
		}
	}
#endif

#if FUSE_VERSION >= 30
	res = mainloop(&args,&cmdopts);
#else
	res = mainloop(&args,mountpoint,mt,fg);
#endif
	fuse_opt_free_args(&defaultargs);
	fuse_opt_free_args(&args);
	free(mfsopts.masterhost);
	free(mfsopts.masterport);
	if (mfsopts.bindhost) {
		free(mfsopts.bindhost);
	}
	if (mfsopts.proxyhost) {
		free(mfsopts.proxyhost);
	}
	free(mfsopts.subfolder);
	if (defaultmountpoint) {
		free(defaultmountpoint);
	}
	stats_term();
	strerr_term();
	return res;
}
