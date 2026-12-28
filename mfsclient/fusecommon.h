#ifndef _FUSECOMMON_H_
#define _FUSECOMMON_H_

#ifdef HAVE_CONFIG_H
#include "config.h"
#endif

#ifdef HAVE_FUSE312
#  define FUSE_USE_VERSION 312
#else
#  ifdef HAVE_FUSE3
#    define FUSE_USE_VERSION 34
#  else
#    define FUSE_USE_VERSION 29
#  endif
#endif

#define FUSE_DARWIN_ENABLE_EXTENSIONS 0

#include <fuse_lowlevel.h>

#endif
