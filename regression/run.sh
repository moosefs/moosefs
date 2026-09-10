#!/bin/sh
# Run from a configured MooseFS source tree with regression/ copied into it.
set -eu
CFLAGS="-DHAVE_CONFIG_H -I. -Imfscommon -Imfsclient -ffunction-sections -fdata-sections -g -O1"
LIBS="mfscommon/mfslog.c mfscommon/strerr.c -Wl,--gc-sections -pthread"
cc $CFLAGS $(pkg-config --cflags fuse3) regression/test_dirbuf.c $LIBS -o regression/test_dirbuf
./regression/test_dirbuf
cc $CFLAGS regression/test_sstats.c $LIBS -o regression/test_sstats
./regression/test_sstats
