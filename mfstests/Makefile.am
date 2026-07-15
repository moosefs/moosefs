TESTS = mfstest_datapack mfstest_clocks mfstest_crc32 mfstest_bitops mfstest_delayrun mfstest_nbdreq

AM_CPPFLAGS = -I$(top_srcdir)/mfscommon

noinst_PROGRAMS = $(TESTS)

mfstest_datapack_SOURCES = \
	mfstest_datapack.c mfstest.h \
	../mfscommon/datapack.h

mfstest_datapack_CFLAGS =

mfstest_clocks_SOURCES = \
	mfstest_clocks.c mfstest.h \
	../mfscommon/portable.h \
	../mfscommon/clocks.h ../mfscommon/clocks.c

mfstest_clocks_CFLAGS =

mfstest_crc32_SOURCES = \
	mfstest_crc32.c mfstest.h \
	../mfscommon/crc.h ../mfscommon/crc.c \
	../mfscommon/clocks.h ../mfscommon/clocks.c

mfstest_crc32_CFLAGS =

mfstest_bitops_SOURCES = \
	mfstest_bitops.c mfstest.h \
	../mfscommon/bitops.h \
	../mfscommon/clocks.h ../mfscommon/clocks.c

mfstest_bitops_CFLAGS =

mfstest_delayrun_SOURCES = \
	mfstest_delayrun.c mfstest.h \
	../mfscommon/portable.h \
	../mfscommon/delayrun.h ../mfscommon/delayrun.c \
	../mfscommon/mfslog.h ../mfscommon/mfslog.c \
	../mfscommon/clocks.h ../mfscommon/clocks.c \
	../mfscommon/strerr.h ../mfscommon/strerr.c

mfstest_delayrun_LDADD = $(PTHREAD_LIBS)
mfstest_delayrun_CFLAGS = $(PTHREAD_CFLAGS) -D_USE_PTHREADS
mfstest_delayrun_CPPFLAGS = $(PTHREAD_CPPFLAGS) -I$(top_srcdir)/mfscommon

mfstest_nbdreq_SOURCES = \
	mfstest_nbdreq.c mfstest.h \
	../mfsclient/nbdreq.h ../mfsclient/nbdreq.c \
	../mfscommon/massert.h \
	../mfscommon/mfslog.h ../mfscommon/mfslog.c \
	../mfscommon/strerr.h ../mfscommon/strerr.c

mfstest_nbdreq_LDADD = $(PTHREAD_LIBS)
mfstest_nbdreq_CFLAGS = $(PTHREAD_CFLAGS) -D_USE_PTHREADS
mfstest_nbdreq_CPPFLAGS = $(PTHREAD_CPPFLAGS) -I$(top_srcdir)/mfscommon -I$(top_srcdir)/mfsclient

distclean-local: distclean-am
	-rm -rf ./$(DEPDIR)
	-rm -f Makefile
