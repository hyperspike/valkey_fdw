# Build with --build-arg PG_MAJOR=17, 18 or 19.  The "test" target runs the
# regression tests instead of producing an image to use.
ARG PG_MAJOR=18
ARG VALKEY_VERSION=9

FROM valkey/valkey:${VALKEY_VERSION}-alpine AS valkey

FROM postgres:${PG_MAJOR}-alpine AS builder

ARG LIBVALKEY_VERSION=0.5.0

RUN apk add --no-cache gcc git make musl-dev openssl-dev

RUN git clone --depth 1 --branch "${LIBVALKEY_VERSION}" https://github.com/valkey-io/libvalkey.git /libvalkey \
	&& make -C /libvalkey PREFIX=/usr/local USE_TLS=1 install \
	&& make -C /libvalkey PREFIX=/usr/local USE_TLS=1 DESTDIR=/stage install \
	&& rm -rf /stage/usr/local/include /stage/usr/local/lib/pkgconfig /stage/usr/local/lib/*.a

COPY Makefile META.json valkey_fdw.control valkey_fdw--1.0.sql valkey_fdw.c /valkey_fdw/

# LLVM bitcode only helps to inline functions into queries, and we have none
RUN make -C /valkey_fdw with_llvm=no COPT=-Werror \
	&& make -C /valkey_fdw with_llvm=no install \
	&& make -C /valkey_fdw with_llvm=no DESTDIR=/stage install

FROM builder AS test

RUN apk add --no-cache bash openssl
COPY --from=valkey /usr/local/bin/valkey-server /usr/local/bin/valkey-cli /usr/local/bin/
COPY test /valkey_fdw/test
RUN chown -R postgres /valkey_fdw
USER postgres
RUN /valkey_fdw/test/run.sh

FROM postgres:${PG_MAJOR}-alpine

COPY --from=builder /stage/ /
