// Copyright 2026 The claude-code-model-gateway Authors.
// SPDX-License-Identifier: Apache-2.0

// Native test fixture for the process tier. The role, the controller and the one-use capabilities come only from the
// basename of the executed image; the controller authenticates every connection over a private Unix socket. The
// fixture writes no file by pathname, sends no signal and forks at most once, as an admitted stand-in.

#if defined(__linux__)
  #define _GNU_SOURCE
#elif defined(__APPLE__)
  #define _DARWIN_C_SOURCE
#endif

#include <errno.h>
#include <fcntl.h>
#include <limits.h>
#include <poll.h>
#include <signal.h>
#include <stdint.h>
#include <stdlib.h>
#include <string.h>
#include <sys/resource.h>
#include <sys/socket.h>
#include <sys/stat.h>
#include <sys/time.h>
#include <sys/types.h>
#include <sys/un.h>
#include <sys/wait.h>
#include <time.h>
#include <unistd.h>

#if defined(__linux__)
  #include <dirent.h>
#elif defined(__APPLE__)
  #include <libproc.h>
  #include <mach-o/dyld.h>
  #include <sys/proc_info.h>
  #include <sys/ucred.h>
#else
  #error "the native fixture supports only Linux and macOS"
#endif

#ifndef FIXTURE_JOB
  #error "FIXTURE_JOB must hold the job tag as 32 lowercase hexadecimal digits"
#endif

_Static_assert(sizeof(FIXTURE_JOB) == 33, "FIXTURE_JOB must hold 32 hexadecimal digits");

extern char **environ;

enum {
  EXIT_UNADMITTED = 64,
  EXIT_PROTOCOL = 65,
  EXIT_REAP_UNCONFIRMED = 70,  // A stand-in could not confirm a consuming wait for its grandchild.
  EXIT_OBSERVATION = 74,
  EXIT_DEADLINE = 75,
};

enum {
  OP_CHALLENGE = 1,
  OP_AUTH = 2,
  OP_ADMIT = 3,
  OP_REPORT = 4,
  OP_READY = 5,
  OP_RELEASE = 6,
  OP_DONE = 7,
  OP_SPAWN = 8,
  OP_SPAWNED = 9,
  OP_JOIN = 10,
  OP_JOINED = 11,
  OP_ANNOUNCE = 12,
  OP_PRINTED = 13,
  OP_RECEIVED = 14,
};

#define FRAME_HEADER   10
#define MAX_PAYLOAD    4096
#define SECRET_LEN     16
#define NS_PER_SEC     INT64_C(1000000000)
#define NS_PER_MS      INT64_C(1000000)
#define NO_DEADLINE    INT64_MAX
#define REPORT_FIXED   57
#define REPORT_RECORD  34
#define DETACHED_ADMIT 17

static const char job_hex[] = FIXTURE_JOB;

// Role lifetimes, measured from image entry (or from the fork for the grandchild). The protocol uses the whole
// remaining lifetime, except in a stand-in prepared for a grandchild: it stops the protocol at entry + 12 s and keeps
// the rest for ending and reaping the grandchild through entry + 14.5 s, half a second before its alarm at 15 s.
#define HANDSHAKE_NS         (3 * NS_PER_SEC)
#define SHORT_LIFETIME_S     15
#define LONG_LIFETIME_S      20
#define SHORT_LIFETIME_NS    (SHORT_LIFETIME_S * NS_PER_SEC)
#define LONG_LIFETIME_NS     (LONG_LIFETIME_S * NS_PER_SEC)
#define STANDIN_PROTOCOL_NS  (12 * NS_PER_SEC)
#define STANDIN_REAP_NS      (INT64_C(14500) * NS_PER_MS)
#define PAUSE_NS             (5 * NS_PER_MS)
#define FALLBACK_REAP_PAUSES 100  // Half a second of pauses when the clock cannot be read at the start of a wait.

struct fixture {
  char role;
  pid_t controller;
  char id[33];
  uint8_t cap[SECRET_LEN];
  uint8_t gcap[SECRET_LEN];
  int has_gcap;
  int64_t entry;
  int sock;
  int lifeline;  // Read end held by the grandchild; end-of-file means the stand-in wants it gone.
  char exe[PATH_MAX];
};

struct slot {
  int fd;
  uint32_t mode;
  uint64_t dev;
  uint64_t ino;
  uint64_t rdev;
  uint8_t access;
  uint8_t append;
};

struct inventory {
  struct slot *slots;
  size_t count;
  size_t capacity;
};

// The grandchild a stand-in created and still owns, the write end of its lifeline and the bound for reaping it.
static pid_t owned_child = -1;
static int owned_lifeline = -1;
static int64_t reap_bound = 0;

// Reads the monotonic clock without exiting, so that a cleanup can fall back when the clock fails.
static int read_clock(int64_t *now) {
  struct timespec ts;
  if (clock_gettime(CLOCK_MONOTONIC, &ts) != 0) {
    return -1;
  }
  *now = (int64_t)ts.tv_sec * NS_PER_SEC + (int64_t)ts.tv_nsec;
  return 0;
}

static void pause_briefly(void) {
  struct timespec ts = {0, (long)PAUSE_NS};
  (void)nanosleep(&ts, NULL);
}

// Consumes the actual wait status of the exact owned grandchild before bound. The number of pauses is fixed when the
// wait starts, from the clock or, when it cannot be read, from a fixed fallback, so a failing clock never extends the
// wait. Returns 1 when the child was reaped, 0 when the bound passed and -1 when waitpid failed; only a reap ends
// ownership.
static int wait_owned_child(int64_t bound, int *status) {
  int64_t now = 0;
  int64_t pauses = FALLBACK_REAP_PAUSES;
  if (owned_child <= 0) {
    return -1;
  }
  if (read_clock(&now) == 0) {
    pauses = bound > now ? (bound - now) / PAUSE_NS : 0;
  }
  for (;;) {
    pid_t got = waitpid(owned_child, status, WNOHANG);
    if (got == owned_child) {
      owned_child = -1;
      return 1;
    }
    if (got < 0 && errno != EINTR) {
      return -1;
    }
    if (pauses <= 0 || (read_clock(&now) == 0 && now >= bound)) {
      return 0;
    }
    pauses--;
    pause_briefly();
  }
}

// Every exit of a stand-in that owns a grandchild first ends it without a signal, by closing the lifeline, and then
// consumes that child's wait status within the reserved bound. Without that proof the stand-in exits 70, never with
// the status of the failure that started the cleanup.
static _Noreturn void finish(int code) {
  if (owned_lifeline >= 0) {
    (void)close(owned_lifeline);
    owned_lifeline = -1;
  }
  if (owned_child > 0) {
    int status = 0;
    if (wait_owned_child(reap_bound, &status) != 1) {
      _exit(EXIT_REAP_UNCONFIRMED);
    }
  }
  _exit(code);
}

// A clock failure is an observation failure; in a stand-in that owns a grandchild it goes through the same cleanup.
static int64_t monotonic_ns(void) {
  int64_t now = 0;
  if (read_clock(&now) != 0) {
    finish(EXIT_OBSERVATION);
  }
  return now;
}

// Every timed process blocks SIGALRM, restores its default action, arms the timer and only then unblocks it.
static int arm_alarm(const struct itimerval *timer) {
  sigset_t alarm_only;
  struct sigaction action;
  if (sigemptyset(&alarm_only) != 0 || sigaddset(&alarm_only, SIGALRM) != 0 ||
      sigprocmask(SIG_BLOCK, &alarm_only, NULL) != 0) {
    return -1;
  }
  memset(&action, 0, sizeof action);
  action.sa_handler = SIG_DFL;
  if (sigemptyset(&action.sa_mask) != 0 || sigaction(SIGALRM, &action, NULL) != 0 ||
      setitimer(ITIMER_REAL, timer, NULL) != 0) {
    return -1;
  }
  return sigprocmask(SIG_UNBLOCK, &alarm_only, NULL);
}

// Shortens the running alarm so that it expires lifetime seconds after start.
static void tighten_alarm(int64_t start, int lifetime) {
  int64_t left = start + (int64_t)lifetime * NS_PER_SEC - monotonic_ns();
  struct itimerval timer;
  if (left <= 0) {
    _exit(EXIT_DEADLINE);
  }
  memset(&timer, 0, sizeof timer);
  timer.it_value.tv_sec = (time_t)(left / NS_PER_SEC);
  timer.it_value.tv_usec = (suseconds_t)((left % NS_PER_SEC) / 1000);
  if (timer.it_value.tv_sec == 0 && timer.it_value.tv_usec == 0) {
    timer.it_value.tv_usec = 1;
  }
  if (setitimer(ITIMER_REAL, &timer, NULL) != 0) {
    _exit(EXIT_OBSERVATION);
  }
}

static int ignore_sigpipe(void) {
  struct sigaction action;
  memset(&action, 0, sizeof action);
  action.sa_handler = SIG_IGN;
  if (sigemptyset(&action.sa_mask) != 0) {
    return -1;
  }
  return sigaction(SIGPIPE, &action, NULL);
}

static int hex_value(char c) {
  if (c >= '0' && c <= '9') {
    return c - '0';
  }
  if (c >= 'a' && c <= 'f') {
    return c - 'a' + 10;
  }
  return -1;
}

static int decode_hex(const char *text, size_t len, uint8_t *out) {
  if (len != 2 * SECRET_LEN) {
    return -1;
  }
  for (size_t i = 0; i < SECRET_LEN; i++) {
    int hi = hex_value(text[2 * i]);
    int lo = hex_value(text[2 * i + 1]);
    if (hi < 0 || lo < 0) {
      return -1;
    }
    out[i] = (uint8_t)((hi << 4) | lo);
  }
  return 0;
}

// The executed image path comes from the kernel or the loader, never from argv.
static int executed_path(char *out, size_t size) {
#if defined(__linux__)
  ssize_t n = readlink("/proc/self/exe", out, size);
  if (n <= 0 || (size_t)n >= size) {
    return -1;
  }
  out[n] = '\0';
#else
  uint32_t len = (uint32_t)size;
  if (_NSGetExecutablePath(out, &len) != 0 || memchr(out, '\0', size) == NULL) {
    return -1;
  }
#endif
  return 0;
}

static int clean_absolute(const char *path) {
  size_t len = strlen(path);
  if (len < 2 || path[0] != '/' || path[len - 1] == '/') {
    return 0;
  }
  for (const char *p = path; *p != '\0';) {
    const char *end;
    size_t part;
    p++;  // Skip the separator.
    end = strchr(p, '/');
    part = end == NULL ? strlen(p) : (size_t)(end - p);
    if (part == 0 || (part == 1 && p[0] == '.') || (part == 2 && p[0] == '.' && p[1] == '.')) {
      return 0;
    }
    p += part;
  }
  return 1;
}

// Parses a canonical positive decimal greater than one; returns the end of the digits or NULL.
static const char *parse_pid(const char *p, pid_t *out) {
  int64_t value = 0;
  const char *start = p;
  if (*p < '1' || *p > '9') {
    return NULL;
  }
  while (*p >= '0' && *p <= '9') {
    value = value * 10 + (*p - '0');
    if (value > INT32_MAX || p - start >= 10) {
      return NULL;
    }
    p++;
  }
  if (value <= 1) {
    return NULL;
  }
  *out = (pid_t)value;
  return p;
}

static int parse_hex_field(const char **cursor, uint8_t *out, char *text) {
  const char *p = *cursor;
  size_t len = 0;
  while (p[len] != '\0' && p[len] != '.') {
    len++;
  }
  if (decode_hex(p, len, out) != 0) {
    return -1;
  }
  if (text != NULL) {
    memcpy(text, p, len);
    text[len] = '\0';
  }
  *cursor = p + len;
  return 0;
}

// The basename grammar is mgwf1.<role>.<controller-pid>.<id>.<cap>[.<gcap>]; only a stand-in may carry gcap and the
// grandchild role is never accepted at image entry.
static int parse_locator(struct fixture *f) {
  const char *base;
  const char *p;
  uint8_t id_bytes[SECRET_LEN];
  if (executed_path(f->exe, sizeof f->exe) != 0 || !clean_absolute(f->exe)) {
    return -1;
  }
  base = strrchr(f->exe, '/') + 1;
  if (strncmp(base, "mgwf1.", 6) != 0) {
    return -1;
  }
  p = base + 6;
  switch (*p) {
    case 'd':
    case 's':
    case 'v':
    case 'h':
      f->role = *p;
      break;
    default:
      return -1;
  }
  p++;
  if (*p++ != '.') {
    return -1;
  }
  p = parse_pid(p, &f->controller);
  if (p == NULL || *p++ != '.') {
    return -1;
  }
  if (parse_hex_field(&p, id_bytes, f->id) != 0 || *p++ != '.') {
    return -1;
  }
  if (parse_hex_field(&p, f->cap, NULL) != 0) {
    return -1;
  }
  if (*p == '.') {
    p++;
    if (f->role != 's' || parse_hex_field(&p, f->gcap, NULL) != 0) {
      return -1;
    }
    f->has_gcap = 1;
  }
  return *p == '\0' ? 0 : -1;
}

static int poll_timeout(int64_t deadline) {
  int64_t left;
  if (deadline == NO_DEADLINE) {
    return -1;
  }
  left = deadline - monotonic_ns();
  if (left <= 0) {
    return 0;
  }
  left = (left + NS_PER_MS - 1) / NS_PER_MS;
  return left > INT_MAX ? INT_MAX : (int)left;
}

// Waits until fd is ready for events. The grandchild's lifeline ends it without a signal.
static void await_ready(const struct fixture *f, int fd, short events, int64_t deadline) {
  for (;;) {
    struct pollfd fds[2];
    nfds_t count = 1;
    int timeout = poll_timeout(deadline);
    int n;
    if (timeout == 0) {
      finish(EXIT_DEADLINE);
    }
    fds[0].fd = fd;
    fds[0].events = events;
    fds[0].revents = 0;
    if (f->lifeline >= 0) {
      fds[1].fd = f->lifeline;
      fds[1].events = POLLIN;
      fds[1].revents = 0;
      count = 2;
    }
    n = poll(fds, count, timeout);
    if (n < 0) {
      if (errno == EINTR) {
        continue;
      }
      finish(EXIT_OBSERVATION);
    }
    if (n == 0) {
      continue;  // The next iteration decides whether the deadline passed.
    }
    if (count == 2 && fds[1].revents != 0) {
      _exit(EXIT_OBSERVATION);
    }
    if (fds[0].revents & POLLNVAL) {
      finish(EXIT_OBSERVATION);
    }
    if (fds[0].revents != 0) {
      return;
    }
  }
}

static void read_exact(const struct fixture *f, uint8_t *buf, size_t len, int64_t deadline) {
  size_t done = 0;
  while (done < len) {
    ssize_t n;
    await_ready(f, f->sock, POLLIN, deadline);
    n = read(f->sock, buf + done, len - done);
    if (n > 0) {
      done += (size_t)n;
    } else if (n == 0) {
      finish(EXIT_OBSERVATION);
    } else if (errno != EINTR && errno != EAGAIN && errno != EWOULDBLOCK) {
      finish(EXIT_OBSERVATION);
    }
  }
}

static void write_exact(const struct fixture *f, const uint8_t *buf, size_t len, int64_t deadline) {
  size_t done = 0;
  while (done < len) {
    ssize_t n;
    await_ready(f, f->sock, POLLOUT, deadline);
    n = write(f->sock, buf + done, len - done);
    if (n > 0) {
      done += (size_t)n;
    } else if (n < 0 && errno != EINTR && errno != EAGAIN && errno != EWOULDBLOCK) {
      finish(EXIT_OBSERVATION);
    }
  }
}

static void put_u16(uint8_t *p, uint16_t v) {
  p[0] = (uint8_t)(v >> 8);
  p[1] = (uint8_t)v;
}

static void put_u32(uint8_t *p, uint32_t v) {
  for (int i = 0; i < 4; i++) {
    p[i] = (uint8_t)(v >> (24 - 8 * i));
  }
}

static void put_u64(uint8_t *p, uint64_t v) {
  for (int i = 0; i < 8; i++) {
    p[i] = (uint8_t)(v >> (56 - 8 * i));
  }
}

static uint64_t get_u64(const uint8_t *p) {
  uint64_t v = 0;
  for (int i = 0; i < 8; i++) {
    v = (v << 8) | p[i];
  }
  return v;
}

static void send_frame(const struct fixture *f, uint8_t op, const uint8_t *payload, size_t len, int64_t deadline) {
  uint8_t frame[FRAME_HEADER + MAX_PAYLOAD];
  if (len > MAX_PAYLOAD) {
    finish(EXIT_OBSERVATION);
  }
  memcpy(frame, "MGWF", 4);
  frame[4] = 1;
  frame[5] = (uint8_t)f->role;
  frame[6] = op;
  frame[7] = 0;
  put_u16(frame + 8, (uint16_t)len);
  if (len > 0) {
    memcpy(frame + FRAME_HEADER, payload, len);
  }
  write_exact(f, frame, FRAME_HEADER + len, deadline);
}

// Reads one frame header for this role and returns its opcode and advertised payload length. Any wrong fixed field
// ends the process before a payload byte is read.
static uint8_t recv_header(const struct fixture *f, size_t *len, int64_t deadline) {
  uint8_t header[FRAME_HEADER];
  size_t length;
  read_exact(f, header, sizeof header, deadline);
  if (memcmp(header, "MGWF", 4) != 0 || header[4] != 1 || header[5] != (uint8_t)f->role || header[7] != 0) {
    finish(EXIT_PROTOCOL);
  }
  length = ((size_t)header[8] << 8) | header[9];
  if (length > MAX_PAYLOAD) {
    finish(EXIT_PROTOCOL);
  }
  *len = length;
  return header[6];
}

// Receives exactly the expected opcode with exactly want payload bytes into a destination of capacity bytes. The
// opcode, the length and the destination's capacity are all decided from the header, before the payload is read.
static void expect_frame(const struct fixture *f, uint8_t op, uint8_t *payload, size_t capacity, size_t want,
                         int64_t deadline) {
  size_t len = 0;
  uint8_t got = recv_header(f, &len, deadline);
  if (got != op || len != want || want > capacity) {
    finish(EXIT_PROTOCOL);
  }
  if (want > 0) {
    read_exact(f, payload, want, deadline);
  }
}

static int peer_matches(int fd, pid_t controller) {
#if defined(__linux__)
  struct ucred cred;
  socklen_t len = sizeof cred;
  if (getsockopt(fd, SOL_SOCKET, SO_PEERCRED, &cred, &len) != 0 || len != sizeof cred) {
    return 0;
  }
  return cred.uid == geteuid() && cred.pid == controller;
#else
  struct xucred cred;
  pid_t pid = 0;
  socklen_t len = sizeof cred;
  socklen_t pid_len = sizeof pid;
  if (getsockopt(fd, SOL_LOCAL, LOCAL_PEERCRED, &cred, &len) != 0 || len != sizeof cred ||
      cred.cr_version != XUCRED_VERSION) {
    return 0;
  }
  if (getsockopt(fd, SOL_LOCAL, LOCAL_PEERPID, &pid, &pid_len) != 0 || pid_len != sizeof pid) {
    return 0;
  }
  return cred.cr_uid == geteuid() && pid == controller;
#endif
}

static void connect_controller(struct fixture *f, int64_t deadline) {
  struct sockaddr_un addr;
  int flags;
  int rc;
  static const char prefix[] = "/tmp/mgwf-";
  memset(&addr, 0, sizeof addr);
  addr.sun_family = AF_UNIX;
  _Static_assert(sizeof prefix - 1 + 2 * SECRET_LEN + 2 < sizeof addr.sun_path, "socket path must fit");
  memcpy(addr.sun_path, prefix, sizeof prefix - 1);
  memcpy(addr.sun_path + sizeof prefix - 1, f->id, 2 * SECRET_LEN);
  memcpy(addr.sun_path + sizeof prefix - 1 + 2 * SECRET_LEN, "/s", 2);
  f->sock = socket(AF_UNIX, SOCK_STREAM, 0);
  if (f->sock < 0) {
    finish(EXIT_OBSERVATION);
  }
  flags = fcntl(f->sock, F_GETFL);
  if (flags < 0 || fcntl(f->sock, F_SETFL, flags | O_NONBLOCK) != 0 || fcntl(f->sock, F_SETFD, FD_CLOEXEC) != 0) {
    finish(EXIT_OBSERVATION);
  }
  for (;;) {
    rc = connect(f->sock, (const struct sockaddr *)&addr, (socklen_t)sizeof addr);
    if (rc == 0) {
      break;
    }
    if (errno == EAGAIN) {
      if (monotonic_ns() >= deadline) {
        finish(EXIT_DEADLINE);
      }
      pause_briefly();  // A full listen backlog on Linux; retry within the handshake budget.
      continue;
    }
    if (errno == EINPROGRESS || errno == EINTR) {
      int err = 0;
      socklen_t len = sizeof err;
      await_ready(f, f->sock, POLLOUT, deadline);
      if (getsockopt(f->sock, SOL_SOCKET, SO_ERROR, &err, &len) != 0 || err != 0) {
        finish(EXIT_OBSERVATION);
      }
      break;
    }
    finish(EXIT_OBSERVATION);
  }
  if (!peer_matches(f->sock, f->controller)) {
    finish(EXIT_UNADMITTED);
  }
}

// Authenticates over the control connection and receives ADMIT into admission, whose capacity is the detached
// role's admission payload for that role and zero for the others.
static void handshake(struct fixture *f, const uint8_t *cap, uint8_t *admission, size_t capacity, int64_t deadline) {
  uint8_t challenge[SECRET_LEN];
  uint8_t auth[3 * SECRET_LEN + 4];
  uint8_t tag[SECRET_LEN];
  if (decode_hex(job_hex, strlen(job_hex), tag) != 0) {
    finish(EXIT_UNADMITTED);
  }
  connect_controller(f, deadline);
  expect_frame(f, OP_CHALLENGE, challenge, sizeof challenge, sizeof challenge, deadline);
  memcpy(auth, challenge, SECRET_LEN);
  memcpy(auth + SECRET_LEN, cap, SECRET_LEN);
  put_u32(auth + 2 * SECRET_LEN, (uint32_t)getpid());
  memcpy(auth + 2 * SECRET_LEN + 4, tag, SECRET_LEN);
  send_frame(f, OP_AUTH, auth, sizeof auth, deadline);
  expect_frame(f, OP_ADMIT, admission, capacity, f->role == 'd' ? DETACHED_ADMIT : 0, deadline);
}

static void encode_slot_mode(struct slot *s, const struct stat *st, int flags) {
  s->mode = (uint32_t)(st->st_mode & (S_IFMT | 07777));
  s->dev = (uint64_t)st->st_dev;
  s->ino = (uint64_t)st->st_ino;
  s->rdev = (uint64_t)st->st_rdev;
  s->append = (uint8_t)((flags & O_APPEND) != 0);
}

#if defined(__APPLE__)
// Darwin's dev_t is a signed 32-bit value; report its bit pattern, as the controller does.
static void normalize_devices(struct slot *s, const struct stat *st) {
  s->dev = (uint64_t)(uint32_t)st->st_dev;
  s->rdev = (uint64_t)(uint32_t)st->st_rdev;
}
#endif

// Records every open slot below the soft descriptor limit before the fixture opens anything. EBADF marks an unused
// slot; any other error, an unrepresentable limit or a sample larger than one report invalidates the observation.
static void snapshot_slots(struct inventory *inv, int64_t deadline) {
  struct rlimit limit;
  size_t max_records = (MAX_PAYLOAD - REPORT_FIXED) / REPORT_RECORD;
  if (getrlimit(RLIMIT_NOFILE, &limit) != 0 || limit.rlim_cur == RLIM_INFINITY || limit.rlim_cur > (rlim_t)INT_MAX ||
      limit.rlim_cur == 0) {
    _exit(EXIT_OBSERVATION);
  }
  inv->capacity = max_records;
  inv->count = 0;
  inv->slots = calloc(max_records, sizeof *inv->slots);
  if (inv->slots == NULL) {
    _exit(EXIT_OBSERVATION);
  }
  for (int fd = 0; fd < (int)limit.rlim_cur; fd++) {
    struct stat st;
    struct slot *s;
    int flags;
    if ((fd & 4095) == 4095 && monotonic_ns() >= deadline) {
      _exit(EXIT_OBSERVATION);  // An incomplete scan invalidates the sample.
    }
    flags = fcntl(fd, F_GETFL);
    if (flags < 0) {
      if (errno == EBADF) {
        continue;
      }
      _exit(EXIT_OBSERVATION);
    }
    if (fstat(fd, &st) != 0 || inv->count == inv->capacity) {
      _exit(EXIT_OBSERVATION);
    }
    s = &inv->slots[inv->count++];
    s->fd = fd;
    switch (flags & O_ACCMODE) {
      case O_RDONLY:
        s->access = 0;
        break;
      case O_WRONLY:
        s->access = 1;
        break;
      case O_RDWR:
        s->access = 2;
        break;
      default:
        _exit(EXIT_OBSERVATION);
    }
    encode_slot_mode(s, &st, flags);
#if defined(__APPLE__)
    normalize_devices(s, &st);
#endif
  }
}

static int slot_recorded(const struct inventory *inv, long fd) {
  for (size_t i = 0; i < inv->count; i++) {
    if (inv->slots[i].fd == fd) {
      return 1;
    }
  }
  return 0;
}

#if defined(__linux__)
static long parse_fd_name(const char *name) {
  long value = 0;
  if (name[0] == '\0' || (name[0] == '0' && name[1] != '\0')) {
    return -1;
  }
  for (const char *p = name; *p != '\0'; p++) {
    if (*p < '0' || *p > '9') {
      return -1;
    }
    value = value * 10 + (*p - '0');
    if (value > INT_MAX) {
      return -1;
    }
  }
  return value;
}

// A lowered limit can hide higher open slots from the scan; the kernel's own list must equal the snapshot.
static void verify_slots(const struct inventory *inv) {
  DIR *dir = opendir("/proc/self/fd");
  struct dirent *entry;
  size_t listed = 0;
  int own;
  if (dir == NULL) {
    _exit(EXIT_OBSERVATION);
  }
  own = dirfd(dir);
  if (own < 0) {
    _exit(EXIT_OBSERVATION);
  }
  for (;;) {
    long fd;
    errno = 0;
    entry = readdir(dir);
    if (entry == NULL) {
      break;
    }
    if (strcmp(entry->d_name, ".") == 0 || strcmp(entry->d_name, "..") == 0) {
      continue;
    }
    fd = parse_fd_name(entry->d_name);
    if (fd < 0) {
      _exit(EXIT_OBSERVATION);
    }
    if (fd == own) {
      continue;
    }
    if (!slot_recorded(inv, fd)) {
      _exit(EXIT_OBSERVATION);
    }
    listed++;
  }
  if (errno != 0 || closedir(dir) != 0 || listed != inv->count) {
    _exit(EXIT_OBSERVATION);
  }
}
#else
// A lowered limit can hide higher open slots from the scan; a complete, untruncated kernel list must equal it.
static void verify_slots(const struct inventory *inv) {
  int estimate = proc_pidinfo(getpid(), PROC_PIDLISTFDS, 0, NULL, 0);
  size_t capacity;
  struct proc_fdinfo *list = NULL;
  int bytes = 0;
  int complete = 0;
  if (estimate <= 0) {
    _exit(EXIT_OBSERVATION);
  }
  capacity = (size_t)estimate / sizeof *list + inv->count + 64;
  for (int attempt = 0; attempt < 4 && !complete; attempt++) {
    free(list);
    if (capacity > (size_t)INT_MAX / sizeof *list) {
      _exit(EXIT_OBSERVATION);
    }
    list = calloc(capacity, sizeof *list);
    if (list == NULL) {
      _exit(EXIT_OBSERVATION);
    }
    bytes = proc_pidinfo(getpid(), PROC_PIDLISTFDS, 0, list, (int)(capacity * sizeof *list));
    if (bytes <= 0 || (size_t)bytes % sizeof *list != 0) {
      _exit(EXIT_OBSERVATION);
    }
    if ((size_t)bytes < capacity * sizeof *list) {
      complete = 1;  // A list that does not fill the buffer is the whole list.
    } else {
      capacity *= 2;
    }
  }
  if (!complete) {
    _exit(EXIT_OBSERVATION);
  }
  for (size_t i = 0; i < (size_t)bytes / sizeof *list; i++) {
    if (!slot_recorded(inv, list[i].proc_fd)) {
      _exit(EXIT_OBSERVATION);
    }
  }
  if ((size_t)bytes / sizeof *list != inv->count) {
    _exit(EXIT_OBSERVATION);
  }
  free(list);
}
#endif

static const struct slot *find_slot(const struct inventory *inv, int fd) {
  for (size_t i = 0; i < inv->count; i++) {
    if (inv->slots[i].fd == fd) {
      return &inv->slots[i];
    }
  }
  return NULL;
}

static size_t build_report(const struct fixture *f, const struct inventory *inv, int argc, char **argv, uint8_t *out) {
  static const char *const expected[] = {"SDTT_PLAIN=1", "SDTT_EMPTY=", "SDTT_EQUALS=a=b=c", "SDTT_SPACE=two words"};
  enum { EXPECTED = sizeof expected / sizeof expected[0] };
  int matched_entry[EXPECTED] = {0};
  uint32_t total = 0;
  uint32_t matched = 0;
  struct stat cwd;
  struct stat null_dev;
  const struct slot *in = find_slot(inv, 0);
  uint8_t stdin_null = 0;
  uint8_t readable = 0;
  uint8_t eof = 0;
  uint8_t *p = out;
  uint64_t cwd_dev;
  uint64_t null_rdev;
  if (REPORT_FIXED + inv->count * REPORT_RECORD > MAX_PAYLOAD) {
    _exit(EXIT_OBSERVATION);
  }
  if (stat(".", &cwd) != 0 || stat("/dev/null", &null_dev) != 0) {
    _exit(EXIT_OBSERVATION);
  }
#if defined(__APPLE__)
  cwd_dev = (uint64_t)(uint32_t)cwd.st_dev;
  null_rdev = (uint64_t)(uint32_t)null_dev.st_rdev;
#else
  cwd_dev = (uint64_t)cwd.st_dev;
  null_rdev = (uint64_t)null_dev.st_rdev;
#endif
  for (char **e = environ; *e != NULL; e++) {
    total++;
    for (size_t i = 0; i < EXPECTED; i++) {
      if (!matched_entry[i] && strcmp(*e, expected[i]) == 0) {
        matched_entry[i] = 1;
        matched++;
        break;
      }
    }
  }
  if (in != NULL && S_ISCHR(in->mode) && S_ISCHR(null_dev.st_mode) && in->rdev == null_rdev) {
    stdin_null = 1;
    readable = (uint8_t)(in->access == 0 || in->access == 2);
  }
  if (stdin_null && readable) {
    uint8_t byte;
    ssize_t n;
    do {
      n = read(0, &byte, 1);
    } while (n < 0 && errno == EINTR);
    if (n < 0) {
      _exit(EXIT_OBSERVATION);
    }
    eof = (uint8_t)(n == 0);
  }
  put_u32(p, (uint32_t)getpid());
  put_u32(p + 4, (uint32_t)getsid(0));
  put_u32(p + 8, (uint32_t)getpgrp());
  put_u64(p + 12, cwd_dev);
  put_u64(p + 20, (uint64_t)cwd.st_ino);
  put_u32(p + 28, (uint32_t)argc);
  p[32] = (uint8_t)(argc >= 1 && strcmp(argv[0], f->exe) == 0);
  p[33] = (uint8_t)(argc == 2 && strcmp(argv[1], "serve-shim") == 0);
  put_u32(p + 34, total);
  put_u32(p + 38, matched);
  put_u32(p + 42, (uint32_t)EXPECTED - matched);
  put_u32(p + 46, total - matched);
  p[50] = stdin_null;
  p[51] = readable;
  p[52] = eof;
  put_u32(p + 53, (uint32_t)inv->count);
  p += REPORT_FIXED;
  for (size_t i = 0; i < inv->count; i++) {
    const struct slot *s = &inv->slots[i];
    put_u32(p, (uint32_t)s->fd);
    put_u32(p + 4, s->mode);
    put_u64(p + 8, s->dev);
    put_u64(p + 16, s->ino);
    put_u64(p + 24, s->rdev);
    p[32] = s->access;
    p[33] = s->append;
    p += REPORT_RECORD;
  }
  return (size_t)(p - out);
}

// Writes a marker through an inherited slot only when it is the admitted regular log.
static void write_marker(const struct inventory *inv, int fd, const char *text, uint64_t dev, uint64_t ino) {
  const struct slot *s = find_slot(inv, fd);
  size_t len = strlen(text);
  size_t done = 0;
  if (s == NULL || !S_ISREG(s->mode) || s->dev != dev || s->ino != ino || s->access == 0) {
    return;
  }
  while (done < len) {
    ssize_t n = write(fd, text + done, len - done);
    if (n > 0) {
      done += (size_t)n;
    } else if (n == 0 || errno != EINTR) {
      _exit(EXIT_OBSERVATION);
    }
  }
}

static int run_detached(struct fixture *f, int argc, char **argv) {
  struct inventory inv;
  uint8_t admission[DETACHED_ADMIT];
  uint8_t report[MAX_PAYLOAD];
  uint8_t marks;
  uint64_t dev;
  uint64_t ino;
  size_t len;
  int64_t handshake_deadline = f->entry + HANDSHAKE_NS;
  int64_t deadline = f->entry + SHORT_LIFETIME_NS;
  snapshot_slots(&inv, handshake_deadline);
  verify_slots(&inv);
  len = build_report(f, &inv, argc, argv, report);
  handshake(f, f->cap, admission, sizeof admission, handshake_deadline);
  marks = admission[0];
  dev = get_u64(admission + 1);
  ino = get_u64(admission + 9);
  if (marks > 1 || (marks == 0 && (dev != 0 || ino != 0))) {
    finish(EXIT_PROTOCOL);
  }
  send_frame(f, OP_REPORT, report, len, deadline);
  if (marks == 1) {
    write_marker(&inv, 1, "mgwf stdout\n", dev, ino);
    write_marker(&inv, 2, "mgwf stderr\n", dev, ino);
  }
  send_frame(f, OP_READY, NULL, 0, deadline);
  expect_frame(f, OP_RELEASE, NULL, 0, 0, deadline);
  send_frame(f, OP_DONE, NULL, 0, deadline);
  return 0;
}

static int run_grandchild(struct fixture *f) {
  uint8_t ready[12];
  int64_t handshake_deadline = f->entry + HANDSHAKE_NS;
  int64_t deadline = f->entry + SHORT_LIFETIME_NS;
  handshake(f, f->gcap, NULL, 0, handshake_deadline);
  put_u32(ready, (uint32_t)getpid());
  put_u32(ready + 4, (uint32_t)getsid(0));
  put_u32(ready + 8, (uint32_t)getpgrp());
  send_frame(f, OP_READY, ready, sizeof ready, deadline);
  expect_frame(f, OP_RELEASE, NULL, 0, 0, deadline);
  send_frame(f, OP_DONE, NULL, 0, deadline);
  return 0;
}

// Forks the one grandchild an admitted stand-in may create. The new branch arms its own alarm first, drops the
// stand-in's control connection, starts a new session and authenticates separately with the secondary capability.
static void spawn_grandchild(struct fixture *f, int64_t deadline) {
  int life[2];
  uint8_t spawned[4];
  pid_t child;
  struct sigaction action;
  memset(&action, 0, sizeof action);
  action.sa_handler = SIG_DFL;  // An inherited ignored SIGCHLD would discard the status the stand-in must consume.
  if (sigemptyset(&action.sa_mask) != 0 || sigaction(SIGCHLD, &action, NULL) != 0 || pipe(life) != 0) {
    finish(EXIT_OBSERVATION);
  }
  child = fork();
  if (child < 0) {
    (void)close(life[0]);
    (void)close(life[1]);
    finish(EXIT_OBSERVATION);
  }
  if (child == 0) {
    struct itimerval timer;
    memset(&timer, 0, sizeof timer);
    timer.it_value.tv_sec = SHORT_LIFETIME_S;
    if (arm_alarm(&timer) != 0) {
      _exit(EXIT_OBSERVATION);
    }
    f->entry = monotonic_ns();
    owned_child = -1;
    owned_lifeline = -1;
    if (close(life[1]) != 0 || close(f->sock) != 0 || setsid() < 0) {
      _exit(EXIT_OBSERVATION);
    }
    f->sock = -1;
    f->lifeline = life[0];
    f->role = 'g';
    _exit(run_grandchild(f));
  }
  owned_child = child;
  owned_lifeline = life[1];
  reap_bound = f->entry + STANDIN_REAP_NS;
  if (close(life[0]) != 0) {
    finish(EXIT_OBSERVATION);
  }
  put_u32(spawned, (uint32_t)child);
  send_frame(f, OP_SPAWNED, spawned, sizeof spawned, deadline);
}

// Only a stand-in prepared for a grandchild reserves time after its protocol for ending and reaping it.
static int run_standin(struct fixture *f) {
  int64_t handshake_deadline = f->entry + HANDSHAKE_NS;
  int64_t deadline = f->entry + (f->has_gcap ? STANDIN_PROTOCOL_NS : SHORT_LIFETIME_NS);
  size_t len = 0;
  handshake(f, f->cap, NULL, 0, handshake_deadline);
  send_frame(f, OP_READY, NULL, 0, deadline);
  switch (recv_header(f, &len, deadline)) {
    case OP_RELEASE:
      if (len != 0) {
        finish(EXIT_PROTOCOL);
      }
      send_frame(f, OP_DONE, NULL, 0, deadline);
      return 0;
    case OP_SPAWN:
      if (len != 0 || !f->has_gcap) {
        finish(EXIT_PROTOCOL);
      }
      break;
    default:
      finish(EXIT_PROTOCOL);
  }
  spawn_grandchild(f, deadline);
  // Only JOIN is valid now; a second SPAWN or an early RELEASE ends the grandchild and fails.
  expect_frame(f, OP_JOIN, NULL, 0, 0, deadline);
  {
    int status = 0;
    uint8_t joined[5];
    pid_t child = owned_child;
    int waited = wait_owned_child(deadline, &status);
    if (waited != 1) {
      // The child is still owned: finish ends it through the lifeline and must reap it, or it exits 70.
      finish(waited == 0 ? EXIT_DEADLINE : EXIT_OBSERVATION);
    }
    put_u32(joined, (uint32_t)child);
    joined[4] = (uint8_t)(WIFEXITED(status) ? WEXITSTATUS(status) : 255);
    send_frame(f, OP_JOINED, joined, sizeof joined, deadline);
    if (!WIFEXITED(status) || WEXITSTATUS(status) != 0) {
      finish(EXIT_OBSERVATION);
    }
  }
  expect_frame(f, OP_RELEASE, NULL, 0, 0, deadline);
  send_frame(f, OP_DONE, NULL, 0, deadline);
  return 0;
}

static void write_version(void) {
  static const char line[] = "1.2.4\n";
  size_t done = 0;
  while (done < sizeof line - 1) {
    ssize_t n = write(1, line + done, sizeof line - 1 - done);
    if (n > 0) {
      done += (size_t)n;
    } else if (n == 0 || errno != EINTR) {
      _exit(EXIT_OBSERVATION);
    }
  }
}

// The exit status is 0 only after RECEIVED; an end of stream before it is 74.
static int run_version(struct fixture *f) {
  int64_t handshake_deadline = f->entry + HANDSHAKE_NS;
  int64_t deadline = f->entry + LONG_LIFETIME_NS;
  handshake(f, f->cap, NULL, 0, handshake_deadline);
  send_frame(f, OP_ANNOUNCE, NULL, 0, deadline);
  expect_frame(f, OP_RELEASE, NULL, 0, 0, deadline);
  write_version();
  send_frame(f, OP_PRINTED, NULL, 0, deadline);
  expect_frame(f, OP_RECEIVED, NULL, 0, 0, deadline);
  return 0;
}

// The hang role announces and then stays silent; only its own alarm or its controller ends it.
static int run_hang(struct fixture *f) {
  size_t len = 0;
  int64_t handshake_deadline = f->entry + HANDSHAKE_NS;
  handshake(f, f->cap, NULL, 0, handshake_deadline);
  send_frame(f, OP_ANNOUNCE, NULL, 0, f->entry + LONG_LIFETIME_NS);
  (void)recv_header(f, &len, NO_DEADLINE);  // Any frame is refused from its header; its body is never read.
  _exit(EXIT_PROTOCOL);
}

int main(int argc, char **argv) {
  struct itimerval timer;
  struct fixture f;
  memset(&timer, 0, sizeof timer);
  timer.it_value.tv_sec = LONG_LIFETIME_S;
  if (arm_alarm(&timer) != 0) {
    return EXIT_OBSERVATION;
  }
  memset(&f, 0, sizeof f);
  f.entry = monotonic_ns();
  f.sock = -1;
  f.lifeline = -1;
  if (ignore_sigpipe() != 0) {
    return EXIT_OBSERVATION;
  }
  if (parse_locator(&f) != 0) {
    return EXIT_UNADMITTED;
  }
  switch (f.role) {
    case 'd':
      tighten_alarm(f.entry, SHORT_LIFETIME_S);
      return run_detached(&f, argc, argv);
    case 's':
      tighten_alarm(f.entry, SHORT_LIFETIME_S);
      return run_standin(&f);
    case 'v':
      return run_version(&f);
    case 'h':
      return run_hang(&f);
    default:
      return EXIT_UNADMITTED;
  }
}
