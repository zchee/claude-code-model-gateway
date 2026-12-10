// Copyright 2026 The claude-model-gateway Authors.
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
#include <netinet/in.h>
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
  #include <sys/acl.h>
  #include <sys/proc_info.h>
  #include <sys/ucred.h>
#else
  #error "the native fixture supports only Linux and macOS"
#endif

#ifndef FIXTURE_JOB
  #error "FIXTURE_JOB must hold the job tag as 32 lowercase hexadecimal digits"
#endif

_Static_assert(sizeof(FIXTURE_JOB) == 33, "FIXTURE_JOB must hold 32 hexadecimal digits");

#ifndef FIXTURE_VARIANT
  #define FIXTURE_VARIANT 0
#endif

_Static_assert(FIXTURE_VARIANT == 0 || (FIXTURE_VARIANT >= 1 && FIXTURE_VARIANT <= 4),
               "FIXTURE_VARIANT must be 0 or 1..4");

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
  OP_WORKER_TERM = 15,
  OP_WORKER_REFUSED = 16,
  OP_WORKER_RETIRED = 17,
  OP_WORKER_EXIT = 18,
  OP_WORKER_EXITING = 19,
  OP_WORKER_DENIED = 20,
  OP_OUTPUT = 15,
  OP_COMPLETED = 16,
  OP_LOGIN_EXIT = 15,
  OP_LOGIN_KILL = 16,
  OP_LOGIN_HOLD = 17,
  OP_LOGIN_ARMED = 18,
  OP_LOGIN_INPUT = 19,
  OP_LOGIN_MARK = 20,
  OP_LOGIN_MARKED = 21,
};

#define FRAME_HEADER        10
#define MAX_PAYLOAD         4096
#define SECRET_LEN          16
#define NS_PER_SEC          INT64_C(1000000000)
#define NS_PER_MS           INT64_C(1000000)
#define NO_DEADLINE         INT64_MAX
#define REPORT_FIXED        57
#define REPORT_RECORD       34
#define DETACHED_ADMIT      17
#define LOGIN_REPORT_HEADER 9
#define LOGIN_MAX_INPUT     64

// The worker family. One staged image answers "version" and "serve-worker"; the tickets file beside it holds a bank
// of one-use tickets for each, and the CHALLENGE names the ticket the controller expects by its index in the bank.
#define MAX_BANK             16
#define TICKETS_FIXED        2
#define WORKER_ADMIT         (1 + SECRET_LEN + 2 + 2 * SECRET_LEN)
#define WORKER_EVENT         (SECRET_LEN + 4 + 8)
#define WORKER_EXIT          (3 * SECRET_LEN + 1)
#define MODE_EXIT_AFTER_TERM 1
#define MODE_STAY_AFTER_TERM 2

// The scripted role. Its AUTH ends with the executed image's device and inode; its ADMIT is the environment mask,
// what follows the output (0 exit, 1 hold), the exit status, the output kind and a length-prefixed operand.
#define IMAGE_ID           16
#define SCRIPT_ADMIT_FIXED 6
#define SCRIPT_MAX_LINE    96
#define SCRIPT_ADMIT_MAX   (SCRIPT_ADMIT_FIXED + SCRIPT_MAX_LINE)
#define SCRIPT_MAX_PART    UINT32_C(999999999)
#define SCRIPT_MIN_COUNT   8
#define SCRIPT_MAX_COUNT   8192
#define SCRIPT_MAX_EXIT    4096
#define SCRIPT_CATALOG     2  // The environment catalog's keys; every mask bit from this one up is reserved.

static const char job_hex[] = FIXTURE_JOB;

// Role lifetimes, measured from image entry (or from the fork for the grandchild). The protocol uses the whole
// remaining lifetime, except in a stand-in prepared for a grandchild: it stops the protocol at entry + 12 s and keeps
// the rest for ending and reaping the grandchild through entry + 14.5 s, half a second before its alarm at 15 s.
#define HANDSHAKE_NS         (3 * NS_PER_SEC)
#define SHORT_LIFETIME_S     15
#define LONG_LIFETIME_S      20
#define SHORT_LIFETIME_NS    (SHORT_LIFETIME_S * NS_PER_SEC)
#define LONG_LIFETIME_NS     (LONG_LIFETIME_S * NS_PER_SEC)
#define WORKER_LIFETIME_S    60
#define WORKER_LIFETIME_NS   (WORKER_LIFETIME_S * NS_PER_SEC)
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
  uint64_t ticket_dev;
  uint64_t ticket_ino;
  int64_t entry;
  int sock;
  int lifeline;  // Read end held by the grandchild; end-of-file means the stand-in wants it gone.
  int liveness;  // A worker's liveness slot while it waits for admission; end-of-file means the supervisor left.
  int indexed;   // A worker-family launch: the CHALLENGE names a ticket of bank by its index.
  uint64_t tickets_dev;  // The worker family's tickets file, by the identity the basename names.
  uint64_t tickets_ino;
  uint8_t bank_count;
  uint8_t bank[MAX_BANK][SECRET_LEN];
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

#if FIXTURE_VARIANT == 0
// Sets the running alarm to expire lifetime seconds after start. The roles that run less than the initial fail-safe
// shorten it; the worker extends it once, measured from the same entry, as soon as its invocation is identified.
static void alarm_from_entry(int64_t start, int lifetime) {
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
#endif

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

#if FIXTURE_VARIANT == 0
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
#endif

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

#if FIXTURE_VARIANT == 0
// Parses a canonical unsigned decimal that fits in 64 bits; returns the end of the digits or NULL.
static const char *parse_u64(const char *p, uint64_t *out) {
  uint64_t value = 0;
  if (*p < '0' || *p > '9' || (*p == '0' && p[1] >= '0' && p[1] <= '9')) {
    return NULL;
  }
  while (*p >= '0' && *p <= '9') {
    uint64_t digit = (uint64_t)(*p - '0');
    if (value > (UINT64_MAX - digit) / 10) {
      return NULL;
    }
    value = value * 10 + digit;
    p++;
  }
  *out = value;
  return p;
}

static uint64_t normalize_dev_u64(dev_t d) {
#if defined(__APPLE__)
  return (uint64_t)(uint32_t)d;
#else
  return (uint64_t)d;
#endif
}

static const char *parse_u64_decimal(const char *p, uint64_t *out) {
  uint64_t value = 0;
  if (*p < '0' || *p > '9') {
    return NULL;
  }
  if (*p == '0') {
    if (p[1] >= '0' && p[1] <= '9') {
      return NULL;
    }
    *out = 0;
    return p + 1;
  }
  while (*p >= '0' && *p <= '9') {
    uint64_t digit = (uint64_t)(*p - '0');
    if (value > (UINT64_MAX - digit) / 10) {
      return NULL;
    }
    value = value * 10 + digit;
    p++;
  }
  *out = value;
  return p;
}

static int parse_login_locator(struct fixture *f) {
  static const char suffix[] = "/.claude/claude-model-gateway/bin/claude-code-proxy";
  size_t exe_len = strlen(f->exe);
  size_t suf_len = sizeof suffix - 1;
  char home_base[256];
  const char *home_end;
  const char *home_start;
  const char *p;
  uint8_t id_bytes[SECRET_LEN];
  if (exe_len <= suf_len || memcmp(f->exe + exe_len - suf_len, suffix, suf_len) != 0) {
    return -1;
  }
  home_end = f->exe + exe_len - suf_len;
  home_start = home_end;
  while (home_start > f->exe && home_start[-1] != '/') {
    home_start--;
  }
  if (home_start == f->exe || home_end <= home_start || (size_t)(home_end - home_start) >= sizeof home_base) {
    return -1;
  }
  memcpy(home_base, home_start, (size_t)(home_end - home_start));
  home_base[home_end - home_start] = '\0';
  if (strncmp(home_base, "mgwf1.p.", 8) != 0) {
    return -1;
  }
  p = home_base + 8;
  p = parse_pid(p, &f->controller);
  if (p == NULL || *p++ != '.') {
    return -1;
  }
  if (parse_hex_field(&p, id_bytes, f->id) != 0 || *p++ != '.') {
    return -1;
  }
  p = parse_u64_decimal(p, &f->ticket_dev);
  if (p == NULL || *p++ != '.') {
    return -1;
  }
  p = parse_u64_decimal(p, &f->ticket_ino);
  if (p == NULL || *p != '\0' || f->ticket_ino == 0) {
    return -1;
  }
  f->role = 'p';
  return 0;
}

// The basename grammar is mgwf1.<role>.<controller-pid>.<id>.<cap>[.<gcap>]; only a stand-in may carry gcap and the
// grandchild role is never accepted at image entry. The worker family and the scripted role carry no capability in
// their name: mgwf1.<w|a>.<controller-pid>.<id>.<tickets-dev>.<tickets-ino> names the tickets file beside the image
// by its identity. Login proxy binaries use the home locator naming
// mgwf1.p.<controller-pid>.<id>.<ticket-dev>.<ticket-ino> above .claude/model-gateway/bin/claude-code-proxy.
static int parse_locator(struct fixture *f) {
  const char *base;
  const char *p;
  uint8_t id_bytes[SECRET_LEN];
  if (executed_path(f->exe, sizeof f->exe) != 0 || !clean_absolute(f->exe)) {
    return -1;
  }
  base = strrchr(f->exe, '/') + 1;
  if (strcmp(base, "claude-code-proxy") == 0) {
    return parse_login_locator(f);
  }
  if (strncmp(base, "mgwf1.", 6) != 0) {
    return -1;
  }
  p = base + 6;
  switch (*p) {
    case 'd':
    case 's':
    case 'v':
    case 'h':
    case 'w':
    case 'a':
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
  if (f->role == 'w' || f->role == 'a') {
    p = parse_u64(p, &f->tickets_dev);
    if (p == NULL || *p++ != '.') {
      return -1;
    }
    p = parse_u64(p, &f->tickets_ino);
    return p != NULL && *p == '\0' ? 0 : -1;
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
#endif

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

// TERM is observed by its handler alone, which records it and wakes the worker's event loop through the self-pipe.
static volatile sig_atomic_t term_seen = 0;

// Set once the end of liveness was seen while a handled TERM took precedence; liveness is not polled after that.
static int liveness_over = 0;

// Reads the liveness slot once poll found it ready; as its only reader the worker cannot block here. Returns 1 at
// its end. A byte on it carries no message and is discarded. The end is only an observation; the caller decides.
static int liveness_ended(int fd) {
  uint8_t sink[64];
  ssize_t n = read(fd, sink, sizeof sink);
  if (n == 0) {
    return 1;
  }
  if (n < 0 && errno != EINTR && errno != EAGAIN && errno != EWOULDBLOCK) {
    finish(EXIT_OBSERVATION);
  }
  return 0;
}

// Acts on an observed end of liveness. The flag is read again here, at the decision: a TERM the handler already
// handled wins, whether it arrived in this wakeup or an earlier one, and the worker goes on to acknowledge it
// without watching liveness again. Otherwise the supervisor left first, a clean exit with nothing more reported.
static void decide_liveness_end(void) {
  if (term_seen) {
    liveness_over = 1;
    return;
  }
  _exit(0);
}

#if FIXTURE_VARIANT == 0
// Polls liveness without waiting, retrying an interrupted poll, and returns 1 once its end was seen.
static int liveness_gone(int fd) {
  struct pollfd pfd;
  if (liveness_over) {
    return 1;
  }
  for (;;) {
    int n;
    pfd.fd = fd;
    pfd.events = POLLIN;
    pfd.revents = 0;
    n = poll(&pfd, 1, 0);
    if (n > 0) {
      return liveness_ended(fd);
    }
    if (n == 0) {
      return 0;
    }
    if (errno != EINTR) {
      finish(EXIT_OBSERVATION);
    }
  }
}
#endif

// Waits until fd is ready for events. The grandchild's lifeline ends it without a signal; the end of a worker's
// liveness, watched while it waits for admission, ends it cleanly.
static void await_ready(const struct fixture *f, int fd, short events, int64_t deadline) {
  for (;;) {
    int watched = f->lifeline >= 0 ? f->lifeline : (liveness_over ? -1 : f->liveness);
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
    if (watched >= 0) {
      fds[1].fd = watched;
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
      if (f->lifeline >= 0) {
        _exit(EXIT_OBSERVATION);
      }
      if (liveness_ended(f->liveness)) {
        decide_liveness_end();
      }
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

#if FIXTURE_VARIANT == 0
static uint64_t get_u64(const uint8_t *p) {
  uint64_t v = 0;
  for (int i = 0; i < 8; i++) {
    v = (v << 8) | p[i];
  }
  return v;
}
#endif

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

// Returns 1 when the connected peer is the controller by its kernel UID and PID, and 0 otherwise. When gone is not
// NULL and a credential query failed only because the other end has already disconnected (ENOTCONN), *gone is set:
// that is a lost controller, not a credential that failed to verify. Either way the peer is not accepted.
static int peer_credentials(int fd, pid_t controller, int *gone) {
#if defined(__linux__)
  struct ucred cred;
  socklen_t len = sizeof cred;
  if (getsockopt(fd, SOL_SOCKET, SO_PEERCRED, &cred, &len) != 0) {
    if (gone != NULL && errno == ENOTCONN) {
      *gone = 1;
    }
    return 0;
  }
  if (len != sizeof cred) {
    return 0;
  }
  return cred.uid == geteuid() && cred.pid == controller;
#else
  struct xucred cred;
  pid_t pid = 0;
  socklen_t len = sizeof cred;
  socklen_t pid_len = sizeof pid;
  if (getsockopt(fd, SOL_LOCAL, LOCAL_PEERCRED, &cred, &len) != 0) {
    if (gone != NULL && errno == ENOTCONN) {
      *gone = 1;
    }
    return 0;
  }
  if (len != sizeof cred || cred.cr_version != XUCRED_VERSION) {
    return 0;
  }
  if (getsockopt(fd, SOL_LOCAL, LOCAL_PEERPID, &pid, &pid_len) != 0) {
    if (gone != NULL && errno == ENOTCONN) {
      *gone = 1;
    }
    return 0;
  }
  if (pid_len != sizeof pid) {
    return 0;
  }
  return cred.cr_uid == geteuid() && pid == controller;
#endif
}

static int peer_matches(int fd, pid_t controller) {
  return peer_credentials(fd, controller, NULL);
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
  if (f->role == 'a') {
    // The scripted role tells a controller that disconnected before its credentials could be read (74) from
    // credentials that differ or cannot be verified (64); both end it before any AUTH.
    int gone = 0;
    if (!peer_credentials(f->sock, f->controller, &gone)) {
      finish(gone ? EXIT_OBSERVATION : EXIT_UNADMITTED);
    }
    return;
  }
  if (!peer_matches(f->sock, f->controller)) {
    finish(EXIT_UNADMITTED);
  }
}

// Connects and answers the CHALLENGE with AUTH: the nonce, the capability, this process's ID and the job tag. A
// worker-family or scripted launch reads the ticket index the CHALLENGE names before its nonce and presents that
// ticket of its bank instead of cap; an index beyond the bank, like a CHALLENGE of another length, ends it with
// status 65 and no AUTH. image is NULL for every role but the scripted one, whose AUTH then also carries the
// executed image's device and inode.
static void authenticate(struct fixture *f, const uint8_t *cap, const uint8_t *image, int64_t deadline) {
  uint8_t challenge[1 + SECRET_LEN];
  uint8_t auth[3 * SECRET_LEN + 4 + IMAGE_ID];
  size_t auth_len = 3 * SECRET_LEN + 4;
  uint8_t tag[SECRET_LEN];
  size_t prefix = f->indexed ? 1 : 0;
  if (decode_hex(job_hex, strlen(job_hex), tag) != 0) {
    finish(EXIT_UNADMITTED);
  }
  connect_controller(f, deadline);
  expect_frame(f, OP_CHALLENGE, challenge, sizeof challenge, prefix + SECRET_LEN, deadline);
  if (f->indexed) {
    if (challenge[0] >= f->bank_count) {
      finish(EXIT_PROTOCOL);
    }
    cap = f->bank[challenge[0]];
  }
  memcpy(auth, challenge + prefix, SECRET_LEN);
  memcpy(auth + SECRET_LEN, cap, SECRET_LEN);
  put_u32(auth + 2 * SECRET_LEN, (uint32_t)getpid());
  memcpy(auth + 2 * SECRET_LEN + 4, tag, SECRET_LEN);
  if (image != NULL) {
    memcpy(auth + auth_len, image, IMAGE_ID);
    auth_len += IMAGE_ID;
  }
  send_frame(f, OP_AUTH, auth, auth_len, deadline);
}

// Authenticates and receives ADMIT into admission, whose capacity is the role's admission payload: the detached
// role and the worker receive one, the others none.
static void handshake(struct fixture *f, const uint8_t *cap, uint8_t *admission, size_t capacity, int64_t deadline) {
  size_t admit = f->role == 'd' ? DETACHED_ADMIT : f->role == 'w' ? WORKER_ADMIT : 0;
  authenticate(f, cap, NULL, deadline);
  expect_frame(f, OP_ADMIT, admission, capacity, admit, deadline);
}

#if FIXTURE_VARIANT == 0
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

static void record_stdio_slot(int fd, struct slot *out) {
  struct stat st;
  int flags = fcntl(fd, F_GETFL);
  if (flags < 0 || fstat(fd, &st) != 0) {
    _exit(EXIT_OBSERVATION);
  }
  out->fd = fd;
  switch (flags & O_ACCMODE) {
    case O_RDONLY:
      out->access = 0;
      break;
    case O_WRONLY:
      out->access = 1;
      break;
    case O_RDWR:
      out->access = 2;
      break;
    default:
      _exit(EXIT_OBSERVATION);
  }
  encode_slot_mode(out, &st, flags);
#if defined(__APPLE__)
  normalize_devices(out, &st);
#endif
}

static void load_login_evidence(struct fixture *f, uint64_t *exec_dev, uint64_t *exec_ino) {
  char bin_dir[PATH_MAX];
  const char *slash = strrchr(f->exe, '/');
  int bin_fd;
  int ticket_fd;
  int staged_fd;
  struct stat st_bin;
  struct stat st_ticket;
  struct stat st_staged;
  size_t done = 0;
  uint8_t extra;
  ssize_t n;
  if (slash == NULL || slash == f->exe || (size_t)(slash - f->exe) >= sizeof bin_dir) {
    _exit(EXIT_UNADMITTED);
  }
  memcpy(bin_dir, f->exe, (size_t)(slash - f->exe));
  bin_dir[slash - f->exe] = '\0';
  bin_fd = open(bin_dir, O_RDONLY | O_DIRECTORY | O_NOFOLLOW | O_CLOEXEC);
  if (bin_fd < 0) {
    _exit(EXIT_UNADMITTED);
  }
  if (fstat(bin_fd, &st_bin) != 0 || !S_ISDIR(st_bin.st_mode) || st_bin.st_uid != geteuid() ||
      (st_bin.st_mode & 0222) != 0) {
    (void)close(bin_fd);
    _exit(EXIT_UNADMITTED);
  }
  ticket_fd = openat(bin_fd, "tickets", O_RDONLY | O_NOFOLLOW | O_NONBLOCK | O_CLOEXEC);
  if (ticket_fd < 0) {
    (void)close(bin_fd);
    _exit(EXIT_UNADMITTED);
  }
  if (fstat(ticket_fd, &st_ticket) != 0 || !S_ISREG(st_ticket.st_mode) || st_ticket.st_uid != geteuid() ||
      (st_ticket.st_mode & 0377) != 0 || st_ticket.st_nlink != 1 || st_ticket.st_size != SECRET_LEN ||
      normalize_dev_u64(st_ticket.st_dev) != f->ticket_dev || (uint64_t)st_ticket.st_ino != f->ticket_ino) {
    (void)close(ticket_fd);
    (void)close(bin_fd);
    _exit(EXIT_UNADMITTED);
  }
  while (done < SECRET_LEN) {
    n = read(ticket_fd, f->cap + done, SECRET_LEN - done);
    if (n > 0) {
      done += (size_t)n;
    } else if (n < 0 && errno == EINTR) {
      continue;
    } else {
      (void)close(ticket_fd);
      (void)close(bin_fd);
      _exit(EXIT_UNADMITTED);
    }
  }
  do {
    n = read(ticket_fd, &extra, 1);
  } while (n < 0 && errno == EINTR);
  (void)close(ticket_fd);
  if (n != 0) {
    (void)close(bin_fd);
    _exit(EXIT_UNADMITTED);
  }

  staged_fd = openat(bin_fd, "claude-code-proxy", O_RDONLY | O_NOFOLLOW | O_CLOEXEC);
  (void)close(bin_fd);
  if (staged_fd < 0) {
    _exit(EXIT_UNADMITTED);
  }
  if (fstat(staged_fd, &st_staged) != 0 || !S_ISREG(st_staged.st_mode) || st_staged.st_uid != geteuid() ||
      (st_staged.st_mode & 0222) != 0) {
    (void)close(staged_fd);
    _exit(EXIT_UNADMITTED);
  }
#if defined(__linux__)
  {
    int self_fd = open("/proc/self/exe", O_RDONLY | O_CLOEXEC);
    struct stat st_self;
    if (self_fd < 0 || fstat(self_fd, &st_self) != 0 || st_self.st_dev != st_staged.st_dev ||
        st_self.st_ino != st_staged.st_ino) {
      if (self_fd >= 0) {
        (void)close(self_fd);
      }
      (void)close(staged_fd);
      _exit(EXIT_UNADMITTED);
    }
    (void)close(self_fd);
  }
#endif
  *exec_dev = normalize_dev_u64(st_staged.st_dev);
  *exec_ino = (uint64_t)st_staged.st_ino;
  (void)close(staged_fd);
}

static void login_handshake(struct fixture *f, uint64_t exec_dev, uint64_t exec_ino, int64_t deadline) {
  uint8_t challenge[SECRET_LEN];
  uint8_t auth[3 * SECRET_LEN + 20];
  uint8_t tag[SECRET_LEN];
  if (decode_hex(job_hex, strlen(job_hex), tag) != 0) {
    finish(EXIT_UNADMITTED);
  }
  connect_controller(f, deadline);
  expect_frame(f, OP_CHALLENGE, challenge, sizeof challenge, sizeof challenge, deadline);
  memcpy(auth, challenge, SECRET_LEN);
  memcpy(auth + SECRET_LEN, f->cap, SECRET_LEN);
  put_u32(auth + 2 * SECRET_LEN, (uint32_t)getpid());
  memcpy(auth + 2 * SECRET_LEN + 4, tag, SECRET_LEN);
  put_u64(auth + 3 * SECRET_LEN + 4, exec_dev);
  put_u64(auth + 3 * SECRET_LEN + 12, exec_ino);
  send_frame(f, OP_AUTH, auth, sizeof auth, deadline);
  expect_frame(f, OP_ADMIT, NULL, 0, 0, deadline);
}

static void login_hold(struct fixture *f, const struct slot *stdin_slot, uint64_t dev, uint64_t ino, int64_t deadline) {
  struct stat st0;
  int flags = fcntl(0, F_GETFL);
  uint8_t reply[1 + LOGIN_MAX_INPUT];
  size_t total = 0;
  int saw_eof = 0;
  if (flags < 0 || fstat(0, &st0) != 0 || !S_ISFIFO(stdin_slot->mode) || !S_ISFIFO(st0.st_mode) ||
      stdin_slot->access != 0 || (flags & O_ACCMODE) != O_RDONLY || stdin_slot->dev != dev ||
      stdin_slot->ino != ino || normalize_dev_u64(st0.st_dev) != dev || (uint64_t)st0.st_ino != ino) {
    finish(EXIT_PROTOCOL);
  }
  if (fcntl(0, F_SETFL, flags | O_NONBLOCK) != 0) {
    finish(EXIT_OBSERVATION);
  }
  send_frame(f, OP_LOGIN_ARMED, NULL, 0, deadline);
  while (!saw_eof && total < LOGIN_MAX_INPUT) {
    struct pollfd pfd[2];
    int timeout = poll_timeout(deadline);
    int rc;
    pfd[0].fd = 0;
    pfd[0].events = POLLIN;
    pfd[0].revents = 0;
    pfd[1].fd = f->sock;
    pfd[1].events = POLLIN;
    pfd[1].revents = 0;
    rc = poll(pfd, 2, timeout);
    if (rc < 0) {
      if (errno == EINTR) {
        continue;
      }
      finish(EXIT_OBSERVATION);
    }
    if (rc == 0) {
      finish(EXIT_DEADLINE);
    }
    if (pfd[1].revents != 0) {
      finish(EXIT_PROTOCOL);
    }
    if (pfd[0].revents != 0) {
      for (;;) {
        ssize_t n;
        if (total == LOGIN_MAX_INPUT) {
          break;
        }
        n = read(0, reply + 1 + total, LOGIN_MAX_INPUT - total);
        if (n > 0) {
          total += (size_t)n;
          continue;
        }
        if (n == 0) {
          saw_eof = 1;
          break;
        }
        if (errno == EINTR) {
          continue;
        }
        if (errno == EAGAIN) {
          break;
        }
        finish(EXIT_OBSERVATION);
      }
    }
  }
  reply[0] = (uint8_t)total;
  send_frame(f, OP_LOGIN_INPUT, reply, 1 + total, deadline);
}

static void login_mark(const struct fixture *f, const struct slot *stdout_slot, uint64_t dev, uint64_t ino,
                       int64_t deadline) {
  static const char marker[] = "mgwf stdout\n";
  struct stat st1;
  int flags = fcntl(1, F_GETFL);
  uint8_t wrote = 0;
  if (flags >= 0 && fstat(1, &st1) == 0 && S_ISREG(stdout_slot->mode) && S_ISREG(st1.st_mode) &&
      stdout_slot->access != 0 && (flags & O_ACCMODE) != O_RDONLY && stdout_slot->dev == dev &&
      stdout_slot->ino == ino && normalize_dev_u64(st1.st_dev) == dev && (uint64_t)st1.st_ino == ino) {
    size_t done = 0;
    size_t len = sizeof marker - 1;
    while (done < len) {
      ssize_t n = write(1, marker + done, len - done);
      if (n > 0) {
        done += (size_t)n;
      } else if (n == 0 || errno != EINTR) {
        finish(EXIT_OBSERVATION);
      }
    }
    wrote = 1;
  }
  send_frame(f, OP_LOGIN_MARKED, &wrote, 1, deadline);
}

static int run_login_proxy(struct fixture *f, int argc, char **argv) {
  struct slot stdio[3];
  uint8_t tail = 0;
  uint64_t exec_dev = 0;
  uint64_t exec_ino = 0;
  uint8_t report[LOGIN_REPORT_HEADER + 3 * REPORT_RECORD];
  uint8_t *p = report;
  int64_t handshake_deadline = f->entry + HANDSHAKE_NS;
  int64_t deadline = f->entry + LONG_LIFETIME_NS;
  int exit_only = 0;

  if (argc != 4 || argv == NULL || argv[1] == NULL || argv[2] == NULL || argv[3] == NULL ||
      strcmp(argv[1], "codex") != 0 || strcmp(argv[2], "auth") != 0) {
    return EXIT_UNADMITTED;
  }
  if (strcmp(argv[3], "login") == 0) {
    tail = 1;
  } else if (strcmp(argv[3], "device") == 0) {
    tail = 2;
  } else {
    return EXIT_UNADMITTED;
  }

  for (int fd = 0; fd < 3; fd++) {
    record_stdio_slot(fd, &stdio[fd]);
  }
  load_login_evidence(f, &exec_dev, &exec_ino);
  login_handshake(f, exec_dev, exec_ino, handshake_deadline);

  put_u32(p, (uint32_t)argc);
  p[4] = tail;
  put_u32(p + 5, (uint32_t)getppid());
  p += LOGIN_REPORT_HEADER;
  for (int i = 0; i < 3; i++) {
    put_u32(p, (uint32_t)stdio[i].fd);
    put_u32(p + 4, stdio[i].mode);
    put_u64(p + 8, stdio[i].dev);
    put_u64(p + 16, stdio[i].ino);
    put_u64(p + 24, stdio[i].rdev);
    p[32] = stdio[i].access;
    p[33] = stdio[i].append;
    p += REPORT_RECORD;
  }
  send_frame(f, OP_REPORT, report, sizeof report, deadline);
  send_frame(f, OP_READY, NULL, 0, deadline);

  for (;;) {
    size_t len = 0;
    uint8_t op = recv_header(f, &len, deadline);
    if (op == OP_LOGIN_EXIT) {
      uint8_t code = 0;
      if (len != 1) {
        finish(EXIT_PROTOCOL);
      }
      read_exact(f, &code, 1, deadline);
      send_frame(f, OP_DONE, NULL, 0, deadline);
      _exit((int)code);
    }
    if (exit_only) {
      finish(EXIT_PROTOCOL);
    }
    switch (op) {
      case OP_LOGIN_KILL: {
        uint8_t sig = 0;
        if (len != 1) {
          finish(EXIT_PROTOCOL);
        }
        read_exact(f, &sig, 1, deadline);
        if (sig != (uint8_t)SIGKILL) {
          finish(EXIT_PROTOCOL);
        }
        (void)kill(getpid(), SIGKILL);
        _exit(EXIT_OBSERVATION);
      }
      case OP_LOGIN_HOLD: {
        uint8_t ids[16];
        if (len != sizeof ids) {
          finish(EXIT_PROTOCOL);
        }
        read_exact(f, ids, sizeof ids, deadline);
        login_hold(f, &stdio[0], get_u64(ids), get_u64(ids + 8), deadline);
        exit_only = 1;
        break;
      }
      case OP_LOGIN_MARK: {
        uint8_t ids[16];
        if (len != sizeof ids) {
          finish(EXIT_PROTOCOL);
        }
        read_exact(f, ids, sizeof ids, deadline);
        login_mark(f, &stdio[1], get_u64(ids), get_u64(ids + 8), deadline);
        exit_only = 1;
        break;
      }
      default:
        finish(EXIT_PROTOCOL);
    }
  }
}
#else
#define INSTALLER_OUT_CAP 16384
#define INSTALLER_FD_CAP 64

static const uint8_t fixture_variant_tag[4] = {'i', 'v', (uint8_t)('0' + FIXTURE_VARIANT), 0};

static uint32_t get_u32(const uint8_t *p) {
  return ((uint32_t)p[0] << 24) | ((uint32_t)p[1] << 16) | ((uint32_t)p[2] << 8) | (uint32_t)p[3];
}

static uint64_t normalize_dev_val(dev_t d) {
#if defined(__APPLE__)
  return (uint64_t)(uint32_t)d;
#else
  return (uint64_t)d;
#endif
}

static void write_fd_tolerant(int fd, const void *buf, size_t len, int allow_epipe) {
  const uint8_t *p = (const uint8_t *)buf;
  size_t done = 0;
  while (done < len) {
    ssize_t n = write(fd, p + done, len - done);
    if (n > 0) {
      done += (size_t)n;
      continue;
    }
    if (n < 0 && errno == EINTR) {
      continue;
    }
    if (allow_epipe && n < 0 && errno == EPIPE) {
      return;
    }
    _exit(EXIT_OBSERVATION);
  }
}

static uint8_t observe_cwd_acl(int cwd_fd) {
#if defined(__APPLE__)
  errno = 0;
  acl_t acl = acl_get_fd_np(cwd_fd, ACL_TYPE_EXTENDED);
  if (acl == NULL) {
    return errno == ENOENT ? 1 : 3;
  }
  acl_entry_t entry = NULL;
  int rc = acl_get_entry(acl, ACL_FIRST_ENTRY, &entry);
  uint8_t state = (rc == 0) ? 2 : 1;
  (void)acl_free(acl);
  return state;
#else
  (void)cwd_fd;
  return 0;
#endif
}

static void observe_exe(uint8_t *has_exe, uint64_t *dev, uint64_t *ino) {
#if defined(__linux__)
  struct stat st;
  if (stat("/proc/self/exe", &st) == 0) {
    *has_exe = 1;
    *dev = normalize_dev_val(st.st_dev);
    *ino = (uint64_t)st.st_ino;
  }
#elif defined(__APPLE__)
  struct proc_regionwithpathinfo rpi;
  memset(&rpi, 0, sizeof rpi);
  int rc = proc_pidinfo(getpid(), PROC_PIDREGIONPATHINFO, (uint64_t)(uintptr_t)fixture_variant_tag, &rpi,
                        (int)sizeof rpi);
  if (rc == (int)sizeof rpi) {
    *has_exe = 1;
    *dev = (uint64_t)rpi.prp_vip.vip_vi.vi_stat.vst_dev;
    *ino = (uint64_t)rpi.prp_vip.vip_vi.vi_stat.vst_ino;
  }
#endif
}

static void scan_open_fds(uint32_t *fds, uint32_t *count, uint8_t *overflow, uint8_t *has_fd3, uint64_t *fd3_dev,
                          uint64_t *fd3_ino) {
  struct rlimit limit;
  if (getrlimit(RLIMIT_NOFILE, &limit) != 0 || limit.rlim_cur == RLIM_INFINITY || limit.rlim_cur > (rlim_t)INT_MAX ||
      limit.rlim_cur == 0) {
    _exit(EXIT_OBSERVATION);
  }
  int cap = (int)limit.rlim_cur;
  if (cap > 4096) {
    cap = 4096;
  }
  for (int fd = 0; fd < cap; fd++) {
    int flags = fcntl(fd, F_GETFL);
    if (flags < 0) {
      if (errno == EBADF) {
        continue;
      }
      _exit(EXIT_OBSERVATION);
    }
    if (*count < INSTALLER_FD_CAP) {
      fds[(*count)++] = (uint32_t)fd;
    } else {
      *overflow = 1;
    }
    if (fd == 3) {
      struct stat st3;
      if (fstat(3, &st3) == 0) {
        *has_fd3 = 1;
        *fd3_dev = normalize_dev_val(st3.st_dev);
        *fd3_ino = (uint64_t)st3.st_ino;
      }
    }
  }
}

static int parse_installer_token(const char *val, struct fixture *f) {
  uint8_t id_bytes[SECRET_LEN];
  const char *p = parse_pid(val, &f->controller);
  if (p == NULL || *p++ != '.') {
    return -1;
  }
  if (parse_hex_field(&p, id_bytes, f->id) != 0 || *p++ != '.') {
    return -1;
  }
  if (parse_hex_field(&p, f->cap, NULL) != 0) {
    return -1;
  }
  return *p == '\0' ? 0 : -1;
}

static int scan_installer_env(struct fixture *f, uint8_t *ambient_set) {
  static const char amb_prefix[] = "SINST_AMBIENT_SENTINEL=";
  static const char tok_prefix[] = "SINST_FIXTURE_TOKEN=";
  const char *token_val = NULL;
  int token_count = 0;
  if (environ == NULL) {
    return -1;
  }
  for (char **ep = environ; *ep != NULL; ep++) {
    const char *e = *ep;
    if (strncmp(e, amb_prefix, sizeof amb_prefix - 1) == 0) {
      *ambient_set = 1;
    } else if (strncmp(e, tok_prefix, sizeof tok_prefix - 1) == 0) {
      token_count++;
      token_val = e + (sizeof tok_prefix - 1);
    }
  }
  if (token_count != 1 || token_val == NULL) {
    return -1;
  }
  return parse_installer_token(token_val, f);
}

static void hold_until_elapsed(const struct fixture *f, uint32_t hold_ms, int64_t deadline) {
  int64_t end = monotonic_ns() + (int64_t)hold_ms * NS_PER_MS;
  if (end > deadline) {
    end = deadline;
  }
  for (;;) {
    struct pollfd pfd;
    int timeout = poll_timeout(end);
    int n;
    if (timeout == 0) {
      return;
    }
    pfd.fd = f->sock;
    pfd.events = POLLIN;
    pfd.revents = 0;
    n = poll(&pfd, 1, timeout);
    if (n < 0) {
      if (errno == EINTR) {
        continue;
      }
      _exit(EXIT_OBSERVATION);
    }
    if (n == 0) {
      if (monotonic_ns() >= end) {
        return;
      }
      continue;
    }
    // Any incoming event or hangup from the controller during a hold ends the hold without sending OP_COMPLETED.
    _exit(0);
  }
}

static int run_installer(struct fixture *f, int argc, char **argv) {
  uint8_t variant = (uint8_t)FIXTURE_VARIANT;
  if (fixture_variant_tag[2] != (uint8_t)('0' + variant)) {
    return EXIT_UNADMITTED;
  }
  uint8_t args_ok = (argc == 2 && argv != NULL && argv[1] != NULL && strcmp(argv[1], "version") == 0) ? 1 : 0;
  uint8_t ambient_set = 0;
  if (scan_installer_env(f, &ambient_set) != 0) {
    return EXIT_UNADMITTED;
  }

  uint32_t open_fds[INSTALLER_FD_CAP];
  uint32_t open_fd_count = 0;
  uint8_t fd_overflow = 0;
  uint8_t has_fd3 = 0;
  uint64_t fd3_dev = 0;
  uint64_t fd3_ino = 0;
  scan_open_fds(open_fds, &open_fd_count, &fd_overflow, &has_fd3, &fd3_dev, &fd3_ino);

  uint8_t has_exe = 0;
  uint64_t exe_dev = 0;
  uint64_t exe_ino = 0;
  observe_exe(&has_exe, &exe_dev, &exe_ino);

  uint8_t has_cwd = 0;
  uint8_t cwd_acl_state = 0;
  uint32_t cwd_mode = 0;
  uint32_t cwd_uid = 0;
  uint64_t cwd_dev = 0;
  uint64_t cwd_ino = 0;
  int cwd_fd = open(".", O_RDONLY | O_DIRECTORY);
  if (cwd_fd >= 0) {
    struct stat st_cwd;
    if (fstat(cwd_fd, &st_cwd) == 0) {
      has_cwd = 1;
      cwd_mode = (uint32_t)(st_cwd.st_mode & 07777);
      cwd_uid = (uint32_t)st_cwd.st_uid;
      cwd_dev = normalize_dev_val(st_cwd.st_dev);
      cwd_ino = (uint64_t)st_cwd.st_ino;
    }
    cwd_acl_state = observe_cwd_acl(cwd_fd);
    (void)close(cwd_fd);
  } else {
    cwd_acl_state = 3;
  }

  int64_t handshake_deadline = f->entry + HANDSHAKE_NS;
  int64_t deadline = f->entry + LONG_LIFETIME_NS;
  handshake(f, f->cap, NULL, 0, handshake_deadline);

  uint8_t announce[72 + 4 * INSTALLER_FD_CAP];
  announce[0] = variant;
  announce[1] = args_ok;
  announce[2] = ambient_set;
  announce[3] = has_fd3;
  announce[4] = has_exe;
  announce[5] = has_cwd;
  announce[6] = cwd_acl_state;
  announce[7] = fd_overflow;
  put_u32(announce + 8, (uint32_t)argc);
  put_u32(announce + 12, cwd_mode);
  put_u32(announce + 16, cwd_uid);
  put_u64(announce + 20, cwd_dev);
  put_u64(announce + 28, cwd_ino);
  put_u64(announce + 36, exe_dev);
  put_u64(announce + 44, exe_ino);
  put_u64(announce + 52, fd3_dev);
  put_u64(announce + 60, fd3_ino);
  put_u32(announce + 68, open_fd_count);
  for (uint32_t i = 0; i < open_fd_count; i++) {
    put_u32(announce + 72 + 4 * i, open_fds[i]);
  }
  send_frame(f, OP_ANNOUNCE, announce, 72 + 4 * (size_t)open_fd_count, deadline);

  uint8_t out_buf[INSTALLER_OUT_CAP];
  size_t out_len = 0;
  uint8_t write_diag = 0;
  uint8_t exit_code = 0;
  uint32_t hold_ms = 0;
  for (;;) {
    size_t flen = 0;
    uint8_t op = recv_header(f, &flen, deadline);
    if (op == OP_OUTPUT) {
      if (flen > MAX_PAYLOAD || out_len + flen > sizeof out_buf) {
        finish(EXIT_PROTOCOL);
      }
      if (flen > 0) {
        read_exact(f, out_buf + out_len, flen, deadline);
        out_len += flen;
      }
      continue;
    }
    if (op == OP_RELEASE) {
      uint8_t rel[6];
      if (flen != sizeof rel) {
        finish(EXIT_PROTOCOL);
      }
      read_exact(f, rel, sizeof rel, deadline);
      write_diag = rel[0];
      exit_code = rel[1];
      hold_ms = get_u32(rel + 2);
      break;
    }
    finish(EXIT_PROTOCOL);
  }

  if (!args_ok || ambient_set) {
    send_frame(f, OP_DONE, NULL, 0, deadline);
    expect_frame(f, OP_RECEIVED, NULL, 0, 0, deadline);
    return (int)exit_code;
  }

  if (write_diag != 0) {
    static const char diag[] = "fixture diagnostics\n";
    write_fd_tolerant(2, diag, sizeof diag - 1, 1);
  }
  // Nothing reaches stdout before the controller acknowledged READY with RECEIVED, which it sends only after it
  // recorded READY: a reader that acts on the output, and returns once it ended this process, then always finds
  // READY recorded. A lost controller or the deadline ends the process here, with nothing written to stdout.
  send_frame(f, OP_READY, NULL, 0, deadline);
  expect_frame(f, OP_RECEIVED, NULL, 0, 0, deadline);
  if (out_len > 0) {
    write_fd_tolerant(1, out_buf, out_len, 1);
  }
  send_frame(f, OP_PRINTED, NULL, 0, deadline);

  if (hold_ms > 0) {
    hold_until_elapsed(f, hold_ms, deadline);
    send_frame(f, OP_COMPLETED, NULL, 0, deadline);
  } else {
    send_frame(f, OP_DONE, NULL, 0, deadline);
  }
  expect_frame(f, OP_RECEIVED, NULL, 0, 0, deadline);
  return (int)exit_code;
}
#endif

#if FIXTURE_VARIANT == 0
static uint64_t device_of(const struct stat *st) {
#if defined(__APPLE__)
  return (uint64_t)(uint32_t)st->st_dev;  // Darwin's dev_t is signed; the controller names its bit pattern.
#else
  return (uint64_t)st->st_dev;
#endif
}

// Loads the bank of the invoked role from the tickets file beside the executed image, before the controller is
// contacted. The file is opened relative to the image's directory without following a link, and its descriptor must
// be this user's read-only, single-link regular file with the identity the basename names and the length its two
// counts give before any byte of it is used. A role with an empty bank has nothing that admits it. Every failure
// exits 64 without a connection.
static void load_tickets(struct fixture *f, int for_worker) {
  char dir[PATH_MAX];
  char *slash;
  struct stat st;
  uint8_t data[TICKETS_FIXED + 2 * MAX_BANK * SECRET_LEN + 1];
  size_t got = 0;
  size_t versions;
  size_t workers;
  size_t count;
  int dfd;
  int fd;
  memcpy(dir, f->exe, sizeof dir);
  slash = strrchr(dir, '/');
  if (slash == NULL || slash == dir) {
    _exit(EXIT_UNADMITTED);
  }
  *slash = '\0';
  dfd = open(dir, O_RDONLY | O_DIRECTORY | O_NOFOLLOW | O_CLOEXEC);
  if (dfd < 0) {
    _exit(EXIT_UNADMITTED);
  }
  if (fstat(dfd, &st) != 0 || !S_ISDIR(st.st_mode) || st.st_uid != geteuid() || (st.st_mode & 022) != 0) {
    _exit(EXIT_UNADMITTED);
  }
  fd = openat(dfd, "tickets", O_RDONLY | O_NOFOLLOW | O_NONBLOCK | O_CLOEXEC);
  if (fd < 0 || close(dfd) != 0 || fstat(fd, &st) != 0) {
    _exit(EXIT_UNADMITTED);
  }
  if (!S_ISREG(st.st_mode) || st.st_uid != geteuid() || (st.st_mode & 07777) != 0400 || st.st_nlink != 1 ||
      device_of(&st) != f->tickets_dev || (uint64_t)st.st_ino != f->tickets_ino || st.st_size < TICKETS_FIXED ||
      st.st_size >= (off_t)sizeof data) {
    _exit(EXIT_UNADMITTED);
  }
  // The scripted role's file has exactly one shape, the header and one version ticket; its size is checked on the
  // open descriptor before any byte is read.
  if (f->role == 'a' && st.st_size != TICKETS_FIXED + SECRET_LEN) {
    _exit(EXIT_UNADMITTED);
  }
  for (;;) {
    ssize_t n = read(fd, data + got, sizeof data - got);
    if (n > 0) {
      got += (size_t)n;
      if (got == sizeof data) {
        break;
      }
    } else if (n == 0) {
      break;
    } else if (errno != EINTR) {
      _exit(EXIT_UNADMITTED);
    }
  }
  if (close(fd) != 0 || (off_t)got != st.st_size) {
    _exit(EXIT_UNADMITTED);
  }
  versions = data[0];
  workers = data[1];
  if (f->role == 'a' && (versions != 1 || workers != 0)) {
    _exit(EXIT_UNADMITTED);  // The scripted role's counts are exactly one version ticket and no worker ticket.
  }
  if (versions > MAX_BANK || workers > MAX_BANK || versions + workers == 0 ||
      got != TICKETS_FIXED + (versions + workers) * SECRET_LEN) {
    _exit(EXIT_UNADMITTED);
  }
  count = for_worker ? workers : versions;
  if (count == 0) {
    _exit(EXIT_UNADMITTED);
  }
  memcpy(f->bank, data + TICKETS_FIXED + (for_worker ? versions * SECRET_LEN : 0), count * SECRET_LEN);
  f->bank_count = (uint8_t)count;
  memset(data, 0, sizeof data);
}

// The worker's inherited slots, in the order they are checked, and its refusal reasons, which are wire values.
enum { SLOT_REPORT = 3, SLOT_LIVENESS = 4, SLOT_LISTENER = 5, SLOT_DRAIN = 6, SLOTS = 4 };
enum {
  REFUSED_ENVIRONMENT = 1,
  REFUSED_REPORT = 2,  // REFUSED_REPORT + i is the reason of slot SLOT_REPORT + i.
  REFUSED_ALIAS = 6,
  REFUSED_IDENTITY = 7,
};

// What the worker found in its handoff before it opened anything: the settings, the state of each slot, and the
// first defect by precedence, or zero.
struct handoff {
  char generation_text[2 * SECRET_LEN + 1];
  uint8_t generation[SECRET_LEN];
  uint16_t port;
  int present[SLOTS];
  int flags[SLOTS];
  struct stat st[SLOTS];
  int reason;
};

// Finds the entry name=value; returns 1 with *value set, 0 when it is absent and -1 when it is repeated.
static int env_single(const char *name, const char **value) {
  size_t len = strlen(name);
  int found = 0;
  for (char **e = environ; *e != NULL; e++) {
    if (strncmp(*e, name, len) == 0 && (*e)[len] == '=') {
      if (found) {
        return -1;
      }
      found = 1;
      *value = *e + len + 1;
    }
  }
  return found;
}

// Parses the canonical decimal of a port, 1 to 65535.
static int parse_port(const char *text, uint16_t *port) {
  uint32_t value = 0;
  size_t len = strlen(text);
  if (len == 0 || len > 5 || text[0] == '0') {
    return -1;
  }
  for (size_t i = 0; i < len; i++) {
    if (text[i] < '0' || text[i] > '9') {
      return -1;
    }
    value = value * 10 + (uint32_t)(text[i] - '0');
  }
  if (value > 65535) {
    return -1;
  }
  *port = (uint16_t)value;
  return 0;
}

// The shim's spawn profile: one occurrence of each handoff setting with its exact value, an explicit test sandbox,
// usage reporting disabled, and neither a fixture channel nor the image key.
static int check_environment(struct handoff *h) {
  static const char *const exact[][2] = {
      {"MODEL_GATEWAY_CONTROL_FDS",        "3,4"},
      {"MODEL_GATEWAY_WORKER_LISTENER_FD", "5"  },
      {"MODEL_GATEWAY_WORKER_DRAIN_FD",    "6"  },
      {"CODEX_GATEWAY_USAGE_ENDPOINT",     "0"  },
  };
  const char *value = NULL;
  for (size_t i = 0; i < sizeof exact / sizeof exact[0]; i++) {
    if (env_single(exact[i][0], &value) != 1 || strcmp(value, exact[i][1]) != 0) {
      return -1;
    }
  }
  if (env_single("MODEL_GATEWAY_TEST_SANDBOX", &value) != 1 || env_single("NODE_CHANNEL_FD", &value) != 0 ||
      env_single("MODEL_GATEWAY_TEST_NATIVE_IMAGE", &value) != 0) {
    return -1;
  }
  if (env_single("CODEX_GATEWAY_WORKER_PORT", &value) != 1 || parse_port(value, &h->port) != 0) {
    return -1;
  }
  if (env_single("MODEL_GATEWAY_WORKER_GENERATION", &value) != 1 ||
      decode_hex(value, strlen(value), h->generation) != 0) {
    return -1;
  }
  memcpy(h->generation_text, value, 2 * SECRET_LEN);
  h->generation_text[2 * SECRET_LEN] = '\0';
  return 0;
}

static int socket_type(int fd) {
  int type = 0;
  socklen_t len = sizeof type;
  if (getsockopt(fd, SOL_SOCKET, SO_TYPE, &type, &len) != 0 || len != sizeof type) {
    return -1;
  }
  return type;
}

// The listener slot: an IPv4 stream socket bound to exactly 127.0.0.1 and the setting's port, with no peer, that
// listens. Both systems are asked without taking a connection from the queue or changing the socket's flags, so a
// refused handoff leaves every queued connection where it was. Linux answers SO_ACCEPTCONN and SO_PROTOCOL, TCP or
// MPTCP. XNU's getsockopt has no SO_ACCEPTCONN case, so on Darwin the socket's own options and protocol are read
// through proc_pidfdinfo, which copies so_options, where listen() sets SO_ACCEPTCONN, and the protocol, TCP.
static int listener_usable(const struct handoff *h) {
  int fd = SLOT_LISTENER;
  struct sockaddr_storage addr;
  const struct sockaddr_in *in = (const struct sockaddr_in *)&addr;
  const uint8_t *ip;
  const uint8_t *port;
  socklen_t len = sizeof addr;
  if (!S_ISSOCK(h->st[2].st_mode) || (h->flags[2] & O_ACCMODE) != O_RDWR || socket_type(fd) != SOCK_STREAM) {
    return 0;
  }
  memset(&addr, 0, sizeof addr);
  if (getsockname(fd, (struct sockaddr *)&addr, &len) != 0 || addr.ss_family != AF_INET ||
      len < (socklen_t)sizeof(struct sockaddr_in)) {
    return 0;
  }
  ip = (const uint8_t *)&in->sin_addr;
  port = (const uint8_t *)&in->sin_port;
  if (ip[0] != 127 || ip[1] != 0 || ip[2] != 0 || ip[3] != 1 || (uint16_t)((port[0] << 8) | port[1]) != h->port) {
    return 0;
  }
  len = sizeof addr;
  if (getpeername(fd, (struct sockaddr *)&addr, &len) == 0 || errno != ENOTCONN) {
    return 0;
  }
#if defined(__linux__)
  #ifndef IPPROTO_MPTCP
    #define IPPROTO_MPTCP 262
  #endif
  {
    int accepting = 0;
    int protocol = 0;
    len = sizeof accepting;
    if (getsockopt(fd, SOL_SOCKET, SO_ACCEPTCONN, &accepting, &len) != 0 || len != sizeof accepting || accepting != 1) {
      return 0;
    }
    len = sizeof protocol;
    if (getsockopt(fd, SOL_SOCKET, SO_PROTOCOL, &protocol, &len) != 0 || len != sizeof protocol ||
        (protocol != IPPROTO_TCP && protocol != IPPROTO_MPTCP)) {
      return 0;
    }
  }
#else
  {
    struct socket_fdinfo info;
    int n;
    do {
      memset(&info, 0, sizeof info);
      n = proc_pidfdinfo(getpid(), fd, PROC_PIDFDSOCKETINFO, &info, (int)sizeof info);
    } while (n <= 0 && errno == EINTR);
    if (n != (int)sizeof info || (info.psi.soi_options & SO_ACCEPTCONN) == 0 || info.psi.soi_protocol != IPPROTO_TCP) {
      return 0;
    }
  }
#endif
  return 1;
}

// The drain slot: a connected local stream socket whose supervisor end is still open. This is stricter than the
// real worker, which also accepts a channel whose parent already ended.
static int drain_usable(const struct handoff *h) {
  int fd = SLOT_DRAIN;
  struct sockaddr_storage addr;
  struct pollfd pfd;
  socklen_t len = sizeof addr;
  if (!S_ISSOCK(h->st[3].st_mode) || (h->flags[3] & O_ACCMODE) != O_RDWR || socket_type(fd) != SOCK_STREAM) {
    return 0;
  }
  memset(&addr, 0, sizeof addr);
  if (getsockname(fd, (struct sockaddr *)&addr, &len) != 0 || addr.ss_family != AF_UNIX) {
    return 0;
  }
  len = sizeof addr;
  if (getpeername(fd, (struct sockaddr *)&addr, &len) != 0) {
    return 0;
  }
  pfd.fd = fd;
  pfd.events = POLLIN;
  pfd.revents = 0;
  if (poll(&pfd, 1, 0) < 0 || (pfd.revents & (POLLHUP | POLLERR | POLLNVAL)) != 0) {
    return 0;
  }
  if (pfd.revents & POLLIN) {
    uint8_t byte;
    ssize_t n = recv(fd, &byte, 1, MSG_PEEK | MSG_DONTWAIT);
    if (n == 0 || (n < 0 && errno != EAGAIN && errno != EWOULDBLOCK && errno != EINTR)) {
      return 0;
    }
  }
  return 1;
}

// Inspects the inherited handoff before the worker opens anything, so that nothing it creates can stand in for a
// missing slot, and records the first defect by precedence: the environment, a missing slot, one file in two
// slots, then each slot's own role in order. The admitted identity is compared after admission. The slots are only
// stated and queried here: nothing is read from them, no connection is taken and no flag is changed.
static void inspect_handoff(struct handoff *h) {
  memset(h, 0, sizeof *h);
  for (int i = 0; i < SLOTS; i++) {
    h->flags[i] = fcntl(SLOT_REPORT + i, F_GETFL);
    h->present[i] = h->flags[i] >= 0 && fstat(SLOT_REPORT + i, &h->st[i]) == 0;
  }
  if (check_environment(h) != 0) {
    h->reason = REFUSED_ENVIRONMENT;
    return;
  }
  for (int i = 0; i < SLOTS; i++) {
    if (!h->present[i]) {
      h->reason = REFUSED_REPORT + i;
      return;
    }
  }
  // One identity in two slots is an alias. Some systems give sockets inode zero instead of an identity, and that
  // is not one.
  for (int i = 0; i < SLOTS; i++) {
    for (int j = i + 1; j < SLOTS; j++) {
      if (h->st[i].st_ino != 0 && h->st[i].st_ino == h->st[j].st_ino && h->st[i].st_dev == h->st[j].st_dev) {
        h->reason = REFUSED_ALIAS;
        return;
      }
    }
  }
  if (!S_ISFIFO(h->st[0].st_mode) || (h->flags[0] & O_ACCMODE) != O_WRONLY) {
    h->reason = REFUSED_REPORT;
  } else if (!S_ISFIFO(h->st[1].st_mode) || (h->flags[1] & O_ACCMODE) != O_RDONLY) {
    h->reason = REFUSED_REPORT + 1;
  } else if (!listener_usable(h)) {
    h->reason = REFUSED_REPORT + 2;
  } else if (!drain_usable(h)) {
    h->reason = REFUSED_REPORT + 3;
  }
}

static size_t append_text(char *out, size_t at, const char *text) {
  size_t len = strlen(text);
  memcpy(out + at, text, len);
  return at + len;
}

static size_t append_decimal(char *out, size_t at, uint32_t value) {
  char digits[10];
  size_t n = 0;
  do {
    digits[n++] = (char)('0' + value % 10);
    value /= 10;
  } while (value != 0);
  while (n > 0) {
    out[at++] = digits[--n];
  }
  return at;
}

// One drain channel message, {"type":"<kind>","generation":"<G>"} and a line feed.
static size_t drain_line(char *out, const char *kind, const char *generation) {
  size_t n = append_text(out, 0, "{\"type\":\"");
  n = append_text(out, n, kind);
  n = append_text(out, n, "\",\"generation\":\"");
  n = append_text(out, n, generation);
  return append_text(out, n, "\"}\n");
}

static int same_secret(const uint8_t *a, const uint8_t *b, size_t len) {
  uint8_t diff = 0;
  for (size_t i = 0; i < len; i++) {
    diff |= (uint8_t)(a[i] ^ b[i]);
  }
  return diff == 0;
}

// The TERM handler sets term_seen and writes one wakeup byte; it touches nothing else, and a full pipe already holds
// a wakeup. The pipe stays open until the process exits.
static int term_pipe[2] = {-1, -1};

static void observe_term(int signo) {
  static const uint8_t wake = 1;
  int saved = errno;
  ssize_t n;
  (void)signo;
  term_seen = 1;
  n = write(term_pipe[1], &wake, 1);
  (void)n;
  errno = saved;
}

static int set_nonblocking(int fd) {
  int flags = fcntl(fd, F_GETFL);
  if (flags < 0 || fcntl(fd, F_SETFL, flags | O_NONBLOCK) != 0) {
    return -1;
  }
  return fcntl(fd, F_SETFD, FD_CLOEXEC);
}

// TERM is blocked while the self-pipe and the handler are set up and unblocked after, so one that arrives in that
// window is held and then handled, never taken by the handler before its pipe exists. This says nothing about a TERM
// sent before this function runs: that one meets the disposition the worker inherited.
static void install_term_handler(void) {
  struct sigaction action;
  sigset_t term_only;
  if (sigemptyset(&term_only) != 0 || sigaddset(&term_only, SIGTERM) != 0 ||
      sigprocmask(SIG_BLOCK, &term_only, NULL) != 0) {
    finish(EXIT_OBSERVATION);
  }
  if (pipe(term_pipe) != 0 || set_nonblocking(term_pipe[0]) != 0 || set_nonblocking(term_pipe[1]) != 0) {
    finish(EXIT_OBSERVATION);
  }
  memset(&action, 0, sizeof action);
  action.sa_handler = observe_term;
  if (sigemptyset(&action.sa_mask) != 0 || sigaction(SIGTERM, &action, NULL) != 0 ||
      sigprocmask(SIG_UNBLOCK, &term_only, NULL) != 0) {
    finish(EXIT_OBSERVATION);
  }
}

// The fixture's HTTP limits and timing. A client gets one request and its answer; after the answer the worker shuts
// down its sending side and discards what the client still sends, so an unread request never turns into a reset
// before the client read the answer.
#define MAX_CLIENTS   4
#define HEAD_LIMIT    8192
#define BODY_LIMIT    4096
#define ANSWER_LIMIT  256
#define LINE_LIMIT    256
#define CLIENT_NS     (10 * NS_PER_SEC)
#define LINGER_NS     (2 * NS_PER_SEC)
#define RETIREMENT_NS (5 * NS_PER_SEC)

enum { CLIENT_FREE, CLIENT_READING, CLIENT_WRITING, CLIENT_LINGERING };
enum { NOTICE_NONE, NOTICE_SENDING, NOTICE_AWAITING, NOTICE_RETIRED };

struct span {
  const char *p;
  size_t len;
};

// What the head of one request says, as spans into the client's buffer.
struct request {
  struct span method;
  struct span target;
  struct span host;
  struct span type;
  struct span token;
  int hosts;
  int types;
  int tokens;
  int lengths;
  int encoded;
  size_t length;
};

struct client {
  int fd;
  int phase;
  int64_t deadline;
  size_t have;
  size_t head_end;  // Zero until the blank line was read; then the offset just after it.
  int drain;        // The answer is an accepted drain; its notice follows the answer's last byte.
  size_t out_len;
  size_t out_done;
  struct request req;
  char in[HEAD_LIMIT + BODY_LIMIT];
  char out[ANSWER_LIMIT];
};

struct worker {
  struct fixture *f;
  const struct handoff *h;
  uint8_t mode;
  uint8_t token[2 * SECRET_LEN];
  char host[sizeof "127.0.0.1:65535"];
  uint64_t sequence;  // The sequence number of the last emitted event.
  int term_acked;
  int watch_liveness;
  int notice;
  int64_t reply_deadline;
  char line[LINE_LIMIT];  // The notice being sent, then the reply being read.
  size_t line_len;
  size_t line_done;
  uint8_t control[FRAME_HEADER + WORKER_EXIT];
  size_t control_have;
  struct client clients[MAX_CLIENTS];
};

static struct worker the_worker;

// Emits the next event of the launch's stream: generation, process ID and sequence number, big-endian. Every
// frame of the worker is sent from the one event loop, in emission order. The send is synchronous, so the worker
// relies on its controller to keep reading what it sends, with one command outstanding at a time: a raw controller
// that stops reading can stall a control write, and with it the event loop, up to the process's hard bound.
static void send_event(struct worker *w, uint8_t op) {
  uint8_t payload[WORKER_EVENT];
  memcpy(payload, w->h->generation, SECRET_LEN);
  put_u32(payload + SECRET_LEN, (uint32_t)getpid());
  put_u64(payload + SECRET_LEN + 4, ++w->sequence);
  send_frame(w->f, op, payload, sizeof payload, w->f->entry + WORKER_LIFETIME_NS);
}

// Acknowledges the first handled TERM, once. The exit mode exits right after the complete frame; the stay mode
// keeps running and no longer takes the end of its liveness for an exit.
static void handle_term(struct worker *w) {
  uint8_t sink[64];
  while (read(term_pipe[0], sink, sizeof sink) > 0) {
  }
  if (!term_seen || w->term_acked) {
    return;
  }
  w->term_acked = 1;
  send_event(w, OP_WORKER_TERM);
  if (w->mode == MODE_EXIT_AFTER_TERM) {
    _exit(0);
  }
  w->watch_liveness = 0;
}

static void close_client(struct client *c) {
  (void)close(c->fd);
  c->fd = -1;
  c->phase = CLIENT_FREE;
}

static void accept_client(struct worker *w, int fd) {
  struct client *c = NULL;
  for (int i = 0; i < MAX_CLIENTS && c == NULL; i++) {
    if (w->clients[i].phase == CLIENT_FREE) {
      c = &w->clients[i];
    }
  }
  if (c == NULL || set_nonblocking(fd) != 0) {
    (void)close(fd);
    return;
  }
  c->fd = fd;
  c->phase = CLIENT_READING;
  c->deadline = monotonic_ns() + CLIENT_NS;
  c->have = 0;
  c->head_end = 0;
  c->drain = 0;
}

static int span_is(struct span s, const char *text) {
  return s.len == strlen(text) && memcmp(s.p, text, s.len) == 0;
}

// Compares s with lower, which is lowercase, ignoring the case of ASCII letters in s.
static int span_is_folded(struct span s, const char *lower) {
  if (s.len != strlen(lower)) {
    return 0;
  }
  for (size_t i = 0; i < s.len; i++) {
    char c = s.p[i];
    if (c >= 'A' && c <= 'Z') {
      c = (char)(c - 'A' + 'a');
    }
    if (c != lower[i]) {
      return 0;
    }
  }
  return 1;
}

static int token_char(char c) {
  return c > ' ' && c < 0x7f && strchr("\"(),/:;<=>?@[\\]{}", c) == NULL;
}

// Parses the head in c->in[0, c->head_end), which ends with an empty line. Each line ends with CRLF; folded
// lines, bytes that are not visible, and a malformed request line or header line refuse the request.
static int parse_head(struct client *c) {
  struct request *r = &c->req;
  const char *p = c->in;
  const char *end = c->in + c->head_end - 2;  // Every line before the final empty one, each with its CRLF.
  const char *eol;
  const char *sp;
  memset(r, 0, sizeof *r);
  for (eol = p; eol + 1 < end && !(eol[0] == '\r' && eol[1] == '\n'); eol++) {
  }
  if (eol + 1 >= end) {
    return -1;
  }
  sp = memchr(p, ' ', (size_t)(eol - p));
  if (sp == NULL || sp == p) {
    return -1;
  }
  r->method = (struct span){p, (size_t)(sp - p)};
  p = sp + 1;
  sp = memchr(p, ' ', (size_t)(eol - p));
  if (sp == NULL || sp == p || *p != '/') {
    return -1;
  }
  r->target = (struct span){p, (size_t)(sp - p)};
  if (!span_is((struct span){sp + 1, (size_t)(eol - sp - 1)}, "HTTP/1.1") &&
      !span_is((struct span){sp + 1, (size_t)(eol - sp - 1)}, "HTTP/1.0")) {
    return -1;
  }
  for (size_t i = 0; i < r->method.len; i++) {
    if (r->method.p[i] < 'A' || r->method.p[i] > 'Z') {
      return -1;
    }
  }
  for (size_t i = 0; i < r->target.len; i++) {
    if (r->target.p[i] <= ' ' || r->target.p[i] == 0x7f) {
      return -1;
    }
  }
  for (p = eol + 2; p < end; p = eol + 2) {
    const char *colon = NULL;
    struct span name;
    struct span value;
    for (eol = p; eol + 1 < end && !(eol[0] == '\r' && eol[1] == '\n'); eol++) {
      if (colon == NULL && *eol == ':') {
        colon = eol;
      }
    }
    if (eol + 1 >= end || colon == NULL || colon == p) {
      return -1;
    }
    name = (struct span){p, (size_t)(colon - p)};
    for (size_t i = 0; i < name.len; i++) {
      if (!token_char(name.p[i])) {
        return -1;
      }
    }
    value = (struct span){colon + 1, (size_t)(eol - colon - 1)};
    while (value.len > 0 && (value.p[0] == ' ' || value.p[0] == '\t')) {
      value.p++;
      value.len--;
    }
    while (value.len > 0 && (value.p[value.len - 1] == ' ' || value.p[value.len - 1] == '\t')) {
      value.len--;
    }
    for (size_t i = 0; i < value.len; i++) {
      if ((value.p[i] < ' ' && value.p[i] != '\t') || value.p[i] == 0x7f) {
        return -1;
      }
    }
    if (span_is_folded(name, "host")) {
      r->host = value;
      r->hosts++;
    } else if (span_is_folded(name, "content-type")) {
      r->type = value;
      r->types++;
    } else if (span_is_folded(name, "x-model-gateway-control-token")) {
      r->token = value;
      r->tokens++;
    } else if (span_is_folded(name, "transfer-encoding")) {
      r->encoded++;
    } else if (span_is_folded(name, "content-length")) {
      size_t length = 0;
      if (value.len == 0 || value.len > 5 || (value.p[0] == '0' && value.len > 1)) {
        return -1;
      }
      for (size_t i = 0; i < value.len; i++) {
        if (value.p[i] < '0' || value.p[i] > '9') {
          return -1;
        }
        length = length * 10 + (size_t)(value.p[i] - '0');
      }
      r->length = length;
      r->lengths++;
    }
  }
  // One request per connection with an exactly declared entity: no transfer coding, at most one length, within
  // the entity limit.
  if (r->encoded != 0 || r->lengths > 1 || r->length > BODY_LIMIT) {
    return -1;
  }
  return 0;
}

static int json_type(struct span s) {
  struct span media = s;
  const char *semicolon = memchr(s.p, ';', s.len);
  if (semicolon != NULL) {
    media.len = (size_t)(semicolon - s.p);
    while (media.len > 0 && (media.p[media.len - 1] == ' ' || media.p[media.len - 1] == '\t')) {
      media.len--;
    }
  }
  return span_is_folded(media, "application/json");
}

// The drain request's credentials: the inherited listener's own authority, the JSON content type and the admitted
// run token, each given once. A failure is refused with 403, the status the real worker uses. This endpoint is
// deliberately NARROWER evidence than the production worker's authorization, not parity with it: it accepts a
// parameterised or case-variant JSON content type, does not reject an Origin header, discards bytes coalesced after
// the request instead of refusing them, and serves one request per connection.
static int drain_authorized(const struct worker *w, const struct request *r) {
  uint8_t token[2 * SECRET_LEN];
  if (r->hosts != 1 || !span_is(r->host, w->host) || r->types != 1 || !json_type(r->type) || r->tokens != 1 ||
      r->token.len != 4 * SECRET_LEN || decode_hex(r->token.p, 2 * SECRET_LEN, token) != 0 ||
      decode_hex(r->token.p + 2 * SECRET_LEN, 2 * SECRET_LEN, token + SECRET_LEN) != 0) {
    return 0;
  }
  return same_secret(token, w->token, sizeof token);
}

static void answer(struct client *c, int status) {
  static const char accepted[] = "{\"ok\":true,\"draining\":true,\"activeRequests\":0}";
  const char *reason = "Bad Request";
  const char *body = "{\"ok\":false}";
  size_t n;
  switch (status) {
    case 200:
      reason = "OK";
      body = "{\"ok\":true}";
      break;
    case 202:
      reason = "Accepted";
      body = accepted;
      break;
    case 403:
      reason = "Forbidden";
      break;
    case 404:
      reason = "Not Found";
      break;
    default:
      status = 400;
      break;
  }
  n = append_text(c->out, 0, "HTTP/1.1 ");
  n = append_decimal(c->out, n, (uint32_t)status);
  n = append_text(c->out, n, " ");
  n = append_text(c->out, n, reason);
  n = append_text(c->out, n, "\r\nContent-Type: application/json\r\nContent-Length: ");
  n = append_decimal(c->out, n, (uint32_t)strlen(body));
  n = append_text(c->out, n, "\r\nConnection: close\r\n\r\n");
  c->out_len = append_text(c->out, n, body);
  c->out_done = 0;
  c->phase = CLIENT_WRITING;
}

// Decides the answer to a complete request. Only an accepted drain is marked for the notice.
static void route(const struct worker *w, struct client *c) {
  const struct request *r = &c->req;
  if (span_is(r->method, "GET") && span_is(r->target, "/healthz")) {
    answer(c, 200);
  } else if (span_is(r->method, "POST") && span_is(r->target, "/drain")) {
    c->drain = drain_authorized(w, r);
    answer(c, c->drain ? 202 : 403);
  } else {
    answer(c, 404);
  }
}

// Reads one chunk of a request, decides its framing once the head is complete and answers once the declared
// entity is complete. A client that leaves first is closed with no answer.
static void client_read(const struct worker *w, struct client *c) {
  ssize_t n;
  if (c->phase == CLIENT_LINGERING) {
    char sink[512];
    n = read(c->fd, sink, sizeof sink);
    if (n == 0 || (n < 0 && errno != EINTR && errno != EAGAIN && errno != EWOULDBLOCK)) {
      close_client(c);
    }
    return;
  }
  n = read(c->fd, c->in + c->have, sizeof c->in - c->have);
  if (n == 0 || (n < 0 && errno != EINTR && errno != EAGAIN && errno != EWOULDBLOCK)) {
    close_client(c);
    return;
  }
  if (n < 0) {
    return;
  }
  c->have += (size_t)n;
  if (c->head_end == 0) {
    for (size_t i = 0; i + 3 < c->have; i++) {
      if (memcmp(c->in + i, "\r\n\r\n", 4) == 0) {
        c->head_end = i + 4;
        break;
      }
    }
    if (c->head_end == 0) {
      if (c->have >= HEAD_LIMIT) {
        answer(c, 400);
      }
      return;
    }
    if (c->head_end > HEAD_LIMIT || parse_head(c) != 0) {
      answer(c, 400);
      return;
    }
  }
  if (c->have >= c->head_end + c->req.length) {
    route(w, c);
  }
}

// Writes the answer; after its last byte an accepted drain starts the notice, the first one only, and the sending
// side is shut down while what the client still sends is discarded.
static void client_write(struct worker *w, struct client *c) {
  ssize_t n = write(c->fd, c->out + c->out_done, c->out_len - c->out_done);
  if (n < 0) {
    if (errno != EINTR && errno != EAGAIN && errno != EWOULDBLOCK) {
      close_client(c);
    }
    return;
  }
  c->out_done += (size_t)n;
  if (c->out_done < c->out_len) {
    return;
  }
  if (c->drain && w->notice == NOTICE_NONE) {
    w->line_len = drain_line(w->line, "draining", w->h->generation_text);
    w->line_done = 0;
    w->notice = NOTICE_SENDING;
  }
  if (shutdown(c->fd, SHUT_WR) != 0) {
    close_client(c);
    return;
  }
  c->phase = CLIENT_LINGERING;
  c->deadline = monotonic_ns() + LINGER_NS;
}

// Sends the drain notice on the inherited channel, then reads the supervisor's reply: exactly the retirement line
// of this generation within the bound, after which RETIRED is emitted. A wrong or malformed reply, a lost channel
// and a missing reply are fixture failures, never a retirement.
static void drain_channel(struct worker *w, short revents) {
  char want[LINE_LIMIT];
  size_t want_len;
  ssize_t n;
  char *lf;
  if (w->notice == NOTICE_SENDING) {
    n = write(SLOT_DRAIN, w->line + w->line_done, w->line_len - w->line_done);
    if (n < 0) {
      if (errno != EINTR && errno != EAGAIN && errno != EWOULDBLOCK) {
        finish(EXIT_OBSERVATION);
      }
      return;
    }
    w->line_done += (size_t)n;
    if (w->line_done == w->line_len) {
      w->notice = NOTICE_AWAITING;
      w->line_len = 0;
      w->reply_deadline = monotonic_ns() + RETIREMENT_NS;
    }
    return;
  }
  if ((revents & (POLLIN | POLLHUP | POLLERR)) == 0) {
    return;
  }
  // A full buffer without a line feed already ended the worker, so room remains; the check states that bound for
  // the compiler, whose fortified read otherwise cannot rule out a wrapped length.
  if (w->line_len >= sizeof w->line) {
    finish(EXIT_PROTOCOL);
  }
  n = read(SLOT_DRAIN, w->line + w->line_len, sizeof w->line - w->line_len);
  if (n == 0) {
    finish(EXIT_OBSERVATION);
  }
  if (n < 0) {
    if (errno != EINTR && errno != EAGAIN && errno != EWOULDBLOCK) {
      finish(EXIT_OBSERVATION);
    }
    return;
  }
  w->line_len += (size_t)n;
  lf = memchr(w->line, '\n', w->line_len);
  if (lf == NULL) {
    if (w->line_len == sizeof w->line) {
      finish(EXIT_PROTOCOL);
    }
    return;
  }
  want_len = drain_line(want, "retired", w->h->generation_text);
  if ((size_t)(lf - w->line) + 1 != w->line_len || w->line_len != want_len || memcmp(w->line, want, want_len) != 0) {
    finish(EXIT_PROTOCOL);
  }
  w->notice = NOTICE_RETIRED;
  send_event(w, OP_WORKER_RETIRED);
}

// Reads the controller's exit commands. Each is answered once: EXITING and an exit with the commanded status when
// both the generation and the run token are the admitted ones, DENIED otherwise. Any other frame is a protocol
// failure, and the end of the connection is the controller's loss, a fixture failure.
static void control_read(struct worker *w) {
  size_t need = w->control_have < FRAME_HEADER ? FRAME_HEADER : FRAME_HEADER + WORKER_EXIT;
  const uint8_t *frame = w->control;
  ssize_t n;
  // A complete frame resets the count, so it is always below need; the check states that bound for the compiler,
  // whose fortified read otherwise cannot rule out a wrapped length.
  if (w->control_have >= need) {
    finish(EXIT_PROTOCOL);
  }
  n = read(w->f->sock, w->control + w->control_have, need - w->control_have);
  if (n == 0) {
    finish(EXIT_OBSERVATION);
  }
  if (n < 0) {
    if (errno != EINTR && errno != EAGAIN && errno != EWOULDBLOCK) {
      finish(EXIT_OBSERVATION);
    }
    return;
  }
  w->control_have += (size_t)n;
  if (w->control_have == FRAME_HEADER) {
    if (memcmp(frame, "MGWF", 4) != 0 || frame[4] != 1 || frame[5] != 'w' || frame[6] != OP_WORKER_EXIT ||
        frame[7] != 0 || (((size_t)frame[8] << 8) | frame[9]) != WORKER_EXIT) {
      finish(EXIT_PROTOCOL);
    }
    return;
  }
  if (w->control_have < FRAME_HEADER + WORKER_EXIT) {
    return;
  }
  w->control_have = 0;
  frame += FRAME_HEADER;
  if (memcmp(frame, w->h->generation, SECRET_LEN) == 0 && same_secret(frame + SECRET_LEN, w->token, sizeof w->token)) {
    // This command ends the worker, so a TERM already handled is acknowledged first and wins: the exit mode ends
    // with that acknowledgment, and the stay mode acknowledges it and then carries out the command.
    if (term_seen && !w->term_acked) {
      handle_term(w);
    }
    send_event(w, OP_WORKER_EXITING);
    _exit(frame[3 * SECRET_LEN]);
  }
  send_event(w, OP_WORKER_DENIED);
}

// The worker's one event loop. Every wait is a poll bounded by the nearest client or reply deadline, or by nothing
// but the process alarm when nothing is due; every descriptor in it is nonblocking, so neither a stalled client nor
// a withheld reply can delay the TERM acknowledgment. The flag is checked before each wait as well as on wakeup.
static _Noreturn void serve(struct worker *w) {
  enum { TERM_WAKE, CONTROL, LIVENESS, LISTENER, DRAIN, FIXED };
  for (;;) {
    struct pollfd fds[FIXED + MAX_CLIENTS];
    int64_t due = NO_DEADLINE;
    int64_t now;
    int free_slots = 0;
    int n;
    if (term_seen && !w->term_acked) {
      handle_term(w);
    }
    for (int i = 0; i < FIXED + MAX_CLIENTS; i++) {
      fds[i].fd = -1;  // Negative descriptors are skipped by poll.
      fds[i].events = 0;
      fds[i].revents = 0;
    }
    fds[TERM_WAKE].fd = term_pipe[0];
    fds[TERM_WAKE].events = POLLIN;
    fds[CONTROL].fd = w->f->sock;
    fds[CONTROL].events = POLLIN;
    if (w->watch_liveness) {
      fds[LIVENESS].fd = SLOT_LIVENESS;
      fds[LIVENESS].events = POLLIN;
    }
    if (w->notice == NOTICE_SENDING || w->notice == NOTICE_AWAITING) {
      fds[DRAIN].fd = SLOT_DRAIN;
      fds[DRAIN].events = w->notice == NOTICE_SENDING ? POLLOUT : POLLIN;
    }
    if (w->notice == NOTICE_AWAITING) {
      due = w->reply_deadline;
    }
    for (int i = 0; i < MAX_CLIENTS; i++) {
      struct client *c = &w->clients[i];
      if (c->phase == CLIENT_FREE) {
        free_slots++;
        continue;
      }
      fds[FIXED + i].fd = c->fd;
      fds[FIXED + i].events = c->phase == CLIENT_WRITING ? POLLOUT : POLLIN;
      due = c->deadline < due ? c->deadline : due;
    }
    if (free_slots > 0) {
      fds[LISTENER].fd = SLOT_LISTENER;
      fds[LISTENER].events = POLLIN;
    }
    n = poll(fds, FIXED + MAX_CLIENTS, poll_timeout(due));
    if (n < 0) {
      if (errno == EINTR) {
        continue;
      }
      finish(EXIT_OBSERVATION);
    }
    if (fds[TERM_WAKE].revents != 0) {
      handle_term(w);
    }
    if (fds[CONTROL].revents & POLLNVAL) {
      finish(EXIT_OBSERVATION);
    }
    if (fds[CONTROL].revents != 0) {
      control_read(w);
    }
    // The end of liveness is decided against the flag as it is now, not as it was when the wakeup began: a TERM
    // handled at any earlier moment is acknowledged instead, and the exit mode ends with that acknowledgment.
    if (w->watch_liveness && fds[LIVENESS].revents != 0 && liveness_ended(SLOT_LIVENESS)) {
      decide_liveness_end();
      w->watch_liveness = 0;
      handle_term(w);
    }
    if (fds[DRAIN].revents & POLLNVAL) {
      finish(EXIT_OBSERVATION);
    }
    if (fds[DRAIN].revents != 0) {
      drain_channel(w, fds[DRAIN].revents);
    }
    for (int i = 0; i < MAX_CLIENTS; i++) {
      struct client *c = &w->clients[i];
      if (c->phase == CLIENT_FREE || fds[FIXED + i].revents == 0) {
        continue;
      }
      if (c->phase == CLIENT_WRITING) {
        client_write(w, c);
      } else {
        client_read(w, c);
      }
    }
    if (fds[LISTENER].revents & (POLLERR | POLLNVAL)) {
      finish(EXIT_OBSERVATION);
    }
    if (fds[LISTENER].revents & POLLIN) {
      int fd = accept(SLOT_LISTENER, NULL, NULL);
      if (fd >= 0) {
        accept_client(w, fd);
      } else if (errno != EAGAIN && errno != EWOULDBLOCK && errno != EINTR && errno != ECONNABORTED) {
        finish(EXIT_OBSERVATION);
      }
    }
    now = monotonic_ns();
    for (int i = 0; i < MAX_CLIENTS; i++) {
      if (w->clients[i].phase != CLIENT_FREE && now >= w->clients[i].deadline) {
        close_client(&w->clients[i]);
      }
    }
    if (w->notice == NOTICE_AWAITING && now >= w->reply_deadline) {
      finish(EXIT_DEADLINE);
    }
  }
}

// Returns 1 when the controller connection has ended: a hang-up or an error, or an end of file that is only readable,
// as Darwin can report it. Nothing is read: a command that is already waiting stays unread, and *pending says so.
static int controller_closed(int fd, int *pending) {
  struct pollfd pfd;
  uint8_t byte;
  ssize_t n;
  int ready;
  *pending = 0;
  for (;;) {
    pfd.fd = fd;
    pfd.events = POLLIN;
    pfd.revents = 0;
    ready = poll(&pfd, 1, 0);
    if (ready >= 0) {
      break;
    }
    if (errno != EINTR) {
      finish(EXIT_OBSERVATION);
    }
  }
  if (ready == 0) {
    return 0;
  }
  if (pfd.revents & (POLLHUP | POLLERR | POLLNVAL)) {
    return 1;
  }
  do {
    n = recv(fd, &byte, 1, MSG_PEEK | MSG_DONTWAIT);
  } while (n < 0 && errno == EINTR);
  if (n > 0) {
    *pending = 1;
    return 0;
  }
  return n == 0 || (errno != EAGAIN && errno != EWOULDBLOCK);
}

// Decides what the worker has seen before its report is written whole, in this order: an end of liveness ends it
// cleanly with status zero, with nothing more reported, no READY and no TERM acknowledgment, also when a TERM was
// handled before it, because before the report the end of liveness suppresses readiness; otherwise a closed
// controller ends it as a lost controller, status 74, with no READY; otherwise the write goes on. It is applied before
// every write, after every wakeup of the wait and after a failed write, not only to events one poll saw together.
// Returns whether a controller command is waiting unread.
static int report_check(const struct fixture *f) {
  int pending;
  if (liveness_gone(SLOT_LIVENESS)) {
    _exit(0);
  }
  if (controller_closed(f->sock, &pending)) {
    finish(EXIT_OBSERVATION);
  }
  return pending;
}

// While the report cannot be written, waits in one poll made for it: room on the report slot, the end of liveness
// and the closure of the controller, an interrupted poll retried. A controller command that is already waiting is
// not read here; the controller is then left out of the poll, which would otherwise report it at once and every
// time, and is checked again at a short interval instead, so its closure still ends the wait.
#define REPORT_RECHECK_MS 50
static void await_report_room(const struct fixture *f, int pending) {
  struct pollfd fds[3];
  int timeout = poll_timeout(f->entry + WORKER_LIFETIME_NS);
  int n;
  if (timeout == 0) {
    finish(EXIT_DEADLINE);
  }
  fds[0].fd = SLOT_REPORT;
  fds[0].events = POLLOUT;
  fds[1].fd = SLOT_LIVENESS;
  fds[1].events = POLLIN;
  fds[2].fd = pending ? -1 : f->sock;
  fds[2].events = POLLIN;
  if (pending && (timeout < 0 || timeout > REPORT_RECHECK_MS)) {
    timeout = REPORT_RECHECK_MS;
  }
  for (int i = 0; i < 3; i++) {
    fds[i].revents = 0;
  }
  n = poll(fds, 3, timeout);
  if (n < 0 && errno != EINTR) {
    finish(EXIT_OBSERVATION);
  }
  if (n > 0 && (fds[0].revents & POLLNVAL)) {
    finish(EXIT_OBSERVATION);
  }
}

// Writes the listening report through the report slot, which is nonblocking by now, and closes it, so the supervisor
// reads it through its end. report_check decides before every write, after every wait and after a failed write; a
// write that fails is otherwise a fixture failure. READY is never sent unless the report was written whole; after
// that the order is READY, then a TERM handled earlier is acknowledged.
static void write_report(struct fixture *f, const struct handoff *h) {
  char line[LINE_LIMIT];
  size_t len = append_text(line, 0, "{\"type\":\"listening\",\"port\":");
  size_t done = 0;
  len = append_decimal(line, len, h->port);
  len = append_text(line, len, ",\"generation\":\"");
  len = append_text(line, len, h->generation_text);
  len = append_text(line, len, "\"}\n");
  while (done < len) {
    int pending = report_check(f);
    ssize_t n = write(SLOT_REPORT, line + done, len - done);
    if (n > 0) {
      done += (size_t)n;
    } else if (n < 0 && (errno == EAGAIN || errno == EWOULDBLOCK)) {
      await_report_room(f, pending);
    } else if (n == 0 || errno != EINTR) {
      (void)report_check(f);
      finish(EXIT_OBSERVATION);
    }
  }
  if (close(SLOT_REPORT) != 0) {
    finish(EXIT_OBSERVATION);
  }
}

// The supervised worker. main armed the 20-second fail-safe right after initialising its local timer value and
// then saved the entry instant; run_worker_family re-timed that alarm once, to 60 seconds from the saved entry, and
// nothing renews it. Then, in order: the inherited slots are inspected before anything is opened, the tickets are
// loaded, the controller authenticates it and admits it, a refused handoff is answered with its one reason and exit
// 64, the TERM handler is installed, the report is written whole and closed while the end of liveness and the
// controller's closure are watched, READY is sent, and only then are requests served.
static int run_worker(struct fixture *f) {
  struct handoff h;
  uint8_t admission[WORKER_ADMIT] = {0};
  int64_t handshake_deadline = f->entry + HANDSHAKE_NS;
  int64_t deadline = f->entry + WORKER_LIFETIME_NS;
  uint16_t port;
  inspect_handoff(&h);
  load_tickets(f, 1);
  if (h.reason == 0) {
    f->liveness = SLOT_LIVENESS;  // Its end before the report is a clean departure of the supervisor.
  }
  handshake(f, NULL, admission, sizeof admission, handshake_deadline);
  port = (uint16_t)((admission[1 + SECRET_LEN] << 8) | admission[2 + SECRET_LEN]);
  if ((admission[0] != MODE_EXIT_AFTER_TERM && admission[0] != MODE_STAY_AFTER_TERM) || port == 0) {
    finish(EXIT_PROTOCOL);
  }
  if (h.reason == 0 && (memcmp(admission + 1, h.generation, SECRET_LEN) != 0 || port != h.port)) {
    h.reason = REFUSED_IDENTITY;
  }
  if (h.reason != 0) {
    uint8_t reason = (uint8_t)h.reason;
    f->liveness = -1;
    send_frame(f, OP_WORKER_REFUSED, &reason, 1, deadline);
    _exit(EXIT_UNADMITTED);
  }
  for (int fd = SLOT_REPORT; fd <= SLOT_DRAIN; fd++) {
    if (set_nonblocking(fd) != 0) {
      finish(EXIT_OBSERVATION);
    }
  }
  install_term_handler();
  write_report(f, &h);
  f->liveness = -1;  // From here on the event loop watches it.
  memset(&the_worker, 0, sizeof the_worker);
  the_worker.f = f;
  the_worker.h = &h;
  the_worker.mode = admission[0];
  memcpy(the_worker.token, admission + 1 + SECRET_LEN + 2, sizeof the_worker.token);
  {
    size_t n = append_text(the_worker.host, 0, "127.0.0.1:");
    the_worker.host[append_decimal(the_worker.host, n, h.port)] = '\0';
  }
  the_worker.watch_liveness = !liveness_over;
  for (int i = 0; i < MAX_CLIENTS; i++) {
    the_worker.clients[i].fd = -1;
  }
  send_event(&the_worker, OP_READY);
  serve(&the_worker);
}

// The worker family dispatches on its exact argument list. "version" is the authenticated version exchange on a
// version ticket, with no worker check; "serve-worker" first re-times the running 20-second alarm to 60 seconds from
// the entry instant main saved, once and before it touches any slot. Anything else exits 64 silently.
static int run_worker_family(struct fixture *f, int argc, char **argv) {
  if (argc != 2) {
    return EXIT_UNADMITTED;
  }
  f->indexed = 1;
  if (strcmp(argv[1], "version") == 0) {
    f->role = 'v';
    load_tickets(f, 0);
    return run_version(f);
  }
  if (strcmp(argv[1], "serve-worker") != 0) {
    return EXIT_UNADMITTED;
  }
  alarm_from_entry(f->entry, WORKER_LIFETIME_S);
  return run_worker(f);
}

// The executed image's device and inode, from the kernel's record of the image this process runs and never from
// argv or a path: on Linux the file /proc/self/exe resolves to, on macOS the file-backed region that holds this
// function's own code. Any other answer, or no file-backed region holding that address, is a failure.
static int self_image(uint64_t *dev, uint64_t *ino) {
#if defined(__linux__)
  struct stat st;
  if (stat("/proc/self/exe", &st) != 0 || !S_ISREG(st.st_mode)) {
    return -1;
  }
  *dev = device_of(&st);
  *ino = (uint64_t)st.st_ino;
#else
  struct proc_regionwithpathinfo info;
  uint64_t probe = (uint64_t)(uintptr_t)&self_image;
  int n;
  memset(&info, 0, sizeof info);
  n = proc_pidinfo(getpid(), PROC_PIDREGIONPATHINFO, probe, &info, (int)sizeof info);
  if (n != (int)sizeof info || info.prp_prinfo.pri_address > probe ||
      probe - info.prp_prinfo.pri_address >= info.prp_prinfo.pri_size || info.prp_vip.vip_path[0] == '\0' ||
      (info.prp_vip.vip_vi.vi_stat.vst_mode & S_IFMT) != S_IFREG) {
    return -1;
  }
  *dev = (uint64_t)info.prp_vip.vip_vi.vi_stat.vst_dev;  // Already the unsigned bit pattern of Darwin's dev_t.
  *ino = info.prp_vip.vip_vi.vi_stat.vst_ino;
#endif
  return 0;
}

// Establishes the scripted role's own image identity before anything else is used and refuses an alias: the entry
// its locator names, looked up in its directory without following a final symlink, must be this user's regular file
// with exactly the executed image's identity. Every refusal exits 64 before the controller is contacted.
static void verify_executed_image(const struct fixture *f, uint8_t *image) {
  char dir[PATH_MAX];
  char *slash;
  struct stat st;
  uint64_t dev = 0;
  uint64_t ino = 0;
  int dfd;
  int rc;
  if (self_image(&dev, &ino) != 0) {
    _exit(EXIT_UNADMITTED);
  }
  memcpy(dir, f->exe, sizeof dir);
  slash = strrchr(dir, '/');
  if (slash == NULL || slash == dir) {
    _exit(EXIT_UNADMITTED);
  }
  *slash = '\0';
  dfd = open(dir, O_RDONLY | O_DIRECTORY | O_NOFOLLOW | O_CLOEXEC);
  if (dfd < 0) {
    _exit(EXIT_UNADMITTED);
  }
  rc = fstatat(dfd, slash + 1, &st, AT_SYMLINK_NOFOLLOW);
  if (close(dfd) != 0 || rc != 0 || !S_ISREG(st.st_mode) || st.st_uid != geteuid() || device_of(&st) != dev ||
      (uint64_t)st.st_ino != ino) {
    _exit(EXIT_UNADMITTED);
  }
  put_u64(image, dev);
  put_u64(image + 8, ino);
}

// One validated script: what it selected and the exact stdout bytes it writes.
struct script {
  uint8_t mask;
  uint8_t after;
  uint8_t status;
  char out[SCRIPT_MAX_COUNT];
  size_t len;
};

// Receives ADMIT within the handshake deadline and validates it whole before anything else happens. A frame that
// is not ADMIT, or whose advertised length no script has, ends the process from its header, before a payload byte is
// read; a reserved mask bit, an unknown after or output kind, a hold with a nonzero status, an operand length that
// is not the rest of the payload, or an operand its kind does not allow ends it after. All of these exit 65; an end
// of stream inside the frame exits 74. The expanded output is built here, never carried by a frame.
static void receive_script(struct fixture *f, struct script *s, int64_t deadline) {
  uint8_t admit[SCRIPT_ADMIT_MAX];
  const uint8_t *operand = admit + SCRIPT_ADMIT_FIXED;
  size_t len = 0;
  size_t operand_len;
  uint8_t kind;
  if (recv_header(f, &len, deadline) != OP_ADMIT || len < SCRIPT_ADMIT_FIXED || len > sizeof admit) {
    finish(EXIT_PROTOCOL);
  }
  read_exact(f, admit, len, deadline);
  s->mask = admit[0];
  s->after = admit[1];
  s->status = admit[2];
  kind = admit[3];
  operand_len = ((size_t)admit[4] << 8) | admit[5];
  if ((s->mask >> SCRIPT_CATALOG) != 0 || s->after > 1 || (s->after == 1 && s->status != 0) ||
      SCRIPT_ADMIT_FIXED + operand_len != len) {
    finish(EXIT_PROTOCOL);
  }
  switch (kind) {
    case 0:
      if (operand_len != 0) {
        finish(EXIT_PROTOCOL);
      }
      s->len = 0;
      break;
    case 1:
      if (operand_len < 1 || operand_len > SCRIPT_MAX_LINE) {
        finish(EXIT_PROTOCOL);
      }
      for (size_t i = 0; i < operand_len; i++) {
        if (operand[i] < 0x20 || operand[i] > 0x7e) {
          finish(EXIT_PROTOCOL);
        }
      }
      memcpy(s->out, operand, operand_len);
      s->out[operand_len] = '\n';
      s->len = operand_len + 1;
      break;
    case 2: {
      size_t n = 0;
      if (operand_len != 12) {
        finish(EXIT_PROTOCOL);
      }
      for (int i = 0; i < 3; i++) {
        uint32_t part = ((uint32_t)operand[4 * i] << 24) | ((uint32_t)operand[4 * i + 1] << 16) |
                        ((uint32_t)operand[4 * i + 2] << 8) | operand[4 * i + 3];
        if (part > SCRIPT_MAX_PART) {
          finish(EXIT_PROTOCOL);
        }
        n = append_decimal(s->out, n, part);
        s->out[n++] = i < 2 ? '.' : '\n';
      }
      s->len = n;
      break;
    }
    case 3: {
      size_t count;
      if (operand_len != 2) {
        finish(EXIT_PROTOCOL);
      }
      count = ((size_t)operand[0] << 8) | operand[1];
      if (count < SCRIPT_MIN_COUNT || count > SCRIPT_MAX_COUNT || (s->after == 0 && count > SCRIPT_MAX_EXIT)) {
        finish(EXIT_PROTOCOL);
      }
      memcpy(s->out, "1.2.5+", 6);
      memset(s->out + 6, 'a', count - 7);
      s->out[count - 1] = '\n';
      s->len = count;
      break;
    }
    default:
      finish(EXIT_PROTOCOL);
  }
}

// Reports the invocation: argc, whether argv[1] is exactly "version" (never with fewer than two arguments), and for
// each catalog key the mask selects, in bit order, 0 when it is absent, 1 when it is present exactly once with its
// expected value and 2 otherwise, a repeated key included. No argument or value is sent.
static void announce(const struct fixture *f, int argc, char **argv, uint8_t mask) {
  static const char *const keys[SCRIPT_CATALOG] = {"SERVESHIM_LAUNCH_CHOICE_SUPPLIED",
                                                   "SERVESHIM_LAUNCH_CHOICE_AMBIENT"};
  static const char *const expected[SCRIPT_CATALOG] = {"supplied", "ambient"};
  uint8_t payload[5 + SCRIPT_CATALOG];
  size_t len = 5;
  put_u32(payload, (uint32_t)argc);
  payload[4] = (uint8_t)(argc >= 2 && strcmp(argv[1], "version") == 0);
  for (int bit = 0; bit < SCRIPT_CATALOG; bit++) {
    const char *value = NULL;
    int found;
    if ((mask & (1u << bit)) == 0) {
      continue;
    }
    found = env_single(keys[bit], &value);
    payload[len++] = (uint8_t)(found == 0 ? 0 : found == 1 && strcmp(value, expected[bit]) == 0 ? 1 : 2);
  }
  send_frame(f, OP_ANNOUNCE, payload, len, NO_DEADLINE);
}

// Classifies the controller once poll reported it, consuming nothing: a waiting byte is a frame that no state after
// RELEASE accepts here, 65; an end of stream, a connection error or a hang-up with nothing to read is the
// controller's loss, 74. Returns only when nothing is there after all.
static void controller_event(const struct fixture *f, short revents) {
  uint8_t byte;
  ssize_t n;
  do {
    n = recv(f->sock, &byte, 1, MSG_PEEK | MSG_DONTWAIT);
  } while (n < 0 && errno == EINTR);
  if (n > 0) {
    finish(EXIT_PROTOCOL);
  }
  if (n == 0 || (errno != EAGAIN && errno != EWOULDBLOCK) || (revents & (POLLHUP | POLLERR | POLLNVAL)) != 0) {
    finish(EXIT_OBSERVATION);
  }
}

// Polls the controller once without waiting and classifies whatever it reports.
static void check_controller(const struct fixture *f) {
  struct pollfd pfd;
  int n;
  do {
    pfd.fd = f->sock;
    pfd.events = POLLIN;
    pfd.revents = 0;
    n = poll(&pfd, 1, 0);
  } while (n < 0 && errno == EINTR);
  if (n < 0) {
    finish(EXIT_OBSERVATION);
  }
  if (n > 0) {
    controller_event(f, pfd.revents);
  }
}

// Writes the selected bytes to stdout without blocking, so the controller is watched for the whole write: before
// every write, and in the one poll that waits for room when the pipe is full. A short write goes on where it
// stopped and an interrupted one is retried. Returns 1 once every byte was written. A reader that went away
// (EPIPE, since SIGPIPE is ignored) returns 0 for a hold, which then stays held, and ends an exit script with 74, so
// a broken pipe never becomes the exit a script selected; every other failure is 74. Nothing touches stdout when
// there is nothing to write. The wait has no deadline of its own: the entry alarm bounds it.
static int write_output(const struct fixture *f, const struct script *s) {
  size_t done = 0;
  int flags;
  if (s->len == 0) {
    return 1;
  }
  flags = fcntl(STDOUT_FILENO, F_GETFL);
  if (flags < 0 || fcntl(STDOUT_FILENO, F_SETFL, flags | O_NONBLOCK) != 0) {
    finish(EXIT_OBSERVATION);
  }
  while (done < s->len) {
    ssize_t n;
    check_controller(f);
    n = write(STDOUT_FILENO, s->out + done, s->len - done);
    if (n > 0) {
      done += (size_t)n;
    } else if (n < 0 && errno == EPIPE) {
      if (s->after == 1) {
        return 0;
      }
      finish(EXIT_OBSERVATION);
    } else if (n < 0 && (errno == EAGAIN || errno == EWOULDBLOCK)) {
      struct pollfd fds[2];
      int ready;
      fds[0].fd = f->sock;
      fds[0].events = POLLIN;
      fds[0].revents = 0;
      fds[1].fd = STDOUT_FILENO;
      fds[1].events = POLLOUT;
      fds[1].revents = 0;
      ready = poll(fds, 2, -1);
      if (ready < 0 && errno != EINTR) {
        finish(EXIT_OBSERVATION);
      }
      if (ready > 0 && fds[0].revents != 0) {
        controller_event(f, fds[0].revents);
      }
      if (ready > 0 && (fds[1].revents & POLLNVAL) != 0) {
        finish(EXIT_OBSERVATION);
      }
    } else if (n == 0 || errno != EINTR) {
      finish(EXIT_OBSERVATION);
    }
  }
  return 1;
}

// A hold sends nothing more and reads nothing: it waits, with no deadline of its own, until its alarm, its owner's
// kill or a controller event ends it. Any byte from the controller ends it with 65, the controller's loss with 74.
static _Noreturn void hold_silently(const struct fixture *f) {
  for (;;) {
    struct pollfd pfd;
    int n;
    pfd.fd = f->sock;
    pfd.events = POLLIN;
    pfd.revents = 0;
    n = poll(&pfd, 1, -1);
    if (n < 0 && errno != EINTR) {
      finish(EXIT_OBSERVATION);
    }
    if (n > 0) {
      controller_event(f, pfd.revents);
    }
  }
}

// The scripted version role. main armed the 20-second alarm at entry and nothing arms it again; the handshake through
// ADMIT is bounded by entry + 3 s and every later wait by that alarm alone, so an expiry is its SIGALRM. The role
// identifies its executed image and loads its one ticket before contacting the controller, reports its invocation
// and writes stdout only after RELEASE. An exit script writes its bytes whole, then sends PRINTED, and its status is
// committed only after a complete RECEIVED; a hold writes its bytes and then sends nothing at all. A lost controller
// before RECEIVED is 74 in every state. It starts no process and never writes to stderr or reads stdin.
static int run_scripted(struct fixture *f, int argc, char **argv) {
  static struct script s;
  uint8_t image[IMAGE_ID];
  int64_t handshake_deadline = f->entry + HANDSHAKE_NS;
  f->indexed = 1;
  verify_executed_image(f, image);
  load_tickets(f, 0);
  // The handshake's cutoff is absolute, measured from entry: checked before authentication starts, since the checks
  // above spent part of it, and again once ADMIT was received whole, so a script admitted past it is never
  // announced. Past the cutoff the role ends 75.
  if (monotonic_ns() >= handshake_deadline) {
    finish(EXIT_DEADLINE);
  }
  authenticate(f, NULL, image, handshake_deadline);
  receive_script(f, &s, handshake_deadline);
  if (monotonic_ns() >= handshake_deadline) {
    finish(EXIT_DEADLINE);
  }
  announce(f, argc, argv, s.mask);
  expect_frame(f, OP_RELEASE, NULL, 0, 0, NO_DEADLINE);
  if (s.after == 1) {
    (void)write_output(f, &s);
    hold_silently(f);
  }
  (void)write_output(f, &s);
  check_controller(f);
  send_frame(f, OP_PRINTED, NULL, 0, NO_DEADLINE);
  expect_frame(f, OP_RECEIVED, NULL, 0, 0, NO_DEADLINE);
  _exit(s.status);
}

#endif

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
  f.liveness = -1;
  if (ignore_sigpipe() != 0) {
    return EXIT_OBSERVATION;
  }
#if FIXTURE_VARIANT != 0
  f.role = 'i';
  return run_installer(&f, argc, argv);
#else
  if (parse_locator(&f) != 0) {
    return EXIT_UNADMITTED;
  }
  switch (f.role) {
    case 'd':
      alarm_from_entry(f.entry, SHORT_LIFETIME_S);
      return run_detached(&f, argc, argv);
    case 's':
      alarm_from_entry(f.entry, SHORT_LIFETIME_S);
      return run_standin(&f);
    case 'v':
      return run_version(&f);
    case 'h':
      return run_hang(&f);
    case 'w':
      return run_worker_family(&f, argc, argv);
    case 'a':
      return run_scripted(&f, argc, argv);
    case 'p':
      return run_login_proxy(&f, argc, argv);
    default:
      return EXIT_UNADMITTED;
  }
#endif
}
