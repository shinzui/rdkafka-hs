/* Test executable only: actual polled messages, owned return boundaries and
 * decoder failures. Native calls remain real except declared fault results. */
#define _GNU_SOURCE
#include <dlfcn.h>
#include <errno.h>
#include <pthread.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <time.h>
#include <librdkafka/rdkafka.h>

static pthread_mutex_t lock = PTHREAD_MUTEX_INITIALIZER;
static pthread_cond_t resume = PTHREAD_COND_INITIALIZER;
static int enabled, mode, released, count, stats[9];
static rd_kafka_message_t *messages[8];
static int live[8];
static int32_t original_partition[8];
static int64_t original_offset[8];
static rd_kafka_topic_t *original_topic[8];
static rd_kafka_resp_err_t original_error[8];

#define REAL(name) __typeof__(&name) real = (__typeof__(&name))dlsym(RTLD_NEXT, #name); \
  if (!real) { fprintf(stderr, "message ownership: %s\n", dlerror()); abort(); }

static int application_call(void *caller) {
  Dl_info image;
  if (!dladdr(caller, &image) || !image.dli_fname) abort();
  const char *name = strrchr(image.dli_fname, '/');
  name = name ? name + 1 : image.dli_fname;
  return strncmp(name, "librdkafka.", 11) != 0;
}
#define APPLICATION_CALL application_call(__builtin_extract_return_addr(__builtin_return_address(0)))

/* Each teardown probe runs in a fresh process with one target consumer.
 * Bound Haskell workers mark their OS threads, excluding the callback loop.
 * The counters mirror PollStat in Kafka.MessageTestSupport. */
enum poll_stat {
  FATAL, CLIENT_READ, QUEUE_READ, BATCH_READ, EXITS, ACTIVE, OUTSTANDING,
  QUEUE_RELEASE, CLIENT_RELEASE, OVERLAP, BAD_WAIT, LAST_WAIT, POLL_STATS
};
static int polls[POLL_STATS], capture_poll, gate, trap_release;
static rd_kafka_t *poll_client;
static rd_kafka_queue_t *poll_queue;
static _Thread_local int worker;

/* ScheduleStat observes both threads. Watch only the idle fixture's consumer
 * in the shared process. In a single-consumer child keep observing even after
 * poll_client is cleared so a late call fails before touching the handle. */
enum schedule_stat {
  BACKGROUND, CALLBACK_IN, CALLBACK_OUT, BATCH_IN, BATCH_OUT,
  NONZERO_CALLBACK, CONFLICTS, SCHEDULE_STATS
};
enum schedule_scope { OFF, CHILD, IDLE };
static int schedule[SCHEDULE_STATS];
static enum schedule_scope watch_schedule;
static rd_kafka_t *idle_client;

void rdkafka_hs_test_schedule(int scope) {
  pthread_mutex_lock(&lock);
  if (scope) memset(schedule, 0, sizeof schedule);
  idle_client = NULL;
  watch_schedule = scope;
  pthread_mutex_unlock(&lock);
}

int rdkafka_hs_test_schedule_stat(int index) {
  pthread_mutex_lock(&lock);
  int result = schedule[index];
  pthread_mutex_unlock(&lock);
  return result;
}

static int callbacks_active(void) {
  return schedule[CALLBACK_IN] != schedule[CALLBACK_OUT];
}

static int schedule_enter(rd_kafka_t *client, int timeout) {
  pthread_mutex_lock(&lock);
  int watching = watch_schedule == CHILD ||
      (watch_schedule == IDLE && client && client == idle_client);
  if (watching) {
    if (polls[QUEUE_RELEASE] || polls[CLIENT_RELEASE]) {
      fprintf(stderr, "application poll after release\n");
      abort();
    }
    if (!client) {
      schedule[BATCH_IN]++;
      if (callbacks_active()) schedule[CONFLICTS]++;
    } else {
      schedule[CALLBACK_IN]++;
      if (!worker) schedule[BACKGROUND]++;
      if (timeout) schedule[NONZERO_CALLBACK]++;
      if (schedule[BATCH_IN] != schedule[BATCH_OUT]) schedule[CONFLICTS]++;
    }
  }
  pthread_mutex_unlock(&lock);
  return watching;
}

static void schedule_exit(enum schedule_stat kind) {
  pthread_mutex_lock(&lock);
  schedule[kind]++;
  pthread_mutex_unlock(&lock);
}

void rdkafka_hs_test_poll_begin(int trap) {
  pthread_mutex_lock(&lock);
  capture_poll = 1;
  trap_release = trap;
  pthread_mutex_unlock(&lock);
}

void rdkafka_hs_test_poll_worker(int value) { worker = value; }

void rdkafka_hs_test_poll_open(int value) {
  pthread_mutex_lock(&lock);
  gate = value;
  pthread_cond_broadcast(&resume);
  pthread_mutex_unlock(&lock);
}

int rdkafka_hs_test_poll_stat(int index) {
  pthread_mutex_lock(&lock);
  int result = polls[index];
  pthread_mutex_unlock(&lock);
  return result;
}

void rdkafka_hs_poll_queue_created(rd_kafka_t *client, rd_kafka_queue_t *queue) {
  pthread_mutex_lock(&lock);
  if (client == poll_client && !poll_queue) poll_queue = queue;
  pthread_mutex_unlock(&lock);
}

int rdkafka_hs_test_poll_queued(void) {
  pthread_mutex_lock(&lock);
  rd_kafka_queue_t *queue = poll_queue;
  pthread_mutex_unlock(&lock);
  return queue ? (int)rd_kafka_queue_length(queue) : -1;
}

void rdkafka_hs_poll_releasing(rd_kafka_t *client, rd_kafka_queue_t *queue) {
  pthread_mutex_lock(&lock);
  if ((client && client == poll_client) || (queue && queue == poll_queue)) {
    if (watch_schedule && callbacks_active()) schedule[CONFLICTS]++;
    if (polls[ACTIVE] || polls[OUTSTANDING] || (client && poll_queue)) polls[OVERLAP]++;
    polls[client ? CLIENT_RELEASE : QUEUE_RELEASE]++;
    /* The pre-fix control holds the destructor until the worker has returned. */
    while (trap_release && gate < 3) pthread_cond_wait(&resume, &lock);
    if (client) poll_client = NULL;
    else poll_queue = NULL;
  }
  pthread_mutex_unlock(&lock);
}

static void poll_enter(enum poll_stat kind, int timeout) {
  pthread_mutex_lock(&lock);
  polls[kind]++;
  if (polls[CLIENT_RELEASE] || polls[QUEUE_RELEASE]) {
    fprintf(stderr, "native call %d after release\n", kind);
    abort();
  }
  if (kind != FATAL) {
    polls[ACTIVE]++;
    polls[LAST_WAIT] = timeout;
    if (timeout < 0 || timeout > 50) polls[BAD_WAIT]++;
    while (worker > gate) pthread_cond_wait(&resume, &lock);
  }
  pthread_mutex_unlock(&lock);
}

static void poll_exit(int received) {
  pthread_mutex_lock(&lock);
  polls[EXITS]++;
  polls[ACTIVE]--;
  polls[OUTSTANDING] += received;
  pthread_mutex_unlock(&lock);
}

/* Independent of message faults. The serial fixture borrows one consumer
 * from construction until just before close. Observe only one call at a time. */
static rd_kafka_t *fatal_client;
static int capture_consumer, observing, code_queries, text_queries, invalid_queries;

void rdkafka_hs_test_fatal_capture(int armed) {
  pthread_mutex_lock(&lock);
  capture_consumer = armed;
  fatal_client = NULL;
  pthread_mutex_unlock(&lock);
}

void rdkafka_hs_fatal_client_created(rd_kafka_type_t type, rd_kafka_t *client) {
  if (type != RD_KAFKA_CONSUMER || !client) return;
  pthread_mutex_lock(&lock);
  if (capture_poll) { poll_client = client; capture_poll = 0; }
  if (watch_schedule == IDLE && !idle_client) idle_client = client;
  if (capture_consumer) {
    fatal_client = client;
    capture_consumer = 0;
  }
  pthread_mutex_unlock(&lock);
}

void rdkafka_hs_test_fatal_observe(int active) {
  pthread_mutex_lock(&lock);
  observing = active;
  code_queries = text_queries = invalid_queries = 0;
  pthread_mutex_unlock(&lock);
}

void rdkafka_hs_test_fatal_counts(int *code, int *text, int *invalid) {
  pthread_mutex_lock(&lock);
  *code = code_queries;
  *text = text_queries;
  *invalid = invalid_queries;
  pthread_mutex_unlock(&lock);
}

rd_kafka_resp_err_t rd_kafka_fatal_error(rd_kafka_t *client, char *text, size_t size) {
  REAL(rd_kafka_fatal_error);
  /* Avoid a dladdr symbol search per record when probes are disarmed. */
  if (worker && APPLICATION_CALL) poll_enter(FATAL, 0);
  pthread_mutex_lock(&lock);
  if (observing && client == fatal_client && APPLICATION_CALL) {
    if (!text && !size) ++code_queries;
    else if (text && size) ++text_queries;
    else ++invalid_queries;
  }
  pthread_mutex_unlock(&lock);
  return real(client, text, size);
}

int rdkafka_hs_test_inject_fatal(const char *reason) {
  pthread_mutex_lock(&lock);
  rd_kafka_t *client = fatal_client;
  pthread_mutex_unlock(&lock);
  if (!client) return RD_KAFKA_RESP_ERR__INVALID_ARG;
  return rd_kafka_test_fatal_error(client, RD_KAFKA_RESP_ERR_FENCED_INSTANCE_ID, reason);
}

void rdkafka_hs_test_messages_begin(int value) {
  pthread_mutex_lock(&lock);
  enabled = 1; mode = value; released = count = 0;
  memset(stats, 0, sizeof stats); memset(messages, 0, sizeof messages); memset(live, 0, sizeof live);
  pthread_mutex_unlock(&lock);
}
void rdkafka_hs_test_messages_release(void) {
  pthread_mutex_lock(&lock);
  released = 1; pthread_cond_broadcast(&resume);
  pthread_mutex_unlock(&lock);
}
void rdkafka_hs_test_messages_end(void) {
  REAL(rd_kafka_message_destroy);
  rd_kafka_message_t *retained[8]; int remaining = 0;
  pthread_mutex_lock(&lock);
  for (int i = 0; i < count; ++i) if (live[i]) {
    messages[i]->partition = original_partition[i];
    messages[i]->offset = original_offset[i];
    messages[i]->rkt = original_topic[i];
    messages[i]->err = original_error[i];
    retained[remaining++] = messages[i];
  }
  enabled = 0; released = 1; count = 0;
  memset(messages, 0, sizeof messages); memset(live, 0, sizeof live);
  pthread_cond_broadcast(&resume);
  pthread_mutex_unlock(&lock);
  /* Release the deliberate control, or messages retained by a failing test. */
  for (int i = 0; i < remaining; ++i) real(retained[i]);
}
int rdkafka_hs_test_messages_stat(int index) {
  pthread_mutex_lock(&lock);
  int result = index >= 0 && index < 9 ? stats[index] : -1;
  pthread_mutex_unlock(&lock);
  return result;
}
static void boundary(void) {
  stats[4]++;
  while (!released) pthread_cond_wait(&resume, &lock);
}
static void acquired(rd_kafka_message_t *message) {
  if (count == 8 || !message) abort();
  for (int i = 0; i < count; ++i)
    if (messages[i] == message && !live[i]) { stats[8]++; break; }
  original_partition[count] = message->partition;
  original_offset[count] = message->offset;
  original_topic[count] = message->rkt;
  original_error[count] = message->err;
  messages[count] = message; live[count++] = 1; stats[1]++;
}
/* Native allocators may reuse a released address in the same observation
 * scope. Only the live allocation owns the current message's saved fields. */
static int live_index(const rd_kafka_message_t *message) {
  for (int i = count - 1; i >= 0; --i)
    if (messages[i] == message && live[i]) return i;
  return -1;
}
static long long now_ms(void) {
  struct timespec now; clock_gettime(CLOCK_MONOTONIC, &now);
  return (long long)now.tv_sec * 1000 + now.tv_nsec / 1000000;
}

static ssize_t consume_batch(rd_kafka_queue_t *queue, int timeout,
                             rd_kafka_message_t **output, size_t capacity, int app) {
  REAL(rd_kafka_consume_batch_queue);
  pthread_mutex_lock(&lock);
  int tracking = enabled && app;
  int current = mode;
  if (tracking) stats[0]++;
  pthread_mutex_unlock(&lock);
  int watch = worker && app;
  if (watch) poll_enter(BATCH_READ, timeout);
  if (!tracking) {
    ssize_t result = real(queue, timeout, output, capacity);
    int saved = errno;
    if (watch) poll_exit(result > 0 ? (int)result : 0);
    errno = saved;
    return result;
  }
  if (current == 4) { if (watch) poll_exit(0); errno = ETIMEDOUT; return -1; }

  /* Ownership faults require three actual records at one native boundary.
   * Collect from the real queue up to that bound; ordinary observation mode
   * 20 preserves the requested timeout/capacity exactly. */
  ssize_t received = 0;
  if (current <= 6) {
    size_t target = capacity < 3 ? capacity : 3;
    long long deadline = now_ms() + 3000;
    while ((size_t)received < target && now_ms() < deadline) {
      int remaining = (int)(deadline - now_ms());
      int wait = timeout < 0 || timeout > remaining ? remaining : timeout;
      ssize_t next = real(queue, wait, output + received, target - (size_t)received);
      if (next < 0) {
        int saved = errno;
        __typeof__(&rd_kafka_message_destroy) destroy = (__typeof__(&rd_kafka_message_destroy))dlsym(RTLD_NEXT, "rd_kafka_message_destroy");
        if (!destroy) abort();
        for (ssize_t i = 0; i < received; ++i) destroy(output[i]);
        if (watch) poll_exit(0);
        errno = saved; return next;
      }
      received += next;
    }
  } else received = real(queue, timeout, output, capacity);
  int saved = errno;
  if (watch) poll_exit((int)received);
  pthread_mutex_lock(&lock);
  for (ssize_t i = 0; i < received; ++i) acquired(output[i]);
  if (current == 2 && received > 0) boundary();
  pthread_mutex_unlock(&lock);
  errno = saved;
  return received;
}

ssize_t rd_kafka_consume_batch_queue(rd_kafka_queue_t *queue, int timeout,
                                    rd_kafka_message_t **output, size_t capacity) {
  int app = APPLICATION_CALL;
  int watching = app && schedule_enter(NULL, timeout);
  ssize_t result = consume_batch(queue, timeout, output, capacity, app);
  int saved = errno;
  if (watching) schedule_exit(BATCH_OUT);
  errno = saved;
  return result;
}

static rd_kafka_message_t *single(rd_kafka_message_t *message, int app, int queue) {
  pthread_mutex_lock(&lock);
  int selected = (queue ? (mode >= 10 && mode <= 12) || mode == 27
                        : (mode >= 13 && mode <= 19) || mode == 28)
                 || (mode >= 21 && mode <= 26);
  if (enabled && app && selected && message && message->err != RD_KAFKA_RESP_ERR_NO_ERROR) {
    /* Error frames are outside the data-record counter, but are new native
     * allocations too. A reused dead address must not suppress their release. */
    for (int i = 0; i < count; ++i)
      if (messages[i] == message && !live[i]) messages[i] = NULL;
  }
  if (enabled && app && selected && message && message->err == RD_KAFKA_RESP_ERR_NO_ERROR) {
    acquired(message);
    /* Native error frames can lack a partition or offset independently.
     * Retain the real allocation and restore its fields before destruction. */
    if (mode == 21 || mode == 23) message->partition = RD_KAFKA_PARTITION_UA;
    if (mode == 21 || mode == 22) message->offset = RD_KAFKA_OFFSET_INVALID;
    if (mode == 26) message->err = RD_KAFKA_RESP_ERR__TIMED_OUT;
    if (mode == 24 || mode == 25) {
      /* Only documented public message fields change; restore them before
       * native destruction, so the original allocation/ownership stays real. */
      message->rkt = NULL; message->partition = RD_KAFKA_PARTITION_UA;
      message->offset = RD_KAFKA_OFFSET_INVALID;
      message->err = mode == 24 ? RD_KAFKA_RESP_ERR__BAD_MSG : RD_KAFKA_RESP_ERR__FATAL;
    }
    if (mode == 10 || mode == 13) boundary();
  }
  pthread_mutex_unlock(&lock);
  return message;
}
/* Only the binding's read of the acquired topic sees the Latin-1 fixture.
 * Never change the topic handle or the broker's name. */
const char *rd_kafka_topic_name(const rd_kafka_topic_t *topic) {
  REAL(rd_kafka_topic_name);
  pthread_mutex_lock(&lock);
  int substitute = enabled && mode == 28 && count && live[0] && original_topic[0] == topic;
  pthread_mutex_unlock(&lock);
  if (substitute && APPLICATION_CALL) return "caf\xe9";
  return real(topic);
}
rd_kafka_message_t *rd_kafka_consumer_poll(rd_kafka_t *client, int timeout) {
  REAL(rd_kafka_consumer_poll);
  int app = APPLICATION_CALL;
  int watching = app && schedule_enter(client, timeout);
  if (worker && app) poll_enter(CLIENT_READ, timeout);
  rd_kafka_message_t *message = real(client, timeout);
  int saved = errno;
  if (watching) schedule_exit(CALLBACK_OUT);
  if (worker && app) poll_exit(message != NULL);
  single(message, app, 0);
  errno = worker == -2 && app && !message ? EINTR : saved;
  return message;
}
rd_kafka_message_t *rd_kafka_consume_queue(rd_kafka_queue_t *queue, int timeout) {
  REAL(rd_kafka_consume_queue);
  pthread_mutex_lock(&lock);
  int watch = enabled || worker;
  pthread_mutex_unlock(&lock);
  int app = watch && APPLICATION_CALL;
  if (worker && app) poll_enter(QUEUE_READ, timeout);
  rd_kafka_message_t *message = real(queue, timeout);
  int saved = errno;
  if (worker && app) poll_exit(message != NULL);
  single(message, app, 1);
  errno = worker == -2 && app && !message ? EINTR : saved;
  return message;
}
rd_kafka_resp_err_t rd_kafka_message_headers(const rd_kafka_message_t *message,
                                           rd_kafka_headers_t **headers) {
  REAL(rd_kafka_message_headers);
  extern int rdkafka_hs_test_producer_header_failure(void);
  if (rdkafka_hs_test_producer_header_failure()) { *headers = NULL; return RD_KAFKA_RESP_ERR__BAD_MSG; }
  pthread_mutex_lock(&lock);
  int index = live_index(message);
  if (enabled && index >= 0) {
    stats[3]++;
    if (mode >= 21 && mode <= 23) {
      *headers = NULL;
      pthread_mutex_unlock(&lock);
      return RD_KAFKA_RESP_ERR__BAD_MSG;
    }
    if (index == 1 && (mode == 3 || (worker && mode == 1))) boundary();
    if (index == 0 && (mode == 11 || mode == 14)) boundary();
    if ((index == 1 && (mode == 1 || mode == 6)) || (index == 0 && (mode == 12 || mode == 15))) {
      *headers = NULL;
      int current = mode;
      pthread_mutex_unlock(&lock);
      return current == 1 ? (rd_kafka_resp_err_t)32767 : RD_KAFKA_RESP_ERR__BAD_MSG;
    }
  }
  pthread_mutex_unlock(&lock);
  return real(message, headers);
}
int64_t rd_kafka_message_timestamp(const rd_kafka_message_t *message, rd_kafka_timestamp_type_t *type) {
  REAL(rd_kafka_message_timestamp);
  pthread_mutex_lock(&lock);
  int selected = 0;
  for (int i = 0; i < count; ++i) if (messages[i] == message && live[i]) selected = 1;
  int current = enabled && selected ? mode : 0;
  pthread_mutex_unlock(&lock);
  if (current == 17) { if (type) *type = RD_KAFKA_TIMESTAMP_NOT_AVAILABLE; return -1; }
  if (current == 18) { if (type) *type = RD_KAFKA_TIMESTAMP_LOG_APPEND_TIME; return 123456789; }
  if (current == 19) { if (type) *type = RD_KAFKA_TIMESTAMP_CREATE_TIME; return 987654321; }
  return real(message, type);
}
void rd_kafka_message_destroy(rd_kafka_message_t *message) {
  REAL(rd_kafka_message_destroy);
  int skip = 0;
  pthread_mutex_lock(&lock);
  if (enabled && APPLICATION_CALL) {
    int i = live_index(message);
    if (i < 0) {
      /* With no newer live allocation, a known dead address still detects
       * an actual duplicate application release. */
      for (int j = 0; j < count; ++j) if (messages[j] == message) {
        stats[6]++; stats[5]++; skip = 1; break;
      }
    } else {
      stats[6]++;
      if (mode == 5 && i == count - 1) { stats[7]++; skip = 1; }
      else {
        message->partition = original_partition[i];
        message->offset = original_offset[i];
        message->rkt = original_topic[i];
        message->err = original_error[i];
        live[i] = 0; stats[2]++;
      }
    }
  }
  pthread_mutex_unlock(&lock);
  if (!skip) {
    int watch = worker && APPLICATION_CALL;
    real(message);
    if (watch) {
      pthread_mutex_lock(&lock);
      polls[OUTSTANDING]--;
      pthread_mutex_unlock(&lock);
    }
  }
}
