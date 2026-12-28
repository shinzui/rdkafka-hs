/* Integration executable only. Invoke the installed native callback with an
 * owned native partition list and controlled, actually allocated error objects.
 * Mode zero only observes native commit arguments without changing results.
 * Real cooperative group handoffs remain separate broker scenarios. */
#define _GNU_SOURCE
#include <dlfcn.h>
#include <pthread.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <librdkafka/rdkafka.h>

typedef void (*rebalance_callback)(rd_kafka_t *, rd_kafka_resp_err_t,
                                    rd_kafka_topic_partition_list_t *, void *);
static pthread_mutex_t lock = PTHREAD_MUTEX_INITIALIZER;
static int enabled, mode, stats[7];
static rd_kafka_t *client;
static int commit_calls, commit_async;
static rebalance_callback installed;
static rd_kafka_error_t *owned_error;

#define REAL(name) __typeof__(&name) real = (__typeof__(&name))dlsym(RTLD_NEXT, #name); \
  if (!real) { fprintf(stderr, "consumer state: %s\n", dlerror()); abort(); }

/* Opt-in per-consumer routing history. A callback samples the event count
 * before and after an addition. Only the live table uses queue addresses:
 * the allocator may reuse one immediately after queue_destroy. */
#define TRACE_CLIENTS 2
#define TRACE_EVENTS 512
#define TRACE_QUEUES 16
struct route_event {
  char topic[256];
  int partition;
  const char *operation;
};
struct route_trace {
  rd_kafka_t *client;
  rd_kafka_queue_t *destination;
  struct route_event events[TRACE_EVENTS];
  int count, attempts;
};
static struct route_trace traces[TRACE_CLIENTS];
static struct {
  rd_kafka_queue_t *queue;
  struct route_trace *trace;
  struct route_event identity;
} live[TRACE_QUEUES];
static int tracing, trace_count, invalid, fail_second;

static struct route_trace *trace_for(rd_kafka_t *rk) {
  for (int i = 0; tracing && i < trace_count; i++)
    if (traces[i].client == rk) return &traces[i];
  return NULL;
}
static void record(struct route_trace *t, const char *op, const char *topic, int p) {
  if (!t) return;
  if (t->count == TRACE_EVENTS || strlen(topic) >= sizeof(t->events[0].topic)) {
    invalid = 1;
    return;
  }
  struct route_event *event = &t->events[t->count++];
  event->operation = op;
  strcpy(event->topic, topic);
  event->partition = p;
}
void rdkafka_hs_route_begin(int fault) {
  pthread_mutex_lock(&lock);
  if (tracing) abort();
  memset(traces, 0, sizeof(traces));
  memset(live, 0, sizeof(live));
  tracing = 1; trace_count = invalid = 0; fail_second = fault;
  pthread_mutex_unlock(&lock);
}
int rdkafka_hs_route_end(void) {
  pthread_mutex_lock(&lock);
  for (int i = 0; i < TRACE_QUEUES; i++)
    if (live[i].queue) invalid = 1;
  for (int i = 0; i < trace_count; i++)
    if (traces[i].destination) invalid = 1;
  int ok = !invalid;
  tracing = 0;
  pthread_mutex_unlock(&lock);
  return ok;
}
int rdkafka_hs_route_count(int index) {
  pthread_mutex_lock(&lock);
  int count = tracing && index >= 0 && index < trace_count ? traces[index].count : -1;
  pthread_mutex_unlock(&lock);
  return count;
}
/* Published entries are immutable until the next trace begins. */
const char *rdkafka_hs_route_read(int index, int n, const char **topic, int *partition) {
  pthread_mutex_lock(&lock);
  if (!tracing || index < 0 || index >= trace_count || n < 0 || n >= traces[index].count) abort();
  struct route_event *event = &traces[index].events[n];
  *topic = event->topic;
  *partition = event->partition;
  pthread_mutex_unlock(&lock);
  return event->operation;
}
void rdkafka_hs_route_created(rd_kafka_t *rk, rd_kafka_queue_t *queue) {
  pthread_mutex_lock(&lock);
  struct route_trace *t = trace_for(rk);
  if (t) {
    if (!queue || t->destination) invalid = 1;
    t->destination = queue;
  }
  pthread_mutex_unlock(&lock);
}
int rdkafka_hs_route_lookup(rd_kafka_t *rk, const char *topic, int p) {
  pthread_mutex_lock(&lock);
  struct route_trace *t = trace_for(rk);
  record(t, "lookup", topic, p);
  int fail = t == traces && fail_second && ++t->attempts == 2;
  pthread_mutex_unlock(&lock);
  return fail;
}
void rdkafka_hs_route_acquired(rd_kafka_t *rk, rd_kafka_queue_t *queue, const char *topic, int p) {
  pthread_mutex_lock(&lock);
  struct route_trace *t = trace_for(rk);
  if (t && queue) {
    int i = 0;
    while (i < TRACE_QUEUES && live[i].queue) i++;
    if (i == TRACE_QUEUES || strlen(topic) >= sizeof(live[0].identity.topic)) invalid = 1;
    else {
      live[i].queue = queue;
      live[i].trace = t;
      strcpy(live[i].identity.topic, topic);
      live[i].identity.partition = p;
    }
  }
  pthread_mutex_unlock(&lock);
}
void rdkafka_hs_route_destroying(rd_kafka_queue_t *queue) {
  pthread_mutex_lock(&lock);
  if (tracing && queue) {
    for (int i = 0; i < trace_count; i++)
      if (traces[i].destination == queue) traces[i].destination = NULL;
    for (int i = 0; i < TRACE_QUEUES; i++)
      if (live[i].queue == queue) {
        record(live[i].trace, "release", live[i].identity.topic, live[i].identity.partition);
        live[i].queue = NULL;
      }
  }
  pthread_mutex_unlock(&lock);
}
static int queue_application_call(void *caller);
#define APPLICATION_CALL queue_application_call(__builtin_return_address(0))
void rd_kafka_queue_forward(rd_kafka_queue_t *src, rd_kafka_queue_t *dst) {
  REAL(rd_kafka_queue_forward);
  if (APPLICATION_CALL) {
    pthread_mutex_lock(&lock);
    if (tracing) {
      int i = 0;
      while (i < TRACE_QUEUES && live[i].queue != src) i++;
      if (i == TRACE_QUEUES || !src || !dst || live[i].trace->destination != dst) invalid = 1;
      else record(live[i].trace, "forward", live[i].identity.topic, live[i].identity.partition);
    }
    pthread_mutex_unlock(&lock);
  }
  real(src, dst);
}
static void route_action(rd_kafka_t *rk, const char *op, const rd_kafka_topic_partition_list_t *ps) {
  pthread_mutex_lock(&lock);
  struct route_trace *t = trace_for(rk);
  record(t, op, "", -1);
  for (int i = 0; t && ps && i < ps->cnt; i++)
    record(t, "member", ps->elems[i].topic, ps->elems[i].partition);
  pthread_mutex_unlock(&lock);
}
void rdkafka_hs_route_metadata(rd_kafka_t *rk, void *caller) {
  if (queue_application_call(caller)) route_action(rk, "metadata", NULL);
}
rd_kafka_resp_err_t rd_kafka_pause_partitions(rd_kafka_t *rk, rd_kafka_topic_partition_list_t *ps) {
  REAL(rd_kafka_pause_partitions);
  if (APPLICATION_CALL) route_action(rk, "pause", ps);
  return real(rk, ps);
}
rd_kafka_resp_err_t rd_kafka_resume_partitions(rd_kafka_t *rk, rd_kafka_topic_partition_list_t *ps) {
  REAL(rd_kafka_resume_partitions);
  if (APPLICATION_CALL) route_action(rk, "resume", ps);
  return real(rk, ps);
}

void rdkafka_hs_test_state_begin(int value) {
  pthread_mutex_lock(&lock);
  if (owned_error) abort();
  enabled = 1; mode = value; client = NULL; installed = NULL;
  commit_calls = 0; commit_async = -1;
  for (int i = 0; i < 7; ++i) stats[i] = 0;
  pthread_mutex_unlock(&lock);
}
void rdkafka_hs_test_state_end(void) {
  REAL(rd_kafka_error_destroy);
  pthread_mutex_lock(&lock);
  rd_kafka_error_t *retained = owned_error;
  enabled = 0; client = NULL; installed = NULL; owned_error = NULL;
  pthread_mutex_unlock(&lock);
  if (retained) real(retained);
}
int rdkafka_hs_test_state_stat(int index) {
  pthread_mutex_lock(&lock);
  int value = index >= 0 && index < 7 ? stats[index] : -1;
  pthread_mutex_unlock(&lock);
  return value;
}
void rdkafka_hs_state_client_created(rd_kafka_type_t type, rd_kafka_t *created) {
  pthread_mutex_lock(&lock);
  if (tracing && type == RD_KAFKA_CONSUMER && created) {
    if (trace_count == TRACE_CLIENTS) invalid = 1;
    else traces[trace_count++].client = created;
  }
  if (enabled && type == RD_KAFKA_CONSUMER && created) client = created;
  pthread_mutex_unlock(&lock);
}
void rdkafka_hs_state_error_destroyed(rd_kafka_error_t *error) {
  pthread_mutex_lock(&lock);
  if (enabled && error && error == owned_error) { stats[1]++; owned_error = NULL; }
  pthread_mutex_unlock(&lock);
}
void rd_kafka_conf_set_rebalance_cb(rd_kafka_conf_t *conf, rebalance_callback callback) {
  REAL(rd_kafka_conf_set_rebalance_cb);
  real(conf, callback);
  pthread_mutex_lock(&lock);
  if (enabled) installed = callback;
  pthread_mutex_unlock(&lock);
}
const char *rd_kafka_rebalance_protocol(rd_kafka_t *rk) {
  REAL(rd_kafka_rebalance_protocol);
  pthread_mutex_lock(&lock);
  int controlled = enabled && rk == client && mode >= 1 && mode <= 6;
  int eager = mode >= 5;
  if (controlled) stats[4]++;
  pthread_mutex_unlock(&lock);
  return controlled ? (eager ? "EAGER" : "COOPERATIVE") : real(rk);
}
static rd_kafka_error_t *failure_locked(int index) {
  if (owned_error) abort();
  stats[index]++;
  owned_error = rd_kafka_error_new(mode == 3 || mode == 4 ? (rd_kafka_resp_err_t)32767 : RD_KAFKA_RESP_ERR__STATE,
                                   "%s", "controlled rebalance failure");
  stats[0]++;
  return owned_error;
}
rd_kafka_error_t *rd_kafka_incremental_assign(rd_kafka_t *rk, const rd_kafka_topic_partition_list_t *partitions) {
  REAL(rd_kafka_incremental_assign);
  pthread_mutex_lock(&lock);
  if (enabled && rk == client && mode >= 1 && mode <= 6) {
    rd_kafka_error_t *error = failure_locked(2);
    pthread_mutex_unlock(&lock); return error;
  }
  pthread_mutex_unlock(&lock);
  int observe = APPLICATION_CALL;
  if (observe) route_action(rk, partitions ? "incremental" : "null incremental", partitions);
  rd_kafka_error_t *result = real(rk, partitions);
  if (observe) route_action(rk, result ? "failed" : "success", NULL);
  return result;
}
rd_kafka_error_t *rd_kafka_incremental_unassign(rd_kafka_t *rk, const rd_kafka_topic_partition_list_t *partitions) {
  REAL(rd_kafka_incremental_unassign);
  pthread_mutex_lock(&lock);
  if (enabled && rk == client && mode >= 1 && mode <= 6) {
    rd_kafka_error_t *error = failure_locked(3);
    pthread_mutex_unlock(&lock); return error;
  }
  pthread_mutex_unlock(&lock);
  return real(rk, partitions);
}
rd_kafka_resp_err_t rd_kafka_assign(rd_kafka_t *rk, const rd_kafka_topic_partition_list_t *partitions) {
  REAL(rd_kafka_assign);
  pthread_mutex_lock(&lock);
  int observed = enabled && rk == client && mode >= 5 && mode <= 8;
  int controlled = observed && (mode == 5 || mode == 6 || (mode == 8 && !partitions));
  if (observed) stats[5]++;
  pthread_mutex_unlock(&lock);
  int observe = partitions && APPLICATION_CALL;
  if (observe) route_action(rk, "assign", partitions);
  rd_kafka_resp_err_t result = controlled ? RD_KAFKA_RESP_ERR__STATE : real(rk, partitions);
  if (observe) route_action(rk, result ? "failed" : "success", NULL);
  return result;
}
void rdkafka_hs_test_state_trigger(const char *topic) {
  pthread_mutex_lock(&lock);
  rd_kafka_t *target = client; rebalance_callback callback = installed;
  int revoke = mode == 2 || mode == 4 || mode == 6;
  int unexpected = mode == 7 || mode == 8;
  if (!enabled || !target || !callback) abort();
  stats[6]++;
  pthread_mutex_unlock(&lock);
  rd_kafka_topic_partition_list_t *partitions = rd_kafka_topic_partition_list_new(1);
  rd_kafka_topic_partition_list_add(partitions, topic, 0);
  callback(target, unexpected ? RD_KAFKA_RESP_ERR_GROUP_AUTHORIZATION_FAILED : revoke ? RD_KAFKA_RESP_ERR__REVOKE_PARTITIONS : RD_KAFKA_RESP_ERR__ASSIGN_PARTITIONS, partitions, NULL);
  rd_kafka_topic_partition_list_destroy(partitions);
}
void rdkafka_hs_test_state_trigger_cooperative(const char *topic, int revoke) {
  pthread_mutex_lock(&lock);
  rd_kafka_t *target = client; rebalance_callback callback = installed;
  if (!enabled || mode != 9 || !target || !callback) abort();
  pthread_mutex_unlock(&lock);
  /* No protocol or action is replaced: the client must have negotiated
   * COOPERATIVE and the installed bridge calls real incremental APIs. */
  rd_kafka_topic_partition_list_t *partitions = rd_kafka_topic_partition_list_new(1);
  rd_kafka_topic_partition_t *partition = rd_kafka_topic_partition_list_add(partitions, topic, 0);
  if (!revoke) partition->offset = RD_KAFKA_OFFSET_END;
  callback(target, revoke ? RD_KAFKA_RESP_ERR__REVOKE_PARTITIONS : RD_KAFKA_RESP_ERR__ASSIGN_PARTITIONS, partitions, NULL);
  rd_kafka_topic_partition_list_destroy(partitions);
}
void rdkafka_hs_test_state_leak_control(void) {
  pthread_mutex_lock(&lock);
  failure_locked(2);
  pthread_mutex_unlock(&lock);
}

int rdkafka_hs_test_state_commit_count(void) {
  pthread_mutex_lock(&lock); int value = commit_calls; pthread_mutex_unlock(&lock); return value;
}
int rdkafka_hs_test_state_commit_async(void) {
  pthread_mutex_lock(&lock); int value = commit_async; pthread_mutex_unlock(&lock); return value;
}
rd_kafka_resp_err_t rd_kafka_commit(rd_kafka_t *rk, const rd_kafka_topic_partition_list_t *offsets, int async) {
  REAL(rd_kafka_commit);
  pthread_mutex_lock(&lock);
  if (enabled && mode == 0 && rk == client) { commit_calls++; commit_async = async; }
  pthread_mutex_unlock(&lock);
  return real(rk, offsets, async);
}

/* A sync queue handle is a temporary wrapper. Observe its length within the
 * call that borrows it; retain only scalar observations after that call. */
static int queue_tracking, queue_calls, notification_length;
static int queue_application_call(void *caller) {
  Dl_info image;
  if (!dladdr(caller, &image) || !image.dli_fname) abort();
  const char *name = strrchr(image.dli_fname, '/');
  name = name ? name + 1 : image.dli_fname;
  return strncmp(name, "librdkafka.", 11) != 0;
}
void rdkafka_hs_test_queue_begin(void) {
  pthread_mutex_lock(&lock);
  if (queue_tracking) abort();
  queue_tracking = 1; queue_calls = 0; notification_length = -1;
  pthread_mutex_unlock(&lock);
}
void rdkafka_hs_test_queue_end(void) {
  pthread_mutex_lock(&lock);
  queue_tracking = 0; notification_length = -1;
  pthread_mutex_unlock(&lock);
}
void rd_kafka_queue_io_event_enable(rd_kafka_queue_t *queue, int fd, const void *payload, size_t size) {
  REAL(rd_kafka_queue_io_event_enable);
  real(queue, fd, payload, size);
  if (!queue_application_call(__builtin_return_address(0))) return;
  pthread_mutex_lock(&lock);
  if (queue_tracking) { notification_length = (int)rd_kafka_queue_length(queue); queue_calls++; }
  pthread_mutex_unlock(&lock);
}
int rdkafka_hs_test_queue_stat(int index) {
  pthread_mutex_lock(&lock);
  int result = index == 0 ? queue_calls :
    index == 1 && queue_tracking ? notification_length : -1;
  pthread_mutex_unlock(&lock);
  return result;
}
